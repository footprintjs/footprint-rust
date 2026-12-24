//! Opt-in execution policies for a single range-based stage. An ordinary
//! stage cannot safely be split without knowing what each invocation owns.
//!
//! The selected plan is part of the chart identity. Changing it when
//! rebuilding a chart rejects the checkpoint before the next range runs.
//! An intermediate pause describes committed progress. Save it in trusted
//! storage before acknowledging that exact payload. Keep user questions
//! in their own stages.
use crate::{Context, Error, FailureKind, Flow, Result, Run, Scope};
use serde::Serialize;
use serde_json::{Value, json};
use std::ops::Range;

mod store;
pub use store::{CheckpointStore, FileStore, MemoryStore};

fn invalid(message: &str) -> Error {
    Error::new(FailureKind::Invalid, message)
}

/// Use a public, immutable data version. It appears in the chart metadata.
/// The byte estimate is a conservative bound per item, excluding shared data.
#[derive(Clone, Debug)]
pub struct WorkloadInfo {
    pub version: String,
    pub items: usize,
    pub bytes_per_item: Option<usize>,
    pub expensive: bool,
    /// Maximum number of items that may have to be repeated after a crash.
    pub max_replay: Option<usize>,
}

impl WorkloadInfo {
    pub fn new(version: impl Into<String>, items: usize) -> Self {
        Self {
            version: version.into(),
            items,
            bytes_per_item: None,
            expensive: false,
            max_replay: None,
        }
    }
}

/// The adapter name includes the consumer's implementation version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ExecutionPlan {
    Direct,
    Batched(usize),
    Custom { adapter: String, size: usize },
}
impl ExecutionPlan {
    fn size(&self, items: usize) -> usize {
        match self {
            Self::Direct => items,
            Self::Batched(n) | Self::Custom { size: n, .. } => *n,
        }
    }
}

/// Called once when building the stage. A closure can also be a strategy.
pub trait ExecutionStrategy {
    fn select(&self, info: &WorkloadInfo) -> Result<ExecutionPlan>;
}
impl<F: Fn(&WorkloadInfo) -> Result<ExecutionPlan>> ExecutionStrategy for F {
    fn select(&self, info: &WorkloadInfo) -> Result<ExecutionPlan> {
        self(info)
    }
}

/// Wrap the same consumer work, for example to acquire a bounded resource.
/// Call the supplied operation synchronously exactly once on success. The
/// engine owns the range boundaries, commit and checkpoint.
pub trait ExecutionAdapter: Send + Sync {
    fn id(&self) -> &str;
    fn execute(
        &self,
        ctx: &Context,
        range: Range<usize>,
        work: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()>;
}

enum Policy {
    Auto,
    Forced(ExecutionPlan),
    Custom(Box<dyn ExecutionStrategy>),
}

/// Selection configuration, distinct from the crate's typed chart result.
#[must_use]
pub struct Execution {
    policy: Policy,
    threshold: usize,
    size: usize,
    memory_mb: Option<usize>,
    adapter: Option<Box<dyn ExecutionAdapter>>,
}

impl Execution {
    /// Provisional defaults. Group above 1,000 items or for expensive work.
    /// Known per-item sizes also get a 64 MiB target unless overridden.
    pub fn auto() -> Self {
        Self {
            policy: Policy::Auto,
            threshold: 1000,
            size: 250,
            memory_mb: None,
            adapter: None,
        }
    }
    pub fn direct() -> Self {
        Self {
            policy: Policy::Forced(ExecutionPlan::Direct),
            ..Self::auto()
        }
    }
    pub fn batched(size: usize) -> Self {
        Self {
            policy: Policy::Forced(ExecutionPlan::Batched(size)),
            ..Self::auto()
        }
    }
    pub fn custom(strategy: impl ExecutionStrategy + 'static) -> Self {
        Self {
            policy: Policy::Custom(Box::new(strategy)),
            ..Self::auto()
        }
    }
    pub fn adapter(mut self, adapter: impl ExecutionAdapter + 'static) -> Self {
        self.adapter = Some(Box::new(adapter));
        self
    }
    /// Automatic mode uses direct execution up to and including this count.
    pub fn batch_threshold(mut self, threshold: usize) -> Self {
        self.threshold = threshold;
        self
    }
    /// Preferred automatic group size. A tighter byte or replay limit wins.
    pub fn batch_size(mut self, size: usize) -> Self {
        self.size = size;
        self
    }
    /// Sets an estimated payload limit in MiB. Requires bytes_per_item.
    /// This does not cap allocator overhead or process memory.
    pub fn max_memory_mb(mut self, mb: usize) -> Self {
        self.memory_mb = Some(mb);
        self
    }

    /// Preview the same validated choice used at construction.
    pub fn select(&self, info: &WorkloadInfo) -> Result<ExecutionPlan> {
        if info.version.trim().is_empty()
            || info.max_replay == Some(0)
            || info.bytes_per_item == Some(0)
            || self.size == 0
            || self.threshold == 0
        {
            return Err(invalid(
                "nonempty data version and positive workload limits required",
            ));
        }
        let mut bound = info.max_replay.unwrap_or(usize::MAX);
        if self.memory_mb.is_some() && info.bytes_per_item.is_none() {
            return Err(invalid("memory budget requires bytes_per_item"));
        }
        if let Some(bytes) = info.bytes_per_item
            && (matches!(self.policy, Policy::Auto) || self.memory_mb.is_some())
        {
            let budget = self
                .memory_mb
                .unwrap_or(64)
                .checked_mul(1 << 20)
                .filter(|v| *v > 0)
                .ok_or_else(|| invalid("invalid memory budget"))?;
            bound = bound.min(budget / bytes);
            if bound == 0 && info.items > 0 {
                return Err(invalid("one item exceeds memory budget"));
            }
        }
        let plan = match &self.policy {
            Policy::Auto
                if info.items > 0
                    && (info.items > bound || info.items > self.threshold || info.expensive) =>
            {
                ExecutionPlan::Batched(self.size.min(bound))
            }
            Policy::Auto => ExecutionPlan::Direct,
            Policy::Forced(plan) => plan.clone(),
            Policy::Custom(strategy) => strategy.select(info)?,
        };
        if let ExecutionPlan::Custom { adapter, .. } = &plan
            && (adapter.trim().is_empty()
                || self.adapter.as_ref().is_none_or(|a| a.id() != adapter))
        {
            return Err(invalid("missing or mismatched custom adapter"));
        }
        let size = plan.size(info.items);
        if size == 0 && !matches!(plan, ExecutionPlan::Direct) || size.min(info.items) > bound {
            return Err(invalid("execution plan violates workload limits"));
        }
        Ok(plan)
    }
}

#[must_use]
pub struct ConfiguredFlow {
    flow: Flow,
    config: Execution,
}

impl Flow {
    /// Attach a policy only to the next explicit workload.
    pub fn execution(self, config: Execution) -> ConfiguredFlow {
        ConfiguredFlow { flow: self, config }
    }
}
impl ConfiguredFlow {
    /// Declare which contiguous slice the callback should process. The
    /// returned flow may be reused concurrently with independent run state.
    pub fn workload(
        self,
        id: &str,
        info: WorkloadInfo,
        work: impl Fn(&mut Scope<'_>, Range<usize>) -> Result<()> + Send + Sync + 'static,
    ) -> Result<Flow> {
        crate::check_name(id)?;
        let plan = self.config.select(&info)?;
        let adapter = if matches!(plan, ExecutionPlan::Custom { .. }) {
            self.config.adapter
        } else {
            None
        };
        Ok(self.flow.add_workload(
            id,
            Workload {
                info,
                plan,
                adapter,
                work: Box::new(work),
            },
        ))
    }
}

type Body = dyn Fn(&mut Scope<'_>, Range<usize>) -> Result<()> + Send + Sync;
pub(crate) struct Workload {
    info: WorkloadInfo,
    plan: ExecutionPlan,
    adapter: Option<Box<dyn ExecutionAdapter>>,
    work: Box<Body>,
}

impl Workload {
    pub(crate) fn describe(&self) -> Value {
        json!({"version":self.info.version,"items":self.info.items,"plan":self.plan})
    }
    fn apply(&self, scope: &mut Scope<'_>, range: Range<usize>) -> Result<()> {
        let Some(adapter) = &self.adapter else {
            return (self.work)(scope, range);
        };
        let ctx = scope.context().clone();
        let mut called = None;
        let outer = adapter.execute(&ctx, range.clone(), &mut || {
            let result = if called.is_some() {
                Err(invalid("adapter called work twice"))
            } else {
                ctx.check().and_then(|()| (self.work)(scope, range.clone()))
            };
            called = Some(result.clone());
            result
        });
        // An adapter cannot skip a range, swallow a failure, or publish a
        // partial write if it fails after the callback.
        outer?;
        called.ok_or_else(|| invalid("adapter skipped work"))?
    }

    pub(crate) fn advance(
        &self,
        run: &mut Run,
        ctx: &Context,
        resume: Option<crate::questions::Answered>,
    ) -> Result<Option<Value>> {
        let size = self.plan.size(self.info.items);
        let start = if let Some(previous) = resume {
            let next = previous.question["next"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| invalid("missing range cursor"))?;
            if previous.answer != previous.question
                || previous.question != self.progress(next)
                || next == 0
                || next >= self.info.items
                || next % size != 0
            {
                return Err(invalid("wrong workload acknowledgement"));
            }
            next
        } else {
            0
        };
        if self.info.items == 0 {
            return Ok(None);
        }
        let end = start.saturating_add(size).min(self.info.items);
        let mut scope = Scope::new(&run.state, None, ctx.clone());
        ctx.check()?;
        self.apply(&mut scope, start..end)?;
        ctx.check()?;
        let pending = scope.finish();
        if pending.question.is_some() || pending.stop {
            return Err(invalid("put questions and stops in a separate stage"));
        }
        run.commit(ctx, pending)?;
        Ok((end < self.info.items).then(|| self.progress(end)))
    }
    fn progress(&self, next: usize) -> Value {
        json!({"kind":"workload","next":next,"version":self.info.version,"items":self.info.items,"plan":self.plan})
    }
}
