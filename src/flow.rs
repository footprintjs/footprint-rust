mod build;
#[path = "registry.rs"]
mod registry;
mod walk;
pub use registry::{BudgetAssumptions, Registry};
#[path = "metadata.rs"]
mod metadata;
#[path = "flow_options.rs"]
mod options;
use crate::execution::{Machine, check_unique};
use crate::scope::Pending;
use crate::{
    Context, Error, FailurePolicy, Node, Phase, Result, Retry, Rule, Run, Scope, State, Stream,
};
pub use metadata::{BudgetStep, TimeBudget, Unbounded};
use serde_json::{Value, json};
use std::{collections::HashSet, time::Duration};

type StageBody = dyn Fn(&mut Scope<'_>) -> Result<()> + Send + Sync;
type Handler<T> = Box<dyn Fn(&mut Scope<'_>) -> Result<T> + Send + Sync>;
type Resume = Box<dyn Fn(&mut Scope<'_>, &Value) -> Result<()> + Send + Sync>;
use crate::Mapping;
pub(crate) type Factory = Box<dyn Fn(&Value, usize) -> Result<Flow> + Send + Sync>;

/// One invocation owns one attempt series. Retries start from the same committed state.
#[derive(Clone)]
pub struct Stage {
    pub(crate) id: String,
    body: std::sync::Arc<StageBody>,
    name: Option<String>,
    description: Option<String>,
    outside: Option<Value>,
    retry: Retry,
    configured_retry: bool,
    catch_into: Option<String>,
    tags: Vec<String>,
    converge: Option<String>,
    declared: Vec<String>,
    loop_target: Option<String>,
    stream: Option<String>,
    effect: Option<(String, String)>,
}

impl Stage {
    pub fn new(
        id: impl Into<String>,
        body: impl Fn(&mut Scope<'_>) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        Self {
            id: id.into(),
            body: std::sync::Arc::new(body),
            name: None,
            description: None,
            outside: None,
            retry: Retry::new(1),
            configured_retry: false,
            catch_into: None,
            tags: vec![],
            converge: None,
            declared: vec![],
            loop_target: None,
            stream: None,
            effect: None,
        }
    }
    /// Diagram-only target. Execution still follows the authored successor.
    pub fn converge_at(mut self, target: &str) -> Self {
        self.converge = Some(target.into());
        self
    }
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }
    pub fn describe(mut self, text: impl Into<String>) -> Self {
        self.description = Some(text.into());
        self
    }
    pub fn outside_inputs(mut self, inputs: Value) -> Self {
        self.outside = Some(inputs);
        self
    }
    /// Name possible writes for later analysis of unselected branches.
    pub fn writes(mut self, fields: &[&str]) -> Self {
        self.declared = fields.iter().map(|s| s.to_string()).collect();
        self
    }
    fn skipped(&self, ctx: &Context, parallel: bool) {
        if ctx.options.observers.is_empty() {
            return;
        }
        let paths = self
            .declared
            .iter()
            .map(|key| {
                if parallel {
                    let prefix = if ctx.options.qualify_branches {
                        ctx.id
                            .rsplit_once('/')
                            .map_or("", |(path, _)| &ctx.id[..=path.len()])
                    } else {
                        ""
                    };
                    format!("runs.{prefix}{}.{key}", self.id)
                } else {
                    key.clone()
                }
            })
            .collect::<Vec<_>>();
        ctx.emit(
            crate::EventKind::Skipped,
            json!({"stage":self.id,"paths":paths}),
        )
    }
    pub fn retry(mut self, retry: Retry) -> Self {
        self.retry = retry;
        self.configured_retry = true;
        self
    }
    pub fn tag(mut self, tag: impl Into<String>) -> Self {
        let name = tag.into();
        if !self.tags.contains(&name) {
            self.tags.push(name)
        }
        self
    }
    /// Follow an earlier stage when this branch wins a single-choice decision.
    pub fn loop_to(mut self, target: &str) -> Self {
        self.loop_target = Some(target.into());
        self
    }
    pub fn streaming(mut self, id: impl Into<String>) -> Self {
        self.stream = Some(id.into());
        self
    }
    pub fn touches(mut self, system: &str, idempotency_key: &str) -> Self {
        self.effect = Some((system.into(), idempotency_key.into()));
        self
    }
    fn node(&self) -> Node {
        let mut node = Node::new(
            &self.id,
            if self.stream.is_some() {
                "streaming"
            } else {
                "stage"
            },
        );
        if self.name.is_some()
            || self.description.is_some()
            || self.outside.is_some()
            || !self.declared.is_empty()
        {
            node.details = Some(
                json!({"name":self.name,"description":self.description,"outsideInputs":self.outside,"writes":self.declared}),
            )
        }
        if let Some(target) = &self.converge {
            node.details.get_or_insert_with(|| json!({}))["convergeAt"] = json!(target)
        }
        if let Some(key) = &self.catch_into {
            node.details.get_or_insert_with(|| json!({}))["catchError"] = json!({"into": key});
        }
        node.tags = self.tags.clone();
        node.loop_target = self.loop_target.clone();
        node.stream_id = self.stream.clone();
        node
    }
    fn validate(&self) -> Result<()> {
        if self.name.as_ref().is_some_and(|s| s.trim().is_empty())
            || self.stream.as_ref().is_some_and(|s| s.trim().is_empty())
            || self.outside.as_ref().is_some_and(|v| !v.is_object())
        {
            return Err(Error("invalid stage metadata".into()));
        }
        if let Some(key) = &self.catch_into {
            options::check_key(key)?;
        }
        if self.retry.attempts == 0 {
            return Err(Error("attempts must be positive".into()));
        }
        if let Some((system, key)) = &self.effect
            && (system.trim().is_empty() || !crate::effects::valid_key(key))
        {
            return Err(Error("invalid system or idempotency key".into()));
        }
        Ok(())
    }
    pub(crate) fn display_path(&self, ctx: &Context) -> String {
        let path = ctx.id.split('#').next().unwrap_or(&self.id);
        let prefix = path.strip_suffix(&self.id).unwrap_or_default();
        format!("{prefix}{}", self.name.as_ref().unwrap_or(&self.id))
    }
    pub(crate) fn prepare(
        &self,
        base: &State,
        parent: Option<&State>,
        mut ctx: Context,
        answers: &[crate::questions::Answered],
    ) -> (Result<()>, Pending) {
        if let Err(error) = ctx.refusal.check() {
            return (Err(error), Pending::default());
        }
        if let Some(slot) = &ctx.progress {
            let _ = ctx.publish(|| {
                let mut saved = slot.lock().unwrap();
                saved.started = true;
                saved.ended = false;
            });
        }
        let start = (!ctx.options.observers.is_empty()).then(std::time::Instant::now);
        if start.is_some() {
            let declared = if parent.is_some() {
                let name = if ctx.options.qualify_branches {
                    ctx.id.split('#').next().unwrap_or(&self.id)
                } else {
                    &self.id
                };
                json!(
                    self.declared
                        .iter()
                        .map(|key| format!("runs.{name}.{key}"))
                        .collect::<Vec<_>>()
                )
            } else {
                json!(self.declared)
            };
            ctx.emit(
                crate::EventKind::StageStart,
                json!({"stage":self.id,"declared":declared}),
            );
        }
        ctx.stream_id = self.stream.clone();
        if let Some((system, key)) = &self.effect {
            ctx.attempt.idempotency_key = Some(key.clone());
            ctx.emit(
                crate::EventKind::Touches,
                json!({"system":system,"keyPresent":true}),
            )
        }
        if ctx.stream_id.is_some() {
            ctx.stream(Stream::Start)
        }
        let mut last = None;
        let mut result = ctx.attempts("stage", &self.id, &self.retry, |attempt| {
            let mut scope = Scope::new(base, parent, attempt.clone());
            scope.checkpoint()?;
            scope.answers = crate::questions::Answers::start(answers);
            let result = (self.body)(&mut scope).map_err(|e| e.at_callback(&ctx));
            let unused = scope
                .answers
                .as_ref()
                .is_some_and(|answers| answers.unused());
            attempt.check()?;
            let paused = scope.pending.question.is_some();
            last = Some(scope);
            if unused && result.is_ok() {
                return Err(Error("stage did not consume its resume answer".into()));
            }
            if paused {
                attempt
                    .paused_attempt
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                Ok(())
            } else {
                result
            }
        });
        // Keep the final attempt open until the retry policy has decided.
        // Seal it once so its own writes and recovery replay as a single commit.
        let mut pending = if let Some(mut scope) = last {
            if let Some(key) = &self.catch_into
                && scope.pending.question.is_none()
            {
                result = match result {
                    Err(error) if error.origin().is_some() => scope.keep_error(key, &error),
                    Ok(()) => scope.clear_caught(Some(key)),
                    other => other,
                };
            }
            scope.finish()
        } else {
            Pending::default()
        };
        if ctx.stream_id.is_some() {
            ctx.stream(Stream::End)
        }
        if let Some(bundle) = &mut pending.bundle {
            if let Some(outside) = &self.outside {
                let mut merged = outside.clone();
                if let Some(active) = bundle.outside_inputs.take() {
                    crate::mapping::mapped_value(&mut merged, active)
                }
                bundle.outside_inputs = Some(merged)
            }
            bundle.tags = self.tags.clone()
        }
        if let Some(start) = start {
            let status = if pending.question.is_some() {
                "paused"
            } else if result.is_ok() {
                "ok"
            } else {
                "failed"
            };
            let _ = ctx.publish(|| {
                if let Some(slot) = &ctx.progress {
                    slot.lock().unwrap().ended = true;
                }
                ctx.emit(
                    crate::EventKind::StageEnd,
                    json!({"status":status,"durationMicros":start.elapsed().as_micros()as u64}),
                );
            });
        }
        (result, pending)
    }
}

type Resolver = Box<dyn Fn(&Context) -> Result<Flow> + Send + Sync>;

enum Child {
    Ready(Flow),
    Dynamic(Handler<Flow>),
    Lazy(Resolver),
}
enum Step {
    Stage(Box<Stage>),
    Decide(String, Handler<String>, Vec<Stage>, Option<String>),
    Select(
        String,
        Handler<Vec<String>>,
        Vec<Stage>,
        Option<FailurePolicy>,
    ),
    Fork(Vec<Stage>, Option<FailurePolicy>),
    Loop(String, String, Handler<bool>),
    Mount(String, Child, Box<Mapping>),
    Each(String, String, String, usize, Factory, FailurePolicy),
    Pause(String, Handler<Option<Value>>, Resume),
    Workload(String, Box<crate::strategy::Workload>),
}
impl Step {
    fn id(&self) -> Option<&str> {
        match self {
            Self::Stage(s) => Some(&s.id),
            Self::Decide(id, ..)
            | Self::Select(id, ..)
            | Self::Loop(id, ..)
            | Self::Mount(id, ..)
            | Self::Each(id, ..)
            | Self::Pause(id, ..)
            | Self::Workload(id, ..) => Some(id),
            Self::Fork(..) => None,
        }
    }
    fn describe(&self) -> Node {
        let id = self.id().unwrap_or("fork");
        let mut n = Node::new(id, "stage");
        match self {
            Self::Stage(s) => return s.node(),
            Self::Decide(_, _, b, _) | Self::Select(_, _, b, _) | Self::Fork(b, _) => {
                n.kind = match self {
                    Self::Decide(..) => "decider",
                    Self::Select(..) => "selector",
                    _ => "fork",
                }
                .into();
                n.children = b.iter().map(Stage::node).collect()
            }
            Self::Loop(_, target, _) => {
                n.kind = "loop".into();
                n.loop_target = Some(target.clone());
            }
            Self::Mount(_, c, map) => {
                n.details = Some(map.describe());
                n.kind = "subflow".into();
                if let Some(info) = &mut n.details {
                    info["resolution"] = json!(match c {
                        Child::Ready(_) => "eager",
                        Child::Lazy(_) => "lazy",
                        Child::Dynamic(_) => "dynamic",
                    })
                }
                if let Child::Ready(f) = c {
                    n.children = f.nodes()
                }
            }
            Self::Each(_, source, into, max, ..) => {
                n.kind = "parallelForEach".into();
                n.details = Some(json!({"source":source,"into":into,"maxBranches":max}));
            }
            Self::Pause(..) => n.kind = "pausable".into(),
            Self::Workload(_, work) => {
                n.kind = "workload".into();
                n.details = Some(work.describe());
            }
        }
        n
    }
}

type ItemProjection = Box<dyn Fn(usize, &State) -> Result<Value> + Send + Sync>;
#[derive(Default)]
#[must_use]
pub struct Flow {
    projections: std::collections::BTreeMap<String, ItemProjection>,
    steps: Vec<Step>,
    settings: std::collections::BTreeMap<usize, options::Settings>,
    pub(crate) schema: Option<crate::Contract>,
    pub(crate) budget: Option<Duration>,
}
impl Run {
    pub(crate) fn keep_child(&mut self, id: &str, child: Run) {
        if let Some(prev) = self.children.insert(id.into(), child)
            && let Some(address) = prev.placement.clone().or_else(|| {
                prev.record
                    .commit_log
                    .first()
                    .map(|b| b.runtime_stage_id.clone())
            })
        {
            self.children.insert(address, prev);
        }
    }
}
