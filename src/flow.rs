#[path = "registry.rs"]
mod registry;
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
impl Flow {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn stage(
        self,
        id: impl Into<String>,
        body: impl Fn(&mut Scope<'_>) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.then(Stage::new(id, body))
    }
    pub fn then(mut self, stage: Stage) -> Self {
        self.steps.push(Step::Stage(Box::new(stage)));
        self
    }
    pub fn streaming(
        self,
        id: &str,
        stream: &str,
        body: impl Fn(&mut Scope<'_>) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.then(Stage::new(id, body).streaming(stream))
    }
    pub fn decide(
        mut self,
        id: impl Into<String>,
        choose: impl Fn(&mut Scope<'_>) -> Result<String> + Send + Sync + 'static,
        branches: Vec<Stage>,
    ) -> Self {
        self.steps
            .push(Step::Decide(id.into(), Box::new(choose), branches, None));
        self
    }
    pub fn decide_or(
        mut self,
        id: &str,
        choose: impl Fn(&mut Scope<'_>) -> Result<String> + Send + Sync + 'static,
        branches: Vec<Stage>,
        fallback: &str,
    ) -> Self {
        self.steps.push(Step::Decide(
            id.into(),
            Box::new(choose),
            branches,
            Some(fallback.into()),
        ));
        self
    }
    pub fn decide_rules(
        self,
        id: &str,
        rules: Vec<Rule>,
        fallback: &str,
        branches: Vec<Stage>,
    ) -> Self {
        let default = fallback.to_owned();
        self.decide_or(
            id,
            move |s| crate::decide(s, &rules, &default),
            branches,
            fallback,
        )
    }
    pub fn select(
        self,
        id: &str,
        choose: impl Fn(&mut Scope<'_>) -> Result<Vec<String>> + Send + Sync + 'static,
        branches: Vec<Stage>,
    ) -> Self {
        let mut f = self;
        f.steps
            .push(Step::Select(id.into(), Box::new(choose), branches, None));
        f
    }
    pub fn select_with(
        mut self,
        id: &str,
        choose: impl Fn(&mut Scope<'_>) -> Result<Vec<String>> + Send + Sync + 'static,
        branches: Vec<Stage>,
        policy: FailurePolicy,
    ) -> Self {
        self.steps.push(Step::Select(
            id.into(),
            Box::new(choose),
            branches,
            Some(policy),
        ));
        self
    }
    pub fn select_rules(self, id: &str, rules: Vec<Rule>, branches: Vec<Stage>) -> Self {
        self.select(id, move |s| crate::select(s, &rules), branches)
    }
    pub fn fork(self, stages: Vec<Stage>) -> Self {
        let mut f = self;
        f.steps.push(Step::Fork(stages, None));
        f
    }
    pub fn fork_with(mut self, stages: Vec<Stage>, policy: FailurePolicy) -> Self {
        self.steps.push(Step::Fork(stages, Some(policy)));
        self
    }
    pub fn repeat_until(
        mut self,
        id: impl Into<String>,
        target: impl Into<String>,
        until: impl Fn(&mut Scope<'_>) -> Result<bool> + Send + Sync + 'static,
    ) -> Self {
        self.steps
            .push(Step::Loop(id.into(), target.into(), Box::new(until)));
        self
    }
    pub fn subflow(
        self,
        id: impl Into<String>,
        child: Flow,
        input: &[(&str, &str)],
        output: &[(&str, &str)],
    ) -> Self {
        self.subflow_with(id, child, Mapping::fields(input, output))
    }
    pub fn lazy_subflow(
        self,
        id: &str,
        resolve: impl Fn() -> Result<Flow> + Send + Sync + 'static,
        input: &[(&str, &str)],
        output: &[(&str, &str)],
    ) -> Self {
        self.lazy_subflow_with(id, resolve, Mapping::fields(input, output))
    }
    pub fn subflow_with(mut self, id: impl Into<String>, child: Flow, mapping: Mapping) -> Self {
        self.steps.push(Step::Mount(
            id.into(),
            Child::Ready(child),
            Box::new(mapping),
        ));
        self
    }
    /// Resolve a native graph from this invocation's parent state. Resolve
    /// again on restore and check its shape before resuming child work.
    pub fn dynamic_subflow(
        mut self,
        id: &str,
        resolve: impl Fn(&mut Scope<'_>) -> Result<Flow> + Send + Sync + 'static,
        mapping: Mapping,
    ) -> Self {
        self.steps.push(Step::Mount(
            id.into(),
            Child::Dynamic(Box::new(resolve)),
            Box::new(mapping),
        ));
        self
    }
    pub fn lazy_subflow_with(
        mut self,
        id: &str,
        resolve: impl Fn() -> Result<Flow> + Send + Sync + 'static,
        mapping: Mapping,
    ) -> Self {
        self.steps.push(Step::Mount(
            id.into(),
            Child::Lazy(Box::new(move |_| resolve())),
            Box::new(mapping),
        ));
        self
    }
    /// Project only successful per-item results, keeping null slots for failures.
    pub fn item_output(
        mut self,
        id: &str,
        project: impl Fn(usize, &State) -> Result<Value> + Send + Sync + 'static,
    ) -> Self {
        self.projections.insert(id.into(), Box::new(project));
        self
    }
    /// Execute bounded child flows and collect their outputs in input order.
    /// Use `start` and `resume` for pausable items. Waiting items are offered
    /// in index order. On resume only the current item's factory is called
    /// again. It must recreate the same graph from the saved input and index.
    pub fn parallel_for_each(
        mut self,
        id: &str,
        source: &str,
        into: &str,
        max: usize,
        policy: FailurePolicy,
        build: impl Fn(&Value, usize) -> Result<Flow> + Send + Sync + 'static,
    ) -> Self {
        self.steps.push(Step::Each(
            id.into(),
            source.into(),
            into.into(),
            max,
            Box::new(build),
            policy,
        ));
        self
    }
    pub(crate) fn add_workload(mut self, id: &str, work: crate::strategy::Workload) -> Self {
        self.steps.push(Step::Workload(id.into(), Box::new(work)));
        self
    }
    pub fn pausable(
        mut self,
        id: &str,
        ask: impl Fn(&mut Scope<'_>) -> Result<Option<Value>> + Send + Sync + 'static,
        resume: impl Fn(&mut Scope<'_>, &Value) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.steps
            .push(Step::Pause(id.into(), Box::new(ask), Box::new(resume)));
        self
    }
    pub fn budget(mut self, budget: Duration) -> Self {
        self.budget = Some(budget);
        self
    }
    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }
    pub fn nodes(&self) -> Vec<Node> {
        self.steps
            .iter()
            .enumerate()
            .map(|(i, step)| {
                let mut node = step.describe();
                if let Some(settings) = self.settings.get(&(i + 1)) {
                    settings.describe(node.details.get_or_insert_with(|| json!({})));
                }
                node
            })
            .collect()
    }

    pub fn graph(&self) -> Value {
        self.shape(false)
    }

    pub(crate) fn checkpoint_shape(&self) -> Value {
        // Leave room under the JSON reader limit for frames and metadata.
        // Bound linear nesting before constructing a long chain of Values.
        self.shape(self.exceeds_link_depth(64))
    }

    fn shape(&self, flat: bool) -> Value {
        let mut shape = json!({"nodes":self.nodes(),"schema":self.schema,"budget":self.budget,"spec":null,"projections":self.projections.keys().collect::<Vec<_>>()});
        shape["spec"] = self.build_spec(flat);
        shape
    }

    pub(crate) fn matches_checkpoint_shape(&self, saved: &Value) -> bool {
        let mut expected = self.checkpoint_shape();
        // Some older linked charts were still small enough to be read.
        // Check the full node tree before rebuilding that legacy layout.
        if expected["spec"].is_array()
            && saved["spec"].is_object()
            && expected["nodes"] == saved["nodes"]
        {
            expected["spec"] = self.to_spec();
        }
        &expected == saved
    }
    pub fn validate(&self) -> Result<()> {
        self.validate_settings()?;
        if let Some(schema) = &self.schema {
            crate::contract::check_schema(&schema.input)?;
            crate::contract::check_schema(&schema.output)?;
        }
        if let Some(limit) = self.budget {
            if limit.is_zero() {
                return Err(Error("budget must be positive".into()));
            }
            let report = self.time_budget();
            if report.over {
                return Err(Error(format!(
                    "declared {}ms exceeds budget {}ms",
                    report.known_ms,
                    limit.as_millis()
                )));
            }
        }
        if self.projections.keys().any(|name| {
            !self
                .steps
                .iter()
                .any(|step| matches!(step,Step::Each(id,..) if id==name))
        }) {
            return Err(Error("no fanout for item projection".into()));
        }
        let mut names = HashSet::new();
        for (pos, step) in self.steps.iter().enumerate() {
            if let Some(id) = step.id() {
                check_unique(&mut names, id)?
            }
            match step {
                Step::Stage(s) => {
                    if s.converge.is_some() {
                        return Err(Error("converge_at requires a branch".into()));
                    }
                    if s.loop_target.is_some() {
                        return Err(Error("loop_to requires a decider branch".into()));
                    }
                    s.validate()?
                }
                Step::Decide(_, _, branches, _)
                | Step::Select(_, _, branches, _)
                | Step::Fork(branches, _) => {
                    if branches.is_empty() {
                        return Err(Error("empty branch list".into()));
                    }
                    for stage in branches {
                        stage.validate()?;
                        if stage.catch_into.is_some() && !matches!(step, Step::Decide(..)) {
                            return Err(Error(
                                "a parallel branch cannot catch into the parent".into(),
                            ));
                        }
                        if let Some(target) = &stage.converge
                            && !self.steps[pos + 1..].iter().any(|s| s.id() == Some(target))
                        {
                            return Err(Error("missing diagram target".into()));
                        }
                        if let Some(target) = &stage.loop_target
                            && (!matches!(step, Step::Decide(..))
                                || !self.steps[..=pos].iter().any(|s| s.id() == Some(target)))
                        {
                            return Err(Error(format!("invalid branch loop target {target}")));
                        }
                        check_unique(&mut names, &stage.id)?
                    }
                    if let Step::Decide(_, _, _, Some(fallback)) = step
                        && !branches.iter().any(|s| s.id == *fallback)
                    {
                        return Err(Error(format!("unknown default branch {fallback}")));
                    }
                }
                Step::Loop(_, target, _)
                    if !self.steps[..pos].iter().any(|s| s.id() == Some(target)) =>
                {
                    return Err(Error(format!("invalid loop target {target}")));
                }
                Step::Mount(_, c, map) => {
                    map.validate()?;
                    if let Child::Ready(child) = c {
                        child.validate()?
                    }
                }
                Step::Each(_, _, _, 0, ..) => {
                    return Err(Error("maxBranches must be positive".into()));
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(crate) fn walk_child(
        &self,
        run: &mut Run,
        m: &mut Machine,
        prefix: &str,
        depth: usize,
    ) -> Result<()> {
        self.walk(run, m, prefix, depth)?;
        m.root.check()?;
        if m.paused.is_none()
            && let Some(schema) = &self.schema
        {
            crate::validate_schema(&schema.output, &Value::Object(run.state.clone()))?
        }
        Ok(())
    }
    pub(crate) fn walk(
        &self,
        run: &mut Run,
        m: &mut Machine,
        prefix: &str,
        depth: usize,
    ) -> Result<()> {
        if depth > m.root.options.max_depth {
            return Err(Error("subflow depth exceeded".into()));
        }
        m.branch_results = None;
        let mut pc = 0;
        let mut resume = None;
        let mut placement = None;
        let mut items = None;
        let mut waits = std::collections::VecDeque::new();
        if let Some(frame) = m.frames.pop_front() {
            pc = frame.pc;
            if !matches!(
                self.steps.get(pc),
                Some(
                    Step::Mount(..)
                        | Step::Pause(..)
                        | Step::Workload(..)
                        | Step::Stage(..)
                        | Step::Decide(..)
                        | Step::Fork(..)
                        | Step::Select(..)
                        | Step::Each(..)
                )
            ) {
                return Err(Error("invalid checkpoint position".into()));
            }
            *run = frame.run;
            frame.placements.restore(run)?;
            waits = frame.waits;
            items = frame.items;
            m.branch_results = frame.branch_results;
            placement = frame.placement;
            resume = Some(frame.address)
        }
        while let Some(step) = self.steps.get(pc) {
            m.root.check()?;
            // On resume, the frame already contains finished sibling results.
            if resume.is_none() {
                m.branch_results = None;
            }
            let settings = self.settings.get(&(pc + 1));
            let key = settings.and_then(|s| s.catch_into.as_deref());
            match step {
                Step::Stage(s) => {
                    if let Some(address) = resume.take() {
                        if address.split('#').next() != Some(format!("{prefix}{}", s.id).as_str()) {
                            return Err(Error("interrupt address mismatch".into()));
                        }
                        m.root
                            .at(&address)
                            .emit(crate::EventKind::Resume, Value::Null);
                        m.answers.push(
                            m.answer
                                .take()
                                .ok_or_else(|| Error("missing interrupt answer".into()))?,
                        );
                    }
                    let ctx = m.next(prefix, &s.id)?;
                    let (result, mut pending) =
                        s.prepare(&run.state, None, ctx.clone(), &m.answers);
                    result?;
                    let stop = pending.stop;
                    let question = pending.question.take();
                    if question.is_some() {
                        m.answers = std::mem::take(&mut pending.prior);
                    }
                    run.commit(&ctx, pending)?;
                    if let Some(data) = question {
                        ctx.emit(crate::EventKind::Pause, Value::Null);
                        m.pause(format!("{prefix}{}", s.id), data);
                        m.capture(pc, run, ctx.id);
                        return Ok(());
                    }
                    m.answers.clear();
                    if stop {
                        break;
                    }
                }
                Step::Decide(id, choose, branches, fallback) => {
                    let s = if let Some(address) = resume.take() {
                        m.answers.push(
                            m.answer
                                .take()
                                .ok_or_else(|| Error("missing decision answer".into()))?,
                        );
                        branches
                            .iter()
                            .find(|b| address.starts_with(&format!("{prefix}{}#", b.id)))
                            .ok_or_else(|| Error("unknown waiting branch".into()))?
                    } else {
                        let ctx = m.next(prefix, id)?;
                        let (choice, evidence) = run.invoke(&ctx, |scope| {
                            scope.resolving = true;
                            let choice = choose(scope)?;
                            Ok((choice, scope.decision.take()))
                        })?;
                        let s = branches
                            .iter()
                            .find(|s| s.id == choice)
                            .or_else(|| branches.iter().find(|s| Some(&s.id) == fallback.as_ref()))
                            .ok_or_else(|| Error(format!("unknown branch {choice} at {id}")))?;
                        let mut dispatch = json!({"selected":s.id});
                        let mut decision = evidence.unwrap_or_else(|| json!({}));
                        decision["chosen"] = json!(s.id);
                        if s.id != choice {
                            // A dynamic return can contain application data.
                            let returned = if ctx.hidden().is_empty() {
                                choice.chars().take(128).collect::<String>()
                            } else {
                                "REDACTED".into()
                            };
                            for event in [&mut decision, &mut dispatch] {
                                event["fellBack"] = json!(true);
                                event["returned"] = json!(returned);
                            }
                            decision.as_object_mut().unwrap().remove("defaultLabel");
                        } else if let Some(winner) =
                            decision["rules"].as_array().and_then(|rows| rows.last())
                            && winner["matched"] == true
                            && winner["branch"] == s.id
                        {
                            if let Some(label) = winner.get("label").cloned() {
                                decision["ruleLabel"] = label;
                            }
                            decision.as_object_mut().unwrap().remove("defaultLabel");
                        }
                        if decision.get("rules").is_some() || s.id != choice {
                            ctx.emit(crate::EventKind::Decision, decision);
                        }
                        ctx.emit(crate::EventKind::Branch, dispatch);
                        m.controls("decision", 1);
                        for other in branches.iter().filter(|b| b.id != s.id) {
                            other.skipped(&ctx, false)
                        }
                        s
                    };
                    let ctx = m.next(prefix, &s.id)?;
                    if !m.answers.is_empty() {
                        ctx.emit(crate::EventKind::Resume, Value::Null)
                    }
                    let (result, mut pending) =
                        s.prepare(&run.state, None, ctx.clone(), &m.answers);
                    result?;
                    let stop = pending.stop;
                    let question = pending.question.take();
                    if question.is_some() {
                        m.answers = std::mem::take(&mut pending.prior);
                    }
                    run.commit(&ctx, pending)?;
                    if let Some(data) = question {
                        ctx.emit(crate::EventKind::Pause, Value::Null);
                        m.pause(format!("{prefix}{}", s.id), data);
                        m.capture(pc, run, ctx.id);
                        return Ok(());
                    }
                    m.answers.clear();
                    if stop {
                        break;
                    }
                    if let Some(target) = &s.loop_target {
                        m.back_edge(prefix, target)?;
                        pc = self.steps[..=pc]
                            .iter()
                            .position(|n| n.id() == Some(target))
                            .ok_or_else(|| Error("branch loop target missing".into()))?;
                        continue;
                    }
                }
                Step::Select(id, choose, branches, policy) => {
                    let selected = if resume.take().is_some() {
                        waits
                            .iter()
                            .map(|w: &crate::execution::BranchWait| w.name.clone())
                            .collect()
                    } else {
                        let ctx = m.next(prefix, id)?;
                        let selected = run.invoke(&ctx, choose)?;
                        ctx.emit(crate::EventKind::Branches, json!(selected));
                        m.controls(
                            "selection",
                            branches.iter().filter(|b| selected.contains(&b.id)).count(),
                        );
                        for other in branches.iter().filter(|b| !selected.contains(&b.id)) {
                            other.skipped(&ctx, true)
                        }
                        selected
                    };
                    run.fork(
                        m,
                        prefix,
                        branches
                            .iter()
                            .filter(|s| selected.contains(&s.id))
                            .collect(),
                        policy.unwrap_or(m.root.options.failure_policy),
                        std::mem::take(&mut waits),
                        pc,
                    )?;
                    if m.paused.is_some() {
                        return Ok(());
                    }
                }
                Step::Fork(branches, policy) => {
                    resume.take();
                    run.fork(
                        m,
                        prefix,
                        branches.iter().collect(),
                        policy.unwrap_or(m.root.options.failure_policy),
                        std::mem::take(&mut waits),
                        pc,
                    )?;
                    if m.paused.is_some() {
                        return Ok(());
                    }
                }
                Step::Loop(id, target, until) => {
                    let ctx = m.next(prefix, id)?;
                    let done = run.invoke(&ctx, until)?;
                    ctx.emit(
                        crate::EventKind::Loop,
                        json!({"target":target,"repeat":!done}),
                    );
                    if !done {
                        m.back_edge(prefix, target)?;
                        pc = self.steps[..pc]
                            .iter()
                            .position(|s| s.id() == Some(target))
                            .ok_or_else(|| Error("loop target missing".into()))?;
                        continue;
                    }
                }
                Step::Workload(id, work) => {
                    let answer = if let Some(address) = resume.take() {
                        if address.split('#').next() != Some(format!("{prefix}{id}").as_str()) {
                            return Err(Error("workload address mismatch".into()));
                        }
                        m.root
                            .at(&address)
                            .emit(crate::EventKind::Resume, Value::Null);
                        Some(
                            m.answer
                                .take()
                                .ok_or_else(|| Error("missing workload acknowledgement".into()))?,
                        )
                    } else {
                        None
                    };
                    let ctx = m.next(prefix, id)?;
                    if let Some(progress) = work.advance(run, &ctx, answer)? {
                        ctx.emit(crate::EventKind::Pause, Value::Null);
                        m.pause(format!("{prefix}{id}"), progress);
                        m.capture(pc, run, ctx.id);
                        return Ok(());
                    }
                }
                Step::Pause(id, ask, continue_with) => {
                    let ctx = m.next(prefix, id)?;
                    if resume.take().is_some() {
                        let answer = m
                            .answer
                            .take()
                            .ok_or_else(|| Error("missing resume input".into()))?;
                        ctx.emit(crate::EventKind::Resume, Value::Null);
                        run.invoke(&ctx, |s| continue_with(s, &answer.answer))?;
                    } else if let Some(data) = run.invoke(&ctx, ask)? {
                        ctx.emit(crate::EventKind::Pause, Value::Null);
                        m.pause(format!("{prefix}{id}"), data);
                        m.capture(pc, run, ctx.id);
                        return Ok(());
                    }
                }
                Step::Mount(id, child, mapping) => {
                    let loading = resume.take();
                    let ctx = if let Some(addr) = &loading {
                        m.root.at(addr)
                    } else {
                        m.next(prefix, id)?
                    };
                    m.current.clone_from(&ctx.id);
                    let mounted = (|| -> Result<()> {
                        let mut parent = Scope::new(&run.state, None, ctx.clone());
                        let lazy;
                        let flow = match child {
                            Child::Ready(flow) => flow,
                            Child::Dynamic(resolve) => {
                                lazy = resolve(&mut parent).map_err(|e| e.at_callback(&ctx))?;
                                lazy.validate()?;
                                ctx.emit(
                                    crate::EventKind::Structure,
                                    json!({"nodes":lazy.nodes()}),
                                );
                                &lazy
                            }
                            Child::Lazy(resolve) => {
                                lazy = resolve(&ctx).map_err(|e| e.at_callback(&ctx))?;
                                lazy.validate()?;
                                &lazy
                            }
                        };
                        let mut inner = Run::default();
                        let mut child_context = m.root.child(&ctx.id);
                        let mut legacy_merges = Vec::new();
                        let inputs = if let Some(saved) = placement.take() {
                            if !flow.matches_checkpoint_shape(&saved.shape) {
                                return Err(Error("child implementation changed".into()));
                            }
                            parent.reads = saved.reads;
                            parent.read_attempts = saved.attempts;
                            legacy_merges = saved.legacy_merges;
                            parent.pending = saved.pending.restored();
                            saved.seed
                        } else {
                            let mut seed =
                                Scope::new(&inner.state, None, child_context.at(&ctx.id));
                            mapping.seed(&mut parent, &mut seed)?;
                            let seed = seed.finish();
                            if let Some(bundle) = seed.apply(&mut inner.state)
                                && !bundle.trace.is_empty()
                            {
                                if !child_context.options.observers.is_empty() {
                                    child_context.at(&ctx.id).emit(
                                        crate::EventKind::Commit,
                                        json!({"writes":bundle.trace,"seed":true}),
                                    );
                                }
                                inner.record.commit_log.push(bundle)
                            }
                            inner.state.clone()
                        };
                        child_context.bind(flow, inputs.clone())?;
                        if !ctx.options.observers.is_empty() {
                            ctx.emit(
                                crate::EventKind::Mount,
                                json!({"id":id,"resuming":loading.is_some()}),
                            );
                        }
                        if ctx.options.capture.handoffs && !ctx.options.observers.is_empty() {
                            ctx.emit(crate::EventKind::Handoff,json!({"direction":"in","child":ctx.id,"mapping":mapping.describe(),"reads":parent.reads,"keys":inputs.keys().collect::<Vec<_>>()}))
                        }
                        if let Some(log) = &child_context.log {
                            log.open(&inner.record.initial_state, Some(id))?;
                            let initial = if loading.is_some() {
                                &m.frames
                                    .front()
                                    .ok_or_else(|| Error("missing child checkpoint".into()))?
                                    .run
                                    .record
                            } else {
                                &inner.record
                            };
                            for b in &initial.commit_log {
                                log.commit(b)?
                            }
                        }
                        let outer = std::mem::replace(&mut m.root, child_context);
                        let result =
                            flow.walk_child(&mut inner, m, &format!("{prefix}{id}/"), depth + 1);
                        let child_context = std::mem::replace(&mut m.root, outer);
                        if let Some(log) = &child_context.log {
                            log.close(if result.is_err() {
                                "failed"
                            } else if m.paused.is_some() {
                                "paused"
                            } else {
                                "ok"
                            })?
                        }
                        if let Err(error) = result {
                            inner.placement = Some(ctx.id.clone());
                            run.attach_child(&ctx, id, inner)?;
                            return Err(error);
                        }
                        if m.paused.is_some() {
                            let saved = crate::execution::Placement {
                                seed: inputs,
                                reads: parent.reads,
                                attempts: parent.read_attempts,
                                pending: parent.pending,
                                legacy_merges,
                                shape: flow.checkpoint_shape(),
                            };
                            m.capture(pc, run, ctx.id.clone());
                            m.paused
                                .as_mut()
                                .unwrap()
                                .frames_mut()
                                .front_mut()
                                .unwrap()
                                .placement = Some(saved);
                            return Ok(());
                        }
                        ctx.check()?;
                        m.current.clone_from(&ctx.id);
                        let table = m.branch_results.take();
                        parent.clear_caught(key)?;
                        inner.placement = Some(ctx.id.clone());
                        if let Err(error) =
                            mapping.apply(id, &inner.state, table.as_ref(), &mut parent)
                        {
                            run.attach_child(&ctx, id, inner)?;
                            return Err(error);
                        }
                        ctx.refusal.check()?;
                        let mut pending = parent.finish();
                        if !legacy_merges.is_empty() {
                            crate::execution::finish_legacy_merges(
                                &run.record,
                                &mut pending,
                                &legacy_merges,
                            )?;
                        }
                        if ctx.options.capture.handoffs && !ctx.options.observers.is_empty() {
                            ctx.emit(crate::EventKind::Handoff,json!({"direction":"out","child":ctx.id,"mapping":mapping.describe(),"writes":pending.bundle.as_ref().map(|b|b.trace.iter().map(|t|&t.path).collect::<Vec<_>>())}))
                        }
                        if mapping.require_commit
                            && pending.bundle.as_ref().is_none_or(|b| b.trace.is_empty())
                        {
                            return Err(Error(format!("no recorded settlement for {id}")));
                        }
                        run.attach_child(&ctx, id, inner)?;
                        run.commit(&ctx, pending)?;
                        run.phase(&ctx, Phase::Exit)
                    })();
                    if let Err(error) = mounted {
                        run.boundary_failure(&ctx, m, key, error)?;
                    }
                    if m.paused.is_some() {
                        return Ok(());
                    }
                }
                Step::Each(id, source, into, max, build, policy) => {
                    let ctx = match resume.take() {
                        Some(address) if items.is_some() => m.root.at(&address),
                        Some(_) => return Err(Error("missing item checkpoint".into())),
                        None => m.next(prefix, id)?,
                    };
                    let result = (|| -> Result<()> {
                        let mut scope = Scope::new(&run.state, None, ctx.clone());
                        let (mut batch, jobs) = if let Some(mut batch) = items.take() {
                            let i = batch
                                .next()
                                .ok_or_else(|| Error("no waiting item".into()))?;
                            if batch.policy != *policy || i >= batch.len || batch.len > *max {
                                return Err(Error("item policy or index changed".into()));
                            }
                            // During suspension the source is immutable. Resolve just the
                            // requested input without observing the whole array again.
                            let mut parts = source.split('.');
                            let item = scope
                                .peek(parts.next().unwrap())
                                .and_then(|v| crate::scope::descend(v, parts))
                                .and_then(|v| v.get(i))
                                .ok_or_else(|| Error("missing item input".into()))?;
                            let flow = build(item, i).map_err(|e| e.at_callback(&ctx))?;
                            let item = item.clone();
                            scope.reads = std::mem::take(&mut batch.reads);
                            (*batch, vec![(i, format!("{id}~{i}"), flow, item)])
                        } else {
                            let inputs = scope
                                .read(source)?
                                .as_array()
                                .ok_or_else(|| Error(format!("{source} must be an array")))?;
                            if inputs.len() > *max {
                                ctx.emit(
                                    crate::EventKind::Truncated,
                                    json!({"total":inputs.len(),"kept":max}),
                                );
                            }
                            let jobs = inputs
                                .iter()
                                .take(*max)
                                .enumerate()
                                .map(|(i, item)| {
                                    Ok((
                                        i,
                                        format!("{id}~{i}"),
                                        build(item, i).map_err(|e| e.at_callback(&ctx))?,
                                        item.clone(),
                                    ))
                                })
                                .collect::<Result<Vec<_>>>()?;
                            (
                                crate::parallel::ItemBatch::new(
                                    jobs.len(),
                                    run.record.commit_log.len(),
                                    *policy,
                                ),
                                jobs,
                            )
                        };
                        let mut fan = Run::default();
                        let result = fan.fanout(
                            m,
                            prefix,
                            jobs,
                            &mut batch,
                            depth,
                            settings.and_then(|s| s.limit),
                        );
                        run.record.commit_log.extend(fan.record.commit_log);
                        // Finish the source borrow before transferring completed children.
                        if let Err(error) = result {
                            let pending = scope.finish();
                            for (name, child) in fan.children {
                                run.attach_child(&ctx, &name, child)?;
                            }
                            if error.origin().is_none()
                                && *policy == FailurePolicy::FailFast
                                && ctx.check().is_ok()
                            {
                                run.commit(&ctx, pending)?;
                            }
                            return Err(error);
                        }
                        if batch.next().is_some() {
                            batch.reads = scope.reads;
                            for (name, child) in fan.children {
                                run.attach_child(&ctx, &name, child)?;
                            }
                            batch.suspend(m, pc, run, ctx.id.clone());
                            return Ok(());
                        }
                        // Project exactly once, after all answers are in. A completed
                        // item can live in this leg or in an earlier saved frame.
                        let mut output = Vec::with_capacity(batch.len);
                        for i in 0..batch.len {
                            ctx.check()?;
                            if batch.failed.contains(&i) {
                                output.push(Value::Null);
                                continue;
                            }
                            let name = format!("{id}~{i}");
                            let child = fan
                                .children
                                .get(&name)
                                .or_else(|| run.children.get(&name))
                                .ok_or_else(|| Error(format!("missing item result {name}")))?;
                            output.push(match self.projections.get(id) {
                                Some(project) => {
                                    project(i, &child.state).map_err(|e| e.at_callback(&ctx))?
                                }
                                None => Value::Object(child.state.clone()),
                            });
                        }
                        scope.clear_caught(key)?;
                        scope.set(into, Value::Array(output))?;
                        let mut pending = scope.finish();
                        if batch.began_at < run.record.commit_log.len()
                            && let Some(b) = &mut pending.bundle
                        {
                            b.began_at = Some(batch.began_at);
                        }
                        for (name, child) in fan.children {
                            run.attach_child(&ctx, &name, child)?
                        }
                        run.commit(&ctx, pending)
                    })();
                    if let Err(error) = result {
                        run.boundary_failure(&ctx, m, key, error)?;
                    }
                    if m.paused.is_some() {
                        return Ok(());
                    }
                }
            }
            pc += 1
        }
        Ok(())
    }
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
