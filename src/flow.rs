#[path = "metadata.rs"]
mod metadata;
use crate::execution::{Machine, check_unique};
use crate::scope::Pending;
use crate::{
    Context, Error, FailurePolicy, Node, Phase, Result, Retry, Rule, Run, Scope, State, Stream,
};
pub use metadata::{BudgetStep, TimeBudget, Unbounded};
use serde_json::{Value, json};
use std::{collections::HashSet, time::Duration};

type Handler<T> = Box<dyn Fn(&mut Scope<'_>) -> Result<T> + Send + Sync>;
type Resume = Box<dyn Fn(&mut Scope<'_>, &Value) -> Result<()> + Send + Sync>;
type Mapping = Vec<(String, String)>;
pub(crate) type Factory = Box<dyn Fn(&Value, usize) -> Result<Flow> + Send + Sync>;

/// One invocation owns one attempt series. Retries start from the same committed state.
pub struct Stage {
    pub(crate) id: String,
    body: Handler<()>,
    retry: Retry,
    configured_retry: bool,
    tags: Vec<String>,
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
            body: Box::new(body),
            retry: Retry::new(1),
            configured_retry: false,
            tags: vec![],
            declared: vec![],
            loop_target: None,
            stream: None,
            effect: None,
        }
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
                    format!("runs.{}.{key}", self.id)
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
        node.tags = self.tags.clone();
        node.loop_target = self.loop_target.clone();
        node.stream_id = self.stream.clone();
        node
    }
    fn validate(&self) -> Result<()> {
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
    pub(crate) fn prepare(
        &self,
        base: &State,
        parent: Option<&State>,
        mut ctx: Context,
        answers: &[Value],
    ) -> (Result<()>, Pending) {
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
        let mut pending = Pending::default();
        let result = ctx.attempts("stage", &self.id, &self.retry, |attempt| {
            let mut scope = Scope::new(base, parent, attempt.clone());
            scope.answers.extend(answers.iter().cloned());
            let result = (self.body)(&mut scope);
            let unused = !scope.answers.is_empty();
            pending = scope.finish();
            if let Err(e) = attempt.check() {
                pending = Pending::default();
                return Err(e);
            }
            if unused {
                return Err(Error("stage did not consume its resume answer".into()));
            }
            if pending.question.is_some() {
                Ok(())
            } else {
                result
            }
        });
        if ctx.stream_id.is_some() {
            ctx.stream(Stream::End)
        }
        if let Some(bundle) = &mut pending.bundle {
            bundle.tags = self.tags.clone()
        }
        (result, pending)
    }
}

enum Child {
    Ready(Flow),
    Lazy(Box<dyn Fn() -> Result<Flow> + Send + Sync>),
}
enum Step {
    Stage(Stage),
    Decide(String, Handler<String>, Vec<Stage>, Option<String>),
    Select(String, Handler<Vec<String>>, Vec<Stage>, FailurePolicy),
    Fork(Vec<Stage>, FailurePolicy),
    Loop(String, String, Handler<bool>),
    Mount(String, Child, Mapping, Mapping),
    Each(String, String, String, usize, Factory, FailurePolicy),
    Pause(String, Handler<Option<Value>>, Resume),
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
            | Self::Pause(id, ..) => Some(id),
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
            Self::Mount(_, c, ..) => {
                n.kind = "subflow".into();
                if let Child::Ready(f) = c {
                    n.children = f.nodes()
                }
            }
            Self::Each(_, source, into, max, ..) => {
                n.kind = "parallelForEach".into();
                n.details = Some(json!({"source":source,"into":into,"maxBranches":max}));
            }
            Self::Pause(..) => n.kind = "pausable".into(),
        }
        n
    }
}

#[derive(Default)]
#[must_use]
pub struct Flow {
    steps: Vec<Step>,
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
        self.steps.push(Step::Stage(stage));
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
        self.select_with(id, choose, branches, FailurePolicy::FailFast)
    }
    pub fn select_with(
        mut self,
        id: &str,
        choose: impl Fn(&mut Scope<'_>) -> Result<Vec<String>> + Send + Sync + 'static,
        branches: Vec<Stage>,
        policy: FailurePolicy,
    ) -> Self {
        self.steps
            .push(Step::Select(id.into(), Box::new(choose), branches, policy));
        self
    }
    pub fn select_rules(self, id: &str, rules: Vec<Rule>, branches: Vec<Stage>) -> Self {
        self.select(id, move |s| crate::select(s, &rules), branches)
    }
    pub fn fork(self, stages: Vec<Stage>) -> Self {
        self.fork_with(stages, FailurePolicy::FailFast)
    }
    pub fn fork_with(mut self, stages: Vec<Stage>, policy: FailurePolicy) -> Self {
        self.steps.push(Step::Fork(stages, policy));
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
        self.mount(id.into(), Child::Ready(child), input, output)
    }
    pub fn lazy_subflow(
        self,
        id: &str,
        resolve: impl Fn() -> Result<Flow> + Send + Sync + 'static,
        input: &[(&str, &str)],
        output: &[(&str, &str)],
    ) -> Self {
        self.mount(id.into(), Child::Lazy(Box::new(resolve)), input, output)
    }
    fn mount(
        mut self,
        id: String,
        child: Child,
        input: &[(&str, &str)],
        output: &[(&str, &str)],
    ) -> Self {
        fn own(fields: &[(&str, &str)]) -> Mapping {
            fields.iter().map(|&(a, b)| (a.into(), b.into())).collect()
        }
        self.steps
            .push(Step::Mount(id, child, own(input), own(output)));
        self
    }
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
        self.steps.iter().map(Step::describe).collect()
    }

    pub(crate) fn checkpoint_shape(&self) -> Value {
        json!({"nodes":self.nodes(),"schema":self.schema,"budget":self.budget})
    }
    pub fn validate(&self) -> Result<()> {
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
        let mut names = HashSet::new();
        for (pos, step) in self.steps.iter().enumerate() {
            if let Some(id) = step.id() {
                check_unique(&mut names, id)?
            }
            match step {
                Step::Stage(s) => {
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
                Step::Mount(_, Child::Ready(child), ..) => child.validate()?,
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
        let mut pc = 0;
        let mut resume = None;
        if let Some(frame) = m.frames.pop_front() {
            pc = frame.pc;
            if !matches!(
                self.steps.get(pc),
                Some(Step::Mount(..) | Step::Pause(..) | Step::Stage(..))
            ) {
                return Err(Error("invalid checkpoint position".into()));
            }
            *run = frame.run;
            resume = Some(frame.address)
        }
        while let Some(step) = self.steps.get(pc) {
            m.root.check()?;
            match step {
                Step::Stage(s) => {
                    if let Some(address) = resume.take() {
                        if address.split('#').next() != Some(format!("{prefix}{}", s.id).as_str()) {
                            return Err(Error("interrupt address mismatch".into()));
                        }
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
                    let ctx = m.next(prefix, id)?;
                    let choice = run.invoke(&ctx, choose)?;
                    let s = branches
                        .iter()
                        .find(|s| s.id == choice)
                        .or_else(|| branches.iter().find(|s| Some(&s.id) == fallback.as_ref()))
                        .ok_or_else(|| Error(format!("unknown branch {choice} at {id}")))?;
                    ctx.emit(crate::EventKind::Branch, json!({"selected":s.id}));
                    for other in branches.iter().filter(|b| b.id != s.id) {
                        other.skipped(&ctx, false)
                    }
                    if run.stage(s, m.next(prefix, &s.id)?)? {
                        break;
                    }
                    if let Some(target) = &s.loop_target {
                        pc = self.steps[..=pc]
                            .iter()
                            .position(|n| n.id() == Some(target))
                            .ok_or_else(|| Error("branch loop target missing".into()))?;
                        continue;
                    }
                }
                Step::Select(id, choose, branches, policy) => {
                    let ctx = m.next(prefix, id)?;
                    let selected = run.invoke(&ctx, choose)?;
                    ctx.emit(crate::EventKind::Branches, json!(selected));
                    for other in branches.iter().filter(|b| !selected.contains(&b.id)) {
                        other.skipped(&ctx, true)
                    }
                    run.fork(
                        m,
                        prefix,
                        branches
                            .iter()
                            .filter(|s| selected.contains(&s.id))
                            .collect(),
                        *policy,
                    )?;
                }
                Step::Fork(branches, policy) => {
                    run.fork(m, prefix, branches.iter().collect(), *policy)?
                }
                Step::Loop(id, target, until) => {
                    let ctx = m.next(prefix, id)?;
                    let done = run.invoke(&ctx, until)?;
                    ctx.emit(
                        crate::EventKind::Loop,
                        json!({"target":target,"repeat":!done}),
                    );
                    if !done {
                        pc = self.steps[..pc]
                            .iter()
                            .position(|s| s.id() == Some(target))
                            .ok_or_else(|| Error("loop target missing".into()))?;
                        continue;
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
                        run.invoke(&ctx, |s| continue_with(s, &answer))?;
                    } else if let Some(data) = run.invoke(&ctx, ask)? {
                        ctx.emit(crate::EventKind::Pause, Value::Null);
                        m.pause(format!("{prefix}{id}"), data);
                        m.capture(pc, run, ctx.id);
                        return Ok(());
                    }
                }
                Step::Mount(id, child, input, output) => {
                    let loading = resume.take();
                    let ctx = if let Some(addr) = &loading {
                        m.root.at(addr)
                    } else {
                        m.next(prefix, id)?
                    };
                    let lazy;
                    let flow = match child {
                        Child::Ready(flow) => flow,
                        Child::Lazy(resolve) => {
                            lazy = resolve()?;
                            lazy.validate()?;
                            &lazy
                        }
                    };
                    let mut parent = Scope::new(&run.state, None, ctx.clone());
                    let mut inner = Run::default();
                    let mut child_context = m.root.child(&ctx.id);
                    let mut seed = Scope::new(&inner.state, None, child_context.at(&ctx.id));
                    for (dest, src) in input {
                        seed.set(dest, parent.read(src)?.clone())?
                    }
                    let seed = seed.finish();
                    if let Some(bundle) = seed.apply(&mut inner.state) {
                        inner.record.commit_log.push(bundle)
                    }
                    child_context.bind(flow, inner.state.clone())?;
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
                    result?;
                    if m.paused.is_some() {
                        m.capture(pc, run, ctx.id);
                        return Ok(());
                    }
                    for (dest, src) in output {
                        let value = inner
                            .state
                            .get(src)
                            .ok_or_else(|| Error(format!("missing output {src} from {id}")))?;
                        parent.set(dest, value.clone())?
                    }
                    let pending = parent.finish();
                    run.keep_child(id, inner);
                    run.commit(&ctx, pending)?;
                    run.phase(&ctx, Phase::Exit)?;
                }
                Step::Each(id, source, into, max, build, policy) => {
                    let ctx = m.next(prefix, id)?;
                    let mut scope = Scope::new(&run.state, None, ctx.clone());
                    let items = scope
                        .read(source)?
                        .as_array()
                        .ok_or_else(|| Error(format!("{source} must be an array")))?
                        .clone();
                    if items.len() > *max {
                        ctx.emit(
                            crate::EventKind::Truncated,
                            json!({"total":items.len(),"kept":max}),
                        )
                    }
                    let jobs = items
                        .into_iter()
                        .take(*max)
                        .enumerate()
                        .map(|(i, item)| Ok((format!("{id}~{i}"), build(&item, i)?, item)))
                        .collect::<Result<Vec<_>>>()?;
                    let mut fan = Run::default();
                    let output = fan.fanout(m, prefix, jobs, *policy, depth)?;
                    scope.set(into, Value::Array(output))?;
                    let mut pending = scope.finish();
                    if !fan.record.commit_log.is_empty()
                        && let Some(b) = &mut pending.bundle
                    {
                        b.began_at = Some(run.record.commit_log.len());
                    }
                    run.record.commit_log.extend(fan.record.commit_log);
                    for (name, child) in fan.children {
                        run.keep_child(&name, child)
                    }
                    run.commit(&ctx, pending)?;
                }
            }
            pc += 1
        }
        Ok(())
    }
}

impl Run {
    fn stage(&mut self, stage: &Stage, ctx: Context) -> Result<bool> {
        let (result, pending) = stage.prepare(&self.state, None, ctx.clone(), &[]);
        if pending.question.is_some() {
            return Err(Error("interrupt requires a sequential stage".into()));
        }
        result?;
        let stop = pending.stop;
        self.commit(&ctx, pending)?;
        Ok(stop)
    }
    pub(crate) fn keep_child(&mut self, id: &str, child: Run) {
        if let Some(prev) = self.children.insert(id.into(), child)
            && let Some(address) = prev
                .record
                .commit_log
                .first()
                .map(|b| b.runtime_stage_id.clone())
        {
            self.children.insert(address, prev);
        }
    }
}
