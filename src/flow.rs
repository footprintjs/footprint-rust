use crate::scope::Pending;
use crate::{Bundle, Error, Phase, Result, Run, Scope, State, check_name};
use serde_json::Value;
use std::{collections::HashSet, sync::mpsc, thread};

type Handler<T> = Box<dyn Fn(&mut Scope<'_>) -> Result<T> + Send + Sync>;
type Mapping = Vec<(String, String)>;

/// A reusable named closure, also used as a branch of a fork or decision.
pub struct Stage {
    id: String,
    body: Handler<()>,
}

impl Stage {
    pub fn new(
        id: impl Into<String>,
        body: impl Fn(&mut Scope<'_>) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        Self {
            id: id.into(),
            body: Box::new(body),
        }
    }
}

enum Step {
    Stage(Stage),
    Decide {
        id: String,
        choose: Handler<String>,
        branches: Vec<Stage>,
    },
    Fork(Vec<Stage>),
    Loop {
        id: String,
        target: String,
        until: Handler<bool>,
    },
    Mount {
        id: String,
        child: Flow,
        input: Mapping,
        output: Mapping,
    },
}

impl Step {
    fn id(&self) -> Option<&str> {
        match self {
            Self::Stage(stage) => Some(&stage.id),
            Self::Decide { id, .. } | Self::Loop { id, .. } | Self::Mount { id, .. } => Some(id),
            Self::Fork(_) => None,
        }
    }
}

/// Build once. Each run starts with fresh state, logs and execution IDs.
#[derive(Default)]
#[must_use]
pub struct Flow {
    steps: Vec<Step>,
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

    pub fn decide(
        mut self,
        id: impl Into<String>,
        choose: impl Fn(&mut Scope<'_>) -> Result<String> + Send + Sync + 'static,
        branches: Vec<Stage>,
    ) -> Self {
        self.steps.push(Step::Decide {
            id: id.into(),
            choose: Box::new(choose),
            branches,
        });
        self
    }

    /// Branches share a read-only parent. Each writes under runs.<branch>.
    pub fn fork(mut self, branches: Vec<Stage>) -> Self {
        self.steps.push(Step::Fork(branches));
        self
    }

    pub fn repeat_until(
        mut self,
        id: impl Into<String>,
        target: impl Into<String>,
        until: impl Fn(&mut Scope<'_>) -> Result<bool> + Send + Sync + 'static,
    ) -> Self {
        self.steps.push(Step::Loop {
            id: id.into(),
            target: target.into(),
            until: Box::new(until),
        });
        self
    }

    /// Each mapping is (destination, source). A child owns its state and log.
    pub fn subflow(
        mut self,
        id: impl Into<String>,
        child: Flow,
        input: &[(&str, &str)],
        output: &[(&str, &str)],
    ) -> Self {
        let own = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|&(a, b)| (a.to_owned(), b.to_owned()))
                .collect()
        };
        self.steps.push(Step::Mount {
            id: id.into(),
            child,
            input: own(input),
            output: own(output),
        });
        self
    }

    pub fn run(&self) -> Result<Run> {
        self.execute(true, 10_000)
    }

    pub fn run_with_limit(&self, max_stages: usize) -> Result<Run> {
        self.execute(true, max_stages)
    }

    /// Same closures and state transitions, without collecting read keys or bundles.
    pub fn run_unrecorded(&self) -> Result<State> {
        Ok(self.execute(false, 10_000)?.state)
    }

    fn execute(&self, recording: bool, limit: usize) -> Result<Run> {
        self.validate()?;
        let mut clock = Clock {
            next: 0,
            limit,
            recording,
        };
        let mut run = Run::default();
        self.walk(&mut run, &mut clock, "")?;
        Ok(run)
    }

    fn validate(&self) -> Result<()> {
        let mut names = HashSet::new();
        for (pos, step) in self.steps.iter().enumerate() {
            let mut ids = step.id().into_iter().collect::<Vec<_>>();
            match step {
                Step::Decide { branches, .. } | Step::Fork(branches) => {
                    if branches.is_empty() {
                        return Err(Error("empty branch list".into()));
                    }
                    ids.extend(branches.iter().map(|s| s.id.as_str()));
                }
                Step::Loop { target, .. }
                    if !self.steps[..pos].iter().any(|s| s.id() == Some(target)) =>
                {
                    return Err(Error(format!("invalid loop target {target}")));
                }
                Step::Mount { child, .. } => child.validate()?,
                _ => {}
            }
            for id in ids {
                check_name(id)?;
                if !names.insert(id) {
                    return Err(Error(format!("duplicate stage {id}")));
                }
            }
        }
        Ok(())
    }

    fn walk(&self, run: &mut Run, clock: &mut Clock, prefix: &str) -> Result<()> {
        let mut pc = 0;
        while let Some(step) = self.steps.get(pc) {
            match step {
                Step::Stage(stage) => run.call(clock.id(prefix, &stage.id)?, &stage.body)?,
                Step::Decide {
                    id,
                    choose,
                    branches,
                } => {
                    let choice = run.call(clock.id(prefix, id)?, choose)?;
                    let stage = branches
                        .iter()
                        .find(|s| s.id == choice)
                        .ok_or_else(|| Error(format!("unknown branch {choice} at {id}")))?;
                    run.call(clock.id(prefix, &stage.id)?, &stage.body)?;
                }
                Step::Fork(branches) => run.fork(clock, prefix, branches)?,
                Step::Loop { id, target, until } => {
                    if !run.call(clock.id(prefix, id)?, until)? {
                        pc = self.steps[..pc]
                            .iter()
                            .position(|s| s.id() == Some(target))
                            .expect("validated loop target");
                        continue;
                    }
                }
                Step::Mount {
                    id,
                    child,
                    input,
                    output,
                } => {
                    if run.children.contains_key(id) {
                        return Err(Error(format!(
                            "repeated mount {id} is outside this profile"
                        )));
                    }
                    let address = clock.id(prefix, id)?;
                    let mut parent = Scope::new(&run.state, None, address.clone());
                    let mut inner = Run::default();
                    let mut seed = Scope::new(&inner.state, None, address.clone());
                    for (dest, src) in input {
                        seed.set(dest, parent.read(src)?.clone())?;
                    }
                    inner.commit(seed.pending);
                    child.walk(&mut inner, clock, &format!("{prefix}{id}/"))?;
                    for (dest, src) in output {
                        let value = inner
                            .state
                            .get(src)
                            .ok_or_else(|| Error(format!("missing output {src} from {id}")))?;
                        parent.set(dest, value.clone())?;
                    }
                    run.commit(parent.pending);
                    if let Some(address) = address {
                        run.phase(address, Phase::Exit);
                    }
                    run.children.insert(id.clone(), inner);
                }
            }
            pc += 1;
        }
        Ok(())
    }
}

// IDs are allocated in declaration order, independently of completion order.
struct Clock {
    next: usize,
    limit: usize,
    recording: bool,
}
impl Clock {
    fn id(&mut self, prefix: &str, stage: &str) -> Result<Option<String>> {
        if self.next >= self.limit {
            return Err(Error(format!(
                "stage limit {} reached at {stage}",
                self.limit
            )));
        }
        let index = self.next;
        self.next += 1;
        Ok(self.recording.then(|| format!("{prefix}{stage}#{index}")))
    }
}

impl Run {
    fn call<T>(&mut self, id: Option<String>, body: &Handler<T>) -> Result<T> {
        let mut scope = Scope::new(&self.state, None, id);
        let result = body(&mut scope)?;
        self.commit(scope.pending);
        Ok(result)
    }

    fn commit(&mut self, pending: Pending) {
        if let Some(bundle) = pending.apply(&mut self.state) {
            self.record.commit_log.push(bundle);
        }
    }

    fn phase(&mut self, runtime_stage_id: String, phase: Phase) {
        self.record.commit_log.push(Bundle {
            runtime_stage_id,
            phase: Some(phase),
            ..Bundle::default()
        });
    }

    fn fork(&mut self, clock: &mut Clock, prefix: &str, branches: &[Stage]) -> Result<()> {
        let ids = branches
            .iter()
            .map(|s| clock.id(prefix, &s.id))
            .collect::<Result<Vec<_>>>()?;
        let parent = &self.state;
        let empty = State::new();
        let runs = parent
            .get("runs")
            .map(|v| {
                v.as_object()
                    .ok_or_else(|| Error("runs must be an object".into()))
            })
            .transpose()?;
        let (send, receive) = mpsc::channel();
        thread::scope(|threads| {
            let mut workers = Vec::new();
            for (stage, id) in branches.iter().zip(ids) {
                let local = runs
                    .and_then(|r| r.get(&stage.id))
                    .and_then(Value::as_object)
                    .unwrap_or(&empty);
                let send = send.clone();
                let worker = thread::Builder::new()
                    .spawn_scoped(threads, move || {
                        let mut scope = Scope::new(local, Some(parent), id);
                        let result = (stage.body)(&mut scope).map(|_| scope.pending);
                        let _ = send.send((&stage.id, result));
                    })
                    .map_err(|e| Error(e.to_string()))?;
                workers.push(worker);
            }
            for worker in workers {
                worker
                    .join()
                    .map_err(|_| Error("fork worker panicked".into()))?;
            }
            Ok(())
        })?;
        drop(send);
        // The channel preserves completion order even though workers join by declaration.
        for (branch, result) in receive {
            if let Some(bundle) = result?.apply_branch(&mut self.state, branch)? {
                let id = bundle.runtime_stage_id.clone();
                self.record.commit_log.push(bundle);
                self.phase(id, Phase::Repeat);
            }
        }
        Ok(())
    }
}
