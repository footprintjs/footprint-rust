use crate::{Context, Error, Flow, Journal, Options, Result, Run, Scope, State, check_name};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Frame {
    pub pc: usize,
    pub run: Run,
    pub address: String,
}

/// Private Rust continuation data plus a portable Foottrace record per frame.
/// Only resume trusted checkpoints created by this application.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Checkpoint {
    pub paused_stage_id: String,
    pub pause_data: Value,
    pub execution_count: usize,
    pub visit_counts: BTreeMap<String, usize>,
    #[serde(default)]
    pub(crate) marks: Vec<String>,
    pub(crate) chart: Value,
    #[serde(default)]
    pub(crate) answers: Vec<Value>,
    pub(crate) frames: VecDeque<Frame>,
}
impl Checkpoint {
    pub fn state(&self) -> Option<&State> {
        self.frames.front().map(|f| &f.run.state)
    }
    pub fn subflow_path(&self) -> Vec<&str> {
        self.paused_stage_id
            .split('/')
            .take(self.frames.len().saturating_sub(1))
            .collect()
    }
    pub fn save(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).map_err(|e| Error(e.to_string()))
    }
    pub fn load(bytes: &[u8]) -> Result<Self> {
        serde_json::from_slice(bytes).map_err(|e| Error(e.to_string()))
    }
}

#[derive(Debug, Clone)]
pub enum Outcome {
    Complete(Run),
    Paused(Checkpoint),
}
impl Outcome {
    pub fn complete(self) -> Result<Run> {
        match self {
            Self::Complete(run) => Ok(run),
            Self::Paused(c) => Err(Error(format!(
                "paused at {}: use start/resume to handle pauses",
                c.paused_stage_id
            ))),
        }
    }
}
#[derive(Debug, Clone)]
pub struct Failure {
    pub error: Error,
    pub run: Run,
    pub runtime_stage_id: String,
}
/// A mutable executor provides exclusive access during one run or resume.
pub struct Executor<'a> {
    pub(crate) flow: &'a Flow,
    pub options: Options,
    pub journal: Journal,
    pub last: Option<Outcome>,
    pub failure: Option<Failure>,
}
impl<'a> Executor<'a> {
    pub fn new(flow: &'a Flow, options: Options) -> Self {
        Self {
            flow,
            options,
            journal: Journal::default(),
            last: None,
            failure: None,
        }
    }
    pub fn run(&mut self) -> Result<Outcome> {
        self.drive(None)
    }
    pub fn resume(&mut self, checkpoint: Checkpoint, answer: Value) -> Result<Outcome> {
        self.drive(Some((checkpoint, answer)))
    }
    pub fn checkpoint(&self) -> Option<&Checkpoint> {
        if let Some(Outcome::Paused(c)) = &self.last {
            Some(c)
        } else {
            None
        }
    }
    pub fn snapshot(&self) -> Option<&Run> {
        match &self.last {
            Some(Outcome::Complete(run)) => Some(run),
            Some(Outcome::Paused(c)) => c.frames.front().map(|f| &f.run),
            None => self.failure.as_ref().map(|f| &f.run),
        }
    }
    fn drive(&mut self, resume: Option<(Checkpoint, Value)>) -> Result<Outcome> {
        self.journal.clear();
        self.last = None;
        self.failure = None;
        let options = self.options.clone().observe(self.journal.clone());
        match self.flow.drive(options, resume) {
            Ok(out) => {
                self.last = Some(out.clone());
                Ok(out)
            }
            Err(failure) => {
                let err = failure.error.clone();
                self.failure = Some(*failure);
                Err(err)
            }
        }
    }
}

pub struct Detached(thread::JoinHandle<Result<Run>>);
impl Detached {
    pub fn finished(&self) -> bool {
        self.0.is_finished()
    }
    pub fn join(self) -> Result<Run> {
        self.0
            .join()
            .map_err(|_| Error("detached flow panicked".into()))?
    }
}

pub(crate) struct Machine {
    pub root: Context,
    pub count: Arc<AtomicUsize>,
    pub reserved: Option<usize>,
    pub visits: BTreeMap<String, usize>,
    pub paused: Option<Checkpoint>,
    pub frames: VecDeque<Frame>,
    pub answer: Option<Value>,
    pub answers: Vec<Value>,
    pub current: String,
}
impl Machine {
    pub fn new(root: Context) -> Self {
        Self {
            root,
            count: Arc::default(),
            reserved: None,
            visits: BTreeMap::new(),
            paused: None,
            frames: VecDeque::new(),
            answer: None,
            answers: Vec::new(),
            current: "root".into(),
        }
    }
    pub fn next(&mut self, prefix: &str, name: &str) -> Result<Context> {
        self.root.check()?;
        let key = format!("{prefix}{name}");
        let index = self
            .reserved
            .take()
            .unwrap_or_else(|| self.count.fetch_add(1, Ordering::Relaxed));
        let o = &self.root.options;
        if index >= o.max_stages {
            return Err(Error(format!(
                "stage limit {} reached at {key}",
                o.max_stages
            )));
        }
        let n = self.visits.entry(key.clone()).or_default();
        *n += 1;
        if *n > o.max_iterations {
            return Err(Error(format!("iteration limit reached at {key}")));
        }
        self.current = format!("{key}#{index}");
        Ok(self.root.at(&self.current))
    }
    pub fn pause(&mut self, id: String, data: Value) {
        self.paused = Some(Checkpoint {
            paused_stage_id: id,
            pause_data: data,
            execution_count: self.count.load(Ordering::Relaxed),
            visit_counts: self.visits.clone(),
            chart: Value::Null,
            answers: std::mem::take(&mut self.answers),
            marks: self.root.hidden(),
            frames: VecDeque::new(),
        })
    }
    pub fn capture(&mut self, pc: usize, run: &mut Run, address: String) {
        if let Some(p) = &mut self.paused {
            p.frames.push_front(Frame {
                pc,
                run: std::mem::take(run),
                address,
            });
        }
    }
}

impl Flow {
    pub fn executor(&self, options: Options) -> Executor<'_> {
        Executor::new(self, options)
    }
    pub fn run(&self) -> Result<Run> {
        self.run_with(Options::default())
    }
    pub fn run_with_limit(&self, max_stages: usize) -> Result<Run> {
        self.run_with(Options {
            max_stages,
            ..Options::default()
        })
    }
    pub fn run_unrecorded(&self) -> Result<State> {
        Ok(self
            .run_with(Options {
                recording: false,
                ..Options::default()
            })?
            .state)
    }
    pub fn run_with(&self, options: Options) -> Result<Run> {
        self.start(options)?.complete()
    }
    pub fn start(&self, options: Options) -> Result<Outcome> {
        self.drive(options, None).map_err(|f| f.error)
    }
    pub fn resume(
        &self,
        checkpoint: Checkpoint,
        answer: Value,
        options: Options,
    ) -> Result<Outcome> {
        self.drive(options, Some((checkpoint, answer)))
            .map_err(|f| f.error)
    }
    pub fn spawn(self: Arc<Self>, options: Options) -> Result<Detached> {
        thread::Builder::new()
            .spawn(move || self.run_with(options))
            .map(Detached)
            .map_err(|e| Error(e.to_string()))
    }
    fn drive(
        &self,
        options: Options,
        resume: Option<(Checkpoint, Value)>,
    ) -> std::result::Result<Outcome, Box<Failure>> {
        drive_with(Some(self), options, resume, |run, machine| {
            self.walk(run, machine, "", 0)
        })
    }
}

// The typed and scope-based builders use one lifecycle for run limits,
// initial state, sink framing, validation and failure snapshots.
pub(crate) fn drive_with(
    chart: Option<&Flow>,
    options: Options,
    resume: Option<(Checkpoint, Value)>,
    execute: impl FnOnce(&mut Run, &mut Machine) -> Result<()>,
) -> std::result::Result<Outcome, Box<Failure>> {
    let mut run = Run::default();
    let mut current = "root".to_owned();
    let mut log = None;
    let result = (|| {
        if let Some(chart) = chart {
            chart.validate()?
        }
        if let Some(contract) = chart.and_then(|f| f.schema.as_ref()) {
            crate::validate_schema(&contract.input, &options.input)?
        }
        if let Some(check) = &options.validate_input {
            check(&options.input)?
        }
        run.state = options.initial_state.clone();
        let mut base = Value::Object(run.state.clone());
        crate::inspect::mask(&mut base, &options.redacted_keys);
        run.record.initial_state = base.as_object_mut().map(std::mem::take).unwrap_or_default();
        if options.sink.is_some() && !options.recording {
            return Err(Error("a sink requires recording".into()));
        }
        let mut machine = Machine::new(Context::root(options, chart.and_then(|f| f.budget))?);
        if let Some((p, answer)) = resume {
            if chart.is_none_or(|c| p.chart != c.checkpoint_shape()) || p.frames.is_empty() {
                return Err(Error("checkpoint chart mismatch".into()));
            }
            machine.count.store(p.execution_count, Ordering::Relaxed);
            for key in p.marks {
                machine.root.hide(&key)
            }
            machine.visits = p.visit_counts;
            machine.frames = p.frames;
            machine.answer = Some(answer);
            machine.answers = p.answers;
        }
        if let Some(active) = &machine.root.log {
            let old = machine
                .frames
                .front()
                .map(|f| &f.run.record)
                .unwrap_or(&run.record);
            active.open(&old.initial_state, None)?;
            for bundle in &old.commit_log {
                active.commit(bundle)?
            }
            log = Some(active.clone());
        }
        let result = execute(&mut run, &mut machine);
        current = machine.current;
        if let Err(err) = result {
            machine
                .root
                .at(&current)
                .emit(crate::EventKind::Error, json!({"stage":current}));
            return Err(err);
        }
        machine.root.check()?;
        if let Some(mut paused) = machine.paused {
            paused.chart = chart
                .ok_or_else(|| Error("this chart cannot pause".into()))?
                .checkpoint_shape();
            return Ok(Outcome::Paused(paused));
        }
        if machine.answer.is_some() || !machine.frames.is_empty() {
            return Err(Error("unconsumed checkpoint".into()));
        }
        if let Some(contract) = chart.and_then(|f| f.schema.as_ref()) {
            crate::validate_schema(&contract.output, &Value::Object(run.state.clone()))?
        }
        if let Some(check) = &machine.root.options.validate_output {
            check(&Value::Object(run.state.clone()))?
        }
        Ok(Outcome::Complete(std::mem::take(&mut run)))
    })();
    let result = if let Some(log) = log {
        let kind = match &result {
            Ok(Outcome::Complete(_)) => "ok",
            Ok(Outcome::Paused(_)) => "paused",
            Err(_) => "failed",
        };
        match log.close(kind) {
            Ok(()) => result,
            Err(e) => {
                if let Ok(Outcome::Complete(saved)) = result {
                    run = saved
                }
                Err(e)
            }
        }
    } else {
        result
    };
    result.map_err(|error| {
        Box::new(Failure {
            error,
            run,
            runtime_stage_id: current,
        })
    })
}

impl Run {
    pub(crate) fn commit(&mut self, ctx: &Context, pending: crate::scope::Pending) -> Result<()> {
        if let Some(bundle) = pending.apply(&mut self.state) {
            if !ctx.options.observers.is_empty() {
                ctx.emit(
                    crate::EventKind::Commit,
                    json!({"writes":bundle.trace,"tags":bundle.tags}),
                )
            }
            self.save_bundle(ctx, bundle)?
        }
        Ok(())
    }
    pub(crate) fn save_bundle(&mut self, ctx: &Context, bundle: crate::Bundle) -> Result<()> {
        self.record.commit_log.push(bundle);
        if let Some(log) = &ctx.log {
            log.commit(self.record.commit_log.last().expect("committed"))?
        }
        Ok(())
    }
    pub(crate) fn phase(&mut self, ctx: &Context, phase: crate::Phase) -> Result<()> {
        if ctx.options.recording {
            self.save_bundle(
                ctx,
                crate::Bundle {
                    runtime_stage_id: ctx.id.clone(),
                    phase: Some(phase),
                    ..Default::default()
                },
            )?
        }
        Ok(())
    }
    pub(crate) fn invoke<T>(
        &mut self,
        ctx: &Context,
        action: impl FnOnce(&mut Scope<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut scope = Scope::new(&self.state, None, ctx.clone());
        let result = action(&mut scope)?;
        ctx.check()?;
        let pending = scope.finish();
        self.commit(ctx, pending)?;
        Ok(result)
    }
}

pub(crate) fn check_unique(names: &mut std::collections::HashSet<String>, id: &str) -> Result<()> {
    check_name(id)?;
    if !names.insert(id.into()) {
        return Err(Error(format!("duplicate stage {id}")));
    }
    Ok(())
}
