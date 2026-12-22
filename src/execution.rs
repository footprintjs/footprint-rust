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
    pub placement: Option<Placement>,
    pub waits: VecDeque<BranchWait>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_results: Option<State>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub items: Option<Box<crate::parallel::ItemBatch>>,
    pub placements: BTreeMap<String, String>,
}

// Run::placement belongs to the private checkpoint, outside portable JSON.
// Completed items may themselves own nested or repeated child runs. Preserve
// those addresses, including when another item is the one waiting.
fn placements(run: &Run) -> BTreeMap<String, String> {
    fn visit(run: &Run, prefix: &str, out: &mut BTreeMap<String, String>) {
        for (key, child) in &run.children {
            let path = format!("{prefix}{key}");
            if !child.children.is_empty() {
                visit(child, &format!("{path}\u{1f}"), out);
            }
            if let Some(id) = &child.placement {
                out.insert(path, id.clone());
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(run, "", &mut out);
    out
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct BranchWait {
    pub name: String,
    pub address: String,
    pub question: Value,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Placement {
    pub seed: State,
    pub reads: Vec<String>,
    pub attempts: Vec<String>,
    pub pending: crate::scope::Pending,
    pub shape: Value,
}

/// Private Rust continuation data plus a portable Foottrace record per frame.
/// Only resume trusted checkpoints created by this application.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Checkpoint {
    pub version: u32,
    pub revision: String,
    pub(crate) settings: Value,
    pub(crate) integrity: String,
    pub(crate) nonce: String,
    pub paused_stage_id: String,
    pub pause_data: Value,
    pub execution_count: usize,
    pub visit_counts: BTreeMap<String, usize>,
    #[serde(default)]
    pub(crate) marks: Vec<String>,
    operations: std::collections::BTreeSet<String>,
    pub(crate) chart: Value,
    #[serde(default)]
    pub(crate) answers: Vec<crate::questions::Answered>,
    pub(crate) frames: VecDeque<Frame>,
}
impl Checkpoint {
    pub fn occurrence(&self) -> &str {
        self.frames.back().map_or("", |f| f.address.as_str())
    }
    pub(crate) fn settings(o: &Options) -> Value {
        json!({"input":o.input,"defaults":o.defaults,"initial":o.initial_state,"readonly":o.read_only,"protection":o.protection,"mask":o.redacted_keys,"track":o.track_reads,"recording":o.recording,"encoding":o.encoding,"capture":o.capture,"policy":o.failure_policy,"qualified":o.qualify_branches,"countEdges":o.count_back_edges,"maxDepth":o.max_depth.to_string(),"maxStages":o.max_stages.to_string(),"iterations":o.max_iterations.to_string()})
    }
    // Accidental corruption check only. Checkpoints must be kept in trusted storage.
    fn checksum(&self) -> Result<u64> {
        let mut v = serde_json::to_value(self).map_err(|e| Error(e.to_string()))?;
        v["integrity"] = json!(0);
        let bytes = serde_json::to_vec(&v).map_err(|e| Error(e.to_string()))?;
        Ok(bytes.into_iter().fold(0xcbf29ce484222325u64, |x, b| {
            (x ^ u64::from(b)).wrapping_mul(1099511628211)
        }))
    }
    pub fn verify(&self) -> Result<()> {
        // Before v2 a previously supplied answer had no question identity.
        // v3 adds pending item workers. Older readers must reject these frames.
        let compatible = if self.frames.iter().any(|frame| frame.items.is_some()) {
            self.version == 3
        } else {
            self.version == 2 || self.version == 1 && self.answers.is_empty()
        };
        if !compatible
            || self.revision.is_empty()
            || self.integrity != self.checksum()?.to_string()
            || self.frames.is_empty()
            || self.execution_count == 0
            || self.occurrence().split('#').next() != Some(&self.paused_stage_id)
        {
            return Err(Error(
                "invalid checkpoint identity, version or contents".into(),
            ));
        }
        for f in &self.frames {
            if f.address
                .rsplit_once('#')
                .and_then(|(_, i)| i.parse::<usize>().ok())
                .is_none_or(|i| i >= self.execution_count)
            {
                return Err(Error("invalid checkpoint occurrence".into()));
            }
            f.run.record.replay()?;
        }
        Ok(())
    }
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
        let p: Self = serde_json::from_slice(bytes).map_err(|e| Error(e.to_string()))?;
        p.verify()?;
        Ok(p)
    }
}

#[derive(Debug, Clone)]
// Keep by-value checkpoints in the native start/resume API.
#[allow(clippy::large_enum_variant)]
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
        checkpoint.verify()?;
        if self.failure.is_some()
            || self.last.is_some()
                && self
                    .checkpoint()
                    .is_none_or(|p| p.integrity != checkpoint.integrity)
        {
            return Err(Error("stale checkpoint".into()));
        }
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

pub struct Detached(pub(crate) thread::JoinHandle<Result<Run>>);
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
    pub answer: Option<crate::questions::Answered>,
    pub answers: Vec<crate::questions::Answered>,
    pub current: String,
    // Only the last executed fork or selector can supply mapper input.
    pub branch_results: Option<State>,
    // The coordinator assigns occurrence IDs before dispatching any workers.
    control: Option<(String, &'static str, usize)>,
}
impl Machine {
    pub fn new(root: Context) -> Self {
        Self {
            count: root.counter.clone(),
            root,
            reserved: None,
            visits: BTreeMap::new(),
            paused: None,
            frames: VecDeque::new(),
            answer: None,
            answers: Vec::new(),
            current: "root".into(),
            branch_results: None,
            control: None,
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
        if !o.count_back_edges && *n > o.max_iterations {
            return Err(Error(format!("iteration limit reached at {key}")));
        }
        self.current = format!("{key}#{index}");
        let occurrence = self.root.at(&self.current);
        if let Some((source, relation, remaining)) = &mut self.control {
            occurrence.emit(
                crate::EventKind::Control,
                json!({"source": source, "relation": relation}),
            );
            *remaining -= 1;
            if *remaining == 0 {
                self.control = None;
            }
        }
        Ok(occurrence)
    }
    pub fn controls(&mut self, relation: &'static str, count: usize) {
        if count > 0 && !self.root.options.observers.is_empty() {
            self.control = Some((self.current.clone(), relation, count));
        }
    }
    pub fn back_edge(&mut self, prefix: &str, target: &str) -> Result<()> {
        self.controls("loop", 1);
        if self.root.options.count_back_edges {
            let key = format!("loop:{prefix}{target}");
            let n = self.visits.entry(key).or_default();
            *n += 1;
            if *n > self.root.options.max_iterations {
                return Err(Error::new(
                    crate::FailureKind::Limit,
                    format!("iteration limit reached at {target}"),
                ));
            }
        }
        Ok(())
    }
    pub fn pause(&mut self, id: String, data: Value) {
        self.paused = Some(Checkpoint {
            version: 2,
            integrity: String::new(),
            nonce: crate::sinks::identity(),
            revision: self.root.options.revision.clone(),
            settings: Checkpoint::settings(&self.root.options),
            paused_stage_id: id,
            pause_data: data,
            execution_count: self.count.load(Ordering::Relaxed),
            visit_counts: self.visits.clone(),
            chart: Value::Null,
            answers: std::mem::take(&mut self.answers),
            marks: self.root.hidden(),
            operations: self
                .root
                .operations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            frames: VecDeque::new(),
        })
    }
    pub fn capture(&mut self, pc: usize, run: &mut Run, address: String) {
        if let Some(p) = &mut self.paused {
            p.frames.push_front(Frame {
                pc,
                placements: placements(run),
                run: std::mem::take(run),
                address,
                placement: None,
                waits: Default::default(),
                items: None,
                branch_results: self.branch_results.take(),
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
    let mut lifecycle = None;
    let started = std::time::Instant::now();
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
        run.state = options.defaults.clone();
        run.state.extend(options.initial_state.clone());
        run.state.extend(options.read_only.clone());
        let mut base = Value::Object(run.state.clone());
        crate::inspect::mask(&mut base, &options.redacted_keys);
        run.record.initial_state = base.as_object_mut().map(std::mem::take).unwrap_or_default();
        if options.sink.is_some() && !options.recording {
            return Err(Error("a sink requires recording".into()));
        }
        let mut machine = Machine::new(Context::root(options, chart.and_then(|f| f.budget))?);
        if !machine.root.options.observers.is_empty() {
            let o = &machine.root.options;
            machine.root.emit(crate::EventKind::RunStart,json!({"runId":machine.root.run_id(),"resume":resume.is_some(),"trace":machine.root.correlation(),"recording":o.recording,"attribution":o.track_reads,"capture":o.capture}));
            if let Some(f) = chart {
                machine
                    .root
                    .emit(crate::EventKind::Structure, json!({"nodes":f.nodes()}))
            }
            lifecycle = Some(machine.root.clone());
        }
        if let Some((p, answer)) = resume {
            p.verify()?;
            if p.settings != Checkpoint::settings(&machine.root.options)
                || p.revision != machine.root.options.revision
            {
                return Err(Error("checkpoint settings or revision mismatch".into()));
            }
            if chart.is_none_or(|c| p.chart != c.checkpoint_shape()) || p.frames.is_empty() {
                return Err(Error("checkpoint chart mismatch".into()));
            }
            machine.count.store(p.execution_count, Ordering::Relaxed);
            *machine
                .root
                .operations
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = p.operations;
            for key in p.marks {
                machine.root.hide(&key)
            }
            machine.visits = p.visit_counts;
            machine.frames = p.frames;
            machine.answer = Some(crate::questions::Answered {
                question: p.pause_data,
                answer,
            });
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
            if paused.frames.iter().any(|frame| frame.items.is_some()) {
                paused.version = 3;
            }
            paused.chart = chart
                .ok_or_else(|| Error("this chart cannot pause".into()))?
                .checkpoint_shape();
            paused.integrity = paused.checksum()?.to_string();
            paused.verify()?;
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
    if let Some(ctx) = lifecycle {
        ctx.emit(crate::EventKind::RunEnd,json!({"runId":ctx.run_id(),"outcome":match &result{Ok(Outcome::Complete(_))=>"ok",Ok(Outcome::Paused(_))=>"paused",Err(_)=>"failed"},"durationMicros":started.elapsed().as_micros()as u64}))
    }
    result.map_err(|error| {
        Box::new(Failure {
            error,
            run,
            runtime_stage_id: current,
        })
    })
}

impl Run {
    pub(crate) fn commit(
        &mut self,
        ctx: &Context,
        mut pending: crate::scope::Pending,
    ) -> Result<()> {
        for (id, r) in pending.children.drain(..) {
            self.keep_child(&id, r)
        }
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
        let bundle = self.record.commit_log.last().expect("committed");
        ctx.publish(|| {
            if let Some(log) = &ctx.log {
                log.commit(bundle)?
            }
            if let Some(slot) = &ctx.progress {
                let mut progress = slot.lock().unwrap();
                progress.pending = None;
                if let Some(item) = &mut progress.item {
                    item.state.clone_from(&self.state);
                    item.record.commit_log.push(bundle.clone());
                }
            }
            Ok(())
        })?
    }
    pub(crate) fn phase(&mut self, ctx: &Context, phase: crate::Phase) -> Result<()> {
        if ctx.options.recording {
            if !ctx.options.observers.is_empty() {
                ctx.emit(crate::EventKind::Commit, json!({"phase":phase,"writes":[]}))
            }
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
        ctx.check()?;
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
