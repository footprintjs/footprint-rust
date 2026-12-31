mod checksum;
mod migration;
pub(crate) use migration::finish_legacy_merges;
mod placements;
use crate::{Context, Error, Flow, Journal, Options, Result, Run, Scope, State, check_name};
use placements::{Placements, placements};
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

#[derive(Clone, Debug, Deserialize)]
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
    pub(crate) placements: Placements,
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
    // Old parent edits can outlive more than one pause of the same child.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub legacy_merges: Vec<String>,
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
    // The executor and caller can retain the same immutable continuation.
    pub(crate) frames: Arc<VecDeque<Frame>>,
}
impl Checkpoint {
    pub(crate) fn frames_mut(&mut self) -> &mut VecDeque<Frame> {
        Arc::make_mut(&mut self.frames)
    }
    pub fn occurrence(&self) -> &str {
        self.frames.back().map_or("", |f| f.address.as_str())
    }
    fn settings(o: &Options) -> Value {
        json!({"mergeRules":1,"input":o.input,"defaults":o.defaults,"initial":o.initial_state,"readonly":o.read_only,"protection":o.protection,"mask":o.redacted_keys,"track":o.track_reads,"recording":o.recording,"encoding":o.encoding,"capture":o.capture,"policy":o.failure_policy,"qualified":o.qualify_branches,"countEdges":o.count_back_edges,"maxDepth":o.max_depth.to_string(),"maxStages":o.max_stages.to_string(),"iterations":o.max_iterations.to_string()})
    }
    pub(crate) fn matches_settings(&self, options: &Options) -> bool {
        let mut expected = Self::settings(options);
        if self.settings.get("mergeRules").is_none() {
            expected.as_object_mut().unwrap().remove("mergeRules");
        }
        self.settings == expected
    }
    // Accidental corruption check only. Checkpoints must be kept in trusted storage.
    fn checksum(&self) -> Result<u64> {
        checksum::checksum(self)
    }
    pub fn verify(&self) -> Result<()> {
        if self.integrity != self.checksum()?.to_string() {
            return Err(Error(
                "invalid checkpoint identity, version or contents".into(),
            ));
        }
        self.validate_frames()
    }
    fn validate_frames(&self) -> Result<()> {
        // Before v2 a previously supplied answer had no question identity.
        // v3 adds pending item workers. Older readers must reject these frames.
        let compatible = if self.frames.iter().any(|frame| frame.items.is_some()) {
            self.version == 3
        } else {
            self.version == 2 || self.version == 1 && self.answers.is_empty()
        };
        if !compatible
            || self
                .settings
                .get("mergeRules")
                .is_some_and(|v| v.as_u64() != Some(1))
            || self.revision.is_empty()
            || self.frames.is_empty()
            || self.execution_count == 0
            || self.occurrence().split('#').next() != Some(&self.paused_stage_id)
        {
            return Err(Error(
                "invalid checkpoint identity, version or contents".into(),
            ));
        }
        for f in self.frames.iter() {
            if f.address
                .rsplit_once('#')
                .and_then(|(_, i)| i.parse::<usize>().ok())
                .is_none_or(|i| i >= self.execution_count)
            {
                return Err(Error("invalid checkpoint occurrence".into()));
            }
            f.run.record.validate_replay()?;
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
    /// Replace the contents of a caller-owned buffer, reusing its capacity.
    /// A serialization error leaves the buffer empty.
    pub fn save_into(&self, buffer: &mut Vec<u8>) -> Result<()> {
        buffer.clear();
        serde_json::to_writer(&mut *buffer, self).map_err(|e| {
            buffer.clear();
            Error(e.to_string())
        })
    }
    fn decode(bytes: &[u8]) -> Result<Self> {
        serde_json::from_slice(bytes).map_err(|e| Error(e.to_string()))
    }
    pub fn load(bytes: &[u8]) -> Result<Self> {
        let p = Self::decode(bytes)?;
        p.verify()?;
        Ok(p)
    }
}

// Only an owned, verified checkpoint can enter the execution loop. No
// application code can change public checkpoint fields after validation.
pub(crate) struct VerifiedCheckpoint(Checkpoint);

impl VerifiedCheckpoint {
    pub(crate) fn new(p: Checkpoint) -> Result<Self> {
        p.verify()?;
        Ok(Self(p))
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
// Only the owning resume attempt can grant another try. An application can
// construct a public error of the same kind or forward one from a separate run.
pub(crate) enum Halt {
    Refused(Error),
    Failed(Box<Failure>),
}
impl Halt {
    pub(crate) fn error(self) -> Error {
        match self {
            Self::Refused(e) => e,
            Self::Failed(f) => f.error,
        }
    }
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
        let checked = VerifiedCheckpoint::new(checkpoint)?;
        if self.failure.is_some()
            || self.last.is_some()
                && self
                    .checkpoint()
                    .is_none_or(|p| p.integrity != checked.0.integrity)
        {
            return Err(Error("stale checkpoint".into()));
        }
        self.drive(Some((checked, answer)))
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
    fn drive(&mut self, resume: Option<(VerifiedCheckpoint, Value)>) -> Result<Outcome> {
        self.journal.clear();
        // Keep the verified wait, including on a fresh executor. Checkpoint
        // frames are shared until the resumed machine needs mutable state.
        self.last = resume
            .as_ref()
            .map(|(checked, _)| Outcome::Paused(checked.0.clone()));
        self.failure = None;
        let options = self.options.clone().observe(self.journal.clone());
        match self.flow.drive(options, resume) {
            Ok(out) => {
                self.last = Some(out.clone());
                Ok(out)
            }
            Err(Halt::Refused(error)) => Err(error),
            Err(Halt::Failed(failure)) => {
                self.last = None;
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
            visit_counts: std::mem::take(&mut self.visits),
            chart: Value::Null,
            answers: std::mem::take(&mut self.answers),
            marks: self.root.hidden(),
            operations: self
                .root
                .operations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            frames: Arc::default(),
        })
    }
    pub fn capture(&mut self, pc: usize, run: &mut Run, address: String) {
        if let Some(p) = &mut self.paused {
            p.frames_mut().push_front(Frame {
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
        self.drive(options, None).map_err(Halt::error)
    }
    pub fn resume(
        &self,
        checkpoint: Checkpoint,
        answer: Value,
        options: Options,
    ) -> Result<Outcome> {
        self.resume_checked(VerifiedCheckpoint::new(checkpoint)?, answer, options)
            .map_err(Halt::error)
    }
    /// Decode and resume a trusted saved checkpoint with one verification.
    /// Use Checkpoint::load when the caller needs to inspect it first.
    pub fn resume_saved(&self, bytes: &[u8], answer: Value, options: Options) -> Result<Outcome> {
        self.resume(Checkpoint::decode(bytes)?, answer, options)
    }
    pub(crate) fn resume_checked(
        &self,
        checkpoint: VerifiedCheckpoint,
        answer: Value,
        options: Options,
    ) -> std::result::Result<Outcome, Halt> {
        self.drive(options, Some((checkpoint, answer)))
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
        resume: Option<(VerifiedCheckpoint, Value)>,
    ) -> std::result::Result<Outcome, Halt> {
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
    resume: Option<(VerifiedCheckpoint, Value)>,
    execute: impl FnOnce(&mut Run, &mut Machine) -> Result<()>,
) -> std::result::Result<Outcome, Halt> {
    let mut run = Run::default();
    let mut current = "root".to_owned();
    let mut log = None;
    let mut lifecycle = None;
    let mut refused = false;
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
        if resume.is_some() {
            machine.root.refusal = crate::refusal::Refusal::enabled();
            if let Some(log) = &mut machine.root.log {
                log.refusal = machine.root.refusal.clone();
            }
        }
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
        if let Some((VerifiedCheckpoint(p), answer)) = resume {
            if !p.matches_settings(&machine.root.options)
                || p.revision != machine.root.options.revision
            {
                return Err(Error("checkpoint settings or revision mismatch".into()));
            }
            if chart.is_none_or(|c| !c.matches_checkpoint_shape(&p.chart)) || p.frames.is_empty() {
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
            machine.frames = Arc::unwrap_or_clone(p.frames);
            if p.settings.get("mergeRules").is_none() {
                migration::restore(&mut machine.frames, &machine.root.hidden())?;
            }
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
        if let Some(failure) = machine.root.refusal.close_failure() {
            return Err(failure.clone());
        }
        if let Some(reason) = machine.root.refusal.first() {
            refused = true;
            return Err(reason.clone());
        }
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
            // Validate the new frames and seal once, before the checkpoint leaves the engine.
            paused.validate_frames()?;
            paused.integrity = paused.checksum()?.to_string();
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
                // Never turn a failed storage close into a retryable wait.
                refused = false;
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
        ctx.emit(crate::EventKind::RunEnd,json!({"runId":ctx.run_id(),"outcome":match &result{Ok(Outcome::Complete(_))=>"ok",Ok(Outcome::Paused(_))=>"paused",Err(_) if refused=>"paused",Err(_)=>"failed"},"durationMicros":started.elapsed().as_micros()as u64}))
    }
    result.map_err(|error| {
        if refused {
            return Halt::Refused(error);
        }
        Halt::Failed(Box::new(Failure {
            error,
            run,
            runtime_stage_id: current,
        }))
    })
}

impl Run {
    pub(crate) fn commit(
        &mut self,
        ctx: &Context,
        mut pending: crate::scope::Pending,
    ) -> Result<()> {
        ctx.refusal.check()?;
        for (id, r) in pending.children.drain(..) {
            self.attach_child(ctx, &id, r)?
        }
        let caught = pending.caught.take();
        pending.mirror_unrecorded(ctx)?;
        if let Some(bundle) = pending.apply(&mut self.state) {
            if !ctx.options.observers.is_empty() {
                ctx.emit(
                    crate::EventKind::Commit,
                    json!({"writes":bundle.trace,"tags":bundle.tags}),
                )
            }
            self.save_bundle(ctx, bundle)?
        }
        if let Some(caught) = caught {
            ctx.emit(
                crate::EventKind::Error,
                json!({"stage":caught.0,"caughtInto":caught.1}),
            );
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
                    // Empty commits and phase markers carry no state changes.
                    // A nested batch emits them from a temporary, empty run.
                    if !bundle.trace.is_empty() {
                        item.state.clone_from(&self.state);
                    }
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
