use crate::{Error, Result, State};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

/// Cancellation is cooperative. Side effects already performed cannot be undone.
#[derive(Clone, Default)]
pub struct Cancellation(Arc<AtomicBool>);
impl Cancellation {
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release)
    }
    pub fn cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub enum FailurePolicy {
    BestEffort,
    #[default]
    FailFast,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Event {
    #[serde(default)]
    pub run_id: String,
    #[serde(default)]
    pub sequence: usize,
    pub runtime_stage_id: String,
    pub kind: crate::EventKind,
    pub data: Value,
}

pub trait Observer: Send + Sync {
    fn observe(&self, event: &Event);
}
impl<F: Fn(&Event) + Send + Sync> Observer for F {
    fn observe(&self, event: &Event) {
        self(event)
    }
}

/// Clone this handle before starting a run to inspect live events or failures.
#[derive(Clone, Default)]
pub struct Journal(Arc<Mutex<Vec<Event>>>);
impl Observer for Journal {
    fn observe(&self, event: &Event) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(event.clone())
    }
}
impl Journal {
    pub fn events(&self) -> Vec<Event> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
    pub fn clear(&self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clear()
    }
    pub fn of_kind(&self, kind: crate::EventKind) -> Vec<Event> {
        self.events()
            .into_iter()
            .filter(|e| e.kind == kind)
            .collect()
    }
    pub fn narrative(&self) -> Vec<String> {
        self.events()
            .into_iter()
            .filter(|e| {
                matches!(
                    e.kind,
                    crate::EventKind::Commit
                        | crate::EventKind::Decision
                        | crate::EventKind::Selection
                        | crate::EventKind::Retry
                        | crate::EventKind::Pause
                        | crate::EventKind::Resume
                        | crate::EventKind::Error
                        | crate::EventKind::Break
                        | crate::EventKind::BranchError
                        | crate::EventKind::Reconcile
                )
            })
            .map(|e| format!("{} {} {}", e.runtime_stage_id, e.kind, e.data))
            .collect()
    }
}

#[derive(Clone, Debug)]
pub enum Stream {
    Start,
    Token(Value),
    End,
}
type StreamHandler = Arc<dyn Fn(&str, Stream) + Send + Sync>;
pub type Validator = Arc<dyn Fn(&Value) -> Result<()> + Send + Sync>;

#[derive(Clone)]
pub struct Options {
    pub defaults: State,
    pub read_only: State,
    pub protection: crate::Protection,
    pub capture: crate::Capture,
    pub encoding: crate::Encoding,
    pub failure_policy: FailurePolicy,
    pub resources: crate::Resources,
    pub sink: Option<Arc<dyn crate::Sink>>,
    pub input: Value,
    pub env: State,
    pub initial_state: State,
    pub max_iterations: usize,
    pub count_back_edges: bool,
    pub qualify_branches: bool,
    pub revision: String,
    pub max_concurrency: usize,
    pub max_depth: usize,
    pub max_stages: usize,
    pub timeout: Option<Duration>,
    pub deadline: Option<Instant>,
    pub cancel: Cancellation,
    pub recording: bool,
    pub track_reads: bool,
    pub redacted_keys: Vec<String>,
    pub observers: Vec<Arc<dyn Observer>>,
    pub stream: Option<StreamHandler>,
    pub validate_input: Option<Validator>,
    pub validate_output: Option<Validator>,
}
static PARALLELISM: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
    std::thread::available_parallelism()
        .map_or(2, usize::from)
        .clamp(2, 32)
});
impl Default for Options {
    fn default() -> Self {
        Self {
            defaults: State::new(),
            read_only: State::new(),
            protection: Default::default(),
            capture: Default::default(),
            encoding: Default::default(),
            failure_policy: Default::default(),
            resources: crate::Resources::default(),
            sink: None,
            input: json!({}),
            env: State::new(),
            initial_state: State::new(),
            max_iterations: 1000,
            count_back_edges: false,
            qualify_branches: false,
            revision: "1".into(),
            max_concurrency: *PARALLELISM,
            max_depth: 500,
            max_stages: usize::MAX,
            timeout: None,
            deadline: None,
            cancel: Cancellation::default(),
            recording: true,
            track_reads: true,
            redacted_keys: vec![],
            observers: vec![],
            stream: None,
            validate_input: None,
            validate_output: None,
        }
    }
}
impl Options {
    pub fn sink(mut self, sink: impl crate::Sink + 'static) -> Self {
        self.sink = Some(Arc::new(sink));
        self
    }
    pub fn input(mut self, value: Value) -> Self {
        self.input = value;
        self
    }
    pub fn environment(mut self, value: State) -> Self {
        self.env = value;
        self
    }
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.timeout = Some(duration);
        self
    }
    pub fn observe(mut self, observer: impl Observer + 'static) -> Self {
        self.observers.push(Arc::new(observer));
        self
    }
    pub fn on_stream(mut self, handler: impl Fn(&str, Stream) + Send + Sync + 'static) -> Self {
        self.stream = Some(Arc::new(handler));
        self
    }
    pub fn redact(mut self, key: impl Into<String>) -> Self {
        self.redacted_keys.push(key.into());
        self
    }
    pub fn validate_input(
        mut self,
        f: impl Fn(&Value) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.validate_input = Some(Arc::new(f));
        self
    }
    pub fn validate_output(
        mut self,
        f: impl Fn(&Value) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.validate_output = Some(Arc::new(f));
        self
    }
}

type Delay = Arc<dyn Fn(usize, &Error) -> Result<Duration> + Send + Sync>;
type CheckedFilter = Arc<dyn Fn(&Error) -> Result<bool> + Send + Sync>;
type RetryIf = Arc<dyn Fn(&Error) -> bool + Send + Sync>;
#[derive(Clone)]
pub struct Retry {
    pub attempts: usize,
    pub backoff: Duration,
    pub cap: Option<Duration>,
    pub exponential: bool,
    pub timeout: Option<Duration>,
    pub computed: Option<Delay>,
    pub checked_filter: Option<CheckedFilter>,
    pub jitter: Duration,
    pub retry_on: Option<RetryIf>,
}
impl Default for Retry {
    fn default() -> Self {
        Self {
            attempts: 1,
            backoff: Duration::ZERO,
            cap: None,
            exponential: false,
            timeout: None,
            computed: None,
            checked_filter: None,
            jitter: Duration::ZERO,
            retry_on: None,
        }
    }
}
impl Retry {
    pub fn new(attempts: usize) -> Self {
        Self {
            attempts,
            ..Self::default()
        }
    }
    pub fn backoff(mut self, duration: Duration) -> Self {
        self.backoff = duration;
        self
    }
    pub fn exponential(mut self, base: Duration, cap: Duration) -> Self {
        self.backoff = base;
        self.exponential = true;
        self.cap = Some(cap);
        self
    }
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.timeout = Some(duration);
        self
    }
    pub fn try_retry_if(
        mut self,
        f: impl Fn(&Error) -> Result<bool> + Send + Sync + 'static,
    ) -> Self {
        self.checked_filter = Some(Arc::new(f));
        self
    }
    pub fn retry_if(mut self, f: impl Fn(&Error) -> bool + Send + Sync + 'static) -> Self {
        self.retry_on = Some(Arc::new(f));
        self
    }
    pub fn computed(
        mut self,
        cap: Duration,
        f: impl Fn(usize, &Error) -> Result<Duration> + Send + Sync + 'static,
    ) -> Self {
        self.cap = Some(cap);
        self.computed = Some(Arc::new(f));
        self
    }
    pub fn jitter(mut self, max: Duration) -> Self {
        self.jitter = max;
        self
    }
    pub fn delay_for(&self, n: usize, error: &Error) -> Result<Duration> {
        let base = if let Some(f) = &self.computed {
            f(n, error)?
        } else {
            self.delay(n)
        };
        let jitter = if self.jitter.is_zero() {
            Duration::ZERO
        } else {
            use std::hash::{BuildHasher, RandomState};
            Duration::from_nanos(
                RandomState::new().hash_one(n)
                    % (self.jitter.as_nanos().min((u64::MAX - 1) as u128) as u64 + 1),
            )
        };
        Ok(base
            .saturating_add(jitter)
            .min(self.cap.unwrap_or(Duration::MAX))
            .max(error.retry_after().unwrap_or_default()))
    }
    pub fn delay(&self, attempt: usize) -> Duration {
        let factor = if self.exponential {
            1u32 << attempt.saturating_sub(1).min(31)
        } else {
            1
        };
        self.backoff
            .saturating_mul(factor)
            .min(self.cap.unwrap_or(Duration::MAX))
    }
}

#[derive(Clone, Debug)]
pub struct Attempt {
    pub series: String,
    pub number: usize,
    pub of: usize,
    pub target: String,
    pub idempotency_key: Option<String>,
}

#[derive(Clone)]
pub struct Context {
    pub(crate) refusal: crate::refusal::Refusal,
    pub(crate) branch: Option<Arc<crate::stop::Branch>>,
    pub(crate) progress: Option<crate::stop::Slot>,
    pub(crate) paused_attempt: Arc<AtomicBool>,
    pub(crate) operations: Arc<Mutex<std::collections::BTreeSet<String>>>,
    sequence: Arc<std::sync::atomic::AtomicUsize>,
    pub(crate) counter: Arc<std::sync::atomic::AtomicUsize>,
    pub(crate) depth: usize,
    identity: Arc<std::sync::OnceLock<String>>,
    mounted_input: Option<Arc<Value>>,
    correlation: Option<Arc<crate::Correlation>>,
    pub(crate) marks: Arc<Mutex<Vec<String>>>,
    pub(crate) log: Option<crate::sinks::Log>,
    pub(crate) options: Arc<Options>,
    pub(crate) id: String,
    pub(crate) deadline: Option<Instant>,
    pub(crate) attempt: Attempt,
    pub(crate) stream_id: Option<String>,
}

impl Context {
    pub(crate) fn root(mut options: Options, budget: Option<Duration>) -> Result<Self> {
        if options.max_concurrency == 0 {
            return Err(Error("max_concurrency must be positive".into()));
        }
        let correlation = crate::correlation::admit(&mut options.env)?.map(Arc::new);
        let now = Instant::now();
        let deadline = options
            .deadline
            .into_iter()
            .chain(
                [budget, options.timeout]
                    .into_iter()
                    .flatten()
                    .filter_map(|t| now.checked_add(t)),
            )
            .min();
        let ctx = Self {
            refusal: Default::default(),
            branch: None,
            progress: None,
            paused_attempt: Default::default(),
            operations: Default::default(),
            sequence: Default::default(),
            counter: Default::default(),
            depth: 0,
            identity: Default::default(),
            mounted_input: None,
            correlation,
            marks: Arc::new(Mutex::new(options.redacted_keys.clone())),
            log: options.sink.clone().map(crate::sinks::Log::new),
            options: Arc::new(options),
            id: "root".into(),
            deadline,
            attempt: Attempt {
                series: String::new(),
                number: 1,
                of: 1,
                target: "root".into(),
                idempotency_key: None,
            },
            stream_id: None,
        };
        ctx.check()?;
        Ok(ctx)
    }
    pub(crate) fn child(&self, address: &str) -> Self {
        let mut child = self.clone();
        child.progress = self.branch.as_ref().map(|_| Default::default());
        child.depth += 1;
        child.mounted_input = Some(Arc::new(json!({})));
        child.log = self
            .log
            .as_ref()
            .map(|log| log.child(address, child.progress.clone()));
        child
    }
    pub(crate) fn enter_branch(&mut self, branch: Option<Arc<crate::stop::Branch>>) {
        if let Some(branch) = branch {
            if let Some(log) = &mut self.log {
                log.branch = Some(branch.clone());
            }
            self.branch = Some(branch);
        }
    }

    pub(crate) fn publish<T>(&self, f: impl FnOnce() -> T) -> Result<T> {
        match &self.branch {
            Some(branch) => branch.publish(f),
            None => Ok(f()),
        }
    }
    /// The failure that stopped this branch, independent of run cancellation.
    pub fn branch_stop(&self) -> Option<&Error> {
        self.branch.as_ref()?.reason()
    }
    pub(crate) fn input(&self) -> &Value {
        self.mounted_input.as_deref().unwrap_or(&self.options.input)
    }
    pub(crate) fn bind(&mut self, flow: &crate::Flow, input: State) -> Result<()> {
        self.mounted_input = Some(Arc::new(Value::Object(input)));
        if let Some(schema) = &flow.schema {
            crate::validate_schema(&schema.input, self.input())?
        }
        if let Some(limit) = flow.budget.and_then(|d| Instant::now().checked_add(d)) {
            self.deadline = Some(self.deadline.map_or(limit, |x| x.min(limit)))
        }
        self.check()
    }
    pub(crate) fn at(&self, id: &str) -> Self {
        let mut ctx = self.clone();
        ctx.id = id.to_owned();
        ctx.attempt.target = id.to_owned();
        ctx.attempt.series = id.into();
        ctx
    }
    pub(crate) fn hidden(&self) -> Vec<String> {
        self.marks.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
    pub(crate) fn hide(&self, key: &str) {
        let mut marks = self.marks.lock().unwrap_or_else(|e| e.into_inner());
        if !marks.iter().any(|k| k == key) {
            marks.push(key.to_owned())
        }
    }
    pub fn correlation(&self) -> Option<&crate::Correlation> {
        self.correlation.as_deref()
    }
    pub fn run_id(&self) -> &str {
        self.log.as_ref().map_or_else(
            || self.identity.get_or_init(crate::sinks::identity).as_str(),
            |l| l.run_id.as_str(),
        )
    }
    pub fn runtime_stage_id(&self) -> &str {
        &self.id
    }
    pub fn attempt(&self) -> &Attempt {
        &self.attempt
    }
    pub fn remaining(&self) -> Option<Duration> {
        self.deadline
            .map(|d| d.saturating_duration_since(Instant::now()))
    }
    pub fn check(&self) -> Result<()> {
        self.check_with(Instant::now)
    }
    fn check_with(&self, now: impl FnOnce() -> Instant) -> Result<()> {
        self.refusal.check()?;
        if self.options.cancel.cancelled() {
            return Err(Error::new(
                crate::FailureKind::Cancelled,
                "execution cancelled",
            ));
        }
        if let Some(error) = self.branch_stop() {
            return Err(error.clone());
        }
        if self.deadline.is_some_and(|deadline| now() >= deadline) {
            return Err(Error::new(
                crate::FailureKind::Deadline,
                format!("deadline exceeded at {}", self.id),
            ));
        }
        Ok(())
    }
    pub(crate) fn emit(&self, kind: crate::EventKind, mut data: Value) {
        if self.options.observers.is_empty() {
            return;
        }
        let _ = self.publish(|| {
            crate::inspect::mask(&mut data, &self.hidden());
            let ev = Event {
                run_id: self.run_id().to_owned(),
                sequence: self.sequence.fetch_add(1, Ordering::Relaxed),
                runtime_stage_id: self.id.clone(),
                kind,
                data,
            };
            for o in &self.options.observers {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| o.observe(&ev)));
            }
        });
    }
    pub(crate) fn stream(&self, token: Stream) {
        let _ = self.publish(|| {
            let name = self.stream_id.as_deref().unwrap_or(&self.id);
            if let Some(slot) = &self.progress {
                match &token {
                    Stream::Start => slot.lock().unwrap().stream = Some(name.to_owned()),
                    Stream::End => slot.lock().unwrap().stream = None,
                    Stream::Token(_) => {}
                }
            }
            if let Some(f) = &self.options.stream
                && std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(name, token.clone())))
                    .is_err()
            {
                self.emit(
                    crate::EventKind::Warning,
                    json!({"stream":name,"reason":"handler failure"}),
                )
            }
            match token {
                Stream::Start => self.emit(crate::EventKind::StreamStart, json!(name)),
                Stream::Token(value) => self.emit(
                    crate::EventKind::StreamToken,
                    json!({"stream":name,"token":value}),
                ),
                Stream::End => self.emit(crate::EventKind::StreamEnd, json!(name)),
            }
        });
    }
    // A synchronous closure cannot be preempted safely. Check before/after
    // each attempt and while waiting, and never accept a late commit.
    pub(crate) fn attempts<T>(
        &self,
        kind: &str,
        target: &str,
        retry: &Retry,
        mut body: impl FnMut(&Context) -> Result<T>,
    ) -> Result<T> {
        if retry.attempts == 0 {
            return Err(Error("attempts must be positive".into()));
        }
        for n in 1..=retry.attempts {
            self.check()?;
            let mut attempt = self.clone();
            attempt.paused_attempt = Default::default();
            attempt.attempt.number = n;
            attempt.attempt.of = retry.attempts;
            attempt.attempt.target = target.into();
            let start = Instant::now();
            if let Some(limit) = retry.timeout.and_then(|d| start.checked_add(d)) {
                attempt.deadline = Some(self.deadline.map_or(limit, |d| d.min(limit)));
            }
            let answer = attempt.check().and_then(|_| body(&attempt));
            let answer = attempt.check().and(answer);
            self.refusal.check()?;
            let mut retrying = answer.as_ref().is_err_and(|e| {
                n < retry.attempts
                    && !matches!(
                        e.kind(),
                        crate::FailureKind::UnknownEffect
                            | crate::FailureKind::Cancelled
                            | crate::FailureKind::Declared
                    )
                    && self.check().is_ok()
                    && retry.retry_on.as_ref().is_none_or(|f| f(e))
            });
            let mut filter_error = None;
            if retrying
                && let Some(f) = &retry.checked_filter
                && let Err(error) = &answer
            {
                match f(error) {
                    Ok(next) => retrying = next,
                    Err(e) => {
                        retrying = false;
                        filter_error = Some(e)
                    }
                }
            }
            let mut delay = Duration::ZERO;
            let mut blocked = false;
            if retrying && let Err(error) = &answer {
                match retry.delay_for(n, error) {
                    Ok(d) => {
                        delay = d;
                        blocked = self.remaining().is_some_and(|remaining| d >= remaining);
                        if blocked {
                            retrying = false;
                            filter_error = Some(Error::new(
                                crate::FailureKind::Deadline,
                                "deadline prevents retry",
                            ))
                        }
                    }
                    Err(error) => {
                        retrying = false;
                        filter_error = Some(error)
                    }
                }
            }
            if !self.options.observers.is_empty()
                || self.log.is_some() && (retry.attempts > 1 || kind == "call")
            {
                let outcome = if self.options.cancel.cancelled() {
                    "aborted"
                } else if attempt.remaining() == Some(Duration::ZERO) {
                    "timeout"
                } else if attempt.paused_attempt.load(Ordering::Relaxed) {
                    "paused"
                } else if answer.is_ok() {
                    "ok"
                } else {
                    "failed"
                };
                let next = if outcome == "paused" {
                    "stop"
                } else if retrying {
                    "retry"
                } else if answer.is_ok() {
                    "done"
                } else {
                    "stop"
                };
                let reason = match outcome {
                    "ok" => "answered",
                    "paused" => "paused",
                    "aborted" => "cancelled",
                    _ if blocked => "insufficient-time",
                    _ if filter_error.is_some() => "policy-failed",
                    _ if retrying => "retryable",
                    _ if n == retry.attempts => "exhausted",
                    _ => "filtered",
                };
                let duration = start.elapsed();
                let record = json!({
                    "series":self.attempt.series, "kind":kind, "target":target,
                    "attempt":n, "of":retry.attempts, "category":answer.as_ref().err().map(Error::kind),
                    "durationMicros":duration.as_micros()as u64,"durationMs":duration.as_millis()as u64,
                    "outcome":outcome,"next":next,"reason":reason,
                    "decision":{"chosen":next,"remainingAttempts":retry.attempts-n,"delayMs":delay.as_millis()as u64}
                });
                if !self.options.observers.is_empty() {
                    self.emit(crate::EventKind::Attempt, record.clone());
                }
                if let Some(log) = &self.log
                    && (retry.attempts > 1 || kind == "call")
                {
                    let mut detail = json!({"record":record});
                    crate::inspect::mask(&mut detail, &self.hidden());
                    log.note("attempt", detail)?;
                }
            }
            if let Some(e) = filter_error {
                return Err(e);
            }
            if !retrying {
                return answer;
            }

            if kind == "stage"
                && let Some(slot) = &self.progress
            {
                self.publish(|| slot.lock().unwrap().pending = None)?;
            }
            self.emit(
                crate::EventKind::Retry,
                json!({"target":target,"attempt":n,"delayMs":delay.as_millis() as u64}),
            );
            self.wait(delay)?;
        }
        unreachable!()
    }
}

#[test]
fn deterministic_deadline_boundary_and_cancellation_precedence() -> Result<()> {
    let mut ctx = Context::root(Options::default(), None)?;
    let start = Instant::now();
    let stop = start + Duration::from_nanos(5);
    ctx.deadline = Some(stop);
    ctx.check_with(|| stop - Duration::from_nanos(1))?;
    assert_eq!(
        ctx.check_with(|| stop).unwrap_err().kind(),
        crate::FailureKind::Deadline
    );
    ctx.options.cancel.cancel();
    assert_eq!(
        ctx.check_with(|| stop).unwrap_err().kind(),
        crate::FailureKind::Cancelled
    );
    Ok(())
}
