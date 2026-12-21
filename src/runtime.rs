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
    pub resources: crate::Resources,
    pub sink: Option<Arc<dyn crate::Sink>>,
    pub input: Value,
    pub env: State,
    pub initial_state: State,
    pub max_iterations: usize,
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
impl Default for Options {
    fn default() -> Self {
        Self {
            resources: crate::Resources::default(),
            sink: None,
            input: json!({}),
            env: State::new(),
            initial_state: State::new(),
            max_iterations: 1000,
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

type RetryIf = Arc<dyn Fn(&Error) -> bool + Send + Sync>;
#[derive(Clone)]
pub struct Retry {
    pub attempts: usize,
    pub backoff: Duration,
    pub cap: Option<Duration>,
    pub exponential: bool,
    pub timeout: Option<Duration>,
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
    pub fn retry_if(mut self, f: impl Fn(&Error) -> bool + Send + Sync + 'static) -> Self {
        self.retry_on = Some(Arc::new(f));
        self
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
    pub number: usize,
    pub of: usize,
    pub target: String,
    pub idempotency_key: Option<String>,
}

#[derive(Clone)]
pub struct Context {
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
            mounted_input: None,
            correlation,
            marks: Arc::new(Mutex::new(options.redacted_keys.clone())),
            log: options.sink.clone().map(crate::sinks::Log::new),
            options: Arc::new(options),
            id: "root".into(),
            deadline,
            attempt: Attempt {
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
        child.mounted_input = Some(Arc::new(json!({})));
        child.log = self.log.as_ref().map(|log| log.child(address));
        child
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
        if self.options.cancel.cancelled() {
            return Err(Error("execution cancelled".into()));
        }
        if self.remaining() == Some(Duration::ZERO) {
            return Err(Error(format!("deadline exceeded at {}", self.id)));
        }
        Ok(())
    }
    pub(crate) fn emit(&self, kind: crate::EventKind, mut data: Value) {
        if self.options.observers.is_empty() {
            return;
        }
        crate::inspect::mask(&mut data, &self.hidden());
        let ev = Event {
            runtime_stage_id: self.id.clone(),
            kind,
            data,
        };
        for o in &self.options.observers {
            o.observe(&ev)
        }
    }
    pub(crate) fn stream(&self, token: Stream) {
        let name = self.stream_id.as_deref().unwrap_or(&self.id);
        if let Some(f) = &self.options.stream {
            f(name, token.clone())
        }
        match token {
            Stream::Start => self.emit(crate::EventKind::StreamStart, json!(name)),
            Stream::Token(value) => self.emit(
                crate::EventKind::StreamToken,
                json!({"stream":name,"token":value}),
            ),
            Stream::End => self.emit(crate::EventKind::StreamEnd, json!(name)),
        }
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
            attempt.attempt.number = n;
            attempt.attempt.of = retry.attempts;
            attempt.attempt.target = target.into();
            let start = Instant::now();
            if let Some(limit) = retry.timeout.and_then(|d| start.checked_add(d)) {
                attempt.deadline = Some(self.deadline.map_or(limit, |d| d.min(limit)));
            }
            let answer = attempt.check().and_then(|_| body(&attempt));
            let answer = attempt.check().and(answer);
            let retrying = answer.as_ref().is_err_and(|e| {
                n < retry.attempts
                    && self.check().is_ok()
                    && retry.retry_on.as_ref().is_none_or(|f| f(e))
            });
            if !self.options.observers.is_empty() {
                let outcome = if self.options.cancel.cancelled() {
                    "aborted"
                } else if attempt.remaining() == Some(Duration::ZERO) {
                    "timeout"
                } else if answer.is_ok() {
                    "ok"
                } else {
                    "failed"
                };
                let next = if retrying {
                    "retry"
                } else if answer.is_ok() {
                    "done"
                } else {
                    "stop"
                };
                self.emit(crate::EventKind::Attempt,json!({
                    "kind":kind,"target":target,"attempt":n,"of":retry.attempts,
                    "outcome":outcome,"next":next,"durationMicros":start.elapsed().as_micros() as u64
                }));
            }
            if !retrying {
                return answer;
            }
            let delay = retry.delay(n);
            self.emit(
                crate::EventKind::Retry,
                json!({"target":target,"attempt":n,"delayMs":delay.as_millis() as u64}),
            );
            if self.remaining().is_some_and(|d| delay >= d) {
                return Err(Error("deadline prevents retry".into()));
            }
            let wait = Instant::now();
            while let Some(left) = delay.checked_sub(wait.elapsed()) {
                self.check()?;
                std::thread::sleep(left.min(Duration::from_millis(10)));
            }
        }
        unreachable!()
    }
}
