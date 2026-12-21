//! Structured event kinds and ordered observer delivery on a dedicated thread.
use crate::{Error, Event, Observer, Result};
use serde::{Deserialize, Serialize};
use std::{
    fmt,
    sync::{Arc, Condvar, Mutex},
    thread,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum EventKind {
    Structure,
    Control,
    Source,
    Gap,
    Handoff,
    Warning,
    StageStart,
    StageEnd,
    RunStart,
    RunEnd,
    Mount,
    Attempt,
    Branch,
    Branches,
    BranchError,
    Break,
    Commit,
    Debug,
    Decision,
    Emit,
    Error,
    Eval,
    Log,
    Loop,
    Metric,
    Pause,
    Read,
    Reconcile,
    Resume,
    Retry,
    Selection,
    Skipped,
    StreamStart,
    StreamToken,
    StreamEnd,
    Touches,
    Truncated,
    Write,
}
impl fmt::Display for EventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Structure => "structure",
            Self::Control => "control",
            Self::Source => "source",
            Self::Gap => "gap",
            Self::Handoff => "handoff",
            Self::Warning => "warning",
            Self::StageStart => "stage-start",
            Self::StageEnd => "stage-end",
            Self::RunStart => "run-start",
            Self::RunEnd => "run-end",
            Self::Mount => "mount",
            Self::Attempt => "attempt",
            Self::Branch => "branch",
            Self::Branches => "branches",
            Self::BranchError => "branch-error",
            Self::Break => "break",
            Self::Commit => "commit",
            Self::Debug => "debug",
            Self::Decision => "decision",
            Self::Emit => "emit",
            Self::Error => "error",
            Self::Eval => "eval",
            Self::Log => "log",
            Self::Loop => "loop",
            Self::Metric => "metric",
            Self::Pause => "pause",
            Self::Read => "read",
            Self::Reconcile => "reconcile",
            Self::Resume => "resume",
            Self::Retry => "retry",
            Self::Selection => "selection",
            Self::Skipped => "skipped",
            Self::StreamStart => "stream-start",
            Self::StreamToken => "stream-token",
            Self::StreamEnd => "stream-end",
            Self::Touches => "touches",
            Self::Truncated => "truncated",
            Self::Write => "write",
        })
    }
}

#[derive(Clone, Copy, Default, Debug)]
pub enum Overflow {
    #[default]
    Block,
    DropOldest,
    Sample(usize),
}
#[derive(Debug, Default, Clone, Copy, Serialize)]
pub struct ObserverStats {
    pub received: u64,
    pub delivered: u64,
    pub dropped: u64,
    pub failed: u64,
    pub peak: usize,
}
#[derive(Default)]
struct Queue {
    events: std::collections::VecDeque<(u64, Event)>,
    active: Option<u64>,
    stats: ObserverStats,
    closed: bool,
}
#[derive(Default)]
struct Shared {
    queue: Mutex<Queue>,
    changed: Condvar,
}
impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn wait<'a>(&self, q: std::sync::MutexGuard<'a, Queue>) -> std::sync::MutexGuard<'a, Queue> {
        self.changed.wait(q).unwrap_or_else(|e| e.into_inner())
    }
}
struct Worker {
    shared: Arc<Shared>,
    capacity: usize,
    overflow: Overflow,
    handle: Option<thread::JoinHandle<()>>,
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.shared.lock().closed = true;
        self.shared.changed.notify_all();
        if let Some(h) = self.handle.take()
            && h.thread().id() != thread::current().id()
        {
            let _ = h.join();
        }
    }
}
#[derive(Clone)]
pub struct WorkerObserver(Arc<Worker>);
impl WorkerObserver {
    pub fn new(capacity: usize, observer: impl Observer + 'static) -> Result<Self> {
        Self::with_policy(capacity, Overflow::Block, observer)
    }
    pub fn with_policy(
        capacity: usize,
        overflow: Overflow,
        observer: impl Observer + 'static,
    ) -> Result<Self> {
        if matches!(overflow, Overflow::Sample(0)) {
            return Err(Error("sample interval must be positive".into()));
        }
        let shared = Arc::new(Shared::default());
        let worker = shared.clone();
        let handle = thread::Builder::new()
            .name("footprint-observer".into())
            .spawn(move || {
                loop {
                    let mut q = worker.lock();
                    while q.events.is_empty() && !q.closed {
                        q = worker.wait(q)
                    }
                    let Some((seq, e)) = q.events.pop_front() else {
                        break;
                    };
                    q.active = Some(seq);
                    drop(q);
                    worker.changed.notify_all();
                    let delivered = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        observer.observe(&e)
                    }))
                    .is_ok();
                    let mut q = worker.lock();
                    q.active = None;
                    if delivered {
                        q.stats.delivered += 1
                    } else {
                        q.stats.failed += 1
                    }
                    worker.changed.notify_all()
                }
            })
            .map_err(|e| Error(e.to_string()))?;
        Ok(Self(Arc::new(Worker {
            shared,
            capacity: capacity.max(1),
            overflow,
            handle: Some(handle),
        })))
    }
    fn recursive(&self) -> bool {
        self.0
            .handle
            .as_ref()
            .is_some_and(|h| h.thread().id() == thread::current().id())
    }
    pub fn stats(&self) -> ObserverStats {
        self.0.shared.lock().stats
    }
    pub fn drain(&self) -> Result<()> {
        self.wait_for(None)
    }
    pub fn drain_timeout(&self, limit: std::time::Duration) -> Result<()> {
        self.wait_for(Some(limit))
    }
    fn wait_for(&self, limit: Option<std::time::Duration>) -> Result<()> {
        if self.recursive() {
            return Err(Error("recursive drain".into()));
        }
        let start = std::time::Instant::now();
        let shared = &self.0.shared;
        let mut q = shared.lock();
        let through = q.stats.received;
        while q.active.is_some_and(|n| n <= through)
            || q.events.front().is_some_and(|(n, _)| *n <= through)
        {
            q = match limit {
                None => shared.wait(q),
                Some(d) => {
                    let remaining = d
                        .checked_sub(start.elapsed())
                        .ok_or_else(|| Error("observer drain deadline".into()))?;
                    shared
                        .changed
                        .wait_timeout(q, remaining)
                        .unwrap_or_else(|e| e.into_inner())
                        .0
                }
            }
        }
        if q.stats.failed > 0 {
            return Err(Error::new(crate::FailureKind::Observer, "observer failed"));
        }
        Ok(())
    }
}
impl Observer for WorkerObserver {
    fn observe(&self, e: &Event) {
        let s = &self.0.shared;
        let mut q = s.lock();
        if self.recursive() {
            q.stats.failed += 1;
            q.stats.received += 1;
            return;
        }
        if let Overflow::Sample(n) = self.0.overflow
            && !q.stats.received.is_multiple_of(n as u64)
        {
            q.stats.received += 1;
            q.stats.dropped += 1;
            return;
        }
        while q.events.len() >= self.0.capacity {
            if matches!(self.0.overflow, Overflow::DropOldest) {
                q.events.pop_front();
                q.stats.dropped += 1;
                break;
            }
            q = s.wait(q)
        }
        q.stats.received += 1;
        let seq = q.stats.received;
        q.events.push_back((seq, e.clone()));
        q.stats.peak = q.stats.peak.max(q.events.len());
        s.changed.notify_all()
    }
}
