//! Structured event kinds and ordered observer delivery on a dedicated thread.
use crate::{Error, Event, Observer, Result};
use serde::{Deserialize, Serialize};
use std::{
    fmt,
    sync::{Arc, Mutex, mpsc},
    thread,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum EventKind {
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

enum Message {
    Deliver(Event),
    Drain(mpsc::Sender<()>),
}

struct Worker {
    tx: Option<mpsc::SyncSender<Message>>,
    handle: Option<thread::JoinHandle<()>>,
    failure: Mutex<Option<Error>>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Closing the last producer lets the receiver finish outstanding work.
        drop(self.tx.take());
        if let Some(h) = self.handle.take()
            && h.thread().id() != thread::current().id()
        {
            let _ = h.join();
        }
    }
}

/// Deliver events in order with bounded memory. A full queue applies
/// backpressure to the producer. Drain explicitly to observe worker failures.
#[derive(Clone)]
pub struct WorkerObserver(Arc<Worker>);
impl WorkerObserver {
    pub fn new(capacity: usize, observer: impl Observer + 'static) -> Result<Self> {
        let (tx, rx) = mpsc::sync_channel(capacity);
        let handle = thread::Builder::new()
            .name("footprint-observer".into())
            .spawn(move || {
                for message in rx {
                    match message {
                        Message::Deliver(event) => observer.observe(&event),
                        Message::Drain(done) => {
                            let _ = done.send(());
                        }
                    }
                }
            })
            .map_err(|e| Error(e.to_string()))?;
        Ok(Self(Arc::new(Worker {
            tx: Some(tx),
            handle: Some(handle),
            failure: Mutex::new(None),
        })))
    }
    fn send(&self, message: Message) -> Result<()> {
        if self
            .0
            .handle
            .as_ref()
            .is_some_and(|h| h.thread().id() == thread::current().id())
        {
            return Err(Error("recursive observer delivery".into()));
        }
        self.0
            .tx
            .as_ref()
            .expect("worker is live")
            .send(message)
            .map_err(|_| Error("observer task stopped".into()))
    }
    pub fn drain(&self) -> Result<()> {
        let (tx, rx) = mpsc::channel();
        self.send(Message::Drain(tx))?;
        rx.recv()
            .map_err(|_| Error("observer task stopped".into()))?;
        match self
            .0
            .failure
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        {
            None => Ok(()),
            Some(e) => Err(e),
        }
    }
}
impl Observer for WorkerObserver {
    fn observe(&self, event: &Event) {
        if let Err(error) = self.send(Message::Deliver(event.clone())) {
            *self.0.failure.lock().unwrap_or_else(|e| e.into_inner()) = Some(error)
        }
    }
}
