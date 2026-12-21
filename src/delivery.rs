//! Explicit failure, buffering and flush policies for native record writers.
use crate::{Error, Result, Sink};
use serde_json::Value;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
impl<S: Sink + ?Sized> Sink for Arc<S> {
    fn write(&self, v: &Value) -> Result<()> {
        (**self).write(v)
    }
    fn flush(&self) -> Result<()> {
        (**self).flush()
    }
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OnError {
    Report,
    Fail,
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Flush {
    Auto,
    Manual,
}
#[derive(Clone, Debug, Default)]
pub struct SinkStats {
    pub received: usize,
    pub written: usize,
    pub pending: usize,
    pub failures: usize,
    pub flushes: usize,
    pub last_error: Option<Error>,
}
struct State {
    stats: SinkStats,
    queue: VecDeque<Value>,
}
pub struct Delivery<S> {
    sink: S,
    mode: OnError,
    flush: Flush,
    capacity: usize,
    state: Mutex<State>,
}
impl<S: Sink> Delivery<S> {
    /// A zero capacity delivers immediately. Positive capacities buffer up to that many entries.
    pub fn new(sink: S, mode: OnError, flush: Flush, capacity: usize) -> Self {
        Self {
            sink,
            mode,
            flush,
            capacity,
            state: Mutex::new(State {
                stats: Default::default(),
                queue: Default::default(),
            }),
        }
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn stats(&self) -> SinkStats {
        self.lock().stats.clone()
    }
    fn failure(&self, s: &mut State, e: Error) -> Result<()> {
        s.stats.failures += 1;
        s.stats.last_error = Some(e.clone());
        if self.mode == OnError::Fail {
            Err(e)
        } else {
            Ok(())
        }
    }
    fn deliver(&self, s: &mut State, e: &Value) -> Result<()> {
        match self.sink.write(e) {
            Ok(()) => {
                s.stats.written += 1;
                Ok(())
            }
            Err(e) => self.failure(s, e),
        }
    }
    fn drain(&self, s: &mut State, limit: Option<Duration>) -> Result<()> {
        let start = Instant::now();
        while !s.queue.is_empty() {
            if limit.is_some_and(|d| start.elapsed() >= d) {
                return self.failure(s, Error("sink deadline".into()));
            }
            let e = s.queue.pop_front().expect("nonempty");
            s.stats.pending = s.queue.len();
            self.deliver(s, &e)?
        }
        Ok(())
    }
    /// Deadline checked between writes. Underlying blocking I/O remains cooperative.
    pub fn finish(&self, limit: Option<Duration>) -> Result<()> {
        let mut s = self.lock();
        self.drain(&mut s, limit)?;
        if s.stats.pending > 0 {
            return Ok(());
        }
        s.stats.flushes += 1;
        if let Err(e) = self.sink.flush() {
            self.failure(&mut s, e)?
        }
        Ok(())
    }
}
impl<S: Sink> Sink for Delivery<S> {
    fn write(&self, e: &Value) -> Result<()> {
        let mut s = self.lock();
        s.stats.received += 1;
        if self.capacity == 0 {
            return self.deliver(&mut s, e);
        }
        if s.queue.len() == self.capacity {
            if self.flush == Flush::Manual {
                return self.failure(&mut s, Error("manual sink queue full".into()));
            }
            self.drain(&mut s, None)?
        }
        s.queue.push_back(e.clone());
        s.stats.pending = s.queue.len();
        Ok(())
    }
    fn flush(&self) -> Result<()> {
        if self.flush == Flush::Auto {
            self.finish(None)
        } else {
            Ok(())
        }
    }
}
