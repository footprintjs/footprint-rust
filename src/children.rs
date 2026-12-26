//! The owner of a separately executed child serializes its state between waits.
use crate::{Cancellation, Checkpoint, Detached, Error, Flow, Options, Outcome, Result, Run};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitHandle {
    pub execution: String,
    pub implementation: String,
    pub occurrence: String,
    pub revision: u64,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct ChildSession {
    execution: String,
    implementation: String,
    revision: u64,
    waiting: Option<Checkpoint>,
    terminal: Option<Run>,
    failed: bool,
}
impl ChildSession {
    pub fn start(id: &str, flow: &Flow, opts: Options) -> Result<Self> {
        if id.is_empty() {
            return Err(Error("missing child implementation".into()));
        }
        let mut session = Self {
            execution: crate::sinks::identity(),
            implementation: id.into(),
            revision: 0,
            waiting: None,
            terminal: None,
            failed: false,
        };
        session.accept(flow.start(opts)?);
        Ok(session)
    }
    fn accept(&mut self, o: Outcome) {
        match o {
            Outcome::Paused(p) => {
                self.revision += 1;
                self.waiting = Some(p)
            }
            Outcome::Complete(r) => self.terminal = Some(r),
        }
    }
    pub fn wait(&self) -> Option<WaitHandle> {
        self.waiting.as_ref().map(|p| WaitHandle {
            execution: self.execution.clone(),
            implementation: self.implementation.clone(),
            revision: self.revision,
            occurrence: p.occurrence().into(),
        })
    }
    pub fn prompt(&self) -> Option<&Value> {
        self.waiting.as_ref().map(|p| &p.pause_data)
    }
    pub fn failed(&self) -> bool {
        self.failed
    }
    pub fn terminal(&self) -> Option<&Run> {
        self.terminal.as_ref()
    }
    pub fn resume(
        &mut self,
        handle: &WaitHandle,
        registry: &BTreeMap<String, Arc<Flow>>,
        answer: Value,
        opts: Options,
    ) -> Result<()> {
        if self.wait().as_ref() != Some(handle) {
            return Err(Error("stale child wait".into()));
        }
        let f = registry
            .get(&self.implementation)
            .ok_or_else(|| Error("missing child implementation".into()))?;
        let p = self.waiting.as_ref().expect("matched");
        if p.settings != Checkpoint::settings(&opts)
            || p.revision != opts.revision
            || !f.matches_checkpoint_shape(&p.chart)
        {
            return Err(Error("child revision mismatch".into()));
        }
        let p = crate::execution::VerifiedCheckpoint::new(p.clone())?;
        match f.resume_checked(p, answer, opts) {
            Ok(o) => {
                self.waiting = None;
                self.accept(o);
                Ok(())
            }
            Err(crate::execution::Halt::Refused(e)) => Err(e),
            Err(crate::execution::Halt::Failed(failure)) => {
                self.waiting = None;
                self.failed = true;
                Err(failure.error)
            }
        }
    }
}
/// Per-owner registry. Joining consumes the handle. Forgetting releases it
/// without cancellation. A timeout leaves unfinished children available.
#[derive(Default)]
pub struct DetachedGroup {
    jobs: BTreeMap<String, (Cancellation, Detached)>,
}
impl DetachedGroup {
    pub fn start(&mut self, f: Arc<Flow>, options: Options) -> Result<String> {
        let id = crate::sinks::identity();
        let cancel = options.cancel.clone();
        self.jobs.insert(id.clone(), (cancel, f.spawn(options)?));
        Ok(id)
    }
    pub fn start_after(
        &mut self,
        delay: Duration,
        f: Arc<Flow>,
        options: Options,
    ) -> Result<String> {
        let id = crate::sinks::identity();
        let cancel = options.cancel.clone();
        let task = std::thread::Builder::new()
            .spawn(move || {
                let started = Instant::now();
                while started.elapsed() < delay {
                    if options.cancel.cancelled() {
                        return Err(Error::new(
                            crate::FailureKind::Cancelled,
                            "cancelled before start",
                        ));
                    }
                    std::thread::sleep(
                        delay
                            .saturating_sub(started.elapsed())
                            .min(Duration::from_millis(5)),
                    )
                }
                f.run_with(options)
            })
            .map_err(|e| Error(e.to_string()))?;
        self.jobs.insert(id.clone(), (cancel, Detached(task)));
        Ok(id)
    }
    pub fn batch(
        &mut self,
        jobs: impl IntoIterator<Item = (Arc<Flow>, Options)>,
    ) -> Vec<Result<String>> {
        jobs.into_iter().map(|(f, o)| self.start(f, o)).collect()
    }
    pub fn list(&self) -> impl Iterator<Item = (&str, bool)> {
        self.jobs
            .iter()
            .map(|(id, (_, h))| (id.as_str(), h.finished()))
    }
    pub fn finished(&self, id: &str) -> Option<bool> {
        self.jobs.get(id).map(|(_, h)| h.finished())
    }
    pub fn cancel(&self, id: &str) -> bool {
        self.jobs.get(id).is_some_and(|(c, _)| {
            c.cancel();
            true
        })
    }
    pub fn forget(&mut self, id: &str) -> bool {
        self.jobs.remove(id).is_some()
    }
    pub fn join(&mut self, id: &str) -> Result<Run> {
        self.jobs
            .remove(id)
            .ok_or_else(|| Error("unknown handle".into()))?
            .1
            .join()
    }
    pub fn flush(&mut self, wait: Duration) -> BTreeMap<String, Result<Run>> {
        let t = Instant::now();
        let mut done = BTreeMap::new();
        loop {
            let ready: Vec<_> = self
                .list()
                .filter(|(_, done)| *done)
                .map(|(id, _)| id.to_owned())
                .collect();
            for id in ready {
                let result = self.join(&id);
                done.insert(id, result);
            }
            if self.jobs.is_empty() || t.elapsed() >= wait {
                break;
            }
            std::thread::sleep(Duration::from_millis(1).min(wait.saturating_sub(t.elapsed())))
        }
        done
    }
}
