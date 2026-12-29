//! Fail-fast Flow jobs own their inputs. Only the coordinator can publish
//! their branch commits. A callback may outlive the run, but its access to
//! observers, child logs and in-flight writes ends at the stop boundary.
use crate::{Context, Error, FailureKind, FailurePolicy, Result, scope::Pending};
use std::{
    collections::BTreeMap,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Condvar, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

#[derive(Default)]
struct Group {
    stopped: OnceLock<Error>,
    publishing: Mutex<usize>,
    drained: Condvar,
    open: Mutex<BTreeMap<Vec<String>, crate::sinks::Log>>,
}

impl Group {
    fn stop(&self, reason: Error) {
        let _ = self.stopped.set(reason);
    }

    fn settle(&self) -> Result<()> {
        // No new publication can start once stopped. Drain only already
        // admitted sink/observer calls, never the body of a user stage.
        let active = self.publishing.lock().unwrap();
        drop(self.drained.wait_while(active, |n| *n != 0).unwrap());
        let open = std::mem::take(&mut *self.open.lock().unwrap());
        // Children before parents, and before the coordinator closes the root.
        let mut result = Ok(());
        for (_, log) in open.into_iter().rev() {
            result = result.and(log.close("failed"));
        }
        result
    }
}

#[derive(Default)]
pub(crate) struct Progress {
    pub pending: Option<Pending>,
    pub started: bool,
    pub ended: bool,
    pub stream: Option<String>,
    // A started parallel_for_each item can outlive the parent. Keep its
    // committed prefix so a failed snapshot still supports drill-down.
    pub item: Option<crate::Run>,
}
pub(crate) type Slot = Arc<Mutex<Progress>>;

pub(crate) struct Branch {
    group: Arc<Group>,
    parent: Option<Arc<Branch>>,
    finished: AtomicBool,
}
impl Branch {
    pub(crate) fn reason(&self) -> Option<&Error> {
        if self.finished.load(Ordering::Acquire) {
            return None;
        }
        self.group
            .stopped
            .get()
            .or_else(|| self.parent.as_ref()?.reason())
    }

    pub(crate) fn publish<T>(&self, f: impl FnOnce() -> T) -> Result<T> {
        let mut leases = Vec::new();
        let mut branch = Some(self);
        while let Some(b) = branch {
            let mut count = b.group.publishing.lock().unwrap();
            if let Some(err) = b.group.stopped.get() {
                return Err(err.clone());
            }
            *count += 1;
            leases.push(Lease(&b.group));
            branch = b.parent.as_deref();
        }
        Ok(f())
    }

    pub(crate) fn opened(&self, path: &[String], log: &crate::sinks::Log) {
        self.group
            .open
            .lock()
            .unwrap()
            .insert(path.to_vec(), log.clone());
    }
    pub(crate) fn closed(&self, path: &[String]) {
        self.group.open.lock().unwrap().remove(path);
    }

    pub(crate) fn parent(&self) -> Option<Arc<Self>> {
        self.parent.clone()
    }
}
struct Lease<'a>(&'a Group);
impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut n = self.0.publishing.lock().unwrap();
        *n -= 1;
        if *n == 0 {
            self.0.drained.notify_all();
        }
    }
}

// A stuck OS thread retains its permit until it actually exits. Repeated
// failed runs cannot exhaust the process by replacing those threads forever.
static LIVE: AtomicUsize = AtomicUsize::new(0);
struct Permit;
impl Permit {
    fn acquire() -> Result<Self> {
        let permit = Self;
        if LIVE.fetch_add(1, Ordering::AcqRel) >= 512 {
            return Err(Error::new(
                FailureKind::Limit,
                "fail-fast worker capacity reached",
            ));
        }
        Ok(permit)
    }
}
impl Drop for Permit {
    fn drop(&mut self) {
        LIVE.fetch_sub(1, Ordering::AcqRel);
    }
}

fn stopped(id: &str) -> Error {
    Error::new(
        FailureKind::BranchStopped,
        format!("Stopped: parallel branch '{id}' failed, and this fan-out is failFast"),
    )
}

pub(crate) fn dispatch<J, T>(
    root: &Context,
    policy: FailurePolicy,
    workers: Option<usize>,
    jobs: Vec<J>,
    perform: impl Fn(J, Option<Arc<Branch>>) -> (T, Option<String>) + Send + Sync + 'static,
) -> Result<Vec<T>>
where
    J: Send + 'static,
    T: Send + 'static,
{
    let limit = workers
        .unwrap_or(usize::MAX)
        .min(root.options.max_concurrency);
    if policy == FailurePolicy::BestEffort {
        // Drain callbacks already in progress. Do not admit queued jobs after
        // a refusal, even when ordinary errors are local to a branch.
        return crate::parallel::parallel(limit, jobs, &root.refusal, |job| perform(job, None).0);
    }
    let n = jobs.len();
    let group = Arc::new(Group::default());
    let pending = Arc::new(Mutex::new(jobs.into_iter()));
    let perform = Arc::new(perform);
    let (tx, rx) = mpsc::channel();
    let result = (|| {
        let mut workers = Vec::new();
        for _ in 0..limit.min(n) {
            if group.stopped.get().is_some() {
                break;
            }
            let permit = Permit::acquire()?;
            let group = group.clone();
            let parent = root.branch.clone();
            let refusal = root.refusal.clone();
            let queue = pending.clone();
            let perform = perform.clone();
            let tx = tx.clone();
            let worker = thread::Builder::new()
                .spawn(move || {
                    let _permit = permit;
                    loop {
                        let job = {
                            let mut jobs = queue.lock().unwrap();
                            if group.stopped.get().is_some() || refusal.first().is_some() {
                                return;
                            }
                            let Some(job) = jobs.next() else { return };
                            job
                        };
                        let branch = Arc::new(Branch {
                            group: group.clone(),
                            parent: parent.clone(),
                            finished: AtomicBool::new(false),
                        });
                        let result =
                            catch_unwind(AssertUnwindSafe(|| perform(job, Some(branch.clone()))));
                        // Dequeue, first failure and completion order share one lock.
                        let _order = queue.lock().unwrap();
                        if group.stopped.get().is_some() || refusal.first().is_some() {
                            return;
                        }
                        branch.finished.store(true, Ordering::Release);
                        match result {
                            Ok((value, failed)) => {
                                if let Some(id) = &failed {
                                    group.stop(stopped(id));
                                }
                                if tx.send(Ok((value, failed.is_some()))).is_err()
                                    || failed.is_some()
                                {
                                    return;
                                }
                            }
                            Err(_) => {
                                let e = Error("fork worker panicked".into());
                                group.stop(e.clone());
                                let _ = tx.send(Err(e));
                                return;
                            }
                        }
                    }
                })
                .map_err(|e| Error(e.to_string()))?;
            workers.push(worker);
        }
        drop(tx);
        let mut completed = Vec::with_capacity(n);
        while completed.len() < n {
            match rx.recv_timeout(Duration::from_millis(5)) {
                Ok(item) => {
                    let (value, failed) = item?;
                    completed.push(value);
                    if failed {
                        break;
                    }
                }
                // Unlike fail-fast cancellation, refusal lets admitted callbacks
                // exit normally. They no longer publish completion messages.
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let status = root.check();
                    if root.refusal.first().is_some() {
                        break;
                    }
                    status?;
                }
                Err(_) if root.refusal.first().is_some() => break,
                Err(_) => return Err(Error("fork worker disconnected".into())),
            }
        }
        if group.stopped.get().is_none() {
            for worker in workers {
                worker
                    .join()
                    .map_err(|_| Error("fork worker panicked".into()))?;
            }
        }
        root.refusal.check()?;
        Ok(completed)
    })();
    if let Err(e) = &result {
        group.stop(e.clone());
    }
    if group.stopped.get().is_some() {
        // Drop queued inputs here even if a callback never returns.
        let remaining = std::mem::replace(&mut *pending.lock().unwrap(), Vec::new().into_iter());
        drop(remaining);
        group.settle()?;
    }
    result
}
