use crate::stop::{Slot, dispatch};
use crate::{
    Error, FailurePolicy, Flow, Phase, Result, Run, Scope, Stage, State, execution::Machine,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, mpsc},
    thread,
};

// Completed runs already live in the parent. Only unfinished items need
// continuations. The lowest index owns the current question, even if other
// workers reached their questions earlier.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ItemBatch {
    pub len: usize,
    pub began_at: usize,
    pub reads: Vec<String>,
    pub policy: FailurePolicy,
    pub failed: BTreeSet<usize>,
    pub(crate) waiting: BTreeMap<usize, ItemWait>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ItemWait {
    pub(crate) address: String,
    pub(crate) shape: Value,
    pub(crate) visits: BTreeMap<String, usize>,
    pub(crate) stage: String,
    pub(crate) question: Value,
    pub(crate) answers: Vec<crate::questions::Answered>,
    pub(crate) frames: VecDeque<crate::execution::Frame>,
}

mod item;
use item::{ItemResult, Job};

impl ItemBatch {
    pub fn new(len: usize, began_at: usize, policy: FailurePolicy) -> Self {
        Self {
            len,
            began_at,
            policy,
            reads: vec![],
            failed: BTreeSet::new(),
            waiting: BTreeMap::new(),
        }
    }
    pub fn next(&self) -> Option<usize> {
        self.waiting.keys().next().copied()
    }
    pub fn suspend(mut self, m: &mut Machine, pc: usize, run: &mut Run, address: String) {
        // Promote the active path into the ordinary frame stack. This keeps
        // occurrence(), question matching and nested mounts on the same path.
        let active = self.waiting.values_mut().next().expect("waiting item");
        m.answers = std::mem::take(&mut active.answers);
        m.pause(std::mem::take(&mut active.stage), active.question.take());
        m.capture(pc, run, address);
        let paused = m.paused.as_mut().unwrap();
        paused.frames_mut().append(&mut active.frames);
        paused.frames_mut().front_mut().unwrap().items = Some(Box::new(self));
    }
}

// Share the work queue, not the outputs. The iterator assigns each worker
// its owned input and, for ordered mapping, its exclusive output slot.
fn for_each_job<T: Send>(
    limit: usize,
    jobs: impl ExactSizeIterator<Item = T> + Send,
    admit: impl Fn() -> bool + Sync,
    perform: impl Fn(T) + Sync,
) -> Result<()> {
    let workers_count = limit.min(jobs.len());
    let jobs = &std::sync::Mutex::new(jobs);
    thread::scope(|scope| {
        let mut workers = vec![];
        for _ in 0..workers_count {
            let perform = &perform;
            let admit = &admit;
            let worker = thread::Builder::new()
                .spawn_scoped(scope, move || {
                    loop {
                        let job = {
                            let mut queue = jobs.lock().unwrap_or_else(|e| e.into_inner());
                            if !admit() {
                                break;
                            }
                            queue.next()
                        };
                        let Some(job) = job else { break };
                        perform(job);
                    }
                })
                .map_err(|e| Error(e.to_string()))?;
            workers.push(worker)
        }
        let mut failed = false;
        for worker in workers {
            failed |= worker.join().is_err()
        }
        if failed {
            return Err(Error("fork worker panicked".into()));
        }
        Ok(())
    })
}

// Other fan-outs still observe completion order.
pub(crate) fn parallel<T: Send, U: Send>(
    limit: usize,
    jobs: Vec<T>,
    refusal: &crate::refusal::Refusal,
    perform: impl Fn(T) -> U + Sync,
) -> Result<Vec<U>> {
    let (tx, rx) = mpsc::channel();
    for_each_job(
        limit,
        jobs.into_iter(),
        || refusal.first().is_none(),
        |job| {
            let _ = tx.send(perform(job));
        },
    )?;
    drop(tx);
    refusal.check()?;
    Ok(rx.into_iter().collect())
}

// A successful batch has exactly one result per input. No per-item channel
// messages, reorder buffer or Clone bound. Wait for every worker on failure.
pub(crate) fn map_ordered<T: Send, U: Send>(
    limit: usize,
    values: Vec<T>,
    work: impl Fn(usize, T) -> Result<U> + Sync,
) -> Result<Vec<U>> {
    let mut slots: Vec<Option<U>> = std::iter::repeat_with(|| None).take(values.len()).collect();
    let first = std::sync::Mutex::new(None);
    let jobs = values.into_iter().enumerate().zip(slots.iter_mut());
    for_each_job(
        limit,
        jobs,
        || true,
        |((index, item), slot)| match work(index, item) {
            Ok(output) => *slot = Some(output),
            Err(error) => {
                first.lock().unwrap().get_or_insert(error);
            }
        },
    )?;
    if let Some(error) = first.into_inner().unwrap() {
        return Err(error);
    }
    Ok(slots
        .into_iter()
        .map(|v| v.expect("each worker filled its assigned slot"))
        .collect())
}

impl Run {
    pub(crate) fn fork(
        &mut self,
        m: &mut Machine,
        prefix: &str,
        branches: Vec<&Stage>,
        policy: FailurePolicy,
        mut waits: std::collections::VecDeque<crate::execution::BranchWait>,
        pc: usize,
    ) -> Result<()> {
        let reenter = waits.pop_front();
        if reenter.is_some() {
            m.answers.push(
                m.answer
                    .take()
                    .ok_or_else(|| Error("missing branch answer".into()))?,
            );
        }

        if self.state.get("runs").is_some_and(|runs| !runs.is_object()) {
            return Err(Error("runs must be an object".into()));
        }
        let mut active = std::collections::BTreeMap::new();
        let mut jobs = vec![];
        for stage in branches
            .into_iter()
            .filter(|s| reenter.as_ref().is_none_or(|w| w.name == s.id))
        {
            let ctx = m.next(prefix, &stage.id)?;
            let key = if ctx.options.qualify_branches {
                format!("{prefix}{}", stage.id)
            } else {
                stage.id.clone()
            };
            let slot = (policy == FailurePolicy::FailFast).then(Slot::default);
            if let Some(slot) = &slot {
                active.insert(
                    ctx.id.clone(),
                    (stage.id.clone(), key.clone(), ctx.clone(), slot.clone()),
                );
            }
            jobs.push((stage.clone(), key, ctx, slot));
        }
        if reenter.is_some() && jobs.len() != 1 {
            return Err(Error("waiting branch not found".into()));
        }
        let prior = m.answers.clone();
        // Return ownership directly on the normal path. Only a worker
        // retaining a reference past dispatch can require a copy.
        let parent = Arc::new(std::mem::take(&mut self.state));
        let inputs = parent.clone();
        let completed = dispatch(
            &m.root,
            policy,
            None,
            jobs,
            move |(stage, key, ctx, slot), branch| {
                let mut worker = ctx.clone();
                worker.enter_branch(branch);
                worker.progress = slot;
                if reenter.is_some() {
                    worker.emit(crate::EventKind::Resume, Value::Null)
                }
                let empty = State::new();
                let local = inputs
                    .get("runs")
                    .and_then(|r| r.get(&key))
                    .and_then(Value::as_object)
                    .unwrap_or(&empty);
                let (result, pending) = stage.prepare(local, Some(&inputs), worker, &prior);
                let failed = result.is_err().then(|| stage.display_path(&ctx));
                ((stage.id, ctx, result, pending), failed)
            },
        );
        self.state = Arc::unwrap_or_clone(parent);
        let completed = completed?;
        let failed = policy == FailurePolicy::FailFast && completed.iter().any(|t| t.2.is_err());
        // A mapper sees dispatch results, never the branch's private state.
        // Keep IDs qualified even when the state uses local branch names.
        let mut table =
            (!prefix.is_empty()).then(|| m.branch_results.get_or_insert_with(State::new));
        let mut pending_waits = Vec::new();
        let mut first_failure = None;
        for (name, ctx, result, mut pending) in completed {
            m.root.check()?;
            if failed {
                active.remove(&ctx.id);
                pending.question = None;
            }
            if let Some(table) = table.as_mut()
                && pending.question.is_none()
            {
                let id = format!("{prefix}{name}");
                let mut entry = json!({"id":id,"isError":result.is_err()});
                if result.is_err() {
                    entry["result"] = json!({});
                }
                table.insert(id, entry);
            }
            if let Some(question) = pending.question.take() {
                m.answers = std::mem::take(&mut pending.prior);
                ctx.emit(crate::EventKind::Pause, Value::Null);
                pending_waits.push(crate::execution::BranchWait {
                    name: name.clone(),
                    address: ctx.id.clone(),
                    question,
                });
            }
            if let Err(err) = result {
                ctx.emit(crate::EventKind::BranchError, json!({"branch":name}));
                if policy == FailurePolicy::FailFast || err.kind() == crate::FailureKind::Invalid {
                    first_failure.get_or_insert((ctx.id.clone(), err));
                }
            }
            let key = if ctx.options.qualify_branches {
                format!("{prefix}{name}")
            } else {
                name.to_owned()
            };
            self.commit_branch(&key, &ctx, pending)?;
        }
        if let Some((id, error)) = first_failure {
            for (name, key, mut ctx, slot) in active.into_values() {
                let progress = std::mem::take(&mut *slot.lock().unwrap());
                if let Some(stream) = progress.stream {
                    ctx.stream_id = Some(stream);
                    ctx.stream(crate::Stream::End);
                }
                if !progress.ended && progress.started {
                    ctx.emit(
                        crate::EventKind::StageEnd,
                        json!({"status":"failed","reason":"branch-stopped"}),
                    );
                }
                let Some(pending) = progress.pending else {
                    continue;
                };
                ctx.emit(
                    crate::EventKind::BranchError,
                    json!({"branch":name,"reason":"branch-stopped","failed":id}),
                );
                self.commit_branch(&key, &ctx, pending)?;
            }
            m.current = id;
            return Err(error);
        }
        if pending_waits.is_empty() {
            m.answers.clear()
        }
        pending_waits.sort_by_key(|w| {
            w.address
                .rsplit_once('#')
                .and_then(|(_, s)| s.parse::<usize>().ok())
        });
        for w in pending_waits.into_iter().rev() {
            waits.push_front(w)
        }
        if let Some(w) = waits.front() {
            m.pause(format!("{prefix}{}", w.name), w.question.clone());
            m.capture(pc, self, w.address.clone());
            m.paused
                .as_mut()
                .unwrap()
                .frames_mut()
                .front_mut()
                .unwrap()
                .waits = waits;
        }
        Ok(())
    }

    pub(crate) fn commit_branch(
        &mut self,
        name: &str,
        ctx: &crate::Context,
        mut pending: crate::scope::Pending,
    ) -> Result<()> {
        for (id, r) in pending.children.drain(..) {
            self.attach_child(ctx, &id, r)?
        }
        if let Some(bundle) = pending.apply_branch(&mut self.state, name)? {
            if !ctx.options.observers.is_empty() {
                ctx.emit(
                    crate::EventKind::Commit,
                    json!({"writes":bundle.trace,"tags":bundle.tags}),
                )
            }
            self.save_bundle(ctx, bundle)?;
            self.phase(ctx, Phase::Repeat)?
        } else {
            self.save_unrecorded(ctx)?;
        }
        Ok(())
    }

    fn item_markers(&mut self, ctx: &crate::Context) -> Result<()> {
        // This temporary run owns only the parent log markers. With recording
        // off, an empty commit would replace the outer item's working state.
        if !ctx.options.recording {
            return ctx.check();
        }
        self.invoke(ctx, |_| Ok(()))?;
        self.phase(ctx, Phase::Repeat)
    }

    pub(crate) fn fanout(
        &mut self,
        m: &mut Machine,
        prefix: &str,
        jobs: Vec<(usize, String, Flow, Value)>,
        batch: &mut ItemBatch,
        depth: usize,
        workers: Option<usize>,
    ) -> Result<()> {
        let policy = batch.policy;
        for (_, _, flow, _) in &jobs {
            flow.validate()?;
        }
        let mut prepared = Vec::with_capacity(jobs.len());
        let mut active = Vec::new();
        for job in jobs {
            let job = Job::prepare(m, prefix, job, batch)?;
            if policy == FailurePolicy::FailFast {
                active.push(job.snapshot());
            }
            prepared.push(job);
        }
        let prefix = prefix.to_owned();
        let completed = dispatch(&m.root, policy, workers, prepared, move |job, branch| {
            job.execute(&prefix, depth, branch)
        })?;
        if policy == FailurePolicy::FailFast
            && let Some(ItemResult {
                address,
                current,
                outcome: Err(error),
                ..
            }) = completed.last()
        {
            let ctx = m.root.at(address);
            m.current = if current.is_empty() || current == "root" {
                ctx.id.clone()
            } else {
                current.clone()
            };
            ctx.emit(crate::EventKind::BranchError, json!({"branch":ctx.id}));
            for (name, address, slot) in active {
                let ctx = m.root.at(&address);
                let mut saved = slot.lock().unwrap();
                let Some(mut child) = saved.item.take() else {
                    continue;
                };
                if let Some(pending) = saved.pending.take()
                    && let Some(bundle) = pending.apply(&mut child.state)
                {
                    child.record.commit_log.push(bundle);
                }
                drop(saved);
                child.placement = Some(ctx.id.clone());
                self.keep_child(&name, child);
                self.item_markers(&ctx)?;
            }
            return Err(error.clone());
        }
        drop(active);
        for ItemResult {
            slot,
            index: i,
            name,
            address,
            mut child,
            outcome,
            ..
        } in completed
        {
            m.root.check()?;
            let ctx = m.root.at(&address);
            match outcome {
                Err(error) if error.kind() == crate::FailureKind::Invalid => {
                    m.current = ctx.id.clone();
                    return Err(error);
                }
                Err(_) => {
                    batch.failed.insert(i);
                    ctx.emit(crate::EventKind::BranchError, json!({"branch":name}));
                }
                Ok(Some(wait)) => {
                    batch.waiting.insert(i, *wait);
                    continue;
                }
                Ok(None) => {
                    if let Some(slot) = slot {
                        child = slot
                            .lock()
                            .unwrap()
                            .item
                            .take()
                            .ok_or_else(|| Error("missing completed item".into()))?;
                    }
                }
            }
            if ctx.options.capture.handoffs && !ctx.options.observers.is_empty() {
                ctx.emit(crate::EventKind::Handoff,json!({"direction":"out","child":ctx.id,"index":i,"keys":child.state.keys().collect::<Vec<_>>()}))
            }
            self.item_markers(&ctx)?;
            child.placement = Some(ctx.id.clone());
            self.keep_child(&name, child);
        }
        Ok(())
    }
}
