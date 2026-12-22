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

struct ItemResult {
    index: usize,
    name: String,
    ctx: crate::Context,
    child: Run,
    current: String,
    outcome: Result<Option<Box<ItemWait>>>,
}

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

// Workers borrow a read-only view. The receiver observes actual completion order.
// Always join every handle, including after a panic, before releasing the parent.
pub(crate) fn parallel<T: Send, U: Send>(
    limit: usize,
    jobs: Vec<T>,
    perform: impl Fn(T) -> U + Sync,
) -> Result<Vec<U>> {
    let (tx, rx) = mpsc::channel();
    let workers_count = limit.min(jobs.len());
    let jobs = &std::sync::Mutex::new(jobs.into_iter());
    thread::scope(|scope| {
        let mut workers = vec![];
        for _ in 0..workers_count {
            let tx = tx.clone();
            let perform = &perform;
            let worker = thread::Builder::new()
                .spawn_scoped(scope, move || {
                    loop {
                        let job = jobs.lock().unwrap_or_else(|e| e.into_inner()).next();
                        let Some(job) = job else { break };
                        if tx.send(perform(job)).is_err() {
                            break;
                        }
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
    })?;
    drop(tx);
    Ok(rx.into_iter().collect())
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
                if policy == FailurePolicy::FailFast {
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
            self.keep_child(&id, r)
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
        }
        Ok(())
    }

    pub(crate) fn fanout(
        &mut self,
        m: &mut Machine,
        prefix: &str,
        jobs: Vec<(usize, String, Flow, Value)>,
        batch: &mut ItemBatch,
        depth: usize,
    ) -> Result<()> {
        let policy = batch.policy;
        for (_, _, flow, _) in &jobs {
            flow.validate()?;
        }
        let mut prepared = Vec::with_capacity(jobs.len());
        let mut active = std::collections::BTreeMap::new();
        for (i, name, flow, item) in jobs {
            let saved = batch.waiting.remove(&i);
            let ctx = if let Some(wait) = &saved {
                if wait.shape != flow.checkpoint_shape()
                    || wait.address.split('#').next() != Some(format!("{prefix}{name}").as_str())
                    || m.frames.is_empty()
                    || m.answer.is_none()
                {
                    return Err(Error("item implementation or address changed".into()));
                }
                m.root.at(&wait.address)
            } else {
                m.next(prefix, &name)?
            };
            let mut child = Run::default();
            let mut child_context = m.root.child(&ctx.id);
            if saved.is_some() {
                // Bind the original input without repeating a seed commit.
                let input = State::from_iter([("item".into(), item), ("index".into(), json!(i))]);
                child_context.bind(&flow, input)?;
            } else {
                let mut seed = Scope::new(&child.state, None, child_context.at(&ctx.id));
                seed.set("item", item)?;
                seed.set("index", i)?;
                if ctx.options.capture.handoffs && !ctx.options.observers.is_empty() {
                    ctx.emit(
                        crate::EventKind::Handoff,
                        json!({"child":ctx.id,"index":i,"direction":"in","keys":["item","index"]}),
                    )
                }
                if let Some(bundle) = seed.finish().apply(&mut child.state) {
                    child.record.commit_log.push(bundle)
                }
                child_context.bind(&flow, child.state.clone())?;
            }
            if policy == FailurePolicy::FailFast {
                let slot = Slot::default();
                child_context.progress = Some(slot.clone());
                if let Some(log) = &mut child_context.log {
                    log.progress = Some(slot.clone());
                }
                active.insert(i, (name.clone(), ctx.clone(), slot));
            }
            let mut worker = Machine::new(child_context);
            worker.count = m.count.clone();
            // A branch's mount and its first stage start together, before
            // opening the next item. Later stages allocate IDs as they run.
            if let Some(wait) = saved {
                worker.visits = wait.visits;
                worker.frames = std::mem::take(&mut m.frames);
                worker.answer = m.answer.take();
                worker.answers = std::mem::take(&mut m.answers);
            } else if !flow.is_empty() {
                worker.reserved = Some(m.count.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
            }
            prepared.push((i, name, flow, ctx, child, worker));
        }
        let prefix = prefix.to_owned();
        let completed = dispatch(
            &m.root,
            policy,
            prepared,
            move |(i, name, flow, ctx, mut child, mut worker), branch| {
                worker.root.enter_branch(branch);
                let path = format!("{prefix}{name}/");
                let prior = worker.frames.front().map_or(&child, |f| &f.run);
                if let Some(log) = &worker.root.log
                    && let Err(e) = log.open(&prior.record.initial_state, Some(&name))
                {
                    return (
                        ItemResult {
                            index: i,
                            name: name.clone(),
                            ctx,
                            child,
                            current: worker.current,
                            outcome: Err(e),
                        },
                        Some(name),
                    );
                }
                let result = (|| {
                    for bundle in &prior.record.commit_log {
                        if worker.frames.is_empty() && !worker.root.options.observers.is_empty() {
                            worker.root.at(&ctx.id).emit(
                                crate::EventKind::Commit,
                                json!({"writes":bundle.trace,"seed":true}),
                            );
                        }
                        if let Some(log) = &worker.root.log {
                            log.commit(bundle)?
                        }
                    }
                    if let Some(slot) = &worker.root.progress {
                        worker
                            .root
                            .publish(|| slot.lock().unwrap().item = Some(prior.clone()))?;
                    }
                    Ok(())
                })()
                .and_then(|()| flow.walk_child(&mut child, &mut worker, &path, depth + 1));
                let result = if let Some(log) = &worker.root.log {
                    let end = log.close(if result.is_err() {
                        "failed"
                    } else if worker.paused.is_some() {
                        "paused"
                    } else {
                        "ok"
                    });
                    end.and(result)
                } else {
                    result
                };
                let failed = result.is_err().then(|| name.clone());
                let outcome = result.map(|()| {
                    worker.paused.take().map(|paused| {
                        Box::new(ItemWait {
                            address: ctx.id.clone(),
                            shape: flow.checkpoint_shape(),
                            visits: paused.visit_counts,
                            stage: paused.paused_stage_id,
                            question: paused.pause_data,
                            answers: paused.answers,
                            frames: Arc::unwrap_or_clone(paused.frames),
                        })
                    })
                });
                (
                    ItemResult {
                        index: i,
                        name,
                        ctx,
                        child,
                        current: worker.current,
                        outcome,
                    },
                    failed,
                )
            },
        )?;
        if policy == FailurePolicy::FailFast
            && let Some(ItemResult {
                ctx,
                current,
                outcome: Err(error),
                ..
            }) = completed.last()
        {
            m.current = if current.is_empty() || current == "root" {
                ctx.id.clone()
            } else {
                current.clone()
            };
            ctx.emit(crate::EventKind::BranchError, json!({"branch":ctx.id}));
            for (name, ctx, slot) in active.into_values() {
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
                self.invoke(&ctx, |_| Ok(()))?;
                self.phase(&ctx, Phase::Repeat)?;
            }
            return Err(error.clone());
        }
        for ItemResult {
            index: i,
            name,
            ctx,
            mut child,
            outcome,
            ..
        } in completed
        {
            m.root.check()?;
            match outcome {
                Err(_) => {
                    batch.failed.insert(i);
                    ctx.emit(crate::EventKind::BranchError, json!({"branch":name}));
                }
                Ok(Some(wait)) => {
                    batch.waiting.insert(i, *wait);
                    continue;
                }
                Ok(None) => {}
            }
            if ctx.options.capture.handoffs && !ctx.options.observers.is_empty() {
                ctx.emit(crate::EventKind::Handoff,json!({"direction":"out","child":ctx.id,"index":i,"keys":child.state.keys().collect::<Vec<_>>()}))
            }
            self.invoke(&ctx, |_| Ok(()))?;
            self.phase(&ctx, Phase::Repeat)?;
            child.placement = Some(ctx.id.clone());
            self.keep_child(&name, child);
        }
        Ok(())
    }
}
