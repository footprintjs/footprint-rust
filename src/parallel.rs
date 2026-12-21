use crate::{
    Error, FailurePolicy, Flow, Phase, Result, Run, Scope, Stage, State, execution::Machine,
};
use serde_json::{Value, json};
use std::{sync::mpsc, thread};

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

        let parent = &self.state;
        let empty = State::new();
        let runs = parent
            .get("runs")
            .map(|v| {
                v.as_object()
                    .ok_or_else(|| Error("runs must be an object".into()))
            })
            .transpose()?;
        let jobs = branches
            .into_iter()
            .filter(|s| reenter.as_ref().is_none_or(|w| w.name == s.id))
            .map(|s| Ok((s, m.next(prefix, &s.id)?)))
            .collect::<Result<Vec<_>>>()?;
        if reenter.is_some() && jobs.len() != 1 {
            return Err(Error("waiting branch not found".into()));
        }
        let prior = &m.answers;
        let completed = parallel(m.root.options.max_concurrency, jobs, |(stage, ctx)| {
            if reenter.is_some() {
                ctx.emit(crate::EventKind::Resume, Value::Null)
            }
            let key = if ctx.options.qualify_branches {
                format!("{prefix}{}", stage.id)
            } else {
                stage.id.clone()
            };
            let local = runs
                .and_then(|r| r.get(&key))
                .and_then(Value::as_object)
                .unwrap_or(&empty);
            let (result, pending) = stage.prepare(local, Some(parent), ctx.clone(), prior);
            (&stage.id, ctx, result, pending)
        })?;
        let mut pending_waits = Vec::new();
        let mut first_failure = None;
        for (name, ctx, result, mut pending) in completed {
            m.root.check()?;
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
            m.paused.as_mut().unwrap().frames.front_mut().unwrap().waits = waits;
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
        jobs: Vec<(String, Flow, Value)>,
        policy: FailurePolicy,
        depth: usize,
    ) -> Result<Vec<Value>> {
        let mut values = vec![Value::Null; jobs.len()];
        for (_, flow, _) in &jobs {
            flow.validate()?;
        }
        let mut prepared = vec![];
        for (i, (name, flow, item)) in jobs.into_iter().enumerate() {
            let ctx = m.next(prefix, &name)?;
            let mut child = Run::default();
            let mut child_context = m.root.child(&ctx.id);
            let mut seed = Scope::new(&child.state, None, child_context.at(&ctx.id));
            seed.set("item", item)?;
            seed.set("index", i)?;
            if ctx.options.capture.handoffs {
                ctx.emit(
                    crate::EventKind::Handoff,
                    json!({"child":ctx.id,"index":i,"direction":"in","keys":["item","index"]}),
                )
            }
            let pending = seed.finish();

            if let Some(bundle) = pending.apply(&mut child.state) {
                child.record.commit_log.push(bundle)
            }
            child_context.bind(&flow, child.state.clone())?;
            let mut worker = Machine::new(child_context);
            worker.count = m.count.clone();
            // A branch's mount and its first stage start together, before
            // opening the next item. Later stages allocate IDs as they run.
            if !flow.is_empty() {
                worker.reserved = Some(m.count.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
            }
            prepared.push((i, name, flow, ctx, child, worker));
        }
        let completed = parallel(
            m.root.options.max_concurrency,
            prepared,
            |(i, name, flow, ctx, mut child, mut worker)| {
                let path = format!("{prefix}{name}/");
                if let Some(log) = &worker.root.log
                    && let Err(e) = log.open(&child.record.initial_state, Some(&name))
                {
                    return (i, name, ctx, child, worker, Err(e));
                }
                let result = (|| {
                    for bundle in &child.record.commit_log {
                        worker.root.at(&ctx.id).emit(
                            crate::EventKind::Commit,
                            json!({"writes":bundle.trace,"seed":true}),
                        );
                        if let Some(log) = &worker.root.log {
                            log.commit(bundle)?
                        }
                    }
                    flow.walk_child(&mut child, &mut worker, &path, depth + 1)
                })();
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
                (i, name, ctx, child, worker, result)
            },
        )?;
        for (i, name, ctx, child, worker, result) in completed {
            m.root.check()?;
            if worker.paused.is_some() {
                return Err(Error("cannot pause inside parallel_for_each".into()));
            }
            match result {
                Ok(()) => values[i] = Value::Object(child.state.clone()),
                Err(e) if policy == FailurePolicy::FailFast => return Err(e),
                Err(_) => ctx.emit(crate::EventKind::BranchError, json!({"branch":name})),
            }
            if ctx.options.capture.handoffs {
                ctx.emit(crate::EventKind::Handoff,json!({"direction":"out","child":ctx.id,"index":i,"keys":child.state.keys().collect::<Vec<_>>()}))
            }
            self.invoke(&ctx, |_| Ok(()))?;
            self.phase(&ctx, Phase::Repeat)?;
            let mut child = child;
            child.placement = Some(ctx.id.clone());
            self.keep_child(&name, child);
        }
        Ok(values)
    }
}
