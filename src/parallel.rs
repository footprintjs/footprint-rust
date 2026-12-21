use crate::{
    Error, FailurePolicy, Flow, Phase, Result, Run, Scope, Stage, State, execution::Machine,
};
use serde_json::{Value, json};
use std::{sync::mpsc, thread};

// Workers borrow a read-only view. The receiver observes actual completion order.
// Always join every handle, including after a panic, before releasing the parent.
fn parallel<T: Send, U: Send>(jobs: Vec<T>, perform: impl Fn(T) -> U + Sync) -> Result<Vec<U>> {
    let (tx, rx) = mpsc::channel();
    thread::scope(|scope| {
        let mut workers = vec![];
        for job in jobs {
            let tx = tx.clone();
            let perform = &perform;
            let worker = thread::Builder::new()
                .spawn_scoped(scope, move || {
                    let _ = tx.send(perform(job));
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
    ) -> Result<()> {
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
            .map(|s| Ok((s, m.next(prefix, &s.id)?)))
            .collect::<Result<Vec<_>>>()?;
        let completed = parallel(jobs, |(stage, ctx)| {
            let local = runs
                .and_then(|r| r.get(&stage.id))
                .and_then(Value::as_object)
                .unwrap_or(&empty);
            let (result, pending) = stage.prepare(local, Some(parent), ctx.clone(), &[]);
            (&stage.id, ctx, result, pending)
        })?;
        for (name, ctx, result, pending) in completed {
            m.root.check()?;
            if pending.question.is_some() {
                return Err(Error("interrupt requires a sequential stage".into()));
            }
            if let Err(err) = result {
                ctx.emit(crate::EventKind::BranchError, json!({"branch":name}));
                if policy == FailurePolicy::FailFast {
                    m.current = ctx.id;
                    return Err(err);
                }
            }
            self.commit_branch(name, &ctx, pending)?;
        }
        Ok(())
    }

    pub(crate) fn commit_branch(
        &mut self,
        name: &str,
        ctx: &crate::Context,
        pending: crate::scope::Pending,
    ) -> Result<()> {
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
        let mut prepared = vec![];
        for (i, (name, flow, item)) in jobs.into_iter().enumerate() {
            flow.validate()?;
            let ctx = m.next(prefix, &name)?;
            let mut child = Run::default();
            let mut child_context = m.root.child(&ctx.id);
            let mut seed = Scope::new(&child.state, None, child_context.at(&ctx.id));
            seed.set("item", item)?;
            seed.set("index", i)?;
            let pending = seed.finish();

            if let Some(log) = &child_context.log {
                log.open(&child.record.initial_state, Some(&name))?
            }
            child.commit(&child_context.at(&ctx.id), pending)?;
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
        let completed = parallel(prepared, |(i, name, flow, ctx, mut child, mut worker)| {
            let path = format!("{prefix}{name}/");
            let result = flow.walk_child(&mut child, &mut worker, &path, depth + 1);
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
        })?;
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
            self.invoke(&ctx, |_| Ok(()))?;
            self.phase(&ctx, Phase::Repeat)?;
            self.keep_child(&name, child);
        }
        Ok(values)
    }
}
