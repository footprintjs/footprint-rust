//! A queued item has no execution stack until a worker claims it.
//! The coordinator validates the entire batch and reserves IDs in input order.
use super::*;
use crate::{Context, stop::Branch};

pub(super) struct Job {
    i: usize,
    name: String,
    address: String,
    flow: Flow,
    item: Value,
    context: Context,
    reserved: Option<usize>,
    saved: Option<Box<Resume>>,
}

struct Resume {
    visits: BTreeMap<String, usize>,
    frames: VecDeque<crate::execution::Frame>,
    answer: Option<crate::questions::Answered>,
    answers: Vec<crate::questions::Answered>,
}

pub(super) struct ItemResult {
    pub(super) slot: Option<Slot>,
    pub(super) index: usize,
    pub(super) name: String,
    pub(super) address: String,
    pub(super) child: Run,
    pub(super) current: String,
    pub(super) outcome: Result<Option<Box<ItemWait>>>,
}

impl Job {
    pub(super) fn prepare(
        m: &mut Machine,
        prefix: &str,
        job: (usize, String, Flow, Value),
        batch: &mut ItemBatch,
    ) -> Result<Self> {
        let (i, name, flow, item) = job;
        let saved = batch.waiting.remove(&i);
        let ctx = if let Some(wait) = &saved {
            if !flow.matches_checkpoint_shape(&wait.shape)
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
        let mut child_context = m.root.child(&ctx.id);
        // Validate before starting any worker. Seeding, handoffs and the
        // child's time budget belong to execution, not time in the queue.
        if let Some(schema) = &flow.schema {
            crate::validate_schema(&schema.input, &json!({"item":item,"index":i}))?;
        }
        if batch.policy == FailurePolicy::FailFast {
            let slot = Slot::default();
            child_context.progress = Some(slot.clone());
            if let Some(log) = &mut child_context.log {
                log.progress = Some(slot.clone());
            }
        }
        let reserved = (saved.is_none() && !flow.is_empty())
            .then(|| m.count.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
        let saved = saved.map(|wait| {
            Box::new(Resume {
                visits: wait.visits,
                frames: std::mem::take(&mut m.frames),
                answer: m.answer.take(),
                answers: std::mem::take(&mut m.answers),
            })
        });
        Ok(Self {
            i,
            name,
            address: ctx.id,
            flow,
            item,
            context: child_context,
            reserved,
            saved,
        })
    }

    pub(super) fn snapshot(&self) -> (String, String, Slot) {
        (
            self.name.clone(),
            self.address.clone(),
            self.context.progress.clone().expect("fail-fast slot"),
        )
    }

    pub(super) fn execute(
        self,
        prefix: &str,
        depth: usize,
        branch: Option<Arc<Branch>>,
    ) -> (ItemResult, Option<String>) {
        let Self {
            i,
            name,
            address,
            flow,
            item,
            context,
            reserved,
            saved,
        } = self;
        let fail_fast = branch.is_some();
        let mut worker = Machine::new(context);
        worker.reserved = reserved;
        if let Some(saved) = saved {
            worker.visits = saved.visits;
            worker.frames = saved.frames;
            worker.answer = saved.answer;
            worker.answers = saved.answers;
        }
        worker.root.enter_branch(branch);
        let path = format!("{prefix}{name}/");
        let mut child = Run::default();
        let begin = (|| -> Result<()> {
            worker.root.check()?;
            let input = if worker.frames.is_empty() {
                let mut ctx = worker.root.at(&address);
                ctx.progress = None;
                let mut seed = Scope::new(&child.state, None, ctx.clone());
                seed.set("item", item)?;
                seed.set("index", i)?;
                if ctx.options.capture.handoffs && !ctx.options.observers.is_empty() {
                    ctx.emit(
                        crate::EventKind::Handoff,
                        json!({"child":address,"index":i,"direction":"in","keys":["item","index"]}),
                    );
                }
                if let Some(bundle) = seed.finish().apply(&mut child.state) {
                    child.record.commit_log.push(bundle);
                }
                child.state.clone()
            } else {
                State::from_iter([("item".into(), item), ("index".into(), json!(i))])
            };
            worker.root.bind(&flow, input)?;
            if let Some(log) = &worker.root.log {
                let prior = worker.frames.front().map_or(&child, |f| &f.run);
                log.open(&prior.record.initial_state, Some(&name))?;
            }
            Ok(())
        })();
        if let Err(e) = begin {
            return (
                ItemResult {
                    index: i,
                    slot: None,
                    name: name.clone(),
                    address,
                    child,
                    current: worker.current,
                    outcome: Err(e),
                },
                Some(name),
            );
        }
        let prior = worker.frames.front().map_or(&child, |f| &f.run);
        let result = (|| {
            for bundle in &prior.record.commit_log {
                if worker.frames.is_empty() && !worker.root.options.observers.is_empty() {
                    worker.root.at(&address).emit(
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

        let mut slot = None;
        let outcome = result.and_then(|()| {
            if let Some(paused) = worker.paused.take() {
                return Ok(Some(Box::new(ItemWait {
                    address: address.clone(),
                    shape: flow.checkpoint_shape(),
                    visits: paused.visit_counts,
                    stage: paused.paused_stage_id,
                    question: paused.pause_data,
                    answers: paused.answers,
                    frames: Arc::unwrap_or_clone(paused.frames),
                })));
            }
            // The completed run replaces its partial snapshot inside the stop barrier.
            // If another item fails before dispatch returns, the same slot still
            // owns this result. Only the success path takes it in completion order.
            if fail_fast {
                let progress = worker.root.progress.as_ref().expect("fail-fast slot");
                worker.root.publish(|| {
                    let mut saved = progress.lock().unwrap();
                    saved.pending = None;
                    saved.item = Some(std::mem::take(&mut child));
                })?;
                slot = Some(progress.clone());
            }
            Ok(None)
        });
        let failed = outcome.is_err().then(|| name.clone());
        (
            ItemResult {
                index: i,
                name,
                address,
                child,
                slot,
                current: worker.current,
                outcome,
            },
            failed,
        )
    }
}

// A sibling can stop this item after an inner child commits but before
// execute() returns. Retain that child with the in-flight state as well.
impl Run {
    pub(crate) fn attach_child(&mut self, ctx: &Context, name: &str, child: Run) -> Result<()> {
        if let Some(slot) = &ctx.progress {
            ctx.publish(|| {
                if let Some(item) = &mut slot.lock().unwrap().item {
                    item.keep_child(name, child.clone());
                }
            })?;
        }
        self.keep_child(name, child);
        Ok(())
    }

    // With recording disabled there is no bundle to advance the saved state.
    // Keep prior writes even when the next stage resets its pending changes.
    pub(crate) fn save_unrecorded(&self, ctx: &Context) -> Result<()> {
        if let Some(slot) = &ctx.progress {
            ctx.publish(|| {
                let mut progress = slot.lock().unwrap();
                if let Some(item) = &mut progress.item {
                    item.state.clone_from(&self.state);
                    progress.pending = None;
                }
            })?;
        }
        Ok(())
    }
}
