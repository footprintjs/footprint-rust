//! Experiment owned by one Rust consumer. Only pure count operations cross
//! threads. The host keeps ownership of the flow, scope and saved progress.
use super::bench::{Case, Counts, Family, Mode, Sample, TOTAL, Trial, add};
use footprint_rs::{
    Error, Flow, Result,
    strategy::{Execution, ExecutionPlan},
};
use serde::Serialize;
use std::{
    hint::black_box,
    ops::Range,
    panic::{UnwindSafe, catch_unwind},
    sync::{
        Arc,
        mpsc::{SyncSender, sync_channel},
    },
    thread::{self, JoinHandle},
    time::Instant,
};

const WIDTH: usize = 4;
type Work = Box<dyn FnOnce() -> Result<Counts> + Send + UnwindSafe>;

struct Job {
    work: Work,
    reply: SyncSender<Result<Counts>>,
}

pub struct Pool {
    lanes: Vec<SyncSender<Job>>,
    threads: Vec<JoinHandle<()>>,
}

impl Pool {
    pub fn new() -> Result<Self> {
        let mut pool = Self {
            lanes: Vec::with_capacity(WIDTH),
            threads: Vec::with_capacity(WIDTH),
        };
        for _ in 0..WIDTH {
            let (tx, rx) = sync_channel::<Job>(1);
            let handle = thread::Builder::new()
                .spawn(move || {
                    while let Ok(Job { work, reply }) = rx.recv() {
                        let value = catch_unwind(work)
                            .unwrap_or_else(|_| Err(Error("count worker panicked".into())));
                        let _ = reply.send(value);
                    }
                })
                .map_err(|e| Error(e.to_string()))?;
            pool.threads.push(handle);
            pool.lanes.push(tx);
        }
        Ok(pool)
    }

    // Match Phase Q's contiguous chunks. A private single-use reply per
    // chunk prevents concurrent callers from seeing one another's counts.
    pub fn run(
        &self,
        range: Range<usize>,
        work: impl FnOnce(Range<usize>) -> Result<Counts> + Clone + Send + UnwindSafe + 'static,
    ) -> Result<Counts> {
        if range.is_empty() {
            return Ok([0; 4]);
        }
        if range.len() == 1 {
            return work(range);
        }
        let width = range.len().div_ceil(WIDTH);
        let mut pending = Vec::with_capacity(WIDTH);
        let mut failed = None;
        for (lane, start) in self.lanes.iter().zip(range.clone().step_by(width)) {
            let part = start..start.saturating_add(width).min(range.end);
            let task = work.clone();
            let (reply, rx) = sync_channel(1);
            if lane
                .send(Job {
                    work: Box::new(move || task(part)),
                    reply,
                })
                .is_err()
            {
                failed = Some(Error("count worker stopped".into()));
                break;
            }
            pending.push(rx);
        }
        // Drain all accepted work even when an earlier chunk failed.
        // The caller writes the total only after the complete range succeeds.
        let mut total = [0; 4];
        for rx in pending {
            match rx
                .recv()
                .unwrap_or_else(|_| Err(Error("count reply lost".into())))
            {
                Ok(c) => add(&mut total, c),
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        failed.map_or(Ok(total), Err)
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.lanes.clear();
        for handle in self.threads.drain(..) {
            let _ = handle.join();
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Group {
    Direct,
    Fixed,
    Automatic,
}

impl Group {
    pub fn policy(self) -> Execution {
        match self {
            Self::Direct => Execution::direct(),
            Self::Fixed => Execution::batched(250),
            Self::Automatic => Execution::auto(),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Method {
    Plain1,
    Plain4,
    PlainPool,
    Flow1,
    Flow4,
    Flow4Repeat,
    FlowPool,
    FlowPoolRepeat,
}
pub const METHODS: [Method; 8] = [
    Method::Plain1,
    Method::Plain4,
    Method::PlainPool,
    Method::Flow1,
    Method::Flow4,
    Method::Flow4Repeat,
    Method::FlowPool,
    Method::FlowPoolRepeat,
];

pub enum Ready {
    Recorded(Trial),
    Plain {
        workers: usize,
        pool: Option<Pool>,
        size: usize,
    },
}

fn calculate(
    family: Family,
    rows: &Arc<Vec<Vec<u8>>>,
    range: Range<usize>,
    workers: usize,
    pool: Option<&Pool>,
) -> Result<Counts> {
    match pool {
        Some(pool) => {
            let rows = Arc::clone(rows);
            pool.run(range, move |part| family.compute(&rows[part], 1))
        }
        None => family.compute(&rows[range], workers),
    }
}

pub fn prepare(case: &Case, group: Group, method: Method) -> Result<Ready> {
    use Method::*;
    if matches!(method, Flow4 | Flow4Repeat) {
        // Keep the existing scoped baseline exactly as exercised by Phase Q.
        return Ok(Ready::Recorded(case.prepare(match group {
            Group::Direct => Mode::Direct4,
            Group::Fixed => Mode::Batch4,
            Group::Automatic => Mode::Auto4,
        })?));
    }
    let workers = if matches!(method, Plain1 | Flow1) {
        1
    } else {
        WIDTH
    };
    let pool = matches!(method, PlainPool | FlowPool | FlowPoolRepeat)
        .then(Pool::new)
        .transpose()?;
    let policy = group.policy();
    let plan = policy.select(&case.info)?;
    if matches!(method, Plain1 | Plain4 | PlainPool) {
        let size = match plan {
            ExecutionPlan::Direct => case.info.items.max(1),
            ExecutionPlan::Batched(n) => n,
            ExecutionPlan::Custom { .. } => unreachable!(),
        };
        return Ok(Ready::Plain {
            workers,
            pool,
            size,
        });
    }
    let family = case.family;
    let rows = Arc::clone(&case.rows);
    let flow =
        Flow::new()
            .execution(policy)
            .workload("analyze", case.info.clone(), move |s, r| {
                let mut total = s.optional(TOTAL)?.unwrap_or_default();
                add(
                    &mut total,
                    calculate(family, &rows, r, workers, pool.as_ref())?,
                );
                s.put(TOTAL, total)
            })?;
    Ok(Ready::Recorded(Trial {
        workers,
        pilot_ns: None,
        plan: Some(plan),
        flow: Some(flow),
    }))
}

impl Ready {
    pub fn measure(&self, case: &Case) -> Result<Sample> {
        match self {
            Self::Recorded(t) => case.measure(t),
            Self::Plain {
                workers,
                pool,
                size,
            } => {
                let n = case.info.items;
                let start = Instant::now();
                let mut total = [0; 4];
                for i in (0..n).step_by(*size) {
                    let range = i..(i + size).min(n);
                    add(
                        &mut total,
                        calculate(
                            case.family,
                            black_box(&case.rows),
                            range,
                            *workers,
                            pool.as_ref(),
                        )?,
                    );
                }
                let actual = black_box(total);
                let ns = start.elapsed().as_nanos();
                assert_eq!(actual, case.expected);
                Ok(Sample {
                    ns,
                    saves: 0,
                    written: 0,
                    actual,
                })
            }
        }
    }
}
