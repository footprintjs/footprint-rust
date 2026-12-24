//! Private benchmark code. All plans read the same rows and use the same reducer.
use footprint_rs::{
    Error, FailureKind, Flow, Key, Options, Outcome, Result,
    strategy::{Execution, ExecutionPlan, WorkloadInfo},
};
use serde::{Deserialize, Serialize};
use std::{hint::black_box, sync::Arc, thread, time::Instant};

pub type Counts = [u64; 4];
pub(super) const TOTAL: Key<Counts> = Key::new("counts");

#[derive(Clone, Copy, Deserialize, Serialize, Debug)]
#[serde(rename_all = "lowercase")]
pub enum Family {
    Image,
    Json,
    Words,
    Docs,
}

pub(super) fn add(total: &mut Counts, delta: Counts) {
    for (sum, count) in total.iter_mut().zip(delta) {
        *sum += count;
    }
}

impl Family {
    fn row(self, row: &[u8]) -> Result<Counts> {
        Ok(match self {
            Self::Image => {
                let mut sum = 0;
                let mut edges = 0;
                for pair in row.windows(2) {
                    let d = pair[0].abs_diff(pair[1]);
                    sum += u64::from(d);
                    edges += u64::from(d >= 24);
                }
                [1, row.len().saturating_sub(1) as u64, sum, edges]
            }
            Self::Json => {
                let obj: serde_json::Value = serde_json::from_slice(row)
                    .map_err(|err| Error::new(FailureKind::Invalid, err.to_string()))?;
                [
                    1,
                    obj["members"].as_object().map_or(0, |m| m.len()) as u64,
                    obj["required"].as_array().map_or(0, Vec::len) as u64,
                    obj["documentation"].as_str().map_or(0, str::len) as u64,
                ]
            }
            Self::Words => {
                let mut stats = [0; 4];
                for word in row.split(|b| *b == b'\n').filter(|w| !w.is_empty()) {
                    let vowels = word
                        .iter()
                        .filter(|b| {
                            matches!(b.to_ascii_lowercase(), b'a' | b'e' | b'i' | b'o' | b'u')
                        })
                        .count();
                    add(
                        &mut stats,
                        [
                            1,
                            u64::from(word.len() >= 12),
                            u64::from(word[0].is_ascii_uppercase()),
                            vowels as u64,
                        ],
                    );
                }
                stats
            }
            Self::Docs => {
                let count = |c| row.iter().filter(|b| **b == c).count() as u64;
                [1, count(b'\n'), count(b'{'), count(b'"')]
            }
        })
    }

    fn serial(self, rows: &[Vec<u8>]) -> Result<Counts> {
        let mut total = [0; 4];
        for row in rows {
            add(&mut total, self.row(row)?);
        }
        Ok(total)
    }

    pub fn compute(self, rows: &[Vec<u8>], workers: usize) -> Result<Counts> {
        if workers == 1 || rows.len() <= 1 {
            return self.serial(rows);
        }
        thread::scope(|scope| {
            let tasks: Vec<_> = rows
                .chunks(rows.len().div_ceil(workers))
                .map(|chunk| scope.spawn(move || self.serial(chunk)))
                .collect();
            let mut total = [0; 4];
            for task in tasks {
                add(&mut total, task.join().expect("worker panicked")?);
            }
            Ok(total)
        })
    }
}

#[derive(Clone, Copy, Serialize, Debug)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Plain1,
    Plain4,
    Direct1,
    Direct4,
    Batch1,
    Batch4,
    Auto4,
    Candidate,
}

pub const MODES: [Mode; 8] = [
    Mode::Plain1,
    Mode::Plain4,
    Mode::Direct1,
    Mode::Direct4,
    Mode::Batch1,
    Mode::Batch4,
    Mode::Auto4,
    Mode::Candidate,
];

// Only safe for pure, repeatable work. The pilot result is discarded.
pub fn choose_workers(items: usize, pilot_ns: u128) -> usize {
    if pilot_ns * items as u128 >= 500_000 * items.min(32) as u128 {
        4
    } else {
        1
    }
}

// A new run can use previous serial timings. Never recalculate on resume.
pub fn replay_limit(items: usize, last_ns: u128) -> usize {
    (1_000_000 * items as u128 / last_ns.max(1)).clamp(1, 250) as usize
}

pub struct Case {
    pub family: Family,
    pub rows: Arc<Vec<Vec<u8>>>,
    pub info: WorkloadInfo,
    pub expected: Counts,
}

pub struct Trial {
    pub workers: usize,
    pub pilot_ns: Option<u128>,
    pub plan: Option<ExecutionPlan>,
    pub flow: Option<Flow>,
}

impl Case {
    pub fn prepare(&self, mode: Mode) -> Result<Trial> {
        use Mode::*;
        let n = self.info.items;
        let mut pilot_ns = None;
        let workers = match mode {
            Plain1 | Direct1 | Batch1 => 1,
            Candidate => {
                let start = Instant::now();
                black_box(self.family.serial(black_box(&self.rows[..n.min(32)]))?);
                let elapsed = start.elapsed().as_nanos();
                pilot_ns = Some(elapsed);
                choose_workers(n, elapsed)
            }
            _ => 4,
        };
        let policy = match mode {
            Plain1 | Plain4 => {
                return Ok(Trial {
                    workers,
                    pilot_ns,
                    plan: None,
                    flow: None,
                });
            }
            Direct1 | Direct4 => Execution::direct(),
            Batch1 | Batch4 => Execution::batched(250),
            Auto4 => Execution::auto(),
            Candidate => Execution::auto().batch_threshold(usize::MAX),
        };
        let plan = policy.select(&self.info)?;
        let rows = Arc::clone(&self.rows);
        let family = self.family;
        let flow = Flow::new().execution(policy).workload(
            "analyze",
            self.info.clone(),
            move |s, range| {
                let mut total = s.optional(TOTAL)?.unwrap_or_default();
                add(&mut total, family.compute(&rows[range], workers)?);
                s.put(TOTAL, total)
            },
        )?;
        Ok(Trial {
            workers,
            pilot_ns,
            plan: Some(plan),
            flow: Some(flow),
        })
    }

    pub fn measure(&self, trial: &Trial) -> Result<Sample> {
        let mut saves = 0;
        let mut written = 0;
        let ns;
        let actual = if let Some(flow) = &trial.flow {
            let start = Instant::now();
            let mut outcome = flow.start(Options::default())?;
            while let Outcome::Paused(cp) = outcome {
                let bytes = cp.save()?;
                written += bytes.len();
                saves += 1;
                outcome = flow.resume_saved(&bytes, cp.pause_data, Options::default())?;
            }
            let run = black_box(outcome.complete()?);
            ns = start.elapsed().as_nanos();
            assert_eq!(run.record.replay()?, run.state);
            run.value(TOTAL)?
        } else {
            let start = Instant::now();
            let result = black_box(
                self.family
                    .compute(black_box(&self.rows[..self.info.items]), trial.workers)?,
            );
            ns = start.elapsed().as_nanos();
            result
        };
        assert_eq!(
            actual, self.expected,
            "{:?} {} items",
            self.family, self.info.items
        );
        Ok(Sample {
            ns,
            saves,
            written,
            actual,
        })
    }
}

#[derive(Serialize)]
pub struct Sample {
    pub ns: u128,
    pub saves: usize,
    pub written: usize,
    pub actual: Counts,
}
