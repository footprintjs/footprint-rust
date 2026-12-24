//! One process per meter. Timing uses prebuilt inputs. The allocation
//! executable also runs once with a host that only loads the current slice.
#[path = "planned.rs"]
pub(super) mod planned;
use footprint_rs::{
    Encoding, Flow, Options, Outcome, Result, Run,
    strategy::{Execution, WorkloadInfo},
};
use planned::review::{self, Counts, Dataset, TILES, WORKERS};
use serde_json::{Value, json};
use std::{hint::black_box, thread};

fn plain(pixels: &[u8], width: usize) -> Counts {
    let mut flags = vec![false; TILES];
    thread::scope(|scope| {
        let batch = TILES.div_ceil(WORKERS);
        for (input, output) in pixels.chunks(batch * width).zip(flags.chunks_mut(batch)) {
            scope.spawn(move || {
                for (tile, slot) in input.chunks_exact(width).zip(output) {
                    *slot = review::flagged(tile);
                }
            });
        }
    });
    review::reduce(&flags)
}
pub(super) fn policy(mode: &str, info: &mut WorkloadInfo) -> Execution {
    match mode {
        "auto-batch" => {
            info.max_replay = Some(250);
            Execution::auto()
        }
        "auto-direct" => Execution::auto(),
        "batch" => Execution::batched(250),
        "direct" => Execution::direct(),
        _ => unreachable!(),
    }
}
fn drive(flow: &Flow, opts: Options) -> Result<(Run, usize, usize)> {
    let mut outcome = flow.start(opts.clone())?;
    let mut saves = 0;
    let mut bytes = 0;
    while let Outcome::Paused(cp) = outcome {
        let saved = cp.save()?;
        saves += 1;
        bytes += saved.len();
        let answer = cp.pause_data;
        outcome = flow.resume_saved(&saved, answer, opts.clone())?;
    }
    Ok((outcome.complete()?, saves, bytes))
}
pub fn sample(
    blocks: usize,
    reps: usize,
    windowed: bool,
    mut meter: impl FnMut(&mut dyn FnMut() -> Result<()>) -> Result<Value>,
) -> Result<()> {
    let expected = Counts {
        processed: TILES,
        review_count: 503,
    };
    for dataset in [Dataset::Mixed, Dataset::Wide] {
        let pixels = (!windowed).then(|| dataset.generate());
        let width = dataset.width();
        let mut modes = vec!["plain", "direct", "auto-direct", "batch", "auto-batch"];
        if windowed {
            modes.remove(0);
        }
        for block in 0..=blocks {
            for (position, &mode) in modes.iter().enumerate() {
                let mut info = planned::info(dataset);
                let flow = if mode == "plain" {
                    None
                } else {
                    let execution = policy(mode, &mut info);
                    Some(planned::scoring(
                        execution,
                        dataset,
                        info,
                        pixels.clone(),
                        |_| Ok(()),
                    )?)
                };
                let mut samples = vec![];
                let mut sizes = vec![];
                for _ in 0..if block == 0 { 1 } else { reps } {
                    let mut plain_counts = None;
                    let mut run = None;
                    let mut opts = Some(review::options(Encoding::Delta, true));
                    let mut task = || {
                        if let Some(f) = &flow {
                            run = Some(black_box(drive(f, opts.take().unwrap())?));
                        } else {
                            plain_counts = Some(black_box(plain(
                                black_box(pixels.as_deref().unwrap()),
                                width,
                            )));
                        }
                        Ok(())
                    };
                    if block == 0 {
                        task()?;
                    } else {
                        samples.push(meter(&mut task)?);
                    }
                    if let Some((run, saves, bytes)) = run {
                        assert_eq!(run.value(planned::TOTAL)?, expected);
                        assert_eq!(run.record.replay()?, run.state);
                        assert_eq!(saves, if mode.ends_with("batch") { 3 } else { 0 });
                        assert_eq!(run.record.commit_log.len(), saves + 1);
                        sizes.push(bytes);
                    } else {
                        assert_eq!(plain_counts, Some(expected));
                    }
                }
                if block != 0 {
                    println!(
                        "{}",
                        json!({"mode":mode,"block":block,"position":position,"width":width,
                        "windowed":windowed,"samples":samples,"savedBytes":sizes})
                    );
                }
            }
            modes.reverse();
        }
    }
    Ok(())
}
