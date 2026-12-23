//! Verify each sample outside the measured interval. Each workload receives
//! the same pre-generated immutable bytes, threshold and reduction.
#[path = "review.rs"]
mod review;
use footprint_rs::{Encoding, Outcome, Result};
use review::{
    Catalog, Counts, Dataset, TILES, WORKERS, chart, flagged, inspect, options, reduce, workflow,
};
use serde_json::{Value, json};
use std::{hint::black_box, thread};

fn plain(data: &[u8], width: usize) -> Counts {
    let mut flags = vec![false; TILES];
    thread::scope(|scope| {
        let batch = TILES.div_ceil(WORKERS);
        for (input, output) in data.chunks(batch * width).zip(flags.chunks_mut(batch)) {
            scope.spawn(move || {
                for (tile, slot) in input.chunks_exact(width).zip(output) {
                    *slot = flagged(tile);
                }
            });
        }
    });
    reduce(&flags)
}

pub fn sample(
    blocks: usize,
    repetitions: usize,
    mut meter: impl FnMut(&mut dyn FnMut() -> Result<()>) -> Result<Value>,
) -> Result<()> {
    let modes = [
        "plain",
        "typed-off",
        "typed-delta",
        "flow-off",
        "saved-off",
        "flow-delta",
        "saved-delta",
        "flow-full",
        "saved-full",
    ];
    for dataset in [Dataset::Mixed, Dataset::Wide] {
        let pixels = dataset.generate();
        let width = dataset.width();
        let expected = Counts {
            processed: TILES,
            review_count: 503,
        };
        let typed = chart(None, None);
        for block in 0..=blocks {
            for order in 0..modes.len() {
                let mode = modes[if block % 2 == 1 {
                    order
                } else {
                    modes.len() - 1 - order
                }];
                let encoding = if mode.ends_with("full") {
                    Encoding::Full
                } else {
                    Encoding::Delta
                };
                let recording = !mode.ends_with("off");
                let saved = mode.starts_with("saved");
                let opts = options(encoding, recording);
                let flow = workflow(dataset, &opts, (!saved).then_some(true), None);
                let mut measurements = Vec::new();
                let mut bytes = 0;
                for _ in 0..if block == 0 { 1 } else { repetitions } {
                    let mut run = None;
                    let mut direct = None;
                    let mut typed_result = None;
                    let mut config = Some(if mode.starts_with("typed") {
                        opts.clone()
                    } else {
                        opts.clone().with_resource(Catalog {
                            dataset,
                            pixels: Some(pixels.clone()),
                        })
                    });
                    let mut task = || {
                        if mode == "plain" {
                            direct = Some(black_box(plain(black_box(&pixels), width)));
                        } else if mode.starts_with("typed") {
                            let tiles = black_box(&pixels).chunks_exact(width).collect();
                            typed_result =
                                Some(black_box(typed.run_with(tiles, config.take().unwrap())?));
                        } else if saved {
                            let Outcome::Paused(point) = flow.start(config.take().unwrap())? else {
                                panic!("review skipped")
                            };
                            let data = point.save()?;
                            bytes = data.len();
                            drop(point);
                            let restored = options(encoding, recording).with_resource(Catalog {
                                dataset,
                                pixels: None,
                            });
                            let fresh = workflow(dataset, &restored, None, None);
                            run = Some(black_box(
                                fresh
                                    .resume_saved(&data, Value::Bool(true), restored)?
                                    .complete()?,
                            ));
                        } else {
                            run = Some(black_box(flow.run_with(config.take().unwrap())?));
                        }
                        Ok(())
                    };
                    if block == 0 {
                        task()?;
                    } else {
                        measurements.push(meter(&mut task)?);
                    }
                    if let Some(result) = typed_result {
                        assert_eq!(result.output, expected);
                        if recording {
                            assert_eq!(result.run.record.replay()?, result.run.state);
                            assert_eq!(result.run.state["counts"], json!(expected));
                        } else {
                            assert!(result.run.record.commit_log.is_empty());
                        }
                    } else if let Some(run) = run {
                        assert_eq!(run.state["summary"], json!(expected));
                        assert_eq!(run.state["decision"], "accepted");
                        if recording {
                            assert_eq!(inspect(&run)?, expected);
                        } else {
                            assert!(run.record.commit_log.is_empty());
                        }
                    } else {
                        assert_eq!(direct, Some(expected));
                    }
                }
                if block > 0 {
                    println!(
                        "{}",
                        json!({"width":width,"mode":mode,"block":block,"position":order,
                        "samples":measurements,"counts":expected,"checkpointBytes":bytes})
                    );
                }
            }
        }
    }
    Ok(())
}
