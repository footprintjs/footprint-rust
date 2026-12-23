//! Combined workflow and typed computation through the public Rust API.
#[path = "../examples/support/review.rs"]
mod review;

use footprint_rs::{Checkpoint, Encoding, Error, FailureKind, Options, Outcome, Record, Result};
use review::{Catalog, Counts, Dataset, Probe, TILES, inspect, options, workflow};
use serde_json::{Value, json};
use std::{
    sync::{Arc, atomic::Ordering::Relaxed},
    time::Duration,
};

fn live(dataset: Dataset, encoding: Encoding, recording: bool) -> Options {
    options(encoding, recording).with_resource(Catalog {
        dataset,
        pixels: Some(dataset.generate()),
    })
}
fn metadata(dataset: Dataset, encoding: Encoding, recording: bool) -> Options {
    options(encoding, recording).with_resource(Catalog {
        dataset,
        pixels: None,
    })
}
fn pause(dataset: Dataset, encoding: Encoding, recording: bool) -> Result<Vec<u8>> {
    let probe = Arc::new(Probe::default());
    let opts = live(dataset, encoding, recording);
    let Outcome::Paused(point) = workflow(dataset, &opts, None, Some(probe.clone())).start(opts)?
    else {
        panic!("review was skipped");
    };
    assert_eq!(probe.batches.load(Relaxed), 1);
    assert_eq!(probe.tiles.load(Relaxed), TILES);
    assert_eq!(probe.finishes.load(Relaxed), 0);
    assert_eq!(point.paused_stage_id, "review");
    assert_eq!(point.pause_data, json!({"id":"approve","count":503}));
    point.save()
}

#[test]
fn saved_review_replays_three_records_without_scoring_again() -> Result<()> {
    for encoding in [Encoding::Full, Encoding::Delta] {
        for answer in [true, false] {
            let saved = pause(Dataset::Mixed, encoding, true)?;
            let probe = Arc::new(Probe::default());
            let opts = metadata(Dataset::Mixed, encoding, true);
            let run = workflow(Dataset::Mixed, &opts, None, Some(probe.clone()))
                .resume_saved(&saved, json!(answer), opts)?
                .complete()?;
            assert_eq!(probe.batches.load(Relaxed), 0);
            assert_eq!(probe.tiles.load(Relaxed), 0);
            assert_eq!(probe.finishes.load(Relaxed), 1);
            let opts = live(Dataset::Mixed, encoding, true);
            let direct = workflow(Dataset::Mixed, &opts, Some(answer), None).run_with(opts)?;
            assert_eq!(run.state, direct.state);
            assert_eq!(
                inspect(&run)?,
                Counts {
                    processed: TILES,
                    review_count: 503
                }
            );
            assert_eq!(
                run.state["decision"],
                if answer { "accepted" } else { "rejected" }
            );
            assert_eq!(run.record.last_writer("summary"), Some("score#1"));
            assert!(!run.state.contains_key("chartRecord"));
            let child = run.subflow("score").unwrap();
            assert_eq!(
                child.record.last_writer("chartRecord"),
                Some("score/compute#2")
            );
            let chart: Record = serde_json::from_value(child.state["chartRecord"].clone()).unwrap();
            assert_eq!(chart.last_writer("counts"), Some("counts#1"));
            assert_eq!(chart.trace()[1].reads, ["tiles"]);
            let before: Value = serde_json::from_slice(&saved).unwrap();
            assert_eq!(
                before["frames"][0]["run"]["children"]["score"],
                json!(child)
            );
        }
    }
    Ok(())
}

#[test]
fn checkpoint_growth_is_independent_of_pixel_bytes_and_drops_buffers() -> Result<()> {
    let pixels = Dataset::Wide.generate();
    let weak = Arc::downgrade(&pixels);
    let opts = options(Encoding::Full, true).with_resource(Catalog {
        dataset: Dataset::Wide,
        pixels: Some(pixels),
    });
    let flow = workflow(Dataset::Wide, &opts, None, None);
    let Outcome::Paused(point) = flow.start(opts)? else {
        panic!("missing review")
    };
    assert!(weak.upgrade().is_none());
    let wide = point.save()?;
    let small = pause(Dataset::Mixed, Encoding::Full, true)?;
    assert!(wide.len().max(small.len()) < 32 * 1024);
    assert!(wide.len().abs_diff(small.len()) < 1024);
    let opts = metadata(Dataset::Wide, Encoding::Full, true);
    let completed = flow.resume_saved(&wide, json!(true), opts)?.complete()?;
    assert_eq!(inspect(&completed)?.review_count, 503);
    Ok(())
}

#[test]
fn missing_changed_or_invalid_inputs_cannot_complete_review() -> Result<()> {
    let saved = pause(Dataset::Mixed, Encoding::Delta, true)?;
    let probe = Arc::new(Probe::default());
    let opts = metadata(Dataset::Mixed, Encoding::Delta, true);
    let flow = workflow(Dataset::Mixed, &opts, None, Some(probe.clone()));
    for (data, answer, expected) in [
        (
            options(Encoding::Delta, true),
            json!(true),
            "missing resource",
        ),
        (
            metadata(Dataset::Clear, Encoding::Delta, true),
            json!(true),
            "dataset version changed",
        ),
        (opts.clone(), json!("yes"), "boolean decision"),
    ] {
        let err = flow.resume_saved(&saved, answer, data).unwrap_err();
        assert!(err.0.contains(expected), "{err}");
    }
    let mut changed = Checkpoint::load(&saved)?;
    changed.pause_data["count"] = json!(0);
    assert!(
        flow.resume_saved(&changed.save()?, json!(true), opts.clone())
            .is_err()
    );
    assert!(
        flow.resume_saved(&saved[..saved.len() - 1], json!(true), opts)
            .is_err()
    );
    assert_eq!(probe.finishes.load(Relaxed), 0);
    assert_eq!(probe.batches.load(Relaxed), 0);
    Ok(())
}

#[test]
fn clear_batch_finishes_without_a_question() -> Result<()> {
    let opts = live(Dataset::Clear, Encoding::Delta, true);
    let run = workflow(Dataset::Clear, &opts, None, None)
        .start(opts)?
        .complete()?;
    assert_eq!(inspect(&run)?.review_count, 0);
    assert_eq!(run.state["decision"], "accepted");
    Ok(())
}

#[test]
fn recording_off_still_restores_an_approval_without_embedded_history() -> Result<()> {
    let saved = pause(Dataset::Mixed, Encoding::Delta, false)?;
    assert!(!String::from_utf8_lossy(&saved).contains("chartRecord"));
    let opts = metadata(Dataset::Mixed, Encoding::Delta, false);
    let run = workflow(Dataset::Mixed, &opts, None, None)
        .resume_saved(&saved, json!(false), opts)?
        .complete()?;
    assert_eq!(run.state["decision"], "rejected");
    assert!(run.record.commit_log.is_empty());
    assert!(run.subflow("score").unwrap().record.commit_log.is_empty());
    Ok(())
}

#[test]
fn failed_or_cancelled_worker_never_publishes_a_summary() {
    for cancel in [false, true] {
        let mut opts = live(Dataset::Mixed, Encoding::Delta, true);
        opts.max_concurrency = 1;
        let token = opts.cancel.clone();
        let probe = Arc::new(Probe {
            before_score: Some(Box::new(move |i| {
                if i == 0 {
                    if cancel {
                        token.cancel();
                    } else {
                        return Err(Error::new(FailureKind::Application, "score failed"));
                    }
                }
                Ok(())
            })),
            ..Probe::default()
        });
        let flow = workflow(Dataset::Mixed, &opts, None, Some(probe.clone()));
        let mut executor = flow.executor(opts);
        let error = executor.run().unwrap_err();
        assert_eq!(
            error.kind(),
            if cancel {
                FailureKind::Cancelled
            } else {
                FailureKind::Application
            }
        );
        if cancel {
            assert_eq!(probe.tiles.load(Relaxed), 1);
        }
        assert!(!executor.failure.unwrap().run.state.contains_key("summary"));
        assert_eq!(probe.finishes.load(Relaxed), 0);
    }
}

#[test]
fn expired_parent_deadline_rejects_worker_output() {
    let mut opts = live(Dataset::Mixed, Encoding::Delta, true);
    opts.timeout = Some(Duration::from_millis(10));
    opts.max_concurrency = 1;
    let probe = Arc::new(Probe {
        before_score: Some(Box::new(|_| {
            std::thread::sleep(Duration::from_millis(15));
            Ok(())
        })),
        ..Probe::default()
    });
    let err = workflow(Dataset::Mixed, &opts, None, Some(probe.clone()))
        .start(opts)
        .unwrap_err();
    assert_eq!(err.kind(), FailureKind::Deadline);
    assert!(probe.tiles.load(Relaxed) <= 1);
    assert_eq!(probe.finishes.load(Relaxed), 0);
}
