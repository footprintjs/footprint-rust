//! Phase N. Application-level checks of typed computation.
use footprint_rs::*;
use serde_json::json;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering::SeqCst},
    mpsc,
};
use std::time::Duration;

#[test]
fn ordered_slots_move_each_input_once_even_if_the_first_worker_finishes_late() -> Result<()> {
    struct Tile(usize);
    let (tx, rx) = mpsc::channel();
    let rx = Mutex::new(rx);
    let count = AtomicUsize::new(0);
    let chart = Chart::<Vec<Tile>>::new().map_items("scores", |i, Tile(v)| {
        if i == 0 {
            rx.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
        }
        if i == 16 {
            tx.send(()).unwrap();
        }
        count.fetch_add(1, SeqCst);
        assert_eq!(i, v);
        Ok(v * 3)
    });
    let result = chart.run_with(
        (0..1024).map(Tile).collect(),
        Options {
            max_concurrency: 2,
            ..Default::default()
        },
    )?;
    assert_eq!(count.load(SeqCst), 1024);
    assert_eq!(result.output, (0..1024).map(|i| i * 3).collect::<Vec<_>>());
    assert_eq!(result.run.state["scores"], json!(result.output));
    assert_eq!(result.run.record.replay()?, result.run.state);
    assert!(chart.run(vec![])?.output.is_empty());
    Ok(())
}

#[test]
fn ordered_batch_drops_each_value_and_publishes_nothing_on_failure() {
    struct Tile<'a>(&'a AtomicUsize);
    impl Drop for Tile<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, SeqCst);
        }
    }
    let dropped = AtomicUsize::new(0);
    for panic in [false, true] {
        let journal = Journal::default();
        let chart = Chart::<Vec<Tile<'_>>>::new().map_items("batch", |i, _| {
            if i == 2 {
                assert!(!panic, "expected worker panic");
                return Err(Error("expected worker failure".to_string()));
            }
            Ok(i)
        });
        let failure = chart
            .run_with(
                (0..64).map(|_| Tile(&dropped)).collect(),
                Options::default().observe(journal.clone()),
            )
            .err()
            .unwrap();
        assert!(failure.0.contains(if panic {
            "panicked"
        } else {
            "expected worker failure"
        }));
        assert!(journal.of_kind(EventKind::Commit).is_empty());
        assert_eq!(dropped.swap(0, SeqCst), 64);
    }
}

// Controls using only the original API. Keep application errors distinct from
// execution errors and leave native data out of the saved representation.
struct Image(Vec<u8>);
#[derive(serde::Serialize)]
#[serde(transparent)]
struct Detection {
    count: usize,
    #[serde(skip)]
    image: Image,
}
enum ScoreError {
    Empty,
    NeedsReview(usize),
}

fn score(detections: &[Detection]) -> std::result::Result<usize, ScoreError> {
    if detections.is_empty() {
        return Err(ScoreError::Empty);
    }
    if let Some(index) = detections.iter().position(|d| d.count == 0) {
        return Err(ScoreError::NeedsReview(index));
    }
    Ok(detections.iter().map(|d| d.count).sum())
}

fn pipeline<'a>(recovered: &'a AtomicUsize) -> Chart<'a, Vec<Image>, usize> {
    Chart::new()
        .map_items("detect", |_, image: Image| {
            Ok(Detection {
                count: image.0.iter().filter(|&&px| px > 127).count(),
                image,
            })
        })
        .retry("score", Retry::new(1), |detections, context| {
            score(detections).or_else(|reason| {
                context.check()?;
                match reason {
                    ScoreError::Empty => Err(Error("no images".into())),
                    ScoreError::NeedsReview(index) => {
                        recovered.fetch_add(1, SeqCst);
                        // Recount the ambiguous tile from the original bytes.
                        Ok(detections.iter().map(|d| d.count).sum::<usize>()
                            + detections[index].image.0.iter().filter(|&&v| v > 0).count())
                    }
                }
            })
        })
}

#[test]
fn typed_recovery_uses_the_original_pixels_while_only_counts_replay() -> Result<()> {
    let recovered = AtomicUsize::new(0);
    let chart = pipeline(&recovered);
    for encoding in [Encoding::Full, Encoding::Delta] {
        let opts = Options {
            encoding,
            ..Options::default()
        };
        let result = chart.run_with(
            vec![Image(vec![255, 129]), Image(vec![0, 1, 2, 3])],
            opts.clone(),
        )?;
        assert_eq!(result.output, 5);
        assert_eq!(result.run.state["detect"], json!([2, 0]));
        assert_eq!(result.run.state["score"], 5);
        assert_eq!(result.run.record.replay()?, result.run.state);
        assert_eq!(result.run.record.commit_log.len(), 2);
        assert_eq!(recovered.swap(0, SeqCst), 1);
        assert_eq!(chart.run_with(vec![Image(vec![255])], opts)?.output, 1);
        let err = chart.run(vec![]).err().unwrap();
        assert!(err.0.contains("no images"));
        assert_eq!(recovered.load(SeqCst), 0);
    }
    let result = chart.run_with(
        vec![Image(vec![1, 2])],
        Options {
            recording: false,
            ..Default::default()
        },
    )?;
    assert_eq!(result.output, 2);
    assert!(result.run.record.commit_log.is_empty());
    Ok(())
}
#[test]
fn typed_domain_recovery_does_not_swallow_engine_failures() {
    struct RejectCommit;
    impl Sink for RejectCommit {
        fn write(&self, entry: &serde_json::Value) -> Result<()> {
            if entry["kind"] == "commit" {
                return Err(Error::new(FailureKind::Storage, "disk error"));
            }
            Ok(())
        }
    }
    let cancelled = Options::default();
    cancelled.cancel.cancel();
    let expired = Options::default().timeout(Duration::ZERO);
    let storage = Options::default().sink(RejectCommit);
    let recovered = AtomicUsize::new(0);
    let chart = pipeline(&recovered);
    for (opts, kind) in [
        (cancelled, FailureKind::Cancelled),
        (expired, FailureKind::Deadline),
        (storage, FailureKind::Storage),
    ] {
        let err = chart.run_with(vec![Image(vec![2])], opts).err().unwrap();
        assert_eq!(err.kind(), kind);
        assert_eq!(recovered.load(SeqCst), 0);
    }
}

#[test]
fn ordered_slots_check_cancellation_before_starting_another_item() {
    let opts = Options {
        max_concurrency: 1,
        ..Default::default()
    };
    let cancel = opts.cancel.clone();
    let calls = AtomicUsize::new(0);
    let chart = Chart::<Vec<u8>>::new().map_items("batch", |_, v| {
        calls.fetch_add(1, SeqCst);
        cancel.cancel();
        Ok(v)
    });
    let err = chart.run_with(vec![1, 2, 3], opts).err().unwrap();
    assert_eq!(err.kind(), FailureKind::Cancelled);
    assert_eq!(calls.load(SeqCst), 1);
}
