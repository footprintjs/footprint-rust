//! External users of the Phase N public methods. No application object needs Clone or Serialize.
use footprint_rs::*;
use serde_json::json;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering::SeqCst},
    mpsc,
};
use std::time::Duration;

struct Image(Vec<u8>);
struct Detection {
    image: Image,
    score: usize,
}
enum Problem {
    Review(usize),
    Missing,
}

#[test]
fn projected_batch_and_typed_recovery_keep_the_original_buffers() -> Result<()> {
    let cutoff = 128;
    let summaries = AtomicUsize::new(0);
    let recoveries = AtomicUsize::new(0);
    let chart = Chart::<Vec<Image>>::new()
        .map_items_projected(
            "detect",
            |_, image| {
                let score = image.0.iter().filter(|&&p| p >= cutoff).count();
                Ok(Detection { image, score })
            },
            |out| {
                summaries.fetch_add(1, SeqCst);
                out.iter().map(|d| d.score).collect::<Vec<_>>()
            },
        )
        .then_recover(
            "score",
            |items| {
                if items.is_empty() {
                    return Err(Problem::Missing);
                }
                if let Some(i) = items.iter().position(|d| d.score == 0) {
                    return Err(Problem::Review(i));
                }
                Ok(items.iter().map(|d| d.score).sum::<usize>())
            },
            |items, reason| {
                recoveries.fetch_add(1, SeqCst);
                match reason {
                    Problem::Review(i) => Ok(items[i].image.0.iter().filter(|&&p| p > 0).count()),
                    Problem::Missing => Err(Error("no images".into())),
                }
            },
        );
    for encoding in [Encoding::Full, Encoding::Delta] {
        for recording in [true, false] {
            let opts = Options {
                encoding,
                recording,
                ..Default::default()
            };
            let result = chart.run_with(vec![Image(vec![255]), Image(vec![1, 2, 0])], opts)?;
            assert_eq!(result.output, 2);
            assert_eq!(recoveries.swap(0, SeqCst), 1);
            assert_eq!(summaries.swap(0, SeqCst), usize::from(recording));
            assert_eq!(result.run.record.replay()?, result.run.state);
            if recording {
                assert_eq!(result.run.state["detect"], json!([1, 0]));
                assert_eq!(result.run.state["score"], 2);
                let log = &result.run.record.commit_log;
                assert_eq!(log.len(), 2);
                assert_eq!(log[1].trace[0].read_keys, ["detect"]);
            } else {
                assert!(result.run.record.commit_log.is_empty());
            }
        }
    }
    assert_eq!(chart.run(vec![Image(vec![255])])?.output, 1);
    assert_eq!(recoveries.load(SeqCst), 0);
    assert_eq!(chart.run(vec![]).err().unwrap().0, "no images");
    assert_eq!(recoveries.load(SeqCst), 1);
    Ok(())
}

#[test]
fn typed_recovery_preserves_owned_errors_and_borrowed_configuration() -> Result<()> {
    struct Domain(String);
    let key = String::from("threshold");
    let chart = Chart::<Image>::new().then_recover(
        "measure",
        |image| {
            assert_eq!(image.0.len(), 3);
            Err(Domain(key.clone()))
        },
        |image, Domain(reason)| {
            assert_eq!(reason, key);
            Ok(image.0[2])
        },
    );
    assert_eq!(chart.run(Image(vec![1, 2, 3]))?.output, 3);
    Ok(())
}

#[test]
fn projection_runs_once_on_the_caller_in_input_order_even_for_empty_batches() -> Result<()> {
    let (tx, rx) = mpsc::channel();
    let rx = Mutex::new(rx);
    let data = [[7], [0], [5]];
    let caller = std::thread::current().id();
    let calls = AtomicUsize::new(0);
    let chart = Chart::<Vec<&[u8]>>::new().map_items_projected(
        "read",
        |i, tile| {
            assert_ne!(caller, std::thread::current().id());
            if i == 0 {
                rx.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
            if i == 2 {
                tx.send(()).unwrap();
            }
            Ok(tile)
        },
        |tiles| {
            assert_eq!(caller, std::thread::current().id());
            calls.fetch_add(1, SeqCst);
            tiles.iter().map(|t| t[0]).collect::<Vec<_>>()
        },
    );
    let result = chart.run_with(
        data.iter().map(|x| &x[..]).collect(),
        Options {
            max_concurrency: 2,
            ..Default::default()
        },
    )?;
    assert_eq!(result.run.state["read"], json!([7, 0, 5]));
    for (old, returned) in data.iter().zip(result.output) {
        assert_eq!(old.as_ptr(), returned.as_ptr());
    }
    let empty = chart.run(Vec::new())?;
    assert_eq!(empty.run.state["read"], json!([]));
    assert_eq!(calls.load(SeqCst), 2);
    Ok(())
}

#[test]
fn failed_items_skip_projection_and_later_recovery() {
    let calls = AtomicUsize::new(0);
    let journal = Journal::default();
    let chart = Chart::<Vec<u8>>::new()
        .map_items_projected(
            "detect",
            |i, v| {
                if i == 1 {
                    Err(Error("tile".into()))
                } else {
                    Ok(v)
                }
            },
            |_| {
                calls.fetch_add(1, SeqCst);
                0
            },
        )
        .then_recover(
            "next",
            |_| Err(()),
            |_, ()| {
                calls.fetch_add(1, SeqCst);
                Ok(0)
            },
        );
    let err = chart
        .run_with(vec![1, 2, 3], Options::default().observe(journal.clone()))
        .err()
        .unwrap();
    assert_eq!(err.0, "tile");
    assert_eq!(calls.load(SeqCst), 0);
    assert!(journal.of_kind(EventKind::Commit).is_empty());
}

#[test]
fn failed_summary_encoding_publishes_nothing() {
    struct CannotEncode;
    impl serde::Serialize for CannotEncode {
        fn serialize<S: serde::Serializer>(&self, _: S) -> std::result::Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("bad summary"))
        }
    }
    let journal = Journal::default();
    let chart =
        Chart::<Vec<i32>>::new().map_items_projected("read", |_, v| Ok(v), |_| CannotEncode);
    let err = chart
        .run_with(vec![1], Options::default().observe(journal.clone()))
        .err()
        .unwrap();
    assert!(err.0.contains("bad summary"));
    assert!(journal.of_kind(EventKind::Commit).is_empty());
    let off = chart
        .run_with(
            vec![1],
            Options {
                recording: false,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(off.output, vec![1]);
}

#[test]
fn cancellation_before_or_during_projection_never_saves_a_summary() {
    for before in [false, true] {
        let calls = AtomicUsize::new(0);
        let journal = Journal::default();
        let opts = Options::default().observe(journal.clone());
        let stop = opts.cancel.clone();
        let chart = Chart::<Vec<usize>>::new().map_items_projected(
            "read",
            |_, v| {
                if before {
                    stop.cancel();
                }
                Ok(v)
            },
            |_| {
                calls.fetch_add(1, SeqCst);
                stop.cancel();
                1
            },
        );
        let err = chart.run_with(vec![0], opts).err().unwrap();
        assert_eq!(err.kind(), FailureKind::Cancelled);
        assert_eq!(calls.load(SeqCst), usize::from(!before));
        assert!(journal.of_kind(EventKind::Commit).is_empty());
    }
}

#[test]
fn recovery_obeys_cancellation_before_and_during_the_fallback() {
    for before in [true, false] {
        let journal = Journal::default();
        let opts = Options::default().observe(journal.clone());
        let stop = opts.cancel.clone();
        let calls = AtomicUsize::new(0);
        let chart = Chart::<usize>::new().then_recover(
            "measure",
            |_| {
                if before {
                    stop.cancel();
                }
                Err(())
            },
            |_, ()| {
                calls.fetch_add(1, SeqCst);
                stop.cancel();
                Ok(10)
            },
        );
        let err = chart.run_with(0, opts).err().unwrap();
        assert_eq!(err.kind(), FailureKind::Cancelled);
        assert_eq!(calls.load(SeqCst), usize::from(!before));
        assert!(journal.of_kind(EventKind::Commit).is_empty());
    }
}

#[test]
fn direct_run_errors_share_the_named_stage_recovery_policy() -> Result<()> {
    for kind in [
        FailureKind::Storage,
        FailureKind::Deadline,
        FailureKind::Policy,
        FailureKind::Cancelled,
        FailureKind::Invalid,
        FailureKind::Limit,
        FailureKind::UnknownEffect,
        FailureKind::BranchStopped,
        FailureKind::Observer,
        FailureKind::Declared,
        FailureKind::Throttled,
        FailureKind::Application,
    ] {
        let called = AtomicUsize::new(0);
        let chart = Chart::<usize>::new().then_recover(
            "read",
            |_| Err(Error::new(kind, "stop")),
            |input, err| {
                assert_eq!(kind, err.kind());
                called.fetch_add(1, SeqCst);
                Ok(*input)
            },
        );
        let result = chart.run(7);
        if matches!(
            kind,
            FailureKind::Declared | FailureKind::Throttled | FailureKind::Application
        ) {
            assert_eq!(result?.output, 7);
            assert_eq!(called.load(SeqCst), 1);
        } else {
            assert_eq!(result.err().unwrap().kind(), kind);
            assert_eq!(called.load(SeqCst), 0);
        }
    }
    Ok(())
}

#[test]
fn deadline_and_real_sink_failure_cannot_invoke_the_fallback() {
    struct Reject;
    impl Sink for Reject {
        fn write(&self, entry: &serde_json::Value) -> Result<()> {
            if entry["kind"] == "commit" {
                Err(Error::new(FailureKind::Storage, "no room"))
            } else {
                Ok(())
            }
        }
    }
    let calls = AtomicUsize::new(0);
    let chart = Chart::<usize>::new().then_recover(
        "read",
        |v| Ok::<_, ()>(*v),
        |_, ()| {
            calls.fetch_add(1, SeqCst);
            Ok(0)
        },
    );
    for (opts, kind) in [
        (
            Options::default().timeout(Duration::ZERO),
            FailureKind::Deadline,
        ),
        (Options::default().sink(Reject), FailureKind::Storage),
    ] {
        let err = chart.run_with(1, opts).err().unwrap();
        assert_eq!(err.kind(), kind);
    }
    assert_eq!(calls.load(SeqCst), 0);
}
