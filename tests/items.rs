use footprint_rs::*;
use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

fn paused(outcome: Outcome) -> Checkpoint {
    let Outcome::Paused(p) = outcome else {
        panic!("expected waiting item")
    };
    p
}

fn restore(p: &Checkpoint) -> Result<Checkpoint> {
    Checkpoint::load(&p.save()?)
}

#[test]
fn siblings_wait_by_index_and_only_the_answered_factory_reopens() -> Result<()> {
    for policy in [FailurePolicy::FailFast, FailurePolicy::BestEffort] {
        for encoding in [Encoding::Full, Encoding::Delta] {
            let factories = Arc::new(Mutex::new(vec![]));
            let projections = Arc::new(Mutex::new(vec![]));
            let calls = factories.clone();
            let projected = projections.clone();
            let f = Flow::new()
                .stage("seed", |s| s.set("box", json!({"xs":[10,11,12,13,14]})))
                .parallel_for_each("each", "box.xs", "out", 4, policy, move |v, i| {
                    assert_eq!(*v, 10 + i);
                    calls.lock().unwrap().push(i);
                    Ok(Flow::new().stage("start", |s| s.set("scratch", 99)).stage(
                        "ask",
                        move |s| {
                            assert_eq!(s.args()["item"], 10 + i);
                            assert_eq!(s.integer("scratch")?, 99);
                            let result = if i == 0 || i == 2 {
                                let a = s.interrupt(json!({"id":"a"}))?;
                                let b = s.interrupt(json!({"id":"b"}))?;
                                json!([a, b])
                            } else {
                                json!(i)
                            };
                            s.set("result", result)
                        },
                    ))
                })
                .item_output("each", move |i, s| {
                    projected.lock().unwrap().push(i);
                    Ok(s["result"].clone())
                })
                .stage("join", |s| s.set("joined", true));
            let opts = Options {
                encoding,
                max_concurrency: 2,
                ..Options::default()
            };
            let sink = MemorySink::default();
            let mut out = f.start(opts.clone().sink(sink.clone()))?;
            let stored = StoredRecord::from_entries(&sink.entries());
            assert!(stored.complete(), "{stored:?}");
            assert_eq!(stored.logs.len(), 5);
            assert_eq!(
                stored
                    .logs
                    .values()
                    .filter(|l| l.outcome.as_deref() == Some("paused"))
                    .count(),
                3
            );
            for (i, id, answer) in [
                (0, "a", json!(null)),
                (0, "b", json!("first")),
                (2, "a", json!(33)),
                (2, "b", json!("second")),
            ] {
                let p = paused(out);
                assert_eq!(p.version, 3);
                assert_eq!(p.paused_stage_id, format!("each~{i}/ask"));
                assert_eq!(p.subflow_path(), vec![format!("each~{i}")]);
                assert_eq!(p.pause_data["id"], id);
                assert!(!p.state().unwrap().contains_key("out"));
                assert!(projections.lock().unwrap().is_empty());
                let sink = MemorySink::default();
                out = f.resume(restore(&p)?, answer, opts.clone().sink(sink.clone()))?;
                let stored = StoredRecord::from_entries(&sink.entries());
                assert!(stored.complete(), "{stored:?}");
                assert_eq!(stored.logs.len(), 2);
                assert_eq!(
                    stored
                        .logs
                        .keys()
                        .find(|k| !k.drill_path.is_empty())
                        .unwrap()
                        .drill_path
                        .len(),
                    1
                );
            }
            let run = out.complete()?;
            assert_eq!(
                run.state["out"],
                json!([[null, "first"], 1, [33, "second"], 3])
            );
            assert_eq!(run.state["joined"], true);
            assert_eq!(*factories.lock().unwrap(), [0, 1, 2, 3, 0, 0, 2, 2]);
            assert_eq!(*projections.lock().unwrap(), [0, 1, 2, 3]);
            assert_eq!(run.record.replay()?, run.state);
            assert_eq!(run.children.len(), 4);
            for r in run.children.values() {
                assert_eq!(r.record.replay()?, r.state);
                assert!(r.placement.is_some());
                assert_eq!(
                    r.record
                        .commit_log
                        .iter()
                        .filter(|b| b.runtime_stage_id.contains("/start#"))
                        .count(),
                    1
                );
            }
            let join = run
                .record
                .commit_log
                .iter()
                .find(|b| b.runtime_stage_id.starts_with("each#"))
                .unwrap();
            assert_eq!(join.began_at, Some(1));
            assert_eq!(join.trace[0].read_keys[0], "box");
        }
    }
    Ok(())
}

fn fail_after_answer(policy: FailurePolicy, counted: Arc<AtomicUsize>) -> Flow {
    Flow::new()
        .stage("seed", |s| s.set("xs", json!([1, 2, 3, 4])))
        .parallel_for_each("each", "xs", "out", 4, policy, move |_, i| {
            Ok(Flow::new()
                .stage("before", move |s| {
                    if i == 3 && policy == FailurePolicy::BestEffort {
                        return Err(Error("early".into()));
                    }
                    s.set("ready", true)
                })
                .pausable(
                    "ask",
                    move |_| Ok((i < 2).then(|| json!(i))),
                    move |s, v| {
                        if i == 0 {
                            return Err(Error("late".into()));
                        }
                        s.set("answer", v.clone())
                    },
                ))
        })
        .item_output("each", move |_, s| {
            counted.fetch_add(1, SeqCst);
            Ok(s.get("answer").cloned().unwrap_or(json!("direct")))
        })
        .stage("join", |s| s.set("joined", true))
}

#[test]
fn best_effort_keeps_null_slots_for_failures_before_and_after_resume() -> Result<()> {
    let count = Arc::new(AtomicUsize::new(0));
    let f = fail_after_answer(FailurePolicy::BestEffort, count.clone());
    let mut e = f.executor(Options::default());
    let first = paused(e.run()?);
    assert_eq!(first.pause_data, 0);
    let second = paused(e.resume(restore(&first)?, json!("bad"))?);
    assert_eq!(second.pause_data, 1);
    assert_eq!(count.load(SeqCst), 0);
    assert!(e.resume(first, json!(9)).is_err());
    let r = e.resume(restore(&second)?, json!(42))?.complete()?;
    assert_eq!(r.state["out"], json!([null, 42, "direct", null]));
    assert_eq!(count.load(SeqCst), 2);
    assert_eq!(r.state["joined"], true);
    assert_eq!(r.record.replay()?, r.state);
    Ok(())
}

#[test]
fn failed_resume_stops_remaining_waits_and_suppresses_join() -> Result<()> {
    let count = Arc::new(AtomicUsize::new(0));
    let f = fail_after_answer(FailurePolicy::FailFast, count.clone());
    let p = paused(f.start(Options::default())?);
    let sink = MemorySink::default();
    let mut e = f.executor(Options::default().sink(sink.clone()));
    let err = e.resume(restore(&p)?, json!(1)).unwrap_err();
    assert!(err.0.contains("late"), "{err}");
    assert!(e.checkpoint().is_none());
    assert_eq!(count.load(SeqCst), 0);
    let r = e.snapshot().unwrap();
    assert!(!r.state.contains_key("joined"));
    assert!(!r.state.contains_key("out"));
    assert_eq!(r.children["each~2"].state["ready"], true);
    assert_eq!(r.children["each~0"].state["ready"], true);
    assert_eq!(r.state, r.record.replay()?);
    let stored = StoredRecord::from_entries(&sink.entries());
    assert!(stored.complete(), "{stored:?}");
    assert!(
        stored
            .logs
            .values()
            .all(|l| l.outcome.as_deref() == Some("failed"))
    );
    Ok(())
}

#[test]
fn retries_reuse_the_answer_without_leaking_failed_attempts() -> Result<()> {
    let tried = Arc::new(AtomicUsize::new(0));
    let count = tried.clone();
    let f = Flow::new()
        .stage("seed", |s| s.set("xs", json!([10])))
        .parallel_for_each(
            "each",
            "xs",
            "out",
            1,
            FailurePolicy::FailFast,
            move |_, _| {
                let tries = count.clone();
                Ok(Flow::new().then(
                    Stage::new("ask", move |s| {
                        let x = s.interrupt("q")?;
                        if tries.fetch_add(1, SeqCst) == 0 {
                            s.set("discard", true)?;
                            return Err(Error("transient".into()));
                        }
                        s.set("x", x)
                    })
                    .retry(Retry::new(2)),
                ))
            },
        );
    let cp = paused(f.start(Options::default())?);
    assert_eq!(tried.load(SeqCst), 0);
    let r = f
        .resume(restore(&cp)?, json!("yes"), Options::default())?
        .complete()?;
    assert_eq!(tried.load(SeqCst), 2);
    assert_eq!(r.state["out"], json!([{"index":0,"item":10,"x":"yes"}]));
    assert_eq!(
        r.children["each~0"].state,
        r.children["each~0"].record.replay()?
    );
    Ok(())
}

#[test]
fn cancellation_during_resume_prevents_projection_under_both_policies() -> Result<()> {
    for policy in [FailurePolicy::BestEffort, FailurePolicy::FailFast] {
        let cancel = Cancellation::default();
        let signal = cancel.clone();
        let f = Flow::new()
            .stage("seed", |s| s.set("xs", json!([1, 2])))
            .parallel_for_each("each", "xs", "out", 2, policy, move |_, _| {
                let c = signal.clone();
                Ok(Flow::new().pausable(
                    "ask",
                    |_| Ok(Some(json!("?"))),
                    move |s, _| {
                        c.cancel();
                        s.set("late", true)
                    },
                ))
            })
            .item_output("each", |_, _| panic!("projected after cancellation"));
        let cp = paused(f.start(Options::default())?);
        let sink = MemorySink::default();
        let mut e = f.executor(
            Options {
                cancel,
                ..Options::default()
            }
            .sink(sink.clone()),
        );
        let err = e.resume(restore(&cp)?, json!(true)).unwrap_err();
        assert_eq!(err.kind(), FailureKind::Cancelled);
        assert!(e.checkpoint().is_none());
        assert!(!e.snapshot().unwrap().state.contains_key("out"));
        let stored = StoredRecord::from_entries(&sink.entries());
        assert!(stored.complete(), "{stored:?}");
    }
    Ok(())
}

#[test]
fn nested_item_paths_survive_mounts_and_multiple_waiters() -> Result<()> {
    let inner = Flow::new()
        .stage("seed", |s| s.set("jobs", json!([5, 8])))
        .parallel_for_each(
            "rows",
            "jobs",
            "answers",
            2,
            FailurePolicy::FailFast,
            |_, _| {
                Ok(Flow::new()
                    .stage("seed", |s| s.set("columns", json!([1, 2])))
                    .parallel_for_each(
                        "cells",
                        "columns",
                        "answers",
                        2,
                        FailurePolicy::BestEffort,
                        |_, _| {
                            Ok(Flow::new().stage("ask", |s| {
                                let v = s.interrupt("same question")?;
                                s.set("answer", v)
                            }))
                        },
                    )
                    .item_output("cells", |_, s| Ok(s["answer"].clone())))
            },
        )
        .item_output("rows", |_, s| Ok(s["answers"].clone()));
    let f = Flow::new().subflow("table", inner, &[], &[("result", "answers")]);
    let mut outcome = f.start(Options::default())?;
    for i in 0..4 {
        let cp = paused(outcome);
        assert_eq!(
            cp.paused_stage_id,
            format!("table/rows~{}/cells~{}/ask", i / 2, i % 2)
        );
        outcome = f.resume(restore(&cp)?, json!(i), Options::default())?;
    }
    let r = outcome.complete()?;
    assert_eq!(r.state["result"], json!([[0, 1], [2, 3]]));
    for row in r.children["table"].children.values() {
        for cell in row.children.values() {
            assert!(
                cell.placement
                    .as_deref()
                    .unwrap()
                    .starts_with("table/rows~")
            );
        }
    }
    assert_eq!(r.state, r.record.replay()?);
    assert_eq!(
        r.children["table"].children["rows~0"].children["cells~1"].state["answer"],
        1
    );
    Ok(())
}

#[test]
fn repeated_batches_preserve_earlier_placements_and_unrecorded_execution() -> Result<()> {
    for recording in [true, false] {
        let f = Flow::new()
            .stage("seed", |s| s.set("xs", json!([5, 9])))
            .parallel_for_each("each", "xs", "out", 2, FailurePolicy::FailFast, |_, i| {
                Ok(Flow::new().pausable(
                    "ask",
                    move |_| Ok((i == 1).then(|| json!(i))),
                    |s, v| s.set("value", v.clone()),
                ))
            })
            .item_output("each", |i, s| {
                Ok(s[if i == 0 { "item" } else { "value" }].clone())
            })
            .repeat_until("again", "each", |s| Ok(s.read("out")?[1] == 20));
        let opts = Options {
            recording,
            ..Options::default()
        };
        let first = paused(f.start(opts.clone())?);
        let second = paused(f.resume(restore(&first)?, json!(10), opts.clone())?);
        assert_ne!(first.occurrence(), second.occurrence());
        let r = f.resume(restore(&second)?, json!(20), opts)?.complete()?;
        assert_eq!(r.state["out"], json!([5, 20]));
        assert_eq!(r.children.len(), 4);
        assert_eq!(r.children["each~1"].state["value"], 20);
        assert!(
            r.children
                .iter()
                .any(|(id, c)| id.starts_with("each~1#") && c.state["value"] == 10)
        );
        if recording {
            assert_eq!(r.record.replay()?, r.state);
        } else {
            assert!(r.record.commit_log.is_empty());
        }
    }
    Ok(())
}

#[test]
fn revision_shape_policy_and_limits_survive_restore() -> Result<()> {
    let make = |policy, changed| {
        Flow::new()
            .stage("load", |s| s.set("xs", json!([1])))
            .parallel_for_each("each", "xs", "out", 1, policy, move |_, _| {
                Ok(
                    Flow::new().stage(if changed { "different" } else { "ask" }, |s| {
                        let v = s.interrupt("q")?;
                        s.set("value", v)
                    }),
                )
            })
    };
    let f = make(FailurePolicy::FailFast, false);
    let p = paused(f.start(Options::default())?);
    for flow in [
        make(FailurePolicy::FailFast, true),
        make(FailurePolicy::BestEffort, false),
    ] {
        assert!(
            flow.resume(restore(&p)?, json!(1), Options::default())
                .unwrap_err()
                .0
                .contains("changed")
        );
    }
    assert!(
        f.resume(
            restore(&p)?,
            json!(1),
            Options {
                revision: "changed".into(),
                ..Options::default()
            }
        )
        .is_err()
    );
    let mut broken = json!(p);
    broken["frames"][0]["items"]["len"] = json!(4);
    assert!(Checkpoint::load(broken.to_string().as_bytes()).is_err());
    for opts in [
        Options {
            max_iterations: 1,
            ..Options::default()
        },
        Options {
            max_stages: p.execution_count,
            ..Options::default()
        },
    ] {
        let saved = paused(f.start(opts.clone())?);
        let err = f.resume(restore(&saved)?, json!(1), opts).unwrap_err();
        assert!(err.0.contains("limit"), "{err}");
    }
    Ok(())
}

#[test]
fn first_failure_beats_a_waiting_item_and_no_join_runs() -> Result<()> {
    let f = Flow::new()
        .stage("seed", |s| s.set("xs", json!([1, 2, 3])))
        .parallel_for_each("each", "xs", "out", 3, FailurePolicy::FailFast, |_, i| {
            Ok(Flow::new().stage("ask", move |s| match i {
                0 => s.interrupt("pending").map(|_| ()),
                1 => Err(Error("failed sibling".into())),
                _ => panic!("should stop before the queued item"),
            }))
        })
        .stage("join", |_| panic!("no join after failure"));
    let sink = MemorySink::default();
    let mut e = f.executor(
        Options {
            max_concurrency: 1,
            ..Options::default()
        }
        .sink(sink.clone()),
    );
    assert!(e.run().unwrap_err().0.contains("failed sibling"));
    assert!(e.checkpoint().is_none());
    let r = e.snapshot().unwrap();
    assert!(!r.state.contains_key("out"));
    assert!(r.children.contains_key("each~0"));
    assert!(!r.children.contains_key("each~2"));
    assert!(StoredRecord::from_entries(&sink.entries()).complete());
    Ok(())
}
