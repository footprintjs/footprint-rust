//! Exercise the public crate as an application would. See scripts/v16.mjs.
use footprint_rs::*;
use serde_json::json;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
        mpsc,
    },
    time::Duration,
};

fn modes() -> [Options; 2] {
    [Encoding::Full, Encoding::Delta].map(|encoding| Options {
        encoding,
        ..Default::default()
    })
}
fn reject(_: &mut Scope<'_>) -> Result<()> {
    Err(Error("oops".into()))
}
fn seed() -> Flow {
    Flow::new().stage("start", |s| s.set("items", json!([2, 4, 6, 8])))
}

#[test]
fn retry_keeps_only_final_writes_and_error_in_one_commit() -> Result<()> {
    for options in modes() {
        let journal = Journal::default();
        let flow = Flow::new()
            .then(
                Stage::new("reject", |s| {
                    if s.attempt().number == 1 {
                        s.set("before", true)?;
                    }
                    s.set("partial", s.attempt().number)?;
                    reject(s)
                })
                .retry(Retry::new(2)),
            )
            .catch_error("problem")
            .stage("continue", |s| {
                let reason = s.read("problem.message")?.clone();
                s.set("reason", reason)
            });
        let run = flow.run_with(options.observe(journal.clone()))?;
        assert_eq!(
            run.state["problem"],
            json!({"message":"oops","name":"Error","category":"unknown","stageId":"reject","caughtBy":"reject"})
        );
        assert_eq!(run.state["reason"], "oops");
        assert_eq!(run.state["partial"], 2);
        assert!(!run.state.contains_key("before"));
        assert_eq!(run.record.commit_log.len(), 2);
        assert_eq!(run.record.commit_log[0].trace.len(), 2);
        assert_eq!(run.state, run.record.replay()?);
        let events = journal.events();
        let i = events
            .iter()
            .position(|e| e.kind == EventKind::Error && e.data["caughtInto"] == "problem")
            .unwrap();
        assert!(events[..i].iter().any(|e| e.kind == EventKind::Commit));
        assert_eq!(flow.run_unrecorded()?, run.state);
    }
    Ok(())
}

#[test]
fn own_error_clears_on_success_and_other_steps_keep_it() -> Result<()> {
    for opts in modes() {
        let flow = Flow::new()
            .stage("again", |s| {
                if s.peek("problem").is_none() {
                    reject(s)
                } else {
                    Ok(())
                }
            })
            .catch_error("problem")
            .stage("unrelated", |_| Ok(()))
            .catch_error("problem")
            .repeat_until("check", "again", |s| Ok(s.peek("problem").is_none()));
        let r = flow.run_with(opts)?;
        assert_eq!(
            r.record
                .commit_log
                .iter()
                .filter(|b| b.runtime_stage_id.starts_with("again#"))
                .count(),
            2
        );
        assert!(!r.state.contains_key("problem"));
        assert_eq!(r.record.replay()?, r.state);
    }
    Ok(())
}

#[test]
fn single_choice_can_recover_but_parallel_functions_and_routers_cannot() -> Result<()> {
    let branch = Stage::new("chosen", reject).catch_error("why");
    let r = Flow::new()
        .decide("pick", |_| Ok("chosen".into()), vec![branch.clone()])
        .run()?;
    assert_eq!(r.state["why"]["caughtBy"], "chosen");
    assert!(Flow::new().fork(vec![branch.clone()]).validate().is_err());
    assert!(
        Flow::new()
            .decide("pick", |_| Ok("chosen".into()), vec![branch])
            .catch_error("x")
            .validate()
            .is_err()
    );
    for key in ["", "nested.key", "__proto__"] {
        assert!(
            Flow::new()
                .stage("bad", reject)
                .catch_error(key)
                .validate()
                .is_err()
        );
    }
    assert!(Flow::new().catch_error("x").validate().is_err());
    assert!(seed().concurrency(2).validate().is_err());
    Ok(())
}

#[test]
fn caught_mount_distinguishes_child_and_mapper_and_does_not_leak() -> Result<()> {
    for opts in modes() {
        for source in ["child", "input", "output", "lazy"] {
            let flow = Flow::new()
                .lazy_subflow_async(
                    "mount",
                    move || async move {
                        if source == "lazy" {
                            return Err(Error("oops".into()));
                        }
                        Ok(Flow::new().stage("work", move |s| {
                            if source == "child" {
                                reject(s)
                            } else {
                                s.set("val", 42)
                            }
                        }))
                    },
                    Mapping::default()
                        .input(move |s| {
                            if source == "input" {
                                s.set("leak", 1)?;
                                return Err(Error("oops".into()));
                            }
                            Ok(State::new())
                        })
                        .output(|_, s| {
                            s.set("leak", 2)?;
                            Err(Error("oops".into()))
                        }),
                )
                .catch_error("failure")
                .stage("after", |s| s.set("after", true));
            let r = flow.run_with(opts.clone())?;
            assert_eq!(
                r.state["failure"]["stageId"],
                if source == "child" {
                    "mount/work"
                } else {
                    "mount"
                }
            );
            assert_eq!(r.state["failure"]["caughtBy"], "mount");
            assert!(!r.state.contains_key("leak"));
            assert_eq!(r.state["after"], true);
            assert_eq!(r.record.replay()?, r.state);
            if source == "output" {
                assert_eq!(r.children["mount"].state["val"], 42);
            }
        }
    }
    Ok(())
}

#[test]
fn failed_mapper_has_empty_mount_commit_and_preserves_child() {
    for opts in modes() {
        let flow = Flow::new().subflow_with(
            "parent",
            seed(),
            Mapping::default().output(|_, s| {
                s.set("leak", 1)?;
                Err(Error("mapper".into()))
            }),
        );
        let mut exec = flow.executor(opts);
        assert!(exec.run().is_err());
        let f = exec.failure.unwrap();
        assert_eq!(f.runtime_stage_id, "parent#0");
        assert!(f.run.state.is_empty());
        assert_eq!(f.run.record.commit_log.len(), 1);
        assert!(f.run.record.commit_log[0].trace.is_empty());
        assert_eq!(f.run.children["parent"].state["items"], json!([2, 4, 6, 8]));
    }
}

#[test]
fn mapper_questions_are_fatal_even_under_best_effort() {
    fn invalid() -> Flow {
        Flow::new()
            .subflow_with(
                "mount",
                seed(),
                Mapping::default().output(|_, s| {
                    s.interrupt("bad")?;
                    Ok(State::new())
                }),
            )
            .catch_error("problem")
    }
    assert_eq!(invalid().run().unwrap_err().kind(), FailureKind::Invalid);
    let f = seed()
        .parallel_for_each(
            "batch",
            "items",
            "out",
            2,
            FailurePolicy::BestEffort,
            |_, _| Ok(invalid()),
        )
        .catch_error("error");
    assert_eq!(f.run().unwrap_err().kind(), FailureKind::Invalid);
}

#[test]
fn recovery_never_converts_a_pause_abort_limit_or_storage_failure() -> Result<()> {
    let flow = Flow::new()
        .stage("ask", |s| {
            s.interrupt("ready?")?;
            reject(s)
        })
        .catch_error("problem");
    let Outcome::Paused(p) = flow.start(Options::default())? else {
        panic!("no question")
    };
    let r = flow
        .resume_saved(&p.save()?, json!("yes"), Options::default())?
        .complete()?;
    assert_eq!(r.state["problem"]["stageId"], "ask");
    for kind in [
        FailureKind::Cancelled,
        FailureKind::Deadline,
        FailureKind::Storage,
        FailureKind::Limit,
        FailureKind::UnknownEffect,
    ] {
        let stopped = Flow::new()
            .stage("work", move |_| Err(Error::new(kind, "stop")))
            .catch_error("oops");
        assert_eq!(stopped.run().unwrap_err().kind(), kind);
    }
    let excessive = Flow::new()
        .subflow("mount", seed(), &[], &[])
        .catch_error("x");
    assert!(excessive.run_with_limit(1).is_err());
    Ok(())
}

#[test]
fn async_lazy_child_resolves_only_on_entry_and_checks_shape_on_restore() -> Result<()> {
    let loads = Arc::new(AtomicUsize::new(0));
    let count = loads.clone();
    let f = Flow::new()
        .lazy_subflow_async(
            "late",
            move || {
                count.fetch_add(1, SeqCst);
                async {
                    Ok(Flow::new().stage("ask", |s| {
                        let value = s.interrupt("number")?;
                        s.set("answer", value)
                    }))
                }
            },
            Mapping::fields(&[], &[("answer", "answer")]),
        )
        .catch_error("problem");
    assert_eq!(loads.load(SeqCst), 0);
    let Outcome::Paused(p) = f.start(Options::default())? else {
        panic!("expected a pause")
    };
    assert_eq!(loads.load(SeqCst), 1);
    let wrong = Flow::new()
        .lazy_subflow_async(
            "late",
            || async { Ok(seed()) },
            Mapping::fields(&[], &[("answer", "answer")]),
        )
        .catch_error("problem");
    assert!(
        wrong
            .resume_saved(&p.save()?, json!(42), Options::default())
            .is_err()
    );
    let r = f
        .resume_saved(&p.save()?, json!(42), Options::default())?
        .complete()?;
    assert_eq!(loads.load(SeqCst), 2);
    assert_eq!(r.state["answer"], 42);
    assert!(!r.state.contains_key("problem"));
    Ok(())
}

#[test]
fn pending_resolver_obeys_deadline_and_cancellation() {
    let f = Flow::new()
        .lazy_subflow_async("late", std::future::pending, Mapping::default())
        .catch_error("failure");
    assert_eq!(
        f.run_with(Options::default().timeout(Duration::from_millis(30)))
            .unwrap_err()
            .kind(),
        FailureKind::Deadline
    );
    let options = Options::default().timeout(Duration::from_secs(3));
    let cancel = options.cancel.clone();
    let f = Flow::new()
        .lazy_subflow_async(
            "late",
            move || {
                cancel.cancel();
                std::future::pending()
            },
            Mapping::default(),
        )
        .catch_error("failure");
    assert_eq!(
        f.run_with(options).unwrap_err().kind(),
        FailureKind::Cancelled
    );
}

#[test]
fn bounded_batch_preserves_input_order_when_the_second_item_finishes_first() -> Result<()> {
    for opts in modes() {
        for policy in [FailurePolicy::FailFast, FailurePolicy::BestEffort] {
            let (tx, rx) = mpsc::channel();
            let rx = Arc::new(Mutex::new(rx));
            let (ready, started) = mpsc::channel();
            let started = Arc::new(Mutex::new(started));
            let peak = Arc::new(AtomicUsize::new(0));
            let high = peak.clone();
            let active = Arc::new(AtomicUsize::new(0));
            let flow = seed()
                .parallel_for_each("each", "items", "out", 4, policy, move |_, i| {
                    let (ready, started) = (ready.clone(), started.clone());
                    let (active, high, tx, rx) =
                        (active.clone(), high.clone(), tx.clone(), rx.clone());
                    Ok(Flow::new().stage("double", move |s| {
                        high.fetch_max(active.fetch_add(1, SeqCst) + 1, SeqCst);
                        if i == 1 {
                            started
                                .lock()
                                .unwrap()
                                .recv_timeout(Duration::from_secs(5))
                                .unwrap();
                        }
                        if i == 0 {
                            ready.send(()).unwrap();
                            rx.lock()
                                .unwrap()
                                .recv_timeout(Duration::from_secs(5))
                                .unwrap();
                        }
                        let n = s.integer("item")?;
                        s.set("val", n * 2)?;
                        active.fetch_sub(1, SeqCst);
                        if i == 1 {
                            tx.send(()).unwrap();
                        }
                        Ok(())
                    }))
                })
                .concurrency(2)
                .item_output("each", |_, s| Ok(s["val"].clone()));
            let r = flow.run_with(Options {
                max_concurrency: 4,
                ..opts.clone()
            })?;
            assert_eq!(peak.load(SeqCst), 2);
            assert_eq!(r.state["out"], json!([4, 8, 12, 16]));
            assert_eq!(r.state, r.record.replay()?);
        }
    }
    Ok(())
}

#[test]
fn batch_cap_respects_run_limit_and_stops_queued_work() -> Result<()> {
    for (local, global) in [(1, 4), (4, 1)] {
        let visited = Arc::new(Mutex::new(vec![]));
        let calls = visited.clone();
        let f = seed()
            .parallel_for_each(
                "each",
                "items",
                "out",
                4,
                FailurePolicy::FailFast,
                move |_, i| {
                    let calls = calls.clone();
                    Ok(Flow::new().stage("bad", move |s| {
                        calls.lock().unwrap().push(i);
                        reject(s)
                    }))
                },
            )
            .concurrency(local)
            .catch_error("problem");
        let journal = Journal::default();
        let r = f.run_with(
            Options {
                max_concurrency: global,
                capture: Capture {
                    handoffs: true,
                    ..Default::default()
                },
                ..Default::default()
            }
            .observe(journal.clone()),
        )?;
        let handoffs = journal.of_kind(EventKind::Handoff);
        assert_eq!(
            handoffs
                .iter()
                .filter(|e| e.data["direction"] == "in")
                .count(),
            1
        );
        assert_eq!(*visited.lock().unwrap(), vec![0]);
        assert_eq!(r.state["problem"]["stageId"], "each~0/bad");
        assert_eq!(r.state["problem"]["caughtBy"], "each");
        assert!(!r.state.contains_key("out"));
        assert_eq!(r.record.replay()?, r.state);
    }
    Ok(())
}

#[test]
fn batch_settings_validate_and_survive_loop_and_resume() -> Result<()> {
    let batch = || {
        seed().parallel_for_each(
            "each",
            "items",
            "out",
            2,
            FailurePolicy::FailFast,
            |_, _| Ok(seed()),
        )
    };
    assert!(batch().concurrency(0).validate().is_err());
    assert!(batch().catch_error("out").validate().is_err());
    assert!(batch().concurrency(2).concurrency(1).validate().is_err());
    let f = batch().concurrency(1).repeat_until("again", "each", |s| {
        let n = s.peek("n").and_then(|x| x.as_u64()).unwrap_or(0) + 1;
        s.set("n", n)?;
        Ok(n == 2)
    });
    let r = f.run()?;
    assert_eq!(r.state["n"], 2);
    assert_eq!(r.record.replay()?, r.state);
    let waiting = |n| {
        seed()
            .parallel_for_each(
                "each",
                "items",
                "out",
                2,
                FailurePolicy::FailFast,
                |_, i| {
                    Ok(Flow::new().stage("ask", move |s| {
                        if i == 0 {
                            s.interrupt("ask")?;
                            Ok(())
                        } else {
                            Ok(())
                        }
                    }))
                },
            )
            .concurrency(n)
    };
    let Outcome::Paused(p) = waiting(1).start(Options::default())? else {
        panic!("expected pause")
    };
    assert!(
        waiting(2)
            .resume_saved(&p.save()?, json!(1), Options::default())
            .is_err()
    );
    let r = waiting(1)
        .resume_saved(&p.save()?, json!(1), Options::default())?
        .complete()?;
    assert_eq!(r.state["out"].as_array().unwrap().len(), 2);
    Ok(())
}

#[test]
fn caught_error_respects_redaction_and_readonly_state() -> Result<()> {
    let flow = Flow::new().stage("reject", reject).catch_error("problem");
    for opts in modes() {
        let r = flow.run_with(opts.clone().redact("problem"))?;
        assert_eq!(r.state["problem"]["message"], "oops");
        assert!(!serde_json::to_string(&r.record).unwrap().contains("oops"));
        assert!(flow.run_with(opts.input(json!({"problem":true}))).is_err());
    }
    Ok(())
}

#[test]
fn public_builders_compose_and_replay_after_lazy_item_failure() -> Result<()> {
    for options in modes() {
        let flow = seed()
            .parallel_for_each(
                "jobs",
                "items",
                "results",
                4,
                FailurePolicy::FailFast,
                |_, i| {
                    Ok(Flow::new().lazy_subflow_async(
                        "load",
                        move || async move {
                            if i == 1 {
                                return Err(Error("not available".into()));
                            }
                            Ok(Flow::new().stage("score", |s| s.set("ok", true)))
                        },
                        Mapping::fields(&[], &[("ok", "ok")]),
                    ))
                },
            )
            .catch_error("problem")
            .concurrency(1)
            .stage("handle", |s| {
                let cause = s.read("problem.stageId")?.clone();
                s.set("failed", cause)
            });
        let r = flow.run_with(options)?;
        assert_eq!(r.state["failed"], "jobs~1/load");
        assert_eq!(r.state["problem"]["caughtBy"], "jobs");
        assert!(!r.state.contains_key("results"));
        assert_eq!(r.children["jobs~0"].state["ok"], true);
        assert!(!r.children.contains_key("jobs~2"));
        assert_eq!(r.record.replay()?, r.state);
    }
    Ok(())
}

#[test]
fn duplicate_catches_and_invalid_limits_fail_before_work() {
    let duplicate = Flow::new()
        .stage("never", |_| panic!("invalid chart ran"))
        .catch_error("first")
        .catch_error("second");
    assert!(duplicate.run().is_err());
    let f = || {
        Flow::new().parallel_for_each(
            "each",
            "items",
            "out",
            1,
            FailurePolicy::FailFast,
            |_, _| panic!("invalid batch ran"),
        )
    };
    assert!(f().catch_error("x").catch_error("y").run().is_err());
    assert!(f().concurrency(0).validate().is_err());
    assert!(f().concurrency(1).catch_error("problem").validate().is_ok());
}
