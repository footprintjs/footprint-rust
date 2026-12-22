use footprint_rs::{
    Bundle, Cancellation, Encoding, Error, FailureKind, FailurePolicy, Flow, Options, Outcome,
    Result,
};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

#[test]
fn a_late_failure_preserves_finished_items_including_nested_children() -> Result<()> {
    // One worker fixes completion order. The failure follows 256 successes.
    for encoding in [Encoding::Full, Encoding::Delta] {
        let f = Flow::new()
            .stage("seed", |s| s.set("xs", json!((0..258).collect::<Vec<_>>())))
            .parallel_for_each("each", "xs", "out", 258, FailurePolicy::FailFast, |_, i| {
                Ok(match i {
                    256 => Flow::new().stage("fail", |s| {
                        s.set("accepted", true)?;
                        Err(Error("late failure".into()))
                    }),
                    257 => Flow::new().stage("queued", |_| panic!("queued work started")),
                    _ => Flow::new().subflow(
                        "inner",
                        Flow::new().stage("score", move |s| s.set("value", i * 2)),
                        &[],
                        &[("score", "value")],
                    ),
                })
            })
            .item_output("each", |_, _| panic!("projected after failure"));
        let mut e = f.executor(Options {
            encoding,
            max_concurrency: 1,
            ..Options::default()
        });
        assert_eq!(e.run().unwrap_err().0, "late failure");
        let run = e.snapshot().unwrap();
        assert!(!run.state.contains_key("out"));
        assert_eq!(run.children.len(), 257);
        assert_eq!(run.children["each~256"].state["accepted"], true);
        for i in 0..256 {
            let item = &run.children[&format!("each~{i}")];
            assert_eq!(item.state["score"], i * 2);
            assert_eq!(item.record.replay()?, item.state);
            let inner = item
                .children
                .get("inner")
                .expect("lost a finished nested run");
            assert_eq!(inner.state["value"], i * 2);
            assert_eq!(inner.record.replay()?, inner.state);
        }
    }
    Ok(())
}

#[test]
fn cancellation_never_projects_a_partly_answered_batch() -> Result<()> {
    for policy in [FailurePolicy::FailFast, FailurePolicy::BestEffort] {
        let token = Cancellation::default();
        let signal = token.clone();
        let answers = Arc::new(AtomicUsize::new(0));
        let seen = answers.clone();
        let f = Flow::new()
            .stage("seed", |s| {
                s.set("xs", json!((0..1000).collect::<Vec<_>>()))
            })
            .parallel_for_each("each", "xs", "out", 1000, policy, move |_, i| {
                let signal = signal.clone();
                let seen = seen.clone();
                Ok(Flow::new().pausable(
                    "review",
                    move |_| Ok((i % 10 == 0).then(|| json!(i))),
                    move |s, a| {
                        assert_eq!(a, i);
                        seen.fetch_add(1, SeqCst);
                        if i == 20 {
                            signal.cancel();
                        }
                        s.set("answer", a.clone())
                    },
                ))
            })
            .item_output("each", |_, _| panic!("projected while waiting"))
            .stage("join", |_| panic!("joined after cancellation"));
        let opts = Options {
            cancel: token,
            max_concurrency: 4,
            ..Options::default()
        };
        let mut out = f.start(opts.clone())?;
        for i in [0, 10, 20] {
            let Outcome::Paused(p) = out else {
                panic!("expected question")
            };
            assert_eq!(p.pause_data, i);
            let bytes = p.save()?;
            let next = f.resume_saved(&bytes, json!(i), opts.clone());
            if i == 20 {
                assert_eq!(next.unwrap_err().kind(), FailureKind::Cancelled);
                break;
            }
            out = next?;
        }
        assert_eq!(answers.load(SeqCst), 3);
    }
    Ok(())
}

#[test]
fn all_inputs_are_validated_before_any_body_starts() {
    let ran = Arc::new(AtomicUsize::new(0));
    let calls = ran.clone();
    let flow = Flow::new()
        .stage("load", |s| {
            s.set("xs", json!((0..1000).collect::<Vec<_>>()))
        })
        .parallel_for_each(
            "each",
            "xs",
            "out",
            1000,
            FailurePolicy::FailFast,
            move |_, i| {
                let calls = calls.clone();
                let f = Flow::new().stage("work", move |_| {
                    calls.fetch_add(1, SeqCst);
                    Ok(())
                });
                Ok(if i == 999 {
                    f.stage("work", |_| Ok(()))
                } else {
                    f
                })
            },
        );
    assert!(flow.run().is_err());
    assert_eq!(ran.load(SeqCst), 0);
}

#[test]
fn traces_of_all_lengths_round_trip_and_invalid_late_writes_fail() {
    for len in [0, 1, 2, 3, 4, 17, 1024] {
        let rows: Vec<_> = (0..len)
            .map(|i| json!({"path":format!("p{i}"),"verb":"set","readKeys":["x"]}))
            .collect();
        let mut wire = json!({"runtimeStageId":"stage#0","trace":rows});
        let bundle: Bundle = serde_json::from_slice(&serde_json::to_vec(&wire).unwrap()).unwrap();
        assert_eq!(json!(bundle), wire);
        wire["trace"]
            .as_array_mut()
            .unwrap()
            .push(json!({"path":"bad"}));
        assert!(serde_json::from_value::<Bundle>(wire).is_err());
    }
}

#[test]
fn best_effort_keeps_order_across_failed_and_waiting_items() -> Result<()> {
    let f = Flow::new()
        .stage("seed", |s| {
            s.set("xs", json!((0..1000).collect::<Vec<_>>()))
        })
        .parallel_for_each(
            "each",
            "xs",
            "out",
            1000,
            FailurePolicy::BestEffort,
            |_, i| {
                Ok(Flow::new()
                    .stage("score", move |s| {
                        if i % 97 == 0 {
                            return Err(Error("scoring".into()));
                        }
                        s.set("score", i * 2)
                    })
                    .pausable(
                        "ask",
                        move |_| Ok((i % 250 == 1).then(|| json!(i))),
                        move |s, answer| {
                            if i == 501 {
                                return Err(Error("review".into()));
                            }
                            s.set("score", answer.clone())
                        },
                    ))
            },
        )
        .item_output("each", |_, state| Ok(state["score"].clone()));
    let opts = Options {
        max_concurrency: 4,
        ..Options::default()
    };
    let mut out = f.start(opts.clone())?;
    for id in [1, 251, 501, 751] {
        let Outcome::Paused(p) = out else {
            panic!("lost waiting item")
        };
        assert_eq!(p.pause_data, id);
        out = f.resume_saved(&p.save()?, json!(id + 10000), opts.clone())?;
    }
    let run = out.complete()?;
    assert_eq!(run.state["out"].as_array().unwrap().len(), 1000);
    for i in 0..1000 {
        let expected = if i % 97 == 0 || i == 501 {
            json!(null)
        } else if i % 250 == 1 {
            json!(i + 10000)
        } else {
            json!(i * 2)
        };
        assert_eq!(run.state["out"][i], expected);
    }
    assert_eq!(run.record.replay()?, run.state);
    Ok(())
}

#[test]
fn stopped_items_keep_children_finished_before_a_pause_or_failure() {
    // Both items commit a child before the first pauses and the second fails.
    for recording in [true, false] {
        let f = Flow::new()
            .stage("load", |s| s.set("xs", json!([0, 1])))
            .parallel_for_each("each", "xs", "out", 2, FailurePolicy::FailFast, |_, i| {
                Ok(Flow::new()
                    .subflow(
                        "inner",
                        Flow::new().stage("score", move |s| s.set("value", 50 + i)),
                        &[],
                        &[("result", "value")],
                    )
                    .stage("wait", move |s| {
                        if i == 0 {
                            s.interrupt("ask")?;
                            Ok(())
                        } else {
                            Err(Error("stop".into()))
                        }
                    }))
            });
        let mut e = f.executor(Options {
            recording,
            max_concurrency: 1,
            ..Options::default()
        });
        assert_eq!(e.run().unwrap_err().0, "stop");
        let r = e.snapshot().unwrap();
        for i in [0, 1] {
            let item = &r.children[&format!("each~{i}")];
            let inner = item
                .children
                .get("inner")
                .expect("completed child lost before item settled");
            assert_eq!(inner.state["value"], 50 + i);
            assert_eq!(item.state["result"], 50 + i);
            if recording {
                assert_eq!(inner.state, inner.record.replay().unwrap());
            }
        }
    }
}

#[test]
fn nested_batch_bookkeeping_keeps_the_outer_items_state() -> Result<()> {
    for recording in [true, false] {
        for policy in [FailurePolicy::FailFast, FailurePolicy::BestEffort] {
            let flow = Flow::new()
                .stage("load", |s| s.set("xs", json!([7, 8])))
                .parallel_for_each(
                    "rows",
                    "xs",
                    "out",
                    2,
                    FailurePolicy::FailFast,
                    move |_, i| {
                        if i == 1 {
                            return Ok(Flow::new().stage("fail", |_| Err(Error("stop".into()))));
                        }
                        Ok(Flow::new()
                            .stage("mark", |s| {
                                s.set("marker", "retained")?;
                                s.set("cells", json!([10, 20]))
                            })
                            .parallel_for_each("inner", "cells", "results", 2, policy, |_, j| {
                                Ok(Flow::new().stage("work", move |s| {
                                    if j == 1 {
                                        s.interrupt("ask")?;
                                    }
                                    s.set("value", j + 1)
                                }))
                            }))
                    },
                );
            let mut e = flow.executor(Options {
                recording,
                max_concurrency: 1,
                ..Options::default()
            });
            assert_eq!(e.run().unwrap_err().0, "stop");
            let first = &e.snapshot().unwrap().children["rows~0"];
            assert_eq!(first.children["inner~0"].state["value"], 1);
            assert_eq!(
                json!(first.state),
                json!({"marker":"retained","cells":[10,20],"item":7,"index":0})
            );
            if recording {
                assert_eq!(first.state, first.record.replay()?);
            }
        }
    }
    Ok(())
}

#[test]
fn changes_and_deletes_survive_the_next_stage_resetting_pending_writes() {
    for recording in [true, false] {
        let f = Flow::new()
            .stage("load", |s| s.set("xs", json!([7, 8])))
            .parallel_for_each("rows", "xs", "out", 2, FailurePolicy::FailFast, |_, i| {
                if i == 1 {
                    return Ok(Flow::new().stage("fail", |_| Err(Error("stop".into()))));
                }
                Ok(Flow::new()
                    .stage("seed", |s| {
                        s.set("old", true)?;
                        s.set("retained", 5)?;
                        s.set("list", json!([1]))?;
                        s.set("box", json!({"a":1}))
                    })
                    .stage("edit", |s| {
                        s.delete("old")?;
                        s.append("list", vec![json!(2)])?;
                        s.merge("box", json!({"b":2}))?;
                        s.set("new", true)
                    })
                    .stage("ask", |s| s.interrupt("wait").map(|_| ())))
            });
        let mut e = f.executor(Options {
            recording,
            max_concurrency: 1,
            ..Options::default()
        });
        assert_eq!(e.run().unwrap_err().0, "stop");
        let row = &e.snapshot().unwrap().children["rows~0"];
        assert_eq!(
            json!(row.state),
            json!({"item":7,"index":0,"retained":5,"list":[1,2],"box":{"a":1,"b":2},"new":true})
        );
        if recording {
            assert_eq!(row.state, row.record.replay().unwrap());
        }
    }
}
