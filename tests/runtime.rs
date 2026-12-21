use footprint_rs::*;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn seed() -> Flow {
    Flow::new().stage("seed", |s| s.set("n", 2))
}

#[test]
fn selector_uses_declaration_order_and_isolates_scopes() -> Result<()> {
    let flow = seed().select(
        "route",
        |_| Ok(vec!["c".into(), "a".into()]),
        vec![
            Stage::new("a", |s| s.set("n", 10)),
            Stage::new("b", |_| panic!("skipped branch ran")),
            Stage::new("c", |s| s.set("n", 20)),
        ],
    );
    let r = flow.run()?;
    assert_eq!(r.state["n"], 2);
    assert_eq!(r.record.last_writer("runs.a.n"), Some("a#2"));
    assert_eq!(r.record.last_writer("runs.c.n"), Some("c#3"));
    assert_eq!(r.record.replay()?, r.state);
    Ok(())
}

#[test]
fn best_effort_collects_errors_and_continues() -> Result<()> {
    let flow = seed()
        .fork_with(
            vec![
                Stage::new("bad", |s| {
                    s.set("partial", true)?;
                    Err(Error("oops".into()))
                }),
                Stage::new("ok", |s| s.set("x", 1)),
            ],
            FailurePolicy::BestEffort,
        )
        .stage("join", |s| s.set("joined", true));
    let mut exec = flow.executor(Options::default());
    let r = exec.run()?.complete()?;
    assert_eq!(r.state["joined"], true);
    assert_eq!(r.state["runs"]["bad"]["partial"], true);
    assert_eq!(exec.journal.of_kind(EventKind::BranchError).len(), 1);
    Ok(())
}

#[test]
fn inputs_are_readonly_and_attributed() -> Result<()> {
    let options = Options::default()
        .input(json!({"n":8}))
        .environment([("region".into(), json!("west"))].into_iter().collect());
    assert!(seed().run_with(options.clone()).is_err());
    let r = Flow::new()
        .stage("read", |s| {
            let n = s.args()["n"].clone();
            let place = s.env()["region"].clone();
            s.set("out", json!([n, place]))
        })
        .run_with(options)?;
    assert_eq!(r.record.commit_log[0].untracked_sources, ["args", "env"]);
    assert_eq!(r.state["out"], json!([8, "west"]));
    Ok(())
}

#[test]
fn per_item_runs_are_capped_ordered_and_replayable() -> Result<()> {
    let flow = Flow::new()
        .stage("seed", |s| s.set("xs", json!([3, 2, 1])))
        .parallel_for_each("each", "xs", "out", 2, FailurePolicy::BestEffort, |_, _| {
            Ok(Flow::new().stage("compute", |s| {
                let n = s.integer("item")?;
                s.set("y", n * 2)
            }))
        });
    let mut exec = flow.executor(Options::default());
    let r = exec.run()?.complete()?;
    assert_eq!(r.state["out"][0]["y"], 6);
    assert_eq!(r.state["out"][1]["y"], 4);
    assert_eq!(exec.journal.of_kind(EventKind::Truncated).len(), 1);
    assert_eq!(r.children.len(), 2);
    assert_eq!(r.record.replay()?, r.state);
    for child in r.children.values() {
        assert_eq!(child.record.replay()?, child.state)
    }
    Ok(())
}

#[test]
fn branch_can_loop_without_replaying_initialization() -> Result<()> {
    let flow = seed().decide(
        "again",
        |s| Ok(if s.integer("n")? < 4 { "step" } else { "done" }.into()),
        vec![
            Stage::new("step", |s| {
                let n = s.integer("n")?;
                s.set("n", n + 1)
            })
            .loop_to("again"),
            Stage::new("done", |s| s.set("ok", true)),
        ],
    );
    let r = flow.run()?;
    assert_eq!(r.state["n"], 4);
    assert_eq!(r.record.commit_log.len(), 7);
    assert!(
        flow.run_with(Options {
            max_iterations: 2,
            ..Default::default()
        })
        .is_err()
    );
    Ok(())
}

#[test]
fn repeated_mount_retains_previous_child() -> Result<()> {
    let flow = seed()
        .subflow(
            "inc",
            Flow::new().stage("next", |s| {
                let x = s.integer("x")?;
                s.set("out", x + 1)
            }),
            &[("x", "n")],
            &[("n", "out")],
        )
        .repeat_until("check", "inc", |s| Ok(s.integer("n")? >= 4));
    let r = flow.run()?;
    assert_eq!(r.children["inc#1"].state["out"], 3);
    assert_eq!(r.children["inc"].state["out"], 4);
    assert_eq!(r.record.replay()?, r.state);
    Ok(())
}

#[test]
fn serialized_nested_pause_resumes_in_a_fresh_executor() -> Result<()> {
    let flow = seed()
        .subflow(
            "child",
            Flow::new().pausable(
                "review",
                |s| {
                    s.set("asked", true)?;
                    Ok(Some(json!("continue?")))
                },
                |s, answer| s.set("accepted", answer.clone()),
            ),
            &[("value", "n")],
            &[("approved", "accepted")],
        )
        .stage("end", |s| s.set("finished", true));
    let Outcome::Paused(p) = flow.start(Options::default())? else {
        panic!("not paused")
    };
    assert_eq!(p.subflow_path(), ["child"]);
    assert_eq!(p.state().unwrap()["n"], 2);
    let checkpoint = Checkpoint::load(&p.save()?)?;
    assert!(
        seed()
            .resume(checkpoint.clone(), json!(true), Options::default())
            .is_err()
    );
    let r = flow
        .resume(checkpoint, json!(true), Options::default())?
        .complete()?;
    assert_eq!(r.state["approved"], true);
    assert_eq!(r.state["finished"], true);
    assert_eq!(r.children["child"].record.commit_log.len(), 3);
    assert_eq!(r.record.replay()?, r.state);
    Ok(())
}

#[test]
fn multiple_pauses_never_repeat_completed_work() -> Result<()> {
    let flow = seed()
        .pausable("one", |_| Ok(Some(json!(1))), |s, v| s.set("a", v.clone()))
        .pausable("two", |_| Ok(Some(json!(2))), |s, v| s.set("b", v.clone()));
    let opts = Options::default();
    let Outcome::Paused(p) = flow.start(opts.clone())? else {
        panic!()
    };
    let Outcome::Paused(q) = flow.resume(p, json!("left"), opts.clone())? else {
        panic!()
    };
    let r = flow.resume(q, json!("right"), opts)?.complete()?;
    assert_eq!(r.state["a"], "left");
    assert_eq!(r.state["b"], "right");
    assert_eq!(
        r.record.commit_log.last().unwrap().runtime_stage_id,
        "two#4"
    );
    Ok(())
}

#[test]
fn a_failed_attempt_does_not_commit_its_writes() -> Result<()> {
    let flow = seed().then(
        Stage::new("step", |s| {
            if s.attempt().number == 1 {
                s.set("bad", true)?;
                return Err(Error("retry".into()));
            }
            assert!(s.get("bad").is_none());
            s.set("good", true)
        })
        .retry(Retry::new(2))
        .tag("test"),
    );
    let mut exec = flow.executor(Options::default());
    let run = exec.run()?.complete()?;
    assert_eq!(exec.journal.of_kind(EventKind::Retry).len(), 1);
    assert_eq!(run.record.commit_log.len(), 2);
    assert_eq!(run.record.commit_log[1].tags, ["test"]);
    assert!(!run.state.contains_key("bad"));
    Ok(())
}

#[test]
fn reconcile_stops_on_unknown_and_never_repeats_applied_effects() -> Result<()> {
    for (mode, count) in [("unknown", 1), ("applied", 1), ("none", 2)] {
        let calls = Arc::new(AtomicUsize::new(0));
        let sent = calls.clone();
        let flow = Flow::new().stage("save", move |s| {
            let value = s.reconciled_call(
                "save",
                "order-1",
                &Retry::new(3),
                |ctx| {
                    assert_eq!(ctx.attempt().idempotency_key.as_deref(), Some("order-1"));
                    if sent.fetch_add(1, Ordering::Relaxed) == 0 {
                        Err(Error("lost".into()))
                    } else {
                        Ok(2)
                    }
                },
                |_, _| {
                    Ok(match mode {
                        "unknown" => Effect::Unknown,
                        "applied" => Effect::Applied(1),
                        _ => Effect::None,
                    })
                },
            )?;
            s.set("value", value)
        });
        let outcome = flow.run();
        assert_eq!(calls.load(Ordering::Relaxed), count);
        if mode == "unknown" {
            assert!(outcome.is_err())
        } else {
            assert_eq!(outcome?.state["value"], count)
        }
    }
    Ok(())
}

#[test]
fn deadline_and_cancellation_prevent_more_work() {
    let opts = Options::default();
    opts.cancel.cancel();
    assert!(seed().run_with(opts).is_err());
    assert!(seed().budget(Duration::ZERO).run().is_err());
    let flow = Flow::new().stage_async("never", async |_| {
        std::future::pending::<Result<()>>().await
    });
    assert!(
        flow.run_with(Options::default().timeout(Duration::from_millis(15)))
            .is_err()
    );
}

#[test]
fn async_stages_can_await_an_independent_flow() -> Result<()> {
    let r = Flow::new()
        .stage_async("fetch", async |s| {
            let child = Arc::new(seed()).run_async(Options::default())?.await?;
            s.set("answer", child.state["n"].clone())
        })
        .run()?;
    assert_eq!(r.state["answer"], 2);
    let joined = Arc::new(seed()).spawn(Options::default())?.join()?;
    assert_eq!(joined.state["n"], 2);
    Ok(())
}

#[test]
fn filter_evidence_stops_at_first_match() -> Result<()> {
    let flow = seed().decide_rules(
        "route",
        vec![
            Rule::new("low", vec![Predicate::new("n", Operator::Lt, 1)]),
            Rule::new("ok", vec![Predicate::new("n", Operator::Gte, 2)]).label("equal or greater"),
            Rule::new("low", vec![Predicate::new("n", Operator::Gt, 1)]),
        ],
        "low",
        vec![
            Stage::new("low", |_| panic!()),
            Stage::new("ok", |_| Ok(())),
        ],
    );
    let mut exec = flow.executor(Options::default());
    exec.run()?;
    let d = &exec.journal.of_kind(EventKind::Decision)[0].data;
    assert_eq!(d["rules"].as_array().unwrap().len(), 2);
    assert_eq!(d["rules"][1]["conditions"][0]["result"], true);
    assert_eq!(d["chosen"], "ok");
    assert!(flow.to_mermaid().contains("route"));
    Ok(())
}

#[test]
fn masked_record_and_journal_keep_real_state_private() -> Result<()> {
    let flow = Flow::new()
        .stage("load", |s| s.set_redacted("token", "sample-value"))
        .decide_rules(
            "route",
            vec![Rule::new(
                "ok",
                vec![Predicate::new("token", Operator::Eq, "sample-value")],
            )],
            "ok",
            vec![Stage::new("ok", |s| s.set("token", "replacement"))],
        );
    let mut exec = flow.executor(Options::default());
    let run = exec.run()?.complete()?;
    assert_eq!(run.state["token"], "replacement");
    let exported = json!([run.recorded_snapshot()?, exec.journal.events()]).to_string();
    assert!(!exported.contains("sample-value") && !exported.contains("replacement"));
    assert_eq!(run.record.replay()?["token"], "REDACTED");
    Ok(())
}

#[test]
fn diagnostics_and_streams_arrive_in_order() -> Result<()> {
    let flow = seed().streaming("chat", "tokens", |s| {
        s.token("a")?;
        s.token("b")?;
        s.metric("count", json!(2));
        s.emit("done", Value::Null);
        Ok(())
    });
    let mut exec = flow.executor(Options::default());
    exec.run()?;
    assert_eq!(exec.journal.of_kind(EventKind::StreamToken).len(), 2);
    assert_eq!(exec.journal.of_kind(EventKind::Metric).len(), 1);
    assert_eq!(exec.journal.of_kind(EventKind::Emit).len(), 1);
    assert!(!exec.journal.narrative().is_empty());
    Ok(())
}

#[test]
fn validation_and_failure_preserve_the_last_commit() {
    let flow = seed().stage("fail", |s| {
        s.set("tmp", true)?;
        Err(Error("error".into()))
    });
    let mut exec = flow.executor(Options::default());
    assert!(exec.run().is_err());
    assert_eq!(exec.failure.as_ref().unwrap().runtime_stage_id, "fail#1");
    assert_eq!(exec.snapshot().unwrap().state["n"], 2);
    assert!(!exec.snapshot().unwrap().state.contains_key("tmp"));
    assert!(
        seed()
            .run_with(Options::default().validate_input(|_| Err(Error("refused".into()))))
            .is_err()
    );
}

#[test]
fn sink_refuses_overflow_and_prevents_overwrite() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "footprint-rs-trial-{}-{}.jsonl",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let sink = FileSink::create(&path, 4096, 1024)?;
    assert!(FileSink::create(&path, 4096, 1024).is_err());
    seed().run_with(Options::default().sink(sink))?;
    let data = std::fs::read_to_string(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let entries: Vec<Value> = data
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[2]["outcome"], "ok");
    let tiny = FileSink::create(&path, 3, 3)?;
    let r = seed().run_with(Options::default().sink(tiny));
    std::fs::remove_file(path).unwrap();
    assert!(r.is_err());
    Ok(())
}
