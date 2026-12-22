use footprint_rs::*;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[test]
fn actual_default_path_is_distinct_from_a_rule_naming_default() -> Result<()> {
    for (name, matched, by) in [
        ("typo", true, "default"),
        ("default", true, "rule"),
        ("default", false, "default"),
    ] {
        let f = Flow::new().stage("seed", |s| s.set("n", 1)).decide_rules(
            "route",
            vec![
                Rule::new(
                    name,
                    vec![Predicate::new(
                        "n",
                        Operator::Eq,
                        if matched { 1 } else { 2 },
                    )],
                )
                .label("winner"),
            ],
            "default",
            vec![Stage::new("default", |s| s.set("ok", true))],
        );
        let mut executor = f.executor(Options::default());
        executor.run()?;
        let events = executor.journal.of_kind(EventKind::Decision);
        assert_eq!(events.len(), 1);
        let evidence = events[0].data.clone();
        assert_eq!(evidence["chosen"], "default");
        assert_eq!(evidence["fellBack"] == true, name == "typo");
        assert_eq!(evidence["rules"][0]["matched"], matched);
        let record = Decision {
            branch: "default".into(),
            evidence,
        }
        .record();
        assert_eq!(record["by"], by);
        assert_eq!(record.get("rule").is_some(), by == "rule");
        assert_eq!(record.get("label").is_some(), by == "rule");
        assert_eq!(record["reads"], json!(["n"]));
    }
    Ok(())
}

#[test]
fn fallback_hides_a_dynamic_return_and_never_invents_a_rule() -> Result<()> {
    let f = Flow::new()
        .stage("seed", |s| s.set_redacted("pin", "private-token"))
        .decide_or(
            "route",
            |s| Ok(s.read("pin")?.as_str().unwrap().to_owned()),
            vec![Stage::new("safe", |_| Ok(()))],
            "safe",
        );
    let mut e = f.executor(Options::default());
    e.run()?;
    let event = &e.journal.of_kind(EventKind::Decision)[0];
    assert_eq!(
        event.data,
        json!({"chosen":"safe","returned":"REDACTED","fellBack":true})
    );
    assert!(
        !json!(e.journal.events())
            .to_string()
            .contains("private-token")
    );
    Ok(())
}

#[test]
fn absent_reads_use_last_observation_and_only_the_winning_attempt() -> Result<()> {
    let f = Flow::new().then(
        Stage::new("read", |s| {
            if s.attempt().number == 1 {
                assert!(s.get("abandoned").is_none());
                return Err(Error("retry".into()));
            }
            assert!(s.get("later").is_none());
            s.set("later", Value::Null)?;
            assert_eq!(s.get("later"), Some(&Value::Null));
            assert!(s.get("private").is_none());
            assert!(s.get("missing").is_none());
            assert!(s.get("missing").is_none());
            s.set("ok", true)
        })
        .retry(Retry::new(2)),
    );
    let mut e = f.executor(Options::default().redact("private"));
    let r = e.run()?.complete()?.record;
    let witness: Witness = serde_json::from_value(json!(e.journal.witness())).unwrap();
    let absent = witness.absent_reads(&r, "read#0")?.unwrap();
    assert_eq!(json!(absent), json!({"keys":["missing"]}));
    assert!(witness.absent_reads(&r, "unknown#0")?.is_none());
    assert!(e.journal.recent(2).absent_reads(&r, "read#0")?.is_none());
    let mut damaged = witness;
    damaged.events.remove(1);
    assert!(damaged.absent_reads(&r, "read#0")?.is_none());
    Ok(())
}

#[test]
fn other_namespaces_are_bounded_and_only_visible_before_the_read() -> Result<()> {
    let f = Flow::new()
        .fork(
            ["a", "b", "c", "d"]
                .map(|name| Stage::new(name, |s| s.set("value", 2)))
                .into(),
        )
        .stage("read", |s| {
            assert!(s.get("value").is_none());
            Ok(())
        })
        .stage("later", |s| s.set("value", true));
    let mut e = f.executor(Options {
        max_concurrency: 1,
        ..Default::default()
    });
    let r = e.run()?.complete()?.record;
    let report = e.journal.witness().absent_reads(&r, "read#4")?.unwrap();
    assert_eq!(report.keys, ["value"]);
    assert_eq!(report.more_elsewhere, ["value"]);
    assert_eq!(report.elsewhere.len(), 3);
    assert_eq!(report.elsewhere[0].writer, "d#3");
    assert_eq!(report.elsewhere[0].path, "runs\u{1f}d\u{1f}value");
    Ok(())
}

fn capture() -> Mapping {
    Mapping::default().output(|out, _| Ok(State::from_iter([("seen".into(), json!(out))])))
}

#[test]
fn terminal_selector_keeps_finished_siblings_across_json_restore() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let finished = calls.clone();
    let f = Flow::new().subflow_with(
        "outer",
        Flow::new().stage("seed", |s| s.set("x", 7)).select(
            "pick",
            |_| Ok(vec!["done".into(), "ask".into()]),
            vec![
                Stage::new("ask", |s| {
                    let answer = s.interrupt("question")?;
                    s.set("reply", answer)
                }),
                Stage::new("done", move |_| {
                    finished.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }),
                Stage::new("skipped", |_| panic!("not selected")),
            ],
        ),
        capture(),
    );
    let Outcome::Paused(saved) = f.start(Options::default())? else {
        panic!("expected pause")
    };
    let r = f
        .resume(
            Checkpoint::load(&saved.save()?)?,
            json!(true),
            Options::default(),
        )?
        .complete()?;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        r.state["seen"],
        json!({
            "outer/ask":{"id":"outer/ask","isError":false},
            "outer/done":{"id":"outer/done","isError":false}
        })
    );
    assert_eq!(r.children["outer"].state["runs"]["ask"]["reply"], true);
    assert_eq!(r.state, r.record.replay()?);
    Ok(())
}

#[test]
fn dynamic_and_inline_mounts_pass_the_final_dispatch_only() -> Result<()> {
    fn child() -> Flow {
        Flow::new()
            .fork(vec![Stage::new("prior", |s| s.set("v", 1))])
            .fork(vec![Stage::new("last", |s| s.set("v", 2))])
    }
    let f = Flow::new().dynamic_subflow("outer", |_| Ok(child()), capture());
    let run = f.run()?;
    assert_eq!(
        run.state["seen"],
        json!({"outer/last":{"id":"outer/last","isError":false}})
    );
    let inline = Flow::new().fork(vec![Stage::new("a", |s| {
        s.mount("inner", &child(), &capture())
    })]);
    let state = inline.run_unrecorded()?;
    assert_eq!(
        state["runs"]["a"]["seen"],
        json!({"a/inner/last":{"id":"a/inner/last","isError":false}})
    );
    Ok(())
}

#[test]
fn a_terminal_table_does_not_escape_the_child_mount() -> Result<()> {
    let leaf = Flow::new().fork(vec![Stage::new("work", |_| Ok(()))]);
    let middle = Flow::new()
        .stage("seed", |s| s.set("x", 7))
        .subflow_with("leaf", leaf, capture());
    let r = Flow::new()
        .subflow_with("middle", middle, capture())
        .run()?;
    assert_eq!(r.state["seen"]["x"], 7);
    assert_eq!(
        r.state["seen"]["seen"]["middle/leaf/work"]["isError"],
        false
    );
    Ok(())
}

#[test]
fn field_mapping_distinguishes_absent_terminal_fields_from_a_bad_source() -> Result<()> {
    let f = Flow::new().stage("seed", |s| s.set("stale", 1)).subflow(
        "child",
        Flow::new().select(
            "pick",
            |_| Ok(vec![]),
            vec![Stage::new("skip", |_| panic!())],
        ),
        &[],
        &[("stale", "missing")],
    );
    for encoding in [Encoding::Full, Encoding::Delta] {
        let r = f.run_with(Options {
            encoding,
            ..Default::default()
        })?;
        assert!(!r.state.contains_key("stale"));
        assert_eq!(r.state, r.record.replay()?);
    }
    let err = Flow::new()
        .subflow(
            "child",
            Flow::new().stage("ok", |_| Ok(())),
            &[],
            &[("x", "typo")],
        )
        .run()
        .unwrap_err();
    assert!(err.0.contains("missing output"));
    Ok(())
}

#[test]
fn resuming_inside_a_terminal_fork_preserves_its_mapper_input() -> Result<()> {
    for encoding in [Encoding::Full, Encoding::Delta] {
        for restore in [false, true] {
            for pause_inside in [false, true] {
                let f = Flow::new().subflow_with(
                    "outer",
                    Flow::new()
                        .stage("seed", move |s| {
                            s.set("x", 7)?;
                            if !pause_inside {
                                s.interrupt("q")?;
                            }
                            Ok(())
                        })
                        .fork(vec![
                            Stage::new("a", move |s| {
                                if pause_inside {
                                    s.interrupt("q")?;
                                }
                                Ok(())
                            }),
                            Stage::new("b", |s| s.set("k", 2)),
                        ]),
                    capture(),
                );
                let options = Options {
                    encoding,
                    qualify_branches: true,
                    ..Default::default()
                };
                let mut ex = f.executor(options.clone());
                let Outcome::Paused(mut cp) = ex.run()? else {
                    panic!("did not pause")
                };
                if restore {
                    cp = Checkpoint::load(&cp.save()?)?;
                    ex = f.executor(options);
                }
                let r = ex.resume(cp, json!("yes"))?.complete()?;
                assert_eq!(
                    r.state["seen"],
                    json!({
                        "outer/a":{"id":"outer/a","isError":false},
                        "outer/b":{"id":"outer/b","isError":false}
                    })
                );
                assert_eq!(
                    json!(r.children["outer"].state),
                    json!({"x":7,"runs":{"outer/b":{"k":2}}})
                );
            }
        }
    }
    Ok(())
}
