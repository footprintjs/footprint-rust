use footprint_rs::*;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
fn two() -> Flow {
    Flow::new().stage("both", |s| {
        let a = s.interrupt("a")?;
        s.set("a", a)?;
        let b = s.interrupt("b")?;
        s.set("b", b)
    })
}
#[test]
fn answer_once_per_occurrence() -> Result<()> {
    let f = Arc::new(two());
    let mut c = ChildSession::start("impl", &f, Options::default())?;
    let w = c.wait().unwrap();
    let mut registry = BTreeMap::new();
    assert!(
        c.resume(&w, &registry, json!(1), Options::default())
            .is_err()
    );
    registry.insert("impl".into(), f);
    c.resume(&w, &registry, Value::Null, Options::default())?;
    let mut restored: ChildSession = serde_json::from_value(json!(c)).unwrap();
    let w2 = restored.wait().unwrap();
    assert_ne!(w, w2);
    assert_eq!(restored.prompt().unwrap(), "b");
    assert!(
        restored
            .resume(&w, &registry, json!(2), Options::default())
            .is_err()
    );
    restored.resume(&w2, &registry, json!(3), Options::default())?;
    assert_eq!(
        json!(restored.terminal().unwrap().state),
        json!({"a":null,"b":3})
    );
    assert!(
        restored
            .resume(&w2, &registry, json!(4), Options::default())
            .is_err()
    );
    Ok(())
}
#[test]
fn unmapped_changes_rejected() -> Result<()> {
    let f = two();
    let mut e = f.executor(Options::default());
    let Outcome::Paused(p) = e.run()? else {
        panic!()
    };
    for (k, v) in [
        ("version", json!(2)),
        ("executionCount", json!(9)),
        ("answers", json!([4])),
        ("visitCounts", json!({})),
        ("pausedStageId", json!("unknown")),
    ] {
        let mut x = json!(p);
        x[k] = v;
        assert!(Checkpoint::load(x.to_string().as_bytes()).is_err());
    }
    assert!(
        f.resume(
            p.clone(),
            json!(1),
            Options::default().input(json!({"x":3}))
        )
        .is_err()
    );
    e.resume(p.clone(), json!(1))?;
    assert!(e.resume(p, json!(1)).is_err());
    Ok(())
}
#[test]
fn nested_mapper_is_called_once_and_settlement_precedes_join() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let m = Mapping::default()
        .input(move |s| {
            count.fetch_add(1, Ordering::Relaxed);
            Ok(State::from_iter([("v".into(), s.read("init")?.clone())]))
        })
        .output(|child, _| Ok(State::from_iter([("result".into(), child["out"].clone())])))
        .settled();
    let f = Flow::new()
        .stage("seed", |s| s.set("init", 41))
        .lazy_subflow_with(
            "child",
            || {
                Ok(Flow::new().pausable(
                    "ask",
                    |_| Ok(Some(json!(1))),
                    |s, _| {
                        let n = s.integer("v")?;
                        s.set("out", n + 1)
                    },
                ))
            },
            m,
        )
        .stage("join", |s| {
            assert_eq!(s.integer("result")?, 42);
            Ok(())
        });
    let opts = Options::default().capture(Capture {
        handoffs: true,
        ..Default::default()
    });
    let mut e = f.executor(opts);
    let Outcome::Paused(p) = e.run()? else {
        panic!()
    };
    let r = e
        .resume(Checkpoint::load(&p.save()?)?, Value::Null)?
        .complete()?;
    assert_eq!(r.record.commit_log[1].trace[0].read_keys, ["init"]);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(e.journal.of_kind(EventKind::Handoff).len(), 2);
    assert!(
        Flow::new()
            .subflow_with(
                "missing",
                two().stage("s", |_| Ok(())),
                Mapping::default().settled()
            )
            .run()
            .is_err()
    );
    let failed = Flow::new()
        .subflow_with(
            "empty",
            Flow::new().stage("work", |_| Ok(())),
            Mapping::default().settled(),
        )
        .stage("join", |_| panic!())
        .run()
        .unwrap_err();
    assert!(failed.0.contains("settlement"));
    Ok(())
}
#[test]
fn detached_work_is_observable() -> Result<()> {
    let mut g = DetachedGroup::default();
    let f = Arc::new(Flow::new().stage_async("blocked", async |_| std::future::pending().await));
    let id = g.start(f, Options::default())?;
    assert_eq!(g.finished(&id), Some(false));
    assert!(g.flush(Duration::ZERO).is_empty());
    assert!(g.cancel(&id));
    let results = g.flush(Duration::from_secs(2));
    assert!(results[&id].is_err());
    assert!(g.join(&id).is_err());
    let done = g.start(
        Arc::new(Flow::new().stage("ok", |_| Ok(()))),
        Options::default(),
    )?;
    g.join(&done)?;
    assert!(!g.forget(&done));
    Ok(())
}

#[test]
fn failed_fork_is_settled_before_close() -> Result<()> {
    for reverse in [false, true] {
        let gate = Arc::new(std::sync::Barrier::new(2));
        let g = gate.clone();
        let f = Flow::new()
            .fork(vec![
                Stage::new("a", move |s| {
                    g.wait();
                    if reverse {
                        std::thread::sleep(Duration::from_millis(4))
                    }
                    s.set("partial", 1)?;
                    Err(Error("branch".into()))
                }),
                Stage::new("b", move |s| {
                    gate.wait();
                    if !reverse {
                        std::thread::sleep(Duration::from_millis(4))
                    }
                    s.set("ok", true)
                }),
            ])
            .stage("join", |_| panic!("join ran"));
        let sink = MemorySink::default();
        let mut e = f.executor(Options::default().sink(sink.clone()));
        assert!(e.run().is_err());
        let r = e.snapshot().unwrap();
        assert_eq!(r.state["runs"]["a"]["partial"], 1);
        assert_eq!(r.state["runs"]["b"]["ok"], true);
        let entries = sink.entries();
        assert_eq!(entries.last().unwrap()["kind"], "closed");
        assert_eq!(entries.last().unwrap()["outcome"], "failed");
        assert!(StoredRecord::from_entries(&entries).complete());
        assert_eq!(r.state, r.record.replay()?);
    }
    Ok(())
}
#[test]
fn waiting_siblings_only_run_again_when_answered() -> Result<()> {
    for selected in [true, false] {
        let counter = Arc::new(AtomicUsize::new(0));
        let hits = counter.clone();
        let ask = |id: &'static str| {
            Stage::new(id, move |s| {
                let answer = s.interrupt(id)?;
                s.set("answer", answer)
            })
        };
        let stages = vec![
            ask("a"),
            ask("b"),
            Stage::new("done", move |s| {
                hits.fetch_add(1, Ordering::Relaxed);
                s.set("ok", true)
            }),
        ];
        let f = if selected {
            Flow::new().select(
                "choose",
                |_| Ok(vec!["a".into(), "done".into(), "b".into()]),
                stages,
            )
        } else {
            Flow::new().fork(stages)
        }
        .stage("join", |s| s.set("joined", true));
        let mut out = f.start(Options::default())?;
        for name in ["a", "b"] {
            let Outcome::Paused(p) = out else { panic!() };
            assert_eq!(p.pause_data, name);
            assert!(!p.state().unwrap().contains_key("joined"));
            out = f.resume(
                Checkpoint::load(&p.save()?)?,
                json!(name),
                Options::default(),
            )?;
        }
        let r = out.complete()?;
        assert_eq!(r.state["runs"]["a"]["answer"], "a");
        assert_eq!(r.state["runs"]["b"]["answer"], "b");
        assert_eq!(r.state, r.record.replay()?);
        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }
    Ok(())
}
#[test]
fn decision_resumes_without_rechoosing() -> Result<()> {
    let hits = Arc::new(AtomicUsize::new(0));
    let count = hits.clone();
    let f = Flow::new().decide(
        "pick",
        move |_| {
            count.fetch_add(1, Ordering::Relaxed);
            Ok("first".into())
        },
        vec![Stage::new("first", |s| {
            let v = s.interrupt("q")?;
            s.set("a", v)
        })],
    );
    let Outcome::Paused(p) = f.start(Options::default())? else {
        panic!()
    };
    let r = f.resume(p, json!(42), Options::default())?.complete()?;
    assert_eq!(r.state["a"], 42);
    assert_eq!(hits.load(Ordering::Relaxed), 1);
    Ok(())
}

#[test]
fn restored_interrupt_does_not_repeat_a_sent_effect() -> Result<()> {
    let count = Arc::new(AtomicUsize::new(0));
    let sends = count.clone();
    let f = Flow::new().stage("effect", move |s| {
        s.reconciled_call(
            "write",
            "operation-1",
            &Retry::new(1),
            |_| {
                sends.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
            |_, _| Ok(Effect::Unknown),
        )?;
        s.interrupt("confirm")?;
        Ok(())
    });
    let Outcome::Paused(p) = f.start(Options::default())? else {
        panic!()
    };
    let err = f
        .resume(
            Checkpoint::load(&p.save()?)?,
            json!(true),
            Options::default(),
        )
        .unwrap_err();
    assert_eq!(err.kind(), FailureKind::UnknownEffect);
    assert_eq!(count.load(Ordering::Relaxed), 1);
    Ok(())
}
#[test]
fn failed_mapper_cannot_settle_or_release_successor() -> Result<()> {
    for input in [true, false] {
        let map = if input {
            Mapping::default().input(|_| Err(Error("input mapper".into())))
        } else {
            Mapping::default().output(|_, s| {
                s.set("partial", 2)?;
                Err(Error("output mapper".into()))
            })
        };
        let f = Flow::new()
            .stage("seed", |s| s.set("n", 1))
            .subflow_with(
                "mount",
                Flow::new().stage("work", |s| s.set("x", 1)),
                map.settled(),
            )
            .stage("next", |_| panic!());
        let mut e = f.executor(Options::default());
        assert!(e.run().is_err());
        let r = e.snapshot().unwrap();
        assert_eq!(r.record.commit_log.len(), 1);
        assert!(!r.state.contains_key("partial"));
    }
    Ok(())
}
