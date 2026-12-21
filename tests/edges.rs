use footprint_rs::*;
use serde_json::json;
use std::{
    sync::{Arc, Barrier},
    time::Duration,
};
#[test]
fn literal_keys_zero_and_exact_integers() -> Result<()> {
    let r = Flow::new()
        .stage("seed", |s| {
            for name in ["a.b", "c/d", "phone number", "🌱"] {
                s.set(name, 1)?;
                assert_eq!(s.get(name).unwrap(), 1)
            }
            s.set("max", 9_007_199_254_740_991u64)?;
            s.set("zero", -0.0)
        })
        .stage("next", |s| {
            s.set("zero", 0)?;
            s.delete("a.b")?;
            s.set("a.b", 2)
        })
        .run()?;
    assert_eq!(r.state["zero"], 0);
    assert_eq!(r.record.commit_log[1].trace.len(), 1);
    assert_eq!(r.record.last_writer_segments(&["a.b"]), Some("next#1"));
    assert_eq!(r.state, r.record.replay()?);
    assert!(
        Flow::new()
            .stage("bad", |s| s.set("x\u{1f}y", 0))
            .run()
            .is_err()
    );
    Ok(())
}
#[test]
fn lazy_loader_error_limits_and_local_breaks() -> Result<()> {
    let f = Flow::new().lazy_subflow("load", || Err(Error("resolver".into())), &[], &[]);
    assert_eq!(f.run().unwrap_err().0, "resolver");
    let child = Flow::new()
        .stage("first", |s| {
            s.break_flow("child done");
            s.set("x", 1)
        })
        .stage("skip", |_| panic!());
    let f = Flow::new()
        .subflow("child", child, &[], &[("y", "x")])
        .fork(vec![Stage::new("a", |s| {
            s.break_flow("only this branch");
            s.set("done", true)
        })])
        .stage("join", |s| s.set("joined", true));
    assert!(
        f.run_with(Options {
            max_depth: 0,
            ..Default::default()
        })
        .is_err()
    );
    assert!(f.run_with_limit(3).is_err());
    assert_eq!(f.run_with_limit(4)?.state["joined"], true);
    let r = f.run_with(Options {
        recording: false,
        ..Default::default()
    })?;
    assert_eq!(r.children["child"].state["x"], 1);
    Ok(())
}
#[test]
fn checked_filters_and_slow_send() -> Result<()> {
    let e = attempt::<()>(
        "load",
        &Retry::new(2).try_retry_if(|_| Err(Error::new(FailureKind::Policy, "filter"))),
        Options::default(),
        |_| Err(Error("failed".into())),
    )
    .unwrap_err();
    assert_eq!(e.kind(), FailureKind::Policy);
    let f = Flow::new().stage("send", |s| {
        let v = s.reconciled_call(
            "post",
            "one",
            &Retry::new(2).timeout(Duration::from_millis(1)),
            |_| {
                std::thread::sleep(Duration::from_millis(6));
                Ok(1)
            },
            |_, err| {
                assert_eq!(err.kind(), FailureKind::Deadline);
                Ok(Effect::Applied(2))
            },
        )?;
        s.set("out", v)
    });
    assert_eq!(f.run()?.state["out"], 2);
    Ok(())
}
#[test]
fn cancellation_during_stream_suppresses_late_tokens_and_commits() -> Result<()> {
    let start = Arc::new(Barrier::new(2));
    let g = start.clone();
    let cancel = Cancellation::default();
    let token = cancel.clone();
    let f = Flow::new().streaming("talk", "answer", move |s| {
        s.token("one")?;
        s.set("late", 42)?;
        g.wait();
        g.wait();
        s.emit("late", json!(1));
        s.token("late")
    });
    let j = Journal::default();
    let output = std::thread::scope(|scope| {
        scope.spawn(move || {
            start.wait();
            token.cancel();
            start.wait();
        });
        f.run_with(
            Options {
                cancel,
                ..Default::default()
            }
            .observe(j.clone()),
        )
    });
    assert_eq!(output.unwrap_err().kind(), FailureKind::Cancelled);
    assert!(j.of_kind(EventKind::Commit).is_empty());
    assert!(j.of_kind(EventKind::Emit).is_empty());
    for kind in [
        EventKind::StreamStart,
        EventKind::StreamToken,
        EventKind::StreamEnd,
    ] {
        assert_eq!(j.of_kind(kind).len(), 1)
    }
    Ok(())
}
#[test]
fn real_io_and_pending_future_obey_deadlines() -> Result<()> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    let f = Flow::new()
        .stage_async("read", async move |s| {
            let bytes = std::fs::read(&path).map_err(|e| Error(e.to_string()))?;
            s.set("bytes", bytes.len())
        })
        .stage_async("pending", async |_| std::future::pending().await);
    let mut e = f.executor(Options::default().timeout(Duration::from_millis(40)));
    assert_eq!(e.run().unwrap_err().kind(), FailureKind::Deadline);
    assert!(e.snapshot().unwrap().state["bytes"].as_u64().unwrap() > 0);
    Ok(())
}
#[test]
fn isolated_host_callbacks_and_native_validators() -> Result<()> {
    let f = Flow::new()
        .streaming("a", "first", |s| s.token("token"))
        .streaming("b", "second", |s| s.token("other"));
    let j = Journal::default();
    f.run_with(
        Options::default()
            .on_stream(|_, token| {
                if matches!(token, Stream::Token(_)) {
                    panic!("observer")
                }
            })
            .observe(j.clone()),
    )?;
    assert_eq!(j.of_kind(EventKind::Warning).len(), 2);
    let schema =
        json!({"type":"object","properties":{"v":{"type":"array","items":{"type":"integer"}}}});
    validate_schema(&schema, &json!({}))?;
    assert!(
        validate_schema(&schema, &json!({"v":[1,"bad"]}))
            .unwrap_err()
            .0
            .contains("$.v[1]")
    );
    assert!(validate_schema(&json!({"pattern":"re"}), &json!("re")).is_err());
    Ok(())
}
#[test]
fn identical_flow_is_reusable_across_threads_and_after_failure() -> Result<()> {
    let f = Flow::new().stage("seed", |s| {
        let answer = s.args()["x"].clone();
        if answer.is_null() {
            return Err(Error("missing input".into()));
        }
        s.set("answer", answer)
    });
    let mut e = f.executor(Options::default());
    assert!(e.run().is_err());
    e.options.input = json!({"x":1});
    e.run()?;
    assert!(e.failure.is_none());
    std::thread::scope(|scope| {
        let handles = (0..8)
            .map(|i| {
                let flow = &f;
                scope.spawn(move || {
                    let j = Journal::default();
                    let r = flow
                        .run_with(Options::default().input(json!({"x":i})).observe(j.clone()))
                        .unwrap();
                    assert_eq!(r.state["answer"], i);
                    j.events()[0].run_id.clone()
                })
            })
            .collect::<Vec<_>>();
        let ids = handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(ids.len(), 8)
    });
    Ok(())
}

#[test]
fn typed_edges_and_delayed_work_are_bounded() -> Result<()> {
    let c = Chart::<u32>::new().repeat_until("tick", |n| Ok(n + 1), |_| false);
    let opts = Options {
        max_iterations: 1,
        max_stages: 4,
        ..Options::reference_defaults()
    };
    assert_eq!(c.run_with(0, opts).unwrap_err().kind(), FailureKind::Limit);
    let f = Arc::new(Flow::new().stage("one", |s| s.set("a", 1)));
    let mut group = DetachedGroup::default();
    let delayed = group.start_after(Duration::from_secs(1), f.clone(), Options::default())?;
    group.cancel(&delayed);
    assert_eq!(
        group.join(&delayed).unwrap_err().kind(),
        FailureKind::Cancelled
    );
    let win = Window::new(3);
    let batch = group.batch((0..2).map(|_| (f.clone(), Options::default().observe(win.clone()))));
    for id in batch {
        assert_eq!(group.join(&id?)?.state["a"], 1)
    }
    let snapshot = win.snapshot();
    assert_eq!(snapshot.events.len(), 3);
    assert!(snapshot.omitted > 0);
    assert!(!snapshot.quality().complete());
    win.clear();
    assert_eq!(win.snapshot().omitted, 0);
    Ok(())
}
