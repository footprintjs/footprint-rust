use footprint_rs::*;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
fn fields(v: Value) -> State {
    v.as_object().unwrap().clone()
}
#[test]
fn scope_layers_and_observation() -> Result<()> {
    for mode in [Protection::Off, Protection::Error, Protection::Warn] {
        let opts = Options {
            protection: mode,
            initial_state: fields(json!({"v":2})),
            ..Default::default()
        }
        .with_defaults(fields(json!({"v":1,"x":null})))
        .read_only(fields(json!({"locked":3})));
        let f = Flow::new().stage("stage", |s| {
            assert_eq!(s.keys(), ["locked", "v", "x"]);
            assert_eq!(s.peek("v").unwrap(), 2);
            assert!(s.contains("x"));
            assert!(s.get("missing").is_none());
            s.set("locked", 4)
        });
        let mut e = f.executor(opts);
        let result = e.run();
        assert_eq!(result.is_err(), mode == Protection::Error);
        assert_eq!(
            e.journal.of_kind(EventKind::Warning).len(),
            usize::from(mode == Protection::Warn)
        );
        if let Ok(o) = result {
            let r = o.complete()?;
            assert_eq!(r.record.commit_log[0].trace[0].read_keys, ["missing"]);
            assert_eq!(r.record.replay()?, r.state)
        }
    }
    Ok(())
}
#[test]
fn nested_retry_cannot_resend_unknown_effect() -> Result<()> {
    for reconcile_error in [false, true] {
        let sent = Arc::new(AtomicUsize::new(0));
        let called = sent.clone();
        let f = Flow::new().then(
            Stage::new("send", move |s| {
                s.reconciled_call(
                    "charge",
                    "payment-1",
                    &Retry::new(4),
                    |_| {
                        called.fetch_add(1, Ordering::Relaxed);
                        Err(Error("offline".into()))
                    },
                    |_, _| {
                        if reconcile_error {
                            Err(Error("unreachable".into()))
                        } else {
                            Ok(Effect::Unknown)
                        }
                    },
                )
            })
            .retry(Retry::new(4)),
        );
        assert_eq!(f.run().unwrap_err().kind(), FailureKind::UnknownEffect);
        assert_eq!(sent.load(Ordering::Relaxed), 1);
    }
    Ok(())
}
#[test]
fn retry_delay_filter_budget_and_declared_failure() -> Result<()> {
    let j = Journal::default();
    let retry = Retry::new(3)
        .computed(Duration::from_millis(2), |_, _| Ok(Duration::ZERO))
        .jitter(Duration::from_millis(1));
    let r = attempt(
        "fetch",
        &retry,
        Options::default().observe(j.clone()),
        |ctx| {
            ctx.remote_request("abc");
            if ctx.attempt().number == 1 {
                Err(Error::throttled(Duration::from_millis(2)))
            } else {
                Ok(12)
            }
        },
    )?;
    assert_eq!(r, 12);
    assert_eq!(j.of_kind(EventKind::Retry)[0].data["delayMs"], 2);
    assert_eq!(
        j.of_kind(EventKind::Attempt)[0].data["category"],
        "throttled"
    );
    let e = attempt::<()>(
        "fetch",
        &retry,
        Options::default().timeout(Duration::from_millis(100)),
        |_| Err(Error::throttled(Duration::from_secs(3))),
    )
    .unwrap_err();
    assert_eq!(e.kind(), FailureKind::Deadline);
    let failure = Flow::new().then(
        Stage::new("stop", |s| {
            s.set("bad", 1)?;
            Err(s.declare_failure("no", &["bad"]))
        })
        .retry(Retry::new(3)),
    );
    let mut e = failure.executor(Options::default());
    assert_eq!(e.run().unwrap_err().kind(), FailureKind::Declared);
    assert_eq!(e.journal.of_kind(EventKind::Attempt).len(), 1);
    assert!(e.snapshot().unwrap().state.is_empty());
    Ok(())
}
#[test]
fn wait_without_repeating_prior_attempt() -> Result<()> {
    for wait in [
        Wait::Pause(Duration::from_millis(14)),
        Wait::Sleep(Duration::ZERO),
    ] {
        let f = Flow::new().retry_loop("send", "receipt", 3, wait, |_, n| {
            Ok(if n == 1 {
                Trial::Again
            } else {
                Trial::Done(json!(n))
            })
        });
        let out = match f.start(Options::default())? {
            Outcome::Paused(p) => {
                assert_eq!(p.pause_data["delayMs"], 14);
                f.resume(
                    Checkpoint::load(&p.save()?)?,
                    Value::Null,
                    Options::default(),
                )?
            }
            o => o,
        };
        let r = out.complete()?;
        assert_eq!(r.state["receipt"], 2);
        assert_eq!(r.record.replay()?, r.state)
    }
    Ok(())
}
#[test]
fn dynamic_graph_and_nested_lists() -> Result<()> {
    let child = |_: &mut Scope<'_>| {
        Ok(Flow::new().stage("work", |s| s.set("box", json!({"a":{"b":[1,2]}}))))
    };
    let f = Flow::new()
        .stage("start", |s| {
            s.set("box", json!({"a":{"b":[1],"text":"kept"}}))
        })
        .dynamic_subflow("nested", child, Mapping::fields(&[], &[("box", "box")]));
    let mut e = f.executor(Options::default());
    let r = e.run()?.complete()?;
    assert_eq!(r.state["box"], json!({"a":{"b":[1,2],"text":"kept"}}));
    assert_eq!(
        e.journal
            .of_kind(EventKind::Structure)
            .iter()
            .filter(|e| e.runtime_stage_id.starts_with("nested"))
            .count(),
        1
    );
    Ok(())
}
#[test]
fn typed_selection_stream_and_bounded_concurrency() -> Result<()> {
    let current = AtomicUsize::new(0);
    let peak = AtomicUsize::new(0);
    let j = Journal::default();
    let c = Chart::<usize>::new()
        .select_many("selected", 96, |_, i| i % 2 == 0, |x, i| Ok(x + i))
        .map_items("processed", |_, v| {
            let n = current.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(n, Ordering::SeqCst);
            std::thread::sleep(Duration::from_micros(200));
            current.fetch_sub(1, Ordering::SeqCst);
            Ok(v * 2)
        })
        .streaming("emit", |v, emit| {
            for n in &v {
                emit(json!(n))?
            }
            Ok(v)
        });
    let out = c.run_with(
        1,
        Options {
            max_concurrency: 3,
            ..Default::default()
        }
        .observe(j.clone()),
    )?;
    assert_eq!(out.output, (0..48).map(|i| 4 * i + 2).collect::<Vec<_>>());
    assert!((1..=3).contains(&peak.load(Ordering::SeqCst)));
    assert_eq!(j.of_kind(EventKind::StreamToken).len(), 48);
    assert_eq!(out.run.state, out.run.record.replay()?);
    Ok(())
}
#[test]
fn repeated_placements_keep_distinct_addresses() -> Result<()> {
    let mem = MemorySink::default();
    let f = Flow::new()
        .stage("seed", |s| s.set("v", 0))
        .subflow(
            "inc",
            Flow::new().stage("seed", |s| {
                let n = s.integer("start")?;
                s.set("out", n + 1)
            }),
            &[("start", "v")],
            &[("v", "out")],
        )
        .repeat_until("test", "inc", |s| Ok(s.integer("v")? == 3));
    let r = f.run_with(Options::default().sink(mem.clone()))?;
    assert_eq!(r.children.len(), 3);
    let store = StoredRecord::from_entries(&mem.entries());
    assert_eq!(store.logs.len(), 4);
    assert!(store.complete());
    assert_eq!(r.record.replay()?, r.state);
    Ok(())
}

#[test]
fn retry_report_matches_decision_and_budget() -> Result<()> {
    let j = Journal::default();
    let t = Duration::from_millis(5);
    let policy = Retry::new(3).exponential(t, Duration::from_millis(12));
    assert_eq!(policy.delay(3), Duration::from_millis(12));
    let _ = attempt::<()>(
        "fetch",
        &policy,
        Options::default()
            .timeout(Duration::from_millis(100))
            .observe(j.clone()),
        |_| Err(Error::throttled(Duration::from_secs(1))),
    );
    let report = j.witness();
    let attempts = report.attempts("fetch");
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].data["reason"], "insufficient-time");
    assert_eq!(attempts[0].data["decision"]["chosen"], "stop");
    let f = Flow::new().retry_loop("charge", "receipt", 3, Wait::Sleep(t), |_, _| {
        Ok(Trial::Again)
    });
    let a = BudgetAssumptions::default().retry_loop("charge", 3, Duration::from_millis(10), t);
    assert_eq!(f.estimate(&a).worst_case_ms, Some(45));
    Ok(())
}

#[test]
fn mapped_array_depth_is_independent_of_commit_encoding() -> Result<()> {
    for encoding in [Encoding::Full, Encoding::Delta] {
        for mode in [None, Some(ArrayMerge::Concat), Some(ArrayMerge::Replace)] {
            let mut mapping = Mapping::default().output(|_, _| {
                Ok(State::from_iter([
                    ("top".into(), json!([2])),
                    (
                        "box".into(),
                        json!({"a":[2],"inner":{"a":[2],"deep":{"a":[2]}}}),
                    ),
                ]))
            });
            if let Some(policy) = mode {
                mapping = mapping.arrays(policy);
            }
            let f=Flow::new().stage("seed",|s|{
                s.set("top",json!([1]))?;
                s.set("box",json!({"a":[1],"kept":1,"inner":{"a":[1],"kept":2,"deep":{"a":[1],"lost":3}}}))
            }).subflow_with("child",Flow::new().stage("work",|s|s.set("ok",true)),mapping);
            let run = f.run_with(Options::default().encoding(encoding))?;
            assert_eq!(
                run.state["top"],
                if mode == Some(ArrayMerge::Replace) {
                    json!([2])
                } else {
                    json!([1, 2])
                }
            );
            assert_eq!(
                run.state["box"],
                json!({"a":[1,2],"kept":1,"inner":{"a":[2],"kept":2,"deep":{"a":[2]}}})
            );
            assert_eq!(run.record.replay()?, run.state);
        }
    }
    Ok(())
}
