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
        ("version", json!(3)),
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
        use std::sync::{Mutex, mpsc::channel};
        let (ready, start) = channel();
        let (release, held) = channel();
        let (report, late) = channel();
        let (held, start) = (Mutex::new(held), Mutex::new(start));
        let watchdog = Duration::from_secs(4);
        let mut stages = vec![
            Stage::new("a", move |s| {
                start.lock().unwrap().recv_timeout(watchdog).unwrap();
                s.set("partial", 1)?;
                Err(Error("branch".into()))
            }),
            Stage::new("b", move |s| {
                s.set("before", true)?;
                s.set_redacted("secret", "sensitive")?;
                ready.send(()).unwrap();
                let released = held.lock().unwrap().recv_timeout(watchdog).is_ok();
                let write = s.set("late", true);
                s.debug("late", Value::Null);
                let token = s.token(2);
                let reason = s.context().branch_stop().cloned();
                report.send((released, write, token, reason)).unwrap();
                Err(Error("second".into()))
            })
            .streaming("channel")
            .retry(Retry::new(3)),
        ];
        if reverse {
            stages.reverse()
        }
        let f = Flow::new()
            .fork(stages)
            .stage("join", |_| panic!("join ran"));
        let sink = MemorySink::default();
        let stream = Arc::new(AtomicUsize::default());
        let count = stream.clone();
        let mut e = f.executor(
            Options::default()
                .sink(sink.clone())
                .on_stream(move |_, _| {
                    count.fetch_add(1, Ordering::Relaxed);
                }),
        );
        assert_eq!(e.run().err().unwrap().0, "branch");
        let entries = sink.entries();
        let events = e.journal.events().len();
        let tokens = stream.load(Ordering::Relaxed);
        assert_eq!(tokens, 2, "each stream starts and ends once");
        release.send(()).unwrap();
        let (released, write, token, reason) = late.recv_timeout(watchdog).unwrap();
        assert!(released, "run waited for held sibling");
        assert_eq!(write.unwrap_err().kind(), FailureKind::BranchStopped);
        assert_eq!(token.unwrap_err().kind(), FailureKind::BranchStopped);
        assert!(reason.unwrap().0.contains("'a'"));
        assert!(!e.options.cancel.cancelled());
        assert!(
            e.failure
                .as_ref()
                .unwrap()
                .runtime_stage_id
                .starts_with("a#")
        );
        let r = e.snapshot().unwrap();
        assert_eq!(r.state["runs"]["a"]["partial"], 1);
        assert_eq!(
            r.state["runs"]["b"],
            json!({"before":true,"secret":"sensitive"})
        );
        assert!(!json!(entries).to_string().contains("sensitive"));
        assert_eq!(entries.last().unwrap()["kind"], "closed");
        assert_eq!(entries.last().unwrap()["outcome"], "failed");
        assert!(StoredRecord::from_entries(&entries).complete());
        assert_eq!(r.record.replay()?["runs"]["b"]["secret"], "REDACTED");
        assert_eq!(e.journal.events().len(), events);
        assert_eq!(tokens, stream.load(Ordering::Relaxed));
        assert_eq!(sink.entries(), entries);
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
        // v16 records the failure at the mount even when it writes nothing.
        // An empty entry is not a settlement or a successful exit.
        assert_eq!(r.record.commit_log.len(), 2);
        let failed = &r.record.commit_log[1];
        assert_eq!(failed.runtime_stage_id, "mount#1");
        assert!(failed.trace.is_empty() && failed.phase.is_none());
        assert_eq!(r.children.contains_key("mount"), !input);
        assert_eq!(r.state["n"], 1);
        assert_eq!(r.state, r.record.replay()?);
        assert!(!r.state.contains_key("partial"));
    }
    Ok(())
}

fn replay_answers(flow: &Flow, replies: &[Value]) -> Result<(Vec<Value>, Run)> {
    let mut outcome = flow.start(Options::default())?;
    let mut prompts = Vec::new();
    for reply in replies {
        let Outcome::Paused(checkpoint) = outcome else {
            panic!("completed before question {}", prompts.len())
        };
        prompts.push(checkpoint.pause_data.clone());
        let saved = Checkpoint::load(&checkpoint.save()?)?;
        outcome = flow.resume(saved, reply.clone(), Options::default())?;
    }
    let run = outcome.complete()?;
    assert_eq!(run.record.replay()?, run.state);
    Ok((prompts, run))
}
#[test]
fn skips_a_question_already_settled_in_state() -> Result<()> {
    let flow = Flow::new().stage("both", |s| {
        if !s.contains("name") {
            let name = s.interrupt(json!({"reason":"Name?"}))?;
            s.set("name", name)?;
        }
        let city = s.interrupt(json!({"reason":"City?"}))?;
        s.set("city", city)
    });
    for name in [json!("Ada"), Value::Null] {
        let (prompts, run) = replay_answers(&flow, &[name.clone(), json!("Pune")])?;
        assert_eq!(
            prompts,
            [json!({"reason":"Name?"}), json!({"reason":"City?"})]
        );
        assert_eq!(json!(run.state), json!({"name":name,"city":"Pune"}));
    }
    Ok(())
}
#[test]
fn one_question_in_a_loop_over_state_uses_each_answer_once() -> Result<()> {
    let flow = Flow::new().stage("collect", |s| {
        if !s.contains("items") {
            s.set("items", json!([]))?;
        }
        while s.read("items")?.as_array().unwrap().len() < 3 {
            let next = s.interrupt(json!({"reason":"Next?"}))?;
            s.append("items", vec![next])?;
        }
        Ok(())
    });
    let (prompts, run) = replay_answers(&flow, &[json!(1), Value::Null, json!(3)])?;
    assert_eq!(prompts, vec![json!({"reason":"Next?"}); 3]);
    assert_eq!(run.state["items"], json!([1, null, 3]));
    Ok(())
}
#[test]
fn a_new_answer_stops_replay_even_if_the_next_question_is_familiar() -> Result<()> {
    let flow = Flow::new().stage("collect", |s| {
        if !s.contains("items") {
            s.set("items", json!([]))?;
        }
        loop {
            let i = s.read("items")?.as_array().unwrap().len();
            if i == 4 {
                break;
            }
            let next = s.interrupt(["a", "b"][i % 2])?;
            s.append("items", vec![next])?;
        }
        Ok(())
    });
    let (prompts, run) = replay_answers(&flow, &[json!(1), json!(2), json!(3), json!(4)])?;
    assert_eq!(prompts, ["a", "b", "a", "b"]);
    assert_eq!(run.state["items"], json!([1, 2, 3, 4]));
    Ok(())
}
#[test]
fn an_id_never_takes_another_questions_answer() -> Result<()> {
    for named in [true, false] {
        let passes = AtomicUsize::new(0);
        let flow = Flow::new().stage("ask", move |s| {
            let pass = passes.fetch_add(1, Ordering::SeqCst);
            let b = if named {
                json!({"id":"b","reason":"Confirm?"})
            } else {
                json!({"reason":"Confirm?"})
            };
            if pass == 1 {
                s.interrupt(b.clone())?;
                panic!("wrong question took A");
            }
            let a = s.interrupt(
                json!({"id":"a","reason":if pass==0 {"Confirm?"} else {"New wording"}}),
            )?;
            s.set("a", a)?;
            let b = s.interrupt(b)?;
            s.set("b", b)
        });
        let (prompts, run) = replay_answers(&flow, &[json!("alpha"), json!("beta")])?;
        assert_eq!(prompts[0]["id"], "a");
        assert_eq!(prompts[1].get("id").is_some(), named);
        assert_eq!(json!(run.state), json!({"a":"alpha","b":"beta"}));
    }
    Ok(())
}
#[test]
fn retry_restarts_the_pass_with_unmodified_answers() -> Result<()> {
    let count = AtomicUsize::new(0);
    let flow = Flow::new().then(
        Stage::new("ask", move |s| {
            let mut first = s.interrupt(json!({"id":"a","reason":"Confirm?"}))?;
            assert_eq!(first["n"], 1);
            first["n"] = json!(99);
            let second = s.interrupt(json!({"id":"b","reason":"Confirm?"}))?;
            if count.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(Error("retry".into()));
            }
            s.set("result", second)
        })
        .retry(Retry::new(2)),
    );
    let (prompts, run) = replay_answers(&flow, &[json!({"n":1}), json!(false)])?;
    assert_eq!(prompts.len(), 2);
    assert_eq!(run.state["result"], false);
    Ok(())
}
#[test]
fn changing_anonymous_prompt_does_not_retain_ambiguous_answer() -> Result<()> {
    let passes = AtomicUsize::new(0);
    let flow = Flow::new().stage("ask", move |s| {
        let pass = passes.fetch_add(1, Ordering::SeqCst);
        let value = s.interrupt(["A", "B", "A"][pass])?;
        s.set("latest", value)?;
        if pass == 1 {
            s.interrupt("C")?;
        }
        Ok(())
    });
    let (prompts, run) = replay_answers(&flow, &[json!("first"), json!("second")])?;
    assert_eq!(prompts, ["A", "C"]);
    assert_eq!(run.state["latest"], "second");
    Ok(())
}
#[test]
fn equal_payloads_match_across_json_number_spelling_and_field_order() -> Result<()> {
    let passes = AtomicUsize::new(0);
    let flow = Flow::new().stage("ask", move |s| {
        let pass = passes.fetch_add(1, Ordering::SeqCst);
        let q = if pass < 2 {
            json!({"a":[1],"b":"second"})
        } else {
            json!({"b":"second","a":[1.0]})
        };
        let first = s.interrupt(q)?;
        let second = s.interrupt("done")?;
        s.set("pair", json!([first, second]))
    });
    let (_, run) = replay_answers(&flow, &[json!(4), json!(7)])?;
    assert_eq!(run.state["pair"], json!([4, 7]));
    Ok(())
}
