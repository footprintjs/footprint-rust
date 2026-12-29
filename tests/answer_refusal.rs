//! Public API checks for ownership of a refused answer.
use footprint_rs::*;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

fn waiting(out: Outcome) -> Checkpoint {
    let Outcome::Paused(save) = out else {
        panic!("expected an open question")
    };
    save
}

fn review(s: &mut Scope<'_>) -> Result<()> {
    let answer = s.interrupt(json!({"id":"review"}))?;
    if answer == "wrong" {
        return Err(s.refuse_answer("wrong_reviewer"));
    }
    s.set("approved", answer)
}

#[test]
fn wrong_reviewer_leaves_the_original_question_open() -> Result<()> {
    let flow = Flow::new().stage("ask", review);
    let mut e = flow.executor(Options::default());
    let save = waiting(e.run()?);
    let bytes = save.save()?;
    let error = e.resume(save, json!("wrong")).unwrap_err();
    assert_eq!(error.kind(), FailureKind::AnswerRefused);
    assert_eq!(error.0, "wrong_reviewer");
    let original = e.checkpoint().expect("refusal must keep the wait");
    assert_eq!(original.save()?, bytes);
    let run = e.resume(original.clone(), json!(false))?.complete()?;
    assert_eq!(run.state["approved"], false);
    Ok(())
}

#[test]
fn best_effort_cannot_swallow_a_refusal() -> Result<()> {
    let joins = Arc::new(AtomicUsize::new(0));
    let counter = joins.clone();
    let flow = Flow::new()
        .fork_with(
            vec![
                Stage::new("review", review),
                Stage::new("other", |s| s.set("done", true)),
            ],
            FailurePolicy::BestEffort,
        )
        .stage("join", move |_| {
            counter.fetch_add(1, SeqCst);
            Ok(())
        });
    let save = waiting(flow.start(Options::default())?);
    let bytes = save.save()?;
    let refused = flow.resume_saved(&bytes, json!("wrong"), Options::default());
    assert_eq!(joins.load(SeqCst), 0);
    assert_eq!(refused.unwrap_err().kind(), FailureKind::AnswerRefused);
    let run = flow
        .resume_saved(&bytes, Value::Null, Options::default())?
        .complete()?;
    assert_eq!(run.state["runs"]["review"]["approved"], Value::Null);
    assert_eq!(joins.load(SeqCst), 1);
    Ok(())
}

#[test]
fn swallowed_refusal_wins_over_retry_catch_and_later_questions() -> Result<()> {
    let n = Arc::new(AtomicUsize::new(0));
    let calls = n.clone();
    let flow = Flow::new()
        .then(
            Stage::new("ask", move |s| {
                let value = s.interrupt(json!({"id":"purchase"}))?;
                calls.fetch_add(1, SeqCst);
                if value == "wrong" {
                    s.set("partial", "uncommitted")?;
                    let _ = s.refuse_answer("first");
                    assert_eq!(s.refuse_answer("second").0, "first");
                    assert_eq!(
                        s.set("leak", true).unwrap_err().kind(),
                        FailureKind::AnswerRefused
                    );
                    assert_eq!(
                        s.interrupt("another").unwrap_err().kind(),
                        FailureKind::AnswerRefused
                    );
                    return Ok(());
                }
                s.set("approved", value)
            })
            .retry(Retry::new(3)),
        )
        .catch_error("problem")
        .stage("join", |s| s.set("joined", true));
    let save = waiting(flow.start(Options::default())?);
    let mut fresh = flow.executor(Options::default());
    let bytes = save.save()?;
    for expected in 1..=2 {
        let error = fresh
            .resume(Checkpoint::load(&bytes)?, json!("wrong"))
            .unwrap_err();
        assert_eq!(error.kind(), FailureKind::AnswerRefused);
        assert_eq!(error.0, "first");
        assert!(fresh.failure.is_none());
        assert!(fresh.snapshot().unwrap().state.is_empty());
        assert_eq!(fresh.checkpoint().unwrap().save()?, bytes);
        assert_eq!(n.load(SeqCst), expected);
    }
    let run = fresh.resume(save.clone(), Value::Null)?.complete()?;
    assert_eq!(json!(run.state), json!({"approved":null,"joined":true}));
    assert_eq!(run.record.replay()?, run.state);
    assert!(
        fresh
            .resume(save, json!(true))
            .unwrap_err()
            .0
            .contains("stale")
    );
    Ok(())
}

#[test]
fn earlier_questions_and_child_wait_revision_survive() -> Result<()> {
    let flow = Arc::new(Flow::new().stage("ask", |s| {
        let name = s.interrupt(json!({"id":"name"}))?;
        s.set("name", name)?;
        review(s)
    }));
    let registry = std::collections::BTreeMap::from([("child".to_owned(), flow.clone())]);
    let mut child = ChildSession::start("child", &flow, Options::default())?;
    let old = child.wait().unwrap();
    child.resume(&old, &registry, json!("Kai"), Options::default())?;
    let wait = child.wait().unwrap();
    assert_ne!(old, wait);
    let bytes = serde_json::to_vec(&child).unwrap();
    let mut restored: ChildSession = serde_json::from_slice(&bytes).unwrap();
    let err = restored
        .resume(&wait, &registry, json!("wrong"), Options::default())
        .unwrap_err();
    assert_eq!(err.kind(), FailureKind::AnswerRefused);
    assert!(!restored.failed());
    assert_eq!(restored.wait().as_ref(), Some(&wait));
    assert_eq!(serde_json::to_vec(&restored).unwrap(), bytes);
    restored.resume(&wait, &registry, json!(false), Options::default())?;
    assert_eq!(
        json!(restored.terminal().unwrap().state),
        json!({"name":"Kai","approved":false})
    );
    assert!(
        restored
            .resume(&wait, &registry, json!(true), Options::default())
            .is_err()
    );
    Ok(())
}

#[test]
fn ordinary_errors_and_forged_error_kinds_never_restore_a_wait() -> Result<()> {
    let first = Flow::new()
        .stage("plain", |s| Err(s.refuse_answer("ordinary")))
        .catch_error("caught")
        .run()?;
    assert_eq!(first.state["caught"]["message"], "ordinary");
    for kind in [FailureKind::Application, FailureKind::AnswerRefused] {
        let flow = Flow::new().pausable(
            "ask",
            |_| Ok(Some(json!("ask"))),
            move |_, _| Err(Error::new(kind, "ordinary")),
        );
        let mut e = flow.executor(Options::default());
        let save = waiting(e.run()?);
        assert!(e.resume(save.clone(), json!(false)).is_err());
        assert!(e.checkpoint().is_none());
        assert!(e.failure.is_some());
        assert!(e.resume(save, json!(true)).unwrap_err().0.contains("stale"));
    }
    Ok(())
}

#[test]
fn explicit_pause_decider_lazy_mount_and_async_callbacks_preserve_waits() -> Result<()> {
    let flows = [
        Flow::new().pausable(
            "ask",
            |_| Ok(Some(json!("review"))),
            |s, answer| {
                if answer == "wrong" {
                    return Err(s.refuse_answer("wrong_reviewer"));
                }
                s.set("approved", answer.clone())
            },
        ),
        Flow::new().decide(
            "pick",
            |_| Ok("ask".into()),
            vec![Stage::new("ask", review).catch_error("caught")],
        ),
        Flow::new()
            .lazy_subflow(
                "lazy",
                || Ok(Flow::new().stage("ask", review)),
                &[],
                &[("approved", "approved")],
            )
            .catch_error("caught"),
        Flow::new().then(Stage::new_async("ask", async |s| review(s))),
    ];
    for flow in flows {
        for recording in [false, true] {
            let opts = Options {
                recording,
                ..Default::default()
            };
            let mut e = flow.executor(opts);
            let p = waiting(e.run()?);
            assert_eq!(
                e.resume(p.clone(), json!("wrong")).unwrap_err().kind(),
                FailureKind::AnswerRefused
            );
            assert_eq!(e.checkpoint().unwrap().save()?, p.save()?);
            let r = e.resume(p, json!(true))?.complete()?;
            assert_eq!(json!(r.state), json!({"approved":true}));
        }
    }
    Ok(())
}

#[test]
fn fail_fast_item_does_not_publish_tentative_answers_on_refusal() -> Result<()> {
    for policy in [FailurePolicy::FailFast, FailurePolicy::BestEffort] {
        let finished = Arc::new(AtomicUsize::new(0));
        let calls = finished.clone();
        let flow = Flow::new()
            .stage("seed", |s| s.set("items", json!(["A", "B"])))
            .parallel_for_each("each", "items", "out", 2, policy, move |_, index| {
                let calls = calls.clone();
                Ok(Flow::new().stage("ask", move |s| {
                    if index == 1 {
                        calls.fetch_add(1, SeqCst);
                        return s.set("approved", true);
                    }
                    let answer = s.interrupt("review")?;
                    s.set("approved", answer.clone())?;
                    if answer == "private-value" {
                        return Err(s.refuse_answer("private-reason"));
                    }
                    Ok(())
                }))
            })
            .catch_error("caught");
        let sink = MemorySink::default();
        let mut e = flow.executor(Options::default().sink(sink.clone()));
        let save = waiting(e.run()?);
        let err = e.resume(save.clone(), json!("private-value")).unwrap_err();
        assert_eq!(err.kind(), FailureKind::AnswerRefused);
        assert_eq!(e.checkpoint().unwrap().save()?, save.save()?);
        let entries = sink.entries();
        assert!(
            !serde_json::to_string(&entries)
                .unwrap()
                .contains("private-")
        );
        let stored = StoredRecord::from_entries(&entries);
        assert!(stored.complete());
        assert_eq!(entries.last().unwrap()["outcome"], "paused");
        let run = e.resume(save, json!(false))?.complete()?;
        assert_eq!(run.state["out"][0]["approved"], false);
        assert_eq!(run.state["out"][1]["approved"], true);
        assert_eq!(finished.load(SeqCst), 1);
        assert_eq!(run.record.replay()?, run.state);
    }
    Ok(())
}

#[test]
fn first_refusal_drains_active_workers_and_skips_the_queue() -> Result<()> {
    use std::sync::{Mutex, mpsc::sync_channel};
    use std::time::Duration;
    for policy in [FailurePolicy::FailFast, FailurePolicy::BestEffort] {
        let (ready, wait) = sync_channel(1);
        let (go, release) = sync_channel(1);
        let wait = Mutex::new(wait);
        let release = Mutex::new(release);
        let finished = Arc::new(AtomicUsize::new(0));
        let queued = Arc::new(AtomicUsize::new(0));
        let done = finished.clone();
        let count = queued.clone();
        let f = Flow::new()
            .stage("ask", |s| {
                let _ = s.interrupt("q")?;
                Ok(())
            })
            .select_with(
                "pick",
                |_| Ok(vec!["first".into(), "second".into(), "third".into()]),
                vec![
                    Stage::new("first", move |s| {
                        wait.lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(5))
                            .unwrap();
                        let reason = s.refuse_answer("first");
                        go.send(()).unwrap();
                        Err(reason)
                    }),
                    Stage::new("second", move |s| {
                        ready.send(()).unwrap();
                        release
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(5))
                            .unwrap();
                        assert_eq!(s.refuse_answer("second").0, "first");
                        assert!(s.set("late", 1).is_err());
                        done.fetch_add(1, SeqCst);
                        Ok(())
                    }),
                    Stage::new("third", move |_| {
                        count.fetch_add(1, SeqCst);
                        Ok(())
                    }),
                ],
                policy,
            );
        let mut e = f.executor(Options {
            max_concurrency: 2,
            ..Default::default()
        });
        let p = waiting(e.run()?);
        let err = e.resume(p, json!(true)).unwrap_err();
        assert_eq!(err.kind(), FailureKind::AnswerRefused);
        assert_eq!(err.0, "first");
        assert_eq!(finished.load(SeqCst), 1);
        assert_eq!(queued.load(SeqCst), 0);
        assert!(e.checkpoint().is_some());
    }
    Ok(())
}

#[test]
fn independent_executors_share_no_refusal_state() -> Result<()> {
    let both = std::sync::Barrier::new(2);
    let f = Flow::new().stage("review", review);
    let cp = waiting(f.start(Options::default())?);
    std::thread::scope(|threads| {
        let resume = |answer: Value| {
            both.wait();
            f.resume(cp.clone(), answer, Options::default())
        };
        let rejected = threads.spawn(move || resume(json!("wrong")));
        let accepted = threads.spawn(move || resume(json!(true)));
        assert_eq!(
            rejected.join().unwrap().unwrap_err().kind(),
            FailureKind::AnswerRefused
        );
        assert_eq!(
            accepted.join().unwrap().unwrap().complete().unwrap().state["approved"],
            true
        );
    });
    Ok(())
}

#[test]
fn storage_failure_is_never_reported_as_an_invitation_to_retry() -> Result<()> {
    struct Broken;
    impl Sink for Broken {
        fn write(&self, _: &Value) -> Result<()> {
            Ok(())
        }
        fn flush(&self) -> Result<()> {
            Err(Error::new(FailureKind::Storage, "cannot flush"))
        }
    }
    let f = Flow::new().stage("ask", review);
    let cp = waiting(f.start(Options::default())?);
    let mut e = f.executor(Options::default().sink(Broken));
    assert_eq!(
        e.resume(cp, json!("wrong")).unwrap_err().kind(),
        FailureKind::Storage
    );
    assert!(e.checkpoint().is_none());
    assert!(e.failure.is_some());
    Ok(())
}

struct BrokenChild;
impl Sink for BrokenChild {
    fn write(&self, entry: &Value) -> Result<()> {
        if entry["kind"] == "closed"
            && entry["address"]["drillPath"]
                .as_array()
                .is_some_and(|path| !path.is_empty())
        {
            return Err(Error::new(FailureKind::Storage, "child close"));
        }
        Ok(())
    }
}

#[test]
fn a_failed_child_log_close_surfaces_even_under_recovery() -> Result<()> {
    let f = Flow::new()
        .subflow("mount", Flow::new().stage("review", review), &[], &[])
        .catch_error("problem");
    let cp = waiting(f.start(Options::default())?);
    let mut e = f.executor(Options::default().sink(BrokenChild));
    let err = e.resume(cp, json!("wrong")).unwrap_err();
    assert_eq!(err.kind(), FailureKind::Storage);
    assert!(e.failure.is_some());
    assert!(e.checkpoint().is_none());
    Ok(())
}

#[test]
fn a_failed_child_close_wins_over_a_later_refusal_in_best_effort() -> Result<()> {
    let joins = Arc::new(AtomicUsize::new(0));
    let counter = joins.clone();
    let child = Flow::new().stage("done", |_| Ok(()));
    let f = Flow::new()
        .stage("ask", |s| {
            let answer = s.interrupt("review")?;
            s.set("answer", answer)
        })
        .fork_with(
            vec![
                Stage::new("mount", move |s| {
                    s.mount("child", &child, &Mapping::default())?;
                    Err(Error("ordinary branch error".into()))
                }),
                Stage::new("review", |s| {
                    if s.read("answer")? == "wrong" {
                        return Err(s.refuse_answer("wrong_reviewer"));
                    }
                    Ok(())
                }),
            ],
            FailurePolicy::BestEffort,
        )
        .stage("join", move |_| {
            counter.fetch_add(1, SeqCst);
            Ok(())
        });
    // One worker guarantees the child closes before the reviewer starts.
    let options = Options {
        max_concurrency: 1,
        ..Default::default()
    };
    let cp = waiting(f.start(options.clone())?);

    // Without a refusal, best effort continues through the branch failure.
    let mut accepted = f.executor(options.clone().sink(BrokenChild));
    accepted.resume(cp.clone(), json!("right"))?.complete()?;
    assert_eq!(accepted.journal.of_kind(EventKind::BranchError).len(), 1);
    assert_eq!(joins.swap(0, SeqCst), 1);

    // An ordinary branch error does not prevent retrying a refused answer.
    let mut ordinary = f.executor(options.clone().sink(MemorySink::default()));
    let err = ordinary.resume(cp.clone(), json!("wrong")).unwrap_err();
    assert_eq!(err.kind(), FailureKind::AnswerRefused);
    assert_eq!(ordinary.checkpoint().unwrap().save()?, cp.save()?);
    assert_eq!(joins.load(SeqCst), 0);

    let mut rejected = f.executor(options.sink(BrokenChild));
    let err = rejected.resume(cp.clone(), json!("wrong")).unwrap_err();
    assert_eq!(joins.load(SeqCst), 0);
    assert_eq!(err.kind(), FailureKind::Storage);
    assert_eq!(err.0, "child close");
    assert!(rejected.failure.is_some());
    assert!(rejected.checkpoint().is_none());
    let retry = rejected.resume(cp, json!("right")).unwrap_err();
    assert!(retry.0.contains("stale"));
    Ok(())
}

#[test]
fn a_stopped_worker_cannot_invalidate_a_successfully_closed_log() -> Result<()> {
    use std::sync::{Mutex, mpsc::sync_channel};
    use std::time::Duration;
    let timeout = Duration::from_secs(5);
    let (ready, started) = sync_channel(1);
    let (go, release) = sync_channel(1);
    let (done, finished) = sync_channel(1);
    let started = Mutex::new(started);
    let release = Mutex::new(release);
    let finished = Mutex::new(finished);
    let child = Flow::new().stage("wait", move |_| {
        ready.send(()).unwrap();
        release.lock().unwrap().recv_timeout(timeout).unwrap();
        Ok(())
    });
    let group = Flow::new().fork_with(
        vec![
            Stage::new("worker", move |s| {
                let err = s.mount("child", &child, &Mapping::default()).unwrap_err();
                done.send(err.kind()).unwrap();
                Err(err)
            }),
            Stage::new("stop", move |_| {
                started.lock().unwrap().recv_timeout(timeout).unwrap();
                Err(Error("stop group".into()))
            }),
        ],
        FailurePolicy::FailFast,
    );
    let f = Flow::new().stage("ask", move |s| {
        let _ = s.interrupt("review")?;
        let err = s.mount("group", &group, &Mapping::default()).unwrap_err();
        assert_eq!(err.0, "stop group");
        // The coordinator has sealed the logs. The worker cannot close them again.
        go.send(()).unwrap();
        let kind = finished.lock().unwrap().recv_timeout(timeout).unwrap();
        assert_eq!(kind, FailureKind::BranchStopped);
        Err(s.refuse_answer("wrong_reviewer"))
    });
    let sink = MemorySink::default();
    let options = Options {
        max_concurrency: 2,
        ..Default::default()
    };
    let cp = waiting(f.start(options.clone())?);
    let mut e = f.executor(options.sink(sink.clone()));
    let err = e.resume(cp.clone(), json!("wrong")).unwrap_err();
    assert!(StoredRecord::from_entries(&sink.entries()).complete());
    assert_eq!(err.kind(), FailureKind::AnswerRefused);
    assert_eq!(e.checkpoint().unwrap().save()?, cp.save()?);
    Ok(())
}
