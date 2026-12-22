use footprint_rs::*;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc::{Receiver, Sender, channel},
    },
    time::Duration,
};

const WATCHDOG: Duration = Duration::from_secs(4);

// No timer decides which branch wins. A timeout only fails a broken test.
struct Gate {
    ready: Sender<()>,
    started: Mutex<Receiver<()>>,
    held: Mutex<Receiver<()>>,
    done: Sender<FailureKind>,
    calls: AtomicUsize,
}
fn gate() -> (Arc<Gate>, Sender<()>, Receiver<FailureKind>) {
    let (ready, started) = channel();
    let (release, held) = channel();
    let (done, result) = channel();
    (
        Arc::new(Gate {
            ready,
            started: Mutex::new(started),
            held: Mutex::new(held),
            done,
            calls: AtomicUsize::new(0),
        }),
        release,
        result,
    )
}
impl Gate {
    fn wait(&self, s: &mut Scope<'_>) -> Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        s.set("before", 42)?;
        self.ready.send(()).unwrap();
        self.held
            .lock()
            .unwrap()
            .recv_timeout(WATCHDOG)
            .expect("run waited on blocked work");
        let error = s.set("late", true).unwrap_err();
        self.done.send(error.kind()).unwrap();
        Err(error)
    }
    fn fail(&self, s: &mut Scope<'_>) -> Result<()> {
        self.started.lock().unwrap().recv_timeout(WATCHDOG).unwrap();
        s.set("partial", 1)?;
        Err(Error("first".into()))
    }
}
fn options(sink: &MemorySink) -> Options {
    Options {
        max_concurrency: 2,
        ..Options::default()
    }
    .sink(sink.clone())
}
fn sealed(entries: &[Value]) {
    let stored = StoredRecord::from_entries(entries);
    assert!(stored.complete(), "{stored:?}");
    assert_eq!(entries.last().unwrap()["kind"], "closed");
    assert_eq!(entries.last().unwrap()["address"]["drillPath"], json!([]));
    assert_eq!(entries.last().unwrap()["outcome"], "failed");
    assert_eq!(
        entries.iter().filter(|e| e["kind"] == "closed").count(),
        stored.logs.len()
    );
}

#[test]
fn selector_stops_queued_work_and_keeps_the_original_failure() {
    let (g, release, done) = gate();
    let (a, b, c) = (g.clone(), g.clone(), g.clone());
    let f = Flow::new()
        .select_with(
            "pick",
            |_| Ok(vec!["slow".into(), "bad".into(), "queued".into()]),
            vec![
                Stage::new("slow", move |s| a.wait(s)).retry(Retry::new(5)),
                Stage::new("bad", move |s| b.fail(s)),
                Stage::new("queued", move |_| {
                    c.calls.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }),
            ],
            FailurePolicy::FailFast,
        )
        .stage("join", |_| panic!());
    let sink = MemorySink::default();
    let mut ex = f.executor(Options {
        failure_policy: FailurePolicy::BestEffort,
        ..options(&sink)
    });
    assert_eq!(ex.run().err().unwrap().0, "first");
    assert_eq!(ex.failure.as_ref().unwrap().runtime_stage_id, "bad#2");
    assert_eq!(
        ex.snapshot().unwrap().state["runs"],
        json!({"slow":{"before":42},"bad":{"partial":1}})
    );
    let entries = sink.entries();
    sealed(&entries);
    release.send(()).unwrap();
    assert_eq!(
        done.recv_timeout(WATCHDOG).unwrap(),
        FailureKind::BranchStopped
    );
    assert_eq!(g.calls.load(Ordering::Relaxed), 1);
    assert!(!json!(entries).to_string().contains("queued#"));
    assert_eq!(sink.entries(), entries);
}

#[test]
fn nested_mount_inherits_stop_even_with_best_effort_children() {
    for policy in [FailurePolicy::FailFast, FailurePolicy::BestEffort] {
        let (g, release, done) = gate();
        let (a, b) = (g.clone(), g.clone());
        let (finished, exit) = channel();
        let flow = Flow::new().fork(vec![
            Stage::new("outer", move |s| {
                let a = a.clone();
                let child = Flow::new()
                    .fork_with(vec![Stage::new("inner", move |s| a.wait(s))], policy)
                    .stage("next", |_| panic!("successor ran"));
                let mapping = Mapping::default().output(|_, _| panic!("mapper ran"));
                let result = s.mount("dynamic", &child, &mapping);
                finished
                    .send(result.as_ref().err().map(Error::kind))
                    .unwrap();
                result
            }),
            Stage::new("bad", move |s| b.fail(s)),
        ]);
        let sink = MemorySink::default();
        let mut ex = flow.executor(options(&sink));
        assert_eq!(ex.run().err().unwrap().0, "first");
        let entries = sink.entries();
        sealed(&entries);
        assert_eq!(StoredRecord::from_entries(&entries).logs.len(), 2);
        release.send(()).unwrap();
        assert_eq!(
            done.recv_timeout(WATCHDOG).unwrap(),
            FailureKind::BranchStopped
        );
        assert_eq!(
            exit.recv_timeout(WATCHDOG).unwrap(),
            Some(FailureKind::BranchStopped)
        );
        assert_eq!(sink.entries(), entries);
    }
}

#[test]
fn failed_item_closes_child_prefixes_before_parent_and_skips_projection() -> Result<()> {
    let (g, release, done) = gate();
    let workers = g.clone();
    let flow = Flow::new()
        .stage("seed", |s| s.set("items", json!([1, 2, 3])))
        .parallel_for_each(
            "fan",
            "items",
            "output",
            3,
            FailurePolicy::FailFast,
            move |_, i| {
                let g = workers.clone();
                Ok(Flow::new()
                    .stage("work", move |s| match i {
                        0 => g.wait(s),
                        1 => g.fail(s),
                        _ => panic!("queued item ran"),
                    })
                    .stage("next", |_| panic!("next item stage ran")))
            },
        )
        .item_output("fan", |_, _| panic!("mapped a failed item"));
    let sink = MemorySink::default();
    let mut ex = flow.executor(options(&sink));
    assert_eq!(ex.run().err().unwrap().0, "first");
    assert_eq!(
        ex.failure.as_ref().unwrap().runtime_stage_id,
        "fan~1/work#5"
    );
    let r = ex.snapshot().unwrap();
    assert!(!r.state.contains_key("output"));
    assert_eq!(
        r.record.commit_log.last().unwrap().runtime_stage_id,
        "fan#1"
    );
    assert_eq!(r.state, r.record.replay()?);
    assert_eq!(r.children.len(), 2);
    assert_eq!(r.children["fan~0"].state["before"], 42);
    assert_eq!(r.children["fan~1"].state["partial"], 1);
    let entries = sink.entries();
    sealed(&entries);
    let stored = StoredRecord::from_entries(&entries);
    assert_eq!(stored.logs.len(), 3);
    for child in r.children.values() {
        let address = child.placement.as_ref().unwrap();
        let log = stored
            .logs
            .iter()
            .find(|(a, _)| a.drill_path == [address.clone()])
            .unwrap()
            .1;
        assert_eq!(log.outcome.as_deref(), Some("failed"));
        assert_eq!(child.state, log.record.replay()?);
    }
    release.send(()).unwrap();
    assert_eq!(
        done.recv_timeout(WATCHDOG).unwrap(),
        FailureKind::BranchStopped
    );
    assert_eq!(sink.entries(), entries);
    Ok(())
}

#[test]
fn a_pause_is_not_a_failure_and_a_failed_group_drops_the_question() {
    for fail in [true, false] {
        let chart = Flow::new().fork(vec![
            Stage::new("ask", |s| {
                s.interrupt("ok")?;
                Ok(())
            }),
            Stage::new("peer", move |s| {
                s.set("seen", true)?;
                if fail {
                    Err(Error("failed".into()))
                } else {
                    Ok(())
                }
            }),
        ]);
        let mut ex = chart.executor(Options {
            max_concurrency: 1,
            ..Default::default()
        });
        assert_eq!(ex.run().is_err(), fail);
        assert_eq!(ex.checkpoint().is_some(), !fail);
        assert_eq!(ex.snapshot().unwrap().state["runs"]["peer"]["seen"], true);
        assert_eq!(ex.journal.of_kind(EventKind::Pause).is_empty(), fail);
    }
}

#[test]
fn cancellation_releases_a_blocked_worker_without_starting_another() {
    let (g, release, done) = gate();
    let sink = MemorySink::default();
    let opts = Options {
        max_concurrency: 1,
        ..options(&sink)
    };
    let token = opts.cancel.clone();
    let a = g.clone();
    let f = Flow::new().fork(vec![
        Stage::new("blocked", move |s| a.wait(s)),
        Stage::new("queued", |_| panic!("queued work started")),
    ]);
    let cancel = std::thread::spawn(move || {
        g.started.lock().unwrap().recv_timeout(WATCHDOG).unwrap();
        token.cancel();
    });
    assert_eq!(f.run_with(opts).unwrap_err().kind(), FailureKind::Cancelled);
    cancel.join().unwrap();
    let entries = sink.entries();
    sealed(&entries);
    release.send(()).unwrap();
    assert_eq!(done.recv_timeout(WATCHDOG).unwrap(), FailureKind::Cancelled);
    assert_eq!(sink.entries(), entries);
}

#[test]
fn stopped_retry_does_not_leak_an_abandoned_attempt() {
    let (retry, seen) = channel();
    let seen = Mutex::new(seen);
    let chart = Flow::new().fork(vec![
        Stage::new("transient", |s| {
            s.set("abandoned", 1)?;
            Err(Error("retry me".into()))
        })
        .retry(Retry::new(2).backoff(Duration::from_secs(10))),
        Stage::new("bad", move |_| {
            seen.lock().unwrap().recv_timeout(WATCHDOG).unwrap();
            Err(Error("boom".into()))
        }),
    ]);
    let sink = MemorySink::default();
    let mut ex = chart.executor(options(&sink).observe(move |e: &Event| {
        if e.kind == EventKind::Retry {
            retry.send(()).unwrap();
        }
    }));
    assert_eq!(ex.run().err().unwrap().0, "boom");
    assert_eq!(ex.journal.of_kind(EventKind::Retry).len(), 1);
    assert!(!json!(sink.entries()).to_string().contains("abandoned"));
    sealed(&sink.entries());
}

#[test]
fn inner_failure_only_stops_its_own_group() -> Result<()> {
    let (g, release, done) = gate();
    let (a, b) = (g.clone(), g.clone());
    let chart = Flow::new()
        .fork_with(
            vec![
                Stage::new("outer", move |s| {
                    let (a, b) = (a.clone(), b.clone());
                    let child = Flow::new().fork(vec![
                        Stage::new("slow", move |s| a.wait(s)),
                        Stage::new("bad", move |s| b.fail(s)),
                    ]);
                    assert_eq!(
                        s.mount("inner", &child, &Mapping::default()).unwrap_err().0,
                        "first"
                    );
                    s.context().check()?;
                    s.set("handled", true)
                }),
                Stage::new("sibling", |s| s.set("ok", true)),
            ],
            FailurePolicy::BestEffort,
        )
        .stage("join", |s| s.set("joined", true));
    let sink = MemorySink::default();
    let run = chart.run_with(options(&sink))?;
    let entries = sink.entries();
    release.send(()).unwrap();
    assert_eq!(
        done.recv_timeout(WATCHDOG).unwrap(),
        FailureKind::BranchStopped
    );
    assert_eq!(
        run.state["runs"],
        json!({"outer":{"handled":true},"sibling":{"ok":true}})
    );
    assert_eq!(run.state["joined"], true);
    assert!(StoredRecord::from_entries(&entries).complete());
    assert_eq!(sink.entries(), entries);
    Ok(())
}

#[test]
fn an_already_finished_branch_keeps_its_result_and_its_signal() -> Result<()> {
    let (send, saved) = channel();
    let flow = Flow::new().fork(vec![
        Stage::new("finished", move |s| {
            s.set("answer", 42)?;
            send.send(s.context().clone()).unwrap();
            Ok(())
        }),
        Stage::new("bad", |_| Err(Error("boom".into()))),
        Stage::new("queued", |_| panic!("queued branch ran")),
    ]);
    let sink = MemorySink::default();
    let mut ex = flow.executor(Options {
        max_concurrency: 1,
        ..options(&sink)
    });
    assert_eq!(ex.run().err().unwrap().0, "boom");
    let ctx = saved.recv_timeout(WATCHDOG).unwrap();
    ctx.check()?;
    let r = ex.snapshot().unwrap();
    assert_eq!(r.state["runs"], json!({"finished":{"answer":42}}));
    assert_eq!(r.state, r.record.replay()?);
    assert_eq!(ex.journal.of_kind(EventKind::StageStart).len(), 2);
    sealed(&sink.entries());
    Ok(())
}
