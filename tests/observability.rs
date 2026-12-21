use footprint_rs::*;
use serde_json::{Value, json};
use std::{
    sync::{Arc, Barrier},
    time::Duration,
};
fn capture() -> Capture {
    Capture {
        reads: Retention::Full,
        writes: Retention::Full,
        sources: 10,
        handoffs: true,
        evaluations: true,
        nested_reads: true,
    }
}
#[test]
fn served_views_mask_paths_patterns_and_aliases() -> Result<()> {
    let token = "unique-private-sample";
    let f = Flow::new()
        .stage("load", move |s| {
            s.set("profile", json!({"phone":token,"country":"IN"}))?;
            s.set("user_secret", token)?;
            s.emit("seen", json!({"profile":{"phone":token}}));
            s.debug("profile", json!({"phone":token}));
            Ok(())
        })
        .subflow(
            "child",
            Flow::new().stage("ok", |s| {
                s.read("contact.phone")?;
                Ok(())
            }),
            &[("contact", "profile")],
            &[("result", "contact")],
        );
    let mem = MemorySink::default();
    let mut e = f.executor(
        Options::default()
            .capture(capture())
            .redact("profile.phone")
            .redact("*_secret")
            .sink(mem.clone()),
    );
    let r = e.run()?.complete()?;
    assert_eq!(r.state["result"]["phone"], token);
    let snap = r.recorded_snapshot()?;
    assert_eq!(
        snap.subtree("child").unwrap().shared_state["contact"]["country"],
        "IN"
    );
    assert_eq!(r.manifest().len(), 2);
    for output in [
        snap.json()?,
        json!(mem.entries()).to_string(),
        json!(e.journal.events()).to_string(),
        json!(e.journal.narrative()).to_string(),
        json!(r.record.history("result", r.record.commit_log.len())?).to_string(),
    ] {
        assert!(!output.contains(token), "{output}")
    }
    Ok(())
}
#[test]
fn witness_and_policies_roundtrip() -> Result<()> {
    let hub = Hub::default();
    let j = Journal::default();
    assert!(hub.attach("journal", j.clone()));
    assert_eq!(hub.list(), ["journal"]);
    let f = Flow::new()
        .stage("start", |s| s.set("n", 0))
        .stage("step", |s| {
            let n = s.integer("n")?;
            s.metric("calls", json!(1));
            s.set("n", n + 1)
        })
        .repeat_until("again", "step", |s| Ok(s.integer("n")? == 5))
        .decide(
            "pick",
            |_| Ok("yes".into()),
            vec![
                Stage::new("yes", |_| Ok(())),
                Stage::new("no", |_| panic!()).writes(&["a"]),
            ],
        );
    let r = f.run_with(Options::default().capture(capture()).observe(hub.clone()))?;
    assert!(hub.detach("journal"));
    assert!(hub.list().is_empty());
    let w: Witness = serde_json::from_value(json!(j.witness())).unwrap();
    let q = w.quality();
    assert!(q.complete(), "{q:?}");
    assert!(!j.recent(4).quality().complete());
    assert_eq!(w.summary().metrics["calls"], 5.);
    let skip = j.skipped_writers("a");
    assert_eq!(w.skipped_at(&skip[0].runtime_stage_id, "a").len(), 1);
    assert!(w.skipped_at("pick#0", "a").is_empty());
    assert_eq!(r.record.history("n", 1)?.state["n"], 0);
    assert_eq!(
        r.record.history("n", r.record.commit_log.len())?.state["n"],
        5
    );
    for p in [
        Narrative::Ordinary,
        Narrative::Adaptive(2),
        Narrative::Milestones,
        Narrative::Progressive,
        Narrative::SeparateLoops,
        Narrative::SilentLoops,
        Narrative::RunLength,
        Narrative::Window(3),
    ] {
        let story = w.format_story(p, |e| e.kind.to_string());
        assert!(!story.lines.is_empty());
        assert_eq!(
            story.lines.len() + story.suppressed,
            w.story(Narrative::Ordinary).lines.len()
        );
    }
    assert_eq!(w.story(Narrative::Window(3)).lines.len(), 3);
    Ok(())
}
#[test]
fn nested_read_limits_and_provenance() -> Result<()> {
    let mut cap = capture();
    cap.sources = 1;
    let j = Journal::default();
    let r = Flow::new()
        .stage("seed", |s| s.set("box", json!({"n":1})))
        .stage("read", |s| {
            s.integer("box.n")?;
            s.set("x", 1)?;
            s.integer("box.n")?;
            s.get("other");
            s.set("y", 2)
        })
        .run_with(Options::default().capture(cap).observe(j.clone()))?;
    assert_eq!(j.of_kind(EventKind::Source).len(), 1);
    assert_eq!(j.of_kind(EventKind::Gap).len(), 1);
    assert!(!j.witness().quality().complete());
    assert_eq!(
        r.record.commit_log[1].trace[0].read_keys,
        ["box", "box\u{1f}n"]
    );
    assert_eq!(r.record.commit_log[1].trace[1].read_keys.len(), 3);
    Ok(())
}
fn event(n: usize) -> Event {
    Event {
        run_id: "a".into(),
        sequence: n,
        runtime_stage_id: "stage#1".into(),
        kind: EventKind::Debug,
        data: json!(n),
    }
}
#[test]
fn ordered_worker_loss_timeout_and_panic() -> Result<()> {
    let gate = Arc::new(Barrier::new(2));
    let g = gate.clone();
    let j = Journal::default();
    let out = j.clone();
    let worker = WorkerObserver::with_policy(2, Overflow::DropOldest, move |e: &Event| {
        if e.data == 0 {
            g.wait();
            g.wait();
        }
        out.observe(e)
    })?;
    worker.observe(&event(0));
    gate.wait();
    for n in 1..6 {
        worker.observe(&event(n))
    }
    assert!(worker.drain_timeout(Duration::from_millis(1)).is_err());
    gate.wait();
    worker.drain()?;
    assert_eq!(worker.stats().dropped, 3);
    assert_eq!(
        j.events()
            .iter()
            .map(|e| e.data.clone())
            .collect::<Vec<Value>>(),
        [json!(0), json!(4), json!(5)]
    );
    let sampled = WorkerObserver::with_policy(1, Overflow::Sample(2), |e: &Event| {
        if e.data == 0 {
            panic!("callback")
        }
    })?;
    for n in 0..6 {
        sampled.observe(&event(n))
    }
    assert!(sampled.drain().is_err());
    assert_eq!(sampled.stats().failed, 1);
    assert_eq!(sampled.stats().dropped, 3);
    assert_eq!(sampled.stats().delivered, 2);
    Ok(())
}

#[test]
fn link_child_attempt_and_reject_missing_history() -> Result<()> {
    let f = Flow::new()
        .then(Stage::new("start", |s| s.set("n", 1)).writes(&["n", "unused"]))
        .subflow(
            "sub",
            Flow::new().stage("work", |s| {
                let n = s.integer("input")?;
                let answer = s.call("double", &Retry::default(), |_| Ok(2 * n))?;
                s.set("x", answer)
            }),
            &[("input", "n")],
            &[("result", "x")],
        );
    let mut e = f.executor(Options::default().capture(capture()));
    let r = e.run()?.complete()?;
    let inspect = e.inspect(vec![])?;
    assert!(inspect.quality.complete(), "{:?}", inspect.quality);
    let w = inspect.evidence;
    let n = w.events.len() - 1;
    assert_eq!(w.writer_at("start#0", "n", n), WriterStatus::Observed);
    assert_eq!(
        w.writer_at("start#0", "unused", n),
        WriterStatus::DeclaredOnly
    );
    let answer = w.explain(&r, "result", r.record.commit_log.len())?;
    assert_eq!(answer.transfers.len(), 1);
    assert_eq!(answer.attempts.len(), 1);
    let mut broken = w.clone();
    broken.events.remove(3);
    assert!(!broken.quality().complete());
    assert_eq!(broken.writer_at("start#0", "n", n), WriterStatus::Unknown);
    assert!(
        !e.inspect(vec![Component::storage(
            "disk",
            &SinkStats::default(),
            false
        )])?
        .quality
        .complete()
    );
    assert_eq!(BranchSegment::parse("items~4").unwrap().index, 4);
    assert!(BranchSegment::parse("items~01").is_none());
    Ok(())
}

#[test]
fn unchanged_evidence_and_masking_across_pause() -> Result<()> {
    let marker = "sentinel-recovery";
    let f = Flow::new()
        .stage("seed", move |s| {
            s.set_redacted("private", marker)?;
            s.set("n", 1)
        })
        .pausable(
            "ask",
            |_| Ok(Some(json!("ok"))),
            move |s, _| {
                s.set("n", 1)?;
                s.delete("private")?;
                s.set("private", format!("{marker}2"))
            },
        );
    let j = Journal::default();
    let mem = MemorySink::default();
    let opts = Options::default()
        .observe(j.clone())
        .sink(mem.clone())
        .capture(capture());
    let Outcome::Paused(p) = f.start(opts.clone())? else {
        panic!()
    };
    let r = f
        .resume(Checkpoint::load(&p.save()?)?, json!(true), opts)?
        .complete()?;
    assert_eq!(r.state["private"], format!("{marker}2"));
    assert!(
        !json!([r.recorded_snapshot()?, j.events(), mem.entries()])
            .to_string()
            .contains(marker)
    );
    assert!(
        j.of_kind(EventKind::Eval)
            .iter()
            .any(|e| e.data["unchangedSet"] == "n")
    );
    assert!(StoredRecord::from_entries(&mem.entries()).complete());
    Ok(())
}

#[test]
fn control_links_and_writers_use_occurrence_and_commit_boundary() -> Result<()> {
    let f = Flow::new()
        .stage("start", |s| s.set("n", 0))
        .decide(
            "choose",
            |_| Ok("inc".into()),
            vec![
                Stage::new("inc", |s| {
                    let n = s.integer("n")?;
                    s.set("n", n + 1)
                })
                .writes(&["n"]),
                Stage::new("skip", |_| panic!()).writes(&["other"]),
            ],
        )
        .repeat_until("again", "choose", |s| Ok(s.integer("n")? == 2))
        .select(
            "route",
            |_| Ok(vec!["b".into(), "a".into(), "b".into(), "unknown".into()]),
            vec![
                Stage::new("a", |s| s.set("x", 1)).writes(&["x"]),
                Stage::new("b", |s| s.set("x", 2)),
                Stage::new("c", |_| panic!()).writes(&["x"]),
            ],
        )
        .stage("after", |_| Ok(()));
    let mut exec = f.executor(Options::default().capture(capture()));
    let run = exec.run()?.complete()?;
    let original = exec.journal.witness();
    let loaded: Witness = serde_json::from_value(json!(original)).unwrap();
    for w in [&original, &loaded] {
        assert!(w.quality().complete(), "{:?}", w.quality());
        let end = w.events.len() - 1;
        let links = w.explain(&run, "n", run.record.commit_log.len())?.controls;
        assert!(
            links
                .iter()
                .any(|link| link.source == "choose#4" && link.target == "inc#5")
        );
        assert_eq!(w.controls("inc#2")[0].source, "choose#1");
        assert_eq!(w.controls("choose#4")[0].source, "again#3");
        assert_eq!(w.controls("a#8")[0].source, "route#7");
        assert_eq!(w.controls("b#9")[0].source, "route#7");
        assert!(w.controls("after#10").is_empty());
        let before = w
            .at("a#8")
            .find(|e| e.kind == EventKind::Commit)
            .unwrap()
            .sequence
            - 1;
        assert_eq!(
            w.writer_at("a#8", "runs.a.x", before),
            WriterStatus::Unknown
        );
        assert_eq!(w.writer_at("a#8", "runs.a.x", end), WriterStatus::Observed);
        assert_eq!(
            w.writer_at("b#9", "runs.b.x", end),
            WriterStatus::Undeclared
        );
        assert_eq!(
            w.writer_at("route#7", "runs.c.x", end),
            WriterStatus::Skipped
        );
        assert_eq!(w.writer_at("choose#1", "other", end), WriterStatus::Skipped);
    }
    Ok(())
}
#[test]
fn read_sources_survive_child_pause_without_phantom_missing_occurrences() -> Result<()> {
    let f = Flow::new()
        .stage("seed", |s| s.set("obj", json!({"n":4})))
        .subflow(
            "child",
            Flow::new().stage("ask", |s| {
                let _ = s.read("v.n.missing");
                let n = s.integer("v.n")?;
                let _ = s.integer("v.n")?;
                let answer = s.interrupt("approve")?;
                s.set("out", if answer == true { n } else { 0 })
            }),
            &[("v", "obj")],
            &[("answer", "out")],
        );
    let j = Journal::default();
    let mut cap = capture();
    cap.reads = Retention::Summary;
    let opts = Options::default().capture(cap).observe(j.clone());
    let Outcome::Paused(p) = f.start(opts.clone())? else {
        panic!()
    };
    let r = f
        .resume(Checkpoint::load(&p.save()?)?, json!(true), opts)?
        .complete()?;
    assert_eq!(r.state["answer"], 4);
    let events = j.of_kind(EventKind::Source);
    let reads = events
        .iter()
        .filter(|e| e.runtime_stage_id.starts_with("child/ask#"))
        .collect::<Vec<_>>();
    assert_eq!(reads.len(), 4);
    for (i, event) in reads.iter().enumerate() {
        assert_eq!(event.data["key"], "v\u{1f}n");
        assert_eq!(event.data["occurrence"], 1 + i % 2);
    }
    assert!(
        j.of_kind(EventKind::Read)
            .iter()
            .any(|e| e.data["key"] == "v" && e.data["observation"]["type"] == "object")
    );
    Ok(())
}

#[test]
fn bounded_views_and_listener_snapshots_are_independent() -> Result<()> {
    let all = Journal::default();
    let last = Window::new(3);
    let none = Window::new(0);
    let worker = WorkerObserver::new(2, last.clone())?;
    let opts = Options::default()
        .capture(capture())
        .observe(all.clone())
        .observe(none.clone())
        .observe(worker.clone());
    let f = Flow::new().stage("value", |s| s.set("n", 1));
    f.run_with(opts.clone())?;
    let first = all.witness();
    f.run_with(opts)?;
    worker.drain()?;
    let stats = worker.stats();
    assert!(stats.peak > 0 && stats.peak <= 2);
    assert_eq!(stats.received, stats.delivered);
    let snapshot = last.snapshot();
    last.clear();
    assert!(last.snapshot().events.is_empty());
    assert_eq!(snapshot.omitted + 3, stats.received as usize);
    assert_eq!(none.snapshot().omitted, stats.received as usize);
    assert!(!snapshot.quality().complete());
    let id = &first.events[0].run_id;
    let one = all.witness().for_run(id);
    all.clear();
    assert!(all.events().is_empty());
    assert!(one.quality().complete());
    assert_eq!(one.events.len(), first.events.len());
    assert_eq!(one.view(Depth::Failures).count(), 0);
    assert!(one.view(Depth::Control).count() < one.view(Depth::All).count());
    Ok(())
}
