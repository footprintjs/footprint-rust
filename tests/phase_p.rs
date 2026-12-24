//! Exercise the public selector and recovery boundary as an application.
use footprint_rs::{
    Checkpoint, Context, Encoding, Error, FailureKind, Flow, Mapping, Options, Outcome, Result,
    Run,
    strategy::{
        CheckpointStore, Execution, ExecutionAdapter, ExecutionPlan, ExecutionStrategy, FileStore,
        MemoryStore, WorkloadInfo,
    },
};
use serde_json::json;
use std::{
    fs,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};

fn workload(group: Execution, n: usize) -> Result<Flow> {
    Flow::new()
        .stage("load", |s| s.set("items", json!([])))
        .execution(group)
        .workload("score", WorkloadInfo::new("images-v1", n), |s, r| {
            s.append("items", r.map(|i| json!(i)).collect())
        })
}
fn paused(out: Outcome) -> Checkpoint {
    let Outcome::Paused(cp) = out else {
        panic!("missing progress")
    };
    cp
}
fn finish(
    flow: &Flow,
    options: Options,
    store: &mut impl CheckpointStore,
) -> Result<(Run, Vec<usize>)> {
    let mut boundaries = vec![];
    let mut next = flow.start(options.clone())?;
    while let Outcome::Paused(cp) = next {
        store.save(&cp)?;
        let restored = store.load()?.unwrap();
        assert_eq!(restored.save()?, cp.save()?);
        boundaries.push(cp.pause_data["next"].as_u64().unwrap() as usize);
        next = flow.resume(restored, cp.pause_data, options.clone())?;
    }
    Ok((next.complete()?, boundaries))
}

#[test]
fn automatic_selection_uses_size_cost_and_replay_limits() -> Result<()> {
    use ExecutionPlan::{Batched, Direct};
    let mut info = WorkloadInfo::new("input", 1000);
    let policy = Execution::auto();
    assert_eq!(policy.select(&info)?, Direct);
    info.items = 1001;
    assert_eq!(policy.select(&info)?, Batched(250));
    info.items = 100;
    info.expensive = true;
    assert_eq!(policy.select(&info)?, Batched(250));
    info.expensive = false;
    info.bytes_per_item = Some(2 << 20);
    assert_eq!(policy.select(&info)?, Batched(32));
    info.max_replay = Some(7);
    assert_eq!(policy.select(&info)?, Batched(7));
    assert!(Execution::direct().select(&info).is_err());
    assert!(
        Execution::custom(|_: &WorkloadInfo| Ok(Batched(8)))
            .select(&info)
            .is_err()
    );
    assert_eq!(
        Execution::auto().max_memory_mb(5).select(&info)?,
        Batched(2)
    );
    Ok(())
}

#[test]
fn threshold_is_inclusive_and_configuration_is_checked() -> Result<()> {
    let policy = Execution::auto().batch_threshold(4).batch_size(2);
    let mut info = WorkloadInfo::new("v1", 4);
    assert_eq!(policy.select(&info)?, ExecutionPlan::Direct);
    info.items = 5;
    assert_eq!(policy.select(&info)?, ExecutionPlan::Batched(2));
    for config in [
        Execution::batched(0),
        Execution::auto().batch_size(0),
        Execution::auto().batch_threshold(0),
        Execution::auto().max_memory_mb(1),
    ] {
        assert_eq!(
            config.select(&info).unwrap_err().kind(),
            FailureKind::Invalid
        );
    }
    info.bytes_per_item = Some((1 << 20) + 1);
    for cap in [0, 1, usize::MAX] {
        assert!(Execution::auto().max_memory_mb(cap).select(&info).is_err());
    }
    info.bytes_per_item = Some(1 << 20);
    assert_eq!(
        Execution::auto().max_memory_mb(1).select(&info)?,
        ExecutionPlan::Batched(1)
    );
    info.bytes_per_item = Some(0);
    assert!(policy.select(&info).is_err());
    assert!(policy.select(&WorkloadInfo::new("", 0)).is_err());
    Ok(())
}

#[test]
fn empty_input_skips_body_and_large_limits_do_not_overflow() -> Result<()> {
    let run = Flow::new()
        .execution(Execution::auto())
        .workload("empty", WorkloadInfo::new("v1", 0), |_, _| panic!("empty"))?
        .stage("next", |s| s.set("ok", true))
        .run_with(Options::default())?;
    assert_eq!(run.state["ok"], true);
    assert_eq!(
        workload(Execution::batched(usize::MAX), 3)?
            .run_with(Options::default())?
            .state["items"],
        json!([0, 1, 2])
    );
    let flow = Flow::new()
        .execution(Execution::batched(usize::MAX - 1))
        .workload("huge", WorkloadInfo::new("v", usize::MAX), |s, r| {
            s.set("end", r.end.to_string())
        })?;
    let (run, stops) = finish(&flow, Options::default(), &mut MemoryStore::default())?;
    assert_eq!(stops, [usize::MAX - 1]);
    assert_eq!(run.state["end"], usize::MAX.to_string());
    Ok(())
}

#[test]
fn direct_and_batched_match_on_the_last_partial_range() -> Result<()> {
    for encoding in [Encoding::Delta, Encoding::Full] {
        for recording in [true, false] {
            let opts = Options {
                recording,
                encoding,
                ..Options::default()
            };
            let control = workload(Execution::direct(), 7)?.run_with(opts.clone())?;
            let (run, stops) = finish(
                &workload(Execution::batched(3), 7)?,
                opts,
                &mut MemoryStore::default(),
            )?;
            assert_eq!(stops, [3, 6]);
            assert_eq!(run.state, control.state);
            assert_eq!(run.state["items"], json!([0, 1, 2, 3, 4, 5, 6]));
            if recording {
                assert_eq!(run.record.replay()?, run.state);
            } else {
                assert!(run.record.commit_log.is_empty());
            }
        }
    }
    Ok(())
}

struct Choice(Arc<AtomicUsize>);
impl ExecutionStrategy for Choice {
    fn select(&self, info: &WorkloadInfo) -> Result<ExecutionPlan> {
        self.0.fetch_add(1, SeqCst);
        Ok(if info.items > 3 {
            ExecutionPlan::Custom {
                adapter: "bounded-v1".into(),
                size: 3,
            }
        } else {
            ExecutionPlan::Direct
        })
    }
}

struct Bounded(Arc<AtomicUsize>);
impl ExecutionAdapter for Bounded {
    fn id(&self) -> &str {
        "bounded-v1"
    }
    fn execute(
        &self,
        ctx: &Context,
        r: Range<usize>,
        work: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        ctx.check()?;
        assert!(r.len() <= 3);
        self.0.fetch_add(1, SeqCst);
        work()
    }
}

#[test]
fn custom_adapter_wraps_the_same_body_and_selection_runs_once() -> Result<()> {
    let choices = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let config = Execution::custom(Choice(choices.clone())).adapter(Bounded(calls.clone()));
    let flow = workload(config, 8)?;
    for _ in 0..2 {
        let (run, stops) = finish(&flow, Options::default(), &mut MemoryStore::default())?;
        assert_eq!(stops, [3, 6]);
        assert_eq!(run.state["items"], json!([0, 1, 2, 3, 4, 5, 6, 7]));
    }
    assert_eq!(choices.load(SeqCst), 1);
    assert_eq!(calls.load(SeqCst), 6);
    assert!(workload(Execution::custom(Choice(choices)), 9).is_err());
    Ok(())
}

struct Bad(&'static str);
impl ExecutionAdapter for Bad {
    fn id(&self) -> &str {
        "bad-v1"
    }
    fn execute(
        &self,
        _: &Context,
        _: Range<usize>,
        work: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        if self.0 != "skip" {
            let _ = work();
        }
        if self.0 == "double" {
            let _ = work();
        }
        if self.0 == "late" {
            return Err(Error("adapter failed".into()));
        }
        Ok(())
    }
}

#[test]
fn adapter_cannot_skip_duplicate_or_hide_failed_work() -> Result<()> {
    for action in ["skip", "double", "swallow", "late"] {
        let policy = Execution::custom(|_: &WorkloadInfo| {
            Ok(ExecutionPlan::Custom {
                adapter: "bad-v1".into(),
                size: 1,
            })
        })
        .adapter(Bad(action));
        let calls = Arc::new(AtomicUsize::new(0));
        let copy = calls.clone();
        let flow = Flow::new().execution(policy).workload(
            "test",
            WorkloadInfo::new("x", 2),
            move |s, _| {
                copy.fetch_add(1, SeqCst);
                s.set("value", 1)?;
                if action == "swallow" {
                    return Err(Error("failed".into()));
                }
                Ok(())
            },
        )?;
        let mut exec = flow.executor(Options::default());
        assert!(exec.run().is_err());
        assert!(exec.failure.unwrap().run.state.is_empty());
        assert_eq!(calls.load(SeqCst), usize::from(action != "skip"));
    }
    Ok(())
}

#[test]
fn changed_plan_is_rejected_before_any_more_work() -> Result<()> {
    let flow = workload(Execution::auto().batch_threshold(2).batch_size(3), 8)?;
    let cp = paused(flow.start(Options::default())?);
    assert_eq!(cp.pause_data["plan"], json!({"batched":3}));
    let ack = cp.pause_data.clone();
    for (size, n, version) in [
        (2, 8, "images-v1"),
        (3, 9, "images-v1"),
        (3, 8, "replacement"),
    ] {
        let changed = Flow::new()
            .stage("load", |_| panic!("load repeated"))
            .execution(Execution::batched(size))
            .workload("score", WorkloadInfo::new(version, n), |_, _| {
                panic!("must reject first")
            })?;
        let e = changed
            .resume(cp.clone(), ack.clone(), Options::default())
            .unwrap_err();
        assert!(e.0.contains("chart mismatch"));
    }
    assert!(
        flow.resume(cp.clone(), json!(true), Options::default())
            .is_err()
    );
    let same = workload(Execution::batched(3), 8)?;
    let next = paused(same.resume(cp, ack, Options::default())?);
    assert_eq!(next.state().unwrap()["items"], json!([0, 1, 2, 3, 4, 5]));
    Ok(())
}

#[test]
fn mounted_workload_keeps_parent_question_separate() -> Result<()> {
    let parent = Flow::new()
        .subflow_with(
            "child",
            workload(Execution::batched(2), 3)?,
            Mapping::fields(&[], &[("result", "items")]),
        )
        .pausable(
            "approve",
            |_| Ok(Some(json!("continue?"))),
            |s, a| s.set("ok", a.clone()),
        );
    let p = paused(parent.start(Options::default())?);
    assert_eq!(p.paused_stage_id, "child/score");
    let ack = p.pause_data.clone();
    let q = paused(parent.resume_saved(&p.save()?, ack, Options::default())?);
    assert_eq!(q.paused_stage_id, "approve");
    let run = parent
        .resume(q, json!(false), Options::default())?
        .complete()?;
    assert_eq!(run.state["result"], json!([0, 1, 2]));
    assert_eq!(run.state["ok"], false);
    assert_eq!(run.record.replay()?, run.state);
    let child = run.subflow("child").unwrap();
    assert_eq!(child.record.replay()?, child.state);
    Ok(())
}

#[test]
fn failed_group_can_retry_from_the_last_store_without_repeating_completed_items() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let copy = calls.clone();
    let flow = Flow::new().execution(Execution::batched(2)).workload(
        "count",
        WorkloadInfo::new("id", 4),
        move |s, r| {
            let call = copy.fetch_add(1, SeqCst);
            assert_eq!(r.start, if call == 0 { 0 } else { 2 });
            s.set("total", r.end)?;
            if call == 1 {
                return Err(Error("worker lost".into()));
            }
            Ok(())
        },
    )?;
    let mut store = MemoryStore::default();
    let cp = paused(flow.start(Options::default())?);
    store.save(&cp)?;
    let mut exec = flow.executor(Options::default());
    assert!(exec.resume(cp.clone(), cp.pause_data.clone()).is_err());
    assert_eq!(exec.failure.unwrap().run.state["total"], 2);
    let saved = store.load()?.unwrap();
    assert_eq!(
        flow.resume(saved, cp.pause_data, Options::default())?
            .complete()?
            .state["total"],
        4
    );
    assert_eq!(calls.load(SeqCst), 3);
    Ok(())
}

#[test]
fn cancellation_and_stage_limits_stop_the_next_group() -> Result<()> {
    let flow = workload(Execution::batched(2), 5)?;
    let options = Options {
        max_stages: 2,
        ..Options::default()
    };
    let cp = paused(flow.start(options.clone())?);
    let err = flow.resume(cp.clone(), cp.pause_data, options).unwrap_err();
    assert!(err.0.contains("stage limit"));
    let options = Options::default();
    let cp = paused(flow.start(options.clone())?);
    options.cancel.cancel();
    assert_eq!(
        flow.resume(cp.clone(), cp.pause_data, options)
            .unwrap_err()
            .kind(),
        FailureKind::Cancelled
    );
    Ok(())
}

#[test]
fn memory_and_file_stores_refuse_damaged_replacement() -> Result<()> {
    let dir = std::env::temp_dir().join(format!(
        "footprint-p-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&dir).unwrap();
    let path = dir.join("progress");
    let expected = paused(workload(Execution::batched(2), 7)?.start(Options::default())?);
    let mut bad = expected.clone();
    bad.pause_data["next"] = json!(5);
    let mut disk = FileStore::new(&path);
    let mut memory = MemoryStore::default();
    for store in [&mut disk as &mut dyn CheckpointStore, &mut memory] {
        assert!(store.load()?.is_none());
        store.save(&expected)?;
        assert!(store.save(&bad).is_err());
        assert_eq!(store.load()?.unwrap().save()?, expected.save()?);
    }
    let other = paused(workload(Execution::batched(3), 7)?.start(Options::default())?);
    disk.save(&other)?;
    assert_eq!(
        FileStore::new(&path).load()?.unwrap().save()?,
        other.save()?
    );
    fs::write(&path, b"{").unwrap();
    assert!(disk.load().is_err());
    fs::remove_file(&path).unwrap();
    let err = FileStore::new(&dir).save(&expected).unwrap_err();
    assert_eq!(err.kind(), FailureKind::Storage);
    fs::remove_dir(&dir).unwrap();
    Ok(())
}
