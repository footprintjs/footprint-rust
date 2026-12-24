//! Small independent controls for the real-data benchmark. No local files.
#[path = "../examples/support/workloads.rs"]
mod bench;

use bench::{Case, Family, MODES, Mode, choose_workers, replay_limit};
use footprint_rs::{
    Options, Outcome, Result,
    strategy::{ExecutionPlan, WorkloadInfo},
};
use std::sync::Arc;

fn fixture(n: usize) -> Case {
    let mut info = WorkloadInfo::new("contrast-v1", n);
    info.bytes_per_item = Some(4);
    Case {
        family: Family::Image,
        info,
        rows: Arc::new(vec![vec![1, 25, 22, 60]; n]),
        expected: [1, 3, 65, 2].map(|v| v * n as u64),
    }
}

#[test]
fn workload_controls_match_independent_counts_and_replay() -> Result<()> {
    for (family, row, counts) in [
        (Family::Image, vec![1, 25, 22, 60], [1, 3, 65, 2]),
        (
            Family::Json,
            r#"{"members":{"x":{},"y":{}},"required":["y"],"documentation":"é"}"#
                .as_bytes()
                .to_vec(),
            [1, 2, 1, 2],
        ),
        (
            Family::Words,
            b"Tree\nabcdefghijkl\nEnd".to_vec(),
            [3, 1, 2, 6],
        ),
        (Family::Docs, b"{\"a\":{}}\n".to_vec(), [1, 1, 2, 2]),
    ] {
        let mut case = fixture(251);
        case.family = family;
        case.info.bytes_per_item = Some(row.len());
        case.rows = Arc::new(vec![row; 251]);
        case.expected = counts.map(|c| c * 251);
        for mode in MODES {
            let trial = case.prepare(mode)?;
            assert_eq!(trial.pilot_ns.is_some(), matches!(mode, Mode::Candidate));
            let sample = case.measure(&trial)?;
            assert_eq!(
                sample.saves,
                usize::from(matches!(mode, Mode::Batch1 | Mode::Batch4))
            );
            assert_eq!(sample.written > 0, sample.saves > 0);
        }
    }
    Ok(())
}

#[test]
fn pilot_and_replay_limits_use_opposite_sides_of_boundaries() {
    assert_eq!(choose_workers(10, 499_999), 1);
    assert_eq!(choose_workers(10, 500_000), 4);
    assert_eq!(choose_workers(1600, 9_999), 1);
    assert_eq!(choose_workers(1600, 10_000), 4);
    assert_eq!(replay_limit(100, 0), 250);
    assert_eq!(replay_limit(100, 10_000_001), 9);
    assert_eq!(replay_limit(100, 150_000_000), 1);
}

#[test]
fn skipping_the_count_trigger_keeps_byte_and_replay_bounds() -> Result<()> {
    let mut case = fixture(1001);
    assert_eq!(
        case.prepare(Mode::Auto4)?.plan,
        Some(ExecutionPlan::Batched(250))
    );
    assert_eq!(
        case.prepare(Mode::Candidate)?.plan,
        Some(ExecutionPlan::Direct)
    );
    case.info.bytes_per_item = Some(1 << 20);
    assert_eq!(
        case.prepare(Mode::Candidate)?.plan,
        Some(ExecutionPlan::Batched(64))
    );
    case.info.max_replay = Some(18);
    assert_eq!(
        case.prepare(Mode::Candidate)?.plan,
        Some(ExecutionPlan::Batched(18))
    );
    case.info.bytes_per_item = Some(65 << 20);
    assert!(case.prepare(Mode::Candidate).is_err());
    Ok(())
}

#[test]
fn recovery_rejects_a_different_plan_then_replays_with_the_original() -> Result<()> {
    let mut case = fixture(13);
    case.info.max_replay = Some(replay_limit(13, 2_500_000));
    let original = case.prepare(Mode::Candidate)?;
    let Outcome::Paused(cp) = original.flow.as_ref().unwrap().start(Options::default())? else {
        panic!("expected save");
    };
    assert_eq!(cp.pause_data["next"], 5);
    let bytes = cp.save()?;
    case.info.max_replay = Some(2);
    let changed = case.prepare(Mode::Candidate)?;
    assert!(
        changed
            .flow
            .unwrap()
            .resume_saved(&bytes, cp.pause_data.clone(), Options::default())
            .is_err()
    );
    case.info.max_replay = Some(5);
    let rebuilt = case.prepare(Mode::Candidate)?;
    let mut result =
        rebuilt
            .flow
            .as_ref()
            .unwrap()
            .resume_saved(&bytes, cp.pause_data, Options::default())?;
    let Outcome::Paused(second) = result else {
        panic!("expected second save");
    };
    assert_eq!(second.pause_data["next"], 10);
    result = rebuilt.flow.unwrap().resume_saved(
        &second.save()?,
        second.pause_data,
        Options::default(),
    )?;
    let run = result.complete()?;
    assert_eq!(run.record.replay()?, run.state);
    assert_eq!(run.state["counts"], serde_json::json!(case.expected));
    Ok(())
}

#[test]
fn malformed_input_fails_serial_and_parallel_computation() {
    let rows = vec![b"{}".to_vec(), b"oops".to_vec(), b"{}".to_vec()];
    for workers in [1, 4] {
        assert!(Family::Json.compute(&rows, workers).is_err());
    }
}
