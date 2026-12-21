use footprint_rs::{Error, Flow, Stage, Verb};
use serde_json::{Value, json};
use std::sync::{Arc, Barrier};

#[test]
fn reusing_a_flow_resets_the_state_and_ids() {
    let flow = Flow::new()
        .stage("seed", |s| s.set("n", 2))
        .stage("next", |s| {
            let value = s.integer("n")?;
            s.set("n", value + 1)?;
            s.set("n", value + 2)
        });
    for _ in 0..2 {
        let run = flow.run().unwrap();
        assert_eq!(run.state["n"], 4);
        let commit = &run.record.commit_log[1];
        assert_eq!(commit.runtime_stage_id, "next#1");
        assert_eq!(commit.trace.len(), 1);
        assert_eq!(commit.overwrite["n"], 4);
    }
}

#[test]
fn delete_hides_pending_value_and_keeps_null_distinct() {
    let run = Flow::new()
        .stage("seed", |s| s.set("k", 1))
        .stage("clear", |s| {
            s.delete("k")?;
            assert!(s.read("k").is_err());
            s.set("present", Value::Null)
        })
        .run()
        .unwrap();
    assert!(!run.state.contains_key("k"));
    assert!(run.state["present"].is_null());
    assert_eq!(run.record.commit_log[1].trace[0].verb, Verb::Delete);
}

#[test]
fn concurrent_branches_read_the_parent_and_keep_their_writes_private() {
    let gate = Arc::new(Barrier::new(2));
    let make = |name: &str, offset: i64| {
        let gate = Arc::clone(&gate);
        Stage::new(name, move |s| {
            let n = s.integer("n")?;
            s.set("n", n + offset)?;
            gate.wait();
            assert_eq!(s.integer("n")?, n + offset);
            Ok(())
        })
    };
    let run = Flow::new()
        .stage("seed", |s| s.set("n", 40))
        .fork(vec![make("one", 1), make("two", 2)])
        .stage("join", |s| {
            let sum = s.integer("runs.one.n")? + s.integer("runs.two.n")?;
            s.set("sum", sum)
        })
        .run()
        .unwrap();
    assert_eq!(run.state["n"], 40);
    assert_eq!(run.state["sum"], 83);
    assert_eq!(
        run.record.commit_log.last().unwrap().runtime_stage_id,
        "join#3"
    );
}

#[test]
fn a_read_only_fork_does_not_invent_state() {
    let run = Flow::new()
        .fork(vec![
            Stage::new("a", |_| Ok(())),
            Stage::new("b", |_| Ok(())),
        ])
        .run()
        .unwrap();
    assert!(run.state.is_empty());
    assert_eq!(run.record.commit_log.len(), 4);
}

#[test]
fn a_failed_branch_prevents_the_join() {
    let error = Flow::new()
        .fork(vec![
            Stage::new("bad", |_| Err(Error("failure".into()))),
            Stage::new("ok", |s| s.set("n", 2)),
        ])
        .stage("join", |_| panic!("a failed fork cannot join"))
        .run()
        .unwrap_err();
    assert_eq!(error.0, "failure");
}

#[test]
fn limits_stop_nonterminating_loops() {
    let flow = Flow::new()
        .stage("step", |_| Ok(()))
        .repeat_until("check", "step", |_| Ok(false));
    assert!(
        flow.run_with_limit(4)
            .unwrap_err()
            .0
            .contains("stage limit")
    );
}

#[test]
fn invalid_targets_and_duplicate_ids_fail_before_execution() {
    let bad = Flow::new()
        .stage("start", |_| panic!())
        .repeat_until("check", "unknown", |_| Ok(true));
    assert!(bad.run().is_err());
    let duplicate = Flow::new()
        .stage("start", |_| panic!())
        .stage("start", |_| Ok(()));
    assert!(duplicate.run().is_err());
}

#[test]
fn wrong_types_and_missing_branches_return_errors() {
    assert!(
        Flow::new()
            .stage("seed", |s| s.set("x", 0))
            .stage("append", |s| s.append("x", vec![json!(1)]))
            .run()
            .is_err()
    );
    assert!(
        Flow::new()
            .decide(
                "route",
                |_| Ok("missing".into()),
                vec![Stage::new("ok", |_| Ok(()))]
            )
            .run()
            .is_err()
    );
}
