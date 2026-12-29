//! End-to-end coverage for pending mapper edits and long linear checkpoints.
use footprint_rs::{
    Checkpoint, Encoding, FailurePolicy, Flow, Mapping, Options, Outcome, Result, State,
};
use serde_json::{Value, json};

fn paused(out: Outcome) -> Checkpoint {
    let Outcome::Paused(cp) = out else {
        panic!("expected a pause")
    };
    cp
}

fn approval(f: Flow) -> Flow {
    f.pausable(
        "approval",
        |_| Ok(Some(json!("continue"))),
        |s, a| s.set("approved", a.clone()),
    )
}

fn sequence(n: usize) -> Flow {
    let mut f = Flow::new();
    for i in 0..n {
        f = f.stage(format!("step{i}"), move |s| s.set("n", i + 1));
    }
    f
}

fn parent() -> Flow {
    parent_edit(false)
}

fn parent_edit(merge: bool) -> Flow {
    Flow::new()
        .stage("old", |s| {
            s.set("gone", 5)?;
            s.set("keep", 3)
        })
        .subflow_with(
            "child",
            approval(Flow::new()),
            Mapping::default().input(move |s| {
                if merge {
                    s.merge("keep", Value::Null)?;
                } else {
                    s.set("keep", Value::Null)?;
                }
                s.delete("gone")?;
                s.set("literal", json!({"set":null,"delete":true}))?;
                Ok(State::new())
            }),
        )
}

#[test]
fn saved_mapper_edits_keep_null_delete_and_user_objects_distinct() -> Result<()> {
    for recording in [true, false] {
        for encoding in [Encoding::Full, Encoding::Delta] {
            let opts = Options {
                recording,
                encoding,
                ..Options::default()
            };
            let f = parent();
            let cp = paused(f.start(opts.clone())?);
            let bytes = cp.save()?;
            let direct = f.resume(cp, json!(true), opts.clone())?.complete()?;
            assert_eq!(Checkpoint::load(&bytes)?.save()?, bytes);
            let saved = parent()
                .resume_saved(&bytes, json!(true), opts)?
                .complete()?;
            assert_eq!(saved.state.get("keep"), Some(&Value::Null));
            assert!(!saved.state.contains_key("gone"));
            assert_eq!(saved.state["literal"], json!({"set":null,"delete":true}));
            assert_eq!(saved.state, direct.state);
            if recording {
                assert_eq!(saved.record.replay()?, saved.state);
            }
        }
    }
    Ok(())
}

#[test]
fn single_pending_null_survives_two_child_pauses_without_a_record() -> Result<()> {
    let opts = Options {
        recording: false,
        ..Options::default()
    };
    let child = approval(Flow::new()).pausable("again", |_| Ok(Some(json!("more"))), |_, _| Ok(()));
    let flow = Flow::new().subflow_with(
        "child",
        child,
        Mapping::default().input(|s| {
            s.set("new", Value::Null)?;
            Ok(State::new())
        }),
    );
    let first = paused(flow.start(opts.clone())?);
    let second = paused(flow.resume_saved(&first.save()?, json!(true), opts.clone())?);
    let r = flow
        .resume_saved(&second.save()?, json!(true), opts)?
        .complete()?;
    assert_eq!(r.state.get("new"), Some(&Value::Null));
    Ok(())
}

// These saves came from the unmodified bc88b1e reader and writer.
#[test]
fn recorded_legacy_edits_recover_from_their_write_verbs() -> Result<()> {
    let bytes = include_bytes!("checkpoint_fixtures/recorded.json");
    let cp = Checkpoint::load(bytes)?;
    assert_eq!(cp.save()?, bytes);
    let r = parent()
        .resume(cp, json!(true), Options::default())?
        .complete()?;
    assert_eq!(r.state.get("keep"), Some(&Value::Null));
    assert!(!r.state.contains_key("gone"));
    assert_eq!(r.record.replay()?, r.state);
    Ok(())
}

#[test]
fn recorded_legacy_merge_of_null_is_a_present_value() -> Result<()> {
    for (encoding, bytes) in [
        (
            Encoding::Delta,
            &include_bytes!("checkpoint_fixtures/merge-delta.json")[..],
        ),
        (
            Encoding::Full,
            &include_bytes!("checkpoint_fixtures/merge-full.json")[..],
        ),
    ] {
        let opts = Options {
            encoding,
            ..Options::default()
        };
        let cp = Checkpoint::load(bytes)?;
        assert_eq!(cp.save()?, bytes);
        let saved = parent_edit(true)
            .resume(cp, json!(true), opts)?
            .complete()?;
        assert_eq!(saved.state.get("keep"), Some(&Value::Null));
        assert!(!saved.state.contains_key("gone"));
        assert_eq!(saved.record.replay()?, saved.state);
    }
    Ok(())
}

#[test]
fn legacy_merge_without_a_matching_null_patch_stays_ambiguous() {
    let bytes = include_bytes!("checkpoint_fixtures/merge-delta.json");
    for patch in [json!({}), json!({"other":null}), json!({"keep":7})] {
        let mut saved: Value = serde_json::from_slice(bytes).unwrap();
        let updates = &mut saved["frames"][0]["placement"]["pending"]["bundle"]["updates"];
        assert_eq!(*updates, json!({"keep":null}));
        *updates = patch;
        let error = Checkpoint::load(&serde_json::to_vec(&saved).unwrap()).unwrap_err();
        assert!(error.to_string().contains("ambiguous legacy"), "{error}");
    }
}

#[test]
fn ambiguous_legacy_edits_stop_before_resume() {
    let bytes = include_bytes!("checkpoint_fixtures/ambiguous.json");
    let opts = Options {
        recording: false,
        ..Options::default()
    };
    for e in [
        Checkpoint::load(bytes).unwrap_err(),
        parent().resume_saved(bytes, json!(true), opts).unwrap_err(),
    ] {
        assert!(e.to_string().contains("ambiguous legacy"), "{e}");
    }
}

#[test]
fn linked_legacy_chart_and_public_graph_remain_usable() -> Result<()> {
    let f = approval(sequence(72));
    let bytes = include_bytes!("checkpoint_fixtures/linked.json");
    let cp = Checkpoint::load(bytes)?;
    assert_eq!(cp.save()?, bytes);
    assert_eq!(f.graph()["spec"], f.to_spec());
    assert_eq!(f.graph()["spec"]["next"]["id"], "step1");
    let r = f.resume(cp, json!(true), Options::default())?.complete()?;
    assert_eq!(r.state["n"], 72);
    Ok(())
}

#[test]
fn long_linear_checkpoints_load_resume_and_reject_changed_charts() -> Result<()> {
    for n in [64, 128, 1024] {
        let f = approval(sequence(n));
        let cp = paused(f.start(Options::default())?);
        let mut bytes = Vec::new();
        cp.save_into(&mut bytes)?;
        let loaded = Checkpoint::load(&bytes)?;
        assert_eq!(loaded.save()?, bytes);
        assert!(
            approval(sequence(n - 1))
                .resume_saved(&bytes, json!(true), Options::default())
                .is_err()
        );
        let r = f
            .resume(loaded, json!(true), Options::default())?
            .complete()?;
        assert_eq!(r.state["n"], n);
        assert_eq!(r.state["approved"], true);
        assert_eq!(r.record.replay()?, r.state);
    }
    Ok(())
}

#[test]
fn linked_parent_and_child_share_the_depth_budget() -> Result<()> {
    let f = sequence(60).subflow("child", approval(sequence(70)), &[], &[("ok", "approved")]);
    let cp = paused(f.start(Options::default())?);
    let r = f
        .resume_saved(&cp.save()?, json!(true), Options::default())?
        .complete()?;
    assert_eq!(r.state["ok"], true);
    assert_eq!(r.record.replay()?, r.state);
    Ok(())
}

#[test]
fn long_item_charts_survive_a_saved_batch_pause() -> Result<()> {
    let f = Flow::new()
        .stage("seed", |s| s.set("list", json!([1, 2])))
        .parallel_for_each(
            "each",
            "list",
            "out",
            2,
            FailurePolicy::BestEffort,
            |_, _| Ok(approval(sequence(128))),
        )
        .item_output("each", |_, s| Ok(s["approved"].clone()));
    let opts = Options {
        max_concurrency: 2,
        ..Options::default()
    };
    let first = paused(f.start(opts.clone())?);
    let second = paused(f.resume_saved(&first.save()?, json!(1), opts.clone())?);
    let r = f
        .resume_saved(&second.save()?, json!(2), opts)?
        .complete()?;
    assert_eq!(r.state["out"], json!([1, 2]));
    Ok(())
}

#[test]
fn damaged_pending_edits_are_rejected_before_continuing() -> Result<()> {
    let cp = paused(parent().start(Options::default())?);
    let mut saved = serde_json::to_value(&cp).unwrap();
    let edits = &mut saved["frames"][0]["placement"]["pending"]["changes"];
    let rows = edits.as_array_mut().unwrap();
    rows.push(rows[0].clone());
    let duplicate = serde_json::to_vec(&saved).unwrap();
    assert!(
        Checkpoint::load(&duplicate)
            .unwrap_err()
            .to_string()
            .contains("duplicate pending")
    );
    let mut changed = serde_json::to_value(cp).unwrap();
    changed["frames"][0]["placement"]["pending"]["changes"][0][1] = json!({"set":"changed"});
    let damaged = serde_json::to_vec(&changed).unwrap();
    assert!(
        parent()
            .resume_saved(&damaged, json!(true), Options::default())
            .is_err()
    );
    Ok(())
}
