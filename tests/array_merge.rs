use footprint_rs::{Encoding, Flow, Options, Record, Result, Verb};
use serde_json::{Value, json};

fn check(before: Value, patch: Value, after: Value) -> Result<()> {
    let delta = patch.clone();
    let flow = Flow::new().stage("patch", move |s| s.merge("a", delta.clone()));
    for encoding in [Encoding::Delta, Encoding::Full] {
        for recording in [true, false] {
            let initial = before.as_object().unwrap().clone();
            let run = flow.run_with(Options {
                initial_state: initial.clone(),
                encoding,
                recording,
                ..Default::default()
            })?;
            assert_eq!(
                run.state["a"], after,
                "live {encoding:?} recording={recording}"
            );
            if recording {
                let saved: Record =
                    serde_json::from_slice(&serde_json::to_vec(&run.record).unwrap()).unwrap();
                assert_eq!(saved.after(0)?, initial);
                assert_eq!(saved.replay()?, run.state);
                assert_eq!(saved.commit_log.len(), 1);
                let commit = &saved.commit_log[0];
                assert_eq!(commit.trace.len(), 1);
                assert_eq!(commit.trace[0].verb, Verb::Merge);
                assert_eq!(commit.updates["a"], patch);
                assert!(commit.overwrite.is_empty());
            }
        }
    }
    Ok(())
}

#[test]
fn a_new_list_preserves_duplicates_even_inside_an_object() -> Result<()> {
    check(json!({}), json!([1, 1, 2]), json!([1, 1, 2]))?;
    check(json!({"a":7}), json!([4, 4]), json!([4, 4]))?;
    check(json!({"a":{}}), json!({"b":[1,1]}), json!({"b":[1,1]}))
}

#[test]
fn empty_list_clears_without_losing_siblings() -> Result<()> {
    check(json!({"a":[1,2]}), json!([]), json!([]))?;
    check(
        json!({"a":{"p":{"keep":4,"items":[2]}}}),
        json!({"p":{"items":[]}}),
        json!({"p":{"keep":4,"items":[]}}),
    )
}

#[test]
fn a_list_becomes_numbered_fields_before_recursive_object_merge() -> Result<()> {
    check(
        json!({"a":[1,2]}),
        json!({"extra":3}),
        json!({"0":1,"1":2,"extra":3}),
    )?;
    check(
        json!({"a":[{"x":1},2]}),
        json!({"0":{"y":2},"1":4}),
        json!({"0":{"x":1,"y":2},"1":4}),
    )?;
    check(
        json!({"a":{"x":1}}),
        json!({"extra":3}),
        json!({"x":1,"extra":3}),
    )
}

#[test]
fn nonempty_union_only_deduplicates_equal_primitives() -> Result<()> {
    check(json!({"a":[0,0]}), json!([1, 1, 2]), json!([0, 1, 2]))?;
    check(json!({"a":[]}), json!([1, 1, 2]), json!([1, 2]))?;
    check(
        json!({"a":[1,0,true,1,"1",null]}),
        json!([1.0, -0.0, true, false, null, 0.25, 0.25]),
        json!([1, 0, true, "1", null, false, 0.25]),
    )?;
    check(
        json!({"a":[{"x":1},[2]]}),
        json!([{"x":1},[2]]),
        json!([{"x":1},[2],{"x":1},[2]]),
    )
}
