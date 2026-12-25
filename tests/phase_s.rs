//! Observable behavior of compact edits and restored records.
use footprint_rs::{
    Checkpoint, Encoding, Flow, Mapping, Options, Outcome, Record, Result, State, Verb,
};
use serde_json::{Value, json};

fn opts(encoding: Encoding) -> Options {
    Options {
        encoding,
        ..Options::default()
    }
}

#[test]
fn one_edit_promotes_without_losing_null_delete_or_trace_order() -> Result<()> {
    let flow = Flow::new()
        .stage("seed", |s| s.set("z", 12))
        .stage("edits", |s| {
            s.set("z", 13)?;
            assert_eq!(s.integer("z")?, 13);
            s.delete("z")?;
            assert!(s.peek("z").is_none());
            s.set("a", Value::Null)?;
            assert_eq!(s.peek("a"), Some(&Value::Null));
            s.set("x", 1)?;
            s.set("a", 2)?;
            s.set("a", Value::Null)
        });
    for recording in [false, true] {
        let run = flow.run_with(Options {
            recording,
            ..Options::default()
        })?;
        assert_eq!(json!(run.state), json!({"x":1,"a":null}));
        if recording {
            let trace = &run.record.commit_log[1].trace;
            assert_eq!(
                trace.iter().map(|w| w.path.as_str()).collect::<Vec<_>>(),
                ["z", "x", "a"]
            );
            assert_eq!(run.record.replay()?, run.state);
        }
    }
    Ok(())
}

#[test]
fn growing_arrays_record_only_the_real_tail_and_preserve_live_reads() -> Result<()> {
    let flow = Flow::new()
        .stage("seed", |s| s.set("a", json!([1, 2])))
        .stage("extend", |s| {
            s.batch_array("a", |a| a.push(2.into()))?;
            s.append("a", vec![json!(3)])?;
            assert_eq!(s.read("a")?, &json!([1, 2, 2, 3]));
            Ok(())
        })
        .stage("replace", |s| s.set("a", json!([1, 8, 2, 3, 4])))
        .stage("unchanged", |s| s.set("a", json!([1, 8, 2, 3, 4])));
    for encoding in [Encoding::Full, Encoding::Delta] {
        let r = flow.run_with(opts(encoding))?;
        let b = &r.record.commit_log;
        assert_eq!(b[1].trace.len(), 1);
        if encoding == Encoding::Delta {
            assert_eq!(b[1].trace[0].verb, Verb::Append);
            assert_eq!(b[1].overwrite["a"], json!([2, 3]));
        } else {
            assert_eq!(b[1].trace[0].verb, Verb::Set);
            assert_eq!(b[1].overwrite["a"], json!([1, 2, 2, 3]));
        }
        assert_eq!(r.record.after(2)?["a"], json!([1, 2, 2, 3]));
        assert_eq!(b[2].trace[0].verb, Verb::Set);
        assert!(b[3].trace.is_empty());
        assert_eq!(r.record.replay()?, r.state);
    }
    Ok(())
}

#[test]
fn masked_delta_append_keeps_private_live_state_out_of_the_record() -> Result<()> {
    let f = Flow::new()
        .stage("seed", |s| s.set_redacted("a", json!(["first-secret"])))
        .stage("extend", |s| {
            s.set("a", json!(["first-secret", "last-secret"]))
        });
    let run = f.run_with(opts(Encoding::Delta))?;
    assert_eq!(run.state["a"], json!(["first-secret", "last-secret"]));
    assert_eq!(run.record.replay()?["a"], "REDACTED");
    assert!(
        !serde_json::to_string(&run.record)
            .unwrap()
            .contains("secret")
    );
    Ok(())
}

#[test]
fn single_pending_mapper_edit_survives_a_child_pause() -> Result<()> {
    let child = Flow::new().pausable("ask", |_| Ok(Some(json!("confirm"))), |_, _| Ok(()));
    let map = Mapping::default().input(|s| {
        s.set("a", json!([1, 2, 3]))?;
        Ok(State::new())
    });
    let f = Flow::new()
        .stage("seed", |s| s.set("a", json!([1, 2])))
        .subflow_with("child", child, map);
    let options = opts(Encoding::Delta);
    let Outcome::Paused(cp) = f.start(options.clone())? else {
        panic!("pause")
    };
    let bytes = cp.save()?;
    let loaded = Checkpoint::load(&bytes)?;
    assert_eq!(loaded.save()?, bytes);
    let r = f.resume(loaded, true.into(), options)?.complete()?;
    assert_eq!(r.state["a"], json!([1, 2, 3]));
    assert_eq!(r.record.replay()?, r.state);
    Ok(())
}

#[test]
fn short_logs_and_single_writes_keep_compact_storage() -> Result<()> {
    for n in [0usize, 1, 2, 3, 13] {
        let mut flow = Flow::new();
        for i in 0..n {
            flow = flow.stage(format!("put{i}"), move |s| s.set("n", i));
        }
        let r = flow.run()?;
        for b in &r.record.commit_log {
            assert_eq!(b.trace.len(), 1);
            assert_eq!(b.trace.capacity(), 1);
        }
        let bytes = serde_json::to_vec(&r.record).unwrap();
        let record: Record = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(record.commit_log.len(), n);
        if n <= 2 {
            assert_eq!(record.commit_log.capacity(), n);
        }
        assert_eq!(record.replay()?, r.state);
        assert_eq!(serde_json::to_vec(&record).unwrap(), bytes);
    }
    Ok(())
}
