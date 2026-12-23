use footprint_rs::{Checkpoint, Flow, Options, Outcome, Result};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

fn pause(o: Outcome) -> Checkpoint {
    let Outcome::Paused(p) = o else {
        panic!("expected a checkpoint")
    };
    p
}

#[test]
fn save_into_reuses_capacity_and_never_appends_old_bytes() -> Result<()> {
    let flow = Flow::new()
        .pausable(
            "one",
            |_| Ok(Some(json!("long".repeat(4096)))),
            |s, a| s.set("a", a.clone()),
        )
        .pausable(
            "two",
            |_| Ok(Some(json!("short"))),
            |s, b| s.set("b", b.clone()),
        );
    let opts = Options::default();
    let first = pause(flow.start(opts.clone())?);
    let mut buffer = vec![42; 32768];
    let address = buffer.as_ptr();
    first.save_into(&mut buffer)?;
    assert_eq!(buffer, first.save()?);
    let second = pause(flow.resume_saved(&buffer, Value::Null, opts.clone())?);
    let len = buffer.len();
    second.save_into(&mut buffer)?;
    assert_eq!(buffer.as_ptr(), address);
    assert!(buffer.len() < len);
    assert_eq!(buffer, second.save()?);
    let direct = flow
        .resume_saved(&buffer, json!("ok"), opts.clone())?
        .complete()?;
    let decoded = flow
        .resume(Checkpoint::load(&buffer)?, json!("ok"), opts)?
        .complete()?;
    assert_eq!(json!(direct), json!(decoded));
    assert_eq!(direct.record.replay()?, direct.state);
    Ok(())
}

#[test]
fn altered_saved_or_public_fields_are_refused_before_resuming() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let f = Flow::new().stage("seed", |s| s.set("n", 7)).pausable(
        "ask",
        |_| Ok(Some(json!("go"))),
        move |_, _| {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(())
        },
    );
    let opts = Options::default();
    let mut e = f.executor(opts.clone());
    let p = pause(e.run()?);
    let bytes = p.save()?;
    let mut edited = Checkpoint::load(&bytes)?;
    edited.pause_data = json!("different");
    assert!(e.resume(edited, json!(true)).is_err());
    assert_eq!(e.checkpoint().unwrap().save()?, bytes);
    assert!(
        f.resume_saved(&bytes[..bytes.len() - 1], Value::Null, opts.clone())
            .is_err()
    );
    let mut doc = json!(p);
    doc["frames"][0]["run"]["state"]["n"] = json!(8);
    let altered = doc.to_string();
    assert!(
        f.resume_saved(altered.as_bytes(), Value::Null, opts.clone())
            .is_err()
    );
    assert!(
        f.resume_saved(
            &bytes,
            Value::Null,
            Options {
                revision: "new".into(),
                ..opts.clone()
            }
        )
        .is_err()
    );
    assert!(Flow::new().resume_saved(&bytes, Value::Null, opts).is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    e.resume(p, json!(true))?.complete()?;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn completed_siblings_accept_reordered_paths_and_keep_exact_saved_bytes() -> Result<()> {
    use footprint_rs::{Encoding, FailurePolicy};
    for encoding in [Encoding::Full, Encoding::Delta] {
        let opts = Options {
            encoding,
            max_concurrency: 1,
            ..Options::default()
        };
        let flow = Flow::new()
            .stage("load", |s| s.set("xs", json!(["β", "a\nb", "c\"d"])))
            .parallel_for_each("each", "xs", "out", 3, FailurePolicy::FailFast, |_, i| {
                Ok(Flow::new()
                    .stage("edit", |s| {
                        s.set("payload", json!({"é":[true,null,"\"\\\n"]}))
                    })
                    .pausable(
                        "review",
                        move |_| Ok((i == 2).then(|| json!(i))),
                        |s, a| s.set("answer", a.clone()),
                    ))
            });
        let cp = pause(flow.start(opts.clone())?);
        let bytes = cp.save()?;
        let body = std::str::from_utf8(&bytes).unwrap();
        let index = &json!(cp)["frames"][0]["placements"];
        let a = &index["each~0"];
        let b = &index["each~1"];
        assert!(a.is_string() && b.is_string());
        let sorted = format!(r#""each~0":{a},"each~1":{b}"#);
        assert_eq!(body.matches(&sorted).count(), 1);
        for other in [
            format!(r#""each~1":{b},"each~0":{a}"#),
            format!(r#""each~0":"old","each~0":{a},"each~1":{b}"#),
        ] {
            let copy = Checkpoint::load(body.replace(&sorted, &other).as_bytes())?;
            assert_eq!(copy.save()?, bytes);
            let done = flow.resume(copy, json!("yes"), opts.clone())?.complete()?;
            for name in ["each~0", "each~1"] {
                let child = &done.children[name];
                assert_eq!(child.placement.as_deref(), index[name].as_str());
                assert_eq!(child.record.replay()?, child.state);
            }
            assert_eq!(done.state["out"][2]["answer"], "yes");
        }
        let corrupt = body.replace(&sorted, &format!(r#""each~0":{b},"each~1":{a}"#));
        assert!(Checkpoint::load(corrupt.as_bytes()).is_err());
        assert_eq!(cp.save()?, bytes);
    }
    Ok(())
}
