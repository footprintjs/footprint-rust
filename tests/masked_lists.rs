//! Regression cases using invented values and bytes saved by Rust 0.2.0.
use footprint_rs::*;
use serde_json::json;

#[test]
fn hidden_fields_follow_their_source_past_duplicate_removal_and_appends() -> Result<()> {
    for (name, bytes) in [
        (
            "object",
            include_bytes!("checkpoint_fixtures/object.save").as_slice(),
        ),
        (
            "append",
            include_bytes!("checkpoint_fixtures/append.save").as_slice(),
        ),
        (
            "both",
            include_bytes!("checkpoint_fixtures/both.save").as_slice(),
        ),
    ] {
        let nested = name != "append";
        let patch = if nested {
            json!(["a","a",{"password":"private","safe":1}])
        } else {
            json!(["a", "a", "private"])
        };
        let mut flow = Flow::new().stage("list", move |s| s.merge("list", patch.clone()));
        if name != "object" {
            flow = flow.stage("append", |s| s.append("list", vec![json!("a")]));
        }
        let flow = flow.pausable(
            "wait",
            |_| Ok(Some(json!("yes"))),
            |s, _| {
                s.read("list")?;
                Ok(())
            },
        );
        let opts = Options::default().redact(if nested { "list.2.password" } else { "list.2" });
        let run = flow.resume_saved(bytes, json!(true), opts)?.complete()?;
        let mut expected = if nested {
            json!(["a",{"password":"REDACTED","safe":1}])
        } else {
            json!(["a", "REDACTED"])
        };
        if name != "object" {
            expected.as_array_mut().unwrap().push(json!("a"));
        }
        assert_eq!(run.record.replay()?["list"], expected);
        assert!(json!(run.state).to_string().contains("private"));
        assert!(!json!(run.record).to_string().contains("private"));
    }
    Ok(())
}

#[test]
fn combining_writes_must_not_publish_an_earlier_hidden_value() -> Result<()> {
    for encoding in [Encoding::Full, Encoding::Delta] {
        for repeat in [false, true] {
            let flow = Flow::new()
                .stage("seed", |s| s.set("list", json!([1, 1.0, "private"])))
                .stage("edit", move |s| {
                    s.merge("list", json!(["a"]))?;
                    if repeat {
                        s.append("list", vec![json!("b")])?;
                    }
                    Ok(())
                })
                .stage("read", |s| {
                    s.read("list")?;
                    Ok(())
                });
            let mut e = flow.executor(
                Options::reference_defaults()
                    .redact("list.2")
                    .encoding(encoding),
            );
            let r = e.run()?.complete()?;
            assert_eq!(r.state["list"][1], "private");
            assert_eq!(r.record.replay()?["list"][1], "REDACTED");
            assert!(
                !json!([r.record, e.journal.events()])
                    .to_string()
                    .contains("private")
            );
        }
    }
    Ok(())
}

#[test]
fn resumed_parent_can_append_to_a_pending_legacy_merge_in_private() -> Result<()> {
    for (encoding, bytes) in [
        (
            Encoding::Delta,
            include_bytes!("checkpoint_fixtures/parent-delta.save").as_slice(),
        ),
        (
            Encoding::Full,
            include_bytes!("checkpoint_fixtures/parent-full.save").as_slice(),
        ),
    ] {
        let flow = Flow::new().subflow_with(
            "child",
            Flow::new().pausable("wait", |_| Ok(Some(json!("yes"))), |_, _| Ok(())),
            Mapping::default()
                .input(|_| panic!("mapper ran twice"))
                .output(|_, s| {
                    s.append("list", vec![json!("b")])?;
                    Ok(State::new())
                }),
        );
        let j = Journal::default();
        let opts = Options::reference_defaults()
            .redact("list.2")
            .encoding(encoding)
            .observe(j.clone());
        let r = flow.resume_saved(bytes, json!(true), opts)?.complete()?;
        assert_eq!(r.state["list"], json!(["a", "private", "b"]));
        assert_eq!(r.record.replay()?["list"][1], "REDACTED");
        assert!(
            !json!([r.record, j.events()])
                .to_string()
                .contains("private")
        );
    }
    Ok(())
}

#[test]
fn moved_fields_stay_hidden_on_a_later_full_write() -> Result<()> {
    let flow = Flow::new()
        .stage("list", |_| panic!("already ran"))
        .pausable(
            "wait",
            |_| Ok(Some(json!("yes"))),
            |s, _| {
                let mut list = s.read("list")?.clone();
                list[0] = json!("updated");
                s.set("list", list)
            },
        );
    let r = flow
        .resume_saved(
            include_bytes!("checkpoint_fixtures/object.save"),
            json!(true),
            Options::default().redact("list.2.password"),
        )?
        .complete()?;
    assert_eq!(r.state["list"][1]["password"], "private");
    assert_eq!(
        r.record.replay()?["list"],
        json!(["updated",{"safe":1,"password":"REDACTED"}])
    );
    assert!(!json!(r.record).to_string().contains("private"));
    Ok(())
}

#[test]
fn a_delta_tail_keeps_the_mask_from_the_full_list() -> Result<()> {
    for encoding in [Encoding::Full, Encoding::Delta] {
        let f = Flow::new()
            .stage("seed", |s| s.set("list", json!(["x"])))
            .stage("edit", |s| {
                s.merge("list", json!(["a", "a", "private"]))?;
                s.append("list", vec![json!("b")])
            });
        let mut e = f.executor(
            Options::reference_defaults()
                .redact("list.2")
                .encoding(encoding),
        );
        let r = e.run()?.complete()?;
        assert_eq!(r.state["list"][2], "private");
        assert_eq!(r.record.replay()?["list"][2], "REDACTED");
        assert!(
            !json!([r.record, e.journal.events()])
                .to_string()
                .contains("private")
        );
    }
    Ok(())
}
