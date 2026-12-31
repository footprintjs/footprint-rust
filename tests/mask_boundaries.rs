//! Synthetic 0.2.0 saves. The callbacks can change an unrelated field, but
//! must never re-export a previously hidden list entry.
use footprint_rs::*;
use serde_json::json;

fn resume(f: Flow, bytes: &[u8], options: Options, key: &'static str) -> Result<()> {
    let f = f.pausable(
        "wait",
        |_| Ok(Some(json!("yes"))),
        move |s, _| {
            let mut v = s.get(key).unwrap().clone();
            if v.is_object() {
                v["updated"] = json!(true)
            } else {
                v[0] = json!("updated")
            }
            s.set(key, v)
        },
    );
    let j = Journal::default();
    let r = f
        .resume_saved(bytes, json!(true), options.observe(j.clone()))?
        .complete()?;
    assert!(json!(r.state).to_string().contains("private"));
    assert!(!json!(r.record).to_string().contains("private"));
    assert!(!json!(j.events()).to_string().contains("private"));
    Ok(())
}

#[test]
fn append_only_save_remembers_the_position_in_the_original_tail() -> Result<()> {
    let opts = Options::reference_defaults()
        .encoding(Encoding::Delta)
        .redact("list.1");
    let f = Flow::new()
        .stage("seed", |_| panic!())
        .stage("add", |_| panic!());
    resume(
        f,
        include_bytes!("checkpoint_fixtures/tail.save"),
        opts,
        "list",
    )
}

#[test]
fn literal_root_cannot_erase_nested_origins() -> Result<()> {
    let opts = Options::reference_defaults()
        .redact("box.list.4")
        .redact("box.list.1");
    let f = Flow::new()
        .stage("list", |_| panic!())
        .stage("other", |_| panic!());
    resume(
        f,
        include_bytes!("checkpoint_fixtures/root.save"),
        opts,
        "box",
    )
}

#[test]
fn replacing_a_parent_preserves_the_literal_sibling() -> Result<()> {
    let opts = Options::reference_defaults()
        .redact("box.list.4")
        .redact("box.list.1");
    let f = Flow::new()
        .stage("list", |_| panic!())
        .stage("other", |_| panic!());
    resume(
        f,
        include_bytes!("checkpoint_fixtures/literal.save"),
        opts,
        "box.list",
    )
}

#[test]
fn dotted_and_nested_json_fields_remain_independent() -> Result<()> {
    let opts = Options::reference_defaults().redact("box.item.val.2");
    let f = Flow::new()
        .stage("seed", |_| panic!())
        .stage("edit", |_| panic!());
    resume(
        f,
        include_bytes!("checkpoint_fixtures/field.save"),
        opts,
        "box",
    )
}

#[test]
fn full_observations_after_an_unrecorded_pause_keep_unknown_positions_private() -> Result<()> {
    let mut opts = Options::reference_defaults().redact("list.4");
    opts.recording = false;
    let f = Flow::new().stage("list", |_| panic!());
    resume(
        f,
        include_bytes!("checkpoint_fixtures/no-log.save"),
        opts,
        "list",
    )
}

#[test]
fn a_fresh_append_protects_its_tail_in_events_and_following_writes() -> Result<()> {
    let f = Flow::new()
        .stage("seed", |s| s.set("list", json!(["x"])))
        .stage("append", |s| {
            s.append("list", vec![json!("a"), json!("private")])
        })
        .stage("update", |s| {
            let mut v = s.read("list")?.clone();
            v[0] = json!("updated");
            s.set("list", v)
        });
    let mut e = f.executor(
        Options::reference_defaults()
            .encoding(Encoding::Delta)
            .redact("list.1"),
    );
    let r = e.run()?.complete()?;
    assert_eq!(r.state["list"][2], "private");
    assert_eq!(r.record.replay()?["list"][0], "updated");
    assert!(
        !json!([r.record, e.journal.events()])
            .to_string()
            .contains("private")
    );
    Ok(())
}
