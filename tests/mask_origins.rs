//! Saved with 0.2.0, using invented data. The new reader cannot regenerate
//! these bytes because the writer's original masks and merge rules matter.
use footprint_rs::*;
use serde_json::json;

#[test]
fn equal_lengths_do_not_mean_the_public_and_private_items_align() -> Result<()> {
    for (double, bytes) in [
        (
            false,
            include_bytes!("checkpoint_fixtures/case-false.save").as_slice(),
        ),
        (
            true,
            include_bytes!("checkpoint_fixtures/case-true.save").as_slice(),
        ),
    ] {
        let flow = Flow::new()
            .stage("list", |_| panic!("list ran twice"))
            .pausable(
                "wait",
                |_| Ok(Some(json!("yes"))),
                |s, _| {
                    let mut list = s.read("list")?.clone();
                    list[0] = json!("updated");
                    s.set("list", list)
                },
            );
        let mut opts = Options::reference_defaults().redact("list.4");
        if double {
            opts = opts.redact("list.1");
        }
        let j = Journal::default();
        let run = flow
            .resume_saved(bytes, json!(true), opts.observe(j.clone()))?
            .complete()?;
        assert_eq!(run.state["list"], json!(["updated", "b", "private"]));
        let replay = run.record.replay()?;
        assert_eq!(replay["list"][0], "updated");
        assert_eq!(replay["list"][2], "REDACTED");
        assert!(!json!(j.events()).to_string().contains("private"));
        assert!(!json!(run.record).to_string().contains("private"));
    }
    Ok(())
}

fn check_seed(bytes: &[u8], live: serde_json::Value, public: serde_json::Value) -> Result<()> {
    let flow = Flow::new()
        .stage("seed", |_| panic!())
        .stage("edit", |_| panic!())
        .pausable("wait", |_| Ok(Some(json!("yes"))), |_, _| Ok(()));
    let run = flow
        .resume_saved(bytes, json!(true), Options::default().redact("list.2"))?
        .complete()?;
    assert_eq!(run.state["list"], live);
    assert_eq!(run.record.replay()?["list"], public);
    assert!(!json!(run.record).to_string().contains("private"));
    Ok(())
}

#[test]
fn seeded_mask_stays_with_the_original_numeric_representation() -> Result<()> {
    check_seed(
        include_bytes!("checkpoint_fixtures/control.save"),
        json!([1, 2, "private", "a"]),
        json!([1, 2, "REDACTED", "a"]),
    )?;
    check_seed(
        include_bytes!("checkpoint_fixtures/number.save"),
        json!([1, 1.0, "private", "a"]),
        json!([1, 1.0, "REDACTED", "a"]),
    )
}

#[test]
fn empty_patch_keeps_the_released_masked_list() -> Result<()> {
    check_seed(
        include_bytes!("checkpoint_fixtures/empty.save"),
        json!(["a", "private"]),
        json!(["a", "REDACTED"]),
    )
}
