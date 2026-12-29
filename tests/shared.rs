//! Rust-only comparison. scripts/verify.mjs independently calls the existing
//! shared verifier and replays the emitted JSON with the real Foottrace reader.
#[path = "../examples/support/mod.rs"]
mod support;
use serde_json::Value;
use std::{env, fs, path::PathBuf};

fn check(name: &str) {
    let file = format!("{name}.json");
    let bundled = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/cases");
    let bytes = fs::read(bundled.join(&file)).expect("read bundled contract case");
    if let Some(spec) = env::var_os("FOOTPRINT_SPEC") {
        let path = PathBuf::from(spec).join("cases").join(&file);
        let source = fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        assert!(
            bytes == source,
            "bundled case differs from {}",
            path.display()
        );
    }
    let fixture: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(fixture["id"], name);
    let chart = &fixture["chart"];
    let flow = support::build(serde_json::from_value(chart.clone()).unwrap());
    let run = flow.run_with_limit(256).unwrap();
    assert_eq!(
        run.state,
        flow.run_unrecorded().unwrap(),
        "recording changed live state"
    );
    let mut actual = serde_json::to_value(run).unwrap();
    let mut expected = fixture["expect"].clone();
    normalize(&mut actual, chart);
    normalize(&mut expected, chart);
    assert_eq!(actual, expected, "state or record differs in {name}");
}

fn normalize(outcome: &mut Value, chart: &Value) {
    if let Some(children) = outcome.get_mut("children").and_then(Value::as_object_mut) {
        for child in children.values_mut() {
            normalize(child, &Value::Null);
        }
        if children.is_empty() {
            outcome.as_object_mut().unwrap().remove("children");
        }
    }
    let log = outcome["record"]["commitLog"].as_array_mut().unwrap();
    for step in chart.as_array().into_iter().flatten() {
        let Some(branches) = step["fork"].as_array() else {
            continue;
        };
        let rank = |entry: &Value| {
            let (stage, _) = entry["runtimeStageId"].as_str()?.split_once('#')?;
            branches.iter().position(|branch| branch["id"] == stage)
        };
        // Stable sort only the contiguous sibling region. No crossing a join.
        if let Some(start) = log.iter().position(|e| rank(e).is_some()) {
            let n = log[start..]
                .iter()
                .take_while(|e| rank(e).is_some())
                .count();
            log[start..start + n].sort_by_key(rank);
        }
    }
}

macro_rules! cases {
    ($($case:ident),+ $(,)?) => {$(
        #[test]
        fn $case() { check(&stringify!($case).trim_start_matches("r#").replace('_', "-")); }
    )+}
}

cases!(
    stage_read_own_write,
    sequence,
    scope_writes,
    decider_first_match,
    decider_second_match,
    decider_fallback,
    fork_join,
    r#loop,
    subflow,
);
