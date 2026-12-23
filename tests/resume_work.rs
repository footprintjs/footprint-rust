//! Count allocations for one already decoded resume. Keep this test in its
//! own process because stats_alloc observes the process allocator.
use footprint_rs::{Checkpoint, FailurePolicy, Flow, Options, Outcome, Result};
use serde_json::json;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::alloc::System;

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

fn next_answer(size: usize) -> Result<usize> {
    let options = Options {
        max_concurrency: 1,
        ..Options::default()
    };
    let flow = Flow::new()
        .stage("seed", move |s| {
            s.set("xs", json!((0..size).collect::<Vec<_>>()))
        })
        .parallel_for_each(
            "each",
            "xs",
            "out",
            size,
            FailurePolicy::FailFast,
            move |_, i| {
                Ok(Flow::new().pausable(
                    "ask",
                    move |_| Ok((i >= size - 2).then(|| json!(i))),
                    |s, value| s.set("answer", value.clone()),
                ))
            },
        );
    let Outcome::Paused(first) = flow.start(options.clone())? else {
        panic!("first wait")
    };
    let saved = first.save()?;
    drop(first);
    let restored = Checkpoint::load(&saved)?;
    let region = Region::new(GLOBAL);
    let Outcome::Paused(second) = flow.resume(restored, json!(42), options.clone())? else {
        panic!("second wait")
    };
    let allocations = region.change().allocations;
    assert_eq!(second.pause_data, size - 1);
    let run = flow
        .resume_saved(&second.save()?, json!(43), options)?
        .complete()?;
    assert_eq!(run.children.len(), size);
    assert_eq!(run.state["out"][size - 2]["answer"], 42);
    assert_eq!(run.state["out"][size - 1]["answer"], 43);
    for i in 0..size {
        let name = format!("each~{i}");
        let child = &run.children[&name];
        assert!(
            child
                .placement
                .as_ref()
                .unwrap()
                .starts_with(&format!("{name}#"))
        );
        assert_eq!(child.record.replay()?, child.state);
    }
    Ok(allocations)
}

#[test]
fn another_answer_does_not_allocate_an_index_entry_per_finished_sibling() -> Result<()> {
    let small = next_answer(64)?;
    let large = next_answer(512)?;
    println!("resume allocations for 64 and 512 items: {small}, {large}");
    // With serde_json/preserve_order the compatible legacy checksum must
    // materialize a Value tree. Its allocations depend on the full record.
    if json!({"z":0,"a":0})
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        == "a"
    {
        assert!(
            large < small + 128,
            "resume allocations grew from {small} to {large}"
        );
    }
    Ok(())
}
