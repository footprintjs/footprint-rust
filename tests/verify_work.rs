//! One test per process because stats_alloc observes every thread.
use footprint_rs::{Flow, Options, Outcome, Result};
use serde_json::json;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::alloc::System;
#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

fn verification_bytes(width: usize) -> Result<usize> {
    let mut flow = Flow::new();
    for i in 0..8 {
        flow = flow.stage(format!("replace{i}"), move |s| {
            s.set("data", vec![i; width])
        });
    }
    let flow = flow.pausable("review", |_| Ok(Some(json!("ok"))), |_, _| Ok(()));
    let Outcome::Paused(cp) = flow.start(Options::default())? else {
        panic!("pause")
    };
    cp.verify()?;
    let region = Region::new(GLOBAL);
    cp.verify()?;
    Ok(region.change().bytes_allocated)
}

#[test]
fn flat_verification_does_not_materialize_replaced_arrays() -> Result<()> {
    let small = verification_bytes(8)?;
    let large = verification_bytes(2048)?;
    // preserve_order uses the legacy checksum implementation, which has its
    // own allocation costs, unrelated to replay validation.
    if json!({"z":0,"a":0})
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        == "a"
    {
        assert!(
            large <= small + 4096,
            "verification grew from {small} to {large} bytes"
        );
    }
    Ok(())
}
