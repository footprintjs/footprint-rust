//! Allocation traffic for one 1,000-item recovery. Do not time the instrumented allocator.
use footprint_rs::{Checkpoint, Encoding, Options, Outcome, Result};
use serde_json::json;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{alloc::System, hint::black_box, sync::Arc};

#[path = "support/batch.rs"]
mod workload;

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

#[derive(Default, serde::Serialize)]
struct Traffic {
    allocations: usize,
    reallocations: usize,
    bytes: usize,
}

impl Traffic {
    fn measure<T>(&mut self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        let region = Region::new(GLOBAL);
        let output = black_box(f()?);
        let delta = region.change();
        self.allocations += delta.allocations;
        self.reallocations += delta.reallocations;
        self.bytes += delta.bytes_allocated;
        Ok(output)
    }
}

fn profile(mode: &str) -> Result<serde_json::Value> {
    let opts = Options {
        encoding: if mode == "full" {
            Encoding::Full
        } else {
            Encoding::Delta
        },
        recording: mode != "off",
        max_concurrency: 4,
        ..Options::default()
    };
    let f = workload::batch(Arc::default());
    let mut start = Traffic::default();
    let mut save = Traffic::default();
    let mut load = Traffic::default();
    let mut resume = Traffic::default();
    let mut check = Traffic::default();
    let mut out = start.measure(|| f.start(opts.clone()))?;
    for id in [7, 301, 999] {
        let Outcome::Paused(p) = out else {
            panic!("missing prompt")
        };
        assert_eq!(p.pause_data, id);
        // Isolate one verification. Excluded from the four recovery totals.
        if id == 7 {
            check.measure(|| p.verify())?;
        }
        let bytes = save.measure(|| p.save())?;
        drop(p);
        let cp = load.measure(|| Checkpoint::load(&bytes))?;
        out = resume.measure(|| f.resume(cp, json!(10000 + id), opts.clone()))?;
    }
    let r = out.complete()?;
    assert_eq!(r.children.len(), 1000);
    assert_eq!(r.state["scores"][999], 10999);
    if opts.recording {
        assert_eq!(r.record.replay()?, r.state);
    }
    Ok(
        json!({"mode":mode,"start":start,"save":save,"load":load,"resume":resume,"one_verify":check}),
    )
}
fn main() -> Result<()> {
    black_box(profile("delta")?);
    for mode in ["off", "delta", "full"] {
        println!("{}", profile(mode)?);
    }
    Ok(())
}
