//! Allocation counts collected separately to keep instrumentation out of timings.
use footprint_rs::*;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{alloc::System, hint::black_box};
#[path = "support/workload.rs"]
mod workload;
#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;
fn main() -> Result<()> {
    let f = workload::chart();
    for mode in ["off", "full", "delta"] {
        let opts = Options {
            recording: mode != "off",
            encoding: if mode == "delta" {
                Encoding::Delta
            } else {
                Encoding::Full
            },
            ..Options::reference_defaults()
        };
        black_box(f.run_with(opts.clone())?);
        let r = Region::new(GLOBAL);
        for _ in 0..100 {
            black_box(f.run_with(opts.clone())?);
        }
        let counts = r.change();
        println!(
            "{mode} allocations={} reallocations={} bytes={}",
            counts.allocations / 100,
            counts.reallocations / 100,
            counts.bytes_allocated / 100
        );
    }
    Ok(())
}
