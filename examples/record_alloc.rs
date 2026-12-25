//! Count allocation traffic without including assertions or reporting.
#[path = "support/record_cost.rs"]
mod bench;
use footprint_rs::Result;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{alloc::System, hint::black_box};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;
struct Allocations;
impl bench::Meter for Allocations {
    fn sample<T>(
        &self,
        work: &str,
        mode: &str,
        step: &str,
        _repeat: usize,
        mut run: impl FnMut() -> Result<T>,
    ) -> Result<()> {
        black_box(run()?);
        let region = Region::new(GLOBAL);
        black_box(run()?);
        let stats = region.change();
        println!(
            "{}",
            serde_json::json!({"work":work,"mode":mode,"step":step,"allocs":stats.allocations,"reallocs":stats.reallocations,"bytes":stats.bytes_allocated})
        );
        Ok(())
    }
}
fn main() -> Result<()> {
    bench::run(&Allocations)
}
