//! Allocation activity is measured separately so it does not bias timings.
#[path = "support/strategy_bench.rs"]
mod bench;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
#[global_allocator]
static GLOBAL: &StatsAlloc<std::alloc::System> = &INSTRUMENTED_SYSTEM;
fn main() -> footprint_rs::Result<()> {
    for windowed in [false, true] {
        bench::sample(1, 3, windowed, |task| {
            let region = Region::new(GLOBAL);
            task()?;
            let s = region.change();
            Ok(
                serde_json::json!({"allocations":s.allocations,"bytes":s.bytes_allocated,"reallocations":s.reallocations}),
            )
        })?;
    }
    Ok(())
}
