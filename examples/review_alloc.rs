//! Allocation activity, separate from wall time. Includes all scoped workers.
#[path = "support/review_bench.rs"]
mod bench;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
#[global_allocator]
static GLOBAL: &StatsAlloc<std::alloc::System> = &INSTRUMENTED_SYSTEM;

fn main() -> footprint_rs::Result<()> {
    bench::sample(1, 3, |task| {
        let region = Region::new(GLOBAL);
        task()?;
        let s = region.change();
        Ok(
            serde_json::json!({"allocations":s.allocations, "reallocations":s.reallocations,"bytes":s.bytes_allocated}),
        )
    })
}
