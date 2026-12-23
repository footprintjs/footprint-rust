//! Run separately from tile_batch to keep allocator tracking out of timings.
#[path = "support/tiles.rs"]
mod tiles;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
#[global_allocator]
static GLOBAL: &StatsAlloc<std::alloc::System> = &INSTRUMENTED_SYSTEM;
fn main() -> footprint_rs::Result<()> {
    tiles::sample(1, |task| {
        let region = Region::new(GLOBAL);
        task()?;
        let stats = region.change();
        Ok(
            serde_json::json!({"allocations":stats.allocations,"bytes":stats.bytes_allocated,"reallocations":stats.reallocations}),
        )
    })
}
