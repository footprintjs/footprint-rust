//! Timings without allocator instrumentation.
#[path = "support/review_bench.rs"]
mod bench;

fn main() -> footprint_rs::Result<()> {
    bench::sample(7, 9, |task| {
        let start = std::time::Instant::now();
        task()?;
        Ok(serde_json::json!(start.elapsed().as_nanos()))
    })
}
