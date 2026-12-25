//! Wall time only, with the ordinary allocator.
#[path = "support/record_cost.rs"]
mod bench;
use footprint_rs::Result;
use std::{hint::black_box, time::Instant};

struct Clock;
impl bench::Meter for Clock {
    fn sample<T>(
        &self,
        work: &str,
        mode: &str,
        step: &str,
        repeat: usize,
        mut run: impl FnMut() -> Result<T>,
    ) -> Result<()> {
        black_box(run()?);
        let start = Instant::now();
        for _ in 0..repeat {
            black_box(run()?);
        }
        let ns = start.elapsed().as_nanos();
        println!(
            "{}",
            serde_json::json!({"work":work,"mode":mode,"step":step,"ns":ns,"repeat":repeat})
        );
        Ok(())
    }
}
fn main() -> Result<()> {
    bench::run(&Clock)
}
