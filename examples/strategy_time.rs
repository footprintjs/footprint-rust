//! Time plan selection separately from processing the selected ranges.
#[path = "support/strategy_bench.rs"]
mod bench;
use footprint_rs::{
    Result,
    strategy::{Execution, ExecutionPlan, WorkloadInfo},
};
use std::{hint::black_box, time::Instant};
fn main() -> Result<()> {
    // Run a whole windowed job once for an external peak-memory meter.
    if let Some(mode) = std::env::args().nth(1) {
        use bench::planned::{self, review};
        use footprint_rs::{Encoding, Outcome};
        let dataset = review::Dataset::Wide;
        let mut info = planned::info(dataset);
        let policy = bench::policy(&mode, &mut info);
        let flow = planned::scoring(policy, dataset, info, None, |_| Ok(()))?;
        let opts = review::options(Encoding::Delta, true);
        let mut result = flow.start(opts.clone())?;
        let mut saves = 0;
        while let Outcome::Paused(cp) = result {
            result = flow.resume_saved(&cp.save()?, cp.pause_data, opts.clone())?;
            saves += 1;
        }
        let run = result.complete()?;
        let counts = run.value(planned::TOTAL)?;
        assert_eq!((counts.processed, counts.review_count), (1000, 503));
        println!("{}", serde_json::json!({"saves":saves,"counts":counts}));
        return Ok(());
    }
    let policy = Execution::auto();
    let mut info = WorkloadInfo::new("tiles", 1000);
    info.bytes_per_item = Some(16384);
    let selections = 100_000;
    for block in 0..=7 {
        let mut batched = 0;
        let start = Instant::now();
        for i in 0..selections {
            info.max_replay = (i % 2 == 0).then_some(250);
            let plan = black_box(&policy).select(black_box(&info))?;
            batched += usize::from(matches!(black_box(plan), ExecutionPlan::Batched(250)));
        }
        let elapsed = start.elapsed().as_nanos();
        assert_eq!(batched, selections / 2);
        if block > 0 {
            println!(
                "{}",
                serde_json::json!({"mode":"selection","block":block,"calls":selections,"ns":elapsed})
            );
        }
    }
    bench::sample(7, 9, false, |task| {
        let start = Instant::now();
        task()?;
        Ok(serde_json::json!(start.elapsed().as_nanos()))
    })
}
