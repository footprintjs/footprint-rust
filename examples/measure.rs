//! Same seed, append and sum as scripts/measure.mjs. Build with --release.
use footprint_rs::*;
use serde_json::json;
#[path = "support/workload.rs"]
mod workload;
use std::{hint::black_box, time::Instant};
fn main() -> Result<()> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "delta".into());
    let mut opts = Options::reference_defaults();
    opts.recording = mode != "off";
    if mode == "delta" {
        opts.encoding = Encoding::Delta
    }
    let f = workload::chart();
    let r = f.run_with(opts.clone())?;
    assert_eq!(r.state["total"], 131328);
    let bytes = if opts.recording {
        serde_json::to_vec(&r.record).unwrap().len()
    } else {
        0
    };
    let mut times = Vec::new();
    for i in 0..550 {
        let start = Instant::now();
        black_box(f.run_with(opts.clone())?);
        if i >= 50 {
            times.push(start.elapsed().as_nanos() as u64)
        }
    }
    times.sort_unstable();
    println!(
        "{}",
        json!({"engine":"Rust","mode":mode,"medianUs":times[249]as f64/1000.0,"p95Us":times[474]as f64/1000.0,"runsPerSecond":500000000000u64/times.iter().sum::<u64>(),"bytes":bytes})
    );
    Ok(())
}
