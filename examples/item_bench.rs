//! Run a single workload and recording policy per process so peak RSS is attributable.
//! Usage: cargo run --locked --release --example item_bench -- pixels delta
use footprint_rs::{Chart, Checkpoint, Encoding, Options, Outcome, Result};
use serde_json::json;
use std::{hint::black_box, sync::Arc, time::Instant};
#[path = "support/batch.rs"]
mod workload;

fn energy(block: &[u8]) -> u64 {
    block.iter().map(|&x| u64::from(x) * u64::from(x)).sum()
}

fn pixels(opts: &Options) -> Result<(Vec<u128>, usize)> {
    let data: Vec<_> = (0..64 * 1024 * 1024usize)
        .map(|i| (i.wrapping_mul(13) ^ (i >> 12) ^ (i >> 19)) as u8)
        .collect();
    let tiles: Vec<_> = data.chunks(256 * 1024).collect();
    let expected: Vec<_> = tiles.iter().map(|b| energy(b)).collect();
    let chart =
        Chart::<Vec<&[u8]>>::new().map_items("energy", |_, block| Ok(energy(black_box(block))));
    let mut samples = Vec::new();
    let mut bytes = 0;
    for i in 0..24 {
        let input = tiles.clone(); // only slice descriptors
        let start = Instant::now();
        let result = chart.run_with(input, opts.clone())?;
        let elapsed = start.elapsed().as_micros();
        assert_eq!(result.output, expected);
        if i == 0 && opts.recording {
            assert_eq!(result.run.state, result.run.record.replay()?);
            bytes = serde_json::to_vec(&result.run.record).unwrap().len();
        }
        if i >= 3 {
            samples.push(elapsed);
        }
    }
    Ok((samples, bytes))
}

fn recovery(opts: &Options, buffered: bool) -> Result<(Vec<u128>, usize)> {
    let f = workload::batch(Arc::default());
    let mut samples = Vec::new();
    let mut peak = 0;
    for trial in 0..12 {
        let start = Instant::now();
        let mut buffer = Vec::new();
        let mut out = f.start(opts.clone())?;
        for id in [7, 301, 999] {
            let Outcome::Paused(p) = out else {
                panic!("missing question")
            };
            assert_eq!(p.pause_data, id);
            if buffered {
                p.save_into(&mut buffer)?;
                peak = peak.max(buffer.len());
                drop(p);
                out = f.resume_saved(&buffer, json!(10000 + id), opts.clone())?;
            } else {
                let saved = p.save()?;
                peak = peak.max(saved.len());
                drop(p);
                out = f.resume(Checkpoint::load(&saved)?, json!(10000 + id), opts.clone())?;
            }
        }
        let r = out.complete()?;
        let elapsed = start.elapsed().as_micros();
        assert_eq!(r.children.len(), 1000);
        for i in 0..1000 {
            let expected = if matches!(i, 7 | 301 | 999) {
                10000 + i
            } else {
                2 * i
            };
            assert_eq!(r.state["scores"][i], expected);
        }
        if opts.recording {
            assert_eq!(r.state, r.record.replay()?);
        }
        if trial > 0 {
            samples.push(elapsed);
        }
    }
    Ok((samples, peak))
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let job = args.next().expect("pixels, recovery or buffered");
    let mode = args.next().expect("off, full or delta");
    let opts = Options {
        recording: mode != "off",
        encoding: match mode.as_str() {
            "full" => Encoding::Full,
            "off" | "delta" => Encoding::Delta,
            _ => panic!("expected off, full or delta"),
        },
        max_concurrency: 4,
        ..Options::default()
    };
    let (mut times, bytes) = match job.as_str() {
        "pixels" => pixels(&opts)?,
        "recovery" | "buffered" => recovery(&opts, job == "buffered")?,
        _ => panic!("expected pixels, recovery or buffered"),
    };
    times.sort_unstable();
    let n = times.len();
    let size = if job == "pixels" {
        "record_bytes"
    } else {
        "largest_checkpoint_bytes"
    };
    println!(
        "{}",
        json!({"job":job,"mode":mode,"workers":4,"samples":n,"median_us":times[n/2],"p95_us":times[(n*95).div_ceil(100)-1],(size):bytes,"samples_us":times})
    );
    Ok(())
}
