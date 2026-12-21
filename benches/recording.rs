//! Run with cargo bench --bench recording. Setup and JSON serialization are untimed.
use footprint_rs::Flow;
use serde_json::json;
use std::{hint::black_box, time::Instant};

fn sample(flow: &Flow, recording: bool, runs: u32) -> f64 {
    let start = Instant::now();
    if recording {
        for _ in 0..runs {
            black_box(flow.run().unwrap());
        }
    } else {
        for _ in 0..runs {
            black_box(flow.run_unrecorded().unwrap());
        }
    }
    start.elapsed().as_secs_f64() * 1e9 / f64::from(runs)
}

fn measure(label: &str, flow: Flow, runs: u32) {
    let recorded = flow.run().unwrap();
    assert_eq!(flow.run_unrecorded().unwrap(), recorded.state);
    let size = serde_json::to_vec(&recorded.record).unwrap().len();
    let mut times = [Vec::new(), Vec::new()];
    for i in 0..12 {
        for mode in [i % 2, 1 - i % 2] {
            let ns = sample(&flow, mode == 1, runs);
            if i != 0 {
                times[mode].push(ns);
            }
        }
    }
    let [off, on] = times.map(|mut v| {
        v.sort_by(f64::total_cmp);
        v[v.len() / 2]
    });
    println!(
        "{label}: off {off:.0} ns, on {on:.0} ns, {:.2}x, {size} record bytes",
        on / off
    );
}

fn main() {
    let scalar = Flow::new()
        .stage("seed", |s| s.set("units", 2))
        .stage("save", |s| {
            let n = s.integer("units")?;
            s.set("before", n)
        })
        .stage("bump", |s| {
            let n = s.integer("units")?;
            s.set("units", n + 3)
        });
    measure("three scalar stages", scalar, 10_000);
    let text = "a".repeat(1024 * 1024);
    measure(
        "1 MiB inline string",
        Flow::new().stage("load", move |s| s.set("data", text.clone())),
        50,
    );
    let reference = json!({"artifact":"sample-1","bytes":1024*1024});
    measure(
        "artifact reference",
        Flow::new().stage("load", move |s| s.set("data", reference.clone())),
        10_000,
    );
}
