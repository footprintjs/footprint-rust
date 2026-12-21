//! Run with cargo bench --bench recording. Setup and JSON serialization are untimed.
use footprint_rs::{Chart, Flow, Options};
use serde_json::json;
use std::{hint::black_box, time::Instant};

fn measure(label: &str, flow: Flow, runs: u32) {
    let recorded = flow.run().unwrap();
    assert_eq!(flow.run_unrecorded().unwrap(), recorded.state);
    let size = serde_json::to_vec(&recorded.record).unwrap().len();
    compare(label, size, runs, |recording| {
        if recording {
            black_box(flow.run().unwrap());
        } else {
            black_box(flow.run_unrecorded().unwrap());
        }
    })
}

fn compare(label: &str, size: usize, runs: u32, sample: impl Fn(bool)) {
    let mut times = [Vec::new(), Vec::new()];
    for i in 0..12 {
        for mode in [i % 2, 1 - i % 2] {
            let start = Instant::now();
            for _ in 0..runs {
                sample(mode == 1)
            }
            let ns = start.elapsed().as_secs_f64() * 1e9 / f64::from(runs);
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
    let chart = Chart::new()
        .then("seed", |v: u32| Ok(v))
        .then("before", Ok)
        .then("bump", |v| Ok(v + 3));
    let r = chart.run(2).unwrap();
    assert_eq!(r.output, 5);
    assert_eq!(r.run.state, r.run.record.replay().unwrap());
    let size = serde_json::to_vec(&r.run.record).unwrap().len();
    compare("typed chart with three stages", size, 10_000, |recording| {
        black_box(
            chart
                .run_with(
                    black_box(2),
                    Options {
                        recording,
                        ..Default::default()
                    },
                )
                .unwrap(),
        );
    });
    let bytes = vec![0u8; 1 << 20];
    let projection = Chart::<&[u8]>::new().then_projected("samples", Ok, |v| ("sample-1", v.len()));
    let result = projection.run(&bytes).unwrap();
    assert_eq!(result.output.as_ptr(), bytes.as_ptr());
    let size = serde_json::to_vec(&result.run.record).unwrap().len();
    compare(
        "typed chart with borrowed 1 MiB slice",
        size,
        10_000,
        |recording| {
            black_box(
                projection
                    .run_with(
                        black_box(&bytes),
                        Options {
                            recording,
                            ..Default::default()
                        },
                    )
                    .unwrap(),
            );
        },
    );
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
