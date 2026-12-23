//! One complete, checked batch per process. Run with size, wait count and mode.
//! Optional fourth argument for L04: control, incremental, compare (same pauses), or export.
#[path = "support/l04/mod.rs"]
mod l04;
use footprint_rs::{Encoding, FailurePolicy, Flow, Options, Outcome};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Instant,
};

#[derive(Default)]
struct Counts {
    builds: AtomicUsize,
    scores: AtomicUsize,
    reviews: AtomicUsize,
    outputs: AtomicUsize,
    joins: AtomicUsize,
}

fn batch(size: usize, waits: Arc<Vec<usize>>, policy: FailurePolicy, counts: Arc<Counts>) -> Flow {
    let factory = counts.clone();
    let project = counts.clone();
    Flow::new()
        .stage("load", move |s| {
            s.set("ids", json!((0..size).collect::<Vec<_>>()))
        })
        .parallel_for_each("each", "ids", "scores", size, policy, move |_, i| {
            factory.builds.fetch_add(1, Relaxed);
            let scores = factory.clone();
            let reviews = factory.clone();
            let needs_answer = waits.binary_search(&i).is_ok();
            Ok(Flow::new()
                .stage("score", move |s| {
                    scores.scores.fetch_add(1, Relaxed);
                    let value = s.integer("item")?;
                    s.set("score", value * 2)
                })
                .pausable(
                    "review",
                    move |_| Ok(needs_answer.then(|| json!(i))),
                    move |s, answer| {
                        reviews.reviews.fetch_add(1, Relaxed);
                        s.set("score", answer.clone())
                    },
                ))
        })
        .item_output("each", move |_, state| {
            project.outputs.fetch_add(1, Relaxed);
            Ok(state["score"].clone())
        })
        .stage("join", move |s| {
            counts.joins.fetch_add(1, Relaxed);
            s.set("done", true)
        })
}

fn main() -> l04::Result<()> {
    let mut args = std::env::args().skip(1);
    let size: usize = args.next().expect("size").parse().unwrap();
    let n: usize = args.next().expect("questions").parse().unwrap();
    let mode = args.next().unwrap_or_else(|| "delta".into());
    assert!(size > 0 && n <= size);
    let waits: Arc<Vec<usize>> = Arc::new((0..n).map(|i| (2 * i + 1) * size / (2 * n)).collect());
    let policy = if mode == "best" {
        FailurePolicy::BestEffort
    } else {
        FailurePolicy::FailFast
    };
    let opts = Options {
        max_concurrency: 4,
        max_stages: size * 5 + 10,
        recording: mode != "off",
        encoding: match mode.as_str() {
            "full" => Encoding::Full,
            "delta" | "off" | "best" => Encoding::Delta,
            _ => panic!("delta, full, off or best"),
        },
        ..Options::default()
    };
    let counts = Arc::new(Counts::default());
    let f = batch(size, waits.clone(), policy, counts.clone());
    let storage = args.next();
    let compare = storage.as_deref() == Some("compare");
    let export = storage.as_deref() == Some("export");
    let mut stores = Vec::new();
    let scratch = storage.as_ref().map(|_| l04::Scratch::new()).transpose()?;
    if let Some(dir) = &scratch {
        for method in ["control", "incremental"] {
            if compare || storage.as_deref() == Some(method) || (export && method == "incremental")
            {
                let store = l04::Store::open(&dir.0.join(method), 1, method == "incremental");
                let lease = store.begin()?;
                stores.push((method, store, Some(lease)));
            }
        }
        assert!(!stores.is_empty(), "unknown L04 method");
    }
    let mut bytes = Vec::new();
    let (mut peak, mut traffic, mut save_us, mut resume_us) = (0, 0, 0, 0);
    let start = Instant::now();
    let mut out = f.start(opts.clone())?;
    let start_us = start.elapsed().as_micros();
    for (step, &i) in waits.iter().enumerate() {
        let Outcome::Paused(cp) = out else {
            panic!("missing question {i}")
        };
        assert_eq!(cp.pause_data, i);
        assert_eq!(counts.outputs.load(Relaxed), 0);
        let t = Instant::now();
        cp.save_into(&mut bytes)?;
        for (_, store, lease) in &mut stores {
            assert_eq!(store.save(lease.take().unwrap(), &bytes)?, step as u64 + 1);
        }
        save_us += t.elapsed().as_micros();
        peak = peak.max(bytes.len());
        traffic += bytes.len();
        drop(cp);
        let t = Instant::now();
        for (_, store, lease) in &mut stores {
            if export {
                assert!(store.export(step as u64 + 1)? == bytes);
            }
            if compare {
                let mut restored = Vec::new();
                *lease = Some(store.claim(step as u64 + 1, &mut restored)?);
                assert!(restored == bytes, "different checkpoint at {step}");
            } else {
                bytes.clear();
                *lease = Some(store.claim(step as u64 + 1, &mut bytes)?);
            }
        }
        out = f.resume_saved(&bytes, json!(3 * size + i), opts.clone())?;
        if matches!(out, Outcome::Complete(_)) {
            for (_, store, lease) in &mut stores {
                store.finish(lease.take().unwrap())?;
            }
        }
        resume_us += t.elapsed().as_micros();
    }
    let r = out.complete()?;
    let elapsed_us = start.elapsed().as_micros();
    assert_eq!(counts.builds.load(Relaxed), size + n);
    assert_eq!(counts.scores.load(Relaxed), size);
    assert_eq!(counts.reviews.load(Relaxed), n);
    assert_eq!(counts.outputs.load(Relaxed), size);
    assert_eq!(counts.joins.load(Relaxed), 1);
    assert_eq!(r.children.len(), size);
    assert_eq!(r.state["done"], true);
    assert_eq!(r.state["scores"].as_array().unwrap().len(), size);
    for i in 0..size {
        let expected = if waits.binary_search(&i).is_ok() {
            3 * size + i
        } else {
            2 * i
        };
        assert_eq!(r.state["scores"][i], expected);
    }
    if opts.recording {
        assert_eq!(r.state, r.record.replay()?);
    }
    let mut metrics = json!({"size":size,"questions":n,"mode":mode,"elapsed_us":elapsed_us,
        "start_us":start_us,"save_us":save_us,"resume_us":resume_us,
        "largest_bytes":peak,"total_bytes":traffic});
    for (method, store, _) in stores {
        metrics[method] = json!(store.stats);
    }
    println!("{metrics}");
    Ok(())
}
