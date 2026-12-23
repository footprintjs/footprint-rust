//! One invocation per leg. Keep the exact saved bytes in a trusted host store.
#[path = "support/review.rs"]
mod review;

use footprint_rs::{Encoding, Outcome};
use review::{Catalog, Dataset, Probe, inspect, options, workflow};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    io,
    sync::{Arc, atomic::Ordering::Relaxed},
};

#[derive(Deserialize)]
struct Request {
    dataset: Dataset,
    encoding: Encoding,
    checkpoint: Option<String>,
    answer: Option<bool>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let req: Request = serde_json::from_reader(io::stdin().lock())?;
    let probe = Arc::new(Probe::default());
    let data = Catalog {
        dataset: req.dataset,
        pixels: req.checkpoint.is_none().then(|| req.dataset.generate()),
    };
    let opts = options(req.encoding, true).with_resource(data);
    let direct = if req.checkpoint.is_none() {
        req.answer
    } else {
        None
    };
    let flow = workflow(req.dataset, &opts, direct, Some(probe.clone()));
    let outcome = match req.checkpoint {
        Some(saved) => flow.resume_saved(saved.as_bytes(), json!(req.answer), opts)?,
        None => flow.start(opts)?,
    };
    let (checkpoint, run) = match outcome {
        Outcome::Paused(point) => (
            Value::String(String::from_utf8(point.save()?)?),
            Value::Null,
        ),
        Outcome::Complete(run) => {
            inspect(&run)?;
            (Value::Null, json!(run))
        }
    };
    println!(
        "{}",
        json!({
            "checkpoint":checkpoint, "run":run, "batches":probe.batches.load(Relaxed),
            "tiles":probe.tiles.load(Relaxed), "finishes":probe.finishes.load(Relaxed)
        })
    );
    Ok(())
}
