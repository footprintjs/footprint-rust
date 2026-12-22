//! One invocation processes one leg. The host stores the returned checkpoint
//! and supplies it to a fresh process with the approval for that item.
use footprint_rs::{Checkpoint, Encoding, Options, Outcome};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    io,
    sync::{Arc, atomic::Ordering::Relaxed},
};

#[derive(Deserialize)]
struct Request {
    encoding: Encoding,
    checkpoint: Option<Checkpoint>,
    answer: Option<usize>,
}
#[path = "support/batch.rs"]
mod workload;
use workload::{Counts, batch};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let input: Request = serde_json::from_reader(io::stdin().lock())?;
    let counts = Arc::new(Counts::default());
    let f = batch(counts.clone());
    let opts = Options {
        encoding: input.encoding,
        max_concurrency: 4,
        ..Options::default()
    };
    let outcome = match (input.checkpoint, input.answer) {
        (None, None) => f.start(opts)?,
        (Some(cp), Some(answer)) => f.resume(cp, json!(answer), opts)?,
        _ => return Err("checkpoint and answer must be supplied together".into()),
    };
    let mut result = match outcome {
        Outcome::Paused(cp) => {
            assert!(!cp.state().unwrap().contains_key("scores"));
            json!({"checkpoint":cp})
        }
        Outcome::Complete(r) => {
            assert_eq!(r.children.len(), 1000);
            for child in r.children.values() {
                assert_eq!(child.record.replay()?, child.state);
                assert_eq!(
                    child
                        .record
                        .commit_log
                        .iter()
                        .filter(|b| b.runtime_stage_id.contains("/score#"))
                        .count(),
                    1
                );
            }
            assert_eq!(r.record.replay()?, r.state);
            json!({"record":r.record,"state":r.state})
        }
    };
    result["counts"] = Value::from([
        counts.factories.load(Relaxed),
        counts.started.load(Relaxed),
        counts.projected.load(Relaxed),
    ]);
    serde_json::to_writer(io::stdout().lock(), &result)?;
    Ok(())
}
