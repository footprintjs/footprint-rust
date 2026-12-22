//! Deterministic companion to scripts/b05/check.mjs. The slow callback cannot
//! finish until the caller explicitly releases it (or the watchdog fires).
use footprint_rs::*;
use serde_json::{Value, json};
use std::{
    io,
    sync::{Mutex, mpsc::channel},
    time::Duration,
};

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let input: Value = serde_json::from_reader(io::stdin())?;
    let fast = input["fast"] == true;
    let encoding = if input["mode"] == "delta" {
        Encoding::Delta
    } else {
        Encoding::Full
    };
    let policy = if fast {
        FailurePolicy::FailFast
    } else {
        FailurePolicy::BestEffort
    };
    let (ready, started) = channel();
    let (release, held) = channel();
    let (tell, done) = channel();
    let (started, held) = (Mutex::new(started), Mutex::new(held));
    let watchdog = Duration::from_secs(5);
    let flow = Flow::new()
        .stage("seed", |s| s.set("n", 1))
        .fork_with(
            vec![
                Stage::new("slow", move |s| {
                    s.set("before", 1)?;
                    ready.send(()).unwrap();
                    let released = held.lock().unwrap().recv_timeout(watchdog).is_ok();
                    let result = s.set("after", 2);
                    tell.send((released, result.is_err())).unwrap();
                    result
                }),
                Stage::new("bad", move |s| {
                    started.lock().unwrap().recv_timeout(watchdog).unwrap();
                    s.set("bad", "partial")?;
                    Err(Error("boom".into()))
                }),
            ],
            policy,
        )
        .stage("join", |s| s.set("joined", true));
    let sink = MemorySink::default();
    let mut executor = flow.executor(
        Options {
            encoding,
            max_concurrency: 2,
            ..Default::default()
        }
        .sink(sink.clone()),
    );
    if !fast {
        release.send(())?;
    }
    let error = executor.run().err().map(|e| e.0);
    let entries = sink.entries();
    if fast {
        release.send(())?;
    }
    let (released, refused) = done.recv_timeout(watchdog)?;
    assert!(released);
    assert_eq!(entries, sink.entries());
    let run = executor.snapshot().unwrap();
    assert_eq!(run.state, run.record.replay()?);
    serde_json::to_writer(
        io::stdout(),
        &json!({
            "entries": entries, "state": run.state, "error": error, "refused":refused,
            "at":executor.failure.as_ref().map(|f| &f.runtime_stage_id)
        }),
    )?;
    Ok(())
}
