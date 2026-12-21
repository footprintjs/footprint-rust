//! The application owns the buffer. A stable reference and small summaries enter the record.
use footprint_rs::{Error, Flow, Stage};
use serde_json::json;
use std::{collections::HashMap, sync::Arc};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let samples: Vec<u8> = (0..=255).cycle().take(1 << 20).collect();
    let bytes = samples.len();
    let buffers = Arc::new(HashMap::from([("sample-1", samples)]));
    let mut branches = Vec::new();
    for (id, range) in [("left", 0..bytes / 2), ("right", bytes / 2..bytes)] {
        let buffers = Arc::clone(&buffers);
        branches.push(Stage::new(id, move |s| {
            let data = s
                .read("source.artifact")?
                .as_str()
                .and_then(|key| buffers.get(key))
                .ok_or_else(|| Error("unknown input buffer".into()))?;
            let sum: u64 = data[range.clone()].iter().copied().map(u64::from).sum();
            s.set("sum", sum)
        }));
    }
    let run = Flow::new()
        .stage("input", move |s| {
            s.set("source", json!({"artifact":"sample-1","bytes":bytes}))
        })
        .fork(branches)
        .stage("join", |s| {
            let total = s.integer("runs.left.sum")? + s.integer("runs.right.sum")?;
            s.set("total", total)
        })
        .run()?;
    assert_eq!(run.state["total"], 133_693_440);
    println!("{}", serde_json::to_string_pretty(&run)?);
    Ok(())
}
