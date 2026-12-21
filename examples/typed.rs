//! Compute two partial sums over the same borrowed bytes, then join in Rust.
use footprint_rs::{Error, Flow, Key, Options, Result, Stage};
use serde::{Deserialize, Serialize};
use std::ops::Range;

struct Samples(Box<[u8]>);

#[derive(Serialize, Deserialize)]
struct Input {
    artifact: String,
}

#[derive(Serialize, Deserialize)]
struct Summary {
    total: u64,
    count: usize,
}

const SOURCE: Key<String> = Key::new("source");
const PARTIAL: Key<u64> = Key::new("partial");
const LEFT: Key<u64> = Key::new("runs.left.partial");
const RIGHT: Key<u64> = Key::new("runs.right.partial");
const SUMMARY: Key<Summary> = Key::new("summary");
const MEAN: Key<f64> = Key::new("mean");

fn worker(name: &'static str, range: Range<usize>) -> Stage {
    Stage::new(name, move |s| {
        let bytes = &s.resource::<Samples>()?.0;
        let slice = bytes
            .get(range.clone())
            .ok_or_else(|| Error("invalid sample range".into()))?;
        let sum = slice.iter().copied().map(u64::from).sum();
        s.put(PARTIAL, sum)
    })
}

fn main() -> Result<()> {
    let size = 1 << 20;
    let samples = Samples((0..=255).cycle().take(size).collect());
    let options = Options::default().with_resource(samples).try_input(Input {
        artifact: "sample-1".into(),
    })?;
    let flow = Flow::new()
        .stage("load", |s| {
            let input: Input = s.input()?;
            s.put(SOURCE, input.artifact)
        })
        .fork(vec![
            worker("left", 0..size / 2),
            worker("right", size / 2..size),
        ])
        .stage("combine", |s| {
            let total = s.value(LEFT)? + s.value(RIGHT)?;
            let count = s.resource::<Samples>()?.0.len();
            s.put(SUMMARY, Summary { total, count })
        })
        .map("average", SUMMARY, MEAN, |summary| {
            Ok(summary.total as f64 / summary.count as f64)
        });
    let run = flow.run_with(options)?;
    let mean = run.value(MEAN)?;
    assert_eq!(mean, 127.5);
    assert_eq!(run.state, run.record.replay()?);
    let bytes = serde_json::to_vec(&run.record).unwrap().len();
    println!("{size} input bytes, {bytes} record bytes, mean {mean}");
    Ok(())
}
