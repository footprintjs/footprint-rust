//! Warm up once, then take checked samples in the same process. Keep all input construction and verification outside the sample.
use footprint_rs::{Chart, FailurePolicy, Flow, Options, Result, Run};
use serde_json::json;
use std::{hint::black_box, sync::Arc};

mod pixels;
use pixels::*;
pub fn record_size(run: &Run) -> Result<usize> {
    assert_eq!(run.record.replay()?, run.state);
    let mut bytes = serde_json::to_vec(&run.record).unwrap().len();
    for child in run.children.values() {
        bytes += record_size(child)?;
    }
    Ok(bytes)
}

pub fn sample(
    iterations: usize,
    mut meter: impl FnMut(&mut dyn FnMut() -> Result<()>) -> Result<serde_json::Value>,
) -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let mode = &args[1];
    let n = args[2].parse().unwrap();
    let width = args[3].parse().unwrap();
    let data = Arc::new(tiles(n, width));
    let expected = oracle(&data);
    let options = Options {
        max_concurrency: 4,
        recording: mode != "off",
        ..Options::default()
    };
    let chart = Chart::<Vec<&[u8]>>::new().map_items("scores", |i, t| Ok(score(i, t)));
    let projected = Chart::<Vec<&[u8]>>::new().map_items_projected(
        "scores",
        |i, t| Ok(score(i, t)),
        |scores| scores.to_vec(),
    );
    let source = data.clone();
    let flow = Flow::new()
        .stage("input", move |s| {
            s.set("ids", json!((0..n).collect::<Vec<_>>()))
        })
        .parallel_for_each(
            "tiles",
            "ids",
            "scores",
            n,
            FailurePolicy::BestEffort,
            move |_, i| {
                let data = source.clone();
                Ok(Flow::new().stage("count", move |s| {
                    let j = s.integer("item")? as usize;
                    assert_eq!(j, i);
                    s.set("count", score(j, black_box(&data[j])))
                }))
            },
        )
        .item_output("tiles", |_, state| Ok(state["count"].clone()));

    let mut samples = Vec::with_capacity(iterations);
    let mut bytes = 0;
    for i in 0..=iterations {
        let mut record = None;
        let mut scores = None;
        let mut input = matches!(mode.as_str(), "off" | "delta" | "projected")
            .then(|| data.iter().map(Vec::as_slice).collect());
        let opts = options.clone();
        let mut opts = Some(opts);
        let mut task = || {
            match mode.as_str() {
                "plain" => scores = Some(plain(black_box(&data))),
                "off" | "delta" | "projected" => {
                    let selected = if mode == "projected" {
                        &projected
                    } else {
                        &chart
                    };
                    let result = selected
                        .run_with(black_box(input.take().unwrap()), opts.take().unwrap())?;
                    scores = Some(result.output);
                    record = Some(result.run);
                }
                "flow" => record = Some(flow.run_with(opts.take().unwrap())?),
                _ => panic!("plain | off | delta | projected | flow"),
            }
            Ok(())
        };
        if i == 0 {
            task()?;
        } else {
            samples.push(meter(&mut task)?);
        }
        if let Some(actual) = scores {
            assert_eq!(actual, expected);
        }
        if let Some(run) = record {
            if options.recording {
                assert_eq!(run.state["scores"], json!(expected));
                let size = record_size(&run)?;
                if i > 0 {
                    assert_eq!(bytes, size);
                }
                bytes = size;
            } else {
                assert!(run.record.commit_log.is_empty());
            }
        }
    }
    samples.sort_unstable_by_key(|s| s["ns"].as_u64());
    println!(
        "{}",
        json!({"mode":mode,"n":n,"width":width,"record_bytes":bytes,"measurement":samples[iterations/2],"iterations":iterations,"sum":expected.iter().sum::<usize>()})
    );
    Ok(())
}
