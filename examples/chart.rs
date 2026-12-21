//! Accept only the chart array on stdin. The caller keeps the expected record.
mod support;
use std::io;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let input: serde_json::Value = serde_json::from_reader(io::stdin().lock())?;
    let qualify_branches = input.get("qualified").is_some_and(|q| q == true);
    let chart = serde_json::from_value(if qualify_branches {
        input["chart"].clone()
    } else {
        input
    })?;
    let run = support::build(chart).run_with(footprint_rs::Options {
        qualify_branches,
        max_stages: 256,
        ..Default::default()
    })?;
    serde_json::to_writer(io::stdout().lock(), &run)?;
    Ok(())
}
