//! Accept only the chart array on stdin. The caller keeps the expected record.
mod support;
use std::io;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let chart = serde_json::from_reader(io::stdin().lock())?;
    let run = support::build(chart).run_with_limit(256)?;
    serde_json::to_writer(io::stdout().lock(), &run)?;
    Ok(())
}
