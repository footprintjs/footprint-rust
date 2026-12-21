//! Run with cargo run --example inspection. stdout is one Foottrace record.
use footprint_rs::{Chart, Result};
use serde::Serialize;

// This type deliberately implements neither Serialize nor Clone.
struct Samples<'a> {
    id: &'a str,
    bytes: &'a [u8],
}
#[derive(Serialize)]
struct Report {
    mean: f64,
    clipped: usize,
}

#[derive(Debug, PartialEq, Serialize)]
enum Disposition {
    Accept,
    Review { clipped: usize },
}

fn main() -> Result<()> {
    let buffer: Vec<_> = (0..=255u8).cycle().take(1 << 20).collect();
    let limit = 4000;
    let chart = Chart::<Samples<'_>>::new()
        .then_projected("load", Ok, |sample| {
            (sample.id.to_owned(), sample.bytes.len())
        })
        .fork(
            ("mean", |s| {
                let sum: u64 = s.bytes.iter().copied().map(u64::from).sum();
                Ok(sum as f64 / s.bytes.len() as f64)
            }),
            ("clipped", |s| {
                Ok(s.bytes.iter().filter(|&&b| b == 255).count())
            }),
        )
        .then("summarize", |(mean, clipped)| Ok(Report { mean, clipped }))
        .branch(
            "route",
            |r| r.clipped > limit,
            ("review", |r| Ok(Disposition::Review { clipped: r.clipped })),
            ("accept", |_| Ok(Disposition::Accept)),
        );

    let result = chart.run(Samples {
        id: "sample-1",
        bytes: &buffer,
    })?;
    assert_eq!(result.output, Disposition::Review { clipped: 4096 });
    assert_eq!(result.run.record.replay()?, result.run.state);
    println!("{}", serde_json::to_string(&result.run.record).unwrap());
    Ok(())
}
