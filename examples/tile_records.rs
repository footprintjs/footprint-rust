//! Compare recording pixels, an application Serde adapter and a chart projection.
use footprint_rs::{Chart, Encoding, Options, Result};
use serde::Serialize;
use std::time::Instant;
struct Image(Vec<u8>);
#[derive(Serialize)]
#[serde(transparent)]
struct Summary {
    count: usize,
    #[serde(skip)]
    image: Image,
}
fn input() -> Vec<Image> {
    (0..32)
        .map(|i| Image((0..16 * 1024).map(|j| ((i + j) % 251) as u8).collect()))
        .collect()
}
fn count(image: &Image) -> usize {
    image.0.iter().filter(|&&v| v > 127 + image.0[0]).count()
}
fn main() -> Result<()> {
    let args = std::env::args().collect::<Vec<_>>();
    let mode = &args[1];
    let encoding = match args[2].as_str() {
        "full" => Encoding::Full,
        "delta" => Encoding::Delta,
        _ => panic!("full | delta"),
    };
    let options = Options {
        encoding,
        max_concurrency: 4,
        ..Default::default()
    };
    let data = input();
    let expected = data.iter().map(count).collect::<Vec<_>>();
    assert!(expected.windows(2).all(|pair| pair[0] != pair[1]));
    let addresses = data.iter().map(|v| v.0.as_ptr()).collect::<Vec<_>>();
    let (run, elapsed) = match mode.as_str() {
        "pixels" => {
            let chart =
                Chart::<Vec<Image>>::new().map_items("batch", |_, img| Ok((count(&img), img.0)));
            let start = Instant::now();
            let result = chart.run_with(data, options)?;
            let elapsed = start.elapsed();
            for (i, (count, bytes)) in result.output.iter().enumerate() {
                assert_eq!(*count, expected[i]);
                assert_eq!(bytes.as_ptr(), addresses[i]);
            }
            (result.run, elapsed)
        }
        "summary" => {
            let chart = Chart::<Vec<Image>>::new().map_items("batch", |_, image| {
                Ok(Summary {
                    count: count(&image),
                    image,
                })
            });
            let start = Instant::now();
            let result = chart.run_with(data, options)?;
            let elapsed = start.elapsed();
            for (i, tile) in result.output.iter().enumerate() {
                assert_eq!(tile.count, expected[i]);
                assert_eq!(tile.image.0.as_ptr(), addresses[i]);
            }
            assert_eq!(result.run.state["batch"], serde_json::json!(expected));
            (result.run, elapsed)
        }
        "projected" => {
            let chart = Chart::<Vec<Image>>::new().map_items_projected(
                "batch",
                |_, image| Ok((count(&image), image)),
                |items| items.iter().map(|(score, _)| *score).collect::<Vec<_>>(),
            );
            let start = Instant::now();
            let result = chart.run_with(data, options)?;
            let elapsed = start.elapsed();
            for (i, (score, image)) in result.output.iter().enumerate() {
                assert_eq!(*score, expected[i]);
                assert_eq!(image.0.as_ptr(), addresses[i]);
            }
            assert_eq!(result.run.state["batch"], serde_json::json!(expected));
            (result.run, elapsed)
        }
        _ => panic!("pixels | summary | projected"),
    };
    assert_eq!(run.record.replay()?, run.state);
    let bytes = serde_json::to_vec(&run.record).unwrap().len();
    println!(
        "{}",
        serde_json::json!({"encoding":args[2],"mode":mode,"bytes":bytes,"tiles":expected.len(),"ns":elapsed.as_nanos(),"scores":expected,"summaryRecord":(mode!="pixels").then_some(&run.record)})
    );
    Ok(())
}
