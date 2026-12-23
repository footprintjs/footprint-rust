//! N03. Scoped reuse across repeated calls on a fixed, borrowed input.
//! No worker or input outlives this experiment.
#[path = "support/pixels.rs"]
mod pixels;
use pixels::*;
use std::{sync::mpsc, thread, time::Instant};

fn repeated(data: &[Vec<u8>], batches: usize, reuse: bool) -> Vec<Vec<usize>> {
    if !reuse {
        return (0..batches).map(|_| plain(data)).collect();
    }
    thread::scope(|scope| {
        let width = data.len().div_ceil(4);
        let workers = data
            .chunks(width)
            .enumerate()
            .map(|(k, chunk)| {
                let (start, requested) = mpsc::sync_channel::<()>(1);
                let (finish, ready) = mpsc::sync_channel(1);
                scope.spawn(move || {
                    while requested.recv().is_ok() {
                        let scores = chunk
                            .iter()
                            .enumerate()
                            .map(|(j, t)| score(k * width + j, t))
                            .collect::<Vec<_>>();
                        if finish.send(scores).is_err() {
                            break;
                        }
                    }
                });
                (start, ready)
            })
            .collect::<Vec<_>>();
        (0..batches)
            .map(|_| {
                for (start, _) in &workers {
                    start.send(()).unwrap();
                }
                workers
                    .iter()
                    .flat_map(|(_, ready)| ready.recv().unwrap())
                    .collect()
            })
            .collect()
    })
}
fn main() {
    let args: Vec<_> = std::env::args().collect();
    let reuse = match args[1].as_str() {
        "fresh" => false,
        "reuse" => true,
        _ => panic!("fresh | reuse"),
    };
    let width = args[2].parse().unwrap();
    let data = tiles(64, width);
    let expected = oracle(&data);
    let batches = 32;
    assert_eq!(repeated(&data, 2, reuse), vec![expected.clone(); 2]);
    let start = Instant::now();
    let scores = repeated(&data, batches, reuse);
    let ns = start.elapsed().as_nanos();
    assert_eq!(scores, vec![expected; batches]);
    println!(
        "{}",
        serde_json::json!({"mode":args[1],"width":width,"batches":batches,"ns":ns})
    );
}
