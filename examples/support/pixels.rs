use std::thread;
pub fn tiles(n: usize, width: usize) -> Vec<Vec<u8>> {
    (0..n)
        .map(|i| {
            (0..width)
                .map(|j| ((i * 7 + j * 13 + j / 9) % 251) as u8)
                .collect()
        })
        .collect()
}
pub fn score(i: usize, tile: &[u8]) -> usize {
    let threshold = (i % 197 + 20) as u8;
    tile.iter().filter(|&&v| v > threshold).count()
}
pub fn oracle(data: &[Vec<u8>]) -> Vec<usize> {
    data.iter()
        .enumerate()
        .map(|(i, t)| {
            t.iter()
                .map(|&v| usize::from(usize::from(v) > 20 + i % 197))
                .sum()
        })
        .collect()
}
pub fn plain(data: &[Vec<u8>]) -> Vec<usize> {
    thread::scope(|s| {
        let width = data.len().div_ceil(4);
        let workers = data
            .chunks(width)
            .enumerate()
            .map(|(k, chunk)| {
                s.spawn(move || {
                    chunk
                        .iter()
                        .enumerate()
                        .map(|(j, t)| score(k * width + j, t))
                        .collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();
        workers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect()
    })
}
