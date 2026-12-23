//! Run with plain, off, delta, projected or flow, then tile count and bytes per tile.
#[path = "support/tiles.rs"]
mod tiles;
fn main() -> footprint_rs::Result<()> {
    tiles::sample(31, |task| {
        let start = std::time::Instant::now();
        task()?;
        Ok(serde_json::json!({"ns":start.elapsed().as_nanos()}))
    })
}
