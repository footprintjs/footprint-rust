//! Same computation for the streamed recovery example and the timed controls.
// Import the Phase O scorer without running its separate review workflow.
#[allow(dead_code)]
#[path = "review.rs"]
pub mod review;

use footprint_rs::{
    Flow, Key, Options, Result,
    strategy::{Execution, WorkloadInfo},
};
use review::{Counts, Dataset, TILES, WORKERS};
use std::{borrow::Cow, ops::Range, sync::Arc};

pub const TOTAL: Key<Counts> = Key::new("summary");

pub fn info(dataset: Dataset) -> WorkloadInfo {
    let mut info = WorkloadInfo::new(dataset.id(), TILES);
    info.bytes_per_item = Some(dataset.width());
    info
}

/// A host may provide only the current window. The benchmark uses a
/// prebuilt buffer for equal inputs with generation outside the timer.
pub fn scoring(
    config: Execution,
    dataset: Dataset,
    info: WorkloadInfo,
    source: Option<Arc<[u8]>>,
    before: impl Fn(Range<usize>) -> Result<()> + Send + Sync + 'static,
) -> Result<Flow> {
    let width = dataset.width();
    Flow::new()
        .execution(config)
        .workload("score", info, move |s, range| {
            before(range.clone())?;
            let previous = s.optional(TOTAL)?.unwrap_or(Counts {
                processed: 0,
                review_count: 0,
            });
            assert_eq!(previous.processed, range.start);
            let bytes = range.start * width..range.end * width;
            let window: Cow<'_, [u8]> = match &source {
                Some(all) => Cow::Borrowed(&all[bytes]),
                None => Cow::Owned(bytes.map(|i| ((i / width + i % 256) % 251) as u8).collect()),
            };
            let tiles = window.chunks_exact(width).collect();
            let ctx = s.context().clone();
            let batch = review::chart(Some(&ctx), None).run_with(
                tiles,
                Options {
                    max_concurrency: WORKERS,
                    recording: false,
                    timeout: ctx.remaining(),
                    ..Options::default()
                },
            )?;
            let Counts {
                processed,
                review_count,
            } = batch.output;
            s.put(
                TOTAL,
                Counts {
                    processed: previous.processed + processed,
                    review_count: previous.review_count + review_count,
                },
            )
        })
}
