//! Application code for the image review example. No engine changes or shared
//! worker pool. The host owns the buffers and assigns immutable dataset IDs.
use footprint_rs::{
    Chart, Context, Encoding, Error, Flow, Key, Mapping, Options, Record, Result, Run,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

pub const TILES: usize = 1_000;
pub const WORKERS: usize = 4;
const SOURCE: Key<String> = Key::new("source");
const SUMMARY: Key<Counts> = Key::new("summary");
const HISTORY: Key<Record> = Key::new("chartRecord");

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Dataset {
    Mixed,
    Wide,
    Clear,
}

impl Dataset {
    pub fn id(self) -> &'static str {
        match self {
            Self::Mixed => "synthetic-tiles-v1",
            Self::Wide => "synthetic-wide-v1",
            Self::Clear => "synthetic-clear-v1",
        }
    }
    pub fn width(self) -> usize {
        if self == Self::Wide { 16_384 } else { 256 }
    }
    // Repeat the same 256-pixel signal for the large-input control.
    pub fn generate(self) -> Arc<[u8]> {
        let width = self.width();
        (0..TILES * width)
            .map(|n| {
                if self == Self::Clear {
                    255
                } else {
                    ((n / width + n % 256) % 251) as u8
                }
            })
            .collect()
    }
}

// A real host would query its immutable object catalog for the requested version.
// On restart the host can check metadata without loading the underlying bytes.
#[derive(Clone)]
pub struct Catalog {
    pub dataset: Dataset,
    pub pixels: Option<Arc<[u8]>>,
}
impl Catalog {
    fn check(&self, id: &str) -> Result<()> {
        if id != self.dataset.id() {
            return Err(Error("dataset version changed".into()));
        }
        Ok(())
    }
    fn open(&self, id: &str) -> Result<Vec<&[u8]>> {
        self.check(id)?;
        let pixels = self
            .pixels
            .as_deref()
            .ok_or_else(|| Error("pixels unavailable".into()))?;
        let width = self.dataset.width();
        if pixels.len() != TILES * width {
            return Err(Error("bad dataset length".into()));
        }
        Ok(pixels.chunks_exact(width).collect())
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Counts {
    pub processed: usize,
    pub review_count: usize,
}

pub fn flagged(tile: &[u8]) -> bool {
    tile.iter().filter(|&&p| p > 127).count() * 256 < 125 * tile.len()
}
pub fn reduce(flags: &[bool]) -> Counts {
    Counts {
        processed: flags.len(),
        review_count: flags.iter().filter(|&&f| f).count(),
    }
}

// Optional observations for the tests. Timed runs do not count worker calls.
type Check = Box<dyn Fn(usize) -> Result<()> + Send + Sync>;
#[derive(Default)]
pub struct Probe {
    pub batches: AtomicUsize,
    pub tiles: AtomicUsize,
    pub finishes: AtomicUsize,
    pub before_score: Option<Check>,
}

pub fn chart<'a>(
    parent: Option<&'a Context>,
    probe: Option<&'a Probe>,
) -> Chart<'a, Vec<&'a [u8]>, Counts> {
    Chart::new()
        .map_items_projected(
            "tiles",
            move |i, tile: &[u8]| {
                if let Some(ctx) = parent {
                    ctx.check()?;
                }
                if let Some(p) = probe {
                    p.tiles.fetch_add(1, Relaxed);
                    if let Some(check) = &p.before_score {
                        check(i)?;
                    }
                }
                Ok(flagged(tile))
            },
            |flags| flags.len(),
        )
        .then("counts", |flags| Ok(reduce(&flags)))
}

pub fn options(encoding: Encoding, recording: bool) -> Options {
    Options {
        encoding,
        recording,
        max_concurrency: WORKERS,
        revision: "image-review-v1".into(),
        ..Options::default()
    }
}

pub fn workflow(
    dataset: Dataset,
    opts: &Options,
    direct: Option<bool>,
    probe: Option<Arc<Probe>>,
) -> Flow {
    // A standalone Chart has its own execution context. Forward only the
    // policies relevant here. Never capture the pixel resource in the flow.
    let (encoding, recording, max_concurrency) =
        (opts.encoding, opts.recording, opts.max_concurrency);
    let cancel = opts.cancel.clone();
    let scoring = probe.clone();
    let child = Flow::new().stage("compute", move |s| {
        let source = s.value(SOURCE)?;
        let ctx = s.context().clone();
        ctx.check()?;
        if let Some(p) = &scoring {
            p.batches.fetch_add(1, Relaxed);
        }
        let tiles = s.resource::<Catalog>()?.open(&source)?;
        let policy = Options {
            encoding,
            recording,
            max_concurrency,
            cancel: cancel.clone(),
            timeout: ctx.remaining(),
            ..Options::default()
        };
        let execution = chart(Some(&ctx), scoring.as_deref()).run_with(tiles, policy)?;
        ctx.check()?;
        if recording {
            s.put(HISTORY, execution.run.record)?;
        }
        s.put(SUMMARY, execution.output)
    });

    Flow::new()
        .stage("load", move |s| s.set("batchId", dataset.id()))
        .subflow_with(
            "score",
            child,
            Mapping::fields(&[("source", "batchId")], &[("summary", "summary")]),
        )
        .pausable(
            "review",
            move |s| {
                let count = s.value(SUMMARY)?.review_count;
                if count == 0 || direct.is_some() {
                    s.set("approved", count == 0 || direct == Some(true))?;
                    Ok(None)
                } else {
                    Ok(Some(json!({"id":"approve","count":count})))
                }
            },
            |s, answer| {
                let id = s.value(Key::<String>::new("batchId"))?;
                s.resource::<Catalog>()?.check(&id)?;
                let approved = answer
                    .as_bool()
                    .ok_or_else(|| Error("expected a boolean decision".into()))?;
                s.set("approved", approved)
            },
        )
        .stage("finish", move |s| {
            let accepted = s.value(Key::<bool>::new("approved"))?;
            if let Some(p) = &probe {
                p.finishes.fetch_add(1, Relaxed);
            }
            s.set("decision", if accepted { "accepted" } else { "rejected" })
        })
}

// Follow the mount and its locally scoped typed record. Only the child stores
// that record, so the parent state contains only the business result.
pub fn inspect(run: &Run) -> Result<Counts> {
    let child = run
        .subflow("score")
        .ok_or_else(|| Error("missing score child".into()))?;
    let chart = child.value(HISTORY)?;
    let computed = chart.replay()?;
    let counts = run.value(SUMMARY)?;
    if run.record.replay()? != run.state
        || child.record.replay()? != child.state
        || child.value(SUMMARY)? != counts
        || child.state.get("source") != run.state.get("batchId")
        || computed.get("tiles") != Some(&json!(counts.processed))
        || computed.get("counts") != Some(&json!(counts))
    {
        return Err(Error("inconsistent image history".into()));
    }
    Ok(counts)
}
