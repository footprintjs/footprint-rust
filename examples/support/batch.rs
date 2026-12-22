use footprint_rs::{FailurePolicy, Flow};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

#[derive(Default)]
pub struct Counts {
    pub factories: AtomicUsize,
    pub started: AtomicUsize,
    pub projected: AtomicUsize,
}

pub fn batch(counts: Arc<Counts>) -> Flow {
    let builds = counts.clone();
    Flow::new()
        .stage("load", |s| {
            s.set("ids", json!((0..1000).collect::<Vec<_>>()))
        })
        .parallel_for_each(
            "each",
            "ids",
            "scores",
            1000,
            FailurePolicy::FailFast,
            move |_, i| {
                builds.factories.fetch_add(1, Relaxed);
                let starts = builds.clone();
                Ok(Flow::new()
                    .stage("score", move |s| {
                        starts.started.fetch_add(1, Relaxed);
                        let id = s.integer("item")?;
                        s.set("score", id * 2)
                    })
                    .pausable(
                        "review",
                        move |_| Ok(matches!(i, 7 | 301 | 999).then(|| json!(i))),
                        |s, answer| s.set("score", answer.clone()),
                    ))
            },
        )
        .item_output("each", move |_, state| {
            counts.projected.fetch_add(1, Relaxed);
            Ok(state["score"].clone())
        })
        .stage("joined", |s| s.set("done", true))
}
