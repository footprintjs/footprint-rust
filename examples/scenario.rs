//! Test driver. Only input and operating parameters cross this boundary.
use footprint_rs::*;
use serde_json::{Value, json};
use std::io;
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let request: Value = serde_json::from_reader(io::stdin().lock())?;
    let kind = request["kind"].as_str().ok_or("missing scenario")?;
    let input = request["input"].clone();
    let policy = request["policy"].as_str().unwrap_or("default");
    let sink = MemorySink::default();
    let journal = Journal::default();
    let mut opts = if request["reference"] == true {
        Options::reference_defaults()
    } else {
        Options::default()
    }
    .sink(sink.clone());
    if let Some(n) = request["limit"].as_u64() {
        opts.max_iterations = n as usize
    }
    if kind == "masked-failure" {
        opts = opts.redact("token");
    }
    if kind == "profile" {
        opts.capture = serde_json::from_value(request["capture"].clone())?;
        opts.track_reads = request["prefix"] == true;
        opts.encoding = serde_json::from_value(request["encoding"].clone())?;
    }
    let worker = if request["delivery"] == "worker" {
        Some(WorkerObserver::new(4, journal.clone())?)
    } else {
        None
    };
    opts = if let Some(worker) = worker.as_ref() {
        opts.observe(worker.clone())
    } else {
        opts.observe(journal.clone())
    };
    let mut result = if request["api"] == "chart" {
        let c = Chart::<i64>::new()
            .then("triple", |x| Ok(x * 3))
            .then("add", |x| Ok(x + 3));
        let r = c.run_with(input.as_i64().ok_or("integer input")?, opts)?;
        json!({"run":r.run,"output":r.output,"terminal":"complete"})
    } else {
        let f = match kind {
            "profile" => Flow::new()
                .stage("seed", |s| {
                    s.set("x", json!({"inner":[{"n":1}]}))?;
                    s.set("list", json!([1]))
                })
                .stage("use", |s| {
                    let n = s.integer("x.inner.0.n")?;
                    s.set("y", n)?;
                    s.set("list", json!([1, 2]))
                }),
            "limits" => Flow::new()
                .stage("seed", |s| s.set("n", 0))
                .stage("inc", |s| {
                    let n = s.integer("n")?;
                    s.set("n", n + 1)
                })
                .repeat_until("check", "inc", |s| Ok(s.integer("n")? >= 3)),
            "repeat" => Flow::new()
                .stage("seed", |s| s.set("n", 0))
                .subflow(
                    "inc",
                    Flow::new().stage("step", |s| {
                        let n = s.integer("input")?;
                        s.set("out", n + 1)
                    }),
                    &[("input", "n")],
                    &[("n", "out")],
                )
                .repeat_until("check", "inc", |s| Ok(s.integer("n")? >= 3)),
            "tree" => Flow::new().stage("seed", |s| s.set("n", 1)).subflow(
                "a",
                Flow::new().stage("first", |s| s.set("n", 1)).subflow(
                    "b",
                    Flow::new().stage("last", |s| s.set("x", 2)),
                    &[],
                    &[("x", "x")],
                ),
                &[],
                &[("x", "x")],
            ),
            "arithmetic" => Flow::new()
                .stage("triple", move |s| {
                    let n = input.as_i64().ok_or_else(|| Error("integer".into()))?;
                    s.set("triple", n * 3)
                })
                .stage("add", |s| {
                    let a = s.integer("triple")?;
                    s.set("add", a + 3)
                }),
            "approval" => Flow::new()
                .stage("seed", move |s| s.set("n", input.clone()))
                .pausable(
                    "ask",
                    |s| Ok(Some(json!({"n":s.integer("n")?}))),
                    |s, v| s.set("answer", v.clone()),
                ),
            "masked-failure" => Flow::new()
                .stage("seed", move |s| s.set("token", input.clone()))
                .stage("fail", |_| Err(Error("intentional".into())))
                .stage("after", |_| panic!("successor ran")),
            "failure" => {
                let f = Flow::new().stage("seed", |s| s.set("n", 1));
                let branches = vec![
                    Stage::new("a", |s| {
                        s.set("partial", 1)?;
                        Err(Error("intentional".into()))
                    }),
                    Stage::new("b", |s| s.set("ok", true)),
                ];
                let f = match policy {
                    "strict" => f.fork_with(branches, FailurePolicy::FailFast),
                    "best" => f.fork_with(branches, FailurePolicy::BestEffort),
                    _ => f.fork(branches),
                };
                f.stage("join", |s| s.set("joined", true))
            }
            "mount" => {
                let patch = request["patch"].clone();
                let child = Flow::new().stage("patch", move |s| s.set("items", patch.clone()));
                let f = Flow::new().stage("seed", move |s| s.set("items", input.clone()));
                f.subflow_with(
                    "child",
                    child,
                    Mapping::fields(&[], &[("items", "items")]).arrays(if policy == "replace" {
                        ArrayMerge::Replace
                    } else {
                        ArrayMerge::Concat
                    }),
                )
            }
            _ => return Err("unknown scenario".into()),
        };
        let mut e = f.executor(opts);
        let outcome = if let Some(saved) = request.get("checkpoint") {
            e.resume(
                serde_json::from_value(saved.clone())?,
                request["answer"].clone(),
            )
        } else {
            e.run()
        };
        let outcome = match outcome {
            Ok(Outcome::Paused(c)) if request["resume"] == "live" => {
                e.resume(c, request["answer"].clone())
            }
            x => x,
        };
        match outcome {
            Ok(Outcome::Complete(r)) => json!({"run":r,"terminal":"complete"}),
            Ok(Outcome::Paused(c)) => {
                json!({"run":e.snapshot(),"terminal":"paused","checkpoint":c})
            }
            Err(err) => {
                json!({"run":e.snapshot(),"terminal":"failed","message":err.to_string(),"at":e.failure.as_ref().map(|f|&f.runtime_stage_id)})
            }
        }
    };
    if let Some(worker) = worker {
        worker.drain()?
    }
    result["events"] = json!(journal.events());
    result["entries"] = json!(sink.entries());
    let record: Record = serde_json::from_value(result["run"]["record"].clone())?;
    if kind == "arithmetic" || kind == "approval" {
        let key = if kind == "arithmetic" {
            "add"
        } else {
            "answer"
        };
        result["history"] = json!(
            record
                .explain(key)
                .iter()
                .map(|o| o.runtime_stage_id)
                .collect::<Vec<_>>()
        );
        result["writer"] = json!(record.last_writer(key));
    }
    result["prefixes"] = json!(
        (0..=record.commit_log.len())
            .map(|n| record.after(n))
            .collect::<Result<Vec<_>>>()?
    );
    serde_json::to_writer(io::stdout().lock(), &result)?;
    Ok(())
}
