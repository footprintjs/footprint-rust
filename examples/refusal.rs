//! One process per leg. Only the caller knows future replies.
use footprint_rs::{FailureKind, FailurePolicy, Flow, Options, Outcome, Retry, Scope, Stage};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

static JOINS: AtomicUsize = AtomicUsize::new(0);
static REVIEWS: AtomicUsize = AtomicUsize::new(0);
static SIBLINGS: AtomicUsize = AtomicUsize::new(0);

fn ask(s: &mut Scope<'_>) -> footprint_rs::Result<()> {
    let answer = s.interrupt("review")?;
    REVIEWS.fetch_add(1, Relaxed);
    if answer["by"] != "assigned" {
        return Err(s.refuse_answer("wrong_reviewer"));
    }
    s.set("approved", answer["value"].clone())
}

fn child() -> Flow {
    Flow::new().stage("ask", ask)
}

fn chart(kind: &str) -> Flow {
    let flow = Flow::new().stage("seed", |s| s.set("items", json!([1])));
    let branches = || {
        vec![
            Stage::new("a", ask),
            Stage::new("b", |s| {
                SIBLINGS.fetch_add(1, Relaxed);
                s.set("done", true)
            }),
        ]
    };
    let flow = match kind {
        "root" => flow.stage("ask", ask),
        "retry" => flow
            .then(Stage::new("ask", ask).retry(Retry::new(3)))
            .catch_error("problem"),
        "lazy" => flow.lazy_subflow("sub", || Ok(child()), &[], &[("approved", "approved")]),
        "batch" => flow.parallel_for_each(
            "each",
            "items",
            "out",
            1,
            FailurePolicy::BestEffort,
            |_, _| Ok(child()),
        ),
        "fork" => flow.fork_with(branches(), FailurePolicy::BestEffort),
        "selector" => flow.select_with(
            "pick",
            |_| Ok(vec!["a".into(), "b".into()]),
            branches(),
            FailurePolicy::BestEffort,
        ),
        _ => panic!("unknown chart"),
    };
    flow.stage("join", |s| {
        JOINS.fetch_add(1, Relaxed);
        s.set("joined", true)
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let request: Value = serde_json::from_reader(std::io::stdin().lock())?;
    let flow = chart(request["kind"].as_str().ok_or("missing chart")?);
    let mut e = flow.executor(Options::default());
    let result = match request.get("save") {
        Some(save) => e.resume(
            serde_json::from_value(save.clone())?,
            request["answer"].clone(),
        ),
        None => e.run(),
    };
    let mut output = match result {
        Ok(Outcome::Paused(p)) => json!({"prompt":p.pause_data,"save":p}),
        Ok(Outcome::Complete(r)) => {
            assert_eq!(r.record.replay()?, r.state);
            json!({"state":r.state,"record":r.record})
        }
        Err(err) if err.kind() == FailureKind::AnswerRefused => {
            json!({"error":err.0,"save":e.checkpoint().ok_or("lost wait")?})
        }
        Err(err) => return Err(err.into()),
    };
    output["calls"] = json!([
        REVIEWS.load(Relaxed),
        SIBLINGS.load(Relaxed),
        JOINS.load(Relaxed)
    ]);
    println!("{output}");
    Ok(())
}
