//! Executable comparisons for the release pair. No expected values enter Rust.
use footprint_rs::*;
use serde_json::{Value, json};
use std::{
    io,
    sync::{Arc, Mutex},
};

fn decision(options: Options, case: &str) -> Result<Value> {
    let target = if case == "miss" { "yes" } else { case };
    let threshold = if case == "miss" { 4 } else { 0 };
    let f = Flow::new().stage("seed", |s| s.set("n", 1)).decide_rules(
        "choose",
        vec![Rule::new(target, vec![Predicate::new("n", Operator::Gte, threshold)]).label("match")],
        "default",
        vec![
            Stage::new("yes", |s| s.set("picked", "yes")),
            Stage::new("default", |s| s.set("picked", "default")),
        ],
    );
    let mut e = f.executor(options);
    let run = e.run()?.complete()?;
    let mut data = e.journal.of_kind(EventKind::Decision).pop().unwrap().data;
    data["picked"] = run.state["picked"].clone();
    Ok(data)
}

fn reads(mut options: Options, case: &str) -> Result<Value> {
    let prior = matches!(case, "cleared" | "old");
    let mut f = Flow::new().stage("seed", move |s| {
        s.set("present", Value::Null)?;
        if prior {
            s.set("lost", 5)?;
        }
        Ok(())
    });
    match case {
        "fork" => {
            f = f.fork(vec![
                Stage::new("a", |s| s.set("lost", 9)),
                Stage::new("b", |s| s.set("lost", 10)),
            ])
        }
        "old" => f = f.stage("erase", |s| s.delete("lost")),
        "redacted" => options = options.redact("lost"),
        "off" => options.capture.reads = Retention::Off,
        _ => {}
    }
    let clear = case == "cleared";
    f = f.stage("probe", move |s| {
        if clear {
            s.delete("lost")?;
        }
        let a = s.get("lost").cloned();
        let b = s.get("present").cloned();
        let c = s.get("never").cloned();
        let answer = [a, b, c]
            .into_iter()
            .flatten()
            .find(|v| !v.is_null())
            .unwrap_or(json!(42));
        s.set("verdict", answer)
    });
    let mut e = f.executor(options);
    let run = e.run()?.complete()?;
    let id = &run.record.commit_log.last().unwrap().runtime_stage_id;
    Ok(json!({"absent": e.journal.witness().absent_reads(&run.record,id)?,"state":run.state}))
}

fn terminal(options: Options, case: &str) -> Result<Value> {
    let fail = case == "failed";
    let branches = vec![
        Stage::new("a", move |s| {
            s.set("k", 1)?;
            if fail {
                Err(Error("expected".into()))
            } else {
                Ok(())
            }
        }),
        Stage::new("b", |s| s.set("k", 2)),
    ];
    let mut child = Flow::new().stage("first", |s| s.set("x", 7));
    if matches!(case, "one" | "empty" | "both") {
        let names: Vec<String> = match case {
            "one" => vec!["a".into()],
            "both" => vec!["a".into(), "b".into()],
            _ => vec![],
        };
        child = child.select("pick", move |_| Ok(names.clone()), branches);
    } else {
        child = child.fork_with(branches, FailurePolicy::BestEffort);
    }
    if case == "join" {
        child = child.stage("end", |_| Ok(()));
    }
    let seen = Arc::new(Mutex::new(None));
    let copy = seen.clone();
    let mapping = Mapping::fields(&[], &[("x", "x")]).output(move |out, _| {
        *copy.lock().unwrap() = Some(out.clone());
        Ok(State::new())
    });
    let f = Flow::new()
        .stage("seed", |s| s.set("x", 10))
        .subflow_with("outer", child, mapping);
    let run = f.run_with(options)?;
    let child = &run.children["outer"];
    assert_eq!(run.state, run.record.replay()?);
    assert_eq!(child.state, child.record.replay()?);
    Ok(json!({"state":run.state,"child":child.state,"seen":seen.lock().unwrap().take()}))
}

fn question(s: &mut Scope<'_>) -> Result<()> {
    let answer = s.interrupt("q")?;
    s.set("answer", answer)
}

fn resumable(case: &str, fast: bool) -> Flow {
    let child = || Flow::new().stage("ask", question);
    let mut f = Flow::new().stage("seed", |s| s.set("n", 0));
    let policy = if fast {
        FailurePolicy::FailFast
    } else {
        FailurePolicy::BestEffort
    };
    f = match case {
        "lazy" => f.lazy_subflow("sub", move || Ok(child()), &[], &[("answer", "answer")]),
        "eager" => f.subflow("sub", child(), &[], &[("answer", "answer")]),
        "items" => f
            .stage("items", |s| s.set("items", json!([1, 2])))
            .parallel_for_each("each", "items", "out", 2, policy, move |_, _| Ok(child())),
        _ => {
            if case == "before" {
                f = f.stage("review", question);
            }
            let ask = matches!(case, "branch" | "throw");
            let fail = case != "branch";
            f.fork_with(
                vec![
                    Stage::new("a", move |s| {
                        if ask {
                            s.set("before", 1)?;
                            question(s)?;
                        }
                        if fail {
                            Err(Error("boom".into()))
                        } else {
                            Ok(())
                        }
                    }),
                    Stage::new("b", |s| s.set("done", true)),
                ],
                policy,
            )
        }
    };
    f.stage("join", |s| s.set("joined", true))
}

fn resume(options: Options, case: &str, fast: bool, cross: bool) -> Result<Value> {
    let f = resumable(case, fast);
    let rebuilt = resumable(case, fast);
    let mut e = f.executor(options.clone());
    let mut result = e.run();
    let mut pauses = 0;
    while let Ok(Outcome::Paused(mut checkpoint)) = result {
        pauses += 1;
        assert!(pauses <= 2);
        if cross {
            e = rebuilt.executor(options.clone());
            checkpoint = Checkpoint::load(&checkpoint.save()?)?;
        }
        result = e.resume(checkpoint, json!("yes"));
    }
    let state = &e.snapshot().unwrap().state;
    Ok(json!({"error":result.err().map(|e|e.0),"pauses":pauses,"state":state}))
}
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let input: Value = serde_json::from_reader(io::stdin().lock())?;
    let options = Options {
        qualify_branches: true,
        encoding: if input["mode"] == "full" {
            Encoding::Full
        } else {
            Encoding::Delta
        },
        ..Options::default()
    };
    let case = input["case"].as_str().ok_or("case required")?;
    let result = match input["kind"].as_str() {
        Some("decision") => decision(options, case),
        Some("reads") => reads(options, case),
        Some("terminal") => terminal(options, case),
        Some("resume") => resume(options, case, input["fast"] == true, input["cross"] == true),
        _ => return Err("unknown comparison".into()),
    }?;
    serde_json::to_writer(io::stdout().lock(), &result)?;
    Ok(())
}
