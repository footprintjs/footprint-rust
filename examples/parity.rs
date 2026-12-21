//! Native counterparts of the live FootPrintJS cases in scripts/parity.mjs.
use footprint_rs::{
    Checkpoint, Error, FailurePolicy, Flow, Operator, Options, Outcome, Predicate, Result, Retry,
    Rule, Stage, Stream,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

fn seed() -> Flow {
    Flow::new().stage("seed", |s| s.set("n", 2))
}
fn finish(flow: Flow) -> Flow {
    flow.stage("end", |s| s.set("done", true))
}
fn cases(name: &str) -> Result<Flow> {
    Ok(match name {
        "schema" => seed().contract(footprint_rs::Contract::new(
            json!({"type":"object"}),
            json!({"type":"object"}),
        )),
        "bounded" => Flow::new()
            .then(
                Stage::new("seed", |s| s.set("n", 2)).retry(
                    Retry::new(3)
                        .timeout(std::time::Duration::from_millis(500))
                        .backoff(std::time::Duration::from_millis(5)),
                ),
            )
            .then(
                Stage::new("work", |s| s.set("done", true))
                    .retry(Retry::new(1).timeout(std::time::Duration::from_millis(300))),
            )
            .budget(std::time::Duration::from_millis(2000)),
        "interrupt" => finish(seed().stage("review", |s| {
            s.set("amount", 5)?;
            let v = s.interrupt(json!({"reason":"ok?"}))?;
            s.set("approved", v)
        })),
        "no-op" => Flow::new()
            .stage("seed", |s| {
                s.set("n", 2)?;
                s.set("a", json!({"k":1}))?;
                s.set("x", json!([1]))?;
                s.set("y", json!([{"v":1}]))
            })
            .stage("edit", |s| {
                s.set("n", 2)?;
                s.set("a", json!({"k":1}))?;
                s.set("x", json!([1]))?;
                s.merge("y", json!([{"v":1}]))?;
                s.delete("missing")
            }),
        "derive" | "derive-hidden" => Flow::new()
            .stage("seed", |s| {
                s.set("n", 2)?;
                s.set("min", 1)
            })
            .stage("test", |s| {
                s.derive("enough", &Predicate::reference("n", Operator::Gte, "min"))
            }),
        "mounted" => finish(seed().subflow(
            "calc",
            Flow::new().stage("plus", |s| {
                let n = s.integer("base")?;
                s.set("value", n + 1)
            }),
            &[("base", "n")],
            &[("sum", "value")],
        )),
        "child-args" => seed().subflow(
            "calc",
            Flow::new().stage("inner", |s| {
                let a = s.args().clone();
                s.set("args", a)?;
                let n = s.integer("base")?;
                s.set("other", n)
            }),
            &[("base", "n")],
            &[("out", "other")],
        ),
        "input" => Flow::new().then(
            Stage::new("get", |s| {
                let a = s.args()["x"].clone();
                s.set("a", a)?;
                let b = s.env()["y"].clone();
                s.set("b", b)
            })
            .tag("mark"),
        ),
        "selector" | "single-selector" | "empty-selector" => {
            let limit = match name {
                "single-selector" => 3,
                "empty-selector" => 4,
                _ => 2,
            };
            finish(seed().select_rules(
                "pick",
                vec![
                    Rule::new("a", vec![Predicate::new("n", Operator::Gte, limit)]),
                    Rule::new("b", vec![Predicate::new("n", Operator::Gte, limit - 1)]),
                ],
                vec![
                    Stage::new("a", |s| s.set("val", 1)),
                    Stage::new("b", |s| s.set("val", 2)),
                ],
            ))
        }
        "decision" => seed().decide_rules(
            "route",
            vec![Rule::new(
                "ok",
                vec![Predicate::new("n", Operator::In, json!([1, 2]))],
            )],
            "no",
            vec![
                Stage::new("ok", |s| s.set("yes", true)),
                Stage::new("no", |s| s.set("yes", false)),
            ],
        ),
        "retry" => seed().then(
            Stage::new("try", |s| {
                let n = s.attempt().number;
                s.set("attempt", n)?;
                if n == 1 {
                    s.set("discard", true)?;
                    return Err(Error("retry".into()));
                }
                Ok(())
            })
            .retry(Retry::new(2)),
        ),
        "call" => seed().stage("call", |s| {
            let result = s.call("read", &Retry::new(2), |c| {
                if c.attempt().number == 1 {
                    Err(Error("again".into()))
                } else {
                    Ok(42)
                }
            })?;
            s.set("answer", result)
        }),
        "stream" => seed().streaming("ask", "reply", |s| {
            s.token("a")?;
            s.token("b")?;
            s.set("answer", "ab")
        }),
        "pause" => finish(seed().pausable(
            "wait",
            |s| {
                s.set("before", 1)?;
                Ok(Some(json!("ready")))
            },
            |s, v| s.set("chosen", v.clone()),
        )),
        "arrays" => Flow::new()
            .stage("load", |s| {
                s.set("obj", json!({"a":[1,2]}))?;
                s.set("list", json!([1, 1]))
            })
            .stage("edit", |s| {
                s.merge("obj", json!({"a":[1,3,3]}))?;
                s.merge("list", json!([1, 2, 2]))
            }),
        "failure" => finish(seed().fork_with(
            vec![
                Stage::new("a", |s| {
                    s.set("partial", 1)?;
                    Err(Error("expected".into()))
                }),
                Stage::new("b", |s| s.set("ok", true)),
            ],
            FailurePolicy::BestEffort,
        )),
        "early-break" => finish(seed().stage("stop", |s| {
            s.set("exit", true)?;
            s.break_flow("done");
            Ok(())
        })),
        "redacted" => seed().stage("hide", |s| s.set_redacted("token", "example")),
        "lazy" => finish(seed().lazy_subflow(
            "calc",
            || {
                Ok(Flow::new().stage("plus", |s| {
                    let v = s.integer("base")?;
                    s.set("value", v + 1)
                }))
            },
            &[("base", "n")],
            &[("sum", "value")],
        )),
        "items" => finish(
            Flow::new()
                .stage("load", |s| s.set("list", json!([1, 2, 3])))
                .parallel_for_each(
                    "each",
                    "list",
                    "out",
                    2,
                    FailurePolicy::BestEffort,
                    |_, _| {
                        Ok(Flow::new().stage("work", |s| {
                            let n = s.integer("item")?;
                            s.set("answer", n * 2)
                        }))
                    },
                ),
        ),
        _ => return Err(Error(format!("unknown example {name}"))),
    })
}

fn main() -> Result<()> {
    let mut data = serde_json::Map::new();
    for name in std::env::args().skip(1) {
        let flow = cases(&name)?;
        let tokens = Arc::new(Mutex::new(Vec::new()));
        let save = tokens.clone();
        let sink = footprint_rs::MemorySink::default();
        let mut options = Options::default()
            .sink(sink.clone())
            .on_stream(move |_, event| {
                if let Stream::Token(t) = event {
                    save.lock().unwrap().push(t)
                }
            });
        if name == "derive-hidden" {
            options = options.redact("n")
        }
        if name == "child-args" {
            options = options.input(json!({"q":1}))
        }
        if name == "input" {
            options = options.input(json!({"x":5}));
            options.env.insert("y".into(), json!("west"));
        }
        let mut exec = flow.executor(options);
        let outcome = exec.run()?;
        let (run, question) = match outcome {
            Outcome::Complete(r) => (r, Value::Null),
            Outcome::Paused(p) => {
                let checkpoint = Checkpoint::load(&p.save()?)?;
                (
                    exec.resume(checkpoint, json!("yes"))?.complete()?,
                    p.pause_data,
                )
            }
        };
        let snapshot = run.recorded_snapshot()?;
        if !matches!(name.as_str(), "redacted" | "derive-hidden") {
            assert_eq!(snapshot.shared_state, run.state, "{name} replay");
        }
        fn flatten(
            run: &footprint_rs::Run,
            prefix: &str,
            out: &mut serde_json::Map<String, Value>,
        ) -> Result<()> {
            for (id, r) in &run.children {
                let name = if id.contains('#') {
                    id.to_owned()
                } else {
                    format!("{prefix}{id}")
                };
                let states = (0..=r.record.commit_log.len())
                    .map(|i| r.record.after(i))
                    .collect::<Result<Vec<_>>>()?;
                out.insert(
                    name.clone(),
                    json!({"state":r.record.replay()?,"record":r.record,"prefixes":states}),
                );
                flatten(r, &format!("{name}/"), out)?;
            }
            Ok(())
        }
        let mut children = serde_json::Map::new();
        flatten(&run, "", &mut children)?;
        let prefixes = (0..=run.record.commit_log.len())
            .map(|i| run.record.after(i))
            .collect::<Result<Vec<_>>>()?;
        let metadata = json!({
            "spec":flow.to_spec(),"mounts":flow.list_mounts(),"mcp":flow.to_mcp_tool(),"openapi":flow.to_openapi(),"budget":flow.time_budget()
        });
        data.insert(name,json!({
                "state":snapshot.shared_state,"record":run.record,"prefixes":prefixes,"children":children,
                "tokens":*tokens.lock().unwrap(),"question":question,"entries":sink.entries(),"metadata":metadata
            }));
    }
    let mut facts = vec![];
    let rules = [
        Rule::new("big", vec![Predicate::new("n", Operator::Gt, 4)]).label("gt4"),
        Rule::new(
            "yes",
            vec![Predicate::new("n", Operator::In, json!([1, 2]))],
        ),
    ];
    for n in [2, 10, 0] {
        let d = footprint_rs::decide_from_facts(
            &rules,
            &[("n".into(), json!(n))].into_iter().collect(),
            "no",
        )?;
        facts.push(json!([d, d.record()]));
    }
    data.insert("facts".into(), Value::Array(facts));
    println!("{}", Value::Object(data));
    Ok(())
}
