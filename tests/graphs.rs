use footprint_rs::*;
use serde_json::{Value, json};
use std::time::Duration;
#[test]
fn registry_and_host_contract() -> Result<()> {
    let f = Flow::new()
        .then(
            Stage::new("seed", |s| s.set("n", 2))
                .named("Seed")
                .describe("Seed a counter")
                .tag("example")
                .outside_inputs(json!({"system":"demo"})),
        )
        .stage("add", |s| {
            let n = s.integer("n")?;
            s.set("out", n + 1)
        });
    let mut registry = Registry::default();
    registry.stage("seed", |s| s.set("n", 2));
    assert!(registry.build(&f.graph()).is_err());
    registry.stage("add", |s| {
        let n = s.integer("n")?;
        s.set("out", n + 1)
    });
    let g = registry.build(&f.graph())?;
    assert_eq!(g.graph(), f.graph());
    assert_eq!(g.run()?.state["out"], 3);
    assert_eq!(g.to_spec()["name"], "Seed");
    assert!(g.openapi_at("/counter", "counter")?["paths"]["/counter"].is_object());
    let mut bad = f.graph();
    bad["nodes"][0]["type"] = json!("unknown");
    assert!(registry.build(&bad).is_err());
    Ok(())
}
#[test]
fn overlapping_budgets_and_saturation() -> Result<()> {
    let f = Flow::new()
        .stage("x", |_| Ok(()))
        .stage("y", |_| Ok(()))
        .repeat_until("a", "x", |_| Ok(true))
        .repeat_until("b", "y", |_| Ok(true));
    let mut assumptions = BudgetAssumptions::default();
    assert_eq!(f.estimate(&assumptions).worst_case_ms, None);
    for id in ["x", "y", "a", "b"] {
        assumptions
            .duration
            .insert(id.into(), Duration::from_millis(1));
    }
    assumptions.passes.insert("x".into(), 2);
    assumptions.passes.insert("y".into(), 3);
    assert_eq!(f.estimate(&assumptions).worst_case_ms, Some(17));
    assumptions.passes.insert("x".into(), usize::MAX);
    assert_eq!(f.estimate(&assumptions).worst_case_ms, Some((1 << 53) - 1));
    Ok(())
}
#[test]
fn nested_fork_in_selected_child_and_lazy_mapping() -> Result<()> {
    let child = Flow::new()
        .fork(vec![
            Stage::new("a", |s| s.set("v", 10)),
            Stage::new("b", |s| s.set("v", 11)),
        ])
        .stage("sum", |s| {
            let sum = s.integer("runs.a.v")? + s.integer("runs.b.v")?;
            s.set("sum", sum)
        });
    let f = Flow::new()
        .select(
            "pick",
            |_| Ok(vec!["worker".into(), "worker".into(), "unknown".into()]),
            vec![
                Stage::new("worker", move |s| {
                    s.mount("chart", &child, &Mapping::fields(&[], &[("total", "sum")]))
                }),
                Stage::new("skip", |_| panic!("unselected")),
            ],
        )
        .stage("join", |s| {
            let total = s.integer("runs.worker.total")?;
            s.set("total", total)
        });
    let mem = MemorySink::default();
    let r = f.run_with(Options::default().sink(mem.clone()))?;
    assert_eq!(r.state["total"], 21);
    assert_eq!(r.children.len(), 1);
    assert_eq!(r.state, r.record.replay()?);
    assert!(StoredRecord::from_entries(&mem.entries()).complete());
    Ok(())
}
#[test]
fn item_output_failure_and_empty() -> Result<()> {
    for items in [json!([]), json!([1, 2, 3])] {
        let expected = if items == json!([]) {
            json!([])
        } else {
            json!([2, null, 6])
        };
        let f = Flow::new()
            .stage("seed", move |s| s.set("input", items.clone()))
            .parallel_for_each(
                "each",
                "input",
                "out",
                8,
                FailurePolicy::BestEffort,
                |_, i| {
                    Ok(Flow::new()
                        .stage("worker", move |s| {
                            if i == 1 {
                                return Err(Error("test".into()));
                            }
                            let n = s.integer("item")?;
                            s.set("tmp", n * 2)
                        })
                        .stage("copy", |s| {
                            let n = s.integer("tmp")?;
                            s.set("answer", n)
                        }))
                },
            )
            .item_output("each", |_, state| Ok(state["answer"].clone()));
        let r = f.run_with(Options {
            max_concurrency: 1,
            ..Default::default()
        })?;
        assert_eq!(r.state["out"], expected);
        assert_eq!(r.state, r.record.replay()?);
    }
    let f = Flow::new()
        .stage("seed", |s| s.set("items", json!([1])))
        .parallel_for_each(
            "each",
            "items",
            "out",
            1,
            FailurePolicy::FailFast,
            |_, _| Ok(Flow::new().pausable("question", |_| Ok(Some(Value::Null)), |_, _| Ok(()))),
        );
    let Outcome::Paused(cp) = f.start(Options::default())? else {
        panic!("missing item prompt")
    };
    assert_eq!(cp.paused_stage_id, "each~0/question");
    let done = f.resume(cp, Value::Null, Options::default())?.complete()?;
    assert_eq!(done.state["out"], json!([{"item":1,"index":0}]));
    Ok(())
}
#[test]
fn all_filter_operators_and_invalid_comparisons() -> Result<()> {
    for (op, rhs) in [
        (Operator::Eq, json!(2)),
        (Operator::Ne, json!(1)),
        (Operator::Gt, json!(1)),
        (Operator::Gte, json!(2)),
        (Operator::Lt, json!(3)),
        (Operator::Lte, json!(2)),
        (Operator::In, json!([1, 2])),
        (Operator::NotIn, json!([0])),
    ] {
        let f = Flow::new().stage("seed", |s| s.set("n", 2)).decide_rules(
            "pick",
            vec![Rule::new("yes", vec![Predicate::new("n", op, rhs)]).label("example")],
            "no",
            vec![
                Stage::new("yes", |s| s.set("ok", true)),
                Stage::new("no", |_| panic!()),
            ],
        );
        assert_eq!(f.run()?.state["ok"], true);
    }
    let r = Flow::new()
        .stage("derive", |s| {
            s.set("bad", "text")?;
            s.derive("a", &Predicate::new("missing", Operator::Gt, 1))?;
            s.derive("b", &Predicate::new("bad", Operator::Gt, 1))
        })
        .run()?;
    assert!(r.state["a"].is_null() && r.state["b"].is_null());
    Ok(())
}

#[test]
fn strings_runtime_conditions_and_failures() -> Result<()> {
    let j = Journal::default();
    let r = Flow::new()
        .stage("check", |s| {
            s.set("t", "b")?;
            let chosen = decide(
                s,
                &[Rule::new(
                    "yes",
                    vec![Predicate::new("t", Operator::Gt, "a")],
                )],
                "default",
            )?;
            s.set("answer", chosen)?;
            let choice = decide_by(
                s,
                &[ConditionRule::new("branch", "check", |s| {
                    Ok(s.read("t")? == "b")
                })],
                "default",
                "no",
            )?;
            s.set("choice", choice)
        })
        .run_with(Options::default().observe(j.clone()))?;
    assert_eq!(r.state["answer"], "yes");
    assert_eq!(r.state["choice"], "branch");
    let f = Flow::new().stage("fail", |s| {
        decide_by(
            s,
            &[ConditionRule::new("branch", "check", |_| {
                Err(Error("rule failed".into()))
            })],
            "default",
            "no",
        )?;
        Ok(())
    });
    assert!(f.run_with(Options::default().observe(j.clone())).is_err());
    assert_eq!(
        j.of_kind(EventKind::Decision).last().unwrap().data["failed"],
        true
    );
    Ok(())
}

#[test]
fn visual_convergence_never_skips_the_real_successor() -> Result<()> {
    let f = Flow::new()
        .decide(
            "pick",
            |_| Ok("a".into()),
            vec![Stage::new("a", |_| Ok(())).converge_at("finish")],
        )
        .stage("real", |s| s.set("visited", true))
        .stage("finish", |_| Ok(()));
    assert!(f.to_mermaid().contains("n0_b0 --> n2"));
    assert_eq!(f.run()?.state["visited"], true);
    Ok(())
}
#[test]
fn compiled_mount_still_requires_parent_settlement() -> Result<()> {
    fn fragment() -> Flow {
        Flow::new().subflow_with(
            "save",
            Flow::new().stage("produce", |s| s.set("v", 17)),
            Mapping::fields(&[], &[("out", "v")]).settled(),
        )
    }
    let f = fragment().stage("next", |s| {
        assert_eq!(s.integer("out")?, 17);
        Ok(())
    });
    let mut registry = Registry::default();
    registry.register("save", |_| Ok(fragment()));
    registry.stage("next", |s| {
        assert_eq!(s.integer("out")?, 17);
        Ok(())
    });
    for flow in [registry.build(&f.graph())?, f] {
        let r = flow.run()?;
        assert_eq!(r.record.after(1)?["out"], 17);
        assert_eq!(r.record.commit_log[2].runtime_stage_id, "next#2");
    }
    Ok(())
}
