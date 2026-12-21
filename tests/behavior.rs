use footprint_rs::*;
use serde_json::{Value, json};
use std::time::Duration;

#[test]
fn time_budget_tracks_the_slowest_branch_and_an_unbounded_child() {
    let bounded = |name, ms| {
        Stage::new(name, |_| Ok(())).retry(
            Retry::new(2)
                .timeout(Duration::from_millis(ms))
                .backoff(Duration::from_millis(1)),
        )
    };
    let chart = Flow::new()
        .fork(vec![bounded("a", 4), bounded("b", 15)])
        .lazy_subflow("lazy", || panic!(), &[], &[])
        .budget(Duration::from_millis(30));
    let b = chart.time_budget();
    assert_eq!(b.known_ms, 31);
    assert!(b.over);
    assert_eq!(b.worst_case_ms, None);
    assert_eq!(b.critical_path[0].stage_id, "b");
    assert_eq!(b.unbounded[0].why, "lazy-subflow");
    assert!(chart.validate().is_err());
}

#[test]
fn contract_is_checked_before_stages_and_after_output() -> Result<()> {
    let schema = json!({"type":"object","required":["price"],"properties":{"price":{"type":"integer","minimum":1}},"additionalProperties":false});
    let c = Flow::new()
        .stage("bill", |s| {
            let v = s.args()["price"].clone();
            s.set("total", v)
        })
        .contract(Contract::new(
            schema.clone(),
            json!({"type":"object","required":["total"]}),
        ));
    assert!(c.run().is_err());
    assert!(
        c.run_with(Options::default().input(json!({"price":0})))
            .is_err()
    );
    let r = c.run_with(Options::default().input(json!({"price":20})))?;
    assert_eq!(r.state["total"], 20);
    assert_eq!(c.to_mcp_tool()["inputSchema"], schema);
    assert_eq!(
        c.to_openapi()["paths"]["/bill"]["post"]["requestBody"]["content"]["application/json"]["schema"],
        schema
    );
    assert!(validate_schema(&json!({"anyOf":[true,{"unsupported":42}]}), &Value::Null).is_err());
    assert!(
        Flow::new()
            .contract(Contract::new(json!(true), json!(false)))
            .run()
            .is_err()
    );
    Ok(())
}

#[test]
fn child_inputs_are_mapped_and_read_only() {
    let child = Flow::new().stage("check", |s| {
        assert_eq!(s.args(), &json!({"x":2}));
        s.set("x", 3)
    });
    let flow =
        Flow::new()
            .stage("seed", |s| s.set("n", 2))
            .subflow("child", child, &[("x", "n")], &[]);
    assert!(
        flow.run_with(Options::default().input(json!({"x":9})))
            .unwrap_err()
            .0
            .contains("readonly")
    );
}

#[test]
fn two_interrupts_replay_only_the_question_stage() -> Result<()> {
    let flow = Flow::new()
        .stage("start", |s| s.set("n", 1))
        .stage("request", |s| {
            s.set("pending", true)?;
            let left = s.interrupt("left")?;
            let right = s.interrupt("right")?;
            s.set("values", json!([left, right]))
        });
    let Outcome::Paused(a) = flow.start(Options::default())? else {
        panic!()
    };
    let Outcome::Paused(b) =
        flow.resume(Checkpoint::load(&a.save()?)?, json!(1), Options::default())?
    else {
        panic!()
    };
    assert_eq!(b.pause_data, "right");
    let r = flow
        .resume(Checkpoint::load(&b.save()?)?, json!(2), Options::default())?
        .complete()?;
    assert_eq!(r.state["values"], json!([1, 2]));
    assert_eq!(r.record.commit_log.len(), 4);
    assert!(r.record.commit_log[2].trace.is_empty());
    assert_eq!(r.record.replay()?, r.state);
    Ok(())
}

#[test]
fn explain_distinguishes_prior_inputs_from_skipped_alternatives() -> Result<()> {
    let flow = Flow::new()
        .stage("old", |s| s.set("n", 0))
        .stage("replace", |s| s.set("n", 1))
        .decide(
            "choose",
            |_| Ok("yes".into()),
            vec![
                Stage::new("yes", |s| {
                    let n = s.integer("n")?;
                    s.set("out", n + 1)
                }),
                Stage::new("no", |_| panic!()).writes(&["out"]),
            ],
        );
    let mut exec = flow.executor(Options::default());
    let r = exec.run()?.complete()?;
    let names: Vec<_> = r
        .record
        .explain("out")
        .iter()
        .map(|v| v.runtime_stage_id)
        .collect();
    assert_eq!(names, ["replace#1", "yes#3"]);
    assert_eq!(exec.journal.skipped_writers("out")[0].data["stage"], "no");
    assert!(exec.journal.skipped_writers("n").is_empty());
    Ok(())
}

#[test]
fn attempt_timeout_never_commits_a_late_branch() -> Result<()> {
    let flow = Flow::new().fork_with(
        vec![
            Stage::new("slow", |s| {
                s.set("value", 10)?;
                std::thread::sleep(Duration::from_millis(8));
                Ok(())
            })
            .retry(Retry::new(1).timeout(Duration::from_millis(1))),
        ],
        FailurePolicy::BestEffort,
    );
    let run = flow.run()?;
    assert!(run.state.is_empty());
    assert_eq!(run.record.replay()?, run.state);
    Ok(())
}

#[test]
fn correlation_roundtrip_and_explicit_trace_override() -> Result<()> {
    let raw = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-03";
    let mut fields = parse_traceparent(raw)?;
    assert_eq!(format_traceparent(&fields)?, raw);
    fields.sampled = false;
    assert!(format_traceparent(&fields)?.ends_with("-02"));
    assert!(parse_traceparent(&raw.to_uppercase()).is_err());
    assert!(parse_traceparent(&raw.replace("00f067aa0ba902b7", "0000000000000000")).is_err());
    let env = [
        ("traceparent".into(), json!(raw)),
        ("traceId".into(), json!("custom")),
    ]
    .into_iter()
    .collect();
    Flow::new()
        .stage("check", |s| {
            assert!(!s.env().contains_key("traceparent"));
            assert_eq!(s.context().correlation().unwrap().trace_id, "custom");
            Ok(())
        })
        .run_with(Options::default().environment(env))?;
    Ok(())
}

#[test]
fn invalid_idempotency_keys_are_rejected_without_sending() {
    for key in ["", "a b", "one\nline", "é", &"a".repeat(256)] {
        assert!(!valid_idempotency_key(key));
        assert!(
            Flow::new()
                .then(Stage::new("send", |_| panic!()).touches("service", key))
                .run()
                .is_err()
        )
    }
    assert!(valid_idempotency_key(&"z".repeat(255)));
}
