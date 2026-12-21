//! Saved JSON describes a chart. Executable closures are supplied by the host.
use super::{BudgetStep, Flow, Step, TimeBudget, Unbounded};
use crate::{Error, Node, Result, Scope, Stage};
use serde_json::Value;
use std::{collections::BTreeMap, time::Duration};
type Factory = Box<dyn Fn(&Node) -> Result<Flow> + Send + Sync>;
#[derive(Default)]
pub struct Registry(BTreeMap<String, Factory>);
impl Registry {
    /// Register a fragment factory for a node. Nested charts, callbacks,
    /// resources and retry policies remain host-owned.
    pub fn register(
        &mut self,
        id: &str,
        make: impl Fn(&Node) -> Result<Flow> + Send + Sync + 'static,
    ) {
        self.0.insert(id.into(), Box::new(make));
    }
    pub fn stage(&mut self, id: &str, body: fn(&mut Scope<'_>) -> Result<()>) {
        self.register(id, move |node| {
            let mut stage = Stage::new(&node.id, body);
            for tag in &node.tags {
                stage = stage.tag(tag)
            }
            if let Some(stream) = &node.stream_id {
                stage = stage.streaming(stream)
            }
            if let Some(info) = &node.details {
                if let Some(name) = info["name"].as_str() {
                    stage = stage.named(name)
                }
                if let Some(text) = info["description"].as_str() {
                    stage = stage.describe(text)
                }
                if info["outsideInputs"].is_object() {
                    stage = stage.outside_inputs(info["outsideInputs"].clone())
                }
                if let Some(fields) = info["writes"].as_array() {
                    stage =
                        stage.writes(&fields.iter().filter_map(Value::as_str).collect::<Vec<_>>())
                }
            }
            Ok(Flow::new().then(stage))
        })
    }
    pub fn build(&self, graph: &Value) -> Result<Flow> {
        let decode = |e: serde_json::Error| Error(e.to_string());
        let nodes: Vec<Node> = serde_json::from_value(graph["nodes"].clone()).map_err(decode)?;
        let mut flow = Flow::new();
        for node in nodes {
            let f = self
                .0
                .get(&node.id)
                .ok_or_else(|| Error(format!("missing node {}", node.id)))?;
            let fragment = f(&node)?;
            flow.steps.extend(fragment.steps);
            flow.projections.extend(fragment.projections);
        }
        flow.schema = serde_json::from_value(graph["schema"].clone()).map_err(decode)?;
        flow.budget = serde_json::from_value(graph["budget"].clone()).map_err(decode)?;
        flow.validate()?;
        if graph != &flow.graph() {
            return Err(Error(
                "graph does not match registered implementations".into(),
            ));
        }
        Ok(flow)
    }
}
#[derive(Default)]
pub struct BudgetAssumptions {
    /// Upper bound for the whole placement, including callback and queue delays.
    pub duration: BTreeMap<String, Duration>,
    /// Maximum total traversals of a backward edge per enclosing pass.
    pub passes: BTreeMap<String, usize>,
}
impl Flow {
    /// Conservative upper bound. Overlapping loop ranges multiply.
    pub fn estimate(&self, a: &BudgetAssumptions) -> TimeBudget {
        const MAX: u64 = (1 << 53) - 1;
        let mut report = self.time_budget();
        let mut ranges = Vec::new();
        fn collect(f: &Flow, prefix: &str, out: &mut Vec<(String, Vec<String>)>) {
            for (i, step) in f.steps.iter().enumerate() {
                let mut add = |target: &str| {
                    if let Some(start) = f.steps[..=i].iter().position(|s| s.id() == Some(target)) {
                        let mut members = Vec::new();
                        for s in &f.steps[start..=i] {
                            if let Some(id) = s.id() {
                                members.push(format!("{prefix}{id}"))
                            }
                            if let Step::Fork(items, _)
                            | Step::Select(_, _, items, _)
                            | Step::Decide(_, _, items, _) = s
                            {
                                members.extend(items.iter().map(|b| format!("{prefix}{}", b.id)))
                            }
                        }
                        out.push((format!("{prefix}{target}"), members));
                    }
                };
                match step {
                    Step::Decide(_, _, b, _) => {
                        for item in b {
                            if let Some(t) = &item.loop_target {
                                add(t)
                            }
                        }
                    }
                    Step::Loop(_, target, _) => add(target),
                    Step::Mount(id, super::Child::Ready(sub), _) => {
                        collect(sub, &format!("{prefix}{id}/"), out)
                    }
                    _ => {}
                }
            }
        }
        collect(self, "", &mut ranges);
        let mut unknown = vec![];
        for Unbounded { stage_id, why } in report.unbounded.drain(..) {
            if why == "loop" && a.passes.get(&stage_id).is_some_and(|n| *n > 0) {
                continue;
            }
            if why != "loop"
                && let Some(d) = a.duration.get(&stage_id)
            {
                let ms = d.as_nanos().div_ceil(1_000_000).min(MAX as u128) as u64;
                if let Some(step) = report
                    .critical_path
                    .iter_mut()
                    .find(|s| s.stage_id == stage_id)
                {
                    step.worst_ms = Some(ms)
                } else {
                    report.critical_path.push(BudgetStep {
                        stage_id,
                        worst_ms: Some(ms),
                        timeout_ms: None,
                        attempts: 1,
                        backoff_ms: 0,
                        passes: 1,
                    })
                }
            } else {
                unknown.push(Unbounded { stage_id, why })
            }
        }
        report.unbounded = unknown;
        report.known_ms = 0;
        for step in &mut report.critical_path {
            for (target, members) in &ranges {
                if members
                    .iter()
                    .any(|m| step.stage_id == *m || step.stage_id.starts_with(&format!("{m}/")))
                {
                    step.passes = step
                        .passes
                        .saturating_mul(a.passes.get(target).copied().unwrap_or(1).max(1))
                }
            }
            report.known_ms = report
                .known_ms
                .saturating_add(
                    step.worst_ms
                        .unwrap_or(0)
                        .saturating_mul(step.passes as u64),
                )
                .min(MAX);
        }
        report.worst_case_ms = report.unbounded.is_empty().then_some(report.known_ms);
        report.over = report.budget_ms.is_some_and(|b| report.known_ms > b);
        report
    }
    pub fn openapi_at(&self, path: &str, title: &str) -> Result<Value> {
        if !path.starts_with('/') || title.trim().is_empty() {
            return Err(Error("invalid API path or title".into()));
        }
        let mut doc = self.to_openapi();
        let route = doc["paths"]
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone();
        doc["paths"] = serde_json::json!({(path):route});
        doc["info"]["title"] = title.into();
        Ok(doc)
    }
}

impl BudgetAssumptions {
    /// Bound one retry_loop. The host supplies a per-send ceiling. Include
    /// the declared wait per pass (also the final pass, conservatively).
    pub fn retry_loop(mut self, id: &str, limit: usize, send: Duration, delay: Duration) -> Self {
        self.duration.insert(id.into(), send);
        self.passes.insert(id.into(), limit);
        self.duration.insert(format!("{id}_wait"), delay);
        self.duration.insert(format!("{id}_check"), Duration::ZERO);
        self
    }
}
