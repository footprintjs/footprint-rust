//! Inspect policies and topology without invoking application closures.
use super::{Child, Flow, Stage, Step};
use crate::Retry;
use serde::Serialize;
use serde_json::{Value, json};
use std::time::Duration;
const MAX: u64 = (1 << 53) - 1;
fn ms(d: Duration) -> u64 {
    d.as_nanos().div_ceil(1_000_000).min(MAX as u128) as u64
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BudgetStep {
    pub stage_id: String,
    pub attempts: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    pub backoff_ms: u64,
    pub worst_ms: Option<u64>,
    pub passes: usize,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Unbounded {
    pub stage_id: String,
    pub why: &'static str,
}
#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TimeBudget {
    pub worst_case_ms: Option<u64>,
    pub known_ms: u64,
    pub critical_path: Vec<BudgetStep>,
    pub unbounded: Vec<Unbounded>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub budget_ms: Option<u64>,
    pub over: bool,
}
impl TimeBudget {
    fn unknown(&mut self, stage_id: String, why: &'static str) {
        if !self
            .unbounded
            .iter()
            .any(|s| s.stage_id == stage_id && s.why == why)
        {
            self.unbounded.push(Unbounded { stage_id, why })
        }
    }
    fn cost(&mut self, stage_id: String, retry: &Retry) -> BudgetStep {
        let timeout_ms = retry.timeout.map(ms);
        if timeout_ms.is_none() {
            self.unknown(stage_id.clone(), "no-timeout")
        }
        // delay() saturates at attempt 32, including exponential policies.
        let waits = retry.attempts.saturating_sub(1);
        let mut backoff_ms = (1..=waits.min(31)).map(|i| ms(retry.delay(i))).sum::<u64>();
        backoff_ms = backoff_ms
            .saturating_add(ms(retry.delay(32)).saturating_mul(waits.saturating_sub(31) as u64))
            .min(MAX);
        if retry.computed.is_some() {
            backoff_ms = ms(retry.cap.unwrap_or(Duration::MAX))
                .saturating_mul(waits as u64)
                .min(MAX)
        } else {
            backoff_ms = backoff_ms
                .saturating_add(ms(retry.jitter).saturating_mul(waits as u64))
                .min(MAX)
        }
        let worst_ms = timeout_ms.map(|t| {
            t.saturating_mul(retry.attempts as u64)
                .saturating_add(backoff_ms)
                .min(MAX)
        });
        BudgetStep {
            stage_id,
            attempts: retry.attempts,
            timeout_ms,
            backoff_ms,
            worst_ms,
            passes: 1,
        }
    }
    fn add(&mut self, cost: BudgetStep) {
        self.known_ms = (self.known_ms + cost.worst_ms.unwrap_or_default()).min(MAX);
        self.critical_path.push(cost)
    }
    fn walk(&mut self, flow: &Flow, prefix: &str) {
        for step in &flow.steps {
            let name = format!("{prefix}{}", step.id().unwrap_or_default());
            match step {
                Step::Mount(_, Child::Ready(child), ..) => self.walk(child, &format!("{name}/")),
                Step::Mount(..) => self.unknown(name, "lazy-subflow"),
                Step::Each(..) => self.unknown(name, "items"),
                Step::Workload(..) => self.unknown(name, "workload"),
                Step::Stage(s) => {
                    let c = self.cost(name, &s.retry);
                    self.add(c)
                }
                Step::Pause(..) | Step::Loop(..) => {
                    let c = self.cost(name, &Retry::default());
                    self.add(c);
                    if let Step::Loop(_, target, _) = step {
                        self.unknown(format!("{prefix}{target}"), "loop")
                    }
                }
                Step::Decide(_, _, branches, _)
                | Step::Select(_, _, branches, _)
                | Step::Fork(branches, _) => {
                    if !matches!(step, Step::Fork(..)) {
                        let c = self.cost(name, &Retry::default());
                        self.add(c)
                    }
                    let mut slowest: Option<BudgetStep> = None;
                    for branch in branches {
                        let cost = self.cost(format!("{prefix}{}", branch.id), &branch.retry);
                        if let Some(t) = &branch.loop_target {
                            self.unknown(format!("{prefix}{t}"), "loop")
                        }
                        if slowest
                            .as_ref()
                            .is_none_or(|s| cost.worst_ms.unwrap_or(0) > s.worst_ms.unwrap_or(0))
                        {
                            slowest = Some(cost)
                        }
                    }
                    if let Some(cost) = slowest {
                        self.add(cost)
                    }
                }
            }
        }
    }
}

fn base(id: &str, kind: &str) -> Value {
    json!({"name":id,"id":id,"type":kind})
}
impl Stage {
    fn spec(&self) -> Value {
        let mut n = base(&self.id, "stage");
        if let Some(name) = &self.name {
            n["name"] = json!(name)
        }
        if let Some(description) = &self.description {
            n["description"] = json!(description)
        }
        if let Some(o) = &self.outside {
            n["outsideInputs"] = o.clone()
        }
        if let Some(key) = &self.catch_into {
            n["catchError"] = json!({"into":key});
        }
        if self.configured_retry {
            n["retryAttempts"] = json!(self.retry.attempts);
            if let Some(t) = self.retry.timeout {
                n["timeoutMs"] = json!(ms(t))
            }
        }
        if !self.tags.is_empty() {
            n["tags"] = json!(self.tags)
        }
        if let Some(s) = &self.stream {
            n["type"] = json!("streaming");
            n["isStreaming"] = json!(true);
            n["streamId"] = json!(s)
        }
        if let Some(target) = &self.converge {
            n["convergeAt"] = json!(target)
        }
        if let Some(t) = &self.loop_target {
            n["loopTarget"] = json!(t)
        }
        n
    }
}

impl Flow {
    /// Declared policy cost. Missing timeouts and dynamic work remain unbounded.
    pub fn time_budget(&self) -> TimeBudget {
        let mut report = TimeBudget {
            budget_ms: self.budget.map(ms),
            ..Default::default()
        };
        report.walk(self, "");
        report.worst_case_ms = report.unbounded.is_empty().then_some(report.known_ms);
        report.over = report.budget_ms.is_some_and(|b| b < report.known_ms);
        report
    }
    /// Linked chart description. Native-only constructs have explicit nodes.
    pub fn to_spec(&self) -> Value {
        self.build_spec(false)
    }

    // A child continues the nesting of its parent's linked prefix. Forks
    // sometimes fold into the previous node, so this is an upper bound.
    pub(super) fn exceeds_link_depth(&self, remaining: usize) -> bool {
        self.steps.len() > remaining
            || self.steps.iter().enumerate().any(|(i, step)| {
                matches!(step, Step::Mount(_, Child::Ready(child), ..)
                if child.exceeds_link_depth(remaining - i - 1))
            })
    }

    pub(super) fn build_spec(&self, flat: bool) -> Value {
        let mut nodes: Vec<Value> = Vec::new();
        for (index, step) in self.steps.iter().enumerate() {
            let id = step.id().unwrap_or("fork");
            let mut n = if let Step::Stage(s) = step {
                s.spec()
            } else {
                base(id, "stage")
            };
            match step {
                Step::Stage(_) => {}
                Step::Pause(..) => n["isPausable"] = json!(true),
                Step::Workload(_, work) => {
                    n["isPausable"] = json!(true);
                    n["execution"] = work.describe();
                }
                Step::Loop(_, target, _) => n["loopTarget"] = json!(target),
                Step::Each(..) => {
                    n["type"] = json!("fork");
                    n["isDynamicParallel"] = json!(true)
                }
                Step::Mount(_, c, ..) => {
                    n["isSubflowRoot"] = json!(true);
                    n["subflowId"] = json!(id);
                    n["subflowName"] = json!(id);
                    if let Child::Ready(child) = c {
                        n["subflowStructure"] = child.build_spec(flat)
                    } else {
                        n["isLazy"] = json!(true)
                    }
                }
                Step::Decide(_, _, branches, _) | Step::Select(_, _, branches, _) => {
                    if matches!(step, Step::Decide(..)) {
                        n["type"] = json!("decider");
                        n["hasDecider"] = json!(true)
                    } else {
                        n["type"] = json!("selector");
                        n["hasSelector"] = json!(true)
                    }
                    n["children"] = branches.iter().map(Stage::spec).collect();
                    n["branchIds"] = branches.iter().map(|b| json!(b.id)).collect();
                }
                Step::Fork(branches, _) => {
                    if let Some(parent) =
                        nodes.pop_if(|p| p["type"] == "stage" && p.get("isSubflowRoot").is_none())
                    {
                        n = parent;
                    }
                    n["type"] = json!("fork");
                    n["children"] = branches
                        .iter()
                        .map(|b| {
                            let mut child = b.spec();
                            child["isParallelChild"] = json!(true);
                            child["parallelGroupId"] = n["id"].clone();
                            child
                        })
                        .collect();
                }
            }
            if let Some(settings) = self.settings.get(&(index + 1)) {
                settings.describe(&mut n);
            }
            nodes.push(n)
        }
        if flat {
            if let (Some(budget), Some(first)) = (self.budget, nodes.first_mut()) {
                first["budgetMs"] = json!(ms(budget))
            }
            return Value::Array(nodes);
        }
        let mut head = Value::Null;
        for mut node in nodes.into_iter().rev() {
            if !head.is_null() {
                node["next"] = head
            }
            head = node
        }
        if let Some(budget) = self.budget
            && !head.is_null()
        {
            head["budgetMs"] = json!(ms(budget))
        }
        head
    }
    pub fn describe(&self) -> String {
        if let Some(d) = self.schema.as_ref().and_then(|s| s.description.as_ref()) {
            return d.clone();
        }
        let root = self.steps.first().and_then(Step::id).unwrap_or("flow");
        let mut text = format!("FlowChart: {root}\nSteps:");
        let names = |b: &[Stage]| {
            b.iter()
                .map(|s| s.id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        };
        for (i, step) in self.steps.iter().enumerate() {
            let id = step.id().unwrap_or("fork");
            let line = match step {
                Step::Decide(_, _, b, _) => format!("{id} — Decides between: {}", names(b)),
                Step::Select(_, _, b, _) => format!("{id} — Selects from: {}", names(b)),
                Step::Fork(b, _) => format!("Runs in parallel: {}", names(b)),
                Step::Each(_, _, into, ..) => {
                    format!("{id} — Runs one branch per item into '{into}'")
                }
                Step::Mount(_, Child::Dynamic(_), ..) => format!("[Dynamic Sub-Execution: {id}]"),
                Step::Mount(_, Child::Lazy(_), ..) => format!("[Lazy Sub-Execution: {id}]"),
                Step::Mount(_, Child::Ready(child), ..) => format!(
                    "[Sub-Execution: {id}] — {}",
                    child
                        .describe()
                        .replace("\nSteps:", "")
                        .replace('\n', "\n   ")
                ),
                _ => id.to_string(),
            };
            text.push_str(&format!("\n{}. {line}", i + 1))
        }
        text
    }
}

impl Flow {
    pub fn list_mounts(&self) -> Vec<Value> {
        fn walk(flow: &Flow, prefix: &str, out: &mut Vec<Value>) {
            for step in &flow.steps {
                if let Step::Mount(id, c, ..) = step {
                    let path = format!("{prefix}{id}");
                    let mut row = json!({"subflowId":id,"subflowName":id,"subflowPath":path,"isLazy":matches!(c,Child::Lazy(_))});
                    if let Child::Ready(child) = c
                        && let Some(stage) = child.steps.first().and_then(Step::id)
                    {
                        row["entryStageId"] = json!(stage)
                    }
                    out.push(row);
                    if let Child::Ready(child) = c {
                        walk(child, &format!("{path}/"), out)
                    }
                }
            }
        }
        let mut out = Vec::new();
        walk(self, "", &mut out);
        out
    }
}
