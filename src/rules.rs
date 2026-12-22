//! Ordered decisions with per-condition observations.
use crate::{Result, Scope};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Operator {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
    In,
    NotIn,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Threshold {
    Literal(Value),
    Field(String),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Predicate {
    pub key: String,
    pub op: Operator,
    pub threshold: Threshold,
}
impl Predicate {
    pub fn new(key: &str, op: Operator, threshold: impl Into<Value>) -> Self {
        Self {
            key: key.into(),
            op,
            threshold: Threshold::Literal(threshold.into()),
        }
    }
    pub fn reference(key: &str, op: Operator, field: &str) -> Self {
        Self {
            key: key.into(),
            op,
            threshold: Threshold::Field(field.into()),
        }
    }
    fn test(&self, s: &mut Scope<'_>) -> (bool, Value) {
        let actual = s.get(&self.key).cloned();
        let hidden = s.masked(&self.key);
        let (threshold, mask) = match &self.threshold {
            Threshold::Literal(v) => (Some(v.clone()), false),
            Threshold::Field(k) => (s.get(k).cloned(), s.masked(k)),
        };
        fn compare(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
            if let (Some(x), Some(y)) = (a.as_str(), b.as_str()) {
                return Some(x.encode_utf16().cmp(y.encode_utf16()));
            }
            if let (Some(x), Some(y)) = (a.as_i64(), b.as_i64()) {
                return Some(x.cmp(&y));
            }
            if let (Some(x), Some(y)) = (a.as_u64(), b.as_u64()) {
                return Some(x.cmp(&y));
            }
            a.as_f64()?.partial_cmp(&b.as_f64()?)
        }
        let equal = |a: &Value, b: &Value| {
            a == b
                || (a.is_number()
                    && b.is_number()
                    && compare(a, b) == Some(std::cmp::Ordering::Equal))
        };
        let result = match (&actual, &threshold) {
            (Some(a), Some(b)) => match self.op {
                Operator::Eq => equal(a, b),
                Operator::Ne => !equal(a, b),
                Operator::In => b
                    .as_array()
                    .is_some_and(|v| v.iter().any(|item| equal(a, item))),
                Operator::NotIn => b
                    .as_array()
                    .is_some_and(|v| !v.iter().any(|item| equal(a, item))),
                _ => compare(a, b).is_some_and(|order| match self.op {
                    Operator::Gt => order.is_gt(),
                    Operator::Gte => order.is_ge(),
                    Operator::Lt => order.is_lt(),
                    Operator::Lte => order.is_le(),
                    _ => false,
                }),
            },
            (None, Some(_)) => matches!(self.op, Operator::Ne | Operator::NotIn),
            _ => false,
        };
        let summary = if hidden {
            "[REDACTED]".into()
        } else {
            actual.map_or("undefined".into(), |mut v| {
                crate::inspect::mask_field(&self.key, &mut v, &s.ctx.hidden());
                v.to_string()
            })
        };
        let threshold = if mask || hidden {
            Some(json!("[REDACTED]"))
        } else {
            threshold
        };
        (
            result,
            json!({"key":self.key,"op":self.op,"threshold":threshold,"actualSummary":summary,"result":result,"redacted":hidden}),
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Rule {
    pub when: Vec<Predicate>,
    pub then: String,
    pub label: Option<String>,
}
impl Rule {
    pub fn new(branch: &str, when: Vec<Predicate>) -> Self {
        Self {
            when,
            then: branch.into(),
            label: None,
        }
    }
    pub fn label(mut self, s: &str) -> Self {
        self.label = Some(s.into());
        self
    }
}
fn evaluate(s: &mut Scope<'_>, rules: &[Rule], first: bool) -> (Vec<String>, Vec<Value>) {
    let mut matches = vec![];
    let mut evidence = vec![];
    for (i, r) in rules.iter().enumerate() {
        let mut matched = !r.when.is_empty();
        let mut conditions = vec![];
        for p in &r.when {
            let (ok, row) = p.test(s);
            matched &= ok;
            conditions.push(row);
        }
        let mut row = json!({"type":"filter","branch":r.then,"ruleIndex":i,"matched":matched,"conditions":conditions});
        if let Some(label) = &r.label {
            row["label"] = json!(label);
        }
        evidence.push(row);
        if matched {
            matches.push(r.then.clone());
            if first {
                break;
            }
        }
    }
    (matches, evidence)
}

impl Scope<'_> {
    // A rule can return an ID with no corresponding branch. Wait for
    // dispatch before attributing the executed path to a rule.
    fn report_decision(&mut self, event: Value) {
        if self.resolving {
            self.decision = Some(event);
        } else {
            self.ctx.emit(crate::EventKind::Decision, event);
        }
    }
}

pub fn decide(s: &mut Scope<'_>, rules: &[Rule], fallback: &str) -> Result<String> {
    let (mut selected, evidence) = evaluate(s, rules, true);
    let chosen = selected.pop().unwrap_or_else(|| fallback.into());
    s.report_decision(json!({"rules":evidence,"chosen":chosen,"default":fallback}));
    Ok(chosen)
}
pub fn select(s: &mut Scope<'_>, rules: &[Rule]) -> Result<Vec<String>> {
    let (selected, evidence) = evaluate(s, rules, false);
    s.ctx.emit(
        crate::EventKind::Selection,
        json!({"rules":evidence,"selected":selected}),
    );
    Ok(selected)
}

impl Scope<'_> {
    /// Derive a boolean from two numbers, recording the comparison on the write.
    /// Missing or non-numeric operands produce an unknown (JSON null) result.
    pub fn derive(&mut self, destination: &str, p: &Predicate) -> Result<()> {
        let left = self.get(&p.key).cloned();
        let mut hidden = self.masked(&p.key) || self.masked(destination);
        let (right, mut rhs) = match &p.threshold {
            Threshold::Literal(value) => (Some(value.clone()), json!({"literal":true})),
            Threshold::Field(name) => {
                hidden |= self.masked(name);
                (self.get(name).cloned(), json!({"key":name}))
            }
        };
        let mut lhs = json!({"key":p.key});
        if let Some(v) = left.as_ref().filter(|v| v.is_number()) {
            lhs["value"] = v.clone()
        }
        if let Some(v) = right.as_ref().filter(|v| v.is_number()) {
            rhs["value"] = v.clone()
        }
        let a = lhs["value"].as_f64();
        let b = rhs["value"].as_f64();
        let mut derivation =
            json!({"version":1,"op":p.op,"left":lhs,"right":rhs,"outcome":"evaluated"});
        let compare: fn(f64, f64) -> bool = match p.op {
            Operator::Lt => |a, b| a < b,
            Operator::Lte => |a, b| a <= b,
            Operator::Gt => |a, b| a > b,
            Operator::Gte => |a, b| a >= b,
            _ => return Err(crate::Error("derive requires an ordered comparison".into())),
        };
        let value = if let Some((a, b)) = a.zip(b) {
            json!(compare(a, b))
        } else {
            derivation["outcome"] = json!("unknown");
            derivation["reason"] = json!(if left.is_none() || right.is_none() {
                "missing"
            } else {
                "invalid"
            });
            Value::Null
        };
        if self.ctx.options.capture.evaluations {
            self.ctx.emit(
                crate::EventKind::Eval,
                if hidden {
                    json!({"key":destination,"redacted":true})
                } else {
                    derivation.clone()
                },
            )
        }
        if hidden {
            return self.set_redacted(destination, value);
        }
        self.set(destination, value)?;
        if let Some(row) = self
            .pending
            .bundle
            .as_mut()
            .and_then(|b| b.trace.last_mut())
        {
            row.derivation = Some(derivation)
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Decision {
    pub branch: String,
    pub evidence: Value,
}
impl Decision {
    pub fn record(&self) -> Value {
        let rules = self.evidence["rules"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let fell_back = self.evidence["fellBack"] == true;
        let winner = rules
            .last()
            .filter(|r| !fell_back && r["matched"] == true && r["branch"] == self.branch);
        let mut out = json!({"strategy":self.branch,"by":"default"});
        if let Some(r) = winner {
            out["by"] = json!("rule");
            out["rule"] = r["ruleIndex"].clone();
            if r.get("label").is_some() {
                out["label"] = r["label"].clone()
            }
        } else if !fell_back && let Some(label) = self.evidence["defaultLabel"].as_str() {
            out["label"] = json!(label);
        }
        let mut reads = Vec::new();
        for row in rules.iter().filter(|r| winner.is_none_or(|w| w == *r)) {
            for c in row["conditions"].as_array().into_iter().flatten() {
                if !reads.contains(&c["key"]) {
                    reads.push(c["key"].clone())
                }
            }
        }
        out["reads"] = Value::Array(reads);
        out
    }
}
pub fn fixed_record(strategy: &str, label: Option<&str>) -> Value {
    let mut record = json!({"strategy":strategy,"by":"fixed","reads":[]});
    if let Some(l) = label {
        record["label"] = json!(l)
    }
    record
}
/// A standalone decision never retains the caller's values or thresholds.
pub fn decide_from_facts(rules: &[Rule], facts: &crate::State, fallback: &str) -> Result<Decision> {
    let ctx = crate::Context::root(
        crate::Options {
            recording: false,
            ..Default::default()
        },
        None,
    )?;
    let mut view = Scope::new(facts, None, ctx);
    let (mut selected, mut rows) = evaluate(&mut view, rules, true);
    for row in &mut rows {
        for condition in row["conditions"].as_array_mut().into_iter().flatten() {
            condition["redacted"] = json!(true);
            condition["thresholdRedacted"] = json!(true);
            condition["actualSummary"] = json!("[REDACTED]");
            condition["threshold"] = json!("[REDACTED]");
        }
    }
    let branch = selected.pop().unwrap_or_else(|| fallback.to_owned());
    Ok(Decision {
        evidence: json!({"rules":rows,"chosen":branch,"default":fallback}),
        branch,
    })
}

type Condition = Box<dyn Fn(&mut Scope<'_>) -> Result<bool> + Sync + Send>;
/// Ordered host predicates evaluated with the current tracked scope.
pub struct ConditionRule {
    branch: String,
    label: String,
    test: Condition,
}
impl ConditionRule {
    pub fn new(
        branch: &str,
        label: &str,
        test: impl Fn(&mut Scope<'_>) -> Result<bool> + Sync + Send + 'static,
    ) -> Self {
        Self {
            branch: branch.into(),
            label: label.into(),
            test: Box::new(test),
        }
    }
}
pub fn decide_by(
    scope: &mut Scope<'_>,
    rules: &[ConditionRule],
    fallback: &str,
    label: &str,
) -> Result<String> {
    let mut evidence = vec![];
    let mut selected = fallback;
    for (i, r) in rules.iter().enumerate() {
        let answer = (r.test)(scope);
        evidence.push(json!({"ruleIndex":i,"branch":r.branch,"label":r.label,"type":"function","matched":answer.as_ref().copied().unwrap_or(false),"failed":answer.is_err()}));
        if let Err(error) = answer {
            scope.ctx.emit(
                crate::EventKind::Decision,
                json!({"rules":evidence,"failed":true}),
            );
            return Err(error);
        }
        if answer? {
            selected = &r.branch;
            break;
        }
    }
    scope.report_decision(
        json!({"rules":evidence,"chosen":selected,"default":fallback,"defaultLabel":label}),
    );
    Ok(selected.into())
}
