//! Recording and execution policies are independent. The default Rust profile
//! keeps portable deltas with per-write read evidence and propagates failures.
use crate::{FailurePolicy, Options, Scope};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
#[derive(Default, Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Encoding {
    Full,
    #[default]
    Delta,
}
#[derive(Default, Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Retention {
    Full,
    #[default]
    Summary,
    Off,
}
#[derive(Default, Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Protection {
    #[default]
    Error,
    Warn,
    Off,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Capture {
    pub reads: Retention,
    pub writes: Retention,
    pub nested_reads: bool,
    /// Maximum number of scalar read occurrences retained per invocation.
    pub sources: usize,
    pub handoffs: bool,
    pub evaluations: bool,
}
impl Options {
    /// Use reference defaults for fork policy, commit payloads and attribution.
    /// Deletes keep a portable delete verb because JSON has no undefined value.
    pub fn reference_defaults() -> Self {
        Self {
            encoding: Encoding::Full,
            count_back_edges: true,
            qualify_branches: true,
            track_reads: false,
            failure_policy: FailurePolicy::BestEffort,
            capture: Capture {
                reads: Retention::Full,
                writes: Retention::Full,
                ..Default::default()
            },
            ..Default::default()
        }
    }
    pub fn capture(mut self, capture: Capture) -> Self {
        self.capture = capture;
        self
    }
    pub fn encoding(mut self, encoding: Encoding) -> Self {
        self.encoding = encoding;
        self
    }
    pub fn with_defaults(mut self, defaults: crate::State) -> Self {
        self.defaults = defaults;
        self
    }
    pub fn read_only(mut self, values: crate::State) -> Self {
        self.read_only = values;
        self
    }
}
impl Scope<'_> {
    pub fn contains(&self, key: &str) -> bool {
        self.peek(key).is_some()
    }
    pub fn keys(&self) -> Vec<String> {
        let mut keys = std::collections::BTreeSet::new();
        for map in self.visible_layers() {
            keys.extend(map.keys().cloned())
        }
        keys.extend(self.changed_keys().cloned());
        keys.into_iter().filter(|k| self.contains(k)).collect()
    }
    pub(crate) fn observed(&self, key: &str, value: Option<&Value>, mode: Retention) -> Value {
        if self.masked(key) {
            return json!("REDACTED");
        }
        match (mode, value) {
            (Retention::Full, Some(v)) => {
                let mut v = v.clone();
                crate::inspect::mask_field(key, &mut v, &self.ctx.hidden());
                v
            }
            (_, Some(v)) => {
                json!({"type":match v{Value::Null=>"null",Value::Number(_)=>"number",Value::String(_)=>"string",Value::Bool(_)=>"boolean",Value::Array(_)=>"array",Value::Object(_)=>"object"}})
            }
            (_, None) => Value::Null,
        }
    }
}
