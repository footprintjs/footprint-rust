#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod chart;
pub use chart::{Chart, Execution};
mod observer;
pub use observer::{EventKind, WorkerObserver};
mod typed;
pub use typed::{Key, Resources};
mod correlation;
pub use correlation::{Correlation, Traceparent, format_traceparent, parse_traceparent};
mod contract;
pub use contract::{Contract, validate_schema};
mod effects;
mod execution;
mod flow;
pub use effects::{Effect, MAX_IDEMPOTENCY_KEY_LENGTH, valid_key as valid_idempotency_key};
mod tasks;
pub use tasks::RunTask;
mod inspect;
mod parallel;
mod rules;
mod runtime;
mod scope;
mod sinks;
pub use sinks::{FileSink, MemorySink, Sink};

pub use execution::{Checkpoint, Detached, Executor, Failure, Outcome};
pub use inspect::{Node, Origin, Snapshot, Trace};
pub use rules::{
    Decision, Operator, Predicate, Rule, Threshold, decide, decide_from_facts, fixed_record, select,
};
pub use runtime::{
    Attempt, Cancellation, Context, Event, FailurePolicy, Journal, Observer, Options, Retry, Stream,
};

pub use flow::{BudgetStep, Flow, Stage, TimeBudget, Unbounded};
pub use scope::Scope;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::fmt;

pub type State = Map<String, Value>;
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone)]
pub struct Error(pub String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Error {}

/// Each child has its own state and replayable record. The envelope is for the runner.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Run {
    pub state: State,
    pub record: Record,
    pub children: BTreeMap<String, Run>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Record {
    pub initial_state: State,
    pub commit_log: Vec<Bundle>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Bundle {
    pub runtime_stage_id: String,
    pub trace: Vec<Write>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub overwrite: State,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub updates: State,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<Phase>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub untracked_sources: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub redacted_paths: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outside_inputs: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub began_at: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Phase {
    Repeat,
    Exit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Write {
    pub path: String,
    pub verb: Verb,
    pub read_keys: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub read_attempts: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub derivation: Option<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Verb {
    Set,
    Merge,
    Append,
    Delete,
}

fn check_name(name: &str) -> Result<()> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(Error(format!("invalid stage or field name {name:?}")));
    }
    Ok(())
}
