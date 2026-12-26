#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod mapping;
mod questions;
mod refusal;
pub use mapping::{ArrayMerge, Mapping};
mod policy;
pub use policy::{Capture, Encoding, Protection, Retention};
mod chart;
pub use chart::{Chart, Execution};
mod evidence;
pub use evidence::{
    AbsentReads, BranchSegment, Component, ControlLink, Evidence, Inspection, ReadLocation,
    WriterStatus,
};
mod views;
pub use views::{Depth, History, Hub, Narrative, Quality, Story, Summary, Window, Witness};
mod observer;
pub use observer::{EventKind, ObserverStats, Overflow, WorkerObserver};
mod typed;
pub use typed::{Key, Resources};
mod correlation;
pub use correlation::{Correlation, Traceparent, format_traceparent, parse_traceparent};
mod contract;
pub use contract::{Contract, validate_schema};
mod effects;
mod execution;
mod flow;
mod records;
pub use effects::{Effect, MAX_IDEMPOTENCY_KEY_LENGTH, valid_key as valid_idempotency_key};
mod tasks;
pub use tasks::RunTask;
mod children;
pub use children::{ChildSession, DetachedGroup, WaitHandle};
mod delivery;
mod inspect;
mod parallel;
mod rules;
mod runtime;
mod scope;
mod stop;
pub use delivery::{Delivery, Flush, OnError, SinkStats};
mod storage;
pub mod strategy;
pub use storage::{Address, IndexedSink, StoredLog, StoredRecord};
mod sinks;
pub use sinks::{FileSink, MemorySink, Sink};

pub use execution::{Checkpoint, Detached, Executor, Failure, Outcome};
pub use inspect::{Node, Origin, Snapshot, Trace};
pub use rules::{
    ConditionRule, Decision, Operator, Predicate, Rule, Threshold, decide, decide_by,
    decide_from_facts, fixed_record, select,
};
pub use runtime::{
    Attempt, Cancellation, Context, Event, FailurePolicy, Journal, Observer, Options, Retry, Stream,
};

pub use flow::{BudgetAssumptions, BudgetStep, Flow, Registry, Stage, TimeBudget, Unbounded};
pub use scope::Scope;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::fmt;

pub type State = Map<String, Value>;
pub type Result<T> = std::result::Result<T, Error>;

mod reliability;
pub use reliability::{FailureKind, RunError, Trial, Wait, attempt};
pub type Error = RunError;
/// Convenience constructor for an application error.
#[allow(non_snake_case)]
pub fn Error(message: String) -> RunError {
    RunError::new(FailureKind::Application, message)
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Error {}

/// Each child has its own state and replayable record. The envelope is for the runner.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Run {
    #[serde(skip)]
    pub placement: Option<String>,
    pub state: State,
    pub record: Record,
    pub children: BTreeMap<String, Run>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Record {
    pub initial_state: State,
    #[serde(deserialize_with = "records::read_short")]
    pub commit_log: Vec<Bundle>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Bundle {
    pub runtime_stage_id: String,
    #[serde(deserialize_with = "records::read_short")]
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

#[derive(Debug, Clone)]
pub struct Write {
    pub path: String,
    pub verb: Verb,
    pub read_keys: Vec<String>,
    pub read_attempts: Vec<String>,
    pub derivation: Option<Value>,
    pub provenance: bool,
}
impl Serialize for Write {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = s.serialize_map(None)?;
        map.serialize_entry("path", &self.path)?;
        map.serialize_entry("verb", &self.verb)?;
        if self.provenance {
            map.serialize_entry("readKeys", &self.read_keys)?
        }
        if !self.read_attempts.is_empty() {
            map.serialize_entry("readAttempts", &self.read_attempts)?
        }
        if let Some(v) = &self.derivation {
            map.serialize_entry("derivation", v)?
        }
        map.end()
    }
}
impl<'de> Deserialize<'de> for Write {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Wire {
            path: String,
            verb: Verb,
            read_keys: Option<Vec<String>>,
            #[serde(default)]
            read_attempts: Vec<String>,
            derivation: Option<Value>,
        }
        let x = Wire::deserialize(d)?;
        Ok(Self {
            path: x.path,
            verb: x.verb,
            provenance: x.read_keys.is_some(),
            read_keys: x.read_keys.unwrap_or_default(),
            read_attempts: x.read_attempts,
            derivation: x.derivation,
        })
    }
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
