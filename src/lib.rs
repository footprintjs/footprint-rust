//! A small native flowchart executor with JSON records for Foottrace.
//!
//! ```
//! use footprint_rs::Flow;
//! let chart = Flow::new()
//!     .stage("load", |s| s.set("units", 2))
//!     .stage("double", |s| {
//!         let n = s.integer("units")?;
//!         s.set("total", 2 * n)
//!     });
//! let run = chart.run()?;
//! assert_eq!(run.state["total"], 4);
//! assert_eq!(run.record.commit_log[1].trace[0].read_keys, ["units"]);
//! # Ok::<(), footprint_rs::Error>(())
//! ```

mod flow;
mod scope;

pub use flow::{Flow, Stage};
pub use scope::Scope;
use serde::Serialize;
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
#[derive(Debug, Default, Serialize)]
pub struct Run {
    pub state: State,
    pub record: Record,
    pub children: BTreeMap<String, Run>,
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Record {
    pub initial_state: State,
    pub commit_log: Vec<Bundle>,
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Bundle {
    pub runtime_stage_id: String,
    pub trace: Vec<Write>,
    #[serde(skip_serializing_if = "Map::is_empty")]
    pub overwrite: State,
    #[serde(skip_serializing_if = "Map::is_empty")]
    pub updates: State,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<Phase>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Phase {
    Repeat,
    Exit,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Write {
    pub path: String,
    pub verb: Verb,
    pub read_keys: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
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
