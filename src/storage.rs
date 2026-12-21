//! Indexed access to newline-delimited Foottrace storage entries.
use crate::{Bundle, Error, Record, Result, Sink, State};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    path::Path,
    sync::Mutex,
};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Address {
    pub log_run_id: String,
    pub drill_path: Vec<String>,
}
impl Address {
    pub fn root(id: impl Into<String>) -> Self {
        Self {
            log_run_id: id.into(),
            drill_path: vec![],
        }
    }
    pub fn child(&self, mount: impl Into<String>) -> Self {
        let mut a = self.clone();
        a.drill_path.push(mount.into());
        a
    }
}
#[derive(Debug, Clone, Serialize)]
pub struct StoredLog {
    pub record: Record,
    pub meta: Value,
    pub outcome: Option<String>,
    pub closed_meta: Value,
    pub notes: Vec<Value>,
    pub pauses: Vec<usize>,
    pub offsets: Vec<u64>,
    pub gaps: Vec<String>,
}
impl StoredLog {
    pub fn complete(&self) -> bool {
        self.gaps.is_empty() && self.outcome.is_some()
    }
    pub fn state_after(&self, count: usize) -> Result<State> {
        self.record.after(count)
    }
}
#[derive(Debug, Default, Clone)]
pub struct StoredRecord {
    pub logs: BTreeMap<Address, StoredLog>,
    pub unread: Vec<String>,
}
fn err(e: impl std::fmt::Display) -> Error {
    Error(e.to_string())
}
fn address(e: &Value) -> Result<Address> {
    let a: Address = serde_json::from_value(e["address"].clone()).map_err(err)?;
    if a.log_run_id.is_empty() || a.drill_path.iter().any(String::is_empty) {
        return Err(err("empty address"));
    }
    Ok(a)
}
impl StoredRecord {
    pub fn complete(&self) -> bool {
        !self.logs.is_empty()
            && self.unread.is_empty()
            && self.logs.values().all(StoredLog::complete)
    }
    pub fn root(&self, id: &str) -> Option<&StoredLog> {
        self.logs.get(&Address::root(id))
    }
    pub fn subtree<'a>(
        &'a self,
        a: &'a Address,
    ) -> impl Iterator<Item = (&'a Address, &'a StoredLog)> {
        self.logs.iter().filter(move |(key, _)| {
            key.log_run_id == a.log_run_id && key.drill_path.starts_with(&a.drill_path)
        })
    }
    /// Explicitly opt into the JS full-mode convention where a missing
    /// set payload means undefined. Use only with a trusted full-mode log.
    pub fn from_js_full(entries: &[Value]) -> Self {
        let mut out = Self::default();
        let mut offset = 0;
        for entry in entries {
            let mut e = entry.clone();
            if e["kind"] == "commit" {
                let bundle = &mut e["bundle"];
                if let Some(rows) = bundle["trace"].as_array() {
                    let deletes = rows
                        .iter()
                        .enumerate()
                        .filter_map(|(i, row)| {
                            let path = row["path"].as_str()?;
                            let parts = path.split('\u{1f}');
                            let missing = parts
                                .clone()
                                .try_fold(&bundle["overwrite"], |v, key| v.get(key))
                                .is_none();
                            (row["verb"] == "set" && missing).then_some(i)
                        })
                        .collect::<Vec<_>>();
                    for i in deletes {
                        bundle["trace"][i]["verb"] = "delete".into()
                    }
                }
            }
            out.add(&e, offset);
            offset += serde_json::to_vec(entry).unwrap_or_default().len() as u64 + 1;
        }
        out
    }
    pub fn from_entries(entries: &[Value]) -> Self {
        let mut out = Self::default();
        let mut offset = 0;
        for e in entries {
            out.add(e, offset);
            offset += serde_json::to_vec(e).unwrap_or_default().len() as u64 + 1
        }
        out
    }
    fn add(&mut self, e: &Value, offset: u64) {
        if let Err(error) = self.accept(e, offset) {
            self.unread.push(format!("{offset}: {error}"))
        }
    }
    fn accept(&mut self, e: &Value, offset: u64) -> Result<()> {
        let a = address(e)?;
        if e["kind"] == "opened" {
            if self.logs.contains_key(&a) {
                return Err(err("duplicate open"));
            }
            if !a.drill_path.is_empty() {
                let mut parent = a.clone();
                parent.drill_path.pop();
                if self.logs.get(&parent).is_none_or(|p| p.outcome.is_some()) {
                    return Err(err("no open parent"));
                }
            }
            let initial_state = serde_json::from_value(e["initialState"].clone()).map_err(err)?;
            self.logs.insert(
                a,
                StoredLog {
                    record: Record {
                        initial_state,
                        commit_log: vec![],
                    },
                    meta: e["meta"].clone(),
                    outcome: None,
                    closed_meta: Value::Null,
                    notes: Vec::new(),
                    pauses: Vec::new(),
                    offsets: vec![],
                    gaps: vec![],
                },
            );
            return Ok(());
        }
        let log = self.logs.get_mut(&a).ok_or_else(|| err("missing open"))?;
        if log.outcome.as_deref() == Some("paused")
            && e["kind"] == "note"
            && e["note"] == "resume"
            && e["data"]["runId"].is_string()
        {
            log.pauses.push(log.record.commit_log.len());
            log.outcome = None;
            log.closed_meta = Value::Null;
        }
        if log.outcome.is_some() {
            return Err(err("entry after close"));
        }
        let next = log.record.commit_log.len() as u64;
        match e["kind"].as_str() {
            Some("commit") => {
                let b = &e["bundle"];
                if b["idx"].as_u64() != Some(next) || !log.gaps.is_empty() {
                    log.gaps.push(format!("expected {next} at {offset}"));
                    return Ok(());
                }
                let bundle: Bundle = serde_json::from_value(b.clone()).map_err(err)?;
                if bundle.runtime_stage_id.is_empty()
                    || bundle
                        .trace
                        .iter()
                        .any(|r| r.path.split('\u{1f}').any(str::is_empty))
                {
                    return Err(err("empty commit identifier"));
                }
                log.record.commit_log.push(bundle);
                log.offsets.push(offset);
            }
            Some("note") if e["note"].is_string() && e.get("data").is_some() => {
                log.notes.push(e.clone())
            }
            Some("closed") => {
                if e["commits"].as_u64() != Some(next) {
                    log.gaps.push(format!("length mismatch at {offset}"))
                }
                let outcome = e["outcome"]
                    .as_str()
                    .ok_or_else(|| err("missing outcome"))?;
                if !matches!(
                    outcome,
                    "ok" | "failed" | "paused" | "aborted" | "cancelled" | "error"
                ) {
                    return Err(err("unsupported outcome"));
                }
                log.outcome = Some(outcome.into());
                log.closed_meta = e["meta"].clone();
                if let Err(error) = log.record.replay() {
                    log.gaps.push(error.to_string())
                }
            }
            _ => return Err(err("unsupported entry")),
        }
        Ok(())
    }
    pub fn read(mut stream: impl BufRead, max_bytes: u64, max_entry: usize) -> Result<Self> {
        let mut out = Self::default();
        let mut buf = Vec::new();
        let mut offset = 0u64;
        loop {
            buf.clear();
            let limit = (max_entry as u64).min(max_bytes - offset);
            let n = stream
                .by_ref()
                .take(limit.saturating_add(1))
                .read_until(b'\n', &mut buf)
                .map_err(err)?;
            if n == 0 {
                break;
            }
            if n as u64 > limit {
                return Err(err("stored record byte limit"));
            }
            match serde_json::from_slice(&buf) {
                Ok(v) => out.add(&v, offset),
                Err(e) => out.unread.push(format!("{offset}: {e}")),
            }
            offset += n as u64
        }
        Ok(out)
    }
    /// Open an existing file read-only and reject incomplete captures.
    pub fn published(path: impl AsRef<Path>, max_bytes: u64, max_entry: usize) -> Result<Self> {
        let out = Self::read(
            BufReader::new(File::open(path).map_err(err)?),
            max_bytes,
            max_entry,
        )?;
        if !out.complete() {
            return Err(err("incomplete or unsupported record"));
        }
        Ok(out)
    }
    pub fn lookup(
        &self,
        reader: &mut (impl BufRead + Seek),
        a: &Address,
        idx: usize,
        max_entry: usize,
    ) -> Result<Value> {
        let offset = self
            .logs
            .get(a)
            .and_then(|l| l.offsets.get(idx))
            .ok_or_else(|| err("missing commit"))?;
        reader.seek(SeekFrom::Start(*offset)).map_err(err)?;
        let mut buf = Vec::new();
        reader
            .take((max_entry as u64).saturating_add(1))
            .read_until(b'\n', &mut buf)
            .map_err(err)?;
        if buf.len() > max_entry {
            return Err(err("entry limit"));
        }
        let e: Value = serde_json::from_slice(&buf).map_err(err)?;
        if address(&e)? != *a || e["kind"] != "commit" || e["bundle"]["idx"] != idx {
            return Err(err("stale index"));
        }
        Ok(e["bundle"].clone())
    }
}
/// Add a live index to a compact JSON Lines writer.
pub struct IndexedSink<S> {
    inner: S,
    state: Mutex<(StoredRecord, u64)>,
}
impl<S: Sink> IndexedSink<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            state: Default::default(),
        }
    }
    pub fn snapshot(&self) -> StoredRecord {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .0
            .clone()
    }
}
impl<S: Sink> Sink for IndexedSink<S> {
    fn write(&self, e: &Value) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| err("index poisoned"))?;
        self.inner.write(e)?;
        let offset = state.1;
        state.0.add(e, offset);
        state.1 += serde_json::to_vec(e).map_err(err)?.len() as u64 + 1;
        Ok(())
    }
    fn flush(&self) -> Result<()> {
        self.inner.flush()
    }
}
