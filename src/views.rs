//! Inspect retained, masked events on either side of a serialization boundary.
use crate::{
    Error, Event, EventKind as K, Journal, Observer, Record, Result, Run, Snapshot, State,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
type List = BTreeMap<String, Arc<dyn Observer>>;
#[derive(Clone, Default)]
pub struct Hub(Arc<Mutex<List>>);
impl Hub {
    fn lock(&self) -> std::sync::MutexGuard<'_, List> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn attach(&self, name: &str, observer: impl Observer + 'static) -> bool {
        self.lock()
            .insert(name.into(), Arc::new(observer))
            .is_none()
    }
    pub fn detach(&self, name: &str) -> bool {
        self.lock().remove(name).is_some()
    }
    pub fn list(&self) -> Vec<String> {
        self.lock().keys().cloned().collect()
    }
}
impl Observer for Hub {
    fn observe(&self, e: &Event) {
        let observers: Vec<_> = self.lock().values().cloned().collect();
        for observer in observers {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| observer.observe(e)));
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Witness {
    pub events: Vec<Event>,
    pub omitted: usize,
}
#[derive(Debug, Clone, Serialize)]
pub struct Quality {
    pub closed: bool,
    pub gaps: Vec<String>,
    pub commits: usize,
    pub recording: bool,
    pub trace: Value,
}
impl Quality {
    pub fn complete(&self) -> bool {
        self.closed && self.recording && self.gaps.is_empty()
    }
}
#[derive(Default, Debug, Serialize)]
pub struct Summary {
    pub counts: BTreeMap<String, usize>,
    pub metrics: BTreeMap<String, f64>,
    pub failed_attempts: usize,
    pub duration_micros: u64,
}
#[derive(Debug, Clone, Copy)]
pub enum Narrative {
    Ordinary,
    Adaptive(usize),
    Milestones,
    Progressive,
    RunLength,
    SeparateLoops,
    SilentLoops,
    Window(usize),
}
#[derive(Debug, Clone, Copy)]
pub enum Depth {
    Failures,
    Control,
    All,
}
#[derive(Debug, Serialize)]
pub struct Story {
    pub lines: Vec<String>,
    pub suppressed: usize,
}
#[derive(Debug, Serialize)]
pub struct History {
    pub state: State,
    pub writers: Vec<(usize, String)>,
    pub read_prefixes: Vec<String>,
    pub gaps: Vec<String>,
}
impl Journal {
    pub fn witness(&self) -> Witness {
        Witness {
            events: self.events(),
            omitted: 0,
        }
    }
    pub fn recent(&self, max: usize) -> Witness {
        let mut w = self.witness();
        w.omitted = w.events.len().saturating_sub(max);
        w.events.drain(..w.omitted);
        w
    }
}
impl Witness {
    pub fn for_run(&self, id: &str) -> Self {
        Self {
            events: self
                .events
                .iter()
                .filter(|e| e.run_id == id)
                .cloned()
                .collect(),
            omitted: self.omitted,
        }
    }
    pub fn at(&self, id: &str) -> impl Iterator<Item = &Event> {
        self.events.iter().filter(move |e| e.runtime_stage_id == id)
    }
    pub fn quality(&self) -> Quality {
        let mut q = Quality {
            closed: false,
            gaps: vec![],
            commits: 0,
            recording: false,
            trace: Value::Null,
        };
        if self.omitted > 0 {
            q.gaps.push("truncated history".into())
        }
        let mut seq = self.events.iter().map(|e| e.sequence).collect::<Vec<_>>();
        seq.sort_unstable();
        if seq.iter().enumerate().any(|(i, n)| i != *n) {
            q.gaps.push("missing or duplicate event".into())
        }
        let mut opens = 0;
        let mut ends = 0;
        for e in &self.events {
            match e.kind {
                K::RunStart => {
                    opens += 1;
                    q.recording = e.data["recording"] == true;
                    q.trace = e.data["trace"].clone();
                    if !q.recording {
                        q.gaps.push("recording disabled".into())
                    }
                    if e.data["resume"] == true {
                        q.gaps.push("earlier leg unavailable".into())
                    }
                    if e.data["attribution"] != true {
                        q.gaps.push("provenance disabled".into())
                    }
                    let c = &e.data["capture"];
                    for k in ["reads", "writes"] {
                        if c[k] != "full" {
                            q.gaps.push(format!("{k} not fully retained"))
                        }
                    }
                    if c["sources"] == 0 {
                        q.gaps.push("source occurrences disabled".into())
                    }
                    if c["handoffs"] != true {
                        q.gaps.push("handoffs disabled".into())
                    }
                    if c["evaluations"] != true {
                        q.gaps.push("evaluations disabled".into())
                    }
                    if c["nested_reads"] != true {
                        q.gaps.push("nested reads disabled".into())
                    }
                }
                K::RunEnd => {
                    ends += 1;
                    if e.data["outcome"] != "ok" {
                        q.gaps.push("nonterminal or failed run".into())
                    }
                }
                K::Commit => q.commits += 1,
                K::Handoff
                    if e.data["mapping"]["customInput"] == true
                        || e.data["mapping"]["customOutput"] == true =>
                {
                    q.gaps.push("opaque mapping".into())
                }
                K::Gap | K::Truncated => q.gaps.push(e.data.to_string()),
                _ => {}
            }
        }
        q.closed = opens == 1
            && ends == 1
            && self.events.first().is_some_and(|e| e.kind == K::RunStart)
            && self.events.last().is_some_and(|e| e.kind == K::RunEnd)
            && self
                .events
                .iter()
                .all(|e| e.run_id == self.events[0].run_id);
        if !q.closed {
            q.gaps.push("missing or mixed lifecycle".into())
        }
        q
    }
    pub fn attempts(&self, series: &str) -> Vec<&Event> {
        self.events
            .iter()
            .filter(|e| e.kind == K::Attempt && e.data["series"] == series)
            .collect()
    }
    pub fn summary(&self) -> Summary {
        let mut result = Summary::default();
        for e in &self.events {
            *result.counts.entry(e.kind.to_string()).or_default() += 1;
            if e.kind == K::Metric
                && let Some(m) = e.data.as_object()
            {
                for (k, v) in m {
                    if let Some(x) = v.as_f64() {
                        *result.metrics.entry(k.clone()).or_default() += x
                    }
                }
            }
            if e.kind == K::Attempt && e.data["outcome"] != "ok" {
                result.failed_attempts += 1
            }
            if e.kind == K::RunEnd {
                result.duration_micros += e.data["durationMicros"].as_u64().unwrap_or(0)
            }
        }
        result
    }
    pub fn view(&self, level: Depth) -> impl Iterator<Item = &Event> {
        self.events.iter().filter(move |e| match level {
            Depth::All => true,
            Depth::Failures => matches!(e.kind, K::BranchError | K::Error | K::Warning | K::Gap),
            Depth::Control => !matches!(
                e.kind,
                K::Write
                    | K::Read
                    | K::Source
                    | K::Metric
                    | K::Debug
                    | K::Eval
                    | K::Log
                    | K::StreamToken
            ),
        })
    }
    pub fn skipped_at(&self, decision: &str, path: &str) -> Vec<&Event> {
        self.at(decision)
            .filter(|e| {
                e.kind == K::Skipped
                    && e.data["paths"]
                        .as_array()
                        .is_some_and(|p| p.iter().any(|k| k == path))
            })
            .collect()
    }
    pub fn story(&self, policy: Narrative) -> Story {
        self.format_story(policy, |e| format!("{} {}", e.runtime_stage_id, e.kind))
    }
    pub fn format_story(&self, policy: Narrative, format: impl Fn(&Event) -> String) -> Story {
        let mut lines = vec![];
        let mut seen = BTreeMap::<String, usize>::new();
        let mut total = 0;
        let mut previous = String::new();
        let mut run = 0;
        for e in self.view(Depth::Control) {
            let milestone = matches!(
                e.kind,
                K::Error
                    | K::BranchError
                    | K::RunStart
                    | K::RunEnd
                    | K::Pause
                    | K::Resume
                    | K::Decision
                    | K::Selection
                    | K::Break
                    | K::Retry
                    | K::Mount
                    | K::Gap
            );
            if !milestone && !matches!(e.kind, K::Loop | K::Commit) {
                continue;
            }
            total += 1;
            let key = format!(
                "{} {}",
                e.runtime_stage_id.split('#').next().unwrap_or(""),
                e.kind
            );
            let occurrence = seen.entry(key.clone()).or_default();
            *occurrence += 1;
            if !milestone {
                match policy {
                    Narrative::Milestones => continue,
                    Narrative::Progressive if !occurrence.is_power_of_two() => continue,
                    Narrative::SilentLoops if *occurrence > 1 || e.kind == K::Loop => continue,
                    Narrative::Adaptive(n) if *occurrence > n => continue,
                    Narrative::RunLength if previous == key => {
                        run += 1;
                        lines.pop();
                        lines.push(format!("{} ×{run}", format(e)));
                        continue;
                    }
                    _ => {}
                }
            }
            previous = key;
            run = 1;
            lines.push(
                if matches!(policy, Narrative::SeparateLoops) && e.kind == K::Loop {
                    format!("iteration {} · {}", occurrence, format(e))
                } else {
                    format(e)
                },
            )
        }
        if let Narrative::Window(n) = policy {
            lines.drain(..lines.len().saturating_sub(n));
        }
        Story {
            suppressed: total - lines.len(),
            lines,
        }
    }
}
impl Record {
    pub fn history(&self, path: &str, through: usize) -> Result<History> {
        let state = self.after(through)?;
        let prefix = Record {
            initial_state: self.initial_state.clone(),
            commit_log: self.commit_log[..through].to_vec(),
        };
        let origins = prefix.explain(path);
        let mut result = History {
            state,
            writers: vec![],
            read_prefixes: vec![],
            gaps: vec![],
        };
        for origin in origins {
            result
                .writers
                .push((origin.index, origin.runtime_stage_id.to_string()));
            result
                .read_prefixes
                .extend(origin.write.read_keys.iter().cloned());
            if !origin.write.provenance {
                result.gaps.push("missing provenance".into())
            }
            if !origin.external_inputs.is_empty() {
                result.gaps.push("external inputs".into())
            }
            if self.commit_log[origin.index]
                .redacted_paths
                .contains(&origin.write.path)
            {
                result.gaps.push("redacted".into())
            }
        }
        if result.writers.is_empty() {
            result.gaps.push("no recorded writer".into())
        }
        Ok(result)
    }
}
impl Snapshot {
    pub fn json(&self) -> Result<String> {
        serde_json::to_string(self).map_err(|e| Error(e.to_string()))
    }
    pub fn subtree(&self, path: &str) -> Option<&Self> {
        path.split('/')
            .filter(|s| !s.is_empty())
            .try_fold(self, |x, k| x.subflow_results.get(k))
    }
}
impl Run {
    pub fn manifest(&self) -> BTreeMap<String, usize> {
        fn walk(r: &Run, prefix: &str, out: &mut BTreeMap<String, usize>) {
            out.insert(prefix.into(), r.record.commit_log.len());
            for (k, child) in &r.children {
                walk(
                    child,
                    &if prefix.is_empty() {
                        k.clone()
                    } else {
                        format!("{prefix}/{k}")
                    },
                    out,
                )
            }
        }
        let mut out = BTreeMap::new();
        walk(self, "", &mut out);
        out
    }
}

type Buffer = std::collections::VecDeque<Event>;
/// Bound event retention at insertion time. The witness counts omitted events.
#[derive(Clone)]
pub struct Window {
    capacity: usize,
    state: Arc<Mutex<(Buffer, usize)>>,
}
impl Window {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            state: Default::default(),
        }
    }
    pub fn snapshot(&self) -> Witness {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Witness {
            events: state.0.iter().cloned().collect(),
            omitted: state.1,
        }
    }
    pub fn clear(&self) {
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) = Default::default()
    }
}
impl Observer for Window {
    fn observe(&self, e: &Event) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.0.len() == self.capacity {
            state.1 += 1;
            state.0.pop_front();
        }
        if self.capacity > 0 {
            state.0.push_back(e.clone())
        }
    }
}
