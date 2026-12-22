//! Value-free links at a particular commit or decision.
use crate::{
    Error, EventKind as K, Executor, History, ObserverStats, Quality, Result, Run, SinkStats,
    Snapshot, Witness,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BranchSegment<'a> {
    pub owner: &'a str,
    pub index: usize,
}
impl<'a> BranchSegment<'a> {
    pub fn parse(s: &'a str) -> Option<Self> {
        let (owner, idx) = s.split_once('~')?;
        crate::check_name(owner).ok()?;
        let index = idx.parse().ok()?;
        if idx != format!("{index}") {
            return None;
        }
        Some(Self { owner, index })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Component {
    pub owner: String,
    pub acknowledged: bool,
    pub missing: usize,
}
impl Component {
    pub fn observer(owner: &str, stats: ObserverStats) -> Self {
        let missing = stats.received.saturating_sub(stats.delivered) as usize;
        Self {
            owner: owner.into(),
            acknowledged: missing == 0 && stats.received > 0,
            missing,
        }
    }
    pub fn storage(owner: &str, stats: &SinkStats, durable: bool) -> Self {
        let missing = stats.pending + stats.failures;
        Self {
            owner: owner.into(),
            acknowledged: durable && missing == 0 && stats.flushes > 0,
            missing,
        }
    }
}
#[derive(Debug, Serialize)]
pub struct Inspection {
    pub snapshot: Snapshot,
    pub manifest: BTreeMap<String, usize>,
    pub quality: Quality,
    pub evidence: Witness,
    pub components: Vec<Component>,
}
impl Executor<'_> {
    pub fn inspect(&self, components: Vec<Component>) -> Result<Inspection> {
        let r = self
            .snapshot()
            .ok_or_else(|| Error("no run to inspect".into()))?;
        let evidence = self.journal.witness();
        let mut quality = evidence.quality();
        for c in &components {
            if !c.acknowledged || c.missing != 0 {
                quality
                    .gaps
                    .push(format!("unconfirmed component {}", c.owner))
            }
        }
        let manifest = r.manifest();
        if manifest.values().sum::<usize>() != quality.commits {
            quality
                .gaps
                .push("commit history not fully observed".into())
        }
        Ok(Inspection {
            snapshot: r.recorded_snapshot()?,
            manifest,
            quality,
            evidence,
            components,
        })
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum WriterStatus {
    Skipped,
    Observed,
    DeclaredOnly,
    Undeclared,
    Unknown,
}
#[derive(Debug, Serialize)]
pub struct Evidence {
    pub local: History,
    pub transfers: Vec<(String, String, String)>,
    pub attempts: Vec<String>,
    pub controls: Vec<ControlLink>,
    pub gaps: Vec<String>,
}
/// An observed edge to a specific occurrence. No values or timing inference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlLink {
    pub source: String,
    pub target: String,
    pub relation: String,
    pub sequence: usize,
}
impl Witness {
    /// Query a single run. Missing events do not imply an unconditional execution.
    pub fn controls(&self, target: &str) -> Vec<ControlLink> {
        let mut links = self
            .at(target)
            .filter(|e| e.kind == K::Control)
            .filter_map(|e| {
                Some(ControlLink {
                    source: e.data["source"].as_str()?.into(),
                    relation: e.data["relation"].as_str()?.into(),
                    target: target.to_owned(),
                    sequence: e.sequence,
                })
            })
            .collect::<Vec<_>>();
        links.sort_by_key(|link| link.sequence);
        links
    }
    pub fn writer_at(&self, occurrence: &str, field: &str, through: usize) -> WriterStatus {
        if self.omitted > 0
            || self.events.is_empty()
            || self
                .events
                .iter()
                .any(|e| e.run_id != self.events[0].run_id)
        {
            return WriterStatus::Unknown;
        }
        let mut events = self
            .events
            .iter()
            .filter(|e| e.sequence <= through)
            .collect::<Vec<_>>();
        events.sort_by_key(|e| e.sequence);
        if events.len() != through.saturating_add(1)
            || events.iter().enumerate().any(|(i, e)| e.sequence != i)
        {
            return WriterStatus::Unknown;
        }
        if !events
            .first()
            .is_some_and(|e| e.kind == K::RunStart && e.data["recording"] == true)
        {
            return WriterStatus::Unknown;
        }
        let mut declared = false;
        let mut observed = false;
        let mut finished = false;
        for e in events
            .into_iter()
            .filter(|e| e.runtime_stage_id == occurrence)
        {
            let has = |key: &str| {
                e.data[key]
                    .as_array()
                    .is_some_and(|v| v.iter().any(|x| x == field))
            };
            match e.kind {
                K::Skipped if has("paths") => return WriterStatus::Skipped,
                K::StageStart => declared = has("declared"),
                K::StageEnd if e.data["status"] == "failed" => finished = true,
                K::Commit => {
                    finished = true;
                    observed |= e.data["writes"].as_array().is_some_and(|list| {
                        list.iter()
                            .any(|r| r["path"] == field.replace('.', "\u{1f}"))
                    })
                }
                _ => {}
            }
        }
        match (declared, observed, finished) {
            (true, true, _) => WriterStatus::Observed,
            (false, true, _) => WriterStatus::Undeclared,
            (true, false, true) => WriterStatus::DeclaredOnly,
            _ => WriterStatus::Unknown,
        }
    }
    pub fn explain(&self, run: &Run, path: &str, count: usize) -> Result<Evidence> {
        let local = run.record.history(path, count)?;
        let mut gaps = local.gaps.clone();
        let mut transfers = Vec::new();
        let mut attempts = Vec::new();
        let mut controls = Vec::new();
        let mut stack = vec![(run, path.to_owned(), count)];
        while let Some((r, key, n)) = stack.pop() {
            let mut record = r.record.clone();
            record.commit_log.truncate(n);
            for origin in record.explain(&key) {
                attempts.extend(origin.write.read_attempts.iter().cloned());
                let id = origin.runtime_stage_id;
                controls.extend(self.controls(id));
                let Some(child) = r
                    .children
                    .values()
                    .find(|v| v.placement.as_deref() == Some(id))
                else {
                    continue;
                };
                let mapped = self
                    .at(id)
                    .filter(|e| e.kind == K::Handoff && e.data["direction"] == "out")
                    .filter_map(|e| e.data["mapping"]["output"].as_array())
                    .flatten()
                    .find(|p| p[0] == origin.write.path)
                    .and_then(|p| p[1].as_str());
                if let Some(source) = mapped {
                    transfers.push((id.to_owned(), source.to_owned(), origin.write.path.clone()));
                    stack.push((child, source.to_owned(), child.record.commit_log.len()));
                } else {
                    gaps.push(format!("unknown transfer at {id}"))
                }
            }
        }
        if !self.quality().complete() {
            gaps.push("limited event capture".into())
        }
        Ok(Evidence {
            local,
            transfers,
            attempts,
            controls,
            gaps,
        })
    }
}

/// Value-free evidence from the final reads in one recorded occurrence.
/// A key may be absent at the root and present in a fork's namespace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AbsentReads {
    pub keys: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub elsewhere: Vec<ReadLocation>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub more_elsewhere: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ReadLocation {
    pub key: String,
    pub path: String,
    pub writer: String,
}

impl Witness {
    /// Use the corresponding run's record. A read prefix alone cannot say
    /// whether a lookup succeeded. Incomplete or withheld evidence yields None.
    pub fn absent_reads(
        &self,
        record: &crate::Record,
        occurrence: &str,
    ) -> Result<Option<AbsentReads>> {
        if self.omitted != 0 || !self.quality().closed {
            return Ok(None);
        }
        let Some(index) = record
            .commit_log
            .iter()
            .position(|b| b.runtime_stage_id == occurrence)
        else {
            return Ok(None);
        };
        let mut events = self.events.iter().collect::<Vec<_>>();
        events.sort_unstable_by_key(|e| e.sequence);
        if events
            .iter()
            .enumerate()
            .any(|(i, e)| e.sequence != i || matches!(e.kind, K::Gap | K::Truncated))
        {
            return Ok(None);
        }
        let mut missing = std::collections::BTreeSet::new();
        for event in events
            .into_iter()
            .filter(|e| e.runtime_stage_id == occurrence)
        {
            if event.kind == K::Attempt
                && event.data["kind"] == "stage"
                && event.data["next"] == "retry"
            {
                missing.clear();
            }
            if event.kind != K::Read {
                continue;
            }
            let Some(key) = event.data["key"].as_str() else {
                return Ok(None);
            };
            if event.data["present"] == false && event.data["observation"] != "REDACTED" {
                missing.insert(key);
            } else {
                missing.remove(key);
            }
        }
        if missing.is_empty() {
            return Ok(None);
        }
        let before = record.after(index)?;
        let mut result = AbsentReads {
            keys: Vec::new(),
            elsewhere: Vec::new(),
            more_elsewhere: Vec::new(),
        };
        for key in missing {
            // A step that cleared its own value may have read it earlier.
            if before.contains_key(key)
                || record.commit_log[index]
                    .trace
                    .iter()
                    .any(|w| w.path == key && w.verb == crate::Verb::Delete)
            {
                continue;
            }
            result.keys.push(key.to_owned());
            let prior = &record.commit_log[..index];
            if prior.iter().any(|b| b.trace.iter().any(|w| w.path == key)) {
                continue;
            }
            let mut seen = std::collections::BTreeSet::new();
            let mut found = 0;
            'prior: for b in prior.iter().rev() {
                for row in &b.trace {
                    let Some((_, leaf)) = row.path.rsplit_once('\u{1f}') else {
                        continue;
                    };
                    if leaf != key
                        || !seen.insert(&row.path)
                        || row.verb == crate::Verb::Delete
                        || b.redacted_paths.contains(&row.path)
                    {
                        continue;
                    }
                    let mut parts = row.path.split('\u{1f}');
                    if before
                        .get(parts.next().unwrap())
                        .and_then(|root| crate::scope::descend(root, parts))
                        .is_none()
                    {
                        continue;
                    }
                    if found == 3 {
                        result.more_elsewhere.push(key.into());
                        break 'prior;
                    }
                    result.elsewhere.push(ReadLocation {
                        key: key.into(),
                        path: row.path.clone(),
                        writer: b.runtime_stage_id.clone(),
                    });
                    found += 1;
                }
            }
        }
        Ok((!result.keys.is_empty()).then_some(result))
    }
}
