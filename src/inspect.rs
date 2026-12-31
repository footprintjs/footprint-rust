use crate::{Error, Flow, Record, Result, Run, State, Verb};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Node {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub children: Vec<Node>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub tags: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub loop_target: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}
impl Node {
    pub(crate) fn new(id: &str, kind: &str) -> Self {
        Self {
            id: id.into(),
            kind: kind.into(),
            ..Self::default()
        }
    }
}
impl Flow {
    pub fn to_mermaid(&self) -> String {
        diagram(&self.nodes())
    }
}
pub(crate) fn diagram(nodes: &[Node]) -> String {
    fn diagram(nodes: &[Node], prefix: &str, out: &mut String) -> Vec<String> {
        let mut prev = Vec::new();
        for (i, node) in nodes.iter().enumerate() {
            let name = format!("{prefix}n{i}");
            out.push_str(&format!("  {name}[\"{} ({})\"]\n", node.id, node.kind));
            for tail in &prev {
                out.push_str(&format!("  {tail} --> {name}\n"))
            }
            prev.clear();
            if let Some(target) = &node.loop_target
                && let Some(j) = nodes.iter().position(|n| n.id == *target)
            {
                out.push_str(&format!("  {name} -->|repeat| {prefix}n{j}\n"))
            }
            if node.kind == "subflow" && !node.children.is_empty() {
                out.push_str(&format!("  {name} --> {name}_n0\n"));
                prev = diagram(&node.children, &format!("{name}_"), out);
            } else if node.children.is_empty() {
                prev.push(name)
            } else {
                for (j, b) in node.children.iter().enumerate() {
                    let branch = format!("{name}_b{j}");
                    out.push_str(&format!("  {name} --> {branch}[\"{}\"]\n", b.id));
                    if let Some(target) = b.details.as_ref().and_then(|d| d["convergeAt"].as_str())
                        && let Some(k) = nodes.iter().position(|n| n.id == target)
                    {
                        out.push_str(&format!("  {branch} --> {prefix}n{k}\n"))
                    } else if let Some(target) = &b.loop_target
                        && let Some(k) = nodes.iter().position(|n| n.id == *target)
                    {
                        out.push_str(&format!("  {branch} -->|repeat| {prefix}n{k}\n"))
                    } else {
                        prev.push(branch)
                    }
                }
            }
        }
        prev
    }
    let mut out = "flowchart TD\n".to_string();
    diagram(nodes, "", &mut out);
    out
}

/// Keys can be exact, dotted suffixes or '*' globs within a segment.
pub(crate) fn matches_key(pattern: &str, path: &str) -> bool {
    fn segment(p: &str, s: &str) -> bool {
        if !p.contains('*') {
            return p == s;
        }
        let mut parts = p.split('*');
        let prefix = parts.next().unwrap();
        let Some(mut rest) = s.strip_prefix(prefix) else {
            return false;
        };
        let suffix = parts.next_back().unwrap();
        let Some(mid) = rest.strip_suffix(suffix) else {
            return false;
        };
        rest = mid;
        for word in parts {
            let Some((_, next)) = rest.split_once(word) else {
                return false;
            };
            rest = next
        }
        true
    }
    let mut values = path.rsplit('.');
    pattern
        .rsplit('.')
        .all(|p| values.next().is_some_and(|s| segment(p, s)))
}
pub(crate) fn mask_field(path: &str, v: &mut Value, keys: &[String]) {
    if keys.is_empty() {
        return;
    }
    if !path.is_empty() && keys.iter().any(|k| matches_key(k, path)) {
        *v = json!("REDACTED");
        return;
    }
    let join = |field: &str| {
        if path.is_empty() {
            field.to_owned()
        } else {
            format!("{path}.{field}")
        }
    };
    match v {
        Value::Object(map) => {
            for (k, v) in map {
                mask_field(&join(k), v, keys)
            }
        }
        Value::Array(values) => {
            for (i, v) in values.iter_mut().enumerate() {
                mask_field(&join(&i.to_string()), v, keys)
            }
        }
        _ => {}
    }
}
pub(crate) fn mask(v: &mut Value, keys: &[String]) {
    mask_field("", v, keys)
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Snapshot {
    pub shared_state: State,
    #[serde(flatten)]
    pub record: Record,
    pub subflow_results: std::collections::BTreeMap<String, Snapshot>,
}
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Trace {
    pub runtime_stage_id: String,
    pub index: usize,
    pub writes: Vec<String>,
    pub reads: Vec<String>,
}

impl Run {
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            shared_state: self.state.clone(),
            record: self.record.clone(),
            subflow_results: self
                .children
                .iter()
                .map(|(k, r)| (k.clone(), r.snapshot()))
                .collect(),
        }
    }
    /// Reconstruct from the saved record, including its masked writes.
    pub fn recorded_snapshot(&self) -> Result<Snapshot> {
        Ok(Snapshot {
            shared_state: self.record.replay()?,
            record: self.record.clone(),
            subflow_results: self
                .children
                .iter()
                .map(|(k, r)| Ok((k.clone(), r.recorded_snapshot()?)))
                .collect::<Result<_>>()?,
        })
    }
    pub fn subflow(&self, path: &str) -> Option<&Run> {
        path.split('/').try_fold(self, |r, k| r.children.get(k))
    }
}

impl Record {
    pub fn trace(&self) -> Vec<Trace> {
        self.commit_log
            .iter()
            .enumerate()
            .map(|(index, b)| {
                let mut reads = vec![];
                for key in b.trace.iter().flat_map(|t| &t.read_keys) {
                    if !reads.contains(key) {
                        reads.push(key.clone())
                    }
                }
                Trace {
                    index,
                    runtime_stage_id: b.runtime_stage_id.clone(),
                    reads,
                    writes: b
                        .trace
                        .iter()
                        .map(|r| r.path.replace('\u{1f}', "."))
                        .collect(),
                }
            })
            .collect()
    }
    pub fn last_writer_segments(&self, path: &[&str]) -> Option<&str> {
        let name = path.join("\u{1f}");
        self.commit_log
            .iter()
            .rev()
            .find(|b| b.trace.iter().any(|t| t.path == name))
            .map(|b| b.runtime_stage_id.as_str())
    }
    pub fn last_writer(&self, path: &str) -> Option<&str> {
        let name = path.replace('.', "\u{1f}");
        self.commit_log
            .iter()
            .rev()
            .find(|b| b.trace.iter().any(|t| t.path == name))
            .map(|b| b.runtime_stage_id.as_str())
    }
    pub fn replay(&self) -> Result<State> {
        self.after(self.commit_log.len())
    }
    /// Validation needs no copy of the final state. For flat replacements
    /// and deletes the root is always an object and no verb depends on the
    /// previous value. Delegate complex paths and errors to ordinary replay.
    pub(crate) fn validate_replay(&self) -> Result<()> {
        for bundle in &self.commit_log {
            for row in &bundle.trace {
                let independent = match row.verb {
                    Verb::Delete => true,
                    Verb::Set => {
                        bundle.overwrite.contains_key(&row.path)
                            || bundle.redacted_paths.contains(&row.path)
                    }
                    Verb::Merge | Verb::Append => false,
                };
                if !independent || row.path.contains('\u{1f}') {
                    return self.replay().map(drop);
                }
            }
        }
        Ok(())
    }

    /// Number of commits to include. Zero returns the initial state.
    pub fn after(&self, count: usize) -> Result<State> {
        if count > self.commit_log.len() {
            return Err(Error("past end of record".into()));
        }
        let mut root = Value::Object(self.initial_state.clone());
        for bundle in &self.commit_log[..count] {
            bundle.replay_into(&mut root, |_, target, patch| {
                crate::scope::merge_fields(target, patch)
            })?;
        }
        root.as_object_mut()
            .map(std::mem::take)
            .ok_or_else(|| Error("invalid root".into()))
    }
}

impl crate::Bundle {
    // Checkpoint migration must replay paths, appends and masks exactly as
    // ordinary readers do. Only the historical merge rule differs.
    pub(crate) fn replay_into(
        &self,
        root: &mut Value,
        mut merge: impl FnMut(usize, &mut Value, &Value),
    ) -> Result<()> {
        for (index, row) in self.trace.iter().enumerate() {
            let mut parts = row.path.split('\u{1f}').peekable();
            let mut payload = if row.verb == Verb::Merge {
                &self.updates
            } else {
                &self.overwrite
            };
            let mut dest = &mut *root;
            let bad = || {
                Error(format!(
                    "invalid record path {} at {}",
                    row.path, self.runtime_stage_id
                ))
            };
            while let Some(part) = parts.next() {
                if parts.peek().is_some() {
                    if row.verb == Verb::Delete && dest.get(part).is_none() {
                        break;
                    }
                    if row.verb != Verb::Delete {
                        payload = payload
                            .get(part)
                            .and_then(Value::as_object)
                            .ok_or_else(bad)?
                    }
                    dest = dest
                        .as_object_mut()
                        .ok_or_else(bad)?
                        .entry(part)
                        .or_insert_with(|| json!({}));
                    continue;
                }
                let state = dest.as_object_mut().ok_or_else(bad)?;
                if row.verb == Verb::Delete {
                    state.remove(part);
                    break;
                }
                if self.redacted_paths.contains(&row.path) {
                    state.insert(part.into(), json!("REDACTED"));
                    break;
                }
                let value = payload.get(part).ok_or_else(bad)?;
                match row.verb {
                    Verb::Set => {
                        state.insert(part.into(), value.clone());
                    }
                    Verb::Merge => merge(index, state.entry(part).or_insert(Value::Null), value),
                    Verb::Append => state
                        .get_mut(part)
                        .and_then(Value::as_array_mut)
                        .ok_or_else(bad)?
                        .extend_from_slice(value.as_array().ok_or_else(bad)?),
                    Verb::Delete => unreachable!(),
                }
                break;
            }
        }
        Ok(())
    }
}

/// A borrowed link from an output back to a recorded write. The prefix read
/// set is conservative. It cannot establish causation or see closure captures.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Origin<'r> {
    pub index: usize,
    pub runtime_stage_id: &'r str,
    pub write: &'r crate::Write,
    pub external_inputs: &'r [String],
}

impl Record {
    /// Walk backwards through the read sets for the requested field, then
    /// return the matching writes in commit order. A replacement cuts off
    /// earlier values. Patches and appends retain their prior dependencies.
    pub fn explain(&self, path: &str) -> Vec<Origin<'_>> {
        let mut wanted = std::collections::BTreeSet::from([path.replace('.', "\u{1f}")]);
        let mut links = vec![];
        fn covers(outer: &str, inner: &str) -> bool {
            outer == inner
                || inner
                    .strip_prefix(outer)
                    .is_some_and(|rest| rest.starts_with('\u{1f}'))
        }
        for (index, bundle) in self.commit_log.iter().enumerate().rev() {
            if wanted.is_empty() {
                break;
            }
            for write in bundle.trace.iter().rev() {
                if !wanted
                    .iter()
                    .any(|p| covers(p, &write.path) || covers(&write.path, p))
                {
                    continue;
                }
                links.push(Origin {
                    index,
                    runtime_stage_id: &bundle.runtime_stage_id,
                    write,
                    external_inputs: &bundle.untracked_sources,
                });
                if matches!(write.verb, Verb::Delete | Verb::Set) {
                    wanted.retain(|p| !covers(&write.path, p))
                }
                wanted.extend(write.read_keys.iter().cloned());
            }
        }
        links.reverse();
        links
    }
}

impl crate::Journal {
    /// Return the decisions that skipped a declared candidate writer.
    /// Declarations are supplied by the author, never inferred from absence.
    pub fn skipped_writers(&self, path: &str) -> Vec<crate::Event> {
        self.of_kind(crate::EventKind::Skipped)
            .into_iter()
            .filter(|event| {
                event.data["paths"]
                    .as_array()
                    .is_some_and(|paths| paths.iter().any(|p| p == path))
            })
            .collect()
    }
}

#[cfg(test)]
mod checkpoint_replay_tests {
    use super::*;

    #[test]
    fn validation_matches_replay_for_valid_and_malformed_bundles() {
        for (path, verb, value) in [
            ("a", "set", json!(1)),
            ("missing", "set", json!(2)),
            ("a", "append", json!([2])),
            ("a", "merge", json!({"x":1})),
            ("a", "delete", Value::Null),
            ("a\u{1f}x", "set", json!({"x":1})),
            ("a\u{1f}x", "delete", Value::Null),
        ] {
            for base in [
                json!({}),
                json!({"a":2}),
                json!({"a":[1]}),
                json!({"a":{"x":0}}),
            ] {
                for masked in [true, false] {
                    let paths = if masked { vec![path] } else { vec![] };
                    let rec: Record = serde_json::from_value(json!({
                        "initialState":base,
                        "commitLog":[{"runtimeStageId":"step#0","trace":[{"path":path,"verb":verb}],
                            "overwrite":{"a":value},"updates":{"a":value},"redactedPaths":paths}]
                    }))
                    .unwrap();
                    let reference = rec.replay().map(drop).map_err(|e| e.to_string());
                    assert_eq!(rec.validate_replay().map_err(|e| e.to_string()), reference);
                }
            }
        }
    }
}
