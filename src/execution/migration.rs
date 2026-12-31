//! Recover the record a released writer actually showed. The last value in
//! the frame is evidence about the writer, never the source of a public edit.
use super::Frame;
mod masked;
use crate::{
    Bundle, Error, Result, Run, State, Verb,
    scope::{Pending, merge_fields},
};
use serde_json::{Value, json};
use std::collections::{HashSet, VecDeque};

pub(super) fn restore(frames: &mut VecDeque<Frame>, masks: &[String]) -> Result<Vec<String>> {
    let mut plan = Plan {
        masks,
        ..Plan::default()
    };
    plan.frames(frames)?;
    let guards = if plan.writer == Some(Writer::Draft) {
        Vec::new()
    } else {
        std::mem::take(&mut plan.guards)
    };
    plan.apply()?;
    Ok(guards)
}

impl Plan<'_> {
    fn apply(self) -> Result<()> {
        // The pre-release writer had no marker either. When a later overwrite
        // erased every distinguishing value, prefer the released 0.2.0 history.
        if self.writer != Some(Writer::Draft) {
            for (bundle, edits) in self.edits {
                replace(bundle, edits)?;
            }
            for (keys, original) in self.deferred {
                *keys = original;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Writer {
    Release,
    Draft,
}

type Edits = Vec<(usize, Value)>;
#[derive(Default)]
struct Plan<'a> {
    writer: Option<Writer>,
    masks: &'a [String],
    guards: Vec<String>,
    deferred: Vec<(&'a mut Vec<String>, Vec<String>)>,
    edits: Vec<(&'a mut Bundle, Edits)>,
}

fn conflict() -> Error {
    Error("inconsistent checkpoint merge history; finish the run on its original engine".into())
}

impl<'a> Plan<'a> {
    // An unrelated sibling may be masked in the record and present in the
    // private frame. Compare only fields and positions where replay differs.
    fn observe(
        &mut self,
        path: &str,
        saved: Option<&Value>,
        old: Option<&Value>,
        new: Option<&Value>,
        tails: &std::collections::HashMap<String, usize>,
    ) -> Result<()> {
        if old == new {
            return Ok(());
        }
        match (saved, old, new) {
            (Some(Value::Object(live)), Some(Value::Object(a)), Some(Value::Object(b))) => {
                for key in a.keys().chain(b.keys().filter(|k| !a.contains_key(*k))) {
                    self.observe(
                        &format!("{path}.{key}"),
                        live.get(key),
                        a.get(key),
                        b.get(key),
                        tails,
                    )?;
                }
                return Ok(());
            }
            (Some(Value::Array(live)), Some(Value::Array(a)), Some(Value::Array(b))) => {
                let n = tails.get(path).copied().unwrap_or(0);
                if let (Some(x), Some(y), Some(z)) = (
                    live.len().checked_sub(n),
                    a.len().checked_sub(n),
                    b.len().checked_sub(n),
                ) && a[y..] == b[z..]
                    && let Some((release, draft)) =
                        masked::candidates(path, self.masks, &live[..x], &a[..y], &b[..z])
                {
                    return self.select(release, draft);
                }
                if live.len() != a.len() && live.len() != b.len() {
                    return Err(conflict());
                }
                for i in 0..a.len().max(b.len()) {
                    self.observe(
                        &format!("{path}.{i}"),
                        live.get(i),
                        a.get(i),
                        b.get(i),
                        tails,
                    )?;
                }
                return Ok(());
            }
            _ => {}
        }
        self.select(saved == old, saved == new)
    }

    fn select(&mut self, release: bool, draft: bool) -> Result<()> {
        let writer = match (release, draft) {
            (true, true) => return Ok(()),
            (true, false) => Writer::Release,
            (false, true) => Writer::Draft,
            (false, false) => return Err(conflict()),
        };
        if self.writer.replace(writer).is_some_and(|w| w != writer) {
            return Err(conflict());
        }
        Ok(())
    }

    fn frames(&mut self, frames: &'a mut VecDeque<Frame>) -> Result<()> {
        for f in frames {
            if let Some(placement) = &mut f.placement {
                self.pending(
                    &f.run.state,
                    &mut placement.pending,
                    &mut placement.legacy_merges,
                )?;
            }
            self.run(&mut f.run)?;
            if let Some(batch) = &mut f.items {
                for wait in batch.waiting.values_mut() {
                    self.frames(&mut wait.frames)?;
                }
            }
        }
        Ok(())
    }

    fn run(&mut self, run: &'a mut Run) -> Result<()> {
        for child in run.children.values_mut() {
            self.run(child)?;
        }
        let record = &mut run.record;
        if !record.commit_log.iter().any(|b| !b.updates.is_empty()) {
            return Ok(());
        }
        let draft = record.replay()?;
        let tails = if self.masks.is_empty() {
            Default::default()
        } else {
            masked::trailing(record)
        };
        let mut old = Value::Object(record.initial_state.clone());
        for bundle in &mut record.commit_log {
            let mut edits = Vec::new();
            bundle.replay_into(&mut old, |index, target, patch| {
                if let Some(value) = difference(target, patch) {
                    edits.push((index, value));
                }
            })?;
            if !edits.is_empty() {
                self.edits.push((bundle, edits));
            }
        }
        // Check only keys whose visible replay changed. Hidden or unrecorded
        // state is never copied into a replacement payload.
        for (key, value) in draft {
            if !self.masks.is_empty()
                && let (Some(a), Some(t)) = (old.get(&key), run.state.get(&key))
            {
                masked::remember(&key, a, t, &mut self.guards);
            }
            self.observe(
                &key,
                run.state.get(&key),
                old.get(&key),
                Some(&value),
                &tails,
            )?;
        }
        Ok(())
    }

    fn pending(
        &mut self,
        base: &State,
        pending: &'a mut Pending,
        keys: &'a mut Vec<String>,
    ) -> Result<()> {
        // A mapper's private edits have not gone through recording or masking.
        // They can identify the writer but must never become a public payload.
        let mut original = Vec::new();
        if let Some(bundle) = &pending.bundle {
            for row in &bundle.trace {
                if row.verb != Verb::Merge || bundle.redacted_paths.contains(&row.path) {
                    continue;
                }
                let patch = bundle.updates.get(&row.path).ok_or_else(conflict)?;
                let mut old = base.get(&row.path).cloned().unwrap_or_default();
                let mut new = old.clone();
                merge_fields(&mut new, patch);
                released_merge(&mut old, patch);
                let saved = pending.saved_edit(&row.path);
                self.select(saved == Some(&old), saved == Some(&new))?;
                original.push(row.path.clone());
            }
        }
        if !original.is_empty() {
            self.deferred.push((keys, original));
        }
        for (_, child) in &mut pending.children {
            self.run(child)?;
        }
        Ok(())
    }
}

// Only now has Scope::finish masked the original patch, before duplicate
// removal. Start from the recorded base, never from the private live state.
pub(crate) fn finish_legacy_merges(
    record: &crate::Record,
    pending: &mut Pending,
    keys: &[String],
) -> Result<()> {
    let Some(bundle) = pending.bundle.as_mut() else {
        return Ok(());
    };
    let mut edits = Vec::new();
    let mut root = Value::Object(record.replay()?);
    bundle.replay_into(&mut root, |index, target, patch| {
        if keys.contains(&bundle.trace[index].path) {
            if let Some(value) = difference(target, patch) {
                edits.push((index, value));
            }
        } else {
            merge_fields(target, patch);
        }
    })?;
    replace(bundle, edits)
}

fn replace(bundle: &mut Bundle, edits: Edits) -> Result<()> {
    for (index, value) in edits {
        let row = &mut bundle.trace[index];
        move_patch(&mut bundle.updates, &mut bundle.overwrite, &row.path, value)?;
        row.verb = Verb::Set;
    }
    Ok(())
}

// Compare both rules at this exact position, even if a later write
// overwrites the result. Continue replay with the original value.
fn difference(target: &mut Value, patch: &Value) -> Option<Value> {
    let mut current = target.clone();
    merge_fields(&mut current, patch);
    released_merge(target, patch);
    (current != *target).then(|| target.clone())
}

fn released_merge(target: &mut Value, patch: &Value) {
    match patch {
        Value::Object(fields) => {
            if !target.is_object() {
                *target = json!({});
            }
            for (key, value) in fields {
                released_merge(&mut target[key], value);
            }
        }
        Value::Array(incoming) => {
            // 0.2.0 used serde_json equality, including its distinction
            // between integral and floating-point representations.
            let mut seen = HashSet::new();
            let values = target
                .as_array()
                .into_iter()
                .flatten()
                .chain(incoming)
                .filter(|v| v.is_array() || v.is_object() || seen.insert(*v))
                .cloned()
                .collect();
            *target = Value::Array(values);
        }
        _ => *target = patch.clone(),
    }
}

// Fork bundles may contain several siblings under the same path prefix.
fn move_patch(from: &mut State, to: &mut State, path: &str, value: Value) -> Result<()> {
    if let Some((key, rest)) = path.split_once('\u{1f}') {
        let src = from
            .get_mut(key)
            .and_then(Value::as_object_mut)
            .ok_or_else(conflict)?;
        let dest = to
            .entry(key)
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .ok_or_else(conflict)?;
        move_patch(src, dest, rest, value)?;
        if src.is_empty() {
            from.remove(key);
        }
    } else if from.remove(path).is_none() || to.insert(path.into(), value).is_some() {
        return Err(conflict());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hidden_sibling_is_never_a_source_of_visible_data() -> Result<()> {
        let mut run:Run=serde_json::from_value(json!({
            "children":{},
            "state":{"box":{"hidden":"not-in-the-log","items":[1]}},
            "record":{
                "initialState":{"box":{"hidden":"REDACTED"}},
                "commitLog":[{"runtimeStageId":"edit#0","trace":[{"path":"box","readKeys":[],"verb":"merge"}],
                    "updates":{"box":{"items":[1,1]}}}]
            }
        })).unwrap();
        let mut plan = Plan::default();
        plan.run(&mut run)?;
        plan.apply()?;
        assert_eq!(
            run.record.replay()?["box"],
            json!({"hidden":"REDACTED","items":[1]})
        );
        assert!(
            !serde_json::to_string(&run.record)
                .unwrap()
                .contains("not-in-the-log")
        );
        Ok(())
    }

    #[test]
    fn conflicting_writers_and_unknown_rules_are_rejected() -> Result<()> {
        use crate::Checkpoint;
        let mut saved =
            Checkpoint::load(include_bytes!("../../tests/checkpoint_fixtures/child.json"))?;
        let mut frames = std::sync::Arc::unwrap_or_clone(saved.frames.clone());
        frames[0]
            .run
            .children
            .get_mut("sub")
            .unwrap()
            .state
            .insert("list".into(), json!({"0":0,"1":1,"key":4}));
        assert!(restore(&mut frames, &[]).is_err());
        saved.settings["mergeRules"] = json!(99);
        saved.integrity = saved.checksum()?.to_string();
        assert!(saved.verify().is_err());
        Ok(())
    }
}
