//! Recover the record a released writer actually showed. The last value in
//! the frame is evidence about the writer, never the source of a public edit.
use super::Frame;
use crate::{
    Bundle, Error, Result, Run, State, Verb,
    scope::{Pending, merge_fields},
};
use serde_json::{Value, json};
use std::collections::{HashSet, VecDeque};

pub(super) fn restore(frames: &mut VecDeque<Frame>) -> Result<()> {
    let mut plan = Plan::default();
    plan.frames(frames)?;
    plan.apply()
}

impl Plan<'_> {
    fn apply(self) -> Result<()> {
        // The pre-release writer had no marker either. When a later overwrite
        // erased every distinguishing value, prefer the released 0.2.0 history.
        if self.writer != Some(Writer::Draft) {
            for (bundle, edits) in self.edits {
                for (index, value) in edits {
                    let row = &mut bundle.trace[index];
                    move_patch(&mut bundle.updates, &mut bundle.overwrite, &row.path, value)?;
                    row.verb = Verb::Set;
                }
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
        saved: Option<&Value>,
        old: Option<&Value>,
        new: Option<&Value>,
    ) -> Result<()> {
        if old == new {
            return Ok(());
        }
        match (saved, old, new) {
            (Some(Value::Object(live)), Some(Value::Object(a)), Some(Value::Object(b))) => {
                for key in a.keys().chain(b.keys().filter(|k| !a.contains_key(*k))) {
                    self.observe(live.get(key), a.get(key), b.get(key))?;
                }
                return Ok(());
            }
            (Some(Value::Array(live)), Some(Value::Array(a)), Some(Value::Array(b))) => {
                if live.len() != a.len() && live.len() != b.len() {
                    return Err(conflict());
                }
                for i in 0..a.len().max(b.len()) {
                    self.observe(live.get(i), a.get(i), b.get(i))?;
                }
                return Ok(());
            }
            _ => {}
        }
        let writer = if saved == old {
            Writer::Release
        } else if saved == new {
            Writer::Draft
        } else {
            return Err(conflict());
        };
        if self.writer.replace(writer).is_some_and(|w| w != writer) {
            return Err(conflict());
        }
        Ok(())
    }

    fn frames(&mut self, frames: &'a mut VecDeque<Frame>) -> Result<()> {
        for f in frames {
            if let Some(placement) = &mut f.placement {
                self.pending(&f.run.state, &mut placement.pending)?;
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
            self.observe(run.state.get(&key), old.get(&key), Some(&value))?;
        }
        Ok(())
    }

    fn pending(&mut self, base: &State, pending: &'a mut Pending) -> Result<()> {
        let mut edits = Vec::new();
        if let Some(bundle) = &pending.bundle {
            for (i, row) in bundle.trace.iter().enumerate() {
                if row.verb != Verb::Merge || bundle.redacted_paths.contains(&row.path) {
                    continue;
                }
                let patch = bundle.updates.get(&row.path).ok_or_else(conflict)?;
                let mut old = base.get(&row.path).cloned().unwrap_or_default();
                let mut new = old.clone();
                merge_fields(&mut new, patch);
                released_merge(&mut old, patch);
                let saved = pending.saved_edit(&row.path);
                if saved != Some(&old) && saved != Some(&new) {
                    return Err(conflict());
                }
                if old != new {
                    self.observe(saved, Some(&old), Some(&new))?;
                    edits.push((i, old));
                }
            }
        }
        if !edits.is_empty() {
            self.edits
                .push((pending.bundle.as_mut().ok_or_else(conflict)?, edits));
        }
        for (_, child) in &mut pending.children {
            self.run(child)?;
        }
        Ok(())
    }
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
        assert!(restore(&mut frames).is_err());
        saved.settings["mergeRules"] = json!(99);
        saved.integrity = saved.checksum()?.to_string();
        assert!(saved.verify().is_err());
        Ok(())
    }
}
