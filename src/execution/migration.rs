//! Recover the record a released writer actually showed. The last value in
//! the frame is evidence about the writer, never the source of a public edit.
use super::Frame;
mod masked;
mod origins;
use crate::{
    Bundle, Error, Result, Run, State, Verb,
    scope::{Pending, merge_fields},
};
use serde_json::{Value, json};
use std::collections::{HashSet, VecDeque};

// Older unrecorded frames have private state but no input positions.
// Preserve the masked field at any index instead of guessing a position.
pub(super) fn protect_unrecorded(ctx: &crate::Context, masks: &[String]) {
    for mask in masks {
        let widened = mask
            .split('.')
            .map(|part| {
                if !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit() || b == b'*') {
                    "*"
                } else {
                    part
                }
            })
            .collect::<Vec<_>>()
            .join(".");
        if widened != *mask {
            ctx.hide(&widened);
        }
    }
}

pub(super) fn restore(frames: &mut VecDeque<Frame>, masks: &[String]) -> Result<Vec<String>> {
    let mut plan = Plan {
        masks,
        ..Plan::default()
    };
    plan.frames(frames)?;
    let guards = if plan.writer == Some(Writer::Draft) {
        std::mem::take(&mut plan.draft_guards)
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
    draft_guards: Vec<String>,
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
        origins: Option<&origins::Origins<'_>>,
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
                        origins.and_then(|o| o.get(key)),
                    )?;
                }
                return Ok(());
            }
            (Some(Value::Array(live)), Some(Value::Array(a)), Some(Value::Array(b))) => {
                if let Some(series) = origins.and_then(|o| o.series()) {
                    let (release, draft) = series.candidates(path, self.masks, live);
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
                        None,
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
        if !record.commit_log.iter().any(|b| {
            !b.updates.is_empty()
                || (!self.masks.is_empty() && b.trace.iter().any(|row| row.verb == Verb::Append))
        }) {
            return Ok(());
        }
        let draft = record.replay()?;
        let origins = origins::Origins::read(record, self.masks);
        let mut replacements = Vec::new();
        let mut old = Value::Object(record.initial_state.clone());
        for (index, bundle) in record.commit_log.iter().enumerate() {
            let mut edits = Vec::new();
            bundle.replay_into(&mut old, |index, target, patch| {
                if let Some(value) = difference(target, patch) {
                    edits.push((index, value));
                }
            })?;
            if !edits.is_empty() {
                replacements.push((index, edits));
            }
        }
        // Check only keys whose visible replay changed. Hidden or unrecorded
        // state is never copied into a replacement payload.
        for (key, value) in draft {
            let source = origins.get(&key);
            if let Some(node) = source
                && let (Some(a), Some(t)) = (old.get(&key), run.state.get(&key))
            {
                masked::remember(&key, a, t, node, &mut self.guards);
                masked::remember(&key, &value, t, node, &mut self.draft_guards);
            }
            self.observe(
                &key,
                run.state.get(&key),
                old.get(&key),
                Some(&value),
                source,
            )?;
        }
        let mut replacements = replacements.into_iter().peekable();
        for (index, bundle) in record.commit_log.iter_mut().enumerate() {
            if replacements.peek().is_some_and(|(i, _)| index == *i) {
                self.edits.push((bundle, replacements.next().unwrap().1));
            }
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
    fn unmarked_draft_restores_its_own_moved_guard() -> Result<()> {
        // The unmarked draft kept a different number of primitive entries.
        // Exercise the private planner directly with that writer's live state.
        let cp = crate::Checkpoint::load(include_bytes!(
            "../../tests/checkpoint_fixtures/number.save"
        ))?;
        let mut frames = std::sync::Arc::unwrap_or_clone(cp.frames);
        frames[0]
            .run
            .state
            .insert("list".into(), json!([1, "private", "a"]));
        let guards = restore(&mut frames, &["list.2".into()])?;
        assert!(guards.contains(&"list.1".to_string()));
        assert_eq!(
            frames[0].run.record.replay()?["list"],
            json!([1, "REDACTED", "a"])
        );
        Ok(())
    }

    #[test]
    fn a_visible_contradiction_remains_an_error_for_both_writers() -> Result<()> {
        let cp = crate::Checkpoint::load(include_bytes!(
            "../../tests/checkpoint_fixtures/number.save"
        ))?;
        let mut frames = std::sync::Arc::unwrap_or_clone(cp.frames);
        frames[0]
            .run
            .state
            .insert("list".into(), json!([1, 1.0, "private", "changed"]));
        assert!(restore(&mut frames, &["list.2".into()]).is_err());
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
