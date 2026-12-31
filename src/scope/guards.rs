//! Preserve positional redaction across a merge. The public patch and the
//! live list use different coordinates. Only path names enter the context.
use super::{Scope, merge::primitive};
use crate::inspect::matches_key;
use serde_json::Value;
use std::collections::HashMap;

impl Scope<'_> {
    pub(crate) fn guard_pending_merges(&self, keys: &[String]) {
        if self.hidden.is_empty() {
            return;
        }
        if let Some(bundle) = &self.pending.bundle {
            for row in &bundle.trace {
                if row.verb == crate::Verb::Append
                    && let Some(Value::Array(tail)) = bundle.overwrite.get(&row.path)
                    && let Some(Value::Array(list)) = self.pending.saved_edit(&row.path)
                {
                    self.guard_append(&row.path, list.len().saturating_sub(tail.len()), tail);
                }
            }
            for (k, patch) in &bundle.updates {
                if let Some(result) = self.pending.saved_edit(k) {
                    self.guard_merge(k, self.base.get(k), patch, result, keys.contains(k));
                }
            }
        }
    }

    pub(super) fn guard_append(&self, key: &str, start: usize, tail: &[Value]) {
        if start == 0 || self.hidden.is_empty() {
            return;
        }
        let masks = self.ctx.hidden();
        for (i, item) in tail.iter().enumerate() {
            self.guard_move(
                &format!("{key}.{i}"),
                &format!("{key}.{}", start + i),
                item,
                &masks,
            );
        }
    }

    pub(super) fn guard_merge(
        &self,
        path: &str,
        base: Option<&Value>,
        patch: &Value,
        result: &Value,
        legacy: bool,
    ) {
        if self.hidden.is_empty() {
            return;
        }
        match (patch, result) {
            (Value::Object(fields), Value::Object(out)) => {
                for (k, v) in fields {
                    if let Some(after) = out.get(k) {
                        let before = base.and_then(|b| {
                            b.get(k)
                                .or_else(|| b.as_array()?.get(k.parse::<usize>().ok()?))
                        });
                        self.guard_merge(&format!("{path}.{k}"), before, v, after, legacy);
                    }
                }
            }
            (Value::Array(incoming), Value::Array(out)) if !out.is_empty() => {
                let original = base.and_then(Value::as_array);
                if !legacy && original.is_none() {
                    return;
                }
                let masks = self.ctx.hidden();
                let mut exact = HashMap::new();
                let mut numeric = HashMap::new();
                let mut composite = out
                    .iter()
                    .enumerate()
                    .filter(|(_, v)| v.is_array() || v.is_object());
                for (i, v) in out.iter().enumerate() {
                    if let Some(key) = primitive(v) {
                        if legacy {
                            exact.insert(v, i);
                        } else {
                            numeric.insert(key, i);
                        }
                    }
                }
                for (i, v) in original
                    .into_iter()
                    .flatten()
                    .enumerate()
                    .chain(incoming.iter().enumerate())
                {
                    let dest = match primitive(v) {
                        None => composite.next().map(|(j, _)| j),
                        Some(_) if legacy => exact.get(v).copied(),
                        Some(key) => numeric.get(&key).copied(),
                    };
                    if let Some(j) = dest
                        && i != j
                    {
                        self.guard_move(&format!("{path}.{i}"), &format!("{path}.{j}"), v, &masks);
                    }
                }
            }
            _ => {}
        }
    }

    // An alias is a guard for full reads, observations and overwrites.
    // Do not apply a destination coordinate to the original merge patch.
    fn guard_move(&self, from: &str, to: &str, v: &Value, masks: &[String]) {
        if masks.iter().any(|m| matches_key(m, from)) {
            self.ctx.hide(to);
            return;
        }
        match v {
            Value::Object(o) => {
                for (k, t) in o {
                    self.guard_move(&format!("{from}.{k}"), &format!("{to}.{k}"), t, masks)
                }
            }
            Value::Array(a) => {
                for (i, t) in a.iter().enumerate() {
                    self.guard_move(&format!("{from}.{i}"), &format!("{to}.{i}"), t, masks)
                }
            }
            _ => {}
        }
    }
}
