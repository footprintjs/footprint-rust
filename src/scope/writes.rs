//! Stage write operations and the single pending delta for each key.
use super::{Scope, merge_fields};
use crate::{Error, Result, Verb, Write};
use serde_json::{Value, json};

impl Scope<'_> {
    pub fn set(&mut self, key: &str, value: impl Into<Value>) -> Result<()> {
        let mut v = value.into();
        normalize_zero(&mut v);
        self.write(key, Verb::Set, Some(v), None)
    }

    pub fn delete(&mut self, key: &str) -> Result<()> {
        self.write(key, Verb::Delete, None, None)
    }

    /// Merge fields recursively. A new list keeps its duplicates. An empty list
    /// clears the destination. Two lists with a nonempty patch use ordered
    /// union for primitives and preserve every object and array occurrence.
    pub fn merge(&mut self, key: &str, patch: Value) -> Result<()> {
        let mut value = self.lookup(key).cloned().unwrap_or(Value::Null);
        merge_fields(&mut value, &patch);
        self.guard_merge(key, self.lookup(key), &patch, &value, false);
        self.write(key, Verb::Merge, Some(value), Some(patch))
    }

    pub fn append(&mut self, key: &str, tail: Vec<Value>) -> Result<()> {
        let old = self
            .read(key)?
            .as_array()
            .ok_or_else(|| Error(format!("{key} is not an array")))?;
        let mut values = Vec::with_capacity(old.len() + tail.len());
        values.extend_from_slice(old);
        self.guard_append(key, values.len(), &tail);
        values.extend_from_slice(&tail);
        self.write(
            key,
            Verb::Append,
            Some(Value::Array(values)),
            Some(Value::Array(tail)),
        )
    }

    fn write(
        &mut self,
        key: &str,
        mut verb: Verb,
        value: Option<Value>,
        delta: Option<Value>,
    ) -> Result<()> {
        self.ctx.check()?;
        if key.is_empty() || key.contains('\u{1f}') {
            return Err(Error::new(
                crate::FailureKind::Invalid,
                "empty key or reserved path separator",
            ));
        }
        if (self.ctx.input().get(key).is_some() || self.ctx.options.read_only.contains_key(key))
            && self.parent.is_none()
        {
            match self.ctx.options.protection {
                crate::Protection::Error => {
                    return Err(Error::new(
                        crate::FailureKind::Policy,
                        format!("cannot write to readonly input key {key}"),
                    ));
                }
                crate::Protection::Warn => self
                    .ctx
                    .emit(crate::EventKind::Warning, json!({"readonly":key})),
                crate::Protection::Off => {}
            }
        }
        let mode = self.ctx.options.capture.writes;
        if mode != crate::Retention::Off && !self.ctx.options.observers.is_empty() {
            self.ctx.emit(
                crate::EventKind::Write,
                json!({"key":key,"verb":verb,"observation":self.observed(key,value.as_ref(),mode)}),
            )
        }
        if self.ctx.options.encoding == crate::Encoding::Full && verb == Verb::Append {
            verb = Verb::Set
        }
        if let Some(b) = &mut self.pending.bundle {
            // A second change to one path or a copy from the parent needs the full
            // new value. A tail or patch alone would be relative to the wrong base.
            let repeated = self.pending.changes.get(key).is_some();
            if repeated {
                b.trace.retain(|row| row.path != key);
                b.overwrite.remove(key);
                b.updates.remove(key);
            }
            if value.is_some()
                && (repeated || (self.parent.is_some() && !self.base.contains_key(key)))
            {
                verb = Verb::Set;
            }
            match verb {
                Verb::Set => {
                    // Keep the full new array for live reads, but clone only
                    // its tail into a delta. An unfinished input mapper can
                    // be saved before finalize, so preserve its original set.
                    let next = value.as_ref().expect("set value");
                    let payload = if !self.in_mapper
                        && self.ctx.options.encoding == crate::Encoding::Delta
                        && let Value::Array(current) = next
                        && let Some(old) = self.base.get(key).and_then(Value::as_array)
                        && current.len() > old.len()
                        && current.starts_with(old)
                    {
                        verb = Verb::Append;
                        Value::Array(current[old.len()..].to_vec())
                    } else {
                        next.clone()
                    };
                    b.overwrite.insert(key.into(), payload);
                }
                Verb::Merge => {
                    b.updates.insert(key.into(), delta.expect("merge patch"));
                }
                Verb::Append => {
                    b.overwrite.insert(key.into(), delta.expect("append tail"));
                }
                Verb::Delete => {}
            }
            if b.trace.is_empty() {
                b.trace.reserve_exact(1);
            }
            b.trace.push(Write {
                path: key.into(),
                verb,
                read_keys: self.reads.clone(),
                provenance: self.ctx.options.track_reads,
                read_attempts: self.read_attempts.clone(),
                derivation: None,
            });
        }
        self.pending.changes.insert(key, value);
        self.checkpoint()
    }
}

fn normalize_zero(v: &mut Value) {
    match v {
        Value::Number(n) if n.is_f64() && n.as_f64() == Some(0.) => *v = json!(0),
        Value::Array(a) => a.iter_mut().for_each(normalize_zero),
        Value::Object(a) => a.values_mut().for_each(normalize_zero),
        _ => {}
    }
}
