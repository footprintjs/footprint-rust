use crate::{Bundle, Error, Result, State, Verb, Write, check_name};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// A stage reads its pending writes before the committed state.
pub struct Scope<'a> {
    base: &'a State,
    parent: Option<&'a State>,
    reads: Vec<String>,
    pub(crate) pending: Pending,
}

#[derive(Default)]
pub(crate) struct Pending {
    // None is a deletion. Some(Value::Null) is a present JSON null.
    changes: BTreeMap<String, Option<Value>>,
    pub bundle: Option<Bundle>,
}

impl<'a> Scope<'a> {
    pub(crate) fn new(base: &'a State, parent: Option<&'a State>, id: Option<String>) -> Self {
        let bundle = id.map(|runtime_stage_id| Bundle {
            runtime_stage_id,
            ..Bundle::default()
        });
        Self {
            base,
            parent,
            reads: vec![],
            pending: Pending {
                bundle,
                ..Pending::default()
            },
        }
    }

    fn lookup(&self, key: &str) -> Option<&Value> {
        match self.pending.changes.get(key) {
            Some(change) => change.as_ref(),
            None => self.base.get(key).or_else(|| self.parent?.get(key)),
        }
    }

    /// A dotted read contributes its root key once to subsequent writes in this stage.
    pub fn read(&mut self, path: &str) -> Result<&Value> {
        let mut parts = path.split('.');
        let key = parts.next().unwrap_or_default();
        if self.pending.bundle.is_some() && !self.reads.iter().any(|r| r == key) {
            self.reads.push(key.into());
        }
        let missing = || Error(format!("missing state path {path}"));
        let mut value = self.lookup(key).ok_or_else(missing)?;
        for part in parts {
            value = value.get(part).ok_or_else(missing)?;
        }
        Ok(value)
    }

    pub fn integer(&mut self, path: &str) -> Result<i64> {
        self.read(path)?
            .as_i64()
            .ok_or_else(|| Error(format!("{path} is not an integer")))
    }

    pub fn set(&mut self, key: &str, value: impl Into<Value>) -> Result<()> {
        self.write(key, Verb::Set, Some(value.into()), None)
    }

    pub fn delete(&mut self, key: &str) -> Result<()> {
        self.write(key, Verb::Delete, None, None)
    }

    /// Recursively merge object fields. Array-valued fields are outside this trial.
    pub fn merge(&mut self, key: &str, patch: Value) -> Result<()> {
        if !patch.is_object() {
            return Err(Error("merge requires an object patch".into()));
        }
        let mut value = self.lookup(key).cloned().unwrap_or_else(|| json!({}));
        if !value.is_object() {
            return Err(Error(format!("{key} is not an object")));
        }
        merge_fields(&mut value, &patch)?;
        self.write(key, Verb::Merge, Some(value), Some(patch))
    }

    pub fn append(&mut self, key: &str, tail: Vec<Value>) -> Result<()> {
        let mut values = self
            .read(key)?
            .as_array()
            .ok_or_else(|| Error(format!("{key} is not an array")))?
            .clone();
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
        check_name(key)?;
        if let Some(b) = &mut self.pending.bundle {
            // A second change to one path or a copy from the parent needs the full
            // new value. A tail or patch alone would be relative to the wrong base.
            let repeated = self.pending.changes.contains_key(key);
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
                    b.overwrite
                        .insert(key.into(), value.clone().expect("set value"));
                }
                Verb::Merge => {
                    b.updates.insert(key.into(), delta.expect("merge patch"));
                }
                Verb::Append => {
                    b.overwrite.insert(key.into(), delta.expect("append tail"));
                }
                Verb::Delete => {}
            }
            b.trace.push(Write {
                path: key.into(),
                verb,
                read_keys: self.reads.clone(),
            });
        }
        self.pending.changes.insert(key.into(), value);
        Ok(())
    }
}

fn merge_fields(target: &mut Value, patch: &Value) -> Result<()> {
    match patch {
        Value::Object(fields) => {
            if !target.is_object() {
                *target = json!({});
            }
            for (key, field) in fields {
                merge_fields(&mut target[key], field)?;
            }
        }
        Value::Array(_) => {
            return Err(Error(
                "array merge is unsupported; use append or set".into(),
            ));
        }
        _ => *target = patch.clone(),
    }
    Ok(())
}

impl Pending {
    pub fn apply(self, state: &mut State) -> Option<Bundle> {
        for (key, change) in self.changes {
            if let Some(value) = change {
                state.insert(key, value);
            } else {
                state.remove(&key);
            }
        }
        self.bundle
    }

    pub fn apply_branch(mut self, parent: &mut State, branch: &str) -> Result<Option<Bundle>> {
        self.namespace(branch);
        // A read-only branch still has a commit and a repeat phase. Creating
        // empty containers would change live state without a replayable write.
        if self.changes.is_empty()
            || (self.changes.values().all(Option::is_none)
                && parent.get("runs").and_then(|r| r.get(branch)).is_none())
        {
            return Ok(self.bundle);
        }
        let runs = parent.entry("runs").or_insert_with(|| json!({}));
        if runs.get(branch).is_none() {
            runs[branch] = json!({});
        }
        let local = runs[branch]
            .as_object_mut()
            .ok_or_else(|| Error(format!("invalid branch state {branch}")))?;
        Ok(self.apply(local))
    }

    fn namespace(&mut self, branch: &str) {
        if let Some(b) = &mut self.bundle {
            for row in &mut b.trace {
                row.path = format!("runs\u{1f}{branch}\u{1f}{}", row.path);
            }
            for payload in [&mut b.overwrite, &mut b.updates] {
                if !payload.is_empty() {
                    let value = std::mem::take(payload);
                    payload.insert("runs".into(), json!({ (branch): value }));
                }
            }
        }
    }
}
