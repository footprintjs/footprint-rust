use crate::{
    Attempt, Bundle, Context, Error, Result, Retry, State, Stream, Verb, Write, check_name,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// A stage reads its pending writes before the committed state.
pub struct Scope<'a> {
    base: &'a State,
    parent: Option<&'a State>,
    pub(crate) ctx: Context,
    reads: Vec<String>,
    pub(crate) answers: std::collections::VecDeque<Value>,
    calls: usize,
    read_attempts: Vec<String>,
    hidden: Vec<String>,
    pub(crate) stop: bool,
    pub(crate) pending: Pending,
}

#[derive(Default)]
pub(crate) struct Pending {
    // None is a deletion. Some(Value::Null) is a present JSON null.
    changes: BTreeMap<String, Option<Value>>,
    pub bundle: Option<Bundle>,
    pub stop: bool,
    pub question: Option<Value>,
}

impl<'a> Scope<'a> {
    pub(crate) fn new(base: &'a State, parent: Option<&'a State>, ctx: Context) -> Self {
        let bundle = ctx.options.recording.then(|| Bundle {
            runtime_stage_id: ctx.id.clone(),
            ..Bundle::default()
        });
        Self {
            base,
            parent,
            hidden: ctx.hidden(),
            ctx,
            stop: false,
            reads: vec![],
            answers: Default::default(),
            calls: 0,
            read_attempts: vec![],
            pending: Pending {
                bundle,
                ..Pending::default()
            },
        }
    }

    pub(crate) fn finish(mut self) -> Pending {
        self.pending.stop = self.stop;
        if let Some(b) = &mut self.pending.bundle {
            // A resumed stage can reissue an earlier write. Retain only net
            // changes relative to this placement's own committed state.
            b.trace.retain(|row| {
                let k = &row.path;
                let new = self.pending.changes.get(k).and_then(Option::as_ref);
                if new == self.base.get(k) {
                    b.overwrite.remove(k);
                    b.updates.remove(k);
                    false
                } else {
                    true
                }
            });
            for row in &mut b.trace {
                if self
                    .hidden
                    .iter()
                    .chain(&self.ctx.options.redacted_keys)
                    .any(|s| s == &row.path)
                    && row.verb != Verb::Delete
                {
                    row.derivation = None;
                    b.redacted_paths.push(row.path.clone());
                    if let Some(v) = b.overwrite.get_mut(&row.path) {
                        *v = json!("REDACTED")
                    }
                    if let Some(v) = b.updates.get_mut(&row.path) {
                        *v = json!("REDACTED")
                    }
                }
            }
            for fields in [&mut b.overwrite, &mut b.updates] {
                for v in fields.values_mut() {
                    crate::inspect::mask(v, &self.hidden);
                }
            }
        }
        self.pending
    }
    pub(crate) fn masked(&self, key: &str) -> bool {
        self.hidden
            .iter()
            .chain(self.ctx.options.redacted_keys.iter())
            .any(|s| s == key)
    }
    pub fn set_redacted(&mut self, key: &str, value: impl Into<Value>) -> Result<()> {
        self.ctx.hide(key);
        self.hidden.push(key.to_owned());
        self.set(key, value)
    }
    pub(crate) fn mark(&mut self, src: &str) {
        if let Some(b) = &mut self.pending.bundle
            && !b.untracked_sources.iter().any(|s| s == src)
        {
            b.untracked_sources.push(src.into())
        }
    }
    pub fn args(&mut self) -> &Value {
        self.mark("args");
        self.ctx.input()
    }
    pub fn env(&mut self) -> &State {
        self.mark("env");
        &self.ctx.options.env
    }
    pub fn context(&self) -> &Context {
        &self.ctx
    }
    pub fn attempt(&self) -> &Attempt {
        self.ctx.attempt()
    }
    pub fn call<T>(
        &mut self,
        target: &str,
        retry: &Retry,
        mut f: impl FnMut(&Context) -> Result<T>,
    ) -> Result<T> {
        if target.trim().is_empty() {
            return Err(Error("empty call target".into()));
        }
        self.calls += 1;
        let mut last = 0;
        let result = self.ctx.attempts("call", target, retry, |call| {
            last = call.attempt().number;
            f(call)
        });
        if let Some(b) = &mut self.pending.bundle {
            let inputs = b
                .outside_inputs
                .get_or_insert_with(|| json!({"call":{"targets":[]}}));
            if let Some(targets) = inputs["call"]["targets"].as_array_mut()
                && !targets.iter().any(|t| t == target)
            {
                targets.push(json!(target))
            }
            if result.is_ok() {
                self.read_attempts.push(format!(
                    "{}@{}.{}@{}",
                    self.ctx.id,
                    self.ctx.attempt().number,
                    self.calls,
                    last
                ))
            }
        }
        result
    }
    /// Use with `?` inside a sequential stage. On resume the body re-enters
    /// from the beginning, so code preceding the question must be idempotent.
    pub fn interrupt(&mut self, question: impl Into<Value>) -> Result<Value> {
        if let Some(answer) = self.answers.pop_front() {
            return Ok(answer);
        }
        self.pending.question.get_or_insert_with(|| question.into());
        Err(Error("interrupted stage".into()))
    }
    pub fn break_flow(&mut self, reason: &str) {
        self.stop = true;
        self.ctx.emit(crate::EventKind::Break, json!(reason))
    }
    pub fn emit(&self, name: &str, data: Value) {
        self.ctx
            .emit(crate::EventKind::Emit, json!({"name":name,"payload":data}))
    }
    pub fn debug(&self, key: &str, value: Value) {
        self.ctx.emit(crate::EventKind::Debug, json!({(key):value}))
    }
    pub fn log(&self, message: Value) {
        self.ctx.emit(crate::EventKind::Log, message)
    }
    pub fn metric(&self, key: &str, value: Value) {
        self.ctx
            .emit(crate::EventKind::Metric, json!({(key):value}))
    }
    pub fn eval(&self, key: &str, value: Value) {
        self.ctx.emit(crate::EventKind::Eval, json!({(key):value}))
    }
    pub fn error(&self, key: &str, value: Value) {
        self.ctx.emit(crate::EventKind::Error, json!({(key):value}))
    }
    pub fn token(&self, token: impl Into<Value>) -> Result<()> {
        self.ctx.check()?;
        self.ctx.stream(Stream::Token(token.into()));
        Ok(())
    }
    pub fn batch_array(&mut self, key: &str, update: impl FnOnce(&mut Vec<Value>)) -> Result<()> {
        let mut arr = self
            .read(key)?
            .as_array()
            .ok_or_else(|| Error(format!("expected array {key}")))?
            .clone();
        update(&mut arr);
        self.set(key, arr)
    }
    pub fn set_path(&mut self, path: &str, mut value: Value) -> Result<()> {
        let mut parts = path.split('.');
        let key = parts.next().unwrap_or_default();
        if !path.contains('.') {
            return self.set(key, value);
        }
        for segment in parts.rev() {
            check_name(segment)?;
            value = json!({(segment):value})
        }
        self.merge(key, value)
    }
    pub fn get(&mut self, key: &str) -> Option<&Value> {
        self.track(key);
        self.lookup(key)
    }
    fn track(&mut self, key: &str) {
        if self.ctx.options.track_reads
            && self.pending.bundle.is_some()
            && !self.reads.iter().any(|r| r == key)
        {
            self.reads.push(key.into());
        }
        if !self.ctx.options.observers.is_empty() {
            self.ctx.emit(
                crate::EventKind::Read,
                json!({"key":key,"present":self.lookup(key).is_some()}),
            )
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
        self.lookup_path(path)
            .ok_or_else(|| Error(format!("missing state path {path}")))
    }

    pub(crate) fn lookup_path(&mut self, path: &str) -> Option<&Value> {
        let mut parts = path.split('.');
        let key = parts.next()?;
        self.track(key);
        descend(self.lookup(key)?, parts)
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

    /// Merge object fields and use ordered union for array patches.
    pub fn merge(&mut self, key: &str, patch: Value) -> Result<()> {
        let mut value = self.lookup(key).cloned().unwrap_or(Value::Null);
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
        if self.ctx.input().get(key).is_some() && self.parent.is_none() {
            return Err(Error(format!("cannot write to readonly input key {key}")));
        }
        if !self.ctx.options.observers.is_empty() {
            self.ctx
                .emit(crate::EventKind::Write, json!({"key":key,"verb":verb}))
        }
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
                read_attempts: self.read_attempts.clone(),
                derivation: None,
            });
        }
        self.pending.changes.insert(key.into(), value);
        Ok(())
    }
}

pub(crate) fn descend<'v, 'p>(
    value: &'v Value,
    mut path: impl Iterator<Item = &'p str>,
) -> Option<&'v Value> {
    path.try_fold(value, |v, part| {
        if v.is_array() {
            v.get(part.parse::<usize>().ok()?)
        } else {
            v.get(part)
        }
    })
}

pub(crate) fn merge_fields(target: &mut Value, patch: &Value) -> Result<()> {
    match patch {
        Value::Object(fields) => {
            if !target.is_object() {
                *target = json!({});
            }
            for (key, field) in fields {
                merge_fields(&mut target[key], field)?;
            }
        }
        Value::Array(incoming) => {
            let mut merged = Vec::new();
            for v in target.as_array().into_iter().flatten().chain(incoming) {
                if v.is_array() || v.is_object() || !merged.contains(v) {
                    merged.push(v.clone());
                }
            }
            *target = Value::Array(merged);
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
            for path in &mut b.redacted_paths {
                *path = format!("runs\u{1f}{branch}\u{1f}{path}");
            }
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
