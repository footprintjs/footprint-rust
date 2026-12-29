use crate::{
    Attempt, Bundle, Context, Error, Result, Retry, State, Stream, Verb, Write, check_name,
};
use serde_json::{Value, json};
mod changes;
use changes::Changes;

/// A stage reads its pending writes before the committed state.
pub struct Scope<'a> {
    base: &'a State,
    parent: Option<&'a State>,
    pub(crate) ctx: Context,
    pub(crate) reads: Vec<String>,
    pub(crate) resolving: bool,
    pub(crate) in_mapper: bool,
    pub(crate) decision: Option<Value>,
    sources: usize,
    pub(crate) answers: Option<Box<crate::questions::Answers>>,
    calls: usize,
    pub(crate) read_attempts: Vec<String>,
    hidden: Vec<String>,
    pub(crate) stop: bool,
    pub(crate) pending: Pending,
}

#[derive(Default, Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "changes::StoredPending")]
pub(crate) struct Pending {
    // None is a deletion. Some(Value::Null) is a present JSON null.
    changes: Changes,
    pub bundle: Option<Bundle>,
    pub stop: bool,
    pub question: Option<Value>,
    #[serde(skip)]
    pub caught: Option<Box<(String, String)>>,
    #[serde(skip)]
    pub prior: Vec<crate::questions::Answered>,
    pub children: Vec<(String, crate::Run)>,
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
            resolving: false,
            in_mapper: false,
            decision: None,
            sources: 0,
            answers: Default::default(),
            calls: 0,
            read_attempts: vec![],
            pending: Pending {
                bundle,
                ..Pending::default()
            },
        }
    }

    // Seal a copy using the ordinary delta and redaction rules. Suppress
    // evaluation events until the stage really finishes.
    pub(crate) fn checkpoint(&self) -> Result<()> {
        if let Some(slot) = &self.ctx.progress {
            let mut copy = Scope::new(self.base, self.parent, self.ctx.clone());
            copy.pending = self.pending.clone();
            let pending = copy.finalize(false);
            self.ctx
                .publish(|| slot.lock().unwrap().pending = Some(pending))?;
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Pending {
        self.finalize(true)
    }
    fn finalize(mut self, observe: bool) -> Pending {
        self.pending.stop = self.stop;
        if let Some(b) = &mut self.pending.bundle {
            // A resumed stage can reissue an earlier write. Retain only net
            // changes relative to this placement's own committed state.
            b.trace.retain(|row| {
                let k = &row.path;
                let new = self.pending.changes.get(k).and_then(Option::as_ref);
                if new == self.base.get(k) {
                    if observe && self.ctx.options.capture.evaluations && row.verb == Verb::Set {
                        let masked = self
                            .hidden
                            .iter()
                            .any(|p| crate::inspect::matches_key(p, k));
                        self.ctx.emit(
                            crate::EventKind::Eval,
                            json!({"unchangedSet":k,"readKeys":row.read_keys,"masked":masked}),
                        );
                    }
                    b.overwrite.remove(k);
                    b.updates.remove(k);
                    false
                } else {
                    true
                }
            });
            // Full records with no masks are ready after net-change filtering.
            if self.ctx.options.encoding == crate::Encoding::Full
                && self.hidden.is_empty()
                && self.ctx.options.redacted_keys.is_empty()
            {
                return self.pending;
            }
            for row in &mut b.trace {
                if row.verb == Verb::Set
                    && self.ctx.options.encoding == crate::Encoding::Delta
                    && let Some(old) = self.base.get(&row.path).and_then(Value::as_array)
                    && let Some(Value::Array(current)) = b.overwrite.get_mut(&row.path)
                    && current.len() > old.len()
                    && current.starts_with(old)
                {
                    current.drain(..old.len());
                    row.verb = Verb::Append;
                }
                if self
                    .hidden
                    .iter()
                    .chain(&self.ctx.options.redacted_keys)
                    .any(|s| crate::inspect::matches_key(s, &row.path))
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
            if !self.hidden.is_empty() {
                for fields in [&mut b.overwrite, &mut b.updates] {
                    for (k, v) in fields {
                        crate::inspect::mask_field(k, v, &self.hidden);
                    }
                }
            }
        }
        self.pending
    }
    pub(crate) fn masked(&self, key: &str) -> bool {
        self.hidden
            .iter()
            .chain(self.ctx.options.redacted_keys.iter())
            .any(|s| crate::inspect::matches_key(s, key))
    }
    pub(crate) fn alias(&mut self, from: &str, to: &str) {
        for key in self.ctx.hidden() {
            if crate::inspect::matches_key(&key, from) {
                self.hide(to)
            }
            if let Some(tail) = key.strip_prefix(from).filter(|s| s.starts_with('.')) {
                self.hide(&format!("{to}{tail}"))
            }
        }
    }
    pub(crate) fn hide(&mut self, key: &str) {
        self.ctx.hide(key);
        if !self.masked(key) {
            self.hidden.push(key.to_owned())
        }
    }
    pub(crate) fn map_field(
        &mut self,
        key: &str,
        value: Value,
        mode: crate::ArrayMerge,
    ) -> Result<()> {
        if mode == crate::ArrayMerge::Concat
            && value.is_array()
            && self.lookup(key).is_some_and(Value::is_array)
        {
            return self.append(key, value.as_array().unwrap().clone());
        }
        if let Value::Object(fields) = &value {
            if fields.is_empty() {
                return Ok(());
            }
            let mut old = self.get(key).cloned().unwrap_or(Value::Null);
            crate::mapping::map_object(&mut old, value);
            return self.set(key, old);
        }
        self.set(key, value)
    }
    pub fn set_redacted(&mut self, key: &str, value: impl Into<Value>) -> Result<()> {
        self.ctx.check()?;
        self.hide(key);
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
        let mut caller = self.ctx.clone();
        caller.attempt.series = format!(
            "{}@{}.{}",
            self.ctx.id,
            self.ctx.attempt().number,
            self.calls
        );
        let result = caller.attempts("call", target, retry, |call| {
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
    /// Match the current question by string `id` or JSON payload. Use a stable
    /// ID for questions whose text can change. On resume the body re-enters
    /// from the beginning, so code preceding the question must be idempotent.
    pub fn interrupt(&mut self, question: impl Into<Value>) -> Result<Value> {
        self.ctx.check()?;
        if self.in_mapper {
            return Err(Error::new(
                crate::FailureKind::Invalid,
                "a mapper cannot interrupt",
            ));
        }
        let question = question.into();
        if let Some(answers) = self.answers.as_mut()
            && let Some(answer) = answers.take(&question)
        {
            return Ok(answer);
        }
        if let Some(answers) = self.answers.take() {
            self.pending.prior = answers.retained();
        }
        self.pending.question.get_or_insert(question);
        Err(Error("interrupted stage".into()))
    }
    pub fn break_flow(&mut self, reason: &str) {
        self.stop = true;
        self.ctx.emit(crate::EventKind::Break, json!(reason))
    }
    pub fn emit(&self, name: &str, data: Value) {
        if self.ctx.check().is_err() {
            return;
        }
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
        let old = self
            .read(key)?
            .as_array()
            .ok_or_else(|| Error(format!("expected array {key}")))?;
        // A single push is common. Reserve that slot with the working copy.
        let mut arr = Vec::with_capacity(old.len() + 1);
        arr.extend_from_slice(old);
        update(&mut arr);
        self.set(key, Value::Array(arr))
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
        let cap = &self.ctx.options.capture;
        if !self.ctx.options.observers.is_empty() {
            let v = self.lookup(key);
            if cap.reads != crate::Retention::Off {
                self.ctx.emit(crate::EventKind::Read,json!({"key":key,"present":v.is_some(),"observation":self.observed(key,v,cap.reads)}))
            }
            if cap.sources > 0 && v.is_some_and(|v| !v.is_object() && !v.is_array()) {
                self.sources += 1;
                if self.sources <= cap.sources {
                    self.ctx.emit(
                        crate::EventKind::Source,
                        json!({"key":key,"occurrence":self.sources}),
                    )
                } else if self.sources == cap.sources + 1 {
                    self.ctx
                        .emit(crate::EventKind::Gap, json!({"reason":"source-limit"}))
                }
            }
        }
    }
    pub fn peek(&self, key: &str) -> Option<&Value> {
        self.lookup(key)
    }
    pub(crate) fn visible_layers(&self) -> impl Iterator<Item = &State> {
        self.parent.into_iter().chain(std::iter::once(self.base))
    }
    pub(crate) fn changed_keys(&self) -> impl Iterator<Item = &String> {
        self.pending.changes.iter().map(|(k, _)| k)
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
        if self.ctx.options.capture.nested_reads {
            let mut name = key.to_owned();
            let mut current = self.lookup(key)?;
            let mut additional = Vec::new();
            let mut found = true;
            for p in parts.clone() {
                let Some(v) = descend(current, std::iter::once(p)) else {
                    found = false;
                    break;
                };
                name.push('\u{1f}');
                name.push_str(p);
                if !self.reads.contains(&name) {
                    additional.push(name.clone())
                }
                current = v;
            }
            if found
                && self.ctx.options.capture.sources > 0
                && !self.ctx.options.observers.is_empty()
                && !current.is_object()
                && !current.is_array()
                && name != key
            {
                self.sources += 1;
                let limit = self.ctx.options.capture.sources;
                if self.sources <= limit {
                    self.ctx.emit(
                        crate::EventKind::Source,
                        json!({"key":name,"occurrence":self.sources}),
                    )
                } else if self.sources == limit + 1 {
                    self.ctx
                        .emit(crate::EventKind::Gap, json!({"reason":"source-limit"}))
                }
            }
            if self.ctx.options.track_reads && self.pending.bundle.is_some() {
                self.reads.extend(additional);
            }
        }
        descend(self.lookup(key)?, parts)
    }

    pub fn integer(&mut self, path: &str) -> Result<i64> {
        self.read(path)?
            .as_i64()
            .ok_or_else(|| Error(format!("{path} is not an integer")))
    }

    pub fn set(&mut self, key: &str, value: impl Into<Value>) -> Result<()> {
        let mut v = value.into();
        normalize_zero(&mut v);
        self.write(key, Verb::Set, Some(v), None)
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
        let old = self
            .read(key)?
            .as_array()
            .ok_or_else(|| Error(format!("{key} is not an array")))?;
        let mut values = Vec::with_capacity(old.len() + tail.len());
        values.extend_from_slice(old);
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

fn normalize_zero(v: &mut Value) {
    match v {
        Value::Number(n) if n.is_f64() && n.as_f64() == Some(0.) => *v = json!(0),
        Value::Array(a) => a.iter_mut().for_each(normalize_zero),
        Value::Object(a) => a.values_mut().for_each(normalize_zero),
        _ => {}
    }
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
    pub(crate) fn restored(mut self) -> Self {
        self.changes.upgrade();
        self
    }

    // In fail-fast mode a sibling may stop us before the next stage. Without
    // a record, carry forward just this commit's edits, never the whole state.
    pub(crate) fn mirror_unrecorded(&self, ctx: &Context) -> Result<()> {
        if self.bundle.is_none()
            && !self.changes.is_empty()
            && let Some(slot) = &ctx.progress
        {
            ctx.publish(|| {
                let mut progress = slot.lock().unwrap();
                if let Some(item) = &mut progress.item {
                    self.clone().apply(&mut item.state);
                    progress.pending = None;
                }
            })?;
        }
        Ok(())
    }

    pub fn apply(self, state: &mut State) -> Option<Bundle> {
        self.changes.apply(state);
        self.bundle
    }

    pub fn apply_branch(mut self, parent: &mut State, branch: &str) -> Result<Option<Bundle>> {
        self.namespace(branch);
        // A read-only branch still has a commit and a repeat phase. Creating
        // empty containers would change live state without a replayable write.
        if self.changes.is_empty()
            || (self.changes.iter().all(|(_, v)| v.is_none())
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
