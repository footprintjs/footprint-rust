//! Mappers run at a child boundary. Their reads belong to the mount.
use crate::{Error, Result, Scope, State, check_name};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ArrayMerge {
    #[default]
    Concat,
    Replace,
}
type Pairs = Vec<(String, String)>;
type Input = Box<dyn Fn(&mut Scope<'_>) -> Result<State> + Send + Sync>;
type Output = Box<dyn Fn(&State, &mut Scope<'_>) -> Result<State> + Send + Sync>;
#[derive(Default)]
pub struct Mapping {
    input: Pairs,
    output: Pairs,
    before: Option<Input>,
    after: Option<Output>,
    arrays: ArrayMerge,
    pub(crate) require_commit: bool,
}
impl Mapping {
    pub fn fields(input: &[(&str, &str)], output: &[(&str, &str)]) -> Self {
        let own = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|&(a, b)| (a.to_owned(), b.to_owned()))
                .collect()
        };
        Self {
            input: own(input),
            output: own(output),
            ..Default::default()
        }
    }
    pub fn input(
        mut self,
        f: impl Fn(&mut Scope<'_>) -> Result<State> + Send + Sync + 'static,
    ) -> Self {
        self.before = Some(Box::new(f));
        self
    }
    /// Receives the child state after a sequential stage, or a table keyed
    /// by qualified branch ID after a terminal fork or selector.
    pub fn output(
        mut self,
        f: impl Fn(&State, &mut Scope<'_>) -> Result<State> + Send + Sync + 'static,
    ) -> Self {
        self.after = Some(Box::new(f));
        self
    }
    pub fn arrays(mut self, mode: ArrayMerge) -> Self {
        self.arrays = mode;
        self
    }
    pub fn settled(mut self) -> Self {
        self.require_commit = true;
        self
    }
    pub(crate) fn describe(&self) -> Value {
        json!({"input":self.input,"output":self.output,"customInput":self.before.is_some(),"customOutput":self.after.is_some(),"arrays":self.arrays,"settled":self.require_commit})
    }
    pub(crate) fn validate(&self) -> Result<()> {
        for pairs in [&self.input, &self.output] {
            let mut seen = std::collections::HashSet::new();
            for (to, from) in pairs {
                check_name(to)?;
                if !seen.insert(to) || from.is_empty() {
                    return Err(Error("invalid mount mapping".into()));
                }
            }
        }
        Ok(())
    }
    pub(crate) fn seed(&self, parent: &mut Scope<'_>, child: &mut Scope<'_>) -> Result<()> {
        for (dest, src) in &self.input {
            let v = parent.read(src)?.clone();
            child.alias(src, dest);
            if parent.masked(src) {
                child.set_redacted(dest, v)?
            } else {
                child.set(dest, v)?
            }
        }
        if let Some(f) = &self.before {
            for (dest, value) in parent.map_values(|s| f(s))? {
                child.set(&dest, value)?
            }
        }
        Ok(())
    }
    pub(crate) fn apply(
        &self,
        id: &str,
        state: &State,
        table: Option<&State>,
        parent: &mut Scope<'_>,
    ) -> Result<()> {
        let inner = table.unwrap_or(state);
        for (dest, src) in &self.output {
            let Some(v) = inner.get(src) else {
                if table.is_some() {
                    // A field mapping explicitly returns this absent field.
                    // Represent JS undefined with a replayable deletion.
                    parent.delete(dest)?;
                    continue;
                }
                return Err(Error(format!("missing output {src} from {id}")));
            };
            parent.alias(src, dest);
            parent.map_field(dest, v.clone(), self.arrays)?;
        }
        if let Some(f) = &self.after {
            for (dest, value) in parent.map_values(|s| f(inner, s))? {
                parent.map_field(&dest, value, self.arrays)?
            }
        }
        Ok(())
    }
}
/// A mapped object appends direct lists. Each object field gets one shallow
/// merge. Anything beneath that boundary, including a list, replaces its field.
pub(crate) fn map_object(base: &mut Value, patch: Value) {
    let Value::Object(fields) = patch else {
        *base = patch;
        return;
    };
    if !base.is_object() {
        *base = Value::Object(fields);
        return;
    }
    for (key, value) in fields {
        match (&mut base[&key], value) {
            (Value::Array(a), Value::Array(b)) => a.extend(b),
            (Value::Object(a), Value::Object(b)) => a.extend(b),
            (target, next) => *target = next,
        }
    }
}
/// Combine outside-input metadata from the stage and invocation.
pub(crate) fn mapped_value(base: &mut Value, patch: Value) {
    match (base, patch) {
        (Value::Array(a), Value::Array(b)) => a.extend(b),
        (Value::Object(a), Value::Object(b)) => {
            for (k, v) in b {
                mapped_value(a.entry(k).or_insert(Value::Null), v)
            }
        }
        (a, b) => *a = b,
    }
}

impl Scope<'_> {
    fn map_values(&mut self, f: impl FnOnce(&mut Self) -> Result<State>) -> Result<State> {
        let previous = std::mem::replace(&mut self.in_mapper, true);
        let result = f(self);
        self.in_mapper = previous;
        self.ctx.refusal.check()?;
        result.map_err(|e| e.at_callback(&self.ctx))
    }

    /// Run a sequence, fork or runtime-generated child from within a branch.
    /// Only mapped state crosses the boundary. For pausable child graphs use
    /// Flow::subflow_with so the enclosing cursor can be restored.
    pub fn mount(&mut self, id: &str, flow: &crate::Flow, mapping: &Mapping) -> Result<()> {
        self.ctx.check()?;
        check_name(id)?;
        mapping.validate()?;
        flow.validate()?;
        let mut context = self.ctx.child(&format!("{}:{id}", self.ctx.id));
        let depth = context.depth;
        if depth > context.options.max_depth {
            return Err(Error("subflow depth exceeded".into()));
        }
        let mut child = crate::Run::default();
        let mut seed = Scope::new(&child.state, None, context.at(&self.ctx.id));
        mapping.seed(self, &mut seed)?;
        let pending = seed.finish();
        if let Some(b) = pending.apply(&mut child.state) {
            child.record.commit_log.push(b)
        }
        context.bind(flow, child.state.clone())?;
        let mut worker = crate::execution::Machine::new(context);
        let prefix = format!(
            "{}/{id}/",
            self.ctx.id.split('#').next().unwrap_or("branch")
        );
        self.ctx
            .emit(crate::EventKind::Mount, json!({"id":id,"path":prefix}));
        if let Some(log) = &worker.root.log {
            log.open(&child.record.initial_state, Some(id))?;
            for bundle in &child.record.commit_log {
                log.commit(bundle)?
            }
        }
        let result = flow
            .walk_child(&mut child, &mut worker, &prefix, depth)
            .and_then(|_| {
                if worker.paused.is_some() {
                    Err(Error("use a sequential mount for a pausable child".into()))
                } else {
                    Ok(())
                }
            });
        if let Some(log) = &worker.root.log {
            log.close(if result.is_ok() { "ok" } else { "failed" })?
        }
        result?;
        self.ctx.check()?;
        mapping.apply(id, &child.state, worker.branch_results.as_ref(), self)?;
        if mapping.require_commit
            && self
                .pending
                .bundle
                .as_ref()
                .is_none_or(|b| b.trace.is_empty())
        {
            return Err(Error(format!("no recorded settlement for {id}")));
        }
        self.pending
            .children
            .push((format!("{}:{id}", self.ctx.id), child));
        self.checkpoint()
    }
}
