//! Optional step settings. Absence leaves existing graphs and checkpoints unchanged.
#[cfg(test)]
use super::{Child, Mapping, Stage};
use super::{Flow, Step};
use crate::{Context, Error, FailureKind, Result, Scope};
use serde_json::{Value, json};

#[derive(Default)]
pub(super) struct Settings {
    pub(super) catch_into: Option<String>,
    pub(super) limit: Option<usize>,
    pub(super) duplicate: bool,
}

impl Settings {
    pub(super) fn describe(&self, node: &mut Value) {
        if let Some(key) = &self.catch_into {
            node["catchError"] = json!({"into":key});
        }
        if let Some(limit) = self.limit {
            node["concurrency"] = json!(limit);
        }
    }
}

#[cfg(test)]
impl Flow {
    /// Keep the preceding step's application error in state after its retries.
    /// The next step can read it. Success clears only that step's own error.
    pub(crate) fn catch_error(mut self, key: &str) -> Self {
        if let Some(Step::Stage(stage)) = self.steps.last_mut() {
            stage.set_catch(key);
        } else {
            let options = self.settings.entry(self.steps.len()).or_default();
            options.duplicate |= options.catch_into.replace(key.into()).is_some();
        }
        self
    }
    /// Limit simultaneous item executions for the preceding parallel_for_each.
    /// The run's own worker limit is always respected.
    pub(crate) fn concurrency(mut self, workers: usize) -> Self {
        let options = self.settings.entry(self.steps.len()).or_default();
        options.duplicate |= options.limit.replace(workers).is_some();
        self
    }
    /// Resolve on the current worker only when reached. The future is polled
    /// again from scratch on resume and must yield the same child graph.
    pub(crate) fn lazy_subflow_async<F>(
        mut self,
        id: &str,
        resolve: impl Fn() -> F + Send + Sync + 'static,
        mapping: Mapping,
    ) -> Self
    where
        F: std::future::Future<Output = Result<Flow>>,
    {
        self.steps.push(Step::Mount(
            id.into(),
            Child::Lazy(Box::new(move |ctx| {
                ctx.check()?;
                let flow = crate::tasks::wait(ctx, resolve())?;
                ctx.check()?;
                Ok(flow)
            })),
            Box::new(mapping),
        ));
        self
    }
}

#[cfg(test)]
impl Stage {
    /// Keep an application error on an ordinary stage or a single-choice branch.
    pub(crate) fn catch_error(mut self, key: &str) -> Self {
        self.set_catch(key);
        self
    }
    fn set_catch(&mut self, key: &str) {
        self.catch_into = Some(if self.catch_into.is_none() {
            key.into()
        } else {
            String::new()
        });
    }
}

pub(super) fn check_key(key: &str) -> Result<()> {
    if matches!(key, "__proto__" | "constructor" | "prototype") {
        return Err(Error("reserved catch_error key".into()));
    }
    crate::check_name(key)
}

impl Flow {
    pub(super) fn validate_settings(&self) -> Result<()> {
        for (&position, options) in &self.settings {
            let step = self.steps.get(position.wrapping_sub(1));
            if options.duplicate {
                return Err(Error("duplicate step option".into()));
            }
            if let Some(limit) = options.limit
                && (limit == 0 || !matches!(step, Some(Step::Each(..))))
            {
                return Err(Error(
                    "concurrency needs an item batch and a positive limit".into(),
                ));
            }
            if let Some(key) = &options.catch_into {
                check_key(key)?;
                match step {
                    Some(Step::Mount(..)) => (),
                    Some(Step::Each(_, _, into, ..)) if key != into => (),
                    _ => {
                        return Err(Error(
                            "catch_error needs a stage, mount or batch and its own key".into(),
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}

fn logical_id(ctx: &Context) -> &str {
    ctx.id.split('#').next().unwrap_or(&ctx.id)
}

impl Scope<'_> {
    pub(super) fn clear_caught(&mut self, key: Option<&str>) -> Result<()> {
        if let Some(key) = key
            && self
                .peek(key)
                .and_then(|v| v.get("caughtBy"))
                .and_then(Value::as_str)
                == Some(logical_id(&self.ctx))
        {
            self.delete(key)?;
        }
        Ok(())
    }

    pub(super) fn keep_error(&mut self, key: &str, error: &Error) -> Result<()> {
        self.ctx.check()?;
        let caught_by = logical_id(&self.ctx);
        let category = match error.kind() {
            FailureKind::Throttled => "throttled",
            FailureKind::Declared => "declared",
            _ => "unknown",
        };
        let value = json!({"message":error.0,"name":"Error","category":category,
            "stageId":error.origin().unwrap_or(caught_by),"caughtBy":caught_by});
        self.set(key, value)?;
        self.pending.caught = Some(Box::new((
            error.origin().unwrap_or_default().to_owned(),
            key.to_owned(),
        )));
        Ok(())
    }
}

impl Error {
    // Only a failure from user code is eligible. Checkpoint corruption, log
    // failures and engine limits must not be mistaken for application errors.
    pub(crate) fn at_callback(mut self, ctx: &Context) -> Self {
        if self.origin().is_none()
            && matches!(
                self.kind(),
                FailureKind::Application | FailureKind::Throttled | FailureKind::Declared
            )
        {
            self.set_origin(logical_id(ctx));
        }
        self
    }
}

impl crate::Run {
    /// Discard any partial mappings. A failed boundary has just one parent
    /// commit, empty when the failure propagates, or holding the recovery.
    pub(super) fn boundary_failure(
        &mut self,
        ctx: &Context,
        m: &mut crate::execution::Machine,
        key: Option<&str>,
        error: Error,
    ) -> Result<()> {
        ctx.check()?;
        if error.origin().is_none() {
            return Err(error);
        }
        m.branch_results = None;
        m.answers.clear();
        if let Some(key) = key {
            self.invoke(ctx, |scope| scope.keep_error(key, &error))?;
            m.current.clone_from(&ctx.id);
            Ok(())
        } else {
            self.invoke(ctx, |_| Ok(()))?;
            Err(error)
        }
    }
}
