//! A refusal belongs to one invocation of resume. Child contexts inherit the
//! same cell. Neither the reason nor the cell is part of a checkpoint.
use crate::{Error, FailureKind, Result, RunError, Scope};
use std::sync::{Arc, OnceLock};

#[derive(Clone, Default)]
pub(crate) struct Refusal(Option<Arc<OnceLock<Refused>>>);

struct Refused {
    error: Error,
    // Nested log closures finish before the root decides whether it can
    // preserve a usable wait. Never obscure a failed write with a refusal.
    close_failure: OnceLock<Error>,
}

impl Refusal {
    pub fn enabled() -> Self {
        Self(Some(Arc::default()))
    }

    pub fn first(&self) -> Option<&Error> {
        Some(&self.0.as_ref()?.get()?.error)
    }

    pub fn close_failed(&self, error: &Error) {
        if let Some(wait) = self.0.as_ref().and_then(|slot| slot.get()) {
            let _ = wait.close_failure.set(error.clone());
        }
    }

    pub fn close_failure(&self) -> Option<&Error> {
        self.0.as_ref()?.get()?.close_failure.get()
    }

    pub fn check(&self) -> Result<()> {
        match self.first() {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }

    fn reject(&self, reason: String) -> Error {
        let Some(cell) = &self.0 else {
            return Error(reason);
        };
        cell.get_or_init(|| Refused {
            error: Error::new(FailureKind::AnswerRefused, reason),
            close_failure: OnceLock::new(),
        })
        .error
        .clone()
    }
}

impl Scope<'_> {
    /// Refuse the current resume attempt and leave its original question open.
    /// Return the error with `return Err(s.refuse_answer("wrong_reviewer"));`.
    ///
    /// The first refusal wins even if the returned error is discarded. The
    /// executor preserves the wait for a corrected answer. Retry, recovery
    /// and best-effort policies cannot accept the rejected input. Running
    /// callbacks may finish. External effects cannot be undone, so validate
    /// the reply before performing them and use a non-sensitive reason.
    ///
    /// During an initial run this returns an ordinary application error.
    #[must_use]
    pub fn refuse_answer(&mut self, reason: impl Into<String>) -> RunError {
        if let Some(stopped) = self.ctx.branch_stop() {
            return stopped.clone();
        }
        self.ctx.refusal.reject(reason.into())
    }
}
