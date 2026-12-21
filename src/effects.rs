//! Reconcile an ambiguous operation before deciding whether it may run again.
use crate::{Context, Error, Result, Retry, Scope};
use serde_json::json;

pub const MAX_IDEMPOTENCY_KEY_LENGTH: usize = 255;
pub fn valid_key(key: &str) -> bool {
    (1..=MAX_IDEMPOTENCY_KEY_LENGTH).contains(&key.len())
        && key.bytes().all(|b| b.is_ascii_graphic())
}

pub enum Effect<T> {
    /// The first operation completed. Reuse the authoritative receipt.
    Applied(T),
    /// The service confirmed that nothing was applied. A retry is permissible.
    None,
    /// No definitive outcome. Stop instead of issuing another operation.
    Unknown,
}

impl Scope<'_> {
    pub fn reconciled_call<T>(
        &mut self,
        target: &str,
        key: &str,
        policy: &Retry,
        mut send: impl FnMut(&Context) -> Result<T>,
        mut reconcile: impl FnMut(&Context, &Error) -> Result<Effect<T>>,
    ) -> Result<T> {
        if !valid_key(key) {
            return Err(Error("invalid operation key".into()));
        }
        // Only a confirmed absence of effect can permit another send.
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        let cleared = Arc::new(AtomicBool::new(false));
        let allowed = cleared.clone();
        let filter = policy.retry_on.clone();
        let mut retry = policy.clone().retry_if(move |err| {
            allowed.load(Ordering::Acquire) && filter.as_ref().is_none_or(|f| f(err))
        });
        // Per-attempt timeouts are checked inside the send so a late response
        // also goes through reconciliation. Outer cancellation remains terminal.
        retry.timeout = None;
        self.call(target, &retry, |attempt| {
            cleared.store(false, Ordering::Release);
            let mut bound = attempt.clone();
            bound.attempt.idempotency_key = Some(key.to_owned());
            let mut send_ctx = bound.clone();
            if let Some(end) = policy
                .timeout
                .and_then(|v| std::time::Instant::now().checked_add(v))
            {
                send_ctx.deadline = Some(bound.deadline.map_or(end, |d| d.min(end)));
            }
            {
                let mut seen = bound.operations.lock().unwrap_or_else(|e| e.into_inner());
                if !seen.insert(key.to_owned()) {
                    return Err(Error::new(
                        crate::FailureKind::UnknownEffect,
                        "operation already sent",
                    ));
                }
            }
            let sent = send_ctx.check().and_then(|_| send(&send_ctx));
            let error = match send_ctx.check().and(sent) {
                Ok(value) => return Ok(value),
                Err(e) => e,
            };
            bound.check()?;
            let effect = reconcile(&bound, &error);
            let name = match &effect {
                Ok(Effect::Applied(_)) => "applied",
                Ok(Effect::None) => "none",
                _ => "unknown",
            };
            bound.emit(
                crate::EventKind::Reconcile,
                json!({"target":target,"effect":name,"attempt":bound.attempt().number}),
            );
            match effect.map_err(|e| Error::new(crate::FailureKind::UnknownEffect, e.0))? {
                Effect::Applied(value) => Ok(value),
                Effect::None => {
                    bound
                        .operations
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(key);
                    cleared.store(true, Ordering::Release);
                    Err(error)
                }
                Effect::Unknown => Err(Error::new(
                    crate::FailureKind::UnknownEffect,
                    format!("unknown effect for {target}"),
                )),
            }
        })
    }
}
