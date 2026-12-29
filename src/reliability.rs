use crate::{Context, Error, Flow, Options, Result, Retry, Scope};
use serde::Serialize;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum FailureKind {
    Application,
    /// The current answer was refused. Retry the original wait with a corrected answer.
    AnswerRefused,
    Cancelled,
    /// A sibling failed in this fan-out. The run-wide token was not cancelled.
    BranchStopped,
    Deadline,
    Throttled,
    UnknownEffect,
    Invalid,
    Limit,
    Observer,
    Declared,
    Storage,
    Policy,
}
#[derive(Clone, Debug)]
pub struct RunError(pub String, FailureKind, Option<Duration>, Option<Box<str>>);
impl RunError {
    pub fn new(kind: FailureKind, cause: impl Into<String>) -> Self {
        Self(cause.into(), kind, None, None)
    }
    pub(crate) fn origin(&self) -> Option<&str> {
        self.3.as_deref()
    }
    pub(crate) fn set_origin(&mut self, stage: &str) {
        self.3 = Some(stage.into());
    }
    pub fn kind(&self) -> FailureKind {
        self.1
    }
    pub fn throttled(after: Duration) -> Self {
        Self(
            "throttled".into(),
            FailureKind::Throttled,
            Some(after),
            None,
        )
    }
    pub fn retry_after(&self) -> Option<Duration> {
        self.2
    }
}
pub fn attempt<T>(
    target: &str,
    retry: &Retry,
    options: Options,
    body: impl FnMut(&Context) -> Result<T>,
) -> Result<T> {
    if target.trim().is_empty() {
        return Err(Error::new(FailureKind::Invalid, "empty target"));
    }
    Context::root(options, None)?
        .at(target)
        .attempts("standalone", target, retry, body)
}
impl Context {
    pub fn wait(&self, delay: Duration) -> Result<()> {
        self.check()?;
        if self.remaining().is_some_and(|d| delay >= d) {
            return Err(Error::new(FailureKind::Deadline, "deadline prevents retry"));
        }
        let start = Instant::now();
        while let Some(left) = delay.checked_sub(start.elapsed()) {
            self.check()?;
            std::thread::sleep(left.min(Duration::from_millis(5)))
        }
        self.check()
    }
    pub fn remote_request(&self, id: &str) {
        self.emit(
            crate::EventKind::Debug,
            json!({"attempt":self.attempt().number,"requestId":id,"series":self.attempt().series}),
        )
    }
}
/// A logical action may commit an explicit decision before deferring another send.
pub enum Trial {
    Done(Value),
    Again,
    Stop(String),
}
#[derive(Clone, Copy)]
pub enum Wait {
    Sleep(Duration),
    Pause(Duration),
}
impl Flow {
    pub fn retry_loop(
        self,
        id: &str,
        into: &str,
        limit: usize,
        wait: Wait,
        send: impl Fn(&mut Scope<'_>, usize) -> Result<Trial> + Send + Sync + 'static,
    ) -> Self {
        let state = format!("{id}_attempt");
        let key = state.clone();
        let output = into.to_owned();
        let delay = format!("{id}_wait");
        let test = format!("{id}_check");
        self.stage(id, move |s| {
            if limit == 0 {
                return Err(Error::new(FailureKind::Policy, "empty retry budget"));
            }
            let n = s.peek(&key).and_then(|v| v["n"].as_u64()).unwrap_or(0) as usize + 1;
            let done = match send(s, n)? {
                Trial::Done(result) => {
                    s.set(&output, result)?;
                    true
                }
                Trial::Again if n < limit => false,
                Trial::Again => return Err(Error::new(FailureKind::Limit, "attempt limit")),
                Trial::Stop(reason) => return Err(Error::new(FailureKind::Declared, reason)),
            };
            s.set(&key, json!({"n":n,"done":done}))
        })
        .pausable(
            &delay,
            {
                let key = state.clone();
                move |s| {
                    if s.read(&key)?["done"] == true {
                        return Ok(None);
                    }
                    match wait {
                        Wait::Sleep(d) => {
                            s.context().wait(d)?;
                            Ok(None)
                        }
                        Wait::Pause(d) => Ok(Some(
                            json!({"delayMs":d.as_millis() as u64,"attempt":s.read(&key)?["n"]}),
                        )),
                    }
                }
            },
            |_, v| {
                if v == false {
                    Err(Error::new(FailureKind::Cancelled, "retry cancelled"))
                } else {
                    Ok(())
                }
            },
        )
        .repeat_until(&test, id, move |s| Ok(s.read(&state)?["done"] == true))
    }
}
impl Scope<'_> {
    pub fn declare_failure(&self, code: &str, fields: &[&str]) -> Error {
        self.ctx.emit(
            crate::EventKind::Error,
            json!({"declared":true,"code":code,"fields":fields,"attempt":self.attempt().number}),
        );
        Error::new(FailureKind::Declared, code)
    }
}
