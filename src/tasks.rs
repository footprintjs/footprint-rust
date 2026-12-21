//! Native asynchronous stages and background runs. No async runtime dependency.
use crate::{Context, Error, Flow, Options, Result, Run, Scope, Stage};
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Poll, Wake, Waker},
    thread,
    time::Duration,
};

struct Worker(thread::Thread);
impl Wake for Worker {
    fn wake(self: Arc<Self>) {
        self.0.unpark()
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark()
    }
}

/// Poll a future on the current stage worker, checking cancellation and timeouts
/// even when the future itself does not wake. No busy waiting or unsafe code.
pub(crate) fn wait<T>(ctx: &Context, future: impl Future<Output = Result<T>>) -> Result<T> {
    let waker = Waker::from(Arc::new(Worker(thread::current())));
    let mut task = std::task::Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        ctx.check()?;
        match future.as_mut().poll(&mut task) {
            Poll::Ready(value) => return value,
            Poll::Pending => {
                let tick = Duration::from_millis(10);
                thread::park_timeout(
                    ctx.remaining()
                        .map_or(tick, |remaining| remaining.min(tick)),
                );
            }
        }
    }
}

impl Stage {
    pub fn new_async(
        id: impl Into<String>,
        body: impl AsyncFn(&mut Scope<'_>) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        Self::new(id, move |s| {
            let context = s.context().clone();
            wait(&context, body(s))
        })
    }
}

#[derive(Default)]
struct Delivery {
    result: Option<Result<Run>>,
    waker: Option<Waker>,
}
/// Awaiting or dropping this handle never blocks the awaiting executor's thread.
pub struct RunTask {
    delivery: Arc<Mutex<Delivery>>,
    cancel: crate::Cancellation,
}
impl RunTask {
    pub fn cancel(&self) {
        self.cancel.cancel()
    }
}
impl Future for RunTask {
    type Output = Result<Run>;
    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let mut state = self.delivery.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(result) = state.result.take() {
            return Poll::Ready(result);
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}
impl Flow {
    pub fn stage_async(
        self,
        id: impl Into<String>,
        body: impl AsyncFn(&mut Scope<'_>) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.then(Stage::new_async(id, body))
    }
    pub fn run_async(self: Arc<Self>, options: Options) -> Result<RunTask> {
        let task = RunTask {
            delivery: Arc::default(),
            cancel: options.cancel.clone(),
        };
        let delivery = task.delivery.clone();
        thread::Builder::new()
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.run_with(options)
                }))
                .unwrap_or_else(|_| Err(Error("background run panicked".into())));
                let wake = {
                    let mut state = delivery.lock().unwrap_or_else(|e| e.into_inner());
                    state.result = Some(result);
                    state.waker.take()
                };
                if let Some(waker) = wake {
                    waker.wake()
                }
            })
            .map_err(|e| Error(e.to_string()))?;
        Ok(task)
    }
}
impl Scope<'_> {
    pub fn detach_and_join_later(
        &self,
        flow: Arc<Flow>,
        options: Options,
    ) -> Result<crate::Detached> {
        self.context().check()?;
        flow.spawn(options)
    }
    pub fn detach_and_forget(&self, flow: Arc<Flow>, options: Options) -> Result<()> {
        drop(self.detach_and_join_later(flow, options)?);
        Ok(())
    }
}
