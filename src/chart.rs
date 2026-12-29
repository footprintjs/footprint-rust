//! Typed flowcharts. Application values move between stages directly. Only
//! a projection is serialized for the record, and only when recording is on.
use crate::execution::{Machine, check_unique, drive_with};
use crate::scope::Pending;
use crate::{Context, Error, EventKind, Node, Options, Result, Retry, Run, Scope, State};
use serde::Serialize;
use serde_json::json;
use std::{
    collections::HashSet,
    sync::atomic::{AtomicBool, Ordering},
    thread,
};

/// The output is the original Rust value, even if the record contains only
/// an application-defined projection of it.
#[derive(Debug)]
pub struct Execution<T> {
    pub output: T,
    pub run: Run,
}

struct Session<'a> {
    run: &'a mut Run,
    machine: &'a mut Machine,
    source: Option<String>,
    prefix: String,
    depth: usize,
}

type Plan<'a, I, O> = Box<dyn Fn(&mut Session<'_>, I) -> Result<O> + Send + Sync + 'a>;

/// A reusable, typed chart from I to O. Borrowed application data can live
/// for the chart's lifetime. Each combinator checks its edge at compile time.
///
/// ```
/// use footprint_rs::{Chart, Result};
/// let chart = Chart::new()
///     .then("square", |x: i32| Ok(x * x))
///     .then("label", |x| Ok(x.to_string()));
/// let result = chart.run(6)?;
/// assert_eq!(result.output, "36");
/// # Ok::<(), footprint_rs::Error>(())
/// ```
///
/// ```compile_fail
/// use footprint_rs::Chart;
/// let chart = Chart::new()
///     .then("square", |x: i32| Ok(x * x))
///     .then("label", |wrong: String| Ok(wrong.len()));
/// ```
#[must_use]
pub struct Chart<'a, I, O = I> {
    plan: Plan<'a, I, O>,
    nodes: Vec<Node>,
}
impl<'a, I: 'a> Default for Chart<'a, I> {
    fn default() -> Self {
        Self::new()
    }
}
impl<'a, I: 'a> Chart<'a, I> {
    pub fn new() -> Self {
        Self {
            plan: Box::new(|_, input| Ok(input)),
            nodes: vec![],
        }
    }
}

impl<'a, I: 'a, O: 'a> Chart<'a, I, O> {
    fn append<T: 'a>(
        self,
        node: Node,
        next: impl Fn(&mut Session<'_>, O) -> Result<T> + Send + Sync + 'a,
    ) -> Chart<'a, I, T> {
        let Self { plan, mut nodes } = self;
        nodes.push(node);
        Chart {
            nodes,
            plan: Box::new(move |session, input| {
                let current = plan(session, input)?;
                next(session, current)
            }),
        }
    }
    /// Move the previous stage's result into a new stage. No Clone or
    /// Deserialize bound is required on the value moving across the edge.
    pub fn then<T: Serialize + 'a>(
        self,
        id: &str,
        step: impl Fn(O) -> Result<T> + Send + Sync + 'a,
    ) -> Chart<'a, I, T> {
        let name = id.to_owned();
        self.append(Node::new(id, "stage"), move |s, value| {
            let ctx = s.next(&name)?;
            let out = step(value)?;
            s.save(&name, ctx, &out)?;
            Ok(out)
        })
    }
    /// Borrow the same input for a stage and its optional fallback.
    ///
    /// The fallback receives an owned domain error and runs at most once.
    /// Only the final value is recorded. Return an enum to distinguish a
    /// fallback in the record. For a direct [`RunError`](crate::RunError),
    /// only application, declared and throttled errors are recoverable.
    /// Other error types are treated as application-defined data.
    ///
    /// ```compile_fail
    /// use footprint_rs::Chart;
    /// let _ = Chart::<u8>::new().then_recover("read",
    ///     |value| Ok::<u8, ()>(*value), |_, ()| Ok("wrong type"));
    /// ```
    pub fn then_recover<T: Serialize + 'a, E: 'static>(
        self,
        id: &str,
        step: impl Fn(&O) -> std::result::Result<T, E> + Send + Sync + 'a,
        fallback: impl Fn(&O, E) -> Result<T> + Send + Sync + 'a,
    ) -> Chart<'a, I, T> {
        let name = id.to_owned();
        self.append(Node::new(id, "stage"), move |s, value| {
            let ctx = s.next(&name)?;
            let result = match step(&value) {
                Ok(output) => Ok(output),
                Err(reason) => {
                    ctx.check()?;
                    // Preserve a direct engine error without restricting
                    // domain enums to types that implement std::error::Error.
                    if let Some(error) = (&reason as &dyn std::any::Any).downcast_ref::<Error>()
                        && !error.is_application_failure()
                    {
                        return Err(error.clone());
                    }
                    fallback(&value, reason)
                }
            };
            ctx.check()?;
            let output = result?;
            s.save(&name, ctx, &output)?;
            Ok(output)
        })
    }

    /// Retain native objects (including non-serializable ones) on the edge,
    /// recording only a small user-selected description of the result.
    pub fn then_projected<T: 'a, P: Serialize>(
        self,
        id: &str,
        step: impl Fn(O) -> Result<T> + Send + Sync + 'a,
        project: impl Fn(&T) -> P + Send + Sync + 'a,
    ) -> Chart<'a, I, T> {
        let name = id.to_owned();
        self.append(Node::new(id, "stage"), move |s, value| {
            let ctx = s.next(&name)?;
            let out = step(value)?;
            if ctx.options.recording {
                s.save(&name, ctx, &project(&out))?
            } else {
                ctx.check()?
            }
            Ok(out)
        })
    }
    /// Poll an async stage with the executor's cancellation and deadline checks.
    /// ```compile_fail
    /// use footprint_rs::Chart;
    /// let _ = Chart::<u32>::new().then_async("stage", async |wrong: String| Ok(wrong));
    /// ```
    pub fn then_async<T: Serialize + 'a>(
        self,
        id: &str,
        step: impl AsyncFn(O) -> Result<T> + Send + Sync + 'a,
    ) -> Chart<'a, I, T> {
        let name = id.to_owned();
        self.append(Node::new(id, "stage"), move |s, value| {
            let ctx = s.next(&name)?;
            let output = crate::tasks::wait(&ctx, step(value))?;
            s.save(&name, ctx, &output)?;
            Ok(output)
        })
    }

    /// Compose another typed chart in this scope, retaining its stage names.
    pub fn pipe<T: 'a>(self, next: Chart<'a, O, T>) -> Chart<'a, I, T> {
        let Self { plan, mut nodes } = self;
        nodes.extend(next.nodes);
        Chart {
            nodes,
            plan: Box::new(move |s, v| {
                let value = plan(s, v)?;
                (next.plan)(s, value)
            }),
        }
    }

    /// Mount a typed chart with a private record and a single typed return.
    /// Its input moves directly into the child. No deserialization is involved.
    pub fn subchart<T: Serialize + 'a>(self, id: &str, child: Chart<'a, O, T>) -> Chart<'a, I, T> {
        let name = id.to_owned();
        let mut node = Node::new(id, "subflow");
        node.children = child.nodes;
        self.append(node, move |s, value| {
            let ctx = s.next(&name)?;
            if s.depth >= ctx.options.max_depth {
                return Err(Error("subflow depth exceeded".into()));
            }
            let mut inner = Run::default();
            let child_ctx = s.machine.root.child(&ctx.id);
            if let Some(log) = &child_ctx.log {
                log.open(&inner.record.initial_state, Some(&name))?
            }
            let outer = std::mem::replace(&mut s.machine.root, child_ctx);
            let result = (child.plan)(
                &mut Session {
                    run: &mut inner,
                    machine: s.machine,
                    source: None,
                    prefix: format!("{}{name}/", s.prefix),
                    depth: s.depth + 1,
                },
                value,
            );
            let child_ctx = std::mem::replace(&mut s.machine.root, outer);
            if let Some(log) = &child_ctx.log {
                log.close(if result.is_ok() { "ok" } else { "failed" })?
            }
            let output = result?;
            s.run.keep_child(&name, inner);
            s.save(&name, ctx.clone(), &output)?;
            s.run.phase(&ctx, crate::Phase::Exit)?;
            Ok(output)
        })
    }

    /// Retryable work borrows its input so each attempt sees the same value.
    /// ```compile_fail
    /// use footprint_rs::{Chart,Retry};
    /// let _ = Chart::<String>::new().retry("stage", Retry::new(2), |owned: String, _| Ok(owned));
    /// ```
    pub fn retry<T: Serialize + 'a>(
        self,
        id: &str,
        policy: Retry,
        step: impl Fn(&O, &Context) -> Result<T> + Send + Sync + 'a,
    ) -> Chart<'a, I, T> {
        let name = id.to_owned();
        self.append(Node::new(id, "stage"), move |s, value| {
            let ctx = s.next(&name)?;
            let out = ctx.attempts("stage", &name, &policy, |c| step(&value, c))?;
            s.save(&name, ctx, &out)?;
            Ok(out)
        })
    }
    /// Route an owned input down exactly one arm. Both arms must converge
    /// to the same Rust type. An enum can represent distinct business outcomes.
    pub fn branch<T: Serialize + 'a>(
        self,
        id: &str,
        condition: impl Fn(&O) -> bool + Send + Sync + 'a,
        yes: (&str, impl Fn(O) -> Result<T> + Send + Sync + 'a),
        no: (&str, impl Fn(O) -> Result<T> + Send + Sync + 'a),
    ) -> Chart<'a, I, T> {
        let (name, first, second) = (id.to_owned(), yes.0.to_owned(), no.0.to_owned());
        let mut node = Node::new(id, "decider");
        node.children = vec![Node::new(&first, "stage"), Node::new(&second, "stage")];
        self.append(node, move |s, value| {
            let ctx = s.next(&name)?;
            let take = condition(&value);
            let selected = if take { &first } else { &second };
            s.run.invoke(&ctx, |scope| {
                track(scope, s.source.as_deref());
                Ok(())
            })?;
            ctx.emit(EventKind::Branch, json!({"selected":selected}));
            let skipped = if take { &second } else { &first };
            ctx.emit(
                EventKind::Skipped,
                json!({"stage":skipped,"paths":[skipped]}),
            );
            s.machine.controls("decision", 1);
            let ctx = s.next(selected)?;
            let output = if take { yes.1(value)? } else { no.1(value)? };
            s.save(selected, ctx, &output)?;
            Ok(output)
        })
    }
    /// Project a selection into a homogeneous vector, preserving declaration order.
    /// ```compile_fail
    /// use footprint_rs::Chart;
    /// let _=Chart::<u32>::new().select_many("s",3,|_,_|true,|v:&String,_|Ok(v.len()));
    /// ```
    pub fn select_many<T: Serialize + Send + 'a>(
        self,
        id: &str,
        count: usize,
        select: impl Fn(&O, usize) -> bool + Send + Sync + 'a,
        work: impl Fn(&O, usize) -> Result<T> + Send + Sync + 'a,
    ) -> Chart<'a, I, Vec<T>>
    where
        O: Sync,
    {
        let name = id.to_owned();
        let mut node = Node::new(id, "selector");
        node.details = Some(json!({"branches":count}));
        self.append(node, move |s, value| {
            let ctx = s.next(&name)?;
            let jobs = (0..count)
                .filter(|&i| select(&value, i))
                .collect::<Vec<_>>();
            ctx.emit(EventKind::Branches, json!(jobs));
            let mut completed =
                crate::parallel::parallel(ctx.options.max_concurrency, jobs, &ctx.refusal, |i| {
                    ctx.check()?;
                    let output = work(&value, i)?;
                    ctx.check()?;
                    Ok((i, output))
                })?
                .into_iter()
                .collect::<Result<Vec<_>>>()?;
            completed.sort_by_key(|(i, _)| *i);
            let output = completed.into_iter().map(|(_, v)| v).collect::<Vec<_>>();
            s.save(&name, ctx, &output)?;
            Ok(output)
        })
    }
    /// Typed streaming preserves application output and delivers tokens in order.
    /// ```compile_fail
    /// use footprint_rs::Chart;
    /// let _=Chart::<usize>::new().streaming("text",|v,emit|{emit(v)?;Ok(v)});
    /// ```
    pub fn streaming<T: Serialize + 'a>(
        self,
        id: &str,
        work: impl Fn(O, &mut dyn FnMut(serde_json::Value) -> Result<()>) -> Result<T>
        + Send
        + Sync
        + 'a,
    ) -> Chart<'a, I, T> {
        let name = id.to_owned();
        self.append(Node::new(id, "streaming"), move |s, value| {
            let ctx = s.next(&name)?;
            ctx.stream(crate::Stream::Start);
            let out = work(value, &mut |v| {
                ctx.check()?;
                ctx.stream(crate::Stream::Token(v));
                Ok(())
            });
            ctx.stream(crate::Stream::End);
            let out = out?;
            s.save(&name, ctx, &out)?;
            Ok(out)
        })
    }
    /// Both arms borrow one input. Results are returned in declaration
    /// order as a heterogeneous tuple. Commits follow completion order.
    pub fn fork<L: Serialize + Send + 'a, R: Serialize + 'a>(
        self,
        left: (&str, impl Fn(&O) -> Result<L> + Send + Sync + 'a),
        right: (&str, impl Fn(&O) -> Result<R> + Send + Sync + 'a),
    ) -> Chart<'a, I, (L, R)>
    where
        O: Sync,
    {
        let (a, b) = (left.0.to_owned(), right.0.to_owned());
        let mut node = Node::new("fork", "fork");
        node.children = vec![Node::new(&a, "stage"), Node::new(&b, "stage")];
        self.append(node, move |s, value| {
            let ca = s.next(&a)?;
            let cb = s.next(&b)?;
            let state = &s.run.state;
            let source = s.source.as_deref();
            let finished = AtomicBool::new(false);
            let (x, y, first) = if ca.options.max_concurrency == 1 {
                (
                    prepare_branch(state, source, &a, &ca, || left.1(&value))?,
                    prepare_branch(state, source, &b, &cb, || right.1(&value))?,
                    true,
                )
            } else {
                thread::scope(|scope| -> Result<_> {
                    let worker = thread::Builder::new()
                        .spawn_scoped(scope, || {
                            let result = prepare_branch(state, source, &a, &ca, || left.1(&value));
                            finished.store(true, Ordering::Release);
                            result
                        })
                        .map_err(|e| Error(e.to_string()))?;
                    let y = prepare_branch(state, source, &b, &cb, || right.1(&value));
                    let first = finished.load(Ordering::Acquire);
                    let x = worker
                        .join()
                        .map_err(|_| Error("fork worker panicked".into()))?;
                    if first {
                        Ok((x?, y?, true))
                    } else {
                        let right = y?;
                        Ok((x?, right, false))
                    }
                })?
            };
            s.machine.root.check()?;
            if first {
                s.run.commit_branch(&a, &ca, x.1)?;
                s.run.commit_branch(&b, &cb, y.1)?;
            } else {
                s.run.commit_branch(&b, &cb, y.1)?;
                s.run.commit_branch(&a, &ca, x.1)?;
            }
            s.source = Some("runs".into());
            Ok((x.0, y.0))
        })
    }
    /// Execute at least once. The result of each pass becomes the next
    /// pass's input. The executor's iteration and cancellation limits apply.
    pub fn repeat_until(
        self,
        id: &str,
        step: impl Fn(O) -> Result<O> + Send + Sync + 'a,
        done: impl Fn(&O) -> bool + Send + Sync + 'a,
    ) -> Self
    where
        O: Serialize,
    {
        let name = id.to_owned();
        let mut node = Node::new(id, "loop");
        node.loop_target = Some(name.clone());
        self.append(node, move |s, mut value| {
            loop {
                let ctx = s.next(&name)?;
                value = step(value)?;
                let stop = done(&value);
                s.save(&name, ctx.clone(), &value)?;
                ctx.emit(EventKind::Loop, json!({"target":name,"repeat":!stop}));
                if stop {
                    return Ok(value);
                }
                s.machine.back_edge(&s.prefix, &name)?;
            }
        })
    }
    pub fn nodes(&self) -> &[Node] {
        &self.nodes
    }
    pub fn to_mermaid(&self) -> String {
        crate::inspect::diagram(&self.nodes)
    }
    pub fn run(&self, input: I) -> Result<Execution<O>> {
        self.run_with(input, Options::default())
    }
    pub fn run_with(&self, input: I, options: Options) -> Result<Execution<O>> {
        validate(&self.nodes)?;
        if options.validate_input.is_some() || options.input != json!({}) {
            return Err(Error(
                "use the typed chart input and validate it in the first stage".into(),
            ));
        }
        let mut output = None;
        let outcome = drive_with(None, options, None, |run, machine| {
            if !machine.root.options.observers.is_empty() {
                machine
                    .root
                    .emit(EventKind::Structure, json!({"nodes":self.nodes}))
            }
            let mut s = Session {
                run,
                machine,
                source: None,
                prefix: String::new(),
                depth: 0,
            };
            output = Some((self.plan)(&mut s, input)?);
            Ok(())
        })
        .map_err(crate::execution::Halt::error)?;
        Ok(Execution {
            output: output.expect("completed plan"),
            run: outcome.complete()?,
        })
    }
}

fn validate(nodes: &[Node]) -> Result<()> {
    let mut ids = HashSet::new();
    for n in nodes {
        if n.kind != "fork" {
            check_unique(&mut ids, &n.id)?
        }
        if n.kind == "subflow" {
            validate(&n.children)?
        } else {
            for branch in &n.children {
                check_unique(&mut ids, &branch.id)?
            }
        }
    }
    if ids.contains("runs") {
        return Err(Error("runs is reserved for fork results".into()));
    }
    Ok(())
}

fn track(scope: &mut Scope<'_>, source: Option<&str>) {
    if let Some(name) = source {
        scope.get(name);
    } else {
        scope.mark("args")
    }
}
impl Session<'_> {
    fn next(&mut self, id: &str) -> Result<Context> {
        self.machine.next(&self.prefix, id)
    }
    fn save<T: Serialize>(&mut self, id: &str, ctx: Context, output: &T) -> Result<()> {
        ctx.check()?;
        if !ctx.options.recording {
            return Ok(());
        }
        let mut scope = Scope::new(&self.run.state, None, ctx.clone());
        track(&mut scope, self.source.as_deref());
        scope.set(id, crate::typed::encode(output)?)?;
        self.run.commit(&ctx, scope.finish())?;
        self.source = Some(id.to_owned());
        Ok(())
    }
}

fn prepare_branch<T: Serialize>(
    state: &State,
    source: Option<&str>,
    name: &str,
    ctx: &Context,
    body: impl FnOnce() -> Result<T>,
) -> Result<(T, Pending)> {
    ctx.check()?;
    let output = body()?;
    ctx.check()?;
    if !ctx.options.recording {
        return Ok((output, Pending::default()));
    }
    let empty = State::new();
    let local = state
        .get("runs")
        .and_then(|r| r.get(name))
        .and_then(|v| v.as_object())
        .unwrap_or(&empty);
    let mut scope = Scope::new(local, Some(state), ctx.clone());
    track(&mut scope, source);
    scope.set("value", crate::typed::encode(&output)?)?;
    Ok((output, scope.finish()))
}

impl<'a, I: 'a, O: Send + 'a> Chart<'a, I, Vec<O>> {
    /// Process the owned input once. The result vector follows input order.
    /// ```compile_fail
    /// use footprint_rs::Chart;
    /// let _=Chart::<usize>::new().map_items("bad",|i,x|Ok(i+x));
    /// ```
    pub fn map_items<T: Send + Serialize + 'a>(
        self,
        id: &str,
        work: impl Fn(usize, O) -> Result<T> + Send + Sync + 'a,
    ) -> Chart<'a, I, Vec<T>> {
        self.batch(id, work, |s, name, ctx, items| s.save(name, ctx, &items))
    }

    /// Pass the complete, ordered batch onward and record only its summary.
    ///
    /// Workers take ownership of each item. The chart thread borrows all
    /// results once after a successful batch, including an empty batch.
    /// Failed or unrecorded batches skip the projection. Only the summary
    /// can be replayed. Native results need neither Clone nor Serialize.
    ///
    /// ```compile_fail
    /// use footprint_rs::Chart;
    /// let _ = Chart::<Vec<u32>>::new().map_items_projected("read",
    ///     |_, x| Ok(x), |wrong: &[String]| wrong.len());
    /// ```
    pub fn map_items_projected<T: Send + 'a, P: Serialize>(
        self,
        id: &str,
        work: impl Fn(usize, O) -> Result<T> + Send + Sync + 'a,
        project: impl Fn(&[T]) -> P + Send + Sync + 'a,
    ) -> Chart<'a, I, Vec<T>> {
        self.batch(id, work, move |s, name, ctx, items| {
            s.save(name, ctx, &project(items))
        })
    }

    fn batch<T: Send + 'a>(
        self,
        id: &str,
        work: impl Fn(usize, O) -> Result<T> + Send + Sync + 'a,
        record: impl Fn(&mut Session<'_>, &str, Context, &[T]) -> Result<()> + Send + Sync + 'a,
    ) -> Chart<'a, I, Vec<T>> {
        let name = id.to_owned();
        self.append(Node::new(id, "parallelForEach"), move |s, values| {
            let ctx = s.next(&name)?;
            let output =
                crate::parallel::map_ordered(ctx.options.max_concurrency, values, |i, v| {
                    ctx.check()?;
                    let t = work(i, v)?;
                    ctx.check()?;
                    Ok(t)
                })?;
            ctx.check()?;
            if ctx.options.recording {
                record(s, &name, ctx, &output)?;
            }
            Ok(output)
        })
    }
}
