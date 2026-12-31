use super::*;

impl Flow {
    pub(crate) fn walk_child(
        &self,
        run: &mut Run,
        m: &mut Machine,
        prefix: &str,
        depth: usize,
    ) -> Result<()> {
        self.walk(run, m, prefix, depth)?;
        m.root.check()?;
        if m.paused.is_none()
            && let Some(schema) = &self.schema
        {
            crate::validate_schema(&schema.output, &Value::Object(run.state.clone()))?
        }
        Ok(())
    }
    pub(crate) fn walk(
        &self,
        run: &mut Run,
        m: &mut Machine,
        prefix: &str,
        depth: usize,
    ) -> Result<()> {
        if depth > m.root.options.max_depth {
            return Err(Error("subflow depth exceeded".into()));
        }
        m.branch_results = None;
        let mut pc = 0;
        let mut resume = None;
        let mut placement = None;
        let mut items = None;
        let mut waits = std::collections::VecDeque::new();
        if let Some(frame) = m.frames.pop_front() {
            pc = frame.pc;
            if !matches!(
                self.steps.get(pc),
                Some(
                    Step::Mount(..)
                        | Step::Pause(..)
                        | Step::Workload(..)
                        | Step::Stage(..)
                        | Step::Decide(..)
                        | Step::Fork(..)
                        | Step::Select(..)
                        | Step::Each(..)
                )
            ) {
                return Err(Error("invalid checkpoint position".into()));
            }
            *run = frame.run;
            frame.placements.restore(run)?;
            waits = frame.waits;
            items = frame.items;
            m.branch_results = frame.branch_results;
            placement = frame.placement;
            resume = Some(frame.address)
        }
        while let Some(step) = self.steps.get(pc) {
            m.root.check()?;
            // On resume, the frame already contains finished sibling results.
            if resume.is_none() {
                m.branch_results = None;
            }
            let settings = self.settings.get(&(pc + 1));
            let key = settings.and_then(|s| s.catch_into.as_deref());
            match step {
                Step::Stage(s) => {
                    if let Some(address) = resume.take() {
                        if address.split('#').next() != Some(format!("{prefix}{}", s.id).as_str()) {
                            return Err(Error("interrupt address mismatch".into()));
                        }
                        m.root
                            .at(&address)
                            .emit(crate::EventKind::Resume, Value::Null);
                        m.answers.push(
                            m.answer
                                .take()
                                .ok_or_else(|| Error("missing interrupt answer".into()))?,
                        );
                    }
                    let ctx = m.next(prefix, &s.id)?;
                    let (result, mut pending) =
                        s.prepare(&run.state, None, ctx.clone(), &m.answers);
                    result?;
                    let stop = pending.stop;
                    let question = pending.question.take();
                    if question.is_some() {
                        m.answers = std::mem::take(&mut pending.prior);
                    }
                    run.commit(&ctx, pending)?;
                    if let Some(data) = question {
                        ctx.emit(crate::EventKind::Pause, Value::Null);
                        m.pause(format!("{prefix}{}", s.id), data);
                        m.capture(pc, run, ctx.id);
                        return Ok(());
                    }
                    m.answers.clear();
                    if stop {
                        break;
                    }
                }
                Step::Decide(id, choose, branches, fallback) => {
                    let s = if let Some(address) = resume.take() {
                        m.answers.push(
                            m.answer
                                .take()
                                .ok_or_else(|| Error("missing decision answer".into()))?,
                        );
                        branches
                            .iter()
                            .find(|b| address.starts_with(&format!("{prefix}{}#", b.id)))
                            .ok_or_else(|| Error("unknown waiting branch".into()))?
                    } else {
                        let ctx = m.next(prefix, id)?;
                        let (choice, evidence) = run.invoke(&ctx, |scope| {
                            scope.resolving = true;
                            let choice = choose(scope)?;
                            Ok((choice, scope.decision.take()))
                        })?;
                        let s = branches
                            .iter()
                            .find(|s| s.id == choice)
                            .or_else(|| branches.iter().find(|s| Some(&s.id) == fallback.as_ref()))
                            .ok_or_else(|| Error(format!("unknown branch {choice} at {id}")))?;
                        let mut dispatch = json!({"selected":s.id});
                        let mut decision = evidence.unwrap_or_else(|| json!({}));
                        decision["chosen"] = json!(s.id);
                        if s.id != choice {
                            // A dynamic return can contain application data.
                            let returned = if ctx.hidden().is_empty() {
                                choice.chars().take(128).collect::<String>()
                            } else {
                                "REDACTED".into()
                            };
                            for event in [&mut decision, &mut dispatch] {
                                event["fellBack"] = json!(true);
                                event["returned"] = json!(returned);
                            }
                            decision.as_object_mut().unwrap().remove("defaultLabel");
                        } else if let Some(winner) =
                            decision["rules"].as_array().and_then(|rows| rows.last())
                            && winner["matched"] == true
                            && winner["branch"] == s.id
                        {
                            if let Some(label) = winner.get("label").cloned() {
                                decision["ruleLabel"] = label;
                            }
                            decision.as_object_mut().unwrap().remove("defaultLabel");
                        }
                        if decision.get("rules").is_some() || s.id != choice {
                            ctx.emit(crate::EventKind::Decision, decision);
                        }
                        ctx.emit(crate::EventKind::Branch, dispatch);
                        m.controls("decision", 1);
                        for other in branches.iter().filter(|b| b.id != s.id) {
                            other.skipped(&ctx, false)
                        }
                        s
                    };
                    let ctx = m.next(prefix, &s.id)?;
                    if !m.answers.is_empty() {
                        ctx.emit(crate::EventKind::Resume, Value::Null)
                    }
                    let (result, mut pending) =
                        s.prepare(&run.state, None, ctx.clone(), &m.answers);
                    result?;
                    let stop = pending.stop;
                    let question = pending.question.take();
                    if question.is_some() {
                        m.answers = std::mem::take(&mut pending.prior);
                    }
                    run.commit(&ctx, pending)?;
                    if let Some(data) = question {
                        ctx.emit(crate::EventKind::Pause, Value::Null);
                        m.pause(format!("{prefix}{}", s.id), data);
                        m.capture(pc, run, ctx.id);
                        return Ok(());
                    }
                    m.answers.clear();
                    if stop {
                        break;
                    }
                    if let Some(target) = &s.loop_target {
                        m.back_edge(prefix, target)?;
                        pc = self.steps[..=pc]
                            .iter()
                            .position(|n| n.id() == Some(target))
                            .ok_or_else(|| Error("branch loop target missing".into()))?;
                        continue;
                    }
                }
                Step::Select(id, choose, branches, policy) => {
                    let selected = if resume.take().is_some() {
                        waits
                            .iter()
                            .map(|w: &crate::execution::BranchWait| w.name.clone())
                            .collect()
                    } else {
                        let ctx = m.next(prefix, id)?;
                        let selected = run.invoke(&ctx, choose)?;
                        ctx.emit(crate::EventKind::Branches, json!(selected));
                        m.controls(
                            "selection",
                            branches.iter().filter(|b| selected.contains(&b.id)).count(),
                        );
                        for other in branches.iter().filter(|b| !selected.contains(&b.id)) {
                            other.skipped(&ctx, true)
                        }
                        selected
                    };
                    run.fork(
                        m,
                        prefix,
                        branches
                            .iter()
                            .filter(|s| selected.contains(&s.id))
                            .collect(),
                        policy.unwrap_or(m.root.options.failure_policy),
                        std::mem::take(&mut waits),
                        pc,
                    )?;
                    if m.paused.is_some() {
                        return Ok(());
                    }
                }
                Step::Fork(branches, policy) => {
                    resume.take();
                    run.fork(
                        m,
                        prefix,
                        branches.iter().collect(),
                        policy.unwrap_or(m.root.options.failure_policy),
                        std::mem::take(&mut waits),
                        pc,
                    )?;
                    if m.paused.is_some() {
                        return Ok(());
                    }
                }
                Step::Loop(id, target, until) => {
                    let ctx = m.next(prefix, id)?;
                    let done = run.invoke(&ctx, until)?;
                    ctx.emit(
                        crate::EventKind::Loop,
                        json!({"target":target,"repeat":!done}),
                    );
                    if !done {
                        m.back_edge(prefix, target)?;
                        pc = self.steps[..pc]
                            .iter()
                            .position(|s| s.id() == Some(target))
                            .ok_or_else(|| Error("loop target missing".into()))?;
                        continue;
                    }
                }
                Step::Workload(id, work) => {
                    let answer = if let Some(address) = resume.take() {
                        if address.split('#').next() != Some(format!("{prefix}{id}").as_str()) {
                            return Err(Error("workload address mismatch".into()));
                        }
                        m.root
                            .at(&address)
                            .emit(crate::EventKind::Resume, Value::Null);
                        Some(
                            m.answer
                                .take()
                                .ok_or_else(|| Error("missing workload acknowledgement".into()))?,
                        )
                    } else {
                        None
                    };
                    let ctx = m.next(prefix, id)?;
                    if let Some(progress) = work.advance(run, &ctx, answer)? {
                        ctx.emit(crate::EventKind::Pause, Value::Null);
                        m.pause(format!("{prefix}{id}"), progress);
                        m.capture(pc, run, ctx.id);
                        return Ok(());
                    }
                }
                Step::Pause(id, ask, continue_with) => {
                    let ctx = m.next(prefix, id)?;
                    if resume.take().is_some() {
                        let answer = m
                            .answer
                            .take()
                            .ok_or_else(|| Error("missing resume input".into()))?;
                        ctx.emit(crate::EventKind::Resume, Value::Null);
                        run.invoke(&ctx, |s| continue_with(s, &answer.answer))?;
                    } else if let Some(data) = run.invoke(&ctx, ask)? {
                        ctx.emit(crate::EventKind::Pause, Value::Null);
                        m.pause(format!("{prefix}{id}"), data);
                        m.capture(pc, run, ctx.id);
                        return Ok(());
                    }
                }
                Step::Mount(id, child, mapping) => {
                    let loading = resume.take();
                    let ctx = if let Some(addr) = &loading {
                        m.root.at(addr)
                    } else {
                        m.next(prefix, id)?
                    };
                    m.current.clone_from(&ctx.id);
                    let mounted = (|| -> Result<()> {
                        let mut parent = Scope::new(&run.state, None, ctx.clone());
                        let lazy;
                        let flow = match child {
                            Child::Ready(flow) => flow,
                            Child::Dynamic(resolve) => {
                                lazy = resolve(&mut parent).map_err(|e| e.at_callback(&ctx))?;
                                lazy.validate()?;
                                ctx.emit(
                                    crate::EventKind::Structure,
                                    json!({"nodes":lazy.nodes()}),
                                );
                                &lazy
                            }
                            Child::Lazy(resolve) => {
                                lazy = resolve(&ctx).map_err(|e| e.at_callback(&ctx))?;
                                lazy.validate()?;
                                &lazy
                            }
                        };
                        let mut inner = Run::default();
                        let mut child_context = m.root.child(&ctx.id);
                        let mut legacy_merges = Vec::new();
                        let inputs = if let Some(saved) = placement.take() {
                            if !flow.matches_checkpoint_shape(&saved.shape) {
                                return Err(Error("child implementation changed".into()));
                            }
                            parent.reads = saved.reads;
                            parent.read_attempts = saved.attempts;
                            legacy_merges = saved.legacy_merges;
                            parent.pending = saved.pending.restored();
                            saved.seed
                        } else {
                            let mut seed =
                                Scope::new(&inner.state, None, child_context.at(&ctx.id));
                            mapping.seed(&mut parent, &mut seed)?;
                            let seed = seed.finish();
                            if let Some(bundle) = seed.apply(&mut inner.state)
                                && !bundle.trace.is_empty()
                            {
                                if !child_context.options.observers.is_empty() {
                                    child_context.at(&ctx.id).emit(
                                        crate::EventKind::Commit,
                                        json!({"writes":bundle.trace,"seed":true}),
                                    );
                                }
                                inner.record.commit_log.push(bundle)
                            }
                            inner.state.clone()
                        };
                        child_context.bind(flow, inputs.clone())?;
                        if !ctx.options.observers.is_empty() {
                            ctx.emit(
                                crate::EventKind::Mount,
                                json!({"id":id,"resuming":loading.is_some()}),
                            );
                        }
                        if ctx.options.capture.handoffs && !ctx.options.observers.is_empty() {
                            ctx.emit(crate::EventKind::Handoff,json!({"direction":"in","child":ctx.id,"mapping":mapping.describe(),"reads":parent.reads,"keys":inputs.keys().collect::<Vec<_>>()}))
                        }
                        if let Some(log) = &child_context.log {
                            log.open(&inner.record.initial_state, Some(id))?;
                            let initial = if loading.is_some() {
                                &m.frames
                                    .front()
                                    .ok_or_else(|| Error("missing child checkpoint".into()))?
                                    .run
                                    .record
                            } else {
                                &inner.record
                            };
                            for b in &initial.commit_log {
                                log.commit(b)?
                            }
                        }
                        let outer = std::mem::replace(&mut m.root, child_context);
                        let result =
                            flow.walk_child(&mut inner, m, &format!("{prefix}{id}/"), depth + 1);
                        let child_context = std::mem::replace(&mut m.root, outer);
                        if let Some(log) = &child_context.log {
                            log.close(if result.is_err() {
                                "failed"
                            } else if m.paused.is_some() {
                                "paused"
                            } else {
                                "ok"
                            })?
                        }
                        if let Err(error) = result {
                            inner.placement = Some(ctx.id.clone());
                            run.attach_child(&ctx, id, inner)?;
                            return Err(error);
                        }
                        if m.paused.is_some() {
                            let saved = crate::execution::Placement {
                                seed: inputs,
                                reads: parent.reads,
                                attempts: parent.read_attempts,
                                pending: parent.pending,
                                legacy_merges,
                                shape: flow.checkpoint_shape(),
                            };
                            m.capture(pc, run, ctx.id.clone());
                            m.paused
                                .as_mut()
                                .unwrap()
                                .frames_mut()
                                .front_mut()
                                .unwrap()
                                .placement = Some(saved);
                            return Ok(());
                        }
                        ctx.check()?;
                        m.current.clone_from(&ctx.id);
                        let table = m.branch_results.take();
                        parent.guard_pending_merges(&legacy_merges);
                        parent.clear_caught(key)?;
                        inner.placement = Some(ctx.id.clone());
                        if let Err(error) =
                            mapping.apply(id, &inner.state, table.as_ref(), &mut parent)
                        {
                            run.attach_child(&ctx, id, inner)?;
                            return Err(error);
                        }
                        ctx.refusal.check()?;
                        let mut pending = parent.finish();
                        if !legacy_merges.is_empty() {
                            crate::execution::finish_legacy_merges(
                                &run.record,
                                &mut pending,
                                &legacy_merges,
                            )?;
                        }
                        if ctx.options.capture.handoffs && !ctx.options.observers.is_empty() {
                            ctx.emit(crate::EventKind::Handoff,json!({"direction":"out","child":ctx.id,"mapping":mapping.describe(),"writes":pending.bundle.as_ref().map(|b|b.trace.iter().map(|t|&t.path).collect::<Vec<_>>())}))
                        }
                        if mapping.require_commit
                            && pending.bundle.as_ref().is_none_or(|b| b.trace.is_empty())
                        {
                            return Err(Error(format!("no recorded settlement for {id}")));
                        }
                        run.attach_child(&ctx, id, inner)?;
                        run.commit(&ctx, pending)?;
                        run.phase(&ctx, Phase::Exit)
                    })();
                    if let Err(error) = mounted {
                        run.boundary_failure(&ctx, m, key, error)?;
                    }
                    if m.paused.is_some() {
                        return Ok(());
                    }
                }
                Step::Each(id, source, into, max, build, policy) => {
                    let ctx = match resume.take() {
                        Some(address) if items.is_some() => m.root.at(&address),
                        Some(_) => return Err(Error("missing item checkpoint".into())),
                        None => m.next(prefix, id)?,
                    };
                    let result = (|| -> Result<()> {
                        let mut scope = Scope::new(&run.state, None, ctx.clone());
                        let (mut batch, jobs) = if let Some(mut batch) = items.take() {
                            let i = batch
                                .next()
                                .ok_or_else(|| Error("no waiting item".into()))?;
                            if batch.policy != *policy || i >= batch.len || batch.len > *max {
                                return Err(Error("item policy or index changed".into()));
                            }
                            // During suspension the source is immutable. Resolve just the
                            // requested input without observing the whole array again.
                            let mut parts = source.split('.');
                            let item = scope
                                .peek(parts.next().unwrap())
                                .and_then(|v| crate::scope::descend(v, parts))
                                .and_then(|v| v.get(i))
                                .ok_or_else(|| Error("missing item input".into()))?;
                            let flow = build(item, i).map_err(|e| e.at_callback(&ctx))?;
                            let item = item.clone();
                            scope.reads = std::mem::take(&mut batch.reads);
                            (*batch, vec![(i, format!("{id}~{i}"), flow, item)])
                        } else {
                            let inputs = scope
                                .read(source)?
                                .as_array()
                                .ok_or_else(|| Error(format!("{source} must be an array")))?;
                            if inputs.len() > *max {
                                ctx.emit(
                                    crate::EventKind::Truncated,
                                    json!({"total":inputs.len(),"kept":max}),
                                );
                            }
                            let jobs = inputs
                                .iter()
                                .take(*max)
                                .enumerate()
                                .map(|(i, item)| {
                                    Ok((
                                        i,
                                        format!("{id}~{i}"),
                                        build(item, i).map_err(|e| e.at_callback(&ctx))?,
                                        item.clone(),
                                    ))
                                })
                                .collect::<Result<Vec<_>>>()?;
                            (
                                crate::parallel::ItemBatch::new(
                                    jobs.len(),
                                    run.record.commit_log.len(),
                                    *policy,
                                ),
                                jobs,
                            )
                        };
                        let mut fan = Run::default();
                        let result = fan.fanout(
                            m,
                            prefix,
                            jobs,
                            &mut batch,
                            depth,
                            settings.and_then(|s| s.limit),
                        );
                        run.record.commit_log.extend(fan.record.commit_log);
                        // Finish the source borrow before transferring completed children.
                        if let Err(error) = result {
                            let pending = scope.finish();
                            for (name, child) in fan.children {
                                run.attach_child(&ctx, &name, child)?;
                            }
                            if error.origin().is_none()
                                && *policy == FailurePolicy::FailFast
                                && ctx.check().is_ok()
                            {
                                run.commit(&ctx, pending)?;
                            }
                            return Err(error);
                        }
                        if batch.next().is_some() {
                            batch.reads = scope.reads;
                            for (name, child) in fan.children {
                                run.attach_child(&ctx, &name, child)?;
                            }
                            batch.suspend(m, pc, run, ctx.id.clone());
                            return Ok(());
                        }
                        // Project exactly once, after all answers are in. A completed
                        // item can live in this leg or in an earlier saved frame.
                        let mut output = Vec::with_capacity(batch.len);
                        for i in 0..batch.len {
                            ctx.check()?;
                            if batch.failed.contains(&i) {
                                output.push(Value::Null);
                                continue;
                            }
                            let name = format!("{id}~{i}");
                            let child = fan
                                .children
                                .get(&name)
                                .or_else(|| run.children.get(&name))
                                .ok_or_else(|| Error(format!("missing item result {name}")))?;
                            output.push(match self.projections.get(id) {
                                Some(project) => {
                                    project(i, &child.state).map_err(|e| e.at_callback(&ctx))?
                                }
                                None => Value::Object(child.state.clone()),
                            });
                        }
                        scope.clear_caught(key)?;
                        scope.set(into, Value::Array(output))?;
                        let mut pending = scope.finish();
                        if batch.began_at < run.record.commit_log.len()
                            && let Some(b) = &mut pending.bundle
                        {
                            b.began_at = Some(batch.began_at);
                        }
                        for (name, child) in fan.children {
                            run.attach_child(&ctx, &name, child)?
                        }
                        run.commit(&ctx, pending)
                    })();
                    if let Err(error) = result {
                        run.boundary_failure(&ctx, m, key, error)?;
                    }
                    if m.paused.is_some() {
                        return Ok(());
                    }
                }
            }
            pc += 1
        }
        Ok(())
    }
}
