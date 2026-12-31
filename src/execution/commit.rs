use super::*;

impl Run {
    pub(crate) fn commit(
        &mut self,
        ctx: &Context,
        mut pending: crate::scope::Pending,
    ) -> Result<()> {
        ctx.refusal.check()?;
        for (id, r) in pending.children.drain(..) {
            self.attach_child(ctx, &id, r)?
        }
        let caught = pending.caught.take();
        pending.mirror_unrecorded(ctx)?;
        if let Some(bundle) = pending.apply(&mut self.state) {
            if !ctx.options.observers.is_empty() {
                ctx.emit(
                    crate::EventKind::Commit,
                    json!({"writes":bundle.trace,"tags":bundle.tags}),
                )
            }
            self.save_bundle(ctx, bundle)?
        }
        if let Some(caught) = caught {
            ctx.emit(
                crate::EventKind::Error,
                json!({"stage":caught.0,"caughtInto":caught.1}),
            );
        }
        Ok(())
    }
    pub(crate) fn save_bundle(&mut self, ctx: &Context, bundle: crate::Bundle) -> Result<()> {
        self.record.commit_log.push(bundle);
        let bundle = self.record.commit_log.last().expect("committed");
        ctx.publish(|| {
            if let Some(log) = &ctx.log {
                log.commit(bundle)?
            }
            if let Some(slot) = &ctx.progress {
                let mut progress = slot.lock().unwrap();
                progress.pending = None;
                if let Some(item) = &mut progress.item {
                    // Empty commits and phase markers carry no state changes.
                    // A nested batch emits them from a temporary, empty run.
                    if !bundle.trace.is_empty() {
                        item.state.clone_from(&self.state);
                    }
                    item.record.commit_log.push(bundle.clone());
                }
            }
            Ok(())
        })?
    }
    pub(crate) fn phase(&mut self, ctx: &Context, phase: crate::Phase) -> Result<()> {
        if ctx.options.recording {
            if !ctx.options.observers.is_empty() {
                ctx.emit(crate::EventKind::Commit, json!({"phase":phase,"writes":[]}))
            }
            self.save_bundle(
                ctx,
                crate::Bundle {
                    runtime_stage_id: ctx.id.clone(),
                    phase: Some(phase),
                    ..Default::default()
                },
            )?
        }
        Ok(())
    }
    pub(crate) fn invoke<T>(
        &mut self,
        ctx: &Context,
        action: impl FnOnce(&mut Scope<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut scope = Scope::new(&self.state, None, ctx.clone());
        ctx.check()?;
        let result = action(&mut scope)?;
        ctx.check()?;
        let pending = scope.finish();
        self.commit(ctx, pending)?;
        Ok(result)
    }
}
