# Fail-fast fork cancellation plan

**Pending the merged FootPrintJS change for JS-03.** This is design work only. The current native implementation joins admitted workers before returning an error. A blocking callback can therefore keep a run open. The [existing regression](tests/recovery.rs) checks both sibling orders and requires a final closed log with no subsequent writes.

## Proposed ownership

1. Give each fork a stop signal owned by the coordinator. Combine it with parent cancellation and deadlines. Each branch gets a child context. A nested failure must stop only the affected group unless its error propagates to the parent.
2. Deliver completions to the coordinator as they arrive. The first failing branch in fail-fast mode closes admission and signals its siblings. Check before dequeuing, before running another stage, before starting a nested child or retry and before accepting an effect. Preserve the original failing occurrence.
3. Serialize publication at the coordinator. Seal the group and reject later commits, stream tokens, sink writes and observer events from stopped branches. Decide which failed or already finished writes belong in the snapshot after checking the merged reference. Close the log exactly once. The join stage must stay suppressed.
4. Keep best effort unchanged. Every admitted branch can finish, committed results remain visible and the join runs after completion.

## Rust lifetime constraint

A signal alone cannot release a scoped thread borrowing parent state. Leaving the thread scope waits for that thread. For an owned Flow, evaluate an owned worker path with immutable shared inputs, owned handlers and a channel for staged results. On cancellation, close its ability to publish, return the failure, and track outstanding workers against a bounded executor capacity. Do not repeatedly spawn replacements for blocked threads. Require timeouts for external calls. Consider process isolation for a hard stop of non-cooperative computation.

A typed Chart can borrow application data. Keep scoped borrowing safe. Use cooperative checks or an explicitly owned path for early return. Never let a borrowed worker outlive its input. An operation already sent to a service still needs idempotency or reconciliation.

## Acceptance checks after merge

- Keep `failed_fork_is_settled_before_close` as a regression. Reconcile its expectation for a later sibling write only once the merged contract determines the cutoff.
- Hold one sibling behind a gate. Fail another. Assert that an owned run returns before the gate is released, no queued stage starts, and no late commit, emit, stream token or sink entry appears after release. Always release the gate in test cleanup.
- Reverse the order, test two failures, nested groups, a queued third worker and external cancellation. Compare the exact visible prefix and failure identity against the merged JS build with both full and delta encoding.
- Repeat with best effort. Confirm every branch completes, the join executes once and Foottrace accepts the closed log.
- Keep [the pinned JS probe](../footprint-rust-parity/reproduce.mjs) independent of Rust. A reported JS failure on 15.3.0 is expected.
