# B05 · Fail-fast execution in Rust

[FootPrintJS PR 319](https://github.com/footprintjs/footPrint/pull/319) merged on 22 December 2026 UTC. The [paired regression](scripts/b05/check.mjs) compares the published 15.4.0 build and Foottrace 4.2.0 with the [Rust example](examples/fail_fast.rs). The broader shared suite keeps its original 15.3.0 pin.

## What a caller observes

| Event | `FailurePolicy::FailFast` | `FailurePolicy::BestEffort` |
| --- | --- | --- |
| A branch fails | The first reported failure stops the group. The executor retains its occurrence. | Other branches continue. |
| A sibling is blocked | The run can return before the callback returns. Earlier accepted writes survive. | The run waits for the callback. |
| A stopped callback wakes | A write returns `FailureKind::BranchStopped`. The engine rejects late publications and drops the callback result. | The callback can finish and commit. |
| A branch asks a question | A pause lets its siblings finish. A failure in the same fork discards the pending question. | The normal fork pause path remains available. |
| Join | Suppressed on failure. | Runs once after ordinary sibling errors. |

Use `Context::check()` in long computations and before external effects. A stopped attempt sees `Context::branch_stop()` while the run's own `Cancellation` remains independent. A nested stop stays within the inner group unless its error propagates. Rust defaults to fail-fast for `Flow::fork` and `select`. Choose `Options::reference_defaults()` for the JS default of best effort. Item fan-out takes an explicit policy and still does not support pausing.

## How settlement works

- [Dispatch](src/stop.rs) uses owned inputs, shared handlers and bounded OS workers. The queue lock orders admission and completion. The first failure seals the group. Each branch inherits its enclosing signal. Completed branches keep their own result.
- The [coordinator](src/parallel.rs) holds the latest accepted stage writes for interrupted branches. Copies use the normal delta and masking rules. A retry clears the abandoned attempt. A queued branch that never enters a stage leaves no commit. The failure snapshot retains the failing branch's partial writes.
- Publication permits cover the enclosing groups. Settlement drains already admitted observer, stream and sink calls. It closes open child logs before the parent. An item failure keeps the child prefixes and records the fan-out boundary without calling the output projection. The parent never accepts a later worker result.
- A borrowed `Chart::fork` remains scoped. Both callbacks must return before the borrowed data can be released. Use owned `Flow` stages when a blocked callback must not hold the caller.

## Costs and limits

Rust cannot safely kill arbitrary synchronous user code. An uncooperative callback can retain a thread and its inputs, and an external operation already sent can still finish. Set timeouts on I/O and make external actions idempotent. Synchronous observer, sink and stream handlers must return. Use bounded delivery when appropriate.

`Options::max_concurrency` limits each fan-out. The process also caps live owned fail-fast workers at 512, including callbacks still running after a stop. Exceeding this guard returns `FailureKind::Limit`. Checkpointing pending writes during fail-fast execution adds copying, particularly for large JSON values. Prefer references for large payloads.

## Reproducible checks

From the crate directory, with Rust and Node dependencies installed as in [the verification guide](PARITY.md#running-locally), run

```sh
cargo test --locked --test recovery failed_fork_is_settled_before_close
cargo test --locked --test fail_fast
node scripts/b05/check.mjs
node ../footprint-rust-parity/reproduce.mjs scripts/b05 --check
```

The [recovery regression](tests/recovery.rs) holds one callback until the caller has observed failure, then checks both branch orders, redaction, stream closure and log stability. The [additional tests](tests/fail_fast.rs) cover nested dynamic mounts, selectors, per-item work, queued jobs, pauses, retries, run cancellation and already completed branches. The paired check verifies both encodings with both policies, including replay through Foottrace.
