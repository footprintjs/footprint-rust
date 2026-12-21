# FootPrint for Rust

Build a flowchart from ordinary Rust functions. The compiler checks the values
moving between stages. A run returns the final Rust value and a Foottrace record
that can be replayed independently.

This is a local, unpublished crate. The runtime uses the standard library,
Serde and serde_json. JavaScript is used only in the optional comparison tests.

## Start with a typed chart

```rust
use footprint_rs::{Chart, Result};

fn main() -> Result<()> {
    let limit = 100;
    let chart = Chart::<Vec<u32>>::new()
        .then_projected("load", Ok, |xs| xs.len())
        .fork(
            ("count", |xs| Ok(xs.len())),
            ("sum", |xs| Ok(xs.iter().copied().sum::<u32>())),
        )
        .then("mean", |(count, sum)| Ok(sum.checked_div(count as u32)))
        .branch(
            "route",
            |mean| mean.is_some_and(|x| x > limit),
            ("review", |_| Ok("review")),
            ("accept", |_| Ok("accept")),
        );

    let result = chart.run(vec![90, 120, 150])?;
    assert_eq!(result.output, "review");
    assert_eq!(result.run.record.replay()?, result.run.state);
    assert_eq!(result.run.state["load"], 3);
    Ok(())
}
```

The vector moves into the chart. Both branches borrow it concurrently and the
join receives a `(usize, u32)` tuple in declaration order. The record contains the
length, both results, the mean and the outcome. Its sibling commits can arrive
in either order. The [inspection example](examples/inspection.rs) passes a borrowed
1 MiB slice and returns an application enum. It needs no input clone or decoder.

```sh
cargo run --locked --example inspection
```

| Operation | Rust behavior |
| --- | --- |
| `then` | Consume the previous output and return a new type through `Result`. |
| `then_projected` | Pass the native output along and save only a chosen representation. |
| `fork` | Borrow one input in two scoped branches and join their different output types. |
| `branch` | Choose one arm using a predicate. Both arms return the same type. |
| `retry` | Borrow the input again on each attempt, with a deadline and attempt number. |
| `repeat_until` | Move each result into the next pass until the predicate succeeds. |
| `pipe` and `subchart` | Compose charts in one record or give a child its own record. |
| `then_async` | Await a future on the current stage worker with cancellation checks. |

Stage names identify fields in the record. They must be unique in a chart
and use ASCII letters, digits, hyphens or underscores. `runs` is reserved
for fork results. The typed chart accepts closures that borrow local data.
When `Options::recording` is false, the typed chart skips serialization
and the projection callback. Use `Execution::output` for the result.

## Work with named state and durable pauses

Use `Flow` when stages need several named inputs, changes to shared state,
a dynamic set of branches, streaming or checkpoints. It uses the same runtime
for stage IDs, limits, record storage and replay. Declare a `Key<T>` for each
field you want the compiler to check.

```rust
use footprint_rs::{Checkpoint, Flow, Key, Options, Outcome, Result};
use serde_json::json;

fn main() -> Result<()> {
    const TOTAL: Key<u64> = Key::new("total");
    const APPROVED: Key<bool> = Key::new("approved");

    let chart = Flow::new()
        .stage("quote", |s| s.put(TOTAL, 120))
        .pausable(
            "approval",
            |s| Ok(Some(json!({"amount": s.value(TOTAL)?}))),
            |s, answer| s.put(APPROVED, answer == true),
        );

    let Outcome::Paused(checkpoint) = chart.start(Options::default())? else {
        unreachable!()
    };
    let saved = checkpoint.save()?;
    let run = chart.resume(Checkpoint::load(&saved)?, json!(true), Options::default())?
        .complete()?;
    assert!(run.value(APPROVED)?);
    Ok(())
}
```

- `Scope::value`, `put`, `edit` and `remove` work with typed keys. Dotted reads
  can traverse objects and arrays. Writes use a root key. The lower-level
  `set`, `merge`, `append` and `delete` produce distinct write verbs.
- `Options::with_resource` shares native resources by concrete type. The
  [typed scope example](examples/typed.rs) borrows the same allocation in two
  branches. Resources stay outside records and checkpoints. Supply them again
  after a restart and keep a stable ID when the bytes must remain retrievable.
- `pausable` separates the initial work from the resume handler.
  `Scope::interrupt(...)?` re-enters a sequential stage from the beginning.
  Keep the work preceding an interrupt idempotent.
- `fork` and `select` propagate a branch error by default. All started workers
  finish before the caller regains control. To continue after an ordinary
  sibling error, choose `FailurePolicy::BestEffort` explicitly. This can
  retain partial writes from the failing sibling.
- `flow.executor(options)` retains the latest failure or pause and a typed
  event journal. Use `WorkerObserver::drain` to wait for queued observations.

## Inspect a run

Use `record.after(n)` for state after the first n commits, `last_writer` for
the latest exact path, and `explain` for a conservative history of related
writes. A stage's recorded reads include the keys it read before a write.
They can include incidental reads and omit values captured by closures.
Use the journal for branch decisions and skipped writer declarations.

Serialize `run.record` for Foottrace and `run.children[id].record` for each
child. The surrounding Rust envelopes and checkpoints are application data.
Live state, raw stream tokens, application outputs, and saved checkpoints can
contain private values. Mask sensitive fields before a run and review any
export. Only resume trusted checkpoints with the same chart, inputs and
resources.

## Build and verify

Use a recent stable Rust toolchain supporting edition 2024. This revision was
tested with Rust 1.100.1. Keep `footprint-spec` as a sibling or set
`FOOTPRINT_SPEC` to its absolute path. All nine shared fixtures stay there.

```sh
cargo test --locked
cargo test --locked --release
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo bench --locked --bench recording
```

The live comparisons also need Node.js 22 or later and npm.

```sh
npm --prefix "${FOOTPRINT_SPEC:-../footprint-spec}/runners/typescript" ci --ignore-scripts
npm --prefix "${FOOTPRINT_SPEC:-../footprint-spec}/runners/typescript" test
node scripts/verify.mjs
node scripts/parity.mjs
```

See [coverage and limits](PARITY.md) for the tested behaviors and benchmark.
The [original nine-case trial](RESULTS.md) covers the earlier 0.1 version.
