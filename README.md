# FootPrint for Rust

Build a flowchart from ordinary Rust functions. The compiler checks the values
moving between stages. A run returns the final Rust value and a Foottrace record
that can be replayed independently.

Add the Git dependency to Cargo.toml to use this release.

```toml
[dependencies]
footprint-rs = { git = "https://github.com/footprintjs/footprint-rust", tag = "v0.3.0" }
```

Registry publication is disabled.
The runtime uses the standard library, Serde and serde_json. JavaScript is used only in the optional comparison tests.

See [verification results and limits](PARITY.md).
The published JS build is a reference for observable behavior. The Rust API
uses owned values, borrowed data, closures, scoped workers and typed results.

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
| `then_recover` | Borrow the input for a typed calculation and handle a domain error once. |
| `map_items_projected` | Move items through bounded workers and record one summary of the ordered results. |
| `then_projected` | Pass the native output along and save only a chosen representation. |
| `fork` | Borrow one input in two scoped branches and join their different output types. |
| `branch` | Choose one arm using a predicate. Both arms return the same type. |
| `retry` | Borrow the input again on each attempt, with a deadline and attempt number. |
| `repeat_until` | Move each result into the next pass until the predicate succeeds. |
| `select_many` and `map_items` | Process selected branches or owned items on bounded scoped workers and return a vector in input order. |
| `streaming` | Emit tokens and return a typed result. |
| `pipe` and `subchart` | Compose charts in one record or give a child its own record. |
| `then_async` | Await a future on the current stage worker with cancellation checks. |

Stage names identify fields in the record. They must be unique in a chart
and use ASCII letters, digits, hyphens or underscores. `runs` is reserved
for fork results. The typed chart accepts closures that borrow local data.
When `Options::recording` is false, the typed chart skips serialization
and the projection callback. Use `Execution::output` for the result.

### Large batches and typed errors

A batch takes ownership of its input vector. Workers borrow separate output
slots, so a late worker cannot change the order of results. The application
can carry native buffers through the chart while recording only a small score.
The [image example](examples/tile_records.rs) keeps the original pixel
buffers in memory. Replaying the projected record recovers the scores.
Keep the original images or stable references if you need them later.

```rust
use footprint_rs::{Chart, Error, Result};

struct Image(Vec<u8>);
enum Problem { Empty, Review(usize) }

fn main() -> Result<()> {
    let chart = Chart::<Vec<Image>>::new()
        .map_items_projected(
            "detect",
            |_, image| {
                let count = image.0.iter().filter(|&&p| p >= 128).count();
                Ok((count, image))
            },
            |items| items.iter().map(|(count, _)| *count).collect::<Vec<_>>(),
        )
        .then_recover(
            "score",
            |items| match items.first() {
                None => Err(Problem::Empty),
                Some((0, _)) => Err(Problem::Review(0)),
                Some((count, _)) => Ok(*count),
            },
            |items, problem| match problem {
                Problem::Review(i) => {
                    let pixels = &items[i].1.0;
                    Ok(pixels.iter().filter(|&&p| p > 0).count())
                }
                Problem::Empty => Err(Error("no images".into())),
            },
        );

    let result = chart.run(vec![Image(vec![0, 1, 2])])?;
    assert_eq!(result.output, 2);
    assert_eq!(result.run.state["detect"][0], 0);
    assert_eq!(result.run.record.replay()?, result.run.state);
    Ok(())
}
```

The projection runs once on the chart thread after the batch succeeds,
including an empty batch. Turning recording off skips the projection.
The application keeps the original results in both modes.

The scoring function borrows its input and returns a Rust `Result<T, E>`.
Its fallback borrows the same input and receives the owned error. A domain
error can be a plain enum with no Serde or error-trait implementation.
Its type must be `'static`, so use owned data for error details. For a
direct `RunError`, the same application, declared and throttled errors
qualify as for `Flow::catch_error`. Propagate other engine errors directly.
Cancellation, deadlines and sink errors stop execution. The record
contains only the final score. Return an enum if a caller needs to know
whether the fallback ran.

Run the same computation with four workers on generated data. The
[benchmark notes](PARITY.md) describe what
each example includes.

```sh
cargo run --release --locked --example tile_batch -- plain 64 65536
cargo run --release --locked --example tile_batch -- delta 64 65536
cargo run --release --locked --example tile_batch -- flow 64 65536
cargo run --release --locked --example tile_records -- projected delta
```

### Pause after a typed computation

The [image review example](examples/image_review.rs) scores 1,000 images
in a [mounted child](examples/support/review.rs), then asks for approval
in a separate parent stage. A typed `Chart` borrows slices of the host's
buffer. Four scoped workers return flags. Only the number processed and
the number needing review pass back to the parent.

The application owns immutable version IDs and storage. Persist the
checkpoint string exactly as returned. On restart supply that string,
the same dataset and encoding, and a boolean answer. The example only
reopens catalog metadata. A mismatch fails before the approval is applied.
Use trusted saves. The toy catalog assumes IDs are immutable and cannot
detect bytes replaced under the same ID.

~~~sh
echo '{"dataset":"mixed","encoding":"delta"}' | cargo run --locked --example image_review
node scripts/composition.mjs
cargo run --locked --release --example review_time
cargo run --locked --release --example review_alloc
~~~

The Node check starts fresh Rust processes for both answers. It requires
the locked sibling runner described below. It compares both engines and
uses Foottrace to read the parent, its `score` child and that child's
`chartRecord`. The last is a separate typed record stored as a child field.
Its stage IDs are local. The example explicitly passes the concurrency
limit, cancellation token, remaining timeout and recording settings.
The inner execution has its own stage budget, observers and storage.
Only counts are projected. A summary cannot reconstruct individual flags.

This supports a clean pause after the work finishes. A crash during
scoring or duplicate delivery of a saved approval requires separate
application handling.

### Choose how much work to save at a time

The opt-in `strategy` module applies to a named range of work. Ordinary
stages keep their existing behavior. An application supplies an immutable
dataset version and a count. The same callback can receive the whole range
or one group at a time. When a group finishes, the host saves the checkpoint
and returns its progress payload to continue. Human questions belong in a
separate step.

```rust
use footprint_rs::{Flow, Options, Outcome, Result};
use footprint_rs::strategy::{CheckpointStore, Execution, MemoryStore, WorkloadInfo};

fn main() -> Result<()> {
    let mut data = WorkloadInfo::new("images-v1", 1_000);
    data.bytes_per_item = Some(16_384);
    data.max_replay = Some(250);
    let flow = Flow::new()
        .execution(Execution::auto().batch_threshold(1_000)
            .batch_size(250).max_memory_mb(64))
        .workload("score", data, |s, range| {
            // Read and process this slice from the host's versioned source.
            s.set("processed", range.end)
        })?;

    let mut store = MemoryStore::default();
    let mut leg = flow.start(Options::default())?;
    while let Outcome::Paused(point) = leg {
        assert_eq!(point.paused_stage_id, "score");
        store.save(&point)?;
        let saved = store.load()?.unwrap();
        leg = flow.resume(saved, point.pause_data, Options::default())?;
    }
    assert_eq!(leg.complete()?.state["processed"], 1_000);
    Ok(())
}
```

`strategy::Execution` configures a workload. The existing top-level
`Execution<T>` still represents a typed chart result.

The trial defaults choose direct up through 1,000 inexpensive items when
they fit. More items, an expensive flag, a tight replay bound or a tight
estimated size select groups of up to 250. A single group needs no
intermediate save. A known per-item byte bound enables a 64 MiB target.
An explicit budget requires the estimate. The estimate covers the active
input window. A caller holding an entire image collection still owns it.
Read only the selected range to reduce peak memory.

Use `Execution::direct()` or `Execution::batched(100)` to force a plan.
Explicit memory and replay bounds still apply. `Execution::custom` accepts
a strategy or closure. Register a custom plan's matching versioned
`ExecutionAdapter` with `.adapter(...)`. Its callback must run exactly once
on success. The [consumer tests](tests/phase_p.rs) show these options.
Call `config.select(&data)` to preview a plan. Selection runs when building
a stage, so keep the strategy deterministic. Inspect the saved choice in
the stage's node details.

Use `FileStore::new(path)` for a single trusted checkpoint slot on disk or
implement `CheckpointStore` for a different host. Give each run a separate
location. A failed save must stop advancement. On restart, rebuild the flow,
load the last verified save and acknowledge that exact progress. A changed
plan, dataset version or count fails validation before restored work starts.
For example, auto and forced grouping can resume one another when both
selected the same size. Keep source versions immutable and bump the workflow
revision when the processing code changes.

Each group is one stage visit and counts against run limits. The last group
continues directly to the next stage. The host decides when to retire the
last save and how to prevent duplicate answers. Recovery may repeat a group
that ran before publication, so handle external effects separately.
See the [image example](examples/strategy.rs) and its
[fresh-process test](scripts/strategy.mjs).

Worker count and save frequency are independent choices. For example, a
single range can use four scoped threads, and a recovery group can run on
the calling thread. The [workload benchmark](examples/workloads.rs) and
[small controls](tests/phase_q.rs) compare both choices. Run the controls
with `cargo test --locked --test phase_q`. The local experiment samples
only pure work. Never run a payment, upload or other side effect twice to
estimate its cost. Keep the selected range size for the whole run.

The [worker pool experiment](examples/pools.rs) compares scoped threads
with four reusable workers on identical ranges. The [consumer](examples/support/pool.rs)
shares immutable rows through `Arc`. Each worker returns counts, and only
the stage writes the complete result. Dropping the host closes the queues
and joins the workers. Run `cargo test --locked --test phase_r` for the
[recovery and failure controls](tests/phase_r.rs). The experiment assumes
bounded, independent work. A stuck callback can block its caller and
shutdown. The pool is private to the example.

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
- A merge copies an incoming list unchanged when the old value is missing
  or is not a list. An empty list clears the field. Otherwise, merging two
  lists keeps the first occurrence of each primitive and all occurrences of
  objects and lists. An object patch on a list starts with the numbered
  fields of that list. Append still keeps duplicates.
- `Options::with_resource` shares native resources by concrete type. The
  [typed scope example](examples/typed.rs) borrows the same allocation in two
  branches. Resources stay outside records and checkpoints. Supply them again
  after a restart and keep a stable ID when the bytes must remain retrievable.
- `pausable` separates the initial work from the resume handler.
  `Scope::interrupt(...)?` re-enters the waiting stage from the beginning.
  On re-entry, the waiting question gets the new answer. Earlier questions
  can retrieve their own answers until the new answer is taken. The next
  question then pauses. Use a stable string `id` in the question object when
  prompts repeat or change. A named prompt cannot take another prompt's answer.
  A fork or selector offers waiting branches in declaration order.
  Keep the work preceding an interrupt idempotent.
- `Flow::fork` and `select` default to `FailurePolicy::FailFast`. The first
  failure stops the group, keeps earlier writes and suppresses the join.
  The same policy is available on `parallel_for_each`. A blocked stage
  may continue outside the run. Its next write fails with
  `FailureKind::BranchStopped`. Poll `Context::check()` in long operations.
  `FailurePolicy::BestEffort` lets every branch finish before joining.
  Borrowing `Chart` callbacks stay scoped and must return before their
  borrowed input can be released.
- `flow.executor(options)` retains the latest failure or pause and a typed
  event journal. Use `WorkerObserver::drain` to wait for queued observations.

## Choose execution and recording settings

`Options::default()` counts stage visits and records deltas with read prefixes.
`Options::reference_defaults()` counts backward edges, qualifies branch keys
with their child path, keeps full read/write observations and commit values,
disables per-write read attribution and uses best effort for forks. A plain
sink propagates errors. For the JS default reporting policy wrap it with
`Delivery::new(sink, OnError::Report, Flush::Auto, 0)` and inspect its stats.

A `Mapping` can use field pairs or host callbacks. Field pairs are
`(destination, source)`. Arrays concatenate by default. Select
`ArrayMerge::Replace` for top-level replacement. A direct list field of a mapped
object always appends. A deeper list replaces the old list. An object one
level below the returned object gets a shallow merge. `Mapping::settled()`
requires a recorded parent change before continuation. `dynamic_subflow`
resolves a native child graph at runtime. A branch can call `Scope::mount`
to run a child synchronously. Use a sequential mount for a pausable child.
A child ending in a fork or selector gives the output mapper a table of
qualified branch IDs, including an empty table for no selection. Each result
has `id` and `isError`. A failed best-effort branch also has an empty JSON
`result` object. A field pair naming a missing table entry removes its
destination. Add a final sequential stage to map from child state instead.
The full child state remains available through `run.children`.

### Limit workers and recover from errors

`parallel_for_each` caps the number of items admitted. Chain `.concurrency(2)`
to run up to two items at a time. The run's lower limit still applies. Each
nested batch has its own workers. The factory builds each admitted chart in
advance, so put work that has side effects inside a stage.

The example loads a scoring chart only when it is needed. The second item
fails. The batch stops, the next stage reads the saved error, and replay
shows which item failed.

```rust
use footprint_rs::{Error, FailurePolicy, Flow, Mapping, Result};
use serde_json::json;

fn main() -> Result<()> {
    let flow = Flow::new()
        .stage("load", |s| s.set("scores", json!([8, -1, 9])))
        .parallel_for_each("check", "scores", "results", 3, FailurePolicy::FailFast, |_, _| {
            Ok(Flow::new().lazy_subflow_async(
                "score",
                || async {
                    Ok(Flow::new().stage("validate", |s| {
                        let value = s.integer("input")?;
                        if value < 0 {
                            return Err(Error("negative score".into()));
                        }
                        s.set("value", value)
                    }))
                },
                Mapping::fields(&[("input", "item")], &[("value", "value")]),
            ))
        })
        .concurrency(2)
        .catch_error("problem")
        .stage("finish", |s| {
            let accepted = s.peek("problem").is_none();
            s.set("accepted", accepted)
        });

    let run = flow.run()?;
    assert_eq!(run.state["accepted"], false);
    assert_eq!(run.state["problem"]["stageId"], "check~1/score/validate");
    assert_eq!(run.state["problem"]["caughtBy"], "check");
    assert_eq!(run.record.replay()?, run.state);
    Ok(())
}
```

Use `catch_error` on a stage, a single-choice arm, a mount or a batch. A
stage keeps its final attempt's writes and the error together. A later success
clears only its own error. Pick a separate top-level error key. Pauses,
cancellation, deadlines and storage failures still propagate. Best-effort
batches already handle individual failures and leave null slots.

A lazy resolver is called again on resume and must produce the same graph.
It runs on the current worker. A pending future must yield so the worker
can observe cancellation and deadlines. Mappers remain synchronous.

### Refuse an answer and keep the same question open

A reply for another order should leave this order waiting. A negative decision
for the right order can complete the review. Validate the reply before writing
state, sending notifications or making any other external change.

```rust
use footprint_rs::{FailureKind, Flow, Options, Outcome, Result};
use serde_json::json;

fn main() -> Result<()> {
    let flow = Flow::new().stage("review", |s| {
        let answer = s.interrupt(json!({"id": "order-43"}))?;
        if answer["order"] != 43 {
            return Err(s.refuse_answer("wrong_order"));
        }
        s.set("approved", answer["approved"].clone())
    });
    let mut executor = flow.executor(Options::default());
    let Outcome::Paused(wait) = executor.run()? else { unreachable!() };
    let error = executor.resume(wait, json!({"order": 17, "approved": true})).unwrap_err();
    assert_eq!(error.kind(), FailureKind::AnswerRefused);

    let same_wait = executor.checkpoint().unwrap().clone();
    let run = executor.resume(same_wait, json!({"order": 43, "approved": false}))?.complete()?;
    assert_eq!(run.state["approved"], false);
    Ok(())
}
```

The first refusal during a resume wins, even if a callback discards its error.
It skips automatic retries, recovery, the join and further questions. Workers
already executing may finish. Best effort still handles ordinary branch errors.
A call during an initial run returns an ordinary application error.
Use a short reason that is safe to show callers. External effects cannot be
undone. Earlier questions and completed siblings stay settled in the saved wait.

An executor keeps the original checkpoint on refusal. A separate
`ChildSession` keeps its wait handle. Check for the retained wait before
retrying. A storage error closing the run is a failure. If you use
`Flow::resume` directly, keep a copy of the checkpoint or call
`resume_saved` again with the original trusted bytes.

### Resume a batch

An item flow can use `pausable` or `interrupt`. Use `Flow::start` and
`Flow::resume` as in the approval example. The first leg lets admitted items
finish or reach a question. A failure under fail-fast stops the batch.
`Checkpoint::paused_stage_id` identifies the question, for example
`each~7/review`. The lowest waiting index receives the next answer. If it asks
again, its next question comes before the next item.

Only the item receiving an answer is rebuilt from its original input and
index. Keep the factory deterministic and free of external effects. A stage
using `interrupt` re-enters from its beginning. Earlier stages and completed
siblings stay settled. `item_output` runs in input order once all waits settle.
It skips failed items under best effort, which keep a JSON null slot. The
parent receives one output array. A saved batch includes the completed
children and all remaining continuations. For large inputs, keep bulk data
outside the checkpoint and pass stable resource IDs.

The [batch example](examples/item_recovery.rs) handles one invocation at a
time. The [restart test](scripts/items.mjs) sends the checkpoint to a new
process for each of three approvals among 1,000 items. Run it with
`node scripts/items.mjs` after installing the comparison dependencies.

For repeated saves, keep a `Vec<u8>` and call `checkpoint.save_into(&mut buffer)?`.
This replaces the previous bytes and reuses capacity. When the application
already knows the answer, `flow.resume_saved(&buffer, answer, options)?`
decodes and verifies once. Use `Checkpoint::load` to inspect the question
first. The existing `resume` rechecks fields that callers can change.

Checkpoints with suspended item batches use private version 3. The portable
record format is unchanged. Ordinary checkpoints still use version 2 for
question and answer pairs. A version 1
checkpoint is accepted only if it has no earlier positional answers.
Set `Options::revision` to your application’s implementation version and
change it when callback behavior changes. Restore checkpoints with the same
input, policies and limits. Provide resources, environment, observers and
deadlines again. A checksum catches accidental changes. Use trusted storage
and enforce exclusive ownership when moving a checkpoint between processes.
`ChildSession` checks the implementation name, occurrence and wait revision.
The host must atomically claim a saved wait if multiple processes could resume it.

### Upgrading saved runs

Upgrade the readers before the writers. A checkpoint now stores explicit
operations when a pending parent edit sets JSON null or deletes a field.
Older saves can recover that distinction from their write trace. If that
trace is absent, loading stops with an `ambiguous legacy checkpoint edit`
error. Return to an earlier unambiguous save or use the original in-memory
run if it is still available. The missing distinction cannot be recovered
from the saved bytes alone.

Long sequences use ordered arrays inside the private checkpoint. Public
`to_spec()` and `graph()` still return linked descriptions. Older readers
can reject the new pending edits or chart layout. The reader still limits
JSON nesting for application data and nested structures. This change does
not recover an older file that already exceeds that limit. See the
[recovery tests](tests/checkpoint_recovery.rs) for examples.

Use a stable per-operation key with `reconciled_call`. A confirmed absence
permits a retry. A completed or uncertain send blocks another send with that
key, including after a saved restart. Save the receipt before pausing, or put
the action in a separate stage. The provider remains responsible for durable
idempotency across independent runs. Deadlines are cooperative. Poll
`Context::check` during long CPU work and configure timeouts on blocking I/O.

## Inspect a run

When a decider returns an unknown branch ID, its decision event identifies
the actual default path with `fellBack` and a bounded `returned` value.
A rule that explicitly selects a valid default branch retains its label.

Use `executor.journal.witness().absent_reads(&run.record, "join#3")?` to
inspect unsuccessful lookups for a recorded occurrence. Use its own run's
record. A present JSON null counts as a value. Missing or withheld evidence
can produce `None`. This query uses captured reads, separate from per-write
read prefixes. It can also point to values under a fork namespace.

For a single run, `Witness::controls("inc#5")` returns the decision, selector
or loop edges that led directly to that occurrence. The same query works on
a deserialized witness. Check `quality()` before interpreting an empty result.
Use `writer_at` with an event sequence cutoff for declared or skipped writes.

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

Use `Executor::inspect` or `Run::recorded_snapshot` for recorded views.
`Run::snapshot` includes live application state. Mask selectors can be exact
keys, dotted suffixes or segment globs such as `profile.*.phone`. Explicit
field mappings propagate marks. Host callbacks must label new sensitive values
and avoid embedding them in free text. `Witness::quality` reports missing
or reduced evidence. `Window` bounds retained events, and `WorkerObserver`
can block, sample or discard the oldest queued event. Check its statistics
and call `drain_timeout` before treating a snapshot as final.

`StoredRecord::read` reads JSON Lines with explicit file and entry byte limits.
Inspect `unread`, each log’s `gaps` and `complete()` before serving results.
`StoredRecord::published` requires all logs to be complete. For a trusted
JS full-mode log, `from_js_full` interprets a missing set payload as a deleted
value. The Rust writer always emits an explicit delete.

## Build and verify

Rust 1.88 or later is required. The [native matrix](PARITY.md#g05-native-matrix)
passed with Rust 1.88.0 and 1.100.1 on Linux x86-64, Windows x86-64 MSVC
and macOS arm64 on the linked earlier revision. The nine shared cases ship
in `tests/cases` so the native tests can run from a standalone checkout.
Set `FOOTPRINT_SPEC` to check those fixtures against the upstream cases.
A missing file or a difference fails the test.

```sh
cargo test --locked
cargo test --locked --release
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo bench --locked --bench recording
```

The live comparisons also need Node.js 22 or later and npm. Point
`FOOTPRINT_SPEC` at the [shared contract](https://github.com/footprintjs/footprint-spec)
or keep it at `../footprint-spec`. The reference uses tag `v1.0.0` and manifest SHA-256
`be30853ed43ab35f5ad6a7874949c08ecfd2e5845110bbc455a8fb5e6f3e986b`. Its lockfile installs FootPrintJS 17.0.1 and
Foottrace 4.6.3. The reference check verifies the package versions, exports,
data files and manifest digest before comparing results.

```sh
npm --prefix "${FOOTPRINT_SPEC:-../footprint-spec}/runners/typescript" ci --ignore-scripts
npm --prefix "${FOOTPRINT_SPEC:-../footprint-spec}/runners/typescript" test
cargo fetch --locked
node scripts/check.mjs
node scripts/stress.mjs
```

To check both engines and both readers against the same cases, run this from a
clean Rust revision with the same spec checkout and an external output path.

```sh
node "${FOOTPRINT_SPEC:-../footprint-spec}/runners/typescript/run.mjs" "$PWD" /path/to/results
```

See [coverage and limits](PARITY.md) for the tested behaviors and benchmark.
The [original nine-case trial](RESULTS.md) covers the earlier 0.1 version.

## License

Available under the [MIT license](LICENSE).

## Migration from 0.2.0

Resume a trusted checkpoint with the same application revision, flow and options.
Keep the original file. The engine checks its integrity before resuming and
does the conversion in memory. New saves mark the merge rules in their private
settings. Use the new engine to resume them. The public record format stays
the same.

For example, 0.2.0 stored `[1,2]` when merging `[1,1,2]` into a missing
field. A resumed run now records that earlier result as a set with the same
stage ID and read keys. Compatible merges keep their patches. A later
overwrite cannot erase the earlier result from replay. An old operation that
produced no recorded change remains absent. Edits made after resume use the
current rules.

When restoring an older list, Rust checks the original writes and masks
under both versions of the merge rules. Set and append keep duplicates.
A later merge can move a hidden item even if the recorded and live lists
have the same length. The reader checks visible values before continuing.

When restoring a pending parent edit, the engine masks the original patch
before it removes duplicates. A hidden item can change position in the live
list. The record retains the earlier masked result. Further writes and full
observations protect moved positions as well as the original paths. This
can hide additional values when a position is reused. An older checkpoint
made with recording off has no list history. On restore, observations then
apply a positional mask at every index. For example, `items.2.price` becomes
`items.*.price`. The application still sees the original values.

Checkpoints contain private application state. Keep them in trusted
storage. Upgrading cannot change records or events exported earlier.

The unpublished array-merge draft wrote no version marker either. The engine
uses the saved values to identify those rules when possible. If both versions
could have produced the same save, it uses **0.2.0 history**. Finish runs from
that draft on the draft if their earlier history matters. If the evidence
conflicts, resume on the original engine. Keep that engine available for
standalone records already exported without a checkpoint.
