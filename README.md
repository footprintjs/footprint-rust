# FootPrint for Rust

A local experiment in writing native Rust flowcharts that produce JSON records for
Foottrace. It passed all nine shared cases in the [first trial](RESULTS.md).
The library runs Rust closures and uses scoped threads for forks.
Only the test adapter reads the shared chart format.

## Write a flow

```rust
use footprint_rs::Flow;

fn main() -> footprint_rs::Result<()> {
    let chart = Flow::new()
        .stage("load", |s| s.set("units", 2))
        .stage("double", |s| {
            let n = s.integer("units")?;
            s.set("total", 2 * n)
        });

    let run = chart.run()?;
    assert_eq!(run.state["total"], 4);
    assert_eq!(run.record.commit_log[1].trace[0].read_keys, ["units"]);
    Ok(())
}
```

The full [compute example](examples/compute.rs) splits a 1 MiB buffer across two
workers, combines their totals, and prints the state and record. Run it from
this directory using Rust with the 2024 edition and Cargo.

```sh
cargo run --locked --example compute
```

The application owns the bytes. Each worker looks up a shared buffer using
the recorded artifact ID. Replay restores the reference and recorded results.
Recomputing the sum requires the original buffer.

## Run the tests

Keep `footprint-spec` beside this repository or point `FOOTPRINT_SPEC` to
its absolute path. The tested revision is `e4575e3cc64d1848ef5d2e7dcda8a6c06ba9e754`.
The test files stay in that checkout.

```sh
cargo test --locked
cargo bench --locked --bench recording
```

The [Rust tests](tests/shared.rs) compare final state, read keys, write verbs,
payloads, runtime IDs, continuations and child logs. Each case also runs with
recording disabled to check for changes in the final state.

For an independent replay check, use Node.js 22 or later and npm.

```sh
npm --prefix "${FOOTPRINT_SPEC:-../footprint-spec}/runners/typescript" ci --ignore-scripts
node scripts/verify.mjs
```

The [verification script](scripts/verify.mjs) sends only each chart array
to the [Rust executable](examples/chart.rs). It gives the output and the original
fixture to the existing TypeScript verifier. That verifier compares the records
and replays them in their original order using Foottrace. Node.js is only needed
for this independent check.

## Execution model

- Each stage reads its pending changes before committed state. The stage commits
  after its closure succeeds. `set`, `merge`, `append` and `delete` preserve the
  distinction between an absent key and a JSON null.
- A decider returns the chosen branch ID. The fixture adapter applies ordered
  threshold rules with a fallback. A loop checks its predicate after the body.
  The default budget is 10,000 stage visits across the run, including children.
- A fork assigns IDs before starting workers. Each branch can read the parent
  and writes under `runs.<branch>`. The log follows completion order and each
  branch gets a repeat phase. The next stage runs after all workers succeed.
- A subflow maps named inputs into its own state, runs with its own record, and
  maps selected outputs back to the parent. Mapping pairs are (destination, source).
- Serialize `run.record` for the root Foottrace reader. Each `run.children[id].record`
  is separately replayable. The surrounding run object is a convenience for tests.

## Scope of this experiment

The cases cover a subset of FootPrintJS. Reads are explicit and each write
records the root keys read so far in the stage. That list alone cannot prove
that the write depended on every read. Values are JSON. Use integers within
JavaScript's safe range for cross-language replay. Array-valued merge patches,
repeated mounts of one child, retries, pause and resume, redaction, detailed
predicate evidence and narrative rendering are outside this trial.

Forks use one OS thread per branch. A branch error fails the run and prevents
the join. A failed run returns an error without a partial record. Keep external
side effects and sensitive data out of this experimental runner. Publishing
is disabled in Cargo.toml.
