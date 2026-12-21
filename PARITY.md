# Rust verification and limits

[Crate guide](README.md) · [63-task evidence](../footprint-rust-parity/coverage.md) · [FootPrintJS findings](../footprint-rust-parity/footprintjs-findings.md) · [Stop-signal plan](FORK-STOP.md)

**Tested locally.** Rust `4087a77` (crate 0.2.0, unpublished), shared cases `5d53643`, FootPrintJS 15.3.0 and Foottrace 4.2.0. macOS 26.7.3 arm64, Rust 1.100.1 and Node 24.21.0. Runtime dependencies are Serde and serde_json. The allocation probe uses a development dependency. Node runs the optional reference comparisons.

## What ran

| Evidence | Observed result |
| --- | --- |
| [Local gate](scripts/check.mjs) | Formatting and Clippy with warnings denied passed. **118 Rust checks each in debug and release**, including documentation and compile-fail examples. Zero ignored tests. 13 JS runner checks passed with zero skips. |
| [Pin](scripts/reference.mjs) | 15 JS entry points and 206 value exports by entry point, plus option defaults, type declaration digests and fixture inputs. Zod declarations are checked statically. |
| [Common records](scripts/verify.mjs) | Rust 9/9 through the verifier and Foottrace replay. Swift at `292bb35` separately rechecked 9/9. |
| [Live comparisons](scripts/parity.mjs) | 23/23 scoped workflows, three standalone decisions and a typed record replay. These cases select matching policies. |
| [Independent scenarios](scripts/scenarios.mjs) | 10 of 11 scenarios agree. Default fork failure differs. Three arithmetic inputs exercise both Chart and Flow, including Foottrace causal and last-writer queries. Inline and worker observers, live approval and restored approval are exercised. |
| [Capture profiles](scripts/profiles.mjs) | 72 combinations of full, summary or disabled read and write observation, two commit encodings, two attribution settings and two nested-path settings. The driver compares the recorded subset, prefix states and readback. |
| [Boundaries](scripts/boundaries.mjs) and [storage](tests/storage.rs) | JS and Rust entries read in both directions. Nested and repeated placements, pause legs, sink errors, incomplete records, modified writes and early joins are covered. Four JS helper limitations remain explicitly unavailable. |
| [Generated cases](scripts/generated.mjs) | Seeds 1–256 passed. Three malformed charts rejected. Twelve approvals, twelve masked failures and twelve nested forks with a join passed. The twelve terminal-fork variants expose JS-04. |
| [Stress](scripts/stress.mjs) | 20 consecutive rounds across recovery, edges, observability and storage. A hang or failure stops the run. |
| [Independent JS probe](../footprint-rust-parity/reproduce.mjs) | Exit 1 on the pinned build. JS-01 and JS-03 reproduced. All six JS-02 modes passed. JS-04 is reported for clarification. |

Counts overlap. The test gate checks the named supported cases and expected differences. A green run cannot establish full equivalence. The [task ledger](../footprint-rust-parity/coverage.md) lists 17 verified tasks, 44 native implementations or host decisions, and two partial tasks. B05 awaits the merged fork change. G05 needs execution on additional platforms and toolchains.

## Running locally

Install a Rust toolchain with edition 2024, rustfmt and Clippy. Use Node 22 or newer with npm. From this directory, keep the shared cases next to the crate or point `FOOTPRINT_SPEC` at them. The first two commands prepare the two dependency caches. Verification uses the installed packages.

```sh
cargo fetch --locked
npm --prefix "${FOOTPRINT_SPEC:-../footprint-spec}/runners/typescript" ci --ignore-scripts
node scripts/check.mjs
node scripts/stress.mjs
CASES=256 node scripts/generated.mjs
cargo run --release --locked --example inspection
```

For Rust-only checks, run `cargo test --locked` and `cargo test --locked --release`. The [standalone reference probe](../footprint-rust-parity/reproduce.mjs) is deliberately outside the green gate. Its exit status tells whether the JS defects remain.

```sh
node ../footprint-rust-parity/reproduce.mjs --check
```

Leave the reference lock and fixtures pinned for comparisons. For a newer npm release, install the requested version and compatible Foottrace into a separate temporary project and pass the directory containing its package.json as the first argument to the same probe.

## Choosing an API

| Need | Native path | Limits |
| --- | --- | --- |
| Borrowed data, typed stages and heavy computation | `Chart<I, O>`, projections, retry, async stages, branch, fork, select_many, map_items, streaming, repeat_until and subchart | Stage output types are checked at compile time. Use Flow for stateful pause, dynamic graphs and checkpoint resume. |
| State, decisions and child execution | `Flow`, `Stage`, `Scope`, `Mapping`, `Registry` and `Executor` | Use explicit paths and reads. A mounted child ending in a fork maps from the child's state in Rust. Add an explicit join for a portable mapper input. |
| Profiles | `Options::default()` records delta values and per-write read prefixes, summarizes observations, counts visits, uses local branch names and propagates fork failures | `Options::reference_defaults()` uses full values, no per-write prefixes, full read/write retention, backward-edge limits, qualified branch names and best effort. For reporting sink errors use `Delivery::new(sink, OnError::Report, Flush::Auto, 0)`. |
| Storage and analysis | `StoredRecord`, `IndexedSink`, `Witness`, `Executor::inspect`, summary and narrative views | Use explicit delete operations for portable JSON. `from_js_full` interprets missing payloads as deletes for trusted full JS logs. A partial capture cannot establish causal completeness. |
| Reliability | `Retry`, `FailureKind`, `Trial`, `Wait`, `reconciled_call`, `ChildSession` and detached handles | Cancellation is cooperative. A blocking callback may outlast a timeout. Worker limits are per fan-out. The provider must durably reconcile external effects. |

## Important differences

- **Questions.** The [matcher](src/questions.rs) follows [PR 314](https://github.com/footprintjs/footPrint/pull/314). A stable string ID has priority over the JSON payload. On re-entry, the waiting question takes the fresh answer. A previously reached question can retrieve its own reply before that happens. Every subsequent call pauses. An unmatched named question cannot take another answer. A changing unnamed prompt may use the pending reply once without retaining an ambiguous match. Use stable IDs when the identity matters.
- **Checkpoints.** Private version 2 saves question and answer pairs. A v1 checkpoint with earlier positional answers is refused. Re-supply runtime resources and use the same inputs, policies, limits and implementation revision. Increase `Options::revision` when callbacks change. A host must claim a saved wait atomically across processes. There is no JS checkpoint interchange.
- **Mapping.** [PR 315](https://github.com/footprintjs/footPrint/pull/315) clarified the depth rule. A top-level list follows `ArrayMerge`, a direct field list always appends and a deeper list replaces. A nested object receives a shallow merge. Normal state merge is separate.
- **Forks.** The current Rust fail-fast path waits for workers, propagates the failure and suppresses the join. The [planned signal](FORK-STOP.md) is deferred until the JS change merges. Best effort runs every admitted branch. Sibling commits can arrive in either order.
- **Pause support.** The JS helper names four unavailable cases. Direct 15.3.0 probes saw failed lazy and per-item resume, a branch answer at the root and different error containment after resume. Rust can restore lazy children and several waiting siblings without rerunning finished ones. A lazy resolver runs again and must preserve shape. Its saved mapper seed is reused. Item fan-out rejects pauses. A synchronous `Scope::mount` inside a branch cannot suspend a nested child. Use `Flow::subflow_with` for a resumable mount.
- **Privacy.** Mask paths, aliases and derived values before exporting a recorded view. A raw callback, checkpoint or live state can contain private data. Arbitrary aliases or free text require explicit handling. For exported values use JSON-safe numbers and stable references to application-owned objects.

## Local measurements

[Both implementations](scripts/measure.mjs) seed the integers 0 through 511, append 512 and sum to 131328. The [Rust driver](examples/measure.rs) checks the same result. Each mode runs in its own process with 50 warm-ups and 500 measured executions. Times exclude final record serialization. JS includes executor construction. These are measurements of these two applications on one machine. Runtime initialization, implementation choices, background load and different record metadata limit generalization.

| Engine | Recording | Median µs | p95 µs | Runs/s | JSON bytes | Peak process RSS bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Rust | Off | 7.667 | 8.167 | 116,774 | 0 | 2,588,672 |
| Rust | Full | 10.375 | 29.584 | 74,639 | 4,191 | 2,703,360 |
| Rust | Delta | 9.375 | 23.209 | 83,758 | 2,256 | 2,670,592 |
| JS | Full | 621.458 | 1,223.792 | 1,431 | 4,409 | 196,214,784 |
| JS | Delta | 476.625 | 1,106.375 | 1,705 | 2,474 | 196,886,528 |

Peak RSS includes each process and its runtime. JS recording-off was not measured. The separate [allocation probe](examples/allocations.rs) averaged 100 Rust runs per mode. Off used 85 allocations and 53,303 bytes, full used 103 and 90,284 bytes, and delta used 102 and 73,868 bytes. Each averaged one reallocation. These totals describe allocation traffic. No JS allocation count was collected.

The [recording benchmark](benches/recording.rs) alternates order and reports the median of 11 batches after warm-up. Each timing cell shows recording off and on in nanoseconds. The comparison column preserves the numbers previously recorded at `1b17425`.

| Workload | Earlier off / on | Current off / on | Record bytes |
| --- | ---: | ---: | ---: |
| Typed chart, three stages | 1,958 / 4,902 | 1,977 / 4,164 | 393 |
| Typed chart, borrowed 1 MiB | 1,131 / 2,339 | 1,240 / 2,161 | 193 |
| Scope, three scalars | 3,402 / 4,719 | 4,262 / 5,290 | 367 |
| Scope, inline 1 MiB | 24,051 / 53,452 | 23,327 / 48,985 | 1,048,714 |
| Scope, artifact reference | 1,735 / 2,098 | 1,954 / 2,403 | 175 |

The scalar and reference paths were slower than the earlier sample. The typed recording cases were faster. Construction, final JSON serialization and storage are excluded. The borrowed benchmark records only an ID and length. The [inspection example](examples/inspection.rs) scans the data.

```sh
cargo bench --locked --bench recording
cargo run --locked --release --example allocations
cargo build --locked --release --example measure
for mode in off full delta; do /usr/bin/time -l target/release/examples/measure "$mode"; done
for mode in full delta; do /usr/bin/time -l node scripts/measure.mjs "$mode"; done
```

The memory commands use macOS `time -l` and Cargo's default target directory. Adjust the binary location if `CARGO_TARGET_DIR` is set.
