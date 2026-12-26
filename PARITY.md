# Rust verification and limits

[Crate guide](README.md) · [63-task evidence](../footprint-rust-parity/coverage.md) · [FootPrintJS findings](../footprint-rust-parity/footprintjs-findings.md) · [Fail-fast behavior](FORK-STOP.md)

## Current comparison

The [reference lock](scripts/reference-lock.json) checks FootPrintJS 17.0.0,
Foottrace 4.6.3 and the 1.0.0-rc.2 shared contract. See the
[reproduction steps](README.md#build-and-verify). Each of four optional
cases checks the live executor and a fresh process after every pause. They
cover a lazy child, parallel items with distinct answers, branch isolation and
a deliberate error after resume under best effort. The direct H04 checks
also exercise ordinary failure and fail-fast. The JS testing helper runs all
four paths with both live and restored executors.

[Answer refusal](README.md#refuse-an-answer-and-keep-the-same-question-open)
uses a scoped Rust error and a wait owned by the caller or executor. The
[comparison](scripts/refusal.mjs) checks replies of false, null and true after
a refusal in an ordinary step, a fork, a selector, a retrying step with
recovery, a lazy child and an item batch. Rust starts a new process for each
leg. JavaScript uses a fresh executor and a JSON save. [Native tests](tests/answer_refusal.rs)
also check live waits, storage failures and concurrent refusals. These are
library comparisons outside the shared contract.

**Earlier matrix versions.** Rust `6c8bdec` (crate 0.2.0, unpublished), [shared cases](https://github.com/footprintjs/footprint-spec) `eabddfb`, FootPrintJS 16.0.0, Foottrace 4.3.1 and Node 24.21.0. The runtime uses Serde and serde_json. The allocation probe uses a development dependency. Node runs the optional reference comparisons.

## G05 native matrix

All six [private G05 jobs](https://github.com/footprintjs/footprint-rs-g05/actions/runs/51751353637) passed on the [source snapshot](https://github.com/footprintjs/footprint-rs-g05/commit/5b2caf21afd61a2a9e8dc6c0d325e235f1c24f89). The snapshot matched all 153 expected paths, modes and Git blob IDs. Each job passed 240 Rust checks in debug and 240 in release, 20 stress rounds, nine shared replays, 23 live comparisons, 256 generated cases and 24 FootPrintJS 16 controls. Every host ran the compact write, replay validation, allocation and child resume checks in both builds. The timing comparison ran only on the local Mac. [Saved jobs](../footprint-rust-parity/s/platforms.json) · [Previous Phase R run](../footprint-rust-parity/r/platforms.json)

| Runner | Native Rust host | Rust 1.88.0 | Rust 1.100.1 |
| --- | --- | --- | --- |
| Ubuntu 24.04 | `x86_64-unknown-linux-gnu` | [Passed](https://github.com/footprintjs/footprint-rs-g05/actions/runs/51751353637/job/159984800310) | [Passed](https://github.com/footprintjs/footprint-rs-g05/actions/runs/51751353637/job/159984800206) |
| Windows Server 2025 | `x86_64-pc-windows-msvc` | [Passed](https://github.com/footprintjs/footprint-rs-g05/actions/runs/51751353637/job/159984800826) | [Passed](https://github.com/footprintjs/footprint-rs-g05/actions/runs/51751353637/job/159984800320) |
| macOS 15 | `aarch64-apple-darwin` | [Passed](https://github.com/footprintjs/footprint-rs-g05/actions/runs/51751353637/job/159984800159) | [Passed](https://github.com/footprintjs/footprint-rs-g05/actions/runs/51751353637/job/159984799966) |

Rust 1.100.1 also passed on a local Apple Silicon Mac running macOS 26.7.3. The [earlier negative controls](../footprint-rust-parity/g05-0fb8ced.json) rejected a deliberately incorrect host and compiler version. Rust 1.88 is the declared minimum. The matrix tests two exact releases. Other targets and intermediate releases remain unverified.

The [workflow](scripts/g05.yml) runs in a dedicated private repository on pushes to its main branch or manual dispatch. It checks a source-only snapshot, with no automatic sync from the development repositories. Its jobs install the locked dependencies, verify the native host and toolchain, then run the checks below with 256 generated cases and 20 stress rounds. Logs, the result summary and any reduced failing cases are retained as job artifacts for 14 days.

## Phase S · Recording and checkpoints

Native Rust now keeps one edit inline, reserves smaller write lists, copies only the changed tail of eligible arrays and validates simple histories without rebuilding discarded state. In ten local recorded combinations, median allocated bytes fell 35.21% for complete runs and 19.15% for saved resumes. Eight-field stages took 4–6% longer. No public API, data format or defaults changed.

[Measurements against the previous build and plain Rust](../footprint-rust-parity/s/README.md) · [All cases](../footprint-rust-parity/s/RESULTS.md) · [Cross-version resumes](../footprint-rust-parity/s/exchange.log) · [Open checkpoint issues](../footprint-rust-parity/s/FINDINGS.md)

### Checkpoint repairs after Phase S

The [regressions](tests/checkpoint_recovery.rs) cover pending nulls, deletions, mixed values, multiple pauses, 1,024 sequential stages, a nested child, a suspended batch and altered checkpoint data. Three [legacy saves](tests/checkpoint_fixtures) came from the original `bc88b1e` writer. The new reader can restore the recorded edits and the earlier linked chart. It rejects an ambiguous unrecorded edit before resuming. See [upgrade guidance](README.md#upgrading-saved-runs). The measurements above refer to the earlier Phase S build.

## Phase R · Reusable worker experiment

The [private example](examples/pools.rs) compares four reusable workers with the existing scoped threads and the same computation in plain Rust. All 25,344 timed results matched the independent counts. A warm pool beat the four fresh threads in 4 of the 16 automatic cases on the local Mac. Only two of those wins repeated in every session. The equivalent controls exceeded the noise threshold, so the experiment supports retaining the existing implementation. No library behavior or public API changed.

[Measurements and limits](../footprint-rust-parity/r/README.md) · [All timings](../footprint-rust-parity/r/RESULTS.md) · [JS chart reuse](../footprint-rust-parity/r/FOOTPRINTJS.md)

## Phase Q · Worker count and save frequency

The [native experiment](examples/workloads.rs) compares the same computation in plain Rust and in Flow. The [small checks](tests/phase_q.rs) run on every target. On one Mac, a single worker suited the cheap image rows. Four workers helped the large document scan. Changing grouping based on recent timings increased the number of saves. The proposed automatic rule missed its worst-case requirement, with large variation even between equivalent plans. Retain the existing defaults and preserve the selected group size through resume.

[Measurements](../footprint-rust-parity/q/README.md) · [Timing controls](../footprint-rust-parity/q/CONTROLS.md) · [JS and shared test recommendations](../footprint-rust-parity/q/JS-AND-SHARED.md)

## Phase P · Select range execution

[Consumer guide](README.md#choose-how-much-work-to-save-at-a-time) · [Policy and store checks](tests/phase_p.rs) · [Process restarts](scripts/strategy.mjs) · [Measurements and limitations](../footprint-rust-parity/p/README.md)

The new strategy is opt-in. A named workload processes either the whole range or successive groups, using the same native callback. The host can choose the selector, adapter and checkpoint store. The plan is part of the existing chart identity. Incompatible choices fail before resumed work. The thresholds are provisional. An input byte budget estimates the active slice and cannot constrain all memory held by a process.

On the local Mac, [forced exits](../footprint-rust-parity/p/recovery/runs.json) after 537 completed scores repeated 37 with the 250-item replay bound and 537 with direct execution. In a separate on-demand test, median peak resident memory fell from 18.09 to 6.98 MiB. Grouped execution took longer on the cheap scoring example. These measurements apply to this workload and machine.

## Phase O · Pause after a typed computation

The [workflow example](examples/image_review.rs) uses only existing Rust calls. The mounted child borrows a host buffer for the typed chart. Its two counts go to the parent. The chart record remains inside the child. The [restart and replay checks](tests/phase_o.rs) also cover cancellation, deadlines, failures and a replaced dataset. [Test evidence](../footprint-rust-parity/o/native/README.md) · [Measurements against plain Rust](../footprint-rust-parity/o/native/tables.md)

In [eight file-based restarts](../footprint-rust-parity/o/native/restart.json) 1,000 input tiles produced 503 flags. Approval and rejection matched direct runs without rescoring. Recorded saves stayed near 3.3 KB at both sizes. The typed record has its own stage IDs. The host owns version integrity, durable storage and handling of duplicate approvals. Recovery during scoring was outside this experiment.

## Phase N · Typed batches

[Measurements and decisions](../footprint-rust-parity/n/README.md) · [Application checks](tests/phase_n.rs) · [Image example](examples/tile_records.rs)

Typed batches give each worker an exclusive slot for its output. The 1,024-item test without recording allocated 18,264 bytes versus 185,176 previously. The local timing ranges were too wide to support a speed claim. The separate worker reuse experiment missed the adoption threshold. The approved [public methods](../footprint-rust-parity/n/public/README.md) use the same ordered workers and share the existing recovery policy for direct engine errors. [Application tests](tests/typed_api.rs) check buffer identity, recovery and propagation of cancellation, deadlines and storage failures. See the [updated benchmark](../footprint-rust-parity/n/public/measurements.md).

## Phase M · FootPrintJS 16

[Public API checks](../footprint-rust-parity/m16/public/README.md) · [Application tests](tests/phase_m.rs) · [Published-package controls](scripts/v16.mjs)

An uncaught mapper failure now leaves an empty entry at the mount. It cannot publish partial output or start the next step. A completed child stays available for inspection. A mapper cannot ask a question. Queued items acquire their input, emit their handoff and start their time budget when a worker starts them.

Three builder operations are available to callers. See the [working example](README.md#limit-workers-and-recover-from-errors). Both `Flow` and `Stage` support `catch_error`, including a selected single-choice arm. Batch limits and lazy resolution belong to `Flow`.

| Operation | What the tests establish |
| --- | --- |
| `catch_error("problem")` | Retain the final attempt's writes and the error together. The step that kept it can clear it on a later successful pass. The record distinguishes the failing child from the recovering mount. Ordinary stages, single-choice branches, mounted children and batches are covered. |
| `concurrency(2)` | Limit active item handlers independently of the maximum item count. The lower of the per-batch and run limits applies. Preserve input order and stop queued work after a fail-fast failure. |
| `lazy_subflow_async(...)` | Poll a Rust future only on entry. Cancellation and deadlines interrupt a pending future. Resume resolves the child again and checks its shape. |

Read the [JS recommendations and measurements](../footprint-rust-parity/m16/js-and-shared/README.md) and [proposed shared cases](../footprint-rust-parity/m16/js-and-shared/shared-cases.md).

The typed `Chart` API is unchanged. The tests exercise `Flow`. Rust prepares and validates item graphs and reserves identifiers in advance. The resolver must yield to allow cancellation. A blocking callback can still hold its own worker. The previous Rust rule for an uncaught ordinary stage is unchanged. Its uncommitted writes are discarded.

## L04 independent checkpoint updates

The [native Rust experiment](examples/support/l04/mod.rs) lives in the [scale example](examples/scale.rs) and [tests](tests/l04.rs). Ordinary saves and the public API are unchanged. The [design](L04-DESIGN.md) and [measurements](../footprint-rust-parity/l04/README.md) describe one initial save with later updates that each refer directly to that base.

On one Mac, 10,000 items with 100 approvals wrote a median **11.51 MB instead of 642.99 MB** to local files. All six paired runs cut writes by over 98%. Combined reads and writes fell by 48.6% between medians. Reading the base raised read traffic by 1.0% and peak process memory grew 6.2%. Total time fell from 10.062 s to 9.621 s between medians, but only two pairs ran faster. Smaller batches showed higher costs. Use ordinary saves by default.

The six L04 jobs ran 168 Rust checks in each of debug and release, verified 100 byte-exact recoveries and passed 20 stress rounds. [Six standalone exports](../footprint-rust-parity/l04/exchange.log) resumed on the original reader locally. [24 new JS comparisons](../footprint-rust-parity/l04/js/checkpoints.log) matched on 15.4.1. JS-05 and JS-07 reproduced on that release. Both pass on 16.0.0.

## L01–L03 saved resume

For 10,000 items and 100 saved answers on the local Mac, the median of three paired runs fell from **8.077 s to 6.496 s inside resume** (19.6% less). Total elapsed time went from 9.916 s to 8.351 s (15.8% less). All three pairs were faster. The [study](../footprint-rust-parity/l-resume/README.md) includes ranges, trial history, scripts, and the cases that slowed down.

| Task | Result |
| --- | --- |
| L01 | [Profiling](../footprint-rust-parity/l-resume/original.jsonl) separated decoding, input checks, restoring child addresses, collecting addresses, next-pause validation and other work. Decoding still accounts for about half of the candidate’s resume time. |
| L02 | [Checkpoint verification](src/execution/checksum.rs) streams the fixed field names in their previous JSON order. Dynamic keys and values still use Serde. Reordered address maps are accepted with the original semantics. [Old and new binaries](../footprint-rust-parity/l-resume/exchange.log) resumed each other’s checkpoints in all four exchanges. |
| L03 | [Flat child runs](src/execution/placements.rs) supply their existing addresses directly during capture. The [regression test](tests/resume_work.rs) counts allocations during one decoded resume. At 64 and 512 items the original took 570 and 1,540 allocations. The new version took 434 at both sizes in the local test. |

**Limits.** A [balanced follow-up](../footprint-rust-parity/l-resume/balanced.json) on 10,000 items without pauses took 9.6% longer at the median. The new build was slower in 17 of 24 pairs on that case. Each save remains a full checkpoint, about 643 MB across the 100 saves. No public API or data format changed. The measurements describe this machine. The six native jobs verify correctness.

A separate [JS comparison](../footprint-rust-parity/l-resume/js-resume.mjs) passed all 32 combinations of live or JSON resume, one or two pending questions, root or mounted splits, fork or selector, and full or delta recording on FootPrintJS 15.4.1. The two existing findings are [tracked separately](../footprint-rust-parity/footprintjs-findings.md).

## K01–K05 large batches

For a 10,000-item batch with 100 answers on the local Mac, median peak process memory fell **32.9%**. The original build used 144.00 MiB and the final build used 96.63 MiB. All three pairs used less memory. The change in elapsed time was small.

| Items | Questions | Original peak MiB | Final peak MiB | Original ms | Final ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 0 | 4.38 | 3.84 | 1.88 | 1.61 |
| 100 | 3 | 4.81 | 4.39 | 4.50 | 4.65 |
| 100 | 100 | 6.02 | 5.81 | 104.37 | 107.24 |
| 1,000 | 0 | 16.56 | 11.33 | 15.60 | 11.45 |
| 1,000 | 3 | 17.23 | 12.83 | 36.11 | 37.58 |
| 1,000 | 100 | 19.02 | 15.02 | 718.87 | 722.47 |
| 10,000 | 0 | 139.41 | 90.89 | 137.52 | 157.72 |
| 10,000 | 3 | 138.73 | 98.02 | 338.96 | 367.43 |
| 10,000 | 100 | 144.00 | 96.63 | 7,006.89 | 6,920.93 |

These are medians of three alternating pairs, with four workers and delta recording on Rust 1.100.1. The [benchmark](examples/scale.rs) uses the same inputs on `9cf6dfa` and `ef2b21d`. Each answer follows a full save to memory, release of the old checkpoint and restore from bytes. A 14.7% slowdown with 10,000 items and no questions did not persist. [Nine more pairs](../footprint-rust-parity/k-scale/no-waits.jsonl) gave an 8.5% lower median time. The [study notes](../footprint-rust-parity/k-scale/PAPER-NOTES.md) include the other policies, controls, ranges, discarded approaches and reproduction commands.

The [reserved run](../footprint-rust-parity/k-scale/heldout.json) at `14269f3` passed all 4,093 child replays and 73 unevenly spaced questions. It used 15.35% less memory and took 5.46% longer. A later change reduced copying with recording off. The reserved case was run only once per build, before that change. Memory savings depend on the workload.

| Task | Evidence |
| --- | --- |
| K01 | [Plan](../footprint-rust-parity/k-scale/PLAN.md), [72 measurements](../footprint-rust-parity/k-scale/verified.jsonl) and [all ranges](../footprint-rust-parity/k-scale/summary.json). |
| K02 | The [item worker](src/parallel/item.rs) starts its execution stack when admitted. A finished item replaces its partial failure snapshot. All factories and inputs are still prepared up front. |
| K03 | The [decoder](src/records.rs) sizes short write traces on read. Loading three saved delta checkpoints in the allocation probe required 11.3% fewer cumulative bytes. The record and checkpoint formats are unchanged. The primary case still serialized about 643 MB across 100 saves. |
| K04 | [Scale regressions](tests/scale.rs) cover nested failures, prior edits, cancellation and ordered results. The [restart test](tests/restart.rs) exits a process after saving an intact checkpoint and half of a second copy, rejects the partial copy and resumes the intact one. It does not establish power-loss durability or exactly-once external effects. |
| K05 | Every [native job](#g05-native-matrix) checks a 10,000-item batch with 100 answers. Performance measurements are local only. All four [cross-version checkpoint exchanges](../footprint-rust-parity/k-scale/changes-exchange.log) passed in both directions, with full and delta replay. |

The [20 new JS checks](../footprint-rust-parity/k-scale/js-scale.mjs) passed on FootPrintJS 15.4.1 with Foottrace 4.3.1. They cover empty batches, branch limits, different completion orders, failed items under best effort and JSON replay up to 1,000 inputs. These checks also passed on 15.4.0. The separate [JS-07 replay](../footprint-rust-parity/JS-07.mjs) covers finished children inside paused items.

## J checkpoint performance

On this Mac, the median time to start a 1,000-item batch and handle three saved approvals fell from **51.233 ms to 21.210 ms** with delta recording and the existing API. Reusing a buffer and calling `resume_saved` took **18.674 ms**. The largest delta checkpoint remained 619,915 bytes.

| Recording | Original median ms | Current median ms | Buffered median ms | Original → current p95 ms | Original → current peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Off | 19.162 | 10.144 | 9.604 | 22.827 → 10.625 | 13.16 → 12.03 |
| Delta | 51.233 | 21.210 | 18.674 | 62.833 → 23.798 | 28.62 → 17.42 |
| Full | 51.606 | 22.120 | 19.858 | 61.347 → 25.718 | 27.70 → 17.78 |

[Raw timings, memory and allocation samples](../footprint-rust-parity/j-results.json) compare `d08ce8d` and `2e65dc7` in the same session on an Apple M5 Pro running macOS 26.7.3. Both used release builds with Rust 1.100.1, four workers and stripping disabled. Each row pools 33 measured batches per variant across three fresh processes. Each process discarded one warm-up. The last two columns use the existing API. RSS is the median of three process peaks. Timing includes JSON processing and excludes storage I/O and the final replay check. Earlier I04 timings came from a separate session.

The 64 MiB pixel control changed little at the median. Delta took 0.918 ms before and 0.905 ms after, with a 2,987-byte record. Tail timings varied. Full recording's p95 went from 1.004 to 1.187 ms over 63 samples per build. A separate follow-up with 20 alternating pairs of processes (420 samples per build) reversed the p95 difference, from 2.094 to 1.911 ms. The pixel test showed no consistent change in tail latency. The cross-platform jobs check behavior only.

### Allocation and compatibility checks

- The [allocation probe](examples/checkpoint_allocations.rs) counted 1,080,891 allocations before and 243,333 after for the entire delta batch. Cumulative bytes allocated fell from 165,837,714 to 39,381,259. Checking the first checkpoint on its own took 67,795 allocations before and 13 after. These are medians of three untimed runs. The separate verification is excluded from the batch totals.
- [Checkpoint verification](src/execution/checksum.rs) streams the large run trees in the original JSON key order. The fast path keeps some small metadata conversions. Apps enabling `serde_json/preserve_order` retain the original map traversal and can allocate more. All 15 local library, checkpoint and item tests passed under that feature.
- Cloned checkpoints share immutable frames. Resuming with another live copy can still require a private copy. [Regression tests](tests/checkpoints.rs) cover buffer reuse, invalid bytes, changed public fields, wrong charts and revisions. The checkpoint and Foottrace formats are unchanged.
- The [exchange test](../footprint-rust-parity/checkpoint-exchange.mjs) alternated the old and new release binaries after each answer. All four combinations of starting binary and encoding kept the 997 finished items, scored each input once, produced 1,000 ordered results and replayed in Foottrace.

To repeat the local checks, use separate build directories for the two revisions. Copy the current allocation probe into the original examples directory for its measurement. Set `OLD_ITEM_RECOVERY` to the path of the original `item_recovery` executable. Use the [pinned comparison dependencies](#running-locally) for the exchange.

```sh
CARGO_PROFILE_RELEASE_STRIP=none cargo build --release --locked --example item_bench --example item_recovery --example checkpoint_allocations
target/release/examples/checkpoint_allocations
for mode in off delta full; do
  /usr/bin/time -l target/release/examples/item_bench recovery "$mode"
  /usr/bin/time -l target/release/examples/item_bench pixels "$mode"
done
# Run the following only on the current revision.
for mode in off delta full; do
  /usr/bin/time -l target/release/examples/item_bench buffered "$mode"
done
node ../footprint-rust-parity/checkpoint-exchange.mjs "$OLD_ITEM_RECOVERY" target/release/examples/item_recovery
```

## I01–I05 item recovery

The [batch example](examples/item_recovery.rs) scores 1,000 inputs. Items 7, 301 and 999 require a decision. The other 997 settle before the first checkpoint. The [restart test](scripts/items.mjs) runs one native process per answer in full and delta mode. Each resumed process rebuilds one item and repeats zero scoring stages. The final process projects all 1,000 results once in input order. Rust replays every child record and Foottrace checks the parent record.

| Task | Evidence |
| --- | --- |
| I01 · Per-item pause | [Native worker coordination](src/parallel.rs) returns all pending questions in index order. A second question for the current item is answered before the next item. No output array is published while an item is waiting. |
| I02 · Checkpoint restore | [Private version 3](src/execution.rs) stores pending item frames, graph shapes, visits, answers and saved sibling results. Completed nested placements retain their addresses. Portable Foottrace records are unchanged. |
| I03 · Failure and cancellation | [Nine Rust tests](tests/items.rs) cover both policies, multiple questions, retries, cancellation, limits, altered graphs, stale waits, sink closure, nested batches, repeated visits and recording off. Best effort keeps a null slot on failure. Fail-fast cancels the remaining waits and suppresses the join. |
| I04 · Cost | The [local benchmark](#i04-local-measurements) measures computation, checkpoint handling, memory and recording overhead. |
| I05 · Platforms | The [native matrix](#g05-native-matrix) runs the restart test in each job and includes item recovery in the stress suite. |

An item factory is called again for the item being resumed. Keep it deterministic. An interrupt re-enters the requesting stage. Use a separate stage or a split `pausable` handler for work that must precede a prompt only once. Applications must claim saved waits atomically across processes and protect raw checkpoints, which can contain user data.

The [36 separate JavaScript controls](../footprint-rust-parity/item-controls.mjs) cover failure precedence, a blocked sibling, and pauses before or after the split. They also check nested mounts, ordering, replay and closed logs. They do not count an interrupted item as a successful JS resume. The [H04 comparison](scripts/compatibility.mjs) checks that known limitation directly.

## I04 local measurements

These are the original measurements at `0601662`. See [J checkpoint performance](#j-checkpoint-performance) for the direct before and after comparison.

On this Apple M5 Pro running macOS 26.7.3, recording had little effect on the median time to process 64 MiB of borrowed input. The chart stored 256 numbers in a 2,987-byte record. In the 1,000-item recovery run, recording increased the median from about 39 ms to 108 ms. Both recorded modes saved around 620 KB of checkpoint data at the largest pause. This workload mostly sets new values, so delta and full are similar.

| Workload | Recording | Median ms | p95 ms | Peak RSS MiB | Record or checkpoint bytes |
| --- | --- | ---: | ---: | ---: | ---: |
| 64 MiB of pixels | off | 1.643 | 1.949 | 66.66 | 0 |
| 64 MiB of pixels | delta | 1.653 | 1.982 | 66.92 | 2987 |
| 64 MiB of pixels | full | 1.607 | 1.737 | 66.91 | 2987 |
| 1,000 items and 3 answers | off | 39.339 | 41.159 | 18.47 | 161770 |
| 1,000 items and 3 answers | delta | 107.894 | 122.103 | 33.50 | 619915 |
| 1,000 items and 3 answers | full | 107.552 | 117.147 | 34.06 | 619914 |

[Raw samples](../footprint-rust-parity/i04-results.json) come from [item_bench](examples/item_bench.rs) at `0601662` in release mode on Rust 1.100.1. Each row used its own process and four workers. RSS includes setup, validation and the runtime. The hosted matrix checks correctness only.

- Pixels use 256 borrowed 256 KiB slices. A typed chart sums squared intensities for each tile and checks a serial result. The 21 timings after three warm-ups exclude input setup, output checks and final serialization. Size is the serialized record.
- Recovery timings include the first run, three saves, three loads and three resumes within one process. The 11 timings after one warm-up exclude final replay, filesystem access and process startup. Size is the largest single saved checkpoint. The separate restart test verifies process boundaries. The nearest-rank p95 for 11 samples is the slowest observation.
- The [recording benchmark](benches/recording.rs) also measured a 1 MiB inline string at 46,338 ns with recording and a reference to externally held data at 2,518 ns. The reference case excludes fetching the bytes. The allocation probe on the smaller scalar/array workload counted 85 allocations with recording off, 103 with full and 102 with delta.

To repeat the measurements on macOS with Cargo's default target directory, run

```sh
export CARGO_PROFILE_RELEASE_STRIP=none
cargo build --release --locked --example item_bench
for workload in pixels recovery; do
  for mode in off delta full; do
    /usr/bin/time -l target/release/examples/item_bench "$workload" "$mode"
  done
done
cargo bench --locked --bench recording
cargo run --release --locked --example allocations
```

## H01–H05 release comparison

The [native regressions](tests/compatibility.rs) exercise the public Rust API. The [comparison driver](scripts/compatibility.mjs) runs the released packages alongside a [Rust executable](examples/compatibility.rs). Only the comparison tools need Node.

| Task | Result |
| --- | --- |
| H01 · Reference versions | The original comparison used FootPrintJS 16.0.0 and Foottrace 4.3.1, including B05. All nine shared records are unchanged. |
| H02 · Decisions and reads | Eight decision cases and twelve absent-read cases agree. Dispatch to a fallback no longer credits the rule that returned an unknown ID. A rule explicitly targeting an existing default branch keeps its label. `Witness::absent_reads` distinguishes missing keys from JSON null and omits masked observations. |
| H03 · Terminal mappers | Twelve paired cases cover forks, selectors including empty selection, branch errors and joins in full and delta mode. A terminal split passes a table keyed by qualified branch ID. A join passes state. The child retains its own state in both cases. |
| H04 · Resume | Twenty direct runs now check matching behavior on the four paths that differed in v16. The table below preserves the earlier results. |
| H05 · Native matrix | Each of the six [platform jobs](#g05-native-matrix) ran the same checks on its native compiler and host. |

| H04 case | FootPrintJS 16.0.0 | Native Rust | Control |
| --- | --- | --- | --- |
| Lazy child | Cannot find `sub/ask` on resume | Resumes and joins | Both resume an eager child |
| Parallel items | Cannot find `each~0/ask` on resume | Resumes both items and joins after the last answer | The same question resumes in an eager child |
| Parallel branch write | Puts the resumed answer at the root | Keeps it under `runs.a` | The sibling’s write stays under `runs.b` in both |
| Branch throws after resume | Best effort propagates `boom` and skips the join | Best effort contains the error and joins | Without a pause or with one before the fork, both join under best effort. Explicit fail-fast propagates the error in both. |

**JS-06 passed on 15.4.1.** The [standalone reproduction](../footprint-rust-parity/JS-06.mjs) showed eight differences on 15.3.0 and 15.4.0, then none on 15.4.1. Rust keeps the branch table across resume. Each platform job now runs a [JS regression](scripts/terminal-resume.mjs) that checks a finished sibling runs once and returns its saved value to the parent after a pause. It covers a fork and a selector, both recording modes, a live resume and a fresh executor loading JSON. A join still passes child state.

**Historical findings on 15.4.1, resolved in 16.0.0.** Local probes reproduced [JS-05](../footprint-rust-parity/JS-05.mjs) and [JS-07](../footprint-rust-parity/JS-07.mjs). An async mapper loses its value, and a thrown mapper error is logged while the run succeeds. Six cases lacked a finished child in the live snapshot. All 18 expected saved states replayed correctly. The [full results](../footprint-rust-parity/footprintjs-findings.md) separate missing children from how to display paused parents.

## What ran

The following results refer to the earlier 16.0.0 matrix.

| Evidence | Observed result |
| --- | --- |
| [Local gate](scripts/check.mjs) | Formatting and Clippy with warnings denied passed. **240 Rust checks each in debug and release**, including documentation and compile-fail examples. Zero ignored tests. 13 JS runner checks passed with zero skips. |
| [Phase M](scripts/v16.mjs) | 15 application tests and 24 JS controls including the new loop, recovery and mapper behavior. |
| [B05](scripts/b05/check.mjs) | FootPrintJS 16.0.0 paired with native Rust for full and delta recording with fail-fast and best effort. All four combinations passed. Foottrace verified closure, counts and replay. |
| [Pin](scripts/reference.mjs) | 15 JS entry points and 206 value exports by entry point, plus option defaults, type declaration digests and fixture inputs. Zod declarations are checked statically. |
| [Common records](scripts/verify.mjs) | Rust 9/9 through the verifier and Foottrace replay. The earlier Swift 9/9 result at `292bb35` used the old pin. This matrix covers Rust. |
| [Live comparisons](scripts/parity.mjs) | 23/23 scoped workflows, three standalone decisions and a typed record replay. These cases select matching policies. |
| [Independent scenarios](scripts/scenarios.mjs) | 10 of 11 scenarios agree. Default fork failure differs. Three arithmetic inputs exercise both Chart and Flow, including Foottrace causal and last-writer queries. Inline and worker observers, live approval and restored approval are exercised. |
| [Capture profiles](scripts/profiles.mjs) | 72 combinations of full, summary or disabled read and write observation, two commit encodings, two attribution settings and two nested-path settings. The driver compares the recorded subset, prefix states and readback. |
| [Boundaries](scripts/boundaries.mjs) and [storage](tests/storage.rs) | JS and Rust entries read in both directions. Nested and repeated placements, pause legs, sink errors, incomplete records, modified writes and early joins are covered. Four JS helper limitations remain explicitly unavailable. |
| [Generated cases](scripts/generated.mjs) | Seeds 1–256 passed. Three malformed charts rejected. Twelve approvals, twelve masked failures and twelve nested forks with a join passed. All twelve terminal-fork variants now agree with JS-04 and preserve child state. |
| [Image workflow](scripts/composition.mjs) | Approval, rejection and automatic completion match FootPrintJS in both encodings. Four fresh Rust resumes preserve the score child. The parent, child and typed records replay through Foottrace. |
| [Workload adapter](scripts/strategy.mjs) | New processes recover all four groups through the existing checkpoint format. Both answers, worker failure, a change of policy with the same plan and rejection of a different plan are covered in full and delta mode. |
| [Workload comparisons](tests/phase_q.rs) | Independent counts for four computations, eight execution choices, byte and replay limits, invalid JSON and a restart with a changed plan. |
| [Worker reuse](tests/phase_r.rs) | Reuse, clean shutdown, concurrent submissions, errors, empty ranges, replay limits and saved runs crossing worker strategies in both directions. |
| [Recording and checkpoints](tests/phase_s.rs) | Repeated edits and null, redaction, short traces, array tails, child pause and saved resume. A [separate allocation test](tests/verify_work.rs) bounds replacement verification costs. |
| [Stress](scripts/stress.mjs) | 20 consecutive rounds across unit tests, phases M to S, typed API, scale, checkpoints, items, compatibility, fail-fast, recovery, edges, observability and storage. A hang or failure stops the run. |
| [Independent JS probe](../footprint-rust-parity/reproduce.mjs) | Exit 1 on 15.3.0 for JS-01 and JS-03. Exit 0 on 15.4.0, 15.4.1 and 16.0.0. All six JS-02 modes passed on all four releases. JS-04 is the documented branch-table behavior in [PR 322](https://github.com/footprintjs/footPrint/pull/322). |

Counts overlap. The test gate checks the named supported cases and expected differences. A green run cannot establish full equivalence. The [task ledger](../footprint-rust-parity/coverage.md) lists 19 verified tasks and 44 native implementations or host decisions. The standalone JS defect probes are local checks.

## Running locally

Install a Rust toolchain with edition 2024, rustfmt and Clippy. Use Node 22 or newer with npm. From this directory, keep the shared cases next to the crate or point `FOOTPRINT_SPEC` at them. The first two commands prepare the dependencies. Verification uses the installed packages.

```sh
cargo fetch --locked
npm --prefix "${FOOTPRINT_SPEC:-../footprint-spec}/runners/typescript" ci --ignore-scripts
CASES=256 ROUNDS=20 node scripts/platform.mjs
cargo run --release --locked --example inspection
```

For Windows PowerShell, set `$env:CASES = "256"` and `$env:ROUNDS = "20"` before running `node scripts/platform.mjs`. The runner writes logs and `result.json` under `target/g05` unless `G05_EVIDENCE` is set. Use `npm --prefix ../footprint-spec/runners/typescript ci --ignore-scripts` for the default sibling layout.

For Rust-only checks, run `cargo test --locked` and `cargo test --locked --release`. The [standalone reference probe](../footprint-rust-parity/reproduce.mjs) is deliberately outside the green gate. All four commands below exit 0 on this pin.

```sh
node ../footprint-rust-parity/reproduce.mjs "${FOOTPRINT_SPEC:-../footprint-spec}/runners/typescript" --check
node ../footprint-rust-parity/JS-06.mjs "${FOOTPRINT_SPEC:-../footprint-spec}/runners/typescript" --check
# Both returned exit 1 on 15.4.1.
node ../footprint-rust-parity/JS-05.mjs "${FOOTPRINT_SPEC:-../footprint-spec}/runners/typescript" --check
node ../footprint-rust-parity/JS-07.mjs "${FOOTPRINT_SPEC:-../footprint-spec}/runners/typescript" --check
```

Leave the reference lock and fixtures pinned for comparisons. For a newer npm release, install the requested version and compatible Foottrace into a separate temporary project and pass the directory containing its package.json as the first argument to the same probe.

## Choosing an API

| Need | Native path | Limits |
| --- | --- | --- |
| Borrowed data, typed stages and heavy computation | `Chart<I, O>`, projections, retry, async stages, branch, fork, select_many, map_items, streaming, repeat_until and subchart | Stage output types are checked at compile time. Use Flow for stateful pause, dynamic graphs and checkpoint resume. |
| State, decisions and child execution | `Flow`, `Stage`, `Scope`, `Mapping`, `Registry` and `Executor` | Use explicit paths and reads. A mounted child ending in a fork or selector passes the branch table to the mapper. Add an explicit join to map from child state. |
| Profiles | `Options::default()` records delta values and per-write read prefixes, summarizes observations, counts visits, uses local branch names and propagates fork failures | `Options::reference_defaults()` uses full values, no per-write prefixes, full read/write retention, backward-edge limits, qualified branch names and best effort. For reporting sink errors use `Delivery::new(sink, OnError::Report, Flush::Auto, 0)`. |
| Storage and analysis | `StoredRecord`, `IndexedSink`, `Witness`, `Executor::inspect`, summary and narrative views | Use explicit delete operations for portable JSON. `from_js_full` interprets missing payloads as deletes for trusted full JS logs. A partial capture cannot establish causal completeness. |
| Reliability | `Retry`, `FailureKind`, `Trial`, `Wait`, `reconciled_call`, `ChildSession` and detached handles | Cancellation is cooperative. A blocking callback may outlast a timeout. Worker limits are per fan-out. The provider must durably reconcile external effects. |

## Important differences

- **Questions.** The [matcher](src/questions.rs) follows [PR 314](https://github.com/footprintjs/footPrint/pull/314). A stable string ID has priority over the JSON payload. On re-entry, the waiting question takes the fresh answer. A previously reached question can retrieve its own reply before that happens. Every subsequent call pauses. An unmatched named question cannot take another answer. A changing unnamed prompt may use the pending reply once without retaining an ambiguous match. Use stable IDs when the identity matters.
- **Checkpoints.** Private version 3 stores suspended item batches. Other checkpoints use version 2. A v1 checkpoint with earlier positional answers is refused. Re-supply runtime resources and use the same inputs, policies, limits and implementation revision. Increase `Options::revision` when callbacks change. A host must claim a saved wait atomically across processes. There is no JS checkpoint interchange.
- **Mapping.** [PR 315](https://github.com/footprintjs/footPrint/pull/315) clarified the depth rule. A top-level list follows `ArrayMerge`, a direct field list always appends and a deeper list replaces. A nested object receives a shallow merge. Normal state merge is separate. Keep JS output mappers synchronous. The [JS-05 control](../footprint-rust-parity/m16/JS-05.log) verifies that the mount fails explicitly for an asynchronous return.
- **Forks.** [Fail-fast execution](FORK-STOP.md) preserves the first failure and pre-stop writes, prevents late publication and suppresses the join. An owned callback can continue in isolation. A borrowed typed fork stays scoped. Best effort runs every admitted branch. Sibling commits can arrive in either order.
- **Pause support.** The 16.0.0 JS helper named four unavailable cases. Version 17 supports all four. The [H04 controls](#h01h05-release-comparison) reproduce all four on 15.4.1 and 16.0.0. Rust can restore lazy children and several waiting siblings without rerunning finished ones. A lazy resolver runs again and must preserve shape. Its saved mapper seed is reused. Item batches resume the lowest waiting index and skip finished siblings. A synchronous `Scope::mount` inside a branch cannot suspend a nested child. Use `Flow::subflow_with` for a resumable mount.
- **Privacy.** Mask paths, aliases and derived values before exporting a recorded view. A raw callback, checkpoint or live state can contain private data. Arbitrary aliases or free text require explicit handling. For exported values use JSON-safe numbers and stable references to application-owned objects.

## Earlier local measurements

The measurements below are from the earlier local Rust build `4087a77` on macOS 26.7.3 arm64 with Rust 1.100.1. The hosted jobs verify correctness only.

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

| Workload | Earlier off / on | `4087a77` off / on | Record bytes |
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
