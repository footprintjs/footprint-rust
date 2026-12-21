# Rust 0.2 coverage and limits

This local crate implements the flowchart pattern in Rust. Compatibility is
measured at the behavior and record boundaries. Matching examples establish
coverage of those examples. Full FootPrintJS equivalence remains unverified.

## What passed

| Check | Result |
| --- | --- |
| Rust integration tests | 54 passed in debug and release, including the original nine shared cases |
| Rust documentation | Three runnable examples and two compile-failure checks passed |
| Unchanged TypeScript runner | 13 passed |
| Shared verifier and Foottrace replay of Rust output | 9 of 9 passed |
| Independent live scope-based workflows | 23 of 23 matched |
| Standalone rule decisions | 3 of 3 matched, including redacted evidence |
| Typed Rust inspection chart | Foottrace replay reproduced both branch results, the summary and the review decision |

The reference is `footprint-spec` at
`e4575e3cc64d1848ef5d2e7dcda8a6c06ba9e754`, with FootPrintJS 15.3.0 and
Foottrace 4.2.0. The [original test adapter](tests/shared.rs) runs each case with
and without recording. The [shared verifier](scripts/verify.mjs) invokes the
unchanged TypeScript checker on the Rust records.

The [live comparisons](scripts/parity.mjs) build separate JS and
[Rust](examples/parity.rs) workflows. They compare final state, initial state,
commit contents, read evidence, stage execution IDs, subflow logs, stream
tokens, pause payloads, chart structure, mount descriptions, budgets and tool
exports. They normalize optional empty record fields, display labels, log
indices and sibling order within a parallel group. Foottrace replays each
record in its actual order and reads the Rust sink entries. The comparison
also checks for unreadable entries, incomplete logs and gaps.

| Scope behavior exercised live | Cases |
| --- | ---: |
| Arguments, environment, stage tags and mapped child arguments | 2 |
| Selector with all, one or zero matches and a first-match decision | 4 |
| Stage retry and call retry with attempt evidence | 2 |
| Streaming, declared pause, interrupted stage and early exit | 4 |
| Array merge, unchanged writes, redaction and two derived comparisons | 5 |
| Best-effort sibling failure, eager mount, lazy mount and item fan-out | 4 |
| Schema and bounded retry budget | 2 |

## Native design

- **Typed charts** move owned values across edges, borrow one input for
  parallel computation and support non-serializable outputs through a
  projection. A join receives a typed tuple. A branch returns one common
  output type, which can be a Rust enum. The compiler rejects incompatible
  stage connections and incorrect typed writes.
- **Scope-based flows** handle named state, dynamic branching, rule tables,
  streaming, pauses and subflow mappings. Typed keys can project fields and
  borrow data from an existing run. The executor also retains partial runs on
  failure. The four write verbs are preserved where the delta is replayable.
- **One execution lifecycle** handles limits, cancellation, initial state,
  record sinks and failures. Forks isolate branch writes and keep completion
  order. The default propagates errors. The live sibling failure test explicitly
  chooses `BestEffort` to exercise FootPrintJS behavior.
- **Observability** includes typed event kinds, an ordered observer worker
  with backpressure, attempt events, W3C trace context, rule evidence, a
  journal, state replay, a conservative read history and declarations for
  skipped writers. In-memory and size-limited JSON Lines sinks emit entries
  that Foottrace can read.

## Known boundaries

| Area | Current boundary |
| --- | --- |
| Typed chart | Two-way typed forks and predicates. Use the scope API for multi-selection, dynamic fan-out, streaming and durable pauses. |
| Checkpoints | Rust-specific continuation frames for sequential pauses, sequential interrupts and mounted children. Pausing inside concurrent branches and loading JS checkpoints are unsupported. Shape checks cannot verify closure identity or code versions. |
| Execution | Scoped OS threads, cooperative deadlines, bounded retries and a small future driver. Blocking callbacks must return or check cancellation. Futures that need a specific async runtime must arrange that runtime. |
| External effects | A failed attempt discards staged changes. An external write cannot be undone by the engine. A reconciled call stops on an unknown outcome. The application owns stable operation keys and recovery across runs. |
| State and schemas | Explicit reads, typed keys and JSON-compatible projections. JavaScript proxies, object identity, non-JSON collections and Zod adapters have no direct equivalents here. Use JS-safe integer ranges for cross-language replay. Built-in schema checks support a structural subset. Use application validators for richer requirements. |
| Capture and privacy | Key-based masking and masked derivations are supported. Renaming values, application callbacks and free-form messages can expose data. There is no general information-flow tracking. Raw checkpoints and live state may include sensitive inputs. |
| Analysis | The journal and read history provide local evidence. Full witness capture, stored skipped-writer evaluation, all narrative formats and detailed control-dependency analysis are outside this implementation. |
| Storage and lifecycle | The Rust sink writes sequential entries. Indexed and published file readers, detached-work registries, specialized delivery drivers, retry-loop pause helpers, and advanced mount settlement and continuation protocols remain uncovered. |
| Chart tools | The live cases exercise linked descriptors, OpenAPI, MCP and time budgets. Dynamic child costs and loops stay unbounded. Full graph import, runtime graph modification and assumption-based budget estimates are unimplemented. |

## Local benchmark

One optimized run on Apple Silicon with Rust 1.100.1 produced these medians
using [the checked-in benchmark](benches/recording.rs).

| Workload | Recording off | Recording on | Record bytes |
| --- | ---: | ---: | ---: |
| Typed chart, three stages | 1,958 ns | 4,902 ns | 393 |
| Typed chart, borrowed 1 MiB slice | 1,131 ns | 2,339 ns | 193 |
| Scope, three scalar stages | 3,402 ns | 4,719 ns | 367 |
| Scope, inline 1 MiB string | 24,051 ns | 53,452 ns | 1,048,714 |
| Scope, artifact reference | 1,735 ns | 2,098 ns | 175 |

The borrowed-slice benchmark records an ID and length, with no scan of the
buffer. The inspection example performs the actual scan. Each benchmark
alternates recording order, discards a warm-up pair and takes the median of
11 batches. Construction, final JSON serialization, storage and artifact
retrieval are excluded. The original 0.1 trial was faster on the small
scope-based examples. These measurements include the expanded runtime and
are sensitive to machine load.
