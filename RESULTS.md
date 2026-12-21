# Rust 0.1 trial results

These figures describe the original prototype at `be70034`. See
[the current coverage and benchmark](PARITY.md) for version 0.2.

On Apple Silicon with Rust 1.100.1, the Rust engine passed **9 of 9 shared
cases**. The unchanged reference runner used footprintjs 15.3.0 and foottrace
4.2.0 from footprint-spec commit `e4575e3cc64d1848ef5d2e7dcda8a6c06ba9e754`.

| Shared case | Rust comparison | Shared verifier and replay |
| --- | --- | --- |
| stage-read-own-write | Pass | Pass |
| sequence | Pass | Pass |
| scope-writes | Pass | Pass |
| decider-first-match | Pass | Pass |
| decider-second-match | Pass | Pass |
| decider-fallback | Pass | Pass |
| fork-join | Pass | Pass |
| loop | Pass | Pass |
| subflow | Pass | Pass, including the child log |

The Rust suite passed in debug and release builds with eight additional native
tests and one documentation test. Formatting, Clippy with warnings denied and
the existing 13 TypeScript checks also passed.

## Findings

- **Parallel execution.** In 100 additional fork runs, the left branch finished
  first 32 times and the right branch 68 times. All 100 passed the shared
  verifier. The counts reflect scheduling on this machine. Only sibling order
  varies in the comparison. Read-only branches retain their commit and repeat
  phase without creating empty state entries.
- **Recording cost.** The three-stage scalar case took about 0.59 microseconds
  more per run with recording on in the benchmark below. This measures the
  Rust prototype against itself. It does not establish a speed advantage over
  the TypeScript engine.
- **Large data.** The two-thread compute example used an application-owned
  1 MiB buffer. The 726-byte JSON record included the reference, both partial
  sums and the total of 133,693,440. Foottrace replay reproduced the state.
  The reference is ordinary application data. The application must retain or
  resolve the buffer if it needs to run the computation again.

## Local microbenchmark

One optimized run of [the benchmark](benches/recording.rs) produced these
medians. Each cost is for a complete flow invocation. The last column counts
the compact JSON bytes of the record alone.

| Workload | Recording off | Recording on | Ratio | Record bytes |
| --- | ---: | ---: | ---: | ---: |
| Three scalar stages | 361 ns | 955 ns | 2.65× | 367 |
| Set a 1 MiB string | 13,145 ns | 38,452 ns | 2.93× | 1,048,714 |
| Set an artifact reference | 230 ns | 459 ns | 2.00× | 175 |

The benchmark alternates measurement order and discards one warm-up pair.
It reports the median of 11 batches per mode, with 50 runs per batch for
the inline string and 10,000 for each small case. It includes validation,
execution and result disposal. Chart construction, JSON serialization, external
storage and artifact retrieval are excluded. The reference row measures only
the cost of recording the handle. Timings will vary by machine and load.
