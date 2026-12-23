# L04 · Saving a Rust batch that pauses many times

**Approved experiment.** The [local study](../footprint-rust-parity/l04/README.md) records the results and limits. Keep the first complete checkpoint. At each later pause, save the bytes that differ from that first copy and a short list of where to reuse its bytes. To resume, read the first copy and the latest update. Even at question 100, the other 98 updates can be absent.

**Scope.** Measure this approach in a Rust example and tests only. Leave the library API, ordinary saves, Foottrace records and other languages unchanged. Decide on a storage integration only after seeing the results.

## Why try this

The [existing workload](examples/scale.rs) has 10,000 items. At the first pause, 9,900 have finished and 100 are waiting. Today, each save includes the finished work again. The last answer completes the batch. That makes one first save and 99 later saves.

| What L01–L03 measured on one Mac | Result |
| --- | ---: |
| Largest individual checkpoint | 6.44 MB |
| Total JSON produced across 100 saves | 642.97 MB |
| Time producing those bytes | 1.03 s of 8.35 s overall |
| Time inside saved resume | 6.50 s |

These are [three-run medians for the current code](../footprint-rust-parity/l-resume/paired.jsonl) using decimal MB. The benchmark reused a memory buffer. It measured neither disk traffic nor space retained. A [separate profile](../footprint-rust-parity/l-resume/updated.jsonl) put about 49% of resume time in decoding.

**The proposed win is less data sent to storage.** Rust will still produce, reconstruct, decode and verify the full checkpoint. Finding matches adds work. A program that keeps everything in memory should stay on the current path. If the priority is faster in-memory resume, pursue decoding separately.

## How one save works

Imagine the checkpoint as three stretches of bytes. Letters here stand for exact bytes, regardless of what the JSON means.

| Pause | Complete checkpoint | What gets saved |
| --- | --- | --- |
| First | A B C | All of A B C, kept unchanged as the base |
| Second | A D C | Reuse A, include D, reuse C |
| Third | A D E | Reuse A, include D and E |

The third save includes D again. It can therefore recover even if the second save is missing. The tradeoff is that the updates may grow as more answers accumulate. If an update including its index would be as large as a complete save, write a new complete base instead. Keep earlier bases while any retained save uses them.

## Rust design

1. **Save normally.** A private example calls [`Checkpoint::save_into`](src/execution.rs) with a reusable `Vec<u8>`. It works on the exact output, including nested children, occurrence IDs, waiting questions, answers and the existing integrity field. A Foottrace record alone can omit private state needed for resuming.
2. **Compare against one base.** Borrow byte slices from the base and current buffer. Index short samples of the base so matching can resume after an insertion shifts the rest of the JSON. Confirm every reused range by direct byte comparison. Limit the search on repetitive inputs and copy unmatched bytes literally. Include the cost of building or reading the index in measurements.
3. **Save one ordered list with its new bytes.** Each entry either copies a checked range from this run’s base or supplies literal bytes. Include a private layout version, run ID, save number, base identity, expected lengths and corruption checks. Never refer to another update. The host supplies the stable run ID. Rust creates a fresh nonce at each pause.
4. **Recover and export.** Check identities, bounds, size limits and lengths before allocating or copying. Rebuild the exact standalone JSON into a buffer and check its contents. Use [`Flow::resume_saved`](src/execution.rs) for normal validation and execution. For export, verify with `Checkpoint::load` and return those same bytes. A caller can then leave the experiment at any pause.

The adapter runs only when explicitly selected by the test host. There is no new public trait, runtime dependency, checkpoint version or change to [batch scheduling](src/parallel.rs). A later design could reuse decoded children, but that would require separate evidence about validation and ownership.

## What happens if something goes wrong

- **Interrupted save.** Write new data separately, verify it, then publish the current save number in one conditional operation. Keep the prior complete data. An incomplete candidate never becomes current.
- **Two answers or a crash during execution.** The host must claim the specific waiting save before executing user work. Only the claim holder may publish the next wait or mark the run finished. Reject any answer for an older save. If a worker dies after a possible external action, require reconciliation before retrying. Never silently replay the prior save.
- **Missing, mixed or damaged data.** Reject a wrong run, wrong base, invalid range, truncated update or failed integrity check before a stage runs. A damaged base affects every save that uses it. Keep the base protected and retain a standalone export for independent recovery where needed. Count any such copies in the comparison.
- **Limits.** Use trusted storage. Checkpoints can contain private values even when the visible record is masked. The experiment can simulate claims and interrupted writes. It cannot establish power-loss durability or guarantee that an external action happens only once.

## How we decide whether to keep it

**Question.** Can repeated approvals write at least 90% fewer bytes while preserving every checkpoint and keeping time and memory close to today’s path? These targets were set before measurements began.

**First, test the size.** Use the 10,000-item, 100-answer case with delta recording. Compare full saves and updates from the very same pauses. Count the initial base, all 99 updates, indexes, metadata, replacements and any completion or claim writes for each approach. At the previous baseline, the target is about **64.3 MB total**, leaving roughly **584 KB per later save** after a 6.44 MB base, before overhead. Stop if the size target fails.

**Then measure the cost.** Run full and incremental saves through the same local test store with the same retention policy. Use the [L01–L03 development cases](../footprint-rust-parity/l-resume/README.md), Rust 1.100.1, the locked dependencies and four workers. Compare with the current full-save path at `0fb8ced` in six alternating pairs of fresh processes per case. Read from the store on every resume, including the base. Do not assume a warm cache. Report total bytes read and written, retained space, save and resume times, whole-run time and peak memory separately. Include matching, reconstruction and validation. Keep the [no-pause control](../footprint-rust-parity/l-resume/balanced.json) visible because it previously slowed by 9.6%.

**Keep it only if all three conditions hold.**

- Each primary pair cuts writes by at least 90% and reduces combined bytes read and written.
- Median whole-run time and peak memory on the primary workload each grow by at most 10%.
- All correctness checks pass.

Investigate regressions over 10% on the controls before recommending any wider use. Report failures and ranges. A local result alone cannot establish a speedup on a real storage service.

### Required checks before any adoption

- Compare reconstructed bytes with the original at every pause. Resume in a fresh process using just the base and selected update. Export to the current Rust reader and compare final state, ordered outputs, child records and replay with ordinary saves. Allow independent runs to have different timestamps and generated IDs.
- In the main case, require 10,000 scores, 100 reviews, 10,000 projections and one join. Check a repeated question, nested waits, repeated child names, best-effort failures, fail-fast, recording off and both record encodings.
- Force a base replacement, truncate writes, mix two runs, change the revision, race two answers and retry a finished save. Check rejection before stage work and recovery from a confirmed save. Extend the [restart](tests/restart.rs), [validation](tests/checkpoints.rs) and [item](tests/items.rs) coverage.
- After implementation, run the full suite on Linux, Windows and macOS with Rust 1.88.0 and 1.100.1. Report those as correctness results separately from the local performance study.
