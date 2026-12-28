# Older Rust checkpoints

These synthetic saves were written with Rust 1.100.1 (1.88.0 for the merge pair) by commit `bc88b1e` on a 64-bit target. The builders are in [the recovery suite](../checkpoint_recovery.rs). Each file contains the exact output of `Checkpoint::save()` at the first pause.

| File | Builder | Options | Expected result |
| --- | --- | --- | --- |
| recorded.json | parent() | defaults | Recover a null and a deletion by their recorded operations. |
| merge-delta.json | parent_edit(true) | delta | Recover the explicit null merge and preserve the deletion. |
| merge-full.json | parent_edit(true) | full | Recover the same pending input edits with full recording. |
| ambiguous.json | parent() | recording off | Refuse to guess which field was deleted. |
| linked.json | approval(sequence(72)) | defaults | Load the linked description and resume the original flow. |

Preserve the original files, including their integrity values. Regenerating the inputs with the repaired writer would remove the older behavior that the tests exercise.
