# State writes

The scope keeps pending edits in [changes.rs](changes.rs). The operations in
[writes.rs](writes.rs) decide which delta to save. [merge.rs](merge.rs) combines
a patch with the previous value for both a running stage and record replay.
The [merge tests](../../tests/array_merge.rs) compare live, unrecorded and
serialized runs in both encodings.
