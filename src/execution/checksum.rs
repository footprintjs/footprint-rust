//! Checkpoint versions 1–3 cover the compact JSON obtained by converting the
//! checkpoint to a serde_json::Value and setting integrity to the number 0.
//! Stream the large run trees in that same key order. Normal serialization
//! (including the portable record) continues to use the original derives.
use super::{Checkpoint, Frame};
use crate::{
    Bundle, Error, Record, Run, Write,
    parallel::{ItemBatch, ItemWait},
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    sync::LazyLock,
};

struct Checksum(u64);

impl io::Write for Checksum {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        for &b in bytes {
            self.0 = (self.0 ^ u64::from(b)).wrapping_mul(1099511628211);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// Cargo feature unification can enable serde_json's preserve_order in a
// downstream app. In that case use exactly the app's original map behavior.
static SORTED: LazyLock<bool> = LazyLock::new(|| {
    let probe = serde_json::json!({"z":0,"a":0});
    probe.as_object().unwrap().keys().next().unwrap() == "a"
});

pub(super) fn checksum(cp: &Checkpoint) -> crate::Result<u64> {
    let mut sink = Checksum(0xcbf29ce484222325);
    if *SORTED {
        Ordered(cp).emit(&mut sink)
    } else {
        let mut value = serde_json::to_value(cp).map_err(|e| Error(e.to_string()))?;
        value["integrity"] = serde_json::json!(0);
        serde_json::to_writer(&mut sink, &value)
    }
    .map_err(|e| Error(e.to_string()))?;
    Ok(sink.0)
}

// Match exhaustively so adding a field requires reviewing the checksum.
// Retain Value ordering for the small amount of stage and mount metadata.
struct Ordered<'a, T>(&'a T);

fn metadata<T: Serialize>(v: &T) -> serde_json::Result<serde_json::Value> {
    serde_json::to_value(v)
}

// Only literal field identifiers use the pre-encoded punctuation. All user
// strings, including dynamic map keys, still go through serde_json escaping.
macro_rules! key {
    ($name:ident) => {
        concat!(",\"", stringify!($name), "\":").as_bytes()
    };
}

fn raw(out: &mut impl io::Write, bytes: &[u8]) -> serde_json::Result<()> {
    out.write_all(bytes).map_err(serde::ser::Error::custom)
}

trait Canonical {
    fn emit(&self, out: &mut impl io::Write) -> serde_json::Result<()>;
}

struct Object<'a, W> {
    out: &'a mut W,
    empty: bool,
}

impl<'a, W: io::Write> Object<'a, W> {
    fn new(out: &'a mut W) -> serde_json::Result<Self> {
        raw(out, b"{")?;
        Ok(Self { out, empty: true })
    }
    fn key(&mut self, key: &'static [u8]) -> serde_json::Result<()> {
        raw(
            self.out,
            if std::mem::take(&mut self.empty) {
                &key[1..]
            } else {
                key
            },
        )
    }
    fn field<T: Serialize>(&mut self, key: &'static [u8], value: &T) -> serde_json::Result<()> {
        self.key(key)?;
        serde_json::to_writer(&mut self.out, value)
    }
    fn nested(&mut self, key: &'static [u8], value: &impl Canonical) -> serde_json::Result<()> {
        self.key(key)?;
        value.emit(self.out)
    }
    fn end(self) -> serde_json::Result<()> {
        raw(self.out, b"}")
    }
}

impl Canonical for Ordered<'_, Checkpoint> {
    fn emit(&self, out: &mut impl io::Write) -> serde_json::Result<()> {
        let Checkpoint {
            answers,
            chart,
            execution_count,
            frames,
            integrity: _,
            marks,
            nonce,
            operations,
            pause_data,
            paused_stage_id,
            revision,
            settings,
            version,
            visit_counts,
        } = self.0;
        let mut m = Object::new(out)?;
        m.field(key!(answers), &metadata(answers)?)?;
        m.field(key!(chart), chart)?;
        m.field(key!(executionCount), execution_count)?;
        m.nested(key!(frames), &Ordered(frames.as_ref()))?;
        m.field(key!(integrity), &0)?;
        m.field(key!(marks), marks)?;
        m.field(key!(nonce), nonce)?;
        m.field(key!(operations), operations)?;
        m.field(key!(pauseData), pause_data)?;
        m.field(key!(pausedStageId), paused_stage_id)?;
        m.field(key!(revision), revision)?;
        m.field(key!(settings), settings)?;
        m.field(key!(version), version)?;
        m.field(key!(visitCounts), visit_counts)?;
        m.end()
    }
}

impl Canonical for Ordered<'_, Frame> {
    fn emit(&self, out: &mut impl io::Write) -> serde_json::Result<()> {
        let Frame {
            address,
            branch_results,
            items,
            pc,
            placement,
            placements: _,
            run,
            waits,
        } = self.0;
        let mut m = Object::new(out)?;
        m.field(key!(address), address)?;
        if let Some(branches) = branch_results {
            m.field(key!(branch_results), branches)?;
        }
        if let Some(batch) = items {
            m.nested(key!(items), &Ordered(batch.as_ref()))?;
        }
        m.field(key!(pc), pc)?;
        m.field(key!(placement), &metadata(placement)?)?;
        m.field(key!(placements), &super::placements::Paths(self.0))?;
        m.nested(key!(run), &Ordered(run))?;
        m.field(key!(waits), &metadata(waits)?)?;
        m.end()
    }
}

impl Canonical for Ordered<'_, ItemBatch> {
    fn emit(&self, out: &mut impl io::Write) -> serde_json::Result<()> {
        let ItemBatch {
            began_at,
            failed,
            len,
            policy,
            reads,
            waiting,
        } = self.0;
        // JSON orders object keys as strings ("10" before "2"). Sort only
        // the borrowed entries, without copying any of the waiting runs.
        let queue: BTreeMap<_, _> = waiting
            .iter()
            .map(|(i, w)| (i.to_string(), Ordered(w)))
            .collect();
        let mut m = Object::new(out)?;
        m.field(key!(began_at), began_at)?;
        m.field(key!(failed), failed)?;
        m.field(key!(len), len)?;
        m.field(key!(policy), policy)?;
        m.field(key!(reads), reads)?;
        m.key(key!(waiting))?;
        object(m.out, queue.into_iter())?;
        m.end()
    }
}

impl Canonical for Ordered<'_, ItemWait> {
    fn emit(&self, out: &mut impl io::Write) -> serde_json::Result<()> {
        let ItemWait {
            address,
            answers,
            frames,
            question,
            shape,
            stage,
            visits,
        } = self.0;
        let mut m = Object::new(out)?;
        m.field(key!(address), address)?;
        m.field(key!(answers), &metadata(answers)?)?;
        m.nested(key!(frames), &Ordered(frames))?;
        m.field(key!(question), question)?;
        m.field(key!(shape), shape)?;
        m.field(key!(stage), stage)?;
        m.field(key!(visits), visits)?;
        m.end()
    }
}

impl Canonical for Ordered<'_, Run> {
    fn emit(&self, out: &mut impl io::Write) -> serde_json::Result<()> {
        let Run {
            children,
            record,
            state,
            placement: _,
        } = self.0;
        let mut m = Object::new(out)?;
        m.nested(key!(children), &Ordered(children))?;
        m.nested(key!(record), &Ordered(record))?;
        m.field(key!(state), state)?;
        m.end()
    }
}

impl Canonical for Ordered<'_, Record> {
    fn emit(&self, out: &mut impl io::Write) -> serde_json::Result<()> {
        let Record {
            commit_log,
            initial_state,
        } = self.0;
        let mut m = Object::new(out)?;
        m.nested(key!(commitLog), &Ordered(commit_log))?;
        m.field(key!(initialState), initial_state)?;
        m.end()
    }
}

impl Canonical for Ordered<'_, Bundle> {
    fn emit(&self, out: &mut impl io::Write) -> serde_json::Result<()> {
        let Bundle {
            began_at,
            outside_inputs,
            overwrite,
            phase,
            redacted_paths,
            runtime_stage_id,
            tags,
            trace,
            untracked_sources,
            updates,
        } = self.0;
        let mut m = Object::new(out)?;
        if let Some(n) = began_at {
            m.field(key!(beganAt), n)?;
        }
        if let Some(v) = outside_inputs {
            m.field(key!(outsideInputs), v)?;
        }
        if !overwrite.is_empty() {
            m.field(key!(overwrite), overwrite)?;
        }
        if let Some(p) = phase {
            m.field(key!(phase), p)?;
        }
        if !redacted_paths.is_empty() {
            m.field(key!(redactedPaths), redacted_paths)?;
        }
        m.field(key!(runtimeStageId), runtime_stage_id)?;
        if !tags.is_empty() {
            m.field(key!(tags), tags)?;
        }
        m.nested(key!(trace), &Ordered(trace))?;
        if !untracked_sources.is_empty() {
            m.field(key!(untrackedSources), untracked_sources)?;
        }
        if !updates.is_empty() {
            m.field(key!(updates), updates)?;
        }
        m.end()
    }
}

impl Canonical for Ordered<'_, Write> {
    fn emit(&self, out: &mut impl io::Write) -> serde_json::Result<()> {
        let Write {
            derivation,
            path,
            read_attempts,
            read_keys,
            provenance,
            verb,
        } = self.0;
        let mut m = Object::new(out)?;
        if let Some(v) = derivation {
            m.field(key!(derivation), v)?;
        }
        m.field(key!(path), path)?;
        if !read_attempts.is_empty() {
            m.field(key!(readAttempts), read_attempts)?;
        }
        if *provenance {
            m.field(key!(readKeys), read_keys)?;
        }
        m.field(key!(verb), verb)?;
        m.end()
    }
}

// Dynamic keys (branch IDs and item numbers) must be escaped by serde_json.
fn object(
    out: &mut impl io::Write,
    entries: impl Iterator<Item = (impl AsRef<str>, impl Canonical)>,
) -> serde_json::Result<()> {
    raw(out, b"{")?;
    for (i, (key, value)) in entries.enumerate() {
        if i > 0 {
            raw(out, b",")?;
        }
        serde_json::to_writer(&mut *out, key.as_ref())?;
        raw(out, b":")?;
        value.emit(out)?;
    }
    raw(out, b"}")
}

impl Canonical for Ordered<'_, BTreeMap<String, Run>> {
    fn emit(&self, out: &mut impl io::Write) -> serde_json::Result<()> {
        object(out, self.0.iter().map(|(k, v)| (k, Ordered(v))))
    }
}

fn array(
    out: &mut impl io::Write,
    elements: impl Iterator<Item = impl Canonical>,
) -> serde_json::Result<()> {
    raw(out, b"[")?;
    for (n, x) in elements.enumerate() {
        if n > 0 {
            raw(out, b",")?;
        }
        x.emit(out)?;
    }
    raw(out, b"]")
}
impl Canonical for Ordered<'_, VecDeque<Frame>> {
    fn emit(&self, out: &mut impl io::Write) -> serde_json::Result<()> {
        array(out, self.0.iter().map(Ordered))
    }
}

impl<'a, T> Canonical for Ordered<'a, Vec<T>>
where
    Ordered<'a, T>: Canonical,
{
    fn emit(&self, out: &mut impl io::Write) -> serde_json::Result<()> {
        array(out, self.0.iter().map(Ordered))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Encoding, FailurePolicy, Flow, Options, Outcome, Phase, Stage, Verb};
    use serde_json::{Value, json};
    use std::sync::Arc;

    fn pause(out: Outcome) -> Checkpoint {
        let Outcome::Paused(cp) = out else {
            panic!("missing pause")
        };
        cp
    }

    fn compare(cp: &Checkpoint) {
        let mut old = serde_json::to_value(cp).unwrap();
        old["integrity"] = json!(0);
        let bytes = serde_json::to_vec(&old).unwrap();
        if *SORTED {
            let mut canonical = vec![];
            Ordered(cp).emit(&mut canonical).unwrap();
            assert_eq!(canonical, bytes);
        }
        let expected = bytes.iter().fold(0xcbf29ce484222325u64, |x, &b| {
            (x ^ u64::from(b)).wrapping_mul(1099511628211)
        });
        assert_eq!(checksum(cp).unwrap(), expected);
    }

    #[test]
    fn old_checkpoint_bytes_cover_all_optional_record_fields() -> crate::Result<()> {
        let mut cp = pause(
            Flow::new()
                .pausable("ask", |_| Ok(Some(json!("?"))), |_, _| Ok(()))
                .start(Options::default())?,
        );
        let root = cp.frames_mut().front_mut().unwrap();
        root.run.record.commit_log.push(Bundle {
            began_at: Some(0),
            phase: Some(Phase::Repeat),
            runtime_stage_id: "test#0".into(),
            tags: vec!["one".into()],
            untracked_sources: vec!["args".into()],
            outside_inputs: Some(json!({"β":"\n","n":-1.25,"z":u64::MAX})),
            redacted_paths: vec!["private".into()],
            overwrite: serde_json::from_value(json!({"a":42})).unwrap(),
            updates: serde_json::from_value(json!({"b":{"k":false}})).unwrap(),
            trace: vec![Write {
                path: "a".into(),
                verb: Verb::Set,
                read_keys: vec!["b".into()],
                read_attempts: vec!["c".into()],
                derivation: Some(json!({"key":"source"})),
                provenance: true,
            }],
        });
        compare(&cp);
        cp.version = 1;
        compare(&cp);
        Ok(())
    }

    #[test]
    fn old_order_matches_queued_items_including_double_digit_indices() -> crate::Result<()> {
        for encoding in [Encoding::Full, Encoding::Delta] {
            let opts = Options {
                encoding,
                max_concurrency: 3,
                ..Options::default()
            };
            let flow = Flow::new()
                .stage("seed", |s| {
                    s.set("xs", json!([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]))
                })
                .parallel_for_each(
                    "each",
                    "xs",
                    "out",
                    12,
                    FailurePolicy::BestEffort,
                    |_, i| {
                        Ok(Flow::new().stage("stage", move |s| {
                            if i == 3 {
                                return Err(Error("expected".into()));
                            }
                            if i != 4 {
                                s.interrupt("q")?;
                            }
                            s.set("done", true)
                        }))
                    },
                );
            let cp = pause(flow.start(opts.clone())?);
            let retained = cp.clone();
            assert!(Arc::ptr_eq(&cp.frames, &retained.frames));
            compare(&cp);
            let saved = cp.save()?;
            let again = pause(flow.resume(cp, json!(true), opts)?);
            assert_eq!(retained.save()?, saved);
            assert_eq!(retained.paused_stage_id, "each~0/stage");
            assert_eq!(again.paused_stage_id, "each~1/stage");
            compare(&again);
        }
        Ok(())
    }

    #[test]
    fn mount_branch_waits_and_prior_answers_use_original_order() -> crate::Result<()> {
        let child = Flow::new().fork(vec![
            Stage::new("done", |s| s.set("ok", true)),
            Stage::new("one", |s| {
                let a = s.interrupt("first")?;
                let b = s.interrupt("second")?;
                s.set("both", json!([a, b]))
            }),
            Stage::new("two", |s| s.interrupt("third").map(|_| ())),
        ]);
        let flow = Flow::new().subflow("outer", child, &[], &[]);
        let mut out = flow.start(Options::reference_defaults())?;
        for reply in [json!(null), json!("λ"), json!(true)] {
            let cp = pause(out);
            compare(&cp);
            out = flow.resume_saved(&cp.save()?, reply, Options::reference_defaults())?;
        }
        assert_eq!(
            out.complete()?.children["outer"].state["runs"]["outer/one"]["both"],
            json!([Value::Null, "λ"])
        );
        Ok(())
    }
}
