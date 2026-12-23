//! No library feature flag. The same private code runs in the scale example.
#[path = "../examples/support/l04/mod.rs"]
mod l04;
#[path = "../examples/support/batch.rs"]
mod workload;

use footprint_rs::{Checkpoint, Encoding, Error, FailurePolicy, Flow, Options, Outcome, Run};
use l04::{Result, Scratch, Store};
use serde_json::{Value, json};
use std::{
    env, fs,
    path::Path,
    process::Command,
    sync::{Arc, Barrier, atomic::Ordering::Relaxed},
    thread,
};

fn paused(out: Outcome) -> Checkpoint {
    let Outcome::Paused(cp) = out else {
        panic!("expected a pause")
    };
    cp
}

fn checked(run: &Run, recording: bool) -> Result<()> {
    if recording {
        assert_eq!(run.record.replay()?, run.state);
    } else {
        assert!(run.record.commit_log.is_empty());
    }
    for child in run.children.values() {
        checked(child, recording)?;
    }
    Ok(())
}

#[test]
fn nested_repeated_questions_and_child_names_survive_export() -> Result<()> {
    for (encoding, recording) in [
        (Encoding::Full, true),
        (Encoding::Delta, true),
        (Encoding::Delta, false),
    ] {
        let opts = Options {
            encoding,
            recording,
            ..Options::default()
        };
        let flow = Flow::new()
            .stage("seed", |s| {
                s.set("pad", "αβ".repeat(1024))?;
                s.set("xs", json!([1, 2]))
            })
            .parallel_for_each("each", "xs", "out", 2, FailurePolicy::FailFast, |_, _| {
                Ok(Flow::new().subflow(
                    "inner",
                    Flow::new().stage("ask", |s| {
                        let a = s.interrupt(json!({"id":"a","q":"?"}))?;
                        let b = s.interrupt(json!({"id":"b","q":"?"}))?;
                        s.set("value", json!([a, b]))
                    }),
                    &[],
                    &[("result", "value")],
                ))
            })
            .item_output("each", |_, s| Ok(s["result"].clone()))
            .repeat_until("again", "each", |s| Ok(s.read("out")?[1][1] == 7));
        let scratch = Scratch::new()?;
        let mut store = Store::open(&scratch.0.join("nested"), 42, true);
        let mut lease = store.begin()?;
        let mut out = flow.start(opts.clone())?;
        let mut direct = flow.start(opts.clone())?;
        let mut restored = Vec::new();
        for step in 0..8 {
            let cp = paused(out);
            let expected = paused(direct);
            assert_eq!(cp.pause_data, expected.pause_data);
            assert_eq!(cp.paused_stage_id, expected.paused_stage_id);
            let bytes = cp.save()?;
            let seq = store.save(lease, &bytes)?;
            let exported = store.export(seq)?;
            assert!(exported == bytes);
            lease = store.claim(seq, &mut restored)?;
            assert!(restored == bytes);
            out = flow.resume_saved(&restored, json!(step), opts.clone())?;
            direct = flow.resume_saved(&expected.save()?, json!(step), opts.clone())?;
        }
        let result = out.complete()?;
        let reference = direct.complete()?;
        assert_eq!(result.state, reference.state);
        assert_eq!(result.state["out"], json!([[4, 5], [6, 7]]));
        assert_eq!(result.children.len(), 4);
        let values = |run: &Run| {
            let mut pairs: Vec<_> = run
                .children
                .values()
                .map(|item| item.children["inner"].state["value"].to_string())
                .collect();
            pairs.sort();
            pairs
        };
        assert_eq!(values(&result), values(&reference));
        checked(&result, recording)?;
        assert!(store.stats.updates > 0);
        store.finish(lease)?;
        assert!(store.claim(8, &mut restored).is_err());
    }
    Ok(())
}

#[test]
fn failed_approval_preserves_policy_and_skips_failed_projection() -> Result<()> {
    for policy in [FailurePolicy::BestEffort, FailurePolicy::FailFast] {
        let f = Flow::new()
            .stage("load", |s| {
                s.set("pad", "x".repeat(4096))?;
                s.set("xs", json!([0, 1, 2]))
            })
            .parallel_for_each("each", "xs", "out", 3, policy, |_, i| {
                Ok(Flow::new().pausable(
                    "review",
                    move |_| Ok(Some(json!(i))),
                    move |s, v| {
                        if i == 1 {
                            return Err(Error("refused".into()));
                        }
                        s.set("v", v.clone())
                    },
                ))
            })
            .item_output("each", |_, s| Ok(s["v"].clone()));
        let dir = Scratch::new()?;
        let mut store = Store::open(&dir.0.join("fail"), 3, true);
        let mut lease = Some(store.begin()?);
        let opts = Options::default();
        let mut result = f.start(opts.clone());
        for i in 0..3 {
            let bytes = paused(result?).save()?;
            let seq = store.save(lease.take().unwrap(), &bytes)?;
            let mut data = Vec::new();
            lease = Some(store.claim(seq, &mut data)?);
            assert!(bytes == data);
            result = f.resume_saved(&data, json!(i), opts.clone());
            if result.is_err() {
                break;
            }
        }
        assert!(store.stats.updates > 0);
        if policy == FailurePolicy::FailFast {
            assert_eq!(result.unwrap_err().0, "refused");
        } else {
            let r = result?.complete()?;
            assert_eq!(r.state["out"], json!([0, null, 2]));
            checked(&r, true)?;
        }
        store.finish(lease.unwrap())?;
    }
    Ok(())
}

// Use actual child processes. Only the head, the base and the latest
// update are needed for a read. Old updates are removed on publication.
#[test]
fn l04_restart_uses_only_latest_and_base() -> Result<()> {
    const LEG: &str = "FOOTPRINT_L04_LEG";
    if let Ok(step) = env::var(LEG) {
        let n: usize = step.parse()?;
        let counts = Arc::new(workload::Counts::default());
        let flow = workload::batch(counts.clone());
        let opts = Options {
            max_concurrency: 4,
            ..Options::default()
        };
        let mut store = Store::open(Path::new("batch"), 19, true);
        let (lease, out) = if n == 0 {
            (store.begin()?, flow.start(opts)?)
        } else {
            let seq = n as u64;
            let bytes = store.export(seq)?;
            let mut resumed = Vec::new();
            let lease = store.claim(seq, &mut resumed)?;
            assert!(resumed == bytes);
            let answer = json!([7, 301, 999][n - 1] + 10000);
            let out = flow.resume_saved(&resumed, answer, opts)?;
            (lease, out)
        };
        assert_eq!(
            counts.factories.load(Relaxed),
            if n == 0 { 1000 } else { 1 }
        );
        assert_eq!(counts.started.load(Relaxed), if n == 0 { 1000 } else { 0 });
        if n < 3 {
            let cp = paused(out);
            assert_eq!(cp.pause_data, [7, 301, 999][n]);
            let bytes = cp.save()?;
            let seq = store.save(lease, &bytes)?;
            assert_eq!(store.stats.updates, usize::from(n > 0));
            assert!(store.export(seq)? == bytes);
        } else {
            let run = out.complete()?;
            checked(&run, true)?;
            assert_eq!(counts.projected.load(Relaxed), 1000);
            for i in 0..1000 {
                let v = if [7, 301, 999].contains(&i) {
                    10000 + i
                } else {
                    2 * i
                };
                assert_eq!(run.state["scores"][i], v);
                assert_eq!(
                    run.children[&format!("each~{i}")]
                        .record
                        .commit_log
                        .iter()
                        .filter(|c| c.runtime_stage_id.contains("/score#"))
                        .count(),
                    1
                );
            }
            store.finish(lease)?;
        }
        return Ok(());
    }
    let dir = Scratch::new()?;
    for n in 0..4 {
        if n == 3 {
            assert!(!dir.0.join("batch/19-2.bin").exists());
            assert!(dir.0.join("batch/19-1.bin").exists());
            assert!(dir.0.join("batch/19-3.bin").exists());
        }
        let status = Command::new(env::current_exe()?)
            .current_dir(&dir.0)
            .args(["--exact", "l04_restart_uses_only_latest_and_base"])
            .env(LEG, n.to_string())
            .output()?;
        assert!(status.status.success(), "{status:?}");
    }
    Ok(())
}

fn saved_pair(dir: &Path, run: u64, value: u8) -> Result<(Store, Vec<u8>)> {
    let mut store = Store::open(dir, run, true);
    let mut bytes = vec![value; 8192];
    let one = store.save(store.begin()?, &bytes)?;
    let lease = store.claim(one, &mut Vec::new())?;
    bytes.splice(50..55, [0, 1, 2]);
    store.save(lease, &bytes)?;
    assert_eq!(store.stats.updates, 1);
    Ok((store, bytes))
}

#[test]
fn missing_mixed_or_corrupt_files_do_not_consume_the_wait() -> Result<()> {
    let dir = Scratch::new()?;
    let path = dir.0.join("one");
    let (mut store, expected) = saved_pair(&path, 1, 65)?;
    let (mut other, _) = saved_pair(&dir.0.join("two"), 2, 66)?;
    let mut out = Vec::new();
    assert!(Store::open(&path, 2, true).claim(2, &mut out).is_err());
    assert!(store.claim(1, &mut out).is_err());
    for name in ["head", "1-1.bin", "1-2.bin"] {
        let p = path.join(name);
        let original = fs::read(&p)?;
        fs::remove_file(&p)?;
        assert!(store.claim(2, &mut out).is_err());
        fs::write(&p, &original[..original.len() / 2])?;
        assert!(store.claim(2, &mut out).is_err());
        let mut damaged = original.clone();
        damaged[0] ^= 1;
        fs::write(&p, damaged)?;
        assert!(store.claim(2, &mut out).is_err());
        fs::write(&p, original)?;
    }
    let head = fs::read(path.join("head"))?;
    for (field, v) in [
        ("version", json!(9)),
        ("run", json!(2)),
        ("stored", json!(u64::MAX)),
    ] {
        let mut h: Value = serde_json::from_slice(&head)?;
        h[field] = v;
        fs::write(path.join("head"), serde_json::to_vec(&h)?)?;
        assert!(store.claim(2, &mut out).is_err());
    }
    fs::write(path.join("head"), head)?;
    let base = path.join("1-1.bin");
    let original = fs::read(&base)?;
    fs::copy(dir.0.join("two/2-1.bin"), &base)?;
    assert!(store.claim(2, &mut out).is_err());
    fs::write(base, original)?;
    let lease = store.claim(2, &mut out)?;
    assert!(out == expected);
    assert!(other.save(lease, &expected).is_err());
    Ok(())
}

#[test]
fn incompressible_edit_replaces_the_base_and_drops_obsolete_files() -> Result<()> {
    let dir = Scratch::new()?;
    let path = dir.0.join("first");
    let (mut s, _) = saved_pair(&path, 6, 65)?;
    let mut out = Vec::new();
    let lease = s.claim(2, &mut out)?;
    let fresh = vec![91; 2000];
    s.save(lease, &fresh)?;
    assert_eq!(s.stats.bases, 2);
    assert!(!path.join("6-1.bin").exists() && !path.join("6-2.bin").exists());
    let lease = s.claim(3, &mut out)?;
    assert_eq!(fresh, out);
    s.save(lease, &fresh)?;
    assert_eq!(s.stats.updates, 2);
    s.claim(4, &mut out)?;
    assert_eq!(fresh, out);
    let actual = fs::read_dir(path)?
        .map(|e| e.unwrap().metadata().unwrap().len())
        .sum::<u64>();
    assert_eq!(actual, s.stats.retained as u64);
    Ok(())
}

#[test]
fn competing_answers_and_interrupted_publication_do_not_reopen_a_claim() -> Result<()> {
    let dir = Scratch::new()?;
    let path = dir.0.join("race");
    let flow = Flow::new().pausable(
        "ask",
        |_| Ok(Some(json!("ready"))),
        |s, v| s.set("response", v.clone()),
    );
    let cp = paused(flow.start(Options::default())?);
    let mut store = Store::open(&path, 17, true);
    store.save(store.begin()?, &cp.save()?)?;
    let barrier = Barrier::new(2);
    let winners = thread::scope(|scope| {
        let compete = || {
            let mut client = Store::open(&path, 17, true);
            barrier.wait();
            client.claim(1, &mut Vec::new()).ok()
        };
        let a = scope.spawn(compete);
        let b = scope.spawn(compete);
        [a.join().unwrap(), b.join().unwrap()]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
    });
    assert_eq!(winners.len(), 1);
    // A torn candidate must not be published. The previous data is
    // recoverable for reconciliation, but cannot accept an automatic retry.
    fs::write(path.join("next-2"), b"{")?;
    assert!(
        store
            .save(winners.into_iter().next().unwrap(), &cp.save()?)
            .is_err()
    );
    let export = store.export(1)?;
    assert_eq!(cp.save()?, export);
    assert!(store.claim(1, &mut Vec::new()).is_err());
    assert!(store.claim(2, &mut Vec::new()).is_err());
    let opts = Options {
        revision: "different".into(),
        ..Options::default()
    };
    assert!(
        flow.resume_saved(&export, json!(3), opts)
            .unwrap_err()
            .0
            .contains("revision")
    );
    Ok(())
}
