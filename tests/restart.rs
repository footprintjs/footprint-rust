//! Process-boundary test. The host keeps a confirmed file until a complete
//! replacement is available. A torn candidate must never reach a callback.
#[path = "../examples/support/batch.rs"]
mod workload;

use footprint_rs::{Checkpoint, Encoding, Flow, Options, Outcome};
use serde_json::json;
use std::{
    env, fs,
    io::Write,
    path::{Path, PathBuf},
    process::{self, Command},
    sync::{Arc, atomic::Ordering::Relaxed},
};

const INTERRUPTED: i32 = 86;
const LEG: &str = "FOOTPRINT_TEST_RESTART_LEG";
const IDS: [usize; 3] = [7, 301, 999];

struct Directory(PathBuf);
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write_new(path: &str, bytes: &[u8]) {
    let mut f = fs::File::create_new(path).unwrap();
    f.write_all(bytes).unwrap();
    f.sync_all().unwrap();
}

fn next(flow: &Flow, opts: Options, leg: usize) -> Outcome {
    if leg == 0 {
        flow.start(opts).unwrap()
    } else {
        let bytes = fs::read(format!("checked-{}", leg - 1)).unwrap();
        let id = IDS[leg - 1];
        flow.resume_saved(&bytes, json!(10000 + id), opts).unwrap()
    }
}

fn child(leg: usize, encoding: Encoding) {
    let counts = Arc::new(workload::Counts::default());
    let flow = workload::batch(counts.clone());
    let opts = Options {
        encoding,
        max_concurrency: 4,
        ..Options::default()
    };
    let out = next(&flow, opts, leg);
    assert_eq!(
        counts.factories.load(Relaxed),
        if leg == 0 { 1000 } else { 1 }
    );
    assert_eq!(
        counts.started.load(Relaxed),
        if leg == 0 { 1000 } else { 0 }
    );
    if leg < IDS.len() {
        assert_eq!(counts.projected.load(Relaxed), 0);
        let Outcome::Paused(cp) = out else {
            panic!("expected a question")
        };
        assert_eq!(cp.pause_data, IDS[leg]);
        let bytes = cp.save().unwrap();
        write_new(&format!("checked-{leg}"), &bytes);
        // Exit without unwinding while copying the saved image to a replica.
        // The complete checkpoint is the independent control.
        write_new(&format!("partial-{leg}"), &bytes[..bytes.len() / 2]);
        process::exit(INTERRUPTED);
    }
    let run = out.complete().unwrap();
    assert_eq!(counts.projected.load(Relaxed), 1000);
    assert_eq!(run.children.len(), 1000);
    for i in 0..1000 {
        let expected = if IDS.contains(&i) { 10000 + i } else { 2 * i };
        assert_eq!(run.state["scores"][i], expected);
        let item = &run.children[&format!("each~{i}")];
        assert_eq!(item.record.replay().unwrap(), item.state);
        assert_eq!(
            item.record
                .commit_log
                .iter()
                .filter(|b| b.runtime_stage_id.contains("/score#"))
                .count(),
            1
        );
    }
    assert_eq!(run.record.replay().unwrap(), run.state);
}

fn check_leg(dir: &Path, leg: usize, mode: &str) {
    let result = Command::new(env::current_exe().unwrap())
        .args(["--exact", "restart_after_partial_copy", "--nocapture"])
        .env(LEG, format!("{mode}-{leg}"))
        .current_dir(dir)
        .output()
        .unwrap();
    let paused = leg < IDS.len();
    assert_eq!(
        result.status.code(),
        Some(if paused { INTERRUPTED } else { 0 }),
        "{result:?}"
    );
    if paused {
        let partial = fs::read(dir.join(format!("partial-{leg}"))).unwrap();
        let checked = fs::read(dir.join(format!("checked-{leg}"))).unwrap();
        assert_eq!(partial, checked[..checked.len() / 2]);
        assert!(Checkpoint::load(&partial).is_err());
        let counts = Arc::new(workload::Counts::default());
        assert!(
            workload::batch(counts.clone())
                .resume_saved(&partial, json!(0), Options::default())
                .is_err()
        );
        assert_eq!(counts.factories.load(Relaxed), 0);
        assert_eq!(Checkpoint::load(&checked).unwrap().pause_data, IDS[leg]);
    } else {
        assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
    }
}

#[test]
fn restart_after_partial_copy() {
    if let Ok(value) = env::var(LEG) {
        let (mode, leg) = value.split_once('-').unwrap();
        child(
            leg.parse().unwrap(),
            if mode == "full" {
                Encoding::Full
            } else {
                Encoding::Delta
            },
        );
        return;
    }
    for mode in ["full", "delta"] {
        let dir = env::temp_dir().join(format!("footprint-resume-{}-{mode}", process::id()));
        fs::create_dir(&dir).unwrap();
        let _cleanup = Directory(dir.clone());
        for leg in 0..=IDS.len() {
            check_leg(&dir, leg, mode);
        }
    }
}
