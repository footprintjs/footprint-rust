//! Compare the Phase Q scoped-thread caller with a reusable set of workers.
//! Arguments: Phase Q manifest, row directory, session number (1..=3).
#[allow(dead_code)]
#[path = "support/workloads.rs"]
mod bench;
#[path = "support/datasets.rs"]
mod datasets;
#[path = "support/pool.rs"]
mod pool;

use bench::{Case, Family};
use datasets::{Dataset, read_rows};
use footprint_rs::{Result, strategy::WorkloadInfo};
use pool::{Group, METHODS, prepare};
use serde_json::json;
use std::{env, fs, path::Path, sync::Arc, time::Instant};

fn run(case: &Case, group: Group, session: usize, index: usize) -> Result<()> {
    let plan = group.policy().select(&case.info)?;
    let mut order = METHODS;
    // Reproducible permutation, then a balanced rotation over all positions.
    let mut seed = (session * 1009 + index + 1) as u64;
    for i in (1..order.len()).rev() {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        order.swap(i, ((seed >> 32) as usize) % (i + 1));
    }
    let n = case.info.items;
    let bytes: usize = case.rows[..n].iter().map(Vec::len).sum();
    for method in order {
        prepare(case, group, method)?.measure(case)?;
    }
    for block in 1..=order.len() {
        for (position, method) in order.iter().copied().enumerate() {
            // One-shot includes spawning and joining. Exclude verification
            // and final replay in every mode, as in the Phase Q timer.
            let start = Instant::now();
            let one = prepare(case, group, method)?;
            let setup_ns = start.elapsed().as_nanos();
            let first = one.measure(case)?;
            let end = Instant::now();
            drop(one);
            let shutdown_ns = end.elapsed().as_nanos();

            let reused = prepare(case, group, method)?;
            reused.measure(case)?;
            let warm = [
                reused.measure(case)?,
                reused.measure(case)?,
                reused.measure(case)?,
            ];
            drop(reused);
            println!(
                "{}",
                json!({
                    "session":session,"family":case.family,"n":n,"bytes":bytes,"max_item":case.info.bytes_per_item,
                    "group":group,"plan":plan,"method":method,"block":block,"position":position,
                    "setup_ns":setup_ns,"first":first,"shutdown_ns":shutdown_ns,"warm":warm
                })
            );
        }
        order.rotate_left(1);
    }
    Ok(())
}

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().collect();
    assert_eq!(
        args.len(),
        4,
        "expected manifest, input directory and session number"
    );
    let data: Vec<Dataset> = serde_json::from_slice(&fs::read(&args[1])?)?;
    let session: usize = args[3].parse()?;
    assert!((1..=3).contains(&session));
    let mut index = 0;
    for dataset in data {
        let family = dataset.family;
        let name = serde_json::to_value(family)?;
        let name = name.as_str().unwrap();
        let rows = Arc::new(read_rows(&Path::new(&args[2]).join(format!("{name}.bin")))?);
        assert_eq!(rows.iter().map(Vec::len).sum::<usize>(), dataset.bytes);
        assert_eq!(rows.iter().map(Vec::len).max(), Some(dataset.max_row));
        assert_eq!(dataset.cases.last().unwrap().n, rows.len());
        for prefix in dataset.cases {
            let n = prefix.n;
            assert!(n > 0 && n <= rows.len());
            let mut info = WorkloadInfo::new(format!("{name}-{}", dataset.sha256), n);
            info.bytes_per_item = rows[..n].iter().map(Vec::len).max();
            let case = Case {
                info,
                family,
                expected: prefix.expected,
                rows: Arc::clone(&rows),
            };
            for group in [Group::Direct, Group::Fixed, Group::Automatic] {
                if matches!(group, Group::Automatic) && !matches!(family, Family::Docs) {
                    continue;
                }
                run(&case, group, session, index)?;
                index += 1;
            }
        }
    }
    Ok(())
}
