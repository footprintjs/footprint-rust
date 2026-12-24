//! Local benchmark. Arguments are the manifest, row directory and session
//! number (1..=3). Optionally supply previous plain serial times in manifest
//! order to run only the separate recovery experiment.
#[path = "support/workloads.rs"]
mod bench;
use bench::{Case, Counts, Family, MODES, Mode, replay_limit};
use footprint_rs::strategy::WorkloadInfo;
use serde::Deserialize;
use serde_json::json;
use std::{env, fs, path::Path, sync::Arc, time::Instant};

#[derive(Deserialize)]
struct Prefix {
    n: usize,
    expected: Counts,
}
#[derive(Deserialize)]
struct Dataset {
    family: Family,
    cases: Vec<Prefix>,
    bytes: usize,
    max_row: usize,
    sha256: String,
}

fn read_rows(path: &Path) -> std::io::Result<Vec<Vec<u8>>> {
    let bytes = fs::read(path)?;
    let mut input = bytes.as_slice();
    let mut rows = Vec::new();
    while !input.is_empty() {
        let Some((header, body)) = input.split_first_chunk::<4>() else {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        };
        input = body;
        let n = u32::from_le_bytes(*header) as usize;
        if n == 0 || n > input.len() {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        rows.push(input[..n].to_vec());
        input = &input[n..];
    }
    Ok(rows)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().collect();
    assert!(
        (4..=5).contains(&args.len()),
        "expected manifest, directory, session and optional previous serial timings"
    );
    let data: Vec<Dataset> = serde_json::from_slice(&fs::read(&args[1])?)?;
    let session: usize = args[3].parse()?;
    assert!((1..=3).contains(&session));
    let prior: Option<Vec<u128>> = args
        .get(4)
        .map(|p| -> Result<_, Box<dyn std::error::Error>> {
            Ok(serde_json::from_slice(&fs::read(p)?)?)
        })
        .transpose()?;
    let mut index = 0;
    for dataset in data {
        let family = dataset.family;
        let name = serde_json::to_value(family)?;
        let path = Path::new(&args[2]).join(format!("{}.bin", name.as_str().unwrap()));
        let rows = Arc::new(read_rows(&path)?);
        assert_eq!(rows.iter().map(Vec::len).sum::<usize>(), dataset.bytes);
        assert_eq!(rows.iter().map(Vec::len).max(), Some(dataset.max_row));
        assert_eq!(dataset.cases.last().unwrap().n, rows.len());
        for prefix in dataset.cases {
            let n = prefix.n;
            assert!(n > 0 && n <= rows.len());
            let bytes = rows[..n].iter().map(Vec::len).sum::<usize>();
            let mut info =
                WorkloadInfo::new(format!("{}-{}", name.as_str().unwrap(), dataset.sha256), n);
            info.bytes_per_item = rows[..n].iter().map(Vec::len).max();
            if let Some(prev) = &prior {
                info.max_replay = Some(replay_limit(n, prev[index]));
            }
            let case = Case {
                family,
                rows: Arc::clone(&rows),
                info,
                expected: prefix.expected,
            };
            let recovery = [Mode::Candidate];
            let modes = if prior.is_some() {
                recovery.as_slice()
            } else {
                MODES.as_slice()
            };
            for block in 0..=7 {
                let mut order = modes.to_vec();
                order.rotate_left((block + session * 3 + index) % modes.len());
                if (session + index).is_multiple_of(2) {
                    order.reverse();
                }
                for (position, mode) in order.into_iter().enumerate() {
                    let start = Instant::now();
                    let trial = case.prepare(mode)?;
                    let setup_ns = start.elapsed().as_nanos();
                    if block == 0 {
                        case.measure(&trial)?;
                        continue;
                    }
                    let samples = [
                        case.measure(&trial)?,
                        case.measure(&trial)?,
                        case.measure(&trial)?,
                    ];
                    println!(
                        "{}",
                        json!({
                            "session":session,"family":family,"n":n,"bytes":bytes,
                            "max_item":case.info.bytes_per_item,"replay":case.info.max_replay,
                            "mode":mode,"plan":trial.plan,"workers":trial.workers,"pilot_ns":trial.pilot_ns,
                            "setup_ns":setup_ns,"block":block,"position":position,"samples":samples
                        })
                    );
                }
            }
            index += 1;
        }
    }
    if let Some(prev) = prior {
        assert_eq!(prev.len(), index);
    }
    Ok(())
}
