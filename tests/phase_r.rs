//! Synthetic controls for the reusable pool example on all three host families.
#[allow(dead_code)]
#[path = "../examples/support/workloads.rs"]
mod bench;
#[path = "../examples/support/pool.rs"]
mod pool;
use bench::{Case, Family, TOTAL};
use footprint_rs::{Error, FailureKind, Options, Outcome, Result, strategy::WorkloadInfo};
use pool::{Group, METHODS, Method, Pool, Ready, prepare};
use std::{
    cell::RefCell,
    collections::HashSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    thread,
};

fn fixture(n: usize) -> Case {
    let mut info = WorkloadInfo::new("image-contrast-v1", n);
    info.bytes_per_item = Some(4);
    Case {
        family: Family::Image,
        rows: Arc::new(vec![vec![1, 25, 22, 60]; n]),
        expected: [1, 3, 65, 2].map(|v| v * n as u64),
        info,
    }
}

#[test]
fn same_four_threads_handle_repeated_calls_and_join_on_drop() -> Result<()> {
    struct Exit(Arc<AtomicUsize>);
    impl Drop for Exit {
        fn drop(&mut self) {
            self.0.fetch_add(1, SeqCst);
        }
    }
    thread_local! {static EXIT: RefCell<Option<Exit>>=const {RefCell::new(None)};}
    let exited = Arc::new(AtomicUsize::new(0));
    let pool = Pool::new()?;
    let mut original = None;
    for _ in 0..5 {
        let ids = Arc::new(Mutex::new(HashSet::new()));
        let seen = Arc::clone(&ids);
        let finished = Arc::clone(&exited);
        let result = pool.run(0..16, move |p| {
            EXIT.with(|e| {
                e.borrow_mut().get_or_insert_with(|| Exit(finished));
            });
            seen.lock().unwrap().insert(thread::current().id());
            Ok([p.len() as u64, 0, 0, 0])
        })?;
        assert_eq!(result, [16, 0, 0, 0]);
        let ids = ids.lock().unwrap().clone();
        assert_eq!(ids.len(), 4);
        assert_eq!(&ids, original.get_or_insert_with(|| ids.clone()));
        assert_eq!(exited.load(SeqCst), 0);
    }
    drop(pool);
    assert_eq!(exited.load(SeqCst), 4);
    Ok(())
}

#[test]
fn every_mode_matches_counts_and_exact_save_schedule() -> Result<()> {
    for (family, row, counts) in [
        (Family::Image, vec![1, 25, 22, 60], [1, 3, 65, 2]),
        (
            Family::Json,
            br#"{"members":{"a":{}},"documentation":"abc"}"#.to_vec(),
            [1, 1, 0, 3],
        ),
        (Family::Words, b"Red\nOwl\n".to_vec(), [2, 0, 2, 2]),
        (Family::Docs, b"{\"x\":1}\n".to_vec(), [1, 1, 1, 2]),
    ] {
        let mut case = fixture(251);
        case.family = family;
        case.info.bytes_per_item = Some(row.len());
        case.rows = Arc::new(vec![row; 251]);
        case.expected = counts.map(|v| v * 251);
        for group in [Group::Direct, Group::Fixed] {
            for method in METHODS {
                let prepared = prepare(&case, group, method)?;
                let sample = prepared.measure(&case)?;
                let saved = matches!(prepared, Ready::Recorded(_)) && matches!(group, Group::Fixed);
                assert_eq!(sample.saves, usize::from(saved));
                assert_eq!(sample.written > 0, saved);
                assert_eq!(sample.actual, case.expected);
            }
        }
    }
    Ok(())
}

#[test]
fn saved_ranges_cross_worker_strategies_in_both_directions() -> Result<()> {
    let case = fixture(501);
    for (first, other) in [
        (Method::Flow4, Method::FlowPool),
        (Method::FlowPool, Method::Flow4),
    ] {
        let Ready::Recorded(initial) = prepare(&case, Group::Fixed, first)? else {
            unreachable!()
        };
        let Outcome::Paused(cp) = initial.flow.unwrap().start(Options::default())? else {
            panic!()
        };
        assert_eq!(cp.pause_data["next"], 250);
        let bytes = cp.save()?;
        let Ready::Recorded(wrong) = prepare(&case, Group::Direct, other)? else {
            unreachable!()
        };
        assert!(
            wrong
                .flow
                .unwrap()
                .resume_saved(&bytes, cp.pause_data.clone(), Options::default())
                .is_err()
        );
        let Ready::Recorded(new) = prepare(&case, Group::Fixed, other)? else {
            unreachable!()
        };
        let flow = new.flow.unwrap();
        let Outcome::Paused(next) = flow.resume_saved(&bytes, cp.pause_data, Options::default())?
        else {
            panic!()
        };
        assert_eq!(next.pause_data["next"], 500);
        let run = flow
            .resume_saved(&next.save()?, next.pause_data, Options::default())?
            .complete()?;
        assert_eq!(run.value(TOTAL)?, case.expected);
        assert_eq!(run.record.replay()?, run.state);
    }
    Ok(())
}

#[test]
fn simultaneous_submissions_keep_separate_replies() -> Result<()> {
    let pool = Pool::new()?;
    thread::scope(|s| {
        for client in 1..=6 {
            let shared = &pool;
            s.spawn(move || {
                for n in [2usize, 3, 4, 7, 13, 31, 100, 101] {
                    let actual = shared
                        .run(1..n + 1, move |part| {
                            thread::yield_now();
                            Ok([part.len() as u64 * client, part.sum::<usize>() as u64, 0, 0])
                        })
                        .unwrap();
                    assert_eq!(actual, [n as u64 * client, (n * (n + 1) / 2) as u64, 0, 0]);
                }
            });
        }
    });
    Ok(())
}

#[test]
fn error_and_panic_drain_siblings_before_pool_reuse() -> Result<()> {
    let pool = Pool::new()?;
    for panic in [false, true] {
        let completed = Arc::new(AtomicUsize::new(0));
        let done = Arc::clone(&completed);
        let err = pool
            .run(0..4, move |r| {
                if r.start == 0 {
                    assert!(!panic, "intentional panic");
                    return Err(Error("rejected".into()));
                }
                if r.start == 3 {
                    thread::sleep(std::time::Duration::from_millis(2));
                }
                done.fetch_add(1, SeqCst);
                Ok([90; 4])
            })
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            if panic {
                "count worker panicked"
            } else {
                "rejected"
            }
        );
        assert_eq!(completed.load(SeqCst), 3);
        assert_eq!(pool.run(0..4, |_| Ok([1; 4]))?, [4; 4]);
    }
    Ok(())
}

#[test]
fn invalid_json_in_later_range_fails_without_another_checkpoint() -> Result<()> {
    let mut case = fixture(254);
    case.family = Family::Json;
    case.info.bytes_per_item = Some(4);
    let mut rows = vec![b"{}".to_vec(); 254];
    rows[251] = b"oops".to_vec();
    case.rows = Arc::new(rows);
    for method in [Method::Flow4, Method::FlowPool] {
        let Ready::Recorded(trial) = prepare(&case, Group::Fixed, method)? else {
            unreachable!()
        };
        let flow = trial.flow.unwrap();
        let Outcome::Paused(cp) = flow.start(Options::default())? else {
            panic!()
        };
        assert_eq!(cp.pause_data["next"], 250);
        let bytes = cp.save()?;
        let err = flow
            .resume_saved(&bytes, cp.pause_data, Options::default())
            .expect_err("bad input");
        assert_eq!(err.kind(), FailureKind::Invalid);
    }
    Ok(())
}

#[test]
fn empty_and_single_item_ranges_stay_on_the_caller() -> Result<()> {
    let pool = Pool::new()?;
    assert_eq!(pool.run(0..0, |_| panic!("no job"))?, [0; 4]);
    let here = thread::current().id();
    let one = pool.run(3..4, move |r| {
        assert_eq!(thread::current().id(), here);
        assert_eq!(r, 3..4);
        Ok([1; 4])
    })?;
    assert_eq!(one, [1; 4]);
    Ok(())
}

#[test]
fn automatic_byte_bound_applies_to_both_worker_strategies() -> Result<()> {
    let mut case = fixture(45);
    // Same conservative row bound as the large scan without its private data.
    case.info.bytes_per_item = Some(3_018_739);
    for method in [Method::Flow1, Method::Flow4, Method::FlowPool] {
        let ready = prepare(&case, Group::Automatic, method)?;
        let sample = ready.measure(&case)?;
        assert_eq!(sample.saves, 2);
        assert_eq!(sample.actual, case.expected);
    }
    Ok(())
}
