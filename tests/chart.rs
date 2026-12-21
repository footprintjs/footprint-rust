use footprint_rs::{Chart, Error, EventKind, Journal, Options, Result, Retry, WorkerObserver};
use serde::Serialize;
use std::{
    sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[test]
fn non_clone_data_moves_and_both_branches_can_borrow_it() -> Result<()> {
    struct Chunk<'a>(&'a [u32]);
    let data = vec![9; 4096];
    let gate = Barrier::new(2);
    let length = data.len();
    let chart = Chart::<Chunk<'_>>::new()
        .then_projected("buffer", Ok, |c| c.0.len())
        .fork(
            ("count", |c| {
                gate.wait();
                Ok(c.0.len())
            }),
            ("sum", |c| {
                gate.wait();
                Ok(c.0.iter().sum::<u32>())
            }),
        )
        .then("join", |(n, sum)| Ok(sum as usize / n))
        .branch(
            "check",
            |&average| average == 9,
            ("ok", |average| Ok(Some(average))),
            ("wrong", |_| panic!("unexpected branch")),
        );
    let result = chart.run(Chunk(&data))?;
    assert_eq!(result.output, Some(9));
    assert_eq!(result.run.state["buffer"], length);
    assert_eq!(result.run.record.replay()?, result.run.state);
    assert_eq!(
        result.run.record.last_writer("runs.count.value"),
        Some("count#1")
    );
    assert_eq!(result.run.record.commit_log[5].trace[0].read_keys, ["runs"]);
    assert!(chart.to_mermaid().contains("check"));
    Ok(())
}
#[test]
fn disabled_recording_never_serializes_values() -> Result<()> {
    struct Expensive(u64);
    impl Serialize for Expensive {
        fn serialize<S: serde::Serializer>(&self, _: S) -> std::result::Result<S::Ok, S::Error> {
            panic!("no recording requested")
        }
    }
    let chart = Chart::new()
        .then("load", |v| Ok(Expensive(v)))
        .then_projected("pass", Ok, |_: &Expensive| -> u64 {
            panic!("projection should not run")
        })
        .then("finish", |value| Ok(value.0 + 2));
    let r = chart.run_with(
        40,
        Options {
            recording: false,
            ..Default::default()
        },
    )?;
    assert_eq!(r.output, 42);
    assert!(r.run.record.commit_log.is_empty());
    assert!(r.run.state.is_empty());
    Ok(())
}
#[test]
fn borrowed_retry_input_and_owned_loop_values() -> Result<()> {
    let journal = Journal::default();
    let worker = WorkerObserver::new(2, journal.clone())?;
    let chart = Chart::new()
        .retry("fetch", Retry::new(2), |x: &String, ctx| {
            if ctx.attempt().number == 1 {
                return Err(Error("again".into()));
            }
            Ok(x.len())
        })
        .repeat_until("count", |n| Ok(n + 1), |&n| n >= 5);
    let r = chart.run_with(
        String::from("hi"),
        Options::default().observe(worker.clone()),
    )?;
    worker.drain()?;
    assert_eq!(journal.of_kind(EventKind::Retry).len(), 1);
    assert_eq!(journal.of_kind(EventKind::Commit).len(), 4);
    assert_eq!(r.output, 5);
    assert_eq!(r.run.record.replay()?, r.run.state);
    assert_eq!(r.run.record.commit_log[3].trace[0].read_keys, ["count"]);
    assert!(
        chart
            .run_with(
                "hi".into(),
                Options {
                    max_iterations: 2,
                    ..Default::default()
                }
            )
            .is_err()
    );
    Ok(())
}
#[test]
fn branch_errors_stop_before_the_join() {
    let chart = Chart::<i32>::new()
        .fork(
            ("a", |_| Err::<u32, _>(Error("fail".into()))),
            ("b", |v| Ok(*v)),
        )
        .then("join", |_| -> Result<()> {
            panic!("join should not execute")
        });
    assert_eq!(chart.run(0).unwrap_err().0, "fail");
}
#[test]
fn chart_is_reusable_and_borrows_its_configuration() -> Result<()> {
    let count = AtomicUsize::new(0);
    let chart = Chart::<i32>::new().then("visit", |n| {
        count.fetch_add(1, Ordering::SeqCst);
        Ok(n + 1)
    });
    std::thread::scope(|s| {
        let jobs: Vec<_> = (0..8)
            .map(|n| {
                let chart = &chart;
                s.spawn(move || assert_eq!(chart.run(n).unwrap().output, n + 1))
            })
            .collect();
        for job in jobs {
            job.join().unwrap()
        }
    });
    assert_eq!(count.load(Ordering::SeqCst), 8);
    assert!(
        chart
            .run_with(1, Options::default().timeout(Duration::ZERO))
            .is_err()
    );
    Ok(())
}
#[test]
fn invalid_names_fail_before_running_user_code() {
    let chart = Chart::<u8>::new()
        .then("x", |_| -> Result<u8> { panic!() })
        .then("x", Ok);
    assert!(chart.run(1).is_err());
}

#[test]
fn composing_charts_can_share_or_isolate_their_records() -> Result<()> {
    let child = Chart::new().then_async("scale", async |n: i32| Ok(n * 2));
    let suffix = Chart::new().then("show", |n: i32| Ok(n.to_string()));
    let chart = Chart::new()
        .then("scale", |n: i32| Ok(n + 1))
        .subchart("child", child)
        .pipe(suffix);
    let execution = chart.run(20)?;
    assert_eq!(execution.output, "42");
    assert_eq!(execution.run.record.replay()?, execution.run.state);
    let child = execution.run.subflow("child").unwrap();
    assert_eq!(child.state["scale"], 42);
    assert_eq!(child.record.last_writer("scale"), Some("child/scale#2"));
    assert_eq!(child.record.replay()?, child.state);
    assert!(
        chart
            .run_with(
                20,
                Options {
                    max_depth: 0,
                    ..Default::default()
                }
            )
            .is_err()
    );
    Ok(())
}
