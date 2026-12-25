//! Shared scenarios for two allocators and old/new compatibility probes.
use footprint_rs::{Checkpoint, Encoding, Flow, Options, Outcome, Result, Run, State};
use serde_json::{Value, json};
use std::{hint::black_box, path::Path};

const FIELDS: [&str; 8] = ["a", "b", "c", "d", "e", "f", "g", "h"];

#[derive(Clone, Copy)]
enum Work {
    Counter,
    Wide,
    Grow,
    Replace,
    Children,
}

impl Work {
    fn name(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Wide => "wide",
            Self::Grow => "growth",
            Self::Replace => "replace",
            Self::Children => "children",
        }
    }

    fn plain(self) -> Vec<i64> {
        match self {
            Self::Counter => {
                let mut v = 0;
                for _ in 0..128 {
                    v = black_box(v) + 1;
                }
                vec![v]
            }
            Self::Wide => {
                let mut values = vec![0; 8];
                for i in 0..32 {
                    for (j, x) in values.iter_mut().enumerate() {
                        *x = black_box(i) * 8 + j as i64;
                    }
                }
                values
            }
            Self::Grow => {
                let mut values: Vec<_> = (0..512).collect();
                for i in 512..544 {
                    values.push(black_box(i));
                }
                values
            }
            Self::Replace => {
                let mut last = Vec::new();
                for i in 0..32 {
                    last = black_box((0..256).map(|j| i + j).collect());
                }
                last
            }
            Self::Children => {
                let mut v = 0;
                for _ in 0..64 {
                    v = black_box(v) + 1;
                }
                vec![v]
            }
        }
    }

    fn flow(self) -> Flow {
        let mut f = Flow::new();
        match self {
            Self::Counter => {
                for i in 0..64 {
                    f = f.stage(format!("step{i}"), |s| {
                        let n = s.get("n").and_then(Value::as_i64).unwrap_or(0);
                        s.set("n", n + 1)
                    });
                }
                f = f.repeat_until("limit", "step0", |s| Ok(s.integer("n")? == 128));
            }
            Self::Wide => {
                for i in 0..32 {
                    f = f.stage(format!("wide{i}"), move |s| {
                        for (j, key) in FIELDS.iter().enumerate() {
                            s.set(key, i * 8 + j)?;
                        }
                        Ok(())
                    });
                }
            }
            Self::Grow => {
                f = f.stage("seed", |s| s.set("data", (0..512).collect::<Vec<_>>()));
                for i in 512..544 {
                    f = f.stage(format!("grow{i}"), move |s| {
                        s.batch_array("data", |a| a.push(i.into()))
                    });
                }
            }
            Self::Replace => {
                for i in 0..32 {
                    f = f.stage(format!("replace{i}"), move |s| {
                        s.set("data", (0..256).map(|j| i + j).collect::<Vec<_>>())
                    });
                }
            }
            Self::Children => {
                f = f.stage("seed", |s| s.set("n", 0));
                for i in 0..64 {
                    let child = Flow::new().stage("add", |s| {
                        let n = s.integer("input")?;
                        s.set("n", n + 1)
                    });
                    f = f.subflow(format!("child{i}"), child, &[("input", "n")], &[("n", "n")]);
                }
            }
        }
        f
    }

    fn expected(self) -> State {
        let value = match self {
            Self::Counter => json!({"n":128}),
            Self::Wide => json!({"a":248,"b":249,"c":250,"d":251,"e":252,"f":253,"g":254,"h":255}),
            Self::Grow => json!({"data":(0..544).collect::<Vec<_>>()}),
            Self::Replace => json!({"data":(31..287).collect::<Vec<_>>()}),
            Self::Children => json!({"n":64}),
        };
        value.as_object().unwrap().clone()
    }
}

fn check(run: &Run, recorded: bool) -> Result<()> {
    if recorded {
        assert_eq!(run.record.replay()?, run.state);
    }
    for child in run.children.values() {
        check(child, recorded)?;
    }
    Ok(())
}

pub trait Meter {
    fn sample<T>(
        &self,
        work: &str,
        mode: &str,
        step: &str,
        repeat: usize,
        run: impl FnMut() -> Result<T>,
    ) -> Result<()>;
}

fn paused(flow: &Flow, options: &Options) -> Result<Checkpoint> {
    match flow.start(options.clone())? {
        Outcome::Paused(point) => Ok(point),
        Outcome::Complete(_) => panic!("expected checkpoint"),
    }
}

// Each build writes ten checkpoints and complete records. The opposite
// build must load, serialize and continue them unchanged.
fn exchange(
    path: &Path,
    id: &str,
    write: bool,
    point: &Checkpoint,
    finished: &Run,
    flow: &Flow,
    opts: &Options,
) -> Result<()> {
    let file = path.join(format!("{id}.json"));
    let record = path.join(format!("{id}-run.json"));
    if write {
        std::fs::write(file, point.save()?).unwrap();
        std::fs::write(record, serde_json::to_vec(finished).unwrap()).unwrap();
    } else {
        let bytes = std::fs::read(file).unwrap();
        let cp = Checkpoint::load(&bytes)?;
        assert_eq!(cp.save()?, bytes);
        let output = flow.resume(cp, json!(true), opts.clone())?.complete()?;
        check(&output, true)?;
        let expected = std::fs::read(record).unwrap();
        assert_eq!(serde_json::to_vec(&output).unwrap(), expected);
        assert_eq!(serde_json::to_vec(finished).unwrap(), expected);
    }
    Ok(())
}

pub fn run(meter: &impl Meter) -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    assert!(args.len() == 1 || args.len() == 3 && matches!(args[1].as_str(), "write" | "read"));
    let timing = args.len() == 1;
    for task in [
        Work::Counter,
        Work::Wide,
        Work::Grow,
        Work::Replace,
        Work::Children,
    ] {
        let id = task.name();
        let flow = task.flow();
        let waiting = task.flow().pausable(
            "approval",
            |_| Ok(Some(json!("continue"))),
            |s, v| s.set("ok", v.clone()),
        );
        let expected = task.expected();
        let plain = task.plain();
        let projected = match task {
            Work::Wide => FIELDS.map(|k| expected[k].as_i64().unwrap()).to_vec(),
            Work::Grow | Work::Replace => serde_json::from_value(expected["data"].clone()).unwrap(),
            _ => vec![expected["n"].as_i64().unwrap()],
        };
        assert_eq!(plain, projected);
        if timing {
            meter.sample(id, "plain", "run", 500, || Ok(black_box(task).plain()))?;
        }
        for mode in ["off", "full", "delta"] {
            let opts = Options {
                recording: mode != "off",
                encoding: if mode == "delta" {
                    Encoding::Delta
                } else {
                    Encoding::Full
                },
                ..Options::default()
            };
            let direct = flow.run_with(opts.clone())?;
            assert_eq!(direct.state, expected);
            check(&direct, opts.recording)?;
            if timing {
                meter.sample(id, mode, "run", 12, || flow.run_with(opts.clone()))?;
            }
            if !opts.recording {
                continue;
            }
            let cp = paused(&waiting, &opts)?;
            assert_eq!(cp.state(), Some(&expected));
            let bytes = cp.save()?;
            let loaded = Checkpoint::load(&bytes)?;
            assert_eq!(loaded.save()?, bytes);
            let finish = waiting
                .resume_saved(&bytes, json!(true), opts.clone())?
                .complete()?;
            let mut accepted = expected.clone();
            accepted.insert("ok".into(), true.into());
            assert_eq!(finish.state, accepted);
            check(&finish, true)?;
            if timing {
                println!(
                    "{}",
                    json!({"work":id,"mode":mode,"checkpoint":bytes.len(),"record":serde_json::to_vec(&direct).unwrap().len()})
                );
                meter.sample(id, mode, "pause", 4, || paused(&waiting, &opts))?;
                meter.sample(id, mode, "save", 8, || cp.save())?;
                meter.sample(id, mode, "verify", 8, || cp.verify())?;
                meter.sample(id, mode, "load", 4, || Checkpoint::load(&bytes))?;
                meter.sample(id, mode, "resume", 4, || {
                    waiting.resume_saved(&bytes, json!(true), opts.clone())
                })?;
            } else {
                exchange(
                    Path::new(&args[2]),
                    &format!("{id}-{mode}"),
                    args[1] == "write",
                    &cp,
                    &finish,
                    &waiting,
                    &opts,
                )?;
            }
        }
    }
    Ok(())
}
