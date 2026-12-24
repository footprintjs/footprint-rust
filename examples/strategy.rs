//! One process handles one range or one review. The host saves the returned
//! checkpoint string before calling the next process. See scripts/strategy.mjs.
#[path = "support/planned.rs"]
mod planned;
use footprint_rs::{Checkpoint, Encoding, Error, Options, Outcome, strategy::Execution};
use planned::review::Dataset;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    io,
    sync::{Arc, Mutex},
};

#[derive(Deserialize)]
struct Request {
    encoding: Encoding,
    checkpoint: Option<String>,
    answer: Option<bool>,
    fail_at: Option<usize>,
    /// None uses the automatic 250-item replay bound. Explicit sizes force a plan.
    group: Option<usize>,
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let req: Request = serde_json::from_reader(io::stdin().lock())?;
    let dataset = Dataset::Wide;
    let mut info = planned::info(dataset);
    let config = match req.group {
        None => {
            info.max_replay = Some(250);
            Execution::auto()
        }
        Some(size) => Execution::batched(size),
    };
    let seen = Arc::new(Mutex::new(None));
    let observed = seen.clone();
    let flow = planned::scoring(config, dataset, info, None, move |range| {
        if req.fail_at == Some(range.start) {
            return Err(Error("simulated worker failure".into()));
        }
        assert!(
            observed
                .lock()
                .unwrap()
                .replace([range.start, range.end])
                .is_none()
        );
        Ok(())
    })?
    .pausable(
        "review",
        |s| {
            Ok(Some(
                json!({"id":"approve","count":s.value(planned::TOTAL)?.review_count}),
            ))
        },
        |s, answer| {
            s.set(
                "approved",
                answer
                    .as_bool()
                    .ok_or_else(|| Error("approval required".into()))?,
            )
        },
    )
    .stage("finish", |s| {
        let approved = s.read("approved")?.as_bool().unwrap();
        s.set("decision", if approved { "accepted" } else { "rejected" })
    });
    let opts = Options {
        encoding: req.encoding,
        ..Options::default()
    };
    let result = if let Some(saved) = req.checkpoint {
        let point = Checkpoint::load(saved.as_bytes())?;
        let answer = match (point.paused_stage_id.as_str(), req.answer) {
            ("score", None) => point.pause_data.clone(),
            ("review", Some(answer)) => json!(answer),
            _ => return Err("unexpected answer".into()),
        };
        flow.resume(point, answer, opts)
    } else {
        if req.answer.is_some() {
            return Err("early approval".into());
        }
        flow.start(opts)
    };
    let mut response = match result {
        Ok(Outcome::Paused(cp)) => {
            json!({"checkpoint":String::from_utf8(cp.save()?)?,"question":cp.pause_data})
        }
        Ok(Outcome::Complete(run)) => {
            assert_eq!(run.record.replay()?, run.state);
            json!({"state":run.state,"record":run.record})
        }
        Err(error) => json!({"error":error.to_string()}),
    };
    response["range"] = seen.lock().unwrap().map_or(Value::Null, |r| json!(r));
    println!("{response}");
    Ok(())
}
