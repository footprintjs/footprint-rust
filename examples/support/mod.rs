//! Test adapter only. The native library has no knowledge of fixture instructions.
use footprint_rs::{Error, Flow, Scope, Stage};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Step {
    Stage(Action),
    Choice {
        id: String,
        decide: Vec<Rule>,
        fallback: String,
        branches: Vec<Action>,
    },
    Fork {
        fork: Vec<Action>,
    },
    Loop {
        id: String,
        #[serde(rename = "loopTo")]
        target: String,
        until: Test,
    },
    Mount {
        id: String,
        input: Fields,
        subflow: Vec<Action>,
        output: Fields,
    },
}
type Fields = BTreeMap<String, String>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Action {
    id: String,
    ops: Vec<Op>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "lowercase", deny_unknown_fields)]
enum Op {
    Set {
        key: String,
        value: Value,
    },
    Merge {
        key: String,
        value: Value,
    },
    Append {
        key: String,
        value: Vec<Value>,
    },
    Delete {
        key: String,
    },
    Copy {
        key: String,
        from: String,
    },
    Add {
        key: String,
        from: String,
        value: i64,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Test {
    key: String,
    gte: i64,
}
#[derive(Deserialize)]
pub struct Rule {
    #[serde(flatten)]
    test: Test,
    then: String,
}

impl Action {
    fn stage(self) -> Stage {
        Stage::new(self.id, move |scope| {
            for op in &self.ops {
                op.apply(scope)?;
            }
            Ok(())
        })
    }
}

impl Op {
    fn apply(&self, s: &mut Scope<'_>) -> footprint_rs::Result<()> {
        match self {
            Self::Set { key, value } => s.set(key, value.clone()),
            Self::Merge { key, value } => s.merge(key, value.clone()),
            Self::Append { key, value } => s.append(key, value.clone()),
            Self::Delete { key } => s.delete(key),
            Self::Copy { key, from } => {
                let value = s.read(from)?.clone();
                s.set(key, value)
            }
            Self::Add { key, from, value } => {
                let sum = s
                    .integer(from)?
                    .checked_add(*value)
                    .ok_or_else(|| Error("integer overflow".into()))?;
                s.set(key, sum)
            }
        }
    }
}

fn pairs(map: &Fields) -> Vec<(&str, &str)> {
    map.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect()
}

pub fn build(steps: Vec<Step>) -> Flow {
    steps
        .into_iter()
        .fold(Flow::new(), |flow, step| match step {
            Step::Stage(action) => flow.then(action.stage()),
            Step::Choice {
                id,
                decide,
                fallback,
                branches,
            } => flow.decide(
                id,
                move |s| {
                    for rule in &decide {
                        if s.integer(&rule.test.key)? >= rule.test.gte {
                            return Ok(rule.then.clone());
                        }
                    }
                    Ok(fallback.clone())
                },
                branches.into_iter().map(Action::stage).collect(),
            ),
            Step::Fork { fork } => flow.fork(fork.into_iter().map(Action::stage).collect()),
            Step::Loop { id, target, until } => {
                flow.repeat_until(id, target, move |s| Ok(s.integer(&until.key)? >= until.gte))
            }
            Step::Mount {
                id,
                input,
                subflow,
                output,
            } => {
                let child = subflow
                    .into_iter()
                    .fold(Flow::new(), |f, a| f.then(a.stage()));
                flow.subflow(id, child, &pairs(&input), &pairs(&output))
            }
        })
}
