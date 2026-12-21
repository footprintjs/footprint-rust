//! Answer ownership for a single invocation of an interruptible stage.
//! Checkpoint state is private. Questions and answers never enter the event stream.
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Answered {
    pub question: Value,
    pub answer: Value,
}

fn id(question: &Value) -> Option<&str> {
    question.get("id").and_then(Value::as_str)
}

// JSON object order is immaterial. Numeric spelling is immaterial within the
// portable range, so 1.0 and 1 identify the same question after a round trip.
fn equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(a), Value::Number(b)) => {
            a == b
                || ((a.is_f64() || b.is_f64())
                    && a.as_f64()
                        .is_some_and(|v| v.abs() <= 9_007_199_254_740_991.)
                    && a.as_f64() == b.as_f64())
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len() && a.iter().all(|(k, v)| b.get(k).is_some_and(|w| equal(v, w)))
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(v, w)| equal(v, w))
        }
        _ => left == right,
    }
}

fn matches(a: &Value, b: &Value) -> bool {
    match (id(a), id(b)) {
        (None, None) => equal(a, b),
        (x, y) => x == y,
    }
}

// A fresh instance per attempt keeps retries independent. Only the questions
// reached on this pass are carried into another checkpoint.
pub(crate) struct Answers {
    incoming: Option<Answered>,
    earlier: Vec<Answered>,
    retained: Vec<Answered>,
}
impl Answers {
    pub fn start(history: &[Answered]) -> Option<Box<Self>> {
        let (incoming, earlier) = history.split_last()?;
        Some(Box::new(Self {
            incoming: Some(incoming.clone()),
            earlier: earlier.to_vec(),
            retained: Vec::new(),
        }))
    }
    pub fn unused(&self) -> bool {
        self.incoming.is_some()
    }
    pub fn take(&mut self, question: &Value) -> Option<Value> {
        let new = self.incoming.as_ref()?;
        if matches(question, &new.question) {
            let new = self.incoming.take()?;
            let answer = new.answer.clone();
            self.retained.push(new);
            return Some(answer);
        }
        if let Some(index) = self
            .earlier
            .iter()
            .position(|a| matches(question, &a.question))
        {
            let past = self.earlier.remove(index);
            let answer = past.answer.clone();
            self.retained.push(past);
            return Some(answer);
        }
        let new = self.incoming.take()?;
        if id(question).is_some() || id(&new.question).is_some() {
            // The prompt changed to another named question. Keep the original
            // answer for its own question and pause for the one just reached.
            self.retained.push(new);
            return None;
        }
        // A changing anonymous prompt may take this answer exactly once.
        // Its identity is ambiguous, so it cannot supply a future replay.
        Some(new.answer)
    }
    pub fn retained(self) -> Vec<Answered> {
        self.retained
    }
}
