//! Live edits and record replay use exactly the same merge operation.
use serde_json::{Map, Value};
use std::collections::HashSet;

pub(crate) fn merge_fields(target: &mut Value, patch: &Value) {
    match patch {
        Value::Object(fields) => {
            if !target.is_object() {
                let mut object = Map::new();
                if let Value::Array(items) = target {
                    for (index, value) in items.drain(..).enumerate() {
                        object.insert(index.to_string(), value);
                    }
                }
                *target = Value::Object(object);
            }
            for (key, field) in fields {
                merge_fields(&mut target[key], field);
            }
        }
        Value::Array(incoming) if !incoming.is_empty() && target.is_array() => {
            let mut seen = HashSet::new();
            let mut combined = Vec::new();
            for value in target.as_array().into_iter().flatten().chain(incoming) {
                if primitive(value).is_none_or(|key| seen.insert(key)) {
                    combined.push(value.clone());
                }
            }
            *target = Value::Array(combined);
        }
        _ => *target = patch.clone(),
    }
}

// Compare numbers by value without converting large integer keys to a float.
// Composite JSON values describe separate occurrences, even when equal.
#[derive(Eq, Hash, PartialEq)]
pub(crate) enum Primitive<'a> {
    Null,
    Bool(bool),
    Integer(i128),
    Float(u64),
    Text(&'a str),
}

pub(crate) fn primitive(value: &Value) -> Option<Primitive<'_>> {
    Some(match value {
        Value::Null => Primitive::Null,
        Value::Bool(v) => Primitive::Bool(*v),
        Value::String(s) => Primitive::Text(s),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Primitive::Integer(i.into())
            } else if let Some(u) = n.as_u64() {
                Primitive::Integer(u.into())
            } else {
                let x = n.as_f64()?;
                if x.fract() == 0.0 && (i64::MIN as f64..=u64::MAX as f64).contains(&x) {
                    Primitive::Integer(x as i128)
                } else {
                    Primitive::Float(x.to_bits())
                }
            }
        }
        Value::Array(_) | Value::Object(_) => return None,
    })
}
