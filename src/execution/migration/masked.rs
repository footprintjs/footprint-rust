//! A positional mask belongs to the original patch. It may move, or
//! disappear, when 0.2.0 removes duplicate primitives. Only compare evidence.
//! Neither the live list nor an inferred hidden value becomes a recorded edit.
use crate::inspect::matches_key;
use serde_json::Value;
use std::collections::HashMap;

/// For a newly created list the draft kept the patch unchanged. Check that
/// relationship before using its original positions as evidence.
pub(super) fn candidates(
    path: &str,
    masks: &[String],
    live: &[Value],
    old: &[Value],
    patch: &[Value],
) -> Option<(bool, bool)> {
    if masks.is_empty() {
        return None;
    }
    let hidden = |i: usize, v: &Value| {
        v == "REDACTED" && masks.iter().any(|m| matches_key(m, &format!("{path}.{i}")))
    };
    if !patch.iter().enumerate().any(|(i, v)| hidden(i, v)) {
        return None;
    }
    let mut reduced = Value::Null;
    super::released_merge(&mut reduced, &Value::Array(patch.to_vec()));
    if reduced.as_array()?.as_slice() != old {
        return None;
    }
    let draft = patch.len() == live.len()
        && patch
            .iter()
            .enumerate()
            .all(|(i, v)| hidden(i, v) || v == &live[i]);
    let visible = patch
        .iter()
        .enumerate()
        .map(|(i, v)| (!hidden(i, v)).then_some(v));
    Some((released(visible, live), draft))
}

fn primitive(v: &Value) -> bool {
    !v.is_array() && !v.is_object()
}

// Track the shortest and longest live prefix the patch could have produced.
// A hidden element adds one entry or repeats a primitive already present.
// The first visible occurrence of a primitive must be at its unique position.
fn released<'v>(patch: impl Iterator<Item = Option<&'v Value>>, live: &[Value]) -> bool {
    let mut positions = HashMap::new();
    for (i, v) in live.iter().enumerate() {
        if primitive(v) && positions.insert(v, i).is_some() {
            return false;
        }
    }
    let first = live.iter().position(primitive).unwrap_or(live.len());
    let (mut lo, mut hi) = (0, 0);
    for entry in patch {
        match entry {
            None => {
                if lo <= first {
                    lo += 1;
                }
                hi = (hi + 1).min(live.len());
            }
            Some(v) if primitive(v) => {
                let Some(&i) = positions.get(v) else {
                    return false;
                };
                if i > hi {
                    return false;
                }
                lo = lo.max(i + 1);
                hi = hi.max(i + 1);
            }
            Some(v) => {
                // Objects and arrays never collapse. Do not guess between
                // disjoint placements of equal composites.
                let mut matches = (lo..=hi).filter(|&i| live.get(i) == Some(v));
                let Some(start) = matches.next() else {
                    return false;
                };
                let mut end = start;
                for i in matches {
                    if i != end + 1 {
                        return false;
                    }
                    end = i;
                }
                lo = start + 1;
                hi = end + 1;
            }
        }
        if lo > hi {
            return false;
        }
    }
    hi == live.len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashSet;

    #[test]
    fn a_literal_label_is_only_hidden_at_the_recorded_path() {
        let live = json!(["a", "wrong"]);
        let patch = json!(["a", "a", "REDACTED"]);
        let old = json!(["a", "REDACTED"]);
        let votes = |mask: &str| {
            candidates(
                "box.list",
                &[mask.into()],
                live.as_array().unwrap(),
                old.as_array().unwrap(),
                patch.as_array().unwrap(),
            )
        };
        assert_eq!(votes("other.2"), None);
        assert_eq!(votes("list.1"), None);
        assert_eq!(votes("*.list.2"), Some((true, false)));
        let bad = json!(["changed", "wrong"]);
        assert_eq!(
            candidates(
                "list",
                &["list.2".into()],
                bad.as_array().unwrap(),
                old.as_array().unwrap(),
                patch.as_array().unwrap()
            ),
            Some((false, false))
        );
    }

    // Exhaustively compare the prefix algorithm with independent enumeration
    // of each hidden input over a small alphabet of primitive values.
    #[test]
    fn masked_primitive_evidence_matches_all_short_lists() {
        let alphabet = [json!("a"), Value::Null, json!("REDACTED")];
        let list = |mut n: usize, len: u32| {
            (0..len)
                .map(|_| {
                    let v = alphabet[n % 3].clone();
                    n /= 3;
                    v
                })
                .collect::<Vec<_>>()
        };
        let outputs = (0..=3)
            .flat_map(|len| (0..3usize.pow(len)).map(move |i| list(i, len)))
            .collect::<Vec<_>>();
        for len in 0..=4 {
            let mut possible = HashMap::<Vec<Option<Value>>, HashSet<Vec<Value>>>::new();
            for n in 0..3usize.pow(len) {
                let raw = list(n, len);
                let mut stored = Vec::new();
                for v in &raw {
                    if !stored.contains(v) {
                        stored.push(v.clone());
                    }
                }
                for bits in 0..1usize << len {
                    let input = raw
                        .iter()
                        .enumerate()
                        .map(|(i, v)| (bits & (1 << i) == 0).then(|| v.clone()))
                        .collect();
                    possible.entry(input).or_default().insert(stored.clone());
                }
            }
            for (input, valid) in possible {
                for output in &outputs {
                    assert_eq!(
                        released(input.iter().map(Option::as_ref), output),
                        valid.contains(output),
                        "{input:?} -> {output:?}"
                    );
                }
            }
        }
    }
}
