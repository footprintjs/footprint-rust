//! A positional mask belongs to the original patch. It may move, or
//! disappear, when 0.2.0 removes duplicate primitives. Only compare evidence.
//! Neither the live list nor an inferred hidden value becomes a recorded edit.
use crate::inspect::matches_key;
use serde_json::Value;
use std::collections::HashMap;

// Keep the mask anchored to the source position, even when the entire
// object moves. An unmasked sibling must still agree exactly.
pub(super) fn marker(path: &str, v: &Value, masks: &[String]) -> bool {
    match v {
        Value::Array(a) => a
            .iter()
            .enumerate()
            .any(|(i, v)| marker(&format!("{path}.{i}"), v, masks)),
        Value::Object(o) => o
            .iter()
            .any(|(k, v)| marker(&format!("{path}.{k}"), v, masks)),
        _ => v == "REDACTED" && masks.iter().any(|m| matches_key(m, path)),
    }
}

pub(super) fn agrees(path: &str, public: &Value, private: &Value, masks: &[String]) -> bool {
    if public == private {
        return true;
    }
    match (public, private) {
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter().all(|(k, v)| {
                    b.get(k)
                        .is_some_and(|t| agrees(&format!("{path}.{k}"), v, t, masks))
                })
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .enumerate()
                    .all(|(i, (v, t))| agrees(&format!("{path}.{i}"), v, t, masks))
        }
        _ => public == "REDACTED" && masks.iter().any(|m| matches_key(m, path)),
    }
}

// Only a source-proven mask can make list positions uncertain. A public
// marker and a private duplicate can collapse at *different* indices even
// when both outputs have the same length.
pub(super) fn remember(
    path: &str,
    public: &Value,
    live: &Value,
    origins: &super::origins::Origins<'_>,
    guards: &mut Vec<String>,
) {
    match (public, live) {
        (Value::Object(a), Value::Object(b)) => {
            for (k, v) in a {
                if let (Some(t), Some(child)) = (b.get(k), origins.get(k)) {
                    remember(&format!("{path}.{k}"), v, t, child, guards);
                }
            }
        }
        (Value::Array(a), Value::Array(b)) if origins.series().is_some() => {
            for (i, t) in b.iter().enumerate() {
                protect(&format!("{path}.{i}"), a.get(i), t, guards);
            }
        }
        _ => {}
    }
}

// Only collect paths, never copy any private data into public history.
fn protect(path: &str, public: Option<&Value>, live: &Value, guards: &mut Vec<String>) {
    match (public, live) {
        (Some(Value::Object(a)), Value::Object(b)) if a.keys().eq(b.keys()) => {
            for (k, v) in a {
                protect(&format!("{path}.{k}"), Some(v), &b[k], guards)
            }
        }
        (Some(Value::Array(a)), Value::Array(b)) if a.len() == b.len() => {
            for (i, t) in b.iter().enumerate() {
                protect(&format!("{path}.{i}"), a.get(i), t, guards)
            }
        }
        (Some(v), _) if v == live && v != "REDACTED" => {}
        _ => guards.push(path.to_owned()),
    }
}

fn primitive(v: &Value) -> bool {
    !v.is_array() && !v.is_object()
}

// Track the live prefixes the patch could have produced.
// A hidden element adds one entry or repeats a primitive already present.
// The first visible occurrence of a primitive must be at its unique position.
pub(super) fn union<'v, K: Eq + std::hash::Hash>(
    patch: impl Iterator<Item = Option<&'v Value>>,
    live: &'v [Value],
    aligns: impl Fn(usize, &Value, &Value) -> bool,
    key: impl Fn(&'v Value) -> Option<K>,
) -> bool {
    let mut positions = HashMap::new();
    for (i, v) in live.iter().enumerate() {
        if let Some(k) = key(v)
            && positions.insert(k, i).is_some()
        {
            return false;
        }
    }
    let first = live.iter().position(primitive).unwrap_or(live.len());
    let mut ranges = vec![(0, 0)];
    let mut next: Vec<(usize, usize)> = Vec::new();
    for (source, entry) in patch.enumerate() {
        next.clear();
        // Each range is a set of reachable prefix lengths. Keep gaps when
        // matching a visible composite has ruled out an interior position.
        let mut keep = |lo: usize, hi: usize| {
            if lo > hi {
                return;
            }
            if let Some((_, end)) = next.last_mut()
                && lo <= *end + 1
            {
                *end = (*end).max(hi);
            } else {
                next.push((lo, hi));
            }
        };
        match entry {
            None => {
                for &(lo, hi) in &ranges {
                    keep(lo + usize::from(lo <= first), (hi + 1).min(live.len()));
                }
            }
            Some(v) if primitive(v) => {
                let Some(&i) = positions.get(&key(v).expect("primitive")) else {
                    return false;
                };
                for &(lo, hi) in &ranges {
                    if i < hi || (i == hi && live[i] == *v) {
                        keep(lo.max(i + 1), hi.max(i + 1));
                    }
                }
            }
            Some(v) => {
                for &(lo, hi) in &ranges {
                    for i in lo..=hi {
                        if live.get(i).is_some_and(|t| aligns(source, v, t)) {
                            keep(i + 1, i + 1);
                        }
                    }
                }
            }
        }
        if next.is_empty() {
            return false;
        }
        std::mem::swap(&mut ranges, &mut next);
    }
    ranges.last().is_some_and(|&(_, hi)| hi == live.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashSet;

    fn candidates(
        path: &str,
        masks: &[String],
        live: &[Value],
        old: &[Value],
        patch: &[Value],
    ) -> Option<(bool, bool)> {
        let mut replay = Value::Null;
        super::super::released_merge(&mut replay, &Value::Array(patch.to_vec()));
        assert_eq!(replay.as_array().unwrap(), old);
        let mut s = super::super::origins::Series::default();
        s.extend(crate::Verb::Merge, false, patch);
        s.hidden(path, masks)
            .then(|| s.candidates(path, masks, live))
    }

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

    #[test]
    fn a_hidden_child_does_not_hide_a_contradiction_in_its_sibling() {
        let public = json!({"safe":1,"password":"REDACTED"});
        for (safe, valid) in [(1, true), (2, false)] {
            let private = json!({"safe":safe,"password":"private"});
            let votes = candidates(
                "list",
                &["list.2.password".into()],
                &[json!("a"), private],
                &[json!("a"), public.clone()],
                &[json!("a"), json!("a"), public.clone()],
            );
            assert_eq!(votes, Some((valid, false)));
        }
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
                        union(
                            input.iter().map(Option::as_ref),
                            output,
                            |_, a, b| a == b,
                            |v| primitive(v).then_some(v)
                        ),
                        valid.contains(output),
                        "{input:?} -> {output:?}"
                    );
                }
            }
        }
    }
}
