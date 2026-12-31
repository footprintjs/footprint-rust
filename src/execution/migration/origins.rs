//! Keep references to the recorded inputs. A replayed list cannot tell us
//! which duplicates disappeared, or which write supplied a masked item.
use super::masked::{agrees, marker, union};
use crate::{Record, Verb, scope::primitive};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct Origins<'a>(BTreeMap<String, Series<'a>>);

#[derive(Default)]
pub(super) struct Series<'a> {
    // Each position is local to the set, merge or append payload that wrote it.
    items: Vec<(usize, &'a Value)>,
    release_end: usize,
    draft_start: usize,
    draft_end: usize,
}

impl<'a> Origins<'a> {
    pub fn read(record: &'a Record, masks: &[String]) -> Self {
        let mut out = Self::default();
        if masks.is_empty() {
            return out;
        }
        for (k, v) in &record.initial_state {
            out.write(k, Verb::Set, v);
        }
        for bundle in &record.commit_log {
            for row in &bundle.trace {
                let source = if row.verb == Verb::Merge {
                    &bundle.updates
                } else {
                    &bundle.overwrite
                };
                let mut parts = row.path.split('\u{1f}');
                let mut value = source.get(parts.next().unwrap());
                for segment in parts {
                    value = value.and_then(|x| x.get(segment));
                }
                let path = row.path.replace('\u{1f}', ".");
                if bundle.redacted_paths.contains(&row.path) || row.verb == Verb::Delete {
                    out.clear(&path);
                } else if let Some(payload) = value {
                    out.write(&path, row.verb, payload);
                }
            }
        }
        out.0.retain(|path, series| series.hidden(path, masks));
        out
    }

    fn clear(&mut self, path: &str) {
        self.0.remove(path);
        let prefix = format!("{path}.");
        while let Some((key, _)) = self.0.range(prefix.clone()..).next() {
            if !key.starts_with(&prefix) {
                break;
            }
            self.0.remove(&key.clone());
        }
    }

    fn write(&mut self, path: &str, verb: Verb, v: &'a Value) {
        if verb == Verb::Set {
            self.clear(path);
        }
        match v {
            Value::Array(items) => {
                let existing = self.0.contains_key(path);
                if !existing && verb != Verb::Set {
                    self.clear(path);
                }
                self.0
                    .entry(path.to_owned())
                    .or_default()
                    .extend(verb, existing, items);
            }
            Value::Object(o) => {
                self.0.remove(path);
                for (k, t) in o {
                    self.write(&format!("{path}.{k}"), verb, t);
                }
            }
            _ => self.clear(path),
        }
    }

    pub fn get(&self, path: &str) -> Option<&Series<'a>> {
        self.0.get(path)
    }
}

impl<'a> Series<'a> {
    pub(super) fn extend(&mut self, verb: Verb, existing: bool, items: &'a [Value]) {
        self.items.extend(items.iter().enumerate());
        if verb != Verb::Merge {
            return;
        }
        // Union is ordered and idempotent. All writes through the last
        // union are one input stream. Appends after it retain duplicates.
        self.release_end = self.items.len();
        if items.is_empty() {
            self.draft_start = self.items.len();
            self.draft_end = self.draft_start;
        } else if existing {
            self.draft_end = self.items.len();
        }
    }

    pub(super) fn hidden(&self, path: &str, masks: &[String]) -> bool {
        self.items
            .iter()
            .any(|(i, v)| marker(&format!("{path}.{i}"), v, masks))
    }

    pub fn candidates(&self, path: &str, masks: &[String], live: &[Value]) -> (bool, bool) {
        let fits = |start: usize, end: usize, draft: bool| {
            let Some(n) = live.len().checked_sub(self.items.len() - end) else {
                return false;
            };
            let matches =
                |i: usize, v: &Value, x: &Value| agrees(&format!("{path}.{i}"), v, x, masks);
            if !self.items[end..]
                .iter()
                .zip(&live[n..])
                .all(|(&(i, v), x)| matches(i, v, x))
            {
                return false;
            }
            let entries = &self.items[start..end];
            let aligns = |j: usize, v: &Value, x: &Value| matches(entries[j].0, v, x);
            let input = entries.iter().map(|&(i, v)| {
                let hidden = v == "REDACTED" && marker(&format!("{path}.{i}"), v, masks);
                (!hidden).then_some(v)
            });
            if draft {
                union(input, &live[..n], aligns, primitive)
            } else {
                union(input, &live[..n], aligns, |v| {
                    (!v.is_array() && !v.is_object()).then_some(v)
                })
            }
        };
        (
            fits(0, self.release_end, false),
            fits(self.draft_start, self.draft_end, true),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scope::merge_fields;
    use serde_json::json;

    // A hidden item can legitimately stand for a repeated primitive or a
    // distinct object. Equal objects can have a different item between them.
    #[test]
    fn disjoint_possible_placements_of_equal_objects_are_kept() {
        let patch = json!(["a", "a", "REDACTED", "REDACTED", {}]);
        let live = json!(["a", {}, 5, {}]);
        let mut series = Series::default();
        series.extend(Verb::Merge, false, patch.as_array().unwrap());
        assert_eq!(
            series.candidates(
                "list",
                &["list.2".into(), "list.3".into()],
                live.as_array().unwrap()
            ),
            (true, false)
        );
    }

    #[test]
    fn primitive_duplicates_and_hidden_objects_in_both_writers() {
        let alphabet = [json!("a"), json!(1), json!(1.0), json!({}), json!(["a"])];
        let masks = ["list.1".to_string(), "list.2".to_string()];
        for mut n in 0..5usize.pow(5) {
            let input: Vec<_> = (0..5)
                .map(|_| {
                    let v = alphabet[n % 5].clone();
                    n /= 5;
                    v
                })
                .collect();
            let mut seed = Value::Array(input[..3].to_vec());
            let mut patch = Value::Array(input[3..].to_vec());
            let mut old = seed.clone();
            let mut draft = seed.clone();
            super::super::released_merge(&mut old, &patch);
            merge_fields(&mut draft, &patch);
            for x in [&mut seed, &mut patch] {
                crate::inspect::mask_field("list", x, &masks);
            }
            let mut series = Series::default();
            series.extend(Verb::Set, false, seed.as_array().unwrap());
            series.extend(Verb::Merge, true, patch.as_array().unwrap());
            assert!(
                series.candidates("list", &masks, old.as_array().unwrap()).0,
                "release {input:?}"
            );
            assert!(
                series
                    .candidates("list", &masks, draft.as_array().unwrap())
                    .1,
                "draft {input:?}"
            );
        }
    }

    #[test]
    fn replacing_a_list_forgets_the_previous_source() {
        let mut origins = Origins::default();
        let old = json!(["a", "REDACTED"]);
        let next = json!(["REDACTED", "a"]);
        origins.write("box.list", Verb::Merge, &old);
        assert!(
            origins
                .get("box.list")
                .unwrap()
                .hidden("box.list", &["list.1".into()])
        );
        origins.write("box", Verb::Set, &json!(null));
        origins.write("box.list", Verb::Set, &next);
        assert!(
            !origins
                .get("box.list")
                .unwrap()
                .hidden("box.list", &["list.1".into()])
        );
    }
}
