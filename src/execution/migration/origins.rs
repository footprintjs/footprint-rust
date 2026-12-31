//! Keep references to the recorded inputs. A replayed list cannot tell us
//! which duplicates disappeared, or which write supplied a masked item.
use super::masked::{agrees, marker, union};
use crate::{Record, Verb, scope::primitive};
use serde_json::Value;
use std::collections::BTreeMap;

// Index by actual JSON segments. A literal "box.list" and a list inside
// "box" can share a mask, but neither can erase the other's history.
#[derive(Default)]
pub(super) struct Origins<'a> {
    fields: BTreeMap<&'a str, Self>,
    list: Option<Series<'a>>,
}

impl<'a> Origins<'a> {
    pub fn read(record: &'a Record, masks: &[String]) -> Self {
        let mut out = Self::default();
        if masks.is_empty() {
            return out;
        }
        for (k, v) in &record.initial_state {
            out.child(k).write(Verb::Set, v);
        }
        for bundle in &record.commit_log {
            for row in &bundle.trace {
                let source = if row.verb == Verb::Merge {
                    &bundle.updates
                } else {
                    &bundle.overwrite
                };
                let mut node = &mut out;
                let mut parts = row.path.split('\u{1f}');
                let root = parts.next().unwrap();
                node = node.child(root);
                let mut value = source.get(root);
                for segment in parts {
                    node = node.child(segment);
                    value = value.and_then(|x| x.get(segment));
                }
                if bundle.redacted_paths.contains(&row.path) || row.verb == Verb::Delete {
                    *node = Self::default();
                } else if let Some(payload) = value {
                    node.write(row.verb, payload);
                }
            }
        }
        out.retain_hidden("", masks);
        out
    }

    fn child(&mut self, key: &'a str) -> &mut Self {
        self.fields.entry(key).or_default()
    }
    pub fn get(&self, key: &str) -> Option<&Self> {
        self.fields.get(key)
    }
    pub fn series(&self) -> Option<&Series<'a>> {
        self.list.as_ref()
    }

    fn retain_hidden(&mut self, path: &str, masks: &[String]) -> bool {
        self.fields.retain(|k, v| {
            if path.is_empty() {
                v.retain_hidden(k, masks)
            } else {
                v.retain_hidden(&format!("{path}.{k}"), masks)
            }
        });
        if self.list.as_ref().is_some_and(|s| !s.hidden(path, masks)) {
            self.list = None;
        }
        self.list.is_some() || !self.fields.is_empty()
    }

    fn write(&mut self, verb: Verb, v: &'a Value) {
        if verb == Verb::Set {
            *self = Self::default();
        }
        match v {
            Value::Array(items) => {
                self.fields.clear();
                let existing = self.list.is_some();
                self.list
                    .get_or_insert_default()
                    .extend(verb, existing, items);
            }
            Value::Object(o) => {
                self.list = None;
                for (k, t) in o {
                    self.child(k).write(verb, t);
                }
            }
            _ => *self = Self::default(),
        }
    }
}

#[derive(Default)]
pub(super) struct Series<'a> {
    // Each position is local to the set, merge or append payload that wrote it.
    items: Vec<(usize, &'a Value)>,
    release_end: usize,
    draft_start: usize,
    draft_end: usize,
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
        origins.child("box").child("list").write(Verb::Merge, &old);
        assert!(
            origins
                .get("box")
                .unwrap()
                .get("list")
                .unwrap()
                .series()
                .unwrap()
                .hidden("box.list", &["list.1".into()])
        );
        origins.child("box").write(Verb::Set, &Value::Null);
        assert!(origins.get("box").unwrap().get("list").is_none());
        origins.child("box").child("list").write(Verb::Set, &next);
        assert!(!origins.retain_hidden("", &["list.1".into()]));
    }
}
