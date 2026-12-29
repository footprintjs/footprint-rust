//! A single edited field can stay inline. Promote to a sorted map when a
//! second distinct key arrives. Only ambiguous edits need explicit operations on disk.
use super::Pending;
use crate::{Bundle, Run, State, Verb};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;
use std::collections::BTreeMap;

type Edits = BTreeMap<String, Option<Value>>;

#[derive(Clone, Debug)]
pub(super) enum Changes {
    One(String, Option<Value>),
    Map(Edits),
    // Preserve the original bytes for checksum validation and re-saving.
    Legacy(Edits),
}
impl Default for Changes {
    fn default() -> Self {
        Self::Map(Edits::new())
    }
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Edit<T> {
    Set(T),
    Delete,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StoredChanges {
    Map(Edits),
    Operations(Vec<(String, Edit<Value>)>),
}

// A pending input mapper has not committed yet. Its trace, when present,
// still has the last write on each key, including writes of JSON null.
#[derive(Deserialize)]
pub(super) struct StoredPending {
    changes: StoredChanges,
    bundle: Option<Bundle>,
    stop: bool,
    question: Option<Value>,
    children: Vec<(String, Run)>,
}

impl TryFrom<StoredPending> for Pending {
    type Error = String;

    fn try_from(raw: StoredPending) -> Result<Self, String> {
        let changes = match raw.changes {
            StoredChanges::Operations(rows) => {
                let mut edits = Edits::new();
                for (key, op) in rows {
                    let value = match op {
                        Edit::Set(value) => Some(value),
                        Edit::Delete => None,
                    };
                    if edits.insert(key, value).is_some() {
                        return Err("duplicate pending checkpoint edit".into());
                    }
                }
                Changes::Map(edits)
            }
            StoredChanges::Map(mut edits) => {
                let mut legacy = false;
                for (key, value) in &mut edits {
                    if value.is_some() {
                        continue;
                    }
                    legacy = true;
                    let trace = raw
                        .bundle
                        .as_ref()
                        .and_then(|b| b.trace.iter().find(|w| w.path == *key));
                    match trace.map(|write| &write.verb) {
                        Some(Verb::Delete) => (),
                        Some(Verb::Set) => *value = Some(Value::Null),
                        // A scalar merge replaces the entire value. Only an explicit
                        // null patch proves that this old pending edit kept the key.
                        Some(Verb::Merge)
                            if raw
                                .bundle
                                .as_ref()
                                .and_then(|b| b.updates.get(key))
                                .is_some_and(Value::is_null) =>
                        {
                            *value = Some(Value::Null);
                        }
                        _ => return Err("ambiguous legacy checkpoint edit: cannot distinguish null from deletion without a write trace".into()),
                    }
                }
                if legacy {
                    Changes::Legacy(edits)
                } else {
                    Changes::Map(edits)
                }
            }
        };
        Ok(Pending {
            changes,
            bundle: raw.bundle,
            stop: raw.stop,
            question: raw.question,
            children: raw.children,
            ..Default::default()
        })
    }
}

impl Serialize for Changes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if !matches!(self, Self::Legacy(_))
            && self
                .iter()
                .any(|(_, v)| matches!(v, None | Some(Value::Null)))
        {
            // An array cannot collide with any user key in the old map.
            // Old readers reject it instead of treating a null as deletion.
            return serializer.collect_seq(
                self.iter()
                    .map(|(k, v)| (k, v.as_ref().map_or(Edit::Delete, Edit::Set))),
            );
        }
        serializer.collect_map(self.iter())
    }
}

impl Changes {
    pub(super) fn upgrade(&mut self) {
        if let Self::Legacy(edits) = self {
            *self = Self::Map(std::mem::take(edits));
        }
    }
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Option<Value>)> {
        let (first, rest) = match self {
            Self::One(k, v) => (Some((k, v)), None),
            Self::Map(edits) | Self::Legacy(edits) => (None, Some(edits)),
        };
        first.into_iter().chain(rest.into_iter().flatten())
    }
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Map(m) | Self::Legacy(m) if m.is_empty())
    }
    pub fn get(&self, key: &str) -> Option<&Option<Value>> {
        match self {
            Self::One(k, v) => (k == key).then_some(v),
            Self::Map(edits) | Self::Legacy(edits) => edits.get(key),
        }
    }
    pub fn insert(&mut self, key: &str, value: Option<Value>) {
        match self {
            Self::Map(edits) if edits.is_empty() => *self = Self::One(key.to_owned(), value),
            Self::One(k, v) if k == key => *v = value,
            Self::One(k, v) => {
                let mut edits = Edits::new();
                edits.insert(std::mem::take(k), v.take());
                edits.insert(key.to_owned(), value);
                *self = Self::Map(edits);
            }
            Self::Map(edits) | Self::Legacy(edits) => {
                edits.insert(key.to_owned(), value);
            }
        }
    }
    pub fn apply(self, state: &mut State) {
        let mut apply = |key: String, change: Option<Value>| {
            if let Some(value) = change {
                state.insert(key, value);
            } else {
                state.remove(&key);
            }
        };
        match self {
            Self::One(k, v) => apply(k, v),
            Self::Map(edits) | Self::Legacy(edits) => {
                for (k, v) in edits {
                    apply(k, v)
                }
            }
        }
    }
}
