//! A single edited field can stay inline. Promote to a sorted map when a
//! second distinct key arrives. Saved mappers still see an ordinary map.
use crate::State;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;
use std::collections::BTreeMap;

type Edits = BTreeMap<String, Option<Value>>;

#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Edits")]
pub(super) enum Changes {
    One(String, Option<Value>),
    Map(Edits),
}
impl Default for Changes {
    fn default() -> Self {
        Self::Map(Edits::new())
    }
}
impl From<Edits> for Changes {
    fn from(edits: Edits) -> Self {
        Self::Map(edits)
    }
}
impl Serialize for Changes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.iter())
    }
}
impl Changes {
    pub fn iter(&self) -> impl Iterator<Item = (&String, &Option<Value>)> {
        let (first, rest) = match self {
            Self::One(k, v) => (Some((k, v)), None),
            Self::Map(edits) => (None, Some(edits)),
        };
        first.into_iter().chain(rest.into_iter().flatten())
    }
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Map(m) if m.is_empty())
    }
    pub fn get(&self, key: &str) -> Option<&Option<Value>> {
        match self {
            Self::One(k, v) => (k == key).then_some(v),
            Self::Map(edits) => edits.get(key),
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
            Self::Map(edits) => {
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
            Self::Map(edits) => {
                for (k, v) in edits {
                    apply(k, v)
                }
            }
        }
    }
}
