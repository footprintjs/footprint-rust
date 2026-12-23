//! A saved child has a private occurrence ID outside the portable Run.
//! Keep paths in wire order while loading. A fresh flat frame already owns
//! all its keys and IDs in order, so saving can borrow them from the run.
use super::Frame;
use crate::{Error, Run};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{MapAccess, Visitor},
    ser::{SerializeMap, SerializeStruct},
};
use std::{collections::BTreeMap, fmt};

#[derive(Clone, Debug)]
pub(crate) enum Placements {
    BorrowChildren,
    Saved(Vec<(String, String)>),
}

pub(super) fn placements(run: &Run) -> Placements {
    if run.children.values().all(|child| child.children.is_empty()) {
        return Placements::BorrowChildren;
    }
    fn visit(run: &Run, prefix: &str, out: &mut BTreeMap<String, String>) {
        for (key, child) in &run.children {
            let path = format!("{prefix}{key}");
            if !child.children.is_empty() {
                visit(child, &format!("{path}\u{1f}"), out);
            }
            if let Some(id) = &child.placement {
                out.insert(path, id.clone());
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(run, "", &mut out);
    Placements::Saved(out.into_iter().collect())
}

impl<'de> Deserialize<'de> for Placements {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Paths;
        impl<'de> Visitor<'de> for Paths {
            type Value = Placements;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map from child path to occurrence ID")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut input: A) -> Result<Placements, A::Error> {
                let mut pairs = Vec::new();
                while let Some(pair) = input.next_entry::<String, String>()? {
                    pairs.push(pair);
                }
                // Reordered JSON or duplicate keys must have the same semantics
                // as the original BTreeMap, including last writer wins.
                if !pairs.windows(2).all(|p| p[0].0 < p[1].0) {
                    let mut ordered = BTreeMap::new();
                    ordered.extend(pairs);
                    pairs = ordered.into_iter().collect();
                }
                Ok(Placements::Saved(pairs))
            }
        }
        d.deserialize_map(Paths)
    }
}

pub(super) struct Paths<'a>(pub &'a Frame);

impl Serialize for Paths<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match &self.0.placements {
            Placements::Saved(paths) => s.collect_map(paths.iter().map(|(k, v)| (k, v))),
            Placements::BorrowChildren => {
                let mut out = s.serialize_map(None)?;
                for (key, child) in &self.0.run.children {
                    if let Some(id) = &child.placement {
                        out.serialize_entry(key, id)?;
                    }
                }
                out.end()
            }
        }
    }
}

impl Serialize for Frame {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let Self {
            pc,
            run,
            address,
            placement,
            waits,
            branch_results,
            items,
            placements: _,
        } = self;
        let count = 6 + usize::from(branch_results.is_some()) + usize::from(items.is_some());
        let mut frame = s.serialize_struct("Frame", count)?;
        frame.serialize_field("pc", pc)?;
        frame.serialize_field("run", run)?;
        frame.serialize_field("address", address)?;
        frame.serialize_field("placement", placement)?;
        frame.serialize_field("waits", waits)?;
        if let Some(results) = branch_results {
            frame.serialize_field("branch_results", results)?;
        }
        if let Some(items) = items {
            frame.serialize_field("items", items)?;
        }
        frame.serialize_field("placements", &Paths(self))?;
        frame.end()
    }
}

impl Placements {
    pub(crate) fn restore(self, run: &mut Run) -> crate::Result<()> {
        let Placements::Saved(paths) = self else {
            return Ok(());
        };
        let children = &mut run.children;
        if children.len() == paths.len()
            && children
                .keys()
                .zip(paths.iter())
                .all(|(k, (p, _))| k == p && !p.contains('\u{1f}'))
        {
            for (child, (_, id)) in children.values_mut().zip(paths) {
                child.placement = Some(id);
            }
        } else {
            for (path, id) in paths {
                let child = path
                    .split('\u{1f}')
                    .try_fold(&mut *run, |r, k| r.children.get_mut(k))
                    .ok_or_else(|| Error("missing saved child placement".into()))?;
                child.placement = Some(id);
            }
        }
        Ok(())
    }
}
