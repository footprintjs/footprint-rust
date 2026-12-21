//! Typed access to recorded state and shared native resources.
use crate::{Error, Flow, Options, Result, Run, Scope, State, check_name};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    any::{Any, TypeId, type_name},
    collections::HashMap,
    marker::PhantomData,
    sync::Arc,
};

/// A statically named field. Copying its key never copies a value of type T.
///
/// A key's type is checked by the compiler at every typed write.
/// ```compile_fail
/// use footprint_rs::{Flow, Key};
/// const COUNT: Key<u64> = Key::new("count");
/// let chart = Flow::new().stage("bad", |s| s.put(COUNT, "two"));
/// ```
pub struct Key<T> {
    name: &'static str,
    marker: PhantomData<fn(T) -> T>,
}
impl<T> Copy for Key<T> {}
impl<T> Clone for Key<T> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<T> Key<T> {
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            marker: PhantomData,
        }
    }
    pub const fn name(self) -> &'static str {
        self.name
    }
}
fn decode<'a, T: Deserialize<'a>>(name: &str, value: &'a Value) -> Result<T> {
    T::deserialize(value).map_err(|_| Error(format!("expected {} at {name}", type_name::<T>())))
}
pub(crate) fn encode<T: Serialize>(value: T) -> Result<Value> {
    serde_json::to_value(value).map_err(|e| Error(format!("cannot encode recorded value: {e}")))
}

impl Scope<'_> {
    /// Decode a tracked field. The value may borrow from the stage's state.
    pub fn value<'s, T: Deserialize<'s>>(&'s mut self, key: Key<T>) -> Result<T> {
        decode(key.name, self.read(key.name)?)
    }
    pub fn optional<'s, T: Deserialize<'s>>(&'s mut self, key: Key<T>) -> Result<Option<T>> {
        self.lookup_path(key.name)
            .map(|v| decode(key.name, v))
            .transpose()
    }
    pub fn put<T: Serialize>(&mut self, key: Key<T>, value: T) -> Result<()> {
        self.set(key.name, encode(value)?)
    }
    pub fn remove<T>(&mut self, key: Key<T>) -> Result<()> {
        self.delete(key.name)
    }
    /// Apply a fallible update. Only a successful edit produces a write.
    pub fn edit<T: Serialize + DeserializeOwned>(
        &mut self,
        key: Key<T>,
        f: impl FnOnce(&mut T) -> Result<()>,
    ) -> Result<()> {
        let mut value = self.value(key)?;
        f(&mut value)?;
        self.put(key, value)
    }
    pub fn input<'s, T: Deserialize<'s>>(&'s mut self) -> Result<T> {
        decode("input", self.args())
    }
    /// Borrow an application resource. This is an external input, so only its
    /// use is tracked. Record an artifact identifier explicitly if needed.
    pub fn resource<T: Send + Sync + 'static>(&mut self) -> Result<&T> {
        self.mark("env");
        self.ctx
            .options
            .resources
            .get::<T>()
            .ok_or_else(|| Error(format!("missing resource {}", type_name::<T>())))
    }
}
impl Run {
    pub fn value<'r, T: Deserialize<'r>>(&'r self, key: Key<T>) -> Result<T> {
        let mut parts = key.name.split('.');
        let v = self
            .state
            .get(parts.next().unwrap_or_default())
            .and_then(|v| crate::scope::descend(v, parts))
            .ok_or_else(|| Error(format!("missing field {}", key.name)))?;
        decode(key.name, v)
    }
    /// Project final state into a struct. String fields can borrow the run.
    pub fn output<'r, T: Deserialize<'r>>(&'r self) -> Result<T> {
        project(&self.state)
    }
}
fn project<'a, T: Deserialize<'a>>(state: &'a State) -> Result<T> {
    let fields = state.iter().map(|(k, v)| {
        (
            serde::de::value::BorrowedStrDeserializer::<serde_json::Error>::new(k),
            v,
        )
    });
    T::deserialize(serde::de::value::MapDeserializer::new(fields))
        .map_err(|_| Error(format!("state does not match {}", type_name::<T>())))
}
impl Flow {
    /// A typed transform whose input read and output write are tracked.
    pub fn map<I: DeserializeOwned + 'static, O: Serialize + 'static>(
        self,
        id: impl Into<String>,
        input: Key<I>,
        output: Key<O>,
        f: impl Fn(I) -> Result<O> + Send + Sync + 'static,
    ) -> Self {
        self.stage(id, move |s| {
            let result = f(s.value(input)?)?;
            s.put(output, result)
        })
    }
}

/// Each concrete type has one slot. Use newtypes for multiple resources of
/// the same underlying type. Clones share storage until the map is edited.
#[derive(Clone, Default)]
pub struct Resources(Arc<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>);
impl Resources {
    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T) {
        Arc::make_mut(&mut self.0).insert(TypeId::of::<T>(), Arc::new(value));
    }
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.0.get(&TypeId::of::<T>())?.downcast_ref()
    }
}
impl Options {
    pub fn with_resource<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.resources.insert(value);
        self
    }
    pub fn try_input<T: Serialize>(self, input: T) -> Result<Self> {
        Ok(self.input(encode(input)?))
    }
    pub fn with_initial<T: Serialize>(mut self, key: Key<T>, value: T) -> Result<Self> {
        check_name(key.name)?;
        self.initial_state.insert(key.name.into(), encode(value)?);
        Ok(self)
    }
}
