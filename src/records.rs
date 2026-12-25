//! JSON gives no length hint. Avoid reserving four large items when a
//! child record or write trace contains just one or two entries.
use serde::de::{Deserialize, Deserializer, SeqAccess, Visitor};
use std::{fmt, marker::PhantomData};

pub(super) fn read_short<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    d: D,
) -> Result<Vec<T>, D::Error> {
    struct Short<T>(PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for Short<T> {
        type Value = Vec<T>;
        fn expecting(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
            fmt.write_str("a sequence")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut input: A) -> Result<Vec<T>, A::Error> {
            let Some(first) = input.next_element()? else {
                return Ok(Vec::new());
            };
            let Some(second) = input.next_element()? else {
                return Ok(vec![first]);
            };
            let mut items = vec![first, second];
            while let Some(item) = input.next_element()? {
                items.push(item);
            }
            Ok(items)
        }
    }
    d.deserialize_seq(Short(PhantomData))
}
