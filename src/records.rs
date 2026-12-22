//! Batches can contain thousands of short write traces. JSON has no length
//! hint, so a normal Vec reserves space for four writes on the first push.
//! Size the common one- and two-write traces exactly, keeping ordinary growth
//! for longer traces. The elements still use Write's wire representation.
use crate::Write;
use serde::de::{Deserializer, SeqAccess, Visitor};
use std::fmt;

pub(super) fn read_trace<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Write>, D::Error> {
    struct Trace;
    impl<'de> Visitor<'de> for Trace {
        type Value = Vec<Write>;
        fn expecting(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
            fmt.write_str("a sequence of writes")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut input: A) -> Result<Vec<Write>, A::Error> {
            let Some(first) = input.next_element()? else {
                return Ok(Vec::new());
            };
            let Some(second) = input.next_element()? else {
                return Ok(vec![first]);
            };
            let mut writes = vec![first, second];
            while let Some(write) = input.next_element()? {
                writes.push(write);
            }
            Ok(writes)
        }
    }
    d.deserialize_seq(Trace)
}
