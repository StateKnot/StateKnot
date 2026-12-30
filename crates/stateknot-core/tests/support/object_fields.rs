// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use serde::Deserialize;
use serde_json::Value;

#[path = "wire_members.rs"]
mod wire_members;

pub(crate) fn reject_duplicate_members(name: &str, wire: &Value, accepts: fn(&[u8]) -> bool) {
    let (raw, members) = wire_members::encode(wire);
    assert!(accepts(&raw), "{name} rejected the unmodified wire");
    for member in members {
        let mut duplicate = Vec::with_capacity(raw.len() + member.end - member.key_start + 1);
        // Preserve the original root check by prepending the key to its own object.
        duplicate.extend_from_slice(&raw[..member.object_start]);
        duplicate.extend_from_slice(&raw[member.key_start..member.end]);
        duplicate.push(b',');
        duplicate.extend_from_slice(&raw[member.object_start..]);
        // A permissive parser must see precisely the original value.
        assert_eq!(serde_json::from_slice::<Value>(&duplicate).unwrap(), *wire);
        assert!(
            !accepts(&duplicate),
            "{name} accepted a duplicate at byte {}",
            member.value_start
        );
    }
}

// Keep real serializer declaration order; Value's sorted keys would produce an
// unrelated field permutation and miss Serde's positional reader path.
pub(crate) struct ObjectFieldValues(pub(crate) Vec<Value>);

impl<'de> Deserialize<'de> for ObjectFieldValues {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields;
        impl<'de> serde::de::Visitor<'de> for Fields {
            type Value = ObjectFieldValues;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an object producer")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut fields = Vec::new();
                while let Some((_, value)) = map.next_entry::<String, Value>()? {
                    fields.push(value);
                }
                Ok(ObjectFieldValues(fields))
            }
        }
        deserializer.deserialize_map(Fields)
    }
}
