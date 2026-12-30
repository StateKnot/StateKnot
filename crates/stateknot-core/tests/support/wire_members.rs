// Copyright 2026 StateKnot contributors
// SPDX-License-Identifier: Apache-2.0

use serde_json::Value;

pub(crate) struct Member {
    pub object_start: usize,
    pub key_start: usize,
    pub value_start: usize,
    pub end: usize,
}

pub(crate) fn encode(wire: &Value) -> (Vec<u8>, Vec<Member>) {
    let mut raw = Vec::new();
    let mut members = Vec::new();
    write_wire(wire, &mut raw, &mut members);
    assert_eq!(raw, serde_json::to_vec(wire).unwrap());
    (raw, members)
}

// Record exact byte positions so that even identical objects in sibling array
// slots are tested separately. A Value mutation would erase the duplicate.
fn write_wire(value: &Value, raw: &mut Vec<u8>, members: &mut Vec<Member>) {
    match value {
        Value::Object(fields) => {
            raw.push(b'{');
            let object_start = raw.len();
            for (i, (key, child)) in fields.iter().enumerate() {
                if i != 0 {
                    raw.push(b',');
                }
                let key_start = raw.len();
                serde_json::to_writer(&mut *raw, key).unwrap();
                raw.push(b':');
                let value_start = raw.len();
                write_wire(child, raw, members);
                members.push(Member {
                    object_start,
                    key_start,
                    value_start,
                    end: raw.len(),
                });
            }
            raw.push(b'}');
        }
        Value::Array(items) => {
            raw.push(b'[');
            for (i, child) in items.iter().enumerate() {
                if i != 0 {
                    raw.push(b',');
                }
                write_wire(child, raw, members);
            }
            raw.push(b']');
        }
        _ => serde_json::to_writer(raw, value).unwrap(),
    }
}
