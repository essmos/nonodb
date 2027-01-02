//! Document primary-key encoding.
//!
//! MongoDB applications normally use ObjectId `_id` values. NonoDB keeps the
//! LMDB key as UTF-8, so ObjectIds use a reserved, high-codepoint prefix. That
//! prefix sorts after ordinary UTF-8 strings, matching BSON's type order where
//! strings precede ObjectIds.

use serde_json::Value;

use crate::bson_types;
use crate::error::{Error, Result};

/// Reserved internal key prefix for ObjectId `_id` values.
pub const OBJECT_ID_KEY_PREFIX: &str = "\u{10ffff}\u{10ffff}oid:";

/// Smallest key that sorts after every ObjectId key.
///
/// The prefix ends with `:` (0x3a); `;` (0x3b) is the next byte, so all
/// ObjectId keys (`prefix` + 24 hex digits) sort strictly below this bound.
pub const OBJECT_ID_KEY_LIMIT: &str = "\u{10ffff}\u{10ffff}oid;";

/// Encodes a document `_id` value as an LMDB key.
pub fn key_from_value(value: &Value) -> Option<String> {
    if let Some(value) = value.as_str() {
        if value.starts_with(OBJECT_ID_KEY_PREFIX) {
            return None;
        }
        return Some(value.to_string());
    }
    let id = bson_types::parse_object_id(value)?;
    let mut key = String::with_capacity(OBJECT_ID_KEY_PREFIX.len() + 24);
    key.push_str(OBJECT_ID_KEY_PREFIX);
    for byte in id.0 {
        use std::fmt::Write;
        let _ = write!(key, "{byte:02x}");
    }
    Some(key)
}

/// Encodes the `_id` field of a document as an LMDB key.
pub fn key_from_document(document: &Value) -> Option<String> {
    key_from_value(document.get("_id")?)
}

/// Returns whether an internal key represents an ObjectId.
pub fn is_object_id_key(key: &str) -> bool {
    key.starts_with(OBJECT_ID_KEY_PREFIX)
}

/// Reconstructs an Extended JSON ObjectId from an internal key.
pub fn object_id_from_key(key: &str) -> Option<Value> {
    let hex = key.strip_prefix(OBJECT_ID_KEY_PREFIX)?;
    if hex.len() != 24 {
        return None;
    }
    let mut bytes = [0u8; 12];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(bson_types::object_id_value(bson_types::ObjectId(bytes)))
}

/// Converts an internal key back to the caller-visible `_id` value.
///
/// String keys stay strings; ObjectId keys become the canonical Extended JSON
/// `{"$oid": "..."}` value, which the wire layer maps to BSON ObjectId.
pub fn value_from_key(key: &str) -> Value {
    if is_object_id_key(key) {
        object_id_from_key(key).unwrap_or(Value::Null)
    } else {
        Value::String(key.to_string())
    }
}

/// Caller-visible label for an internal key, used in error messages and
/// reports that carry a plain string.
///
/// ObjectId keys become the canonical `{"$oid":"..."}` text instead of
/// leaking the reserved internal prefix.
pub fn display_key(key: &str) -> String {
    if is_object_id_key(key) {
        value_from_key(key).to_string()
    } else {
        key.to_string()
    }
}

/// Rejects user string IDs that would collide with the ObjectId key namespace.
pub fn validate_string_key(value: &str) -> Result<()> {
    if value.starts_with(OBJECT_ID_KEY_PREFIX) {
        return Err(Error::InvalidId);
    }
    Ok(())
}

/// Tag byte for a compact ordinary-string internal key.
pub const COMPACT_KEY_STRING_TAG: u8 = 0x00;
/// Tag byte for a compact ObjectId internal key.
pub const COMPACT_KEY_OBJECT_ID_TAG: u8 = 0x01;

/// Encodes an internal key into its compact secondary-index form.
///
/// Ordinary strings become `0x00 || UTF-8 bytes` (empty strings and NUL bytes
/// are allowed). ObjectId internal keys become `0x01 || 12 raw bytes`, saving
/// the 24-character hex form and reserved prefix. Returns `None` for malformed
/// internal keys such as a reserved prefix without 24 lowercase hex digits.
pub fn encode_compact_key(key: &str) -> Option<Vec<u8>> {
    let capacity = if key.starts_with(OBJECT_ID_KEY_PREFIX) {
        1 + 12
    } else {
        1 + key.len()
    };
    let mut out = Vec::with_capacity(capacity);
    push_compact_key(&mut out, key)?;
    Some(out)
}

/// Appends the compact secondary-index form of an internal key directly into
/// `out`, returning the compact block length.
///
/// Leaves `out` unchanged when `key` is malformed. Callers on the index write
/// path use this to avoid allocating a temporary `Vec` per key.
pub fn push_compact_key(out: &mut Vec<u8>, key: &str) -> Option<usize> {
    if let Some(hex) = key.strip_prefix(OBJECT_ID_KEY_PREFIX) {
        if hex.len() != 24
            || !hex
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return None;
        }
        let mut raw = [0u8; 12];
        for (index, byte) in raw.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).ok()?;
        }
        out.reserve(1 + raw.len());
        out.push(COMPACT_KEY_OBJECT_ID_TAG);
        out.extend_from_slice(&raw);
        return Some(1 + raw.len());
    }
    out.reserve(1 + key.len());
    out.push(COMPACT_KEY_STRING_TAG);
    out.extend_from_slice(key.as_bytes());
    Some(1 + key.len())
}

/// Decodes a compact secondary-index key back into the exact internal key.
///
/// A tag-0x00 payload that begins with [`OBJECT_ID_KEY_PREFIX`] is rejected so
/// an ordinary string can never alias an ObjectId key.
pub fn decode_compact_key(bytes: &[u8]) -> Option<String> {
    let (tag, payload) = bytes.split_first()?;
    match *tag {
        COMPACT_KEY_STRING_TAG => {
            let text = std::str::from_utf8(payload).ok()?;
            if text.starts_with(OBJECT_ID_KEY_PREFIX) {
                return None;
            }
            Some(text.to_string())
        }
        COMPACT_KEY_OBJECT_ID_TAG => {
            if payload.len() != 12 {
                return None;
            }
            let mut key = String::with_capacity(OBJECT_ID_KEY_PREFIX.len() + 24);
            key.push_str(OBJECT_ID_KEY_PREFIX);
            for byte in payload {
                use std::fmt::Write;
                let _ = write!(key, "{byte:02x}");
            }
            Some(key)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn string_and_object_id_keys_are_distinct_and_ordered() {
        let string = key_from_value(&json!("id")).unwrap();
        let object = key_from_value(&json!({"$oid": "000000000000000000000001"})).unwrap();
        assert_eq!(string, "id");
        assert!(is_object_id_key(&object));
        assert!(string.as_bytes() < object.as_bytes());
        assert_eq!(
            object_id_from_key(&object).unwrap(),
            json!({"$oid": "000000000000000000000001"})
        );
    }

    #[test]
    fn reserved_prefix_cannot_be_used_as_a_string_id() {
        let value = format!("{OBJECT_ID_KEY_PREFIX}000000000000000000000001");
        assert!(key_from_value(&json!(value)).is_none());
        assert!(validate_string_key(&value).is_err());
        let object = key_from_value(&json!({"$oid": "ffffffffffffffffffffffff"})).unwrap();
        assert!(object.as_str() < OBJECT_ID_KEY_LIMIT);
        assert!(OBJECT_ID_KEY_PREFIX < OBJECT_ID_KEY_LIMIT);
    }

    #[test]
    fn compact_key_roundtrips_strings_and_object_ids() {
        let object = key_from_value(&json!({"$oid": "00112233445566778899aabb"})).unwrap();
        let compact = encode_compact_key(&object).unwrap();
        assert_eq!(compact.len(), 13);
        assert_eq!(compact[0], COMPACT_KEY_OBJECT_ID_TAG);
        assert_eq!(
            &compact[1..],
            &[0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb]
        );
        assert_eq!(
            decode_compact_key(&compact).as_deref(),
            Some(object.as_str())
        );

        for value in [
            "",
            "plain",
            "with\0nul",
            "utf8-\u{00ff}-\u{10ffff}",
            "000000000000000000000001",
            "x\u{10ffff}\u{10ffff}oid:000000000000000000000001",
        ] {
            let key = key_from_value(&json!(value)).unwrap();
            let compact = encode_compact_key(&key).unwrap();
            assert_eq!(compact[0], COMPACT_KEY_STRING_TAG);
            assert_eq!(compact.len(), 1 + key.len());
            assert_eq!(decode_compact_key(&compact).as_deref(), Some(key.as_str()));
        }
    }

    #[test]
    fn compact_key_rejects_ambiguity_and_malformed_payloads() {
        assert!(decode_compact_key(&[]).is_none());
        assert!(decode_compact_key(&[0x02]).is_none());
        assert!(decode_compact_key(&[COMPACT_KEY_OBJECT_ID_TAG]).is_none());
        assert!(decode_compact_key(&[COMPACT_KEY_OBJECT_ID_TAG; 12]).is_none());
        assert!(decode_compact_key(&[COMPACT_KEY_OBJECT_ID_TAG; 14]).is_none());

        let mut aliased = vec![COMPACT_KEY_STRING_TAG];
        aliased.extend_from_slice(OBJECT_ID_KEY_PREFIX.as_bytes());
        aliased.extend_from_slice(b"00112233445566778899aabb");
        assert!(decode_compact_key(&aliased).is_none());

        assert!(decode_compact_key(&[COMPACT_KEY_STRING_TAG, 0xff]).is_none());
        assert!(encode_compact_key(&format!("{OBJECT_ID_KEY_PREFIX}short")).is_none());
        assert!(
            encode_compact_key(&format!("{OBJECT_ID_KEY_PREFIX}00112233445566778899AABB"))
                .is_none()
        );
    }

    #[test]
    fn push_compact_key_appends_without_clobbering_and_rejects_malformed() {
        let mut out = b"value".to_vec();
        let object = key_from_value(&json!({"$oid": "00112233445566778899aabb"})).unwrap();
        assert_eq!(push_compact_key(&mut out, &object), Some(13));
        assert_eq!(&out[..5], b"value");
        assert_eq!(
            decode_compact_key(&out[5..]).as_deref(),
            Some(object.as_str())
        );

        let mut malformed = b"prefix".to_vec();
        assert!(
            push_compact_key(&mut malformed, &format!("{OBJECT_ID_KEY_PREFIX}short")).is_none()
        );
        assert_eq!(malformed, b"prefix");
    }
}
