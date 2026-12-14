//! BSON scalar types represented with MongoDB Extended JSON.
//!
//! Supported here:
//!
//! - binary data / UUID: `{"$binary": {"base64": "...", "subType": "00"}}`
//!   and `{"$uuid": "..."}`,
//! - ObjectId: `{"$oid": "..."}`,
//! - Timestamp: `{"$timestamp": {"t": 0, "i": 0}}`,
//! - MinKey / MaxKey: `{"$minKey": 1}` and `{"$maxKey": 1}`,
//! - regular expressions: `{"$regularExpression": {"pattern": "...", "options": "..."}}`.
//!
//! Canonical storage uses these Extended JSON forms. `$type` query matching,
//! comparisons, and index ordering are implemented alongside these values.

use std::cmp::Ordering;

use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};

use crate::date;
use crate::error::{Error, Result};
use crate::numeric;

pub const BINARY_KEY: &str = "$binary";
pub const UUID_KEY: &str = "$uuid";
pub const OBJECT_ID_KEY: &str = "$oid";
pub const TIMESTAMP_KEY: &str = "$timestamp";
pub const MIN_KEY: &str = "$minKey";
pub const MAX_KEY: &str = "$maxKey";
pub const REGEX_KEY: &str = "$regularExpression";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binary {
    pub subtype: u8,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ObjectId(pub [u8; 12]);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Timestamp {
    pub time: u32,
    pub increment: u32,
}

/// A stored BSON regular-expression value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BsonRegex {
    pub pattern: String,
    pub options: String,
}

/// Parses a canonical BSON regular-expression value.
pub fn parse_regex(value: &Value) -> Option<BsonRegex> {
    let obj = value.as_object()?;
    if obj.len() != 1 {
        return None;
    }
    let payload = obj.get(REGEX_KEY)?.as_object()?;
    let pattern = payload.get("pattern")?.as_str()?;
    if payload
        .keys()
        .any(|key| key != "pattern" && key != "options")
    {
        return None;
    }
    let options = match payload.get("options") {
        Some(Value::String(options)) => options.as_str(),
        Some(_) => return None,
        None => "",
    };
    Some(BsonRegex {
        pattern: pattern.to_string(),
        options: options.to_string(),
    })
}

pub fn is_regex(value: &Value) -> bool {
    parse_regex(value).is_some()
}

pub fn regex_value(pattern: &str, options: &str) -> Value {
    json!({ REGEX_KEY: { "pattern": pattern, "options": options } })
}

fn validate_regex_options(options: &str) -> Result<()> {
    if let Some(ch) = options
        .chars()
        .find(|ch| !matches!(ch, 'i' | 'm' | 's' | 'x' | 'u'))
    {
        return Err(Error::InvalidRegex(format!(
            "unsupported regular-expression option `{ch}` (allowed: i, m, s, x, u)"
        )));
    }
    Ok(())
}

/// Parses canonical `$binary` or shorthand `$uuid`.
pub fn parse_binary(value: &Value) -> Option<Binary> {
    let obj = value.as_object()?;
    if obj.len() != 1 {
        return None;
    }
    if let Some(Value::Object(payload)) = obj.get(BINARY_KEY) {
        let base64 = payload.get("base64")?.as_str()?;
        let subtype = parse_subtype(payload.get("subType")?.as_str()?)?;
        let bytes = STANDARD.decode(base64).ok()?;
        return Some(Binary { subtype, bytes });
    }
    if let Some(Value::String(s)) = obj.get(UUID_KEY) {
        let uuid = uuid::Uuid::parse_str(s).ok()?;
        return Some(Binary {
            subtype: 0x04,
            bytes: uuid.as_bytes().to_vec(),
        });
    }
    None
}

/// Parses `{"$oid": "..."}`.
pub fn parse_object_id(value: &Value) -> Option<ObjectId> {
    let obj = value.as_object()?;
    if obj.len() != 1 {
        return None;
    }
    let s = obj.get(OBJECT_ID_KEY)?.as_str()?;
    let mut out = [0u8; 12];
    if s.len() != 24 {
        return None;
    }
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(ObjectId(out))
}

/// Parses `{"$timestamp": {"t": ..., "i": ...}}`.
pub fn parse_timestamp(value: &Value) -> Option<Timestamp> {
    let obj = value.as_object()?;
    if obj.len() != 1 {
        return None;
    }
    let payload = obj.get(TIMESTAMP_KEY)?.as_object()?;
    let time = payload
        .get("t")?
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())?;
    let increment = payload
        .get("i")?
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())?;
    Some(Timestamp { time, increment })
}

pub fn is_min_key(value: &Value) -> bool {
    value
        .as_object()
        .is_some_and(|obj| obj.len() == 1 && obj.contains_key(MIN_KEY))
}

pub fn is_max_key(value: &Value) -> bool {
    value
        .as_object()
        .is_some_and(|obj| obj.len() == 1 && obj.contains_key(MAX_KEY))
}

pub fn is_timestamp(value: &Value) -> bool {
    parse_timestamp(value).is_some()
}

pub fn is_binary(value: &Value) -> bool {
    parse_binary(value).is_some()
}

pub fn is_object_id(value: &Value) -> bool {
    parse_object_id(value).is_some()
}

pub fn is_bson_value(value: &Value) -> bool {
    is_binary(value)
        || is_object_id(value)
        || is_timestamp(value)
        || is_min_key(value)
        || is_max_key(value)
}

/// Whether a filter/document tree contains binary or ObjectId values.
pub fn contains_type(value: &Value) -> bool {
    if is_bson_value(value) {
        return true;
    }
    match value {
        Value::Array(items) => items.iter().any(contains_type),
        Value::Object(obj) => obj.values().any(contains_type),
        _ => false,
    }
}

pub fn binary_value(subtype: u8, bytes: &[u8]) -> Value {
    json!({
        BINARY_KEY: {
            "base64": STANDARD.encode(bytes),
            "subType": format!("{subtype:02x}")
        }
    })
}

pub fn object_id_value(id: ObjectId) -> Value {
    let mut hex = String::with_capacity(24);
    for b in id.0 {
        use std::fmt::Write;
        let _ = write!(hex, "{b:02x}");
    }
    json!({ OBJECT_ID_KEY: hex })
}

pub fn timestamp_value(timestamp: Timestamp) -> Value {
    json!({ TIMESTAMP_KEY: { "t": timestamp.time, "i": timestamp.increment } })
}

pub fn min_key_value() -> Value {
    json!({ MIN_KEY: 1 })
}

pub fn max_key_value() -> Value {
    json!({ MAX_KEY: 1 })
}

/// Equality for binary/ObjectId values. Returns `Some(false)` when either side
/// is one of these types and the other side is not.
pub fn eq_values(a: &Value, b: &Value) -> Option<bool> {
    if let (Some(x), Some(y)) = (parse_binary(a), parse_binary(b)) {
        return Some(x == y);
    }
    if let (Some(x), Some(y)) = (parse_object_id(a), parse_object_id(b)) {
        return Some(x == y);
    }
    if let (Some(x), Some(y)) = (parse_timestamp(a), parse_timestamp(b)) {
        return Some(x == y);
    }
    if is_min_key(a) || is_min_key(b) {
        return Some(is_min_key(a) && is_min_key(b));
    }
    if is_max_key(a) || is_max_key(b) {
        return Some(is_max_key(a) && is_max_key(b));
    }
    if let (Some(x), Some(y)) = (parse_regex(a), parse_regex(b)) {
        return Some(x == y);
    }
    if is_regex(a) || is_regex(b) {
        return Some(false);
    }
    if is_bson_value(a) || is_bson_value(b) {
        return Some(false);
    }
    None
}

/// Canonical BSON sort rank.
///
/// The order of the scalar ranks matches the index key tags in
/// [`crate::index::encode_value`], so an ordered index walk and a sorted scan
/// return the same sequence. Object, array and regex ranks are placed where a
/// scan would put them relative to indexed types (objects/arrays after
/// strings, regexes after Timestamps) so mixed-type sorts stay deterministic.
const RANK_MIN_KEY: u8 = 0;
const RANK_NULL: u8 = 1;
const RANK_NUMBER: u8 = 2;
const RANK_STRING: u8 = 3;
const RANK_OBJECT: u8 = 4;
const RANK_ARRAY: u8 = 5;
const RANK_BOOL: u8 = 6;
const RANK_DATE: u8 = 7;
const RANK_BINARY: u8 = 8;
const RANK_OBJECT_ID: u8 = 9;
const RANK_TIMESTAMP: u8 = 10;
const RANK_REGEX: u8 = 11;
const RANK_MAX_KEY: u8 = 12;

fn sort_rank(value: &Value) -> u8 {
    if is_min_key(value) {
        return RANK_MIN_KEY;
    }
    if is_max_key(value) {
        return RANK_MAX_KEY;
    }
    if value.is_null() {
        return RANK_NULL;
    }
    if numeric::is_numeric(value) {
        return RANK_NUMBER;
    }
    match value {
        Value::String(_) => RANK_STRING,
        Value::Bool(_) => RANK_BOOL,
        Value::Array(_) => RANK_ARRAY,
        _ => {
            if is_regex(value) {
                RANK_REGEX
            } else if parse_binary(value).is_some() {
                RANK_BINARY
            } else if parse_object_id(value).is_some() {
                RANK_OBJECT_ID
            } else if parse_timestamp(value).is_some() {
                RANK_TIMESTAMP
            } else if date::parse_value(value).is_some() {
                RANK_DATE
            } else {
                RANK_OBJECT
            }
        }
    }
}

/// Total, deterministic order over every storable BSON value.
///
/// Every sort surface (single-store scan, index walk, sharded k-way merge and
/// `$sort`) uses this comparator, so two values that differ in type never
/// compare `Equal`. That is what makes a sharded sort reproducible: a
/// non-total comparator lets the result depend on the order documents happen
/// to arrive in, which differs between one store and a merge of ten shards.
///
/// Ordering: MinKey < null < numbers < strings < objects < arrays < bool <
/// date < binary < ObjectId < Timestamp < regex < MaxKey. Numbers keep their
/// own bracket (NaN < -Infinity < finite < Infinity) and non-finite values are
/// ordered by [`numeric::cmp_values`].
///
/// Missing fields are not a value: callers map `None` to `null` (they sort
/// together) before calling this function, as MongoDB does.
pub fn compare_total(a: &Value, b: &Value) -> Ordering {
    let (left, right) = (sort_rank(a), sort_rank(b));
    if left != right {
        return left.cmp(&right);
    }
    match left {
        RANK_NULL | RANK_MIN_KEY | RANK_MAX_KEY => Ordering::Equal,
        RANK_NUMBER => numeric::cmp_values(a, b).unwrap_or(Ordering::Equal),
        RANK_STRING => a
            .as_str()
            .unwrap_or_default()
            .cmp(b.as_str().unwrap_or_default()),
        RANK_OBJECT => a.to_string().cmp(&b.to_string()),
        RANK_ARRAY => {
            let empty: Vec<Value> = Vec::new();
            let (left, right) = (
                a.as_array().unwrap_or(&empty),
                b.as_array().unwrap_or(&empty),
            );
            for (left, right) in left.iter().zip(right.iter()) {
                let ord = compare_total(left, right);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            left.len().cmp(&right.len())
        }
        RANK_BOOL => a
            .as_bool()
            .unwrap_or(false)
            .cmp(&b.as_bool().unwrap_or(false)),
        RANK_DATE => date::cmp(a, b).unwrap_or(Ordering::Equal),
        _ => cmp_values(a, b).unwrap_or(Ordering::Equal),
    }
}

pub fn cmp_values(a: &Value, b: &Value) -> Option<Ordering> {
    match (is_min_key(a), is_min_key(b)) {
        (true, true) => return Some(Ordering::Equal),
        (true, false) => return Some(Ordering::Less),
        (false, true) => return Some(Ordering::Greater),
        (false, false) => {}
    }
    match (is_max_key(a), is_max_key(b)) {
        (true, true) => return Some(Ordering::Equal),
        (true, false) => return Some(Ordering::Greater),
        (false, true) => return Some(Ordering::Less),
        (false, false) => {}
    }
    if let (Some(x), Some(y)) = (parse_binary(a), parse_binary(b)) {
        return Some(compare_binary(&x, &y));
    }
    if let (Some(x), Some(y)) = (parse_object_id(a), parse_object_id(b)) {
        return Some(x.0.cmp(&y.0));
    }
    if let (Some(x), Some(y)) = (parse_timestamp(a), parse_timestamp(b)) {
        return Some((x.time, x.increment).cmp(&(y.time, y.increment)));
    }
    if let (Some(x), Some(y)) = (parse_regex(a), parse_regex(b)) {
        return Some(
            x.pattern
                .cmp(&y.pattern)
                .then_with(|| x.options.cmp(&y.options)),
        );
    }
    None
}

pub fn encode_binary_ordered(binary: &Binary) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + binary.bytes.len());
    out.push(binary.subtype);
    out.extend_from_slice(&(binary.bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(&binary.bytes);
    out
}

pub fn binary_key(value: &Value) -> Option<Vec<u8>> {
    Some(encode_binary_ordered(&parse_binary(value)?))
}

pub fn object_id_key(value: &Value) -> Option<[u8; 12]> {
    Some(parse_object_id(value)?.0)
}

pub fn timestamp_key(value: &Value) -> Option<[u8; 8]> {
    let timestamp = parse_timestamp(value)?;
    let mut out = [0u8; 8];
    out[..4].copy_from_slice(&timestamp.time.to_be_bytes());
    out[4..].copy_from_slice(&timestamp.increment.to_be_bytes());
    Some(out)
}

/// Canonicalizes binary/ObjectId Extended JSON values in a document tree.
pub fn normalize_value(value: &mut Value) -> Result<()> {
    if let Some(obj) = value.as_object() {
        if obj.len() == 1 && obj.contains_key(REGEX_KEY) {
            let parsed = parse_regex(value).ok_or_else(|| {
                Error::InvalidRegex(
                    "`$regularExpression` requires string `pattern` and `options` fields".into(),
                )
            })?;
            if parsed.pattern.contains('\0') || parsed.options.contains('\0') {
                return Err(Error::InvalidRegex(
                    "regular-expression pattern and options cannot contain NUL bytes".into(),
                ));
            }
            validate_regex_options(&parsed.options)?;
            *value = regex_value(&parsed.pattern, &parsed.options);
            return Ok(());
        }
        if obj.len() == 1 && (obj.contains_key(BINARY_KEY) || obj.contains_key(UUID_KEY)) {
            let parsed = parse_binary(value).ok_or_else(|| {
                Error::InvalidBinary(
                    "`$binary` requires base64+subType, or `$uuid` requires a UUID string".into(),
                )
            })?;
            *value = binary_value(parsed.subtype, &parsed.bytes);
            return Ok(());
        }
        if obj.len() == 1 && obj.contains_key(OBJECT_ID_KEY) {
            let parsed = parse_object_id(value).ok_or_else(|| {
                Error::InvalidObjectId("`$oid` must be a 24-character hexadecimal string".into())
            })?;
            *value = object_id_value(parsed);
            return Ok(());
        }
        if obj.len() == 1 && obj.contains_key(TIMESTAMP_KEY) {
            let parsed = parse_timestamp(value).ok_or_else(|| {
                Error::InvalidTimestamp("`$timestamp` requires u32 `t` and `i` fields".into())
            })?;
            *value = timestamp_value(parsed);
            return Ok(());
        }
        if obj.len() == 1 && obj.contains_key(MIN_KEY) {
            *value = min_key_value();
            return Ok(());
        }
        if obj.len() == 1 && obj.contains_key(MAX_KEY) {
            *value = max_key_value();
            return Ok(());
        }
    }
    if let Some(obj) = value.as_object_mut() {
        for item in obj.values_mut() {
            normalize_value(item)?;
        }
    } else if let Some(items) = value.as_array_mut() {
        for item in items {
            normalize_value(item)?;
        }
    }
    Ok(())
}

pub fn normalize_document(value: &mut Value) -> Result<()> {
    if let Some(obj) = value.as_object_mut() {
        for item in obj.values_mut() {
            normalize_value(item)?;
        }
    }
    Ok(())
}

/// BSON type name used by the `$type` query operator.
pub fn type_name(value: &Value) -> Option<&'static str> {
    if date::is_date(value) {
        return Some("date");
    }
    if let Some(n) = numeric::parse_value(value) {
        return Some(match n.kind() {
            numeric::NumericKind::Int => "int",
            numeric::NumericKind::Long => "long",
            numeric::NumericKind::Double => "double",
            numeric::NumericKind::Decimal => "decimal",
        });
    }
    if is_binary(value) {
        return Some("binData");
    }
    if is_object_id(value) {
        return Some("objectId");
    }
    if is_timestamp(value) {
        return Some("timestamp");
    }
    if is_min_key(value) {
        return Some("minKey");
    }
    if is_max_key(value) {
        return Some("maxKey");
    }
    if is_regex(value) {
        return Some("regex");
    }
    match value {
        Value::Null => Some("null"),
        Value::Bool(_) => Some("bool"),
        Value::String(_) => Some("string"),
        Value::Array(_) => Some("array"),
        Value::Object(_) => Some("object"),
        Value::Number(_) => None,
    }
}

/// Evaluates a `$type` operand: a name/code or an array of names/codes.
pub fn type_matches(value: &Value, spec: &Value) -> bool {
    if let Some(items) = spec.as_array() {
        return items.iter().any(|item| type_matches_one(value, item));
    }
    type_matches_one(value, spec)
}

fn type_matches_one(value: &Value, spec: &Value) -> bool {
    if direct_type_matches(value, spec) {
        return true;
    }
    if let Value::Array(items) = value {
        return items.iter().any(|item| type_matches_one(item, spec));
    }
    false
}

fn direct_type_matches(value: &Value, spec: &Value) -> bool {
    if let Some(name) = spec.as_str() {
        return match name.to_ascii_lowercase().as_str() {
            "number" => numeric::is_numeric(value),
            other => type_name(value).is_some_and(|actual| actual.eq_ignore_ascii_case(other)),
        };
    }
    let Some(code) = numeric::integer_value(spec) else {
        return false;
    };
    let name = match code {
        1 => "double",
        2 => "string",
        3 => "object",
        4 => "array",
        5 => "binData",
        7 => "objectId",
        8 => "bool",
        9 => "date",
        10 => "null",
        16 => "int",
        17 => "timestamp",
        18 => "long",
        11 => "regex",
        19 => "decimal",
        -1 => "minKey",
        127 => "maxKey",
        _ => return false,
    };
    if code == 1 && numeric::is_numeric(value) {
        return numeric::parse_value(value)
            .is_some_and(|n| n.kind() == numeric::NumericKind::Double);
    }
    type_name(value).is_some_and(|actual| actual.eq_ignore_ascii_case(name))
}

fn compare_binary(a: &Binary, b: &Binary) -> Ordering {
    a.subtype
        .cmp(&b.subtype)
        .then_with(|| a.bytes.len().cmp(&b.bytes.len()))
        .then_with(|| a.bytes.cmp(&b.bytes))
}

fn parse_subtype(s: &str) -> Option<u8> {
    if s.len() != 2 {
        return None;
    }
    u8::from_str_radix(s, 16).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuid_becomes_binary_subtype_four() {
        let mut value = json!({"$uuid": "00112233-4455-6677-8899-aabbccddeeff"});
        normalize_value(&mut value).unwrap();
        let parsed = parse_binary(&value).unwrap();
        assert_eq!(parsed.subtype, 4);
        assert_eq!(parsed.bytes.len(), 16);
        assert_eq!(parsed.bytes[0], 0x00);
        assert_eq!(parsed.bytes[15], 0xff);
    }

    #[test]
    fn binary_roundtrips_and_rejects_bad_base64() {
        let value = binary_value(0x80, b"hello\x00world");
        let parsed = parse_binary(&value).unwrap();
        assert_eq!(parsed.subtype, 0x80);
        assert_eq!(parsed.bytes, b"hello\x00world");
        let mut bad = json!({"$binary": {"base64": "!!!", "subType": "00"}});
        assert!(normalize_value(&mut bad).is_err());
    }

    #[test]
    fn object_id_roundtrips_and_orders_by_bytes() {
        let a = parse_object_id(&json!({"$oid": "000000000000000000000001"})).unwrap();
        let b = parse_object_id(&json!({"$oid": "000000000000000000000002"})).unwrap();
        assert!(a < b);
        assert_eq!(
            object_id_value(a),
            json!({"$oid": "000000000000000000000001"})
        );
        let mut bad = json!({"$oid": "xyz"});
        assert!(normalize_value(&mut bad).is_err());
    }

    #[test]
    fn type_matching_names_and_codes() {
        let binary = binary_value(0, b"x");
        let object_id = object_id_value(ObjectId([1; 12]));
        assert!(type_matches(&binary, &json!("binData")));
        assert!(type_matches(&binary, &json!(5)));
        assert!(type_matches(&object_id, &json!("objectId")));
        assert!(type_matches(&json!({"$numberInt": "1"}), &json!("int")));
        assert!(type_matches(&json!({"$numberLong": "1"}), &json!("long")));
        assert!(type_matches(&json!(1), &json!("number")));
        assert!(!type_matches(&json!("1"), &json!("number")));
        assert!(type_matches(&json!(["a", 1]), &json!("string")));
        assert!(type_matches(&json!(["a", 1]), &json!("array")));
    }

    #[test]
    fn timestamp_and_key_types_roundtrip_and_order() {
        let timestamp = Timestamp {
            time: 1_700_000_000,
            increment: 7,
        };
        let value = timestamp_value(timestamp);
        assert_eq!(parse_timestamp(&value), Some(timestamp));
        assert_eq!(type_name(&value), Some("timestamp"));
        assert!(type_matches(&value, &json!("timestamp")));
        assert!(type_matches(&value, &json!(17)));

        let min = min_key_value();
        let max = max_key_value();
        assert_eq!(type_name(&min), Some("minKey"));
        assert_eq!(type_name(&max), Some("maxKey"));
        assert_eq!(cmp_values(&min, &json!("anything")), Some(Ordering::Less));
        assert_eq!(
            cmp_values(&max, &json!("anything")),
            Some(Ordering::Greater)
        );
        assert_eq!(eq_values(&min, &json!("anything")), Some(false));
        assert_eq!(eq_values(&max, &max), Some(true));

        let mut doc = json!({"at": {"$timestamp": {"t": 1, "i": 2}}});
        normalize_document(&mut doc).unwrap();
        assert_eq!(parse_timestamp(&doc["at"]).unwrap().increment, 2);
        let mut bad = json!({"$timestamp": {"t": -1, "i": 0}});
        assert!(normalize_value(&mut bad).is_err());
    }
}
