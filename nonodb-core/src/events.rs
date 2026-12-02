//! Collection change events and per-collection event settings.
//!
//! Change events are ordinary documents in the `_events` outbox collection, so
//! they use the normal indexes, TTL tools, `watch`, and `stream` APIs.

use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::query::path;

/// Default outbox collection for automatic collection change events.
pub const EVENTS_COLLECTION: &str = "_events";

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Optional operation filter. Empty means all operations.
    #[serde(default)]
    pub ops: Vec<String>,
    /// Optional MongoDB-style filter applied to the complete event document.
    #[serde(default)]
    pub filter: Value,
    /// Optional field list. Updates emit only when at least one field changed.
    #[serde(default)]
    pub fields: Vec<String>,
    #[serde(default = "default_true")]
    pub include_before: bool,
    #[serde(default = "default_true")]
    pub include_after: bool,
    /// Optional projection applied to `payload.before` and `payload.after`.
    #[serde(default)]
    pub projection: Option<Value>,
}

impl Default for EventConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            ops: Vec::new(),
            filter: Value::Null,
            fields: Vec::new(),
            include_before: true,
            include_after: true,
            projection: None,
        }
    }
}

impl EventConfig {
    pub fn active(&self) -> bool {
        self.enabled
    }

    pub fn watches_field(&self, field: &str) -> bool {
        self.fields.is_empty() || self.fields.iter().any(|watched| watched == field)
    }

    pub fn watches_op(&self, op: &str) -> bool {
        self.ops.is_empty() || self.ops.iter().any(|candidate| candidate == op)
    }
}

/// Builds one automatic change event document.
pub fn change_event(
    coll: &str,
    op: &str,
    doc_id: &str,
    before: Option<&Value>,
    after: Option<&Value>,
    config: &EventConfig,
) -> Option<Value> {
    if !config.active() || !config.watches_op(op) {
        EMITTED_SUPPRESSED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return None;
    }
    let changed_fields = changed_fields(before, after, config);
    if op == "update" && !config.fields.is_empty() && changed_fields.is_empty() {
        EMITTED_SUPPRESSED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return None;
    }
    let projected_before = if config.include_before {
        Some(project_document(before, config.projection.as_ref()))
    } else {
        None
    };
    let projected_after = if config.include_after {
        Some(project_document(after, config.projection.as_ref()))
    } else {
        None
    };
    let mut event = json!({
        "_id": new_event_id(),
        "type": format!("{coll}.{op}"),
        "doc_id": doc_id,
        "payload": {
            "coll": coll,
            "op": op,
            "before": projected_before.unwrap_or(Value::Null),
            "after": projected_after.unwrap_or(Value::Null),
            "changed_fields": changed_fields,
        },
        "created_at": now_ms(),
    });
    if !config.filter.is_null()
        && config
            .filter
            .as_object()
            .is_some_and(|object| !object.is_empty())
        && !crate::query::matches(&event, &config.filter)
    {
        EMITTED_SUPPRESSED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return None;
    }
    EMITTED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    Some(std::mem::take(&mut event))
}

fn project_document(doc: Option<&Value>, projection: Option<&Value>) -> Value {
    match (doc, projection) {
        (Some(doc), Some(projection)) => crate::collection::project_document(doc, Some(projection)),
        (Some(doc), None) => doc.clone(),
        (None, _) => Value::Null,
    }
}

static EMITTED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static EMITTED_SUPPRESSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn stats() -> (u64, u64) {
    (
        EMITTED.load(std::sync::atomic::Ordering::Relaxed),
        EMITTED_SUPPRESSED.load(std::sync::atomic::Ordering::Relaxed),
    )
}

fn changed_fields(
    before: Option<&Value>,
    after: Option<&Value>,
    config: &EventConfig,
) -> Vec<String> {
    let fields = if config.fields.is_empty() {
        let mut keys = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for doc in [before, after].into_iter().flatten() {
            if let Some(obj) = doc.as_object() {
                for key in obj.keys() {
                    if seen.insert(key.clone()) {
                        keys.push(key.clone());
                    }
                }
            }
        }
        keys
    } else {
        config.fields.clone()
    };
    fields
        .into_iter()
        .filter(|field| {
            let old = before.and_then(|doc| path::get(doc, field));
            let new = after.and_then(|doc| path::get(doc, field));
            old != new
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changed_fields_are_limited_to_the_configured_list() {
        let before = json!({"status": "new", "total": 1, "other": 1});
        let after = json!({"status": "paid", "total": 2, "other": 1});
        let config = EventConfig {
            enabled: true,
            fields: vec!["status".into(), "total".into()],
            ..EventConfig::default()
        };
        assert_eq!(
            changed_fields(Some(&before), Some(&after), &config),
            vec!["status".to_string(), "total".to_string()]
        );
        assert_eq!(
            changed_fields(Some(&before), Some(&after), &EventConfig::default()),
            vec!["status".to_string(), "total".to_string()]
        );
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Generates a 26-character ULID-style event id, monotonic within the process.
pub fn new_event_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let timestamp = now_ms() & ((1u64 << 48) - 1);
    let suffix = ((sequence as u128) << 64) | rand::random::<u64>() as u128;
    let mut value = ((timestamp as u128) << 80) | (suffix & ((1u128 << 80) - 1));
    let mut chars = [b'0'; 26];
    for index in (0..26).rev() {
        chars[index] = CROCKFORD[(value & 31) as usize];
        value >>= 5;
    }
    String::from_utf8_lossy(&chars).into_owned()
}

/// Millisecond timestamp embedded in a 26-character ULID-style id.
pub fn id_timestamp_ms(id: &str) -> Option<i64> {
    const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    if id.len() != 26 {
        return None;
    }
    let mut value: u128 = 0;
    for byte in id.as_bytes() {
        let digit = CROCKFORD
            .iter()
            .position(|candidate| candidate.eq_ignore_ascii_case(byte))?;
        value = (value << 5) | digit as u128;
    }
    let timestamp = (value >> 80) & ((1u128 << 48) - 1);
    Some(timestamp as i64)
}

/// Event id for a stream document, ordered by the writer-assigned offset.
///
/// LMDB keys are ordered, so a random UUID `_id` makes every insert land in a
/// random leaf page: on ZFS that costs ~4 KiB of copy-on-write traffic per event.
/// Deriving the id from `_seq` keeps the keys monotonic, so inserts append to the
/// same leaf and the same batch amortizes the page copies. The 48-bit timestamp
/// prefix keeps [`id_timestamp_ms`] working, which is what age retention uses when
/// a document has no `created_at`.
/// Whether an id has the fixed-width, lexicographically sortable form used
/// by stream writers since 0.36.
pub fn valid_stream_event_id(id: &str) -> bool {
    const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    id.len() == 26
        && id
            .bytes()
            .all(|byte| CROCKFORD.contains(&byte))
}

pub fn new_stream_event_id(seq: u64) -> String {
    const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let timestamp = monotonic_id_ms() & ((1u64 << 48) - 1);
    // Low 80 bits: the offset. Monotonic in insertion order, and unique per
    // stream because the counter only ever moves forward.
    let value = ((timestamp as u128) << 80) | ((seq as u128) & ((1u128 << 80) - 1));
    let mut chars = [b'0'; 26];
    let mut rest = value;
    for index in (0..26).rev() {
        chars[index] = CROCKFORD[(rest & 31) as usize];
        rest >>= 5;
    }
    String::from_utf8(chars.to_vec()).expect("crockford alphabet is ascii")
}

static LAST_ID_MS: AtomicU64 = AtomicU64::new(0);

/// Timestamp for generated ids, never going backwards.
///
/// Ids are stored as keys, so a wall clock that steps back would give a later
/// `_seq` an earlier prefix and make `_id` order disagree with offset order. A
/// process-wide floor keeps the high bits non-decreasing. It deliberately does not
/// count upwards when the clock stands still: ids written in the same millisecond
/// share the prefix and are ordered by the `_seq` in their low bits, so a fast
/// writer does not push its own clock into the future.
///
/// Across restarts the floor starts empty, so a clock that is behind the last
/// written id can still invert the order of ids written before and after it.
#[cfg(test)]
pub(crate) fn set_floor_for_test(value: u64) {
    LAST_ID_MS.store(value, Ordering::SeqCst);
}

fn monotonic_id_ms() -> u64 {
    let now = now_ms();
    LAST_ID_MS.fetch_max(now, Ordering::SeqCst).max(now)
}

/// Creation time of a document in epoch milliseconds.
///
/// Prefers an explicit numeric `created_at` and falls back to the timestamp
/// embedded in an event id. Returns `None` when neither is available: age
/// retention must treat unknown age as "not old" rather than delete blindly.
pub fn document_created_at_ms(doc: &Value) -> Option<i64> {
    match doc.get("created_at") {
        Some(Value::Number(number)) => number.as_i64().or_else(|| {
            number
                .as_f64()
                .filter(|value| value.is_finite())
                .map(|value| value as i64)
        }),
        Some(Value::String(text)) => text.parse::<i64>().ok(),
        _ => doc
            .get("_id")
            .and_then(Value::as_str)
            .and_then(id_timestamp_ms),
    }
}

#[cfg(test)]
mod id_tests {
    use super::*;

    #[test]
    fn event_ids_are_sortable_and_unique() {
        let a = new_event_id();
        let b = new_event_id();
        assert_eq!(a.len(), 26);
        assert_eq!(b.len(), 26);
        assert!(a < b);
    }

    #[test]
    fn stream_ids_follow_the_offset_and_never_go_backwards() {
        // The low bits carry the offset, so ids written in the same millisecond
        // still sort by `_seq` while their prefix stays a real timestamp.
        let ids: Vec<String> = (1..=64).map(new_stream_event_id).collect();
        for pair in ids.windows(2) {
            assert!(pair[0] < pair[1], "{} !< {}", pair[0], pair[1]);
        }
        let mut sorted = ids.clone();
        sorted.sort();
        assert_eq!(sorted, ids, "lexicographic order matches offset order");

        // The embedded time is still a plausible creation time.
        let stamp = id_timestamp_ms(&ids[0]).expect("id carries a timestamp");
        assert!(stamp > 0);
    }

    #[test]
    fn the_id_timestamp_floor_is_non_decreasing() {
        let stamps: Vec<u64> = (0..32).map(|_| monotonic_id_ms()).collect();
        for pair in stamps.windows(2) {
            assert!(pair[0] <= pair[1], "{:?}", pair);
        }
        // It tracks the clock rather than drifting away from it. The bound is
        // loose because the floor is process-wide and `the_floor_holds_after_a
        // _clock_step_back` may be running at the same time, deliberately pushing
        // it into the future.
        let now = now_ms();
        assert!(stamps[31] <= now + 10_000, "{:?} > {now}", stamps[31]);
    }

    #[test]
    fn the_floor_holds_after_a_clock_step_back() {
        // Simulate the clock going backwards by planting a floor far in the
        // future: the next id must reuse it instead of returning a smaller value.
        crate::events::set_floor_for_test(now_ms() + 5_000);
        let stamp = monotonic_id_ms();
        assert!(stamp >= now_ms() + 5_000, "{stamp}");
    }
}
