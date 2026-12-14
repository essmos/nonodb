//! MongoDB shadow reporting (T13d): sharded-aware diff entries.
//!
//! Shadow mode forwards an accepted write to MongoDB and appends one JSON
//! object per attempt to a JSONL report. On a sharded collection the single
//! store reasoning does not hold, so this module owns the reporting shapes
//! that make the sharded behaviour visible instead of collapsed:
//!
//! * a **partial write** names the shards written and the shards failed, is
//!   marked divergent and is *not* forwarded (never a `skipped` one-liner);
//! * **DDL** fans out to N per-shard operations, so a `createIndexes` that
//!   succeeded on nine of ten shards is reported as ten rows, one of them
//!   failed, and divergent;
//! * **unsupported-on-sharded** surfaces are classified with their typed code
//!   and are never reported as a MongoDB mismatch;
//! * a **read comparison** compares count and a stable checksum over a
//!   deterministic sorted sample, so a sharded read bug becomes a `divergent`
//!   compare entry rather than an invisible difference;
//! * the **timeout** is per request and is reported as the number of
//!   milliseconds actually used (`elapsed_ms`) against `timeout_ms`.
//!
//! The pure functions here are unit-tested without MongoDB or a daemon; the
//! network half lives in `mongo_wire.rs`.

use std::io::Write;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use bson::Document;
use serde_json::{json, Map, Value};

/// The documented three-second shadow timeout, applied per request.
pub const SHADOW_TIMEOUT_MS: u64 = 3_000;
/// Compare reads after this many shadowed sharded writes (default).
pub const DEFAULT_COMPARE_EVERY: u64 = 100;
/// Deterministic sorted sample size for the read comparison (default).
pub const DEFAULT_COMPARE_SAMPLE: usize = 1_000;

#[derive(Debug)]
pub struct ShadowConfig {
    pub host: String,
    pub port: u16,
    pub log: Option<PathBuf>,
    pub timeout_ms: u64,
    pub compare_every: u64,
    pub compare_sample: usize,
}

impl ShadowConfig {
    pub fn compare_enabled(&self) -> bool {
        self.compare_every > 0
    }
}

pub fn config() -> Option<&'static ShadowConfig> {
    static CONFIG: OnceLock<Option<ShadowConfig>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let raw = std::env::var("NONODB_MONGO_SHADOW_URL").ok()?;
            let raw = raw.trim();
            let Some(rest) = raw.strip_prefix("mongodb://") else {
                tracing::warn!("NONODB_MONGO_SHADOW_URL must start with mongodb://");
                return None;
            };
            if rest.contains('@') {
                tracing::warn!(
                    "MongoDB shadow mode does not support credentials; shadow mode disabled"
                );
                return None;
            }
            let authority = rest.split('/').next().unwrap_or(rest);
            let authority = authority.split('?').next().unwrap_or(authority);
            let (host, port) = match authority.rsplit_once(':') {
                Some((host, port)) => match port.parse::<u16>() {
                    Ok(port) => (host.trim_matches(['[', ']']).to_string(), port),
                    Err(_) => {
                        tracing::warn!("invalid port in NONODB_MONGO_SHADOW_URL");
                        return None;
                    }
                },
                None => (authority.to_string(), 27017),
            };
            if host.is_empty() {
                tracing::warn!("missing host in NONODB_MONGO_SHADOW_URL");
                return None;
            }
            let log = std::env::var_os("NONODB_MONGO_SHADOW_LOG").map(PathBuf::from);
            let timeout_ms = std::env::var("NONODB_MONGO_SHADOW_TIMEOUT_MS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .filter(|value| *value > 0)
                .unwrap_or(SHADOW_TIMEOUT_MS);
            let compare_every = std::env::var("NONODB_MONGO_SHADOW_COMPARE_EVERY")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(DEFAULT_COMPARE_EVERY);
            let compare_sample = std::env::var("NONODB_MONGO_SHADOW_COMPARE_SAMPLE")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .filter(|value| *value > 0)
                .unwrap_or(DEFAULT_COMPARE_SAMPLE);
            tracing::warn!(
                %host,
                port,
                log = ?log,
                timeout_ms,
                compare_every,
                compare_sample,
                "MongoDB shadow mode enabled (prototype: unauthenticated upstream)"
            );
            Some(ShadowConfig {
                host,
                port,
                log,
                timeout_ms,
                compare_every,
                compare_sample,
            })
        })
        .as_ref()
}

/// The kind of fan-out a wire command produces on a sharded collection.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ShadowKind {
    Write,
    Ddl,
    Read,
}

pub fn classify(command: &str) -> Option<ShadowKind> {
    match command {
        "insert" | "update" | "delete" | "findAndModify" | "findandmodify" => {
            Some(ShadowKind::Write)
        }
        "createIndexes" | "dropIndexes" | "create" | "drop" => Some(ShadowKind::Ddl),
        "find" | "count" | "distinct" | "aggregate" | "getMore" | "explain" => {
            Some(ShadowKind::Read)
        }
        _ => None,
    }
}

/// One sharded-unsupported surface, with the typed code NonoDB returns for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnsupportedSurface {
    pub command: &'static str,
    /// `""` for a whole command; a field/stage marker otherwise.
    pub marker: &'static str,
    pub operation: &'static str,
    pub code: &'static str,
    pub group: &'static str,
}

const fn surface(
    command: &'static str,
    marker: &'static str,
    operation: &'static str,
    group: &'static str,
) -> UnsupportedSurface {
    UnsupportedSurface {
        command,
        marker,
        operation,
        code: "unsupported_operation",
        group,
    }
}

/// The 20 unsupported-on-sharded operations the report classifies instead of
/// reporting them as MongoDB mismatches.
pub const UNSUPPORTED_ON_SHARDED: [UnsupportedSurface; 20] = [
    surface("write_batch", "", "write_batch", "atomic_across_shards"),
    surface("sql", "", "sql", "cross_shard_statement"),
    surface("explain", "", "explain", "plan"),
    surface("aggregate", "$out", "aggregate $out", "write_stage"),
    surface("aggregate", "$merge", "aggregate $merge", "write_stage"),
    surface("aggregate", "$facet", "aggregate $facet", "not_mergeable"),
    surface(
        "aggregate",
        "$graphLookup",
        "aggregate $graphLookup",
        "graph",
    ),
    surface(
        "aggregate",
        "$setWindowFields",
        "aggregate $setWindowFields",
        "not_mergeable",
    ),
    surface("aggregate", "$geoNear", "aggregate $geoNear", "geo"),
    surface(
        "aggregate",
        "$unionWith",
        "aggregate $unionWith",
        "not_mergeable",
    ),
    surface("aggregate", "$lookup", "aggregate $lookup", "not_mergeable"),
    surface(
        "aggregate",
        "$planCacheStats",
        "aggregate $planCacheStats",
        "system",
    ),
    surface(
        "aggregate",
        "$indexStats",
        "aggregate $indexStats",
        "system",
    ),
    surface("aggregate", "$collStats", "aggregate $collStats", "system"),
    surface("aggregate", "$currentOp", "aggregate $currentOp", "system"),
    surface(
        "aggregate",
        "$changeStream",
        "aggregate $changeStream",
        "streams",
    ),
    surface("find", "$text", "find $text", "search"),
    surface("update", "$text", "update $text", "search"),
    surface("delete", "$text", "delete $text", "search"),
    surface("count", "$text", "count $text", "search"),
];

fn contains_key(value: &Value, key: &str) -> bool {
    match value {
        Value::Object(map) => {
            map.contains_key(key) || map.values().any(|item| contains_key(item, key))
        }
        Value::Array(items) => items.iter().any(|item| contains_key(item, key)),
        _ => false,
    }
}

fn pipeline_has_stage(body: &Document, stage: &str) -> bool {
    let Ok(pipeline) = body.get_array("pipeline") else {
        return false;
    };
    pipeline.iter().any(|item| match item {
        bson::Bson::Document(doc) => doc.contains_key(stage),
        _ => false,
    })
}

fn filter_has(body: &Document, key: &str) -> bool {
    for field in ["filter", "query"] {
        let Ok(filter) = body.get_document(field) else {
            continue;
        };
        let matched = match crate::mongo_wire::bson_map::document_to_value(filter) {
            Ok(value) => contains_key(&value, key),
            Err(_) => filter.contains_key(key),
        };
        if matched {
            return true;
        }
    }
    false
}

/// Classifies a wire command/body as a sharded-unsupported surface.
///
/// `command` is the wire command name (or the HTTP operation name for
/// `write_batch`/`sql`, which have no wire command of their own).
pub fn unsupported_surface(command: &str, body: &Document) -> Option<UnsupportedSurface> {
    for surface in UNSUPPORTED_ON_SHARDED {
        if surface.command != command {
            continue;
        }
        let matched = match surface.marker {
            "" => true,
            "$text" => {
                filter_has(body, "$text")
                    || (matches!(command, "update" | "delete")
                        && crate::mongo_wire::bson_map::document_to_value(body)
                            .map(|value| contains_key(&value, "$text"))
                            .unwrap_or(false))
            }
            marker => pipeline_has_stage(body, marker),
        };
        if matched {
            return Some(surface);
        }
    }
    None
}

/// Typed NonoDB error codes that mean "no sharded semantics", never a diff.
pub fn is_sharded_unsupported_code(code: &str) -> bool {
    matches!(code, "unsupported_operation" | "cross_shard")
}

pub fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0)
}

pub fn bson_doc_json(doc: &Document) -> Value {
    crate::mongo_wire::bson_map::document_to_value(doc)
        .unwrap_or_else(|_| json!({"unrepresentable": true}))
}

fn base_entry(command: &str, database: &str, collection: &str) -> Map<String, Value> {
    let mut entry = Map::new();
    entry.insert("ts".into(), json!(now_ms()));
    entry.insert("command".into(), json!(command));
    entry.insert("database".into(), json!(database));
    entry.insert("collection".into(), json!(collection));
    entry
}

pub fn write_log(config: &ShadowConfig, entry: &Value) {
    let line = format!("{entry}\n");
    if let Some(path) = &config.log {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Err(error) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .and_then(|mut file| file.write_all(line.as_bytes()))
        {
            tracing::warn!(?error, path = %path.display(), "cannot append MongoDB shadow log");
        }
    } else {
        tracing::info!(%line, "MongoDB shadow result");
    }
}

/// Compares the shallow command reply fields the prototype documents.
pub fn command_diff(nonodb: &Document, mongodb: &Document) -> Vec<String> {
    let left = bson_doc_json(nonodb);
    let right = bson_doc_json(mongodb);
    let mut differences = Vec::new();
    for field in [
        "ok",
        "n",
        "nModified",
        "deleted",
        "upserted",
        "writeErrors",
        "writeConcernError",
    ] {
        if left.get(field) != right.get(field) {
            differences.push(field.to_string());
        }
    }
    differences
}

/// Canonical form used by the checksum: object keys are sorted, and the two
/// representations the wire adds are folded onto one number form.
///
/// MongoDB replies carry Extended JSON numbers (`{"$numberInt": "1"}`) while
/// the NonoDB shard read returns plain JSON numbers; without folding them the
/// comparison would report a checksum diff for the same document. Integral
/// doubles are folded to integers for the same reason.
pub fn canonical(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            if map.len() == 1 {
                for (key, form) in [
                    ("$numberInt", "int"),
                    ("$numberLong", "int"),
                    ("$numberDouble", "double"),
                ] {
                    if let Some(raw) = map.get(key).and_then(Value::as_str) {
                        if form == "int" {
                            if let Ok(number) = raw.parse::<i64>() {
                                return json!(number);
                            }
                        } else if let Ok(number) = raw.parse::<f64>() {
                            return canonical_number(number);
                        }
                    }
                }
            }
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut sorted = Map::new();
            for key in keys {
                sorted.insert(key.clone(), canonical(&map[key]));
            }
            Value::Object(sorted)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonical).collect()),
        Value::Number(number) => match number.as_i64() {
            Some(value) => json!(value),
            None => match number.as_u64() {
                Some(value) => json!(value),
                None => canonical_number(number.as_f64().unwrap_or_default()),
            },
        },
        other => other.clone(),
    }
}

fn canonical_number(number: f64) -> Value {
    if number.fract() == 0.0 && number.abs() < 9_007_199_254_740_992.0 {
        json!(number as i64)
    } else {
        json!(number)
    }
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Stable checksum over an ordered document sequence.
pub fn checksum(docs: &[Value]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for doc in docs {
        let bytes = serde_json::to_vec(&canonical(doc)).unwrap_or_default();
        hash = fnv1a64(&bytes) ^ hash.rotate_left(5);
    }
    format!("{hash:016x}")
}

/// One side of a read comparison.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub count: u64,
    pub checksum: String,
    pub sampled: usize,
}

impl Snapshot {
    pub fn to_json(&self) -> Value {
        json!({
            "count": self.count,
            "checksum": self.checksum,
            "sampled": self.sampled,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompareReport {
    pub identical: bool,
    pub differences: Vec<String>,
}

/// Count and checksum comparison. A count mismatch is reported first; the
/// checksum is compared independently so a same-count read bug still fails.
pub fn compare_snapshots(nonodb: &Snapshot, mongodb: &Snapshot) -> CompareReport {
    let mut differences = Vec::new();
    if nonodb.count != mongodb.count {
        differences.push("count".to_string());
    }
    if nonodb.checksum != mongodb.checksum || nonodb.sampled != mongodb.sampled {
        differences.push("checksum".to_string());
    }
    CompareReport {
        identical: differences.is_empty(),
        differences,
    }
}

/// Extracts the shards named as failed (`shard N: ...`) and rolled back
/// (`shard(s) [a, b, c]`) from a typed fan-out error message.
pub fn parse_failed_shards(message: &str) -> (Vec<usize>, Vec<usize>) {
    let mut failed = Vec::new();
    let mut rolled_back = Vec::new();
    let bytes = message.as_bytes();
    let mut index = 0;
    while index + 6 <= bytes.len() {
        if message[index..].starts_with("shard ") {
            let start = index + 6;
            let end = bytes[start..]
                .iter()
                .position(|byte| !byte.is_ascii_digit())
                .map(|offset| start + offset)
                .unwrap_or(bytes.len());
            if end > start {
                if let Ok(shard) = message[start..end].parse::<usize>() {
                    if bytes.get(end) == Some(&b':') && !failed.contains(&shard) {
                        failed.push(shard);
                    }
                }
            }
            index = end.max(index + 1);
            continue;
        }
        index += 1;
    }
    if let Some(start) = message.find("shard(s) [") {
        let list = &message[start + "shard(s) [".len()..];
        if let Some(end) = list.find(']') {
            for item in list[..end].split(',') {
                if let Ok(shard) = item.trim().parse::<usize>() {
                    if !rolled_back.contains(&shard) {
                        rolled_back.push(shard);
                    }
                }
            }
        }
    }
    (failed, rolled_back)
}

fn names(rows: &[(String, bool)]) -> Vec<String> {
    rows.iter().map(|(name, _)| name.clone()).collect()
}

/// Per-shard DDL status derived from the before/after index inventory.
///
/// `failing` is the command error message, when the command failed. Shards it
/// names as failed are `failed`; shards it names as rolled back are reported as
/// `rolled_back` (the write happened and was undone), which is still visible in
/// `written_shards` because the fan-out reached those shards.
pub fn ddl_shard_operations(
    operation: &str,
    index_names: &[String],
    before: &[Vec<(String, bool)>],
    after: &[Vec<(String, bool)>],
    failing: Option<&str>,
) -> Vec<Value> {
    let (failed, rolled_back) = failing.map(parse_failed_shards).unwrap_or_default();
    let creating = operation == "createIndexes";
    let mut rows = Vec::new();
    for (shard, after_rows) in after.iter().enumerate() {
        let before_names = before
            .get(shard)
            .map(|rows| names(rows))
            .unwrap_or_default();
        let after_names = names(after_rows);
        let name = index_names
            .iter()
            .find(|name| after_names.iter().any(|present| present == *name))
            .or_else(|| index_names.first())
            .cloned()
            .unwrap_or_default();
        let had = index_names
            .iter()
            .any(|name| before_names.iter().any(|present| present == name));
        let has = index_names
            .iter()
            .any(|name| after_names.iter().any(|present| present == name));
        let status = if failed.contains(&shard) {
            "failed"
        } else if creating {
            if has && !had {
                "written"
            } else if has {
                "already_present"
            } else if rolled_back.contains(&shard) {
                "rolled_back"
            } else if failing.is_some() {
                "not_applied"
            } else {
                "missing"
            }
        } else if had && !has {
            "dropped"
        } else if had && has {
            "failed"
        } else {
            "already_absent"
        };
        rows.push(json!({
            "shard": shard,
            "operation": if creating { "createIndex" } else { "dropIndex" },
            "index": name,
            "status": status,
        }));
    }
    rows
}

#[allow(clippy::too_many_arguments)]
pub fn ddl_entry(
    command: &str,
    database: &str,
    collection: &str,
    shard_count: usize,
    index_names: &[String],
    before: &[Vec<(String, bool)>],
    after: &[Vec<(String, bool)>],
    failing: Option<&str>,
    nonodb: Value,
) -> Value {
    let operations = ddl_shard_operations(command, index_names, before, after, failing);
    let mut written: Vec<usize> = Vec::new();
    let mut failed: Vec<usize> = Vec::new();
    for row in &operations {
        let shard = row["shard"].as_u64().unwrap_or_default() as usize;
        let status = row["status"].as_str().unwrap_or_default();
        if status == "failed" {
            failed.push(shard);
        } else if matches!(
            status,
            "written" | "dropped" | "rolled_back" | "already_present" | "already_absent"
        ) {
            written.push(shard);
        }
    }
    let divergent = !failed.is_empty();
    let mut entry = base_entry(command, database, collection);
    entry.insert("sharded".into(), json!(true));
    entry.insert("shard_count".into(), json!(shard_count));
    entry.insert("outcome".into(), json!("ddl"));
    entry.insert("operations".into(), json!(operations));
    entry.insert("written_shards".into(), json!(written));
    entry.insert("failed_shards".into(), json!(failed));
    entry.insert("divergent".into(), json!(divergent));
    entry.insert("forwarded".into(), json!(!divergent));
    entry.insert("nonodb".into(), nonodb);
    Value::Object(entry)
}

/// Per-shard `create`/`drop` status from shard-directory presence before and
/// after the command. A sharded `drop` removes one directory per shard, so the
/// report has N operations and a partial removal is divergent.
#[allow(clippy::too_many_arguments)]
pub fn collection_ddl_entry(
    command: &str,
    database: &str,
    collection: &str,
    shard_count: usize,
    before: &[bool],
    after: &[bool],
    failing: Option<&str>,
    nonodb: Value,
) -> Value {
    let creating = command == "create";
    let mut operations = Vec::with_capacity(after.len());
    let mut written: Vec<usize> = Vec::new();
    let mut failed: Vec<usize> = Vec::new();
    for (shard, present_after) in after.iter().enumerate() {
        let present_before = before.get(shard).copied().unwrap_or(false);
        let status = if creating {
            if !present_before && *present_after {
                written.push(shard);
                "created"
            } else if present_before {
                written.push(shard);
                "already_exists"
            } else {
                failed.push(shard);
                "failed"
            }
        } else if present_before && !*present_after {
            written.push(shard);
            "dropped"
        } else if present_before {
            failed.push(shard);
            "failed"
        } else {
            written.push(shard);
            "already_absent"
        };
        operations.push(json!({
            "shard": shard,
            "operation": if creating { "createCollection" } else { "dropCollection" },
            "status": status,
        }));
    }
    // A command that failed without naming a shard still diverges when a shard
    // did not reach the requested state; `failed` rows carry that.
    let divergent = !failed.is_empty();
    let mut entry = base_entry(command, database, collection);
    entry.insert("sharded".into(), json!(true));
    entry.insert("shard_count".into(), json!(shard_count));
    entry.insert("outcome".into(), json!("ddl"));
    entry.insert("operations".into(), json!(operations));
    entry.insert("written_shards".into(), json!(written));
    entry.insert("failed_shards".into(), json!(failed));
    entry.insert("divergent".into(), json!(divergent));
    entry.insert("forwarded".into(), json!(!divergent));
    if failing.is_some() {
        entry.insert("forwarded".into(), json!(false));
    }
    entry.insert("nonodb".into(), nonodb);
    Value::Object(entry)
}

pub fn partial_entry(
    command: &str,
    database: &str,
    collection: &str,
    shard_count: usize,
    error_code: &str,
    error_message: &str,
    details: Option<&Value>,
) -> Value {
    let committed = details
        .and_then(|value| value.get("committed_shards"))
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(Value::as_u64)
                .map(|shard| json!(shard))
                .collect::<Vec<Value>>()
        })
        .unwrap_or_default();
    let failed = details
        .and_then(|value| value.get("failed_shards"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut entry = base_entry(command, database, collection);
    entry.insert("sharded".into(), json!(true));
    entry.insert("shard_count".into(), json!(shard_count));
    entry.insert("outcome".into(), json!("partial"));
    entry.insert("written_shards".into(), json!(committed));
    entry.insert("failed_shards".into(), json!(failed));
    entry.insert("divergent".into(), json!(true));
    entry.insert("mismatch".into(), json!(false));
    entry.insert("forwarded".into(), json!(false));
    entry.insert(
        "nonodb".into(),
        json!({"code": error_code, "message": error_message}),
    );
    Value::Object(entry)
}

#[allow(clippy::too_many_arguments)]
pub fn unsupported_entry(
    command: &str,
    database: &str,
    collection: &str,
    sharded: bool,
    operation: &str,
    code: &str,
    group: &str,
    detail: &str,
) -> Value {
    let mut entry = base_entry(command, database, collection);
    entry.insert("sharded".into(), json!(sharded));
    entry.insert("outcome".into(), json!("unsupported"));
    entry.insert("operation".into(), json!(operation));
    entry.insert("code".into(), json!(code));
    entry.insert("group".into(), json!(group));
    entry.insert("divergent".into(), json!(false));
    entry.insert("mismatch".into(), json!(false));
    entry.insert("forwarded".into(), json!(false));
    entry.insert("nonodb".into(), json!({"code": code, "message": detail}));
    Value::Object(entry)
}

#[allow(clippy::too_many_arguments)]
pub fn write_entry(
    command: &str,
    database: &str,
    collection: &str,
    sharded: bool,
    shard_count: usize,
    diff: Vec<String>,
    nonodb: Value,
    mongodb: Value,
    timeout_ms: u64,
    elapsed_ms: u128,
) -> Value {
    let mut entry = base_entry(command, database, collection);
    entry.insert("sharded".into(), json!(sharded));
    if sharded {
        entry.insert("shard_count".into(), json!(shard_count));
    }
    entry.insert("outcome".into(), json!("compared"));
    entry.insert("diff".into(), json!(diff));
    entry.insert("mismatch".into(), json!(!diff.is_empty()));
    entry.insert("nonodb".into(), nonodb);
    entry.insert("mongodb".into(), mongodb);
    entry.insert("timeout_ms".into(), json!(timeout_ms));
    entry.insert("elapsed_ms".into(), json!(elapsed_ms));
    entry.insert("lag_ms".into(), json!(elapsed_ms));
    Value::Object(entry)
}

#[allow(clippy::too_many_arguments)]
pub fn forward_error_entry(
    command: &str,
    database: &str,
    collection: &str,
    sharded: bool,
    shard_count: usize,
    error: &str,
    timed_out: bool,
    timeout_ms: u64,
    elapsed_ms: u128,
) -> Value {
    let mut entry = base_entry(command, database, collection);
    entry.insert("sharded".into(), json!(sharded));
    if sharded {
        entry.insert("shard_count".into(), json!(shard_count));
    }
    entry.insert("outcome".into(), json!("error"));
    entry.insert("error".into(), json!(error));
    entry.insert("timed_out".into(), json!(timed_out));
    entry.insert("timeout_ms".into(), json!(timeout_ms));
    entry.insert("elapsed_ms".into(), json!(elapsed_ms));
    entry.insert("divergent".into(), json!(false));
    Value::Object(entry)
}

pub fn local_error_entry(
    command: &str,
    database: &str,
    collection: &str,
    sharded: bool,
    code: &str,
    message: &str,
) -> Value {
    let mut entry = base_entry(command, database, collection);
    entry.insert("sharded".into(), json!(sharded));
    entry.insert("outcome".into(), json!("nonodb_error"));
    entry.insert("code".into(), json!(code));
    entry.insert("error".into(), json!(message));
    entry.insert("divergent".into(), json!(false));
    entry.insert("forwarded".into(), json!(false));
    Value::Object(entry)
}

#[allow(clippy::too_many_arguments)]
pub fn compare_entry(
    command: &str,
    database: &str,
    collection: &str,
    sharded: bool,
    shard_count: usize,
    nonodb: &Snapshot,
    mongodb: Option<&Snapshot>,
    report: Option<&CompareReport>,
    error: Option<&str>,
    timed_out: bool,
    timeout_ms: u64,
    elapsed_ms: u128,
) -> Value {
    let mut entry = base_entry(command, database, collection);
    entry.insert("sharded".into(), json!(sharded));
    entry.insert("shard_count".into(), json!(shard_count));
    entry.insert("outcome".into(), json!("read_compare"));
    entry.insert("nonodb".into(), nonodb.to_json());
    entry.insert(
        "mongodb".into(),
        mongodb.map(Snapshot::to_json).unwrap_or(Value::Null),
    );
    let differences = report
        .map(|report| report.differences.clone())
        .unwrap_or_default();
    let identical = report.map(|report| report.identical).unwrap_or(false);
    entry.insert("identical".into(), json!(identical));
    entry.insert("differences".into(), json!(differences));
    // A comparison is never silently skipped: an unreachable upstream is an
    // error entry with a number, not an absent one.
    entry.insert("divergent".into(), json!(!identical));
    entry.insert("skipped".into(), json!(false));
    entry.insert(
        "error".into(),
        error.map(|value| json!(value)).unwrap_or(Value::Null),
    );
    entry.insert("timed_out".into(), json!(timed_out));
    entry.insert("timeout_ms".into(), json!(timeout_ms));
    entry.insert("elapsed_ms".into(), json!(elapsed_ms));
    Value::Object(entry)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn twenty_unsupported_surfaces_classify_with_typed_codes() {
        assert_eq!(UNSUPPORTED_ON_SHARDED.len(), 20);
        for surface in UNSUPPORTED_ON_SHARDED {
            assert_eq!(surface.code, "unsupported_operation");
        }
        let cases: Vec<(&str, Document)> = vec![
            ("write_batch", bson::doc! {}),
            ("sql", bson::doc! {}),
            ("explain", bson::doc! {}),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$out": "other"}], "cursor": {}},
            ),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$merge": {"into": "o"}}], "cursor": {}},
            ),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$facet": {"a": []}}], "cursor": {}},
            ),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$graphLookup": {"from": "x"}}], "cursor": {}},
            ),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$setWindowFields": {}}], "cursor": {}},
            ),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$geoNear": {}}], "cursor": {}},
            ),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$unionWith": "x"}], "cursor": {}},
            ),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$lookup": {"from": "x"}}], "cursor": {}},
            ),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$planCacheStats": {}}], "cursor": {}},
            ),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$indexStats": {}}], "cursor": {}},
            ),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$collStats": {}}], "cursor": {}},
            ),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$currentOp": {}}], "cursor": {}},
            ),
            (
                "aggregate",
                bson::doc! {"aggregate": "docs", "pipeline": [{"$changeStream": {}}], "cursor": {}},
            ),
            (
                "find",
                bson::doc! {"find": "docs", "filter": {"$text": {"$search": "x"}}},
            ),
            (
                "update",
                bson::doc! {"update": "docs", "updates": [{"q": {"$text": {"$search": "x"}}, "u": {}}]},
            ),
            (
                "delete",
                bson::doc! {"delete": "docs", "deletes": [{"q": {"$text": {"$search": "x"}}, "limit": 0}]},
            ),
            (
                "count",
                bson::doc! {"count": "docs", "query": {"$text": {"$search": "x"}}},
            ),
        ];
        assert_eq!(cases.len(), 20);
        for (command, body) in cases {
            let found = unsupported_surface(command, &body)
                .unwrap_or_else(|| panic!("{command} {body:?} must classify as unsupported"));
            assert_eq!(found.code, "unsupported_operation");
            assert!(!found.group.is_empty());
            assert!(!found.operation.is_empty());
        }
        // Ordinary filters and pipelines are not classified.
        assert!(
            unsupported_surface("find", &bson::doc! {"find": "docs", "filter": {"a": 1}}).is_none()
        );
        assert!(unsupported_surface(
            "aggregate",
            &bson::doc! {"aggregate": "docs", "pipeline": [{"$match": {}}], "cursor": {}}
        )
        .is_none());
    }

    #[test]
    fn checksum_is_order_sensitive_and_field_order_insensitive() {
        let a = json!({"_id": "a", "x": {"b": 1, "a": 2}});
        let b = json!({"x": {"a": 2, "b": 1}, "_id": "a"});
        assert_eq!(checksum(std::slice::from_ref(&a)), checksum(&[b]));
        let c = json!({"_id": "c"});
        assert_ne!(checksum(&[a, c.clone()]), checksum(&[c]));
        // MongoDB's Extended JSON number forms fold onto the plain form.
        assert_eq!(
            canonical(&json!({"n": {"$numberInt": "7"}})),
            canonical(&json!({"n": 7}))
        );
        assert_eq!(
            canonical(&json!({"n": {"$numberDouble": "2.5"}})),
            canonical(&json!({"n": 2.5}))
        );
        assert_eq!(
            canonical(&json!({"n": {"$numberLong": "7"}})),
            canonical(&json!({"n": 7.0}))
        );
    }

    #[test]
    fn compare_reports_count_and_checksum_differences() {
        let left = Snapshot {
            count: 10,
            checksum: "aa".into(),
            sampled: 10,
        };
        let same = compare_snapshots(&left, &left);
        assert!(same.identical);
        let wrong_count = Snapshot {
            count: 9,
            ..left.clone()
        };
        let report = compare_snapshots(&left, &wrong_count);
        assert!(!report.identical);
        assert_eq!(report.differences, vec!["count".to_string()]);
        // Same count, different documents: a sharded read bug still fails.
        let wrong_docs = Snapshot {
            checksum: "bb".into(),
            ..left.clone()
        };
        let report = compare_snapshots(&left, &wrong_docs);
        assert!(!report.identical);
        assert_eq!(report.differences, vec!["checksum".to_string()]);
    }

    #[test]
    fn partial_entry_names_written_and_failed_shards_and_never_says_skipped() {
        let details = json!({
            "committed_shards": [0, 1, 2, 5, 6],
            "failed_shards": [
                {"shard": 3, "code": "unavailable_shard", "message": "injected"},
                {"shard": 4, "code": "unavailable_shard", "message": "injected"},
                {"shard": 7, "code": "unavailable_shard", "message": "injected"},
            ],
        });
        let entry = partial_entry(
            "insert",
            "default",
            "docs",
            10,
            "partial_commit",
            "partial commit in insert_many",
            Some(&details),
        );
        assert_eq!(entry["outcome"], "partial");
        assert_eq!(entry["written_shards"], json!([0, 1, 2, 5, 6]));
        assert_eq!(entry["failed_shards"].as_array().unwrap().len(), 3);
        assert_eq!(entry["failed_shards"][2]["shard"], 7);
        assert_eq!(entry["forwarded"], false);
        assert_eq!(entry["divergent"], true);
        assert!(entry.get("skipped").is_none(), "no collapsed skipped entry");
    }

    #[test]
    fn ddl_partial_fanout_reports_ten_operations_and_diverges() {
        let before = vec![Vec::new(); 10];
        let mut after = vec![Vec::new(); 10];
        for (shard, slot) in after.iter_mut().enumerate() {
            if shard != 3 {
                *slot = vec![("v_1".to_string(), false)];
            }
        }
        // A rollback leaves nine shards without the index; the error names the
        // failed shard and the shards whose copies were undone.
        let mut rolled_back = after.clone();
        for rows in &mut rolled_back {
            rows.clear();
        }
        let failing = "sharded: create_index not supported (partial failure on shard 3: injected; rolled back copies created by this call on shard(s) [0, 1, 2, 4, 5, 6, 7, 8, 9])";
        let entry = ddl_entry(
            "createIndexes",
            "default",
            "docs",
            10,
            &["v_1".to_string()],
            &before,
            &rolled_back,
            Some(failing),
            json!({"code": "unsupported_operation", "message": failing}),
        );
        assert_eq!(entry["operations"].as_array().unwrap().len(), 10);
        assert_eq!(entry["divergent"], true);
        assert_eq!(entry["forwarded"], false);
        assert_eq!(entry["failed_shards"], json!([3]));
        assert_eq!(entry["written_shards"].as_array().unwrap().len(), 9);
        let statuses: Vec<&str> = entry["operations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["status"].as_str().unwrap())
            .collect();
        assert_eq!(statuses[3], "failed");
        assert_eq!(statuses[0], "rolled_back");

        // A clean fan-out is ten written operations and forwarding happens.
        let full: Vec<Vec<(String, bool)>> = vec![vec![("v_1".to_string(), false)]; 10];
        let clean = ddl_entry(
            "createIndexes",
            "default",
            "docs",
            10,
            &["v_1".to_string()],
            &before,
            &full,
            None,
            json!({"ok": 1.0}),
        );
        assert_eq!(clean["divergent"], false);
        assert_eq!(clean["forwarded"], true);
        assert!(clean["operations"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["status"] == "written"));

        // A partial drop is divergent and shows which shards still have it.
        let before_drop: Vec<Vec<(String, bool)>> = vec![vec![("v_1".to_string(), false)]; 10];
        let mut after_drop = before_drop.clone();
        for (shard, slot) in after_drop.iter_mut().enumerate() {
            if shard != 7 {
                *slot = Vec::new();
            }
        }
        let drop = ddl_entry(
            "dropIndexes",
            "default",
            "docs",
            10,
            &["v_1".to_string()],
            &before_drop,
            &after_drop,
            Some("partial failure on shard 7: injected; rerun drop_index to finish"),
            json!({"code": "unsupported_operation"}),
        );
        assert_eq!(drop["operations"].as_array().unwrap().len(), 10);
        assert_eq!(drop["failed_shards"], json!([7]));
        assert_eq!(drop["operations"][7]["status"], "failed");
        assert_eq!(drop["operations"][0]["status"], "dropped");
        assert_eq!(drop["divergent"], true);
    }

    #[test]
    fn collection_ddl_fans_out_and_partial_drop_diverges() {
        let before = vec![true; 10];
        let mut after = before.clone();
        after[6] = true; // shard 6 kept its directory
        for (shard, slot) in after.iter_mut().enumerate() {
            if shard != 6 {
                *slot = false;
            }
        }
        let entry = collection_ddl_entry(
            "drop",
            "default",
            "docs",
            10,
            &before,
            &after,
            Some("partial drop"),
            json!({"code": "internal_error"}),
        );
        assert_eq!(entry["operations"].as_array().unwrap().len(), 10);
        assert_eq!(entry["failed_shards"], json!([6]));
        assert_eq!(entry["operations"][6]["status"], "failed");
        assert_eq!(entry["operations"][0]["status"], "dropped");
        assert_eq!(entry["divergent"], true);
        assert_eq!(entry["forwarded"], false);

        let clean = collection_ddl_entry(
            "drop",
            "default",
            "docs",
            10,
            &before,
            &[false; 10],
            None,
            json!({"ok": 1.0}),
        );
        assert_eq!(clean["divergent"], false);
        assert_eq!(clean["written_shards"].as_array().unwrap().len(), 10);

        let create = collection_ddl_entry(
            "create",
            "default",
            "docs",
            10,
            &[false; 10],
            &[true; 10],
            None,
            json!({"ok": 1.0}),
        );
        assert_eq!(create["operations"].as_array().unwrap().len(), 10);
        assert!(create["operations"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["status"] == "created"));
        assert_eq!(create["divergent"], false);
    }

    #[test]
    fn timeout_is_a_number_not_a_phrase() {
        let entry = forward_error_entry(
            "insert",
            "default",
            "docs",
            true,
            10,
            "shadow MongoDB timed out",
            true,
            SHADOW_TIMEOUT_MS,
            3_004,
        );
        assert_eq!(entry["timeout_ms"], 3_000);
        assert_eq!(entry["elapsed_ms"], 3_004);
        assert_eq!(entry["timed_out"], true);
        assert!(entry["elapsed_ms"].is_number());
    }
}
