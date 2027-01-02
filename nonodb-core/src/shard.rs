//! Phase 1 logical sharding for columnar collections.
//!
//! A logical collection owns independent LMDB environments. Point operations
//! route by `_id`; writes that would touch multiple shards are rejected. This
//! module deliberately exposes sharding in the type so callers can see when a
//! query becomes scatter-gather.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use fs2::FileExt;
use sha2::{Digest, Sha256};

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::columnar::Settings as ColumnarSettings;
use crate::cypher::CypherOptions;
use crate::error::{Error, PartialCommitDetails, Result, ShardFailure};
use crate::events::{EventConfig, EVENTS_COLLECTION};
use crate::graph::{
    AdjEdge, AllShortestPathsOptions, GraphAlgorithmObserver, GraphAlgorithmOptions, GraphDef,
    GraphDirection, GraphMatchOptions, GraphView, HybridOptions, NeighborsOptions,
    ShortestPathOptions, TraverseOptions,
};
use crate::replication::{ReplicationChange, ReplicationOp};
use crate::search::{SearchIndexDef, SearchKind};
use crate::search_all::SearchAllRequest;
use crate::vector::{VectorDef, VectorMetric};
use crate::{
    FindAndModifyOptions, FindAndModifyOutcome, FindQuery, HistoryEntry, IndexSpec, LookupStats,
    Store, MAX_LOOKUP_RESPONSE_BYTES, MAX_LOOKUP_VALUES,
};

const CATALOG_FILE: &str = "catalog.json";
const CATALOG_LOCK: &str = "CATALOG.lock";
const SHARD_COLLECTION: &str = "docs";
/// Catalog schema written by this build. Schema 1 is the legacy format
/// (absolute shard paths, no lifecycle state, no routing epoch).
pub const CATALOG_SCHEMA: u32 = 2;
/// Catalog schema of `catalog.json` files written before catalog v2.
pub const LEGACY_CATALOG_SCHEMA: u32 = 1;
/// Logical profile of a sharded collection. Sharding is a separate axis from
/// the storage profile (see `docs/internal/sharding-backend-contract.md` §9 D1).
pub const SHARDED_PROFILE: &str = "columnar";
const SHARD_DIR_PREFIX: &str = "shard-";
/// Resume marker for a restarted sharded reindex.
const REINDEX_PROGRESS_FILE: &str = "reindex-progress.json";
const REINDEX_PROGRESS_SCHEMA: u32 = 1;
/// Per-shard idempotency ledger. Records live in the same LMDB transaction as
/// the documents they describe, so a committed shard write always has a
/// committed replay record and a rolled-back write always leaves no record.
const SHARD_OPS_DB: &str = "shard_ops";
const SHARD_OP_SCHEMA: u32 = 1;
const DEFAULT_SHARD_OP_TTL_SECS: u64 = 86_400;

#[derive(Debug, Serialize, Deserialize)]
struct ShardOpRecord {
    schema: u32,
    fingerprint: u64,
    ids: Vec<String>,
    created_ms: u64,
}

/// Per-shard reindex checkpoint, persisted after each completed shard.
///
/// `catalog_version` is the catalog identity the pass started on. Index
/// definitions live in the catalog, so a marker written for a different
/// version describes a different index set and must not be resumed silently.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct ShardReindexProgress {
    schema: u32,
    shards: usize,
    completed: Vec<usize>,
    per_shard: Vec<Value>,
    reindexed: usize,
    /// Absent on markers written before catalog identity was recorded.
    #[serde(default)]
    catalog_version: Option<u64>,
}

/// Test-only failpoint: stop a sharded reindex after N completed shards.
fn reindex_stop_after() -> Option<usize> {
    #[cfg(debug_assertions)]
    {
        if let Ok(value) = std::env::var("NONODB_SHARD_REINDEX_STOP_AFTER") {
            if let Ok(count) = value.parse::<usize>() {
                return Some(count);
            }
        }
        None
    }
    #[cfg(not(debug_assertions))]
    {
        None
    }
}

/// Test-only failpoint: make exactly one shard's reindex return a real error.
fn reindex_fail_shard() -> Option<usize> {
    #[cfg(debug_assertions)]
    {
        if let Ok(value) = std::env::var("NONODB_SHARD_REINDEX_FAIL_SHARD") {
            if let Ok(shard) = value.parse::<usize>() {
                return Some(shard);
            }
        }
        None
    }
    #[cfg(not(debug_assertions))]
    {
        None
    }
}

/// Test-only failpoint: make one shard of one index fan-out operation fail.
///
/// `NONODB_SHARD_INDEX_FAIL_SHARD` selects the shard. The optional
/// `NONODB_SHARD_INDEX_FAIL_OP` narrows the failure to one operation name so a
/// test can drop an index while ordinary reads keep working.
fn index_failpoint(operation: &str) -> Option<usize> {
    #[cfg(debug_assertions)]
    {
        let shard = std::env::var("NONODB_SHARD_INDEX_FAIL_SHARD")
            .ok()?
            .parse::<usize>()
            .ok()?;
        if let Ok(filter) = std::env::var("NONODB_SHARD_INDEX_FAIL_OP") {
            if filter != operation {
                return None;
            }
        }
        Some(shard)
    }
    #[cfg(not(debug_assertions))]
    {
        let _ = operation;
        None
    }
}

/// Test-only failpoint: make one shard of one maintenance fan-out fail.
///
/// `NONODB_SHARD_MAINTENANCE_FAIL` uses the form `<operation>:<shard>`, for
/// example `ttl_sweep:1` or `compact:0`. It is only honoured in debug builds.
fn shard_maintenance_failpoint(operation: &str, shard: usize) -> Option<Error> {
    #[cfg(debug_assertions)]
    {
        let selected = std::env::var("NONODB_SHARD_MAINTENANCE_FAIL").ok()?;
        let (wanted, index) = selected.split_once(':')?;
        if wanted != operation || index.parse::<usize>().ok()? != shard {
            return None;
        }
        Some(Error::Query(format!(
            "injected {operation} failure on shard {shard} (test failpoint)"
        )))
    }
    #[cfg(not(debug_assertions))]
    {
        let _ = (operation, shard);
        None
    }
}

fn shard_partial_failure(operation: &str, failures: &[String]) -> Error {
    Error::ShardedUnsupported {
        operation: operation.to_string(),
        reason: format!("partial failure on {}", failures.join("; ")),
    }
}

fn index_injected_failure(operation: &str, shard: usize) -> Option<Error> {
    (index_failpoint(operation) == Some(shard)).then(|| {
        Error::Query(format!(
            "injected {operation} failure on shard {shard} (test failpoint)"
        ))
    })
}

/// Test-only failpoint for the two partial-commit phases of a shard batch.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ShardWriteFailure {
    BeforeCommit,
    AfterCommit,
}

fn shard_write_failpoint(shard: usize) -> Option<ShardWriteFailure> {
    #[cfg(debug_assertions)]
    {
        // A comma-separated list forces a multi-shard partial commit, which is
        // the normal failure shape on ten shards (T7/T13d).
        let selected = std::env::var("NONODB_SHARD_WRITE_FAIL_SHARD").ok()?;
        let matched = selected
            .split(',')
            .filter_map(|item| item.trim().parse::<usize>().ok())
            .any(|selected| selected == shard);
        if !matched {
            return None;
        }
        match std::env::var("NONODB_SHARD_WRITE_FAIL_PHASE")
            .ok()
            .as_deref()
        {
            Some("after_commit") => Some(ShardWriteFailure::AfterCommit),
            _ => Some(ShardWriteFailure::BeforeCommit),
        }
    }
    #[cfg(not(debug_assertions))]
    {
        let _ = shard;
        None
    }
}

fn shard_op_ttl_ms() -> u64 {
    std::env::var("NONODB_SHARD_OP_TTL_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_SHARD_OP_TTL_SECS)
        .saturating_mul(1_000)
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn validate_request_id(request_id: &str) -> Result<()> {
    if request_id.is_empty() {
        return Err(Error::Query("`request_id` must not be empty".into()));
    }
    if request_id.len() > 128 {
        return Err(Error::Query(
            "`request_id` must be at most 128 bytes".into(),
        ));
    }
    if !request_id
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
    {
        return Err(Error::Query(
            "`request_id` may only contain ASCII letters, digits, `-`, `_`, `.`, and `:`".into(),
        ));
    }
    Ok(())
}

fn shard_op_key(collection: &str, catalog_version: u64, request_id: &str, shard: usize) -> Vec<u8> {
    format!(
        "{SHARD_OP_SCHEMA}\0{collection}\0{catalog_version}\0{request_id}\0{shard}\0insert_many"
    )
    .into_bytes()
}

fn shard_batch_fingerprint(rows: &[Value]) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for row in rows {
        let Ok(bytes) = serde_json::to_vec(row) else {
            continue;
        };
        for byte in bytes {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        hash ^= 0xff;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn deterministic_insert_id(request_id: &str, index: usize) -> String {
    let mut hash = stable_hash(request_id);
    hash ^= index as u64;
    hash = hash.wrapping_mul(0x100000001b3);
    format!("{hash:016x}-{index:08x}")
}

fn read_shard_op(
    db: &crate::heed::Database<crate::heed::types::Bytes, crate::heed::types::Bytes>,
    wtxn: &crate::heed::RwTxn<'_>,
    key: &[u8],
) -> Result<Option<ShardOpRecord>> {
    let Some(raw) = db.get(wtxn, key)? else {
        return Ok(None);
    };
    let record: ShardOpRecord = serde_json::from_slice(raw)?;
    if record.schema != SHARD_OP_SCHEMA {
        return Ok(None);
    }
    if now_ms().saturating_sub(record.created_ms) > shard_op_ttl_ms() {
        return Ok(None);
    }
    Ok(Some(record))
}

fn has_search_index(
    collection: &crate::Collection<'_>,
    kind: SearchKind,
    name: &str,
) -> Result<bool> {
    Ok(match kind {
        SearchKind::Text => collection
            .list_text_indexes()?
            .iter()
            .any(|item| item == name),
        SearchKind::Fuzzy => collection
            .list_fuzzy_indexes()?
            .iter()
            .any(|item| item == name),
    })
}

/// How a document `_id` maps to a physical shard.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ShardKey {
    #[default]
    Hash,
    /// Test/import helper: IDs carry a trailing `-sNN` shard suffix.
    Suffix,
}

impl ShardKey {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hash => "hash",
            Self::Suffix => "suffix",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "hash" => Some(Self::Hash),
            "suffix" => Some(Self::Suffix),
            _ => None,
        }
    }
}

/// Lifecycle state of the whole logical collection (catalog level).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CatalogState {
    /// A new catalog version is being materialized in a staging directory.
    Building,
    #[default]
    Active,
    /// Marked for deletion; data is draining and reads are no longer routed.
    Dropping,
    /// Catalog unreadable or the shard layout cannot be repaired.
    Failed,
}

impl CatalogState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Building => "building",
            Self::Active => "active",
            Self::Dropping => "dropping",
            Self::Failed => "failed",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "building" => Some(Self::Building),
            "active" => Some(Self::Active),
            "dropping" => Some(Self::Dropping),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

/// Per-shard lifecycle state.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ShardState {
    Building,
    #[default]
    Active,
    Draining,
    Failed,
}

impl ShardState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Building => "building",
            Self::Active => "active",
            Self::Draining => "draining",
            Self::Failed => "failed",
        }
    }
}

/// Public health state reported by `list_collections`.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ShardHealthState {
    #[default]
    Ok,
    Degraded,
    Building,
    Dropping,
    Failed,
}

impl ShardHealthState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Degraded => "degraded",
            Self::Building => "building",
            Self::Dropping => "dropping",
            Self::Failed => "failed",
        }
    }
}

/// A physical shard recorded in the catalog.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardEntry {
    pub id: usize,
    /// Catalog schema 2: path relative to the database root. Schema 1
    /// catalogs may still contain absolute paths, which are honoured as-is.
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub rows: u64,
    #[serde(default)]
    pub state: ShardState,
}

/// Metadata-only health snapshot. Computed without opening a single shard
/// environment: only the catalog and the shard directories are inspected.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardHealth {
    pub state: ShardHealthState,
    pub shards_total: usize,
    /// Number of shards reported as open. The core catalog layer never opens
    /// shards, so it reports the number of shard environments present on disk.
    /// The daemon's shard pool overrides this with the real open count.
    pub shards_open: usize,
    pub shards_missing: usize,
    pub shards_failed: usize,
    pub active_catalog_version: u64,
    pub repair_required: bool,
}

impl ShardHealth {
    pub fn is_ok(&self) -> bool {
        self.state == ShardHealthState::Ok
    }

    pub fn to_value(&self) -> Value {
        json!({
            "state": self.state.as_str(),
            "shards_total": self.shards_total,
            "shards_open": self.shards_open,
            "shards_missing": self.shards_missing,
            "shards_failed": self.shards_failed,
            "active_catalog_version": self.active_catalog_version,
            "repair_required": self.repair_required,
        })
    }
}

/// Result of comparing a catalog with the shard directories on disk.
///
/// `missing_shards` and `failed_shards` are recorded shards that cannot be
/// used. `extra_shards` are `shard-*` directories below the collection root
/// that no catalog entry references; they are never silently deleted because
/// they may hold the only copy of an interrupted publish.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardLayoutReport {
    pub name: String,
    pub catalog_version: u64,
    pub shards_recorded: usize,
    pub shards_present: usize,
    pub missing_shards: Vec<usize>,
    pub failed_shards: Vec<usize>,
    pub extra_shards: Vec<String>,
}

impl ShardLayoutReport {
    pub fn is_clean(&self) -> bool {
        self.missing_shards.is_empty()
            && self.failed_shards.is_empty()
            && self.extra_shards.is_empty()
    }

    pub fn to_value(&self) -> Value {
        json!({
            "name": self.name,
            "catalog_version": self.catalog_version,
            "shards_recorded": self.shards_recorded,
            "shards_present": self.shards_present,
            "missing_shards": self.missing_shards,
            "failed_shards": self.failed_shards,
            "extra_shards": self.extra_shards,
            "clean": self.is_clean(),
        })
    }
}

/// Outcome of an offline catalog/disk repair pass.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardRepairReport {
    pub name: String,
    pub catalog_version_before: u64,
    pub catalog_version_after: u64,
    pub shards_recorded: usize,
    pub shards_present: usize,
    pub removed_temp_files: usize,
    pub cleared_repair_required: bool,
    pub activated_building: bool,
    pub repaired: bool,
}

impl ShardRepairReport {
    pub fn to_value(&self) -> Value {
        json!({
            "name": self.name,
            "catalog_version_before": self.catalog_version_before,
            "catalog_version_after": self.catalog_version_after,
            "shards_recorded": self.shards_recorded,
            "shards_present": self.shards_present,
            "removed_temp_files": self.removed_temp_files,
            "cleared_repair_required": self.cleared_repair_required,
            "activated_building": self.activated_building,
            "repaired": self.repaired,
        })
    }
}

/// Outcome of restoring one shard from its own offline backup.
///
/// `documents` and `key_range_checksum` are recomputed from the restored
/// environment, not copied from the backup report, so a truncated or mixed
/// copy cannot claim success. `other_shards_changed` is always `false` by
/// construction: the restore writes only the target shard directory.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardRestoreReport {
    pub name: String,
    pub shard: usize,
    pub path: String,
    pub documents: usize,
    pub bytes: u64,
    /// SHA-256 of the restored `data.mdb`.
    pub sha256: String,
    /// SHA-256 over the sorted `_id` values of the restored shard. This is the
    /// shard's key-range identity, independent of LMDB page layout.
    pub key_range_checksum: String,
    pub state_before: String,
    pub state_after: String,
    pub catalog_version_before: u64,
    pub catalog_version_after: u64,
    pub rolled_back: bool,
}

impl ShardRestoreReport {
    pub fn to_value(&self) -> Value {
        json!({
            "name": self.name,
            "shard": self.shard,
            "path": self.path,
            "documents": self.documents,
            "bytes": self.bytes,
            "sha256": self.sha256,
            "key_range_checksum": self.key_range_checksum,
            "state_before": self.state_before,
            "state_after": self.state_after,
            "catalog_version_before": self.catalog_version_before,
            "catalog_version_after": self.catalog_version_after,
            "rolled_back": self.rolled_back,
            "other_shards_changed": false,
        })
    }
}

/// Options for creating a logical sharded collection.
#[derive(Debug, Clone)]
pub struct ShardOptions {
    pub shards: usize,
    pub map_size: usize,
    pub settings: ColumnarSettings,
    pub key: ShardKey,
    /// When present, every shard is created as a **native time-series
    /// collection** with these settings instead of a general columnar one.
    /// The logical shard key is then `hash(metaField)`.
    pub timeseries: Option<crate::timeseries::Settings>,
    /// When present, every shard is created as a field-level `vault`
    /// collection with this encryption policy. Routing stays `hash(_id)` so
    /// `_id` keeps the same global uniqueness it has on one store.
    pub encryption: Option<crate::field_vault::Policy>,
}

impl Default for ShardOptions {
    fn default() -> Self {
        Self {
            shards: 10,
            map_size: std::env::var("NONODB_MAP_SIZE")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(32usize * 1024 * 1024 * 1024),
            settings: ColumnarSettings::default(),
            key: ShardKey::Hash,
            timeseries: None,
            encryption: None,
        }
    }
}

fn default_catalog_schema() -> u32 {
    // Missing `schema` means the file predates catalog v2.
    LEGACY_CATALOG_SCHEMA
}

fn default_catalog_version() -> u64 {
    1
}

fn default_routing_epoch() -> u64 {
    1
}

fn default_map_size() -> usize {
    ShardOptions::default().map_size
}

/// One immutable routing step added by a completed reshard.
///
/// Routing is evaluated from the newest step to the oldest: a document belongs
/// to `shard` when its hash is congruent to `shard` modulo `shard_count`.
/// Appending a step therefore moves documents **only onto the new shard**;
/// every other document keeps its previous physical shard. Legacy catalogs
/// have no steps and keep the historical `hash % shard_count` routing.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RoutingStep {
    pub shard_count: usize,
    pub shard: usize,
}

/// Durable phase of an interrupted add-shard/rollback operation.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReshardPhase {
    /// Copy documents that route to the new shard. Source copies stay intact.
    Copying,
    /// Delete the source copies after every moved document was verified.
    Deleting,
    /// Copy documents from the added shard back to the previous topology.
    RollingBack,
}

impl ReshardPhase {
    pub fn label(self) -> &'static str {
        match self {
            Self::Copying => "copying",
            Self::Deleting => "deleting",
            Self::RollingBack => "rolling_back",
        }
    }
}

/// Journal for one in-flight reshard. It lives in `catalog.json`, so every
/// progress step is durable and a restart can resume from the recorded phase.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardMigration {
    pub operation: String,
    pub previous_shards: usize,
    pub previous_routing_epoch: u64,
    pub added: ShardEntry,
    pub phase: ReshardPhase,
    #[serde(default)]
    pub copy_done: Vec<usize>,
    #[serde(default)]
    pub delete_done: Vec<usize>,
    #[serde(default)]
    pub moved_documents: u64,
    #[serde(default)]
    pub started_ms: u64,
}

impl ShardMigration {
    pub fn phase_label(&self) -> &'static str {
        self.phase.label()
    }
}

/// The last completed add-shard operation, retained so it can be rolled back.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReshardRecord {
    pub added_shard: ShardEntry,
    pub previous_shards: usize,
    pub previous_routing_epoch: u64,
    pub completed_version: u64,
}

/// In-flight online graph rebuild of a sharded collection.
///
/// The per-shard scan cursors live in each edge shard (so a scan resumes after
/// a restart and concurrent edge writes are mirrored into the target
/// generation); this catalog record makes "a rebuild is running" cheap to
/// observe without opening any shard environment.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardGraphRebuild {
    pub target_generation: u64,
}

/// Versioned on-disk catalog of a logical sharded collection.
///
/// Schema 2 adds lifecycle state, a routing epoch, relative shard paths and
/// per-shard row counts. Every new field is `serde(default)`, so legacy
/// schema-1 `catalog.json` files keep loading unchanged.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardCatalog {
    /// Catalog schema version; `1` for legacy files without the field.
    #[serde(default = "default_catalog_schema")]
    pub schema: u32,
    /// Monotonic catalog version, bumped on every published metadata change.
    #[serde(default = "default_catalog_version")]
    pub version: u64,
    pub name: String,
    #[serde(default = "default_shard_collection")]
    pub collection: String,
    /// Logical profile. Sharded collections keep `columnar` (contract §9 D1).
    #[serde(default = "default_profile")]
    pub profile: String,
    #[serde(default)]
    pub settings: ColumnarSettings,
    #[serde(default = "default_map_size")]
    pub map_size: usize,
    #[serde(default)]
    pub key: ShardKey,
    /// Immutable routing epoch. The shard count may only change together with
    /// a new epoch, so old routing decisions remain interpretable.
    #[serde(default = "default_routing_epoch")]
    pub routing_epoch: u64,
    /// Immutable routing steps appended by completed add-shard operations.
    /// Empty means the legacy modulo routing of the initial shard count.
    #[serde(default)]
    pub routing_steps: Vec<RoutingStep>,
    /// In-flight reshard journal. While present the collection is in
    /// `building` and data operations fail with `catalog_busy` instead of
    /// reading a half-moved document set.
    #[serde(default)]
    pub migration: Option<ShardMigration>,
    /// Last completed add-shard, retained as the rollback target.
    #[serde(default)]
    pub last_reshard: Option<ReshardRecord>,
    #[serde(default)]
    pub state: CatalogState,
    /// Logical TTL retention; shards must converge to it (contract §2.2 TTL).
    #[serde(default)]
    pub ttl_seconds: Option<u64>,
    /// Date-field TTL mode. `None` means insertion-based TTL (or no TTL).
    #[serde(default)]
    pub ttl_field: Option<String>,
    #[serde(default)]
    pub ttl_purge_history: bool,
    /// Adaptive write profile selected for the whole collection
    /// (`standard`, `columnar`, or `segment`). Empty on legacy catalogs.
    #[serde(default)]
    pub write_profile: String,
    /// Time-series settings when the logical collection is time-series.
    #[serde(default)]
    pub timeseries: Option<crate::timeseries::Settings>,
    /// Field-level encryption policy when the logical profile is `vault`.
    /// Every shard enforces this same policy; the daemon still requires the
    /// per-request tenant headers before any document can be read or written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encryption: Option<crate::field_vault::Policy>,
    /// Automatic change-event settings, authoritative for every shard.
    /// `None` means events are disabled. Every shard converges to this value
    /// on open and after a metadata publish; shard writes then stage events in
    /// the shard environment and the daemon appends them to the database
    /// `_events` collection (see `docs/events.md`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub events: Option<EventConfig>,
    #[serde(default)]
    pub history_max_versions: Option<usize>,
    /// Logical graph definition rooted at this collection.
    ///
    /// The definition uses logical collection names. Node shards keep no
    /// shard-local graph definition for a cross-collection graph; the edge
    /// shards carry a local edge binding (adjacency index) keyed by the
    /// logical node collection name. `None` means no graph is configured (or
    /// the catalog predates logical graph definitions).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph: Option<GraphDef>,
    /// In-flight online graph rebuild (see [`ShardGraphRebuild`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph_rebuild: Option<ShardGraphRebuild>,
    /// Per-shard `(index name, unique)` metadata. `None` means a catalog
    /// written before index metadata was recorded; new collections and index
    /// changes fill it. `index_status` reads this instead of opening shards.
    #[serde(default)]
    pub indexes: Option<Vec<Vec<(String, bool)>>>,
    /// Set by startup reconciliation when the catalog and the on-disk shard
    /// directories disagree and an operator must intervene.
    #[serde(default)]
    pub repair_required: bool,
    /// Role epoch written by a manual promotion of a replica.  A promoted
    /// replica refuses writers that still present an older epoch.
    #[serde(default)]
    pub replication_epoch: u64,
    #[serde(default)]
    pub shards: Vec<ShardEntry>,
    /// Last reconciled health snapshot written by the daemon. Offline tools
    /// may leave it at the default; [`ShardCatalog::health`] recomputes it
    /// from the filesystem when a root is available.
    #[serde(default)]
    pub health: ShardHealth,
}

fn default_shard_collection() -> String {
    SHARD_COLLECTION.to_string()
}

fn default_profile() -> String {
    SHARDED_PROFILE.to_string()
}

/// Everything `list_collections` needs about a sharded collection, derived
/// from the catalog and the filesystem only. No shard environment is opened.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CatalogInfo {
    pub name: String,
    pub profile: String,
    pub sharded: bool,
    pub catalog_version: u64,
    pub schema: u32,
    pub routing_epoch: u64,
    pub state: CatalogState,
    pub shard_key: ShardKey,
    pub shard_count: usize,
    pub map_size: usize,
    pub settings: ColumnarSettings,
    pub ttl_seconds: Option<u64>,
    pub ttl_field: Option<String>,
    pub ttl_purge_history: bool,
    pub write_profile: String,
    pub timeseries: Option<crate::timeseries::Settings>,
    /// `true` when every recorded shard path is relative to the database root.
    pub relative_paths: bool,
    pub repair_required: bool,
    pub shards: Vec<ShardEntry>,
    pub health: ShardHealth,
}

impl CatalogInfo {
    /// Builds the `collection_info` entry of `list_collections`.
    pub fn collection_info(&self) -> Value {
        json!({
            "name": self.name,
            "profile": self.profile,
            "columnar": self.settings,
            "sharded": true,
            "shard_count": self.shard_count,
            "shard_key": self.shard_key.as_str(),
            "catalog_version": self.catalog_version,
            "routing_epoch": self.routing_epoch,
            "ttl_seconds": self.ttl_seconds,
            "ttl_field": self.ttl_field,
            "ttl_purge_history": self.ttl_purge_history,
            "write_profile": self.write_profile,
            "timeseries": self.timeseries,
            "health": self.health,
        })
    }
}

fn write_profile_for_settings(settings: &ColumnarSettings) -> &'static str {
    if settings.storage == crate::columnar::Storage::Legacy {
        "columnar"
    } else {
        "segment"
    }
}

impl ShardCatalog {
    /// Number of recorded shards (not the number of open environments).
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Reconciles derived health fields when a catalogue was registered by an
    /// offline tool that only wrote the shard list.
    pub fn normalized_health(&self) -> ShardHealth {
        let mut health = self.health.clone();
        if health.shards_total == 0 {
            health.shards_total = self.shards.len();
        }
        if health.active_catalog_version == 0 {
            health.active_catalog_version = self.version;
        }
        if health.shards_open == 0 && health.shards_missing == 0 && health.shards_failed == 0 {
            health.shards_open = self.shards.len();
        }
        health
    }

    /// Additive `list_collections.collection_info[]` fields.
    pub fn info_fields(&self) -> serde_json::Map<String, Value> {
        let mut info = serde_json::Map::new();
        info.insert("sharded".into(), Value::Bool(true));
        info.insert("shard_count".into(), json!(self.shard_count()));
        info.insert("shard_key".into(), json!(self.key));
        info.insert("catalog_version".into(), json!(self.version));
        info.insert("routing_epoch".into(), json!(self.routing_epoch));
        info.insert("state".into(), json!(self.state.as_str()));
        info.insert("health".into(), self.normalized_health().to_value());
        info.insert("ttl_seconds".into(), json!(self.ttl_seconds));
        info.insert("ttl_field".into(), json!(self.ttl_field));
        info.insert("ttl_purge_history".into(), json!(self.ttl_purge_history));
        info.insert(
            "write_profile".into(),
            json!(self.effective_write_profile()),
        );
        info.insert("timeseries".into(), json!(self.timeseries));
        info
    }

    /// The adaptive write profile stored in this catalog. Legacy catalogs
    /// derive it from the columnar storage mode.
    pub fn effective_write_profile(&self) -> &str {
        if !self.write_profile.is_empty() {
            return &self.write_profile;
        }
        write_profile_for_settings(&self.settings)
    }

    /// True when the shards themselves are native time-series collections.
    ///
    /// A logical `timeseries` settings object can also be recorded on a
    /// columnar shard layout (the pre-T20 adapter). That legacy shape keeps
    /// `_id` routing and a generic per-shard delete for retention; only
    /// `profile: vault` encrypts selected fields on every shard.
    pub fn is_field_vault(&self) -> bool {
        self.profile == "vault"
    }

    /// `profile: timeseries` materialises native buckets on every shard.
    pub fn is_native_timeseries(&self) -> bool {
        self.timeseries.is_some() && self.profile == "timeseries"
    }

    pub fn is_active(&self) -> bool {
        self.state == CatalogState::Active
    }

    /// Bumps and returns the new catalog version.
    pub fn next_version(&mut self) -> u64 {
        self.version = self.version.saturating_add(1).max(1);
        self.version
    }

    /// Shard count used by the oldest (pre-reshard) modulo routing.
    pub fn base_shard_count(&self) -> usize {
        self.routing_steps
            .first()
            .map(|step| step.shard_count.saturating_sub(1))
            .unwrap_or(self.shards.len())
            .max(1)
    }

    /// Hash routing for this catalog. `steps` may include a prospective step
    /// during migration; pass an empty slice to ignore them.
    pub fn route_hash_with(&self, id: &str, steps: &[RoutingStep]) -> usize {
        let hash = stable_hash(id);
        for step in steps.iter().rev() {
            if step.shard_count == 0 || step.shard >= step.shard_count {
                continue;
            }
            if hash % step.shard_count as u64 == step.shard as u64 {
                return step.shard;
            }
        }
        (hash % self.base_shard_count() as u64) as usize
    }

    /// Current hash routing.
    pub fn route_hash(&self, id: &str) -> usize {
        self.route_hash_with(id, &self.routing_steps)
    }

    /// Returns `catalog_busy` while a reshard journal is present.
    pub fn ensure_writable_topology(&self) -> Result<()> {
        if let Some(migration) = &self.migration {
            return Err(Error::CatalogBusy {
                name: self.name.clone(),
                catalog_version: self.version,
                state: migration.phase_label().to_string(),
            });
        }
        if self.state != CatalogState::Active {
            return Err(Error::CatalogBusy {
                name: self.name.clone(),
                catalog_version: self.version,
                state: self.state.as_str().to_string(),
            });
        }
        Ok(())
    }

    /// Absolute shard directory, resolving relative paths against the
    /// database root (the directory that owns `catalog.json`).
    pub fn shard_path(&self, root: &Path, shard: &ShardEntry) -> PathBuf {
        let path = Path::new(&shard.path);
        if path.is_absolute() {
            path.to_path_buf()
        } else {
            root.join(path)
        }
    }

    pub fn relative_paths(&self) -> bool {
        self.shards
            .iter()
            .all(|shard| !Path::new(&shard.path).is_absolute())
    }

    /// Converts absolute shard paths that live below `root` to relative paths.
    /// Older `attach_existing` calls could persist absolute paths, which made a
    /// copied database keep writing to the original shard directories.
    pub fn normalize_paths(&mut self, root: &Path) -> bool {
        let canonical_root = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
        let mut changed = false;
        for shard in &mut self.shards {
            let path = Path::new(&shard.path);
            if !path.is_absolute() {
                continue;
            }
            let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
            let Ok(relative) = canonical.strip_prefix(&canonical_root) else {
                continue;
            };
            shard.path = relative.to_string_lossy().into_owned();
            changed = true;
        }
        changed
    }

    /// Cheap presence probe: the shard directory must contain `data.mdb`.
    pub fn shard_present(&self, root: &Path, shard: &ShardEntry) -> bool {
        self.shard_path(root, shard).join("data.mdb").exists()
    }

    /// Metadata-only health snapshot (no shard environment is opened).
    pub fn health(&self, root: &Path) -> ShardHealth {
        let mut present = 0usize;
        let mut missing = 0usize;
        let mut failed = 0usize;
        for shard in &self.shards {
            if shard.state == ShardState::Failed {
                failed += 1;
                continue;
            }
            if self.shard_present(root, shard) {
                present += 1;
            } else {
                missing += 1;
            }
        }
        let repair_required = self.repair_required || missing > 0 || failed > 0;
        let state = match self.state {
            CatalogState::Building => ShardHealthState::Building,
            CatalogState::Dropping => ShardHealthState::Dropping,
            CatalogState::Failed => ShardHealthState::Failed,
            CatalogState::Active if missing > 0 || failed > 0 || self.repair_required => {
                ShardHealthState::Degraded
            }
            CatalogState::Active => ShardHealthState::Ok,
        };
        ShardHealth {
            state,
            shards_total: self.shards.len(),
            shards_open: present,
            shards_missing: missing,
            shards_failed: failed,
            active_catalog_version: self.version,
            repair_required,
        }
    }

    /// Fails when a recorded shard is missing or marked failed. Intended for
    /// startup reconciliation and `attach_existing`; it never opens the shard.
    pub fn validate(&self, root: &Path) -> Result<()> {
        let missing: Vec<String> = self
            .shards
            .iter()
            .filter(|shard| shard.state != ShardState::Failed)
            .filter(|shard| !self.shard_present(root, shard))
            .map(|shard| shard.id.to_string())
            .collect();
        if !missing.is_empty() {
            let noun = if missing.len() == 1 {
                "shard"
            } else {
                "shards"
            };
            return Err(Error::Query(format!(
                "sharded collection `{}` is missing {noun} {} (catalog version {})",
                self.name,
                missing.join(", "),
                self.version
            )));
        }
        let failed: Vec<String> = self
            .shards
            .iter()
            .filter(|shard| shard.state == ShardState::Failed)
            .map(|shard| shard.id.to_string())
            .collect();
        if !failed.is_empty() {
            let noun = if failed.len() == 1 { "shard" } else { "shards" };
            return Err(Error::Query(format!(
                "sharded collection `{}` has failed {noun} {} (catalog version {})",
                self.name,
                failed.join(", "),
                self.version
            )));
        }
        if let Some(last) = self.routing_steps.last() {
            if last.shard_count != self.shards.len() || last.shard + 1 != self.shards.len() {
                return Err(Error::Query(format!(
                    "sharded collection `{}` has an inconsistent routing topology: {} shards but last routing step targets {} of {} (catalog version {})",
                    self.name,
                    self.shards.len(),
                    last.shard,
                    last.shard_count,
                    self.version
                )));
            }
        }
        Ok(())
    }

    /// Compares the recorded shard set with the `shard-*` directories on disk.
    /// Metadata only: no shard environment is opened and nothing is deleted.
    pub fn layout(&self, root: &Path) -> ShardLayoutReport {
        let collection_root = root.join(&self.name);
        let mut missing = Vec::new();
        let mut failed = Vec::new();
        let mut present = 0usize;
        let mut referenced = BTreeMap::<PathBuf, usize>::new();
        for shard in &self.shards {
            let path = self.shard_path(root, shard);
            let key = std::fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
            referenced.insert(key, shard.id);
            if shard.state == ShardState::Failed {
                failed.push(shard.id);
            } else if self.shard_present(root, shard) {
                present += 1;
            } else {
                missing.push(shard.id);
            }
        }
        let mut extra = Vec::new();
        if let Ok(entries) = std::fs::read_dir(&collection_root) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if !name.starts_with(SHARD_DIR_PREFIX) {
                    continue;
                }
                if !entry.file_type().is_ok_and(|ty| ty.is_dir()) {
                    continue;
                }
                let path = entry.path();
                let key = std::fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
                if !referenced.contains_key(&key) {
                    extra.push(name.into_owned());
                }
            }
        }
        extra.sort();
        ShardLayoutReport {
            name: self.name.clone(),
            catalog_version: self.version,
            shards_recorded: self.shards.len(),
            shards_present: present,
            missing_shards: missing,
            failed_shards: failed,
            extra_shards: extra,
        }
    }

    /// Metadata-only description; never opens a shard environment.
    pub fn info(&self, root: &Path) -> CatalogInfo {
        CatalogInfo {
            name: self.name.clone(),
            profile: self.profile.clone(),
            sharded: true,
            catalog_version: self.version,
            schema: self.schema,
            routing_epoch: self.routing_epoch,
            state: self.state,
            shard_key: self.key,
            shard_count: self.shard_count(),
            map_size: self.map_size,
            settings: self.settings.clone(),
            ttl_seconds: self.ttl_seconds,
            ttl_field: self.ttl_field.clone(),
            ttl_purge_history: self.ttl_purge_history,
            write_profile: self.effective_write_profile().to_string(),
            timeseries: self.timeseries.clone(),
            relative_paths: self.relative_paths(),
            repair_required: self.repair_required,
            shards: self.shards.clone(),
            health: self.health(root),
        }
    }

    /// Relative path for a shard directory below the database root.
    pub fn relative_shard_path(root: &Path, path: &Path) -> String {
        let canonical_root = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
        let canonical_path = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        canonical_path
            .strip_prefix(&canonical_root)
            .unwrap_or(&canonical_path)
            .to_string_lossy()
            .into_owned()
    }
}

/// Exclusive advisory lock preventing two processes from writing one logical
/// catalog/shard set at the same time.
pub struct CatalogLock {
    file: File,
}

/// Number of times to retry the exclusive catalog lock before treating the
/// contention as a real cross-process writer conflict.
const CATALOG_LOCK_RETRIES: usize = 20;
const CATALOG_LOCK_RETRY_MILLIS: u64 = 10;

impl CatalogLock {
    fn acquire(root: &Path) -> Result<Self> {
        std::fs::create_dir_all(root)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join(CATALOG_LOCK))?;
        // The daemon can issue overlapping requests for the same collection
        // (create then an immediate list/read). A second handle in this
        // process briefly sees the first handle's exclusive lock. Wait out
        // that same-process window before reporting a real cross-process
        // writer conflict.
        let mut last_error = None;
        for attempt in 0..CATALOG_LOCK_RETRIES {
            match file.try_lock_exclusive() {
                Ok(()) => return Ok(Self { file }),
                Err(error) => {
                    last_error = Some(error);
                    if attempt + 1 < CATALOG_LOCK_RETRIES {
                        std::thread::sleep(std::time::Duration::from_millis(
                            CATALOG_LOCK_RETRY_MILLIS,
                        ));
                    }
                }
            }
        }
        let error = last_error.expect("at least one lock attempt");
        Err(Error::Query(format!(
            "catalog `{}` is locked by another writer: {error}",
            root.display()
        )))
    }
}

impl Drop for CatalogLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

/// Count of calls to the pre-T1c per-shard index listing.
///
/// This is deliberately available in normal builds so tests in the daemon can
/// prove its user-facing `index_status` handler never takes that path.
pub static INDEX_STATUS_FALLBACK_CALLS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Documents buffered by the measured full-input sharded aggregation fallback.
/// Tests reset and read this to prove that streaming stages never materialize
/// the whole logical collection.
pub static SHARDED_AGG_MATERIALIZED_DOCS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Number of pipelines that could not use a bounded streaming plan and fell
/// back to `aggregate_global`.
pub static SHARDED_AGG_GLOBAL_FALLBACKS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Documents pulled through a bounded sharded streaming cursor.
pub static SHARDED_AGG_STREAMED_DOCS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// A logical collection backed by independent columnar shards.
pub struct ShardedCollection {
    /// Directory that owns the logical collection (the database root). Shard
    /// paths in the catalog are relative to it.
    database_root: PathBuf,
    root: PathBuf,
    catalog: ShardCatalog,
    /// Long-lived collection handles. They borrow the `Store` values in
    /// `stores`, whose Vec allocation never changes after construction, so
    /// moving the `ShardedCollection` does not invalidate them.
    collections: Vec<crate::Collection<'static>>,
    stores: Vec<Store>,
    /// Optional per-shard replication capture.  When present, every document
    /// write appends its change to the same shard LMDB transaction.
    replication: Option<ShardReplicationConfig>,
    /// Per-shard request counters shared by every handle opened for this
    /// logical collection inside this process.
    metrics: Arc<ShardMetrics>,
    /// Exclusive catalog lock. Interior mutable so the daemon can hand it to
    /// an online reshard operation without dropping the cached read handles.
    _lock: std::sync::Mutex<Option<CatalogLock>>,
}

/// Daemon-provided writer identity for per-shard replication capture.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardReplicationConfig {
    pub origin: String,
    pub epoch: u64,
}

impl std::fmt::Debug for ShardedCollection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardedCollection")
            .field("root", &self.root)
            .field("name", &self.catalog.name)
            .field("version", &self.catalog.version)
            .field("shards", &self.stores.len())
            .finish()
    }
}

/// Result of opening a logical collection through the recovery path.
#[derive(Debug, Clone, Serialize)]
pub struct RecoveryReport {
    pub name: String,
    pub catalog_version: u64,
    pub shards: usize,
    pub state: CatalogState,
    pub repaired: bool,
    pub health: ShardHealth,
}

/// Shard-local metadata, used to prove that every shard converged to the
/// catalog after a metadata change.
#[derive(Debug, Clone, Serialize)]
pub struct ShardMetadata {
    pub id: usize,
    /// Adaptive write profile selected for the logical collection. Shards do
    /// not carry an independent profile; this value is read from the catalog.
    pub write_profile: String,
    pub ttl_seconds: Option<u64>,
    pub ttl_after: Option<(String, u64)>,
    pub ttl_purge_history: bool,
    pub history_max_versions: usize,
    pub columnar: Option<ColumnarSettings>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ShardedStats {
    pub shards: usize,
    pub rows: u64,
    pub buckets: u64,
    pub data_bytes: u64,
    pub id_bytes: u64,
    pub open_bytes: u64,
    pub sealed_bytes: u64,
    /// Bytes of adaptive raw sidecars (`KEY_RAW_DOC`) summed over shards.
    pub raw_bytes: u64,
    /// Number of adaptive raw sidecars (`KEY_RAW_DOC`) summed over shards.
    pub raw_rows: u64,
}

/// Compaction inputs summed over a logical sharded collection's shards.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ShardedCompactionStats {
    pub shards: usize,
    pub rows: u64,
    pub data_bytes: u64,
    pub open_bytes: u64,
    /// Portion of `open_bytes` held by adaptive large raw rows. Rows that
    /// still meet the catalog threshold are pinned and must not trigger
    /// repeated compaction.
    pub raw_bytes: u64,
    /// Portion of `raw_bytes` that no longer meets the catalog threshold
    /// (`raw_row_threshold_bytes == 0` or encoded size below it). Maintenance
    /// treats these as one-shot migration staging.
    pub raw_eligible_bytes: u64,
    /// Number of adaptive raw sidecars summed over shards.
    pub raw_rows: u64,
    pub sealed_bytes: u64,
    pub deletes: u64,
    pub overlays: u64,
}

/// Storage accounting for one logical sharded collection, summed over every
/// open shard environment. This is what a per-database quota has to add to the
/// single-environment numbers: a logical collection has no `data.mdb` of its
/// own, so the root `Store::storage_stats()` cannot see it.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ShardedStorageUsage {
    pub shards: usize,
    pub data_bytes: u64,
    pub index_bytes: u64,
    pub history_bytes: u64,
    pub sidecar_bytes: u64,
}

/// Recursive file size of one shard sidecar directory. Missing directories
/// count as zero so an empty shard contributes nothing.
fn directory_file_bytes(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if metadata.is_dir() {
            total = total.saturating_add(directory_file_bytes(&entry.path()));
        } else if metadata.is_file() {
            total = total.saturating_add(metadata.len());
        }
    }
    total
}

/// One shard's contribution to a TTL sweep.
#[derive(Debug, Clone, Serialize)]
pub struct TtlSweepShard {
    pub id: usize,
    pub due: usize,
    pub expired: usize,
}

/// Result of one per-shard TTL sweep pass.
#[derive(Debug, Clone, Default, Serialize)]
pub struct TtlSweepReport {
    pub due: usize,
    pub expired: usize,
    pub shards: Vec<TtlSweepShard>,
}

/// Process-local, per-shard request counters for one logical collection.
///
/// Counters are keyed by the physical shard id, never by a process-global
/// operation name, so two logical collections cannot collide in a dashboard.
/// The map is intentionally small (one entry per shard plus an overflow guard)
/// and is reset when the daemon restarts, matching the rest of `/metrics`.
#[derive(Debug, Default)]
pub struct ShardMetrics {
    slow_threshold_ms: u64,
    counters: Mutex<BTreeMap<usize, ShardMetricCounters>>,
    /// Last successful on-disk presence re-check per shard. `collection()` is
    /// on every routed operation, so `data.mdb` was stat'ed per operation; on
    /// a 10-shard collection that stat is the single most expensive thing the
    /// coordinator does for a 5 us point read. Re-validating at most once per
    /// `PRESENCE_TTL` keeps a destroyed shard detected within that window
    /// while the hot path drops to one atomic-free map lookup. A failed check
    /// is never cached, so a missing shard is reported on every operation.
    presence_checked: Mutex<std::collections::HashMap<usize, std::time::Instant>>,
}

/// How stale a shard-presence verdict may be on the routed fast path.
const PRESENCE_TTL: std::time::Duration = std::time::Duration::from_micros(250);

#[derive(Debug, Clone, Default)]
struct ShardMetricCounters {
    requests: u64,
    errors: u64,
    slow: u64,
    duration_ns: u64,
    last_ns: u64,
}

impl ShardMetrics {
    pub fn new(slow_threshold_ms: u64) -> Self {
        Self {
            slow_threshold_ms,
            counters: Mutex::new(BTreeMap::new()),
            presence_checked: Mutex::new(std::collections::HashMap::new()),
        }
    }

    /// True when the shard's on-disk presence must be re-checked.
    fn presence_due(&self, shard: usize) -> bool {
        let checked = self
            .presence_checked
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        checked
            .get(&shard)
            .is_none_or(|at| at.elapsed() >= PRESENCE_TTL)
    }

    fn note_present(&self, shard: usize) {
        let mut checked = self
            .presence_checked
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        checked.insert(shard, std::time::Instant::now());
    }

    /// Forget cached verdicts, e.g. after a restore or a replication change.
    pub fn invalidate_presence(&self) {
        self.presence_checked
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
    }

    fn record(&self, shard: usize, elapsed: std::time::Duration, ok: bool) {
        let mut counters = self
            .counters
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = counters.entry(shard).or_default();
        let ns = elapsed.as_nanos().min(u64::MAX as u128) as u64;
        entry.requests = entry.requests.saturating_add(1);
        entry.duration_ns = entry.duration_ns.saturating_add(ns);
        entry.last_ns = ns;
        if !ok {
            entry.errors = entry.errors.saturating_add(1);
        }
        if ns >= self.slow_threshold_ms.saturating_mul(1_000_000) {
            entry.slow = entry.slow.saturating_add(1);
        }
    }

    /// Stable per-shard view for `/metrics` and `explain`.
    pub fn snapshot(&self, shards: usize) -> Value {
        let counters = self
            .counters
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let series: Vec<Value> = (0..shards)
            .map(|shard| {
                let entry = counters.get(&shard).cloned().unwrap_or_default();
                json!({
                    "shard": shard,
                    "requests_total": entry.requests,
                    "errors_total": entry.errors,
                    "slow_queries_total": entry.slow,
                    "duration_ns_total": entry.duration_ns,
                    "last_duration_ns": entry.last_ns,
                })
            })
            .collect();
        json!({
            "slow_threshold_ms": self.slow_threshold_ms,
            "shards": series,
        })
    }
}

/// One physical shard's storage and index metadata.
///
/// This is a metadata-only view: it reads cached columnar statistics and the
/// catalog's recorded index lists, never document data.
#[derive(Debug, Clone, Serialize)]
pub struct ShardObservation {
    pub shard: usize,
    pub rows: u64,
    pub buckets: u64,
    pub data_bytes: u64,
    pub id_bytes: u64,
    pub open_bytes: u64,
    pub sealed_bytes: u64,
    /// Bytes of adaptive raw sidecars (`KEY_RAW_DOC`) on this shard.
    pub raw_bytes: u64,
    /// Number of adaptive raw sidecars (`KEY_RAW_DOC`) on this shard.
    pub raw_rows: u64,
    /// Live LMDB map size of this shard environment.
    pub map_size: u64,
    /// LMDB file high-water mark of this shard environment.
    pub map_used_bytes: u64,
    /// `map_used_bytes / map_size`; `0.0` when the map size is unknown.
    pub map_used_ratio: f64,
    /// `true` once this shard crosses the documented headroom ratio.
    pub map_headroom_warning: bool,
    pub indexes: Vec<String>,
}

/// Result of re-checking one shard's index metadata against the catalog and the
/// shard's own filesystem artifacts.
///
/// The catalog records `(index name, unique)` per shard, but a catalog claim is
/// not evidence that the index still exists on that shard. This check compares
/// the claim with the index definitions the shard environment actually holds
/// and with the segment files its durable manifests reference.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardIndexRecheck {
    pub shard: usize,
    /// Shard path relative to the database root.
    pub path: String,
    /// Index names the catalog claims for this shard.
    pub catalog_indexes: Vec<String>,
    /// Index names actually present in the shard environment.
    pub shard_indexes: Vec<String>,
    /// Catalog-claimed indexes that the shard does not contain.
    pub missing: Vec<String>,
    /// Indexes present on the shard that the catalog does not claim.
    pub stale: Vec<String>,
    /// Manifest-listed segment files absent below the shard directory.
    pub files_missing: Vec<String>,
}

impl ShardIndexRecheck {
    /// Stable typed code: `index_missing`, `index_stale`, or `None` when clean.
    pub fn code(&self) -> Option<&'static str> {
        if !self.missing.is_empty() || !self.files_missing.is_empty() {
            Some("index_missing")
        } else if !self.stale.is_empty() {
            Some("index_stale")
        } else {
            None
        }
    }

    pub fn is_clean(&self) -> bool {
        self.code().is_none()
    }

    pub fn to_value(&self) -> Value {
        json!({
            "shard": self.shard,
            "path": self.path,
            "code": self.code(),
            "catalog_indexes": self.catalog_indexes,
            "shard_indexes": self.shard_indexes,
            "missing": self.missing,
            "stale": self.stale,
            "files_missing": self.files_missing,
        })
    }
}

/// Re-checks one open shard of a logical collection.
///
/// `claimed` is the catalog's per-shard index metadata; `None` means a legacy
/// catalog without recorded metadata, in which case only real inconsistencies
/// (missing segment files) are reported and nothing is called stale.
pub fn recheck_shard_indexes(
    collection: &crate::Collection<'_>,
    shard: usize,
    path: String,
    claimed: Option<&[(String, bool)]>,
) -> Result<ShardIndexRecheck> {
    let rtxn = collection.read_txn()?;
    let out = recheck_shard_indexes_in(collection, &rtxn, shard, path, claimed)?;
    rtxn.commit()?;
    Ok(out)
}

/// Re-checks one shard inside an existing read transaction. Callers that
/// already hold a transaction (for example `sharded_status`) must use this
/// variant so the shard environment never gets two nested read transactions.
pub fn recheck_shard_indexes_in(
    collection: &crate::Collection<'_>,
    rtxn: &crate::store::ReadTxn<'_>,
    shard: usize,
    path: String,
    claimed: Option<&[(String, bool)]>,
) -> Result<ShardIndexRecheck> {
    let mut shard_indexes: Vec<String> = Vec::new();
    let mut push = |name: String| {
        if !shard_indexes.contains(&name) {
            shard_indexes.push(name);
        }
    };
    for def in collection.index_defs_in(rtxn)? {
        push(def.name());
    }
    for name in collection.list_text_indexes_in(rtxn)? {
        push(name);
    }
    for name in collection.list_fuzzy_indexes_in(rtxn)? {
        push(name);
    }
    for def in collection.list_vector_indexes_in(rtxn)? {
        push(def.field);
    }
    let files_missing = collection
        .missing_segment_files_in(rtxn)?
        .into_iter()
        .map(|(name, rel)| format!("{name}:{rel}"))
        .collect::<Vec<_>>();

    let catalog_indexes: Vec<String> = claimed
        .map(|indexes| indexes.iter().map(|(name, _)| name.clone()).collect())
        .unwrap_or_default();
    let missing = catalog_indexes
        .iter()
        .filter(|name| !shard_indexes.contains(name))
        .cloned()
        .collect::<Vec<_>>();
    let stale = match claimed {
        Some(_) => shard_indexes
            .iter()
            .filter(|name| !catalog_indexes.contains(name))
            .cloned()
            .collect(),
        None => Vec::new(),
    };
    Ok(ShardIndexRecheck {
        shard,
        path,
        catalog_indexes,
        shard_indexes,
        missing,
        stale,
        files_missing,
    })
}

pub const DEFAULT_MAP_HEADROOM_WARN_RATIO: f64 = 0.80;

/// Warn ratio for per-shard map headroom, overridable with
/// `NONODB_MAP_HEADROOM_PERCENT` (1-99).
pub fn map_headroom_warn_ratio() -> f64 {
    std::env::var("NONODB_MAP_HEADROOM_PERCENT")
        .ok()
        .and_then(|value| value.parse::<f64>().ok())
        .map(|percent| percent / 100.0)
        .filter(|ratio| *ratio > 0.0 && *ratio < 1.0)
        .unwrap_or(DEFAULT_MAP_HEADROOM_WARN_RATIO)
}

/// One shard's live LMDB map usage.
#[derive(Debug, Clone, Serialize)]
pub struct ShardMapReport {
    pub shard: usize,
    pub map_size: u64,
    pub used_bytes: u64,
    pub free_bytes: u64,
    pub used_ratio: f64,
    pub headroom_warning: bool,
}

/// One shard's map size before and after an online resize.
#[derive(Debug, Clone, Serialize)]
pub struct ShardResize {
    pub shard: usize,
    pub old_size: u64,
    pub map_size: u64,
}

fn map_used_ratio(store: &Store) -> f64 {
    let map_size = store.map_size();
    if map_size == 0 {
        0.0
    } else {
        (store.map_used_bytes() as f64 / map_size as f64).clamp(0.0, 1.0)
    }
}

fn shard_slow_threshold_ms() -> u64 {
    std::env::var("NONODB_SHARD_SLOW_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(100)
}

fn verify_shard_profile(store: &Store, catalog: &ShardCatalog, shard_id: usize) -> Result<()> {
    let name = &catalog.collection;
    if catalog.is_field_vault() {
        let policy = store.field_vault_policy(name)?.ok_or_else(|| {
            Error::Query(format!(
                "shard {shard_id} is not a vault collection (no encryption policy)"
            ))
        })?;
        if Some(&policy) != catalog.encryption.as_ref() {
            return Err(Error::Query(format!(
                "shard {shard_id} vault policy does not match the logical catalog"
            )));
        }
        return Ok(());
    }
    if catalog.is_native_timeseries() {
        if store.timeseries_settings(name)?.is_none() {
            return Err(Error::Query(format!(
                "shard {shard_id} is not a time-series collection"
            )));
        }
        return Ok(());
    }
    if store.columnar_settings(name)?.is_none() {
        return Err(Error::Query(format!(
            "shard {shard_id} is not a columnar collection"
        )));
    }
    Ok(())
}

fn persistent_collections(stores: &[Store], name: &str) -> Result<Vec<crate::Collection<'static>>> {
    stores
        .iter()
        .map(|store| {
            let collection = store.collection(name)?;
            // SAFETY: the collection borrows `store`, which lives in the
            // owning `ShardedCollection`'s `stores` Vec. Its allocation is
            // fixed after construction and `collections` is dropped first.
            Ok(unsafe {
                std::mem::transmute::<crate::Collection<'_>, crate::Collection<'static>>(collection)
            })
        })
        .collect()
}

/// Collection-aware host used by global sharded aggregation stages.
struct ShardedAggregateHost<'a> {
    collection: &'a ShardedCollection,
}

impl ShardedAggregateHost<'_> {
    fn foreign(&self, name: &str) -> Result<Option<ShardedCollection>> {
        if name == self.collection.catalog.name {
            return Ok(None);
        }
        let exists = self
            .collection
            .database_root
            .join(name)
            .join(CATALOG_FILE)
            .exists();
        if !exists {
            return Ok(None);
        }
        ShardedCollection::open_shared(&self.collection.database_root, name).map(Some)
    }

    fn foreign_docs(&self, name: &str, query: &crate::collection::FindQuery) -> Result<Vec<Value>> {
        let owned;
        let collection = match self.foreign(name)? {
            Some(collection) => {
                owned = collection;
                &owned
            }
            None if name == self.collection.catalog.name => self.collection,
            None => return Ok(Vec::new()),
        };
        let mut rows = Vec::new();
        for shard in 0..collection.shard_count() {
            rows.extend(collection.collection(shard)?.find(query)?);
            crate::memory::check_estimate(
                "sharded_lookup_foreign",
                (rows.len() as u64).saturating_mul(4096),
            )?;
        }
        rows.sort_by(|left, right| compare_id_values(left.get("_id"), right.get("_id")));
        if let Some(limit) = query.limit {
            rows.truncate(limit);
        }
        Ok(rows)
    }
}

impl crate::aggregate::AggregateHost for ShardedAggregateHost<'_> {
    fn lookup(
        &self,
        docs: Vec<Value>,
        spec: &Value,
        _vars: &BTreeMap<String, Value>,
    ) -> Result<Vec<Value>> {
        let spec = spec
            .as_object()
            .ok_or_else(|| crate::Error::Query("$lookup requires an object".into()))?;
        if spec.contains_key("pipeline") || spec.contains_key("let") {
            return Err(crate::Error::Query(
                "$lookup pipeline/let is not supported on sharded collections".into(),
            ));
        }
        let from = spec
            .get("from")
            .and_then(Value::as_str)
            .ok_or_else(|| crate::Error::Query("$lookup requires `from`".into()))?;
        let local = spec
            .get("localField")
            .and_then(Value::as_str)
            .ok_or_else(|| crate::Error::Query("$lookup requires `localField`".into()))?;
        let foreign_field = spec
            .get("foreignField")
            .and_then(Value::as_str)
            .ok_or_else(|| crate::Error::Query("$lookup requires `foreignField`".into()))?;
        let as_field = spec
            .get("as")
            .and_then(Value::as_str)
            .ok_or_else(|| crate::Error::Query("$lookup requires `as`".into()))?;
        let max_docs = crate::aggregate::max_docs();
        let mut local_keys: Vec<Vec<String>> = Vec::with_capacity(docs.len());
        let mut all_keys = std::collections::BTreeMap::<String, Value>::new();
        for doc in &docs {
            let mut values = Vec::new();
            for value in crate::query::path::get_values(doc, local) {
                match value {
                    Value::Array(items) => values.extend(items.iter().cloned()),
                    value => values.push(value.clone()),
                }
            }
            if values.is_empty() {
                values.push(Value::Null);
            }
            let mut keys = Vec::new();
            for value in values {
                let key = serde_json::to_string(&value)?;
                all_keys.entry(key.clone()).or_insert(value);
                keys.push(key);
            }
            local_keys.push(keys);
        }
        let foreign_filter = if all_keys.len() == 1 && all_keys.contains_key("null") {
            Value::Object(Map::from_iter([(foreign_field.to_string(), Value::Null)]))
        } else {
            Value::Object(Map::from_iter([(
                foreign_field.to_string(),
                Value::Object(Map::from_iter([(
                    "$in".to_string(),
                    Value::Array(all_keys.values().cloned().collect()),
                )])),
            )]))
        };
        let foreign_docs = self.foreign_docs(
            from,
            &crate::collection::FindQuery {
                filter: foreign_filter,
                sort: vec![("_id".to_string(), 1)],
                limit: None,
                ..Default::default()
            },
        )?;
        let mut by_key: std::collections::BTreeMap<String, Vec<Value>> =
            std::collections::BTreeMap::new();
        for doc in foreign_docs {
            let mut values = Vec::new();
            for value in crate::query::path::get_values(&doc, foreign_field) {
                match value {
                    Value::Array(items) => values.extend(items.iter().cloned()),
                    value => values.push(value.clone()),
                }
            }
            if values.is_empty() {
                values.push(Value::Null);
            }
            for value in values {
                let key = serde_json::to_string(&value)?;
                by_key.entry(key).or_default().push(doc.clone());
            }
        }
        let mut out = Vec::with_capacity(docs.len());
        for (mut doc, keys) in docs.into_iter().zip(local_keys) {
            let mut seen = std::collections::BTreeMap::<String, Value>::new();
            for key in keys {
                if let Some(matches) = by_key.get(&key) {
                    for candidate in matches {
                        let id = crate::collection::graph_identity(candidate);
                        seen.entry(id).or_insert_with(|| candidate.clone());
                    }
                }
            }
            if seen.len() > max_docs {
                return Err(crate::Error::Query(format!(
                    "$lookup result exceeds {max_docs} documents"
                )));
            }
            let matched: Vec<Value> = seen.into_values().collect();
            crate::query::path::set(&mut doc, as_field, Value::Array(matched))?;
            out.push(doc);
        }
        Ok(out)
    }

    fn union_with(&self, spec: &Value, _vars: &BTreeMap<String, Value>) -> Result<Vec<Value>> {
        let (from, pipeline) = match spec {
            Value::String(from) => (from.as_str(), None),
            Value::Object(object) => (
                object
                    .get("coll")
                    .and_then(Value::as_str)
                    .ok_or_else(|| crate::Error::Query("$unionWith requires `coll`".into()))?,
                object.get("pipeline").and_then(Value::as_array),
            ),
            _ => {
                return Err(crate::Error::Query(
                    "$unionWith requires a collection name or object".into(),
                ))
            }
        };
        let max_docs = crate::aggregate::max_docs();
        let docs = match self.foreign(from)? {
            Some(collection) => match pipeline {
                Some(pipeline) => collection.aggregate(pipeline)?,
                None => self.foreign_docs(from, &crate::collection::FindQuery::default())?,
            },
            None if from == self.collection.catalog.name => match pipeline {
                Some(pipeline) => self.collection.aggregate(pipeline)?,
                None => self.foreign_docs(from, &crate::collection::FindQuery::default())?,
            },
            None => Vec::new(),
        };
        if docs.len() > max_docs {
            return Err(crate::Error::Query(format!(
                "$unionWith collection `{from}` exceeds {max_docs} documents"
            )));
        }
        Ok(docs)
    }

    fn graph_lookup(
        &self,
        docs: Vec<Value>,
        spec: &Value,
        vars: &BTreeMap<String, Value>,
    ) -> Result<Vec<Value>> {
        let spec = spec
            .as_object()
            .ok_or_else(|| crate::Error::Query("$graphLookup requires an object".into()))?;
        let from = spec
            .get("from")
            .and_then(Value::as_str)
            .ok_or_else(|| crate::Error::Query("$graphLookup requires `from`".into()))?;
        let start_with = spec
            .get("startWith")
            .ok_or_else(|| crate::Error::Query("$graphLookup requires `startWith`".into()))?;
        let connect_from = spec
            .get("connectFromField")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                crate::Error::Query("$graphLookup requires `connectFromField`".into())
            })?;
        let connect_to = spec
            .get("connectToField")
            .and_then(Value::as_str)
            .ok_or_else(|| crate::Error::Query("$graphLookup requires `connectToField`".into()))?;
        let as_field = spec
            .get("as")
            .and_then(Value::as_str)
            .ok_or_else(|| crate::Error::Query("$graphLookup requires `as`".into()))?;
        let max_depth = spec
            .get("maxDepth")
            .map(|value| {
                value
                    .as_u64()
                    .and_then(|value| usize::try_from(value).ok())
                    .ok_or_else(|| {
                        crate::Error::Query(
                            "$graphLookup `maxDepth` must be a non-negative integer".into(),
                        )
                    })
            })
            .transpose()?;
        let depth_field = spec
            .get("depthField")
            .map(|value| {
                value
                    .as_str()
                    .filter(|value| !value.is_empty())
                    .map(str::to_string)
                    .ok_or_else(|| {
                        crate::Error::Query(
                            "$graphLookup `depthField` must be a non-empty string".into(),
                        )
                    })
            })
            .transpose()?;
        let restrict = spec
            .get("restrictSearchWithMatch")
            .map(|value| {
                value.as_object().cloned().ok_or_else(|| {
                    crate::Error::Query(
                        "$graphLookup `restrictSearchWithMatch` must be an object".into(),
                    )
                })
            })
            .transpose()?;
        let max_docs = crate::aggregate::max_docs();
        let mut out = Vec::with_capacity(docs.len());
        for mut doc in docs {
            let start = crate::aggregate::eval_expr_vars(&doc, start_with, vars)?;
            let mut values = Vec::new();
            let mut value_keys = std::collections::HashSet::new();
            crate::collection::graph_push_value(&start, &mut values, &mut value_keys);
            let mut results = Vec::new();
            let mut seen = std::collections::HashSet::new();
            let mut depth = 0usize;
            loop {
                if values.is_empty() {
                    break;
                }
                let base = Value::Object(Map::from_iter([(
                    connect_to.to_string(),
                    Value::Object(Map::from_iter([("$in".to_string(), Value::Array(values))])),
                )]));
                let filter = match &restrict {
                    Some(restrict) => Value::Object(Map::from_iter([(
                        "$and".to_string(),
                        Value::Array(vec![base, Value::Object(restrict.clone())]),
                    )])),
                    None => base,
                };
                let matched = self.foreign_docs(
                    from,
                    &crate::collection::FindQuery {
                        filter,
                        sort: vec![("_id".to_string(), 1)],
                        limit: None,
                        ..Default::default()
                    },
                )?;
                let mut next_values = Vec::new();
                let mut next_keys = std::collections::HashSet::new();
                for mut candidate in matched {
                    let key = crate::collection::graph_identity(&candidate);
                    if !seen.insert(key) {
                        continue;
                    }
                    let next = crate::collection::graph_collect_field(&candidate, connect_from);
                    if let Some(depth_field) = &depth_field {
                        crate::query::path::set(
                            &mut candidate,
                            depth_field,
                            Value::from(depth as u64),
                        )?;
                    }
                    results.push(candidate);
                    if results.len() > max_docs {
                        return Err(crate::Error::Query(format!(
                            "$graphLookup result exceeds {max_docs} documents"
                        )));
                    }
                    for value in next {
                        crate::collection::graph_push_value(
                            &value,
                            &mut next_values,
                            &mut next_keys,
                        );
                    }
                }
                if max_depth.is_some_and(|max_depth| depth >= max_depth) {
                    break;
                }
                values = next_values;
                depth = depth.saturating_add(1);
            }
            crate::query::path::set(&mut doc, as_field, Value::Array(results))?;
            out.push(doc);
        }
        Ok(out)
    }
}

fn merge_retain_report(
    total: &mut crate::timeseries::RetainReport,
    part: crate::timeseries::RetainReport,
) {
    total.dropped_buckets = total.dropped_buckets.saturating_add(part.dropped_buckets);
    total.tombstoned_buckets = total
        .tombstoned_buckets
        .saturating_add(part.tombstoned_buckets);
    total.dropped_rows = total.dropped_rows.saturating_add(part.dropped_rows);
    total.remaining_rows = total.remaining_rows.saturating_add(part.remaining_rows);
    total.reaped.extend(part.reaped);
}

impl ShardedCollection {
    /// Sets the per-shard replication capture identity.
    pub fn set_replication_context(&mut self, origin: impl Into<String>, epoch: u64) {
        self.replication = Some(ShardReplicationConfig {
            origin: origin.into(),
            epoch,
        });
    }

    pub fn replication_context(&self) -> Option<&ShardReplicationConfig> {
        self.replication.as_ref()
    }

    /// Consumes the collection and explicitly closes every shard environment.
    /// This is required before another process/options opens the same shard
    /// directories in the same process (heed keeps a process-wide env cache).
    pub fn close(mut self) {
        let collections = std::mem::take(&mut self.collections);
        drop(collections);
        let stores = std::mem::take(&mut self.stores);
        for store in stores {
            let env = store.env().clone();
            drop(store);
            env.prepare_for_closing().wait();
        }
    }

    /// The write environment of one physical shard.
    ///
    /// Used by the daemon's one-shard fast path, which executes a request in
    /// the same LMDB transaction as plain columnar instead of fanning out.
    pub fn shard_store(&self, shard: usize) -> Option<&Store> {
        self.stores.get(shard)
    }

    /// Drops the exclusive catalog lock while keeping the already-open shard
    /// handles usable for reads.
    ///
    /// The daemon caches one handle per collection and that handle normally
    /// owns the catalog lock. Online shard growth needs the lock to publish a
    /// new catalog version, but readers must keep using the old topology. The
    /// daemon pauses writes for the growing collection through its own state,
    /// so the catalog lock can move to the reshard operation.
    pub fn release_catalog_lock(&self) {
        if let Ok(mut guard) = self._lock.lock() {
            guard.take();
        }
    }

    /// Re-acquires the catalog lock after an online reshard finished or failed.
    pub fn reacquire_catalog_lock(&self) -> Result<()> {
        let mut guard = self
            ._lock
            .lock()
            .map_err(|_| Error::Query("catalog lock poisoned".into()))?;
        if guard.is_none() {
            *guard = Some(CatalogLock::acquire(&self.root)?);
        }
        Ok(())
    }

    fn append_changes(
        &self,
        store: &Store,
        wtxn: &mut crate::heed::RwTxn<'_>,
        changes: Vec<ReplicationChange>,
    ) -> Result<()> {
        let Some(config) = &self.replication else {
            return Ok(());
        };
        if changes.is_empty() {
            return Ok(());
        }
        let ops = (0..changes.len())
            .map(|change| ReplicationOp::Document { change })
            .collect();
        store.append_replication_txn_ops_with_epoch_in(
            wtxn,
            &config.origin,
            config.epoch,
            changes,
            ops,
        )?;
        Ok(())
    }

    fn document_after(
        &self,
        collection: &crate::Collection<'_>,
        wtxn: &crate::heed::RwTxn<'_>,
        id: &str,
    ) -> Result<Option<Value>> {
        collection.find_one_in(wtxn, &id_filter(id), None)
    }

    /// Builds a shard replication document change with the document's exact
    /// per-document TTL expiry captured from this shard's TTL database. The
    /// stored document does not carry `_ttl`, so dropping the metadata here
    /// would make replicas keep expired rows forever.
    fn replicated_change(
        &self,
        collection: &crate::Collection<'_>,
        wtxn: &crate::heed::RwTxn<'_>,
        op: &str,
        id: &str,
        before: Option<Value>,
        after: Option<Value>,
    ) -> Result<ReplicationChange> {
        let ttl_at = if after.is_some() {
            collection.ttl_expiry_in(wtxn, id)?
        } else {
            None
        };
        let mut change = crate::shard_replication::document_change(
            &self.catalog.collection,
            op,
            id,
            before,
            after,
        );
        change.ttl_at = ttl_at;
        Ok(change)
    }

    /// Creates a new logical collection and its empty shards.
    pub fn create(root: impl AsRef<Path>, name: &str, options: ShardOptions) -> Result<Self> {
        if options.shards == 0 {
            return Err(Error::Query(
                "sharded collection needs at least one shard".into(),
            ));
        }
        if let Some(settings) = &options.timeseries {
            settings.validate_sharded()?;
        }
        let timeseries = options.timeseries.clone();
        if options.encryption.is_some() && timeseries.is_some() {
            return Err(Error::Query(
                "a sharded collection cannot be both `vault` and `timeseries`".into(),
            ));
        }
        let profile = if options.encryption.is_some() {
            "vault".to_string()
        } else if timeseries.is_some() {
            "timeseries".to_string()
        } else {
            SHARDED_PROFILE.to_string()
        };
        let database_root = root.as_ref().to_path_buf();
        let root = database_root.join(name);
        if root.join(CATALOG_FILE).exists() {
            return Err(Error::Query(format!(
                "sharded collection `{name}` already exists"
            )));
        }
        std::fs::create_dir_all(&root)?;
        let lock = CatalogLock::acquire(&root)?;
        let mut shards = Vec::with_capacity(options.shards);
        let mut stores = Vec::with_capacity(options.shards);
        for id in 0..options.shards {
            let path = root.join(format!("{SHARD_DIR_PREFIX}{id:04}"));
            std::fs::create_dir_all(&path)?;
            let store = Store::open_with_map_size(&path, options.map_size)?;
            if let Some(policy) = &options.encryption {
                policy.validate()?;
                store.create_collection(SHARD_COLLECTION, crate::CollectionProfile::Vault)?;
                let mut wtxn = store.write_txn()?;
                store.set_field_vault_policy_in(&mut wtxn, SHARD_COLLECTION, policy)?;
                let collection = store.collection_in(&mut wtxn, SHARD_COLLECTION)?;
                let specs = crate::field_vault::index_specs(policy);
                if !specs.is_empty() {
                    collection.create_indexes_txn(&mut wtxn, &specs)?;
                }
                wtxn.commit()?;
            } else if let Some(settings) = &timeseries {
                store.create_timeseries_collection(SHARD_COLLECTION, settings)?;
            } else {
                store.create_columnar_collection(SHARD_COLLECTION, &options.settings)?;
                store.ensure_columnar_count(SHARD_COLLECTION)?;
            }
            shards.push(ShardEntry {
                id,
                path: ShardCatalog::relative_shard_path(&database_root, &path),
                rows: 0,
                state: ShardState::Active,
            });
            stores.push(store);
        }
        let write_profile = write_profile_for_settings(&options.settings).to_string();
        let catalog = ShardCatalog {
            schema: CATALOG_SCHEMA,
            version: 1,
            name: name.to_string(),
            collection: SHARD_COLLECTION.to_string(),
            profile,
            settings: options.settings,
            map_size: options.map_size,
            key: options.key,
            routing_epoch: 1,
            routing_steps: Vec::new(),
            migration: None,
            last_reshard: None,
            state: CatalogState::Active,
            ttl_seconds: None,
            ttl_field: None,
            ttl_purge_history: false,
            write_profile: write_profile.clone(),
            timeseries,
            encryption: options.encryption.clone(),
            events: None,
            history_max_versions: None,
            graph: None,
            graph_rebuild: None,
            indexes: Some(vec![Vec::new(); options.shards]),
            repair_required: false,
            replication_epoch: 0,
            shards,
            health: ShardHealth::default(),
        };
        record_initial_catalog(&root, &catalog, "create")?;
        let collections = persistent_collections(&stores, &catalog.collection)?;
        Ok(Self {
            database_root,
            root,
            catalog,
            collections,
            stores,
            replication: None,
            metrics: Arc::new(ShardMetrics::new(shard_slow_threshold_ms())),
            _lock: std::sync::Mutex::new(Some(lock)),
        })
    }

    /// Attaches already-imported columnar shard directories to a new catalog.
    /// This is used by the Phase 0 benchmark, where each shard was imported
    /// independently and already contains its complete 10M slice.
    pub fn attach_existing(
        root: impl AsRef<Path>,
        name: &str,
        shard_paths: &[PathBuf],
        options: ShardOptions,
    ) -> Result<Self> {
        if shard_paths.is_empty() {
            return Err(Error::Query("attach requires at least one shard".into()));
        }
        if options.timeseries.is_some() {
            return Err(Error::Query(
                "attach_existing supports columnar shards only; sharded time-series shards must be created with `create`"
                    .into(),
            ));
        }
        let database_root = root.as_ref().to_path_buf();
        let root = database_root.join(name);
        if root.join(CATALOG_FILE).exists() {
            return Err(Error::Query(format!(
                "sharded collection `{name}` already exists"
            )));
        }
        std::fs::create_dir_all(&root)?;
        let lock = CatalogLock::acquire(&root)?;
        let mut shards = Vec::with_capacity(shard_paths.len());
        let mut stores = Vec::with_capacity(shard_paths.len());
        for (id, path) in shard_paths.iter().enumerate() {
            let store = Store::open_with_map_size(path, options.map_size)?;
            if store.columnar_settings(SHARD_COLLECTION)?.is_none() {
                return Err(Error::Query(format!(
                    "shard {} at {} is not columnar",
                    id,
                    path.display()
                )));
            }
            store.ensure_columnar_count(SHARD_COLLECTION)?;
            shards.push(ShardEntry {
                id,
                path: ShardCatalog::relative_shard_path(&database_root, path),
                rows: 0,
                state: ShardState::Active,
            });
            stores.push(store);
        }
        let write_profile = write_profile_for_settings(&options.settings).to_string();
        let catalog = ShardCatalog {
            schema: CATALOG_SCHEMA,
            version: 1,
            name: name.to_string(),
            collection: SHARD_COLLECTION.to_string(),
            profile: SHARDED_PROFILE.to_string(),
            settings: options.settings,
            map_size: options.map_size,
            key: options.key,
            routing_epoch: 1,
            routing_steps: Vec::new(),
            migration: None,
            last_reshard: None,
            state: CatalogState::Active,
            ttl_seconds: None,
            ttl_field: None,
            ttl_purge_history: false,
            write_profile: write_profile.clone(),
            timeseries: None,
            encryption: None,
            events: None,
            history_max_versions: None,
            graph: None,
            graph_rebuild: None,
            indexes: Some(vec![Vec::new(); options.shards]),
            repair_required: false,
            replication_epoch: 0,
            shards,
            health: ShardHealth::default(),
        };
        record_initial_catalog(&root, &catalog, "attach")?;
        let collections = persistent_collections(&stores, &catalog.collection)?;
        Ok(Self {
            database_root,
            root,
            catalog,
            collections,
            stores,
            replication: None,
            metrics: Arc::new(ShardMetrics::new(shard_slow_threshold_ms())),
            _lock: std::sync::Mutex::new(Some(lock)),
        })
    }

    /// Creates a collection and enables per-shard replication capture.
    pub fn create_with_replication(
        root: impl AsRef<Path>,
        name: &str,
        options: ShardOptions,
        origin: impl Into<String>,
        epoch: u64,
    ) -> Result<Self> {
        let mut collection = Self::create(root, name, options)?;
        collection.set_replication_context(origin, epoch);
        Ok(collection)
    }

    /// Opens a collection and enables per-shard replication capture.
    pub fn open_with_replication(
        root: impl AsRef<Path>,
        name: &str,
        origin: impl Into<String>,
        epoch: u64,
    ) -> Result<Self> {
        let mut collection = Self::open(root, name)?;
        collection.set_replication_context(origin, epoch);
        Ok(collection)
    }

    /// Opens an existing logical collection.
    pub fn open(root: impl AsRef<Path>, name: &str) -> Result<Self> {
        let database_root = root.as_ref().to_path_buf();
        let root = database_root.join(name);
        let lock = CatalogLock::acquire(&root)?;
        let mut catalog = read_catalog(&root)?;
        if catalog.migration.is_some() {
            return Err(Error::CatalogBusy {
                name: catalog.name.clone(),
                catalog_version: catalog.version,
                state: catalog
                    .migration
                    .as_ref()
                    .map(|migration| migration.phase_label().to_string())
                    .unwrap_or_else(|| "migration".into()),
            });
        }
        if catalog.normalize_paths(&database_root) {
            catalog.next_version();
            publish_catalog(&root, &mut catalog)?;
        }
        if catalog.state == CatalogState::Building {
            // A completed staging publish left the marker behind: validate the
            // layout, flip to active and durably bump the version.
            catalog.validate(&database_root)?;
            catalog.state = CatalogState::Active;
            publish_catalog(&root, &mut catalog)?;
        }
        catalog.validate(&database_root)?;
        let mut stores = Vec::with_capacity(catalog.shards.len());
        for shard in &catalog.shards {
            let path = catalog.shard_path(&database_root, shard);
            let store = Store::open_with_map_size(&path, catalog.map_size)?;
            verify_shard_profile(&store, &catalog, shard.id)?;
            if !catalog.is_native_timeseries() && !catalog.is_field_vault() {
                store.ensure_columnar_count(&catalog.collection)?;
            }
            stores.push(store);
        }
        Self::apply_metadata(&stores, &catalog)?;
        let collections = persistent_collections(&stores, &catalog.collection)?;
        let mut collection = Self {
            database_root,
            root,
            catalog,
            collections,
            stores,
            replication: None,
            metrics: Arc::new(ShardMetrics::new(shard_slow_threshold_ms())),
            _lock: std::sync::Mutex::new(Some(lock)),
        };
        // Legacy catalogs predate the per-shard index field. Migrate once,
        // while writable, so later index_status calls stay catalog-only.
        if collection.catalog.indexes.is_none() {
            let indexes = collection.list_indexes_by_shard()?;
            let mut catalog = read_catalog(&collection.root)?;
            catalog.indexes = Some(indexes);
            publish_catalog(&collection.root, &mut catalog)?;
            collection.catalog = catalog;
        }
        collection.warm_count_cache()?;
        Ok(collection)
    }

    /// Opens a logical collection for a query-side reader without taking the
    /// catalog lock, using the same writable LMDB environment flags as the
    /// daemon. LMDB keys its in-process environment cache by path and options;
    /// a READ_ONLY/NO_LOCK open would conflict with the daemon's writer open.
    pub fn open_shared(root: impl AsRef<Path>, name: &str) -> Result<Self> {
        Self::open_shared_with_migration(root, name, false)
    }

    /// Opens a read-side handle while an add-shard journal is present.
    ///
    /// The catalog still routes to the pre-growth shard set until the atomic
    /// publish, so readers can keep serving the old topology while writes for
    /// that collection are paused with `catalog_busy`.
    pub fn open_shared_with_migration(
        root: impl AsRef<Path>,
        name: &str,
        allow_migration: bool,
    ) -> Result<Self> {
        let database_root = root.as_ref().to_path_buf();
        let root = database_root.join(name);
        let catalog = read_catalog(&root)?;
        if allow_migration && catalog.migration.is_some() && catalog.state == CatalogState::Building
        {
            // Old topology: `catalog.shards` is not extended until publish.
        } else {
            catalog.ensure_writable_topology()?;
        }
        catalog.validate(&database_root)?;
        let mut stores = Vec::with_capacity(catalog.shards.len());
        for shard in &catalog.shards {
            let path = catalog.shard_path(&database_root, shard);
            let store = Store::open_with_map_size(&path, catalog.map_size)?;
            verify_shard_profile(&store, &catalog, shard.id)?;
            stores.push(store);
        }
        let collections = persistent_collections(&stores, &catalog.collection)?;
        let collection = Self {
            database_root,
            root,
            catalog,
            collections,
            stores,
            replication: None,
            metrics: Arc::new(ShardMetrics::new(shard_slow_threshold_ms())),
            _lock: std::sync::Mutex::new(None),
        };
        collection.warm_count_cache()?;
        Ok(collection)
    }

    /// Opens an existing logical collection without taking the catalog lock or
    /// performing any write-side repair/count reconciliation. Read queries only.
    pub fn open_read_only(root: impl AsRef<Path>, name: &str) -> Result<Self> {
        let database_root = root.as_ref().to_path_buf();
        let root = database_root.join(name);
        let catalog = read_catalog(&root)?;
        catalog.ensure_writable_topology()?;
        catalog.validate(&database_root)?;
        let mut stores = Vec::with_capacity(catalog.shards.len());
        for shard in &catalog.shards {
            let path = catalog.shard_path(&database_root, shard);
            let store = Store::open_read_only_no_lock(&path)?;
            verify_shard_profile(&store, &catalog, shard.id)?;
            stores.push(store);
        }
        let collections = persistent_collections(&stores, &catalog.collection)?;
        let collection = Self {
            database_root,
            root,
            catalog,
            collections,
            stores,
            replication: None,
            metrics: Arc::new(ShardMetrics::new(shard_slow_threshold_ms())),
            _lock: std::sync::Mutex::new(None),
        };
        collection.warm_count_cache()?;
        Ok(collection)
    }

    /// Opens a collection and repairs recoverable catalog state.
    ///
    /// A catalog left in `building` by a completed staging publish is validated,
    /// switched to `active` and durably version-bumped. Stale atomic-write
    /// temporary files are removed. Missing or failed shards still fail closed:
    /// recovery never fabricates data.
    pub fn recover(root: impl AsRef<Path>, name: &str) -> Result<RecoveryReport> {
        let database_root = root.as_ref().to_path_buf();
        let collection_root = database_root.join(name);
        let before = read_catalog(&collection_root).ok();
        let resumed_reshard = before
            .as_ref()
            .is_some_and(|catalog| catalog.migration.is_some());
        if resumed_reshard {
            resume_reshard(&database_root, name)?;
        }
        let collection = Self::open(&database_root, name)?;
        let repaired = resumed_reshard
            || before
                .as_ref()
                .is_some_and(|catalog| catalog.state == CatalogState::Building);
        let temporal = collection_root.join(format!("{CATALOG_FILE}.tmp"));
        if temporal.exists() {
            let _ = std::fs::remove_file(&temporal);
        }
        Ok(RecoveryReport {
            name: collection.name().to_string(),
            catalog_version: collection.catalog_version(),
            shards: collection.shard_count(),
            state: collection.catalog.state,
            repaired,
            health: collection.health(),
        })
    }

    pub fn name(&self) -> &str {
        &self.catalog.name
    }

    /// The versioned catalog backing this logical collection.
    pub fn catalog(&self) -> &ShardCatalog {
        &self.catalog
    }

    /// Metadata-only description, safe to call without opening every shard.
    pub fn catalog_info(&self) -> CatalogInfo {
        self.catalog.info(&self.database_root)
    }

    /// Metadata-only health snapshot (no shard environment is opened).
    pub fn health(&self) -> ShardHealth {
        self.catalog.health(&self.database_root)
    }

    /// Fails when the catalog no longer matches the on-disk shard layout.
    pub fn validate(&self) -> Result<()> {
        self.catalog.validate(&self.database_root)
    }

    pub fn database_root(&self) -> &Path {
        &self.database_root
    }

    pub fn shard_count(&self) -> usize {
        self.catalog.shard_count()
    }

    /// True when `name` is this collection or another sharded collection in
    /// the same database. Used to reject mixed local/sharded SQL joins instead
    /// of silently reading a missing shard layout.
    pub fn sharded_exists(&self, name: &str) -> bool {
        name == self.catalog.name || self.database_root.join(name).join(CATALOG_FILE).exists()
    }

    pub fn catalog_version(&self) -> u64 {
        self.catalog.version
    }

    pub fn stats(&self) -> Result<ShardedStats> {
        let mut total = ShardedStats {
            shards: self.stores.len(),
            ..Default::default()
        };
        for store in &self.stores {
            if self.catalog.is_native_timeseries() {
                let Some(stats) = store.timeseries_stats(&self.catalog.collection)? else {
                    continue;
                };
                total.rows = total.rows.saturating_add(stats.rows);
                total.buckets = total.buckets.saturating_add(stats.buckets);
                total.data_bytes = total.data_bytes.saturating_add(stats.encoded_bytes);
                total.open_bytes = total.open_bytes.saturating_add(stats.open_bytes);
                total.sealed_bytes = total.sealed_bytes.saturating_add(stats.encoded_bytes);
                continue;
            }
            let Some(stats) = store.columnar_stats(&self.catalog.collection)? else {
                continue;
            };
            total.rows = total.rows.saturating_add(stats.rows);
            total.buckets = total.buckets.saturating_add(stats.buckets);
            total.data_bytes = total.data_bytes.saturating_add(stats.data_bytes);
            total.id_bytes = total.id_bytes.saturating_add(stats.id_bytes);
            total.open_bytes = total.open_bytes.saturating_add(stats.open_bytes);
            total.sealed_bytes = total.sealed_bytes.saturating_add(stats.sealed_bytes);
            total.raw_bytes = total.raw_bytes.saturating_add(stats.raw_bytes);
            total.raw_rows = total.raw_rows.saturating_add(stats.raw_rows);
        }
        Ok(total)
    }

    /// Sums the compaction inputs of every shard. Native time-series and
    /// field-vault catalogs are not compacted by columnar maintenance, so they
    /// report zero totals.
    pub fn compaction_stats(&self) -> Result<ShardedCompactionStats> {
        let mut total = ShardedCompactionStats {
            shards: self.stores.len(),
            ..Default::default()
        };
        if self.catalog.is_native_timeseries() || self.catalog.is_field_vault() {
            return Ok(total);
        }
        let name = &self.catalog.collection;
        let threshold = self.catalog.settings.raw_row_threshold_bytes;
        for store in &self.stores {
            let Some(stats) = store.columnar_stats(name)? else {
                continue;
            };
            total.rows = total.rows.saturating_add(stats.rows);
            total.data_bytes = total.data_bytes.saturating_add(stats.data_bytes);
            total.open_bytes = total.open_bytes.saturating_add(stats.open_bytes);
            total.raw_bytes = total.raw_bytes.saturating_add(stats.raw_bytes);
            total.raw_rows = total.raw_rows.saturating_add(stats.raw_rows);
            if stats.raw_rows > 0 {
                let eligible = if threshold == 0 {
                    stats.raw_bytes
                } else {
                    store.columnar_raw_eligible_bytes(name, threshold)?
                };
                total.raw_eligible_bytes = total.raw_eligible_bytes.saturating_add(eligible);
            }
            total.sealed_bytes = total.sealed_bytes.saturating_add(stats.sealed_bytes);
            total.deletes = total.deletes.saturating_add(stats.deletes);
            total.overlays = total
                .overlays
                .saturating_add(store.columnar_overlay_count(name)?);
        }
        Ok(total)
    }

    /// Per-shard index presence re-check (P25).
    ///
    /// Every open shard is compared with the catalog's per-shard index
    /// metadata and with the segment files its manifests reference, so a
    /// catalog-only claim is never reported as a healthy index.
    pub fn index_recheck(&self) -> Result<Vec<ShardIndexRecheck>> {
        let catalog = read_catalog(&self.root).unwrap_or_else(|_| self.catalog.clone());
        self.collections
            .iter()
            .enumerate()
            .map(|(shard, collection)| {
                let claimed = match catalog.indexes.as_ref() {
                    Some(indexes) => Some(indexes.get(shard).map(Vec::as_slice).unwrap_or(&[])),
                    None => None,
                };
                let path = self
                    .shard_dir(shard)
                    .map(|path| ShardCatalog::relative_shard_path(&self.database_root, &path))
                    .unwrap_or_default();
                recheck_shard_indexes(collection, shard, path, claimed)
            })
            .collect()
    }

    /// Per-shard statistics for the GUI Shards panel and the `shard_stats`
    /// op: rows, buckets, bytes, map usage, live state and the index re-check
    /// for every shard, plus the summed totals.
    pub fn stats_report(&self) -> Result<Value> {
        let observations = self.observe()?;
        let totals = self.stats()?;
        let recheck = self.index_recheck()?;
        let mut shard_list = Vec::with_capacity(observations.len());
        for observation in observations {
            let entry = self.catalog.shards.get(observation.shard);
            let path = self
                .shard_dir(observation.shard)
                .map(|path| ShardCatalog::relative_shard_path(&self.database_root, &path))
                .unwrap_or_default();
            shard_list.push(json!({
                "id": observation.shard,
                "path": path,
                "state": entry.map(|entry| entry.state.as_str()).unwrap_or("unknown"),
                "rows": observation.rows,
                "buckets": observation.buckets,
                "data_bytes": observation.data_bytes,
                "id_bytes": observation.id_bytes,
                "open_bytes": observation.open_bytes,
                "sealed_bytes": observation.sealed_bytes,
                "raw_bytes": observation.raw_bytes,
                "raw_rows": observation.raw_rows,
                "map_size": observation.map_size,
                "map_used_bytes": observation.map_used_bytes,
                "map_used_ratio": observation.map_used_ratio,
                "map_headroom_warning": observation.map_headroom_warning,
                "indexes": observation.indexes,
                "catalog_version": self.catalog.version,
            }));
        }
        let index_recheck: Vec<Value> = recheck.iter().map(ShardIndexRecheck::to_value).collect();
        Ok(json!({
            "collection": self.catalog.name,
            "shard_count": shard_list.len(),
            "catalog_version": self.catalog.version,
            "routing_epoch": self.catalog.routing_epoch,
            "state": self.catalog.state.as_str(),
            "health": self.health().to_value(),
            "totals": {
                "rows": totals.rows,
                "buckets": totals.buckets,
                "data_bytes": totals.data_bytes,
                "id_bytes": totals.id_bytes,
                "open_bytes": totals.open_bytes,
                "sealed_bytes": totals.sealed_bytes,
                "raw_bytes": totals.raw_bytes,
                "raw_rows": totals.raw_rows,
            },
            "shard_list": shard_list,
            "index_recheck": index_recheck,
            "index_errors": recheck
                .iter()
                .filter(|check| !check.is_clean())
                .map(ShardIndexRecheck::to_value)
                .collect::<Vec<_>>(),
        }))
    }

    /// Per-shard storage bytes summed into one logical total. Every shard is
    /// already open here, so this never opens a new environment; it reads the
    /// LMDB page statistics and walks only the immutable sidecar directories.
    pub fn storage_usage(&self) -> Result<ShardedStorageUsage> {
        let mut total = ShardedStorageUsage {
            shards: self.stores.len(),
            ..Default::default()
        };
        for store in &self.stores {
            let stats = store.storage_stats()?;
            for collection in &stats.collections {
                total.data_bytes = total
                    .data_bytes
                    .saturating_add(collection.data_bytes)
                    .saturating_add(collection.ttl_bytes);
                total.index_bytes = total.index_bytes.saturating_add(collection.index_bytes);
                total.history_bytes = total.history_bytes.saturating_add(collection.history_bytes);
            }
            let root = store.env().path();
            total.sidecar_bytes = total
                .sidecar_bytes
                .saturating_add(directory_file_bytes(&root.join("search")))
                .saturating_add(directory_file_bytes(&root.join("vector-ann")));
        }
        Ok(total)
    }

    /// Metadata-only per-shard observation used by explain and collection
    /// metrics. It never opens a new environment or scans document data.
    pub fn observe(&self) -> Result<Vec<ShardObservation>> {
        let catalog_indexes = self.catalog.indexes.clone();
        let mut out = Vec::with_capacity(self.stores.len());
        for (shard, store) in self.stores.iter().enumerate() {
            let stats = if self.catalog.is_native_timeseries() {
                store
                    .timeseries_stats(&self.catalog.collection)?
                    .map(|stats| crate::columnar::Stats {
                        rows: stats.rows,
                        buckets: stats.buckets,
                        data_bytes: stats.encoded_bytes,
                        id_bytes: 0,
                        open_bytes: stats.open_bytes,
                        sealed_bytes: stats.encoded_bytes,
                        ..Default::default()
                    })
            } else {
                store.columnar_stats(&self.catalog.collection)?
            };
            let indexes = catalog_indexes
                .as_ref()
                .and_then(|all| all.get(shard))
                .map(|list| list.iter().map(|(field, _)| field.clone()).collect())
                .unwrap_or_default();
            out.push(ShardObservation {
                shard,
                rows: stats.as_ref().map_or(0, |value| value.rows),
                buckets: stats.as_ref().map_or(0, |value| value.buckets),
                data_bytes: stats.as_ref().map_or(0, |value| value.data_bytes),
                id_bytes: stats.as_ref().map_or(0, |value| value.id_bytes),
                open_bytes: stats.as_ref().map_or(0, |value| value.open_bytes),
                sealed_bytes: stats.as_ref().map_or(0, |value| value.sealed_bytes),
                raw_bytes: stats.as_ref().map_or(0, |value| value.raw_bytes),
                raw_rows: stats.as_ref().map_or(0, |value| value.raw_rows),
                map_size: store.map_size() as u64,
                map_used_bytes: store.map_used_bytes() as u64,
                map_used_ratio: map_used_ratio(store),
                map_headroom_warning: map_used_ratio(store) >= map_headroom_warn_ratio(),
                indexes,
            });
        }
        Ok(out)
    }

    /// Per-shard request/error/slow counters.
    pub fn metrics_snapshot(&self) -> Value {
        self.metrics.snapshot(self.stores.len())
    }

    /// Stable, typed sharding metadata block shared by `explain` and
    /// `collection_metrics`.
    pub fn observation(&self) -> Result<Value> {
        let health = self.health();
        Ok(json!({
            "routing": {
                "sharded": true,
                "collection": self.catalog.name,
                "shard_key": self.catalog.key,
                "shard_count": self.shard_count(),
                "catalog_version": self.catalog.version,
                "routing_epoch": self.catalog.routing_epoch,
                "state": self.catalog.state,
                "write_profile": self.catalog.effective_write_profile(),
                "health": health,
            },
            "shards": self.observe()?,
            "requests": self.metrics_snapshot(),
        }))
    }

    fn observe_shard<T>(&self, shard: usize, run: impl FnOnce() -> Result<T>) -> Result<T> {
        let started = Instant::now();
        let out = run();
        self.metrics.record(shard, started.elapsed(), out.is_ok());
        out
    }

    /// Per-shard live map usage. `map_info` uses this so a shard with a
    /// different map size, or one filling first, is reported before writes
    /// fail. It never opens a new environment.
    pub fn map_report(&self) -> Result<Vec<ShardMapReport>> {
        let warn = map_headroom_warn_ratio();
        let mut out = Vec::with_capacity(self.stores.len());
        for (shard, store) in self.stores.iter().enumerate() {
            let map_size = store.map_size() as u64;
            let used_bytes = store.map_used_bytes() as u64;
            let ratio = map_used_ratio(store);
            out.push(ShardMapReport {
                shard,
                map_size,
                used_bytes,
                free_bytes: map_size.saturating_sub(used_bytes),
                used_ratio: ratio,
                headroom_warning: ratio >= warn,
            });
        }
        Ok(out)
    }

    /// Grows every shard map to at least `size` and reports the old and new
    /// size of each shard. Shrinking is refused by `Store::resize_map_size`.
    pub fn resize_map_report(&self, size: usize) -> Result<Vec<ShardResize>> {
        let mut out = Vec::with_capacity(self.stores.len());
        for (shard, store) in self.stores.iter().enumerate() {
            let target = size.max(store.map_size());
            let old_size = if target == store.map_size() {
                store.map_size()
            } else {
                store.resize_map_size(target)?
            };
            out.push(ShardResize {
                shard,
                old_size: old_size as u64,
                map_size: store.map_size() as u64,
            });
        }
        Ok(out)
    }

    pub fn resize_map_size(&self, size: usize) -> Result<usize> {
        let report = self.resize_map_report(size)?;
        Ok(report
            .iter()
            .map(|shard| shard.old_size as usize)
            .max()
            .unwrap_or(0))
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Resolves the physical shard for a document `_id`.
    ///
    /// Deterministic for a fixed catalog version and shard count. `Suffix` is
    /// a test/import helper; when the suffix is missing or out of range it
    /// falls back to hash routing (legacy behaviour).
    pub fn route_shard(&self, id: &str) -> usize {
        let shards = self.catalog.shard_count().max(1) as u64;
        match self.catalog.key {
            ShardKey::Hash => self.catalog.route_hash(id),
            ShardKey::Suffix => id
                .rsplit_once("-s")
                .and_then(|(_, suffix)| suffix.parse::<usize>().ok())
                .filter(|shard| (*shard as u64) < shards)
                .unwrap_or_else(|| (stable_hash(id) % shards) as usize),
        }
    }

    pub fn shard_for(&self, id: &str) -> usize {
        self.route_shard(id)
    }

    /// Resolves the shard for a **document** using the collection's routing
    /// rule.
    ///
    /// A native time-series collection routes by `hash(metaField)` (never by
    /// `_id`) so a series is never split across shards. Every other collection
    /// keeps the `_id` routing. The document does not need an `_id` here.
    pub fn shard_for_document(&self, doc: &Value) -> Result<usize> {
        if let Some(settings) = &self.catalog.timeseries {
            return Ok(self
                .catalog
                .route_hash(&crate::timeseries::shard_key_for_doc(doc, settings)));
        }
        let id = doc
            .get("_id")
            .and_then(crate::id::key_from_value)
            .ok_or(Error::InvalidId)?;
        Ok(self.shard_for(&id))
    }

    /// Fails closed when a routed shard is not usable.
    ///
    /// A shard can disappear after the handle was opened (its directory or
    /// `data.mdb` is removed out of band). A warm LMDB mapping would keep
    /// serving the unlinked file, so every routed operation checks the shard
    /// on disk first and returns a typed `unavailable_shard` naming it instead
    /// of a silent stale answer. Healthy shards are unaffected.
    pub fn ensure_shard_available(&self, shard: usize) -> Result<()> {
        let Some(entry) = self.catalog.shards.get(shard) else {
            return Err(Error::Query(format!(
                "shard {shard} is not recorded in catalog version {}",
                self.catalog.version
            )));
        };
        let health = if entry.state == ShardState::Failed {
            ShardHealthState::Failed
        } else if self.metrics.presence_due(shard) {
            if self.catalog.shard_present(&self.database_root, entry) {
                self.metrics.note_present(shard);
                return Ok(());
            }
            ShardHealthState::Degraded
        } else {
            return Ok(());
        };
        Err(Error::unavailable_shard(
            shard as u32,
            self.catalog.shards.len(),
            self.catalog.version,
            health.as_str(),
        ))
    }

    pub fn collection(&self, shard: usize) -> Result<&crate::Collection<'static>> {
        self.ensure_shard_available(shard)?;
        Ok(&self.collections[shard])
    }

    /// Upgrades an LMDB exhaustion error from one shard into a typed
    /// `storage_full` error that names the collection and shard. Other errors
    /// pass through unchanged, so duplicate keys and query errors keep their
    /// own codes.
    fn shard_storage_error(&self, shard: usize, error: Error) -> Error {
        Self::storage_error_for(&self.catalog.name, &self.stores, shard, error)
    }

    fn storage_error_for(collection: &str, stores: &[Store], shard: usize, error: Error) -> Error {
        Self::storage_error_at(collection, shard, stores.get(shard), error)
    }

    fn storage_error_at(
        collection: &str,
        shard: usize,
        store: Option<&Store>,
        error: Error,
    ) -> Error {
        let reason = match &error {
            Error::Lmdb(heed::Error::Mdb(heed::MdbError::MapFull)) => {
                "map_full: this shard's LMDB map_size was reached; grow it with resize_map"
            }
            Error::Lmdb(heed::Error::Mdb(heed::MdbError::DbsFull)) => {
                "dbs_full: this shard's named-database slots are exhausted (MAX_DBS=1024 per shard environment)"
            }
            _ => return error,
        };
        let (map_size, used_bytes) = store.map_or((0, 0), |store| {
            (store.map_size() as u64, store.map_used_bytes() as u64)
        });
        Error::StorageFull {
            collection: collection.to_string(),
            shard: shard as u32,
            reason: reason.to_string(),
            map_size,
            used_bytes,
        }
    }

    /// Readiness probe against an already-open shard environment.  Used by the
    /// daemon so polling `/readyz` does not try to open the same LMDB path with
    /// different flags (LMDB rejects that in one process).
    pub fn probe_shard_read(&self, shard: usize) -> Result<()> {
        let store = self
            .stores
            .get(shard)
            .ok_or_else(|| Error::Query(format!("shard {shard} is not open")))?;
        let txn = store.read_txn()?;
        txn.commit()?;
        Ok(())
    }

    /// Write-readiness probe against an already-open shard environment.  The
    /// transaction is aborted immediately.
    pub fn probe_shard_write(&self, shard: usize) -> Result<()> {
        let store = self
            .stores
            .get(shard)
            .ok_or_else(|| Error::Query(format!("shard {shard} is not open")))?;
        let txn = store.write_txn()?;
        drop(txn);
        Ok(())
    }

    pub fn insert_one(&self, mut doc: Value) -> Result<Value> {
        let shard = if self.catalog.is_native_timeseries() {
            self.shard_for_document(&doc)?
        } else {
            let id = ensure_doc_id(&mut doc)?;
            self.shard_for(&id)
        };
        self.observe_shard(shard, || {
            let store = &self.stores[shard];
            let mut wtxn = store.write_txn()?;
            let collection = store.collection_in(&mut wtxn, &self.catalog.collection)?;
            let inserted = collection.insert_one_txn(&mut wtxn, doc)?;
            let after = self.document_after(&collection, &wtxn, &inserted)?;
            // The event is committed in the same shard LMDB transaction as
            // the document. The daemon then moves it to the logical `_events`
            // collection at least once (idempotent by event `_id`).
            collection.append_change_event_as(
                &mut wtxn,
                &self.catalog.name,
                "insert",
                &inserted,
                None,
                after.as_ref(),
            )?;
            if self.replication.is_some() {
                let change =
                    self.replicated_change(&collection, &wtxn, "insert", &inserted, None, after)?;
                self.append_changes(store, &mut wtxn, vec![change])?;
            }
            wtxn.commit()?;
            Ok(crate::id::value_from_key(&inserted))
        })
        .map_err(|error| self.shard_storage_error(shard, error))
    }

    pub fn insert_many(&self, docs: &[Value]) -> Result<Vec<Value>> {
        self.insert_many_with_request(docs, None)
    }

    /// Idempotent sharded insert. Reusing the same `request_id` with the same
    /// documents returns the recorded ids instead of inserting duplicates,
    /// even when the first response was lost after a shard committed.
    pub fn insert_many_idempotent(&self, docs: &[Value], request_id: &str) -> Result<Vec<Value>> {
        self.insert_many_with_request(docs, Some(request_id))
    }

    /// Partitions one logical batch by shard and commits each shard in its own
    /// transaction. A partial commit is returned as a typed `PartialCommit`
    /// error with per-shard status, never as plain success. With a
    /// `request_id`, each shard records its committed ids in the same LMDB
    /// transaction as the documents, so a retry skips committed shards.
    pub fn insert_many_with_request(
        &self,
        docs: &[Value],
        request_id: Option<&str>,
    ) -> Result<Vec<Value>> {
        if let Some(request_id) = request_id {
            validate_request_id(request_id)?;
        }
        // Reserve the encoded input size before cloning documents into
        // per-shard batches. This keeps a large batch from becoming an
        // unbounded allocation on a constrained host.
        let estimated = docs.iter().try_fold(64u64 * 1024, |total, doc| {
            let bytes = serde_json::to_vec(doc)?.len() as u64;
            Ok::<u64, Error>(total.saturating_add(bytes).saturating_add(256))
        })?;
        let _budget = crate::memory::global().reserve("sharded_insert_many", estimated)?;

        // Keep the original position next to each document so the returned ids
        // preserve the caller's order even though shards commit concurrently.
        let mut by_shard: BTreeMap<usize, Vec<(usize, Value)>> = BTreeMap::new();
        for (index, doc) in docs.iter().enumerate() {
            let mut doc = doc.clone();
            if self.catalog.is_native_timeseries() {
                // Time-series `_id` is optional and synthetic ids are generated
                // per shard. Route by the series key and let the shard's bucket
                // writer own the id.
                let shard = self.shard_for_document(&doc)?;
                by_shard.entry(shard).or_default().push((index, doc));
                continue;
            }
            let id = match doc.get("_id") {
                Some(value) => crate::id::key_from_value(value).ok_or(Error::InvalidId)?,
                None => {
                    // A request-scoped retry must route an auto-generated id to
                    // the same shard. Without a request id keep today's UUID.
                    let id = match request_id {
                        Some(request_id) => deterministic_insert_id(request_id, index),
                        None => uuid::Uuid::new_v4().to_string(),
                    };
                    doc.as_object_mut()
                        .ok_or_else(|| Error::Query("document must be an object".into()))?
                        .insert("_id".into(), Value::String(id.clone()));
                    id
                }
            };
            by_shard
                .entry(self.shard_for(&id))
                .or_default()
                .push((index, doc));
        }

        let request_id = request_id.map(str::to_string);
        let mut outcomes: BTreeMap<usize, (Vec<usize>, Result<Vec<String>>)> = BTreeMap::new();
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(by_shard.len());
            for (shard, rows) in by_shard {
                let store = &self.stores[shard];
                let collection_name = &self.catalog.collection;
                let logical_name = &self.catalog.name;
                let replication = self.replication.clone();
                let request_id = request_id.clone();
                let catalog_version = self.catalog.version;
                handles.push((
                    shard,
                    scope.spawn(move || {
                        let indexes: Vec<usize> = rows.iter().map(|(index, _)| *index).collect();
                        let docs: Vec<Value> = rows.into_iter().map(|(_, doc)| doc).collect();
                        let started = Instant::now();
                        let result = Self::insert_shard_batch(
                            store,
                            collection_name,
                            logical_name,
                            catalog_version,
                            shard,
                            &docs,
                            request_id.as_deref(),
                            replication.as_ref(),
                        )
                        .map_err(|error| {
                            Self::storage_error_at(collection_name, shard, Some(store), error)
                        });
                        (indexes, result, started.elapsed())
                    }),
                ));
            }
            for (shard, handle) in handles {
                let outcome = match handle.join() {
                    Ok((indexes, result, elapsed)) => {
                        self.metrics.record(shard, elapsed, result.is_ok());
                        (indexes, result)
                    }
                    Err(_) => {
                        self.metrics.record(shard, std::time::Duration::ZERO, false);
                        (
                            Vec::new(),
                            Err(Error::Query("shard writer panicked".into())),
                        )
                    }
                };
                outcomes.insert(shard, outcome);
            }
        });

        let mut ids_by_index: Vec<Option<String>> = vec![None; docs.len()];
        let mut committed_shards = Vec::new();
        let mut written = Vec::new();
        let mut failed_shards = Vec::new();
        let mut first_error = None;
        for (shard, (indexes, result)) in outcomes {
            match result {
                Ok(ids) => {
                    committed_shards.push(shard as u32);
                    let mut committed_ids = Vec::with_capacity(ids.len());
                    for (slot, id) in indexes.into_iter().zip(ids) {
                        committed_ids.push(id.clone());
                        if let Some(value) = ids_by_index.get_mut(slot) {
                            *value = Some(id);
                        }
                    }
                    written.push(crate::error::ShardWritten::ids(shard as u32, committed_ids));
                }
                Err(error) => {
                    let code = error.code().to_string();
                    let message = error.to_string();
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    failed_shards.push(ShardFailure::new(shard as u32, code, message));
                }
            }
        }

        if !failed_shards.is_empty() {
            // Zero commits keep the original typed error (e.g. duplicate_key).
            if committed_shards.is_empty() {
                return Err(first_error.unwrap_or_else(|| {
                    Error::Query("shard write failed without a committed shard".into())
                }));
            }
            let retry_safe = request_id.is_some();
            return Err(Error::PartialCommit(Box::new(PartialCommitDetails {
                operation: "insert_many".into(),
                catalog_version: self.catalog.version,
                committed_shards,
                written,
                failed_shards,
                retry_safe,
                retry_hint: if retry_safe {
                    "resend with the same request_id; committed shards are skipped".into()
                } else {
                    "retry with a request_id was not supplied; a blind retry can duplicate inserts"
                        .into()
                },
            })));
        }

        ids_by_index
            .into_iter()
            .map(|id| {
                id.map(|id| crate::id::value_from_key(&id))
                    .ok_or_else(|| Error::Query("shard write returned no document id".into()))
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_shard_batch(
        store: &Store,
        collection_name: &str,
        logical_name: &str,
        catalog_version: u64,
        shard: usize,
        rows: &[Value],
        request_id: Option<&str>,
        replication: Option<&ShardReplicationConfig>,
    ) -> Result<Vec<String>> {
        let mut wtxn = store.write_txn()?;
        let collection = store.collection_in(&mut wtxn, collection_name)?;
        let fingerprint = shard_batch_fingerprint(rows);
        let marker = if let Some(request_id) = request_id {
            let db = store
                .env()
                .create_database::<crate::heed::types::Bytes, crate::heed::types::Bytes>(
                    &mut wtxn,
                    Some(SHARD_OPS_DB),
                )?;
            let key = shard_op_key(collection_name, catalog_version, request_id, shard);
            if let Some(record) = read_shard_op(&db, &wtxn, &key)? {
                if record.fingerprint != fingerprint {
                    return Err(Error::Query(format!(
                        "request_id `{request_id}` was already used with different documents"
                    )));
                }
                return Ok(record.ids);
            }
            Some((db, key))
        } else {
            None
        };
        let ids = collection.insert_many_txn(&mut wtxn, rows)?;
        let capture_events = collection.events_enabled_in(&wtxn)?.is_some();
        if capture_events || replication.is_some() {
            let mut changes = Vec::with_capacity(ids.len());
            for id in &ids {
                let after = collection.find_one_in(&wtxn, &id_filter(id), None)?;
                if capture_events {
                    collection.append_change_event_as(
                        &mut wtxn,
                        logical_name,
                        "insert",
                        id,
                        None,
                        after.as_ref(),
                    )?;
                }
                if replication.is_some() {
                    let ttl_at = collection.ttl_expiry_in(&wtxn, id)?;
                    let mut change = crate::shard_replication::document_change(
                        collection_name,
                        "insert",
                        id,
                        None,
                        after,
                    );
                    change.ttl_at = ttl_at;
                    changes.push(change);
                }
            }
            if let Some(config) = replication {
                if !changes.is_empty() {
                    let ops = (0..changes.len())
                        .map(|change| ReplicationOp::Document { change })
                        .collect();
                    store.append_replication_txn_ops_with_epoch_in(
                        &mut wtxn,
                        &config.origin,
                        config.epoch,
                        changes,
                        ops,
                    )?;
                }
            }
        }
        if shard_write_failpoint(shard) == Some(ShardWriteFailure::BeforeCommit) {
            // Dropping the transaction rolls back every row in this shard.
            return Err(Error::Query(format!(
                "injected write failure before commit on shard {shard} (test failpoint)"
            )));
        }
        if let Some((db, key)) = marker {
            let record = ShardOpRecord {
                schema: SHARD_OP_SCHEMA,
                fingerprint,
                ids: ids.clone(),
                created_ms: now_ms(),
            };
            let encoded = serde_json::to_vec(&record)?;
            db.put(&mut wtxn, &key, &encoded)?;
        }
        wtxn.commit()?;
        if shard_write_failpoint(shard) == Some(ShardWriteFailure::AfterCommit) {
            // Data and idempotency marker are durable, but the caller sees a
            // failure. A retry with the same request_id returns the recorded
            // ids without inserting again.
            return Err(Error::Query(format!(
                "injected write failure after commit on shard {shard} (test failpoint)"
            )));
        }
        Ok(ids)
    }

    pub fn find_by_key(&self, id: &str) -> Result<Option<Value>> {
        if self.catalog.is_native_timeseries() {
            // Synthetic time-series ids are local to the shard that owns the
            // series; probe every shard instead of guessing the shard.
            for shard in 0..self.stores.len() {
                if let Some(doc) =
                    self.observe_shard(shard, || self.collection(shard)?.find_by_key(id))?
                {
                    return Ok(Some(doc));
                }
            }
            return Ok(None);
        }
        let shard = self.shard_for(id);
        self.observe_shard(shard, || self.collection(shard)?.find_by_key(id))
    }

    /// Ordered point lookup by `_id` or a unique index.
    ///
    /// `_id` keys route to exactly one shard. Other keys are looked up on every
    /// shard and the first non-null result is kept; local unique indexes cannot
    /// prove global uniqueness, so callers see deterministic first-shard wins
    /// rather than a silently duplicated cross-shard answer.
    /// Routing plan for the point `lookup` / `explain_lookup` surface.
    /// This is intentionally the same condition used by `lookup_fields_report`:
    /// `_id` lookups with string or ObjectId keys can be routed to one shard.
    pub fn lookup_plan(&self, by: &[String], values: &[Value]) -> Result<Value> {
        if by.is_empty() || by.iter().any(String::is_empty) {
            return Err(Error::Query("lookup field must not be empty".into()));
        }
        let id_route = !self.catalog.is_native_timeseries()
            && by.len() == 1
            && by[0] == "_id"
            && !values.is_empty()
            && values
                .iter()
                .all(|value| crate::id::key_from_value(value).is_some());
        let targeted_shards: Vec<usize> = if id_route {
            values
                .iter()
                .filter_map(crate::id::key_from_value)
                .map(|key| self.shard_for(&key))
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect()
        } else {
            Vec::new()
        };
        let targeted = id_route;
        let rows = self.stats().map(|stats| stats.rows).unwrap_or(0);
        Ok(json!({
            "sharded": true,
            "kind": "lookup",
            "plan": if targeted { "targeted" } else { "scatter" },
            "shards": self.shard_count(),
            "targeted_shards": targeted_shards,
            "shard_key": self.catalog().key,
            "stages": ["$lookup"],
            "pushdown": [{
                "field": by,
                "values": values.len(),
                "shard_key_route": targeted,
            }],
            "merge": if targeted { "single-shard" } else { "scatter-gather" },
            "estimates": {
                "documents": if targeted { values.len() as u64 } else { rows },
                "basis": if targeted { "requested_ids" } else { "collection_rows_upper_bound" },
            },
            "limits": {
                "max_lookup_values": MAX_LOOKUP_VALUES,
                "max_docs": crate::aggregate::max_docs(),
            }
        }))
    }

    pub fn lookup_fields_report(
        &self,
        by: &[String],
        values: &[Value],
        projection: Option<&Value>,
    ) -> Result<(Vec<Option<Value>>, LookupStats)> {
        if by.is_empty() || by.iter().any(String::is_empty) {
            return Err(Error::Query("lookup field must not be empty".into()));
        }
        if values.len() > MAX_LOOKUP_VALUES {
            return Err(Error::Query(format!(
                "lookup accepts at most {MAX_LOOKUP_VALUES} values"
            )));
        }
        let unique_keys = if values.len() == 1 {
            1
        } else {
            unique_lookup_keys(values)
        };
        let mut stats = LookupStats {
            requested_keys: values.len(),
            unique_keys,
            ..LookupStats::default()
        };
        if values.is_empty() {
            return Ok((Vec::new(), stats));
        }
        // Single-key point reads are the hot path. Skip the per-shard bucket
        // allocation entirely: one key routes to exactly one shard.
        if !self.catalog.is_native_timeseries()
            && values.len() == 1
            && by.len() == 1
            && by[0] == "_id"
        {
            if let Some(id) = crate::id::key_from_value(&values[0]) {
                let shard = self.shard_for(&id);
                let (rows, shard_stats) = self.observe_shard(shard, || {
                    self.collection(shard)?
                        .lookup_fields_report(by, values, projection)
                })?;
                stats.selected_index = "_id_".into();
                stats.index_fields = by.to_vec();
                stats.primary = true;
                stats.covering = shard_stats.covering;
                stats.index_include = shard_stats.index_include;
                stats.index_entries_read = shard_stats.index_entries_read;
                stats.documents_read = shard_stats.documents_read;
                stats.bytes_read = shard_stats.bytes_read;
                // The shard report already measured returned document bytes and
                // enforced the same 64 MiB limit; do not serialize twice on the
                // single-key hot path.
                stats.found = rows.iter().filter(|row| row.is_some()).count();
                stats.missing = rows.len().saturating_sub(stats.found);
                stats.result_bytes = shard_stats.result_bytes;
                return Ok((rows, stats));
            }
        }

        let mut out = vec![None; values.len()];
        if !self.catalog.is_native_timeseries()
            && by.len() == 1
            && by[0] == "_id"
            && values
                .iter()
                .all(|value| crate::id::key_from_value(value).is_some())
        {
            stats.selected_index = "_id_".into();
            stats.index_fields = by.to_vec();
            stats.primary = true;
            let mut by_shard: Vec<Vec<(usize, Value)>> =
                (0..self.stores.len()).map(|_| Vec::new()).collect();
            for (position, value) in values.iter().enumerate() {
                let id = crate::id::key_from_value(value).expect("checked id");
                by_shard[self.shard_for(&id)].push((position, value.clone()));
            }
            let mut counters = LookupStats::default();
            for (shard, jobs) in by_shard.into_iter().enumerate() {
                if jobs.is_empty() {
                    continue;
                }
                let shard_values: Vec<Value> =
                    jobs.iter().map(|(_, value)| value.clone()).collect();
                let (rows, shard_stats) = self.observe_shard(shard, || {
                    self.collection(shard)?
                        .lookup_fields_report(by, &shard_values, projection)
                })?;
                for ((position, _), row) in jobs.into_iter().zip(rows) {
                    out[position] = row;
                }
                accumulate_lookup_stats(&mut counters, &shard_stats);
                stats.covering |= shard_stats.covering;
                stats.index_include = shard_stats.index_include;
            }
            stats.index_entries_read = counters.index_entries_read;
            stats.documents_read = counters.documents_read;
            stats.bytes_read = counters.bytes_read;
        } else {
            let mut counters = LookupStats::default();
            for shard in 0..self.stores.len() {
                let (rows, shard_stats) = self.observe_shard(shard, || {
                    self.collection(shard)?
                        .lookup_fields_report(by, values, projection)
                })?;
                for (position, row) in rows.into_iter().enumerate() {
                    if out[position].is_none() {
                        out[position] = row;
                    }
                }
                if stats.selected_index.is_empty() {
                    stats.selected_index = shard_stats.selected_index.clone();
                    stats.index_fields = shard_stats.index_fields.clone();
                    stats.primary = shard_stats.primary;
                    stats.covering = shard_stats.covering;
                    stats.index_include = shard_stats.index_include.clone();
                }
                accumulate_lookup_stats(&mut counters, &shard_stats);
            }
            stats.index_entries_read = counters.index_entries_read;
            stats.documents_read = counters.documents_read;
            stats.bytes_read = counters.bytes_read;
        }

        let mut result_bytes = 0usize;
        let mut found = 0usize;
        for doc in out.iter().flatten() {
            found = found.saturating_add(1);
            result_bytes = result_bytes.saturating_add(serde_json::to_vec(doc)?.len());
        }
        if result_bytes > MAX_LOOKUP_RESPONSE_BYTES {
            return Err(Error::ResultTooLarge(
                result_bytes,
                MAX_LOOKUP_RESPONSE_BYTES,
            ));
        }
        stats.found = found;
        stats.missing = out.len().saturating_sub(found);
        stats.result_bytes = result_bytes as u64;
        Ok((out, stats))
    }

    pub fn lookup_fields(
        &self,
        by: &[String],
        values: &[Value],
        projection: Option<&Value>,
    ) -> Result<Vec<Option<Value>>> {
        Ok(self.lookup_fields_report(by, values, projection)?.0)
    }

    pub fn lookup(
        &self,
        by: &str,
        values: &[Value],
        projection: Option<&Value>,
    ) -> Result<Vec<Option<Value>>> {
        self.lookup_fields(&[by.to_string()], values, projection)
    }

    /// Atomic find-and-modify inside the shard selected by an exact `_id`.
    ///
    /// An upsert without `_id` generates the id first, so the document is
    /// written to the shard that will route it on the next read. Reads and
    /// writes that are not pinned to one shard are rejected instead of being
    /// silently applied to only one of them.
    pub fn find_and_modify(&self, opts: &FindAndModifyOptions<'_>) -> Result<FindAndModifyOutcome> {
        self.find_and_modify_with_id(opts, None)
    }

    /// Like [`Self::find_and_modify`], but uses `default_id` when an upsert
    /// would otherwise generate a string UUID `_id`. The MongoDB wire frontend
    /// passes an ObjectId so driver-visible upsert ids match MongoDB.
    pub fn find_and_modify_with_id(
        &self,
        opts: &FindAndModifyOptions<'_>,
        default_id: Option<&Value>,
    ) -> Result<FindAndModifyOutcome> {
        if self.catalog.is_native_timeseries() {
            return Err(Error::ShardedUnsupported {
                operation: "find_and_modify".into(),
                reason: "a native time-series `_id` does not route to a shard, so find-and-modify cannot be served on a sharded time-series collection yet"
                    .into(),
            });
        }
        let (id, default_value) = if let Some(id) = filter_id(opts.filter) {
            (id.clone(), crate::id::value_from_key(&id))
        } else if opts.upsert {
            if opts.filter.get("_id").is_some() {
                return Err(Error::InvalidId);
            }
            let value = default_id
                .cloned()
                .unwrap_or_else(|| Value::String(uuid::Uuid::new_v4().to_string()));
            let key = crate::id::key_from_value(&value).ok_or(Error::InvalidId)?;
            (key, value)
        } else if self.catalog.shard_count() == 1 {
            // One-shard catalogs keep the full single-store contract: resolve
            // the first match (honouring `sort`) through the merged find, then
            // run the atomic modify on that document's shard (the only one).
            let candidates = self.find(&FindQuery {
                filter: opts.filter.clone(),
                projection: None,
                sort: opts.sort.to_vec(),
                skip: 0,
                limit: Some(1),
                comment: None,
                max_time_ms: None,
                hint: None,
            })?;
            match candidates.first().and_then(|doc| doc.get("_id").cloned()) {
                Some(value) => {
                    let key = crate::id::key_from_value(&value).ok_or(Error::InvalidId)?;
                    (key, value)
                }
                None => {
                    return Ok(FindAndModifyOutcome {
                        value: None,
                        matched: 0,
                        modified: 0,
                        upserted_id: None,
                        new_id: None,
                    })
                }
            }
        } else {
            return Err(Error::ShardedUnsupported {
                operation: "find_and_modify".into(),
                reason: "without exact `_id` could match more than one shard".into(),
            });
        };
        let shard = self.shard_for(&id);
        let store = &self.stores[shard];
        let mut wtxn = store.write_txn()?;
        let collection = store.collection_in(&mut wtxn, &self.catalog.collection)?;
        let capture_events = collection.events_enabled_in(&wtxn)?.is_some();
        let before = if capture_events || self.replication.is_some() {
            self.document_after(&collection, &wtxn, &id)?
        } else {
            None
        };
        let outcome =
            collection.find_and_modify_txn_with_id(&mut wtxn, opts, Some(&default_value))?;
        if capture_events || self.replication.is_some() {
            let change_id = match &outcome.upserted_id {
                Some(value) => crate::id::key_from_value(value).ok_or(Error::InvalidId)?,
                None => id.clone(),
            };
            let after = if outcome.value.is_none() && !opts.upsert {
                None
            } else {
                self.document_after(&collection, &wtxn, &change_id)?
            };
            let op = if before.is_none() && after.is_some() {
                "insert"
            } else if after.is_none() {
                "delete"
            } else {
                "update"
            };
            if capture_events {
                collection.append_change_event_as(
                    &mut wtxn,
                    &self.catalog.name,
                    op,
                    &change_id,
                    before.as_ref(),
                    after.as_ref(),
                )?;
            }
            let change =
                self.replicated_change(&collection, &wtxn, op, &change_id, before, after)?;
            self.append_changes(store, &mut wtxn, vec![change])?;
        }
        wtxn.commit()?;
        Ok(outcome)
    }

    /// Document revisions merged across every shard, newest first.
    ///
    /// A document routes to one shard, but collecting from all shards keeps the
    /// timeline correct after an offline re-shard or an import that placed the
    /// same `_id` in a different shard.
    pub fn history(
        &self,
        id: &str,
        limit: Option<usize>,
        include_docs: bool,
    ) -> Result<Vec<HistoryEntry>> {
        let mut entries = Vec::new();
        for shard in 0..self.stores.len() {
            entries.extend(self.collection(shard)?.history(id, None, include_docs)?);
        }
        entries.sort_by(|left, right| {
            right
                .rev
                .cmp(&left.rev)
                .then_with(|| right.at.cmp(&left.at))
        });
        entries.dedup_by(|left, right| {
            left.rev == right.rev
                && left.at == right.at
                && left.op == right.op
                && left.deleted == right.deleted
                && left.doc == right.doc
        });
        if let Some(limit) = limit {
            entries.truncate(limit);
        }
        Ok(entries)
    }

    /// Every document id with at least one stored revision on any shard,
    /// sorted and deduplicated.
    ///
    /// History is shard-local, so a logical collection must union the shard
    /// id sets. Offline migration verification uses this to prove that the
    /// target retained every id the standard source had.
    pub fn history_ids(&self) -> Result<Vec<String>> {
        let mut ids = std::collections::BTreeSet::new();
        for shard in 0..self.stores.len() {
            ids.extend(self.collection(shard)?.history_ids()?);
        }
        Ok(ids.into_iter().collect())
    }

    /// One exact revision merged across every shard.
    pub fn get_version(&self, id: &str, rev: u64) -> Result<Option<HistoryEntry>> {
        let mut found = None;
        for shard in 0..self.stores.len() {
            if let Some(entry) = self.collection(shard)?.get_version(id, rev)? {
                found = Some(entry);
                break;
            }
        }
        Ok(found)
    }

    /// Publishes one catalog mutation and then converges every shard to it.
    /// The catalog is written exactly once; if a shard fails, the next open
    /// repairs it from the catalog instead of trusting stale shard metadata.
    fn publish_metadata(&mut self) -> Result<u64> {
        let version = publish_catalog_with_reason(&self.root, &mut self.catalog, "metadata")?;
        Self::apply_metadata(&self.stores, &self.catalog)?;
        self.collections = persistent_collections(&self.stores, &self.catalog.collection)?;
        Ok(version)
    }

    /// Converges shard-local metadata to the catalog's authoritative values.
    /// This is idempotent and is also run on every normal open, so a crash
    /// between the catalog publish and a shard update heals on restart.
    fn apply_metadata(stores: &[Store], catalog: &ShardCatalog) -> Result<()> {
        for store in stores {
            let name = &catalog.collection;
            let current_ttl = store.collection_ttl(name)?;
            let current_after = store.collection_ttl_after(name)?;
            let current_purge = store.collection_ttl_purge(name)?;
            let current_field = current_after.as_ref().map(|(field, _)| field.as_str());
            let ttl_matches = current_ttl == catalog.ttl_seconds
                && current_field == catalog.ttl_field.as_deref()
                && current_purge == catalog.ttl_purge_history;
            if !ttl_matches {
                match (&catalog.ttl_field, catalog.ttl_seconds) {
                    (Some(field), Some(seconds)) => store.set_collection_ttl_after(
                        name,
                        field,
                        seconds,
                        Some(catalog.ttl_purge_history),
                    )?,
                    (None, seconds) => store.set_collection_ttl_with_purge(
                        name,
                        seconds,
                        Some(catalog.ttl_purge_history),
                    )?,
                    (Some(_), None) => {
                        return Err(Error::Query(
                            "catalog TTL field is set without ttl_seconds".into(),
                        ))
                    }
                }
            }
            let history = catalog.history_max_versions.unwrap_or(0);
            if store.collection_history(name)? != history {
                store.set_collection_history(name, history)?;
            }
            // Automatic change events are catalog-authoritative. Every shard
            // must carry the same setting so a routed write emits into its own
            // environment, and a reopen heals a crash between the catalog
            // publish and a shard update.
            // Vault collections never emit automatic events: the before/after
            // payload would be ciphertext. A legacy catalog value is ignored.
            let desired_events = if catalog.is_field_vault() {
                EventConfig::default()
            } else {
                catalog.events.clone().unwrap_or_default()
            };
            if store.collection_events(name)? != desired_events {
                if desired_events.enabled {
                    store.set_collection_events(name, &desired_events)?;
                } else {
                    store.set_collection_events(name, &EventConfig::default())?;
                }
            }
            if let Some(settings) = catalog
                .is_native_timeseries()
                .then_some(catalog.timeseries.as_ref())
                .flatten()
            {
                // Native time-series shards carry their own bucket settings.
                // Converge them to the catalog value instead of writing the
                // columnar settings of a different storage layout.
                if store.timeseries_settings(name)?.as_ref() != Some(settings) {
                    store.set_timeseries_settings(name, settings)?;
                }
            } else if !catalog.is_field_vault()
                && store.columnar_settings(name)? != Some(catalog.settings.clone())
            {
                store.set_columnar_settings(name, &catalog.settings)?;
            }
        }
        // Graph metadata is shard-local adjacency state, not catalog state. A
        // shard added by a grow starts without it; copy shard 0's binding to
        // every other shard so writes there keep maintaining adjacency instead
        // of silently dropping edges from the graph view.
        if stores.len() > 1 {
            let first = stores[0].collection(&catalog.collection)?;
            if let Some(def) = first.get_graph()? {
                for store in &stores[1..] {
                    let shard = store.collection(&catalog.collection)?;
                    if shard.get_graph()?.as_ref() != Some(&def) {
                        shard.restore_graph_binding(def.clone())?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Enables per-shard history and records the same limit in the catalog.
    pub fn set_history(&mut self, max_versions: usize) -> Result<()> {
        self.catalog.history_max_versions = (max_versions > 0).then_some(max_versions);
        self.publish_metadata()?;
        Ok(())
    }

    /// Sets or clears automatic change events for the logical collection.
    ///
    /// The setting is stored once in the catalog and converged to every shard,
    /// so a routed write emits into its own shard environment in the same LMDB
    /// transaction as the data change. `publish_metadata` updates the shards;
    /// `apply_metadata` on every open repairs a crash between the two.
    pub fn set_events(&mut self, config: &EventConfig) -> Result<u64> {
        if self.catalog.is_field_vault() {
            return Err(Error::ShardedUnsupported {
                operation: "set_collection_events".into(),
                reason: "vault collections do not emit automatic events; before/after payloads would carry ciphertext"
                    .into(),
            });
        }
        self.catalog.events = config.active().then(|| config.clone());
        self.publish_metadata()
    }

    /// Current logical change-event setting.
    pub fn events(&self) -> EventConfig {
        self.catalog.events.clone().unwrap_or_default()
    }

    /// Event documents staged in one shard's own `_events` outbox.
    ///
    /// Sharded writes commit the event into the shard environment atomically
    /// with the data. The daemon then moves these documents into the database
    /// `_events` collection (idempotent by event `_id`) and acknowledges them.
    pub fn staged_events(&self, shard: usize, limit: usize) -> Result<Vec<Value>> {
        let store = self
            .stores
            .get(shard)
            .ok_or_else(|| Error::Query(format!("shard {shard} is not open")))?;
        // The outbox may be created by the shard writer without a
        // `collection:<name>` registry row, so `store.collection` is not a
        // reliable existence gate here.
        let rtxn = store.read_txn()?;
        let Some(outbox) = store.collection_at(&rtxn, EVENTS_COLLECTION)? else {
            rtxn.commit()?;
            return Ok(Vec::new());
        };
        let rows = outbox.find_in(
            &rtxn,
            &FindQuery {
                filter: json!({}),
                projection: None,
                sort: vec![("_id".to_string(), 1)],
                skip: 0,
                limit: Some(limit),
                comment: None,
                max_time_ms: None,
                hint: None,
            },
        )?;
        rtxn.commit()?;
        Ok(rows)
    }

    /// Removes acknowledged event documents from one shard's staged outbox.
    pub fn ack_staged_events(&self, shard: usize, ids: &[String]) -> Result<usize> {
        let store = self
            .stores
            .get(shard)
            .ok_or_else(|| Error::Query(format!("shard {shard} is not open")))?;
        if ids.is_empty() {
            return Ok(0);
        }
        let mut wtxn = store.write_txn()?;
        let outbox = store.collection_in(&mut wtxn, EVENTS_COLLECTION)?;
        let mut removed = 0usize;
        for id in ids {
            removed += outbox.delete_txn(&mut wtxn, &json!({"_id": id}), false)?;
        }
        wtxn.commit()?;
        Ok(removed)
    }

    /// Every staged change event across all shards, oldest `_id` first per
    /// shard. Used by the daemon drain and by tests that inspect the staging
    /// outbox directly.
    pub fn staged_events_all(&self, limit_per_shard: usize) -> Result<Vec<(usize, Vec<Value>)>> {
        let mut out = Vec::new();
        for shard in 0..self.stores.len() {
            let events = self.staged_events(shard, limit_per_shard)?;
            if !events.is_empty() {
                out.push((shard, events));
            }
        }
        Ok(out)
    }

    /// Sets or clears insertion-based collection TTL in the catalog and on
    /// every shard. `purge_history: None` preserves the current flag.
    pub fn set_ttl(
        &mut self,
        ttl_seconds: Option<u64>,
        purge_history: Option<bool>,
    ) -> Result<u64> {
        if ttl_seconds == Some(0) {
            return Err(Error::InvalidTtl(
                "TTL must be a positive number of seconds".into(),
            ));
        }
        self.catalog.ttl_seconds = ttl_seconds;
        self.catalog.ttl_field = None;
        if let Some(purge) = purge_history {
            self.catalog.ttl_purge_history = purge;
        }
        self.publish_metadata()
    }

    /// Selects date-field TTL mode for the whole logical collection.
    pub fn set_ttl_after(
        &mut self,
        field: &str,
        ttl_seconds: u64,
        purge_history: Option<bool>,
    ) -> Result<u64> {
        if field.trim().is_empty() {
            return Err(Error::InvalidTtl("TTL field must not be empty".into()));
        }
        if ttl_seconds == 0 {
            return Err(Error::InvalidTtl(
                "TTL must be a positive number of seconds".into(),
            ));
        }
        self.catalog.ttl_seconds = Some(ttl_seconds);
        self.catalog.ttl_field = Some(field.to_string());
        if let Some(purge) = purge_history {
            self.catalog.ttl_purge_history = purge;
        }
        self.publish_metadata()
    }

    /// Returns `(ttl_seconds, ttl_field, purge_history)` from the catalog.
    pub fn ttl(&self) -> (Option<u64>, Option<String>, bool) {
        (
            self.catalog.ttl_seconds,
            self.catalog.ttl_field.clone(),
            self.catalog.ttl_purge_history,
        )
    }

    /// Reads the shard-local metadata of one physical shard.
    pub fn shard_metadata(&self, id: usize) -> Result<ShardMetadata> {
        let store = self
            .stores
            .get(id)
            .ok_or_else(|| Error::Query(format!("shard {id} is out of range")))?;
        let name = &self.catalog.collection;
        Ok(ShardMetadata {
            id,
            write_profile: self.catalog.effective_write_profile().to_string(),
            ttl_seconds: store.collection_ttl(name)?,
            ttl_after: store.collection_ttl_after(name)?,
            ttl_purge_history: store.collection_ttl_purge(name)?,
            history_max_versions: store.collection_history(name)?,
            columnar: store.columnar_settings(name)?,
        })
    }

    /// Reads every shard's metadata in shard-id order.
    pub fn shard_metadata_all(&self) -> Result<Vec<ShardMetadata>> {
        (0..self.stores.len())
            .map(|id| self.shard_metadata(id))
            .collect()
    }

    /// Replaces columnar settings in the catalog and on every shard.
    pub fn set_columnar_settings(&mut self, settings: &ColumnarSettings) -> Result<u64> {
        if self.catalog.is_native_timeseries() {
            return Err(Error::ShardedUnsupported {
                operation: "set_collection_columnar".into(),
                reason:
                    "this is a native time-series collection; change `timeseries` settings instead"
                        .into(),
            });
        }
        settings.validate()?;
        self.catalog.settings = settings.clone();
        // `standard` is an explicit adaptive choice. A settings update must not
        // silently downgrade it to the storage-derived profile.
        if self.catalog.write_profile != "standard" {
            self.catalog.write_profile = write_profile_for_settings(settings).to_string();
        }
        self.publish_metadata()
    }

    /// Selects the adaptive write profile recorded in the catalog.
    ///
    /// The profile is one logical decision for the whole collection; every
    /// shard reports the catalog value through [`Self::shard_metadata`]. The
    /// storage backend of a shard remains columnar, but `standard` records the
    /// adaptive writer's no-extra-format choice explicitly instead of leaving
    /// it implicit in the storage setting.
    pub fn set_write_profile(&mut self, profile: &str) -> Result<u64> {
        if !matches!(profile, "standard" | "columnar" | "segment") {
            return Err(Error::Query(format!(
                "unknown write profile `{profile}` (use standard, columnar, or segment)"
            )));
        }
        self.catalog.write_profile = profile.to_string();
        self.publish_metadata()
    }

    /// Replaces time-series metadata in the catalog and on every shard.
    ///
    /// Native time-series shards store their own bucket settings, so the
    /// update is applied to every shard before the catalog publish (the
    /// publish reapplies it, which makes a crash between the two idempotent).
    pub fn set_timeseries_settings(
        &mut self,
        settings: &crate::timeseries::Settings,
    ) -> Result<u64> {
        settings.validate()?;
        if self.catalog.is_native_timeseries()
            && self
                .catalog
                .timeseries
                .as_ref()
                .is_some_and(|current| current.meta_field != settings.meta_field)
        {
            return Err(Error::Query(
                "`metaField` is the sharded time-series shard key and cannot be changed once the collection exists; create a new collection and reinsert the data"
                    .into(),
            ));
        }
        self.catalog.timeseries = Some(settings.clone());
        self.publish_metadata()
    }

    pub fn timeseries_settings(&self) -> Option<&crate::timeseries::Settings> {
        self.catalog.timeseries.as_ref()
    }

    /// Backfills date-field TTL metadata on every shard. The return value is
    /// the aggregate page plus the per-shard pages in shard-id order.
    #[allow(clippy::too_many_arguments)]
    pub fn backfill_ttl(
        &self,
        field: &str,
        ttl_seconds: u64,
        after: Option<&Value>,
        limit: usize,
        dry_run: bool,
    ) -> Result<(crate::ttl::BackfillPage, Vec<crate::ttl::BackfillPage>)> {
        // Each shard owns one LMDB environment. Backfill the shards in
        // parallel so the collection-level no-op page costs one shard's work
        // rather than the sum of ten shards.
        let replication = self.replication.clone();
        let pages = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(self.stores.len());
            for store in &self.stores {
                let collection_name = &self.catalog.collection;
                let replication = replication.as_ref();
                handles.push(scope.spawn(move || -> Result<crate::ttl::BackfillPage> {
                    let mut wtxn = store.write_txn()?;
                    let page = store.backfill_collection_ttl_in(
                        &mut wtxn,
                        collection_name,
                        field,
                        ttl_seconds,
                        after,
                        limit,
                        dry_run,
                    )?;
                    if let Some(config) = replication {
                        if !page.entries.is_empty() {
                            let ops = vec![ReplicationOp::TtlSet {
                                coll: collection_name.clone(),
                                entries: page.entries.clone(),
                            }];
                            store.append_replication_txn_ops_with_epoch_in(
                                &mut wtxn,
                                &config.origin,
                                config.epoch,
                                Vec::new(),
                                ops,
                            )?;
                        }
                    }
                    wtxn.commit()?;
                    Ok(page)
                }));
            }
            let mut pages = Vec::with_capacity(handles.len());
            let mut first_error = None;
            for handle in handles {
                match handle.join() {
                    Ok(Ok(page)) => pages.push(page),
                    Ok(Err(error)) => {
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                    }
                    Err(_) => {
                        if first_error.is_none() {
                            first_error = Some(Error::Query("shard backfill panicked".into()));
                        }
                    }
                }
            }
            match first_error {
                Some(error) => Err(error),
                None => Ok(pages),
            }
        })?;
        let mut total = crate::ttl::BackfillPage {
            scanned: 0,
            updated: 0,
            cleared: 0,
            next_after: None,
            done: true,
            entries: Vec::new(),
        };
        for page in &pages {
            total.scanned = total.scanned.saturating_add(page.scanned);
            total.updated = total.updated.saturating_add(page.updated);
            total.cleared = total.cleared.saturating_add(page.cleared);
            total.done &= page.done;
            if total.next_after.is_none() {
                total.next_after = page.next_after.clone();
            }
        }
        Ok((total, pages))
    }

    /// Runs one maintenance action serially on every shard and merges the
    /// per-shard results.
    ///
    /// A shard failure never hides work that already committed: the caller
    /// gets a typed `PartialCommit` naming the committed and failed shards.
    /// When no shard committed, the original typed error is returned so
    /// callers do not lose the root cause (for example a corrupt shard).
    fn fan_out_maintenance<T: Default>(
        &self,
        operation: &str,
        retry_hint: &str,
        mut action: impl FnMut(usize) -> Result<T>,
        mut merge: impl FnMut(&mut T, T),
    ) -> Result<T> {
        let mut total = T::default();
        let mut committed = Vec::new();
        let mut failed = Vec::new();
        let mut first_error = None;
        for shard in 0..self.stores.len() {
            let _scope = crate::progress::shard_scope(shard);
            let outcome = match shard_maintenance_failpoint(operation, shard) {
                Some(error) => Err(error),
                None => action(shard),
            };
            match outcome {
                Ok(value) => {
                    merge(&mut total, value);
                    committed.push(shard as u32);
                }
                Err(error) => {
                    let code = error.code().to_string();
                    let message = error.to_string();
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    failed.push(ShardFailure::new(shard as u32, code, message));
                }
            }
        }
        if failed.is_empty() {
            return Ok(total);
        }
        if committed.is_empty() {
            return Err(first_error
                .unwrap_or_else(|| Error::Query(format!("{operation} failed on every shard"))));
        }
        Err(Error::PartialCommit(Box::new(PartialCommitDetails {
            operation: operation.to_string(),
            catalog_version: self.catalog.version,
            committed_shards: committed,
            // Maintenance operations report rows through their own merged
            // statistics, so only the per-shard commitment is named here.
            written: Vec::new(),
            failed_shards: failed,
            retry_safe: true,
            retry_hint: retry_hint.to_string(),
        })))
    }

    /// Runs time-series retention on every shard with one shared cutoff.
    ///
    /// Shards of a logical collection are generic columnar stores, so a
    /// time-series cut is a normal delete by the configured time field. The
    /// same filter and cutoff is sent to every shard; the report aggregates
    /// the shard results in shard-id order. Deletes are idempotent, so a
    /// partial failure can be retried safely.
    pub fn retain_timeseries(&self, before_ms: i64) -> Result<crate::timeseries::RetainReport> {
        self.validate()?;
        let name = &self.catalog.collection;
        let settings = self.catalog.timeseries.as_ref().ok_or_else(|| {
            Error::Query(format!(
                "collection `{name}` is not a time-series collection"
            ))
        })?;
        // Event times use Unix milliseconds. A non-positive cutoff is before
        // the supported epoch, so the pass cannot match any row; avoid a full
        // collection scan for the common "retain everything older than 1970"
        // probe while still reporting the exact remaining count.
        if before_ms <= 0 {
            return self.fan_out_maintenance(
                "retain_timeseries",
                "safe to retry: retention deletes are idempotent",
                |shard| {
                    let rows = self.stores[shard].collection(name)?.count(&json!({}))? as u64;
                    Ok(crate::timeseries::RetainReport {
                        remaining_rows: rows,
                        ..Default::default()
                    })
                },
                merge_retain_report,
            );
        }
        let field = settings.time_field.clone();
        let cutoff = crate::date::canonical(before_ms);
        let date_filter = json!({ field.clone(): { "$lt": cutoff } });
        let numeric_filter = json!({ field: { "$lt": before_ms } });
        self.fan_out_maintenance(
            "retain_timeseries",
            "safe to retry: retention deletes are idempotent",
            |shard| {
                let store = &self.stores[shard];
                // Native time-series shards keep bucket locators, so retention
                // drops whole buckets and tombstones the boundary bucket. Older
                // logical catalogs may record settings over columnar shards;
                // those keep the per-shard delete fallback.
                if store.timeseries_settings(name)?.is_some() {
                    return store.retain_timeseries(name, before_ms);
                }
                let mut wtxn = store.write_txn()?;
                let collection = store.collection_in(&mut wtxn, name)?;
                let date_rows = collection.delete_txn(&mut wtxn, &date_filter, true)? as u64;
                let numeric_rows = collection.delete_txn(&mut wtxn, &numeric_filter, true)? as u64;
                let remaining_rows = collection.count_in(&wtxn, &json!({}))? as u64;
                wtxn.commit()?;
                Ok(crate::timeseries::RetainReport {
                    dropped_rows: date_rows.saturating_add(numeric_rows),
                    remaining_rows,
                    ..Default::default()
                })
            },
            merge_retain_report,
        )
    }

    /// Deletes up to `limit` due TTL documents from each shard.
    ///
    /// Reads use the same per-shard TTL metadata as the standard path, so a
    /// document hidden by a strict read is exactly the document this pass
    /// removes. Each shard commits independently; a failure after another
    /// shard committed returns a typed `PartialCommit`.
    pub fn sweep_ttl(&self, now_ms: u64, limit: usize) -> Result<TtlSweepReport> {
        self.validate()?;
        let name = &self.catalog.collection;
        self.fan_out_maintenance(
            "ttl_sweep",
            "safe to retry: expiry rechecks the expected TTL before deleting",
            |shard| self.sweep_ttl_shard(shard, name, now_ms, limit),
            |total: &mut TtlSweepReport, part| {
                total.due = total.due.saturating_add(part.due);
                total.expired = total.expired.saturating_add(part.expired);
                total.shards.extend(part.shards);
            },
        )
    }

    fn sweep_ttl_shard(
        &self,
        shard: usize,
        name: &str,
        now_ms: u64,
        limit: usize,
    ) -> Result<TtlSweepReport> {
        let store = &self.stores[shard];
        let due = store.ttl_due(now_ms, limit)?;
        let due = due
            .into_iter()
            .filter(|entry| entry.coll == name)
            .collect::<Vec<_>>();
        if due.is_empty() {
            return Ok(TtlSweepReport {
                shards: vec![TtlSweepShard {
                    id: shard,
                    due: 0,
                    expired: 0,
                }],
                ..Default::default()
            });
        }
        let mut wtxn = store.write_txn()?;
        let mut expired = 0usize;
        for entry in &due {
            if store.collection_profile_in_rw(&wtxn, name)?.is_none() {
                // Orphaned TTL metadata from a dropped collection: remove it
                // instead of leaving a permanent due backlog.
                store.ttl_remove_in(&mut wtxn, name, &entry.id)?;
                continue;
            }
            let collection = store.collection_in(&mut wtxn, name)?;
            let capture_events = collection.events_enabled_in(&wtxn)?.is_some();
            let Some(before) =
                collection.expire_txn_with_doc(&mut wtxn, &entry.id, entry.expire_at)?
            else {
                // A concurrent update refreshed the TTL, or the document is
                // already gone. Either way this entry is no longer due.
                continue;
            };
            if capture_events {
                collection.append_change_event_as(
                    &mut wtxn,
                    &self.catalog.name,
                    "delete",
                    &entry.id,
                    Some(&before),
                    None,
                )?;
            }
            self.append_changes(
                store,
                &mut wtxn,
                vec![crate::shard_replication::document_change(
                    name,
                    "delete",
                    &entry.id,
                    Some(before),
                    None,
                )],
            )?;
            expired += 1;
        }
        wtxn.commit()?;
        Ok(TtlSweepReport {
            due: due.len(),
            expired,
            shards: vec![TtlSweepShard {
                id: shard,
                due: due.len(),
                expired,
            }],
        })
    }

    /// Seals open buckets on every shard.
    ///
    /// Refuses when the catalog and disk disagree so sealing a degraded
    /// collection cannot make the missing shard look intentionally sealed.
    /// Sealing is idempotent; a shard failure after another shard committed is
    /// returned as a typed `PartialCommit`.
    pub fn seal(&self) -> Result<usize> {
        self.validate()?;
        let name = &self.catalog.collection;
        self.fan_out_maintenance(
            "seal",
            "safe to retry: sealing an already sealed shard is a no-op",
            |shard| self.stores[shard].seal_columnar(name),
            |total: &mut usize, count| *total = total.saturating_add(count),
        )
    }

    /// Compacts every shard serially. The global memory budget in each
    /// compact prevents a multi-shard OOM.
    ///
    /// Compaction is refused when a recorded shard has disappeared: compacting
    /// the survivors and bumping no catalog version would hide the gap.
    /// Compaction is idempotent and leaves the catalog version unchanged; a
    /// failure after another shard committed is a typed `PartialCommit`.
    pub fn compact(&self) -> Result<usize> {
        self.validate()?;
        let name = &self.catalog.collection;
        self.fan_out_maintenance(
            "compact",
            "safe to retry: compaction is idempotent and leaves the catalog version unchanged",
            |shard| self.stores[shard].compact_columnar(name),
            |total: &mut usize, count| *total = total.saturating_add(count),
        )
    }

    /// Verifies the segment files of every shard.
    pub fn verify_segment_files(&self) -> Result<usize> {
        self.validate()?;
        let name = &self.catalog.collection;
        self.fan_out_maintenance(
            "verify_segments",
            "read-only verification is safe to retry",
            |shard| self.stores[shard].verify_columnar_segments(name),
            |total: &mut usize, count| *total = total.saturating_add(count),
        )
    }

    /// Reclaims unreferenced segment files and missing registry entries on
    /// every shard. `min_age` protects readers that still hold an older LMDB
    /// registry snapshot.
    pub fn gc_segment_files_older_than(&self, min_age: std::time::Duration) -> Result<usize> {
        self.validate()?;
        let name = &self.catalog.collection;
        self.fan_out_maintenance(
            "gc_segments",
            "safe to retry: segment GC only removes unreferenced files",
            |shard| self.stores[shard].gc_columnar_segments_older_than(name, min_age),
            |total: &mut usize, count| *total = total.saturating_add(count),
        )
    }

    /// Fills every shard's match-all count cache once, at open time.
    ///
    /// `count({})` is O(1) only after the first call on a shard has resolved
    /// the persisted visible-rows record (`columnar::cached_count`). Left
    /// lazy, that per-shard cold fill lands on whichever request happens to
    /// issue the first count - on a 10-shard collection that is 10 columnar
    /// database opens and stats reads inside one measured operation. Doing it
    /// here keeps the first user-visible count at the same cost as every
    /// later one. Time-series shards are skipped because their count is a
    /// scan, not a cached row total.
    fn warm_count_cache(&self) -> Result<()> {
        // Counts on vault shards would decrypt documents before any tenant
        // key is attached; vault counts are served by `ShardedVault`.
        if self.catalog.is_native_timeseries() || self.catalog.is_field_vault() {
            return Ok(());
        }
        let filter = Value::Object(Default::default());
        for collection in &self.collections {
            collection.count(&filter)?;
        }
        Ok(())
    }

    pub fn count(&self, filter: &Value) -> Result<usize> {
        let mut total = 0usize;
        for shard in 0..self.stores.len() {
            total = total.saturating_add(self.collection(shard)?.count(filter)?);
        }
        Ok(total)
    }

    /// Per-shard document counts in shard-id order.
    pub fn count_by_shard(&self, filter: &Value) -> Result<Vec<usize>> {
        (0..self.stores.len())
            .map(|shard| self.observe_shard(shard, || self.collection(shard)?.count(filter)))
            .collect()
    }

    /// Directory of one shard, relative to the database root in the catalog.
    pub fn shard_dir(&self, index: usize) -> Option<PathBuf> {
        self.catalog
            .shards
            .get(index)
            .map(|shard| self.catalog.shard_path(&self.database_root, shard))
    }

    /// Copies one shard's LMDB environment to `target` through the handle this
    /// value already holds. Online backups use this while the daemon keeps the
    /// same writable environment open in-process; opening it a second time with
    /// read-only options would be refused by heed.
    pub fn copy_shard_to(&self, index: usize, target: impl AsRef<Path>) -> Result<()> {
        let store = self
            .stores
            .get(index)
            .ok_or_else(|| Error::Query(format!("shard {index} is not open")))?;
        let file = store.copy_to_file(target, crate::heed::CompactionOption::Enabled)?;
        file.sync_all()?;
        Ok(())
    }

    /// Records the current per-shard index metadata in the catalog.
    ///
    /// This is one small catalog publish; it does not touch document data.
    fn record_indexes(&self) -> Result<u64> {
        let mut catalog = read_catalog(&self.root)?;
        catalog.indexes = Some(self.list_indexes_by_shard()?);
        publish_catalog_with_reason(&self.root, &mut catalog, "reindex")
    }

    /// Creates the same secondary index on every shard.
    ///
    /// The shard definitions are the source of truth. A partially present
    /// index is rejected instead of being silently mixed with a missing one.
    /// An existing identical definition in an older format is rebuilt in the
    /// current format, matching single-collection `create_indexes`. If a later
    /// shard fails, indexes created by this call are dropped from the shards
    /// that already succeeded on a best-effort basis; an index that existed
    /// before the call is never dropped (a rebuilt copy stays in the current
    /// format).
    ///
    /// A shard-local unique index is not a global one, so `unique` is rejected
    /// for every field except `_id` (whose routing makes it globally unique).
    pub fn create_index(&self, spec: &IndexSpec) -> Result<()> {
        if spec.fields.is_empty() {
            return Err(Error::Query("index requires at least one field".into()));
        }
        // One shard stores every document once, so a unique index is global
        // for the same reason it is on plain columnar. Only a multi-shard
        // catalog has per-shard-local uniqueness.
        if self.stores.len() > 1 && spec.unique && spec.fields.as_slice() != ["_id".to_string()] {
            return Err(Error::ShardedUnsupported {
                operation: "create_index".into(),
                reason: format!(
                    "global_unique: a unique index on `{}` would only be enforced per shard; only `_id` is globally unique",
                    spec.fields.join("+")
                ),
            });
        }
        let name = if spec.name.is_empty() {
            spec.fields.join("+")
        } else {
            spec.name.clone()
        };
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum ShardIndexState {
            Absent,
            Current,
            Rebuild,
        }
        let mut states = Vec::with_capacity(self.stores.len());
        let mut unique_mismatch = Vec::new();
        for shard in 0..self.stores.len() {
            let defs = self.collection(shard)?.list_index_defs()?;
            match defs.iter().find(|existing| existing.name() == name) {
                Some(existing) => {
                    if existing.unique != spec.unique {
                        unique_mismatch.push(shard);
                    }
                    states.push(if existing.current_format() {
                        ShardIndexState::Current
                    } else {
                        ShardIndexState::Rebuild
                    });
                }
                None => states.push(ShardIndexState::Absent),
            }
        }
        if !unique_mismatch.is_empty() {
            return Err(Error::Query(format!(
                "index `{name}` exists with a different `unique` setting on shard(s) {unique_mismatch:?}; drop it before recreating it"
            )));
        }
        let any_present = states
            .iter()
            .any(|state| !matches!(state, ShardIndexState::Absent));
        let any_absent = states.contains(&ShardIndexState::Absent);
        if any_present && any_absent {
            return Err(Error::Query(format!(
                "index `{name}` exists on only some shards; drop it before recreating it"
            )));
        }
        let mut created = Vec::new();
        let mut rebuilt = Vec::new();
        for (shard, state) in states.iter().enumerate() {
            if *state == ShardIndexState::Current {
                continue;
            }
            let _scope = crate::progress::shard_scope(shard);
            let outcome = match index_injected_failure("create_index", shard) {
                Some(error) => Err(error),
                None => self
                    .collection(shard)?
                    .create_indexes(std::slice::from_ref(spec)),
            };
            match outcome {
                Ok(()) => match state {
                    ShardIndexState::Absent => created.push(shard),
                    ShardIndexState::Rebuild => rebuilt.push(shard),
                    ShardIndexState::Current => {}
                },
                Err(error) => {
                    let error = self.shard_storage_error(shard, error);
                    let mut rollback_failures = Vec::new();
                    for &rollback in &created {
                        let _scope = crate::progress::shard_scope(rollback);
                        if let Err(rollback_error) = self.collection(rollback)?.drop_index(&name) {
                            rollback_failures.push(format!("shard {rollback}: {rollback_error}"));
                        }
                    }
                    // A storage-exhaustion failure keeps its typed code when
                    // the copies created by this call were rolled back and no
                    // pre-existing index changed, so the caller can act on
                    // `storage_full` instead of a generic sharding error.
                    if rollback_failures.is_empty()
                        && rebuilt.is_empty()
                        && matches!(&error, Error::StorageFull { .. })
                    {
                        return Err(error);
                    }
                    let mut reason = format!("partial failure on shard {shard}: {error}");
                    if !created.is_empty() {
                        if rollback_failures.is_empty() {
                            reason.push_str(&format!(
                                "; rolled back copies created by this call on shard(s) {created:?}"
                            ));
                        } else {
                            reason.push_str(&format!(
                                "; rollback failed on {}",
                                rollback_failures.join("; ")
                            ));
                        }
                    }
                    if !rebuilt.is_empty() {
                        reason.push_str(&format!(
                            "; index `{name}` remains rebuilt in the current format on shard(s) {rebuilt:?}"
                        ));
                    }
                    return Err(Error::ShardedUnsupported {
                        operation: "create_index".into(),
                        reason,
                    });
                }
            }
        }
        self.record_indexes()?;
        Ok(())
    }

    /// Drops an index from every shard. Returns whether it existed anywhere.
    ///
    /// A failed shard never turns into a plain success: the remaining shards
    /// are still processed (a drop cannot be rolled back) and the error names
    /// the failed shards so the operator can rerun the drop.
    pub fn drop_index(&self, name: &str) -> Result<bool> {
        let mut dropped = false;
        let mut failures = Vec::new();
        for shard in 0..self.stores.len() {
            let _scope = crate::progress::shard_scope(shard);
            if let Some(error) = index_injected_failure("drop_index", shard) {
                failures.push(format!("shard {shard}: {error}"));
                continue;
            }
            match self.collection(shard)?.drop_index(name) {
                Ok(existed) => dropped |= existed,
                Err(error) => failures.push(format!("shard {shard}: {error}")),
            }
        }
        if dropped {
            self.record_indexes()?;
        }
        if !failures.is_empty() {
            return Err(Error::ShardedUnsupported {
                operation: "drop_index".into(),
                reason: format!(
                    "partial failure on {}; rerun drop_index to finish",
                    failures.join("; ")
                ),
            });
        }
        Ok(dropped)
    }

    /// Lists indexes on each physical shard in shard-id order. Unlike
    /// [`Self::list_indexes`], this does not intersect the shard lists, so an
    /// index build that is present on only some shards is visible.
    pub fn list_indexes_by_shard(&self) -> Result<Vec<Vec<(String, bool)>>> {
        INDEX_STATUS_FALLBACK_CALLS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        (0..self.stores.len())
            .map(|shard| self.collection(shard)?.list_indexes())
            .collect()
    }

    /// Per-shard index metadata from the catalog, in shard-id order.
    ///
    /// This is the constant-time `index_status` source. Catalogs written
    /// before the field existed have no recorded list; such a catalog reports
    /// an empty list until the next create/drop index publishes it.
    pub fn index_status(&self) -> Vec<Vec<(String, bool)>> {
        let indexes = read_catalog(&self.root)
            .ok()
            .and_then(|catalog| catalog.indexes)
            .or_else(|| self.catalog.indexes.clone());
        indexes.unwrap_or_else(|| vec![Vec::new(); self.shard_count()])
    }

    /// Full index description per shard, with drift detected instead of
    /// intersected away.
    ///
    /// `index_status()` returns only `(name, unique)`. This returns every
    /// definition (fields, sparse, partial predicate, include, geo, format),
    /// the O(1) entry count per index, the shard document count, and an
    /// explicit `drift` block naming each index that is missing on some shards
    /// or whose definition differs between shards. Drift is reported, not
    /// hidden, and the query path keeps refusing a partially present index.
    pub fn describe_collection(&self) -> Result<Value> {
        let shard_count = self.shard_count();
        let mut shards = Vec::with_capacity(shard_count);
        let mut presence: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        let mut definitions: BTreeMap<String, Vec<(usize, Value)>> = BTreeMap::new();
        for shard in 0..shard_count {
            let collection = self.collection(shard)?;
            let defs = collection.list_index_defs()?;
            let entries = collection.index_entry_counts()?;
            let documents = Self::shard_document_count(collection)?;
            let mut indexes = Vec::with_capacity(defs.len());
            for def in &defs {
                let name = def.name();
                presence.entry(name.clone()).or_default().push(shard);
                let encoded = serde_json::to_value(def)?;
                definitions
                    .entry(name.clone())
                    .or_default()
                    .push((shard, encoded.clone()));
                let count = entries
                    .iter()
                    .find(|(entry_name, _)| entry_name == &name)
                    .map(|(_, count)| *count)
                    .unwrap_or(0);
                indexes.push(json!({
                    "name": name,
                    "fields": def.effective_fields(),
                    "unique": def.unique,
                    "sparse": def.sparse,
                    "partial_filter_expression": def.partial_filter_expression,
                    "include": def.include,
                    "geo": def.geo,
                    "format": def.format,
                    "entries": count,
                }));
            }
            shards.push(json!({
                "shard": shard,
                "documents": documents,
                "indexes": indexes,
            }));
        }

        let mut drift = Vec::new();
        for (name, present) in &presence {
            if present.len() != shard_count {
                let missing: Vec<usize> = (0..shard_count)
                    .filter(|shard| !present.contains(shard))
                    .collect();
                drift.push(json!({
                    "kind": "missing",
                    "index": name,
                    "present_on": present,
                    "missing_from": missing,
                }));
            }
            if let Some(per_shard) = definitions.get(name) {
                let mut distinct: Vec<Value> = Vec::new();
                for (_, def) in per_shard {
                    if !distinct.contains(def) {
                        distinct.push(def.clone());
                    }
                }
                if distinct.len() > 1 {
                    drift.push(json!({
                        "kind": "definition_mismatch",
                        "index": name,
                        "shards": per_shard.iter().map(|(shard, _)| *shard).collect::<Vec<_>>(),
                        "definitions": distinct,
                    }));
                }
            }
        }
        let union: Vec<String> = presence.keys().cloned().collect();
        Ok(json!({
            "name": self.name(),
            "version": self.catalog_version(),
            "shards": shard_count,
            "shard_key": self.catalog().key,
            "state": self.catalog().state.as_str(),
            "documents": shards.iter().filter_map(|shard| shard["documents"].as_u64()).sum::<u64>(),
            "indexes": shards,
            "union": union,
            "drift": {
                "detected": !drift.is_empty(),
                "entries": drift,
            },
        }))
    }

    fn shard_document_count(collection: &crate::Collection<'_>) -> Result<u64> {
        if let Some(stats) = collection.columnar_stats()? {
            return Ok(stats.rows);
        }
        if let Some(stats) = collection.timeseries_stats()? {
            return Ok(stats.rows);
        }
        Ok(collection.count(&json!({}))? as u64)
    }

    /// Per-shard find plan plus a global covering verdict.
    ///
    /// The local `explain` already reports the access path, chosen index,
    /// bounds and whether the projection is served from the index value. This
    /// fans that out and aggregates it, so a sharded plan cannot claim
    /// coverage that one shard does not provide.
    pub fn explain_find(&self, query: &FindQuery) -> Result<Value> {
        let targeted = if self.catalog.is_native_timeseries() {
            None
        } else {
            direct_id(&query.filter).map(|id| self.shard_for(&id))
        };
        let shards: Vec<usize> = match targeted {
            Some(shard) => vec![shard],
            None => (0..self.shard_count()).collect(),
        };
        let mut per_shard = Vec::with_capacity(shards.len());
        let mut covering = !shards.is_empty();
        let mut index_fields: Vec<Vec<String>> = Vec::new();
        let mut access_paths: Vec<String> = Vec::new();
        for shard in shards {
            let plan = self.collection(shard)?.explain(query)?;
            if plan.get("covering").and_then(Value::as_bool) != Some(true) {
                covering = false;
            }
            if let Some(path) = plan.get("access_path").and_then(Value::as_str) {
                if !access_paths.iter().any(|seen| seen == path) {
                    access_paths.push(path.to_string());
                }
            }
            if let Some(fields) = plan
                .get("index")
                .and_then(|index| index.get("fields"))
                .and_then(Value::as_array)
            {
                let fields: Vec<String> = fields
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect();
                if !fields.is_empty() && !index_fields.contains(&fields) {
                    index_fields.push(fields);
                }
            }
            per_shard.push(json!({"shard": shard, "plan": plan}));
        }
        let (routing_mode, reason, merge) = match targeted {
            Some(_) => (
                "shard-key",
                "the filter pins the shard key `_id`, so only the owning shard is read",
                "single-shard",
            ),
            None => (
                "scatter",
                "the filter does not pin the shard key `_id`, so every shard must be asked and the coordinator merges the pages",
                if query.sort.is_empty() {
                    "scatter-gather"
                } else {
                    "global-sort-merge"
                },
            ),
        };
        let mut result = json!({
            "sharded": true,
            "kind": "find",
            "plan": if targeted.is_some() { "targeted" } else { "scatter" },
            "shards": self.shard_count(),
            "targeted_shards": targeted.map(|shard| vec![shard]).unwrap_or_default(),
            "shard_key": self.catalog().key,
            "routing": {
                "mode": routing_mode,
                "reason": reason,
            },
            "merge": merge,
            "pushdown": [{"$match": query.filter.clone()}],
            "pushdown_reason": if targeted.is_some() {
                "`_id` equality is a routing predicate"
            } else {
                "only the filter is pushed to shards; global order/skip/limit stay in the coordinator"
            },
            "filter": query.filter,
            "sort": query.sort,
            "skip": query.skip,
            "limit": query.limit,
            "access_paths": access_paths,
            "indexes": index_fields,
            "covering": covering,
            "per_shard": per_shard,
        });
        // A single probed shard (targeted route or a one-shard catalog) speaks
        // the single-store plan shape too: clients read `access_path`,
        // `index`, `candidates`, … from the top level. Copy any fields the
        // wrapper did not set from that shard's own plan. The `if let` on
        // `as_object_mut` already covers a non-object result.
        let single_plan = result
            .get("per_shard")
            .and_then(Value::as_array)
            .filter(|rows| rows.len() == 1)
            .and_then(|rows| rows[0].get("plan"))
            .cloned();
        if let (Some(object), Some(plan)) = (result.as_object_mut(), single_plan) {
            if let Some(plan_object) = plan.as_object() {
                for (key, value) in plan_object {
                    object.entry(key.clone()).or_insert_with(|| value.clone());
                }
            }
        }
        Ok(result)
    }

    /// Per-shard search index inventory, including indexes that exist on only
    /// some shards. This is the observability surface for partial fan-out.
    ///
    /// `missing` and `in_sync` are computed against the union of the index
    /// names across shards, so a failed create/drop is visible instead of being
    /// hidden by the shard that happens to answer first.
    pub fn search_index_status(&self) -> Result<Vec<Value>> {
        let mut inventory = Vec::with_capacity(self.collections.len());
        for collection in &self.collections {
            let vector = collection
                .list_vector_indexes()?
                .into_iter()
                .map(|def| {
                    json!({"field": def.field, "dims": def.dims, "metric": def.metric.as_str()})
                })
                .collect::<Vec<_>>();
            inventory.push(json!({
                "text": collection.list_text_indexes()?,
                "fuzzy": collection.list_fuzzy_indexes()?,
                "vector": vector,
            }));
        }
        let union_names = |key: &str| -> Vec<String> {
            let mut names: Vec<String> = Vec::new();
            for shard in &inventory {
                if key == "vector" {
                    for row in shard[key].as_array().into_iter().flatten() {
                        let name = row["field"].as_str().unwrap_or_default().to_string();
                        if !names.contains(&name) {
                            names.push(name);
                        }
                    }
                } else {
                    for row in shard[key].as_array().into_iter().flatten() {
                        let name = row.as_str().unwrap_or_default().to_string();
                        if !names.contains(&name) {
                            names.push(name);
                        }
                    }
                }
            }
            names.sort();
            names
        };
        let vector_name = |row: &Value| row["field"].as_str().unwrap_or_default().to_string();
        let text_union = union_names("text");
        let fuzzy_union = union_names("fuzzy");
        let vector_union = union_names("vector");
        let mut out = Vec::with_capacity(self.collections.len());
        for (shard, indexes) in inventory.into_iter().enumerate() {
            let text_present: Vec<String> = indexes["text"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|row| row.as_str().unwrap_or_default().to_string())
                .collect();
            let fuzzy_present: Vec<String> = indexes["fuzzy"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|row| row.as_str().unwrap_or_default().to_string())
                .collect();
            let vector_present: Vec<String> = indexes["vector"]
                .as_array()
                .into_iter()
                .flatten()
                .map(vector_name)
                .collect();
            let text_missing: Vec<&String> = text_union
                .iter()
                .filter(|name| !text_present.contains(name))
                .collect();
            let fuzzy_missing: Vec<&String> = fuzzy_union
                .iter()
                .filter(|name| !fuzzy_present.contains(name))
                .collect();
            let vector_missing: Vec<&String> = vector_union
                .iter()
                .filter(|name| !vector_present.contains(name))
                .collect();
            out.push(json!({
                "shard": shard,
                "text": indexes["text"],
                "fuzzy": indexes["fuzzy"],
                "vector": indexes["vector"],
                "missing": {
                    "text": text_missing,
                    "fuzzy": fuzzy_missing,
                    "vector": vector_missing,
                },
                "in_sync": text_missing.is_empty()
                    && fuzzy_missing.is_empty()
                    && vector_missing.is_empty(),
            }));
        }
        Ok(out)
    }

    /// Full index definitions common to every shard, in shard-0 order.
    ///
    /// Same intersection rule as [`Self::list_indexes`], but keeps the key
    /// directions and options the Mongo wire `listIndexes`/`dropIndexes`
    /// replies need. An index that exists on only some shards is visible
    /// through [`Self::list_indexes_by_shard`], not here.
    pub fn index_defs(&self) -> Result<Vec<crate::index::IndexDef>> {
        let mut common: Option<Vec<crate::index::IndexDef>> = None;
        for shard in 0..self.stores.len() {
            let defs = self.collection(shard)?.list_index_defs()?;
            common = Some(match common {
                None => defs,
                Some(existing) => existing
                    .into_iter()
                    .filter(|def| {
                        defs.iter()
                            .any(|other| other.name() == def.name() && other.unique == def.unique)
                    })
                    .collect(),
            });
        }
        Ok(common.unwrap_or_default())
    }

    /// Lists indexes present on every shard, as `(name, unique)`.
    pub fn list_indexes(&self) -> Result<Vec<(String, bool)>> {
        let mut common: Option<Vec<(String, bool)>> = None;
        for shard in 0..self.stores.len() {
            let indexes = self.collection(shard)?.list_indexes()?;
            common = Some(match common {
                None => indexes,
                Some(mut existing) => {
                    existing.retain(|(name, unique)| {
                        indexes
                            .iter()
                            .any(|(other, other_unique)| other == name && other_unique == unique)
                    });
                    existing
                }
            });
        }
        Ok(common.unwrap_or_default())
    }

    pub fn find(&self, query: &FindQuery) -> Result<Vec<Value>> {
        // A native time-series `_id` is synthetic and does not determine the
        // shard; scan every shard instead of reading the wrong one.
        if !self.catalog.is_native_timeseries() {
            if let Some(id) = direct_id(&query.filter) {
                let shard = self.shard_for(&id);
                return self.observe_shard(shard, || self.collection(shard)?.find(query));
            }
        }
        // `skip` is global. Each shard must return a prefix of its own local
        // ordering, never apply the global skip itself. Otherwise the offset
        // would be applied twice: once by every shard and once after the merge.
        let per_shard_limit = query.limit.map(|limit| query.skip.saturating_add(limit));
        // `$near` is an ordering, not a `sort` the merge layer understands.
        // Each shard returns its own nearest rows, so the coordinator has to
        // re-sort by distance before applying the global skip/limit.
        if query.sort.is_empty() {
            if let Some((field, near)) = crate::geo::extract_near(&query.filter) {
                let mut hits: Vec<(f64, Value)> = Vec::new();
                for shard in 0..self.stores.len() {
                    crate::memory::check("sharded_find_near")?;
                    let mut local = query.clone();
                    local.skip = 0;
                    local.limit = per_shard_limit;
                    let part =
                        self.observe_shard(shard, || self.collection(shard)?.find(&local))?;
                    for doc in part {
                        let distance = crate::geo::field_distance(&doc, &field, near.center)
                            .unwrap_or(f64::INFINITY);
                        hits.push((distance, doc));
                    }
                    crate::memory::check_estimate(
                        "sharded_find_near",
                        (hits.len() as u64).saturating_mul(4096),
                    )?;
                }
                hits.sort_by(|left, right| {
                    left.0
                        .total_cmp(&right.0)
                        .then_with(|| compare_id_values(left.1.get("_id"), right.1.get("_id")))
                });
                let mut rows: Vec<Value> = hits
                    .into_iter()
                    .skip(query.skip)
                    .map(|(_, doc)| doc)
                    .collect();
                if let Some(limit) = query.limit {
                    rows.truncate(limit);
                }
                return Ok(rows);
            }
        }
        if !query.sort.is_empty() {
            let mut local = query.clone();
            local.skip = 0;
            local.limit = per_shard_limit;
            // Each shard has its own LMDB environment and read transaction.
            // Fan out in parallel; the coordinator only merges the bounded
            // per-shard pages.
            let parts = std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(self.collections.len());
                for (shard, collection) in self.collections.iter().enumerate() {
                    let availability = self.ensure_shard_available(shard).err();
                    let query = &local;
                    handles.push(scope.spawn(move || -> Result<Vec<Value>> {
                        if let Some(error) = availability {
                            return Err(error);
                        }
                        crate::memory::check("sharded_find_sort")?;
                        collection.find(query)
                    }));
                }
                handles
                    .into_iter()
                    .map(|handle| {
                        handle.join().unwrap_or_else(|_| {
                            Err(Error::Query("sharded find worker panicked".into()))
                        })
                    })
                    .collect::<Vec<_>>()
            });
            let mut shard_rows = Vec::with_capacity(parts.len());
            for part in parts {
                let mut rows = part?;
                if rows.len() > 1 {
                    rows.sort_by(|left, right| {
                        crate::collection::compare_docs(left, right, &query.sort)
                    });
                }
                crate::memory::check_estimate(
                    "sharded_find_sort",
                    (rows.len() as u64).saturating_mul(256),
                )?;
                shard_rows.push(rows);
            }
            return merge_sorted_shards(shard_rows, &query.sort, query.skip, query.limit);
        }
        let mut rows = Vec::new();
        for shard in 0..self.stores.len() {
            crate::memory::check("sharded_find")?;
            let mut local = query.clone();
            local.skip = 0;
            local.limit = per_shard_limit;
            let part = self.observe_shard(shard, || self.collection(shard)?.find(&local))?;
            rows.extend(part);
            crate::memory::check_estimate(
                "sharded_find",
                (rows.len() as u64).saturating_mul(4096),
            )?;
            if let Some(limit) = per_shard_limit {
                if rows.len() >= limit {
                    break;
                }
            }
        }
        let skip = query.skip.min(rows.len());
        rows.drain(..skip);
        if let Some(limit) = query.limit {
            rows.truncate(limit);
        }
        Ok(rows)
    }

    /// Streams a scatter-gather result. Sorted/hinted queries fall back to the
    /// bounded `find` path because global ordering requires buffering.
    pub fn find_stream<F>(&self, query: &FindQuery, mut emit: F) -> Result<()>
    where
        F: FnMut(Value) -> Result<()>,
    {
        if !self.catalog.is_native_timeseries() {
            if let Some(id) = direct_id(&query.filter) {
                return self
                    .collection(self.shard_for(&id))?
                    .find_stream(query, emit);
            }
        }
        if !query.sort.is_empty()
            || query.hint.is_some()
            || crate::geo::extract_near(&query.filter).is_some()
        {
            for doc in self.find(query)? {
                emit(doc)?;
            }
            return Ok(());
        }
        let global_limit = query.limit.unwrap_or(usize::MAX);
        // Streaming does not materialize the result, so the per-shard
        // materialization budget must not truncate an unbounded stream.
        let per_shard_limit = query.skip.saturating_add(global_limit);
        let mut skipped = 0usize;
        let mut emitted = 0usize;
        for shard in 0..self.stores.len() {
            crate::memory::check("sharded_find")?;
            if emitted >= global_limit {
                break;
            }
            let mut local = query.clone();
            local.skip = 0;
            local.limit = Some(per_shard_limit);
            let mut stop = false;
            self.collection(shard)?.find_stream(&local, |doc| {
                if stop {
                    return Ok(());
                }
                if skipped < query.skip {
                    skipped += 1;
                    return Ok(());
                }
                if emitted >= global_limit {
                    stop = true;
                    return Ok(());
                }
                emit(doc)?;
                emitted += 1;
                Ok(())
            })?;
        }
        Ok(())
    }

    /// Aggregates a logical collection.
    ///
    /// Only mergeable plans are supported: `$match`, an optional single
    /// `$group`, then global `$sort`/`$skip`/`$limit`. Without `$group` the
    /// pipeline is translated to the normal bounded `find` path. Group results
    /// are merged per shard; a non-mergeable stage fails with a typed error
    /// instead of being silently evaluated on one shard only.
    /// Starts or observes all shard-local group sidecars for `spec`.
    pub fn start_group_sidecar(
        &self,
        spec: &Value,
    ) -> Result<Vec<crate::columnar::GroupSidecarStatus>> {
        self.collections
            .iter()
            .map(|collection| {
                crate::columnar::start_group_sidecar(collection.env(), collection.name(), spec)
            })
            .collect()
    }

    /// Builds an unfiltered group sidecar for `group` on every shard.
    pub fn build_group_sidecar(&self, group: &Value) -> Result<usize> {
        let mut total = 0usize;
        for collection in &self.collections {
            total += crate::columnar::build_group_projection_with_progress(
                collection.env(),
                collection.name(),
                group,
                |_, _| {},
            )?;
        }
        Ok(total)
    }

    /// Builds a filtered group sidecar for `group` and `filter` on every
    /// shard. The build is synchronous; callers should report the elapsed
    /// build time separately from query read time.
    pub fn build_filtered_group_sidecar(&self, group: &Value, filter: &Value) -> Result<usize> {
        let mut total = 0usize;
        for collection in &self.collections {
            total += crate::columnar::build_filtered_group_projection_with_progress(
                collection.env(),
                collection.name(),
                group,
                filter,
                |_, _| {},
            )?;
        }
        Ok(total)
    }

    /// Progress for every shard-local group sidecar for `spec`.
    pub fn group_sidecar_status(
        &self,
        spec: &Value,
    ) -> Vec<Option<crate::columnar::GroupSidecarStatus>> {
        self.collections
            .iter()
            .map(|collection| {
                crate::columnar::group_sidecar_status(collection.env(), collection.name(), spec)
            })
            .collect()
    }

    /// Stable sharded plan for an aggregation pipeline. Execution uses the
    /// same routing predicate (leading `_id` match) and the same stage limits.
    pub fn explain_aggregate(&self, pipeline: &[Value]) -> Result<Value> {
        let ids = if !self.catalog.is_native_timeseries() {
            pipeline
                .first()
                .and_then(|stage| stage.get("$match"))
                .and_then(filter_ids)
        } else {
            None
        };
        let targeted_shards: Vec<usize> = match &ids {
            Some(ids) => ids
                .iter()
                .map(|id| self.shard_for(id))
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect(),
            None => Vec::new(),
        };
        let stages: Vec<String> = pipeline
            .iter()
            .filter_map(|stage| stage.as_object()?.keys().next().cloned())
            .collect();
        let pushdown = pipeline
            .iter()
            .take_while(|stage| {
                stage.as_object().is_some_and(|object| {
                    object.keys().next().is_some_and(|name| {
                        matches!(
                            name.as_str(),
                            "$match" | "$project" | "$addFields" | "$set" | "$unset"
                        )
                    })
                })
            })
            .count();
        let merge = if crate::aggregate::write_stage_spec(pipeline)?.is_some() {
            "write-coordinator"
        } else if stages
            .iter()
            .any(|stage| stage == "$lookup" || stage == "$unionWith" || stage == "$graphLookup")
        {
            "coordinator-join"
        } else if stages.iter().any(|stage| stage == "$group") {
            "shard-partial-merge"
        } else if ids.is_some() {
            // Routing already bounds the read to the owning shard(s); sorting
            // the routed result does not become a global merge.
            if targeted_shards.len() == 1 {
                "single-shard"
            } else {
                "targeted-scatter"
            }
        } else if stages.iter().any(|stage| stage == "$sort") {
            "global-sort-merge"
        } else {
            "scatter-gather"
        };
        let rows = self.stats().map(|stats| stats.rows).unwrap_or(0);
        let estimated_documents = ids.as_ref().map_or(rows, |ids| ids.len() as u64);
        let estimate_basis = if ids.is_some() {
            "requested_ids"
        } else {
            "collection_rows_upper_bound"
        };
        let join = pipeline.iter().find_map(|stage| {
            if let Some(spec) = stage.get("$lookup") {
                let object = spec.as_object();
                return Some(json!({
                    "type": "lookup",
                    "mode": if object.is_some_and(|object| object.contains_key("pipeline") || object.contains_key("let")) {
                        "declined-pipeline"
                    } else {
                        "equality"
                    },
                    "from": object.and_then(|object| object.get("from")).cloned(),
                    "local_field": object.and_then(|object| object.get("localField")).cloned(),
                    "foreign_field": object.and_then(|object| object.get("foreignField")).cloned(),
                    "as": object.and_then(|object| object.get("as")).cloned(),
                    "build_side": "foreign",
                    "max_documents": crate::aggregate::max_docs(),
                }));
            }
            if let Some(spec) = stage.get("$unionWith") {
                let (from, has_pipeline) = match spec {
                    Value::String(from) => (Some(from.clone()), false),
                    Value::Object(object) => (
                        object.get("coll").and_then(Value::as_str).map(str::to_string),
                        object.contains_key("pipeline"),
                    ),
                    _ => (None, false),
                };
                return Some(json!({
                    "type": "union_with",
                    "mode": if has_pipeline { "collection-pipeline" } else { "append" },
                    "from": from,
                    "dedup": false,
                    "max_documents": crate::aggregate::max_docs(),
                }));
            }
            if let Some(spec) = stage.get("$graphLookup") {
                return Some(json!({
                    "type": "graph_lookup",
                    "mode": "bfs",
                    "from": spec.get("from").cloned(),
                    "connect_from_field": spec.get("connectFromField").cloned(),
                    "connect_to_field": spec.get("connectToField").cloned(),
                    "max_depth": spec.get("maxDepth").cloned(),
                    "depth_field": spec.get("depthField").cloned(),
                    "max_documents": crate::aggregate::max_docs(),
                }));
            }
            None
        });
        Ok(json!({
            "sharded": true,
            "kind": "aggregate",
            "plan": if ids.is_some() { "targeted" } else { "scatter" },
            "shards": self.shard_count(),
            "targeted_shards": targeted_shards,
            "shard_key": self.catalog().key,
            "routing": {
                "mode": if ids.is_some() { "shard-key" } else { "scatter" },
                "reason": if ids.is_some() {
                    "the leading `$match` pins the shard key `_id`, so only the owning shard(s) are read"
                } else {
                    "the leading `$match` does not pin the shard key `_id`, so every shard is read and the coordinator merges partial results"
                },
            },
            "stages": stages,
            "pushdown": pipeline[..pushdown].to_vec(),
            "pushdown_reason": if pushdown == 0 {
                "the first stage is not document-local, so nothing can be pushed below the coordinator"
            } else if ids.is_some() {
                "document-local prefix is evaluated on the routed shard"
            } else {
                "document-local prefix is evaluated on every shard; ordering/grouping/limits merge in the coordinator"
            },
            "merge": merge,
            "join": join,
            "estimates": {
                "documents": estimated_documents,
                "basis": estimate_basis,
            },
            "limits": {
                "max_docs": crate::aggregate::max_docs(),
                "max_find_docs": crate::collection::max_find_docs(),
            }
        }))
    }

    pub fn aggregate(&self, pipeline: &[Value]) -> Result<Vec<Value>> {
        crate::aggregate::validate_pipeline(pipeline)?;
        if let Some(stage) = pipeline.first().and_then(Value::as_object) {
            if let Some(spec) = stage.get("$search") {
                return self.aggregate_search_stage(spec, &pipeline[1..]);
            }
            if let Some(spec) = stage.get("$vectorSearch") {
                return self.aggregate_vector_search_stage(spec, &pipeline[1..]);
            }
            if let Some(spec) = stage.get("$searchMeta") {
                return self.aggregate_search_meta_stage(spec, &pipeline[1..]);
            }
        }
        if let Some(spec) = crate::aggregate::write_stage_spec(pipeline)? {
            return self.aggregate_write(pipeline, spec);
        }
        // A leading `$match` on `_id` (single value or `$in`) is a routing
        // predicate: every matching document lives on one shard. Run the
        // whole pipeline on just those shards instead of probing all shards.
        // This also avoids the columnar group-sidecar guard for a point
        // lookup, because no scan is involved.
        if !self.catalog.is_native_timeseries() {
            if let Some(ids) = pipeline
                .first()
                .and_then(|stage| stage.get("$match"))
                .and_then(filter_ids)
            {
                return self.aggregate_routed(&ids, pipeline);
            }
        }
        // `$count` is mergeable by summing shard counts and needs no group
        // sidecar. Keep it exact for the common `[$match?, $count]` shape.
        if let Some(field) = pipeline
            .last()
            .and_then(|stage| stage.get("$count"))
            .and_then(Value::as_str)
            .filter(|_| pipeline.len() <= 2)
        {
            let filter = pipeline
                .first()
                .and_then(|stage| stage.get("$match"))
                .cloned()
                .unwrap_or_else(|| json!({}));
            if pipeline.len() == 1
                || pipeline
                    .first()
                    .is_some_and(|stage| stage.get("$match").is_some())
            {
                let count = self.count(&filter)?;
                if count == 0 {
                    return Ok(Vec::new());
                }
                return Ok(vec![json!({field: count})]);
            }
        }
        if pipeline_requires_stream_plan(pipeline) {
            // The six blocking stages in T40 (`$bucket`, `$bucketAuto`,
            // `$facet`, `$sample`, `$setWindowFields`, `$unwind`) plus the
            // document-local `$marketSession` have streaming plans. Stages that
            // still need global reordering or an external collection
            // (`$densify`, `$fill`, `$timeBucketGapfill`, `$lookup`,
            // `$unionWith`, `$graphLookup`) return `None` from the streaming
            // driver and take this measured bounded fallback instead of a
            // silent full scan.
            return match self.aggregate_stream(pipeline)? {
                Some(rows) => Ok(rows),
                None => self.aggregate_global(pipeline),
            };
        }
        let mut filter = json!({});
        let mut projection = None;
        let mut group = None;
        let mut sort = Vec::new();
        let mut skip = 0usize;
        let mut limit = None;
        let mut index = 0usize;
        while index < pipeline.len() {
            let stage = pipeline[index]
                .as_object()
                .ok_or_else(|| Error::Query("aggregation stage must be an object".into()))?;
            if stage.len() != 1 {
                return Err(Error::Query(
                    "aggregation stage must contain exactly one operator".into(),
                ));
            }
            let (name, value) = stage.iter().next().expect("one stage");
            match name.as_str() {
                "$match" => filter = value.clone(),
                "$project" if group.is_none() => projection = Some(value.clone()),
                "$group" if group.is_none() => group = Some(value.clone()),
                "$sort" => {
                    let object = value
                        .as_object()
                        .ok_or_else(|| Error::Query("$sort must be an object".into()))?;
                    sort = object
                        .iter()
                        .map(|(field, direction)| {
                            let direction = direction.as_i64().unwrap_or(1);
                            (field.clone(), direction as i32)
                        })
                        .collect();
                }
                "$skip" => {
                    skip = value.as_u64().unwrap_or(0) as usize;
                }
                "$limit" => {
                    limit = Some(value.as_u64().unwrap_or(0) as usize);
                }
                other => {
                    return Err(Error::ShardedUnsupported {
                        operation: other.to_string(),
                        reason: "stage is not mergeable across shards".into(),
                    })
                }
            }
            index += 1;
        }

        if group.is_some()
            && std::env::var("NONODB_AGGREGATE_ALLOW_SCAN").ok().as_deref() != Some("1")
        {
            let group_at = pipeline
                .iter()
                .position(|stage| stage.get("$group").is_some())
                .unwrap_or(pipeline.len());
            for stage in &pipeline[..group_at] {
                if stage.get("$match").is_none() {
                    return Err(Error::GroupSidecarNotMaterialized(format!(
                        "prefix stage `{}` cannot be served by the materialized sidecar; move it after `$group`, remove it, or set NONODB_AGGREGATE_ALLOW_SCAN=1 for an explicit general scan",
                        stage
                            .as_object()
                            .and_then(|object| object.keys().next())
                            .map(String::as_str)
                            .unwrap_or("?")
                    )));
                }
            }
        }
        if let Some(group) = group {
            if !sort.is_empty() {
                // A sort before the merge would need a global order; sorting
                // the final merged groups is equivalent only when it is after
                // the group. The loop above records it but we apply it after.
            }
            return self.aggregate_grouped(&filter, &group, &sort, skip, limit);
        }

        let mut query = FindQuery {
            filter,
            projection: None,
            sort,
            skip,
            limit,
            ..Default::default()
        };
        if let Some(projection) = projection {
            if find_projection_compatible(&projection) {
                query.projection = Some(projection);
            } else {
                // `find` only includes/excludes stored fields. A computed
                // `$project` (arithmetic, CASE, string functions, `$size` on a
                // literal, …) must run through the aggregate projector, or it
                // would silently produce documents with only `_id` and skip
                // its argument validation.
                let docs = self.find(&query)?;
                let host = ShardedAggregateHost { collection: self };
                return crate::aggregate::run_with_host(
                    docs,
                    &[json!({ "$project": projection })],
                    crate::aggregate::max_docs(),
                    Some(&host),
                );
            }
        }
        self.find(&query)
    }

    fn aggregate_write(
        &self,
        pipeline: &[Value],
        spec: crate::aggregate::AggregateWriteSpec,
    ) -> Result<Vec<Value>> {
        if spec.database.is_some() {
            return Err(Error::ShardedUnsupported {
                operation: "$out/$merge".into(),
                reason: "cross-database sharded writes are not supported".into(),
            });
        }
        let target = if spec.target == self.name() {
            None
        } else {
            Some(ShardedCollection::open(self.database_root(), &spec.target)?)
        };
        let target = target.as_ref().unwrap_or(self);
        let source = &pipeline[..pipeline.len() - 1];
        let incoming = self.aggregate(source)?;
        target.apply_write(&spec, &incoming)
    }

    fn restore_doc(&self, old: &Value) -> Result<()> {
        let id = old
            .get("_id")
            .and_then(crate::id::key_from_value)
            .ok_or_else(|| Error::Query("restored document lacks `_id`".into()))?;
        let mut set = old.as_object().cloned().unwrap_or_default();
        set.remove("_id");
        self.collection(self.shard_for(&id))?.update_opts(
            &id_filter(&id),
            &json!({"$set": set}),
            false,
            true,
        )?;
        Ok(())
    }

    fn replace_doc(&self, old: &Value, new: &Value) -> Result<()> {
        let id = new
            .get("_id")
            .and_then(crate::id::key_from_value)
            .ok_or_else(|| Error::Query("$out/$merge replacement lacks `_id`".into()))?;
        let old_object = old.as_object().cloned().unwrap_or_default();
        let new_object = new.as_object().cloned().unwrap_or_default();
        let mut set = new_object.clone();
        set.remove("_id");
        let mut unset = Map::new();
        for field in old_object
            .keys()
            .filter(|field| *field != "_id" && !new_object.contains_key(*field))
        {
            unset.insert(field.clone(), Value::String(String::new()));
        }
        let mut update = Map::new();
        update.insert("$set".into(), Value::Object(set));
        if !unset.is_empty() {
            update.insert("$unset".into(), Value::Object(unset));
        }
        self.update(&id_filter(&id), &Value::Object(update), false)?;
        Ok(())
    }

    fn apply_write(
        &self,
        spec: &crate::aggregate::AggregateWriteSpec,
        incoming: &[Value],
    ) -> Result<Vec<Value>> {
        use crate::aggregate::{AggregateWriteKind, MergeWhenMatched, MergeWhenNotMatched};
        let mut inserted_ids: Vec<String> = Vec::new();
        let mut modified: Vec<(String, Value)> = Vec::new();
        let mut deleted: Vec<(String, Value)> = Vec::new();
        let rollback = |target: &Self,
                        inserted: &[String],
                        modified: &[(String, Value)],
                        deleted: &[(String, Value)]|
         -> Result<()> {
            for id in inserted.iter().rev() {
                target.delete(&id_filter(id), false)?;
            }
            for (id, old) in modified.iter().rev() {
                match target.find_by_key(id)? {
                    Some(current) => target.replace_doc(&current, old)?,
                    None => target.restore_doc(old)?,
                }
            }
            for (_id, old) in deleted.iter().rev() {
                target.restore_doc(old)?;
            }
            Ok(())
        };
        let result: Result<Vec<Value>> = (|| match spec.kind {
            AggregateWriteKind::Out => {
                let current = self.find(&FindQuery::default())?;
                let current_by_id: BTreeMap<String, Value> = current
                    .into_iter()
                    .filter_map(|doc| {
                        let id = doc.get("_id").and_then(crate::id::key_from_value)?;
                        Some((id, doc))
                    })
                    .collect();
                let mut incoming_ids = std::collections::HashSet::new();
                for doc in incoming {
                    let id = doc
                        .get("_id")
                        .and_then(crate::id::key_from_value)
                        .ok_or_else(|| Error::Query("$out result lacks `_id`".into()))?;
                    incoming_ids.insert(id.clone());
                    if let Some(old) = current_by_id.get(&id) {
                        self.replace_doc(old, doc)?;
                        modified.push((id, old.clone()));
                    } else {
                        self.insert_one(doc.clone())?;
                        inserted_ids.push(id);
                    }
                }
                let fail_after_deletes = std::env::var("NONODB_SHARD_OUT_FAIL_AFTER_DELETES")
                    .ok()
                    .and_then(|value| value.parse::<usize>().ok());
                let mut deleted_count = 0usize;
                for id in current_by_id.keys() {
                    if !incoming_ids.contains(id) {
                        let old = current_by_id
                            .get(id)
                            .cloned()
                            .ok_or_else(|| Error::Query("$out stale row vanished".into()))?;
                        self.delete(&id_filter(id), false)?;
                        deleted.push((id.clone(), old));
                        deleted_count += 1;
                        if fail_after_deletes == Some(deleted_count) {
                            return Err(Error::Query(
                                "test failpoint: $out failed after stale deletion".into(),
                            ));
                        }
                    }
                }
                Ok(vec![
                    json!({"target": spec.target, "inserted": incoming.len()}),
                ])
            }
            AggregateWriteKind::Merge => {
                let mut matched = 0usize;
                let mut changed = 0usize;
                let mut inserted = 0usize;
                let mut skipped = 0usize;
                for doc in incoming {
                    let filter = merge_filter(doc, &spec.on)?;
                    let existing = self.find(&FindQuery {
                        filter: filter.clone(),
                        limit: Some(1),
                        ..Default::default()
                    })?;
                    if let Some(old) = existing.first() {
                        matched += 1;
                        match &spec.when_matched {
                            MergeWhenMatched::KeepExisting => skipped += 1,
                            MergeWhenMatched::Fail => {
                                return Err(Error::Query(
                                    "$merge whenMatched=fail matched an existing document".into(),
                                ))
                            }
                            MergeWhenMatched::Replace => {
                                self.replace_doc(old, doc)?;
                                let old_id = old
                                    .get("_id")
                                    .and_then(crate::id::key_from_value)
                                    .unwrap_or_default();
                                modified.push((old_id, old.clone()));
                                changed += 1;
                            }
                            MergeWhenMatched::Merge => {
                                let mut set = doc.as_object().cloned().unwrap_or_default();
                                set.remove("_id");
                                self.update(&filter, &json!({"$set": set}), false)?;
                                let old_id = old
                                    .get("_id")
                                    .and_then(crate::id::key_from_value)
                                    .unwrap_or_default();
                                modified.push((old_id, old.clone()));
                                changed += 1;
                            }
                            MergeWhenMatched::Pipeline(stages) => {
                                let mut vars = std::collections::BTreeMap::new();
                                for (name, expression) in &spec.let_vars {
                                    vars.insert(
                                        name.clone(),
                                        crate::aggregate::eval_expression(doc, expression, &vars)?,
                                    );
                                }
                                vars.insert("new".into(), doc.clone());
                                let mut out = crate::aggregate::run_with_vars(
                                    vec![old.clone()],
                                    stages,
                                    1,
                                    &vars,
                                )?;
                                if out.len() != 1 {
                                    return Err(Error::Query(
                                        "$merge whenMatched pipeline must produce exactly one document"
                                            .into(),
                                    ));
                                }
                                let mut replacement = out.pop().expect("checked length");
                                let Some(replacement_object) = replacement.as_object_mut() else {
                                    return Err(Error::Query(
                                        "$merge whenMatched pipeline must produce an object".into(),
                                    ));
                                };
                                let old_id = old
                                    .get("_id")
                                    .and_then(crate::id::key_from_value)
                                    .ok_or_else(|| {
                                        Error::Query("existing document lacks `_id`".into())
                                    })?;
                                let new_id = replacement_object
                                    .get("_id")
                                    .and_then(crate::id::key_from_value);
                                if new_id.as_deref().is_some_and(|id| id != old_id) {
                                    return Err(Error::Query(
                                        "$merge cannot change an existing document `_id`".into(),
                                    ));
                                }
                                if new_id.is_none() {
                                    replacement_object
                                        .insert("_id".into(), crate::id::value_from_key(&old_id));
                                }
                                self.replace_doc(old, &replacement)?;
                                modified.push((old_id, old.clone()));
                                changed += 1;
                            }
                        }
                    } else {
                        match spec.when_not_matched {
                            MergeWhenNotMatched::Insert => {
                                self.insert_one(doc.clone())?;
                                inserted_ids.push(
                                    doc.get("_id")
                                        .and_then(crate::id::key_from_value)
                                        .unwrap_or_default(),
                                );
                                inserted += 1;
                            }
                            MergeWhenNotMatched::Discard => skipped += 1,
                            MergeWhenNotMatched::Fail => {
                                return Err(Error::Query(
                                    "$merge whenNotMatched=fail found no match".into(),
                                ))
                            }
                        }
                    }
                }
                Ok(vec![json!({
                    "target": spec.target,
                    "matched": matched,
                    "modified": changed,
                    "inserted": inserted,
                    "skipped": skipped,
                })])
            }
        })();
        if result.is_err() {
            rollback(self, &inserted_ids, &modified, &deleted)?;
        }
        result
    }

    /// Bounded k-way `_id` merge over per-shard keyset pages.
    /// This preserves the global `_id` order that `aggregate_global` obtains
    /// by sorting the full vector, but keeps at most one page per shard in
    /// memory instead of every input document.
    fn aggregate_stream(&self, pipeline: &[Value]) -> Result<Option<Vec<Value>>> {
        // Leading `$match` stages are routing/filter predicates: evaluating
        // them at the shard cursor is equivalent and avoids re-reading fields
        // that a terminal `$facet` projection may drop.
        let mut matches = Vec::new();
        let mut start = 0usize;
        while let Some(matched) = pipeline.get(start).and_then(|stage| stage.get("$match")) {
            matches.push(matched.clone());
            start += 1;
        }
        let filter = match matches.len() {
            0 => json!({}),
            1 => matches.pop().expect("one filter"),
            _ => json!({"$and": matches}),
        };
        let stream_pipeline = &pipeline[start..];
        // The local planner projects the input of a *terminal* `$facet` to the
        // fields its branches reference. That projection is observable in
        // branch output (a raw branch row only contains the projected fields),
        // so mirror it for exact parity. Other pushdown projections only feed
        // accumulators and do not change the result rows.
        let projection = if stream_pipeline.len() == 1 {
            stream_pipeline[0]
                .get("$facet")
                .and_then(crate::aggregate::referenced_fields_projection)
        } else {
            None
        };
        let mut factory = || -> Result<Box<dyn crate::aggregate::RowCursor + '_>> {
            Ok(Box::new(ShardPageCursor::new(
                self,
                filter.clone(),
                projection.clone(),
            )?))
        };
        let host = ShardedAggregateHost { collection: self };
        crate::aggregate::run_stream_pipeline(
            &mut factory,
            stream_pipeline,
            crate::aggregate::max_docs(),
            Some(&host),
        )
    }

    /// Explicit full-input fallback for stages without a bounded streaming
    /// plan. It is instrumented (`SHARDED_AGG_GLOBAL_FALLBACKS` and
    /// `SHARDED_AGG_MATERIALIZED_DOCS`) and checks the memory budget
    /// incrementally, so callers can prove the streaming stages never reach
    /// it instead of guessing from wall-clock or RSS.
    fn aggregate_global(&self, pipeline: &[Value]) -> Result<Vec<Value>> {
        SHARDED_AGG_GLOBAL_FALLBACKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut docs = Vec::new();
        for collection in &self.collections {
            collection.find_stream(&FindQuery::default(), |doc| {
                docs.push(doc);
                if docs.len() % 256 == 0 {
                    crate::memory::check_estimate(
                        "sharded_aggregate_global",
                        (256u64).saturating_mul(4096),
                    )?;
                }
                Ok(())
            })?;
        }
        SHARDED_AGG_MATERIALIZED_DOCS.fetch_add(docs.len(), std::sync::atomic::Ordering::Relaxed);
        // The local key-value collection exposes documents in _id order.
        // Sorting here gives the global fallback the same deterministic input
        // order, so random-free stages compare byte-for-byte with the local
        // reference.
        docs.sort_by(|left, right| compare_id_values(left.get("_id"), right.get("_id")));
        let host = ShardedAggregateHost { collection: self };
        crate::aggregate::run_with_host(docs, pipeline, crate::aggregate::max_docs(), Some(&host))
    }

    fn aggregate_search_stage(&self, spec: &Value, tail: &[Value]) -> Result<Vec<Value>> {
        // `$search` has no `skip` of its own, so depth comes from a leading
        // `$skip`/`$limit` in the tail. Fetching only the old hard 1000 rows
        // silently dropped rows of a deep `$skip` page.
        let depth = search_tail_depth(tail)?;
        let mut rows = Vec::new();
        for mut docs in self.fan_out_index("$search", |collection| {
            let rtxn = collection.env().read_txn()?;
            let docs = crate::search_compat::search_stage_in(collection, &rtxn, spec, depth)?;
            rtxn.commit()?;
            Ok(docs)
        })? {
            rows.append(&mut docs);
        }
        rows.sort_by(|left, right| {
            let a = left.get("_score").and_then(Value::as_f64).unwrap_or(0.0);
            let b = right.get("_score").and_then(Value::as_f64).unwrap_or(0.0);
            b.partial_cmp(&a)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| search_row_id(left).cmp(&search_row_id(right)))
        });
        let mut seen = HashSet::new();
        rows.retain(|row| seen.insert(search_row_id(row)));
        rows.truncate(depth);
        if tail.is_empty() {
            return Ok(rows);
        }
        let host = ShardedAggregateHost { collection: self };
        crate::aggregate::run_with_host(rows, tail, crate::aggregate::max_docs(), Some(&host))
    }

    fn aggregate_vector_search_stage(&self, spec: &Value, tail: &[Value]) -> Result<Vec<Value>> {
        let mut rows = Vec::new();
        for mut docs in self.fan_out_index("$vectorSearch", |collection| {
            let rtxn = collection.env().read_txn()?;
            let docs = crate::search_compat::vector_search_stage_in(collection, &rtxn, spec)?;
            rtxn.commit()?;
            Ok(docs)
        })? {
            rows.append(&mut docs);
        }
        rows.sort_by(|left, right| {
            let a = left
                .get("_distance")
                .and_then(Value::as_f64)
                .unwrap_or(f64::MAX);
            let b = right
                .get("_distance")
                .and_then(Value::as_f64)
                .unwrap_or(f64::MAX);
            a.partial_cmp(&b)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| {
                    left.get("_id")
                        .map(Value::to_string)
                        .unwrap_or_default()
                        .cmp(&right.get("_id").map(Value::to_string).unwrap_or_default())
                })
        });
        let mut seen = HashSet::new();
        rows.retain(|row| {
            seen.insert(
                row.get("_id")
                    .map(Value::to_string)
                    .unwrap_or_else(|| row.to_string()),
            )
        });
        let limit = spec
            .get("limit")
            .and_then(Value::as_u64)
            .unwrap_or(10)
            .clamp(1, 1000) as usize;
        rows.truncate(limit);
        if tail.is_empty() {
            return Ok(rows);
        }
        let host = ShardedAggregateHost { collection: self };
        crate::aggregate::run_with_host(rows, tail, crate::aggregate::max_docs(), Some(&host))
    }

    fn aggregate_search_meta_stage(&self, spec: &Value, tail: &[Value]) -> Result<Vec<Value>> {
        // Exact per-shard scan. The previous implementation counted documents
        // from a `limit(1000)` page per shard, so a >1000-match result was
        // undercounted and flagged `capped` with an empty `facets` object.
        let scans = self.fan_out_index("$searchMeta", |collection| {
            let rtxn = collection.env().read_txn()?;
            let scan = crate::search_compat::search_meta_scan_in(collection, &rtxn, spec)?;
            rtxn.commit()?;
            Ok(scan)
        })?;
        let mut merged = crate::search_compat::SearchMetaScan::default();
        for scan in scans {
            // `_id` routing is a pure function of the id, so shard match sets
            // are disjoint and the per-shard exact counts add up. This is
            // asserted by `sharded_search_meta_counts_every_match_exactly`.
            merged.merge(scan);
        }
        let value = merged.to_value();
        if tail.is_empty() {
            return Ok(vec![value]);
        }
        let host = ShardedAggregateHost { collection: self };
        crate::aggregate::run_with_host(
            vec![value],
            tail,
            crate::aggregate::max_docs(),
            Some(&host),
        )
    }

    fn aggregate_routed(&self, ids: &[String], pipeline: &[Value]) -> Result<Vec<Value>> {
        let mut by_shard: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        for id in ids {
            by_shard
                .entry(self.shard_for(id))
                .or_default()
                .push(id.clone());
        }
        let mut docs = Vec::new();
        for (shard, shard_ids) in by_shard {
            crate::memory::check("sharded_aggregate_routed")?;
            let collection = self.collection(shard)?;
            for id in shard_ids {
                // Exact `_id` lookups use the primary-key fast path; `$in`
                // would fall back to a shard scan for every routed id.
                let query = FindQuery {
                    filter: id_filter(&id),
                    limit: Some(1),
                    ..Default::default()
                };
                let mut rows = collection.find(&query)?;
                crate::memory::check_estimate(
                    "sharded_aggregate_routed",
                    (rows.len() as u64).saturating_mul(4096),
                )?;
                docs.append(&mut rows);
            }
        }
        let host = ShardedAggregateHost { collection: self };
        crate::aggregate::run_with_host(docs, pipeline, crate::aggregate::max_docs(), Some(&host))
    }

    fn aggregate_filtered_grouped(
        &self,
        filter: &Value,
        group: &Value,
        sort: &[(String, i32)],
        skip: usize,
        limit: Option<usize>,
    ) -> Result<Vec<Value>> {
        // Page each shard with the same `_id` keyset used by the native path.
        // `find` receives the group projection, so columnar reads can decode
        // only the required fields instead of materializing every document.
        const PAGE: usize = 65536;
        let projection = projection_for_group(group);
        let mut builder = crate::aggregate::GroupBuilder::new(group)?;
        let mut seen = 0usize;
        for shard in 0..self.stores.len() {
            let mut after: Option<Value> = None;
            loop {
                let rows =
                    self.find_id_page(shard, filter, after.as_ref(), PAGE, projection.as_ref())?;
                if rows.is_empty() {
                    break;
                }
                after = rows.last().and_then(|row| row.get("_id").cloned());
                for doc in rows {
                    builder.update(doc)?;
                    seen += 1;
                    if seen.is_multiple_of(4096) {
                        crate::memory::check("sharded_filtered_group")?;
                    }
                }
            }
        }
        let mut rows = builder.finish()?;
        if !sort.is_empty() {
            rows.sort_by(|left, right| crate::collection::compare_docs(left, right, sort));
        }
        let skip = skip.min(rows.len());
        rows.drain(..skip);
        if let Some(limit) = limit {
            rows.truncate(limit);
        }
        Ok(rows)
    }

    /// Executes a group whose accumulators have native partial state by
    /// feeding every shard through a k-way `_id` ordered stream. Only the
    /// accumulator state is retained, never a per-document envelope.
    fn aggregate_native_sidecar(
        &self,
        group: &Value,
        sort: &[(String, i32)],
        skip: usize,
        limit: Option<usize>,
    ) -> Result<Vec<Value>> {
        use crate::aggregate::{finish_native_state, merge_native_states, NativeGroupState};
        let field_specs = native_group_field_specs(group)?;
        let mut merged: BTreeMap<String, NativeGroupState> = BTreeMap::new();
        for collection in &self.collections {
            let Some(states) = crate::columnar::read_native_group_states(
                collection.env(),
                collection.name(),
                group,
            )?
            else {
                return Err(Error::GroupSidecarNotMaterialized(
                    "native group sidecar missing or unreadable".into(),
                ));
            };
            for state in states {
                let key = serde_json::to_string(&state.id)?;
                if let Some(existing) = merged.get_mut(&key) {
                    if existing.fields.len() != state.fields.len() {
                        return Err(Error::Query(
                            "native group sidecar field count mismatch".into(),
                        ));
                    }
                    for ((field, left), (right_field, right)) in
                        existing.fields.iter_mut().zip(state.fields)
                    {
                        if field != &right_field {
                            return Err(Error::Query("native group sidecar field mismatch".into()));
                        }
                        let (op, arg) = field_specs
                            .get(field)
                            .ok_or_else(|| Error::Query("native group field missing".into()))?;
                        merge_native_states(op, arg, left, right)?;
                    }
                } else {
                    merged.insert(key, state);
                }
            }
        }
        let mut rows = Vec::with_capacity(merged.len());
        for state in merged.into_values() {
            let mut row = Map::new();
            row.insert("_id".into(), state.id);
            for (field, value) in state.fields {
                let (op, arg) = field_specs
                    .get(&field)
                    .ok_or_else(|| Error::Query("native group field missing".into()))?;
                row.insert(field, finish_native_state(op, arg, value)?);
            }
            rows.push(Value::Object(row));
        }
        if !sort.is_empty() {
            rows.sort_by(|left, right| crate::collection::compare_docs(left, right, sort));
        }
        let skip = skip.min(rows.len());
        rows.drain(..skip);
        if let Some(limit) = limit {
            rows.truncate(limit);
        }
        Ok(rows)
    }

    fn aggregate_native_grouped(
        &self,
        filter: &Value,
        group: &Value,
        sort: &[(String, i32)],
        skip: usize,
        limit: Option<usize>,
    ) -> Result<Vec<Value>> {
        if crate::columnar::filter_is_empty(filter) {
            let mut ready = true;
            let mut missing = 0usize;
            for collection in &self.collections {
                if crate::columnar::collection_has_open_buckets_for_env(
                    collection.env(),
                    collection.name(),
                )? {
                    ready = false;
                    break;
                }
                if !crate::columnar::group_sidecar_ready(collection.env(), collection.name(), group)
                {
                    ready = false;
                    crate::columnar::start_group_sidecar(
                        collection.env(),
                        collection.name(),
                        group,
                    )?;
                    missing += 1;
                }
            }
            if !ready {
                if missing > 0 {
                    return Err(Error::GroupSidecarNotMaterialized(format!(
                        "for {missing} shard(s); native group sidecar build started; retry when ready, or use a filtered `$match` for the streaming fallback"
                    )));
                }
            } else {
                return self.aggregate_native_sidecar(group, sort, skip, limit);
            }
        }

        use std::collections::VecDeque;
        const PAGE: usize = 65536;

        let projection = projection_for_group(group);
        let mut builder = crate::aggregate::GroupBuilder::new(group)?;
        let mut cursors: Vec<(usize, Option<Value>, VecDeque<Value>, bool)> = Vec::new();
        for shard in 0..self.stores.len() {
            let rows = self.find_id_page(shard, filter, None, PAGE, projection.as_ref())?;
            let done = rows.is_empty();
            cursors.push((shard, None, VecDeque::from(rows), done));
        }
        let mut seen = 0usize;
        loop {
            let mut best: Option<usize> = None;
            for index in 0..cursors.len() {
                let Some(doc) = cursors[index].2.front() else {
                    continue;
                };
                if best.is_none_or(|current| {
                    compare_id_values(
                        doc.get("_id"),
                        cursors[current].2.front().and_then(|row| row.get("_id")),
                    )
                    .is_lt()
                }) {
                    best = Some(index);
                }
            }
            let Some(index) = best else { break };
            let doc = cursors[index]
                .2
                .pop_front()
                .expect("cursor was selected from a non-empty front");
            let id = doc.get("_id").cloned().unwrap_or(Value::Null);
            builder.update(doc)?;
            seen += 1;
            if seen.is_multiple_of(4096) {
                crate::memory::check("sharded_native_group")?;
            }
            if cursors[index].2.is_empty() && !cursors[index].3 {
                let rows =
                    self.find_id_page(index, filter, Some(&id), PAGE, projection.as_ref())?;
                if rows.is_empty() {
                    cursors[index].3 = true;
                } else {
                    cursors[index].2 = VecDeque::from(rows);
                    cursors[index].1 = Some(id);
                }
            }
        }
        let mut rows = builder.finish()?;
        if !sort.is_empty() {
            rows.sort_by(|left, right| crate::collection::compare_docs(left, right, sort));
        }
        let skip = skip.min(rows.len());
        rows.drain(..skip);
        if let Some(limit) = limit {
            rows.truncate(limit);
        }
        Ok(rows)
    }

    fn find_id_page(
        &self,
        shard: usize,
        filter: &Value,
        after: Option<&Value>,
        limit: usize,
        projection: Option<&Value>,
    ) -> Result<Vec<Value>> {
        let query_filter = match after {
            Some(after) => {
                let after = json!({"_id": {"$gt": after}});
                if crate::columnar::filter_is_empty(filter) {
                    after
                } else {
                    json!({"$and": [filter, after]})
                }
            }
            None => filter.clone(),
        };
        self.collection(shard)?.find_projected_page(&FindQuery {
            filter: query_filter,
            projection: projection.cloned(),
            sort: vec![("_id".to_string(), 1)],
            limit: Some(limit),
            ..Default::default()
        })
    }

    fn aggregate_grouped(
        &self,
        filter: &Value,
        group: &Value,
        sort: &[(String, i32)],
        skip: usize,
        limit: Option<usize>,
    ) -> Result<Vec<Value>> {
        let ops = group_accumulator_names(group)?;
        if !crate::columnar::filter_is_empty(filter) {
            let shards: Vec<(&heed::Env, &str)> = self
                .collections
                .iter()
                .map(|collection| (collection.env(), collection.name()))
                .collect();
            if let Some(mut rows) =
                crate::columnar::filtered_group_across_shards(&shards, group, filter)?
            {
                if !sort.is_empty() {
                    rows.sort_by(|left, right| crate::collection::compare_docs(left, right, sort));
                }
                let skip = skip.min(rows.len());
                rows.drain(..skip);
                if let Some(limit) = limit {
                    rows.truncate(limit);
                }
                return Ok(rows);
            }
        }
        if ops.iter().any(|op| is_native_group_accumulator(op)) {
            return self.aggregate_native_grouped(filter, group, sort, skip, limit);
        }
        if !crate::columnar::filter_is_empty(filter)
            && !self.collections.iter().all(|collection| {
                crate::columnar::filtered_group_sidecar_ready(
                    collection.env(),
                    collection.name(),
                    group,
                    filter,
                )
            })
        {
            return self.aggregate_filtered_grouped(filter, group, sort, skip, limit);
        }
        let (partial, plans) = build_group_plan(group)?;
        let has_generic = plans
            .iter()
            .any(|plan| matches!(plan.merge, GroupMerge::Generic { .. }));
        let mut partial_pipeline = Vec::new();
        if filter.as_object().is_some_and(|object| !object.is_empty()) {
            partial_pipeline.push(json!({"$match": filter}));
        }
        partial_pipeline.push(json!({"$group": partial}));

        if !has_generic
            && crate::columnar::filter_is_empty(filter)
            && std::env::var("NONODB_AGGREGATE_ALLOW_SCAN").ok().as_deref() != Some("1")
        {
            let mut missing = 0usize;
            let mut status = None;
            for collection in &self.collections {
                if crate::columnar::collection_has_open_rows_for_env(
                    collection.env(),
                    collection.name(),
                )? {
                    return Err(Error::GroupSidecarNotMaterialized(format!(
                        "collection `{}` has open/unsealed rows; seal them before the sidecar can serve `$group`, or set NONODB_AGGREGATE_ALLOW_SCAN=1 for an explicit general scan",
                        collection.name()
                    )));
                }
                let ready = crate::columnar::group_sidecar_ready(
                    collection.env(),
                    collection.name(),
                    &partial,
                );
                if !ready {
                    if status.is_none() {
                        status = Some(collection.store_id());
                    }
                    crate::columnar::start_group_sidecar(
                        collection.env(),
                        collection.name(),
                        &partial,
                    )?;
                    missing += 1;
                }
            }
            if missing > 0 {
                return Err(Error::GroupSidecarNotMaterialized(format!(
                    "for {missing} shard(s); background build started (first shard {}); retry when `group_sidecar_status` reports ready, or set NONODB_AGGREGATE_ALLOW_SCAN=1 for explicit general fallback",
                    status.unwrap_or(0)
                )));
            }
        }

        let mut merged: BTreeMap<String, Value> = BTreeMap::new();
        // Bound concurrency so several group scans cannot exhaust the shared
        // host memory budget. Four is a good default for an 8-core host; the
        // persistent collection handles remove the per-shard open cost.
        let width = std::env::var("SHARD_AGG_PARALLELISM")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(4)
            .min(self.collections.len());
        for batch in (0..self.collections.len()).step_by(width) {
            let end = (batch + width).min(self.collections.len());
            crate::memory::check("sharded_aggregate")?;
            let parts =
                std::thread::scope(|scope| {
                    let mut handles = Vec::with_capacity(end - batch);
                    for collection in &self.collections[batch..end] {
                        let pipeline = &partial_pipeline;
                        handles.push(scope.spawn(move || -> Result<Vec<Value>> {
                            collection.aggregate(pipeline)
                        }));
                    }
                    handles
                        .into_iter()
                        .map(|handle| {
                            handle.join().unwrap_or_else(|_| {
                                Err(Error::Query("sharded aggregate worker panicked".into()))
                            })
                        })
                        .collect::<Vec<_>>()
                });
            for part in parts {
                let rows = part?;
                crate::memory::check_estimate(
                    "sharded_aggregate",
                    (rows.len() as u64).saturating_mul(4096),
                )?;
                for row in rows {
                    let Some(object) = row.as_object() else {
                        return Err(Error::Query(
                            "group stage returned a non-object result".into(),
                        ));
                    };
                    let key = serde_json::to_string(object.get("_id").unwrap_or(&Value::Null))?;
                    if let Some(existing) = merged.get_mut(&key) {
                        merge_group_row(existing, object, &plans)?;
                    } else {
                        merged.insert(key, row);
                    }
                }
            }
        }
        let mut rows: Vec<Value> = merged.into_values().collect();
        for row in &mut rows {
            finalize_group_row(row, &plans)?;
        }
        if !sort.is_empty() {
            rows.sort_by(|left, right| crate::collection::compare_docs(left, right, sort));
        }
        let skip = skip.min(rows.len());
        rows.drain(..skip);
        if let Some(limit) = limit {
            rows.truncate(limit);
        }
        Ok(rows)
    }

    pub fn update(&self, filter: &Value, update: &Value, multi: bool) -> Result<usize> {
        if self.catalog.is_native_timeseries() && filter_id(filter).is_some() {
            return Err(Error::ShardedUnsupported {
                operation: "update".into(),
                reason: "timeseries_id_not_routable: a time-series `_id` is synthetic, so an `_id` update cannot target one shard; update by another filter (use `multi: true` only when the filter does not pin `_id`; per-shard, not atomic)"
                    .into(),
            });
        }
        if let Some(id) = filter_id(filter) {
            let shard = self.shard_for(&id);
            let store = &self.stores[shard];
            let mut wtxn = store.write_txn()?;
            let collection = store.collection_in(&mut wtxn, &self.catalog.collection)?;
            let capture_events = collection.events_enabled_in(&wtxn)?.is_some();
            let before = if capture_events || self.replication.is_some() {
                self.document_after(&collection, &wtxn, &id)?
            } else {
                None
            };
            let modified = collection.update_txn(&mut wtxn, filter, update, multi)?;
            if modified > 0 {
                let after = self.document_after(&collection, &wtxn, &id)?;
                if capture_events {
                    collection.append_change_event_as(
                        &mut wtxn,
                        &self.catalog.name,
                        "update",
                        &id,
                        before.as_ref(),
                        after.as_ref(),
                    )?;
                }
                let change =
                    self.replicated_change(&collection, &wtxn, "update", &id, before, after)?;
                self.append_changes(store, &mut wtxn, vec![change])?;
            }
            wtxn.commit()?;
            return Ok(modified);
        }
        if !multi {
            if self.catalog.shard_count() == 1 {
                let first = self.find(&FindQuery {
                    filter: filter.clone(),
                    projection: None,
                    sort: Vec::new(),
                    skip: 0,
                    limit: Some(1),
                    comment: None,
                    max_time_ms: None,
                    hint: None,
                })?;
                return match first.first().and_then(|doc| doc.get("_id").cloned()) {
                    Some(id) => self.update(&json!({"_id": id}), update, false),
                    None => Ok(0),
                };
            }
            return Err(Error::ShardedUnsupported {
                operation: "update".into(),
                reason: "without exact `_id` touches multiple shards (multi=false)".into(),
            });
        }
        // One instant per multi-write: resolve `$currentDate` once here and
        // carry the literal to every shard. Per-shard resolution would store a
        // different timestamp on every shard of the same logical write.
        let frozen = crate::query::updater::freeze_current_date(update)?;
        let update = frozen.as_ref().unwrap_or(update);
        let mut total = 0usize;
        let mut committed_shards = Vec::new();
        let mut written = Vec::new();
        let mut failed_shards = Vec::new();
        let mut first_error = None;
        for (shard, store) in self.stores.iter().enumerate() {
            if shard_write_failpoint(shard) == Some(ShardWriteFailure::BeforeCommit) {
                let error = Error::Query(format!(
                    "injected update failure before commit on shard {shard} (test failpoint)"
                ));
                if first_error.is_none() {
                    first_error = Some(error);
                }
                failed_shards.push(ShardFailure::new(
                    shard as u32,
                    "invalid_query",
                    "injected update failure before commit (test failpoint)",
                ));
                continue;
            }
            let result = (|| -> Result<usize> {
                let mut wtxn = store.write_txn()?;
                let collection = store.collection_in(&mut wtxn, &self.catalog.collection)?;
                let capture_events = collection.events_enabled_in(&wtxn)?.is_some();
                let before_docs = if capture_events || self.replication.is_some() {
                    collection.find_stored_in(
                        &wtxn,
                        &FindQuery {
                            filter: filter.clone(),
                            projection: None,
                            sort: Vec::new(),
                            skip: 0,
                            limit: None,
                            comment: None,
                            max_time_ms: None,
                            hint: None,
                        },
                    )?
                } else {
                    Vec::new()
                };
                let changed = collection.update_txn(&mut wtxn, filter, update, true)?;
                if changed > 0 {
                    let mut changes = Vec::new();
                    for before in &before_docs {
                        let Some(id) = before.get("_id").and_then(crate::id::key_from_value) else {
                            continue;
                        };
                        let after = collection.find_one_in(&wtxn, &id_filter(&id), None)?;
                        if capture_events {
                            collection.append_change_event_as(
                                &mut wtxn,
                                &self.catalog.name,
                                "update",
                                &id,
                                Some(before),
                                after.as_ref(),
                            )?;
                        }
                        if self.replication.is_some() {
                            let ttl_at = if after.is_some() {
                                collection.ttl_expiry_in(&wtxn, &id)?
                            } else {
                                None
                            };
                            let mut change = crate::shard_replication::document_change(
                                &self.catalog.collection,
                                "update",
                                &id,
                                Some(before.clone()),
                                after,
                            );
                            change.ttl_at = ttl_at;
                            changes.push(change);
                        }
                    }
                    self.append_changes(store, &mut wtxn, changes)?;
                }
                wtxn.commit()?;
                Ok(changed)
            })();
            match result.map_err(|error| self.shard_storage_error(shard, error)) {
                Ok(changed) => {
                    if shard_write_failpoint(shard) == Some(ShardWriteFailure::AfterCommit) {
                        if first_error.is_none() {
                            first_error = Some(Error::Query(format!(
                                "injected update failure after commit on shard {shard} (test failpoint)"
                            )));
                        }
                        failed_shards.push(ShardFailure::new(
                            shard as u32,
                            "invalid_query",
                            "injected update failure after commit (test failpoint)",
                        ));
                        continue;
                    }
                    total = total.saturating_add(changed);
                    committed_shards.push(shard as u32);
                    written.push(crate::error::ShardWritten::rows(
                        shard as u32,
                        changed as u64,
                    ));
                }
                Err(error) => {
                    let code = error.code().to_string();
                    let message = error.to_string();
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    failed_shards.push(ShardFailure::new(shard as u32, code, message));
                }
            }
        }
        if !failed_shards.is_empty() {
            if committed_shards.is_empty() {
                return Err(first_error.unwrap_or_else(|| {
                    Error::Query("shard update failed without a committed shard".into())
                }));
            }
            return Err(Error::PartialCommit(Box::new(PartialCommitDetails {
                operation: "update".into(),
                catalog_version: self.catalog.version,
                committed_shards,
                written,
                failed_shards,
                retry_safe: false,
                retry_hint:
                    "retry is not idempotent for a non-$set update; inspect committed shards first"
                        .into(),
            })));
        }
        Ok(total)
    }

    /// Update with an explicit upsert/array-filter contract.
    ///
    /// An exact `_id` routes the whole operation to one shard, so an upsert
    /// there is the ordinary one-shard upsert and cannot create a second
    /// copy on another shard. An upsert without an exact `_id` generates a
    /// string UUID (or uses the explicit `default_id`) first and routes to
    /// that id's shard, matching the core/HTTP contract.
    pub fn update_with_options(
        &self,
        filter: &Value,
        update: &Value,
        multi: bool,
        upsert: bool,
        array_filters: &[Value],
    ) -> Result<crate::UpdateOutcome> {
        self.update_with_options_with_id(filter, update, multi, upsert, array_filters, None)
    }

    /// Like [`Self::update_with_options`], but uses `default_id` for an upsert
    /// without an exact `_id`. The MongoDB wire frontend passes an ObjectId.
    pub fn update_with_options_with_id(
        &self,
        filter: &Value,
        update: &Value,
        multi: bool,
        upsert: bool,
        array_filters: &[Value],
        default_id: Option<&Value>,
    ) -> Result<crate::UpdateOutcome> {
        if let Some(id) = filter_id(filter) {
            if self.catalog.is_native_timeseries() {
                return Err(Error::ShardedUnsupported {
                    operation: "update".into(),
                    reason: "timeseries_id_not_routable: a time-series `_id` is synthetic, so an `_id` update cannot target one shard; update by another filter (use `multi: true` only when the filter does not pin `_id`; per-shard, not atomic)"
                        .into(),
                });
            }
            let default_value = crate::id::value_from_key(&id);
            return self.update_routed_with_id(
                &id,
                filter,
                update,
                multi,
                upsert,
                array_filters,
                Some(&default_value),
            );
        }
        if upsert {
            if self.catalog.is_native_timeseries() {
                return Err(Error::ShardedUnsupported {
                    operation: "update".into(),
                    reason: "a native time-series upsert without an exact `_id` cannot be routed by the synthetic id"
                        .into(),
                });
            }
            if filter.get("_id").is_some() {
                return Err(Error::InvalidId);
            }
            let value = default_id
                .cloned()
                .unwrap_or_else(|| Value::String(uuid::Uuid::new_v4().to_string()));
            let id = crate::id::key_from_value(&value).ok_or(Error::InvalidId)?;
            return self.update_routed_with_id(
                &id,
                filter,
                update,
                multi,
                upsert,
                array_filters,
                Some(&value),
            );
        }
        let modified = self.update(filter, update, multi)?;
        Ok(crate::UpdateOutcome {
            matched: modified,
            modified,
            upserted_id: None,
            moved: Vec::new(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn update_routed_with_id(
        &self,
        id: &str,
        filter: &Value,
        update: &Value,
        multi: bool,
        upsert: bool,
        array_filters: &[Value],
        default_id: Option<&Value>,
    ) -> Result<crate::UpdateOutcome> {
        let shard = self.shard_for(id);
        let store = &self.stores[shard];
        let mut wtxn = store.write_txn()?;
        let collection = store.collection_in(&mut wtxn, &self.catalog.collection)?;
        let capture_events = collection.events_enabled_in(&wtxn)?.is_some();
        let before = if capture_events || self.replication.is_some() {
            self.document_after(&collection, &wtxn, id)?
        } else {
            None
        };
        let outcome = collection.update_opts_txn_filtered_with_id(
            &mut wtxn,
            filter,
            update,
            multi,
            upsert,
            array_filters,
            default_id,
        )?;
        let change_id = outcome
            .upserted_id
            .as_ref()
            .and_then(crate::id::key_from_value)
            .unwrap_or_else(|| id.to_string());
        if outcome.matched > 0 || outcome.modified > 0 || outcome.upserted_id.is_some() {
            let after = self.document_after(&collection, &wtxn, &change_id)?;
            let op = if before.is_none() && after.is_some() {
                "insert"
            } else if after.is_none() {
                "delete"
            } else {
                "update"
            };
            if capture_events {
                collection.append_change_event_as(
                    &mut wtxn,
                    &self.catalog.name,
                    op,
                    &change_id,
                    before.as_ref(),
                    after.as_ref(),
                )?;
            }
            let change =
                self.replicated_change(&collection, &wtxn, op, &change_id, before, after)?;
            self.append_changes(store, &mut wtxn, vec![change])?;
        }
        wtxn.commit()?;
        Ok(outcome)
    }

    pub fn delete(&self, filter: &Value, multi: bool) -> Result<usize> {
        if self.catalog.is_native_timeseries() && filter_id(filter).is_some() {
            return Err(Error::ShardedUnsupported {
                operation: "delete".into(),
                reason: "timeseries_id_not_routable: a time-series `_id` is synthetic, so an `_id` delete cannot target one shard; delete by another filter (use `multi: true` only when the filter does not pin `_id`; per-shard, not atomic)"
                    .into(),
            });
        }
        if let Some(id) = filter_id(filter) {
            let shard = self.shard_for(&id);
            let store = &self.stores[shard];
            let mut wtxn = store.write_txn()?;
            let collection = store.collection_in(&mut wtxn, &self.catalog.collection)?;
            let capture_events = collection.events_enabled_in(&wtxn)?.is_some();
            let before = if capture_events || self.replication.is_some() {
                self.document_after(&collection, &wtxn, &id)?
            } else {
                None
            };
            let deleted = collection.delete_txn(&mut wtxn, filter, multi)?;
            if deleted > 0 {
                if capture_events {
                    collection.append_change_event_as(
                        &mut wtxn,
                        &self.catalog.name,
                        "delete",
                        &id,
                        before.as_ref(),
                        None,
                    )?;
                }
                self.append_changes(
                    store,
                    &mut wtxn,
                    vec![crate::shard_replication::document_change(
                        &self.catalog.collection,
                        "delete",
                        &id,
                        before,
                        None,
                    )],
                )?;
            }
            wtxn.commit()?;
            return Ok(deleted);
        }
        if !multi {
            // One-shard catalogs keep the full single-store contract: a
            // `multi=false` delete removes the first match only, which is
            // well-defined when there is only one physical store.
            if self.catalog.shard_count() == 1 {
                let first = self.find(&FindQuery {
                    filter: filter.clone(),
                    projection: None,
                    sort: Vec::new(),
                    skip: 0,
                    limit: Some(1),
                    comment: None,
                    max_time_ms: None,
                    hint: None,
                })?;
                return match first.first().and_then(|doc| doc.get("_id").cloned()) {
                    Some(id) => self.delete(&json!({"_id": id}), false),
                    None => Ok(0),
                };
            }
            return Err(Error::ShardedUnsupported {
                operation: "delete".into(),
                reason: "without exact `_id` touches multiple shards (multi=false)".into(),
            });
        }
        let mut total = 0usize;
        let mut committed_shards = Vec::new();
        let mut written = Vec::new();
        let mut failed_shards = Vec::new();
        let mut first_error = None;
        for (shard, store) in self.stores.iter().enumerate() {
            if shard_write_failpoint(shard) == Some(ShardWriteFailure::BeforeCommit) {
                let error = Error::Query(format!(
                    "injected delete failure before commit on shard {shard} (test failpoint)"
                ));
                if first_error.is_none() {
                    first_error = Some(error);
                }
                failed_shards.push(ShardFailure::new(
                    shard as u32,
                    "invalid_query",
                    "injected delete failure before commit (test failpoint)",
                ));
                continue;
            }
            let result = (|| -> Result<usize> {
                let mut wtxn = store.write_txn()?;
                let collection = store.collection_in(&mut wtxn, &self.catalog.collection)?;
                let capture_events = collection.events_enabled_in(&wtxn)?.is_some();
                let before_docs = if capture_events || self.replication.is_some() {
                    collection.find_stored_in(
                        &wtxn,
                        &FindQuery {
                            filter: filter.clone(),
                            projection: None,
                            sort: Vec::new(),
                            skip: 0,
                            limit: None,
                            comment: None,
                            max_time_ms: None,
                            hint: None,
                        },
                    )?
                } else {
                    Vec::new()
                };
                let deleted = collection.delete_txn(&mut wtxn, filter, true)?;
                if deleted > 0 {
                    let mut changes = Vec::new();
                    for before in &before_docs {
                        let Some(id) = before.get("_id").and_then(crate::id::key_from_value) else {
                            continue;
                        };
                        if capture_events {
                            collection.append_change_event_as(
                                &mut wtxn,
                                &self.catalog.name,
                                "delete",
                                &id,
                                Some(before),
                                None,
                            )?;
                        }
                        if self.replication.is_some() {
                            changes.push(crate::shard_replication::document_change(
                                &self.catalog.collection,
                                "delete",
                                &id,
                                Some(before.clone()),
                                None,
                            ));
                        }
                    }
                    self.append_changes(store, &mut wtxn, changes)?;
                }
                wtxn.commit()?;
                Ok(deleted)
            })();
            match result.map_err(|error| self.shard_storage_error(shard, error)) {
                Ok(deleted) => {
                    if shard_write_failpoint(shard) == Some(ShardWriteFailure::AfterCommit) {
                        if first_error.is_none() {
                            first_error = Some(Error::Query(format!(
                                "injected delete failure after commit on shard {shard} (test failpoint)"
                            )));
                        }
                        failed_shards.push(ShardFailure::new(
                            shard as u32,
                            "invalid_query",
                            "injected delete failure after commit (test failpoint)",
                        ));
                        continue;
                    }
                    total = total.saturating_add(deleted);
                    committed_shards.push(shard as u32);
                    written.push(crate::error::ShardWritten::rows(
                        shard as u32,
                        deleted as u64,
                    ));
                }
                Err(error) => {
                    let code = error.code().to_string();
                    let message = error.to_string();
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    failed_shards.push(ShardFailure::new(shard as u32, code, message));
                }
            }
        }
        if !failed_shards.is_empty() {
            if committed_shards.is_empty() {
                return Err(first_error.unwrap_or_else(|| {
                    Error::Query("shard delete failed without a committed shard".into())
                }));
            }
            return Err(Error::PartialCommit(Box::new(PartialCommitDetails {
                operation: "delete".into(),
                catalog_version: self.catalog.version,
                committed_shards,
                written,
                failed_shards,
                retry_safe: true,
                retry_hint: "safe to retry: committed shards no longer match the filter".into(),
            })));
        }
        Ok(total)
    }

    /// Runs one index mutation/read on every shard and reports a typed partial
    /// failure that names the failed shard indexes instead of returning success
    /// for the shards that happened to work.
    fn fan_out_index<T>(
        &self,
        operation: &str,
        mut action: impl FnMut(&crate::Collection<'static>) -> Result<T>,
    ) -> Result<Vec<T>> {
        let mut values = Vec::with_capacity(self.collections.len());
        let mut failures: Vec<(usize, crate::Error)> = Vec::new();
        for (shard, collection) in self.collections.iter().enumerate() {
            let _scope = crate::progress::shard_scope(shard);
            if let Some(error) = index_injected_failure(operation, shard) {
                failures.push((shard, error));
                continue;
            }
            match action(collection) {
                Ok(value) => values.push(value),
                Err(error) => failures.push((shard, error)),
            }
        }
        if !failures.is_empty() {
            // When every shard rejects the request with the same query-level
            // error (for example `no text index`), the logical collection has
            // no such index at all. Return that query error directly so a
            // sharded read uses the same code as the single collection instead
            // of a misleading partial-failure wrapper.
            if failures.len() == self.collections.len()
                && self.collections.len() > 1
                && failures
                    .iter()
                    .all(|(_, error)| matches!(error, crate::Error::Query(_)))
            {
                return Err(failures.into_iter().next().expect("one failure").1);
            }
            let reasons: Vec<String> = failures
                .iter()
                .map(|(shard, error)| format!("shard {shard}: {error}"))
                .collect();
            return Err(shard_partial_failure(operation, &reasons));
        }
        Ok(values)
    }

    /// Creates one index kind on every shard that does not already have it.
    ///
    /// Shards that already carried the index before this call are never rolled
    /// back. If a later shard fails, copies created by this call are removed
    /// with `rollback`; a rollback failure is reported instead of pretending
    /// the shards are consistent again.
    fn fan_out_index_create(
        &self,
        operation: &str,
        present: impl Fn(&crate::Collection<'static>) -> Result<bool>,
        create: impl Fn(&crate::Collection<'static>) -> Result<()>,
        rollback: impl Fn(&crate::Collection<'static>) -> Result<bool>,
    ) -> Result<()> {
        let mut already = Vec::with_capacity(self.collections.len());
        for (shard, collection) in self.collections.iter().enumerate() {
            let _scope = crate::progress::shard_scope(shard);
            match present(collection) {
                Ok(exists) => already.push(exists),
                Err(error) => {
                    return Err(shard_partial_failure(
                        operation,
                        &[format!("shard {shard}: {error}")],
                    ))
                }
            }
        }
        let mut created = Vec::new();
        for (shard, exists) in already.iter().enumerate() {
            if *exists {
                continue;
            }
            let _scope = crate::progress::shard_scope(shard);
            let outcome = match index_injected_failure(operation, shard) {
                Some(error) => Err(error),
                None => create(&self.collections[shard]),
            };
            match outcome {
                Ok(()) => created.push(shard),
                Err(error) => {
                    let mut rollback_failures = Vec::new();
                    for &done in &created {
                        let _scope = crate::progress::shard_scope(done);
                        match rollback(&self.collections[done]) {
                            Ok(_) => {}
                            Err(rollback_error) => {
                                rollback_failures.push(format!("shard {done}: {rollback_error}"))
                            }
                        }
                    }
                    let mut reason = format!("partial failure on shard {shard}: {error}");
                    if !created.is_empty() {
                        if rollback_failures.is_empty() {
                            reason.push_str(&format!(
                                "; rolled back copies created by this call on shard(s) {created:?}"
                            ));
                        } else {
                            reason.push_str(&format!(
                                "; rollback failed on {}",
                                rollback_failures.join("; ")
                            ));
                        }
                    }
                    return Err(Error::ShardedUnsupported {
                        operation: operation.into(),
                        reason,
                    });
                }
            }
        }
        Ok(())
    }

    pub fn create_text_index(&self, field: &str) -> Result<()> {
        self.fan_out_index_create(
            "create_text_index",
            |collection| {
                Ok(collection
                    .list_text_indexes()?
                    .iter()
                    .any(|name| name == field))
            },
            |collection| collection.create_text_index(field),
            |collection| collection.drop_text_index(field),
        )
    }

    pub fn drop_text_index(&self, field: &str) -> Result<bool> {
        let dropped = self.fan_out_index("drop_text_index", |collection| {
            collection.drop_text_index(field)
        })?;
        Ok(dropped.into_iter().any(|value| value))
    }

    pub fn list_text_indexes(&self) -> Result<Vec<String>> {
        let mut names: Vec<String> = Vec::new();
        for collection in &self.collections {
            for name in collection.list_text_indexes()? {
                if !names.contains(&name) {
                    names.push(name);
                }
            }
        }
        names.sort();
        Ok(names)
    }

    pub fn create_fuzzy_index(&self, field: &str) -> Result<()> {
        self.fan_out_index_create(
            "create_fuzzy_index",
            |collection| {
                Ok(collection
                    .list_fuzzy_indexes()?
                    .iter()
                    .any(|name| name == field))
            },
            |collection| collection.create_fuzzy_index(field),
            |collection| collection.drop_fuzzy_index(field),
        )
    }

    pub fn drop_fuzzy_index(&self, field: &str) -> Result<bool> {
        let dropped = self.fan_out_index("drop_fuzzy_index", |collection| {
            collection.drop_fuzzy_index(field)
        })?;
        Ok(dropped.into_iter().any(|value| value))
    }

    pub fn list_fuzzy_indexes(&self) -> Result<Vec<String>> {
        let mut names: Vec<String> = Vec::new();
        for collection in &self.collections {
            for name in collection.list_fuzzy_indexes()? {
                if !names.contains(&name) {
                    names.push(name);
                }
            }
        }
        names.sort();
        Ok(names)
    }

    pub fn create_vector_index(
        &self,
        field: &str,
        dims: usize,
        metric: VectorMetric,
    ) -> Result<()> {
        self.fan_out_index_create(
            "create_vector_index",
            |collection| {
                Ok(collection
                    .list_vector_indexes()?
                    .iter()
                    .any(|def| def.field == field))
            },
            |collection| collection.create_vector_index(field, dims, metric),
            |collection| collection.drop_vector_index(field),
        )
    }

    pub fn drop_vector_index(&self, field: &str) -> Result<bool> {
        let dropped = self.fan_out_index("drop_vector_index", |collection| {
            collection.drop_vector_index(field)
        })?;
        Ok(dropped.into_iter().any(|value| value))
    }

    pub fn list_vector_indexes(&self) -> Result<Vec<VectorDef>> {
        let mut defs: Vec<VectorDef> = Vec::new();
        for collection in &self.collections {
            for def in collection.list_vector_indexes()? {
                if !defs.iter().any(|existing| existing.field == def.field) {
                    defs.push(def);
                }
            }
        }
        defs.sort_by(|left, right| left.field.cmp(&right.field));
        Ok(defs)
    }

    pub fn create_search_index(&self, def: &SearchIndexDef) -> Result<()> {
        let kind = def.kind;
        let name = def.name.clone();
        self.fan_out_index_create(
            "create_search_index",
            |collection| has_search_index(collection, kind, &name),
            |collection| collection.create_search_index(def),
            |collection| collection.drop_search_index(kind, &name),
        )
    }

    /// Drops one search index from every shard. A shard failure is reported
    /// with the failed shard ids; the drop already applied on other shards is
    /// left in place and a rerun finishes the job.
    pub fn drop_search_index(&self, kind: SearchKind, name: &str) -> Result<bool> {
        let dropped = self.fan_out_index("drop_search_index", |collection| {
            collection.drop_search_index(kind, name)
        })?;
        Ok(dropped.into_iter().any(|value| value))
    }

    pub fn search(
        &self,
        field: &str,
        query: &str,
        filter: &Value,
        skip: usize,
        limit: Option<usize>,
    ) -> Result<Vec<Value>> {
        let take = limit.map(|value| skip.saturating_add(value));
        let mut rows = Vec::new();
        for page in self.fan_out_index("search", |collection| {
            let take = shard_fetch_depth(collection, take)?;
            collection.search(field, query, filter, 0, take)
        })? {
            rows.extend(page);
        }
        rows.sort_by(|left, right| {
            let a = left.get("_score").and_then(Value::as_f64).unwrap_or(0.0);
            let b = right.get("_score").and_then(Value::as_f64).unwrap_or(0.0);
            b.partial_cmp(&a)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| {
                    left.get("_id")
                        .map(Value::to_string)
                        .unwrap_or_default()
                        .cmp(&right.get("_id").map(Value::to_string).unwrap_or_default())
                })
        });
        let mut seen = HashSet::new();
        rows.retain(|row| {
            seen.insert(
                row.get("_id")
                    .map(Value::to_string)
                    .unwrap_or_else(|| row.to_string()),
            )
        });
        let skip = skip.min(rows.len());
        rows.drain(..skip);
        if let Some(limit) = limit {
            rows.truncate(limit);
        }
        Ok(rows)
    }

    pub fn fuzzy_search(
        &self,
        field: &str,
        query: &str,
        max_distance: usize,
        filter: &Value,
        limit: Option<usize>,
    ) -> Result<Vec<Value>> {
        let mut rows = Vec::new();
        for page in self.fan_out_index("fuzzy_search", |collection| {
            let limit = shard_fetch_depth(collection, limit)?;
            collection.fuzzy_search(field, query, max_distance, filter, limit)
        })? {
            rows.extend(page);
        }
        rows.sort_by(|left, right| {
            let a = left
                .get("_distance")
                .and_then(Value::as_f64)
                .unwrap_or(f64::MAX);
            let b = right
                .get("_distance")
                .and_then(Value::as_f64)
                .unwrap_or(f64::MAX);
            a.partial_cmp(&b)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| {
                    left.get("_id")
                        .map(Value::to_string)
                        .unwrap_or_default()
                        .cmp(&right.get("_id").map(Value::to_string).unwrap_or_default())
                })
        });
        let mut seen = HashSet::new();
        rows.retain(|row| {
            seen.insert(
                row.get("_id")
                    .map(Value::to_string)
                    .unwrap_or_else(|| row.to_string()),
            )
        });
        if let Some(limit) = limit {
            rows.truncate(limit);
        }
        Ok(rows)
    }

    pub fn vector_search(
        &self,
        field: &str,
        query: &[f32],
        filter: &Value,
        skip: usize,
        limit: Option<usize>,
    ) -> Result<Vec<Value>> {
        let take = limit.map(|value| skip.saturating_add(value));
        let mut rows = Vec::new();
        for page in self.fan_out_index("vector_search", |collection| {
            let take = shard_fetch_depth(collection, take)?;
            collection.vector_search(field, query, filter, 0, take)
        })? {
            rows.extend(page);
        }
        rows.sort_by(|left, right| {
            let a = left
                .get("_distance")
                .and_then(Value::as_f64)
                .unwrap_or(f64::MAX);
            let b = right
                .get("_distance")
                .and_then(Value::as_f64)
                .unwrap_or(f64::MAX);
            a.partial_cmp(&b)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| {
                    left.get("_id")
                        .map(Value::to_string)
                        .unwrap_or_default()
                        .cmp(&right.get("_id").map(Value::to_string).unwrap_or_default())
                })
        });
        let mut seen = HashSet::new();
        rows.retain(|row| {
            seen.insert(
                row.get("_id")
                    .map(Value::to_string)
                    .unwrap_or_else(|| row.to_string()),
            )
        });
        let skip = skip.min(rows.len());
        rows.drain(..skip);
        if let Some(limit) = limit {
            rows.truncate(limit);
        }
        Ok(rows)
    }

    pub fn hybrid_search(&self, options: HybridOptions) -> Result<Value> {
        // A cross-collection bound graph expands through the merged node/edge
        // view: fanning the hybrid out per shard would fail because a
        // cross-collection bind keeps the node shards free of a local graph
        // definition. A self-graph has a local binding on every shard, so it
        // fans out below and merges the per-shard results.
        if let Some(def) = self
            .catalog
            .graph
            .clone()
            .filter(|def| def.edge_collection != self.catalog.name)
        {
            options.validate()?;
            let seeds = self.vector_search(
                &options.vector.field,
                &options.vector.vector,
                &options.vector.filter,
                0,
                Some(options.vector.k),
            )?;
            let seed_ids: Vec<String> = seeds
                .iter()
                .filter_map(|doc| doc.get("_id").and_then(crate::id::key_from_value))
                .collect();
            if seed_ids.is_empty() {
                return Ok(json!({
                    "items": [],
                    "nodes": 0,
                    "edges": 0,
                    "truncated": false,
                }));
            }
            let metric = self
                .list_vector_indexes()?
                .into_iter()
                .find(|index| index.field == options.vector.field)
                .map(|index| index.metric)
                .ok_or_else(|| {
                    Error::Query(format!(
                        "no vector index on field `{}`",
                        options.vector.field
                    ))
                })?;
            return self.with_graph(&def, |view| {
                crate::graph::hybrid(view, &options, &seed_ids, metric)
            });
        }
        let limit = options.limit;
        let mut merged = self.fan_out_index("hybrid_search", |collection| {
            collection.hybrid_search_unbounded(options.clone())
        })?;
        let mut items = Vec::new();
        let mut edges = 0u64;
        let mut truncated = false;
        for value in &mut merged {
            if let Some(list) = value.get_mut("items").and_then(Value::as_array_mut) {
                items.append(list);
            }
            edges = edges.saturating_add(value.get("edges").and_then(Value::as_u64).unwrap_or(0));
            truncated |= value
                .get("truncated")
                .and_then(Value::as_bool)
                .unwrap_or(false);
        }
        // Hybrid items carry `id` (the graph node id), not `_id`.
        items.sort_by(|left, right| {
            let a = left.get("score").and_then(Value::as_f64).unwrap_or(0.0);
            let b = right.get("score").and_then(Value::as_f64).unwrap_or(0.0);
            b.partial_cmp(&a)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| {
                    let key = |row: &Value| {
                        row.get("id")
                            .or_else(|| row.get("_id"))
                            .map(Value::to_string)
                            .unwrap_or_else(|| row.to_string())
                    };
                    key(left).cmp(&key(right))
                })
        });
        let mut seen = HashSet::new();
        items.retain(|row| {
            seen.insert(
                row.get("id")
                    .or_else(|| row.get("_id"))
                    .map(Value::to_string)
                    .unwrap_or_else(|| row.to_string()),
            )
        });
        let nodes = items.len();
        items.truncate(limit);
        truncated |= items.len() == limit && nodes > limit;
        Ok(json!({
            "items": items,
            "nodes": nodes,
            "edges": edges,
            "truncated": truncated,
        }))
    }

    pub fn search_all(&self, request: &SearchAllRequest) -> Result<crate::SearchAllResponse> {
        let limit = request.limit.unwrap_or(10).min(crate::max_search_page());
        let mut per_shard = request.clone();
        per_shard.skip = 0;
        per_shard.limit = Some(request.skip.saturating_add(limit));
        let mut results = Vec::new();
        let mut sources: Vec<String> = Vec::new();
        let mut candidate_count = 0usize;
        let mut mode = request.mode;
        let mut rrf_k = 0usize;
        for out in self.fan_out_index("search_all", |collection| {
            // One read transaction per shard, shared by the depth clamp and the
            // search itself. Opening a second read transaction on the same
            // environment in this thread (as `count()` would do) reuses the
            // LMDB reader slot and fails with MDB_BAD_RSLOT.
            let rtxn = collection.read_txn()?;
            let mut per_shard = per_shard.clone();
            per_shard.limit = shard_fetch_depth_in(collection, &rtxn, per_shard.limit)?;
            let out = collection.search_all_in(&rtxn, &per_shard)?;
            rtxn.commit()?;
            Ok(out)
        })? {
            mode = out.mode;
            rrf_k = out.rrf_k;
            candidate_count = candidate_count.saturating_add(out.candidate_count);
            for source in out.sources {
                if !sources.contains(&source) {
                    sources.push(source);
                }
            }
            results.extend(out.results);
        }
        results.sort_by(|left, right| {
            let a = left
                .get("_score")
                .and_then(Value::as_f64)
                .or_else(|| left.get("score").and_then(Value::as_f64))
                .unwrap_or(0.0);
            let b = right
                .get("_score")
                .and_then(Value::as_f64)
                .or_else(|| right.get("score").and_then(Value::as_f64))
                .unwrap_or(0.0);
            b.partial_cmp(&a)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| {
                    left.get("_id")
                        .map(Value::to_string)
                        .unwrap_or_default()
                        .cmp(&right.get("_id").map(Value::to_string).unwrap_or_default())
                })
        });
        let mut seen = HashSet::new();
        results.retain(|row| {
            let key = row
                .get("_id")
                .map(Value::to_string)
                .unwrap_or_else(|| row.to_string());
            seen.insert(key)
        });
        let skip = request.skip.min(results.len());
        results.drain(..skip);
        results.truncate(limit);
        sources.sort();
        Ok(crate::SearchAllResponse {
            results,
            mode,
            rrf_k,
            candidate_count,
            sources,
        })
    }

    /// Rebuilds every index of every shard, resuming after a restart.
    ///
    /// Progress is written after each shard, so a crash or a typed shard
    /// failure leaves a resumable marker instead of starting over. The marker
    /// is removed only when the last shard completes. A marker written for a
    /// different catalog version (or shard count) is rejected instead of being
    /// resumed against a changed index definition.
    pub fn reindex(&self) -> Result<Value> {
        let shard_count = self.collections.len();
        let catalog_version = self.catalog.version;
        let mut progress = self
            .read_reindex_progress()?
            .unwrap_or_else(|| ShardReindexProgress {
                schema: REINDEX_PROGRESS_SCHEMA,
                shards: shard_count,
                completed: Vec::new(),
                per_shard: Vec::new(),
                reindexed: 0,
                catalog_version: None,
            });
        if progress.shards != shard_count {
            return Err(Error::ShardedUnsupported {
                operation: "reindex".into(),
                reason: format!(
                    "resume marker describes {} shards but the catalog has {shard_count}; clear {} to rebuild",
                    progress.shards,
                    self.reindex_progress_path().display()
                ),
            });
        }
        match progress.catalog_version {
            Some(marker_version) if marker_version != catalog_version => {
                return Err(Error::ShardedUnsupported {
                    operation: "reindex".into(),
                    reason: format!(
                        "stale resume marker: written for catalog version {marker_version} but the catalog is now {catalog_version}; index definitions may have changed, clear {} to rebuild",
                        self.reindex_progress_path().display()
                    ),
                });
            }
            None => progress.catalog_version = Some(catalog_version),
            Some(_) => {}
        }
        let completed_before_start = progress.completed.len();
        let resumed = completed_before_start > 0;
        let stop_after = reindex_stop_after();
        let fail_shard = reindex_fail_shard();
        let mut completed_this_run = 0usize;
        for (shard, collection) in self.collections.iter().enumerate() {
            if progress.completed.contains(&shard) {
                continue;
            }
            let _scope = crate::progress::shard_scope(shard);
            let started = std::time::Instant::now();
            let outcome = self.observe_shard(shard, || {
                if fail_shard == Some(shard) {
                    Err(Error::Query(format!(
                        "injected reindex failure on shard {shard} (test failpoint)"
                    )))
                } else {
                    collection.reindex()
                }
            });
            let report = match outcome {
                Ok(report) => report,
                Err(error) => {
                    // Persist what already finished so the next call resumes.
                    self.write_reindex_progress(&progress)?;
                    return Err(Error::ShardedUnsupported {
                        operation: "reindex".into(),
                        reason: format!(
                            "partial failure on shard {shard}: {error}; {} of {shard_count} shards complete, rerun reindex to resume",
                            progress.completed.len()
                        ),
                    });
                }
            };
            let reindexed = report.secondary.len()
                + report.text.len()
                + report.fuzzy.len()
                + report.vector.len();
            progress.reindexed = progress.reindexed.saturating_add(reindexed);
            progress.completed.push(shard);
            progress.per_shard.push(json!({
                "shard": shard,
                "status": "done",
                "reindexed": reindexed,
                "secondary": report.secondary,
                "text": report.text,
                "fuzzy": report.fuzzy,
                "vector": report.vector,
                "duration_ms": started.elapsed().as_millis() as u64,
            }));
            self.write_reindex_progress(&progress)?;
            completed_this_run += 1;
            if stop_after.is_some_and(|budget| completed_this_run >= budget) {
                return Err(Error::Query(format!(
                    "shard reindex stopped after shard {shard} (test failpoint); rerun reindex to resume"
                )));
            }
        }
        std::fs::remove_file(self.reindex_progress_path()).ok();
        Ok(json!({
            "reindexed": progress.reindexed,
            "shards": shard_count,
            "catalog_version": catalog_version,
            "resumed": resumed,
            "completed_before_start": completed_before_start,
            "per_shard": progress.per_shard,
        }))
    }

    fn reindex_progress_path(&self) -> PathBuf {
        self.root.join(REINDEX_PROGRESS_FILE)
    }

    fn read_reindex_progress(&self) -> Result<Option<ShardReindexProgress>> {
        let path = self.reindex_progress_path();
        let raw = match std::fs::read(&path) {
            Ok(raw) => raw,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let progress: ShardReindexProgress = serde_json::from_slice(&raw).map_err(|error| {
            Error::Query(format!(
                "corrupt reindex progress {}: {error}",
                path.display()
            ))
        })?;
        if progress.schema != REINDEX_PROGRESS_SCHEMA {
            return Err(Error::Query(format!(
                "unsupported reindex progress schema {} in {}",
                progress.schema,
                path.display()
            )));
        }
        Ok(Some(progress))
    }

    fn write_reindex_progress(&self, progress: &ShardReindexProgress) -> Result<()> {
        let path = self.reindex_progress_path();
        let temporary = path.with_extension("json.tmp");
        let raw = serde_json::to_vec_pretty(progress)?;
        {
            let mut file = File::create(&temporary)?;
            file.write_all(&raw)?;
            file.sync_all()?;
        }
        std::fs::rename(&temporary, &path)?;
        Ok(())
    }

    /// Per-shard reindex progress marker, if a rebuild is in flight.
    pub fn reindex_progress(&self) -> Result<Option<Value>> {
        Ok(self.read_reindex_progress()?.map(|progress| {
            let mut per_shard = progress.per_shard.clone();
            for shard in 0..progress.shards {
                if !progress.completed.contains(&shard) {
                    per_shard.push(json!({
                        "shard": shard,
                        "status": "pending",
                        "reindexed": 0,
                        "secondary": [],
                        "text": [],
                        "fuzzy": [],
                        "vector": [],
                    }));
                }
            }
            per_shard.sort_by_key(|row| row.get("shard").and_then(Value::as_u64).unwrap_or(0));
            let sums = |key: &str| -> usize {
                per_shard
                    .iter()
                    .map(|row| row[key].as_array().map(|values| values.len()).unwrap_or(0))
                    .sum()
            };
            json!({
                "shards": progress.shards,
                "completed": progress.completed.len(),
                "reindexed": progress.reindexed,
                "catalog_version": progress.catalog_version,
                "per_index": {
                    "secondary": sums("secondary"),
                    "text": sums("text"),
                    "fuzzy": sums("fuzzy"),
                    "vector": sums("vector"),
                },
                "per_shard": per_shard,
            })
        }))
    }

    /// Returns the logical graph definition.
    ///
    /// A collection bound through the sharded engine reports the definition
    /// stored in its catalog (logical names, survives restarts). Catalogs
    /// written before the logical definition existed fall back to the legacy
    /// shard-local self-graph binding.
    pub fn get_graph(&self) -> Result<Option<GraphDef>> {
        if let Some(def) = self.catalog.graph.clone() {
            return Ok(Some(def));
        }
        for collection in &self.collections {
            if let Some(mut def) = collection.get_graph()? {
                def.node_collection = self.catalog.name.clone();
                def.edge_collection = self.catalog.name.clone();
                return Ok(Some(def));
            }
        }
        Ok(None)
    }

    /// Local definition a single shard's graph view is built from.
    fn graph_local_def(def: &GraphDef) -> GraphDef {
        let mut local = def.clone();
        local.node_collection = SHARD_COLLECTION.to_string();
        local.edge_collection = SHARD_COLLECTION.to_string();
        local
    }

    /// Local definition this collection's edge shards carry for `def`.
    fn graph_edge_local_def(&self, def: &GraphDef) -> GraphDef {
        let mut local = def.clone();
        local.node_collection = self.catalog.name.clone();
        local.edge_collection = SHARD_COLLECTION.to_string();
        local
    }

    /// Opens the edge collection for a cross-collection graph.
    ///
    /// `None` means the graph is a self-graph. A shared (lock-free) handle is
    /// used while every edge shard already carries the expected binding. When a
    /// grow added a shard without it, the writable open repairs the bindings
    /// from the other shards before the read runs, so the merged view is never
    /// built from a partially bound topology.
    fn open_graph_edge(&self, def: &GraphDef) -> Result<Option<ShardedCollection>> {
        if def.edge_collection == self.catalog.name {
            return Ok(None);
        }
        let expected = self.graph_edge_local_def(def);
        let shared = ShardedCollection::open_shared(&self.database_root, &def.edge_collection)?;
        if verify_graph_bindings(&shared, &expected, "edge").is_ok() {
            return Ok(Some(shared));
        }
        drop(shared);
        let writable = ShardedCollection::open(&self.database_root, &def.edge_collection)?;
        verify_graph_bindings(&writable, &expected, "edge")?;
        Ok(Some(writable))
    }

    fn publish_graph_def(&mut self, def: Option<GraphDef>) -> Result<()> {
        let mut catalog = read_catalog(&self.root)?;
        catalog.graph = def;
        publish_catalog(&self.root, &mut catalog)?;
        self.catalog = catalog;
        Ok(())
    }

    /// Runs one graph operation against the merged logical view.
    fn with_graph<T>(
        &self,
        def: &GraphDef,
        run: impl FnOnce(&dyn GraphView) -> Result<T>,
    ) -> Result<T> {
        let edge = self.open_graph_edge(def)?;
        let edge = edge.as_ref().unwrap_or(self);
        if edge.catalog.name == self.catalog.name {
            verify_graph_bindings(self, &ShardedCollection::graph_local_def(def), "node")?;
        }
        with_sharded_graph_view(self, edge, def, run)
    }

    /// Binds the graph on this logical collection.
    ///
    /// A self-graph keeps every shard bound to itself (edge documents are also
    /// nodes). A cross-collection bind clears any stale shard-local node
    /// definition, writes the edge binding to every edge shard (so inserts,
    /// updates and deletes maintain adjacency), and persists the logical
    /// definition in the node catalog.
    pub fn set_graph(&mut self, mut def: GraphDef) -> Result<Value> {
        // Enforce the same contract as the single-store path before touching
        // any shard: `generation` is internal, the definition must validate,
        // and `node_collection` must name the logical collection being bound.
        // Letting `node_collection` diverge here used to be silently repaired,
        // which accepted a definition the single-store writer rejects.
        def.generation = 0;
        def.validate()?;
        if def.node_collection != self.catalog.name {
            return Err(Error::Query(
                "graph `node_collection` must equal `coll`".into(),
            ));
        }
        if def.edge_collection == self.catalog.name {
            let local = ShardedCollection::graph_local_def(&def);
            for collection in &self.collections {
                collection.set_graph(local.clone())?;
            }
            self.publish_graph_def(Some(def.clone()))?;
            return Ok(json!({
                "graph": def,
                "shards": self.shard_count(),
                "binding": "self",
            }));
        }
        // Node shards must not validate or index node documents as edges.
        for collection in &self.collections {
            collection.drop_graph()?;
        }
        let edge = ShardedCollection::open_shared(&self.database_root, &def.edge_collection)?;
        let mut local = def.clone();
        local.node_collection = self.catalog.name.clone();
        for collection in &edge.collections {
            collection.bind_graph_edges(local.clone())?;
        }
        self.publish_graph_def(Some(def.clone()))?;
        Ok(json!({
            "graph": def,
            "shards": self.shard_count(),
            "binding": "cross_collection",
            "edge_shards": edge.shard_count(),
        }))
    }

    pub fn drop_graph(&mut self) -> Result<Value> {
        let previous = self.get_graph()?;
        let mut dropped = false;
        if let Some(def) = previous.as_ref() {
            if let Some(edge) = self.open_graph_edge(def)? {
                for collection in &edge.collections {
                    dropped |= collection.drop_graph()?;
                }
            }
        }
        for collection in &self.collections {
            dropped |= collection.drop_graph()?;
        }
        if previous.is_some() {
            self.publish_graph_def(None)?;
        }
        Ok(json!({"dropped": dropped}))
    }

    pub fn reindex_graph(&self) -> Result<Value> {
        let mut total = 0usize;
        if let Some(def) = self.catalog.graph.clone() {
            if let Some(edge) = self.open_graph_edge(&def)? {
                for collection in &edge.collections {
                    total = total.saturating_add(collection.reindex_graph()?);
                }
                return Ok(json!({
                    "reindexed": total,
                    "edges": total,
                    "edge_shards": edge.shard_count(),
                }));
            }
        }
        for collection in &self.collections {
            total = total.saturating_add(collection.reindex_graph()?);
        }
        Ok(json!({"reindexed": total, "edges": total}))
    }

    /// Starts an online adjacency rebuild over the whole logical graph.
    ///
    /// Same contract as the single-store rebuild: readers keep the active
    /// generation, edge writes are mirrored into the target generation, and the
    /// generation swaps only after a complete scan. A logical collection spans
    /// independent environments, so every edge environment scans on its own and
    /// the generation swaps once, after the last shard finished.
    pub fn start_graph_rebuild(&mut self) -> Result<Value> {
        let def = self.require_logical_graph()?;
        let target = def.generation.saturating_add(1);
        if target > crate::graph::MAX_GRAPH_GENERATION {
            return Err(Error::Query(format!(
                "graph rebuild would exceed the maximum generation {}",
                crate::graph::MAX_GRAPH_GENERATION
            )));
        }
        if self.catalog.graph_rebuild.is_some() {
            return Err(Error::Query("graph rebuild is already running".into()));
        }
        // The node catalog owns the rebuild marker so the maintenance worker can
        // find a pending rebuild without opening a shard. It is published before
        // the shard scan markers: a crash in between leaves a resumable rebuild
        // (the next step starts the shards that have no marker yet).
        self.catalog = publish_graph_rebuild(
            &self.root,
            Some(ShardGraphRebuild {
                target_generation: target,
            }),
        )?;
        let edge_owned = self.open_graph_edge(&def)?;
        let edge_name = match edge_owned.as_ref() {
            Some(edge) => edge.catalog.name.clone(),
            None => self.catalog.name.clone(),
        };
        let node_name = self.catalog.name.clone();
        let mut failure: Option<Error> = None;
        let edge_shards;
        {
            let shards = match edge_owned.as_ref() {
                Some(edge) => &edge.collections,
                None => &self.collections,
            };
            edge_shards = shards.len();
            for shard in shards {
                if let Err(error) = shard.start_graph_rebuild_shard(&node_name, &edge_name, target)
                {
                    failure = Some(error);
                    break;
                }
            }
            if failure.is_some() {
                for shard in shards {
                    let _ = shard.cancel_graph_rebuild_shard(target);
                }
            }
        }
        if let Some(error) = failure {
            self.catalog = publish_graph_rebuild(&self.root, None)?;
            return Err(error);
        }
        Ok(json!({
            "active_generation": def.generation,
            "target_generation": target,
            "scanned": 0,
            "done": false,
            "shards": self.catalog.shard_count(),
            "edge_shards": edge_shards,
        }))
    }

    /// Builds one bounded chunk of every pending shard scan and swaps the
    /// generation once the whole logical edge collection is scanned.
    pub fn step_graph_rebuild(&mut self, limit: usize) -> Result<Value> {
        let def = self.require_logical_graph()?;
        let Some(progress) = self.catalog.graph_rebuild.clone() else {
            return Ok(json!({"done": true, "scanned": 0}));
        };
        let target = progress.target_generation;
        if target != def.generation.saturating_add(1) {
            return Err(Error::Query(
                "graph rebuild target generation is stale".into(),
            ));
        }
        let node_name = self.catalog.name.clone();
        let mut edge_owned = self.open_graph_edge(&def)?;
        let outcome = match edge_owned.as_mut() {
            Some(edge) => step_edge_graph_rebuild(edge, &node_name, target, limit)?,
            None => step_edge_graph_rebuild(self, &node_name, target, limit)?,
        };
        if !outcome.committed {
            return Ok(outcome.value);
        }
        self.catalog = publish_graph_generation(&self.root, def, target)?;
        Ok(json!({
            "done": true,
            "scanned": outcome.value["scanned"].clone(),
            "active_generation": target,
        }))
    }

    /// Reports the logical online rebuild progress.
    ///
    /// `done` is true when no edge shard is still scanning. `target_generation`
    /// stays visible for the whole rebuild, matching the single-store response.
    pub fn graph_rebuild_status(&self) -> Result<Value> {
        let Some(def) = self.catalog.graph.clone() else {
            return self.fan_out_graph(|collection| collection.graph_rebuild_status());
        };
        let edge_owned = self.open_graph_edge(&def)?;
        let edge = edge_owned.as_ref().unwrap_or(self);
        let Some(progress) = self.catalog.graph_rebuild.clone() else {
            return Ok(json!({
                "active_generation": def.generation,
                "target_generation": Value::Null,
                "scanned": 0,
                "done": true,
                "shards": edge.shard_count(),
                "pending_shards": 0,
            }));
        };
        let mut scanned = 0u64;
        let mut pending = 0usize;
        for shard in &edge.collections {
            if let Some(state) = shard.graph_rebuild_state()? {
                scanned = scanned.saturating_add(state.scanned);
                pending += 1;
            }
        }
        Ok(json!({
            "active_generation": def.generation,
            "target_generation": progress.target_generation,
            "scanned": scanned,
            "done": pending == 0,
            "shards": edge.shard_count(),
            "pending_shards": pending,
        }))
    }

    /// Cancels a pending online rebuild, keeping the active generation.
    pub fn cancel_graph_rebuild(&mut self) -> Result<bool> {
        let Some(progress) = self.catalog.graph_rebuild.clone() else {
            return Ok(false);
        };
        let Some(def) = self.catalog.graph.clone() else {
            return Ok(false);
        };
        let target = progress.target_generation;
        let mut cancelled = false;
        if let Some(edge) = self.open_graph_edge(&def)? {
            for shard in &edge.collections {
                cancelled |= shard.cancel_graph_rebuild_shard(target)?;
            }
        } else {
            for shard in &self.collections {
                cancelled |= shard.cancel_graph_rebuild_shard(target)?;
            }
        }
        self.catalog = publish_graph_rebuild(&self.root, None)?;
        Ok(cancelled)
    }

    fn require_logical_graph(&self) -> Result<GraphDef> {
        self.catalog
            .graph
            .clone()
            .ok_or_else(|| Error::Query("graph is not configured for this collection".into()))
    }

    pub fn graph_traverse(&self, mut options: TraverseOptions) -> Result<Value> {
        let Some(def) = self.catalog.graph.clone() else {
            return self.fan_out_graph(|collection| collection.graph_traverse(options.clone()));
        };
        options.validate()?;
        // A vector seed is resolved against the logical node collection before
        // the merged graph view runs, matching the single-store traversal.
        if let Some(seed) = options.seed.as_ref() {
            if !options.start.is_empty() {
                return Err(Error::Query(
                    "traverse accepts either `start` or `seed.vector`, not both".into(),
                ));
            }
            let docs = self.vector_search(
                &seed.vector.field,
                &seed.vector.vector,
                &seed.vector.filter,
                0,
                Some(seed.vector.k),
            )?;
            options.start = docs
                .into_iter()
                .filter_map(|doc| doc.get("_id").cloned())
                .collect();
            if options.start.is_empty() {
                return Ok(json!({
                    "roots": [],
                    "nodes": 0,
                    "edges": 0,
                    "truncated": false,
                    "missing": [],
                }));
            }
        }
        self.with_graph(&def, |view| crate::graph::traverse(view, &options))
    }

    pub fn graph_shortest_path(&self, options: ShortestPathOptions) -> Result<Value> {
        let Some(def) = self.catalog.graph.clone() else {
            return self
                .fan_out_graph(|collection| collection.graph_shortest_path(options.clone()));
        };
        options.validate()?;
        self.with_graph(&def, |view| crate::graph::shortest_path(view, &options))
    }

    pub fn graph_all_shortest_paths(&self, options: AllShortestPathsOptions) -> Result<Value> {
        let Some(def) = self.catalog.graph.clone() else {
            return self
                .fan_out_graph(|collection| collection.graph_all_shortest_paths(options.clone()));
        };
        options.validate()?;
        self.with_graph(&def, |view| {
            crate::graph::all_shortest_paths(view, &options)
        })
    }

    pub fn graph_match(&self, options: GraphMatchOptions) -> Result<Value> {
        let Some(def) = self.catalog.graph.clone() else {
            return self.fan_out_graph(|collection| collection.graph_match(options.clone()));
        };
        options.validate()?;
        self.with_graph(&def, |view| crate::graph::graph_match(view, &options))
    }

    pub fn graph_algorithm(&self, options: GraphAlgorithmOptions) -> Result<Value> {
        self.graph_algorithm_with_observer(options, None)
    }

    /// Runs a graph algorithm while reporting progress to the daemon's job
    /// observer, so a sharded job exposes the same `phase`/`done`/`total`
    /// updates as a single-store job.
    pub fn graph_algorithm_with_observer(
        &self,
        options: GraphAlgorithmOptions,
        observer: Option<&dyn GraphAlgorithmObserver>,
    ) -> Result<Value> {
        let Some(def) = self.catalog.graph.clone() else {
            return self.fan_out_graph(|collection| collection.graph_algorithm(options.clone()));
        };
        options.validate()?;
        self.with_graph(&def, |view| {
            crate::graph::graph_algorithm_with_observer(view, &options, observer)
        })
    }

    pub fn graph_neighbors(&self, options: NeighborsOptions) -> Result<Value> {
        let Some(def) = self.catalog.graph.clone() else {
            return self.fan_out_graph(|collection| collection.graph_neighbors(options.clone()));
        };
        options.validate()?;
        self.with_graph(&def, |view| crate::graph::neighbors(view, &options))
    }

    pub fn graph_cypher(&self, options: CypherOptions) -> Result<Value> {
        let Some(def) = self.catalog.graph.clone() else {
            return self.graph_cypher_fan_out(options);
        };
        options.validate()?;
        self.with_graph(&def, |view| crate::cypher::execute(view, &options))
    }

    /// Legacy per-shard Cypher fan-out for catalogs written before the logical
    /// graph definition existed.
    fn graph_cypher_fan_out(&self, options: CypherOptions) -> Result<Value> {
        let (query, limit, skip, order) = split_global_cypher_window(&options.query);
        let mut per_shard = options;
        per_shard.query = query;
        let mut merged =
            self.fan_out_graph(|collection| collection.graph_cypher(per_shard.clone()))?;
        if let Some(rows) = merged.get_mut("rows").and_then(Value::as_array_mut) {
            if !order.is_empty() {
                rows.sort_by(|left, right| {
                    for (field, ascending) in &order {
                        let a = left.get(field).unwrap_or(&Value::Null);
                        let b = right.get(field).unwrap_or(&Value::Null);
                        let ordering = value_sort_key(a).cmp(&value_sort_key(b));
                        if ordering != std::cmp::Ordering::Equal {
                            return if *ascending {
                                ordering
                            } else {
                                ordering.reverse()
                            };
                        }
                    }
                    std::cmp::Ordering::Equal
                });
            }
            if let Some(skip) = skip {
                rows.drain(0..skip.min(rows.len()));
            }
            if let Some(limit) = limit {
                rows.truncate(limit);
            }
        }
        Ok(merged)
    }

    fn fan_out_graph(
        &self,
        run: impl Fn(&crate::Collection<'_>) -> Result<Value>,
    ) -> Result<Value> {
        let mut values = Vec::with_capacity(self.collections.len());
        for collection in &self.collections {
            values.push(run(collection)?);
        }
        Ok(merge_graph_values(values))
    }
}

/// Verifies every shard carries the expected shard-local graph binding.
///
/// A graph read must never silently answer from a partially bound topology
/// (for example an edge shard added by a grow that has not been repaired yet),
/// because the missing shard would contribute neither adjacency nor nodes. The
/// refusal names the shard and the repair path instead.
/// The active generation is per environment, not part of the binding: a sharded
/// graph's adjacency is stored inside the shard that owns the edge, so two
/// shards may legitimately be on different generations while an online rebuild
/// swaps them (and a replica applies the swap shard by shard). Every other
/// field is part of the binding and must match.
fn same_binding(left: &GraphDef, right: &GraphDef) -> bool {
    let mut left = left.clone();
    let mut right = right.clone();
    left.generation = 0;
    right.generation = 0;
    left == right
}

fn verify_graph_bindings(
    collection: &ShardedCollection,
    expected: &GraphDef,
    role: &str,
) -> Result<()> {
    for (index, shard) in collection.collections.iter().enumerate() {
        if !shard
            .get_graph()?
            .as_ref()
            .is_some_and(|def| same_binding(def, expected))
        {
            return Err(Error::ShardedUnsupported {
                operation: "graph".into(),
                reason: format!(
                    "{} shard {index} of `{}` has no graph binding for this configuration                      (topology changed after the bind); re-run set_graph on the node                      collection to repair every shard",
                    role, collection.catalog.name
                ),
            });
        }
    }
    Ok(())
}

/// Publishes the logical graph generation after every edge shard swapped.
fn publish_graph_generation(
    root: &Path,
    mut def: GraphDef,
    generation: u64,
) -> Result<ShardCatalog> {
    let mut catalog = read_catalog(root)?;
    def.generation = generation;
    def.validate()?;
    catalog.graph = Some(def);
    catalog.graph_rebuild = None;
    publish_catalog(root, &mut catalog)?;
    Ok(catalog)
}

/// Writes or clears the in-flight rebuild marker of an edge catalog.
fn publish_graph_rebuild(root: &Path, progress: Option<ShardGraphRebuild>) -> Result<ShardCatalog> {
    let mut catalog = read_catalog(root)?;
    catalog.graph_rebuild = progress;
    publish_catalog(root, &mut catalog)?;
    Ok(catalog)
}

struct RebuildStepOutcome {
    value: Value,
    committed: bool,
}

/// Scans and (once every shard finished) swaps one logical edge collection.
///
/// Every edge environment owns its bounded scan cursor in its own metadata, so
/// a restart resumes instead of rescanning, and concurrent edge writes keep
/// mirroring into the target generation through `apply_graph_entries`.
fn step_edge_graph_rebuild(
    edge: &mut ShardedCollection,
    node_name: &str,
    target: u64,
    limit: usize,
) -> Result<RebuildStepOutcome> {
    // A crash can stop the start loop after some shards got their marker; the
    // missing shards are started here so the rebuild stays resumable.
    for shard in &edge.collections {
        if shard.graph_rebuild_state()?.is_none() {
            shard.start_graph_rebuild_shard(node_name, &edge.catalog.name, target)?;
        }
    }
    let mut scanned = 0u64;
    let mut all_done = true;
    for shard in &edge.collections {
        let mut wtxn = shard.write_txn()?;
        let out = shard.step_graph_rebuild_shard_txn(&mut wtxn, limit)?;
        wtxn.commit()?;
        scanned = scanned.saturating_add(out["scanned"].as_u64().unwrap_or(0));
        if out["scan_done"].as_bool() != Some(true) {
            all_done = false;
        }
    }
    if !all_done {
        return Ok(RebuildStepOutcome {
            value: json!({
                "done": false,
                "scanned": scanned,
                "target_generation": target,
            }),
            committed: false,
        });
    }
    for shard in &edge.collections {
        let mut wtxn = shard.write_txn()?;
        shard.commit_graph_rebuild_generation_txn(&mut wtxn, target)?;
        wtxn.commit()?;
    }
    Ok(RebuildStepOutcome {
        value: json!({
            "done": false,
            "scanned": scanned,
            "target_generation": target,
        }),
        committed: true,
    })
}

/// A merged graph view over every shard of a logical node collection and the
/// logical edge collection.
///
/// Reads fan out per shard: node and edge documents route to the shard that
/// owns the `_id`, and adjacency lookups union every edge shard. An edge is
/// stored on exactly one shard, so the union is the complete neighbourhood;
/// nothing is materialised or duplicated and a read never writes across
/// shards.
struct ShardedGraphView<'a> {
    node: &'a ShardedCollection,
    edge: &'a ShardedCollection,
    node_views: Vec<Box<dyn GraphView + 'a>>,
    edge_views: Vec<Box<dyn GraphView + 'a>>,
}

impl GraphView for ShardedGraphView<'_> {
    fn node(&self, id: &str) -> Result<Option<Value>> {
        let start = self.node.route_shard(id);
        for offset in 0..self.node_views.len() {
            let index = (start + offset) % self.node_views.len();
            if let Some(doc) = self.node_views[index].node(id)? {
                return Ok(Some(doc));
            }
        }
        Ok(None)
    }

    fn edge(&self, id: &str) -> Result<Option<Value>> {
        let start = self.edge.route_shard(id);
        for offset in 0..self.edge_views.len() {
            let index = (start + offset) % self.edge_views.len();
            if let Some(doc) = self.edge_views[index].edge(id)? {
                return Ok(Some(doc));
            }
        }
        Ok(None)
    }

    fn node_ids(&self) -> Result<Vec<String>> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for view in &self.node_views {
            for id in view.node_ids()? {
                if seen.insert(id.clone()) {
                    out.push(id);
                }
            }
        }
        Ok(out)
    }

    fn neighbors(
        &self,
        id: &str,
        direction: GraphDirection,
        labels: &[String],
    ) -> Result<Vec<AdjEdge>> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for view in &self.edge_views {
            for edge in view.neighbors(id, direction, labels)? {
                if seen.insert(edge.edge_id.clone()) {
                    out.push(edge);
                }
            }
        }
        Ok(out)
    }
}

/// Holds one read transaction per shard environment, builds the merged view
/// and releases the transactions after `run` completes.
///
/// A self-graph binds the node and edge role to the same logical collection,
/// so both views share one environment per shard. LMDB allows only one read
/// transaction per environment per thread, and taking two (then releasing the
/// first while the second is live) reuses a reader locktable slot and fails
/// with `MDB_BAD_RSLOT`. The self case therefore opens the shard transaction
/// once and builds both views over it.
/// The shard-local definition with the generation that environment actually
/// serves.
fn shard_local_def(
    collection: &crate::Collection<'_>,
    txn: &crate::heed::RoTxn<'_>,
    local: &GraphDef,
) -> Result<GraphDef> {
    let mut def = local.clone();
    if let Some(generation) = collection.graph_generation_in(txn)? {
        def.generation = generation;
    }
    Ok(def)
}

fn with_sharded_graph_view<T>(
    node: &ShardedCollection,
    edge: &ShardedCollection,
    def: &GraphDef,
    run: impl FnOnce(&dyn GraphView) -> Result<T>,
) -> Result<T> {
    let self_graph = node.catalog.name == edge.catalog.name;
    let edge_shards = if self_graph {
        0
    } else {
        edge.collections.len()
    };
    let mut txns = Vec::with_capacity(node.collections.len() + edge_shards);
    for collection in &node.collections {
        txns.push(collection.read_txn()?);
    }
    if !self_graph {
        for collection in &edge.collections {
            txns.push(collection.read_txn()?);
        }
    }
    let local = ShardedCollection::graph_local_def(def);
    let mut node_views: Vec<Box<dyn GraphView + '_>> = Vec::with_capacity(node.collections.len());
    let mut edge_views: Vec<Box<dyn GraphView + '_>> = Vec::with_capacity(edge.collections.len());
    for (index, txn) in txns.iter().enumerate() {
        if index < node.collections.len() {
            // Each environment reads its own active generation: during an
            // online rebuild (or while a replica applies the swap shard by
            // shard) one shard can still be on the previous generation while
            // its neighbour already switched. Both generations are complete
            // per shard, so mixing them never drops an edge.
            let shard_def = shard_local_def(&node.collections[index], txn, &local)?;
            node_views.push(crate::collection::graph_view(
                &node.stores[index],
                txn,
                &shard_def,
            )?);
            if self_graph {
                edge_views.push(crate::collection::graph_view(
                    &node.stores[index],
                    txn,
                    &shard_def,
                )?);
            }
        } else {
            let shard = index - node.collections.len();
            let shard_def = shard_local_def(&edge.collections[shard], txn, &local)?;
            edge_views.push(crate::collection::graph_view(
                &edge.stores[shard],
                txn,
                &shard_def,
            )?);
        }
    }
    let view = ShardedGraphView {
        node,
        edge,
        node_views,
        edge_views,
    };
    let out = run(&view)?;
    drop(view);
    for txn in txns {
        txn.commit()?;
    }
    Ok(out)
}

fn unique_lookup_keys(values: &[Value]) -> usize {
    let mut seen = HashSet::with_capacity(values.len());
    for value in values {
        seen.insert(value.to_string());
    }
    seen.len()
}

fn accumulate_lookup_stats(total: &mut LookupStats, shard: &LookupStats) {
    total.index_entries_read = total
        .index_entries_read
        .saturating_add(shard.index_entries_read);
    total.documents_read = total.documents_read.saturating_add(shard.documents_read);
    total.bytes_read = total.bytes_read.saturating_add(shard.bytes_read);
}

/// Converts an internal key back to a `_id` filter that matches the stored
/// document for both strings and Extended JSON ObjectIds.
fn id_filter(key: &str) -> Value {
    json!({"_id": crate::id::value_from_key(key)})
}

/// Returns the internal key for a document `_id`, assigning the same UUID v4
/// shape as the single-collection insert path when it is absent.
fn ensure_doc_id(doc: &mut Value) -> Result<String> {
    if let Some(id) = doc.get("_id") {
        return crate::id::key_from_value(id).ok_or(Error::InvalidId);
    }
    let id = uuid::Uuid::new_v4().to_string();
    doc.as_object_mut()
        .ok_or_else(|| Error::Query("document must be an object".into()))?
        .insert("_id".into(), Value::String(id.clone()));
    Ok(id)
}

/// Clamps a per-shard fetch depth to the rows that shard can actually hold.
///
/// A global page may ask for `skip + limit` rows, but a shard can never return
/// more documents than it stores; clamping keeps the per-shard page inside the
/// search page budget without changing the merged result.
fn shard_fetch_depth(
    collection: &crate::Collection<'_>,
    requested: Option<usize>,
) -> Result<Option<usize>> {
    let Some(requested) = requested else {
        return Ok(None);
    };
    let documents = collection.count(&Value::Object(Map::new()))?;
    Ok(Some(requested.min(documents)))
}

/// [`shard_fetch_depth`] inside an already-open read transaction.
///
/// Search-all opens the shard transaction before clamping the page depth; the
/// clamp must use the same transaction instead of starting a nested one.
fn shard_fetch_depth_in(
    collection: &crate::Collection<'_>,
    rtxn: &crate::heed::RoTxn<'_>,
    requested: Option<usize>,
) -> Result<Option<usize>> {
    let Some(requested) = requested else {
        return Ok(None);
    };
    let documents = collection.count_in(rtxn, &Value::Object(Map::new()))?;
    Ok(Some(requested.min(documents)))
}

/// Rows the tail of a leading `$search` pipeline needs from the fan-out.
///
/// A leading `$skip`/`$limit` is the only way a `$search` pipeline paginates,
/// so the fan-out must fetch `skip + limit` rows instead of the historical
/// hard 1000. Requests above the page budget fail loudly.
fn search_row_id(row: &Value) -> String {
    let Some(id) = row.get("_id") else {
        return row.to_string();
    };
    crate::id::key_from_value(id).unwrap_or_else(|| id.to_string())
}

fn search_tail_depth(tail: &[Value]) -> Result<usize> {
    let budget = crate::max_search_page();
    let mut skip = 0usize;
    let mut limit = budget;
    for stage in tail {
        let Some(object) = stage.as_object() else {
            break;
        };
        if let Some(value) = object.get("$skip") {
            skip = search_tail_page_count(value, "$skip")?;
            continue;
        }
        if let Some(value) = object.get("$limit") {
            limit = search_tail_page_count(value, "$limit")?;
        }
        break;
    }
    let depth = skip.saturating_add(limit);
    if depth > budget {
        return Err(Error::Query(format!(
            "$search page skip {skip} + limit {limit} exceeds the {budget} row search page budget; narrow the page"
        )));
    }
    Ok(depth)
}

/// Reads a `$skip`/`$limit` argument that may arrive either as a plain JSON
/// integer (HTTP) or as Extended JSON `$numberInt`/`$numberLong` (Mongo wire,
/// where BSON int32/int64 are tagged objects).
fn search_tail_page_count(value: &Value, stage: &str) -> Result<usize> {
    let Some(number) = crate::numeric::integer_value(value) else {
        return Err(Error::Query(format!(
            "{stage} must be a non-negative integer"
        )));
    };
    usize::try_from(number)
        .map_err(|_| Error::Query(format!("{stage} must be a non-negative integer")))
}

/// True when a `$project` can be served by the plain `find` projection.
///
/// `find` only supports field inclusion/exclusion, positional `.$` and its
/// `$slice`/`$elemMatch`/`$meta` modifiers. Anything else is a computed
/// expression and has to run through the aggregate projector, which evaluates
/// it (and validates its arguments) instead of silently dropping it.
fn find_projection_compatible(projection: &Value) -> bool {
    let Some(object) = projection.as_object() else {
        return false;
    };
    object.iter().all(|(field, value)| {
        if matches!(value, Value::Bool(_))
            || crate::numeric::as_f64(value).is_some_and(|n| n == 0.0 || n == 1.0)
        {
            return true;
        }
        if field.ends_with(".$") {
            return true;
        }
        value.as_object().is_some_and(|modifiers| {
            !modifiers.is_empty()
                && modifiers
                    .keys()
                    .all(|key| matches!(key.as_str(), "$slice" | "$elemMatch" | "$meta"))
        })
    })
}

fn exact_id_value_key(value: &Value) -> Option<String> {
    if let Some(key) = crate::id::key_from_value(value) {
        return Some(key);
    }
    let op = value.as_object()?.get("$eq")?;
    crate::id::key_from_value(op)
}

fn direct_id(filter: &Value) -> Option<String> {
    let object = filter.as_object()?;
    if object.len() != 1 {
        return None;
    }
    exact_id_value_key(object.get("_id")?)
}

/// Exact `_id` even when the filter has extra predicates. Safe for routing:
/// all documents with that `_id` live on one shard. The returned value is the
/// internal key, not the caller-visible `_id` value.
fn filter_id(filter: &Value) -> Option<String> {
    exact_id_value_key(filter.as_object()?.get("_id")?)
}

/// Exact `_id` values that may match. A leading `$match` using one of these
/// forms can be routed without fanning out to every shard.
fn filter_ids(filter: &Value) -> Option<Vec<String>> {
    let id = filter.as_object()?.get("_id")?;
    if let Some(key) = exact_id_value_key(id) {
        return Some(vec![key]);
    }
    let values = id.as_object()?.get("$in")?.as_array()?;
    let mut ids = Vec::with_capacity(values.len());
    for value in values {
        ids.push(crate::id::key_from_value(value)?);
    }
    if ids.is_empty() {
        None
    } else {
        Some(ids)
    }
}

fn stable_hash(value: &str) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in value.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

#[derive(Debug, Clone)]
enum GroupMerge {
    Sum,
    Count,
    Min,
    Max,
    Avg {
        sum: String,
        count: String,
    },
    Generic {
        op: String,
        arg: Value,
        hidden: String,
    },
}

#[derive(Debug, Clone)]
struct GroupPlan {
    field: String,
    merge: GroupMerge,
}

fn merge_filter(doc: &Value, on: &[String]) -> Result<Value> {
    let object = doc
        .as_object()
        .ok_or_else(|| Error::Query("$merge source row must be an object".into()))?;
    let mut filter = Map::new();
    for field in on {
        let value = object
            .get(field)
            .cloned()
            .ok_or_else(|| Error::Query(format!("$merge source row lacks `{field}`")))?;
        filter.insert(field.clone(), value);
    }
    Ok(Value::Object(filter))
}

/// Deterministic k-way merge cursor over per-shard `_id` keyset pages.
///
/// Each shard keeps at most one page in memory. The cursor yields the same
/// global `_id` order as sorting the full materialized vector, but never holds
/// the full logical collection.
struct ShardPageCursor<'a> {
    sharded: &'a ShardedCollection,
    filter: Value,
    projection: Option<Value>,
    cursors: Vec<ShardPageCursorState>,
}

struct ShardPageCursorState {
    shard: usize,
    after: Option<Value>,
    rows: VecDeque<Value>,
    done: bool,
}

const SHARD_STREAM_PAGE: usize = 65536;

impl<'a> ShardPageCursor<'a> {
    fn new(
        sharded: &'a ShardedCollection,
        filter: Value,
        projection: Option<Value>,
    ) -> Result<Self> {
        let mut cursors = Vec::with_capacity(sharded.stores.len());
        for shard in 0..sharded.stores.len() {
            let rows = sharded.find_id_page(
                shard,
                &filter,
                None,
                SHARD_STREAM_PAGE,
                projection.as_ref(),
            )?;
            let done = rows.is_empty();
            cursors.push(ShardPageCursorState {
                shard,
                after: None,
                rows: VecDeque::from(rows),
                done,
            });
        }
        Ok(Self {
            sharded,
            filter,
            projection,
            cursors,
        })
    }

    fn advance(&mut self, index: usize) -> Result<()> {
        if self.cursors[index].done || !self.cursors[index].rows.is_empty() {
            return Ok(());
        }
        let shard = self.cursors[index].shard;
        let after = self.cursors[index].after.clone();
        let page = self.sharded.find_id_page(
            shard,
            &self.filter,
            after.as_ref(),
            SHARD_STREAM_PAGE,
            self.projection.as_ref(),
        )?;
        let state = &mut self.cursors[index];
        if page.is_empty() {
            state.done = true;
        } else {
            state.rows = VecDeque::from(page);
        }
        Ok(())
    }
}

impl crate::aggregate::RowCursor for ShardPageCursor<'_> {
    fn next_row(&mut self) -> Result<Option<Value>> {
        for index in 0..self.cursors.len() {
            self.advance(index)?;
        }
        let mut best: Option<usize> = None;
        for index in 0..self.cursors.len() {
            let Some(doc) = self.cursors[index].rows.front() else {
                continue;
            };
            if best.is_none_or(|current| {
                compare_id_values(
                    doc.get("_id"),
                    self.cursors[current]
                        .rows
                        .front()
                        .and_then(|row| row.get("_id")),
                )
                .is_lt()
            }) {
                best = Some(index);
            }
        }
        let Some(index) = best else { return Ok(None) };
        let doc = self.cursors[index]
            .rows
            .pop_front()
            .expect("selected cursor is non-empty");
        self.cursors[index].after = doc.get("_id").cloned();
        SHARDED_AGG_STREAMED_DOCS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self
            .cursors
            .iter()
            .map(|cursor| cursor.rows.len())
            .sum::<usize>()
            .is_multiple_of(4096)
        {
            crate::memory::check("sharded_aggregate_stream")?;
        }
        Ok(Some(doc))
    }
}

fn pipeline_requires_stream_plan(pipeline: &[Value]) -> bool {
    let mut group_seen = false;
    let mut match_count = 0usize;
    let mut project_count = 0usize;
    for stage in pipeline {
        let Some(object) = stage.as_object() else {
            return true;
        };
        let Some((name, _)) = object.iter().next() else {
            return true;
        };
        match name.as_str() {
            "$match" if !group_seen && match_count == 0 => match_count += 1,
            "$project" if !group_seen && project_count == 0 => project_count += 1,
            "$group" if !group_seen => group_seen = true,
            "$sort" | "$skip" | "$limit" if group_seen => {}
            _ => return true,
        }
    }
    // A projection before `$group` changes the group key/inputs. The
    // mergeable group path only receives filter/group/sort/skip/limit, so it
    // must not silently ignore the projection: route it through the streaming
    // plan, which applies the real prefix before grouping.
    group_seen && project_count > 0
}

fn generic_push_value(op: &str, arg: &Value) -> Result<Value> {
    let required = |name: &str| {
        arg.get(name)
            .cloned()
            .ok_or_else(|| Error::Query(format!("{op} requires `{name}`")))
    };
    match op {
        "$percentile" | "$histogram" => required("input"),
        "$vwap" => Ok(json!({"price": required("price")?, "volume": required("volume")?})),
        "$corr" | "$covariance" | "$regression" => {
            Ok(json!({"x": required("x")?, "y": required("y")?}))
        }
        "$counterAgg" | "$gaugeAgg" => {
            Ok(json!({"value": required("input")?, "time": required("time")?}))
        }
        _ => Ok(arg.clone()),
    }
}

/// Over-approximate projection for a `$group` specification.
///
/// Every `$-leaf` string under `$group._id` and under the accumulator argument
/// is treated as a required field. `$$`-prefixed variables are not document
/// fields and are skipped. `_id` is always included because the k-way merge
/// orders shards by it. Extra fields only cost bytes; a missing field would
/// corrupt the accumulator result.
pub(crate) fn projection_for_group(group: &Value) -> Option<Value> {
    fn collect(value: &Value, fields: &mut std::collections::BTreeSet<String>) -> bool {
        match value {
            Value::String(text) => {
                if text == "$$ROOT" || text == "$$CURRENT" {
                    // The accumulator observes the whole input document, so a
                    // top-level inclusion projection would silently truncate
                    // its pushed/first/last value. Ask for every field.
                    return false;
                }
                if let Some(field) = text.strip_prefix('$') {
                    if !field.is_empty() && !field.starts_with('$') {
                        fields.insert(field.to_string());
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    if !collect(item, fields) {
                        return false;
                    }
                }
            }
            Value::Object(object) => {
                for value in object.values() {
                    if !collect(value, fields) {
                        return false;
                    }
                }
            }
            _ => {}
        }
        true
    }

    let mut fields = std::collections::BTreeSet::from(["_id".to_string()]);
    if let Some(object) = group.as_object() {
        for spec in object.values() {
            if !collect(spec, &mut fields) {
                return None;
            }
        }
    }
    Some(Value::Object(Map::from_iter(
        fields.into_iter().map(|field| (field, Value::from(1))),
    )))
}

fn native_group_field_specs(group: &Value) -> Result<BTreeMap<String, (String, Value)>> {
    let object = group
        .as_object()
        .ok_or_else(|| Error::Query("$group must be an object".into()))?;
    let mut specs = BTreeMap::new();
    for (field, spec) in object {
        if field == "_id" {
            continue;
        }
        let accumulator = spec
            .as_object()
            .filter(|value| value.len() == 1)
            .ok_or_else(|| Error::Query(format!("$group accumulator `{field}` invalid")))?;
        let (op, arg) = accumulator.iter().next().expect("one accumulator");
        specs.insert(field.clone(), (op.clone(), arg.clone()));
    }
    Ok(specs)
}

fn group_accumulator_names(group: &Value) -> Result<Vec<String>> {
    let object = group
        .as_object()
        .ok_or_else(|| Error::Query("$group must be an object".into()))?;
    let mut ops = Vec::new();
    for (field, spec) in object {
        if field == "_id" {
            continue;
        }
        let spec = spec.as_object().ok_or_else(|| {
            Error::Query(format!("$group accumulator `{field}` must be an object"))
        })?;
        if spec.len() != 1 {
            return Err(Error::Query(format!(
                "$group accumulator `{field}` must contain exactly one operator"
            )));
        }
        ops.push(spec.keys().next().expect("one accumulator").clone());
    }
    Ok(ops)
}

const NATIVE_SIDECAR_ENABLED: &[&str] = &[
    "$first",
    "$last",
    "$percentile",
    "$median",
    "$stdDevPop",
    "$stdDevSamp",
    "$histogram",
    "$counterAgg",
    "$gaugeAgg",
    "$vwap",
    "$corr",
    "$covariance",
    "$regression",
];

fn is_native_group_accumulator(op: &str) -> bool {
    NATIVE_SIDECAR_ENABLED.contains(&op)
}

fn build_group_plan(group: &Value) -> Result<(Value, Vec<GroupPlan>)> {
    let object = group
        .as_object()
        .ok_or_else(|| Error::Query("$group must be an object".into()))?;
    let mut partial = Map::new();
    let mut plans = Vec::new();
    let mut hidden = 0usize;
    for (field, spec) in object {
        if field == "_id" {
            partial.insert(field.clone(), spec.clone());
            continue;
        }
        let spec = spec.as_object().ok_or_else(|| {
            Error::Query(format!("$group accumulator `{field}` must be an object"))
        })?;
        if spec.len() != 1 {
            return Err(Error::Query(format!(
                "$group accumulator `{field}` must contain exactly one operator"
            )));
        }
        let (op, value) = spec.iter().next().expect("one accumulator");
        let merge = match op.as_str() {
            "$sum" => {
                partial.insert(field.clone(), json!({"$sum": value}));
                GroupMerge::Sum
            }
            "$count" => {
                partial.insert(field.clone(), json!({"$sum": 1}));
                GroupMerge::Count
            }
            "$min" => {
                partial.insert(field.clone(), json!({"$min": value}));
                GroupMerge::Min
            }
            "$max" => {
                partial.insert(field.clone(), json!({"$max": value}));
                GroupMerge::Max
            }
            "$avg" => {
                let sum = format!("__nonodb_avg_sum_{hidden}_{field}");
                let count = format!("__nonodb_avg_count_{hidden}_{field}");
                hidden += 1;
                // Count all input rows here; this is the same denominator for
                // the common numeric-field average and avoids a second scan.
                partial.insert(sum.clone(), json!({"$sum": value}));
                partial.insert(
                    count.clone(),
                    json!({"$sum": {"$cond": [{"$in": [{"$type": value}, ["int", "long", "double", "decimal"]]}, 1, 0]}}),
                );
                GroupMerge::Avg { sum, count }
            }
            other => {
                let hidden = format!("__nonodb_generic_{hidden}_{field}");
                let push = generic_push_value(other, value)?;
                partial.insert(
                    hidden.clone(),
                    json!({"$push": {"id": "$_id", "value": push}}),
                );
                GroupMerge::Generic {
                    op: other.to_string(),
                    arg: value.clone(),
                    hidden,
                }
            }
        };
        plans.push(GroupPlan {
            field: field.clone(),
            merge,
        });
    }
    if !partial.contains_key("_id") {
        return Err(Error::Query("$group requires `_id`".into()));
    }
    Ok((Value::Object(partial), plans))
}

fn number(value: Option<&Value>) -> f64 {
    value.and_then(crate::numeric::as_f64).unwrap_or(0.0)
}

/// Adds two partial sums without losing Decimal128 exactness: when either
/// side is a Decimal128 value the merged sum stays a Decimal128 (via exact
/// BigDecimal addition) instead of collapsing through f64 (or to zero, which
/// is what `Value::as_f64` yields for a `$numberDecimal` object).
fn add_numeric_values(left: Option<&Value>, right: Option<&Value>) -> Value {
    let left_decimal = left.is_some_and(crate::numeric::is_decimal);
    let right_decimal = right.is_some_and(crate::numeric::is_decimal);
    if left_decimal || right_decimal {
        let mut total = bigdecimal::BigDecimal::from(0);
        for value in [left, right].into_iter().flatten() {
            if let Some(number) = crate::numeric::as_bigdecimal(value) {
                total += number;
            }
        }
        crate::numeric::decimal_value(&total).unwrap_or_else(|_| json!(0))
    } else {
        crate::aggregate::number_value(number(left) + number(right))
    }
}

fn merge_group_row(
    existing: &mut Value,
    incoming: &Map<String, Value>,
    plans: &[GroupPlan],
) -> Result<()> {
    let object = existing
        .as_object_mut()
        .ok_or_else(|| Error::Query("group result must be an object".into()))?;
    for plan in plans {
        match &plan.merge {
            GroupMerge::Sum => {
                let total = add_numeric_values(object.get(&plan.field), incoming.get(&plan.field));
                object.insert(plan.field.clone(), total);
            }
            GroupMerge::Count => {
                let total = number(object.get(&plan.field)) + number(incoming.get(&plan.field));
                object.insert(plan.field.clone(), crate::aggregate::number_value(total));
            }
            GroupMerge::Min => {
                if let Some(value) = incoming.get(&plan.field).filter(|value| !value.is_null()) {
                    if object
                        .get(&plan.field)
                        .filter(|current| !current.is_null())
                        .is_none_or(|current| {
                            crate::aggregate::compare_value(value, current).is_lt()
                        })
                    {
                        object.insert(plan.field.clone(), value.clone());
                    }
                }
            }
            GroupMerge::Max => {
                if let Some(value) = incoming.get(&plan.field).filter(|value| !value.is_null()) {
                    if object
                        .get(&plan.field)
                        .filter(|current| !current.is_null())
                        .is_none_or(|current| {
                            crate::aggregate::compare_value(value, current).is_gt()
                        })
                    {
                        object.insert(plan.field.clone(), value.clone());
                    }
                }
            }
            GroupMerge::Avg { sum, count } => {
                let sum_value = add_numeric_values(object.get(sum), incoming.get(sum));
                let count_value = number(object.get(count)) + number(incoming.get(count));
                object.insert(sum.clone(), sum_value);
                object.insert(count.clone(), crate::aggregate::number_value(count_value));
            }
            GroupMerge::Generic { hidden, .. } => {
                let existing_values = object
                    .get_mut(hidden)
                    .and_then(Value::as_array_mut)
                    .ok_or_else(|| Error::Query("generic group state is not an array".into()))?;
                let incoming_values = incoming
                    .get(hidden)
                    .and_then(Value::as_array)
                    .ok_or_else(|| Error::Query("generic group partial is not an array".into()))?;
                let bytes = serde_json::to_vec(incoming_values)?.len() as u64;
                crate::memory::check_estimate("sharded_group_merge", bytes)?;
                let limit = std::env::var("NONODB_SHARD_GROUP_MAX_VALUES")
                    .ok()
                    .and_then(|value| value.parse::<usize>().ok())
                    .filter(|value| *value > 0)
                    .unwrap_or_else(crate::aggregate::max_docs);
                let total = existing_values.len().saturating_add(incoming_values.len());
                if total > limit {
                    return Err(Error::ResourceExhausted(format!(
                        "sharded_group_merge: {total} values exceed NONODB_SHARD_GROUP_MAX_VALUES ({limit}); narrow the group key or raise the limit"
                    )));
                }
                existing_values.extend(incoming_values.iter().cloned());
            }
        }
    }
    Ok(())
}

/// Strips trailing `SKIP n` / `LIMIT n` clauses so they can be applied to the
/// merged cross-shard row set instead of once per shard.
type CypherWindow = (String, Option<usize>, Option<usize>, Vec<(String, bool)>);

fn split_global_cypher_window(query: &str) -> CypherWindow {
    let mut words: Vec<&str> = query.split_whitespace().collect();
    let mut limit = None;
    let mut skip = None;
    loop {
        if words.len() < 2 {
            break;
        }
        let keyword = words[words.len() - 2].to_ascii_uppercase();
        let value = words[words.len() - 1].parse::<usize>().ok();
        let Some(value) = value else { break };
        match keyword.as_str() {
            "LIMIT" if limit.is_none() => {
                limit = Some(value);
                words.truncate(words.len() - 2);
            }
            "SKIP" if skip.is_none() => {
                skip = Some(value);
                words.truncate(words.len() - 2);
            }
            _ => break,
        }
    }
    let mut order = Vec::new();
    if let Some(index) = words.windows(2).rposition(|window| {
        window[0].eq_ignore_ascii_case("ORDER") && window[1].eq_ignore_ascii_case("BY")
    }) {
        let spec = words[index + 2..].join(" ");
        for part in spec.split(',') {
            let mut fields = part.split_whitespace();
            if let Some(field) = fields.next() {
                let field = field.trim_matches(|c| c == '`').to_string();
                let ascending = !fields
                    .next()
                    .is_some_and(|direction| direction.eq_ignore_ascii_case("DESC"));
                order.push((field, ascending));
            }
        }
        words.truncate(index);
    }
    (words.join(" "), limit, skip, order)
}

fn compare_id_values(left: Option<&Value>, right: Option<&Value>) -> std::cmp::Ordering {
    let left = left.unwrap_or(&Value::Null);
    let right = right.unwrap_or(&Value::Null);
    crate::aggregate::compare_value(left, right).then_with(|| {
        // `compare_value` is a total order, so this is only reachable for two
        // distinct representations of the same value; keep it deterministic.
        left.to_string().cmp(&right.to_string())
    })
}

fn value_sort_key(value: &Value) -> String {
    match value {
        Value::Number(number) => format!("{number:020}"),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn merge_graph_values(values: Vec<Value>) -> Value {
    let mut arrays = Vec::new();
    let columns = values
        .first()
        .and_then(|value| value.get("columns"))
        .cloned()
        .unwrap_or_else(|| Value::Array(Vec::new()));
    let row_shape = !values.is_empty()
        && values
            .iter()
            .all(|value| value.get("rows").is_some_and(Value::is_array));
    if row_shape {
        for value in &values {
            if let Some(Value::Array(items)) = value.get("rows") {
                arrays.extend(items.iter().cloned());
            }
        }
    } else if values.iter().all(Value::is_array) {
        for value in values {
            if let Value::Array(items) = value {
                arrays.extend(items);
            }
        }
    } else if values
        .iter()
        .all(|value| value.get("items").is_some_and(Value::is_array))
    {
        let mut items = Vec::new();
        let mut nodes = 0u64;
        let mut edges = 0u64;
        let mut truncated = false;
        for value in &values {
            if let Some(Value::Array(part)) = value.get("items") {
                items.extend(part.iter().cloned());
            }
            nodes += value.get("nodes").and_then(Value::as_u64).unwrap_or(0);
            edges += value.get("edges").and_then(Value::as_u64).unwrap_or(0);
            truncated |= value
                .get("truncated")
                .and_then(Value::as_bool)
                .unwrap_or(false);
        }
        let mut seen = HashSet::new();
        items.retain(|item| seen.insert(item.to_string()));
        return json!({"items": items, "nodes": nodes, "edges": edges, "truncated": truncated});
    } else {
        return values.into_iter().next().unwrap_or(Value::Null);
    }
    let mut seen = HashSet::new();
    arrays.retain(|item| seen.insert(item.to_string()));
    if row_shape {
        return json!({"columns": columns, "rows": arrays, "row_count": arrays.len(), "truncated": false});
    }
    Value::Array(arrays)
}

fn finalize_group_row(row: &mut Value, plans: &[GroupPlan]) -> Result<()> {
    let object = row
        .as_object_mut()
        .ok_or_else(|| Error::Query("group result must be an object".into()))?;
    for plan in plans {
        match &plan.merge {
            GroupMerge::Avg { sum, count } => {
                let denominator = number(object.get(count));
                let sum_value = object.get(sum).cloned();
                let value = if denominator == 0.0 {
                    Value::Null
                } else if sum_value.as_ref().is_some_and(crate::numeric::is_decimal) {
                    let sum_dec = sum_value
                        .as_ref()
                        .and_then(crate::numeric::as_bigdecimal)
                        .unwrap_or_else(|| bigdecimal::BigDecimal::from(0));
                    let count_dec = bigdecimal::BigDecimal::from(denominator as i64);
                    crate::numeric::decimal_value(&(sum_dec / count_dec)).unwrap_or(Value::Null)
                } else {
                    crate::aggregate::number_value(number(sum_value.as_ref()) / denominator)
                };
                object.insert(plan.field.clone(), value);
                object.remove(sum);
                object.remove(count);
            }
            GroupMerge::Generic { op, arg, hidden } => {
                let mut envelopes = object
                    .remove(hidden)
                    .and_then(|value| value.as_array().cloned())
                    .ok_or_else(|| Error::Query("generic group state is not an array".into()))?;
                envelopes.sort_by(|left, right| compare_id_values(left.get("id"), right.get("id")));
                let values = envelopes
                    .into_iter()
                    .map(|mut envelope| {
                        envelope
                            .as_object_mut()
                            .and_then(|object| object.remove("value"))
                            .unwrap_or(Value::Null)
                    })
                    .collect();
                let value = crate::aggregate::finish_accumulator(op, arg, values)?;
                object.insert(plan.field.clone(), value);
            }
            _ => {}
        }
    }
    Ok(())
}

/// K-way merge of per-shard sorted pages using the shared document comparator.
///
/// Each shard has already been limited to `skip + limit`, so only that many
/// candidates per shard are materialized. The heap emits the global prefix in
/// order and the global skip is applied exactly once here.
fn merge_sorted_shards(
    shards: Vec<Vec<Value>>,
    sort: &[(String, i32)],
    skip: usize,
    limit: Option<usize>,
) -> Result<Vec<Value>> {
    use std::cmp::Ordering;
    use std::collections::BinaryHeap;

    struct MergeItem<'a> {
        doc: Value,
        shard: usize,
        sort: &'a [(String, i32)],
    }

    impl PartialEq for MergeItem<'_> {
        fn eq(&self, other: &Self) -> bool {
            self.cmp(other) == Ordering::Equal
        }
    }

    impl Eq for MergeItem<'_> {}

    impl PartialOrd for MergeItem<'_> {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    impl Ord for MergeItem<'_> {
        fn cmp(&self, other: &Self) -> Ordering {
            // Reversed for a min-heap. `compare_docs` already ends with the
            // ascending `_id` tie-breaker, and the shard id only keeps the
            // ordering deterministic for duplicate ids.
            crate::collection::compare_docs(&other.doc, &self.doc, self.sort)
                .then_with(|| other.shard.cmp(&self.shard))
        }
    }

    let output_limit = limit.unwrap_or(usize::MAX);
    if output_limit == 0 {
        return Ok(Vec::new());
    }
    let mut iterators: Vec<_> = shards.into_iter().map(Vec::into_iter).collect();
    let mut heap = BinaryHeap::new();
    for (shard, iterator) in iterators.iter_mut().enumerate() {
        if let Some(doc) = iterator.next() {
            heap.push(MergeItem { doc, shard, sort });
        }
    }
    let mut seen = 0usize;
    let mut out = Vec::with_capacity(output_limit.min(1024));
    while let Some(item) = heap.pop() {
        if seen >= skip {
            out.push(item.doc);
            if out.len() >= output_limit {
                break;
            }
        }
        seen = seen.saturating_add(1);
        if seen.is_multiple_of(4096) {
            crate::memory::check("sharded_find_sort")?;
        }
        if let Some(doc) = iterators[item.shard].next() {
            heap.push(MergeItem {
                doc,
                shard: item.shard,
                sort,
            });
        }
    }
    Ok(out)
}

/// Bounded row batch used by the reshard scanner. The scanner never
/// materializes a whole shard: it walks `_id` keysets of this size.
const RESHARD_BATCH: usize = 512;

/// Outcome of an add-shard, resume or rollback operation.
#[derive(Debug, Clone, Serialize)]
pub struct ReshardReport {
    pub name: String,
    pub operation: String,
    pub resumed: bool,
    pub catalog_version_before: u64,
    pub catalog_version_after: u64,
    pub routing_epoch_before: u64,
    pub routing_epoch_after: u64,
    pub shards_before: usize,
    pub shards_after: usize,
    pub moved_documents: u64,
    pub phase: String,
    pub state: String,
}

impl ReshardReport {
    pub fn to_value(&self) -> Value {
        json!({
            "name": self.name,
            "operation": self.operation,
            "resumed": self.resumed,
            "catalog_version_before": self.catalog_version_before,
            "catalog_version_after": self.catalog_version_after,
            "routing_epoch_before": self.routing_epoch_before,
            "routing_epoch_after": self.routing_epoch_after,
            "shards_before": self.shards_before,
            "shards_after": self.shards_after,
            "moved_documents": self.moved_documents,
            "phase": self.phase,
            "state": self.state,
        })
    }
}

fn reshard_busy(catalog: &ShardCatalog, state: &str) -> Error {
    Error::CatalogBusy {
        name: catalog.name.clone(),
        catalog_version: catalog.version,
        state: state.to_string(),
    }
}

/// Test-only interruption point. The journal is already durable when this
/// returns an error, so the next `resume_reshard` exercises the real recovery.
fn reshard_stop_phase() -> Option<String> {
    std::env::var("NONODB_RESHARD_STOP_PHASE")
        .ok()
        .filter(|phase| !phase.is_empty())
}

fn stop_reshard_at(phase: &str, name: &str) -> Result<()> {
    if reshard_stop_phase().as_deref() == Some(phase) {
        return Err(Error::Query(format!(
            "injected reshard interruption after phase `{phase}` for `{name}` (test failpoint)"
        )));
    }
    Ok(())
}

/// Walks one shard in bounded `_id` keysets. `each` sees at most
/// [`RESHARD_BATCH`] documents and must not depend on the read transaction
/// staying open after it returns.
fn scan_shard_batches(
    collection: &crate::Collection<'_>,
    mut each: impl FnMut(&[Value]) -> Result<()>,
) -> Result<()> {
    let mut last: Option<Value> = None;
    loop {
        let filter = match &last {
            Some(id) => json!({"_id": {"$gt": id}}),
            None => json!({}),
        };
        let rows = collection.find(&FindQuery {
            filter,
            sort: vec![("_id".to_string(), 1)],
            limit: Some(RESHARD_BATCH),
            ..Default::default()
        })?;
        if rows.is_empty() {
            break;
        }
        let mut next = last.clone();
        for doc in &rows {
            let id = doc.get("_id").ok_or(Error::InvalidId)?;
            crate::id::key_from_value(id).ok_or(Error::InvalidId)?;
            next = Some(id.clone());
        }
        each(&rows)?;
        last = next;
        if rows.len() < RESHARD_BATCH {
            break;
        }
        crate::memory::check("shard_reshard_scan")?;
    }
    Ok(())
}

fn copy_shard_indexes(
    source: &crate::Collection<'_>,
    target: &crate::Collection<'_>,
) -> Result<()> {
    let existing: HashSet<String> = target
        .list_index_defs()?
        .into_iter()
        .map(|def| def.name())
        .collect();
    let specs: Vec<IndexSpec> = source
        .list_index_defs()?
        .into_iter()
        .filter(|def| !existing.contains(&def.name()))
        .map(|def| IndexSpec {
            fields: def.effective_fields(),
            name: def.name(),
            directions: def.directions(),
            unique: def.unique,
            sparse: def.sparse,
            partial_filter_expression: def.partial_filter_expression.clone(),
            include: def.include.clone(),
            geo: def.geo,
        })
        .collect();
    if !specs.is_empty() {
        target.create_indexes(&specs)?;
    }

    let rtxn = source.read_txn()?;
    let search_defs = source.search_index_defs_in(&rtxn)?;
    let vector_defs = source.list_vector_indexes_in(&rtxn)?;
    rtxn.commit()?;
    let text: HashSet<String> = target.list_text_indexes()?.into_iter().collect();
    let fuzzy: HashSet<String> = target.list_fuzzy_indexes()?.into_iter().collect();
    for def in search_defs {
        let present = match def.kind {
            SearchKind::Text => text.contains(&def.name),
            SearchKind::Fuzzy => fuzzy.contains(&def.name),
        };
        if !present {
            target.create_search_index(&def)?;
        }
    }
    let vectors: HashSet<String> = target
        .list_vector_indexes()?
        .into_iter()
        .map(|def| def.field)
        .collect();
    for def in vector_defs {
        if !vectors.contains(&def.field) {
            target.create_vector_index(&def.field, def.dims, def.metric)?;
        }
    }
    Ok(())
}

fn ensure_new_shard(
    database_root: &Path,
    catalog: &ShardCatalog,
    migration: &ShardMigration,
    source_collection: Option<&crate::Collection<'_>>,
) -> Result<Store> {
    let path = catalog.shard_path(database_root, &migration.added);
    std::fs::create_dir_all(&path)?;
    let store = Store::open_with_map_size(&path, catalog.map_size)?;
    let fresh = store.columnar_settings(&catalog.collection)?.is_none();
    if fresh {
        store.create_columnar_collection(&catalog.collection, &catalog.settings)?;
    }
    store.ensure_columnar_count(&catalog.collection)?;
    ShardedCollection::apply_metadata(std::slice::from_ref(&store), catalog)?;
    if let Some(source) = source_collection {
        let target = store.collection(&catalog.collection)?;
        copy_shard_indexes(source, &target)?;
    }
    Ok(store)
}

fn add_reshard_step(catalog: &ShardCatalog, added: &ShardEntry) -> Vec<RoutingStep> {
    let mut steps = catalog.routing_steps.clone();
    steps.push(RoutingStep {
        shard_count: added.id + 1,
        shard: added.id,
    });
    steps
}

/// Starts an add-shard operation, or resumes it when a journal already exists.
///
/// The operation only copies documents that the new routing step assigns to
/// the new shard (roughly `1/(N+1)` of the collection). Source copies are kept
/// until every moved document is durable on the new shard, then removed before
/// the single catalog publish. A crash at any point leaves a durable journal
/// that [`resume_reshard`] can finish; no reader ever sees a document twice or
/// loses it because the half-moved topology is `building` and rejects data
/// operations with `catalog_busy`.
pub fn add_shard(root: impl AsRef<Path>, name: &str) -> Result<ReshardReport> {
    let database_root = root.as_ref();
    let collection_root = database_root.join(name);
    let _lock = CatalogLock::acquire(&collection_root)?;
    let mut catalog = read_catalog(&collection_root)?;
    if let Some(migration) = catalog.migration.clone() {
        return resume_with_lock(database_root, name, catalog, migration, true);
    }
    catalog.ensure_writable_topology()?;
    if catalog.is_field_vault() {
        return Err(Error::ShardedUnsupported {
            operation: "add_shard".into(),
            reason: "resharding a vault collection is refused: every shard shares the same \
                     tenant-scoped policy and re-encrypting on copy would need each tenant key"
                .into(),
        });
    }
    if catalog.key != ShardKey::Hash {
        return Err(Error::ShardedUnsupported {
            operation: "add_shard".into(),
            reason: "resharding requires `shard_key: hash`; suffix routing is a test/import helper"
                .into(),
        });
    }
    let before = catalog.clone();
    let id = catalog.shards.len();
    let path = collection_root.join(format!("{SHARD_DIR_PREFIX}{id:04}"));
    if path.exists() {
        return Err(Error::Query(format!(
            "cannot add shard {id}: {} already exists; run shard-repair",
            path.display()
        )));
    }
    let added = ShardEntry {
        id,
        path: ShardCatalog::relative_shard_path(database_root, &path),
        rows: 0,
        state: ShardState::Building,
    };
    catalog.migration = Some(ShardMigration {
        operation: "add_shard".into(),
        previous_shards: id,
        previous_routing_epoch: catalog.routing_epoch,
        added: added.clone(),
        phase: ReshardPhase::Copying,
        copy_done: Vec::new(),
        delete_done: Vec::new(),
        moved_documents: 0,
        started_ms: now_ms(),
    });
    catalog.state = CatalogState::Building;
    publish_catalog(&collection_root, &mut catalog)?;
    let migration = catalog.migration.clone().expect("migration was just set");
    let report = resume_with_lock(database_root, name, catalog, migration, false)?;
    Ok(ReshardReport {
        catalog_version_before: before.version,
        routing_epoch_before: before.routing_epoch,
        shards_before: before.shards.len(),
        ..report
    })
}

/// Resumes an interrupted add-shard or rollback journal.
pub fn resume_reshard(root: impl AsRef<Path>, name: &str) -> Result<ReshardReport> {
    let database_root = root.as_ref();
    let collection_root = database_root.join(name);
    let _lock = CatalogLock::acquire(&collection_root)?;
    let catalog = read_catalog(&collection_root)?;
    let Some(migration) = catalog.migration.clone() else {
        return Err(Error::Query(format!(
            "collection `{name}` has no interrupted reshard to resume"
        )));
    };
    resume_with_lock(database_root, name, catalog, migration, true)
}

fn resume_with_lock(
    database_root: &Path,
    name: &str,
    mut catalog: ShardCatalog,
    migration: ShardMigration,
    resumed: bool,
) -> Result<ReshardReport> {
    let collection_root = database_root.join(name);
    let version_before = catalog.version;
    let epoch_before = catalog.routing_epoch;
    let shards_before = catalog.shards.len();
    let source_paths: Vec<PathBuf> = catalog
        .shards
        .iter()
        .map(|shard| catalog.shard_path(database_root, shard))
        .collect();
    let mut source_stores = Vec::with_capacity(source_paths.len());
    for path in &source_paths {
        source_stores.push(Store::open_with_map_size(path, catalog.map_size)?);
    }
    let source_collections = persistent_collections(&source_stores, &catalog.collection)?;
    let source_first = source_collections.first();

    if migration.operation == "rollback" {
        return finish_rollback(
            database_root,
            name,
            collection_root,
            catalog,
            migration,
            source_stores,
            source_collections,
            version_before,
            epoch_before,
            shards_before,
            resumed,
        );
    }

    let new_store = ensure_new_shard(
        database_root,
        &catalog,
        &migration,
        source_first.map(|collection| collection as &crate::Collection<'_>),
    )?;
    let new_collection = new_store.collection(&catalog.collection)?;
    let steps = add_reshard_step(&catalog, &migration.added);

    if migration.phase == ReshardPhase::Copying {
        for (shard, collection) in source_collections.iter().enumerate() {
            if migration.copy_done.contains(&shard) {
                continue;
            }
            let mut moved_here = 0u64;
            scan_shard_batches(collection, |rows| {
                for doc in rows {
                    let id = doc
                        .get("_id")
                        .and_then(crate::id::key_from_value)
                        .ok_or(Error::InvalidId)?;
                    if catalog.route_hash_with(&id, &steps) != migration.added.id {
                        continue;
                    }
                    if new_collection.find_by_key(&id)?.is_none() {
                        new_collection.insert_one(doc.clone())?;
                        moved_here = moved_here.saturating_add(1);
                    }
                }
                Ok(())
            })?;
            let migration_mut = catalog.migration.as_mut().expect("journal present");
            migration_mut.copy_done.push(shard);
            migration_mut.moved_documents =
                migration_mut.moved_documents.saturating_add(moved_here);
            publish_catalog(&collection_root, &mut catalog)?;
        }
        let migration_mut = catalog.migration.as_mut().expect("journal present");
        migration_mut.phase = ReshardPhase::Deleting;
        publish_catalog(&collection_root, &mut catalog)?;
        stop_reshard_at("copying", name)?;
    }

    // Every copied document is durable. Remove the stale source copies before
    // publishing; if this is interrupted, the journal still points at the old
    // topology and resume deletes the remaining copies first.
    let phase = catalog
        .migration
        .as_ref()
        .map(|migration| migration.phase)
        .unwrap_or(ReshardPhase::Deleting);
    if phase == ReshardPhase::Deleting {
        let copy_done = catalog
            .migration
            .as_ref()
            .map(|migration| migration.copy_done.clone())
            .unwrap_or_default();
        if copy_done.len() != source_collections.len() {
            return Err(Error::Query(format!(
                "reshard journal for `{name}` is corrupt: copy phase incomplete at delete phase"
            )));
        }
        for (shard, collection) in source_collections.iter().enumerate() {
            let done = catalog
                .migration
                .as_ref()
                .map(|migration| migration.delete_done.contains(&shard))
                .unwrap_or(false);
            if done {
                continue;
            }
            scan_shard_batches(collection, |rows| {
                for doc in rows {
                    let id = doc
                        .get("_id")
                        .and_then(crate::id::key_from_value)
                        .ok_or(Error::InvalidId)?;
                    if catalog.route_hash_with(&id, &steps) == migration.added.id {
                        collection.delete(&id_filter(&id), false)?;
                    }
                }
                Ok(())
            })?;
            let migration_mut = catalog.migration.as_mut().expect("journal present");
            migration_mut.delete_done.push(shard);
            publish_catalog(&collection_root, &mut catalog)?;
        }
        stop_reshard_at("deleting", name)?;
    }

    // Publish point: shard list, routing step, epoch and state change together
    // in one durable catalog write. Before this line the old topology is
    // authoritative; after it the new topology is.
    let mut added = catalog
        .migration
        .as_ref()
        .map(|migration| migration.added.clone())
        .ok_or_else(|| Error::Query("reshard journal disappeared before publish".into()))?;
    added.state = ShardState::Active;
    added.rows = new_store
        .columnar_stats(&catalog.collection)?
        .map_or(0, |stats| stats.rows);
    let moved = catalog
        .migration
        .as_ref()
        .map(|migration| migration.moved_documents)
        .unwrap_or(0);
    let previous_routing_epoch = catalog
        .migration
        .as_ref()
        .map(|migration| migration.previous_routing_epoch)
        .unwrap_or(catalog.routing_epoch);
    catalog.shards.push(added.clone());
    catalog.routing_steps.push(RoutingStep {
        shard_count: added.id + 1,
        shard: added.id,
    });
    catalog.routing_epoch = catalog.routing_epoch.saturating_add(1).max(1);
    catalog.state = CatalogState::Active;
    catalog.migration = None;
    match catalog.indexes.as_mut() {
        Some(indexes) => indexes.push(
            source_first
                .map(|collection| collection.list_indexes())
                .transpose()?
                .unwrap_or_default(),
        ),
        None => {
            catalog.indexes = Some(
                source_collections
                    .iter()
                    .map(|collection| collection.list_indexes())
                    .collect::<Result<Vec<_>>>()?
                    .into_iter()
                    .chain(std::iter::once(Vec::new()))
                    .collect(),
            );
        }
    }
    catalog.last_reshard = Some(ReshardRecord {
        added_shard: added,
        previous_shards: shards_before,
        previous_routing_epoch,
        completed_version: catalog.version.saturating_add(1),
    });
    let version_after = publish_catalog_with_reason(&collection_root, &mut catalog, "add-shard")?;
    Ok(ReshardReport {
        name: name.to_string(),
        operation: "add_shard".into(),
        resumed,
        catalog_version_before: version_before,
        catalog_version_after: version_after,
        routing_epoch_before: epoch_before,
        routing_epoch_after: catalog.routing_epoch,
        shards_before,
        shards_after: catalog.shards.len(),
        moved_documents: moved,
        phase: "complete".into(),
        state: catalog.state.as_str().into(),
    })
}

#[allow(clippy::too_many_arguments)]
fn finish_rollback(
    database_root: &Path,
    name: &str,
    collection_root: PathBuf,
    mut catalog: ShardCatalog,
    migration: ShardMigration,
    source_stores: Vec<Store>,
    source_collections: Vec<crate::Collection<'static>>,
    version_before: u64,
    epoch_before: u64,
    shards_before: usize,
    resumed: bool,
) -> Result<ReshardReport> {
    let old_steps: Vec<RoutingStep> = catalog
        .routing_steps
        .iter()
        .filter(|step| step.shard != migration.added.id)
        .cloned()
        .collect();
    let path = catalog.shard_path(database_root, &migration.added);
    let new_store = Store::open_with_map_size(&path, catalog.map_size)?;
    let new_collection = new_store.collection(&catalog.collection)?;
    let mut restored = 0u64;
    scan_shard_batches(&new_collection, |rows| {
        for doc in rows {
            let id = doc
                .get("_id")
                .and_then(crate::id::key_from_value)
                .ok_or(Error::InvalidId)?;
            let target = catalog.route_hash_with(&id, &old_steps);
            if target >= source_collections.len() {
                return Err(Error::Query(format!(
                    "rollback route {target} for `{id}` is outside {} shards",
                    source_collections.len()
                )));
            }
            // A rollback may resurrect an `_id` deleted by the add phase. The
            // columnar upsert path is the only writer that can restore a
            // tombstoned id safely; a plain insert would report duplicate_key.
            let exists = source_collections[target].find_by_key(&id)?.is_some();
            source_collections[target].update_opts(&id_filter(&id), doc, false, true)?;
            if !exists {
                restored = restored.saturating_add(1);
            }
        }
        Ok(())
    })?;

    catalog
        .shards
        .retain(|shard| shard.id != migration.added.id);
    catalog.routing_steps = old_steps;
    catalog.routing_epoch = migration.previous_routing_epoch;
    catalog.state = CatalogState::Active;
    catalog.migration = None;
    catalog.last_reshard = None;
    if let Some(indexes) = catalog.indexes.as_mut() {
        if indexes.len() > catalog.shards.len() {
            indexes.truncate(catalog.shards.len());
        }
    }
    let version_after = publish_catalog_with_reason(&collection_root, &mut catalog, "rollback")?;
    drop(new_store);
    if path.exists() {
        std::fs::remove_dir_all(&path)?;
    }
    let _ = source_stores;
    Ok(ReshardReport {
        name: name.to_string(),
        operation: "rollback".into(),
        resumed,
        catalog_version_before: version_before,
        catalog_version_after: version_after,
        routing_epoch_before: epoch_before,
        routing_epoch_after: catalog.routing_epoch,
        shards_before,
        shards_after: catalog.shards.len(),
        moved_documents: restored,
        phase: "complete".into(),
        state: catalog.state.as_str().into(),
    })
}

/// Rolls back the most recent completed add-shard, or an in-flight one.
///
/// Documents that live on the added shard are copied back to the previous
/// routing before the catalog forgets that shard; a crash resumes the copy.
pub fn rollback_reshard(root: impl AsRef<Path>, name: &str) -> Result<ReshardReport> {
    let database_root = root.as_ref();
    let collection_root = database_root.join(name);
    let _lock = CatalogLock::acquire(&collection_root)?;
    let mut catalog = read_catalog(&collection_root)?;
    match catalog.migration.clone() {
        Some(migration) if migration.operation == "rollback" => {}
        Some(migration) if migration.operation == "add_shard" => {
            // Roll back an in-flight add from whatever phase it stopped in.
            // The new shard holds every copied document; the copy/delete phases
            // are idempotent, so restoring from it is safe in either phase.
            catalog.migration = Some(ShardMigration {
                operation: "rollback".into(),
                previous_shards: migration.previous_shards,
                previous_routing_epoch: migration.previous_routing_epoch,
                added: migration.added,
                phase: ReshardPhase::RollingBack,
                copy_done: Vec::new(),
                delete_done: Vec::new(),
                moved_documents: migration.moved_documents,
                started_ms: now_ms(),
            });
            catalog.state = CatalogState::Building;
            publish_catalog(&collection_root, &mut catalog)?;
        }
        Some(migration) => {
            return Err(reshard_busy(&catalog, migration.phase_label()));
        }
        None => {
            let record = catalog.last_reshard.clone().ok_or_else(|| {
                Error::Query(format!(
                    "collection `{name}` has no completed add-shard to roll back"
                ))
            })?;
            let active = catalog
                .shards
                .iter()
                .any(|shard| shard.id == record.added_shard.id);
            if !active {
                return Err(Error::Query(format!(
                    "collection `{name}` rollback target shard {} is not in the catalog",
                    record.added_shard.id
                )));
            }
            catalog.migration = Some(ShardMigration {
                operation: "rollback".into(),
                previous_shards: record.previous_shards,
                previous_routing_epoch: record.previous_routing_epoch,
                added: record.added_shard,
                phase: ReshardPhase::RollingBack,
                copy_done: Vec::new(),
                delete_done: Vec::new(),
                moved_documents: 0,
                started_ms: now_ms(),
            });
            catalog.state = CatalogState::Building;
            publish_catalog(&collection_root, &mut catalog)?;
        }
    }
    let migration = catalog
        .migration
        .clone()
        .ok_or_else(|| Error::Query("rollback journal disappeared".into()))?;
    resume_with_lock(database_root, name, catalog, migration, true)
}

/// Persists the catalog atomically and durably: write to `catalog.json.tmp`,
/// fsync the file, rename, then fsync the parent directory.
pub fn write_catalog(root: &Path, catalog: &ShardCatalog) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(catalog)?;
    write_catalog_bytes(root, &bytes)
}

/// Writes already-serialized catalog JSON with the same durable protocol as
/// [`write_catalog`]: temp file → `fsync(file)` → `rename` → `fsync(dir)`.
fn write_catalog_bytes(root: &Path, bytes: &[u8]) -> Result<()> {
    let path = root.join(CATALOG_FILE);
    let temporary = root.join(format!("{CATALOG_FILE}.tmp"));
    {
        let mut file = std::fs::File::create(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    // Test-only crash window: lets the kill -9 drill stop between the durable
    // temp file and the atomic rename. Unset in normal operation.
    if let Ok(ms) = std::env::var("NONODB_CATALOG_WRITE_PAUSE_MS") {
        if let Ok(ms) = ms.parse::<u64>() {
            std::thread::sleep(std::time::Duration::from_millis(ms));
        }
    }
    std::fs::rename(&temporary, path)?;
    sync_dir(root)?;
    Ok(())
}

/// Persists a larger map-size floor after an online resize so the next process
/// maps every shard at least as large as its current high-water mark.
///
/// The catalog version is deliberately not bumped: the topology did not change,
/// so an already-cached in-process handle stays current while the next open on
/// disk uses the larger floor. Returns `true` when the catalog changed.
pub fn persist_map_size_floor(collection_root: &Path, size: usize) -> Result<bool> {
    let mut catalog = read_catalog(collection_root)?;
    if size <= catalog.map_size {
        return Ok(false);
    }
    catalog.map_size = size;
    write_catalog(collection_root, &catalog)?;
    Ok(true)
}

/// Persists the catalog after bumping its version. Returns the new version.
pub fn publish_catalog(root: &Path, catalog: &mut ShardCatalog) -> Result<u64> {
    publish_catalog_with_reason(root, catalog, "publish")
}

/// [`publish_catalog`] with an operation label recorded in the catalog version
/// history (`create`, `add-shard`, `reindex`, `restore-shard`, ...).
///
/// Only *stable* catalogs are retained as rollback targets: an intermediate
/// reshard journal (`state: building`, `migration: ...`) is never a version a
/// reader may be sent back to. Recording is best effort on purpose — the
/// catalog write is already durable and authoritative, so a full disk must not
/// turn a successful publish into an error.
pub fn publish_catalog_with_reason(
    root: &Path,
    catalog: &mut ShardCatalog,
    reason: &str,
) -> Result<u64> {
    let version = catalog.next_version();
    let bytes = serde_json::to_vec_pretty(catalog)?;
    write_catalog_bytes(root, &bytes)?;
    if catalog.is_stable_snapshot() {
        if let Err(error) = record_catalog_snapshot(root, &bytes, catalog, reason) {
            eprintln!(
                "warning: catalog version history not recorded for `{}` v{version}: {error}",
                catalog.name
            );
        }
    }
    Ok(version)
}

/// Writes a brand-new catalog (version 1) and records it as the first retained
/// rollback target.
fn record_initial_catalog(root: &Path, catalog: &ShardCatalog, reason: &str) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(catalog)?;
    write_catalog_bytes(root, &bytes)?;
    if catalog.is_stable_snapshot() {
        if let Err(error) = record_catalog_snapshot(root, &bytes, catalog, reason) {
            eprintln!(
                "warning: catalog version history not recorded for `{}` v{}: {error}",
                catalog.name, catalog.version
            );
        }
    }
    Ok(())
}

fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(path)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

/// Reads the on-disk catalog without opening any shard environment.
pub fn read_catalog(root: &Path) -> Result<ShardCatalog> {
    let path = root.join(CATALOG_FILE);
    let bytes = std::fs::read(&path).map_err(|error| {
        Error::Query(format!(
            "sharded catalog {} is missing or unreadable: {error}",
            path.display()
        ))
    })?;
    let catalog: ShardCatalog = serde_json::from_slice(&bytes)?;
    Ok(catalog)
}

// ---------------------------------------------------------------------------
// Catalog version history and rollback (T1b)
// ---------------------------------------------------------------------------

/// Directory below a collection root that retains previous catalog snapshots.
const CATALOG_HISTORY_DIR: &str = "catalog-history";
const CATALOG_HISTORY_INDEX: &str = "index.json";
const CATALOG_HISTORY_SCHEMA: u32 = 1;
/// Hard bound on retained snapshots. The oldest entry (file included) is
/// deleted as soon as a newer one is recorded, so history can never grow
/// without limit no matter how many metadata writes a collection sees.
pub const CATALOG_HISTORY_LIMIT: usize = 8;

fn default_history_schema() -> u32 {
    CATALOG_HISTORY_SCHEMA
}

fn default_history_limit() -> usize {
    CATALOG_HISTORY_LIMIT
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

/// One retained catalog snapshot.
///
/// `checksum` is the SHA-256 of the exact bytes in `file`, so a rollback can
/// prove the snapshot it is about to publish is the one that was recorded.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogHistoryEntry {
    /// Catalog version of the snapshot.
    pub version: u64,
    /// SHA-256 of the snapshot file bytes.
    pub checksum: String,
    /// File name below `<collection>/catalog-history/`.
    pub file: String,
    /// Metadata operation that published this version (`create`,
    /// `add-shard`, `reindex`, `restore-shard`, `rollback-from-vN`, ...).
    pub reason: String,
    pub created_ms: u64,
    pub shards: usize,
    pub routing_epoch: u64,
}

impl CatalogHistoryEntry {
    pub fn to_value(&self) -> Value {
        json!({
            "version": self.version,
            "checksum": self.checksum,
            "file": self.file,
            "reason": self.reason,
            "created_ms": self.created_ms,
            "shards": self.shards,
            "routing_epoch": self.routing_epoch,
        })
    }
}

/// Last completed rollback, kept in the history index for auditability.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogRollbackMarker {
    pub from_version: u64,
    pub to_version: u64,
    pub restored_from_version: u64,
    pub checksum: String,
    pub at_ms: u64,
}

impl CatalogRollbackMarker {
    pub fn to_value(&self) -> Value {
        json!({
            "from_version": self.from_version,
            "to_version": self.to_version,
            "restored_from_version": self.restored_from_version,
            "checksum": self.checksum,
            "at_ms": self.at_ms,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CatalogHistoryIndex {
    #[serde(default = "default_history_schema")]
    schema: u32,
    #[serde(default = "default_history_limit")]
    limit: usize,
    #[serde(default)]
    entries: Vec<CatalogHistoryEntry>,
    #[serde(default)]
    last_rollback: Option<CatalogRollbackMarker>,
}

impl Default for CatalogHistoryIndex {
    fn default() -> Self {
        Self {
            schema: CATALOG_HISTORY_SCHEMA,
            limit: CATALOG_HISTORY_LIMIT,
            entries: Vec::new(),
            last_rollback: None,
        }
    }
}

/// Retained catalog versions of one sharded collection.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogHistoryReport {
    pub name: String,
    /// Version currently published in `catalog.json`.
    pub current_version: u64,
    /// Retention bound (`CATALOG_HISTORY_LIMIT`).
    pub limit: usize,
    pub retained: usize,
    /// Oldest first.
    pub entries: Vec<CatalogHistoryEntry>,
    pub last_rollback: Option<CatalogRollbackMarker>,
}

impl CatalogHistoryReport {
    pub fn to_value(&self) -> Value {
        json!({
            "name": self.name,
            "current_version": self.current_version,
            "limit": self.limit,
            "retained": self.retained,
            "entries": self.entries.iter().map(CatalogHistoryEntry::to_value).collect::<Vec<_>>(),
            "last_rollback": self.last_rollback.as_ref().map(CatalogRollbackMarker::to_value),
        })
    }
}

/// One shard directory that exists on disk but is not part of the restored
/// topology. It is reported, never deleted: it may hold the only copy of the
/// documents an add-shard moved there.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogOrphanShard {
    pub shard: usize,
    pub path: String,
    pub rows: u64,
}

impl CatalogOrphanShard {
    pub fn to_value(&self) -> Value {
        json!({"shard": self.shard, "path": self.path, "rows": self.rows})
    }
}

/// Outcome of [`catalog_rollback`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogRollbackReport {
    pub name: String,
    pub catalog_version_before: u64,
    /// Always `before + 1`: the restored topology is republished under a fresh
    /// version so the `META_DB` registry never sees the topology move backwards.
    pub catalog_version_after: u64,
    /// Version whose topology and definitions were restored.
    pub restored_from_version: u64,
    /// Snapshot checksum that was verified before the publish.
    pub snapshot_checksum: String,
    pub shards_before: usize,
    pub shards_after: usize,
    /// Shard directories left in place that the restored catalog does not
    /// reference (`shard-add` leftovers). They are not deleted and not read.
    pub orphan_shards: Vec<CatalogOrphanShard>,
    /// Always `0`: a catalog rollback writes only `catalog.json` and the
    /// history files.
    pub shard_files_written: usize,
}

impl CatalogRollbackReport {
    pub fn to_value(&self) -> Value {
        json!({
            "name": self.name,
            "catalog_version_before": self.catalog_version_before,
            "catalog_version_after": self.catalog_version_after,
            "restored_from_version": self.restored_from_version,
            "snapshot_checksum": self.snapshot_checksum,
            "shards_before": self.shards_before,
            "shards_after": self.shards_after,
            "orphan_shards": self.orphan_shards.iter().map(CatalogOrphanShard::to_value).collect::<Vec<_>>(),
            "shard_files_written": self.shard_files_written,
        })
    }
}

impl ShardCatalog {
    /// A catalog version that may be retained as a rollback target. Journal
    /// states (`building` with a `migration`) and broken catalogs are skipped:
    /// pointing a reader at a half-moved topology would lose documents.
    pub fn is_stable_snapshot(&self) -> bool {
        self.state == CatalogState::Active && self.migration.is_none() && !self.repair_required
    }
}

fn history_dir(collection_root: &Path) -> PathBuf {
    collection_root.join(CATALOG_HISTORY_DIR)
}

/// Reads the history index. A missing index is an empty history; an
/// unparsable one is a typed refusal, never silently replaced.
fn read_history_index(collection_root: &Path) -> Result<CatalogHistoryIndex> {
    let path = history_dir(collection_root).join(CATALOG_HISTORY_INDEX);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(CatalogHistoryIndex::default())
        }
        Err(error) => {
            return Err(Error::Query(format!(
                "catalog_history_corrupt path={} reason=unreadable detail={error}",
                path.display()
            )))
        }
    };
    let mut index: CatalogHistoryIndex = serde_json::from_slice(&bytes).map_err(|error| {
        Error::Query(format!(
            "catalog_history_corrupt path={} reason=invalid_json detail={error}",
            path.display()
        ))
    })?;
    index
        .entries
        .sort_by_key(|entry| (entry.version, entry.created_ms));
    if index.limit == 0 {
        index.limit = CATALOG_HISTORY_LIMIT;
    }
    Ok(index)
}

/// Like [`read_history_index`], but a corrupt index is moved aside and the
/// history restarts empty. Used only by the writer path: a publish must not
/// fail because bookkeeping from an older build is unreadable.
fn read_history_index_for_write(collection_root: &Path) -> Result<CatalogHistoryIndex> {
    match read_history_index(collection_root) {
        Ok(index) => Ok(index),
        Err(_) => {
            let path = history_dir(collection_root).join(CATALOG_HISTORY_INDEX);
            if path.is_file() {
                let aside = history_dir(collection_root)
                    .join(format!("{CATALOG_HISTORY_INDEX}.corrupt-{}", now_ms()));
                let _ = std::fs::rename(&path, aside);
            }
            Ok(CatalogHistoryIndex::default())
        }
    }
}

fn write_history_index(collection_root: &Path, index: &CatalogHistoryIndex) -> Result<()> {
    let dir = history_dir(collection_root);
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(CATALOG_HISTORY_INDEX);
    let temporary = dir.join(format!("{CATALOG_HISTORY_INDEX}.tmp"));
    let bytes = serde_json::to_vec_pretty(index)?;
    {
        let mut file = std::fs::File::create(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    std::fs::rename(&temporary, &path)?;
    sync_dir(&dir)?;
    Ok(())
}

/// Retains one catalog snapshot and trims the history to
/// [`CATALOG_HISTORY_LIMIT`] entries.
fn record_catalog_snapshot(
    collection_root: &Path,
    bytes: &[u8],
    catalog: &ShardCatalog,
    reason: &str,
) -> Result<()> {
    let mut index = read_history_index_for_write(collection_root)?;
    let checksum = sha256_hex(bytes);
    // The exact same catalog bytes are already the newest retained snapshot.
    if index
        .entries
        .last()
        .is_some_and(|last| last.checksum == checksum)
    {
        return Ok(());
    }
    let dir = history_dir(collection_root);
    std::fs::create_dir_all(&dir)?;
    let file = format!(
        "v{:020}-{}.json",
        catalog.version,
        &checksum[..12.min(checksum.len())]
    );
    {
        let mut handle = std::fs::File::create(dir.join(&file))?;
        handle.write_all(bytes)?;
        handle.sync_all()?;
    }
    sync_dir(&dir)?;
    index.entries.push(CatalogHistoryEntry {
        version: catalog.version,
        checksum,
        file,
        reason: reason.to_string(),
        created_ms: now_ms(),
        shards: catalog.shards.len(),
        routing_epoch: catalog.routing_epoch,
    });
    // Snapshots are identified by checksum, not by version alone: a publisher
    // that republishes a catalog from a stale in-memory version (the index
    // path does) still yields two distinct, verifiable snapshots.
    index
        .entries
        .sort_by_key(|entry| (entry.version, entry.created_ms));
    index.limit = CATALOG_HISTORY_LIMIT;
    while index.entries.len() > index.limit {
        let removed = index.entries.remove(0);
        let kept = index.entries.iter().any(|entry| entry.file == removed.file);
        if !kept {
            let _ = std::fs::remove_file(dir.join(&removed.file));
        }
    }
    write_history_index(collection_root, &index)
}

/// Retained catalog versions of `<database_root>/<name>`.
///
/// Metadata only: reads `catalog.json` and the history index, never opens a
/// shard environment and never writes anything.
pub fn catalog_history(root: impl AsRef<Path>, name: &str) -> Result<CatalogHistoryReport> {
    let collection_root = root.as_ref().join(name);
    let catalog = read_catalog(&collection_root)?;
    let index = read_history_index(&collection_root)?;
    Ok(CatalogHistoryReport {
        name: catalog.name.clone(),
        current_version: catalog.version,
        limit: index.limit.clamp(1, CATALOG_HISTORY_LIMIT),
        retained: index.entries.len(),
        entries: index.entries,
        last_rollback: index.last_rollback,
    })
}

/// Validates one retained snapshot against the collection definitions and the
/// shard directories on disk before it may be republished.
fn validate_rollback_target(
    database_root: &Path,
    current: &ShardCatalog,
    snapshot: &ShardCatalog,
) -> Result<()> {
    let name = &snapshot.name;
    let version = snapshot.version;
    let incompatible = |reason: &str, detail: String| {
        Error::Query(format!(
            "catalog_version_incompatible name={name} version={version} reason={reason} detail={detail}"
        ))
    };
    if snapshot.schema > CATALOG_SCHEMA {
        return Err(incompatible(
            "unsupported_schema",
            format!("schema={} max={CATALOG_SCHEMA}", snapshot.schema),
        ));
    }
    if snapshot.name != current.name {
        return Err(incompatible(
            "name_mismatch",
            format!("snapshot={} catalog={}", snapshot.name, current.name),
        ));
    }
    if !snapshot.is_stable_snapshot() {
        return Err(incompatible(
            "not_active",
            format!(
                "state={} migration={} repair_required={}",
                snapshot.state.as_str(),
                snapshot
                    .migration
                    .as_ref()
                    .map(|migration| migration.phase_label().to_string())
                    .unwrap_or_else(|| "none".into()),
                snapshot.repair_required
            ),
        ));
    }
    if snapshot.collection != current.collection {
        return Err(incompatible(
            "collection_mismatch",
            format!(
                "snapshot={} catalog={}",
                snapshot.collection, current.collection
            ),
        ));
    }
    if snapshot.profile != current.profile {
        return Err(incompatible(
            "profile_mismatch",
            format!("snapshot={} catalog={}", snapshot.profile, current.profile),
        ));
    }
    if snapshot.is_native_timeseries() != current.is_native_timeseries() {
        return Err(incompatible(
            "timeseries_mismatch",
            format!(
                "snapshot_native_timeseries={} catalog_native_timeseries={}",
                snapshot.is_native_timeseries(),
                current.is_native_timeseries()
            ),
        ));
    }
    if snapshot.key != current.key {
        return Err(incompatible(
            "shard_key_mismatch",
            format!("snapshot={:?} catalog={:?}", snapshot.key, current.key),
        ));
    }
    if snapshot.shards.is_empty() {
        return Err(incompatible(
            "no_shards",
            "snapshot records 0 shards".into(),
        ));
    }
    // Presence + routing topology of every recorded shard. This is the same
    // metadata check the daemon runs at startup, so a snapshot that would be
    // refused on the next open is refused here instead.
    snapshot
        .validate(database_root)
        .map_err(|error| incompatible("shard_layout", error.to_string()))?;
    // The physical shard kind cannot be re-applied from the catalog, so a
    // snapshot whose shard type disagrees with the files on disk is refused
    // and the shard is named. TTL, history and columnar settings are not
    // compared: they converge from the catalog on the next open.
    for shard in &snapshot.shards {
        if !snapshot.shard_present(database_root, shard) {
            return Err(incompatible("missing_shard", format!("shard={}", shard.id)));
        }
        let path = snapshot.shard_path(database_root, shard);
        let store = Store::open_read_only_no_lock(&path).map_err(|error| {
            incompatible(
                "unreadable_shard",
                format!("shard={} error={error}", shard.id),
            )
        })?;
        let profile = verify_shard_profile(&store, snapshot, shard.id);
        store.close();
        profile.map_err(|error| {
            incompatible(
                "shard_profile_mismatch",
                format!("shard={} error={error}", shard.id),
            )
        })?;
    }
    Ok(())
}

/// Rolls `catalog.json` back to a retained catalog version.
///
/// `target_version` selects an explicit retained version; `None` selects the
/// newest retained version older than the current one (one step back).
///
/// The operation is **offline and exclusive**: it takes the catalog lock, so a
/// running daemon (which holds the lock while the shards are open) gets a typed
/// `catalog_open` refusal and nothing is written. The target snapshot is
/// verified against its recorded SHA-256, its collection definitions and the
/// shard directories on disk before anything is published; a missing, corrupt
/// or incompatible version is refused typed. Only `catalog.json` and the
/// history files are written — no shard file, sidecar or document is touched.
///
/// The restored topology is republished under a **fresh** version
/// (`current + 1`), never under the old number: a `catalog.json` whose version
/// went backwards is refused by the daemon's `META_DB` reconciliation
/// (`registry_mismatch`).
pub fn catalog_rollback(
    root: impl AsRef<Path>,
    name: &str,
    target_version: Option<u64>,
) -> Result<CatalogRollbackReport> {
    let database_root = root.as_ref();
    let collection_root = database_root.join(name);
    let _lock = match CatalogLock::acquire(&collection_root) {
        Ok(lock) => lock,
        Err(error) => {
            return Err(Error::Query(format!(
                "catalog_open name={name} reason=locked_by_another_writer (stop the daemon before catalog-rollback) detail={error}"
            )))
        }
    };
    let current = read_catalog(&collection_root)?;
    if let Some(migration) = &current.migration {
        return Err(Error::CatalogBusy {
            name: current.name.clone(),
            catalog_version: current.version,
            state: migration.phase_label().to_string(),
        });
    }
    let index = read_history_index(&collection_root)?;
    let available: Vec<u64> = index.entries.iter().map(|entry| entry.version).collect();
    let target = match target_version {
        Some(version) => {
            let entry = index
                .entries
                .iter()
                .filter(|entry| entry.version == version)
                .max_by_key(|entry| entry.created_ms)
                .cloned()
                .ok_or_else(|| {
                    Error::Query(format!(
                        "catalog_version_unknown name={name} requested={version} retained={available:?}"
                    ))
                })?;
            if version >= current.version {
                return Err(Error::Query(format!(
                    "catalog_version_incompatible name={name} version={version} reason=not_older_than_current detail=current={}",
                    current.version
                )));
            }
            entry
        }
        None => index
            .entries
            .iter()
            .filter(|entry| entry.version < current.version)
            .max_by_key(|entry| (entry.version, entry.created_ms))
            .cloned()
            .ok_or_else(|| {
                Error::Query(format!(
                    "catalog_version_unknown name={name} requested=previous retained={available:?} current={}",
                    current.version
                ))
            })?,
    };
    let snapshot_path = history_dir(&collection_root).join(&target.file);
    let bytes = std::fs::read(&snapshot_path).map_err(|error| {
        Error::Query(format!(
            "catalog_snapshot_corrupt name={name} version={} file={} reason=unreadable detail={error}",
            target.version, target.file
        ))
    })?;
    let checksum = sha256_hex(&bytes);
    if checksum != target.checksum {
        return Err(Error::Query(format!(
            "catalog_snapshot_corrupt name={name} version={} file={} reason=checksum_mismatch expected={} actual={}",
            target.version, target.file, target.checksum, checksum
        )));
    }
    let snapshot: ShardCatalog = serde_json::from_slice(&bytes).map_err(|error| {
        Error::Query(format!(
            "catalog_snapshot_corrupt name={name} version={} file={} reason=invalid_json detail={error}",
            target.version, target.file
        ))
    })?;
    if snapshot.version != target.version || snapshot.name != current.name {
        return Err(Error::Query(format!(
            "catalog_snapshot_corrupt name={name} version={} file={} reason=identity_mismatch snapshot_version={} snapshot_name={}",
            target.version, target.file, snapshot.version, snapshot.name
        )));
    }
    validate_rollback_target(database_root, &current, &snapshot)?;

    // Orphan shards are reported, never deleted. They may hold documents an
    // add-shard moved there, which only `shard-rollback` can move back.
    let orphan_shards: Vec<CatalogOrphanShard> = current
        .shards
        .iter()
        .filter(|shard| {
            !snapshot
                .shards
                .iter()
                .any(|kept| kept.path == shard.path || kept.id == shard.id)
        })
        .map(|shard| CatalogOrphanShard {
            shard: shard.id,
            path: shard.path.clone(),
            rows: shard.rows,
        })
        .collect();

    // Republish the snapshot content under a fresh version.
    let mut restored = snapshot;
    restored.version = current.version.saturating_add(1).max(1);
    restored.health = restored.health(database_root);
    let restored_version = restored.version;
    let restored_bytes = serde_json::to_vec_pretty(&restored)?;
    write_catalog_bytes(&collection_root, &restored_bytes)?;
    let reason = format!("rollback-from-v{}", target.version);
    if let Err(error) =
        record_catalog_snapshot(&collection_root, &restored_bytes, &restored, &reason)
    {
        eprintln!(
            "warning: catalog version history not recorded for `{name}` v{restored_version}: {error}"
        );
    }
    // The abandoned versions are no longer reachable from `catalog.json`; keep
    // the index consistent with the published version so a later publish can
    // never collide with a stale entry.
    let mut index = read_history_index_for_write(&collection_root)?;
    index
        .entries
        .retain(|entry| entry.version <= target.version || entry.version >= restored_version);
    index
        .entries
        .sort_by_key(|entry| (entry.version, entry.created_ms));
    index.last_rollback = Some(CatalogRollbackMarker {
        from_version: current.version,
        to_version: restored_version,
        restored_from_version: target.version,
        checksum: target.checksum.clone(),
        at_ms: now_ms(),
    });
    write_history_index(&collection_root, &index)?;

    Ok(CatalogRollbackReport {
        name: current.name.clone(),
        catalog_version_before: current.version,
        catalog_version_after: restored_version,
        restored_from_version: target.version,
        snapshot_checksum: target.checksum,
        shards_before: current.shards.len(),
        shards_after: restored.shards.len(),
        orphan_shards,
        shard_files_written: 0,
    })
}

/// Reads the catalog of `<database_root>/<name>` from disk. This is the cheap
/// metadata path used by `list_collections`: no shard environment is opened.
pub fn catalog_info(root: impl AsRef<Path>, name: &str) -> Result<CatalogInfo> {
    let database_root = root.as_ref();
    let catalog = read_catalog(&database_root.join(name))?;
    Ok(catalog.info(database_root))
}

/// Metadata-only health of `<database_root>/<name>`.
pub fn health(root: impl AsRef<Path>, name: &str) -> Result<ShardHealth> {
    Ok(catalog_info(root, name)?.health)
}

/// Compares `<database_root>/<name>/catalog.json` with the on-disk shard set.
/// Does not open any shard and never deletes or rewrites files.
pub fn layout(root: impl AsRef<Path>, name: &str) -> Result<ShardLayoutReport> {
    let database_root = root.as_ref();
    let catalog = read_catalog(&database_root.join(name))?;
    Ok(catalog.layout(database_root))
}

/// Offline repair of a catalog/disk mismatch.
///
/// Missing, failed, or unreferenced `shard-*` directories are reported as
/// typed errors (`missing_shard`, `failed_shard`, `extra_shard`) and nothing is
/// changed, because deleting an unreferenced shard or fabricating a missing one
/// can destroy the only copy of data. When the shard set matches, recoverable
/// catalog state is repaired: stale `catalog.json.tmp` files are removed, a
/// completed `building` publish is activated, and a stale `repair_required`
/// flag is cleared with a durable version bump.
/// Restores exactly one shard of a sharded collection from that shard's own
/// offline backup, without rewriting any other shard.
///
/// `backup` may be a copied shard directory (the layout produced by copying
/// `shard-NNNN/`) or a single LMDB file. The backup is verified before the
/// target is touched: it must open read-only, its document count and sorted
/// `_id` checksum are computed, and every `_id` must route to `shard`. The
/// restored `data.mdb` is then verified again in place. On a verification
/// failure the previous file is put back and `rolled_back` is `true`.
///
/// The catalog lock is taken for the whole operation, so a running daemon
/// must be stopped first (it holds the lock while shards are open). Only the
/// target shard directory is written; every other shard's files and mtimes are
/// untouched. Sidecars (`seg/`, `colproj-*`) are copied when the backup carries
/// them and are never deleted from the target.
pub fn restore_shard_from(
    root: impl AsRef<Path>,
    name: &str,
    shard: usize,
    backup: impl AsRef<Path>,
) -> Result<ShardRestoreReport> {
    let database_root = root.as_ref();
    let collection_root = database_root.join(name);
    let _lock = CatalogLock::acquire(&collection_root)?;
    let mut catalog = read_catalog(&collection_root)?;
    let entry = catalog
        .shards
        .iter()
        .find(|entry| entry.id == shard)
        .cloned()
        .ok_or_else(|| {
            Error::Query(format!(
                "missing_shard name={name} shard={shard} catalog_version={}",
                catalog.version
            ))
        })?;
    let target = catalog.shard_path(database_root, &entry);
    let backup_path = backup.as_ref();
    let backup_data = if backup_path.is_dir() {
        backup_path.join("data.mdb")
    } else {
        backup_path.to_path_buf()
    };
    if !backup_data.is_file() {
        return Err(Error::Query(format!(
            "missing_shard_backup name={name} shard={shard} path={}",
            backup_data.display()
        )));
    }
    let canonical_backup =
        std::fs::canonicalize(&backup_data).unwrap_or_else(|_| backup_data.clone());
    let canonical_target =
        std::fs::canonicalize(target.join("data.mdb")).unwrap_or_else(|_| target.join("data.mdb"));
    if canonical_backup == canonical_target {
        return Err(Error::Query(format!(
            "invalid_shard_backup name={name} shard={shard} reason=backup_is_the_live_shard"
        )));
    }
    let checksum = crate::verify::sha256_file(&backup_data)?;
    let bytes = std::fs::metadata(&backup_data)?.len();

    // Verify the backup in an isolated read-only copy. The target is not
    // touched until the backup proves it is this shard's key range.
    let probe_dir = tempfile::tempdir()?;
    std::fs::copy(&backup_data, probe_dir.path().join("data.mdb"))?;
    let probe = Store::open_read_only_no_lock(probe_dir.path())?;
    let (documents, key_range_checksum) = shard_ids_report(&probe, &catalog.collection)?;
    probe.close();
    verify_shard_key_range(&catalog, shard, &probe_dir.path().join("data.mdb"))?;

    std::fs::create_dir_all(&target)?;
    let data = target.join("data.mdb");
    let before = target.join("data.mdb.before-shard-restore");
    if before.exists() {
        std::fs::remove_file(&before)?;
    }
    let had_previous = data.exists();
    if had_previous {
        std::fs::rename(&data, &before)?;
    }
    let staging = target.join("data.mdb.restoring");
    if staging.exists() {
        std::fs::remove_file(&staging)?;
    }
    std::fs::copy(&backup_data, &staging)?;
    File::open(&staging)?.sync_all()?;
    if let Err(error) = std::fs::rename(&staging, &data) {
        if had_previous {
            let _ = std::fs::rename(&before, &data);
        }
        return Err(error.into());
    }
    // A stale lock from the destroyed environment must not be reused.
    let _ = std::fs::remove_file(target.join("lock.mdb"));
    if backup_path.is_dir() {
        copy_shard_sidecars(backup_path, &target)?;
    }

    // Verify the file that is now in place, not the backup copy.
    let restored_sha = crate::verify::sha256_file(&data)?;
    let restored = Store::open_read_only_no_lock(&target)?;
    let verified = shard_ids_report(&restored, &catalog.collection);
    restored.close();
    let (restored_docs, restored_checksum) = match verified {
        Ok(value) => value,
        Err(error) => {
            if had_previous {
                let _ = std::fs::remove_file(&data);
                let _ = std::fs::rename(&before, &data);
            } else {
                let _ = std::fs::remove_file(&data);
            }
            return Err(Error::Query(format!(
                "restore_verification_failed name={name} shard={shard} reason={error} rolled_back=true"
            )));
        }
    };
    if restored_sha != checksum
        || restored_docs != documents
        || restored_checksum != key_range_checksum
    {
        if had_previous {
            let _ = std::fs::remove_file(&data);
            let _ = std::fs::rename(&before, &data);
        } else {
            let _ = std::fs::remove_file(&data);
        }
        return Err(Error::Query(format!(
            "restore_verification_failed name={name} shard={shard} expected_sha={checksum} actual_sha={restored_sha} expected_documents={documents} actual_documents={restored_docs} rolled_back=true"
        )));
    }
    let _ = std::fs::remove_file(&before);

    let state_before = entry.state;
    let version_before = catalog.version;
    let mut changed = false;
    if entry.state != ShardState::Active {
        if let Some(slot) = catalog.shards.iter_mut().find(|slot| slot.id == shard) {
            slot.state = ShardState::Active;
        }
        changed = true;
    }
    if let Some(slot) = catalog.shards.iter_mut().find(|slot| slot.id == shard) {
        if slot.rows != documents as u64 {
            slot.rows = documents as u64;
            changed = true;
        }
    }
    let version_after = if changed {
        catalog.health = catalog.health(database_root);
        publish_catalog_with_reason(&collection_root, &mut catalog, "restore-shard")?
    } else {
        catalog.version
    };
    Ok(ShardRestoreReport {
        name: name.to_string(),
        shard,
        path: entry.path.clone(),
        documents,
        bytes,
        sha256: restored_sha,
        key_range_checksum,
        state_before: state_before.as_str().to_string(),
        state_after: ShardState::Active.as_str().to_string(),
        catalog_version_before: version_before,
        catalog_version_after: version_after,
        rolled_back: false,
    })
}

/// Documents and the SHA-256 over the sorted `_id` values of one shard.
fn shard_ids_report(store: &Store, collection: &str) -> Result<(usize, String)> {
    let handle = store.collection(collection)?;
    let mut ids: Vec<String> = Vec::new();
    handle.find_stream(&FindQuery::default(), |doc| {
        if let Some(id) = doc.get("_id").and_then(crate::id::key_from_value) {
            ids.push(id);
        }
        Ok(())
    })?;
    ids.sort_unstable();
    let mut hasher = Sha256::new();
    for id in &ids {
        hasher.update(id.as_bytes());
        hasher.update(b"\n");
    }
    Ok((ids.len(), format!("{:x}", hasher.finalize())))
}

/// Proves that every `_id` in the backup routes to `shard`.
fn verify_shard_key_range(catalog: &ShardCatalog, shard: usize, data: &Path) -> Result<()> {
    let probe_dir = tempfile::tempdir()?;
    std::fs::copy(data, probe_dir.path().join("data.mdb"))?;
    let store = Store::open_read_only_no_lock(probe_dir.path())?;
    let mut foreign: Option<String> = None;
    {
        let handle = store.collection(&catalog.collection)?;
        handle.find_stream(&FindQuery::default(), |doc| {
            if foreign.is_some() {
                return Ok(());
            }
            if let Some(id) = doc.get("_id").and_then(crate::id::key_from_value) {
                if catalog.route_hash(&id) != shard {
                    foreign = Some(id);
                }
            }
            Ok(())
        })?;
    }
    store.close();
    match foreign {
        Some(id) => Err(Error::Query(format!(
            "shard_key_mismatch shard={shard} id={id} routes_to={}",
            catalog.route_hash(&id)
        ))),
        None => Ok(()),
    }
}

/// Copies the sidecars that belong to a shard directory. Extra files already in
/// the target are left alone so a partially derived sidecar is never deleted.
fn copy_shard_sidecars(from: &Path, to: &Path) -> Result<()> {
    let Ok(entries) = std::fs::read_dir(from) else {
        return Ok(());
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name_text = name.to_string_lossy();
        if name_text == "data.mdb" || name_text == "lock.mdb" || name_text.starts_with("data.mdb.")
        {
            continue;
        }
        let source = entry.path();
        let is_sidecar = name_text == "seg"
            || name_text.starts_with("colproj-")
            || name_text.starts_with("search")
            || name_text.starts_with("vector-ann");
        if !is_sidecar {
            continue;
        }
        let target = to.join(&name);
        if source.is_dir() {
            copy_dir_recursive(&source, &target)?;
        } else if source.is_file() {
            std::fs::copy(&source, &target)?;
        }
    }
    Ok(())
}

fn copy_dir_recursive(from: &Path, to: &Path) -> Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)?.flatten() {
        let source = entry.path();
        let target = to.join(entry.file_name());
        if source.is_dir() {
            copy_dir_recursive(&source, &target)?;
        } else if source.is_file() {
            std::fs::copy(&source, &target)?;
        }
    }
    Ok(())
}

pub fn repair_catalog_layout(root: impl AsRef<Path>, name: &str) -> Result<ShardRepairReport> {
    let database_root = root.as_ref();
    let collection_root = database_root.join(name);
    let catalog = read_catalog(&collection_root)?;
    if let Some(migration) = &catalog.migration {
        return Err(Error::CatalogBusy {
            name: catalog.name.clone(),
            catalog_version: catalog.version,
            state: migration.phase_label().to_string(),
        });
    }
    let before_version = catalog.version;
    let layout = catalog.layout(database_root);
    if !layout.missing_shards.is_empty() {
        return Err(Error::Query(format!(
            "missing_shard name={name} shards={:?} catalog_version={}",
            layout.missing_shards, before_version
        )));
    }
    if !layout.failed_shards.is_empty() {
        return Err(Error::Query(format!(
            "failed_shard name={name} shards={:?} catalog_version={}",
            layout.failed_shards, before_version
        )));
    }
    if !layout.extra_shards.is_empty() {
        return Err(Error::Query(format!(
            "extra_shard name={name} shards={:?} catalog_version={}",
            layout.extra_shards, before_version
        )));
    }

    let mut catalog = catalog;
    let temporary = collection_root.join(format!("{CATALOG_FILE}.tmp"));
    let removed_temp_files = if temporary.exists() {
        std::fs::remove_file(&temporary)?;
        1
    } else {
        0
    };
    let cleared_repair_required = catalog.repair_required;
    catalog.repair_required = false;
    let activated_building = catalog.state == CatalogState::Building;
    if activated_building {
        catalog.state = CatalogState::Active;
    }
    let repaired = removed_temp_files > 0 || cleared_repair_required || activated_building;
    let after_version = if repaired {
        publish_catalog_with_reason(&collection_root, &mut catalog, "repair")?
    } else {
        before_version
    };
    Ok(ShardRepairReport {
        name: name.to_string(),
        catalog_version_before: before_version,
        catalog_version_after: after_version,
        shards_recorded: layout.shards_recorded,
        shards_present: layout.shards_present,
        removed_temp_files,
        cleared_repair_required,
        activated_building,
        repaired,
    })
}

/// Verifies that every shard recorded in `<database_root>/<name>/catalog.json`
/// is present on disk. Does not open any shard.
pub fn validate(root: impl AsRef<Path>, name: &str) -> Result<()> {
    let database_root = root.as_ref();
    let catalog = read_catalog(&database_root.join(name))?;
    catalog.validate(database_root)
}

/// A small inspection helper used by tests and the CLI.
pub fn describe(root: impl AsRef<Path>, name: &str) -> Result<Value> {
    let collection = ShardedCollection::open(root, name)?;
    Ok(json!({
        "name": collection.name(),
        "version": collection.catalog_version(),
        "shards": collection.shard_count(),
        "documents": collection.count(&json!({}))?,
        "state": collection.catalog().state.as_str(),
        "health": collection.health(),
    }))
}

/// Per-request vault view over a sharded collection.
///
/// The cached [`ShardedCollection`] handle is shared between requests, so key
/// material cannot live inside it. Every operation here builds a short-lived
/// `Collection` handle per shard with the request tenant/key attached, which
/// means every shard enforces the same policy, headers, AAD and blind indexes
/// as the single-store vault path.
///
/// Routing is `hash(_id)`, identical to a non-vault sharded collection. That is
/// deliberate: upstream `vault` keeps `_id` as the store key, so `_id` is
/// globally unique and a duplicate `_id` still fails with `duplicate_key`
/// inside one shard. Tenant scans fan out over every shard, exactly like the
/// single-store tenant scan but with one page per shard.
pub struct ShardedVault<'a> {
    sharded: &'a ShardedCollection,
    key: crate::VaultKey,
    tenant: String,
    kid: String,
    old_key: Option<crate::VaultKey>,
    old_kid: Option<String>,
}

impl<'a> ShardedVault<'a> {
    pub fn new(
        sharded: &'a ShardedCollection,
        key: crate::VaultKey,
        tenant: &str,
        kid: &str,
    ) -> Result<Self> {
        if !sharded.catalog.is_field_vault() {
            return Err(Error::Vault {
                code: "vault_key_unexpected",
                message: format!(
                    "collection `{}` is not a vault collection",
                    sharded.catalog.name
                ),
            });
        }
        crate::vault::validate_context(tenant, kid)?;
        Ok(Self {
            sharded,
            key,
            tenant: tenant.to_string(),
            kid: kid.to_string(),
            old_key: None,
            old_kid: None,
        })
    }

    /// Attaches the previous `old,new` key pair for a rotation request.
    pub fn with_rotation(
        mut self,
        old_key: Option<crate::VaultKey>,
        old_kid: Option<String>,
    ) -> Result<Self> {
        if old_key.is_some() != old_kid.is_some() {
            return Err(Error::Vault {
                code: "invalid_vault_key",
                message: "`X-NonoDB-Key-Id` and `X-NonoDB-Key` must both contain an `old,new` pair"
                    .into(),
            });
        }
        if let Some(kid) = &old_kid {
            crate::vault::validate_context(&self.tenant, kid)?;
        }
        self.old_key = old_key;
        self.old_kid = old_kid;
        Ok(self)
    }

    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    pub fn policy(&self) -> Option<&crate::field_vault::Policy> {
        self.sharded.catalog.encryption.as_ref()
    }

    fn collection(&self, shard: usize) -> Result<crate::Collection<'_>> {
        self.sharded.ensure_shard_available(shard)?;
        let store = self
            .sharded
            .stores
            .get(shard)
            .ok_or_else(|| Error::Query(format!("shard {shard} is not open")))?;
        store
            .collection(&self.sharded.catalog.collection)?
            .with_field_vault(self.key.clone(), &self.tenant, &self.kid)
    }

    fn storage_error(&self, shard: usize, error: Error) -> Error {
        ShardedCollection::storage_error_for(
            &self.sharded.catalog.name,
            &self.sharded.stores,
            shard,
            error,
        )
    }

    fn observe<T>(&self, shard: usize, f: impl FnOnce() -> Result<T>) -> Result<T> {
        self.sharded.observe_shard(shard, f)
    }

    /// Inserts one document, routing by `_id` (same default as the rest of the
    /// sharded backend). The clear tenant field is validated against the
    /// request tenant inside `field_vault`.
    pub fn insert_one(&self, mut doc: Value) -> Result<Value> {
        let id = ensure_doc_id(&mut doc)?;
        let shard = self.sharded.shard_for(&id);
        let inserted = self
            .observe(shard, || self.collection(shard)?.insert_one(doc))
            .map_err(|error| self.storage_error(shard, error))?;
        Ok(crate::id::value_from_key(&inserted))
    }

    pub fn insert_many(&self, docs: &[Value]) -> Result<Vec<Value>> {
        let mut ids = Vec::with_capacity(docs.len());
        for doc in docs {
            ids.push(self.insert_one(doc.clone())?);
        }
        Ok(ids)
    }

    /// Scatter-gather find. A direct `_id` read touches one shard; every other
    /// predicate (including the injected tenant filter) fans out and is merged
    /// here. Sorting is limited by the vault policy (clear fields and `_id`).
    pub fn find(&self, query: &FindQuery) -> Result<Vec<Value>> {
        if let Some(id) = direct_id(&query.filter) {
            let shard = self.sharded.shard_for(&id);
            return self.observe(shard, || self.collection(shard)?.find(query));
        }
        let per_shard_limit = query.limit.map(|limit| query.skip.saturating_add(limit));
        let mut parts = Vec::with_capacity(self.sharded.stores.len());
        for shard in 0..self.sharded.stores.len() {
            crate::memory::check("sharded_vault_find")?;
            let mut local = query.clone();
            local.skip = 0;
            local.limit = per_shard_limit;
            let part = self.observe(shard, || self.collection(shard)?.find(&local))?;
            parts.push(part);
            crate::memory::check_estimate(
                "sharded_vault_find",
                (parts.iter().map(Vec::len).sum::<usize>() as u64).saturating_mul(4096),
            )?;
        }
        if query.sort.is_empty() {
            let mut rows: Vec<Value> = parts.into_iter().flatten().collect();
            rows.sort_by(|left, right| compare_id_values(left.get("_id"), right.get("_id")));
            let mut rows: Vec<Value> = rows.into_iter().skip(query.skip).collect();
            if let Some(limit) = query.limit {
                rows.truncate(limit);
            }
            return Ok(rows);
        }
        merge_sorted_shards(parts, &query.sort, query.skip, query.limit)
    }

    pub fn find_one(&self, filter: &Value) -> Result<Option<Value>> {
        let mut query = FindQuery {
            filter: filter.clone(),
            projection: None,
            sort: Vec::new(),
            skip: 0,
            limit: Some(1),
            comment: None,
            max_time_ms: None,
            hint: None,
        };
        query.limit = Some(1);
        Ok(self.find(&query)?.into_iter().next())
    }

    pub fn count(&self, filter: &Value) -> Result<usize> {
        let mut total = 0usize;
        for shard in 0..self.sharded.stores.len() {
            total = total
                .saturating_add(self.observe(shard, || self.collection(shard)?.count(filter))?);
        }
        Ok(total)
    }

    /// Updates matching documents. With `multi` false and an exact `_id` the
    /// write touches one shard; every other shape fans out and is not atomic
    /// across shards (upstream's single-store update is not a sharded
    /// transaction either).
    pub fn update(
        &self,
        filter: &Value,
        update: &Value,
        multi: bool,
        upsert: bool,
        array_filters: &[Value],
    ) -> Result<crate::UpdateOutcome> {
        if let Some(id) = filter_id(filter) {
            let shard = self.sharded.shard_for(&id);
            let store = &self.sharded.stores[shard];
            let mut wtxn = store.write_txn()?;
            let collection = self.sharded.stores[shard]
                .collection_in(&mut wtxn, &self.sharded.catalog.collection)?
                .with_field_vault(self.key.clone(), &self.tenant, &self.kid)?;
            let out = collection.update_opts_txn_filtered_with_id(
                &mut wtxn,
                filter,
                update,
                multi,
                upsert,
                array_filters,
                None,
            )?;
            wtxn.commit()?;
            return Ok(out);
        }
        let mut out = crate::UpdateOutcome {
            matched: 0,
            modified: 0,
            upserted_id: None,
            moved: Vec::new(),
        };
        for shard in 0..self.sharded.stores.len() {
            let store = &self.sharded.stores[shard];
            let mut wtxn = store.write_txn()?;
            let collection = store
                .collection_in(&mut wtxn, &self.sharded.catalog.collection)?
                .with_field_vault(self.key.clone(), &self.tenant, &self.kid)?;
            let part = collection.update_opts_txn_filtered(
                &mut wtxn,
                filter,
                update,
                multi,
                upsert && shard == 0,
                array_filters,
            )?;
            wtxn.commit()?;
            out.matched += part.matched;
            out.modified += part.modified;
            if out.upserted_id.is_none() {
                out.upserted_id = part.upserted_id;
            }
            out.moved.extend(part.moved);
            if !multi && (out.matched > 0 || out.upserted_id.is_some()) {
                break;
            }
        }
        Ok(out)
    }

    pub fn delete(&self, filter: &Value, multi: bool) -> Result<usize> {
        if let Some(id) = filter_id(filter) {
            let shard = self.sharded.shard_for(&id);
            let store = &self.sharded.stores[shard];
            let mut wtxn = store.write_txn()?;
            let collection = store
                .collection_in(&mut wtxn, &self.sharded.catalog.collection)?
                .with_field_vault(self.key.clone(), &self.tenant, &self.kid)?;
            let n = collection.delete_txn(&mut wtxn, filter, multi)?;
            wtxn.commit()?;
            return Ok(n);
        }
        let mut total = 0usize;
        for shard in 0..self.sharded.stores.len() {
            let store = &self.sharded.stores[shard];
            let mut wtxn = store.write_txn()?;
            let collection = store
                .collection_in(&mut wtxn, &self.sharded.catalog.collection)?
                .with_field_vault(self.key.clone(), &self.tenant, &self.kid)?;
            total += collection.delete_txn(&mut wtxn, filter, multi)?;
            wtxn.commit()?;
            if !multi && total > 0 {
                break;
            }
        }
        Ok(total)
    }

    /// Routes by `_id` when the filter or upsert target has one, otherwise
    /// probes shards in ascending order and stops at the first match.
    pub fn find_and_modify(&self, opts: &FindAndModifyOptions<'_>) -> Result<FindAndModifyOutcome> {
        let default_id = if let Some(id) = filter_id(opts.filter) {
            Some(crate::id::value_from_key(&id))
        } else if opts.upsert {
            if opts.filter.get("_id").is_some() {
                return Err(Error::InvalidId);
            }
            Some(Value::String(uuid::Uuid::new_v4().to_string()))
        } else {
            None
        };
        if let Some(id) = default_id.as_ref().and_then(crate::id::key_from_value) {
            let shard = self.sharded.shard_for(&id);
            let store = &self.sharded.stores[shard];
            let mut wtxn = store.write_txn()?;
            let collection = store
                .collection_in(&mut wtxn, &self.sharded.catalog.collection)?
                .with_field_vault(self.key.clone(), &self.tenant, &self.kid)?;
            let out =
                collection.find_and_modify_txn_with_id(&mut wtxn, opts, default_id.as_ref())?;
            wtxn.commit()?;
            return Ok(out);
        }
        for shard in 0..self.sharded.stores.len() {
            let store = &self.sharded.stores[shard];
            let mut wtxn = store.write_txn()?;
            let collection = store
                .collection_in(&mut wtxn, &self.sharded.catalog.collection)?
                .with_field_vault(self.key.clone(), &self.tenant, &self.kid)?;
            let out = collection.find_and_modify_txn(&mut wtxn, opts)?;
            wtxn.commit()?;
            if out.matched > 0 || out.modified > 0 || out.upserted_id.is_some() {
                return Ok(out);
            }
        }
        Ok(FindAndModifyOutcome {
            value: None,
            matched: 0,
            modified: 0,
            upserted_id: None,
            new_id: None,
        })
    }

    /// Re-encrypts this tenant's documents on every shard and rebuilds their
    /// blind indexes. Other tenants keep their existing `kid` and `bidx`.
    pub fn rotate(&self, dry_run: bool) -> Result<usize> {
        let old_key = self.old_key.clone().ok_or_else(|| Error::Vault {
            code: "vault_key_required",
            message:
                "rotate_vault_key requires `old,new` pairs in X-NonoDB-Key-Id and X-NonoDB-Key"
                    .into(),
        })?;
        let old_kid = self.old_kid.clone().ok_or_else(|| Error::Vault {
            code: "vault_key_required",
            message:
                "rotate_vault_key requires `old,new` pairs in X-NonoDB-Key-Id and X-NonoDB-Key"
                    .into(),
        })?;
        let old = crate::field_vault::Context::new(old_key, &self.tenant, &old_kid)?;
        let new = crate::field_vault::Context::new(self.key.clone(), &self.tenant, &self.kid)?;
        let mut total = 0usize;
        for shard in 0..self.sharded.stores.len() {
            let store = &self.sharded.stores[shard];
            let mut wtxn = store.write_txn()?;
            let collection = store.collection_in(&mut wtxn, &self.sharded.catalog.collection)?;
            total += collection.reencrypt_field_vault_txn(&mut wtxn, &old, &new, dry_run)?;
            if dry_run {
                wtxn.abort();
            } else {
                wtxn.commit()?;
            }
        }
        Ok(total)
    }

    /// Physical document count (still encrypted) for `describe_collection`.
    pub fn physical_count(&self) -> Result<u64> {
        let mut total = 0u64;
        for shard in 0..self.sharded.stores.len() {
            total = total.saturating_add(self.collection(shard)?.physical_count()?);
        }
        Ok(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(shards: usize) -> ShardOptions {
        ShardOptions {
            shards,
            map_size: 64 * 1024 * 1024,
            ..Default::default()
        }
    }

    #[test]
    fn search_tail_depth_accepts_wire_extended_json_integers() {
        // PyMongo sends BSON int32/int64 as `$numberInt`/`$numberLong`; the
        // search page depth must read those tags, not only plain JSON numbers.
        assert_eq!(
            search_tail_depth(&[json!({"$limit": {"$numberInt": "1"}})]).unwrap(),
            1
        );
        assert_eq!(
            search_tail_depth(&[
                json!({"$skip": {"$numberLong": "2"}}),
                json!({"$limit": {"$numberInt": "3"}}),
            ])
            .unwrap(),
            5
        );
        assert_eq!(search_tail_depth(&[json!({"$limit": 4})]).unwrap(), 4);
        assert!(search_tail_depth(&[json!({"$limit": {"$numberInt": "-1"}})]).is_err());
    }

    #[test]
    fn search_all_with_a_page_limit_uses_one_read_txn_per_shard() {
        // Regression: the per-shard page clamp used to call `count()`, which
        // opened a second read transaction on the same LMDB environment while
        // search-all already held one. LMDB rejects that reuse of the same
        // reader slot with MDB_BAD_RSLOT.
        let root = tempfile::tempdir().unwrap();
        let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
        docs.insert_many(&[
            json!({"_id": "a", "title": "coffee beans"}),
            json!({ "_id": "b", "title": "coffee grinder" }),
            json!({ "_id": "c", "title": "green tea" }),
        ])
        .unwrap();
        docs.create_text_index("title").unwrap();
        let request = SearchAllRequest {
            coll: "docs".into(),
            mode: crate::search_all::SearchMode::Lexical,
            query: Some("coffee".into()),
            fields: vec!["title".into()],
            vector: None,
            vector_field: None,
            filter: json!({}),
            skip: 0,
            limit: Some(10),
            max_distance: None,
            rrf_k: None,
        };
        let out = docs.search_all(&request).unwrap();
        let ids: Vec<&str> = out
            .results
            .iter()
            .filter_map(|row| row.get("_id").and_then(Value::as_str))
            .collect();
        assert_eq!(ids, vec!["a", "b"], "{:?}", out.results);
    }

    #[test]
    fn per_document_ttl_hides_expired_documents_on_every_shard() {
        // T28 probe: per-document TTL is metadata on each physical shard. A
        // document whose deadline has passed must be absent from reads on the
        // shard that owns it, immediately, without waiting for the sweeper.
        let root = tempfile::tempdir().unwrap();
        let mut docs = ShardedCollection::create(root.path(), "docs", options(10)).unwrap();
        docs.set_ttl_after("ts", 3_600, None).unwrap();
        let now = crate::ttl::now_ms();
        let expired = now.saturating_sub(2 * 3_600 * 1_000) as i64;
        let mut shards_with_expired = std::collections::BTreeSet::new();
        for index in 0..2_000usize {
            let id = format!("ttl-{index:04}");
            let (ts, kind) = if index % 2 == 0 {
                (expired, "expired")
            } else {
                (now as i64, "alive")
            };
            docs.insert_one(json!({
                "_id": id,
                "ts": crate::date::canonical(ts),
                "kind": kind
            }))
            .unwrap();
            if kind == "expired" {
                shards_with_expired.insert(docs.route_shard(&id));
            }
        }
        assert_eq!(
            shards_with_expired.len(),
            10,
            "probe must place expired documents on all 10 shards"
        );

        let found = docs.find(&FindQuery::default()).unwrap();
        let visible_expired = found
            .iter()
            .filter(|doc| doc.get("kind") == Some(&json!("expired")))
            .count();
        assert_eq!(visible_expired, 0, "expired documents leaked into reads");
        let alive = found
            .iter()
            .filter(|doc| doc.get("kind") == Some(&json!("alive")))
            .count();
        assert_eq!(
            alive, 1_000,
            "false hides for documents before their deadline"
        );
        assert_eq!(docs.count(&json!({})).unwrap(), 1_000);
        assert_eq!(docs.count(&json!({"kind": "expired"})).unwrap(), 0);

        // Each shard's own read path hides the same rows; there is no shard
        // whose local strict-read filter is off.
        for shard in 0..10 {
            let local = docs
                .collection(shard)
                .unwrap()
                .find(&FindQuery::default())
                .unwrap();
            assert_eq!(
                local
                    .iter()
                    .filter(|doc| doc.get("kind") == Some(&json!("expired")))
                    .count(),
                0,
                "shard {shard} leaked an expired document"
            );
        }
    }

    #[test]
    fn per_shard_metrics_and_observation_are_keyed_by_physical_shard() {
        let root = tempfile::tempdir().unwrap();
        let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
        let mut ids = vec![None; 3];
        for index in 0..10_000 {
            let id = format!("t46-core-{index:04}");
            let shard = docs.route_shard(&id);
            ids[shard].get_or_insert(id);
            if ids.iter().all(Option::is_some) {
                break;
            }
        }
        let ids: Vec<String> = ids.into_iter().flatten().collect();
        for id in &ids {
            docs.insert_one(json!({"_id": id, "n": 1})).unwrap();
        }
        let counts = docs.count_by_shard(&json!({})).unwrap();
        assert_eq!(counts, vec![1, 1, 1]);

        let observation = docs.observation().unwrap();
        assert_eq!(observation["routing"]["shard_count"], 3);
        let shards = observation["shards"].as_array().unwrap();
        assert_eq!(shards.len(), 3);
        assert_eq!(
            shards
                .iter()
                .map(|row| row["rows"].as_u64().unwrap())
                .sum::<u64>(),
            3
        );
        let requests = observation["requests"]["shards"].as_array().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests
                .iter()
                .map(|row| row["requests_total"].as_u64().unwrap())
                .sum::<u64>(),
            // Three routed inserts plus three count_by_shard reads.
            6
        );
        assert!(requests
            .iter()
            .all(|row| row["errors_total"].as_u64().unwrap() == 0));
    }

    #[test]
    fn catalog_v2_writes_relative_paths_and_healthy_metadata() {
        let root = tempfile::tempdir().unwrap();
        let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
        let info = docs.catalog_info();
        assert_eq!(info.name, "docs");
        assert!(info.sharded);
        assert_eq!(info.schema, CATALOG_SCHEMA);
        assert_eq!(info.catalog_version, 1);
        assert_eq!(info.routing_epoch, 1);
        assert_eq!(info.shard_count, 3);
        assert_eq!(info.shard_key, ShardKey::Hash);
        assert_eq!(info.profile, SHARDED_PROFILE);
        assert_eq!(info.state, CatalogState::Active);
        assert!(info.relative_paths);
        assert_eq!(info.health.state, ShardHealthState::Ok);
        assert_eq!(info.health.shards_total, 3);
        assert_eq!(info.health.shards_open, 3);
        assert_eq!(info.health.shards_missing, 0);
        assert_eq!(info.health.shards_failed, 0);
        assert!(!info.health.repair_required);
        assert_eq!(info.health.active_catalog_version, 1);

        // The on-disk catalog.json is schema 2 with paths relative to the root.
        let raw = read_catalog(&root.path().join("docs")).unwrap();
        assert_eq!(raw.schema, CATALOG_SCHEMA);
        assert_eq!(raw.name, "docs");
        assert!(raw
            .shards
            .iter()
            .all(|shard| !Path::new(&shard.path).is_absolute()));
        assert_eq!(raw.shards[0].path, "docs/shard-0000");

        // The metadata-only entry has the list_collections shape.
        let entry = catalog_info(root.path(), "docs").unwrap().collection_info();
        assert_eq!(entry["name"], json!("docs"));
        assert_eq!(entry["sharded"], json!(true));
        assert_eq!(entry["shard_count"], json!(3));
        assert_eq!(entry["shard_key"], json!("hash"));
        assert_eq!(entry["catalog_version"], json!(1));
        assert_eq!(entry["health"]["state"], json!("ok"));
        assert!(entry["columnar"].is_object());
    }

    #[test]
    fn catalog_info_never_opens_shards_and_reports_missing_ones() {
        let root = tempfile::tempdir().unwrap();
        {
            let _docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
        }
        // Corrupt one shard so any attempt to open it would fail, and remove
        // the other shard directory entirely.
        std::fs::write(root.path().join("docs/shard-0000/data.mdb"), b"not lmdb").unwrap();
        std::fs::remove_dir_all(root.path().join("docs/shard-0001")).unwrap();

        let info = catalog_info(root.path(), "docs").unwrap();
        assert_eq!(info.health.shards_total, 2);
        assert_eq!(info.health.shards_missing, 1);
        assert_eq!(info.health.shards_open, 1);
        assert_eq!(info.health.state, ShardHealthState::Degraded);
        assert!(info.health.repair_required);

        let error = validate(root.path(), "docs").unwrap_err();
        assert!(error.to_string().contains("missing shard"));
        assert!(ShardedCollection::open(root.path(), "docs").is_err());
    }

    #[test]
    fn legacy_schema_one_catalog_with_absolute_paths_still_opens() {
        let root = tempfile::tempdir().unwrap();
        {
            let _docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
        }
        let dir = root.path().join("docs");
        let raw: Value =
            serde_json::from_slice(&std::fs::read(dir.join(CATALOG_FILE)).unwrap()).unwrap();
        let shards: Vec<Value> = raw["shards"]
            .as_array()
            .unwrap()
            .iter()
            .map(|shard| {
                let relative = shard["path"].as_str().unwrap();
                json!({
                    "id": shard["id"],
                    "path": root.path().join(relative).to_string_lossy(),
                })
            })
            .collect();
        // A schema-1 file: no schema/state/profile/routing_epoch, absolute paths.
        let legacy = json!({
            "version": 7,
            "name": "docs",
            "collection": "docs",
            "settings": raw["settings"],
            "map_size": raw["map_size"],
            "key": "hash",
            "shards": shards,
        });
        std::fs::write(dir.join(CATALOG_FILE), serde_json::to_vec(&legacy).unwrap()).unwrap();

        let docs = ShardedCollection::open(root.path(), "docs").unwrap();
        // Opening normalizes absolute shard paths below the database root and
        // persists the migration, so the version is bumped above the legacy 7.
        assert!(docs.catalog_version() > 7);
        assert_eq!(docs.catalog().schema, LEGACY_CATALOG_SCHEMA);
        assert_eq!(docs.catalog().profile, SHARDED_PROFILE);
        assert_eq!(docs.catalog().state, CatalogState::Active);
        assert_eq!(docs.catalog().routing_epoch, 1);
        assert!(docs.catalog().relative_paths());
        assert_eq!(docs.health().state, ShardHealthState::Ok);
        assert_eq!(docs.count(&json!({})).unwrap(), 0);
    }

    #[test]
    fn publish_catalog_bumps_version_and_is_durable() {
        let root = tempfile::tempdir().unwrap();
        {
            let _docs = ShardedCollection::create(root.path(), "docs", options(1)).unwrap();
        }
        let dir = root.path().join("docs");
        let mut catalog = read_catalog(&dir).unwrap();
        catalog.state = CatalogState::Dropping;
        let version = publish_catalog(&dir, &mut catalog).unwrap();
        assert_eq!(version, 2);
        let reloaded = read_catalog(&dir).unwrap();
        assert_eq!(reloaded.version, 2);
        assert_eq!(reloaded.state, CatalogState::Dropping);
        assert!(!dir.join(format!("{CATALOG_FILE}.tmp")).exists());
        let info = catalog_info(root.path(), "docs").unwrap();
        assert_eq!(info.catalog_version, 2);
        assert_eq!(info.health.state, ShardHealthState::Dropping);
    }

    #[test]
    fn route_shard_is_deterministic_and_in_range() {
        let root = tempfile::tempdir().unwrap();
        let docs = ShardedCollection::create(root.path(), "docs", options(4)).unwrap();
        for id in ["a", "b", "c", "d-1", "d-s3"] {
            let first = docs.route_shard(id);
            assert_eq!(first, docs.route_shard(id));
            assert!(first < 4);
        }

        let mut suffix_options = options(2);
        suffix_options.key = ShardKey::Suffix;
        let suffix = ShardedCollection::create(root.path(), "suffix", suffix_options).unwrap();
        assert_eq!(suffix.route_shard("doc-s1"), 1);
        // Missing/out-of-range suffixes fall back to hash routing (legacy).
        assert!(suffix.route_shard("doc") < 2);
        assert!(suffix.route_shard("doc-s9") < 2);
    }

    #[test]
    fn catalog_v2_json_round_trips() {
        // `NONODB_TEST_SHARDED=1` is the test bootstrap switch: the same test
        // creates a ten-shard catalog so the suite exercises the 10-shard
        // shape used by data/comparable-1m instead of a one-shard smoke.
        let shards = if std::env::var("NONODB_TEST_SHARDED").ok().as_deref() == Some("1") {
            10
        } else {
            1
        };
        let root = tempfile::tempdir().unwrap();
        let docs = ShardedCollection::create(root.path(), "docs", options(shards)).unwrap();
        let encoded = serde_json::to_vec(docs.catalog()).unwrap();
        let decoded: ShardCatalog = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded.version, docs.catalog_version());
        assert_eq!(decoded.schema, CATALOG_SCHEMA);
        assert_eq!(decoded.shards.len(), shards);
    }

    #[test]
    fn write_profile_is_catalog_authoritative_for_all_ten_shards() {
        let root = tempfile::tempdir().unwrap();
        let mut docs = ShardedCollection::create(root.path(), "docs", options(10)).unwrap();
        for id in 0..50 {
            docs.insert_one(json!({"_id": format!("p{id}"), "v": id}))
                .unwrap();
        }
        for profile in ["standard", "columnar", "segment"] {
            let version = docs.set_write_profile(profile).unwrap();
            assert_eq!(docs.catalog().effective_write_profile(), profile);
            assert_eq!(docs.catalog_version(), version);
            let per_shard = docs.shard_metadata_all().unwrap();
            assert_eq!(per_shard.len(), 10);
            assert!(per_shard.iter().all(|shard| shard.write_profile == profile));
            assert_eq!(docs.count(&json!({})).unwrap(), 50);
        }
        let version = docs.catalog_version();
        drop(docs);
        let reopened = ShardedCollection::open(root.path(), "docs").unwrap();
        assert_eq!(reopened.catalog_version(), version);
        assert_eq!(reopened.catalog().effective_write_profile(), "segment");
        assert_eq!(reopened.count(&json!({})).unwrap(), 50);
    }

    #[test]
    fn retain_timeseries_deletes_the_same_cutoff_on_every_shard() {
        let root = tempfile::tempdir().unwrap();
        let mut docs = ShardedCollection::create(root.path(), "docs", options(10)).unwrap();
        docs.set_timeseries_settings(&crate::timeseries::Settings::new("ts"))
            .unwrap();
        for id in 0..100 {
            // 10 old rows and 90 rows at/after the cutoff.
            let ts = 1_700_000_000_000i64 + i64::from(id) * 1_000;
            docs.insert_one(json!({"_id": format!("r{id}"), "ts": ts}))
                .unwrap();
        }
        let report = docs.retain_timeseries(1_700_000_004_500).unwrap();
        assert_eq!(report.dropped_rows, 5);
        assert_eq!(report.remaining_rows, 95);
        assert_eq!(docs.count(&json!({})).unwrap(), 95);
        let old = docs.find_by_key("r0").unwrap();
        assert!(old.is_none());
        let kept = docs.find_by_key("r50").unwrap();
        assert!(kept.is_some());
    }

    #[test]
    fn index_status_lists_each_shard_instead_of_intersecting_them() {
        let root = tempfile::tempdir().unwrap();
        let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
        docs.create_index(&IndexSpec {
            fields: vec!["v".to_string()],
            name: String::new(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        })
        .unwrap();
        let per_shard = docs.list_indexes_by_shard().unwrap();
        assert_eq!(per_shard.len(), 3);
        assert!(per_shard.iter().all(|indexes| !indexes.is_empty()));
        let catalog = read_catalog(&root.path().join("docs")).unwrap();
        assert_eq!(catalog.indexes.as_deref(), Some(per_shard.as_slice()));
        drop(docs);
        let reopened = ShardedCollection::open(root.path(), "docs").unwrap();
        assert_eq!(
            reopened.catalog().indexes.as_deref(),
            Some(per_shard.as_slice())
        );
        assert!(reopened.drop_index("v").unwrap());
        let catalog = read_catalog(&root.path().join("docs")).unwrap();
        assert_eq!(
            catalog.indexes.as_deref(),
            Some(vec![Vec::new(); 3].as_slice())
        );
    }
    #[test]
    fn metadata_reads_stay_within_a_constant_document_budget() {
        let root = tempfile::tempdir().unwrap();
        let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
        for i in 0..5000 {
            docs.insert_one(json!({"_id": format!("doc-{i:04}"), "n": i, "ts": 1000 + i}))
                .unwrap();
        }
        docs.seal().unwrap();
        docs.create_index(&IndexSpec {
            fields: vec!["n".to_string()],
            name: String::new(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        })
        .unwrap();
        crate::columnar::SCAN_DOCS.store(0, std::sync::atomic::Ordering::Relaxed);
        crate::columnar::STATS_LEGACY_ENTRIES.store(0, std::sync::atomic::Ordering::Relaxed);
        let stats = docs.stats().unwrap();
        assert_eq!(stats.rows, 5000);
        assert_eq!(
            crate::columnar::SCAN_DOCS.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "metrics/columnar stats must not decode documents"
        );
        assert_eq!(
            crate::columnar::STATS_LEGACY_ENTRIES.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "metrics/columnar stats must not scan shard keyspaces"
        );
        // Poison the catalog with a marker that only a catalog read can return.
        // `list_indexes_by_shard` would return the real `n` index instead.
        let mut catalog = read_catalog(&docs.root).unwrap();
        catalog.indexes = Some(vec![vec![("catalog-sentinel".to_string(), false)]; 3]);
        publish_catalog(&docs.root, &mut catalog).unwrap();
        let indexes = docs.index_status();
        assert_eq!(indexes.len(), 3);
        assert!(
            indexes
                .iter()
                .all(|shard| shard == &vec![("catalog-sentinel".to_string(), false)]),
            "index_status must read the catalog, not list indexes by opening shards"
        );

        crate::columnar::SCAN_DOCS.store(0, std::sync::atomic::Ordering::Relaxed);
        let limit = 100;
        let (page, _) = docs.backfill_ttl("ts", 60, None, limit, true).unwrap();
        assert!(page.scanned <= (limit * 3) as u64);
        let touched = crate::columnar::SCAN_DOCS.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            touched <= ((limit as u64 + 512 + 16) * 3),
            "backfill touched {touched} documents for limit {limit} on 3 shards"
        );

        // A full `db.iter` stats scan would see these id keys disappear. The
        // counter cache must still report them, proving stats did not rescan.
        for store in &docs.stores {
            let mut wtxn = store.write_txn().unwrap();
            crate::columnar::delete_id_entries_for_test(
                &mut wtxn,
                store.env(),
                &docs.catalog().collection,
            )
            .unwrap();
            wtxn.commit().unwrap();
        }
        let rtxn = docs.stores[0].read_txn().unwrap();
        let scan = crate::columnar::stats_full_scan(
            &rtxn,
            docs.stores[0].env(),
            &docs.catalog().collection,
        )
        .unwrap();
        rtxn.commit().unwrap();
        assert_eq!(
            scan.id_bytes, 0,
            "test setup must leave no id bytes for a full scan"
        );
        let after = docs.stats().unwrap();
        assert!(after.id_bytes > 0, "stats rescanned the deleted id index");
    }

    #[test]
    fn slow_query_threshold_counts_boundary_requests_and_guards_overflow() {
        let metrics = ShardMetrics::new(5);
        // Below the threshold: not slow.
        metrics.record(0, std::time::Duration::from_millis(4), true);
        // Exactly at the threshold is slow, and stays a success.
        metrics.record(0, std::time::Duration::from_millis(5), true);
        // Above the threshold and failed: both counters move.
        metrics.record(1, std::time::Duration::from_millis(6), false);

        let snapshot = metrics.snapshot(3);
        assert_eq!(snapshot["slow_threshold_ms"], 5);
        let shards = snapshot["shards"].as_array().unwrap();
        assert_eq!(shards.len(), 3, "every shard keeps one stable row");
        assert_eq!(shards[0]["requests_total"], 2);
        assert_eq!(shards[0]["errors_total"], 0);
        assert_eq!(shards[0]["slow_queries_total"], 1);
        assert!(shards[0]["duration_ns_total"].as_u64().unwrap() >= 9_000_000);
        assert!(shards[0]["last_duration_ns"].as_u64().unwrap() >= 5_000_000);
        assert_eq!(shards[1]["requests_total"], 1);
        assert_eq!(shards[1]["errors_total"], 1);
        assert_eq!(shards[1]["slow_queries_total"], 1);
        // An untouched shard still reports a zero row instead of disappearing.
        assert_eq!(shards[2]["requests_total"], 0);
        assert_eq!(shards[2]["slow_queries_total"], 0);

        // The threshold multiply saturates instead of overflowing, so a huge
        // configured threshold can never make every request look slow.
        let huge = ShardMetrics::new(u64::MAX);
        huge.record(0, std::time::Duration::from_secs(1), true);
        assert_eq!(huge.snapshot(1)["shards"][0]["slow_queries_total"], 0);
    }

    #[test]
    fn slow_query_default_is_100_ms_and_env_override_is_parsed() {
        // `NONODB_SHARD_SLOW_MS` is process-global; keep this test serial so a
        // concurrent collection construction never observes the temporary
        // value and records different counters.
        static LOCK: Mutex<()> = Mutex::new(());
        let _guard = LOCK.lock().unwrap_or_else(|error| error.into_inner());
        let previous = std::env::var_os("NONODB_SHARD_SLOW_MS");
        std::env::remove_var("NONODB_SHARD_SLOW_MS");
        assert_eq!(shard_slow_threshold_ms(), 100);
        std::env::set_var("NONODB_SHARD_SLOW_MS", "250");
        assert_eq!(shard_slow_threshold_ms(), 250);
        std::env::set_var("NONODB_SHARD_SLOW_MS", "not-a-number");
        assert_eq!(shard_slow_threshold_ms(), 100, "invalid values fall back");
        match previous {
            Some(value) => std::env::set_var("NONODB_SHARD_SLOW_MS", value),
            None => std::env::remove_var("NONODB_SHARD_SLOW_MS"),
        }
    }

    #[test]
    fn group_projection_collects_all_accumulator_inputs() {
        let projection = projection_for_group(&json!({
            "_id": {"status": "$status"},
            "n": {"$count": {}},
            "sum": {"$sum": "$amount"},
            "p": {"$percentile": {"input": "$latency", "p": [0.5, 0.9]}},
            "v": {"$vwap": {"price": "$price", "volume": "$qty"}},
            "c": {"$corr": {"x": "$x", "y": "$y"}},
            "g": {"$gaugeAgg": {"input": "$level", "time": "$ts"}}
        }));
        let projection = projection.expect("no whole-document accumulator");
        let fields: std::collections::BTreeSet<_> =
            projection.as_object().unwrap().keys().cloned().collect();
        for expected in [
            "_id", "status", "amount", "latency", "price", "qty", "x", "y", "level", "ts",
        ] {
            assert!(
                fields.contains(expected),
                "missing projection field {expected}: {fields:?}"
            );
        }
        assert!(!fields.contains("$$ROOT"));
        // `$$ROOT` (or `$$CURRENT`) anywhere means the accumulator can observe
        // every field, so the projection must not truncate the document.
        for whole in ["$$ROOT", "$$CURRENT"] {
            assert!(
                projection_for_group(&json!({
                    "_id": "$g",
                    "doc": {"$first": whole}
                }))
                .is_none(),
                "{whole} must request the whole document"
            );
        }
    }

    fn suffix_options(shards: usize, map_size: usize) -> ShardOptions {
        ShardOptions {
            shards,
            map_size,
            key: ShardKey::Suffix,
            ..Default::default()
        }
    }

    #[test]
    fn map_report_is_per_shard_and_resize_persists_a_reopen_floor() {
        let root = tempfile::tempdir().unwrap();
        let docs =
            ShardedCollection::create(root.path(), "docs", suffix_options(2, 64 * 1024 * 1024))
                .unwrap();
        for index in 0..5 {
            docs.insert_one(json!({"_id": format!("hot-{index}-s0"), "n": index}))
                .unwrap();
        }

        let report = docs.map_report().unwrap();
        assert_eq!(report.len(), 2, "one row per physical shard");
        assert_eq!(report[0].shard, 0);
        assert!(report[0].used_bytes > 0);
        assert!(report[0].used_ratio > report[1].used_ratio);
        assert_eq!(
            report[0].free_bytes,
            report[0].map_size - report[0].used_bytes
        );
        assert!(
            report.iter().all(|shard| !shard.headroom_warning),
            "fresh shards must not warn: {report:?}"
        );

        let target = report[0].map_size as usize + 64 * 1024 * 1024;
        let resized = docs.resize_map_report(target).unwrap();
        assert_eq!(resized.len(), 2);
        assert!(resized.iter().all(|shard| shard.map_size == target as u64));
        assert!(resized
            .iter()
            .all(|shard| shard.old_size == 64 * 1024 * 1024));
        let collection_root = root.path().join("docs");
        assert!(persist_map_size_floor(&collection_root, target).unwrap());
        assert!(
            !persist_map_size_floor(&collection_root, target).unwrap(),
            "floor is idempotent"
        );
        docs.close();

        // A restart maps every shard from the persisted floor; a smaller
        // catalog value would reopen below the file high-water mark.
        let reopened = ShardedCollection::open(root.path(), "docs").unwrap();
        assert_eq!(reopened.catalog().map_size, target);
        assert!(reopened
            .map_report()
            .unwrap()
            .iter()
            .all(|shard| shard.map_size == target as u64));
        reopened
            .insert_one(json!({"_id": "after-reopen-s1", "n": 1}))
            .unwrap();
    }

    #[test]
    fn shard_exhaustion_is_a_typed_storage_full_error_naming_the_shard() {
        for error in [
            Error::Lmdb(heed::Error::Mdb(heed::MdbError::MapFull)),
            Error::Lmdb(heed::Error::Mdb(heed::MdbError::DbsFull)),
        ] {
            let mapped = ShardedCollection::storage_error_at("docs", 3, None, error);
            assert_eq!(mapped.code(), "storage_full");
            match mapped {
                Error::StorageFull {
                    collection,
                    shard,
                    reason,
                    ..
                } => {
                    assert_eq!(collection, "docs");
                    assert_eq!(shard, 3);
                    assert!(
                        reason.starts_with("map_full") || reason.starts_with("dbs_full"),
                        "unexpected reason: {reason}"
                    );
                }
                other => panic!("expected StorageFull, got {other:?}"),
            }
        }

        // Every other shard error keeps its own code so duplicate keys and
        // query errors are not relabelled as storage exhaustion.
        let duplicate = Error::DuplicateKey("a".into());
        assert!(matches!(
            ShardedCollection::storage_error_at("docs", 0, None, duplicate),
            Error::DuplicateKey(_)
        ));
    }

    #[test]
    fn limit_failure_in_insert_many_is_a_partial_commit_not_a_silent_truncation() {
        let root = tempfile::tempdir().unwrap();
        let docs =
            ShardedCollection::create(root.path(), "docs", suffix_options(2, 64 * 1024 * 1024))
                .unwrap();
        // A document size limit is a per-document limit: the shard that holds
        // the oversized document fails while the other shard commits. The
        // caller must see `partial_commit`, never a short `inserted_ids`.
        let oversized = "x".repeat(crate::MAX_DOCUMENT_BYTES + 10);
        let batch = vec![
            json!({"_id": "small-s0", "n": 1}),
            json!({"_id": "oversized-s1", "payload": oversized}),
        ];
        let error = docs.insert_many(&batch).unwrap_err();
        match error {
            Error::PartialCommit(details) => {
                let PartialCommitDetails {
                    operation,
                    committed_shards,
                    failed_shards,
                    retry_safe,
                    ..
                } = *details;
                assert_eq!(operation, "insert_many");
                assert_eq!(committed_shards, vec![0]);
                assert_eq!(failed_shards.len(), 1);
                assert_eq!(failed_shards[0].shard, 1);
                assert_eq!(failed_shards[0].code, "document_too_large");
                assert!(!retry_safe);
            }
            other => panic!("expected a typed partial_commit, got {other:?}"),
        }
        assert_eq!(docs.count(&json!({})).unwrap(), 1);
    }

    #[test]
    fn covering_index_on_shards_serves_projection_without_document_fetch() {
        let root = tempfile::tempdir().unwrap();
        let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
        for i in 0..30usize {
            docs.insert_one(json!({"_id": format!("doc-{i:03}"), "g": "x", "v": i}))
                .unwrap();
        }
        docs.create_index(&IndexSpec {
            fields: vec!["g".to_string()],
            name: String::new(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: vec!["v".to_string()],
            geo: false,
        })
        .unwrap();
        let query = FindQuery {
            filter: json!({"g": "x"}),
            projection: Some(json!({"g": 1, "v": 1, "_id": 0})),
            ..Default::default()
        };
        let plan = docs.explain_find(&query).unwrap();
        assert_eq!(plan["covering"], true, "{plan}");
        for row in plan["per_shard"].as_array().unwrap() {
            assert_eq!(row["plan"]["covering"], true, "{}", row["plan"]);
        }

        // Remove every id-index entry while keeping the secondary index and
        // the bucket data. A document fetch now fails, so a non-empty result
        // proves the projection came from the index value alone.
        for shard in 0..3 {
            let mut wtxn = docs.stores[shard].write_txn().unwrap();
            crate::columnar::delete_id_entries_for_test(
                &mut wtxn,
                docs.stores[shard].env(),
                &docs.catalog().collection,
            )
            .unwrap();
            wtxn.commit().unwrap();
            let local = docs.collection(shard).unwrap().find(&query).unwrap();
            assert!(!local.is_empty(), "shard {shard} returned no covering row");
            assert!(local.iter().all(|doc| doc.get("g") == Some(&json!("x"))));
            let count: usize = local.len();
            assert!(count > 0, "shard {shard} covering row count");
        }
        let rows = docs.find(&query).unwrap();
        assert_eq!(rows.len(), 30, "covering rows from every shard");
        assert!(rows.iter().all(|doc| doc.get("g") == Some(&json!("x"))));
    }

    fn graph_cypher(query: &str) -> CypherOptions {
        CypherOptions {
            query: query.to_string(),
            params: json!({}),
            max_rows: 1_000,
            max_operations: 1_000_000,
            timeout_ms: None,
            max_depth: 0,
            max_memory_bytes: 64 * 1024 * 1024,
            gds_max_nodes: 100_000,
            gds_max_edges: 1_000_000,
            gds_max_memory_bytes: 256 * 1024 * 1024,
            gds_timeout_ms: None,
        }
    }

    fn graph_def(nodes: &str, edges: &str) -> GraphDef {
        GraphDef {
            node_collection: nodes.into(),
            edge_collection: edges.into(),
            from_field: "from".into(),
            to_field: "to".into(),
            label_field: "label".into(),
            weight_field: "weight".into(),
            valid_from_field: String::new(),
            valid_to_field: String::new(),
            directed: true,
            generation: 0,
        }
    }

    fn node_docs() -> Vec<Value> {
        vec![
            json!({"_id": "n1", "name": "Alice", "labels": ["Person"]}),
            json!({"_id": "n2", "name": "Bob", "labels": ["Person"]}),
            json!({"_id": "n3", "name": "Carol", "labels": ["Person"]}),
        ]
    }

    fn edge_docs() -> Vec<Value> {
        vec![
            json!({"_id": "e1", "from": "n1", "to": "n2", "label": "KNOWS"}),
            json!({"_id": "e2", "from": "n2", "to": "n3", "label": "KNOWS"}),
        ]
    }

    #[test]
    fn set_graph_rejects_a_divergent_node_collection_before_mutating() {
        for shards in [1usize, 3usize] {
            let root = tempfile::tempdir().unwrap();
            let mut nodes =
                ShardedCollection::create(root.path(), "nodes", options(shards)).unwrap();
            let edges = ShardedCollection::create(root.path(), "edges", options(shards)).unwrap();

            let err = nodes.set_graph(graph_def("other", "edges")).unwrap_err();
            assert_eq!(err.code(), "invalid_query", "shards={shards}");
            assert!(
                err.to_string()
                    .contains("graph `node_collection` must equal `coll`"),
                "shards={shards}: {err}"
            );
            // The refused bind must not touch any shard: no node definition,
            // no edge definition and no rebuild state.
            assert!(nodes.get_graph().unwrap().is_none(), "shards={shards}");
            assert!(edges.get_graph().unwrap().is_none(), "shards={shards}");
            for collection in nodes.collections.iter().chain(edges.collections.iter()) {
                assert_shard_has_no_graph(collection);
            }

            // The matching definition still binds and serves normally.
            let bound = nodes.set_graph(graph_def("nodes", "edges")).unwrap();
            assert_eq!(bound["binding"], "cross_collection", "shards={shards}");
            assert_eq!(
                nodes.get_graph().unwrap().unwrap().edge_collection,
                "edges",
                "shards={shards}"
            );
        }
    }

    fn assert_shard_has_no_graph(collection: &crate::collection::Collection) {
        let rtxn = collection.read_txn().unwrap();
        assert!(collection.get_graph_in(&rtxn).unwrap().is_none());
        assert!(collection.graph_rebuild_state_in(&rtxn).unwrap().is_none());
    }

    #[test]
    fn cross_collection_graph_one_shard_returns_rows() {
        let root = tempfile::tempdir().unwrap();
        let mut nodes = ShardedCollection::create(root.path(), "nodes", options(1)).unwrap();
        let edges = ShardedCollection::create(root.path(), "edges", options(1)).unwrap();
        nodes.insert_many(&node_docs()).unwrap();
        edges.insert_many(&edge_docs()).unwrap();
        let bound = nodes.set_graph(graph_def("nodes", "edges")).unwrap();
        assert_eq!(bound["binding"], "cross_collection", "{bound}");
        let out = nodes
            .graph_cypher(graph_cypher(
                "MATCH (n:Person)-[:KNOWS]->(m:Person) RETURN n.name AS a, m.name AS b ORDER BY a",
            ))
            .unwrap();
        let rows = out["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 2, "{out}");
        assert_eq!(rows[0]["a"], json!("Alice"));
        assert_eq!(rows[0]["b"], json!("Bob"));
        assert_eq!(rows[1]["a"], json!("Bob"));
        assert_eq!(rows[1]["b"], json!("Carol"));
    }

    #[test]
    fn cross_collection_graph_sees_writes_after_bind() {
        let root = tempfile::tempdir().unwrap();
        let mut nodes = ShardedCollection::create(root.path(), "nodes", options(1)).unwrap();
        let edges = ShardedCollection::create(root.path(), "edges", options(1)).unwrap();
        nodes.insert_many(&node_docs()).unwrap();
        nodes.set_graph(graph_def("nodes", "edges")).unwrap();
        let empty = nodes
            .graph_cypher(graph_cypher(
                "MATCH (n:Person) RETURN n.name AS name ORDER BY name",
            ))
            .unwrap();
        assert_eq!(empty["rows"].as_array().unwrap().len(), 3, "{empty}");
        edges
            .insert_one(json!({"_id": "e1", "from": "n1", "to": "n2", "label": "KNOWS"}))
            .unwrap();
        let first = nodes
            .graph_cypher(graph_cypher("MATCH ()-[r:KNOWS]->() RETURN r._id AS id"))
            .unwrap();
        assert_eq!(first["rows"], json!([{"id": "e1"}]), "{first}");
        edges
            .insert_one(json!({"_id": "e2", "from": "n2", "to": "n3", "label": "KNOWS"}))
            .unwrap();
        let second = nodes
            .graph_cypher(graph_cypher(
                "MATCH ()-[r:KNOWS]->() RETURN r._id AS id ORDER BY id",
            ))
            .unwrap();
        assert_eq!(
            second["rows"],
            json!([{"id": "e1"}, {"id": "e2"}]),
            "{second}"
        );
        edges
            .update(&json!({"_id": "e2"}), &json!({"$set": {"to": "n1"}}), false)
            .unwrap();
        let third = nodes
            .graph_cypher(graph_cypher(
                "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS a, b.name AS b ORDER BY a",
            ))
            .unwrap();
        let names: Vec<(String, String)> = third["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row["a"].as_str().unwrap().to_string(),
                    row["b"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        assert_eq!(
            names,
            vec![
                ("Alice".to_string(), "Bob".to_string()),
                ("Bob".to_string(), "Alice".to_string()),
            ],
            "{third}"
        );
        edges.delete(&json!({"_id": "e1"}), false).unwrap();
        let fourth = nodes
            .graph_cypher(graph_cypher("MATCH ()-[r:KNOWS]->() RETURN r._id AS id"))
            .unwrap();
        assert_eq!(fourth["rows"], json!([{"id": "e2"}]), "{fourth}");
    }

    #[test]
    fn cross_collection_graph_survives_restart() {
        let root = tempfile::tempdir().unwrap();
        {
            let mut nodes = ShardedCollection::create(root.path(), "nodes", options(1)).unwrap();
            let edges = ShardedCollection::create(root.path(), "edges", options(1)).unwrap();
            nodes.insert_many(&node_docs()).unwrap();
            edges.insert_many(&edge_docs()).unwrap();
            let bound = nodes.set_graph(graph_def("nodes", "edges")).unwrap();
            assert_eq!(bound["binding"], "cross_collection", "{bound}");
        }
        let nodes = ShardedCollection::open_shared(root.path(), "nodes").unwrap();
        let def = nodes
            .get_graph()
            .unwrap()
            .expect("graph definition survived");
        assert_eq!(def.node_collection, "nodes");
        assert_eq!(def.edge_collection, "edges");
        let out = nodes
            .graph_cypher(graph_cypher(
                "MATCH (n:Person)-[:KNOWS]->(m) RETURN n.name AS a, m.name AS b ORDER BY a",
            ))
            .unwrap();
        assert_eq!(out["rows"].as_array().unwrap().len(), 2, "{out}");
        // A write after restart still maintains adjacency.
        let edges = ShardedCollection::open_shared(root.path(), "edges").unwrap();
        edges
            .insert_one(json!({"_id": "e3", "from": "n3", "to": "n1", "label": "KNOWS"}))
            .unwrap();
        let out = nodes
            .graph_cypher(graph_cypher(
                "MATCH (n:Person)-[:KNOWS]->(m) RETURN count(*) AS c",
            ))
            .unwrap();
        assert_eq!(out["rows"], json!([{"c": 3}]), "{out}");
    }

    #[test]
    fn cross_collection_graph_multi_shard_is_not_partial() {
        let root = tempfile::tempdir().unwrap();
        let mut nodes = ShardedCollection::create(root.path(), "nodes", options(3)).unwrap();
        let edges = ShardedCollection::create(root.path(), "edges", options(2)).unwrap();
        nodes.insert_many(&node_docs()).unwrap();
        edges.insert_many(&edge_docs()).unwrap();
        let bound = nodes.set_graph(graph_def("nodes", "edges")).unwrap();
        assert_eq!(bound["binding"], "cross_collection", "{bound}");
        let out = nodes
            .graph_cypher(graph_cypher(
                "MATCH (n:Person)-[:KNOWS]->(m:Person) RETURN n.name AS a, m.name AS b ORDER BY a",
            ))
            .unwrap();
        assert_eq!(out["rows"].as_array().unwrap().len(), 2, "{out}");
        let all = nodes
            .graph_cypher(graph_cypher(
                "MATCH (n:Person) RETURN n.name AS name ORDER BY name",
            ))
            .unwrap();
        assert_eq!(all["rows"].as_array().unwrap().len(), 3, "{all}");
    }

    #[test]
    fn cross_collection_graph_repairs_binding_after_grow() {
        let root = tempfile::tempdir().unwrap();
        let mut nodes = ShardedCollection::create(root.path(), "nodes", options(1)).unwrap();
        {
            let edges = ShardedCollection::create(root.path(), "edges", options(1)).unwrap();
            nodes.insert_many(&node_docs()).unwrap();
            edges.insert_many(&edge_docs()).unwrap();
            nodes.set_graph(graph_def("nodes", "edges")).unwrap();
        }
        // Grow only the edge side: the new shard starts without the graph
        // binding. The next writable open must copy shard 0's binding so edges
        // landing on the new shard keep maintaining adjacency.
        let report = add_shard(root.path(), "edges").unwrap();
        assert_eq!(report.shards_after, 2);
        let edges = ShardedCollection::open(root.path(), "edges").unwrap();
        assert_eq!(edges.shard_count(), 2);
        // Find an edge id routed to the new shard and insert it.
        let new_id = (0..10_000)
            .map(|n| format!("grow-{n}"))
            .find(|id| edges.route_shard(id) == 1)
            .unwrap();
        edges
            .insert_one(json!({"_id": new_id, "from": "n3", "to": "n1", "label": "KNOWS"}))
            .unwrap();
        let out = nodes
            .graph_cypher(graph_cypher(
                "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN count(*) AS c",
            ))
            .unwrap();
        assert_eq!(out["rows"], json!([{"c": 3}]), "{out}");
        let all = nodes
            .graph_cypher(graph_cypher(
                "MATCH ()-[r:KNOWS]->() RETURN r._id AS id ORDER BY id",
            ))
            .unwrap();
        assert_eq!(all["rows"].as_array().unwrap().len(), 3, "{all}");
    }

    #[test]
    fn cross_collection_graph_refuses_unbound_topology_instead_of_partial() {
        let root = tempfile::tempdir().unwrap();
        let mut nodes = ShardedCollection::create(root.path(), "nodes", options(1)).unwrap();
        nodes.insert_many(&node_docs()).unwrap();
        {
            let edges = ShardedCollection::create(root.path(), "edges", options(2)).unwrap();
            edges.insert_many(&edge_docs()).unwrap();
            nodes.set_graph(graph_def("nodes", "edges")).unwrap();
        }
        // Simulate a crash after a topology change: every edge shard lost the
        // binding. A read must refuse with a typed unsupported operation rather
        // than answer from an unbound (empty adjacency) topology.
        {
            let edges = ShardedCollection::open_shared(root.path(), "edges").unwrap();
            for shard in &edges.collections {
                shard.drop_graph().unwrap();
            }
        }
        let error = nodes
            .graph_cypher(graph_cypher("MATCH ()-[r:KNOWS]->() RETURN r._id AS id"))
            .unwrap_err();
        assert!(
            matches!(error, Error::ShardedUnsupported { .. }),
            "expected typed refusal, got {error:?}"
        );
        assert!(error.to_string().contains("graph binding"), "{error}");
        // Re-binding is the documented repair and restores complete answers.
        nodes.set_graph(graph_def("nodes", "edges")).unwrap();
        let out = nodes
            .graph_cypher(graph_cypher(
                "MATCH ()-[r:KNOWS]->() RETURN r._id AS id ORDER BY id",
            ))
            .unwrap();
        assert_eq!(out["rows"].as_array().unwrap().len(), 2, "{out}");
    }

    #[test]
    fn sharded_columnar_delete_all_then_reinsert_batch_is_allowed() {
        // The TCK fixture cycle on the one-shard columnar default: delete every
        // document, then insert the named graph again with the same ids. The
        // compressed settings select the batch insert path, which must also
        // reuse tombstoned slots instead of reporting a duplicate.

        let root = tempfile::tempdir().unwrap();
        let mut opts = options(1);
        opts.settings = crate::columnar::Settings {
            bucket_max_docs: 128,
            compression: crate::bucket_codec::Compression::Max,
            ..Default::default()
        };
        let docs = ShardedCollection::create(root.path(), "docs", opts).unwrap();
        docs.insert_many(&[json!({"_id": "n1", "v": 1}), json!({"_id": "n2", "v": 2})])
            .unwrap();
        assert_eq!(docs.delete(&json!({}), true).unwrap(), 2);
        docs.insert_many(&[json!({"_id": "n1", "v": 3}), json!({"_id": "n2", "v": 4})])
            .unwrap();
        assert_eq!(docs.find(&FindQuery::default()).unwrap().len(), 2);
    }

    #[test]
    fn cross_collection_graph_binds_before_writes_compressed() {
        let root = tempfile::tempdir().unwrap();
        let mut opts = options(1);
        opts.settings = crate::columnar::Settings {
            bucket_max_docs: 128,
            compression: crate::bucket_codec::Compression::Max,
            ..Default::default()
        };
        let mut nodes = ShardedCollection::create(root.path(), "nodes", opts.clone()).unwrap();
        let edges = ShardedCollection::create(root.path(), "edges", opts).unwrap();
        nodes.set_graph(graph_def("nodes", "edges")).unwrap();
        nodes.insert_many(&node_docs()).unwrap();
        edges.insert_many(&edge_docs()).unwrap();
        let out = nodes
            .graph_cypher(graph_cypher("MATCH (n) RETURN n._id AS id ORDER BY id"))
            .unwrap();
        assert_eq!(out["rows"].as_array().unwrap().len(), 3, "{out}");
    }
}
