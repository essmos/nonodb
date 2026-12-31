//! Per-shard replication for sharded (columnar) collections.
//!
//! Sharded collections own one LMDB environment per shard.  Each shard
//! environment already contains its own `_replication` sub-database and its
//! own local sequence, so a shard write and its log entry are committed by the
//! same LMDB transaction.  There is intentionally no global sequence and no
//! coordinator: the shard is the unit of ordering.
//!
//! This module is the offline/operator side of that design.  It discovers the
//! shard layout below a data root, reads per-shard heads and applied cursors,
//! applies contiguous shard transactions to a replica, performs a full-root
//! bootstrap/resync, computes the global prune watermark and performs the
//! manual, fenced promotion checks.  Transport (a local directory or a remote
//! tunnel exposing the same files) is deliberately outside this module.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::replication::ReplicationChange;
use crate::shard::{
    read_catalog, recheck_shard_indexes_in, write_catalog, ShardCatalog, ShardHealth,
    ShardIndexRecheck,
};
use crate::{Error, Result, Store};

/// File that records the operator-visible replication role/epoch of a replica
/// root.  It is written before any writer is allowed to accept on a promoted
/// replica and is never part of the shard data itself.
pub const REPLICA_CATALOG_FILE: &str = "replication-catalog.json";
/// Legacy peer-fencing token file accepted by the daemon.
pub const PEER_TOKEN_FILE: &str = "cluster-peer-token";
/// Prefix of shard directories created by `ShardedCollection`.
pub const SHARD_DIR_PREFIX: &str = "shard-";
/// Marker written before a shard bootstrap copies files.  A surviving marker
/// means the copy was interrupted; the file-level progress journal lets the
/// next attempt resume instead of restarting every file.
pub const SHARD_BOOTSTRAP_MARKER: &str = ".bootstrap-incomplete";
/// File-level bootstrap journal written next to the marker.  It records the
/// source head of the snapshot and the size of every file already copied, so a
/// resumed attempt can skip completed files and still be consistent.
pub const SHARD_BOOTSTRAP_PROGRESS: &str = ".bootstrap-progress";

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

/// Explicitly releases an LMDB environment.  heed keeps an environment handle
/// in its process-wide registry until `prepare_for_closing` is called, so
/// callers that may reopen the same shard in one process must use this helper.
fn close_store(store: Store) {
    let env = store.env().clone();
    drop(store);
    env.prepare_for_closing().wait();
}

/// One physical shard discovered below a data root.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardLocation {
    /// Database directory name (`default` when the root itself is a database).
    pub database: String,
    /// Logical collection name.
    pub collection: String,
    /// Physical collection database inside each shard environment
    /// (`catalog.collection`; `docs` for implicitly created collections).
    pub data_collection: String,
    /// Physical shard id from `catalog.json`.
    pub shard: usize,
    /// Catalog directory (the logical collection root).
    pub collection_root: PathBuf,
    /// Database root that owns `collection_root`.
    pub database_root: PathBuf,
    /// Absolute shard environment directory.
    pub path: PathBuf,
    /// Path relative to the data root.  This is the stable replication key.
    pub relative: String,
}

impl ShardLocation {
    pub fn key(&self) -> String {
        format!("{}/{}/{}", self.database, self.collection, self.shard)
    }

    pub fn store_key(&self) -> String {
        self.relative.clone()
    }
}

/// Per-shard progress used by status, lag and promotion.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardProgress {
    pub database: String,
    pub collection: String,
    pub shard: usize,
    pub relative: String,
    pub origin: Option<String>,
    pub epoch: u64,
    pub head: u64,
    pub applied: u64,
    pub lag: u64,
    pub replica_present: bool,
    /// Catalog version the shard belongs to.  A replica shard must never apply
    /// data for a catalog version newer than the one it has installed.
    #[serde(default)]
    pub catalog_version: u64,
    /// Routing epoch that produced the shard map.  Copied with the catalog and
    /// reported next to `catalog_version` so an operator can spot topology
    /// drift without opening every shard.
    #[serde(default)]
    pub routing_epoch: u64,
    /// Catalog shard state (`active`, `building`, `failed`, ...).
    #[serde(default)]
    pub state: String,
    /// Number of index definitions recorded for this shard in the catalog.
    #[serde(default)]
    pub index_count: usize,
}

impl ShardProgress {
    pub fn key(&self) -> String {
        format!("{}/{}/{}", self.database, self.collection, self.shard)
    }
}

/// Aggregate per-shard status.  `max_lag` is the value an operator alert uses.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct LagReport {
    pub shards: Vec<ShardProgress>,
    pub max_lag: u64,
    pub watermark: u64,
    pub caught_up: bool,
    pub generated_at_ms: u64,
}

impl LagReport {
    pub fn lagging_shard(&self) -> Option<&ShardProgress> {
        self.shards.iter().find(|shard| shard.lag > 0)
    }

    pub fn max_lag_shard(&self) -> Option<&ShardProgress> {
        self.shards.iter().max_by_key(|shard| shard.lag)
    }

    pub fn to_json(&self) -> serde_json::Value {
        json!({
            "shards": self.shards,
            "max_lag": self.max_lag,
            "watermark": self.watermark,
            "caught_up": self.caught_up,
            "generated_at_ms": self.generated_at_ms,
        })
    }
}

/// Replica role/epoch catalog written by promotion and prune.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicaCatalog {
    pub version: u32,
    pub role: String,
    pub epoch: u64,
    pub origin: Option<String>,
    pub node_id: Option<String>,
    pub watermark: u64,
    pub promoted_at_ms: u64,
    pub fenced: bool,
    pub peer_token_sha256: Option<String>,
    pub shards: BTreeMap<String, ReplicaShardState>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct ReplicaShardState {
    pub head: u64,
    pub applied: u64,
    pub lag: u64,
    pub epoch: u64,
}

impl Default for ReplicaCatalog {
    fn default() -> Self {
        Self {
            version: 1,
            role: "replica".into(),
            epoch: 0,
            origin: None,
            node_id: None,
            watermark: 0,
            promoted_at_ms: 0,
            fenced: false,
            peer_token_sha256: None,
            shards: BTreeMap::new(),
        }
    }
}

impl ReplicaCatalog {
    pub fn from_report(report: &LagReport, origin: Option<String>) -> Self {
        let mut shards = BTreeMap::new();
        for shard in &report.shards {
            shards.insert(
                shard.key(),
                ReplicaShardState {
                    head: shard.head,
                    applied: shard.applied,
                    lag: shard.lag,
                    epoch: shard.epoch,
                },
            );
        }
        Self {
            version: 1,
            role: "replica".into(),
            epoch: 0,
            origin,
            node_id: None,
            watermark: report.watermark,
            promoted_at_ms: 0,
            fenced: false,
            peer_token_sha256: None,
            shards,
        }
    }

    pub fn refresh_shards(&mut self, report: &LagReport) {
        self.shards.clear();
        for shard in &report.shards {
            self.shards.insert(
                shard.key(),
                ReplicaShardState {
                    head: shard.head,
                    applied: shard.applied,
                    lag: shard.lag,
                    epoch: shard.epoch,
                },
            );
        }
        self.watermark = report.watermark;
    }
}

/// One replicated shard catalog (topology) entry.
#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct CatalogProgress {
    pub database: String,
    pub collection: String,
    pub collection_root: String,
    pub catalog_version: u64,
    pub routing_epoch: u64,
    pub shard_count: usize,
    pub applied: bool,
}

/// Result of applying shard logs to a replica root.
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct SyncReport {
    pub source: String,
    pub replica: String,
    pub origin: Option<String>,
    pub full_root_copy: bool,
    pub shards_before: Vec<ShardProgress>,
    pub shards_after: Vec<ShardProgress>,
    pub applied_transactions: u64,
    pub copied_shards: usize,
    pub max_lag_before: u64,
    pub max_lag_after: u64,
    pub watermark: u64,
    /// Highest catalog version observed while syncing.
    #[serde(default)]
    pub catalog_version: u64,
    /// Routing epoch observed while syncing.
    #[serde(default)]
    pub routing_epoch: u64,
    /// Catalog/topology changes applied in this sync.  Empty when a full root
    /// copy already carried the catalogs.
    #[serde(default)]
    pub catalogs: Vec<CatalogProgress>,
    /// True when the sync returned an error after one or more shards had
    /// already been applied.  A partial apply is never reported as success.
    #[serde(default)]
    pub partial: bool,
}

impl SyncReport {
    pub fn is_partial(&self) -> bool {
        self.partial
    }
}

/// Typed failure returned by shard log/catalog replication.
///
/// The standard replication path surfaces typed errors with a stable code.
/// Sharded replication must do the same: a gap, a catalog mismatch, or a
/// half-applied batch cannot degrade into a generic string or a silent `Ok`.
#[derive(Clone, Debug)]
pub struct SyncError {
    pub code: &'static str,
    pub message: String,
    pub shard: Option<String>,
    pub catalog_version: Option<u64>,
    pub routing_epoch: Option<u64>,
    pub partial_report: Option<Box<SyncReport>>,
}

pub const SYNC_GAP: &str = "replication_gap";
pub const SYNC_CATALOG_MISMATCH: &str = "catalog_mismatch";
pub const SYNC_CATALOG_AHEAD: &str = "catalog_ahead";
pub const SYNC_REPLICA_AHEAD: &str = "replica_ahead";
pub const SYNC_PARTIAL_APPLY: &str = "partial_apply";
pub const SYNC_IO: &str = "replication_io";

impl SyncError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            shard: None,
            catalog_version: None,
            routing_epoch: None,
            partial_report: None,
        }
    }

    pub fn gap(shard: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(SYNC_GAP, message).with_shard(shard)
    }

    pub fn catalog(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(code, message)
    }

    pub fn with_shard(mut self, shard: impl Into<String>) -> Self {
        self.shard = Some(shard.into());
        self
    }

    pub fn with_catalog(mut self, version: u64, routing_epoch: u64) -> Self {
        self.catalog_version = Some(version);
        self.routing_epoch = Some(routing_epoch);
        self
    }

    pub fn with_partial(mut self, report: SyncReport) -> Self {
        let mut report = report;
        report.partial = true;
        if self.code != SYNC_CATALOG_MISMATCH && self.code != SYNC_CATALOG_AHEAD {
            self.code = SYNC_PARTIAL_APPLY;
        }
        self.partial_report = Some(Box::new(report));
        self
    }

    pub fn is_partial(&self) -> bool {
        self.partial_report.is_some()
    }

    pub fn to_json(&self) -> serde_json::Value {
        json!({
            "code": self.code,
            "message": self.message,
            "shard": self.shard,
            "catalog_version": self.catalog_version,
            "routing_epoch": self.routing_epoch,
            "partial": self.is_partial(),
            "partial_report": self.partial_report,
        })
    }
}

impl std::fmt::Display for SyncError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for SyncError {}

impl From<Error> for SyncError {
    fn from(error: Error) -> Self {
        Self::new(SYNC_IO, error.to_string())
    }
}

impl From<std::io::Error> for SyncError {
    fn from(error: std::io::Error) -> Self {
        Self::new(SYNC_IO, error.to_string())
    }
}

impl From<serde_json::Error> for SyncError {
    fn from(error: serde_json::Error) -> Self {
        Self::new(SYNC_IO, error.to_string())
    }
}

/// Result of a hard resync (all shard directories removed, then recopied).
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct ResyncReport {
    pub cleared_shards: usize,
    pub cleared_collections: usize,
    pub synced: SyncReport,
}

/// Result of prune.
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
pub struct PruneReport {
    pub watermark: u64,
    pub pruned_records: u64,
    pub shards: Vec<ShardPrune>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ShardPrune {
    pub key: String,
    pub applied: u64,
    /// Minimum replica acknowledgement consumed for this shard.  `None` when
    /// the prune did not require ACKs or the shard has no replica ack yet.
    #[serde(default)]
    pub acked: Option<u64>,
    pub pruned: u64,
}

/// Typed failure returned by shard-log pruning.  A partial report is attached
/// when some shards were pruned before the failure, so a caller never sees a
/// silent half-prune.
#[derive(Clone, Debug)]
pub struct PruneError {
    pub code: &'static str,
    pub message: String,
    pub shard: Option<String>,
    pub partial_report: Option<Box<PruneReport>>,
}

pub const PRUNE_NO_REPLICA_ACKS: &str = "no_replica_acks";
pub const PRUNE_PARTIAL: &str = "prune_partial";

impl PruneError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            shard: None,
            partial_report: None,
        }
    }

    pub fn with_shard(mut self, shard: impl Into<String>) -> Self {
        self.shard = Some(shard.into());
        self
    }

    pub fn with_partial(mut self, report: PruneReport) -> Self {
        self.code = PRUNE_PARTIAL;
        self.partial_report = Some(Box::new(report));
        self
    }

    pub fn is_partial(&self) -> bool {
        self.partial_report.is_some()
    }

    pub fn to_json(&self) -> serde_json::Value {
        json!({
            "code": self.code,
            "message": self.message,
            "shard": self.shard,
            "partial": self.is_partial(),
            "partial_report": self.partial_report,
        })
    }
}

impl std::fmt::Display for PruneError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for PruneError {}

impl From<Error> for PruneError {
    fn from(error: Error) -> Self {
        Self::new(SYNC_IO, error.to_string())
    }
}

/// Read-only prune plan for every shard below one database root.  Planning
/// reads the per-shard applied cursor and, when ACKs are required, the minimum
/// replica acknowledgement recorded inside each shard environment.  Nothing is
/// deleted until the plan is applied.
#[derive(Clone, Debug, Default)]
pub struct ShardPrunePlan {
    /// Minimum safe sequence across all planned shards (and the caller cap).
    pub watermark: u64,
    pub require_acks: bool,
    pub shards: Vec<PlannedShardPrune>,
}

#[derive(Clone, Debug)]
pub struct PlannedShardPrune {
    pub location: ShardLocation,
    pub applied: u64,
    pub acked: Option<u64>,
    /// Safe sequence for this shard: the replica ACK capped by the source
    /// head when ACKs are required, otherwise the applied cursor.
    pub safe_point: u64,
}

/// Proof that the old primary was fenced before promotion.  The proof is
/// produced by the caller (the CLI rotates a peer token) and must be present
/// for a promotion to succeed.  The library never guesses fencing.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FencingProof {
    pub method: String,
    pub peer_token_sha256: String,
    pub fenced_at_ms: u64,
}

/// Result of a manual promotion.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PromotionReport {
    pub promoted: bool,
    pub role: String,
    pub epoch: u64,
    pub node_id: String,
    pub origin: Option<String>,
    pub watermark: u64,
    pub shards: Vec<ShardProgress>,
    pub max_lag: u64,
    pub fencing: FencingProof,
}

#[derive(Debug)]
pub enum PromotionError {
    NotCaughtUp {
        shard: String,
        lag: u64,
        applied: u64,
        head: u64,
        report: LagReport,
    },
    FencingRequired,
    EpochMismatch {
        expected: u64,
        actual: u64,
    },
    Other(String),
}

impl std::fmt::Display for PromotionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotCaughtUp { shard, lag, .. } => write!(
                f,
                "promotion refused: shard `{shard}` lags by {lag} sequences"
            ),
            Self::FencingRequired => write!(
                f,
                "promotion refused: old primary could not be fenced (peer token rotation is required)"
            ),
            Self::EpochMismatch { expected, actual } => write!(
                f,
                "promotion refused: expected epoch {expected}, replica catalog epoch is {actual}"
            ),
            Self::Other(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for PromotionError {}

fn relative_string(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

fn safe_component(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && !name.contains('/')
        && !name.contains('\\')
        && !name.contains('\0')
}

/// Recursively finds every `catalog.json` below `root` without following
/// symlinks and without descending into shard data directories.
pub fn discover_shards(root: impl AsRef<Path>) -> Result<Vec<ShardLocation>> {
    let root = root.as_ref();
    if !root.is_dir() {
        return Err(Error::Query(format!(
            "data root is not a directory: {}",
            root.display()
        )));
    }
    let mut catalogs = Vec::new();
    find_catalogs(root, 0, &mut catalogs)?;
    catalogs.sort();
    let mut out = Vec::new();
    for collection_root in catalogs {
        let catalog = read_catalog(&collection_root)?;
        let database_root = collection_root
            .parent()
            .filter(|parent| *parent != root)
            .unwrap_or(root)
            .to_path_buf();
        let database = if database_root == root {
            "default".to_string()
        } else {
            database_root
                .file_name()
                .and_then(|name| name.to_str())
                .filter(|name| !name.is_empty())
                .unwrap_or("default")
                .to_string()
        };
        for shard in &catalog.shards {
            let mut shard_path = catalog.shard_path(&database_root, shard);
            if !shard_path.join("data.mdb").is_file() {
                let direct = catalog.shard_path(&collection_root, shard);
                if direct.join("data.mdb").is_file() {
                    shard_path = direct;
                }
            }
            out.push(ShardLocation {
                database: database.clone(),
                collection: catalog.name.clone(),
                data_collection: catalog.collection.clone(),
                shard: shard.id,
                collection_root: collection_root.clone(),
                database_root: database_root.clone(),
                relative: relative_string(root, &shard_path),
                path: shard_path,
            });
        }
    }
    out.sort_by_key(|left| left.key());
    Ok(out)
}

fn find_catalogs(path: &Path, depth: usize, out: &mut Vec<PathBuf>) -> Result<()> {
    if depth > 4 {
        return Ok(());
    }
    let entries = match fs::read_dir(path) {
        Ok(entries) => entries,
        Err(_) => return Ok(()),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if !entry.file_type()?.is_dir() {
            continue;
        }
        if name == ".node"
            || name == "seg"
            || name == "search"
            || name == "vector-ann"
            || name == "backups"
            || name == "backup-keys"
            || name.starts_with(SHARD_DIR_PREFIX)
            || name.starts_with(".bootstrap-")
            || name.starts_with(".branch-")
        {
            continue;
        }
        let child = entry.path();
        // A sharded PITR snapshot stored below the data root contains its own
        // catalog copies. It is derived history, never a live database, so it
        // must not be discovered as a second collection.
        if child
            .join(crate::sharded_pitr::SHARDED_SNAPSHOT_MANIFEST)
            .is_file()
            || child
                .join(crate::sharded_pitr::SHARDED_SNAPSHOT_MARKER)
                .is_file()
        {
            continue;
        }
        if child.join("catalog.json").is_file() {
            out.push(child.clone());
            // A collection directory contains only shard environments plus
            // catalog/sidecar files; do not look for nested catalogs.
            continue;
        }
        find_catalogs(&child, depth + 1, out)?;
    }
    Ok(())
}

/// One catalog found below a data root: the collection directory, parsed
/// catalog, and owning database name.
#[derive(Clone, Debug)]
pub struct CatalogSource {
    pub collection_root: PathBuf,
    pub catalog: ShardCatalog,
    pub database: String,
}

/// Discovers every shard catalog below `root` without opening a shard
/// environment.  Catalog files are the replication metadata source of truth.
pub fn discover_catalogs(root: impl AsRef<Path>) -> Result<Vec<CatalogSource>> {
    let root = root.as_ref();
    let mut paths = Vec::new();
    find_catalogs(root, 0, &mut paths)?;
    paths.sort();
    let mut out = Vec::with_capacity(paths.len());
    for collection_root in paths {
        let catalog = read_catalog(&collection_root)?;
        let database_root = collection_root
            .parent()
            .filter(|parent| *parent != root)
            .unwrap_or(root)
            .to_path_buf();
        let database = if database_root == root {
            "default".to_string()
        } else {
            database_root
                .file_name()
                .and_then(|name| name.to_str())
                .filter(|name| !name.is_empty())
                .unwrap_or("default")
                .to_string()
        };
        out.push(CatalogSource {
            collection_root,
            catalog,
            database,
        });
    }
    Ok(out)
}

fn catalog_relative(root: &Path, collection_root: &Path) -> String {
    relative_string(root, collection_root)
}

fn catalog_progress(source_root: &Path, source: &CatalogSource, applied: bool) -> CatalogProgress {
    CatalogProgress {
        database: source.database.clone(),
        collection: source.catalog.name.clone(),
        collection_root: catalog_relative(source_root, &source.collection_root),
        catalog_version: source.catalog.version,
        routing_epoch: source.catalog.routing_epoch,
        shard_count: source.catalog.shards.len(),
        applied,
    }
}

/// Compares a local replica catalog with the source catalog and returns
/// whether the source catalog must be installed.  This is the typed catalog
/// gate for sharded replication:
///
/// * equal version + equal routing epoch + equal shard count is an idempotent
///   no-op (reconnect-safe);
/// * a local version newer than the source is `catalog_ahead`;
/// * a different routing epoch or shard count at the same version is
///   `catalog_mismatch`;
/// * equal shard count at a newer source version is a normal metadata update
///   (for example a TTL or index change) and is applied in place.
///
/// `Ok(true)` means install, `Ok(false)` means already identical.  All
/// disagreements are typed so a caller cannot mistake a topology mismatch for
/// success.
fn compare_catalog(
    local: Option<&ShardCatalog>,
    source: &ShardCatalog,
) -> std::result::Result<bool, SyncError> {
    let source_version = source.version;
    let source_epoch = source.routing_epoch;
    let source_shards = source.shards.len();
    let Some(local) = local else {
        return Ok(true);
    };
    if local.version > source_version {
        return Err(SyncError::catalog(
            SYNC_CATALOG_AHEAD,
            format!(
                "replica catalog `{}` version {} is ahead of source version {}",
                source.name, local.version, source_version
            ),
        )
        .with_catalog(local.version, local.routing_epoch));
    }
    let same_topology = local.routing_epoch == source_epoch
        && local.shards.len() == source_shards
        && local.key == source.key;
    if local.version == source_version {
        if !same_topology {
            return Err(SyncError::catalog(
                SYNC_CATALOG_MISMATCH,
                format!(
                    "catalog `{}` version {} differs in topology: routing epoch {}/{} shards {}/{}",
                    source.name,
                    source_version,
                    local.routing_epoch,
                    source_epoch,
                    local.shards.len(),
                    source_shards
                ),
            )
            .with_catalog(source_version, source_epoch));
        }
        return Ok(false);
    }
    if local.routing_epoch > source_epoch {
        return Err(SyncError::catalog(
            SYNC_CATALOG_MISMATCH,
            format!(
                "catalog `{}` replica routing epoch {} is ahead of source epoch {}",
                source.name, local.routing_epoch, source_epoch
            ),
        )
        .with_catalog(source_version, source_epoch));
    }
    if local.routing_epoch == source_epoch && local.shards.len() != source_shards {
        return Err(SyncError::catalog(
            SYNC_CATALOG_MISMATCH,
            format!(
                "catalog `{}` routing epoch {source_epoch} cannot change shard count {} -> {}",
                source.name,
                local.shards.len(),
                source_shards
            ),
        )
        .with_catalog(source_version, source_epoch));
    }
    Ok(true)
}

fn apply_catalog_snapshot(
    replica_root: &Path,
    source_root: &Path,
    source: &CatalogSource,
) -> std::result::Result<CatalogProgress, SyncError> {
    let relative = source
        .collection_root
        .strip_prefix(source_root)
        .map_err(|_| {
            SyncError::catalog(
                SYNC_CATALOG_MISMATCH,
                format!(
                    "catalog {} is outside source root {}",
                    source.collection_root.display(),
                    source_root.display()
                ),
            )
        })?;
    let target_root = replica_root.join(relative);
    let local = if target_root.join("catalog.json").is_file() {
        Some(read_catalog(&target_root)?)
    } else {
        None
    };
    if !compare_catalog(local.as_ref(), &source.catalog)? {
        return Ok(catalog_progress(source_root, source, false));
    }
    fs::create_dir_all(&target_root)?;
    copy_file_atomic(
        &source.collection_root.join("catalog.json"),
        &target_root.join("catalog.json"),
    )?;
    let lock = source.collection_root.join("CATALOG.lock");
    if lock.is_file() {
        copy_file_atomic(&lock, &target_root.join("CATALOG.lock"))?;
    }
    Ok(catalog_progress(source_root, source, true))
}

/// Applies catalog bytes fetched from a remote primary.  Used by the daemon
/// replication pull; `relative_collection` is relative to the data root.
pub fn apply_catalog_bytes(
    replica_root: impl AsRef<Path>,
    database: &str,
    relative_collection: &str,
    raw: &[u8],
) -> std::result::Result<CatalogProgress, SyncError> {
    let replica_root = replica_root.as_ref();
    let source: ShardCatalog = serde_json::from_slice(raw).map_err(|error| {
        SyncError::catalog(
            SYNC_CATALOG_MISMATCH,
            format!("invalid remote catalog {relative_collection}: {error}"),
        )
    })?;
    let relative = safe_relative_path(relative_collection).ok_or_else(|| {
        SyncError::catalog(
            SYNC_CATALOG_MISMATCH,
            format!("invalid catalog path `{relative_collection}`"),
        )
    })?;
    let target_root = replica_root.join(&relative);
    let local = if target_root.join("catalog.json").is_file() {
        Some(read_catalog(&target_root)?)
    } else {
        None
    };
    let applied = compare_catalog(local.as_ref(), &source)?;
    if applied {
        fs::create_dir_all(&target_root)?;
        let path = target_root.join("catalog.json");
        let temporary = path.with_file_name("catalog.json.tmp");
        {
            let mut file = fs::File::create(&temporary)?;
            file.write_all(raw)?;
            file.sync_all()?;
        }
        fs::rename(&temporary, &path)?;
    }
    Ok(CatalogProgress {
        database: database.to_string(),
        collection: source.name.clone(),
        collection_root: relative.to_string_lossy().replace('\\', "/"),
        catalog_version: source.version,
        routing_epoch: source.routing_epoch,
        shard_count: source.shards.len(),
        applied,
    })
}

/// Applies already-fetched replication transactions to one replica shard.
/// Reapplying a transaction at or below the persisted cursor is a no-op, so a
/// reconnect can replay an overlapping batch safely.  A gap is returned as a
/// typed `replication_gap` error.
pub fn apply_shard_txns(
    replica_path: impl AsRef<Path>,
    origin: &str,
    epoch: u64,
    txns: &[crate::replication::ReplicationTxn],
) -> std::result::Result<u64, SyncError> {
    apply_shard_txns_with_map_size(replica_path, origin, epoch, txns, 0)
}

/// Same as [`apply_shard_txns`] but opens the shard with the catalog map size.
/// Long-running daemons must use the catalog value so a shard created with a
/// larger map keeps working.
pub fn apply_shard_txns_with_map_size(
    replica_path: impl AsRef<Path>,
    origin: &str,
    epoch: u64,
    txns: &[crate::replication::ReplicationTxn],
    map_size: usize,
) -> std::result::Result<u64, SyncError> {
    let replica_path = replica_path.as_ref();
    if !replica_path.join("data.mdb").is_file() {
        return Err(SyncError::gap(
            replica_path.display().to_string(),
            "replica shard environment is missing",
        ));
    }
    let target = if map_size > 0 {
        Store::open_with_map_size(replica_path, map_size)?
    } else {
        Store::open(replica_path)?
    };
    let mut applied = target.replication_applied(origin)?;
    let mut count = 0u64;
    for txn in txns {
        if txn.seq <= applied {
            continue;
        }
        if txn.seq != applied + 1 {
            let error = SyncError::gap(
                replica_path.display().to_string(),
                format!(
                    "expected seq {}, got {} after applied {applied}",
                    applied + 1,
                    txn.seq
                ),
            );
            return Err(error);
        }
        target.apply_replication_txn(txn)?;
        applied = txn.seq;
        count += 1;
    }
    let _ = epoch;
    // Do **not** force-close the environment here. heed hands out one shared
    // environment per path inside a process, and the replica daemon keeps the
    // shard open for its own reads; `prepare_for_closing` would yank that
    // environment out from under the live request path (the next read fails
    // with "database is in a closing phase", and a cached handle can keep
    // serving stale adjacency). Dropping the `Store` is enough: the shared
    // environment stays open until the daemon closes it.
    drop(target);
    Ok(count)
}

/// Replicates catalog files (topology, routing epoch, catalog version,
/// per-shard index metadata) from `source_root` to `replica_root`.  Catalogs
/// are ordered before shard data so a replica never applies a shard write for
/// an unknown shard map.
pub fn sync_catalogs(
    source_root: impl AsRef<Path>,
    replica_root: impl AsRef<Path>,
    report: &mut SyncReport,
) -> std::result::Result<Vec<CatalogProgress>, SyncError> {
    let source_root = source_root.as_ref();
    let replica_root = replica_root.as_ref();
    let sources = discover_catalogs(source_root)?;
    let mut applied = Vec::new();
    for source in &sources {
        let progress = apply_catalog_snapshot(replica_root, source_root, source)?;
        report.catalog_version = report.catalog_version.max(progress.catalog_version);
        report.routing_epoch = report.routing_epoch.max(progress.routing_epoch);
        if progress.applied {
            applied.push(progress);
        }
    }
    Ok(applied)
}

fn infer_origin(store: &Store) -> Result<Option<String>> {
    let head = store.replication_head()?;
    if head == 0 {
        return Ok(None);
    }
    Ok(store
        .replication_after(head.saturating_sub(1), 1)?
        .first()
        .map(|txn| txn.origin.clone()))
}

fn applied_for(store: &Store, origin: Option<&str>) -> Result<u64> {
    match origin {
        Some(origin) => store.replication_applied(origin),
        None => store.replication_applied_global(),
    }
}

/// Resolves which applied origin a shard's replication cursor belongs to.
///
/// A replica applies a shard's transactions under the **upstream primary's**
/// origin, not its own node identity. Callers that pass their local identity
/// (the daemon status/promote endpoints do) would otherwise read
/// `applied = 0` for the shard while `local_head` reports the applied entries,
/// so a fully caught-up replica looks like it lags by its whole applied head
/// and promotion is refused. Keep the preferred origin only when this shard
/// actually carries a cursor for it; otherwise use the origin recorded on the
/// shard's own replication log.
fn resolved_origin(store: &Store, preferred: Option<&str>) -> Result<Option<String>> {
    if let Some(preferred) = preferred {
        let applied = store.replication_applied(preferred)?;
        let head = store.replication_source_head(preferred)?;
        if applied > 0 || head > 0 {
            return Ok(Some(preferred.to_string()));
        }
    }
    infer_origin(store)
}

/// Reads the last applied epoch observed on a replica shard.
fn epoch_for(store: &Store, origin: Option<&str>) -> Result<u64> {
    match origin {
        Some(origin) => store.replication_applied_epoch(origin),
        None => Ok(0),
    }
}

/// Returns per-shard head/applied/lag.  `source_root` is the authoritative
/// primary root; `replica_root` may be the same path for a local check.
pub fn shard_lag(
    source_root: impl AsRef<Path>,
    replica_root: impl AsRef<Path>,
    origin: Option<&str>,
) -> Result<LagReport> {
    let source_root = source_root.as_ref();
    let replica_root = replica_root.as_ref();
    let locations = discover_shards(source_root)?;
    let catalogs = discover_catalogs(source_root)?;
    let catalog_for = |root: &Path| -> Option<&CatalogSource> {
        catalogs
            .iter()
            .find(|source| source.collection_root == *root)
    };
    let mut shards = Vec::with_capacity(locations.len());
    for location in locations {
        let source = Store::open_read_only(&location.path)?;
        let head = source.replication_head()?;
        let shard_origin = match origin {
            Some(origin) => Some(origin.to_string()),
            None => infer_origin(&source)?,
        };
        close_store(source);
        let replica_path = replica_root.join(&location.relative);
        let (applied, epoch, present) = if replica_path.join("data.mdb").is_file() {
            let replica = Store::open_read_only(&replica_path)?;
            let applied = applied_for(&replica, shard_origin.as_deref())?;
            let epoch = epoch_for(&replica, shard_origin.as_deref())?;
            close_store(replica);
            (applied, epoch, true)
        } else {
            (0, 0, false)
        };
        let catalog = catalog_for(&location.collection_root);
        shards.push(ShardProgress {
            database: location.database,
            collection: location.collection,
            shard: location.shard,
            relative: location.relative,
            origin: shard_origin,
            epoch,
            head,
            applied,
            lag: head.saturating_sub(applied),
            replica_present: present,
            catalog_version: catalog.map(|source| source.catalog.version).unwrap_or(0),
            routing_epoch: catalog
                .map(|source| source.catalog.routing_epoch)
                .unwrap_or(0),
            state: catalog
                .and_then(|source| {
                    source
                        .catalog
                        .shards
                        .iter()
                        .find(|shard| shard.id == location.shard)
                        .map(|shard| shard.state.as_str().to_string())
                })
                .unwrap_or_default(),
            index_count: catalog
                .and_then(|source| source.catalog.indexes.as_ref())
                .and_then(|indexes| indexes.get(location.shard))
                .map(Vec::len)
                .unwrap_or(0),
        });
    }
    let max_lag = shards.iter().map(|shard| shard.lag).max().unwrap_or(0);
    let watermark = shards.iter().map(|shard| shard.applied).min().unwrap_or(0);
    Ok(LagReport {
        caught_up: max_lag == 0,
        shards,
        max_lag,
        watermark,
        generated_at_ms: now_ms(),
    })
}

/// Copies a consistent snapshot of one shard environment plus its sidecars to
/// `target`.  `data.mdb` uses LMDB's compacting copy so a live shard is safe.
pub fn copy_shard_environment(source: &Path, target: &Path) -> Result<()> {
    let store = Store::open_read_only(source)?;
    let head = store.replication_head()?;
    close_store(store);
    copy_shard_environment_at(source, target, head)
}

/// Resumable variant of [`copy_shard_environment`].  `head` is the source
/// replication head the caller will record for the copied snapshot.  If a
/// progress journal exists for the same head, completed files are skipped; if
/// the source advanced the shard restarts from scratch so the snapshot and its
/// applied cursor cannot diverge.
pub fn copy_shard_environment_at(source: &Path, target: &Path, head: u64) -> Result<()> {
    if !source.join("data.mdb").is_file() {
        return Err(Error::Query(format!(
            "missing data.mdb in shard {}",
            source.display()
        )));
    }
    fs::create_dir_all(target)?;
    let marker = target.join(SHARD_BOOTSTRAP_MARKER);
    let progress_path = target.join(SHARD_BOOTSTRAP_PROGRESS);
    let marker_present = marker.is_file();
    let mut progress = if marker_present {
        read_bootstrap_progress(&progress_path).unwrap_or_default()
    } else {
        BootstrapProgress::new(head)
    };
    let mut write_journal = !marker_present;
    // A legacy marker without a journal belongs to the old restart-based
    // bootstrap: discard the partial directory exactly as before.  A journal
    // for a different source head is stale, so restart as well.
    if marker_present && (!progress_path.is_file() || progress.head != head) {
        let _ = fs::remove_dir_all(target);
        fs::create_dir_all(target)?;
        progress = BootstrapProgress::new(head);
        write_journal = true;
    }
    fs::write(&marker, b"copying")?;
    if write_journal || !progress_path.is_file() {
        write_bootstrap_progress(&progress_path, &progress)?;
    }

    let data_rel = "data.mdb";
    if !bootstrap_file_complete(target, data_rel, &progress) {
        let store = Store::open_read_only(source)?;
        let temporary = target.join(format!(".data.mdb.bootstrap-{}", std::process::id()));
        let file = store.copy_to_file(&temporary, crate::heed::CompactionOption::Enabled)?;
        file.sync_all()?;
        let env = store.env().clone();
        drop(store);
        env.prepare_for_closing().wait();
        fs::rename(&temporary, target.join(data_rel))?;
        record_bootstrap_file(target, data_rel, &mut progress, &progress_path)?;
    }

    copy_side_files_resumable(source, target, target, true, &mut progress, &progress_path)?;
    let _ = fs::remove_file(&progress_path);
    let _ = fs::remove_file(&marker);
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
struct BootstrapProgress {
    head: u64,
    files: BTreeMap<String, u64>,
}

impl BootstrapProgress {
    fn new(head: u64) -> Self {
        Self {
            head,
            files: BTreeMap::new(),
        }
    }
}

fn read_bootstrap_progress(path: &Path) -> Option<BootstrapProgress> {
    let raw = fs::read(path).ok()?;
    serde_json::from_slice(&raw).ok()
}

fn write_bootstrap_progress(path: &Path, progress: &BootstrapProgress) -> Result<()> {
    let temporary = path.with_file_name(format!(
        ".{}.tmp-{}",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("progress"),
        std::process::id()
    ));
    let raw = serde_json::to_vec(progress)?;
    {
        let mut file = fs::File::create(&temporary)?;
        file.write_all(&raw)?;
        file.sync_all()?;
    }
    fs::rename(&temporary, path)?;
    Ok(())
}

fn bootstrap_file_complete(target: &Path, relative: &str, progress: &BootstrapProgress) -> bool {
    let Some(expected) = progress.files.get(relative) else {
        return false;
    };
    fs::metadata(target.join(relative))
        .map(|metadata| metadata.is_file() && metadata.len() == *expected)
        .unwrap_or(false)
}

fn record_bootstrap_file(
    target: &Path,
    relative: &str,
    progress: &mut BootstrapProgress,
    progress_path: &Path,
) -> Result<()> {
    let size = fs::metadata(target.join(relative))?.len();
    progress.files.insert(relative.to_string(), size);
    write_bootstrap_progress(progress_path, progress)
}

fn copy_side_files_resumable(
    source: &Path,
    root: &Path,
    target: &Path,
    top: bool,
    progress: &mut BootstrapProgress,
    progress_path: &Path,
) -> Result<()> {
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if (name == "data.mdb" && top)
            || name == "lock.mdb"
            || name.starts_with('.')
            || name == "data.mdb.compacting"
            || name.starts_with("data.mdb.before-")
            || name.ends_with(".tmp")
            || name.contains(".tmp-")
        {
            continue;
        }
        let from = entry.path();
        let to = target.join(&name);
        let relative = relative_string(root, &to);
        let ty = entry.file_type()?;
        if ty.is_dir() {
            copy_side_files_resumable(&from, root, &to, false, progress, progress_path)?;
        } else if ty.is_file() {
            if bootstrap_file_complete(root, &relative, progress) {
                continue;
            }
            if name == "data.mdb" {
                let store = Store::open_read_only(source)?;
                let temporary =
                    to.with_file_name(format!(".{}.bootstrap-{}", name, std::process::id()));
                let file =
                    store.copy_to_file(&temporary, crate::heed::CompactionOption::Enabled)?;
                file.sync_all()?;
                let env = store.env().clone();
                drop(store);
                env.prepare_for_closing().wait();
                fs::rename(&temporary, &to)?;
            } else {
                copy_file_atomic(&from, &to)?;
            }
            record_bootstrap_file(root, &relative, progress, progress_path)?;
        }
    }
    Ok(())
}

/// Recursively copies a tree.  Any `data.mdb` found is copied with an LMDB
/// consistent snapshot; all other files are copied atomically.
pub fn copy_tree_consistent(source: &Path, target: &Path) -> Result<()> {
    fs::create_dir_all(target)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('.')
            || name == "lock.mdb"
            || name == "data.mdb.compacting"
            || name.starts_with("data.mdb.before-")
            || name.ends_with(".tmp")
            || name.contains(".tmp-")
        {
            continue;
        }
        let from = entry.path();
        let to = target.join(&name);
        let ty = entry.file_type()?;
        if ty.is_dir() {
            copy_tree_consistent(&from, &to)?;
        } else if ty.is_file() {
            if name == "data.mdb" {
                let store = Store::open_read_only(source)?;
                let file = store.copy_to_file(&to, crate::heed::CompactionOption::Enabled)?;
                file.sync_all()?;
                let env = store.env().clone();
                drop(store);
                env.prepare_for_closing().wait();
            } else {
                copy_file_atomic(&from, &to)?;
            }
        }
    }
    Ok(())
}

fn copy_file_atomic(source: &Path, target: &Path) -> Result<()> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let temporary = target.with_file_name(format!(
        ".{}.tmp-{}",
        target
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("file"),
        std::process::id()
    ));
    fs::copy(source, &temporary)?;
    {
        let file = fs::File::open(&temporary)?;
        file.sync_all()?;
    }
    fs::rename(&temporary, target)?;
    Ok(())
}

fn set_replica_shard_state(
    path: &Path,
    origin: &str,
    applied: u64,
    head: u64,
    epoch: u64,
) -> Result<()> {
    let store = Store::open(path)?;
    store.set_replication_state(origin, applied, head, epoch)?;
    close_store(store);
    Ok(())
}

/// Applies contiguous per-shard transactions from `source_root` to
/// `replica_root`.  The apply cursor is the replica shard's persisted
/// `replication:applied:<origin>` value; it is never guessed from a head.
pub fn sync_shard_logs(
    source_root: impl AsRef<Path>,
    replica_root: impl AsRef<Path>,
    origin: Option<&str>,
    epoch: u64,
    batch: usize,
    full_root_copy: bool,
) -> std::result::Result<SyncReport, SyncError> {
    let source_root = source_root.as_ref();
    let replica_root = replica_root.as_ref();
    fs::create_dir_all(replica_root)?;
    let locations = discover_shards(source_root)?;
    let before = shard_lag(source_root, replica_root, origin)?;
    let mut report = SyncReport {
        source: source_root.display().to_string(),
        replica: replica_root.display().to_string(),
        origin: origin.map(str::to_string),
        full_root_copy,
        max_lag_before: before.max_lag,
        shards_before: before.shards.clone(),
        ..Default::default()
    };
    let batch = batch.max(1);
    if full_root_copy {
        hard_resync_shards(replica_root)?;
        crate::shard_replication::full_root_copy(source_root, replica_root)?;
    }
    // Catalog first: a shard write must never be applied against a replica
    // that has not installed the catalog version/routing epoch that produced
    // it.  Errors here carry the catalog versions and are not partial.
    report.catalogs = sync_catalogs(source_root, replica_root, &mut report)?;
    for location in locations {
        let source = Store::open_read_only(&location.path)?;
        let head = source.replication_head()?;
        let shard_origin = match origin {
            Some(origin) => origin.to_string(),
            None => infer_origin(&source)?.unwrap_or_else(|| "local".to_string()),
        };
        let replica_path = replica_root.join(&location.relative);
        let interrupted_bootstrap = replica_path.join(SHARD_BOOTSTRAP_MARKER).is_file();
        if full_root_copy {
            close_store(source);
            let _ = fs::remove_file(replica_path.join(SHARD_BOOTSTRAP_MARKER));
            let _ = fs::remove_file(replica_path.join(SHARD_BOOTSTRAP_PROGRESS));
            set_replica_shard_state(&replica_path, &shard_origin, head, head, epoch).map_err(
                |error: Error| {
                    SyncError::from(error)
                        .with_shard(location.key())
                        .with_partial(report.clone())
                },
            )?;
            report.copied_shards += 1;
        } else if interrupted_bootstrap || !replica_path.join("data.mdb").is_file() {
            close_store(source);
            copy_shard_environment_at(&location.path, &replica_path, head).map_err(|error| {
                SyncError::from(error)
                    .with_shard(location.key())
                    .with_partial(report.clone())
            })?;
            set_replica_shard_state(&replica_path, &shard_origin, head, head, epoch).map_err(
                |error: Error| {
                    SyncError::from(error)
                        .with_shard(location.key())
                        .with_partial(report.clone())
                },
            )?;
            report.copied_shards += 1;
        } else {
            let target = Store::open(&replica_path).map_err(|error| {
                SyncError::from(error)
                    .with_shard(location.key())
                    .with_partial(report.clone())
            })?;
            let mut applied = applied_for(&target, Some(&shard_origin)).map_err(|error| {
                SyncError::from(error)
                    .with_shard(location.key())
                    .with_partial(report.clone())
            })?;
            if applied > head {
                close_store(target);
                close_store(source);
                return Err(SyncError::new(
                    SYNC_REPLICA_AHEAD,
                    format!(
                        "replica shard {} applied {applied} is ahead of source head {head}",
                        location.key()
                    ),
                )
                .with_shard(location.key())
                .with_partial(report));
            }
            while applied < head {
                let txns = source.replication_after(applied, batch).map_err(|error| {
                    SyncError::from(error)
                        .with_shard(location.key())
                        .with_partial(report.clone())
                })?;
                if txns.is_empty() {
                    close_store(target);
                    close_store(source);
                    return Err(SyncError::gap(
                        location.key(),
                        format!(
                            "shard {} has no changes after {applied}, source head {head}",
                            location.key()
                        ),
                    )
                    .with_partial(report));
                }
                let mut progress = 0usize;
                for txn in txns {
                    if txn.seq < applied + 1 {
                        // Idempotent reconnect: a batch boundary may overlap
                        // the persisted cursor after a crash.  Reapplying an
                        // already applied transaction is a no-op.
                        continue;
                    }
                    if txn.seq != applied + 1 {
                        close_store(target);
                        close_store(source);
                        return Err(SyncError::gap(
                            location.key(),
                            format!(
                                "shard {} expected seq {}, got {}",
                                location.key(),
                                applied + 1,
                                txn.seq
                            ),
                        )
                        .with_partial(report));
                    }
                    target.apply_replication_txn(&txn).map_err(|error| {
                        SyncError::from(error)
                            .with_shard(location.key())
                            .with_partial(report.clone())
                    })?;
                    applied = txn.seq;
                    report.applied_transactions += 1;
                    progress += 1;
                }
                if progress == 0 {
                    break;
                }
            }
            target
                .set_replication_source_head(&shard_origin, head)
                .map_err(|error| {
                    SyncError::from(error)
                        .with_shard(location.key())
                        .with_partial(report.clone())
                })?;
            close_store(target);
            close_store(source);
        }
    }
    // Re-check catalogs after the data pass: a reshard published during the
    // sync is carried on the next round, and its version/routing epoch is
    // reported instead of being silently dropped.
    let mut late = sync_catalogs(source_root, replica_root, &mut report)?;
    if !late.is_empty() {
        report.catalogs.append(&mut late);
    }
    let after = shard_lag(source_root, replica_root, origin)?;
    report.shards_after = after.shards.clone();
    report.max_lag_after = after.max_lag;
    report.watermark = after.watermark;
    report.catalog_version = after
        .shards
        .iter()
        .map(|shard| shard.catalog_version)
        .max()
        .unwrap_or(report.catalog_version);
    report.routing_epoch = after
        .shards
        .iter()
        .map(|shard| shard.routing_epoch)
        .max()
        .unwrap_or(report.routing_epoch);
    let mut catalog = read_replica_catalog(replica_root)
        .unwrap_or_else(|_| ReplicaCatalog::from_report(&after, origin.map(str::to_string)));
    catalog.refresh_shards(&after);
    catalog.origin = catalog.origin.or_else(|| origin.map(str::to_string));
    let _ = write_replica_catalog(replica_root, &catalog);
    Ok(report)
}

/// Removes every shard directory below `root`.  Used by hard resync before a
/// full copy, so no stale shard data can survive.
pub fn hard_resync_shards(root: impl AsRef<Path>) -> Result<usize> {
    let root = root.as_ref();
    let mut removed = 0usize;
    let mut stack = vec![root.to_path_buf()];
    while let Some(path) = stack.pop() {
        let entries = match fs::read_dir(&path) {
            Ok(entries) => entries,
            Err(_) => continue,
        };
        for entry in entries {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().to_string();
            if name == ".node" {
                continue;
            }
            let child = entry.path();
            if name.starts_with(SHARD_DIR_PREFIX) && child.join("data.mdb").is_file() {
                fs::remove_dir_all(&child)?;
                removed += 1;
            } else {
                stack.push(child);
            }
        }
    }
    Ok(removed)
}

/// Copies the complete data root: every database/shard environment, catalog,
/// sidecar, auth registry inside the root and node metadata files.  `.node`
/// and LMDB lock files stay node-local.
pub fn full_root_copy(source_root: impl AsRef<Path>, replica_root: impl AsRef<Path>) -> Result<()> {
    let source_root = source_root.as_ref();
    let replica_root = replica_root.as_ref();
    if !source_root.is_dir() {
        return Err(Error::Query(format!(
            "source root is not a directory: {}",
            source_root.display()
        )));
    }
    fs::create_dir_all(replica_root)?;
    copy_tree_consistent(source_root, replica_root)?;
    Ok(())
}

/// Hard resync: remove every shard directory, then copy the full root.  After
/// the copy each replica shard's applied cursor is set to its copied head.
pub fn hard_resync(
    source_root: impl AsRef<Path>,
    replica_root: impl AsRef<Path>,
    origin: Option<&str>,
    epoch: u64,
) -> std::result::Result<ResyncReport, SyncError> {
    let source_root = source_root.as_ref();
    let replica_root = replica_root.as_ref();
    let cleared_shards = hard_resync_shards(replica_root)?;
    let cleared_collections = clear_replica_collections(replica_root)?;
    full_root_copy(source_root, replica_root)?;
    let locations = discover_shards(source_root)?;
    for location in &locations {
        let source = Store::open_read_only(&location.path)?;
        let head = source.replication_head()?;
        let shard_origin = match origin {
            Some(origin) => origin.to_string(),
            None => infer_origin(&source)?.unwrap_or_else(|| "local".to_string()),
        };
        close_store(source);
        let replica_path = replica_root.join(&location.relative);
        set_replica_shard_state(&replica_path, &shard_origin, head, head, epoch)?;
    }
    let synced = sync_shard_logs(source_root, replica_root, origin, epoch, 500, false)?;
    Ok(ResyncReport {
        cleared_shards,
        cleared_collections,
        synced,
    })
}

fn clear_replica_collections(root: &Path) -> Result<usize> {
    let mut catalogs = Vec::new();
    find_catalogs(root, 0, &mut catalogs)?;
    for collection_root in &catalogs {
        for name in ["catalog.json", "CATALOG.lock"] {
            let _ = fs::remove_file(collection_root.join(name));
        }
    }
    Ok(catalogs.len())
}

/// Per-index replication/presence status for one sharded collection.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardIndexStatus {
    pub name: String,
    pub unique: bool,
    pub shards_present: usize,
    pub shard_total: usize,
}

/// One sharded collection as seen by list/status/health endpoints.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ShardedCollectionStatus {
    pub database: String,
    pub collection: String,
    pub collection_root: String,
    pub catalog_version: u64,
    pub routing_epoch: u64,
    pub map_size: usize,
    pub shard_key: String,
    pub state: String,
    pub shard_count: usize,
    pub shards_present: usize,
    pub missing_shards: usize,
    pub failed_shards: usize,
    pub degraded: bool,
    pub health: ShardHealth,
    pub max_lag: u64,
    pub watermark: u64,
    pub caught_up: bool,
    pub indexes: Vec<ShardIndexStatus>,
    /// P25 filesystem index re-check: one entry per recorded shard, with the
    /// typed `index_missing`/`index_stale` code when the catalog's per-shard
    /// index metadata disagrees with the shard's actual index definitions or
    /// the segment files its manifests reference.
    #[serde(default)]
    pub index_recheck: Vec<ShardIndexRecheck>,
    pub shards: Vec<ShardProgress>,
}

/// Builds shard status locally without a source: a primary reports every shard
/// as applied at its own head; a replica reports the persisted applied cursor
/// against the last observed source head.
pub fn sharded_status(
    root: impl AsRef<Path>,
    role_primary: bool,
    origin: Option<&str>,
) -> Result<Vec<ShardedCollectionStatus>> {
    let root = root.as_ref();
    let sources = discover_catalogs(root)?;
    let mut out = Vec::with_capacity(sources.len());
    for source in sources {
        let database_root = source
            .collection_root
            .parent()
            .filter(|parent| *parent != root)
            .unwrap_or(root)
            .to_path_buf();
        let health = source.catalog.health(&database_root);
        let mut shards = Vec::with_capacity(source.catalog.shards.len());
        let mut index_recheck: Vec<ShardIndexRecheck> =
            Vec::with_capacity(source.catalog.shards.len());
        for entry in &source.catalog.shards {
            let path = source.catalog.shard_path(&database_root, entry);
            let file_present = path.join("data.mdb").is_file();
            let mut open_failed = false;
            let claimed = source
                .catalog
                .indexes
                .as_ref()
                .and_then(|indexes| indexes.get(entry.id))
                .map(Vec::as_slice);
            let relative = relative_string(root, &path);
            let mut recheck: Option<ShardIndexRecheck> = None;
            let (head, applied, epoch, shard_origin) = if file_present {
                match Store::open_with_map_size(&path, source.catalog.map_size) {
                    Ok(store) => {
                        let local_head = store.replication_head().unwrap_or(0);
                        // A replica applies this shard's transactions under the
                        // upstream primary's origin, not its own node identity.
                        // Resolve the cursor origin first; reading `applied` for
                        // the local identity reports zero and turns the whole
                        // applied head into fake lag, refusing promotion of a
                        // caught-up replica.
                        let effective_origin = if role_primary {
                            origin.map(str::to_string)
                        } else {
                            resolved_origin(&store, origin)?
                        };
                        let source_head = effective_origin
                            .as_deref()
                            .map(|origin| store.replication_source_head(origin).unwrap_or(0))
                            .unwrap_or(0);
                        let head = if role_primary {
                            local_head
                        } else {
                            source_head.max(local_head)
                        };
                        let applied = if role_primary {
                            head
                        } else {
                            applied_for(&store, effective_origin.as_deref()).unwrap_or(0)
                        };
                        let epoch = effective_origin
                            .as_deref()
                            .map(|origin| store.replication_applied_epoch(origin).unwrap_or(0))
                            .unwrap_or(0);
                        // P25: compare the catalog's per-shard index claim
                        // with the shard environment and its segment files.
                        let rtxn = store.read_txn()?;
                        if let Some(collection) =
                            store.collection_at(&rtxn, &source.catalog.collection)?
                        {
                            recheck = Some(recheck_shard_indexes_in(
                                &collection,
                                &rtxn,
                                entry.id,
                                relative.clone(),
                                claimed,
                            )?);
                        }
                        rtxn.commit()?;
                        (
                            head,
                            applied,
                            epoch.max(source.catalog.replication_epoch),
                            effective_origin,
                        )
                    }
                    Err(_) => {
                        open_failed = true;
                        (
                            0,
                            0,
                            source.catalog.replication_epoch,
                            origin.map(str::to_string),
                        )
                    }
                }
            } else {
                (
                    0,
                    0,
                    source.catalog.replication_epoch,
                    origin.map(str::to_string),
                )
            };
            // A shard that cannot be opened cannot prove any claimed index:
            // report every catalog claim as missing with the shard id.
            index_recheck.push(recheck.unwrap_or_else(|| {
                ShardIndexRecheck {
                    shard: entry.id,
                    path: relative.clone(),
                    catalog_indexes: claimed
                        .map(|indexes| indexes.iter().map(|(name, _)| name.clone()).collect())
                        .unwrap_or_default(),
                    shard_indexes: Vec::new(),
                    missing: claimed
                        .map(|indexes| indexes.iter().map(|(name, _)| name.clone()).collect())
                        .unwrap_or_default(),
                    stale: Vec::new(),
                    files_missing: Vec::new(),
                }
            }));
            let present = file_present && !open_failed;
            let index_count = source
                .catalog
                .indexes
                .as_ref()
                .and_then(|indexes| indexes.get(entry.id))
                .map(Vec::len)
                .unwrap_or(0);
            shards.push(ShardProgress {
                database: source.database.clone(),
                collection: source.catalog.name.clone(),
                shard: entry.id,
                relative: relative_string(root, &path),
                origin: shard_origin,
                epoch,
                head,
                applied,
                lag: head.saturating_sub(applied),
                replica_present: present,
                catalog_version: source.catalog.version,
                routing_epoch: source.catalog.routing_epoch,
                state: if open_failed {
                    "failed".to_string()
                } else {
                    entry.state.as_str().to_string()
                },
                index_count,
            });
        }
        let mut index_names: Vec<(String, bool)> = Vec::new();
        for entry_indexes in source.catalog.indexes.iter().flatten() {
            for (name, unique) in entry_indexes {
                if !index_names.iter().any(|(existing, _)| existing == name) {
                    index_names.push((name.clone(), *unique));
                }
            }
        }
        let indexes = index_names
            .into_iter()
            .map(|(name, unique)| ShardIndexStatus {
                shards_present: source
                    .catalog
                    .indexes
                    .iter()
                    .flatten()
                    .filter(|entry_indexes| entry_indexes.iter().any(|(entry, _)| entry == &name))
                    .count(),
                shard_total: source.catalog.shards.len(),
                name,
                unique,
            })
            .collect();
        let max_lag = shards.iter().map(|shard| shard.lag).max().unwrap_or(0);
        let watermark = shards.iter().map(|shard| shard.applied).min().unwrap_or(0);
        let shards_present = shards.iter().filter(|shard| shard.replica_present).count();
        out.push(ShardedCollectionStatus {
            database: source.database,
            collection: source.catalog.name.clone(),
            collection_root: relative_string(root, &source.collection_root),
            catalog_version: source.catalog.version,
            routing_epoch: source.catalog.routing_epoch,
            map_size: source.catalog.map_size,
            shard_key: source.catalog.key.as_str().to_string(),
            state: source.catalog.state.as_str().to_string(),
            shard_count: source.catalog.shards.len(),
            shards_present,
            missing_shards: health.shards_missing,
            failed_shards: health.shards_failed,
            degraded: !health.is_ok(),
            health: health.clone(),
            max_lag,
            watermark,
            caught_up: max_lag == 0 && shards.iter().all(|shard| shard.replica_present),
            indexes,
            index_recheck,
            shards,
        });
    }
    Ok(out)
}

/// Metadata-only health of every sharded collection below a root.  No shard
/// environment is opened, so `/readyz` and the GUI can poll it cheaply.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ShardedCollectionHealth {
    pub database: String,
    pub collection: String,
    pub catalog_version: u64,
    pub routing_epoch: u64,
    pub state: String,
    pub shard_count: usize,
    pub missing_shards: usize,
    pub failed_shards: usize,
    pub degraded: bool,
    pub health: ShardHealth,
    pub indexes: Vec<ShardIndexStatus>,
}

/// Readiness probe for one physical shard.  Unlike [`ShardedCollectionHealth`]
/// this opens the shard environment and executes a real read transaction, so a
/// corrupt/missing `data.mdb` is reported as not ready instead of "present".
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardReadiness {
    pub shard: usize,
    pub path: String,
    pub present: bool,
    pub readable: bool,
    /// `None` when the caller only asked for read readiness.
    pub writable: Option<bool>,
    pub error: Option<String>,
}

/// Read/write readiness of every shard of one logical collection.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardedCollectionReadiness {
    pub database: String,
    pub collection: String,
    pub collection_root: String,
    pub catalog_version: u64,
    pub routing_epoch: u64,
    pub state: String,
    pub shard_count: usize,
    pub ready: bool,
    pub writable: bool,
    pub shards: Vec<ShardReadiness>,
}

/// Probe that a shard permits a real read transaction.  It uses the same
/// READ_ONLY/NO_LOCK open as query-side readers and releases the environment
/// before returning so repeated readiness polls do not grow the heed cache.
fn probe_shard_read(path: &Path) -> Result<()> {
    let store = Store::open_read_only_no_lock(path)?;
    let txn = store.read_txn()?;
    txn.commit()?;
    close_store(store);
    Ok(())
}

/// Probe that a shard permits a write transaction.  The transaction is
/// aborted (dropped), so readiness polling never mutates shard data.
fn probe_shard_write(path: &Path, map_size: usize) -> Result<()> {
    let store = Store::open_with_map_size(path, map_size)?;
    let txn = store.write_txn()?;
    drop(txn);
    close_store(store);
    Ok(())
}

/// Test-only readiness fault injection, used to demonstrate `/readyz/write`
/// naming a read-only shard on a host where root can still write a chmod 0555
/// file.  Values are `collection:shard` or a comma-separated list.
fn readiness_failpoint(kind: &str, collection: &str, shard: usize) -> bool {
    #[cfg(debug_assertions)]
    {
        let name = format!("NONODB_SHARD_PROBE_FAIL_{kind}");
        let Ok(raw) = std::env::var(name) else {
            return false;
        };
        let wanted = format!("{collection}:{shard}");
        raw.split(',').any(|item| item.trim() == wanted)
    }
    #[cfg(not(debug_assertions))]
    {
        let _ = (kind, collection, shard);
        false
    }
}

/// Checks that every recorded shard can be opened for a read transaction.
///
/// When `probe_writes` is true every shard is also asked to open a write
/// transaction (immediately aborted).  `/readyz` uses reads; `/readyz/write`
/// uses writes so a read-only shard is named before it accepts a write.
pub fn sharded_readiness(
    root: impl AsRef<Path>,
    probe_writes: bool,
) -> Result<Vec<ShardedCollectionReadiness>> {
    let root = root.as_ref();
    let sources = discover_catalogs(root)?;
    let mut out = Vec::with_capacity(sources.len());
    for source in sources {
        let database_root = source
            .collection_root
            .parent()
            .filter(|parent| *parent != root)
            .unwrap_or(root)
            .to_path_buf();
        let mut shards = Vec::with_capacity(source.catalog.shards.len());
        let mut ready = source.catalog.state == crate::shard::CatalogState::Active;
        let mut writable = ready;
        for entry in &source.catalog.shards {
            let path = source.catalog.shard_path(&database_root, entry);
            let present = path.join("data.mdb").is_file();
            let mut readable = false;
            let mut shard_writable = None;
            let mut error = None;
            if entry.state == crate::shard::ShardState::Failed {
                error = Some("shard catalog state is failed".to_string());
            } else if !present {
                error = Some("data.mdb is missing".to_string());
            } else if readiness_failpoint("READ", &source.catalog.name, entry.id) {
                error = Some("injected read readiness failure (test failpoint)".to_string());
            } else {
                match probe_shard_read(&path) {
                    Ok(()) => readable = true,
                    Err(err) => error = Some(err.to_string()),
                }
            }
            if readable && probe_writes {
                if readiness_failpoint("WRITE", &source.catalog.name, entry.id) {
                    shard_writable = Some(false);
                    error = Some("injected write readiness failure (test failpoint)".to_string());
                } else {
                    match probe_shard_write(&path, source.catalog.map_size) {
                        Ok(()) => shard_writable = Some(true),
                        Err(err) => {
                            shard_writable = Some(false);
                            error = Some(err.to_string());
                        }
                    }
                }
            }
            if !readable {
                ready = false;
            }
            if shard_writable == Some(false) || (probe_writes && shard_writable != Some(true)) {
                // A shard that cannot be read was never probed for writes; do
                // not let it leave the collection looking writable.
                writable = false;
            }
            shards.push(ShardReadiness {
                shard: entry.id,
                path: relative_string(root, &path),
                present,
                readable,
                writable: shard_writable,
                error,
            });
        }
        if shards.is_empty() {
            ready = false;
            writable = false;
        }
        out.push(ShardedCollectionReadiness {
            database: source.database.clone(),
            collection: source.catalog.name.clone(),
            collection_root: relative_string(root, &source.collection_root),
            catalog_version: source.catalog.version,
            routing_epoch: source.catalog.routing_epoch,
            state: source.catalog.state.as_str().to_string(),
            shard_count: source.catalog.shards.len(),
            ready,
            writable,
            shards,
        });
    }
    Ok(out)
}

pub fn sharded_health(root: impl AsRef<Path>) -> Result<Vec<ShardedCollectionHealth>> {
    let root = root.as_ref();
    let sources = discover_catalogs(root)?;
    let mut out = Vec::with_capacity(sources.len());
    for source in sources {
        let database_root = source
            .collection_root
            .parent()
            .filter(|parent| *parent != root)
            .unwrap_or(root)
            .to_path_buf();
        let health = source.catalog.health(&database_root);
        let mut index_names: Vec<(String, bool)> = Vec::new();
        for entry_indexes in source.catalog.indexes.iter().flatten() {
            for (name, unique) in entry_indexes {
                if !index_names.iter().any(|(existing, _)| existing == name) {
                    index_names.push((name.clone(), *unique));
                }
            }
        }
        let indexes = index_names
            .into_iter()
            .map(|(name, unique)| ShardIndexStatus {
                shards_present: source
                    .catalog
                    .indexes
                    .iter()
                    .flatten()
                    .filter(|entry_indexes| entry_indexes.iter().any(|(entry, _)| entry == &name))
                    .count(),
                shard_total: source.catalog.shards.len(),
                name,
                unique,
            })
            .collect();
        out.push(ShardedCollectionHealth {
            database: source.database,
            collection: source.catalog.name.clone(),
            catalog_version: source.catalog.version,
            routing_epoch: source.catalog.routing_epoch,
            state: source.catalog.state.as_str().to_string(),
            shard_count: source.catalog.shards.len(),
            missing_shards: health.shards_missing,
            failed_shards: health.shards_failed,
            degraded: !health.is_ok(),
            health,
            indexes,
        });
    }
    Ok(out)
}

/// Computes the global prune watermark as the minimum applied sequence across
/// all shards, prunes each shard log through that watermark and records it in
/// the replica catalog.  A caller-supplied `through` may only lower it.
pub fn prune_replication_through(
    root: impl AsRef<Path>,
    origin: Option<&str>,
    through: Option<u64>,
) -> Result<PruneReport> {
    let root = root.as_ref();
    let locations = discover_shards(root)?;
    let mut applied = Vec::with_capacity(locations.len());
    for location in &locations {
        let store = Store::open_read_only(&location.path)?;
        let seq = applied_for(&store, origin)?;
        close_store(store);
        applied.push((location.clone(), seq));
    }
    let mut watermark = applied.iter().map(|(_, seq)| *seq).min().unwrap_or(0);
    if let Some(through) = through {
        watermark = watermark.min(through);
    }
    let mut report = PruneReport {
        watermark,
        ..Default::default()
    };
    for (location, seq) in applied {
        let store = Store::open(&location.path)?;
        let pruned = store.prune_replication_through(watermark)? as u64;
        close_store(store);
        report.pruned_records += pruned;
        report.shards.push(ShardPrune {
            key: location.key(),
            applied: seq,
            acked: None,
            pruned,
        });
    }
    let mut catalog = read_replica_catalog(root).unwrap_or_default();
    catalog.watermark = watermark;
    let _ = write_replica_catalog(root, &catalog);
    Ok(report)
}

/// Builds a prune plan that consumes per-shard replica ACKs.  With
/// `require_acks` every shard must have at least one acknowledgement, otherwise
/// planning fails with `no_replica_acks` and nothing is pruned.  Without ACKs
/// the plan falls back to the per-shard applied cursor, matching the legacy
/// offline helper.
pub fn plan_shard_prune(
    root: impl AsRef<Path>,
    origin: Option<&str>,
    through: Option<u64>,
    require_acks: bool,
) -> std::result::Result<ShardPrunePlan, PruneError> {
    let root = root.as_ref();
    if require_acks && origin.is_none() {
        return Err(PruneError::new(
            PRUNE_NO_REPLICA_ACKS,
            "per-shard ACK pruning needs a replication origin",
        ));
    }
    let locations = discover_shards(root)?;
    let mut plan = ShardPrunePlan {
        require_acks,
        ..Default::default()
    };
    for location in locations {
        let store = Store::open_read_only(&location.path)?;
        let applied = applied_for(&store, origin)?;
        let head = store.replication_head()?;
        let acked = if require_acks {
            let origin = origin.expect("origin checked above");
            let acks = store.replica_acks(origin)?;
            if acks.is_empty() {
                close_store(store);
                return Err(PruneError::new(
                    PRUNE_NO_REPLICA_ACKS,
                    format!("no replica has acknowledged shard {}", location.key()),
                )
                .with_shard(location.key()));
            }
            Some(acks.iter().map(|(_, seq)| *seq).min().unwrap_or(0))
        } else {
            None
        };
        close_store(store);
        // A primary never applies its own origin, so its `applied` cursor is
        // 0 and must not cap a replica ACK.  Use the ACK itself, capped by the
        // source head so a stale or corrupt acknowledgement cannot prune past
        // the log.  Without ACKs the legacy applied cursor is unchanged.
        let safe_point = match acked {
            Some(acked) => acked.min(head),
            None => applied,
        };
        plan.shards.push(PlannedShardPrune {
            location,
            applied,
            acked,
            safe_point,
        });
    }
    let mut watermark = plan
        .shards
        .iter()
        .map(|shard| shard.safe_point)
        .min()
        .unwrap_or(0);
    if let Some(through) = through {
        watermark = watermark.min(through);
    }
    plan.watermark = watermark;
    Ok(plan)
}

/// Applies a shard prune plan.  `through` is the caller-computed global
/// watermark and may only lower the plan watermark.  A failure after some
/// shards were pruned returns a typed `prune_partial` error carrying the
/// partial report.
pub fn apply_shard_prune(
    root: impl AsRef<Path>,
    plan: &ShardPrunePlan,
    through: u64,
) -> std::result::Result<PruneReport, PruneError> {
    let root = root.as_ref();
    let watermark = plan.watermark.min(through);
    let mut report = PruneReport {
        watermark,
        ..Default::default()
    };
    for planned in &plan.shards {
        let result = (|| -> Result<u64> {
            let store = Store::open(&planned.location.path)?;
            let pruned = store.prune_replication_through(watermark)? as u64;
            close_store(store);
            Ok(pruned)
        })();
        match result {
            Ok(pruned) => {
                report.pruned_records += pruned;
                report.shards.push(ShardPrune {
                    key: planned.location.key(),
                    applied: planned.applied,
                    acked: planned.acked,
                    pruned,
                });
            }
            Err(error) => {
                return Err(PruneError::from(error)
                    .with_shard(planned.location.key())
                    .with_partial(report));
            }
        }
    }
    let mut catalog = read_replica_catalog(root).unwrap_or_default();
    catalog.watermark = watermark;
    let _ = write_replica_catalog(root, &catalog);
    Ok(report)
}

pub fn read_replica_catalog(root: impl AsRef<Path>) -> Result<ReplicaCatalog> {
    let path = root.as_ref().join(REPLICA_CATALOG_FILE);
    if !path.is_file() {
        return Ok(ReplicaCatalog::default());
    }
    let raw = fs::read(&path)?;
    Ok(serde_json::from_slice(&raw)?)
}

pub fn write_replica_catalog(root: impl AsRef<Path>, catalog: &ReplicaCatalog) -> Result<()> {
    let root = root.as_ref();
    fs::create_dir_all(root)?;
    let path = root.join(REPLICA_CATALOG_FILE);
    let temporary = root.join(format!("{REPLICA_CATALOG_FILE}.tmp"));
    let raw = serde_json::to_vec_pretty(catalog)?;
    {
        let mut file = fs::File::create(&temporary)?;
        file.write_all(&raw)?;
        file.sync_all()?;
    }
    fs::rename(&temporary, &path)?;
    #[cfg(unix)]
    {
        let _ = fs::File::open(root)?.sync_all();
    }
    Ok(())
}

/// Writes the promotion epoch into every replica collection catalog.  This is
/// the durable "epoch bump" that must be visible before a writer accepts.
pub fn bump_replica_catalog_epochs(root: impl AsRef<Path>, epoch: u64) -> Result<usize> {
    let root = root.as_ref();
    let mut catalogs = Vec::new();
    find_catalogs(root, 0, &mut catalogs)?;
    let mut updated = 0usize;
    for collection_root in catalogs {
        let mut catalog = read_catalog(&collection_root)?;
        if catalog.replication_epoch == epoch {
            continue;
        }
        catalog.replication_epoch = epoch;
        catalog.next_version();
        write_catalog(&collection_root, &catalog)?;
        updated += 1;
    }
    Ok(updated)
}

/// Manual promotion.  It prints/returns per-shard progress, refuses when any
/// shard lags (naming the shard), requires fencing proof, and writes the new
/// epoch before returning success.
pub fn promote_replica(
    source_root: impl AsRef<Path>,
    replica_root: impl AsRef<Path>,
    origin: Option<&str>,
    expected_epoch: u64,
    node_id: &str,
    fencing: Option<FencingProof>,
) -> std::result::Result<PromotionReport, PromotionError> {
    let source_root = source_root.as_ref();
    let replica_root = replica_root.as_ref();
    let report = shard_lag(source_root, replica_root, origin)
        .map_err(|error| PromotionError::Other(error.to_string()))?;
    if let Some(shard) = report.lagging_shard() {
        return Err(PromotionError::NotCaughtUp {
            shard: shard.key(),
            lag: shard.lag,
            applied: shard.applied,
            head: shard.head,
            report,
        });
    }
    let Some(fencing) = fencing else {
        return Err(PromotionError::FencingRequired);
    };
    let mut catalog = read_replica_catalog(replica_root)
        .map_err(|error| PromotionError::Other(error.to_string()))?;
    if expected_epoch != catalog.epoch {
        return Err(PromotionError::EpochMismatch {
            expected: expected_epoch,
            actual: catalog.epoch,
        });
    }
    let epoch = catalog.epoch.saturating_add(1).max(1);
    let origin = catalog
        .origin
        .clone()
        .or_else(|| origin.map(str::to_string))
        .or_else(|| report.shards.iter().find_map(|shard| shard.origin.clone()));
    catalog.role = "primary".into();
    catalog.epoch = epoch;
    catalog.origin = origin.clone();
    catalog.node_id = Some(node_id.to_string());
    catalog.promoted_at_ms = now_ms();
    catalog.fenced = true;
    catalog.peer_token_sha256 = Some(fencing.peer_token_sha256.clone());
    catalog.refresh_shards(&report);
    // Catalog epoch bump first, then the role marker.  A crash between the two
    // leaves the replica non-writable (role file still says replica), which is
    // safe and repeatable.
    bump_replica_catalog_epochs(replica_root, epoch)
        .map_err(|error| PromotionError::Other(error.to_string()))?;
    write_replica_catalog(replica_root, &catalog)
        .map_err(|error| PromotionError::Other(error.to_string()))?;
    Ok(PromotionReport {
        promoted: true,
        role: "primary".into(),
        epoch,
        node_id: node_id.to_string(),
        origin,
        watermark: report.watermark,
        shards: report.shards,
        max_lag: report.max_lag,
        fencing,
    })
}

/// Returns a sorted checksum of all `_id` values in a shard or single
/// collection.  Used by acceptance evidence for divergence detection.
///
/// The scan streams through `find_stream`, not `find` with an unbounded
/// limit: the latter refuses any collection above the 100 000-document
/// materialisation budget, which made per-shard verification impossible on a
/// large fixture (20M shards are 2M rows each) and failed PITR verify the same
/// way.
pub fn sorted_id_checksum(store: &Store, collection: &str) -> Result<(u64, String)> {
    use sha2::{Digest, Sha256};
    let collection = store.collection(collection)?;
    let mut ids = Vec::new();
    let query = crate::FindQuery {
        filter: json!({}),
        projection: Some(json!({"_id": 1})),
        sort: Vec::new(),
        skip: 0,
        limit: None,
        comment: None,
        max_time_ms: None,
        hint: None,
    };
    collection.find_stream(&query, |doc| {
        if let Some(id) = doc.get("_id") {
            ids.push(match id {
                serde_json::Value::String(value) => value.clone(),
                other => other.to_string(),
            });
        }
        Ok(())
    })?;
    ids.sort();
    let mut hasher = Sha256::new();
    for id in &ids {
        hasher.update(id.as_bytes());
        hasher.update(b"\n");
    }
    Ok((ids.len() as u64, hex(&hasher.finalize())))
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Builds a `ReplicationChange` for a document operation in a shard.
pub fn document_change(
    collection: &str,
    op: &str,
    id: &str,
    before: Option<serde_json::Value>,
    after: Option<serde_json::Value>,
) -> ReplicationChange {
    ReplicationChange {
        collection: collection.to_string(),
        op: op.to_string(),
        id: id.to_string(),
        before,
        after,
        ttl_at: None,
    }
}

/// Verifies that a path is safe to receive during a remote root sync.
pub fn safe_relative_path(raw: &str) -> Option<PathBuf> {
    let path = Path::new(raw);
    if path.is_absolute() {
        return None;
    }
    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => {
                let part = part.to_string_lossy();
                if !safe_component(&part) && part != "data.mdb" && part != "CATALOG.lock" {
                    return None;
                }
                clean.push(part.as_ref());
            }
            Component::CurDir => {}
            _ => return None,
        }
    }
    (!clean.as_os_str().is_empty()).then_some(clean)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::ShardCatalog;

    fn make_shards(root: &Path) -> Vec<PathBuf> {
        let database_root = root.to_path_buf();
        let collection_root = database_root.join("docs");
        std::fs::create_dir_all(&collection_root).unwrap();
        let mut shards = Vec::new();
        let mut paths = Vec::new();
        for id in 0..3usize {
            let path = collection_root.join(format!("shard-{id:04}"));
            std::fs::create_dir_all(&path).unwrap();
            let store = Store::open_with_map_size(&path, 32 * 1024 * 1024).unwrap();
            store
                .create_columnar_collection("docs", &Default::default())
                .unwrap();
            store.ensure_columnar_count("docs").unwrap();
            close_store(store);
            shards.push(crate::shard::ShardEntry {
                id,
                path: format!("docs/shard-{id:04}"),
                rows: 0,
                state: crate::shard::ShardState::Active,
            });
            paths.push(path);
        }
        let catalog = ShardCatalog {
            schema: crate::shard::CATALOG_SCHEMA,
            version: 1,
            name: "docs".into(),
            collection: "docs".into(),
            profile: "columnar".into(),
            settings: Default::default(),
            map_size: 32 * 1024 * 1024,
            key: crate::shard::ShardKey::Hash,
            routing_epoch: 1,
            routing_steps: Vec::new(),
            migration: None,
            last_reshard: None,
            state: crate::shard::CatalogState::Active,
            ttl_seconds: None,
            ttl_field: None,
            ttl_purge_history: false,
            write_profile: String::new(),
            timeseries: None,
            encryption: None,
            events: None,
            history_max_versions: None,
            graph: None,
            graph_rebuild: None,
            indexes: Some(vec![Vec::new(); 3]),
            repair_required: false,
            replication_epoch: 0,
            shards,
            health: Default::default(),
        };
        write_catalog(&collection_root, &catalog).unwrap();
        std::fs::write(collection_root.join("CATALOG.lock"), b"").unwrap();
        paths
    }

    #[test]
    fn discovers_per_shard_local_sequences() {
        let dir = tempfile::tempdir().unwrap();
        let paths = make_shards(dir.path());
        for (index, path) in paths.iter().enumerate() {
            let store = Store::open(path).unwrap();
            for round in 0..(index as u64 + 1) {
                let mut wtxn = store.write_txn().unwrap();
                store
                    .append_replication_txn_ops_with_epoch_in(
                        &mut wtxn,
                        "node-a",
                        1,
                        vec![document_change(
                            "docs",
                            "insert",
                            &format!("id-{index}-{round}"),
                            None,
                            Some(json!({"_id": format!("id-{index}-{round}")})),
                        )],
                        vec![crate::replication::ReplicationOp::Document { change: 0 }],
                    )
                    .unwrap();
                wtxn.commit().unwrap();
            }
            close_store(store);
        }
        let locations = discover_shards(dir.path()).unwrap();
        assert_eq!(locations.len(), 3);
        let report = shard_lag(dir.path(), dir.path(), Some("node-a")).unwrap();
        assert_eq!(report.shards.len(), 3);
        assert_eq!(report.shards[0].head, 1);
        assert_eq!(report.shards[1].head, 2);
        assert_eq!(report.shards[2].head, 3);
        // A primary has no applied cursor, so every shard reports full lag.
        assert_eq!(report.max_lag, 3);
    }

    #[test]
    fn apply_resumes_from_last_applied_seq_per_shard() {
        let dir = tempfile::tempdir().unwrap();
        let primary = dir.path().join("primary");
        let replica = dir.path().join("replica");
        std::fs::create_dir_all(&primary).unwrap();
        let paths = make_shards(&primary);
        for path in &paths {
            let store = Store::open(path).unwrap();
            for round in 0..2u64 {
                let id = format!("{}-{round}", path.file_name().unwrap().to_string_lossy());
                let mut wtxn = store.write_txn().unwrap();
                store
                    .append_replication_txn_ops_with_epoch_in(
                        &mut wtxn,
                        "node-a",
                        1,
                        vec![document_change(
                            "docs",
                            "insert",
                            &id,
                            None,
                            Some(json!({"_id": id})),
                        )],
                        vec![crate::replication::ReplicationOp::Document { change: 0 }],
                    )
                    .unwrap();
                wtxn.commit().unwrap();
            }
            close_store(store);
        }
        let first = sync_shard_logs(&primary, &replica, Some("node-a"), 1, 10, true).unwrap();
        assert_eq!(first.max_lag_after, 0);
        assert_eq!(first.applied_transactions, 0);
        for location in discover_shards(&primary).unwrap() {
            let store = Store::open(replica.join(&location.relative)).unwrap();
            assert_eq!(store.replication_applied("node-a").unwrap(), 2);
            close_store(store);
        }
        // Two more transactions on shard 1 only.
        let path = &paths[1];
        let store = Store::open(path).unwrap();
        for round in 2..4u64 {
            let id = format!("late-{round}");
            let mut wtxn = store.write_txn().unwrap();
            store
                .append_replication_txn_ops_with_epoch_in(
                    &mut wtxn,
                    "node-a",
                    1,
                    vec![document_change(
                        "docs",
                        "insert",
                        &id,
                        None,
                        Some(json!({"_id": id})),
                    )],
                    vec![crate::replication::ReplicationOp::Document { change: 0 }],
                )
                .unwrap();
            wtxn.commit().unwrap();
        }
        close_store(store);
        let second = sync_shard_logs(&primary, &replica, Some("node-a"), 1, 10, false).unwrap();
        assert_eq!(second.applied_transactions, 2);
        assert_eq!(second.max_lag_after, 0);
    }

    #[test]
    fn lag_math_reports_max_and_watermark() {
        let location = |shard: usize, head: u64, applied: u64| ShardProgress {
            database: "default".into(),
            collection: "docs".into(),
            shard,
            relative: format!("default/docs/shard-{shard:04}"),
            origin: Some("node-a".into()),
            epoch: 1,
            head,
            applied,
            lag: head.saturating_sub(applied),
            replica_present: true,
            catalog_version: 1,
            routing_epoch: 1,
            state: "active".into(),
            index_count: 0,
        };
        let report = LagReport {
            shards: vec![location(0, 10, 10), location(1, 20, 17), location(2, 5, 4)],
            max_lag: 3,
            watermark: 4,
            caught_up: false,
            generated_at_ms: 0,
        };
        assert_eq!(report.max_lag_shard().unwrap().shard, 1);
        assert_eq!(report.lagging_shard().unwrap().shard, 1);
        assert_eq!(report.to_json()["max_lag"], 3);
    }

    #[test]
    fn promotion_refuses_lagging_shard_and_requires_fencing() {
        let dir = tempfile::tempdir().unwrap();
        let primary = dir.path().join("primary");
        let replica = dir.path().join("replica");
        std::fs::create_dir_all(&primary).unwrap();
        let paths = make_shards(&primary);
        for path in &paths {
            let store = Store::open(path).unwrap();
            let id = format!("{}-doc", path.file_name().unwrap().to_string_lossy());
            let mut wtxn = store.write_txn().unwrap();
            store
                .append_replication_txn_ops_with_epoch_in(
                    &mut wtxn,
                    "node-a",
                    1,
                    vec![document_change(
                        "docs",
                        "insert",
                        &id,
                        None,
                        Some(json!({"_id": id})),
                    )],
                    vec![crate::replication::ReplicationOp::Document { change: 0 }],
                )
                .unwrap();
            wtxn.commit().unwrap();
            close_store(store);
        }
        sync_shard_logs(&primary, &replica, Some("node-a"), 1, 10, true).unwrap();
        let path = &paths[2];
        let store = Store::open(path).unwrap();
        let mut wtxn = store.write_txn().unwrap();
        store
            .append_replication_txn_ops_with_epoch_in(
                &mut wtxn,
                "node-a",
                1,
                vec![document_change(
                    "docs",
                    "insert",
                    "lagging",
                    None,
                    Some(json!({"_id": "lagging"})),
                )],
                vec![crate::replication::ReplicationOp::Document { change: 0 }],
            )
            .unwrap();
        wtxn.commit().unwrap();
        close_store(store);
        let error =
            promote_replica(&primary, &replica, Some("node-a"), 0, "node-b", None).unwrap_err();
        let text = error.to_string();
        assert!(text.contains("default/docs/2"), "{text}");
        let proof = FencingProof {
            method: "peer_token_rotation".into(),
            peer_token_sha256: "abc".into(),
            fenced_at_ms: 1,
        };
        let error = promote_replica(&primary, &replica, Some("node-a"), 0, "node-b", Some(proof))
            .unwrap_err();
        assert!(matches!(error, PromotionError::NotCaughtUp { .. }));
    }

    #[test]
    fn promotion_bumps_epoch_and_fences_when_caught_up() {
        let dir = tempfile::tempdir().unwrap();
        let primary = dir.path().join("primary");
        let replica = dir.path().join("replica");
        std::fs::create_dir_all(&primary).unwrap();
        let paths = make_shards(&primary);
        for path in &paths {
            let store = Store::open(path).unwrap();
            let id = format!("{}-doc", path.file_name().unwrap().to_string_lossy());
            let mut wtxn = store.write_txn().unwrap();
            store
                .append_replication_txn_ops_with_epoch_in(
                    &mut wtxn,
                    "node-a",
                    1,
                    vec![document_change(
                        "docs",
                        "insert",
                        &id,
                        None,
                        Some(json!({"_id": id})),
                    )],
                    vec![crate::replication::ReplicationOp::Document { change: 0 }],
                )
                .unwrap();
            wtxn.commit().unwrap();
            close_store(store);
        }
        sync_shard_logs(&primary, &replica, Some("node-a"), 1, 10, true).unwrap();
        let proof = FencingProof {
            method: "peer_token_rotation".into(),
            peer_token_sha256: "deadbeef".into(),
            fenced_at_ms: 2,
        };
        let error =
            promote_replica(&primary, &replica, Some("node-a"), 0, "node-b", None).unwrap_err();
        assert!(matches!(error, PromotionError::FencingRequired));
        let promoted =
            promote_replica(&primary, &replica, Some("node-a"), 0, "node-b", Some(proof)).unwrap();
        assert_eq!(promoted.epoch, 1);
        assert_eq!(promoted.max_lag, 0);
        let catalog = read_replica_catalog(&replica).unwrap();
        assert_eq!(catalog.role, "primary");
        assert_eq!(catalog.epoch, 1);
        for location in discover_shards(&replica).unwrap() {
            let catalog = read_catalog(&location.collection_root).unwrap();
            assert_eq!(catalog.replication_epoch, 1);
        }
    }

    #[test]
    fn prune_watermark_is_min_applied_and_never_above_it() {
        let dir = tempfile::tempdir().unwrap();
        let paths = make_shards(dir.path());
        for (index, path) in paths.iter().enumerate() {
            let store = Store::open(path).unwrap();
            for round in 0..(index as u64 + 2) {
                let id = format!("{index}-{round}");
                let mut wtxn = store.write_txn().unwrap();
                store
                    .append_replication_txn_ops_with_epoch_in(
                        &mut wtxn,
                        "node-a",
                        1,
                        vec![document_change(
                            "docs",
                            "insert",
                            &id,
                            None,
                            Some(json!({"_id": id})),
                        )],
                        vec![crate::replication::ReplicationOp::Document { change: 0 }],
                    )
                    .unwrap();
                wtxn.commit().unwrap();
            }
            store
                .set_replication_state("node-a", index as u64 + 1, index as u64 + 2, 1)
                .unwrap();
            close_store(store);
        }
        let report = prune_replication_through(dir.path(), Some("node-a"), Some(999)).unwrap();
        assert_eq!(report.watermark, 1);
        for location in discover_shards(dir.path()).unwrap() {
            let store = Store::open(&location.path).unwrap();
            assert!(store
                .replication_after(0, 100)
                .unwrap()
                .iter()
                .all(|txn| txn.seq > 1));
            close_store(store);
        }
    }

    #[test]
    fn hard_resync_removes_stale_shard_directories() {
        let dir = tempfile::tempdir().unwrap();
        let primary = dir.path().join("primary");
        let replica = dir.path().join("replica");
        std::fs::create_dir_all(&primary).unwrap();
        let paths = make_shards(&primary);
        sync_shard_logs(&primary, &replica, Some("node-a"), 1, 10, true).unwrap();
        let stale = replica.join("default/docs/shard-9999");
        std::fs::create_dir_all(&stale).unwrap();
        std::fs::write(stale.join("data.mdb"), b"stale").unwrap();
        let report = hard_resync(&primary, &replica, Some("node-a"), 1).unwrap();
        assert!(report.cleared_shards >= 1);
        assert!(!stale.exists());
        // The new replica is complete and has zero stale shard dirs.
        let locations = discover_shards(&replica).unwrap();
        assert_eq!(locations.len(), paths.len());
    }

    #[test]
    fn full_root_copy_includes_catalog_lock_and_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let primary = dir.path().join("primary");
        let replica = dir.path().join("replica");
        std::fs::create_dir_all(&primary).unwrap();
        let paths = make_shards(&primary);
        let sidecar = paths[0].join("colproj-test.bin");
        std::fs::write(&sidecar, b"sidecar").unwrap();
        std::fs::write(primary.join("webhooks-state.json"), b"{}").unwrap();
        full_root_copy(&primary, &replica).unwrap();
        assert!(replica.join("docs/catalog.json").is_file());
        assert!(replica.join("docs/CATALOG.lock").exists());
        assert!(replica.join("docs/shard-0000/colproj-test.bin").is_file());
        assert!(replica.join("webhooks-state.json").is_file());
        assert!(!replica.join(".node").exists());
    }
}
