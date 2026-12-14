//! Point-in-time recovery for sharded data roots.
//!
//! A sharded database has no single `data-<unix-ms>.mdb`: the catalog names the
//! shard set and every shard is its own LMDB environment with its own
//! replication log and PITR WAL. This module makes the two PITR halves global
//! while keeping them physically per shard:
//!
//! * **Snapshot.** Captures `catalog.json` first, then every shard plus its
//!   sidecars at one recorded per-shard replication head. Each shard copy is
//!   resumable through the existing bootstrap journal, so an interrupted
//!   snapshot resumes instead of restarting.
//! * **Restore.** Verifies the whole snapshot and plans the WAL replay for
//!   every shard before it writes anything. A gap on any shard refuses the
//!   restore with a typed error and leaves the target untouched. The replay
//!   itself writes a durable marker, applies every shard at the same target
//!   timestamp, and only removes the marker when all shards report the planned
//!   head. A restart after a crash resumes from the marker.
//!
//! The catalog is part of the history: a snapshot whose copied catalog does not
//! match the manifest hash is refused rather than installed, because a restored
//! catalog at the wrong routing epoch routes documents to the wrong shard.

use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::pitr::{self, WalWriter};
use crate::shard_replication::{
    copy_shard_environment_at, discover_catalogs, discover_shards, sorted_id_checksum,
    ShardLocation,
};
use crate::Store;

fn default_data_collection() -> String {
    "docs".to_string()
}

/// Manifest that makes a directory a sharded PITR snapshot.
pub const SHARDED_SNAPSHOT_MANIFEST: &str = "sharded-snapshot.json";
pub const SHARDED_SNAPSHOT_FORMAT: &str = "nonodb-sharded-snapshot";
pub const SHARDED_SNAPSHOT_VERSION: u32 = 1;
/// Written before the first snapshot file and removed only after the manifest
/// is durable.
pub const SHARDED_SNAPSHOT_MARKER: &str = ".sharded-snapshot-incomplete";
/// Durable marker for an in-flight replay. A target root that still carries it
/// must not serve reads.
pub const SHARDED_RESTORE_MARKER: &str = ".pitr-restore-incomplete";
/// Completed replay record, kept for operators and for `snapshot_created_at_ms`
/// on a later resume.
pub const SHARDED_RESTORE_RECORD: &str = "pitr-restore.json";
/// Default WAL segment size used by the offline archiver when the caller does
/// not pass one.
pub const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

// Typed error codes. Every refusal names its code and the owning shard.
pub const PITR_NOT_SHARDED: &str = "pitr_not_sharded";
pub const PITR_WAL_GAP: &str = "pitr_wal_gap";
pub const PITR_WAL_MISSING: &str = "pitr_wal_missing";
pub const PITR_TARGET_BEFORE_SNAPSHOT: &str = "pitr_target_before_snapshot";
pub const PITR_CATALOG_MISMATCH: &str = "pitr_catalog_mismatch";
pub const PITR_SNAPSHOT_INCOMPLETE: &str = "pitr_snapshot_incomplete";
pub const PITR_SNAPSHOT_CORRUPT: &str = "pitr_snapshot_corrupt";
pub const PITR_RESTORE_IN_PROGRESS: &str = "pitr_restore_in_progress";
pub const PITR_RESTORE_INCONSISTENT: &str = "pitr_restore_inconsistent";
pub const PITR_RESTORE_CONFLICT: &str = "pitr_restore_conflict";
pub const PITR_WAL_FULL: &str = "wal_full";

/// One snapshot refusal or restore failure with a stable code.
#[derive(Clone, Debug, Serialize)]
pub struct ShardedPitrError {
    pub code: &'static str,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shard: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub found: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
}

impl ShardedPitrError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            shard: None,
            expected: None,
            found: None,
            database: None,
        }
    }

    pub fn with_shard(mut self, shard: impl Into<String>) -> Self {
        self.shard = Some(shard.into());
        self
    }

    pub fn with_database(mut self, database: impl Into<String>) -> Self {
        self.database = Some(database.into());
        self
    }

    pub fn with_gap(mut self, expected: u64, found: u64) -> Self {
        self.expected = Some(expected);
        self.found = Some(found);
        self
    }

    pub fn to_json(&self) -> serde_json::Value {
        serde_json::to_value(self).unwrap_or_else(|_| serde_json::json!({"code": self.code}))
    }
}

impl std::fmt::Display for ShardedPitrError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)?;
        if let Some(shard) = &self.shard {
            write!(f, " (shard {shard})")?;
        }
        Ok(())
    }
}

impl std::error::Error for ShardedPitrError {}

impl From<Error> for ShardedPitrError {
    fn from(error: Error) -> Self {
        Self::new(PITR_SNAPSHOT_CORRUPT, error.to_string())
    }
}

impl From<std::io::Error> for ShardedPitrError {
    fn from(error: std::io::Error) -> Self {
        Self::new(PITR_SNAPSHOT_CORRUPT, error.to_string())
    }
}

impl From<serde_json::Error> for ShardedPitrError {
    fn from(error: serde_json::Error) -> Self {
        Self::new(PITR_SNAPSHOT_CORRUPT, error.to_string())
    }
}

/// Catalog half of a sharded snapshot.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotCatalog {
    /// Collection directory relative to the data root (`.` when the catalog
    /// sits at the root itself).
    pub relative: String,
    pub catalog_version: u64,
    pub routing_epoch: u64,
    pub shard_count: usize,
    pub sha256: String,
}

/// One shard captured at a recorded replication head.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotShard {
    pub database: String,
    pub collection: String,
    /// Physical collection database inside each shard environment. Implicitly
    /// created logical collections keep `docs` here while `collection` stays
    /// the logical name used for routing and shard keys.
    #[serde(default = "default_data_collection")]
    pub data_collection: String,
    pub shard: usize,
    /// Shard directory relative to the data root.
    pub relative: String,
    pub head: u64,
    pub catalog_version: u64,
    pub routing_epoch: u64,
    pub rows: u64,
    pub id_checksum: String,
    pub data_sha256: String,
    pub sidecar_files: usize,
}

/// Durable snapshot manifest. Written last and fsynced.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShardedSnapshotManifest {
    pub format: String,
    pub version: u32,
    pub created_at_ms: u64,
    pub catalogs: Vec<SnapshotCatalog>,
    pub shards: Vec<SnapshotShard>,
}

impl ShardedSnapshotManifest {
    pub fn shard_key(shard: &SnapshotShard) -> String {
        format!("{}/{}/{}", shard.database, shard.collection, shard.shard)
    }
}

/// Result of capturing a sharded snapshot.
#[derive(Clone, Debug, Serialize)]
pub struct ShardedSnapshotReport {
    pub snapshot_dir: PathBuf,
    pub created_at_ms: u64,
    pub catalogs: usize,
    pub shards: usize,
    pub data_bytes: u64,
    pub manifest: PathBuf,
    pub resumed: bool,
}

/// Result of verifying a sharded snapshot.
#[derive(Clone, Debug, Serialize)]
pub struct ShardedSnapshotVerifyReport {
    pub snapshot_dir: PathBuf,
    pub catalogs: usize,
    pub shards: usize,
    pub data_bytes: u64,
    pub created_at_ms: u64,
    pub rows: u64,
    /// Shard keys whose data mismatch the manifest.
    pub mismatched: Vec<String>,
}

/// Result of installing a snapshot tree into a target root.
#[derive(Clone, Debug, Serialize)]
pub struct ShardedSnapshotInstallReport {
    pub target_root: PathBuf,
    pub catalogs: usize,
    pub shards: usize,
    pub copied_files: usize,
    pub skipped_files: usize,
    pub created_at_ms: u64,
}

/// One shard's planned replay.
#[derive(Clone, Debug, Serialize)]
pub struct ShardedRestoreShard {
    pub database: String,
    pub collection: String,
    pub data_collection: String,
    pub shard: usize,
    pub relative: String,
    pub snapshot_head: u64,
    pub wal_dir: PathBuf,
    pub first_seq: u64,
    pub last_seq: u64,
    pub transactions: u64,
    pub last_created_at_ms: Option<u64>,
}

impl ShardedRestoreShard {
    pub fn key(&self) -> String {
        format!("{}/{}/{}", self.database, self.collection, self.shard)
    }
}

/// Preflight plan for a sharded restore. No target file is touched while this
/// is computed.
#[derive(Clone, Debug, Serialize)]
pub struct ShardedRestorePlan {
    pub target_ms: u64,
    pub snapshot_created_at_ms: Option<u64>,
    pub catalogs: usize,
    pub shards: Vec<ShardedRestoreShard>,
    pub transactions: u64,
    /// True when no shard has archived WAL and the snapshot itself is the
    /// requested position.
    pub snapshot_only: bool,
    /// Data root the plan was computed for; used to locate shard directories
    /// during verification and reporting.
    pub root: PathBuf,
}

#[derive(Clone, Debug, Default)]
pub struct ShardedRestoreOptions {
    /// Directory holding per-shard WAL folders keyed by shard-relative path.
    /// Defaults to `<shard>/wal`.
    pub wal_root: Option<PathBuf>,
    /// Allow a target newer than the snapshot when no WAL is archived. Off by
    /// default: silently serving the snapshot as "T" is the failure T13b is
    /// written to prevent.
    pub allow_snapshot_only: bool,
    pub segment_bytes: u64,
}

/// Per-shard replay outcome.
#[derive(Clone, Debug, Serialize)]
pub struct ShardedRestoreShardReport {
    pub database: String,
    pub collection: String,
    pub data_collection: String,
    pub shard: usize,
    pub applied: usize,
    pub snapshot_head: u64,
    pub last_seq: u64,
    pub rows: u64,
    pub id_checksum: String,
}

/// Completed restore outcome.
#[derive(Clone, Debug, Serialize)]
pub struct ShardedRestoreReport {
    pub target_root: PathBuf,
    pub target_ms: u64,
    pub snapshot_only: bool,
    pub resumed: bool,
    pub applied: usize,
    pub shards: Vec<ShardedRestoreShardReport>,
}

/// Durable state of an in-flight replay.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RestoreMarker {
    pub target_ms: u64,
    pub snapshot_created_at_ms: Option<u64>,
    pub started_at_ms: u64,
    pub updated_at_ms: u64,
    pub shards_done: Vec<String>,
}

/// Completed replay record.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RestoreRecord {
    pub target_ms: u64,
    pub snapshot_created_at_ms: Option<u64>,
    pub completed_at_ms: u64,
    pub shards: usize,
    pub applied: usize,
}

/// One shard's WAL archiving result.
#[derive(Clone, Debug, Serialize)]
pub struct ShardedWalShardReport {
    pub database: String,
    pub collection: String,
    pub shard: usize,
    pub relative: String,
    pub wal_dir: PathBuf,
    pub appended: usize,
    pub last_seq: u64,
    pub bytes: u64,
}

/// Result of copying per-shard replication logs into per-shard PITR WALs.
#[derive(Clone, Debug, Serialize)]
pub struct ShardedWalArchiveReport {
    pub shards: Vec<ShardedWalShardReport>,
    pub appended: usize,
    pub bytes: u64,
    /// True when the global budget is exhausted; the daemon writer must reject
    /// new writes with `wal_full` until snapshots prune segments.
    pub full: bool,
    pub budget: u64,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn close_store(store: Store) {
    let env = store.env().clone();
    drop(store);
    env.prepare_for_closing().wait();
}

fn relative_string(root: &Path, path: &Path) -> String {
    match path.strip_prefix(root) {
        Ok(relative) if relative.as_os_str().is_empty() => ".".to_string(),
        Ok(relative) => relative.to_string_lossy().replace('\\', "/"),
        Err(_) => path.to_string_lossy().replace('\\', "/"),
    }
}

fn safe_relative(relative: &str) -> Option<PathBuf> {
    let path = Path::new(relative);
    if path.is_absolute() {
        return None;
    }
    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => clean.push(part),
            Component::CurDir => {}
            _ => return None,
        }
    }
    (!clean.as_os_str().is_empty()).then_some(clean)
}

fn sha256_file(path: &Path) -> Result<String> {
    let mut file = File::open(path)
        .map_err(|e| Error::Query(format!("open {} for sha256: {e}", path.display())))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|e| Error::Query(format!("read {} for sha256: {e}", path.display())))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hex_digest(&hasher.finalize()))
}

fn hex_digest(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        let file =
            File::open(dir).map_err(|e| Error::Query(format!("open directory for fsync: {e}")))?;
        file.sync_all()
            .map_err(|e| Error::Query(format!("sync directory: {e}")))?;
    }
    Ok(())
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_file_name(format!(
        ".{}.tmp-{}",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("file"),
        std::process::id()
    ));
    {
        let mut file = File::create(&tmp)
            .map_err(|e| Error::Query(format!("create {}: {e}", tmp.display())))?;
        file.write_all(bytes)
            .map_err(|e| Error::Query(format!("write {}: {e}", tmp.display())))?;
        file.sync_all()
            .map_err(|e| Error::Query(format!("sync {}: {e}", tmp.display())))?;
    }
    fs::rename(&tmp, path).map_err(|e| Error::Query(format!("install {}: {e}", path.display())))?;
    if let Some(parent) = path.parent() {
        sync_dir(parent)?;
    }
    Ok(())
}

fn copy_file_atomic(source: &Path, target: &Path) -> Result<()> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = target.with_file_name(format!(
        ".{}.copy-{}",
        target
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("file"),
        std::process::id()
    ));
    fs::copy(source, &tmp).map_err(|e| {
        Error::Query(format!(
            "copy {} -> {}: {e}",
            source.display(),
            tmp.display()
        ))
    })?;
    {
        let file =
            File::open(&tmp).map_err(|e| Error::Query(format!("open {}: {e}", tmp.display())))?;
        file.sync_all()
            .map_err(|e| Error::Query(format!("sync {}: {e}", tmp.display())))?;
    }
    fs::rename(&tmp, target)
        .map_err(|e| Error::Query(format!("install {}: {e}", target.display())))?;
    if let Some(parent) = target.parent() {
        sync_dir(parent)?;
    }
    Ok(())
}

fn manifest_path(snapshot_dir: &Path) -> PathBuf {
    snapshot_dir.join(SHARDED_SNAPSHOT_MANIFEST)
}

/// Reads a manifest; a marker without a manifest is reported as an incomplete
/// snapshot rather than "not a snapshot".
pub fn read_sharded_snapshot_manifest(
    snapshot_dir: impl AsRef<Path>,
) -> std::result::Result<ShardedSnapshotManifest, ShardedPitrError> {
    let snapshot_dir = snapshot_dir.as_ref();
    let path = manifest_path(snapshot_dir);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if snapshot_dir.join(SHARDED_SNAPSHOT_MARKER).is_file() {
                return Err(ShardedPitrError::new(
                    PITR_SNAPSHOT_INCOMPLETE,
                    format!(
                        "snapshot {} was interrupted before its manifest was installed",
                        snapshot_dir.display()
                    ),
                ));
            }
            return Err(ShardedPitrError::new(
                PITR_NOT_SHARDED,
                format!(
                    "{} is not a sharded snapshot (no {SHARDED_SNAPSHOT_MANIFEST})",
                    snapshot_dir.display()
                ),
            ));
        }
        Err(error) => {
            return Err(ShardedPitrError::new(
                PITR_SNAPSHOT_CORRUPT,
                format!("read {}: {error}", path.display()),
            ))
        }
    };
    let manifest: ShardedSnapshotManifest = serde_json::from_slice(&bytes)?;
    if manifest.format != SHARDED_SNAPSHOT_FORMAT || manifest.version != SHARDED_SNAPSHOT_VERSION {
        return Err(ShardedPitrError::new(
            PITR_SNAPSHOT_CORRUPT,
            format!("unsupported sharded snapshot format in {}", path.display()),
        ));
    }
    Ok(manifest)
}

/// Captures the catalog and every shard below `root` at one point in time.
///
/// The catalog is copied and fsynced before any shard, so a resumable snapshot
/// can never install shard data without its routing metadata. Re-running an
/// interrupted capture resumes completed shard copies through the bootstrap
/// journal and rewrites the manifest last.
pub fn capture_sharded_snapshot(
    root: impl AsRef<Path>,
    snapshot_dir: impl AsRef<Path>,
) -> std::result::Result<ShardedSnapshotReport, ShardedPitrError> {
    let root = root.as_ref();
    let snapshot_dir = snapshot_dir.as_ref();
    if !root.is_dir() {
        return Err(ShardedPitrError::new(
            PITR_NOT_SHARDED,
            format!("data root is not a directory: {}", root.display()),
        ));
    }
    // `shard_replication::find_catalogs` skips the derived `snapshots` and
    // `wal` directories, so a snapshot stored below the source root is never
    // rediscovered as a catalog on a second run.
    let catalogs = discover_catalogs(root)
        .map_err(|e| ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()))?;
    if catalogs.is_empty() {
        return Err(ShardedPitrError::new(
            PITR_NOT_SHARDED,
            format!("no shard catalog below {}", root.display()),
        ));
    }
    let existing_manifest = manifest_path(snapshot_dir);
    let resumed = snapshot_dir.join(SHARDED_SNAPSHOT_MARKER).is_file();
    if existing_manifest.is_file() && !resumed {
        return Err(ShardedPitrError::new(
            PITR_RESTORE_CONFLICT,
            format!(
                "{} already contains {SHARDED_SNAPSHOT_MANIFEST}; choose a new snapshot directory",
                snapshot_dir.display()
            ),
        ));
    }
    fs::create_dir_all(snapshot_dir)?;
    write_atomic(
        &snapshot_dir.join(SHARDED_SNAPSHOT_MARKER),
        format!("started_at_ms={}\n", now_ms()).as_bytes(),
    )?;

    let mut captured_catalogs = Vec::with_capacity(catalogs.len());
    let mut catalog_meta = std::collections::BTreeMap::new();
    for source in &catalogs {
        let relative = relative_string(root, &source.collection_root);
        let destination = snapshot_dir.join(safe_relative(&relative).ok_or_else(|| {
            ShardedPitrError::new(
                PITR_SNAPSHOT_CORRUPT,
                format!("unsafe catalog path {relative}"),
            )
        })?);
        fs::create_dir_all(&destination)?;
        let catalog_file = source.collection_root.join("catalog.json");
        let bytes = fs::read(&catalog_file).map_err(|e| {
            ShardedPitrError::new(
                PITR_SNAPSHOT_CORRUPT,
                format!("read {}: {e}", catalog_file.display()),
            )
        })?;
        write_atomic(&destination.join("catalog.json"), &bytes)?;
        if source.collection_root != root {
            copy_collection_extras(&source.collection_root, &destination)?;
        }
        captured_catalogs.push(SnapshotCatalog {
            relative: relative.clone(),
            catalog_version: source.catalog.version,
            routing_epoch: source.catalog.routing_epoch,
            shard_count: source.catalog.shards.len(),
            sha256: hex_digest(&Sha256::digest(&bytes)),
        });
        catalog_meta.insert(
            source.collection_root.clone(),
            (source.catalog.version, source.catalog.routing_epoch),
        );
    }

    let locations = discover_shards(root)
        .map_err(|e| ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()))?;
    if locations.is_empty() {
        return Err(ShardedPitrError::new(
            PITR_NOT_SHARDED,
            format!(
                "catalog exists below {} but no shard directory does",
                root.display()
            ),
        ));
    }
    let mut captured_shards = Vec::with_capacity(locations.len());
    let mut data_bytes = 0u64;
    for location in &locations {
        let (catalog_version, routing_epoch) = catalog_meta
            .get(&location.collection_root)
            .copied()
            .ok_or_else(|| {
                ShardedPitrError::new(
                    PITR_CATALOG_MISMATCH,
                    format!(
                        "shard {} has no catalog under {}",
                        location.key(),
                        location.collection_root.display()
                    ),
                )
                .with_shard(location.key())
            })?;
        if !location.path.join("data.mdb").is_file() {
            return Err(ShardedPitrError::new(
                PITR_SNAPSHOT_CORRUPT,
                format!("missing data.mdb in shard {}", location.path.display()),
            )
            .with_shard(location.key()));
        }
        let store = Store::open_read_only(&location.path).map_err(|e| {
            ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()).with_shard(location.key())
        })?;
        let head = store.replication_head().map_err(|e| {
            ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()).with_shard(location.key())
        })?;
        let (rows, id_checksum) =
            sorted_id_checksum(&store, &location.data_collection).map_err(|e| {
                ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string())
                    .with_shard(location.key())
            })?;
        close_store(store);

        let relative = location.relative.clone();
        let destination = snapshot_dir.join(safe_relative(&relative).ok_or_else(|| {
            ShardedPitrError::new(
                PITR_SNAPSHOT_CORRUPT,
                format!("unsafe shard path {relative}"),
            )
        })?);
        copy_shard_environment_at(&location.path, &destination, head).map_err(|e| {
            ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()).with_shard(location.key())
        })?;
        let data_path = destination.join("data.mdb");
        let data_sha256 = sha256_file(&data_path).map_err(|e| {
            ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()).with_shard(location.key())
        })?;
        data_bytes = data_bytes.saturating_add(
            fs::metadata(&data_path)
                .map(|metadata| metadata.len())
                .unwrap_or(0),
        );
        captured_shards.push(SnapshotShard {
            database: location.database.clone(),
            collection: location.collection.clone(),
            data_collection: location.data_collection.clone(),
            shard: location.shard,
            relative,
            head,
            catalog_version,
            routing_epoch,
            rows,
            id_checksum,
            data_sha256,
            sidecar_files: count_sidecar_files(&destination)?,
        });
    }

    let manifest = ShardedSnapshotManifest {
        format: SHARDED_SNAPSHOT_FORMAT.into(),
        version: SHARDED_SNAPSHOT_VERSION,
        created_at_ms: now_ms(),
        catalogs: captured_catalogs,
        shards: captured_shards,
    };
    let bytes = serde_json::to_vec_pretty(&manifest)?;
    write_atomic(&existing_manifest, &bytes)?;
    fs::remove_file(snapshot_dir.join(SHARDED_SNAPSHOT_MARKER))?;
    sync_dir(snapshot_dir)?;
    Ok(ShardedSnapshotReport {
        snapshot_dir: snapshot_dir.to_path_buf(),
        created_at_ms: manifest.created_at_ms,
        catalogs: manifest.catalogs.len(),
        shards: manifest.shards.len(),
        data_bytes,
        manifest: existing_manifest,
        resumed,
    })
}

fn count_sidecar_files(directory: &Path) -> std::result::Result<usize, ShardedPitrError> {
    let mut count = 0usize;
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        if entry.file_name() == "data.mdb" {
            continue;
        }
        if entry.file_type()?.is_file() {
            count += 1;
        }
    }
    Ok(count)
}

/// Copies collection-level sidecars (search/vector-ann/seg plus loose files)
/// while never descending into shard environments.
fn copy_collection_extras(
    source: &Path,
    target: &Path,
) -> std::result::Result<(), ShardedPitrError> {
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if name == "catalog.json"
            || name == "CATALOG.lock"
            || name == "lock.mdb"
            || name == "data.mdb"
            || name.starts_with("shard-")
            || name.starts_with('.')
            || name.contains(".tmp")
        {
            continue;
        }
        let from = entry.path();
        let to = target.join(&name);
        let ty = entry.file_type()?;
        if ty.is_dir() {
            copy_tree_plain(&from, &to)?;
        } else if ty.is_file() {
            copy_file_atomic(&from, &to)?;
        }
    }
    Ok(())
}

fn copy_tree_plain(source: &Path, target: &Path) -> std::result::Result<(), ShardedPitrError> {
    fs::create_dir_all(target)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let from = entry.path();
        let to = target.join(entry.file_name());
        let ty = entry.file_type()?;
        if ty.is_dir() {
            copy_tree_plain(&from, &to)?;
        } else if ty.is_file() {
            copy_file_atomic(&from, &to)?;
        }
    }
    Ok(())
}

/// Verifies every catalog hash, every shard `data.mdb` hash and every recorded
/// document checksum. A missing shard is a mismatch, never a silent skip.
pub fn verify_sharded_snapshot(
    snapshot_dir: impl AsRef<Path>,
) -> std::result::Result<ShardedSnapshotVerifyReport, ShardedPitrError> {
    let snapshot_dir = snapshot_dir.as_ref();
    let manifest = read_sharded_snapshot_manifest(snapshot_dir)?;
    let mut mismatched = Vec::new();
    let mut data_bytes = 0u64;
    let mut rows = 0u64;
    for catalog in &manifest.catalogs {
        let relative = safe_relative(&catalog.relative).ok_or_else(|| {
            ShardedPitrError::new(
                PITR_SNAPSHOT_CORRUPT,
                format!("unsafe catalog path {}", catalog.relative),
            )
        })?;
        let path = snapshot_dir.join(relative).join("catalog.json");
        match sha256_file(&path) {
            Ok(actual) if actual == catalog.sha256 => {}
            Ok(actual) => mismatched.push(format!(
                "catalog {} sha256 {actual} != {}",
                catalog.relative, catalog.sha256
            )),
            Err(_) => mismatched.push(format!("catalog {} missing", catalog.relative)),
        }
    }
    for shard in &manifest.shards {
        let relative = safe_relative(&shard.relative).ok_or_else(|| {
            ShardedPitrError::new(
                PITR_SNAPSHOT_CORRUPT,
                format!("unsafe shard path {}", shard.relative),
            )
        })?;
        let directory = snapshot_dir.join(relative);
        let data = directory.join("data.mdb");
        match sha256_file(&data) {
            Ok(actual) if actual == shard.data_sha256 => {}
            Ok(actual) => mismatched.push(format!(
                "{} data.mdb sha256 {actual} != {}",
                ShardedSnapshotManifest::shard_key(shard),
                shard.data_sha256
            )),
            Err(_) => {
                mismatched.push(format!(
                    "{} data.mdb missing",
                    ShardedSnapshotManifest::shard_key(shard)
                ));
                continue;
            }
        }
        data_bytes = data_bytes.saturating_add(
            fs::metadata(&data)
                .map(|metadata| metadata.len())
                .unwrap_or(0),
        );
        let store = Store::open_read_only(&directory).map_err(|e| {
            ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string())
                .with_shard(ShardedSnapshotManifest::shard_key(shard))
        })?;
        let (actual_rows, actual_checksum) = sorted_id_checksum(&store, &shard.data_collection)
            .map_err(|e| {
                ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string())
                    .with_shard(ShardedSnapshotManifest::shard_key(shard))
            })?;
        close_store(store);
        if actual_rows != shard.rows || actual_checksum != shard.id_checksum {
            mismatched.push(format!(
                "{} rows/checksum {actual_rows}/{actual_checksum} != {}/{}",
                ShardedSnapshotManifest::shard_key(shard),
                shard.rows,
                shard.id_checksum
            ));
        }
        rows = rows.saturating_add(actual_rows);
    }
    Ok(ShardedSnapshotVerifyReport {
        snapshot_dir: snapshot_dir.to_path_buf(),
        catalogs: manifest.catalogs.len(),
        shards: manifest.shards.len(),
        data_bytes,
        created_at_ms: manifest.created_at_ms,
        rows,
        mismatched,
    })
}

/// Installs a verified snapshot tree below `target_root`.
///
/// Files whose SHA-256 already matches are skipped, so an interrupted install
/// resumes. A conflicting file is refused unless `force` is set. The restore
/// marker is written first and removed only after every catalog and shard file
/// is durable; `assert_serving_safe` therefore refuses reads during install.
pub fn install_sharded_snapshot(
    snapshot_dir: impl AsRef<Path>,
    target_root: impl AsRef<Path>,
    force: bool,
) -> std::result::Result<ShardedSnapshotInstallReport, ShardedPitrError> {
    let snapshot_dir = snapshot_dir.as_ref();
    let target_root = target_root.as_ref();
    let manifest = read_sharded_snapshot_manifest(snapshot_dir)?;
    let verify = verify_sharded_snapshot(snapshot_dir)?;
    if !verify.mismatched.is_empty() {
        return Err(ShardedPitrError::new(
            PITR_SNAPSHOT_CORRUPT,
            format!(
                "snapshot {} does not verify: {}",
                snapshot_dir.display(),
                verify.mismatched.join("; ")
            ),
        ));
    }
    fs::create_dir_all(target_root)?;
    let marker = RestoreMarker {
        target_ms: manifest.created_at_ms,
        snapshot_created_at_ms: Some(manifest.created_at_ms),
        started_at_ms: now_ms(),
        updated_at_ms: now_ms(),
        shards_done: Vec::new(),
    };
    write_atomic(
        &target_root.join(SHARDED_RESTORE_MARKER),
        &serde_json::to_vec_pretty(&marker)?,
    )?;

    let mut copied = 0usize;
    let mut skipped = 0usize;
    for catalog in &manifest.catalogs {
        let relative = safe_relative(&catalog.relative).ok_or_else(|| {
            ShardedPitrError::new(
                PITR_SNAPSHOT_CORRUPT,
                format!("unsafe catalog path {}", catalog.relative),
            )
        })?;
        let source = snapshot_dir.join(&relative).join("catalog.json");
        let target = target_root.join(&relative).join("catalog.json");
        install_file(
            &source,
            &target,
            Some(&catalog.sha256),
            force,
            &mut copied,
            &mut skipped,
        )?;
        // Collection-level sidecars travel with the catalog.
        let source_dir = snapshot_dir.join(&relative);
        let target_dir = target_root.join(&relative);
        fs::create_dir_all(&target_dir)?;
        for entry in fs::read_dir(&source_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if name == "catalog.json" || !entry.file_type()?.is_dir() {
                continue;
            }
            let from = entry.path();
            let to = target_dir.join(&name);
            if !name.to_string_lossy().starts_with("shard-") {
                install_tree(&from, &to, force, &mut copied, &mut skipped)?;
            }
        }
    }
    for shard in &manifest.shards {
        let relative = safe_relative(&shard.relative).ok_or_else(|| {
            ShardedPitrError::new(
                PITR_SNAPSHOT_CORRUPT,
                format!("unsafe shard path {}", shard.relative),
            )
        })?;
        let source_dir = snapshot_dir.join(&relative);
        let target_dir = target_root.join(&relative);
        fs::create_dir_all(&target_dir)?;
        install_file(
            &source_dir.join("data.mdb"),
            &target_dir.join("data.mdb"),
            Some(&shard.data_sha256),
            force,
            &mut copied,
            &mut skipped,
        )?;
        for entry in fs::read_dir(&source_dir)? {
            let entry = entry?;
            if entry.file_name() == "data.mdb" {
                continue;
            }
            let from = entry.path();
            let to = target_dir.join(entry.file_name());
            if entry.file_type()?.is_dir() {
                install_tree(&from, &to, force, &mut copied, &mut skipped)?;
            } else if entry.file_type()?.is_file() {
                install_file(&from, &to, None, force, &mut copied, &mut skipped)?;
            }
        }
    }
    fs::remove_file(target_root.join(SHARDED_RESTORE_MARKER))?;
    write_atomic(
        &target_root.join(SHARDED_RESTORE_RECORD),
        &serde_json::to_vec_pretty(&RestoreRecord {
            target_ms: manifest.created_at_ms,
            snapshot_created_at_ms: Some(manifest.created_at_ms),
            completed_at_ms: now_ms(),
            shards: manifest.shards.len(),
            applied: 0,
        })?,
    )?;
    sync_dir(target_root)?;
    Ok(ShardedSnapshotInstallReport {
        target_root: target_root.to_path_buf(),
        catalogs: manifest.catalogs.len(),
        shards: manifest.shards.len(),
        copied_files: copied,
        skipped_files: skipped,
        created_at_ms: manifest.created_at_ms,
    })
}

fn install_tree(
    source: &Path,
    target: &Path,
    force: bool,
    copied: &mut usize,
    skipped: &mut usize,
) -> std::result::Result<(), ShardedPitrError> {
    fs::create_dir_all(target)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let from = entry.path();
        let to = target.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            install_tree(&from, &to, force, copied, skipped)?;
        } else if entry.file_type()?.is_file() {
            install_file(&from, &to, None, force, copied, skipped)?;
        }
    }
    Ok(())
}

fn install_file(
    source: &Path,
    target: &Path,
    expected_sha: Option<&str>,
    force: bool,
    copied: &mut usize,
    skipped: &mut usize,
) -> std::result::Result<(), ShardedPitrError> {
    let source_sha = expected_sha
        .map(str::to_string)
        .map(Ok)
        .unwrap_or_else(|| sha256_file(source).map_err(ShardedPitrError::from))?;
    if target.is_file() {
        let target_sha = sha256_file(target).map_err(ShardedPitrError::from)?;
        if target_sha == source_sha {
            *skipped += 1;
            return Ok(());
        }
        if !force {
            return Err(ShardedPitrError::new(
                PITR_RESTORE_CONFLICT,
                format!(
                    "{} already exists with different content; pass force to replace it",
                    target.display()
                ),
            ));
        }
    }
    copy_file_atomic(source, target).map_err(ShardedPitrError::from)?;
    *copied += 1;
    Ok(())
}

fn default_wal_dir(shard: &ShardLocation, options: &ShardedRestoreOptions) -> PathBuf {
    match &options.wal_root {
        Some(root) => {
            let relative = safe_relative(&shard.relative)
                .unwrap_or_else(|| PathBuf::from(shard.shard.to_string()));
            root.join(relative).join(pitr::WAL_DIR)
        }
        None => shard.path.join(pitr::WAL_DIR),
    }
}

/// Plans a restore without writing anything. Refuses the whole restore when
/// any shard has a WAL gap, a missing history the target needs, a catalog that
/// does not cover the shard, or a target older than the snapshot.
pub fn plan_sharded_restore(
    root: impl AsRef<Path>,
    target_ms: u64,
    options: &ShardedRestoreOptions,
) -> std::result::Result<ShardedRestorePlan, ShardedPitrError> {
    let root = root.as_ref();
    let catalogs = discover_catalogs(root)
        .map_err(|e| ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()))?;
    if catalogs.is_empty() {
        return Err(ShardedPitrError::new(
            PITR_NOT_SHARDED,
            format!("no shard catalog below {}", root.display()),
        ));
    }
    let locations = discover_shards(root)
        .map_err(|e| ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()))?;
    if locations.is_empty() {
        return Err(ShardedPitrError::new(
            PITR_NOT_SHARDED,
            format!("no shard directory below {}", root.display()),
        ));
    }
    let snapshot_created_at_ms = read_restore_snapshot_time(root);
    if let Some(snapshot_ms) = snapshot_created_at_ms {
        if target_ms < snapshot_ms {
            return Err(ShardedPitrError::new(
                PITR_TARGET_BEFORE_SNAPSHOT,
                format!("target {target_ms} is older than the installed snapshot ({snapshot_ms})"),
            ));
        }
    }

    let catalog_meta: std::collections::BTreeMap<PathBuf, (u64, u64)> = catalogs
        .iter()
        .map(|source| {
            (
                source.collection_root.clone(),
                (source.catalog.version, source.catalog.routing_epoch),
            )
        })
        .collect();

    let mut shards = Vec::with_capacity(locations.len());
    let mut total = 0u64;
    let mut any_wal = false;
    for location in &locations {
        let key = location.key();
        if !catalog_meta.contains_key(&location.collection_root) {
            return Err(ShardedPitrError::new(
                PITR_CATALOG_MISMATCH,
                format!(
                    "shard {key} has no catalog at {}",
                    location.collection_root.display()
                ),
            )
            .with_shard(key));
        }
        let store = Store::open_read_only(&location.path).map_err(|e| {
            ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()).with_shard(&key)
        })?;
        let snapshot_head = store.replication_head().map_err(|e| {
            ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()).with_shard(&key)
        })?;
        close_store(store);
        let wal_dir = default_wal_dir(location, options);
        if wal_dir.is_dir() {
            any_wal = true;
        }
        let plan = pitr::plan_replay(&wal_dir, snapshot_head, target_ms).map_err(|e| {
            ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()).with_shard(&key)
        })?;
        if let Some(gap) = plan.gap {
            return Err(ShardedPitrError::new(
                PITR_WAL_GAP,
                format!(
                    "WAL gap in shard {key}: expected sequence {}, found {}",
                    gap.expected, gap.found
                ),
            )
            .with_shard(key)
            .with_gap(gap.expected, gap.found));
        }
        total = total.saturating_add(plan.transactions);
        shards.push(ShardedRestoreShard {
            database: location.database.clone(),
            collection: location.collection.clone(),
            data_collection: location.data_collection.clone(),
            shard: location.shard,
            relative: location.relative.clone(),
            snapshot_head,
            wal_dir,
            first_seq: plan.first_seq,
            last_seq: plan.last_seq,
            transactions: plan.transactions,
            last_created_at_ms: plan.last_created_at_ms,
        });
    }

    let snapshot_only = total == 0;
    if snapshot_only {
        let newer_than_snapshot = snapshot_created_at_ms.is_some_and(|ms| target_ms > ms);
        if newer_than_snapshot && !options.allow_snapshot_only {
            return Err(ShardedPitrError::new(
                PITR_WAL_MISSING,
                format!(
                    "target {target_ms} is newer than the snapshot but no shard has archived WAL; \
                     pass allow_snapshot_only to restore the snapshot as the final state"
                ),
            ));
        }
    } else if !any_wal
        || shards
            .iter()
            .any(|shard| shard.transactions == 0 && !shard.wal_dir.is_dir())
    {
        let missing = shards
            .iter()
            .find(|shard| shard.transactions == 0 && !shard.wal_dir.is_dir())
            .map(ShardedRestoreShard::key)
            .unwrap_or_else(|| "unknown".into());
        return Err(ShardedPitrError::new(
            PITR_WAL_MISSING,
            format!(
                "some shards have archived WAL but shard {missing} has none; \
                 all shards must be at one replay position"
            ),
        )
        .with_shard(missing));
    }

    Ok(ShardedRestorePlan {
        target_ms,
        snapshot_created_at_ms,
        catalogs: catalogs.len(),
        shards,
        transactions: total,
        snapshot_only,
        root: root.to_path_buf(),
    })
}

/// Reads the installed snapshot timestamp from a completed restore record.
/// Returns `None` when the root was not installed by [`install_sharded_snapshot`].
fn read_restore_snapshot_time(root: &Path) -> Option<u64> {
    let bytes = fs::read(root.join(SHARDED_RESTORE_RECORD)).ok()?;
    let record: RestoreRecord = serde_json::from_slice(&bytes).ok()?;
    record.snapshot_created_at_ms
}

/// Returns the in-flight restore marker, if any.
pub fn restore_in_progress(
    root: impl AsRef<Path>,
) -> std::result::Result<Option<RestoreMarker>, ShardedPitrError> {
    let path = root.as_ref().join(SHARDED_RESTORE_MARKER);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(ShardedPitrError::new(
                PITR_RESTORE_INCONSISTENT,
                format!("read {}: {error}", path.display()),
            ))
        }
    };
    let marker: RestoreMarker = serde_json::from_slice(&bytes)?;
    Ok(Some(marker))
}

/// Refuses to serve a root while a replay or snapshot install is unfinished.
pub fn assert_serving_safe(root: impl AsRef<Path>) -> std::result::Result<(), ShardedPitrError> {
    let root = root.as_ref();
    if let Some(marker) = restore_in_progress(root)? {
        return Err(ShardedPitrError::new(
            PITR_RESTORE_IN_PROGRESS,
            format!(
                "{} is mid-restore to {} ({} shards done); resume the replay before serving",
                root.display(),
                marker.target_ms,
                marker.shards_done.len()
            ),
        ));
    }
    if root.join(SHARDED_SNAPSHOT_MARKER).is_file() {
        return Err(ShardedPitrError::new(
            PITR_SNAPSHOT_INCOMPLETE,
            format!(
                "{} contains an incomplete sharded snapshot; finish or discard it before serving",
                root.display()
            ),
        ));
    }
    Ok(())
}

/// Replays every shard of `root` to `target_ms`.
///
/// Preflight happens before the marker is written or any document changes. The
/// marker stays until every shard reports the planned head, so a crash resumes
/// instead of serving a mixed position.
pub fn replay_sharded_to(
    root: impl AsRef<Path>,
    target_ms: u64,
    options: &ShardedRestoreOptions,
) -> std::result::Result<ShardedRestoreReport, ShardedPitrError> {
    let root = root.as_ref();
    let existing = restore_in_progress(root)?;
    let plan = plan_sharded_restore(root, target_ms, options)?;
    let resumed = existing
        .as_ref()
        .is_some_and(|marker| marker.target_ms == target_ms);
    if let Some(marker) = &existing {
        if marker.target_ms != target_ms {
            return Err(ShardedPitrError::new(
                PITR_RESTORE_IN_PROGRESS,
                format!(
                    "{} has an unfinished restore to {}; resume that target before starting {}",
                    root.display(),
                    marker.target_ms,
                    target_ms
                ),
            ));
        }
    }
    if plan.snapshot_only {
        // Nothing to replay. The marker only exists if a prior install/replay
        // was interrupted; clear it after verifying every shard is readable.
        if existing.is_some() {
            verify_restored_positions(&plan)?;
            finish_restore(root, &plan, &[])?;
        }
        return Ok(ShardedRestoreReport {
            target_root: root.to_path_buf(),
            target_ms,
            snapshot_only: true,
            resumed,
            applied: 0,
            shards: report_shards(&plan, &[])?,
        });
    }

    let started_at_ms = existing
        .as_ref()
        .map(|marker| marker.started_at_ms)
        .unwrap_or_else(now_ms);
    let mut marker = RestoreMarker {
        target_ms,
        snapshot_created_at_ms: plan.snapshot_created_at_ms,
        started_at_ms,
        updated_at_ms: now_ms(),
        shards_done: existing
            .as_ref()
            .map(|marker| marker.shards_done.clone())
            .unwrap_or_default(),
    };
    write_atomic(
        &root.join(SHARDED_RESTORE_MARKER),
        &serde_json::to_vec_pretty(&marker)?,
    )?;

    let mut applied = 0usize;
    for shard in &plan.shards {
        let key = shard.key();
        let directory = root.join(safe_relative(&shard.relative).ok_or_else(|| {
            ShardedPitrError::new(PITR_RESTORE_INCONSISTENT, "unsafe shard path")
        })?);
        let store = Store::open(&directory).map_err(|e| {
            ShardedPitrError::new(PITR_RESTORE_INCONSISTENT, e.to_string()).with_shard(&key)
        })?;
        let report = pitr::replay_to(&store, &shard.wal_dir, target_ms).map_err(|e| {
            ShardedPitrError::new(PITR_RESTORE_INCONSISTENT, e.to_string()).with_shard(&key)
        })?;
        applied = applied.saturating_add(report.applied);
        close_store(store);
        if !marker.shards_done.contains(&key) {
            marker.shards_done.push(key.clone());
        }
        marker.updated_at_ms = now_ms();
        write_atomic(
            &root.join(SHARDED_RESTORE_MARKER),
            &serde_json::to_vec_pretty(&marker)?,
        )?;
    }
    verify_restored_positions(&plan)?;
    finish_restore(root, &plan, &plan.shards)?;
    Ok(ShardedRestoreReport {
        target_root: root.to_path_buf(),
        target_ms,
        snapshot_only: false,
        resumed,
        applied,
        shards: report_shards(&plan, &plan.shards)?,
    })
}

fn verify_restored_positions(
    plan: &ShardedRestorePlan,
) -> std::result::Result<(), ShardedPitrError> {
    // Positions are checked per shard. A shard whose head is not the planned
    // last sequence either lost a record or stopped between transactions; both
    // are a mixed position and must never be served.
    for shard in &plan.shards {
        let directory = plan.shard_directory(shard);
        let store = Store::open_read_only(&directory).map_err(|e| {
            ShardedPitrError::new(PITR_RESTORE_INCONSISTENT, e.to_string()).with_shard(shard.key())
        })?;
        let head = store.replication_head().map_err(|e| {
            ShardedPitrError::new(PITR_RESTORE_INCONSISTENT, e.to_string()).with_shard(shard.key())
        })?;
        close_store(store);
        if head != shard.last_seq {
            return Err(ShardedPitrError::new(
                PITR_RESTORE_INCONSISTENT,
                format!(
                    "shard {} stopped at sequence {head}, planned {}",
                    shard.key(),
                    shard.last_seq
                ),
            )
            .with_shard(shard.key())
            .with_gap(shard.last_seq, head));
        }
    }
    Ok(())
}

impl ShardedRestorePlan {
    fn shard_directory(&self, shard: &ShardedRestoreShard) -> PathBuf {
        self.root.join(&shard.relative)
    }
}

fn report_shards(
    plan: &ShardedRestorePlan,
    shards: &[ShardedRestoreShard],
) -> std::result::Result<Vec<ShardedRestoreShardReport>, ShardedPitrError> {
    let mut out = Vec::new();
    for shard in shards {
        let directory = plan.shard_directory(shard);
        let store = Store::open_read_only(&directory).map_err(|e| {
            ShardedPitrError::new(PITR_RESTORE_INCONSISTENT, e.to_string()).with_shard(shard.key())
        })?;
        let (rows, id_checksum) =
            sorted_id_checksum(&store, &shard.data_collection).map_err(|e| {
                ShardedPitrError::new(PITR_RESTORE_INCONSISTENT, e.to_string())
                    .with_shard(shard.key())
            })?;
        close_store(store);
        out.push(ShardedRestoreShardReport {
            database: shard.database.clone(),
            collection: shard.collection.clone(),
            data_collection: shard.data_collection.clone(),
            shard: shard.shard,
            applied: shard.transactions as usize,
            snapshot_head: shard.snapshot_head,
            last_seq: shard.last_seq,
            rows,
            id_checksum,
        });
    }
    Ok(out)
}

fn finish_restore(
    root: &Path,
    plan: &ShardedRestorePlan,
    _shards: &[ShardedRestoreShard],
) -> std::result::Result<(), ShardedPitrError> {
    write_atomic(
        &root.join(SHARDED_RESTORE_RECORD),
        &serde_json::to_vec_pretty(&RestoreRecord {
            target_ms: plan.target_ms,
            snapshot_created_at_ms: plan.snapshot_created_at_ms,
            completed_at_ms: now_ms(),
            shards: plan.shards.len(),
            applied: plan.transactions as usize,
        })?,
    )?;
    let marker = root.join(SHARDED_RESTORE_MARKER);
    match fs::remove_file(&marker) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(ShardedPitrError::new(
                PITR_RESTORE_INCONSISTENT,
                format!("remove {}: {error}", marker.display()),
            ))
        }
    }
    sync_dir(root)?;
    Ok(())
}

/// Captures a snapshot, installs it into `target_root`, and replays every shard
/// to `target_ms`.
pub fn restore_sharded_to(
    snapshot_dir: impl AsRef<Path>,
    target_root: impl AsRef<Path>,
    target_ms: u64,
    force: bool,
    options: &ShardedRestoreOptions,
) -> std::result::Result<ShardedRestoreReport, ShardedPitrError> {
    let snapshot_dir = snapshot_dir.as_ref();
    let target_root = target_root.as_ref();
    let manifest = read_sharded_snapshot_manifest(snapshot_dir)?;
    if target_ms < manifest.created_at_ms {
        return Err(ShardedPitrError::new(
            PITR_TARGET_BEFORE_SNAPSHOT,
            format!(
                "target {target_ms} is older than snapshot {} ({})",
                snapshot_dir.display(),
                manifest.created_at_ms
            ),
        ));
    }
    // A WAL gap must refuse the restore before the snapshot is installed, so
    // the target really is untouched. This is only possible when the caller
    // names the WAL root; with WAL beside the target the install has to land
    // first.
    if let Some(wal_root) = &options.wal_root {
        for shard in &manifest.shards {
            let relative = safe_relative(&shard.relative).ok_or_else(|| {
                ShardedPitrError::new(
                    PITR_SNAPSHOT_CORRUPT,
                    format!("unsafe shard path {}", shard.relative),
                )
            })?;
            let wal_dir = wal_root.join(relative).join(pitr::WAL_DIR);
            if !wal_dir.is_dir() {
                continue;
            }
            let plan = pitr::plan_replay(&wal_dir, shard.head, target_ms).map_err(|e| {
                ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string())
                    .with_shard(ShardedSnapshotManifest::shard_key(shard))
            })?;
            if let Some(gap) = plan.gap {
                return Err(ShardedPitrError::new(
                    PITR_WAL_GAP,
                    format!(
                        "WAL gap in shard {}: expected sequence {}, found {}",
                        ShardedSnapshotManifest::shard_key(shard),
                        gap.expected,
                        gap.found
                    ),
                )
                .with_shard(ShardedSnapshotManifest::shard_key(shard))
                .with_gap(gap.expected, gap.found));
            }
        }
    }
    install_sharded_snapshot(snapshot_dir, target_root, force)?;
    let mut options = options.clone();
    if options.segment_bytes == 0 {
        options.segment_bytes = DEFAULT_SEGMENT_BYTES;
    }
    replay_sharded_to(target_root, target_ms, &options)
}

/// Copies every shard's durable replication log into `<shard>/wal` (or
/// `options.wal_root`) and reports the global byte total.
///
/// This is the offline counterpart of the daemon WAL archiver: it makes a
/// stopped root's history available to [`replay_sharded_to`] and enforces one
/// PITR size budget across all shards of the root instead of multiplying
/// `NONODB_WAL_MAX_BYTES` by the shard count.
pub fn archive_shard_wals(
    root: impl AsRef<Path>,
    options: &ShardedRestoreOptions,
    max_total_bytes: u64,
) -> std::result::Result<ShardedWalArchiveReport, ShardedPitrError> {
    let root = root.as_ref();
    let locations = discover_shards(root)
        .map_err(|e| ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()))?;
    if locations.is_empty() {
        return Err(ShardedPitrError::new(
            PITR_NOT_SHARDED,
            format!("no shard directory below {}", root.display()),
        ));
    }
    let segment_bytes = if options.segment_bytes == 0 {
        DEFAULT_SEGMENT_BYTES
    } else {
        options.segment_bytes
    };
    let mut shards = Vec::new();
    let mut total_bytes = 0u64;
    let mut total_appended = 0usize;
    for location in &locations {
        let key = location.key();
        let wal_dir = default_wal_dir(location, options);
        fs::create_dir_all(&wal_dir)?;
        let store = Store::open_read_only(&location.path).map_err(|e| {
            ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()).with_shard(&key)
        })?;
        let mut writer = WalWriter::open(&wal_dir, segment_bytes).map_err(|e| {
            ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()).with_shard(&key)
        })?;
        let mut appended = 0usize;
        loop {
            let batch = store
                .replication_after(writer.last_seq(), 512)
                .map_err(|e| {
                    ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()).with_shard(&key)
                })?;
            if batch.is_empty() {
                break;
            }
            let len = batch.len();
            match writer.append_batch(&batch) {
                Ok(count) => appended = appended.saturating_add(count),
                Err(error) => {
                    return Err(
                        ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, error.to_string())
                            .with_shard(key),
                    )
                }
            }
            if len < 512 {
                break;
            }
        }
        writer.sync().map_err(|e| {
            ShardedPitrError::new(PITR_SNAPSHOT_CORRUPT, e.to_string()).with_shard(&key)
        })?;
        let last_seq = writer.last_seq();
        drop(writer);
        close_store(store);
        let bytes = pitr::bytes_used(&wal_dir);
        total_bytes = total_bytes.saturating_add(bytes);
        total_appended = total_appended.saturating_add(appended);
        shards.push(ShardedWalShardReport {
            database: location.database.clone(),
            collection: location.collection.clone(),
            shard: location.shard,
            relative: location.relative.clone(),
            wal_dir,
            appended,
            last_seq,
            bytes,
        });
    }
    let full = max_total_bytes > 0 && total_bytes >= max_total_bytes;
    if full {
        let database = shards
            .first()
            .map(|shard| shard.database.clone())
            .unwrap_or_else(|| "default".into());
        return Err(ShardedPitrError::new(
            PITR_WAL_FULL,
            format!(
                "sharded PITR WAL budget {max_total_bytes} bytes reached for database `{database}` \
                 ({} shards, {total_bytes} bytes); writes must stop until snapshots prune segments",
                shards.len()
            ),
        )
        .with_database(database));
    }
    Ok(ShardedWalArchiveReport {
        shards,
        appended: total_appended,
        bytes: total_bytes,
        full,
        budget: max_total_bytes,
    })
}
