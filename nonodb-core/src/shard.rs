//! Phase 1 logical sharding for columnar collections.
//!
//! A logical collection owns independent LMDB environments. Point operations
//! route by `_id`; writes that would touch multiple shards are rejected. This
//! module deliberately exposes sharding in the type so callers can see when a
//! query becomes scatter-gather.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use fs2::FileExt;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::columnar::Settings as ColumnarSettings;
use crate::error::{Error, Result};
use crate::{FindQuery, IndexSpec, Store};

const CATALOG_FILE: &str = "catalog.json";
const CATALOG_LOCK: &str = "CATALOG.lock";
const SHARD_COLLECTION: &str = "docs";
/// Catalog schema written by this build. Schema 1 is the legacy format
/// (absolute shard paths, no lifecycle state, no routing epoch).
pub const CATALOG_SCHEMA: u32 = 2;
/// Catalog schema of `catalog.json` files written before catalog v2.
pub const LEGACY_CATALOG_SCHEMA: u32 = 1;
/// Logical profile of a sharded collection. Sharding is a separate axis from
/// the storage profile (see `docs/sharding-backend-contract.md` §9 D1).
pub const SHARDED_PROFILE: &str = "columnar";
const SHARD_DIR_PREFIX: &str = "shard-";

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

/// Options for creating a logical sharded collection.
#[derive(Debug, Clone)]
pub struct ShardOptions {
    pub shards: usize,
    pub map_size: usize,
    pub settings: ColumnarSettings,
    pub key: ShardKey,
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
    #[serde(default)]
    pub state: CatalogState,
    /// Logical TTL retention; shards must converge to it (contract §2.2 TTL).
    #[serde(default)]
    pub ttl_seconds: Option<u64>,
    #[serde(default)]
    pub ttl_purge_history: bool,
    #[serde(default)]
    pub history_max_versions: Option<usize>,
    /// Set by startup reconciliation when the catalog and the on-disk shard
    /// directories disagree and an operator must intervene.
    #[serde(default)]
    pub repair_required: bool,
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
            "health": self.health,
        })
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
        info.insert("state".into(), json!(self.state.as_str()));
        info.insert("health".into(), self.normalized_health().to_value());
        info
    }

    pub fn is_active(&self) -> bool {
        self.state == CatalogState::Active
    }

    /// Bumps and returns the new catalog version.
    pub fn next_version(&mut self) -> u64 {
        self.version = self.version.saturating_add(1).max(1);
        self.version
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
        Ok(())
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

impl CatalogLock {
    fn acquire(root: &Path) -> Result<Self> {
        std::fs::create_dir_all(root)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join(CATALOG_LOCK))?;
        file.try_lock_exclusive().map_err(|error| {
            Error::Query(format!(
                "catalog `{}` is locked by another writer: {error}",
                root.display()
            ))
        })?;
        Ok(Self { file })
    }
}

impl Drop for CatalogLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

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
    _lock: CatalogLock,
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

#[derive(Debug, Clone, Default, Serialize)]
pub struct ShardedStats {
    pub shards: usize,
    pub rows: u64,
    pub buckets: u64,
    pub data_bytes: u64,
    pub id_bytes: u64,
    pub open_bytes: u64,
    pub sealed_bytes: u64,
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

impl ShardedCollection {
    /// Creates a new logical collection and its empty shards.
    pub fn create(root: impl AsRef<Path>, name: &str, options: ShardOptions) -> Result<Self> {
        if options.shards == 0 {
            return Err(Error::Query(
                "sharded collection needs at least one shard".into(),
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
        let mut shards = Vec::with_capacity(options.shards);
        let mut stores = Vec::with_capacity(options.shards);
        for id in 0..options.shards {
            let path = root.join(format!("{SHARD_DIR_PREFIX}{id:04}"));
            std::fs::create_dir_all(&path)?;
            let store = Store::open_with_map_size(&path, options.map_size)?;
            store.create_columnar_collection(SHARD_COLLECTION, &options.settings)?;
            store.ensure_columnar_count(SHARD_COLLECTION)?;
            shards.push(ShardEntry {
                id,
                path: ShardCatalog::relative_shard_path(&database_root, &path),
                rows: 0,
                state: ShardState::Active,
            });
            stores.push(store);
        }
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
            state: CatalogState::Active,
            ttl_seconds: None,
            ttl_purge_history: false,
            history_max_versions: None,
            repair_required: false,
            shards,
            health: ShardHealth::default(),
        };
        write_catalog(&root, &catalog)?;
        let collections = persistent_collections(&stores, &catalog.collection)?;
        Ok(Self {
            database_root,
            root,
            catalog,
            collections,
            stores,
            _lock: lock,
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
            state: CatalogState::Active,
            ttl_seconds: None,
            ttl_purge_history: false,
            history_max_versions: None,
            repair_required: false,
            shards,
            health: ShardHealth::default(),
        };
        write_catalog(&root, &catalog)?;
        let collections = persistent_collections(&stores, &catalog.collection)?;
        Ok(Self {
            database_root,
            root,
            catalog,
            collections,
            stores,
            _lock: lock,
        })
    }

    /// Opens an existing logical collection.
    pub fn open(root: impl AsRef<Path>, name: &str) -> Result<Self> {
        let database_root = root.as_ref().to_path_buf();
        let root = database_root.join(name);
        let lock = CatalogLock::acquire(&root)?;
        let mut catalog = read_catalog(&root)?;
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
            if store.columnar_settings(&catalog.collection)?.is_none() {
                return Err(Error::Query(format!(
                    "shard {} is not a columnar collection",
                    shard.id
                )));
            }
            store.ensure_columnar_count(&catalog.collection)?;
            stores.push(store);
        }
        let collections = persistent_collections(&stores, &catalog.collection)?;
        Ok(Self {
            database_root,
            root,
            catalog,
            collections,
            stores,
            _lock: lock,
        })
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
        let collection = Self::open(&database_root, name)?;
        let repaired = before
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

    pub fn catalog_version(&self) -> u64 {
        self.catalog.version
    }

    pub fn stats(&self) -> Result<ShardedStats> {
        let mut total = ShardedStats {
            shards: self.stores.len(),
            ..Default::default()
        };
        for store in &self.stores {
            let Some(stats) = store.columnar_stats(&self.catalog.collection)? else {
                continue;
            };
            total.rows = total.rows.saturating_add(stats.rows);
            total.buckets = total.buckets.saturating_add(stats.buckets);
            total.data_bytes = total.data_bytes.saturating_add(stats.data_bytes);
            total.id_bytes = total.id_bytes.saturating_add(stats.id_bytes);
            total.open_bytes = total.open_bytes.saturating_add(stats.open_bytes);
            total.sealed_bytes = total.sealed_bytes.saturating_add(stats.sealed_bytes);
        }
        Ok(total)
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
            ShardKey::Hash => (stable_hash(id) % shards) as usize,
            ShardKey::Suffix => id
                .rsplit_once("-s")
                .and_then(|(_, suffix)| suffix.parse::<usize>().ok())
                .filter(|shard| (*shard as u64) < shards)
                .unwrap_or_else(|| (stable_hash(id) % shards) as usize),
        }
    }

    fn shard_for(&self, id: &str) -> usize {
        self.route_shard(id)
    }

    fn collection(&self, shard: usize) -> Result<&crate::Collection<'static>> {
        Ok(&self.collections[shard])
    }

    pub fn insert_one(&self, mut doc: Value) -> Result<String> {
        let id = ensure_doc_id(&mut doc)?;
        let shard = self.shard_for(&id);
        self.collection(shard)?.insert_one(doc)
    }

    pub fn insert_many(&self, docs: &[Value]) -> Result<Vec<String>> {
        // Reserve the encoded input size before cloning documents into
        // per-shard batches. This keeps a large batch from becoming an
        // unbounded allocation on a constrained host.
        let estimated = docs.iter().try_fold(64u64 * 1024, |total, doc| {
            let bytes = serde_json::to_vec(doc)?.len() as u64;
            Ok::<u64, Error>(total.saturating_add(bytes).saturating_add(256))
        })?;
        let _budget = crate::memory::global().reserve("sharded_insert_many", estimated)?;

        let mut by_shard: BTreeMap<usize, Vec<Value>> = BTreeMap::new();
        for doc in docs {
            let mut doc = doc.clone();
            let id = ensure_doc_id(&mut doc)?;
            by_shard.entry(self.shard_for(&id)).or_default().push(doc);
        }
        let mut out = Vec::with_capacity(docs.len());
        let mut errors = Vec::new();
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(by_shard.len());
            for (shard, rows) in by_shard {
                let store = &self.stores[shard];
                let collection_name = &self.catalog.collection;
                handles.push(scope.spawn(move || -> Result<Vec<String>> {
                    let mut wtxn = store.write_txn()?;
                    let collection = store.collection_in(&mut wtxn, collection_name)?;
                    let ids = collection.insert_many_txn(&mut wtxn, &rows)?;
                    wtxn.commit()?;
                    Ok(ids)
                }));
            }
            for handle in handles {
                match handle.join() {
                    Ok(Ok(ids)) => out.extend(ids),
                    Ok(Err(error)) => errors.push(error),
                    Err(_) => errors.push(Error::Query("shard writer panicked".into())),
                }
            }
        });
        if let Some(error) = errors.into_iter().next() {
            return Err(error);
        }
        Ok(out)
    }

    pub fn find_by_key(&self, id: &str) -> Result<Option<Value>> {
        self.collection(self.shard_for(id))?.find_by_key(id)
    }

    /// Seals open buckets on every shard.
    pub fn seal(&self) -> Result<usize> {
        let mut total = 0usize;
        for store in &self.stores {
            total = total.saturating_add(store.seal_columnar(&self.catalog.collection)?);
        }
        Ok(total)
    }

    /// Compacts every shard serially. The global memory budget in each
    /// compact prevents a multi-shard OOM.
    pub fn compact(&self) -> Result<usize> {
        let mut total = 0usize;
        for store in &self.stores {
            total = total.saturating_add(store.compact_columnar(&self.catalog.collection)?);
        }
        Ok(total)
    }

    pub fn count(&self, filter: &Value) -> Result<usize> {
        let mut total = 0usize;
        for shard in 0..self.stores.len() {
            total = total.saturating_add(self.collection(shard)?.count(filter)?);
        }
        Ok(total)
    }

    /// Creates the same secondary index on every shard.
    ///
    /// The shard definitions are the source of truth. A partially present
    /// index is rejected instead of being silently mixed with a missing one.
    /// If a later shard fails, indexes created by this call are dropped from
    /// the shards that already succeeded on a best-effort basis.
    pub fn create_index(&self, spec: &IndexSpec) -> Result<()> {
        if spec.fields.is_empty() {
            return Err(Error::Query("index requires at least one field".into()));
        }
        let name = if spec.name.is_empty() {
            spec.fields.join("+")
        } else {
            spec.name.clone()
        };
        let mut present = Vec::with_capacity(self.stores.len());
        for shard in 0..self.stores.len() {
            let indexes = self.collection(shard)?.list_indexes()?;
            present.push(indexes.iter().any(|(existing, _)| existing == &name));
        }
        if present.iter().any(|exists| *exists) && !present.iter().all(|exists| *exists) {
            return Err(Error::Query(format!(
                "index `{name}` exists on only some shards; drop it before recreating it"
            )));
        }
        let mut created = Vec::new();
        for (shard, exists) in present.iter().enumerate() {
            if *exists {
                continue;
            }
            match self
                .collection(shard)?
                .create_indexes(std::slice::from_ref(spec))
            {
                Ok(()) => created.push(shard),
                Err(error) => {
                    for rollback in created {
                        if let Ok(collection) = self.collection(rollback) {
                            let _ = collection.drop_index(&name);
                        }
                    }
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// Drops an index from every shard. Returns whether it existed anywhere.
    pub fn drop_index(&self, name: &str) -> Result<bool> {
        let mut dropped = false;
        for shard in 0..self.stores.len() {
            dropped |= self.collection(shard)?.drop_index(name)?;
        }
        Ok(dropped)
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
        if let Some(id) = direct_id(&query.filter) {
            return self.collection(self.shard_for(&id))?.find(query);
        }
        // `skip` is global. Each shard must return a prefix of its own local
        // ordering, never apply the global skip itself. Otherwise the offset
        // would be applied twice: once by every shard and once after the merge.
        let per_shard_limit = query.limit.map(|limit| query.skip.saturating_add(limit));
        if !query.sort.is_empty() {
            let mut local = query.clone();
            local.skip = 0;
            local.limit = per_shard_limit;
            // Each shard has its own LMDB environment and read transaction.
            // Fan out in parallel; the coordinator only merges the bounded
            // per-shard pages.
            let parts = std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(self.collections.len());
                for collection in &self.collections {
                    let query = &local;
                    handles.push(scope.spawn(move || -> Result<Vec<Value>> {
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
            rows.extend(self.collection(shard)?.find(&local)?);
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
        if let Some(id) = direct_id(&query.filter) {
            return self
                .collection(self.shard_for(&id))?
                .find_stream(query, emit);
        }
        if !query.sort.is_empty() || query.hint.is_some() {
            for doc in self.find(query)? {
                emit(doc)?;
            }
            return Ok(());
        }
        let global_limit = query.limit.unwrap_or(usize::MAX);
        let per_shard_limit = query
            .skip
            .saturating_add(global_limit)
            .min(crate::collection::max_find_docs());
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

    /// Progress for every shard-local group sidecar for `spec`.
    pub fn group_sidecar_status(
        &self,
        spec: &Value,
    ) -> Vec<Option<crate::columnar::GroupSidecarStatus>> {
        self.collections
            .iter()
            .map(|collection| crate::columnar::group_sidecar_status(collection.env(), spec))
            .collect()
    }

    pub fn aggregate(&self, pipeline: &[Value]) -> Result<Vec<Value>> {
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
                    return Err(Error::UnsupportedOperation {
                        operation: "aggregate".into(),
                        group: "aggregate".into(),
                        reason: format!("stage `{other}` is not mergeable across shards"),
                        alternatives: vec![
                            "$match, $group, $sort, $skip, $limit are supported".into()
                        ],
                    })
                }
            }
            index += 1;
        }

        if let Some(group) = group {
            if !sort.is_empty() {
                // A sort before the merge would need a global order; sorting
                // the final merged groups is equivalent only when it is after
                // the group. The loop above records it but we apply it after.
            }
            return self.aggregate_grouped(&filter, &group, &sort, skip, limit);
        }

        self.find(&FindQuery {
            filter,
            projection,
            sort,
            skip,
            limit,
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
        let (partial, plans) = build_group_plan(group)?;
        let mut partial_pipeline = Vec::new();
        if filter.as_object().is_some_and(|object| !object.is_empty()) {
            partial_pipeline.push(json!({"$match": filter}));
        }
        partial_pipeline.push(json!({"$group": partial}));

        if std::env::var("NONODB_AGGREGATE_ALLOW_SCAN").ok().as_deref() != Some("1") {
            let mut missing = 0usize;
            let mut status = None;
            for collection in &self.collections {
                let rows = collection.count(&json!({})).unwrap_or(0);
                let min_rows: usize = std::env::var("NONODB_GROUP_SIDECAR_MIN_ROWS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(1_000_000);
                if rows < min_rows {
                    continue;
                }
                if !crate::columnar::group_sidecar_ready(collection.env(), &partial) {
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
                return Err(Error::Query(format!(
                    "group spec not materialized for {missing} shard(s); background build started (first shard {}); retry when `group_sidecar_status` reports ready, or set NONODB_AGGREGATE_ALLOW_SCAN=1 for explicit general fallback",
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
        let Some(id) = direct_id(filter) else {
            return Err(Error::CrossShard(format!(
                "update without exact `_id` touches multiple shards (multi={multi})"
            )));
        };
        self.collection(self.shard_for(&id))?
            .update(filter, update, multi)
    }

    pub fn delete(&self, filter: &Value, multi: bool) -> Result<usize> {
        let Some(id) = direct_id(filter) else {
            return Err(Error::CrossShard(format!(
                "delete without exact `_id` touches multiple shards (multi={multi})"
            )));
        };
        self.collection(self.shard_for(&id))?.delete(filter, multi)
    }
}

/// Returns the document `_id`, assigning the same UUID v4 shape as the
/// single-collection insert path when it is absent.
fn ensure_doc_id(doc: &mut Value) -> Result<String> {
    if let Some(id) = doc.get("_id").and_then(Value::as_str) {
        return Ok(id.to_string());
    }
    if doc.get("_id").is_some() {
        return Err(Error::InvalidId);
    }
    let id = uuid::Uuid::new_v4().to_string();
    doc.as_object_mut()
        .ok_or_else(|| Error::Query("document must be an object".into()))?
        .insert("_id".into(), Value::String(id.clone()));
    Ok(id)
}

fn direct_id(filter: &Value) -> Option<String> {
    let object = filter.as_object()?;
    if object.len() != 1 {
        return None;
    }
    object.get("_id")?.as_str().map(str::to_string)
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
    Avg { sum: String, count: String },
}

#[derive(Debug, Clone)]
struct GroupPlan {
    field: String,
    merge: GroupMerge,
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
                partial.insert(count.clone(), json!({"$sum": 1}));
                GroupMerge::Avg { sum, count }
            }
            other => {
                return Err(Error::UnsupportedOperation {
                    operation: "aggregate".into(),
                    group: "aggregate".into(),
                    reason: format!("$group accumulator `{other}` is not mergeable"),
                    alternatives: vec!["$sum, $count, $min, $max, $avg".into()],
                })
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
    value.and_then(Value::as_f64).unwrap_or(0.0)
}

fn compare_json(left: &Value, right: &Value) -> std::cmp::Ordering {
    match (left, right) {
        (Value::Number(a), Value::Number(b)) => a
            .as_f64()
            .partial_cmp(&b.as_f64())
            .unwrap_or(std::cmp::Ordering::Equal),
        (Value::String(a), Value::String(b)) => a.cmp(b),
        (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
        (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
        (Value::Null, _) => std::cmp::Ordering::Less,
        (_, Value::Null) => std::cmp::Ordering::Greater,
        _ => left.to_string().cmp(&right.to_string()),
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
            GroupMerge::Sum | GroupMerge::Count => {
                let total = number(object.get(&plan.field)) + number(incoming.get(&plan.field));
                object.insert(plan.field.clone(), json!(total));
            }
            GroupMerge::Min => {
                if let Some(value) = incoming.get(&plan.field) {
                    if object
                        .get(&plan.field)
                        .is_none_or(|current| compare_json(value, current).is_lt())
                    {
                        object.insert(plan.field.clone(), value.clone());
                    }
                }
            }
            GroupMerge::Max => {
                if let Some(value) = incoming.get(&plan.field) {
                    if object
                        .get(&plan.field)
                        .is_none_or(|current| compare_json(value, current).is_gt())
                    {
                        object.insert(plan.field.clone(), value.clone());
                    }
                }
            }
            GroupMerge::Avg { sum, count } => {
                let sum_value = number(object.get(sum)) + number(incoming.get(sum));
                let count_value = number(object.get(count)) + number(incoming.get(count));
                object.insert(sum.clone(), json!(sum_value));
                object.insert(count.clone(), json!(count_value));
            }
        }
    }
    Ok(())
}

fn finalize_group_row(row: &mut Value, plans: &[GroupPlan]) -> Result<()> {
    let object = row
        .as_object_mut()
        .ok_or_else(|| Error::Query("group result must be an object".into()))?;
    for plan in plans {
        if let GroupMerge::Avg { sum, count } = &plan.merge {
            let denominator = number(object.get(count));
            let value = if denominator == 0.0 {
                Value::Null
            } else {
                json!(number(object.get(sum)) / denominator)
            };
            object.insert(plan.field.clone(), value);
            object.remove(sum);
            object.remove(count);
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

/// Persists the catalog atomically and durably: write to `catalog.json.tmp`,
/// fsync the file, rename, then fsync the parent directory.
pub fn write_catalog(root: &Path, catalog: &ShardCatalog) -> Result<()> {
    let path = root.join(CATALOG_FILE);
    let temporary = root.join(format!("{CATALOG_FILE}.tmp"));
    let bytes = serde_json::to_vec_pretty(catalog)?;
    {
        let mut file = std::fs::File::create(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    std::fs::rename(&temporary, path)?;
    sync_dir(root)?;
    Ok(())
}

/// Persists the catalog after bumping its version. Returns the new version.
pub fn publish_catalog(root: &Path, catalog: &mut ShardCatalog) -> Result<u64> {
    let version = catalog.next_version();
    write_catalog(root, catalog)?;
    Ok(version)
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
        let root = tempfile::tempdir().unwrap();
        let docs = ShardedCollection::create(root.path(), "docs", options(1)).unwrap();
        let encoded = serde_json::to_vec(docs.catalog()).unwrap();
        let decoded: ShardCatalog = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded.version, docs.catalog_version());
        assert_eq!(decoded.schema, CATALOG_SCHEMA);
        assert_eq!(decoded.shards.len(), 1);
    }
}
