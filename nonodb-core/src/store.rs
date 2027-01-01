//! Opening LMDB and managing collections.

use std::cell::Cell;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::Duration;

use heed::types::Bytes;
use heed::{Database, Env, EnvFlags, EnvOpenOptions, RoTxn, RwTxn};
use serde::Serialize;
use serde_json::Value;

use crate::collection::Collection;
use crate::error::{Error, Result};
use crate::events::EventConfig;
use crate::graph;
use crate::history::{self, DEFAULT_HISTORY_MAX_VERSIONS, HISTORY_DB};
use crate::replication::{
    ReplicationChange, ReplicationOp, ReplicationTxn, REPLICATION_DB, REPLICATION_SEQ_KEY,
};
use crate::shard::{CatalogInfo, CatalogState, ShardCatalog};
use crate::streams::{ResetTo, StartAt, StreamDef, StreamGroup, StreamLease};
use crate::subscriptions::{self, Subscription};
use crate::ttl::{self, TTL_DB};
use crate::vault::CollectionProfile;

/// How commits reach stable storage.
///
/// LMDB sync flags are environment-wide, so this has to be decided when the
/// environment is opened:
///
/// * [`SyncPolicy::PerCommit`] - default. The environment is opened with
///   `NO_META_SYNC`; a commit still syncs data pages, and `Durability::Full`
///   adds an explicit `force_sync`. `relaxed` therefore measures close to
///   `full`: only the meta page is skipped.
/// * [`SyncPolicy::Interval`] - `NONODB_SYNC_INTERVAL_MS=N`. The environment is
///   opened with `NO_SYNC` and a background syncer calls `force_sync` every `N`
///   milliseconds. `Durability::Full` stays durable because it still syncs per
///   commit; `relaxed` writes now cost a memory copy, at the price of losing up
///   to `N` milliseconds of `relaxed` writes on a crash.
/// * [`SyncPolicy::Unsafe`] - `NONODB_ALLOW_UNSAFE_WRITES=1` without an
///   interval. Nothing is synced unless a write asks for `Durability::Full`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncPolicy {
    PerCommit,
    Interval,
    Unsafe,
}

/// Decides the environment sync policy from the two opt-in flags.
///
/// `unsafe_writes` wins: an operator who allowed crash loss explicitly should
/// not silently get interval syncing on top.
pub fn sync_policy(unsafe_writes: bool, sync_interval_ms: u64) -> SyncPolicy {
    if unsafe_writes {
        SyncPolicy::Unsafe
    } else if sync_interval_ms > 0 {
        SyncPolicy::Interval
    } else {
        SyncPolicy::PerCommit
    }
}

/// `NONODB_SYNC_INTERVAL_MS`, `0` meaning "no interval syncing".
pub fn sync_interval_ms() -> u64 {
    env_u64("NONODB_SYNC_INTERVAL_MS")
}

fn env_u64(name: &str) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

fn env_flag(name: &str) -> bool {
    std::env::var(name)
        .ok()
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"))
}

/// Maximum database file size. This is mmap address space - **not**
/// a disk or RAM reservation. The file grows on demand up to this limit.
pub const MAP_SIZE: usize = 1024 * 1024 * 1024; // 1 GiB

/// Map size from `NONODB_MAP_SIZE` (e.g. `4GiB`, `2048MiB`, bytes).
/// `map_size` is only an address-space reservation - not disk or RAM.
fn configured_map_size() -> usize {
    std::env::var("NONODB_MAP_SIZE")
        .ok()
        .and_then(|raw| parse_size(&raw))
        .filter(|&n| n >= PAGE_SIZE)
        .unwrap_or(MAP_SIZE)
}

/// Parses sizes such as `4GiB`, `2048MiB`, `1GB`, or a raw byte count.
pub fn parse_size(raw: &str) -> Option<usize> {
    let s = raw.trim().to_ascii_lowercase();
    const UNITS: [(&str, u64); 6] = [
        ("gib", 1 << 30),
        ("gb", 1_000_000_000),
        ("mib", 1 << 20),
        ("mb", 1_000_000),
        ("kib", 1 << 10),
        ("kb", 1_000),
    ];
    for (suffix, mult) in UNITS {
        if let Some(num) = s.strip_suffix(suffix) {
            let value: f64 = num.trim().parse().ok()?;
            let bytes = value * mult as f64;
            return (bytes >= 1.0 && bytes <= usize::MAX as f64).then_some(bytes as usize);
        }
    }
    s.parse().ok()
}
/// Default LMDB page size (4 KiB).
pub const PAGE_SIZE: usize = 4096;
/// Maximum number of LMDB sub-databases (collections + meta + index slots).
///
/// Dropped index/search resources return their reusable slot to the pool, so
/// normal create/drop cycles do not consume new slots. The higher ceiling also
/// leaves room for databases created by older releases before slot reuse.
pub const MAX_DBS: u32 = 1024;
/// Metadata sub-database name.
pub const META_DB: &str = "meta";
/// Internal cluster control-plane collection. Hidden from normal collection
/// listings and backup exclusions; replicated like ordinary documents.
pub const CONTROL_DB: &str = "__nonodb_control";
const DEFAULT_SUBSCRIPTION_LEASE_SECONDS: u64 = 600;
/// Data format version (for future migrations).
pub const SCHEMA_VERSION: u32 = 1;
/// Soft document size limit (serialized JSON).
/// LMDB technically supports larger values (overflow pages), but a large
/// document means an expensive update (the whole value is rewritten).
pub const MAX_DOCUMENT_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Serialize)]
pub struct CollectionSpace {
    pub collection: String,
    pub records: u64,
    pub data_bytes: u64,
    pub index_bytes: u64,
    pub indexes: u64,
    pub history_bytes: u64,
    pub ttl_bytes: u64,
    pub id_bytes: u64,
    pub logical_bytes: u64,
    pub physical_bytes: u64,
    pub total_bytes: u64,
    /// Bytes of adaptive raw sidecars (`KEY_RAW_DOC`) for columnar collections.
    pub raw_bytes: u64,
    /// Number of adaptive raw sidecars (`KEY_RAW_DOC`).
    pub raw_rows: u64,
    pub requests_last_minute: u64,
    pub avg_requests_per_second: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DatabaseSpace {
    pub map_size: u64,
    pub used_bytes: u64,
    pub free_bytes: u64,
    pub page_size: u64,
    pub total_records: u64,
    pub collection_bytes: u64,
    pub collections: Vec<CollectionSpace>,
}

/// Serializes transaction entry with an exclusive resize request.
///
/// A resize may only run while no LMDB transaction is active. New transactions
/// are blocked as soon as a resize is queued, so a stream of readers cannot
/// starve the resize.
#[derive(Default)]
pub(crate) struct TxnGate {
    inner: Mutex<TxnGateState>,
    cv: Condvar,
}

#[derive(Default)]
struct TxnGateState {
    active: usize,
    resize_queued: bool,
    resizing: bool,
}

pub(crate) struct TxnGuard<'a> {
    gate: &'a TxnGate,
}

impl Drop for TxnGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.inner.lock().unwrap_or_else(|e| e.into_inner());
        state.active = state.active.saturating_sub(1);
        if state.active == 0 {
            self.gate.cv.notify_all();
        }
    }
}

struct ResizeGuard<'a> {
    gate: &'a TxnGate,
}

impl Drop for ResizeGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.inner.lock().unwrap_or_else(|e| e.into_inner());
        state.resizing = false;
        self.gate.cv.notify_all();
    }
}

impl TxnGate {
    pub(crate) fn enter(&self) -> TxnGuard<'_> {
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        while state.resizing || state.resize_queued {
            state = self.cv.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        state.active += 1;
        TxnGuard { gate: self }
    }

    fn enter_resize(&self) -> ResizeGuard<'_> {
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        state.resize_queued = true;
        while state.active > 0 || state.resizing {
            state = self.cv.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        state.resize_queued = false;
        state.resizing = true;
        ResizeGuard { gate: self }
    }
}

/// A read transaction that also holds a transaction gate.
///
/// It dereferences to [`heed::RoTxn`], so existing collection methods accept it
/// unchanged. Keeping the guard alive guarantees that an online map resize
/// cannot run while the transaction is active.
pub struct ReadTxn<'a> {
    txn: RoTxn<'a>,
    _guard: TxnGuard<'a>,
}

impl<'a> ReadTxn<'a> {
    pub(crate) fn new(txn: RoTxn<'a>, guard: TxnGuard<'a>) -> Self {
        Self { txn, _guard: guard }
    }

    /// Commits (releases) the read transaction.
    pub fn commit(self) -> heed::Result<()> {
        self.txn.commit()
    }
}

impl<'a> Deref for ReadTxn<'a> {
    type Target = RoTxn<'a>;

    fn deref(&self) -> &Self::Target {
        &self.txn
    }
}

/// A write transaction that also holds a transaction gate.
pub struct WriteTxn<'a> {
    txn: RwTxn<'a>,
    _guard: TxnGuard<'a>,
    env: &'a Env,
    sync_on_commit: bool,
    /// Set when this commit leaves syncing to an interval thread; the commit
    /// then records one pending write on the owning store.
    unsynced: Option<&'a AtomicU64>,
    /// Write generation to bump again once the commit is durable. Readers that
    /// took a snapshot before this commit must not cache their result under the
    /// generation that was current when the write *started*.
    generation: Option<&'a AtomicU64>,
}

impl<'a> WriteTxn<'a> {
    pub(crate) fn new(
        txn: RwTxn<'a>,
        guard: TxnGuard<'a>,
        env: &'a Env,
        sync_on_commit: bool,
        unsynced: Option<&'a AtomicU64>,
        generation: Option<&'a AtomicU64>,
    ) -> Self {
        Self {
            txn,
            _guard: guard,
            env,
            sync_on_commit,
            unsynced,
            generation,
        }
    }

    /// Commits the transaction, optionally forcing an `fsync`.
    pub fn commit(self) -> heed::Result<()> {
        let Self {
            txn,
            _guard,
            env,
            sync_on_commit,
            unsynced,
            generation,
        } = self;
        txn.commit()?;
        if let Some(generation) = generation {
            generation.fetch_add(1, Ordering::AcqRel);
        }
        if sync_on_commit {
            env.force_sync()?;
        } else if let Some(pending) = unsynced {
            pending.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Commits without forcing `fsync`; the caller decides when to sync.
    pub fn commit_unsynced(self) -> heed::Result<()> {
        let Self {
            txn, generation, ..
        } = self;
        txn.commit()?;
        if let Some(generation) = generation {
            generation.fetch_add(1, Ordering::AcqRel);
        }
        Ok(())
    }

    /// Aborts the transaction and releases the gate.
    pub fn abort(self) {
        self.txn.abort()
    }
}

impl<'a> Deref for WriteTxn<'a> {
    type Target = RwTxn<'a>;

    fn deref(&self) -> &Self::Target {
        &self.txn
    }
}

impl DerefMut for WriteTxn<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.txn
    }
}

/// Result of an offline compaction pass.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct CompactReport {
    pub before_bytes: u64,
    pub after_bytes: u64,
}

/// Marker left by the daemon when time-series deletions cross the threshold.
///
/// It is removed only after a verified compaction has been durably swapped in.
/// `Store::open` refuses to initialize a brand-new empty database when the
/// marker exists without `data.mdb`, so a lost `data.mdb` cannot silently turn
/// into an empty database.
pub const COMPACT_REQUEST_FILE: &str = ".timeseries-compact-requested";
/// Previous `data.mdb` kept until the replacement is durably installed.
pub const COMPACT_BACKUP_FILE: &str = "data.mdb.before-compact";
/// Verified compacted copy staged next to the live file.
pub const COMPACT_STAGING_FILE: &str = "data.mdb.compacting";
/// Persistent flock file serializing offline compactions of one directory.
///
/// Compaction and recovery take it exclusively; an open `Store` keeps it
/// shared for the lifetime of the environment, so a live daemon is protected
/// from a file swap by `nonodb-cli compact` or startup recovery.
pub const COMPACT_LOCK_FILE: &str = ".compact.lock";

/// Prefix of the temporary files used to atomically replace the request marker.
pub const COMPACT_REQUEST_TMP_PREFIX: &str = ".timeseries-compact-requested.tmp.";

const LMDB_MAGIC: u32 = 0xBEEFC0DE;
const LMDB_DATA_VERSION: u32 = 1;
const LMDB_PAGE_META: u16 = 0x08;
const LMDB_PAGE_HDR_MIN: usize = 16;

/// True when the directory contains a database file or compaction artifacts
/// that need to be considered during startup discovery/recovery.
pub fn has_database_artifacts(data: &Path) -> bool {
    // A stale marker temporary file alone is not evidence of a database; it is
    // removed on the next marker write/recovery and must not create a known
    // (possibly empty) database during discovery.
    [
        "data.mdb",
        COMPACT_BACKUP_FILE,
        COMPACT_STAGING_FILE,
        COMPACT_REQUEST_FILE,
    ]
    .iter()
    .any(|name| data.join(name).is_file())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LmdbFingerprint {
    meta_entries: u64,
    meta_hash: u32,
    main_entries: u64,
    databases: Vec<(String, u64)>,
}

fn meta_layout() -> (usize, usize, usize, usize, usize) {
    // LMDB stores `pgno_t`, `mdb_size_t` and pointers as `size_t`/usize and
    // uses the host byte order. Derive the MDB_meta offsets from the pointer
    // width instead of hardcoding a 64-bit layout.
    let ptr = std::mem::size_of::<usize>();
    let page_hdr = ptr + 8;
    let meta = page_hdr;
    let dbs = meta + 8 + 2 * ptr;
    let db_size = 8 + 5 * ptr;
    let last_pg = dbs + 2 * db_size;
    let txnid = last_pg + ptr;
    (page_hdr, meta, dbs, last_pg, txnid)
}

fn read_ne_u16(bytes: &[u8], offset: usize) -> Option<u16> {
    let slice = bytes.get(offset..offset + 2)?;
    Some(u16::from_ne_bytes([slice[0], slice[1]]))
}

fn read_ne_u32(bytes: &[u8], offset: usize) -> Option<u32> {
    let slice = bytes.get(offset..offset + 4)?;
    Some(u32::from_ne_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_ne_u64(bytes: &[u8], offset: usize) -> Option<u64> {
    let slice = bytes.get(offset..offset + 8)?;
    let mut value = [0u8; 8];
    value.copy_from_slice(slice);
    Some(u64::from_ne_bytes(value))
}

fn read_ne_usize(bytes: &[u8], offset: usize) -> Option<u64> {
    let ptr = std::mem::size_of::<usize>();
    if ptr == 8 {
        read_ne_u64(bytes, offset)
    } else {
        read_ne_u32(bytes, offset).map(u64::from)
    }
}

struct ParsedMetaPage {
    page_size: u64,
    last_pg: u64,
    txnid: u64,
    free_root: u64,
    main_root: u64,
}

fn parse_meta_page(page: &[u8]) -> std::result::Result<ParsedMetaPage, String> {
    let ptr = std::mem::size_of::<usize>();
    let (page_hdr, _meta, dbs, last_pg_off, txnid_off) = meta_layout();
    if page.len() < txnid_off + ptr {
        return Err("LMDB meta page is truncated".into());
    }
    let flags = read_ne_u16(page, ptr + 2).ok_or_else(|| "missing page flags".to_string())?;
    if flags & LMDB_PAGE_META == 0 {
        return Err(format!("page is not an LMDB meta page (flags=0x{flags:x})"));
    }
    let magic = read_ne_u32(page, page_hdr).ok_or_else(|| "missing magic".to_string())?;
    if magic != LMDB_MAGIC {
        return Err(format!("invalid LMDB magic 0x{magic:08x}"));
    }
    let version = read_ne_u32(page, page_hdr + 4).ok_or_else(|| "missing version".to_string())?;
    if version != LMDB_DATA_VERSION {
        return Err(format!("unsupported LMDB data version {version}"));
    }
    let page_size = read_ne_u32(page, dbs).ok_or_else(|| "missing page size".to_string())? as u64;
    if !(4096..=65536).contains(&page_size) || !page_size.is_power_of_two() {
        return Err(format!("invalid LMDB page size {page_size}"));
    }
    let db_size = 8 + 5 * ptr;
    let root_off = 8 + 4 * ptr;
    let free_root =
        read_ne_usize(page, dbs + root_off).ok_or_else(|| "missing free db root".to_string())?;
    let main_root = read_ne_usize(page, dbs + db_size + root_off)
        .ok_or_else(|| "missing main db root".to_string())?;
    let last_pg =
        read_ne_usize(page, last_pg_off).ok_or_else(|| "missing last page number".to_string())?;
    let txnid = read_ne_usize(page, txnid_off).ok_or_else(|| "missing txnid".to_string())?;
    Ok(ParsedMetaPage {
        page_size,
        last_pg,
        txnid,
        free_root,
        main_root,
    })
}

/// Validates the LMDB meta headers and that the file is long enough for every
/// page its meta page claims to contain.
///
/// This catches empty/truncated files before LMDB can mistake them for a fresh
/// environment (`mdb_env_read_header` returns `ENOENT` for a zero-byte file),
/// and before any traversal can touch pages beyond EOF (which would SIGBUS on a
/// read-only mmap).
fn validate_lmdb_header(path: &Path) -> Result<u64> {
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();
    if file_len == 0 {
        return Err(Error::Query(format!(
            "{} is empty or too short to be an LMDB file (0 bytes); if this database was never initialized, removing the empty data.mdb is safe",
            path.display()
        )));
    }
    if file_len < LMDB_PAGE_HDR_MIN as u64 {
        return Err(Error::Query(format!(
            "{} is empty or too short to be an LMDB file ({file_len} bytes)",
            path.display()
        )));
    }
    let mut page0 = [0u8; 4096];
    let read = file.read(&mut page0)?;
    if read < LMDB_PAGE_HDR_MIN {
        return Err(Error::Query(format!(
            "{} is too short to contain an LMDB meta page",
            path.display()
        )));
    }
    let meta0 = parse_meta_page(&page0[..read])
        .map_err(|reason| Error::Query(format!("{}: {reason}", path.display())))?;
    let page_size = meta0.page_size;
    if file_len < page_size * 2 {
        return Err(Error::Query(format!(
            "{} is truncated: {file_len} bytes for two {page_size}-byte meta pages",
            path.display()
        )));
    }
    let mut page1 = vec![0u8; (meta_layout().4 + std::mem::size_of::<usize>()).max(512)];
    file.seek(SeekFrom::Start(page_size))?;
    file.read_exact(&mut page1)?;
    let meta1 = parse_meta_page(&page1)
        .map_err(|reason| Error::Query(format!("{} second meta page: {reason}", path.display())))?;
    if meta1.page_size != page_size {
        return Err(Error::Query(format!(
            "{} meta pages disagree on page size ({} vs {})",
            path.display(),
            meta0.page_size,
            meta1.page_size
        )));
    }
    let meta = if meta1.txnid > meta0.txnid {
        meta1
    } else {
        meta0
    };
    let invalid_pgno = usize::MAX as u64;
    if meta.last_pg < 1 {
        return Err(Error::Query(format!(
            "{} meta page has invalid last page {}",
            path.display(),
            meta.last_pg
        )));
    }
    // `mm_last_pg` is the highest page number ever allocated, not the file
    // length: a page allocated and freed before it was written stays in the
    // freeDB and the file can end before it (lmdb.h: "Actually the file may be
    // shorter if the freeDB lists the final pages."). Requiring
    // `file_len >= (last_pg + 1) * page_size` therefore rejects valid databases
    // after compaction or bucket sealing; only the pages the header points at
    // must be inside the file, or the first traversal would touch an unmapped
    // page beyond EOF.
    let file_pages = file_len / page_size;
    for (label, root) in [("free", meta.free_root), ("main", meta.main_root)] {
        if root == invalid_pgno {
            continue;
        }
        if root > meta.last_pg {
            return Err(Error::Query(format!(
                "{} {label} db root {root} is beyond last page {}",
                path.display(),
                meta.last_pg
            )));
        }
        if root >= file_pages {
            return Err(Error::Query(format!(
                "{} is truncated: {label} db root page {root} is beyond the {file_pages} pages present in the {file_len}-byte file",
                path.display()
            )));
        }
    }
    Ok(file_len)
}

fn database_fingerprint(
    env: &Env,
    rtxn: &RoTxn<'_>,
    require_schema: bool,
) -> Result<LmdbFingerprint> {
    let meta = env
        .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))?
        .ok_or_else(|| Error::Query("meta database missing in LMDB file".into()))?;
    if require_schema {
        let schema_version = meta
            .get(rtxn, b"schema_version")?
            .and_then(|raw| std::str::from_utf8(raw).ok()?.parse::<u32>().ok())
            .ok_or_else(|| Error::Query("missing or invalid schema_version".into()))?;
        if schema_version > SCHEMA_VERSION {
            return Err(Error::Query(format!(
                "database schema version {schema_version} is newer than supported {SCHEMA_VERSION}"
            )));
        }
    }
    let meta_entries = meta.stat(rtxn)?.entries as u64;
    let mut hasher = crc32fast::Hasher::new();
    for item in meta.iter(rtxn)? {
        let (key, value) = item?;
        hasher.update(&(key.len() as u64).to_ne_bytes());
        hasher.update(key);
        hasher.update(&(value.len() as u64).to_ne_bytes());
        hasher.update(value);
    }
    let main = env
        .open_database::<Bytes, Bytes>(rtxn, None)?
        .ok_or_else(|| Error::Query("main database missing in LMDB file".into()))?;
    let main_entries = main.stat(rtxn)?.entries as u64;
    let mut databases = Vec::new();
    for item in main.iter(rtxn)? {
        let (key, _) = item?;
        let name = std::str::from_utf8(key).map_err(|_| {
            Error::Query(format!(
                "LMDB named database key is not valid UTF-8: {key:?}"
            ))
        })?;
        let db = env
            .open_database::<Bytes, Bytes>(rtxn, Some(name))?
            .ok_or_else(|| Error::Query(format!("named database `{name}` is missing")))?;
        let entries = db.stat(rtxn)?.entries as u64;
        databases.push((name.to_string(), entries));
    }
    databases.sort();
    Ok(LmdbFingerprint {
        meta_entries,
        meta_hash: hasher.finalize(),
        main_entries,
        databases,
    })
}

fn close_env(env: Env) {
    env.prepare_for_closing().wait();
}

fn open_single_file_read_only(path: &Path) -> Result<Env> {
    let env = unsafe {
        EnvOpenOptions::new()
            .flags(EnvFlags::READ_ONLY | EnvFlags::NO_LOCK | EnvFlags::NO_SUB_DIR)
            .max_dbs(MAX_DBS)
            .open(path)
            .map_err(|e| Error::Query(format!("open {}: {e}", path.display())))?
    };
    Ok(env)
}

/// Checks that a single LMDB file (backup or staged copy) has valid headers and
/// an openable, non-empty structure. Used before promoting an interrupted copy.
fn verify_lmdb_standalone(path: &Path) -> Result<LmdbFingerprint> {
    validate_lmdb_header(path)?;
    let env = open_single_file_read_only(path)?;
    let result = (|| -> Result<LmdbFingerprint> {
        let rtxn = env.read_txn()?;
        let fingerprint = database_fingerprint(&env, &rtxn, false)?;
        rtxn.commit()?;
        Ok(fingerprint)
    })();
    close_env(env);
    result
}

fn verify_compacted_copy(source_env: &Env, source: &Path, tmp: &Path) -> Result<()> {
    let source_fp = {
        let rtxn = source_env.read_txn()?;
        let fingerprint = database_fingerprint(source_env, &rtxn, true)?;
        rtxn.commit()?;
        fingerprint
    };
    validate_lmdb_header(tmp)?;
    let tmp_env = open_single_file_read_only(tmp)?;
    let tmp_fp = (|| -> Result<LmdbFingerprint> {
        let rtxn = tmp_env.read_txn()?;
        let fingerprint = database_fingerprint(&tmp_env, &rtxn, true)?;
        rtxn.commit()?;
        Ok(fingerprint)
    })();
    close_env(tmp_env);
    let tmp_fp = tmp_fp?;
    if tmp_fp != source_fp {
        return Err(Error::Query(format!(
            "compacted copy {} failed verification against {}: source meta={} dbs={} vs copy meta={} dbs={}",
            tmp.display(),
            source.display(),
            source_fp.meta_entries,
            source_fp.databases.len(),
            tmp_fp.meta_entries,
            tmp_fp.databases.len(),
        )));
    }
    Ok(())
}

fn sync_dir(data: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        let dir = File::open(data)?;
        dir.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = data;
    }
    Ok(())
}

fn open_compaction_lock_file(data: &Path) -> Result<(File, std::path::PathBuf)> {
    let path = data.join(COMPACT_LOCK_FILE);
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&path)?;
    Ok((file, path))
}

/// Windows `LockFileEx` reports a conflicting byte-range lock as
/// `ERROR_LOCK_VIOLATION` instead of `ErrorKind::WouldBlock`.
const WINDOWS_ERROR_LOCK_VIOLATION: i32 = 33;

/// Recognizes a lock conflict on every supported platform so callers can map
/// it to [`Error::CompactionLockBusy`] instead of a generic I/O error.
fn is_lock_busy(error: &std::io::Error) -> bool {
    error.kind() == std::io::ErrorKind::WouldBlock
        || error.raw_os_error() == Some(WINDOWS_ERROR_LOCK_VIOLATION)
}

struct CompactionLock {
    file: File,
}

impl CompactionLock {
    fn acquire(data: &Path) -> Result<Self> {
        let (file, path) = open_compaction_lock_file(data)?;
        match fs2::FileExt::try_lock_exclusive(&file) {
            Ok(()) => Ok(Self { file }),
            Err(error) if is_lock_busy(&error) => Err(Error::CompactionLockBusy {
                path: data.display().to_string(),
                reason: format!(
                    "another compaction is already running or the database is open (lock {} is held)",
                    path.display()
                ),
            }),
            Err(error) => Err(error.into()),
        }
    }
}

impl Drop for CompactionLock {
    fn drop(&mut self) {
        let _ = fs2::FileExt::unlock(&self.file);
    }
}

fn shared_lock_key(data: &Path) -> PathBuf {
    std::fs::canonicalize(data).unwrap_or_else(|_| data.to_path_buf())
}

fn shared_store_locks() -> &'static Mutex<HashMap<PathBuf, Weak<SharedStoreLockInner>>> {
    static LOCKS: OnceLock<Mutex<HashMap<PathBuf, Weak<SharedStoreLockInner>>>> = OnceLock::new();
    LOCKS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Shared lock held by an open `Store` for its lifetime.
///
/// It lets compactions/recovery detect a live environment instead of swapping
/// the file underneath an open LMDB mapping (which would leave the process
/// writing to an unlinked inode).
///
/// Handles for the same directory in one process share a single OS lock through
/// a process-local registry. A second OS shared lock on the same file fails on
/// Windows with `ERROR_LOCK_VIOLATION`, so in-process re-opens clone the
/// existing OS lock instead of acquiring another one. The OS lock is released
/// only when the last handle is dropped.
#[derive(Clone)]
struct SharedStoreLock {
    _inner: Arc<SharedStoreLockInner>,
}

struct SharedStoreLockInner {
    file: File,
    registry_key: PathBuf,
}

impl Drop for SharedStoreLockInner {
    fn drop(&mut self) {
        let mut registry = shared_store_locks()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let is_registered = registry
            .get(&self.registry_key)
            .is_some_and(|weak| std::ptr::eq(weak.as_ptr(), self as *const Self));
        if is_registered {
            registry.remove(&self.registry_key);
        }
        let _ = fs2::FileExt::unlock(&self.file);
    }
}

impl SharedStoreLock {
    fn acquire(data: &Path) -> Result<Self> {
        let key = shared_lock_key(data);
        let mut registry = shared_store_locks()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = registry.get(&key).and_then(Weak::upgrade) {
            return Ok(Self { _inner: existing });
        }
        let (file, path) = open_compaction_lock_file(data)?;
        Self::lock_registered(file, data, &path, key, &mut registry)
    }

    fn lock_registered(
        file: File,
        data: &Path,
        path: &Path,
        key: PathBuf,
        registry: &mut HashMap<PathBuf, Weak<SharedStoreLockInner>>,
    ) -> Result<Self> {
        match fs2::FileExt::try_lock_shared(&file) {
            Ok(()) => {
                let inner = Arc::new(SharedStoreLockInner {
                    file,
                    registry_key: key.clone(),
                });
                registry.insert(key, Arc::downgrade(&inner));
                Ok(Self { _inner: inner })
            }
            Err(error) if is_lock_busy(&error) => Err(Error::CompactionLockBusy {
                path: data.display().to_string(),
                reason: format!(
                    "cannot open {}: a compaction is in progress (lock {} is held exclusively)",
                    data.display(),
                    path.display()
                ),
            }),
            Err(error) => Err(error.into()),
        }
    }

    /// Shared lock for read-only inspection without creating a lock file in
    /// directories that were never written (for example backup images).
    fn acquire_existing(data: &Path) -> Result<Option<Self>> {
        let key = shared_lock_key(data);
        let mut registry = shared_store_locks()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = registry.get(&key).and_then(Weak::upgrade) {
            return Ok(Some(Self { _inner: existing }));
        }
        let path = data.join(COMPACT_LOCK_FILE);
        // A shared flock does not require write access; read-only images and
        // copies made by another user stay inspectable.
        let file = match OpenOptions::new().read(true).open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                registry.remove(&key);
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        Self::lock_registered(file, data, &path, key, &mut registry).map(Some)
    }
}

fn is_busy_mount_error(error: &std::io::Error) -> bool {
    #[cfg(target_os = "linux")]
    {
        error.raw_os_error() == Some(libc::EBUSY)
    }
    #[cfg(not(target_os = "linux"))]
    {
        error.raw_os_error() == Some(16)
    }
}

/// Flushes and drops dirty page cache for the staged copy while LMDB writes it,
/// keeping a large compaction from filling a memory-cgroup dirty page budget
/// and triggering an OOM kill. The copy itself uses LMDB's small fixed buffers.
struct PageCachePacer {
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl PageCachePacer {
    fn start(source: &Path, tmp: &Path) -> Self {
        let interval_ms = std::env::var("NONODB_COMPACT_CACHE_FLUSH_MS")
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .unwrap_or(100);
        if interval_ms == 0 {
            return Self {
                stop: Arc::new(AtomicBool::new(false)),
                handle: None,
            };
        }
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = stop.clone();
        let source = source.to_path_buf();
        let tmp = tmp.to_path_buf();
        let handle = std::thread::Builder::new()
            .name("nonodb-compact-pacer".into())
            .spawn(move || {
                let mut tmp_file: Option<File> = None;
                let mut flushed = 0u64;
                let mut source_file: Option<File> = None;
                while !thread_stop.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(interval_ms));
                    if thread_stop.load(Ordering::Relaxed) {
                        break;
                    }
                    if tmp_file.is_none() {
                        tmp_file = OpenOptions::new().read(true).write(true).open(&tmp).ok();
                    }
                    if let Some(file) = tmp_file.as_ref() {
                        let len = file.metadata().map(|meta| meta.len()).unwrap_or(0);
                        if len > flushed {
                            flush_and_drop_cache(file, flushed, len - flushed);
                            flushed = len;
                        }
                    }
                    if source_file.is_none() {
                        source_file = File::open(&source).ok();
                    }
                    if let Some(file) = source_file.as_ref() {
                        drop_file_cache(file);
                    }
                }
            })
            .ok();
        Self { stop, handle }
    }
}

impl Drop for PageCachePacer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

#[cfg(target_os = "linux")]
fn flush_and_drop_cache(file: &File, offset: u64, len: u64) {
    use std::os::fd::AsRawFd;
    let fd = file.as_raw_fd();
    let len = len.min(i64::MAX as u64) as i64;
    let offset = offset.min(i64::MAX as u64) as i64;
    unsafe {
        libc::sync_file_range(
            fd,
            offset,
            len,
            libc::SYNC_FILE_RANGE_WRITE | libc::SYNC_FILE_RANGE_WAIT_AFTER,
        );
        libc::posix_fadvise(fd, offset, len, libc::POSIX_FADV_DONTNEED);
    }
}

#[cfg(not(target_os = "linux"))]
fn flush_and_drop_cache(_file: &File, _offset: u64, _len: u64) {}

#[cfg(target_os = "linux")]
fn drop_file_cache(file: &File) {
    use std::os::fd::AsRawFd;
    let fd = file.as_raw_fd();
    unsafe {
        libc::posix_fadvise(fd, 0, 0, libc::POSIX_FADV_DONTNEED);
    }
}

#[cfg(not(target_os = "linux"))]
fn drop_file_cache(_file: &File) {}

/// Restores the database if a previous compaction crashed between its swaps.
///
/// The normal compaction sequence is durable and verifies the copy first:
/// `data.mdb -> data.mdb.before-compact` then `data.mdb.compacting -> data.mdb`.
/// Recovery only promotes a `data.mdb`/backup/staged file that has a valid LMDB
/// header (and, for a promoted backup/staged file, a readable meta database).
/// It never deletes the last valid copy, and it never lets a missing or empty
/// `data.mdb` be silently re-initialized as a brand-new empty database.
pub fn recover_interrupted_compaction(data: &Path) -> Result<()> {
    // Recovery mutates the same files a compactor swaps, so always serialize it
    // with the exclusive compaction lock. A live daemon holds the shared lock
    // and a concurrent compactor holds it exclusively: only when the lock is
    // busy and a re-check finds no recovery artifacts is a lock-free no-op
    // safe (the subsequent Store::open shared lock still rejects a racing
    // compactor).
    match CompactionLock::acquire(data) {
        Ok(lock) => {
            let result = recover_interrupted_compaction_locked(data);
            drop(lock);
            result
        }
        Err(Error::CompactionLockBusy { reason, .. }) => {
            let backup = data.join(COMPACT_BACKUP_FILE);
            let tmp = data.join(COMPACT_STAGING_FILE);
            if backup.exists() || tmp.exists() {
                Err(Error::CompactionLockBusy {
                    path: data.display().to_string(),
                    reason: format!(
                        "cannot recover interrupted compaction in {}: {}; stop the running compactor or daemon and retry",
                        data.display(),
                        reason
                    ),
                })
            } else {
                Ok(())
            }
        }
        Err(other) => Err(other),
    }
}

/// Recovery body that must only run while holding the exclusive compaction
/// lock (or when no backup/staged artifact exists). It never touches the lock.
fn recover_interrupted_compaction_locked(data: &Path) -> Result<()> {
    let source = data.join("data.mdb");
    let backup = data.join(COMPACT_BACKUP_FILE);
    let tmp = data.join(COMPACT_STAGING_FILE);
    let source_valid = source.is_file() && validate_lmdb_header(&source).is_ok();
    let mut changed = false;
    if !source_valid {
        let backup_valid = backup.is_file() && verify_lmdb_standalone(&backup).is_ok();
        let tmp_valid = tmp.is_file() && verify_lmdb_standalone(&tmp).is_ok();
        if backup_valid {
            if source.exists() {
                std::fs::remove_file(&source)?;
            }
            std::fs::rename(&backup, &source)?;
            changed = true;
            if tmp.exists() {
                std::fs::remove_file(&tmp)?;
            }
        } else if tmp_valid {
            if source.exists() {
                std::fs::remove_file(&source)?;
            }
            std::fs::rename(&tmp, &source)?;
            changed = true;
            if backup.exists() {
                std::fs::remove_file(&backup)?;
            }
        } else if backup.exists() || tmp.exists() {
            return Err(Error::Query(format!(
                "interrupted compaction in {} left no verifiable data.mdb (backup/tmp are partial or corrupt); refusing to create an empty database. Inspect {} and {}",
                data.display(),
                backup.display(),
                tmp.display()
            )));
        } else if source.exists() {
            let len = std::fs::metadata(&source)
                .map(|meta| meta.len())
                .unwrap_or(0);
            let hint = if len == 0 {
                "; if this database was never initialized, removing the empty data.mdb is safe"
            } else {
                ""
            };
            return Err(Error::Query(format!(
                "{} exists but is empty, truncated or not a valid LMDB file; refusing to initialize an empty database{hint}",
                source.display()
            )));
        }
    } else {
        if tmp.exists() {
            std::fs::remove_file(&tmp)?;
            changed = true;
        }
        if backup.exists() {
            std::fs::remove_file(&backup)?;
            changed = true;
        }
    }
    if changed {
        sync_dir(data)?;
    }
    Ok(())
}

/// Compacts every root (non-sharded) columnar collection with its current
/// settings. The caller holds the exclusive directory compaction lock, so no
/// daemon or other writer can be active while the temporary environment is open.
fn compact_root_columnar_collections(data: &Path) -> Result<usize> {
    let store = Store::open_unlocked_for_offline_compaction(data)?;
    let mut compacted = 0usize;
    for name in store.collections()? {
        if store.is_sharded(&name)? || store.columnar_settings(&name)?.is_none() {
            continue;
        }
        let rows = store.compact_columnar(&name)?;
        store.gc_columnar_segments(&name)?;
        compacted = compacted.saturating_add(rows);
    }
    store.close();
    Ok(compacted)
}

fn compaction_failpoint(phase: Option<&str>, name: &str) -> Result<()> {
    if phase == Some(name) {
        return Err(Error::Query(format!(
            "simulated compaction interruption at {name}"
        )));
    }
    Ok(())
}

/// Rewrites `data.mdb` through LMDB's compacting copy and swaps it in.
///
/// LMDB never shrinks the file when rows are deleted; this is the offline way
/// to return freed pages to the filesystem. The directory is protected by an
/// exclusive file lock against concurrent compactions. The environment must be
/// closed: the directory is opened read-only, a compacted copy is written to
/// `data.mdb.compacting`, fsynced, verified against the source's metadata and
/// per-database entry counts, and durably swapped in. The previous file is kept
/// as `data.mdb.before-compact` until the new file is durable, then removed.
pub fn compact_data_dir(data: &Path) -> Result<CompactReport> {
    compact_data_dir_inner(data, None)
}

fn compact_data_dir_inner(data: &Path, failpoint: Option<&str>) -> Result<CompactReport> {
    if !data.is_dir() {
        return Err(Error::Query(format!(
            "{} is not a database directory",
            data.display()
        )));
    }
    let _lock = CompactionLock::acquire(data)?;
    // Test hook (debug builds only): deterministic window for HTTP
    // integration tests that verify readiness/metrics and typed busy
    // responses while compaction is running. Release binaries ignore it.
    #[cfg(debug_assertions)]
    if let Some(ms) = std::env::var("NONODB_TEST_COMPACT_PAUSE_MS")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|ms| *ms > 0)
    {
        std::thread::sleep(Duration::from_millis(ms));
    }
    // Recover an interrupted swap (for example a crash after moving data.mdb
    // to data.mdb.before-compact) before treating a missing data.mdb as a
    // failed compaction attempt.
    recover_interrupted_compaction_locked(data)?;
    let source = data.join("data.mdb");
    if !source.is_file() {
        return Err(Error::Query(format!("{} has no data.mdb", data.display())));
    }
    // Never overwrite a file that is not a complete, readable LMDB database.
    validate_lmdb_header(&source)?;
    let before_bytes = std::fs::metadata(&source)?.len();
    let tmp = data.join(COMPACT_STAGING_FILE);
    let backup = data.join(COMPACT_BACKUP_FILE);
    if tmp.exists() {
        std::fs::remove_file(&tmp)?;
    }
    if backup.exists() {
        std::fs::remove_file(&backup)?;
    }
    compaction_failpoint(failpoint, "before-copy")?;
    // Offline compaction also applies the current columnar settings to root
    // collections before the LMDB compacting copy, so raw-row migrations run
    // through `nonodb-cli compact` and daemon startup compaction without the
    // daemon. Sharded collections compact their own shards in the CLI path.
    compact_root_columnar_collections(data)?;
    if failpoint == Some("mid-copy") {
        let prefix_len = std::fs::metadata(&source)?.len().min(4096) as usize;
        let mut prefix = vec![0u8; prefix_len];
        let mut file = File::open(&source)?;
        file.read_exact(&mut prefix)?;
        std::fs::write(&tmp, &prefix)?;
        return Err(Error::Query(
            "simulated compaction interruption at mid-copy".into(),
        ));
    }
    let env = unsafe {
        EnvOpenOptions::new()
            .flags(EnvFlags::READ_ONLY)
            .max_dbs(MAX_DBS)
            .open(data)
            .map_err(|e| Error::Query(format!("open {}: {e}", data.display())))?
    };
    let copied: Result<()> = (|| {
        let _pacer = PageCachePacer::start(&source, &tmp);
        let file = env.copy_to_file(&tmp, heed::CompactionOption::Enabled)?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(error) = copied {
        close_env(env);
        let _ = std::fs::remove_file(&tmp);
        return Err(error);
    }
    if failpoint == Some("truncated-copy") {
        let file = OpenOptions::new().write(true).open(&tmp)?;
        file.set_len(4096)?;
        file.sync_all()?;
    }
    if let Err(error) = compaction_failpoint(failpoint, "after-fsync") {
        close_env(env);
        return Err(error);
    }
    let verified = verify_compacted_copy(&env, &source, &tmp);
    close_env(env);
    if let Err(error) = verified {
        let _ = std::fs::remove_file(&tmp);
        return Err(error);
    }
    compaction_failpoint(failpoint, "after-copy")?;
    compaction_failpoint(failpoint, "after-verify")?;
    if backup.exists() {
        std::fs::remove_file(&backup)?;
    }
    if let Err(error) = std::fs::rename(&source, &backup) {
        let _ = std::fs::remove_file(&tmp);
        if is_busy_mount_error(&error) {
            return Err(Error::Query(format!(
                "cannot compact {}: data.mdb is a mount point or busy ({error}); bind-mounted database files cannot be swapped atomically",
                data.display()
            )));
        }
        return Err(error.into());
    }
    sync_dir(data)?;
    compaction_failpoint(failpoint, "after-backup-rename")?;
    if let Err(error) = std::fs::rename(&tmp, &source) {
        let restored = std::fs::rename(&backup, &source);
        let _ = sync_dir(data);
        let _ = std::fs::remove_file(&tmp);
        return Err(Error::Query(match restored {
            Ok(()) => format!("compaction swap failed, original restored: {error}"),
            Err(restore_error) => format!(
                "compaction swap failed ({error}) and restoring backup failed ({restore_error}); original data remains at {}",
                backup.display()
            ),
        }));
    }
    sync_dir(data)?;
    compaction_failpoint(failpoint, "after-install-rename")?;
    compaction_failpoint(failpoint, "before-backup-remove")?;
    std::fs::remove_file(&backup)?;
    sync_dir(data)?;
    let after_bytes = std::fs::metadata(&source)?.len();
    Ok(CompactReport {
        before_bytes,
        after_bytes,
    })
}

fn sharded_test_redirect(path: &Path) -> Result<Option<std::path::PathBuf>> {
    if std::env::var("NONODB_TEST_SHARDED").ok().as_deref() != Some("1") {
        return Ok(None);
    }
    // Tests whose own name says shard/sharding already create and open their
    // sharded catalog; redirecting their root would hide that catalog from the
    // test. Leave those roots alone.
    if std::thread::current()
        .name()
        .is_some_and(|name| name.contains("shard"))
    {
        return Ok(None);
    }
    // Never redirect a path that already belongs to a sharded collection:
    // its parent (or a close ancestor) owns a catalog and those stores are the
    // real shard environments created by ShardedCollection::create/open.
    let mut ancestor = path.parent();
    for _ in 0..4 {
        if let Some(dir) = ancestor {
            if dir.join("catalog.json").is_file() {
                return Ok(None);
            }
            ancestor = dir.parent();
        } else {
            break;
        }
    }
    if path.components().any(|component| {
        let text = component.as_os_str().to_string_lossy();
        text == "sharded-test-bootstrap" || text.starts_with("shard-")
    }) {
        return Ok(None);
    }
    if path.join("data.mdb").is_file()
        || path.join("catalog.json").is_file()
        || path.join("docs").join("catalog.json").is_file()
        || path
            .join("default")
            .join("docs")
            .join("catalog.json")
            .is_file()
        || path.join("default").join("catalog.json").is_file()
    {
        return Ok(None);
    }
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    path.hash(&mut hasher);
    let base = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("target")
        .join("sharded-test-bootstrap")
        .join("roots")
        .join(format!("{:016x}", hasher.finish()));
    std::fs::create_dir_all(&base)?;
    let catalog = base.join("catalog.json");
    if !catalog.is_file() {
        let shards: Vec<serde_json::Value> = (0..10)
            .map(|id| serde_json::json!({"id": id, "path": format!("shard-{id:04}")}))
            .collect();
        let payload = serde_json::json!({
            "version": 2,
            "schema": 2,
            "name": "docs",
            "collection": "docs",
            "profile": "columnar",
            "settings": {
                "bucket_max_docs": 512,
                "bucket_max_bytes": 524288,
                "compression": "balanced",
                "storage": "segment"
            },
            "map_size": 16 * 1024 * 1024,
            "key": "hash",
            "shards": shards
        });
        std::fs::write(&catalog, serde_json::to_vec_pretty(&payload)?)?;
    }
    // Every test root is isolated; the test store is the first shard of its
    // own ten-shard catalog, not the single-store database at the original path.
    Ok(Some(base.join("shard-0000")))
}

fn sharded_test_bootstrap(_root: &Path) -> Result<()> {
    if std::env::var("NONODB_TEST_SHARDED").ok().as_deref() != Some("1") {
        return Ok(());
    }
    static ACTIVE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    static DONE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if DONE.load(std::sync::atomic::Ordering::Acquire) {
        return Ok(());
    }
    if ACTIVE.swap(true, std::sync::atomic::Ordering::AcqRel) {
        return Ok(());
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("target")
        .join("sharded-test-bootstrap");
    let result = (|| -> Result<()> {
        std::fs::create_dir_all(&root)?;
        if root.join("__coverage_shard").join("catalog.json").is_file() {
            return Ok(());
        }
        let options = crate::shard::ShardOptions {
            shards: 10,
            map_size: 16 * 1024 * 1024,
            ..Default::default()
        };
        crate::shard::ShardedCollection::create(&root, "__coverage_shard", options)?;
        Ok(())
    })();
    ACTIVE.store(false, std::sync::atomic::Ordering::Release);
    if result.is_ok() {
        DONE.store(true, std::sync::atomic::Ordering::Release);
    }
    result
}

/// Database handle. One `Store` = one `Env` = one LMDB file.
pub struct Store {
    env: Env,
    history: Database<Bytes, Bytes>,
    ttl: Database<Bytes, Bytes>,
    txn_gate: TxnGate,
    write_generation: AtomicU64,
    schema_generation: AtomicU64,
    storage_stats_cache: Mutex<Option<(u64, DatabaseSpace)>>,
    /// How this environment was opened, decided once at open time.
    policy: SyncPolicy,
    /// Commits that returned without their own `force_sync`.
    ///
    /// This is per environment, not per process: the interval syncer of one
    /// database must never drain the count of another, or the other database
    /// would skip its `force_sync` and keep `relaxed` commits in the page cache
    /// indefinitely.
    unsynced: AtomicU64,
    /// Read-only handles never attempt opportunistic cache writes.
    read_only: bool,
    /// Shared compaction lock held while this environment is open. Declared
    /// last so it is released only after the LMDB environment is dropped.
    _compaction_lock: Option<SharedStoreLock>,
}

thread_local! {
    /// Per-request durability decision for direct write transactions.
    ///
    /// The daemon's sharded dispatch writes through `Store::write_txn` (not
    /// the single-store writer queue), so it has to hand the request's
    /// durability down without changing every core write signature. `None`
    /// keeps the default full-sync commit used by every other caller.
    static WRITE_SYNC_ON_COMMIT: Cell<Option<bool>> = const { Cell::new(None) };
}

/// Runs `f` with an explicit per-request durability decision for direct write
/// transactions created inside it.
///
/// `sync = Some(false)` makes `Store::write_txn`/`Collection::write_txn` commit
/// without an explicit `force_sync` and record the commit on the store's
/// pending counter, so the interval syncer (or `full`, when requested) owns the
/// final sync. `None` restores the default full-sync behaviour.
pub fn with_write_sync<T>(sync: Option<bool>, f: impl FnOnce() -> T) -> T {
    struct Restore(Option<bool>);
    impl Drop for Restore {
        fn drop(&mut self) {
            WRITE_SYNC_ON_COMMIT.with(|cell| cell.set(self.0));
        }
    }
    let previous = WRITE_SYNC_ON_COMMIT.with(|cell| cell.replace(sync));
    let _restore = Restore(previous);
    f()
}

pub(crate) fn write_sync_on_commit() -> bool {
    WRITE_SYNC_ON_COMMIT.with(|cell| cell.get()).unwrap_or(true)
}

fn copy_tree(source: &Path, target: &Path) -> Result<()> {
    std::fs::create_dir_all(target)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let from = entry.path();
        let to = target.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_tree(&from, &to)?;
        } else if entry.file_type()?.is_file() {
            std::fs::copy(&from, &to)?;
        }
    }
    Ok(())
}

/// Why a `META_DB` registry copy cannot be reconciled with `catalog.json`.
///
/// Reconciliation only moves forward: a registry copy older than the on-disk
/// catalog is rewritten from it. A registry copy that is *ahead* of the disk
/// catalog, or that describes a different routing topology at the same catalog
/// version, is ambiguous (restored/older `catalog.json`, corrupted registry)
/// and must not be resolved by guessing.
fn registry_mismatch_reason(registered: &ShardCatalog, catalog: &ShardCatalog) -> Option<String> {
    if registered.version > catalog.version {
        return Some(format!(
            "META_DB registry is ahead of catalog.json ({} > {}); the topology went backwards",
            registered.version, catalog.version
        ));
    }
    if registered.version == catalog.version
        && (registered.routing_epoch != catalog.routing_epoch
            || registered.shards.len() != catalog.shards.len())
    {
        return Some(format!(
            "same catalog version {} but different routing topology ({} shards vs {})",
            catalog.version,
            registered.shards.len(),
            catalog.shards.len()
        ));
    }
    None
}

fn registry_mismatch(
    name: &str,
    registered: &ShardCatalog,
    catalog: &ShardCatalog,
    reason: impl Into<String>,
) -> Error {
    Error::RegistryMismatch {
        name: name.to_string(),
        reason: reason.into(),
        registry_version: registered.version,
        registry_epoch: registered.routing_epoch,
        catalog_version: catalog.version,
        catalog_epoch: catalog.routing_epoch,
    }
}

/// Result of reconciling the `META_DB` sharded registry from `catalog.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ShardedRegistrySync {
    /// Every on-disk `catalog.json` inspected.
    pub checked: usize,
    /// Collections whose registry copy was rewritten from `catalog.json`.
    pub updated: Vec<String>,
    /// Collections whose registry copy already matched `catalog.json`.
    pub unchanged: Vec<String>,
    /// On-disk catalogs with no `META_DB` registration. These are uncommitted
    /// creates or operator-assisted imports and are never auto-attached.
    pub skipped: Vec<String>,
}

impl ShardedRegistrySync {
    /// `true` when the registry copy changed (a restart would do no work).
    pub fn changed(&self) -> bool {
        !self.updated.is_empty()
    }

    pub fn to_value(&self) -> Value {
        serde_json::json!({
            "checked": self.checked,
            "updated": self.updated,
            "unchanged": self.unchanged,
            "skipped": self.skipped,
        })
    }
}

impl Store {
    /// Opens an existing environment for offline maintenance while the caller
    /// holds the exclusive directory compaction lock. No shared lock is added
    /// and no test redirect or bootstrap side effect runs.
    fn open_unlocked_for_offline_compaction(path: &Path) -> Result<Self> {
        let file_len = std::fs::metadata(path.join("data.mdb"))?.len() as usize;
        let map_size = configured_map_size().max(file_len.saturating_add(PAGE_SIZE * 16));
        let env = unsafe {
            EnvOpenOptions::new()
                .flags(EnvFlags::NO_META_SYNC)
                .map_size(map_size)
                .max_dbs(MAX_DBS)
                .open(path)?
        };
        let _ = env.clear_stale_readers();
        let (history, ttl) = Self::init_meta(&env)?;
        Ok(Self {
            env,
            history,
            ttl,
            txn_gate: TxnGate::default(),
            write_generation: AtomicU64::new(1),
            schema_generation: AtomicU64::new(1),
            storage_stats_cache: Mutex::new(None),
            policy: SyncPolicy::PerCommit,
            unsynced: AtomicU64::new(0),
            read_only: false,
            _compaction_lock: None,
        })
    }

    /// Opens (or creates) the database in the `path` directory.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_map_size(path, configured_map_size())
    }

    /// Opens the database with an explicit map size.
    ///
    /// Mostly useful for tests, embedded tools, and a controlled offline resize.
    pub fn open_with_map_size(path: impl AsRef<Path>, map_size: usize) -> Result<Self> {
        if map_size < PAGE_SIZE {
            return Err(Error::Query(format!(
                "map size must be at least one page ({PAGE_SIZE} bytes)"
            )));
        }
        let original = path.as_ref();
        let redirected = sharded_test_redirect(original)?;
        let path = redirected.as_deref().unwrap_or(original);
        std::fs::create_dir_all(path)?;
        recover_interrupted_compaction(path)?;
        if !path.join("data.mdb").is_file() {
            let artifact = [
                COMPACT_REQUEST_FILE,
                COMPACT_BACKUP_FILE,
                COMPACT_STAGING_FILE,
            ]
            .iter()
            .find(|name| path.join(name).exists());
            if let Some(name) = artifact {
                return Err(Error::Query(format!(
                    "refusing to open {} as a new empty database: data.mdb is missing but {name} remains from an interrupted compaction; recover the original data.mdb or remove the marker manually",
                    path.display()
                )));
            }
        }

        // SAFETY: the file is not modified outside LMDB and is not opened
        // concurrently with another `map_size` (the daemon is the sole owner).
        // LMDB sync flags are environment-wide, not transaction-wide, so the
        // open mode decides what a commit does and `force_sync` decides what
        // "durable" means:
        //
        // * `NO_META_SYNC` (default): the commit syncs data pages itself and
        //   only the meta page is flushed lazily. `relaxed` therefore costs
        //   almost the same as `full` - see `sync_policy` below.
        // * `NO_SYNC`: the commit touches nothing; only an explicit
        //   `force_sync` puts data on disk. This is what makes `relaxed`
        //   actually cheap, and it is why the daemon runs a syncer thread when
        //   `NONODB_SYNC_INTERVAL_MS` is set.
        let policy = sync_policy(
            env_flag("NONODB_ALLOW_UNSAFE_WRITES"),
            env_u64("NONODB_SYNC_INTERVAL_MS"),
        );
        let flags = match policy {
            SyncPolicy::Unsafe => EnvFlags::NO_SYNC,
            SyncPolicy::Interval => EnvFlags::NO_SYNC,
            SyncPolicy::PerCommit => EnvFlags::NO_META_SYNC,
        };
        let compaction_lock = SharedStoreLock::acquire(path)?;
        let env = unsafe {
            EnvOpenOptions::new()
                .flags(flags)
                .map_size(map_size)
                .max_dbs(MAX_DBS)
                .open(path)?
        };

        // After `kill -9`, dead reader slots may remain in the lock table.
        let _ = env.clear_stale_readers();
        let (history, ttl) = Self::init_meta(&env)?;
        let store = Self {
            env,
            history,
            ttl,
            txn_gate: TxnGate::default(),
            write_generation: AtomicU64::new(1),
            schema_generation: AtomicU64::new(1),
            storage_stats_cache: Mutex::new(None),
            policy,
            unsynced: AtomicU64::new(0),
            read_only: false,
            _compaction_lock: Some(compaction_lock),
        };
        sharded_test_bootstrap(path)?;
        store.ensure_timeseries_bucket_indexes()?;
        Ok(store)
    }

    fn ensure_timeseries_bucket_indexes(&self) -> Result<()> {
        for name in self.collections()? {
            if self.timeseries_settings(&name)?.is_none() {
                continue;
            }
            let mut wtxn = self.write_txn()?;
            crate::timeseries::ensure_bucket_index(&mut wtxn, &self.env, &name)?;
            wtxn.commit()?;
        }
        Ok(())
    }

    /// Opens an existing database read-only without taking LMDB's lock file.
    ///
    /// Intended for offline fixtures that must stay byte/mtime-identical. The
    /// caller must guarantee no other process is writing the environment.
    pub fn open_read_only_no_lock(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let env = unsafe {
            EnvOpenOptions::new()
                .flags(EnvFlags::READ_ONLY | EnvFlags::NO_LOCK)
                .max_dbs(MAX_DBS)
                .open(path)?
        };
        let rtxn = env.read_txn()?;
        let meta = env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let history = env
            .open_database::<Bytes, Bytes>(&rtxn, Some(HISTORY_DB))?
            .unwrap_or(meta);
        let ttl = env
            .open_database::<Bytes, Bytes>(&rtxn, Some(TTL_DB))?
            .unwrap_or(meta);
        rtxn.commit()?;
        Ok(Self {
            env,
            history,
            ttl,
            txn_gate: TxnGate::default(),
            write_generation: AtomicU64::new(1),
            schema_generation: AtomicU64::new(1),
            storage_stats_cache: Mutex::new(None),
            policy: SyncPolicy::PerCommit,
            unsynced: AtomicU64::new(0),
            read_only: true,
            _compaction_lock: None,
        })
    }

    /// Opens an existing database read-only for verification and inspection.
    ///
    /// Missing history/TTL databases from older releases fall back to the meta
    /// handle; verification reads those databases directly when present.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let compaction_lock = SharedStoreLock::acquire_existing(path)?;
        // SAFETY: read-only mapping; the environment is not modified.
        let env = unsafe {
            EnvOpenOptions::new()
                .flags(EnvFlags::READ_ONLY)
                .max_dbs(MAX_DBS)
                .open(path)?
        };
        let rtxn = env.read_txn()?;
        let meta = env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let history = env
            .open_database::<Bytes, Bytes>(&rtxn, Some(HISTORY_DB))?
            .unwrap_or(meta);
        let ttl = env
            .open_database::<Bytes, Bytes>(&rtxn, Some(TTL_DB))?
            .unwrap_or(meta);
        rtxn.commit()?;
        Ok(Self {
            env,
            history,
            ttl,
            txn_gate: TxnGate::default(),
            write_generation: AtomicU64::new(1),
            schema_generation: AtomicU64::new(1),
            storage_stats_cache: Mutex::new(None),
            policy: SyncPolicy::PerCommit,
            unsynced: AtomicU64::new(0),
            read_only: true,
            _compaction_lock: compaction_lock,
        })
    }

    /// Deletes old revisions above each collection's configured per-document limit.
    ///
    /// Call only from the writer thread. This does a bounded scan and is meant
    /// to run periodically, not as part of every write.
    pub fn prune_history(&self, limit: usize) -> Result<usize> {
        let mut wtxn = self.write_txn()?;
        let deleted = self.prune_history_in(&mut wtxn, limit)?;
        wtxn.commit()?;
        Ok(deleted)
    }

    /// History pruning inside an existing writer transaction.
    pub fn prune_history_in(&self, wtxn: &mut RwTxn<'_>, limit: usize) -> Result<usize> {
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(wtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let mut limits = HashMap::new();
        for item in meta.iter(&*wtxn)? {
            let (key, value) = item?;
            let Some(name) = std::str::from_utf8(key)
                .ok()
                .and_then(|k| k.strip_prefix("history:"))
            else {
                continue;
            };
            if let Some(max) = std::str::from_utf8(value)
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
            {
                limits.insert(name.to_string(), max);
            }
        }
        history::prune(&self.history, &meta, wtxn, &limits, limit)
    }

    /// Raw LMDB environment.
    ///
    /// Transactions opened directly on this handle bypass the online-resize
    /// gate. Prefer [`Store::read_txn`] and [`Store::write_txn`], or pause
    /// external administrative work while resizing.
    pub fn env(&self) -> &Env {
        &self.env
    }

    pub fn read_txn(&self) -> Result<ReadTxn<'_>> {
        let guard = self.txn_gate.enter();
        Ok(ReadTxn::new(self.env.read_txn()?, guard))
    }

    pub(crate) fn write_generation(&self) -> u64 {
        self.write_generation.load(Ordering::Acquire)
    }

    /// Shared generation counter, for `WriteTxn` to bump after a commit.
    pub(crate) fn generation_handle(&self) -> &AtomicU64 {
        &self.write_generation
    }

    /// Monotonic counter bumped by every write transaction and catalogue
    /// publish. Daemon caches use it as a cheap invalidation salt.
    pub fn catalog_generation(&self) -> u64 {
        self.write_generation()
    }

    pub(crate) fn bump_write_generation(&self) {
        self.write_generation.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn schema_generation(&self) -> u64 {
        self.schema_generation.load(Ordering::Acquire)
    }

    pub(crate) fn bump_schema_generation(&self) {
        self.schema_generation.fetch_add(1, Ordering::AcqRel);
    }

    pub fn write_txn(&self) -> Result<WriteTxn<'_>> {
        let guard = self.txn_gate.enter();
        self.write_generation.fetch_add(1, Ordering::AcqRel);
        let sync_on_commit = write_sync_on_commit();
        Ok(WriteTxn::new(
            self.env.write_txn()?,
            guard,
            &self.env,
            sync_on_commit,
            (!sync_on_commit).then_some(&self.unsynced),
            Some(&self.write_generation),
        ))
    }

    /// Writer-only transaction that leaves the final sync decision to the
    /// caller. Used by group commit to implement per-request durability.
    pub fn write_txn_unsynced(&self) -> Result<WriteTxn<'_>> {
        let guard = self.txn_gate.enter();
        self.write_generation.fetch_add(1, Ordering::AcqRel);
        Ok(WriteTxn::new(
            self.env.write_txn()?,
            guard,
            &self.env,
            false,
            None,
            Some(&self.write_generation),
        ))
    }

    pub(crate) fn unsynced_handle(&self) -> &AtomicU64 {
        &self.unsynced
    }

    /// Flushes the LMDB environment to stable storage.
    pub fn force_sync(&self) -> Result<()> {
        self.env.force_sync()?;
        Ok(())
    }

    /// How this environment was opened: per commit, interval, or unsafe.
    pub fn sync_policy(&self) -> SyncPolicy {
        self.policy
    }

    /// Records one commit that did not `force_sync` itself.
    pub fn note_unsynced(&self) {
        self.unsynced.fetch_add(1, Ordering::Relaxed);
    }

    /// Takes the pending count, so the caller owns the obligation to sync it.
    pub fn take_unsynced_writes(&self) -> u64 {
        self.unsynced.swap(0, Ordering::Relaxed)
    }

    /// Puts an obligation back after a failed sync, so the next attempt retries
    /// instead of silently dropping the work.
    pub fn restore_unsynced_writes(&self, count: u64) {
        if count > 0 {
            self.unsynced.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Current LMDB map size in bytes.
    pub fn map_size(&self) -> usize {
        self.env.info().map_size
    }

    /// Approximate number of bytes occupied by the database high-water mark.
    pub fn map_used_bytes(&self) -> usize {
        let info = self.env.info();
        let pages = info.last_page_number + 1;
        pages.saturating_mul(PAGE_SIZE)
    }

    /// Grows the LMDB map without restarting the process.
    ///
    /// The call waits for all gated transactions to finish and prevents new
    /// ones from starting until LMDB has changed the mapping. It only grows the
    /// map; shrinking requires an offline restart. Returns the previous size.
    pub fn resize_map_size(&self, new_size: usize) -> Result<usize> {
        if new_size < PAGE_SIZE {
            return Err(Error::Query(format!(
                "map size must be at least one page ({PAGE_SIZE} bytes)"
            )));
        }
        if !new_size.is_multiple_of(PAGE_SIZE) {
            return Err(Error::Query(format!(
                "map size must be a multiple of the page size ({PAGE_SIZE} bytes)"
            )));
        }
        let _guard = self.txn_gate.enter_resize();
        let old_size = self.env.info().map_size;
        if new_size < old_size {
            return Err(Error::Query(format!(
                "online resize can only grow the map (current {old_size} bytes, requested {new_size})"
            )));
        }
        if new_size == old_size {
            return Ok(old_size);
        }
        if new_size < self.map_used_bytes() {
            return Err(Error::Query(format!(
                "map size {new_size} is smaller than the used database high-water mark"
            )));
        }
        // SAFETY: the resize guard excludes every transaction created through
        // `Store`/`Collection`; in-process snapshots use `copy_to_file`, which
        // also takes the gate. External processes must be paused by operators.
        unsafe { self.env.resize(new_size)? };
        Ok(old_size)
    }

    /// Makes a consistent LMDB copy while holding the resize gate.
    /// Consumes the store and waits until LMDB releases the environment path.
    ///
    /// Useful for offline maintenance (compaction, file replacement) performed
    /// in the same process. The daemon normally relies on process exit.
    pub fn close(self) {
        let env = self.env.clone();
        drop(self);
        env.prepare_for_closing().wait();
    }

    pub fn copy_to_file(
        &self,
        path: impl AsRef<Path>,
        option: heed::CompactionOption,
    ) -> Result<std::fs::File> {
        let _guard = self.txn_gate.enter();
        Ok(self.env.copy_to_file(path, option)?)
    }

    /// Copies the LMDB file together with segment sidecars into `dir`.
    ///
    /// `copy_to_file` is intentional LMDB-only. Segment storage keeps bucket
    /// payloads in `seg/*.seg` next to `data.mdb`, so a portable store backup
    /// must copy both. Group projections are derived and can be rebuilt.
    pub fn copy_to_dir(&self, dir: impl AsRef<Path>, option: heed::CompactionOption) -> Result<()> {
        let _guard = self.txn_gate.enter();
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;
        self.env.copy_to_file(dir.join("data.mdb"), option)?;
        let segments = self.env.path().join("seg");
        if segments.is_dir() {
            copy_tree(&segments, &dir.join("seg"))?;
        }
        Ok(())
    }

    fn init_meta(env: &Env) -> Result<(Database<Bytes, Bytes>, Database<Bytes, Bytes>)> {
        let mut wtxn = env.write_txn()?;
        let meta: Database<Bytes, Bytes> = env.create_database(&mut wtxn, Some(META_DB))?;
        if meta.get(&wtxn, b"schema_version")?.is_none() {
            meta.put(
                &mut wtxn,
                b"schema_version",
                SCHEMA_VERSION.to_string().as_bytes(),
            )?;
        }
        let history: Database<Bytes, Bytes> = env.create_database(&mut wtxn, Some(HISTORY_DB))?;
        let ttl: Database<Bytes, Bytes> = env.create_database(&mut wtxn, Some(TTL_DB))?;
        let _replication: Database<Bytes, Bytes> =
            env.create_database(&mut wtxn, Some(REPLICATION_DB))?;
        wtxn.commit()?;
        env.force_sync()?;
        Ok((history, ttl))
    }

    fn validate_name(name: &str) -> Result<()> {
        if name.is_empty() || name.len() > 200 || name.contains('\0') {
            return Err(Error::InvalidCollectionName(name.to_string()));
        }
        if matches!(name, META_DB | HISTORY_DB | TTL_DB | REPLICATION_DB) {
            return Err(Error::InvalidCollectionName(format!(
                "{name} is reserved for internal metadata"
            )));
        }
        Ok(())
    }

    fn profile_key(name: &str) -> String {
        format!("profile:{name}")
    }

    /// META_DB key holding the logical catalog of a sharded collection.
    ///
    /// This is the source of truth for `list_collections`; the on-disk
    /// `catalog.json` remains the offline-tool format (contract §4.2).
    fn sharded_key(name: &str) -> String {
        format!("collection:{name}:sharded")
    }

    /// META_DB key holding the cheaply updatable lifecycle state. It wins over
    /// the state embedded in the catalog JSON, so a state transition does not
    /// have to rewrite the whole catalog value.
    fn sharded_state_key(name: &str) -> String {
        format!("collection:{name}:state")
    }

    /// Name hidden inside a `collection:<name>:<suffix>` metadata key.
    fn shard_meta_base(candidate: &str) -> Option<&str> {
        ["sharded", "state"].iter().find_map(|suffix| {
            candidate
                .strip_suffix(suffix)
                .and_then(|rest| rest.strip_suffix(':'))
                .filter(|base| !base.is_empty())
        })
    }

    fn sharded_from_ro(
        meta: Database<Bytes, Bytes>,
        rtxn: &RoTxn<'_>,
        name: &str,
    ) -> Result<Option<ShardCatalog>> {
        let Some(raw) = meta.get(rtxn, Self::sharded_key(name).as_bytes())? else {
            return Ok(None);
        };
        // Guard against a standard collection literally named `<x>:sharded`, whose
        // existence marker (`"1"`) occupies the same key.
        if raw.iter().copied().find(|byte| !byte.is_ascii_whitespace()) != Some(b'{') {
            return Ok(None);
        }
        let mut catalog: ShardCatalog = serde_json::from_slice(raw)?;
        if let Some(raw_state) = meta.get(rtxn, Self::sharded_state_key(name).as_bytes())? {
            if let Some(state) = std::str::from_utf8(raw_state)
                .ok()
                .and_then(CatalogState::parse)
            {
                catalog.state = state;
            }
        }
        Ok(Some(catalog))
    }

    fn sharded_from_rw(
        meta: Database<Bytes, Bytes>,
        wtxn: &RwTxn<'_>,
        name: &str,
    ) -> Result<Option<ShardCatalog>> {
        let Some(raw) = meta.get(wtxn, Self::sharded_key(name).as_bytes())? else {
            return Ok(None);
        };
        if raw.iter().copied().find(|byte| !byte.is_ascii_whitespace()) != Some(b'{') {
            return Ok(None);
        }
        let mut catalog: ShardCatalog = serde_json::from_slice(raw)?;
        if let Some(raw_state) = meta.get(wtxn, Self::sharded_state_key(name).as_bytes())? {
            if let Some(state) = std::str::from_utf8(raw_state)
                .ok()
                .and_then(CatalogState::parse)
            {
                catalog.state = state;
            }
        }
        Ok(Some(catalog))
    }

    fn field_vault_key(name: &str) -> String {
        format!("field_vault:{name}")
    }

    fn field_vault_policy_from_ro(
        meta: Database<Bytes, Bytes>,
        rtxn: &RoTxn<'_>,
        name: &str,
    ) -> Result<Option<crate::field_vault::Policy>> {
        meta.get(rtxn, Self::field_vault_key(name).as_bytes())?
            .map(|raw| serde_json::from_slice(raw).map_err(Error::from))
            .transpose()
    }

    fn field_vault_policy_from_rw(
        meta: Database<Bytes, Bytes>,
        wtxn: &RwTxn<'_>,
        name: &str,
    ) -> Result<Option<crate::field_vault::Policy>> {
        meta.get(wtxn, Self::field_vault_key(name).as_bytes())?
            .map(|raw| serde_json::from_slice(raw).map_err(Error::from))
            .transpose()
    }

    /// Stores the field-level vault policy for a collection.
    pub fn set_field_vault_policy_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        policy: &crate::field_vault::Policy,
    ) -> Result<()> {
        policy.validate()?;
        let profile = self
            .collection_profile_in_rw(wtxn, name)?
            .ok_or_else(|| Error::Query(format!("collection `{name}` does not exist")))?;
        if !profile.is_field_vault() {
            return Err(Error::Vault {
                code: "invalid_encryption_policy",
                message: format!("collection `{name}` is not a vault collection"),
            });
        }
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        meta.put(
            &mut *wtxn,
            Self::field_vault_key(name).as_bytes(),
            serde_json::to_vec(policy)?.as_slice(),
        )?;
        Ok(())
    }

    /// Returns the stored field-level vault policy inside a write transaction.
    pub fn field_vault_policy_in_rw(
        &self,
        wtxn: &RwTxn<'_>,
        name: &str,
    ) -> Result<Option<crate::field_vault::Policy>> {
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(wtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        Self::field_vault_policy_from_rw(meta, wtxn, name)
    }

    /// Returns the stored field-level vault policy, if any.
    pub fn field_vault_policy(&self, name: &str) -> Result<Option<crate::field_vault::Policy>> {
        let rtxn = self.read_txn()?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let out = Self::field_vault_policy_from_ro(meta, &rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    fn history_key(name: &str) -> String {
        format!("history:{name}")
    }

    fn events_key(name: &str) -> String {
        format!("events:{name}")
    }

    fn events_from_ro(
        meta: Database<Bytes, Bytes>,
        rtxn: &RoTxn<'_>,
        name: &str,
    ) -> Result<EventConfig> {
        Ok(meta
            .get(rtxn, Self::events_key(name).as_bytes())?
            .and_then(|raw| serde_json::from_slice(raw).ok())
            .unwrap_or_default())
    }

    fn events_from_rw(
        meta: Database<Bytes, Bytes>,
        wtxn: &RwTxn<'_>,
        name: &str,
    ) -> Result<EventConfig> {
        Ok(meta
            .get(wtxn, Self::events_key(name).as_bytes())?
            .and_then(|raw| serde_json::from_slice(raw).ok())
            .unwrap_or_default())
    }

    fn history_from_ro(
        meta: Database<Bytes, Bytes>,
        rtxn: &RoTxn<'_>,
        name: &str,
    ) -> Result<usize> {
        Ok(meta
            .get(rtxn, Self::history_key(name).as_bytes())?
            .and_then(|b| std::str::from_utf8(b).ok())
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(DEFAULT_HISTORY_MAX_VERSIONS))
    }

    fn history_from_rw(
        meta: Database<Bytes, Bytes>,
        wtxn: &RwTxn<'_>,
        name: &str,
    ) -> Result<usize> {
        Ok(meta
            .get(wtxn, Self::history_key(name).as_bytes())?
            .and_then(|b| std::str::from_utf8(b).ok())
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(DEFAULT_HISTORY_MAX_VERSIONS))
    }

    fn ttl_key(name: &str) -> String {
        format!("ttl:{name}")
    }

    fn ttl_purge_key(name: &str) -> String {
        format!("ttl_purge:{name}")
    }

    fn ttl_field_key(name: &str) -> String {
        format!("ttl_field:{name}")
    }

    fn timeseries_last_ttl_key(name: &str) -> String {
        format!("ts_last_ttl:{name}")
    }

    fn stream_unsafe_key(name: &str) -> String {
        format!("stream_unsafe:{name}")
    }

    fn ttl_field_from_ro(
        meta: Database<Bytes, Bytes>,
        rtxn: &RoTxn<'_>,
        name: &str,
    ) -> Result<Option<String>> {
        Ok(meta
            .get(rtxn, Self::ttl_field_key(name).as_bytes())?
            .and_then(|b| std::str::from_utf8(b).ok())
            .map(ToString::to_string))
    }

    fn ttl_field_from_rw(
        meta: Database<Bytes, Bytes>,
        wtxn: &RwTxn<'_>,
        name: &str,
    ) -> Result<Option<String>> {
        Ok(meta
            .get(wtxn, Self::ttl_field_key(name).as_bytes())?
            .and_then(|b| std::str::from_utf8(b).ok())
            .map(ToString::to_string))
    }

    fn ttl_from_ro(
        meta: Database<Bytes, Bytes>,
        rtxn: &RoTxn<'_>,
        name: &str,
    ) -> Result<Option<u64>> {
        Ok(meta
            .get(rtxn, Self::ttl_key(name).as_bytes())?
            .and_then(|b| std::str::from_utf8(b).ok())
            .and_then(|s| s.parse::<u64>().ok()))
    }

    fn ttl_from_rw(
        meta: Database<Bytes, Bytes>,
        wtxn: &RwTxn<'_>,
        name: &str,
    ) -> Result<Option<u64>> {
        Ok(meta
            .get(wtxn, Self::ttl_key(name).as_bytes())?
            .and_then(|b| std::str::from_utf8(b).ok())
            .and_then(|s| s.parse::<u64>().ok()))
    }

    fn ttl_purge_from_ro(
        meta: Database<Bytes, Bytes>,
        rtxn: &RoTxn<'_>,
        name: &str,
    ) -> Result<bool> {
        Ok(meta
            .get(rtxn, Self::ttl_purge_key(name).as_bytes())?
            .is_some_and(|b| b == b"1"))
    }

    fn ttl_purge_from_rw(
        meta: Database<Bytes, Bytes>,
        wtxn: &RwTxn<'_>,
        name: &str,
    ) -> Result<bool> {
        Ok(meta
            .get(wtxn, Self::ttl_purge_key(name).as_bytes())?
            .is_some_and(|b| b == b"1"))
    }

    fn profile_from_ro(
        meta: Database<Bytes, Bytes>,
        rtxn: &RoTxn<'_>,
        name: &str,
    ) -> Result<CollectionProfile> {
        let profile = meta
            .get(rtxn, Self::profile_key(name).as_bytes())?
            .and_then(|b| std::str::from_utf8(b).ok())
            .unwrap_or("standard");
        CollectionProfile::parse(profile)
    }

    fn profile_from_rw(
        meta: Database<Bytes, Bytes>,
        wtxn: &RwTxn<'_>,
        name: &str,
    ) -> Result<CollectionProfile> {
        let profile = meta
            .get(wtxn, Self::profile_key(name).as_bytes())?
            .and_then(|b| std::str::from_utf8(b).ok())
            .unwrap_or("standard");
        CollectionProfile::parse(profile)
    }

    /// Creates a collection with an explicit profile.
    ///
    /// Existing collections cannot be converted between `standard`, `vault`,
    /// and `timeseries`; create a new collection and reinsert the data instead.
    pub fn create_collection(
        &self,
        name: &str,
        profile: CollectionProfile,
    ) -> Result<Collection<'_>> {
        self.create_collection_with_ttl(name, profile, None)
    }

    /// Seals all pending time-series rows into columnar buckets.
    ///
    /// Open buckets keep rows as raw JSON so inserts stay O(1). Sealing is
    /// automatic when a bucket fills or the window advances; this method lets
    /// operators force it (for example before a compression report or a cold
    /// backup).
    pub fn seal_timeseries(&self, name: &str) -> Result<usize> {
        let mut wtxn = self.write_txn()?;
        let collection = self.collection_in(&mut wtxn, name)?;
        let Some(settings) = collection.timeseries_settings_in(&wtxn)? else {
            return Ok(0);
        };
        let sealed = crate::timeseries::seal_all(&mut wtxn, &self.env, name, &settings)?;
        wtxn.commit()?;
        Ok(sealed)
    }

    /// Re-encodes sealed buckets with at least `min_deleted` deleted rows,
    /// dropping their column values while keeping synthetic ids stable.
    pub fn compact_timeseries_buckets(
        &self,
        name: &str,
        min_deleted: usize,
    ) -> Result<crate::timeseries::BucketCompactReport> {
        let mut wtxn = self.write_txn()?;
        let collection = self.collection_in(&mut wtxn, name)?;
        let Some(settings) = collection.timeseries_settings_in(&wtxn)? else {
            return Err(Error::Query(format!(
                "collection `{name}` is not a time-series collection"
            )));
        };
        let report = crate::timeseries::compact_deleted_buckets(
            &mut wtxn,
            &self.env,
            name,
            &settings,
            min_deleted,
        )?;
        wtxn.commit()?;
        Ok(report)
    }

    /// Removes time-series rows older than `before_ms`.
    pub fn retain_timeseries(
        &self,
        name: &str,
        before_ms: i64,
    ) -> Result<crate::timeseries::RetainReport> {
        let mut wtxn = self.write_txn()?;
        let report = self.retain_timeseries_in(&mut wtxn, name, before_ms)?;
        wtxn.commit()?;
        Ok(report)
    }

    /// Retention variant for an existing writer transaction.
    pub fn retain_timeseries_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        before_ms: i64,
    ) -> Result<crate::timeseries::RetainReport> {
        let collection = self.collection_in(wtxn, name)?;
        let report = collection.retain_timeseries_txn(wtxn, before_ms)?;
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        meta.put(
            &mut *wtxn,
            Self::timeseries_last_ttl_key(name).as_bytes(),
            crate::ttl::now_ms().to_string().as_bytes(),
        )?;
        Ok(report)
    }

    /// Timestamp of the last time-series retention pass, in Unix milliseconds.
    pub fn timeseries_last_ttl_run(&self, name: &str) -> Result<Option<i64>> {
        let rtxn = self.read_txn()?;
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
        else {
            return Ok(None);
        };
        let out = meta
            .get(&rtxn, Self::timeseries_last_ttl_key(name).as_bytes())?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .and_then(|raw| raw.parse::<i64>().ok());
        rtxn.commit()?;
        Ok(out)
    }

    /// Marks a stream as containing caller-supplied `_id` values that do not
    /// follow the `_seq`-derived order. Watchers then refuse to treat `_id` as
    /// a safe cursor.
    pub fn mark_stream_ids_unsafe_in(&self, wtxn: &mut RwTxn<'_>, name: &str) -> Result<()> {
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        meta.put(&mut *wtxn, Self::stream_unsafe_key(name).as_bytes(), b"1")?;
        Ok(())
    }

    pub fn stream_ids_unsafe(&self, name: &str) -> Result<bool> {
        let rtxn = self.read_txn()?;
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
        else {
            return Ok(false);
        };
        let out = meta
            .get(&rtxn, Self::stream_unsafe_key(name).as_bytes())?
            .is_some();
        rtxn.commit()?;
        Ok(out)
    }

    /// Creates a time-series collection backed by columnar buckets.
    pub fn create_timeseries_collection(
        &self,
        name: &str,
        settings: &crate::timeseries::Settings,
    ) -> Result<Collection<'_>> {
        settings.validate()?;
        let mut wtxn = self.write_txn()?;
        let collection = self.create_collection_with_ttl_and_purge_in(
            &mut wtxn,
            name,
            CollectionProfile::TimeSeries,
            None,
            None,
        )?;
        collection.set_timeseries_settings_in(&mut wtxn, settings)?;
        crate::timeseries::init_bucket_index(&mut wtxn, &self.env, name)?;
        wtxn.commit()?;
        Ok(collection)
    }

    /// Creates a general-purpose columnar collection.
    pub fn create_columnar_collection(
        &self,
        name: &str,
        settings: &crate::columnar::Settings,
    ) -> Result<Collection<'_>> {
        settings.validate()?;
        let mut wtxn = self.write_txn()?;
        let collection = self.create_collection_with_ttl_and_purge_in(
            &mut wtxn,
            name,
            CollectionProfile::Columnar,
            None,
            None,
        )?;
        collection.set_columnar_settings_in(&mut wtxn, settings)?;
        let _ = self.env.create_database::<Bytes, Bytes>(
            &mut wtxn,
            Some(&format!("{}{name}", crate::columnar::DB_PREFIX)),
        )?;
        wtxn.commit()?;
        Ok(collection)
    }

    /// Rewrites a columnar collection into fresh sealed buckets.
    pub fn compact_columnar(&self, name: &str) -> Result<usize> {
        let mut wtxn = self.write_txn()?;
        let rows = self.compact_columnar_in(&mut wtxn, name)?;
        wtxn.commit()?;
        Ok(rows)
    }

    /// Compaction inside a caller-provided write transaction. The daemon
    /// writer uses this so an online `compact_collection` is serialized with
    /// other root-store writes instead of opening a second writer.
    pub fn compact_columnar_in(&self, wtxn: &mut RwTxn<'_>, name: &str) -> Result<usize> {
        let Some(profile) = self.collection_profile_in_rw(wtxn, name)? else {
            return Err(Error::Query(format!("collection `{name}` does not exist")));
        };
        match profile {
            crate::vault::CollectionProfile::Columnar => {}
            crate::vault::CollectionProfile::Vault => {
                return Err(crate::vault::unsupported("compact_collection"));
            }
            crate::vault::CollectionProfile::TimeSeries => {
                return Err(Error::unsupported(
                    "compact_collection",
                    "timeseries",
                    "timeseries_compaction_unsupported",
                ));
            }
            crate::vault::CollectionProfile::Standard => {
                return Err(Error::Query(format!(
                    "collection `{name}` is not a columnar collection"
                )));
            }
        }
        let collection = self.collection_in(wtxn, name)?;
        let Some(settings) = collection.columnar_settings_in(wtxn)? else {
            return Ok(0);
        };
        if settings.storage.is_segment() {
            let (rows, old) = crate::columnar::compact_segments(wtxn, &self.env, name, &settings)?;
            // Old files stay until `gc_columnar_segments`; unlinking them here
            // could strand a concurrent reader whose LMDB read snapshot still
            // names the old registry entry. Their retirement time is recorded
            // in the same transaction as the registry swap.
            drop(old);
            return Ok(rows);
        }
        // Append-only re-encoding cannot move `KEY_RAW_DOC` locators. When any
        // raw row no longer meets the current threshold, choose full compaction
        // so the row migrates into compact buckets/segments. A raw `KEY_BUCKET`
        // staging bucket containing a threshold-large row would otherwise be
        // skipped by `reencode_compact` forever while maintenance keeps seeing
        // its open bytes, so route that case to full compaction as well.
        let raw_migration = crate::columnar::raw_docs_need_compaction(
            &*wtxn,
            &self.env,
            name,
            settings.raw_row_threshold_bytes,
        )? || crate::columnar::raw_staging_buckets_need_compaction(
            &*wtxn,
            &self.env,
            name,
            settings.raw_row_threshold_bytes,
        )?;
        let rows = if crate::columnar::needs_full_compact(wtxn, &self.env, name)? || raw_migration {
            crate::columnar::compact(wtxn, &self.env, name, &settings)?
        } else {
            crate::columnar::reencode_compact(wtxn, &self.env, name, &settings)?;
            crate::columnar::refresh_stats(wtxn, &self.env, name)? as usize
        };
        Ok(rows)
    }

    /// Forces a full columnar rewrite into fresh buckets using the current
    /// settings, even when append-only re-encoding would be sufficient. Used by
    /// parity fixtures to match the canonical 512-row bucket layout.
    pub fn full_compact_columnar(&self, name: &str) -> Result<usize> {
        let mut wtxn = self.write_txn()?;
        let collection = self.collection_in(&mut wtxn, name)?;
        let Some(settings) = collection.columnar_settings_in(&wtxn)? else {
            return Ok(0);
        };
        let rows = crate::columnar::compact(&mut wtxn, &self.env, name, &settings)?;
        wtxn.commit()?;
        Ok(rows)
    }

    /// Migrates sealed LMDB buckets to append-only `.seg` files and switches
    /// the collection to segment storage. Resumable at the transaction boundary.
    pub fn migrate_columnar_to_segments(&self, name: &str) -> Result<usize> {
        let mut wtxn = self.write_txn()?;
        let collection = self.collection_in(&mut wtxn, name)?;
        let Some(mut settings) = collection.columnar_settings_in(&wtxn)? else {
            return Ok(0);
        };
        settings.storage = crate::columnar::Storage::Segment;
        collection.set_columnar_settings_in(&mut wtxn, &settings)?;
        let moved = crate::columnar::migrate_to_segments(&mut wtxn, &self.env, name, &settings)?;
        wtxn.commit()?;
        Ok(moved)
    }

    /// Verifies every registered segment file and its bucket CRCs.
    pub fn verify_columnar_segments(&self, name: &str) -> Result<usize> {
        let rtxn = self.read_txn()?;
        crate::columnar::verify_segments(&rtxn, &self.env, name)
    }

    /// Drops registry entries whose segment file is missing and unlinks
    /// unreferenced `.seg` files. Returns the number of dropped entries/files;
    /// data is not silently reconstructed.
    pub fn gc_columnar_segments(&self, name: &str) -> Result<usize> {
        self.gc_columnar_segments_older_than(name, std::time::Duration::ZERO)
    }

    /// Like [`Store::gc_columnar_segments`] but only unlinks unreferenced files
    /// whose retirement time is at least `min_age` old, so online maintenance
    /// does not break a reader that still holds an older LMDB snapshot.
    /// A read-only scan first avoids opening a writer transaction when there
    /// is nothing to reclaim.
    pub fn gc_columnar_segments_older_than(
        &self,
        name: &str,
        min_age: std::time::Duration,
    ) -> Result<usize> {
        {
            let rtxn = self.read_txn()?;
            if !crate::columnar::segment_gc_needed(&rtxn, &self.env, name, min_age)? {
                return Ok(0);
            }
        }
        let mut wtxn = self.write_txn()?;
        let dropped =
            crate::columnar::gc_segment_orphans_older_than(&mut wtxn, &self.env, name, min_age)?;
        wtxn.commit()?;
        Ok(dropped)
    }

    /// Recomputes the columnar visible-row count cache.
    pub fn refresh_columnar_stats(&self, name: &str) -> Result<u64> {
        let mut wtxn = self.write_txn()?;
        let rows = crate::columnar::refresh_stats(&mut wtxn, &self.env, name)?;
        wtxn.commit()?;
        Ok(rows)
    }

    /// Re-encodes sealed columnar buckets in place with bounded memory.
    pub fn reencode_compact_columnar(&self, name: &str) -> Result<usize> {
        let mut wtxn = self.write_txn()?;
        let collection = self.collection_in(&mut wtxn, name)?;
        let Some(settings) = collection.columnar_settings_in(&wtxn)? else {
            return Ok(0);
        };
        let buckets = crate::columnar::reencode_compact(&mut wtxn, &self.env, name, &settings)?;
        wtxn.commit()?;
        Ok(buckets)
    }

    /// Seals the open columnar bucket.
    pub fn seal_columnar(&self, name: &str) -> Result<usize> {
        let mut wtxn = self.write_txn()?;
        let collection = self.collection_in(&mut wtxn, name)?;
        let Some(settings) = collection.columnar_settings_in(&wtxn)? else {
            return Ok(0);
        };
        let sealed = crate::columnar::seal_all(&mut wtxn, &self.env, name, &settings)?;
        wtxn.commit()?;
        Ok(sealed)
    }

    /// Creates a collection with an optional default document TTL.
    pub fn create_collection_with_ttl(
        &self,
        name: &str,
        profile: CollectionProfile,
        ttl_seconds: Option<u64>,
    ) -> Result<Collection<'_>> {
        self.create_collection_with_ttl_and_purge(name, profile, ttl_seconds, None)
    }

    /// Creates a collection with TTL settings and optional history purging on expiry.
    pub fn create_collection_with_ttl_and_purge(
        &self,
        name: &str,
        profile: CollectionProfile,
        ttl_seconds: Option<u64>,
        purge_history: Option<bool>,
    ) -> Result<Collection<'_>> {
        let mut wtxn = self.write_txn()?;
        let collection = self.create_collection_with_ttl_and_purge_in(
            &mut wtxn,
            name,
            profile,
            ttl_seconds,
            purge_history,
        )?;
        wtxn.commit()?;
        Ok(collection)
    }

    pub fn create_collection_in<'e>(
        &'e self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        profile: CollectionProfile,
    ) -> Result<Collection<'e>> {
        self.create_collection_with_ttl_in(wtxn, name, profile, None)
    }

    pub fn create_collection_with_ttl_in<'e>(
        &'e self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        profile: CollectionProfile,
        ttl_seconds: Option<u64>,
    ) -> Result<Collection<'e>> {
        self.create_collection_with_ttl_and_purge_in(wtxn, name, profile, ttl_seconds, None)
    }

    pub fn create_collection_with_ttl_and_purge_in<'e>(
        &'e self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        profile: CollectionProfile,
        ttl_seconds: Option<u64>,
        purge_history: Option<bool>,
    ) -> Result<Collection<'e>> {
        Self::validate_name(name)?;
        let db = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(name))?;
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let key = format!("collection:{name}");
        let exists = meta.get(&*wtxn, key.as_bytes())?.is_some();
        let current = Self::profile_from_rw(meta, wtxn, name)?;
        if exists && current != profile {
            return Err(Error::Vault {
                code: "vault_profile_immutable",
                message: format!(
                    "collection `{name}` already exists as `{}`",
                    current.as_str()
                ),
            });
        }
        if !exists {
            meta.put(&mut *wtxn, key.as_bytes(), b"1")?;
        }
        meta.put(
            &mut *wtxn,
            Self::profile_key(name).as_bytes(),
            profile.as_str().as_bytes(),
        )?;
        if let Some(seconds) = ttl_seconds {
            Self::validate_ttl(seconds)?;
            meta.put(
                &mut *wtxn,
                Self::ttl_key(name).as_bytes(),
                seconds.to_string().as_bytes(),
            )?;
        }
        if let Some(purge) = purge_history {
            if purge {
                meta.put(&mut *wtxn, Self::ttl_purge_key(name).as_bytes(), b"1")?;
            } else {
                meta.delete(&mut *wtxn, Self::ttl_purge_key(name).as_bytes())?;
            }
        }
        let ttl_default = Self::ttl_from_rw(meta, wtxn, name)?;
        let ttl_field = Self::ttl_field_from_rw(meta, wtxn, name)?;
        let purge = Self::ttl_purge_from_rw(meta, wtxn, name)?;
        let history = Self::history_from_rw(meta, wtxn, name)?;
        let field_policy = Self::field_vault_policy_from_rw(meta, wtxn, name)?;
        Ok(self.wrap(
            name,
            db,
            meta,
            profile,
            field_policy,
            ttl_default,
            ttl_field,
            purge,
            history,
        ))
    }

    fn validate_ttl(seconds: u64) -> Result<()> {
        if seconds == 0 {
            return Err(Error::InvalidTtl(
                "collection `ttl_seconds` must be greater than zero".into(),
            ));
        }
        Ok(())
    }

    /// Sets or clears a collection's default document TTL.
    pub fn set_collection_ttl(&self, name: &str, ttl_seconds: Option<u64>) -> Result<()> {
        self.set_collection_ttl_with_purge(name, ttl_seconds, None)
    }

    /// Sets TTL options; `purge_history: None` preserves the current setting.
    pub fn set_collection_ttl_with_purge(
        &self,
        name: &str,
        ttl_seconds: Option<u64>,
        purge_history: Option<bool>,
    ) -> Result<()> {
        let mut wtxn = self.write_txn()?;
        self.set_collection_ttl_with_purge_in(&mut wtxn, name, ttl_seconds, purge_history)?;
        wtxn.commit()?;
        Ok(())
    }

    /// Sets or clears a collection TTL inside an existing writer transaction.
    pub fn set_collection_ttl_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        ttl_seconds: Option<u64>,
    ) -> Result<()> {
        self.set_collection_ttl_with_purge_in(wtxn, name, ttl_seconds, None)
    }

    pub fn set_collection_ttl_with_purge_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        ttl_seconds: Option<u64>,
        purge_history: Option<bool>,
    ) -> Result<()> {
        Self::validate_name(name)?;
        if self.collection_profile_in_rw(wtxn, name)?.is_none() {
            return Err(Error::Query(format!("collection `{name}` does not exist")));
        }
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        if let Some(seconds) = ttl_seconds {
            Self::validate_ttl(seconds)?;
            meta.put(
                &mut *wtxn,
                Self::ttl_key(name).as_bytes(),
                seconds.to_string().as_bytes(),
            )?;
            meta.delete(&mut *wtxn, Self::ttl_field_key(name).as_bytes())?;
        } else {
            meta.delete(&mut *wtxn, Self::ttl_key(name).as_bytes())?;
            meta.delete(&mut *wtxn, Self::ttl_field_key(name).as_bytes())?;
        }
        if let Some(purge) = purge_history {
            if purge {
                meta.put(&mut *wtxn, Self::ttl_purge_key(name).as_bytes(), b"1")?;
            } else {
                meta.delete(&mut *wtxn, Self::ttl_purge_key(name).as_bytes())?;
            }
        }
        Ok(())
    }

    /// Sets a date-field TTL, replacing any insertion-based collection TTL.
    pub fn set_collection_ttl_after(
        &self,
        name: &str,
        field: &str,
        ttl_seconds: u64,
        purge_history: Option<bool>,
    ) -> Result<()> {
        let mut wtxn = self.write_txn()?;
        self.set_collection_ttl_after_in(&mut wtxn, name, field, ttl_seconds, purge_history)?;
        wtxn.commit()?;
        Ok(())
    }

    /// Date-field TTL setter for an existing writer transaction.
    pub fn set_collection_ttl_after_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        field: &str,
        ttl_seconds: u64,
        purge_history: Option<bool>,
    ) -> Result<()> {
        Self::validate_name(name)?;
        if field.trim().is_empty() {
            return Err(Error::InvalidTtl("TTL field must not be empty".into()));
        }
        if self.collection_profile_in_rw(wtxn, name)?.is_none() {
            return Err(Error::Query(format!("collection `{name}` does not exist")));
        }
        Self::validate_ttl(ttl_seconds)?;
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        meta.put(
            &mut *wtxn,
            Self::ttl_key(name).as_bytes(),
            ttl_seconds.to_string().as_bytes(),
        )?;
        meta.put(
            &mut *wtxn,
            Self::ttl_field_key(name).as_bytes(),
            field.as_bytes(),
        )?;
        if let Some(purge) = purge_history {
            if purge {
                meta.put(&mut *wtxn, Self::ttl_purge_key(name).as_bytes(), b"1")?;
            } else {
                meta.delete(&mut *wtxn, Self::ttl_purge_key(name).as_bytes())?;
            }
        }
        Ok(())
    }

    /// Returns `(field, seconds)` for a date-field TTL collection.
    pub fn collection_ttl_after(&self, name: &str) -> Result<Option<(String, u64)>> {
        let rtxn = self.read_txn()?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let field = Self::ttl_field_from_ro(meta, &rtxn, name)?;
        let seconds = Self::ttl_from_ro(meta, &rtxn, name)?;
        rtxn.commit()?;
        Ok(field.zip(seconds))
    }

    /// Backfills one page of date-field TTL metadata.
    #[allow(clippy::too_many_arguments)]
    pub fn backfill_collection_ttl_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        field: &str,
        ttl_seconds: u64,
        after: Option<&Value>,
        limit: usize,
        dry_run: bool,
    ) -> Result<crate::ttl::BackfillPage> {
        Self::validate_ttl(ttl_seconds)?;
        let collection = self.collection_in(wtxn, name)?;
        collection.backfill_ttl_in(wtxn, field, ttl_seconds, after, limit, dry_run)
    }

    /// Returns a collection's default TTL, if any.
    /// Time-series settings for `name`, or `None` when it is not a
    /// time-series collection.
    pub fn timeseries_settings(&self, name: &str) -> Result<Option<crate::timeseries::Settings>> {
        let rtxn = self.read_txn()?;
        let collection = self.collection_at(&rtxn, name)?;
        let out = match collection {
            Some(collection) => collection.timeseries_settings_in(&rtxn)?,
            None => None,
        };
        rtxn.commit()?;
        Ok(out)
    }

    /// Columnar settings for `name`, or `None` when it is not columnar.
    pub fn columnar_settings(&self, name: &str) -> Result<Option<crate::columnar::Settings>> {
        let rtxn = self.read_txn()?;
        let out = match self.collection_at(&rtxn, name)? {
            Some(collection) => collection.columnar_settings_in(&rtxn)?,
            None => None,
        };
        rtxn.commit()?;
        Ok(out)
    }

    /// Starts (or observes) a background group-sidecar materialization.
    pub fn start_group_sidecar(
        &self,
        name: &str,
        spec: &serde_json::Value,
    ) -> Result<crate::columnar::GroupSidecarStatus> {
        crate::columnar::start_group_sidecar(&self.env, name, spec)
    }

    /// Observable progress for a group-sidecar materialization.
    pub fn group_sidecar_status(
        &self,
        name: &str,
        spec: &serde_json::Value,
    ) -> Option<crate::columnar::GroupSidecarStatus> {
        crate::columnar::group_sidecar_status(&self.env, name, spec)
    }

    /// Drops old/unused group specs and per-bucket projection files.
    pub fn gc_group_sidecars(&self) -> Result<(usize, usize)> {
        Ok((
            crate::columnar::gc_group_sidecars(&self.env)?,
            crate::columnar::gc_projection_files(&self.env)?,
        ))
    }

    /// Replaces columnar settings for an existing collection.
    pub fn set_columnar_settings(
        &self,
        name: &str,
        settings: &crate::columnar::Settings,
    ) -> Result<()> {
        let mut wtxn = self.write_txn()?;
        let collection = self.collection_in(&mut wtxn, name)?;
        collection.set_columnar_settings_in(&mut wtxn, settings)?;
        wtxn.commit()?;
        Ok(())
    }

    /// Storage statistics for a columnar collection.
    ///
    /// Writable stores opportunistically persist an upgraded `NS3` stats cache
    /// when a legacy/missing cache was rebuilt by scanning; the write happens
    /// only after the read transaction is released and is skipped for
    /// read-only handles. Read-only callers keep the scan fallback.
    pub fn columnar_stats(&self, name: &str) -> Result<Option<crate::columnar::Stats>> {
        let (out, stale) = {
            let rtxn = self.read_txn()?;
            let out = match self.collection_at(&rtxn, name)? {
                Some(collection) if collection.profile().is_columnar() => {
                    let (stats, stale) =
                        crate::columnar::stats_with_cache_state(&rtxn, self.env(), name)?;
                    Some((stats, stale))
                }
                _ => None,
            };
            rtxn.commit()?;
            match out {
                Some((stats, stale)) => (Some(stats), stale),
                None => (None, false),
            }
        };
        if stale {
            let _ = self.upgrade_columnar_stats_cache(name);
        }
        Ok(out)
    }

    pub(crate) fn upgrade_columnar_stats_cache(&self, name: &str) -> Result<()> {
        if self.read_only {
            return Ok(());
        }
        let mut wtxn = self.write_txn()?;
        crate::columnar::upgrade_stats_cache(&mut wtxn, self.env(), name)?;
        wtxn.commit()?;
        Ok(())
    }

    /// Number of update overlay rows waiting to be folded by compaction.
    pub fn columnar_overlay_count(&self, name: &str) -> Result<u64> {
        let rtxn = self.read_txn()?;
        let count = crate::columnar::overlay_count(&rtxn, self.env(), name)?;
        rtxn.commit()?;
        Ok(count)
    }

    /// Bytes of large raw-row documents kept in the adaptive raw layout.
    pub fn columnar_raw_bytes(&self, name: &str) -> Result<u64> {
        let rtxn = self.read_txn()?;
        let bytes = crate::columnar::raw_doc_bytes(&rtxn, self.env(), name)?;
        rtxn.commit()?;
        Ok(bytes)
    }

    /// Bytes of adaptive raw rows that must migrate under `threshold`
    /// (`0` disables raw layout, so every raw row is eligible).
    pub fn columnar_raw_eligible_bytes(&self, name: &str, threshold: usize) -> Result<u64> {
        let rtxn = self.read_txn()?;
        let bytes = crate::columnar::raw_doc_eligible_bytes(&rtxn, self.env(), name, threshold)?;
        rtxn.commit()?;
        Ok(bytes)
    }

    /// Replaces the bucket settings of a time-series collection.
    pub fn set_timeseries_settings(
        &self,
        name: &str,
        settings: &crate::timeseries::Settings,
    ) -> Result<()> {
        settings.validate()?;
        let mut wtxn = self.write_txn()?;
        let collection = self.collection_in(&mut wtxn, name)?;
        collection.set_timeseries_settings_in(&mut wtxn, settings)?;
        wtxn.commit()?;
        Ok(())
    }

    /// Storage statistics for a time-series collection.
    pub fn timeseries_stats(&self, name: &str) -> Result<Option<crate::timeseries::Stats>> {
        let Some(settings) = self.timeseries_settings(name)? else {
            return Ok(None);
        };
        let rtxn = self.read_txn()?;
        let out = crate::timeseries::stats(&rtxn, self.env(), name, &settings)?;
        rtxn.commit()?;
        Ok(Some(out))
    }

    pub fn collection_ttl(&self, name: &str) -> Result<Option<u64>> {
        let rtxn = self.read_txn()?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let out = Self::ttl_from_ro(meta, &rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Whether TTL expiry purges history for this collection.
    pub fn collection_ttl_purge(&self, name: &str) -> Result<bool> {
        let rtxn = self.read_txn()?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let out = Self::ttl_purge_from_ro(meta, &rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Sets the per-collection history retention. `0` disables new history writes.
    pub fn set_collection_history(&self, name: &str, max_versions: usize) -> Result<()> {
        let mut wtxn = self.write_txn()?;
        self.set_collection_history_in(&mut wtxn, name, max_versions)?;
        wtxn.commit()?;
        Ok(())
    }

    /// Sets per-collection history retention inside an existing writer transaction.
    pub fn set_collection_history_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        max_versions: usize,
    ) -> Result<()> {
        Self::validate_name(name)?;
        if self.collection_profile_in_rw(wtxn, name)?.is_none() {
            return Err(Error::Query(format!("collection `{name}` does not exist")));
        }
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        if max_versions == 0 {
            meta.delete(&mut *wtxn, Self::history_key(name).as_bytes())?;
        } else {
            meta.put(
                &mut *wtxn,
                Self::history_key(name).as_bytes(),
                max_versions.to_string().as_bytes(),
            )?;
        }
        Ok(())
    }

    /// Configures automatic change events for one collection.
    pub fn set_collection_events(&self, name: &str, config: &EventConfig) -> Result<()> {
        let mut wtxn = self.write_txn()?;
        self.set_collection_events_in(&mut wtxn, name, config)?;
        wtxn.commit()?;
        Ok(())
    }

    /// Configures automatic change events inside an existing writer transaction.
    pub fn set_collection_events_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        config: &EventConfig,
    ) -> Result<()> {
        Self::validate_name(name)?;
        if self.collection_profile_in_rw(wtxn, name)?.is_none() {
            return Err(Error::Query(format!("collection `{name}` does not exist")));
        }
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        if config.enabled {
            let raw = serde_json::to_vec(config)?;
            meta.put(&mut *wtxn, Self::events_key(name).as_bytes(), &raw)?;
        } else {
            meta.delete(&mut *wtxn, Self::events_key(name).as_bytes())?;
        }
        Ok(())
    }

    fn subscriptions_from_ro(
        meta: Database<Bytes, Bytes>,
        rtxn: &RoTxn<'_>,
        coll: &str,
    ) -> Result<Vec<Subscription>> {
        Ok(meta
            .get(rtxn, subscriptions::meta_key(coll).as_bytes())?
            .and_then(|raw| serde_json::from_slice(raw).ok())
            .unwrap_or_default())
    }

    fn subscriptions_from_rw(
        meta: Database<Bytes, Bytes>,
        wtxn: &RwTxn<'_>,
        coll: &str,
    ) -> Result<Vec<Subscription>> {
        Ok(meta
            .get(wtxn, subscriptions::meta_key(coll).as_bytes())?
            .and_then(|raw| serde_json::from_slice(raw).ok())
            .unwrap_or_default())
    }

    /// Creates or replaces a subscription on a collection.
    pub fn create_subscription(
        &self,
        coll: &str,
        subscription: &Subscription,
    ) -> Result<Subscription> {
        let mut wtxn = self.write_txn()?;
        let out = self.create_subscription_in(&mut wtxn, coll, subscription)?;
        wtxn.commit()?;
        Ok(out)
    }

    fn normalize_subscription(subscription: &Subscription) -> Result<Subscription> {
        let mut subscription = subscription.clone();
        subscription.validate()?;
        if subscription.filter.is_null() {
            subscription.filter = serde_json::json!({});
        }
        if let Some(count) = &mut subscription.count {
            if count.filter.is_null() {
                count.filter = serde_json::json!({});
            }
        }
        if subscription.lease_seconds == 0 {
            subscription.lease_seconds = DEFAULT_SUBSCRIPTION_LEASE_SECONDS;
        }
        subscription.lease_seconds = subscription.lease_seconds.clamp(1, 2_592_000);
        let now = subscriptions::now_ms();
        if subscription.created_at == 0 {
            subscription.created_at = now;
        }
        subscription.expires_at = now + subscription.lease_seconds.saturating_mul(1000);
        Ok(subscription)
    }

    /// Change-event settings a subscription worker needs.
    ///
    /// Evaluation happens outside the writer, so a subscription requires the
    /// complete before/after document. Creating a rule therefore turns on the
    /// collection outbox with the permissive event shape (all ops, no field
    /// restriction, no projection). User event settings that would hide data
    /// are widened rather than silently making the rule incomplete.
    fn subscription_event_config() -> EventConfig {
        EventConfig {
            enabled: true,
            ops: Vec::new(),
            filter: serde_json::Value::Null,
            fields: Vec::new(),
            include_before: true,
            include_after: true,
            projection: None,
        }
    }

    /// Persists a logical subscription rule without requiring a root-store
    /// collection. Used by the sharded dispatch, where documents live in
    /// shards but the rule is still logical metadata.
    pub fn create_subscription_logical_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        coll: &str,
        subscription: &Subscription,
    ) -> Result<Subscription> {
        Self::validate_name(coll)?;
        let subscription = Self::normalize_subscription(subscription)?;
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let mut list = Self::subscriptions_from_rw(meta, wtxn, coll)?;
        if let Some(existing) = list.iter_mut().find(|item| item.name == subscription.name) {
            *existing = subscription.clone();
        } else {
            list.push(subscription.clone());
        }
        let raw = serde_json::to_vec(&list)?;
        meta.put(&mut *wtxn, subscriptions::meta_key(coll).as_bytes(), &raw)?;
        Ok(subscription)
    }

    /// Creates or replaces a subscription inside the writer transaction.
    ///
    /// The rule is only stored; nothing is evaluated here. Creating it enables
    /// the collection outbox with complete before/after payloads so a separate
    /// subscription worker can evaluate `filter`, `count` and `aggregate`.
    pub fn create_subscription_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        coll: &str,
        subscription: &Subscription,
    ) -> Result<Subscription> {
        Self::validate_name(coll)?;
        if self.collection_profile_in_rw(wtxn, coll)?.is_none() {
            return Err(Error::Query(format!("collection `{coll}` does not exist")));
        }
        let out = self.create_subscription_logical_in(wtxn, coll, subscription)?;
        self.set_collection_events_in(wtxn, coll, &Self::subscription_event_config())?;
        Ok(out)
    }

    /// Deletes a subscription. Returns whether it existed.
    pub fn delete_subscription(&self, coll: &str, name: &str) -> Result<bool> {
        let mut wtxn = self.write_txn()?;
        let existed = self.delete_subscription_in(&mut wtxn, coll, name)?;
        wtxn.commit()?;
        Ok(existed)
    }

    pub fn delete_subscription_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        coll: &str,
        name: &str,
    ) -> Result<bool> {
        Self::validate_name(coll)?;
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let mut list = Self::subscriptions_from_rw(meta, wtxn, coll)?;
        let before = list.len();
        list.retain(|item| item.name != name);
        if list.len() == before {
            return Ok(false);
        }
        if list.is_empty() {
            meta.delete(&mut *wtxn, subscriptions::meta_key(coll).as_bytes())?;
        } else {
            let raw = serde_json::to_vec(&list)?;
            meta.put(&mut *wtxn, subscriptions::meta_key(coll).as_bytes(), &raw)?;
        }
        Ok(true)
    }

    /// Whether a collection has any conditional subscriptions.
    pub fn has_subscriptions_in_rw(&self, wtxn: &RwTxn<'_>, coll: &str) -> Result<bool> {
        if coll == crate::events::EVENTS_COLLECTION {
            return Ok(false);
        }
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(wtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        Ok(meta
            .get(wtxn, subscriptions::meta_key(coll).as_bytes())?
            .is_some())
    }

    /// Renews a subscription lease. Returns `None` if it does not exist.
    pub fn renew_subscription(
        &self,
        coll: &str,
        name: &str,
        lease_seconds: Option<u64>,
    ) -> Result<Option<Subscription>> {
        let mut wtxn = self.write_txn()?;
        let out = self.renew_subscription_in(&mut wtxn, coll, name, lease_seconds)?;
        wtxn.commit()?;
        Ok(out)
    }

    pub fn renew_subscription_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        coll: &str,
        name: &str,
        lease_seconds: Option<u64>,
    ) -> Result<Option<Subscription>> {
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let mut list = Self::subscriptions_from_rw(meta, wtxn, coll)?;
        let now = subscriptions::now_ms();
        let Some(index) = list.iter().position(|item| item.name == name) else {
            return Ok(None);
        };
        if list[index].is_expired(now) {
            list.remove(index);
            if list.is_empty() {
                meta.delete(&mut *wtxn, subscriptions::meta_key(coll).as_bytes())?;
            } else {
                let raw = serde_json::to_vec(&list)?;
                meta.put(&mut *wtxn, subscriptions::meta_key(coll).as_bytes(), &raw)?;
            }
            return Ok(None);
        }
        let subscription = &mut list[index];
        if let Some(lease) = lease_seconds {
            subscription.lease_seconds = lease.clamp(1, 2_592_000);
        }
        if subscription.lease_seconds == 0 {
            subscription.lease_seconds = DEFAULT_SUBSCRIPTION_LEASE_SECONDS;
        }
        subscription.expires_at =
            subscriptions::now_ms() + subscription.lease_seconds.saturating_mul(1000);
        let out = subscription.clone();
        let raw = serde_json::to_vec(&list)?;
        meta.put(&mut *wtxn, subscriptions::meta_key(coll).as_bytes(), &raw)?;
        Ok(Some(out))
    }

    /// Deletes expired subscriptions from every collection.
    pub fn prune_expired_subscriptions_in(&self, wtxn: &mut RwTxn<'_>) -> Result<usize> {
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let now = subscriptions::now_ms();
        let mut keys = Vec::new();
        for item in meta.iter(&*wtxn)? {
            let (key, _) = item?;
            if std::str::from_utf8(key)
                .ok()
                .is_some_and(|key| key.starts_with("subscriptions:"))
            {
                keys.push(key.to_vec());
            }
        }
        let mut removed = 0usize;
        for key in keys {
            let Some(raw) = meta.get(&*wtxn, &key)? else {
                continue;
            };
            let mut list: Vec<Subscription> = serde_json::from_slice(raw)?;
            let before = list.len();
            list.retain(|subscription| !subscription.is_expired(now));
            if list.len() == before {
                continue;
            }
            removed += before - list.len();
            if list.is_empty() {
                meta.delete(&mut *wtxn, &key)?;
            } else {
                let raw = serde_json::to_vec(&list)?;
                meta.put(&mut *wtxn, &key, &raw)?;
            }
        }
        Ok(removed)
    }

    /// Deletes all expired subscriptions.
    pub fn prune_expired_subscriptions(&self) -> Result<usize> {
        let mut wtxn = self.write_txn()?;
        let removed = self.prune_expired_subscriptions_in(&mut wtxn)?;
        wtxn.commit()?;
        Ok(removed)
    }

    /// Lists subscriptions for one collection.
    pub fn list_subscriptions(&self, coll: &str) -> Result<Vec<Subscription>> {
        let rtxn = self.read_txn()?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let out = Self::subscriptions_from_ro(meta, &rtxn, coll)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Returns the automatic change-event configuration for a collection.
    pub fn collection_events(&self, name: &str) -> Result<EventConfig> {
        let rtxn = self.read_txn()?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let out = Self::events_from_ro(meta, &rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Reads event settings inside the writer transaction.
    pub fn collection_events_in_rw(&self, wtxn: &RwTxn<'_>, name: &str) -> Result<EventConfig> {
        Self::validate_name(name)?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(wtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        Self::events_from_rw(meta, wtxn, name)
    }

    // ---------------------------------------------------------------------
    // Streams: durable offsets and consumer groups.
    // ---------------------------------------------------------------------

    fn stream_key(name: &str) -> String {
        format!("{}{name}", crate::streams::STREAM_PREFIX)
    }

    fn stream_seq_key(name: &str) -> String {
        format!("{}{name}", crate::streams::STREAM_SEQ_PREFIX)
    }

    fn stream_coll_key(coll: &str) -> String {
        format!("stream:coll:{coll}")
    }

    /// Offsets reserved for a sharded write but not yet provably committed on
    /// their shard. Stored as a JSON array so one root transaction carries the
    /// whole in-flight set; the set is bounded by concurrent shard writes.
    fn stream_pending_key(name: &str) -> String {
        format!("stream:pending:{name}")
    }

    /// Highest offset that is safe to deliver to a consumer group.
    fn stream_published_key(name: &str) -> String {
        format!("stream:published:{name}")
    }

    /// Number of offsets abandoned because their shard write did not land.
    fn stream_gaps_key(name: &str) -> String {
        format!("stream:gaps:{name}")
    }

    fn stream_group_key(stream: &str, group: &str) -> String {
        format!("{}{stream}:{group}", crate::streams::GROUP_PREFIX)
    }

    /// Creates or replaces a stream definition and its offset index.
    pub fn set_stream(&self, def: &StreamDef) -> Result<()> {
        let mut wtxn = self.write_txn()?;
        self.set_stream_in(&mut wtxn, def)?;
        wtxn.commit()?;
        Ok(())
    }

    /// Creates or replaces a stream definition inside a writer transaction.
    pub fn set_stream_in(&self, wtxn: &mut RwTxn<'_>, def: &StreamDef) -> Result<()> {
        def.validate()?;
        let sharded = self.sharded_catalog_in(wtxn, &def.coll)?.is_some();
        if sharded && def.coll == crate::events::EVENTS_COLLECTION {
            // The automatic event writer writes into the root `_events`
            // collection in the same transaction as the data change. Sharded
            // `_events` needs its own global offset ordering and a co-location
            // decision first, so refuse instead of accepting a stream that the
            // automatic writer would bypass.
            return Err(Error::Query(
                "sharded `_events` cannot back a stream yet (sharded_events_stream_not_wired)"
                    .into(),
            ));
        }
        if !sharded {
            let Some(profile) = self.collection_profile_in_rw(wtxn, &def.coll)? else {
                return Err(Error::Query(format!(
                    "collection `{}` does not exist",
                    def.coll
                )));
            };
            // Time-series buckets and vault collections do not store `_seq` on
            // the documents this feature reads, so a stream over them would
            // silently deliver nothing (or the wrong rows). Reject instead of
            // lying.
            if profile != crate::vault::CollectionProfile::Standard {
                return Err(Error::Query(format!(
                    "collection `{}` cannot back a stream: only standard collections are supported",
                    def.coll
                )));
            }
            let collection = self.collection_in(wtxn, &def.coll)?;
            collection.create_index_fields_txn(
                wtxn,
                std::slice::from_ref(&def.seq_field),
                false,
                &[],
                false,
                false,
                None,
            )?;
        }
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let raw = serde_json::to_vec(def)?;
        meta.put(&mut *wtxn, Self::stream_key(&def.name).as_bytes(), &raw)?;
        // Reverse lookup used by the insert hot path: one key per collection.
        meta.put(
            &mut *wtxn,
            Self::stream_coll_key(&def.coll).as_bytes(),
            def.name.as_bytes(),
        )?;
        Ok(())
    }

    /// Removes a stream definition. Data and groups are left in place.
    pub fn drop_stream_in(&self, wtxn: &mut RwTxn<'_>, name: &str) -> Result<bool> {
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let existing = meta
            .get(&*wtxn, Self::stream_key(name).as_bytes())?
            .and_then(|raw| serde_json::from_slice::<StreamDef>(raw).ok());
        let existed = meta.delete(&mut *wtxn, Self::stream_key(name).as_bytes())?;
        if let Some(def) = existing {
            let owner = meta
                .get(&*wtxn, Self::stream_coll_key(&def.coll).as_bytes())?
                .and_then(|raw| std::str::from_utf8(raw).ok());
            if owner == Some(name) {
                meta.delete(&mut *wtxn, Self::stream_coll_key(&def.coll).as_bytes())?;
            }
        }
        Ok(existed)
    }

    /// Returns one stream definition.
    pub fn stream(&self, name: &str) -> Result<Option<StreamDef>> {
        let rtxn = self.read_txn()?;
        let out = self.stream_in(&rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Stream lookup inside an existing read transaction.
    pub fn stream_in(&self, rtxn: &RoTxn<'_>, name: &str) -> Result<Option<StreamDef>> {
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))?
        else {
            return Ok(None);
        };
        Ok(meta
            .get(rtxn, Self::stream_key(name).as_bytes())?
            .and_then(|raw| serde_json::from_slice(raw).ok()))
    }

    /// Stream lookup inside a writer transaction.
    pub fn stream_in_rw(&self, wtxn: &RwTxn<'_>, name: &str) -> Result<Option<StreamDef>> {
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(wtxn, Some(META_DB))?
        else {
            return Ok(None);
        };
        Ok(meta
            .get(wtxn, Self::stream_key(name).as_bytes())?
            .and_then(|raw| serde_json::from_slice(raw).ok()))
    }

    /// Returns the stream defined for a collection inside a read transaction.
    pub fn collection_stream_in(&self, rtxn: &RoTxn<'_>, coll: &str) -> Result<Option<StreamDef>> {
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))?
        else {
            return Ok(None);
        };
        let Some(name) = meta
            .get(rtxn, Self::stream_coll_key(coll).as_bytes())?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .map(str::to_string)
        else {
            return Ok(None);
        };
        self.stream_in(rtxn, &name)
    }

    /// Returns the stream defined for a collection, if any.
    pub fn collection_stream(&self, coll: &str) -> Result<Option<StreamDef>> {
        let rtxn = self.read_txn()?;
        let out = self.collection_stream_in(&rtxn, coll);
        rtxn.commit()?;
        out
    }

    /// Returns the stream defined for a collection, if any.
    ///
    /// This runs on the insert path, so it uses the reverse `stream:coll:<coll>`
    /// key instead of scanning every definition.
    pub fn collection_stream_in_rw(
        &self,
        wtxn: &RwTxn<'_>,
        coll: &str,
    ) -> Result<Option<StreamDef>> {
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(wtxn, Some(META_DB))?
        else {
            return Ok(None);
        };
        let Some(name) = meta
            .get(wtxn, Self::stream_coll_key(coll).as_bytes())?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .map(str::to_string)
        else {
            return Ok(None);
        };
        self.stream_in_rw(wtxn, &name)
    }

    /// Lists every stream definition.
    pub fn streams(&self) -> Result<Vec<StreamDef>> {
        let rtxn = self.read_txn()?;
        let out = self.streams_in(&rtxn)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Lists stream definitions inside a read transaction.
    pub fn streams_in(&self, rtxn: &RoTxn<'_>) -> Result<Vec<StreamDef>> {
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))?
        else {
            return Ok(Vec::new());
        };
        let prefix = crate::streams::STREAM_PREFIX.as_bytes();
        let mut out = Vec::new();
        for item in meta.iter(rtxn)? {
            let (key, value) = item?;
            if !key.starts_with(prefix)
                || key.starts_with(crate::streams::STREAM_SEQ_PREFIX.as_bytes())
                || key.starts_with(b"stream:coll:")
            {
                continue;
            }
            if let Ok(def) = serde_json::from_slice::<StreamDef>(value) {
                out.push(def);
            }
        }
        out.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(out)
    }

    /// Lists stream definitions inside a writer transaction.
    pub fn streams_in_rw(&self, wtxn: &RwTxn<'_>) -> Result<Vec<StreamDef>> {
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(wtxn, Some(META_DB))?
        else {
            return Ok(Vec::new());
        };
        let prefix = crate::streams::STREAM_PREFIX.as_bytes();
        let mut out = Vec::new();
        for item in meta.iter(wtxn)? {
            let (key, value) = item?;
            if !key.starts_with(prefix)
                || key.starts_with(crate::streams::STREAM_SEQ_PREFIX.as_bytes())
                || key.starts_with(b"stream:coll:")
            {
                continue;
            }
            if let Ok(def) = serde_json::from_slice::<StreamDef>(value) {
                out.push(def);
            }
        }
        Ok(out)
    }

    /// Highest offset allocated for a stream, or `0` when nothing was written.
    pub fn stream_head(&self, name: &str) -> Result<u64> {
        let rtxn = self.read_txn()?;
        let out = self.stream_head_in(&rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Highest offset a reader may observe, inside a read transaction.
    ///
    /// For a stream whose collection is **not** sharded the offset counter and
    /// the documents live in the same transaction, so the allocated head is the
    /// committed head. For a sharded collection the counter lives in this pinned
    /// root store while the documents live in per-shard environments, so the
    /// committed head is the *published* watermark: only offsets whose shard
    /// write is known to have landed may be handed to a consumer. Delivery
    /// above that watermark would turn a not-yet-committed write into a claimed
    /// and acknowledged range, i.e. a silently lost event.
    pub fn stream_head_in(&self, rtxn: &RoTxn<'_>, name: &str) -> Result<u64> {
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))?
        else {
            return Ok(0);
        };
        if let Some(def) = self.stream_in(rtxn, name)? {
            if Self::sharded_from_ro(meta, rtxn, &def.coll)?.is_some() {
                return Self::u64_meta(meta, rtxn, &Self::stream_published_key(name));
            }
        }
        Self::u64_meta(meta, rtxn, &Self::stream_seq_key(name))
    }

    fn u64_meta(meta: Database<Bytes, Bytes>, txn: &RoTxn<'_>, key: &str) -> Result<u64> {
        Ok(meta
            .get(txn, key.as_bytes())?
            .and_then(|raw| {
                std::str::from_utf8(raw)
                    .ok()
                    .and_then(|text| text.parse().ok())
            })
            .unwrap_or(0))
    }

    fn u64_meta_rw(meta: Database<Bytes, Bytes>, txn: &RwTxn<'_>, key: &str) -> Result<u64> {
        Ok(meta
            .get(txn, key.as_bytes())?
            .and_then(|raw| {
                std::str::from_utf8(raw)
                    .ok()
                    .and_then(|text| text.parse().ok())
            })
            .unwrap_or(0))
    }

    /// Offsets reserved for a sharded stream and not yet published.
    pub fn stream_pending(&self, name: &str) -> Result<Vec<u64>> {
        let rtxn = self.read_txn()?;
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
        else {
            return Ok(Vec::new());
        };
        let out = Self::pending_from_meta(meta, &rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Highest deliverable offset of a sharded stream (0 when nothing landed).
    pub fn stream_published(&self, name: &str) -> Result<u64> {
        let rtxn = self.read_txn()?;
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
        else {
            return Ok(0);
        };
        let out = Self::u64_meta(meta, &rtxn, &Self::stream_published_key(name))?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Offsets abandoned because their shard write did not land.
    ///
    /// A non-zero count means the global `_seq` has holes. Holes are reported,
    /// never hidden: an abandoned offset is skipped so the watermark can move,
    /// and the count is the honest record of the missing numbers.
    pub fn stream_seq_gaps(&self, name: &str) -> Result<u64> {
        let rtxn = self.read_txn()?;
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
        else {
            return Ok(0);
        };
        let out = Self::u64_meta(meta, &rtxn, &Self::stream_gaps_key(name))?;
        rtxn.commit()?;
        Ok(out)
    }

    fn pending_from_meta(
        meta: Database<Bytes, Bytes>,
        txn: &RoTxn<'_>,
        name: &str,
    ) -> Result<Vec<u64>> {
        Ok(meta
            .get(txn, Self::stream_pending_key(name).as_bytes())?
            .and_then(|raw| serde_json::from_slice::<Vec<u64>>(raw).ok())
            .unwrap_or_default())
    }

    fn pending_from_meta_rw(
        meta: Database<Bytes, Bytes>,
        txn: &RwTxn<'_>,
        name: &str,
    ) -> Result<Vec<u64>> {
        Ok(meta
            .get(txn, Self::stream_pending_key(name).as_bytes())?
            .and_then(|raw| serde_json::from_slice::<Vec<u64>>(raw).ok())
            .unwrap_or_default())
    }

    fn put_pending_in(
        &self,
        meta: Database<Bytes, Bytes>,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        pending: &[u64],
    ) -> Result<()> {
        if pending.is_empty() {
            meta.delete(&mut *wtxn, Self::stream_pending_key(name).as_bytes())?;
        } else {
            meta.put(
                &mut *wtxn,
                Self::stream_pending_key(name).as_bytes(),
                &serde_json::to_vec(pending)?,
            )?;
        }
        Ok(())
    }

    /// Reserves the next offset of a **sharded** stream.
    ///
    /// The counter and the reservation live in this pinned root store, in one
    /// transaction, so two concurrent shard writers can never receive the same
    /// number. The document is written to a shard afterwards, so the reservation
    /// is not yet deliverable; [`Self::publish_stream_seq_in`] moves the
    /// watermark once the outcome of that write is known.
    pub fn reserve_stream_seq_in(&self, wtxn: &mut RwTxn<'_>, name: &str) -> Result<u64> {
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let key = Self::stream_seq_key(name);
        let next = Self::u64_meta_rw(meta, wtxn, &key)? + 1;
        meta.put(&mut *wtxn, key.as_bytes(), next.to_string().as_bytes())?;
        let mut pending = Self::pending_from_meta_rw(meta, wtxn, name)?;
        pending.push(next);
        self.put_pending_in(meta, wtxn, name, &pending)?;
        Ok(next)
    }

    /// Publishes (or abandons) a reserved offset and returns the new watermark.
    ///
    /// `committed` must be true only when the document carrying this offset is
    /// verified to exist on its shard. An abandoned offset is counted as a gap
    /// and skipped: leaving it pending would stall the watermark forever, and
    /// publishing a document that does exist while abandoning its offset would
    /// hide that document from every future claim.
    pub fn publish_stream_seq_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        seq: u64,
        committed: bool,
    ) -> Result<u64> {
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let pending = Self::pending_from_meta_rw(meta, wtxn, name)?;
        let remaining: Vec<u64> = pending.into_iter().filter(|item| *item != seq).collect();
        self.put_pending_in(meta, wtxn, name, &remaining)?;
        if !committed {
            let gaps_key = Self::stream_gaps_key(name);
            let gaps = Self::u64_meta_rw(meta, wtxn, &gaps_key)?.saturating_add(1);
            meta.put(&mut *wtxn, gaps_key.as_bytes(), gaps.to_string().as_bytes())?;
        }
        let allocated = Self::u64_meta_rw(meta, wtxn, &Self::stream_seq_key(name))?;
        let published_key = Self::stream_published_key(name);
        let mut published = Self::u64_meta_rw(meta, wtxn, &published_key)?.min(allocated);
        while published < allocated && !remaining.contains(&(published + 1)) {
            published += 1;
        }
        meta.put(
            &mut *wtxn,
            published_key.as_bytes(),
            published.to_string().as_bytes(),
        )?;
        Ok(published)
    }

    /// Drops an abandoned reservation without moving the watermark past it.
    ///
    /// Used on the failure path *before* the write outcome is known to be a
    /// definite miss. It is the same operation as an abandoned publish but it
    /// keeps the gap accounting identical.
    pub fn abandon_stream_seq_in(&self, wtxn: &mut RwTxn<'_>, name: &str, seq: u64) -> Result<u64> {
        self.publish_stream_seq_in(wtxn, name, seq, false)
    }

    /// Allocated (not necessarily deliverable) offset counter of a sharded
    /// stream. Diagnostics only: delivery must use [`Self::stream_head_in`].
    pub fn stream_allocated_head(&self, name: &str) -> Result<u64> {
        let rtxn = self.read_txn()?;
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
        else {
            return Ok(0);
        };
        let out = Self::u64_meta(meta, &rtxn, &Self::stream_seq_key(name))?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Allocates the next offset for a stream inside a writer transaction.
    pub fn allocate_stream_seq_in(&self, wtxn: &mut RwTxn<'_>, name: &str) -> Result<u64> {
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let key = Self::stream_seq_key(name);
        let next = meta
            .get(&*wtxn, key.as_bytes())?
            .and_then(|raw| {
                std::str::from_utf8(raw)
                    .ok()
                    .and_then(|text| text.parse::<u64>().ok())
            })
            .unwrap_or(0)
            + 1;
        meta.put(&mut *wtxn, key.as_bytes(), next.to_string().as_bytes())?;
        Ok(next)
    }

    /// Reserves `count` offsets at once and returns the first one.
    ///
    /// A batch insert allocates its offsets in one meta write instead of one per
    /// document: the counter key is a hot page, and dirtying it once per batch
    /// instead of once per event removes a full page copy from every commit.
    pub fn allocate_stream_seq_range_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        count: u64,
    ) -> Result<u64> {
        if count == 0 {
            return Err(Error::Query("stream offset range must be non-empty".into()));
        }
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let key = Self::stream_seq_key(name);
        let current = meta
            .get(&*wtxn, key.as_bytes())?
            .and_then(|raw| {
                std::str::from_utf8(raw)
                    .ok()
                    .and_then(|text| text.parse::<u64>().ok())
            })
            .unwrap_or(0);
        let first = current + 1;
        let last = current
            .checked_add(count)
            .ok_or_else(|| Error::Query("stream offset overflow".into()))?;
        meta.put(&mut *wtxn, key.as_bytes(), last.to_string().as_bytes())?;
        Ok(first)
    }

    /// Raises the stream counter to at least `seq`.
    ///
    /// Replicas apply the primary's `_seq` values verbatim, so the local counter
    /// must follow them; otherwise a promoted replica would reissue offsets that
    /// already exist.
    pub fn observe_stream_seq_in(&self, wtxn: &mut RwTxn<'_>, name: &str, seq: u64) -> Result<()> {
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let key = Self::stream_seq_key(name);
        let current = meta
            .get(&*wtxn, key.as_bytes())?
            .and_then(|raw| {
                std::str::from_utf8(raw)
                    .ok()
                    .and_then(|text| text.parse::<u64>().ok())
            })
            .unwrap_or(0);
        if seq > current {
            meta.put(&mut *wtxn, key.as_bytes(), seq.to_string().as_bytes())?;
        }
        Ok(())
    }

    /// Returns one consumer group.
    pub fn stream_group(&self, stream: &str, group: &str) -> Result<Option<StreamGroup>> {
        let rtxn = self.read_txn()?;
        let out = self.stream_group_in(&rtxn, stream, group)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Consumer-group lookup inside a read transaction.
    pub fn stream_group_in(
        &self,
        rtxn: &RoTxn<'_>,
        stream: &str,
        group: &str,
    ) -> Result<Option<StreamGroup>> {
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))?
        else {
            return Ok(None);
        };
        Ok(meta
            .get(rtxn, Self::stream_group_key(stream, group).as_bytes())?
            .and_then(|raw| serde_json::from_slice(raw).ok()))
    }

    /// Consumer-group lookup inside a writer transaction.
    pub fn stream_group_in_rw(
        &self,
        wtxn: &RwTxn<'_>,
        stream: &str,
        group: &str,
    ) -> Result<Option<StreamGroup>> {
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(wtxn, Some(META_DB))?
        else {
            return Ok(None);
        };
        Ok(meta
            .get(wtxn, Self::stream_group_key(stream, group).as_bytes())?
            .and_then(|raw| serde_json::from_slice(raw).ok()))
    }

    /// Lists groups for one stream, or every group when `stream` is `None`.
    pub fn stream_groups(&self, stream: Option<&str>) -> Result<Vec<StreamGroup>> {
        let rtxn = self.read_txn()?;
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
        else {
            return Ok(Vec::new());
        };
        let prefix = crate::streams::GROUP_PREFIX.as_bytes();
        let mut out = Vec::new();
        for item in meta.iter(&rtxn)? {
            let (key, value) = item?;
            if !key.starts_with(prefix) {
                continue;
            }
            let Ok(group) = serde_json::from_slice::<StreamGroup>(value) else {
                continue;
            };
            if stream.is_some_and(|name| group.stream != name) {
                continue;
            }
            out.push(group);
        }
        out.sort_by(|left, right| {
            left.stream
                .cmp(&right.stream)
                .then_with(|| left.group.cmp(&right.group))
        });
        rtxn.commit()?;
        Ok(out)
    }

    /// Writes a consumer group inside a writer transaction.
    pub fn put_stream_group_in(&self, wtxn: &mut RwTxn<'_>, group: &StreamGroup) -> Result<()> {
        group.validate()?;
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let raw = serde_json::to_vec(group)?;
        meta.put(
            &mut *wtxn,
            Self::stream_group_key(&group.stream, &group.group).as_bytes(),
            &raw,
        )?;
        Ok(())
    }

    /// Creates a consumer group at the requested position.
    pub fn create_stream_group_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
        start: StartAt,
        max_attempts: u32,
    ) -> Result<StreamGroup> {
        crate::streams::validate_name(group, "group")?;
        if self.stream_in_rw(wtxn, stream)?.is_none() {
            return Err(Error::Query(format!("stream `{stream}` does not exist")));
        }
        if self.stream_group_in_rw(wtxn, stream, group)?.is_some() {
            return Err(Error::DuplicateKey(group.to_string()));
        }
        let head = self.stream_head_in(wtxn, stream)?;
        let committed = match start {
            StartAt::Latest => head,
            StartAt::Earliest => 0,
            StartAt::Seq(seq) => {
                if seq > head {
                    return Err(Error::Query(format!(
                        "start offset {seq} is past the stream head {head}"
                    )));
                }
                seq
            }
        };
        let mut out = StreamGroup::new(stream, group, committed);
        out.max_attempts = max_attempts.max(1);
        out.touch();
        self.put_stream_group_in(wtxn, &out)?;
        Ok(out)
    }

    /// Moves a group and clears its in-flight batch.
    /// Pauses or resumes delivery for one group.
    ///
    /// The committed offset is left alone: resuming redelivers exactly the ranges
    /// that were in flight, which is why `seek` requires a paused group.
    pub fn set_stream_group_paused_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
        paused: bool,
    ) -> Result<StreamGroup> {
        let mut current = self
            .stream_group_in_rw(wtxn, stream, group)?
            .ok_or_else(|| {
                Error::Query(format!("stream group `{stream}:{group}` does not exist"))
            })?;
        if current.paused != paused {
            current.paused = paused;
            current.touch();
            self.put_stream_group_in(wtxn, &current)?;
        }
        Ok(current)
    }

    /// Changes the attempt budget of an existing group.
    ///
    /// In-flight leases keep the budget they were claimed with; the new value
    /// applies to ranges claimed afterwards.
    pub fn update_stream_group_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
        max_attempts: Option<u32>,
    ) -> Result<StreamGroup> {
        let mut current = self
            .stream_group_in_rw(wtxn, stream, group)?
            .ok_or_else(|| {
                Error::Query(format!("stream group `{stream}:{group}` does not exist"))
            })?;
        if let Some(max_attempts) = max_attempts {
            if max_attempts == 0 {
                return Err(Error::Query("max_attempts must be positive".into()));
            }
            if current.max_attempts != max_attempts {
                current.max_attempts = max_attempts;
                current.touch();
                self.put_stream_group_in(wtxn, &current)?;
            }
        }
        Ok(current)
    }

    /// Moves a paused group's offset, discarding its in-flight leases.
    ///
    /// `reset_stream_group_in` does the same thing without the pause requirement;
    /// `seek` is the operator-facing verb and refuses to run on a live group,
    /// because dropping leases underneath running members loses their work
    /// silently.
    pub fn seek_stream_group_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
        to: ResetTo,
    ) -> Result<StreamGroup> {
        let current = self
            .stream_group_in_rw(wtxn, stream, group)?
            .ok_or_else(|| {
                Error::Query(format!("stream group `{stream}:{group}` does not exist"))
            })?;
        if !current.paused {
            // Same code as a paused group refusing work: both mean "the group's
            // lifecycle is controlled by an operator right now".
            return Err(Error::StreamPaused(format!(
                "group `{stream}:{group}` must be paused before seeking"
            )));
        }
        self.reset_stream_group_in(wtxn, stream, group, to)
    }

    pub fn reset_stream_group_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
        to: ResetTo,
    ) -> Result<StreamGroup> {
        let mut current = self
            .stream_group_in_rw(wtxn, stream, group)?
            .ok_or_else(|| {
                Error::Query(format!("stream group `{stream}:{group}` does not exist"))
            })?;
        let head = self.stream_head_in(wtxn, stream)?;
        current.committed_seq = match to {
            // Resume from the oldest event retention left behind, so resetting a
            // truncated group does not immediately fail again.
            ResetTo::Earliest => self
                .stream_oldest_seq_in(wtxn, stream)?
                .map_or(0, |oldest| oldest.saturating_sub(1)),
            ResetTo::Latest => head,
            ResetTo::Seq(seq) => {
                if seq > head {
                    return Err(Error::Query(format!(
                        "reset offset {seq} is past the stream head {head}"
                    )));
                }
                seq
            }
        };
        current.truncated_below = None;
        current.next_seq = current.committed_seq;
        current.touch();
        self.clear_stream_leases_in(wtxn, stream, group)?;
        self.put_stream_group_in(wtxn, &current)?;
        Ok(current)
    }

    /// Deletes a group and its offset.
    pub fn delete_stream_group_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
    ) -> Result<bool> {
        // A recreated group must not inherit the previous group's batches: drop
        // its leases and dead letters together with the offset.
        self.clear_stream_leases_in(wtxn, stream, group)?;
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        Ok(meta.delete(&mut *wtxn, Self::stream_group_key(stream, group).as_bytes())?)
    }

    /// Deletes a group, its offset, its leases, and its dead letters.
    pub fn delete_stream_group(&self, stream: &str, group: &str) -> Result<bool> {
        let mut wtxn = self.write_txn()?;
        let out = self.delete_stream_group_in(&mut wtxn, stream, group)?;
        wtxn.commit()?;
        Ok(out)
    }

    /// Creates a consumer group in its own transaction.
    pub fn create_stream_group(
        &self,
        stream: &str,
        group: &str,
        start: StartAt,
    ) -> Result<StreamGroup> {
        self.create_stream_group_with_attempts(stream, group, start, 5)
    }

    /// Creates a consumer group with an explicit redelivery budget.
    pub fn create_stream_group_with_attempts(
        &self,
        stream: &str,
        group: &str,
        start: StartAt,
        max_attempts: u32,
    ) -> Result<StreamGroup> {
        let mut wtxn = self.write_txn()?;
        let out = self.create_stream_group_in(&mut wtxn, stream, group, start, max_attempts)?;
        wtxn.commit()?;
        Ok(out)
    }

    /// Moves a group offset in its own transaction.
    pub fn reset_stream_group(
        &self,
        stream: &str,
        group: &str,
        to: ResetTo,
    ) -> Result<StreamGroup> {
        let mut wtxn = self.write_txn()?;
        let out = self.reset_stream_group_in(&mut wtxn, stream, group, to)?;
        wtxn.commit()?;
        Ok(out)
    }

    /// Claims the next batch for a member, in its own transaction.
    pub fn claim_stream_lease(
        &self,
        stream: &str,
        group: &str,
        member: &str,
        limit: usize,
        lease_ms: u64,
    ) -> Result<Option<StreamLease>> {
        let mut wtxn = self.write_txn()?;
        match self.claim_stream_lease_in(&mut wtxn, stream, group, member, limit, lease_ms) {
            Ok(lease) => {
                wtxn.commit()?;
                Ok(lease)
            }
            Err(error) => {
                // Keep the `truncated_below` marker written on the error path.
                let _ = wtxn.commit();
                Err(error)
            }
        }
    }

    /// Acknowledges a batch in its own transaction.
    pub fn ack_stream_lease(
        &self,
        stream: &str,
        group: &str,
        lease_id: &str,
        seq: u64,
    ) -> Result<StreamLease> {
        let mut wtxn = self.write_txn()?;
        let out = self.ack_stream_lease_in(&mut wtxn, stream, group, lease_id, seq)?;
        wtxn.commit()?;
        Ok(out)
    }

    /// Releases a batch for redelivery in its own transaction.
    pub fn nack_stream_lease(
        &self,
        stream: &str,
        group: &str,
        lease_id: &str,
        retry_in_ms: u64,
    ) -> Result<StreamLease> {
        let mut wtxn = self.write_txn()?;
        let out = self.nack_stream_lease_in(&mut wtxn, stream, group, lease_id, retry_in_ms)?;
        wtxn.commit()?;
        Ok(out)
    }

    fn stream_lease_key(stream: &str, group: &str, from_seq: u64) -> String {
        format!(
            "{}{stream}:{group}:{from_seq:020}",
            crate::streams::LEASE_PREFIX
        )
    }

    fn stream_dead_key(stream: &str, group: &str, from_seq: u64) -> String {
        format!(
            "{}{stream}:{group}:{from_seq:020}",
            crate::streams::DEAD_PREFIX
        )
    }

    fn put_stream_lease_in(&self, wtxn: &mut RwTxn<'_>, lease: &StreamLease) -> Result<()> {
        lease.validate()?;
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let raw = serde_json::to_vec(lease)?;
        meta.put(
            &mut *wtxn,
            Self::stream_lease_key(&lease.stream, &lease.group, lease.from_seq).as_bytes(),
            &raw,
        )?;
        Ok(())
    }

    fn put_stream_dead_in(&self, wtxn: &mut RwTxn<'_>, lease: &StreamLease) -> Result<()> {
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let raw = serde_json::to_vec(lease)?;
        meta.put(
            &mut *wtxn,
            Self::stream_dead_key(&lease.stream, &lease.group, lease.from_seq).as_bytes(),
            &raw,
        )?;
        Ok(())
    }

    fn delete_stream_lease_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
        from_seq: u64,
    ) -> Result<()> {
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        meta.delete(
            &mut *wtxn,
            Self::stream_lease_key(stream, group, from_seq).as_bytes(),
        )?;
        Ok(())
    }

    /// Reads one lease record.
    pub fn stream_lease(
        &self,
        stream: &str,
        group: &str,
        from_seq: u64,
    ) -> Result<Option<StreamLease>> {
        let rtxn = self.read_txn()?;
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
        else {
            return Ok(None);
        };
        let out = meta
            .get(
                &rtxn,
                Self::stream_lease_key(stream, group, from_seq).as_bytes(),
            )?
            .and_then(|raw| serde_json::from_slice(raw).ok());
        rtxn.commit()?;
        Ok(out)
    }

    /// Lists in-flight and pending batches of one group.
    /// Cheap read-only check used to avoid an empty write transaction when a
    /// consumer long-polls a caught-up group.
    ///
    /// Returns `true` when a claim would make progress: an expired lease is
    /// waiting for recovery, a released range is waiting for redelivery, or
    /// unpublished events exist above the committed offset.
    pub fn stream_claim_ready(&self, stream: &str, group: &str) -> Result<bool> {
        let rtxn = self.read_txn()?;
        let Some(group_row) = self.stream_group_in(&rtxn, stream, group)? else {
            // Let the writer raise the real "group does not exist" error instead
            // of silently reporting a caught-up group.
            return Ok(true);
        };
        if group_row.paused {
            // A long-poll must not wake, open a write transaction and run
            // recovery just to be told the group is paused.
            return Ok(false);
        }
        let now = crate::streams::now_ms();
        let leases = self.stream_leases_in(&rtxn, stream, group)?;
        let ready = leases.iter().any(|lease| {
            (lease.status == crate::streams::LeaseStatus::Available && lease.lease_until <= now)
                || lease.is_expired(now)
        }) || {
            let leased_through = leases.iter().map(|lease| lease.to_seq).max().unwrap_or(0);
            let next_seq = group_row
                .committed_seq
                .max(leased_through)
                .saturating_add(1);
            let head = self.stream_head_in(&rtxn, stream)?;
            next_seq <= head
        };
        rtxn.commit()?;
        Ok(ready)
    }

    pub fn stream_leases(&self, stream: &str, group: &str) -> Result<Vec<StreamLease>> {
        let rtxn = self.read_txn()?;
        let out = self.stream_leases_in(&rtxn, stream, group)?;
        rtxn.commit()?;
        Ok(out)
    }

    fn stream_leases_in(
        &self,
        rtxn: &RoTxn<'_>,
        stream: &str,
        group: &str,
    ) -> Result<Vec<StreamLease>> {
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))?
        else {
            return Ok(Vec::new());
        };
        let prefix = format!("{}{stream}:{group}:", crate::streams::LEASE_PREFIX);
        let mut out = Vec::new();
        for item in meta.iter(rtxn)? {
            let (key, value) = item?;
            if !key.starts_with(prefix.as_bytes()) {
                continue;
            }
            if let Ok(lease) = serde_json::from_slice::<StreamLease>(value) {
                out.push(lease);
            }
        }
        out.sort_by_key(|lease| lease.from_seq);
        Ok(out)
    }

    fn stream_leases_in_rw(
        &self,
        wtxn: &RwTxn<'_>,
        stream: &str,
        group: &str,
    ) -> Result<Vec<StreamLease>> {
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(wtxn, Some(META_DB))?
        else {
            return Ok(Vec::new());
        };
        let prefix = format!("{}{stream}:{group}:", crate::streams::LEASE_PREFIX);
        let mut out = Vec::new();
        for item in meta.iter(wtxn)? {
            let (key, value) = item?;
            if !key.starts_with(prefix.as_bytes()) {
                continue;
            }
            if let Ok(lease) = serde_json::from_slice::<StreamLease>(value) {
                out.push(lease);
            }
        }
        out.sort_by_key(|lease| lease.from_seq);
        Ok(out)
    }

    /// Lists dead-lettered batches, optionally for one group.
    pub fn stream_dead_letters(
        &self,
        stream: Option<&str>,
        group: Option<&str>,
    ) -> Result<Vec<StreamLease>> {
        let rtxn = self.read_txn()?;
        let Some(meta) = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
        else {
            return Ok(Vec::new());
        };
        let prefix = crate::streams::DEAD_PREFIX.as_bytes();
        let mut out = Vec::new();
        for item in meta.iter(&rtxn)? {
            let (key, value) = item?;
            if !key.starts_with(prefix) {
                continue;
            }
            let Ok(dead) = serde_json::from_slice::<StreamLease>(value) else {
                continue;
            };
            if stream.is_some_and(|name| dead.stream != name) {
                continue;
            }
            if group.is_some_and(|name| dead.group != name) {
                continue;
            }
            out.push(dead);
        }
        out.sort_by_key(|lease| (lease.stream.clone(), lease.group.clone(), lease.from_seq));
        rtxn.commit()?;
        Ok(out)
    }

    /// Drops the node-local leases of one group without touching its committed
    /// offset.
    ///
    /// Leases are ownership records for the node that handed them out, not
    /// cluster state; a node that takes a group over (promotion, restart with a
    /// copied data directory) must clear them so the ranges are claimed again
    /// instead of being skipped. Returns the number of leases removed.
    pub fn clear_stream_leases(&self, stream: &str, group: &str) -> Result<usize> {
        let mut wtxn = self.write_txn()?;
        let count = self.stream_leases_in_rw(&wtxn, stream, group)?.len();
        self.clear_stream_leases_in(&mut wtxn, stream, group)?;
        wtxn.commit()?;
        Ok(count)
    }

    fn clear_stream_leases_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
    ) -> Result<()> {
        for lease in self.stream_leases_in_rw(wtxn, stream, group)? {
            self.delete_stream_lease_in(wtxn, stream, group, lease.from_seq)?;
        }
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let prefix = format!("{}{stream}:{group}:", crate::streams::DEAD_PREFIX);
        let keys: Vec<Vec<u8>> = meta
            .iter(&*wtxn)?
            .filter_map(|item| {
                let (key, _) = item.ok()?;
                key.starts_with(prefix.as_bytes()).then(|| key.to_vec())
            })
            .collect();
        for key in keys {
            meta.delete(&mut *wtxn, &key)?;
        }
        Ok(())
    }

    /// Advances `committed_seq` across every contiguous finished batch.
    fn advance_stream_committed_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        group: &mut StreamGroup,
    ) -> Result<()> {
        loop {
            let next = group.committed_seq.saturating_add(1);
            let ready = self
                .stream_leases_in_rw(wtxn, &group.stream, &group.group)?
                .into_iter()
                .find(|lease| {
                    lease.from_seq == next && lease.status == crate::streams::LeaseStatus::Done
                });
            let Some(lease) = ready else {
                break;
            };
            group.committed_seq = lease.to_seq;
            group.touch();
            self.delete_stream_lease_in(wtxn, &group.stream, &group.group, lease.from_seq)?;
        }
        self.put_stream_group_in(wtxn, group)?;
        Ok(())
    }

    fn finish_stream_lease_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        lease: &mut StreamLease,
        dead: bool,
        error: Option<String>,
    ) -> Result<()> {
        lease.status = crate::streams::LeaseStatus::Done;
        lease.lease_id = None;
        lease.member = None;
        lease.lease_until = 0;
        lease.error = error;
        lease.touch();
        // A dead-lettered range stays in the lease table marked `Done` so the
        // committed offset can advance across it; the dead record keeps it for
        // inspection and manual retry.
        if dead {
            self.put_stream_dead_in(wtxn, lease)?;
        }
        self.put_stream_lease_in(wtxn, lease)?;
        Ok(())
    }

    /// Runs the expiry janitor over every stream and group, in its own
    /// transactions.
    ///
    /// Returns `(groups_scanned, leases_recovered)`. Expired leases are requeued
    /// or dead-lettered even when no member is currently claiming, so a crashed
    /// worker surfaces in the dead-letter and stats views on the maintenance
    /// tick.
    pub fn recover_stream_leases(&self) -> Result<(usize, usize)> {
        let mut groups = 0usize;
        let mut recovered = 0usize;
        for def in self.streams()? {
            for group in self.stream_groups(Some(&def.name))? {
                let mut wtxn = self.write_txn()?;
                let (count, _dead) =
                    self.recover_stream_leases_in(&mut wtxn, &def.name, &group.group)?;
                wtxn.commit()?;
                groups += 1;
                recovered += count;
            }
        }
        Ok((groups, recovered))
    }

    /// Requeues or dead-letters every expired lease of one group.
    /// Returns `(recovered, dead_lettered)`; the dead leases are the ranges
    /// that crossed `max_attempts` and must be replicated as dead records.
    pub fn recover_stream_leases_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
    ) -> Result<(usize, Vec<StreamLease>)> {
        // A paused group is frozen: the operator asked for it to stop, and
        // recovering (or dead-lettering) an expired lease behind their back would
        // move the committed offset and make "resume redelivers exactly the
        // in-flight ranges" false. The lease stays expired and is dealt with on
        // resume, by the same recovery pass.
        if self
            .stream_group_in_rw(wtxn, stream, group)?
            .is_some_and(|group| group.paused)
        {
            return Ok((0, Vec::new()));
        }
        let now = crate::streams::now_ms();
        let mut recovered = 0;
        let mut dead_leases = Vec::new();
        let mut dead_range: Option<(u64, u64)> = None;
        for mut lease in self.stream_leases_in_rw(wtxn, stream, group)? {
            // An `Available` range whose budget is spent can never be delivered
            // again — claiming it would only add an attempt that is already over
            // the limit. That state is reachable: a nack on a paused group requeues
            // without dead-lettering, so the budget has to be judged here, when
            // the group is no longer frozen.
            let parked_and_exhausted = lease.status == crate::streams::LeaseStatus::Available
                && lease.attempts >= lease.max_attempts;
            if !lease.is_expired(now) && !parked_and_exhausted {
                continue;
            }
            recovered += 1;
            if lease.attempts >= lease.max_attempts {
                dead_range = Some((lease.from_seq, lease.to_seq));
                let reason = if parked_and_exhausted {
                    "attempts exhausted"
                } else {
                    "lease expired"
                };
                self.finish_stream_lease_in(wtxn, &mut lease, true, Some(reason.to_string()))?;
                dead_leases.push(lease.clone());
            } else {
                lease.status = crate::streams::LeaseStatus::Available;
                lease.lease_id = None;
                lease.member = None;
                lease.lease_until = 0;
                lease.touch();
                self.put_stream_lease_in(wtxn, &lease)?;
            }
        }
        if dead_range.is_some() {
            if let Some(mut group_row) = self.stream_group_in_rw(wtxn, stream, group)? {
                self.advance_stream_committed_in(wtxn, &mut group_row)?;
            }
        }
        Ok((recovered, dead_leases))
    }

    /// Claims a contiguous batch for a member.
    ///
    /// Pending ranges are handed out before new offsets are allocated, so a
    /// redelivery keeps the original range and its attempt counter. Returns
    /// `None` when the group is caught up.
    pub fn claim_stream_lease_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
        member: &str,
        limit: usize,
        lease_ms: u64,
    ) -> Result<Option<StreamLease>> {
        let mut dead = Vec::new();
        self.claim_stream_lease_in_with_dead(
            wtxn, stream, group, member, limit, lease_ms, &mut dead,
        )
    }

    /// Same as [`Store::claim_stream_lease_in`], also returning any ranges that
    /// expired into dead letters while recovering, so the writer can replicate
    /// those dead records.
    #[allow(clippy::too_many_arguments)]
    pub fn claim_stream_lease_in_with_dead(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
        member: &str,
        limit: usize,
        lease_ms: u64,
        dead: &mut Vec<StreamLease>,
    ) -> Result<Option<StreamLease>> {
        if self.stream_group_in_rw(wtxn, stream, group)?.is_none() {
            return Err(Error::Query(format!(
                "stream group `{stream}:{group}` does not exist"
            )));
        }
        // Refuse before recovery, not after: recovery can dead-letter an expired
        // lease and advance the offset, which is exactly what a paused group must
        // not do while it is frozen.
        if self
            .stream_group_in_rw(wtxn, stream, group)?
            .is_some_and(|group| group.paused)
        {
            return Err(Error::StreamPaused(format!(
                "group `{stream}:{group}` is paused"
            )));
        }
        // Recover first: it can advance the committed offset across freshly
        // dead-lettered ranges, and this claim must not write a stale group row
        // back over that advance.
        let (_, dead_now) = self.recover_stream_leases_in(wtxn, stream, group)?;
        dead.extend(dead_now);
        let mut group_row = self
            .stream_group_in_rw(wtxn, stream, group)?
            .ok_or_else(|| {
                Error::Query(format!("stream group `{stream}:{group}` does not exist"))
            })?;
        if group_row.paused {
            return Err(Error::StreamPaused(format!(
                "group `{stream}:{group}` is paused"
            )));
        }
        if let Some(below) = group_row.truncated_below {
            if group_row.committed_seq < below {
                return Err(Error::StreamTruncated(format!(
                    "group `{stream}:{group}` fell behind the retained window at offset {below}"
                )));
            }
        }
        // The never-delivered offset is derived from *durable* state (the
        // committed offset) plus the leases that exist on this node, never from
        // the cached `next_seq`. Leases are node-local, so after a failover a
        // promoted replica must resume from `committed_seq + 1` and redeliver
        // ranges that the previous primary had claimed but never committed.
        let leases = self.stream_leases_in_rw(wtxn, stream, group)?;
        let leased_through = leases.iter().map(|lease| lease.to_seq).max().unwrap_or(0);
        let next_seq = group_row
            .committed_seq
            .max(leased_through)
            .saturating_add(1);

        // The oldest surviving event decides whether the next offset to deliver
        // still exists; retention may have run without touching this group. An
        // empty window (everything pruned) still truncates a group that has
        // offsets left to read.
        let head = self.stream_head_in(wtxn, stream)?;
        if next_seq <= head {
            let oldest = self.stream_oldest_seq_in(wtxn, stream)?;
            let crossed = match oldest {
                Some(oldest) => oldest > next_seq,
                // No events survive, so nothing can be delivered below the head.
                None => true,
            };
            if crossed {
                let below = oldest.unwrap_or_else(|| head.saturating_add(1));
                group_row.truncated_below = Some(below);
                group_row.truncations = group_row.truncations.saturating_add(1);
                group_row.touch();
                self.put_stream_group_in(wtxn, &group_row)?;
                return Err(Error::StreamTruncated(format!(
                    "group `{stream}:{group}` fell behind the retained window at offset {below}"
                )));
            }
        }
        if group_row.next_seq != next_seq.saturating_sub(1) {
            group_row.next_seq = next_seq.saturating_sub(1);
        }
        let now = crate::streams::now_ms();
        let lease_until = now.saturating_add(lease_ms.max(1_000));

        let pending = leases
            .iter()
            .find(|lease| {
                lease.status == crate::streams::LeaseStatus::Available && lease.lease_until <= now
            })
            .cloned();
        if let Some(mut lease) = pending {
            group_row.redeliveries = group_row.redeliveries.saturating_add(1);
            group_row.touch();
            self.put_stream_group_in(wtxn, &group_row)?;
            lease.attempts += 1;
            lease.status = crate::streams::LeaseStatus::Leased;
            lease.lease_id = Some(crate::events::new_event_id());
            lease.member = Some(member.to_string());
            lease.lease_until = lease_until;
            lease.error = None;
            lease.touch();
            self.put_stream_lease_in(wtxn, &lease)?;
            return Ok(Some(lease));
        }

        let from = next_seq;
        if from > head {
            return Ok(None);
        }
        let to = head.min(from.saturating_add(limit.max(1) as u64 - 1));
        let mut lease = StreamLease::new(stream, group, from, to, group_row.max_attempts);
        lease.attempts = 1;
        lease.status = crate::streams::LeaseStatus::Leased;
        lease.lease_id = Some(crate::events::new_event_id());
        lease.member = Some(member.to_string());
        lease.lease_until = lease_until;
        group_row.next_seq = to;
        group_row.touch();
        self.put_stream_group_in(wtxn, &group_row)?;
        self.put_stream_lease_in(wtxn, &lease)?;
        Ok(Some(lease))
    }

    /// Acknowledges a batch and advances the committed offset when the prefix
    /// is contiguous.
    pub fn ack_stream_lease_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
        lease_id: &str,
        seq: u64,
    ) -> Result<StreamLease> {
        let mut group_row = self
            .stream_group_in_rw(wtxn, stream, group)?
            .ok_or_else(|| {
                Error::Query(format!("stream group `{stream}:{group}` does not exist"))
            })?;
        // A paused group finishes nothing: the operator asked for it to stop, and
        // accepting the commit anyway would let a batch land between the pause and
        // the seek that follows it. The lease survives, so resuming (or seeking)
        // decides what happens to the work.
        if group_row.paused {
            return Err(Error::StreamPaused(format!(
                "group `{stream}:{group}` is paused"
            )));
        }
        let mut lease = self
            .stream_leases_in_rw(wtxn, stream, group)?
            .into_iter()
            .find(|lease| lease.lease_id.as_deref() == Some(lease_id))
            .ok_or_else(|| Error::StaleLease(format!("no batch is leased under `{lease_id}`")))?;
        if lease.status != crate::streams::LeaseStatus::Leased {
            return Err(Error::StaleLease(format!(
                "batch {}..={} is not leased",
                lease.from_seq, lease.to_seq
            )));
        }
        // A batch is acknowledged as a whole: a partial ack inside the range
        // would mark the whole range done and silently drop the rest.
        if seq != lease.to_seq {
            return Err(Error::CommitOutOfOrder(format!(
                "offset {seq} is not the end of the leased range {}..={}",
                lease.from_seq, lease.to_seq
            )));
        }
        if seq < group_row.committed_seq {
            // A batch retried from the dead-letter queue can sit below the
            // committed offset because the group advanced while it was dead.
            // Acknowledge the replay and drop the lease; the offset is already
            // past it.
            if lease.retried {
                lease.status = crate::streams::LeaseStatus::Done;
                lease.lease_id = None;
                lease.member = None;
                lease.lease_until = 0;
                lease.touch();
                self.delete_stream_lease_in(wtxn, stream, group, lease.from_seq)?;
                return Ok(lease);
            }
            return Err(Error::CommitOutOfOrder(format!(
                "offset {seq} is below the committed offset {}",
                group_row.committed_seq
            )));
        }
        lease.status = crate::streams::LeaseStatus::Done;
        lease.lease_id = None;
        lease.member = None;
        lease.lease_until = 0;
        lease.touch();
        self.put_stream_lease_in(wtxn, &lease)?;
        self.advance_stream_committed_in(wtxn, &mut group_row)?;
        Ok(lease)
    }

    /// Releases a batch for redelivery, or dead-letters it once attempts are
    /// exhausted.
    pub fn nack_stream_lease_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
        lease_id: &str,
        retry_in_ms: u64,
    ) -> Result<StreamLease> {
        let mut group_row = self
            .stream_group_in_rw(wtxn, stream, group)?
            .ok_or_else(|| {
                Error::Query(format!("stream group `{stream}:{group}` does not exist"))
            })?;
        let mut lease = self
            .stream_leases_in_rw(wtxn, stream, group)?
            .into_iter()
            .find(|lease| lease.lease_id.as_deref() == Some(lease_id))
            .ok_or_else(|| Error::StaleLease(format!("no batch is leased under `{lease_id}`")))?;
        // A paused group can still be nacked: a member that cannot finish a batch
        // must be able to hand it back. It must not be *dead-lettered* though,
        // because that advances the committed offset while the operator believes
        // the group is stopped. The range goes back to the queue and is judged on
        // resume.
        if group_row.paused {
            lease.status = crate::streams::LeaseStatus::Available;
            lease.lease_id = None;
            lease.member = None;
            lease.lease_until = crate::streams::now_ms().saturating_add(retry_in_ms);
            lease.error = Some("nacked while paused".to_string());
            lease.touch();
            self.put_stream_lease_in(wtxn, &lease)?;
            return Ok(lease);
        }
        if lease.attempts >= lease.max_attempts {
            self.finish_stream_lease_in(
                wtxn,
                &mut lease,
                true,
                Some("attempts exhausted".to_string()),
            )?;
            self.advance_stream_committed_in(wtxn, &mut group_row)?;
            return Ok(lease);
        }
        lease.status = crate::streams::LeaseStatus::Available;
        lease.lease_id = None;
        lease.member = None;
        lease.lease_until = crate::streams::now_ms().saturating_add(retry_in_ms);
        lease.touch();
        self.put_stream_lease_in(wtxn, &lease)?;
        Ok(lease)
    }

    /// Moves a dead letter back into the redelivery queue, in its own transaction.
    pub fn retry_stream_dead(&self, stream: &str, group: &str, from_seq: u64) -> Result<bool> {
        let mut wtxn = self.write_txn()?;
        let out = self.retry_stream_dead_in(&mut wtxn, stream, group, from_seq)?;
        wtxn.commit()?;
        Ok(out)
    }

    /// Drops a dead letter, in its own transaction.
    pub fn drop_stream_dead(&self, stream: &str, group: &str, from_seq: u64) -> Result<bool> {
        let mut wtxn = self.write_txn()?;
        let out = self.drop_stream_dead_in(&mut wtxn, stream, group, from_seq)?;
        wtxn.commit()?;
        Ok(out)
    }

    /// Moves a dead letter back into the redelivery queue.
    pub fn retry_stream_dead_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
        from_seq: u64,
    ) -> Result<bool> {
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let key = Self::stream_dead_key(stream, group, from_seq);
        let Some(raw) = meta.get(&*wtxn, key.as_bytes())? else {
            return Ok(false);
        };
        let mut lease: StreamLease = serde_json::from_slice(raw)?;
        meta.delete(&mut *wtxn, key.as_bytes())?;
        lease.status = crate::streams::LeaseStatus::Available;
        lease.attempts = 0;
        lease.lease_id = None;
        lease.member = None;
        lease.lease_until = 0;
        lease.error = None;
        lease.retried = true;
        lease.touch();
        self.put_stream_lease_in(wtxn, &lease)?;
        Ok(true)
    }

    /// Drops a dead letter without reprocessing it.
    pub fn drop_stream_dead_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        group: &str,
        from_seq: u64,
    ) -> Result<bool> {
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        Ok(meta.delete(
            &mut *wtxn,
            Self::stream_dead_key(stream, group, from_seq).as_bytes(),
        )?)
    }

    /// Oldest `_seq` still stored in a stream collection.
    fn stream_oldest_seq_in(&self, wtxn: &RwTxn<'_>, coll: &str) -> Result<Option<u64>> {
        if self.sharded_catalog(coll)?.is_some() {
            // Sharded stream documents live in per-shard environments whose
            // handles are owned by the daemon cache. The root cannot reopen
            // them read-only while the writer holds the shard environments.
            // P0 sharded retention is disabled, so the first possible offset
            // remains 1 and does not falsely report a truncated window.
            return Ok(Some(1));
        }
        let collection = self.collection(coll)?;
        let docs = collection.find_in(
            wtxn,
            &crate::collection::FindQuery {
                // Documents written before the stream was defined have no
                // `_seq` and must not be mistaken for "nothing is retained".
                filter: serde_json::json!({crate::streams::SEQ_FIELD: {"$gt": 0}}),
                projection: Some(serde_json::json!({"_seq": 1})),
                sort: vec![(crate::streams::SEQ_FIELD.to_string(), 1)],
                skip: 0,
                limit: Some(1),
                comment: None,
                max_time_ms: None,
                hint: None,
            },
        )?;
        Ok(docs
            .first()
            .and_then(|doc| doc.get(crate::streams::SEQ_FIELD))
            .and_then(Value::as_u64))
    }

    /// Newest surviving `_seq` for a collection, if any.
    fn stream_newest_seq_in(&self, wtxn: &RwTxn<'_>, coll: &str) -> Result<Option<u64>> {
        let collection = self.collection(coll)?;
        let docs = collection.find_in(
            wtxn,
            &crate::collection::FindQuery {
                filter: serde_json::json!({crate::streams::SEQ_FIELD: {"$gt": 0}}),
                projection: Some(serde_json::json!({"_seq": 1})),
                sort: vec![(crate::streams::SEQ_FIELD.to_string(), -1)],
                skip: 0,
                limit: Some(1),
                comment: None,
                max_time_ms: None,
                hint: None,
            },
        )?;
        Ok(docs
            .first()
            .and_then(|doc| doc.get(crate::streams::SEQ_FIELD))
            .and_then(Value::as_u64))
    }

    /// Highest `_seq` that is provably older than `max_age_ms`.
    ///
    /// Walks the `_seq` index forward from the oldest surviving event for at
    /// most one prune batch and stops at the first event that is *not* older
    /// than the cutoff. Out-of-order timestamps, a missing `created_at`, and a
    /// deleted head therefore block the boundary instead of widening it, so a
    /// retention pass can never delete an event that might still be fresh.
    /// Cost is bounded by the batch size, not by the stream length.
    fn stream_age_limit_in(
        &self,
        wtxn: &RwTxn<'_>,
        def: &StreamDef,
        batch: usize,
    ) -> Result<Option<u64>> {
        let Some(max_age_ms) = def.retention.max_age_ms else {
            return Ok(None);
        };
        let cutoff = crate::streams::now_ms() as i64 - max_age_ms as i64;
        let collection = self.collection(&def.coll)?;
        let docs = collection.find_in(
            wtxn,
            &crate::collection::FindQuery {
                filter: serde_json::json!({crate::streams::SEQ_FIELD: {"$gt": 0}}),
                projection: Some(serde_json::json!({
                    crate::streams::SEQ_FIELD: 1,
                    "created_at": 1,
                    "_id": 1,
                })),
                sort: vec![(crate::streams::SEQ_FIELD.to_string(), 1)],
                skip: 0,
                limit: Some(batch.max(1)),
                comment: None,
                max_time_ms: None,
                hint: None,
            },
        )?;
        let mut limit = None;
        for doc in docs {
            let Some(seq) = doc.get(crate::streams::SEQ_FIELD).and_then(Value::as_u64) else {
                break;
            };
            // Unknown age is not proof of age: stop rather than guess.
            let Some(created_at) = crate::events::document_created_at_ms(&doc) else {
                break;
            };
            if created_at >= cutoff {
                break;
            }
            limit = Some(seq);
        }
        Ok(limit)
    }

    /// Highest `_seq` retention may drop for a stream: the minimum of the age
    /// limit and the slowest consumer's position minus `min_seq_keep`.
    ///
    /// `max_bytes` is deliberately not part of the rule yet; `None` means
    /// nothing may be dropped.
    pub fn stream_retention_limit_in(
        &self,
        wtxn: &RwTxn<'_>,
        def: &StreamDef,
        batch: usize,
    ) -> Result<Option<u64>> {
        if def.retention.is_empty() {
            return Ok(None);
        }
        let mut limit = self.stream_age_limit_in(wtxn, def, batch)?;
        if let Some(max_events) = def.retention.max_events {
            // The newest *surviving* event, not the counter head: when the head
            // document was deleted by hand the counter would over-count and
            // retain one event fewer than requested.
            if let Some(newest) = self.stream_newest_seq_in(wtxn, &def.coll)? {
                let events_limit = newest.saturating_sub(max_events);
                limit = Some(match limit {
                    Some(other) => other.min(events_limit),
                    None => events_limit,
                });
            }
        }
        let groups = self.stream_groups(Some(&def.name))?;
        if !groups.is_empty() {
            let slowest = groups
                .iter()
                .map(|group| group.committed_seq)
                .min()
                .unwrap_or(0);
            let consumer_limit = slowest.saturating_sub(def.retention.min_seq_keep);
            limit = Some(match limit {
                Some(age) => age.min(consumer_limit),
                None => consumer_limit,
            });
        }
        Ok(limit)
    }

    /// Drops up to `batch` events below the retention limit.
    ///
    /// Groups that fell behind the retained window get `truncated_below` set, so
    /// their next claim fails with `stream_truncated` instead of silently
    /// skipping events.
    pub fn prune_stream_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        stream: &str,
        batch: usize,
    ) -> Result<Vec<(String, Value)>> {
        let Some(def) = self.stream_in_rw(wtxn, stream)? else {
            return Ok(Vec::new());
        };
        if self.sharded_catalog_in(wtxn, &def.coll)?.is_some() {
            // Retention prunes a contiguous prefix of *one* log and must walk
            // the merged global order. The per-shard walk and the global
            // boundary are not wired yet, so refuse instead of deleting a fresh
            // event on one shard while stopping early on another.
            return Err(Error::Query(
                "prune_stream on a sharded collection is not wired (sharded_stream_prune_not_wired)"
                    .into(),
            ));
        }
        let Some(limit) = self.stream_retention_limit_in(wtxn, &def, batch)? else {
            return Ok(Vec::new());
        };
        let Some(oldest) = self.stream_oldest_seq_in(wtxn, &def.coll)? else {
            return Ok(Vec::new());
        };
        if oldest > limit {
            return Ok(Vec::new());
        }
        let collection = self.collection(&def.coll)?;
        let doomed = collection.find_in(
            wtxn,
            &crate::collection::FindQuery {
                filter: serde_json::json!({crate::streams::SEQ_FIELD: {"$lte": limit}}),
                projection: None,
                sort: vec![(crate::streams::SEQ_FIELD.to_string(), 1)],
                skip: 0,
                limit: Some(batch.max(1)),
                comment: None,
                max_time_ms: None,
                hint: None,
            },
        )?;
        let mut deleted = Vec::new();
        for doc in doomed {
            let Some(id) = doc.get("_id").cloned() else {
                continue;
            };
            if collection.delete_txn(wtxn, &serde_json::json!({"_id": id.clone()}), false)? > 0 {
                match id.as_str() {
                    Some(id) => deleted.push((id.to_string(), doc)),
                    None => continue,
                }
            }
        }
        if deleted.is_empty() {
            return Ok(deleted);
        }
        // When retention removed the entire window there is no surviving offset
        // to report; the group must resume after the current head instead.
        let remaining = self.stream_oldest_seq_in(wtxn, &def.coll)?;
        let head = self.stream_head_in(wtxn, &def.name)?;
        let below = remaining.unwrap_or(head.saturating_add(1));
        for mut group in self.stream_groups(Some(&def.name))? {
            // The group's next event (`next_seq + 1`) was dropped when it is at
            // or below the highest dropped offset.
            if group.next_seq < limit && group.truncated_below != Some(below) {
                group.truncated_below = Some(below);
                group.truncations = group.truncations.saturating_add(1);
                group.touch();
                self.put_stream_group_in(wtxn, &group)?;
            }
        }
        Ok(deleted)
    }

    /// Runs one retention pass over every stream, in its own transactions.
    ///
    /// Returns `(events_deleted, streams_touched)`.
    pub fn prune_streams(&self, batch: usize) -> Result<(usize, usize)> {
        let mut deleted = 0usize;
        let mut touched = 0usize;
        for def in self.streams()? {
            if def.retention.is_empty() {
                continue;
            }
            loop {
                let mut wtxn = self.write_txn()?;
                let dropped = self.prune_stream_in(&mut wtxn, &def.name, batch)?;
                let n = dropped.len();
                wtxn.commit()?;
                if n == 0 {
                    break;
                }
                deleted += n;
                touched += 1;
                if n < batch {
                    break;
                }
            }
        }
        Ok((deleted, touched))
    }

    /// Returns the per-collection history retention. `0` means disabled.
    pub fn collection_history(&self, name: &str) -> Result<usize> {
        let rtxn = self.read_txn()?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let out = Self::history_from_ro(meta, &rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Returns the profile of a collection, or `None` if it does not exist.
    pub fn collection_profile(&self, name: &str) -> Result<Option<CollectionProfile>> {
        let rtxn = self.read_txn()?;
        let out = self.collection_profile_in(&rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Profile lookup inside an existing write transaction.
    pub fn collection_profile_in_rw(
        &self,
        wtxn: &RwTxn<'_>,
        name: &str,
    ) -> Result<Option<CollectionProfile>> {
        Self::validate_name(name)?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(wtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        if meta
            .get(wtxn, format!("collection:{name}").as_bytes())?
            .is_none()
        {
            return Ok(None);
        }
        Ok(Some(Self::profile_from_rw(meta, wtxn, name)?))
    }

    pub fn collection_profile_in(
        &self,
        rtxn: &RoTxn<'_>,
        name: &str,
    ) -> Result<Option<CollectionProfile>> {
        Self::validate_name(name)?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        if meta
            .get(rtxn, format!("collection:{name}").as_bytes())?
            .is_none()
        {
            return Ok(None);
        }
        Ok(Some(Self::profile_from_ro(meta, rtxn, name)?))
    }

    /// Repairs a missing columnar visible-row cache once. `count({})` uses the
    /// cached value; without it the fallback walks every bucket header, which
    /// is seconds on a 10M-row shard.
    pub fn ensure_columnar_count(&self, name: &str) -> Result<()> {
        let rtxn = self.read_txn()?;
        let cached = crate::columnar::count_is_cached(&rtxn, &self.env, name)?;
        rtxn.commit()?;
        if cached {
            return Ok(());
        }
        let mut wtxn = self.write_txn()?;
        crate::columnar::rebuild_visible_stats(&mut wtxn, &self.env, name)?;
        wtxn.commit()?;
        Ok(())
    }

    /// Opens a collection; creates it if it does not exist.
    ///
    /// An existing collection is opened with a read-only transaction.
    pub fn collection(&self, name: &str) -> Result<Collection<'_>> {
        Self::validate_name(name)?;

        // Fast path: the collection already exists - read only.
        {
            let rtxn = self.read_txn()?;
            if let Some(db) = self.env.open_database::<Bytes, Bytes>(&rtxn, Some(name))? {
                let meta = self
                    .env
                    .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
                    .ok_or_else(|| Error::Query("meta database missing".into()))?;
                // NOTE: heed requires `commit()` on the read transaction in which
                // the database was opened; otherwise later `db` use fails with EINVAL.
                let profile = Self::profile_from_ro(meta, &rtxn, name)?;
                let ttl_default = Self::ttl_from_ro(meta, &rtxn, name)?;
                let ttl_field = Self::ttl_field_from_ro(meta, &rtxn, name)?;
                let purge = Self::ttl_purge_from_ro(meta, &rtxn, name)?;
                let history = Self::history_from_ro(meta, &rtxn, name)?;
                let field_policy = Self::field_vault_policy_from_ro(meta, &rtxn, name)?;
                rtxn.commit()?;
                return Ok(self.wrap(
                    name,
                    db,
                    meta,
                    profile,
                    field_policy,
                    ttl_default,
                    ttl_field,
                    purge,
                    history,
                ));
            }
            rtxn.commit()?;
        }

        // Slow path: first use - create the collection.
        let mut wtxn = self.write_txn()?;
        let collection = self.collection_in(&mut wtxn, name)?;
        wtxn.commit()?;
        Ok(collection)
    }

    /// Opens/creates a collection within an **existing** write transaction.
    /// Used by the writer task (group commit) to avoid opening a nested
    /// transaction.
    pub fn collection_in<'e>(&'e self, wtxn: &mut RwTxn<'_>, name: &str) -> Result<Collection<'e>> {
        Self::validate_name(name)?;
        let db = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(name))?;
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let key = format!("collection:{name}");
        if meta.get(&*wtxn, key.as_bytes())?.is_none() {
            meta.put(&mut *wtxn, key.as_bytes(), b"1")?;
        }
        let profile = Self::profile_from_rw(meta, wtxn, name)?;
        let ttl_default = Self::ttl_from_rw(meta, wtxn, name)?;
        let ttl_field = Self::ttl_field_from_rw(meta, wtxn, name)?;
        let purge = Self::ttl_purge_from_rw(meta, wtxn, name)?;
        let history = Self::history_from_rw(meta, wtxn, name)?;
        let field_policy = Self::field_vault_policy_from_rw(meta, wtxn, name)?;
        Ok(self.wrap(
            name,
            db,
            meta,
            profile,
            field_policy,
            ttl_default,
            ttl_field,
            purge,
            history,
        ))
    }

    /// Opens an **existing** collection in the given read transaction.
    /// Returns `None` if the collection does not exist (without creating it).
    pub fn collection_at<'e>(
        &'e self,
        rtxn: &RoTxn<'_>,
        name: &str,
    ) -> Result<Option<Collection<'e>>> {
        Self::validate_name(name)?;
        let Some(db) = self.env.open_database::<Bytes, Bytes>(rtxn, Some(name))? else {
            return Ok(None);
        };
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let profile = Self::profile_from_ro(meta, rtxn, name)?;
        let ttl_default = Self::ttl_from_ro(meta, rtxn, name)?;
        let ttl_field = Self::ttl_field_from_ro(meta, rtxn, name)?;
        let purge = Self::ttl_purge_from_ro(meta, rtxn, name)?;
        let history = Self::history_from_ro(meta, rtxn, name)?;
        let field_policy = Self::field_vault_policy_from_ro(meta, rtxn, name)?;
        Ok(Some(self.wrap(
            name,
            db,
            meta,
            profile,
            field_policy,
            ttl_default,
            ttl_field,
            purge,
            history,
        )))
    }

    #[allow(clippy::too_many_arguments)]
    fn wrap<'e>(
        &'e self,
        name: &str,
        db: Database<Bytes, Bytes>,
        meta: Database<Bytes, Bytes>,
        profile: CollectionProfile,
        field_policy: Option<crate::field_vault::Policy>,
        ttl_default: Option<u64>,
        ttl_field: Option<String>,
        purge_history: bool,
        history_max_versions: usize,
    ) -> Collection<'e> {
        Collection::new(
            Some(self),
            &self.env,
            db,
            meta,
            self.history,
            self.ttl,
            history_max_versions,
            name.to_string(),
            profile,
            field_policy,
            ttl_default,
            ttl_field,
            purge_history,
            &self.txn_gate,
        )
    }

    /// Earliest TTL expiry in the database, if any.
    pub fn next_ttl_expiry(&self) -> Result<Option<u64>> {
        let rtxn = self.read_txn()?;
        let out = ttl::earliest_expiry(&self.ttl, &rtxn)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Reads due TTL entries with a short-lived read transaction.
    pub fn ttl_due(&self, now: u64, limit: usize) -> Result<Vec<crate::ttl::DueEntry>> {
        let rtxn = self.read_txn()?;
        let out = ttl::due_entries(&self.ttl, &rtxn, now, limit)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Removes stale TTL entries for a collection that no longer exists.
    pub fn ttl_remove_in(&self, wtxn: &mut RwTxn<'_>, coll: &str, id: &str) -> Result<()> {
        ttl::remove_entry(&self.ttl, wtxn, coll, id)
    }

    /// Stable process-local identifier for this LMDB environment.
    pub fn id(&self) -> usize {
        &self.env as *const _ as usize
    }

    /// Drops a collection and its indexes, history, TTL, events, and
    /// subscription metadata. The collection sub-database is cleared; callers
    /// that need to reclaim file space must compact the environment afterwards.
    ///
    /// This is an offline/admin operation. The daemon should quiesce direct
    /// access to the collection while it runs.
    pub fn drop_collection(&self, name: &str) -> Result<bool> {
        let mut wtxn = self.write_txn()?;
        let dropped = self.drop_collection_in(&mut wtxn, name)?;
        wtxn.commit()?;
        Ok(dropped)
    }

    /// Drops a collection and all of its metadata in a caller-provided write
    /// transaction. The daemon writer uses this to keep collection DDL in the
    /// same single-writer transaction as replication capture.
    pub fn drop_collection_in(&self, wtxn: &mut RwTxn<'_>, name: &str) -> Result<bool> {
        Self::validate_name(name)?;
        let meta: Database<Bytes, Bytes> = self
            .env
            .open_database(&*wtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        if meta
            .get(&*wtxn, format!("collection:{name}").as_bytes())?
            .is_none()
        {
            return Ok(false);
        }
        // A sharded logical collection has no LMDB sub-database of its own in
        // this environment; only its catalog registration lives here. Shard
        // directories are reclaimed by the daemon's maintenance GC
        // (contract §4.3), so this path only removes the registration.
        if Self::sharded_from_rw(meta, &*wtxn, name)?.is_some() {
            for key in [
                format!("collection:{name}"),
                Self::profile_key(name),
                Self::sharded_key(name),
                Self::sharded_state_key(name),
            ] {
                meta.delete(&mut *wtxn, key.as_bytes())?;
            }
            return Ok(true);
        }
        let Some(collection) = self.collection_at(&*wtxn, name)? else {
            return Ok(false);
        };
        // Drop graph metadata/adjacency owned by this collection before its
        // documents and collection metadata disappear. This covers both the
        // node-side `graph:<node>` definition and the edge-side
        // `graph_edge:<edge>` reverse mapping, whichever collection is dropped.
        if collection.get_graph_in(&*wtxn)?.is_some() {
            collection.drop_graph_txn(wtxn)?;
        }
        if let Some(def) = collection.edge_graph_def_in(&*wtxn)? {
            if let Some(node) = self.collection_at(&*wtxn, &def.node_collection)? {
                node.drop_graph_txn(wtxn)?;
            } else {
                collection.clear_graph_adjacency_txn(wtxn, &def)?;
                collection.set_graph_rebuild_state_in(wtxn, None)?;
                if let Some(meta) = self
                    .env
                    .open_database::<Bytes, Bytes>(&*wtxn, Some(META_DB))?
                {
                    meta.delete(
                        &mut *wtxn,
                        graph::node_def_key(&def.node_collection).as_bytes(),
                    )?;
                    meta.delete(
                        &mut *wtxn,
                        graph::edge_def_key(collection.name()).as_bytes(),
                    )?;
                }
            }
        }

        let indexes = collection.index_defs_in(&*wtxn)?;
        let vectors = collection.list_vector_indexes_in(&*wtxn)?;
        let search = collection.search_index_defs_in(&*wtxn)?;

        for def in indexes {
            collection.drop_index_txn(wtxn, &def.name())?;
        }
        for def in vectors {
            collection.drop_vector_index_txn(wtxn, &def.field)?;
        }
        for def in search {
            collection.drop_search_index_txn(wtxn, def.kind, &def.name)?;
        }

        if collection.profile().is_timeseries() {
            crate::timeseries::clear(wtxn, &self.env, name)?;
        }
        if collection.profile().is_columnar() {
            crate::columnar::clear(wtxn, &self.env, name)?;
        }

        if let Some(db) = self.env.open_database::<Bytes, Bytes>(&*wtxn, Some(name))? {
            db.clear(&mut *wtxn)?;
        }
        let exact = [
            format!("collection:{name}"),
            format!("profile:{name}"),
            format!("field_vault:{name}"),
            format!("history:{name}"),
            format!("events:{name}"),
            format!("ttl:{name}"),
            format!("ttl_purge:{name}"),
            format!("ts_last_ttl:{name}"),
            format!("stream_unsafe:{name}"),
            format!("{}{name}", crate::timeseries::SETTINGS_META_PREFIX),
            format!("{}{name}", crate::columnar::SETTINGS_META_PREFIX),
            subscriptions::meta_key(name),
            graph::node_def_key(name),
            graph::edge_def_key(name),
            graph::rebuild_key(name),
        ];
        let prefixes = [
            format!("index:{name}:"),
            format!("vecdef:{name}:"),
            format!("search:{name}:"),
            format!("text:{name}:"),
            format!("fuzzy:{name}:"),
            format!("fttotal:{name}:"),
        ];
        let mut meta_keys = Vec::new();
        for item in meta.iter(&*wtxn)? {
            let (key, _) = item?;
            if exact.iter().any(|item| item.as_bytes() == key)
                || prefixes
                    .iter()
                    .any(|prefix| key.starts_with(prefix.as_bytes()))
            {
                meta_keys.push(key.to_vec());
            }
        }
        for key in meta_keys {
            meta.delete(&mut *wtxn, key.as_slice())?;
        }

        let mut history_keys = Vec::new();
        for item in self.history.iter(&*wtxn)? {
            let (key, _) = item?;
            if history::parse_key(key).is_some_and(|(coll, _, _)| coll == name) {
                history_keys.push(key.to_vec());
            }
        }
        for key in history_keys {
            self.history.delete(&mut *wtxn, key.as_slice())?;
        }

        let mut ttl_keys = Vec::new();
        for item in self.ttl.iter(&*wtxn)? {
            let (key, _) = item?;
            let matches = ttl::parse_expiry_key(key).is_some_and(|(_, coll, _)| coll == name)
                || ttl::parse_id_key(key).is_some_and(|(coll, _)| coll == name);
            if matches {
                ttl_keys.push(key.to_vec());
            }
        }
        for key in ttl_keys {
            self.ttl.delete(&mut *wtxn, key.as_slice())?;
        }

        Ok(true)
    }

    /// Clears all user collections and replication state from a replica.
    ///
    /// This is an in-place hard resync: the LMDB environment and writer stay
    /// open, so a replica can rejoin a new primary without a process restart.
    pub fn reset_replica_state(&self) -> Result<()> {
        let mut names = self.collections()?;
        let rtxn = self.read_txn()?;
        let has_control = self.collection_at(&rtxn, CONTROL_DB)?.is_some();
        rtxn.commit()?;
        if has_control {
            names.push(CONTROL_DB.to_string());
        }
        for name in names {
            let _ = self.drop_collection(&name)?;
        }
        let mut wtxn = self.write_txn()?;
        let meta: Database<Bytes, Bytes> = self.env.create_database(&mut wtxn, Some(META_DB))?;
        let replication: Database<Bytes, Bytes> =
            self.env.create_database(&mut wtxn, Some(REPLICATION_DB))?;
        replication.clear(&mut wtxn)?;
        meta.delete(&mut wtxn, REPLICATION_SEQ_KEY)?;
        let keys: Vec<Vec<u8>> = meta
            .iter(&wtxn)?
            .filter_map(|item| {
                let (key, _) = item.ok()?;
                key.starts_with(b"replication:").then(|| key.to_vec())
            })
            .collect();
        for key in keys {
            meta.delete(&mut wtxn, key.as_slice())?;
        }
        wtxn.commit()?;
        Ok(())
    }

    /// Returns the highest source sequence applied for `origin`.
    pub fn replication_applied(&self, origin: &str) -> Result<u64> {
        let rtxn = self.read_txn()?;
        let meta: Database<Bytes, Bytes> = self
            .env
            .open_database(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let key = format!("replication:applied:{origin}");
        let applied = meta
            .get(&rtxn, key.as_bytes())?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(0);
        rtxn.commit()?;
        Ok(applied)
    }

    /// Returns the highest source role epoch applied for `origin`.
    pub fn replication_applied_epoch(&self, origin: &str) -> Result<u64> {
        let rtxn = self.read_txn()?;
        let meta: Database<Bytes, Bytes> = self
            .env
            .open_database(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let key = format!("replication:epoch:{origin}");
        let epoch = meta
            .get(&rtxn, key.as_bytes())?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(0);
        rtxn.commit()?;
        Ok(epoch)
    }

    /// Global highest source sequence applied on this replica, across origins.
    pub fn replication_applied_global(&self) -> Result<u64> {
        let rtxn = self.read_txn()?;
        let meta: Database<Bytes, Bytes> = self
            .env
            .open_database(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        if let Some(raw) = meta.get(&rtxn, b"replication:applied_seq")? {
            let seq = std::str::from_utf8(raw)
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .unwrap_or(0);
            rtxn.commit()?;
            return Ok(seq);
        }
        let mut max = 0u64;
        for item in meta.iter(&rtxn)? {
            let (key, value) = item?;
            let Some(origin) = key.strip_prefix(b"replication:applied:") else {
                continue;
            };
            if origin.is_empty() {
                continue;
            }
            max = max.max(
                std::str::from_utf8(value)
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                    .unwrap_or(0),
            );
        }
        rtxn.commit()?;
        Ok(max)
    }

    /// Returns all `(origin, applied sequence)` pairs recorded on this node.
    pub fn replication_applied_origins(&self) -> Result<Vec<(String, u64)>> {
        const PREFIX: &[u8] = b"replication:applied:";
        let rtxn = self.read_txn()?;
        let meta: Database<Bytes, Bytes> = self
            .env
            .open_database(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let mut out = Vec::new();
        for item in meta.iter(&rtxn)? {
            let (key, value) = item?;
            let Some(origin) = key.strip_prefix(PREFIX) else {
                continue;
            };
            let Ok(origin) = std::str::from_utf8(origin) else {
                continue;
            };
            let seq = std::str::from_utf8(value)
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .unwrap_or(0);
            out.push((origin.to_string(), seq));
        }
        rtxn.commit()?;
        Ok(out)
    }

    /// Last source head observed for `origin` by the pull loop.
    pub fn replication_source_head(&self, origin: &str) -> Result<u64> {
        let rtxn = self.read_txn()?;
        let meta: Database<Bytes, Bytes> = self
            .env
            .open_database(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let key = format!("replication:source_head:{origin}");
        let head = meta
            .get(&rtxn, key.as_bytes())?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(0);
        rtxn.commit()?;
        Ok(head)
    }

    /// Records the latest source head observed by the pull loop.
    pub fn set_replication_source_head(&self, origin: &str, head: u64) -> Result<()> {
        if head == self.replication_source_head(origin)? {
            return Ok(());
        }
        let mut wtxn = self.write_txn()?;
        let meta: Database<Bytes, Bytes> = self.env.create_database(&mut wtxn, Some(META_DB))?;
        let key = format!("replication:source_head:{origin}");
        meta.put(&mut wtxn, key.as_bytes(), head.to_string().as_bytes())?;
        wtxn.commit()?;
        Ok(())
    }

    /// Records a replica's acknowledged source sequence for `origin`.
    pub fn record_replica_ack(&self, origin: &str, node: &str, seq: u64) -> Result<()> {
        if origin.trim().is_empty() || node.trim().is_empty() {
            return Err(Error::Query("replication ack origin/node is empty".into()));
        }
        let key = format!("replication:ack:{origin}:{node}");
        let at_key = format!("replication:ack_at:{origin}:{node}");
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or(0);
        let mut wtxn = self.write_txn()?;
        let meta: Database<Bytes, Bytes> = self.env.create_database(&mut wtxn, Some(META_DB))?;
        let current = meta
            .get(&wtxn, key.as_bytes())?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(0);
        if seq > current {
            meta.put(&mut wtxn, key.as_bytes(), seq.to_string().as_bytes())?;
        }
        meta.put(&mut wtxn, at_key.as_bytes(), now_ms.to_string().as_bytes())?;
        wtxn.commit()?;
        Ok(())
    }

    /// Removes one replica acknowledgement and its timestamp.
    pub fn remove_replica_ack(&self, origin: &str, node: &str) -> Result<bool> {
        if origin.trim().is_empty() || node.trim().is_empty() {
            return Err(Error::Query("replication ack origin/node is empty".into()));
        }
        let key = format!("replication:ack:{origin}:{node}");
        let at_key = format!("replication:ack_at:{origin}:{node}");
        let mut wtxn = self.write_txn()?;
        let meta: Database<Bytes, Bytes> = self.env.create_database(&mut wtxn, Some(META_DB))?;
        let existed = meta.get(&wtxn, key.as_bytes())?.is_some();
        meta.delete(&mut wtxn, key.as_bytes())?;
        meta.delete(&mut wtxn, at_key.as_bytes())?;
        wtxn.commit()?;
        Ok(existed)
    }

    /// Returns `(node, acked sequence)` for all replicas of `origin`.
    pub fn replica_acks(&self, origin: &str) -> Result<Vec<(String, u64)>> {
        let prefix = format!("replication:ack:{origin}:");
        let rtxn = self.read_txn()?;
        let meta: Database<Bytes, Bytes> = self
            .env
            .open_database(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let mut out = Vec::new();
        for item in meta.iter(&rtxn)? {
            let (key, value) = item?;
            let Some(node) = key.strip_prefix(prefix.as_bytes()) else {
                continue;
            };
            let Ok(node) = std::str::from_utf8(node) else {
                continue;
            };
            let seq = std::str::from_utf8(value)
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .unwrap_or(0);
            out.push((node.to_string(), seq));
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        rtxn.commit()?;
        Ok(out)
    }

    /// Returns `(node, acked sequence, ack timestamp ms)` for all replicas.
    pub fn replica_ack_details(&self, origin: &str) -> Result<Vec<(String, u64, u64)>> {
        let prefix = format!("replication:ack:{origin}:");
        let at_prefix = format!("replication:ack_at:{origin}:");
        let rtxn = self.read_txn()?;
        let meta: Database<Bytes, Bytes> = self
            .env
            .open_database(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let mut times = std::collections::HashMap::new();
        for item in meta.iter(&rtxn)? {
            let (key, value) = item?;
            let Some(node) = key.strip_prefix(at_prefix.as_bytes()) else {
                continue;
            };
            let Ok(node) = std::str::from_utf8(node) else {
                continue;
            };
            times.insert(
                node.to_string(),
                std::str::from_utf8(value)
                    .ok()
                    .and_then(|raw| raw.parse::<u64>().ok())
                    .unwrap_or(0),
            );
        }
        let mut out = Vec::new();
        for item in meta.iter(&rtxn)? {
            let (key, value) = item?;
            let Some(node) = key.strip_prefix(prefix.as_bytes()) else {
                continue;
            };
            let Ok(node) = std::str::from_utf8(node) else {
                continue;
            };
            let seq = std::str::from_utf8(value)
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
                .unwrap_or(0);
            out.push((node.to_string(), seq, times.get(node).copied().unwrap_or(0)));
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        rtxn.commit()?;
        Ok(out)
    }

    /// Sets the applied sequence and observed source head for a bootstrap.
    pub fn set_replication_state(
        &self,
        origin: &str,
        applied: u64,
        source_head: u64,
        epoch: u64,
    ) -> Result<()> {
        if origin.trim().is_empty() {
            return Err(Error::Query("replication origin is empty".into()));
        }
        let mut wtxn = self.write_txn()?;
        let meta: Database<Bytes, Bytes> = self.env.create_database(&mut wtxn, Some(META_DB))?;
        let applied_key = format!("replication:applied:{origin}");
        let head_key = format!("replication:source_head:{origin}");
        let epoch_key = format!("replication:epoch:{origin}");
        meta.put(
            &mut wtxn,
            b"replication:applied_seq",
            applied.to_string().as_bytes(),
        )?;
        meta.put(
            &mut wtxn,
            applied_key.as_bytes(),
            applied.to_string().as_bytes(),
        )?;
        meta.put(
            &mut wtxn,
            head_key.as_bytes(),
            source_head.to_string().as_bytes(),
        )?;
        meta.put(
            &mut wtxn,
            epoch_key.as_bytes(),
            epoch.to_string().as_bytes(),
        )?;
        wtxn.commit()?;
        Ok(())
    }

    /// Applies one source replication transaction atomically and idempotently.
    ///
    /// The replica requires contiguous sequences for each origin. Re-applying
    /// an already applied sequence is a no-op.
    pub fn apply_replication_txn(&self, txn: &ReplicationTxn) -> Result<bool> {
        if txn.origin.trim().is_empty() {
            return Err(Error::Query("replication origin is empty".into()));
        }
        if txn.seq == 0 {
            return Err(Error::Query("replication sequence must be positive".into()));
        }
        if txn.changes.is_empty() && txn.ops.is_empty() {
            return Err(Error::Query(
                "replication transaction must contain at least one change".into(),
            ));
        }
        let mut wtxn = self.write_txn()?;
        let meta: Database<Bytes, Bytes> = self.env.create_database(&mut wtxn, Some(META_DB))?;
        let key = format!("replication:applied:{}", txn.origin);
        let applied = self.replication_applied_global().unwrap_or(0);
        let epoch_key = format!("replication:epoch:{}", txn.origin);
        let applied_epoch = meta
            .get(&wtxn, epoch_key.as_bytes())?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(0);
        if txn.seq <= applied {
            wtxn.commit()?;
            return Ok(false);
        }
        if txn.epoch < applied_epoch {
            return Err(Error::Query(format!(
                "stale replication epoch for {}: applied {}, got {}",
                txn.origin, applied_epoch, txn.epoch
            )));
        }
        if txn.seq != applied + 1 {
            return Err(Error::Query(format!(
                "replication gap for {}: expected {}, got {}",
                txn.origin,
                applied + 1,
                txn.seq
            )));
        }
        let local_head = meta
            .get(&wtxn, REPLICATION_SEQ_KEY)?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(0);
        if local_head + 1 != txn.seq {
            return Err(Error::Query(format!(
                "replica log sequence mismatch: local head {}, source seq {}",
                local_head, txn.seq
            )));
        }
        self.apply_replication_ops_in(&mut wtxn, &txn.changes, &txn.ops)?;
        self.append_replication_txn_ops_with_epoch_in(
            &mut wtxn,
            &txn.origin,
            txn.epoch,
            txn.changes.clone(),
            txn.ops.clone(),
        )?;
        meta.put(
            &mut wtxn,
            b"replication:applied_seq",
            txn.seq.to_string().as_bytes(),
        )?;
        meta.put(&mut wtxn, key.as_bytes(), txn.seq.to_string().as_bytes())?;
        meta.put(
            &mut wtxn,
            epoch_key.as_bytes(),
            txn.epoch.to_string().as_bytes(),
        )?;
        wtxn.commit()?;
        Ok(true)
    }

    fn apply_replication_ops_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        changes: &[ReplicationChange],
        ops: &[ReplicationOp],
    ) -> Result<()> {
        if ops.is_empty() {
            for change in changes {
                let collection = self.collection_in(wtxn, &change.collection)?;
                collection.apply_replication_change_txn(
                    wtxn,
                    &change.op,
                    &change.id,
                    change.after.as_ref(),
                    change.ttl_at,
                )?;
            }
        } else {
            for op in ops {
                self.apply_replication_op_in(wtxn, changes, op)?;
            }
        }
        Ok(())
    }

    /// Applies a transaction from this database's own PITR WAL. Unlike
    /// [`Self::apply_replication_txn`], this checks the local log head instead
    /// of the per-origin replica apply cursor, and preserves the original
    /// transaction timestamp in the restored log.
    pub fn apply_pitr_txn(&self, txn: &ReplicationTxn) -> Result<bool> {
        if txn.origin.trim().is_empty() {
            return Err(Error::Query("replication origin is empty".into()));
        }
        if txn.seq == 0 {
            return Err(Error::Query("replication sequence must be positive".into()));
        }
        if txn.changes.is_empty() && txn.ops.is_empty() {
            return Err(Error::Query(
                "replication transaction must contain at least one change".into(),
            ));
        }
        let mut wtxn = self.write_txn()?;
        let meta: Database<Bytes, Bytes> = self.env.create_database(&mut wtxn, Some(META_DB))?;
        let local_head = meta
            .get(&wtxn, REPLICATION_SEQ_KEY)?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(0);
        if txn.seq <= local_head {
            wtxn.commit()?;
            return Ok(false);
        }
        if txn.seq != local_head.saturating_add(1) {
            return Err(Error::Query(format!(
                "PITR replay gap: local head {local_head}, got sequence {}",
                txn.seq
            )));
        }
        self.apply_replication_ops_in(&mut wtxn, &txn.changes, &txn.ops)?;
        let encoded = serde_json::to_vec(txn)?;
        let db: Database<Bytes, Bytes> =
            self.env.create_database(&mut wtxn, Some(REPLICATION_DB))?;
        db.put(&mut wtxn, &txn.seq.to_be_bytes(), &encoded)?;
        meta.put(
            &mut wtxn,
            REPLICATION_SEQ_KEY,
            txn.seq.to_string().as_bytes(),
        )?;
        wtxn.commit()?;
        Ok(true)
    }

    fn apply_replication_op_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        changes: &[ReplicationChange],
        op: &ReplicationOp,
    ) -> Result<()> {
        match op {
            ReplicationOp::Document { change } => {
                let change = changes.get(*change).ok_or_else(|| {
                    Error::Query("replication document index out of range".into())
                })?;
                let collection = self.collection_in(wtxn, &change.collection)?;
                collection.apply_replication_change_txn(
                    wtxn,
                    &change.op,
                    &change.id,
                    change.after.as_ref(),
                    change.ttl_at,
                )
            }
            ReplicationOp::CollectionCreate {
                name,
                profile,
                ttl_seconds,
                ttl_field,
                ttl_purge_history,
                timeseries,
                columnar,
                field_vault_policy,
            } => {
                let profile = CollectionProfile::parse(profile)?;
                let collection = self.create_collection_with_ttl_and_purge_in(
                    wtxn,
                    name,
                    profile,
                    *ttl_seconds,
                    *ttl_purge_history,
                )?;
                if let Some(raw) = timeseries {
                    let settings: crate::timeseries::Settings = serde_json::from_str(raw)?;
                    collection.set_timeseries_settings_in(wtxn, &settings)?;
                }
                if let Some(raw) = columnar {
                    let settings: crate::columnar::Settings = serde_json::from_str(raw)?;
                    collection.set_columnar_settings_in(wtxn, &settings)?;
                }
                if let Some(policy) = field_vault_policy {
                    self.set_field_vault_policy_in(wtxn, name, policy)?;
                }
                if let (Some(field), Some(seconds)) = (ttl_field.as_deref(), ttl_seconds) {
                    self.set_collection_ttl_after_in(
                        wtxn,
                        name,
                        field,
                        *seconds,
                        *ttl_purge_history,
                    )?;
                }
                Ok(())
            }
            ReplicationOp::CollectionDrop { name } => {
                self.drop_collection_in(wtxn, name).map(|_| ())
            }
            ReplicationOp::TimeSeriesRetain { coll, before_ms } => self
                .retain_timeseries_in(wtxn, coll, *before_ms)
                .map(|_| ()),
            ReplicationOp::TimeSeriesSettings { coll, settings } => {
                let collection = self.collection_in(&mut *wtxn, coll)?;
                collection.set_timeseries_settings_in(wtxn, settings)?;
                Ok(())
            }
            ReplicationOp::ColumnarSettings { coll, settings } => {
                let collection = self.collection_in(&mut *wtxn, coll)?;
                collection.set_columnar_settings_in(wtxn, settings)
            }
            ReplicationOp::CollectionTtl {
                coll,
                ttl_seconds,
                ttl_field,
                purge_history,
            } => match (ttl_field.as_deref(), ttl_seconds) {
                (Some(field), Some(seconds)) => {
                    self.set_collection_ttl_after_in(wtxn, coll, field, *seconds, *purge_history)
                }
                _ => {
                    self.set_collection_ttl_with_purge_in(wtxn, coll, *ttl_seconds, *purge_history)
                }
            },
            ReplicationOp::TtlSet { coll, entries } => {
                let collection = self.collection_in(wtxn, coll)?;
                for entry in entries {
                    collection.set_ttl(wtxn, &entry.id, entry.ttl_at)?;
                }
                Ok(())
            }
            ReplicationOp::CollectionHistory { coll, max_versions } => {
                self.set_collection_history_in(wtxn, coll, *max_versions)
            }
            ReplicationOp::CollectionEvents { coll, config } => {
                self.set_collection_events_in(wtxn, coll, config)
            }
            ReplicationOp::GraphSet { coll, def } => {
                let collection = self.collection_in(wtxn, coll)?;
                collection.set_graph_txn(wtxn, def)
            }
            ReplicationOp::GraphDrop { coll } => {
                let collection = self.collection_in(wtxn, coll)?;
                collection.drop_graph_txn(wtxn).map(|_| ())
            }
            ReplicationOp::IndexCreate {
                coll,
                fields,
                unique,
                sparse,
                partial_filter_expression,
                include,
                geo,
            } => {
                let collection = self.collection_in(wtxn, coll)?;
                collection.create_index_fields_txn(
                    wtxn,
                    fields,
                    *unique,
                    include,
                    *geo,
                    *sparse,
                    partial_filter_expression.clone(),
                )
            }
            ReplicationOp::IndexDrop { coll, field } => {
                let collection = self.collection_in(wtxn, coll)?;
                collection.drop_index_txn(wtxn, field).map(|_| ())
            }
            ReplicationOp::SearchIndexCreate { coll, index } => {
                let collection = self.collection_in(wtxn, coll)?;
                collection.create_search_index_txn(wtxn, index)
            }
            ReplicationOp::SearchIndexDrop {
                coll,
                index_kind,
                name,
            } => {
                let collection = self.collection_in(wtxn, coll)?;
                collection
                    .drop_search_index_txn(wtxn, *index_kind, name)
                    .map(|_| ())
            }
            ReplicationOp::TextIndexCreate { coll, field } => {
                let collection = self.collection_in(wtxn, coll)?;
                collection.create_text_index_txn(wtxn, field)
            }
            ReplicationOp::TextIndexDrop { coll, field } => {
                let collection = self.collection_in(wtxn, coll)?;
                collection.drop_text_index_txn(wtxn, field).map(|_| ())
            }
            ReplicationOp::FuzzyIndexCreate { coll, field } => {
                let collection = self.collection_in(wtxn, coll)?;
                collection.create_fuzzy_index_txn(wtxn, field)
            }
            ReplicationOp::FuzzyIndexDrop { coll, field } => {
                let collection = self.collection_in(wtxn, coll)?;
                collection.drop_fuzzy_index_txn(wtxn, field).map(|_| ())
            }
            ReplicationOp::VectorIndexCreate {
                coll,
                field,
                dims,
                metric,
            } => {
                let collection = self.collection_in(wtxn, coll)?;
                collection.create_vector_index_txn(wtxn, field, *dims, *metric)
            }
            ReplicationOp::VectorIndexDrop { coll, field } => {
                let collection = self.collection_in(wtxn, coll)?;
                collection.drop_vector_index_txn(wtxn, field).map(|_| ())
            }
            ReplicationOp::SubscriptionUpsert { coll, subscription } => {
                self.create_subscription_in(wtxn, coll, subscription)?;
                Ok(())
            }
            ReplicationOp::SubscriptionDelete { coll, name } => {
                self.delete_subscription_in(wtxn, coll, name)?;
                Ok(())
            }
            ReplicationOp::StreamSet { def } => self.set_stream_in(wtxn, def),
            ReplicationOp::StreamDrop { name } => {
                self.drop_stream_in(wtxn, name)?;
                Ok(())
            }
            ReplicationOp::StreamGroupSet { group } => self.put_stream_group_in(wtxn, group),
            ReplicationOp::StreamLeaseDead { lease } => self.put_stream_dead_in(wtxn, lease),
            ReplicationOp::StreamDeadDelete {
                stream,
                group,
                from_seq,
            } => {
                self.drop_stream_dead_in(wtxn, stream, group, *from_seq)?;
                Ok(())
            }
            ReplicationOp::StreamGroupClear { stream, group } => {
                self.clear_stream_leases_in(wtxn, stream, group)
            }
            ReplicationOp::StreamGroupDelete { stream, group } => {
                self.delete_stream_group_in(wtxn, stream, group)?;
                Ok(())
            }
            ReplicationOp::EventAppend { doc } => {
                let id = doc
                    .get("_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::Query("replication event has no string _id".into()))?;
                let collection = self.collection_in(wtxn, crate::events::EVENTS_COLLECTION)?;
                collection.apply_replication_change_txn(wtxn, "insert", id, Some(doc), None)
            }
            ReplicationOp::EventDelete { id } => {
                let collection = self.collection_in(wtxn, crate::events::EVENTS_COLLECTION)?;
                collection.apply_replication_change_txn(wtxn, "delete", id, None, None)
            }
        }
    }

    /// Appends one committed transaction to the durable replication log.
    ///
    /// The caller must use the same LMDB write transaction as the data writes,
    /// so data and replication log commit atomically.
    pub fn append_replication_txn_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        origin: &str,
        changes: Vec<ReplicationChange>,
    ) -> Result<ReplicationTxn> {
        self.append_replication_txn_with_epoch_in(wtxn, origin, 0, changes)
    }

    /// Appends a transaction with the writer's active role epoch.
    pub fn append_replication_txn_with_epoch_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        origin: &str,
        epoch: u64,
        changes: Vec<ReplicationChange>,
    ) -> Result<ReplicationTxn> {
        self.append_replication_txn_ops_with_epoch_in(wtxn, origin, epoch, changes, Vec::new())
    }

    /// Appends a transaction with ordered logical operations. Document payloads
    /// stay in `changes`; `ops` carries metadata, index, subscription, and
    /// outbox operations at their exact position.
    pub fn append_replication_txn_ops_with_epoch_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        origin: &str,
        epoch: u64,
        changes: Vec<ReplicationChange>,
        ops: Vec<ReplicationOp>,
    ) -> Result<ReplicationTxn> {
        if changes.is_empty() && ops.is_empty() {
            return Err(Error::Query(
                "replication transaction must contain at least one change".into(),
            ));
        }
        let meta: Database<Bytes, Bytes> = self.env.create_database(&mut *wtxn, Some(META_DB))?;
        let previous = meta
            .get(&*wtxn, REPLICATION_SEQ_KEY)?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(0);
        let seq = previous
            .checked_add(1)
            .ok_or_else(|| Error::Query("replication sequence overflow".into()))?;
        let txn = ReplicationTxn::new_with_ops(seq, origin, epoch, changes, ops);
        let encoded = serde_json::to_vec(&txn)?;
        let db: Database<Bytes, Bytes> =
            self.env.create_database(&mut *wtxn, Some(REPLICATION_DB))?;
        db.put(&mut *wtxn, &seq.to_be_bytes(), &encoded)?;
        meta.put(&mut *wtxn, REPLICATION_SEQ_KEY, seq.to_string().as_bytes())?;
        Ok(txn)
    }

    /// Returns the highest allocated replication sequence, or zero.
    pub fn replication_head(&self) -> Result<u64> {
        let rtxn = self.read_txn()?;
        let meta: Database<Bytes, Bytes> = self
            .env
            .open_database(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let head = meta
            .get(&rtxn, REPLICATION_SEQ_KEY)?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(0);
        rtxn.commit()?;
        Ok(head)
    }

    /// Reads replication transactions strictly after `after`, in sequence order.
    pub fn replication_after(&self, after: u64, limit: usize) -> Result<Vec<ReplicationTxn>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rtxn = self.read_txn()?;
        let db: Option<Database<Bytes, Bytes>> =
            self.env.open_database(&rtxn, Some(REPLICATION_DB))?;
        let Some(db) = db else {
            rtxn.commit()?;
            return Ok(Vec::new());
        };
        let start = after.saturating_add(1).to_be_bytes();
        let mut out = Vec::new();
        for item in db.range(
            &rtxn,
            &(
                std::ops::Bound::Included(start.as_slice()),
                std::ops::Bound::Unbounded,
            ),
        )? {
            let (_key, value) = item?;
            out.push(serde_json::from_slice(value)?);
            if out.len() >= limit {
                break;
            }
        }
        rtxn.commit()?;
        Ok(out)
    }

    /// Deletes replication records at or below `seq`. Intended for retention
    /// after every replica has acknowledged the sequence.
    pub fn prune_replication_through(&self, seq: u64) -> Result<usize> {
        let mut wtxn = self.write_txn()?;
        let db: Option<Database<Bytes, Bytes>> =
            self.env.open_database(&wtxn, Some(REPLICATION_DB))?;
        let Some(db) = db else {
            wtxn.commit()?;
            return Ok(0);
        };
        let keys: Vec<Vec<u8>> = db
            .iter(&wtxn)?
            .filter_map(|item| {
                let (key, _) = item.ok()?;
                let value = u64::from_be_bytes(key.try_into().ok()?);
                (value <= seq).then(|| key.to_vec())
            })
            .collect();
        let deleted = keys.len();
        for key in keys {
            db.delete(&mut wtxn, key.as_slice())?;
        }
        wtxn.commit()?;
        Ok(deleted)
    }

    /// List of registered collections.
    pub fn collections(&self) -> Result<Vec<String>> {
        let rtxn = self.read_txn()?;
        let out = self.collections_in(&rtxn)?;
        rtxn.commit()?;
        Ok(out)
    }

    // ------------------------------------------------------------------
    // Sharded collection registry (P0-1 / P0-4)
    // ------------------------------------------------------------------

    /// Registers (or replaces) the logical catalog of a sharded collection.
    ///
    /// Writes `collection:<name>`, `profile:<name>`,
    /// `collection:<name>:sharded` and `collection:<name>:state` in one META_DB
    /// write transaction. `store.collections()` and
    /// `store.collections_info()` pick the collection up from there without
    /// opening any shard environment.
    ///
    /// A catalog with `version == 0` is stored as version 1; otherwise the
    /// caller-provided version is preserved so publish/recovery can decide the
    /// bump.
    pub fn register_sharded(&self, name: &str, catalog: &ShardCatalog) -> Result<u64> {
        let mut wtxn = self.write_txn()?;
        let version = self.register_sharded_in(&mut wtxn, name, catalog)?;
        wtxn.commit()?;
        Ok(version)
    }

    /// Registers a sharded catalog inside a caller-provided write transaction.
    /// The daemon writer uses this to publish the catalog atomically with the
    /// rest of the collection DDL.
    pub fn register_sharded_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        catalog: &ShardCatalog,
    ) -> Result<u64> {
        Self::validate_name(name)?;
        if catalog.name != name {
            return Err(Error::Query(format!(
                "sharded catalog name `{}` does not match collection `{name}`",
                catalog.name
            )));
        }
        if catalog.shards.is_empty() {
            return Err(Error::Query(
                "sharded catalog needs at least one shard".into(),
            ));
        }
        let meta = self
            .env
            .create_database::<Bytes, Bytes>(&mut *wtxn, Some(META_DB))?;
        let mut stored = catalog.clone();
        if stored.version == 0 {
            stored.version = 1;
        }
        meta.put(&mut *wtxn, format!("collection:{name}").as_bytes(), b"1")?;
        meta.put(
            &mut *wtxn,
            Self::profile_key(name).as_bytes(),
            stored.profile.as_bytes(),
        )?;
        meta.put(
            &mut *wtxn,
            Self::sharded_key(name).as_bytes(),
            serde_json::to_vec(&stored)?.as_slice(),
        )?;
        meta.put(
            &mut *wtxn,
            Self::sharded_state_key(name).as_bytes(),
            stored.state.as_str().as_bytes(),
        )?;
        Ok(stored.version)
    }

    /// Reads the logical catalog of a sharded collection, or `None` when the
    /// name is not sharded.
    ///
    /// `catalog.json` is authoritative; the `META_DB` copy is the registry and
    /// legacy fallback. When both exist they must describe the same topology,
    /// otherwise the read fails closed with [`Error::RegistryMismatch`].
    pub fn sharded_catalog(&self, name: &str) -> Result<Option<ShardCatalog>> {
        let rtxn = self.read_txn()?;
        let out = self.sharded_catalog_in(&rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    pub fn sharded_catalog_in(&self, rtxn: &RoTxn<'_>, name: &str) -> Result<Option<ShardCatalog>> {
        Self::validate_name(name)?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let registered = Self::sharded_from_ro(meta, rtxn, name)?;
        if !self.env.path().join(name).join("catalog.json").is_file() {
            return Ok(registered);
        }
        // `catalog.json` owns routing. A registry copy that is ahead of it (or
        // that claims a different topology at the same catalog version) is an
        // ambiguous state: fail closed instead of serving either version.
        let catalog = crate::shard::read_catalog(&self.env.path().join(name))?;
        if let Some(registered) = registered.as_ref() {
            if let Some(reason) = registry_mismatch_reason(registered, &catalog) {
                return Err(registry_mismatch(name, registered, &catalog, reason));
            }
        }
        Ok(Some(catalog))
    }

    /// Raw `META_DB` registry copy of a sharded catalog, without consulting
    /// `catalog.json`. Diagnostics and registry-sync tests only.
    pub fn sharded_registry(&self, name: &str) -> Result<Option<ShardCatalog>> {
        let rtxn = self.read_txn()?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let out = Self::sharded_from_ro(meta, &rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Cheap metadata-only catalog info (health included); never opens a shard.
    pub fn sharded_catalog_info(&self, name: &str) -> Result<Option<CatalogInfo>> {
        let rtxn = self.read_txn()?;
        let out = self.sharded_catalog_info_in(&rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    pub fn sharded_catalog_info_in(
        &self,
        rtxn: &RoTxn<'_>,
        name: &str,
    ) -> Result<Option<CatalogInfo>> {
        Ok(self
            .sharded_catalog_in(rtxn, name)?
            .map(|catalog| catalog.info(self.env.path())))
    }

    /// `true` when `name` is registered as a sharded logical collection.
    pub fn is_sharded(&self, name: &str) -> Result<bool> {
        let rtxn = self.read_txn()?;
        let out = self.is_sharded_in(&rtxn, name)?;
        rtxn.commit()?;
        Ok(out)
    }

    pub fn is_sharded_in(&self, rtxn: &RoTxn<'_>, name: &str) -> Result<bool> {
        Self::validate_name(name)?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        Ok(meta
            .get(rtxn, Self::sharded_key(name).as_bytes())?
            .is_some())
    }

    /// Names of every registered sharded collection, sorted.
    pub fn sharded_names(&self) -> Result<Vec<String>> {
        let rtxn = self.read_txn()?;
        let out = self.sharded_names_in(&rtxn)?;
        rtxn.commit()?;
        Ok(out)
    }

    pub fn sharded_names_in(&self, rtxn: &RoTxn<'_>) -> Result<Vec<String>> {
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let mut out = Vec::new();
        for item in meta.iter(rtxn)? {
            let (key, _) = item?;
            let Ok(key) = std::str::from_utf8(key) else {
                continue;
            };
            if let Some(base) = key
                .strip_prefix("collection:")
                .and_then(Self::shard_meta_base)
            {
                if key.ends_with(":sharded") {
                    out.push(base.to_string());
                }
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// Updates only the lifecycle state of a sharded collection. The catalog
    /// value itself is not rewritten.
    pub fn set_sharded_state(&self, name: &str, state: CatalogState) -> Result<()> {
        let mut wtxn = self.write_txn()?;
        self.set_sharded_state_in(&mut wtxn, name, state)?;
        wtxn.commit()?;
        Ok(())
    }

    pub fn set_sharded_state_in(
        &self,
        wtxn: &mut RwTxn<'_>,
        name: &str,
        state: CatalogState,
    ) -> Result<()> {
        Self::validate_name(name)?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(&*wtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        if meta
            .get(&*wtxn, Self::sharded_key(name).as_bytes())?
            .is_none()
        {
            return Err(Error::Query(format!(
                "collection `{name}` is not a sharded collection"
            )));
        }
        meta.put(
            &mut *wtxn,
            Self::sharded_state_key(name).as_bytes(),
            state.as_str().as_bytes(),
        )?;
        Ok(())
    }

    /// Removes the sharded catalog registration. Data directories are not
    /// touched: drop/unlink is the daemon's maintenance job (contract §4.3).
    /// Returns `true` when a registration existed.
    pub fn drop_sharded(&self, name: &str) -> Result<bool> {
        let mut wtxn = self.write_txn()?;
        let dropped = self.drop_sharded_in(&mut wtxn, name)?;
        wtxn.commit()?;
        Ok(dropped)
    }

    pub fn drop_sharded_in(&self, wtxn: &mut RwTxn<'_>, name: &str) -> Result<bool> {
        Self::validate_name(name)?;
        let meta = self
            .env
            .open_database::<Bytes, Bytes>(&*wtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        if meta
            .get(&*wtxn, Self::sharded_key(name).as_bytes())?
            .is_none()
        {
            return Ok(false);
        }
        for key in [
            format!("collection:{name}"),
            Self::profile_key(name),
            Self::sharded_key(name),
            Self::sharded_state_key(name),
        ] {
            meta.delete(&mut *wtxn, key.as_bytes())?;
        }
        Ok(true)
    }

    /// Reconciles the `META_DB` sharded registry with `catalog.json`.
    ///
    /// The on-disk catalog is the source of truth for a sharded topology, so an
    /// offline CLI reshard (`shard-add`, `shard-resume`, `shard-rollback`) must
    /// not leave the daemon registry pointing at the previous shard count or
    /// routing epoch. The daemon calls this on database startup; it is
    /// idempotent and does nothing when everything already matches.
    ///
    /// Fail-closed rules (typed [`Error::RegistryMismatch`]):
    /// - registry catalog version *ahead* of `catalog.json` (topology moved
    ///   backwards, e.g. a restored older catalog);
    /// - same catalog version but a different routing epoch or shard count
    ///   (the two copies disagree about routing).
    ///
    /// Catalogs with no registry entry are reported as `skipped`, never
    /// attached: an unregistered catalog is an uncommitted create or an
    /// operator-assisted import (contract §4.4).
    pub fn sync_sharded_registry(&self) -> Result<ShardedRegistrySync> {
        let mut names = Vec::new();
        let root = self.env.path();
        match std::fs::read_dir(root) {
            Ok(entries) => {
                for entry in entries {
                    let entry = entry?;
                    if !entry.file_type()?.is_dir() {
                        continue;
                    }
                    if !entry.path().join("catalog.json").is_file() {
                        continue;
                    }
                    let name = entry.file_name().to_string_lossy().to_string();
                    if Self::validate_name(&name).is_ok() {
                        names.push(name);
                    }
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        names.sort();

        let mut report = ShardedRegistrySync {
            checked: names.len(),
            ..Default::default()
        };
        let mut pending = Vec::new();
        {
            let rtxn = self.read_txn()?;
            let meta = self
                .env
                .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
                .ok_or_else(|| Error::Query("meta database missing".into()))?;
            for name in names {
                let catalog = crate::shard::read_catalog(&root.join(&name))?;
                if catalog.name != name {
                    return Err(Error::RegistryMismatch {
                        name: name.clone(),
                        reason: format!(
                            "catalog.json belongs to `{}`, not to its directory",
                            catalog.name
                        ),
                        registry_version: 0,
                        registry_epoch: 0,
                        catalog_version: catalog.version,
                        catalog_epoch: catalog.routing_epoch,
                    });
                }
                let Some(registered) = Self::sharded_from_ro(meta, &rtxn, &name)? else {
                    report.skipped.push(name);
                    continue;
                };
                if let Some(reason) = registry_mismatch_reason(&registered, &catalog) {
                    return Err(registry_mismatch(&name, &registered, &catalog, reason));
                }
                if registered.version == catalog.version {
                    report.unchanged.push(name);
                } else {
                    pending.push((name, catalog));
                }
            }
            rtxn.commit()?;
        }
        if pending.is_empty() {
            return Ok(report);
        }
        let mut wtxn = self.write_txn()?;
        for (name, catalog) in pending {
            self.register_sharded_in(&mut wtxn, &name, &catalog)?;
            report.updated.push(name);
        }
        wtxn.commit()?;
        Ok(report)
    }

    /// Names, profiles, and profile settings for every registered collection.
    pub fn collections_info(&self) -> Result<Vec<Value>> {
        let rtxn = self.read_txn()?;
        let out = self.collections_info_in(&rtxn)?;
        rtxn.commit()?;
        Ok(out)
    }

    /// Names, profiles, and profile settings inside an existing read transaction.
    ///
    /// Sharded collections are described from their logical catalog (profile,
    /// shard count/key, catalog version, health) without opening a shard. Every
    /// entry carries `sharded` (`true`/`false`) so clients need no missing-field
    /// branch (contract §3.1).
    pub fn collections_info_in(&self, rtxn: &RoTxn<'_>) -> Result<Vec<Value>> {
        let mut out = Vec::new();
        for name in self.collections_in(rtxn)? {
            if let Some(catalog) = self.sharded_catalog_in(rtxn, &name)? {
                out.push(catalog.info(self.env.path()).collection_info());
                continue;
            }
            let Some(collection) = self.collection_at(rtxn, &name)? else {
                continue;
            };
            let mut info = serde_json::Map::new();
            info.insert("name".into(), Value::String(name));
            info.insert(
                "profile".into(),
                Value::String(collection.profile().as_str().to_string()),
            );
            info.insert("sharded".into(), Value::Bool(false));
            if let Some(settings) = collection.columnar_settings_in(rtxn)? {
                info.insert("columnar".into(), serde_json::to_value(settings)?);
            }
            if let Some(settings) = collection.timeseries_settings_in(rtxn)? {
                info.insert("timeseries".into(), serde_json::to_value(settings)?);
            }
            out.push(Value::Object(info));
        }
        Ok(out)
    }

    /// Per-collection record counts and storage estimates for the current
    /// database. Data/index bytes use LMDB B-tree page allocation; history and
    /// TTL bytes are measured from shared key/value entries. The file
    /// high-water mark can be larger because LMDB does not shrink the file and
    /// freed pages may remain allocated.
    pub fn storage_stats(&self) -> Result<DatabaseSpace> {
        let generation = self.write_generation.load(Ordering::Acquire);
        if let Ok(cache) = self.storage_stats_cache.lock() {
            if let Some((cached_generation, stats)) = cache.as_ref() {
                if *cached_generation == generation {
                    return Ok(stats.clone());
                }
            }
        }
        let rtxn = self.read_txn()?;
        let names = self.collections_in(&rtxn)?;
        let history_db: Option<Database<Bytes, Bytes>> =
            self.env.open_database(&rtxn, Some(HISTORY_DB))?;
        let ttl_db: Option<Database<Bytes, Bytes>> = self.env.open_database(&rtxn, Some(TTL_DB))?;
        let mut history = HashMap::<String, u64>::new();
        let mut ttl = HashMap::<String, u64>::new();

        if let Some(db) = history_db {
            for item in db.iter(&rtxn)? {
                let (key, value) = item?;
                if let Some((collection, _, _)) = history::parse_key(key) {
                    let bytes = (key.len() + value.len()) as u64;
                    *history.entry(collection.to_string()).or_default() += bytes;
                }
            }
        }
        if let Some(db) = ttl_db {
            for item in db.iter(&rtxn)? {
                let (key, value) = item?;
                let collection = ttl::parse_expiry_key(key)
                    .map(|(_, collection, _)| collection)
                    .or_else(|| ttl::parse_id_key(key).map(|(collection, _)| collection));
                if let Some(collection) = collection {
                    let bytes = (key.len() + value.len()) as u64;
                    *ttl.entry(collection.to_string()).or_default() += bytes;
                }
            }
        }

        let mut collections = Vec::with_capacity(names.len());
        let mut total_records = 0u64;
        let mut collection_bytes = 0u64;
        for name in names {
            let Some(collection) = self.collection_at(&rtxn, &name)? else {
                continue;
            };
            let stats = collection.storage_stats(&rtxn)?;
            let history_bytes = history.get(&name).copied().unwrap_or(0);
            let ttl_bytes = ttl.get(&name).copied().unwrap_or(0);
            let total = stats
                .data_bytes
                .saturating_add(stats.index_bytes)
                .saturating_add(history_bytes)
                .saturating_add(ttl_bytes);
            total_records = total_records.saturating_add(stats.records);
            collection_bytes = collection_bytes.saturating_add(total);
            collections.push(CollectionSpace {
                collection: name,
                records: stats.records,
                data_bytes: stats.data_bytes,
                index_bytes: stats.index_bytes,
                indexes: stats.indexes,
                history_bytes,
                ttl_bytes,
                id_bytes: stats.id_bytes,
                logical_bytes: stats.logical_bytes,
                physical_bytes: total,
                total_bytes: total,
                raw_bytes: stats.raw_bytes,
                raw_rows: stats.raw_rows,
                requests_last_minute: 0,
                avg_requests_per_second: 0.0,
            });
        }
        let map_size = self.map_size() as u64;
        let used_bytes = self.map_used_bytes() as u64;
        rtxn.commit()?;
        let stats = DatabaseSpace {
            map_size,
            used_bytes,
            free_bytes: map_size.saturating_sub(used_bytes),
            page_size: PAGE_SIZE as u64,
            total_records,
            collection_bytes,
            collections,
        };
        if let Ok(mut cache) = self.storage_stats_cache.lock() {
            *cache = Some((generation, stats.clone()));
        }
        Ok(stats)
    }

    /// List of collections in the given read transaction.
    /// Lists immutable search sidecar files referenced by every collection in
    /// this environment. Paths are relative to the database directory.
    pub fn search_sidecar_files(&self) -> Result<Vec<String>> {
        let rtxn = self.read_txn()?;
        let mut files = Vec::new();
        for name in self.collections_in(&rtxn)? {
            if let Some(collection) = self.collection_at(&rtxn, &name)? {
                files.extend(collection.search_sidecar_files_in(&rtxn)?);
            }
        }
        rtxn.commit()?;
        files.sort_unstable();
        files.dedup();
        Ok(files)
    }

    pub fn collections_in(&self, rtxn: &RoTxn<'_>) -> Result<Vec<String>> {
        let meta: Database<Bytes, Bytes> = self
            .env
            .open_database(rtxn, Some(META_DB))?
            .ok_or_else(|| Error::Query("meta database missing".into()))?;
        let mut out = Vec::new();
        for item in meta.iter(rtxn)? {
            let (key, _) = item?;
            if let Ok(k) = std::str::from_utf8(key) {
                if let Some(name) = k.strip_prefix("collection:") {
                    if name == CONTROL_DB {
                        continue;
                    }
                    // `collection:<name>:sharded|state` are sharded-catalog
                    // metadata keys, not collection names. Only treat them as
                    // metadata when the base collection is actually
                    // registered, so a collection literally named
                    // `foo:sharded` still lists.
                    if let Some(base) = Self::shard_meta_base(name) {
                        if meta
                            .get(rtxn, format!("collection:{base}").as_bytes())?
                            .is_some()
                        {
                            continue;
                        }
                    }
                    out.push(name.to_string());
                }
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::parse_size;

    #[test]
    fn unknown_collection_profile_fails_closed() {
        use crate::heed::types::Bytes;
        let dir = tempfile::tempdir().unwrap();
        let store = super::Store::open(dir.path()).unwrap();
        store
            .create_collection("docs", crate::vault::CollectionProfile::Standard)
            .unwrap();
        let mut wtxn = store.write_txn().unwrap();
        let meta = store
            .env()
            .create_database::<Bytes, Bytes>(&mut wtxn, Some(super::META_DB))
            .unwrap();
        meta.put(
            &mut wtxn,
            super::Store::profile_key("docs").as_bytes(),
            b"binary-does-not-know-this-profile",
        )
        .unwrap();
        wtxn.commit().unwrap();
        let error = match store.collection("docs") {
            Ok(_) => panic!("unknown profile unexpectedly opened"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("unknown collection profile"));
        assert!(store.collections().unwrap().contains(&"docs".to_string()));
    }

    #[test]
    fn drop_collection_removes_data_indexes_and_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let store = super::Store::open(dir.path()).unwrap();
        let users = store
            .create_collection("users", crate::vault::CollectionProfile::Standard)
            .unwrap();
        users
            .insert_one(serde_json::json!({"name": "Ala"}))
            .unwrap();
        users.create_index("name", true).unwrap();
        store.set_collection_history("users", 5).unwrap();
        let orders = store
            .create_collection("orders", crate::vault::CollectionProfile::Standard)
            .unwrap();
        orders.insert_one(serde_json::json!({"n": 1})).unwrap();

        assert!(store.drop_collection("users").unwrap());
        assert_eq!(store.collections().unwrap(), vec!["orders".to_string()]);
        assert!(!store.drop_collection("users").unwrap());
        let env = store.env().clone();
        drop(users);
        drop(orders);
        drop(store);
        env.prepare_for_closing().wait();

        let report = crate::verify_data_dir(dir.path()).unwrap();
        assert!(report.collections.contains_key("orders"));
        assert!(!report.collections.contains_key("users"));
        assert_eq!(report.history_entries, 0);
    }

    #[test]
    fn drop_timeseries_collection_clears_profile_for_recreation() {
        let dir = tempfile::tempdir().unwrap();
        let store = super::Store::open(dir.path()).unwrap();
        let settings = crate::timeseries::Settings {
            time_field: "ts".into(),
            ..Default::default()
        };
        drop(
            store
                .create_timeseries_collection("metrics", &settings)
                .unwrap(),
        );
        assert_eq!(
            store.collection_profile("metrics").unwrap(),
            Some(crate::vault::CollectionProfile::TimeSeries)
        );
        assert!(store.drop_collection("metrics").unwrap());
        assert_eq!(store.collection_profile("metrics").unwrap(), None);
        drop(
            store
                .create_timeseries_collection("metrics", &settings)
                .unwrap(),
        );
        assert_eq!(
            store.collection_profile("metrics").unwrap(),
            Some(crate::vault::CollectionProfile::TimeSeries)
        );
    }

    #[test]
    fn drop_collection_cleans_graph_metadata_and_adjacency() {
        let dir = tempfile::tempdir().unwrap();
        let store = super::Store::open(dir.path()).unwrap();
        let nodes = store
            .create_collection("nodes", crate::vault::CollectionProfile::Standard)
            .unwrap();
        let _edges = store
            .create_collection("edges", crate::vault::CollectionProfile::Standard)
            .unwrap();
        let def: crate::graph::GraphDef = serde_json::from_value(serde_json::json!({
            "node_collection": "nodes",
            "edge_collection": "edges"
        }))
        .unwrap();
        nodes.set_graph(def.clone()).unwrap();
        assert!(nodes.get_graph().unwrap().is_some());

        assert!(store.drop_collection("nodes").unwrap());
        let recreated = store
            .create_collection("nodes", crate::vault::CollectionProfile::Standard)
            .unwrap();
        assert!(recreated.get_graph().unwrap().is_none());

        // Dropping the node side must also free the edge collection's reverse
        // mapping so another graph can reuse it.
        let other = store
            .create_collection("other", crate::vault::CollectionProfile::Standard)
            .unwrap();
        let mut reused = def.clone();
        reused.node_collection = "other".into();
        other.set_graph(reused).unwrap();

        assert!(store.drop_collection("edges").unwrap());
        let _edges = store
            .create_collection("edges", crate::vault::CollectionProfile::Standard)
            .unwrap();
        assert!(other.get_graph().unwrap().is_none());
        let third = store
            .create_collection("third", crate::vault::CollectionProfile::Standard)
            .unwrap();
        let mut third_def = def;
        third_def.node_collection = "third".into();
        third.set_graph(third_def).unwrap();
    }

    #[test]
    fn parses_map_sizes() {
        assert_eq!(parse_size("4GiB"), Some(4 * (1 << 30)));
        assert_eq!(parse_size("2048MiB"), Some(2048 * (1 << 20)));
        assert_eq!(parse_size("512mb"), Some(512_000_000));
        assert_eq!(parse_size("1073741824"), Some(1 << 30));
        assert_eq!(parse_size("nonsense"), None);
    }

    #[test]
    fn store_open_recovers_interrupted_compaction_swap() {
        let dir = tempfile::tempdir().unwrap();
        let store = super::Store::open(dir.path()).unwrap();
        let c = store.collection("docs").unwrap();
        c.insert_one(serde_json::json!({"_id": "a", "value": 1}))
            .unwrap();
        store.close();

        let source = dir.path().join("data.mdb");
        let backup = dir.path().join("data.mdb.before-compact");
        std::fs::rename(&source, &backup).unwrap();
        std::fs::write(dir.path().join(super::COMPACT_REQUEST_FILE), b"{}").unwrap();
        assert!(!source.exists());

        let store = super::Store::open(dir.path()).unwrap();
        assert_eq!(
            store
                .collection("docs")
                .unwrap()
                .count(&serde_json::json!({}))
                .unwrap(),
            1
        );
        assert!(source.exists());
        assert!(!backup.exists());
    }

    #[test]
    fn compact_data_dir_migrates_root_columnar_raw_rows() {
        let dir = tempfile::tempdir().unwrap();
        let settings = crate::columnar::Settings::default();
        {
            let store = super::Store::open(dir.path()).unwrap();
            let coll = store.create_columnar_collection("docs", &settings).unwrap();
            coll.insert_one(serde_json::json!({"_id": "small", "v": 1}))
                .unwrap();
            coll.insert_one(serde_json::json!({
                "_id": "big",
                "payload": "x".repeat(40 * 1024),
            }))
            .unwrap();
            let before = store.columnar_stats("docs").unwrap().unwrap();
            assert_eq!(before.raw_rows, 1);
            store
                .set_columnar_settings(
                    "docs",
                    &crate::columnar::Settings {
                        raw_row_threshold_bytes: 0,
                        ..settings
                    },
                )
                .unwrap();
            store.close();
        }
        let report = super::compact_data_dir(dir.path()).unwrap();
        assert!(report.after_bytes > 0);
        let store = super::Store::open(dir.path()).unwrap();
        let stats = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(stats.rows, 2);
        assert_eq!(stats.raw_rows, 0);
        assert_eq!(stats.raw_bytes, 0);
        let coll = store.collection("docs").unwrap();
        assert_eq!(
            coll.find_by_key("big").unwrap().unwrap()["payload"],
            serde_json::json!("x".repeat(40 * 1024))
        );
        store.close();
    }

    #[test]
    fn compact_data_dir_reclaims_deleted_timeseries_rows() {
        let dir = tempfile::tempdir().unwrap();
        let store = super::Store::open(dir.path()).unwrap();
        let settings = crate::timeseries::Settings {
            time_field: "ts".into(),
            meta_field: Some("device".into()),
            ..Default::default()
        };
        let c = store
            .create_timeseries_collection("metrics", &settings)
            .unwrap();
        for idx in 0..2000i64 {
            c.insert_one(serde_json::json!({
                "ts": idx * 1000,
                "device": {"id": format!("dev-{}", idx % 10)},
                "value": idx,
                "payload": "x".repeat(200),
            }))
            .unwrap();
        }
        store.seal_timeseries("metrics").unwrap();
        assert_eq!(
            c.delete(&serde_json::json!({"value": {"$lt": 1900}}), true)
                .unwrap(),
            1900
        );
        store.close();

        let before = std::fs::metadata(dir.path().join("data.mdb"))
            .unwrap()
            .len();
        let report = super::compact_data_dir(dir.path()).unwrap();
        assert!(report.after_bytes < before);
        assert!(!dir.path().join("data.mdb.compacting").exists());
        assert!(!dir.path().join("data.mdb.before-compact").exists());

        let store = super::Store::open(dir.path()).unwrap();
        let c = store.collection("metrics").unwrap();
        assert_eq!(c.count(&serde_json::json!({})).unwrap(), 100);
        let docs = c
            .find(&crate::collection::FindQuery {
                filter: serde_json::json!({}),
                projection: None,
                sort: Vec::new(),
                skip: 0,
                limit: Some(1),
                comment: None,
                max_time_ms: None,
                hint: None,
            })
            .unwrap();
        let id = docs[0]["_id"].as_str().unwrap();
        assert!(c.find_by_key(id).unwrap().is_some());
    }

    fn compaction_fixture(dir: &std::path::Path) {
        use serde_json::json;
        let store = super::Store::open(dir).unwrap();
        let docs = store
            .create_collection("docs", crate::vault::CollectionProfile::Standard)
            .unwrap();
        docs.create_index("kind", false).unwrap();
        for idx in 0..200 {
            docs.insert_one(json!({
                "_id": format!("d-{idx}"),
                "kind": if idx % 2 == 0 { "keep" } else { "drop" },
                "payload": "x".repeat(128),
            }))
            .unwrap();
        }
        let settings = crate::timeseries::Settings {
            time_field: "ts".into(),
            meta_field: Some("device".into()),
            ..Default::default()
        };
        let ts = store
            .create_timeseries_collection("metrics", &settings)
            .unwrap();
        for idx in 0..100i64 {
            ts.insert_one(json!({
                "ts": idx * 1000,
                "device": {"id": "a"},
                "value": idx,
            }))
            .unwrap();
        }
        store.seal_timeseries("metrics").unwrap();
        store.close();
    }

    fn assert_compaction_fixture_intact(dir: &std::path::Path, context: &str) {
        use serde_json::json;
        let store = super::Store::open(dir).unwrap();
        let docs = store.collection("docs").unwrap();
        assert_eq!(
            docs.count(&json!({})).unwrap(),
            200,
            "{context}: docs rows lost"
        );
        assert_eq!(
            docs.count(&json!({"kind": "keep"})).unwrap(),
            100,
            "{context}: indexed rows lost"
        );
        assert_eq!(
            store.collection_profile("metrics").unwrap(),
            Some(crate::vault::CollectionProfile::TimeSeries),
            "{context}: metrics profile changed"
        );
        let metrics = store.collection("metrics").unwrap();
        assert_eq!(
            metrics.count(&json!({})).unwrap(),
            100,
            "{context}: timeseries rows lost"
        );
        assert!(
            metrics.find_by_key("missing").unwrap().is_none(),
            "{context}: lookup failed"
        );
        store.close();
    }

    #[test]
    fn interrupted_compaction_at_every_phase_never_loses_data() {
        for phase in [
            "before-copy",
            "mid-copy",
            "truncated-copy",
            "after-fsync",
            "after-copy",
            "after-verify",
            "after-backup-rename",
            "after-install-rename",
            "before-backup-remove",
        ] {
            let dir = tempfile::tempdir().unwrap();
            compaction_fixture(dir.path());
            std::fs::write(dir.path().join(super::COMPACT_REQUEST_FILE), b"{}").unwrap();
            let error = super::compact_data_dir_inner(dir.path(), Some(phase))
                .expect_err("failpoint must interrupt compaction");
            if phase == "truncated-copy" {
                assert!(
                    error.to_string().contains("truncated"),
                    "{phase}: unexpected error {error}"
                );
            } else {
                assert!(
                    error.to_string().contains("simulated"),
                    "{phase}: unexpected error {error}"
                );
            }
            // The next startup runs recovery, must not promote partial files,
            // must keep the request marker (so the compaction is retried), and
            // must serve the original rows/indexes/profile.
            assert!(
                dir.path().join(super::COMPACT_REQUEST_FILE).exists(),
                "{phase}: marker lost"
            );
            assert_compaction_fixture_intact(dir.path(), phase);
            assert!(
                !dir.path().join(super::COMPACT_STAGING_FILE).exists(),
                "{phase}: staged file left behind"
            );
            assert!(
                !dir.path().join(super::COMPACT_BACKUP_FILE).exists(),
                "{phase}: backup left behind"
            );
            assert!(dir.path().join("data.mdb").is_file(), "{phase}");
        }
    }

    #[test]
    fn store_open_restores_valid_backup_over_empty_or_truncated_source() {
        for len in [0usize, 128] {
            let dir = tempfile::tempdir().unwrap();
            compaction_fixture(dir.path());
            let source = dir.path().join("data.mdb");
            let backup = dir.path().join(super::COMPACT_BACKUP_FILE);
            std::fs::rename(&source, &backup).unwrap();
            std::fs::write(&source, vec![0u8; len]).unwrap();
            std::fs::write(dir.path().join(super::COMPACT_REQUEST_FILE), b"{}").unwrap();

            assert_compaction_fixture_intact(dir.path(), &format!("empty source len={len}"));
            assert!(std::fs::metadata(&source).unwrap().len() > 8192);
            assert!(!backup.exists());
        }
    }

    #[test]
    fn store_open_refuses_empty_database_when_marker_or_partial_tmp_remains() {
        // Only the marker remains: the old code silently created a fresh 44 KB
        // empty database here.
        let dir = tempfile::tempdir().unwrap();
        compaction_fixture(dir.path());
        let source = dir.path().join("data.mdb");
        let full = std::fs::read(&source).unwrap();
        std::fs::remove_file(&source).unwrap();
        std::fs::write(dir.path().join(super::COMPACT_REQUEST_FILE), b"{}").unwrap();
        let error = match super::Store::open(dir.path()) {
            Ok(_) => panic!("Store::open created an empty database from a marker only"),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains("refusing to open"),
            "unexpected error: {error}"
        );
        assert!(!source.exists(), "Store::open created an empty data.mdb");

        // Partial staged copy must not be promoted as if it were a database.
        let tmp = dir.path().join(super::COMPACT_STAGING_FILE);
        std::fs::write(&tmp, &full[..4096]).unwrap();
        let error = match super::Store::open(dir.path()) {
            Ok(_) => panic!("Store::open promoted a partial/empty staged copy"),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains("no verifiable data.mdb"),
            "unexpected error: {error}"
        );
        assert!(!source.exists(), "partial tmp was promoted to data.mdb");
        assert!(tmp.exists(), "partial tmp should be kept for inspection");

        // A zero-byte staged copy is rejected too.
        std::fs::write(&tmp, b"").unwrap();
        let error = match super::Store::open(dir.path()) {
            Ok(_) => panic!("Store::open promoted a partial/empty staged copy"),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains("no verifiable data.mdb"),
            "unexpected error: {error}"
        );
        assert!(!source.exists());
    }

    #[test]
    fn store_open_refuses_invalid_source_without_backup() {
        let dir = tempfile::tempdir().unwrap();
        compaction_fixture(dir.path());
        let source = dir.path().join("data.mdb");
        std::fs::write(&source, b"").unwrap();
        std::fs::write(dir.path().join(super::COMPACT_REQUEST_FILE), b"{}").unwrap();
        let error = match super::Store::open(dir.path()) {
            Ok(_) => panic!("Store::open initialized an invalid data.mdb"),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains("empty, truncated or not a valid LMDB file"),
            "unexpected error: {error}"
        );
        assert!(
            error.contains("removing the empty data.mdb is safe"),
            "missing init hint: {error}"
        );
    }

    #[test]
    fn recovery_reports_busy_lock_instead_of_treating_live_owner_as_crash() {
        let dir = tempfile::tempdir().unwrap();
        compaction_fixture(dir.path());
        let source = dir.path().join("data.mdb");
        let backup = dir.path().join(super::COMPACT_BACKUP_FILE);
        std::fs::rename(&source, &backup).unwrap();
        std::fs::write(dir.path().join(super::COMPACT_REQUEST_FILE), b"{}").unwrap();

        let lock = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(dir.path().join(super::COMPACT_LOCK_FILE))
            .unwrap();
        fs2::FileExt::lock_exclusive(&lock).unwrap();

        let error = super::recover_interrupted_compaction(dir.path()).unwrap_err();
        assert!(
            matches!(error, crate::Error::CompactionLockBusy { .. }),
            "expected typed lock-busy error, got: {error}"
        );
        let error = error.to_string();
        assert!(
            error.contains("cannot recover interrupted compaction"),
            "unexpected error: {error}"
        );
        assert!(
            error.contains("another compaction is already running"),
            "unexpected error: {error}"
        );
        assert!(!source.exists(), "busy recovery must not touch artifacts");
        assert!(backup.exists(), "busy recovery must keep the backup");

        let error = match super::Store::open(dir.path()) {
            Ok(_) => panic!("Store::open must not recover while the lock is held"),
            Err(error) => error.to_string(),
        };
        assert!(
            error.contains("cannot recover interrupted compaction"),
            "unexpected error: {error}"
        );

        fs2::FileExt::unlock(&lock).unwrap();
        drop(lock);
        super::recover_interrupted_compaction(dir.path()).unwrap();
        assert!(source.exists());
        assert!(!backup.exists());
        assert_compaction_fixture_intact(dir.path(), "after lock released");
    }

    #[test]
    fn store_open_reports_busy_lock_and_creates_no_database_file() {
        let dir = tempfile::tempdir().unwrap();
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(dir.path().join(super::COMPACT_LOCK_FILE))
            .unwrap();
        fs2::FileExt::lock_exclusive(&lock).unwrap();

        let error = match super::Store::open(dir.path()) {
            Ok(_) => panic!("Store::open must fail while the lock is held exclusively"),
            Err(error) => error,
        };
        assert!(
            matches!(error, crate::Error::CompactionLockBusy { .. }),
            "expected typed lock-busy error, got: {error}"
        );
        let message = error.to_string();
        assert!(
            message.contains("a compaction is in progress"),
            "unexpected error: {message}"
        );
        assert!(
            !dir.path().join("data.mdb").exists(),
            "a busy open must not create data.mdb"
        );

        fs2::FileExt::unlock(&lock).unwrap();
        drop(lock);
        let store = super::Store::open(dir.path()).unwrap();
        assert!(dir.path().join("data.mdb").is_file());
        store.close();
    }

    #[test]
    fn is_lock_busy_recognizes_would_block_and_windows_lock_violation() {
        assert!(super::is_lock_busy(&std::io::Error::from(
            std::io::ErrorKind::WouldBlock
        )));
        assert!(super::is_lock_busy(&std::io::Error::from_raw_os_error(33)));
        assert!(!super::is_lock_busy(&std::io::Error::from(
            std::io::ErrorKind::NotFound
        )));
        assert!(!super::is_lock_busy(&std::io::Error::from_raw_os_error(2)));
    }

    #[test]
    fn reopening_store_in_same_process_shares_the_directory_lock() {
        let dir = tempfile::tempdir().unwrap();
        let first = super::Store::open(dir.path()).unwrap();
        let docs = first
            .create_collection("docs", crate::vault::CollectionProfile::Standard)
            .unwrap();
        docs.insert_one(serde_json::json!({"_id": "a", "v": 1}))
            .unwrap();
        drop(docs);

        let second = super::Store::open(dir.path()).unwrap();
        let first_lock = first._compaction_lock.as_ref().unwrap();
        let second_lock = second._compaction_lock.as_ref().unwrap();
        assert!(
            std::sync::Arc::ptr_eq(&first_lock._inner, &second_lock._inner),
            "in-process re-open must reuse the shared OS lock"
        );
        let second_docs = second.collection("docs").unwrap();
        assert_eq!(second_docs.count(&serde_json::json!({})).unwrap(), 1);
        assert!(
            second_docs.find_by_key("a").unwrap().is_some(),
            "re-opened Store must see committed data"
        );
        drop(second_docs);
        drop(second);

        first.close();
        assert!(
            super::shared_store_locks()
                .lock()
                .unwrap()
                .get(&super::shared_lock_key(dir.path()))
                .is_none(),
            "lock registry entry leaked after the last Store closed"
        );

        // The directory lock is released and can be acquired again.
        let reopened = super::Store::open(dir.path()).unwrap();
        assert_eq!(
            reopened
                .collection("docs")
                .unwrap()
                .count(&serde_json::json!({}))
                .unwrap(),
            1
        );
        reopened.close();

        // Read-only opens register the same process-local lock instead of
        // taking a second OS shared lock on `.compact.lock`.
        let ro_first = super::Store::open_read_only(dir.path()).unwrap();
        let ro_second = super::Store::open_read_only(dir.path()).unwrap();
        assert!(std::sync::Arc::ptr_eq(
            &ro_first._compaction_lock.as_ref().unwrap()._inner,
            &ro_second._compaction_lock.as_ref().unwrap()._inner
        ));
        assert_eq!(
            ro_first
                .collection("docs")
                .unwrap()
                .count(&serde_json::json!({}))
                .unwrap(),
            1
        );
        assert_eq!(
            ro_second
                .collection("docs")
                .unwrap()
                .count(&serde_json::json!({}))
                .unwrap(),
            1
        );
        drop(ro_second);
        ro_first.close();
        assert!(
            super::shared_store_locks()
                .lock()
                .unwrap()
                .get(&super::shared_lock_key(dir.path()))
                .is_none(),
            "lock registry entry leaked after the last read-only Store closed"
        );
    }

    #[test]
    fn compaction_is_busy_until_the_last_in_process_store_closes() {
        let dir = tempfile::tempdir().unwrap();
        compaction_fixture(dir.path());

        let first = super::Store::open(dir.path()).unwrap();
        let second = super::Store::open(dir.path()).unwrap();

        let error = match super::CompactionLock::acquire(dir.path()) {
            Ok(_) => panic!("compaction lock acquired while stores were open"),
            Err(error) => error,
        };
        assert!(
            matches!(error, crate::Error::CompactionLockBusy { .. }),
            "expected typed lock-busy error, got: {error}"
        );
        let error = super::compact_data_dir(dir.path()).unwrap_err();
        assert!(
            matches!(error, crate::Error::CompactionLockBusy { .. }),
            "expected typed lock-busy error, got: {error}"
        );

        // Dropping one handle keeps the shared OS lock held by the other.
        drop(second);
        let error = super::compact_data_dir(dir.path()).unwrap_err();
        assert!(
            matches!(error, crate::Error::CompactionLockBusy { .. }),
            "expected typed lock-busy error, got: {error}"
        );

        first.close();
        let report = super::compact_data_dir(dir.path()).unwrap();
        assert!(report.after_bytes > 0);
        assert_compaction_fixture_intact(dir.path(), "after all shared handles closed");
    }

    #[test]
    fn recovery_with_live_shared_lock_is_noop_without_artifacts_and_busy_with_artifacts() {
        let dir = tempfile::tempdir().unwrap();
        compaction_fixture(dir.path());
        let source = dir.path().join("data.mdb");
        let backup = dir.path().join(super::COMPACT_BACKUP_FILE);
        let store = super::Store::open(dir.path()).unwrap();

        // No backup/staged artifact: a live shared lock needs no recovery.
        super::recover_interrupted_compaction(dir.path()).unwrap();
        assert!(source.is_file());

        // With an artifact, recovery must not touch it without the exclusive lock.
        std::fs::rename(&source, &backup).unwrap();
        let error = super::recover_interrupted_compaction(dir.path()).unwrap_err();
        assert!(
            matches!(error, crate::Error::CompactionLockBusy { .. }),
            "expected typed lock-busy error, got: {error}"
        );
        assert!(!source.exists(), "busy recovery must not touch artifacts");
        assert!(backup.exists(), "busy recovery must keep the backup");

        store.close();
        super::recover_interrupted_compaction(dir.path()).unwrap();
        assert!(source.exists());
        assert!(!backup.exists());
        assert_compaction_fixture_intact(dir.path(), "after live store closed");
    }

    #[test]
    fn lone_marker_tmp_is_not_a_database_artifact() {
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir
            .path()
            .join(format!("{}1234.5678.0", super::COMPACT_REQUEST_TMP_PREFIX));
        std::fs::write(&tmp, b"{}").unwrap();
        assert!(!super::has_database_artifacts(dir.path()));
        std::fs::write(dir.path().join(super::COMPACT_REQUEST_FILE), b"{}").unwrap();
        assert!(super::has_database_artifacts(dir.path()));
    }

    #[test]
    fn compact_data_dir_recovers_missing_source_from_verified_backup() {
        let dir = tempfile::tempdir().unwrap();
        compaction_fixture(dir.path());
        let source = dir.path().join("data.mdb");
        let backup = dir.path().join(super::COMPACT_BACKUP_FILE);
        std::fs::rename(&source, &backup).unwrap();
        std::fs::write(dir.path().join(super::COMPACT_REQUEST_FILE), b"{}").unwrap();

        let report = super::compact_data_dir(dir.path()).unwrap();
        assert!(report.after_bytes > 0);
        assert!(source.is_file());
        assert!(!backup.exists());
        assert_compaction_fixture_intact(dir.path(), "after S2 recovery compaction");
    }

    #[test]
    fn compact_data_dir_serializes_parallel_callers_and_keeps_data() {
        let dir = tempfile::tempdir().unwrap();
        compaction_fixture(dir.path());

        // A held lock is reported clearly instead of racing the copy/swap.
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(dir.path().join(super::COMPACT_LOCK_FILE))
            .unwrap();
        fs2::FileExt::lock_exclusive(&lock).unwrap();
        let error = super::compact_data_dir(dir.path()).unwrap_err().to_string();
        assert!(
            error.contains("another compaction is already running"),
            "unexpected error: {error}"
        );
        fs2::FileExt::unlock(&lock).unwrap();
        drop(lock);
        assert_compaction_fixture_intact(dir.path(), "after locked compaction rejection");

        // Parallel callers either win the lock or fail fast with the same
        // message; none may leave a corrupted database.
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
        let results: Vec<_> = std::thread::scope(|scope| {
            (0..4)
                .map(|_| {
                    let barrier = barrier.clone();
                    let path = dir.path().to_path_buf();
                    scope.spawn(move || {
                        barrier.wait();
                        super::compact_data_dir(&path)
                            .map(|_| ())
                            .map_err(|e| e.to_string())
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect()
        });
        assert!(
            results.iter().any(Result::is_ok),
            "no compaction succeeded: {results:?}"
        );
        for result in results {
            if let Err(error) = result {
                assert!(
                    error.contains("another compaction is already running"),
                    "unexpected parallel error: {error}"
                );
            }
        }
        assert_compaction_fixture_intact(dir.path(), "after parallel compactions");
    }

    #[test]
    fn store_open_and_compact_accept_valid_database_with_trailing_free_page() {
        use crate::columnar::{Settings, Storage};
        use serde_json::json;

        // Sealing a segment-storage collection frees the last allocated LMDB
        // page in the transaction that allocated it: `mm_last_pg` keeps that
        // page number while the file ends one page earlier because the page is
        // listed in the freeDB. That is a valid LMDB state (lmdb.h documents
        // that the file may be shorter than `mm_last_pg + 1`) and must neither
        // fail the startup header guard nor the offline compaction pre-check.
        let dir = tempfile::tempdir().unwrap();
        {
            let store = super::Store::open(dir.path()).unwrap();
            let settings = Settings {
                storage: Storage::Segment,
                ..Settings::default()
            };
            let coll = store.create_columnar_collection("docs", &settings).unwrap();
            for index in 0..300 {
                coll.insert_one(json!({
                    "_id": format!("id-{index:04}"),
                    "g": format!("g{}", index % 4),
                }))
                .unwrap();
            }
            store.seal_columnar("docs").unwrap();
            store.close();
        }

        let store = super::Store::open(dir.path()).unwrap();
        let coll = store.collection("docs").unwrap();
        assert_eq!(coll.count(&json!({})).unwrap(), 300);
        assert!(coll.find_by_key("id-0123").unwrap().is_some());
        store.close();

        super::compact_data_dir(dir.path()).unwrap();
        let store = super::Store::open(dir.path()).unwrap();
        let coll = store.collection("docs").unwrap();
        assert_eq!(coll.count(&json!({})).unwrap(), 300);
        assert!(coll.find_by_key("id-0123").unwrap().is_some());
        store.close();
    }

    #[test]
    fn compact_data_dir_reclaims_space_and_preserves_secondary_indexes() {
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        {
            let store = super::Store::open(dir.path()).unwrap();
            let docs = store
                .create_collection("docs", crate::vault::CollectionProfile::Standard)
                .unwrap();
            docs.create_index("kind", false).unwrap();
            for idx in 0..2000 {
                docs.insert_one(json!({
                    "_id": format!("d-{idx}"),
                    "kind": if idx % 2 == 0 { "keep" } else { "drop" },
                    "payload": "x".repeat(200),
                }))
                .unwrap();
            }
            assert_eq!(docs.delete(&json!({"kind": "drop"}), true).unwrap(), 1000);
            store.close();
        }
        let before = std::fs::metadata(dir.path().join("data.mdb"))
            .unwrap()
            .len();
        let report = super::compact_data_dir(dir.path()).unwrap();
        assert!(report.after_bytes < before, "space was not reclaimed");
        assert!(!dir.path().join(super::COMPACT_STAGING_FILE).exists());
        assert!(!dir.path().join(super::COMPACT_BACKUP_FILE).exists());

        let store = super::Store::open(dir.path()).unwrap();
        let docs = store.collection("docs").unwrap();
        assert_eq!(docs.count(&json!({})).unwrap(), 1000);
        assert_eq!(docs.count(&json!({"kind": "keep"})).unwrap(), 1000);
        assert_eq!(docs.count(&json!({"kind": "drop"})).unwrap(), 0);
        assert!(docs.find_by_key("d-0").unwrap().is_some());
        store.close();
    }

    // ----------------------------------------------------------------
    // Sharded catalog registry (P0-1 / P0-4)
    // ----------------------------------------------------------------

    fn sharded_catalog(name: &str, shards: usize) -> crate::shard::ShardCatalog {
        crate::shard::ShardCatalog {
            schema: crate::shard::CATALOG_SCHEMA,
            version: 3,
            name: name.to_string(),
            collection: "docs".into(),
            profile: "columnar".into(),
            settings: crate::columnar::Settings::default(),
            map_size: 64 * 1024 * 1024,
            key: crate::shard::ShardKey::Hash,
            routing_epoch: 1,
            routing_steps: Vec::new(),
            migration: None,
            last_reshard: None,
            state: crate::shard::CatalogState::Active,
            ttl_seconds: None,
            ttl_field: None,
            write_profile: String::new(),
            timeseries: None,
            encryption: None,
            events: None,
            ttl_purge_history: false,
            history_max_versions: None,
            graph: None,
            graph_rebuild: None,
            indexes: None,
            repair_required: false,
            replication_epoch: 0,
            shards: (0..shards)
                .map(|id| crate::shard::ShardEntry {
                    id,
                    path: format!("{name}/shard-{id:04}"),
                    rows: 0,
                    state: crate::shard::ShardState::Active,
                })
                .collect(),
            health: crate::shard::ShardHealth::default(),
        }
    }

    #[test]
    fn sharded_registration_is_listed_and_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = super::Store::open(dir.path()).unwrap();
            store
                .create_collection("plain", Default::default())
                .unwrap();
            let version = store
                .register_sharded("docs", &sharded_catalog("docs", 2))
                .unwrap();
            assert_eq!(version, 3);
            assert!(store.is_sharded("docs").unwrap());
            assert!(!store.is_sharded("plain").unwrap());
            assert_eq!(
                store.collections().unwrap(),
                vec!["docs".to_string(), "plain".to_string()]
            );
            assert_eq!(store.sharded_names().unwrap(), vec!["docs".to_string()]);

            let info = store.collections_info().unwrap();
            let docs = info
                .iter()
                .find(|item| item["name"] == serde_json::json!("docs"))
                .unwrap();
            assert_eq!(docs["sharded"], serde_json::json!(true));
            assert_eq!(docs["profile"], serde_json::json!("columnar"));
            assert_eq!(docs["shard_count"], serde_json::json!(2));
            assert_eq!(docs["shard_key"], serde_json::json!("hash"));
            assert_eq!(docs["catalog_version"], serde_json::json!(3));
            assert!(docs["columnar"].is_object());
            assert_eq!(docs["health"]["state"], serde_json::json!("degraded"));
            assert_eq!(docs["health"]["shards_total"], serde_json::json!(2));
            assert_eq!(docs["health"]["shards_missing"], serde_json::json!(2));
            assert_eq!(
                docs["health"]["active_catalog_version"],
                serde_json::json!(3)
            );

            let plain = info
                .iter()
                .find(|item| item["name"] == serde_json::json!("plain"))
                .unwrap();
            assert_eq!(plain["sharded"], serde_json::json!(false));
            assert_eq!(plain["profile"], serde_json::json!("standard"));
        }

        // Reopening the environment must preserve the registration (P0-1).
        let store = super::Store::open(dir.path()).unwrap();
        assert!(store.is_sharded("docs").unwrap());
        assert_eq!(store.sharded_catalog("docs").unwrap().unwrap().version, 3);
        assert_eq!(
            store.collection_profile("docs").unwrap(),
            Some(crate::vault::CollectionProfile::Columnar)
        );

        // The cheap state key wins over the state embedded in the catalog.
        store
            .set_sharded_state("docs", crate::shard::CatalogState::Dropping)
            .unwrap();
        let info = store.sharded_catalog_info("docs").unwrap().unwrap();
        assert_eq!(info.state, crate::shard::CatalogState::Dropping);
        assert_eq!(info.health.state, crate::shard::ShardHealthState::Dropping);

        // Dropping removes only the registration; the data lives elsewhere.
        assert!(store.drop_sharded("docs").unwrap());
        assert!(!store.drop_sharded("docs").unwrap());
        assert!(store.sharded_catalog("docs").unwrap().is_none());
        assert_eq!(store.collections().unwrap(), vec!["plain".to_string()]);
        assert!(store.collection("plain").is_ok());
    }

    #[test]
    fn sharded_registration_requires_matching_name_and_shards() {
        let dir = tempfile::tempdir().unwrap();
        let store = super::Store::open(dir.path()).unwrap();
        let mut catalog = sharded_catalog("docs", 1);
        assert!(store.register_sharded("other", &catalog).is_err());
        catalog.shards.clear();
        assert!(store.register_sharded("docs", &catalog).is_err());
        assert!(!store.is_sharded("docs").unwrap());
    }

    #[test]
    fn drop_collection_on_sharded_name_removes_registration() {
        let dir = tempfile::tempdir().unwrap();
        let store = super::Store::open(dir.path()).unwrap();
        store
            .register_sharded("docs", &sharded_catalog("docs", 1))
            .unwrap();
        assert!(store.drop_collection("docs").unwrap());
        assert!(!store.is_sharded("docs").unwrap());
        assert!(store.collections().unwrap().is_empty());
    }
}

#[cfg(test)]
mod sync_policy_tests {
    use super::*;

    #[test]
    fn default_policy_syncs_every_commit() {
        assert_eq!(sync_policy(false, 0), SyncPolicy::PerCommit);
    }

    #[test]
    fn interval_policy_skips_per_commit_sync() {
        assert_eq!(sync_policy(false, 100), SyncPolicy::Interval);
    }

    #[test]
    fn unsafe_writes_win_over_the_interval() {
        // An operator who asked for crash loss explicitly must not silently get
        // interval syncing on top of it.
        assert_eq!(sync_policy(true, 100), SyncPolicy::Unsafe);
        assert_eq!(sync_policy(true, 0), SyncPolicy::Unsafe);
    }
}
