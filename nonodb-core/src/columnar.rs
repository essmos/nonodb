//! General-purpose bucketed columnar collections.
//!
//! This is the experimental `columnar` profile. Documents are appended to an
//! open bucket as JSON, then sealed into the shared block-column format from
//! [`crate::bucket_codec`]. Point access uses a compact 64-bit id hash locator
//! keyed by the canonical `_id` encoding; the full `_id` is still stored in the
//! document columns and verified on every point read.
//!
//! The profile is intentionally independent from time-series semantics: there
//! is no time field, no series grouping, no time-window pruning, and no rollup.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound;

use heed::types::Bytes;
use heed::{Database, Env, PutFlags, RoTxn, RwTxn};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::bucket_codec::{
    decode_column, decode_column_at, decode_string_equality, encode_column_fast,
    encode_column_write, get_bytes, get_uvarint, put_bytes, put_uvarint, Compression,
    HARD_MAX_COLUMN_ROWS,
};
use crate::collection::{project_document, FindQuery, UpdateOutcome};
use crate::error::{Error, Result};
use crate::segment::{Codec, SegmentHeader, SegmentReader, SegmentWriter};

/// Metadata prefix for columnar settings.
pub const SETTINGS_META_PREFIX: &str = "col:";
/// Prefix of the dedicated LMDB sub-database.
pub const DB_PREFIX: &str = "colb:";

const MAGIC: &[u8; 4] = b"NCB1";
const WRITE_MAGIC: &[u8; 4] = b"NCWR";
const FORMAT_VERSION: u8 = 2;
const LEGACY_FORMAT_VERSION: u8 = 1;
const BLOCK_ROWS: usize = 32;
const LEGACY_BLOCK_ROWS: usize = 256;

const KEY_OPEN_ROW: u8 = 0x00;
const KEY_BUCKET: u8 = 0x01;
const KEY_ID: u8 = 0x02;
const KEY_POINTER: u8 = 0x03;
const KEY_OVERLAY: u8 = 0x04;
const KEY_DELETED: u8 = 0x05;
const KEY_OPEN_ID: u8 = 0x06;
const KEY_STATS: u8 = 0x07;
const KEY_RAW_ID: u8 = 0x08;
const KEY_OPEN_DOC: u8 = 0x09;
const KEY_GUARD: u8 = 0x0a;
const KEY_HAS_RAW: u8 = 0x0b;
const KEY_RAW_DOC: u8 = 0x0c;
const KEY_HAS_DELETED: u8 = 0x0d;
const KEY_ALL_GUARDS: u8 = 0x0e;
const KEY_SEG: u8 = 0x0f;
const KEY_BLOOM: u8 = 0x10;
const KEY_SEG_GEN: u8 = 0x11;
const SEG_RETIRED_PREFIX: &str = "seg-retired:";

const DEFAULT_BUCKET_MAX_DOCS: usize = 512;
const DEFAULT_BUCKET_MAX_BYTES: usize = 512 * 1024;
const HARD_BUCKET_MAX_BYTES: usize = 4 * 1024 * 1024;
const POINTER_LEN: usize = 16;
/// Default encoded-size threshold at or above which rows use the adaptive raw
/// layout instead of being folded into column blocks. Collections can override
/// it with `Settings::raw_row_threshold_bytes`; `0` disables the raw layout.
pub const DEFAULT_RAW_ROW_THRESHOLD_BYTES: usize = 32 * 1024;
const RAW_BUCKET_BIT: u64 = 1 << 63;

/// Whether the adaptive raw layout is enabled for a collection threshold.
/// `0` means never use `KEY_RAW_DOC`, not "every row is raw".
fn uses_raw_row(encoded_len: usize, threshold: usize) -> bool {
    threshold > 0 && encoded_len >= threshold
}

/// Whether an existing raw sidecar row must be migrated into the compact
/// column layout under the current threshold. `0` disables the raw layout, so
/// every raw row is eligible.
fn raw_row_eligible(encoded_len: usize, threshold: usize) -> bool {
    threshold == 0 || encoded_len < threshold
}

/// Trusted bulk import is opt-in and must only be used for an empty staging
/// collection whose input IDs are known to be unique. It skips the per-ID
/// existence probes; guard/locator writes still happen, so point reads work
/// after the import.
fn trusted_inserts() -> bool {
    std::env::var("NONODB_COLUMNAR_TRUSTED")
        .ok()
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"))
}

fn trusted_batch_checks(ids: &[String]) -> Vec<BatchIdCheck> {
    ids.iter()
        .map(|id| (fnv1a64(id.as_bytes()), Vec::new(), false))
        .collect()
}

/// Columnar collection settings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Storage {
    Legacy,
    #[default]
    Segment,
    SegmentLz4,
    SegmentRaw,
}

impl Storage {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "legacy" => Ok(Self::Legacy),
            "segment" | "segment-zstd" => Ok(Self::Segment),
            "segment-lz4" | "lz4" => Ok(Self::SegmentLz4),
            "segment-raw" | "none" => Ok(Self::SegmentRaw),
            other => Err(Error::Query(format!(
                "unknown columnar storage `{other}` (use legacy, segment, segment-lz4, or segment-raw)"
            ))),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Legacy => "legacy",
            Self::Segment => "segment",
            Self::SegmentLz4 => "segment-lz4",
            Self::SegmentRaw => "segment-raw",
        }
    }

    pub fn is_segment(self) -> bool {
        !matches!(self, Self::Legacy)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Settings {
    #[serde(default = "default_bucket_max_docs", alias = "bucketMaxDocs")]
    pub bucket_max_docs: usize,
    #[serde(default = "default_bucket_max_bytes", alias = "bucketMaxBytes")]
    pub bucket_max_bytes: usize,
    #[serde(default)]
    pub compression: Compression,
    #[serde(default)]
    pub storage: Storage,
    /// Rows at or above this encoded size use the adaptive raw layout. `0`
    /// disables adaptive raw rows; compaction migrates existing raw rows into
    /// compact column buckets/segments.
    #[serde(
        default = "default_raw_row_threshold_bytes",
        alias = "rawRowThresholdBytes"
    )]
    pub raw_row_threshold_bytes: usize,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            bucket_max_docs: DEFAULT_BUCKET_MAX_DOCS,
            bucket_max_bytes: DEFAULT_BUCKET_MAX_BYTES,
            compression: Compression::default(),
            storage: Storage::Segment,
            raw_row_threshold_bytes: DEFAULT_RAW_ROW_THRESHOLD_BYTES,
        }
    }
}

impl Settings {
    /// Sets the compression codec by name (`fast`, `balanced`, `max`).
    pub fn set_compression(&mut self, name: &str) -> Result<()> {
        self.compression = Compression::parse(name)?;
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        if self.bucket_max_docs == 0 || self.bucket_max_docs > HARD_MAX_COLUMN_ROWS {
            return Err(Error::Query(format!(
                "columnar `bucketMaxDocs` must be between 1 and {HARD_MAX_COLUMN_ROWS}"
            )));
        }
        if self.bucket_max_bytes == 0 || self.bucket_max_bytes > HARD_BUCKET_MAX_BYTES {
            return Err(Error::Query(format!(
                "columnar `bucketMaxBytes` must be between 1 and {HARD_BUCKET_MAX_BYTES}"
            )));
        }
        if self.raw_row_threshold_bytes > crate::store::MAX_DOCUMENT_BYTES {
            return Err(Error::Query(format!(
                "columnar `rawRowThresholdBytes` must be between 0 and {}",
                crate::store::MAX_DOCUMENT_BYTES
            )));
        }
        Ok(())
    }
}

fn default_bucket_max_docs() -> usize {
    DEFAULT_BUCKET_MAX_DOCS
}

fn default_bucket_max_bytes() -> usize {
    DEFAULT_BUCKET_MAX_BYTES
}

fn default_raw_row_threshold_bytes() -> usize {
    DEFAULT_RAW_ROW_THRESHOLD_BYTES
}

pub fn parse_settings(raw: &[u8]) -> Result<Settings> {
    let settings: Settings = serde_json::from_slice(raw)?;
    settings.validate()?;
    Ok(settings)
}

/// Storage statistics for a columnar collection.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stats {
    pub rows: u64,
    pub buckets: u64,
    pub open_buckets: u64,
    pub sealed_buckets: u64,
    pub id_entries: u64,
    pub deletes: u64,
    pub data_bytes: u64,
    pub open_bytes: u64,
    pub sealed_bytes: u64,
    pub id_bytes: u64,
    /// Bytes of adaptive raw sidecars (`KEY_RAW_DOC`). Raw staging buckets
    /// (`KEY_BUCKET` with a raw write header) and open rows are excluded.
    pub raw_bytes: u64,
    /// Number of adaptive raw sidecars (`KEY_RAW_DOC`).
    pub raw_rows: u64,
    /// Rows before tombstone subtraction. Internal to the counter cache.
    #[serde(skip)]
    pub(crate) total_rows: u64,
}

type Locator = (u64, u32);
type OverlayMap = BTreeMap<u64, Vec<(u32, Map<String, Value>)>>;

fn db_name(name: &str) -> String {
    format!("{DB_PREFIX}{name}")
}

fn corrupt(what: &str) -> Error {
    Error::Query(format!("corrupt columnar bucket: {what}"))
}

/// Test-only transactional failpoint used by crash/rollback drills.
pub(crate) fn failpoint(name: &str) -> Result<()> {
    #[cfg(debug_assertions)]
    if std::env::var("NONODB_COLUMNAR_FAILPOINT").ok().as_deref() == Some(name) {
        return Err(Error::Query(format!("columnar failpoint `{name}`")));
    }
    let _ = name;
    Ok(())
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn segment_generation(db: &Database<Bytes, Bytes>, txn: &RoTxn<'_>) -> Result<u64> {
    let Some(raw) = db.get(txn, &[KEY_SEG_GEN][..])? else {
        return Ok(0);
    };
    let bytes: [u8; 8] = raw
        .try_into()
        .map_err(|_| corrupt("malformed segment generation"))?;
    Ok(u64::from_be_bytes(bytes))
}

fn bump_segment_generation(db: &Database<Bytes, Bytes>, wtxn: &mut RwTxn<'_>) -> Result<()> {
    let next = segment_generation(db, &*wtxn)?.saturating_add(1);
    db.put(&mut *wtxn, &[KEY_SEG_GEN][..], &next.to_be_bytes())?;
    Ok(())
}

fn cache_scope_for(env: &Env, name: &str, generation: u64) -> u64 {
    // Every shard uses the same logical collection name (`docs`). The decoded
    // bucket cache must therefore include the environment identity, otherwise
    // concurrent shard reads share rows by bucket number. Use the env pointer
    // plus its path (not `env_identity`, which stats data.mdb on every row
    // lookup) so point/index reads stay on the fast path. The segment registry
    // generation salts the scope so a reader holding an older LMDB snapshot can
    // never repopulate a cache key used by the post-compaction layout.
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    (env as *const Env as usize).hash(&mut hasher);
    env.path().hash(&mut hasher);
    name.hash(&mut hasher);
    generation.hash(&mut hasher);
    hasher.finish()
}

fn cache_scope(env: &Env, name: &str, db: &Database<Bytes, Bytes>, txn: &RoTxn<'_>) -> Result<u64> {
    Ok(cache_scope_for(env, name, segment_generation(db, txn)?))
}

fn bucket_key(id: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(9);
    key.push(KEY_BUCKET);
    key.extend_from_slice(&id.to_be_bytes());
    key
}

/// Read-only source of sealed column buckets. The LMDB implementation is the
/// legacy source; segment-backed sources implement the same interface.
pub type BucketIter<'a> = Box<dyn Iterator<Item = Result<(u64, Cow<'a, [u8]>)>> + 'a>;

pub trait BucketSource<'a> {
    fn get(&self, id: u64) -> Result<Option<Cow<'a, [u8]>>>;
    fn iter(&self) -> Result<BucketIter<'a>>;
    fn last_id(&self) -> Result<Option<u64>> {
        let mut last = None;
        for item in self.iter()? {
            let (id, _) = item?;
            last = Some(id);
        }
        Ok(last)
    }
}

pub struct LmdbBuckets<'db, 'txn> {
    db: &'db Database<Bytes, Bytes>,
    txn: &'txn RoTxn<'txn>,
}

impl<'db, 'txn> LmdbBuckets<'db, 'txn> {
    fn new(db: &'db Database<Bytes, Bytes>, txn: &'txn RoTxn<'txn>) -> Self {
        Self { db, txn }
    }
}

impl<'a, 'db: 'a> BucketSource<'a> for LmdbBuckets<'db, 'a> {
    fn get(&self, id: u64) -> Result<Option<Cow<'a, [u8]>>> {
        Ok(self.db.get(self.txn, &bucket_key(id))?.map(Cow::Borrowed))
    }

    fn iter(&self) -> Result<BucketIter<'a>> {
        let iter = self.db.prefix_iter(self.txn, &[KEY_BUCKET][..])?;
        Ok(Box::new(iter.map(|item| {
            let (key, value) = item?;
            if key.len() != 9 {
                return Err(corrupt("malformed bucket key"));
            }
            Ok((
                u64::from_be_bytes(key[1..9].try_into().expect("8 bytes")),
                Cow::Borrowed(value),
            ))
        })))
    }
}

#[derive(Serialize, Deserialize)]
struct SegmentRecord {
    path: String,
    first_bucket: u64,
    last_bucket: u64,
    row_count: u64,
    bytes: u64,
}

struct SegmentBuckets {
    readers: Vec<std::sync::Arc<SegmentReader>>,
    index: Vec<(u64, usize)>,
}

static SEGMENT_READER_CACHE: std::sync::OnceLock<
    std::sync::Mutex<HashMap<String, std::sync::Arc<SegmentBuckets>>>,
> = std::sync::OnceLock::new();

fn segment_reader_cache(
) -> &'static std::sync::Mutex<HashMap<String, std::sync::Arc<SegmentBuckets>>> {
    SEGMENT_READER_CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn clear_segment_reader_cache() {
    if let Ok(mut cache) = segment_reader_cache().lock() {
        cache.clear();
    }
}

/// Stable in-process identity for caches. A path (or even an inode) can be
/// reused after a temp store is deleted while an old leaked `Env` still lives,
/// so combine the live `Env` address with the current data-file identity.
#[cfg(unix)]
fn env_identity(env: &Env) -> String {
    use std::os::unix::fs::MetadataExt;
    match std::fs::metadata(env.path().join("data.mdb")) {
        Ok(meta) => format!(
            "{:p}:{}:{}:{}:{}",
            env as *const Env,
            meta.dev(),
            meta.ino(),
            meta.len(),
            meta.mtime_nsec()
        ),
        Err(_) => format!("{:p}:{}", env as *const Env, env.path().display()),
    }
}

#[cfg(not(unix))]
fn env_identity(env: &Env) -> String {
    match std::fs::metadata(env.path().join("data.mdb")) {
        Ok(meta) => format!(
            "{:p}:{}:{}:{:?}",
            env as *const Env,
            env.path().display(),
            meta.len(),
            meta.modified().ok()
        ),
        Err(_) => format!("{:p}:{}", env as *const Env, env.path().display()),
    }
}

impl SegmentBuckets {
    fn open_cached(
        env: &Env,
        name: &str,
        db: &Database<Bytes, Bytes>,
        txn: &RoTxn<'_>,
    ) -> Result<std::sync::Arc<Self>> {
        // Registry mutations clear this cache explicitly and bump the persisted
        // generation (segment flush, compaction swap, and registry GC). A key
        // with the full LMDB entry count would reopen every segment after each
        // insert/delete; the generation changes only on registry mutations, so
        // stale readers cannot alias new buckets.
        let generation = segment_generation(db, txn)?;
        let key = format!("{:p}:{}:{}:{generation}", env, env.path().display(), name);
        if let Ok(cache) = segment_reader_cache().lock() {
            if let Some(cached) = cache.get(&key) {
                return Ok(std::sync::Arc::clone(cached));
            }
        }
        let built = std::sync::Arc::new(Self::open(env, name, db, txn)?);
        if let Ok(mut cache) = segment_reader_cache().lock() {
            cache.insert(key, std::sync::Arc::clone(&built));
        }
        Ok(built)
    }

    fn open(env: &Env, name: &str, db: &Database<Bytes, Bytes>, txn: &RoTxn<'_>) -> Result<Self> {
        let mut readers = Vec::new();
        let mut index = Vec::new();
        for item in db.prefix_iter(txn, &[KEY_SEG][..])? {
            let (_, raw) = item?;
            let record: SegmentRecord = bincode::deserialize(raw)
                .map_err(|error| Error::Query(format!("segment registry: {error}")))?;
            let reader = SegmentReader::open_cached(&env.path().join(&record.path))?;
            let reader_index = readers.len();
            for entry in reader.entries() {
                index.push((entry.bucket_id, reader_index));
            }
            readers.push(reader);
        }
        index.sort_unstable_by_key(|(bucket, _)| *bucket);
        let _ = name;
        Ok(Self { readers, index })
    }

    fn read_arc(&self, bucket: u64) -> Result<Option<std::sync::Arc<[u8]>>> {
        let Ok(position) = self
            .index
            .binary_search_by_key(&bucket, |(candidate, _)| *candidate)
        else {
            return Ok(None);
        };
        let (_, reader) = self.index[position];
        self.readers[reader].read_bucket_arc(bucket)
    }

    fn read(&self, bucket: u64) -> Result<Option<Vec<u8>>> {
        Ok(self.read_cow(bucket)?.map(Cow::into_owned))
    }

    fn read_cow(&self, bucket: u64) -> Result<Option<Cow<'_, [u8]>>> {
        let Ok(position) = self
            .index
            .binary_search_by_key(&bucket, |(candidate, _)| *candidate)
        else {
            return Ok(None);
        };
        let (_, reader) = self.index[position];
        self.readers[reader].read_bucket_cow(bucket)
    }

    fn keys(&self) -> impl Iterator<Item = u64> + '_ {
        self.index.iter().map(|(bucket, _)| *bucket)
    }

    fn ts_bounds(&self, bucket: u64) -> Option<(i64, i64)> {
        let position = self
            .index
            .binary_search_by_key(&bucket, |(candidate, _)| *candidate)
            .ok()?;
        let (_, reader) = self.index[position];
        let entry = self.readers[reader]
            .entries()
            .iter()
            .find(|entry| entry.bucket_id == bucket)?;
        Some((entry.min_ts, entry.max_ts))
    }
}

struct CompositeBuckets<'db, 'txn> {
    lmdb: LmdbBuckets<'db, 'txn>,
    segments: std::sync::Arc<SegmentBuckets>,
}

impl<'db, 'txn> CompositeBuckets<'db, 'txn> {
    fn open(
        env: &Env,
        name: &str,
        db: &'db Database<Bytes, Bytes>,
        txn: &'txn RoTxn<'txn>,
    ) -> Result<Self> {
        Ok(Self {
            lmdb: LmdbBuckets::new(db, txn),
            segments: SegmentBuckets::open_cached(env, name, db, txn)?,
        })
    }
}

impl<'db, 'txn> CompositeBuckets<'db, 'txn> {
    fn get_bucket(&self, id: u64) -> Result<Option<Cow<'_, [u8]>>> {
        if let Some(value) = self.lmdb.get(id)? {
            return Ok(Some(value));
        }
        self.segments.read_cow(id)
    }

    fn iter_buckets(&self) -> Result<BucketIter<'_>> {
        let mut keys: Vec<u64> = Vec::new();
        for item in self.lmdb.iter()? {
            keys.push(item?.0);
        }
        keys.extend(self.segments.keys());
        keys.sort_unstable();
        keys.dedup();
        Ok(Box::new(keys.into_iter().map(move |id| {
            let value = self
                .get_bucket(id)?
                .ok_or_else(|| corrupt("bucket disappeared during segment scan"))?;
            Ok((id, value))
        })))
    }

    fn last_bucket(&self) -> Result<Option<u64>> {
        let mut last = self.lmdb.last_id()?;
        if let Some(segment_last) = self.segments.index.last().map(|(id, _)| *id) {
            last = Some(last.map_or(segment_last, |value| value.max(segment_last)));
        }
        Ok(last)
    }
    fn ts_bounds(&self, bucket: u64) -> Option<(i64, i64)> {
        self.segments.ts_bounds(bucket)
    }
}

impl<'a, 'db: 'a, 'txn: 'a> BucketSource<'a> for &'a CompositeBuckets<'db, 'txn> {
    fn get(&self, id: u64) -> Result<Option<Cow<'a, [u8]>>> {
        self.get_bucket(id)
    }

    fn iter(&self) -> Result<BucketIter<'a>> {
        self.iter_buckets()
    }

    fn last_id(&self) -> Result<Option<u64>> {
        self.last_bucket()
    }
}

fn bucket_source<'a>(
    env: &Env,
    name: &str,
    db: &'a Database<Bytes, Bytes>,
    txn: &'a RoTxn<'a>,
) -> Result<CompositeBuckets<'a, 'a>> {
    CompositeBuckets::open(env, name, db, txn)
}

fn bucket_get<'a>(
    env: &Env,
    name: &str,
    db: &'a Database<Bytes, Bytes>,
    txn: &'a RoTxn<'a>,
    id: u64,
) -> Result<Option<Cow<'a, [u8]>>> {
    if let Some(value) = LmdbBuckets::new(db, txn).get(id)? {
        return Ok(Some(value));
    }
    let source = bucket_source(env, name, db, txn)?;
    Ok(source.segments.read(id)?.map(Cow::Owned))
}

fn bucket_snapshot(db: &Database<Bytes, Bytes>, txn: &RoTxn<'_>) -> Result<usize> {
    Ok(LmdbBuckets::new(db, txn)
        .last_id()?
        .map_or(0, |id| id.saturating_add(1) as usize))
}

fn open_id_key(id: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + id.len());
    key.push(KEY_OPEN_ID);
    key.extend_from_slice(id.as_bytes());
    key
}

fn open_row_key(id: u64, row: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(13);
    key.push(KEY_OPEN_ROW);
    key.extend_from_slice(&id.to_be_bytes());
    key.extend_from_slice(&row.to_be_bytes());
    key
}

fn raw_id_key(id: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + id.len());
    key.push(KEY_RAW_ID);
    key.extend_from_slice(id.as_bytes());
    key
}

fn raw_doc_key(bucket: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(9);
    key.push(KEY_RAW_DOC);
    key.extend_from_slice(&bucket.to_be_bytes());
    key
}

const BLOOM_BITS: u64 = 65536;
const BLOOM_BYTES: usize = (BLOOM_BITS / 8) as usize;

fn bloom_key(bucket: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(9);
    key.push(KEY_BLOOM);
    key.extend_from_slice(&bucket.to_be_bytes());
    key
}

fn bloom_bits(field: &str, value: &str) -> (u64, u64) {
    let mut first = fnv1a64(field.as_bytes());
    first ^= 0x9e37_79b9_7f4a_7c15;
    first = first.wrapping_mul(0x1000_0000_01b3);
    let second = fnv1a64(value.as_bytes());
    (
        first % BLOOM_BITS,
        (first.rotate_left(17) ^ second) % BLOOM_BITS,
    )
}

fn write_bucket_bloom(
    db: &Database<Bytes, Bytes>,
    wtxn: &mut RwTxn<'_>,
    bucket: u64,
    rows: &[Map<String, Value>],
) -> Result<()> {
    let mut bloom = vec![0u8; BLOOM_BYTES];
    for row in rows {
        for (field, value) in row {
            let Some(value) = value.as_str() else {
                continue;
            };
            let (a, b) = bloom_bits(field, value);
            bloom[(a / 8) as usize] |= 1 << (a % 8);
            bloom[(b / 8) as usize] |= 1 << (b % 8);
        }
    }
    stats_put(db, &mut *wtxn, &bloom_key(bucket), &bloom)?;
    Ok(())
}

fn bloom_might_contain(raw: &[u8], equalities: &[(String, Value)]) -> bool {
    if raw.len() != BLOOM_BYTES {
        return true;
    }
    for (field, value) in equalities {
        let Some(value) = value.as_str() else {
            return true;
        };
        let (a, b) = bloom_bits(field, value);
        if raw[(a / 8) as usize] & (1 << (a % 8)) == 0
            || raw[(b / 8) as usize] & (1 << (b % 8)) == 0
        {
            return false;
        }
    }
    true
}

fn guard_key(id: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + id.len());
    key.push(KEY_GUARD);
    key.extend_from_slice(id.as_bytes());
    key
}

fn open_doc_key(id: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + id.len());
    key.push(KEY_OPEN_DOC);
    key.extend_from_slice(id.as_bytes());
    key
}

fn encode_open_doc(locator: Locator, encoded: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(12 + encoded.len());
    out.extend_from_slice(&locator.0.to_be_bytes());
    out.extend_from_slice(&locator.1.to_be_bytes());
    out.extend_from_slice(encoded);
    out
}

fn decode_open_doc(raw: &[u8]) -> Result<(Locator, &[u8])> {
    if raw.len() < 12 {
        return Err(corrupt("malformed open document"));
    }
    let bucket = u64::from_be_bytes(raw[..8].try_into().expect("8 bytes"));
    let row = u32::from_be_bytes(raw[8..12].try_into().expect("4 bytes"));
    Ok(((bucket, row), &raw[12..]))
}

fn read_open_doc(
    txn: &RoTxn<'_>,
    db: &Database<Bytes, Bytes>,
    id: &str,
) -> Result<Option<(Locator, Map<String, Value>)>> {
    read_open_doc_mode(txn, db, id, true)
}

fn read_open_doc_mode(
    txn: &RoTxn<'_>,
    db: &Database<Bytes, Bytes>,
    id: &str,
    check_deleted: bool,
) -> Result<Option<(Locator, Map<String, Value>)>> {
    let Some(raw) = db.get(txn, &open_doc_key(id))? else {
        return Ok(None);
    };
    let (locator, encoded) = decode_open_doc(raw)?;
    if check_deleted && db.get(txn, &deleted_key(locator.0, locator.1))?.is_some() {
        return Ok(None);
    }
    Ok(Some((locator, serde_json::from_slice(encoded)?)))
}

#[derive(Clone, Copy)]
struct OpenTail {
    disk_bucket: u64,
    disk_count: u32,
    disk_bytes: u32,
    next_row: u32,
    bytes: u32,
}

fn open_tails() -> &'static std::sync::Mutex<
    std::collections::HashMap<usize, std::collections::HashMap<String, OpenTail>>,
> {
    static CACHE: std::sync::OnceLock<
        std::sync::Mutex<
            std::collections::HashMap<usize, std::collections::HashMap<String, OpenTail>>,
        >,
    > = std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn env_cache_key(env: &Env) -> usize {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    env.path().as_os_str().hash(&mut hasher);
    (env as *const Env as usize) ^ (hasher.finish() as usize)
}

fn scan_open_tail(txn: &RoTxn<'_>, db: &Database<Bytes, Bytes>, bucket: u64) -> Result<(u32, u32)> {
    let mut next_row = 0u32;
    let mut bytes = 0u32;
    for item in db.prefix_iter(txn, &[KEY_OPEN_ROW][..])? {
        let (key, value) = item?;
        if key.len() != 13 {
            continue;
        }
        let key_bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
        let row = u32::from_be_bytes(key[9..13].try_into().expect("4 bytes"));
        if key_bucket == bucket {
            next_row = next_row.max(row.saturating_add(1));
            bytes = bytes.saturating_add(value.len() as u32);
        }
    }
    for item in db.prefix_iter(txn, &[KEY_OPEN_DOC][..])? {
        let (_, value) = item?;
        let (locator, encoded) = decode_open_doc(value)?;
        if locator.0 == bucket {
            next_row = next_row.max(locator.1.saturating_add(1));
            bytes = bytes.saturating_add(encoded.len() as u32);
        }
    }
    Ok((next_row, bytes))
}

fn existing_open_tail(env: &Env, name: &str) -> Option<(u64, u32, u32)> {
    let env_key = env_cache_key(env);
    open_tails().lock().ok().and_then(|cache| {
        cache
            .get(&env_key)
            .and_then(|by_name| by_name.get(name))
            .map(|tail| (tail.disk_bucket, tail.next_row, tail.bytes))
    })
}

fn cached_open_tail(
    txn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    db: &Database<Bytes, Bytes>,
    disk: (u64, u32, u32),
) -> Result<(u32, u32)> {
    let env_key = env_cache_key(env);
    if let Ok(cache) = open_tails().lock() {
        if let Some(tail) = cache.get(&env_key).and_then(|by_name| by_name.get(name)) {
            if tail.disk_bucket == disk.0 && tail.disk_count == disk.1 && tail.disk_bytes == disk.2
            {
                return Ok((tail.next_row, tail.bytes));
            }
        }
    }
    let (next_row, bytes) = scan_open_tail(txn, db, disk.0)?;
    if let Ok(mut cache) = open_tails().lock() {
        let by_name = cache.entry(env_key).or_default();
        if let Some(tail) = by_name.get_mut(name) {
            *tail = OpenTail {
                disk_bucket: disk.0,
                disk_count: disk.1,
                disk_bytes: disk.2,
                next_row,
                bytes,
            };
        } else {
            by_name.insert(
                name.to_string(),
                OpenTail {
                    disk_bucket: disk.0,
                    disk_count: disk.1,
                    disk_bytes: disk.2,
                    next_row,
                    bytes,
                },
            );
        }
    }
    Ok((next_row, bytes))
}

fn set_cached_open_tail(env: &Env, name: &str, disk: (u64, u32, u32), next_row: u32, bytes: u32) {
    let env_key = env_cache_key(env);
    if let Ok(mut cache) = open_tails().lock() {
        let by_name = cache.entry(env_key).or_default();
        let tail = OpenTail {
            disk_bucket: disk.0,
            disk_count: disk.1,
            disk_bytes: disk.2,
            next_row,
            bytes,
        };
        if let Some(existing) = by_name.get_mut(name) {
            *existing = tail;
        } else {
            by_name.insert(name.to_string(), tail);
        }
    }
}

fn clear_cached_open_tail(env: &Env, name: &str) {
    if let Ok(mut cache) = open_tails().lock() {
        if let Some(by_name) = cache.get_mut(&env_cache_key(env)) {
            by_name.remove(name);
        }
    }
}

type MarkedSet =
    std::sync::Mutex<std::collections::HashMap<usize, std::collections::HashSet<String>>>;

fn sealed_collections() -> &'static MarkedSet {
    static SET: std::sync::OnceLock<MarkedSet> = std::sync::OnceLock::new();
    SET.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn raw_collections() -> &'static MarkedSet {
    static SET: std::sync::OnceLock<MarkedSet> = std::sync::OnceLock::new();
    SET.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn unsealed_collections() -> &'static MarkedSet {
    static SET: std::sync::OnceLock<MarkedSet> = std::sync::OnceLock::new();
    SET.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn unraw_collections() -> &'static MarkedSet {
    static SET: std::sync::OnceLock<MarkedSet> = std::sync::OnceLock::new();
    SET.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn mark_missing_collection(set: &MarkedSet, env: &Env, name: &str) {
    let env_key = env_cache_key(env);
    if let Ok(mut sets) = set.lock() {
        sets.entry(env_key).or_default().insert(name.to_string());
    }
}

fn unmark_collection(set: &MarkedSet, env: &Env, name: &str) {
    let env_key = env_cache_key(env);
    if let Ok(mut sets) = set.lock() {
        if let Some(by_name) = sets.get_mut(&env_key) {
            by_name.remove(name);
        }
    }
}

fn marked_contains(set: &MarkedSet, env: &Env, name: &str) -> bool {
    let env_key = env_cache_key(env);
    set.lock()
        .ok()
        .and_then(|sets| sets.get(&env_key).map(|by_name| by_name.contains(name)))
        .unwrap_or(false)
}

fn mark_collection(set: &MarkedSet, env: &Env, name: &str) {
    let env_key = env_cache_key(env);
    if let Ok(mut sets) = set.lock() {
        sets.entry(env_key).or_default().insert(name.to_string());
    }
}

fn mark_sealed(env: &Env, name: &str) {
    mark_collection(sealed_collections(), env, name);
    unmark_collection(unsealed_collections(), env, name);
}

fn has_sealed(env: &Env, name: &str, db: &Database<Bytes, Bytes>, txn: &RoTxn<'_>) -> bool {
    if marked_contains(sealed_collections(), env, name) {
        return true;
    }
    if marked_contains(unsealed_collections(), env, name) {
        return false;
    }
    let sealed = db.get(txn, &stats_key()).ok().flatten().is_some();
    if sealed {
        mark_sealed(env, name);
    } else {
        mark_missing_collection(unsealed_collections(), env, name);
    }
    sealed
}

fn has_raw(env: &Env, name: &str, db: &Database<Bytes, Bytes>, txn: &RoTxn<'_>) -> bool {
    if marked_contains(raw_collections(), env, name) {
        return true;
    }
    if marked_contains(unraw_collections(), env, name) {
        return false;
    }
    let found = db.get(txn, &[KEY_HAS_RAW][..]).ok().flatten().is_some();
    if found {
        mark_collection(raw_collections(), env, name);
    } else {
        mark_missing_collection(unraw_collections(), env, name);
    }
    found
}

fn deleted_collections() -> &'static MarkedSet {
    static SET: std::sync::OnceLock<MarkedSet> = std::sync::OnceLock::new();
    SET.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn no_deletions_collections() -> &'static MarkedSet {
    static SET: std::sync::OnceLock<MarkedSet> = std::sync::OnceLock::new();
    SET.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn has_deletions(
    env: &Env,
    name: &str,
    db: &Database<Bytes, Bytes>,
    txn: &RoTxn<'_>,
) -> Result<bool> {
    if marked_contains(deleted_collections(), env, name) {
        return Ok(true);
    }
    if marked_contains(no_deletions_collections(), env, name) {
        return Ok(false);
    }
    let found = db.get(txn, &[KEY_HAS_DELETED][..])?.is_some();
    if found {
        mark_collection(deleted_collections(), env, name);
    } else {
        mark_missing_collection(no_deletions_collections(), env, name);
    }
    Ok(found)
}

fn mark_has_deletions(
    env: &Env,
    name: &str,
    db: &Database<Bytes, Bytes>,
    wtxn: &mut RwTxn<'_>,
) -> Result<()> {
    if marked_contains(deleted_collections(), env, name) {
        return Ok(());
    }
    stats_put(db, &mut *wtxn, &[KEY_HAS_DELETED][..], b"")?;
    mark_collection(deleted_collections(), env, name);
    unmark_collection(no_deletions_collections(), env, name);
    Ok(())
}

fn mark_raw(env: &Env, name: &str, db: &Database<Bytes, Bytes>, txn: &mut RwTxn<'_>) -> Result<()> {
    if marked_contains(raw_collections(), env, name) {
        return Ok(());
    }
    if db.get(&*txn, &[KEY_HAS_RAW][..])?.is_none() {
        stats_put(db, txn, &[KEY_HAS_RAW][..], b"")?;
    }
    mark_collection(raw_collections(), env, name);
    unmark_collection(unraw_collections(), env, name);
    Ok(())
}

fn encode_raw_locator(locator: Locator) -> [u8; 12] {
    let mut out = [0u8; 12];
    out[..8].copy_from_slice(&locator.0.to_be_bytes());
    out[8..].copy_from_slice(&locator.1.to_be_bytes());
    out
}

fn decode_raw_locator(raw: &[u8]) -> Result<Locator> {
    if raw.len() != 12 {
        return Err(corrupt("malformed raw id locator"));
    }
    Ok((
        u64::from_be_bytes(raw[..8].try_into().expect("8 bytes")),
        u32::from_be_bytes(raw[8..].try_into().expect("4 bytes")),
    ))
}

fn read_raw_locator(
    txn: &RoTxn<'_>,
    db: &Database<Bytes, Bytes>,
    id: &str,
) -> Result<Option<Locator>> {
    db.get(txn, &raw_id_key(id))?
        .map(decode_raw_locator)
        .transpose()
}

fn read_id_locators(
    txn: &RoTxn<'_>,
    db: &Database<Bytes, Bytes>,
    id: &str,
) -> Result<Vec<Locator>> {
    let mut out = Vec::new();
    if let Some(locator) = read_raw_locator(txn, db, id)? {
        out.push(locator);
    }
    out.extend(read_locators(txn, db, fnv1a64(id.as_bytes()))?);
    if let Some(raw) = db.get(txn, &guard_key(id))? {
        out.push(decode_raw_locator(raw)?);
    }
    if let Some(raw) = db.get(txn, &open_doc_key(id))? {
        out.push(decode_open_doc(raw)?.0);
    }
    if out.is_empty() {
        let bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
        if db.get(txn, &raw_doc_key(bucket))?.is_some() {
            out.push((bucket, 0));
        }
    }
    Ok(out)
}

/// Locator probes after the caller has already checked guard/open keys.
fn read_remaining_locators(
    txn: &RoTxn<'_>,
    db: &Database<Bytes, Bytes>,
    id: &str,
) -> Result<Vec<Locator>> {
    let mut out = read_locators(txn, db, fnv1a64(id.as_bytes()))?;
    if out.is_empty() {
        if let Some(locator) = read_raw_locator(txn, db, id)? {
            out.push(locator);
        }
    }
    if out.is_empty() {
        let bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
        if db.get(txn, &raw_doc_key(bucket))?.is_some() {
            out.push((bucket, 0));
        }
    }
    Ok(out)
}

fn id_key(hash: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(9);
    key.push(KEY_ID);
    key.extend_from_slice(&hash.to_be_bytes());
    key
}

fn stats_key() -> [u8; 1] {
    [KEY_STATS]
}

const STATS_MAGIC: &[u8; 4] = b"NS3\0";

#[derive(Serialize, Deserialize)]
struct StatsCache {
    magic: [u8; 4],
    total_rows: u64,
    stats: Stats,
}

fn read_stats_cache(db: &Database<Bytes, Bytes>, txn: &RoTxn<'_>) -> Result<Option<Stats>> {
    let Some(raw) = db.get(txn, &stats_key())? else {
        return Ok(None);
    };
    if raw.len() < 12 || &raw[8..12] != STATS_MAGIC {
        return Ok(None);
    }
    let cache: StatsCache = bincode::deserialize(&raw[12..])
        .map_err(|error| Error::Query(format!("stats cache: {error}")))?;
    if &cache.magic != STATS_MAGIC {
        return Ok(None);
    }
    let mut stats = cache.stats;
    stats.total_rows = cache.total_rows;
    Ok(Some(stats))
}

fn write_stats_cache(
    db: &Database<Bytes, Bytes>,
    txn: &mut RwTxn<'_>,
    stats: &Stats,
) -> Result<()> {
    let cache = StatsCache {
        magic: *STATS_MAGIC,
        total_rows: stats.total_rows,
        stats: stats.clone(),
    };
    let encoded = bincode::serialize(&cache)
        .map_err(|error| Error::Query(format!("stats cache: {error}")))?;
    let mut raw = Vec::with_capacity(12 + encoded.len());
    raw.extend_from_slice(&stats.rows.to_be_bytes());
    raw.extend_from_slice(STATS_MAGIC);
    raw.extend_from_slice(&encoded);
    db.put(txn, &stats_key(), &raw)?;
    Ok(())
}

fn apply_stats_entry(stats: &mut Stats, key: &[u8], value: &[u8], sign: i64) {
    let add = |slot: &mut u64, amount: u64| {
        if sign >= 0 {
            *slot = slot.saturating_add(amount);
        } else {
            *slot = slot.saturating_sub(amount);
        }
    };
    match key.first() {
        Some(&KEY_OPEN_ROW) => {
            if sign >= 0 {
                stats.total_rows = stats.total_rows.saturating_add(1);
            } else {
                stats.total_rows = stats.total_rows.saturating_sub(1);
            }
            add(&mut stats.data_bytes, value.len() as u64);
            add(&mut stats.open_bytes, value.len() as u64);
        }
        Some(&KEY_OPEN_DOC) => {
            if sign >= 0 {
                stats.total_rows = stats.total_rows.saturating_add(1);
            } else {
                stats.total_rows = stats.total_rows.saturating_sub(1);
            }
            let encoded = value.len().saturating_sub(12) as u64;
            add(&mut stats.data_bytes, encoded);
            add(&mut stats.open_bytes, encoded);
            add(&mut stats.id_bytes, 12);
        }
        Some(&KEY_RAW_DOC) => {
            if sign >= 0 {
                stats.total_rows = stats.total_rows.saturating_add(1);
                stats.raw_rows = stats.raw_rows.saturating_add(1);
            } else {
                stats.total_rows = stats.total_rows.saturating_sub(1);
                stats.raw_rows = stats.raw_rows.saturating_sub(1);
            }
            add(&mut stats.data_bytes, value.len() as u64);
            add(&mut stats.open_bytes, value.len() as u64);
            add(&mut stats.raw_bytes, value.len() as u64);
        }
        Some(&KEY_BUCKET) => {
            if sign >= 0 {
                stats.sealed_buckets = stats.sealed_buckets.saturating_add(1);
                stats.buckets = stats.buckets.saturating_add(1);
            } else {
                stats.sealed_buckets = stats.sealed_buckets.saturating_sub(1);
                stats.buckets = stats.buckets.saturating_sub(1);
            }
            add(&mut stats.data_bytes, value.len() as u64);
            add(&mut stats.sealed_bytes, value.len() as u64);
            let rows = if value.starts_with(WRITE_MAGIC) {
                let mut pos = 4;
                get_uvarint(value, &mut pos).unwrap_or(0)
            } else {
                decode_bucket_header(value)
                    .map(|(_, rows, _)| rows as u64)
                    .unwrap_or(0)
            };
            if sign >= 0 {
                stats.total_rows = stats.total_rows.saturating_add(rows as u64);
            } else {
                stats.total_rows = stats.total_rows.saturating_sub(rows as u64);
            }
            if value.starts_with(WRITE_MAGIC) {
                add(&mut stats.open_bytes, value.len() as u64);
            }
        }
        Some(&KEY_POINTER) => {
            if let Some((_, count, _)) = decode_pointer(value) {
                if count > 0 {
                    if sign >= 0 {
                        stats.open_buckets = stats.open_buckets.saturating_add(1);
                        stats.buckets = stats.buckets.saturating_add(1);
                    } else {
                        stats.open_buckets = stats.open_buckets.saturating_sub(1);
                        stats.buckets = stats.buckets.saturating_sub(1);
                    }
                }
            }
        }
        Some(&KEY_SEG) => {
            if let Ok(record) = bincode::deserialize::<SegmentRecord>(value) {
                if sign >= 0 {
                    stats.total_rows = stats.total_rows.saturating_add(record.row_count);
                    stats.sealed_buckets = stats.sealed_buckets.saturating_add(1);
                    stats.buckets = stats.buckets.saturating_add(1);
                } else {
                    stats.total_rows = stats.total_rows.saturating_sub(record.row_count);
                    stats.sealed_buckets = stats.sealed_buckets.saturating_sub(1);
                    stats.buckets = stats.buckets.saturating_sub(1);
                }
                add(&mut stats.data_bytes, record.bytes);
                add(&mut stats.sealed_bytes, record.bytes);
            }
        }
        Some(&KEY_ID) | Some(&KEY_RAW_ID) | Some(&KEY_GUARD) => {
            if sign >= 0 {
                stats.id_entries = stats.id_entries.saturating_add(1);
            } else {
                stats.id_entries = stats.id_entries.saturating_sub(1);
            }
            add(&mut stats.id_bytes, (key.len() + value.len()) as u64);
        }
        Some(&KEY_DELETED) => {
            if sign >= 0 {
                stats.deletes = stats.deletes.saturating_add(1);
            } else {
                stats.deletes = stats.deletes.saturating_sub(1);
            }
        }
        _ => {}
    }
    stats.rows = stats.total_rows.saturating_sub(stats.deletes);
}

fn load_stats_for_mutation(db: &Database<Bytes, Bytes>, txn: &RoTxn<'_>) -> Result<Stats> {
    if let Some(stats) = read_stats_cache(db, txn)? {
        return Ok(stats);
    }
    if db.get(txn, &stats_key())?.is_none() {
        return Ok(Stats::default());
    }
    legacy_stats_fast(db, txn)
}

fn stats_put(
    db: &Database<Bytes, Bytes>,
    txn: &mut RwTxn<'_>,
    key: &[u8],
    value: &[u8],
) -> Result<()> {
    if key == stats_key() {
        db.put(txn, key, value)?;
        return Ok(());
    }
    let previous = db.get(&*txn, key)?;
    let mut stats = load_stats_for_mutation(db, &*txn)?;
    if let Some(old) = previous {
        apply_stats_entry(&mut stats, key, old, -1);
    }
    apply_stats_entry(&mut stats, key, value, 1);
    db.put(&mut *txn, key, value)?;
    write_stats_cache(db, txn, &stats)?;
    Ok(())
}

fn stats_put_with_flags(
    db: &Database<Bytes, Bytes>,
    txn: &mut RwTxn<'_>,
    flags: PutFlags,
    key: &[u8],
    value: &[u8],
) -> Result<()> {
    if key == stats_key() {
        db.put_with_flags(txn, flags, key, value)?;
        return Ok(());
    }
    let previous = db.get(&*txn, key)?;
    let mut stats = load_stats_for_mutation(db, &*txn)?;
    if let Some(old) = previous {
        apply_stats_entry(&mut stats, key, old, -1);
    }
    apply_stats_entry(&mut stats, key, value, 1);
    match db.put_with_flags(&mut *txn, flags, key, value) {
        Ok(()) => {}
        Err(heed::Error::Mdb(heed::MdbError::KeyExist)) => {
            return Err(Error::DuplicateKey(
                String::from_utf8_lossy(key).into_owned(),
            ))
        }
        Err(error) => return Err(error.into()),
    }
    write_stats_cache(db, txn, &stats)?;
    Ok(())
}

fn stats_delete(db: &Database<Bytes, Bytes>, txn: &mut RwTxn<'_>, key: &[u8]) -> Result<()> {
    if key == stats_key() {
        db.delete(txn, key)?;
        return Ok(());
    }
    let previous = db.get(&*txn, key)?;
    let Some(old) = previous else {
        db.delete(&mut *txn, key)?;
        return Ok(());
    };
    let mut stats = load_stats_for_mutation(db, &*txn)?;
    apply_stats_entry(&mut stats, key, old, -1);
    db.delete(&mut *txn, key)?;
    write_stats_cache(db, txn, &stats)?;
    Ok(())
}

#[cfg(test)]
pub(crate) static STATS_LEGACY_ENTRIES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
#[cfg(test)]
pub(crate) static SCAN_DOCS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
pub(crate) fn note_scan_docs(count: usize) {
    SCAN_DOCS.fetch_add(count as u64, std::sync::atomic::Ordering::Relaxed);
}
#[cfg(not(test))]
fn note_scan_docs(_count: usize) {}

fn legacy_stats_fast(db: &Database<Bytes, Bytes>, txn: &RoTxn<'_>) -> Result<Stats> {
    let mut stats = Stats::default();
    let mut non_id_entries = 0u64;
    for prefix in [
        &[KEY_OPEN_ROW][..],
        &[KEY_BUCKET][..],
        &[KEY_POINTER][..],
        &[KEY_DELETED][..],
        &[KEY_RAW_ID][..],
        &[KEY_OPEN_DOC][..],
        &[KEY_RAW_DOC][..],
        &[KEY_SEG][..],
    ] {
        for item in db.prefix_iter(txn, prefix)? {
            let (key, value) = item?;
            #[cfg(test)]
            STATS_LEGACY_ENTRIES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            apply_stats_entry(&mut stats, key, value, 1);
            non_id_entries = non_id_entries.saturating_add(1);
        }
    }
    // The id locator and guard entries dominate a 100M shard. Their exact
    // byte count needs a full prefix scan, so the legacy read path derives
    // their count from LMDB's O(1) entry statistic and uses the measured
    // 28-byte average per id entry. New writes persist exact counters.
    let total_entries = db.stat(txn)?.entries as u64;
    let id_entries = total_entries.saturating_sub(non_id_entries);
    stats.id_entries = id_entries;
    stats.id_bytes = stats.id_bytes.saturating_add(id_entries.saturating_mul(28));
    Ok(stats)
}

fn read_visible_stats(db: &Database<Bytes, Bytes>, txn: &RoTxn<'_>) -> Result<Option<u64>> {
    let Some(raw) = db.get(txn, &stats_key())? else {
        return Ok(None);
    };
    let Some(bytes) = raw.get(..8) else {
        return Err(corrupt("malformed row-count cache"));
    };
    Ok(Some(u64::from_be_bytes(bytes.try_into().expect("8 bytes"))))
}

fn write_visible_stats(db: &Database<Bytes, Bytes>, txn: &mut RwTxn<'_>, rows: u64) -> Result<()> {
    if let Some(mut stats) = read_stats_cache(db, &*txn)? {
        stats.rows = rows;
        write_stats_cache(db, txn, &stats)?;
    } else {
        // Keep a single persisted representation. Writing the bare 8-byte row
        // count here used to replace a full stats cache and leave the first
        // eight bytes (read by `count({})`) disagreeing with the bincode stats
        // cache (read by `stats()`), i.e. `count({})` could stay one short of
        // `find({}).len()`. Upgrade the legacy/short form to a full cache so
        // both readers always see the same value.
        let mut stats = match db.get(txn, &stats_key())? {
            Some(_) => legacy_stats_fast(db, &*txn)?,
            None => Stats::default(),
        };
        stats.rows = rows;
        write_stats_cache(db, txn, &stats)?;
    }
    Ok(())
}

#[allow(dead_code)]
fn increment_visible(db: &Database<Bytes, Bytes>, txn: &mut RwTxn<'_>) -> Result<()> {
    add_visible(db, txn, 1)
}

fn add_visible(db: &Database<Bytes, Bytes>, txn: &mut RwTxn<'_>, delta: u64) -> Result<()> {
    if let Some(rows) = read_visible_stats(db, &*txn)? {
        write_visible_stats(db, txn, rows.saturating_add(delta))?;
    }
    Ok(())
}

#[allow(dead_code)]
fn decrement_visible(db: &Database<Bytes, Bytes>, txn: &mut RwTxn<'_>) -> Result<()> {
    if let Some(rows) = read_visible_stats(db, &*txn)? {
        write_visible_stats(db, txn, rows.saturating_sub(1))?;
    }
    Ok(())
}

#[allow(dead_code)]
fn remove_visible(db: &Database<Bytes, Bytes>, txn: &mut RwTxn<'_>, count: u64) -> Result<()> {
    if count == 0 {
        return Ok(());
    }
    if let Some(rows) = read_visible_stats(db, &*txn)? {
        write_visible_stats(db, txn, rows.saturating_sub(count))?;
    }
    Ok(())
}

fn pointer_key() -> [u8; 1] {
    [KEY_POINTER]
}

fn overlay_key(bucket: u64, row: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(13);
    key.push(KEY_OVERLAY);
    key.extend_from_slice(&bucket.to_be_bytes());
    key.extend_from_slice(&row.to_be_bytes());
    key
}

fn deleted_key(bucket: u64, row: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(13);
    key.push(KEY_DELETED);
    key.extend_from_slice(&bucket.to_be_bytes());
    key.extend_from_slice(&row.to_be_bytes());
    key
}

fn key_locator(key: &[u8]) -> Option<Locator> {
    if key.len() != 13 {
        return None;
    }
    Some((
        u64::from_be_bytes(key[1..9].try_into().ok()?),
        u32::from_be_bytes(key[9..13].try_into().ok()?),
    ))
}

fn encode_pointer(id: u64, count: u32, bytes: u32) -> [u8; POINTER_LEN] {
    let mut out = [0u8; POINTER_LEN];
    out[..8].copy_from_slice(&id.to_be_bytes());
    out[8..12].copy_from_slice(&count.to_be_bytes());
    out[12..].copy_from_slice(&bytes.to_be_bytes());
    out
}

fn decode_pointer(raw: &[u8]) -> Option<(u64, u32, u32)> {
    if raw.len() != POINTER_LEN {
        return None;
    }
    Some((
        u64::from_be_bytes(raw[..8].try_into().ok()?),
        u32::from_be_bytes(raw[8..12].try_into().ok()?),
        u32::from_be_bytes(raw[12..].try_into().ok()?),
    ))
}

fn path_key(parts: &[String]) -> String {
    serde_json::to_string(parts).expect("string path")
}

fn set_path_parts(doc: &mut Map<String, Value>, parts: &[String], value: Value) -> Result<()> {
    if parts.is_empty() {
        return Err(corrupt("empty document path"));
    }
    let mut current = doc;
    for part in &parts[..parts.len() - 1] {
        let entry = current
            .entry(part.clone())
            .or_insert_with(|| Value::Object(Map::new()));
        if !entry.is_object() {
            *entry = Value::Object(Map::new());
        }
        current = entry.as_object_mut().expect("object inserted");
    }
    current.insert(parts[parts.len() - 1].clone(), value);
    Ok(())
}

#[derive(Default)]
struct PathInterner {
    parts: Vec<Vec<String>>,
    names: Vec<String>,
    children: Vec<HashMap<String, usize>>,
}

impl PathInterner {
    fn new() -> Self {
        Self {
            parts: vec![Vec::new()],
            names: vec![String::new()],
            children: vec![HashMap::new()],
        }
    }

    fn intern(&mut self, parent: usize, key: &str) -> usize {
        if let Some(existing) = self.children[parent].get(key) {
            return *existing;
        }
        let id = self.names.len();
        let mut parts = self.parts[parent].clone();
        parts.push(key.to_string());
        self.names.push(path_key(&parts));
        self.parts.push(parts);
        self.children.push(HashMap::new());
        self.children[parent].insert(key.to_string(), id);
        id
    }
}

fn ensure_column(columns: &mut Vec<Vec<Option<Value>>>, id: usize) {
    if columns.len() <= id {
        columns.resize_with(id + 1, Vec::new);
    }
}

fn flatten_value(
    parent: usize,
    value: &Value,
    columns: &mut Vec<Vec<Option<Value>>>,
    row: usize,
    interner: &mut PathInterner,
) {
    match value {
        Value::Object(map) if !map.is_empty() => {
            for (key, child) in map {
                let id = interner.intern(parent, key);
                ensure_column(columns, id);
                flatten_value(id, child, columns, row, interner);
            }
        }
        other => {
            if parent != 0 {
                ensure_column(columns, parent);
                let column = &mut columns[parent];
                if column.len() < row {
                    column.resize(row, None);
                }
                column.push(Some(other.clone()));
            }
        }
    }
}

fn flatten_rows(rows: &[Map<String, Value>]) -> (Vec<Vec<Option<Value>>>, Vec<String>) {
    let mut interner = PathInterner::new();
    let mut columns: Vec<Vec<Option<Value>>> = vec![Vec::new()];
    for (row_index, row) in rows.iter().enumerate() {
        for (key, value) in row {
            let id = interner.intern(0, key);
            ensure_column(&mut columns, id);
            flatten_value(id, value, &mut columns, row_index, &mut interner);
        }
    }
    for column in &mut columns {
        column.resize(rows.len(), None);
    }
    (columns, interner.names)
}

fn encode_bucket_compact(rows: &[Map<String, Value>], settings: &Settings) -> Result<Vec<u8>> {
    encode_bucket_with(rows, settings, true)
}

fn encode_bucket_with(
    rows: &[Map<String, Value>],
    settings: &Settings,
    compact: bool,
) -> Result<Vec<u8>> {
    let block_rows = std::env::var("NONODB_COLUMNAR_BLOCK_ROWS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|rows| *rows > 0 && *rows <= HARD_MAX_COLUMN_ROWS)
        .unwrap_or(BLOCK_ROWS);
    let (columns, names) = flatten_rows(rows);
    let mut encoded: Vec<Vec<Vec<u8>>> = vec![Vec::new(); names.len().saturating_sub(1)];
    let parallel = compact && rows.len() >= 128 && names.len() > 2;
    if parallel {
        let workers = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1)
            .min(8)
            .min(names.len() - 1);
        if workers > 1 {
            let names_ref = &names;
            let columns_ref = &columns;
            let compression = settings.compression;
            let results = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..workers)
                    .map(|worker| {
                        scope.spawn(move || {
                            let mut local = Vec::new();
                            for name_id in (1 + worker..names_ref.len()).step_by(workers) {
                                let name = &names_ref[name_id];
                                let values = &columns_ref[name_id];
                                let mut blobs = Vec::new();
                                for chunk in values.chunks(block_rows) {
                                    blobs.push(encode_column_fast(name, chunk, compression)?);
                                }
                                local.push((name_id, blobs));
                            }
                            Ok::<_, Error>(local)
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|handle| {
                        handle.join().unwrap_or_else(|_| {
                            Err(Error::Query("columnar encoder panicked".into()))
                        })
                    })
                    .collect::<Vec<_>>()
            });
            for result in results {
                for (name_id, blobs) in result? {
                    encoded[name_id - 1] = blobs;
                }
            }
        } else {
            for (name_id, name) in names.iter().enumerate().skip(1) {
                let values = &columns[name_id];
                let mut blobs = Vec::new();
                for chunk in values.chunks(block_rows) {
                    blobs.push(encode_column_fast(name, chunk, settings.compression)?);
                }
                encoded[name_id - 1] = blobs;
            }
        }
    } else {
        for (name_id, name) in names.iter().enumerate().skip(1) {
            let values = &columns[name_id];
            let mut blobs = Vec::new();
            for chunk in values.chunks(block_rows) {
                blobs.push(if compact {
                    encode_column_fast(name, chunk, settings.compression)?
                } else {
                    encode_column_write(name, chunk)?
                });
            }
            encoded[name_id - 1] = blobs;
        }
    }
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(MAGIC);
    out.push(FORMAT_VERSION);
    put_uvarint(&mut out, block_rows as u64);
    put_uvarint(&mut out, rows.len() as u64);
    put_uvarint(&mut out, names.len().saturating_sub(1) as u64);
    for (name_id, name) in names.iter().enumerate().skip(1) {
        put_bytes(&mut out, name.as_bytes());
        let blocks = encoded[name_id - 1].len().max(1);
        put_uvarint(&mut out, blocks as u64);
        for blob in &encoded[name_id - 1] {
            put_bytes(&mut out, blob);
        }
    }
    Ok(out)
}

fn encode_bucket_compact_parts(parts: &[Vec<u8>], settings: &Settings) -> Result<Vec<u8>> {
    let mut rows = Vec::with_capacity(parts.len());
    for raw in parts {
        rows.push(
            sonic_rs::from_slice::<Map<String, Value>>(raw)
                .map_err(|e| Error::JsonFast(e.to_string()))?,
        );
    }
    encode_bucket_compact(&rows, settings)
}

fn encode_bucket_raw_parts(parts: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::with_capacity(32 + parts.iter().map(Vec::len).sum::<usize>());
    out.extend_from_slice(WRITE_MAGIC);
    put_uvarint(&mut out, parts.len() as u64);
    for part in parts {
        put_bytes(&mut out, part);
    }
    out
}

fn decode_bucket_raw(data: &[u8]) -> Result<Vec<Map<String, Value>>> {
    if data.len() < 4 || &data[..4] != WRITE_MAGIC {
        return Err(corrupt("bad raw header"));
    }
    let mut pos = 4;
    let rows = get_uvarint(data, &mut pos)? as usize;
    if rows > HARD_MAX_COLUMN_ROWS {
        return Err(corrupt("row count out of range"));
    }
    let mut out = Vec::with_capacity(rows);
    for _ in 0..rows {
        out.push(
            sonic_rs::from_slice(get_bytes(data, &mut pos)?)
                .map_err(|e| Error::JsonFast(e.to_string()))?,
        );
    }
    Ok(out)
}

/// Returns whether a raw staging bucket contains a row large enough to keep on
/// the adaptive raw path during maintenance.
fn raw_bucket_has_large_row(data: &[u8], threshold: usize) -> Result<bool> {
    if threshold == 0 || !data.starts_with(WRITE_MAGIC) {
        return Ok(false);
    }
    let mut pos = 4;
    let rows = get_uvarint(data, &mut pos)? as usize;
    if rows > HARD_MAX_COLUMN_ROWS {
        return Err(corrupt("row count out of range"));
    }
    for _ in 0..rows {
        if get_bytes(data, &mut pos)?.len() >= threshold {
            return Ok(true);
        }
    }
    Ok(false)
}

fn decode_bucket_header(data: &[u8]) -> Result<(usize, usize, usize)> {
    if data.len() < 6 || &data[..4] != MAGIC {
        return Err(corrupt("bad header"));
    }
    let version = data[4];
    let mut pos = 5;
    let block_rows = match version {
        LEGACY_FORMAT_VERSION => LEGACY_BLOCK_ROWS,
        FORMAT_VERSION => get_uvarint(data, &mut pos)? as usize,
        _ => return Err(corrupt("bad header")),
    };
    if block_rows == 0 || block_rows > HARD_MAX_COLUMN_ROWS {
        return Err(corrupt("block row count out of range"));
    }
    let rows = get_uvarint(data, &mut pos)? as usize;
    if rows > HARD_MAX_COLUMN_ROWS {
        return Err(corrupt("row count out of range"));
    }
    Ok((block_rows, rows, pos))
}

fn decode_bucket(data: &[u8]) -> Result<Vec<Map<String, Value>>> {
    decode_bucket_limited(data, usize::MAX)
}

/// Decodes at most `max_rows` rows. Safe for unfiltered prefix reads: whole
/// column blocks are decoded until the requested row count is covered.
fn decode_bucket_limited(data: &[u8], max_rows: usize) -> Result<Vec<Map<String, Value>>> {
    if data.starts_with(WRITE_MAGIC) {
        let mut rows = decode_bucket_raw(data)?;
        rows.truncate(max_rows);
        note_scan_docs(rows.len());
        return Ok(rows);
    }
    let (_block_rows, rows, mut pos) = decode_bucket_header(data)?;
    let take = rows.min(max_rows);
    if take == 0 {
        return Ok(Vec::new());
    }
    let columns = get_uvarint(data, &mut pos)? as usize;
    let mut out = vec![Map::new(); take];
    for _ in 0..columns {
        let name = std::str::from_utf8(get_bytes(data, &mut pos)?)
            .map_err(|_| corrupt("field name is not UTF-8"))?
            .to_string();
        let blocks = get_uvarint(data, &mut pos)? as usize;
        if blocks > HARD_MAX_COLUMN_ROWS {
            return Err(corrupt("block count out of range"));
        }
        let parts: Vec<String> = serde_json::from_str(&name)?;
        let mut row = 0usize;
        for _ in 0..blocks {
            let blob = get_bytes(data, &mut pos)?;
            if row >= take {
                // Advance past blocks that are not needed, keeping the column
                // framing aligned for the next field.
                continue;
            }
            let mut block_pos = 0;
            let column = decode_column(blob, &mut block_pos)?;
            if column.field != name {
                return Err(corrupt("column field mismatch"));
            }
            let end = row.saturating_add(column.values.len());
            if end > rows {
                return Err(corrupt("column block exceeds row count"));
            }
            let target_end = end.min(take);
            if parts.len() == 1 {
                let key = &parts[0];
                for (target, value) in out[row..target_end]
                    .iter_mut()
                    .zip(column.values.into_iter().take(target_end - row))
                {
                    if let Some(value) = value {
                        target.insert(key.clone(), value);
                    }
                }
            } else {
                for (target, value) in out[row..target_end]
                    .iter_mut()
                    .zip(column.values.into_iter().take(target_end - row))
                {
                    if let Some(value) = value {
                        set_path_parts(target, &parts, value)?;
                    }
                }
            }
            row = end;
        }
        if take == rows && row != rows {
            return Err(corrupt("column blocks do not cover every row"));
        }
    }
    Ok(out)
}

fn path_needed(parts: &[String], wanted: &[Vec<String>]) -> bool {
    wanted
        .iter()
        .any(|path| parts.starts_with(path.as_slice()) || path.starts_with(parts))
}

fn decode_bucket_projected(data: &[u8], wanted: &[Vec<String>]) -> Result<Vec<Map<String, Value>>> {
    if data.starts_with(WRITE_MAGIC) {
        let rows = decode_bucket_raw(data)?;
        note_scan_docs(rows.len());
        return Ok(rows);
    }
    let (_block_rows, rows, mut pos) = decode_bucket_header(data)?;
    let columns = get_uvarint(data, &mut pos)? as usize;
    let mut out = vec![Map::new(); rows];
    for _ in 0..columns {
        let name = std::str::from_utf8(get_bytes(data, &mut pos)?)
            .map_err(|_| corrupt("field name is not UTF-8"))?
            .to_string();
        let blocks = get_uvarint(data, &mut pos)? as usize;
        if blocks > HARD_MAX_COLUMN_ROWS {
            return Err(corrupt("block count out of range"));
        }
        let parts: Vec<String> = serde_json::from_str(&name)?;
        if !path_needed(&parts, wanted) {
            for _ in 0..blocks {
                get_bytes(data, &mut pos)?;
            }
            continue;
        }
        let mut row = 0usize;
        for _ in 0..blocks {
            let blob = get_bytes(data, &mut pos)?;
            let mut block_pos = 0;
            let column = decode_column(blob, &mut block_pos)?;
            if column.field != name {
                return Err(corrupt("column field mismatch"));
            }
            let end = row.saturating_add(column.values.len());
            if end > rows {
                return Err(corrupt("column block exceeds row count"));
            }
            for (target, value) in out[row..end].iter_mut().zip(column.values) {
                if let Some(value) = value {
                    set_path_parts(target, &parts, value)?;
                }
            }
            row = end;
        }
        if row != rows {
            return Err(corrupt("column blocks do not cover every row"));
        }
    }
    note_scan_docs(out.len());
    Ok(out)
}

/// Decodes only the column block that contains `row`.
fn decode_bucket_row(data: &[u8], row: usize) -> Result<Option<Map<String, Value>>> {
    if data.starts_with(WRITE_MAGIC) {
        if data.len() < 4 {
            return Err(corrupt("bad raw header"));
        }
        let mut pos = 4;
        let rows = get_uvarint(data, &mut pos)? as usize;
        if rows > HARD_MAX_COLUMN_ROWS {
            return Err(corrupt("row count out of range"));
        }
        if row >= rows {
            return Ok(None);
        }
        for _ in 0..row {
            get_bytes(data, &mut pos)?;
        }
        return Ok(Some(
            sonic_rs::from_slice(get_bytes(data, &mut pos)?)
                .map_err(|e| Error::JsonFast(e.to_string()))?,
        ));
    }
    let (block_rows, rows, mut pos) = decode_bucket_header(data)?;
    if row >= rows {
        return Ok(None);
    }
    let target_block = row / block_rows;
    let offset = row % block_rows;
    let columns = get_uvarint(data, &mut pos)? as usize;
    let mut out = Map::new();
    for _ in 0..columns {
        let name = std::str::from_utf8(get_bytes(data, &mut pos)?)
            .map_err(|_| corrupt("field name is not UTF-8"))?
            .to_string();
        let blocks = get_uvarint(data, &mut pos)? as usize;
        if blocks > HARD_MAX_COLUMN_ROWS {
            return Err(corrupt("block count out of range"));
        }
        let parts: Vec<String> = serde_json::from_str(&name)?;
        let mut value = None;
        for block in 0..blocks {
            let blob = get_bytes(data, &mut pos)?;
            if block != target_block {
                continue;
            }
            let mut block_pos = 0;
            let (field, row_value) = decode_column_at(blob, &mut block_pos, offset)?;
            if field != name {
                return Err(corrupt("column field mismatch"));
            }
            value = row_value;
        }
        if let Some(value) = value {
            set_path_parts(&mut out, &parts, value)?;
        }
    }
    Ok(Some(out))
}

fn read_pointer_rw(
    txn: &RwTxn<'_>,
    db: &Database<Bytes, Bytes>,
) -> Result<Option<(u64, u32, u32)>> {
    Ok(db.get(txn, &pointer_key())?.and_then(decode_pointer))
}

fn read_locators(txn: &RoTxn<'_>, db: &Database<Bytes, Bytes>, hash: u64) -> Result<Vec<Locator>> {
    let Some(raw) = db.get(txn, &id_key(hash))? else {
        return Ok(Vec::new());
    };
    if raw.len() < 4 {
        return Err(corrupt("malformed id locator"));
    }
    let count = u32::from_be_bytes(raw[..4].try_into().expect("4 bytes")) as usize;
    if raw.len() != 4 + count * 12 {
        return Err(corrupt("id locator length mismatch"));
    }
    let mut out = Vec::with_capacity(count);
    for chunk in raw[4..].as_chunks::<12>().0 {
        out.push((
            u64::from_be_bytes(chunk[..8].try_into().expect("8 bytes")),
            u32::from_be_bytes(chunk[8..].try_into().expect("4 bytes")),
        ));
    }
    Ok(out)
}

fn encode_locators(locators: &[Locator]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + locators.len() * 12);
    out.extend_from_slice(&(locators.len() as u32).to_be_bytes());
    for (bucket, row) in locators {
        out.extend_from_slice(&bucket.to_be_bytes());
        out.extend_from_slice(&row.to_be_bytes());
    }
    out
}

type DecodedBucketKey = (u64, u64);
type DecodedBucketCache = (
    std::collections::HashMap<DecodedBucketKey, std::sync::Arc<BucketRows>>,
    std::collections::VecDeque<DecodedBucketKey>,
);

fn clear_decoded_bucket_cache() {
    if let Ok(mut cache) = decoded_bucket_cache().lock() {
        cache.0.clear();
        cache.1.clear();
    }
    if let Ok(mut cache) = bucket_compaction_cache().lock() {
        cache.clear();
    }
}

fn bucket_compaction_cache(
) -> &'static std::sync::Mutex<std::collections::HashMap<DecodedBucketKey, bool>> {
    static CACHE: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<DecodedBucketKey, bool>>,
    > = std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn decoded_bucket_cache() -> &'static std::sync::Mutex<DecodedBucketCache> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<DecodedBucketCache>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(|| {
        std::sync::Mutex::new((
            std::collections::HashMap::new(),
            std::collections::VecDeque::new(),
        ))
    })
}

fn cached_bucket_lookup(scope: u64, bucket: u64) -> Option<std::sync::Arc<BucketRows>> {
    decoded_bucket_cache()
        .lock()
        .ok()
        .and_then(|cache| cache.0.get(&(scope, bucket)).map(std::sync::Arc::clone))
}

fn cached_bucket_rows(scope: u64, data: &[u8], bucket: u64) -> Result<std::sync::Arc<BucketRows>> {
    const MAX_BUCKETS: usize = 64;
    if let Some(rows) = cached_bucket_lookup(scope, bucket) {
        return Ok(rows);
    }
    let compact = !data.starts_with(WRITE_MAGIC);
    if let Ok(mut cache) = bucket_compaction_cache().lock() {
        cache.insert((scope, bucket), compact);
    }
    let rows = std::sync::Arc::new(
        decode_bucket(data)?
            .into_iter()
            .map(Some)
            .collect::<BucketRows>(),
    );
    if let Ok(mut cache) = decoded_bucket_cache().lock() {
        let key = (scope, bucket);
        if cache.0.insert(key, std::sync::Arc::clone(&rows)).is_none() {
            cache.1.push_back(key);
        }
        while cache.1.len() > MAX_BUCKETS {
            if let Some(old) = cache.1.pop_front() {
                cache.0.remove(&old);
            }
        }
    }
    Ok(rows)
}

fn read_doc_at(
    env: &Env,
    name: &str,
    scope: u64,
    txn: &RoTxn<'_>,
    db: &Database<Bytes, Bytes>,
    locator: Locator,
) -> Result<Option<Map<String, Value>>> {
    let (bucket, row) = locator;
    if bucket & RAW_BUCKET_BIT != 0 {
        return Ok(db
            .get(txn, &raw_doc_key(bucket))?
            .map(serde_json::from_slice)
            .transpose()?);
    }
    // Open rows are the hot point-read path. Check the staging row first so a
    // live open document costs one row lookup plus one tombstone check instead
    // of three misses before the hit.
    if let Some(raw) = db.get(txn, &open_row_key(bucket, row))? {
        if db.get(txn, &deleted_key(bucket, row))?.is_some() {
            return Ok(None);
        }
        return Ok(Some(serde_json::from_slice(raw)?));
    }
    if let Some(raw) = db.get(txn, &overlay_key(bucket, row))? {
        return Ok(Some(serde_json::from_slice(raw)?));
    }
    if db.get(txn, &deleted_key(bucket, row))?.is_some() {
        return Ok(None);
    }
    for item in db.prefix_iter(txn, &[KEY_OPEN_DOC][..])? {
        let (_, raw) = item?;
        let (locator, encoded) = decode_open_doc(raw)?;
        if locator == (bucket, row) {
            return Ok(Some(serde_json::from_slice(encoded)?));
        }
    }
    if let Some(rows) = cached_bucket_lookup(scope, bucket) {
        return Ok(rows.get(row as usize).cloned().flatten());
    }
    let Some(raw) = bucket_get(env, name, db, txn, bucket)? else {
        return Ok(None);
    };
    // A cold point read should decode only its block. Full-bucket decoding is
    // worthwhile for small buckets that will serve more reads, but a 1 KiB+
    // document bucket can be hundreds of KiB and delays the first reopen read.
    if raw.len() > 16 * 1024 {
        return decode_bucket_row(&raw, row as usize);
    }
    let rows = cached_bucket_rows(scope, &raw, bucket)?;
    Ok(rows.get(row as usize).cloned().flatten())
}

fn read_docs_selected(
    env: &Env,
    name: &str,
    scope: u64,
    txn: &RoTxn<'_>,
    db: &Database<Bytes, Bytes>,
    candidates: &[(&String, Vec<Locator>)],
) -> Result<std::collections::HashMap<Locator, Map<String, Value>>> {
    let mut docs = std::collections::HashMap::new();
    let mut raw_docs: Vec<(Locator, &[u8])> = Vec::new();
    let mut buckets: std::collections::HashMap<u64, Vec<(Locator, usize)>> =
        std::collections::HashMap::new();
    for (id, locators) in candidates {
        for &(bucket, row) in locators {
            let locator = (bucket, row);
            if bucket & RAW_BUCKET_BIT != 0 {
                if let Some(raw) = db.get(txn, &raw_doc_key(bucket))? {
                    raw_docs.push((locator, raw));
                }
                continue;
            }
            if let Some(raw) = db.get(txn, &open_row_key(bucket, row))? {
                if db.get(txn, &deleted_key(bucket, row))?.is_none() {
                    docs.insert(
                        locator,
                        sonic_rs::from_slice(raw)
                            .map_err(|error| Error::JsonFast(error.to_string()))?,
                    );
                }
                continue;
            }
            if let Some(raw) = db.get(txn, &overlay_key(bucket, row))? {
                docs.insert(
                    locator,
                    sonic_rs::from_slice(raw)
                        .map_err(|error| Error::JsonFast(error.to_string()))?,
                );
                continue;
            }
            if db.get(txn, &deleted_key(bucket, row))?.is_some() {
                continue;
            }
            if let Some(raw) = db.get(txn, &open_doc_key(id))? {
                let (open_locator, encoded) = decode_open_doc(raw)?;
                if open_locator == locator {
                    docs.insert(
                        locator,
                        sonic_rs::from_slice(encoded)
                            .map_err(|error| Error::JsonFast(error.to_string()))?,
                    );
                    continue;
                }
            }
            buckets
                .entry(bucket)
                .or_default()
                .push((locator, row as usize));
        }
    }
    for (locator, raw) in raw_docs {
        docs.insert(
            locator,
            sonic_rs::from_slice(raw).map_err(|error| Error::JsonFast(error.to_string()))?,
        );
    }
    for (bucket, wanted) in buckets {
        let Some(raw) = bucket_get(env, name, db, txn, bucket)? else {
            continue;
        };
        let rows = cached_bucket_rows(scope, &raw, bucket)?;
        for (locator, row) in wanted {
            if let Some(Some(doc)) = rows.get(row) {
                docs.insert(locator, doc.clone());
            }
        }
    }
    Ok(docs)
}

fn write_doc_at(
    wtxn: &mut RwTxn<'_>,
    db: &Database<Bytes, Bytes>,
    locator: Locator,
    doc: &Map<String, Value>,
) -> Result<()> {
    let encoded = serde_json::to_vec(doc)?;
    let id = doc_id(doc)?;
    write_encoded_doc_at_named(wtxn, db, &id, locator, doc, &encoded)
}

fn write_encoded_doc_at_named(
    wtxn: &mut RwTxn<'_>,
    db: &Database<Bytes, Bytes>,
    id: &str,
    locator: Locator,
    _doc: &Map<String, Value>,
    encoded: &[u8],
) -> Result<()> {
    let (bucket, row) = locator;
    if bucket & RAW_BUCKET_BIT != 0 {
        stats_put(db, &mut *wtxn, &raw_doc_key(bucket), encoded)?;
        return Ok(());
    }
    if let Some(raw) = db.get(&*wtxn, &open_doc_key(id))? {
        if decode_open_doc(raw)?.0 == locator {
            stats_put(
                db,
                &mut *wtxn,
                &open_doc_key(id),
                &encode_open_doc(locator, encoded),
            )?;
            stats_delete(db, &mut *wtxn, &deleted_key(bucket, row))?;
            return Ok(());
        }
    }
    if db.get(&*wtxn, &open_row_key(bucket, row))?.is_some() {
        stats_put(db, &mut *wtxn, &open_row_key(bucket, row), encoded)?;
        stats_put(db, &mut *wtxn, &open_id_key(id), encoded)?;
        stats_delete(db, &mut *wtxn, &deleted_key(bucket, row))?;
        return Ok(());
    }
    // Sealed column and raw-write buckets are both addressed by locator
    // overlays. The named path already resolved open-doc/open-row rows above,
    // so no bucket payload probe is needed on the update hot path.
    stats_put(db, &mut *wtxn, &overlay_key(bucket, row), encoded)?;
    stats_delete(db, &mut *wtxn, &deleted_key(bucket, row))?;
    Ok(())
}

fn delete_doc_at_named(
    wtxn: &mut RwTxn<'_>,
    db: &Database<Bytes, Bytes>,
    id: &str,
    locator: Locator,
) -> Result<()> {
    let (bucket, row) = locator;
    if bucket & RAW_BUCKET_BIT != 0 {
        stats_delete(db, &mut *wtxn, &raw_doc_key(bucket))?;
        return Ok(());
    }
    if let Some(raw) = db.get(&*wtxn, &open_doc_key(id))? {
        if decode_open_doc(raw)?.0 == locator {
            stats_put(db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
            return Ok(());
        }
    }
    delete_doc_at(wtxn, db, locator)
}

fn bucket_is_compact(
    scope: u64,
    txn: &RoTxn<'_>,
    db: &Database<Bytes, Bytes>,
    bucket: u64,
) -> Result<bool> {
    if let Ok(cache) = bucket_compaction_cache().lock() {
        if let Some(compact) = cache.get(&(scope, bucket)) {
            return Ok(*compact);
        }
    }
    let compact = db
        .get(txn, &bucket_key(bucket))?
        .is_some_and(|value| !value.starts_with(WRITE_MAGIC));
    if let Ok(mut cache) = bucket_compaction_cache().lock() {
        cache.insert((scope, bucket), compact);
    }
    Ok(compact)
}

fn delete_sealed_doc_at(
    wtxn: &mut RwTxn<'_>,
    db: &Database<Bytes, Bytes>,
    locator: Locator,
) -> Result<()> {
    let (bucket, row) = locator;
    stats_delete(db, &mut *wtxn, &overlay_key(bucket, row))?;
    stats_put(db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
    Ok(())
}

fn delete_doc_at(
    wtxn: &mut RwTxn<'_>,
    db: &Database<Bytes, Bytes>,
    locator: Locator,
) -> Result<()> {
    let (bucket, row) = locator;
    if bucket & RAW_BUCKET_BIT != 0 {
        // Raw sidecar rows are self-contained: updates rewrite the same key
        // and deletions never leave overlays or tombstones behind.
        stats_delete(db, &mut *wtxn, &raw_doc_key(bucket))?;
        return Ok(());
    }
    let mut open_doc_key = None;
    for item in db.prefix_iter(&*wtxn, &[KEY_OPEN_DOC][..])? {
        let (key, raw) = item?;
        if decode_open_doc(raw)?.0 == (bucket, row) {
            open_doc_key = Some(key.to_vec());
            break;
        }
    }
    if open_doc_key.is_some() {
        stats_put(db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
        return Ok(());
    }
    if let Some(raw) = db.get(&*wtxn, &open_row_key(bucket, row))? {
        // Keep the open row until the bucket is sealed; sealing walks every
        // row between the pointer and the end. The tombstone hides it now.
        let doc: Map<String, Value> = serde_json::from_slice(raw)?;
        stats_delete(db, &mut *wtxn, &open_id_key(&doc_id(&doc)?))?;
        stats_put(db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
    } else {
        stats_delete(db, &mut *wtxn, &overlay_key(bucket, row))?;
        stats_put(db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
    }
    Ok(())
}

#[allow(dead_code)]
fn remove_locator(
    wtxn: &mut RwTxn<'_>,
    db: &Database<Bytes, Bytes>,
    hash: u64,
    locator: Locator,
) -> Result<()> {
    let mut locators = read_locators(&*wtxn, db, hash)?;
    locators.retain(|item| *item != locator);
    if locators.is_empty() {
        stats_delete(db, &mut *wtxn, &id_key(hash))?;
    } else {
        stats_put(db, &mut *wtxn, &id_key(hash), &encode_locators(&locators))?;
    }
    Ok(())
}

enum RawBlock<'a> {
    Open(Locator, &'a [u8]),
    Bucket(u64, Cow<'a, [u8]>),
}

fn decode_blocks(blocks: &[RawBlock<'_>]) -> Result<Vec<(Locator, Map<String, Value>)>> {
    let mut docs = Vec::new();
    for block in blocks {
        match block {
            RawBlock::Open(locator, raw) => {
                docs.push((*locator, serde_json::from_slice(raw)?));
            }
            RawBlock::Bucket(bucket, raw) => {
                for (row, doc) in decode_bucket(raw)?.into_iter().enumerate() {
                    docs.push(((*bucket, row as u32), doc));
                }
            }
        }
    }
    Ok(docs)
}

fn visit_block<F>(
    block: &RawBlock<'_>,
    prefilter: Option<&crate::collection::RawPrefilter>,
    mut emit: F,
) -> Result<()>
where
    F: FnMut(Locator, Map<String, Value>) -> Result<()>,
{
    match block {
        RawBlock::Open(locator, raw) => {
            let Some(value) = crate::collection::parse_prefiltered(raw, prefilter)? else {
                return Ok(());
            };
            let doc = value
                .as_object()
                .cloned()
                .ok_or_else(|| corrupt("open row is not an object"))?;
            note_scan_docs(1);
            emit(*locator, doc)
        }
        RawBlock::Bucket(bucket, raw) => {
            if raw.starts_with(WRITE_MAGIC) {
                let mut pos = 4;
                let rows = get_uvarint(raw, &mut pos)? as usize;
                if rows > HARD_MAX_COLUMN_ROWS {
                    return Err(corrupt("row count out of range"));
                }
                for row in 0..rows {
                    let Some(value) =
                        crate::collection::parse_prefiltered(get_bytes(raw, &mut pos)?, prefilter)?
                    else {
                        continue;
                    };
                    let doc = value
                        .as_object()
                        .cloned()
                        .ok_or_else(|| corrupt("staged row is not an object"))?;
                    note_scan_docs(1);
                    emit((*bucket, row as u32), doc)?;
                }
                Ok(())
            } else {
                for (row, doc) in decode_bucket(raw)?.into_iter().enumerate() {
                    emit((*bucket, row as u32), doc)?;
                }
                Ok(())
            }
        }
    }
}

fn all_located(
    txn: &RoTxn<'_>,
    env: &Env,
    name: &str,
) -> Result<Vec<(Locator, Map<String, Value>)>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(txn, Some(&db_name(name)))? else {
        return Ok(Vec::new());
    };
    let mut blocks: Vec<RawBlock<'_>> = Vec::new();
    for item in db.iter(txn)? {
        let (key, value) = item?;
        match key.first() {
            Some(&KEY_OPEN_ROW) => {
                if let Some(locator) = key_locator(key) {
                    blocks.push(RawBlock::Open(locator, value));
                }
            }
            Some(&KEY_OPEN_DOC) => {
                let (locator, encoded) = decode_open_doc(value)?;
                blocks.push(RawBlock::Open(locator, encoded));
            }
            Some(&KEY_RAW_DOC) => {
                if key.len() != 9 {
                    return Err(corrupt("malformed raw document key"));
                }
                let bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
                blocks.push(RawBlock::Open((bucket, 0), value));
            }
            _ => {}
        }
    }
    let source = bucket_source(env, name, &db, txn)?;
    for item in source.iter_buckets()? {
        let (bucket, value) = item?;
        blocks.push(RawBlock::Bucket(bucket, value));
    }
    let mut docs = decode_blocks(&blocks)?;
    docs.sort_unstable_by_key(|(locator, _)| *locator);
    let mut overlays: HashMap<Locator, Map<String, Value>> = HashMap::new();
    let mut deleted: HashSet<Locator> = HashSet::new();
    for item in db.iter(txn)? {
        let (key, value) = item?;
        match key.first() {
            Some(&KEY_OVERLAY) => {
                if let Some(locator) = key_locator(key) {
                    overlays.insert(locator, serde_json::from_slice(value)?);
                }
            }
            Some(&KEY_DELETED) => {
                if let Some(locator) = key_locator(key) {
                    deleted.insert(locator);
                }
            }
            _ => {}
        }
    }
    if !overlays.is_empty() {
        for (locator, doc) in &mut docs {
            if let Some(overlay) = overlays.remove(locator) {
                *doc = overlay;
            }
        }
    }
    if !deleted.is_empty() {
        docs.retain(|(locator, _)| !deleted.contains(locator));
    }
    Ok(docs)
}

fn doc_id(doc: &Map<String, Value>) -> Result<String> {
    let value = doc.get("_id").ok_or(Error::InvalidId)?;
    if let Some(raw) = value.as_str() {
        crate::id::validate_string_key(raw)?;
    }
    crate::id::key_from_value(value).ok_or(Error::InvalidId)
}

/// Returns the canonical key when the filter is exactly `{"_id": ...}`.
pub fn exact_id_filter(filter: &Value) -> Option<String> {
    let object = filter.as_object()?;
    if object.len() != 1 {
        return None;
    }
    crate::id::key_from_value(object.get("_id")?)
}

fn find_located_id(
    env: &Env,
    name: &str,
    scope: u64,
    txn: &RoTxn<'_>,
    db: &Database<Bytes, Bytes>,
    id: &str,
) -> Result<Option<(Locator, Map<String, Value>)>> {
    if let Some(raw) = db.get(txn, &guard_key(id))? {
        let locator = decode_raw_locator(raw)?;
        if let Some(row) = read_doc_at(env, name, scope, txn, db, locator)? {
            if doc_id(&row)? == id {
                return Ok(Some((locator, row)));
            }
        }
    }
    if let Some(found) = read_open_doc(txn, db, id)? {
        return Ok(Some(found));
    }
    if let Some(raw) = db.get(txn, &open_doc_key(id))? {
        let (locator, encoded) = decode_open_doc(raw)?;
        let doc: Map<String, Value> = serde_json::from_slice(encoded)?;
        if doc_id(&doc)? == id {
            return Ok(Some((locator, doc)));
        }
    }
    for locator in read_id_locators(txn, db, id)? {
        let Some(row) = read_doc_at(env, name, scope, txn, db, locator)? else {
            continue;
        };
        if doc_id(&row)? == id {
            return Ok(Some((locator, row)));
        }
    }
    Ok(None)
}

/// Top-level scalar equality filters can be evaluated directly from decoded
/// columns, avoiding a per-row `Map` rebuild and the generic matcher.
fn simple_equality_filter(filter: &Value) -> Option<Vec<(String, Value)>> {
    let object = filter.as_object()?;
    if object.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(object.len());
    for (field, value) in object {
        if field.starts_with('$')
            || field.contains('.')
            || matches!(value, Value::Null | Value::Array(_) | Value::Object(_))
        {
            return None;
        }
        out.push((field.clone(), value.clone()));
    }
    Some(out)
}

fn locate_filter_bucket(
    data: &[u8],
    bucket: u64,
    fields: &[String],
    filter: &Value,
) -> Result<Option<Vec<Locator>>> {
    if data.starts_with(WRITE_MAGIC) {
        return Ok(None);
    }
    let (_block_rows, rows, mut pos) = decode_bucket_header(data)?;
    let columns = get_uvarint(data, &mut pos)? as usize;
    if columns > HARD_MAX_COLUMN_ROWS {
        return Err(corrupt("column count out of range"));
    }
    // Scalar string equality is the dominant multi-update/delete filter shape.
    // Evaluate it directly against the encoded string column instead of
    // allocating one `Value` per scanned row.
    if let Some(equalities) = simple_equality_filter(filter) {
        if equalities.iter().all(|(_, value)| value.as_str().is_some()) {
            let mut matches: Vec<Option<Vec<bool>>> = vec![None; equalities.len()];
            for _ in 0..columns {
                let name = std::str::from_utf8(get_bytes(data, &mut pos)?)
                    .map_err(|_| corrupt("field name is not UTF-8"))?;
                let parts: Vec<String> = serde_json::from_str(name)?;
                let wanted = if parts.len() == 1 {
                    equalities.iter().position(|(field, _)| *field == parts[0])
                } else {
                    None
                };
                let blocks = get_uvarint(data, &mut pos)? as usize;
                if blocks > HARD_MAX_COLUMN_ROWS {
                    return Err(corrupt("block count out of range"));
                }
                if let Some(index) = wanted {
                    let expected = equalities[index]
                        .1
                        .as_str()
                        .expect("string equality checked above");
                    let mut field_matches = Vec::with_capacity(rows);
                    for _ in 0..blocks {
                        let blob = get_bytes(data, &mut pos)?;
                        let mut blob_pos = 0;
                        get_bytes(blob, &mut blob_pos)?;
                        let Some(found) =
                            decode_string_equality(blob, &mut blob_pos, expected.as_bytes())?
                        else {
                            return Ok(None);
                        };
                        field_matches.extend(found);
                    }
                    matches[index] = Some(field_matches);
                } else {
                    for _ in 0..blocks {
                        get_bytes(data, &mut pos)?;
                    }
                }
            }
            if matches.iter().all(Option::is_some) {
                let mut out = Vec::new();
                for row in 0..rows {
                    if matches
                        .iter()
                        .all(|found| found.as_ref().is_some_and(|values| values[row]))
                    {
                        out.push((bucket, row as u32));
                    }
                }
                return Ok(Some(out));
            }
            return Ok(None);
        }
    }
    let all_fields = fields.is_empty();
    let mut values: Vec<(Vec<String>, Vec<Option<Value>>)> = Vec::new();
    for _ in 0..columns {
        let name = std::str::from_utf8(get_bytes(data, &mut pos)?)
            .map_err(|_| corrupt("field name is not UTF-8"))?
            .to_string();
        let blocks = get_uvarint(data, &mut pos)? as usize;
        if blocks > HARD_MAX_COLUMN_ROWS {
            return Err(corrupt("block count out of range"));
        }
        let parts: Vec<String> = serde_json::from_str(&name)?;
        let wanted = all_fields || parts.first().is_some_and(|field| fields.contains(field));
        if !wanted {
            for _ in 0..blocks {
                get_bytes(data, &mut pos)?;
            }
            continue;
        }
        let mut column_values = Vec::with_capacity(rows);
        for _ in 0..blocks {
            let blob = get_bytes(data, &mut pos)?;
            let mut block_pos = 0;
            let column = decode_column(blob, &mut block_pos)?;
            if column.field != name {
                return Err(corrupt("column field mismatch"));
            }
            column_values.extend(column.values);
        }
        column_values.resize(rows, None);
        values.push((parts, column_values));
    }
    let mut out = Vec::new();
    if let Some(equalities) = simple_equality_filter(filter) {
        let columns: Option<Vec<&Vec<Option<Value>>>> = equalities
            .iter()
            .map(|(field, _)| {
                values
                    .iter()
                    .find(|(parts, _)| parts.len() == 1 && parts[0] == *field)
                    .map(|(_, column)| column)
            })
            .collect();
        if let Some(columns) = columns {
            for row in 0..rows {
                if equalities
                    .iter()
                    .zip(&columns)
                    .all(|((_, expected), column)| {
                        column
                            .get(row)
                            .and_then(Option::as_ref)
                            .is_some_and(|value| value == expected)
                    })
                {
                    out.push((bucket, row as u32));
                }
            }
            return Ok(Some(out));
        }
    }
    let mut doc = Map::new();
    for row in 0..rows {
        doc.clear();
        for (parts, column_values) in &values {
            if let Some(value) = &column_values[row] {
                set_path_parts(&mut doc, parts, value.clone())?;
            }
        }
        if crate::query::matcher::matches(&Value::Object(doc.clone()), filter) {
            out.push((bucket, row as u32));
        }
    }
    Ok(Some(out))
}

fn locate_filter_sealed(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    filter: &Value,
) -> Result<Option<Vec<Locator>>> {
    let Some(fields) = top_level_filter_fields(filter) else {
        return Ok(None);
    };
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Some(Vec::new()));
    };
    let mut buckets: Vec<(u64, std::sync::Arc<[u8]>)> = Vec::new();
    let mut extra_locators: Vec<Locator> = Vec::new();
    let source = bucket_source(env, name, &db, rtxn)?;
    let mut ids = Vec::new();
    for item in source.lmdb.iter()? {
        ids.push(item?.0);
    }
    ids.extend(source.segments.keys());
    ids.sort_unstable();
    ids.dedup();
    let equality_bloom = simple_equality_filter(filter)
        .filter(|equalities| equalities.iter().all(|(_, value)| value.as_str().is_some()));
    for bucket in ids {
        if let Some(equalities) = &equality_bloom {
            if let Some(raw) = db.get(rtxn, &bloom_key(bucket))? {
                if !bloom_might_contain(raw, equalities) {
                    continue;
                }
            }
        }
        let value = if let Some(value) = source.segments.read_arc(bucket)? {
            value
        } else if let Some(value) = source.lmdb.get(bucket)? {
            std::sync::Arc::from(value.as_ref())
        } else {
            continue;
        };
        if value.starts_with(WRITE_MAGIC) {
            for row in 0..raw_bucket_rows(&value)? {
                let doc: Value = serde_json::from_slice(raw_bucket_row(&value, row)?)?;
                if crate::query::matcher::matches(&doc, filter) {
                    extra_locators.push((bucket, row as u32));
                }
            }
        } else {
            buckets.push((bucket, value));
        }
    }
    let mut deleted = std::collections::HashSet::new();
    for item in db.prefix_iter(rtxn, &[KEY_DELETED][..])? {
        let (key, _) = item?;
        if let Some(locator) = key_locator(key) {
            deleted.insert(locator);
        }
    }
    for item in db.prefix_iter(rtxn, &[KEY_OVERLAY][..])? {
        let (key, value) = item?;
        if let Some(locator) = key_locator(key) {
            if deleted.contains(&locator) {
                continue;
            }
            let doc: Value = serde_json::from_slice(value)?;
            if crate::query::matcher::matches(&doc, filter) {
                extra_locators.push(locator);
            }
        }
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_ROW][..])? {
        let (key, value) = item?;
        if let Some(locator) = key_locator(key) {
            if deleted.contains(&locator) {
                continue;
            }
            let doc: Value = serde_json::from_slice(value)?;
            if crate::query::matcher::matches(&doc, filter) {
                extra_locators.push(locator);
            }
        }
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_DOC][..])? {
        let (_, value) = item?;
        let (locator, encoded) = decode_open_doc(value)?;
        if deleted.contains(&locator) {
            continue;
        }
        let doc: Value = serde_json::from_slice(encoded)?;
        if crate::query::matcher::matches(&doc, filter) {
            extra_locators.push(locator);
        }
    }
    for item in db.prefix_iter(rtxn, &[KEY_RAW_DOC][..])? {
        let (key, value) = item?;
        if key.len() != 9 {
            return Ok(None);
        }
        let bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
        let doc: Value = serde_json::from_slice(value)?;
        if crate::query::matcher::matches(&doc, filter) {
            extra_locators.push((bucket, 0));
        }
    }
    let merge_overlays = |out: &mut Vec<Locator>| {
        if !extra_locators.is_empty() {
            out.extend(extra_locators.iter().copied());
            out.sort_unstable();
            out.dedup();
        }
    };
    let workers = crate::collection::scan_workers().min(buckets.len()).max(1);
    if workers <= 1 {
        let mut out = Vec::new();
        for (bucket, data) in buckets {
            let Some(found) = locate_filter_bucket(&data, bucket, &fields, filter)? else {
                return Ok(None);
            };
            out.extend(found);
        }
        merge_overlays(&mut out);
        return Ok(Some(out));
    }
    let per_worker = buckets.len().div_ceil(workers);
    let ranges: Vec<(usize, usize)> = (0..buckets.len())
        .step_by(per_worker)
        .map(|start| (start, (start + per_worker).min(buckets.len())))
        .collect();
    let parts = std::thread::scope(|scope| {
        let handles: Vec<_> = ranges
            .into_iter()
            .map(|(start, end)| {
                let chunk = &buckets[start..end];
                let fields = &fields;
                scope.spawn(move || -> Result<Option<Vec<Locator>>> {
                    let mut out = Vec::new();
                    for (bucket, data) in chunk {
                        let Some(found) = locate_filter_bucket(data, *bucket, fields, filter)?
                        else {
                            return Ok(None);
                        };
                        out.extend(found);
                    }
                    Ok(Some(out))
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| Err(corrupt("columnar locate worker panicked")))
            })
            .collect::<Vec<_>>()
    });
    let mut out = Vec::new();
    for part in parts {
        let Some(found) = part? else {
            return Ok(None);
        };
        out.extend(found);
    }
    merge_overlays(&mut out);
    Ok(Some(out))
}

type LocatedFilterRows = Vec<(Locator, Map<String, Value>)>;

/// Resolves a filter to locators by projecting only `_id` during the scan.
/// Used by multi updates/deletes so non-matching rows are not fully decoded.
fn matching_located_filter(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    filter: &Value,
) -> Result<Option<LocatedFilterRows>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Some(Vec::new()));
    };
    let scope = cache_scope(env, name, &db, rtxn)?;
    if let Some(locators) = locate_filter_sealed(rtxn, env, name, filter)? {
        use std::collections::HashMap;
        let mut grouped: HashMap<u64, Vec<(usize, Locator)>> = HashMap::new();
        for (index, locator) in locators.iter().copied().enumerate() {
            grouped.entry(locator.0).or_default().push((index, locator));
        }
        let mut docs: Vec<Option<Map<String, Value>>> = vec![None; locators.len()];
        let mut missing: Vec<(usize, Locator)> = Vec::new();
        for (bucket, items) in grouped {
            let Some(raw) = bucket_get(env, name, &db, rtxn, bucket)? else {
                missing.extend(items);
                continue;
            };
            if raw.starts_with(WRITE_MAGIC) {
                for (index, locator) in items {
                    let row = locator.1 as usize;
                    if db.get(rtxn, &deleted_key(bucket, locator.1))?.is_some() {
                        continue;
                    }
                    if db.get(rtxn, &overlay_key(bucket, locator.1))?.is_some() {
                        docs[index] = read_doc_at(env, name, scope, rtxn, &db, locator)?;
                    } else {
                        docs[index] = Some(
                            sonic_rs::from_slice(raw_bucket_row(&raw, row)?)
                                .map_err(|error| Error::JsonFast(error.to_string()))?,
                        );
                    }
                }
            } else {
                for (index, locator) in items {
                    docs[index] = read_doc_at(env, name, scope, rtxn, &db, locator)?;
                }
            }
        }
        if !missing.is_empty() {
            let wanted: std::collections::HashMap<Locator, usize> = missing
                .iter()
                .map(|(index, locator)| (*locator, *index))
                .collect();
            for item in db.prefix_iter(rtxn, &[KEY_OPEN_DOC][..])? {
                let (_, raw) = item?;
                let (locator, encoded) = decode_open_doc(raw)?;
                if let Some(index) = wanted.get(&locator) {
                    docs[*index] = Some(
                        sonic_rs::from_slice(encoded)
                            .map_err(|error| Error::JsonFast(error.to_string()))?,
                    );
                }
            }
            for (index, locator) in missing {
                if docs[index].is_none() {
                    docs[index] = read_doc_at(env, name, scope, rtxn, &db, locator)?;
                }
            }
        }
        let mut out = Vec::with_capacity(locators.len());
        for (locator, doc) in locators.into_iter().zip(docs) {
            if let Some(doc) = doc {
                out.push((locator, doc));
            }
        }
        return Ok(Some(out));
    }
    let mut projection = Map::new();
    projection.insert("_id".to_string(), Value::from(1));
    let query = FindQuery {
        filter: filter.clone(),
        sort: Vec::new(),
        skip: 0,
        limit: None,
        projection: Some(Value::Object(projection)),
        comment: None,
        max_time_ms: None,
        hint: None,
    };
    let docs = find(rtxn, env, name, &query)?;
    let mut out = Vec::with_capacity(docs.len());
    for doc in docs {
        let Some(id) = doc.get("_id").and_then(crate::id::key_from_value) else {
            continue;
        };
        if let Some(found) = find_located_id(env, name, scope, rtxn, &db, &id)? {
            out.push(found);
        }
    }
    Ok(Some(out))
}

/// Inserts one document and returns its `_id`.
pub fn insert(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    settings: &Settings,
    mut doc: Value,
) -> Result<String> {
    if doc.get("_id").is_none() {
        let id = uuid::Uuid::new_v4().to_string();
        doc.as_object_mut()
            .ok_or_else(|| Error::Query("document must be an object".into()))?
            .insert("_id".into(), Value::String(id));
    }
    let db = env.create_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))?;
    insert_with_db(wtxn, env, name, settings, db, &doc)
}

/// Insert variant that reuses an already-open columnar database handle.
pub fn insert_with_db(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    settings: &Settings,
    db: Database<Bytes, Bytes>,
    doc: &Value,
) -> Result<String> {
    let object = doc
        .as_object()
        .ok_or_else(|| Error::Query("document must be an object".into()))?;
    let id = match object.get("_id") {
        Some(value) => {
            if let Some(raw) = value.as_str() {
                crate::id::validate_string_key(raw)?;
            }
            crate::id::key_from_value(value).ok_or(Error::InvalidId)?
        }
        None => return Err(Error::InvalidId),
    };
    let encoded = encode_json_serde(doc)?;
    if encoded.len() > crate::store::MAX_DOCUMENT_BYTES {
        return Err(Error::DocumentTooLarge(
            encoded.len(),
            crate::store::MAX_DOCUMENT_BYTES,
        ));
    }
    if uses_raw_row(encoded.len(), settings.raw_row_threshold_bytes) {
        let bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
        match stats_put_with_flags(
            &db,
            &mut *wtxn,
            PutFlags::NO_OVERWRITE,
            &raw_doc_key(bucket),
            &encoded,
        ) {
            Ok(()) => {}
            Err(Error::DuplicateKey(_)) => {
                return Err(Error::DuplicateKey(crate::id::display_key(&id)));
            }
            Err(error) => return Err(error),
        }
        mark_raw(env, name, &db, wtxn)?;
        failpoint("insert_after_row")?;
        failpoint("insert_after_id")?;
        return Ok(id);
    }
    let (mut bucket, mut row, mut open_bytes) = match existing_open_tail(env, name) {
        Some(tail) => tail,
        None => {
            let pointer = read_pointer_rw(&*wtxn, &db)?.unwrap_or((1, 0, 0));
            let (row, bytes) = cached_open_tail(&*wtxn, env, name, &db, pointer)?;
            (pointer.0, row, bytes)
        }
    };
    if row as usize >= settings.bucket_max_docs
        || open_bytes as usize + encoded.len() > settings.bucket_max_bytes
    {
        seal_current(wtxn, env, name, settings, &db)?;
        bucket = read_pointer_rw(&*wtxn, &db)?.map_or(bucket + 1, |(bucket, _, _)| bucket);
        row = 0;
        open_bytes = 0;
    }
    if has_raw(env, name, &db, &*wtxn) {
        let raw_bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
        if db.get(&*wtxn, &raw_doc_key(raw_bucket))?.is_some() {
            return Err(Error::DuplicateKey(crate::id::display_key(&id)));
        }
    }
    // Deleting a row leaves its direct `_id` key in place with a tombstone so
    // sealing keeps every row slot aligned with its tombstone. Reinserting the
    // same `_id` must reuse that slot: overwrite the key with the new document
    // at the same locator and drop the tombstone. A live key is a real
    // duplicate.
    if let Some(existing) = db.get(&*wtxn, &open_doc_key(&id))? {
        let (locator, _) = decode_open_doc(existing)?;
        if db
            .get(&*wtxn, &deleted_key(locator.0, locator.1))?
            .is_none()
        {
            return Err(Error::DuplicateKey(crate::id::display_key(&id)));
        }
        stats_put(
            &db,
            &mut *wtxn,
            &open_doc_key(&id),
            &encode_open_doc(locator, &encoded),
        )?;
        stats_delete(&db, &mut *wtxn, &deleted_key(locator.0, locator.1))?;
        let row_key = open_row_key(locator.0, locator.1);
        if db.get(&*wtxn, &row_key)?.is_some() {
            stats_put(&db, &mut *wtxn, &row_key, &encoded)?;
        }
        let open_id = open_id_key(&id);
        if db.get(&*wtxn, &open_id)?.is_some() {
            stats_put(&db, &mut *wtxn, &open_id, &encoded)?;
        }
        failpoint("insert_after_row")?;
        failpoint("insert_after_id")?;
        return Ok(id);
    }
    match stats_put_with_flags(
        &db,
        &mut *wtxn,
        PutFlags::NO_OVERWRITE,
        &open_doc_key(&id),
        &encode_open_doc((bucket, row), &encoded),
    ) {
        Ok(()) => {}
        Err(Error::DuplicateKey(_)) => {
            return Err(Error::DuplicateKey(crate::id::display_key(&id)));
        }
        Err(error) => return Err(error),
    }
    if has_sealed(env, name, &db, &*wtxn) {
        // A sealed row deleted earlier keeps its guard key with a tombstone.
        // Drop the stale guard so the new open row can record its locator; the
        // sealed tombstone already hides the old row.
        if let Some(existing) = db.get(&*wtxn, &guard_key(&id))? {
            let locator = decode_raw_locator(existing)?;
            if db
                .get(&*wtxn, &deleted_key(locator.0, locator.1))?
                .is_some()
            {
                stats_delete(&db, &mut *wtxn, &guard_key(&id))?;
            }
        }
        match stats_put_with_flags(
            &db,
            &mut *wtxn,
            PutFlags::NO_OVERWRITE,
            &guard_key(&id),
            &encode_raw_locator((bucket, row)),
        ) {
            Ok(()) => {}
            Err(Error::DuplicateKey(_)) => {
                stats_delete(&db, &mut *wtxn, &open_doc_key(&id))?;
                return Err(Error::DuplicateKey(crate::id::display_key(&id)));
            }
            Err(error) => return Err(error),
        }
    }
    failpoint("insert_after_row")?;
    // Single inserts do not persist the pointer on every call. Batch/seal
    // reconcile it from the open rows; a reopen runs the same recovery scan.
    set_cached_open_tail(
        env,
        name,
        (bucket, 0, 0),
        row.saturating_add(1),
        open_bytes.saturating_add(encoded.len() as u32),
    );
    failpoint("insert_after_id")?;
    Ok(id)
}

fn encode_json_fast<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    sonic_rs::to_vec(value).map_err(|error| Error::JsonFast(error.to_string()))
}

fn encode_json_serde(value: &Value) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(Into::into)
}

fn encode_batch_parallel(docs: &[Value]) -> Result<Vec<Vec<u8>>> {
    let workers = crate::collection::scan_workers().min(docs.len()).max(1);
    // Small batches are dominated by thread startup and cache contention; a
    // serial pass is faster and more predictable for them.
    if workers <= 1 || docs.len() < 4096 {
        let mut out = Vec::with_capacity(docs.len());
        let Some((first, rest)) = docs.split_first() else {
            return Ok(out);
        };
        let encoded = encode_json_serde(first)?;
        // Sonic wins for large payloads; serde_json wins for small nested
        // CRUD documents. The first encoded row chooses the codec, avoiding a
        // recursive size scan over every value.
        let large = encoded.len() >= DEFAULT_RAW_ROW_THRESHOLD_BYTES;
        out.push(encoded);
        if large {
            for doc in rest {
                out.push(encode_json_fast(doc)?);
            }
        } else {
            for doc in rest {
                out.push(encode_json_serde(doc)?);
            }
        }
        return Ok(out);
    }
    let large = encode_json_serde(&docs[0])?.len() >= DEFAULT_RAW_ROW_THRESHOLD_BYTES;
    let chunk_size = docs.len().div_ceil(workers);
    let results = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for chunk in docs.chunks(chunk_size) {
            handles.push(scope.spawn(move || -> Result<Vec<Vec<u8>>> {
                if large {
                    chunk.iter().map(encode_json_fast).collect()
                } else {
                    chunk.iter().map(encode_json_serde).collect()
                }
            }));
        }
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| Err(Error::Query("columnar encode worker panicked".into())))
            })
            .collect::<Vec<_>>()
    });
    let mut out = Vec::with_capacity(docs.len());
    for result in results {
        out.extend(result?);
    }
    Ok(out)
}

type BatchIdCheck = (u64, Vec<(String, Locator)>, bool);
type ChangedDoc = (String, Map<String, Value>, Map<String, Value>);

fn all_guarded(db: &Database<Bytes, Bytes>, txn: &RoTxn<'_>) -> Result<bool> {
    Ok(db.get(txn, &[KEY_ALL_GUARDS][..])?.is_some())
}

fn mark_all_guarded(db: &Database<Bytes, Bytes>, wtxn: &mut RwTxn<'_>) -> Result<()> {
    stats_put(db, &mut *wtxn, &[KEY_ALL_GUARDS][..], b"")?;
    Ok(())
}

/// True when the `_id` has a stored representation whose row is tombstoned.
///
/// A delete keeps the direct/guard key next to a tombstone so sealing preserves
/// row-slot alignment. A batch insert must then fall back to the per-document
/// insert, which reuses that slot instead of appending a new row.
fn id_is_tombstoned(wtxn: &RwTxn<'_>, db: &Database<Bytes, Bytes>, id: &str) -> Result<bool> {
    if let Some(raw) = db.get(wtxn, &guard_key(id))? {
        let (bucket, row) = decode_raw_locator(raw)?;
        if db.get(wtxn, &deleted_key(bucket, row))?.is_some() {
            return Ok(true);
        }
    }
    if let Some(raw) = db.get(wtxn, &open_doc_key(id))? {
        let (bucket, row) = decode_open_doc(raw)?.0;
        if db.get(wtxn, &deleted_key(bucket, row))?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// True when any document in the batch reuses a tombstoned `_id` slot.
fn batch_reuses_tombstones(
    wtxn: &RwTxn<'_>,
    db: &Database<Bytes, Bytes>,
    docs: &[Value],
) -> Result<bool> {
    for doc in docs {
        if let Some(id) = doc.get("_id").and_then(crate::id::key_from_value) {
            if id_is_tombstoned(wtxn, db, &id)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn existing_batch_entries_txn(
    env: &Env,
    name: &str,
    scope: u64,
    txn: &RoTxn<'_>,
    db: &Database<Bytes, Bytes>,
    ids: &[String],
) -> Result<Vec<BatchIdCheck>> {
    let all_guarded = all_guarded(db, txn)?;
    // Once every row has a guard and the collection has no raw sidecars, the
    // guard key is the complete existence check. Skipping the open-doc and raw
    // probes keeps a fresh batch insert at one lookup per id.
    let guard_only = all_guarded && !has_raw(env, name, db, txn);
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        let hash = fnv1a64(id.as_bytes());
        let mut entries = Vec::new();
        let mut duplicate = false;
        if let Some(raw) = db.get(txn, &guard_key(id))? {
            duplicate = true;
            entries.push((id.clone(), decode_raw_locator(raw)?));
        } else if guard_only {
            // No other representation can exist for an unguarded id here.
        } else if let Some(raw) = db.get(txn, &open_doc_key(id))? {
            duplicate = true;
            entries.push((id.clone(), decode_open_doc(raw)?.0));
        } else {
            let bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
            if db.get(txn, &raw_doc_key(bucket))?.is_some() {
                duplicate = true;
                entries.push((id.clone(), (bucket, 0)));
            } else if !all_guarded && db.get(txn, &stats_key())?.is_some() {
                for locator in read_locators(txn, db, hash)? {
                    if let Some(row) = read_doc_at(env, name, scope, txn, db, locator)? {
                        let existing = doc_id(&row)?;
                        if existing == *id {
                            duplicate = true;
                        }
                        entries.push((existing, locator));
                    }
                }
            }
        }
        out.push((hash, entries, duplicate));
    }
    Ok(out)
}

fn existing_batch_entries(env: &Env, name: &str, ids: &[String]) -> Result<Vec<BatchIdCheck>> {
    let sequential = || -> Result<Vec<BatchIdCheck>> {
        let rtxn = env.read_txn()?;
        let Some(db) = env.open_database::<Bytes, Bytes>(&rtxn, Some(&db_name(name)))? else {
            return Ok(ids
                .iter()
                .map(|id| (fnv1a64(id.as_bytes()), Vec::new(), false))
                .collect());
        };
        let cache_key = cache_scope(env, name, &db, &rtxn)?;
        let all_guarded = all_guarded(&db, &rtxn)?;
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            let hash = fnv1a64(id.as_bytes());
            let mut entries = Vec::new();
            let mut duplicate = false;
            if let Some(raw) = db.get(&rtxn, &guard_key(id))? {
                duplicate = true;
                entries.push((id.clone(), decode_raw_locator(raw)?));
            } else if let Some(raw) = db.get(&rtxn, &open_doc_key(id))? {
                duplicate = true;
                entries.push((id.clone(), decode_open_doc(raw)?.0));
            } else {
                let bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
                if db.get(&rtxn, &raw_doc_key(bucket))?.is_some() {
                    duplicate = true;
                    entries.push((id.clone(), (bucket, 0)));
                } else if !all_guarded && db.get(&rtxn, &stats_key())?.is_some() {
                    // Legacy sealed buckets may only have hash locators.
                    for locator in read_locators(&rtxn, &db, hash)? {
                        if let Some(row) = read_doc_at(env, name, cache_key, &rtxn, &db, locator)? {
                            let existing = doc_id(&row)?;
                            if existing == *id {
                                duplicate = true;
                            }
                            entries.push((existing, locator));
                        }
                    }
                }
            }
            out.push((hash, entries, duplicate));
        }
        Ok(out)
    };
    if ids.len() < 64 {
        return sequential();
    }
    let workers = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
        .min(8)
        .min(ids.len());
    if workers <= 1 {
        return sequential();
    }
    let chunk = ids.len().div_ceil(workers);
    let results = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for start in (0..ids.len()).step_by(chunk) {
            let end = (start + chunk).min(ids.len());
            handles.push(scope.spawn(move || -> Result<Vec<BatchIdCheck>> {
                let rtxn = env.read_txn()?;
                let Some(db) = env.open_database::<Bytes, Bytes>(&rtxn, Some(&db_name(name)))?
                else {
                    return Ok(ids[start..end]
                        .iter()
                        .map(|id| (fnv1a64(id.as_bytes()), Vec::new(), false))
                        .collect());
                };
                let cache_key = cache_scope(env, name, &db, &rtxn)?;
                let all_guarded = all_guarded(&db, &rtxn)?;
                let mut out = Vec::with_capacity(end - start);
                for id in &ids[start..end] {
                    let hash = fnv1a64(id.as_bytes());
                    let mut entries = Vec::new();
                    let mut duplicate = false;
                    if let Some(raw) = db.get(&rtxn, &guard_key(id))? {
                        duplicate = true;
                        entries.push((id.clone(), decode_raw_locator(raw)?));
                    } else if let Some(raw) = db.get(&rtxn, &open_doc_key(id))? {
                        duplicate = true;
                        entries.push((id.clone(), decode_open_doc(raw)?.0));
                    } else {
                        let bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
                        if db.get(&rtxn, &raw_doc_key(bucket))?.is_some() {
                            duplicate = true;
                            entries.push((id.clone(), (bucket, 0)));
                        } else if !all_guarded && db.get(&rtxn, &stats_key())?.is_some() {
                            for locator in read_locators(&rtxn, &db, hash)? {
                                if let Some(row) =
                                    read_doc_at(env, name, cache_key, &rtxn, &db, locator)?
                                {
                                    let existing = doc_id(&row)?;
                                    if existing == *id {
                                        duplicate = true;
                                    }
                                    entries.push((existing, locator));
                                }
                            }
                        }
                    }
                    out.push((hash, entries, duplicate));
                }
                Ok(out)
            }));
        }
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| Err(Error::Query("duplicate probe panicked".into())))
            })
            .collect::<Vec<_>>()
    });
    let mut out = Vec::with_capacity(ids.len());
    for result in results {
        out.extend(result?);
    }
    Ok(out)
}

/// Inserts a batch of already-normalized documents, buffering the active
/// bucket in memory. Returns the assigned ids and the stored documents.
/// Fast path for already-normalised small batches with no indexes, TTL,
/// history, text/fuzzy/vector indexes or graph. Encodes borrowed documents and
/// writes the same direct open-document representation, without cloning the
/// whole batch or returning stored documents the caller does not need.
pub(crate) fn insert_batch_borrowed(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    settings: &Settings,
    docs: &[Value],
) -> Result<Option<Vec<String>>> {
    if docs.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let db = env.create_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))?;
    let visible_before = match read_visible_stats(&db, &*wtxn)? {
        Some(rows) => rows,
        None => visible_rows(&*wtxn, env, name)? as u64,
    };
    let encoded_docs = encode_batch_parallel(docs)?;
    let encoded_bytes: usize = encoded_docs.iter().map(Vec::len).sum();
    let all_raw = encoded_docs
        .iter()
        .all(|encoded| uses_raw_row(encoded.len(), settings.raw_row_threshold_bytes));
    let all_open = encoded_docs
        .iter()
        .all(|encoded| !uses_raw_row(encoded.len(), settings.raw_row_threshold_bytes));
    if !all_raw && !all_open || encoded_bytes > crate::store::MAX_DOCUMENT_BYTES * docs.len() {
        return Ok(None);
    }
    if all_open && encoded_bytes > settings.bucket_max_bytes {
        return Ok(None);
    }
    let mut ids = Vec::with_capacity(docs.len());
    for doc in docs {
        let object = doc
            .as_object()
            .ok_or_else(|| Error::Query("document must be an object".into()))?;
        let Some(value) = object.get("_id") else {
            return Ok(None);
        };
        if let Some(raw) = value.as_str() {
            crate::id::validate_string_key(raw)?;
        }
        let Some(id) = crate::id::key_from_value(value) else {
            return Ok(None);
        };
        ids.push(id);
    }
    let checks = if trusted_inserts() {
        trusted_batch_checks(&ids)
    } else {
        existing_batch_entries_txn(
            env,
            name,
            cache_scope(env, name, &db, &*wtxn)?,
            &*wtxn,
            &db,
            &ids,
        )?
    };
    let mut seen = std::collections::HashSet::with_capacity(ids.len());
    for (id, (_, entries, duplicate)) in ids.iter().zip(checks) {
        if !seen.insert(id.as_str()) {
            return Err(Error::DuplicateKey(crate::id::display_key(id)));
        }
        if !duplicate {
            continue;
        }
        // A tombstoned row still owns its key. Fall back to the per-document
        // insert, which reuses the slot; only a live representation is a
        // duplicate.
        let mut tombstoned = false;
        for (_, (bucket, row)) in &entries {
            if db.get(&*wtxn, &deleted_key(*bucket, *row))?.is_some() {
                tombstoned = true;
                break;
            }
        }
        if tombstoned {
            return Ok(None);
        }
        return Err(Error::DuplicateKey(crate::id::display_key(id)));
    }
    if all_raw {
        for (id, encoded) in ids.iter().zip(encoded_docs.iter()) {
            if encoded.len() > crate::store::MAX_DOCUMENT_BYTES {
                return Err(Error::DocumentTooLarge(
                    encoded.len(),
                    crate::store::MAX_DOCUMENT_BYTES,
                ));
            }
            let bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
            match stats_put_with_flags(
                &db,
                &mut *wtxn,
                PutFlags::NO_OVERWRITE,
                &raw_doc_key(bucket),
                encoded,
            ) {
                Ok(()) => {}
                Err(Error::DuplicateKey(_)) => {
                    return Err(Error::DuplicateKey(crate::id::display_key(id)));
                }
                Err(error) => return Err(error),
            }
        }
        mark_raw(env, name, &db, wtxn)?;
        write_visible_stats(&db, wtxn, visible_before.saturating_add(ids.len() as u64))?;
        return Ok(Some(ids));
    }
    let mut pointer = read_pointer_rw(&*wtxn, &db)?.unwrap_or((1, 0, 0));
    let (open_rows, open_bytes) = cached_open_tail(&*wtxn, env, name, &db, pointer)?;
    pointer.1 = open_rows;
    pointer.2 = open_bytes;
    if pointer.1 as usize + ids.len() > settings.bucket_max_docs {
        return Ok(None);
    }
    for (row, ((id, encoded), _doc)) in ids
        .iter()
        .zip(encoded_docs.iter())
        .zip(docs.iter())
        .enumerate()
    {
        stats_put(
            &db,
            &mut *wtxn,
            &open_doc_key(id),
            &encode_open_doc((pointer.0, pointer.1 + row as u32), encoded),
        )?;
    }
    pointer.1 += ids.len() as u32;
    pointer.2 = pointer.2.saturating_add(encoded_bytes as u32);
    stats_put(
        &db,
        &mut *wtxn,
        &pointer_key(),
        &encode_pointer(pointer.0, pointer.1, pointer.2),
    )?;
    write_visible_stats(&db, wtxn, visible_before.saturating_add(ids.len() as u64))?;
    set_cached_open_tail(
        env,
        name,
        (pointer.0, pointer.1, pointer.2),
        pointer.1,
        pointer.2,
    );
    mark_sealed(env, name);
    Ok(Some(ids))
}

/// Decides how a batch is staged before sealing. `NONODB_COLUMNAR_DEFER_SEAL`
/// always forces the raw row-oriented bucket; otherwise the default is raw
/// staging and `NONODB_COLUMNAR_COMPACT_BATCH=1` opts into the compact/sealed
/// encoder path.
fn batch_staging_flags(defer_seal: bool, compact_batch: bool) -> (bool, bool) {
    let force_raw = defer_seal;
    (force_raw, force_raw || !compact_batch)
}

pub fn insert_batch(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    settings: &Settings,
    mut docs: Vec<Value>,
) -> Result<Vec<(String, Value)>> {
    settings.validate()?;
    let db = env.create_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))?;
    if batch_reuses_tombstones(&*wtxn, &db, &docs)? {
        // At least one `_id` still owns a tombstoned row slot. Route the whole
        // batch through the single-document path in caller order: it reuses
        // those slots (keeping sealing alignment) and appends the rest. This is
        // the reinsert-after-delete case, not the bulk-import hot path.
        let mut out = Vec::with_capacity(docs.len());
        for doc in docs {
            let id = insert_with_db(wtxn, env, name, settings, db, &doc)?;
            out.push((id, doc));
        }
        return Ok(out);
    }
    let mut visible_before = match read_visible_stats(&db, &*wtxn)? {
        Some(rows) => rows,
        None => visible_rows(&*wtxn, env, name)? as u64,
    };
    let new_rows = docs.len() as u64;
    let defer_seal = std::env::var("NONODB_COLUMNAR_DEFER_SEAL").ok().as_deref() == Some("1");
    // Default batch writes land as one raw bucket. This makes insertion
    // independent of the column encoder; maintenance re-encodes raw buckets.
    // Bulk import sets NONODB_COLUMNAR_COMPACT_BATCH=1 to keep compact-on-seal.
    let compact_batch = std::env::var("NONODB_COLUMNAR_COMPACT_BATCH")
        .ok()
        .as_deref()
        .is_some_and(|value| matches!(value, "1" | "true" | "yes" | "on"));
    let (force_raw, mut raw_batch) = batch_staging_flags(defer_seal, compact_batch);
    let mut direct_batch = false;
    let mut precomputed_encoded: Option<Vec<Vec<u8>>> = None;
    if !force_raw {
        let encoded_docs = encode_batch_parallel(&docs)?;
        let encoded_bytes: usize = encoded_docs.iter().map(Vec::len).sum();
        if encoded_bytes <= settings.bucket_max_bytes
            && encoded_docs
                .iter()
                .all(|encoded| !uses_raw_row(encoded.len(), settings.raw_row_threshold_bytes))
        {
            let mut ids = Vec::with_capacity(docs.len());
            let mut fast_out: Vec<(String, Value)> = Vec::with_capacity(docs.len());
            for doc in docs.iter_mut() {
                let object = doc
                    .as_object_mut()
                    .ok_or_else(|| Error::Query("document must be an object".into()))?;
                let id = match object.get("_id") {
                    Some(value) => {
                        if let Some(raw) = value.as_str() {
                            crate::id::validate_string_key(raw)?;
                        }
                        crate::id::key_from_value(value).ok_or(Error::InvalidId)?
                    }
                    None => {
                        let id = uuid::Uuid::new_v4().to_string();
                        object.insert("_id".into(), Value::String(id.clone()));
                        id
                    }
                };
                ids.push(id);
            }
            let checks = if trusted_inserts() {
                trusted_batch_checks(&ids)
            } else {
                existing_batch_entries_txn(
                    env,
                    name,
                    cache_scope(env, name, &db, &*wtxn)?,
                    &*wtxn,
                    &db,
                    &ids,
                )?
            };
            let mut seen = std::collections::HashSet::with_capacity(ids.len());
            for (id, (_, _, duplicate)) in ids.iter().zip(checks) {
                if !seen.insert(id.as_str()) || duplicate {
                    return Err(Error::DuplicateKey(crate::id::display_key(id)));
                }
            }
            let mut pointer = read_pointer_rw(&*wtxn, &db)?.unwrap_or((1, 0, 0));
            let (open_rows, open_bytes) = cached_open_tail(&*wtxn, env, name, &db, pointer)?;
            pointer.1 = open_rows;
            pointer.2 = open_bytes;
            if pointer.1 as usize + ids.len() > settings.bucket_max_docs {
                // Fall through to the general path; the fast path only appends
                // within the current direct bucket.
            } else {
                for (row, ((id, encoded), doc)) in ids
                    .iter()
                    .zip(encoded_docs.iter())
                    .zip(docs.drain(..))
                    .enumerate()
                {
                    stats_put(
                        &db,
                        &mut *wtxn,
                        &open_doc_key(id),
                        &encode_open_doc((pointer.0, pointer.1 + row as u32), encoded),
                    )?;
                    fast_out.push((id.clone(), doc));
                }
                pointer.1 += fast_out.len() as u32;
                pointer.2 = pointer.2.saturating_add(encoded_bytes as u32);
                stats_put(
                    &db,
                    &mut *wtxn,
                    &pointer_key(),
                    &encode_pointer(pointer.0, pointer.1, pointer.2),
                )?;
                write_visible_stats(&db, wtxn, visible_before.saturating_add(new_rows))?;
                set_cached_open_tail(
                    env,
                    name,
                    (pointer.0, pointer.1, pointer.2),
                    pointer.1,
                    pointer.2,
                );
                mark_sealed(env, name);
                return Ok(fast_out);
            }
        }
        precomputed_encoded = Some(encoded_docs);
    }
    // Batch writes amortize sealing across several calls: the active bucket
    // may grow to the hard limit, then the next insert compacts it. This avoids
    // charging a full compact encode to every small batch.
    let (mut seal_limit, mut seal_bytes) = (HARD_MAX_COLUMN_ROWS as u32, HARD_BUCKET_MAX_BYTES);
    let mut pointer = read_pointer_rw(&*wtxn, &db)?.unwrap_or((1, 0, 0));
    let (open_rows, open_bytes) = scan_open_tail(&*wtxn, &db, pointer.0)?;
    pointer.1 = open_rows;
    pointer.2 = open_bytes;
    let mut disk_rows = pointer.1;
    let mut direct: HashMap<u32, Vec<u8>> = HashMap::new();
    for item in db.prefix_iter(&*wtxn, &[KEY_OPEN_DOC][..])? {
        let (_, raw) = item?;
        let (locator, encoded) = decode_open_doc(raw)?;
        if locator.0 == pointer.0 {
            direct.insert(locator.1, encoded.to_vec());
        }
    }
    if !direct.is_empty() {
        // A batch under a pending single-insert tail must seal those rows in
        // one raw bucket. Otherwise the persisted stats would double-count the
        // direct open documents.
        visible_before = visible_rows(&*wtxn, env, name)? as u64;
        raw_batch = true;
        seal_limit = HARD_MAX_COLUMN_ROWS as u32;
        seal_bytes = HARD_BUCKET_MAX_BYTES;
    }
    let mut open: Vec<Vec<u8>> = Vec::with_capacity(pointer.1 as usize + docs.len());
    let mut open_ids: Vec<String> = Vec::with_capacity(pointer.1 as usize + docs.len());
    for row in 0..pointer.1 {
        let raw = if let Some(raw) = direct.remove(&row) {
            raw
        } else {
            let key = open_row_key(pointer.0, row);
            let Some(raw) = db.get(&*wtxn, &key)? else {
                // Point/batch deletes can remove open rows before sealing.
                continue;
            };
            raw.to_vec()
        };
        let doc: Map<String, Value> = serde_json::from_slice(&raw)?;
        open_ids.push(doc_id(&doc)?);
        open.push(raw);
    }
    let mut known: HashMap<u64, Vec<(String, Locator)>> = HashMap::new();
    let mut out = Vec::with_capacity(docs.len());
    let mut ids = Vec::with_capacity(docs.len());
    for doc in docs.iter_mut() {
        let object = doc
            .as_object_mut()
            .ok_or_else(|| Error::Query("document must be an object".into()))?;
        let id = match object.get("_id") {
            Some(value) => {
                if let Some(raw) = value.as_str() {
                    crate::id::validate_string_key(raw)?;
                }
                crate::id::key_from_value(value).ok_or(Error::InvalidId)?
            }
            None => {
                let id = uuid::Uuid::new_v4().to_string();
                object.insert("_id".into(), Value::String(id.clone()));
                id
            }
        };
        ids.push(id);
    }
    // Validate every `_id` (including duplicates inside the batch and ids
    // already on disk) before writing any row. This keeps a failed
    // `insert_many` atomic without doing a second lookup pass in the caller.
    // Hash locators are randomly distributed, so a 1000-doc batch would issue
    // 1000 cold random LMDB reads sequentially. Do those existence probes on
    // parallel read transactions; the write transaction is still untouched.
    let checks = if trusted_inserts() {
        trusted_batch_checks(&ids)
    } else {
        existing_batch_entries(env, name, &ids)?
    };
    let mut seen_ids: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for (id, (hash, entries, duplicate)) in ids.iter().zip(checks) {
        if !seen_ids.insert(id.as_str()) || duplicate {
            return Err(Error::DuplicateKey(crate::id::display_key(id)));
        }
        if let std::collections::hash_map::Entry::Vacant(entry) = known.entry(hash) {
            entry.insert(entries);
        }
    }
    let encoded_docs = match precomputed_encoded.take() {
        Some(encoded) => encoded,
        None => encode_batch_parallel(&docs)?,
    };
    let encoded_bytes: usize = encoded_docs.iter().map(Vec::len).sum();
    if encoded_bytes > settings.bucket_max_bytes {
        if encoded_docs
            .iter()
            .any(|encoded| uses_raw_row(encoded.len(), settings.raw_row_threshold_bytes))
        {
            // Large rows stay in raw staging buckets. The hard byte cap keeps
            // the bucket bounded while avoiding a compact encode on insert.
            raw_batch = true;
            seal_limit = HARD_MAX_COLUMN_ROWS as u32;
            seal_bytes = HARD_BUCKET_MAX_BYTES;
        } else {
            // Small payloads still honor the soft byte cap and produce an open
            // tail; keep them on the compact/open-row path.
            raw_batch = false;
            seal_limit = settings.bucket_max_docs as u32;
            seal_bytes = settings.bucket_max_bytes;
        }
    }
    if !force_raw
        && encoded_bytes <= settings.bucket_max_bytes
        && encoded_docs
            .iter()
            .all(|encoded| !uses_raw_row(encoded.len(), settings.raw_row_threshold_bytes))
    {
        // Small batches use the same direct open-document representation as
        // single inserts: one write per row instead of a raw bucket plus one
        // locator per row. Sealing later converts them to compact columns.
        direct_batch = true;
        raw_batch = false;
        seal_limit = settings.bucket_max_docs as u32;
        seal_bytes = settings.bucket_max_bytes;
        // Already-persisted open documents stay in place; only append the new
        // rows. Without this the batch rewrites the whole open tail on every
        // call (quadratic write amplification for many small chunks).
        disk_rows = pointer.1;
        open.clear();
        open_ids.clear();
    }
    let mut encoded_iter = encoded_docs.into_iter();
    let mut ids_iter = ids.into_iter();
    for doc in docs.drain(..) {
        let id = ids_iter.next().expect("id per document");
        let encoded = encoded_iter.next().expect("encoded per document");
        if encoded.len() > crate::store::MAX_DOCUMENT_BYTES {
            return Err(Error::DocumentTooLarge(
                encoded.len(),
                crate::store::MAX_DOCUMENT_BYTES,
            ));
        }
        let hash = fnv1a64(id.as_bytes());
        if pointer.1 >= seal_limit || pointer.2 as usize + encoded.len() > seal_bytes {
            if !open.is_empty() {
                if raw_batch {
                    let payload = encode_bucket_raw_parts(&open);
                    stats_put(&db, &mut *wtxn, &bucket_key(pointer.0), &payload)?;
                    for (row, id) in open_ids.iter().enumerate() {
                        stats_put(
                            &db,
                            &mut *wtxn,
                            &guard_key(id),
                            &encode_raw_locator((pointer.0, row as u32)),
                        )?;
                    }
                } else if direct_batch {
                    let base = pointer.1.saturating_sub(open.len() as u32);
                    for (row, (id, encoded)) in open_ids.iter().zip(open.iter()).enumerate() {
                        stats_put(
                            &db,
                            &mut *wtxn,
                            &open_doc_key(id),
                            &encode_open_doc((pointer.0, base + row as u32), encoded),
                        )?;
                    }
                } else {
                    let payload = encode_bucket_compact_parts(&open, settings)?;
                    stats_put(&db, &mut *wtxn, &bucket_key(pointer.0), &payload)?;
                }
                if !direct_batch {
                    for row in 0..disk_rows {
                        stats_delete(&db, &mut *wtxn, &open_row_key(pointer.0, row))?;
                    }
                    for id in &open_ids {
                        stats_delete(&db, &mut *wtxn, &open_id_key(id))?;
                        stats_delete(&db, &mut *wtxn, &open_doc_key(id))?;
                    }
                }
                open.clear();
                open_ids.clear();
            }
            pointer = (pointer.0 + 1, 0, 0);
            disk_rows = 0;
        }
        let row = pointer.1;
        let encoded_len = encoded.len() as u32;
        open.push(encoded);
        open_ids.push(id.clone());
        known
            .get_mut(&hash)
            .expect("hash inserted")
            .push((id.clone(), (pointer.0, row)));
        pointer = (
            pointer.0,
            pointer.1 + 1,
            pointer.2.saturating_add(encoded_len),
        );
        out.push((id, doc));
    }

    if !raw_batch && !direct_batch {
        for (hash, entries) in known {
            let mut locators = Vec::with_capacity(entries.len());
            for (id, locator) in entries {
                stats_put(
                    &db,
                    &mut *wtxn,
                    &guard_key(&id),
                    &encode_raw_locator(locator),
                )?;
                locators.push(locator);
            }
            if !locators.is_empty() {
                stats_put(&db, &mut *wtxn, &id_key(hash), &encode_locators(&locators))?;
            }
        }
    }
    if !open.is_empty() {
        if raw_batch {
            // Write the active bucket as one raw block. This avoids per-row
            // open-row puts and the compact encoder; maintenance/re-encode
            // converts raw buckets to the column format.
            let payload = encode_bucket_raw_parts(&open);
            stats_put(&db, &mut *wtxn, &bucket_key(pointer.0), &payload)?;
            for (row, id) in open_ids.iter().enumerate() {
                stats_put(
                    &db,
                    &mut *wtxn,
                    &guard_key(id),
                    &encode_raw_locator((pointer.0, row as u32)),
                )?;
            }
            for row in 0..disk_rows {
                stats_delete(&db, &mut *wtxn, &open_row_key(pointer.0, row))?;
            }
            for id in &open_ids {
                stats_delete(&db, &mut *wtxn, &open_id_key(id))?;
                stats_delete(&db, &mut *wtxn, &open_doc_key(id))?;
            }
            open.clear();
            open_ids.clear();
            pointer = (pointer.0 + 1, 0, 0);
        } else if direct_batch {
            let base = pointer.1.saturating_sub(open.len() as u32);
            for (row, (id, encoded)) in open_ids.iter().zip(open.iter()).enumerate() {
                stats_put(
                    &db,
                    &mut *wtxn,
                    &open_doc_key(id),
                    &encode_open_doc((pointer.0, base + row as u32), encoded),
                )?;
            }
        } else {
            for (row, encoded) in open.iter().enumerate().skip(disk_rows as usize) {
                stats_put(
                    &db,
                    &mut *wtxn,
                    &open_row_key(pointer.0, row as u32),
                    encoded,
                )?;
                // Locators resolve these rows already. The duplicate open-id
                // row is only a point-read fast path; skipping it avoids
                // doubling write amplification for batch tails.
            }
        }
    }
    stats_put(
        &db,
        &mut *wtxn,
        &pointer_key(),
        &encode_pointer(pointer.0, pointer.1, pointer.2),
    )?;
    write_visible_stats(&db, wtxn, visible_before.saturating_add(new_rows))?;
    clear_cached_open_tail(env, name);
    mark_sealed(env, name);
    Ok(out)
}

fn segment_key(id: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(9);
    key.push(KEY_SEG);
    key.extend_from_slice(&id.to_be_bytes());
    key
}

#[derive(Default)]
struct PendingSegment {
    bodies: Vec<(u64, u32, Vec<u8>)>,
    bytes: u64,
}

static SEGMENT_PENDING: std::sync::OnceLock<std::sync::Mutex<HashMap<String, PendingSegment>>> =
    std::sync::OnceLock::new();

fn segment_pending() -> &'static std::sync::Mutex<HashMap<String, PendingSegment>> {
    SEGMENT_PENDING.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn segment_codec(storage: Storage) -> Codec {
    match storage {
        Storage::SegmentLz4 => Codec::Lz4,
        Storage::SegmentRaw => Codec::None,
        _ => Codec::Zstd,
    }
}

fn pending_threshold() -> (usize, u64) {
    let buckets = std::env::var("NONODB_SEGMENT_BUCKETS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(256usize)
        .max(1);
    let bytes = std::env::var("NONODB_SEGMENT_BYTES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(512u64 * 1024 * 1024)
        .max(1);
    (buckets, bytes)
}

fn segment_nonce() -> u128 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_nanos())
        .unwrap_or(0);
    let seq = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    (time << 16) | u128::from(seq & 0xffff)
}

fn flush_segment_pending(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    db: &Database<Bytes, Bytes>,
    settings: &Settings,
    force: bool,
) -> Result<()> {
    let key = format!("{}:{}", env.path().display(), name);
    let pending = {
        let mut all = segment_pending()
            .lock()
            .map_err(|_| Error::Query("segment pending lock poisoned".into()))?;
        let Some(pending) = all.get(&key) else {
            return Ok(());
        };
        let (buckets, bytes) = pending_threshold();
        if !force && pending.bodies.len() < buckets && pending.bytes < bytes {
            return Ok(());
        }
        all.remove(&key).unwrap_or_default()
    };
    if pending.bodies.is_empty() {
        return Ok(());
    }
    let first = pending.bodies.first().expect("non-empty").0;
    let last = pending.bodies.last().expect("non-empty").0;
    // Include a nonce so a later flush cannot overwrite a file that a
    // pre-compaction reader still references after the registry moved on.
    let relative = format!("seg/{first:010x}-{last:010x}-{:x}.seg", segment_nonce());
    let absolute = env.path().join(&relative);
    let header = SegmentHeader {
        coll_id: fnv1a64(name.as_bytes()) as u32,
        shard_id: 0,
        first_bucket: first,
        last_bucket: last,
        bucket_count: pending.bodies.len() as u32,
        row_count: pending.bodies.iter().map(|(_, rows, _)| *rows as u64).sum(),
        created_unix: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|value| value.as_secs())
            .unwrap_or(0),
        codec: segment_codec(settings.storage),
    };
    // Windows refuses to truncate a file that still has a mapped reader, so
    // drop cached segment handles before replacing the pending segment.
    clear_segment_reader_cache();
    let mut writer = SegmentWriter::create(&absolute, header)?;
    for (bucket, rows, body) in &pending.bodies {
        let (min_ts, max_ts, min_key, max_key) = segment_bucket_meta(body);
        writer.append(*bucket, *rows, body, min_ts, max_ts, min_key, max_key)?;
    }
    let info = writer.finish()?;
    let record = SegmentRecord {
        path: relative,
        first_bucket: first,
        last_bucket: last,
        row_count: info.header.row_count,
        bytes: info.body_bytes,
    };
    let encoded = bincode::serialize(&record)
        .map_err(|error| Error::Query(format!("segment registry encode: {error}")))?;
    stats_put(db, &mut *wtxn, &segment_key(first), &encoded)?;
    bump_segment_generation(db, wtxn)?;
    for (bucket, _, _) in &pending.bodies {
        stats_delete(db, &mut *wtxn, &bucket_key(*bucket))?;
    }
    clear_segment_reader_cache();
    Ok(())
}

fn segment_bucket_meta(body: &[u8]) -> (i64, i64, Option<i64>, Option<i64>) {
    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;
    let mut min_key: Option<i64> = None;
    let mut max_key: Option<i64> = None;
    if let Ok(docs) = decode_bucket(body) {
        for doc in docs {
            if let Some(ts) = doc.get("ts").and_then(Value::as_i64) {
                min_ts = min_ts.min(ts);
                max_ts = max_ts.max(ts);
            }
            if let Ok(id) = doc_id(&doc) {
                let mut key = [0u8; 8];
                for (slot, byte) in key.iter_mut().zip(id.as_bytes()) {
                    *slot = *byte;
                }
                let key = i64::from_be_bytes(key);
                if min_key.is_none_or(|current| key < current) {
                    min_key = Some(key);
                }
                if max_key.is_none_or(|current| key > current) {
                    max_key = Some(key);
                }
            }
        }
    }
    if min_ts > max_ts {
        min_ts = 0;
        max_ts = 0;
    }
    (min_ts, max_ts, min_key, max_key)
}

#[allow(clippy::too_many_arguments)]
fn queue_segment_bucket(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    db: &Database<Bytes, Bytes>,
    settings: &Settings,
    bucket: u64,
    payload: &[u8],
    rows: u32,
) -> Result<()> {
    if !settings.storage.is_segment() {
        return Ok(());
    }
    let key = format!("{}:{}", env.path().display(), name);
    let should_flush = {
        let mut all = segment_pending()
            .lock()
            .map_err(|_| Error::Query("segment pending lock poisoned".into()))?;
        let pending = all.entry(key).or_default();
        if !pending.bodies.iter().any(|(id, _, _)| *id == bucket) {
            pending.bytes = pending.bytes.saturating_add(payload.len() as u64);
            pending.bodies.push((bucket, rows, payload.to_vec()));
        }
        let (buckets, bytes) = pending_threshold();
        pending.bodies.len() >= buckets || pending.bytes >= bytes
    };
    if should_flush {
        flush_segment_pending(wtxn, env, name, db, settings, false)?;
    }
    Ok(())
}

/// Moves all currently sealed LMDB buckets into segment files. The function is
/// resumable: a rolled-back caller leaves the buckets in LMDB and only orphan
/// segment files behind. Registry rows and KEY_BUCKET deletions are committed
/// by the caller together with the file writes (files are fsynced first).
pub fn migrate_to_segments(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    settings: &Settings,
) -> Result<usize> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    let mut keys = Vec::new();
    for item in db.prefix_iter(&*wtxn, &[KEY_BUCKET][..])? {
        let (key, _) = item?;
        keys.push(key.to_vec());
    }
    let mut moved = 0usize;
    for key in keys {
        let Some(payload) = db.get(&*wtxn, &key)?.map(|raw| raw.to_vec()) else {
            continue;
        };
        let Some(bucket) = key
            .get(1..9)
            .and_then(|raw| raw.try_into().ok())
            .map(u64::from_be_bytes)
        else {
            continue;
        };
        let rows = bucket_row_count(&payload)? as u32;
        queue_segment_bucket(wtxn, env, name, &db, settings, bucket, &payload, rows)?;
        moved = moved.saturating_add(1);
    }
    flush_segment_pending(wtxn, env, name, &db, settings, true)?;
    Ok(moved)
}

const SEGMENT_COMPACT_BUCKETS_PER_FILE: u32 = 256;

struct SegmentCompactSink<'a> {
    env: &'a Env,
    settings: &'a Settings,
    coll_id: u32,
    tmp_db: &'a Database<Bytes, Bytes>,
    ids_db: &'a Database<Bytes, Bytes>,
    nonce: u128,
    writer: Option<SegmentWriter>,
    current_relative: Option<String>,
    writer_buckets: u32,
    next_bucket: u64,
    segments: Vec<SegmentRecord>,
    open_docs: Vec<Map<String, Value>>,
    open_ids: Vec<String>,
    open_bytes: usize,
    rows: usize,
    has_raw: bool,
}

impl SegmentCompactSink<'_> {
    fn ensure_writer(&mut self) -> Result<()> {
        if self.writer.is_some() {
            return Ok(());
        }
        let part = self.segments.len();
        let relative = format!("seg/compact-{:x}-{part:04}.seg", self.nonce);
        let absolute = self.env.path().join(&relative);
        let header = SegmentHeader {
            coll_id: self.coll_id,
            shard_id: 0,
            first_bucket: 0,
            last_bucket: 0,
            bucket_count: 0,
            row_count: 0,
            created_unix: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|value| value.as_secs())
                .unwrap_or(0),
            codec: segment_codec(self.settings.storage),
        };
        self.writer = Some(SegmentWriter::create(&absolute, header)?);
        self.current_relative = Some(relative);
        Ok(())
    }

    fn finish_writer(&mut self) -> Result<()> {
        let Some(writer) = self.writer.take() else {
            return Ok(());
        };
        let relative = self
            .current_relative
            .take()
            .ok_or_else(|| corrupt("segment writer has no path"))?;
        let info = writer.finish()?;
        self.segments.push(SegmentRecord {
            path: relative,
            first_bucket: info.header.first_bucket,
            last_bucket: info.header.last_bucket,
            row_count: info.header.row_count,
            bytes: info.body_bytes,
        });
        self.writer_buckets = 0;
        Ok(())
    }

    fn flush_bucket(&mut self, wtxn: &mut RwTxn<'_>) -> Result<()> {
        if self.open_docs.is_empty() {
            return Ok(());
        }
        self.ensure_writer()?;
        let bucket = self.next_bucket;
        let payload = encode_bucket_compact(&self.open_docs, self.settings)?;
        let rows = self.open_docs.len() as u32;
        write_bucket_bloom(self.tmp_db, wtxn, bucket, &self.open_docs)?;
        let (min_ts, max_ts, min_key, max_key) = segment_bucket_meta(&payload);
        self.writer
            .as_mut()
            .expect("writer created above")
            .append(bucket, rows, &payload, min_ts, max_ts, min_key, max_key)?;
        for (row, id) in self.open_ids.iter().enumerate() {
            let locator = (bucket, row as u32);
            let encoded_locator = encode_raw_locator(locator);
            stats_put(self.tmp_db, &mut *wtxn, &guard_key(id), &encoded_locator)?;
            self.ids_db.put(
                &mut *wtxn,
                &compact_id_tmp_key(fnv1a64(id.as_bytes()), id),
                &encoded_locator,
            )?;
        }
        self.rows = self.rows.saturating_add(self.open_docs.len());
        self.next_bucket = bucket.saturating_add(1);
        self.writer_buckets = self.writer_buckets.saturating_add(1);
        self.open_docs.clear();
        self.open_ids.clear();
        self.open_bytes = 0;
        if self.writer_buckets >= SEGMENT_COMPACT_BUCKETS_PER_FILE {
            self.finish_writer()?;
        }
        Ok(())
    }

    fn add(&mut self, wtxn: &mut RwTxn<'_>, doc: Map<String, Value>) -> Result<()> {
        let id = doc_id(&doc)?;
        let encoded = serde_json::to_vec(&doc)?;
        if uses_raw_row(encoded.len(), self.settings.raw_row_threshold_bytes) {
            self.flush_bucket(wtxn)?;
            let raw_bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
            stats_put(self.tmp_db, &mut *wtxn, &raw_doc_key(raw_bucket), &encoded)?;
            let locator = (raw_bucket, 0);
            stats_put(
                self.tmp_db,
                &mut *wtxn,
                &guard_key(&id),
                &encode_raw_locator(locator),
            )?;
            self.has_raw = true;
            self.rows = self.rows.saturating_add(1);
            return Ok(());
        }
        if !self.open_docs.is_empty()
            && (self.open_docs.len() >= self.settings.bucket_max_docs
                || self
                    .open_bytes
                    .saturating_add(encoded.len())
                    .gt(&self.settings.bucket_max_bytes))
        {
            self.flush_bucket(wtxn)?;
        }
        self.open_bytes = self.open_bytes.saturating_add(encoded.len());
        self.open_docs.push(doc);
        self.open_ids.push(id);
        Ok(())
    }

    fn finish(&mut self, wtxn: &mut RwTxn<'_>) -> Result<()> {
        self.flush_bucket(wtxn)?;
        self.finish_writer()
    }
}

/// Rewrites every visible row of a segment-backed columnar collection into
/// fresh compact segment files.
///
/// All sources are folded in one pass: LMDB buckets and open/raw staging rows,
/// immutable `.seg` buckets, update overlays, and tombstones. The replacement
/// segment files are written and fsynced before the LMDB registry is swapped in
/// a single write transaction, so a crash or rollback leaves the previous state
/// readable and only leaves unreferenced files for `gc_segment_orphans`.
/// The obsolete segment files are recorded as retired and returned for later
/// GC (`gc_segment_orphans_older_than`); they are not unlinked here because a
/// concurrent reader may still hold an older LMDB snapshot naming the old
/// registry.
pub fn compact_segments(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    settings: &Settings,
) -> Result<(usize, Vec<std::path::PathBuf>)> {
    // Compaction renumbers buckets and replaces the open tail. Drop every
    // process-local cache that could still point at pre-compaction locators
    // before reading and again after the registry swap.
    clear_decoded_bucket_cache();
    clear_cached_open_tail(env, name);
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok((0, Vec::new()));
    };
    // Any sealed bucket still buffered for this collection must join the old
    // registry before it is read, or a later flush could resurrect stale
    // buckets after the rewrite.
    flush_segment_pending(wtxn, env, name, &db, settings, true)?;
    let next_generation = segment_generation(&db, &*wtxn)?.saturating_add(1);

    let mut old_paths = Vec::new();
    for item in db.prefix_iter(&*wtxn, &[KEY_SEG][..])? {
        let (_, raw) = item?;
        let record: SegmentRecord = bincode::deserialize(raw)
            .map_err(|error| Error::Query(format!("segment registry: {error}")))?;
        old_paths.push(env.path().join(&record.path));
    }

    let tmp_name = format!("{}__compact_tmp", db_name(name));
    let ids_name = format!("{}__compact_ids", db_name(name));
    let tmp_db = env.create_database::<Bytes, Bytes>(wtxn, Some(&tmp_name))?;
    let ids_db = env.create_database::<Bytes, Bytes>(wtxn, Some(&ids_name))?;
    tmp_db.clear(&mut *wtxn)?;
    ids_db.clear(&mut *wtxn)?;

    let mut overlays: HashMap<Locator, Map<String, Value>> = HashMap::new();
    let mut deleted: HashSet<Locator> = HashSet::new();
    for item in db.iter(&*wtxn)? {
        let (key, value) = item?;
        match key.first() {
            Some(&KEY_OVERLAY) => {
                if let Some(locator) = key_locator(key) {
                    overlays.insert(locator, serde_json::from_slice(value)?);
                }
            }
            Some(&KEY_DELETED) => {
                if let Some(locator) = key_locator(key) {
                    deleted.insert(locator);
                }
            }
            _ => {}
        }
    }

    let mut bucket_ids = Vec::new();
    let mut open_keys = Vec::new();
    for item in db.iter(&*wtxn)? {
        let (key, _) = item?;
        match key.first() {
            Some(&KEY_BUCKET) if key.len() == 9 => {
                bucket_ids.push(u64::from_be_bytes(key[1..9].try_into().expect("8 bytes")));
            }
            Some(&KEY_OPEN_ROW) | Some(&KEY_OPEN_DOC) | Some(&KEY_RAW_DOC) => {
                open_keys.push(key.to_vec());
            }
            _ => {}
        }
    }
    {
        let source = bucket_source(env, name, &db, &*wtxn)?;
        bucket_ids.extend(source.segments.keys());
    }
    bucket_ids.sort_unstable();
    bucket_ids.dedup();

    let nonce = segment_nonce();
    let mut sink = SegmentCompactSink {
        env,
        settings,
        coll_id: fnv1a64(name.as_bytes()) as u32,
        tmp_db: &tmp_db,
        ids_db: &ids_db,
        nonce,
        writer: None,
        current_relative: None,
        writer_buckets: 0,
        next_bucket: 1,
        segments: Vec::new(),
        open_docs: Vec::new(),
        open_ids: Vec::new(),
        open_bytes: 0,
        rows: 0,
        has_raw: false,
    };

    // Read small waves of source buckets while borrowing the write transaction
    // immutably, then release the reader before mutating the temporary database.
    for chunk in bucket_ids.chunks(16) {
        let mut payloads = Vec::with_capacity(chunk.len());
        {
            let source = bucket_source(env, name, &db, &*wtxn)?;
            for bucket in chunk {
                if let Some(payload) = source.get_bucket(*bucket)? {
                    payloads.push((*bucket, payload.into_owned()));
                }
            }
        }
        for (bucket, payload) in payloads {
            let docs = decode_bucket(&payload)?;
            for (row, doc) in docs.into_iter().enumerate() {
                let locator = (bucket, row as u32);
                if deleted.contains(&locator) {
                    continue;
                }
                let doc = overlays.remove(&locator).unwrap_or(doc);
                sink.add(&mut *wtxn, doc)?;
            }
        }
    }

    for key in open_keys {
        let raw = {
            let Some(value) = db.get(&*wtxn, &key)? else {
                continue;
            };
            value.to_vec()
        };
        let (locator, doc) = match key.first() {
            Some(&KEY_OPEN_ROW) => {
                let Some(locator) = key_locator(&key) else {
                    continue;
                };
                (locator, serde_json::from_slice::<Map<String, Value>>(&raw)?)
            }
            Some(&KEY_OPEN_DOC) => {
                let (locator, encoded) = decode_open_doc(&raw)?;
                (
                    locator,
                    serde_json::from_slice::<Map<String, Value>>(encoded)?,
                )
            }
            Some(&KEY_RAW_DOC) => {
                let raw_bucket = u64::from_be_bytes(
                    key[1..9]
                        .try_into()
                        .map_err(|_| corrupt("malformed raw document key"))?,
                );
                (
                    (raw_bucket, 0),
                    serde_json::from_slice::<Map<String, Value>>(&raw)?,
                )
            }
            _ => continue,
        };
        if deleted.contains(&locator) {
            continue;
        }
        let doc = overlays.remove(&locator).unwrap_or(doc);
        sink.add(&mut *wtxn, doc)?;
    }

    sink.finish(&mut *wtxn)?;
    let bucket = sink.next_bucket;
    let rows = sink.rows;
    let has_raw = sink.has_raw;
    let segments = std::mem::take(&mut sink.segments);
    drop(sink);

    stats_put(
        &tmp_db,
        &mut *wtxn,
        &pointer_key(),
        &encode_pointer(bucket, 0, 0),
    )?;
    for record in &segments {
        let encoded = bincode::serialize(record)
            .map_err(|error| Error::Query(format!("segment registry encode: {error}")))?;
        stats_put(
            &tmp_db,
            &mut *wtxn,
            &segment_key(record.first_bucket),
            &encoded,
        )?;
    }
    write_visible_stats(&tmp_db, wtxn, rows as u64)?;
    tmp_db.put(
        &mut *wtxn,
        &[KEY_SEG_GEN][..],
        &next_generation.to_be_bytes(),
    )?;
    if has_raw {
        stats_put(&tmp_db, &mut *wtxn, &[KEY_HAS_RAW][..], b"")?;
    }

    // Turn the spooled `(hash, id) -> locator` entries into the normal id
    // locator keys while keeping only one hash group in memory.
    let mut group: Option<(u64, Vec<Locator>)> = None;
    let mut ids_after: Option<Vec<u8>> = None;
    loop {
        crate::memory::check("columnar_compact")?;
        let pairs = next_range_pairs(&ids_db, &*wtxn, ids_after.as_deref(), 8_192)?;
        if pairs.is_empty() {
            break;
        }
        ids_after = Some(pairs.last().expect("non-empty").0.clone());
        for (key, value) in pairs {
            if key.len() < 9 {
                continue;
            }
            let hash = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
            let locator = decode_raw_locator(&value)?;
            match &mut group {
                Some((current, locators)) if *current == hash => locators.push(locator),
                _ => {
                    if let Some((previous, locators)) = group.take() {
                        stats_put(
                            &tmp_db,
                            &mut *wtxn,
                            &id_key(previous),
                            &encode_locators(&locators),
                        )?;
                    }
                    group = Some((hash, vec![locator]));
                }
            }
        }
    }
    if let Some((hash, locators)) = group {
        stats_put(
            &tmp_db,
            &mut *wtxn,
            &id_key(hash),
            &encode_locators(&locators),
        )?;
    }
    mark_all_guarded(&tmp_db, wtxn)?;

    failpoint("compact_before_clear")?;
    db.clear(&mut *wtxn)?;
    failpoint("compact_after_clear")?;
    let mut copy_after: Option<Vec<u8>> = None;
    loop {
        let keys = next_range_keys(&tmp_db, &*wtxn, copy_after.as_deref(), 4_096)?;
        if keys.is_empty() {
            break;
        }
        copy_after = Some(keys.last().expect("non-empty").clone());
        for key in keys {
            if key == stats_key() {
                continue;
            }
            let Some(value) = tmp_db.get(&*wtxn, &key)?.map(<[u8]>::to_vec) else {
                continue;
            };
            stats_put(&db, &mut *wtxn, &key, &value)?;
        }
    }
    if let Some(value) = tmp_db.get(&*wtxn, &stats_key())?.map(<[u8]>::to_vec) {
        db.put(&mut *wtxn, &stats_key(), &value)?;
    }
    record_segment_retirements(wtxn, env, &old_paths)?;
    tmp_db.clear(&mut *wtxn)?;
    ids_db.clear(&mut *wtxn)?;
    unmark_collection(deleted_collections(), env, name);
    mark_missing_collection(no_deletions_collections(), env, name);
    if has_raw {
        mark_raw(env, name, &db, wtxn)?;
    } else {
        unmark_collection(raw_collections(), env, name);
        unmark_collection(unraw_collections(), env, name);
        mark_missing_collection(unraw_collections(), env, name);
    }
    mark_sealed(env, name);
    clear_decoded_bucket_cache();
    clear_cached_open_tail(env, name);
    clear_segment_reader_cache();
    failpoint("compact_after_rebuild")?;
    Ok((rows, old_paths))
}

pub fn verify_segments(rtxn: &RoTxn<'_>, env: &Env, name: &str) -> Result<usize> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    let mut verified = 0usize;
    for item in db.prefix_iter(rtxn, &[KEY_SEG][..])? {
        let (_, raw) = item?;
        let record: SegmentRecord = bincode::deserialize(raw)
            .map_err(|error| Error::Query(format!("segment registry: {error}")))?;
        let reader = SegmentReader::open(&env.path().join(&record.path))?;
        verified = verified.saturating_add(reader.verify()?);
    }
    Ok(verified)
}

/// Removes segment files not registered by any columnar collection in this
/// environment. The `seg/` directory is shared by every collection, so the GC
/// must build its live set from all names in `META_DB`, not only `name`.
pub fn gc_segment_orphans(wtxn: &mut RwTxn<'_>, env: &Env, name: &str) -> Result<usize> {
    gc_segment_orphans_older_than(wtxn, env, name, std::time::Duration::ZERO)
}

/// True when [`gc_segment_orphans_older_than`] has work to do. Maintenance
/// calls this with a read transaction so an idle collection does not open a
/// writer transaction every tick.
pub fn segment_gc_needed(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    min_age: std::time::Duration,
) -> Result<bool> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(false);
    };
    let scan = segment_gc_scan(rtxn, env, name, &db, min_age)?;
    Ok(!scan.missing.is_empty() || !scan.unlink.is_empty() || !scan.stale_retired.is_empty())
}

fn segment_retired_key(relative: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(SEG_RETIRED_PREFIX.len() + relative.len());
    key.extend_from_slice(SEG_RETIRED_PREFIX.as_bytes());
    key.extend_from_slice(relative.as_bytes());
    key
}

fn now_unix_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_nanos())
        .unwrap_or(0)
}

/// Records when compaction retired each obsolete segment file. The grace
/// period must start at retirement, not at file mtime, because a segment can
/// be much older than the compaction that replaced it.
fn record_segment_retirements(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    paths: &[std::path::PathBuf],
) -> Result<()> {
    if paths.is_empty() {
        return Ok(());
    }
    let meta = env.create_database::<Bytes, Bytes>(&mut *wtxn, Some(crate::store::META_DB))?;
    let now = now_unix_nanos();
    let encoded = now.to_be_bytes();
    for path in paths {
        let Ok(relative) = path.strip_prefix(env.path()) else {
            continue;
        };
        let relative = relative.to_string_lossy().replace('\\', "/");
        meta.put(&mut *wtxn, &segment_retired_key(&relative), &encoded)?;
    }
    Ok(())
}

struct SegmentGcScan {
    missing: Vec<Vec<u8>>,
    /// Files eligible for unlinking, plus the retirement key to clear.
    unlink: Vec<(std::path::PathBuf, Option<Vec<u8>>)>,
    stale_retired: Vec<Vec<u8>>,
}

fn segment_gc_scan(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    db: &Database<Bytes, Bytes>,
    min_age: std::time::Duration,
) -> Result<SegmentGcScan> {
    let mut missing = Vec::new();
    let mut registered = std::collections::HashSet::new();
    for item in db.prefix_iter(rtxn, &[KEY_SEG][..])? {
        let (key, raw) = item?;
        let record: SegmentRecord = bincode::deserialize(raw)
            .map_err(|error| Error::Query(format!("segment registry: {error}")))?;
        registered.insert(record.path.clone());
        if !env.path().join(&record.path).exists() {
            missing.push(key.to_vec());
        }
    }
    let mut other_names = Vec::new();
    let mut retired_at = HashMap::new();
    let now_nanos = now_unix_nanos();
    if let Some(meta) = env.open_database::<Bytes, Bytes>(rtxn, Some(crate::store::META_DB))? {
        for item in meta.iter(rtxn)? {
            let (key, _) = item?;
            if let Ok(text) = std::str::from_utf8(key) {
                if let Some(candidate) = text.strip_prefix("collection:") {
                    if candidate != name {
                        other_names.push(candidate.to_string());
                    }
                }
            }
        }
        for item in meta.prefix_iter(rtxn, SEG_RETIRED_PREFIX.as_bytes())? {
            let (key, value) = item?;
            let Some(relative) = key.strip_prefix(SEG_RETIRED_PREFIX.as_bytes()) else {
                continue;
            };
            let Ok(relative) = std::str::from_utf8(relative) else {
                continue;
            };
            // Malformed retirement metadata must be conservative: treat the
            // file as retired now so a grace period still protects readers.
            let at = if value.len() == 16 {
                u128::from_be_bytes(value.try_into().expect("16 bytes"))
            } else {
                now_nanos
            };
            retired_at.insert(relative.to_string(), at);
        }
    }
    other_names.sort();
    other_names.dedup();
    for other in &other_names {
        if other == name {
            continue;
        }
        let Some(other_db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(other)))? else {
            continue;
        };
        for item in other_db.prefix_iter(rtxn, &[KEY_SEG][..])? {
            let (_, raw) = item?;
            let record: SegmentRecord = bincode::deserialize(raw)
                .map_err(|error| Error::Query(format!("segment registry: {error}")))?;
            registered.insert(record.path);
        }
    }
    let seg_dir = env.path().join("seg");
    let now = std::time::SystemTime::now();
    let mut present = std::collections::HashSet::new();
    let mut unlink = Vec::new();
    let mut stale_retired = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&seg_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|value| value.to_str()) != Some("seg") {
                continue;
            }
            let relative = path
                .strip_prefix(env.path())
                .map(|value| value.to_string_lossy().replace('\\', "/"))
                .unwrap_or_default();
            present.insert(relative.clone());
            if registered.contains(&relative) {
                if retired_at.contains_key(&relative) {
                    stale_retired.push(segment_retired_key(&relative));
                }
                continue;
            }
            let retired = retired_at.get(&relative).copied();
            let eligible = if min_age.is_zero() {
                true
            } else if let Some(retired_at) = retired {
                now_nanos.saturating_sub(retired_at) >= min_age.as_nanos()
            } else {
                // Unknown orphans have no retirement record; fall back to the
                // file mtime as before.
                std::fs::metadata(&path)
                    .and_then(|meta| meta.modified())
                    .ok()
                    .and_then(|modified| now.duration_since(modified).ok())
                    .is_some_and(|age| age >= min_age)
            };
            if eligible {
                unlink.push((path, retired.map(|_| segment_retired_key(&relative))));
            }
        }
    }
    for relative in retired_at.keys() {
        if !present.contains(relative) || registered.contains(relative) {
            let key = segment_retired_key(relative);
            if !stale_retired.contains(&key) {
                stale_retired.push(key);
            }
        }
    }
    Ok(SegmentGcScan {
        missing,
        unlink,
        stale_retired,
    })
}

/// Like [`gc_segment_orphans`] but only unlinks unreferenced files whose
/// retirement time is at least `min_age` old (unknown orphans fall back to
/// file mtime). Compaction records the retirement timestamp in `META_DB` in
/// the same transaction that swaps the segment registry, so online daemon
/// maintenance protects readers holding an older LMDB snapshot even when the
/// obsolete file itself is old.
pub fn gc_segment_orphans_older_than(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    min_age: std::time::Duration,
) -> Result<usize> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    let scan = segment_gc_scan(&*wtxn, env, name, &db, min_age)?;
    let mut dropped = scan.missing.len();
    for key in &scan.missing {
        stats_delete(&db, &mut *wtxn, key)?;
    }
    if !scan.missing.is_empty() {
        bump_segment_generation(&db, wtxn)?;
    }
    let mut retire_delete = scan.stale_retired;
    for (path, retire_key) in &scan.unlink {
        match std::fs::remove_file(path) {
            Ok(()) => {
                dropped = dropped.saturating_add(1);
                if let Some(key) = retire_key {
                    retire_delete.push(key.clone());
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if let Some(key) = retire_key {
                    retire_delete.push(key.clone());
                }
            }
            Err(_) => {}
        }
    }
    if !retire_delete.is_empty() {
        let meta = env.create_database::<Bytes, Bytes>(&mut *wtxn, Some(crate::store::META_DB))?;
        retire_delete.sort();
        retire_delete.dedup();
        for key in retire_delete {
            meta.delete(&mut *wtxn, &key)?;
        }
    }
    Ok(dropped)
}

fn seal_current(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    settings: &Settings,
    db: &Database<Bytes, Bytes>,
) -> Result<()> {
    let (bucket, _disk_count, _disk_bytes) = read_pointer_rw(&*wtxn, db)?.unwrap_or((1, 0, 0));
    let had_stats = read_visible_stats(db, &*wtxn)?.is_some();
    let (count, _) = scan_open_tail(&*wtxn, db, bucket)?;
    if count == 0 {
        clear_cached_open_tail(env, name);
        return Ok(());
    }
    let mut direct: HashMap<u32, Map<String, Value>> = HashMap::new();
    let mut direct_keys: Vec<Vec<u8>> = Vec::new();
    for item in db.prefix_iter(&*wtxn, &[KEY_OPEN_DOC][..])? {
        let (key, raw) = item?;
        let (locator, encoded) = decode_open_doc(raw)?;
        if locator.0 == bucket {
            direct.insert(locator.1, serde_json::from_slice(encoded)?);
            direct_keys.push(key.to_vec());
        }
    }
    let mut rows = Vec::with_capacity(count as usize);
    for row in 0..count {
        if let Some(doc) = direct.remove(&row) {
            rows.push(doc);
            continue;
        }
        let key = open_row_key(bucket, row);
        let Some(raw) = db.get(&*wtxn, &key)? else {
            // A TTL/point delete can physically remove an open row before the
            // bucket is sealed. Skipping it compacts the surviving rows.
            continue;
        };
        rows.push(serde_json::from_slice(raw)?);
    }
    let payload = encode_bucket_compact(&rows, settings)?;
    stats_put(db, &mut *wtxn, &bucket_key(bucket), &payload)?;
    write_bucket_bloom(db, wtxn, bucket, &rows)?;
    queue_segment_bucket(
        wtxn,
        env,
        name,
        db,
        settings,
        bucket,
        &payload,
        rows.len() as u32,
    )?;
    clear_decoded_bucket_cache();
    failpoint("seal_after_bucket")?;
    for (row, doc) in rows.iter().enumerate() {
        let id = doc_id(doc)?;
        let hash = fnv1a64(id.as_bytes());
        let mut locators = read_locators(&*wtxn, db, hash)?;
        locators.push((bucket, row as u32));
        stats_put(db, &mut *wtxn, &id_key(hash), &encode_locators(&locators))?;
        stats_put(
            db,
            &mut *wtxn,
            &guard_key(&id),
            &encode_raw_locator((bucket, row as u32)),
        )?;
        stats_delete(db, &mut *wtxn, &open_id_key(&id))?;
    }
    for row in 0..count {
        stats_delete(db, &mut *wtxn, &open_row_key(bucket, row))?;
    }
    let mut direct_live = 0u64;
    for item in db.prefix_iter(&*wtxn, &[KEY_OPEN_DOC][..])? {
        let (_, raw) = item?;
        let (locator, _) = decode_open_doc(raw)?;
        if locator.0 == bucket
            && db
                .get(&*wtxn, &deleted_key(locator.0, locator.1))?
                .is_none()
        {
            direct_live += 1;
        }
    }
    for key in direct_keys {
        stats_delete(db, &mut *wtxn, &key)?;
    }
    if had_stats {
        add_visible(db, wtxn, direct_live)?;
    } else {
        let rows = visible_rows(&*wtxn, env, name)? as u64;
        write_visible_stats(db, wtxn, rows)?;
    }
    stats_put(
        db,
        &mut *wtxn,
        &pointer_key(),
        &encode_pointer(bucket + 1, 0, 0),
    )?;
    clear_cached_open_tail(env, name);
    mark_all_guarded(db, wtxn)?;
    mark_sealed(env, name);
    failpoint("seal_after_pointer")?;
    Ok(())
}

/// Seals every open bucket, not only the active tail. Direct small-batch
/// inserts can leave open documents in earlier buckets when the configured
/// bucket limit is crossed; sealing them all keeps later scans/index backfills
/// on compact columns instead of thousands of per-document keys.
pub fn seal_all(wtxn: &mut RwTxn<'_>, env: &Env, name: &str, settings: &Settings) -> Result<usize> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    let pointer = read_pointer_rw(&*wtxn, &db)?.unwrap_or((1, 0, 0));
    let mut buckets = std::collections::BTreeSet::new();
    for prefix in [KEY_OPEN_ROW, KEY_OPEN_DOC] {
        for item in db.prefix_iter(&*wtxn, &[prefix][..])? {
            let (key, _) = item?;
            if prefix == KEY_OPEN_ROW && key.len() >= 9 {
                buckets.insert(u64::from_be_bytes(key[1..9].try_into().expect("8 bytes")));
            } else if prefix == KEY_OPEN_DOC {
                for item in db.prefix_iter(&*wtxn, &[KEY_OPEN_DOC][..])? {
                    let (_, raw) = item?;
                    buckets.insert(decode_open_doc(raw)?.0 .0);
                }
                break;
            }
        }
    }
    if buckets.is_empty() {
        flush_segment_pending(wtxn, env, name, &db, settings, true)?;
        return Ok(0);
    }
    let visible_before = visible_rows(&*wtxn, env, name)? as u64;
    let mut sealed = 0usize;
    let mut last_bucket = pointer.0;
    for bucket in &buckets {
        let (count, _) = scan_open_tail(&*wtxn, &db, *bucket)?;
        stats_put(
            &db,
            &mut *wtxn,
            &pointer_key(),
            &encode_pointer(*bucket, 0, 0),
        )?;
        seal_current(wtxn, env, name, settings, &db)?;
        sealed = sealed.saturating_add(count as usize);
        last_bucket = last_bucket.max(*bucket);
    }
    let next = read_pointer_rw(&*wtxn, &db)?
        .map_or(last_bucket.saturating_add(1), |(bucket, _, _)| bucket)
        .max(last_bucket.saturating_add(1));
    stats_put(&db, &mut *wtxn, &pointer_key(), &encode_pointer(next, 0, 0))?;
    // Sealing rewrites storage but does not change visibility; restore the
    // pre-seal count (the cached counter can lag behind direct open docs).
    write_visible_stats(&db, wtxn, visible_before)?;
    // Flush queued buckets before folding overlays: an immutable segment
    // keeps its overlays, while rewriting a queued LMDB bucket here would make
    // the already-queued body stale.
    flush_segment_pending(wtxn, env, name, &db, settings, true)?;
    compact_overlays(wtxn, env, name, settings)?;
    Ok(sealed)
}

type BucketRows = Vec<Option<Map<String, Value>>>;

/// Small bounded cache of decoded sealed buckets for point-read locality.
#[derive(Default)]
pub struct PointBucketCache {
    buckets: std::collections::HashMap<u64, BucketRows>,
    order: std::collections::VecDeque<u64>,
    rows: std::collections::HashMap<Locator, Map<String, Value>>,
    row_order: std::collections::VecDeque<Locator>,
    partial: std::collections::HashSet<u64>,
    missing: std::collections::HashSet<String>,
    generation: u64,
}

impl PointBucketCache {
    pub fn clear(&mut self) {
        self.buckets.clear();
        self.order.clear();
        self.rows.clear();
        self.row_order.clear();
        self.partial.clear();
        self.missing.clear();
    }

    fn note_missing(&mut self, id: &str) {
        if self.missing.len() >= 10_000 {
            self.missing.clear();
        }
        self.missing.insert(id.to_string());
    }

    /// Drops decoded buckets when the persisted segment generation changed.
    pub fn ensure_generation(&mut self, generation: u64) {
        if self.generation != generation {
            self.clear();
            self.generation = generation;
        }
    }

    fn insert(&mut self, bucket: u64, rows: BucketRows) {
        const MAX_BUCKETS: usize = 128;
        self.partial.remove(&bucket);
        if self.buckets.insert(bucket, rows).is_none() {
            self.order.push_back(bucket);
        }
        while self.order.len() > MAX_BUCKETS {
            if let Some(old) = self.order.pop_front() {
                self.buckets.remove(&old);
            }
        }
    }

    fn insert_row(&mut self, locator: Locator, doc: Map<String, Value>) {
        const MAX_ROWS: usize = 512;
        if self.rows.insert(locator, doc).is_none() {
            self.row_order.push_back(locator);
        }
        while self.row_order.len() > MAX_ROWS {
            if let Some(old) = self.row_order.pop_front() {
                self.rows.remove(&old);
            }
        }
    }
}

fn load_point_bucket(
    env: &Env,
    name: &str,
    rtxn: &RoTxn<'_>,
    db: &Database<Bytes, Bytes>,
    bucket: u64,
) -> Result<Option<BucketRows>> {
    let Some(raw) = bucket_get(env, name, db, rtxn, bucket)? else {
        return Ok(None);
    };
    let mut rows: BucketRows = decode_bucket(&raw)?.into_iter().map(Some).collect();
    let mut prefix = Vec::with_capacity(9);
    prefix.push(KEY_OVERLAY);
    prefix.extend_from_slice(&bucket.to_be_bytes());
    for item in db.prefix_iter(rtxn, &prefix[..])? {
        let (key, value) = item?;
        if let Some((_, row)) = key_locator(key) {
            if let Some(slot) = rows.get_mut(row as usize) {
                *slot = Some(serde_json::from_slice(value)?);
            }
        }
    }
    prefix[0] = KEY_DELETED;
    for item in db.prefix_iter(rtxn, &prefix[..])? {
        let (key, _) = item?;
        if let Some((_, row)) = key_locator(key) {
            if let Some(slot) = rows.get_mut(row as usize) {
                *slot = None;
            }
        }
    }
    Ok(Some(rows))
}

fn find_located_cached(
    env: &Env,
    name: &str,
    scope: u64,
    rtxn: &RoTxn<'_>,
    db: &Database<Bytes, Bytes>,
    locator: Locator,
    cache: &mut PointBucketCache,
) -> Result<Option<Value>> {
    let (bucket, row) = locator;
    if let Some(doc) = cache.rows.get(&locator) {
        return Ok(Some(Value::Object(doc.clone())));
    }
    if !cache.buckets.contains_key(&bucket) {
        if let Some(raw) = bucket_get(env, name, db, rtxn, bucket)? {
            if raw.len() > 16 * 1024 && cache.partial.insert(bucket) {
                let Some(doc) = read_doc_at(env, name, scope, rtxn, db, locator)? else {
                    return Ok(None);
                };
                cache.insert_row(locator, doc.clone());
                return Ok(Some(Value::Object(doc)));
            }
        }
        match load_point_bucket(env, name, rtxn, db, bucket)? {
            Some(rows) => cache.insert(bucket, rows),
            None => {
                return Ok(read_doc_at(env, name, scope, rtxn, db, locator)?.map(Value::Object));
            }
        }
    }
    let Some(rows) = cache.buckets.get(&bucket) else {
        return Ok(None);
    };
    let Some(Some(doc)) = rows.get(row as usize) else {
        return Ok(None);
    };
    Ok(Some(Value::Object(doc.clone())))
}

/// Point read with a bounded decoded-bucket cache.
pub fn find_by_id_cached(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    id: &str,
    cache: &mut PointBucketCache,
) -> Result<Option<Value>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(None);
    };
    let persisted_generation = segment_generation(&db, rtxn)?;
    cache.ensure_generation(persisted_generation);
    let scope = cache_scope_for(env, name, persisted_generation);
    if cache.missing.contains(id) {
        return Ok(None);
    }
    // Sealed rows have a direct per-id guard locator. Checking it first avoids
    // the open/raw/locator probe chain for the steady-state sealed case.
    if let Some(raw) = db.get(rtxn, &guard_key(id))? {
        let locator = decode_raw_locator(raw)?;
        return find_located_cached(env, name, scope, rtxn, &db, locator, cache);
    }
    // Adaptive raw sidecars use a direct hash key and need no locator probe.
    let raw_bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
    if let Some(raw) = db.get(rtxn, &raw_doc_key(raw_bucket))? {
        return Ok(Some(
            sonic_rs::from_slice(raw).map_err(|error| Error::JsonFast(error.to_string()))?,
        ));
    }
    for locator in read_remaining_locators(rtxn, &db, id)? {
        let (bucket, row) = locator;
        if let Some(rows) = cache.buckets.get(&bucket) {
            if let Some(Some(doc)) = rows.get(row as usize) {
                if doc_id(doc)? == id {
                    return Ok(Some(Value::Object(doc.clone())));
                }
            }
            continue;
        }
        match load_point_bucket(env, name, rtxn, &db, bucket)? {
            Some(rows) => cache.insert(bucket, rows),
            None => {
                let Some(doc) = read_doc_at(env, name, scope, rtxn, &db, locator)? else {
                    continue;
                };
                if doc_id(&doc)? == id {
                    return Ok(Some(Value::Object(doc)));
                }
                continue;
            }
        }
        let Some(rows) = cache.buckets.get(&bucket) else {
            continue;
        };
        let Some(Some(doc)) = rows.get(row as usize) else {
            continue;
        };
        if doc_id(doc)? == id {
            return Ok(Some(Value::Object(doc.clone())));
        }
    }
    if let Some(raw) = db.get(rtxn, &open_id_key(id))? {
        return Ok(Some(serde_json::from_slice(raw)?));
    }
    if let Some((_, doc)) = read_open_doc(rtxn, &db, id)? {
        return Ok(Some(Value::Object(doc)));
    }
    cache.note_missing(id);
    Ok(None)
}

/// Opens the columnar sub-database for a collection in a read transaction.
pub(crate) fn open_db(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
) -> Result<Option<Database<Bytes, Bytes>>> {
    Ok(env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))?)
}

/// Reads one document by `_id` through the compact hash locator.
pub fn find_by_id(rtxn: &RoTxn<'_>, env: &Env, name: &str, id: &str) -> Result<Option<Value>> {
    let Some(db) = open_db(rtxn, env, name)? else {
        return Ok(None);
    };
    find_by_id_in_db(rtxn, env, name, &db, id)
}

/// Point read with an already-open columnar database handle.
pub(crate) fn find_by_id_in_db(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    db: &Database<Bytes, Bytes>,
    id: &str,
) -> Result<Option<Value>> {
    let check_deleted = has_deletions(env, name, db, rtxn)?;
    find_by_id_in_db_mode(rtxn, env, name, db, id, check_deleted)
}

/// Point read with a precomputed tombstone-marker result. A single graph
/// traversal or search batch can reuse one marker lookup for many ids.
pub(crate) fn find_by_id_in_db_mode(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    db: &Database<Bytes, Bytes>,
    id: &str,
    check_deleted: bool,
) -> Result<Option<Value>> {
    // Open staging rows have a direct `_id` key. Try it before the tombstone
    // check so an undeleted collection needs one lookup per point read.
    if let Some((_, doc)) = read_open_doc_mode(rtxn, db, id, check_deleted)? {
        return Ok(Some(Value::Object(doc)));
    }
    if let Some(raw) = db.get(rtxn, &open_id_key(id))? {
        return Ok(Some(serde_json::from_slice(raw)?));
    }
    let raw_bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
    if let Some(raw) = db.get(rtxn, &raw_doc_key(raw_bucket))? {
        return Ok(Some(serde_json::from_slice(raw)?));
    }
    let scope = cache_scope(env, name, db, rtxn)?;
    for locator in read_id_locators(rtxn, db, id)? {
        let Some(row) = read_doc_at(env, name, scope, rtxn, db, locator)? else {
            continue;
        };
        if doc_id(&row)? == id {
            return Ok(Some(Value::Object(row)));
        }
    }
    Ok(None)
}

pub(crate) fn has_deletions_in(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    db: &Database<Bytes, Bytes>,
) -> Result<bool> {
    has_deletions(env, name, db, rtxn)
}

/// Replaces a stored document without changing its locator or `_id`.
/// Fetches several documents by `_id`, decoding each sealed bucket at most
/// once and only the rows that were requested. Used by search result hydration.
pub(crate) fn find_many_by_ids(
    txn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    ids: &[String],
) -> Result<std::collections::HashMap<String, Value>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(txn, Some(&db_name(name)))? else {
        return Ok(std::collections::HashMap::new());
    };
    let scope = cache_scope(env, name, &db, txn)?;
    let mut candidates: Vec<(String, Vec<Locator>)> = Vec::with_capacity(ids.len());
    for id in ids {
        let mut locators = Vec::new();
        if let Some(raw) = db.get(txn, &guard_key(id))? {
            locators.push(decode_raw_locator(raw)?);
        } else {
            let raw_bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
            if db.get(txn, &raw_doc_key(raw_bucket))?.is_some() {
                locators.push((raw_bucket, 0));
            } else {
                locators.extend(read_id_locators(txn, &db, id)?);
            }
        }
        candidates.push((id.clone(), locators));
    }
    let candidate_refs: Vec<(&String, Vec<Locator>)> = candidates
        .iter()
        .map(|(id, locators)| (id, locators.clone()))
        .collect();
    let selected = read_docs_selected(env, name, scope, txn, &db, &candidate_refs)?;
    let mut out = std::collections::HashMap::with_capacity(ids.len());
    for (id, locators) in &candidates {
        let mut found = None;
        for locator in locators {
            if let Some(row) = selected.get(locator) {
                if doc_id(row).is_ok_and(|found| found == *id) {
                    found = Some(Value::Object(row.clone()));
                    break;
                }
            }
        }
        if found.is_none() {
            found = find_by_id(txn, env, name, id)?;
        }
        if let Some(doc) = found {
            out.insert(id.clone(), doc);
        }
    }
    Ok(out)
}

pub fn replace_by_id(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    id: &str,
    doc: &Map<String, Value>,
) -> Result<()> {
    let db = env.create_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))?;
    let scope = cache_scope(env, name, &db, &*wtxn)?;
    let Some((locator, _)) = find_located_id(env, name, scope, &*wtxn, &db, id)? else {
        return Err(Error::Query(format!(
            "document `{}` disappeared",
            crate::id::display_key(id)
        )));
    };
    if doc_id(doc)? != id {
        return Err(Error::Query("update cannot change `_id`".into()));
    }
    write_doc_at(wtxn, &db, locator, doc)
}

/// Drops a sealed bucket once every row in it is tombstoned. Used by the TTL
/// sweeper so a wholly expired bucket does not remain as dead payload.
pub(crate) fn drop_empty_bucket(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    locator: Locator,
) -> Result<bool> {
    let Some(db) = env.open_database::<Bytes, Bytes>(&*wtxn, Some(&db_name(name)))? else {
        return Ok(false);
    };
    let bucket = locator.0;
    if bucket & RAW_BUCKET_BIT != 0 {
        return Ok(false);
    }
    let Some(payload) = db.get(&*wtxn, &bucket_key(bucket))? else {
        return Ok(false);
    };
    // Staging buckets are removed by seal/compact. Only sealed column buckets
    // are candidates here, and their header already gives the row count.
    if payload.starts_with(WRITE_MAGIC) {
        return Ok(false);
    }
    let (_block_rows, rows, _) = decode_bucket_header(payload)?;
    for row in 0..rows {
        if db.get(&*wtxn, &deleted_key(bucket, row as u32))?.is_none() {
            return Ok(false);
        }
    }
    stats_delete(&db, &mut *wtxn, &bucket_key(bucket))?;
    for row in 0..rows {
        stats_delete(&db, &mut *wtxn, &overlay_key(bucket, row as u32))?;
        stats_delete(&db, &mut *wtxn, &deleted_key(bucket, row as u32))?;
    }
    Ok(true)
}

/// Visits every visible document in on-disk order without materializing the
/// whole collection. Used by streaming aggregation.
fn decode_bucket_blocks(blocks: &[(u64, Cow<'_, [u8]>)]) -> Result<Vec<Map<String, Value>>> {
    let mut docs = Vec::new();
    for (_, raw) in blocks {
        docs.extend(decode_bucket(raw)?);
    }
    Ok(docs)
}

pub fn for_each<F>(rtxn: &RoTxn<'_>, env: &Env, name: &str, mut emit: F) -> Result<()>
where
    F: FnMut(Value) -> Result<()>,
{
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(());
    };
    // Sealed-only scans can decode bucket chunks in parallel and still emit
    // them in physical order. Mutation keys fall through to the mixed path.
    let source = bucket_source(env, name, &db, rtxn)?;
    let sealed_buckets: Vec<(u64, Cow<'_, [u8]>)> =
        source.iter_buckets()?.collect::<Result<_>>()?;
    let mut sealed_only = true;
    for item in db.iter(rtxn)? {
        let (key, _value) = item?;
        match key.first() {
            Some(&KEY_POINTER) => {}
            Some(&KEY_OVERLAY) | Some(&KEY_DELETED) | Some(&KEY_OPEN_ROW) | Some(&KEY_OPEN_DOC)
            | Some(&KEY_RAW_DOC) => {
                sealed_only = false;
                break;
            }
            _ => {}
        }
    }
    if sealed_only && !sealed_buckets.is_empty() {
        let workers = crate::collection::scan_workers().min(sealed_buckets.len());
        let batch_size = workers.saturating_mul(4).max(1);
        for batch in sealed_buckets.chunks(batch_size) {
            let parts = if workers <= 1 {
                vec![decode_bucket_blocks(batch)?]
            } else {
                std::thread::scope(|scope| {
                    let per_worker = batch.len().div_ceil(workers);
                    let ranges: Vec<(usize, usize)> = (0..batch.len())
                        .step_by(per_worker)
                        .map(|start| (start, (start + per_worker).min(batch.len())))
                        .collect();
                    let handles: Vec<_> = ranges
                        .into_iter()
                        .map(|(start, end)| {
                            let chunk = &batch[start..end];
                            scope.spawn(move || decode_bucket_blocks(chunk))
                        })
                        .collect();
                    handles
                        .into_iter()
                        .map(|handle| {
                            handle
                                .join()
                                .unwrap_or_else(|_| Err(corrupt("columnar scan worker panicked")))
                        })
                        .collect::<Result<Vec<_>>>()
                })?
            };
            for docs in parts {
                for doc in docs {
                    emit(Value::Object(doc))?;
                }
            }
        }
        return Ok(());
    }
    let mut overlays: HashMap<Locator, Map<String, Value>> = HashMap::new();
    let mut deleted: HashSet<Locator> = HashSet::new();
    for item in db.iter(rtxn)? {
        let (key, value) = item?;
        match key.first() {
            Some(&KEY_OVERLAY) => {
                if let Some(locator) = key_locator(key) {
                    overlays.insert(locator, serde_json::from_slice(value)?);
                }
            }
            Some(&KEY_DELETED) => {
                if let Some(locator) = key_locator(key) {
                    deleted.insert(locator);
                }
            }
            _ => {}
        }
    }
    for item in db.iter(rtxn)? {
        let (key, value) = item?;
        match key.first() {
            Some(&KEY_OPEN_ROW) => {
                let Some(locator) = key_locator(key) else {
                    continue;
                };
                if deleted.contains(&locator) {
                    continue;
                }
                let doc = overlays
                    .remove(&locator)
                    .map(Ok)
                    .unwrap_or_else(|| serde_json::from_slice(value))?;
                emit(Value::Object(doc))?;
            }
            Some(&KEY_OPEN_DOC) => {
                let (locator, encoded) = decode_open_doc(value)?;
                if deleted.contains(&locator) {
                    continue;
                }
                let doc = overlays
                    .remove(&locator)
                    .map(Ok)
                    .unwrap_or_else(|| serde_json::from_slice(encoded))?;
                emit(Value::Object(doc))?;
            }
            Some(&KEY_RAW_DOC) => {
                if key.len() != 9 {
                    continue;
                }
                let bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
                let locator = (bucket, 0);
                if deleted.contains(&locator) {
                    continue;
                }
                let doc = overlays
                    .remove(&locator)
                    .map(Ok)
                    .unwrap_or_else(|| serde_json::from_slice(value))?;
                emit(Value::Object(doc))?;
            }
            _ => {}
        }
    }
    let source = bucket_source(env, name, &db, rtxn)?;
    for item in source.iter_buckets()? {
        let (bucket, value) = item?;
        for (row, doc) in decode_bucket(&value)?.into_iter().enumerate() {
            let locator = (bucket, row as u32);
            if deleted.contains(&locator) {
                continue;
            }
            let doc = overlays.remove(&locator).unwrap_or(doc);
            emit(Value::Object(doc))?;
        }
    }
    Ok(())
}

/// True when a collection has open/raw rows or overlays that require the
/// mixed scan path. A sealed-only collection can use the early-stop scan.
pub(crate) fn has_non_bucket_docs(rtxn: &RoTxn<'_>, env: &Env, name: &str) -> Result<bool> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(false);
    };
    for prefix in [
        &[KEY_OVERLAY][..],
        &[KEY_DELETED][..],
        &[KEY_OPEN_ROW][..],
        &[KEY_OPEN_DOC][..],
        &[KEY_RAW_DOC][..],
    ] {
        if db.prefix_iter(rtxn, prefix)?.next().transpose()?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn bucket_row_count(data: &[u8]) -> Result<usize> {
    if data.starts_with(WRITE_MAGIC) {
        let mut pos = 4;
        return Ok(get_uvarint(data, &mut pos)? as usize);
    }
    Ok(decode_bucket_header(data)?.1)
}

/// Reservoir-samples a sealed collection without decoding every input row.
/// Only the selected rows are decoded afterwards.
pub(crate) fn sample_sealed_limit(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    limit: usize,
    size: usize,
) -> Result<Option<Vec<Value>>> {
    if has_non_bucket_docs(rtxn, env, name)? {
        return Ok(None);
    }
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Some(Vec::new()));
    };
    use rand::seq::SliceRandom;
    use rand::Rng;
    let mut rng = rand::thread_rng();
    let mut picks: Vec<Locator> = Vec::with_capacity(size);
    let mut seen = 0usize;
    let source = bucket_source(env, name, &db, rtxn)?;
    'scan: for item in source.iter_buckets()? {
        let (bucket, raw) = item?;
        let rows = bucket_row_count(&raw)?;
        for row in 0..rows {
            if seen < size {
                picks.push((bucket, row as u32));
            } else {
                let slot = rng.gen_range(0..=seen);
                if slot < size {
                    picks[slot] = (bucket, row as u32);
                }
            }
            seen += 1;
            if seen >= limit {
                break 'scan;
            }
        }
    }
    picks.shuffle(&mut rng);
    let mut out = Vec::with_capacity(picks.len());
    for (bucket, row) in picks {
        let Some(raw) = bucket_get(env, name, &db, rtxn, bucket)? else {
            return Err(corrupt("sampled bucket disappeared"));
        };
        if let Some(doc) = decode_bucket_row(&raw, row as usize)? {
            out.push(Value::Object(doc));
        }
    }
    Ok(Some(out))
}

/// Collects the distinct values of one field from a sealed collection. Used by
/// SQL DISTINCT aggregates, which only need a set of input values before the
/// projection computes count/sum/avg/min/max.
pub(crate) fn distinct_field_values(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    path: &[String],
    workers: usize,
) -> Result<Option<Vec<Value>>> {
    if path.is_empty() || has_non_bucket_docs(rtxn, env, name)? {
        return Ok(None);
    }
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Some(Vec::new()));
    };
    let mut blocks: Vec<RawBlock<'_>> = Vec::new();
    let source = bucket_source(env, name, &db, rtxn)?;
    for item in source.iter_buckets()? {
        let (bucket, value) = item?;
        blocks.push(RawBlock::Bucket(bucket, value));
    }
    let collect = |chunk: &[RawBlock<'_>]| -> Result<Vec<Value>> {
        let mut seen: HashMap<String, Value> = HashMap::new();
        for block in chunk {
            let RawBlock::Bucket(_, raw) = block else {
                continue;
            };
            for doc in decode_bucket_projected(raw, std::slice::from_ref(&path.to_vec()))? {
                let value = Value::Object(doc);
                let Some(found) = value_at(&value, path) else {
                    continue;
                };
                let key = serde_json::to_string(found)?;
                seen.entry(key).or_insert_with(|| found.clone());
            }
        }
        Ok(seen.into_values().collect())
    };
    let workers = workers.min(blocks.len().max(1));
    if workers <= 1 || blocks.len() < 2 {
        return collect(&blocks).map(Some);
    }
    let results = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for (start, end) in balanced_ranges(&blocks, workers) {
            let chunk = &blocks[start..end];
            handles.push(scope.spawn(move || collect(chunk)));
        }
        handles
            .into_iter()
            .map(|handle| {
                handle.join().unwrap_or_else(|_| {
                    Err(Error::Query("columnar distinct worker panicked".into()))
                })
            })
            .collect::<Vec<_>>()
    });
    let mut seen: HashMap<String, Value> = HashMap::new();
    for part in results {
        for value in part? {
            let key = serde_json::to_string(&value)?;
            seen.entry(key).or_insert(value);
        }
    }
    Ok(Some(seen.into_values().collect()))
}

/// Early-stop `$match` + `$limit` + `$group` scan that decodes only the
/// columns referenced by the filter and group specification. Returns `None`
/// when the shape cannot be projected safely or the collection is not sealed.
pub(crate) fn for_each_group_projected_until<F>(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    filter: &Value,
    group_spec: &Value,
    limit: usize,
    mut emit: F,
) -> Result<Option<bool>>
where
    F: FnMut(Map<String, Value>) -> Result<()>,
{
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Some(true));
    };
    let Some(projection) = group_projection(group_spec) else {
        return Ok(None);
    };
    let mut paths = projection.paths;
    let empty_filter =
        filter.is_null() || filter.as_object().is_some_and(|object| object.is_empty());
    if !empty_filter {
        let Some(fields) = top_level_filter_fields(filter) else {
            return Ok(None);
        };
        if fields.is_empty() {
            return Ok(None);
        }
        for field in fields {
            let path = vec![field];
            if !paths.contains(&path) {
                paths.push(path);
            }
        }
    }
    let mut matched = 0usize;
    let source = bucket_source(env, name, &db, rtxn)?;
    for item in source.iter_buckets()? {
        let (_, raw) = item?;
        if raw.starts_with(WRITE_MAGIC) {
            return Ok(None);
        }
        for doc in decode_bucket_projected(&raw, &paths)? {
            let value = Value::Object(doc);
            if !empty_filter && !crate::query::matcher::matches(&value, filter) {
                continue;
            }
            let Value::Object(doc) = value else {
                unreachable!()
            };
            emit(doc)?;
            matched += 1;
            if matched >= limit {
                return Ok(Some(false));
            }
        }
    }
    Ok(Some(true))
}

/// Streams visible documents in bucket-sized batches while allowing the caller
/// to write index entries through the same write transaction. Only bucket keys
/// plus one decoded bucket are held at a time.
/// Counts every visible row by decoding all sealed buckets and open rows.
/// Decoding is parallel, so this is a true full scan without materializing the
/// collection. Falls back to the maintained visible-row counter when overlays
/// or tombstones would require merge work.
pub fn scan_count(rtxn: &RoTxn<'_>, env: &Env, name: &str) -> Result<u64> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    if db.prefix_iter(rtxn, &[KEY_OVERLAY][..])?.next().is_some()
        || db.prefix_iter(rtxn, &[KEY_DELETED][..])?.next().is_some()
    {
        return Ok(visible_rows(rtxn, env, name)? as u64);
    }
    let mut blocks: Vec<RawBlock<'_>> = Vec::new();
    let source = bucket_source(env, name, &db, rtxn)?;
    for item in source.iter_buckets()? {
        let (bucket, value) = item?;
        blocks.push(RawBlock::Bucket(bucket, value));
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_ROW][..])? {
        let (key, value) = item?;
        if let Some(locator) = key_locator(key) {
            blocks.push(RawBlock::Open(locator, value));
        }
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_DOC][..])? {
        let (_, value) = item?;
        let (locator, encoded) = decode_open_doc(value)?;
        blocks.push(RawBlock::Open(locator, encoded));
    }
    for item in db.prefix_iter(rtxn, &[KEY_RAW_DOC][..])? {
        let (key, value) = item?;
        if key.len() != 9 {
            return Err(corrupt("malformed raw document key"));
        }
        let bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
        blocks.push(RawBlock::Open((bucket, 0), value));
    }
    if blocks.is_empty() {
        return Ok(0);
    }
    let workers = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
        .min(16)
        .min(blocks.len());
    if workers <= 1 {
        let mut rows = 0u64;
        for block in &blocks {
            rows += match block {
                RawBlock::Bucket(_, raw) => decode_bucket(raw)?.len() as u64,
                RawBlock::Open(_, _) => 1,
            };
        }
        return Ok(rows);
    }
    let ranges = balanced_ranges(&blocks, workers);
    let results = std::thread::scope(|scope| {
        let handles: Vec<_> = ranges
            .into_iter()
            .map(|(start, end)| {
                let chunk = &blocks[start..end];
                scope.spawn(move || -> Result<u64> {
                    let mut rows = 0u64;
                    for block in chunk {
                        rows += match block {
                            RawBlock::Bucket(_, raw) => decode_bucket(raw)?.len() as u64,
                            RawBlock::Open(_, _) => 1,
                        };
                    }
                    Ok(rows)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| Err(Error::Query("columnar scan worker panicked".into())))
            })
            .collect::<Vec<_>>()
    });
    let mut rows = 0u64;
    for result in results {
        rows += result?;
    }
    Ok(rows)
}

/// True when the collection has overlay/deletion keys that require a merge
/// with the sealed bucket payload.
pub fn needs_overlay_merge(rtxn: &RoTxn<'_>, env: &Env, name: &str) -> Result<bool> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(false);
    };
    Ok(db.prefix_iter(rtxn, &[KEY_OVERLAY][..])?.next().is_some()
        || db.prefix_iter(rtxn, &[KEY_DELETED][..])?.next().is_some())
}

/// Parallel full scan for collections without overlays or tombstones. Buckets
/// are decoded on all available workers and emitted through a serialized
/// callback; only one decoded bucket per worker is live at a time.
pub fn for_each_parallel<F>(rtxn: &RoTxn<'_>, env: &Env, name: &str, emit: F) -> Result<()>
where
    F: FnMut(Value) -> Result<()> + Send,
{
    if needs_overlay_merge(rtxn, env, name)? {
        return Err(Error::Query(
            "parallel columnar scan requires overlay merge".into(),
        ));
    }
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(());
    };
    let mut blocks: Vec<RawBlock<'_>> = Vec::new();
    let source = bucket_source(env, name, &db, rtxn)?;
    for item in source.iter_buckets()? {
        let (bucket, value) = item?;
        blocks.push(RawBlock::Bucket(bucket, value));
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_ROW][..])? {
        let (key, value) = item?;
        if let Some(locator) = key_locator(key) {
            blocks.push(RawBlock::Open(locator, value));
        }
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_DOC][..])? {
        let (_, value) = item?;
        let (locator, encoded) = decode_open_doc(value)?;
        blocks.push(RawBlock::Open(locator, encoded));
    }
    for item in db.prefix_iter(rtxn, &[KEY_RAW_DOC][..])? {
        let (key, value) = item?;
        if key.len() != 9 {
            return Err(corrupt("malformed raw document key"));
        }
        let bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
        blocks.push(RawBlock::Open((bucket, 0), value));
    }
    if blocks.is_empty() {
        return Ok(());
    }
    let workers = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
        .min(16)
        .min(blocks.len());
    let emit = std::sync::Mutex::new(emit);
    if workers <= 1 {
        let mut emit = emit.lock().unwrap_or_else(|e| e.into_inner());
        for block in &blocks {
            match block {
                RawBlock::Bucket(_, raw) => {
                    for doc in decode_bucket(raw)? {
                        emit(Value::Object(doc))?;
                    }
                }
                RawBlock::Open(_, raw) => {
                    emit(Value::Object(serde_json::from_slice(raw)?))?;
                }
            }
        }
        return Ok(());
    }
    let ranges = balanced_ranges(&blocks, workers);
    let results = std::thread::scope(|scope| {
        let handles: Vec<_> = ranges
            .into_iter()
            .map(|(start, end)| {
                let chunk = &blocks[start..end];
                let emit = &emit;
                scope.spawn(move || -> Result<()> {
                    for block in chunk {
                        match block {
                            RawBlock::Bucket(_, raw) => {
                                for doc in decode_bucket(raw)? {
                                    let mut emit = emit.lock().unwrap_or_else(|e| e.into_inner());
                                    emit(Value::Object(doc))?;
                                }
                            }
                            RawBlock::Open(_, raw) => {
                                let doc: Map<String, Value> = serde_json::from_slice(raw)?;
                                let mut emit = emit.lock().unwrap_or_else(|e| e.into_inner());
                                emit(Value::Object(doc))?;
                            }
                        }
                    }
                    Ok(())
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| Err(Error::Query("columnar scan worker panicked".into())))
            })
            .collect::<Vec<_>>()
    });
    for result in results {
        result?;
    }
    Ok(())
}

fn decode_backfill_item(
    key: &[u8],
    value: &[u8],
    overlays: &HashMap<Locator, Map<String, Value>>,
    deleted: &HashSet<Locator>,
    wanted: Option<&[Vec<String>]>,
) -> Result<Vec<(String, Value)>> {
    let mut out = Vec::new();
    match key.first() {
        Some(&KEY_OPEN_ROW) => {
            let Some(locator) = key_locator(key) else {
                return Ok(out);
            };
            if deleted.contains(&locator) {
                return Ok(out);
            }
            let doc = match overlays.get(&locator) {
                Some(doc) => doc.clone(),
                None => serde_json::from_slice(value)?,
            };
            let id = doc_id(&doc)?;
            out.push((id, Value::Object(doc)));
        }
        Some(&KEY_OPEN_DOC) => {
            let (locator, encoded) = decode_open_doc(value)?;
            if deleted.contains(&locator) {
                return Ok(out);
            }
            let doc = match overlays.get(&locator) {
                Some(doc) => doc.clone(),
                None => serde_json::from_slice(encoded)?,
            };
            let id = doc_id(&doc)?;
            out.push((id, Value::Object(doc)));
        }
        Some(&KEY_RAW_DOC) => {
            if key.len() != 9 {
                return Err(corrupt("malformed raw document key"));
            }
            let bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
            let locator = (bucket, 0);
            if deleted.contains(&locator) {
                return Ok(out);
            }
            let doc = match overlays.get(&locator) {
                Some(doc) => doc.clone(),
                None => serde_json::from_slice(value)?,
            };
            let id = doc_id(&doc)?;
            out.push((id, Value::Object(doc)));
        }
        Some(&KEY_BUCKET) => {
            if key.len() != 9 {
                return Err(corrupt("malformed bucket key"));
            }
            let bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
            let docs = match wanted {
                Some(wanted) => decode_bucket_projected(value, wanted)?,
                None => decode_bucket(value)?,
            };
            for (row, doc) in docs.into_iter().enumerate() {
                let locator = (bucket, row as u32);
                if deleted.contains(&locator) {
                    continue;
                }
                let doc = overlays.get(&locator).cloned().unwrap_or(doc);
                let id = doc_id(&doc)?;
                out.push((id, Value::Object(doc)));
            }
        }
        _ => {}
    }
    Ok(out)
}

type FieldBatch = Vec<(String, Vec<Option<Value>>)>;
type FieldBatches = Vec<FieldBatch>;

fn decode_fields_item(
    key: &[u8],
    value: &[u8],
    overlays: &HashMap<Locator, Map<String, Value>>,
    deleted: &HashSet<Locator>,
    wanted: &[Vec<String>],
    fields: &[String],
    filter: Option<(usize, &Value)>,
) -> Result<FieldBatch> {
    if key.first() == Some(&KEY_BUCKET) && key.len() == 9 {
        let bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
        let has_overlay = overlays.keys().any(|(candidate, _)| *candidate == bucket);
        let has_deleted = deleted.iter().any(|(candidate, _)| *candidate == bucket);
        if !has_overlay && !has_deleted {
            if let Some((rows, mut columns)) = decode_bucket_columns(value, wanted)? {
                // A requested object/nested field is stored as child columns,
                // not as an exact top-level column. Fall back to projected
                // document decoding so GeoJSON and other objects stay intact.
                let missing = columns
                    .iter()
                    .skip(1)
                    .any(|column| column.iter().all(Option::is_none));
                if missing {
                    let docs = decode_backfill_item(key, value, overlays, deleted, Some(wanted))?;
                    return Ok(docs
                        .into_iter()
                        .map(|(id, doc)| {
                            let values =
                                fields.iter().map(|field| doc.get(field).cloned()).collect();
                            (id, values)
                        })
                        .collect());
                }
                let mut out = Vec::with_capacity(rows);
                for row in 0..rows {
                    if let Some((position, expected)) = filter {
                        let matches = columns
                            .get(position)
                            .and_then(|column| column.get(row))
                            .and_then(Option::as_ref)
                            .is_some_and(|value| {
                                crate::collection::compare_values(
                                    Some(value),
                                    Some(expected),
                                    false,
                                ) == std::cmp::Ordering::Equal
                            });
                        if !matches {
                            continue;
                        }
                    }
                    let id_value = columns
                        .first_mut()
                        .and_then(|column| column.get_mut(row))
                        .and_then(Option::take)
                        .ok_or(Error::InvalidId)?;
                    let id = crate::id::key_from_value(&id_value).ok_or(Error::InvalidId)?;
                    let values = columns
                        .iter_mut()
                        .skip(1)
                        .map(|column| column[row].take())
                        .collect();
                    out.push((id, values));
                }
                return Ok(out);
            }
        }
    }
    let docs = decode_backfill_item(key, value, overlays, deleted, Some(wanted))?;
    Ok(docs
        .into_iter()
        .map(|(id, doc)| {
            let values = fields.iter().map(|field| doc.get(field).cloned()).collect();
            (id, values)
        })
        .collect())
}

pub fn for_each_bucket<F>(wtxn: &mut RwTxn<'_>, env: &Env, name: &str, emit: F) -> Result<()>
where
    F: FnMut(&mut RwTxn<'_>, Vec<(String, Value)>) -> Result<()>,
{
    for_each_bucket_inner(wtxn, env, name, None, emit)
}

/// Like [`for_each_bucket`], but decodes only the requested field paths.
/// Used by index backfills so they do not materialize whole documents.
pub fn for_each_bucket_projected<F>(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    wanted: &[Vec<String>],
    emit: F,
) -> Result<()>
where
    F: FnMut(&mut RwTxn<'_>, Vec<(String, Value)>) -> Result<()>,
{
    for_each_bucket_inner(wtxn, env, name, Some(wanted), emit)
}

/// Streams requested top-level fields from columnar buckets without rebuilding
/// full documents. `fields` must not contain `_id`; values are returned in the
/// same order as `fields`.
pub fn for_each_bucket_fields<F>(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    fields: &[String],
    filter: Option<(usize, &Value)>,
    emit: F,
) -> Result<()>
where
    F: FnMut(&mut RwTxn<'_>, FieldBatch) -> Result<()>,
{
    for_each_bucket_fields_chunked(wtxn, env, name, fields, filter, 16, emit)
}

/// Like [`for_each_bucket_fields`], with an explicit number of source buckets
/// decoded per parallel wave. Larger values amortize thread setup for vector
/// backfills, which have very few decoded columns per row.
pub fn for_each_bucket_fields_chunked<F>(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    fields: &[String],
    filter: Option<(usize, &Value)>,
    chunk_buckets: usize,
    emit: F,
) -> Result<()>
where
    F: FnMut(&mut RwTxn<'_>, FieldBatch) -> Result<()>,
{
    let workers = crate::collection::columnar_backfill_workers();
    for_each_bucket_fields_chunked_workers(
        wtxn,
        env,
        name,
        fields,
        filter,
        chunk_buckets,
        workers,
        emit,
    )
}

/// Like [`for_each_bucket_fields_chunked`] with an explicit decoder worker
/// count. Callers that know their rows are sparse can avoid oversubscribing.
#[allow(clippy::too_many_arguments)]
pub fn for_each_bucket_fields_chunked_workers<F>(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    fields: &[String],
    filter: Option<(usize, &Value)>,
    chunk_buckets: usize,
    workers: usize,
    mut emit: F,
) -> Result<()>
where
    F: FnMut(&mut RwTxn<'_>, FieldBatch) -> Result<()>,
{
    let db = env.create_database::<Bytes, Bytes>(&mut *wtxn, Some(&db_name(name)))?;
    let mut overlays: HashMap<Locator, Map<String, Value>> = HashMap::new();
    let mut deleted: HashSet<Locator> = HashSet::new();
    for item in db.prefix_iter(&*wtxn, &[KEY_OVERLAY][..])? {
        let (key, value) = item?;
        if let Some(locator) = key_locator(key) {
            overlays.insert(locator, serde_json::from_slice(value)?);
        }
    }
    for item in db.prefix_iter(&*wtxn, &[KEY_DELETED][..])? {
        let (key, _) = item?;
        if let Some(locator) = key_locator(key) {
            deleted.insert(locator);
        }
    }
    let mut bucket_ids: Vec<u64> = Vec::new();
    let mut open_keys: Vec<Vec<u8>> = Vec::new();
    for item in db.iter(&*wtxn)? {
        let (key, _) = item?;
        match key.first() {
            Some(&KEY_OPEN_ROW) | Some(&KEY_OPEN_DOC) | Some(&KEY_RAW_DOC) => {
                open_keys.push(key.to_vec())
            }
            Some(&KEY_BUCKET) if key.len() == 9 => {
                bucket_ids.push(u64::from_be_bytes(key[1..9].try_into().expect("8 bytes")));
            }
            _ => {}
        }
    }
    {
        let source = bucket_source(env, name, &db, &*wtxn)?;
        bucket_ids.extend(source.segments.keys());
    }
    bucket_ids.sort_unstable();
    bucket_ids.dedup();
    open_keys.sort_unstable();
    let mut bucket_keys: Vec<Vec<u8>> = bucket_ids.iter().map(|id| bucket_key(*id)).collect();
    bucket_keys.extend(open_keys);

    let mut wanted: Vec<Vec<String>> = Vec::with_capacity(fields.len() + 1);
    wanted.push(vec!["_id".to_string()]);
    wanted.extend(fields.iter().map(|field| vec![field.clone()]));
    let filter = filter.map(|(position, expected)| (position + 1, expected));

    let mut pending: FieldBatch = Vec::new();
    for key_chunk in bucket_keys.chunks(chunk_buckets.max(1)) {
        let mut raw_chunk: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(key_chunk.len());
        {
            let source = bucket_source(env, name, &db, &*wtxn)?;
            for key in key_chunk {
                let value = match db.get(&*wtxn, key.as_slice())? {
                    Some(value) => Some(value.to_vec()),
                    None if key.first() == Some(&KEY_BUCKET) && key.len() == 9 => {
                        let id = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
                        source.get_bucket(id)?.map(|value| value.into_owned())
                    }
                    None => None,
                };
                if let Some(value) = value {
                    raw_chunk.push((key.clone(), value));
                }
            }
        }
        let workers = workers.min(raw_chunk.len()).max(1);
        let decoded = if workers <= 1 {
            let mut out = Vec::new();
            for (key, value) in &raw_chunk {
                out.push(decode_fields_item(
                    key, value, &overlays, &deleted, &wanted, fields, filter,
                )?);
            }
            out
        } else {
            let per_worker = raw_chunk.len().div_ceil(workers);
            std::thread::scope(|scope| {
                let handles: Vec<_> = raw_chunk
                    .chunks(per_worker)
                    .map(|chunk| {
                        let overlays = &overlays;
                        let deleted = &deleted;
                        let wanted = &wanted;
                        scope.spawn(move || -> Result<FieldBatches> {
                            let mut out = Vec::with_capacity(chunk.len());
                            for (key, value) in chunk {
                                out.push(decode_fields_item(
                                    key, value, overlays, deleted, wanted, fields, filter,
                                )?);
                            }
                            Ok(out)
                        })
                    })
                    .collect();
                let mut out = Vec::new();
                for handle in handles {
                    match handle.join() {
                        Ok(result) => out.extend(result?),
                        Err(_) => return Err(corrupt("columnar backfill decode worker panicked")),
                    }
                }
                Ok::<_, Error>(out)
            })?
        };
        for bucket in decoded {
            pending.extend(bucket);
            if pending.len() >= 8192 {
                emit(&mut *wtxn, std::mem::take(&mut pending))?;
            }
        }
    }
    if !pending.is_empty() {
        emit(&mut *wtxn, pending)?;
    }
    Ok(())
}

fn for_each_bucket_inner<F>(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    wanted: Option<&[Vec<String>]>,
    mut emit: F,
) -> Result<()>
where
    F: FnMut(&mut RwTxn<'_>, Vec<(String, Value)>) -> Result<()>,
{
    let db = env.create_database::<Bytes, Bytes>(&mut *wtxn, Some(&db_name(name)))?;
    let mut overlays: HashMap<Locator, Map<String, Value>> = HashMap::new();
    let mut deleted: HashSet<Locator> = HashSet::new();
    for item in db.prefix_iter(&*wtxn, &[KEY_OVERLAY][..])? {
        let (key, value) = item?;
        if let Some(locator) = key_locator(key) {
            overlays.insert(locator, serde_json::from_slice(value)?);
        }
    }
    for item in db.prefix_iter(&*wtxn, &[KEY_DELETED][..])? {
        let (key, _) = item?;
        if let Some(locator) = key_locator(key) {
            deleted.insert(locator);
        }
    }
    // Emit rows in the same `(bucket, row)` order as `all_located`. LMDB index
    // pages are order-sensitive, and inserting the last open bucket before the
    // sealed buckets grows the index by megabytes on the canonical workload.
    let mut bucket_ids: Vec<u64> = Vec::new();
    let mut open_keys: Vec<Vec<u8>> = Vec::new();
    for item in db.iter(&*wtxn)? {
        let (key, _) = item?;
        match key.first() {
            Some(&KEY_OPEN_ROW) | Some(&KEY_OPEN_DOC) | Some(&KEY_RAW_DOC) => {
                open_keys.push(key.to_vec())
            }
            Some(&KEY_BUCKET) if key.len() == 9 => {
                bucket_ids.push(u64::from_be_bytes(key[1..9].try_into().expect("8 bytes")));
            }
            _ => {}
        }
    }
    {
        let source = bucket_source(env, name, &db, &*wtxn)?;
        bucket_ids.extend(source.segments.keys());
    }
    bucket_ids.sort_unstable();
    bucket_ids.dedup();
    open_keys.sort_unstable();
    let mut all_keys: Vec<Vec<u8>> = bucket_ids.iter().map(|id| bucket_key(*id)).collect();
    all_keys.extend(open_keys);
    let mut pending: Vec<(String, Value)> = Vec::new();
    for key_chunk in all_keys.chunks(16) {
        let mut raw_chunk: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(key_chunk.len());
        {
            let source = bucket_source(env, name, &db, &*wtxn)?;
            for key in key_chunk {
                let value = match db.get(&*wtxn, key.as_slice())? {
                    Some(value) => Some(value.to_vec()),
                    None if key.first() == Some(&KEY_BUCKET) && key.len() == 9 => {
                        let id = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
                        source.get_bucket(id)?.map(|value| value.into_owned())
                    }
                    None => None,
                };
                if let Some(value) = value {
                    raw_chunk.push((key.clone(), value));
                }
            }
        }
        let workers = crate::collection::columnar_backfill_workers()
            .min(raw_chunk.len())
            .max(1);
        let decoded = if workers <= 1 {
            let mut out = Vec::new();
            for (key, value) in &raw_chunk {
                out.push(decode_backfill_item(
                    key, value, &overlays, &deleted, wanted,
                )?);
            }
            out
        } else {
            let per_worker = raw_chunk.len().div_ceil(workers);
            std::thread::scope(|scope| {
                let handles: Vec<_> = raw_chunk
                    .chunks(per_worker)
                    .map(|chunk| {
                        let overlays = &overlays;
                        let deleted = &deleted;
                        scope.spawn(move || -> Result<Vec<Vec<(String, Value)>>> {
                            let mut out = Vec::with_capacity(chunk.len());
                            for (key, value) in chunk {
                                out.push(decode_backfill_item(
                                    key, value, overlays, deleted, wanted,
                                )?);
                            }
                            Ok(out)
                        })
                    })
                    .collect();
                let mut out = Vec::new();
                for handle in handles {
                    match handle.join() {
                        Ok(result) => out.extend(result?),
                        Err(_) => return Err(corrupt("columnar backfill decode worker panicked")),
                    }
                }
                Ok::<_, Error>(out)
            })?
        };
        for bucket in decoded {
            pending.extend(bucket);
            if pending.len() >= 8192 {
                let batch = std::mem::take(&mut pending);
                emit(&mut *wtxn, batch)?;
            }
        }
    }
    if !pending.is_empty() {
        emit(&mut *wtxn, pending)?;
    }
    Ok(())
}

struct GroupProjection {
    tree: sonic_rs::PointerTree,
    paths: Vec<Vec<String>>,
}

fn collect_group_paths(expr: &Value, paths: &mut Vec<Vec<String>>) -> Option<()> {
    match expr {
        Value::String(text) => {
            let Some(path) = text.strip_prefix('$') else {
                return Some(());
            };
            if path.is_empty() || path.starts_with('$') || path.contains('$') {
                return None;
            }
            let parts: Vec<String> = path.split('.').map(str::to_string).collect();
            if parts.iter().any(|part| part.is_empty()) {
                return None;
            }
            if !paths.contains(&parts) {
                paths.push(parts);
            }
            Some(())
        }
        Value::Array(items) => {
            for item in items {
                collect_group_paths(item, paths)?;
            }
            Some(())
        }
        Value::Object(object) => {
            for value in object.values() {
                collect_group_paths(value, paths)?;
            }
            Some(())
        }
        _ => Some(()),
    }
}

fn group_projection(spec: &Value) -> Option<GroupProjection> {
    let object = spec.as_object()?;
    let mut paths = Vec::new();
    if let Some(id) = object.get("_id") {
        collect_group_paths(id, &mut paths)?;
    }
    for (field, accumulator) in object {
        if field == "_id" {
            continue;
        }
        let accumulator = accumulator.as_object()?;
        if accumulator.len() != 1 {
            return None;
        }
        collect_group_paths(accumulator.values().next()?, &mut paths)?;
    }
    let mut tree = sonic_rs::PointerTree::new();
    for path in &paths {
        tree.add_path(path.iter().map(String::as_str));
    }
    Some(GroupProjection { tree, paths })
}

fn group_filter_projection(group_spec: &Value, filter: &Value) -> Option<GroupProjection> {
    let base = group_projection(group_spec)?;
    let empty_filter =
        filter.is_null() || filter.as_object().is_some_and(|object| object.is_empty());
    let mut paths = base.paths;
    if !empty_filter {
        let fields = top_level_filter_fields(filter)?;
        if fields.is_empty() {
            return None;
        }
        for field in fields {
            let path = vec![field];
            if !paths.contains(&path) {
                paths.push(path);
            }
        }
    }
    let mut tree = sonic_rs::PointerTree::new();
    for path in &paths {
        tree.add_path(path.iter().map(String::as_str));
    }
    Some(GroupProjection { tree, paths })
}

fn project_raw_doc(raw: &[u8], projection: &GroupProjection) -> Result<Map<String, Value>> {
    if projection.paths.is_empty() {
        return Ok(Map::new());
    }
    let nodes = sonic_rs::get_many(raw, &projection.tree)
        .map_err(|error| Error::JsonFast(error.to_string()))?;
    let mut doc = Map::new();
    for (path, node) in projection.paths.iter().zip(nodes) {
        let Some(node) = node else {
            continue;
        };
        let value: Value = serde_json::from_str(node.as_raw_str())?;
        set_path_parts(&mut doc, path, value)?;
    }
    Ok(doc)
}

fn block_rows(block: &RawBlock<'_>) -> usize {
    match block {
        RawBlock::Open(_, _) => 1,
        RawBlock::Bucket(_, raw) => {
            if raw.starts_with(WRITE_MAGIC) {
                let mut pos = 4;
                get_uvarint(raw, &mut pos).unwrap_or(1) as usize
            } else {
                decode_bucket_header(raw).map_or(1, |(_, rows, _)| rows)
            }
        }
    }
}

fn balanced_ranges(blocks: &[RawBlock<'_>], workers: usize) -> Vec<(usize, usize)> {
    if blocks.is_empty() {
        return Vec::new();
    }
    let total: usize = blocks.iter().map(block_rows).sum();
    let target = total.div_ceil(workers.max(1));
    let mut ranges = Vec::with_capacity(workers);
    let mut start = 0usize;
    let mut accumulated = 0usize;
    for (index, block) in blocks.iter().enumerate() {
        let rows = block_rows(block);
        if accumulated > 0 && accumulated + rows > target && ranges.len() + 1 < workers {
            ranges.push((start, index));
            start = index;
            accumulated = 0;
        }
        accumulated += rows;
    }
    ranges.push((start, blocks.len()));
    ranges
}

fn block_is_raw(block: &RawBlock<'_>) -> bool {
    match block {
        RawBlock::Open(_, _) => true,
        RawBlock::Bucket(_, raw) => raw.starts_with(WRITE_MAGIC),
    }
}

fn visit_projected_block<F>(
    block: &RawBlock<'_>,
    projection: &GroupProjection,
    mut emit: F,
) -> Result<bool>
where
    F: FnMut(Map<String, Value>) -> Result<()>,
{
    match block {
        RawBlock::Open(_, raw) => {
            emit(project_raw_doc(raw, projection)?)?;
            Ok(true)
        }
        RawBlock::Bucket(_, raw) => {
            if !raw.starts_with(WRITE_MAGIC) {
                return Ok(false);
            }
            let mut pos = 4;
            let rows = get_uvarint(raw, &mut pos)? as usize;
            if rows > HARD_MAX_COLUMN_ROWS {
                return Err(corrupt("row count out of range"));
            }
            let mut docs = Vec::with_capacity(rows);
            for _ in 0..rows {
                docs.push(project_raw_doc(get_bytes(raw, &mut pos)?, projection)?);
            }
            for doc in docs {
                emit(doc)?;
            }
            Ok(true)
        }
    }
}

#[derive(Clone)]
struct FastSpec {
    id: Vec<String>,
    sums: Vec<(String, Option<Vec<String>>)>,
}

#[derive(Clone)]
enum FastSum {
    Count(u64),
    Sum(crate::aggregate::NumericSum),
}

struct FastState {
    id: Value,
    sums: Vec<FastSum>,
}

struct FastGroups {
    spec: FastSpec,
    strings: BTreeMap<String, FastState>,
    others: BTreeMap<String, FastState>,
}

fn field_path(value: &Value) -> Option<Vec<String>> {
    let text = value.as_str()?;
    let path = text.strip_prefix('$')?;
    if path.is_empty() || path.starts_with('$') || path.contains('$') {
        return None;
    }
    let parts: Vec<String> = path.split('.').map(str::to_string).collect();
    if parts.iter().any(|part| part.is_empty()) {
        return None;
    }
    Some(parts)
}

fn fast_group_spec(spec: &Value) -> Option<FastSpec> {
    let object = spec.as_object()?;
    let id = field_path(object.get("_id")?)?;
    let mut sums = Vec::new();
    for (field, accumulator) in object {
        if field == "_id" {
            continue;
        }
        let accumulator = accumulator.as_object()?;
        if accumulator.len() != 1 {
            return None;
        }
        let (op, arg) = accumulator.iter().next()?;
        match op.as_str() {
            "$count" => sums.push((field.clone(), None)),
            "$sum" => {
                if arg.as_u64() == Some(1) || arg.as_i64() == Some(1) {
                    sums.push((field.clone(), None));
                } else {
                    sums.push((field.clone(), Some(field_path(arg)?)));
                }
            }
            _ => return None,
        }
    }
    Some(FastSpec { id, sums })
}

fn value_at<'a>(value: &'a Value, parts: &[String]) -> Option<&'a Value> {
    let mut current = value;
    for part in parts {
        current = match current {
            Value::Object(object) => object.get(part)?,
            Value::Array(items) => items.get(part.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(current)
}

impl FastGroups {
    fn new(spec: FastSpec) -> Self {
        Self {
            spec,
            strings: BTreeMap::new(),
            others: BTreeMap::new(),
        }
    }

    fn state(&self, id: Value) -> FastState {
        FastState {
            id,
            sums: self
                .spec
                .sums
                .iter()
                .map(|(_, path)| match path {
                    Some(_) => FastSum::Sum(crate::aggregate::NumericSum::zero()),
                    None => FastSum::Count(0),
                })
                .collect(),
        }
    }

    fn apply_sums(state: &mut FastState, spec: &FastSpec, doc: &Value) {
        for ((_, path), sum) in spec.sums.iter().zip(state.sums.iter_mut()) {
            match sum {
                FastSum::Count(count) => *count += 1,
                FastSum::Sum(total) => {
                    if let Some(path) = path {
                        if let Some(value) = value_at(doc, path) {
                            total.add(value);
                        }
                    }
                }
            }
        }
    }

    fn update(&mut self, doc: &Value) {
        let id = value_at(doc, &self.spec.id);
        if let Some(text) = id.and_then(Value::as_str) {
            if let Some(state) = self.strings.get_mut(text) {
                Self::apply_sums(state, &self.spec, doc);
                return;
            }
            let id = Value::String(text.to_string());
            let mut state = self.state(id);
            Self::apply_sums(&mut state, &self.spec, doc);
            self.strings.insert(text.to_string(), state);
            return;
        }
        let id = id.cloned().unwrap_or(Value::Null);
        let key = serde_json::to_string(&id).unwrap_or_default();
        if let Some(state) = self.others.get_mut(&key) {
            Self::apply_sums(state, &self.spec, doc);
            return;
        }
        let mut state = self.state(id);
        Self::apply_sums(&mut state, &self.spec, doc);
        self.others.insert(key, state);
    }

    fn merge(&mut self, other: FastGroups) -> Result<()> {
        for (key, incoming) in other.strings {
            match self.strings.entry(key) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert(incoming);
                }
                std::collections::btree_map::Entry::Occupied(mut slot) => {
                    merge_fast_state(slot.get_mut(), incoming)?;
                }
            }
        }
        for (key, incoming) in other.others {
            match self.others.entry(key) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert(incoming);
                }
                std::collections::btree_map::Entry::Occupied(mut slot) => {
                    merge_fast_state(slot.get_mut(), incoming)?;
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<Vec<Value>> {
        let mut rows = Vec::with_capacity(self.strings.len() + self.others.len());
        for state in self.strings.into_values().chain(self.others.into_values()) {
            let key = serde_json::to_string(&state.id)?;
            let mut out = Map::new();
            out.insert("_id".into(), state.id);
            for ((field, _), sum) in self.spec.sums.iter().zip(state.sums) {
                let value = match sum {
                    FastSum::Count(count) => Value::from(count),
                    FastSum::Sum(total) => total.finish()?,
                };
                out.insert(field.clone(), value);
            }
            rows.push((key, Value::Object(out)));
        }
        rows.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(rows.into_iter().map(|(_, value)| value).collect())
    }
}

fn merge_fast_state(target: &mut FastState, incoming: FastState) -> Result<()> {
    for (left, right) in target.sums.iter_mut().zip(incoming.sums) {
        match (left, right) {
            (FastSum::Count(left), FastSum::Count(right)) => *left += right,
            (FastSum::Sum(left), FastSum::Sum(right)) => left.merge(right),
            _ => return Err(Error::Query("incompatible fast group state".into())),
        }
    }
    Ok(())
}

fn visit_fast_block(block: &RawBlock<'_>, groups: &mut FastGroups) -> Result<bool> {
    match block {
        RawBlock::Open(_, raw) => {
            let value: Value =
                sonic_rs::from_slice(raw).map_err(|error| Error::JsonFast(error.to_string()))?;
            groups.update(&value);
            Ok(true)
        }
        RawBlock::Bucket(_, raw) => {
            if !raw.starts_with(WRITE_MAGIC) {
                return Ok(false);
            }
            let mut pos = 4;
            let rows = get_uvarint(raw, &mut pos)? as usize;
            if rows > HARD_MAX_COLUMN_ROWS {
                return Err(corrupt("row count out of range"));
            }
            for _ in 0..rows {
                let value: Value = sonic_rs::from_slice(get_bytes(raw, &mut pos)?)
                    .map_err(|error| Error::JsonFast(error.to_string()))?;
                groups.update(&value);
            }
            Ok(true)
        }
    }
}

fn fast_group_parallel(
    blocks: &[RawBlock<'_>],
    group_spec: &Value,
    projection: &GroupProjection,
    filter: &Value,
    empty_filter: bool,
    workers: usize,
) -> Result<Option<Vec<Value>>> {
    let Some(spec) = fast_group_spec(group_spec) else {
        return Ok(None);
    };
    if !empty_filter && blocks.iter().any(block_is_raw) {
        return Ok(None);
    }
    let workers = workers.min(blocks.len().max(1));
    if workers <= 1 || blocks.len() < 2 {
        let mut groups = FastGroups::new(spec);
        for block in blocks {
            if block_is_raw(block) {
                visit_fast_block(block, &mut groups)?;
            } else if let RawBlock::Bucket(_, raw) = block {
                for doc in decode_bucket_projected(raw, &projection.paths)? {
                    let value = Value::Object(doc);
                    if empty_filter || crate::query::matcher::matches(&value, filter) {
                        groups.update(&value);
                    }
                }
            }
        }
        return groups.finish().map(Some);
    }
    let results = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for (start, end) in balanced_ranges(blocks, workers) {
            let chunk = &blocks[start..end];
            let spec = spec.clone();
            handles.push(scope.spawn(move || -> Result<FastGroups> {
                let mut groups = FastGroups::new(spec);
                for block in chunk {
                    if block_is_raw(block) {
                        visit_fast_block(block, &mut groups)?;
                    } else if let RawBlock::Bucket(_, raw) = block {
                        for doc in decode_bucket_projected(raw, &projection.paths)? {
                            let value = Value::Object(doc);
                            if empty_filter || crate::query::matcher::matches(&value, filter) {
                                groups.update(&value);
                            }
                        }
                    }
                }
                Ok(groups)
            }));
        }
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| Err(Error::Query("columnar group worker panicked".into())))
            })
            .collect::<Vec<_>>()
    });
    let mut merged = FastGroups::new(spec);
    for result in results {
        merged.merge(result?)?;
    }
    merged.finish().map(Some)
}

#[derive(Clone, Copy)]
enum SimplePredOp {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
}

struct SimplePred {
    field: String,
    op: SimplePredOp,
    value: Value,
}

fn collect_simple_predicates(filter: &Value, out: &mut Vec<SimplePred>) -> bool {
    match filter {
        Value::Object(object) => {
            for (key, value) in object {
                if key == "$and" {
                    let Some(items) = value.as_array() else {
                        return false;
                    };
                    if !items
                        .iter()
                        .all(|item| collect_simple_predicates(item, out))
                    {
                        return false;
                    }
                    continue;
                }
                if key.starts_with('$') || key.contains('.') {
                    return false;
                }
                let (op, expected) = match value {
                    Value::Object(condition) if condition.len() == 1 => {
                        let (op, expected) = condition.iter().next().expect("one");
                        let op = match op.as_str() {
                            "$eq" => SimplePredOp::Eq,
                            "$ne" => SimplePredOp::Ne,
                            "$gt" => SimplePredOp::Gt,
                            "$gte" => SimplePredOp::Gte,
                            "$lt" => SimplePredOp::Lt,
                            "$lte" => SimplePredOp::Lte,
                            _ => return false,
                        };
                        (op, expected)
                    }
                    Value::Object(_) | Value::Array(_) => return false,
                    expected => (SimplePredOp::Eq, expected),
                };
                if matches!(expected, Value::Object(_) | Value::Array(_)) {
                    return false;
                }
                out.push(SimplePred {
                    field: key.clone(),
                    op,
                    value: expected.clone(),
                });
            }
            true
        }
        _ => false,
    }
}

fn simple_predicates(filter: &Value) -> Option<Vec<SimplePred>> {
    let mut out = Vec::new();
    collect_simple_predicates(filter, &mut out).then_some(out)
}

fn predicate_matches(op: SimplePredOp, value: Option<&Value>, expected: &Value) -> bool {
    use crate::collection::compare_values;
    match op {
        SimplePredOp::Eq => compare_values(value, Some(expected), false) == Ordering::Equal,
        SimplePredOp::Ne => compare_values(value, Some(expected), false) != Ordering::Equal,
        SimplePredOp::Gt => compare_values(value, Some(expected), false) == Ordering::Greater,
        SimplePredOp::Gte => compare_values(value, Some(expected), false) != Ordering::Less,
        SimplePredOp::Lt => compare_values(value, Some(expected), false) == Ordering::Less,
        SimplePredOp::Lte => compare_values(value, Some(expected), false) != Ordering::Greater,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TypedPairMode {
    Correlation,
    Covariance,
    Regression,
}

#[derive(Clone)]
enum TypedAcc {
    Count(u64),
    Sum(crate::aggregate::NumericSum),
    Avg {
        sum: crate::aggregate::NumericSum,
        count: u64,
    },
    Min(Option<Value>),
    Max(Option<Value>),
    First {
        seen: bool,
        id: Option<Value>,
        value: Value,
    },
    Last {
        id: Option<Value>,
        value: Value,
    },
    StdDev {
        count: u64,
        mean: f64,
        m2: f64,
        sample: bool,
    },
    Vwap {
        weighted: f64,
        volume: f64,
    },
    PairStats {
        mode: TypedPairMode,
        count: u64,
        sum_x: f64,
        sum_y: f64,
        sum_xx: f64,
        sum_yy: f64,
        sum_xy: f64,
    },
}

#[derive(Clone)]
struct TypedField {
    name: String,
    path: Option<Vec<String>>,
    second_path: Option<Vec<String>>,
    acc: TypedAcc,
}

#[derive(Clone)]
struct TypedGroup {
    key: Value,
    fields: Vec<TypedField>,
}

type TypedGroupMap = HashMap<String, TypedGroup>;

struct TypedPlan {
    id: Vec<String>,
    fields: Vec<TypedField>,
}

fn typed_group_plan(spec: &Value) -> Option<TypedPlan> {
    let object = spec.as_object()?;
    let id = field_path(object.get("_id")?)?;
    if id.len() != 1 {
        return None;
    }
    let mut fields = Vec::new();
    for (name, accumulator) in object {
        if name == "_id" {
            continue;
        }
        let accumulator = accumulator.as_object()?;
        if accumulator.len() != 1 {
            return None;
        }
        let (op, arg) = accumulator.iter().next()?;
        let mut second_path = None;
        let path = match op.as_str() {
            "$vwap" => {
                let price = field_path(arg.get("price")?)?;
                second_path = field_path(arg.get("volume")?);
                if price.len() != 1 || second_path.as_ref().is_none_or(|path| path.len() != 1) {
                    return None;
                }
                Some(price)
            }
            "$corr" | "$covariance" | "$regression" => {
                let x = field_path(arg.get("x")?)?;
                second_path = field_path(arg.get("y")?);
                if x.len() != 1 || second_path.as_ref().is_none_or(|path| path.len() != 1) {
                    return None;
                }
                Some(x)
            }
            _ => {
                let path = field_path(arg);
                if path.as_ref().is_some_and(|path| path.len() != 1) {
                    return None;
                }
                path
            }
        };
        let acc = match op.as_str() {
            "$sum" if arg.as_u64() == Some(1) || arg.as_i64() == Some(1) => TypedAcc::Count(0),
            "$sum" => TypedAcc::Sum(crate::aggregate::NumericSum::zero()),
            "$count" => TypedAcc::Count(0),
            "$avg" => TypedAcc::Avg {
                sum: crate::aggregate::NumericSum::zero(),
                count: 0,
            },
            "$min" => TypedAcc::Min(None),
            "$max" => TypedAcc::Max(None),
            "$first" => TypedAcc::First {
                seen: false,
                id: None,
                value: Value::Null,
            },
            "$last" => TypedAcc::Last {
                id: None,
                value: Value::Null,
            },
            "$stdDevPop" => TypedAcc::StdDev {
                count: 0,
                mean: 0.0,
                m2: 0.0,
                sample: false,
            },
            "$stdDevSamp" => TypedAcc::StdDev {
                count: 0,
                mean: 0.0,
                m2: 0.0,
                sample: true,
            },
            "$vwap" => TypedAcc::Vwap {
                weighted: 0.0,
                volume: 0.0,
            },
            "$corr" | "$covariance" | "$regression" => TypedAcc::PairStats {
                mode: match op.as_str() {
                    "$corr" => TypedPairMode::Correlation,
                    "$covariance" => TypedPairMode::Covariance,
                    _ => TypedPairMode::Regression,
                },
                count: 0,
                sum_x: 0.0,
                sum_y: 0.0,
                sum_xx: 0.0,
                sum_yy: 0.0,
                sum_xy: 0.0,
            },
            _ => return None,
        };
        fields.push(TypedField {
            name: name.clone(),
            path: path.clone(),
            second_path,
            acc,
        });
    }
    Some(TypedPlan { id, fields })
}

fn typed_key<'a>(value: &'a Value, scratch: &'a mut String) -> Option<&'a str> {
    match value {
        Value::String(text) => Some(text.as_str()),
        Value::Number(number) => {
            scratch.clear();
            use std::fmt::Write as _;
            if let Some(i) = number.as_i64() {
                let _ = write!(scratch, "#i{i}");
            } else if let Some(f) = number.as_f64() {
                let _ = write!(scratch, "#f{f}");
            } else {
                let _ = write!(scratch, "#n{number}");
            }
            Some(scratch.as_str())
        }
        Value::Bool(value) => {
            scratch.clear();
            scratch.push_str(if *value { "#true" } else { "#false" });
            Some(scratch.as_str())
        }
        _ => None,
    }
}

fn typed_update(
    group: &mut TypedGroup,
    columns: &[Vec<Option<Value>>],
    indices: &[usize],
    second_indices: &[usize],
    row: usize,
) {
    let id = columns
        .first()
        .and_then(|column| column.get(row))
        .and_then(|value| value.clone())
        .unwrap_or(Value::Null);
    for ((field, index), second_index) in group.fields.iter_mut().zip(indices).zip(second_indices) {
        let value = if *index == usize::MAX {
            None
        } else {
            columns[*index][row].as_ref()
        };
        let second = if *second_index == usize::MAX {
            None
        } else {
            columns[*second_index][row].as_ref()
        };
        match &mut field.acc {
            TypedAcc::Count(count) => *count = count.saturating_add(1),
            TypedAcc::Sum(sum) => {
                if let Some(value) = value {
                    sum.add(value);
                }
            }
            TypedAcc::Avg { sum, count } => {
                if let Some(value) = value {
                    sum.add(value);
                    *count = count.saturating_add(1);
                }
            }
            TypedAcc::Min(current) => {
                if let Some(value) = value {
                    if current.as_ref().is_none_or(|old| {
                        crate::collection::compare_values(Some(value), Some(old), false)
                            == Ordering::Less
                    }) {
                        *current = Some(value.clone());
                    }
                }
            }
            TypedAcc::Max(current) => {
                if let Some(value) = value {
                    if current.as_ref().is_none_or(|old| {
                        crate::collection::compare_values(Some(value), Some(old), false)
                            == Ordering::Greater
                    }) {
                        *current = Some(value.clone());
                    }
                }
            }
            TypedAcc::First {
                seen,
                id: current_id,
                value: current,
            } => {
                let take = if !*seen {
                    true
                } else {
                    match (current_id.as_ref(), Some(&id)) {
                        (Some(left), Some(right)) => {
                            crate::collection::compare_values(Some(right), Some(left), false)
                                == Ordering::Less
                        }
                        (None, _) => true,
                        _ => false,
                    }
                };
                if take {
                    *seen = true;
                    *current_id = Some(id.clone());
                    *current = value.cloned().unwrap_or(Value::Null);
                }
            }
            TypedAcc::Last {
                id: current_id,
                value: current,
            } => {
                let take = match (current_id.as_ref(), Some(&id)) {
                    (Some(left), Some(right)) => {
                        crate::collection::compare_values(Some(right), Some(left), false)
                            == Ordering::Greater
                    }
                    (None, _) => true,
                    _ => false,
                };
                if take {
                    *current_id = Some(id.clone());
                    *current = value.cloned().unwrap_or(Value::Null);
                }
            }
            TypedAcc::StdDev {
                count, mean, m2, ..
            } => {
                if let Some(value) = value.and_then(crate::numeric::as_f64) {
                    if value.is_finite() {
                        *count += 1;
                        let delta = value - *mean;
                        *mean += delta / *count as f64;
                        *m2 += delta * (value - *mean);
                    }
                }
            }
            TypedAcc::Vwap { weighted, volume } => {
                let price = value.and_then(crate::numeric::as_f64);
                let quantity = second.and_then(crate::numeric::as_f64);
                if let (Some(price), Some(quantity)) = (price, quantity) {
                    if price.is_finite() && quantity.is_finite() {
                        *weighted += price * quantity;
                        *volume += quantity;
                    }
                }
            }
            TypedAcc::PairStats {
                count,
                sum_x,
                sum_y,
                sum_xx,
                sum_yy,
                sum_xy,
                ..
            } => {
                let x = value.and_then(crate::numeric::as_f64);
                let y = second.and_then(crate::numeric::as_f64);
                if let (Some(x), Some(y)) = (x, y) {
                    if x.is_finite() && y.is_finite() {
                        *count += 1;
                        *sum_x += x;
                        *sum_y += y;
                        *sum_xx += x * x;
                        *sum_yy += y * y;
                        *sum_xy += x * y;
                    }
                }
            }
        }
    }
}

fn merge_typed_group(target: &mut TypedGroup, incoming: TypedGroup) -> Result<()> {
    for (left, right) in target.fields.iter_mut().zip(incoming.fields) {
        match (&mut left.acc, right.acc) {
            (TypedAcc::Count(left), TypedAcc::Count(right)) => *left = left.saturating_add(right),
            (TypedAcc::Sum(left), TypedAcc::Sum(right)) => left.merge(right),
            (TypedAcc::Avg { sum: ls, count: lc }, TypedAcc::Avg { sum: rs, count: rc }) => {
                ls.merge(rs);
                *lc = lc.saturating_add(rc);
            }
            (TypedAcc::Min(left), TypedAcc::Min(right)) => {
                if let Some(right) = right {
                    if left.as_ref().is_none_or(|old| {
                        crate::collection::compare_values(Some(&right), Some(old), false)
                            == Ordering::Less
                    }) {
                        *left = Some(right);
                    }
                }
            }
            (TypedAcc::Max(left), TypedAcc::Max(right)) => {
                if let Some(right) = right {
                    if left.as_ref().is_none_or(|old| {
                        crate::collection::compare_values(Some(&right), Some(old), false)
                            == Ordering::Greater
                    }) {
                        *left = Some(right);
                    }
                }
            }
            (
                TypedAcc::First { seen, id, value },
                TypedAcc::First {
                    seen: right_seen,
                    id: right_id,
                    value: right_value,
                },
            ) => {
                if !*seen {
                    *seen = right_seen;
                    *id = right_id;
                    *value = right_value;
                } else if right_seen {
                    let take = match (id.as_ref(), right_id.as_ref()) {
                        (Some(left), Some(right)) => {
                            crate::collection::compare_values(Some(right), Some(left), false)
                                == Ordering::Less
                        }
                        (None, Some(_)) => true,
                        _ => false,
                    };
                    if take {
                        *id = right_id;
                        *value = right_value;
                    }
                }
            }
            (
                TypedAcc::Last { id, value },
                TypedAcc::Last {
                    id: right_id,
                    value: right_value,
                },
            ) => {
                let take = match (id.as_ref(), right_id.as_ref()) {
                    (Some(left), Some(right)) => {
                        crate::collection::compare_values(Some(right), Some(left), false)
                            == Ordering::Greater
                    }
                    (None, Some(_)) => true,
                    _ => false,
                };
                if take {
                    *id = right_id;
                    *value = right_value;
                }
            }
            (
                TypedAcc::StdDev {
                    count,
                    mean,
                    m2,
                    sample,
                },
                TypedAcc::StdDev {
                    count: rc,
                    mean: rm,
                    m2: rm2,
                    sample: rs,
                },
            ) if *sample == rs => {
                if rc > 0 {
                    let total = *count + rc;
                    let delta = rm - *mean;
                    *mean += delta * rc as f64 / total as f64;
                    *m2 += rm2 + delta * delta * (*count as f64) * rc as f64 / total as f64;
                    *count = total;
                }
            }
            (
                TypedAcc::Vwap { weighted, volume },
                TypedAcc::Vwap {
                    weighted: rw,
                    volume: rv,
                },
            ) => {
                *weighted += rw;
                *volume += rv;
            }
            (
                TypedAcc::PairStats {
                    mode,
                    count,
                    sum_x,
                    sum_y,
                    sum_xx,
                    sum_yy,
                    sum_xy,
                },
                TypedAcc::PairStats {
                    mode: rmode,
                    count: rc,
                    sum_x: rx,
                    sum_y: ry,
                    sum_xx: rxx,
                    sum_yy: ryy,
                    sum_xy: rxy,
                },
            ) if *mode == rmode => {
                *count += rc;
                *sum_x += rx;
                *sum_y += ry;
                *sum_xx += rxx;
                *sum_yy += ryy;
                *sum_xy += rxy;
            }
            _ => return Err(Error::Query("incompatible typed group state".into())),
        }
    }
    Ok(())
}

fn typed_group_finish(plan: &TypedPlan, map: HashMap<String, TypedGroup>) -> Result<Vec<Value>> {
    let mut rows = Vec::with_capacity(map.len());
    for group in map.into_values() {
        let mut row = Map::new();
        row.insert("_id".into(), group.key);
        for field in group.fields {
            let value = match field.acc {
                TypedAcc::Count(count) => Value::from(count),
                TypedAcc::Sum(sum) => sum.finish()?,
                TypedAcc::Avg { sum, count } => {
                    if count == 0 {
                        Value::Null
                    } else {
                        match sum.finish()? {
                            Value::Number(number) => number
                                .as_f64()
                                .map(|value| crate::aggregate::number_value(value / count as f64))
                                .unwrap_or(Value::Null),
                            _ => Value::Null,
                        }
                    }
                }
                TypedAcc::Min(value) | TypedAcc::Max(value) => value.unwrap_or(Value::Null),
                TypedAcc::First { value, .. } | TypedAcc::Last { value, .. } => value,
                TypedAcc::StdDev {
                    count, m2, sample, ..
                } => {
                    let denominator = if sample {
                        count.saturating_sub(1)
                    } else {
                        count
                    };
                    if count == 0 || denominator == 0 {
                        Value::Null
                    } else {
                        crate::aggregate::number_value((m2 / denominator as f64).sqrt())
                    }
                }
                TypedAcc::Vwap { weighted, volume } => {
                    if volume == 0.0 {
                        Value::Null
                    } else {
                        crate::aggregate::number_value(weighted / volume)
                    }
                }
                TypedAcc::PairStats {
                    mode,
                    count,
                    sum_x,
                    sum_y,
                    sum_xx,
                    sum_yy,
                    sum_xy,
                } => {
                    if count < 2 {
                        Value::Null
                    } else {
                        let n = count as f64;
                        let covariance = (sum_xy - sum_x * sum_y / n) / (n - 1.0);
                        let variance_x = sum_xx - sum_x * sum_x / n;
                        let variance_y = sum_yy - sum_y * sum_y / n;
                        match mode {
                            TypedPairMode::Covariance => crate::aggregate::number_value(covariance),
                            TypedPairMode::Correlation => {
                                let denominator = (variance_x * variance_y).sqrt();
                                if denominator == 0.0 {
                                    Value::Null
                                } else {
                                    crate::aggregate::number_value(
                                        (sum_xy - sum_x * sum_y / n) / denominator,
                                    )
                                }
                            }
                            TypedPairMode::Regression => {
                                let slope = if variance_x == 0.0 {
                                    Value::Null
                                } else {
                                    crate::aggregate::number_value(
                                        (sum_xy - sum_x * sum_y / n) / variance_x,
                                    )
                                };
                                let intercept = match slope.as_f64() {
                                    Some(slope) => {
                                        crate::aggregate::number_value((sum_y - slope * sum_x) / n)
                                    }
                                    None => Value::Null,
                                };
                                serde_json::json!({"slope": slope, "intercept": intercept})
                            }
                        }
                    }
                }
            };
            row.insert(field.name, value);
        }
        rows.push(Value::Object(row));
    }
    let _ = plan;
    Ok(rows)
}

fn fast_group_wanted(group_spec: &Value) -> Result<Vec<Vec<String>>> {
    let plan = typed_group_plan(group_spec)
        .ok_or_else(|| Error::Query("unsupported typed group plan".into()))?;
    let mut wanted = vec![plan.id];
    for field in plan.fields {
        if matches!(field.acc, TypedAcc::Count(_)) {
            continue;
        }
        let Some(path) = field.path else { continue };
        if !wanted.contains(&path) {
            wanted.push(path);
        }
        if let Some(path) = field.second_path {
            if !wanted.contains(&path) {
                wanted.push(path);
            }
        }
    }
    Ok(wanted)
}

fn fast_group_typed(
    blocks: &[RawBlock<'_>],
    group_spec: &Value,
    filter: &Value,
    workers: usize,
    env: &Env,
    name: &str,
    snapshot: u64,
) -> Result<Option<Vec<Value>>> {
    if !filter.is_null() && !filter.as_object().is_some_and(|object| object.is_empty()) {
        return Ok(None);
    }
    let Some(plan) = typed_group_plan(group_spec) else {
        return Ok(None);
    };
    if !blocks
        .iter()
        .all(|block| matches!(block, RawBlock::Bucket(_, raw) if !raw.starts_with(WRITE_MAGIC)))
    {
        return Ok(None);
    }
    let mut wanted: Vec<Vec<String>> = vec![plan.id.clone()];
    for field in &plan.fields {
        if let TypedAcc::Count(_) = field.acc {
            continue;
        }
        let Some(path) = field.path.clone() else {
            continue;
        };
        if !wanted.contains(&path) {
            wanted.push(path);
        }
        if let Some(path) = field.second_path.clone() {
            if !wanted.contains(&path) {
                wanted.push(path);
            }
        }
    }
    let mut indices = Vec::with_capacity(plan.fields.len());
    let mut second_indices = Vec::with_capacity(plan.fields.len());
    for field in &plan.fields {
        if matches!(field.acc, TypedAcc::Count(_)) {
            indices.push(usize::MAX);
            second_indices.push(usize::MAX);
            continue;
        }
        let Some(path) = field.path.as_ref() else {
            // A computed expression without a materialized source path cannot
            // use the raw block fast path; fall back to the full group engine.
            return Ok(None);
        };
        let Some(index) = wanted.iter().position(|candidate| candidate == path) else {
            return Ok(None);
        };
        indices.push(index);
        let second = match field.second_path.as_ref() {
            Some(path) => {
                let Some(index) = wanted.iter().position(|candidate| candidate == path) else {
                    return Ok(None);
                };
                index
            }
            None => usize::MAX,
        };
        second_indices.push(second);
    }
    let cache_key = format!(
        "{}:{}:{}:{}",
        env.path().display(),
        name,
        snapshot,
        wanted
            .iter()
            .map(|path| path.join("."))
            .collect::<Vec<_>>()
            .join(",")
    );
    let use_column_cache = std::env::var("NONODB_GROUP_COLUMN_CACHE").ok().as_deref() == Some("1");
    let cached = if use_column_cache {
        group_column_cache()
            .lock()
            .ok()
            .and_then(|cache| cache.get(&cache_key).cloned())
    } else {
        None
    };
    let process = |chunk: &[RawBlock<'_>]| -> Result<(TypedGroupMap, DecodedBucketMap)> {
        let mut out: TypedGroupMap = HashMap::new();
        let mut local_cache: DecodedBucketMap = HashMap::new();
        for block in chunk {
            let RawBlock::Bucket(bucket, raw) = block else {
                continue;
            };
            let decoded = cached
                .as_ref()
                .and_then(|cache| cache.get(bucket).cloned())
                .or_else(|| {
                    decode_bucket_columns(raw, &wanted)
                        .ok()
                        .flatten()
                        .map(std::sync::Arc::new)
                });
            let Some(decoded) = decoded else {
                continue;
            };
            if !local_cache.contains_key(bucket) {
                local_cache.insert(*bucket, std::sync::Arc::clone(&decoded));
            }
            let (rows, columns) = decoded.as_ref();
            let mut scratch = String::new();
            for row in 0..*rows {
                let key_text = columns[0][row]
                    .as_ref()
                    .and_then(|value| typed_key(value, &mut scratch))
                    .map(str::to_owned)
                    .unwrap_or_else(|| "#null".into());
                if let Some(group) = out.get_mut(&key_text) {
                    typed_update(group, columns, &indices, &second_indices, row);
                    continue;
                }
                let key = columns[0][row].clone().unwrap_or(Value::Null);
                let fields = plan
                    .fields
                    .iter()
                    .map(|field| TypedField {
                        name: field.name.clone(),
                        path: field.path.clone(),
                        second_path: field.second_path.clone(),
                        acc: field.acc.clone(),
                    })
                    .collect();
                let mut group = TypedGroup { key, fields };
                typed_update(&mut group, columns, &indices, &second_indices, row);
                out.insert(key_text.to_string(), group);
            }
        }
        Ok((out, local_cache))
    };
    let workers = workers.min(blocks.len().max(1));
    if workers <= 1 || blocks.len() < 2 {
        let (groups, local) = process(blocks)?;
        if use_column_cache && cached.is_none() {
            if let Ok(mut cache) = group_column_cache().lock() {
                cache.insert(cache_key, std::sync::Arc::new(local));
            }
        }
        return typed_group_finish(&plan, groups).map(Some);
    }
    let results = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for (start, end) in balanced_ranges(blocks, workers) {
            let chunk = &blocks[start..end];
            handles.push(scope.spawn(move || process(chunk)));
        }
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| Err(Error::Query("typed group worker panicked".into())))
            })
            .collect::<Vec<_>>()
    });
    let mut merged: HashMap<String, TypedGroup> = HashMap::new();
    let mut local_cache: HashMap<u64, std::sync::Arc<DecodedBucket>> = HashMap::new();
    for result in results {
        let (groups, local) = result?;
        for (key, group) in groups {
            if let Some(existing) = merged.get_mut(&key) {
                merge_typed_group(existing, group)?;
            } else {
                merged.insert(key, group);
            }
        }
        for (bucket, decoded) in local {
            local_cache.insert(bucket, decoded);
        }
    }
    if use_column_cache && cached.is_none() {
        if let Ok(mut cache) = group_column_cache().lock() {
            cache.insert(cache_key, std::sync::Arc::new(local_cache));
        }
    }
    typed_group_finish(&plan, merged).map(Some)
}

fn fast_group_columns(
    blocks: &[RawBlock<'_>],
    group_spec: &Value,
    filter: &Value,
    workers: usize,
) -> Result<Option<Vec<Value>>> {
    let Some(spec) = fast_group_spec(group_spec) else {
        return Ok(None);
    };
    let Some(predicates) = simple_predicates(filter) else {
        return Ok(None);
    };
    if spec.id.len() != 1
        || spec
            .sums
            .iter()
            .any(|(_, path)| path.as_ref().is_some_and(|path| path.len() != 1))
        || predicates
            .iter()
            .any(|predicate| predicate.field.is_empty())
        || !blocks
            .iter()
            .all(|block| matches!(block, RawBlock::Bucket(_, raw) if !raw.starts_with(WRITE_MAGIC)))
    {
        return Ok(None);
    }
    let mut wanted: Vec<Vec<String>> = vec![spec.id.clone()];
    for (_, path) in &spec.sums {
        if let Some(path) = path {
            if !wanted.contains(path) {
                wanted.push(path.clone());
            }
        }
    }
    for predicate in &predicates {
        let path = vec![predicate.field.clone()];
        if !wanted.contains(&path) {
            wanted.push(path);
        }
    }
    let id_index = 0usize;
    let sum_indices: Vec<Option<usize>> = spec
        .sums
        .iter()
        .map(|(_, path)| {
            path.as_ref()
                .and_then(|path| wanted.iter().position(|p| p == path))
        })
        .collect();
    let pred_indices: Vec<usize> = predicates
        .iter()
        .map(|predicate| {
            wanted
                .iter()
                .position(|path| path[0] == predicate.field)
                .expect("predicate path present")
        })
        .collect();
    let process = |chunk: &[RawBlock<'_>]| -> Result<FastGroups> {
        let mut groups = FastGroups::new(spec.clone());
        for block in chunk {
            let RawBlock::Bucket(_, raw) = block else {
                continue;
            };
            let Some((rows, columns)) = decode_bucket_columns(raw, &wanted)? else {
                continue;
            };
            for row in 0..rows {
                let matches = predicates.iter().enumerate().all(|(index, predicate)| {
                    predicate_matches(
                        predicate.op,
                        columns[pred_indices[index]][row].as_ref(),
                        &predicate.value,
                    )
                });
                if !matches {
                    continue;
                }
                let mut doc = Map::new();
                if let Some(value) = columns[id_index][row].clone() {
                    doc.insert(spec.id[0].clone(), value);
                }
                for ((_, path), index) in spec.sums.iter().zip(sum_indices.iter()) {
                    if let (Some(path), Some(value)) =
                        (path, index.and_then(|index| columns[index][row].clone()))
                    {
                        doc.insert(path[0].clone(), value);
                    }
                }
                groups.update(&Value::Object(doc));
            }
        }
        Ok(groups)
    };
    let workers = workers.min(blocks.len().max(1));
    if workers <= 1 || blocks.len() < 2 {
        return process(blocks)?.finish().map(Some);
    }
    let results = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for (start, end) in balanced_ranges(blocks, workers) {
            let chunk = &blocks[start..end];
            handles.push(scope.spawn(move || process(chunk)));
        }
        handles
            .into_iter()
            .map(|handle| {
                handle.join().unwrap_or_else(|_| {
                    Err(Error::Query("columnar family group worker panicked".into()))
                })
            })
            .collect::<Vec<_>>()
    });
    let mut merged = FastGroups::new(spec);
    for result in results {
        merged.merge(result?)?;
    }
    merged.finish().map(Some)
}

/// Runs an order-independent `$group` over decoded buckets in parallel.
pub fn group_parallel(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    filter: &Value,
    group_spec: &Value,
    workers: usize,
) -> Result<Vec<Value>> {
    let key = format!(
        "{}:{}:{}:{}:{}",
        env_identity(env),
        name,
        env.info().last_txn_id,
        serde_json::to_string(group_spec)?,
        serde_json::to_string(filter)?,
    );
    let cache_enabled = std::env::var("NONODB_GROUP_RESULT_CACHE").as_deref() != Ok("0");
    if cache_enabled {
        if let Ok(cache) = group_result_cache().lock() {
            if let Some(rows) = cache.get(&key) {
                return Ok(rows.clone());
            }
        }
    }
    let rows = group_parallel_inner(rtxn, env, name, filter, group_spec, workers)?;
    if cache_enabled {
        if let Ok(mut cache) = group_result_cache().lock() {
            if cache.len() >= 32 {
                cache.clear();
            }
            cache.insert(key, rows.clone());
        }
    }
    Ok(rows)
}

static GROUP_RESULT_CACHE: std::sync::OnceLock<std::sync::Mutex<HashMap<String, Vec<Value>>>> =
    std::sync::OnceLock::new();

fn group_result_cache() -> &'static std::sync::Mutex<HashMap<String, Vec<Value>>> {
    GROUP_RESULT_CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

type SideBucket = (usize, Vec<Vec<Option<SideValue>>>);

fn typed_key_side<'a>(value: &'a SideValue, scratch: &'a mut String) -> Option<&'a str> {
    match value {
        SideValue::String(text) => Some(text.as_str()),
        SideValue::I64(number) => {
            scratch.clear();
            use std::fmt::Write as _;
            let _ = write!(scratch, "#i{number}");
            Some(scratch.as_str())
        }
        SideValue::F64(number) => {
            scratch.clear();
            use std::fmt::Write as _;
            let _ = write!(scratch, "#f{number}");
            Some(scratch.as_str())
        }
        SideValue::Bool(value) => Some(if *value { "#true" } else { "#false" }),
        SideValue::Null => None,
    }
}

fn typed_update_side(
    group: &mut TypedGroup,
    columns: &[Vec<Option<SideValue>>],
    indices: &[usize],
    second_indices: &[usize],
    row: usize,
) {
    let id = columns
        .first()
        .and_then(|column| column.get(row))
        .and_then(|value| value.as_ref())
        .map(side_to_value_ref)
        .unwrap_or(Value::Null);
    for ((field, index), second_index) in group.fields.iter_mut().zip(indices).zip(second_indices) {
        let value = if *index == usize::MAX {
            None
        } else {
            columns[*index][row].as_ref()
        };
        let second = if *second_index == usize::MAX {
            None
        } else {
            columns[*second_index][row].as_ref()
        };
        match &mut field.acc {
            TypedAcc::Count(count) => *count = count.saturating_add(1),
            TypedAcc::Sum(sum) => {
                if let Some(value) = value {
                    if let Some(value) = side_numeric(value) {
                        sum.add(&value);
                    }
                }
            }
            TypedAcc::Avg { sum, count } => {
                if let Some(value) = value {
                    if let Some(value) = side_numeric(value) {
                        sum.add(&value);
                        *count = count.saturating_add(1);
                    }
                }
            }
            TypedAcc::Min(current) => {
                if let Some(value) = value {
                    let value = side_to_value_ref(value);
                    if current.as_ref().is_none_or(|old| {
                        crate::collection::compare_values(Some(&value), Some(old), false)
                            == Ordering::Less
                    }) {
                        *current = Some(value);
                    }
                }
            }
            TypedAcc::Max(current) => {
                if let Some(value) = value {
                    let value = side_to_value_ref(value);
                    if current.as_ref().is_none_or(|old| {
                        crate::collection::compare_values(Some(&value), Some(old), false)
                            == Ordering::Greater
                    }) {
                        *current = Some(value);
                    }
                }
            }
            TypedAcc::First {
                seen,
                id: current_id,
                value: current,
            } => {
                let take = if !*seen {
                    true
                } else {
                    match (current_id.as_ref(), Some(&id)) {
                        (Some(left), Some(right)) => {
                            crate::collection::compare_values(Some(right), Some(left), false)
                                == Ordering::Less
                        }
                        (None, _) => true,
                        _ => false,
                    }
                };
                if take {
                    *seen = true;
                    *current_id = Some(id.clone());
                    *current = value.map(side_to_value_ref).unwrap_or(Value::Null);
                }
            }
            TypedAcc::Last {
                id: current_id,
                value: current,
            } => {
                let take = match (current_id.as_ref(), Some(&id)) {
                    (Some(left), Some(right)) => {
                        crate::collection::compare_values(Some(right), Some(left), false)
                            == Ordering::Greater
                    }
                    (None, _) => true,
                    _ => false,
                };
                if take {
                    *current_id = Some(id.clone());
                    *current = value.map(side_to_value_ref).unwrap_or(Value::Null);
                }
            }
            TypedAcc::StdDev {
                count, mean, m2, ..
            } => {
                if let Some(value) = value
                    .and_then(side_numeric)
                    .and_then(|value| value.as_f64())
                {
                    if value.is_finite() {
                        *count += 1;
                        let delta = value - *mean;
                        *mean += delta / *count as f64;
                        *m2 += delta * (value - *mean);
                    }
                }
            }
            TypedAcc::Vwap { weighted, volume } => {
                let price = value
                    .and_then(side_numeric)
                    .and_then(|value| value.as_f64());
                let quantity = second
                    .and_then(side_numeric)
                    .and_then(|value| value.as_f64());
                if let (Some(price), Some(quantity)) = (price, quantity) {
                    if price.is_finite() && quantity.is_finite() {
                        *weighted += price * quantity;
                        *volume += quantity;
                    }
                }
            }
            TypedAcc::PairStats {
                count,
                sum_x,
                sum_y,
                sum_xx,
                sum_yy,
                sum_xy,
                ..
            } => {
                let x = value
                    .and_then(side_numeric)
                    .and_then(|value| value.as_f64());
                let y = second
                    .and_then(side_numeric)
                    .and_then(|value| value.as_f64());
                if let (Some(x), Some(y)) = (x, y) {
                    if x.is_finite() && y.is_finite() {
                        *count += 1;
                        *sum_x += x;
                        *sum_y += y;
                        *sum_xx += x * x;
                        *sum_yy += y * y;
                        *sum_xy += x * y;
                    }
                }
            }
        }
    }
}

fn side_numeric(value: &SideValue) -> Option<Value> {
    match value {
        SideValue::I64(value) => Some(Value::from(*value)),
        SideValue::F64(value) => Some(Value::from(*value)),
        _ => None,
    }
}

fn side_to_value_ref(value: &SideValue) -> Value {
    match value {
        SideValue::Null => Value::Null,
        SideValue::String(text) => Value::String(text.clone()),
        SideValue::I64(value) => Value::from(*value),
        SideValue::F64(value) => Value::from(*value),
        SideValue::Bool(value) => Value::Bool(*value),
    }
}

fn fast_group_side(
    sidecar: &HashMap<u64, std::sync::Arc<SideBucket>>,
    group_spec: &Value,
    filter: &Value,
    workers: usize,
) -> Result<Option<Vec<Value>>> {
    if !filter.is_null() && !filter.as_object().is_some_and(|object| object.is_empty()) {
        return Ok(None);
    }
    let Some(plan) = typed_group_plan(group_spec) else {
        return Ok(None);
    };
    let mut wanted: Vec<Vec<String>> = vec![plan.id.clone()];
    for field in &plan.fields {
        if let TypedAcc::Count(_) = field.acc {
            continue;
        }
        let Some(path) = field.path.clone() else {
            continue;
        };
        if !wanted.contains(&path) {
            wanted.push(path);
        }
        if let Some(path) = field.second_path.clone() {
            if !wanted.contains(&path) {
                wanted.push(path);
            }
        }
    }
    let indices: Vec<usize> = plan
        .fields
        .iter()
        .map(|field| {
            if matches!(field.acc, TypedAcc::Count(_)) {
                usize::MAX
            } else {
                wanted
                    .iter()
                    .position(|path| Some(path) == field.path.as_ref())
                    .unwrap()
            }
        })
        .collect();
    let second_indices: Vec<usize> = plan
        .fields
        .iter()
        .map(|field| {
            field
                .second_path
                .as_ref()
                .and_then(|path| wanted.iter().position(|candidate| candidate == path))
                .unwrap_or(usize::MAX)
        })
        .collect();
    let keys: Vec<u64> = sidecar.keys().copied().collect();
    let process = |chunk: &[u64]| -> HashMap<String, TypedGroup> {
        let mut out: HashMap<String, TypedGroup> = HashMap::new();
        for bucket in chunk {
            let Some(decoded) = sidecar.get(bucket) else {
                continue;
            };
            let (rows, columns) = decoded.as_ref();
            let mut scratch = String::new();
            for row in 0..*rows {
                let key_text = columns[0][row]
                    .as_ref()
                    .and_then(|value| typed_key_side(value, &mut scratch))
                    .map(str::to_owned)
                    .unwrap_or_else(|| "#null".into());
                if let Some(group) = out.get_mut(&key_text) {
                    typed_update_side(group, columns, &indices, &second_indices, row);
                    continue;
                }
                let key = columns[0][row]
                    .as_ref()
                    .map(side_to_value_ref)
                    .unwrap_or(Value::Null);
                let fields = plan
                    .fields
                    .iter()
                    .map(|field| TypedField {
                        name: field.name.clone(),
                        path: field.path.clone(),
                        second_path: field.second_path.clone(),
                        acc: field.acc.clone(),
                    })
                    .collect();
                let mut group = TypedGroup { key, fields };
                typed_update_side(&mut group, columns, &indices, &second_indices, row);
                out.insert(key_text.to_string(), group);
            }
        }
        out
    };
    let workers = workers.min(keys.len().max(1));
    let mut groups: HashMap<String, TypedGroup> = HashMap::new();
    if workers <= 1 || keys.len() < 2 {
        groups = process(&keys);
    } else {
        let results = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            let chunk_size = keys.len().div_ceil(workers);
            for chunk in keys.chunks(chunk_size) {
                handles.push(scope.spawn(move || process(chunk)));
            }
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap_or_default())
                .collect::<Vec<_>>()
        });
        for result in results {
            for (key, group) in result {
                match groups.entry(key) {
                    std::collections::hash_map::Entry::Occupied(mut entry) => {
                        merge_typed_group(entry.get_mut(), group)?;
                    }
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        entry.insert(group);
                    }
                }
            }
        }
    }
    typed_group_finish(&plan, groups).map(Some)
}

fn group_parallel_inner(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    filter: &Value,
    group_spec: &Value,
    workers: usize,
) -> Result<Vec<Value>> {
    use crate::aggregate::GroupBuilder;

    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return GroupBuilder::new(group_spec)?.finish();
    };
    let mut overlays: HashMap<Locator, Map<String, Value>> = HashMap::new();
    let mut deleted: HashSet<Locator> = HashSet::new();
    for item in db.prefix_iter(rtxn, &[KEY_OVERLAY][..])? {
        let (key, value) = item?;
        if let Some(locator) = key_locator(key) {
            overlays.insert(locator, serde_json::from_slice(value)?);
        }
    }
    for item in db.prefix_iter(rtxn, &[KEY_DELETED][..])? {
        let (key, _) = item?;
        if let Some(locator) = key_locator(key) {
            deleted.insert(locator);
        }
    }
    let snapshot = bucket_snapshot(&db, rtxn)?;
    if filter.as_object().is_some_and(|object| !object.is_empty()) {
        if let Some(groups) = fast_filtered_group_partial(
            env, name, group_spec, filter, snapshot, &db, rtxn, &overlays, &deleted,
        )? {
            return Ok(groups);
        }
    }
    if let Some(groups) = fast_group_partial(
        env, name, group_spec, filter, snapshot, workers, &db, rtxn, &overlays, &deleted,
    )? {
        return Ok(groups);
    }
    let sidecar_preload = if !deleted.is_empty() || !overlays.is_empty() {
        None
    } else {
        (|| -> Option<HashMap<u64, std::sync::Arc<SideBucket>>> {
            let wanted = fast_group_wanted(group_spec).ok()?;
            let hash = projection_field_hash(&wanted);
            let file = projection_file_path(env, hash, snapshot);
            if file.exists() {
                use std::io::Read as _;
                let mut input = std::io::BufReader::new(std::fs::File::open(file).ok()?);
                let mut map = HashMap::new();
                loop {
                    let mut bucket = [0u8; 8];
                    match input.read_exact(&mut bucket) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => break,
                        Err(_) => return None,
                    }
                    let mut len = [0u8; 4];
                    input.read_exact(&mut len).ok()?;
                    let mut encoded = vec![0u8; u32::from_le_bytes(len) as usize];
                    input.read_exact(&mut encoded).ok()?;
                    if let Ok(side) = bincode::deserialize::<Vec<Vec<Option<SideValue>>>>(&encoded)
                    {
                        let rows = side.first().map(Vec::len).unwrap_or(0);
                        map.insert(
                            u64::from_le_bytes(bucket),
                            std::sync::Arc::new((rows, side)),
                        );
                    }
                }
                return Some(map);
            }
            env.open_database::<Bytes, Bytes>(rtxn, Some(&projection_db_name(name)))
                .ok()?
                .and_then(|sidecar_db| {
                    let mut map = HashMap::new();
                    for item in sidecar_db.iter(rtxn).ok()? {
                        let (key, raw) = item.ok()?;
                        if key.len() != 16 || key[..8] != hash.to_be_bytes() {
                            continue;
                        }
                        let bucket = u64::from_be_bytes(key[8..16].try_into().expect("8 bytes"));
                        if let Ok(side) = bincode::deserialize::<Vec<Vec<Option<SideValue>>>>(raw) {
                            let rows = side.first().map(Vec::len).unwrap_or(0);
                            map.insert(bucket, std::sync::Arc::new((rows, side)));
                        }
                    }
                    Some(map)
                })
        })()
    };
    let use_sidecar = sidecar_preload.is_some();
    if let Some(sidecar) = &sidecar_preload {
        if let Some(groups) = fast_group_side(sidecar, group_spec, filter, workers)? {
            return Ok(groups);
        }
    }
    let mut blocks: Vec<RawBlock<'_>> = Vec::new();
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_ROW][..])? {
        let (key, value) = item?;
        if let Some(locator) = key_locator(key) {
            blocks.push(RawBlock::Open(locator, value));
        }
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_DOC][..])? {
        let (_, value) = item?;
        let (locator, encoded) = decode_open_doc(value)?;
        blocks.push(RawBlock::Open(locator, encoded));
    }
    for item in db.prefix_iter(rtxn, &[KEY_RAW_DOC][..])? {
        let (key, value) = item?;
        if key.len() != 9 {
            return Err(corrupt("malformed raw document key"));
        }
        let bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
        blocks.push(RawBlock::Open((bucket, 0), value));
    }
    let source = bucket_source(env, name, &db, rtxn)?;
    let ts_bounds = filter_ts_bounds(filter);
    for item in source.iter_buckets()? {
        let (bucket, value) = item?;
        if let (Some((lower, upper)), Some((min_ts, max_ts))) =
            (ts_bounds, source.ts_bounds(bucket))
        {
            if lower.is_some_and(|limit| max_ts < limit)
                || upper.is_some_and(|limit| min_ts > limit)
            {
                continue;
            }
        }
        blocks.push(RawBlock::Bucket(
            bucket,
            if use_sidecar {
                Cow::Borrowed(&[])
            } else {
                value
            },
        ));
    }

    let has_deleted = !deleted.is_empty();
    let has_overlays = !overlays.is_empty();
    let empty_filter =
        filter.is_null() || filter.as_object().is_some_and(|object| object.is_empty());
    let workers = workers.min(blocks.len().max(1));
    let projection = if !has_deleted && !has_overlays {
        group_filter_projection(group_spec, filter)
    } else {
        None
    };
    if !has_deleted && !has_overlays {
        let snapshot = snapshot as u64;
        if let Some(groups) =
            fast_group_typed(&blocks, group_spec, filter, workers, env, name, snapshot)?
        {
            return Ok(groups);
        }
    }
    if !has_deleted && !has_overlays {
        if let Some(groups) = fast_group_columns(&blocks, group_spec, filter, workers)? {
            return Ok(groups);
        }
    }
    if !has_deleted && !has_overlays {
        if let Some(projection) = &projection {
            if let Some(groups) = fast_group_parallel(
                &blocks,
                group_spec,
                projection,
                filter,
                empty_filter,
                workers,
            )? {
                return Ok(groups);
            }
        }
    }
    let process = |chunk: &[RawBlock], builder: &mut GroupBuilder| -> Result<()> {
        if let Some(projection) = &projection {
            let mut update = |doc: Map<String, Value>| -> Result<()> {
                let value = Value::Object(doc);
                if empty_filter || crate::query::matcher::matches(&value, filter) {
                    builder.update(value)?;
                }
                Ok(())
            };
            if chunk.iter().all(block_is_raw) {
                for block in chunk {
                    visit_projected_block(block, projection, &mut update)?;
                }
                return Ok(());
            }
            for block in chunk {
                match block {
                    RawBlock::Bucket(_, raw) if !raw.starts_with(WRITE_MAGIC) => {
                        for doc in decode_bucket_projected(raw, &projection.paths)? {
                            update(doc)?;
                        }
                    }
                    _ => {
                        visit_projected_block(block, projection, &mut update)?;
                    }
                }
            }
            return Ok(());
        }
        for block in chunk {
            visit_block(block, None, |locator, doc| {
                if has_deleted && deleted.contains(&locator) {
                    return Ok(());
                }
                let doc = if has_overlays {
                    overlays.get(&locator).cloned().unwrap_or(doc)
                } else {
                    doc
                };
                let value = Value::Object(doc);
                if crate::query::matcher::matches(&value, filter) {
                    builder.update(value)?;
                }
                Ok(())
            })?;
        }
        Ok(())
    };

    if workers <= 1 || blocks.len() < 2 {
        let mut builder = GroupBuilder::new(group_spec)?;
        process(&blocks, &mut builder)?;
        return builder.finish();
    }
    let results = std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for (start, end) in balanced_ranges(&blocks, workers) {
            let chunk = &blocks[start..end];
            let overlays = &overlays;
            let deleted = &deleted;
            let projection = projection.as_ref();
            handles.push(scope.spawn(move || -> Result<GroupBuilder> {
                let mut builder = GroupBuilder::new(group_spec)?;
                let has_deleted = !deleted.is_empty();
                let has_overlays = !overlays.is_empty();
                if let Some(projection) = projection {
                    let mut update = |doc: Map<String, Value>| -> Result<()> {
                        let value = Value::Object(doc);
                        if empty_filter || crate::query::matcher::matches(&value, filter) {
                            builder.update(value)?;
                        }
                        Ok(())
                    };
                    if chunk.iter().all(block_is_raw) {
                        for block in chunk {
                            visit_projected_block(block, projection, &mut update)?;
                        }
                        return Ok(builder);
                    }
                }
                for block in chunk {
                    visit_block(block, None, |locator, doc| {
                        if has_deleted && deleted.contains(&locator) {
                            return Ok(());
                        }
                        let doc = if has_overlays {
                            overlays.get(&locator).cloned().unwrap_or(doc)
                        } else {
                            doc
                        };
                        let value = Value::Object(doc);
                        if crate::query::matcher::matches(&value, filter) {
                            builder.update(value)?;
                        }
                        Ok(())
                    })?;
                }
                Ok(builder)
            }));
        }
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| Err(Error::Query("columnar group worker panicked".into())))
            })
            .collect::<Vec<_>>()
    });
    let mut merged = GroupBuilder::new(group_spec)?;
    for result in results {
        merged.merge(result?)?;
    }
    merged.finish()
}

/// Scans every visible document, applying update overlays and tombstones.
pub fn all_docs(rtxn: &RoTxn<'_>, env: &Env, name: &str) -> Result<Vec<Value>> {
    Ok(all_located(rtxn, env, name)?
        .into_iter()
        .map(|(_, doc)| Value::Object(doc))
        .collect())
}

fn find_parallel(rtxn: &RoTxn<'_>, env: &Env, name: &str, query: &FindQuery) -> Result<Vec<Value>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Vec::new());
    };
    let mut overlays: HashMap<Locator, Map<String, Value>> = HashMap::new();
    let mut deleted: HashSet<Locator> = HashSet::new();
    for item in db.iter(rtxn)? {
        let (key, value) = item?;
        match key.first() {
            Some(&KEY_OVERLAY) => {
                if let Some(locator) = key_locator(key) {
                    overlays.insert(locator, serde_json::from_slice(value)?);
                }
            }
            Some(&KEY_DELETED) => {
                if let Some(locator) = key_locator(key) {
                    deleted.insert(locator);
                }
            }
            _ => {}
        }
    }
    let mut blocks: Vec<RawBlock<'_>> = Vec::new();
    for item in db.iter(rtxn)? {
        let (key, value) = item?;
        match key.first() {
            Some(&KEY_OPEN_ROW) => {
                if let Some(locator) = key_locator(key) {
                    blocks.push(RawBlock::Open(locator, value));
                }
            }
            Some(&KEY_OPEN_DOC) => {
                let (locator, encoded) = decode_open_doc(value)?;
                blocks.push(RawBlock::Open(locator, encoded));
            }
            Some(&KEY_RAW_DOC) => {
                if key.len() != 9 {
                    return Err(corrupt("malformed raw document key"));
                }
                let bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
                blocks.push(RawBlock::Open((bucket, 0), value));
            }
            _ => {}
        }
    }
    let source = bucket_source(env, name, &db, rtxn)?;
    let ts_bounds = filter_ts_bounds(&query.filter);
    for item in source.iter_buckets()? {
        let (bucket, value) = item?;
        if let (Some((lower, upper)), Some((min_ts, max_ts))) =
            (ts_bounds, source.ts_bounds(bucket))
        {
            if lower.is_some_and(|limit| max_ts < limit)
                || upper.is_some_and(|limit| min_ts > limit)
            {
                continue;
            }
        }
        blocks.push(RawBlock::Bucket(bucket, value));
    }

    let workers = crate::collection::scan_workers().min(blocks.len().max(1));
    let filter = &query.filter;
    let prefilter = if overlays.is_empty() {
        crate::collection::raw_prefilter(filter)
    } else {
        None
    };
    let prefilter_ref = prefilter.as_ref();
    let mut hits = if workers <= 1 || blocks.len() < 2 {
        let mut hits = Vec::new();
        let has_deleted = !deleted.is_empty();
        let has_overlays = !overlays.is_empty();
        for block in &blocks {
            visit_block(block, prefilter_ref, |locator, doc| {
                if has_deleted && deleted.contains(&locator) {
                    return Ok(());
                }
                let doc = if has_overlays {
                    overlays.get(&locator).cloned().unwrap_or(doc)
                } else {
                    doc
                };
                let value = Value::Object(doc);
                if crate::query::matcher::matches(&value, filter) {
                    hits.push(value);
                }
                Ok(())
            })?;
        }
        hits
    } else {
        let parts = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for (start, end) in balanced_ranges(&blocks, workers) {
                let chunk = &blocks[start..end];
                let overlays = &overlays;
                let deleted = &deleted;
                let prefilter = prefilter_ref;
                handles.push(scope.spawn(move || -> Result<Vec<Value>> {
                    let mut hits = Vec::new();
                    let has_deleted = !deleted.is_empty();
                    let has_overlays = !overlays.is_empty();
                    for block in chunk {
                        visit_block(block, prefilter, |locator, doc| {
                            if has_deleted && deleted.contains(&locator) {
                                return Ok(());
                            }
                            let doc = if has_overlays {
                                overlays.get(&locator).cloned().unwrap_or(doc)
                            } else {
                                doc
                            };
                            let value = Value::Object(doc);
                            if crate::query::matcher::matches(&value, filter) {
                                hits.push(value);
                            }
                            Ok(())
                        })?;
                    }
                    Ok(hits)
                }));
            }
            handles
                .into_iter()
                .map(|handle| {
                    handle.join().unwrap_or_else(|_| {
                        Err(Error::Query("columnar find worker panicked".into()))
                    })
                })
                .collect::<Vec<_>>()
        });
        let mut hits = Vec::new();
        for part in parts {
            hits.extend(part?);
        }
        hits
    };
    let limit = query.limit.unwrap_or(usize::MAX);
    hits.sort_by(|a, b| {
        let left = a.get("_id").and_then(crate::id::key_from_value);
        let right = b.get("_id").and_then(crate::id::key_from_value);
        left.cmp(&right)
    });
    Ok(hits
        .into_iter()
        .skip(query.skip)
        .take(limit)
        .map(|doc| project_document(&doc, query.projection.as_ref()))
        .collect())
}

/// Runs the normal find query shape over a columnar collection.
fn collect_filter_paths(filter: &Value, paths: &mut Vec<Vec<String>>) {
    match filter {
        Value::Object(object) => {
            for (key, value) in object {
                if key.starts_with('$') {
                    match value {
                        Value::Object(_) | Value::Array(_) => collect_filter_paths(value, paths),
                        _ => {}
                    }
                } else {
                    paths.push(key.split('.').map(str::to_string).collect());
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_filter_paths(item, paths);
            }
        }
        _ => {}
    }
}

fn projected_find_paths(query: &FindQuery) -> Vec<Vec<String>> {
    let mut paths = Vec::new();
    collect_filter_paths(&query.filter, &mut paths);
    for (field, _) in &query.sort {
        paths.push(field.split('.').map(str::to_string).collect());
    }
    paths.push(vec!["_id".to_string()]);
    paths.sort();
    paths.dedup();
    paths
}

fn sort_candidates_by_id(docs: &mut [Value]) {
    let id = |doc: &Value| doc.get("_id").and_then(crate::id::key_from_value);
    if docs.is_sorted_by(|a, b| id(a) <= id(b)) {
        return;
    }
    docs.sort_by_key(|doc| id(doc));
}

fn simple_top_level_eq(filter: &Value) -> Option<(&str, &Value)> {
    let object = filter.as_object()?;
    if object.len() != 1 {
        return None;
    }
    let (field, value) = object.iter().next()?;
    if field.starts_with('$') || !value.is_string() && !value.is_number() {
        return None;
    }
    Some((field.as_str(), value))
}

/// Decodes requested top-level columns and builds documents only for rows
/// matching a simple equality predicate. Avoids allocating a full Map for
/// every non-matching row in a projected find.
fn decode_bucket_projected_eq(
    data: &[u8],
    wanted: &[Vec<String>],
    field: &str,
    expected: &Value,
    sort_threshold: Option<(&str, bool, Option<&Value>)>,
) -> Result<Vec<Map<String, Value>>> {
    if data.starts_with(WRITE_MAGIC) {
        return decode_bucket(data);
    }
    let (_block_rows, rows, mut pos) = decode_bucket_header(data)?;
    let columns = get_uvarint(data, &mut pos)? as usize;
    let mut values: FieldBatch = Vec::new();
    for _ in 0..columns {
        let name = std::str::from_utf8(get_bytes(data, &mut pos)?)
            .map_err(|_| corrupt("field name is not UTF-8"))?
            .to_string();
        let blocks = get_uvarint(data, &mut pos)? as usize;
        if blocks > HARD_MAX_COLUMN_ROWS {
            return Err(corrupt("block count out of range"));
        }
        let parts: Vec<String> = serde_json::from_str(&name)?;
        if !path_needed(&parts, wanted) {
            for _ in 0..blocks {
                get_bytes(data, &mut pos)?;
            }
            continue;
        }
        if parts.len() != 1 {
            return decode_bucket_projected(data, wanted);
        }
        let mut column_values = Vec::with_capacity(rows);
        for _ in 0..blocks {
            let blob = get_bytes(data, &mut pos)?;
            let mut block_pos = 0;
            let column = decode_column(blob, &mut block_pos)?;
            if column.field != name {
                return Err(corrupt("column field mismatch"));
            }
            column_values.extend(column.values);
        }
        if column_values.len() > rows {
            return Err(corrupt("column block exceeds row count"));
        }
        column_values.resize(rows, None);
        values.push((parts[0].clone(), column_values));
    }
    let Some(filter_index) = values.iter().position(|(name, _)| name == field) else {
        return decode_bucket_projected(data, wanted);
    };
    let threshold = match sort_threshold {
        Some((sort_field, descending, Some(worst))) => values
            .iter()
            .position(|(name, _)| name == sort_field)
            .map(|index| (index, descending, worst)),
        _ => None,
    };
    let mut out = Vec::new();
    for row in 0..rows {
        let matched = values[filter_index].1[row]
            .as_ref()
            .is_some_and(|value| value == expected);
        if !matched {
            continue;
        }
        if let Some((index, descending, worst)) = threshold {
            let candidate = values[index].1[row].as_ref();
            let ordering = crate::collection::compare_values(candidate, Some(worst), false);
            let worse = if descending {
                ordering == std::cmp::Ordering::Less
            } else {
                ordering == std::cmp::Ordering::Greater
            };
            if worse {
                continue;
            }
        }
        let mut doc = Map::new();
        for (name, column_values) in &values {
            if let Some(value) = &column_values[row] {
                doc.insert(name.clone(), value.clone());
            }
        }
        out.push(doc);
    }
    Ok(out)
}

struct ColumnTopCandidate {
    id: String,
    values: Vec<Option<Value>>,
}

fn compare_column_candidates(
    left: &ColumnTopCandidate,
    right: &ColumnTopCandidate,
    sort: &[(String, i32)],
) -> Ordering {
    for (index, (_, direction)) in sort.iter().enumerate() {
        let order = crate::collection::compare_values(
            left.values.get(index).and_then(Option::as_ref),
            right.values.get(index).and_then(Option::as_ref),
            *direction < 0,
        );
        if order != Ordering::Equal {
            return if *direction >= 0 {
                order
            } else {
                order.reverse()
            };
        }
    }
    left.id.cmp(&right.id)
}

fn compare_column_row(
    columns: &[Vec<Option<Value>>],
    row: usize,
    id: &str,
    candidate: &ColumnTopCandidate,
    sort: &[(String, i32)],
) -> Ordering {
    for (index, (_, direction)) in sort.iter().enumerate() {
        let order = crate::collection::compare_values(
            columns
                .get(index)
                .and_then(|column| column.get(row))
                .and_then(Option::as_ref),
            candidate.values.get(index).and_then(Option::as_ref),
            *direction < 0,
        );
        if order != Ordering::Equal {
            return if *direction >= 0 {
                order
            } else {
                order.reverse()
            };
        }
    }
    id.cmp(&candidate.id)
}

#[derive(Serialize, Deserialize)]
enum SideValue {
    Null,
    String(String),
    I64(i64),
    F64(f64),
    Bool(bool),
}

fn side_value(value: &Value) -> Option<SideValue> {
    Some(match value {
        Value::Null => SideValue::Null,
        Value::String(text) => SideValue::String(text.clone()),
        Value::Bool(value) => SideValue::Bool(*value),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                SideValue::I64(value)
            } else {
                SideValue::F64(number.as_f64()?)
            }
        }
        _ => return None,
    })
}

fn side_to_value(value: SideValue) -> Value {
    match value {
        SideValue::Null => Value::Null,
        SideValue::String(text) => Value::String(text),
        SideValue::I64(value) => Value::from(value),
        SideValue::F64(value) => Value::from(value),
        SideValue::Bool(value) => Value::Bool(value),
    }
}

fn encode_side_columns(columns: &[Vec<Option<Value>>]) -> Result<Vec<Vec<Option<SideValue>>>> {
    columns
        .iter()
        .map(|column| {
            column
                .iter()
                .map(|value| {
                    value
                        .as_ref()
                        .map(|value| {
                            side_value(value).ok_or_else(|| {
                                Error::Query("projection sidecar contains unsupported value".into())
                            })
                        })
                        .transpose()
                })
                .collect()
        })
        .collect()
}

type DecodedColumnRows = (usize, Vec<Vec<Option<Value>>>);
type DecodedBucket = DecodedColumnRows;
type DecodedBucketMap = HashMap<u64, std::sync::Arc<DecodedBucket>>;
type GroupColumnCache = HashMap<String, std::sync::Arc<DecodedBucketMap>>;
static GROUP_COLUMN_CACHE: std::sync::OnceLock<std::sync::Mutex<GroupColumnCache>> =
    std::sync::OnceLock::new();

fn group_column_cache() -> &'static std::sync::Mutex<GroupColumnCache> {
    GROUP_COLUMN_CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn projection_db_name(name: &str) -> String {
    format!("colproj:{name}")
}

fn projection_field_hash(wanted: &[Vec<String>]) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for path in wanted {
        for part in path {
            for byte in part.as_bytes() {
                hash ^= u64::from(*byte);
                hash = hash.wrapping_mul(0x100000001b3);
            }
            hash ^= 0xff;
            hash = hash.wrapping_mul(0x100000001b3);
        }
        hash ^= 0xfe;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn projection_file_name(hash: u64, snapshot: usize) -> String {
    format!("colproj-{hash:016x}-{snapshot}.bin")
}

fn projection_file_path(env: &Env, hash: u64, snapshot: usize) -> std::path::PathBuf {
    env.path().join(projection_file_name(hash, snapshot))
}

fn projection_group_hash(name: &str, spec: &Value) -> u64 {
    let bytes = serde_json::to_vec(spec).unwrap_or_default();
    let mut hash = 0xcbf29ce484222325u64;
    for byte in name.as_bytes().iter().copied().chain([0u8]).chain(bytes) {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn projection_group_path(env: &Env, hash: u64, _snapshot: usize) -> std::path::PathBuf {
    env.path().join(format!("colproj-group-{hash:016x}.bin"))
}

fn filtered_group_hash(name: &str, spec: &Value, filter: &Value) -> u64 {
    let mut hash = projection_group_hash(name, spec);
    for byte in serde_json::to_vec(filter).unwrap_or_default() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn filtered_group_path(env: &Env, hash: u64) -> std::path::PathBuf {
    env.path()
        .join(format!("colproj-group-filtered-{hash:016x}.bin"))
}

/// Serializes heavy background materializations so a multi-shard first query
/// cannot start ten multi-GB scans at once on a shared host.
static GROUP_BUILD_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupSidecarStatus {
    pub state: String,
    pub done: u64,
    pub total: u64,
    pub error: Option<String>,
    #[serde(default)]
    pub pid: Option<u32>,
}

fn group_spec_dir(env: &Env) -> std::path::PathBuf {
    env.path().join("group-specs")
}

fn group_spec_record_path(env: &Env, hash: u64) -> std::path::PathBuf {
    group_spec_dir(env).join(format!("{hash:016x}.json"))
}

fn write_group_status(
    env: &Env,
    spec: &Value,
    hash: u64,
    status: &GroupSidecarStatus,
) -> Result<()> {
    std::fs::create_dir_all(group_spec_dir(env))?;
    let payload = serde_json::json!({
        "spec": spec,
        "status": status,
        "updated_unix": std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|value| value.as_secs())
            .unwrap_or(0),
    });
    let path = group_spec_record_path(env, hash);
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec(&payload)?)?;
    std::fs::rename(tmp, path)?;
    Ok(())
}

fn read_group_status(env: &Env, hash: u64) -> Option<GroupSidecarStatus> {
    let raw = std::fs::read(group_spec_record_path(env, hash)).ok()?;
    let value: Value = serde_json::from_slice(&raw).ok()?;
    serde_json::from_value(value.get("status")?.clone()).ok()
}

/// Starts (or observes) a background materialization of one `$group` spec.
/// The returned status is always observable, including `building` progress.
pub fn start_group_sidecar(env: &Env, name: &str, spec: &Value) -> Result<GroupSidecarStatus> {
    let hash = projection_group_hash(name, spec);
    let path = projection_group_path(env, hash, 0);
    if path.exists() {
        if let Some(status) = read_group_status(env, hash) {
            if status.state == "ready" {
                return Ok(status);
            }
        }
        let status = GroupSidecarStatus {
            state: "ready".into(),
            done: 0,
            total: 0,
            error: None,
            pid: None,
        };
        write_group_status(env, spec, hash, &status)?;
        return Ok(status);
    }
    if let Some(status) = read_group_status(env, hash) {
        if status.state == "building" {
            let alive = status
                .pid
                .is_some_and(|pid| std::path::Path::new(&format!("/proc/{pid}")).exists());
            if alive {
                return Ok(status);
            }
            // A process died mid-build (or the record predates `pid`):
            // rebuild instead of returning a permanently stale status.
        }
    }
    gc_group_sidecars(env)?;
    let mut total = 0u64;
    if let Ok(rtxn) = env.read_txn() {
        if let Some(db) = env.open_database::<Bytes, Bytes>(&rtxn, Some(&db_name(name)))? {
            let source = bucket_source(env, name, &db, &rtxn)?;
            total = source
                .last_bucket()?
                .map_or(0, |bucket| bucket.saturating_add(1));
        }
    }
    let status = GroupSidecarStatus {
        state: "building".into(),
        done: 0,
        total,
        error: None,
        pid: Some(std::process::id()),
    };
    write_group_status(env, spec, hash, &status)?;
    let env = env.clone();
    let name = name.to_string();
    let spec = spec.clone();
    std::thread::spawn(move || {
        let _build_guard = GROUP_BUILD_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let progress_env = env.clone();
        let progress_spec = spec.clone();
        let result = build_group_projection_with_progress(&env, &name, &spec, |done, total| {
            let _ = write_group_status(
                &progress_env,
                &progress_spec,
                hash,
                &GroupSidecarStatus {
                    state: "building".into(),
                    done: done as u64,
                    total: total as u64,
                    error: None,
                    pid: Some(std::process::id()),
                },
            );
        });
        let status = match result {
            Ok(buckets) if buckets > 0 => {
                let _ = gc_projection_files(&env);
                GroupSidecarStatus {
                    state: "ready".into(),
                    done: buckets as u64,
                    total: total.max(buckets as u64),
                    error: None,
                    pid: None,
                }
            }
            Ok(_) => GroupSidecarStatus {
                state: "error".into(),
                done: 0,
                total,
                error: Some("no complete sealed buckets to materialize".into()),
                pid: None,
            },
            Err(error) => GroupSidecarStatus {
                state: "error".into(),
                done: 0,
                total,
                error: Some(error.to_string()),
                pid: None,
            },
        };
        let _ = write_group_status(&env, &spec, hash, &status);
    });
    Ok(status)
}

pub fn group_sidecar_status(env: &Env, name: &str, spec: &Value) -> Option<GroupSidecarStatus> {
    read_group_status(env, projection_group_hash(name, spec))
}

pub fn group_sidecar_ready(env: &Env, name: &str, spec: &Value) -> bool {
    projection_group_path(env, projection_group_hash(name, spec), 0).exists()
}
pub fn filtered_group_sidecar_ready(env: &Env, name: &str, spec: &Value, filter: &Value) -> bool {
    filtered_group_path(env, filtered_group_hash(name, spec, filter)).exists()
}

/// A ready sidecar is usable only while the collection has no open/unsealed
/// rows; the fast path refuses those and would otherwise silently scan.
pub fn group_sidecar_usable(env: &Env, name: &str, spec: &Value) -> Result<bool> {
    if !group_sidecar_ready(env, name, spec) {
        return Ok(false);
    }
    let rtxn = env.read_txn()?;
    group_sidecar_usable_in(&rtxn, env, name, spec)
}

pub fn group_sidecar_usable_in(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    spec: &Value,
) -> Result<bool> {
    Ok(group_sidecar_ready(env, name, spec) && !collection_has_open_rows(rtxn, env, name)?)
}

pub fn collection_has_open_rows(rtxn: &RoTxn<'_>, env: &Env, name: &str) -> Result<bool> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(false);
    };
    for prefix in [KEY_OPEN_ROW, KEY_OPEN_DOC, KEY_RAW_DOC] {
        if db
            .prefix_iter(rtxn, &[prefix][..])?
            .next()
            .transpose()?
            .is_some()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn collection_has_open_rows_for_env(env: &Env, name: &str) -> Result<bool> {
    let rtxn = env.read_txn()?;
    collection_has_open_rows(&rtxn, env, name)
}

/// Native group sidecars are built from sealed buckets. Legacy raw-document
/// sidecars can coexist with a complete sealed bucket, so they do not block
/// this path; only rows still open for writing do.
pub fn collection_has_open_buckets_for_env(env: &Env, name: &str) -> Result<bool> {
    let rtxn = env.read_txn()?;
    let Some(db) = env.open_database::<Bytes, Bytes>(&rtxn, Some(&db_name(name)))? else {
        return Ok(false);
    };
    for prefix in [KEY_OPEN_ROW, KEY_OPEN_DOC] {
        if db
            .prefix_iter(&rtxn, &[prefix][..])?
            .next()
            .transpose()?
            .is_some()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn filter_is_empty(filter: &Value) -> bool {
    filter.is_null() || filter.as_object().is_some_and(|object| object.is_empty())
}

/// Removes per-bucket column projection files after a group sidecar is ready.
pub fn gc_projection_files(env: &Env) -> Result<usize> {
    let mut removed = 0usize;
    let Ok(entries) = std::fs::read_dir(env.path()) else {
        return Ok(0);
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|value| value.to_str()) else {
            continue;
        };
        if !name.starts_with("colproj-") || name.starts_with("colproj-group-") {
            continue;
        }
        let Some(rest) = name.strip_prefix("colproj-") else {
            continue;
        };
        let Some((hash, snapshot)) = rest.split_once('-') else {
            continue;
        };
        if hash.len() == 16 && snapshot.ends_with(".bin") && std::fs::remove_file(&path).is_ok() {
            removed += 1;
        }
    }
    Ok(removed)
}

/// Keeps at most 32 group specs (LRU by file mtime) and drops spec files older
/// than `NONODB_GROUP_SPEC_TTL_SECS` (default 7 days).
pub fn gc_group_sidecars(env: &Env) -> Result<usize> {
    let dir = group_spec_dir(env);
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Ok(0);
    };
    let mut records: Vec<(std::time::SystemTime, std::path::PathBuf)> = entries
        .flatten()
        .filter_map(|entry| {
            let path = entry.path();
            (path.extension().and_then(|value| value.to_str()) == Some("json"))
                .then(|| {
                    entry
                        .metadata()
                        .ok()
                        .and_then(|meta| meta.modified().ok())
                        .map(|time| (time, path))
                })
                .flatten()
        })
        .collect();
    let now = std::time::SystemTime::now();
    let ttl = std::env::var("NONODB_GROUP_SPEC_TTL_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(7 * 24 * 60 * 60);
    let mut removed = 0usize;
    let mut keep = Vec::new();
    records.sort_by_key(|(time, _)| *time);
    let drop_record = |path: &std::path::Path| {
        let _ = std::fs::remove_file(path);
        if let Some(stem) = path.file_stem().and_then(|value| value.to_str()) {
            if let Ok(hash) = u64::from_str_radix(stem, 16) {
                let _ = std::fs::remove_file(projection_group_path(env, hash, 0));
            }
        }
    };
    for (modified, path) in records {
        let age = now
            .duration_since(modified)
            .map(|value| value.as_secs())
            .unwrap_or(0);
        if age > ttl {
            drop_record(&path);
            removed += 1;
        } else {
            keep.push((modified, path));
        }
    }
    while keep.len() > 32 {
        let (_, path) = keep.remove(0);
        drop_record(&path);
        removed += 1;
    }
    Ok(removed)
}

fn projection_key(hash: u64, bucket: u64) -> [u8; 16] {
    let mut key = [0u8; 16];
    key[..8].copy_from_slice(&hash.to_be_bytes());
    key[8..].copy_from_slice(&bucket.to_be_bytes());
    key
}

/// Materializes a compact per-bucket projection for the requested paths.
/// This reads the bucket columns once and stores only the selected column
/// blocks, so later aggregations do not touch the full bucket payload.
pub fn build_projection(env: &Env, name: &str, wanted: &[Vec<String>]) -> Result<usize> {
    if wanted.is_empty() {
        return Ok(0);
    }
    let hash = projection_field_hash(wanted);
    let rtxn = env.read_txn()?;
    let Some(src) = env.open_database::<Bytes, Bytes>(&rtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    let snapshot = bucket_snapshot(&src, &rtxn)?;
    let mut materialized = Vec::new();
    let source = bucket_source(env, name, &src, &rtxn)?;
    for item in source.iter_buckets()? {
        let (bucket, raw) = item?;
        let Some((_rows, columns)) = decode_bucket_columns(&raw, wanted)? else {
            continue;
        };
        let side = encode_side_columns(&columns)?;
        let encoded =
            bincode::serialize(&side).map_err(|error| Error::JsonFast(error.to_string()))?;
        materialized.push((bucket, encoded));
    }
    rtxn.commit()?;
    let mut wtxn = env.write_txn()?;
    let dst = env.create_database::<Bytes, Bytes>(&mut wtxn, Some(&projection_db_name(name)))?;
    for (bucket, encoded) in &materialized {
        dst.put(&mut wtxn, &projection_key(hash, *bucket), encoded)?;
    }
    wtxn.commit()?;
    let path = projection_file_path(env, hash, snapshot);
    let tmp = path.with_extension("tmp");
    {
        use std::io::Write as _;
        let mut out = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
        for (bucket, encoded) in &materialized {
            out.write_all(&bucket.to_le_bytes())?;
            out.write_all(&(encoded.len() as u32).to_le_bytes())?;
            out.write_all(encoded)?;
        }
        out.flush()?;
    }
    std::fs::rename(&tmp, &path)?;
    Ok(materialized.len())
}

#[derive(Serialize, Deserialize)]
enum SideAcc {
    Count(u64),
    Sum(f64),
    Avg {
        sum: f64,
        count: u64,
    },
    Min(Option<SideValue>),
    Max(Option<SideValue>),
    First {
        seen: bool,
        id: Option<SideValue>,
        value: Option<String>,
    },
    Last {
        id: Option<SideValue>,
        value: Option<String>,
    },
    StdDev {
        count: u64,
        mean: f64,
        m2: f64,
        sample: bool,
    },
    Vwap {
        weighted: f64,
        volume: f64,
    },
    PairStats {
        mode: u8,
        count: u64,
        sum_x: f64,
        sum_y: f64,
        sum_xx: f64,
        sum_yy: f64,
        sum_xy: f64,
    },
}

#[derive(Serialize, Deserialize)]
struct SidePartial {
    key: SideValue,
    fields: Vec<SideAcc>,
}

fn group_to_partial(group: &TypedGroup) -> Result<SidePartial> {
    let key = side_value(&group.key)
        .ok_or_else(|| Error::Query("unsupported group key in projection".into()))?;
    let mut fields = Vec::with_capacity(group.fields.len());
    for field in &group.fields {
        fields.push(match &field.acc {
            TypedAcc::Count(value) => SideAcc::Count(*value),
            TypedAcc::Sum(sum) => SideAcc::Sum(match sum.clone().finish()? {
                Value::Number(number) => number.as_f64().unwrap_or(0.0),
                _ => 0.0,
            }),
            TypedAcc::Avg { sum, count } => SideAcc::Avg {
                sum: match sum.clone().finish()? {
                    Value::Number(number) => number.as_f64().unwrap_or(0.0),
                    _ => 0.0,
                },
                count: *count,
            },
            TypedAcc::Min(value) => SideAcc::Min(value.as_ref().and_then(side_value)),
            TypedAcc::Max(value) => SideAcc::Max(value.as_ref().and_then(side_value)),
            TypedAcc::First { seen, id, value } => SideAcc::First {
                seen: *seen,
                id: id.as_ref().and_then(side_value),
                value: serde_json::to_string(value).ok(),
            },
            TypedAcc::Last { id, value } => SideAcc::Last {
                id: id.as_ref().and_then(side_value),
                value: serde_json::to_string(value).ok(),
            },
            TypedAcc::StdDev {
                count,
                mean,
                m2,
                sample,
            } => SideAcc::StdDev {
                count: *count,
                mean: *mean,
                m2: *m2,
                sample: *sample,
            },
            TypedAcc::Vwap { weighted, volume } => SideAcc::Vwap {
                weighted: *weighted,
                volume: *volume,
            },
            TypedAcc::PairStats {
                mode,
                count,
                sum_x,
                sum_y,
                sum_xx,
                sum_yy,
                sum_xy,
            } => SideAcc::PairStats {
                mode: *mode as u8,
                count: *count,
                sum_x: *sum_x,
                sum_y: *sum_y,
                sum_xx: *sum_xx,
                sum_yy: *sum_yy,
                sum_xy: *sum_xy,
            },
        });
    }
    Ok(SidePartial { key, fields })
}

fn partial_to_group(partial: SidePartial, plan: &TypedPlan) -> TypedGroup {
    let fields = plan
        .fields
        .iter()
        .zip(partial.fields)
        .map(|(field, acc)| TypedField {
            name: field.name.clone(),
            path: field.path.clone(),
            second_path: field.second_path.clone(),
            acc: match acc {
                SideAcc::Count(value) => TypedAcc::Count(value),
                SideAcc::Sum(value) => TypedAcc::Sum(crate::aggregate::NumericSum::Float(value)),
                SideAcc::Avg { sum, count } => TypedAcc::Avg {
                    sum: crate::aggregate::NumericSum::Float(sum),
                    count,
                },
                SideAcc::Min(value) => TypedAcc::Min(value.map(side_to_value)),
                SideAcc::Max(value) => TypedAcc::Max(value.map(side_to_value)),
                SideAcc::First { seen, id, value } => TypedAcc::First {
                    seen,
                    id: id.map(side_to_value),
                    value: value
                        .and_then(|value| serde_json::from_str(&value).ok())
                        .unwrap_or(Value::Null),
                },
                SideAcc::Last { id, value } => TypedAcc::Last {
                    id: id.map(side_to_value),
                    value: value
                        .and_then(|value| serde_json::from_str(&value).ok())
                        .unwrap_or(Value::Null),
                },
                SideAcc::StdDev {
                    count,
                    mean,
                    m2,
                    sample,
                } => TypedAcc::StdDev {
                    count,
                    mean,
                    m2,
                    sample,
                },
                SideAcc::Vwap { weighted, volume } => TypedAcc::Vwap { weighted, volume },
                SideAcc::PairStats {
                    mode,
                    count,
                    sum_x,
                    sum_y,
                    sum_xx,
                    sum_yy,
                    sum_xy,
                } => TypedAcc::PairStats {
                    mode: match mode {
                        0 => TypedPairMode::Correlation,
                        1 => TypedPairMode::Covariance,
                        _ => TypedPairMode::Regression,
                    },
                    count,
                    sum_x,
                    sum_y,
                    sum_xx,
                    sum_yy,
                    sum_xy,
                },
            },
        })
        .collect();
    TypedGroup {
        key: side_to_value(partial.key),
        fields,
    }
}

pub fn build_group_projection(env: &Env, name: &str, group_spec: &Value) -> Result<usize> {
    build_group_projection_with_progress(env, name, group_spec, |_, _| {})
}

pub fn build_group_projection_with_progress(
    env: &Env,
    name: &str,
    group_spec: &Value,
    mut progress: impl FnMut(usize, usize),
) -> Result<usize> {
    if typed_group_plan(group_spec).is_none() {
        return build_native_group_projection_with_progress(env, name, group_spec, progress);
    }
    let Some(plan) = typed_group_plan(group_spec) else {
        return Ok(0);
    };
    let wanted = fast_group_wanted(group_spec)?;
    let hash = projection_group_hash(name, group_spec);
    let rtxn = env.read_txn()?;
    let Some(src) = env.open_database::<Bytes, Bytes>(&rtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    let snapshot = bucket_snapshot(&src, &rtxn)?;
    let indices: Vec<usize> = plan
        .fields
        .iter()
        .map(|field| {
            if matches!(field.acc, TypedAcc::Count(_)) {
                usize::MAX
            } else {
                wanted
                    .iter()
                    .position(|path| Some(path) == field.path.as_ref())
                    .unwrap()
            }
        })
        .collect();
    let second_indices: Vec<usize> = plan
        .fields
        .iter()
        .map(|field| {
            field
                .second_path
                .as_ref()
                .and_then(|path| wanted.iter().position(|candidate| candidate == path))
                .unwrap_or(usize::MAX)
        })
        .collect();
    let mut complete = true;
    for prefix in [KEY_OPEN_ROW, KEY_OPEN_DOC, KEY_RAW_DOC] {
        if src.prefix_iter(&rtxn, &[prefix][..])?.next().is_some() {
            complete = false;
            break;
        }
    }
    let mut materialized = Vec::new();
    let source = bucket_source(env, name, &src, &rtxn)?;
    let total = source
        .last_bucket()?
        .map_or(0, |bucket| bucket.saturating_add(1) as usize);
    let mut done = 0usize;
    for item in source.iter_buckets()? {
        let (bucket, raw) = item?;
        let Some((rows, columns)) = decode_bucket_columns(&raw, &wanted)? else {
            complete = false;
            continue;
        };
        let mut groups: HashMap<String, TypedGroup> = HashMap::new();
        let mut scratch = String::new();
        for row in 0..rows {
            let key_text = columns[0][row]
                .as_ref()
                .and_then(|value| typed_key(value, &mut scratch))
                .map(str::to_owned)
                .unwrap_or_else(|| "#null".into());
            if let Some(group) = groups.get_mut(&key_text) {
                typed_update(group, &columns, &indices, &second_indices, row);
                continue;
            }
            let key = columns[0][row].clone().unwrap_or(Value::Null);
            let fields = plan
                .fields
                .iter()
                .map(|field| TypedField {
                    name: field.name.clone(),
                    path: field.path.clone(),
                    second_path: field.second_path.clone(),
                    acc: field.acc.clone(),
                })
                .collect();
            let mut group = TypedGroup { key, fields };
            typed_update(&mut group, &columns, &indices, &second_indices, row);
            groups.insert(key_text.to_string(), group);
        }
        let partials: Vec<SidePartial> = groups
            .values()
            .map(group_to_partial)
            .collect::<Result<Vec<_>>>()?;
        let encoded =
            bincode::serialize(&partials).map_err(|error| Error::JsonFast(error.to_string()))?;
        materialized.push((bucket, encoded));
        done += 1;
        if done.is_multiple_of(256) {
            progress(done, total);
        }
    }
    rtxn.commit()?;
    if !complete {
        return Ok(0);
    }
    let path = projection_group_path(env, hash, snapshot);
    let tmp = path.with_extension("tmp");
    {
        use std::io::Write as _;
        let mut out = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
        for (bucket, encoded) in &materialized {
            out.write_all(&bucket.to_le_bytes())?;
            out.write_all(&(encoded.len() as u32).to_le_bytes())?;
            out.write_all(encoded)?;
        }
        out.flush()?;
    }
    std::fs::rename(&tmp, &path)?;
    progress(materialized.len(), total.max(materialized.len()));
    Ok(materialized.len())
}

pub fn build_filtered_group_projection_with_progress(
    env: &Env,
    name: &str,
    group_spec: &Value,
    filter: &Value,
    mut progress: impl FnMut(usize, usize),
) -> Result<usize> {
    if typed_group_plan(group_spec).is_none() || filter.as_object().is_none() {
        return Ok(0);
    }
    let Some(plan) = typed_group_plan(group_spec) else {
        return Ok(0);
    };
    let mut wanted = fast_group_wanted(group_spec)?;
    let filter_fields = top_level_filter_fields(filter).unwrap_or_default();
    if filter_fields.is_empty() {
        return Ok(0);
    }
    let mut filter_indices = Vec::new();
    for field in &filter_fields {
        let path = vec![field.clone()];
        let index = match wanted.iter().position(|candidate| candidate == &path) {
            Some(index) => index,
            None => {
                wanted.push(path);
                wanted.len() - 1
            }
        };
        filter_indices.push((field.clone(), index));
    }
    let hash = filtered_group_hash(name, group_spec, filter);
    let rtxn = env.read_txn()?;
    let Some(src) = env.open_database::<Bytes, Bytes>(&rtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    let indices: Vec<usize> = plan
        .fields
        .iter()
        .map(|field| {
            if matches!(field.acc, TypedAcc::Count(_)) {
                usize::MAX
            } else {
                wanted
                    .iter()
                    .position(|path| Some(path) == field.path.as_ref())
                    .unwrap()
            }
        })
        .collect();
    let second_indices: Vec<usize> = plan
        .fields
        .iter()
        .map(|field| {
            field
                .second_path
                .as_ref()
                .and_then(|path| wanted.iter().position(|candidate| candidate == path))
                .unwrap_or(usize::MAX)
        })
        .collect();
    let mut complete = true;
    for prefix in [KEY_OPEN_ROW, KEY_OPEN_DOC, KEY_RAW_DOC] {
        if src.prefix_iter(&rtxn, &[prefix][..])?.next().is_some() {
            complete = false;
            break;
        }
    }
    let mut materialized = Vec::new();
    let source = bucket_source(env, name, &src, &rtxn)?;
    let total = source
        .last_bucket()?
        .map_or(0, |bucket| bucket.saturating_add(1) as usize);
    let mut done = 0usize;
    for item in source.iter_buckets()? {
        let (bucket, raw) = item?;
        let Some((rows, columns)) = decode_bucket_columns(&raw, &wanted)? else {
            complete = false;
            continue;
        };
        let mut groups: HashMap<String, TypedGroup> = HashMap::new();
        let mut scratch = String::new();
        for row in 0..rows {
            let mut doc = Map::new();
            for (field, index) in &filter_indices {
                if let Some(value) = &columns[*index][row] {
                    doc.insert(field.clone(), value.clone());
                }
            }
            if !crate::query::matcher::matches(&Value::Object(doc), filter) {
                continue;
            }
            let key_text = columns[0][row]
                .as_ref()
                .and_then(|value| typed_key(value, &mut scratch))
                .map(str::to_owned)
                .unwrap_or_else(|| "#null".into());
            if let Some(group) = groups.get_mut(&key_text) {
                typed_update(group, &columns, &indices, &second_indices, row);
                continue;
            }
            let key = columns[0][row].clone().unwrap_or(Value::Null);
            let fields = plan
                .fields
                .iter()
                .map(|field| TypedField {
                    name: field.name.clone(),
                    path: field.path.clone(),
                    second_path: field.second_path.clone(),
                    acc: field.acc.clone(),
                })
                .collect();
            let mut group = TypedGroup { key, fields };
            typed_update(&mut group, &columns, &indices, &second_indices, row);
            groups.insert(key_text.to_string(), group);
        }
        let partials: Vec<SidePartial> = groups
            .values()
            .map(group_to_partial)
            .collect::<Result<Vec<_>>>()?;
        let encoded =
            bincode::serialize(&partials).map_err(|error| Error::JsonFast(error.to_string()))?;
        materialized.push((bucket, encoded));
        done += 1;
        if done.is_multiple_of(256) {
            progress(done, total);
        }
    }
    rtxn.commit()?;
    if !complete {
        return Ok(0);
    }
    let path = filtered_group_path(env, hash);
    let tmp = path.with_extension("tmp");
    {
        use std::io::Write as _;
        let mut out = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
        for (bucket, encoded) in &materialized {
            out.write_all(&bucket.to_le_bytes())?;
            out.write_all(&(encoded.len() as u32).to_le_bytes())?;
            out.write_all(encoded)?;
        }
        out.flush()?;
    }
    std::fs::rename(tmp, &path)?;
    progress(materialized.len(), total.max(materialized.len()));
    Ok(materialized.len())
}

fn build_native_group_projection_with_progress(
    env: &Env,
    name: &str,
    group_spec: &Value,
    mut progress: impl FnMut(usize, usize),
) -> Result<usize> {
    use crate::aggregate::GroupBuilder;
    let hash = projection_group_hash(name, group_spec);
    let rtxn = env.read_txn()?;
    let Some(src) = env.open_database::<Bytes, Bytes>(&rtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    // Raw-document sidecars may be present on statically imported roots even
    // after sealing. The sealed bucket is the complete materialization for
    // this background build; open-row markers still block a stable snapshot.
    for prefix in [KEY_OPEN_ROW, KEY_OPEN_DOC] {
        if src.prefix_iter(&rtxn, &[prefix][..])?.next().is_some() {
            return Ok(0);
        }
    }
    let source = bucket_source(env, name, &src, &rtxn)?;
    let total = source
        .last_bucket()?
        .map_or(0, |bucket| bucket.saturating_add(1) as usize);
    let id_expr = group_spec
        .get("_id")
        .cloned()
        .ok_or_else(|| Error::Query("$group requires `_id`".into()))?;
    let mut event_fields: Vec<(String, String, Value, Value)> = Vec::new();
    if let Some(object) = group_spec.as_object() {
        for (field, value) in object {
            if field == "_id" {
                continue;
            }
            let Some(accumulator) = value.as_object().filter(|value| value.len() == 1) else {
                continue;
            };
            let (op, arg) = accumulator.iter().next().expect("one accumulator");
            if op != "$counterAgg" && op != "$gaugeAgg" {
                continue;
            }
            let input = arg
                .get("input")
                .cloned()
                .ok_or_else(|| Error::Query(format!("{op} requires `input`")))?;
            let time = arg
                .get("time")
                .cloned()
                .ok_or_else(|| Error::Query(format!("{op} requires `time`")))?;
            event_fields.push((field.clone(), op.clone(), input, time));
        }
    }
    let mut materialized = Vec::new();
    let mut done = 0usize;
    for item in source.iter_buckets()? {
        let (bucket, raw) = item?;
        let mut docs = decode_bucket(&raw)?;
        docs.sort_by(|left, right| {
            crate::aggregate::compare_value(
                left.get("_id").unwrap_or(&Value::Null),
                right.get("_id").unwrap_or(&Value::Null),
            )
        });
        #[allow(clippy::type_complexity)]
        let mut events: HashMap<String, HashMap<String, Vec<(Value, f64, i64)>>> = HashMap::new();
        for doc in &docs {
            if event_fields.is_empty() {
                break;
            }
            let group_id = crate::aggregate::eval_expr(&Value::Object(doc.clone()), &id_expr)?;
            let key = serde_json::to_string(&group_id)?;
            let doc_id = doc.get("_id").cloned().unwrap_or(Value::Null);
            for (field, op, input, time) in &event_fields {
                let value = crate::aggregate::eval_expr(&Value::Object(doc.clone()), input)?;
                let time = crate::aggregate::eval_expr(&Value::Object(doc.clone()), time)?;
                let Some(value) = value.as_f64().filter(|value| value.is_finite()) else {
                    continue;
                };
                let Some(time) = crate::date::parse_value(&time).or_else(|| time.as_i64()) else {
                    continue;
                };
                let _ = op;
                events
                    .entry(key.clone())
                    .or_default()
                    .entry(field.clone())
                    .or_default()
                    .push((doc_id.clone(), value, time));
            }
        }
        let mut builder = GroupBuilder::new(group_spec)?;
        for doc in docs {
            let id = doc.get("_id").cloned();
            builder.update_with_order(Value::Object(doc), id)?;
        }
        let mut states = builder.into_native_states()?;
        for state in &mut states {
            let key = serde_json::to_string(&state.id)?;
            let Some(group_events) = events.get(&key) else {
                continue;
            };
            for (field, op, _, _) in &event_fields {
                let Some(events) = group_events.get(field) else {
                    continue;
                };
                let Some((_, slot)) = state.fields.iter_mut().find(|(name, _)| name == field)
                else {
                    continue;
                };
                *slot = if op == "$counterAgg" {
                    crate::aggregate::NativeAccState::CounterEvents(events.clone())
                } else {
                    crate::aggregate::NativeAccState::GaugeEvents(events.clone())
                };
            }
        }
        let encoded = serde_json::to_vec(&states)?;
        materialized.push((bucket, encoded));
        done += 1;
        if done.is_multiple_of(256) {
            progress(done, total);
        }
    }
    rtxn.commit()?;
    let path = projection_group_path(env, hash, 0);
    let tmp = path.with_extension("tmp");
    {
        use std::io::Write as _;
        let mut out = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
        for (bucket, encoded) in &materialized {
            out.write_all(&bucket.to_le_bytes())?;
            out.write_all(&(encoded.len() as u32).to_le_bytes())?;
            out.write_all(encoded)?;
        }
        out.flush()?;
    }
    std::fs::rename(tmp, &path)?;
    progress(materialized.len(), total.max(materialized.len()));
    Ok(materialized.len())
}

pub(crate) fn read_native_group_states(
    env: &Env,
    name: &str,
    group_spec: &Value,
) -> Result<Option<Vec<crate::aggregate::NativeGroupState>>> {
    if typed_group_plan(group_spec).is_some() {
        return Ok(None);
    }
    let path = projection_group_path(env, projection_group_hash(name, group_spec), 0);
    if !path.exists() {
        return Ok(None);
    }
    use std::io::Read as _;
    let mut input = std::io::BufReader::new(std::fs::File::open(path)?);
    let mut states = Vec::new();
    loop {
        let mut bucket = [0u8; 8];
        match input.read_exact(&mut bucket) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error.into()),
        }
        let mut len = [0u8; 4];
        input.read_exact(&mut len)?;
        let mut encoded = vec![0u8; u32::from_le_bytes(len) as usize];
        input.read_exact(&mut encoded)?;
        let mut part: Vec<crate::aggregate::NativeGroupState> = serde_json::from_slice(&encoded)?;
        states.append(&mut part);
    }
    Ok(Some(states))
}

fn load_partial_map(path: &std::path::Path) -> Result<HashMap<u64, Vec<SidePartial>>> {
    use std::io::Read as _;
    let mut input = std::io::BufReader::new(std::fs::File::open(path)?);
    let mut map = HashMap::new();
    loop {
        let mut bucket = [0u8; 8];
        match input.read_exact(&mut bucket) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error.into()),
        }
        let mut len = [0u8; 4];
        input.read_exact(&mut len)?;
        let mut encoded = vec![0u8; u32::from_le_bytes(len) as usize];
        input.read_exact(&mut encoded)?;
        if let Ok(partials) = bincode::deserialize::<Vec<SidePartial>>(&encoded) {
            map.insert(u64::from_le_bytes(bucket), partials);
        }
    }
    Ok(map)
}

fn write_partial_map(path: &std::path::Path, map: &HashMap<u64, Vec<SidePartial>>) -> Result<()> {
    use std::io::Write as _;
    let tmp = path.with_extension("tmp");
    let mut out = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
    let mut keys: Vec<u64> = map.keys().copied().collect();
    keys.sort_unstable();
    for bucket in keys {
        let encoded = bincode::serialize(&map[&bucket])
            .map_err(|error| Error::JsonFast(error.to_string()))?;
        out.write_all(&bucket.to_le_bytes())?;
        out.write_all(&(encoded.len() as u32).to_le_bytes())?;
        out.write_all(&encoded)?;
    }
    out.flush()?;
    std::fs::rename(tmp, path)?;
    Ok(())
}

fn typed_partials_for_docs(
    plan: &TypedPlan,
    docs: Vec<Map<String, Value>>,
) -> Result<Vec<SidePartial>> {
    let mut groups: HashMap<String, TypedGroup> = HashMap::new();
    let mut scratch = String::new();
    for doc in docs {
        let document = Value::Object(doc);
        let key_value = value_at(&document, &plan.id).unwrap_or(&Value::Null);
        let key_text = typed_key(key_value, &mut scratch)
            .map(str::to_owned)
            .unwrap_or_else(|| "#null".into());
        let entry = groups.entry(key_text).or_insert_with(|| TypedGroup {
            key: key_value.clone(),
            fields: plan
                .fields
                .iter()
                .map(|field| TypedField {
                    name: field.name.clone(),
                    path: field.path.clone(),
                    second_path: field.second_path.clone(),
                    acc: field.acc.clone(),
                })
                .collect(),
        });
        for field in &mut entry.fields {
            let value = field
                .path
                .as_ref()
                .and_then(|path| value_at(&document, path));
            let second = field
                .second_path
                .as_ref()
                .and_then(|path| value_at(&document, path));
            let id = value_at(&document, &plan.id)
                .unwrap_or(&Value::Null)
                .clone();
            match &mut field.acc {
                TypedAcc::Count(count) => *count = count.saturating_add(1),
                TypedAcc::Sum(sum) => {
                    if let Some(value) = value {
                        sum.add(value);
                    }
                }
                TypedAcc::Avg { sum, count } => {
                    if let Some(value) = value {
                        if crate::numeric::as_f64(value).is_some() {
                            sum.add(value);
                            *count = count.saturating_add(1);
                        }
                    }
                }
                TypedAcc::Min(current) => {
                    if let Some(value) = value {
                        if !value.is_null()
                            && current.as_ref().is_none_or(|old| {
                                crate::collection::compare_values(Some(value), Some(old), false)
                                    == Ordering::Less
                            })
                        {
                            *current = Some(value.clone());
                        }
                    }
                }
                TypedAcc::Max(current) => {
                    if let Some(value) = value {
                        if !value.is_null()
                            && current.as_ref().is_none_or(|old| {
                                crate::collection::compare_values(Some(value), Some(old), false)
                                    == Ordering::Greater
                            })
                        {
                            *current = Some(value.clone());
                        }
                    }
                }
                TypedAcc::First {
                    seen,
                    id: current_id,
                    value: current,
                } => {
                    let take = if !*seen {
                        true
                    } else {
                        match (current_id.as_ref(), Some(&id)) {
                            (Some(left), Some(right)) => {
                                crate::collection::compare_values(Some(right), Some(left), false)
                                    == Ordering::Less
                            }
                            (None, _) => true,
                            _ => false,
                        }
                    };
                    if take {
                        *seen = true;
                        *current_id = Some(id.clone());
                        *current = value.cloned().unwrap_or(Value::Null);
                    }
                }
                TypedAcc::Last {
                    id: current_id,
                    value: current,
                } => {
                    let take = match (current_id.as_ref(), Some(&id)) {
                        (Some(left), Some(right)) => {
                            crate::collection::compare_values(Some(right), Some(left), false)
                                == Ordering::Greater
                        }
                        (None, _) => true,
                        _ => false,
                    };
                    if take {
                        *current_id = Some(id.clone());
                        *current = value.cloned().unwrap_or(Value::Null);
                    }
                }
                TypedAcc::StdDev {
                    count, mean, m2, ..
                } => {
                    if let Some(value) = value.and_then(crate::numeric::as_f64) {
                        if value.is_finite() {
                            *count += 1;
                            let delta = value - *mean;
                            *mean += delta / *count as f64;
                            *m2 += delta * (value - *mean);
                        }
                    }
                }
                TypedAcc::Vwap { weighted, volume } => {
                    let price = value.and_then(crate::numeric::as_f64);
                    let quantity = second.and_then(crate::numeric::as_f64);
                    if let (Some(price), Some(quantity)) = (price, quantity) {
                        if price.is_finite() && quantity.is_finite() {
                            *weighted += price * quantity;
                            *volume += quantity;
                        }
                    }
                }
                TypedAcc::PairStats {
                    count,
                    sum_x,
                    sum_y,
                    sum_xx,
                    sum_yy,
                    sum_xy,
                    ..
                } => {
                    let x = value.and_then(crate::numeric::as_f64);
                    let y = second.and_then(crate::numeric::as_f64);
                    if let (Some(x), Some(y)) = (x, y) {
                        if x.is_finite() && y.is_finite() {
                            *count += 1;
                            *sum_x += x;
                            *sum_y += y;
                            *sum_xx += x * x;
                            *sum_yy += y * y;
                            *sum_xy += x * y;
                        }
                    }
                }
            }
        }
    }
    groups.values().map(group_to_partial).collect()
}

fn all_bucket_keys(
    env: &Env,
    name: &str,
    db: &Database<Bytes, Bytes>,
    rtxn: &RoTxn<'_>,
) -> Result<Vec<u64>> {
    let source = bucket_source(env, name, db, rtxn)?;
    let mut keys = Vec::new();
    for item in source.lmdb.iter()? {
        keys.push(item?.0);
    }
    keys.extend(source.segments.keys());
    keys.sort_unstable();
    keys.dedup();
    Ok(keys)
}

#[allow(clippy::too_many_arguments)]
fn fast_filtered_group_partial(
    env: &Env,
    name: &str,
    group_spec: &Value,
    filter: &Value,
    snapshot: usize,
    db: &Database<Bytes, Bytes>,
    rtxn: &RoTxn<'_>,
    overlays: &HashMap<Locator, Map<String, Value>>,
    deleted: &HashSet<Locator>,
) -> Result<Option<Vec<Value>>> {
    if filter.as_object().is_none() {
        return Ok(None);
    }
    let Some(plan) = typed_group_plan(group_spec) else {
        return Ok(None);
    };
    let path = filtered_group_path(env, filtered_group_hash(name, group_spec, filter));
    if !path.exists() {
        return Ok(None);
    }
    for prefix in [KEY_OPEN_ROW, KEY_OPEN_DOC, KEY_RAW_DOC] {
        if db
            .prefix_iter(rtxn, &[prefix][..])?
            .next()
            .transpose()?
            .is_some()
        {
            return Ok(None);
        }
    }
    let _ = snapshot;
    let mut partials = load_partial_map(&path)?;
    let keys = all_bucket_keys(env, name, db, rtxn)?;
    let mut dirty: HashSet<u64> = HashSet::new();
    dirty.extend(overlays.keys().map(|locator| locator.0));
    dirty.extend(deleted.iter().map(|locator| locator.0));
    for bucket in &keys {
        if !partials.contains_key(bucket) {
            dirty.insert(*bucket);
        }
    }
    for bucket in dirty {
        let Some(raw) = bucket_get(env, name, db, rtxn, bucket)? else {
            partials.remove(&bucket);
            continue;
        };
        let docs = decode_bucket(&raw)?;
        let filtered: Vec<Map<String, Value>> = docs
            .into_iter()
            .enumerate()
            .filter_map(|(row, doc)| {
                let locator = (bucket, row as u32);
                if deleted.contains(&locator) {
                    return None;
                }
                let doc = overlays.get(&locator).cloned().unwrap_or(doc);
                let value = Value::Object(doc.clone());
                if crate::query::matcher::matches(&value, filter) {
                    Some(doc)
                } else {
                    None
                }
            })
            .collect();
        let next = typed_partials_for_docs(&plan, filtered)?;
        if next.is_empty() {
            partials.remove(&bucket);
        } else {
            partials.insert(bucket, next);
        }
    }
    let mut groups: HashMap<String, TypedGroup> = HashMap::new();
    let mut scratch = String::new();
    let mut buckets: Vec<u64> = partials.keys().copied().collect();
    buckets.sort_unstable();
    for bucket in buckets {
        for partial in partials.remove(&bucket).unwrap_or_default() {
            let key_text = typed_key_side(&partial.key, &mut scratch)
                .map(str::to_owned)
                .unwrap_or_else(|| "#null".into());
            let incoming = partial_to_group(partial, &plan);
            match groups.entry(key_text) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    merge_typed_group(entry.get_mut(), incoming)?;
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(incoming);
                }
            }
        }
    }
    typed_group_finish(&plan, groups).map(Some)
}

/// Answers a filtered `$group` from filtered group sidecars of every shard.
///
/// Partial states are merged across shards before finishing, so mergeable
/// accumulators (count, sum, avg, min, max, first, last, stddev, vwap and the
/// pair statistics) stay exact. Returns `None` when any shard has no sidecar or
/// the group cannot be represented by typed partials.
pub(crate) fn filtered_group_across_shards(
    shards: &[(&Env, &str)],
    group_spec: &Value,
    filter: &Value,
) -> Result<Option<Vec<Value>>> {
    let Some(plan) = typed_group_plan(group_spec) else {
        return Ok(None);
    };
    let empty_filter =
        filter.is_null() || filter.as_object().is_some_and(|object| object.is_empty());
    if empty_filter {
        return Ok(None);
    }
    let mut merged: HashMap<String, TypedGroup> = HashMap::new();
    let mut scratch = String::new();
    for (env, name) in shards {
        let path = filtered_group_path(env, filtered_group_hash(name, group_spec, filter));
        if !path.exists() {
            return Ok(None);
        }
        let mut partials = load_partial_map(&path)?;
        let mut buckets: Vec<u64> = partials.keys().copied().collect();
        buckets.sort_unstable();
        for bucket in buckets {
            for partial in partials.remove(&bucket).unwrap_or_default() {
                let key_text = typed_key_side(&partial.key, &mut scratch)
                    .map(str::to_owned)
                    .unwrap_or_else(|| "#null".into());
                let incoming = partial_to_group(partial, &plan);
                match merged.entry(key_text) {
                    std::collections::hash_map::Entry::Occupied(mut entry) => {
                        merge_typed_group(entry.get_mut(), incoming)?;
                    }
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        entry.insert(incoming);
                    }
                }
            }
        }
    }
    typed_group_finish(&plan, merged).map(Some)
}

#[allow(clippy::too_many_arguments)]
fn fast_group_partial(
    env: &Env,
    name: &str,
    group_spec: &Value,
    filter: &Value,
    snapshot: usize,
    _workers: usize,
    db: &Database<Bytes, Bytes>,
    rtxn: &RoTxn<'_>,
    overlays: &HashMap<Locator, Map<String, Value>>,
    deleted: &HashSet<Locator>,
) -> Result<Option<Vec<Value>>> {
    if !filter.is_null() && !filter.as_object().is_some_and(|object| object.is_empty()) {
        return Ok(None);
    }
    let Some(plan) = typed_group_plan(group_spec) else {
        return Ok(None);
    };
    let path = projection_group_path(env, projection_group_hash(name, group_spec), snapshot);
    if !path.exists() {
        return Ok(None);
    }
    for prefix in [KEY_OPEN_ROW, KEY_OPEN_DOC, KEY_RAW_DOC] {
        if db
            .prefix_iter(rtxn, &[prefix][..])?
            .next()
            .transpose()?
            .is_some()
        {
            return Ok(None);
        }
    }
    let mut partials = load_partial_map(&path)?;
    let keys = all_bucket_keys(env, name, db, rtxn)?;
    let mut dirty: HashSet<u64> = HashSet::new();
    dirty.extend(overlays.keys().map(|locator| locator.0));
    dirty.extend(deleted.iter().map(|locator| locator.0));
    for bucket in &keys {
        if !partials.contains_key(bucket) {
            dirty.insert(*bucket);
        }
    }
    let mut changed = false;
    for bucket in dirty {
        let Some(raw) = bucket_get(env, name, db, rtxn, bucket)? else {
            partials.remove(&bucket);
            changed = true;
            continue;
        };
        let docs = decode_bucket(&raw)?;
        let filtered: Vec<Map<String, Value>> = docs
            .into_iter()
            .enumerate()
            .filter_map(|(row, doc)| {
                let locator = (bucket, row as u32);
                if deleted.contains(&locator) {
                    None
                } else {
                    Some(overlays.get(&locator).cloned().unwrap_or(doc))
                }
            })
            .collect();
        let next = typed_partials_for_docs(&plan, filtered)?;
        if next.is_empty() {
            partials.remove(&bucket);
        } else {
            partials.insert(bucket, next);
        }
        changed = true;
    }
    if changed {
        write_partial_map(&path, &partials)?;
    }
    let mut groups: HashMap<String, TypedGroup> = HashMap::new();
    let mut scratch = String::new();
    let mut buckets: Vec<u64> = partials.keys().copied().collect();
    buckets.sort_unstable();
    for bucket in buckets {
        for partial in partials.remove(&bucket).unwrap_or_default() {
            let key_text = typed_key_side(&partial.key, &mut scratch)
                .map(str::to_owned)
                .unwrap_or_else(|| "#null".into());
            let incoming = partial_to_group(partial, &plan);
            match groups.entry(key_text) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    merge_typed_group(entry.get_mut(), incoming)?;
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(incoming);
                }
            }
        }
    }
    typed_group_finish(&plan, groups).map(Some)
}

fn decode_bucket_columns(data: &[u8], wanted: &[Vec<String>]) -> Result<Option<DecodedColumnRows>> {
    if data.starts_with(WRITE_MAGIC) {
        return Ok(None);
    }
    let (_block_rows, rows, mut pos) = decode_bucket_header(data)?;
    let columns = get_uvarint(data, &mut pos)? as usize;
    let mut out: Vec<Vec<Option<Value>>> = wanted.iter().map(|_| vec![None; rows]).collect();
    for _ in 0..columns {
        let name = std::str::from_utf8(get_bytes(data, &mut pos)?)
            .map_err(|_| corrupt("field name is not UTF-8"))?
            .to_string();
        let blocks = get_uvarint(data, &mut pos)? as usize;
        let parts: Vec<String> = serde_json::from_str(&name)?;
        let target = wanted
            .iter()
            .enumerate()
            .filter(|(_, path)| parts.starts_with(path))
            .max_by_key(|(_, path)| path.len())
            .map(|(index, _)| index);
        let target_len = target.map(|index| wanted[index].len());
        let mut row = 0usize;
        for _ in 0..blocks {
            let blob = get_bytes(data, &mut pos)?;
            let Some(target) = target else { continue };
            let mut block_pos = 0;
            let column = decode_column(blob, &mut block_pos)?;
            if column.field != name {
                return Err(corrupt("column field mismatch"));
            }
            let len = column.values.len();
            let end = row.saturating_add(len);
            if end > rows {
                return Err(corrupt("column block exceeds row count"));
            }
            for (slot, value) in column.values.into_iter().enumerate() {
                let Some(value) = value else { continue };
                if parts.len() == target_len.expect("target path") {
                    out[target][row + slot] = Some(value);
                    continue;
                }
                let remaining = &parts[target_len.expect("target path")..];
                let entry = &mut out[target][row + slot];
                if entry.is_none() {
                    *entry = Some(Value::Object(Map::new()));
                }
                let Some(Value::Object(object)) = entry else {
                    return Err(corrupt("nested column target is not an object"));
                };
                set_path_parts(object, remaining, value)?;
            }
            row = end;
        }
        if target.is_some() && row != rows {
            return Err(corrupt("column blocks do not cover every row"));
        }
    }
    Ok(Some((rows, out)))
}

fn insert_column_candidate(
    best: &mut Vec<ColumnTopCandidate>,
    candidate: ColumnTopCandidate,
    sort: &[(String, i32)],
    want: usize,
) {
    let position = best
        .binary_search_by(|other| compare_column_candidates(other, &candidate, sort))
        .unwrap_or_else(|position| position);
    best.insert(position, candidate);
    if best.len() > want {
        best.truncate(want);
    }
}

fn filter_ts_bounds(filter: &Value) -> Option<(Option<i64>, Option<i64>)> {
    let value = filter.as_object()?.get("ts")?;
    let mut lower = None;
    let mut upper = None;
    if let Some(number) = value.as_i64() {
        lower = Some(number);
        upper = Some(number);
    } else {
        let object = value.as_object()?;
        for (op, limit) in object {
            let Some(limit) = limit.as_i64() else {
                continue;
            };
            match op.as_str() {
                "$gte" | "$gt" => lower = Some(lower.map_or(limit, |old: i64| old.max(limit))),
                "$lte" | "$lt" => upper = Some(upper.map_or(limit, |old: i64| old.min(limit))),
                "$eq" => {
                    lower = Some(limit);
                    upper = Some(limit);
                }
                _ => return None,
            }
        }
    }
    (lower.is_some() || upper.is_some()).then_some((lower, upper))
}

fn find_top_k_columns(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    query: &FindQuery,
) -> Result<Option<Vec<Value>>> {
    let Some(limit) = query.limit else {
        return Ok(None);
    };
    if limit == 0 {
        return Ok(Some(Vec::new()));
    }
    // A single top-level scalar equality filter can be evaluated directly
    // against the decoded column, so the common `status = "paid"` + sort
    // query stays bounded instead of decoding every full document.
    let filter_spec = if query.filter.is_null() {
        None
    } else if let Some(object) = query.filter.as_object() {
        if object.is_empty() {
            None
        } else if object.len() == 1 {
            let (field, expected) = object.iter().next().expect("one filter field");
            if field.contains('.')
                || expected.is_object()
                || expected.is_array()
                || expected.is_null()
            {
                return Ok(None);
            }
            Some((field.clone(), expected.clone()))
        } else {
            return Ok(None);
        }
    } else {
        return Ok(None);
    };
    if query.hint.is_some()
        || query.sort.is_empty()
        || query.sort.iter().any(|(field, _)| field.contains('.'))
    {
        return Ok(None);
    }
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Some(Vec::new()));
    };
    // Open/raw rows are not represented by this column-only plan. Overlays and
    // tombstones are handled explicitly below, so a recently updated bucket
    // does not force the expensive full-document fallback.
    for prefix in [&[KEY_OPEN_ROW][..], &[KEY_OPEN_DOC][..], &[KEY_RAW_DOC][..]] {
        if db.prefix_iter(rtxn, prefix)?.next().transpose()?.is_some() {
            return Ok(None);
        }
    }
    let mut overlays: HashMap<Locator, Map<String, Value>> = HashMap::new();
    let mut deleted: HashSet<Locator> = HashSet::new();
    for item in db.iter(rtxn)? {
        let (key, value) = item?;
        match key.first() {
            Some(&KEY_OVERLAY) => {
                if let Some(locator) = key_locator(key) {
                    overlays.insert(locator, serde_json::from_slice(value)?);
                }
            }
            Some(&KEY_DELETED) => {
                if let Some(locator) = key_locator(key) {
                    deleted.insert(locator);
                }
            }
            _ => {}
        }
    }
    let mut wanted: Vec<Vec<String>> = Vec::new();
    for (field, _) in &query.sort {
        let path = vec![field.clone()];
        if !wanted.contains(&path) {
            wanted.push(path);
        }
    }
    let id_path = vec!["_id".to_string()];
    if !wanted.contains(&id_path) {
        wanted.push(id_path.clone());
    }
    let id_index = wanted.iter().position(|path| path == &id_path).expect("id");
    let filter_index = filter_spec.as_ref().map(|(field, _)| {
        let path = vec![field.clone()];
        if !wanted.contains(&path) {
            wanted.push(path);
        }
        wanted
            .iter()
            .position(|candidate| candidate.len() == 1 && &candidate[0] == field)
            .expect("filter column")
    });
    let want = query.skip.saturating_add(limit);
    let mut blocks: Vec<RawBlock<'_>> = Vec::new();
    let source = bucket_source(env, name, &db, rtxn)?;
    let ts_bounds = filter_ts_bounds(&query.filter);
    for item in source.iter_buckets()? {
        let (bucket, value) = item?;
        if let (Some((lower, upper)), Some((min_ts, max_ts))) =
            (ts_bounds, source.ts_bounds(bucket))
        {
            if lower.is_some_and(|limit| max_ts < limit)
                || upper.is_some_and(|limit| min_ts > limit)
            {
                continue;
            }
        }
        blocks.push(RawBlock::Bucket(bucket, value));
    }
    let process = |chunk: &[RawBlock<'_>]| -> Result<Vec<ColumnTopCandidate>> {
        let mut best: Vec<ColumnTopCandidate> = Vec::with_capacity(want.min(1024));
        for block in chunk {
            let RawBlock::Bucket(bucket, raw) = block else {
                continue;
            };
            let Some((rows, columns)) = decode_bucket_columns(raw, &wanted)? else {
                return Ok(Vec::new());
            };
            for row in 0..rows {
                let locator = (*bucket, row as u32);
                if deleted.contains(&locator) {
                    continue;
                }
                let overlay = overlays.get(&locator);
                if let (Some(index), Some((field, expected))) = (filter_index, filter_spec.as_ref())
                {
                    let value = overlay
                        .and_then(|doc| doc.get(field))
                        .or_else(|| columns[index][row].as_ref());
                    if value != Some(expected) {
                        continue;
                    }
                }
                let id_value = overlay
                    .and_then(|doc| doc.get("_id"))
                    .or_else(|| columns[id_index][row].as_ref());
                let Some(id) = id_value.and_then(crate::id::key_from_value) else {
                    continue;
                };
                if overlay.is_none() && best.len() >= want {
                    let worst = best.last().expect("non-empty");
                    if compare_column_row(&columns, row, &id, worst, &query.sort) != Ordering::Less
                    {
                        continue;
                    }
                }
                let values = if let Some(doc) = overlay {
                    query
                        .sort
                        .iter()
                        .map(|(field, _)| doc.get(field).cloned())
                        .collect()
                } else {
                    (0..query.sort.len())
                        .map(|index| columns[index][row].clone())
                        .collect()
                };
                let candidate = ColumnTopCandidate {
                    id: id.clone(),
                    values,
                };
                insert_column_candidate(&mut best, candidate, &query.sort, want);
            }
        }
        Ok(best)
    };
    let workers = crate::collection::scan_workers().min(blocks.len().max(1));
    let best = if workers <= 1 || blocks.len() < 2 {
        process(&blocks)?
    } else {
        let results = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for (start, end) in balanced_ranges(&blocks, workers) {
                let chunk = &blocks[start..end];
                handles.push(scope.spawn(move || process(chunk)));
            }
            handles
                .into_iter()
                .map(|handle| {
                    handle.join().unwrap_or_else(|_| {
                        Err(Error::Query("columnar top-k worker panicked".into()))
                    })
                })
                .collect::<Vec<_>>()
        });
        let mut merged = Vec::new();
        for part in results {
            for candidate in part? {
                insert_column_candidate(&mut merged, candidate, &query.sort, want);
            }
        }
        merged
    };
    let selected: Vec<_> = best.into_iter().skip(query.skip).take(limit).collect();
    let ids: Vec<String> = selected
        .iter()
        .map(|candidate| candidate.id.clone())
        .collect();
    let docs = find_many_by_ids(rtxn, env, name, &ids)?;
    let mut out = Vec::with_capacity(limit);
    for candidate in selected {
        let Some(doc) = docs.get(&candidate.id) else {
            continue;
        };
        out.push(project_document(doc, query.projection.as_ref()));
    }
    Ok(Some(out))
}

fn find_projected_parallel(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    query: &FindQuery,
) -> Result<Option<Vec<Value>>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Some(Vec::new()));
    };
    let mut overlays: HashMap<Locator, Map<String, Value>> = HashMap::new();
    let mut deleted: HashSet<Locator> = HashSet::new();
    for item in db.prefix_iter(rtxn, &[KEY_OVERLAY][..])? {
        let (key, value) = item?;
        if let Some(locator) = key_locator(key) {
            overlays.insert(locator, serde_json::from_slice(value)?);
        }
    }
    for item in db.prefix_iter(rtxn, &[KEY_DELETED][..])? {
        let (key, _) = item?;
        if let Some(locator) = key_locator(key) {
            deleted.insert(locator);
        }
    }
    let dirty: HashSet<u64> = overlays
        .keys()
        .chain(deleted.iter())
        .map(|locator| locator.0)
        .collect();
    if !dirty.is_empty() {
        // The projected top-k path does not yet reproduce full-document
        // tie/order semantics with overlays; use the general find path.
        return Ok(None);
    }
    let Some(limit) = query.limit else {
        return Ok(None);
    };
    let want = query.skip.saturating_add(limit);
    if want == 0 {
        return Ok(Some(Vec::new()));
    }
    let paths = projected_find_paths(query);
    let mut blocks: Vec<RawBlock<'_>> = Vec::new();
    let source = bucket_source(env, name, &db, rtxn)?;
    let ts_bounds = filter_ts_bounds(&query.filter);
    for item in source.iter_buckets()? {
        let (bucket, value) = item?;
        if let (Some((lower, upper)), Some((min_ts, max_ts))) =
            (ts_bounds, source.ts_bounds(bucket))
        {
            if lower.is_some_and(|limit| max_ts < limit)
                || upper.is_some_and(|limit| min_ts > limit)
            {
                continue;
            }
        }
        blocks.push(RawBlock::Bucket(bucket, value));
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_ROW][..])? {
        let (key, value) = item?;
        if let Some(locator) = key_locator(key) {
            blocks.push(RawBlock::Open(locator, value));
        }
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_DOC][..])? {
        let (_, value) = item?;
        let (locator, encoded) = decode_open_doc(value)?;
        blocks.push(RawBlock::Open(locator, encoded));
    }
    for item in db.prefix_iter(rtxn, &[KEY_RAW_DOC][..])? {
        let (key, value) = item?;
        if key.len() != 9 {
            return Err(corrupt("malformed raw document key"));
        }
        let bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
        blocks.push(RawBlock::Open((bucket, 0), value));
    }
    if blocks.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let workers = crate::collection::scan_workers().min(blocks.len());
    let filter = &query.filter;
    let sort = &query.sort;
    let simple_eq = simple_top_level_eq(filter);
    let all_top_level = paths.iter().all(|path| path.len() == 1);
    let simple_sort = (simple_eq.is_some() && sort.len() == 1 && !sort[0].0.contains('.'))
        .then(|| (sort[0].0.as_str(), sort[0].1 < 0));
    let process = |chunk: &[RawBlock<'_>]| -> Result<Vec<Value>> {
        let mut candidates = Vec::new();
        let mut top = Vec::new();
        let mut worst: Option<Value> = None;
        for block in chunk {
            match block {
                RawBlock::Bucket(bucket, raw) if !raw.starts_with(WRITE_MAGIC) => {
                    if dirty.contains(bucket) {
                        for (row, doc) in decode_bucket(raw)?.into_iter().enumerate() {
                            let locator = (*bucket, row as u32);
                            if deleted.contains(&locator) {
                                continue;
                            }
                            let doc = overlays.get(&locator).cloned().unwrap_or(doc);
                            let value = Value::Object(doc);
                            if crate::query::matcher::matches(&value, filter) {
                                candidates.push(value);
                            }
                        }
                    } else {
                        let quick = if all_top_level { simple_eq } else { None };
                        if let Some((field, expected)) = quick {
                            let threshold = simple_sort
                                .as_ref()
                                .map(|(field, descending)| (*field, *descending, worst.as_ref()));
                            for doc in
                                decode_bucket_projected_eq(raw, &paths, field, expected, threshold)?
                            {
                                candidates.push(Value::Object(doc));
                            }
                            if let Some((sort_field, _)) = simple_sort {
                                if !candidates.is_empty() {
                                    sort_candidates_by_id(&mut candidates);
                                    top = crate::collection::top_k_docs(
                                        top.drain(..).chain(candidates.drain(..)),
                                        sort,
                                        want,
                                    );
                                    worst = (top.len() >= want)
                                        .then(|| {
                                            top.last().and_then(|doc| doc.get(sort_field)).cloned()
                                        })
                                        .flatten();
                                }
                            }
                        } else {
                            for doc in decode_bucket_projected(raw, &paths)? {
                                let value = Value::Object(doc);
                                if crate::query::matcher::matches(&value, filter) {
                                    candidates.push(value);
                                }
                            }
                        }
                    }
                }
                RawBlock::Bucket(bucket, raw) => {
                    for (row, doc) in decode_bucket(raw)?.into_iter().enumerate() {
                        let locator = (*bucket, row as u32);
                        if deleted.contains(&locator) {
                            continue;
                        }
                        let doc = overlays.get(&locator).cloned().unwrap_or(doc);
                        let value = Value::Object(doc);
                        if crate::query::matcher::matches(&value, filter) {
                            candidates.push(value);
                        }
                    }
                }
                RawBlock::Open(_, raw) => {
                    let value: Value = serde_json::from_slice(raw)?;
                    if crate::query::matcher::matches(&value, filter) {
                        candidates.push(value);
                    }
                }
            }
            if candidates.len() >= 10_000 {
                sort_candidates_by_id(&mut candidates);
                top = crate::collection::top_k_docs(
                    top.drain(..).chain(candidates.drain(..)),
                    sort,
                    want,
                );
            }
        }
        if !candidates.is_empty() {
            sort_candidates_by_id(&mut candidates);
            top = crate::collection::top_k_docs(
                top.drain(..).chain(candidates.drain(..)),
                sort,
                want,
            );
        }
        Ok(top)
    };
    let mut top = if workers <= 1 {
        process(&blocks)?
    } else {
        let ranges = balanced_ranges(&blocks, workers);
        let results = std::thread::scope(|scope| {
            let handles: Vec<_> = ranges
                .into_iter()
                .map(|(start, end)| {
                    let chunk = &blocks[start..end];
                    scope.spawn(move || process(chunk))
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| {
                    handle.join().unwrap_or_else(|_| {
                        Err(Error::Query("columnar find worker panicked".into()))
                    })
                })
                .collect::<Vec<_>>()
        });
        let mut merged = Vec::new();
        for result in results {
            merged = crate::collection::top_k_docs(merged.into_iter().chain(result?), sort, want);
        }
        merged
    };
    top.truncate(want);
    let mut out = Vec::with_capacity(top.len());
    for partial in top {
        let Some(id) = partial.get("_id").and_then(crate::id::key_from_value) else {
            continue;
        };
        let Some(doc) = find_by_id(rtxn, env, name, &id)? else {
            continue;
        };
        out.push(project_document(&doc, query.projection.as_ref()));
    }
    Ok(Some(out.into_iter().skip(query.skip).take(limit).collect()))
}

/// Cached decoded payloads for the first few physical buckets. Reused by
/// repeated natural-order limit reads (`find_one`, paged finds, and
/// aggregation prefixes that share the same leading range).
const FIND_CACHE_BUCKETS: usize = 24;

#[derive(Default)]
pub struct FindBucketCache {
    generation: u64,
    segment_generation: u64,
    buckets: Vec<(u64, Vec<Value>, bool)>,
}

/// Sequential bounded scan used when a limit is present and the collection has
/// raw/open/deleted rows (so the pure natural-limit cache cannot be used).
///
/// It decodes one bucket at a time, applies deletes/overlays, and stops as soon
/// as `skip + limit` visible rows have been emitted. Memory is O(one bucket +
/// limit), not O(collection size).
fn projection_paths(projection: Option<&Value>) -> Option<Vec<Vec<String>>> {
    fn collect(prefix: Vec<String>, value: &Value, out: &mut Vec<Vec<String>>) -> bool {
        let Some(object) = value.as_object() else {
            return true;
        };
        for (key, child) in object {
            let mut path = prefix.clone();
            path.push(key.clone());
            match child {
                Value::Object(_) => {
                    if !collect(path, child, out) {
                        return false;
                    }
                }
                Value::Bool(true) | Value::Number(_) => out.push(path),
                _ => return false,
            }
        }
        true
    }
    let projection = projection?;
    let mut out = Vec::new();
    if !collect(Vec::new(), projection, &mut out) || out.is_empty() {
        None
    } else {
        Some(out)
    }
}

pub(crate) fn find_limited_sequential(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    query: &FindQuery,
) -> Result<Option<Vec<Value>>> {
    let Some(limit) = query.limit else {
        return Ok(None);
    };
    if limit == 0 {
        return Ok(Some(Vec::new()));
    }
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Some(Vec::new()));
    };
    let wanted = projection_paths(query.projection.as_ref());
    let mut overlays: HashMap<Locator, Map<String, Value>> = HashMap::new();
    let mut deleted: HashSet<Locator> = HashSet::new();
    for item in db.prefix_iter(rtxn, &[KEY_OVERLAY][..])? {
        let (key, value) = item?;
        if let Some(locator) = key_locator(key) {
            overlays.insert(locator, serde_json::from_slice(value)?);
        }
    }
    for item in db.prefix_iter(rtxn, &[KEY_DELETED][..])? {
        let (key, _) = item?;
        if let Some(locator) = key_locator(key) {
            deleted.insert(locator);
        }
    }
    let mut skip = query.skip;
    let mut out = Vec::with_capacity(limit.min(1024));
    let filter = &query.filter;
    let done = std::cell::Cell::new(false);
    let mut emit = |locator: Locator, mut doc: Map<String, Value>| -> Result<()> {
        if done.get() {
            return Ok(());
        }
        if deleted.contains(&locator) {
            return Ok(());
        }
        if let Some(overlay) = overlays.get(&locator) {
            doc = overlay.clone();
        }
        let value = Value::Object(doc);
        if !crate::query::matcher::matches(&value, filter) {
            return Ok(());
        }
        if skip > 0 {
            skip -= 1;
            return Ok(());
        }
        out.push(project_document(&value, query.projection.as_ref()));
        if out.len() >= limit {
            done.set(true);
        }
        Ok(())
    };
    let source = bucket_source(env, name, &db, rtxn)?;
    for item in source.iter_buckets()? {
        if done.get() {
            break;
        }
        let (bucket, value) = item?;
        if value.starts_with(WRITE_MAGIC) {
            visit_block(&RawBlock::Bucket(bucket, value), None, |locator, doc| {
                emit(locator, doc)
            })?;
            continue;
        }
        // A finite limit only needs the first rows of a bucket. Decoding every
        // row makes `find({}, limit)` cost O(bucket) instead of O(limit): on a
        // 76-column 100M shard one bucket is ~11 ms of column work for 10
        // requested rows. Decode what the limit can consume and grow
        // geometrically when a filter or a tombstone skips rows.
        let total_rows = bucket_row_count(&value)?;
        if total_rows == 0 {
            continue;
        }
        let mut take = query.skip.saturating_add(limit).clamp(1, total_rows);
        loop {
            if done.get() {
                break;
            }
            let docs = if let Some(paths) = &wanted {
                if take == total_rows {
                    decode_bucket_projected(&value, paths)?
                } else {
                    decode_bucket_limited(&value, take)?
                }
            } else {
                decode_bucket_limited(&value, take)?
            };
            let produced = docs.len();
            for (row, doc) in docs.into_iter().enumerate() {
                if done.get() {
                    break;
                }
                emit((bucket, row as u32), doc)?;
            }
            if done.get() || produced < take || take >= total_rows {
                break;
            }
            take = take.saturating_mul(2).min(total_rows);
        }
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_ROW][..])? {
        if done.get() {
            break;
        }
        let (key, value) = item?;
        let Some(locator) = key_locator(key) else {
            continue;
        };
        visit_block(&RawBlock::Open(locator, value), None, |locator, doc| {
            emit(locator, doc)
        })?;
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_DOC][..])? {
        if done.get() {
            break;
        }
        let (_, value) = item?;
        let (locator, encoded) = decode_open_doc(value)?;
        visit_block(&RawBlock::Open(locator, encoded), None, |locator, doc| {
            emit(locator, doc)
        })?;
    }
    for item in db.prefix_iter(rtxn, &[KEY_RAW_DOC][..])? {
        if done.get() {
            break;
        }
        let (key, value) = item?;
        if key.len() != 9 {
            return Err(corrupt("malformed raw document key"));
        }
        let bucket = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
        visit_block(&RawBlock::Open((bucket, 0), value), None, |locator, doc| {
            emit(locator, doc)
        })?;
    }
    Ok(Some(out))
}

/// Natural-order limit scan. Buckets are normally appended in `_id` order; a
/// small `find`/`find_one` can stop after the first matching bucket instead of
/// materializing the whole collection. Documents inside a bucket are sorted by
/// `_id` so a single multi-document bucket still matches the standard order.
pub fn find_natural_limit_cached(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    query: &FindQuery,
    cache: &mut FindBucketCache,
    generation: u64,
) -> Result<Option<Vec<Value>>> {
    let Some(limit) = query.limit else {
        return Ok(None);
    };
    if limit == 0 {
        return Ok(Some(Vec::new()));
    }
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Some(Vec::new()));
    };
    if db.prefix_iter(rtxn, &[KEY_OVERLAY][..])?.next().is_some()
        || db.prefix_iter(rtxn, &[KEY_DELETED][..])?.next().is_some()
    {
        return Ok(None);
    }
    let persisted_generation = segment_generation(&db, rtxn)?;
    if cache.generation != generation || cache.segment_generation != persisted_generation {
        cache.generation = generation;
        cache.segment_generation = persisted_generation;
        cache.buckets.clear();
    }
    let mut skip = query.skip;
    let mut out = Vec::with_capacity(limit.min(1024));
    let filter = &query.filter;
    let empty_filter =
        filter.is_null() || filter.as_object().is_some_and(|object| object.is_empty());
    let prefix_read = empty_filter && skip == 0;
    let emit = |docs: &[Value], skip: &mut usize, out: &mut Vec<Value>| -> bool {
        for doc in docs {
            if !crate::query::matcher::matches(doc, filter) {
                continue;
            }
            if *skip > 0 {
                *skip -= 1;
                continue;
            }
            out.push(project_document(doc, query.projection.as_ref()));
            if out.len() >= limit {
                return true;
            }
        }
        false
    };
    let sort_ids = |docs: &mut Vec<Value>| {
        let key = |doc: &Value| doc.get("_id").and_then(crate::id::key_from_value);
        if !docs.is_sorted_by(|a, b| key(a).cmp(&key(b)).is_le()) {
            docs.sort_by_key(key);
        }
    };
    let source = bucket_source(env, name, &db, rtxn)?;
    for item in source.iter_buckets()? {
        let (bucket, value) = item?;
        if let Some((cached, complete)) = cache
            .buckets
            .iter()
            .find(|(cached_bucket, docs, _)| *cached_bucket == bucket && !docs.is_empty())
            .map(|(_, docs, complete)| (docs, *complete))
        {
            let enough = !prefix_read
                || complete
                || cached.len() >= limit.saturating_sub(out.len()).saturating_add(skip);
            if enough {
                if emit(cached, &mut skip, &mut out) {
                    return Ok(Some(out));
                }
                continue;
            }
        }
        let total_rows = bucket_row_count(&value)?;
        let mut docs: Vec<Value> = if prefix_read {
            decode_bucket_limited(&value, limit.saturating_sub(out.len()))?
        } else {
            decode_bucket(&value)?
        }
        .into_iter()
        .map(Value::Object)
        .collect();
        sort_ids(&mut docs);
        let complete = !prefix_read || docs.len() == total_rows;
        if let Some(index) = cache
            .buckets
            .iter()
            .position(|(cached_bucket, _, _)| *cached_bucket == bucket)
        {
            if docs.len() > cache.buckets[index].1.len() {
                cache.buckets[index].1 = docs;
                cache.buckets[index].2 = complete;
            } else if complete {
                cache.buckets[index].2 = true;
            }
            if emit(&cache.buckets[index].1, &mut skip, &mut out) {
                return Ok(Some(out));
            }
            continue;
        }
        if cache.buckets.len() < FIND_CACHE_BUCKETS {
            cache.buckets.push((bucket, docs, complete));
            let index = cache.buckets.len() - 1;
            if emit(&cache.buckets[index].1, &mut skip, &mut out) {
                return Ok(Some(out));
            }
            continue;
        }
        if emit(&docs, &mut skip, &mut out) {
            return Ok(Some(out));
        }
    }
    let mut open_docs = Vec::new();
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_ROW][..])? {
        let (_key, raw) = item?;
        open_docs.push(serde_json::from_slice::<Value>(raw)?);
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_DOC][..])? {
        let (_key, raw) = item?;
        open_docs.push(serde_json::from_slice::<Value>(decode_open_doc(raw)?.1)?);
    }
    for item in db.prefix_iter(rtxn, &[KEY_RAW_DOC][..])? {
        let (_key, raw) = item?;
        open_docs.push(serde_json::from_slice::<Value>(raw)?);
    }
    sort_ids(&mut open_docs);
    if emit(&open_docs, &mut skip, &mut out) {
        return Ok(Some(out));
    }
    Ok(Some(out))
}

pub fn find(rtxn: &RoTxn<'_>, env: &Env, name: &str, query: &FindQuery) -> Result<Vec<Value>> {
    if query.sort.is_empty() && query.limit.is_some() {
        let mut cache = FindBucketCache::default();
        if let Some(out) = find_natural_limit_cached(rtxn, env, name, query, &mut cache, 0)? {
            return Ok(out);
        }
        // Raw/open/deleted rows disable the fast natural-limit path. Do not
        // fall through to `find_parallel`, which collects every matching row
        // before sorting; stream in physical order and stop at skip + limit.
        if let Some(out) = find_limited_sequential(rtxn, env, name, query)? {
            return Ok(out);
        }
    }
    if query.sort.is_empty() {
        if query.limit.is_some() {
            let mut ordered = query.clone();
            ordered.sort = vec![("_id".to_string(), 1)];
            if let Some(out) = find_projected_parallel(rtxn, env, name, &ordered)? {
                return Ok(out);
            }
        }
        return find_parallel(rtxn, env, name, query);
    }
    if let Some(out) = find_top_k_columns(rtxn, env, name, query)? {
        return Ok(out);
    }
    if let Some(out) = find_projected_parallel(rtxn, env, name, query)? {
        return Ok(out);
    }
    find_visible(rtxn, env, name, query, &mut |_| Ok(true))
}

/// Runs a find query with an additional visibility predicate (TTL reads).
pub fn find_visible(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    query: &FindQuery,
    visible: &mut dyn FnMut(&Value) -> Result<bool>,
) -> Result<Vec<Value>> {
    if !query.sort.is_empty() && query.limit.is_some() {
        let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
            return Ok(Vec::new());
        };
        if db.stat(rtxn)?.entries > 1_000_000 {
            let limit = query.limit.unwrap_or(usize::MAX);
            let want = query.skip.saturating_add(limit);
            let mut chunk = Vec::with_capacity(100_000);
            let mut top: Vec<Value> = Vec::new();
            for_each(rtxn, env, name, |doc| {
                if !crate::query::matcher::matches(&doc, &query.filter) {
                    return Ok(());
                }
                if !visible(&doc)? {
                    return Ok(());
                }
                chunk.push(doc);
                if chunk.len() >= 10_000 {
                    chunk.sort_by(|a, b| {
                        a.get("_id")
                            .and_then(crate::id::key_from_value)
                            .cmp(&b.get("_id").and_then(crate::id::key_from_value))
                    });
                    top = crate::collection::top_k_docs(
                        top.drain(..).chain(chunk.drain(..)),
                        &query.sort,
                        want,
                    );
                }
                Ok(())
            })?;
            if !chunk.is_empty() {
                chunk.sort_by(|a, b| {
                    a.get("_id")
                        .and_then(crate::id::key_from_value)
                        .cmp(&b.get("_id").and_then(crate::id::key_from_value))
                });
                top = crate::collection::top_k_docs(
                    top.drain(..).chain(chunk.drain(..)),
                    &query.sort,
                    want,
                );
            }
            return Ok(top
                .into_iter()
                .skip(query.skip)
                .take(limit)
                .map(|doc| project_document(&doc, query.projection.as_ref()))
                .collect());
        }
    }
    let mut docs = all_docs(rtxn, env, name)?;
    let mut kept = Vec::with_capacity(docs.len());
    for doc in docs.drain(..) {
        if !crate::query::matcher::matches(&doc, &query.filter) {
            continue;
        }
        if !visible(&doc)? {
            continue;
        }
        kept.push(doc);
    }
    docs = kept;
    // Feed the TopK heap in the same canonical `_id` order as the standard
    // primary-key scan. The mixed-type comparator is intentionally not
    // transitive, so insertion order is observable for equal/incomparable keys.
    docs.sort_by(|a, b| {
        let left = a.get("_id").and_then(crate::id::key_from_value);
        let right = b.get("_id").and_then(crate::id::key_from_value);
        left.cmp(&right)
    });
    let limit = query.limit.unwrap_or(usize::MAX);
    if !query.sort.is_empty() {
        let want = query.skip.saturating_add(limit);
        docs = crate::collection::top_k_docs(docs, &query.sort, want);
    }
    Ok(docs
        .into_iter()
        .skip(query.skip)
        .take(limit)
        .map(|doc| project_document(&doc, query.projection.as_ref()))
        .collect())
}

/// A changed columnar row: `(id, old document, new document)`.
pub(crate) type ChangedRow = (String, Map<String, Value>, Map<String, Value>);

/// Candidate rows and an optional upsert document, produced without writing.
pub(crate) type UpdatePreview = (Vec<ChangedRow>, Option<Map<String, Value>>);

/// Updates matching documents. Returns the standard update outcome.
#[allow(clippy::too_many_arguments)]
pub fn update(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    settings: &Settings,
    filter: &Value,
    update: &Value,
    multi: bool,
    array_filters: &[Value],
    upsert: bool,
    default_id: Option<&Value>,
) -> Result<UpdateOutcome> {
    Ok(update_with_changes(
        wtxn,
        env,
        name,
        settings,
        filter,
        update,
        multi,
        array_filters,
        upsert,
        default_id,
    )?
    .0)
}

/// Updates matching documents and returns the rows that actually changed.
///
/// The collection layer uses the returned rows to keep indexes, history, TTL,
/// and graph entries in sync without re-querying candidates it did not modify.
#[allow(clippy::too_many_arguments)]
type PlannedProcessed = (Locator, Map<String, Value>, Vec<u8>, ChangedRow);

struct UpdatePlan {
    changes: Vec<(Locator, Map<String, Value>, Vec<u8>)>,
    changed: Vec<ChangedRow>,
    matched: usize,
    upsert: Option<Map<String, Value>>,
}

#[allow(clippy::too_many_arguments)]
fn plan_update(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    filter: &Value,
    update: &Value,
    multi: bool,
    array_filters: &[Value],
    upsert: bool,
    default_id: Option<&Value>,
) -> Result<UpdatePlan> {
    use crate::query::updater::{apply_upsert_with_options, apply_with_options, seed_from_filter};

    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Err(corrupt("missing columnar database"));
    };
    let scope = cache_scope(env, name, &db, rtxn)?;
    let exact = if multi { None } else { exact_id_filter(filter) };
    let direct = match &exact {
        Some(id) => find_located_id(env, name, scope, rtxn, &db, id)?,
        None => None,
    };
    let mut candidates = match direct {
        Some(found) => vec![found],
        None if exact.is_some() => Vec::new(),
        None if multi && !filter.as_object().is_some_and(|object| object.is_empty()) => {
            match matching_located_filter(rtxn, env, name, filter)? {
                Some(found) => found,
                None => all_located(rtxn, env, name)?,
            }
        }
        None => all_located(rtxn, env, name)?,
    };
    if !multi && candidates.len() > 1 {
        // Standard updates scan the primary `_id` tree, so a single-document
        // update selects the smallest `_id` among the matches.
        candidates.sort_by(|a, b| {
            let left = doc_id(&a.1).unwrap_or_default();
            let right = doc_id(&b.1).unwrap_or_default();
            left.cmp(&right)
        });
    }
    let mut changes = Vec::new();
    let mut changed = Vec::new();
    let mut matched = 0usize;
    let trusted_exact = exact.is_some();
    let process = |locator: Locator, row: Map<String, Value>| -> Result<Option<PlannedProcessed>> {
        let old = Value::Object(row.clone());
        if !trusted_exact && !crate::query::matcher::matches(&old, filter) {
            return Ok(None);
        }
        let mut next = old.clone();
        apply_with_options(&mut next, update, filter, array_filters)?;
        normalize_document(&mut next)?;
        let old_id = doc_id(&row)?;
        let next_object = next
            .as_object()
            .ok_or_else(|| Error::Query("updated document must be an object".into()))?;
        let next_id = doc_id(next_object)?;
        if old_id != next_id {
            return Err(Error::Query("update cannot change `_id`".into()));
        }
        let bytes = serde_json::to_vec(&next)?;
        if bytes.len() > crate::store::MAX_DOCUMENT_BYTES {
            return Err(Error::DocumentTooLarge(
                bytes.len(),
                crate::store::MAX_DOCUMENT_BYTES,
            ));
        }
        Ok(Some((
            locator,
            next_object.clone(),
            bytes,
            (old_id, row, next_object.clone()),
        )))
    };
    if multi && candidates.len() >= 32 {
        let workers = 4.min(candidates.len()).max(1);
        if workers > 1 {
            let chunk_size = candidates.len().div_ceil(workers);
            let chunks: Vec<Vec<(Locator, Map<String, Value>)>> = candidates
                .chunks(chunk_size)
                .map(|chunk| chunk.to_vec())
                .collect();
            let parts = std::thread::scope(|scope| {
                let mut handles = Vec::new();
                for chunk in chunks {
                    let process = &process;
                    handles.push(scope.spawn(move || -> Result<Vec<PlannedProcessed>> {
                        let mut out = Vec::new();
                        for (locator, row) in chunk {
                            if let Some(item) = process(locator, row)? {
                                out.push(item);
                            }
                        }
                        Ok(out)
                    }));
                }
                handles
                    .into_iter()
                    .map(|handle| {
                        handle.join().unwrap_or_else(|_| {
                            Err(Error::Query("columnar update worker panicked".into()))
                        })
                    })
                    .collect::<Vec<_>>()
            });
            for part in parts {
                for (locator, next, bytes, change) in part? {
                    changes.push((locator, next, bytes));
                    changed.push(change);
                    matched += 1;
                }
            }
            let upsert = if matched == 0 && upsert {
                let mut doc = seed_from_filter(filter);
                let filter_id = doc.get("_id").cloned();
                apply_upsert_with_options(&mut doc, update, filter, array_filters)?;
                if let Some(id) = filter_id {
                    doc["_id"] = id;
                }
                if doc.get("_id").is_none() {
                    if let Some(id) = default_id {
                        doc["_id"] = id.clone();
                    }
                }
                normalize_document(&mut doc)?;
                doc.as_object().cloned()
            } else {
                None
            };
            return Ok(UpdatePlan {
                changes,
                changed,
                matched,
                upsert,
            });
        }
    }
    for (locator, row) in candidates {
        if let Some((locator, next, bytes, change)) = process(locator, row)? {
            changes.push((locator, next, bytes));
            changed.push(change);
            matched += 1;
            if !multi {
                break;
            }
        }
    }
    let upsert = if matched == 0 && upsert {
        let mut doc = seed_from_filter(filter);
        let filter_id = doc.get("_id").cloned();
        apply_upsert_with_options(&mut doc, update, filter, array_filters)?;
        if let Some(id) = filter_id {
            doc["_id"] = id;
        }
        if doc.get("_id").is_none() {
            if let Some(id) = default_id {
                doc["_id"] = id.clone();
            }
        }
        normalize_document(&mut doc)?;
        doc.as_object().cloned()
    } else {
        None
    };
    Ok(UpdatePlan {
        changes,
        changed,
        matched,
        upsert,
    })
}

/// Plans an update without writing. Collection-level unique validation uses
/// this before the actual update so a rejected write cannot leave rows or
/// index entries behind when the caller commits the shared transaction.
#[allow(clippy::too_many_arguments)]
pub(crate) fn preview_update(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    filter: &Value,
    update: &Value,
    multi: bool,
    array_filters: &[Value],
    upsert: bool,
    default_id: Option<&Value>,
) -> Result<UpdatePreview> {
    let plan = plan_update(
        rtxn,
        env,
        name,
        filter,
        update,
        multi,
        array_filters,
        upsert,
        default_id,
    )?;
    Ok((plan.changed, plan.upsert))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn update_with_changes(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    settings: &Settings,
    filter: &Value,
    update: &Value,
    multi: bool,
    array_filters: &[Value],
    upsert: bool,
    default_id: Option<&Value>,
) -> Result<(UpdateOutcome, Vec<ChangedRow>)> {
    let plan = plan_update(
        &*wtxn,
        env,
        name,
        filter,
        update,
        multi,
        array_filters,
        upsert,
        default_id,
    )?;
    let db = env.create_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))?;
    for (locator, doc, encoded) in &plan.changes {
        let id = doc_id(doc)?;
        write_encoded_doc_at_named(wtxn, &db, &id, *locator, doc, encoded)?;
    }
    failpoint("update_after_write")?;
    if let Some(doc) = plan.upsert {
        let id = insert(wtxn, env, name, settings, Value::Object(doc))?;
        return Ok((
            UpdateOutcome {
                matched: 0,
                modified: 0,
                upserted_id: Some(crate::id::value_from_key(&id)),
                moved: Vec::new(),
            },
            plan.changed,
        ));
    }
    Ok((
        UpdateOutcome {
            matched: plan.matched,
            modified: plan.changes.len(),
            upserted_id: None,
            moved: Vec::new(),
        },
        plan.changed,
    ))
}

/// Applies one update to an explicit list of ids in a single database pass.
/// Used by index-backed multi updates so a small candidate set does not scan
/// or reopen the collection for every document.
pub(crate) fn update_ids_with_changes(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    ids: &[String],
    update: &Value,
    array_filters: &[Value],
    collect_changed: bool,
) -> Result<(usize, usize, Vec<ChangedRow>)> {
    use crate::query::updater::apply_with_options;
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok((0, 0, Vec::new()));
    };
    let scope = cache_scope(env, name, &db, &*wtxn)?;
    let mut candidates: Vec<(&String, Vec<Locator>)> = Vec::with_capacity(ids.len());
    for id in ids {
        let guard_locator = db
            .get(&*wtxn, &guard_key(id))?
            .map(decode_raw_locator)
            .transpose()?;
        let locators = match guard_locator {
            Some(locator) => vec![locator],
            None => read_id_locators(&*wtxn, &db, id)?,
        };
        if !locators.is_empty() {
            candidates.push((id, locators));
        }
    }
    let mut docs = read_docs_selected(env, name, scope, &*wtxn, &db, &candidates)?;
    let mut changed = Vec::new();
    let mut matched = 0usize;
    for (id, locators) in &candidates {
        let Some(locator) = locators.iter().find(|locator| {
            docs.get(*locator)
                .is_some_and(|row| doc_id(row).is_ok_and(|found| found == **id))
        }) else {
            continue;
        };
        let Some(row) = docs.remove(locator) else {
            continue;
        };
        matched += 1;
        let old_id = doc_id(&row)?;
        let old = if collect_changed {
            Some(row.clone())
        } else {
            None
        };
        let mut next = Value::Object(row);
        apply_with_options(&mut next, update, &Value::Null, array_filters)?;
        normalize_document(&mut next)?;
        let next_object = next
            .as_object()
            .ok_or_else(|| Error::Query("updated document must be an object".into()))?;
        if doc_id(next_object)? != old_id {
            return Err(Error::Query("update cannot change `_id`".into()));
        }
        let bytes = serde_json::to_vec(&next)?;
        if bytes.len() > crate::store::MAX_DOCUMENT_BYTES {
            return Err(Error::DocumentTooLarge(
                bytes.len(),
                crate::store::MAX_DOCUMENT_BYTES,
            ));
        }
        write_encoded_doc_at_named(wtxn, &db, id, *locator, next_object, &bytes)?;
        if let Some(old) = old {
            changed.push(((**id).clone(), old, next_object.clone()));
        }
    }
    Ok((matched, matched, changed))
}

/// Applies one exact-id update through the cached point-read path. Used when
/// only history bookkeeping may need the old and new documents, so a full
/// update plan would add clone and candidate-scan overhead.
pub(crate) fn update_id_fast(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    id: &str,
    update: &Value,
    array_filters: &[Value],
    collect_changed: bool,
) -> Result<(usize, Vec<ChangedDoc>)> {
    use crate::query::updater::apply_with_options;
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok((0, Vec::new()));
    };
    let guard_locator = db
        .get(&*wtxn, &guard_key(id))?
        .map(decode_raw_locator)
        .transpose()?;
    let locators = match guard_locator {
        Some(locator) => vec![locator],
        None => read_id_locators(&*wtxn, &db, id)?,
    };
    let scope = cache_scope(env, name, &db, &*wtxn)?;
    // Decode only the requested row instead of the whole sealed bucket.
    let owned = id.to_string();
    let candidates = [(&owned, locators.clone())];
    let selected = read_docs_selected(env, name, scope, &*wtxn, &db, &candidates)?;
    let mut found = None;
    for locator in locators {
        let Some(row) = selected.get(&locator) else {
            continue;
        };
        if doc_id(row)? == id {
            found = Some((locator, row.clone()));
            break;
        }
    }
    let Some((locator, row)) = found else {
        return Ok((0, Vec::new()));
    };
    let old_id = doc_id(&row)?;
    let old = collect_changed.then(|| row.clone());
    let mut next = Value::Object(row);
    apply_with_options(&mut next, update, &Value::Null, array_filters)?;
    normalize_document(&mut next)?;
    let next_object = next
        .as_object()
        .ok_or_else(|| Error::Query("updated document must be an object".into()))?;
    if doc_id(next_object)? != old_id {
        return Err(Error::Query("update cannot change `_id`".into()));
    }
    let bytes = serde_json::to_vec(&next)?;
    if bytes.len() > crate::store::MAX_DOCUMENT_BYTES {
        return Err(Error::DocumentTooLarge(
            bytes.len(),
            crate::store::MAX_DOCUMENT_BYTES,
        ));
    }
    write_encoded_doc_at_named(wtxn, &db, id, locator, next_object, &bytes)?;
    let changed = match old {
        Some(old) => vec![(old_id, old, next_object.clone())],
        None => Vec::new(),
    };
    Ok((1, changed))
}

/// Applies one exact-id update from an already-known current document (for
/// example the newest history revision), so sealed-bucket payloads do not need
/// to be decoded on the hot update path.
pub(crate) fn update_id_from_doc_fast(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    id: &str,
    old: Map<String, Value>,
    update: &Value,
    array_filters: &[Value],
) -> Result<Option<Map<String, Value>>> {
    use crate::query::updater::apply_with_options;
    if doc_id(&old)? != id {
        return Ok(None);
    }
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(None);
    };
    let locator = if let Some(raw) = db.get(&*wtxn, &guard_key(id))? {
        decode_raw_locator(raw)?
    } else if let Some(raw) = db.get(&*wtxn, &open_doc_key(id))? {
        decode_open_doc(raw)?.0
    } else {
        let Some(locator) = read_id_locators(&*wtxn, &db, id)?.into_iter().next() else {
            return Ok(None);
        };
        locator
    };
    let mut next = Value::Object(old);
    apply_with_options(&mut next, update, &Value::Null, array_filters)?;
    normalize_document(&mut next)?;
    let next_object = next
        .as_object()
        .ok_or_else(|| Error::Query("updated document must be an object".into()))?;
    if doc_id(next_object)? != id {
        return Err(Error::Query("update cannot change `_id`".into()));
    }
    let bytes = serde_json::to_vec(&next)?;
    if bytes.len() > crate::store::MAX_DOCUMENT_BYTES {
        return Err(Error::DocumentTooLarge(
            bytes.len(),
            crate::store::MAX_DOCUMENT_BYTES,
        ));
    }
    write_encoded_doc_at_named(wtxn, &db, id, locator, next_object, &bytes)?;
    Ok(Some(next_object.clone()))
}

/// Deletes an explicit list of ids in one database pass, sharing decoded
/// buckets across the candidate set.
pub(crate) fn delete_ids_with_docs(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    ids: &[String],
) -> Result<Vec<(String, Map<String, Value>)>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(Vec::new());
    };
    mark_has_deletions(env, name, &db, wtxn)?;
    let scope = cache_scope(env, name, &db, &*wtxn)?;
    let mut removed = Vec::new();
    let mut compact_buckets: std::collections::HashMap<u64, bool> =
        std::collections::HashMap::new();
    let mut buckets: std::collections::HashMap<u64, BucketRows> = std::collections::HashMap::new();
    for id in ids {
        let mut found = None;
        for locator in read_id_locators(&*wtxn, &db, id)? {
            let (bucket, row) = locator;
            let doc = if bucket & RAW_BUCKET_BIT != 0 {
                db.get(&*wtxn, &raw_doc_key(bucket))?
                    .map(serde_json::from_slice)
                    .transpose()?
            } else if let Some(raw) = db.get(&*wtxn, &open_row_key(bucket, row))? {
                if db.get(&*wtxn, &deleted_key(bucket, row))?.is_some() {
                    None
                } else {
                    Some(serde_json::from_slice::<Map<String, Value>>(raw)?)
                }
            } else if let Some(raw) = db.get(&*wtxn, &overlay_key(bucket, row))? {
                Some(serde_json::from_slice(raw)?)
            } else if db.get(&*wtxn, &deleted_key(bucket, row))?.is_some() {
                None
            } else if let Some(raw) = db.get(&*wtxn, &open_doc_key(id))? {
                let (open_locator, encoded) = decode_open_doc(raw)?;
                if open_locator == locator {
                    Some(serde_json::from_slice(encoded)?)
                } else {
                    None
                }
            } else {
                if let std::collections::hash_map::Entry::Vacant(entry) = buckets.entry(bucket) {
                    if let Some(rows) = load_point_bucket(env, name, &*wtxn, &db, bucket)? {
                        entry.insert(rows);
                    }
                }
                buckets
                    .get(&bucket)
                    .and_then(|rows| rows.get(row as usize).cloned().flatten())
            };
            if let Some(doc) = doc {
                if doc_id(&doc)? == *id {
                    found = Some((locator, doc));
                    break;
                }
            }
        }
        let Some((locator, row)) = found else {
            continue;
        };
        let compact = if locator.0 & RAW_BUCKET_BIT != 0 {
            false
        } else if let Some(compact) = compact_buckets.get(&locator.0) {
            *compact
        } else {
            let compact = bucket_is_compact(scope, &*wtxn, &db, locator.0)?;
            compact_buckets.insert(locator.0, compact);
            compact
        };
        if compact {
            delete_sealed_doc_at(wtxn, &db, locator)?;
        } else {
            delete_doc_at_named(wtxn, &db, id, locator)?;
        }
        stats_delete(&db, &mut *wtxn, &guard_key(id))?;
        removed.push((id.clone(), row));
    }
    Ok(removed)
}

/// Deletes matching documents.
pub fn delete(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    filter: &Value,
    multi: bool,
) -> Result<usize> {
    Ok(delete_with_docs(wtxn, env, name, filter, multi)?.len())
}

fn project_raw_paths(raw: &[u8], wanted: &[Vec<String>]) -> Result<Map<String, Value>> {
    let mut tree = sonic_rs::PointerTree::new();
    for path in wanted {
        tree.add_path(path.iter().map(String::as_str));
    }
    let nodes =
        sonic_rs::get_many(raw, &tree).map_err(|error| Error::JsonFast(error.to_string()))?;
    let mut doc = Map::new();
    for (path, node) in wanted.iter().zip(nodes) {
        let Some(node) = node else {
            continue;
        };
        let value: Value = serde_json::from_str(node.as_raw_str())?;
        set_path_parts(&mut doc, path, value)?;
    }
    Ok(doc)
}

fn raw_bucket_row(data: &[u8], row: usize) -> Result<&[u8]> {
    if data.len() < 4 || &data[..4] != WRITE_MAGIC {
        return Err(corrupt("bad raw header"));
    }
    let mut pos = 4;
    let rows = get_uvarint(data, &mut pos)? as usize;
    if row >= rows {
        return Err(corrupt("raw row out of range"));
    }
    for _ in 0..row {
        get_bytes(data, &mut pos)?;
    }
    get_bytes(data, &mut pos)
}

fn raw_bucket_rows(data: &[u8]) -> Result<usize> {
    if data.len() < 4 || &data[..4] != WRITE_MAGIC {
        return Err(corrupt("bad raw header"));
    }
    let mut pos = 4;
    Ok(get_uvarint(data, &mut pos)? as usize)
}

/// Finds one exact-id document and its locator in a single pass.
pub(crate) fn find_located_doc(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    id: &str,
) -> Result<Option<(Locator, Map<String, Value>)>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(None);
    };
    find_located_id(env, name, cache_scope(env, name, &db, rtxn)?, rtxn, &db, id)
}

/// Cheap existence probe for ids that have a direct guard, open-doc or raw
/// sidecar entry. Returns `false` for legacy locator-only rows, where callers
/// must fall back to a full lookup to distinguish tombstones.
pub(crate) fn id_has_direct_entry(
    txn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    id: &str,
) -> Result<bool> {
    let Some(db) = env.open_database::<Bytes, Bytes>(txn, Some(&db_name(name)))? else {
        return Ok(false);
    };
    if db.get(txn, &guard_key(id))?.is_some() || db.get(txn, &open_doc_key(id))?.is_some() {
        return Ok(true);
    }
    let raw_bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
    Ok(db.get(txn, &raw_doc_key(raw_bucket))?.is_some())
}

/// Returns the locator for an id without decoding the document payload.
pub(crate) fn locator_for_id(
    txn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    id: &str,
) -> Result<Option<Locator>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(txn, Some(&db_name(name)))? else {
        return Ok(None);
    };
    if let Some(raw) = db.get(txn, &guard_key(id))? {
        return Ok(Some(decode_raw_locator(raw)?));
    }
    if let Some(raw) = db.get(txn, &open_doc_key(id))? {
        return Ok(Some(decode_open_doc(raw)?.0));
    }
    Ok(read_id_locators(txn, &db, id)?.into_iter().next())
}

/// Deletes a known locator without reading the bucket payload. Used by TTL when
/// no index/search/graph/history sidecars need the old document.
pub(crate) fn delete_located_id_fast(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    id: &str,
    locator: Locator,
) -> Result<()> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(());
    };
    mark_has_deletions(env, name, &db, wtxn)?;
    let (bucket, row) = locator;
    if bucket & RAW_BUCKET_BIT != 0 {
        stats_delete(&db, &mut *wtxn, &raw_doc_key(bucket))?;
        stats_delete(&db, &mut *wtxn, &open_id_key(id))?;
        stats_put(&db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
        stats_delete(&db, &mut *wtxn, &guard_key(id))?;
        return Ok(());
    }
    if let Some(raw) = db.get(&*wtxn, &open_doc_key(id))? {
        let (open_locator, _) = decode_open_doc(raw)?;
        if open_locator == locator {
            stats_delete(&db, &mut *wtxn, &open_doc_key(id))?;
            stats_delete(&db, &mut *wtxn, &open_id_key(id))?;
            stats_delete(&db, &mut *wtxn, &guard_key(id))?;
            return Ok(());
        }
    }
    if db.get(&*wtxn, &open_row_key(bucket, row))?.is_some() {
        stats_delete(&db, &mut *wtxn, &open_row_key(bucket, row))?;
        stats_delete(&db, &mut *wtxn, &open_id_key(id))?;
        stats_delete(&db, &mut *wtxn, &guard_key(id))?;
        return Ok(());
    }
    stats_delete(&db, &mut *wtxn, &overlay_key(bucket, row))?;
    stats_put(&db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
    stats_delete(&db, &mut *wtxn, &guard_key(id))?;
    Ok(())
}

/// Variant for callers that already hold the collection database handle.
pub(crate) fn delete_open_doc_fast_in(
    wtxn: &mut RwTxn<'_>,
    db: &Database<Bytes, Bytes>,
    id: &str,
) -> Result<Option<Locator>> {
    let Some(raw) = db.get(&*wtxn, &open_doc_key(id))? else {
        return Ok(None);
    };
    let (locator, _) = decode_open_doc(raw)?;
    stats_delete(db, &mut *wtxn, &open_doc_key(id))?;
    // These keys are absent for plain open inserts; probing avoids dirtying
    // pages with no-op deletes on the TTL hot path.
    let open_id = open_id_key(id);
    if db.get(&*wtxn, &open_id)?.is_some() {
        stats_delete(db, &mut *wtxn, &open_id)?;
    }
    let guard = guard_key(id);
    if db.get(&*wtxn, &guard)?.is_some() {
        stats_delete(db, &mut *wtxn, &guard)?;
    }
    Ok(Some(locator))
}

/// Deletes an open staging document directly by id. This is the TTL hot path
/// for rows that have not been sealed yet: there is no shared bucket payload or
/// id-locator entry to scan, so only the direct row and guard key are touched.
pub(crate) fn delete_open_doc_by_id(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    id: &str,
) -> Result<Option<(Locator, Map<String, Value>)>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(None);
    };
    let Some(raw) = db.get(&*wtxn, &open_doc_key(id))? else {
        return Ok(None);
    };
    let (locator, encoded) = decode_open_doc(raw)?;
    if db
        .get(&*wtxn, &deleted_key(locator.0, locator.1))?
        .is_some()
    {
        return Ok(None);
    }
    let doc: Map<String, Value> = serde_json::from_slice(encoded)?;
    stats_delete(&db, &mut *wtxn, &open_doc_key(id))?;
    stats_delete(&db, &mut *wtxn, &open_id_key(id))?;
    stats_delete(&db, &mut *wtxn, &guard_key(id))?;
    Ok(Some((locator, doc)))
}

/// Deletes a known locator without scanning open-document staging keys.
pub(crate) fn delete_located_id(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    id: &str,
    locator: Locator,
) -> Result<()> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(());
    };
    mark_has_deletions(env, name, &db, wtxn)?;
    let (bucket, row) = locator;
    if bucket & RAW_BUCKET_BIT != 0 {
        stats_delete(&db, &mut *wtxn, &raw_doc_key(bucket))?;
        stats_delete(&db, &mut *wtxn, &open_id_key(id))?;
        stats_put(&db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
        stats_delete(&db, &mut *wtxn, &guard_key(id))?;
        return Ok(());
    }
    if let Some(raw) = db.get(&*wtxn, &open_doc_key(id))? {
        let (open_locator, _) = decode_open_doc(raw)?;
        if open_locator == locator {
            // Open documents have no shared bucket payload; remove the direct
            // row instead of leaving a tombstone. Sealing skips missing rows.
            stats_delete(&db, &mut *wtxn, &open_doc_key(id))?;
            stats_delete(&db, &mut *wtxn, &open_id_key(id))?;
            stats_delete(&db, &mut *wtxn, &guard_key(id))?;
            return Ok(());
        }
    }
    if db.get(&*wtxn, &open_row_key(bucket, row))?.is_some() {
        stats_delete(&db, &mut *wtxn, &open_row_key(bucket, row))?;
        stats_delete(&db, &mut *wtxn, &open_id_key(id))?;
        stats_delete(&db, &mut *wtxn, &guard_key(id))?;
        return Ok(());
    }
    let had_overlay = if db.get(&*wtxn, &overlay_key(bucket, row))?.is_some() {
        stats_delete(&db, &mut *wtxn, &overlay_key(bucket, row))?;
        true
    } else {
        false
    };
    if let Some(raw) = db.get(&*wtxn, &bucket_key(bucket))? {
        if !had_overlay && raw.starts_with(WRITE_MAGIC) && raw_bucket_rows(raw)? == 1 && row == 0 {
            stats_delete(&db, &mut *wtxn, &bucket_key(bucket))?;
            stats_delete(&db, &mut *wtxn, &open_id_key(id))?;
        }
    }
    stats_put(&db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
    stats_delete(&db, &mut *wtxn, &guard_key(id))?;
    Ok(())
}

/// Deletes one exact-id document while decoding only the columns needed to
/// maintain indexes. Unlike a full document read this skips large payload
/// columns, so point deletes on large rows do not reconstruct the whole bucket.
pub(crate) fn delete_id_projected(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    id: &str,
    wanted: &[Vec<String>],
) -> Result<Option<(String, Map<String, Value>)>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(None);
    };
    mark_has_deletions(env, name, &db, wtxn)?;
    let scope = cache_scope(env, name, &db, &*wtxn)?;
    let guard_locator = db
        .get(&*wtxn, &guard_key(id))?
        .map(decode_raw_locator)
        .transpose()?;
    let locators = match guard_locator {
        Some(locator) => vec![locator],
        None => read_id_locators(&*wtxn, &db, id)?,
    };
    if let Some(raw) = db.get(&*wtxn, &open_doc_key(id))? {
        let (open_locator, encoded) = decode_open_doc(raw)?;
        if locators.contains(&open_locator) {
            let doc = project_raw_paths(encoded, wanted)?;
            if doc_id(&doc)? == id {
                stats_put(
                    &db,
                    &mut *wtxn,
                    &deleted_key(open_locator.0, open_locator.1),
                    b"",
                )?;
                stats_delete(&db, &mut *wtxn, &guard_key(id))?;
                return Ok(Some((id.to_string(), doc)));
            }
        }
    }
    for locator in locators {
        let (bucket, row) = locator;
        if bucket & RAW_BUCKET_BIT != 0 {
            let Some(raw) = db.get(&*wtxn, &raw_doc_key(bucket))? else {
                continue;
            };
            let doc = project_raw_paths(raw, wanted)?;
            if doc_id(&doc)? == id {
                // Raw sidecars are self-contained: the raw key is the only
                // row storage, so no tombstone or staging key is needed.
                stats_delete(&db, &mut *wtxn, &raw_doc_key(bucket))?;
                stats_delete(&db, &mut *wtxn, &guard_key(id))?;
                return Ok(Some((id.to_string(), doc)));
            }
            continue;
        }
        if db.get(&*wtxn, &open_row_key(bucket, row))?.is_some() {
            let Some(doc) = read_doc_at(env, name, scope, &*wtxn, &db, locator)? else {
                continue;
            };
            if doc_id(&doc)? == id {
                delete_doc_at_named(wtxn, &db, id, locator)?;
                stats_delete(&db, &mut *wtxn, &guard_key(id))?;
                return Ok(Some((id.to_string(), doc)));
            }
            continue;
        }
        if let Some(raw) = db.get(&*wtxn, &overlay_key(bucket, row))? {
            let doc = project_raw_paths(raw, wanted)?;
            if doc_id(&doc)? == id {
                stats_delete(&db, &mut *wtxn, &overlay_key(bucket, row))?;
                stats_put(&db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
                stats_delete(&db, &mut *wtxn, &guard_key(id))?;
                return Ok(Some((id.to_string(), doc)));
            }
            continue;
        }
        if db.get(&*wtxn, &deleted_key(bucket, row))?.is_some() {
            continue;
        }
        if let Some(rows) = cached_bucket_lookup(scope, bucket) {
            if let Some(doc) = rows.get(row as usize).cloned().flatten() {
                if doc_id(&doc)? == id {
                    stats_put(&db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
                    stats_delete(&db, &mut *wtxn, &guard_key(id))?;
                    return Ok(Some((id.to_string(), doc)));
                }
            }
            continue;
        }
        let Some(raw) = bucket_get(env, name, &db, &*wtxn, bucket)? else {
            continue;
        };
        if raw.starts_with(WRITE_MAGIC) {
            let doc = project_raw_paths(raw_bucket_row(&raw, row as usize)?, wanted)?;
            if doc_id(&doc)? == id {
                if raw_bucket_rows(&raw)? == 1 && row == 0 {
                    stats_delete(&db, &mut *wtxn, &bucket_key(bucket))?;
                    stats_delete(&db, &mut *wtxn, &open_id_key(id))?;
                }
                stats_put(&db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
                stats_delete(&db, &mut *wtxn, &guard_key(id))?;
                return Ok(Some((id.to_string(), doc)));
            }
            continue;
        }
        let rows = decode_bucket_projected(&raw, wanted)?;
        let Some(doc) = rows
            .into_iter()
            .nth(row as usize)
            .filter(|doc| doc_id(doc).is_ok_and(|found| found == id))
        else {
            continue;
        };
        stats_put(&db, &mut *wtxn, &deleted_key(bucket, row), b"")?;
        stats_delete(&db, &mut *wtxn, &guard_key(id))?;
        return Ok(Some((id.to_string(), doc)));
    }
    Ok(None)
}

/// Deletes matching documents and returns the removed rows.
pub(crate) fn delete_with_docs(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    filter: &Value,
    multi: bool,
) -> Result<Vec<(String, Map<String, Value>)>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(Vec::new());
    };
    mark_has_deletions(env, name, &db, wtxn)?;
    let scope = cache_scope(env, name, &db, &*wtxn)?;
    let exact = if multi { None } else { exact_id_filter(filter) };
    let direct = match &exact {
        Some(id) => find_located_id(env, name, scope, &*wtxn, &db, id)?,
        None => None,
    };
    let mut candidates = match direct {
        Some(found) => vec![found],
        None if exact.is_some() => Vec::new(),
        None if multi && !filter.as_object().is_some_and(|object| object.is_empty()) => {
            match matching_located_filter(&*wtxn, env, name, filter)? {
                Some(found) => found,
                None => all_located(&*wtxn, env, name)?,
            }
        }
        None => all_located(&*wtxn, env, name)?,
    };
    if !multi && candidates.len() > 1 {
        // Match standard's primary-key scan order for a single delete.
        candidates.sort_by(|a, b| {
            let left = doc_id(&a.1).unwrap_or_default();
            let right = doc_id(&b.1).unwrap_or_default();
            left.cmp(&right)
        });
    }
    let mut removed = Vec::new();
    let mut compact_buckets: std::collections::HashMap<u64, bool> =
        std::collections::HashMap::new();
    let trusted_exact = exact.is_some();
    for (locator, row) in candidates {
        if !trusted_exact && !crate::query::matcher::matches(&Value::Object(row.clone()), filter) {
            continue;
        }
        let id = doc_id(&row)?;
        let compact = if locator.0 & RAW_BUCKET_BIT != 0 {
            false
        } else if let Some(compact) = compact_buckets.get(&locator.0) {
            *compact
        } else {
            let compact = bucket_is_compact(scope, &*wtxn, &db, locator.0)?;
            compact_buckets.insert(locator.0, compact);
            compact
        };
        if compact {
            delete_sealed_doc_at(wtxn, &db, locator)?;
        } else {
            delete_doc_at_named(wtxn, &db, &id, locator)?;
        }
        failpoint("delete_after_delete")?;
        // Locator cleanup is deferred to compaction: the tombstone already
        // hides the row from reads and duplicate probes. Removing it here
        // rewrites the shared hash locator list for every deleted row.
        failpoint("delete_after_id")?;
        removed.push((id, row));
        if !multi {
            break;
        }
    }
    Ok(removed)
}

fn needs_extended_normalization(doc: &Value) -> bool {
    match doc {
        Value::Object(object) => {
            object.keys().any(|key| key.starts_with('$'))
                || object.values().any(needs_extended_normalization)
        }
        Value::Array(items) => items.iter().any(needs_extended_normalization),
        _ => false,
    }
}

fn normalize_document(doc: &mut Value) -> Result<()> {
    if needs_extended_normalization(doc) {
        crate::date::normalize_document(doc)?;
        crate::numeric::normalize_document(doc)?;
        crate::bson_types::normalize_document(doc)?;
    }
    Ok(())
}

/// Merges update overlays into their sealed buckets. Delete markers remain
/// until the bucket is physically compacted, preserving row locators.
pub fn compact_overlays(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    settings: &Settings,
) -> Result<usize> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    let mut overlays: OverlayMap = BTreeMap::new();
    for item in db.iter(&*wtxn)? {
        let (key, value) = item?;
        if key.first() != Some(&KEY_OVERLAY) {
            continue;
        }
        let Some((bucket, row)) = key_locator(key) else {
            return Err(corrupt("malformed overlay key"));
        };
        overlays
            .entry(bucket)
            .or_default()
            .push((row, serde_json::from_slice(value)?));
    }
    let merged = overlays.values().map(Vec::len).sum();
    for (bucket, docs) in overlays {
        // Immutable segment buckets cannot be rewritten in place; keep their
        // overlays as the read path already composes segment rows with them.
        let Some(raw) = db.get(&*wtxn, &bucket_key(bucket))? else {
            continue;
        };
        let mut rows = decode_bucket(raw)?;
        let mut keys = Vec::new();
        for (row, doc) in docs {
            let slot = rows
                .get_mut(row as usize)
                .ok_or_else(|| corrupt("overlay row out of range"))?;
            *slot = doc;
            keys.push(overlay_key(bucket, row));
        }
        let payload = encode_bucket_compact(&rows, settings)?;
        stats_put(&db, &mut *wtxn, &bucket_key(bucket), &payload)?;
        for key in keys {
            stats_delete(&db, &mut *wtxn, &key)?;
        }
    }
    Ok(merged)
}

fn bucket_rows(value: &[u8]) -> Result<usize> {
    if value.starts_with(WRITE_MAGIC) {
        let mut pos = WRITE_MAGIC.len();
        Ok(get_uvarint(value, &mut pos)? as usize)
    } else {
        Ok(decode_bucket_header(value)?.1)
    }
}

/// Counts visible rows without scanning the large `_id` locator keyspace.
fn visible_rows(rtxn: &RoTxn<'_>, env: &Env, name: &str) -> Result<usize> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    let mut rows = 0usize;
    let source = bucket_source(env, name, &db, rtxn)?;
    for item in source.iter_buckets()? {
        let (_, value) = item?;
        rows = rows.saturating_add(bucket_rows(&value)?);
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_ROW][..])? {
        let _ = item?;
        rows = rows.saturating_add(1);
    }
    for item in db.prefix_iter(rtxn, &[KEY_OPEN_DOC][..])? {
        let _ = item?;
        rows = rows.saturating_add(1);
    }
    for item in db.prefix_iter(rtxn, &[KEY_RAW_DOC][..])? {
        let _ = item?;
        rows = rows.saturating_add(1);
    }
    let mut deleted = 0usize;
    for item in db.prefix_iter(rtxn, &[KEY_DELETED][..])? {
        let _ = item?;
        deleted = deleted.saturating_add(1);
    }
    Ok(rows.saturating_sub(deleted))
}

/// Reads the persisted visible row count, if present.
/// Returns whether `count({})` can be answered from the persisted metadata.
pub fn count_is_cached(rtxn: &RoTxn<'_>, env: &Env, name: &str) -> Result<bool> {
    let Some(db) = open_db(rtxn, env, name)? else {
        return Ok(false);
    };
    Ok(read_visible_stats(&db, rtxn)?.is_some())
}

/// Recomputes and persists the visible row count. This is the repair path for
/// a collection whose `KEY_STATS` entry is missing (for example after an
/// offline maintenance/purge). Callers should check `cached_count` first so a
/// normal open never pays for the scan.
pub fn rebuild_visible_stats(wtxn: &mut RwTxn<'_>, env: &Env, name: &str) -> Result<u64> {
    let db = env.create_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))?;
    let rows = visible_rows(&*wtxn, env, name)? as u64;
    write_visible_stats(&db, wtxn, rows)?;
    Ok(rows)
}

pub fn cached_count(rtxn: &RoTxn<'_>, db: &Database<Bytes, Bytes>) -> Result<Option<usize>> {
    let Some(rows) = read_visible_stats(db, rtxn)? else {
        return Ok(None);
    };
    if db.prefix_iter(rtxn, &[KEY_OPEN_DOC][..])?.next().is_some() {
        return Ok(None);
    }
    if db.prefix_iter(rtxn, &[KEY_RAW_DOC][..])?.next().is_some()
        || db.prefix_iter(rtxn, &[KEY_DELETED][..])?.next().is_some()
    {
        return Ok(None);
    }
    Ok(Some(rows as usize))
}

/// Recomputes and persists the visible row count cache.
pub fn refresh_stats(wtxn: &mut RwTxn<'_>, env: &Env, name: &str) -> Result<u64> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    let rows = visible_rows(&*wtxn, env, name)? as u64;
    write_visible_stats(&db, wtxn, rows)?;
    Ok(rows)
}

fn count_eq_bucket(data: &[u8], field: &str, expected: &Value) -> Result<Option<usize>> {
    if data.starts_with(WRITE_MAGIC) {
        return Err(corrupt("raw bucket in compact count"));
    }
    let (_block_rows, rows, mut pos) = decode_bucket_header(data)?;
    let columns = get_uvarint(data, &mut pos)? as usize;
    if columns > HARD_MAX_COLUMN_ROWS {
        return Err(corrupt("column count out of range"));
    }
    let mut count = 0usize;
    for _ in 0..columns {
        let name = std::str::from_utf8(get_bytes(data, &mut pos)?)
            .map_err(|_| corrupt("field name is not UTF-8"))?;
        let blocks = get_uvarint(data, &mut pos)? as usize;
        if blocks > HARD_MAX_COLUMN_ROWS {
            return Err(corrupt("block count out of range"));
        }
        let wanted = serde_json::from_str::<Vec<String>>(name)
            .is_ok_and(|parts| parts.len() == 1 && parts[0] == field);
        for _ in 0..blocks {
            let blob = get_bytes(data, &mut pos)?;
            if wanted {
                let mut block_pos = 0;
                let column = decode_column(blob, &mut block_pos)?;
                for value in column.values.iter().flatten() {
                    // Array equality has element-wise matcher semantics; leave
                    // those queries to the general matcher.
                    if value.is_array() {
                        return Ok(None);
                    }
                    if value == expected {
                        count += 1;
                    }
                }
            }
        }
    }
    let _ = rows;
    Ok(Some(count))
}

fn count_eq_sealed(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    field: &str,
    expected: &Value,
) -> Result<Option<usize>> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Some(0));
    };
    let source = bucket_source(env, name, &db, rtxn)?;
    let mut buckets: Vec<Cow<'_, [u8]>> = Vec::new();
    for item in source.iter_buckets()? {
        let (_, value) = item?;
        if value.starts_with(WRITE_MAGIC) {
            return Ok(None);
        }
        buckets.push(value);
    }
    for item in db.iter(rtxn)? {
        let (key, value) = item?;
        match key.first() {
            Some(&KEY_POINTER) => {
                if decode_pointer(value).is_some_and(|(_, count, _)| count > 0) {
                    return Ok(None);
                }
            }
            Some(&KEY_OVERLAY) | Some(&KEY_DELETED) | Some(&KEY_OPEN_ROW) | Some(&KEY_OPEN_DOC)
            | Some(&KEY_RAW_DOC) => return Ok(None),
            _ => {}
        }
    }
    if buckets.is_empty() {
        return Ok(Some(0));
    }
    let workers = crate::collection::scan_workers().min(buckets.len());
    if workers <= 1 {
        let mut total = 0;
        for bucket in buckets {
            let Some(count) = count_eq_bucket(&bucket, field, expected)? else {
                return Ok(None);
            };
            total += count;
        }
        return Ok(Some(total));
    }
    let per_worker = buckets.len().div_ceil(workers);
    let ranges: Vec<(usize, usize)> = (0..buckets.len())
        .step_by(per_worker)
        .map(|start| (start, (start + per_worker).min(buckets.len())))
        .collect();
    let totals = std::thread::scope(|scope| {
        let handles: Vec<_> = ranges
            .into_iter()
            .map(|(start, end)| {
                let chunk = &buckets[start..end];
                scope.spawn(move || -> Result<Option<usize>> {
                    let mut total = 0;
                    for bucket in chunk {
                        let Some(count) = count_eq_bucket(bucket, field, expected)? else {
                            return Ok(None);
                        };
                        total += count;
                    }
                    Ok(Some(total))
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| Err(corrupt("columnar count worker panicked")))
            })
            .collect::<Vec<_>>()
    });
    let mut total = 0;
    for result in totals {
        let Some(count) = result? else {
            return Ok(None);
        };
        total += count;
    }
    Ok(Some(total))
}

fn top_level_filter_fields(filter: &Value) -> Option<Vec<String>> {
    let object = filter.as_object()?;
    if object.is_empty() {
        return None;
    }
    let mut fields = Vec::new();
    if !collect_top_level_filter_fields(filter, &mut fields) {
        return None;
    }
    fields.sort();
    fields.dedup();
    Some(fields)
}

/// Collects the top-level columns needed to evaluate a filter. Logical
/// operators recurse into their children; `$expr` contributes the fields its
/// expression references. Schemas can require fields that are absent from a
/// projected row, so they force the full-document path.
fn collect_top_level_filter_fields(filter: &Value, fields: &mut Vec<String>) -> bool {
    match filter {
        Value::Object(object) => {
            for (key, value) in object {
                if key == "$jsonSchema" {
                    // A schema can require fields absent from a projected row.
                    // Use every column instead of falling back to a full scan.
                    fields.clear();
                    return true;
                }
                if key == "$where" || key == "$text" {
                    return false;
                }
                if key.starts_with('$') {
                    if !collect_top_level_filter_fields(value, fields) {
                        return false;
                    }
                } else if let Some(field) = key.split('.').next() {
                    if !field.is_empty() {
                        fields.push(field.to_string());
                    }
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                if !collect_top_level_filter_fields(item, fields) {
                    return false;
                }
            }
        }
        Value::String(path) if path.starts_with('$') && !path.starts_with("$$") => {
            if let Some(field) = path[1..].split('.').next() {
                if !field.is_empty() {
                    fields.push(field.to_string());
                }
            }
        }
        _ => {}
    }
    true
}

fn count_filter_bucket(data: &[u8], fields: &[String], filter: &Value) -> Result<Option<usize>> {
    if data.starts_with(WRITE_MAGIC) {
        return Ok(None);
    }
    let (_block_rows, rows, mut pos) = decode_bucket_header(data)?;
    let columns = get_uvarint(data, &mut pos)? as usize;
    if columns > HARD_MAX_COLUMN_ROWS {
        return Err(corrupt("column count out of range"));
    }
    let all_fields = fields.is_empty();
    let mut values: Vec<(Vec<String>, Vec<Option<Value>>)> = Vec::new();
    for _ in 0..columns {
        let name = std::str::from_utf8(get_bytes(data, &mut pos)?)
            .map_err(|_| corrupt("field name is not UTF-8"))?
            .to_string();
        let blocks = get_uvarint(data, &mut pos)? as usize;
        if blocks > HARD_MAX_COLUMN_ROWS {
            return Err(corrupt("block count out of range"));
        }
        let parts: Vec<String> = serde_json::from_str(&name)?;
        let wanted = all_fields || parts.first().is_some_and(|field| fields.contains(field));
        if !wanted {
            for _ in 0..blocks {
                get_bytes(data, &mut pos)?;
            }
            continue;
        }
        let mut column_values = Vec::with_capacity(rows);
        for _ in 0..blocks {
            let blob = get_bytes(data, &mut pos)?;
            let mut block_pos = 0;
            let column = decode_column(blob, &mut block_pos)?;
            if column.field != name {
                return Err(corrupt("column field mismatch"));
            }
            column_values.extend(column.values);
        }
        column_values.resize(rows, None);
        values.push((parts, column_values));
    }
    let mut count = 0usize;
    let mut doc = Map::new();
    for row in 0..rows {
        doc.clear();
        for (parts, column_values) in &values {
            if let Some(value) = &column_values[row] {
                set_path_parts(&mut doc, parts, value.clone())?;
            }
        }
        if crate::query::matcher::matches(&Value::Object(doc.clone()), filter) {
            count += 1;
        }
    }
    Ok(Some(count))
}

fn count_filter_sealed(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    filter: &Value,
) -> Result<Option<usize>> {
    let Some(fields) = top_level_filter_fields(filter) else {
        return Ok(None);
    };
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Some(0));
    };
    let source = bucket_source(env, name, &db, rtxn)?;
    let mut buckets: Vec<Cow<'_, [u8]>> = Vec::new();
    for item in source.iter_buckets()? {
        let (_, value) = item?;
        if value.starts_with(WRITE_MAGIC) {
            return Ok(None);
        }
        buckets.push(value);
    }
    for item in db.iter(rtxn)? {
        let (key, value) = item?;
        match key.first() {
            Some(&KEY_POINTER) => {
                if decode_pointer(value).is_some_and(|(_, count, _)| count > 0) {
                    return Ok(None);
                }
            }
            Some(&KEY_OVERLAY) | Some(&KEY_DELETED) | Some(&KEY_OPEN_ROW) | Some(&KEY_OPEN_DOC)
            | Some(&KEY_RAW_DOC) => return Ok(None),
            _ => {}
        }
    }
    if buckets.is_empty() {
        return Ok(Some(0));
    }
    let workers = crate::collection::scan_workers().min(buckets.len());
    if workers <= 1 {
        let mut total = 0;
        for bucket in buckets {
            let Some(count) = count_filter_bucket(&bucket, &fields, filter)? else {
                return Ok(None);
            };
            total += count;
        }
        return Ok(Some(total));
    }
    let per_worker = buckets.len().div_ceil(workers);
    let ranges: Vec<(usize, usize)> = (0..buckets.len())
        .step_by(per_worker)
        .map(|start| (start, (start + per_worker).min(buckets.len())))
        .collect();
    let totals = std::thread::scope(|scope| {
        let handles: Vec<_> = ranges
            .into_iter()
            .map(|(start, end)| {
                let chunk = &buckets[start..end];
                let fields = &fields;
                scope.spawn(move || -> Result<Option<usize>> {
                    let mut total = 0;
                    for bucket in chunk {
                        let Some(count) = count_filter_bucket(bucket, fields, filter)? else {
                            return Ok(None);
                        };
                        total += count;
                    }
                    Ok(Some(total))
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .unwrap_or_else(|_| Err(corrupt("columnar count worker panicked")))
            })
            .collect::<Vec<_>>()
    });
    let mut total = 0;
    for result in totals {
        let Some(count) = result? else {
            return Ok(None);
        };
        total += count;
    }
    Ok(Some(total))
}

/// Counts documents matching a filter. The filter uses the normal matcher.
pub fn count(rtxn: &RoTxn<'_>, env: &Env, name: &str, filter: &Value) -> Result<usize> {
    if filter.is_null() || filter.as_object().is_some_and(|object| object.is_empty()) {
        if let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? {
            // Every write path maintains this counter in the same transaction;
            // trusting it is what keeps count O(1) on a 100M shard.
            if let Some(rows) = read_visible_stats(&db, rtxn)? {
                return Ok(rows as usize);
            }
        }
        return visible_rows(rtxn, env, name);
    }
    if let Some((field, expected)) = simple_top_level_eq(filter) {
        if let Some(count) = count_eq_sealed(rtxn, env, name, field, expected)? {
            return Ok(count);
        }
    }
    let dbg = std::env::var_os("COLDBG").is_some();
    if dbg {
        eprintln!(
            "count filter={filter} fields={:?}",
            top_level_filter_fields(filter)
        );
    }
    if let Some(count) = count_filter_sealed(rtxn, env, name, filter)? {
        if dbg {
            eprintln!("count_filter_sealed={count}");
        }
        return Ok(count);
    }
    let mut count = 0;
    for_each(rtxn, env, name, |doc| {
        if crate::query::matcher::matches(&doc, filter) {
            count += 1;
        }
        Ok(())
    })?;
    if dbg {
        eprintln!("fallback count={count}");
    }
    Ok(count)
}

/// Returns storage statistics.
///
/// New writes maintain an exact [`Stats`] cache in `KEY_STATS`; this is the
/// O(1) path. Catalogs written before the cache only carry the visible row
/// count, so the legacy path scans the small non-id keyspaces and derives the
/// id-entry count from LMDB's own entry statistic instead of walking the
/// 5.6 GB id index. The id byte count on that legacy path is an estimate; the
/// next write upgrades the shard to exact counters.
pub fn stats(rtxn: &RoTxn<'_>, env: &Env, name: &str) -> Result<Stats> {
    Ok(stats_with_cache_state(rtxn, env, name)?.0)
}

/// Reads stats and reports whether the persisted cache was missing or stale
/// (for example an old `NS2` cache). Callers with a writable store can use the
/// flag to persist an upgraded `NS3` cache once after releasing their read
/// transaction; read-only callers keep the scan fallback.
pub(crate) fn stats_with_cache_state(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
) -> Result<(Stats, bool)> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok((Stats::default(), false));
    };
    if let Some(stats) = read_stats_cache(&db, rtxn)? {
        return Ok((stats, false));
    }
    if db.stat(rtxn)?.entries == 0 {
        return Ok((Stats::default(), false));
    }
    Ok((legacy_stats_fast(&db, rtxn)?, true))
}

/// Persists a fresh `NS3` stats cache from the legacy key scan. Must be called
/// inside a write transaction; callers should re-check the cache there so a
/// concurrent write is never overwritten with an older snapshot.
pub(crate) fn upgrade_stats_cache(wtxn: &mut RwTxn<'_>, env: &Env, name: &str) -> Result<bool> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(false);
    };
    if read_stats_cache(&db, &*wtxn)?.is_some() {
        return Ok(false);
    }
    if db.stat(&*wtxn)?.entries == 0 {
        return Ok(false);
    }
    let stats = legacy_stats_fast(&db, &*wtxn)?;
    write_stats_cache(&db, wtxn, &stats)?;
    Ok(true)
}

/// Test helper: delete every id-index key without updating KEY_STATS.
///
/// A counter-based stats read must keep returning the cached id entries; a
/// regression to a full `db.iter` scan would report zero.
#[cfg(test)]
pub(crate) fn delete_id_entries_for_test(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
) -> Result<()> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(());
    };
    let mut keys = Vec::new();
    for item in db.iter(wtxn)? {
        let (key, _) = item?;
        if matches!(key.first(), Some(&KEY_ID | &KEY_RAW_ID | &KEY_GUARD)) {
            keys.push(key.to_vec());
        }
    }
    for key in keys {
        db.delete(&mut *wtxn, &key)?;
    }
    Ok(())
}

/// Test/reference path: recompute statistics by walking every key.
#[cfg(test)]
pub(crate) fn stats_full_scan(rtxn: &RoTxn<'_>, env: &Env, name: &str) -> Result<Stats> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(&db_name(name)))? else {
        return Ok(Stats::default());
    };
    let mut stats = Stats::default();
    let mut deleted = 0u64;
    for item in db.iter(rtxn)? {
        let (key, value) = item?;
        match key.first() {
            Some(&KEY_OPEN_ROW) => {
                stats.rows += 1;
                stats.data_bytes += value.len() as u64;
                stats.open_bytes += value.len() as u64;
            }
            Some(&KEY_OPEN_DOC) => {
                let (_, encoded) = decode_open_doc(value)?;
                stats.rows += 1;
                stats.data_bytes += encoded.len() as u64;
                stats.open_bytes += encoded.len() as u64;
                stats.id_bytes += 12;
            }
            Some(&KEY_RAW_DOC) => {
                stats.rows += 1;
                stats.data_bytes += value.len() as u64;
                stats.open_bytes += value.len() as u64;
                stats.raw_bytes += value.len() as u64;
                stats.raw_rows += 1;
            }
            Some(&KEY_BUCKET) => {
                stats.sealed_buckets += 1;
                stats.data_bytes += value.len() as u64;
                stats.sealed_bytes += value.len() as u64;
                let rows = if value.starts_with(WRITE_MAGIC) {
                    stats.open_bytes += value.len() as u64;
                    let mut pos = 4;
                    get_uvarint(value, &mut pos)? as usize
                } else {
                    decode_bucket_header(value)?.1
                };
                stats.rows += rows as u64;
            }
            Some(&KEY_POINTER) => {
                if let Some((_, count, _)) = decode_pointer(value) {
                    if count > 0 {
                        stats.open_buckets += 1;
                    }
                }
            }
            Some(&KEY_SEG) => {
                let record: SegmentRecord = bincode::deserialize(value)
                    .map_err(|error| Error::Query(format!("segment registry: {error}")))?;
                stats.rows = stats.rows.saturating_add(record.row_count);
                stats.sealed_buckets = stats.sealed_buckets.saturating_add(1);
                stats.sealed_bytes = stats.sealed_bytes.saturating_add(record.bytes);
                stats.data_bytes = stats.data_bytes.saturating_add(record.bytes);
            }
            Some(&KEY_ID) | Some(&KEY_RAW_ID) | Some(&KEY_GUARD) => {
                stats.id_entries += 1;
                stats.id_bytes += (key.len() + value.len()) as u64;
            }
            Some(&KEY_DELETED) => deleted += 1,
            _ => {}
        }
    }
    stats.buckets = stats.open_buckets + stats.sealed_buckets;
    stats.deletes = deleted;
    stats.rows = stats.rows.saturating_sub(deleted);
    Ok(stats)
}

/// Number of update overlay entries still pending for a columnar collection.
pub fn overlay_count(rtxn: &RoTxn<'_>, env: &Env, name: &str) -> Result<u64> {
    let Some(db) = open_db(rtxn, env, name)? else {
        return Ok(0);
    };
    let mut count = 0u64;
    for item in db.prefix_iter(rtxn, &[KEY_OVERLAY][..])? {
        let _ = item?;
        count = count.saturating_add(1);
    }
    Ok(count)
}

/// Bytes occupied by large raw-row documents (`KEY_RAW_DOC`). `Stats::open_bytes`
/// includes these rows for storage accounting, but maintenance must not treat
/// them as temporary staging: compaction intentionally keeps them in the raw
/// layout and rewriting them again would loop every tick.
pub fn raw_doc_bytes(rtxn: &RoTxn<'_>, env: &Env, name: &str) -> Result<u64> {
    let Some(db) = open_db(rtxn, env, name)? else {
        return Ok(0);
    };
    let mut bytes = 0u64;
    for item in db.prefix_iter(rtxn, &[KEY_RAW_DOC][..])? {
        let (_, value) = item?;
        bytes = bytes.saturating_add(value.len() as u64);
    }
    Ok(bytes)
}

/// Bytes occupied by adaptive raw rows that no longer meet the current
/// threshold (`threshold == 0` or encoded size below `threshold`). Maintenance
/// treats these as migration staging: the next compaction re-encodes them into
/// compact column buckets/segments.
pub fn raw_doc_eligible_bytes(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    threshold: usize,
) -> Result<u64> {
    let Some(db) = open_db(rtxn, env, name)? else {
        return Ok(0);
    };
    let mut bytes = 0u64;
    for item in db.prefix_iter(rtxn, &[KEY_RAW_DOC][..])? {
        let (_, value) = item?;
        if raw_row_eligible(value.len(), threshold) {
            bytes = bytes.saturating_add(value.len() as u64);
        }
    }
    Ok(bytes)
}

/// True when at least one `KEY_RAW_DOC` row is eligible to migrate into the
/// compact column layout under `threshold`. Legacy append-only re-encoding
/// cannot move `KEY_RAW_DOC` locators, so callers must choose full compaction
/// when this returns true.
pub fn raw_docs_need_compaction(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    threshold: usize,
) -> Result<bool> {
    let Some(db) = open_db(rtxn, env, name)? else {
        return Ok(false);
    };
    for item in db.prefix_iter(rtxn, &[KEY_RAW_DOC][..])? {
        let (_, value) = item?;
        if raw_row_eligible(value.len(), threshold) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// True when a raw `KEY_BUCKET` staging bucket contains a row large enough
/// that append-only re-encoding would skip the whole bucket, leaving the
/// staging bucket in place for maintenance to rediscover every tick. Full
/// compaction is required to split those rows back into adaptive raw sidecars
/// and compact column buckets.
pub fn raw_staging_buckets_need_compaction(
    rtxn: &RoTxn<'_>,
    env: &Env,
    name: &str,
    threshold: usize,
) -> Result<bool> {
    let Some(db) = open_db(rtxn, env, name)? else {
        return Ok(false);
    };
    for item in db.prefix_iter(rtxn, &[KEY_BUCKET][..])? {
        let (_, value) = item?;
        if raw_bucket_has_large_row(value, threshold)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Returns whether a full compaction is needed to remove tombstones or
/// update overlays. Append-only collections can use bounded re-encoding.
pub fn needs_full_compact(wtxn: &RwTxn<'_>, env: &Env, name: &str) -> Result<bool> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(false);
    };
    Ok(db.prefix_iter(wtxn, &[KEY_DELETED][..])?.next().is_some()
        || db.prefix_iter(wtxn, &[KEY_OVERLAY][..])?.next().is_some())
}

/// Re-encodes sealed buckets in place with the compact column format.
///
/// Unlike [`compact`], this keeps bucket row positions and the locator map
/// unchanged, so it only needs one bucket at a time in memory. It is intended
/// for append-only data and does not remove overlays or tombstones.
pub fn reencode_compact(
    wtxn: &mut RwTxn<'_>,
    env: &Env,
    name: &str,
    settings: &Settings,
) -> Result<usize> {
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    seal_current(wtxn, env, name, settings, &db)?;
    let mut keys = Vec::new();
    for item in db.iter(&*wtxn)? {
        let (key, _) = item?;
        if key.first() == Some(&KEY_BUCKET) {
            keys.push(key.to_vec());
        }
    }
    let mut reencoded = 0;
    for key in keys {
        let Some(raw) = db.get(&*wtxn, &key)? else {
            continue;
        };
        // Keep large rows in the adaptive raw layout. Re-encoding them into
        // column blocks would make point reads reconstruct a near-1 MB row.
        if raw_bucket_has_large_row(raw, settings.raw_row_threshold_bytes)? {
            continue;
        }
        let rows = decode_bucket(raw)?;
        let payload = encode_bucket_compact(&rows, settings)?;
        stats_put(&db, &mut *wtxn, &key, &payload)?;
        reencoded += 1;
    }
    let rows = visible_rows(&*wtxn, env, name)? as u64;
    write_visible_stats(&db, wtxn, rows)?;
    Ok(reencoded)
}

fn compact_id_tmp_key(hash: u64, id: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(9 + id.len());
    key.push(KEY_ID);
    key.extend_from_slice(&hash.to_be_bytes());
    key.extend_from_slice(id.as_bytes());
    key
}

/// Bounded-memory variant used by full compaction. Bucket payloads are written
/// directly to the temporary database, while `(hash, id) -> locator` entries
/// are spooled on disk instead of keeping a whole-collection locator map in RAM.
#[allow(clippy::too_many_arguments)]
fn flush_compact_bucket_stream(
    db: &Database<Bytes, Bytes>,
    ids_db: &Database<Bytes, Bytes>,
    wtxn: &mut RwTxn<'_>,
    bucket: u64,
    docs: &mut Vec<Map<String, Value>>,
    ids: &mut Vec<String>,
    bytes: &mut usize,
    settings: &Settings,
) -> Result<usize> {
    clear_decoded_bucket_cache();
    let count = docs.len();
    if count == 0 {
        return Ok(0);
    }
    let payload = encode_bucket_compact(docs, settings)?;
    stats_put(db, &mut *wtxn, &bucket_key(bucket), &payload)?;
    write_bucket_bloom(db, wtxn, bucket, docs)?;
    for (row, id) in ids.iter().enumerate() {
        let locator = (bucket, row as u32);
        let encoded = encode_raw_locator(locator);
        stats_put(db, &mut *wtxn, &guard_key(id), &encoded)?;
        ids_db.put(
            &mut *wtxn,
            &compact_id_tmp_key(fnv1a64(id.as_bytes()), id),
            &encoded,
        )?;
    }
    docs.clear();
    ids.clear();
    *bytes = 0;
    Ok(count)
}

fn next_range_keys(
    db: &Database<Bytes, Bytes>,
    txn: &RoTxn<'_>,
    after: Option<&[u8]>,
    limit: usize,
) -> Result<Vec<Vec<u8>>> {
    let range = (
        after.map(Bound::Excluded).unwrap_or(Bound::Unbounded),
        Bound::Unbounded,
    );
    let mut keys = Vec::with_capacity(limit.min(4096));
    for item in db.range(txn, &range)? {
        let (key, _) = item?;
        keys.push(key.to_vec());
        if keys.len() >= limit {
            break;
        }
    }
    Ok(keys)
}

fn next_range_pairs(
    db: &Database<Bytes, Bytes>,
    txn: &RoTxn<'_>,
    after: Option<&[u8]>,
    limit: usize,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let range = (
        after.map(Bound::Excluded).unwrap_or(Bound::Unbounded),
        Bound::Unbounded,
    );
    let mut pairs = Vec::with_capacity(limit.min(4096));
    for item in db.range(txn, &range)? {
        let (key, value) = item?;
        pairs.push((key.to_vec(), value.to_vec()));
        if pairs.len() >= limit {
            break;
        }
    }
    Ok(pairs)
}

/// Rewrites only visible documents into fresh sealed buckets.
///
/// This removes tombstones, update overlays, and unused bucket rows without
/// changing `_id`s or index entries. Large rows remain in adaptive raw
/// buckets so compaction does not turn point reads back into full-row column
/// reconstruction.
struct CompactSink<'a> {
    tmp_db: &'a Database<Bytes, Bytes>,
    ids_db: &'a Database<Bytes, Bytes>,
    settings: &'a Settings,
    bucket: u64,
    open_docs: Vec<Map<String, Value>>,
    open_ids: Vec<String>,
    open_bytes: usize,
    rows: usize,
    has_raw: bool,
}

impl CompactSink<'_> {
    fn add(&mut self, wtxn: &mut RwTxn<'_>, doc: Map<String, Value>) -> Result<()> {
        let id = doc_id(&doc)?;
        let encoded = serde_json::to_vec(&doc)?;
        if uses_raw_row(encoded.len(), self.settings.raw_row_threshold_bytes) {
            self.rows = self.rows.saturating_add(flush_compact_bucket_stream(
                self.tmp_db,
                self.ids_db,
                wtxn,
                self.bucket,
                &mut self.open_docs,
                &mut self.open_ids,
                &mut self.open_bytes,
                self.settings,
            )?);
            self.bucket += 1;
            let raw_bucket = fnv1a64(id.as_bytes()) | RAW_BUCKET_BIT;
            stats_put(self.tmp_db, &mut *wtxn, &raw_doc_key(raw_bucket), &encoded)?;
            stats_put(self.tmp_db, &mut *wtxn, &[KEY_HAS_RAW][..], b"")?;
            let locator = (raw_bucket, 0);
            let encoded_locator = encode_raw_locator(locator);
            stats_put(self.tmp_db, &mut *wtxn, &guard_key(&id), &encoded_locator)?;
            self.ids_db.put(
                &mut *wtxn,
                &compact_id_tmp_key(fnv1a64(id.as_bytes()), &id),
                &encoded_locator,
            )?;
            self.has_raw = true;
            self.rows = self.rows.saturating_add(1);
            return Ok(());
        }
        if !self.open_docs.is_empty()
            && (self.open_docs.len() >= self.settings.bucket_max_docs
                || self
                    .open_bytes
                    .saturating_add(encoded.len())
                    .gt(&self.settings.bucket_max_bytes))
        {
            self.rows = self.rows.saturating_add(flush_compact_bucket_stream(
                self.tmp_db,
                self.ids_db,
                wtxn,
                self.bucket,
                &mut self.open_docs,
                &mut self.open_ids,
                &mut self.open_bytes,
                self.settings,
            )?);
            self.bucket += 1;
        }
        self.open_bytes = self.open_bytes.saturating_add(encoded.len());
        self.open_docs.push(doc);
        self.open_ids.push(id);
        Ok(())
    }

    fn finish(&mut self, wtxn: &mut RwTxn<'_>) -> Result<()> {
        if !self.open_docs.is_empty() {
            self.rows = self.rows.saturating_add(flush_compact_bucket_stream(
                self.tmp_db,
                self.ids_db,
                wtxn,
                self.bucket,
                &mut self.open_docs,
                &mut self.open_ids,
                &mut self.open_bytes,
                self.settings,
            )?);
            self.bucket += 1;
        }
        Ok(())
    }
}

pub fn compact(wtxn: &mut RwTxn<'_>, env: &Env, name: &str, settings: &Settings) -> Result<usize> {
    crate::memory::check("columnar_compact")?;
    clear_decoded_bucket_cache();
    clear_cached_open_tail(env, name);
    let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? else {
        return Ok(0);
    };
    let tmp_name = format!("{}__compact_tmp", db_name(name));
    let ids_name = format!("{}__compact_ids", db_name(name));
    let tmp_db = env.create_database::<Bytes, Bytes>(wtxn, Some(&tmp_name))?;
    let ids_db = env.create_database::<Bytes, Bytes>(wtxn, Some(&ids_name))?;
    tmp_db.clear(&mut *wtxn)?;
    ids_db.clear(&mut *wtxn)?;

    // Collect keys before writing the temporary database. The key list is
    // small (one entry per bucket/open row), while document payloads are never
    // held for more than one source bucket at a time.
    let mut bucket_keys = Vec::new();
    let mut open_keys = Vec::new();
    for item in db.iter(&*wtxn)? {
        let (key, _) = item?;
        match key.first() {
            Some(&KEY_BUCKET) | Some(&KEY_OPEN_ROW) | Some(&KEY_OPEN_DOC) | Some(&KEY_RAW_DOC) => {
                if key.first() == Some(&KEY_BUCKET) {
                    bucket_keys.push(key.to_vec());
                } else {
                    open_keys.push(key.to_vec());
                }
            }
            _ => {}
        }
    }

    let mut overlays: HashMap<Locator, Map<String, Value>> = HashMap::new();
    let mut deleted: HashSet<Locator> = HashSet::new();
    for item in db.iter(&*wtxn)? {
        let (key, value) = item?;
        match key.first() {
            Some(&KEY_OVERLAY) => {
                if let Some(locator) = key_locator(key) {
                    overlays.insert(locator, serde_json::from_slice(value)?);
                }
            }
            Some(&KEY_DELETED) => {
                if let Some(locator) = key_locator(key) {
                    deleted.insert(locator);
                }
            }
            _ => {}
        }
    }

    let mut sink = CompactSink {
        tmp_db: &tmp_db,
        ids_db: &ids_db,
        settings,
        bucket: 1,
        open_docs: Vec::new(),
        open_ids: Vec::new(),
        open_bytes: 0,
        rows: 0,
        has_raw: false,
    };

    for (bucket_index, key) in bucket_keys.into_iter().enumerate() {
        if bucket_index.is_multiple_of(256) {
            crate::memory::check("columnar_compact")?;
        }
        let Some(raw) = db.get(&*wtxn, &key)? else {
            continue;
        };
        let source_bucket = u64::from_be_bytes(
            key[1..9]
                .try_into()
                .map_err(|_| corrupt("malformed bucket key"))?,
        );
        for (row, doc) in decode_bucket(raw)?.into_iter().enumerate() {
            let locator = (source_bucket, row as u32);
            if deleted.contains(&locator) {
                continue;
            }
            let doc = overlays.get(&locator).cloned().unwrap_or(doc);
            sink.add(&mut *wtxn, doc)?;
        }
    }
    for (open_index, key) in open_keys.into_iter().enumerate() {
        if open_index.is_multiple_of(256) {
            crate::memory::check("columnar_compact")?;
        }
        let Some(raw) = db.get(&*wtxn, &key)? else {
            continue;
        };
        let (locator, doc) = match key.first() {
            Some(&KEY_OPEN_ROW) => {
                let Some(locator) = key_locator(&key) else {
                    continue;
                };
                let doc = serde_json::from_slice::<Map<String, Value>>(raw)?;
                (locator, doc)
            }
            Some(&KEY_OPEN_DOC) => {
                let (locator, encoded) = decode_open_doc(raw)?;
                (
                    locator,
                    serde_json::from_slice::<Map<String, Value>>(encoded)?,
                )
            }
            Some(&KEY_RAW_DOC) => {
                let raw_bucket = u64::from_be_bytes(
                    key[1..9]
                        .try_into()
                        .map_err(|_| corrupt("malformed raw document key"))?,
                );
                (
                    (raw_bucket, 0),
                    serde_json::from_slice::<Map<String, Value>>(raw)?,
                )
            }
            _ => continue,
        };
        if deleted.contains(&locator) {
            continue;
        }
        sink.add(&mut *wtxn, overlays.get(&locator).cloned().unwrap_or(doc))?;
    }
    sink.finish(&mut *wtxn)?;
    let rows = sink.rows;
    let bucket = sink.bucket;
    let has_raw = sink.has_raw;
    drop(sink);

    stats_put(
        &tmp_db,
        &mut *wtxn,
        &pointer_key(),
        &encode_pointer(bucket, 0, 0),
    )?;
    write_visible_stats(&tmp_db, wtxn, rows as u64)?;

    // Turn the spooled `(hash, id) -> locator` entries into the normal id
    // locator keys while keeping only one hash group in memory.
    let mut group: Option<(u64, Vec<Locator>)> = None;
    let mut ids_after: Option<Vec<u8>> = None;
    loop {
        crate::memory::check("columnar_compact")?;
        let pairs = next_range_pairs(&ids_db, &*wtxn, ids_after.as_deref(), 8_192)?;
        if pairs.is_empty() {
            break;
        }
        ids_after = Some(pairs.last().expect("non-empty").0.clone());
        for (key, value) in pairs {
            if key.len() < 9 {
                continue;
            }
            let hash = u64::from_be_bytes(key[1..9].try_into().expect("8 bytes"));
            let locator = decode_raw_locator(&value)?;
            match &mut group {
                Some((current, locators)) if *current == hash => locators.push(locator),
                _ => {
                    if let Some((previous, locators)) = group.take() {
                        stats_put(
                            &tmp_db,
                            &mut *wtxn,
                            &id_key(previous),
                            &encode_locators(&locators),
                        )?;
                    }
                    group = Some((hash, vec![locator]));
                }
            }
        }
    }
    if let Some((hash, locators)) = group {
        stats_put(
            &tmp_db,
            &mut *wtxn,
            &id_key(hash),
            &encode_locators(&locators),
        )?;
    }
    mark_all_guarded(&tmp_db, wtxn)?;
    failpoint("compact_before_clear")?;
    db.clear(&mut *wtxn)?;
    let mut copy_after: Option<Vec<u8>> = None;
    loop {
        let keys = next_range_keys(&tmp_db, &*wtxn, copy_after.as_deref(), 4_096)?;
        if keys.is_empty() {
            break;
        }
        copy_after = Some(keys.last().expect("non-empty").clone());
        for key in keys {
            if key == stats_key() {
                continue;
            }
            let Some(value) = tmp_db.get(&*wtxn, &key)?.map(<[u8]>::to_vec) else {
                continue;
            };
            stats_put(&db, &mut *wtxn, &key, &value)?;
        }
    }
    // The temporary database already maintained the exact counter. Copy it
    // once at the end; copying it before the data keys would double-count.
    if let Some(value) = tmp_db.get(&*wtxn, &stats_key())?.map(<[u8]>::to_vec) {
        db.put(&mut *wtxn, &stats_key(), &value)?;
    }
    tmp_db.clear(&mut *wtxn)?;
    ids_db.clear(&mut *wtxn)?;
    unmark_collection(deleted_collections(), env, name);
    mark_missing_collection(no_deletions_collections(), env, name);
    if has_raw {
        mark_raw(env, name, &db, wtxn)?;
        stats_put(&db, &mut *wtxn, &[KEY_HAS_RAW][..], b"")?;
    } else {
        unmark_collection(raw_collections(), env, name);
        unmark_collection(unraw_collections(), env, name);
        mark_missing_collection(unraw_collections(), env, name);
    }
    mark_sealed(env, name);
    clear_decoded_bucket_cache();
    clear_cached_open_tail(env, name);
    clear_segment_reader_cache();
    failpoint("compact_after_rebuild")?;
    Ok(rows)
}

/// Removes all keys owned by a columnar collection.
pub fn clear(wtxn: &mut RwTxn<'_>, env: &Env, name: &str) -> Result<()> {
    if let Some(db) = env.open_database::<Bytes, Bytes>(wtxn, Some(&db_name(name)))? {
        db.clear(&mut *wtxn)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collection::FindAndModifyOptions;
    use crate::store::Store;
    use serde_json::json;

    #[test]
    fn delete_then_reinsert_same_id_is_allowed() {
        // Regression: a deleted columnar row keeps its `_id` keys with a
        // tombstone so sealing preserves row-slot alignment. Reinserting the
        // same `_id` must reuse the tombstones slot (or clear the stale sealed
        // guard) instead of failing with `duplicate_key`. The openCypher TCK
        // deletes every fixture document between scenarios and reuses ids such
        // as `n1`, so this blocked the whole suite on the default one-shard
        // columnar collection.
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            bucket_max_docs: 2,
            storage: Storage::Legacy,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        for index in 0..5 {
            coll.insert_one(json!({"_id": format!("d{index}"), "v": index}))
                .unwrap();
        }
        store.seal_columnar("docs").unwrap();
        assert_eq!(coll.count(&json!({})).unwrap(), 5);
        assert_eq!(coll.delete(&json!({"_id": "d0"}), false).unwrap(), 1);
        assert_eq!(coll.delete(&json!({"_id": "d4"}), false).unwrap(), 1);
        assert_eq!(coll.delete(&json!({}), true).unwrap(), 3);
        for index in 0..5 {
            coll.insert_one(json!({"_id": format!("d{index}"), "v": index + 10}))
                .unwrap();
        }
        assert_eq!(coll.count(&json!({})).unwrap(), 5);
        for index in 0..5 {
            let found = coll.find_by_key(&format!("d{index}")).unwrap().unwrap();
            assert_eq!(found["v"], json!(index + 10));
        }
        // Sealing after the reinserts must not resurrect a deleted row or lose
        // a live one.
        store.seal_columnar("docs").unwrap();
        assert_eq!(coll.count(&json!({})).unwrap(), 5);
    }

    #[test]
    fn open_and_sealed_buckets_roundtrip_documents() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            bucket_max_docs: 2,
            storage: Storage::Legacy,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        assert_eq!(coll.profile(), crate::vault::CollectionProfile::Columnar);
        assert!(store
            .collections()
            .unwrap()
            .iter()
            .any(|name| name == "docs"));
        for index in 0..5 {
            coll.insert_one(json!({
                "_id": format!("doc-{index}"),
                "nested": {"value": index, "flags": [true, null, "x"]},
                "counter": index,
                "tag": if index % 2 == 0 { "even" } else { "odd" },
            }))
            .unwrap();
        }
        for index in 0..5 {
            let found = coll.find_by_key(&format!("doc-{index}")).unwrap().unwrap();
            assert_eq!(found["_id"], format!("doc-{index}"));
            assert_eq!(found["nested"]["value"], index);
            assert_eq!(found["counter"], index);
        }
        assert_eq!(coll.count(&json!({})).unwrap(), 5);
        assert_eq!(coll.count(&json!({"tag": "even"})).unwrap(), 3);
        let stats = coll.columnar_stats().unwrap().unwrap();
        assert_eq!(stats.rows, 5);
        assert_eq!(stats.sealed_buckets, 2);
        store.seal_columnar("docs").unwrap();
        assert_eq!(coll.count(&json!({})).unwrap(), 5);
        let sealed_stats = coll.columnar_stats().unwrap().unwrap();
        assert_eq!(sealed_stats.open_buckets, 0);
        assert_eq!(sealed_stats.rows, 5);
    }

    #[test]
    fn empty_collection_and_drop_are_clean() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let coll = store
            .create_columnar_collection("empty", &Settings::default())
            .unwrap();
        assert_eq!(coll.count(&json!({})).unwrap(), 0);
        assert_eq!(store.seal_columnar("empty").unwrap(), 0);
        assert_eq!(coll.columnar_stats().unwrap().unwrap().rows, 0);
        assert!(store.drop_collection("empty").unwrap());
        assert!(store.collection_profile("empty").unwrap().is_none());
    }

    #[test]
    fn update_delete_and_find_modify_work_on_open_and_sealed_buckets() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            bucket_max_docs: 2,
            storage: Storage::Legacy,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        for index in 0..5 {
            coll.insert_one(json!({
                "_id": format!("doc-{index}"),
                "group": if index % 2 == 0 { "even" } else { "odd" },
                "value": index,
            }))
            .unwrap();
        }
        assert_eq!(
            coll.find(&FindQuery {
                filter: json!({"group": "even"}),
                sort: vec![("value".into(), -1)],
                ..Default::default()
            })
            .unwrap()
            .len(),
            3
        );
        assert_eq!(
            coll.update(
                &json!({"group": "even"}),
                &json!({"$set": {"value": 100}}),
                true
            )
            .unwrap(),
            3
        );
        assert_eq!(
            coll.find(&FindQuery {
                filter: json!({"value": 100}),
                ..Default::default()
            })
            .unwrap()
            .len(),
            3
        );
        assert_eq!(
            coll.update(
                &json!({"_id": "doc-0"}),
                &json!({"$inc": {"value": 1}}),
                false
            )
            .unwrap(),
            1
        );
        let mut upsert = FindAndModifyOptions {
            filter: &json!({"_id": "upserted"}),
            update: Some(&json!({"$set": {"value": 9}})),
            sort: &[],
            new: true,
            upsert: true,
            remove: false,
            array_filters: &[],
            projection: None,
        };
        let outcome = coll.find_and_modify(&upsert).unwrap();
        assert_eq!(
            outcome.upserted_id.as_ref().and_then(Value::as_str),
            Some("upserted")
        );
        assert_eq!(outcome.value.as_ref().unwrap()["value"], 9);
        upsert.new = false;
        let removed = {
            let mut opts = upsert;
            opts.remove = true;
            opts.upsert = false;
            opts.update = None;
            coll.find_and_modify(&opts).unwrap()
        };
        assert_eq!(removed.matched, 1);
        assert_eq!(coll.find(&FindQuery::default()).unwrap().len(), 5);
        assert_eq!(coll.delete(&json!({"group": "even"}), true).unwrap(), 3);
        assert_eq!(coll.find(&FindQuery::default()).unwrap().len(), 2);
        store.seal_columnar("docs").unwrap();
        assert_eq!(coll.find(&FindQuery::default()).unwrap().len(), 2);
    }

    #[test]
    fn duplicate_id_is_rejected_without_writing() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let coll = store
            .create_columnar_collection("docs", &Settings::default())
            .unwrap();
        coll.insert_one(json!({"_id": "same", "value": 1})).unwrap();
        let error = coll
            .insert_one(json!({"_id": "same", "value": 2}))
            .unwrap_err();
        assert!(error.to_string().contains("duplicate"));
        assert_eq!(coll.count(&json!({})).unwrap(), 1);
    }

    #[test]
    fn invalid_settings_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            bucket_max_docs: 0,
            ..Default::default()
        };
        assert!(store.create_columnar_collection("docs", &settings).is_err());
        assert!(store.collection_profile("docs").unwrap().is_none());
    }

    #[test]
    fn profile_cannot_be_converted_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        store
            .create_columnar_collection("docs", &Settings::default())
            .unwrap();
        let error = match store.create_collection("docs", crate::vault::CollectionProfile::Standard)
        {
            Ok(_) => panic!("profile conversion unexpectedly succeeded"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("already exists"));
    }

    #[test]
    fn float_values_roundtrip_bit_exactly() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let coll = store
            .create_columnar_collection(
                "docs",
                &Settings {
                    bucket_max_docs: 7,
                    ..Default::default()
                },
            )
            .unwrap();
        for (id, f) in [
            ("a", 69.0f64),
            ("b", 76.14285714285714),
            ("c", 5.142857142857143),
            ("d", 63.142857142857146),
            ("e", 107.42857142857143),
            ("f", 1.5),
            ("g", 2.5),
        ] {
            coll.insert_one(json!({"_id": id, "f": f})).unwrap();
        }
        assert_eq!(
            coll.find_by_key("e").unwrap().unwrap()["f"]
                .as_f64()
                .unwrap()
                .to_bits(),
            107.42857142857143f64.to_bits()
        );
    }

    #[test]
    fn malformed_bucket_payloads_never_panic() {
        let mut state = 0x1234_5678_9abc_def0u64;
        let mut next = || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            state
        };
        for case in 0..5_000 {
            let len = (next() % 300) as usize;
            let mut payload = Vec::with_capacity(len + 5);
            payload.extend_from_slice(MAGIC);
            payload.push(FORMAT_VERSION);
            for _ in 0..len {
                payload.push((next() & 0xff) as u8);
            }
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| decode_bucket(&payload)));
            assert!(result.is_ok(), "decoder panicked on case {case}");
        }

        // Mutate a valid bucket so the fuzz reaches column and block decoders.
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            bucket_max_docs: 4,
            storage: Storage::Legacy,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        for index in 0..4 {
            coll.insert_one(json!({
                "_id": format!("d{index}"),
                "n": index,
                "f": index as f64 / 3.0,
                "s": "text",
                "arr": [1, 2, 3],
            }))
            .unwrap();
        }
        store.seal_columnar("docs").unwrap();
        let wtxn = store.read_txn().unwrap();
        let db = store
            .env()
            .open_database::<Bytes, Bytes>(&wtxn, Some(&db_name("docs")))
            .unwrap()
            .unwrap();
        let valid = db.get(&wtxn, &bucket_key(1)).unwrap().unwrap().to_vec();
        drop(wtxn);
        for _ in 0..2_000 {
            let mut payload = valid.clone();
            let mutations = 1 + (next() % 4) as usize;
            for _ in 0..mutations {
                let index = 5 + (next() as usize % (payload.len() - 5));
                payload[index] ^= 1 << (next() % 8);
            }
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| decode_bucket(&payload)));
            assert!(result.is_ok(), "decoder panicked on mutated bucket");
        }
    }

    #[test]
    fn segment_compaction_invalidates_process_caches_for_same_collection() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            bucket_max_docs: 32,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        let batch: Vec<Value> = (0..200)
            .map(|index| {
                json!({
                    "_id": format!("doc-{index:04}"),
                    "g": format!("g{}", index % 3),
                    "v": index,
                })
            })
            .collect();
        let mut wtxn = store.write_txn().unwrap();
        coll.insert_many_txn(&mut wtxn, &batch).unwrap();
        wtxn.commit().unwrap();
        // Populate the open-tail cache from a read before sealing.
        assert_eq!(coll.find_by_key("doc-0001").unwrap().unwrap()["v"], 1);
        store.seal_columnar("docs").unwrap();

        let old_gen;
        let old_scope;
        let old_bucket;
        let old_payload;
        {
            let rtxn = store.read_txn().unwrap();
            let db = store
                .env()
                .open_database::<Bytes, Bytes>(&rtxn, Some(&db_name("docs")))
                .unwrap()
                .unwrap();
            old_gen = segment_generation(&db, &rtxn).unwrap();
            old_scope = cache_scope(store.env(), "docs", &db, &rtxn).unwrap();
            let locator =
                decode_raw_locator(db.get(&rtxn, &guard_key("doc-0001")).unwrap().unwrap())
                    .unwrap();
            old_bucket = locator.0;
            old_payload = bucket_get(store.env(), "docs", &db, &rtxn, old_bucket)
                .unwrap()
                .unwrap()
                .into_owned();
            // Indexed/batch reads populate the global decoded bucket cache. Do
            // not assert cache presence: other tests share these process-global
            // caches and may clear them concurrently. The generation/scope
            // checks below prove the populated entries cannot alias this layout.
            let ids = vec!["doc-0001".to_string(), "doc-0002".to_string()];
            let docs = find_many_by_ids(&rtxn, store.env(), "docs", &ids).unwrap();
            assert_eq!(docs.len(), 2);
            let _ = (old_scope, old_bucket, old_gen);
        }

        coll.update(
            &json!({"_id": "doc-0001"}),
            &json!({"$set": {"v": 1001}}),
            false,
        )
        .unwrap();
        coll.delete(&json!({"_id": "doc-0002"}), false).unwrap();
        store.compact_columnar("docs").unwrap();

        // A reader that still holds the old snapshot can repopulate the
        // old-generation decoded cache after compaction's clears. The new
        // snapshot must never reuse that entry, even though compaction
        // renumbered buckets and reused the same bucket id.
        let new_scope;
        let new_gen;
        {
            let rtxn = store.read_txn().unwrap();
            let db = store
                .env()
                .open_database::<Bytes, Bytes>(&rtxn, Some(&db_name("docs")))
                .unwrap()
                .unwrap();
            new_gen = segment_generation(&db, &rtxn).unwrap();
            assert!(
                new_gen > old_gen,
                "compaction must bump registry generation"
            );
            new_scope = cache_scope(store.env(), "docs", &db, &rtxn).unwrap();
            assert_ne!(new_scope, old_scope);
            let new_locator =
                decode_raw_locator(db.get(&rtxn, &guard_key("doc-0001")).unwrap().unwrap())
                    .unwrap();
            assert_eq!(
                new_locator.0, old_bucket,
                "test expects compaction to reuse the bucket id"
            );
            let stale = cached_bucket_rows(old_scope, &old_payload, old_bucket).unwrap();
            assert!(
                stale.iter().flatten().any(|doc| {
                    doc.get("_id") == Some(&json!("doc-0001")) && doc.get("v") == Some(&json!(1))
                }),
                "old payload must contain the pre-update row"
            );
            assert!(
                cached_bucket_lookup(new_scope, old_bucket).is_none(),
                "new generation aliased the stale decoded bucket"
            );
            let ids = vec![
                "doc-0001".to_string(),
                "doc-0002".to_string(),
                "doc-0199".to_string(),
            ];
            let docs = find_many_by_ids(&rtxn, store.env(), "docs", &ids).unwrap();
            assert_eq!(docs.len(), 2);
            assert_eq!(docs["doc-0001"]["v"], json!(1001));
            assert!(!docs.contains_key("doc-0002"));
            assert_eq!(docs["doc-0199"]["v"], json!(199));
            let prefix = format!(
                "{:p}:{}:{}:",
                store.env(),
                store.env().path().display(),
                "docs"
            );
            assert!(
                segment_reader_cache()
                    .lock()
                    .unwrap()
                    .keys()
                    .any(|key| key.starts_with(&prefix) && key.ends_with(&format!(":{new_gen}"))),
                "segment reader cache key must use the new registry generation"
            );
        }

        // Point reads and subsequent writes must use the new locators, not
        // stale cached rows or an old open-tail pointer.
        assert_eq!(coll.find_by_key("doc-0001").unwrap().unwrap()["v"], 1001);
        assert!(coll.find_by_key("doc-0002").unwrap().is_none());
        assert_eq!(coll.find_by_key("doc-0199").unwrap().unwrap()["v"], 199);
        let updated = coll
            .update(
                &json!({"_id": "doc-0001"}),
                &json!({"$set": {"v": 2002}}),
                false,
            )
            .unwrap();
        assert_eq!(updated, 1);
        assert_eq!(coll.find_by_key("doc-0001").unwrap().unwrap()["v"], 2002);
        coll.insert_one(json!({"_id": "doc-new", "v": 3003}))
            .unwrap();
        assert_eq!(coll.find_by_key("doc-new").unwrap().unwrap()["v"], 3003);
        assert_eq!(coll.count(&json!({})).unwrap(), 200);
    }

    #[test]
    fn segment_registry_mutations_bump_persisted_generation() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            bucket_max_docs: 16,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        let read_gen = || {
            let rtxn = store.read_txn().unwrap();
            let db = store
                .env()
                .open_database::<Bytes, Bytes>(&rtxn, Some(&db_name("docs")))
                .unwrap()
                .unwrap();
            segment_generation(&db, &rtxn).unwrap()
        };
        assert_eq!(read_gen(), 0);
        for index in 0..40 {
            coll.insert_one(json!({"_id": format!("id-{index}"), "v": index}))
                .unwrap();
        }
        store.seal_columnar("docs").unwrap();
        let after_flush = read_gen();
        assert!(
            after_flush > 0,
            "flush_segment_pending must bump the persisted generation"
        );
        let segment_path = {
            let rtxn = store.read_txn().unwrap();
            let db = store
                .env()
                .open_database::<Bytes, Bytes>(&rtxn, Some(&db_name("docs")))
                .unwrap()
                .unwrap();
            let (_, raw) = db
                .prefix_iter(&rtxn, &[KEY_SEG][..])
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            let record: SegmentRecord = bincode::deserialize(raw).unwrap();
            store.env().path().join(record.path)
        };
        std::fs::remove_file(&segment_path).unwrap();
        let dropped = store.gc_columnar_segments("docs").unwrap();
        assert!(dropped >= 1);
        let after_gc = read_gen();
        assert!(
            after_gc > after_flush,
            "dropping a missing registry entry must bump the persisted generation"
        );
    }

    #[test]
    fn compact_batch_env_opts_out_of_raw_staging() {
        assert_eq!(batch_staging_flags(false, false), (false, true));
        assert_eq!(batch_staging_flags(false, true), (false, false));
        assert_eq!(batch_staging_flags(true, false), (true, true));
        assert_eq!(batch_staging_flags(true, true), (true, true));
    }

    #[test]
    fn unknown_bucket_version_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            bucket_max_docs: 1,
            storage: Storage::Legacy,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        coll.insert_one(json!({"_id": "a", "value": 1})).unwrap();
        coll.insert_one(json!({"_id": "b", "value": 2})).unwrap();
        store.compact_columnar("docs").unwrap();
        let mut wtxn = store.write_txn().unwrap();
        let db = store
            .env()
            .open_database::<Bytes, Bytes>(&wtxn, Some(&db_name("docs")))
            .unwrap()
            .unwrap();
        let mut payload = db.get(&wtxn, &bucket_key(1)).unwrap().unwrap().to_vec();
        assert_eq!(&payload[..4], MAGIC);
        payload[4] = FORMAT_VERSION + 1;
        stats_put(&db, &mut wtxn, &bucket_key(1), &payload).unwrap();
        wtxn.commit().unwrap();
        let error = coll.find_by_key("a").unwrap_err();
        assert!(error.to_string().contains("bad header"), "{error}");
        let error = coll.find(&FindQuery::default()).unwrap_err();
        assert!(error.to_string().contains("bad header"), "{error}");
        let mut wtxn = store.write_txn().unwrap();
        let error = compact(&mut wtxn, store.env(), "docs", &settings).unwrap_err();
        assert!(error.to_string().contains("bad header"), "{error}");
    }

    #[test]
    fn compaction_reencodes_with_current_version_and_settings() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            bucket_max_docs: 2,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        for index in 0..5 {
            coll.insert_one(json!({"_id": format!("doc-{index}"), "value": index}))
                .unwrap();
        }
        coll.update(
            &json!({"_id": "doc-1"}),
            &json!({"$set": {"value": 100}}),
            false,
        )
        .unwrap();
        coll.delete(&json!({"_id": "doc-2"}), false).unwrap();
        let changed = Settings {
            bucket_max_docs: 3,
            bucket_max_bytes: 128 * 1024,
            storage: Storage::Legacy,
            ..Default::default()
        };
        store.set_columnar_settings("docs", &changed).unwrap();
        assert_eq!(store.compact_columnar("docs").unwrap(), 4);
        assert_eq!(coll.count(&json!({})).unwrap(), 4);
        assert_eq!(coll.find_by_key("doc-1").unwrap().unwrap()["value"], 100);
        assert!(coll.find_by_key("doc-2").unwrap().is_none());
        let wtxn = store.write_txn().unwrap();
        let db = store
            .env()
            .open_database::<Bytes, Bytes>(&wtxn, Some(&db_name("docs")))
            .unwrap()
            .unwrap();
        let mut sealed = 0;
        for item in db.iter(&wtxn).unwrap() {
            let (key, value) = item.unwrap();
            if key.first() != Some(&KEY_BUCKET) {
                continue;
            }
            sealed += 1;
            assert_eq!(&value[..4], MAGIC);
            assert_eq!(value[4], FORMAT_VERSION);
        }
        assert!(sealed > 0);
        drop(wtxn);
        assert_eq!(store.columnar_settings("docs").unwrap(), Some(changed));
        drop(coll);
        drop(store);
        let store = Store::open(dir.path()).unwrap();
        assert_eq!(store.columnar_stats("docs").unwrap().unwrap().rows, 4);
    }

    #[test]
    fn invalid_settings_leave_previous_settings_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let initial = Settings {
            bucket_max_docs: 64,
            ..Default::default()
        };
        store.create_columnar_collection("docs", &initial).unwrap();
        let invalid = Settings {
            bucket_max_docs: HARD_MAX_COLUMN_ROWS + 1,
            ..Default::default()
        };
        assert!(store.set_columnar_settings("docs", &invalid).is_err());
        assert_eq!(store.columnar_settings("docs").unwrap(), Some(initial));
        assert!(store
            .set_columnar_settings("plain", &Settings::default())
            .is_err());
    }

    #[test]
    fn id_hash_collision_chain_keeps_both_docs() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let coll = store
            .create_columnar_collection("docs", &Settings::default())
            .unwrap();
        coll.insert_one(json!({"_id": "a", "value": 1})).unwrap();
        // Force a collision by inserting a second locator for a different id
        // directly through the public write transaction.
        let mut wtxn = store.write_txn().unwrap();
        let db = store
            .env()
            .create_database::<Bytes, Bytes>(&mut wtxn, Some(&db_name("docs")))
            .unwrap();
        let encoded = serde_json::to_vec(&json!({"_id": "b", "value": 2})).unwrap();
        stats_put(&db, &mut wtxn, &open_row_key(1, 1), &encoded).unwrap();
        let hash = fnv1a64(b"b");
        let mut locators = read_locators(&wtxn, &db, hash).unwrap();
        locators.push((1, 1));
        stats_put(&db, &mut wtxn, &id_key(hash), &encode_locators(&locators)).unwrap();
        stats_put(&db, &mut wtxn, &pointer_key(), &encode_pointer(1, 2, 0)).unwrap();
        wtxn.commit().unwrap();
        assert_eq!(coll.find_by_key("b").unwrap().unwrap()["value"], 2);
        assert_eq!(coll.find_by_key("a").unwrap().unwrap()["value"], 1);
    }
    #[test]
    fn stats_after_writes_match_a_fresh_full_scan() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let coll = store
            .create_columnar_collection("docs", &Settings::default())
            .unwrap();
        let docs: Vec<Value> = (0..1000)
            .map(|i| json!({"_id": format!("doc-{i:04}"), "n": i, "kind": "x"}))
            .collect();
        let mut wtxn = store.write_txn().unwrap();
        coll.insert_many_txn(&mut wtxn, &docs).unwrap();
        wtxn.commit().unwrap();
        for i in 0..100 {
            coll.update(
                &json!({"_id": format!("doc-{i:04}")}),
                &json!({"$set": {"n": i + 1}}),
                false,
            )
            .unwrap();
        }
        for i in 0..50 {
            coll.delete(&json!({"_id": format!("doc-{i:04}")}), false)
                .unwrap();
        }
        coll.insert_one(json!({"_id": "raw-big", "payload": "x".repeat(40_000)}))
            .unwrap();
        store.seal_columnar("docs").unwrap();
        STATS_LEGACY_ENTRIES.store(0, std::sync::atomic::Ordering::Relaxed);
        let cached = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(
            STATS_LEGACY_ENTRIES.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "metrics must use the write-maintained counter, not a scan"
        );
        let rtxn = store.read_txn().unwrap();
        let scanned = stats_full_scan(&rtxn, store.env(), "docs").unwrap();
        rtxn.commit().unwrap();
        assert_eq!(cached.rows, scanned.rows);
        assert_eq!(cached.buckets, scanned.buckets);
        assert_eq!(cached.open_buckets, scanned.open_buckets);
        assert_eq!(cached.sealed_buckets, scanned.sealed_buckets);
        assert_eq!(cached.id_entries, scanned.id_entries);
        assert_eq!(cached.deletes, scanned.deletes);
        assert_eq!(cached.data_bytes, scanned.data_bytes);
        assert_eq!(cached.open_bytes, scanned.open_bytes);
        assert_eq!(cached.sealed_bytes, scanned.sealed_bytes);
        assert_eq!(cached.id_bytes, scanned.id_bytes);
        assert_eq!(cached.raw_bytes, scanned.raw_bytes);
        assert_eq!(cached.raw_rows, scanned.raw_rows);
        assert_eq!(cached.raw_rows, 1);
        assert!(cached.raw_bytes > 40_000);

        store.compact_columnar("docs").unwrap();
        STATS_LEGACY_ENTRIES.store(0, std::sync::atomic::Ordering::Relaxed);
        let compacted = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(
            STATS_LEGACY_ENTRIES.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "compacted stats must stay counter-based"
        );
        let rtxn = store.read_txn().unwrap();
        let scanned = stats_full_scan(&rtxn, store.env(), "docs").unwrap();
        rtxn.commit().unwrap();
        assert_eq!(compacted.rows, scanned.rows);
        assert_eq!(compacted.buckets, scanned.buckets);
        assert_eq!(compacted.open_buckets, scanned.open_buckets);
        assert_eq!(compacted.sealed_buckets, scanned.sealed_buckets);
        assert_eq!(compacted.id_entries, scanned.id_entries);
        assert_eq!(compacted.deletes, scanned.deletes);
        assert_eq!(compacted.data_bytes, scanned.data_bytes);
        assert_eq!(compacted.open_bytes, scanned.open_bytes);
        assert_eq!(compacted.sealed_bytes, scanned.sealed_bytes);
        assert_eq!(compacted.id_bytes, scanned.id_bytes);
        assert_eq!(compacted.raw_bytes, scanned.raw_bytes);
        assert_eq!(compacted.raw_rows, scanned.raw_rows);
        assert_eq!(compacted.raw_rows, 1);
    }
    #[test]
    fn stats_cache_survives_full_compaction_with_raw_rows() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            storage: Storage::Legacy,
            bucket_max_docs: 8,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        for i in 0..40 {
            coll.insert_one(json!({"_id": format!("doc-{i:03}"), "n": i}))
                .unwrap();
        }
        coll.insert_one(json!({"_id": "big-a", "payload": "a".repeat(40_000)}))
            .unwrap();
        coll.insert_one(json!({"_id": "big-b", "payload": "b".repeat(40_000)}))
            .unwrap();
        coll.delete(&json!({"_id": "doc-000"}), false).unwrap();
        store.compact_columnar("docs").unwrap();
        let cached = store.columnar_stats("docs").unwrap().unwrap();
        let rtxn = store.read_txn().unwrap();
        let scanned = stats_full_scan(&rtxn, store.env(), "docs").unwrap();
        rtxn.commit().unwrap();
        assert_eq!(cached.rows, scanned.rows);
        assert_eq!(cached.buckets, scanned.buckets);
        assert_eq!(cached.open_buckets, scanned.open_buckets);
        assert_eq!(cached.sealed_buckets, scanned.sealed_buckets);
        assert_eq!(cached.id_entries, scanned.id_entries);
        assert_eq!(cached.deletes, scanned.deletes);
        assert_eq!(cached.data_bytes, scanned.data_bytes);
        assert_eq!(cached.open_bytes, scanned.open_bytes);
        assert_eq!(cached.sealed_bytes, scanned.sealed_bytes);
        assert_eq!(cached.id_bytes, scanned.id_bytes);
        assert_eq!(cached.raw_bytes, scanned.raw_bytes);
        assert_eq!(cached.raw_rows, scanned.raw_rows);
        assert_eq!(cached.raw_rows, 2);
    }

    fn raw_doc_key_count(store: &Store, name: &str) -> usize {
        let rtxn = store.read_txn().unwrap();
        let db = store
            .env()
            .open_database::<Bytes, Bytes>(&rtxn, Some(&db_name(name)))
            .unwrap()
            .unwrap();
        let count = db.prefix_iter(&rtxn, &[KEY_RAW_DOC][..]).unwrap().count();
        rtxn.commit().unwrap();
        count
    }

    fn raw_staging_bucket_count(store: &Store, name: &str) -> usize {
        let rtxn = store.read_txn().unwrap();
        let db = store
            .env()
            .open_database::<Bytes, Bytes>(&rtxn, Some(&db_name(name)))
            .unwrap()
            .unwrap();
        let count = db
            .prefix_iter(&rtxn, &[KEY_BUCKET][..])
            .unwrap()
            .filter_map(|item| item.ok())
            .filter(|(_, value)| value.starts_with(WRITE_MAGIC))
            .count();
        rtxn.commit().unwrap();
        count
    }

    #[test]
    fn settings_raw_row_threshold_defaults_aliases_and_validation() {
        let settings: Settings = serde_json::from_value(json!({
            "bucket_max_docs": 512,
            "bucket_max_bytes": 524288,
            "compression": "balanced",
            "storage": "segment",
        }))
        .unwrap();
        assert_eq!(
            settings.raw_row_threshold_bytes,
            DEFAULT_RAW_ROW_THRESHOLD_BYTES
        );
        assert_eq!(settings, Settings::default());

        let aliased: Settings =
            serde_json::from_value(json!({"rawRowThresholdBytes": 1024})).unwrap();
        assert_eq!(aliased.raw_row_threshold_bytes, 1024);
        let zero = Settings {
            raw_row_threshold_bytes: 0,
            ..Default::default()
        };
        zero.validate().unwrap();
        let max = Settings {
            raw_row_threshold_bytes: crate::store::MAX_DOCUMENT_BYTES,
            ..Default::default()
        };
        max.validate().unwrap();
        let too_large = Settings {
            raw_row_threshold_bytes: crate::store::MAX_DOCUMENT_BYTES + 1,
            ..Default::default()
        };
        assert!(too_large.validate().is_err());
        assert!(parse_settings(br#"{"rawRowThresholdBytes": 1024}"#)
            .unwrap()
            .validate()
            .is_ok());
        assert!(parse_settings(br#"{"raw_row_threshold_bytes": 1048577}"#).is_err());
    }

    #[test]
    fn threshold_zero_never_writes_raw_sidecars_single_and_batch() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            storage: Storage::Legacy,
            raw_row_threshold_bytes: 0,
            bucket_max_docs: 8,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        let single_payload = "s".repeat(40 * 1024);
        coll.insert_one(json!({"_id": "single", "payload": single_payload}))
            .unwrap();
        let batch: Vec<Value> = (0..8)
            .map(|index| {
                json!({
                    "_id": format!("batch-{index}"),
                    "payload": "b".repeat(80 * 1024),
                })
            })
            .collect();
        let mut wtxn = store.write_txn().unwrap();
        coll.insert_many_txn(&mut wtxn, &batch).unwrap();
        wtxn.commit().unwrap();

        let stats = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(stats.rows, 9);
        assert_eq!(stats.raw_rows, 0);
        assert_eq!(stats.raw_bytes, 0);
        assert_eq!(raw_doc_key_count(&store, "docs"), 0);
        assert_eq!(coll.count(&json!({})).unwrap(), 9);
        assert_eq!(
            coll.find_by_key("single").unwrap().unwrap()["payload"],
            json!(single_payload)
        );
        assert_eq!(
            coll.find_by_key("batch-7").unwrap().unwrap()["payload"],
            json!("b".repeat(80 * 1024))
        );

        store.seal_columnar("docs").unwrap();
        store.compact_columnar("docs").unwrap();
        let compacted = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(compacted.rows, 9);
        assert_eq!(compacted.raw_rows, 0);
        assert_eq!(compacted.raw_bytes, 0);
        assert_eq!(raw_doc_key_count(&store, "docs"), 0);
        assert_eq!(
            coll.find_by_key("batch-3").unwrap().unwrap()["payload"],
            json!("b".repeat(80 * 1024))
        );
    }

    #[test]
    fn raw_stats_count_sidecars_only_and_old_cache_magic_falls_back() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            storage: Storage::Legacy,
            raw_row_threshold_bytes: 1024,
            bucket_max_docs: 4,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        coll.insert_one(json!({"_id": "small", "n": 1})).unwrap();
        coll.insert_one(json!({"_id": "raw", "payload": "r".repeat(2048)}))
            .unwrap();
        let cached = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(cached.rows, 2);
        assert_eq!(cached.raw_rows, 1);
        assert!(cached.raw_bytes > 2048);
        let rtxn = store.read_txn().unwrap();
        let raw_bytes = raw_doc_bytes(&rtxn, store.env(), "docs").unwrap();
        let scanned = stats_full_scan(&rtxn, store.env(), "docs").unwrap();
        rtxn.commit().unwrap();
        assert_eq!(cached.raw_bytes, raw_bytes);
        assert_eq!(scanned.raw_bytes, cached.raw_bytes);
        assert_eq!(scanned.raw_rows, 1);
        assert!(
            raw_docs_need_compaction(&store.read_txn().unwrap(), store.env(), "docs", 0).unwrap()
        );
        assert!(
            !raw_docs_need_compaction(&store.read_txn().unwrap(), store.env(), "docs", 1024)
                .unwrap()
        );

        // Raw staging buckets are not adaptive sidecars: their stats must not
        // inflate raw_rows/raw_bytes.
        let mut staged = Stats::default();
        let payload = encode_bucket_raw_parts(&[serde_json::to_vec(&json!({
            "_id": "staged",
            "payload": "q".repeat(4096),
        }))
        .unwrap()]);
        apply_stats_entry(&mut staged, &bucket_key(9), &payload, 1);
        assert_eq!(staged.raw_rows, 0);
        assert_eq!(staged.raw_bytes, 0);

        // An old NS2 stats cache is rejected by magic and rebuilt by scanning.
        let mut wtxn = store.write_txn().unwrap();
        let db = store
            .env()
            .open_database::<Bytes, Bytes>(&wtxn, Some(&db_name("docs")))
            .unwrap()
            .unwrap();
        let mut old = Vec::new();
        old.extend_from_slice(&cached.rows.to_be_bytes());
        old.extend_from_slice(b"NS2\0");
        old.extend_from_slice(b"old-cache");
        db.put(&mut wtxn, &stats_key(), &old).unwrap();
        wtxn.commit().unwrap();
        STATS_LEGACY_ENTRIES.store(0, std::sync::atomic::Ordering::Relaxed);
        let rebuilt = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(rebuilt.rows, cached.rows);
        assert_eq!(rebuilt.raw_rows, cached.raw_rows);
        assert_eq!(rebuilt.raw_bytes, cached.raw_bytes);
        assert!(STATS_LEGACY_ENTRIES.load(std::sync::atomic::Ordering::Relaxed) > 0);
        // The writable read path persists the upgraded NS3 cache once.
        let persisted = {
            let rtxn = store.read_txn().unwrap();
            let db = store
                .env()
                .open_database::<Bytes, Bytes>(&rtxn, Some(&db_name("docs")))
                .unwrap()
                .unwrap();
            let raw = db.get(&rtxn, &stats_key()).unwrap().unwrap().to_vec();
            rtxn.commit().unwrap();
            raw
        };
        assert_eq!(&persisted[8..12], b"NS3\0");
        STATS_LEGACY_ENTRIES.store(0, std::sync::atomic::Ordering::Relaxed);
        let cached_read = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(cached_read.rows, cached.rows);
        assert_eq!(cached_read.raw_rows, cached.raw_rows);
        assert_eq!(cached_read.raw_bytes, cached.raw_bytes);
        assert_eq!(
            STATS_LEGACY_ENTRIES.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "subsequent stats reads must use the upgraded NS3 cache"
        );
    }

    #[test]
    fn legacy_compaction_migrates_raw_rows_on_threshold_zero_and_raise() {
        for threshold in [0usize, 64 * 1024] {
            let dir = tempfile::tempdir().unwrap();
            let store = Store::open(dir.path()).unwrap();
            let settings = Settings {
                storage: Storage::Legacy,
                bucket_max_docs: 8,
                ..Default::default()
            };
            let coll = store.create_columnar_collection("docs", &settings).unwrap();
            for index in 0..10 {
                coll.insert_one(json!({"_id": format!("small-{index}"), "n": index}))
                    .unwrap();
            }
            let big = "x".repeat(40 * 1024);
            coll.insert_one(json!({"_id": "big-a", "payload": big}))
                .unwrap();
            coll.insert_one(json!({"_id": "big-b", "payload": big}))
                .unwrap();
            let before = store.columnar_stats("docs").unwrap().unwrap();
            assert_eq!(before.raw_rows, 2, "threshold {threshold}");
            assert!(before.raw_bytes > 2 * 40_000);
            assert_eq!(raw_doc_key_count(&store, "docs"), 2);
            assert_eq!(
                coll.update(&json!({"_id": "big-a"}), &json!({"$set": {"n": 1}}), false,)
                    .unwrap(),
                1
            );
            assert_eq!(coll.delete(&json!({"_id": "small-0"}), false).unwrap(), 1);
            assert_eq!(coll.count(&json!({})).unwrap(), 11);
            drop(coll);

            store
                .set_columnar_settings(
                    "docs",
                    &Settings {
                        raw_row_threshold_bytes: threshold,
                        ..settings.clone()
                    },
                )
                .unwrap();
            store.compact_columnar("docs").unwrap();
            let after = store.columnar_stats("docs").unwrap().unwrap();
            assert_eq!(after.rows, 11, "threshold {threshold}");
            assert_eq!(after.raw_rows, 0, "threshold {threshold}: {after:?}");
            assert_eq!(after.raw_bytes, 0, "threshold {threshold}: {after:?}");
            assert_eq!(raw_doc_key_count(&store, "docs"), 0);
            let coll = store.collection("docs").unwrap();
            assert_eq!(coll.find_by_key("big-a").unwrap().unwrap()["n"], 1);
            assert_eq!(
                coll.find_by_key("big-a").unwrap().unwrap()["payload"],
                json!(big)
            );
            assert_eq!(
                coll.find_by_key("big-b").unwrap().unwrap()["payload"],
                json!(big)
            );
            assert!(coll.find_by_key("small-0").unwrap().is_none());
            assert_eq!(coll.count(&json!({})).unwrap(), 11);
            // New writes follow the updated threshold as well.
            coll.insert_one(json!({"_id": "new-big", "payload": "y".repeat(40 * 1024)}))
                .unwrap();
            assert_eq!(store.columnar_stats("docs").unwrap().unwrap().raw_rows, 0);
            assert_eq!(
                coll.find_by_key("new-big").unwrap().unwrap()["payload"],
                json!("y".repeat(40 * 1024))
            );
            drop(coll);
            drop(store);
            let reopened = Store::open(dir.path()).unwrap();
            assert_eq!(
                reopened
                    .collection("docs")
                    .unwrap()
                    .count(&json!({}))
                    .unwrap(),
                12
            );
            let stats = reopened.columnar_stats("docs").unwrap().unwrap();
            assert_eq!(stats.raw_rows, 0);
            assert_eq!(stats.raw_bytes, 0);
        }
    }

    #[test]
    fn read_only_store_keeps_ns2_stats_cache_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let (cached, old) = {
            let store = Store::open(dir.path()).unwrap();
            let settings = Settings {
                storage: Storage::Legacy,
                raw_row_threshold_bytes: 1024,
                bucket_max_docs: 4,
                ..Default::default()
            };
            let coll = store.create_columnar_collection("docs", &settings).unwrap();
            coll.insert_one(json!({"_id": "small", "n": 1})).unwrap();
            coll.insert_one(json!({"_id": "raw", "payload": "r".repeat(2048)}))
                .unwrap();
            let cached = store.columnar_stats("docs").unwrap().unwrap();
            let mut wtxn = store.write_txn().unwrap();
            let db = store
                .env()
                .open_database::<Bytes, Bytes>(&wtxn, Some(&db_name("docs")))
                .unwrap()
                .unwrap();
            let mut old = Vec::new();
            old.extend_from_slice(&cached.rows.to_be_bytes());
            old.extend_from_slice(b"NS2\0");
            old.extend_from_slice(b"old-cache");
            db.put(&mut wtxn, &stats_key(), &old).unwrap();
            wtxn.commit().unwrap();
            drop(coll);
            store.close();
            (cached, old)
        };

        let store = Store::open_read_only(dir.path()).unwrap();
        let coll = store.collection("docs").unwrap();
        let first = coll.columnar_stats().unwrap().unwrap();
        let second = coll.columnar_stats().unwrap().unwrap();
        let store_first = store.columnar_stats("docs").unwrap().unwrap();
        let store_second = store.columnar_stats("docs").unwrap().unwrap();
        for stats in [&first, &second, &store_first, &store_second] {
            assert_eq!(stats.rows, cached.rows);
            assert_eq!(stats.raw_rows, cached.raw_rows);
            assert_eq!(stats.raw_bytes, cached.raw_bytes);
        }
        assert_eq!(first, second);
        assert_eq!(store_first, store_second);
        drop(coll);
        let persisted = {
            let rtxn = store.read_txn().unwrap();
            let db = store
                .env()
                .open_database::<Bytes, Bytes>(&rtxn, Some(&db_name("docs")))
                .unwrap()
                .unwrap();
            let raw = db.get(&rtxn, &stats_key()).unwrap().unwrap().to_vec();
            rtxn.commit().unwrap();
            raw
        };
        assert_eq!(persisted, old, "read-only stats must not rewrite NS2 cache");
        assert_eq!(&persisted[8..12], b"NS2\0");
        store.close();
    }

    #[test]
    fn legacy_compaction_escalates_for_raw_docs_without_dirty_rows() {
        // Only KEY_RAW_DOC sidecars, no tombstones or overlays: lowering the
        // threshold to 0 and raising it above a raw row must still select full
        // compaction through `raw_docs_need_compaction`.
        for threshold in [0usize, 64 * 1024] {
            let dir = tempfile::tempdir().unwrap();
            let store = Store::open(dir.path()).unwrap();
            let settings = Settings {
                storage: Storage::Legacy,
                ..Default::default()
            };
            let coll = store.create_columnar_collection("docs", &settings).unwrap();
            let payload = "r".repeat(40 * 1024);
            coll.insert_one(json!({"_id": "raw-1", "payload": payload}))
                .unwrap();
            coll.insert_one(json!({"_id": "raw-2", "payload": payload}))
                .unwrap();
            let before = store.columnar_stats("docs").unwrap().unwrap();
            assert_eq!(before.rows, 2);
            assert_eq!(before.deletes, 0);
            assert_eq!(before.raw_rows, 2);
            assert!(before.raw_bytes > 2 * 40_000);
            assert_eq!(store.columnar_overlay_count("docs").unwrap(), 0);
            assert!(!raw_docs_need_compaction(
                &store.read_txn().unwrap(),
                store.env(),
                "docs",
                DEFAULT_RAW_ROW_THRESHOLD_BYTES,
            )
            .unwrap());
            store
                .set_columnar_settings(
                    "docs",
                    &Settings {
                        raw_row_threshold_bytes: threshold,
                        ..settings.clone()
                    },
                )
                .unwrap();
            assert!(raw_docs_need_compaction(
                &store.read_txn().unwrap(),
                store.env(),
                "docs",
                threshold,
            )
            .unwrap());
            store.compact_columnar("docs").unwrap();
            let after = store.columnar_stats("docs").unwrap().unwrap();
            assert_eq!(after.rows, 2, "threshold {threshold}");
            assert_eq!(after.raw_rows, 0, "threshold {threshold}: {after:?}");
            assert_eq!(after.raw_bytes, 0, "threshold {threshold}: {after:?}");
            assert_eq!(raw_doc_key_count(&store, "docs"), 0);
            let coll = store.collection("docs").unwrap();
            assert_eq!(
                coll.find_by_key("raw-1").unwrap().unwrap()["payload"],
                json!(payload)
            );
            assert_eq!(
                coll.find_by_key("raw-2").unwrap().unwrap()["payload"],
                json!(payload)
            );
        }

        // Mixed pinned/eligible: raising the threshold to 64 KiB migrates the
        // 40 KiB row into a compact bucket while the 80 KiB row stays a pinned
        // KEY_RAW_DOC sidecar and must not re-trigger compaction.
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            storage: Storage::Legacy,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        let eligible_payload = "e".repeat(40 * 1024);
        let pinned_payload = "p".repeat(80 * 1024);
        coll.insert_one(json!({"_id": "eligible", "payload": eligible_payload}))
            .unwrap();
        coll.insert_one(json!({"_id": "pinned", "payload": pinned_payload}))
            .unwrap();
        let threshold = 64 * 1024;
        store
            .set_columnar_settings(
                "docs",
                &Settings {
                    raw_row_threshold_bytes: threshold,
                    ..settings
                },
            )
            .unwrap();
        assert!(raw_docs_need_compaction(
            &store.read_txn().unwrap(),
            store.env(),
            "docs",
            threshold,
        )
        .unwrap());
        store.compact_columnar("docs").unwrap();
        let after = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(after.rows, 2);
        assert_eq!(after.raw_rows, 1, "{after:?}");
        assert!(after.raw_bytes > 80_000, "{after:?}");
        assert_eq!(after.open_bytes, after.raw_bytes);
        assert_eq!(raw_doc_key_count(&store, "docs"), 1);
        assert_eq!(
            store
                .columnar_raw_eligible_bytes("docs", threshold)
                .unwrap(),
            0
        );
        assert!(!raw_docs_need_compaction(
            &store.read_txn().unwrap(),
            store.env(),
            "docs",
            threshold,
        )
        .unwrap());
        assert!(!raw_staging_buckets_need_compaction(
            &store.read_txn().unwrap(),
            store.env(),
            "docs",
            threshold,
        )
        .unwrap());
        let coll = store.collection("docs").unwrap();
        assert_eq!(
            coll.find_by_key("eligible").unwrap().unwrap()["payload"],
            json!(eligible_payload)
        );
        assert_eq!(
            coll.find_by_key("pinned").unwrap().unwrap()["payload"],
            json!(pinned_payload)
        );
        assert_eq!(coll.count(&json!({})).unwrap(), 2);
    }

    #[test]
    fn legacy_compaction_rewrites_mixed_raw_staging_bucket_and_settles() {
        // A mixed batch produces a raw KEY_BUCKET staging bucket containing a
        // large row. At the default threshold reencode_compact would skip it
        // forever; compaction must choose full compact and move the large row
        // to a KEY_RAW_DOC sidecar.
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            storage: Storage::Legacy,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        let payload = "x".repeat(40 * 1024);
        let batch = vec![
            json!({"_id": "small", "n": 1}),
            json!({"_id": "large", "payload": payload}),
        ];
        let mut wtxn = store.write_txn().unwrap();
        coll.insert_many_txn(&mut wtxn, &batch).unwrap();
        wtxn.commit().unwrap();
        let before = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(before.rows, 2);
        assert_eq!(before.raw_rows, 0);
        assert_eq!(before.raw_bytes, 0);
        assert!(before.open_bytes > 40_000, "{before:?}");
        assert_eq!(raw_staging_bucket_count(&store, "docs"), 1);
        drop(coll);
        assert!(raw_staging_buckets_need_compaction(
            &store.read_txn().unwrap(),
            store.env(),
            "docs",
            DEFAULT_RAW_ROW_THRESHOLD_BYTES,
        )
        .unwrap());

        store.compact_columnar("docs").unwrap();
        let after = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(after.rows, 2);
        assert_eq!(raw_staging_bucket_count(&store, "docs"), 0);
        assert_eq!(after.raw_rows, 1);
        assert!(after.raw_bytes > 40_000, "{after:?}");
        assert_eq!(raw_doc_key_count(&store, "docs"), 1);
        assert_eq!(after.open_bytes, after.raw_bytes);
        assert_eq!(
            store
                .columnar_raw_eligible_bytes("docs", DEFAULT_RAW_ROW_THRESHOLD_BYTES)
                .unwrap(),
            0
        );
        assert!(!raw_docs_need_compaction(
            &store.read_txn().unwrap(),
            store.env(),
            "docs",
            DEFAULT_RAW_ROW_THRESHOLD_BYTES,
        )
        .unwrap());
        let coll = store.collection("docs").unwrap();
        assert_eq!(coll.find_by_key("small").unwrap().unwrap()["n"], 1);
        assert_eq!(
            coll.find_by_key("large").unwrap().unwrap()["payload"],
            json!(payload)
        );
        assert_eq!(coll.count(&json!({})).unwrap(), 2);
    }

    #[test]
    fn legacy_compaction_rewrites_forced_raw_staging_bucket_at_threshold_zero() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            storage: Storage::Legacy,
            raw_row_threshold_bytes: 0,
            bucket_max_docs: 4,
            ..Default::default()
        };
        store.create_columnar_collection("docs", &settings).unwrap();
        let encoded = serde_json::to_vec(&json!({
            "_id": "staged-big",
            "payload": "z".repeat(40 * 1024),
        }))
        .unwrap();
        let payload = encode_bucket_raw_parts(&[encoded]);
        let mut wtxn = store.write_txn().unwrap();
        let db = store
            .env()
            .open_database::<Bytes, Bytes>(&wtxn, Some(&db_name("docs")))
            .unwrap()
            .unwrap();
        stats_put(&db, &mut wtxn, &bucket_key(1), &payload).unwrap();
        stats_put(
            &db,
            &mut wtxn,
            &guard_key("staged-big"),
            &encode_raw_locator((1, 0)),
        )
        .unwrap();
        stats_put(&db, &mut wtxn, &pointer_key(), &encode_pointer(2, 0, 0)).unwrap();
        wtxn.commit().unwrap();
        let before = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(before.rows, 1);
        assert_eq!(raw_staging_bucket_count(&store, "docs"), 1);
        assert!(before.open_bytes > 40_000);

        // Threshold 0 disables raw layout; compaction re-encodes the forced
        // raw staging bucket into compact columns in one pass.
        store.compact_columnar("docs").unwrap();
        let after = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(after.rows, 1);
        assert_eq!(after.raw_rows, 0);
        assert_eq!(after.raw_bytes, 0);
        assert_eq!(after.open_bytes, 0);
        assert_eq!(raw_staging_bucket_count(&store, "docs"), 0);
        let coll = store.collection("docs").unwrap();
        assert_eq!(
            coll.find_by_key("staged-big").unwrap().unwrap()["payload"],
            json!("z".repeat(40 * 1024))
        );
        assert_eq!(coll.count(&json!({})).unwrap(), 1);
    }

    #[test]
    fn reencode_compacts_raw_staging_bucket_when_threshold_zero() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            storage: Storage::Legacy,
            raw_row_threshold_bytes: 0,
            bucket_max_docs: 4,
            ..Default::default()
        };
        store.create_columnar_collection("docs", &settings).unwrap();
        let encoded = serde_json::to_vec(&json!({
            "_id": "staged-big",
            "payload": "z".repeat(40 * 1024),
        }))
        .unwrap();
        let payload = encode_bucket_raw_parts(&[encoded]);
        assert!(!raw_bucket_has_large_row(&payload, 0).unwrap());
        assert!(raw_bucket_has_large_row(&payload, DEFAULT_RAW_ROW_THRESHOLD_BYTES).unwrap());
        let mut wtxn = store.write_txn().unwrap();
        let db = store
            .env()
            .open_database::<Bytes, Bytes>(&wtxn, Some(&db_name("docs")))
            .unwrap()
            .unwrap();
        stats_put(&db, &mut wtxn, &bucket_key(1), &payload).unwrap();
        stats_put(&db, &mut wtxn, &pointer_key(), &encode_pointer(2, 0, 0)).unwrap();
        wtxn.commit().unwrap();

        let mut wtxn = store.write_txn().unwrap();
        assert_eq!(
            reencode_compact(&mut wtxn, store.env(), "docs", &settings).unwrap(),
            1
        );
        wtxn.commit().unwrap();
        let rtxn = store.read_txn().unwrap();
        let db = store
            .env()
            .open_database::<Bytes, Bytes>(&rtxn, Some(&db_name("docs")))
            .unwrap()
            .unwrap();
        let reencoded = db.get(&rtxn, &bucket_key(1)).unwrap().unwrap();
        assert_eq!(&reencoded[..4], MAGIC);
        assert!(!reencoded.starts_with(WRITE_MAGIC));
        rtxn.commit().unwrap();
    }
}
