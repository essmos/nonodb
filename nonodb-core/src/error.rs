use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

/// One shard that failed during a partially committed multi-shard operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardFailure {
    pub shard: u32,
    pub code: String,
    pub message: String,
}

impl ShardFailure {
    pub fn new(shard: u32, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            shard,
            code: code.into(),
            message: message.into(),
        }
    }
}

/// One shard whose work committed during a partially committed multi-shard
/// operation, with the ids/row count the caller can reconcile against.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShardWritten {
    pub shard: u32,
    /// Committed caller-visible `_id`s in the caller's input order (insert
    /// paths). String ids stay strings; ObjectId ids are `{"$oid": "..."}`.
    pub ids: Vec<serde_json::Value>,
    /// Rows committed by a filter-driven operation (`update`/`delete`).
    pub rows: u64,
}

impl ShardWritten {
    /// Builds a report from committed internal keys, converting ObjectId keys
    /// to their caller-visible Extended JSON value.
    pub fn ids(shard: u32, ids: Vec<String>) -> Self {
        let rows = ids.len() as u64;
        let ids = ids
            .iter()
            .map(|key| crate::id::value_from_key(key))
            .collect();
        Self { shard, rows, ids }
    }

    pub fn rows(shard: u32, rows: u64) -> Self {
        Self {
            shard,
            ids: Vec::new(),
            rows,
        }
    }
}

/// Typed payload of [`Error::PartialCommit`].
///
/// `Error` is returned from nearly every storage/query function, so the
/// variant boxes this payload instead of inlining it: the struct is larger than
/// the other variants and inlining it would inflate every `Result` on the hot
/// paths. The fields stay public so callers can still destructure the payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartialCommitDetails {
    pub operation: String,
    pub catalog_version: u64,
    pub committed_shards: Vec<u32>,
    pub written: Vec<ShardWritten>,
    pub failed_shards: Vec<ShardFailure>,
    pub retry_safe: bool,
    pub retry_hint: String,
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("lmdb: {0}")]
    Lmdb(#[from] heed::Error),

    #[error("json: {0}")]
    Json(#[from] serde_json::Error),

    #[error("json: {0}")]
    JsonFast(String),

    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    #[error("invalid query: {0}")]
    Query(String),

    #[error("timeout: {0}")]
    Timeout(String),

    #[error("cross-shard operation unsupported: {0}")]
    CrossShard(String),

    #[error("sharded: {operation} not supported ({reason})")]
    ShardedUnsupported { operation: String, reason: String },

    #[error("unsupported operation {operation} ({group}): {reason}")]
    UnsupportedOperation {
        operation: String,
        group: String,
        reason: String,
        alternatives: Vec<String>,
    },

    #[error("catalog busy for `{name}` (catalog version {catalog_version}, state {state})")]
    CatalogBusy {
        name: String,
        catalog_version: u64,
        state: String,
    },

    #[error("unavailable shard {shard} of {shard_count} (catalog version {catalog_version}, health {health})")]
    UnavailableShard {
        shard: u32,
        shard_count: usize,
        catalog_version: u64,
        health: String,
    },

    #[error(
        "partial commit in {}: {:?} committed, {:?} failed",
        .0.operation,
        .0.committed_shards,
        .0.failed_shards
    )]
    PartialCommit(Box<PartialCommitDetails>),

    #[error("invalid SQL: {0}")]
    Sql(String),

    #[error("invalid collection name: {0:?}")]
    InvalidCollectionName(String),

    #[error("duplicate key: {0}")]
    DuplicateKey(String),

    #[error("document `_id` must be a string or ObjectId")]
    InvalidId,

    #[error("document too large: {0} bytes (limit {1})")]
    DocumentTooLarge(usize, usize),

    #[error("result too large: {0} bytes (limit {1})")]
    ResultTooLarge(usize, usize),

    /// One shard environment exhausted its LMDB address space or named-database
    /// slots. Sharded storage is per environment, so the failure names the
    /// collection and physical shard instead of looking like a generic storage
    /// fault. The code is sharded-specific (`storage_full`); single-store map
    /// failures keep the generic `storage` code.
    #[error(
        "storage full in `{collection}` shard {shard} ({reason}): map_size {map_size} bytes, used {used_bytes} bytes"
    )]
    StorageFull {
        collection: String,
        shard: u32,
        reason: String,
        map_size: u64,
        used_bytes: u64,
    },

    /// A read-only query or sharded operation exceeded a configured memory,
    /// group, or result budget.
    #[error("resource exhausted: {0}")]
    ResourceExhausted(String),

    #[error("invalid TTL: {0}")]
    InvalidTtl(String),

    #[error("invalid date: {0}")]
    InvalidDate(String),

    #[error("invalid numeric: {0}")]
    InvalidNumeric(String),

    #[error("invalid binary: {0}")]
    InvalidBinary(String),

    #[error("invalid object id: {0}")]
    InvalidObjectId(String),

    #[error("invalid timestamp: {0}")]
    InvalidTimestamp(String),

    #[error("invalid regex: {0}")]
    InvalidRegex(String),

    /// Vault/encryption error with a stable API code.
    #[error("{message}")]
    Vault { code: &'static str, message: String },

    /// A consumer group fell behind the retained part of its stream.
    #[error("stream truncated: {0}")]
    StreamTruncated(String),

    /// A commit presented a lease that no longer owns the batch.
    #[error("stale lease: {0}")]
    StaleLease(String),

    /// A commit moved a group offset backwards or past the stream head.
    #[error("commit out of order: {0}")]
    CommitOutOfOrder(String),

    /// The group is paused: claims and commits wait for a resume.
    #[error("stream paused: {0}")]
    StreamPaused(String),

    /// A segment file failed structural or checksum validation.
    #[error("segment corruption: {0}")]
    SegmentCorrupt(String),

    /// A segment write request violated the format contract.
    #[error("segment format error: {0}")]
    SegmentFormat(String),

    /// A `$group` plan has no materialized sidecar yet.
    #[error("group spec not materialized: {0}")]
    GroupSidecarNotMaterialized(String),

    /// The `META_DB` sharded registry and `catalog.json` disagree about the
    /// routing topology. The daemon refuses to serve either copy.
    #[error(
        "sharded registry mismatch for `{name}`: {reason} (registry catalog version {registry_version}, routing epoch {registry_epoch}; catalog.json version {catalog_version}, routing epoch {catalog_epoch})"
    )]
    RegistryMismatch {
        name: String,
        reason: String,
        registry_version: u64,
        registry_epoch: u64,
        catalog_version: u64,
        catalog_epoch: u64,
    },

    /// Another process or handle holds the directory compaction lock
    /// exclusively, or a live `Store` holds it shared.
    #[error("compaction lock busy for {path}: {reason}")]
    CompactionLockBusy { path: String, reason: String },
}

impl Error {
    /// Stable API/wire code for this error.
    ///
    /// The daemon protocol and the MongoDB wire layer must use this method so
    /// a core error can never acquire two different public codes. Callers that
    /// dispatch on behaviour use the code, never the message.
    pub fn code(&self) -> &'static str {
        match self {
            Self::DuplicateKey(_) => "duplicate_key",
            Self::InvalidId => "invalid_id",
            Self::Query(_) => "invalid_query",
            Self::Timeout(_) => "timeout",
            Self::CrossShard(_) => "cross_shard",
            Self::ResourceExhausted(_) => "resource_exhausted",
            Self::ShardedUnsupported { .. } | Self::UnsupportedOperation { .. } => {
                "unsupported_operation"
            }
            Self::CatalogBusy { .. } => "catalog_busy",
            Self::UnavailableShard { .. } => "unavailable_shard",
            Self::PartialCommit(_) => "partial_commit",
            Self::Sql(_) => "invalid_sql",
            Self::InvalidCollectionName(_) => "invalid_collection",
            Self::DocumentTooLarge(_, _) => "document_too_large",
            Self::ResultTooLarge(_, _) => "result_too_large",
            Self::StorageFull { .. } => "storage_full",
            Self::InvalidTtl(_) => "invalid_ttl",
            Self::InvalidDate(_) => "invalid_date",
            Self::InvalidNumeric(_) => "invalid_numeric",
            Self::InvalidBinary(_) => "invalid_binary",
            Self::InvalidObjectId(_) => "invalid_object_id",
            Self::InvalidTimestamp(_) => "invalid_timestamp",
            Self::InvalidRegex(_) => "invalid_regex",
            Self::Json(_) | Self::JsonFast(_) => "invalid_json",
            Self::Lmdb(_) => "storage",
            Self::Io(_) => "io",
            Self::Vault { code, .. } => code,
            Self::StreamTruncated(_) => "stream_truncated",
            Self::StaleLease(_) => "stale_lease",
            Self::CommitOutOfOrder(_) => "commit_out_of_order",
            Self::StreamPaused(_) => "stream_paused",
            Self::SegmentCorrupt(_) => "segment_corrupt",
            Self::SegmentFormat(_) => "segment_format",
            Self::GroupSidecarNotMaterialized(_) => "group_sidecar_not_materialized",
            Self::RegistryMismatch { .. } => "registry_mismatch",
            Self::CompactionLockBusy { .. } => "compaction_lock_busy",
        }
    }

    pub fn unsupported(
        operation: impl Into<String>,
        group: impl Into<String>,
        reason: impl Into<String>,
    ) -> Self {
        Self::UnsupportedOperation {
            operation: operation.into(),
            group: group.into(),
            reason: reason.into(),
            alternatives: Vec::new(),
        }
    }

    pub fn unavailable_shard(
        shard: u32,
        shard_count: usize,
        catalog_version: u64,
        health: impl Into<String>,
    ) -> Self {
        Self::UnavailableShard {
            shard,
            shard_count,
            catalog_version,
            health: health.into(),
        }
    }
}
