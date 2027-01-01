//! HTTP/JSON protocol: requests, responses, and API errors.

use serde::{ser::SerializeMap, Deserialize, Serialize, Serializer};
use serde_json::{value::RawValue, Value};

use nonodb_core::cypher::CypherOptions;
use nonodb_core::graph::{
    AllShortestPathsOptions, GraphAlgorithmOptions, GraphDef, GraphMatchOptions, HybridOptions,
    NeighborsOptions, ShortestPathOptions, TraverseOptions,
};
use nonodb_core::{CollectionProfile, IndexSpec, SearchAllRequest, VaultKey, VectorMetric};

use crate::webhooks::WebhookRule;

/// Per-request vault credentials. Never format the key.
#[derive(Clone)]
pub struct VaultAuth {
    pub key: VaultKey,
    pub kid: String,
    pub tenant: String,
    /// Previous key pair, supplied as `old,new` in the same headers.
    pub old_key: Option<VaultKey>,
    pub old_kid: Option<String>,
}

impl std::fmt::Debug for VaultAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VaultAuth")
            .field("key", &"<redacted>")
            .field("kid", &self.kid)
            .field("tenant", &self.tenant)
            .field("old_key", &self.old_key.as_ref().map(|_| "<redacted>"))
            .field("old_kid", &self.old_kid)
            .finish()
    }
}

/// Index field list: names only (`["a","b"]`) or MongoDB-style pairs
/// (`[["a",1],["b",-1]]`).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum IndexFields {
    Names(Vec<String>),
    Pairs(Vec<(String, i8)>),
}

impl IndexFields {
    /// Field names only, dropping any MongoDB-style direction pairs.
    pub fn into_names(self) -> Vec<String> {
        match self {
            Self::Names(fields) => fields,
            Self::Pairs(pairs) => pairs.into_iter().map(|(field, _)| field).collect(),
        }
    }

    pub fn into_parts(self, directions: Vec<i8>) -> (Vec<String>, Vec<i8>) {
        match self {
            Self::Names(fields) => (fields, directions),
            Self::Pairs(pairs) => pairs.into_iter().unzip(),
        }
    }
}

/// One index entry for `create_indexes`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IndexRequest {
    #[serde(default)]
    pub field: Option<String>,
    #[serde(default)]
    pub fields: Option<IndexFields>,
    /// Explicit index name; empty means the default name.
    #[serde(default)]
    pub name: String,
    /// Per-field directions (`1` or `-1`); empty means all ascending.
    #[serde(default)]
    pub directions: Vec<i8>,
    #[serde(default)]
    pub unique: bool,
    #[serde(default)]
    pub sparse: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "partialFilterExpression"
    )]
    pub partial_filter_expression: Option<Value>,
    #[serde(default)]
    pub include: Vec<String>,
    /// Create a GeoJSON point index.
    #[serde(default)]
    pub geo: bool,
}

/// Lookup key selector: a single field or a compound field order.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum LookupBy {
    Field(String),
    Fields(Vec<String>),
}

impl LookupBy {
    pub fn into_fields(self) -> Vec<String> {
        match self {
            Self::Field(field) => vec![field],
            Self::Fields(fields) => fields,
        }
    }
}

/// Request to `/v1/exec`.
fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WatchThreshold {
    pub count: usize,
    #[serde(default)]
    pub window_ms: Option<u64>,
    #[serde(default)]
    pub group_by: Vec<String>,
}

/// Write durability requested for one operation.
///
/// Atomicity is always preserved. These modes only control when LMDB forces
/// data/metadata to stable storage.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub enum Durability {
    /// Force data and metadata fsync before replying.
    #[default]
    Full,
    /// Commit normally, without an explicit metadata fsync.
    Relaxed,
    /// Skip the extra sync entirely. Requires NONODB_ALLOW_UNSAFE_WRITES=1.
    Unsafe,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum Request {
    Insert {
        coll: String,
        doc: Value,
        #[serde(default)]
        durability: Option<Durability>,
    },
    InsertMany {
        coll: String,
        docs: Vec<Value>,
        /// Skip documents that violate a unique index instead of aborting the
        /// whole batch. Returns `skipped` in the result.
        #[serde(default)]
        ignore_duplicates: bool,
        #[serde(default)]
        durability: Option<Durability>,
        /// Optional client request identity for idempotent retry of a sharded
        /// insert that may span more than one shard. Ignored by the standard
        /// single-environment path, which is atomic in one transaction.
        /// `idempotency_key`/`idempotencyKey` are accepted as aliases.
        #[serde(default, alias = "idempotency_key", alias = "idempotencyKey")]
        request_id: Option<String>,
    },
    Find {
        coll: String,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        projection: Option<Value>,
        #[serde(default)]
        sort: Vec<(String, i32)>,
        #[serde(default)]
        skip: usize,
        #[serde(default)]
        limit: Option<usize>,
        #[serde(default)]
        comment: Option<String>,
        #[serde(default)]
        max_time_ms: Option<u64>,
        #[serde(default)]
        hint: Option<Value>,
    },
    FindOne {
        coll: String,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        projection: Option<Value>,
        #[serde(default)]
        comment: Option<String>,
        #[serde(default)]
        max_time_ms: Option<u64>,
        #[serde(default)]
        hint: Option<Value>,
    },
    /// Ordered point lookups by `_id` or a unique single-field index.
    Lookup {
        coll: String,
        #[serde(default)]
        by: Option<LookupBy>,
        #[serde(default)]
        values: Vec<Value>,
        #[serde(default)]
        fields: Option<Vec<String>>,
        #[serde(default)]
        projection: Option<Value>,
    },
    /// Plan and counters for an ordered point lookup.
    ExplainLookup {
        coll: String,
        #[serde(default)]
        by: Option<LookupBy>,
        #[serde(default)]
        values: Vec<Value>,
        #[serde(default)]
        fields: Option<Vec<String>>,
        #[serde(default)]
        projection: Option<Value>,
    },
    /// Long-polls an append-only event collection after a sortable `_id`.
    Watch {
        coll: String,
        #[serde(default)]
        after: Option<String>,
        #[serde(default)]
        limit: Option<usize>,
        /// Long-poll timeout. `wait_ms` is accepted as an alias.
        #[serde(default, alias = "wait_ms")]
        timeout_ms: Option<u64>,
        #[serde(default)]
        types: Option<Vec<String>>,
        /// Additional MongoDB-style filter applied to event documents.
        #[serde(default)]
        filter: Option<Value>,
        /// Optional projection. `_id` is always retained for resume tokens.
        #[serde(default)]
        projection: Option<Value>,
        /// Keepalive interval for `/v1/watch` streaming. Ignored by long-poll.
        #[serde(default)]
        heartbeat_ms: Option<u64>,
        /// Late-commit rescan window for the continuous stream, in milliseconds.
        #[serde(default)]
        overlap_ms: Option<u64>,
        /// Optional server-side event count threshold. Continuous stream only.
        #[serde(default)]
        threshold: Option<WatchThreshold>,
        /// `live` evaluates a condition on `coll` and delivers only to this
        /// connection, without writing to `_events`.
        #[serde(default)]
        mode: Option<String>,
        #[serde(default)]
        ops: Option<Vec<String>>,
        #[serde(default)]
        count: Option<nonodb_core::subscriptions::CountCondition>,
        /// Edge-triggered live subscription (`false -> true`).
        #[serde(default)]
        once: Option<bool>,
        #[serde(default)]
        event_type: Option<String>,
        #[serde(default)]
        name: Option<String>,
        /// Consumer group name. When set, `mode` defaults to `group` and the
        /// stream is read by committed offset instead of by `_id` cursor.
        #[serde(default)]
        group: Option<String>,
        /// Member identity holding the group lease.
        #[serde(default)]
        member: Option<String>,
        /// Lease duration for a group claim, in milliseconds.
        #[serde(default)]
        lease_ms: Option<u64>,
    },
    /// Read-only query plan and actual count diagnostics.
    Explain {
        coll: String,
        /// When present, explain this aggregation pipeline instead of a find.
        #[serde(default)]
        pipeline: Option<Vec<Value>>,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        sort: Vec<(String, i32)>,
        #[serde(default)]
        skip: usize,
        #[serde(default)]
        limit: Option<usize>,
        #[serde(default)]
        comment: Option<String>,
        #[serde(default)]
        max_time_ms: Option<u64>,
        #[serde(default)]
        hint: Option<Value>,
    },
    Update {
        coll: String,
        #[serde(default)]
        filter: Value,
        update: Value,
        #[serde(default)]
        multi: bool,
        #[serde(default)]
        upsert: bool,
        #[serde(default)]
        array_filters: Vec<Value>,
        #[serde(default)]
        durability: Option<Durability>,
    },
    /// Atomically update or remove one document and return its old/new image.
    FindAndModify {
        coll: String,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        update: Option<Value>,
        #[serde(default)]
        sort: Vec<(String, i32)>,
        #[serde(default)]
        new: bool,
        #[serde(default)]
        upsert: bool,
        #[serde(default)]
        remove: bool,
        #[serde(default)]
        array_filters: Vec<Value>,
        #[serde(default)]
        projection: Option<Value>,
        #[serde(default)]
        durability: Option<Durability>,
    },
    Delete {
        coll: String,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        multi: bool,
        #[serde(default)]
        durability: Option<Durability>,
    },
    /// Deletes every document matching `filter`.
    DeleteMany {
        coll: String,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        durability: Option<Durability>,
    },
    Count {
        coll: String,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        comment: Option<String>,
        #[serde(default)]
        max_time_ms: Option<u64>,
    },
    /// Aggregation pipeline. A terminal `$out` or `$merge` makes this a write.
    Aggregate {
        coll: String,
        #[serde(default)]
        pipeline: Vec<Value>,
        #[serde(default)]
        comment: Option<String>,
        #[serde(default)]
        max_time_ms: Option<u64>,
        #[serde(default)]
        durability: Option<Durability>,
    },
    /// Read-only SQL SELECT over one collection.
    Sql {
        query: String,
        #[serde(default)]
        params: Vec<Value>,
        #[serde(default)]
        durability: Option<Durability>,
    },
    /// Explain a read-only SQL SELECT.
    ExplainSql {
        query: String,
        #[serde(default)]
        params: Vec<Value>,
    },
    /// Opens a bounded cursor over `find`. Supports an empty sort or `_id`.
    CursorFind {
        coll: String,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        projection: Option<Value>,
        #[serde(default)]
        sort: Vec<(String, i32)>,
        #[serde(default)]
        skip: usize,
        #[serde(default)]
        limit: Option<usize>,
        #[serde(default)]
        batch_size: Option<usize>,
        #[serde(default)]
        comment: Option<String>,
        #[serde(default)]
        max_time_ms: Option<u64>,
        #[serde(default)]
        hint: Option<Value>,
    },
    /// Opens a bounded cursor over document-local aggregation stages.
    CursorAggregate {
        coll: String,
        #[serde(default)]
        pipeline: Vec<Value>,
        #[serde(default)]
        limit: Option<usize>,
        #[serde(default)]
        batch_size: Option<usize>,
        #[serde(default)]
        comment: Option<String>,
        #[serde(default)]
        max_time_ms: Option<u64>,
    },
    GetMore {
        #[serde(default)]
        cursor_id: u64,
        #[serde(default)]
        resume_token: Option<String>,
        #[serde(default)]
        batch_size: Option<usize>,
    },
    CloseCursor {
        #[serde(default)]
        cursor_id: u64,
        #[serde(default)]
        resume_token: Option<String>,
    },
    /// Starts or observes materialized `$group` sidecars for a sharded collection.
    GroupSidecar {
        coll: String,
        spec: Value,
        #[serde(default)]
        start: bool,
    },
    /// Returns the documented sharded capability for one operation name.
    ShardingCapability {
        coll: String,
        operation: String,
    },
    CreateIndex {
        coll: String,
        #[serde(default)]
        field: Option<String>,
        #[serde(default)]
        fields: Option<IndexFields>,
        #[serde(default)]
        unique: bool,
        #[serde(default)]
        sparse: bool,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            alias = "partialFilterExpression"
        )]
        partial_filter_expression: Option<Value>,
        #[serde(default)]
        include: Vec<String>,
        #[serde(default)]
        geo: bool,
    },
    /// Creates several secondary indexes in one collection scan.
    CreateIndexes {
        coll: String,
        indexes: Vec<IndexRequest>,
    },
    DropIndex {
        coll: String,
        field: String,
    },
    ListIndexes {
        coll: String,
    },
    CreateTextIndex {
        coll: String,
        field: String,
    },
    DropTextIndex {
        coll: String,
        field: String,
    },
    ListTextIndexes {
        coll: String,
    },
    /// Active and recently finished index backfills for one collection.
    IndexStatus {
        coll: String,
    },
    CreateFuzzyIndex {
        coll: String,
        field: String,
    },
    DropFuzzyIndex {
        coll: String,
        field: String,
    },
    ListFuzzyIndexes {
        coll: String,
    },
    CreateVectorIndex {
        coll: String,
        field: String,
        dims: usize,
        #[serde(default)]
        metric: Option<VectorMetric>,
    },
    Reindex {
        coll: String,
    },
    DropVectorIndex {
        coll: String,
        field: String,
    },
    SetGraph {
        coll: String,
        def: GraphDef,
    },
    DropGraph {
        coll: String,
    },
    ReindexGraph {
        coll: String,
        #[serde(default)]
        online: bool,
    },
    GraphRebuildStatus {
        coll: String,
    },
    CancelGraphRebuild {
        coll: String,
    },
    ListVectorIndexes {
        coll: String,
    },
    VectorSearch {
        coll: String,
        field: String,
        vector: Vec<f32>,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        skip: usize,
        #[serde(default)]
        limit: Option<usize>,
    },
    /// Reads the graph definition for a node collection.
    GetGraph {
        coll: String,
    },
    /// Breadth-first or depth-first traversal over the graph rooted at `coll`.
    Traverse {
        coll: String,
        #[serde(flatten)]
        options: TraverseOptions,
    },
    /// Shortest path over the graph rooted at `coll`.
    ShortestPath {
        coll: String,
        #[serde(flatten)]
        options: ShortestPathOptions,
    },
    /// Execute a read-only Cypher query.
    Cypher {
        coll: String,
        #[serde(flatten)]
        options: CypherOptions,
    },
    /// Every shortest path between two nodes.
    AllShortestPaths {
        coll: String,
        #[serde(flatten)]
        options: AllShortestPathsOptions,
    },
    /// Linear variable-length graph pattern matching.
    GraphMatch {
        coll: String,
        #[serde(flatten)]
        options: GraphMatchOptions,
    },
    /// Read-only graph algorithm (PageRank, degree, components).
    GraphAlgorithm {
        coll: String,
        #[serde(flatten)]
        options: GraphAlgorithmOptions,
    },
    /// Start a graph algorithm as a background job.
    StartGraphJob {
        coll: String,
        #[serde(flatten)]
        options: GraphAlgorithmOptions,
    },
    GraphJobStatus {
        job_id: String,
    },
    GraphJobResult {
        job_id: String,
    },
    CancelGraphJob {
        job_id: String,
    },
    /// Atomically export a completed analytics result into a collection.
    ExportGraphJob {
        job_id: String,
        coll: String,
    },
    /// One-hop neighbors of a node with graph filters.
    Neighbors {
        coll: String,
        #[serde(flatten)]
        options: NeighborsOptions,
    },
    /// Vector seed + graph expansion rerank.
    HybridSearch {
        coll: String,
        #[serde(flatten)]
        options: HybridOptions,
    },
    Search {
        coll: String,
        field: String,
        query: String,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        skip: usize,
        #[serde(default)]
        limit: Option<usize>,
    },
    /// Unified lexical/fuzzy/vector/hybrid search.
    SearchAll {
        #[serde(flatten)]
        request: SearchAllRequest,
    },
    Fuzzy {
        coll: String,
        field: String,
        query: String,
        #[serde(default)]
        max_distance: Option<usize>,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        limit: Option<usize>,
    },
    History {
        coll: String,
        /// String `_id` or Extended JSON `{"$oid": ...}`.
        id: Value,
        #[serde(default)]
        limit: Option<usize>,
        #[serde(default)]
        include_docs: bool,
    },
    GetVersion {
        coll: String,
        /// String `_id` or Extended JSON `{"$oid": ...}`.
        id: Value,
        #[serde(alias = "rev")]
        version: u64,
    },
    /// Multiple **read** operations in one LMDB transaction.
    Batch {
        ops: Vec<Request>,
    },
    /// Atomic write batch: all operations in one LMDB transaction.
    /// If any operation fails, the whole transaction is rolled back.
    WriteBatch {
        ops: Vec<WriteOp>,
        #[serde(default)]
        durability: Option<Durability>,
        /// Optional request identity for an idempotent single-shard
        /// `insert_many` batch. Cross-shard batches remain rejected.
        /// `idempotency_key`/`idempotencyKey` are accepted as aliases.
        #[serde(default, alias = "idempotency_key", alias = "idempotencyKey")]
        request_id: Option<String>,
    },
    // ---- Streams: durable offsets and consumer groups -------------------
    /// Define a stream over a collection. The collection name is the stream
    /// name in this release.
    CreateStream {
        coll: String,
        #[serde(default)]
        retention: nonodb_core::streams::Retention,
    },
    /// Remove a stream definition. Data and groups are kept.
    DropStream {
        coll: String,
    },
    /// Read one stream definition.
    GetStream {
        coll: String,
    },
    /// List stream definitions.
    ListStreams,
    /// Create a consumer group at `earliest`, `latest`, or an explicit offset.
    CreateStreamGroup {
        coll: String,
        group: String,
        #[serde(default)]
        start: nonodb_core::streams::StartAt,
        /// Redelivery attempts before a batch is dead-lettered.
        #[serde(default)]
        max_attempts: Option<u32>,
    },
    /// Move a group offset and clear its in-flight lease.
    ResetStreamGroup {
        coll: String,
        group: String,
        to: nonodb_core::streams::ResetTo,
    },
    /// Delete a consumer group.
    DeleteStreamGroup {
        coll: String,
        group: String,
    },
    /// Stop or resume delivery for a group. In-flight leases are kept.
    PauseStreamGroup {
        coll: String,
        group: String,
        paused: bool,
    },
    /// Change a group's attempt budget. Applies to ranges claimed afterwards.
    UpdateStreamGroup {
        coll: String,
        group: String,
        #[serde(default)]
        max_attempts: Option<u32>,
    },
    /// Move a paused group's offset, discarding its in-flight leases.
    SeekStreamGroup {
        coll: String,
        group: String,
        to: nonodb_core::streams::ResetTo,
    },
    /// Per-group offsets, lag, and lease state.
    StreamStats {
        #[serde(default)]
        coll: Option<String>,
    },
    /// Commit a group offset after a successfully processed batch.
    CommitStreamGroup {
        coll: String,
        group: String,
        seq: u64,
        #[serde(default)]
        lease_id: Option<String>,
    },
    /// Claim the next batch for one member until the lease expires.
    ClaimStreamGroup {
        coll: String,
        group: String,
        member: String,
        #[serde(default)]
        lease_ms: Option<u64>,
        #[serde(default)]
        limit: Option<usize>,
    },
    /// Release a batch for redelivery, or dead-letter it when attempts run out.
    NackStreamGroup {
        coll: String,
        group: String,
        lease_id: String,
        #[serde(default)]
        retry_in_ms: Option<u64>,
    },
    /// List dead-lettered batches.
    StreamDead {
        #[serde(default)]
        coll: Option<String>,
        #[serde(default)]
        group: Option<String>,
        /// Page size; omitted returns everything.
        #[serde(default)]
        limit: Option<usize>,
        #[serde(default)]
        offset: Option<usize>,
    },
    /// Health verdict per group: stalled consumers, retention past the committed
    /// offset, dead-letter ratio, and the rate at which lag grows.
    StreamHealth {
        #[serde(default)]
        coll: Option<String>,
    },
    /// Move a dead letter back into the redelivery queue.
    /// Runs one retention pass over a stream.
    PruneStream {
        coll: String,
        #[serde(default)]
        batch: Option<usize>,
    },
    RetryStreamDead {
        coll: String,
        group: String,
        from_seq: u64,
    },
    /// Drop a dead letter without reprocessing it.
    DropStreamDead {
        coll: String,
        group: String,
        from_seq: u64,
    },
    ListCollections,
    /// Per-collection record counts and storage estimates for this database.
    DatabaseStats,
    /// Current storage usage and quota limits for this database.
    GetQuota,
    /// Replace the storage quota limits for this database. Zero or null clears
    /// a limit.
    SetQuota {
        limits: crate::quota::QuotaLimits,
    },
    /// Creates a collection explicitly. Omitting `profile` creates the
    /// columnar default in one LMDB environment. `vault` and `timeseries`
    /// remain explicit feature profiles; `standard` is legacy (read/write
    /// only) and a legacy `"profile": "standard"` request is accepted as an
    /// alias that still creates columnar. The response always reports the
    /// profile that was actually created.
    CreateCollection {
        coll: String,
        #[serde(default)]
        profile: Option<String>,
        /// Field-level vault policy. Required for `vault`.
        #[serde(default)]
        encryption: Option<nonodb_core::field_vault::Policy>,
        #[serde(default)]
        ttl_seconds: Option<u64>,
        /// Purge stored history on TTL expiry instead of adding a tombstone.
        #[serde(default)]
        ttl_purge_history: Option<bool>,
        /// Time-series settings (`timeField`, `metaField`, granularity, ...).
        #[serde(default)]
        timeseries: Option<nonodb_core::timeseries::Settings>,
        /// Captures unrecognized create options so the handler can reject
        /// typos instead of silently creating the wrong collection profile.
        #[serde(flatten)]
        extra: std::collections::BTreeMap<String, Value>,
        /// General-purpose columnar settings.
        #[serde(default)]
        columnar: Option<nonodb_core::columnar::Settings>,
        /// Optional logical-sharding options. Absent preserves the unchanged
        /// standard create path.
        #[serde(default)]
        sharded: Option<crate::sharding::ShardedOptions>,
    },
    DropCollection {
        coll: String,
    },
    /// Removes time-series rows older than `before` (date or epoch ms).
    #[serde(alias = "retain_timeseries")]
    RetainTimeSeries {
        coll: String,
        before: Value,
    },
    /// Re-encrypts the current tenant's documents with the key id/key from
    /// the vault headers.
    RotateVaultKey {
        coll: String,
        #[serde(default)]
        dry_run: bool,
    },
    /// Returns the stored profile, TTL, time-series settings, stats, and indexes.
    DescribeCollection {
        coll: String,
    },
    /// Reads the time-series settings of a collection.
    #[serde(alias = "get_collection_timeseries")]
    GetCollectionTimeSeries {
        coll: String,
    },
    /// Reads the general-purpose columnar settings and bucket statistics.
    GetCollectionColumnar {
        coll: String,
    },
    /// Replaces the general-purpose columnar settings.
    SetCollectionColumnar {
        coll: String,
        settings: nonodb_core::columnar::Settings,
    },
    /// Rewrites a columnar collection into fresh compact buckets, applying
    /// update overlays and removing tombstones.
    CompactCollection {
        coll: String,
    },
    /// Replaces the time-series settings of a collection.
    #[serde(alias = "set_collection_timeseries")]
    SetCollectionTimeSeries {
        coll: String,
        #[serde(alias = "timeseries")]
        settings: nonodb_core::timeseries::Settings,
    },
    /// Sets or clears the default document TTL for a collection.
    SetCollectionTtl {
        coll: String,
        #[serde(default)]
        ttl_seconds: Option<u64>,
        #[serde(default)]
        purge_history: Option<bool>,
    },
    /// Sets a date-field TTL for a collection.
    SetCollectionTtlAfter {
        coll: String,
        field: String,
        ttl_seconds: u64,
        #[serde(default)]
        purge_history: Option<bool>,
    },
    /// Backfills date-field TTL metadata for one page of documents.
    BackfillCollectionTtl {
        coll: String,
        field: String,
        ttl_seconds: u64,
        #[serde(default)]
        after: Option<Value>,
        #[serde(default)]
        limit: Option<usize>,
        #[serde(default)]
        dry_run: Option<bool>,
    },
    /// Returns the collection default TTL.
    GetCollectionTtl {
        coll: String,
    },
    /// Set per-collection revision history retention. `0` disables it.
    SetCollectionHistory {
        coll: String,
        max_versions: usize,
    },
    /// Read per-collection revision history retention.
    GetCollectionHistory {
        coll: String,
    },
    /// Configure automatic collection change events.
    SetCollectionEvents {
        coll: String,
        enabled: bool,
        #[serde(default)]
        fields: Vec<String>,
        #[serde(default)]
        ops: Vec<String>,
        #[serde(default)]
        filter: Value,
        #[serde(default = "default_true")]
        include_before: bool,
        #[serde(default = "default_true")]
        include_after: bool,
        #[serde(default)]
        projection: Option<Value>,
    },
    /// Read automatic collection change-event settings.
    GetCollectionEvents {
        coll: String,
    },
    /// Runtime request, read/write, cache, error, and latency counters for one
    /// collection. Requires read access to the collection.
    GetCollectionMetrics {
        coll: String,
    },
    CreateSubscription {
        coll: String,
        name: String,
        #[serde(default)]
        ops: Vec<String>,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        count: Option<nonodb_core::subscriptions::CountCondition>,
        /// Read-only aggregation pipeline evaluated by the subscription worker.
        #[serde(default)]
        aggregate: Option<Vec<Value>>,
        #[serde(default)]
        once: bool,
        /// Minimum seconds between emitted events. `0` means no cooldown.
        #[serde(default)]
        cooldown_seconds: Option<u64>,
        #[serde(default)]
        event_type: Option<String>,
        /// Client lease in seconds; default 600. The client must renew it.
        #[serde(default)]
        lease_seconds: Option<u64>,
    },
    RenewSubscription {
        coll: String,
        name: String,
        #[serde(default)]
        lease_seconds: Option<u64>,
    },
    DeleteSubscription {
        coll: String,
        name: String,
    },
    ListSubscriptions {
        coll: String,
    },
    /// Creates or replaces an asynchronous webhook rule.
    CreateWebhook {
        #[serde(flatten)]
        rule: WebhookRule,
    },
    DeleteWebhook {
        name: String,
    },
    ListWebhooks,
    ListWebhookDeliveries {
        #[serde(default)]
        status: Option<String>,
        #[serde(default)]
        limit: Option<usize>,
    },
    RetryWebhookDelivery {
        id: String,
    },
    /// Lists databases in this daemon.
    ListDatabases,
    /// Creates a database. Names are case-sensitive and validated.
    CreateDatabase {
        name: String,
    },
    /// Drops a non-default database and its files.
    DropDatabase {
        name: String,
    },
    /// Forces an fsync of this database, making all prior relaxed commits durable.
    Sync,
    /// Returns the current LMDB map size and high-water mark.
    MapInfo,
    /// Per-shard statistics and the P25 index re-check for one sharded
    /// collection. Never fabricates zeros: a shard that cannot be read is
    /// reported with its typed state instead of a zero row.
    ShardStats {
        coll: String,
    },
    /// Grows the LMDB map without restarting the daemon.
    ResizeMap {
        /// New map size in bytes; must be a multiple of 4096 and >= current.
        size: u64,
    },
}

/// Write operation allowed in an atomic `write_batch`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum WriteOp {
    Insert {
        coll: String,
        doc: Value,
    },
    InsertMany {
        coll: String,
        docs: Vec<Value>,
    },
    Update {
        coll: String,
        #[serde(default)]
        filter: Value,
        update: Value,
        #[serde(default)]
        multi: bool,
        #[serde(default)]
        upsert: bool,
        #[serde(default)]
        array_filters: Vec<Value>,
    },
    Delete {
        coll: String,
        #[serde(default)]
        filter: Value,
        #[serde(default)]
        multi: bool,
    },
}

/// One due TTL entry passed to the writer's expiry job.
#[derive(Debug, Clone)]
pub struct ExpireEntry {
    pub coll: String,
    pub id: String,
    pub expected_ttl_at: u64,
}

/// Write operations passed to the single writer task.
#[derive(Debug)]
pub enum WriteReq {
    Insert {
        coll: String,
        doc: Value,
        vault: Option<VaultAuth>,
    },
    InsertMany {
        coll: String,
        docs: Vec<Value>,
        ignore_duplicates: bool,
        vault: Option<VaultAuth>,
    },
    /// Atomically materialize a completed analytics result as documents.
    ExportGraphResult {
        coll: String,
        kind: String,
        result: Value,
    },
    Update {
        coll: String,
        filter: Value,
        update: Value,
        multi: bool,
        upsert: bool,
        array_filters: Vec<Value>,
        /// `_id` to use when an upsert would otherwise generate a core UUID.
        default_id: Option<Value>,
        vault: Option<VaultAuth>,
    },
    FindAndModify {
        coll: String,
        filter: Value,
        update: Option<Value>,
        sort: Vec<(String, i32)>,
        new: bool,
        upsert: bool,
        remove: bool,
        array_filters: Vec<Value>,
        projection: Option<Value>,
        /// `_id` to use when an upsert would otherwise generate a core UUID.
        default_id: Option<Value>,
        vault: Option<VaultAuth>,
    },
    Delete {
        coll: String,
        filter: Value,
        multi: bool,
        vault: Option<VaultAuth>,
    },
    RotateVaultKey {
        coll: String,
        dry_run: bool,
        vault: Option<VaultAuth>,
    },
    CreateCollection {
        coll: String,
        profile: CollectionProfile,
        encryption: Option<nonodb_core::field_vault::Policy>,
        ttl_seconds: Option<u64>,
        ttl_purge_history: Option<bool>,
        timeseries: Option<nonodb_core::timeseries::Settings>,
        columnar: Option<nonodb_core::columnar::Settings>,
    },
    SetCollectionColumnar {
        coll: String,
        settings: nonodb_core::columnar::Settings,
    },
    CompactCollection {
        coll: String,
    },
    DropCollection {
        coll: String,
    },
    SetCollectionTtl {
        coll: String,
        ttl_seconds: Option<u64>,
        purge_history: Option<bool>,
    },
    SetCollectionTimeSeries {
        coll: String,
        settings: nonodb_core::timeseries::Settings,
    },
    SetCollectionTtlAfter {
        coll: String,
        field: String,
        ttl_seconds: u64,
        purge_history: Option<bool>,
    },
    RetainTimeSeries {
        coll: String,
        before_ms: i64,
    },
    BackfillCollectionTtl {
        coll: String,
        field: String,
        ttl_seconds: u64,
        after: Option<Value>,
        limit: usize,
        dry_run: bool,
    },
    SetCollectionHistory {
        coll: String,
        max_versions: usize,
    },
    SetCollectionEvents {
        coll: String,
        enabled: bool,
        fields: Vec<String>,
        ops: Vec<String>,
        filter: Value,
        include_before: bool,
        include_after: bool,
        projection: Option<Value>,
    },
    CreateSubscription {
        coll: String,
        subscription: nonodb_core::subscriptions::Subscription,
    },
    RenewSubscription {
        coll: String,
        name: String,
        lease_seconds: Option<u64>,
    },
    DeleteSubscription {
        coll: String,
        name: String,
    },
    /// Internal maintenance: delete expired subscriptions.
    PruneSubscriptions,
    CreateStream {
        coll: String,
        retention: nonodb_core::streams::Retention,
    },
    DropStream {
        coll: String,
    },
    CreateStreamGroup {
        coll: String,
        group: String,
        start: nonodb_core::streams::StartAt,
        max_attempts: u32,
    },
    ResetStreamGroup {
        coll: String,
        group: String,
        to: nonodb_core::streams::ResetTo,
    },
    DeleteStreamGroup {
        coll: String,
        group: String,
    },
    PauseStreamGroup {
        coll: String,
        group: String,
        paused: bool,
    },
    UpdateStreamGroup {
        coll: String,
        group: String,
        max_attempts: Option<u32>,
    },
    SeekStreamGroup {
        coll: String,
        group: String,
        to: nonodb_core::streams::ResetTo,
    },
    CommitStreamGroup {
        coll: String,
        group: String,
        seq: u64,
        lease_id: Option<String>,
    },
    ClaimStreamGroup {
        coll: String,
        group: String,
        member: String,
        lease_ms: u64,
        limit: usize,
    },
    NackStreamGroup {
        coll: String,
        group: String,
        lease_id: String,
        retry_in_ms: u64,
    },
    PruneStream {
        coll: String,
        batch: usize,
    },
    /// Run the lease janitor for one group through the writer, so requeues and
    /// dead letters are replicated instead of staying node-local.
    RecoverStreamLeases {
        stream: String,
        group: String,
    },
    RetryStreamDead {
        coll: String,
        group: String,
        from_seq: u64,
    },
    DropStreamDead {
        coll: String,
        group: String,
        from_seq: u64,
    },
    CreateWebhook {
        rule: WebhookRule,
    },
    DeleteWebhook {
        name: String,
    },
    RetryWebhookDelivery {
        id: String,
    },
    /// Internal maintenance: delete expired documents if their TTL still matches.
    Expire {
        entries: Vec<ExpireEntry>,
    },
    /// Internal maintenance: prune old document revisions.
    PruneHistory {
        limit: usize,
    },
    /// Bounded background re-encode of a columnar collection's sealed buckets.
    MaintainColumnar {
        coll: String,
    },
    CreateIndex {
        coll: String,
        fields: Vec<String>,
        unique: bool,
        sparse: bool,
        partial_filter_expression: Option<Value>,
        include: Vec<String>,
        geo: bool,
    },
    CreateIndexes {
        coll: String,
        indexes: Vec<IndexSpec>,
    },
    CreateSearchIndex {
        coll: String,
        index: nonodb_core::SearchIndexDef,
    },
    DropSearchIndex {
        coll: String,
        kind: nonodb_core::SearchKind,
        name: String,
    },
    DropIndex {
        coll: String,
        field: String,
    },
    CreateTextIndex {
        coll: String,
        field: String,
    },
    DropTextIndex {
        coll: String,
        field: String,
    },
    CreateFuzzyIndex {
        coll: String,
        field: String,
    },
    DropFuzzyIndex {
        coll: String,
        field: String,
    },
    CreateVectorIndex {
        coll: String,
        field: String,
        dims: usize,
        metric: VectorMetric,
    },
    Reindex {
        coll: String,
    },
    DropVectorIndex {
        coll: String,
        field: String,
    },
    SetGraph {
        coll: String,
        def: GraphDef,
    },
    DropGraph {
        coll: String,
    },
    ReindexGraph {
        coll: String,
    },
    StartGraphRebuild {
        coll: String,
    },
    CancelGraphRebuild {
        coll: String,
    },
    GraphRebuildStep {
        edge: String,
        limit: usize,
    },
    /// SQL `INSERT` or `UPDATE` executed in one writer transaction.
    Sql {
        query: String,
        params: Vec<Value>,
    },
    /// Aggregation with a terminal `$out` or `$merge` write stage.
    Aggregate {
        coll: String,
        pipeline: Vec<Value>,
        max_time_ms: Option<u64>,
        database: String,
    },
    /// Atomic write batch (all or nothing).
    Batch {
        ops: Vec<WriteReq>,
    },
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ApiError {
    pub code: String,
    pub message: String,
    /// Structured, additive error context. Serialized only when present so
    /// existing clients see byte-identical errors for today's codes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

impl ApiError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            details: None,
        }
    }

    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new("internal", message)
    }

    pub fn timeout() -> Self {
        Self::new("timeout", "request timed out")
    }

    pub fn unauthorized() -> Self {
        Self::new("unauthorized", "missing or invalid credentials")
    }

    pub fn forbidden() -> Self {
        Self::new(
            "forbidden",
            "principal is not allowed to perform this operation",
        )
    }

    pub fn rate_limited(retry_after_secs: u64) -> Self {
        Self::new(
            "rate_limited",
            format!("too many failed authentication attempts; retry after {retry_after_secs} s"),
        )
    }
}

impl Request {
    pub fn op_name(&self) -> &'static str {
        match self {
            Self::Insert { .. } => "insert",
            Self::InsertMany { .. } => "insert_many",
            Self::Find { .. } => "find",
            Self::FindOne { .. } => "find_one",
            Self::Lookup { .. } => "lookup",
            Self::ExplainLookup { .. } => "explain_lookup",
            Self::Watch { .. } => "watch",
            Self::Explain { .. } => "explain",
            Self::Update { .. } => "update",
            Self::FindAndModify { .. } => "find_and_modify",
            Self::Delete { .. } => "delete",
            Self::DeleteMany { .. } => "delete_many",
            Self::Count { .. } => "count",
            Self::Aggregate { .. } => "aggregate",
            Self::Sql { .. } => "sql",
            Self::ExplainSql { .. } => "explain_sql",
            Self::CursorFind { .. } => "cursor_find",
            Self::CursorAggregate { .. } => "cursor_aggregate",
            Self::GetMore { .. } => "get_more",
            Self::CloseCursor { .. } => "close_cursor",
            Self::GroupSidecar { .. } => "group_sidecar",
            Self::ShardingCapability { .. } => "sharding_capability",
            Self::RotateVaultKey { .. } => "rotate_vault_key",
            Self::CreateIndex { .. } => "create_index",
            Self::CreateIndexes { .. } => "create_indexes",
            Self::DropIndex { .. } => "drop_index",
            Self::ListIndexes { .. } => "list_indexes",
            Self::CreateTextIndex { .. } => "create_text_index",
            Self::DropTextIndex { .. } => "drop_text_index",
            Self::ListTextIndexes { .. } => "list_text_indexes",
            Self::IndexStatus { .. } => "index_status",
            Self::CreateFuzzyIndex { .. } => "create_fuzzy_index",
            Self::DropFuzzyIndex { .. } => "drop_fuzzy_index",
            Self::ListFuzzyIndexes { .. } => "list_fuzzy_indexes",
            Self::Search { .. } => "search",
            Self::SearchAll { .. } => "search_all",
            Self::Fuzzy { .. } => "fuzzy",
            Self::CreateVectorIndex { .. } => "create_vector_index",
            Self::Reindex { .. } => "reindex",
            Self::GetGraph { .. } => "get_graph",
            Self::Traverse { .. } => "traverse",
            Self::ShortestPath { .. } => "shortest_path",
            Self::Cypher { .. } => "cypher",
            Self::AllShortestPaths { .. } => "all_shortest_paths",
            Self::GraphMatch { .. } => "graph_match",
            Self::GraphAlgorithm { .. } => "graph_algorithm",
            Self::StartGraphJob { .. } => "start_graph_job",
            Self::GraphJobStatus { .. } => "graph_job_status",
            Self::GraphJobResult { .. } => "graph_job_result",
            Self::CancelGraphJob { .. } => "cancel_graph_job",
            Self::ExportGraphJob { .. } => "export_graph_job",
            Self::Neighbors { .. } => "neighbors",
            Self::HybridSearch { .. } => "hybrid_search",
            Self::SetGraph { .. } => "set_graph",
            Self::DropGraph { .. } => "drop_graph",
            Self::ReindexGraph { .. } => "reindex_graph",
            Self::GraphRebuildStatus { .. } => "graph_rebuild_status",
            Self::CancelGraphRebuild { .. } => "cancel_graph_rebuild",
            Self::DropVectorIndex { .. } => "drop_vector_index",
            Self::ListVectorIndexes { .. } => "list_vector_indexes",
            Self::VectorSearch { .. } => "vector_search",
            Self::History { .. } => "history",
            Self::GetVersion { .. } => "get_version",
            Self::Batch { .. } => "batch",
            Self::WriteBatch { .. } => "write_batch",
            Self::ListCollections => "list_collections",
            Self::DatabaseStats => "database_stats",
            Self::GetQuota => "get_quota",
            Self::SetQuota { .. } => "set_quota",
            Self::CreateCollection { .. } => "create_collection",
            Self::DropCollection { .. } => "drop_collection",
            Self::DescribeCollection { .. } => "describe_collection",
            Self::GetCollectionTimeSeries { .. } => "get_collection_timeseries",
            Self::GetCollectionColumnar { .. } => "get_collection_columnar",
            Self::SetCollectionColumnar { .. } => "set_collection_columnar",
            Self::CompactCollection { .. } => "compact_collection",
            Self::SetCollectionTimeSeries { .. } => "set_collection_timeseries",
            Self::SetCollectionTtl { .. } => "set_collection_ttl",
            Self::SetCollectionTtlAfter { .. } => "set_collection_ttl_after",
            Self::RetainTimeSeries { .. } => "retain_timeseries",
            Self::BackfillCollectionTtl { .. } => "backfill_collection_ttl",
            Self::GetCollectionTtl { .. } => "get_collection_ttl",
            Self::SetCollectionHistory { .. } => "set_collection_history",
            Self::GetCollectionHistory { .. } => "get_collection_history",
            Self::SetCollectionEvents { .. } => "set_collection_events",
            Self::CreateStream { .. } => "create_stream",
            Self::DropStream { .. } => "drop_stream",
            Self::GetStream { .. } => "get_stream",
            Self::ListStreams => "list_streams",
            Self::CreateStreamGroup { .. } => "create_stream_group",
            Self::ResetStreamGroup { .. } => "reset_stream_group",
            Self::PauseStreamGroup { .. } => "pause_stream_group",
            Self::UpdateStreamGroup { .. } => "update_stream_group",
            Self::SeekStreamGroup { .. } => "seek_stream_group",
            Self::DeleteStreamGroup { .. } => "delete_stream_group",
            Self::StreamStats { .. } => "stream_stats",
            Self::StreamHealth { .. } => "stream_health",
            Self::CommitStreamGroup { .. } => "commit_stream_group",
            Self::ClaimStreamGroup { .. } => "claim_stream_group",
            Self::NackStreamGroup { .. } => "nack_stream_group",
            Self::StreamDead { .. } => "stream_dead",
            Self::RetryStreamDead { .. } => "retry_stream_dead",
            Self::PruneStream { .. } => "prune_stream",
            Self::DropStreamDead { .. } => "drop_stream_dead",
            Self::GetCollectionEvents { .. } => "get_collection_events",
            Self::GetCollectionMetrics { .. } => "get_collection_metrics",
            Self::CreateSubscription { .. } => "create_subscription",
            Self::RenewSubscription { .. } => "renew_subscription",
            Self::DeleteSubscription { .. } => "delete_subscription",
            Self::ListSubscriptions { .. } => "list_subscriptions",
            Self::CreateWebhook { .. } => "create_webhook",
            Self::DeleteWebhook { .. } => "delete_webhook",
            Self::ListWebhooks => "list_webhooks",
            Self::ListWebhookDeliveries { .. } => "list_webhook_deliveries",
            Self::RetryWebhookDelivery { .. } => "retry_webhook_delivery",
            Self::ListDatabases => "list_databases",
            Self::CreateDatabase { .. } => "create_database",
            Self::DropDatabase { .. } => "drop_database",
            Self::Sync => "sync",
            Self::MapInfo => "map_info",
            Self::ShardStats { .. } => "shard_stats",
            Self::ResizeMap { .. } => "resize_map",
        }
    }

    /// Effective durability for this request. Non-write requests are Full.
    pub fn write_durability(&self) -> Durability {
        match self {
            Self::Insert { durability, .. }
            | Self::InsertMany { durability, .. }
            | Self::Update { durability, .. }
            | Self::FindAndModify { durability, .. }
            | Self::Delete { durability, .. }
            | Self::DeleteMany { durability, .. }
            | Self::Aggregate { durability, .. }
            | Self::Sql { durability, .. }
            | Self::WriteBatch { durability, .. } => durability.unwrap_or_default(),
            _ => Durability::Full,
        }
    }

    pub fn is_read_only(&self) -> bool {
        match self {
            Self::Find { .. }
            | Self::FindOne { .. }
            | Self::Lookup { .. }
            | Self::ExplainLookup { .. }
            | Self::Watch { .. }
            | Self::Explain { .. }
            | Self::Count { .. }
            | Self::ExplainSql { .. }
            | Self::CursorFind { .. }
            | Self::CursorAggregate { .. }
            | Self::GetMore { .. }
            | Self::CloseCursor { .. }
            | Self::GroupSidecar { start: false, .. }
            | Self::ShardingCapability { .. }
            | Self::ListIndexes { .. }
            | Self::ListTextIndexes { .. }
            | Self::IndexStatus { .. }
            | Self::ListFuzzyIndexes { .. }
            | Self::ListVectorIndexes { .. }
            | Self::VectorSearch { .. }
            | Self::GetGraph { .. }
            | Self::Traverse { .. }
            | Self::ShortestPath { .. }
            | Self::Cypher { .. }
            | Self::AllShortestPaths { .. }
            | Self::GraphMatch { .. }
            | Self::GraphAlgorithm { .. }
            | Self::StartGraphJob { .. }
            | Self::GraphJobStatus { .. }
            | Self::GraphJobResult { .. }
            | Self::CancelGraphJob { .. }
            | Self::Neighbors { .. }
            | Self::HybridSearch { .. }
            | Self::GraphRebuildStatus { .. }
            | Self::Search { .. }
            | Self::SearchAll { .. }
            | Self::Fuzzy { .. }
            | Self::History { .. }
            | Self::GetVersion { .. }
            | Self::ListCollections
            | Self::DatabaseStats
            | Self::GetQuota
            | Self::GetCollectionTtl { .. }
            | Self::GetCollectionTimeSeries { .. }
            | Self::GetCollectionColumnar { .. }
            | Self::GetCollectionHistory { .. }
            | Self::GetCollectionEvents { .. }
            | Self::GetCollectionMetrics { .. }
            | Self::ListSubscriptions { .. }
            | Self::ListWebhooks
            | Self::ListWebhookDeliveries { .. }
            | Self::GetStream { .. }
            | Self::ListStreams
            | Self::StreamStats { .. }
            | Self::StreamHealth { .. }
            | Self::StreamDead { .. }
            | Self::ListDatabases => true,
            Self::Aggregate { pipeline, .. } => nonodb_core::aggregate::write_stage_spec(pipeline)
                .ok()
                .flatten()
                .is_none(),
            Self::Sql { query, .. } => nonodb_core::sql::is_read_only(query).unwrap_or(false),
            Self::Batch { ops } => ops.iter().all(Self::is_read_only),
            _ => false,
        }
    }

    pub fn collections(&self) -> Vec<String> {
        match self {
            Self::Insert { coll, .. }
            | Self::InsertMany { coll, .. }
            | Self::Find { coll, .. }
            | Self::FindOne { coll, .. }
            | Self::Lookup { coll, .. }
            | Self::ExplainLookup { coll, .. }
            | Self::Watch { coll, .. }
            | Self::Explain { coll, .. }
            | Self::Update { coll, .. }
            | Self::FindAndModify { coll, .. }
            | Self::Delete { coll, .. }
            | Self::DeleteMany { coll, .. }
            | Self::Count { coll, .. }
            | Self::CursorFind { coll, .. }
            | Self::CursorAggregate { coll, .. }
            | Self::GroupSidecar { coll, .. }
            | Self::ShardingCapability { coll, .. }
            | Self::CreateIndex { coll, .. }
            | Self::CreateIndexes { coll, .. }
            | Self::DropIndex { coll, .. }
            | Self::ListIndexes { coll }
            | Self::CreateTextIndex { coll, .. }
            | Self::DropTextIndex { coll, .. }
            | Self::ListTextIndexes { coll }
            | Self::IndexStatus { coll }
            | Self::CreateFuzzyIndex { coll, .. }
            | Self::DropFuzzyIndex { coll, .. }
            | Self::ListFuzzyIndexes { coll }
            | Self::CreateVectorIndex { coll, .. }
            | Self::Reindex { coll }
            | Self::DropVectorIndex { coll, .. }
            | Self::ListVectorIndexes { coll }
            | Self::VectorSearch { coll, .. }
            | Self::GetGraph { coll }
            | Self::Traverse { coll, .. }
            | Self::ShortestPath { coll, .. }
            | Self::Cypher { coll, .. }
            | Self::AllShortestPaths { coll, .. }
            | Self::GraphMatch { coll, .. }
            | Self::GraphAlgorithm { coll, .. }
            | Self::StartGraphJob { coll, .. }
            | Self::Neighbors { coll, .. }
            | Self::HybridSearch { coll, .. }
            | Self::DropGraph { coll }
            | Self::ReindexGraph { coll, .. }
            | Self::GraphRebuildStatus { coll }
            | Self::CancelGraphRebuild { coll }
            | Self::Search { coll, .. }
            | Self::Fuzzy { coll, .. }
            | Self::History { coll, .. }
            | Self::GetVersion { coll, .. }
            | Self::CreateCollection { coll, .. }
            | Self::DropCollection { coll }
            | Self::DescribeCollection { coll }
            | Self::GetCollectionTimeSeries { coll }
            | Self::SetCollectionTimeSeries { coll, .. }
            | Self::GetCollectionColumnar { coll }
            | Self::SetCollectionColumnar { coll, .. }
            | Self::CompactCollection { coll }
            | Self::SetCollectionTtl { coll, .. }
            | Self::SetCollectionTtlAfter { coll, .. }
            | Self::RetainTimeSeries { coll, .. }
            | Self::BackfillCollectionTtl { coll, .. }
            | Self::GetCollectionTtl { coll }
            | Self::SetCollectionHistory { coll, .. }
            | Self::GetCollectionHistory { coll }
            | Self::SetCollectionEvents { coll, .. }
            | Self::GetCollectionEvents { coll }
            | Self::GetCollectionMetrics { coll }
            | Self::CreateSubscription { coll, .. }
            | Self::RenewSubscription { coll, .. }
            | Self::DeleteSubscription { coll, .. }
            | Self::ListSubscriptions { coll } => vec![coll.clone()],
            Self::CreateStream { coll, .. }
            | Self::DropStream { coll }
            | Self::GetStream { coll }
            | Self::CreateStreamGroup { coll, .. }
            | Self::ResetStreamGroup { coll, .. }
            | Self::DeleteStreamGroup { coll, .. }
            | Self::PauseStreamGroup { coll, .. }
            | Self::UpdateStreamGroup { coll, .. }
            | Self::SeekStreamGroup { coll, .. }
            | Self::CommitStreamGroup { coll, .. }
            | Self::ClaimStreamGroup { coll, .. }
            | Self::NackStreamGroup { coll, .. }
            | Self::RetryStreamDead { coll, .. }
            | Self::PruneStream { coll, .. }
            | Self::DropStreamDead { coll, .. } => vec![coll.clone()],
            Self::StreamDead { coll, .. } => coll.iter().cloned().collect(),
            Self::ListStreams => Vec::new(),
            Self::StreamStats { coll } | Self::StreamHealth { coll } => {
                coll.iter().cloned().collect()
            }
            Self::SetGraph { coll, def } => {
                if def.edge_collection == *coll {
                    vec![coll.clone()]
                } else {
                    vec![coll.clone(), def.edge_collection.clone()]
                }
            }
            Self::SearchAll { request } => vec![request.coll.clone()],
            Self::CreateWebhook { rule } => vec![rule.coll.clone()],
            Self::DeleteWebhook { .. }
            | Self::ListWebhooks
            | Self::ListWebhookDeliveries { .. }
            | Self::RetryWebhookDelivery { .. } => Vec::new(),
            Self::RotateVaultKey { coll, .. } => vec![coll.clone()],
            Self::Aggregate { coll, pipeline, .. } => {
                let mut out = vec![coll.clone()];
                if let Ok(Some(spec)) = nonodb_core::aggregate::write_stage_spec(pipeline) {
                    if spec.target != *coll {
                        out.push(spec.target);
                    }
                }
                out
            }
            Self::Sql { query, .. } | Self::ExplainSql { query, .. } => {
                nonodb_core::sql::referenced_collections(query).unwrap_or_default()
            }
            Self::Batch { ops } => {
                let mut out = Vec::new();
                for op in ops {
                    out.extend(op.collections());
                }
                out
            }
            Self::WriteBatch { ops, .. } => ops.iter().flat_map(|op| op.collections()).collect(),
            Self::GetMore { .. }
            | Self::CloseCursor { .. }
            | Self::GraphJobStatus { .. }
            | Self::GraphJobResult { .. }
            | Self::CancelGraphJob { .. } => Vec::new(),
            Self::ExportGraphJob { coll, .. } => vec![coll.clone()],
            Self::ListCollections
            | Self::DatabaseStats
            | Self::GetQuota
            | Self::SetQuota { .. }
            | Self::ListDatabases
            | Self::CreateDatabase { .. }
            | Self::DropDatabase { .. }
            | Self::Sync
            | Self::MapInfo
            | Self::ShardStats { .. }
            | Self::ResizeMap { .. } => Vec::new(),
        }
    }
}

impl WriteOp {
    pub fn op_name(&self) -> &'static str {
        match self {
            Self::Insert { .. } => "insert",
            Self::InsertMany { .. } => "insert_many",
            Self::Update { .. } => "update",
            Self::Delete { .. } => "delete",
        }
    }

    pub fn collections(&self) -> Vec<String> {
        match self {
            Self::Insert { coll, .. }
            | Self::InsertMany { coll, .. }
            | Self::Update { coll, .. }
            | Self::Delete { coll, .. } => vec![coll.clone()],
        }
    }
}

impl WriteReq {
    pub(crate) fn is_index_build(&self) -> bool {
        match self {
            Self::CreateIndex { .. }
            | Self::CreateIndexes { .. }
            | Self::CreateSearchIndex { .. }
            | Self::CreateTextIndex { .. }
            | Self::CreateFuzzyIndex { .. }
            | Self::CreateVectorIndex { .. }
            | Self::Reindex { .. }
            | Self::ReindexGraph { .. }
            | Self::StartGraphRebuild { .. }
            | Self::GraphRebuildStep { .. }
            | Self::CompactCollection { .. } => true,
            Self::Batch { ops } => ops.iter().any(Self::is_index_build),
            _ => false,
        }
    }

    pub(crate) fn is_atomic(&self) -> bool {
        matches!(
            self,
            WriteReq::Batch { .. } | WriteReq::Sql { .. } | WriteReq::Aggregate { .. }
        )
    }
}

impl From<WriteOp> for WriteReq {
    fn from(op: WriteOp) -> Self {
        match op {
            WriteOp::Insert { coll, doc } => WriteReq::Insert {
                coll,
                doc,
                vault: None,
            },
            WriteOp::InsertMany { coll, docs } => WriteReq::InsertMany {
                coll,
                docs,
                ignore_duplicates: false,
                vault: None,
            },
            WriteOp::Update {
                coll,
                filter,
                update,
                multi,
                upsert,
                array_filters,
            } => WriteReq::Update {
                coll,
                filter,
                update,
                multi,
                upsert,
                array_filters,
                default_id: None,
                vault: None,
            },
            WriteOp::Delete {
                coll,
                filter,
                multi,
            } => WriteReq::Delete {
                coll,
                filter,
                multi,
                vault: None,
            },
        }
    }
}

impl From<nonodb_core::Error> for ApiError {
    fn from(e: nonodb_core::Error) -> Self {
        use nonodb_core::Error as E;
        // One source of truth: the core error owns its stable public code.
        let code = e.code();
        let details = match &e {
            E::CrossShard(reason) => Some(serde_json::json!({
                "operation": "cross_shard",
                "reason": reason,
            })),
            E::ShardedUnsupported { operation, reason } => Some(serde_json::json!({
                "operation": operation,
                "group": "sharded",
                "reason": reason,
                "alternatives": [],
            })),
            E::UnsupportedOperation {
                operation,
                group,
                reason,
                alternatives,
            } => Some(serde_json::json!({
                "operation": operation,
                "group": group,
                "reason": reason,
                "alternatives": alternatives,
            })),
            E::CatalogBusy {
                name,
                catalog_version,
                state,
            } => Some(serde_json::json!({
                "name": name,
                "catalog_version": catalog_version,
                "state": state,
            })),
            E::UnavailableShard {
                shard,
                shard_count,
                catalog_version,
                health,
            } => Some(serde_json::json!({
                "shard": shard,
                "shard_count": shard_count,
                "catalog_version": catalog_version,
                "health": health,
            })),
            E::PartialCommit(details) => Some(serde_json::json!({
                "operation": details.operation,
                "catalog_version": details.catalog_version,
                "committed_shards": details.committed_shards,
                "written": details.written.iter().map(|report| serde_json::json!({
                    "shard": report.shard,
                    "ids": report.ids,
                    "rows": report.rows,
                })).collect::<Vec<_>>(),
                "failed_shards": details.failed_shards.iter().map(|failure| serde_json::json!({
                    "shard": failure.shard,
                    "code": failure.code,
                    "message": failure.message,
                })).collect::<Vec<_>>(),
                "retry_safe": details.retry_safe,
                "retry_hint": details.retry_hint,
            })),
            E::StorageFull {
                collection,
                shard,
                reason,
                map_size,
                used_bytes,
            } => Some(serde_json::json!({
                "operation": "storage",
                "collection": collection,
                "shard": shard,
                "reason": reason,
                "map_size": map_size,
                "used_bytes": used_bytes,
                "hint": "call map_info for per-shard headroom, then resize_map or drop unused indexes",
            })),
            E::RegistryMismatch {
                name,
                reason,
                registry_version,
                registry_epoch,
                catalog_version,
                catalog_epoch,
            } => Some(serde_json::json!({
                "name": name,
                "reason": reason,
                "registry_catalog_version": registry_version,
                "registry_routing_epoch": registry_epoch,
                "catalog_version": catalog_version,
                "catalog_routing_epoch": catalog_epoch,
            })),
            _ => None,
        };
        Self {
            code: code.to_string(),
            message: e.to_string(),
            details,
        }
    }
}

#[derive(Debug)]
pub struct ApiResponse {
    pub ok: bool,
    pub result: Option<Value>,
    /// Already-serialized `result` used by the raw `find` fast path.
    pub raw_result: Option<Box<RawValue>>,
    pub error: Option<ApiError>,
}

impl Serialize for ApiResponse {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("ok", &self.ok)?;
        if let Some(raw) = &self.raw_result {
            map.serialize_entry("result", raw.as_ref())?;
        } else if let Some(result) = &self.result {
            map.serialize_entry("result", result)?;
        }
        if let Some(error) = &self.error {
            map.serialize_entry("error", error)?;
        }
        map.end()
    }
}

impl ApiResponse {
    pub fn ok(result: Value) -> Self {
        Self {
            ok: true,
            result: Some(result),
            raw_result: None,
            error: None,
        }
    }

    pub fn ok_raw(raw: Box<RawValue>) -> Self {
        Self {
            ok: true,
            result: None,
            raw_result: Some(raw),
            error: None,
        }
    }

    pub fn err(error: ApiError) -> Self {
        Self {
            ok: false,
            result: None,
            raw_result: None,
            error: Some(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idempotency_key_is_an_alias_for_request_id() {
        for key in ["idempotency_key", "idempotencyKey"] {
            let insert: Request = serde_json::from_value(serde_json::json!({
                "op": "insert_many",
                "coll": "docs",
                "docs": [{"_id": "a"}],
                key: "req-alias",
            }))
            .unwrap();
            assert!(
                matches!(insert, Request::InsertMany { request_id: Some(id), .. } if id == "req-alias")
            );

            let batch: Request = serde_json::from_value(serde_json::json!({
                "op": "write_batch",
                "ops": [{"op": "insert", "coll": "docs", "doc": {"_id": "a"}}],
                key: "req-alias",
            }))
            .unwrap();
            assert!(
                matches!(batch, Request::WriteBatch { request_id: Some(id), .. } if id == "req-alias")
            );
        }
    }

    #[test]
    fn time_series_aliases_deserialize() {
        let get: Request = serde_json::from_value(serde_json::json!({
            "op": "get_collection_timeseries", "coll": "readings"
        }))
        .unwrap();
        assert!(matches!(get, Request::GetCollectionTimeSeries { coll } if coll == "readings"));

        let retain: Request = serde_json::from_value(serde_json::json!({
            "op": "retain_timeseries", "coll": "readings", "before": 0
        }))
        .unwrap();
        assert!(matches!(retain, Request::RetainTimeSeries { .. }));

        let set: Request = serde_json::from_value(serde_json::json!({
            "op": "set_collection_timeseries",
            "coll": "readings",
            "timeseries": {"timeField": "ts"}
        }))
        .unwrap();
        assert!(
            matches!(set, Request::SetCollectionTimeSeries { coll, settings } if coll == "readings" && settings.time_field == "ts")
        );

        let canonical: Request = serde_json::from_value(serde_json::json!({
            "op": "set_collection_time_series",
            "coll": "readings",
            "settings": {"timeField": "ts"}
        }))
        .unwrap();
        assert!(matches!(canonical, Request::SetCollectionTimeSeries { .. }));
    }

    #[test]
    fn compact_collection_deserializes_as_a_write_for_its_collection() {
        let req: Request = serde_json::from_value(serde_json::json!({
            "op": "compact_collection",
            "coll": "events"
        }))
        .unwrap();
        assert!(matches!(&req, Request::CompactCollection { coll } if coll == "events"));
        assert_eq!(req.op_name(), "compact_collection");
        assert!(!req.is_read_only());
        assert_eq!(req.collections(), vec!["events".to_string()]);
    }

    #[test]
    fn create_collection_rejects_unknown_fields() {
        let valid: Request = serde_json::from_value(serde_json::json!({
            "op": "create_collection",
            "coll": "bars",
            "profile": "timeseries",
            "timeseries": {"timeField": "t", "metaField": "sym"}
        }))
        .unwrap();
        assert!(
            matches!(valid, Request::CreateCollection { profile: Some(profile), .. } if profile == "timeseries")
        );

        let unknown: Request = serde_json::from_value(serde_json::json!({
            "op": "create_collection",
            "coll": "bars",
            "type": "timeseries",
            "timeField": "t",
            "metaField": "sym"
        }))
        .unwrap();
        match unknown {
            Request::CreateCollection { extra, .. } => {
                assert!(extra.contains_key("type"), "{extra:?}");
                assert!(extra.contains_key("timeField"), "{extra:?}");
            }
            other => panic!("unexpected request: {other:?}"),
        }
    }

    #[test]
    fn raw_result_is_serialized_under_result() {
        let raw = RawValue::from_string(r#"[{"_id":"a","n":1}]"#.to_string()).unwrap();
        let response = ApiResponse::ok_raw(raw);
        assert_eq!(
            serde_json::to_string(&response).unwrap(),
            r#"{"ok":true,"result":[{"_id":"a","n":1}]}"#
        );
    }

    #[test]
    fn sharding_core_errors_map_to_stable_codes_and_details() {
        let cross = ApiError::from(nonodb_core::Error::CrossShard("no exact _id".into()));
        assert_eq!(cross.code, "cross_shard");
        assert_eq!(
            cross.details.as_ref().and_then(|value| value.get("reason")),
            Some(&serde_json::json!("no exact _id"))
        );

        let exhausted = ApiError::from(nonodb_core::Error::ResourceExhausted(
            "sharded_find: requested 10 bytes, used 20, limit 30".into(),
        ));
        assert_eq!(exhausted.code, "resource_exhausted");
        assert!(exhausted.message.contains("limit 30"));
        assert!(exhausted.details.is_none());

        let unsupported = ApiError::from(nonodb_core::Error::UnsupportedOperation {
            operation: "watch".into(),
            group: "events".into(),
            reason: "no_global_sequence".into(),
            alternatives: vec!["poll find by _id".into()],
        });
        assert_eq!(unsupported.code, "unsupported_operation");
        assert_eq!(
            unsupported
                .details
                .as_ref()
                .and_then(|value| value.get("group")),
            Some(&serde_json::json!("events"))
        );

        let unavailable =
            ApiError::from(nonodb_core::Error::unavailable_shard(2, 10, 7, "degraded"));
        assert_eq!(unavailable.code, "unavailable_shard");
        assert_eq!(
            unavailable
                .details
                .as_ref()
                .and_then(|value| value.get("shard")),
            Some(&serde_json::json!(2))
        );

        let partial = ApiError::from(nonodb_core::Error::PartialCommit(Box::new(
            nonodb_core::error::PartialCommitDetails {
                operation: "insert_many".into(),
                catalog_version: 7,
                committed_shards: vec![0, 1],
                written: vec![nonodb_core::error::ShardWritten::ids(0, vec!["a".into()])],
                failed_shards: vec![nonodb_core::error::ShardFailure::new(
                    2,
                    "unavailable_shard",
                    "shard 2 is closed",
                )],
                retry_safe: true,
                retry_hint: "retry with the same request_id".into(),
            },
        )));
        assert_eq!(partial.code, "partial_commit");
        assert_eq!(
            partial
                .details
                .as_ref()
                .and_then(|value| value.get("committed_shards")),
            Some(&serde_json::json!([0, 1]))
        );
    }

    #[test]
    fn absent_details_are_not_serialized() {
        let error = ApiError::new("invalid_query", "bad");
        assert_eq!(
            serde_json::to_string(&error).unwrap(),
            r#"{"code":"invalid_query","message":"bad"}"#
        );
    }
}
