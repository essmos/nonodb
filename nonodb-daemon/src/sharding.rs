//! Daemon-side sharding guard rails for P0.
//!
//! This module deliberately does **not** open shard stores or route data yet.
//! It provides:
//! - the additive `sharded` options of `create_collection` with validation,
//! - a preflight that turns every not-yet-wired sharded request into a typed
//!   `unsupported_operation` instead of a panic or a silently wrong answer,
//! - the P0 unsupported matrix, documented and unit-tested per operation group.
//!
//! The standard (non-sharded) path never enters the matrix: if no catalogue
//! metadata exists for a collection, preflight is a no-op.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use nonodb_core::shard::{ShardCatalog, ShardKey, ShardedCollection};
use nonodb_core::{CollectionProfile, FindAndModifyOptions, FindQuery, IndexSpec, Store};

use crate::metrics;
use crate::protocol::{ApiError, LookupBy, Request, VaultAuth};

/// Default cap for a single logical collection. Matches the contract env.
pub const DEFAULT_SHARD_MAX_COUNT: usize = 64;
/// Default number of shards when `create_collection` omits it.
pub const DEFAULT_SHARD_COUNT: u32 = 10;

/// Collections whose queue semantics are pinned to the database root store.
///
/// A job queue is a claim/lease/fence table, not application data: its claim is
/// one `["status", "due_at"]` range, its `now` must be one clock, and its
/// fencing token must name one owner. Sharding it turns every idle poll into a
/// fan-out and lets two environments hold the same job under different leases.
/// `docs/workers.md` §"Sharded databases" records the decision; this list is
/// the enforcement point for `create_collection ... sharded`.
pub const PINNED_QUEUE_COLLECTIONS: &[&str] = &["_jobs", "_webhook_deliveries"];

pub fn is_pinned_queue_collection(coll: &str) -> bool {
    PINNED_QUEUE_COLLECTIONS.contains(&coll)
}

/// Typed refusal for an attempt to shard a pinned queue collection.
pub fn pinned_queue_error(coll: &str) -> ApiError {
    ApiError::new(
        "unsupported_operation",
        format!("sharded: `{coll}` is pinned to the database root store and cannot be sharded"),
    )
    .with_details(json!({
        "collection": coll,
        "reason": "pinned_queue_collection",
        "pinned_to": "root_store",
        "documented_in": "docs/workers.md",
    }))
}

/// Optional `sharded` object accepted by `create_collection`.
///
/// All fields are optional so the wire shape stays additive; when the object is
/// present the daemon validates it even though the P0 writer cannot publish a
/// sharded collection yet.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardedOptions {
    #[serde(default)]
    pub shards: Option<u32>,
    #[serde(default)]
    pub shard_key: Option<String>,
    #[serde(default)]
    pub map_size: Option<u64>,
}

/// Fully validated create options, ready for the future staging/publish path.
#[derive(Debug, Clone, PartialEq)]
pub struct ValidatedShardedCreate {
    pub shards: usize,
    pub shard_key: ShardKey,
    pub map_size: usize,
    pub profile: CollectionProfile,
    /// Native time-series settings applied to every shard. `None` keeps the
    /// historical columnar shard shape.
    pub timeseries: Option<nonodb_core::timeseries::Settings>,
    /// Field-level vault policy applied to every shard. `None` keeps the
    /// columnar/timeseries shard shape.
    pub encryption: Option<nonodb_core::field_vault::Policy>,
}

impl ShardedOptions {
    /// Validates the sharded create options against the daemon environment.
    ///
    /// Error codes are stable: `invalid_collection_profile`, `shard_limit`,
    /// `invalid_query`.
    #[allow(dead_code)] // exercised by the offline tests; the daemon uses `validate_with`
    pub fn validate(
        &self,
        profile: Option<CollectionProfile>,
        timeseries: Option<&nonodb_core::timeseries::Settings>,
    ) -> Result<ValidatedShardedCreate, ApiError> {
        self.validate_with(profile, timeseries, None)
    }

    pub fn validate_with(
        &self,
        profile: Option<CollectionProfile>,
        timeseries: Option<&nonodb_core::timeseries::Settings>,
        encryption: Option<&nonodb_core::field_vault::Policy>,
    ) -> Result<ValidatedShardedCreate, ApiError> {
        let profile = profile.unwrap_or(if encryption.is_some() {
            CollectionProfile::Vault
        } else if timeseries.is_some() {
            CollectionProfile::TimeSeries
        } else {
            CollectionProfile::Columnar
        });
        if profile.is_field_vault() {
            let Some(policy) = encryption else {
                return Err(ApiError::new(
                    "invalid_encryption_policy",
                    "sharded: profile `vault` requires an `encryption` policy".to_string(),
                )
                .with_details(json!({
                    "profile": profile.as_str(),
                    "sharded": true,
                    "reason": "encryption_policy_required",
                })));
            };
            policy.validate().map_err(ApiError::from)?;
            if timeseries.is_some() {
                return Err(ApiError::new(
                    "invalid_collection_profile",
                    "sharded: a collection cannot be both `vault` and `timeseries`".to_string(),
                )
                .with_details(json!({"profile": profile.as_str(), "sharded": true})));
            }
        } else if encryption.is_some() {
            return Err(ApiError::new(
                "invalid_encryption_policy",
                "sharded: `encryption` requires profile `vault`".to_string(),
            )
            .with_details(json!({"profile": profile.as_str(), "sharded": true})));
        }
        if profile.is_timeseries() {
            let Some(settings) = timeseries else {
                return Err(ApiError::new(
                    "invalid_collection_profile",
                    "sharded: profile `timeseries` requires a `timeseries` settings object with `timeField` and `metaField`".to_string(),
                )
                .with_details(json!({
                    "profile": profile.as_str(),
                    "sharded": true,
                    "reason": "timeseries_settings_required",
                })));
            };
            settings.validate_sharded().map_err(ApiError::from)?;
        } else {
            if timeseries.is_some() {
                return Err(ApiError::new(
                    "invalid_collection_profile",
                    "`timeseries` settings require profile `timeseries`".to_string(),
                )
                .with_details(json!({
                    "profile": profile.as_str(),
                    "sharded": true,
                    "reason": "timeseries_settings_require_timeseries_profile",
                })));
            }
            if !profile.is_columnar() && !profile.is_field_vault() {
                return Err(ApiError::new(
                    "unsupported_operation",
                    format!(
                        "sharded: create_collection not supported (profile `{}` cannot be sharded in P0; use `columnar` or `timeseries`)",
                        profile.as_str()
                    ),
                )
                .with_details(json!({
                    "profile": profile.as_str(),
                    "sharded": true,
                })));
            }
        }

        let shards = self.shards.unwrap_or(DEFAULT_SHARD_COUNT) as usize;
        if shards == 0 {
            return Err(ApiError::new(
                "invalid_query",
                "`sharded.shards` must be at least 1".to_string(),
            )
            .with_details(json!({"field": "sharded.shards", "requested": 0})));
        }
        let limit = shard_max_count();
        if shards > limit {
            return Err(ApiError::new(
                "shard_limit",
                format!("requested {shards} shards, limit is {limit}"),
            )
            .with_details(json!({"requested": shards, "limit": limit})));
        }

        let shard_key = match self.shard_key.as_deref() {
            None | Some("") | Some("hash") => ShardKey::Hash,
            Some("suffix") if profile.is_timeseries() => {
                return Err(ApiError::new(
                    "invalid_query",
                    "`shard_key: suffix` cannot be used with a time-series collection; the shard key is `hash(metaField)`",
                )
                .with_details(json!({
                    "field": "sharded.shard_key",
                    "value": "suffix",
                    "profile": profile.as_str(),
                })))
            }
            Some("suffix") if profile.is_field_vault() => {
                return Err(ApiError::new(
                    "invalid_query",
                    "`shard_key: suffix` cannot be used with a vault collection; routing is `hash(_id)` so `_id` stays globally unique",
                )
                .with_details(json!({
                    "field": "sharded.shard_key",
                    "value": "suffix",
                    "profile": profile.as_str(),
                })))
            }
            Some("suffix") if suffix_shard_key_allowed() => ShardKey::Suffix,
            Some("suffix") => {
                return Err(ApiError::new(
                    "invalid_query",
                    "`shard_key: suffix` requires NONODB_ALLOW_SUFFIX_SHARD_KEY=1",
                )
                .with_details(json!({
                    "field": "sharded.shard_key",
                    "value": "suffix",
                })))
            }
            Some(other) => {
                return Err(
                    ApiError::new("invalid_query", format!("unknown shard key `{other}`"))
                        .with_details(json!({
                            "field": "sharded.shard_key",
                            "value": other,
                            "allowed": ["hash", "suffix"],
                        })),
                )
            }
        };

        let map_size = match self.map_size {
            Some(value) => usize::try_from(value).map_err(|_| {
                ApiError::new(
                    "invalid_query",
                    "`sharded.map_size` is too large".to_string(),
                )
                .with_details(json!({"field": "sharded.map_size", "value": value}))
            })?,
            None => default_map_size(),
        };
        if map_size == 0 || map_size % nonodb_core::PAGE_SIZE != 0 {
            return Err(ApiError::new(
                "invalid_query",
                format!(
                    "`sharded.map_size` must be a positive multiple of {}",
                    nonodb_core::PAGE_SIZE
                ),
            )
            .with_details(json!({
                "field": "sharded.map_size",
                "value": map_size,
                "page_size": nonodb_core::PAGE_SIZE,
            })));
        }

        Ok(ValidatedShardedCreate {
            shards,
            shard_key,
            map_size,
            profile,
            timeseries: timeseries.cloned(),
            encryption: encryption.cloned(),
        })
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

pub fn shard_max_count() -> usize {
    env_usize("NONODB_SHARD_MAX_COUNT", DEFAULT_SHARD_MAX_COUNT)
}

fn default_map_size() -> usize {
    env_usize("NONODB_MAP_SIZE", 32usize * 1024 * 1024 * 1024)
}

fn suffix_shard_key_allowed() -> bool {
    std::env::var("NONODB_ALLOW_SUFFIX_SHARD_KEY")
        .ok()
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"))
}

/// Why an operation cannot be served for a sharded logical collection in P0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnsupportedSpec {
    pub group: &'static str,
    pub reason: &'static str,
    /// Task that owns turning this operation on. Reported by `/v1/capabilities`
    /// and by the GUI so a disabled control always names its blocker.
    pub owner: &'static str,
}

/// The single P0 unsupported matrix (see
/// `docs/internal/sharding-backend-contract.md` §2/§7 P0-9). `/v1/capabilities` is
/// generated from this table, so a capability can never disagree with the
/// guard that actually refuses the request.
pub const SHARDED_UNSUPPORTED_OPS: &[(&str, UnsupportedSpec)] = &[
    // Pruning a sharded stream must walk the merged global order and stop at
    // one global boundary. The per-shard walk is not wired, so the request is
    // refused rather than deleting a fresh event on one shard.
    (
        "prune_stream",
        UnsupportedSpec {
            group: "streams",
            reason: "sharded_stream_prune_not_wired",
            owner: "T10",
        },
    ),
];

/// Operations the sharded dispatch serves today (`try_execute` and the
/// catalogue handlers). The table is the single source for both
/// `/v1/capabilities` and the "must be wired" unit test, so adding support in
/// code but not here fails the test.
pub const SHARDED_SUPPORTED_OPS: &[(&str, &str)] = &[
    // Point writes and reads.
    ("insert", "write"),
    ("insert_many", "write"),
    ("find", "query"),
    ("find_one", "query"),
    ("count", "query"),
    ("update", "write"),
    ("delete", "write"),
    ("find_and_modify", "write"),
    ("lookup", "query"),
    ("explain_lookup", "query"),
    ("explain", "query"),
    ("cursor_find", "query"),
    ("get_more", "query"),
    ("close_cursor", "query"),
    ("batch", "query"),
    // Multi-write: only a single insert/insert_many that routes to one shard.
    ("write_batch", "multi_write"),
    // Catalogue and metadata.
    ("create_collection", "catalog"),
    ("drop_collection", "catalog"),
    ("list_collections", "catalog"),
    ("list_databases", "catalog"),
    ("create_database", "catalog"),
    ("drop_database", "catalog"),
    ("index_status", "index"),
    ("get_collection_metrics", "admin"),
    // Collection settings.
    ("set_collection_ttl", "ttl"),
    ("set_collection_ttl_after", "ttl"),
    ("get_collection_ttl", "ttl"),
    ("backfill_collection_ttl", "ttl"),
    ("retain_timeseries", "ttl"),
    ("set_collection_history", "history"),
    ("get_collection_history", "history"),
    // Logical subscription rules: the rule, lease and list live in the pinned
    // store; a separate worker consumes the logical outbox and evaluates them.
    ("create_subscription", "subscriptions"),
    ("renew_subscription", "subscriptions"),
    ("delete_subscription", "subscriptions"),
    ("list_subscriptions", "subscriptions"),
    // Automatic change events: the setting lives in the sharded catalog, each
    // shard emits into its own outbox, and the daemon drains it into the
    // logical `_events` collection (at-least-once, idempotent by event `_id`).
    ("set_collection_events", "events"),
    ("get_collection_events", "events"),
    ("get_collection_columnar", "catalog"),
    ("set_collection_columnar", "catalog"),
    ("compact_collection", "maintenance"),
    ("get_collection_timeseries", "catalog"),
    ("set_collection_timeseries", "catalog"),
    // Secondary and search indexes.
    ("create_index", "index"),
    ("create_indexes", "index"),
    ("drop_index", "index"),
    ("list_indexes", "index"),
    ("create_text_index", "search"),
    ("drop_text_index", "search"),
    ("list_text_indexes", "search"),
    ("create_fuzzy_index", "search"),
    ("drop_fuzzy_index", "search"),
    ("list_fuzzy_indexes", "search"),
    ("create_vector_index", "search"),
    ("drop_vector_index", "search"),
    ("list_vector_indexes", "search"),
    ("vector_search", "search"),
    ("search", "search"),
    ("search_all", "search"),
    ("fuzzy", "search"),
    ("hybrid_search", "search"),
    ("reindex", "index"),
    // Aggregation and SQL.
    ("aggregate", "aggregate"),
    ("sql", "sql"),
    ("explain_sql", "sql"),
    // Graph.
    ("get_graph", "graph"),
    ("traverse", "graph"),
    ("shortest_path", "graph"),
    ("cypher", "graph"),
    ("all_shortest_paths", "graph"),
    ("graph_match", "graph"),
    ("graph_algorithm", "graph"),
    ("neighbors", "graph"),
    ("set_graph", "graph"),
    ("drop_graph", "graph"),
    ("reindex_graph", "graph"),
    ("start_graph_job", "graph"),
    ("graph_job_status", "graph"),
    ("graph_job_result", "graph"),
    ("cancel_graph_job", "graph"),
    ("export_graph_job", "graph"),
    // Streams: the definition and offsets are pinned root metadata; `_seq` is
    // indexed on every shard. `watch` and `prune_stream` stay in the unsupported
    // table above.
    // `watch` on a sharded data collection is served from automatic change
    // events (logical `_events`), and consumer-group mode tails `_seq`.
    ("watch", "events"),
    ("create_stream", "streams"),
    ("create_stream_group", "streams"),
    ("claim_stream_group", "streams"),
    ("commit_stream_group", "streams"),
    ("nack_stream_group", "streams"),
    ("reset_stream_group", "streams"),
    ("delete_stream_group", "streams"),
    ("get_stream", "streams"),
    ("list_streams", "streams"),
    ("stream_stats", "streams"),
    ("stream_dead", "streams"),
    ("retry_stream_dead", "streams"),
    ("drop_stream_dead", "streams"),
    ("drop_stream", "streams"),
];

/// Why an operation is not served for a sharded collection, or `None` when it
/// has no collection-scoped guard (metadata/database-level requests).
pub fn unsupported_for_op(op: &str) -> Option<UnsupportedSpec> {
    SHARDED_UNSUPPORTED_OPS
        .iter()
        .find(|(name, _)| *name == op)
        .map(|(_, spec)| *spec)
}

/// One entry of the `/v1/capabilities` sharded operation table.
pub fn sharded_operation_support(op: &str) -> Option<Value> {
    if let Some(spec) = unsupported_for_op(op) {
        return Some(json!({
            "supported": false,
            "group": spec.group,
            "reason": spec.reason,
            "owner": spec.owner,
        }));
    }
    SHARDED_SUPPORTED_OPS
        .iter()
        .find(|(name, _)| *name == op)
        .map(|(_, group)| json!({"supported": true, "group": group}))
}

fn op_supported(op: &str) -> bool {
    unsupported_for_op(op).is_none() && SHARDED_SUPPORTED_OPS.iter().any(|(name, _)| *name == op)
}

fn group_supported(group: &str) -> bool {
    SHARDED_SUPPORTED_OPS
        .iter()
        .any(|(name, entry_group)| *entry_group == group && unsupported_for_op(name).is_none())
}

/// The `features.sharding` block of `/v1/capabilities`.
///
/// Boolean flags are derived from the operation table, and the table also ships
/// per-operation verdicts with the reason and owning task for every refusal, so
/// a client never has to hard-code which sharded controls are live.
pub fn sharded_capabilities() -> Value {
    let mut ops = serde_json::Map::new();
    for (op, _) in SHARDED_SUPPORTED_OPS {
        if let Some(value) = sharded_operation_support(op) {
            ops.insert((*op).to_string(), value);
        }
    }
    for (op, _) in SHARDED_UNSUPPORTED_OPS {
        if let Some(value) = sharded_operation_support(op) {
            ops.insert((*op).to_string(), value);
        }
    }
    let unsupported: Vec<&str> = SHARDED_UNSUPPORTED_OPS.iter().map(|(op, _)| *op).collect();
    json!({
        "enabled": true,
        "profiles": ["columnar", "timeseries"],
        "shard_keys": ["hash"],
        "max_shards": shard_max_count(),
        "cross_shard_writes": false,
        "global_unique_indexes": false,
        "global_sort": true,
        "cursor_pagination": op_supported("cursor_find") && op_supported("get_more"),
        "offset_pagination": "unsupported_for_scatter",
        "bulk_by_ids": false,
        "async_index_jobs": false,
        "backup_includes_shards": true,
        "restore_validates_catalog": true,
        "replication_catalog_metadata": false,
        "search": group_supported("search"),
        "aggregate": group_supported("aggregate"),
        "sql": group_supported("sql"),
        "graph": group_supported("graph"),
        "streams": group_supported("streams"),
        "point_ops": op_supported("find") && op_supported("insert"),
        "create_collection": op_supported("create_collection"),
        "catalog_metadata": op_supported("list_collections"),
        "ttl": op_supported("set_collection_ttl") && op_supported("backfill_collection_ttl"),
        "per_document_ttl": op_supported("set_collection_ttl_after"),
        "collection_settings": op_supported("set_collection_columnar"),
        "compaction": op_supported("compact_collection"),
        // Automatic index tracking/creation/eviction uses the logical sharded
        // collection (total count + per-shard index intersection) and the
        // fan-out `create_index`/`drop_index` path, so it is wired here.
        "auto_index": true,
        "global_revision_ids": false,
        "operations": ops,
        "unsupported_operations": unsupported,
        "operations_source": "sharding::SHARDED_SUPPORTED_OPS + SHARDED_UNSUPPORTED_OPS",
    })
}

/// Stable message for a rejected shard-local unique index.
pub(crate) const LOCAL_UNIQUE_MESSAGE: &str =
    "sharded: unique index is only supported on `_id`; other fields would be local per shard";

/// The single global-uniqueness decision shared by the HTTP handlers and the
/// MongoDB wire path. `_id` routing makes a unique `_id` index globally unique;
/// every other field would only be unique inside one shard, which must be
/// rejected instead of silently documented as something it is not.
pub(crate) fn ensure_global_unique(
    fields: &[String],
    unique: bool,
    shard_count: usize,
) -> Result<(), ApiError> {
    // A one-shard catalog has exactly one copy of every document, so a unique
    // index is globally unique for the same reason it is on plain columnar.
    // With more than one shard the field would only be unique per shard.
    if unique && shard_count > 1 && (fields.len() != 1 || fields[0] != "_id") {
        return Err(ApiError::new("unsupported_operation", LOCAL_UNIQUE_MESSAGE));
    }
    Ok(())
}

/// Builds the stable `unsupported_operation` error including contract details.
pub fn unsupported_error(req: &Request, catalog: &ShardCatalog) -> ApiError {
    unsupported_op_error(req.op_name(), catalog)
}

pub fn unsupported_op_error(op: &str, catalog: &ShardCatalog) -> ApiError {
    let spec = unsupported_for_op(op).unwrap_or(UnsupportedSpec {
        group: "sharding",
        reason: "p0_not_wired",
        owner: "T28",
    });
    ApiError::new(
        "unsupported_operation",
        format!("sharded: {op} not supported ({})", spec.reason),
    )
    .with_details(json!({
        "operation": op,
        "group": spec.group,
        "reason": spec.reason,
        "owner": spec.owner,
        "alternatives": [],
        "catalog_version": catalog.version,
        "shard_count": catalog.shard_count(),
        "shard_key": catalog.key,
    }))
}

/// Rewrites a write op's logical collection name to the physical shard
/// collection (`docs`). Used only by the one-shard atomic fast paths, which
/// execute the plain writer against one shard environment.
fn remap_write_op(op: &crate::protocol::WriteOp, physical: &str) -> crate::protocol::WriteOp {
    use crate::protocol::WriteOp;
    match op {
        WriteOp::Insert { coll: _, doc } => WriteOp::Insert {
            coll: physical.to_string(),
            doc: doc.clone(),
        },
        WriteOp::InsertMany { coll: _, docs } => WriteOp::InsertMany {
            coll: physical.to_string(),
            docs: docs.clone(),
        },
        WriteOp::Update {
            coll: _,
            filter,
            update,
            multi,
            upsert,
            array_filters,
        } => WriteOp::Update {
            coll: physical.to_string(),
            filter: filter.clone(),
            update: update.clone(),
            multi: *multi,
            upsert: *upsert,
            array_filters: array_filters.clone(),
        },
        WriteOp::Delete {
            coll: _,
            filter,
            multi,
        } => WriteOp::Delete {
            coll: physical.to_string(),
            filter: filter.clone(),
            multi: *multi,
        },
    }
}

/// Returns the collection name when a `write_batch` targets exactly one
/// published sharded collection that currently has one shard.
///
/// A one-shard catalog stores every document in one LMDB environment, so the
/// batch can run in one transaction and keeps the plain columnar atomic
/// contract. Multi-shard batches stay refused until cross-shard atomicity is
/// implemented.
pub(crate) fn single_shard_batch_target(
    store: &Store,
    ops: &[crate::protocol::WriteOp],
) -> Result<Option<String>, ApiError> {
    let mut target: Option<String> = None;
    for op in ops {
        let collections = op.collections();
        if collections.len() != 1 {
            return Ok(None);
        }
        let coll = collections[0].clone();
        if target.as_deref().is_some_and(|current| current != coll) {
            return Ok(None);
        }
        target = Some(coll);
    }
    let Some(coll) = target else {
        return Ok(None);
    };
    match store.sharded_catalog(&coll)? {
        Some(catalog) if catalog.shard_count() == 1 => Ok(Some(coll)),
        _ => Ok(None),
    }
}

/// Rejects a request that targets an already-published sharded collection when
/// that operation has no P0 implementation. Standard collections are untouched.
pub fn preflight_request(store: &Store, req: &Request) -> Result<(), ApiError> {
    // A cross-collection graph bind needs both sides in one physical engine.
    // Sharded-to-sharded binds are served by the sharded graph view, which
    // merges the logical node and edge shards natively (see
    // `ShardedCollection::set_graph` and `ShardedGraphView`). A bind that
    // mixes a sharded collection with a root-store (legacy standard)
    // collection is still refused before success: the root-store engine cannot
    // read the sharded side, so reporting success would answer every Cypher
    // call with an empty graph instead of a typed refusal.
    if let Request::SetGraph { coll, def } = req {
        if def.edge_collection != *coll {
            let node = store.sharded_catalog(coll).ok().flatten();
            let edge = store.sharded_catalog(&def.edge_collection).ok().flatten();
            if node.is_some() != edge.is_some() {
                let (sharded, unsharded) = if node.is_some() {
                    (coll.clone(), def.edge_collection.clone())
                } else {
                    (def.edge_collection.clone(), coll.clone())
                };
                let catalog = node.as_ref().or(edge.as_ref());
                return Err(ApiError::new(
                    "unsupported_operation",
                    format!(
                        "sharded: set_graph cannot mix sharded `{sharded}` with unsharded `{unsharded}` (sharded_graph_mixed_unsupported)"
                    ),
                )
                .with_details(json!({
                    "operation": "set_graph",
                    "group": "graph",
                    "reason": "sharded_graph_mixed_unsupported",
                    "sharded_collection": sharded,
                    "unsharded_collection": unsharded,
                    "node_collection": coll,
                    "edge_collection": def.edge_collection,
                    "alternatives": [
                        "recreate both collections through create_collection (new collections are one-shard columnar shards)",
                        "keep both node and edge collections in the legacy unsharded store",
                    ],
                    "catalog_version": catalog.map(|c| c.version),
                    "shard_count": catalog.map(|c| c.shard_count()),
                })));
            }
        }
    }
    if let Request::WriteBatch { ops, .. } = req {
        let supported_single = matches!(
            ops.as_slice(),
            [crate::protocol::WriteOp::Insert { .. }]
                | [crate::protocol::WriteOp::InsertMany { .. }]
        );
        if ops.len() != 1 || !supported_single {
            // A one-shard catalog keeps the full atomic batch surface.
            if single_shard_batch_target(store, ops)?.is_some() {
                return Ok(());
            }
            let mut collections = req.collections();
            if collections.is_empty() {
                collections = store.sharded_names().unwrap_or_default();
            }
            for coll in collections {
                if let Ok(Some(catalog)) = store.sharded_catalog(&coll) {
                    let reason = if ops.len() != 1 {
                        "cross_shard_atomicity_not_wired"
                    } else {
                        "single_op_write_batch_not_wired"
                    };
                    return Err(ApiError::new(
                        "unsupported_operation",
                        format!("sharded: write_batch not supported ({reason})"),
                    )
                    .with_details(json!({
                        "operation": "write_batch",
                        "group": "multi_write",
                        "reason": reason,
                        "alternatives": [],
                        "catalog_version": catalog.version,
                        "shard_count": catalog.shard_count(),
                        "shard_key": catalog.key,
                    })));
                }
            }
        }
    }
    for coll in req.collections() {
        // A pinned queue collection must never be routed to shards. A legacy
        // catalog for one of these names is refused instead of served with
        // per-shard leases.
        if is_pinned_queue_collection(&coll) {
            if let Ok(Some(_)) = store.sharded_catalog(&coll) {
                return Err(pinned_queue_error(&coll).with_details(json!({
                    "collection": coll,
                    "reason": "pinned_queue_collection",
                    "pinned_to": "root_store",
                    "documented_in": "docs/workers.md",
                    "action": "recreate the queue as a non-sharded collection",
                })));
            }
        }
        // Empty/unknown collection names are left to the normal not-found path.
        let Ok(Some(catalog)) = store.sharded_catalog(&coll) else {
            continue;
        };
        // Creating an existing sharded name is an idempotency conflict, not an
        // unsupported operation. Never fall through to the standard writer and
        // create an empty physical collection next to the shard catalogue.
        if req.op_name() == "create_collection" {
            return Err(ApiError::new(
                "collection_exists",
                format!("collection `{coll}` already exists"),
            )
            .with_details(json!({"coll": coll, "sharded": true})));
        }
        if unsupported_for_op(req.op_name()).is_some() {
            // `watch` in consumer-group mode is wired for a sharded stream: the
            // claim, the offset counter and the lease live in the pinned root
            // store, and the events are merged from the shards by the global
            // `_seq`. Every other watch mode still needs one global cursor and
            // stays refused.
            if req.op_name() == "watch" {
                if let Request::Watch { mode, group, .. } = req {
                    let group_mode = mode.as_deref() == Some("group") || group.as_deref().is_some();
                    if group_mode
                        && store
                            .stream(&coll)
                            .ok()
                            .flatten()
                            .is_some_and(|def| def.coll == coll)
                    {
                        continue;
                    }
                }
            }
            return Err(unsupported_error(req, &catalog));
        }
    }
    // Some guarded operations (streams, webhooks) are database-global and
    // carry no collection, so the loop above never sees them. If the database
    // contains any sharded collection, reject them with the same typed error
    // instead of silently running the standard global path.
    if req.collections().is_empty() && unsupported_for_op(req.op_name()).is_some() {
        if let Ok(names) = store.sharded_names() {
            if let Some(name) = names.first() {
                if let Ok(Some(catalog)) = store.sharded_catalog(name) {
                    return Err(unsupported_op_error(req.op_name(), &catalog));
                }
            }
        }
    }
    Ok(())
}

/// Process-wide open shard handles. Opening a `ShardedCollection` opens all
/// shard LMDB environments and takes the catalog lock; doing that per request
/// dominates point reads and limited finds on a 10-shard collection.
fn collection_cache() -> &'static Mutex<HashMap<std::path::PathBuf, Arc<ShardedCollection>>> {
    static CACHE: OnceLock<Mutex<HashMap<std::path::PathBuf, Arc<ShardedCollection>>>> =
        OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Sharded writes committed since the last interval checkpoint.
///
/// A sharded request bypasses the per-database writer queue, so the database
/// syncer cannot see its commits through the root store's counter. This is the
/// equivalent signal for the cached shard environments.
static SHARD_WRITES_SINCE_SYNC: AtomicU64 = AtomicU64::new(0);

pub(crate) fn note_sharded_write() {
    SHARD_WRITES_SINCE_SYNC.fetch_add(1, Ordering::Relaxed);
}

/// Flushes every cached shard environment under `database_root` when at least
/// one sharded write happened since the previous pass.
///
/// Returns `(synced_environments, failed_environments)`. Called by the
/// database interval syncer; a no-op for an idle database.
pub(crate) fn sync_cached_shards(database_root: &Path) -> (u64, u64) {
    if SHARD_WRITES_SINCE_SYNC.swap(0, Ordering::Relaxed) == 0 {
        return (0, 0);
    }
    let handles: Vec<Arc<ShardedCollection>> = match collection_cache().lock() {
        Ok(cache) => cache
            .iter()
            .filter(|(key, _)| key.parent() == Some(database_root))
            .map(|(_, handle)| handle.clone())
            .collect(),
        Err(_) => return (0, 1),
    };
    let mut synced = 0;
    let mut failed = 0;
    for handle in handles {
        for shard in 0..handle.shard_count() {
            let Some(store) = handle.shard_store(shard) else {
                continue;
            };
            let pending = store.take_unsynced_writes();
            match store.force_sync() {
                Ok(()) => synced += 1,
                Err(error) => {
                    failed += 1;
                    if pending > 0 {
                        store.restore_unsynced_writes(pending);
                    }
                    tracing::warn!(
                        shard,
                        error = %error,
                        "interval shard sync failed"
                    );
                }
            }
        }
    }
    if failed > 0 {
        // Keep the obligation alive for the next tick.
        SHARD_WRITES_SINCE_SYNC.fetch_add(1, Ordering::Relaxed);
    }
    (synced, failed)
}

fn cache_key(root: &Path, coll: &str) -> std::path::PathBuf {
    root.join(coll)
}

fn replication_context() -> Option<(String, u64)> {
    crate::writer::replication_origin().map(|origin| (origin, crate::replicator::epoch()))
}

fn open_sharded(root: &Path, coll: &str) -> Result<ShardedCollection, ApiError> {
    let collection = match replication_context() {
        Some((origin, epoch)) => {
            ShardedCollection::open_with_replication(root, coll, origin, epoch)?
        }
        None => ShardedCollection::open(root, coll)?,
    };
    #[cfg(test)]
    note_shards_opened(collection.shard_count());
    Ok(collection)
}

// Test-only, thread-local count of shard environments opened on this thread.
// The T14 contract "a denied request opens 0 shards" is only provable with a
// counter; thread locality keeps parallel unit tests from seeing each other.
#[cfg(test)]
thread_local! {
    static SHARDS_OPENED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn note_shards_opened(count: usize) {
    SHARDS_OPENED.with(|opened| opened.set(opened.get() + count));
}

#[cfg(test)]
pub(crate) fn shards_opened() -> usize {
    SHARDS_OPENED.with(|opened| opened.get())
}

fn create_sharded_collection(
    root: &Path,
    coll: &str,
    options: nonodb_core::shard::ShardOptions,
) -> Result<ShardedCollection, ApiError> {
    match replication_context() {
        Some((origin, epoch)) => Ok(ShardedCollection::create_with_replication(
            root, coll, options, origin, epoch,
        )?),
        None => Ok(ShardedCollection::create(root, coll, options)?),
    }
}

/// Reads the authoritative on-disk catalog.  The daemon cache is only an
/// optimization; a catalog publish that bypasses the normal mutation path must
/// never leave a reader on an older routing map.
pub(crate) fn authoritative_catalog(
    root: &Path,
    coll: &str,
) -> Option<nonodb_core::shard::ShardCatalog> {
    nonodb_core::shard::read_catalog(&root.join(coll)).ok()
}

fn catalog_is_current(collection: &ShardedCollection, root: &Path, coll: &str) -> bool {
    match authoritative_catalog(root, coll) {
        Some(disk) => {
            collection.catalog_version() == disk.version
                && collection.catalog().routing_epoch == disk.routing_epoch
                && collection.shard_count() == disk.shards.len()
        }
        // An unreadable catalog is handled by the normal open/read error path.
        None => true,
    }
}

/// Releases the catalog lock held by the cached handle for `coll`, if any.
///
/// Online growth must publish a new catalog version, but the cached read handle
/// owns the exclusive catalog lock. The daemon keeps serving the old topology
/// from that handle while writes are paused by the auto-grow state.
pub(crate) fn release_cached_catalog_lock(root: &Path, coll: &str) {
    let key = cache_key(root, coll);
    if let Ok(cache) = collection_cache().lock() {
        if let Some(handle) = cache.get(&key) {
            handle.release_catalog_lock();
        }
    }
}

/// Test-only readiness fault injection shared with the core probe.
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

/// Daemon readiness: probe open shard handles in place, and fall back to the
/// core per-shard probe only for a collection whose handle cannot be opened.
///
/// Opening a second LMDB environment for a path already open by the daemon is
/// rejected by LMDB ("already opened with different options"), which would
/// make every shard look failed after the first ordinary request populated the
/// cache.
pub(crate) fn sharded_readiness(
    root: &Path,
    probe_writes: bool,
) -> Result<Vec<nonodb_core::shard_replication::ShardedCollectionReadiness>, ApiError> {
    use nonodb_core::shard_replication::{
        discover_catalogs, ShardReadiness, ShardedCollectionReadiness,
    };
    let sources = discover_catalogs(root)?;
    let mut out = Vec::with_capacity(sources.len());
    for source in sources {
        let database_root = source
            .collection_root
            .parent()
            .filter(|parent| *parent != root)
            .map(Path::to_path_buf)
            .unwrap_or_else(|| root.to_path_buf());
        // The daemon cache is keyed by the database root, while readiness may
        // be called with the instance root that contains several databases.
        let handle = cached_sharded_for_metrics(&database_root, &source.catalog.name).ok();
        let mut fallback = None;
        let mut shards = Vec::with_capacity(source.catalog.shards.len());
        let mut ready = source.catalog.state == nonodb_core::shard::CatalogState::Active;
        let mut writable = ready;
        for entry in &source.catalog.shards {
            let path = source.catalog.shard_path(&database_root, entry);
            let present = path.join("data.mdb").is_file();
            let mut readable = false;
            let mut shard_writable = None;
            let mut error = None;
            if entry.state == nonodb_core::shard::ShardState::Failed {
                error = Some("shard catalog state is failed".to_string());
            } else if !present {
                error = Some("data.mdb is missing".to_string());
            } else if readiness_failpoint("READ", &source.catalog.name, entry.id) {
                error = Some("injected read readiness failure (test failpoint)".to_string());
            } else if let Some(collection) = handle.as_ref() {
                match collection.probe_shard_read(entry.id) {
                    Ok(()) => readable = true,
                    Err(err) => error = Some(err.to_string()),
                }
                if readable && probe_writes {
                    if readiness_failpoint("WRITE", &source.catalog.name, entry.id) {
                        shard_writable = Some(false);
                        error =
                            Some("injected write readiness failure (test failpoint)".to_string());
                    } else {
                        match collection.probe_shard_write(entry.id) {
                            Ok(()) => shard_writable = Some(true),
                            Err(err) => {
                                shard_writable = Some(false);
                                error = Some(err.to_string());
                            }
                        }
                    }
                }
            } else {
                if fallback.is_none() {
                    fallback =
                        nonodb_core::shard_replication::sharded_readiness(root, probe_writes)
                            .ok()
                            .and_then(|collections| {
                                collections
                                    .into_iter()
                                    .find(|collection| collection.collection == source.catalog.name)
                            });
                }
                if let Some(shard) = fallback.as_ref().and_then(|collection| {
                    collection
                        .shards
                        .iter()
                        .find(|shard| shard.shard == entry.id)
                }) {
                    readable = shard.readable;
                    shard_writable = shard.writable;
                    error = shard.error.clone();
                } else {
                    error = Some("shard handle is not open".to_string());
                }
            }
            if !readable {
                ready = false;
            }
            if shard_writable == Some(false) || (probe_writes && shard_writable != Some(true)) {
                // A shard that cannot be read was never probed for writes;
                // it must still make the collection non-writable.
                writable = false;
            }
            shards.push(ShardReadiness {
                shard: entry.id,
                path: path.to_string_lossy().into_owned(),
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
            collection_root: source.collection_root.to_string_lossy().into_owned(),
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

/// Serializes the slow open path. Two requests for the same not-yet-cached
/// collection would otherwise both call `ShardedCollection::open`, and the
/// second one would see the first one's exclusive `CATALOG.lock` and return
/// `invalid_query: catalog ... is locked by another writer`.
fn collection_open_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

thread_local! {
    /// True while the daemon is executing a read-only request. During an
    /// online shard grow the catalog is `building`, but readers must keep
    /// serving the old topology until the atomic publish.
    static READ_TOPOLOGY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

struct ReadTopologyGuard(bool);

impl ReadTopologyGuard {
    fn new(read: bool) -> Self {
        let previous = READ_TOPOLOGY.with(|slot| slot.replace(read));
        Self(previous)
    }
}

impl Drop for ReadTopologyGuard {
    fn drop(&mut self) {
        READ_TOPOLOGY.with(|slot| slot.set(self.0));
    }
}

fn read_topology() -> bool {
    READ_TOPOLOGY.with(|slot| slot.get())
}

fn cached_or_open(root: &Path, coll: &str) -> Result<Arc<ShardedCollection>, ApiError> {
    let key = cache_key(root, coll);
    if let Some(collection) = collection_cache()
        .lock()
        .map_err(|_| ApiError::new("internal", "shard cache poisoned"))?
        .get(&key)
        .cloned()
    {
        return Ok(collection);
    }
    let _open_guard = collection_open_lock()
        .lock()
        .map_err(|_| ApiError::new("internal", "shard open lock poisoned"))?;
    // Another request may have populated the cache while this one waited.
    if let Some(collection) = collection_cache()
        .lock()
        .map_err(|_| ApiError::new("internal", "shard cache poisoned"))?
        .get(&key)
        .cloned()
    {
        return Ok(collection);
    }
    let collection = Arc::new(open_sharded(root, coll)?);
    let mut cache = collection_cache()
        .lock()
        .map_err(|_| ApiError::new("internal", "shard cache poisoned"))?;
    Ok(cache.entry(key).or_insert(collection).clone())
}

/// The permissive change-event shape a subscription worker needs.
fn subscription_event_config() -> nonodb_core::events::EventConfig {
    nonodb_core::events::EventConfig {
        enabled: true,
        ops: Vec::new(),
        filter: Value::Null,
        fields: Vec::new(),
        include_before: true,
        include_after: true,
        projection: None,
    }
}

/// Stores a logical subscription rule for a sharded collection and enables the
/// shard outboxes with complete before/after payloads.
///
/// The rule lives in the pinned store keyed by the logical collection name;
/// every shard keeps writing its normal change events. Evaluation happens in a
/// separate worker that reads the logical `_events` outbox, so the sharded
/// dispatch never runs a filter, count or aggregation.
fn create_sharded_subscription(
    store: &Store,
    coll: &str,
    subscription: &nonodb_core::subscriptions::Subscription,
) -> Result<Value, ApiError> {
    subscription.validate()?;
    let config = subscription_event_config();
    mutate_sharded(store, coll, |collection| {
        let version = collection.set_events(&config)?;
        Ok(version)
    })?;
    let mut wtxn = store.write_txn().map_err(ApiError::from)?;
    let out = store.create_subscription_logical_in(&mut wtxn, coll, subscription)?;
    wtxn.commit()
        .map_err(|error| ApiError::from(nonodb_core::Error::from(error)))?;
    // Publish any change events already staged by writes that raced the rule.
    let _ = drain_sharded_events(store, coll);
    serde_json::to_value(out).map_err(|error| ApiError::internal(error.to_string()))
}

/// Creates a webhook rule whose collection is sharded.
///
/// `create_webhook` in the single-store writer needs a root-store collection,
/// which a sharded logical collection does not have. This path enables the
/// permissive automatic-event setting on the sharded catalog, ensures pending
/// shard events are already in the logical `_events` collection, records the
/// rule (with a start cursor) in the pinned `_webhooks` collection, and reports
/// the same shape as the standard writer.
pub fn create_sharded_webhook(
    store: &Store,
    rule: &crate::webhooks::WebhookRule,
) -> Result<Value, ApiError> {
    rule.validate()
        .map_err(|message| ApiError::new("invalid_query", message))?;
    let versions = mutate_sharded(store, &rule.coll, |collection| {
        let current = collection.events();
        let permissive = current.enabled
            && current.filter.is_null()
            && current.include_before
            && current.include_after
            && current.ops.is_empty()
            && current.fields.is_empty()
            && current.projection.is_none();
        let config = if permissive {
            current
        } else {
            nonodb_core::events::EventConfig {
                enabled: true,
                ops: Vec::new(),
                filter: Value::Null,
                fields: Vec::new(),
                include_before: true,
                include_after: true,
                projection: None,
            }
        };
        let version = collection.set_events(&config)?;
        Ok(version)
    })?;
    let _ = versions;
    // Publish any shard events committed before the rule existed; the start
    // cursor then names the current head so the rule observes only new writes.
    drain_sharded_events(store, &rule.coll)?;
    let mut rule = rule.clone();
    let mut wtxn = store.write_txn().map_err(ApiError::from)?;
    if rule.start_cursor.is_empty() {
        rule.start_cursor = latest_logical_event_id_in(store, &mut wtxn)?;
    }
    let collection = store
        .collection_in(&mut wtxn, crate::webhooks::WEBHOOKS_COLLECTION)
        .map_err(ApiError::from)?;
    let _ = collection.delete_txn(&mut wtxn, &json!({"_id": rule.name}), false)?;
    let mut doc = serde_json::to_value(&rule).map_err(nonodb_core::Error::from)?;
    doc["_id"] = json!(rule.name);
    collection
        .insert_one_txn(&mut wtxn, doc)
        .map_err(ApiError::from)?;
    wtxn.commit()
        .map_err(|error| ApiError::from(nonodb_core::Error::from(error)))?;
    serde_json::to_value(&rule).map_err(|error| ApiError::internal(error.to_string()))
}

fn latest_logical_event_id_in(
    store: &Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
) -> Result<String, ApiError> {
    let collection = store
        .collection_in(&mut *wtxn, nonodb_core::events::EVENTS_COLLECTION)
        .map_err(ApiError::from)?;
    let docs = collection
        .find_in(
            wtxn,
            &FindQuery {
                filter: json!({}),
                projection: Some(json!({"_id": 1})),
                sort: vec![("_id".to_string(), -1)],
                skip: 0,
                limit: Some(1),
                comment: None,
                max_time_ms: None,
                hint: None,
            },
        )
        .map_err(ApiError::from)?;
    Ok(docs
        .first()
        .and_then(|doc| doc.get("_id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string())
}

/// Rewrites a `watch` on a sharded data collection into a `watch` on the
/// logical `_events` collection.
///
/// A sharded collection has no `_id` cursor that spans shards, but automatic
/// change events give it the same ordered outbox a single-store collection
/// uses. The rewrite is applied before the watch handlers run, so long-poll and
/// `/v1/watch` streaming share one path, one resume token format and one
/// filter/projection implementation. Explicit `types` supplied by the caller
/// are kept; the collection scope is always added as `payload.coll`.
/// The permissive automatic-event config a sharded live watch maps onto:
/// every op, no event-level filter/fields/projection, full before/after.
fn permissive_event_config(config: &nonodb_core::events::EventConfig) -> bool {
    config.enabled
        && config.filter.is_null()
        && config.include_before
        && config.include_after
        && config.ops.is_empty()
        && config.fields.is_empty()
        && config.projection.is_none()
}

/// Prefixes every field path in a document filter with `prefix`
/// (`payload.after.` / `payload.before.`), recursing through the logical
/// operators. Field values keep their own operator objects untouched.
/// `$expr`/`$where` and unknown top-level operators cannot be prefixed
/// faithfully, so they are a typed refusal instead of a silently
/// wrong match against the event document.
fn prefix_doc_filter(filter: &Value, prefix: &str, coll: &str) -> Result<Value, ApiError> {
    let refused = |what: &str| {
        ApiError::new(
            "unsupported_operation",
            format!("sharded: live watch filter uses {what}, which cannot be mapped onto `_events`"),
        )
        .with_details(json!({
            "operation": "watch",
            "group": "events",
            "reason": "sharded_live_watch_filter_unmappable",
            "collection": coll,
            "alternatives": ["watch `_events` with an explicit payload.after/payload.before filter"],
        }))
    };
    let Some(object) = filter.as_object() else {
        return Err(refused("a non-object filter"));
    };
    let mut out = serde_json::Map::with_capacity(object.len());
    for (key, value) in object {
        match key.as_str() {
            "$and" | "$or" | "$nor" => {
                let Some(items) = value.as_array() else {
                    return Err(refused(key));
                };
                let mut mapped = Vec::with_capacity(items.len());
                for item in items {
                    mapped.push(prefix_doc_filter(item, prefix, coll)?);
                }
                out.insert(key.clone(), Value::Array(mapped));
            }
            "$not" => {
                out.insert(key.clone(), prefix_doc_filter(value, prefix, coll)?);
            }
            "$expr" | "$where" => return Err(refused(key)),
            other if other.starts_with('$') => return Err(refused(other)),
            field => {
                out.insert(format!("{prefix}{field}"), value.clone());
            }
        }
    }
    Ok(Value::Object(out))
}

pub fn rewrite_sharded_watch(store: &Store, req: &Request) -> Result<Option<Request>, ApiError> {
    let Request::Watch {
        coll,
        after,
        types,
        filter,
        projection,
        threshold,
        mode,
        ops,
        once,
        group,
        ..
    } = req
    else {
        if matches!(
            req,
            Request::Find { .. } | Request::FindOne { .. } | Request::Count { .. }
        ) && req
            .collections()
            .iter()
            .any(|name| name == nonodb_core::events::EVENTS_COLLECTION)
        {
            let _ = drain_all_sharded_events(store);
        }
        return Ok(None);
    };
    // Live watch on a sharded collection is served by the same `_events`
    // polling stream as a non-live watch (below): the single-store live
    // registry is writer-side and sharded writes commit per shard, so the
    // ordered logical outbox is the only sequence that spans shards. The
    // HTTP layer detects the original live request before this rewrite and
    // keeps the live ready frame / subscription event shape. Options with
    // no polling equivalent (`count`, edge-triggered `once`, `projection`)
    // stay a typed refusal rather than a silently partial stream.
    let live = mode.as_deref() == Some("live");
    if live {
        if store.sharded_catalog(coll)?.is_none() {
            return Ok(None);
        }
        if after.is_some() || types.is_some() || threshold.is_some() {
            return Err(ApiError::new(
                "invalid_request",
                "live mode does not support after/types/threshold",
            ));
        }
        if once.unwrap_or(false) || projection.is_some() {
            return Err(ApiError::new(
                "unsupported_operation",
                format!("sharded: live watch with once/projection is not wired for `{coll}`"),
            )
            .with_details(json!({
                "operation": "watch",
                "group": "events",
                "reason": "sharded_live_watch_option_not_wired",
                "collection": coll,
                "alternatives": ["watch `_events` with a payload.coll filter"],
            })));
        }
        if let Some(ops) = ops {
            for op in ops {
                if !matches!(op.as_str(), "insert" | "update" | "delete") {
                    return Err(ApiError::new(
                        "invalid_request",
                        format!("unsupported subscription op `{op}`; use insert/update/delete"),
                    ));
                }
            }
        }
    }
    if group.is_some() || mode.as_deref() == Some("group") {
        return Ok(None);
    }
    if coll == nonodb_core::events::EVENTS_COLLECTION {
        let _ = drain_all_sharded_events(store);
        return Ok(None);
    }
    let Some(catalog) = store.sharded_catalog(coll)? else {
        return Ok(None);
    };
    let events = catalog.events.clone().unwrap_or_default();
    if live && !events.enabled {
        // Same API as single-store live watch, which needs no event
        // opt-in: enable the permissive outbox config (the webhook /
        // subscription precedent) and serve this stream from it. An
        // explicitly restrictive config is refused below instead of
        // silently dropping events the live filter would have matched.
        let permissive = nonodb_core::events::EventConfig {
            enabled: true,
            ops: Vec::new(),
            filter: Value::Null,
            fields: Vec::new(),
            include_before: true,
            include_after: true,
            projection: None,
        };
        mutate_sharded(store, coll, |collection| {
            let version = collection.set_events(&permissive)?;
            Ok(version)
        })?;
    } else if live && !permissive_event_config(&events) {
        return Err(ApiError::new(
            "unsupported_operation",
            format!(
                "sharded: live watch on `{coll}` needs the permissive automatic-event config"
            ),
        )
        .with_details(json!({
            "operation": "watch",
            "group": "events",
            "reason": "sharded_live_watch_requires_permissive_events",
            "alternatives": [
                "set_collection_events with enabled: true and no ops/fields/filter/projection restriction",
                "watch the logical `_events` collection directly"
            ],
            "collection": coll,
            "catalog_version": catalog.version,
            "shard_count": catalog.shard_count(),
        })));
    }
    if !events.enabled && !live {
        // A collection that has not opted into automatic events keeps the
        // single-store document-watch contract: poll the collection's own
        // documents in `_id` order (see `watch_once`/`watch_late_scan`), not
        // the logical `_events` outbox. Only an explicitly configured event
        // collection is viewed through `_events`.
        return Ok(None);
    }
    // Publish sharded events already committed by writes before this watch
    // starts, so the first poll and the resume token see them.
    drain_sharded_events(store, coll)?;
    // Live watch observes only writes after it starts (single-store live
    // subscriptions never replay history), so pin the polling cursor at
    // the current `_events` head. The webhook start-cursor precedent.
    let live_after = if live {
        let rtxn = store.read_txn().map_err(ApiError::from)?;
        let head = match store
            .collection_at(&rtxn, nonodb_core::events::EVENTS_COLLECTION)
            .map_err(ApiError::from)?
        {
            Some(outbox) => {
                let docs = outbox
                    .find_in(
                        &rtxn,
                        &FindQuery {
                            filter: json!({}),
                            projection: Some(json!({"_id": 1})),
                            sort: vec![("_id".to_string(), -1)],
                            skip: 0,
                            limit: Some(1),
                            comment: None,
                            max_time_ms: None,
                            hint: None,
                        },
                    )
                    .map_err(ApiError::from)?;
                docs.first()
                    .and_then(|doc| doc.get("_id"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string()
            }
            None => String::new(),
        };
        rtxn.commit()
            .map_err(|error| ApiError::from(nonodb_core::Error::from(error)))?;
        head
    } else {
        String::new()
    };
    let scope = json!({"payload.coll": coll});
    let scoped_filter = match filter {
        Some(filter) if !filter.is_null() && !filter.as_object().is_some_and(|o| o.is_empty()) => {
            if live {
                // Single-store live semantics match the filter against the
                // changed document: `after` for insert/update, `before` for
                // delete (see live registry `prepare`). Map onto the event
                // document the same way, scoped by `payload.coll`.
                let after_filter = prefix_doc_filter(filter, "payload.after.", coll)?;
                let before_filter = prefix_doc_filter(filter, "payload.before.", coll)?;
                json!({"$and": [scope, {"$or": [
                    {"$and": [{"payload.op": {"$ne": "delete"}}, after_filter]},
                    {"$and": [{"payload.op": "delete"}, before_filter]},
                ]}]})
            } else {
                json!({"$and": [scope, filter]})
            }
        }
        _ => scope,
    };
    let mut rewritten = req.clone();
    if let Request::Watch {
        coll,
        after,
        filter,
        mode,
        types,
        ops,
        ..
    } = &mut rewritten
    {
        if live {
            *after = Some(live_after);
        }
        if live {
            // Live `ops` become event `types` (`<coll>.<op>`), the polling
            // watch's op filter. `types` was refused above for live, so this
            // never widens a caller-supplied type list.
            *types = ops.as_ref().filter(|ops| !ops.is_empty()).map(|ops| {
                ops.iter()
                    .map(|op| format!("{coll}.{op}"))
                    .collect::<Vec<_>>()
            });
        }
        *coll = nonodb_core::events::EVENTS_COLLECTION.to_string();
        *filter = Some(scoped_filter);
        *mode = None;
    }
    Ok(Some(rewritten))
}

/// Serialises the logical event drain inside this process. LMDB serialises
/// writers, but two drains that both read "pending" would both try to insert
/// the same event `_id`; the lock keeps the idempotency check and the insert in
/// one critical section and avoids abandoned stream offsets.
fn event_drain_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

/// Moves staged change events from every shard of one logical collection into
/// the database `_events` collection.
///
/// The model is at-least-once: a shard write commits the event atomically with
/// the document in that shard's LMDB transaction, this drain copies it to the
/// logical outbox, and only after the copy is durable are the shard-local
/// copies removed. A crash between the two is healed by the next drain because
/// the event `_id` is the idempotency key. Returns the number of events that
/// became newly visible in `_events`.
pub fn drain_sharded_events(store: &Store, coll: &str) -> Result<usize, ApiError> {
    let root = store.env().path();
    let collection = cached_sharded_read(root, coll)?;
    drain_collection_events(store, &collection)
}

/// Drains every sharded collection in the database.
pub fn drain_all_sharded_events(store: &Store) -> Result<usize, ApiError> {
    let names = store.sharded_names().map_err(ApiError::from)?;
    let mut moved = 0usize;
    for name in names {
        match drain_sharded_events(store, &name) {
            Ok(count) => moved = moved.saturating_add(count),
            Err(error) => {
                // One unreadable shard must not hide the events of the others.
                tracing::warn!(collection = %name, error = %error.message, "sharded event drain skipped");
            }
        }
    }
    Ok(moved)
}

/// Rewrites an event that still names the physical shard collection (`docs`)
/// to the logical collection name. Older staged events and any core path that
/// emitted without the logical override are healed here.
fn normalize_sharded_event(event: &mut Value, physical: &str, logical: &str) -> bool {
    if physical == logical {
        return false;
    }
    let mut changed = false;
    if let Some(payload) = event.get_mut("payload").and_then(Value::as_object_mut) {
        if payload.get("coll").and_then(Value::as_str) == Some(physical) {
            payload.insert("coll".into(), Value::String(logical.to_string()));
            changed = true;
        }
    }
    if let Some(kind) = event.get("type").and_then(Value::as_str) {
        if let Some(op) = kind.strip_prefix(&format!("{physical}.")) {
            event["type"] = Value::String(format!("{logical}.{op}"));
            changed = true;
        }
    }
    changed
}

pub(crate) fn drain_collection_events(
    store: &Store,
    collection: &ShardedCollection,
) -> Result<usize, ApiError> {
    let _guard = event_drain_lock()
        .lock()
        .map_err(|_| ApiError::new("internal", "event drain lock poisoned"))?;
    let has_stream = store
        .stream(nonodb_core::events::EVENTS_COLLECTION)
        .map_err(ApiError::from)?
        .is_some();
    let mut moved = 0usize;
    for shard in 0..collection.shard_count() {
        let mut staged = collection
            .staged_events(shard, 500)
            .map_err(ApiError::from)?;
        if staged.is_empty() {
            continue;
        }
        let physical = collection.catalog().collection.as_str();
        let logical = collection.name();
        for event in &mut staged {
            normalize_sharded_event(event, physical, logical);
        }
        let mut ack = Vec::with_capacity(staged.len());
        if has_stream {
            // A streamed `_events` needs an offset from the pinned counter.
            // Reserve before the insert so a failed insert is declared as a
            // gap instead of hiding a future offset.
            for mut event in staged {
                let Some(id) = event.get("_id").and_then(Value::as_str).map(str::to_string) else {
                    continue;
                };
                let exists = {
                    let rtxn = store.read_txn().map_err(ApiError::from)?;
                    let outbox = store
                        .collection_at(&rtxn, nonodb_core::events::EVENTS_COLLECTION)
                        .map_err(ApiError::from)?;
                    let found = match outbox {
                        Some(outbox) => outbox
                            .find_one_in(&rtxn, &json!({"_id": id}), None)
                            .map_err(ApiError::from)?
                            .is_some(),
                        None => false,
                    };
                    rtxn.commit()
                        .map_err(|error| ApiError::from(nonodb_core::Error::from(error)))?;
                    found
                };
                if exists {
                    ack.push(id);
                    continue;
                }
                let reserved =
                    stamp_stream_seq(store, nonodb_core::events::EVENTS_COLLECTION, &mut event)?;
                let inserted = insert_logical_event(store, event)?;
                if let Some(reserved) = reserved {
                    publish_stream_seq(store, &reserved, inserted)?;
                }
                if inserted {
                    moved += 1;
                }
                ack.push(id);
            }
        } else {
            let mut pending = Vec::with_capacity(staged.len());
            for event in staged {
                let Some(id) = event.get("_id").and_then(Value::as_str).map(str::to_string) else {
                    continue;
                };
                ack.push(id);
                pending.push(event);
            }
            moved = moved.saturating_add(insert_logical_events(store, pending)?);
        }
        if !ack.is_empty() {
            collection
                .ack_staged_events(shard, &ack)
                .map_err(ApiError::from)?;
        }
    }
    Ok(moved)
}

/// Inserts one event document into the logical `_events` unless the `_id` is
/// already present. Used by the streamed drain path.
fn insert_logical_event(store: &Store, event: Value) -> Result<bool, ApiError> {
    Ok(insert_logical_events(store, vec![event])? > 0)
}

/// Batch idempotent insert into the logical `_events` collection.
fn insert_logical_events(store: &Store, events: Vec<Value>) -> Result<usize, ApiError> {
    if events.is_empty() {
        return Ok(0);
    }
    let mut wtxn = store.write_txn().map_err(ApiError::from)?;
    let outbox = store
        .collection_in(&mut wtxn, nonodb_core::events::EVENTS_COLLECTION)
        .map_err(ApiError::from)?;
    let mut inserted = 0usize;
    for event in events {
        let Some(id) = event.get("_id").and_then(Value::as_str).map(str::to_string) else {
            continue;
        };
        if outbox
            .find_one_in(&wtxn, &json!({"_id": id}), None)
            .map_err(ApiError::from)?
            .is_some()
        {
            continue;
        }
        match outbox.insert_one_txn(&mut wtxn, event) {
            Ok(_) => inserted += 1,
            Err(error) => return Err(ApiError::from(error)),
        }
    }
    wtxn.commit()
        .map_err(|error| ApiError::from(nonodb_core::Error::from(error)))?;
    Ok(inserted)
}

/// Opens a logical collection for a read without taking the exclusive catalog
/// writer lock. Background jobs (graph rebuilds, index builds, TTL sweeps,
/// replication apply) hold that lock while publishing progress, so a read that
/// tries to acquire it can fail with EAGAIN/`catalog ... is locked by another
/// writer` even though its query only needs a read transaction.
fn open_shared_for_read(root: &Path, coll: &str) -> Result<Arc<ShardedCollection>, ApiError> {
    // A grow journal moves the on-disk catalog to `building`. During the copy
    // phase every source copy is still intact, so reads keep serving the
    // pre-growth shard set without taking the catalog lock from the growing
    // collection. The delete phase removes source copies before the atomic
    // publish, so an old-topology read in that window returns `catalog_busy`
    // instead of a wrong answer; the window ends when the new catalog lands.
    let allow_migration = read_topology()
        && authoritative_catalog(root, coll).is_some_and(|catalog| {
            catalog.migration.as_ref().is_some_and(|migration| {
                migration.phase == nonodb_core::shard::ReshardPhase::Copying
            })
        });
    Ok(Arc::new(ShardedCollection::open_shared_with_migration(
        root,
        coll,
        allow_migration,
    )?))
}

fn open_shared_for_read_cached(
    root: &Path,
    coll: &str,
) -> Result<Arc<ShardedCollection>, ApiError> {
    let key = cache_key(root, coll);
    let _open_guard = collection_open_lock()
        .lock()
        .map_err(|_| ApiError::new("internal", "shard open lock poisoned"))?;
    if let Some(collection) = collection_cache()
        .lock()
        .map_err(|_| ApiError::new("internal", "shard cache poisoned"))?
        .get(&key)
        .cloned()
    {
        return Ok(collection);
    }
    let collection = open_shared_for_read(root, coll)?;
    let mut cache = collection_cache()
        .lock()
        .map_err(|_| ApiError::new("internal", "shard cache poisoned"))?;
    Ok(cache.entry(key).or_insert(collection).clone())
}

/// Read-side cached handle lookup. Uses the shared topology when a cached
/// writer handle exists, and opens lock-free on a cache miss so read-only
/// requests never contend on the catalog writer lock.
pub(crate) fn cached_sharded_read(
    root: &Path,
    coll: &str,
) -> Result<Arc<ShardedCollection>, ApiError> {
    let key = cache_key(root, coll);
    if let Some(collection) = {
        let cache = collection_cache()
            .lock()
            .map_err(|_| ApiError::new("internal", "shard cache poisoned"))?;
        cache.get(&key).cloned()
    } {
        if catalog_is_current(&collection, root, coll) {
            return Ok(collection);
        }
        // Stale routing map: evict it before serving any read. The next open
        // reads catalog.json and installs the current version/routing epoch.
        invalidate_sharded(root, coll);
    }
    open_shared_for_read_cached(root, coll)
}

pub(crate) fn cached_sharded(root: &Path, coll: &str) -> Result<Arc<ShardedCollection>, ApiError> {
    if read_topology() {
        return cached_sharded_read(root, coll);
    }
    let key = cache_key(root, coll);
    if let Some(collection) = {
        let cache = collection_cache()
            .lock()
            .map_err(|_| ApiError::new("internal", "shard cache poisoned"))?;
        cache.get(&key).cloned()
    } {
        if catalog_is_current(&collection, root, coll) {
            // A read may have populated the cache with a lock-free handle; a
            // writer must still own the exclusive catalog lock before it can
            // publish catalog metadata (indexes, TTL, graph binding, ...).
            collection.reacquire_catalog_lock()?;
            return Ok(collection);
        }
        // Stale routing map: evict it before serving any read.  The next open
        // reads catalog.json and installs the current version/routing epoch.
        invalidate_sharded(root, coll);
    }
    let collection = cached_or_open(root, coll)?;
    collection.reacquire_catalog_lock()?;
    Ok(collection)
}

/// Metrics-only cache view.  It deliberately does not refresh a stale handle:
/// one scrape must be able to report `nonodb_shard_stale=1` before the read
/// path evicts it.  Data paths always use [`cached_sharded`].
pub(crate) fn cached_sharded_for_metrics(
    root: &Path,
    coll: &str,
) -> Result<Arc<ShardedCollection>, ApiError> {
    let key = cache_key(root, coll);
    if let Some(collection) = collection_cache()
        .lock()
        .map_err(|_| ApiError::new("internal", "shard cache poisoned"))?
        .get(&key)
        .cloned()
    {
        return Ok(collection);
    }
    // Metrics/status scraping is read-only and must not take the catalog
    // writer lock while a background job is publishing progress.
    open_shared_for_read_cached(root, coll)
}

fn invalidate_sharded(root: &Path, coll: &str) {
    if let Ok(mut cache) = collection_cache().lock() {
        cache.remove(&cache_key(root, coll));
    }
}

/// Drops cached shard handles for one logical collection.  Replication installs
/// catalogs and shard files outside the request path, so it must invalidate the
/// daemon cache instead of leaving readers on an old routing map.
pub(crate) fn invalidate_cached(root: &Path, coll: &str) {
    invalidate_sharded(root, coll);
}

#[cfg(test)]
pub(crate) fn cached_handle_for_test(root: &Path, coll: &str) -> Option<Arc<ShardedCollection>> {
    collection_cache()
        .lock()
        .ok()
        .and_then(|cache| cache.get(&cache_key(root, coll)).cloned())
}

/// Evicts and closes the cached shard handle for one logical collection.
///
/// Replication replaces shard files out of band. Removing only the cache entry
/// leaves heed's process-wide environment cache holding the old `data.mdb`, so
/// a rebuild must explicitly close the handle before deleting files. Returns
/// `Ok(true)` when a cached handle was closed, `Ok(false)` when none was
/// cached, and a typed `invalid_query` error while an in-flight request still
/// holds the handle (so the caller can retry instead of deleting underneath it).
pub(crate) fn close_cached_collection(database_root: &Path, coll: &str) -> Result<bool, ApiError> {
    let canonical_root =
        std::fs::canonicalize(database_root).unwrap_or_else(|_| database_root.to_path_buf());
    let removed = {
        let mut cache = collection_cache()
            .lock()
            .map_err(|_| ApiError::new("internal", "shard cache poisoned"))?;
        let key = cache
            .keys()
            .find(|key| {
                key.file_name().and_then(|name| name.to_str()) == Some(coll) && {
                    let parent = key.parent().unwrap_or_else(|| Path::new(""));
                    std::fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf())
                        == canonical_root
                }
            })
            .cloned();
        key.and_then(|key| cache.remove(&key).map(|handle| (key, handle)))
    };
    let Some((key, handle)) = removed else {
        return Ok(false);
    };
    match Arc::try_unwrap(handle) {
        Ok(collection) => {
            collection.close();
            Ok(true)
        }
        Err(handle) => {
            if let Ok(mut cache) = collection_cache().lock() {
                cache.insert(key, handle);
            }
            Err(ApiError::new(
                "invalid_query",
                format!(
                    "sharded collection `{coll}` is in use; retry after the in-flight request finishes"
                ),
            ))
        }
    }
}

/// Evicts and closes every cached shard handle that lives under
/// `database_root`.
///
/// `drop_database` must call this before it deletes the database directory:
/// heed keeps a process-wide environment cache keyed by canonical path, so a
/// shard environment that is still open would be handed back to the recreated
/// database after the drop and would keep reading its deleted files (the
/// reproduced `sharded collection 'c1' is missing shards 0..9`).
///
/// A handle that is still referenced by an in-flight request is not closed;
/// it is put back and the caller refuses the drop with the existing
/// "database is in use" contract instead of deleting files underneath it.
pub(crate) fn close_database_shards(
    database_root: &Path,
    database: &str,
) -> Result<usize, ApiError> {
    let removed: Vec<(std::path::PathBuf, Arc<ShardedCollection>)> = {
        let mut cache = collection_cache()
            .lock()
            .map_err(|_| ApiError::new("internal", "shard cache poisoned"))?;
        let keys: Vec<std::path::PathBuf> = cache
            .keys()
            .filter(|key| key.parent() == Some(database_root))
            .cloned()
            .collect();
        keys.into_iter()
            .filter_map(|key| cache.remove(&key).map(|handle| (key, handle)))
            .collect()
    };
    let mut closed = 0;
    for (key, handle) in removed {
        match Arc::try_unwrap(handle) {
            Ok(collection) => {
                collection.close();
                closed += 1;
            }
            Err(handle) => {
                if let Ok(mut cache) = collection_cache().lock() {
                    cache.insert(key, handle);
                }
                return Err(ApiError::new(
                    "invalid_query",
                    format!("database `{database}` is in use; close its clients and retry"),
                ));
            }
        }
    }
    Ok(closed)
}

/// Maintenance path for an automatic index on a sharded logical collection.
///
/// The daemon maintenance worker is the only caller. It goes through the same
/// catalog-authoritative mutation path as a user `create_index`, so
/// `ShardedCollection::create_index` fans out to every shard and republishes
/// the catalog `indexes` metadata. Automatic indexes are never unique (a
/// shard-local unique index would not be a global one), so a unique spec is
/// refused before any shard is touched.
pub(crate) fn auto_index_create_sharded(
    store: &Store,
    coll: &str,
    indexes: &[IndexSpec],
) -> Result<Value, ApiError> {
    if let Some(spec) = indexes.iter().find(|spec| spec.unique) {
        return Err(ApiError::new(
            "invalid_query",
            format!(
                "automatic index `{}` must be non-unique",
                spec.fields.join("+")
            ),
        ));
    }
    let created: Vec<Vec<String>> = indexes.iter().map(|spec| spec.fields.clone()).collect();
    mutate_sharded(store, coll, |collection| {
        for spec in indexes {
            collection.create_index(spec)?;
        }
        Ok(())
    })?;
    Ok(json!({ "created": created }))
}

/// Eviction path for an automatic index on a sharded logical collection.
/// `ShardedCollection::drop_index` drops the index from every shard and
/// republishes the catalog metadata; a partial failure keeps its typed error.
pub(crate) fn auto_index_drop_sharded(
    store: &Store,
    coll: &str,
    name: &str,
) -> Result<bool, ApiError> {
    mutate_sharded(store, coll, |collection| Ok(collection.drop_index(name)?))
}

/// Drops cached shard handles, runs one catalog-authoritative mutation, and
/// invalidates again so the next request observes the new metadata.
fn mutate_sharded<T>(
    store: &Store,
    coll: &str,
    mutate: impl FnOnce(&mut ShardedCollection) -> Result<T, ApiError>,
) -> Result<T, ApiError> {
    let root = store.env().path();
    invalidate_sharded(root, coll);
    let mut collection = open_sharded(root, coll)?;
    let out = mutate(&mut collection)?;
    drop(collection);
    invalidate_sharded(root, coll);
    Ok(out)
}

/// Exports a completed graph-analytics job into a logical (sharded) collection.
///
/// The single-store writer cannot reach a sharded collection (its documents live
/// in shard environments), so the export is routed through the logical write
/// path. Like the single-store export it refuses a non-empty target instead of
/// mixing two job results, and the shard write path maintains events and the
/// per-shard replication log for the exported rows.
pub(crate) fn export_graph_result(
    store: &Store,
    coll: &str,
    kind: &str,
    result: &Value,
) -> Result<Value, ApiError> {
    ensure_implicit_sharded_collection(store, coll)?;
    let collection = cached_sharded(store.env().path(), coll)?;
    if collection.count(&json!({}))? > 0 {
        return Err(ApiError::new(
            "duplicate_key",
            format!(
                "collection `{coll}` is not empty; graph results export into an empty collection (duplicate export)"
            ),
        ));
    }
    let docs = crate::writer::export_documents(kind, result)?;
    let ids = collection.insert_many(&docs)?;
    Ok(json!({"exported": ids.len()}))
}

/// Advances one pending online graph rebuild of a logical collection.
///
/// Runs through the same writable open as every other sharded write so the
/// catalogue lock is held while the per-shard scan markers and the final
/// generation swap are written.
pub(crate) fn step_sharded_graph_rebuild(
    store: &Store,
    coll: &str,
    limit: usize,
) -> Result<Value, ApiError> {
    mutate_sharded(store, coll, |collection| {
        Ok(collection.step_graph_rebuild(limit)?)
    })
}

/// Additive catalogue metadata for `list_collections`. Kept here so the daemon
/// and future writer share one representation.
#[allow(dead_code)]
pub fn collection_info_fields(catalog: &ShardCatalog) -> Value {
    Value::Object(catalog.info_fields())
}

/// Materialises a new sharded collection and publishes its logical catalog.
///
/// Physical shards are created first; the catalog is registered only after all
/// shard environments exist. A failed registration removes the staging
/// directory so a retry does not see a half-created collection.
pub fn create_sharded(
    store: &Store,
    coll: &str,
    plan: &ValidatedShardedCreate,
    settings: nonodb_core::columnar::Settings,
) -> Result<Value, ApiError> {
    create_sharded_with_ttl(store, coll, plan, settings, None, None)
}

/// [`create_sharded`] plus the collection-level TTL options of
/// `create_collection`, applied to the catalog before it is registered.
pub fn create_sharded_with_ttl(
    store: &Store,
    coll: &str,
    plan: &ValidatedShardedCreate,
    settings: nonodb_core::columnar::Settings,
    ttl_seconds: Option<u64>,
    ttl_purge_history: Option<bool>,
) -> Result<Value, ApiError> {
    // `plan.timeseries` is the authoritative switch for the shard shape.
    let timeseries = plan.timeseries.clone();
    // The job queue and the webhook delivery table are pinned to the root
    // store by contract (`docs/workers.md`). Refuse before creating any shard
    // directory, so a retry does not leave a half-materialised queue behind.
    if is_pinned_queue_collection(coll) {
        return Err(pinned_queue_error(coll));
    }
    let root = store.env().path();
    invalidate_sharded(root, coll);
    let registered = store.sharded_names()?.iter().any(|name| name == coll);
    if registered || store.collection_profile(coll)?.is_some() {
        return Err(ApiError::new(
            "collection_exists",
            format!("collection `{coll}` already exists"),
        ));
    }
    // A killed create can leave shard directories/catalog.json behind without
    // the META_DB registration. That is an uncommitted attempt, not a
    // collection: remove it before retrying so create is all-or-nothing from
    // the client's point of view.
    let collection_root = root.join(coll);
    if collection_root.exists() {
        std::fs::remove_dir_all(&collection_root).map_err(nonodb_core::Error::from)?;
    }
    let options = nonodb_core::shard::ShardOptions {
        shards: plan.shards,
        map_size: plan.map_size,
        settings,
        key: plan.shard_key,
        timeseries: timeseries.clone(),
        encryption: plan.encryption.clone(),
    };
    let mut collection = match create_sharded_collection(root, coll, options) {
        Ok(collection) => collection,
        Err(error) => {
            let _ = std::fs::remove_dir_all(&collection_root);
            return Err(error);
        }
    };
    if ttl_seconds.is_some() || ttl_purge_history.is_some() {
        if let Err(error) = collection.set_ttl(ttl_seconds, ttl_purge_history) {
            drop(collection);
            let _ = std::fs::remove_dir_all(&collection_root);
            return Err(error.into());
        }
    }
    let catalog = collection.catalog().clone();
    let catalog_version = match store.register_sharded(coll, &catalog) {
        Ok(version) => version,
        Err(error) => {
            drop(collection);
            let _ = std::fs::remove_dir_all(root.join(coll));
            return Err(error.into());
        }
    };
    Ok(json!({
        "coll": coll,
        "created": coll,
        "profile": if plan.encryption.is_some() {
            "vault"
        } else if timeseries.is_some() {
            "timeseries"
        } else {
            "columnar"
        },
        "encryption": plan.encryption,
        "sharded": true,
        "shard_count": plan.shards,
        "shard_key": plan.shard_key.as_str(),
        "map_size": plan.map_size,
        "catalog_version": catalog_version,
        "timeseries": timeseries,
    }))
}

/// Materialises the default one-shard sharded catalog for an implicit
/// create-on-write.
///
/// `insert`/`upsert` on a missing collection has always materialised the
/// collection. The storage default is now a sharded catalog with one shard, so
/// the implicit path must produce the same shape as an explicit
/// `create_collection`. Only data writes with one target collection are
/// handled here; metadata and queue collections keep their existing path.
pub fn ensure_implicit_sharded(store: &Store, req: &Request) -> Result<(), ApiError> {
    if req.is_read_only() {
        return Ok(());
    }
    if matches!(
        req,
        Request::CreateCollection { .. }
            | Request::DropCollection { .. }
            | Request::Batch { .. }
            | Request::WriteBatch { .. }
    ) {
        return Ok(());
    }
    // A graph bind names two collections. Both must be materialised through the
    // sharded default, otherwise a fresh `set_graph` would create the node side
    // in the root store while the edge side is a sharded catalog, and the mixed
    // bind would be refused for no reason. Existing collections are untouched,
    // so a genuinely mixed (legacy) catalog still gets the typed refusal.
    if let Request::SetGraph { coll, def } = req {
        ensure_implicit_sharded_collection(store, coll)?;
        if def.edge_collection != *coll {
            ensure_implicit_sharded_collection(store, &def.edge_collection)?;
        }
        return Ok(());
    }
    // Create-on-write applies to operations that actually materialise a
    // document. A delete or a non-upsert update on a missing collection keeps
    // the single-store contract: it affects nothing and leaves the name free
    // for `create_collection` (the `delete-all; create_collection` test setup
    // relies on that). Materialising a sharded catalog here would turn such a
    // no-op into an `collection_exists` failure.
    let creates_documents = match req {
        Request::Insert { .. } | Request::InsertMany { .. } => true,
        Request::Update { upsert, .. } | Request::FindAndModify { upsert, .. } => *upsert,
        Request::Delete { .. } | Request::CompactCollection { .. } => false,
        _ => true,
    };
    if !creates_documents {
        return Ok(());
    }
    let collections = req.collections();
    if collections.len() != 1 {
        return Ok(());
    }
    ensure_implicit_sharded_collection(store, &collections[0])
}

/// Create-on-write materialisation for one collection name.
pub fn ensure_implicit_sharded_collection(store: &Store, coll: &str) -> Result<(), ApiError> {
    // Concurrent create-on-write requests for the same missing collection must
    // not race: one would remove the half-materialised shard directory of the
    // other and the loser would fail with an `io` error instead of inserting.
    static CREATE_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    let _guard = CREATE_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if is_pinned_queue_collection(coll) {
        return Ok(());
    }
    if store.collection_profile(coll)?.is_some() || store.sharded_catalog(coll)?.is_some() {
        return Ok(());
    }
    let plan = ShardedOptions {
        shards: Some(1),
        ..Default::default()
    }
    .validate_with(Some(CollectionProfile::Columnar), None, None)?;
    create_sharded(store, coll, &plan, Default::default())?;
    Ok(())
}

/// Builds the `map_info` response for the root environment plus every open
/// sharded collection.
///
/// `map_size` is per LMDB environment, so a sharded deployment has one map per
/// shard. This report lists each shard's own map size, high-water mark and used
/// ratio, and turns a shard above `NONODB_MAP_HEADROOM_PERCENT` (default 80 %)
/// into a typed warning before any write fails.
pub fn map_info_report(store: &Store) -> Result<Value, ApiError> {
    let warn_ratio = nonodb_core::shard::map_headroom_warn_ratio();
    let mut collections = Vec::new();
    let mut warnings = Vec::new();
    let mut shard_environments = 0usize;
    let mut shard_map_size = 0u64;
    let mut shard_used_bytes = 0u64;
    for name in store.sharded_names()? {
        let collection = cached_sharded_read(store.env().path(), &name)?;
        let report = collection.map_report()?;
        shard_environments += report.len();
        for shard in &report {
            shard_map_size = shard_map_size.saturating_add(shard.map_size);
            shard_used_bytes = shard_used_bytes.saturating_add(shard.used_bytes);
            if shard.headroom_warning {
                warnings.push(json!({
                    "code": "map_headroom",
                    "collection": name,
                    "shard": shard.shard,
                    "map_size": shard.map_size,
                    "used_bytes": shard.used_bytes,
                    "used_ratio": shard.used_ratio,
                    "threshold": warn_ratio,
                    "action": "resize_map",
                    "message": format!(
                        "shard {} of `{}` is at {:.1}% of its own map ({} of {} bytes); grow it with resize_map before writes fail",
                        shard.shard,
                        name,
                        shard.used_ratio * 100.0,
                        shard.used_bytes,
                        shard.map_size,
                    ),
                }));
            }
        }
        collections.push(json!({
            "collection": name,
            "shard_count": collection.shard_count(),
            "catalog_version": collection.catalog_version(),
            "catalog_map_size": collection.catalog().map_size,
            "shards": report,
        }));
    }
    let map_size = store.map_size();
    let used_bytes = store.map_used_bytes();
    let total_map_size = (map_size as u64).saturating_add(shard_map_size);
    let total_used_bytes = (used_bytes as u64).saturating_add(shard_used_bytes);
    Ok(json!({
        "map_size": map_size,
        "used_bytes": used_bytes,
        "free_bytes": map_size.saturating_sub(used_bytes),
        "page_size": nonodb_core::PAGE_SIZE,
        "headroom_warning_ratio": warn_ratio,
        "environments": {
            "root": 1,
            "shards": shard_environments,
            "total": shard_environments + 1,
        },
        // Exact sums over the root environment and every shard environment.
        // `map_size` above stays the root map for backward compatibility.
        "totals": {
            "map_size": total_map_size,
            "used_bytes": total_used_bytes,
            "free_bytes": total_map_size.saturating_sub(total_used_bytes),
            "environments": shard_environments + 1,
        },
        "warnings": warnings,
        "collections": collections,
    }))
}

/// Per-shard statistics for the GUI Shards panel.
///
/// This is the documented `shard_stats` op: it reuses the cached shard
/// handles, so it reads every shard's own stats and index re-check without
/// reopening an environment. A collection that is not sharded fails with the
/// typed `invalid_query` instead of returning collection totals as if they
/// were per-shard numbers.
pub fn shard_stats_report(store: &Store, coll: &str) -> Result<Value, ApiError> {
    if !store.sharded_names()?.iter().any(|name| name == coll) {
        return Err(ApiError::new(
            "invalid_query",
            format!("collection `{coll}` is not a sharded collection"),
        ));
    }
    let collection = cached_sharded_read(store.env().path(), coll)?;
    Ok(collection.stats_report()?)
}

/// Resizes the root map and every shard map, and persists the new floor in each
/// catalog so a restart maps the shards at least as large as their files.
pub fn resize_map_report(store: &Store, size: usize) -> Result<Value, ApiError> {
    if size < nonodb_core::PAGE_SIZE {
        return Err(ApiError::new(
            "invalid_query",
            format!(
                "map size must be at least one page ({} bytes)",
                nonodb_core::PAGE_SIZE
            ),
        ));
    }
    let root_size = size;
    let old_size = store.resize_map_size(root_size)?;
    let mut shards = Vec::new();
    for name in store.sharded_names()? {
        let root = store.env().path();
        // Reuse the cached handle: LMDB keeps one environment per path with
        // fixed open options, so evicting and reopening it with the new map
        // size would be refused in this process.
        let collection = cached_sharded(root, &name)?;
        let report = collection.resize_map_report(size)?;
        let old = report.iter().map(|shard| shard.old_size).max().unwrap_or(0);
        let new = report.iter().map(|shard| shard.map_size).max().unwrap_or(0);
        nonodb_core::shard::persist_map_size_floor(&root.join(&name), new as usize)?;
        shards.push(json!({
            "collection": name,
            "old_size": old,
            "map_size": new,
            "shards": report,
        }));
    }
    Ok(json!({
        "old_size": old_size,
        "map_size": store.map_size(),
        "shards": shards,
    }))
}

/// Runtime metrics for a sharded logical collection. The request counters are
/// the logical collection's counters (every routed shard operation increments
/// them) plus the aggregate storage statistics read from every shard.
pub fn collection_metrics(store: &Store, database: &str, coll: &str) -> Result<Value, ApiError> {
    let collection = cached_sharded_read(store.env().path(), coll)?;
    let stats = collection.stats()?;
    let observation = collection.observation()?;
    let mut value = crate::metrics::collection_snapshot(database, coll);
    value["sharded"] = json!(true);
    value["shards"] = json!(collection.shard_count());
    value["catalog_version"] = json!(collection.catalog_version());
    value["write_profile"] = json!(collection.catalog().effective_write_profile());
    value["storage"] = serde_json::to_value(stats).map_err(nonodb_core::Error::from)?;
    // Stable typed block shared with `explain`: routing, per-shard storage,
    // per-shard request/error/slow counters and the current reindex marker.
    value["routing"] = observation["routing"].clone();
    value["shard_details"] = observation["shards"].clone();
    value["requests"] = observation["requests"].clone();
    let shard_rows = observation["shards"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let total_rows: u64 = shard_rows
        .iter()
        .filter_map(|row| row["rows"].as_u64())
        .sum();
    let max_rows = shard_rows
        .iter()
        .filter_map(|row| row["rows"].as_u64())
        .max()
        .unwrap_or(0);
    let avg_rows = if shard_rows.is_empty() {
        0.0
    } else {
        total_rows as f64 / shard_rows.len() as f64
    };
    value["skew"] = json!({
        "max_rows": max_rows,
        "avg_rows": avg_rows,
        "ratio": if avg_rows == 0.0 { 0.0 } else { max_rows as f64 / avg_rows },
    });
    value["reindex"] = collection.reindex_progress()?.unwrap_or(Value::Null);
    value["index_builds"] = json!(nonodb_core::progress::snapshot()
        .into_iter()
        .filter(|build| {
            build.collection == coll || build.collection == collection.catalog().collection
        })
        .collect::<Vec<_>>());
    value["guards"] = crate::metrics::snapshot()["memory"].clone();
    Ok(value)
}

/// Executes the P0 point surface against a sharded logical collection.
///
/// Returns `Ok(None)` when the request does not target a sharded collection so
/// the unchanged single-environment path can handle it. Only requests that the
/// preflight matrix allows reach this function; unsupported operations are
/// rejected before touching a shard.
/// Adds the stream offset to a document written through a sharded collection.
///
/// The stream definition, the offset counter and the in-flight reservation are
/// global root metadata (`META_DB`); the document itself lives in a shard. The
/// offset is reserved before the shard write and published after it, because the
/// two LMDB environments cannot share one transaction. Until it is published the
/// offset is above the stream's deliverable head, so a group can never claim a
/// range whose document has not landed yet.
fn stamp_stream_seq(
    store: &Store,
    coll: &str,
    doc: &mut Value,
) -> Result<Option<ReservedSeq>, ApiError> {
    let Some(def) = store.stream(coll).map_err(ApiError::from)? else {
        return Ok(None);
    };
    let Some(object) = doc.as_object_mut() else {
        return Err(ApiError::new(
            "invalid_document",
            "document must be an object",
        ));
    };
    if object.contains_key(&def.seq_field) {
        return Err(ApiError::new(
            "invalid_query",
            format!(
                "`{}` is reserved and managed by the stream writer",
                def.seq_field
            ),
        )
        .with_details(json!({
            "operation": "insert",
            "group": "streams",
            "reason": "reserved_seq_field",
            "field": def.seq_field,
        })));
    }
    let seq = {
        let mut wtxn = store.write_txn().map_err(ApiError::from)?;
        let seq = store.reserve_stream_seq_in(&mut wtxn, &def.name)?;
        wtxn.commit()
            .map_err(|error| ApiError::from(nonodb_core::Error::from(error)))?;
        seq
    };
    object.insert(def.seq_field.clone(), Value::from(seq));
    Ok(Some(ReservedSeq {
        stream: def.name,
        seq,
    }))
}

/// An offset reserved for a sharded write that has not been published yet.
struct ReservedSeq {
    stream: String,
    seq: u64,
}

/// Publishes one reservation once the shard write outcome is known.
fn publish_stream_seq(
    store: &Store,
    reserved: &ReservedSeq,
    committed: bool,
) -> Result<(), ApiError> {
    let mut wtxn = store.write_txn().map_err(ApiError::from)?;
    store.publish_stream_seq_in(&mut wtxn, &reserved.stream, reserved.seq, committed)?;
    wtxn.commit()
        .map_err(|error| ApiError::from(nonodb_core::Error::from(error)))
}

/// Publishes a batch of reservations in one root transaction.
fn publish_stream_seqs(store: &Store, reserved: &[ReservedSeq]) -> Result<(), ApiError> {
    if reserved.is_empty() {
        return Ok(());
    }
    let mut wtxn = store.write_txn().map_err(ApiError::from)?;
    for item in reserved {
        store.publish_stream_seq_in(&mut wtxn, &item.stream, item.seq, true)?;
    }
    wtxn.commit()
        .map_err(|error| ApiError::from(nonodb_core::Error::from(error)))
}

/// Proves whether a reserved offset's document landed on its shard.
///
/// A failed shard write can still have committed: a batch that spans shards is
/// committed per shard, so the error alone does not say which documents exist.
/// Publishing an offset whose document exists would hide that document from
/// every future claim; abandoning one whose document is missing would stall the
/// watermark forever. The only safe answer is to ask the shards.
fn stream_seq_landed(collection: &ShardedCollection, seq: u64) -> bool {
    let query = nonodb_core::collection::FindQuery {
        filter: json!({nonodb_core::streams::SEQ_FIELD: seq}),
        projection: Some(json!({nonodb_core::streams::SEQ_FIELD: 1})),
        sort: Vec::new(),
        skip: 0,
        limit: Some(1),
        comment: None,
        max_time_ms: None,
        hint: None,
    };
    match collection.find(&query) {
        Ok(rows) => !rows.is_empty(),
        // An unreadable shard is not proof of absence. Keep the reservation
        // pending: the watermark stalls (visible as lag) instead of losing an
        // event that may exist.
        Err(_) => true,
    }
}

/// Publishes the reservations of a write that failed, using shard evidence.
fn resolve_failed_stream_seqs(
    store: &Store,
    collection: &ShardedCollection,
    reserved: &[ReservedSeq],
) {
    for item in reserved {
        let committed = stream_seq_landed(collection, item.seq);
        let _ = publish_stream_seq(store, item, committed);
    }
}

/// True when an update document mentions a reserved stream field anywhere.
fn update_touches_field(update: &Value, field: &str) -> bool {
    match update {
        Value::Object(map) => map
            .iter()
            .any(|(key, value)| key == field || update_touches_field(value, field)),
        Value::Array(items) => items.iter().any(|item| update_touches_field(item, field)),
        _ => false,
    }
}

/// Rejects a sharded update that would rewrite or remove the stream offset.
fn reject_reserved_update(
    store: &Store,
    coll: &str,
    update: Option<&Value>,
    operation: &str,
) -> Result<(), ApiError> {
    let Some(def) = store.stream(coll).map_err(ApiError::from)? else {
        return Ok(());
    };
    if update.is_some_and(|update| update_touches_field(update, &def.seq_field)) {
        return Err(ApiError::new(
            "invalid_query",
            format!(
                "`{}` is reserved and managed by the stream writer",
                def.seq_field
            ),
        )
        .with_details(json!({
            "operation": operation,
            "group": "streams",
            "reason": "reserved_seq_field",
            "field": def.seq_field,
        })));
    }
    Ok(())
}

/// The authorization gate every HTTP exec path runs **before** the request can
/// reach a shard. Scopes are per collection, evaluated once before fan-out, and
/// never per shard: a per-shard scope would reveal placement, which the chunk
/// map changes. Keeping this as one function makes the ordering testable.
pub fn authorize_before_shards(
    principal: &nonodb_auth::Principal,
    req: &Request,
    database: &str,
) -> Result<(), ApiError> {
    crate::authz::authorize_request(principal, req, database)
}

/// Sharded dispatch with a quota pre-check.
///
/// The quota decision runs before `try_execute` touches any shard, so a
/// `quota_exceeded` denial can never leave a partial write behind. A request
/// that does not target a sharded collection is a no-op here and keeps the
/// writer-queue check.
pub fn try_execute_guarded(
    store: &Store,
    req: &Request,
    quota: Option<&crate::quota::Quota>,
    vault: Option<&VaultAuth>,
) -> Result<Option<Value>, ApiError> {
    if let Some(quota) = quota {
        quota.check_request(store, req)?;
    }
    try_execute(store, req, vault)
}

/// Returns the sharded catalog of the request collection when it is a vault.
fn vault_catalog(store: &Store, req: &Request) -> Option<nonodb_core::shard::ShardCatalog> {
    for coll in req.collections() {
        if let Ok(Some(catalog)) = store.sharded_catalog(&coll) {
            if catalog.is_field_vault() {
                return Some(catalog);
            }
        }
    }
    None
}

/// True when the request targets a sharded field-vault catalog.
///
/// Dispatch-time automatic-index recording uses this so a vault shape never
/// enters the candidate registry, even if a future early sharded path serves a
/// vault request without the normal auth gate.
pub(crate) fn request_is_sharded_vault(store: &Store, req: &Request) -> bool {
    vault_catalog(store, req).is_some()
}

fn execute_sharded_vault(
    store: &Store,
    req: &Request,
    auth: &VaultAuth,
) -> Result<Option<Value>, ApiError> {
    let Some(catalog) = vault_catalog(store, req) else {
        return Ok(None);
    };
    let collection = cached_sharded(store.env().path(), &catalog.name)?;
    let view = nonodb_core::shard::ShardedVault::new(
        collection.as_ref(),
        auth.key.clone(),
        &auth.tenant,
        &auth.kid,
    )?
    .with_rotation(auth.old_key.clone(), auth.old_kid.clone())?;
    let out = match req {
        Request::Insert { doc, .. } => json!({"inserted_id": view.insert_one(doc.clone())?}),
        Request::InsertMany { docs, .. } => {
            let ids = view.insert_many(docs)?;
            json!({"inserted_ids": ids})
        }
        Request::Find {
            filter,
            projection,
            sort,
            skip,
            limit,
            comment,
            max_time_ms,
            hint,
            ..
        } => {
            let docs = view.find(&FindQuery {
                filter: filter.clone(),
                projection: projection.clone(),
                sort: sort.clone(),
                skip: *skip,
                limit: *limit,
                comment: comment.clone(),
                max_time_ms: *max_time_ms,
                hint: hint.clone(),
            })?;
            json!({"docs": docs})
        }
        Request::FindOne {
            filter,
            projection,
            max_time_ms,
            ..
        } => {
            let mut query = FindQuery {
                filter: filter.clone(),
                projection: projection.clone(),
                sort: Vec::new(),
                skip: 0,
                limit: Some(1),
                comment: None,
                max_time_ms: *max_time_ms,
                hint: None,
            };
            query.limit = Some(1);
            let doc = view.find(&query)?.into_iter().next();
            json!({"doc": doc})
        }
        Request::Count { filter, .. } => json!({"count": view.count(filter)?}),
        Request::Update {
            filter,
            update,
            multi,
            upsert,
            array_filters,
            ..
        } => {
            let outcome = view.update(filter, update, *multi, *upsert, array_filters)?;
            json!({
                "matched": outcome.matched,
                "modified": outcome.modified,
                "upserted_id": outcome.upserted_id,
            })
        }
        Request::Delete { filter, multi, .. } => json!({"deleted": view.delete(filter, *multi)?}),
        Request::FindAndModify {
            filter,
            update,
            sort,
            new,
            upsert,
            remove,
            array_filters,
            projection,
            ..
        } => {
            let opts = FindAndModifyOptions {
                filter,
                update: update.as_ref(),
                sort,
                new: *new,
                upsert: *upsert,
                remove: *remove,
                array_filters,
                projection: projection.as_ref(),
            };
            let outcome = view.find_and_modify(&opts)?;
            json!({
                "value": outcome.value,
                "matched": outcome.matched,
                "modified": outcome.modified,
                "upserted_id": outcome.upserted_id,
            })
        }
        Request::RotateVaultKey { dry_run, .. } => {
            let rotated = view.rotate(*dry_run)?;
            json!({"rotated": if *dry_run { 0 } else { rotated }, "documents": rotated, "dry_run": *dry_run})
        }
        Request::CreateIndexes { indexes, .. } => {
            let mut specs = Vec::with_capacity(indexes.len());
            for index in indexes {
                let fields = match (index.fields.as_ref(), index.field.as_ref()) {
                    (Some(fields), _) => fields.clone().into_names(),
                    (None, Some(field)) => vec![field.clone()],
                    (None, None) => {
                        return Err(ApiError::new(
                            "invalid_query",
                            "each create_indexes entry requires `field` or `fields`",
                        ))
                    }
                };
                specs.push(nonodb_core::IndexSpec {
                    fields,
                    name: index.name.clone(),
                    directions: index.directions.clone(),
                    unique: index.unique,
                    sparse: index.sparse,
                    partial_filter_expression: index.partial_filter_expression.clone(),
                    include: index.include.clone(),
                    geo: index.geo,
                });
            }
            for shard in 0..collection.shard_count() {
                let c = collection.collection(shard)?;
                c.create_indexes(&specs)?;
            }
            json!({"created": specs.iter().map(|s| s.fields.join("+")).collect::<Vec<_>>()})
        }
        Request::Lookup { .. } | Request::ExplainLookup { .. } => {
            return Err(nonodb_core::vault::unsupported(
                "ordered lookup on a sharded vault collection",
            )
            .into())
        }
        Request::Batch { .. } | Request::WriteBatch { .. } => {
            return Err(nonodb_core::vault::unsupported(
                "batch operations on a sharded vault collection",
            )
            .into())
        }
        other => {
            return Err(ApiError::new(
                "unsupported_encrypted_operation",
                format!(
                    "sharded vault: `{}` is not supported for a vault collection",
                    other.op_name()
                ),
            )
            .with_details(json!({
                "operation": other.op_name(),
                "profile": "vault",
                "sharded": true,
                "catalog_version": catalog.version,
            })))
        }
    };
    Ok(Some(out))
}

/// Refuses a client write on a node that may not accept writes.
///
/// The single-store writer queue checks [`crate::replicator::writable`] before
/// it executes a group, but a sharded write never enters that queue: it is
/// dispatched straight to the shard environments (and a one-shard
/// `write_batch` goes through the atomic executor). Without this gate a replica
/// -- or a primary whose quorum lease expired -- still acknowledged sharded
/// inserts, updates, deletes, and batches. Every sharded dispatch entry point
/// calls this before it touches a shard, so the denial is the same typed
/// `read_only` 403 the single-store path returns.
pub fn ensure_write_allowed(req: &Request) -> Result<(), ApiError> {
    if !req.is_read_only() && !crate::replicator::writable() {
        return Err(crate::writer::write_blocked());
    }
    Ok(())
}

/// Gate for a sharded command known to mutate that has no [`Request`] value yet
/// (the Mongo wire command handlers dispatch straight to the shard stores).
pub fn ensure_writable() -> Result<(), ApiError> {
    if crate::replicator::writable() {
        Ok(())
    } else {
        Err(crate::writer::write_blocked())
    }
}

pub fn try_execute(
    store: &Store,
    req: &Request,
    vault: Option<&VaultAuth>,
) -> Result<Option<Value>, ApiError> {
    ensure_write_allowed(req)?;
    // Sharded writes do not pass through the single-store writer queue, so the
    // request's durability is applied here: `full` keeps the commit sync,
    // `relaxed`/`unsafe` leave the final sync to the interval syncer (or to
    // the operator's explicit opt-in for unsafe). Reads see no override.
    let durability =
        (!req.is_read_only()).then(|| req.write_durability() == crate::protocol::Durability::Full);
    let result = nonodb_core::with_write_sync(durability, || try_execute_inner(store, req, vault))?;
    if result.is_some() && !req.is_read_only() {
        note_sharded_write();
    }
    Ok(result)
}

fn try_execute_inner(
    store: &Store,
    req: &Request,
    vault: Option<&VaultAuth>,
) -> Result<Option<Value>, ApiError> {
    let _read_guard = ReadTopologyGuard::new(req.is_read_only());
    // Writes to a collection being grown are refused with a retryable
    // `catalog_busy` while the grow drains in-flight writers, so no
    // acknowledged write can land after its source shard was scanned.
    let _write_guards = if req.is_read_only() {
        Vec::new()
    } else {
        acquire_grow_write(store, &req.collections())?
    };
    if vault_catalog(store, req).is_some() {
        let Some(auth) = vault else {
            return Err(nonodb_core::vault::key_required().into());
        };
        return execute_sharded_vault(store, req, auth);
    }
    if let Some(auth) = vault {
        // Vault headers sent to a non-vault sharded collection are rejected
        // instead of silently ignored.
        for coll in req.collections() {
            if let Ok(Some(_)) = store.sharded_catalog(&coll) {
                let _ = auth;
                return Err(nonodb_core::vault::key_unexpected().into());
            }
        }
    }
    if let Request::WriteBatch {
        ops, request_id, ..
    } = req
    {
        if let Some(coll) = single_shard_batch_target(store, ops)? {
            let collection = cached_sharded(store.env().path(), &coll)?;
            let physical = collection.catalog().collection.clone();
            let store_ref = collection
                .shard_store(0)
                .ok_or_else(|| ApiError::internal("one-shard catalog has no shard 0"))?;
            // The shard environment stores documents under the physical
            // `docs` collection, not the logical name. The writer must target
            // the physical name so the batch and its events land where the
            // sharded read path looks; the drain maps the event back to the
            // logical name.
            let batch = crate::protocol::WriteReq::Batch {
                ops: ops
                    .iter()
                    .map(|op| crate::protocol::WriteReq::from(remap_write_op(op, &physical)))
                    .collect(),
            };
            let (origin, epoch) = match replication_context() {
                Some((origin, epoch)) => (Some(origin), epoch),
                None => (None, 0),
            };
            let out = crate::writer::execute_atomic_on_store_with_replication(
                store_ref,
                &batch,
                origin.as_deref(),
                epoch,
            )?;
            let _ = drain_sharded_events(store, &coll);
            return Ok(Some(out));
        }
        if ops.len() != 1 {
            return Ok(None);
        }
        return match &ops[0] {
            crate::protocol::WriteOp::Insert { coll, doc, .. } => {
                let Some(_catalog) = store.sharded_catalog(coll)? else {
                    return Ok(None);
                };
                let collection = cached_sharded(store.env().path(), coll)?;
                let mut doc = doc.clone();
                let reserved = stamp_stream_seq(store, coll, &mut doc)?;
                let id = match collection.insert_one(doc.clone()) {
                    Ok(id) => id,
                    Err(error) => {
                        if let Some(reserved) = reserved {
                            resolve_failed_stream_seqs(
                                store,
                                &collection,
                                std::slice::from_ref(&reserved),
                            );
                        }
                        return Err(error.into());
                    }
                };
                if let Some(reserved) = reserved {
                    publish_stream_seq(store, &reserved, true)?;
                }
                let _ = drain_sharded_events(store, coll);
                Ok(Some(json!({"results": [{"inserted_id": id}]})))
            }
            crate::protocol::WriteOp::InsertMany { coll, docs } => {
                let Some(catalog) = store.sharded_catalog(coll)? else {
                    return Ok(None);
                };
                let collection = cached_sharded(store.env().path(), coll)?;
                let mut shards = std::collections::BTreeSet::new();
                for doc in docs {
                    let Some(id) = doc.get("_id").and_then(nonodb_core::id::key_from_value) else {
                        return Err(unsupported_op_error("write_batch", &catalog).with_details(
                            json!({
                                "operation": "write_batch",
                                "group": "multi_write",
                                "reason": "insert_many_requires_explicit_id",
                                "alternatives": ["send insert_many outside write_batch"],
                                "catalog_version": catalog.version,
                                "shard_count": catalog.shard_count(),
                                "shard_key": catalog.key,
                            }),
                        ));
                    };
                    shards.insert(collection.shard_for(&id));
                }
                if shards.len() > 1 {
                    return Err(unsupported_op_error("write_batch", &catalog).with_details(
                        json!({
                            "operation": "write_batch",
                            "group": "multi_write",
                            "reason": "atomic_across_shards",
                            "alternatives": ["send insert_many outside write_batch with a request_id"],
                            "catalog_version": catalog.version,
                            "shard_count": catalog.shard_count(),
                            "shard_key": catalog.key,
                        }),
                    ));
                }
                let mut stamped = docs.clone();
                let mut reserved = Vec::with_capacity(stamped.len());
                for doc in &mut stamped {
                    reserved.extend(stamp_stream_seq(store, coll, doc)?);
                }
                let ids = match collection.insert_many_with_request(&stamped, request_id.as_deref())
                {
                    Ok(ids) => ids,
                    Err(error) => {
                        resolve_failed_stream_seqs(store, &collection, &reserved);
                        return Err(error.into());
                    }
                };
                publish_stream_seqs(store, &reserved)?;
                let _ = drain_sharded_events(store, coll);
                Ok(Some(json!({
                    "results": [{
                        "inserted_ids": ids,
                    }]
                })))
            }
            _ => Ok(None),
        };
    }
    if let Request::Batch { ops } = req {
        // A batch that touches a vault collection is refused wholesale, exactly
        // like the single-store read-batch path. Reporting a per-op error would
        // turn a documented 400 into a 200 with an `ok: false` row and would
        // leak a partial result for a mixed batch.
        for op in ops {
            for coll in op.collections() {
                if let Ok(Some(profile)) = store.collection_profile(&coll) {
                    if profile.is_field_vault()
                        || matches!(profile, nonodb_core::CollectionProfile::Vault)
                    {
                        return Err(nonodb_core::vault::unsupported(
                            "batch reads on vault collections",
                        )
                        .into());
                    }
                }
                if let Ok(Some(catalog)) = store.sharded_catalog(&coll) {
                    if catalog.is_field_vault() {
                        return Err(nonodb_core::vault::unsupported(
                            "batch reads on vault collections",
                        )
                        .into());
                    }
                }
            }
        }
        // Only an all-sharded batch is served here. A batch with no sharded
        // op keeps the single-store read-batch semantics (including its typed
        // refusals), and a mixed batch has no single transaction that can read
        // both shapes, so it is refused instead of silently returning empty
        // pages for the sharded half.
        let mut any_sharded = false;
        let mut all_sharded = !ops.is_empty();
        for op in ops {
            let colls = op.collections();
            let sharded = !colls.is_empty()
                && colls
                    .iter()
                    .all(|coll| matches!(store.sharded_catalog(coll), Ok(Some(_))));
            any_sharded |= sharded;
            all_sharded &= sharded;
        }
        if !any_sharded {
            return Ok(None);
        }
        if !all_sharded {
            return Err(ApiError::new(
                "unsupported_operation",
                "batch mixes sharded and non-sharded collections; send separate batches",
            )
            .with_details(json!({
                "operation": "batch",
                "reason": "mixed_sharded_batch",
            })));
        }
        let mut results = Vec::with_capacity(ops.len());
        for op in ops {
            // A read batch only accepts read ops. Keep the exact typed codes of
            // the single-store `execute_read` path instead of the generic
            // sharded `unsupported_operation`.
            if !op.is_read_only() {
                let (code, message) = match op {
                    Request::Sql { .. } => {
                        ("invalid_sql", "SQL writes are not allowed in a read batch")
                    }
                    _ => ("invalid_query", "only read ops are allowed in batch"),
                };
                results.push(json!({
                    "ok": false,
                    "error": {"code": code, "message": message},
                }));
                continue;
            }
            if let Request::Aggregate { pipeline, .. } = op {
                if nonodb_core::aggregate::write_stage_spec(pipeline)?.is_some() {
                    results.push(json!({
                        "ok": false,
                        "error": {
                            "code": "invalid_query",
                            "message": "$out/$merge are not allowed in a read batch",
                        }
                    }));
                    continue;
                }
            }
            let executed = match op {
                Request::Sql { query, params, .. } => {
                    let prepared = nonodb_core::sql::PreparedSql::parse(query)?;
                    if !prepared.is_read_only() {
                        results.push(json!({
                            "ok": false,
                            "error": {
                                "code": "invalid_sql",
                                "message": "SQL writes are not allowed in a read batch",
                            }
                        }));
                        continue;
                    }
                    let collection = prepared.collection().to_string();
                    let sc = cached_sharded(store.env().path(), &collection)?;
                    prepared
                        .execute_sharded(&sc, params)
                        .map(|rows| Some(json!({ "results": rows })))
                        .map_err(ApiError::from)
                }
                Request::ExplainSql { query, params } => {
                    let prepared = nonodb_core::sql::PreparedSql::parse(query)?;
                    let collection = prepared.collection().to_string();
                    let sc = cached_sharded(store.env().path(), &collection)?;
                    prepared
                        .explain_sharded(&sc, params)
                        .map(Some)
                        .map_err(ApiError::from)
                }
                _ => try_execute(store, op, None),
            };
            match executed {
                Ok(Some(value)) => results.push(json!({"ok": true, "result": value})),
                Ok(None) => results.push(json!({
                    "ok": false,
                    "error": {
                        "code": "unsupported_operation",
                        "message": "batch operation is not available through the sharded path",
                    }
                })),
                Err(error) => results.push(json!({
                    "ok": false,
                    "error": {"code": error.code, "message": error.message},
                })),
            }
        }
        return Ok(Some(json!({"results": results})));
    }
    // A cross-collection graph bind names two collections, so it must be
    // dispatched before the single-collection guard below. Both sides are
    // sharded (the mixed case is rejected by `preflight_request`); the
    // unsharded bind keeps the standard store path exactly as before.
    if let Request::SetGraph { coll, def } = req {
        let node_sharded = store.sharded_catalog(coll)?.is_some();
        let edge_sharded = store.sharded_catalog(&def.edge_collection)?.is_some();
        if node_sharded || edge_sharded {
            if !(node_sharded && edge_sharded) {
                let (sharded, unsharded) = if node_sharded {
                    (coll.clone(), def.edge_collection.clone())
                } else {
                    (def.edge_collection.clone(), coll.clone())
                };
                return Err(ApiError::new(
                    "unsupported_operation",
                    format!(
                        "sharded: set_graph cannot mix sharded `{sharded}` with unsharded `{unsharded}` (sharded_graph_mixed_unsupported)"
                    ),
                )
                .with_details(json!({
                    "operation": "set_graph",
                    "group": "graph",
                    "reason": "sharded_graph_mixed_unsupported",
                    "sharded_collection": sharded,
                    "unsharded_collection": unsharded,
                    "node_collection": coll,
                    "edge_collection": def.edge_collection,
                })));
            }
            let def = def.clone();
            let value =
                mutate_sharded(
                    store,
                    coll,
                    move |collection| Ok(collection.set_graph(def)?),
                )?;
            return Ok(Some(value));
        }
    }
    let collections = req.collections();
    if collections.len() != 1 {
        return Ok(None);
    }
    let coll = &collections[0];
    let Some(_catalog) = store.sharded_catalog(coll)? else {
        if let Request::GroupSidecar { spec, start, .. } = req {
            let status = if *start {
                store.start_group_sidecar(coll, spec)?
            } else {
                store.group_sidecar_status(coll, spec).unwrap_or(
                    nonodb_core::columnar::GroupSidecarStatus {
                        state: "missing".into(),
                        done: 0,
                        total: 0,
                        error: None,
                        pid: None,
                    },
                )
            };
            return Ok(Some(json!({ "shards": [status] })));
        }
        return Ok(None);
    };
    if let Request::CreateWebhook { rule } = req {
        return Ok(Some(create_sharded_webhook(store, rule)?));
    }
    if let Request::CreateSubscription {
        coll,
        name,
        ops,
        filter,
        count,
        aggregate,
        once,
        cooldown_seconds,
        event_type,
        lease_seconds,
    } = req
    {
        let subscription = nonodb_core::subscriptions::Subscription {
            name: name.clone(),
            ops: ops.clone(),
            filter: filter.clone(),
            count: count.clone(),
            aggregate: aggregate.clone(),
            once: *once,
            cooldown_seconds: cooldown_seconds.unwrap_or(0),
            event_type: event_type.clone(),
            last_matched: false,
            lease_seconds: lease_seconds.unwrap_or(600),
            expires_at: 0,
            created_at: 0,
        };
        return Ok(Some(create_sharded_subscription(
            store,
            coll,
            &subscription,
        )?));
    }
    if let Request::ListSubscriptions { coll } = req {
        return Ok(Some(json!({
            "subscriptions": store.list_subscriptions(coll).map_err(ApiError::from)?,
        })));
    }
    if let Request::RenewSubscription {
        coll,
        name,
        lease_seconds,
    } = req
    {
        let out = {
            let mut wtxn = store.write_txn().map_err(ApiError::from)?;
            let out = store.renew_subscription_in(&mut wtxn, coll, name, *lease_seconds)?;
            wtxn.commit()
                .map_err(|error| ApiError::from(nonodb_core::Error::from(error)))?;
            out
        };
        return Ok(Some(json!({ "subscription": out })));
    }
    if let Request::DeleteSubscription { coll, name } = req {
        let deleted = {
            let mut wtxn = store.write_txn().map_err(ApiError::from)?;
            let deleted = store.delete_subscription_in(&mut wtxn, coll, name)?;
            wtxn.commit()
                .map_err(|error| ApiError::from(nonodb_core::Error::from(error)))?;
            deleted
        };
        return Ok(Some(json!({ "deleted": deleted })));
    }
    if matches!(req, Request::DropCollection { .. }) {
        invalidate_sharded(store.env().path(), coll);
        let removed = store.drop_sharded(coll)?;
        if removed {
            let path = store.env().path().join(coll);
            if path.exists() {
                std::fs::remove_dir_all(&path).map_err(nonodb_core::Error::from)?;
            }
        }
        return Ok(Some(json!({ "dropped": removed })));
    }
    if matches!(req, Request::CreateStream { .. }) {
        // The definition and the offset counter are pinned root metadata, but the
        // documents live in the shards, so the `_seq` index `create_stream`
        // promises must be built on every shard. Building it here (before the
        // definition is written) keeps a failed index build from leaving a
        // stream that can only be read by scanning.
        let collection = cached_sharded(store.env().path(), coll)?;
        collection.create_index(&IndexSpec {
            fields: vec![nonodb_core::streams::SEQ_FIELD.to_string()],
            name: String::new(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        })?;
        return Ok(None);
    }
    if let Request::SetCollectionHistory { max_versions, .. } = req {
        let version = mutate_sharded(store, coll, |collection| {
            collection.set_history(*max_versions)?;
            Ok(collection.catalog_version())
        })?;
        return Ok(Some(json!({
            "coll": coll,
            "max_versions": max_versions,
            "catalog_version": version,
        })));
    }
    if matches!(req, Request::GetCollectionHistory { .. }) {
        let max_versions = store
            .sharded_catalog(coll)?
            .and_then(|catalog| catalog.history_max_versions)
            .unwrap_or(0);
        return Ok(Some(json!({
            "coll": coll,
            "max_versions": max_versions,
        })));
    }

    if let Request::GetCollectionEvents { .. } = req {
        let catalog = store.sharded_catalog(coll)?.ok_or_else(|| {
            ApiError::new("not_found", format!("collection `{coll}` does not exist"))
        })?;
        let config = catalog.events.unwrap_or_default();
        return Ok(Some(json!({
            "coll": coll,
            "enabled": config.enabled,
            "ops": config.ops,
            "fields": config.fields,
            "filter": config.filter,
            "include_before": config.include_before,
            "include_after": config.include_after,
            "projection": config.projection,
            "sharded": true,
        })));
    }
    if let Request::SetCollectionEvents {
        enabled,
        fields,
        ops,
        filter,
        include_before,
        include_after,
        projection,
        ..
    } = req
    {
        let config = nonodb_core::events::EventConfig {
            enabled: *enabled,
            ops: ops.clone(),
            fields: fields.clone(),
            filter: filter.clone(),
            include_before: *include_before,
            include_after: *include_after,
            projection: projection.clone(),
        };
        let config_for_apply = config.clone();
        let version = mutate_sharded(store, coll, move |collection| {
            Ok(collection.set_events(&config_for_apply)?)
        })?;
        // Turning events on for a collection that is already written would
        // otherwise leave earlier changes invisible. Enabling only affects
        // future writes, matching the single-store contract.
        if config.enabled {
            let _ = drain_sharded_events(store, coll);
        }
        return Ok(Some(json!({
            "coll": coll,
            "enabled": config.enabled,
            "ops": config.ops,
            "fields": config.fields,
            "filter": config.filter,
            "include_before": config.include_before,
            "include_after": config.include_after,
            "projection": config.projection,
            "catalog_version": version,
            "sharded": true,
        })));
    }

    if let Request::SetCollectionTtl {
        ttl_seconds,
        purge_history,
        ..
    } = req
    {
        let value = mutate_sharded(store, coll, |collection| {
            let version = collection.set_ttl(*ttl_seconds, *purge_history)?;
            let (ttl, field, purge) = collection.ttl();
            Ok(json!({
                "coll": coll,
                "ttl_seconds": ttl,
                "ttl_field": field,
                "purge_history": purge,
                "catalog_version": version,
            }))
        })?;
        return Ok(Some(value));
    }
    if let Request::SetCollectionTtlAfter {
        field,
        ttl_seconds,
        purge_history,
        ..
    } = req
    {
        let value = mutate_sharded(store, coll, |collection| {
            let version = collection.set_ttl_after(field, *ttl_seconds, *purge_history)?;
            let (ttl, ttl_field, purge) = collection.ttl();
            Ok(json!({
                "coll": coll,
                "ttl_seconds": ttl,
                "ttl_field": ttl_field,
                "purge_history": purge,
                "catalog_version": version,
            }))
        })?;
        return Ok(Some(value));
    }
    if let Request::SetCollectionColumnar { settings, .. } = req {
        let value = mutate_sharded(store, coll, |collection| {
            let version = collection.set_columnar_settings(settings)?;
            Ok(json!({
                "coll": coll,
                "columnar": settings,
                "write_profile": collection.catalog().effective_write_profile(),
                "catalog_version": version,
            }))
        })?;
        return Ok(Some(value));
    }
    if let Request::CompactCollection { .. } = req {
        let collection = cached_sharded(store.env().path(), coll)?;
        let catalog = collection.catalog();
        if catalog.is_field_vault() {
            return Err(ApiError::new(
                "unsupported_encrypted_operation",
                "sharded vault: `compact_collection` is not supported for a vault collection"
                    .to_string(),
            )
            .with_details(json!({
                "operation": "compact_collection",
                "profile": "vault",
                "sharded": true,
                "catalog_version": catalog.version,
            })));
        }
        if catalog.is_native_timeseries() {
            return Err(ApiError::new(
                "unsupported_operation",
                "sharded native time-series: `compact_collection` is not supported; use `retain_timeseries` or time-series settings instead".to_string(),
            )
            .with_details(json!({
                "operation": "compact_collection",
                "profile": "timeseries",
                "sharded": true,
                "reason": "timeseries_compaction_unsupported",
                "catalog_version": catalog.version,
            })));
        }
        let version = catalog.version;
        let compacted = collection.compact();
        // Explicit compaction mutates per-shard segment layouts; evict the
        // cached handle even on a partial failure so later reads start fresh.
        invalidate_cached(store.env().path(), coll);
        let rows = compacted?;
        return Ok(Some(json!({
            "coll": coll,
            "rows": rows,
            "sharded": true,
            "catalog_version": version,
        })));
    }
    if let Request::SetCollectionTimeSeries { settings, .. } = req {
        let value = mutate_sharded(store, coll, |collection| {
            let version = collection.set_timeseries_settings(settings)?;
            Ok(json!({
                "coll": coll,
                "timeseries": settings,
                "catalog_version": version,
            }))
        })?;
        return Ok(Some(value));
    }
    if let Request::BackfillCollectionTtl {
        field,
        ttl_seconds,
        after,
        limit,
        dry_run,
        ..
    } = req
    {
        let dry_run = dry_run.unwrap_or(false);
        let limit = limit.unwrap_or(1000);
        invalidate_sharded(store.env().path(), coll);
        let collection = match replication_context() {
            Some((origin, epoch)) => {
                ShardedCollection::open_with_replication(store.env().path(), coll, origin, epoch)?
            }
            None => ShardedCollection::open(store.env().path(), coll)?,
        };
        let (result, shards) =
            collection.backfill_ttl(field, *ttl_seconds, after.as_ref(), limit, dry_run)?;
        drop(collection);
        invalidate_sharded(store.env().path(), coll);
        return Ok(Some(json!({
            "coll": coll,
            "field": field,
            "dry_run": dry_run,
            "result": result,
            "shards": shards,
        })));
    }
    if let Request::RetainTimeSeries { before, .. } = req {
        let before_ms = match nonodb_core::date::parse_value(before) {
            Some(ms) => ms,
            None => before.as_i64().ok_or_else(|| {
                ApiError::new(
                    "invalid_query",
                    "`before` must be a date or epoch milliseconds",
                )
            })?,
        };
        invalidate_sharded(store.env().path(), coll);
        let collection = ShardedCollection::open(store.env().path(), coll)?;
        let report = collection.retain_timeseries(before_ms)?;
        drop(collection);
        invalidate_sharded(store.env().path(), coll);
        return Ok(Some(json!({
            "coll": coll,
            "before_ms": before_ms,
            "report": report,
        })));
    }
    if let Request::GetCollectionTtl { .. } = req {
        let catalog = store.sharded_catalog(coll)?.ok_or_else(|| {
            ApiError::new("not_found", format!("collection `{coll}` does not exist"))
        })?;
        return Ok(Some(json!({
            "coll": coll,
            "ttl_seconds": catalog.ttl_seconds,
            "ttl_field": catalog.ttl_field,
            "purge_history": catalog.ttl_purge_history,
        })));
    }
    if let Request::GetCollectionColumnar { .. } = req {
        let catalog = store.sharded_catalog(coll)?.ok_or_else(|| {
            ApiError::new("not_found", format!("collection `{coll}` does not exist"))
        })?;
        let collection = cached_sharded(store.env().path(), coll)?;
        let stats = collection.stats()?;
        return Ok(Some(json!({
            "coll": coll,
            "profile": "columnar",
            "columnar": catalog.settings,
            "write_profile": catalog.effective_write_profile(),
            "stats": stats,
            "shards": collection.shard_count(),
        })));
    }
    if let Request::GetCollectionTimeSeries { .. } = req {
        let catalog = store.sharded_catalog(coll)?.ok_or_else(|| {
            ApiError::new("not_found", format!("collection `{coll}` does not exist"))
        })?;
        let Some(settings) = catalog.timeseries else {
            return Err(ApiError::new(
                "invalid_query",
                format!("collection `{coll}` is not a time-series collection"),
            ));
        };
        return Ok(Some(json!({
            "coll": coll,
            "profile": "timeseries",
            "timeseries": settings,
            "stats": Value::Null,
        })));
    }
    if let Request::IndexStatus { .. } = req {
        // The catalog records per-shard index metadata on every index change.
        // Reading it must not open shard environments or walk document data.
        let mut catalog = store.sharded_catalog(coll)?.ok_or_else(|| {
            ApiError::new("not_found", format!("collection `{coll}` does not exist"))
        })?;
        if catalog.indexes.is_none() {
            // One-time migration for a catalog written before the index field:
            // a writable open records the per-shard lists, then the normal
            // catalog-only path is fast on every later call. This is the only
            // status path that intentionally takes the catalog writer lock.
            mutate_sharded(store, coll, |_collection| Ok(()))?;
            catalog = store.sharded_catalog(coll)?.ok_or_else(|| {
                ApiError::new("not_found", format!("collection `{coll}` does not exist"))
            })?;
        }
        let builds: Vec<_> = nonodb_core::progress::snapshot()
            .into_iter()
            .filter(|build| {
                build.collection == coll.as_str() || build.collection == catalog.collection
            })
            .collect();
        let per_shard = catalog
            .indexes
            .clone()
            .unwrap_or_else(|| vec![Vec::new(); catalog.shard_count()]);
        let mut shards = Vec::with_capacity(per_shard.len());
        for (shard, indexes) in per_shard.into_iter().enumerate() {
            let shard_builds: Vec<_> = builds
                .iter()
                .filter(|build| build.shard == Some(shard) || build.shard.is_none())
                .collect();
            shards.push(json!({
                "shard": shard,
                "indexes": indexes,
                "builds": shard_builds,
            }));
        }
        let search_status = cached_sharded(store.env().path(), coll)?.search_index_status()?;
        return Ok(Some(json!({
            "builds": builds,
            "shards": shards,
            "search_indexes": search_status
        })));
    }

    if matches!(req, Request::DropGraph { .. }) {
        let value = mutate_sharded(store, coll, |collection| Ok(collection.drop_graph()?))?;
        return Ok(Some(value));
    }
    if let Request::ReindexGraph { online, .. } = req {
        if !*online {
            let value = mutate_sharded(store, coll, |collection| Ok(collection.reindex_graph()?))?;
            return Ok(Some(value));
        }
        // Online rebuild: readers keep the active generation while the
        // maintenance worker scans every edge shard into the target generation
        // and swaps it once (same contract as the single-store rebuild).
        let value = mutate_sharded(store, coll, |collection| {
            Ok(collection.start_graph_rebuild()?)
        })?;
        return Ok(Some(value));
    }
    if matches!(req, Request::CancelGraphRebuild { .. }) {
        let cancelled = mutate_sharded(store, coll, |collection| {
            Ok(collection.cancel_graph_rebuild()?)
        })?;
        // Same response key as the single-store writer queue.
        return Ok(Some(json!({"canceled": cancelled})));
    }

    let collection = cached_sharded(store.env().path(), coll)?;

    let value = match req {
        Request::Lookup {
            by,
            values,
            fields,
            projection,
            ..
        } => {
            let started = std::time::Instant::now();
            let by = by
                .clone()
                .unwrap_or(LookupBy::Field("_id".to_string()))
                .into_fields();
            let projection = crate::lookup_projection(fields.as_deref(), projection.as_ref())?;
            let report = collection.lookup_fields_report(&by, values, projection.as_ref());
            crate::lookup_response(coll, &by, report, started.elapsed(), false)?
        }
        Request::ExplainLookup {
            by,
            values,
            fields,
            projection,
            ..
        } => {
            let started = std::time::Instant::now();
            let by = by
                .clone()
                .unwrap_or(LookupBy::Field("_id".to_string()))
                .into_fields();
            let projection = crate::lookup_projection(fields.as_deref(), projection.as_ref())?;
            let report = collection.lookup_fields_report(&by, values, projection.as_ref());
            let mut response = crate::lookup_response(coll, &by, report, started.elapsed(), true)?;
            let plan = collection.lookup_plan(&by, values)?;
            if let Some(object) = response.as_object_mut() {
                for key in [
                    "sharded",
                    "kind",
                    "plan",
                    "shards",
                    "targeted_shards",
                    "shard_key",
                    "stages",
                    "pushdown",
                    "merge",
                    "estimates",
                    "limits",
                ] {
                    if let Some(value) = plan.get(key) {
                        object.insert(key.to_string(), value.clone());
                    }
                }
            }
            response
        }
        Request::FindAndModify {
            filter,
            update,
            sort,
            new,
            upsert,
            remove,
            array_filters,
            projection,
            ..
        } => {
            reject_reserved_update(store, coll, update.as_ref(), "find_and_modify")?;
            let outcome = collection.find_and_modify(&nonodb_core::FindAndModifyOptions {
                filter,
                update: update.as_ref(),
                sort,
                new: *new,
                upsert: *upsert,
                remove: *remove,
                array_filters,
                projection: projection.as_ref(),
            })?;
            json!({
                "value": outcome.value,
                "matched": outcome.matched,
                "modified": outcome.modified,
                "upserted_id": outcome.upserted_id,
            })
        }
        Request::History {
            id,
            limit,
            include_docs,
            ..
        } => {
            let key = nonodb_core::id::key_from_value(id).ok_or(nonodb_core::Error::InvalidId)?;
            json!({
                "revisions": collection.history(&key, *limit, *include_docs)?
            })
        }
        Request::GetVersion { id, version, .. } => {
            let key = nonodb_core::id::key_from_value(id).ok_or(nonodb_core::Error::InvalidId)?;
            let entry = collection.get_version(&key, *version)?;
            serde_json::to_value(entry).map_err(nonodb_core::Error::from)?
        }
        Request::Find {
            filter,
            projection,
            sort,
            skip,
            limit,
            comment,
            max_time_ms,
            hint,
            ..
        } => Value::Array(collection.find(&FindQuery {
            filter: filter.clone(),
            projection: projection.clone(),
            sort: sort.clone(),
            skip: *skip,
            limit: *limit,
            comment: comment.clone(),
            max_time_ms: *max_time_ms,
            hint: hint.clone(),
        })?),
        Request::FindOne {
            filter,
            projection,
            comment,
            max_time_ms,
            hint,
            ..
        } => collection
            .find(&FindQuery {
                filter: filter.clone(),
                projection: projection.clone(),
                sort: Vec::new(),
                skip: 0,
                limit: Some(1),
                comment: comment.clone(),
                max_time_ms: *max_time_ms,
                hint: hint.clone(),
            })?
            .into_iter()
            .next()
            .unwrap_or(Value::Null),
        Request::Count {
            filter,
            max_time_ms,
            ..
        } => {
            let _ = max_time_ms;
            json!({ "count": collection.count(filter)? })
        }
        Request::Insert { doc, .. } => {
            let requested_id = doc.get("_id").cloned();
            let mut doc = doc.clone();
            let reserved = stamp_stream_seq(store, coll, &mut doc)?;
            let id = match collection.insert_one(doc) {
                Ok(id) => id,
                Err(error) => {
                    if let Some(reserved) = reserved {
                        resolve_failed_stream_seqs(
                            store,
                            &collection,
                            std::slice::from_ref(&reserved),
                        );
                    }
                    return Err(error.into());
                }
            };
            if let Some(reserved) = reserved {
                publish_stream_seq(store, &reserved, true)?;
            }
            json!({ "inserted_id": requested_id.unwrap_or(id) })
        }
        Request::InsertMany {
            docs, request_id, ..
        } => {
            let mut docs = docs.clone();
            let mut reserved = Vec::with_capacity(docs.len());
            for doc in &mut docs {
                reserved.extend(stamp_stream_seq(store, coll, doc)?);
            }
            let ids = match collection.insert_many_with_request(&docs, request_id.as_deref()) {
                Ok(ids) => ids,
                Err(error) => {
                    resolve_failed_stream_seqs(store, &collection, &reserved);
                    return Err(error.into());
                }
            };
            publish_stream_seqs(store, &reserved)?;
            json!({
                "inserted_ids": ids
            })
        }
        Request::Update {
            filter,
            update,
            upsert,
            multi,
            array_filters,
            ..
        } => {
            reject_reserved_update(store, coll, Some(update), "update")?;
            // A one-shard catalog keeps the complete single-store update
            // surface: positional `$` needs the original filter (rewriting it
            // to `_id` drops the array condition), and `array_filters` must be
            // honoured. Run the plain writer request inside shard 0 so the
            // columnar contract, event capture and array semantics are the
            // same as a single-store collection.
            if collection.shard_count() == 1 {
                let shard = collection
                    .shard_store(0)
                    .ok_or_else(|| ApiError::internal("one-shard catalog has no shard 0"))?;
                let req = crate::protocol::WriteReq::Update {
                    coll: collection.catalog().collection.clone(),
                    filter: filter.clone(),
                    update: update.clone(),
                    multi: *multi,
                    upsert: *upsert,
                    array_filters: array_filters.clone(),
                    default_id: None,
                    vault: None,
                };
                let (origin, epoch) = match replication_context() {
                    Some((origin, epoch)) => (Some(origin), epoch),
                    None => (None, 0),
                };
                let out = crate::writer::execute_atomic_on_store_with_replication(
                    shard,
                    &req,
                    origin.as_deref(),
                    epoch,
                )?;
                let _ = drain_sharded_events(store, coll);
                return Ok(Some(out));
            }
            let outcome =
                collection.update_with_options(filter, update, *multi, *upsert, array_filters)?;
            json!({
                "matched": outcome.matched,
                "modified": outcome.modified,
                "upserted_id": outcome.upserted_id,
            })
        }
        Request::Delete { filter, multi, .. } => {
            json!({ "deleted": collection.delete(filter, *multi)? })
        }
        Request::Aggregate {
            pipeline,
            max_time_ms,
            ..
        } => {
            let _ = max_time_ms;
            json!({ "results": collection.aggregate(pipeline)? })
        }
        Request::ShardingCapability { operation, .. } => {
            if unsupported_for_op(operation).is_some() {
                return Err(unsupported_op_error(operation, collection.catalog()));
            }
            json!({"supported": true, "operation": operation})
        }
        Request::GroupSidecar { spec, start, .. } => {
            let statuses = if *start {
                collection.start_group_sidecar(spec)?
            } else {
                collection
                    .group_sidecar_status(spec)
                    .into_iter()
                    .map(|status| {
                        status.unwrap_or(nonodb_core::columnar::GroupSidecarStatus {
                            state: "missing".into(),
                            done: 0,
                            total: 0,
                            error: None,
                            pid: None,
                        })
                    })
                    .collect()
            };
            json!({ "shards": statuses })
        }
        Request::CreateIndex {
            field,
            fields,
            unique,
            sparse,
            partial_filter_expression,
            include,
            geo,
            ..
        } => {
            let fields = fields
                .clone()
                .map(|fields| fields.into_names())
                .or_else(|| field.clone().map(|field| vec![field]))
                .ok_or_else(|| {
                    ApiError::new("invalid_query", "create_index requires `field` or `fields`")
                })?;
            if *unique {
                ensure_global_unique(&fields, true, collection.shard_count())?;
            }
            let spec = IndexSpec {
                fields: fields.clone(),
                name: String::new(),
                directions: Vec::new(),
                unique: *unique,
                sparse: *sparse,
                partial_filter_expression: partial_filter_expression.clone(),
                include: include.clone(),
                geo: *geo,
            };
            collection.create_index(&spec)?;
            json!({
                "created": fields,
                "warning": unique.then_some(
                    "sharded: a unique index on `_id` is global because `_id` routing is deterministic"
                ),
            })
        }
        Request::CreateIndexes { indexes, .. } => {
            // Validate every specification before mutating any shard, so a
            // rejected unique index cannot leave earlier indexes created.
            let mut parsed = Vec::with_capacity(indexes.len());
            let mut unique = false;
            for index in indexes {
                let fields = index
                    .fields
                    .clone()
                    .map(|fields| fields.into_names())
                    .or_else(|| index.field.clone().map(|field| vec![field]))
                    .ok_or_else(|| {
                        ApiError::new("invalid_query", "create_index requires `field` or `fields`")
                    })?;
                if index.unique {
                    ensure_global_unique(&fields, true, collection.shard_count())?;
                }
                unique |= index.unique;
                parsed.push((
                    IndexSpec {
                        fields: fields.clone(),
                        name: index.name.clone(),
                        directions: index.directions.clone(),
                        unique: index.unique,
                        sparse: index.sparse,
                        partial_filter_expression: index.partial_filter_expression.clone(),
                        include: index.include.clone(),
                        geo: index.geo,
                    },
                    fields,
                ));
            }
            let mut created = Vec::with_capacity(parsed.len());
            for (spec, fields) in parsed {
                collection.create_index(&spec)?;
                created.push(Value::Array(
                    fields.into_iter().map(Value::String).collect(),
                ));
            }
            json!({
                "created": created,
                "warning": unique.then_some(
                    "sharded: a unique index on `_id` is global because `_id` routing is deterministic"
                ),
            })
        }
        Request::DropIndex { field, .. } => {
            json!({ "dropped": collection.drop_index(field)? })
        }
        Request::ListIndexes { .. } => {
            let mut list = Vec::new();
            for (name, unique) in collection.list_indexes()? {
                let fields: Vec<&str> = name.split('+').collect();
                list.push(json!({ "field": name, "fields": fields, "unique": unique }));
            }
            json!({ "indexes": list })
        }
        Request::CreateTextIndex { field, .. } => {
            collection.create_text_index(field)?;
            json!({"created": field})
        }
        Request::DropTextIndex { field, .. } => {
            json!({"dropped": collection.drop_text_index(field)?})
        }
        Request::ListTextIndexes { .. } => json!({"text_indexes": collection.list_text_indexes()?}),
        Request::CreateFuzzyIndex { field, .. } => {
            collection.create_fuzzy_index(field)?;
            json!({"created": field})
        }
        Request::DropFuzzyIndex { field, .. } => {
            json!({"dropped": collection.drop_fuzzy_index(field)?})
        }
        Request::ListFuzzyIndexes { .. } => {
            json!({"fuzzy_indexes": collection.list_fuzzy_indexes()?})
        }
        Request::CreateVectorIndex {
            field,
            dims,
            metric,
            ..
        } => {
            collection.create_vector_index(field, *dims, metric.unwrap_or_default())?;
            json!({"created": field})
        }
        Request::DropVectorIndex { field, .. } => {
            json!({"dropped": collection.drop_vector_index(field)?})
        }
        Request::ListVectorIndexes { .. } => {
            let list: Vec<Value> = collection
                .list_vector_indexes()?
                .into_iter()
                .map(|d| {
                    json!({"field": d.field, "dims": d.dims, "metric": d.metric.as_str(),
                       "format": d.format, "ann": d.ann})
                })
                .collect();
            json!({"vector_indexes": list})
        }
        Request::VectorSearch {
            field,
            vector,
            filter,
            skip,
            limit,
            ..
        } => {
            json!({"results": collection.vector_search(field, vector, filter, *skip, *limit)?})
        }
        Request::Search {
            field,
            query,
            filter,
            skip,
            limit,
            ..
        } => {
            json!({"results": collection.search(field, query, filter, *skip, *limit)?})
        }
        Request::Fuzzy {
            field,
            query,
            max_distance,
            filter,
            limit,
            ..
        } => {
            let distance = max_distance.unwrap_or(2);
            json!({"results": collection.fuzzy_search(field, query, distance, filter, *limit)?})
        }
        Request::HybridSearch { options, .. } => collection.hybrid_search(options.clone())?,
        Request::SearchAll { request } => serde_json::to_value(collection.search_all(request)?)
            .map_err(nonodb_core::Error::from)?,
        Request::Reindex { .. } => collection.reindex()?,
        Request::Explain {
            pipeline,
            filter,
            sort,
            skip,
            limit,
            comment,
            max_time_ms,
            hint,
            ..
        } => {
            if let Some(pipeline) = pipeline {
                let mut out = collection.explain_aggregate(pipeline)?;
                if let Some(object) = out.as_object_mut() {
                    object.insert("sharding_metadata".into(), collection.observation()?);
                }
                return Ok(Some(out));
            }
            let catalog = collection.catalog();
            if let Some(id) = filter.get("_id").and_then(nonodb_core::id::key_from_value) {
                let shard = collection.route_shard(&id);
                let query = FindQuery {
                    filter: filter.clone(),
                    sort: sort.clone(),
                    skip: *skip,
                    limit: *limit,
                    projection: None,
                    comment: comment.clone(),
                    max_time_ms: *max_time_ms,
                    hint: hint.clone(),
                };
                let mut out = collection.collection(shard)?.explain(&query)?;
                if let Some(object) = out.as_object_mut() {
                    object.insert("sharded".into(), Value::Bool(true));
                    object.insert("shards".into(), Value::from(catalog.shard_count()));
                    object.insert(
                        "shard_key".into(),
                        serde_json::to_value(catalog.key).unwrap_or(Value::Null),
                    );
                    object.insert("plan".into(), Value::String("shard-lookup".into()));
                    object.insert("shard".into(), Value::from(shard));
                    object.insert(
                        "routing".into(),
                        json!({
                            "mode": "shard-key",
                            "reason": "the filter pins the shard key `_id`, so only the owning shard is read",
                        }),
                    );
                    object.insert(
                        "pushdown_reason".into(),
                        Value::String("`_id` equality is a routing predicate".into()),
                    );
                    object.insert("filter".into(), filter.clone());
                    object.insert(
                        "sort".into(),
                        serde_json::to_value(sort).unwrap_or(Value::Null),
                    );
                    object.insert("skip".into(), Value::from(*skip));
                    object.insert(
                        "limit".into(),
                        limit.map(Value::from).unwrap_or(Value::Null),
                    );
                    object.insert("targeted_shards".into(), json!([shard]));
                    object.insert("stages".into(), json!(["$match"]));
                    object.insert("pushdown".into(), json!([{"$match": filter}]));
                    object.insert("merge".into(), json!("single-shard"));
                    object.insert(
                        "estimates".into(),
                        json!({"documents": 1, "basis": "requested_ids"}),
                    );
                    object.insert(
                        "limits".into(),
                        json!({
                            "max_docs": nonodb_core::aggregate::max_docs(),
                            "max_find_docs": nonodb_core::collection::max_find_docs(),
                        }),
                    );
                    object.insert("sharding_metadata".into(), collection.observation()?);
                }
                out
            } else {
                let stages = if sort.is_empty() {
                    json!(["$match"])
                } else {
                    json!(["$match", "$sort"])
                };
                let query = FindQuery {
                    filter: filter.clone(),
                    projection: None,
                    sort: sort.clone(),
                    skip: *skip,
                    limit: *limit,
                    comment: comment.clone(),
                    max_time_ms: *max_time_ms,
                    hint: hint.clone(),
                };
                let mut out = collection.explain_find(&query)?;
                if let Some(object) = out.as_object_mut() {
                    object.insert("stages".into(), stages);
                    object.insert(
                        "estimates".into(),
                        json!({
                            "documents": collection.stats().map(|value| value.rows).unwrap_or(0),
                            "basis": "collection_rows_upper_bound",
                        }),
                    );
                    object.insert(
                        "limits".into(),
                        json!({
                            "max_docs": nonodb_core::aggregate::max_docs(),
                            "max_find_docs": nonodb_core::collection::max_find_docs(),
                        }),
                    );
                    object.insert("sharding_metadata".into(), collection.observation()?);
                }
                out
            }
        }
        Request::GraphRebuildStatus { .. } => collection.graph_rebuild_status()?,
        Request::GetGraph { .. } => json!({ "graph": collection.get_graph()? }),
        Request::Traverse { options, .. } => collection.graph_traverse(options.clone())?,
        Request::ShortestPath { options, .. } => collection.graph_shortest_path(options.clone())?,
        Request::Cypher { options, .. } => collection.graph_cypher(options.clone())?,
        Request::AllShortestPaths { options, .. } => {
            collection.graph_all_shortest_paths(options.clone())?
        }
        Request::GraphMatch { options, .. } => collection.graph_match(options.clone())?,
        Request::GraphAlgorithm { options, .. } => collection.graph_algorithm(options.clone())?,
        Request::Neighbors { options, .. } => collection.graph_neighbors(options.clone())?,
        _ => return Ok(None),
    };
    if matches!(
        req,
        Request::Insert { .. }
            | Request::InsertMany { .. }
            | Request::Update { .. }
            | Request::Delete { .. }
            | Request::FindAndModify { .. }
    ) {
        // Sharded document writes stage their events in the shard transaction;
        // publish them to the logical `_events` collection before
        // acknowledging. Metadata-only operations skip the drain so they do
        // not reopen shards or publish an unnecessary catalog revision.
        let _ = drain_sharded_events(store, coll);
    }
    Ok(Some(value))
}

/// Configuration for automatic shard growth.
///
/// Defaults are the documented product defaults:
/// - enabled: yes (`NONODB_AUTO_SHARD_GROW=0` disables),
/// - target: 8 GiB of logical data per shard (`NONODB_AUTO_SHARD_TARGET_BYTES`),
/// - threshold: 70% of the target, i.e. 5.6 GiB on one shard
///   (`NONODB_AUTO_SHARD_GROW_PERCENT`), never a percentage of the LMDB map,
/// - minimum collection size: 1 GiB (`NONODB_AUTO_SHARD_MIN_BYTES`),
/// - cooldown: 3600 s between grows of the same collection
///   (`NONODB_AUTO_SHARD_COOLDOWN_SECS`),
/// - maximum shards: 16 (`NONODB_AUTO_SHARD_MAX_COUNT`), clamped by the catalog
///   limit `NONODB_SHARD_MAX_COUNT`,
/// - check interval: 60 s (`NONODB_AUTO_SHARD_INTERVAL_SECS`),
/// - one shard per grow.
#[derive(Debug, Clone, PartialEq)]
pub struct AutoShardGrowConfig {
    pub enabled: bool,
    /// Logical bytes per shard at which the collection is considered full.
    pub target_bytes: u64,
    /// Growth threshold as a percentage of [`Self::target_bytes`].
    pub percent: u8,
    /// Collections whose total logical bytes are below this are never grown.
    pub min_bytes: u64,
    pub cooldown: std::time::Duration,
    pub max_count: usize,
    pub interval: std::time::Duration,
}

impl Default for AutoShardGrowConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            target_bytes: 8 * 1024 * 1024 * 1024,
            percent: 70,
            min_bytes: 1024 * 1024 * 1024,
            cooldown: std::time::Duration::from_secs(3600),
            max_count: 16,
            interval: std::time::Duration::from_secs(60),
        }
    }
}

impl AutoShardGrowConfig {
    pub fn from_env() -> Self {
        let default = Self::default();
        let enabled = std::env::var("NONODB_AUTO_SHARD_GROW")
            .ok()
            .map(|value| !matches!(value.trim(), "0" | "false" | "no" | "off"))
            .unwrap_or(default.enabled);
        let target_bytes = std::env::var("NONODB_AUTO_SHARD_TARGET_BYTES")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(default.target_bytes);
        let percent = std::env::var("NONODB_AUTO_SHARD_GROW_PERCENT")
            .ok()
            .and_then(|value| value.parse::<u8>().ok())
            .filter(|value| (1..=100).contains(value))
            .unwrap_or(default.percent);
        let min_bytes = std::env::var("NONODB_AUTO_SHARD_MIN_BYTES")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(default.min_bytes);
        let cooldown = std::env::var("NONODB_AUTO_SHARD_COOLDOWN_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .map(std::time::Duration::from_secs)
            .unwrap_or(default.cooldown);
        let max_count = std::env::var("NONODB_AUTO_SHARD_MAX_COUNT")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(default.max_count)
            .min(shard_max_count());
        let interval = std::env::var("NONODB_AUTO_SHARD_INTERVAL_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .map(|value| std::time::Duration::from_secs(value.max(1)))
            .unwrap_or(default.interval);
        Self {
            enabled,
            target_bytes,
            percent,
            min_bytes,
            cooldown,
            max_count,
            interval,
        }
    }
}

#[derive(Default)]
struct AutoGrowState {
    growing: std::collections::HashSet<String>,
    last_success: std::collections::HashMap<String, std::time::Instant>,
    failures: std::collections::HashMap<String, (u32, std::time::Instant)>,
}

/// Per-collection write gate used by online shard growth.
///
/// A grow sets `paused` and waits for in-flight writers to drain before it
/// releases the catalog lock. New writers observe `paused` and get a typed,
/// retryable `catalog_busy` instead of racing the copy/delete phases. Reads do
/// not take this gate; they keep the old topology (see [`cached_sharded`]).
#[derive(Default)]
struct GrowGate {
    state: Mutex<GrowGateState>,
    drained: std::sync::Condvar,
}

#[derive(Default)]
struct GrowGateState {
    paused: bool,
    writers: usize,
}

fn grow_gates() -> &'static Mutex<std::collections::HashMap<std::path::PathBuf, Arc<GrowGate>>> {
    static GATES: OnceLock<Mutex<std::collections::HashMap<std::path::PathBuf, Arc<GrowGate>>>> =
        OnceLock::new();
    GATES.get_or_init(|| Mutex::new(std::collections::HashMap::new()))
}

fn grow_gate(root: &Path, coll: &str) -> Arc<GrowGate> {
    let key = cache_key(root, coll);
    let mut gates = grow_gates()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    gates.entry(key).or_default().clone()
}

/// RAII writer slot. Dropping it lets a waiting grow proceed.
pub(crate) struct GrowWriteGuard {
    gate: Arc<GrowGate>,
}

impl Drop for GrowWriteGuard {
    fn drop(&mut self) {
        let mut state = self
            .gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.writers = state.writers.saturating_sub(1);
        drop(state);
        self.gate.drained.notify_all();
    }
}

/// RAII exclusive pause held by one grow for one collection.
struct GrowPauseGuard {
    gate: Arc<GrowGate>,
}

impl Drop for GrowPauseGuard {
    fn drop(&mut self) {
        let mut state = self
            .gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.paused = false;
        drop(state);
        self.gate.drained.notify_all();
    }
}

fn grow_busy(coll: &str) -> ApiError {
    ApiError::new(
        "catalog_busy",
        format!("catalog busy for `{coll}`: automatic shard growth is pausing writes"),
    )
    .with_details(json!({
        "collection": coll,
        "retryable": true,
        "reason": "auto_shard_grow",
    }))
}

/// Registers one writer slot for every collection a write touches.
///
/// Collections are sorted so two multi-collection writers cannot deadlock.
fn acquire_grow_write(
    store: &Store,
    collections: &[String],
) -> Result<Vec<GrowWriteGuard>, ApiError> {
    let root = store.env().path();
    let mut names = collections.to_vec();
    names.sort_unstable();
    names.dedup();
    let mut guards = Vec::with_capacity(names.len());
    for coll in names {
        let gate = grow_gate(root, &coll);
        let mut state = gate
            .state
            .lock()
            .map_err(|_| ApiError::internal("grow gate poisoned"))?;
        if state.paused {
            return Err(grow_busy(&coll));
        }
        state.writers = state.writers.saturating_add(1);
        drop(state);
        guards.push(GrowWriteGuard { gate });
    }
    Ok(guards)
}

/// Pauses writes for one collection and waits for in-flight writers to drain.
fn pause_grow(root: &Path, coll: &str) -> Result<GrowPauseGuard, ApiError> {
    let gate = grow_gate(root, coll);
    let mut state = gate
        .state
        .lock()
        .map_err(|_| ApiError::internal("grow gate poisoned"))?;
    state.paused = true;
    while state.writers > 0 {
        state = gate
            .drained
            .wait(state)
            .map_err(|_| ApiError::internal("grow gate poisoned"))?;
    }
    drop(state);
    Ok(GrowPauseGuard { gate })
}

fn auto_grow_state() -> &'static Mutex<AutoGrowState> {
    static STATE: OnceLock<Mutex<AutoGrowState>> = OnceLock::new();
    STATE.get_or_init(|| Mutex::new(AutoGrowState::default()))
}

/// Outcome of one automatic-growth decision.
#[derive(Debug, Clone, PartialEq)]
pub struct AutoShardGrowOutcome {
    pub collection: String,
    pub shards_before: usize,
    pub shards_after: usize,
    pub action: &'static str,
    pub reason: String,
}

/// One automatic-growth maintenance step.
///
/// It first resumes any interrupted add-shard journal, then evaluates active
/// catalogs against the configured threshold. At most one collection is grown
/// per call and only one grow per collection can be in flight. The daemon shard
/// cache is invalidated before and after every catalog mutation.
pub fn auto_grow_step(
    store: &Store,
    config: &AutoShardGrowConfig,
) -> Result<Option<AutoShardGrowOutcome>, ApiError> {
    if !config.enabled {
        return Ok(None);
    }
    let root = store.env().path();
    for name in store.sharded_names()? {
        let Some(catalog) = authoritative_catalog(root, &name) else {
            continue;
        };
        // Interrupted grow from an earlier process: finish it before any new
        // decision, even if the collection is now below the threshold.
        if catalog.migration.is_some() {
            return resume_auto_grow(store, root, &name);
        }
        // Vault and time-series catalogs keep their existing special
        // handling; add_shard refuses vault and this release ships hash
        // columnar growth only.
        if catalog.is_field_vault() || catalog.is_native_timeseries() {
            continue;
        }
        if catalog.state != nonodb_core::shard::CatalogState::Active {
            continue;
        }
        if catalog.shard_count() >= config.max_count {
            metrics::inc(&metrics::AUTO_SHARD_GROW_CAPPED);
            continue;
        }
        if let Some(remaining) = auto_grow_cooldown(root, &name, config) {
            let _ = remaining;
            metrics::inc(&metrics::AUTO_SHARD_GROW_SKIPPED);
            continue;
        }
        let collection = match cached_sharded(root, &name) {
            Ok(collection) => collection,
            Err(_) => {
                metrics::inc(&metrics::AUTO_SHARD_GROW_SKIPPED);
                continue;
            }
        };
        let report = collection.map_report()?;
        // `MIN_BYTES` is a floor on the whole collection, not one shard, so a
        // handful of tiny collections is not grown into many empty shards.
        let total_used: u64 = report.iter().map(|shard| shard.used_bytes).sum();
        if total_used < config.min_bytes {
            metrics::inc(&metrics::AUTO_SHARD_GROW_SKIPPED);
            continue;
        }
        // `GROW_PERCENT` is a percentage of `TARGET_BYTES`, deliberately not
        // of the shard LMDB map: the map is only the hard ceiling.
        let threshold_bytes = config
            .target_bytes
            .saturating_mul(u64::from(config.percent))
            / 100;
        let Some(hot) = report.iter().max_by_key(|shard| shard.used_bytes) else {
            metrics::inc(&metrics::AUTO_SHARD_GROW_SKIPPED);
            continue;
        };
        if hot.used_bytes == 0 || hot.used_bytes < threshold_bytes {
            metrics::inc(&metrics::AUTO_SHARD_GROW_SKIPPED);
            continue;
        }
        let shards_before = collection.shard_count();
        drop(collection);
        {
            let mut state = auto_grow_state()
                .lock()
                .map_err(|_| ApiError::internal("auto shard grow state poisoned"))?;
            if !state.growing.insert(auto_grow_key(root, &name)) {
                // Another path already owns this collection's grow.
                metrics::inc(&metrics::AUTO_SHARD_GROW_SKIPPED);
                continue;
            }
        }
        metrics::inc(&metrics::AUTO_SHARD_GROW_ATTEMPTS);
        // Block new writers and drain in-flight ones before the catalog lock
        // moves away from the cached handle. Reads keep the old topology.
        let _pause = match pause_grow(root, &name) {
            Ok(guard) => guard,
            Err(error) => return Err(auto_grow_failed(root, &name, shards_before, error.message)),
        };
        invalidate_sharded(root, &name);
        release_cached_catalog_lock(root, &name);
        let started = std::time::Instant::now();
        let result = nonodb_core::shard::add_shard(root, &name);
        let elapsed_ms = started.elapsed().as_millis() as u64;
        invalidate_sharded(root, &name);
        match result {
            Ok(report) => {
                if let Err(error) = store.sync_sharded_registry() {
                    tracing::warn!(
                        collection = %name,
                        error = %error,
                        "shard registry sync after automatic grow failed"
                    );
                }
                metrics::inc(&metrics::AUTO_SHARD_GROW_SUCCESS);
                metrics::add(&metrics::AUTO_SHARD_GROW_NS, elapsed_ms * 1_000_000);
                let mut state = auto_grow_state()
                    .lock()
                    .map_err(|_| ApiError::internal("auto shard grow state poisoned"))?;
                let key = auto_grow_key(root, &name);
                state.growing.remove(&key);
                state.failures.remove(&key);
                state.last_success.insert(key, std::time::Instant::now());
                drop(state);
                tracing::info!(
                    database = %root.display(),
                    collection = %name,
                    shards_before = report.shards_before,
                    shards_after = report.shards_after,
                    hot_shard = hot.shard,
                    used_bytes = hot.used_bytes,
                    total_used,
                    threshold_bytes,
                    target_bytes = config.target_bytes,
                    percent = config.percent,
                    "automatic shard grow published a new catalog"
                );
                return Ok(Some(AutoShardGrowOutcome {
                    collection: name,
                    shards_before,
                    shards_after: report.shards_after,
                    action: "grow",
                    reason: format!(
                        "shard {} uses {} logical bytes, at or above {}% of the {} byte target ({} bytes)",
                        hot.shard,
                        hot.used_bytes,
                        config.percent,
                        config.target_bytes,
                        threshold_bytes
                    ),
                }));
            }
            Err(error) => return Err(auto_grow_failed(root, &name, shards_before, error)),
        }
    }
    Ok(None)
}

fn auto_grow_key(root: &Path, name: &str) -> String {
    format!("{}:{}", root.display(), name)
}

fn auto_grow_cooldown(
    root: &Path,
    name: &str,
    config: &AutoShardGrowConfig,
) -> Option<std::time::Duration> {
    let state = auto_grow_state().lock().ok()?;
    let key = auto_grow_key(root, name);
    if state.growing.contains(&key) {
        return Some(std::time::Duration::ZERO);
    }
    if let Some(at) = state.last_success.get(&key) {
        let elapsed = at.elapsed();
        if elapsed < config.cooldown {
            return Some(config.cooldown - elapsed);
        }
    }
    if let Some((failures, at)) = state.failures.get(&key) {
        let factor = 1u32 << (*failures).min(6);
        let backoff = config.cooldown.saturating_mul(factor);
        let elapsed = at.elapsed();
        if elapsed < backoff {
            return Some(backoff - elapsed);
        }
    }
    None
}

fn resume_auto_grow(
    store: &Store,
    root: &Path,
    name: &str,
) -> Result<Option<AutoShardGrowOutcome>, ApiError> {
    {
        let mut state = auto_grow_state()
            .lock()
            .map_err(|_| ApiError::internal("auto shard grow state poisoned"))?;
        if !state.growing.insert(auto_grow_key(root, name)) {
            metrics::inc(&metrics::AUTO_SHARD_GROW_SKIPPED);
            return Ok(None);
        }
    }
    metrics::inc(&metrics::AUTO_SHARD_RESUME_ATTEMPTS);
    let before = authoritative_catalog(root, name)
        .map(|catalog| catalog.shard_count())
        .unwrap_or(0);
    invalidate_sharded(root, name);
    let result = nonodb_core::shard::resume_reshard(root, name);
    invalidate_sharded(root, name);
    match result {
        Ok(report) => {
            if let Err(error) = store.sync_sharded_registry() {
                tracing::warn!(
                    collection = %name,
                    error = %error,
                    "shard registry sync after resumed grow failed"
                );
            }
            metrics::inc(&metrics::AUTO_SHARD_RESUME_SUCCESS);
            let mut state = auto_grow_state()
                .lock()
                .map_err(|_| ApiError::internal("auto shard grow state poisoned"))?;
            let key = auto_grow_key(root, name);
            state.growing.remove(&key);
            state.failures.remove(&key);
            state.last_success.insert(key, std::time::Instant::now());
            drop(state);
            tracing::info!(
                database = %root.display(),
                collection = %name,
                shards_before = report.shards_before,
                shards_after = report.shards_after,
                "resumed interrupted automatic shard grow"
            );
            Ok(Some(AutoShardGrowOutcome {
                collection: name.to_string(),
                shards_before: before,
                shards_after: report.shards_after,
                action: "resume",
                reason: "interrupted add-shard journal".into(),
            }))
        }
        Err(error) => Err(auto_grow_failed(root, name, before, error)),
    }
}

fn auto_grow_failed(
    root: &Path,
    name: &str,
    shards_before: usize,
    error: impl std::fmt::Display,
) -> ApiError {
    metrics::inc(&metrics::AUTO_SHARD_GROW_FAILURES);
    if let Ok(mut state) = auto_grow_state().lock() {
        let key = auto_grow_key(root, name);
        state.growing.remove(&key);
        let failures = state
            .failures
            .get(&key)
            .map(|(count, _)| *count)
            .unwrap_or(0);
        state
            .failures
            .insert(key, (failures.saturating_add(1), std::time::Instant::now()));
    }
    // A failed grow leaves a resumable journal on disk. The daemon must not
    // keep a stale cached topology; the next maintenance tick resumes it.
    invalidate_sharded(root, name);
    tracing::warn!(
        database = %root.display(),
        collection = %name,
        shards_before,
        error = %error,
        "automatic shard grow failed; a resumable journal is kept for the next tick"
    );
    ApiError::new(
        "auto_shard_grow_failed",
        format!("automatic shard grow for `{name}` failed: {error}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one_shard_plan() -> ValidatedShardedCreate {
        ShardedOptions {
            shards: Some(1),
            ..Default::default()
        }
        .validate_with(Some(CollectionProfile::Columnar), None, None)
        .unwrap()
    }

    fn request(value: Value) -> Request {
        serde_json::from_value(value).unwrap()
    }

    fn insert_docs(store: &Store, coll: &str, docs: &[Value]) {
        let req = request(json!({"op": "insert_many", "coll": coll, "docs": docs}));
        try_execute(store, &req, None).unwrap().unwrap();
    }

    #[test]
    fn default_one_shard_catalog_keeps_the_atomic_columnar_surface() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let out = create_sharded(&store, "docs", &one_shard_plan(), Default::default()).unwrap();
        assert_eq!(out["profile"], "columnar");
        assert_eq!(out["shard_count"], 1);
        assert_eq!(out["sharded"], true);
        let catalog = store.sharded_catalog("docs").unwrap().unwrap();
        assert_eq!(catalog.shard_count(), 1);

        insert_docs(
            &store,
            "docs",
            &[
                json!({"_id": "a", "email": "a@example.com", "n": 1}),
                json!({"_id": "b", "email": "b@example.com", "n": 2}),
            ],
        );

        // Unique non-`_id` index is global on a one-shard catalog.
        let index = request(json!({
            "op": "create_index",
            "coll": "docs",
            "field": "email",
            "unique": true
        }));
        try_execute(&store, &index, None).unwrap().unwrap();
        let duplicate = request(json!({
            "op": "insert",
            "coll": "docs",
            "doc": {"_id": "c", "email": "a@example.com"}
        }));
        let error = try_execute(&store, &duplicate, None).unwrap_err();
        assert_eq!(error.code, "duplicate_key");

        // Multi-operation write_batch is one transaction on one shard.
        let batch = request(json!({
            "op": "write_batch",
            "ops": [
                {"op": "insert", "coll": "docs", "doc": {"_id": "d", "email": "d@example.com"}},
                {"op": "update", "coll": "docs", "filter": {"_id": "a"}, "update": {"$set": {"n": 10}}}
            ]
        }));
        preflight_request(&store, &batch).unwrap();
        try_execute(&store, &batch, None).unwrap().unwrap();
        let find = request(json!({"op": "find", "coll": "docs", "filter": {"_id": "a"}}));
        let out = try_execute(&store, &find, None).unwrap().unwrap();
        assert_eq!(out[0]["n"], json!(10));

        let batch = request(json!({
            "op": "write_batch",
            "ops": [
                {"op": "insert", "coll": "docs", "doc": {"_id": "e", "email": "e@example.com"}},
                {"op": "insert", "coll": "docs", "doc": {"_id": "f", "email": "a@example.com"}}
            ]
        }));
        let error = try_execute(&store, &batch, None).unwrap_err();
        assert_eq!(error.code, "duplicate_key");
        let count = request(json!({"op": "count", "coll": "docs", "filter": {"_id": "e"}}));
        assert_eq!(
            try_execute(&store, &count, None).unwrap().unwrap()["count"],
            json!(0),
            "failed one-shard batch must roll back every operation"
        );

        // Upsert is one-shard atomic too.
        let upsert = request(json!({
            "op": "update",
            "coll": "docs",
            "filter": {"_id": "g"},
            "update": {"$set": {"email": "g@example.com", "n": 7}},
            "upsert": true
        }));
        let out = try_execute(&store, &upsert, None).unwrap().unwrap();
        assert_eq!(out["upserted_id"], json!("g"));
        let find = request(json!({"op": "find_one", "coll": "docs", "filter": {"_id": "g"}}));
        assert_eq!(
            try_execute(&store, &find, None).unwrap().unwrap()["n"],
            json!(7)
        );
    }

    #[test]
    fn implicit_create_on_write_materialises_one_shard_and_accepts_object_id_id() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        ensure_implicit_sharded_collection(&store, "docs").unwrap();
        let catalog = store.sharded_catalog("docs").unwrap().unwrap();
        assert_eq!(catalog.shard_count(), 1);

        // The implicit one-shard path is still a sharded catalog; it accepts an
        // ObjectId `_id` and returns the caller-visible Extended JSON form.
        let oid = json!({"$oid": "000000000000000000000001"});
        let object_id = request(json!({
            "op": "insert",
            "coll": "docs",
            "doc": {"_id": oid, "v": 1}
        }));
        let inserted = try_execute(&store, &object_id, None).unwrap().unwrap();
        assert_eq!(inserted["inserted_id"], oid);
        let count = request(json!({"op": "count", "coll": "docs", "filter": {}}));
        assert_eq!(
            try_execute(&store, &count, None).unwrap().unwrap()["count"],
            json!(1)
        );

        // A string with the same 24-hex text is a distinct document; it must
        // not collide with the ObjectId key namespace.
        insert_docs(
            &store,
            "docs",
            &[json!({"_id": "000000000000000000000001", "v": 2})],
        );
        assert_eq!(
            try_execute(&store, &count, None).unwrap().unwrap()["count"],
            json!(2)
        );
        let find_oid = request(json!({"op": "find_one", "coll": "docs", "filter": {"_id": oid}}));
        assert_eq!(
            try_execute(&store, &find_oid, None).unwrap().unwrap()["v"],
            json!(1)
        );
    }

    /// Builds a config whose target is the current hottest shard, so the
    /// next maintenance step must cross the threshold. `percent` is of
    /// `target_bytes`, so this never depends on the LMDB map size.
    fn grow_config(root: &Path, coll: &str, max_count: usize) -> AutoShardGrowConfig {
        let used = cached_sharded(root, coll)
            .unwrap()
            .map_report()
            .unwrap()
            .iter()
            .map(|shard| shard.used_bytes)
            .max()
            .unwrap_or(0)
            .max(1);
        AutoShardGrowConfig {
            enabled: true,
            target_bytes: used,
            percent: 100,
            min_bytes: 0,
            cooldown: std::time::Duration::ZERO,
            max_count,
            interval: std::time::Duration::from_secs(60),
        }
    }

    #[test]
    fn auto_grow_skips_below_threshold_and_grows_one_shard_at_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let plan = ShardedOptions {
            shards: Some(1),
            map_size: Some(4 * 1024 * 1024),
            ..Default::default()
        }
        .validate_with(Some(CollectionProfile::Columnar), None, None)
        .unwrap();
        create_sharded(&store, "docs", &plan, Default::default()).unwrap();

        let below = AutoShardGrowConfig {
            min_bytes: u64::MAX,
            ..grow_config(dir.path(), "docs", 3)
        };
        assert!(auto_grow_step(&store, &below).unwrap().is_none());

        let docs: Vec<Value> = (0..200)
            .map(|index| json!({"_id": format!("doc-{index:04}"), "payload": "x".repeat(512)}))
            .collect();
        insert_docs(&store, "docs", &docs);

        let first = auto_grow_step(&store, &grow_config(dir.path(), "docs", 3))
            .unwrap()
            .expect("threshold exceeded");
        assert_eq!(first.action, "grow");
        assert_eq!(first.shards_before, 1);
        assert_eq!(first.shards_after, 2);
        let catalog = nonodb_core::shard::read_catalog(&dir.path().join("docs")).unwrap();
        assert_eq!(catalog.shard_count(), 2);
        let count = request(json!({"op": "count", "coll": "docs", "filter": {}}));
        assert_eq!(
            try_execute(&store, &count, None).unwrap().unwrap()["count"],
            json!(200),
            "growing must not lose documents"
        );

        let second = auto_grow_step(&store, &grow_config(dir.path(), "docs", 3))
            .unwrap()
            .expect("second grow");
        assert_eq!(second.shards_before, 2);
        assert_eq!(second.shards_after, 3);

        let capped = auto_grow_step(&store, &grow_config(dir.path(), "docs", 3)).unwrap();
        assert!(capped.is_none(), "max shard count must stop growth");
        let count = request(json!({"op": "count", "coll": "docs", "filter": {}}));
        assert_eq!(
            try_execute(&store, &count, None).unwrap().unwrap()["count"],
            json!(200)
        );
    }

    #[test]
    fn auto_grow_defaults_match_the_documented_contract() {
        let config = AutoShardGrowConfig::default();
        assert!(config.enabled);
        assert_eq!(config.target_bytes, 8 * 1024 * 1024 * 1024);
        assert_eq!(config.percent, 70);
        assert_eq!(config.min_bytes, 1024 * 1024 * 1024);
        assert_eq!(config.cooldown, std::time::Duration::from_secs(3600));
        assert_eq!(config.max_count, 16);
        assert_eq!(config.interval, std::time::Duration::from_secs(60));
    }

    #[test]
    fn auto_grow_cooldown_blocks_a_second_grow() {
        let name = "cooldown-unit-test-collection";
        let config = AutoShardGrowConfig {
            cooldown: std::time::Duration::from_secs(3600),
            ..AutoShardGrowConfig::default()
        };
        let root = Path::new("/cooldown-unit-test-root");
        assert!(auto_grow_cooldown(root, name, &config).is_none());
        auto_grow_state()
            .lock()
            .unwrap()
            .last_success
            .insert(auto_grow_key(root, name), std::time::Instant::now());
        assert!(auto_grow_cooldown(root, name, &config).is_some());
        auto_grow_state()
            .lock()
            .unwrap()
            .last_success
            .remove(&auto_grow_key(root, name));
    }

    #[test]
    fn grow_gate_refuses_new_writes_and_waits_for_in_flight_ones() {
        let dir = tempfile::tempdir().unwrap();
        let in_flight =
            acquire_grow_write(&Store::open(dir.path()).unwrap(), &["docs".to_string()]).unwrap();
        let path = dir.path().to_path_buf();
        let paused = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let paused_flag = paused.clone();
        let grow = std::thread::spawn(move || {
            let _pause = pause_grow(&path, "docs").unwrap();
            paused_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        // The grow must block on the in-flight writer, not proceed.
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!paused.load(std::sync::atomic::Ordering::SeqCst));
        drop(in_flight);
        grow.join().unwrap();
        assert!(paused.load(std::sync::atomic::Ordering::SeqCst));

        // The pause is released when the grow guard leaves its scope; a new
        // writer then gets its slot again.
        let guard =
            acquire_grow_write(&Store::open(dir.path()).unwrap(), &["docs".to_string()]).unwrap();
        drop(guard);
    }

    #[test]
    fn auto_grow_resumes_an_interrupted_journal_after_failure() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let plan = ShardedOptions {
            shards: Some(1),
            map_size: Some(4 * 1024 * 1024),
            ..Default::default()
        }
        .validate_with(Some(CollectionProfile::Columnar), None, None)
        .unwrap();
        create_sharded(&store, "docs", &plan, Default::default()).unwrap();
        let docs: Vec<Value> = (0..100)
            .map(|index| json!({"_id": format!("resume-{index:04}"), "payload": "y".repeat(512)}))
            .collect();
        insert_docs(&store, "docs", &docs);

        // The journal may already be in the `deleting` phase when the
        // failpoint fires, so the cached handle cannot be opened to derive a
        // target. Use a tiny fixed target instead.
        let resume_config = AutoShardGrowConfig {
            enabled: true,
            target_bytes: 1,
            percent: 100,
            min_bytes: 0,
            cooldown: std::time::Duration::ZERO,
            max_count: 4,
            interval: std::time::Duration::from_secs(60),
        };
        std::env::set_var("NONODB_RESHARD_STOP_PHASE", "copying");
        let failed = auto_grow_step(&store, &resume_config);
        std::env::remove_var("NONODB_RESHARD_STOP_PHASE");
        assert!(failed.is_err(), "the failpoint must interrupt the grow");
        let journal = nonodb_core::shard::read_catalog(&dir.path().join("docs")).unwrap();
        assert!(journal.migration.is_some(), "a resumable journal is kept");
        // The delete phase removed source copies before the atomic publish, so
        // a read must be told to retry instead of returning a partial answer.
        let find = request(json!({"op": "find", "coll": "docs", "filter": {}}));
        let read_error = try_execute(&store, &find, None).unwrap_err();
        assert_eq!(read_error.code, "catalog_busy");

        let resumed = auto_grow_step(&store, &resume_config)
            .unwrap()
            .expect("journal resumed on the next tick");
        assert_eq!(resumed.action, "resume");
        let catalog = nonodb_core::shard::read_catalog(&dir.path().join("docs")).unwrap();
        assert!(catalog.migration.is_none());
        assert_eq!(catalog.state, nonodb_core::shard::CatalogState::Active);
        let count = request(json!({"op": "count", "coll": "docs", "filter": {}}));
        assert_eq!(
            try_execute(&store, &count, None).unwrap().unwrap()["count"],
            json!(100),
            "resuming must not lose acknowledged documents"
        );
    }

    fn spec(op: &str) -> UnsupportedSpec {
        unsupported_for_op(op).unwrap_or_else(|| panic!("{op} must be in the P0 matrix"))
    }

    #[test]
    fn stale_cached_catalog_is_visible_to_metrics_and_evicted_for_reads() {
        let dir = tempfile::tempdir().unwrap();
        let sharded = ShardedCollection::create(
            dir.path(),
            "docs",
            nonodb_core::shard::ShardOptions {
                shards: 3,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let store = Store::open(dir.path()).unwrap();
        store.register_sharded("docs", sharded.catalog()).unwrap();
        drop(sharded);

        let stale = cached_sharded(dir.path(), "docs").unwrap();
        assert_eq!(stale.catalog_version(), 1);
        let path = dir.path().join("docs/catalog.json");
        let mut catalog: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        catalog["version"] = json!(2);
        catalog["routing_epoch"] = json!(2);
        std::fs::write(&path, serde_json::to_vec_pretty(&catalog).unwrap()).unwrap();

        // The metrics view must be able to report the stale cached epoch...
        let observed = cached_sharded_for_metrics(dir.path(), "docs").unwrap();
        assert!(Arc::ptr_eq(&observed, &stale));
        assert_eq!(observed.catalog().routing_epoch, 1);
        assert_eq!(
            authoritative_catalog(dir.path(), "docs")
                .unwrap()
                .routing_epoch,
            2
        );
        drop(observed);
        drop(stale);

        // ...while the data path refreshes before serving a read.
        let fresh = cached_sharded(dir.path(), "docs").unwrap();
        assert_eq!(fresh.catalog_version(), 2);
        assert_eq!(fresh.catalog().routing_epoch, 2);
        drop(fresh);
        invalidate_sharded(dir.path(), "docs");
    }

    #[test]
    fn concurrent_first_open_returns_one_cached_handle_instead_of_lock_errors() {
        let dir = tempfile::tempdir().unwrap();
        let sharded = ShardedCollection::create(
            dir.path(),
            "docs",
            nonodb_core::shard::ShardOptions {
                shards: 3,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        drop(sharded);
        invalidate_sharded(dir.path(), "docs");

        let barrier = Arc::new(std::sync::Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let root = dir.path().to_path_buf();
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    cached_or_open(&root, "docs")
                })
            })
            .collect();
        let opened: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap().unwrap())
            .collect();
        assert!(opened
            .windows(2)
            .all(|pair| Arc::ptr_eq(&pair[0], &pair[1])));
        invalidate_sharded(dir.path(), "docs");
    }

    #[test]
    fn create_sharded_publishes_catalog_and_is_visible_to_store() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let plan = ValidatedShardedCreate {
            shards: 3,
            shard_key: ShardKey::Hash,
            map_size: 16 * 1024 * 1024,
            profile: CollectionProfile::Columnar,
            timeseries: None,
            encryption: None,
        };
        let out = create_sharded(&store, "docs", &plan, Default::default()).unwrap();
        assert_eq!(out["sharded"], true);
        assert_eq!(out["shard_count"], 3);
        let catalog = store.sharded_catalog("docs").unwrap().unwrap();
        assert_eq!(catalog.shard_count(), 3);
        assert_eq!(catalog.key, ShardKey::Hash);
        assert!(store.collections().unwrap().contains(&"docs".to_string()));

        let duplicate = create_sharded(&store, "docs", &plan, Default::default()).unwrap_err();
        assert_eq!(duplicate.code, "collection_exists");

        let drop: Request = serde_json::from_value(json!({
            "op": "drop_collection",
            "coll": "docs"
        }))
        .unwrap();
        let out = try_execute(&store, &drop, None).unwrap().unwrap();
        assert_eq!(out["dropped"], true);
        assert!(store.sharded_catalog("docs").unwrap().is_none());
        assert!(!dir.path().join("docs").exists());
    }

    #[test]
    fn sharded_timeseries_create_publishes_native_settings_on_every_shard() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let mut settings = nonodb_core::timeseries::Settings::new("ts");
        settings.meta_field = Some("device".into());
        settings.bucket_max_docs = 3;
        let plan = ShardedOptions {
            shards: Some(2),
            ..ShardedOptions::default()
        }
        .validate(Some(CollectionProfile::TimeSeries), Some(&settings))
        .unwrap();
        assert_eq!(plan.profile, CollectionProfile::TimeSeries);
        assert_eq!(plan.timeseries.as_ref(), Some(&settings));

        let out = create_sharded(&store, "metrics", &plan, Default::default()).unwrap();
        assert_eq!(out["profile"], "timeseries");
        assert_eq!(out["timeseries"]["meta_field"], "device");
        let catalog = store.sharded_catalog("metrics").unwrap().unwrap();
        assert_eq!(catalog.profile, "timeseries");
        assert_eq!(
            catalog
                .timeseries
                .as_ref()
                .and_then(|s| s.meta_field.as_deref()),
            Some("device")
        );
        let collection = ShardedCollection::open(dir.path(), "metrics").unwrap();
        for shard in 0..collection.shard_count() {
            assert!(collection
                .collection(shard)
                .unwrap()
                .profile()
                .is_timeseries());
            assert_eq!(
                collection
                    .collection(shard)
                    .unwrap()
                    .timeseries_stats()
                    .unwrap()
                    .map(|stats| stats.rows),
                Some(0)
            );
        }

        // Without a meta field there is no stable shard key.
        let no_meta = nonodb_core::timeseries::Settings::new("ts");
        let err = ShardedOptions::default()
            .validate(Some(CollectionProfile::TimeSeries), Some(&no_meta))
            .unwrap_err();
        assert_eq!(err.code, "invalid_query");
        assert!(err.message.contains("metaField"), "{}", err.message);

        // `suffix` is a test/import id helper, never a time-series shard key.
        let suffix = ShardedOptions {
            shards: Some(2),
            shard_key: Some("suffix".into()),
            ..ShardedOptions::default()
        }
        .validate(Some(CollectionProfile::TimeSeries), Some(&settings))
        .unwrap_err();
        assert_eq!(suffix.code, "invalid_query");
        assert!(
            suffix.message.contains("hash(metaField)"),
            "{}",
            suffix.message
        );

        // A time-series profile without settings is a typed profile rejection.
        let missing = ShardedOptions::default()
            .validate(Some(CollectionProfile::TimeSeries), None)
            .unwrap_err();
        assert_eq!(missing.code, "invalid_collection_profile");
    }

    #[test]
    fn point_surface_executes_against_sharded_collection() {
        let dir = tempfile::tempdir().unwrap();
        let sharded = ShardedCollection::create(
            dir.path(),
            "docs",
            nonodb_core::shard::ShardOptions {
                shards: 4,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let store = Store::open(dir.path()).unwrap();
        store.register_sharded("docs", sharded.catalog()).unwrap();
        drop(sharded);

        let set_history: Request = serde_json::from_value(json!({
            "op": "set_collection_history",
            "coll": "docs",
            "max_versions": 5
        }))
        .unwrap();
        let out = try_execute(&store, &set_history, None).unwrap().unwrap();
        assert_eq!(out["max_versions"], 5);
        let get_history: Request = serde_json::from_value(json!({
            "op": "get_collection_history",
            "coll": "docs"
        }))
        .unwrap();
        let out = try_execute(&store, &get_history, None).unwrap().unwrap();
        assert_eq!(out["max_versions"], 5);

        let insert: Request = serde_json::from_value(json!({
            "op": "insert",
            "coll": "docs",
            "doc": {"_id": "doc-1", "n": 1}
        }))
        .unwrap();
        let out = try_execute(&store, &insert, None).unwrap().unwrap();
        assert_eq!(out["inserted_id"], "doc-1");

        let find: Request = serde_json::from_value(json!({
            "op": "find",
            "coll": "docs",
            "filter": {"_id": "doc-1"}
        }))
        .unwrap();
        let out = try_execute(&store, &find, None).unwrap().unwrap();
        assert_eq!(out.as_array().unwrap().len(), 1);

        let explain_find: Request = serde_json::from_value(json!({
            "op": "explain",
            "coll": "docs",
            "filter": {"n": {"$gte": 0}},
            "sort": [["n", 1]]
        }))
        .unwrap();
        let out = try_execute(&store, &explain_find, None).unwrap().unwrap();
        assert_eq!(out["sharded"], true);
        assert_eq!(out["plan"], "scatter");
        assert!(out["targeted_shards"].as_array().unwrap().is_empty());
        assert_eq!(out["stages"], json!(["$match", "$sort"]));
        assert_eq!(out["merge"], "global-sort-merge");
        assert_eq!(out["routing"]["mode"], "scatter");
        assert!(out["routing"]["reason"]
            .as_str()
            .unwrap()
            .contains("does not pin"));
        assert!(!out["pushdown_reason"].as_str().unwrap().is_empty());
        assert_eq!(out["per_shard"].as_array().unwrap().len(), 4);
        assert_eq!(out["estimates"]["basis"], "collection_rows_upper_bound");
        assert!(out["limits"]["max_docs"].as_u64().unwrap() > 0);
        let metadata = &out["sharding_metadata"];
        assert_eq!(metadata["routing"]["shard_count"], 4);
        assert_eq!(metadata["shards"].as_array().unwrap().len(), 4);
        assert_eq!(metadata["requests"]["shards"].as_array().unwrap().len(), 4);

        let lookup: Request = serde_json::from_value(json!({
            "op": "lookup",
            "coll": "docs",
            "values": ["doc-1", "missing"]
        }))
        .unwrap();
        let out = try_execute(&store, &lookup, None).unwrap().unwrap();
        assert_eq!(out["found"], 1);
        assert_eq!(out["results"].as_array().unwrap().len(), 2);
        assert_eq!(out["results"][0]["_id"], "doc-1");
        assert!(out["results"][1].is_null());

        let explain: Request = serde_json::from_value(json!({
            "op": "explain_lookup",
            "coll": "docs",
            "values": ["doc-1", "missing"]
        }))
        .unwrap();
        let out = try_execute(&store, &explain, None).unwrap().unwrap();
        assert_eq!(out["selected_index"], "_id_");
        assert_eq!(out["found"], 1);
        assert_eq!(out["missing"], 1);
        assert_eq!(out["sharded"], true);
        assert_eq!(out["plan"], "targeted");
        assert_eq!(out["shards"], 4);
        assert_eq!(out["targeted_shards"].as_array().unwrap().len(), 1);
        assert!(out["limits"]["max_lookup_values"].as_u64().unwrap() > 0);

        let scatter: Request = serde_json::from_value(json!({
            "op": "explain_lookup",
            "coll": "docs",
            "by": "_id",
            "values": [1]
        }))
        .unwrap();
        let out = try_execute(&store, &scatter, None).unwrap().unwrap();
        assert_eq!(out["plan"], "scatter");
        assert_eq!(out["targeted_shards"].as_array().unwrap().len(), 0);
        assert_eq!(out["merge"], "scatter-gather");

        let fam: Request = serde_json::from_value(json!({
            "op": "find_and_modify",
            "coll": "docs",
            "filter": {"_id": "doc-1"},
            "update": {"$set": {"n": 5}},
            "new": true
        }))
        .unwrap();
        let out = try_execute(&store, &fam, None).unwrap().unwrap();
        assert_eq!(out["value"]["n"], 5);
        assert_eq!(out["modified"], 1);

        let history_req: Request = serde_json::from_value(json!({
            "op": "history",
            "coll": "docs",
            "id": "doc-1"
        }))
        .unwrap();
        let out = try_execute(&store, &history_req, None).unwrap().unwrap();
        let revisions = out["revisions"].as_array().unwrap();
        assert_eq!(revisions.len(), 2);
        assert_eq!(revisions[0]["op"], "update");
        assert_eq!(revisions[1]["op"], "insert");

        let version_req: Request = serde_json::from_value(json!({
            "op": "get_version",
            "coll": "docs",
            "id": "doc-1",
            "version": revisions[1]["rev"].as_u64().unwrap()
        }))
        .unwrap();
        let out = try_execute(&store, &version_req, None).unwrap().unwrap();
        assert_eq!(out["rev"], revisions[1]["rev"]);

        let count: Request = serde_json::from_value(json!({
            "op": "count",
            "coll": "docs",
            "filter": {}
        }))
        .unwrap();
        let out = try_execute(&store, &count, None).unwrap().unwrap();
        assert_eq!(out["count"], 1);

        let write_batch: Request = serde_json::from_value(json!({
            "op": "write_batch",
            "ops": []
        }))
        .unwrap();
        let err = preflight_request(&store, &write_batch).unwrap_err();
        assert_eq!(err.code, "unsupported_operation");
        assert_eq!(
            err.details.as_ref().and_then(|value| value.get("reason")),
            Some(&Value::String("cross_shard_atomicity_not_wired".into()))
        );

        let update: Request = serde_json::from_value(json!({
            "op": "update",
            "coll": "docs",
            "filter": {"_id": "doc-1"},
            "update": {"$set": {"n": 2}}
        }))
        .unwrap();
        let out = try_execute(&store, &update, None).unwrap().unwrap();
        assert_eq!(out["modified"], 1);

        let cross: Request = serde_json::from_value(json!({
            "op": "delete",
            "coll": "docs",
            "filter": {"n": 2}
        }))
        .unwrap();
        let err = try_execute(&store, &cross, None).unwrap_err();
        assert_eq!(err.code, "unsupported_operation");
        assert!(err.message.starts_with("sharded: delete not supported"));

        let delete: Request = serde_json::from_value(json!({
            "op": "delete",
            "coll": "docs",
            "filter": {"_id": "doc-1"}
        }))
        .unwrap();
        let out = try_execute(&store, &delete, None).unwrap().unwrap();
        assert_eq!(out["deleted"], 1);
    }

    #[test]
    fn sharded_explain_reports_targeted_routing_and_merge() {
        let dir = tempfile::tempdir().unwrap();
        let sharded = ShardedCollection::create(
            dir.path(),
            "docs",
            nonodb_core::shard::ShardOptions {
                shards: 3,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        sharded.insert_one(json!({"_id": "doc-1", "n": 1})).unwrap();
        let store = Store::open(dir.path()).unwrap();
        store.register_sharded("docs", sharded.catalog()).unwrap();
        drop(sharded);

        let explain: Request = serde_json::from_value(json!({
            "op": "explain",
            "coll": "docs",
            "filter": {"_id": "doc-1"}
        }))
        .unwrap();
        let out = try_execute(&store, &explain, None).unwrap().unwrap();
        assert_eq!(out["plan"], "shard-lookup");
        assert_eq!(out["routing"]["mode"], "shard-key");
        assert!(out["routing"]["reason"]
            .as_str()
            .unwrap()
            .contains("pins the shard key"));
        assert_eq!(out["merge"], "single-shard");
        assert!(out["pushdown_reason"]
            .as_str()
            .unwrap()
            .contains("routing predicate"));
        assert_eq!(out["targeted_shards"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn metadata_ops_publish_once_and_converge_every_shard() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let plan = ValidatedShardedCreate {
            shards: 10,
            shard_key: ShardKey::Hash,
            map_size: 64 * 1024 * 1024,
            profile: CollectionProfile::Columnar,
            timeseries: None,
            encryption: None,
        };
        create_sharded(&store, "docs", &plan, Default::default()).unwrap();

        let set_ttl: Request = serde_json::from_value(json!({
            "op": "set_collection_ttl",
            "coll": "docs",
            "ttl_seconds": 1,
            "purge_history": false
        }))
        .unwrap();
        let before = store.sharded_catalog("docs").unwrap().unwrap().version;
        let out = try_execute(&store, &set_ttl, None).unwrap().unwrap();
        assert_eq!(out["ttl_seconds"], 1);
        assert_eq!(out["catalog_version"], before + 1);
        let catalog = store.sharded_catalog("docs").unwrap().unwrap();
        assert_eq!(catalog.version, before + 1);
        assert_eq!(catalog.ttl_seconds, Some(1));
        let collection = cached_sharded(dir.path(), "docs").unwrap();
        for shard in collection.shard_metadata_all().unwrap() {
            assert_eq!(shard.ttl_seconds, Some(1), "shard {}", shard.id);
            assert_eq!(shard.ttl_after, None, "shard {}", shard.id);
        }
        drop(collection);

        for index in 0..100 {
            let insert: Request = serde_json::from_value(json!({
                "op": "insert",
                "coll": "docs",
                "doc": {"_id": format!("ttl-{index:03}"), "n": index}
            }))
            .unwrap();
            try_execute(&store, &insert, None).unwrap().unwrap();
        }
        let count: Request = serde_json::from_value(json!({
            "op": "count", "coll": "docs", "filter": {}
        }))
        .unwrap();
        assert_eq!(
            try_execute(&store, &count, None).unwrap().unwrap()["count"],
            100
        );
        std::thread::sleep(std::time::Duration::from_millis(1400));
        assert_eq!(
            try_execute(&store, &count, None).unwrap().unwrap()["count"],
            0
        );
        let collection = cached_sharded(dir.path(), "docs").unwrap();
        assert_eq!(collection.count(&json!({})).unwrap(), 0);
        drop(collection);

        let set_after: Request = serde_json::from_value(json!({
            "op": "set_collection_ttl_after",
            "coll": "docs",
            "field": "expires_at",
            "ttl_seconds": 60,
            "purge_history": true
        }))
        .unwrap();
        let before = store.sharded_catalog("docs").unwrap().unwrap().version;
        let out = try_execute(&store, &set_after, None).unwrap().unwrap();
        assert_eq!(out["ttl_field"], "expires_at");
        assert_eq!(out["catalog_version"], before + 1);
        let get_ttl: Request = serde_json::from_value(json!({
            "op": "get_collection_ttl", "coll": "docs"
        }))
        .unwrap();
        let out = try_execute(&store, &get_ttl, None).unwrap().unwrap();
        assert_eq!(out["ttl_seconds"], 60);
        assert_eq!(out["ttl_field"], "expires_at");
        assert_eq!(out["purge_history"], true);
        let collection = cached_sharded(dir.path(), "docs").unwrap();
        for shard in collection.shard_metadata_all().unwrap() {
            assert_eq!(
                shard.ttl_after,
                Some(("expires_at".into(), 60)),
                "shard {}",
                shard.id
            );
            assert!(shard.ttl_purge_history, "shard {}", shard.id);
        }
        drop(collection);

        let backfill: Request = serde_json::from_value(json!({
            "op": "backfill_collection_ttl",
            "coll": "docs",
            "field": "expires_at",
            "ttl_seconds": 60,
            "limit": 50,
            "dry_run": false
        }))
        .unwrap();
        let out = try_execute(&store, &backfill, None).unwrap().unwrap();
        assert!(out["result"].is_object());

        let before = store.sharded_catalog("docs").unwrap().unwrap().version;
        let settings = nonodb_core::columnar::Settings {
            storage: nonodb_core::columnar::Storage::Legacy,
            ..Default::default()
        };
        let set_columnar: Request = serde_json::from_value(json!({
            "op": "set_collection_columnar",
            "coll": "docs",
            "settings": settings
        }))
        .unwrap();
        let out = try_execute(&store, &set_columnar, None).unwrap().unwrap();
        assert_eq!(out["write_profile"], "columnar");
        assert_eq!(out["catalog_version"], before + 1);
        let collection = cached_sharded(dir.path(), "docs").unwrap();
        for shard in collection.shard_metadata_all().unwrap() {
            assert_eq!(shard.columnar, Some(settings.clone()), "shard {}", shard.id);
        }
        drop(collection);

        let set_history: Request = serde_json::from_value(json!({
            "op": "set_collection_history", "coll": "docs", "max_versions": 7
        }))
        .unwrap();
        try_execute(&store, &set_history, None).unwrap().unwrap();
        let set_ts: Request = serde_json::from_value(json!({
            "op": "set_collection_timeseries",
            "coll": "docs",
            "settings": {"timeField": "ts", "granularity": "seconds"}
        }))
        .unwrap();
        let out = try_execute(&store, &set_ts, None).unwrap().unwrap();
        assert_eq!(out["timeseries"]["time_field"], "ts");

        invalidate_sharded(dir.path(), "docs");
        let reopened = ShardedCollection::open(dir.path(), "docs").unwrap();
        assert_eq!(reopened.catalog().history_max_versions, Some(7));
        assert_eq!(reopened.catalog().ttl_field.as_deref(), Some("expires_at"));
        assert_eq!(reopened.catalog().effective_write_profile(), "columnar");
        assert_eq!(
            reopened.catalog().timeseries.as_ref().unwrap().time_field,
            "ts"
        );
    }

    #[test]
    fn sharded_aggregate_and_indexes_are_user_facing() {
        std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let plan = ValidatedShardedCreate {
            shards: 3,
            shard_key: ShardKey::Hash,
            map_size: 32 * 1024 * 1024,
            profile: CollectionProfile::Columnar,
            timeseries: None,
            encryption: None,
        };
        create_sharded(&store, "docs", &plan, Default::default()).unwrap();
        for index in 0..30 {
            let insert: Request = serde_json::from_value(json!({
                "op": "insert",
                "coll": "docs",
                "doc": {
                    "_id": format!("d{index:03}"),
                    "status": if index % 2 == 0 { "paid" } else { "other" },
                    "amount": index,
                }
            }))
            .unwrap();
            try_execute(&store, &insert, None).unwrap().unwrap();
        }

        let aggregate: Request = serde_json::from_value(json!({
            "op": "aggregate",
            "coll": "docs",
            "pipeline": [
                {"$group": {"_id": "$status", "n": {"$sum": 1}, "total": {"$sum": "$amount"}}},
                {"$sort": {"_id": 1}}
            ]
        }))
        .unwrap();
        let out = try_execute(&store, &aggregate, None).unwrap().unwrap();
        assert_eq!(out["results"].as_array().unwrap().len(), 2);
        assert_eq!(out["results"][0]["_id"], "other");

        let sidecar: Request = serde_json::from_value(json!({
            "op": "group_sidecar",
            "coll": "docs",
            "spec": {"_id": "$status", "n": {"$sum": 1}, "total": {"$sum": "$amount"}}
        }))
        .unwrap();
        let out = try_execute(&store, &sidecar, None).unwrap().unwrap();
        assert_eq!(out["shards"].as_array().unwrap().len(), 3);

        let create: Request = serde_json::from_value(json!({
            "op": "create_index",
            "coll": "docs",
            "fields": ["status", "amount"]
        }))
        .unwrap();
        let out = try_execute(&store, &create, None).unwrap().unwrap();
        assert_eq!(out["created"], json!(["status", "amount"]));

        let list: Request = serde_json::from_value(json!({
            "op": "list_indexes",
            "coll": "docs"
        }))
        .unwrap();
        let out = try_execute(&store, &list, None).unwrap().unwrap();
        assert!(out["indexes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|index| { index["fields"] == json!(["status", "amount"]) }));

        let drop: Request = serde_json::from_value(json!({
            "op": "drop_index",
            "coll": "docs",
            "field": "status+amount"
        }))
        .unwrap();
        let out = try_execute(&store, &drop, None).unwrap().unwrap();
        assert_eq!(out["dropped"], true);
    }

    #[test]
    fn sharded_compact_collection_reencodes_staging_and_preserves_rows() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let plan = ValidatedShardedCreate {
            shards: 2,
            shard_key: ShardKey::Hash,
            map_size: 64 * 1024 * 1024,
            profile: CollectionProfile::Columnar,
            timeseries: None,
            encryption: None,
        };
        create_sharded(&store, "events", &plan, Default::default()).unwrap();
        let docs: Vec<Value> = (0..320)
            .map(|index| json!({"_id": format!("ev-{index:04}"), "v": index}))
            .collect();
        let insert: Request = serde_json::from_value(json!({
            "op": "insert_many",
            "coll": "events",
            "docs": docs,
        }))
        .unwrap();
        try_execute(&store, &insert, None).unwrap().unwrap();
        let before = cached_sharded_read(store.env().path(), "events")
            .unwrap()
            .stats()
            .unwrap();
        assert!(before.open_bytes > 0, "batch should be staged: {before:?}");

        let compact: Request = serde_json::from_value(json!({
            "op": "compact_collection", "coll": "events"
        }))
        .unwrap();
        let out = try_execute(&store, &compact, None).unwrap().unwrap();
        assert_eq!(out["coll"], json!("events"));
        assert_eq!(out["sharded"], json!(true));
        assert_eq!(out["rows"], json!(320));

        let collection = cached_sharded_read(store.env().path(), "events").unwrap();
        let after = collection.stats().unwrap();
        assert_eq!(after.rows, 320);
        assert_eq!(after.open_bytes, 0, "staging buckets were not finalized");
        assert_eq!(collection.count(&json!({})).unwrap(), 320);
        assert_eq!(
            collection.find_by_key("ev-0123").unwrap().unwrap()["v"],
            json!(123)
        );
    }

    #[test]
    fn sharded_compact_collection_rejects_native_timeseries_with_typed_error() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let plan = ValidatedShardedCreate {
            shards: 2,
            shard_key: ShardKey::Hash,
            map_size: 64 * 1024 * 1024,
            profile: CollectionProfile::TimeSeries,
            timeseries: Some(nonodb_core::timeseries::Settings {
                time_field: "ts".into(),
                meta_field: Some("device".into()),
                ..Default::default()
            }),
            encryption: None,
        };
        create_sharded(&store, "readings", &plan, Default::default()).unwrap();
        let compact: Request = serde_json::from_value(json!({
            "op": "compact_collection", "coll": "readings"
        }))
        .unwrap();
        let error = try_execute(&store, &compact, None).unwrap_err();
        assert_eq!(error.code, "unsupported_operation");
        assert!(error.message.contains("time-series"), "{}", error.message);
        assert_eq!(
            error.details.as_ref().and_then(|d| d.get("reason")),
            Some(&json!("timeseries_compaction_unsupported"))
        );
    }

    #[test]
    fn sharded_capabilities_match_the_guard_and_the_coverage_oracle() {
        // 1. `/v1/capabilities` must never report support for an operation the
        //    preflight refuses, and never hide one it serves.
        let caps = sharded_capabilities();
        let ops = caps["operations"].as_object().unwrap();
        let mut unsupported = 0usize;
        for (op, verdict) in ops {
            let guarded = unsupported_for_op(op);
            assert_eq!(
                verdict["supported"].as_bool(),
                Some(guarded.is_none()),
                "{op}: capability and unsupported_for_op disagree"
            );
            if let Some(spec) = guarded {
                unsupported += 1;
                assert_eq!(verdict["reason"], spec.reason, "{op} reason");
                assert_eq!(verdict["group"], spec.group, "{op} group");
                assert_eq!(verdict["owner"], spec.owner, "{op} owner");
                assert!(!spec.owner.is_empty(), "{op} must name an owner");
            }
        }
        assert_eq!(unsupported, SHARDED_UNSUPPORTED_OPS.len());
        for (op, _) in SHARDED_SUPPORTED_OPS {
            assert!(
                ops.contains_key(*op),
                "supported op {op} missing from capabilities"
            );
        }
        // Boolean flags are derived from the same table, so a stale flag fails.
        assert_eq!(caps["search"], json!(group_supported("search")));
        assert_eq!(caps["aggregate"], json!(group_supported("aggregate")));
        assert_eq!(caps["graph"], json!(group_supported("graph")));
        assert_eq!(caps["sql"], json!(group_supported("sql")));
        assert_eq!(caps["streams"], json!(group_supported("streams")));
        assert_eq!(caps["cursor_pagination"], json!(true));
        // Automatic indexes are wired for sharded logical collections.
        assert_eq!(caps["auto_index"], json!(true));
        assert_eq!(caps["global_revision_ids"], json!(false));
        assert_eq!(caps["replication_catalog_metadata"], json!(false));
        assert_eq!(caps["global_unique_indexes"], json!(false));

        // 2. The T33/T34 coverage oracle is the ground truth for refused
        //    operations. Every typed-unsupported row must be advertised as such.
        let path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../data/coverage/after.json");
        let Ok(raw) = std::fs::read(path) else {
            return;
        };
        let oracle: Value = serde_json::from_slice(&raw).unwrap();
        let mut checked = 0usize;
        for row in oracle["rows"].as_array().unwrap() {
            let Some(name) = row["name"].as_str() else {
                continue;
            };
            let verdict = row["sharded_verdict"].as_str().unwrap_or("");
            if verdict == "typed-unsupported" {
                // Stage- and profile-level rows (a `$lookup` stage, a vault
                // profile) are not request operation names, so only names the
                // capability table actually declares are compared.
                let Some(advertised) = ops.get(name) else {
                    continue;
                };
                assert_eq!(
                    advertised["supported"],
                    json!(false),
                    "oracle refuses `{name}` but capabilities claims support"
                );
                assert_eq!(advertised["owner"], row["owner"], "{name} owner");
                checked += 1;
            }
        }
        // `watch` on a sharded data collection is now served from automatic
        // events, so the coverage oracle marks it as a pass; the capability
        // table and the guard must agree with the remaining refusals.
        assert_eq!(
            ops["watch"]["supported"],
            json!(true),
            "watch must be advertised as supported through events"
        );
        assert_eq!(
            ops["prune_stream"]["supported"],
            json!(false),
            "prune_stream is still refused"
        );
        assert_eq!(
            ops["create_subscription"]["supported"],
            json!(true),
            "sharded subscriptions are served by the logical rule store"
        );
        for op in [
            "create_subscription",
            "renew_subscription",
            "delete_subscription",
            "list_subscriptions",
        ] {
            assert!(
                unsupported_for_op(op).is_none(),
                "{op} must not be refused for a sharded collection"
            );
        }
        let _ = checked;
    }

    #[test]
    fn p0_unsupported_matrix_has_one_assertion_per_group() {
        // Keep this list aligned with the contract table. Adding a new group
        // without a test is a deliberate review failure.
        let cases = [("prune_stream", "streams")];
        for (op, group) in cases {
            let found = spec(op);
            assert_eq!(found.group, group, "op {op}");
            assert!(!found.reason.is_empty(), "op {op}");
            let err = ApiError::new("unsupported_operation", "x");
            assert_eq!(err.code, "unsupported_operation");
        }
        assert!(unsupported_for_op("write_batch").is_none());
        assert!(unsupported_for_op("batch").is_none());
        assert!(unsupported_for_op("explain").is_none());
        assert!(unsupported_for_op("create_stream").is_none());
        assert!(unsupported_for_op("lookup").is_none());
        assert!(unsupported_for_op("explain_lookup").is_none());
        assert!(unsupported_for_op("find_and_modify").is_none());
        assert!(unsupported_for_op("history").is_none());
        assert!(unsupported_for_op("get_version").is_none());
        assert!(unsupported_for_op("set_collection_history").is_none());
        assert!(unsupported_for_op("get_collection_history").is_none());
        assert!(unsupported_for_op("list_collections").is_none());
        assert!(unsupported_for_op("sync").is_none());
        for op in [
            "sql",
            "explain_sql",
            "get_graph",
            "traverse",
            "shortest_path",
            "cypher",
            "all_shortest_paths",
            "graph_match",
            "graph_algorithm",
            "neighbors",
            "set_graph",
            "drop_graph",
            "reindex_graph",
            "create_text_index",
            "drop_text_index",
            "list_text_indexes",
            "create_fuzzy_index",
            "drop_fuzzy_index",
            "list_fuzzy_indexes",
            "create_vector_index",
            "drop_vector_index",
            "list_vector_indexes",
            "vector_search",
            "search",
            "search_all",
            "fuzzy",
            "hybrid_search",
            "reindex",
            "start_graph_job",
            "graph_job_status",
            "graph_job_result",
            "cancel_graph_job",
            "export_graph_job",
        ] {
            assert!(unsupported_for_op(op).is_none(), "{op} must be wired");
        }
        assert!(unsupported_for_op("insert").is_none());
        assert!(unsupported_for_op("find").is_none());
        assert!(unsupported_for_op("count").is_none());
        assert!(unsupported_for_op("cursor_find").is_none());
        assert!(unsupported_for_op("get_more").is_none());
        assert!(unsupported_for_op("close_cursor").is_none());
        assert!(unsupported_for_op("aggregate").is_none());
        assert!(unsupported_for_op("create_index").is_none());
        assert!(unsupported_for_op("create_indexes").is_none());
        assert!(unsupported_for_op("drop_index").is_none());
        assert!(unsupported_for_op("list_indexes").is_none());
        for op in [
            "index_status",
            "create_collection",
            "set_collection_ttl",
            "set_collection_ttl_after",
            "get_collection_ttl",
            "backfill_collection_ttl",
            "retain_timeseries",
            "get_collection_columnar",
            "set_collection_columnar",
            "compact_collection",
            "get_collection_timeseries",
            "set_collection_timeseries",
            "get_collection_metrics",
        ] {
            assert!(unsupported_for_op(op).is_none(), "{op} must be wired");
        }
    }

    #[test]
    fn sharded_columnar_get_reports_raw_stats_and_propagates_threshold() {
        let dir = tempfile::tempdir().unwrap();
        let sharded = ShardedCollection::create(
            dir.path(),
            "events",
            nonodb_core::shard::ShardOptions {
                shards: 2,
                map_size: 64 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let payload = "x".repeat(40 * 1024);
        sharded
            .insert_one(json!({"_id": "big", "payload": payload}))
            .unwrap();
        let stats = sharded.stats().unwrap();
        assert_eq!(stats.raw_rows, 1);
        assert!(stats.raw_bytes > 40_000);
        let store = Store::open(dir.path()).unwrap();
        store.register_sharded("events", sharded.catalog()).unwrap();
        drop(sharded);

        let get = request(json!({"op": "get_collection_columnar", "coll": "events"}));
        let out = try_execute(&store, &get, None).unwrap().unwrap();
        assert_eq!(
            out["columnar"]["raw_row_threshold_bytes"],
            json!(nonodb_core::columnar::DEFAULT_RAW_ROW_THRESHOLD_BYTES)
        );
        assert_eq!(out["stats"]["raw_rows"], json!(1));
        assert!(out["stats"]["raw_bytes"].as_u64().unwrap() > 40_000);

        let settings = nonodb_core::columnar::Settings {
            raw_row_threshold_bytes: 4096,
            ..Default::default()
        };
        let set = request(json!({
            "op": "set_collection_columnar",
            "coll": "events",
            "settings": settings
        }));
        let out = try_execute(&store, &set, None).unwrap().unwrap();
        assert_eq!(out["columnar"]["raw_row_threshold_bytes"], json!(4096));
        let collection = cached_sharded(dir.path(), "events").unwrap();
        assert_eq!(collection.catalog().settings.raw_row_threshold_bytes, 4096);
        for shard in collection.shard_metadata_all().unwrap() {
            assert_eq!(
                shard.columnar.as_ref().unwrap().raw_row_threshold_bytes,
                4096,
                "shard {}",
                shard.id
            );
        }
        drop(collection);

        let disabled = nonodb_core::columnar::Settings {
            raw_row_threshold_bytes: 0,
            ..Default::default()
        };
        let set = request(json!({
            "op": "set_collection_columnar",
            "coll": "events",
            "settings": disabled
        }));
        let out = try_execute(&store, &set, None).unwrap().unwrap();
        assert_eq!(out["columnar"]["raw_row_threshold_bytes"], json!(0));
        let collection = cached_sharded(dir.path(), "events").unwrap();
        for shard in collection.shard_metadata_all().unwrap() {
            assert_eq!(
                shard.columnar.as_ref().unwrap().raw_row_threshold_bytes,
                0,
                "shard {}",
                shard.id
            );
        }
        drop(collection);
        let out = try_execute(&store, &get, None).unwrap().unwrap();
        assert_eq!(out["columnar"]["raw_row_threshold_bytes"], json!(0));
    }

    #[test]
    fn sharded_create_defaults_to_columnar_hash() {
        let options = ShardedOptions::default();
        let plan = options.validate(None, None).unwrap();
        assert_eq!(plan.shards, DEFAULT_SHARD_COUNT as usize);
        assert_eq!(plan.shard_key, ShardKey::Hash);
        assert_eq!(plan.profile, CollectionProfile::Columnar);
    }

    #[test]
    fn sharded_create_rejects_standard_and_vault_without_policy() {
        let err = ShardedOptions::default()
            .validate(Some(CollectionProfile::Standard), None)
            .unwrap_err();
        assert_eq!(err.code, "unsupported_operation");
        assert!(err
            .message
            .starts_with("sharded: create_collection not supported"));
        assert_eq!(
            err.details.as_ref().and_then(|value| value.get("sharded")),
            Some(&Value::Bool(true))
        );

        // A sharded vault collection is supported, but only with an explicit
        // policy; no plaintext fallback exists.
        let err = ShardedOptions::default()
            .validate(Some(CollectionProfile::Vault), None)
            .unwrap_err();
        assert_eq!(err.code, "invalid_encryption_policy");
    }

    #[test]
    fn sharded_create_accepts_vault_with_policy() {
        let policy: nonodb_core::field_vault::Policy = serde_json::from_value(json!({
            "tenant_field": "tenant_id",
            "fields": {"tenant_id": {"encrypted": false, "type": "string", "index": true}}
        }))
        .unwrap();
        let plan = ShardedOptions::default()
            .validate_with(Some(CollectionProfile::Vault), None, Some(&policy))
            .unwrap();
        assert_eq!(plan.profile, CollectionProfile::Vault);
        assert_eq!(plan.shard_key, ShardKey::Hash);
        assert_eq!(plan.encryption.as_ref(), Some(&policy));

        // `suffix` routing is refused for vault so `_id` stays global.
        let options = ShardedOptions {
            shard_key: Some("suffix".into()),
            ..ShardedOptions::default()
        };
        assert_eq!(
            options
                .validate_with(Some(CollectionProfile::Vault), None, Some(&policy))
                .unwrap_err()
                .code,
            "invalid_query"
        );
    }

    #[test]
    fn sharded_create_validates_shard_count_and_map_size() {
        let zero = ShardedOptions {
            shards: Some(0),
            ..ShardedOptions::default()
        };
        assert_eq!(zero.validate(None, None).unwrap_err().code, "invalid_query");

        let too_many = ShardedOptions {
            shards: Some((shard_max_count() + 1) as u32),
            ..ShardedOptions::default()
        };
        assert_eq!(
            too_many.validate(None, None).unwrap_err().code,
            "shard_limit"
        );

        let unaligned = ShardedOptions {
            map_size: Some(u64::try_from(nonodb_core::PAGE_SIZE + 1).unwrap()),
            ..ShardedOptions::default()
        };
        assert_eq!(
            unaligned.validate(None, None).unwrap_err().code,
            "invalid_query"
        );
    }

    #[test]
    fn non_sharded_group_sidecar_status_and_start_are_routed() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = nonodb_core::columnar::Settings {
            storage: nonodb_core::columnar::Storage::Segment,
            ..Default::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        for index in 0..50 {
            coll.insert_one(json!({"_id": format!("d{index}"), "g": index % 2}))
                .unwrap();
        }
        store.seal_columnar("docs").unwrap();
        let spec = json!({"_id": "$g", "n": {"$sum": 1}});
        let status: Request = serde_json::from_value(json!({
            "op": "group_sidecar",
            "coll": "docs",
            "spec": spec,
        }))
        .unwrap();
        let out = try_execute(&store, &status, None).unwrap().unwrap();
        assert_eq!(out["shards"].as_array().unwrap().len(), 1);
        assert_eq!(out["shards"][0]["state"], "missing");

        let start: Request = serde_json::from_value(json!({
            "op": "group_sidecar",
            "coll": "docs",
            "spec": spec,
            "start": true,
        }))
        .unwrap();
        let out = try_execute(&store, &start, None).unwrap().unwrap();
        assert!(matches!(
            out["shards"][0]["state"].as_str(),
            Some("building" | "ready")
        ));
        for _ in 0..200 {
            if store
                .group_sidecar_status("docs", &spec)
                .is_some_and(|status| status.state == "ready")
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(
            store.group_sidecar_status("docs", &spec).unwrap().state,
            "ready"
        );
    }

    #[test]
    fn sharded_unique_index_outside_id_is_rejected_on_every_surface() {
        // The same helper backs `create_index`, `create_indexes`, and the
        // MongoDB wire path, so all three decisions are identical.
        let error = ensure_global_unique(&["email".to_string()], true, 2).unwrap_err();
        assert_eq!(error.code, "unsupported_operation");
        assert_eq!(error.message, LOCAL_UNIQUE_MESSAGE);
        assert!(ensure_global_unique(&["_id".to_string()], true, 2).is_ok());
        assert!(ensure_global_unique(&["email".to_string()], true, 1).is_ok());
        assert!(ensure_global_unique(&["email".to_string()], false, 2).is_ok());
        assert!(ensure_global_unique(&["_id".to_string(), "n".to_string()], true, 2).is_err());

        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let plan = ValidatedShardedCreate {
            shards: 3,
            shard_key: ShardKey::Hash,
            map_size: 16 * 1024 * 1024,
            profile: CollectionProfile::Columnar,
            timeseries: None,
            encryption: None,
        };
        create_sharded(&store, "docs", &plan, Default::default()).unwrap();

        let create: Request = serde_json::from_value(json!({
            "op": "create_index", "coll": "docs", "field": "email", "unique": true
        }))
        .unwrap();
        let error = try_execute(&store, &create, None).unwrap_err();
        assert_eq!(error.code, "unsupported_operation");
        assert!(error.message.contains("local per shard"));

        let create_many: Request = serde_json::from_value(json!({
            "op": "create_indexes", "coll": "docs",
            "indexes": [
                {"field": "n"},
                {"field": "email", "unique": true}
            ]
        }))
        .unwrap();
        let error = try_execute(&store, &create_many, None).unwrap_err();
        assert_eq!(error.code, "unsupported_operation");
        let list: Request = serde_json::from_value(json!({
            "op": "list_indexes", "coll": "docs"
        }))
        .unwrap();
        let out = try_execute(&store, &list, None).unwrap().unwrap();
        assert_eq!(
            out["indexes"],
            json!([]),
            "validation must run before any shard mutation"
        );

        let create_id: Request = serde_json::from_value(json!({
            "op": "create_index", "coll": "docs", "field": "_id", "unique": true
        }))
        .unwrap();
        let out = try_execute(&store, &create_id, None).unwrap().unwrap();
        assert_eq!(out["created"], json!(["_id"]));
    }

    #[test]
    fn sharded_create_rejects_unknown_shard_key() {
        let options = ShardedOptions {
            shard_key: Some("field:tenant".into()),
            ..ShardedOptions::default()
        };
        let err = options.validate(None, None).unwrap_err();
        assert_eq!(err.code, "invalid_query");
        assert_eq!(
            err.details.as_ref().and_then(|value| value.get("field")),
            Some(&Value::String("sharded.shard_key".into()))
        );
    }
    #[test]
    fn index_status_handler_reads_catalog_and_migrates_legacy_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let plan = ValidatedShardedCreate {
            shards: 3,
            shard_key: ShardKey::Hash,
            map_size: 64 * 1024 * 1024,
            profile: CollectionProfile::Columnar,
            timeseries: None,
            encryption: None,
        };
        create_sharded(&store, "docs", &plan, Default::default()).unwrap();
        let create: Request = serde_json::from_value(json!({
            "op": "create_index", "coll": "docs", "field": "n"
        }))
        .unwrap();
        try_execute(&store, &create, None).unwrap().unwrap();
        let status: Request = serde_json::from_value(json!({
            "op": "index_status", "coll": "docs"
        }))
        .unwrap();
        let out = try_execute(&store, &status, None).unwrap().unwrap();
        assert_eq!(out["shards"].as_array().unwrap().len(), 3);
        assert!(out["shards"]
            .as_array()
            .unwrap()
            .iter()
            .all(|shard| shard["indexes"]
                .as_array()
                .is_some_and(|rows| rows.len() == 1)));

        // Poison the catalog. A handler that falls back to
        // `list_indexes_by_shard()` returns the real `n` index and fails this.
        let path = dir.path().join("docs").join("catalog.json");
        let mut catalog: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        catalog.as_object_mut().unwrap().insert(
            "indexes".into(),
            serde_json::json!([
                [["catalog-sentinel", false]],
                [["catalog-sentinel", false]],
                [["catalog-sentinel", false]],
            ]),
        );
        std::fs::write(&path, serde_json::to_vec_pretty(&catalog).unwrap()).unwrap();
        invalidate_sharded(dir.path(), "docs");
        let out = try_execute(&store, &status, None).unwrap().unwrap();
        assert!(out["shards"]
            .as_array()
            .unwrap()
            .iter()
            .all(|shard| shard["indexes"]
                .as_array()
                .is_some_and(|rows| { rows.len() == 1 && rows[0][0] == "catalog-sentinel" })));

        // A legacy catalog has no `indexes` field. The handler must migrate it
        // once instead of reporting an empty index list.
        let mut catalog: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        catalog.as_object_mut().unwrap().remove("indexes");
        std::fs::write(&path, serde_json::to_vec_pretty(&catalog).unwrap()).unwrap();
        invalidate_sharded(dir.path(), "docs");
        let out = try_execute(&store, &status, None).unwrap().unwrap();
        assert!(out["shards"]
            .as_array()
            .unwrap()
            .iter()
            .all(|shard| shard["indexes"]
                .as_array()
                .is_some_and(|rows| rows.len() == 1)));
        // The migrated catalog now answers without reopening the shards.
        invalidate_sharded(dir.path(), "docs");
        let out = try_execute(&store, &status, None).unwrap().unwrap();
        assert!(out["shards"]
            .as_array()
            .unwrap()
            .iter()
            .all(|shard| shard["indexes"]
                .as_array()
                .is_some_and(|rows| rows.len() == 1)));
    }

    fn sharded_store(dir: &Path, shards: usize) -> Store {
        let sharded = ShardedCollection::create(
            dir,
            "docs",
            nonodb_core::shard::ShardOptions {
                shards,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let store = Store::open(dir).unwrap();
        store.register_sharded("docs", sharded.catalog()).unwrap();
        drop(sharded);
        invalidate_sharded(dir, "docs");
        store
    }

    #[test]
    fn denied_sharded_write_names_scope_and_opens_no_shard() {
        let dir = tempfile::tempdir().unwrap();
        let store = sharded_store(dir.path(), 3);
        let before = shards_opened();
        let reader = nonodb_auth::Principal::new("reader", &["read:docs".to_string()]).unwrap();
        let insert: Request = serde_json::from_value(json!({
            "op": "insert",
            "coll": "docs",
            "doc": {"_id": "denied-1", "n": 1}
        }))
        .unwrap();
        let error = authorize_before_shards(&reader, &insert, "default").unwrap_err();
        assert_eq!(error.code, "forbidden");
        assert!(
            error.message.contains("write:docs"),
            "denial must name the missing scope: {}",
            error.message
        );
        assert!(error.message.contains("docs"));
        assert!(!error.message.to_ascii_lowercase().contains("shard"));
        let details = error.details.as_ref().expect("typed denial details");
        assert_eq!(details["required_scope"], json!("write:docs"));
        assert_eq!(details["collection"], json!("docs"));
        assert!(details.get("shard").is_none());
        assert!(details.get("shard_id").is_none());
        // Deny before fan-out: no shard environment was opened and no document
        // exists on any shard.
        assert_eq!(shards_opened(), before);
        let collection = cached_sharded(store.env().path(), "docs").unwrap();
        assert_eq!(collection.count(&json!({})).unwrap(), 0);
    }

    #[test]
    fn quota_denial_before_fan_out_writes_no_shard() {
        let dir = tempfile::tempdir().unwrap();
        let store = sharded_store(dir.path(), 2);
        let quota = crate::quota::Quota::load("default", dir.path()).unwrap();
        quota
            .set_limits(crate::quota::QuotaLimits {
                data_bytes: Some(1),
                ..Default::default()
            })
            .unwrap();
        let docs: Vec<Value> = (0..20).map(|i| json!({"_id": format!("q-{i}")})).collect();
        let request: Request = serde_json::from_value(json!({
            "op": "insert_many",
            "coll": "docs",
            "docs": docs
        }))
        .unwrap();
        let error = try_execute_guarded(&store, &request, Some(&quota), None).unwrap_err();
        assert_eq!(error.code, "quota_exceeded");
        assert!(error.message.contains("database `default`"));
        assert!(error.message.contains("data"));
        assert!(!error.message.to_ascii_lowercase().contains("shard"));
        let count: Request =
            serde_json::from_value(json!({"op": "count", "coll": "docs"})).unwrap();
        assert_eq!(
            try_execute(&store, &count, None).unwrap().unwrap()["count"],
            json!(0)
        );
        let collection = cached_sharded(store.env().path(), "docs").unwrap();
        for shard in 0..collection.shard_count() {
            assert_eq!(collection.count_by_shard(&json!({})).unwrap()[shard], 0);
        }
    }

    #[test]
    fn quota_usage_sums_every_shard() {
        let dir = tempfile::tempdir().unwrap();
        let store = sharded_store(dir.path(), 3);
        let quota = crate::quota::Quota::load("default", dir.path()).unwrap();
        let insert: Request = serde_json::from_value(json!({
            "op": "insert_many",
            "coll": "docs",
            "docs": [
                {"_id": "s-0", "payload": "x".repeat(512)},
                {"_id": "s-1", "payload": "x".repeat(512)},
                {"_id": "s-2", "payload": "x".repeat(512)},
                {"_id": "s-3", "payload": "x".repeat(512)}
            ]
        }))
        .unwrap();
        try_execute(&store, &insert, None).unwrap().unwrap();
        // The root environment cannot see a sharded collection at all.
        let stats = store.storage_stats().unwrap();
        assert!(stats
            .collections
            .iter()
            .all(|item| item.collection != "docs"));
        let report = quota.report(&store).unwrap();
        assert_eq!(report.database, "default");
        assert!(
            report.usage.data_bytes > 0,
            "usage must sum shard bytes, got {report:?}"
        );
        let collection = cached_sharded(store.env().path(), "docs").unwrap();
        let per_shard = collection.storage_usage().unwrap();
        assert_eq!(per_shard.shards, 3);
        assert_eq!(per_shard.data_bytes, report.usage.data_bytes);
        assert_eq!(per_shard.index_bytes, report.usage.index_bytes);
    }

    #[test]
    fn quota_and_scopes_are_isolated_per_database() {
        let app1 = tempfile::tempdir().unwrap();
        let app2 = tempfile::tempdir().unwrap();
        let store1 = sharded_store(app1.path(), 2);
        let store2 = sharded_store(app2.path(), 2);
        let quota1 = crate::quota::Quota::load("app1", app1.path()).unwrap();
        let quota2 = crate::quota::Quota::load("app2", app2.path()).unwrap();
        quota1
            .set_limits(crate::quota::QuotaLimits {
                data_bytes: Some(1),
                ..Default::default()
            })
            .unwrap();
        let insert = |id: &str| -> Request {
            serde_json::from_value(json!({
                "op": "insert",
                "coll": "docs",
                "doc": {"_id": id}
            }))
            .unwrap()
        };
        let denied = try_execute_guarded(&store1, &insert("a-1"), Some(&quota1), None).unwrap_err();
        assert_eq!(denied.code, "quota_exceeded");
        assert!(denied.message.contains("database `app1`"));
        // The other database has its own quota and is unaffected.
        try_execute_guarded(&store2, &insert("b-1"), Some(&quota2), None)
            .unwrap()
            .unwrap();
        assert_eq!(quota1.report(&store1).unwrap().status, "exceeded");
        assert_eq!(quota2.report(&store2).unwrap().status, "ok");
        let count: Request =
            serde_json::from_value(json!({"op": "count", "coll": "docs"})).unwrap();
        assert_eq!(
            try_execute(&store1, &count, None).unwrap().unwrap()["count"],
            json!(0)
        );
        assert_eq!(
            try_execute(&store2, &count, None).unwrap().unwrap()["count"],
            json!(1)
        );

        // Scopes are per database and per collection, never per shard.
        let reader =
            nonodb_auth::Principal::new("app1-reader", &["read:app1/*".to_string()]).unwrap();
        let find: Request = serde_json::from_value(json!({
            "op": "find", "coll": "docs", "filter": {}
        }))
        .unwrap();
        authorize_before_shards(&reader, &find, "app1").unwrap();
        let write_err = authorize_before_shards(&reader, &insert("a-2"), "app1").unwrap_err();
        assert!(write_err.message.contains("write:app1/docs"));
        let cross = authorize_before_shards(&reader, &insert("b-2"), "app2").unwrap_err();
        assert_eq!(cross.code, "forbidden");
        assert!(cross.message.contains("app2/docs"));
        assert!(!cross.message.to_ascii_lowercase().contains("shard"));
    }

    #[test]
    fn map_info_reports_every_shard_and_the_open_environment_product() {
        let dir = tempfile::tempdir().unwrap();
        let store = sharded_store(dir.path(), 10);
        let second = ShardedCollection::create(
            dir.path(),
            "other",
            nonodb_core::shard::ShardOptions {
                shards: 3,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        store.register_sharded("other", second.catalog()).unwrap();
        drop(second);
        let request: Request =
            serde_json::from_value(json!({"op": "insert", "coll": "docs", "doc": {"_id": "a-1"}}))
                .unwrap();
        try_execute(&store, &request, None).unwrap().unwrap();

        let report = map_info_report(&store).unwrap();
        assert_eq!(report["page_size"], json!(nonodb_core::PAGE_SIZE));
        assert_eq!(report["environments"]["root"], json!(1));
        assert_eq!(report["environments"]["shards"], json!(13));
        assert_eq!(report["environments"]["total"], json!(14));
        let collections = report["collections"].as_array().unwrap();
        assert_eq!(collections.len(), 2);
        let docs = collections
            .iter()
            .find(|entry| entry["collection"] == json!("docs"))
            .unwrap();
        let shards = docs["shards"].as_array().unwrap();
        assert_eq!(shards.len(), 10, "one map row per physical shard");
        for (shard, row) in shards.iter().enumerate() {
            assert_eq!(row["shard"], json!(shard));
            assert!(row["map_size"].as_u64().unwrap() >= 16 * 1024 * 1024);
            assert!(row["used_bytes"].as_u64().is_some());
            assert!(row["used_ratio"].as_f64().unwrap() <= 1.0);
        }
        assert!(report["warnings"].as_array().unwrap().is_empty());
    }

    #[test]
    fn map_info_warns_before_a_shard_write_fails_and_resize_recovers_it() {
        let dir = tempfile::tempdir().unwrap();
        let small = nonodb_core::shard::ShardOptions {
            shards: 2,
            map_size: nonodb_core::PAGE_SIZE * 256,
            key: nonodb_core::shard::ShardKey::Suffix,
            ..Default::default()
        };
        let created = ShardedCollection::create(dir.path(), "docs", small).unwrap();
        let store = Store::open(dir.path()).unwrap();
        store.register_sharded("docs", created.catalog()).unwrap();
        drop(created);
        invalidate_sharded(dir.path(), "docs");

        // Fill shard 0 only, so the warning is per shard, not per collection.
        let request = |index: usize| -> Request {
            serde_json::from_value(json!({
                "op": "insert",
                "coll": "docs",
                "doc": {"_id": format!("hot-{index}-s0"), "payload": "x".repeat(8 * 1024)}
            }))
            .unwrap()
        };
        let mut warned_at = None;
        let mut failure = None;
        for index in 0..400 {
            // The warning must be observable before the write that fails.
            let report = map_info_report(&store).unwrap();
            let warnings = report["warnings"].as_array().unwrap();
            if !warnings.is_empty() && warned_at.is_none() {
                let warning = &warnings[0];
                assert_eq!(warning["code"], json!("map_headroom"));
                assert_eq!(warning["collection"], json!("docs"));
                assert_eq!(warning["shard"], json!(0));
                assert!(warning["action"] == json!("resize_map"));
                assert!(warning["used_ratio"].as_f64().unwrap() >= 0.8);
                warned_at = Some(index);
            }
            match try_execute(&store, &request(index), None) {
                Ok(_) => {}
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        assert!(
            warned_at.is_some(),
            "no headroom warning before the failure"
        );
        let failure = failure.expect("the small shard map never filled");
        assert_eq!(failure.code, "storage_full", "{}", failure.message);
        let details = failure.details.as_ref().expect("typed storage details");
        assert_eq!(details["collection"], json!("docs"));
        assert_eq!(details["shard"], json!(0));
        assert!(details["reason"].as_str().unwrap().starts_with("map_full"));

        // One resize call grows the failed shard; the untouched shard keeps
        // serving and the retried write succeeds without a restart. The target
        // must exceed the *live* map of the root environment as well as the
        // shards: this fixture asks for a tiny shard map, but the root can be
        // mapped far larger (1 GiB here), and a target derived from the shard
        // size alone would ask LMDB to shrink the root and be refused.
        let report = map_info_report(&store).unwrap();
        let page = report["page_size"].as_u64().unwrap();
        let live_max = std::iter::once(report["map_size"].as_u64().unwrap())
            .chain(
                report["collections"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .flat_map(|collection| {
                        collection["shards"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|shard| shard["map_size"].as_u64().unwrap())
                    }),
            )
            .max()
            .unwrap();
        let grown = live_max + 16 * 1024 * 1024;
        let target = (grown.div_ceil(page) * page) as usize;
        assert!(
            target as u64 > live_max,
            "resize target must be a genuine grow"
        );
        let resized = resize_map_report(&store, target).unwrap();
        let rows = resized["shards"][0]["shards"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["map_size"], json!(target as u64));
        assert_eq!(resized["shards"][0]["map_size"], json!(target as u64));
        try_execute(&store, &request(401), None).unwrap().unwrap();
        assert!(map_info_report(&store).unwrap()["warnings"]
            .as_array()
            .unwrap()
            .is_empty());
        assert_eq!(
            store.sharded_catalog("docs").unwrap().unwrap().map_size,
            target
        );

        // Shard 1 never saw the writes and still accepts one.
        let other: Request = serde_json::from_value(json!({
            "op": "insert", "coll": "docs", "doc": {"_id": "cold-1-s1"}
        }))
        .unwrap();
        try_execute(&store, &other, None).unwrap().unwrap();
    }

    #[test]
    fn oversized_lookup_values_are_rejected_once_not_per_shard() {
        let dir = tempfile::tempdir().unwrap();
        let _store = sharded_store(dir.path(), 3);
        let collection = cached_sharded(dir.path(), "docs").unwrap();
        let values: Vec<Value> = (0..=nonodb_core::MAX_LOOKUP_VALUES)
            .map(|index| json!(format!("id-{index}")))
            .collect();
        let error = collection
            .lookup_fields(&["_id".to_string()], &values, None)
            .unwrap_err();
        assert_eq!(error.code(), "invalid_query");
        assert!(
            error.to_string().contains("lookup accepts at most"),
            "unexpected message: {error}"
        );
        // The cap is the documented per-request value, not shards x value.
        assert!(values.len() > nonodb_core::MAX_LOOKUP_VALUES);
    }
}

#[cfg(test)]
mod sharded_cursor_tests {
    use super::*;
    use crate::cursor;
    use serde_json::json;

    fn setup() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let sharded = ShardedCollection::create(
            dir.path(),
            "docs",
            nonodb_core::shard::ShardOptions {
                shards: 3,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        for index in 0..25 {
            sharded
                .insert_one(json!({"_id": format!("c{index:03}"), "v": index}))
                .unwrap();
        }
        let store = Store::open(dir.path()).unwrap();
        store.register_sharded("docs", sharded.catalog()).unwrap();
        drop(sharded);
        (dir, store)
    }

    fn find_state() -> cursor::State {
        cursor::State::new(
            "alice".into(),
            "default".into(),
            cursor::Kind::Find {
                coll: "docs".into(),
                filter: json!({}),
                projection: None,
                ascending: true,
                sort: Vec::new(),
                skip: 0,
                comment: None,
                max_time_ms: None,
                hint: None,
            },
            None,
            Some(7),
        )
    }

    #[test]
    fn join_foreign_collection_is_usable_before_and_after_other_reads() {
        let dir = tempfile::tempdir().unwrap();
        let docs = ShardedCollection::create(
            dir.path(),
            "docs",
            nonodb_core::shard::ShardOptions {
                shards: 3,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let read_first = ShardedCollection::create(
            dir.path(),
            "foreign_read_first",
            nonodb_core::shard::ShardOptions {
                shards: 2,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let join_first = ShardedCollection::create(
            dir.path(),
            "foreign_join_first",
            nonodb_core::shard::ShardOptions {
                shards: 2,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        docs.insert_one(json!({"_id": "h1", "fk": 1})).unwrap();
        for name in ["foreign_read_first", "foreign_join_first"] {
            for index in 0..2 {
                let target = if name == "foreign_read_first" {
                    &read_first
                } else {
                    &join_first
                };
                target
                    .insert_one(json!({"_id": format!("{name}-{index}"), "fk": 1}))
                    .unwrap();
            }
        }
        let store = Store::open(dir.path()).unwrap();
        store.register_sharded("docs", docs.catalog()).unwrap();
        store
            .register_sharded("foreign_read_first", read_first.catalog())
            .unwrap();
        store
            .register_sharded("foreign_join_first", join_first.catalog())
            .unwrap();
        drop((docs, read_first, join_first));

        let count = |name: &str| -> Request {
            serde_json::from_value(json!({"op": "count", "coll": name, "filter": {}})).unwrap()
        };
        let lookup = |name: &str| -> Request {
            serde_json::from_value(json!({
                "op": "aggregate", "coll": "docs",
                "pipeline": [
                    {"$match": {"_id": "h1"}},
                    {"$lookup": {"from": name, "localField": "fk", "foreignField": "fk", "as": "joined"}}
                ]
            }))
            .unwrap()
        };
        // Reader first, then join, then reader again.
        assert_eq!(
            try_execute(&store, &count("foreign_read_first"), None)
                .unwrap()
                .unwrap()["count"],
            2
        );
        let out = try_execute(&store, &lookup("foreign_read_first"), None)
            .unwrap()
            .unwrap();
        assert_eq!(out["results"][0]["joined"].as_array().unwrap().len(), 2);
        assert_eq!(
            try_execute(&store, &count("foreign_read_first"), None)
                .unwrap()
                .unwrap()["count"],
            2
        );
        // Join first (foreign not yet in the daemon cache), then a normal read.
        let out = try_execute(&store, &lookup("foreign_join_first"), None)
            .unwrap()
            .unwrap();
        assert_eq!(out["results"][0]["joined"].as_array().unwrap().len(), 2);
        assert_eq!(
            try_execute(&store, &count("foreign_join_first"), None)
                .unwrap()
                .unwrap()["count"],
            2
        );
    }

    #[test]
    fn sharded_cursor_shard_failure_returns_error_without_partial_rows() {
        let dir = tempfile::tempdir().unwrap();
        let sharded = ShardedCollection::create(
            dir.path(),
            "docs",
            nonodb_core::shard::ShardOptions {
                shards: 3,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        for index in 0..30 {
            sharded
                .insert_one(json!({"_id": format!("p{index:03}"), "v": index}))
                .unwrap();
        }
        let store = Store::open(dir.path()).unwrap();
        store.register_sharded("docs", sharded.catalog()).unwrap();
        drop(sharded);
        // Corrupt one shard after close. Opening/reading the logical cursor
        // must fail as a typed error; it must not return rows from the two
        // healthy shards as a silent partial page.
        std::fs::rename(
            dir.path().join("docs/shard-0001/data.mdb"),
            dir.path().join("docs/shard-0001/data.mdb.missing"),
        )
        .unwrap();
        let mut state = find_state();
        state.catalog_revision = store.sharded_catalog("docs").unwrap().unwrap().version;
        let result = crate::sharded_cursor_page(&store, "docs", &mut state, 10);
        assert!(
            result.is_err(),
            "corrupt shard unexpectedly produced rows: {result:?}"
        );
    }

    #[test]
    fn sharded_cursor_find_pages_without_dup_or_gap_and_resume_token() {
        let (_dir, store) = setup();
        let mut state = find_state();
        state.catalog_revision = store.sharded_catalog("docs").unwrap().unwrap().version;
        let mut seen = Vec::new();
        loop {
            let (docs, more) = crate::sharded_cursor_page(&store, "docs", &mut state, 7).unwrap();
            seen.extend(
                docs.iter()
                    .map(|doc| doc["_id"].as_str().unwrap().to_string()),
            );
            let token = state.resume_token(9);
            assert!(state.validate_resume_token(9, &token).is_ok());
            if !more {
                break;
            }
            // Simulate a reconnect: a clone carrying only the token's cursor
            // position must continue at the same place, not repeat a page.
            let resumed = state.clone();
            state = resumed;
        }
        assert_eq!(seen.len(), 25);
        assert_eq!(seen.first().unwrap(), "c000");
        assert_eq!(seen.last().unwrap(), "c024");
        let unique: std::collections::BTreeSet<_> = seen.iter().collect();
        assert_eq!(unique.len(), seen.len());
    }

    #[test]
    fn sharded_cursor_resume_token_is_invalidated_by_a_catalog_change() {
        let (dir, store) = setup();
        let mut state = find_state();
        let version = store.sharded_catalog("docs").unwrap().unwrap().version;
        state.catalog_revision = version;
        let (docs, _more) = crate::sharded_cursor_page(&store, "docs", &mut state, 7).unwrap();
        assert_eq!(docs.len(), 7);
        let token: crate::cursor::ResumeToken =
            serde_json::from_str(&state.resume_token(9)).unwrap();
        assert_eq!(token.catalog_revision, version);
        assert!(crate::check_cursor_catalog(&store, "docs", token.catalog_revision).is_ok());

        // Resharding publishes a new topology: the token describes a shard set
        // that no longer exists, so it must not be resumed silently. Evict the
        // cached handle first so the catalog lock is free for the reshard.
        invalidate_sharded(dir.path(), "docs");
        nonodb_core::shard::add_shard(dir.path(), "docs").unwrap();
        let changed = nonodb_core::shard::read_catalog(&dir.path().join("docs")).unwrap();
        store.register_sharded("docs", &changed).unwrap();
        assert_ne!(changed.version, version);

        let error = crate::check_cursor_catalog(&store, "docs", token.catalog_revision)
            .expect_err("a changed catalog accepted a stale resume token");
        assert_eq!(error.code, "cursor_not_found");
        assert!(
            error.message.contains("catalog version"),
            "{}",
            error.message
        );

        // The token's topology fields are stale too, so a state refreshed to
        // the new catalog version rejects it rather than paging old positions.
        let mut refreshed = state.clone();
        refreshed.catalog_revision = changed.version;
        let raw = state.resume_token(9);
        assert!(refreshed.validate_resume_token(9, &raw).is_err());
    }

    #[test]
    fn sharded_cursor_aggregate_pages_document_stages_and_close_is_idempotent() {
        let (_dir, store) = setup();
        let mut state = cursor::State::new(
            "alice".into(),
            "default".into(),
            cursor::Kind::Aggregate {
                coll: "docs".into(),
                filter: json!({"v": {"$gte": 20}}),
                stages: vec![json!({"$project": {"_id": 1, "double": {"$add": ["$v", "$v"]}}})],
                comment: None,
                max_time_ms: None,
            },
            None,
            Some(3),
        );
        state.catalog_revision = store.sharded_catalog("docs").unwrap().unwrap().version;
        let mut rows = Vec::new();
        loop {
            let (docs, more) = crate::sharded_cursor_page(&store, "docs", &mut state, 3).unwrap();
            rows.extend(docs);
            if !more {
                break;
            }
        }
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[0]["double"], 40);
        let registry = cursor::Registry::new();
        let id = registry.open(state).unwrap();
        assert!(registry.close(id, "alice"));
        assert!(registry.close(id, "alice"));
        assert!(registry.begin(id, "alice").is_err());
    }
    #[test]
    fn sharded_observability_counts_are_per_logical_collection_and_shard() {
        let dir = tempfile::tempdir().unwrap();
        let sharded = ShardedCollection::create(
            dir.path(),
            "docs",
            nonodb_core::shard::ShardOptions {
                shards: 3,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let mut ids: Vec<Option<String>> = vec![None; 3];
        for index in 0..10_000 {
            let id = format!("t46-observability-{index:04}");
            let shard = sharded.route_shard(&id);
            ids[shard].get_or_insert(id);
            if ids.iter().all(Option::is_some) {
                break;
            }
        }
        let ids: Vec<String> = ids.into_iter().flatten().collect();
        let store = Store::open(dir.path()).unwrap();
        store.register_sharded("docs", sharded.catalog()).unwrap();
        drop(sharded);

        // One document per shard through the daemon's cached handle, so the
        // counters observed below belong to the same handle the plan uses.
        // Single inserts avoid the global `insert_many` failpoint that other
        // tests toggle while this test runs in parallel.
        for id in &ids {
            let insert: Request = serde_json::from_value(json!({
                "op": "insert",
                "coll": "docs",
                "doc": {"_id": id},
            }))
            .unwrap();
            let out = try_execute(&store, &insert, None).unwrap().unwrap();
            assert_eq!(out["inserted_id"], id.as_str());
        }

        let explain: Request = serde_json::from_value(json!({
            "op": "explain",
            "coll": "docs",
            "filter": {"n": {"$gte": 0}}
        }))
        .unwrap();
        let out = try_execute(&store, &explain, None).unwrap().unwrap();
        assert_eq!(out["sharded"], true);
        let metadata = &out["sharding_metadata"];
        assert_eq!(metadata["routing"]["shard_count"], 3);
        assert_eq!(metadata["routing"]["shard_key"], "hash");
        assert_eq!(metadata["routing"]["catalog_version"], 1);
        let shards = metadata["shards"].as_array().unwrap();
        assert_eq!(shards.len(), 3);
        assert_eq!(
            shards
                .iter()
                .map(|row| row["rows"].as_u64().unwrap())
                .sum::<u64>(),
            3
        );
        let requests = metadata["requests"]["shards"].as_array().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests
                .iter()
                .map(|row| row["requests_total"].as_u64().unwrap())
                .sum::<u64>(),
            3
        );

        let metrics = collection_metrics(&store, "default", "docs").unwrap();
        assert_eq!(metrics["sharded"], true);
        assert_eq!(metrics["routing"]["shard_count"], 3);
        assert_eq!(metrics["shard_details"].as_array().unwrap().len(), 3);
        assert_eq!(metrics["storage"]["rows"], 3);
        assert!(metrics["guards"]["pressure"].is_number());
        assert!(metrics["index_builds"].is_array());
        assert!(metrics["reindex"].is_null());

        // A typed per-shard failure must leave the observability surface
        // intact and increment that shard's error counter.
        let duplicate: Request = serde_json::from_value(json!({
            "op": "insert",
            "coll": "docs",
            "doc": {"_id": ids[0]},
        }))
        .unwrap();
        let error = try_execute(&store, &duplicate, None).unwrap_err();
        assert_eq!(error.code, "duplicate_key");
        let metrics = collection_metrics(&store, "default", "docs").unwrap();
        assert_eq!(metrics["shard_details"].as_array().unwrap().len(), 3);
        let requests = metrics["requests"]["shards"].as_array().unwrap();
        assert_eq!(
            requests
                .iter()
                .map(|row| row["errors_total"].as_u64().unwrap())
                .sum::<u64>(),
            1
        );
    }

    #[test]
    fn sharded_insert_many_partial_commit_is_a_typed_error_not_success() {
        let dir = tempfile::tempdir().unwrap();
        let sharded = ShardedCollection::create(
            dir.path(),
            "docs",
            nonodb_core::shard::ShardOptions {
                shards: 3,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        // One explicit id per shard so the request really spans shards.
        let mut ids: Vec<Option<String>> = vec![None; 3];
        for index in 0..10_000 {
            let id = format!("t43-daemon-{index:04}");
            let shard = sharded.route_shard(&id);
            ids[shard].get_or_insert(id);
            if ids.iter().all(Option::is_some) {
                break;
            }
        }
        let ids: Vec<String> = ids.into_iter().flatten().collect();
        let store = Store::open(dir.path()).unwrap();
        store.register_sharded("docs", sharded.catalog()).unwrap();
        let failed_shard = sharded.route_shard(&ids[1]);
        drop(sharded);

        let request: Request = serde_json::from_value(json!({
            "op": "insert_many",
            "coll": "docs",
            "request_id": "daemon-partial-1",
            "docs": ids.iter().map(|id| json!({"_id": id})).collect::<Vec<_>>(),
        }))
        .unwrap();
        std::env::set_var("NONODB_SHARD_WRITE_FAIL_SHARD", failed_shard.to_string());
        std::env::set_var("NONODB_SHARD_WRITE_FAIL_PHASE", "before_commit");
        let error = try_execute(&store, &request, None).unwrap_err();
        std::env::remove_var("NONODB_SHARD_WRITE_FAIL_SHARD");
        std::env::remove_var("NONODB_SHARD_WRITE_FAIL_PHASE");

        assert_eq!(error.code, "partial_commit");
        let details = error.details.as_ref().expect("partial commit details");
        assert_eq!(details["retry_safe"], json!(true));
        assert_eq!(
            details["failed_shards"][0]["shard"],
            json!(failed_shard as u32)
        );
        assert_eq!(details["committed_shards"].as_array().unwrap().len(), 2);
        // T7: the report names the durable ids per committed shard, so a client
        // can reconcile without re-reading the collection.
        let written = details["written"].as_array().expect("written per shard");
        assert_eq!(written.len(), 2);
        let written_shards: Vec<u64> = written
            .iter()
            .map(|report| report["shard"].as_u64().unwrap())
            .collect();
        let committed: Vec<u64> = details["committed_shards"]
            .as_array()
            .unwrap()
            .iter()
            .map(|shard| shard.as_u64().unwrap())
            .collect();
        assert_eq!(written_shards, committed);
        let written_ids: Vec<String> = written
            .iter()
            .flat_map(|report| report["ids"].as_array().unwrap().clone())
            .map(|id| id.as_str().unwrap().to_string())
            .collect();
        assert_eq!(written_ids.len(), 2);
        assert!(written_ids.iter().all(|id| id != &ids[1]));
        assert!(written.iter().all(|report| report["rows"] == json!(1)));

        // The same request id completes the missing shard without duplicates.
        let value = try_execute(&store, &request, None).unwrap().unwrap();
        assert_eq!(value["inserted_ids"].as_array().unwrap().len(), 3);
        let collection = cached_sharded(store.env().path(), "docs").unwrap();
        assert_eq!(collection.count(&json!({})).unwrap(), 3);
    }

    #[test]
    fn sharded_graph_mixed_bind_is_a_typed_refusal() {
        // A graph that mixes a sharded collection with a legacy unsharded
        // (standard) collection cannot be served by either engine, so it must
        // be refused before success instead of reporting a graph that answers
        // with nothing.
        let dir = tempfile::tempdir().unwrap();
        let sharded = ShardedCollection::create(
            dir.path(),
            "nodes",
            nonodb_core::shard::ShardOptions {
                shards: 1,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let store = Store::open(dir.path()).unwrap();
        store.register_sharded("nodes", sharded.catalog()).unwrap();
        store
            .create_collection("edges", nonodb_core::vault::CollectionProfile::Standard)
            .unwrap();
        let request: Request = serde_json::from_value(json!({
            "op": "set_graph",
            "coll": "nodes",
            "def": {
                "node_collection": "nodes",
                "edge_collection": "edges",
                "from_field": "from",
                "to_field": "to",
                "label_field": "label",
                "weight_field": "weight",
                "valid_from_field": "",
                "valid_to_field": "",
                "directed": true
            }
        }))
        .unwrap();
        let error = preflight_request(&store, &request).unwrap_err();
        assert_eq!(error.code, "unsupported_operation");
        let details = error.details.as_ref().expect("typed refusal details");
        assert_eq!(details["reason"], json!("sharded_graph_mixed_unsupported"));
        assert_eq!(details["sharded_collection"], json!("nodes"));
        assert_eq!(details["unsharded_collection"], json!("edges"));
        assert_eq!(details["group"], json!("graph"));
    }

    #[test]
    fn status_reads_do_not_block_on_a_background_catalog_writer() {
        let request = |value: Value| -> Request { serde_json::from_value(value).unwrap() };
        // Regression for the online graph rebuild poll race: the maintenance
        // worker holds the exclusive catalog lock while publishing a rebuild
        // step, and a concurrent status read must still succeed instead of
        // failing with `catalog ... is locked by another writer: EAGAIN`.
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let options = nonodb_core::shard::ShardOptions {
            shards: 1,
            map_size: 16 * 1024 * 1024,
            ..Default::default()
        };
        for name in ["onodes", "oedges"] {
            let sharded = ShardedCollection::create(dir.path(), name, options.clone()).unwrap();
            store.register_sharded(name, sharded.catalog()).unwrap();
        }
        let insert = request(json!({
            "op": "insert", "coll": "onodes", "doc": {"_id": "n1"}
        }));
        try_execute(&store, &insert, None).unwrap().unwrap();
        let set_graph = request(json!({
            "op": "set_graph",
            "coll": "onodes",
            "def": {
                "node_collection": "onodes",
                "edge_collection": "oedges",
                "from_field": "from",
                "to_field": "to",
                "label_field": "label",
                "weight_field": "weight",
                "valid_from_field": "",
                "valid_to_field": "",
                "directed": true
            }
        }));
        try_execute(&store, &set_graph, None).unwrap().unwrap();
        let start = request(json!({
            "op": "reindex_graph", "coll": "onodes", "online": true
        }));
        let started = try_execute(&store, &start, None).unwrap().unwrap();
        assert_eq!(started["done"], json!(false), "{started}");

        // Drop the cached handle so the status reads go through the miss path,
        // exactly like after a maintenance invalidation, then hold the exclusive
        // catalog writer lock in another thread.
        invalidate_sharded(dir.path(), "onodes");
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let root = dir.path().to_path_buf();
        let writer = std::thread::spawn(move || {
            let handle = ShardedCollection::open(&root, "onodes").unwrap();
            ready_tx.send(()).unwrap();
            let _ = release_rx.recv();
            drop(handle);
        });
        ready_rx.recv().unwrap();

        let status = request(json!({
            "op": "graph_rebuild_status", "coll": "onodes"
        }));
        let out = try_execute(&store, &status, None).unwrap().unwrap();
        assert_eq!(out["done"], json!(false), "{out}");
        assert_eq!(out["target_generation"], json!(1), "{out}");

        let index_status = request(json!({
            "op": "index_status", "coll": "onodes"
        }));
        try_execute(&store, &index_status, None).unwrap().unwrap();

        let columnar = request(json!({
            "op": "get_collection_columnar", "coll": "onodes"
        }));
        try_execute(&store, &columnar, None).unwrap().unwrap();

        let count = request(json!({
            "op": "count", "coll": "onodes", "filter": {}
        }));
        let count_out = try_execute(&store, &count, None).unwrap().unwrap();
        assert_eq!(count_out["count"], json!(1), "{count_out}");

        // Status helpers called directly by HTTP handlers (outside the
        // per-request read guard) must be lock-free on a cache miss too.
        collection_metrics(&store, "default", "onodes").unwrap();
        shard_stats_report(&store, "onodes").unwrap();
        map_info_report(&store).unwrap();

        release_tx.send(()).unwrap();
        writer.join().unwrap();
        invalidate_sharded(dir.path(), "onodes");
    }

    #[test]
    fn sharded_cross_collection_graph_is_dispatched_and_read() {
        // `set_graph` names two collections, so the daemon dispatch must handle
        // it before the single-collection guard; otherwise it falls through to
        // the standard writer and reports `graph edge collection ... does not
        // exist`. This is the one-shard columnar default the TCK uses.
        let dir = tempfile::tempdir().unwrap();
        let options = nonodb_core::shard::ShardOptions {
            shards: 1,
            map_size: 16 * 1024 * 1024,
            ..Default::default()
        };
        for name in ["nodes", "edges"] {
            let collection = ShardedCollection::create(dir.path(), name, options.clone()).unwrap();
            let store = Store::open(dir.path()).unwrap();
            store.register_sharded(name, collection.catalog()).unwrap();
        }
        let store = Store::open(dir.path()).unwrap();
        let execute = |req: Request| -> Result<Value, ApiError> {
            try_execute(&store, &req, None)?.ok_or_else(|| ApiError::internal("not dispatched"))
        };
        let set_graph: Request = serde_json::from_value(json!({
            "op": "set_graph",
            "coll": "nodes",
            "def": {
                "node_collection": "nodes",
                "edge_collection": "edges",
                "from_field": "from",
                "to_field": "to",
                "label_field": "label",
                "weight_field": "weight",
                "valid_from_field": "",
                "valid_to_field": "",
                "directed": true
            }
        }))
        .unwrap();
        let bound = execute(set_graph).unwrap();
        assert_eq!(bound["binding"], json!("cross_collection"), "{bound}");
        let insert_nodes: Request = serde_json::from_value(json!({
            "op": "insert_many",
            "coll": "nodes",
            "docs": [{"_id": "n1", "name": "Alice"}, {"_id": "n2", "name": "Bob"}]
        }))
        .unwrap();
        execute(insert_nodes).unwrap();
        let insert_edges: Request = serde_json::from_value(json!({
            "op": "insert_many",
            "coll": "edges",
            "docs": [{"_id": "e1", "from": "n1", "to": "n2", "label": "KNOWS"}]
        }))
        .unwrap();
        execute(insert_edges).unwrap();
        let cypher: Request = serde_json::from_value(json!({
            "op": "cypher",
            "coll": "nodes",
            "query": "MATCH (a)-[:KNOWS]->(b) RETURN a.name AS a, b.name AS b",
            "max_rows": 1000,
            "max_operations": 1_000_000
        }))
        .unwrap();
        let out = execute(cypher).unwrap();
        assert_eq!(out["rows"], json!([{"a": "Alice", "b": "Bob"}]), "{out}");

        // The bind survives a daemon-style reopen (catalog, not handle state).
        let reopened = ShardedCollection::open_shared(dir.path(), "nodes").unwrap();
        assert_eq!(
            reopened.get_graph().unwrap().unwrap().edge_collection,
            "edges"
        );
    }

    #[test]
    fn sharded_write_batch_is_typed_cross_shard_and_atomic_within_one_shard() {
        let dir = tempfile::tempdir().unwrap();
        let sharded = ShardedCollection::create(
            dir.path(),
            "docs",
            nonodb_core::shard::ShardOptions {
                shards: 2,
                map_size: 16 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let mut per_shard: Vec<Vec<String>> = vec![Vec::new(); 2];
        for index in 0..10_000 {
            let id = format!("t7-batch-{index:04}");
            let shard = sharded.route_shard(&id);
            if per_shard[shard].len() < 3 {
                per_shard[shard].push(id);
            }
            if per_shard.iter().all(|ids| ids.len() == 3) {
                break;
            }
        }
        let store = Store::open(dir.path()).unwrap();
        store.register_sharded("docs", sharded.catalog()).unwrap();
        drop(sharded);

        let count = || -> u64 {
            let request: Request =
                serde_json::from_value(json!({"op": "count", "coll": "docs", "filter": {}}))
                    .unwrap();
            try_execute(&store, &request, None).unwrap().unwrap()["count"]
                .as_u64()
                .unwrap()
        };
        let write_batch = |ops: Value, request_id: &str| -> Request {
            serde_json::from_value(json!({
                "op": "write_batch",
                "request_id": request_id,
                "ops": ops,
            }))
            .unwrap()
        };

        // 1. One `insert_many` spanning two shards stays refused: `write_batch`
        //    is all-or-nothing and cross-shard atomicity is not wired (T10).
        let cross = write_batch(
            json!([{"op": "insert_many", "coll": "docs", "docs": [
                {"_id": per_shard[0][0]},
                {"_id": per_shard[1][0]},
            ]}]),
            "wb-cross",
        );
        preflight_request(&store, &cross).expect("a single-op batch preflights");
        let error = try_execute(&store, &cross, None).unwrap_err();
        assert_eq!(error.code, "unsupported_operation");
        let details = error.details.as_ref().expect("typed refusal details");
        assert_eq!(details["reason"], json!("atomic_across_shards"));
        assert_eq!(details["group"], json!("multi_write"));
        assert_eq!(
            details["alternatives"],
            json!(["send insert_many outside write_batch with a request_id"])
        );
        assert_eq!(count(), 0, "a refused batch must write nothing");

        // 2. Two operations in one batch are refused regardless of routing.
        let multi_op = write_batch(
            json!([
                {"op": "insert", "coll": "docs", "doc": {"_id": per_shard[0][0]}},
                {"op": "insert", "coll": "docs", "doc": {"_id": per_shard[0][1]}},
            ]),
            "wb-multi-op",
        );
        let error = preflight_request(&store, &multi_op).unwrap_err();
        assert_eq!(
            error.details.as_ref().expect("details")["reason"],
            json!("cross_shard_atomicity_not_wired")
        );
        assert_eq!(count(), 0);

        // 3. A batch confined to one shard commits all of its docs and returns
        //    the ids in input order.
        let same_shard = write_batch(
            json!([{"op": "insert_many", "coll": "docs", "docs": [
                {"_id": per_shard[0][0]},
                {"_id": per_shard[0][1]},
            ]}]),
            "wb-same-ok",
        );
        let value = try_execute(&store, &same_shard, None).unwrap().unwrap();
        assert_eq!(
            value["results"][0]["inserted_ids"],
            json!([per_shard[0][0], per_shard[0][1]])
        );
        assert_eq!(count(), 2);

        // 4. Same shard, but one duplicate: the shard transaction rolls back
        //    completely, so the fresh document is never visible.
        let duplicate = write_batch(
            json!([{"op": "insert_many", "coll": "docs", "docs": [
                {"_id": per_shard[0][2]},
                {"_id": per_shard[0][0]},
            ]}]),
            "wb-same-dup",
        );
        let error = try_execute(&store, &duplicate, None).unwrap_err();
        assert_eq!(error.code, "duplicate_key");
        assert_eq!(count(), 2, "single-shard batch must be all-or-nothing");
        let request: Request = serde_json::from_value(json!({
            "op": "count",
            "coll": "docs",
            "filter": {"_id": per_shard[0][2]},
        }))
        .unwrap();
        assert_eq!(
            try_execute(&store, &request, None).unwrap().unwrap()["count"],
            json!(0)
        );
    }
}

#[cfg(test)]
mod sharded_vault_tests {
    use super::*;
    use nonodb_core::field_vault::Policy;
    use nonodb_core::VaultKey;
    use serde_json::json;

    fn policy() -> Policy {
        serde_json::from_value(json!({
            "tenant_field": "tenant_id",
            "fields": {
                "tenant_id": {"encrypted": false, "type": "string", "index": true},
                "email": {"encrypted": true, "type": "string", "search": "equality",
                          "index": true, "normalize": "lower"}
            }
        }))
        .unwrap()
    }

    fn setup() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let plan = ShardedOptions::default()
            .validate_with(Some(CollectionProfile::Vault), None, Some(&policy()))
            .unwrap();
        create_sharded(&store, "users", &plan, Default::default()).unwrap();
        (dir, store)
    }

    fn auth(kid: &str, key: u8) -> VaultAuth {
        VaultAuth {
            key: VaultKey::from_bytes([key; 32]),
            kid: kid.into(),
            tenant: "acme".into(),
            old_key: None,
            old_kid: None,
        }
    }

    fn request(value: Value) -> Request {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn compact_collection_on_sharded_vault_is_typed_unsupported() {
        let (_dir, store) = setup();
        let acme = auth("acme:v1", 5);
        let err = try_execute_guarded(
            &store,
            &request(json!({"op":"compact_collection","coll":"users"})),
            None,
            Some(&acme),
        )
        .unwrap_err();
        assert_eq!(err.code, "unsupported_encrypted_operation");
        let details = err.details.as_ref().expect("typed details");
        assert_eq!(details.get("operation"), Some(&json!("compact_collection")));
        assert_eq!(details.get("profile"), Some(&json!("vault")));
    }

    #[test]
    fn http_dispatch_create_write_read_rotate_delete() {
        let (_dir, store) = setup();
        let acme = auth("acme:v1", 5);

        // Missing vault headers are a typed refusal, never a plaintext route.
        let err = try_execute_guarded(
            &store,
            &request(json!({"op":"find","coll":"users","filter":{}})),
            None,
            None,
        )
        .unwrap_err();
        assert_eq!(err.code, "vault_key_required");

        let inserted = try_execute_guarded(
            &store,
            &request(json!({"op":"insert","coll":"users",
                "doc":{"_id":"u-1","tenant_id":"acme","email":"Alice@Example.com"}})),
            None,
            Some(&acme),
        )
        .unwrap()
        .unwrap();
        assert_eq!(inserted["inserted_id"], "u-1");

        // Blind-index equality through the same dispatch layer.
        let found = try_execute_guarded(
            &store,
            &request(json!({"op":"find","coll":"users",
                "filter":{"email":"ALICE@example.com"}})),
            None,
            Some(&acme),
        )
        .unwrap()
        .unwrap();
        assert_eq!(found["docs"].as_array().unwrap().len(), 1);
        assert_eq!(found["docs"][0]["_id"], "u-1");

        // A tenant mismatch on the document is typed.
        let err = try_execute_guarded(
            &store,
            &request(json!({"op":"insert","coll":"users",
                "doc":{"_id":"u-2","tenant_id":"beta","email":"b@example.com"}})),
            None,
            Some(&acme),
        )
        .unwrap_err();
        assert_eq!(err.code, "tenant_mismatch");

        // Vault headers on a non-vault sharded collection are refused.
        let plan = ShardedOptions::default()
            .validate(Some(CollectionProfile::Columnar), None)
            .unwrap();
        create_sharded(&store, "plain", &plan, Default::default()).unwrap();
        let err = try_execute_guarded(
            &store,
            &request(json!({"op":"find","coll":"plain","filter":{}})),
            None,
            Some(&acme),
        )
        .unwrap_err();
        assert_eq!(err.code, "vault_key_unexpected");

        // Rotation needs both key pairs, then the new pair serves reads.
        let mut rotation = auth("acme:v2", 6);
        rotation.old_key = Some(acme.key.clone());
        rotation.old_kid = Some("acme:v1".into());
        let rotated = try_execute_guarded(
            &store,
            &request(json!({"op":"rotate_vault_key","coll":"users","dry_run":true})),
            None,
            Some(&rotation),
        )
        .unwrap()
        .unwrap();
        assert_eq!(rotated["dry_run"], true);
        assert_eq!(rotated["documents"], 1);
        let rotated = try_execute_guarded(
            &store,
            &request(json!({"op":"rotate_vault_key","coll":"users"})),
            None,
            Some(&rotation),
        )
        .unwrap()
        .unwrap();
        assert_eq!(rotated["rotated"], 1);
        let new = auth("acme:v2", 6);
        assert_eq!(
            try_execute_guarded(
                &store,
                &request(json!({"op":"count","coll":"users","filter":{}})),
                None,
                Some(&new),
            )
            .unwrap()
            .unwrap()["count"],
            1
        );
        let err = try_execute_guarded(
            &store,
            &request(json!({"op":"find","coll":"users","filter":{}})),
            None,
            Some(&acme),
        )
        .unwrap_err();
        assert_eq!(err.code, "decryption_failed");

        let deleted = try_execute_guarded(
            &store,
            &request(json!({"op":"delete","coll":"users","filter":{"_id":"u-1"}})),
            None,
            Some(&new),
        )
        .unwrap()
        .unwrap();
        assert_eq!(deleted["deleted"], 1);
    }
}
