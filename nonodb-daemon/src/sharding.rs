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
use std::sync::{Arc, Mutex, OnceLock};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use nonodb_core::shard::{ShardCatalog, ShardKey, ShardedCollection};
use nonodb_core::{CollectionProfile, FindQuery, IndexSpec, Store};

use crate::protocol::{ApiError, Request};

/// Default cap for a single logical collection. Matches the contract env.
pub const DEFAULT_SHARD_MAX_COUNT: usize = 64;
/// Default number of shards when `create_collection` omits it.
pub const DEFAULT_SHARD_COUNT: u32 = 10;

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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedShardedCreate {
    pub shards: usize,
    pub shard_key: ShardKey,
    pub map_size: usize,
    pub profile: CollectionProfile,
}

impl ShardedOptions {
    /// Validates the sharded create options against the daemon environment.
    ///
    /// Error codes are stable: `invalid_collection_profile`, `shard_limit`,
    /// `invalid_query`.
    pub fn validate(
        &self,
        profile: Option<CollectionProfile>,
    ) -> Result<ValidatedShardedCreate, ApiError> {
        let profile = profile.unwrap_or(CollectionProfile::Columnar);
        // P0 only supports columnar shards. Keep the profile field unchanged on
        // the wire; sharding is a separate axis.
        if !profile.is_columnar() {
            return Err(ApiError::new(
                "invalid_collection_profile",
                format!(
                    "profile `{}` cannot be sharded in P0; use `columnar`",
                    profile.as_str()
                ),
            )
            .with_details(json!({
                "profile": profile.as_str(),
                "sharded": true,
            })));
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
}

/// P0 unsupported matrix (see `docs/sharding-backend-contract.md` §2/§7 P0-9).
///
/// A `None` return means the operation has no collection-scoped sharded guard
/// here (metadata/database-level requests), or it is the catalogue listing /
/// create validation that is explicitly handled elsewhere.
pub fn unsupported_for_op(op: &str) -> Option<UnsupportedSpec> {
    let spec = match op {
        // P0-3 point surface is wired below. Cross-shard filters are rejected
        // by `ShardedCollection`; find/count may scatter-gather.
        "lookup" | "explain_lookup" | "history" | "get_version" | "find_and_modify"
        | "write_batch" => UnsupportedSpec {
            group: "point_read",
            reason: "sharded_point_reader_not_wired",
        },
        "sql" | "explain_sql" => UnsupportedSpec {
            group: "sql",
            reason: "sql_without_shard_key",
        },
        "explain" => UnsupportedSpec {
            group: "explain",
            reason: "no_global_plan",
        },
        "cursor_aggregate" => UnsupportedSpec {
            group: "cursors",
            reason: "aggregate_cursor_needs_catalog_resume_token",
        },
        "index_status" => UnsupportedSpec {
            group: "index",
            reason: "shard_index_progress_not_wired",
        },
        "create_text_index"
        | "drop_text_index"
        | "list_text_indexes"
        | "create_fuzzy_index"
        | "drop_fuzzy_index"
        | "list_fuzzy_indexes"
        | "create_vector_index"
        | "drop_vector_index"
        | "list_vector_indexes"
        | "reindex"
        | "search"
        | "search_all"
        | "fuzzy"
        | "vector_search"
        | "hybrid_search" => UnsupportedSpec {
            group: "search",
            reason: "merge_or_recall_semantics_undefined",
        },
        "set_collection_history" | "get_collection_history" => UnsupportedSpec {
            group: "history",
            reason: "catalog_history_not_wired",
        },
        "set_collection_ttl"
        | "set_collection_ttl_after"
        | "get_collection_ttl"
        | "backfill_collection_ttl"
        | "retain_timeseries" => UnsupportedSpec {
            group: "ttl",
            reason: "catalog_ttl_not_wired",
        },
        "set_collection_events"
        | "get_collection_events"
        | "create_subscription"
        | "renew_subscription"
        | "delete_subscription"
        | "list_subscriptions"
        | "watch"
        | "create_webhook"
        | "delete_webhook"
        | "list_webhooks"
        | "list_webhook_deliveries"
        | "retry_webhook_delivery" => UnsupportedSpec {
            group: "events",
            reason: "no_global_sequence",
        },
        "create_stream"
        | "drop_stream"
        | "get_stream"
        | "list_streams"
        | "create_stream_group"
        | "reset_stream_group"
        | "delete_stream_group"
        | "stream_stats"
        | "commit_stream_group"
        | "claim_stream_group"
        | "nack_stream_group"
        | "stream_dead"
        | "retry_stream_dead"
        | "prune_stream"
        | "drop_stream_dead" => UnsupportedSpec {
            group: "streams",
            reason: "no_global_sequence",
        },
        "set_graph"
        | "drop_graph"
        | "get_graph"
        | "reindex_graph"
        | "graph_rebuild_status"
        | "cancel_graph_rebuild"
        | "start_graph_job"
        | "graph_job_status"
        | "graph_job_result"
        | "cancel_graph_job"
        | "export_graph_job"
        | "traverse"
        | "shortest_path"
        | "all_shortest_paths"
        | "graph_match"
        | "graph_algorithm"
        | "neighbors"
        | "cypher" => UnsupportedSpec {
            group: "graph",
            reason: "cross_shard_traversal",
        },
        "batch" => UnsupportedSpec {
            group: "batch",
            reason: "single_read_txn_cannot_span_shards",
        },
        "create_collection" => UnsupportedSpec {
            group: "admin",
            reason: "sharded_catalog_publish_not_wired",
        },
        "get_collection_columnar"
        | "set_collection_columnar"
        | "get_collection_timeseries"
        | "set_collection_timeseries"
        | "get_collection_metrics" => UnsupportedSpec {
            group: "admin",
            reason: "shard_metadata_not_wired",
        },
        "list_collections" | "database_stats" | "get_quota" | "set_quota" | "sync" | "map_info"
        | "resize_map" => return None,
        _ => return None,
    };
    Some(spec)
}

/// Builds the stable `unsupported_operation` error including contract details.
pub fn unsupported_error(req: &Request, catalog: &ShardCatalog) -> ApiError {
    let spec = unsupported_for_op(req.op_name()).unwrap_or(UnsupportedSpec {
        group: "sharding",
        reason: "p0_not_wired",
    });
    ApiError::new(
        "unsupported_operation",
        format!(
            "`{}` is not supported for sharded collection `{}` in P0 ({})",
            req.op_name(),
            catalog.name,
            spec.reason
        ),
    )
    .with_details(json!({
        "operation": req.op_name(),
        "group": spec.group,
        "reason": spec.reason,
        "alternatives": [],
        "catalog_version": catalog.version,
        "shard_count": catalog.shard_count(),
        "shard_key": catalog.key,
    }))
}

/// Rejects a request that targets an already-published sharded collection when
/// that operation has no P0 implementation. Standard collections are untouched.
pub fn preflight_request(store: &Store, req: &Request) -> Result<(), ApiError> {
    for coll in req.collections() {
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
            return Err(unsupported_error(req, &catalog));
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

fn cache_key(root: &Path, coll: &str) -> std::path::PathBuf {
    root.join(coll)
}

fn cached_sharded(root: &Path, coll: &str) -> Result<Arc<ShardedCollection>, ApiError> {
    let key = cache_key(root, coll);
    {
        let cache = collection_cache()
            .lock()
            .map_err(|_| ApiError::new("internal", "shard cache poisoned"))?;
        if let Some(collection) = cache.get(&key) {
            return Ok(Arc::clone(collection));
        }
    }
    let collection = Arc::new(ShardedCollection::open(root, coll)?);
    let mut cache = collection_cache()
        .lock()
        .map_err(|_| ApiError::new("internal", "shard cache poisoned"))?;
    Ok(cache.entry(key).or_insert(collection).clone())
}

fn invalidate_sharded(root: &Path, coll: &str) {
    if let Ok(mut cache) = collection_cache().lock() {
        cache.remove(&cache_key(root, coll));
    }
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
    invalidate_sharded(store.env().path(), coll);
    if store.sharded_catalog(coll)?.is_some() || store.collection_profile(coll)?.is_some() {
        return Err(ApiError::new(
            "collection_exists",
            format!("collection `{coll}` already exists"),
        ));
    }
    let root = store.env().path();
    let options = nonodb_core::shard::ShardOptions {
        shards: plan.shards,
        map_size: plan.map_size,
        settings,
        key: plan.shard_key,
    };
    let collection = nonodb_core::shard::ShardedCollection::create(root, coll, options)?;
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
        "profile": "columnar",
        "sharded": true,
        "shard_count": plan.shards,
        "shard_key": plan.shard_key.as_str(),
        "map_size": plan.map_size,
        "catalog_version": catalog_version,
    }))
}

/// Executes the P0 point surface against a sharded logical collection.
///
/// Returns `Ok(None)` when the request does not target a sharded collection so
/// the unchanged single-environment path can handle it. Only requests that the
/// preflight matrix allows reach this function; unsupported operations are
/// rejected before touching a shard.
pub fn try_execute(store: &Store, req: &Request) -> Result<Option<Value>, ApiError> {
    let collections = req.collections();
    if collections.len() != 1 {
        return Ok(None);
    }
    let coll = &collections[0];
    let Some(_catalog) = store.sharded_catalog(coll)? else {
        return Ok(None);
    };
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

    let collection = cached_sharded(store.env().path(), coll)?;

    let value = match req {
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
            let id = collection.insert_one(doc.clone())?;
            json!({ "inserted_id": requested_id.unwrap_or(Value::String(id)) })
        }
        Request::InsertMany { docs, .. } => {
            let ids = collection.insert_many(docs)?;
            json!({
                "inserted_ids": ids.into_iter().map(Value::String).collect::<Vec<_>>()
            })
        }
        Request::Update {
            filter,
            update,
            upsert,
            multi,
            ..
        } => {
            if *upsert {
                return Err(ApiError::from(nonodb_core::Error::CrossShard(
                    "upsert needs an exact `_id` and a single shard".into(),
                )));
            }
            let n = collection.update(filter, update, *multi)?;
            json!({ "matched": n, "modified": n, "upserted_id": Value::Null })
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
                .or_else(|| field.clone().map(|field| vec![field]))
                .ok_or_else(|| {
                    ApiError::new("invalid_query", "create_index requires `field` or `fields`")
                })?;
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
            json!({ "created": fields })
        }
        Request::CreateIndexes { indexes, .. } => {
            let mut created = Vec::with_capacity(indexes.len());
            for index in indexes {
                let fields = index
                    .fields
                    .clone()
                    .or_else(|| index.field.clone().map(|field| vec![field]))
                    .ok_or_else(|| {
                        ApiError::new("invalid_query", "create_index requires `field` or `fields`")
                    })?;
                let spec = IndexSpec {
                    fields: fields.clone(),
                    name: index.name.clone(),
                    directions: index.directions.clone(),
                    unique: index.unique,
                    sparse: index.sparse,
                    partial_filter_expression: index.partial_filter_expression.clone(),
                    include: index.include.clone(),
                    geo: index.geo,
                };
                collection.create_index(&spec)?;
                created.push(Value::Array(
                    fields.into_iter().map(Value::String).collect(),
                ));
            }
            json!({ "created": created })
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
        _ => return Ok(None),
    };
    Ok(Some(value))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(op: &str) -> UnsupportedSpec {
        unsupported_for_op(op).unwrap_or_else(|| panic!("{op} must be in the P0 matrix"))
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
        let out = try_execute(&store, &drop).unwrap().unwrap();
        assert_eq!(out["dropped"], true);
        assert!(store.sharded_catalog("docs").unwrap().is_none());
        assert!(!dir.path().join("docs").exists());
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

        let insert: Request = serde_json::from_value(json!({
            "op": "insert",
            "coll": "docs",
            "doc": {"_id": "doc-1", "n": 1}
        }))
        .unwrap();
        let out = try_execute(&store, &insert).unwrap().unwrap();
        assert_eq!(out["inserted_id"], "doc-1");

        let find: Request = serde_json::from_value(json!({
            "op": "find",
            "coll": "docs",
            "filter": {"_id": "doc-1"}
        }))
        .unwrap();
        let out = try_execute(&store, &find).unwrap().unwrap();
        assert_eq!(out.as_array().unwrap().len(), 1);

        let count: Request = serde_json::from_value(json!({
            "op": "count",
            "coll": "docs",
            "filter": {}
        }))
        .unwrap();
        let out = try_execute(&store, &count).unwrap().unwrap();
        assert_eq!(out["count"], 1);

        let update: Request = serde_json::from_value(json!({
            "op": "update",
            "coll": "docs",
            "filter": {"_id": "doc-1"},
            "update": {"$set": {"n": 2}}
        }))
        .unwrap();
        let out = try_execute(&store, &update).unwrap().unwrap();
        assert_eq!(out["modified"], 1);

        let cross: Request = serde_json::from_value(json!({
            "op": "delete",
            "coll": "docs",
            "filter": {"n": 2}
        }))
        .unwrap();
        let err = try_execute(&store, &cross).unwrap_err();
        assert_eq!(err.code, "cross_shard");

        let delete: Request = serde_json::from_value(json!({
            "op": "delete",
            "coll": "docs",
            "filter": {"_id": "doc-1"}
        }))
        .unwrap();
        let out = try_execute(&store, &delete).unwrap().unwrap();
        assert_eq!(out["deleted"], 1);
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
            try_execute(&store, &insert).unwrap().unwrap();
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
        let out = try_execute(&store, &aggregate).unwrap().unwrap();
        assert_eq!(out["results"].as_array().unwrap().len(), 2);
        assert_eq!(out["results"][0]["_id"], "other");

        let sidecar: Request = serde_json::from_value(json!({
            "op": "group_sidecar",
            "coll": "docs",
            "spec": {"_id": "$status", "n": {"$sum": 1}, "total": {"$sum": "$amount"}}
        }))
        .unwrap();
        let out = try_execute(&store, &sidecar).unwrap().unwrap();
        assert_eq!(out["shards"].as_array().unwrap().len(), 3);

        let create: Request = serde_json::from_value(json!({
            "op": "create_index",
            "coll": "docs",
            "fields": ["status", "amount"]
        }))
        .unwrap();
        let out = try_execute(&store, &create).unwrap().unwrap();
        assert_eq!(out["created"], json!(["status", "amount"]));

        let list: Request = serde_json::from_value(json!({
            "op": "list_indexes",
            "coll": "docs"
        }))
        .unwrap();
        let out = try_execute(&store, &list).unwrap().unwrap();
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
        let out = try_execute(&store, &drop).unwrap().unwrap();
        assert_eq!(out["dropped"], true);
    }

    #[test]
    fn p0_unsupported_matrix_has_one_assertion_per_group() {
        // Keep this list aligned with the contract table. Adding a new group
        // without a test is a deliberate review failure.
        let cases = [
            ("sql", "sql"),
            ("explain", "explain"),
            ("cursor_aggregate", "cursors"),
            ("index_status", "index"),
            ("search", "search"),
            ("set_collection_history", "history"),
            ("set_collection_ttl", "ttl"),
            ("watch", "events"),
            ("create_stream", "streams"),
            ("traverse", "graph"),
            ("batch", "batch"),
            ("create_collection", "admin"),
        ];
        for (op, group) in cases {
            let found = spec(op);
            assert_eq!(found.group, group, "op {op}");
            assert!(!found.reason.is_empty(), "op {op}");
            let err = ApiError::new("unsupported_operation", "x");
            assert_eq!(err.code, "unsupported_operation");
        }
        assert!(unsupported_for_op("list_collections").is_none());
        assert!(unsupported_for_op("sync").is_none());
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
    }

    #[test]
    fn sharded_create_defaults_to_columnar_hash() {
        let options = ShardedOptions::default();
        let plan = options.validate(None).unwrap();
        assert_eq!(plan.shards, DEFAULT_SHARD_COUNT as usize);
        assert_eq!(plan.shard_key, ShardKey::Hash);
        assert_eq!(plan.profile, CollectionProfile::Columnar);
    }

    #[test]
    fn sharded_create_rejects_non_columnar_profiles() {
        for profile in [
            CollectionProfile::Standard,
            CollectionProfile::Vault,
            CollectionProfile::TimeSeries,
        ] {
            let err = ShardedOptions::default()
                .validate(Some(profile))
                .unwrap_err();
            assert_eq!(err.code, "invalid_collection_profile");
            assert_eq!(
                err.details.as_ref().and_then(|value| value.get("sharded")),
                Some(&Value::Bool(true))
            );
        }
    }

    #[test]
    fn sharded_create_validates_shard_count_and_map_size() {
        let zero = ShardedOptions {
            shards: Some(0),
            ..ShardedOptions::default()
        };
        assert_eq!(zero.validate(None).unwrap_err().code, "invalid_query");

        let too_many = ShardedOptions {
            shards: Some((shard_max_count() + 1) as u32),
            ..ShardedOptions::default()
        };
        assert_eq!(too_many.validate(None).unwrap_err().code, "shard_limit");

        let unaligned = ShardedOptions {
            map_size: Some(u64::try_from(nonodb_core::PAGE_SIZE + 1).unwrap()),
            ..ShardedOptions::default()
        };
        assert_eq!(unaligned.validate(None).unwrap_err().code, "invalid_query");
    }

    #[test]
    fn sharded_create_rejects_unknown_shard_key() {
        let options = ShardedOptions {
            shard_key: Some("field:tenant".into()),
            ..ShardedOptions::default()
        };
        let err = options.validate(None).unwrap_err();
        assert_eq!(err.code, "invalid_query");
        assert_eq!(
            err.details.as_ref().and_then(|value| value.get("field")),
            Some(&Value::String("sharded.shard_key".into()))
        );
    }
}
