//! Runtime listener information exposed to the CLI and GUI.

use std::sync::{OnceLock, RwLock};

use serde::Serialize;
use serde_json::{json, Value};

#[derive(Clone, Debug, Serialize)]
pub struct TcpListenerInfo {
    pub configured: String,
    pub bound: String,
    pub tls: bool,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ServerInfo {
    pub version: String,
    pub tcp: Option<TcpListenerInfo>,
    pub unix: Option<String>,
    pub advertise_url: Option<String>,
}

static INFO: OnceLock<RwLock<ServerInfo>> = OnceLock::new();

fn slot() -> &'static RwLock<ServerInfo> {
    INFO.get_or_init(|| {
        RwLock::new(ServerInfo {
            version: env!("CARGO_PKG_VERSION").to_string(),
            ..ServerInfo::default()
        })
    })
}

pub fn set_tcp(configured: &str, bound: &str, tls: bool) {
    let mut info = slot().write().unwrap_or_else(|p| p.into_inner());
    info.tcp = Some(TcpListenerInfo {
        configured: configured.to_string(),
        bound: bound.to_string(),
        tls,
    });
    drop(info);
    crate::instance::set_tcp(configured, bound, tls);
}

pub fn set_unix(path: &std::path::Path) {
    let mut info = slot().write().unwrap_or_else(|p| p.into_inner());
    info.unix = Some(path.display().to_string());
}

pub fn set_advertise_url(value: Option<String>) {
    let mut info = slot().write().unwrap_or_else(|p| p.into_inner());
    info.advertise_url = value.clone();
    drop(info);
    crate::instance::set_advertise_url(value);
}

pub fn snapshot() -> ServerInfo {
    slot().read().unwrap_or_else(|p| p.into_inner()).clone()
}

/// Public, versioned capability description for clients and migration tools.
fn limit(value: u64, unit: &str, scope: &str, hint: &str) -> Value {
    json!({"value": value, "unit": unit, "scope": scope, "hint": hint})
}

pub fn capabilities() -> Value {
    json!({
        "schema_version": 2,
        "server_version": env!("CARGO_PKG_VERSION"),
        "api": {
            "http_json": true,
            "mongodb_wire": true,
            "sql": true,
            "native_clients": ["python", "node", "rust", "go"],
        },
        "features": {
            "search": {
                "search_all": true,
                "modes": ["lexical", "fuzzy", "vector", "hybrid"],
                "atlas_pipeline_subset": true,
            },
            "aggregation": {
                "convert": true,
                "conversion_aliases": [
                    "$toString", "$toInt", "$toLong", "$toDouble",
                    "$toDecimal", "$toBool", "$toDate"
                ],
                "lookup_pipeline_let": true,
            },
            "ttl": {
                "insertion_based": true,
                "date_field": true,
                "backfill": true,
                "strict_reads_default": true,
            },
            "events": {
                "collection_events": true,
                "watch": true,
                "webhooks": true,
                "webhook_thresholds": ["count", "sum", "avg"],
            },
            "graph": {
                "traverse": true,
                "shortest_path": true,
                "adjacency": true,
                "compact_adjacency": true,
                "projection": true,
                "edge_filter": true,
                "node_filter": true,
                "neighbors": true,
                "hybrid_rerank": true,
                "temporal_as_of": true,
                "edge_scope_required": true,
                "online_rebuild": true,
                "graph_lookup_fast_path": true,
                "vector_seed": true,
                "algorithms": ["bfs", "dfs", "dijkstra"],
                "directions": ["out", "in", "both"],
            },
            "storage": {
                "history": true,
                "vault": true,
                "branching": true,
                "backups": true,
                "replication": true,
                "timeseries": {
                    "profile": "timeseries",
                    "codecs": [
                        "delta", "delta_delta", "gorilla_xor", "dictionary",
                        "for_bitpack", "bool_bits", "byte_shuffle", "deflate"
                    ],
                    "granularities": ["seconds", "minutes", "hours"],
                    "compression_levels": ["fast", "balanced", "max"],
                    "aggregation": true,
                    "retention": true,
                    "point_lookup": "synthetic_id",
                },
                "columnar": {
                    "profile": "columnar",
                    "codecs": [
                        "delta", "delta_delta", "gorilla_xor", "dictionary",
                        "for_bitpack", "bool_bits", "byte_shuffle", "deflate"
                    ],
                    "compression_levels": ["fast", "balanced", "max"],
                    "bucket_by": "id_hash",
                    "operation_parity": "standard",
                    "point_lookup": "id_locator",
                    "update_overlay": true,
                    "compaction": true,
                },
            },
            "sharding": crate::sharding::sharded_capabilities(),
            "migration": {
                "mongodb_ddl": true,
                "migrate_script": true,
                "shadow_mode": true,
                "restore_to": true,
            },
        },
        "limits": {
            "document_bytes": limit(
                nonodb_core::MAX_DOCUMENT_BYTES as u64,
                "bytes",
                "document",
                "a single serialized document is rejected with document_too_large above this size"
            ),
            "aggregate_docs": limit(
                nonodb_core::MAX_AGGREGATE_DOCS as u64,
                "documents",
                "query",
                "aggregate scans this many documents at most; narrow with $match/$limit or use cursor_aggregate"
            ),
            "query_max_bytes": limit(
                nonodb_core::aggregate::max_bytes() as u64,
                "bytes",
                "query",
                "group and sort state above this returns resource_exhausted (HTTP 422); reduce groups, project fewer fields, or split the query"
            ),
            "find_docs": limit(
                nonodb_core::collection::max_find_docs() as u64,
                "documents",
                "query",
                "an unbounded find materializes at most this many documents; set limit, narrow the filter, or page by a range"
            ),
            "search_results": limit(
                1000,
                "documents",
                "search",
                "search_all returns at most this many hits; page with skip/limit or narrow the filter"
            ),
            "lookup_values": limit(
                nonodb_core::MAX_LOOKUP_VALUES as u64,
                "values",
                "query",
                "$lookup/$in above this is rejected with invalid_query; chunk the input values"
            ),
            "graph_start_ids": limit(
                10_000,
                "ids",
                "graph",
                "a traversal accepts this many start ids at most; split the seed set"
            ),
            "graph_depth": limit(
                nonodb_core::graph::MAX_GRAPH_DEPTH as u64,
                "hops",
                "graph",
                "deeper traversal is rejected; raise the limit in config only when needed"
            ),
            "graph_nodes": limit(
                nonodb_core::graph::DEFAULT_GRAPH_NODES as u64,
                "nodes",
                "graph",
                "traversal stops at this node budget; narrow labels/edge_filter or reduce max_depth"
            ),
            "graph_edges": limit(
                nonodb_core::graph::DEFAULT_GRAPH_EDGES as u64,
                "edges",
                "graph",
                "traversal stops at this edge budget; narrow labels/edge_filter or reduce max_depth"
            ),
            "graph_bytes": limit(
                nonodb_core::graph::DEFAULT_GRAPH_BYTES as u64,
                "bytes",
                "graph",
                "traversal working memory; reduce max_depth, labels, or projection"
            ),
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_are_versioned_and_secret_free() {
        let value = capabilities();
        assert_eq!(value["schema_version"], 2);
        assert_eq!(value["features"]["ttl"]["date_field"], true);
        let aggregate = &value["limits"]["aggregate_docs"];
        assert_eq!(aggregate["unit"], "documents");
        assert_eq!(aggregate["scope"], "query");
        assert!(aggregate["hint"]
            .as_str()
            .is_some_and(|hint| hint.contains("$match")));
        assert!(value["limits"]["query_max_bytes"]["value"].is_number());
        assert!(value["limits"]["find_docs"]["value"].is_number());
        assert_eq!(value["features"]["aggregation"]["convert"], true);
        assert_eq!(value["features"]["graph"]["vector_seed"], true);
        assert!(value.get("token").is_none());
        let text = value.to_string();
        assert!(!text.contains("token"));
        assert!(!text.contains("secret"));
    }
}
