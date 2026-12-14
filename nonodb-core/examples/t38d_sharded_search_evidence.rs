//! T38d sharded-search evidence on the frozen 1M fixture.
//!
//! Records per-shard index status, exact `$searchMeta` count/facets over 1M
//! matches, deep-page replay, a resumable reindex with per-shard progress, and
//! the explicit vector-measurement decision for this fixture.
//!
//! Usage (debug build, so the reindex stop failpoint is active):
//!   cargo run -p nonodb-core --example t38d_sharded_search_evidence -- \
//!     data/contract-gap/t38-search-1m/default docs

use std::collections::BTreeSet;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use nonodb_core::shard::ShardedCollection;
use serde_json::{json, Value};

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or_default()
}

fn timed<T>(run: impl FnOnce() -> T) -> (T, f64) {
    let started = Instant::now();
    let value = run();
    (value, started.elapsed().as_secs_f64() * 1000.0)
}

fn ids(rows: &[Value]) -> Vec<String> {
    rows.iter()
        .filter_map(|row| row.get("_id").and_then(Value::as_str).map(str::to_string))
        .collect()
}

fn main() {
    let mut args = std::env::args().skip(1);
    let root = args
        .next()
        .unwrap_or_else(|| "data/contract-gap/t38-search-1m/default".to_string());
    let name = args.next().unwrap_or_else(|| "docs".to_string());

    let mut evidence = json!({
        "goal": "T38d sharded search completion",
        "fixture": root,
        "collection": name,
        "measured_at_unix": SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or_default(),
    });

    let sharded = match ShardedCollection::open(&root, &name) {
        Ok(sharded) => sharded,
        Err(error) => {
            eprintln!("open failed: {error}");
            std::process::exit(1);
        }
    };
    let documents = sharded.count(&json!({})).unwrap_or(0);
    evidence["documents"] = json!(documents);
    evidence["shards"] = json!(sharded.shard_count());

    // ---- per-shard index status -------------------------------------------------
    let status = sharded.search_index_status().expect("search index status");
    let mut per_shard = Vec::new();
    for (shard, row) in status.iter().enumerate() {
        let collection = sharded.collection(shard).expect("shard handle");
        let documents = collection.count(&json!({})).unwrap_or(0);
        let text_matches = collection
            .search_match_count_in(
                &collection.env().read_txn().expect("read txn"),
                "name",
                "user",
                &json!({}),
            )
            .ok();
        per_shard.push(json!({
            "shard": shard,
            "documents": documents,
            "text_index_fields": row["text"],
            "fuzzy_index_fields": row["fuzzy"],
            "vector_indexes": row["vector"],
            "text_matches": text_matches,
        }));
    }
    evidence["per_shard_index_status"] = json!(per_shard);
    evidence["index_status_per_shard"] = json!(status);
    let (text_indexes, fuzzy_indexes, vector_indexes) = status.iter().fold(
        (BTreeSet::new(), BTreeSet::new(), BTreeSet::new()),
        |(mut text, mut fuzzy, mut vector), shard| {
            for field in shard["text"].as_array().into_iter().flatten() {
                text.insert(field.as_str().unwrap_or_default().to_string());
            }
            for field in shard["fuzzy"].as_array().into_iter().flatten() {
                fuzzy.insert(field.as_str().unwrap_or_default().to_string());
            }
            for def in shard["vector"].as_array().into_iter().flatten() {
                vector.insert(def["field"].as_str().unwrap_or_default().to_string());
            }
            (text, fuzzy, vector)
        },
    );
    evidence["index_inventory"] = json!({
        "text": text_indexes,
        "fuzzy": fuzzy_indexes,
        "vector": vector_indexes,
        "shards_reporting_text": status.iter().filter(|s| s["text"] == json!(["name"])).count(),
    });

    let only_reindex = std::env::var("T38D_ONLY").ok().as_deref() == Some("reindex");

    // ---- exact $searchMeta over 1M matches --------------------------------------
    let meta_spec = json!({"$searchMeta": {
        "search": {"text": {"query": "user", "path": "name"}},
        "facets": {
            "status": {"type": "string", "path": "status"},
            "tenant": {"type": "number", "path": "tenant"}
        }
    }});
    let (meta_out, meta_ms) = if only_reindex {
        (Ok(Vec::new()), 0.0)
    } else {
        timed(|| sharded.aggregate(std::slice::from_ref(&meta_spec)))
    };
    match meta_out {
        Ok(rows) => {
            if rows.is_empty() {
                // T38D_ONLY=reindex
            } else {
                let meta = &rows[0];
                let total = meta["count"]["total"].as_u64().unwrap_or(0);
                let status_buckets = meta["facets"]["status"]["buckets"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let tenant_buckets = meta["facets"]["tenant"]["buckets"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let status_sum: u64 = status_buckets
                    .iter()
                    .map(|b| b["count"].as_u64().unwrap_or(0))
                    .sum();
                let tenant_sum: u64 = tenant_buckets
                    .iter()
                    .map(|b| b["count"].as_u64().unwrap_or(0))
                    .sum();
                evidence["search_meta"] = json!({
                    "query": {"text": {"query": "user", "path": "name"}},
                    "total": total,
                    "exact": total == documents as u64,
                    "capped": meta["meta"]["capped"],
                    "duration_ms": meta_ms,
                    "facets": {
                        "status": {"buckets": status_buckets, "sum": status_sum, "matches_total": status_sum == total},
                        "tenant": {"bucket_count": tenant_buckets.len(), "sum": tenant_sum, "matches_total": tenant_sum == total},
                    },
                });
            }
        }
        Err(error) => evidence["search_meta"] = json!({"error": error.to_string()}),
    }

    // ---- deep page replay ------------------------------------------------------
    // Deep enough to span the old hard `truncate(1000)` boundary, but inside
    // the documented per-page materialization budget.
    let page = 10usize;
    let deep_skip = 50_000usize.min(documents.saturating_sub(page));
    if only_reindex {
        // measurement sections skipped
    } else {
        let first = sharded
            .search("name", "user", &json!({}), 0, Some(page))
            .expect("first page");
        let (deep, deep_ms) = timed(|| {
            sharded
                .search("name", "user", &json!({}), deep_skip, Some(page))
                .expect("deep page")
        });
        let (deep_replay, _) = timed(|| {
            sharded
                .search("name", "user", &json!({}), deep_skip, Some(page))
                .expect("deep replay")
        });
        let overlap: Vec<String> = ids(&first)
            .into_iter()
            .filter(|id| ids(&deep).contains(id))
            .collect();
        let over_budget = sharded.search(
            "name",
            "user",
            &json!({}),
            documents.saturating_sub(page),
            Some(page),
        );
        evidence["deep_page_budget"] = json!({
            "requested_skip": documents.saturating_sub(page),
            "status": if over_budget.is_ok() { "PASS" } else { "TYPED_LIMIT" },
            "error": over_budget.err().map(|error| error.to_string()),
            "owner": "T38d",
            "reason": "a page past MAX_SEARCH_PAGE must fan out one full shard prefix per shard; the coordinator materializes the whole prefix until T40 streams it",
            "limit_rows": nonodb_core::MAX_SEARCH_PAGE,
        });
        evidence["deep_page"] = json!({
            "skip": deep_skip,
            "limit": page,
            "rows": deep.len(),
            "duration_ms": deep_ms,
            "replay_identical": ids(&deep) == ids(&deep_replay),
            "overlaps_first_page": overlap,
            "first_page_rows": first.len(),
        });
    }

    // ---- resumable reindex with per-shard progress ------------------------------
    let reindex_root = format!("{root}#reindex");
    std::env::set_var("NONODB_SHARD_REINDEX_STOP_AFTER", "3");
    let (interrupted, stop_ms) = timed(|| sharded.reindex());
    std::env::remove_var("NONODB_SHARD_REINDEX_STOP_AFTER");
    let after_stop = sharded.reindex_progress().ok().flatten();
    let (resumed, resume_ms) = timed(|| sharded.reindex());
    let (full_again, full_ms) = if only_reindex {
        (Ok(Value::Null), 0.0)
    } else {
        timed(|| sharded.reindex())
    };
    evidence["reindex"] = json!({
        "root": reindex_root,
        "stop_after_shards": 3,
        "interrupted": {
            "error": interrupted.err().map(|error| error.to_string()),
            "duration_ms": stop_ms,
            "progress": after_stop,
        },
        "resumed": {
            "report": resumed.ok(),
            "duration_ms": resume_ms,
        },
        "full_rerun_ms": full_ms,
        "full_rerun_report": full_again.ok(),
        "post_reindex_status": sharded.search_index_status().ok(),
    });

    // ---- vector measurement decision -------------------------------------------
    if only_reindex {
        let out = std::env::var("T38D_OUT")
            .unwrap_or_else(|_| "data/coverage/t38d-reindex-resume-1m.json".to_string());
        std::fs::write(&out, serde_json::to_vec_pretty(&evidence).unwrap()).expect("write");
        println!("reindex-only evidence at {out}");
        return;
    }
    let sample = sharded
        .find(&nonodb_core::FindQuery {
            filter: json!({}),
            limit: Some(5),
            ..Default::default()
        })
        .unwrap_or_default();
    let mut fields: BTreeSet<String> = BTreeSet::new();
    for doc in &sample {
        for key in doc
            .as_object()
            .into_iter()
            .flatten()
            .map(|(k, _)| k.clone())
        {
            fields.insert(key);
        }
    }
    let vector_like: Vec<&String> = fields
        .iter()
        .filter(|field| {
            matches!(
                field.as_str(),
                "embedding" | "vector" | "vec" | "embeddings"
            )
        })
        .collect();
    evidence["vector_decision"] = json!({
        "status": "NOT RUN",
        "owner": "T38d",
        "reason": "the frozen 1M fixture has no vector field and no vector index, so a sharded vector measurement would need a new index and a new fixture field",
        "fixture_document_fields": fields,
        "vector_like_fields": vector_like,
        "vector_indexes": vector_indexes,
        "measured_vector_queries": 0,
        "functional_evidence": "nonodb-core/tests/shard_search.rs::sharded_search_matches_local_ids_and_is_deterministic",
    });

    evidence["hybrid_decision"] = json!({
        "status": "FUNCTIONAL ONLY",
        "owner": "T38d",
        "reason": "the 1M fixture has no graph definition; sharded hybrid_search is covered by the 3-shard test instead of a 1M timing",
        "measured_hybrid_queries": 0,
        "functional_evidence": "nonodb-core/tests/shard_search.rs::sharded_hybrid_search_merges_and_deduplicates",
    });

    let out = std::env::var("T38D_OUT")
        .unwrap_or_else(|_| "data/coverage/t38d-sharded-search-evidence.json".to_string());
    if let Some(parent) = std::path::Path::new(&out).parent() {
        std::fs::create_dir_all(parent).ok();
    }
    std::fs::write(&out, serde_json::to_vec_pretty(&evidence).unwrap()).expect("write evidence");
    println!(
        "documents={documents} meta_total={} reindex_resumed={} at {out} ({})",
        evidence["search_meta"]["total"],
        evidence["reindex"]["resumed"]["report"]["resumed"],
        now_ms(),
    );
}
