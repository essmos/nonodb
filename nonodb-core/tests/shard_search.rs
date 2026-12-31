use nonodb_core::search_all::{SearchAllRequest, SearchMode};
use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, Store, VectorMetric};
use serde_json::{json, Value};

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 64 * 1024 * 1024,
        ..Default::default()
    }
}

fn docs() -> Vec<Value> {
    vec![
        json!({"_id":"a","body":"rust database engine","name":"hello","embedding":[1.0,0.0]}),
        json!({"_id":"b","body":"python web framework","name":"world","embedding":[0.0,1.0]}),
        json!({"_id":"c","body":"rust web service","name":"helper","embedding":[0.7,0.7]}),
        json!({"_id":"d","body":"rust rust systems","name":"held","embedding":[0.7,0.7]}),
        json!({"_id":"e","body":"go service","name":"hello","embedding":[1.0,0.0]}),
        json!({"_id":"f","body":"empty","name":"zzz","embedding":[0.0,0.0]}),
    ]
}

fn ids(rows: &[Value]) -> Vec<String> {
    rows.iter()
        .map(|row| row["_id"].as_str().unwrap().to_string())
        .collect()
}

fn build_sharded(root: &std::path::Path) -> ShardedCollection {
    let c = ShardedCollection::create(root, "docs", options(3)).unwrap();
    for d in docs() {
        c.insert_one(d).unwrap();
    }
    c.create_text_index("body").unwrap();
    c.create_fuzzy_index("name").unwrap();
    c.create_vector_index("embedding", 2, VectorMetric::Cosine)
        .unwrap();
    c
}

#[test]
fn sharded_search_matches_local_ids_and_is_deterministic() {
    let sr = tempfile::tempdir().unwrap();
    let lr = tempfile::tempdir().unwrap();
    let s = build_sharded(sr.path());
    let ls = Store::open(lr.path()).unwrap();
    let l = ls
        .create_collection("docs", CollectionProfile::Columnar)
        .unwrap();
    for d in docs() {
        l.insert_one(d).unwrap();
    }
    l.create_text_index("body").unwrap();
    l.create_fuzzy_index("name").unwrap();
    l.create_vector_index("embedding", 2, VectorMetric::Cosine)
        .unwrap();

    let mut sh = ids(&s.search("body", "rust", &json!({}), 0, Some(10)).unwrap());
    let mut lo = ids(&l.search("body", "rust", &json!({}), 0, Some(10)).unwrap());
    sh.sort();
    lo.sort();
    assert_eq!(sh, lo, "text ids");

    let mut sf = ids(&s
        .fuzzy_search("name", "helo", 1, &json!({}), Some(10))
        .unwrap());
    let mut lf = ids(&l
        .fuzzy_search("name", "helo", 1, &json!({}), Some(10))
        .unwrap());
    sf.sort();
    lf.sort();
    assert_eq!(sf, lf, "fuzzy ids");

    let sv = s
        .vector_search("embedding", &[0.7, 0.7], &json!({}), 0, Some(4))
        .unwrap();
    let first = ids(&sv);
    assert_eq!(
        first,
        vec!["c", "d", "a", "b"],
        "equal distances tie-break by _id"
    );
    let again = ids(&s
        .vector_search("embedding", &[0.7, 0.7], &json!({}), 0, Some(4))
        .unwrap());
    assert_eq!(first, again, "vector search must not depend on shard order");

    let req = SearchAllRequest {
        coll: "docs".into(),
        mode: SearchMode::Lexical,
        query: Some("rust".into()),
        fields: Vec::new(),
        vector: None,
        vector_field: None,
        filter: json!({}),
        skip: 0,
        limit: Some(10),
        max_distance: None,
        rrf_k: None,
    };
    let sr = s.search_all(&req).unwrap();
    let lr = l.search_all(&req).unwrap();
    let mut si = ids(&sr.results);
    let mut li = ids(&lr.results);
    si.sort();
    li.sort();
    assert_eq!(si, li, "search_all ids");
    let unique: std::collections::HashSet<_> = ids(&sr.results).into_iter().collect();
    assert_eq!(
        unique.len(),
        sr.results.len(),
        "search_all must deduplicate"
    );
    assert_eq!(
        sr.candidate_count,
        sr.results.len(),
        "candidate_count must count each candidate once"
    );
}

#[test]
fn sharded_empty_or_missing_index_is_typed() {
    let sr = tempfile::tempdir().unwrap();
    let s = ShardedCollection::create(sr.path(), "docs", options(3)).unwrap();
    for d in docs() {
        s.insert_one(d).unwrap();
    }
    let err = s
        .search("body", "rust", &json!({}), 0, Some(10))
        .unwrap_err();
    assert!(
        format!("{err}").contains("index"),
        "typed missing-index error: {err}"
    );
}

#[test]
fn sharded_search_index_crud_and_reindex() {
    let sr = tempfile::tempdir().unwrap();
    let s = ShardedCollection::create(sr.path(), "docs", options(3)).unwrap();
    for d in docs() {
        s.insert_one(d).unwrap();
    }
    s.create_text_index("body").unwrap();
    s.create_fuzzy_index("name").unwrap();
    s.create_vector_index("embedding", 2, VectorMetric::Cosine)
        .unwrap();
    assert!(s.list_text_indexes().unwrap().contains(&"body".to_string()));
    assert!(s
        .list_fuzzy_indexes()
        .unwrap()
        .contains(&"name".to_string()));
    assert!(s
        .list_vector_indexes()
        .unwrap()
        .iter()
        .any(|d| d.field == "embedding"));

    let status = s.search_index_status().unwrap();
    assert_eq!(status.len(), 3);
    assert!(status.iter().all(|shard| shard["text"] == json!(["body"])));
    assert!(status.iter().all(|shard| shard["fuzzy"] == json!(["name"])));
    assert!(status
        .iter()
        .all(|shard| shard["vector"][0]["field"] == "embedding"));

    let report = s.reindex().unwrap();
    assert_eq!(report["shards"], 3);
    assert!(report["reindexed"].as_u64().unwrap() >= 3);

    assert!(s.drop_text_index("body").unwrap());
    assert!(s.drop_fuzzy_index("name").unwrap());
    assert!(s.drop_vector_index("embedding").unwrap());
    assert!(!s.list_text_indexes().unwrap().contains(&"body".to_string()));
    assert!(!s
        .list_fuzzy_indexes()
        .unwrap()
        .contains(&"name".to_string()));
    assert!(!s
        .list_vector_indexes()
        .unwrap()
        .iter()
        .any(|d| d.field == "embedding"));
}

#[test]
fn sharded_search_aggregation_stage_is_explicit() {
    let sr = tempfile::tempdir().unwrap();
    let s = ShardedCollection::create(sr.path(), "docs", options(3)).unwrap();
    for d in docs() {
        s.insert_one(d).unwrap();
    }
    s.create_text_index("body").unwrap();
    match s.aggregate(&[json!({"$search": {"text": {"query": "rust", "path": "body"}}})]) {
        Ok(rows) => assert_eq!(rows.len(), 3, "sharded $search must fan out and merge"),
        Err(error) => panic!("sharded $search must be supported, got: {error}"),
    }
}

#[test]
fn sharded_search_meta_and_vector_stage_are_global() {
    let sr = tempfile::tempdir().unwrap();
    let s = ShardedCollection::create(sr.path(), "docs", options(3)).unwrap();
    for d in docs() {
        s.insert_one(d).unwrap();
    }
    s.create_text_index("body").unwrap();
    s.create_vector_index("embedding", 2, VectorMetric::Cosine)
        .unwrap();
    let meta = s
        .aggregate(&[
            json!({"$searchMeta": {"search": {"text": {"query": "rust", "path": "body"}}}}),
        ])
        .unwrap();
    assert_eq!(meta.len(), 1);
    assert_eq!(meta[0]["count"]["total"], 3);
    let vec = s.aggregate(&[json!({"$vectorSearch": {"path": "embedding", "queryVector": [0.7, 0.7], "limit": 4, "numCandidates": 4}})]).unwrap();
    assert_eq!(ids(&vec), vec!["c", "d", "a", "b"]);
}

#[test]
fn sharded_search_page_replay_is_stable_and_lossless() {
    let sr = tempfile::tempdir().unwrap();
    let s = ShardedCollection::create(sr.path(), "docs", options(3)).unwrap();
    for d in docs() {
        s.insert_one(d).unwrap();
    }
    s.create_text_index("body").unwrap();
    let first = ids(&s.search("body", "rust", &json!({}), 0, Some(2)).unwrap());
    let again = ids(&s.search("body", "rust", &json!({}), 0, Some(2)).unwrap());
    assert_eq!(
        first, again,
        "same page request replayed must return the same page"
    );
    let page2 = ids(&s.search("body", "rust", &json!({}), 2, Some(2)).unwrap());
    assert_eq!(first.len(), 2);
    assert_eq!(page2.len(), 1);
    let mut all = first;
    all.extend(page2);
    all.sort();
    all.dedup();
    assert_eq!(
        all,
        vec!["a", "c", "d"],
        "pagination must not lose or duplicate rows"
    );
}

#[test]
fn sharded_search_filters_empty_and_missing_indexes_are_typed() {
    let sr = tempfile::tempdir().unwrap();
    let s = ShardedCollection::create(sr.path(), "docs", options(3)).unwrap();
    for d in docs() {
        s.insert_one(d).unwrap();
    }
    s.create_text_index("body").unwrap();
    let filtered = s
        .search("body", "rust", &json!({"_id": "a"}), 0, Some(10))
        .unwrap();
    assert_eq!(ids(&filtered), vec!["a"]);

    let er = tempfile::tempdir().unwrap();
    let empty = ShardedCollection::create(er.path(), "empty", options(3)).unwrap();
    empty.create_text_index("body").unwrap();
    assert!(empty
        .search("body", "rust", &json!({}), 0, Some(10))
        .unwrap()
        .is_empty());

    let fe = s
        .fuzzy_search("name", "helo", 1, &json!({}), Some(10))
        .unwrap_err();
    assert!(
        format!("{fe}").contains("index"),
        "typed fuzzy missing-index error: {fe}"
    );
    let ve = s
        .vector_search("embedding", &[1.0, 0.0], &json!({}), 0, Some(1))
        .unwrap_err();
    assert!(
        format!("{ve}").contains("index"),
        "typed vector missing-index error: {ve}"
    );
}

#[test]
fn sharded_search_deep_pagination_replays_without_truncation() {
    let root = tempfile::tempdir().unwrap();
    let s = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let total = 2_500usize;
    for i in 0..total {
        s.insert_one(json!({
            "_id": format!("doc-{i:05}"),
            "body": "rust database engine",
            "tenant": i % 7,
        }))
        .unwrap();
    }
    s.create_text_index("body").unwrap();

    // Pages of 400 span the old `truncate(1000)` / `min(1000)` boundary.
    let page = 400usize;
    let mut seen = Vec::new();
    let mut skip = 0usize;
    while skip < total {
        let first = ids(&s
            .search("body", "rust", &json!({}), skip, Some(page))
            .unwrap());
        let replay = ids(&s
            .search("body", "rust", &json!({}), skip, Some(page))
            .unwrap());
        assert_eq!(first, replay, "page at skip {skip} must replay identically");
        assert!(!first.is_empty(), "page at skip {skip} must not be empty");
        seen.extend(first);
        skip += page;
    }
    assert_eq!(seen.len(), total, "no rows may be lost or duplicated");
    let unique: std::collections::HashSet<_> = seen.iter().cloned().collect();
    assert_eq!(unique.len(), total, "each row appears exactly once");
    assert!(
        s.search("body", "rust", &json!({}), total, Some(page))
            .unwrap()
            .is_empty(),
        "past-the-end page is empty, not silently short"
    );

    // `search_all` must resolve the same deep offsets.
    let req = |skip: usize| SearchAllRequest {
        coll: "docs".into(),
        mode: SearchMode::Lexical,
        query: Some("rust".into()),
        fields: Vec::new(),
        vector: None,
        vector_field: None,
        filter: json!({}),
        skip,
        limit: Some(page),
        max_distance: None,
        rrf_k: None,
    };
    let deep = s.search_all(&req(2_000)).unwrap();
    assert_eq!(deep.results.len(), 400, "search_all deep page is full");
    let deep_replay = s.search_all(&req(2_000)).unwrap();
    assert_eq!(ids(&deep.results), ids(&deep_replay.results));

    // A page past the end is empty, not a silently short page.
    assert!(
        s.search("body", "rust", &json!({}), total + 100, Some(page))
            .unwrap()
            .is_empty(),
        "past-the-end page is empty"
    );

    // Above the page budget a single page fails loudly. (The sharded fan-out
    // clamps each shard to its own row count, so the budget is enforced by the
    // collection page API itself.)
    let store_dir = tempfile::tempdir().unwrap();
    let store = Store::open(store_dir.path()).unwrap();
    let local = store
        .create_collection("docs", CollectionProfile::Columnar)
        .unwrap();
    for i in 0..3 {
        local
            .insert_one(json!({"_id": format!("l{i}"), "body": "rust engine"}))
            .unwrap();
    }
    local.create_text_index("body").unwrap();
    let over = local
        .search(
            "body",
            "rust",
            &json!({}),
            0,
            Some(nonodb_core::MAX_SEARCH_PAGE + 1),
        )
        .unwrap_err();
    assert!(
        over.to_string().contains("search page budget"),
        "typed page-budget error: {over}"
    );
}

#[test]
fn sharded_search_meta_counts_every_match_exactly() {
    let root = tempfile::tempdir().unwrap();
    let s = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let total = 2_400usize;
    for i in 0..total {
        s.insert_one(json!({
            "_id": format!("doc-{i:05}"),
            "body": "rust database engine",
            "status": if i % 3 == 0 { "active" } else { "inactive" },
            "tenant": i % 5,
        }))
        .unwrap();
    }
    s.create_text_index("body").unwrap();

    // Independent reference: the union of per-shard `_id` sets.
    let mut reference: std::collections::HashSet<String> = Default::default();
    for shard in 0..3 {
        let c = s.collection(shard).unwrap();
        let page = c
            .search("body", "rust", &json!({}), 0, Some(5_000))
            .unwrap();
        reference.extend(ids(&page));
    }
    assert_eq!(reference.len(), total, "fixture must be fully indexed");

    let meta = s
        .aggregate(&[json!({"$searchMeta": {
            "search": {"text": {"query": "rust", "path": "body"}},
            "facets": {
                "status": {"type": "string", "path": "status"},
                "tenant": {"type": "number", "path": "tenant"}
            }
        }})])
        .unwrap();
    assert_eq!(meta.len(), 1);
    assert_eq!(
        meta[0]["count"]["total"].as_u64().unwrap() as usize,
        total,
        "exact count must not be capped at 1000"
    );
    assert_eq!(meta[0]["meta"]["capped"], json!(false));

    let status = meta[0]["facets"]["status"]["buckets"].as_array().unwrap();
    let active = status
        .iter()
        .find(|bucket| bucket["_id"] == json!("active"))
        .unwrap();
    assert_eq!(active["count"], json!(800u64), "exact bucket count");
    let status_sum: u64 = status.iter().map(|b| b["count"].as_u64().unwrap()).sum();
    assert_eq!(status_sum as usize, total, "facets cover every match");

    let tenant = meta[0]["facets"]["tenant"]["buckets"].as_array().unwrap();
    assert_eq!(tenant.len(), 5, "one bucket per tenant");
    let tenant_sum: u64 = tenant.iter().map(|b| b["count"].as_u64().unwrap()).sum();
    assert_eq!(tenant_sum as usize, total);

    // Fuzzy meta must count the whole match set exactly too.
    s.create_fuzzy_index("body").unwrap();
    let filtered = s
        .aggregate(&[json!({"$searchMeta": {
            "search": {"text": {"query": "rust", "path": "body", "fuzzy": {"maxEdits": 1}}}
        }})])
        .unwrap();
    assert_eq!(
        filtered[0]["count"]["total"].as_u64().unwrap() as usize,
        total,
        "fuzzy match count is exact too"
    );
}

#[test]
fn sharded_search_missing_on_every_shard_reports_invalid_query() {
    let root = tempfile::tempdir().unwrap();
    let s = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for i in 0..10 {
        s.insert_one(json!({"_id": format!("doc-{i:03}"), "body": "rust engine"}))
            .unwrap();
    }
    // No shard has the index: the logical collection has none either, so the
    // sharded error must match the single-collection `invalid_query` code.
    let error = s
        .search("body", "rust", &json!({}), 0, Some(10))
        .unwrap_err();
    assert!(
        matches!(error, nonodb_core::Error::Query(_)),
        "uniform missing index is a query error: {error}"
    );
    assert_eq!(error.code(), "invalid_query");
    assert!(
        error.to_string().contains("no text index"),
        "keeps the typed reason: {error}"
    );
}

#[test]
fn sharded_search_partial_shard_failure_names_the_shard() {
    let root = tempfile::tempdir().unwrap();
    let s = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for i in 0..30 {
        s.insert_one(json!({"_id": format!("doc-{i:03}"), "body": "rust engine"}))
            .unwrap();
    }
    s.create_text_index("body").unwrap();
    // Remove the index from exactly one shard to simulate a partial fan-out.
    let collection = s.collection(1).unwrap();
    assert!(collection.drop_text_index("body").unwrap());

    let error = s
        .search("body", "rust", &json!({}), 0, Some(10))
        .unwrap_err();
    let text = error.to_string();
    assert!(
        matches!(error, nonodb_core::Error::ShardedUnsupported { .. }),
        "typed partial-failure error: {error}"
    );
    assert!(text.contains("search"), "names the operation: {text}");
    assert!(text.contains("shard 1"), "names the failed shard: {text}");
    assert!(
        text.contains("no text index"),
        "keeps the shard's own typed reason: {text}"
    );

    let meta_error = s
        .aggregate(&[
            json!({"$searchMeta": {"search": {"text": {"query": "rust", "path": "body"}}}}),
        ])
        .unwrap_err();
    assert!(
        meta_error.to_string().contains("shard 1"),
        "meta fan-out names the failed shard: {meta_error}"
    );
}

#[test]
fn sharded_hybrid_search_merges_and_deduplicates() {
    use nonodb_core::graph::{GraphDef, HybridOptions};
    use nonodb_core::shard::ShardKey;

    let root = tempfile::tempdir().unwrap();
    let mut options = options(3);
    // Suffix routing keeps every node next to the edges that reference it.
    options.key = ShardKey::Suffix;
    let mut s = ShardedCollection::create(root.path(), "docs", options).unwrap();
    let def: GraphDef =
        serde_json::from_value(json!({"node_collection": "docs", "edge_collection": "docs"}))
            .unwrap();
    s.set_graph(def.clone()).unwrap();
    // A sharded self-graph stores nodes and edges in the same collection, so
    // every document carries `from`/`to`; the chain x0 -> x1 -> x2 -> x3 makes
    // each node reachable from its own shard's seed.
    for shard in 0..3 {
        for node in 0..4 {
            s.insert_one(json!({
                "_id": format!("x{node}-s{shard}"),
                "from": format!("x{node}-s{shard}"),
                "to": format!("x{}-s{shard}", (node + 1).min(3)),
                "embedding": if node == 0 { json!([1.0, 0.0]) } else { json!([0.0, 1.0]) },
            }))
            .unwrap();
        }
    }
    s.create_vector_index("embedding", 2, VectorMetric::Cosine)
        .unwrap();

    let hybrid: HybridOptions = serde_json::from_value(json!({
        "field": "embedding",
        "vector": [1.0, 0.0],
        "k": 3,
        "max_depth": 1,
        "limit": 10
    }))
    .unwrap();
    let out = s.hybrid_search(hybrid.clone()).unwrap();
    let items = out["items"].as_array().unwrap();
    assert!(!items.is_empty(), "sharded hybrid_search must return items");
    let mut seen = std::collections::HashSet::new();
    for item in items {
        let id = item["id"].as_str().unwrap().to_string();
        assert!(seen.insert(id.clone()), "duplicate hybrid item {id}");
        assert!(
            item["score"].as_f64().is_some(),
            "hybrid item keeps its score: {item}"
        );
    }
    // Every shard seeds x0 and reaches x1 through its own edge.
    for shard in 0..3 {
        assert!(
            seen.contains(&format!("x1-s{shard}")),
            "shard {shard} graph expansion missing from the merged result"
        );
    }
    assert_eq!(items.len(), 10, "global limit applies to the merged list");
    assert_eq!(
        out["nodes"],
        json!(12),
        "nodes counts every merged node before the limit"
    );
    assert_eq!(
        out["truncated"],
        json!(true),
        "limit truncation is reported"
    );
    assert!(
        out["edges"].as_u64().unwrap() >= 3,
        "per-shard edge counts are merged: {}",
        out["edges"]
    );

    // Replay must be deterministic across shard fan-out.
    let again = s.hybrid_search(hybrid).unwrap();
    let ids_out: Vec<_> = items.iter().map(|i| i["id"].clone()).collect();
    let ids_again: Vec<_> = again["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["id"].clone())
        .collect();
    assert_eq!(ids_out, ids_again, "hybrid merge is deterministic");
}

#[test]
fn sharded_compound_search_keeps_mixed_string_and_object_id_documents() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "products", options(3)).unwrap();
    let oid_a = json!({"$oid": "64b64c0000000000000000a1"});
    let oid_b = json!({"$oid": "64b64c0000000000000000a2"});
    for (id, title, status) in [
        (oid_a.clone(), "coffee beans", "active"),
        (oid_b.clone(), "coffee grinder", "active"),
        (json!("str-1"), "coffee maker", "active"),
        (json!("str-2"), "coffee filter", "hidden"),
    ] {
        docs.insert_one(json!({"_id": id, "title": title, "status": status}))
            .unwrap();
    }
    docs.create_text_index("title").unwrap();
    let out = docs
        .aggregate(&[json!({"$search": {"compound": {
            "must": {"text": {"query": "coffee", "path": "title"}},
            "filter": {"equals": {"path": "status", "value": "active"}}
        }}})])
        .unwrap();
    assert_eq!(out.len(), 3, "{out:?}");
    let mut returned: Vec<Value> = out.iter().map(|doc| doc["_id"].clone()).collect();
    returned.sort_by_key(|a| a.to_string());
    let mut expected = vec![oid_a, oid_b, json!("str-1")];
    expected.sort_by_key(|a| a.to_string());
    assert_eq!(returned, expected);
}

#[test]
fn single_store_compound_search_keeps_mixed_string_and_object_id_documents() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let c = store
        .create_collection("products", CollectionProfile::Columnar)
        .unwrap();
    let oid_a = json!({"$oid": "64b64c0000000000000000a1"});
    let oid_b = json!({"$oid": "64b64c0000000000000000a2"});
    for (id, title, status) in [
        (oid_a.clone(), "coffee beans", "active"),
        (oid_b.clone(), "coffee grinder", "active"),
        (json!("str-1"), "coffee maker", "active"),
        (json!("str-2"), "coffee filter", "hidden"),
    ] {
        c.insert_one(json!({"_id": id, "title": title, "status": status}))
            .unwrap();
    }
    c.create_text_index("title").unwrap();
    let out = c
        .aggregate(&[json!({"$search": {"compound": {
            "must": {"text": {"query": "coffee", "path": "title"}},
            "filter": {"equals": {"path": "status", "value": "active"}}
        }}})])
        .unwrap();
    assert_eq!(out.len(), 3, "{out:?}");
    let mut returned: Vec<Value> = out.iter().map(|doc| doc["_id"].clone()).collect();
    returned.sort_by_key(|a| a.to_string());
    let mut expected = vec![oid_a, oid_b, json!("str-1")];
    expected.sort_by_key(|a| a.to_string());
    assert_eq!(returned, expected);
}
