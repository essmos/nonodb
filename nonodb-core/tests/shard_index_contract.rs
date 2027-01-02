//! T3 sharded index contract: per-shard describe/drift, sparse, partial,
//! covering explain, geo parity across 10 shards, and reindex during writes.
//!
//! The reindex stop failpoint is compiled only with `debug_assertions`; in a
//! release build it is inert and only the deterministic single-shard gap is
//! skipped by the same test body (it then runs a full rebuild).

use std::sync::Mutex;

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, Error, FindQuery, IndexSpec, Store};
use serde_json::{json, Value};

/// Reindex failpoints are process-global environment variables.
static FAILPOINT: Mutex<()> = Mutex::new(());

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 64 * 1024 * 1024,
        ..Default::default()
    }
}

fn spec(fields: &[&str], unique: bool, sparse: bool) -> IndexSpec {
    IndexSpec {
        fields: fields.iter().map(|field| field.to_string()).collect(),
        name: String::new(),
        directions: Vec::new(),
        unique,
        sparse,
        partial_filter_expression: None,
        include: Vec::new(),
        geo: false,
    }
}

fn query(filter: Value) -> FindQuery {
    FindQuery {
        filter,
        ..Default::default()
    }
}

fn point(lon: f64, lat: f64) -> Value {
    json!({"type": "Point", "coordinates": [lon, lat]})
}

#[test]
fn describe_collection_reports_per_shard_indexes_and_explicit_drift() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    docs.insert_one(json!({"_id": "a", "v": 1})).unwrap();

    let clean = docs.describe_collection().unwrap();
    assert_eq!(clean["shards"], 3);
    assert_eq!(clean["drift"]["detected"], false);
    assert_eq!(clean["indexes"].as_array().unwrap().len(), 3);
    // `_id` is the primary key, not a secondary definition: every shard
    // reports an empty secondary set on a fresh collection.
    assert!(clean["indexes"]
        .as_array()
        .unwrap()
        .iter()
        .all(|shard| shard["indexes"] == json!([])));

    // Build the index on exactly one shard, bypassing the fan-out.
    docs.collection(1)
        .unwrap()
        .create_index_fields(&["v".to_string()], false, &[])
        .unwrap();

    let drifted = docs.describe_collection().unwrap();
    assert_eq!(drifted["drift"]["detected"], true);
    let entries = drifted["drift"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "{entries:?}");
    assert_eq!(entries[0]["kind"], "missing");
    assert_eq!(entries[0]["index"], "v");
    assert_eq!(entries[0]["present_on"], json!([1]));
    assert_eq!(entries[0]["missing_from"], json!([0, 2]));
    let shard_one = drifted["indexes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|shard| shard["shard"] == 1)
        .unwrap();
    assert_eq!(shard_one["indexes"][0]["fields"], json!(["v"]));
    assert_eq!(
        shard_one["indexes"][0]["format"],
        json!(nonodb_core::index::FORMAT_VERSION)
    );

    docs.collection(1).unwrap().drop_index("v").unwrap();
    assert_eq!(
        docs.describe_collection().unwrap()["drift"]["detected"],
        false
    );

    // Same name, different definitions on different shards is drift too.
    for (shard, field) in [(0usize, "a"), (1, "b"), (2, "a")] {
        let mut same_name = spec(&[field], false, false);
        same_name.name = "mixed".into();
        docs.collection(shard)
            .unwrap()
            .create_indexes(std::slice::from_ref(&same_name))
            .unwrap();
    }
    let mismatched = docs.describe_collection().unwrap();
    assert_eq!(mismatched["drift"]["detected"], true);
    let entries = mismatched["drift"]["entries"].as_array().unwrap();
    let mismatch = entries
        .iter()
        .find(|entry| entry["kind"] == "definition_mismatch")
        .unwrap_or_else(|| panic!("definition drift must be named: {entries:?}"));
    assert_eq!(mismatch["index"], "mixed");
    assert_eq!(mismatch["definitions"].as_array().unwrap().len(), 2);
}

#[test]
fn sparse_index_omits_missing_fields_on_every_shard_and_unique_sparse_is_typed() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let mut expected: Vec<usize> = vec![0; 3];
    let mut documents: Vec<u64> = vec![0; 3];
    let mut indexed_docs = 0usize;
    for i in 0..60usize {
        let id = format!("doc-{i:03}");
        let has_v = i % 3 != 0;
        let mut doc = json!({"_id": id.clone()});
        let shard = docs.route_shard(&id);
        documents[shard] += 1;
        if has_v {
            doc["v"] = json!(i);
            expected[shard] += 1;
            indexed_docs += 1;
        }
        docs.insert_one(doc).unwrap();
    }
    assert!(expected.iter().all(|count| *count > 0));

    docs.create_index(&spec(&["v"], false, true)).unwrap();

    let described = docs.describe_collection().unwrap();
    let mut total_entries = 0u64;
    for (shard, expected_entries) in expected.iter().enumerate() {
        let row = described["indexes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["shard"] == shard as u64)
            .unwrap();
        let entries = row["indexes"][0]["entries"].as_u64().unwrap();
        assert_eq!(
            entries, *expected_entries as u64,
            "shard {shard} indexed a document without `v`"
        );
        assert_eq!(row["documents"], documents[shard]);
        total_entries += entries;
    }
    assert_eq!(
        total_entries, indexed_docs as u64,
        "sparse index holds one entry per document that has the field"
    );
    // Documents without `v` remain visible to scans and by `_id`.
    assert_eq!(docs.count(&json!({"_id": "doc-000"})).unwrap(), 1);
    assert!(docs.find_by_key("doc-000").unwrap().is_some());
    assert_eq!(docs.count(&json!({"v": {"$exists": true}})).unwrap(), 40);
    for shard in 0..3 {
        let indexes = docs.collection(shard).unwrap().list_index_defs().unwrap();
        assert!(indexes.iter().any(|def| def.name() == "v" && def.sparse));
    }

    // A shard-local unique index is not global. Sparse does not widen that
    // guarantee, so the request stays typed and fail-closed.
    let error = docs.create_index(&spec(&["v"], true, true)).unwrap_err();
    match error {
        Error::ShardedUnsupported { operation, reason } => {
            assert_eq!(operation, "create_index");
            assert!(reason.contains("global_unique"), "{reason}");
        }
        other => panic!("expected typed global_unique rejection, got {other:?}"),
    }
    assert_eq!(
        docs.describe_collection().unwrap()["union"],
        json!(["v"]),
        "a rejected create must not fan out"
    );
}

#[test]
fn partial_index_is_not_used_by_a_plan_that_does_not_imply_its_predicate() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for (id, status, score) in [
        ("active-1", "active", 10),
        ("active-2", "active", 20),
        ("inactive-1", "inactive", 30),
        ("inactive-2", "inactive", 5),
    ] {
        docs.insert_one(json!({"_id": id, "status": status, "score": score}))
            .unwrap();
    }
    let mut partial = spec(&["score"], false, false);
    partial.partial_filter_expression = Some(json!({"status": "active"}));
    docs.create_index(&partial).unwrap();

    // The filter does not imply `status: "active"`, so the planner must not
    // use the partial index: inactive-1 has to be returned.
    let unimplied = query(json!({"score": {"$gte": 10}}));
    let plan = docs.explain_find(&unimplied).unwrap();
    assert_eq!(plan["covering"], false);
    for row in plan["per_shard"].as_array().unwrap() {
        let local = &row["plan"];
        assert_eq!(local["index_used"], false, "{local}");
        assert_ne!(local["access_path"], "index_scan", "{local}");
    }
    let ids: Vec<String> = docs
        .find(&unimplied)
        .unwrap()
        .iter()
        .map(|doc| doc["_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(ids.len(), 3, "{ids:?}");
    assert!(ids.iter().any(|id| id == "inactive-1"));

    // With the predicate included the partial index is usable on every shard.
    let implied = query(json!({"status": "active", "score": {"$gte": 10}}));
    let plan = docs.explain_find(&implied).unwrap();
    for row in plan["per_shard"].as_array().unwrap() {
        let local = &row["plan"];
        assert_eq!(local["index_used"], true, "{local}");
        assert_eq!(local["access_path"], "index_scan", "{local}");
    }
    let ids: Vec<String> = docs
        .find(&implied)
        .unwrap()
        .iter()
        .map(|doc| doc["_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(ids, vec!["active-1", "active-2"]);
}

#[test]
fn covering_index_explain_reports_every_shard_and_no_fetch() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for i in 0..30 {
        docs.insert_one(json!({"_id": format!("doc-{i:03}"), "g": "x", "v": i}))
            .unwrap();
    }
    let mut covering = spec(&["g"], false, false);
    covering.include = vec!["v".to_string()];
    docs.create_index(&covering).unwrap();

    let mut query = query(json!({"g": "x"}));
    query.projection = Some(json!({"g": 1, "v": 1, "_id": 0}));

    let plan = docs.explain_find(&query).unwrap();
    assert_eq!(plan["covering"], true, "{plan}");
    assert_eq!(plan["per_shard"].as_array().unwrap().len(), 3);
    for row in plan["per_shard"].as_array().unwrap() {
        let local = &row["plan"];
        assert_eq!(local["access_path"], "index_scan", "{local}");
        assert_eq!(local["covering"], true, "{local}");
    }
    // A projection outside the index still forces a fetch on every shard.
    let mut outside = query.clone();
    outside.projection = Some(json!({"g": 1, "other": 1, "_id": 0}));
    let plan = docs.explain_find(&outside).unwrap();
    assert_eq!(plan["covering"], false);
    for row in plan["per_shard"].as_array().unwrap() {
        assert_eq!(row["plan"]["covering"], false);
    }
}

#[test]
fn geo_near_sorts_globally_on_ten_shards_and_geo_within_matches_single() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "places", options(10)).unwrap();
    let single_dir = tempfile::tempdir().unwrap();
    let single_store = Store::open(single_dir.path()).unwrap();
    let single = single_store
        .create_collection("places", CollectionProfile::Standard)
        .unwrap();

    let mut shards_used = std::collections::BTreeSet::new();
    // Distinct distances from the centre so the order is unambiguous.
    for i in 0..200usize {
        let angle = (i as f64) * 0.37;
        let radius = (i as f64 + 1.0) * 0.001;
        let lon = 19.94 + radius * angle.cos();
        let lat = 50.06 + radius * angle.sin();
        let id = format!("p-{i:03}");
        let doc = json!({"_id": id, "loc": point(lon, lat)});
        docs.insert_one(doc.clone()).unwrap();
        single.insert_one(doc).unwrap();
        shards_used.insert(docs.route_shard(&id));
    }
    assert_eq!(shards_used.len(), 10, "probe must use all 10 shards");
    docs.create_index(&IndexSpec {
        fields: vec!["loc".to_string()],
        geo: true,
        ..spec(&["loc"], false, false)
    })
    .unwrap();

    let near_filter = json!({"loc": {"$near": {
        "$geometry": {"type": "Point", "coordinates": [19.94, 50.06]},
        "$maxDistance": 100_000
    }}});
    let mut near = query(near_filter);
    near.limit = Some(20);
    let sharded_ids: Vec<String> = docs
        .find(&near)
        .unwrap()
        .iter()
        .map(|doc| doc["_id"].as_str().unwrap().to_string())
        .collect();
    let single_ids: Vec<String> = single
        .find(&near)
        .unwrap()
        .iter()
        .map(|doc| doc["_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(sharded_ids.len(), 20);
    assert_eq!(sharded_ids, single_ids, "$near must sort globally");

    // $geoWithin with a bbox per shard yields the single-store set.
    let within = query(json!({"loc": {"$geoWithin": {
        "$box": [[19.90, 50.02], [19.98, 50.10]]
    }}}));
    let mut sharded: Vec<String> = docs
        .find(&within)
        .unwrap()
        .iter()
        .map(|doc| doc["_id"].as_str().unwrap().to_string())
        .collect();
    let mut single_ids: Vec<String> = single
        .find(&within)
        .unwrap()
        .iter()
        .map(|doc| doc["_id"].as_str().unwrap().to_string())
        .collect();
    sharded.sort();
    single_ids.sort();
    assert!(!sharded.is_empty());
    assert_eq!(sharded, single_ids, "$geoWithin set parity on 10 shards");
}

#[test]
fn reindex_during_writes_keeps_every_document_in_the_index() {
    let _guard = FAILPOINT.lock().unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for i in 0..90 {
        docs.insert_one(json!({"_id": format!("doc-{i:03}"), "v": i}))
            .unwrap();
    }
    docs.create_index(&spec(&["v"], false, false)).unwrap();

    let interrupted = {
        std::env::set_var("NONODB_SHARD_REINDEX_STOP_AFTER", "1");
        let result = docs.reindex();
        std::env::remove_var("NONODB_SHARD_REINDEX_STOP_AFTER");
        result.is_err()
    };
    if interrupted {
        assert!(docs.reindex_progress().unwrap().is_some());
    }

    // Writes land mid-rebuild: some shards are rebuilt, some are not.
    for i in 90..120 {
        docs.insert_one(json!({"_id": format!("doc-{i:03}"), "v": i}))
            .unwrap();
    }
    // The final pass must finish the remaining shards without losing the
    // writes made while the marker was present.
    if interrupted {
        docs.reindex().unwrap();
    } else {
        // Release builds have no failpoint; rebuild once to exercise the path.
        docs.reindex().unwrap();
    }
    assert!(docs.reindex_progress().unwrap().is_none());

    for i in 0..120 {
        let id = format!("doc-{i:03}");
        let found = docs.find(&query(json!({"v": i}))).unwrap();
        assert_eq!(found.len(), 1, "document {id} is missing from the index");
        assert_eq!(found[0]["_id"], id);
    }
    // The index set is identical on every shard after the rebuild.
    let described = docs.describe_collection().unwrap();
    assert_eq!(described["drift"]["detected"], false, "{described}");
    assert_eq!(docs.count(&json!({})).unwrap(), 120);
}
