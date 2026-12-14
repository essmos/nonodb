//! Standard → columnar migration preserves state, history and indexes.

use nonodb_core::columnar::Settings;
use nonodb_core::migration::migrate_to_columnar;
use nonodb_core::shard::ShardedCollection;
use nonodb_core::{CollectionProfile, FindQuery, IndexSpec, Store, VectorMetric};
use serde_json::{json, Value};

fn all(coll: &nonodb_core::Collection<'_>) -> Vec<Value> {
    coll.find(&FindQuery {
        sort: vec![("_id".into(), 1)],
        ..Default::default()
    })
    .unwrap()
}

fn sharded_all(coll: &ShardedCollection) -> Vec<Value> {
    coll.find(&FindQuery {
        sort: vec![("_id".into(), 1)],
        ..Default::default()
    })
    .unwrap()
}

fn history(coll: &nonodb_core::Collection<'_>, id: &str) -> Vec<(String, Option<Value>, bool)> {
    let mut out: Vec<_> = coll
        .history_all(id, true)
        .unwrap()
        .into_iter()
        .map(|entry| (entry.op, entry.doc, entry.deleted))
        .collect();
    out.reverse();
    out
}

fn sharded_history(coll: &ShardedCollection, id: &str) -> Vec<(String, Option<Value>, bool)> {
    let mut out: Vec<_> = coll
        .history(id, None, true)
        .unwrap()
        .into_iter()
        .map(|entry| (entry.op, entry.doc, entry.deleted))
        .collect();
    out.reverse();
    out
}

#[test]
fn standard_to_columnar_migrates_large_documents_and_preserves_state() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    store
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    store.set_collection_history("docs", 20).unwrap();
    store
        .set_collection_ttl_after("docs", "expires", 315_360_000, None)
        .unwrap();

    let payload = "x".repeat(900_000);
    let source = store.collection("docs").unwrap();
    source
        .create_indexes(&[
            IndexSpec {
                fields: vec!["v".into()],
                name: "unique_v".into(),
                directions: Vec::new(),
                unique: true,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            },
            IndexSpec {
                fields: vec!["status".into(), "v".into()],
                name: "compound_inc".into(),
                directions: Vec::new(),
                unique: false,
                sparse: false,
                partial_filter_expression: None,
                include: vec!["payload".into()],
                geo: false,
            },
            IndexSpec {
                fields: vec!["region".into()],
                name: "sparse_region".into(),
                directions: Vec::new(),
                unique: false,
                sparse: true,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            },
            IndexSpec {
                fields: vec!["status".into()],
                name: "partial_paid".into(),
                directions: Vec::new(),
                unique: false,
                sparse: false,
                partial_filter_expression: Some(json!({"status": "paid"})),
                include: Vec::new(),
                geo: false,
            },
            IndexSpec {
                fields: vec!["tags".into()],
                name: "multikey_tags".into(),
                directions: Vec::new(),
                unique: false,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            },
            IndexSpec {
                fields: vec!["loc".into()],
                name: "geo_loc".into(),
                directions: Vec::new(),
                unique: false,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: true,
            },
        ])
        .unwrap();
    source.create_text_index("body").unwrap();
    source.create_fuzzy_index("name").unwrap();
    source
        .create_vector_index("emb", 4, VectorMetric::Cosine)
        .unwrap();

    source
        .insert_one(json!({
            "_id": "a",
            "v": 1,
            "status": "new",
            "region": "eu",
            "tags": ["red", "blue"],
            "payload": payload,
            "expires": {"$date": "2035-01-02T03:04:05Z"},
            "body": "quick brown fox",
            "name": "hello world",
            "emb": [1.0, 0.0, 0.0, 0.0],
            "loc": {"type": "Point", "coordinates": [10.0, 50.0]},
            "nested": {"n": 1},
        }))
        .unwrap();
    source
        .insert_one(json!({
            "_id": "b",
            "v": 2,
            "status": "paid",
            "region": "us",
            "tags": ["blue"],
            "expires": {"$date": "2035-01-02T03:04:05Z"},
            "body": "lazy dog",
            "name": "hello there",
            "emb": [0.0, 1.0, 0.0, 0.0],
            "loc": {"type": "Point", "coordinates": [-20.0, 40.0]},
        }))
        .unwrap();
    source
        .insert_one(json!({
            "_id": "c",
            "v": 3,
            "status": "new",
            "tags": [],
            "expires": {"$date": "2035-01-02T03:04:05Z"},
        }))
        .unwrap();
    source
        .update(
            &json!({"_id": "a"}),
            &json!({"$set": {"status": "paid", "nested.n": 10, "tags": ["red"]}}),
            false,
        )
        .unwrap();
    source.delete(&json!({"_id": "c"}), false).unwrap();

    let report =
        migrate_to_columnar(&store, "docs", &store, "docs_col", &Settings::default()).unwrap();
    assert_eq!(report.documents, 2);
    assert_eq!(report.history_ids, 3);
    assert_eq!(report.indexes, 6);
    assert_eq!(report.text_indexes, 1);
    assert_eq!(report.fuzzy_indexes, 1);
    assert_eq!(report.vector_indexes, 1);
    assert_eq!(report.ttl_seconds, Some(315_360_000));
    assert_eq!(report.ttl_field.as_deref(), Some("expires"));

    assert_eq!(
        store.collection_profile("docs").unwrap(),
        Some(CollectionProfile::Standard)
    );
    assert_eq!(
        store.collection_profile("docs_col").unwrap(),
        Some(CollectionProfile::Columnar)
    );
    let source = store.collection("docs").unwrap();
    let catalog = store
        .sharded_catalog("docs_col")
        .unwrap()
        .expect("migration target must be a sharded catalog");
    assert_eq!(catalog.shards.len(), 1);
    assert_eq!(catalog.ttl_field.as_deref(), Some("expires"));
    assert_eq!(catalog.ttl_seconds, Some(315_360_000));
    assert_eq!(catalog.history_max_versions, Some(20));
    let rtxn = store.read_txn().unwrap();
    assert!(
        store.collection_at(&rtxn, "docs_col").unwrap().is_none(),
        "migration target must not be a root-store plain collection"
    );
    rtxn.commit().unwrap();
    let target = ShardedCollection::open(dir.path(), "docs_col").unwrap();
    assert_eq!(target.shard_count(), 1);
    assert_eq!(all(&source), sharded_all(&target));
    assert_eq!(
        source.find_by_key("a").unwrap(),
        target.find_by_key("a").unwrap()
    );
    assert_eq!(
        source.find_by_key("b").unwrap(),
        target.find_by_key("b").unwrap()
    );
    assert!(target.find_by_key("c").unwrap().is_none());
    assert_eq!(
        all(&source)[0]
            .get("payload")
            .and_then(Value::as_str)
            .map(str::len),
        Some(900_000)
    );
    assert_eq!(
        source.list_indexes().unwrap(),
        target.list_indexes().unwrap()
    );
    assert_eq!(
        source.list_text_indexes().unwrap(),
        target.list_text_indexes().unwrap()
    );
    assert_eq!(
        source.list_fuzzy_indexes().unwrap(),
        target.list_fuzzy_indexes().unwrap()
    );
    assert_eq!(
        source
            .list_vector_indexes()
            .unwrap()
            .into_iter()
            .map(|def| (def.field, def.dims, def.metric))
            .collect::<Vec<_>>(),
        target
            .list_vector_indexes()
            .unwrap()
            .into_iter()
            .map(|def| (def.field, def.dims, def.metric))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        target.ttl(),
        (Some(315_360_000), Some("expires".into()), false)
    );
    assert_eq!(target.catalog().history_max_versions, Some(20));
    for id in ["a", "b", "c"] {
        assert_eq!(
            history(&source, id),
            sharded_history(&target, id),
            "history {id}"
        );
    }

    // The standard source stays fully usable after migration.
    assert_eq!(source.count(&json!({})).unwrap(), 2);
    assert_eq!(
        source
            .find(&FindQuery {
                filter: json!({"v": 1}),
                ..Default::default()
            })
            .unwrap()
            .len(),
        1
    );
}
