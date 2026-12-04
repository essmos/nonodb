use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, Error, FindQuery, Store};
use serde_json::{json, Value};

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 64 * 1024 * 1024,
        ..Default::default()
    }
}

fn doc(id: &str, value: i64) -> Value {
    json!({"_id": id, "v": value, "nested": {"n": value % 7}})
}

#[test]
fn sharded_point_ops_and_scatter_find() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    assert_eq!(docs.shard_count(), 3);

    for index in 0..30 {
        docs.insert_one(doc(&format!("d{index:03}"), index))
            .unwrap();
    }
    assert_eq!(docs.count(&json!({})).unwrap(), 30);
    assert_eq!(docs.find_by_key("d007").unwrap().unwrap()["v"], 7);

    let found = docs
        .find(&FindQuery {
            filter: json!({}),
            sort: vec![("v".into(), -1)],
            limit: Some(5),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(found.len(), 5);
    assert_eq!(found[0]["v"], 29);
    assert_eq!(found[4]["v"], 25);

    let page = docs
        .find(&FindQuery {
            filter: json!({}),
            sort: vec![("v".into(), 1)],
            skip: 5,
            limit: Some(5),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.len(), 5);
    assert_eq!(page[0]["v"], 5);
    assert_eq!(page[4]["v"], 9);

    let mut streamed = Vec::new();
    docs.find_stream(
        &FindQuery {
            filter: json!({}),
            limit: Some(5),
            ..Default::default()
        },
        |doc| {
            streamed.push(doc);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(streamed.len(), 5);

    assert_eq!(
        docs.update(&json!({"_id": "d007"}), &json!({"$set": {"v": 700}}), false)
            .unwrap(),
        1
    );
    assert_eq!(docs.find_by_key("d007").unwrap().unwrap()["v"], 700);
    assert_eq!(docs.delete(&json!({"_id": "d007"}), false).unwrap(), 1);
    assert!(docs.find_by_key("d007").unwrap().is_none());
    assert_eq!(docs.count(&json!({})).unwrap(), 29);
}

#[test]
fn sharded_duplicate_and_cross_shard_writes_are_rejected() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    docs.insert_one(doc("same", 1)).unwrap();
    let error = docs.insert_one(doc("same", 2)).unwrap_err();
    assert!(matches!(error, Error::DuplicateKey(_)), "{error}");

    let error = docs
        .update(&json!({"v": {"$gte": 0}}), &json!({"$set": {"v": 3}}), true)
        .unwrap_err();
    assert!(matches!(error, Error::CrossShard(_)), "{error}");
    let error = docs.delete(&json!({"v": 1}), true).unwrap_err();
    assert!(matches!(error, Error::CrossShard(_)), "{error}");
}

#[test]
fn sharded_catalog_reopens_and_keeps_shards() {
    let root = tempfile::tempdir().unwrap();
    {
        let docs = ShardedCollection::create(root.path(), "docs", options(4)).unwrap();
        for index in 0..40 {
            docs.insert_one(doc(&format!("r{index:03}"), index))
                .unwrap();
        }
        assert_eq!(docs.catalog_version(), 1);
    }
    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.shard_count(), 4);
    assert_eq!(docs.count(&json!({})).unwrap(), 40);
    assert_eq!(docs.find_by_key("r019").unwrap().unwrap()["v"], 19);
}

#[test]
fn unsharded_standard_collection_stays_default() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let collection = store
        .create_collection("plain", CollectionProfile::Standard)
        .unwrap();
    collection.insert_one(doc("plain-1", 1)).unwrap();
    assert_eq!(collection.count(&json!({})).unwrap(), 1);
    assert_eq!(collection.profile(), CollectionProfile::Standard);
}
