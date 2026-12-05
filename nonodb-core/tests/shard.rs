use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, Error, FindQuery, IndexSpec, Store};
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
fn sharded_limited_find_stays_bounded_after_deletes() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..120 {
        docs.insert_one(doc(&format!("b{index:03}"), index))
            .unwrap();
    }
    for index in (0..120).step_by(2) {
        assert_eq!(
            docs.delete(&json!({"_id": format!("b{index:03}")}), false)
                .unwrap(),
            1
        );
    }
    assert_eq!(docs.count(&json!({})).unwrap(), 60);

    // Raw/open/deleted bookkeeping disables the natural-limit cache. The
    // bounded fallback must still stop at the limit instead of collecting all
    // matching rows.
    let page = docs
        .find(&FindQuery {
            filter: json!({}),
            limit: Some(10),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.len(), 10);

    // Cursor-style `_id` keyset paging with an explicit global order.
    let first = docs
        .find(&FindQuery {
            filter: json!({}),
            sort: vec![("_id".into(), 1)],
            limit: Some(5),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(first.len(), 5);
    let last = first.last().unwrap()["_id"].clone();
    let second = docs
        .find(&FindQuery {
            filter: json!({"_id": {"$gt": last}}),
            sort: vec![("_id".into(), 1)],
            limit: Some(5),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(second.len(), 5);
    assert!(second[0]["_id"].as_str() > first[4]["_id"].as_str());
}

#[test]
fn sharded_aggregation_merges_groups_across_shards() {
    std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..60 {
        docs.insert_one(json!({
            "_id": format!("a{index:03}"),
            "status": if index % 2 == 0 { "paid" } else { "other" },
            "amount": index,
        }))
        .unwrap();
    }
    let rows = docs
        .aggregate(&[
            json!({"$match": {}}),
            json!({"$group": {
                "_id": "$status",
                "n": {"$sum": 1},
                "total": {"$sum": "$amount"},
                "min": {"$min": "$amount"},
                "max": {"$max": "$amount"},
                "avg": {"$avg": "$amount"},
            }}),
            json!({"$sort": {"_id": 1}}),
            json!({"$limit": 2}),
        ])
        .unwrap();
    assert_eq!(rows.len(), 2);
    let paid = rows.iter().find(|row| row["_id"] == "paid").unwrap();
    assert_eq!(paid["n"].as_f64(), Some(30.0));
    assert_eq!(paid["total"].as_f64(), Some(870.0));
    assert_eq!(paid["min"].as_f64(), Some(0.0));
    assert_eq!(paid["max"].as_f64(), Some(58.0));
    assert_eq!(paid["avg"].as_f64(), Some(29.0));

    for stage in ["$unwind", "$lookup", "$facet", "$bucket"] {
        let error = docs.aggregate(&[json!({stage: {}})]).unwrap_err();
        assert!(
            matches!(error, Error::UnsupportedOperation { .. }),
            "stage {stage}: {error}"
        );
    }
    for op in [
        "$push",
        "$first",
        "$last",
        "$addToSet",
        "$percentile",
        "$stdDevPop",
    ] {
        let error = docs
            .aggregate(&[json!({"$group": {"_id": "$status", "x": {op: "$amount"}}})])
            .unwrap_err();
        assert!(
            matches!(error, Error::UnsupportedOperation { .. }),
            "accumulator {op}: {error}"
        );
    }
}

#[test]
fn sharded_secondary_index_fanout_and_sorted_find() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..60 {
        docs.insert_one(json!({
            "_id": format!("i{index:03}"),
            "status": if index % 3 == 0 { "paid" } else { "other" },
            "ts": index,
        }))
        .unwrap();
    }
    let spec = IndexSpec {
        fields: vec!["status".into(), "ts".into()],
        name: "by_status_ts".into(),
        directions: vec![1, -1],
        unique: false,
        sparse: false,
        partial_filter_expression: None,
        include: Vec::new(),
        geo: false,
    };
    docs.create_index(&spec).unwrap();
    assert!(docs
        .list_indexes()
        .unwrap()
        .iter()
        .any(|(name, unique)| name == "by_status_ts" && !unique));

    // The compound index covers the equality prefix (`status`) and the
    // descending sort (`ts`), so every shard reads only its bounded prefix.
    let rows = docs
        .find(&FindQuery {
            filter: json!({"status": "paid"}),
            sort: vec![("ts".into(), -1)],
            skip: 2,
            limit: Some(3),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["ts"], 51);
    assert_eq!(rows[1]["ts"], 48);
    assert_eq!(rows[2]["ts"], 45);

    // Recreating an identical index is a no-op on every shard.
    docs.create_index(&spec).unwrap();
    assert_eq!(docs.list_indexes().unwrap().len(), 1);

    assert!(docs.drop_index("by_status_ts").unwrap());
    assert!(docs.list_indexes().unwrap().is_empty());
    assert!(!docs.drop_index("by_status_ts").unwrap());
}

#[test]
fn sharded_insert_assigns_ids_like_the_single_collection_path() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    let id = docs.insert_one(json!({"v": 1})).unwrap();
    assert!(!id.is_empty());
    assert_eq!(docs.find_by_key(&id).unwrap().unwrap()["v"], 1);

    let ids = docs
        .insert_many(&[json!({"v": 2}), json!({"v": 3})])
        .unwrap();
    assert_eq!(ids.len(), 2);
    assert_eq!(docs.count(&json!({})).unwrap(), 3);
    for id in ids {
        assert!(docs.find_by_key(&id).unwrap().is_some());
    }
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

fn ids_of(rows: &[Value]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            row.get("_id")
                .and_then(Value::as_str)
                .expect("document _id")
                .to_string()
        })
        .collect()
}

#[test]
fn sharded_skip_and_limit_are_applied_globally() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..40 {
        docs.insert_one(doc(&format!("p{index:03}"), index))
            .unwrap();
    }

    let ascending = docs
        .find(&FindQuery {
            filter: json!({}),
            sort: vec![("v".into(), 1)],
            skip: 7,
            limit: Some(8),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(ascending.len(), 8);
    assert_eq!(ascending[0]["v"], 7);
    assert_eq!(ascending[7]["v"], 14);

    let descending = docs
        .find(&FindQuery {
            filter: json!({}),
            sort: vec![("v".into(), -1)],
            skip: 6,
            limit: Some(5),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(descending.len(), 5);
    assert_eq!(descending[0]["v"], 33);
    assert_eq!(descending[4]["v"], 29);

    // Without a global sort the result order is unspecified, but `skip` is
    // still global: two disjoint pages must cover the whole collection once.
    let first_page = docs
        .find(&FindQuery {
            filter: json!({}),
            skip: 0,
            limit: Some(25),
            ..Default::default()
        })
        .unwrap();
    let second_page = docs
        .find(&FindQuery {
            filter: json!({}),
            skip: 25,
            limit: Some(15),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(first_page.len(), 25);
    assert_eq!(second_page.len(), 15);

    let mut seen = ids_of(&first_page);
    seen.extend(ids_of(&second_page));
    let unique: std::collections::BTreeSet<_> = seen.iter().cloned().collect();
    assert_eq!(unique.len(), 40, "pages overlapped: {seen:?}");
}

#[test]
fn sharded_limit_is_capped_after_the_merge() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(4)).unwrap();
    for index in 0..50 {
        docs.insert_one(doc(&format!("l{index:03}"), index))
            .unwrap();
    }

    // No shard may contribute more than `skip + limit`, and the merged result
    // must still honour the global `limit`.
    let rows = docs
        .find(&FindQuery {
            filter: json!({}),
            skip: 41,
            limit: Some(4),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(rows.len(), 4);
    let ids = ids_of(&rows);
    let unique: std::collections::BTreeSet<_> = ids.iter().cloned().collect();
    assert_eq!(
        unique.len(),
        ids.len(),
        "duplicate rows after merge: {ids:?}"
    );

    // A small limit must not silently scan/return one row per shard.
    let small = docs
        .find(&FindQuery {
            filter: json!({}),
            limit: Some(2),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(small.len(), 2);

    let exhausted = docs
        .find(&FindQuery {
            filter: json!({}),
            skip: 50,
            limit: Some(10),
            ..Default::default()
        })
        .unwrap();
    assert!(exhausted.is_empty());
}

#[test]
fn sharded_find_stream_honours_skip_and_limit() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..30 {
        docs.insert_one(doc(&format!("s{index:03}"), index))
            .unwrap();
    }

    let mut streamed = Vec::new();
    docs.find_stream(
        &FindQuery {
            filter: json!({}),
            skip: 11,
            limit: Some(6),
            ..Default::default()
        },
        |document| {
            streamed.push(document);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(streamed.len(), 6);
    let ids = ids_of(&streamed);
    let unique: std::collections::BTreeSet<_> = ids.iter().cloned().collect();
    assert_eq!(unique.len(), ids.len(), "stream repeated a row: {ids:?}");

    // Sorted streams take the bounded find fallback; `skip` must still be
    // applied exactly once, after the global merge.
    let mut sorted = Vec::new();
    docs.find_stream(
        &FindQuery {
            filter: json!({}),
            sort: vec![("v".into(), 1)],
            skip: 10,
            limit: Some(4),
            ..Default::default()
        },
        |document| {
            sorted.push(document);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(sorted.len(), 4);
    assert_eq!(sorted[0]["v"], 10);
    assert_eq!(sorted[3]["v"], 13);

    let mut none = Vec::new();
    docs.find_stream(
        &FindQuery {
            filter: json!({}),
            skip: 30,
            limit: Some(5),
            ..Default::default()
        },
        |document| {
            none.push(document);
            Ok(())
        },
    )
    .unwrap();
    assert!(none.is_empty());
}

#[test]
fn sharded_empty_shards_do_not_break_scans_or_reopen() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(4)).unwrap();
    docs.insert_one(doc("only", 1)).unwrap();

    let stats = docs.stats().unwrap();
    assert_eq!(stats.shards, 4);
    assert_eq!(stats.rows, 1);
    assert_eq!(docs.count(&json!({})).unwrap(), 1);
    assert_eq!(docs.find(&FindQuery::default()).unwrap().len(), 1);

    let mut missing = Vec::new();
    docs.find_stream(
        &FindQuery {
            filter: json!({"missing": true}),
            ..Default::default()
        },
        |document| {
            missing.push(document);
            Ok(())
        },
    )
    .unwrap();
    assert!(missing.is_empty());

    drop(docs);
    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.shard_count(), 4);
    assert_eq!(docs.count(&json!({})).unwrap(), 1);
    assert!(docs.find_by_key("absent").unwrap().is_none());

    assert_eq!(docs.delete(&json!({"_id": "only"}), false).unwrap(), 1);
    assert_eq!(docs.count(&json!({})).unwrap(), 0);
    assert!(docs.find(&FindQuery::default()).unwrap().is_empty());
    assert_eq!(docs.stats().unwrap().rows, 0);

    drop(docs);
    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.count(&json!({})).unwrap(), 0);
}

#[test]
fn sharded_catalog_reopens_from_a_nested_root_after_seal() {
    let root = tempfile::tempdir().unwrap();
    let database_root = root.path().join("nested").join("database");

    let docs = ShardedCollection::create(&database_root, "docs", options(2)).unwrap();
    for index in 0..24 {
        docs.insert_one(doc(&format!("n{index:03}"), index))
            .unwrap();
    }
    docs.seal().unwrap();
    drop(docs);

    for _ in 0..2 {
        let docs = ShardedCollection::open(&database_root, "docs").unwrap();
        assert_eq!(docs.name(), "docs");
        assert_eq!(docs.shard_count(), 2);
        assert_eq!(docs.catalog_version(), 1);
        assert_eq!(docs.count(&json!({})).unwrap(), 24);
        assert_eq!(docs.find_by_key("n017").unwrap().unwrap()["v"], 17);
    }
}

#[test]
fn sharded_open_reports_missing_corrupt_and_incomplete_catalogs() {
    let root = tempfile::tempdir().unwrap();

    let error = ShardedCollection::open(root.path(), "absent").unwrap_err();
    assert!(
        matches!(&error, Error::Query(message) if message.contains("catalog")),
        "{error}"
    );

    let error = ShardedCollection::create(root.path(), "zero", options(0)).unwrap_err();
    assert!(
        matches!(&error, Error::Query(message) if message.contains("at least one shard")),
        "{error}"
    );

    let docs = ShardedCollection::create(root.path(), "corrupt", options(2)).unwrap();
    docs.insert_one(doc("c1", 1)).unwrap();
    drop(docs);
    std::fs::write(
        root.path().join("corrupt").join("catalog.json"),
        b"{not json",
    )
    .unwrap();
    let error = ShardedCollection::open(root.path(), "corrupt").unwrap_err();
    assert!(matches!(error, Error::Json(_)), "{error}");

    let docs = ShardedCollection::create(root.path(), "incomplete", options(3)).unwrap();
    docs.insert_one(doc("i1", 1)).unwrap();
    drop(docs);
    std::fs::remove_dir_all(root.path().join("incomplete").join("shard-0001")).unwrap();
    let error = ShardedCollection::open(root.path(), "incomplete").unwrap_err();
    assert!(
        matches!(&error, Error::Query(message) if message.contains("shard 1")),
        "{error}"
    );

    let error = ShardedCollection::create(root.path(), "incomplete", options(3)).unwrap_err();
    assert!(
        matches!(&error, Error::Query(message) if message.contains("already exists")),
        "{error}"
    );
}

#[test]
fn catalog_lock_blocks_a_second_writer_and_recovery_finishes_building() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let error = ShardedCollection::open(root.path(), "docs").unwrap_err();
    assert!(error.to_string().contains("locked"), "{error}");
    drop(docs);

    let path = root.path().join("docs/catalog.json");
    let mut catalog: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    catalog["state"] = json!("building");
    std::fs::write(&path, serde_json::to_vec_pretty(&catalog).unwrap()).unwrap();

    let report = ShardedCollection::recover(root.path(), "docs").unwrap();
    assert!(report.repaired);
    assert_eq!(report.shards, 3);
    assert_eq!(report.catalog_version, 2);
    assert_eq!(report.state, nonodb_core::shard::CatalogState::Active);
    assert_eq!(
        report.health.state,
        nonodb_core::shard::ShardHealthState::Ok
    );
}
