//! Replication, backup, compaction, and accounting tests for columnar collections.

use nonodb_core::{FindQuery, Store, VectorMetric};
use serde_json::json;

fn columnar<'a>(store: &'a Store, name: &'a str) -> nonodb_core::Collection<'a> {
    store
        .create_columnar_collection(
            name,
            &nonodb_core::columnar::Settings {
                storage: nonodb_core::columnar::Storage::Legacy,
                ..Default::default()
            },
        )
        .unwrap()
}

#[test]
fn columnar_replication_apply_is_idempotent_and_maintains_indexes() {
    let pd = tempfile::tempdir().unwrap();
    let rd = tempfile::tempdir().unwrap();
    let primary_store = Store::open(pd.path()).unwrap();
    let replica_store = Store::open(rd.path()).unwrap();
    let primary = columnar(&primary_store, "docs");
    let replica = columnar(&replica_store, "docs");
    replica.create_index("v", true).unwrap();

    let id = primary.insert_one(json!({"_id": "a", "v": 1})).unwrap();
    let after = primary.find_by_key(&id).unwrap().unwrap();
    let mut wtxn = replica_store.write_txn().unwrap();
    replica
        .apply_replication_change_txn(&mut wtxn, "insert", &id, Some(&after), None)
        .unwrap();
    wtxn.commit().unwrap();
    assert_eq!(
        replica.find_by_key("a").unwrap(),
        Some(json!({"_id": "a", "v": 1}))
    );
    assert_eq!(
        replica.lookup("v", &[json!(1)], None).unwrap(),
        vec![Some(json!({"_id": "a", "v": 1}))]
    );

    let mut wtxn = replica_store.write_txn().unwrap();
    assert!(replica
        .apply_replication_change_txn(&mut wtxn, "insert", &id, Some(&after), None)
        .is_err());
    drop(wtxn);

    let updated = json!({"_id": "a", "v": 2});
    let mut wtxn = replica_store.write_txn().unwrap();
    replica
        .apply_replication_change_txn(&mut wtxn, "update", &id, Some(&updated), None)
        .unwrap();
    wtxn.commit().unwrap();
    assert_eq!(replica.find_by_key("a").unwrap(), Some(updated));
    assert!(replica.lookup("v", &[json!(1)], None).unwrap()[0].is_none());
    assert_eq!(
        replica.lookup("v", &[json!(2)], None).unwrap()[0],
        Some(json!({"_id": "a", "v": 2}))
    );

    let mut wtxn = replica_store.write_txn().unwrap();
    replica
        .apply_replication_change_txn(&mut wtxn, "delete", &id, None, None)
        .unwrap();
    wtxn.commit().unwrap();
    assert!(replica.find_by_key("a").unwrap().is_none());
    assert!(replica.lookup("v", &[json!(2)], None).unwrap()[0].is_none());

    let oid = json!({"$oid": "0123456789abcdef01234567"});
    let object_id = primary.insert_one(json!({"_id": oid, "v": 3})).unwrap();
    let after = primary.find_by_key(&object_id).unwrap().unwrap();
    let mut wtxn = replica_store.write_txn().unwrap();
    replica
        .apply_replication_change_txn(&mut wtxn, "insert", &object_id, Some(&after), None)
        .unwrap();
    wtxn.commit().unwrap();
    assert_eq!(replica.find_by_key(&object_id).unwrap(), Some(after));
    let mut wtxn = replica_store.write_txn().unwrap();
    replica
        .apply_replication_change_txn(&mut wtxn, "delete", &object_id, None, None)
        .unwrap();
    wtxn.commit().unwrap();
    assert!(replica.find_by_key(&object_id).unwrap().is_none());
}

#[test]
fn columnar_backup_copy_and_reopen_preserves_documents() {
    let source_dir = tempfile::tempdir().unwrap();
    let backup_dir = tempfile::tempdir().unwrap();
    let source = Store::open(source_dir.path()).unwrap();
    columnar(&source, "docs");
    source
        .set_collection_ttl_after("docs", "expireAt", 60, Some(false))
        .unwrap();
    let c = source.collection("docs").unwrap();
    for index in 0..20 {
        c.insert_one(json!({"_id": format!("d{index:02}"), "v": index}))
            .unwrap();
    }
    let now = nonodb_core::ttl::now_ms();
    let date = |ms: u64| json!({"$date": {"$numberLong": ms.to_string()}});
    c.insert_one(json!({
        "_id": "expired",
        "expireAt": date(now.saturating_sub(120_000)),
        "v": 99,
    }))
    .unwrap();
    c.insert_one(json!({
        "_id": "alive",
        "expireAt": date(now + 120_000),
        "v": 100,
    }))
    .unwrap();
    source.seal_columnar("docs").unwrap();
    let backup_path = backup_dir.path().join("data.mdb");
    source
        .copy_to_file(&backup_path, nonodb_core::heed::CompactionOption::Enabled)
        .unwrap();
    drop(source);

    let restored = Store::open(backup_dir.path()).unwrap();
    let r = restored.collection("docs").unwrap();
    assert_eq!(r.count(&json!({})).unwrap(), 21);
    assert_eq!(r.find_by_key("d07").unwrap().unwrap()["v"], 7);
    assert!(r.find_by_key("expired").unwrap().is_some());
    let due = restored.ttl_due(now, 100).unwrap();
    assert!(due.iter().any(|entry| entry.id == "expired"), "{due:?}");
    let visible = r.find(&FindQuery::default()).unwrap();
    assert!(
        visible.iter().all(|doc| doc["_id"] != "expired"),
        "{visible:?}"
    );
    assert_eq!(
        r.find(&FindQuery {
            filter: json!({"v": {"$gte": 18, "$lt": 99}}),
            sort: vec![("v".into(), -1)],
            ..Default::default()
        })
        .unwrap()[0]["_id"],
        "d19"
    );
}

#[test]
fn columnar_compaction_merges_overlays_and_preserves_visible_state() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let c = columnar(&store, "docs");
    c.create_index("v", true).unwrap();
    for index in 0..30 {
        c.insert_one(json!({"_id": format!("d{index:02}"), "v": index}))
            .unwrap();
    }
    store.seal_columnar("docs").unwrap();
    for index in 0..10 {
        c.update(
            &json!({"_id": format!("d{index:02}")}),
            &json!({"$set": {"v": index + 100}}),
            false,
        )
        .unwrap();
    }
    for index in 20..30 {
        c.delete(&json!({"_id": format!("d{index:02}")}), false)
            .unwrap();
    }
    let before = c
        .find(&FindQuery {
            sort: vec![("_id".into(), 1)],
            ..Default::default()
        })
        .unwrap();
    let rows = store.compact_columnar("docs").unwrap();
    assert_eq!(rows, before.len());
    let after = c
        .find(&FindQuery {
            sort: vec![("_id".into(), 1)],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(after, before);
    assert_eq!(c.find_by_key("d00").unwrap().unwrap()["v"], 100);
    assert!(c.find_by_key("d20").unwrap().is_none());
    assert_eq!(
        c.lookup("v", &[json!(100)], None).unwrap()[0],
        Some(json!({"_id": "d00", "v": 100}))
    );
}

#[test]
fn columnar_verification_counts_documents_indexes_and_vectors() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let c = columnar(&store, "docs");
    for index in 0..12 {
        c.insert_one(json!({
            "_id": format!("d{index:02}"),
            "v": index,
            "vec": [index as f64, 1.0],
        }))
        .unwrap();
    }
    c.create_index("v", false).unwrap();
    c.create_vector_index("vec", 2, VectorMetric::Cosine)
        .unwrap();
    c.update(&json!({"_id": "d01"}), &json!({"$set": {"v": 100}}), false)
        .unwrap();
    c.delete(&json!({"_id": "d02"}), false).unwrap();
    store.seal_columnar("docs").unwrap();

    let rtxn = store.read_txn().unwrap();
    let report = c.verify_in(&rtxn).unwrap();
    assert_eq!(report.documents, 11);
    assert!(report.bytes > 0);
    assert_eq!(report.indexes.len(), 1);
    assert_eq!(report.indexes[0].entries, 11);
    assert_eq!(report.vector_indexes, vec!["vec".to_string()]);
    rtxn.commit().unwrap();
}

#[test]
fn columnar_storage_and_database_stats_include_buckets_and_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let c = columnar(&store, "docs");
    let docs: Vec<_> = (0..50)
        .map(|index| json!({"_id": format!("d{index:02}"), "v": index}))
        .collect();
    let mut wtxn = store.write_txn().unwrap();
    c.insert_many_txn(&mut wtxn, &docs).unwrap();
    wtxn.commit().unwrap();
    c.create_index("v", false).unwrap();
    assert_eq!(c.delete(&json!({"v": {"$lt": 5}}), true).unwrap(), 5);
    // The statistic must count visible rows in row-oriented staging buckets
    // without decoding every document.
    let rtxn = store.read_txn().unwrap();
    let stats = c.storage_stats(&rtxn).unwrap();
    assert_eq!(stats.records, 45);
    assert!(stats.data_bytes > 0);
    assert!(stats.index_bytes > 0);
    assert!(stats.id_bytes > 0);
    assert_eq!(stats.indexes, 1);
    let raw = nonodb_core::columnar::stats(&rtxn, store.env(), "docs").unwrap();
    assert_eq!(raw.rows, 45);
    assert_eq!(raw.deletes, 5);
    assert!(raw.open_bytes > 0);
    assert!(raw.id_bytes > 0);
    rtxn.commit().unwrap();
    store.seal_columnar("docs").unwrap();
    let rtxn = store.read_txn().unwrap();
    assert_eq!(c.storage_stats(&rtxn).unwrap().records, 45);
    let raw = nonodb_core::columnar::stats(&rtxn, store.env(), "docs").unwrap();
    assert_eq!(raw.sealed_bytes, raw.data_bytes);
    rtxn.commit().unwrap();

    let db = store.storage_stats().unwrap();
    let collection = db
        .collections
        .iter()
        .find(|item| item.collection == "docs")
        .unwrap();
    assert_eq!(collection.records, 45);
    assert!(collection.data_bytes > 0);
    assert!(collection.index_bytes > 0);
    assert!(collection.id_bytes > 0);
    assert!(collection.logical_bytes > 0);
    assert!(collection.physical_bytes > 0);
    assert_eq!(collection.physical_bytes, collection.total_bytes);
    // Logical bytes are the encoded bucket/id-map payload; physical bytes are
    // LMDB data/index/history/TTL allocation, so the two are distinct.
    assert_ne!(collection.logical_bytes, collection.physical_bytes);
}

#[test]
fn columnar_history_survives_seal_compaction_backup_and_replication() {
    let source_dir = tempfile::tempdir().unwrap();
    let backup_dir = tempfile::tempdir().unwrap();
    let source = Store::open(source_dir.path()).unwrap();
    columnar(&source, "docs");
    source.set_collection_history("docs", 10).unwrap();
    let c = source.collection("docs").unwrap();
    c.insert_one(json!({"_id": "a", "v": 1})).unwrap();
    c.update(&json!({"_id": "a"}), &json!({"$set": {"v": 2}}), false)
        .unwrap();
    assert_eq!(c.history("a", None, false).unwrap().len(), 2);
    source.seal_columnar("docs").unwrap();
    assert_eq!(c.history("a", None, false).unwrap().len(), 2);
    c.update(&json!({"_id": "a"}), &json!({"$set": {"v": 3}}), false)
        .unwrap();
    source.compact_columnar("docs").unwrap();
    let ops = |coll: &nonodb_core::Collection<'_>| -> Vec<String> {
        coll.history("a", None, false)
            .unwrap()
            .into_iter()
            .map(|entry| entry.op)
            .collect()
    };
    assert_eq!(ops(&c), vec!["update", "update", "insert"]);

    let backup_path = backup_dir.path().join("data.mdb");
    source
        .copy_to_file(&backup_path, nonodb_core::heed::CompactionOption::Enabled)
        .unwrap();
    let restored = Store::open(backup_dir.path()).unwrap();
    let r = restored.collection("docs").unwrap();
    assert_eq!(ops(&r), vec!["update", "update", "insert"]);

    let primary = source.collection("docs").unwrap();
    let replica_dir = tempfile::tempdir().unwrap();
    let replica_store = Store::open(replica_dir.path()).unwrap();
    columnar(&replica_store, "docs");
    replica_store.set_collection_history("docs", 10).unwrap();
    let replica = replica_store.collection("docs").unwrap();
    let initial = primary.find_by_key("a").unwrap().unwrap();
    let mut wtxn = replica_store.write_txn().unwrap();
    replica
        .apply_replication_change_txn(&mut wtxn, "insert", "a", Some(&initial), None)
        .unwrap();
    wtxn.commit().unwrap();
    let mut wtxn = replica_store.write_txn().unwrap();
    replica
        .apply_replication_change_txn(
            &mut wtxn,
            "update",
            "a",
            Some(&json!({"_id": "a", "v": 4})),
            None,
        )
        .unwrap();
    wtxn.commit().unwrap();
    assert_eq!(ops(&replica), vec!["update", "insert"]);
    assert_eq!(replica.find_by_key("a").unwrap().unwrap()["v"], 4);
}

#[test]
fn sealed_bucket_cache_is_scoped_per_collection() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let alpha = columnar(&store, "alpha");
    let beta = columnar(&store, "beta");
    for index in 0..40 {
        alpha
            .insert_one(json!({
                "_id": format!("a{index:04}"),
                "v": index,
                "source": "alpha",
            }))
            .unwrap();
        beta.insert_one(json!({
            "_id": format!("b{index:04}"),
            "v": index,
            "source": "beta",
        }))
        .unwrap();
    }
    store.seal_columnar("alpha").unwrap();
    store.seal_columnar("beta").unwrap();

    // Both collections start their sealed bucket ids at 1. Reading across them
    // must not reuse a decoded bucket from the other collection.
    for index in 0..40 {
        let a = alpha.find_by_key(&format!("a{index:04}")).unwrap().unwrap();
        assert_eq!(a["source"], "alpha");
        assert_eq!(a["v"], index);
        let b = beta.find_by_key(&format!("b{index:04}")).unwrap().unwrap();
        assert_eq!(b["source"], "beta");
        assert_eq!(b["v"], index);
    }

    assert_eq!(
        alpha
            .update(&json!({"_id": "a0007"}), &json!({"$set": {"v": 70}}), false)
            .unwrap(),
        1
    );
    assert_eq!(
        beta.find_by_key("b0007").unwrap().unwrap()["v"],
        7,
        "updating alpha must not change beta"
    );
    assert_eq!(alpha.find_by_key("a0007").unwrap().unwrap()["v"], 70);
}

#[test]
fn columnar_natural_limit_decodes_partial_blocks_without_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let coll = columnar(&store, "docs");
    let docs: Vec<_> = (0..300)
        .map(|i| json!({"_id": format!("n{i:05}"), "a": i, "b": format!("text-{i}"), "c": {"nested": i % 5}}))
        .collect();
    let mut wtxn = store.write_txn().unwrap();
    coll.insert_many_txn(&mut wtxn, &docs).unwrap();
    wtxn.commit().unwrap();
    store.seal_columnar("docs").unwrap();
    for limit in [1, 7, 32, 33, 100, 299, 300] {
        let out = coll
            .find(&FindQuery {
                limit: Some(limit),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(out.len(), limit, "limit {limit}");
        assert_eq!(out, docs[..limit], "limit {limit}");
    }
}

#[test]
fn segment_exact_delete_and_deep_nested_mutation_work_after_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let c = store
        .create_columnar_collection("docs", &nonodb_core::columnar::Settings::default())
        .unwrap();
    c.create_index("status", false).unwrap();
    for index in 0..200 {
        c.insert_one(json!({
            "_id": format!("base-{index:08}"),
            "status": "paid",
            "meta": {
                "geo": {"city": "Warsaw", "country": "PL"},
                "attrs": {"tier": index % 3, "active": true},
            },
            "body": "x".repeat(1024),
        }))
        .unwrap();
    }
    store.seal_columnar("docs").unwrap();
    store.compact_columnar("docs").unwrap();

    let id = "base-00000050";
    assert_eq!(
        c.update(
            &json!({"_id": id}),
            &json!({"$set": {"meta.attrs.deep.tier": 9}}),
            false,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        c.find_by_key(id).unwrap().unwrap()["meta"]["attrs"]["deep"]["tier"],
        9
    );
    assert_eq!(
        c.update(
            &json!({"_id": id}),
            &json!({"$unset": {"meta.attrs.deep.tier": ""}}),
            false,
        )
        .unwrap(),
        1
    );
    assert!(c.find_by_key(id).unwrap().unwrap()["meta"]["attrs"]["deep"]
        .get("tier")
        .is_none());

    for index in 150..200 {
        let id = format!("base-{index:08}");
        assert_eq!(
            c.delete(&json!({"_id": id}), false).unwrap(),
            1,
            "delete {id}"
        );
    }
    assert_eq!(c.count(&json!({})).unwrap(), 150);
}

#[test]
fn segment_store_backup_copies_segment_sidecars_and_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let backup = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let c = store
        .create_columnar_collection("docs", &nonodb_core::columnar::Settings::default())
        .unwrap();
    for index in 0..40 {
        c.insert_one(json!({
            "_id": format!("d{index:02}"),
            "v": index,
            "body": "x".repeat(512),
        }))
        .unwrap();
    }
    store.seal_columnar("docs").unwrap();
    store.compact_columnar("docs").unwrap();
    assert!(dir.path().join("seg").is_dir());
    store
        .copy_to_dir(backup.path(), nonodb_core::heed::CompactionOption::Enabled)
        .unwrap();
    drop(store);

    let restored = Store::open(backup.path()).unwrap();
    let r = restored.collection("docs").unwrap();
    assert_eq!(r.count(&json!({})).unwrap(), 40);
    assert_eq!(r.find_by_key("d39").unwrap().unwrap()["v"], 39);
}

#[test]
fn columnar_database_stats_report_raw_sidecars() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let c = columnar(&store, "docs");
    c.insert_one(json!({"_id": "small", "v": 1})).unwrap();
    c.insert_one(json!({"_id": "big", "payload": "x".repeat(40 * 1024)}))
        .unwrap();
    let rtxn = store.read_txn().unwrap();
    let collected = c.storage_stats(&rtxn).unwrap();
    assert_eq!(collected.records, 2);
    assert_eq!(collected.raw_rows, 1);
    assert!(collected.raw_bytes > 40_000);
    let raw = nonodb_core::columnar::stats(&rtxn, store.env(), "docs").unwrap();
    assert_eq!(raw.raw_rows, 1);
    assert_eq!(raw.raw_bytes, collected.raw_bytes);
    rtxn.commit().unwrap();

    let db = store.storage_stats().unwrap();
    let collection = db
        .collections
        .iter()
        .find(|item| item.collection == "docs")
        .unwrap();
    assert_eq!(collection.records, 2);
    assert_eq!(collection.raw_rows, 1);
    assert_eq!(collection.raw_bytes, collected.raw_bytes);
}
