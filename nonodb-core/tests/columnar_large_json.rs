//! Large nested/array/text document parity, backup/restore and replication.

use nonodb_core::{Collection, CollectionProfile, FindQuery, Store, MAX_DOCUMENT_BYTES};
use serde_json::{json, Value};

fn columnar<'a>(store: &'a Store, name: &'a str) -> Collection<'a> {
    store
        .create_columnar_collection(
            name,
            &nonodb_core::columnar::Settings {
                // Backup/restore in this drill copies only the LMDB file; the
                // segment directory is outside the untouched backup scope.
                storage: nonodb_core::columnar::Storage::Legacy,
                ..Default::default()
            },
        )
        .unwrap()
}

fn standard<'a>(store: &'a Store, name: &'a str) -> Collection<'a> {
    store
        .create_collection(name, CollectionProfile::Standard)
        .unwrap()
}

fn pseudo_text(seed: u64, bytes: usize) -> String {
    let mut state = seed | 1;
    let mut text = String::with_capacity(bytes + 16);
    while text.len() < bytes {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let byte = b'!' + ((state >> 33) % 90) as u8;
        text.push(byte as char);
    }
    text
}

fn make_doc(id: &str, text_bytes: usize, drift: usize) -> Value {
    let mut dynamic = serde_json::Map::new();
    dynamic.insert(format!("field_{drift}_a"), json!(drift));
    dynamic.insert(format!("field_{drift}_b"), json!(format!("value-{drift}")));
    dynamic.insert(
        format!("field_{drift}_nested"),
        json!({"flag": drift.is_multiple_of(2), "values": [drift, drift + 1, drift + 2]}),
    );
    let events: Vec<Value> = (0..24usize)
        .map(|index| {
            json!({
                "kind": if index.is_multiple_of(3) { "purchase" } else { "view" },
                "amount": (index * 7 + drift) % 100,
                "attrs": {"source": format!("src-{drift}"), "nested": [index, index + 1]},
            })
        })
        .collect();
    let tags: Vec<Value> = (0..40)
        .map(|index| json!(format!("tag-{drift}-{}", index % 13)))
        .collect();
    let payload: Vec<Value> = (0..512)
        .map(|index| json!(((index * 17 + drift) % 1_000) as i64))
        .collect();
    json!({
        "_id": id,
        "slug": id,
        "tenant_id": "tenant-01",
        "meta": {
            "region": "eu-west",
            "geo": {"country": "PL", "city": "Warsaw", "point": {"lat": 52.2, "lon": 21.0}},
            "attrs": {"tier": drift % 3, "active": drift.is_multiple_of(2)},
            "dynamic": dynamic,
        },
        "tags": tags,
        "events": events,
        "payload": payload,
        "body": pseudo_text(drift as u64 + 11, text_bytes),
        "tail": {"empty_object": {}, "empty_array": [], "null_value": null},
    })
}

fn find(coll: &Collection<'_>, filter: Value, projection: Option<Value>) -> Vec<Value> {
    coll.find(&FindQuery {
        filter,
        projection,
        sort: vec![("_id".into(), 1)],
        skip: 0,
        limit: None,
        comment: None,
        max_time_ms: None,
        hint: None,
    })
    .unwrap()
}

#[test]
fn large_nested_array_and_text_documents_match_standard_and_restore() {
    let std_dir = tempfile::tempdir().unwrap();
    let col_dir = tempfile::tempdir().unwrap();
    let backup_dir = tempfile::tempdir().unwrap();
    let std_store = Store::open(std_dir.path()).unwrap();
    let col_store = Store::open(col_dir.path()).unwrap();
    let std_coll = standard(&std_store, "docs");
    let col_coll = columnar(&col_store, "docs");

    let docs = vec![
        make_doc("large-0", 64 * 1024, 0),
        make_doc("large-1", 256 * 1024, 1),
        make_doc("large-2", 700 * 1024, 2),
        make_doc("large-3", 16 * 1024, 3),
    ];
    for doc in &docs {
        std_coll.insert_one(doc.clone()).unwrap();
        col_coll.insert_one(doc.clone()).unwrap();
    }

    assert_eq!(
        find(&std_coll, json!({}), None),
        find(&col_coll, json!({}), None)
    );

    let nested_filter = json!({
        "meta.geo.country": "PL",
        "meta.attrs.active": true,
        "events": {"$elemMatch": {"kind": "purchase", "amount": {"$gte": 20}}},
    });
    assert_eq!(
        find(&std_coll, nested_filter.clone(), None),
        find(&col_coll, nested_filter, None)
    );

    let projection = Some(json!({
        "_id": 1,
        "meta.geo": 1,
        "tags": 1,
        "events": {"$slice": 2},
        "tail": 1,
    }));
    assert_eq!(
        find(&std_coll, json!({}), projection.clone()),
        find(&col_coll, json!({}), projection)
    );

    let pipeline = vec![
        json!({"$match": {"tenant_id": "tenant-01"}}),
        json!({"$unwind": "$events"}),
        json!({"$group": {"_id": "$events.kind", "n": {"$sum": 1}}}),
        json!({"$sort": {"_id": 1}}),
    ];
    assert_eq!(
        std_coll.aggregate(&pipeline).unwrap(),
        col_coll.aggregate(&pipeline).unwrap()
    );

    let oversized = json!({"_id": "too-big", "blob": "x".repeat(MAX_DOCUMENT_BYTES + 1)});
    let std_error = std_coll.insert_one(oversized.clone()).unwrap_err();
    let col_error = col_coll.insert_one(oversized).unwrap_err();
    assert_eq!(std_error.to_string(), col_error.to_string());
    assert!(col_error.to_string().contains("too large") || col_error.to_string().contains("large"));

    col_store.seal_columnar("docs").unwrap();
    col_store.compact_columnar("docs").unwrap();
    let before_backup = find(&col_coll, json!({}), None);
    let backup_path = backup_dir.path().join("data.mdb");
    col_store
        .copy_to_file(&backup_path, nonodb_core::heed::CompactionOption::Enabled)
        .unwrap();
    drop(col_coll);
    drop(col_store);

    let restored_store = Store::open(backup_dir.path()).unwrap();
    let restored = restored_store.collection("docs").unwrap();
    assert_eq!(find(&restored, json!({}), None), before_backup);
    assert_eq!(
        find(
            &restored,
            json!({"meta.geo.city": "Warsaw"}),
            Some(json!({"_id": 1, "meta.geo.city": 1, "body": 1}))
        )
        .len(),
        4
    );
}

#[test]
fn large_nested_documents_replicate_with_indexes() {
    let primary_dir = tempfile::tempdir().unwrap();
    let replica_dir = tempfile::tempdir().unwrap();
    let primary_store = Store::open(primary_dir.path()).unwrap();
    let replica_store = Store::open(replica_dir.path()).unwrap();
    let primary = columnar(&primary_store, "docs");
    let replica = columnar(&replica_store, "docs");
    replica.create_index("meta.geo.country", false).unwrap();
    replica.create_index("slug", true).unwrap();

    let id = primary
        .insert_one(make_doc("replicated-large", 300 * 1024, 7))
        .unwrap();
    let after = primary.find_by_key(&id).unwrap().unwrap();
    let mut wtxn = replica_store.write_txn().unwrap();
    replica
        .apply_replication_change_txn(&mut wtxn, "insert", &id, Some(&after), None)
        .unwrap();
    wtxn.commit().unwrap();
    assert_eq!(replica.find_by_key(&id).unwrap(), Some(after.clone()));
    assert_eq!(
        replica
            .lookup("slug", &[json!("replicated-large")], None)
            .unwrap(),
        vec![Some(after.clone())]
    );

    let updated = make_doc("replicated-large", 128 * 1024, 8);
    let mut wtxn = replica_store.write_txn().unwrap();
    replica
        .apply_replication_change_txn(&mut wtxn, "update", &id, Some(&updated), None)
        .unwrap();
    wtxn.commit().unwrap();
    assert_eq!(replica.find_by_key(&id).unwrap(), Some(updated.clone()));
    assert_eq!(
        replica
            .lookup("slug", &[json!("replicated-large")], None)
            .unwrap(),
        vec![Some(updated)]
    );
}

#[test]
fn large_documents_survive_full_compaction_after_delete() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let coll = columnar(&store, "docs");
    for index in 0..3 {
        coll.insert_one(make_doc(&format!("compact-{index}"), 400 * 1024, index))
            .unwrap();
    }
    coll.delete(&json!({"_id": "compact-1"}), false).unwrap();
    coll.update(
        &json!({"_id": "compact-0"}),
        &json!({"$set": {"body": pseudo_text(99, 500 * 1024), "n": 42}}),
        false,
    )
    .unwrap();

    store.compact_columnar("docs").unwrap();
    assert_eq!(coll.count(&json!({})).unwrap(), 2);
    assert_eq!(coll.find_by_key("compact-0").unwrap().unwrap()["n"], 42);
    assert_eq!(
        coll.find_by_key("compact-0").unwrap().unwrap()["body"]
            .as_str()
            .unwrap()
            .len(),
        500 * 1024
    );
    assert_eq!(
        coll.find_by_key("compact-2").unwrap().unwrap()["slug"],
        "compact-2"
    );
    assert!(coll.find_by_key("compact-1").unwrap().is_none());
}

#[test]
fn large_documents_support_ttl_and_history() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    columnar(&store, "docs");
    store.set_collection_history("docs", 5).unwrap();
    store
        .set_collection_ttl_after("docs", "expireAt", 60, Some(false))
        .unwrap();
    let coll = store.collection("docs").unwrap();
    let now = nonodb_core::ttl::now_ms();
    let date = |ms: u64| json!({"$date": {"$numberLong": ms.to_string()}});
    let mut expired = make_doc("ttl-large", 300 * 1024, 1);
    expired["expireAt"] = date(now.saturating_sub(120_000));
    coll.insert_one(expired).unwrap();
    let mut live = make_doc("ttl-live", 300 * 1024, 2);
    live["expireAt"] = date(now + 120_000);
    coll.insert_one(live).unwrap();

    coll.update(
        &json!({"_id": "ttl-live"}),
        &json!({"$set": {"n": 9}}),
        false,
    )
    .unwrap();
    assert!(coll.history("ttl-live", None, false).unwrap().len() >= 2);
    assert!(coll.find_by_key("ttl-large").unwrap().is_some());

    let due = store.ttl_due(now, 10).unwrap();
    let entry = due.iter().find(|entry| entry.id == "ttl-large").unwrap();
    let mut wtxn = store.write_txn().unwrap();
    assert!(coll
        .expire_txn(&mut wtxn, &entry.id, entry.expire_at)
        .unwrap());
    wtxn.commit().unwrap();
    assert!(coll.find_by_key("ttl-large").unwrap().is_none());
    assert_eq!(coll.find_by_key("ttl-live").unwrap().unwrap()["n"], 9);
}

#[test]
fn large_batch_insert_matches_standard_before_and_after_seal() {
    let sd = tempfile::tempdir().unwrap();
    let cd = tempfile::tempdir().unwrap();
    let ss = Store::open(sd.path()).unwrap();
    let cs = Store::open(cd.path()).unwrap();
    let sc = standard(&ss, "docs");
    let cc = columnar(&cs, "docs");
    let docs = vec![
        make_doc("batch-large-0", 64 * 1024, 0),
        make_doc("batch-large-1", 256 * 1024, 1),
        make_doc("batch-large-2", 700 * 1024, 2),
        make_doc("batch-small", 16 * 1024, 3),
    ];

    let mut sw = ss.write_txn().unwrap();
    let ids_s = sc.insert_many_txn(&mut sw, &docs).unwrap();
    sw.commit().unwrap();
    let mut cw = cs.write_txn().unwrap();
    let ids_c = cc.insert_many_txn(&mut cw, &docs).unwrap();
    cw.commit().unwrap();
    assert_eq!(ids_s, ids_c);
    assert_eq!(find(&sc, json!({}), None), find(&cc, json!({}), None));
    assert_eq!(sc.count(&json!({})).unwrap(), cc.count(&json!({})).unwrap());

    cs.seal_columnar("docs").unwrap();
    assert_eq!(find(&sc, json!({}), None), find(&cc, json!({}), None));
    assert_eq!(sc.count(&json!({})).unwrap(), cc.count(&json!({})).unwrap());
}

#[test]
fn projected_large_deletes_update_indexes_and_overlays() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let coll = columnar(&store, "docs");
    coll.create_index("status", true).unwrap();
    for index in 0..2 {
        let mut doc = make_doc(&format!("delete-{index}"), 128 * 1024, index);
        doc["status"] = json!(format!("active-{index}"));
        coll.insert_one(doc).unwrap();
    }
    store.seal_columnar("docs").unwrap();
    store.compact_columnar("docs").unwrap();

    assert_eq!(
        coll.update(
            &json!({"_id": "delete-0"}),
            &json!({"$set": {"note": "updated"}}),
            false,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        coll.find_by_key("delete-0").unwrap().unwrap()["note"],
        "updated"
    );
    assert!(coll.lookup("status", &[json!("active-0")], None).unwrap()[0].is_some());

    assert_eq!(coll.delete(&json!({"_id": "delete-0"}), false).unwrap(), 1);
    assert!(coll.find_by_key("delete-0").unwrap().is_none());
    assert!(coll.lookup("status", &[json!("active-0")], None).unwrap()[0].is_none());
    assert!(coll.lookup("status", &[json!("active-1")], None).unwrap()[0].is_some());

    assert_eq!(coll.delete(&json!({"_id": "delete-1"}), false).unwrap(), 1);
    assert!(coll.lookup("status", &[json!("active-1")], None).unwrap()[0].is_none());
    store.compact_columnar("docs").unwrap();
    assert_eq!(coll.count(&json!({})).unwrap(), 0);
}

#[test]
fn large_documents_with_raw_layout_disabled_roundtrip_and_compact() {
    let dir = tempfile::tempdir().unwrap();
    let backup_dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = nonodb_core::columnar::Settings {
        storage: nonodb_core::columnar::Storage::Legacy,
        raw_row_threshold_bytes: 0,
        ..Default::default()
    };
    let coll = store.create_columnar_collection("docs", &settings).unwrap();
    let docs = vec![
        make_doc("zero-0", 64 * 1024, 0),
        make_doc("zero-1", 256 * 1024, 1),
        make_doc("zero-2", 700 * 1024, 2),
        make_doc("zero-3", 16 * 1024, 3),
    ];
    for doc in &docs {
        coll.insert_one(doc.clone()).unwrap();
    }
    let batch_docs = vec![
        make_doc("zero-batch-0", 300 * 1024, 4),
        make_doc("zero-batch-1", 128 * 1024, 5),
    ];
    let mut wtxn = store.write_txn().unwrap();
    coll.insert_many_txn(&mut wtxn, &batch_docs).unwrap();
    wtxn.commit().unwrap();
    let stats = store.columnar_stats("docs").unwrap().unwrap();
    assert_eq!(stats.rows, 6);
    assert_eq!(stats.raw_rows, 0);
    assert_eq!(stats.raw_bytes, 0);
    assert_eq!(find(&coll, json!({}), None).len(), 6);
    assert_eq!(
        coll.find_by_key("zero-2").unwrap().unwrap()["body"],
        docs[2]["body"]
    );
    let pipeline = vec![
        json!({"$match": {"tenant_id": "tenant-01"}}),
        json!({"$unwind": "$events"}),
        json!({"$group": {"_id": "$events.kind", "n": {"$sum": 1}}}),
        json!({"$sort": {"_id": 1}}),
    ];
    let groups = coll.aggregate(&pipeline).unwrap();
    assert_eq!(groups.len(), 2);

    store.seal_columnar("docs").unwrap();
    store.compact_columnar("docs").unwrap();
    let compacted = store.columnar_stats("docs").unwrap().unwrap();
    assert_eq!(compacted.rows, 6);
    assert_eq!(compacted.raw_rows, 0);
    assert_eq!(compacted.raw_bytes, 0);
    assert_eq!(
        coll.find_by_key("zero-batch-0").unwrap().unwrap()["body"],
        batch_docs[0]["body"]
    );
    let before_backup = find(&coll, json!({}), None);
    let backup_path = backup_dir.path().join("data.mdb");
    store
        .copy_to_file(&backup_path, nonodb_core::heed::CompactionOption::Enabled)
        .unwrap();
    drop(coll);
    drop(store);
    let restored = Store::open(backup_dir.path()).unwrap();
    let coll = restored.collection("docs").unwrap();
    assert_eq!(find(&coll, json!({}), None), before_backup);
    assert_eq!(
        coll.find_by_key("zero-batch-1").unwrap().unwrap()["body"],
        batch_docs[1]["body"]
    );
}
