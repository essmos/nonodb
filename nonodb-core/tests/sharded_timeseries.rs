//! Native time-series shards: creation, `hash(metaField)` routing, per-shard
//! bucket ingest, and native bucket retention.
//!
//! Scope (T20 first slice): a sharded collection created with `profile:
//! timeseries` materialises a native time-series collection on **every** shard.
//! The logical shard key is `hash(metaField)` so a `(series, window)` bucket is
//! never split. Unsupported `_id`-addressed writes stay fail-closed.

use std::collections::HashSet;

use nonodb_core::shard::{ShardKey, ShardOptions, ShardedCollection};
use nonodb_core::timeseries::Settings as TimeSeriesSettings;
use serde_json::{json, Value};

fn ts_settings() -> TimeSeriesSettings {
    let mut settings = TimeSeriesSettings::new("ts");
    settings.meta_field = Some("device".into());
    settings.bucket_max_docs = 4;
    settings
}

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 64 * 1024 * 1024,
        settings: Default::default(),
        key: ShardKey::Hash,
        timeseries: Some(ts_settings()),
        encryption: None,
    }
}

fn row(device: &str, ts: i64, value: i64) -> Value {
    json!({"ts": ts, "device": device, "v": value})
}

#[test]
fn every_shard_is_a_native_timeseries_collection_and_series_stay_together() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "metrics", options(3)).unwrap();

    assert_eq!(docs.catalog().profile, "timeseries");
    assert_eq!(
        docs.catalog()
            .timeseries
            .as_ref()
            .and_then(|s| s.meta_field.as_deref()),
        Some("device")
    );
    for shard in 0..docs.shard_count() {
        let collection = docs.collection(shard).unwrap();
        assert!(
            collection.profile().is_timeseries(),
            "shard {shard} is not a native time-series collection"
        );
        let stats = collection.timeseries_stats().unwrap();
        assert!(stats.is_some(), "shard {shard} has no bucket storage");
    }

    let base = 1_700_000_000_000i64;
    let mut ids = HashSet::new();
    let mut per_device: Vec<(String, usize, Vec<Value>)> = Vec::new();
    for (device_index, device) in ["sensor-a", "sensor-b", "sensor-c"].iter().enumerate() {
        let mut rows = Vec::new();
        for sample in 0..6i64 {
            let doc = row(
                device,
                base + sample * 1_000,
                device_index as i64 * 10 + sample,
            );
            rows.push(doc.clone());
            ids.insert(docs.insert_one(doc).unwrap());
        }
        let shard = docs.shard_for_document(rows.first().unwrap()).unwrap();
        for doc in &rows {
            assert_eq!(
                docs.shard_for_document(doc).unwrap(),
                shard,
                "series {device} was split across shards"
            );
        }
        per_device.push((device.to_string(), shard, rows));
    }
    assert_eq!(
        ids.len(),
        18,
        "synthetic `_id`s must be unique across shards"
    );
    assert_eq!(docs.count(&json!({})).unwrap(), 18);

    let stats = docs.stats().unwrap();
    assert_eq!(stats.rows, 18);
    assert!(
        stats.buckets >= 3,
        "expected at least one bucket per series"
    );

    // Every series is readable through the logical collection.
    for (device, shard, rows) in &per_device {
        let found = docs
            .find(&nonodb_core::FindQuery {
                filter: json!({"device": device}),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(found.len(), rows.len(), "series {device} is incomplete");
        let per_shard = docs.count_by_shard(&json!({"device": device})).unwrap();
        assert_eq!(per_shard[*shard], rows.len());
        assert_eq!(per_shard.iter().sum::<usize>(), rows.len());
    }

    // `_id` reads were synthetic and are not routed to one shard; the scatter
    // lookup must still find the row.
    let first_id = ids.iter().next().unwrap();
    let found = docs
        .find(&nonodb_core::FindQuery {
            filter: json!({"_id": first_id}),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0]["_id"], json!(first_id));
}

#[test]
fn retention_uses_native_bucket_path_with_one_cutoff_and_is_idempotent() {
    let root = tempfile::tempdir().unwrap();
    let mut opts = options(3);
    // Two rows per sealed bucket: the first two samples seal, the last one
    // stays as an open row. Retention must drop the sealed bucket by key and
    // leave the open row untouched.
    opts.timeseries.as_mut().unwrap().bucket_max_docs = 2;
    let docs = ShardedCollection::create(root.path(), "metrics", opts).unwrap();
    let base = 1_700_000_000_000i64;
    for device in ["a", "b", "c"] {
        for (index, offset) in [0i64, 1_000, 10_000].iter().enumerate() {
            docs.insert_one(row(device, base + offset, index as i64))
                .unwrap();
        }
    }
    assert_eq!(docs.count(&json!({})).unwrap(), 9);

    // Every row at or after `base + 5_000` survives on every shard.
    let report = docs.retain_timeseries(base + 5_000).unwrap();
    assert_eq!(report.remaining_rows, 3);
    assert_eq!(report.dropped_rows, 0);
    assert_eq!(docs.count(&json!({})).unwrap(), 3);
    assert_eq!(
        docs.count(&json!({"ts": {"$lt": base + 5_000}})).unwrap(),
        0
    );

    // A second pass with the same cutoff is a no-op and does not double count.
    let again = docs.retain_timeseries(base + 5_000).unwrap();
    assert_eq!(again.dropped_rows, 0);
    assert_eq!(again.remaining_rows, 3);

    // The native per-shard bucket path was used, not a generic columnar delete:
    // one sealed bucket per series is dropped whole.
    assert_eq!(report.dropped_buckets, 3);
    assert_eq!(report.tombstoned_buckets, 0);
    assert_eq!(report.dropped_rows, 0);
}

#[test]
fn sharded_timeseries_rejects_missing_meta_and_id_addressed_writes() {
    let root = tempfile::tempdir().unwrap();
    let mut no_meta = ShardOptions {
        shards: 2,
        map_size: 32 * 1024 * 1024,
        settings: Default::default(),
        key: ShardKey::Hash,
        timeseries: Some(TimeSeriesSettings::new("ts")),
        encryption: None,
    };
    let error = ShardedCollection::create(root.path(), "no-meta", no_meta.clone())
        .unwrap_err()
        .to_string();
    assert!(error.contains("metaField"), "unexpected error: {error}");

    no_meta.timeseries.as_mut().unwrap().meta_field = Some("device".into());
    let mut docs = ShardedCollection::create(root.path(), "metrics", no_meta).unwrap();
    let id = docs.insert_one(row("a", 1_700_000_000_000, 1)).unwrap();

    let update = docs
        .update(&json!({"_id": id}), &json!({"$set": {"v": 2}}), false)
        .unwrap_err()
        .to_string();
    assert!(update.contains("timeseries_id_not_routable"), "{update}");
    let delete = docs
        .delete(&json!({"_id": id}), false)
        .unwrap_err()
        .to_string();
    assert!(delete.contains("timeseries_id_not_routable"), "{delete}");

    // A filter update is still served per shard and reports the real count.
    let changed = docs
        .update(&json!({"device": "a"}), &json!({"$set": {"v": 9}}), true)
        .unwrap();
    assert_eq!(changed, 1);
    assert_eq!(docs.count(&json!({"v": 9})).unwrap(), 1);

    // Changing the series key after rows exist would move every bucket.
    let mut moved = ts_settings();
    moved.meta_field = Some("site".into());
    assert!(docs.set_timeseries_settings(&moved).is_err());
}

#[test]
fn timeseries_rejects_non_string_object_id_ids_explicitly() {
    use nonodb_core::Store;

    let oid = json!({"$oid": "64b64c0000000000000000cc"});
    // Standard single-store time-series collection.
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let c = store
        .create_timeseries_collection("metrics", &ts_settings())
        .unwrap();
    let doc = json!({"_id": oid.clone(), "ts": 1_700_000_000_000i64, "device": "a", "v": 1});
    let error = c.insert_one(doc.clone()).unwrap_err().to_string();
    assert!(
        error.contains("time-series `_id` must be a string"),
        "unexpected error: {error}"
    );
    let error = c
        .insert_many_txn(&mut store.write_txn().unwrap(), std::slice::from_ref(&doc))
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("time-series `_id` must be a string"),
        "unexpected error: {error}"
    );
    // String ids stay supported.
    let id = c
        .insert_one(json!({"_id": "row-1", "ts": 1_700_000_000_000i64, "device": "a", "v": 1}))
        .unwrap();
    assert_eq!(id, "row-1");

    // Sharded native time-series collection rejects the same shape.
    let shard_root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(shard_root.path(), "metrics", options(2)).unwrap();
    let error = docs.insert_one(doc).unwrap_err().to_string();
    assert!(
        error.contains("time-series `_id` must be a string"),
        "unexpected error: {error}"
    );
    assert_eq!(docs.count(&json!({})).unwrap(), 0);
}

#[test]
fn timeseries_update_rejects_id_changes_and_reserved_string_prefix() {
    use nonodb_core::Store;

    let oid = json!({"$oid": "64b64c0000000000000000cc"});
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let c = store
        .create_timeseries_collection("metrics", &ts_settings())
        .unwrap();

    // A user string starting with the reserved ObjectId key prefix would be
    // decoded as an ObjectId later, so it is rejected as an invalid id.
    let reserved = format!(
        "{}000000000000000000000001",
        nonodb_core::id::OBJECT_ID_KEY_PREFIX
    );
    let error = c
        .insert_one(json!({
            "_id": reserved,
            "ts": 1_700_000_000_000i64,
            "device": "a",
            "v": 1
        }))
        .unwrap_err();
    assert!(
        matches!(error, nonodb_core::Error::InvalidId),
        "unexpected error: {error}"
    );

    let id = c
        .insert_one(json!({"_id": "row-1", "ts": 1_700_000_000_000i64, "device": "a", "v": 1}))
        .unwrap();
    assert_eq!(id, "row-1");

    let error = c
        .update(
            &json!({"_id": "row-1"}),
            &json!({"$set": {"_id": oid}}),
            false,
        )
        .unwrap_err()
        .to_string();
    assert!(error.contains("update cannot change `_id`"), "{error}");
    let error = c
        .update(
            &json!({"_id": "row-1"}),
            &json!({"$set": {"_id": "row-2"}}),
            false,
        )
        .unwrap_err()
        .to_string();
    assert!(error.contains("update cannot change `_id`"), "{error}");
    assert_eq!(c.count(&json!({"_id": "row-1"})).unwrap(), 1);
    assert_eq!(c.count(&json!({"_id": "row-2"})).unwrap(), 0);

    // Ordinary updates to other fields still work.
    c.update(&json!({"_id": "row-1"}), &json!({"$set": {"v": 2}}), false)
        .unwrap();
    assert_eq!(c.count(&json!({"_id": "row-1", "v": 2})).unwrap(), 1);

    // Sharded native time-series update by a non-_id filter goes through the
    // shard writer and rejects `_id` changes there too.
    let shard_root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(shard_root.path(), "metrics", options(1)).unwrap();
    let synthetic = docs
        .insert_one(json!({"ts": 1_700_000_000_000i64, "device": "a", "v": 1}))
        .unwrap();
    for bad_id in [oid, json!("other-string")] {
        let error = docs
            .update(
                &json!({"device": "a"}),
                &json!({"$set": {"_id": bad_id}}),
                true,
            )
            .unwrap_err()
            .to_string();
        assert!(error.contains("update cannot change `_id`"), "{error}");
    }
    assert_eq!(docs.count(&json!({})).unwrap(), 1);
    assert_eq!(docs.count(&json!({"_id": synthetic})).unwrap(), 1);
}

#[test]
fn timeseries_update_rejects_id_change_in_sealed_bucket() {
    use nonodb_core::Store;

    let oid = json!({"$oid": "64b64c0000000000000000dd"});
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let c = store
        .create_timeseries_collection("metrics", &ts_settings())
        .unwrap();
    let base = 1_700_000_000_000i64;
    // Five rows for one series in one window with `bucket_max_docs = 4`:
    // the fifth insert seals the first four into a columnar bucket.
    for index in 1..=5 {
        c.insert_one(json!({
            "_id": format!("sealed-{index}"),
            "ts": base,
            "device": "a",
            "v": index,
        }))
        .unwrap();
    }
    let stats = c.timeseries_stats().unwrap().unwrap();
    assert!(
        stats.sealed_buckets >= 1,
        "expected a sealed bucket, got {stats:?}"
    );

    for bad_id in [oid, json!("other-string")] {
        let error = c
            .update(
                &json!({"_id": "sealed-1"}),
                &json!({"$set": {"_id": bad_id}}),
                false,
            )
            .unwrap_err()
            .to_string();
        assert!(error.contains("update cannot change `_id`"), "{error}");
    }
    assert_eq!(c.count(&json!({"_id": "sealed-1"})).unwrap(), 1);
    assert_eq!(c.count(&json!({"_id": "other-string"})).unwrap(), 0);

    // Ordinary updates to other fields on a sealed row still work.
    c.update(
        &json!({"_id": "sealed-1"}),
        &json!({"$set": {"v": 99}}),
        false,
    )
    .unwrap();
    assert_eq!(c.count(&json!({"_id": "sealed-1", "v": 99})).unwrap(), 1);
    assert_eq!(c.count(&json!({})).unwrap(), 5);
}

#[test]
fn timeseries_replicated_paths_reject_object_id_and_reserved_prefix_ids() {
    use nonodb_core::timeseries;
    use nonodb_core::Store;

    let oid = json!({"$oid": "64b64c0000000000000000cc"});
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let settings = ts_settings();
    store
        .create_timeseries_collection("metrics", &settings)
        .unwrap();
    let doc = json!({"_id": oid, "ts": 1_700_000_000_000i64, "device": "a", "v": 1});
    let mut wtxn = store.write_txn().unwrap();
    let error =
        timeseries::insert_replicated(&mut wtxn, store.env(), "metrics", &settings, "row-1", &doc)
            .unwrap_err()
            .to_string();
    assert!(
        error.contains("time-series `_id` must be a string"),
        "unexpected error: {error}"
    );
    let error =
        timeseries::replace_by_id(&mut wtxn, store.env(), "metrics", &settings, "row-1", &doc)
            .unwrap_err()
            .to_string();
    assert!(
        error.contains("time-series `_id` must be a string"),
        "unexpected error: {error}"
    );

    let reserved = format!(
        "{}000000000000000000000001",
        nonodb_core::id::OBJECT_ID_KEY_PREFIX
    );
    let reserved_doc = json!({
        "_id": reserved,
        "ts": 1_700_000_000_000i64,
        "device": "a",
        "v": 1
    });
    let error = timeseries::insert_replicated(
        &mut wtxn,
        store.env(),
        "metrics",
        &settings,
        "row-2",
        &reserved_doc,
    )
    .unwrap_err();
    assert!(
        matches!(error, nonodb_core::Error::InvalidId),
        "unexpected error: {error}"
    );
    let error = timeseries::replace_by_id(
        &mut wtxn,
        store.env(),
        "metrics",
        &settings,
        "row-2",
        &reserved_doc,
    )
    .unwrap_err();
    assert!(
        matches!(error, nonodb_core::Error::InvalidId),
        "unexpected error: {error}"
    );
    wtxn.commit().unwrap();
}
