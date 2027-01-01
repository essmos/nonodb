//! Sharded TTL sweeps, time-series retention, sealing and compaction.
//!
//! These tests exercise the per-shard maintenance contract: one LMDB
//! environment per shard, idempotent deletion, typed partial failures, and
//! sidecar/index/catalog preservation across seal and compact.
#![cfg(debug_assertions)]

use std::sync::{Mutex, MutexGuard};

use nonodb_core::columnar::Settings as ColumnarSettings;
use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{Error, FindQuery, IndexSpec};
use serde_json::json;

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn env_lock() -> MutexGuard<'static, ()> {
    ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner())
}

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 64 * 1024 * 1024,
        settings: ColumnarSettings {
            bucket_max_docs: 2,
            ..Default::default()
        },
        ..Default::default()
    }
}

/// Returns one `_id` routed to each shard, in shard-id order.
fn ids_by_shard(docs: &ShardedCollection, shards: usize) -> Vec<String> {
    let mut found: Vec<Option<String>> = vec![None; shards];
    let mut index = 0usize;
    while found.iter().any(Option::is_none) {
        let id = format!("d-{index:05}");
        let shard = docs.shard_for(&id);
        if found[shard].is_none() {
            found[shard] = Some(id);
        }
        index += 1;
    }
    found.into_iter().map(Option::unwrap).collect()
}

fn ids_for_shard(docs: &ShardedCollection, shard: usize, count: usize) -> Vec<String> {
    let mut ids = Vec::with_capacity(count);
    let mut index = 0usize;
    while ids.len() < count {
        let id = format!("s{shard}-{index:05}");
        if docs.shard_for(&id) == shard {
            ids.push(id);
        }
        index += 1;
    }
    ids
}

fn value_index() -> IndexSpec {
    IndexSpec {
        fields: vec!["v".into()],
        name: "by_v".into(),
        directions: vec![1],
        unique: false,
        sparse: false,
        partial_filter_expression: None,
        include: Vec::new(),
        geo: false,
    }
}

fn sidecar_path(root: &std::path::Path, shard: usize) -> std::path::PathBuf {
    root.join(format!("docs/shard-{shard:04}/colproj-t49-{shard:016}.bin"))
}

fn write_sidecars(root: &std::path::Path, shards: usize) {
    for shard in 0..shards {
        std::fs::write(sidecar_path(root, shard), b"projection sidecar").unwrap();
    }
}

fn assert_sidecars(root: &std::path::Path, shards: usize) {
    for shard in 0..shards {
        let path = sidecar_path(root, shard);
        assert!(path.is_file(), "sidecar for shard {shard} disappeared");
        assert_eq!(std::fs::read(&path).unwrap(), b"projection sidecar");
    }
}

#[test]
fn ttl_sweeps_every_shard_and_is_idempotent() {
    let _lock = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();

    let ids = ids_by_shard(&docs, 3);
    for (shard, id) in ids.iter().enumerate() {
        docs.insert_one(json!({"_id": id, "shard_hint": shard, "_ttl": 30}))
            .unwrap();
    }
    docs.insert_one(json!({"_id": "live", "v": 1})).unwrap();

    // 30 seconds have passed since the inserts: every `_ttl` document is due,
    // the document without `_ttl` is not.
    let now = nonodb_core::ttl::now_ms() + 31_000;
    let report = docs.sweep_ttl(now, 100).unwrap();
    assert_eq!(report.due, 3);
    assert_eq!(report.expired, 3);
    assert_eq!(report.shards.len(), 3);
    for shard in &report.shards {
        assert_eq!(shard.due, 1, "shard {}", shard.id);
        assert_eq!(shard.expired, 1, "shard {}", shard.id);
    }
    assert_eq!(docs.count(&json!({})).unwrap(), 1);
    for id in &ids {
        assert!(docs.find_by_key(id).unwrap().is_none(), "{id}");
    }

    // A second pass finds no due entry and never deletes the live document.
    let again = docs.sweep_ttl(now, 100).unwrap();
    assert_eq!(again.expired, 0);
    assert_eq!(again.due, 0);
    assert_eq!(docs.count(&json!({})).unwrap(), 1);
    assert!(docs.find_by_key("live").unwrap().is_some());
}

#[test]
fn ttl_sweep_reports_a_typed_partial_and_can_be_retried() {
    let _lock = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    let ids = ids_by_shard(&docs, 2);
    for id in &ids {
        docs.insert_one(json!({"_id": id, "_ttl": 10})).unwrap();
    }

    std::env::set_var("NONODB_SHARD_MAINTENANCE_FAIL", "ttl_sweep:1");
    let now = nonodb_core::ttl::now_ms() + 11_000;
    let error = docs.sweep_ttl(now, 100).unwrap_err();
    std::env::remove_var("NONODB_SHARD_MAINTENANCE_FAIL");

    match error {
        Error::PartialCommit(details) => {
            let nonodb_core::error::PartialCommitDetails {
                operation,
                committed_shards,
                failed_shards,
                retry_safe,
                ..
            } = *details;
            assert_eq!(operation, "ttl_sweep");
            assert_eq!(committed_shards, vec![0]);
            assert_eq!(failed_shards.len(), 1);
            assert_eq!(failed_shards[0].shard, 1);
            assert!(retry_safe);
        }
        other => panic!("expected PartialCommit, got {other}"),
    }

    // Shard 0 committed, shard 1 was untouched. Retrying the same cutoff is
    // safe and removes exactly the remaining due document.
    assert!(docs.find_by_key(&ids[0]).unwrap().is_none());
    assert!(docs.find_by_key(&ids[1]).unwrap().is_some());
    let retry = docs.sweep_ttl(now, 100).unwrap();
    assert_eq!(retry.expired, 1);
    assert_eq!(docs.count(&json!({})).unwrap(), 0);
}

#[test]
fn seal_and_compact_round_trip_preserves_indexes_sidecars_and_catalog() {
    let _lock = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    docs.create_index(&value_index()).unwrap();
    write_sidecars(root.path(), 2);
    // `create_index` publishes a catalog version; reopen so this test compares
    // the catalog identity across seal/compact, not that earlier publish.
    drop(docs);
    let docs = ShardedCollection::open(root.path(), "docs").unwrap();

    let mut value = 0i64;
    let mut inserted = Vec::new();
    for shard in 0..2 {
        for id in ids_for_shard(&docs, shard, 4) {
            docs.insert_one(json!({"_id": id, "v": value, "row": value}))
                .unwrap();
            inserted.push(id);
            value += 1;
        }
    }
    let total = docs.count(&json!({})).unwrap();
    assert_eq!(total, 8);

    let version = docs.catalog_version();
    docs.seal().unwrap();
    assert_eq!(docs.catalog_version(), version);
    assert_eq!(docs.count(&json!({})).unwrap(), total);
    assert_sidecars(root.path(), 2);

    docs.compact().unwrap();
    assert_eq!(docs.catalog_version(), version);
    assert_eq!(docs.count(&json!({})).unwrap(), total);
    assert_sidecars(root.path(), 2);

    // The index definition survives sealing and compaction on every shard,
    // and point reads still resolve the compacted rows.
    let indexes = docs.list_indexes_by_shard().unwrap();
    assert_eq!(indexes.len(), 2);
    for shard in &indexes {
        assert!(
            shard.iter().any(|(name, _)| name == "by_v"),
            "compaction dropped by_v: {shard:?}"
        );
    }
    for id in &inserted {
        assert!(
            docs.find_by_key(id).unwrap().is_some(),
            "row {id} disappeared after seal/compact"
        );
    }

    drop(docs);
    let reopened = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(reopened.catalog_version(), version);
    assert_eq!(reopened.count(&json!({})).unwrap(), total);
    for shard in reopened.list_indexes_by_shard().unwrap() {
        assert!(shard.iter().any(|(name, _)| name == "by_v"), "{shard:?}");
    }
    drop(reopened);
    assert_sidecars(root.path(), 2);
}

#[test]
fn compaction_through_a_second_handle_invalidates_first_handle_read_caches() {
    let _lock = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    let ids0 = ids_for_shard(&docs, 0, 12);
    let ids1 = ids_for_shard(&docs, 1, 12);
    for (index, id) in ids0.iter().enumerate() {
        docs.insert_one(json!({"_id": id, "v": index})).unwrap();
    }
    for (index, id) in ids1.iter().enumerate() {
        docs.insert_one(json!({"_id": id, "v": index})).unwrap();
    }
    docs.seal().unwrap();
    docs.close();

    let first = ShardedCollection::open_shared(root.path(), "docs").unwrap();
    let second = ShardedCollection::open_shared(root.path(), "docs").unwrap();

    // Populate the first handle's point and natural-limit caches before any
    // mutation through the second handle.
    for id in &ids0 {
        let doc = first
            .find_by_key(id)
            .unwrap()
            .expect("inserted row missing");
        assert_eq!(doc["_id"], json!(id));
    }
    let before = first
        .find(&FindQuery {
            filter: json!({}),
            limit: Some(5),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(before.len(), 5);

    // Delete the leading rows through the second handle and compact: buckets
    // are renumbered, so the first handle's old cached bucket ids alias new
    // rows unless the persisted segment generation invalidates its caches.
    for id in &ids0[..4] {
        assert_eq!(second.delete(&json!({"_id": id}), false).unwrap(), 1);
    }
    second.compact().unwrap();

    for (index, id) in ids0.iter().enumerate() {
        let doc = first.find_by_key(id).unwrap();
        if index < 4 {
            assert!(doc.is_none(), "deleted row {id} is still visible");
            continue;
        }
        let doc = doc.unwrap_or_else(|| panic!("row {id} disappeared after compaction"));
        assert_eq!(doc["_id"], json!(id), "stale cached row for {id}");
        assert_eq!(doc["v"], json!(index), "stale cached value for {id}");
    }
    let after = first
        .find(&FindQuery {
            filter: json!({}),
            limit: Some(10),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(after.len(), 10);
    for doc in &after {
        let id = doc["_id"].as_str().unwrap();
        assert!(
            !ids0[..4].iter().any(|deleted| deleted == id),
            "find served deleted row {id} from a stale cache"
        );
    }
    let shifted = first
        .find(&FindQuery {
            filter: json!({"_id": ids0[10]}),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(shifted.len(), 1);
    assert_eq!(shifted[0]["_id"], json!(ids0[10]));
    assert_eq!(shifted[0]["v"], json!(10));
}

#[test]
fn interrupted_compaction_rolls_back_without_losing_data_or_catalog_state() {
    let _lock = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    docs.create_index(&value_index()).unwrap();
    write_sidecars(root.path(), 2);
    for index in 0..10 {
        docs.insert_one(json!({"_id": format!("d{index}"), "v": index}))
            .unwrap();
    }
    docs.seal().unwrap();
    let version = docs.catalog_version();

    std::env::set_var("NONODB_COLUMNAR_FAILPOINT", "compact_after_rebuild");
    let error = docs.compact().unwrap_err();
    std::env::remove_var("NONODB_COLUMNAR_FAILPOINT");
    assert!(
        error.to_string().contains("compact_after_rebuild"),
        "{error}"
    );

    // The failed compaction transaction rolled back; visible rows, indexes,
    // sidecars and the catalog identity are unchanged.
    assert_eq!(docs.catalog_version(), version);
    assert_eq!(docs.count(&json!({})).unwrap(), 10);
    assert!(docs.find_by_key("d3").unwrap().is_some());
    for shard in docs.list_indexes_by_shard().unwrap() {
        assert!(
            shard.iter().any(|(name, _)| name == "by_v"),
            "interrupted compaction dropped by_v: {shard:?}"
        );
    }
    assert_sidecars(root.path(), 2);
    docs.compact().unwrap();
    assert_eq!(docs.count(&json!({})).unwrap(), 10);
    assert_sidecars(root.path(), 2);
}

#[test]
fn compact_reports_a_typed_partial_and_leaves_the_catalog_version_alone() {
    let _lock = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    docs.create_index(&value_index()).unwrap();
    write_sidecars(root.path(), 2);
    for index in 0..8 {
        docs.insert_one(json!({"_id": format!("d{index}"), "v": index}))
            .unwrap();
    }
    docs.seal().unwrap();
    let version = docs.catalog_version();

    std::env::set_var("NONODB_SHARD_MAINTENANCE_FAIL", "compact:1");
    let error = docs.compact().unwrap_err();
    std::env::remove_var("NONODB_SHARD_MAINTENANCE_FAIL");
    match error {
        Error::PartialCommit(details) => {
            let nonodb_core::error::PartialCommitDetails {
                operation,
                committed_shards,
                failed_shards,
                retry_safe,
                ..
            } = *details;
            assert_eq!(operation, "compact");
            assert_eq!(committed_shards, vec![0]);
            assert_eq!(failed_shards.len(), 1);
            assert_eq!(failed_shards[0].shard, 1);
            assert!(retry_safe);
        }
        other => panic!("expected PartialCommit, got {other}"),
    }
    assert_eq!(docs.catalog_version(), version);
    assert_eq!(docs.count(&json!({})).unwrap(), 8);
    assert_sidecars(root.path(), 2);
    docs.compact().unwrap();
    assert_eq!(docs.count(&json!({})).unwrap(), 8);
    assert_eq!(docs.catalog_version(), version);
}

#[test]
fn missing_shard_refuses_sweep_seal_and_compact() {
    let _lock = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    docs.insert_one(json!({"_id": "d0", "_ttl": 10})).unwrap();
    docs.insert_one(json!({"_id": "d1", "v": 1})).unwrap();
    let version = docs.catalog_version();

    std::fs::remove_dir_all(root.path().join("docs/shard-0001")).unwrap();

    for (label, error) in [
        ("sweep", docs.sweep_ttl(ttl_future(), 100).unwrap_err()),
        ("seal", docs.seal().unwrap_err()),
        ("compact", docs.compact().unwrap_err()),
    ] {
        let message = error.to_string();
        assert!(message.contains("missing"), "{label}: {message}");
    }
    assert_eq!(docs.catalog_version(), version);
}

fn ttl_future() -> u64 {
    nonodb_core::ttl::now_ms() + 60_000
}

#[test]
fn timeseries_retention_is_per_shard_and_idempotent() {
    let _lock = env_lock();
    let root = tempfile::tempdir().unwrap();
    let mut docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    docs.set_timeseries_settings(&nonodb_core::timeseries::Settings::new("ts"))
        .unwrap();

    let ids = ids_by_shard(&docs, 2);
    let old = 1_700_000_000_000i64;
    let fresh = old + 1_000_000;
    for id in &ids {
        docs.insert_one(json!({"_id": format!("{id}-old"), "ts": old}))
            .unwrap();
        docs.insert_one(json!({"_id": format!("{id}-new"), "ts": fresh}))
            .unwrap();
    }

    let report = docs.retain_timeseries(old + 500_000).unwrap();
    assert_eq!(report.dropped_rows, 2);
    assert_eq!(report.remaining_rows, 2);
    assert_eq!(docs.count(&json!({})).unwrap(), 2);

    // Retention is a delete by cutoff, so replaying the same pass is a no-op.
    let replay = docs.retain_timeseries(old + 500_000).unwrap();
    assert_eq!(replay.dropped_rows, 0);
    assert_eq!(replay.remaining_rows, 2);
}
