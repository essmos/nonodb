//! T24: single-shard failure and recovery through the real handle lifecycle.
//!
//! These tests destroy one shard directory of a live three-shard collection,
//! prove that routed operations fail closed with a typed `unavailable_shard`
//! naming that shard while healthy shards keep serving, then restore only that
//! shard from its own backup and prove the other shard files were not touched.

use std::path::{Path, PathBuf};

use nonodb_core::shard::{
    layout, read_catalog, restore_shard_from, ShardOptions, ShardState, ShardedCollection,
};
use serde_json::json;
use sha2::{Digest, Sha256};

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 32 * 1024 * 1024,
        ..Default::default()
    }
}

/// One `_id` per shard, in shard-id order, through the handle that already
/// owns the catalog lock.
fn ids_by_shard(collection: &ShardedCollection, shards: usize) -> Vec<String> {
    let mut found: Vec<Option<String>> = vec![None; shards];
    let mut index = 0usize;
    while found.iter().any(Option::is_none) {
        let id = format!("t24-{index:05}");
        let shard = collection.shard_for(&id);
        if found[shard].is_none() {
            found[shard] = Some(id);
        }
        index += 1;
    }
    found.into_iter().map(Option::unwrap).collect()
}

fn shard_dir(root: &Path, shard: usize) -> PathBuf {
    root.join(format!("docs/shard-{shard:04}"))
}

fn sha256(path: &Path) -> String {
    let mut hasher = Sha256::new();
    hasher.update(std::fs::read(path).unwrap());
    format!("{:x}", hasher.finalize())
}

fn fingerprint(root: &Path, shard: usize) -> (std::time::SystemTime, String) {
    let data = shard_dir(root, shard).join("data.mdb");
    let meta = std::fs::metadata(&data).unwrap();
    (meta.modified().unwrap(), sha256(&data))
}

fn expected_key_range(ids: &[String]) -> String {
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    let mut hasher = Sha256::new();
    for id in &ids {
        hasher.update(id.as_bytes());
        hasher.update(b"\n");
    }
    format!("{:x}", hasher.finalize())
}

#[test]
fn destroyed_shard_fails_typed_healthy_shards_serve_and_only_that_shard_is_restored() {
    let root = tempfile::tempdir().unwrap();
    let collection = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let ids = ids_by_shard(&collection, 3);
    for (shard, id) in ids.iter().enumerate() {
        collection
            .insert_one(json!({"_id": id, "shard": shard, "v": shard}))
            .unwrap();
    }

    // Per-shard backup through the open handle, exactly what a scheduled
    // sharded backup does for one shard.
    let backup = root.path().join("shard-0001-backup");
    std::fs::create_dir_all(&backup).unwrap();
    collection
        .copy_shard_to(1, backup.join("data.mdb"))
        .unwrap();
    let backup_sha = sha256(&backup.join("data.mdb"));

    let healthy_before = [fingerprint(root.path(), 0), fingerprint(root.path(), 2)];
    let version_before = collection.catalog_version();

    // Destroy one shard's data directory while the handle stays open. A warm
    // mapping would keep answering from the unlinked file; the shard guard
    // must fail closed instead.
    std::fs::remove_dir_all(shard_dir(root.path(), 1)).unwrap();

    let healthy = collection.find_by_key(&ids[0]).unwrap().unwrap();
    assert_eq!(healthy["_id"], json!(ids[0]));
    let healthy_other = collection.find_by_key(&ids[2]).unwrap().unwrap();
    assert_eq!(healthy_other["_id"], json!(ids[2]));

    let error = collection.find_by_key(&ids[1]).unwrap_err();
    assert_eq!(error.code(), "unavailable_shard", "{error}");
    let message = error.to_string();
    assert!(message.contains("shard 1"), "{message}");

    // A scatter needs every shard; it must fail typed instead of returning a
    // silent partial page.
    let error = collection
        .find(&nonodb_core::FindQuery {
            filter: json!({}),
            sort: vec![("_id".into(), 1)],
            ..Default::default()
        })
        .unwrap_err();
    assert_eq!(error.code(), "unavailable_shard", "{error}");

    let health = collection.health();
    assert_eq!(health.state.as_str(), "degraded");
    assert_eq!(health.shards_missing, 1);
    assert_eq!(layout(root.path(), "docs").unwrap().missing_shards, vec![1]);
    collection.close();

    // A cold open refuses, and the message names the missing shard.
    let error = ShardedCollection::open(root.path(), "docs").unwrap_err();
    assert!(error.to_string().contains("missing shard 1"), "{error}");

    // Restore only shard 1, offline, from its own backup.
    let report = restore_shard_from(root.path(), "docs", 1, &backup).unwrap();
    assert_eq!(report.shard, 1);
    assert_eq!(report.documents, 1);
    assert_eq!(report.sha256, backup_sha);
    assert_eq!(report.key_range_checksum, expected_key_range(&ids[1..2]));
    assert_eq!(report.state_before, "active");
    assert_eq!(report.state_after, "active");
    assert!(
        report.catalog_version_after >= version_before,
        "catalog version went backwards"
    );
    assert!(!report.rolled_back);
    assert!(!report.to_value()["other_shards_changed"].as_bool().unwrap());

    // Healthy shards were not rewritten: same mtime and same bytes.
    for (shard, before) in [(0usize, &healthy_before[0]), (2usize, &healthy_before[1])] {
        let after = fingerprint(root.path(), shard);
        assert_eq!(after.0, before.0, "shard {shard} mtime changed");
        assert_eq!(after.1, before.1, "shard {shard} bytes changed");
    }
    assert_eq!(
        sha256(&shard_dir(root.path(), 1).join("data.mdb")),
        backup_sha
    );

    // The shard is back: health ok, layout clean, all three docs readable.
    let catalog = read_catalog(&root.path().join("docs")).unwrap();
    assert_eq!(catalog.shards[1].state, ShardState::Active);
    assert_eq!(catalog.shards[1].rows, 1);
    let collection = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(collection.health().state.as_str(), "ok");
    assert!(layout(root.path(), "docs").unwrap().is_clean());
    assert_eq!(collection.count(&json!({})).unwrap(), 3);
    assert_eq!(
        collection.find_by_key(&ids[1]).unwrap().unwrap()["_id"],
        json!(ids[1])
    );
}

#[test]
fn restore_marks_a_failed_shard_active_and_refuses_a_foreign_backup() {
    let root = tempfile::tempdir().unwrap();
    let collection = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    let ids = ids_by_shard(&collection, 2);
    for (shard, id) in ids.iter().enumerate() {
        collection
            .insert_one(json!({"_id": id, "shard": shard}))
            .unwrap();
    }
    let backups = root.path().join("backups");
    std::fs::create_dir_all(backups.join("shard-0000")).unwrap();
    std::fs::create_dir_all(backups.join("shard-0001")).unwrap();
    collection
        .copy_shard_to(0, backups.join("shard-0000/data.mdb"))
        .unwrap();
    collection
        .copy_shard_to(1, backups.join("shard-0001/data.mdb"))
        .unwrap();
    collection.close();

    // A backup of another shard never lands: the key-range check refuses it
    // and the live shard file stays byte-identical.
    let shard_one = shard_dir(root.path(), 1).join("data.mdb");
    let before = sha256(&shard_one);
    let error = restore_shard_from(root.path(), "docs", 1, backups.join("shard-0000")).unwrap_err();
    assert!(error.to_string().contains("shard_key_mismatch"), "{error}");
    assert_eq!(sha256(&shard_one), before);

    // A catalog `failed` shard becomes active again after a verified restore
    // and the publish bumps the catalog version exactly once.
    let catalog_path = root.path().join("docs/catalog.json");
    let mut catalog: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&catalog_path).unwrap()).unwrap();
    catalog["shards"][1]["state"] = json!("failed");
    catalog["version"] = json!(catalog["version"].as_u64().unwrap() + 1);
    std::fs::write(&catalog_path, serde_json::to_vec_pretty(&catalog).unwrap()).unwrap();
    let version_before = catalog["version"].as_u64().unwrap();

    let report = restore_shard_from(root.path(), "docs", 1, backups.join("shard-0001")).unwrap();
    assert_eq!(report.state_before, "failed");
    assert_eq!(report.state_after, "active");
    assert_eq!(report.catalog_version_before, version_before);
    assert_eq!(report.catalog_version_after, version_before + 1);
    assert_eq!(report.documents, 1);

    // A missing backup directory is a typed refusal that names the shard.
    let error = restore_shard_from(root.path(), "docs", 0, root.path().join("nope")).unwrap_err();
    let message = error.to_string();
    assert!(message.contains("missing_shard_backup"), "{message}");
    assert!(message.contains("shard=0"), "{message}");

    let collection = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(collection.health().state.as_str(), "ok");
    assert_eq!(collection.count(&json!({})).unwrap(), 2);
}
