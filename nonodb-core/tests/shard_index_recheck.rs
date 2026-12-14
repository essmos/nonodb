//! P25: filesystem index re-check on a 10-shard fixture.
//!
//! `sharded_status` must not trust the catalog's per-shard index metadata on
//! its own. Every shard is compared with the index definitions it actually
//! contains and with the segment files its manifests reference; a disagreement
//! is reported with the typed `index_missing`/`index_stale` code and the shard
//! id.

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::shard_replication::{discover_shards, sharded_status};
use nonodb_core::{IndexSpec, Store};
use serde_json::json;

const SHARDS: usize = 10;
const COLLECTION: &str = "docs";
const INDEX: &str = "score";

fn options() -> ShardOptions {
    ShardOptions {
        shards: SHARDS,
        map_size: 32 * 1024 * 1024,
        ..Default::default()
    }
}

fn spec(fields: &[&str]) -> IndexSpec {
    IndexSpec {
        fields: fields.iter().map(|field| field.to_string()).collect(),
        name: String::new(),
        directions: Vec::new(),
        unique: false,
        sparse: false,
        partial_filter_expression: None,
        include: Vec::new(),
        geo: false,
    }
}

fn close_store(store: Store) {
    let env = store.env().clone();
    drop(store);
    env.prepare_for_closing().wait();
}

fn shard_path(root: &std::path::Path, shard: usize) -> std::path::PathBuf {
    discover_shards(root)
        .unwrap()
        .into_iter()
        .find(|location| location.shard == shard)
        .map(|location| location.path)
        .unwrap_or_else(|| panic!("shard {shard} not found"))
}

fn build(root: &std::path::Path) -> ShardedCollection {
    let collection = ShardedCollection::create(root, COLLECTION, options()).unwrap();
    for i in 0..40 {
        collection
            .insert_one(json!({"_id": format!("doc-{i:03}"), "score": i}))
            .unwrap();
    }
    collection.create_index(&spec(&["score"])).unwrap();
    collection
}

#[test]
fn filesystem_index_recheck_reports_present_deleted_and_stale_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();

    // Present: ten shards carry the index and the catalog agrees.
    let collection = build(root);
    let report = collection.stats_report().unwrap();
    let shard_list = report["shard_list"].as_array().unwrap();
    assert_eq!(shard_list.len(), SHARDS, "one row per shard, never faked");
    let rows: u64 = shard_list
        .iter()
        .map(|shard| shard["rows"].as_u64().unwrap())
        .sum();
    assert_eq!(rows, 40, "per-shard rows must sum to the inserted docs");
    assert!(
        shard_list
            .iter()
            .any(|shard| shard["rows"].as_u64().unwrap() > 0),
        "real per-shard rows, not zero placeholders"
    );
    assert_eq!(report["totals"]["rows"].as_u64().unwrap(), 40);
    let recheck = report["index_recheck"].as_array().unwrap();
    assert_eq!(recheck.len(), SHARDS);
    assert!(
        recheck.iter().all(|check| check["code"].is_null()),
        "present indexes are clean: {recheck:?}"
    );
    assert!(recheck.iter().all(|check| check["catalog_indexes"]
        .as_array()
        .is_some_and(|names| names.iter().any(|name| name == INDEX))));
    collection.close();

    let status = sharded_status(root, true, None).unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].index_recheck.len(), SHARDS);
    assert!(status[0].index_recheck.iter().all(|check| check.is_clean()));

    // Deleted: drop the index on shard 3 only, then leave the catalog alone.
    let store = Store::open_with_map_size(shard_path(root, 3), 32 * 1024 * 1024).unwrap();
    {
        let collection = store.collection(COLLECTION).unwrap();
        assert!(collection.drop_index(INDEX).unwrap());
    }
    close_store(store);

    let status = sharded_status(root, true, None).unwrap();
    let deleted = &status[0].index_recheck[3];
    assert_eq!(deleted.shard, 3);
    assert_eq!(deleted.code(), Some("index_missing"));
    assert_eq!(deleted.missing, vec![INDEX.to_string()]);
    assert!(!deleted.stale.iter().any(|name| name == INDEX));

    // Stale: create an index on shard 5 without publishing it to the catalog.
    let store = Store::open_with_map_size(shard_path(root, 5), 32 * 1024 * 1024).unwrap();
    {
        let collection = store.collection(COLLECTION).unwrap();
        collection
            .create_indexes(&[spec(&["unpublished"])])
            .unwrap();
    }
    close_store(store);

    let status = sharded_status(root, true, None).unwrap();
    let stale = &status[0].index_recheck[5];
    assert_eq!(stale.shard, 5);
    assert_eq!(stale.code(), Some("index_stale"));
    assert_eq!(stale.stale, vec!["unpublished".to_string()]);
    assert!(stale.missing.is_empty());
    // Shard 3 stays index_missing; the two reports are independent.
    assert_eq!(status[0].index_recheck[3].code(), Some("index_missing"));
}

#[test]
fn filesystem_index_recheck_reports_missing_segment_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let collection = build(root);
    collection.close();

    // A deleted shard environment cannot prove any claimed index.
    std::fs::remove_dir_all(shard_path(root, 7)).unwrap();
    let status = sharded_status(root, true, None).unwrap();
    let missing = &status[0].index_recheck[7];
    assert_eq!(missing.shard, 7);
    assert_eq!(missing.code(), Some("index_missing"));
    assert_eq!(missing.missing, vec![INDEX.to_string()]);
}
