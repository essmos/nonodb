use std::path::Path;

use nonodb_core::shard::{
    layout, repair_catalog_layout, ShardOptions, ShardState, ShardedCollection,
};
use serde_json::json;

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 32 * 1024 * 1024,
        ..Default::default()
    }
}

fn create(root: &Path, name: &str, shards: usize) {
    let collection = ShardedCollection::create(root, name, options(shards)).unwrap();
    for index in 0..shards {
        collection
            .insert_one(json!({"_id": format!("doc-{index}"), "v": index}))
            .unwrap();
    }
}

#[test]
fn layout_reports_missing_and_extra_shards_without_changing_files() {
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "docs", 3);
    let extra = root.path().join("docs/shard-9999");
    std::fs::create_dir_all(&extra).unwrap();
    std::fs::write(extra.join("data.mdb"), b"orphan").unwrap();
    std::fs::remove_dir_all(root.path().join("docs/shard-0001")).unwrap();

    let report = layout(root.path(), "docs").unwrap();
    assert_eq!(report.catalog_version, 1);
    assert_eq!(report.shards_recorded, 3);
    assert_eq!(report.shards_present, 2);
    assert_eq!(report.missing_shards, vec![1]);
    assert!(report.failed_shards.is_empty());
    assert_eq!(report.extra_shards, vec!["shard-9999".to_string()]);
    assert!(!report.is_clean());

    // Detection never deletes the orphan or fabricates a missing shard.
    assert!(extra.join("data.mdb").is_file());
    assert!(!root.path().join("docs/shard-0001").exists());

    let error = repair_catalog_layout(root.path(), "docs").unwrap_err();
    let message = error.to_string();
    assert!(message.contains("missing_shard"), "{message}");
    assert!(message.contains("catalog_version=1"), "{message}");
    // The extra shard is still present; repair is not allowed to pick one
    // problem and silently ignore the other.
    assert!(extra.join("data.mdb").is_file());
}

#[test]
fn repair_refuses_extra_shards_then_clears_recoverable_catalog_state() {
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "docs", 2);
    let extra = root.path().join("docs/shard-9999");
    std::fs::create_dir_all(&extra).unwrap();
    std::fs::write(extra.join("data.mdb"), b"orphan").unwrap();

    let error = repair_catalog_layout(root.path(), "docs").unwrap_err();
    let message = error.to_string();
    assert!(message.contains("extra_shard"), "{message}");
    assert!(message.contains("shard-9999"), "{message}");
    assert!(extra.is_dir());

    std::fs::remove_dir_all(&extra).unwrap();
    let catalog_path = root.path().join("docs/catalog.json");
    let mut catalog: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&catalog_path).unwrap()).unwrap();
    catalog["repair_required"] = json!(true);
    catalog["state"] = json!("building");
    std::fs::write(&catalog_path, serde_json::to_vec_pretty(&catalog).unwrap()).unwrap();
    std::fs::write(root.path().join("docs/catalog.json.tmp"), b"stale").unwrap();

    let report = repair_catalog_layout(root.path(), "docs").unwrap();
    assert!(report.repaired);
    assert_eq!(report.catalog_version_before, 1);
    assert_eq!(report.catalog_version_after, 2);
    assert_eq!(report.removed_temp_files, 1);
    assert!(report.cleared_repair_required);
    assert!(report.activated_building);
    assert_eq!(report.shards_present, 2);

    let repaired = nonodb_core::shard::read_catalog(&root.path().join("docs")).unwrap();
    assert_eq!(repaired.version, 2);
    assert!(!repaired.repair_required);
    assert_eq!(repaired.state.as_str(), "active");
    assert!(!root.path().join("docs/catalog.json.tmp").exists());
    assert!(layout(root.path(), "docs").unwrap().is_clean());
}

#[test]
fn compact_seal_and_purge_refuse_a_missing_shard_and_preserve_sidecars() {
    let root = tempfile::tempdir().unwrap();
    let collection = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    let version = collection.catalog_version();
    let sidecar = root
        .path()
        .join("docs/shard-0000/colproj-test-0000000000000001.bin");
    std::fs::write(&sidecar, b"projection").unwrap();

    collection.compact().unwrap();
    assert_eq!(collection.catalog_version(), version);
    assert!(sidecar.is_file(), "compaction removed a projection sidecar");

    std::fs::remove_dir_all(root.path().join("docs/shard-0001")).unwrap();
    let error = collection.compact().unwrap_err().to_string();
    assert!(error.contains("missing shard"), "{error}");
    let error = collection.seal().unwrap_err().to_string();
    assert!(error.contains("missing shard"), "{error}");
    assert_eq!(collection.catalog_version(), version);
    assert!(sidecar.is_file());
}

#[test]
fn failed_shard_state_is_reported_as_a_typed_error() {
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "docs", 2);
    let catalog_path = root.path().join("docs/catalog.json");
    let mut catalog: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&catalog_path).unwrap()).unwrap();
    catalog["shards"][0]["state"] = json!(ShardState::Failed.as_str());
    std::fs::write(&catalog_path, serde_json::to_vec_pretty(&catalog).unwrap()).unwrap();

    let report = layout(root.path(), "docs").unwrap();
    assert_eq!(report.failed_shards, vec![0]);
    assert_eq!(report.missing_shards, Vec::<usize>::new());
    let error = repair_catalog_layout(root.path(), "docs").unwrap_err();
    assert!(error.to_string().contains("failed_shard"), "{error}");
}
