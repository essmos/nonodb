//! T1b: bounded catalog version history and offline catalog rollback.
//!
//! The history retains the last `CATALOG_HISTORY_LIMIT` *stable* catalog
//! snapshots (state `active`, no reshard journal) with their SHA-256 and the
//! operation label that produced them. `catalog_rollback` validates one
//! retained snapshot against its checksum, the collection definitions and the
//! shard directories before it republishes the topology under a fresh catalog
//! version; it never writes a shard file.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use nonodb_core::shard::{
    add_shard, catalog_history, catalog_rollback, ShardOptions, ShardedCollection,
    CATALOG_HISTORY_LIMIT,
};
use nonodb_core::IndexSpec;
use serde_json::{json, Value};

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 32 * 1024 * 1024,
        ..Default::default()
    }
}

fn create(root: &Path, name: &str, shards: usize) -> ShardedCollection {
    let collection = ShardedCollection::create(root, name, options(shards)).unwrap();
    for index in 0..shards * 3 {
        collection
            .insert_one(json!({"_id": format!("doc-{index:04}"), "v": index}))
            .unwrap();
    }
    collection
}

fn index_spec(field: &str) -> IndexSpec {
    IndexSpec {
        fields: vec![field.to_string()],
        name: String::new(),
        directions: Vec::new(),
        unique: false,
        sparse: false,
        partial_filter_expression: None,
        include: Vec::new(),
        geo: false,
    }
}

/// Every file below `root`, excluding the catalog, its lock and the history
/// directory itself. Used to prove a catalog rollback writes no data file.
fn data_files(root: &Path) -> BTreeMap<PathBuf, (u64, Vec<u8>)> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, (u64, Vec<u8>)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            if entry.file_type().unwrap().is_dir() {
                if relative == Path::new("docs/catalog-history") {
                    continue;
                }
                walk(root, &path, out);
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if name == "catalog.json" || name == "catalog.json.tmp" || name == "CATALOG.lock" {
                continue;
            }
            let bytes = std::fs::read(&path).unwrap();
            let modified = entry
                .metadata()
                .unwrap()
                .modified()
                .unwrap()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64;
            out.insert(relative, (modified, bytes));
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn history_dir(root: &Path) -> PathBuf {
    root.join("docs/catalog-history")
}

fn snapshot_files(root: &Path) -> Vec<String> {
    let mut files: Vec<String> = std::fs::read_dir(history_dir(root))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".json") && name.starts_with('v'))
        .collect();
    files.sort();
    files
}

fn catalog_version(root: &Path) -> u64 {
    let bytes = std::fs::read(root.join("docs/catalog.json")).unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    value["version"].as_u64().unwrap()
}

fn catalog_shards(root: &Path) -> usize {
    let bytes = std::fs::read(root.join("docs/catalog.json")).unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    value["shards"].as_array().unwrap().len()
}

#[test]
fn create_add_shard_reindex_then_rollback_restores_the_prior_topology() {
    let root = tempfile::tempdir().unwrap();
    let created = create(root.path(), "docs", 3);
    assert_eq!(created.shard_count(), 3);
    created.close();

    let history = catalog_history(root.path(), "docs").unwrap();
    assert_eq!(history.current_version, 1);
    assert_eq!(history.retained, 1);
    assert_eq!(history.entries[0].reason, "create");
    assert_eq!(history.entries[0].shards, 3);

    let added = add_shard(root.path(), "docs").unwrap();
    assert_eq!(added.shards_after, 4);
    let after_add = catalog_history(root.path(), "docs").unwrap();
    assert_eq!(after_add.current_version, added.catalog_version_after);
    assert_eq!(after_add.retained, 2);
    assert_eq!(
        after_add.entries.last().unwrap().reason,
        "add-shard",
        "the publish reason is retained as the version label"
    );
    assert_eq!(after_add.entries.last().unwrap().shards, 4);

    // A catalog-only index publish: this is the reindex/metadata write.
    let mut collection = ShardedCollection::open(root.path(), "docs").unwrap();
    collection.create_index(&index_spec("v")).unwrap();
    collection.set_history(4).unwrap();
    let before_rollback = collection.catalog_version();
    collection.close();
    let after_reindex = catalog_history(root.path(), "docs").unwrap();
    assert_eq!(after_reindex.current_version, before_rollback);
    assert_eq!(after_reindex.retained, 4);
    assert!(after_reindex
        .entries
        .iter()
        .any(|entry| entry.reason == "reindex"));
    assert_eq!(catalog_shards(root.path()), 4);

    let files_before = data_files(root.path());
    let report = catalog_rollback(root.path(), "docs", Some(1)).unwrap();
    assert_eq!(report.restored_from_version, 1);
    assert_eq!(report.catalog_version_before, before_rollback);
    assert_eq!(
        report.catalog_version_after,
        before_rollback + 1,
        "the restored topology is republished under a fresh version"
    );
    assert_eq!(report.shards_before, 4);
    assert_eq!(report.shards_after, 3);
    assert_eq!(report.shard_files_written, 0);
    let orphans: Vec<usize> = report
        .orphan_shards
        .iter()
        .map(|shard| shard.shard)
        .collect();
    assert_eq!(orphans, vec![3], "the added shard is reported, not deleted");
    assert!(root.path().join("docs/shard-0003").is_dir());

    // No shard file, sidecar or document was rewritten by the rollback itself.
    assert_eq!(files_before, data_files(root.path()));

    // Same topology again, and the index definitions are back to version 1.
    assert_eq!(catalog_shards(root.path()), 3);
    assert_eq!(catalog_version(root.path()), before_rollback + 1);
    let described = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(described.shard_count(), 3);
    assert_eq!(described.catalog_version(), before_rollback + 1);
    let described_value = described.describe_collection().unwrap();
    assert_eq!(described_value["shards"], json!(3));
    described.close();
    // The recorded definitions are the snapshot's, not the newer ones.
    let raw: Value =
        serde_json::from_slice(&std::fs::read(root.path().join("docs/catalog.json")).unwrap())
            .unwrap();
    assert_eq!(raw["indexes"], json!([[], [], []]));
    assert_eq!(raw["routing_epoch"], json!(1));
    let restored = catalog_history(root.path(), "docs").unwrap();
    assert!(restored
        .entries
        .iter()
        .all(|entry| entry.version <= 1 || entry.version == before_rollback + 1));
    let marker = restored.last_rollback.expect("rollback marker recorded");
    assert_eq!(marker.restored_from_version, 1);
    assert_eq!(marker.to_version, before_rollback + 1);
}

#[test]
fn rollback_refuses_a_corrupt_snapshot_without_touching_the_catalog() {
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "docs", 2).close();
    let added = add_shard(root.path(), "docs").unwrap();
    let good_version = catalog_version(root.path());

    let history = catalog_history(root.path(), "docs").unwrap();
    let previous = history
        .entries
        .iter()
        .find(|entry| entry.version < good_version)
        .unwrap()
        .clone();
    let path = history_dir(root.path()).join(&previous.file);
    let mut bytes = std::fs::read(&path).unwrap();
    let last = bytes.len() - 2;
    bytes[last] ^= 0xff;
    std::fs::write(&path, bytes).unwrap();

    let files_before = data_files(root.path());
    let error = catalog_rollback(root.path(), "docs", Some(previous.version)).unwrap_err();
    let message = error.to_string();
    assert!(message.contains("catalog_snapshot_corrupt"), "{message}");
    assert!(message.contains("reason=checksum_mismatch"), "{message}");
    assert!(
        message.contains(&format!("version={}", previous.version)),
        "{message}"
    );
    assert_eq!(catalog_version(root.path()), good_version);
    assert_eq!(catalog_shards(root.path()), 3);
    assert_eq!(files_before, data_files(root.path()));
    assert_eq!(
        added.catalog_version_after, good_version,
        "refusal changes nothing"
    );
}

#[test]
fn rollback_refuses_unknown_and_incompatible_versions_typed() {
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "docs", 3).close();

    let error = catalog_rollback(root.path(), "docs", Some(999)).unwrap_err();
    let message = error.to_string();
    assert!(message.contains("catalog_version_unknown"), "{message}");
    assert!(message.contains("requested=999"), "{message}");

    // One single version and no previous one: `None` is a typed refusal too.
    let error = catalog_rollback(root.path(), "docs", None).unwrap_err();
    assert!(
        error.to_string().contains("catalog_version_unknown"),
        "{error}"
    );

    let current = catalog_version(root.path());
    let error = catalog_rollback(root.path(), "docs", Some(current)).unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("catalog_version_incompatible"),
        "{message}"
    );
    assert!(
        message.contains("reason=not_older_than_current"),
        "{message}"
    );
}

#[test]
fn rollback_refuses_a_missing_shard_and_names_it() {
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "docs", 3).close();
    add_shard(root.path(), "docs").unwrap();
    std::fs::remove_dir_all(root.path().join("docs/shard-0001")).unwrap();
    let version = catalog_version(root.path());

    let error = catalog_rollback(root.path(), "docs", Some(1)).unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("catalog_version_incompatible"),
        "{message}"
    );
    assert!(message.contains("reason=shard_layout"), "{message}");
    assert!(message.contains("shard 1"), "{message}");
    assert_eq!(catalog_version(root.path()), version);
    assert_eq!(catalog_shards(root.path()), 4);
}

#[test]
fn rollback_refuses_an_edited_snapshot_with_a_recomputed_checksum() {
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "docs", 2).close();
    add_shard(root.path(), "docs").unwrap();
    let history = catalog_history(root.path(), "docs").unwrap();
    let previous = history.entries[0].clone();
    let dir = history_dir(root.path());
    let path = dir.join(&previous.file);
    let mut value: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    value["collection"] = json!("other");
    let bytes = serde_json::to_vec_pretty(&value).unwrap();
    std::fs::write(&path, &bytes).unwrap();

    // A checksum-consistent edit (the index is updated too) must still be
    // refused by definition validation, not accepted because it parses.
    let mut index: Value =
        serde_json::from_slice(&std::fs::read(dir.join("index.json")).unwrap()).unwrap();
    let entry = index["entries"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|entry| entry["version"] == json!(previous.version))
        .unwrap();
    let checksum = {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(&bytes);
        format!("{:x}", hasher.finalize())
    };
    entry["checksum"] = json!(checksum);
    std::fs::write(
        dir.join("index.json"),
        serde_json::to_vec_pretty(&index).unwrap(),
    )
    .unwrap();

    let version = catalog_version(root.path());
    let error = catalog_rollback(root.path(), "docs", Some(previous.version)).unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("catalog_version_incompatible"),
        "{message}"
    );
    assert!(message.contains("reason=collection_mismatch"), "{message}");
    assert_eq!(catalog_version(root.path()), version);
}

#[test]
fn rollback_is_refused_while_the_collection_is_open() {
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "docs", 2).close();
    add_shard(root.path(), "docs").unwrap();

    let open = ShardedCollection::open(root.path(), "docs").unwrap();
    let version = open.catalog_version();
    let error = catalog_rollback(root.path(), "docs", Some(1)).unwrap_err();
    let message = error.to_string();
    assert!(message.contains("catalog_open"), "{message}");
    assert!(message.contains("stop the daemon"), "{message}");
    assert_eq!(catalog_version(root.path()), version);
    open.close();

    // With the handle closed the same rollback succeeds: the refusal was the
    // open catalog lock, not a missing or invalid version.
    let report = catalog_rollback(root.path(), "docs", Some(1)).unwrap();
    assert_eq!(report.restored_from_version, 1);
    assert_eq!(report.shards_after, 2);
}

#[test]
fn history_is_bounded_by_the_retention_limit() {
    let root = tempfile::tempdir().unwrap();
    let mut collection = create(root.path(), "docs", 2);
    for limit in 1..=(CATALOG_HISTORY_LIMIT + 6) {
        collection.set_history(limit).unwrap();
    }
    let current = collection.catalog_version();
    collection.close();

    let history = catalog_history(root.path(), "docs").unwrap();
    assert_eq!(history.retained, CATALOG_HISTORY_LIMIT);
    assert_eq!(history.limit, CATALOG_HISTORY_LIMIT);
    assert_eq!(history.current_version, current);
    let versions: Vec<u64> = history.entries.iter().map(|entry| entry.version).collect();
    assert_eq!(versions.len(), CATALOG_HISTORY_LIMIT);
    assert_eq!(*versions.last().unwrap(), current);
    assert_eq!(
        *versions.first().unwrap(),
        current - CATALOG_HISTORY_LIMIT as u64 + 1,
        "only the newest {CATALOG_HISTORY_LIMIT} versions are retained"
    );
    assert!(
        versions.windows(2).all(|pair| pair[0] < pair[1]),
        "entries are unique and ordered: {versions:?}"
    );

    // Files on disk match the index: no unbounded growth, no temp leftovers.
    let files = snapshot_files(root.path());
    assert_eq!(files.len(), CATALOG_HISTORY_LIMIT);
    let entries_dir = std::fs::read_dir(history_dir(root.path())).unwrap();
    for entry in entries_dir {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(name == "index.json" || name.starts_with('v'), "{name}");
        assert!(!name.ends_with(".tmp"), "leaked temp file {name}");
    }

    // The oldest retained version is still a valid rollback target; the
    // evicted ones are refused as unknown.
    let oldest = versions[0];
    assert!(catalog_rollback(root.path(), "docs", Some(oldest - 1)).is_err());
    let report = catalog_rollback(root.path(), "docs", Some(oldest)).unwrap();
    assert_eq!(report.restored_from_version, oldest);
}
