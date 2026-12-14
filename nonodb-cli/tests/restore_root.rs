use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, Store};
use serde_json::{json, Value};

fn sha256(path: &Path) -> String {
    nonodb_core::verify::sha256_file(path).unwrap()
}

fn walk_files(root: &Path, base: &Path, out: &mut BTreeMap<PathBuf, String>) {
    for entry in std::fs::read_dir(root).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if entry.file_type().unwrap().is_dir() {
            walk_files(&path, base, out);
        } else {
            out.insert(
                path.strip_prefix(base).unwrap().to_path_buf(),
                sha256(&path),
            );
        }
    }
}

fn fingerprint(root: &Path) -> BTreeMap<PathBuf, String> {
    let mut out = BTreeMap::new();
    walk_files(root, root, &mut out);
    out
}

fn copy_tree(source: &Path, target: &Path) {
    std::fs::create_dir_all(target).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let to = target.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).unwrap();
        }
    }
}

fn run_restore(image: &Path, target: &Path, extra: &[&str]) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nonodb-cli"));
    command.arg("restore").arg(image).arg(target);
    command.args(extra);
    command.output().unwrap()
}

fn assert_untouched(target: &Path, before: &BTreeMap<PathBuf, String>, label: &str) {
    assert_eq!(
        fingerprint(target),
        *before,
        "{label}: target changed; files: {:?}",
        fingerprint(target).keys().collect::<Vec<_>>()
    );
    assert!(
        !std::fs::read_dir(target).unwrap().any(|entry| entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".restore-staging-")),
        "{label}: staging directory left behind"
    );
}

#[test]
fn restores_whole_root_all_or_nothing() {
    let root = tempfile::tempdir().unwrap();
    let image = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let bad = tempfile::tempdir().unwrap();
    let only_target = tempfile::tempdir().unwrap();

    let single = Store::open(root.path().join("app")).unwrap();
    for (name, count) in [("users", 2usize), ("orders", 3), ("events", 4)] {
        let collection = single
            .create_collection(name, CollectionProfile::Standard)
            .unwrap();
        for index in 0..count {
            collection
                .insert_one(json!({"name": format!("{name}-{index}")}))
                .unwrap();
        }
    }
    drop(single);
    let sharded = ShardedCollection::create(
        root.path(),
        "lookup",
        ShardOptions {
            shards: 10,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    for index in 0..25 {
        sharded
            .insert_one(json!({"_id": format!("doc-{index:04}"), "v": index}))
            .unwrap();
    }
    let source_shard_counts = sharded.count_by_shard(&json!({})).unwrap();
    let seg = root.path().join("lookup/shard-0000/seg");
    std::fs::create_dir_all(&seg).unwrap();
    std::fs::write(seg.join("0000000001-0000000002.seg"), b"seg-bytes").unwrap();
    std::fs::write(
        root.path()
            .join("lookup/shard-0000/colproj-deadbeef-0000000000000001.bin"),
        b"projection",
    )
    .unwrap();
    drop(sharded);

    let backup = Command::new(env!("CARGO_BIN_EXE_nonodb-cli"))
        .arg("backup")
        .arg(root.path())
        .arg(image.path())
        .output()
        .unwrap();
    assert!(
        backup.status.success(),
        "backup failed: {}",
        String::from_utf8_lossy(&backup.stderr)
    );

    let image_files = fingerprint(image.path());
    let restored = run_restore(image.path(), target.path(), &[]);
    assert!(
        restored.status.success(),
        "restore failed: {}",
        String::from_utf8_lossy(&restored.stderr)
    );
    let mut expected = image_files.clone();
    expected.remove(Path::new("manifest.json"));
    expected.remove(Path::new("backup-report.json"));
    assert_eq!(fingerprint(target.path()), expected);
    assert!(!target.path().join("manifest.json").exists());

    let before_second = fingerprint(target.path());
    let second = run_restore(image.path(), target.path(), &[]);
    assert!(
        second.status.success(),
        "second restore failed: {}",
        String::from_utf8_lossy(&second.stderr)
    );
    assert!(
        String::from_utf8_lossy(&second.stderr).contains("0 changed files"),
        "second restore did not report zero changes: {}",
        String::from_utf8_lossy(&second.stderr)
    );
    assert_eq!(fingerprint(target.path()), before_second);

    let restored_single = Store::open_read_only(target.path().join("app")).unwrap();
    for (name, count) in [("users", 2usize), ("orders", 3), ("events", 4)] {
        assert_eq!(
            restored_single
                .collection(name)
                .unwrap()
                .count(&json!({}))
                .unwrap(),
            count
        );
    }
    drop(restored_single);
    let restored_sharded = ShardedCollection::open(target.path(), "lookup").unwrap();
    assert_eq!(restored_sharded.count(&json!({})).unwrap(), 25);
    assert_eq!(
        restored_sharded.count_by_shard(&json!({})).unwrap(),
        source_shard_counts
    );
    drop(restored_sharded);

    let only = run_restore(image.path(), only_target.path(), &["--only", "lookup"]);
    assert!(
        only.status.success(),
        "subset restore failed: {}",
        String::from_utf8_lossy(&only.stderr)
    );
    assert!(only_target.path().join("lookup/catalog.json").is_file());
    assert!(!only_target.path().join("app").exists());
    let only_sharded = ShardedCollection::open(only_target.path(), "lookup").unwrap();
    assert_eq!(only_sharded.count(&json!({})).unwrap(), 25);

    let bad_target = bad.path().join("target");
    std::fs::create_dir_all(&bad_target).unwrap();
    std::fs::write(bad_target.join("sentinel.txt"), b"do not touch").unwrap();
    let before_bad = fingerprint(&bad_target);

    let missing_seg_image = bad.path().join("missing-seg");
    copy_tree(image.path(), &missing_seg_image);
    std::fs::remove_file(missing_seg_image.join("lookup/shard-0000/seg/0000000001-0000000002.seg"))
        .unwrap();
    let result = run_restore(&missing_seg_image, &bad_target, &[]);
    assert!(!result.status.success());
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(stderr.contains("missing_artifact"), "{stderr}");
    assert!(stderr.contains("entry=lookup"), "{stderr}");
    assert!(stderr.contains("shard=shard-0000"), "{stderr}");
    assert!(stderr.contains("seg/0000000001-0000000002.seg"), "{stderr}");
    assert_untouched(&bad_target, &before_bad, "missing seg");

    let missing_shard_image = bad.path().join("missing-shard");
    copy_tree(image.path(), &missing_shard_image);
    std::fs::remove_dir_all(missing_shard_image.join("lookup/shard-0000")).unwrap();
    let result = run_restore(&missing_shard_image, &bad_target, &[]);
    assert!(!result.status.success());
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(stderr.contains("missing_artifact"), "{stderr}");
    assert!(stderr.contains("entry=lookup"), "{stderr}");
    assert!(stderr.contains("shard=shard-0000"), "{stderr}");
    assert!(stderr.contains("shard-0000/data.mdb"), "{stderr}");
    assert_untouched(&bad_target, &before_bad, "missing shard");

    let bad_hash_image = bad.path().join("bad-hash");
    copy_tree(image.path(), &bad_hash_image);
    std::fs::write(
        bad_hash_image.join("lookup/shard-0000/seg/0000000001-0000000002.seg"),
        b"tampered!",
    )
    .unwrap();
    let result = run_restore(&bad_hash_image, &bad_target, &[]);
    assert!(!result.status.success());
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(stderr.contains("hash_mismatch"), "{stderr}");
    assert!(stderr.contains("entry=lookup"), "{stderr}");
    assert!(stderr.contains("shard=shard-0000"), "{stderr}");
    assert_untouched(&bad_target, &before_bad, "bad hash");

    let manifest: Value =
        serde_json::from_slice(&std::fs::read(image.path().join("manifest.json")).unwrap())
            .unwrap();
    let sharded_entry = manifest["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["name"] == "lookup")
        .unwrap();
    assert_eq!(sharded_entry["shards"].as_array().unwrap().len(), 10);
}

fn build_sharded_image(root: &Path, image: &Path, shards: usize) {
    let collection = ShardedCollection::create(
        root,
        "lookup",
        ShardOptions {
            shards,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    for index in 0..(shards * 5) {
        collection
            .insert_one(json!({"_id": format!("doc-{index:04}"), "v": index}))
            .unwrap();
    }
    drop(collection);
    let backup = Command::new(env!("CARGO_BIN_EXE_nonodb-cli"))
        .arg("backup")
        .arg(root)
        .arg(image)
        .output()
        .unwrap();
    assert!(
        backup.status.success(),
        "backup failed: {}",
        String::from_utf8_lossy(&backup.stderr)
    );
}

fn expected_image(image: &Path) -> BTreeMap<PathBuf, String> {
    let mut expected = fingerprint(image);
    expected.remove(Path::new("manifest.json"));
    expected.remove(Path::new("backup-report.json"));
    expected
}

#[test]
fn restore_rejects_mismatched_catalog_version_and_shard_set() {
    let root = tempfile::tempdir().unwrap();
    let image = tempfile::tempdir().unwrap();
    let bad = tempfile::tempdir().unwrap();
    build_sharded_image(root.path(), image.path(), 3);

    let bad_version = bad.path().join("bad-version");
    copy_tree(image.path(), &bad_version);
    let manifest_path = bad_version.join("manifest.json");
    let mut manifest: Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let entry = manifest["entries"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|entry| entry["name"] == "lookup")
        .unwrap();
    entry["catalog_version"] = json!(99);
    entry["catalog"]["version"] = json!(99);
    for shard in entry["shards"].as_array_mut().unwrap() {
        shard["catalog_version"] = json!(99);
    }
    std::fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();

    let target = bad.path().join("target");
    std::fs::create_dir_all(&target).unwrap();
    std::fs::write(target.join("sentinel.txt"), b"do not touch").unwrap();
    let before = fingerprint(&target);
    let result = run_restore(&bad_version, &target, &[]);
    assert!(!result.status.success());
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(stderr.contains("catalog_mismatch"), "{stderr}");
    assert!(stderr.contains("entry=lookup"), "{stderr}");
    assert!(stderr.contains("field=version"), "{stderr}");
    assert!(stderr.contains("expected=99"), "{stderr}");
    assert_untouched(&target, &before, "catalog version mismatch");

    let bad_set = bad.path().join("bad-shard-set");
    copy_tree(image.path(), &bad_set);
    let manifest_path = bad_set.join("manifest.json");
    let mut manifest: Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let entry = manifest["entries"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|entry| entry["name"] == "lookup")
        .unwrap();
    entry["shards"].as_array_mut().unwrap().pop();
    std::fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();

    let result = run_restore(&bad_set, &target, &[]);
    assert!(!result.status.success());
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(stderr.contains("shard_set_mismatch"), "{stderr}");
    assert!(stderr.contains("entry=lookup"), "{stderr}");
    assert!(stderr.contains("field=shards"), "{stderr}");
    assert_untouched(&target, &before, "shard set mismatch");
}

#[test]
fn restore_cleans_and_recovers_interrupted_staging() {
    let root = tempfile::tempdir().unwrap();
    let image = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    build_sharded_image(root.path(), image.path(), 2);

    // Simulate a crash after the old entry was moved aside but before the
    // staged copy was renamed into place.
    let stale = target.path().join(".restore-staging-999999-1234");
    let old = stale.join("old-lookup");
    std::fs::create_dir_all(&old).unwrap();
    std::fs::write(old.join("partial.txt"), b"interrupted").unwrap();
    std::fs::create_dir_all(stale.join("lookup/shard-0000")).unwrap();
    std::fs::write(stale.join("lookup/shard-0000/data.mdb"), b"half staged").unwrap();

    let result = run_restore(image.path(), target.path(), &["--force"]);
    assert!(
        result.status.success(),
        "restore failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(fingerprint(target.path()), expected_image(image.path()));
    assert!(!stale.exists(), "stale staging directory was not removed");
    let restored = ShardedCollection::open(target.path(), "lookup").unwrap();
    assert_eq!(restored.count(&json!({})).unwrap(), 10);
}
