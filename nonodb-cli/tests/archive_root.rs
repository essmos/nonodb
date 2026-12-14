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

fn run(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_nonodb-cli"))
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn zstd_archive_restores_and_filters_add_up() {
    let root = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let target_subsets = tempfile::tempdir().unwrap();
    let one_target = tempfile::tempdir().unwrap();
    let restore_filter_target = tempfile::tempdir().unwrap();

    for (name, counts) in [
        ("db1", [("users", 2usize), ("orders", 3)]),
        ("db2", [("events", 4usize), ("logs", 1)]),
    ] {
        let store = Store::open(root.path().join(name)).unwrap();
        for (collection_name, count) in counts {
            let collection = store
                .create_collection(collection_name, CollectionProfile::Standard)
                .unwrap();
            for index in 0..count {
                collection
                    .insert_one(json!({"name": format!("{collection_name}-{index}")}))
                    .unwrap();
            }
        }
        drop(store);
    }
    for (name, shards, docs) in [("lookup", 5usize, 20usize), ("events", 3, 9)] {
        let sharded = ShardedCollection::create(
            root.path(),
            name,
            ShardOptions {
                shards,
                map_size: 32 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        for index in 0..docs {
            sharded
                .insert_one(json!({"_id": format!("{name}-{index:04}"), "v": index}))
                .unwrap();
        }
        drop(sharded);
    }

    let report_dir = out.path().join("image");
    let plain = run(&[
        "backup",
        root.path().to_str().unwrap(),
        report_dir.to_str().unwrap(),
    ]);
    assert!(
        plain.status.success(),
        "plain backup failed: {}",
        String::from_utf8_lossy(&plain.stderr)
    );
    let report: Value =
        serde_json::from_slice(&std::fs::read(report_dir.join("backup-report.json")).unwrap())
            .unwrap();
    assert_eq!(report["compression"], Value::Null);
    assert!(report["backup_wall_seconds"].as_f64().unwrap() >= 0.0);
    assert!(report["files"].as_u64().unwrap() > 0);

    let archive = out.path().join("root.zst");
    let compressed = run(&[
        "backup",
        root.path().to_str().unwrap(),
        archive.to_str().unwrap(),
        "--compression",
        "zstd",
    ]);
    assert!(
        compressed.status.success(),
        "compressed backup failed: {}",
        String::from_utf8_lossy(&compressed.stderr)
    );
    let stderr = String::from_utf8_lossy(&compressed.stderr);
    assert!(stderr.contains("shard: lookup/shard-"), "{stderr}");
    assert!(stderr.contains("archive:"), "{stderr}");
    assert!(archive.is_file());
    let archive_report: Value = serde_json::from_slice(
        &std::fs::read(format!("{}.report.json", archive.display())).unwrap(),
    )
    .unwrap();
    assert_eq!(archive_report["compression"], "zstd");
    assert!(archive_report["archive_size_bytes"].as_u64().unwrap() > 0);
    assert!(archive_report["uncompressed_bytes"].as_u64().unwrap() > 0);
    assert!(archive_report["backup_wall_seconds"].as_f64().unwrap() >= 0.0);
    assert!(archive_report["archive_wall_seconds"].as_f64().unwrap() >= 0.0);
    assert!(!out.path().read_dir().unwrap().any(|entry| entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .starts_with(".backup-tree-")));

    // A second identical compression must stay within 5% of the first size.
    let archive2 = out.path().join("root-2.zst");
    let compressed2 = run(&[
        "backup",
        root.path().to_str().unwrap(),
        archive2.to_str().unwrap(),
        "--compression",
        "zstd",
    ]);
    assert!(compressed2.status.success());
    let size1 = std::fs::metadata(&archive).unwrap().len();
    let size2 = std::fs::metadata(&archive2).unwrap().len();
    let delta = (size1 as f64 - size2 as f64).abs() / size1.max(1) as f64;
    assert!(delta <= 0.05, "archive size delta {delta} > 5%");

    let restored = run(&[
        "restore",
        archive.to_str().unwrap(),
        target.path().to_str().unwrap(),
    ]);
    assert!(
        restored.status.success(),
        "archive restore failed: {}",
        String::from_utf8_lossy(&restored.stderr)
    );
    let mut expected = fingerprint(&report_dir);
    expected.remove(Path::new("manifest.json"));
    expected.remove(Path::new("backup-report.json"));
    assert_eq!(fingerprint(target.path()), expected);

    let full_single1 = Store::open_read_only(target.path().join("db1")).unwrap();
    assert_eq!(
        full_single1
            .collection("users")
            .unwrap()
            .count(&json!({}))
            .unwrap(),
        2
    );
    drop(full_single1);
    let full_single2 = Store::open_read_only(target.path().join("db2")).unwrap();
    assert_eq!(
        full_single2
            .collection("events")
            .unwrap()
            .count(&json!({}))
            .unwrap(),
        4
    );
    drop(full_single2);
    for (name, docs) in [("lookup", 20usize), ("events", 9)] {
        let sharded = ShardedCollection::open(target.path(), name).unwrap();
        assert_eq!(sharded.count(&json!({})).unwrap(), docs);
    }

    // Delete the source tree: archive restore must not need it.
    std::fs::remove_dir_all(root.path()).unwrap();

    for (name, args) in [
        ("db1", vec!["--db", "db1"]),
        ("db2", vec!["--db", "db2"]),
        ("lookup", vec!["--db", "lookup", "--collection", "lookup"]),
        ("events", vec!["--db", "events", "--collection", "events"]),
    ] {
        let subset_archive = out.path().join(format!("{name}.zst"));
        let mut backup_args = vec![
            "backup",
            report_dir.to_str().unwrap(),
            subset_archive.to_str().unwrap(),
            "--compression",
            "zstd",
        ];
        backup_args.extend(args.iter().copied());
        let subset = run(&backup_args);
        assert!(
            subset.status.success(),
            "subset backup {name} failed: {}",
            String::from_utf8_lossy(&subset.stderr)
        );
        let restore = run(&[
            "restore",
            subset_archive.to_str().unwrap(),
            target_subsets.path().to_str().unwrap(),
        ]);
        assert!(
            restore.status.success(),
            "subset restore {name} failed: {}",
            String::from_utf8_lossy(&restore.stderr)
        );
    }
    for (name, docs) in [("lookup", 20usize), ("events", 9)] {
        let sharded = ShardedCollection::open(target_subsets.path(), name).unwrap();
        assert_eq!(sharded.count(&json!({})).unwrap(), docs);
    }
    let subset_single1 = Store::open_read_only(target_subsets.path().join("db1")).unwrap();
    assert_eq!(
        subset_single1
            .collection("users")
            .unwrap()
            .count(&json!({}))
            .unwrap(),
        2
    );
    drop(subset_single1);
    let subset_single2 = Store::open_read_only(target_subsets.path().join("db2")).unwrap();
    assert_eq!(
        subset_single2
            .collection("events")
            .unwrap()
            .count(&json!({}))
            .unwrap(),
        4
    );
    drop(subset_single2);

    let one = run(&[
        "backup",
        report_dir.to_str().unwrap(),
        out.path().join("db1-users.zst").to_str().unwrap(),
        "--compression",
        "zstd",
        "--db",
        "db1",
        "--collection",
        "users",
    ]);
    assert!(
        one.status.success(),
        "collection backup failed: {}",
        String::from_utf8_lossy(&one.stderr)
    );
    let restore_one = run(&[
        "restore",
        out.path().join("db1-users.zst").to_str().unwrap(),
        one_target.path().to_str().unwrap(),
    ]);
    assert!(
        restore_one.status.success(),
        "collection restore failed: {}",
        String::from_utf8_lossy(&restore_one.stderr)
    );
    let restore_filter = run(&[
        "restore",
        archive.to_str().unwrap(),
        restore_filter_target.path().to_str().unwrap(),
        "--db",
        "db1",
        "--collection",
        "users",
    ]);
    assert!(
        restore_filter.status.success(),
        "restore filter failed: {}",
        String::from_utf8_lossy(&restore_filter.stderr)
    );
    let filtered_store = Store::open_read_only(restore_filter_target.path().join("db1")).unwrap();
    assert_eq!(
        filtered_store.collections().unwrap(),
        vec!["users".to_string()]
    );
    assert_eq!(
        filtered_store
            .collection("users")
            .unwrap()
            .count(&json!({}))
            .unwrap(),
        2
    );
    drop(filtered_store);

    let one_store = Store::open_read_only(one_target.path().join("db1")).unwrap();
    assert_eq!(
        one_store
            .collection("users")
            .unwrap()
            .count(&json!({}))
            .unwrap(),
        2
    );
    assert_eq!(one_store.collections().unwrap(), vec!["users".to_string()]);
}
