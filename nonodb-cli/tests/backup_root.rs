use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, Store};
use serde_json::{json, Value};

fn sha256(path: &Path) -> String {
    nonodb_core::verify::sha256_file(path).unwrap()
}

#[test]
fn backup_walks_mixed_root_with_readers_and_hashes_every_shard() {
    let root = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let single_root = root.path().join("app");
    let expected_counts = [("users", 2usize), ("orders", 3), ("events", 4)];
    let single = Store::open(&single_root).unwrap();
    for (name, count) in expected_counts {
        let collection = single
            .create_collection(name, CollectionProfile::Standard)
            .unwrap();
        for index in 0..count {
            collection
                .insert_one(json!({"name": format!("{name}-{index}")}))
                .unwrap();
        }
    }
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
    let fake_seg = root.path().join("lookup/shard-0000/seg");
    std::fs::create_dir_all(&fake_seg).unwrap();
    std::fs::write(fake_seg.join("0000000001-0000000002.seg"), b"seg-bytes").unwrap();
    std::fs::write(
        root.path()
            .join("lookup/shard-0000/colproj-deadbeef-0000000000000001.bin"),
        b"projection",
    )
    .unwrap();

    let stop = AtomicBool::new(false);
    let reads = AtomicU64::new(0);
    let status = std::thread::scope(|scope| {
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                assert_eq!(
                    single
                        .collection("users")
                        .unwrap()
                        .count(&json!({}))
                        .unwrap(),
                    2
                );
                assert_eq!(sharded.count(&json!({})).unwrap(), 25);
                reads.fetch_add(1, Ordering::Relaxed);
            }
        });
        let child = Command::new(env!("CARGO_BIN_EXE_nonodb-cli"))
            .arg("backup")
            .arg(root.path())
            .arg(out.path())
            .output()
            .unwrap();
        stop.store(true, Ordering::Relaxed);
        assert!(
            child.status.success(),
            "backup failed: stdout={} stderr={}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        child
    });
    assert!(status.status.success());
    assert!(reads.load(Ordering::Relaxed) > 0);
    for stream in [&status.stdout, &status.stderr] {
        let text = String::from_utf8_lossy(stream);
        assert!(
            !text.chars().any(|ch| {
                matches!(
                    ch,
                    '\u{105}'
                        | '\u{107}'
                        | '\u{119}'
                        | '\u{142}'
                        | '\u{144}'
                        | '\u{f3}'
                        | '\u{15b}'
                        | '\u{17a}'
                        | '\u{17c}'
                        | '\u{104}'
                        | '\u{106}'
                        | '\u{118}'
                        | '\u{141}'
                        | '\u{143}'
                        | '\u{d3}'
                        | '\u{15a}'
                        | '\u{179}'
                        | '\u{17b}'
                )
            }),
            "Polish diacritics in CLI output: {text}"
        );
    }

    let manifest: Value =
        serde_json::from_slice(&std::fs::read(out.path().join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["kind"], "nonodb-root-backup");
    assert_eq!(manifest["entries_total"], 2);
    assert_eq!(manifest["entries_succeeded"], 2);
    assert_eq!(manifest["failed_entries"], 0);
    assert_eq!(manifest["internal"]["policy"], "skipped");
    let skipped = manifest["internal"]["skipped"].as_array().unwrap();
    assert!(skipped.iter().any(|item| item == ".node/"));
    assert!(skipped.iter().any(|item| item == "lock.mdb"));
    let entries = manifest["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);

    let single_entry = entries
        .iter()
        .find(|entry| entry["kind"] == "single")
        .unwrap();
    assert_eq!(single_entry["documents"], 9);
    for (name, count) in expected_counts {
        let collection = single_entry["collections"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["name"] == name)
            .unwrap();
        assert_eq!(collection["documents"], count);
    }

    let sharded_entry = entries
        .iter()
        .find(|entry| entry["kind"] == "sharded")
        .unwrap();
    assert_eq!(
        sharded_entry["documents"],
        sharded.count(&json!({})).unwrap()
    );
    assert_eq!(sharded_entry["catalog_version"], 1);
    assert_eq!(sharded_entry["catalog"]["version"], 1);
    assert_eq!(sharded_entry["catalog"]["shard_count"], 10);
    let copied_catalog = nonodb_core::shard::read_catalog(&out.path().join("lookup")).unwrap();
    assert_eq!(copied_catalog.version, 1);
    assert_eq!(copied_catalog.shards.len(), 10);
    assert!(copied_catalog
        .shards
        .iter()
        .all(|shard| shard.path.starts_with("lookup/shard-")));
    nonodb_core::shard::validate(out.path(), "lookup").unwrap();
    assert_eq!(
        sharded_entry["catalog"]["sha256"].as_str().unwrap(),
        sha256(&out.path().join("lookup/catalog.json"))
    );
    let shards = sharded_entry["shards"].as_array().unwrap();
    assert_eq!(shards.len(), 10);
    assert_eq!(
        shards
            .iter()
            .map(|shard| shard["documents"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        source_shard_counts
            .iter()
            .map(|count| *count as u64)
            .collect::<Vec<_>>()
    );
    for shard in shards {
        assert_eq!(shard["catalog_version"], 1);
        let path = out
            .path()
            .join("lookup")
            .join(shard["path"].as_str().unwrap())
            .join("data.mdb");
        assert_eq!(
            shard["sha256"].as_str().unwrap(),
            sha256(&path),
            "sha mismatch for {}",
            path.display()
        );
    }
    assert!(out
        .path()
        .join("lookup/shard-0000/seg/0000000001-0000000002.seg")
        .is_file());
    assert!(out
        .path()
        .join("lookup/shard-0000/colproj-deadbeef-0000000000000001.bin")
        .is_file());
    assert!(!out.path().join("lookup/shard-0000/lock.mdb").exists());
    assert!(!out.path().join("lookup/shard-0000/.node").exists());
    let reopened = ShardedCollection::open(out.path(), "lookup").unwrap();
    assert_eq!(reopened.count(&json!({})).unwrap(), 25);
    drop(sharded);
    drop(single);
}

#[test]
fn records_failed_entries_instead_of_hardcoding_zero() {
    let root = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let single = Store::open(root.path().join("db1")).unwrap();
    let collection = single
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    collection.insert_one(json!({"ok": true})).unwrap();
    drop(single);

    let broken = ShardedCollection::create(
        root.path(),
        "broken",
        ShardOptions {
            shards: 2,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    broken.insert_one(json!({"_id": "x"})).unwrap();
    drop(broken);
    std::fs::remove_dir_all(root.path().join("broken/shard-0001")).unwrap();

    let child = Command::new(env!("CARGO_BIN_EXE_nonodb-cli"))
        .arg("backup")
        .arg(root.path())
        .arg(out.path())
        .output()
        .unwrap();
    assert!(!child.status.success());
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(out.path().join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["entries_total"], 2);
    assert_eq!(manifest["entries_succeeded"], 1);
    assert_eq!(manifest["failed_entries"], 1);
    assert_eq!(manifest["failures"][0]["name"], "broken");
    assert!(!out.path().join("broken").exists());
    assert!(out.path().join("db1/data.mdb").is_file());
}

#[cfg(unix)]
#[test]
fn backup_while_real_daemon_serves_reads() {
    use std::process::Stdio;
    use std::time::Duration;

    struct Daemon(std::process::Child);
    impl Drop for Daemon {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let exe = std::env::current_exe().unwrap();
    let mut search = exe.parent();
    let mut daemon_bin = None;
    while let Some(dir) = search {
        let candidate = dir.join("nonodb-daemon");
        if candidate.is_file() {
            daemon_bin = Some(candidate);
            break;
        }
        search = dir.parent();
    }
    let Some(daemon_bin) = daemon_bin else {
        eprintln!("skipping: nonodb-daemon is not built");
        return;
    };
    let root = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let run = tempfile::tempdir().unwrap();
    let sock = run.path().join("nonodb.sock");

    let single = Store::open(root.path().join("default")).unwrap();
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
    drop(sharded);

    let child = Command::new(&daemon_bin)
        .env("NONODB_DATA", root.path())
        .env("NONODB_SOCK", &sock)
        .env("RUST_LOG", "error")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let daemon = Daemon(child);

    let cli = env!("CARGO_BIN_EXE_nonodb-cli");
    let mut ready = false;
    for _ in 0..100 {
        if sock.exists()
            && Command::new(cli)
                .arg("--socket")
                .arg(&sock)
                .arg("ping")
                .output()
                .is_ok_and(|result| result.status.success())
        {
            ready = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(ready, "daemon did not become ready at {}", sock.display());

    let reads = AtomicU64::new(0);
    let status = std::thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..20 {
                let result = Command::new(cli)
                    .arg("--socket")
                    .arg(&sock)
                    .arg("--db")
                    .arg("default")
                    .arg("count")
                    .arg("users")
                    .output()
                    .unwrap();
                assert!(
                    result.status.success(),
                    "daemon read failed: {}",
                    String::from_utf8_lossy(&result.stderr)
                );
                reads.fetch_add(1, Ordering::Relaxed);
            }
        });
        let result = Command::new(cli)
            .arg("backup")
            .arg(root.path())
            .arg(out.path())
            .output()
            .unwrap();
        result
    });
    assert!(
        status.status.success(),
        "backup failed: {}",
        String::from_utf8_lossy(&status.stderr)
    );
    assert!(reads.load(Ordering::Relaxed) > 0);
    drop(daemon);

    let manifest: Value =
        serde_json::from_slice(&std::fs::read(out.path().join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["failed_entries"], 0);
    assert_eq!(
        manifest["entries_total"],
        manifest["entries"].as_array().unwrap().len()
    );
    let default_entry = manifest["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["name"] == "default")
        .unwrap();
    assert_eq!(default_entry["documents"], 9);
    let sharded_entry = manifest["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["kind"] == "sharded")
        .unwrap();
    assert_eq!(sharded_entry["documents"], 25);
    assert_eq!(sharded_entry["shards"].as_array().unwrap().len(), 10);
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

#[test]
fn database_scoped_sharded_backup_verify_restore_round_trip() {
    let root = tempfile::tempdir().unwrap();
    let image = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let bad = tempfile::tempdir().unwrap();
    let database_root = root.path().join("default");
    let cli = env!("CARGO_BIN_EXE_nonodb-cli");

    let single = Store::open(&database_root).unwrap();
    let audit = single
        .create_collection("audit", CollectionProfile::Standard)
        .unwrap();
    for index in 0..2 {
        audit
            .insert_one(json!({"event": format!("audit-{index}")}))
            .unwrap();
    }
    drop(single);

    let sharded = ShardedCollection::create(
        &database_root,
        "docs",
        ShardOptions {
            shards: 3,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    for index in 0..40 {
        sharded
            .insert_one(json!({"_id": format!("d{index:02}"), "n": index}))
            .unwrap();
    }
    let source_counts = sharded.count_by_shard(&json!({})).unwrap();
    let seg = database_root.join("docs/shard-0000/seg");
    std::fs::create_dir_all(&seg).unwrap();
    std::fs::write(seg.join("0000000001-0000000002.seg"), b"seg-bytes").unwrap();
    std::fs::write(
        database_root.join("docs/shard-0000/colproj-deadbeef-0000000000000001.bin"),
        b"projection",
    )
    .unwrap();
    drop(sharded);

    let backup = Command::new(cli)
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

    let manifest: Value =
        serde_json::from_slice(&std::fs::read(image.path().join("manifest.json")).unwrap())
            .unwrap();
    assert_eq!(manifest["failed_entries"], 0);
    assert_eq!(manifest["entries_total"], 1);
    let entry = &manifest["entries"][0];
    assert_eq!(entry["kind"], "database");
    assert_eq!(entry["name"], "default");
    assert_eq!(entry["documents"], 42);
    let nested = &entry["sharded"][0];
    assert_eq!(nested["name"], "docs");
    assert_eq!(nested["documents"], 40);
    assert_eq!(nested["catalog"]["shard_count"], 3);
    assert!(image.path().join("default/docs/catalog.json").is_file());
    assert!(image.path().join("default/docs/CATALOG.lock").is_file());
    assert!(image
        .path()
        .join("default/docs/shard-0000/seg/0000000001-0000000002.seg")
        .is_file());
    assert!(image
        .path()
        .join("default/docs/shard-0000/colproj-deadbeef-0000000000000001.bin")
        .is_file());
    for shard in nested["shards"].as_array().unwrap() {
        let relative = shard["path"].as_str().unwrap();
        let copied = image.path().join("default").join(relative).join("data.mdb");
        assert_eq!(shard["sha256"].as_str().unwrap(), sha256(&copied));
    }

    let verify = Command::new(cli)
        .arg("verify")
        .arg(root.path())
        .arg("--json")
        .output()
        .unwrap();
    assert!(
        verify.status.success(),
        "verify failed: {}",
        String::from_utf8_lossy(&verify.stderr)
    );
    let report: Value = serde_json::from_slice(&verify.stdout).unwrap();
    assert_eq!(report["collections"]["docs"]["documents"], 40);
    assert_eq!(report["documents"], 42);
    assert_eq!(report["sharded"]["docs"]["documents"], 40);
    let verified_shards = report["sharded"]["docs"]["shards"].as_array().unwrap();
    assert_eq!(verified_shards.len(), 3);
    for shard in verified_shards {
        let relative = shard["path"].as_str().unwrap();
        assert_eq!(
            shard["sha256"].as_str().unwrap(),
            sha256(&database_root.join(relative).join("data.mdb"))
        );
    }

    let restore = Command::new(cli)
        .arg("restore")
        .arg(image.path())
        .arg(target.path())
        .arg("--verify")
        .output()
        .unwrap();
    assert!(
        restore.status.success(),
        "restore failed: {}",
        String::from_utf8_lossy(&restore.stderr)
    );
    let restored = ShardedCollection::open(target.path().join("default"), "docs").unwrap();
    assert_eq!(restored.count(&json!({})).unwrap(), 40);
    assert_eq!(restored.count_by_shard(&json!({})).unwrap(), source_counts);
    drop(restored);
    for shard in nested["shards"].as_array().unwrap() {
        let relative = shard["path"].as_str().unwrap();
        assert_eq!(
            shard["sha256"].as_str().unwrap(),
            sha256(
                &target
                    .path()
                    .join("default")
                    .join(relative)
                    .join("data.mdb")
            )
        );
    }
    let restored_single = Store::open_read_only(target.path().join("default")).unwrap();
    assert_eq!(
        restored_single
            .collection("audit")
            .unwrap()
            .count(&json!({}))
            .unwrap(),
        2
    );
    drop(restored_single);

    let corrupt_image = bad.path().join("corrupt");
    copy_tree(image.path(), &corrupt_image);
    let corrupt_shard = corrupt_image.join("default/docs/shard-0000/data.mdb");
    let mut corrupt_bytes = std::fs::read(&corrupt_shard).unwrap();
    corrupt_bytes[0] ^= 0xff;
    std::fs::write(&corrupt_shard, corrupt_bytes).unwrap();
    let corrupt_target = bad.path().join("corrupt-target");
    std::fs::create_dir_all(&corrupt_target).unwrap();
    std::fs::write(corrupt_target.join("sentinel.txt"), b"do not touch").unwrap();
    let refused = Command::new(cli)
        .arg("restore")
        .arg(&corrupt_image)
        .arg(&corrupt_target)
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("hash_mismatch"), "{stderr}");
    assert!(stderr.contains("shard=docs/shard-0000"), "{stderr}");
    assert_eq!(
        std::fs::read(corrupt_target.join("sentinel.txt")).unwrap(),
        b"do not touch"
    );

    let missing_image = bad.path().join("missing");
    copy_tree(image.path(), &missing_image);
    std::fs::remove_dir_all(missing_image.join("default/docs/shard-0001")).unwrap();
    let missing_target = bad.path().join("missing-target");
    std::fs::create_dir_all(&missing_target).unwrap();
    let refused = Command::new(cli)
        .arg("restore")
        .arg(&missing_image)
        .arg(&missing_target)
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("missing_artifact"), "{stderr}");
    assert!(stderr.contains("shard=docs/shard-0001"), "{stderr}");

    let broken_source = bad.path().join("broken-source");
    copy_tree(root.path(), &broken_source);
    std::fs::remove_dir_all(broken_source.join("default/docs/shard-0001")).unwrap();
    let verify = Command::new(cli)
        .arg("verify")
        .arg(&broken_source)
        .arg("--json")
        .output()
        .unwrap();
    assert!(!verify.status.success());
    let stderr = String::from_utf8_lossy(&verify.stderr);
    assert!(stderr.contains("missing shard"), "{stderr}");
    assert!(stderr.contains("docs"), "{stderr}");
}
