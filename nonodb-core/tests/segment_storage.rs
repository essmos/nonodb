use nonodb_core::columnar::{Settings, Storage};
use nonodb_core::heed::types::Bytes;
use nonodb_core::{FindQuery, Store, META_DB};
use serde_json::json;

fn ensure_sidecar(store: &Store, coll: &str, spec: &serde_json::Value) {
    store.start_group_sidecar(coll, spec).unwrap();
    for _ in 0..400 {
        let status = store.group_sidecar_status(coll, spec).unwrap();
        if status.state == "ready" {
            return;
        }
        assert_ne!(status.state, "error", "{status:?}");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    panic!("sidecar did not become ready");
}

#[test]
fn segment_storage_roundtrips_point_find_and_group_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        ..Settings::default()
    };
    {
        let store = Store::open(dir.path()).unwrap();
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        for index in 0..300 {
            coll.insert_one(json!({
                "_id": format!("id-{index:04}"),
                "g": format!("g{}", index % 4),
                "amount": index,
            }))
            .unwrap();
        }
        store.seal_columnar("docs").unwrap();
        let seg_files: Vec<_> = std::fs::read_dir(dir.path().join("seg"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert!(!seg_files.is_empty(), "no segment file was written");
        assert!(seg_files
            .iter()
            .all(|path| path.extension().unwrap() == "seg"));
        assert!(coll.find_by_key("id-0123").unwrap().is_some());
        let spec = json!({"_id": "$g", "n": {"$sum": 1}, "total": {"$sum": "$amount"}});
        ensure_sidecar(&store, "docs", &spec);
        let groups = coll
            .aggregate(&[json!({"$group": spec}), json!({"$sort": {"_id": 1}})])
            .unwrap();
        assert_eq!(groups.len(), 4);
        let spec_after_restart = json!({"_id": "$g", "n": {"$sum": 1}});
        ensure_sidecar(&store, "docs", &spec_after_restart);
        let rows = coll
            .find(&FindQuery {
                filter: json!({"g": "g1"}),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(rows.len(), 75);
    }
    let store = Store::open(dir.path()).unwrap();
    let coll = store.collection("docs").unwrap();
    assert!(coll.find_by_key("id-0123").unwrap().is_some());
    assert_eq!(
        coll.aggregate(&[
            json!({"$group": {"_id": "$g", "n": {"$sum": 1}}}),
            json!({"$sort": {"_id": 1}})
        ])
        .unwrap()
        .len(),
        4
    );
}

#[test]
fn online_migration_preserves_find_group_and_removes_lmdb_buckets() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let legacy = Settings {
        storage: Storage::Legacy,
        ..Settings::default()
    };
    let coll = store.create_columnar_collection("docs", &legacy).unwrap();
    for index in 0..700 {
        coll.insert_one(json!({"_id": format!("id-{index:04}"), "g": index % 7, "v": index}))
            .unwrap();
    }
    store.seal_columnar("docs").unwrap();
    let pipeline = vec![
        json!({"$group": {"_id": "$g", "n": {"$sum": 1}, "total": {"$sum": "$v"}}}),
        json!({"$sort": {"_id": 1}}),
    ];
    let before = coll.aggregate(&pipeline).unwrap();
    let moved = store.migrate_columnar_to_segments("docs").unwrap();
    assert!(moved > 0, "no buckets migrated");
    let spec = json!({"_id": "$g", "n": {"$sum": 1}, "total": {"$sum": "$v"}});
    ensure_sidecar(&store, "docs", &spec);
    assert_eq!(coll.aggregate(&pipeline).unwrap(), before);
    assert_eq!(coll.find_by_key("id-0345").unwrap().unwrap()["v"], 345);
    assert!(!std::fs::read_dir(dir.path().join("seg"))
        .unwrap()
        .next()
        .is_none());
    assert!(store.verify_columnar_segments("docs").unwrap() >= 1);
    drop(store);

    let store = Store::open(dir.path()).unwrap();
    let coll = store.collection("docs").unwrap();
    assert_eq!(coll.aggregate(&pipeline).unwrap(), before);
    assert_eq!(coll.find_by_key("id-0345").unwrap().unwrap()["v"], 345);
}

#[test]
fn segment_files_can_be_removed_and_registry_gc_cleans_orphans() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        ..Settings::default()
    };
    let coll = store.create_columnar_collection("docs", &settings).unwrap();
    for index in 0..50 {
        coll.insert_one(json!({"_id": format!("id-{index}"), "g": index % 2}))
            .unwrap();
    }
    store.seal_columnar("docs").unwrap();
    let seg_dir = dir.path().join("seg");
    let files: Vec<_> = std::fs::read_dir(&seg_dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert!(!files.is_empty());
    let orphan = seg_dir.join("999999-orphan.seg");
    std::fs::write(&orphan, b"orphan").unwrap();
    let removed = files[0].clone();
    std::fs::remove_file(&removed).unwrap();
    let dropped = store.gc_columnar_segments("docs").unwrap();
    assert!(dropped >= 1, "gc did not drop missing/orphan entries");
    assert!(!orphan.exists(), "orphan file was not removed");
}

#[test]
fn segment_compaction_rewrites_only_segment_files() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        ..Settings::default()
    };
    let coll = store.create_columnar_collection("docs", &settings).unwrap();
    for index in 0..200 {
        coll.insert_one(json!({"_id": format!("id-{index}"), "g": index % 3, "v": index}))
            .unwrap();
    }
    store.seal_columnar("docs").unwrap();
    let pipeline = [
        json!({"$group": {"_id": "$g", "n": {"$sum": 1}}}),
        json!({"$sort": {"_id": 1}}),
    ];
    ensure_sidecar(&store, "docs", &json!({"_id": "$g", "n": {"$sum": 1}}));
    let before = coll.aggregate(&pipeline).unwrap();
    let old: Vec<_> = std::fs::read_dir(dir.path().join("seg"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert!(!old.is_empty());
    store.compact_columnar("docs").unwrap();
    // Compaction is safe under concurrent readers; obsolete files are
    // reclaimed explicitly once no snapshot can name them.
    store.gc_columnar_segments("docs").unwrap();
    let after: Vec<_> = std::fs::read_dir(dir.path().join("seg"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert!(!after.is_empty());
    assert!(
        old.iter().all(|path| !path.exists()),
        "old segment files remain"
    );
    assert_eq!(coll.aggregate(&pipeline).unwrap(), before);
}

#[test]
fn segment_gc_for_one_collection_keeps_another_collections_live_files() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        ..Settings::default()
    };
    for name in ["docs", "other"] {
        let coll = store.create_columnar_collection(name, &settings).unwrap();
        for index in 0..80 {
            coll.insert_one(json!({"_id": format!("{name}-{index}"), "v": index}))
                .unwrap();
        }
        store.compact_columnar(name).unwrap();
    }
    let seg_dir = dir.path().join("seg");
    let before: Vec<_> = std::fs::read_dir(&seg_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert!(
        before.len() >= 2,
        "expected segment files for both collections: {before:?}"
    );
    let orphan = seg_dir.join("999999-orphan.seg");
    std::fs::write(&orphan, b"orphan").unwrap();
    store.gc_columnar_segments("docs").unwrap();
    assert!(!orphan.exists(), "orphan file was not removed");
    for path in &before {
        assert!(
            path.exists(),
            "GC of docs removed another collection's file: {path:?}"
        );
    }
    let other = store.collection("other").unwrap();
    assert_eq!(other.count(&json!({})).unwrap(), 80);
    assert_eq!(other.find_by_key("other-79").unwrap().unwrap()["v"], 79);
    let docs = store.collection("docs").unwrap();
    assert_eq!(docs.count(&json!({})).unwrap(), 80);
}

#[test]
fn segment_gc_grace_keeps_recent_unreferenced_files() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        ..Settings::default()
    };
    let coll = store.create_columnar_collection("docs", &settings).unwrap();
    coll.insert_one(json!({"_id": "a", "v": 1})).unwrap();
    store.seal_columnar("docs").unwrap();
    let orphan = dir.path().join("seg/recent-orphan.seg");
    std::fs::write(&orphan, b"orphan").unwrap();
    let kept = store
        .gc_columnar_segments_older_than("docs", std::time::Duration::from_secs(3600))
        .unwrap();
    assert_eq!(kept, 0);
    assert!(
        orphan.exists(),
        "recent unreferenced file was removed inside grace"
    );
    store
        .gc_columnar_segments_older_than("docs", std::time::Duration::ZERO)
        .unwrap();
    assert!(!orphan.exists());
}

#[test]
fn segment_compaction_retirement_grace_ignores_old_file_mtime() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        bucket_max_docs: 16,
        ..Settings::default()
    };
    let coll = store.create_columnar_collection("docs", &settings).unwrap();
    for index in 0..50 {
        coll.insert_one(json!({"_id": format!("id-{index}"), "v": index}))
            .unwrap();
    }
    store.seal_columnar("docs").unwrap();
    let seg_dir = dir.path().join("seg");
    let old_files: Vec<_> = std::fs::read_dir(&seg_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert!(!old_files.is_empty());
    let old_time = std::time::SystemTime::now() - std::time::Duration::from_secs(2 * 3600);
    for path in &old_files {
        let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        file.set_modified(old_time).unwrap();
    }
    store.compact_columnar("docs").unwrap();
    assert!(
        old_files.iter().all(|path| path.exists()),
        "compaction must not unlink files that readers may still open"
    );

    // The grace clock starts when compaction retires the file, not at its old
    // mtime, so a large grace period keeps every retired file.
    let kept = store
        .gc_columnar_segments_older_than("docs", std::time::Duration::from_secs(3600))
        .unwrap();
    assert_eq!(kept, 0);
    assert!(
        old_files.iter().all(|path| path.exists()),
        "retired file with an old mtime was removed inside the grace period"
    );

    // Unknown orphans have no retirement record and still fall back to mtime.
    let old_orphan = seg_dir.join("old-unknown-orphan.seg");
    std::fs::write(&old_orphan, b"orphan").unwrap();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&old_orphan)
        .unwrap();
    file.set_modified(old_time).unwrap();
    let removed = store
        .gc_columnar_segments_older_than("docs", std::time::Duration::from_secs(3600))
        .unwrap();
    assert_eq!(removed, 1, "old unknown orphan was not reclaimed");
    assert!(!old_orphan.exists());
    assert!(old_files.iter().all(|path| path.exists()));

    // Fresh unknown orphans stay until the grace period passes as well.
    let fresh_orphan = seg_dir.join("fresh-unknown-orphan.seg");
    std::fs::write(&fresh_orphan, b"orphan").unwrap();
    let removed = store
        .gc_columnar_segments_older_than("docs", std::time::Duration::from_secs(3600))
        .unwrap();
    assert_eq!(removed, 0);
    assert!(fresh_orphan.exists());

    // Zero grace is the explicit immediate-reclaim path.
    let removed = store
        .gc_columnar_segments_older_than("docs", std::time::Duration::ZERO)
        .unwrap();
    assert!(removed > old_files.len());
    assert!(old_files.iter().all(|path| !path.exists()));
    assert!(!fresh_orphan.exists());
    assert_eq!(coll.count(&json!({})).unwrap(), 50);
    assert_eq!(coll.find_by_key("id-49").unwrap().unwrap()["v"], 49);
}

#[test]
fn segment_flush_names_stay_unique_across_collections_and_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        bucket_max_docs: 16,
        ..Settings::default()
    };
    for name in ["docs", "other"] {
        let coll = store.create_columnar_collection(name, &settings).unwrap();
        for index in 0..40 {
            coll.insert_one(json!({"_id": format!("{name}-{index}"), "v": index}))
                .unwrap();
        }
    }
    // Seal `docs` so its files exist, then compact them and leave the retired
    // files on disk (zero-grace GC is deliberately not called yet).
    store.seal_columnar("docs").unwrap();
    store.compact_columnar("docs").unwrap();
    let retired: Vec<_> = std::fs::read_dir(dir.path().join("seg"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert!(!retired.is_empty());
    // Sealing another collection with the same bucket range must produce new
    // filenames instead of overwriting the retired deterministic names.
    store.seal_columnar("other").unwrap();
    assert!(
        retired.iter().all(|path| path.exists()),
        "new flush overwrote a retired segment file"
    );
    let docs = store.collection("docs").unwrap();
    let other = store.collection("other").unwrap();
    assert_eq!(docs.count(&json!({})).unwrap(), 40);
    assert_eq!(other.count(&json!({})).unwrap(), 40);
    assert_eq!(docs.find_by_key("docs-39").unwrap().unwrap()["v"], 39);
    assert_eq!(other.find_by_key("other-39").unwrap().unwrap()["v"], 39);
    assert!(store.verify_columnar_segments("docs").unwrap() >= 1);
    assert!(store.verify_columnar_segments("other").unwrap() >= 1);
}

#[test]
fn flush_segment_bumps_generation_for_a_preflush_reader_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let store = std::sync::Arc::new(Store::open(dir.path()).unwrap());
    let settings = Settings {
        storage: Storage::Segment,
        bucket_max_docs: 16,
        ..Settings::default()
    };
    {
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        for index in 0..40 {
            coll.insert_one(json!({"_id": format!("id-{index:04}"), "v": index}))
                .unwrap();
        }
    }
    let reader_store = std::sync::Arc::clone(&store);
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (go_tx, go_rx) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let rtxn = reader_store.read_txn().unwrap();
        let pre = nonodb_core::columnar::find(
            &rtxn,
            reader_store.env(),
            "docs",
            &FindQuery {
                limit: Some(10),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(pre.len(), 10);
        ready_tx.send(()).unwrap();
        go_rx.recv().unwrap();
        // Repopulate the segment-reader cache from the pre-flush snapshot
        // after flush cleared it, emulating a concurrent reader.
        let stale = nonodb_core::columnar::find(
            &rtxn,
            reader_store.env(),
            "docs",
            &FindQuery {
                limit: Some(10),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(stale.len(), 10);
        drop(rtxn);

        let rtxn = reader_store.read_txn().unwrap();
        let post = nonodb_core::columnar::find(
            &rtxn,
            reader_store.env(),
            "docs",
            &FindQuery {
                limit: Some(10),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            post.len(),
            10,
            "post-flush reader missed the flushed segment buckets"
        );
        let doc = nonodb_core::columnar::find_by_id(&rtxn, reader_store.env(), "docs", "id-0039")
            .unwrap()
            .expect("shifted document missing after flush");
        assert_eq!(doc["v"], json!(39));
        drop(rtxn);
    });
    ready_rx.recv().unwrap();
    store.seal_columnar("docs").unwrap();
    assert!(
        std::fs::read_dir(dir.path().join("seg"))
            .unwrap()
            .next()
            .is_some(),
        "seal did not flush a segment file"
    );
    go_tx.send(()).unwrap();
    reader.join().unwrap();
}

#[test]
fn malformed_segment_retirement_timestamp_is_conservative() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        bucket_max_docs: 16,
        ..Settings::default()
    };
    let coll = store.create_columnar_collection("docs", &settings).unwrap();
    for index in 0..40 {
        coll.insert_one(json!({"_id": format!("id-{index}"), "v": index}))
            .unwrap();
    }
    store.seal_columnar("docs").unwrap();
    let old_files: Vec<_> = std::fs::read_dir(dir.path().join("seg"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert!(!old_files.is_empty());
    store.compact_columnar("docs").unwrap();
    let old = &old_files[0];
    let relative = old
        .strip_prefix(dir.path())
        .unwrap()
        .to_string_lossy()
        .replace('\\', "/");
    {
        let mut wtxn = store.write_txn().unwrap();
        let meta = store
            .env()
            .create_database::<Bytes, Bytes>(&mut wtxn, Some(META_DB))
            .unwrap();
        meta.put(
            &mut wtxn,
            format!("seg-retired:{relative}").as_bytes(),
            b"bad-timestamp",
        )
        .unwrap();
        wtxn.commit().unwrap();
    }
    let kept = store
        .gc_columnar_segments_older_than("docs", std::time::Duration::from_secs(3600))
        .unwrap();
    assert_eq!(kept, 0);
    assert!(
        old.exists(),
        "malformed retirement metadata made a retired file immediately eligible"
    );
    let removed = store
        .gc_columnar_segments_older_than("docs", std::time::Duration::ZERO)
        .unwrap();
    assert!(removed > 0);
    assert!(!old.exists());
}

#[test]
fn idle_segment_gc_does_not_open_a_writer_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        ..Settings::default()
    };
    let coll = store.create_columnar_collection("docs", &settings).unwrap();
    coll.insert_one(json!({"_id": "a", "v": 1})).unwrap();
    store.seal_columnar("docs").unwrap();
    let generation = store.catalog_generation();
    assert_eq!(
        store
            .gc_columnar_segments_older_than("docs", std::time::Duration::from_secs(3600))
            .unwrap(),
        0
    );
    assert_eq!(
        store.catalog_generation(),
        generation,
        "idle GC must not open a writer transaction"
    );
    let fresh = dir.path().join("seg/fresh-orphan.seg");
    std::fs::write(&fresh, b"orphan").unwrap();
    assert_eq!(
        store
            .gc_columnar_segments_older_than("docs", std::time::Duration::from_secs(3600))
            .unwrap(),
        0
    );
    assert_eq!(store.catalog_generation(), generation);
    assert_eq!(store.gc_columnar_segments("docs").unwrap(), 1);
    assert!(!fresh.exists());
    assert!(store.catalog_generation() > generation);
}

#[test]
fn segment_compaction_preserves_indexes_history_and_large_rows() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        ..Settings::default()
    };
    store.create_columnar_collection("docs", &settings).unwrap();
    store.set_collection_history("docs", 10).unwrap();
    let coll = store.collection("docs").unwrap();
    coll.create_index("g", false).unwrap();
    for index in 0..120 {
        coll.insert_one(json!({
            "_id": format!("id-{index:04}"),
            "g": if index % 3 == 0 { "g0" } else if index % 3 == 1 { "g1" } else { "g2" },
            "v": index,
        }))
        .unwrap();
    }
    let large = "x".repeat(40 * 1024);
    coll.insert_one(json!({"_id": "large", "g": "g9", "payload": large}))
        .unwrap();
    store.seal_columnar("docs").unwrap();
    coll.update(
        &json!({"_id": "id-0001"}),
        &json!({"$set": {"g": "g9"}}),
        false,
    )
    .unwrap();
    coll.delete(&json!({"_id": "id-0002"}), false).unwrap();
    store.compact_columnar("docs").unwrap();
    store.gc_columnar_segments("docs").unwrap();

    assert_eq!(coll.count(&json!({})).unwrap(), 120);
    assert_eq!(
        coll.find_by_key("large").unwrap().unwrap()["payload"],
        json!(large)
    );
    assert!(coll.find_by_key("id-0002").unwrap().is_none());
    assert_eq!(coll.find_by_key("id-0001").unwrap().unwrap()["g"], "g9");
    assert_eq!(
        coll.find(&FindQuery {
            filter: json!({"g": "g1"}),
            ..Default::default()
        })
        .unwrap()
        .len(),
        39
    );
    assert_eq!(coll.history("id-0001", None, false).unwrap().len(), 2);
}

#[test]
fn group_sidecar_is_built_in_background_and_reused() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        ..Settings::default()
    };
    let coll = store.create_columnar_collection("docs", &settings).unwrap();
    for index in 0..300 {
        coll.insert_one(json!({"_id": format!("id-{index:04}"), "g": format!("g{}", index % 3), "amount": index})).unwrap();
    }
    store.seal_columnar("docs").unwrap();
    let stale = dir.path().join("colproj-0123456789abcdef-000001.bin");
    std::fs::write(&stale, b"stale projection").unwrap();
    let spec = json!({"_id": "$g", "n": {"$sum": 1}, "total": {"$sum": "$amount"}});
    let started = store.start_group_sidecar("docs", &spec).unwrap();
    assert!(started.state == "building" || started.state == "ready");
    for _ in 0..200 {
        if let Some(status) = store.group_sidecar_status("docs", &spec) {
            if status.state == "ready" {
                break;
            }
            assert_ne!(status.state, "error", "{status:?}");
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    let status = store.group_sidecar_status("docs", &spec).unwrap();
    assert_eq!(status.state, "ready");
    let out = coll.aggregate(&[json!({"$group": spec})]).unwrap();
    assert_eq!(out.len(), 3);
    assert!(nonodb_core::columnar::group_sidecar_ready(
        store.env(),
        "docs",
        &spec
    ));
    assert!(!stale.exists(), "per-bucket projection must be collected");
}

#[test]
fn group_spec_registry_is_lru_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let registry = dir.path().join("group-specs");
    std::fs::create_dir_all(&registry).unwrap();
    for index in 0..40u64 {
        let path = registry.join(format!("{index:016x}.json"));
        std::fs::write(
            &path,
            br#"{"status":{"state":"ready","done":0,"total":0,"error":null}}"#,
        )
        .unwrap();
    }
    let (removed, _) = store.gc_group_sidecars().unwrap();
    assert_eq!(removed, 8);
    assert_eq!(std::fs::read_dir(&registry).unwrap().count(), 32);

    let old = registry.join("ffffffffffffffff.json");
    std::fs::write(
        &old,
        br#"{"status":{"state":"ready","done":0,"total":0,"error":null}}"#,
    )
    .unwrap();
    let old_sidecar = dir.path().join("colproj-group-ffffffffffffffff.bin");
    std::fs::write(&old_sidecar, b"old").unwrap();
    let old_time = std::time::SystemTime::now() - std::time::Duration::from_secs(8 * 24 * 60 * 60);
    std::fs::File::options()
        .write(true)
        .open(&old)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(old_time))
        .unwrap();
    let (removed, _) = store.gc_group_sidecars().unwrap();
    assert!(removed >= 1);
    assert!(!old.exists());
    assert!(
        !old_sidecar.exists(),
        "expired group sidecar must be removed"
    );
}

#[test]
fn non_sharded_segment_group_starts_sidecar_and_never_scans_silently() {
    std::env::remove_var("NONODB_AGGREGATE_ALLOW_SCAN");
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        ..Settings::default()
    };
    let coll = store.create_columnar_collection("docs", &settings).unwrap();
    for index in 0..100 {
        coll.insert_one(json!({"_id": format!("id-{index}"), "g": index % 2, "v": index}))
            .unwrap();
    }
    store.seal_columnar("docs").unwrap();
    let spec = json!({"_id": "$g", "n": {"$sum": 1}});
    let pipeline = [json!({"$group": spec.clone()})];
    let error = coll.aggregate(&pipeline).unwrap_err();
    assert!(
        matches!(error, nonodb_core::Error::GroupSidecarNotMaterialized(_)),
        "{error}"
    );
    // Filtered plans cannot use the unfiltered sidecar.
    ensure_sidecar(&store, "docs", &spec);
    let filtered = [
        json!({"$match": {"v": {"$gt": 0}}}),
        json!({"$group": spec.clone()}),
    ];
    let error = coll.aggregate(&filtered).unwrap_err();
    assert!(error.to_string().contains("filtered"), "{error}");
    let sorted = [json!({"$sort": {"v": 1}}), json!({"$group": spec.clone()})];
    let error = coll.aggregate(&sorted).unwrap_err();
    assert!(error.to_string().contains("prefix stage"), "{error}");
    // A new unsealed row makes the sidecar unusable until it is sealed.
    coll.insert_one(json!({"_id": "new", "g": 0, "v": 1000}))
        .unwrap();
    let error = coll.aggregate(&pipeline).unwrap_err();
    assert!(error.to_string().contains("open/unsealed"), "{error}");
    store.seal_columnar("docs").unwrap();
    assert_eq!(coll.aggregate(&pipeline).unwrap().len(), 2);
}

#[test]
fn stale_building_status_is_restarted_after_process_death() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        ..Settings::default()
    };
    let coll = store.create_columnar_collection("docs", &settings).unwrap();
    for index in 0..100 {
        coll.insert_one(json!({"_id": format!("id-{index}"), "g": index % 2, "v": index}))
            .unwrap();
    }
    store.seal_columnar("docs").unwrap();
    let spec = json!({"_id": "$g", "n": {"$sum": 1}});
    ensure_sidecar(&store, "docs", &spec);
    let registry = std::fs::read_dir(dir.path().join("group-specs"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut record: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&registry).unwrap()).unwrap();
    record["status"]["state"] = json!("building");
    record["status"]["pid"] = json!(999_999_999u32);
    std::fs::write(&registry, serde_json::to_vec(&record).unwrap()).unwrap();
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let path = entry.unwrap().path();
        if path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("colproj-group-"))
        {
            std::fs::remove_file(path).unwrap();
        }
    }
    let started = store.start_group_sidecar("docs", &spec).unwrap();
    assert_eq!(started.state, "building");
    ensure_sidecar(&store, "docs", &spec);
    assert_eq!(coll.aggregate(&[json!({"$group": spec})]).unwrap().len(), 2);
}

#[test]
fn group_sidecars_are_collection_scoped_in_one_store() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let settings = Settings {
        storage: Storage::Segment,
        ..Settings::default()
    };
    let first = store
        .create_columnar_collection("first", &settings)
        .unwrap();
    let second = store
        .create_columnar_collection("second", &settings)
        .unwrap();
    for index in 0..80 {
        first
            .insert_one(json!({"_id": format!("a{index}"), "g": index % 2, "v": index}))
            .unwrap();
        second
            .insert_one(json!({"_id": format!("b{index}"), "g": index % 2, "v": index + 100}))
            .unwrap();
    }
    store.seal_columnar("first").unwrap();
    store.seal_columnar("second").unwrap();
    let spec = json!({"_id": "$g", "n": {"$sum": 1}, "total": {"$sum": "$v"}});
    ensure_sidecar(&store, "first", &spec);
    assert!(nonodb_core::columnar::group_sidecar_ready(
        store.env(),
        "first",
        &spec
    ));
    assert!(
        !nonodb_core::columnar::group_sidecar_ready(store.env(), "second", &spec),
        "first collection sidecar must not satisfy second"
    );
    let pipeline = [
        json!({"$group": spec.clone()}),
        json!({"$sort": {"_id": 1}}),
    ];
    let error = second.aggregate(&pipeline).unwrap_err();
    assert!(
        matches!(error, nonodb_core::Error::GroupSidecarNotMaterialized(_)),
        "{error}"
    );
    ensure_sidecar(&store, "second", &spec);
    let sidecars = std::fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with("colproj-group-"))
        })
        .count();
    assert_eq!(sidecars, 2, "each collection needs its own sidecar file");
}

#[test]
fn segment_compaction_migrates_raw_rows_after_threshold_change() {
    for threshold in [0usize, 64 * 1024] {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = Settings {
            storage: Storage::Segment,
            bucket_max_docs: 8,
            ..Settings::default()
        };
        let coll = store.create_columnar_collection("docs", &settings).unwrap();
        for index in 0..12 {
            coll.insert_one(json!({"_id": format!("small-{index}"), "g": index % 3, "v": index}))
                .unwrap();
        }
        let big = "x".repeat(40 * 1024);
        coll.insert_one(json!({"_id": "big-a", "g": 9, "payload": big}))
            .unwrap();
        coll.insert_one(json!({"_id": "big-b", "g": 9, "payload": big}))
            .unwrap();
        let before = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(before.raw_rows, 2, "threshold {threshold}: {before:?}");
        assert!(before.raw_bytes > 2 * 40_000, "threshold {threshold}");
        assert_eq!(
            coll.update(&json!({"_id": "big-a"}), &json!({"$set": {"v": 42}}), false,)
                .unwrap(),
            1
        );
        assert_eq!(coll.delete(&json!({"_id": "small-0"}), false).unwrap(), 1);
        drop(coll);

        store
            .set_columnar_settings(
                "docs",
                &Settings {
                    raw_row_threshold_bytes: threshold,
                    ..settings.clone()
                },
            )
            .unwrap();
        store.compact_columnar("docs").unwrap();
        store.gc_columnar_segments("docs").unwrap();
        let stats = store.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(stats.rows, 13, "threshold {threshold}: {stats:?}");
        assert_eq!(stats.raw_rows, 0, "threshold {threshold}: {stats:?}");
        assert_eq!(stats.raw_bytes, 0, "threshold {threshold}: {stats:?}");
        let verified = store.verify_columnar_segments("docs").unwrap();
        assert!(verified > 0, "threshold {threshold}: expected segments");
        let seg_files = std::fs::read_dir(dir.path().join("seg")).unwrap().count();
        assert!(seg_files > 0, "threshold {threshold}: no segment files");

        let coll = store.collection("docs").unwrap();
        assert_eq!(coll.count(&json!({})).unwrap(), 13);
        assert_eq!(coll.find_by_key("big-a").unwrap().unwrap()["v"], 42);
        assert_eq!(
            coll.find_by_key("big-b").unwrap().unwrap()["payload"],
            json!(big)
        );
        assert!(coll.find_by_key("small-0").unwrap().is_none());
        assert_eq!(
            coll.find(&FindQuery {
                filter: json!({"g": 9}),
                ..Default::default()
            })
            .unwrap()
            .len(),
            2
        );
        let spec = json!({"_id": "$g", "n": {"$sum": 1}});
        ensure_sidecar(&store, "docs", &spec);
        assert_eq!(
            coll.aggregate(&[json!({"$group": spec}), json!({"$sort": {"_id": 1}})])
                .unwrap()
                .len(),
            4
        );
        drop(coll);
        drop(store);
        let reopened = Store::open(dir.path()).unwrap();
        let coll = reopened.collection("docs").unwrap();
        assert_eq!(coll.count(&json!({})).unwrap(), 13);
        assert_eq!(
            coll.find_by_key("big-b").unwrap().unwrap()["payload"],
            json!(big)
        );
        let after = reopened.columnar_stats("docs").unwrap().unwrap();
        assert_eq!(after.raw_rows, 0);
        assert_eq!(after.raw_bytes, 0);
    }
}
