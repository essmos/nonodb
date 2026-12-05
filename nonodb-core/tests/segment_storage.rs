use nonodb_core::columnar::{Settings, Storage};
use nonodb_core::{FindQuery, Store};
use serde_json::json;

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
        let groups = coll
            .aggregate(&[
                json!({"$group": {"_id": "$g", "n": {"$sum": 1}, "total": {"$sum": "$amount"}}}),
                json!({"$sort": {"_id": 1}}),
            ])
            .unwrap();
        assert_eq!(groups.len(), 4);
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
