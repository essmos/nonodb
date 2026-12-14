use std::fs::OpenOptions;
use std::io::Write;

use nonodb_core::heed::types::Bytes;
use nonodb_core::heed::{CompactionOption, Database, EnvOpenOptions};
use nonodb_core::{verify_backup, verify_data_dir, BackupManifest, Store, MAX_DBS};
use serde_json::{json, Value};
use tempfile::tempdir;

fn fixture() -> (tempfile::TempDir, tempfile::TempDir) {
    let data = tempdir().unwrap();
    let backup = tempdir().unwrap();
    let store = Store::open_with_map_size(data.path(), 16 * 1024 * 1024).unwrap();
    let _ = store.collection("users").unwrap();
    store.set_collection_ttl("users", Some(3600)).unwrap();
    store.set_collection_history("users", 5).unwrap();
    let users = store.collection("users").unwrap();
    users
        .insert_one(
            json!({"_id": "u1", "grp": "a", "age": 30, "bio": "Rust developer", "embedding": [1.0, 0.0]}),
        )
        .unwrap();
    users
        .insert_one(
            json!({"_id": "u2", "grp": "a", "age": 42, "bio": "Go developer", "embedding": [0.0, 1.0]}),
        )
        .unwrap();
    users
        .insert_one(
            json!({"_id": "u3", "grp": "b", "age": 25, "bio": "Rust and SQL", "embedding": [0.9, 0.1]}),
        )
        .unwrap();
    users
        .create_index_fields(&["grp".into(), "age".into()], false, &[])
        .unwrap();
    users.create_index("age", false).unwrap();
    users.create_text_index("bio").unwrap();
    users.create_fuzzy_index("bio").unwrap();
    users
        .create_vector_index("embedding", 2, nonodb_core::VectorMetric::Cosine)
        .unwrap();
    users
        .update(&json!({"_id": "u1"}), &json!({"$inc": {"age": 1}}), false)
        .unwrap();

    let rtxn = store.read_txn().unwrap();
    let sidecars = users.search_sidecar_files_in(&rtxn).unwrap();
    rtxn.commit().unwrap();
    for relative in sidecars {
        let from = data.path().join(&relative);
        let to = backup.path().join(&relative);
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::copy(from, to).unwrap();
    }

    let out = backup.path().join("data.mdb");
    store
        .copy_to_file(&out, CompactionOption::Enabled)
        .unwrap()
        .sync_all()
        .unwrap();
    let manifest = BackupManifest::from_backup(backup.path(), data.path()).unwrap();
    nonodb_core::verify::write_manifest(backup.path(), &manifest).unwrap();
    let closing = store.env().clone().prepare_for_closing();
    drop(users);
    drop(store);
    closing.wait();
    (data, backup)
}

#[test]
fn backup_manifest_and_deep_verification_succeed() {
    let (data, backup) = fixture();
    let report = verify_data_dir(data.path()).unwrap();
    assert_eq!(report.schema_version, 1);
    assert_eq!(report.documents, 3);
    assert_eq!(report.collections["users"].indexes.len(), 2);
    assert_eq!(report.collections["users"].text_indexes, vec!["bio"]);
    assert_eq!(report.collections["users"].fuzzy_indexes, vec!["bio"]);
    assert_eq!(
        report.collections["users"].vector_indexes,
        vec!["embedding"]
    );
    assert_eq!(report.vector_indexes, 1);
    assert!(report.history_entries >= 4);
    assert!(report.ttl_entries >= 3);

    let checked = verify_backup(backup.path()).unwrap();
    assert_eq!(checked.report.documents, report.documents);
    assert_eq!(checked.report.bytes, report.bytes);
    assert_eq!(
        checked.report.secondary_index_entries,
        report.secondary_index_entries
    );
    assert_eq!(
        checked.manifest.sha256,
        nonodb_core::verify::sha256_file(backup.path().join("data.mdb")).unwrap()
    );
}

fn rewrite_doc(data: &std::path::Path, id: &str, mutate: impl FnOnce(&mut Value)) {
    let env = unsafe { EnvOpenOptions::new().max_dbs(MAX_DBS).open(data).unwrap() };
    let mut wtxn = env.write_txn().unwrap();
    let db: Database<Bytes, Bytes> = env.open_database(&wtxn, Some("users")).unwrap().unwrap();
    let raw = db.get(&wtxn, id.as_bytes()).unwrap().unwrap();
    let mut doc: Value = serde_json::from_slice(raw).unwrap();
    mutate(&mut doc);
    db.put(&mut wtxn, id.as_bytes(), &serde_json::to_vec(&doc).unwrap())
        .unwrap();
    wtxn.commit().unwrap();
    let closing = env.clone().prepare_for_closing();
    drop(env);
    closing.wait();
}

fn put_raw_doc(data: &std::path::Path, id: &str, raw: &[u8]) {
    let env = unsafe { EnvOpenOptions::new().max_dbs(MAX_DBS).open(data).unwrap() };
    let mut wtxn = env.write_txn().unwrap();
    let db: Database<Bytes, Bytes> = env.open_database(&wtxn, Some("users")).unwrap().unwrap();
    db.put(&mut wtxn, id.as_bytes(), raw).unwrap();
    wtxn.commit().unwrap();
    let closing = env.clone().prepare_for_closing();
    drop(env);
    closing.wait();
}

#[test]
fn stale_document_index_entry_is_detected() {
    let (data, _backup) = fixture();
    rewrite_doc(data.path(), "u1", |doc| doc["age"] = json!(99));

    let err = verify_data_dir(data.path()).unwrap_err().to_string();
    assert!(
        err.contains("stale entry") || err.contains("missing entry") || err.contains("expected"),
        "{err}"
    );
}

#[test]
fn missing_segment_sidecar_is_detected() {
    let (data, _backup) = fixture();
    let search = data.path().join("search");
    let segment = walk_files(&search)
        .into_iter()
        .find(|path| path.extension().is_some_and(|ext| ext == "seg"))
        .expect("segment sidecar");
    std::fs::remove_file(segment).unwrap();

    let err = verify_data_dir(data.path()).unwrap_err().to_string();
    assert!(err.contains("segment"), "{err}");
}

fn walk_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(walk_files(&path));
        } else {
            out.push(path);
        }
    }
    out
}

#[test]
fn invalid_json_document_is_detected() {
    let (data, _backup) = fixture();
    put_raw_doc(data.path(), "bad", b"{not-json");

    let err = verify_data_dir(data.path()).unwrap_err().to_string();
    assert!(err.contains("invalid JSON"), "{err}");
}

#[test]
fn manifest_checksum_and_size_are_enforced() {
    let (_data, backup) = fixture();
    let path = backup.path().join("data.mdb");
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(b"x").unwrap();
    drop(file);

    let err = verify_backup(backup.path()).unwrap_err().to_string();
    assert!(err.contains("size mismatch"), "{err}");
}

#[test]
fn manifest_hash_mismatch_is_detected() {
    let (_data, backup) = fixture();
    let manifest_path = backup.path().join("manifest.json");
    let mut manifest: Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    manifest["sha256"] = json!("00".repeat(32));
    std::fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();

    let err = verify_backup(backup.path()).unwrap_err().to_string();
    assert!(err.contains("checksum mismatch"), "{err}");
}

/// A database that owns a nested sharded collection registers it in its META
/// registry. Capture and deep verification must treat that name as a sharded
/// collection (its own `sharded` entry), not as a plain LMDB database of this
/// environment: resolving it as a plain collection would either try to create
/// it on a read-only copy (`lmdb: Permission denied`) or report a false
/// `collection ... is registered but missing`.
#[test]
fn nested_sharded_database_capture_and_verify_skip_registered_shards() {
    use nonodb_core::backup_tree::image_for_database_with;
    use nonodb_core::shard::{ShardOptions, ShardedCollection};

    let data = tempdir().unwrap();
    let out = tempdir().unwrap();
    let store = Store::open_with_map_size(data.path(), 16 * 1024 * 1024).unwrap();
    let docs = ShardedCollection::create(
        data.path(),
        "docs",
        ShardOptions {
            shards: 3,
            map_size: 16 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    for i in 0..30 {
        docs.insert_one(json!({"_id": format!("d-{i:03}"), "n": i}))
            .unwrap();
    }
    store.register_sharded("docs", docs.catalog()).unwrap();
    store
        .collection("users")
        .unwrap()
        .insert_one(json!({"_id": "u1"}))
        .unwrap();

    // Capture through the already-open handles, exactly like the daemon's
    // scheduled sharded job. A second read-only open of the source env is
    // refused by heed, so the copier must reuse the handles it owns.
    let database_root = std::fs::canonicalize(data.path()).unwrap();
    let copier = |from: &std::path::Path, to: &std::path::Path| -> Result<(), String> {
        let from_abs = std::fs::canonicalize(from).map_err(|e| e.to_string())?;
        if from_abs == database_root {
            let file = store
                .copy_to_file(to, CompactionOption::Enabled)
                .map_err(|e| e.to_string())?;
            return file.sync_all().map_err(|e| e.to_string());
        }
        for shard in 0..3 {
            let path = docs.shard_dir(shard).ok_or("missing shard dir")?;
            if std::fs::canonicalize(&path).map_err(|e| e.to_string())? == from_abs {
                return docs.copy_shard_to(shard, to).map_err(|e| e.to_string());
            }
        }
        Err(format!("env_not_open path={}", from.display()))
    };
    let manifest =
        image_for_database_with(data.path(), out.path(), "default", false, Some(&copier)).unwrap();
    let entry = &manifest["entries"][0];
    let local = entry["collections"].as_array().unwrap();
    assert_eq!(
        local.len(),
        1,
        "the sharded registry name is not a local collection"
    );
    assert_eq!(local[0]["name"], "users");
    assert_eq!(local[0]["documents"], 1);
    assert_eq!(entry["documents"], 31, "local + sharded documents");
    let sharded = entry["sharded"].as_array().unwrap();
    assert_eq!(sharded.len(), 1);
    assert_eq!(sharded[0]["documents"], 30);
    assert_eq!(sharded[0]["shards"].as_array().unwrap().len(), 3);

    let closing = store.env().clone().prepare_for_closing();
    drop(docs);
    drop(store);
    closing.wait();

    // The staged root still carries the sharded registry entry; verification
    // must merge the catalog from disk instead of reporting it missing.
    let staged = out.path().join("default");
    let report = verify_data_dir(&staged).unwrap();
    assert_eq!(report.collections["users"].documents, 1);
    assert!(report.sharded.contains_key("docs"));
    assert_eq!(report.documents, 31);

    // Skipping the registry name must not hide a registered sharded collection
    // whose catalog is actually gone.
    std::fs::remove_file(staged.join("docs/catalog.json")).unwrap();
    let error = verify_data_dir(&staged).unwrap_err().to_string();
    assert!(
        error.contains("registered as sharded but its catalog.json is missing"),
        "unexpected error: {error}"
    );
}
