//! T13b: sharded PITR contract.
//!
//! A sharded root is snapshotted as one catalog plus every shard environment at
//! a recorded head, then replayed to one timestamp across all shards. A WAL gap
//! on a single shard refuses the whole restore before the target changes, and an
//! interrupted replay resumes from its durable marker instead of serving a
//! mixed position.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nonodb_core::pitr;
use nonodb_core::shard::{ShardKey, ShardOptions, ShardedCollection};
use nonodb_core::shard_replication::{discover_shards, sorted_id_checksum};
use nonodb_core::sharded_pitr::{
    archive_shard_wals, assert_serving_safe, capture_sharded_snapshot, install_sharded_snapshot,
    read_sharded_snapshot_manifest, replay_sharded_to, restore_in_progress, restore_sharded_to,
    verify_sharded_snapshot, RestoreMarker, ShardedRestoreOptions, PITR_WAL_FULL, PITR_WAL_GAP,
    SHARDED_RESTORE_MARKER,
};
use nonodb_core::Store;
use serde_json::json;

const ORIGIN: &str = "node-a";

fn close_store(store: Store) {
    let env = store.env().clone();
    drop(store);
    env.prepare_for_closing().wait();
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn create_root(root: &Path, shards: usize) {
    let collection = ShardedCollection::create(
        root,
        "docs",
        ShardOptions {
            shards,
            map_size: 32 * 1024 * 1024,
            settings: Default::default(),
            // IDs carry `-sN`, so a round lands on a known shard.
            key: ShardKey::Suffix,
            timeseries: None,
            encryption: None,
        },
    )
    .unwrap();
    collection.close();
}

fn shard_path(root: &Path, shard: usize) -> PathBuf {
    discover_shards(root)
        .unwrap()
        .into_iter()
        .find(|location| location.shard == shard)
        .unwrap()
        .path
}

fn shard_relative(root: &Path, shard: usize) -> String {
    discover_shards(root)
        .unwrap()
        .into_iter()
        .find(|location| location.shard == shard)
        .unwrap()
        .relative
}

fn append(root: &Path, shard: usize, round: u64) {
    // The real write path: the document and its per-shard replication record
    // commit in one shard transaction.
    let collection = ShardedCollection::open_with_replication(root, "docs", ORIGIN, 1).unwrap();
    let id = format!("doc-r{round}-s{shard}");
    collection
        .insert_one(json!({"_id": id, "round": round}))
        .unwrap();
    collection.close();
}

fn shard_state(root: &Path, shard: usize) -> (u64, String) {
    let store = Store::open_read_only(shard_path(root, shard)).unwrap();
    let state = sorted_id_checksum(&store, "docs").unwrap();
    close_store(store);
    state
}

fn all_state(root: &Path, shards: usize) -> Vec<(u64, String)> {
    (0..shards).map(|shard| shard_state(root, shard)).collect()
}

fn count_files(root: &Path) -> usize {
    let mut count = 0usize;
    for entry in std::fs::read_dir(root).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            count += count_files(&entry.path());
        } else {
            count += 1;
        }
    }
    count
}

fn wal_options(root: &Path) -> ShardedRestoreOptions {
    ShardedRestoreOptions {
        wal_root: Some(root.to_path_buf()),
        allow_snapshot_only: false,
        segment_bytes: 1,
    }
}

fn archive(root: &Path) -> nonodb_core::sharded_pitr::ShardedWalArchiveReport {
    archive_shard_wals(root, &wal_options(root), 0).unwrap()
}

/// Snapshot → three shards → WAL rounds; returns `(snapshot dir, mid target)`.
fn seeded(dir: &Path, shards: usize) -> (PathBuf, u64) {
    let primary = dir.join("primary");
    let snapshot_dir = dir.join("snapshot");
    create_root(&primary, shards);
    for shard in 0..shards {
        append(&primary, shard, 0);
    }
    let report = capture_sharded_snapshot(&primary, &snapshot_dir).unwrap();
    assert_eq!(report.shards, shards);
    assert!(report.catalogs >= 1);

    std::thread::sleep(Duration::from_millis(20));
    for shard in 0..shards {
        append(&primary, shard, 1);
    }
    let mid = now_ms();
    std::thread::sleep(Duration::from_millis(20));
    for shard in 0..shards {
        append(&primary, shard, 2);
    }
    archive(&primary);
    (snapshot_dir, mid)
}

#[test]
fn snapshot_captures_catalog_and_every_shard_and_verifies() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    let snapshot = dir.path().join("snapshot");
    create_root(&primary, 3);
    for shard in 0..3 {
        append(&primary, shard, 0);
    }
    let report = capture_sharded_snapshot(&primary, &snapshot).unwrap();
    assert_eq!(report.shards, 3);
    assert_eq!(report.catalogs, 1);
    assert!(
        count_files(&snapshot) > report.shards + 1,
        "catalog + 3 shards + manifest"
    );

    let manifest = read_sharded_snapshot_manifest(&snapshot).unwrap();
    assert_eq!(manifest.shards.len(), 3);
    assert_eq!(manifest.catalogs.len(), 1);
    assert!(manifest.catalogs[0].routing_epoch >= 1);
    for shard in &manifest.shards {
        assert_eq!(shard.rows, 1);
        assert!(shard.head >= 1);
        assert!(!shard.data_sha256.is_empty());
    }
    let verify = verify_sharded_snapshot(&snapshot).unwrap();
    assert!(verify.mismatched.is_empty(), "{:?}", verify.mismatched);
    assert_eq!(verify.rows, 3);

    // Installing twice is idempotent: the second pass copies nothing new.
    let target = dir.path().join("target");
    let first = install_sharded_snapshot(&snapshot, &target, false).unwrap();
    assert!(first.copied_files > 0);
    let second = install_sharded_snapshot(&snapshot, &target, false).unwrap();
    assert_eq!(second.copied_files, 0);
    assert!(second.skipped_files > 0);
    assert_serving_safe(&target).unwrap();
}

#[test]
fn snapshot_below_data_root_is_not_rediscovered_as_a_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    create_root(&primary, 2);
    for shard in 0..2 {
        append(&primary, shard, 0);
    }
    let inside = primary.join("snapshots").join("live");
    let report = capture_sharded_snapshot(&primary, &inside).unwrap();
    assert_eq!(report.catalogs, 1);
    // The snapshot tree carries catalog.json copies; discovery must still see
    // exactly the live collection, and a second capture must not mistake the
    // first snapshot for data.
    assert_eq!(discover_shards(&primary).unwrap().len(), 2);
    assert_eq!(
        nonodb_core::shard_replication::discover_catalogs(&primary)
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn restore_to_timestamp_lands_every_shard_at_t_with_nothing_newer() {
    let dir = tempfile::tempdir().unwrap();
    let (snapshot, mid) = seeded(dir.path(), 3);
    let target = dir.path().join("target");
    let options = wal_options(&dir.path().join("primary"));
    let report = restore_sharded_to(&snapshot, &target, mid, false, &options).unwrap();
    assert!(!report.snapshot_only);
    assert_eq!(report.shards.len(), 3);
    assert!(report.applied >= 3);

    // Round 0 (snapshot) and round 1 (before T); round 2 is newer than T.
    for shard in 0..3 {
        let (rows, _) = shard_state(&target, shard);
        assert_eq!(rows, 2, "shard {shard} must stop exactly at T");
        let store = Store::open_read_only(shard_path(&target, shard)).unwrap();
        assert!(
            store.replication_after(mid, 100).unwrap().is_empty(),
            "no transaction newer than T may be applied"
        );
        close_store(store);
    }
    // Every shard is at the sequence its WAL plan predicted.
    assert_serving_safe(&target).unwrap();
}

#[test]
fn wal_gap_on_one_shard_refuses_whole_restore_and_leaves_target_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let (snapshot, _mid) = seeded(dir.path(), 3);
    let target_ms = now_ms();
    let primary = dir.path().join("primary");
    let relative = shard_relative(&primary, 1);
    let wal_dir = primary.join(&relative).join(pitr::WAL_DIR);
    let mut segments: Vec<PathBuf> = std::fs::read_dir(&wal_dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("wal"))
        .collect();
    segments.sort();
    // Drop the round-1 record from shard 1's WAL, keeping the header and the
    // later record: a real gap that only shard 1 has.
    let segment = segments.first().expect("a WAL segment");
    let raw = std::fs::read_to_string(segment).unwrap();
    let mut kept = String::new();
    for (index, line) in raw.lines().enumerate() {
        if index == 0 {
            kept.push_str(line);
            kept.push('\n');
            continue;
        }
        let record: serde_json::Value = serde_json::from_str(line).unwrap();
        if record["txn"]["seq"].as_u64() == Some(2) {
            continue;
        }
        kept.push_str(line);
        kept.push('\n');
    }
    std::fs::write(segment, kept).unwrap();

    let target = dir.path().join("target");
    let options = wal_options(&primary);
    let error = restore_sharded_to(&snapshot, &target, target_ms, false, &options).unwrap_err();
    assert_eq!(error.code, PITR_WAL_GAP);
    assert_eq!(error.shard.as_deref(), Some("default/docs/1"), "{error}");
    assert!(error.expected.is_some() && error.found.is_some());
    assert!(
        !target.exists(),
        "a gap must refuse before the snapshot is installed"
    );
}

#[test]
fn interrupted_replay_resumes_and_matches_uninterrupted_restore() {
    let dir = tempfile::tempdir().unwrap();
    let (snapshot, mid) = seeded(dir.path(), 3);
    let primary = dir.path().join("primary");
    let options = wal_options(&primary);
    let uninterrupted = dir.path().join("uninterrupted");
    restore_sharded_to(&snapshot, &uninterrupted, mid, false, &options).unwrap();
    let expected = all_state(&uninterrupted, 3);

    // Install the snapshot, apply only shard 0, then leave the durable marker
    // exactly as a crash between two shards would.
    let resumed_root = dir.path().join("resumed");
    install_sharded_snapshot(&snapshot, &resumed_root, false).unwrap();
    let manifest = read_sharded_snapshot_manifest(&snapshot).unwrap();
    let relative = shard_relative(&resumed_root, 0);
    let store = Store::open(resumed_root.join(&relative)).unwrap();
    pitr::replay_to(&store, primary.join(&relative).join(pitr::WAL_DIR), mid).unwrap();
    close_store(store);
    let marker = RestoreMarker {
        target_ms: mid,
        snapshot_created_at_ms: Some(manifest.created_at_ms),
        started_at_ms: now_ms(),
        updated_at_ms: now_ms(),
        shards_done: vec!["default/docs/0".into()],
    };
    std::fs::write(
        resumed_root.join(SHARDED_RESTORE_MARKER),
        serde_json::to_vec(&marker).unwrap(),
    )
    .unwrap();
    assert!(restore_in_progress(&resumed_root).unwrap().is_some());
    assert_eq!(
        assert_serving_safe(&resumed_root).unwrap_err().code,
        "pitr_restore_in_progress"
    );

    let report = replay_sharded_to(&resumed_root, mid, &options).unwrap();
    assert!(report.resumed);
    assert_eq!(all_state(&resumed_root, 3), expected);
    assert!(restore_in_progress(&resumed_root).unwrap().is_none());
    assert_serving_safe(&resumed_root).unwrap();
}

#[test]
fn catalog_snapshot_mismatch_is_refused_rather_than_installed() {
    let dir = tempfile::tempdir().unwrap();
    let (snapshot, _mid) = seeded(dir.path(), 2);
    let broken = dir.path().join("broken");
    copy_tree(&snapshot, &broken);
    let catalog = broken.join("docs").join("catalog.json");
    let mut bytes = std::fs::read(&catalog).unwrap();
    bytes.extend_from_slice(b"\n");
    std::fs::write(&catalog, bytes).unwrap();
    let verify = verify_sharded_snapshot(&broken).unwrap();
    assert!(!verify.mismatched.is_empty());
    let target = dir.path().join("target");
    let error = install_sharded_snapshot(&broken, &target, false).unwrap_err();
    assert_eq!(error.code, "pitr_snapshot_corrupt", "{error}");
    assert!(!target.join("docs").join("catalog.json").is_file());
}

#[test]
fn archive_enforces_one_global_wal_budget_for_all_shards() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    create_root(&primary, 3);
    for shard in 0..3 {
        append(&primary, shard, 0);
    }
    let options = wal_options(&primary);
    let report = archive_shard_wals(&primary, &options, 0).unwrap();
    assert_eq!(report.shards.len(), 3);
    assert_eq!(report.appended, 3);
    assert!(report.bytes > 0);

    let error = archive_shard_wals(&primary, &options, 1).unwrap_err();
    assert_eq!(error.code, PITR_WAL_FULL);
    assert_eq!(error.database.as_deref(), Some("default"));
    assert!(error.message.contains("budget"), "{}", error.message);
}

fn copy_tree(source: &Path, target: &Path) {
    std::fs::create_dir_all(target).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let from = entry.path();
        let to = target.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&from, &to);
        } else {
            std::fs::copy(&from, &to).unwrap();
        }
    }
}
