//! T13b CLI surface: sharded snapshot, WAL archiving, verify and restore to
//! one timestamp across every shard.

use std::path::Path;
use std::process::{Command, Output};

use nonodb_core::shard::{ShardKey, ShardOptions, ShardedCollection};
use nonodb_core::shard_replication::{discover_shards, sorted_id_checksum};
use nonodb_core::Store;
use serde_json::{json, Value};

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nonodb-cli"))
        .args(args)
        .output()
        .unwrap()
}

fn json_output(output: &Output) -> Value {
    assert!(
        output.status.success(),
        "cli failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("cli --json output")
}

fn close_store(store: Store) {
    let env = store.env().clone();
    drop(store);
    env.prepare_for_closing().wait();
}

fn create_root(root: &Path, shards: usize) {
    let collection = ShardedCollection::create(
        root,
        "docs",
        ShardOptions {
            shards,
            map_size: 32 * 1024 * 1024,
            settings: Default::default(),
            key: ShardKey::Suffix,
            timeseries: None,
            encryption: None,
        },
    )
    .unwrap();
    collection.close();
}

fn insert(root: &Path, shard: usize, round: u64) {
    let collection = ShardedCollection::open_with_replication(root, "docs", "node-a", 1).unwrap();
    let id = format!("cli-r{round}-s{shard}");
    collection
        .insert_one(json!({"_id": id, "round": round}))
        .unwrap();
    collection.close();
}

fn shard_rows(root: &Path) -> Vec<u64> {
    let mut rows = Vec::new();
    for location in discover_shards(root).unwrap() {
        let store = Store::open_read_only(&location.path).unwrap();
        let (count, _) = sorted_id_checksum(&store, "docs").unwrap();
        close_store(store);
        rows.push(count);
    }
    rows
}

#[test]
fn cli_snapshots_archives_and_restores_every_shard_to_one_timestamp() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    let snapshot = dir.path().join("snapshot");
    let target = dir.path().join("target");
    create_root(&primary, 2);
    insert(&primary, 0, 0);
    insert(&primary, 1, 0);

    let source = primary.to_str().unwrap();
    let out = snapshot.to_str().unwrap();
    let report = json_output(&run(&[
        "shard-replication",
        "snapshot",
        "--source",
        source,
        "--out",
        out,
        "--json",
    ]));
    assert_eq!(report["shards"], 2);
    assert_eq!(report["catalogs"], 1);

    let verify = json_output(&run(&[
        "shard-replication",
        "verify-snapshot",
        "--snapshot",
        out,
        "--json",
    ]));
    assert_eq!(verify["shards"], 2);
    assert!(verify["mismatched"].as_array().unwrap().is_empty());

    insert(&primary, 0, 1);
    insert(&primary, 1, 1);
    let archive = json_output(&run(&[
        "shard-replication",
        "wal-archive",
        "--root",
        source,
        "--json",
    ]));
    assert_eq!(archive["shards"].as_array().unwrap().len(), 2);
    // The archive copies the whole shard log: round 0 is snapshot-covered but
    // harmless, and pruning removes it once the snapshot is retained.
    assert_eq!(archive["appended"], 4);

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let target_arg = target.to_str().unwrap();
    let restore = json_output(&run(&[
        "shard-replication",
        "restore",
        "--snapshot",
        out,
        "--target",
        target_arg,
        "--to",
        &now.to_string(),
        "--wal-root",
        source,
        "--json",
    ]));
    assert_eq!(restore["shards"].as_array().unwrap().len(), 2);
    assert_eq!(restore["snapshot_only"], false);
    assert_eq!(shard_rows(&target), vec![2, 2]);
    assert_eq!(shard_rows(&target), shard_rows(&primary));

    let status = json_output(&run(&[
        "shard-replication",
        "restore-status",
        "--root",
        target_arg,
        "--json",
    ]));
    assert_eq!(status["in_progress"], false);
}

#[test]
fn cli_restore_refuses_before_installing_on_a_wal_gap() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    let snapshot = dir.path().join("snapshot");
    let target = dir.path().join("target");
    create_root(&primary, 2);
    insert(&primary, 0, 0);
    insert(&primary, 1, 0);
    let source = primary.to_str().unwrap();
    let out = snapshot.to_str().unwrap();
    json_output(&run(&[
        "shard-replication",
        "snapshot",
        "--source",
        source,
        "--out",
        out,
        "--json",
    ]));
    insert(&primary, 0, 1);
    insert(&primary, 1, 1);
    insert(&primary, 0, 2);
    insert(&primary, 1, 2);
    json_output(&run(&[
        "shard-replication",
        "wal-archive",
        "--root",
        source,
        "--json",
    ]));

    // Remove the round-1 record from shard 1's WAL.
    let location = discover_shards(&primary)
        .unwrap()
        .into_iter()
        .find(|location| location.shard == 1)
        .unwrap();
    let wal_dir = location.path.join("wal");
    let segment = std::fs::read_dir(&wal_dir)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.extension().and_then(|ext| ext.to_str()) == Some("wal"))
        .unwrap();
    let raw = std::fs::read_to_string(&segment).unwrap();
    let mut kept = String::new();
    for (index, line) in raw.lines().enumerate() {
        if index > 0 {
            let record: Value = serde_json::from_str(line).unwrap();
            if record["txn"]["seq"].as_u64() == Some(2) {
                continue;
            }
        }
        kept.push_str(line);
        kept.push('\n');
    }
    std::fs::write(&segment, kept).unwrap();

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let output = run(&[
        "shard-replication",
        "restore",
        "--snapshot",
        out,
        "--target",
        target.to_str().unwrap(),
        "--to",
        &now.to_string(),
        "--wal-root",
        source,
        "--json",
    ]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("pitr_wal_gap"), "{stderr}");
    assert!(!target.exists(), "the target must not be created on a gap");
}
