//! T13c CLI surface: branching a sharded database copies the catalog, every
//! shard directory and sidecars, rewrites shard paths, verifies per-shard
//! counts/hashes and publishes atomically without touching the source.

use std::path::Path;
use std::process::{Command, Output};

use nonodb_core::shard::{read_catalog, ShardKey, ShardOptions, ShardedCollection};
use nonodb_core::shard_replication::discover_shards;
use nonodb_core::verify::sha256_file;
use nonodb_core::Store;
use serde_json::{json, Value};

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nonodb-cli"))
        .args(args)
        .output()
        .unwrap()
}

fn run_env(args: &[&str], key: &str, value: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nonodb-cli"))
        .args(args)
        .env(key, value)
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

fn insert(root: &Path, name: &str, partition: usize, rounds: usize) {
    let collection = ShardedCollection::open(root, name).unwrap();
    for round in 0..rounds {
        let id = format!("t13c-p{partition}-r{round}");
        collection
            .insert_one(json!({"_id": id, "partition": partition, "round": round}))
            .unwrap();
    }
    collection.close();
}

fn insert_one(root: &Path, name: &str, id: &str) {
    let collection = ShardedCollection::open(root, name).unwrap();
    collection
        .insert_one(json!({"_id": id, "added": "after-branch"}))
        .unwrap();
    collection.close();
}

fn count(root: &Path, name: &str) -> usize {
    let collection = ShardedCollection::open(root, name).unwrap();
    let count = collection.count(&json!({})).unwrap();
    collection.close();
    count
}

fn has(root: &Path, name: &str, id: &str) -> bool {
    let collection = ShardedCollection::open(root, name).unwrap();
    let found = collection.find_by_key(id).unwrap().is_some();
    collection.close();
    found
}

/// `(shard relative path, data.mdb length, sha256)` for every shard.
fn shard_fingerprints_for(root: &Path, collection_root: &Path) -> Vec<(String, u64, String)> {
    let mut rows: Vec<_> = discover_shards(root)
        .unwrap()
        .into_iter()
        .filter(|location| location.collection_root == collection_root)
        .map(|location| {
            let data = location.path.join("data.mdb");
            let length = std::fs::metadata(&data).unwrap().len();
            (
                location.relative.clone(),
                length,
                sha256_file(&data).unwrap(),
            )
        })
        .collect();
    rows.sort();
    rows
}

fn assert_no_staging_leftovers(root: &Path) {
    for entry in std::fs::read_dir(root).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(
            !name.starts_with(".branch-"),
            "failed branch left a staging directory: {name}"
        );
    }
}

#[test]
fn branches_two_shards_with_verify_isolation_list_and_drop() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    create_root(&root, 2);
    insert(&root, "docs", 0, 3);
    insert(&root, "docs", 1, 3);
    let source_rows = count(&root, "docs");
    let source_fingerprints = shard_fingerprints_for(&root, &root.join("docs"));

    let output = json_output(&run(&[
        "--db",
        "docs",
        "branch",
        "docs-ci",
        "--data",
        root.to_str().unwrap(),
        "--verify",
        "--json",
    ]));
    assert_eq!(output["sharded"], true);
    assert_eq!(output["shards_total"], 2);
    assert_eq!(output["source_unchanged"], true);
    let verification = &output["verification"];
    assert_eq!(verification["sharded"], true);
    assert_eq!(verification["shards_total"], 2);
    assert_eq!(verification["shards"].as_array().unwrap().len(), 2);
    assert!(verification["mismatches"].as_array().unwrap().is_empty());
    for shard in verification["shards"].as_array().unwrap() {
        assert_eq!(shard["ok"], true);
        assert!(shard["documents"].as_u64().unwrap() > 0);
        assert_eq!(shard["sha256"], shard["source_sha256"]);
    }
    // The source is untouched by the branch.
    assert_eq!(
        shard_fingerprints_for(&root, &root.join("docs")),
        source_fingerprints
    );

    // The branch catalog points at the branch's own shard directories.
    let branch_catalog = read_catalog(&root.join("docs-ci")).unwrap();
    assert_eq!(branch_catalog.name, "docs");
    assert_eq!(branch_catalog.shards.len(), 2);
    for shard in &branch_catalog.shards {
        assert!(
            shard.path.starts_with("docs-ci/"),
            "branch shard path escaped the branch: {}",
            shard.path
        );
        assert!(root.join(&shard.path).join("data.mdb").is_file());
    }
    assert_eq!(count(&root, "docs-ci"), source_rows);

    // Writes in the branch are invisible in main and vice versa.
    insert_one(&root, "docs-ci", "branch-only");
    assert!(has(&root, "docs-ci", "branch-only"));
    assert!(!has(&root, "docs", "branch-only"));
    insert_one(&root, "docs", "main-only");
    assert!(has(&root, "docs", "main-only"));
    assert!(!has(&root, "docs-ci", "main-only"));
    assert_eq!(count(&root, "docs-ci"), source_rows + 1);
    assert_eq!(count(&root, "docs"), source_rows + 1);

    let listed = json_output(&run(&[
        "branch",
        "--list",
        "--data",
        root.to_str().unwrap(),
        "--json",
    ]));
    assert_eq!(listed["branches_total"], 1);
    assert_eq!(listed["branches"][0]["name"], "docs-ci");
    assert_eq!(listed["branches"][0]["sharded"], true);

    let dropped = json_output(&run(&[
        "branch",
        "--drop",
        "docs-ci",
        "--data",
        root.to_str().unwrap(),
        "--json",
    ]));
    assert_eq!(dropped["dropped"], true);
    assert!(!root.join("docs-ci").exists());
    // Dropping the branch leaves main intact.
    assert!(has(&root, "docs", "main-only"));
    assert_eq!(count(&root, "docs"), source_rows + 1);
    assert_no_staging_leftovers(&root);
}

#[test]
fn branches_ten_shards_and_verifies_each_one() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("ten");
    create_root(&root, 10);
    for partition in 0..10 {
        insert(&root, "docs", partition, 2);
    }
    let source_rows = count(&root, "docs");
    let source_fingerprints = shard_fingerprints_for(&root, &root.join("docs"));
    assert_eq!(source_fingerprints.len(), 10);

    let output = json_output(&run(&[
        "--db",
        "docs",
        "branch",
        "docs-ten-ci",
        "--data",
        root.to_str().unwrap(),
        "--verify",
        "--json",
    ]));
    assert_eq!(output["shards_total"], 10);
    let verification = &output["verification"];
    assert_eq!(verification["shards_total"], 10);
    assert_eq!(verification["shards"].as_array().unwrap().len(), 10);
    assert!(verification["mismatches"].as_array().unwrap().is_empty());
    for shard in verification["shards"].as_array().unwrap() {
        assert_eq!(shard["ok"], true);
    }
    assert_eq!(
        shard_fingerprints_for(&root, &root.join("docs")),
        source_fingerprints
    );
    assert_eq!(count(&root, "docs-ten-ci"), source_rows);
    assert_eq!(
        shard_fingerprints_for(&root, &root.join("docs-ten-ci")).len(),
        10
    );
}

#[test]
fn corrupt_or_missing_shard_is_refused_and_never_published() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    create_root(&root, 3);
    insert(&root, "docs", 0, 2);

    let refused = run_env(
        &[
            "--db",
            "docs",
            "branch",
            "corrupt-ci",
            "--data",
            root.to_str().unwrap(),
            "--verify",
            "--json",
        ],
        "NONODB_BRANCH_CORRUPT_SHARD",
        "1",
    );
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("branch_verify_mismatch"),
        "expected a typed verify error, got: {stderr}"
    );
    assert!(!root.join("corrupt-ci").exists());
    assert_no_staging_leftovers(&root);

    // A missing source shard is a typed refusal, not an empty branch.
    std::fs::remove_file(root.join("docs/shard-0002/data.mdb")).unwrap();
    let missing = run(&[
        "--db",
        "docs",
        "branch",
        "missing-ci",
        "--data",
        root.to_str().unwrap(),
        "--json",
    ]);
    assert!(!missing.status.success());
    let stderr = String::from_utf8_lossy(&missing.stderr);
    assert!(
        stderr.contains("missing_shard"),
        "expected a typed missing_shard error, got: {stderr}"
    );
    assert!(!root.join("missing-ci").exists());
    assert_no_staging_leftovers(&root);
}

#[test]
fn branches_a_database_directory_with_main_store_and_sharded_collection() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("data");
    let database = root.join("app1");
    std::fs::create_dir_all(&database).unwrap();
    let store = Store::open(&database).unwrap();
    let collection = ShardedCollection::create(
        &database,
        "docs",
        ShardOptions {
            shards: 2,
            map_size: 32 * 1024 * 1024,
            settings: Default::default(),
            key: ShardKey::Suffix,
            timeseries: None,
            encryption: None,
        },
    )
    .unwrap();
    collection
        .insert_one(json!({"_id": "db-layout-1", "v": 1}))
        .unwrap();
    collection.close();
    let env = store.env().clone();
    drop(store);
    env.prepare_for_closing().wait();

    let output = json_output(&run(&[
        "--db",
        "app1",
        "branch",
        "app1-ci",
        "--data",
        root.to_str().unwrap(),
        "--verify",
        "--json",
    ]));
    assert_eq!(output["sharded"], true);
    assert_eq!(output["source_is_database"], true);
    assert_eq!(output["shards_total"], 2);
    assert!(root.join("app1-ci/data.mdb").is_file());
    let branch_catalog = read_catalog(&root.join("app1-ci/docs")).unwrap();
    assert_eq!(branch_catalog.shards.len(), 2);
    for shard in &branch_catalog.shards {
        assert!(shard.path.starts_with("docs/"));
        assert!(root
            .join("app1-ci")
            .join(&shard.path)
            .join("data.mdb")
            .is_file());
    }
    let branch = ShardedCollection::open(root.join("app1-ci"), "docs").unwrap();
    assert!(branch.find_by_key("db-layout-1").unwrap().is_some());
    branch.close();
    // Main still has its document and no branch-only state.
    let main = ShardedCollection::open(&database, "docs").unwrap();
    assert!(main.find_by_key("db-layout-1").unwrap().is_some());
    main.close();
}
