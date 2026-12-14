//! T44b: `nonodb-cli shard-add`/`shard-resume`/`shard-rollback` rewrite only
//! `catalog.json`. The registry copy in `META_DB` is reconciled by the daemon
//! startup step (`Store::sync_sharded_registry`), which these tests invoke
//! exactly like `start_runtime` does.

use std::path::Path;
use std::process::{Command, Output};

use nonodb_core::shard::{read_catalog, ShardOptions, ShardedCollection};
use nonodb_core::Store;
use serde_json::{json, Value};

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nonodb-cli"))
        .args(args)
        .output()
        .unwrap()
}

fn run_with_env(args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nonodb-cli"));
    command.args(args);
    for (key, value) in env {
        command.env(key, value);
    }
    command.output().unwrap()
}

fn json_output(output: &Output) -> Value {
    assert!(
        output.status.success(),
        "cli failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("cli --json output")
}

/// Builds the data root a stopped daemon would leave behind: one LMDB database
/// (`<root>/data.mdb`) with a two-shard `docs` collection registered in
/// `META_DB`.
fn seeded_root(root: &Path) -> Vec<String> {
    let store = Store::open(root).unwrap();
    let ids: Vec<String> = (0..140).map(|index| format!("cli-{index:03}")).collect();
    {
        let docs = ShardedCollection::create(
            root,
            "docs",
            ShardOptions {
                shards: 2,
                map_size: 64 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        for (index, id) in ids.iter().enumerate() {
            docs.insert_one(json!({"_id": id, "v": index as i64}))
                .unwrap();
        }
        store.register_sharded("docs", docs.catalog()).unwrap();
    }
    ids
}

/// What daemon startup does for every database it opens.
fn daemon_startup_sync(root: &Path) -> nonodb_core::ShardedRegistrySync {
    let store = Store::open(root).unwrap();
    store.sync_sharded_registry().unwrap()
}

fn assert_registry_matches_disk(root: &Path, shards: usize) {
    let store = Store::open(root).unwrap();
    let registry = store.sharded_registry("docs").unwrap().unwrap();
    let disk = read_catalog(&root.join("docs")).unwrap();
    assert_eq!(registry.version, disk.version);
    assert_eq!(registry.routing_epoch, disk.routing_epoch);
    assert_eq!(registry.shards.len(), shards);
    assert_eq!(registry.routing_steps.len(), disk.routing_steps.len());
    let info = store.sharded_catalog_info("docs").unwrap().unwrap();
    assert_eq!(info.shard_count, shards);
    assert_eq!(info.routing_epoch, disk.routing_epoch);
}

fn assert_data_intact(root: &Path, ids: &[String], shards: usize) {
    let docs = ShardedCollection::open(root, "docs").unwrap();
    assert_eq!(docs.shard_count(), shards);
    assert_eq!(docs.count(&json!({})).unwrap(), ids.len());
    for id in ids {
        assert!(docs.find_by_key(id).unwrap().is_some(), "lost {id}");
    }
}

#[test]
fn cli_shard_add_then_daemon_sync_converges_registry() {
    let root = tempfile::tempdir().unwrap();
    let ids = seeded_root(root.path());

    let report = json_output(&run(&[
        "shard-add",
        root.path().to_str().unwrap(),
        "docs",
        "--json",
    ]));
    assert_eq!(report["shards_before"], 2);
    assert_eq!(report["shards_after"], 3);
    assert_eq!(report["state"], "active");

    // The CLI never touches META_DB; the daemon startup step reconciles it.
    {
        let store = Store::open(root.path()).unwrap();
        let stale = store.sharded_registry("docs").unwrap().unwrap();
        assert_eq!(stale.shards.len(), 2);
        assert!(stale.version < report["catalog_version_after"].as_u64().unwrap());
    }
    let sync = daemon_startup_sync(root.path());
    assert_eq!(sync.updated, vec!["docs".to_string()]);
    assert_registry_matches_disk(root.path(), 3);
    assert_data_intact(root.path(), &ids, 3);

    // Restart: nothing to rewrite.
    let again = daemon_startup_sync(root.path());
    assert!(!again.changed());
    assert_eq!(again.unchanged, vec!["docs".to_string()]);
}

#[test]
fn cli_shard_rollback_then_daemon_sync_converges_registry() {
    let root = tempfile::tempdir().unwrap();
    let ids = seeded_root(root.path());

    json_output(&run(&[
        "shard-add",
        root.path().to_str().unwrap(),
        "docs",
        "--json",
    ]));
    daemon_startup_sync(root.path());
    assert_registry_matches_disk(root.path(), 3);

    let rolled = json_output(&run(&[
        "shard-rollback",
        root.path().to_str().unwrap(),
        "docs",
        "--json",
    ]));
    assert_eq!(rolled["shards_before"], 3);
    assert_eq!(rolled["shards_after"], 2);

    let sync = daemon_startup_sync(root.path());
    assert_eq!(sync.updated, vec!["docs".to_string()]);
    assert_registry_matches_disk(root.path(), 2);
    assert_data_intact(root.path(), &ids, 2);
}

#[test]
fn cli_shard_resume_then_daemon_sync_converges_registry() {
    let root = tempfile::tempdir().unwrap();
    let ids = seeded_root(root.path());

    // Interrupt the add while copying, exactly like a killed CLI process.
    let interrupted = run_with_env(
        &["shard-add", root.path().to_str().unwrap(), "docs", "--json"],
        &[("NONODB_RESHARD_STOP_PHASE", "copying")],
    );
    assert!(!interrupted.status.success());
    assert!(String::from_utf8_lossy(&interrupted.stderr).contains("injected"));

    let resumed = json_output(&run(&[
        "shard-resume",
        root.path().to_str().unwrap(),
        "docs",
        "--json",
    ]));
    assert_eq!(resumed["resumed"], true);
    assert_eq!(resumed["shards_after"], 3);

    let sync = daemon_startup_sync(root.path());
    assert_eq!(sync.updated, vec!["docs".to_string()]);
    assert_registry_matches_disk(root.path(), 3);
    assert_data_intact(root.path(), &ids, 3);
}

#[test]
fn cli_shard_commands_print_human_reports_and_fail_closed() {
    let root = tempfile::tempdir().unwrap();
    let ids = seeded_root(root.path());
    let data = root.path().to_str().unwrap();

    // The human-readable path is the one operators see; it must not differ
    // from the `--json` contract these commands already emit.
    let added = run(&["shard-add", data, "docs"]);
    assert!(
        added.status.success(),
        "shard-add failed: {}",
        String::from_utf8_lossy(&added.stderr)
    );
    let stdout = String::from_utf8_lossy(&added.stdout);
    assert!(stdout.contains("docs: add_shard"), "{stdout}");
    assert!(stdout.contains("shards 2 -> 3"), "{stdout}");
    assert!(stdout.contains("state=active"), "{stdout}");
    assert_data_intact(root.path(), &ids, 3);

    // Nothing is pending after a completed add: `shard-resume` is a typed
    // error instead of a silent no-op success.
    let nothing = run(&["shard-resume", data, "docs"]);
    assert!(!nothing.status.success());
    assert!(
        String::from_utf8_lossy(&nothing.stderr).contains("has no interrupted reshard to resume"),
        "{}",
        String::from_utf8_lossy(&nothing.stderr)
    );

    let rolled = run(&["shard-rollback", data, "docs"]);
    assert!(
        rolled.status.success(),
        "shard-rollback failed: {}",
        String::from_utf8_lossy(&rolled.stderr)
    );
    let stdout = String::from_utf8_lossy(&rolled.stdout);
    assert!(stdout.contains("docs: rollback"), "{stdout}");
    assert!(stdout.contains("shards 3 -> 2"), "{stdout}");
    assert_data_intact(root.path(), &ids, 2);

    // A missing logical collection fails closed with a non-zero exit.
    let missing = run(&["shard-add", data, "missing"]);
    assert!(!missing.status.success());
    assert!(!missing.stderr.is_empty());
}
