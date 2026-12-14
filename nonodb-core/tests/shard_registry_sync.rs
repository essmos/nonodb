//! T44b: the daemon `META_DB` sharded registry must converge to `catalog.json`
//! after an offline reshard, and must fail closed when the two disagree in a
//! way that cannot be reconciled by moving forward.

use nonodb_core::shard::{
    add_shard, read_catalog, rollback_reshard, ShardOptions, ShardedCollection,
};
use nonodb_core::{Error, FindQuery, Store};
use serde_json::json;

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 64 * 1024 * 1024,
        ..Default::default()
    }
}

fn doc(id: &str, value: i64) -> serde_json::Value {
    json!({"_id": id, "v": value})
}

/// Creates a sharded `docs` collection the way the daemon does: shard
/// environments first, then the `META_DB` registration.
fn create_registered(root: &std::path::Path, shards: usize, rows: usize) -> Vec<String> {
    let store = Store::open(root).unwrap();
    let ids: Vec<String> = (0..rows).map(|index| format!("reg-{index:04}")).collect();
    {
        let docs = ShardedCollection::create(root, "docs", options(shards)).unwrap();
        for (index, id) in ids.iter().enumerate() {
            docs.insert_one(doc(id, index as i64)).unwrap();
        }
        store.register_sharded("docs", docs.catalog()).unwrap();
    }
    ids
}

#[test]
fn offline_reshard_then_sync_converges_registry_and_keeps_routing() {
    let root = tempfile::tempdir().unwrap();
    let ids = create_registered(root.path(), 2, 160);

    let store = Store::open(root.path()).unwrap();
    let created = store.sharded_registry("docs").unwrap().unwrap();
    assert_eq!(created.shards.len(), 2);

    // `nonodb-cli shard-add` only rewrites catalog.json.
    let report = add_shard(root.path(), "docs").unwrap();
    assert_eq!(report.shards_before, 2);
    assert_eq!(report.shards_after, 3);

    let stale = store.sharded_registry("docs").unwrap().unwrap();
    assert_eq!(stale.shards.len(), 2, "registry must still be stale here");
    assert!(stale.version < report.catalog_version_after);

    // `list_collections` never exposes the stale topology: catalog.json wins
    // until the registry is reconciled.
    let listed = store.collections_info().unwrap();
    let docs_info = listed
        .iter()
        .find(|value| value["name"] == "docs")
        .expect("docs listed");
    assert_eq!(docs_info["shard_count"], 3);
    assert_eq!(docs_info["routing_epoch"], report.routing_epoch_after);
    assert_eq!(docs_info["catalog_version"], report.catalog_version_after);

    // Daemon startup step.
    let sync = store.sync_sharded_registry().unwrap();
    assert_eq!(sync.checked, 1);
    assert_eq!(sync.updated, vec!["docs".to_string()]);
    assert!(sync.changed());
    assert!(sync.unchanged.is_empty());
    assert!(sync.skipped.is_empty());

    let fresh = store.sharded_registry("docs").unwrap().unwrap();
    assert_eq!(fresh.version, report.catalog_version_after);
    assert_eq!(fresh.routing_epoch, report.routing_epoch_after);
    assert_eq!(fresh.shards.len(), 3);

    // Routing still resolves every document to the shard that holds it.
    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.count(&json!({})).unwrap(), ids.len());
    for id in &ids {
        let routed = docs.route_shard(id);
        assert!(routed < 3);
        assert!(docs.find_by_key(id).unwrap().is_some(), "lost {id}");
        assert!(
            docs.collection(routed)
                .unwrap()
                .find_by_key(id)
                .unwrap()
                .is_some(),
            "{id} is not on its routed shard"
        );
    }
    assert!(
        docs.collection(2).unwrap().count(&json!({})).unwrap() > 0,
        "new shard must receive the moved documents"
    );
    assert_eq!(docs.find(&FindQuery::default()).unwrap().len(), ids.len());
}

#[test]
fn registry_sync_is_idempotent_across_restart() {
    let root = tempfile::tempdir().unwrap();
    create_registered(root.path(), 2, 80);

    {
        let store = Store::open(root.path()).unwrap();
        add_shard(root.path(), "docs").unwrap();
        let first = store.sync_sharded_registry().unwrap();
        assert_eq!(first.updated, vec!["docs".to_string()]);
    }

    let catalog_path = root.path().join("docs").join("catalog.json");
    let before = std::fs::read(&catalog_path).unwrap();

    // Restart: the registry already matches, so the sync writes nothing.
    let store = Store::open(root.path()).unwrap();
    let again = store.sync_sharded_registry().unwrap();
    assert!(!again.changed());
    assert_eq!(again.checked, 1);
    assert_eq!(again.unchanged, vec!["docs".to_string()]);
    assert!(again.updated.is_empty());
    assert_eq!(std::fs::read(&catalog_path).unwrap(), before);

    // The registry copy did not drift either.
    let registry = store.sharded_registry("docs").unwrap().unwrap();
    let disk = read_catalog(&root.path().join("docs")).unwrap();
    assert_eq!(registry.version, disk.version);
    assert_eq!(registry.routing_epoch, disk.routing_epoch);
    assert_eq!(registry.shards.len(), disk.shards.len());
}

#[test]
fn registry_sync_tracks_rollback_to_the_previous_topology() {
    let root = tempfile::tempdir().unwrap();
    let ids = create_registered(root.path(), 3, 120);

    let store = Store::open(root.path()).unwrap();
    let added = add_shard(root.path(), "docs").unwrap();
    assert_eq!(added.shards_after, 4);
    store.sync_sharded_registry().unwrap();
    assert_eq!(
        store
            .sharded_registry("docs")
            .unwrap()
            .unwrap()
            .shards
            .len(),
        4
    );

    let rolled = rollback_reshard(root.path(), "docs").unwrap();
    assert_eq!(rolled.shards_after, 3);
    let sync = store.sync_sharded_registry().unwrap();
    assert_eq!(sync.updated, vec!["docs".to_string()]);

    let registry = store.sharded_registry("docs").unwrap().unwrap();
    assert_eq!(registry.shards.len(), 3);
    assert_eq!(registry.routing_epoch, rolled.routing_epoch_after);
    assert_eq!(registry.version, rolled.catalog_version_after);

    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.shard_count(), 3);
    assert_eq!(docs.catalog().routing_steps, Vec::new());
    for id in &ids {
        assert!(docs.find_by_key(id).unwrap().is_some(), "lost {id}");
    }
}

#[test]
fn registry_ahead_of_catalog_is_a_typed_mismatch() {
    let root = tempfile::tempdir().unwrap();
    create_registered(root.path(), 2, 40);

    let store = Store::open(root.path()).unwrap();
    let disk = read_catalog(&root.path().join("docs")).unwrap();
    let mut ahead = disk.clone();
    ahead.version = disk.version + 5;
    store.register_sharded("docs", &ahead).unwrap();

    let error = store.sync_sharded_registry().unwrap_err();
    assert_eq!(error.code(), "registry_mismatch");
    assert!(matches!(error, Error::RegistryMismatch { .. }));
    let message = error.to_string();
    assert!(message.contains("ahead"), "{message}");

    // Every catalog read path fails closed instead of picking a topology.
    assert_eq!(
        store.sharded_catalog("docs").unwrap_err().code(),
        "registry_mismatch"
    );
    assert_eq!(
        store.collections_info().unwrap_err().code(),
        "registry_mismatch"
    );
    assert_eq!(
        store.sharded_catalog_info("docs").unwrap_err().code(),
        "registry_mismatch"
    );

    // Nothing was rewritten: the registry stays ahead and the disk catalog
    // stays untouched until an operator resolves the ambiguity.
    assert_eq!(
        store.sharded_registry("docs").unwrap().unwrap().version,
        ahead.version
    );
    assert_eq!(
        read_catalog(&root.path().join("docs")).unwrap().version,
        disk.version
    );
}

#[test]
fn same_version_but_different_topology_is_a_typed_mismatch() {
    let root = tempfile::tempdir().unwrap();
    create_registered(root.path(), 2, 40);

    let store = Store::open(root.path()).unwrap();
    let disk = read_catalog(&root.path().join("docs")).unwrap();
    let mut drifted = disk.clone();
    drifted.routing_epoch = disk.routing_epoch + 7;
    store.register_sharded("docs", &drifted).unwrap();

    let error = store.sync_sharded_registry().unwrap_err();
    assert_eq!(error.code(), "registry_mismatch");
    assert!(error.to_string().contains("different routing topology"));
}

#[test]
fn unregistered_catalog_is_skipped_not_attached() {
    let root = tempfile::tempdir().unwrap();
    {
        // No `register_sharded`: this is a killed create or an import.
        let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
        docs.insert_one(doc("orphan-1", 1)).unwrap();
    }
    let store = Store::open(root.path()).unwrap();

    let sync = store.sync_sharded_registry().unwrap();
    assert!(!sync.changed());
    assert_eq!(sync.checked, 1);
    assert_eq!(sync.skipped, vec!["docs".to_string()]);
    assert!(store.sharded_names().unwrap().is_empty());
    assert!(store.sharded_registry("docs").unwrap().is_none());
}
