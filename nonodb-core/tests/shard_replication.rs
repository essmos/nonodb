//! End-to-end sharded replication contract tests.
//!
//! These run entirely on local roots: a primary data root and a replica data
//! root, exactly the layout the daemon HTTP pull uses for each shard.

use std::path::Path;

use nonodb_core::replication::ReplicationOp;
use nonodb_core::shard::{read_catalog, write_catalog, ShardKey, ShardOptions, ShardedCollection};
use nonodb_core::shard_replication::{
    apply_shard_prune, apply_shard_txns, discover_catalogs, discover_shards, document_change,
    plan_shard_prune, sharded_health, sharded_status, sync_shard_logs, SyncError,
    PRUNE_NO_REPLICA_ACKS, SHARD_BOOTSTRAP_MARKER, SHARD_BOOTSTRAP_PROGRESS, SYNC_CATALOG_AHEAD,
    SYNC_CATALOG_MISMATCH, SYNC_PARTIAL_APPLY,
};
use nonodb_core::Store;
use serde_json::json;

const ORIGIN: &str = "node-a";
const SHARDS: usize = 2;

fn close_store(store: Store) {
    let env = store.env().clone();
    drop(store);
    env.prepare_for_closing().wait();
}

fn create_primary(root: &Path) {
    let collection = ShardedCollection::create(
        root,
        "docs",
        ShardOptions {
            shards: SHARDS,
            map_size: 32 * 1024 * 1024,
            settings: Default::default(),
            key: ShardKey::Hash,
            timeseries: None,
            encryption: None,
        },
    )
    .unwrap();
    collection.close();
}

fn append(root: &Path, shard: usize, round: u64) {
    let locations = discover_shards(root).unwrap();
    let location = locations
        .iter()
        .find(|location| location.shard == shard)
        .unwrap();
    let store = Store::open(&location.path).unwrap();
    let id = format!("s{shard}-r{round}");
    let mut wtxn = store.write_txn().unwrap();
    store
        .append_replication_txn_ops_with_epoch_in(
            &mut wtxn,
            ORIGIN,
            1,
            vec![document_change(
                "docs",
                "insert",
                &id,
                None,
                Some(json!({"_id": id, "round": round})),
            )],
            vec![ReplicationOp::Document { change: 0 }],
        )
        .unwrap();
    wtxn.commit().unwrap();
    close_store(store);
}

fn replica_shard(root: &Path, shard: usize) -> std::path::PathBuf {
    discover_shards(root)
        .unwrap()
        .into_iter()
        .find(|location| location.shard == shard)
        .unwrap()
        .path
}

#[test]
fn full_sync_copies_catalog_topology_and_data() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    let replica = dir.path().join("replica");
    std::fs::create_dir_all(&primary).unwrap();
    create_primary(&primary);
    append(&primary, 0, 0);
    append(&primary, 1, 0);

    let report = sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, true).unwrap();
    assert_eq!(report.max_lag_after, 0);
    assert_eq!(report.copied_shards, SHARDS);
    assert!(report.routing_epoch >= 1);
    assert!(report.catalog_version >= 1);
    assert_eq!(discover_shards(&replica).unwrap().len(), SHARDS);
    let source = read_catalog(&primary.join("docs")).unwrap();
    let replicated = read_catalog(&replica.join("docs")).unwrap();
    assert_eq!(source.version, replicated.version);
    assert_eq!(source.routing_epoch, replicated.routing_epoch);
    assert_eq!(source.shards.len(), replicated.shards.len());
}

#[test]
fn incremental_sync_is_idempotent_and_reconnect_safe() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    let replica = dir.path().join("replica");
    std::fs::create_dir_all(&primary).unwrap();
    create_primary(&primary);
    append(&primary, 0, 0);
    append(&primary, 1, 0);
    sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, true).unwrap();

    append(&primary, 0, 1);
    append(&primary, 1, 1);
    let first = sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, false).unwrap();
    assert_eq!(first.applied_transactions, 2);
    assert_eq!(first.max_lag_after, 0);
    assert!(!first.partial);

    // Reconnect: replaying the same source is a no-op, not a duplicate write.
    let second = sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, false).unwrap();
    assert_eq!(second.applied_transactions, 0);
    assert_eq!(second.max_lag_after, 0);
    assert!(second.catalogs.is_empty());

    // Overlapping batch replay at the shard helper is also idempotent.
    let source_path = replica_shard(&primary, 0);
    let source = Store::open(&source_path).unwrap();
    let txns = source.replication_after(0, 100).unwrap();
    close_store(source);
    let replica_path = replica_shard(&replica, 0);
    let applied = apply_shard_txns(&replica_path, ORIGIN, 1, &txns).unwrap();
    assert_eq!(applied, 0);
}

#[test]
fn interrupted_shard_bootstrap_resumes_completed_files() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    let replica = dir.path().join("replica");
    std::fs::create_dir_all(&primary).unwrap();
    create_primary(&primary);
    append(&primary, 0, 0);
    append(&primary, 1, 0);
    sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, true).unwrap();

    // Interrupt a bootstrap for shard 0 after one sidecar was copied but
    // before data.mdb landed.  The journal records the source head and the
    // completed file, so the next attempt resumes at file granularity.
    let source_path = replica_shard(&primary, 0);
    let source = Store::open(&source_path).unwrap();
    let head = source.replication_head().unwrap();
    close_store(source);
    std::fs::create_dir_all(source_path.join("segments")).unwrap();
    std::fs::write(source_path.join("segments/part-0.bin"), b"primary-aaa").unwrap();

    let broken = replica_shard(&replica, 0);
    std::fs::remove_file(broken.join("data.mdb")).unwrap();
    std::fs::create_dir_all(broken.join("segments")).unwrap();
    std::fs::write(broken.join("segments/part-0.bin"), b"replica-aaa").unwrap();
    std::fs::write(broken.join(SHARD_BOOTSTRAP_MARKER), b"copying").unwrap();
    std::fs::write(
        broken.join(SHARD_BOOTSTRAP_PROGRESS),
        serde_json::json!({
            "head": head,
            "files": {"segments/part-0.bin": 11}
        })
        .to_string(),
    )
    .unwrap();

    let report = sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, false).unwrap();
    assert_eq!(report.copied_shards, 1);
    assert!(!broken.join(SHARD_BOOTSTRAP_MARKER).exists());
    assert!(!broken.join(SHARD_BOOTSTRAP_PROGRESS).exists());
    // The completed sidecar was skipped instead of being recopied.
    assert_eq!(
        std::fs::read(broken.join("segments/part-0.bin")).unwrap(),
        b"replica-aaa"
    );
    let store = Store::open(&broken).unwrap();
    assert_eq!(store.replication_applied(ORIGIN).unwrap(), head);
    close_store(store);

    // Reconnect after the resumed bootstrap is still idempotent.
    append(&primary, 0, 1);
    let first = sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, false).unwrap();
    assert_eq!(first.applied_transactions, 1);
    let second = sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, false).unwrap();
    assert_eq!(second.applied_transactions, 0);
    assert_eq!(second.max_lag_after, 0);
}

#[test]
fn shard_prune_consumes_per_shard_acks_and_covers_shard_logs() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    std::fs::create_dir_all(&primary).unwrap();
    create_primary(&primary);
    for round in 0..4 {
        append(&primary, 0, round);
        append(&primary, 1, round);
    }
    let locations = discover_shards(&primary).unwrap();
    for location in &locations {
        let store = Store::open(&location.path).unwrap();
        store.set_replication_state(ORIGIN, 4, 4, 1).unwrap();
        let ack = if location.shard == 0 { 3 } else { 1 };
        store.record_replica_ack(ORIGIN, "replica-1", ack).unwrap();
        close_store(store);
    }

    let plan = plan_shard_prune(&primary, Some(ORIGIN), Some(999), true).unwrap();
    assert_eq!(plan.watermark, 1);
    assert_eq!(plan.shards.len(), SHARDS);
    assert!(plan.shards.iter().all(|shard| shard.acked.is_some()));

    let report = apply_shard_prune(&primary, &plan, plan.watermark).unwrap();
    assert_eq!(report.watermark, 1);
    assert_eq!(report.shards.len(), SHARDS);
    assert_eq!(report.pruned_records, 2);
    assert_eq!(report.shards[0].acked, Some(3));
    assert_eq!(report.shards[1].acked, Some(1));
    for location in discover_shards(&primary).unwrap() {
        let store = Store::open(&location.path).unwrap();
        let remaining = store.replication_after(0, 100).unwrap();
        assert!(remaining.iter().all(|txn| txn.seq > 1));
        assert_eq!(remaining.len(), 3);
        close_store(store);
    }
}

#[test]
fn shard_prune_requires_acks_without_pruning_on_missing_ack() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    std::fs::create_dir_all(&primary).unwrap();
    create_primary(&primary);
    append(&primary, 0, 0);
    append(&primary, 1, 0);
    let locations = discover_shards(&primary).unwrap();
    for location in &locations {
        let store = Store::open(&location.path).unwrap();
        store.set_replication_state(ORIGIN, 1, 1, 1).unwrap();
        close_store(store);
    }

    let error = plan_shard_prune(&primary, Some(ORIGIN), None, true).unwrap_err();
    assert_eq!(error.code, PRUNE_NO_REPLICA_ACKS);
    assert!(error.shard.is_some());
    assert!(!error.is_partial());
    for location in discover_shards(&primary).unwrap() {
        let store = Store::open(&location.path).unwrap();
        assert_eq!(store.replication_after(0, 100).unwrap().len(), 1);
        close_store(store);
    }
}

#[test]
fn catalog_ahead_and_topology_mismatch_are_typed_errors() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    let replica = dir.path().join("replica");
    std::fs::create_dir_all(&primary).unwrap();
    create_primary(&primary);
    append(&primary, 0, 0);
    sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, true).unwrap();

    let replica_catalog_root = replica.join("docs");
    let source = read_catalog(&primary.join("docs")).unwrap();
    let mut local = read_catalog(&replica_catalog_root).unwrap();
    local.version = source.version + 10;
    write_catalog(&replica_catalog_root, &local).unwrap();
    let error = sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, false).unwrap_err();
    assert_eq!(error.code, SYNC_CATALOG_AHEAD);
    assert_eq!(error.catalog_version, Some(local.version));
    assert!(!error.is_partial());

    // Same catalog version but a different routing map is a mismatch.
    local.version = source.version;
    local.routing_epoch = source.routing_epoch + 1;
    write_catalog(&replica_catalog_root, &local).unwrap();
    append(&primary, 0, 1);
    let error = sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, false).unwrap_err();
    assert_eq!(error.code, SYNC_CATALOG_MISMATCH);
    assert_eq!(error.routing_epoch, Some(source.routing_epoch));
}

#[test]
fn partial_apply_is_reported_instead_of_silent_success() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    let replica = dir.path().join("replica");
    std::fs::create_dir_all(&primary).unwrap();
    create_primary(&primary);
    append(&primary, 0, 0);
    append(&primary, 1, 0);
    sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, true).unwrap();

    append(&primary, 0, 1);
    append(&primary, 1, 1);
    // Corrupt the second shard cursor: it claims to be ahead of the source.
    let bad = replica_shard(&replica, 1);
    let store = Store::open(&bad).unwrap();
    store.set_replication_state(ORIGIN, 500, 500, 1).unwrap();
    close_store(store);

    let error = sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, false).unwrap_err();
    assert_eq!(error.code, SYNC_PARTIAL_APPLY);
    assert!(error.to_json()["partial"].as_bool().unwrap());
    let report = *error.partial_report.expect("partial report attached");
    assert!(report.partial);
    assert!(report.applied_transactions >= 1);
}

#[test]
fn status_and_health_show_missing_shards_and_index_status() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    let replica = dir.path().join("replica");
    std::fs::create_dir_all(&primary).unwrap();
    create_primary(&primary);
    append(&primary, 0, 0);
    append(&primary, 1, 0);
    sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, true).unwrap();

    let status = sharded_status(&replica, false, Some(ORIGIN)).unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].shard_count, SHARDS);
    assert_eq!(status[0].shards.len(), SHARDS);
    assert!(status[0].caught_up);
    assert!(!status[0].degraded);
    assert_eq!(
        status[0].catalog_version,
        status[0].shards[0].catalog_version
    );
    assert_eq!(status[0].routing_epoch, status[0].shards[0].routing_epoch);
    assert!(status[0]
        .indexes
        .iter()
        .all(|index| index.shard_total == SHARDS));

    // Remove one replica shard environment: health/status must say degraded.
    let missing = replica_shard(&replica, 1);
    std::fs::remove_dir_all(&missing).unwrap();
    let health = sharded_health(&replica).unwrap();
    assert_eq!(health.len(), 1);
    assert!(health[0].degraded);
    assert_eq!(health[0].missing_shards, 1);
    let status = sharded_status(&replica, false, Some(ORIGIN)).unwrap();
    assert_eq!(status[0].missing_shards, 1);
    assert_eq!(
        status[0]
            .shards
            .iter()
            .filter(|shard| !shard.replica_present)
            .count(),
        1
    );
    assert!(!status[0].caught_up);
}

#[test]
fn catalog_discovery_reports_routing_epoch_and_version() {
    let dir = tempfile::tempdir().unwrap();
    create_primary(dir.path());
    let catalogs = discover_catalogs(dir.path()).unwrap();
    assert_eq!(catalogs.len(), 1);
    assert_eq!(catalogs[0].collection_root, dir.path().join("docs"));
    assert_eq!(catalogs[0].catalog.routing_epoch, 1);
    assert!(catalogs[0].catalog.version >= 1);
    assert_eq!(catalogs[0].catalog.shards.len(), SHARDS);
}

#[test]
fn ttl_sweep_deletes_are_replicated_to_the_replica() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    let replica = dir.path().join("replica");
    std::fs::create_dir_all(&primary).unwrap();

    // Seeding happens with the replication context set, exactly like the
    // daemon writer: every insert and the later TTL delete land in the shard
    // log under the primary origin.
    let collection = ShardedCollection::create_with_replication(
        &primary,
        "docs",
        ShardOptions {
            shards: SHARDS,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
        ORIGIN,
        1,
    )
    .unwrap();
    let mut per_shard: Vec<Option<String>> = vec![None; SHARDS];
    let mut index = 0usize;
    while per_shard.iter().any(Option::is_none) {
        let id = format!("ttl-{index:04}");
        let shard = collection.route_shard(&id);
        per_shard[shard].get_or_insert(id);
        index += 1;
    }
    let expiring: Vec<String> = per_shard.into_iter().map(Option::unwrap).collect();
    for id in &expiring {
        // One second is enough: the sweep below runs with a future `now`.
        collection
            .insert_one(json!({"_id": id, "_ttl": 1}))
            .unwrap();
    }
    collection
        .insert_one(json!({"_id": "ttl-live", "v": 1}))
        .unwrap();
    collection.close();

    // The replica starts as an exact copy, so the later absence of the
    // expiring ids can only come from replicated deletes.
    sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, true).unwrap();
    let copied = ShardedCollection::open(&replica, "docs").unwrap();
    assert_eq!(copied.count(&json!({})).unwrap(), 3);
    copied.close();

    let collection = ShardedCollection::open_with_replication(&primary, "docs", ORIGIN, 1).unwrap();
    let now = nonodb_core::ttl::now_ms() + 5_000;
    let report = collection.sweep_ttl(now, 100).unwrap();
    assert_eq!(report.due, expiring.len());
    assert_eq!(report.expired, expiring.len());
    assert_eq!(collection.count(&json!({})).unwrap(), 1);
    collection.close();

    // Two shards, one delete transaction each: the sweeper captured the deletes
    // in the shard log instead of deleting them locally only.
    let sync = sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, false).unwrap();
    assert_eq!(
        sync.applied_transactions,
        expiring.len() as u64,
        "one delete txn per shard"
    );
    assert_eq!(sync.max_lag_after, 0);

    let replicated = ShardedCollection::open(&replica, "docs").unwrap();
    assert_eq!(replicated.count(&json!({})).unwrap(), 1);
    assert!(replicated.find_by_key("ttl-live").unwrap().is_some());
    for id in &expiring {
        assert!(
            replicated.find_by_key(id).unwrap().is_none(),
            "{id} was not replicated"
        );
    }
    replicated.close();
}

#[test]
fn sync_error_display_and_json_keep_the_code() {
    let error = SyncError::gap("default/docs/0", "missing seq 4");
    assert!(error.to_string().contains("replication_gap"));
    assert_eq!(error.to_json()["code"], "replication_gap");
    assert_eq!(error.to_json()["partial"], false);
}

#[test]
fn shard_prune_uses_replica_acks_on_a_real_primary_without_own_applied_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    std::fs::create_dir_all(&primary).unwrap();
    create_primary(&primary);
    for round in 0..4 {
        append(&primary, 0, round);
        append(&primary, 1, round);
    }
    // A real primary never applies its own origin, so its `applied` cursor is
    // 0. Regression: the ACK-based plan must not multiply that 0 into the
    // watermark, which silently pruned nothing.
    for location in discover_shards(&primary).unwrap() {
        let store = Store::open(&location.path).unwrap();
        assert_eq!(store.replication_applied(ORIGIN).unwrap(), 0);
        let ack = if location.shard == 0 { 3 } else { 1 };
        store.record_replica_ack(ORIGIN, "replica-1", ack).unwrap();
        close_store(store);
    }

    let plan = plan_shard_prune(&primary, Some(ORIGIN), Some(999), true).unwrap();
    assert_eq!(plan.watermark, 1);
    assert_eq!(plan.shards[0].applied, 0);
    assert_eq!(plan.shards[0].safe_point, 3);
    assert_eq!(plan.shards[1].safe_point, 1);

    let report = apply_shard_prune(&primary, &plan, plan.watermark).unwrap();
    assert_eq!(report.pruned_records, 2);
    for location in discover_shards(&primary).unwrap() {
        let store = Store::open(&location.path).unwrap();
        let remaining = store.replication_after(0, 100).unwrap();
        assert!(remaining.iter().all(|txn| txn.seq > 1));
        assert_eq!(remaining.len(), 3);
        close_store(store);
    }
}

#[test]
fn shard_prune_caps_replica_ack_at_source_head() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    std::fs::create_dir_all(&primary).unwrap();
    create_primary(&primary);
    for round in 0..2 {
        append(&primary, 0, round);
        append(&primary, 1, round);
    }
    for location in discover_shards(&primary).unwrap() {
        let store = Store::open(&location.path).unwrap();
        store.record_replica_ack(ORIGIN, "replica-1", 999).unwrap();
        close_store(store);
    }
    let plan = plan_shard_prune(&primary, Some(ORIGIN), None, true).unwrap();
    assert_eq!(plan.watermark, 2);
    assert!(plan.shards.iter().all(|shard| shard.safe_point == 2));
    let report = apply_shard_prune(&primary, &plan, plan.watermark).unwrap();
    assert_eq!(report.pruned_records, 4);
    for location in discover_shards(&primary).unwrap() {
        let store = Store::open(&location.path).unwrap();
        assert!(store.replication_after(0, 100).unwrap().is_empty());
        close_store(store);
    }
}

#[test]
fn sorted_id_checksum_streams_past_the_unbounded_find_budget() {
    use nonodb_core::shard_replication::sorted_id_checksum;

    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    std::fs::create_dir_all(&primary).unwrap();
    create_primary(&primary);
    let collection = nonodb_core::shard::ShardedCollection::open(&primary, "docs").unwrap();
    let mut next = 0u64;
    // >100k per shard so an unbounded `find` would hit the 100 000-document
    // materialisation budget instead of returning a checksum.
    while next < 210_000 {
        let docs: Vec<_> = (next..next + 5_000)
            .map(|index| json!({"_id": format!("big-{index:09}"), "n": index}))
            .collect();
        assert_eq!(collection.insert_many(&docs).unwrap().len(), docs.len());
        next += 5_000;
    }
    collection.close();

    let mut total = 0u64;
    for location in discover_shards(&primary).unwrap() {
        let store = Store::open(&location.path).unwrap();
        let (rows, checksum) = sorted_id_checksum(&store, "docs").unwrap();
        assert!(
            rows > 100_000,
            "shard {} only has {rows} rows, the budget was not crossed",
            location.shard
        );
        assert_eq!(checksum.len(), 64);
        total += rows;
        close_store(store);
    }
    assert_eq!(total, 210_000);
}

#[test]
fn replica_status_resolves_the_applied_origin_instead_of_the_local_identity() {
    let dir = tempfile::tempdir().unwrap();
    let primary = dir.path().join("primary");
    let replica = dir.path().join("replica");
    std::fs::create_dir_all(&primary).unwrap();
    create_primary(&primary);
    append(&primary, 0, 0);
    append(&primary, 1, 0);
    sync_shard_logs(&primary, &replica, Some(ORIGIN), 1, 100, true).unwrap();

    // The daemon passes its own node identity here. That identity has no
    // replication cursor in the shard environments: they applied `ORIGIN`'s
    // transactions. The old code read `applied = 0` and reported the whole
    // local head as lag, refusing promotion of a fully caught-up replica.
    let status = sharded_status(&replica, false, Some("node-b")).unwrap();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].max_lag, 0, "{:?}", status[0].shards);
    assert!(
        status[0].caught_up,
        "caught-up replica reported as lagging: {:?}",
        status[0].shards
    );
    for shard in &status[0].shards {
        assert_eq!(shard.origin.as_deref(), Some(ORIGIN));
        assert_eq!(shard.applied, shard.head);
        assert_eq!(shard.lag, 0);
    }

    // A shard that really is behind must still be reported as lagging, so the
    // promotion guard keeps firing for genuine gaps.
    append(&primary, 0, 1);
    let store = Store::open_with_map_size(replica_shard(&replica, 0), 32 * 1024 * 1024).unwrap();
    store.set_replication_state(ORIGIN, 1, 2, 1).unwrap();
    close_store(store);
    let status = sharded_status(&replica, false, Some("node-b")).unwrap();
    assert_eq!(status[0].max_lag, 1, "{:?}", status[0].shards);
    assert!(!status[0].caught_up);
}
