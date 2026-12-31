//! Automatic change events for logical sharded collections.
//!
//! The event is committed in the same shard LMDB transaction as the document
//! (atomic per shard). The daemon later moves it into the database `_events`
//! collection at least once, idempotent by event `_id`. These tests pin the
//! shard-side half: the catalog setting, per-shard convergence, exactly one
//! staged event per write, the logical collection name in the event, filters,
//! projection and before/after suppression, TTL and SQL writes, and retry
//! idempotency.

use serde_json::{json, Value};

use nonodb_core::events::EventConfig;
use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::sql::PreparedSql;
use nonodb_core::{FindAndModifyOptions, Store};

fn create(dir: &std::path::Path, shards: usize) -> ShardedCollection {
    ShardedCollection::create(
        dir,
        "orders",
        ShardOptions {
            shards,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap()
}

fn enabled() -> EventConfig {
    EventConfig {
        enabled: true,
        ..EventConfig::default()
    }
}

fn staged(collection: &ShardedCollection) -> Vec<Value> {
    let mut out = Vec::new();
    for (_, events) in collection.staged_events_all(10_000).unwrap() {
        out.extend(events);
    }
    out
}

fn ops(collection: &ShardedCollection) -> Vec<String> {
    staged(collection)
        .into_iter()
        .filter_map(|event| {
            event
                .get("payload")
                .and_then(|payload| payload.get("op"))
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .collect()
}

#[test]
fn setting_round_trips_on_one_and_ten_shards_and_survives_reopen() {
    for shards in [1usize, 10] {
        let dir = tempfile::tempdir().unwrap();
        let mut collection = create(dir.path(), shards);
        assert!(!collection.events().enabled);
        let config = EventConfig {
            enabled: true,
            ops: vec!["insert".into(), "update".into()],
            fields: vec!["status".into()],
            filter: json!({"payload.after.status": "paid"}),
            include_before: false,
            include_after: true,
            projection: Some(json!({"status": 1})),
        };
        collection.set_events(&config).unwrap();
        assert_eq!(collection.events(), config);
        // Every shard carries the same setting immediately.
        for shard in 0..shards {
            let events = collection
                .shard_store(shard)
                .unwrap()
                .collection_events("docs")
                .unwrap();
            assert_eq!(events, config, "shard {shard} did not converge");
        }
        collection.close();

        let reopened = ShardedCollection::open(dir.path(), "orders").unwrap();
        assert_eq!(reopened.events(), config, "reopen lost the setting");
        for shard in 0..shards {
            let events = reopened
                .shard_store(shard)
                .unwrap()
                .collection_events("docs")
                .unwrap();
            assert_eq!(events, config, "reopened shard {shard} did not converge");
        }
        reopened.close();
    }
}

#[test]
fn insert_update_delete_and_find_and_modify_emit_one_event_each() {
    let dir = tempfile::tempdir().unwrap();
    let mut collection = create(dir.path(), 3);
    collection.set_events(&enabled()).unwrap();

    collection
        .insert_one(json!({"_id": "o1", "status": "new", "total": 10}))
        .unwrap();
    collection
        .update(
            &json!({"_id": "o1"}),
            &json!({"$set": {"status": "paid"}}),
            false,
        )
        .unwrap();
    collection
        .find_and_modify(&FindAndModifyOptions {
            filter: &json!({"_id": "o1"}),
            update: Some(&json!({"$set": {"total": 20}})),
            sort: &[],
            new: true,
            upsert: false,
            remove: false,
            array_filters: &[],
            projection: None,
        })
        .unwrap();
    collection.delete(&json!({"_id": "o1"}), false).unwrap();

    let events = staged(&collection);
    assert_eq!(events.len(), 4, "one event per write: {events:?}");
    let shapes: Vec<(String, String)> = events
        .iter()
        .map(|event| {
            (
                event["payload"]["op"].as_str().unwrap_or("").to_string(),
                event["payload"]["coll"].as_str().unwrap_or("").to_string(),
            )
        })
        .collect();
    assert_eq!(
        shapes,
        vec![
            ("insert".into(), "orders".into()),
            ("update".into(), "orders".into()),
            ("update".into(), "orders".into()),
            ("delete".into(), "orders".into()),
        ]
    );
    assert_eq!(events[0]["type"], json!("orders.insert"));
    assert_eq!(events[0]["payload"]["after"]["_id"], json!("o1"));
    assert_eq!(events[1]["payload"]["before"]["status"], json!("new"));
    assert_eq!(events[1]["payload"]["after"]["status"], json!("paid"));
    assert_eq!(events[1]["payload"]["changed_fields"], json!(["status"]));
    assert_eq!(events[3]["payload"]["before"]["_id"], json!("o1"));
    assert_eq!(events[3]["payload"]["after"], Value::Null);
    // Event ids are distinct and sortable.
    let ids: std::collections::BTreeSet<String> = events
        .iter()
        .filter_map(|event| event["_id"].as_str().map(str::to_string))
        .collect();
    assert_eq!(ids.len(), 4, "event ids must be unique");
}

#[test]
fn ttl_expiry_emits_a_delete_event() {
    let dir = tempfile::tempdir().unwrap();
    let mut collection = create(dir.path(), 2);
    collection.set_events(&enabled()).unwrap();
    collection.set_ttl(Some(1), None).unwrap();
    collection
        .insert_one(json!({"_id": "ttl-1", "v": 1}))
        .unwrap();
    let sweep = collection.sweep_ttl(u64::MAX / 2, 100).unwrap();
    assert_eq!(sweep.expired, 1, "{sweep:?}");
    assert_eq!(ops(&collection), vec!["insert", "delete"]);
    let events = staged(&collection);
    assert_eq!(events[1]["doc_id"], json!("ttl-1"));
    assert_eq!(events[1]["payload"]["before"]["_id"], json!("ttl-1"));
}

#[test]
fn sql_insert_update_delete_emit_logical_events() {
    let dir = tempfile::tempdir().unwrap();
    let mut collection = create(dir.path(), 2);
    collection.set_events(&enabled()).unwrap();

    PreparedSql::parse("INSERT INTO orders (_id, status, total) VALUES ('s1', 'new', 5)")
        .unwrap()
        .execute_write_sharded(&collection, &[])
        .unwrap();
    PreparedSql::parse("UPDATE orders SET status = 'paid' WHERE _id = 's1'")
        .unwrap()
        .execute_write_sharded(&collection, &[])
        .unwrap();
    PreparedSql::parse("DELETE FROM orders WHERE _id = 's1'")
        .unwrap()
        .execute_write_sharded(&collection, &[])
        .unwrap();

    let events = staged(&collection);
    assert_eq!(ops(&collection), vec!["insert", "update", "delete"]);
    for event in &events {
        assert_eq!(event["payload"]["coll"], json!("orders"), "{event}");
        assert!(
            event["type"].as_str().unwrap_or("").starts_with("orders."),
            "{event}"
        );
    }
}

#[test]
fn filters_projection_and_before_after_are_applied() {
    let dir = tempfile::tempdir().unwrap();
    let mut collection = create(dir.path(), 2);
    collection
        .set_events(&EventConfig {
            enabled: true,
            ops: vec!["update".into()],
            fields: vec!["status".into()],
            filter: json!({"payload.after.status": "paid"}),
            include_before: false,
            include_after: true,
            projection: Some(json!({"status": 1})),
        })
        .unwrap();
    collection
        .insert_one(json!({"_id": "f1", "status": "new", "total": 1}))
        .unwrap();
    // Insert is filtered out by `ops`.
    assert!(staged(&collection).is_empty());
    // An unrelated field change is filtered out by `fields`.
    collection
        .update(&json!({"_id": "f1"}), &json!({"$set": {"total": 2}}), false)
        .unwrap();
    assert!(staged(&collection).is_empty(), "unwatched field emitted");
    // A watched field change that does not match the event filter is dropped.
    collection
        .update(
            &json!({"_id": "f1"}),
            &json!({"$set": {"status": "open"}}),
            false,
        )
        .unwrap();
    assert!(staged(&collection).is_empty(), "filter did not suppress");
    // The matching change emits one event, without before and projected after.
    collection
        .update(
            &json!({"_id": "f1"}),
            &json!({"$set": {"status": "paid"}}),
            false,
        )
        .unwrap();
    let events = staged(&collection);
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["payload"]["before"], Value::Null);
    assert_eq!(events[0]["payload"]["after"]["status"], json!("paid"));
    assert_eq!(
        events[0]["payload"]["after"],
        json!({"_id": "f1", "status": "paid"}),
        "projection keeps `_id` and the projected field"
    );
}

#[test]
fn retried_idempotent_insert_many_does_not_duplicate_events() {
    let dir = tempfile::tempdir().unwrap();
    let mut collection = create(dir.path(), 3);
    collection.set_events(&enabled()).unwrap();
    let docs = vec![
        json!({"_id": "b1", "v": 1}),
        json!({"_id": "b2", "v": 2}),
        json!({"_id": "b3", "v": 3}),
    ];
    let first = collection
        .insert_many_idempotent(&docs, "retry-events-1")
        .unwrap();
    let second = collection
        .insert_many_idempotent(&docs, "retry-events-1")
        .unwrap();
    assert_eq!(first, second);
    assert_eq!(staged(&collection).len(), 3, "retry duplicated events");
}

#[test]
fn multi_write_emits_one_event_per_changed_document() {
    let dir = tempfile::tempdir().unwrap();
    let mut collection = create(dir.path(), 2);
    collection.set_events(&enabled()).unwrap();
    for id in ["m1", "m2", "m3"] {
        collection
            .insert_one(json!({"_id": id, "group": "g", "n": 1}))
            .unwrap();
    }
    let changed = collection
        .update(&json!({"group": "g"}), &json!({"$set": {"n": 2}}), true)
        .unwrap();
    assert_eq!(
        changed,
        3,
        "docs: {:?}",
        collection
            .find(&nonodb_core::FindQuery {
                filter: json!({}),
                projection: None,
                sort: Vec::new(),
                skip: 0,
                limit: None,
                comment: None,
                max_time_ms: None,
                hint: None,
            })
            .unwrap()
    );
    let mut written = ops(&collection);
    written.sort();
    assert_eq!(
        written,
        vec!["insert", "insert", "insert", "update", "update", "update"]
    );
    let deleted = collection.delete(&json!({"group": "g"}), true).unwrap();
    assert_eq!(deleted, 3);
    assert_eq!(
        ops(&collection).iter().filter(|op| *op == "delete").count(),
        3
    );
}

#[test]
fn disabled_events_write_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let collection = create(dir.path(), 2);
    collection.insert_one(json!({"_id": "d1", "v": 1})).unwrap();
    collection.delete(&json!({"_id": "d1"}), false).unwrap();
    assert!(staged(&collection).is_empty());
}

#[test]
fn store_registration_is_exercised_by_reopen() {
    // The daemon drains through the registered root store; this test only
    // proves the catalog remains readable from that store after events are on.
    let dir = tempfile::tempdir().unwrap();
    let mut collection = create(dir.path(), 2);
    collection.set_events(&enabled()).unwrap();
    let catalog = collection.catalog().clone();
    collection.close();
    let store = Store::open(dir.path()).unwrap();
    store.register_sharded("orders", &catalog).unwrap();
    let stored = store.sharded_catalog("orders").unwrap().unwrap();
    assert_eq!(stored.events.unwrap_or_default(), enabled());
    store.close();
}

fn copy_tree(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn copied_database_restores_event_setting_and_staged_events() {
    // A sharded backup is the catalog plus the shard directories. Restoring
    // them must keep the event setting and every event that was committed but
    // not yet drained into the logical `_events` collection.
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let mut collection = create(source.path(), 3);
    collection.set_events(&enabled()).unwrap();
    for id in ["r1", "r2", "r3", "r4"] {
        collection.insert_one(json!({"_id": id, "v": 1})).unwrap();
    }
    let expected = staged(&collection).len();
    assert_eq!(expected, 4);
    collection.close();

    copy_tree(source.path(), target.path());
    let restored = ShardedCollection::open(target.path(), "orders").unwrap();
    assert!(restored.events().enabled, "restore lost the event setting");
    assert_eq!(
        staged(&restored).len(),
        expected,
        "restore lost staged events"
    );
    // New writes on the restored copy still emit.
    let mut restored = restored;
    restored.set_events(&enabled()).unwrap();
    restored.insert_one(json!({"_id": "r5", "v": 2})).unwrap();
    assert_eq!(staged(&restored).len(), expected + 1);
}

#[test]
fn object_id_documents_emit_caller_visible_doc_id() {
    let dir = tempfile::tempdir().unwrap();
    let mut collection = create(dir.path(), 2);
    collection.set_events(&enabled()).unwrap();
    let oid = json!({"$oid": "000000000000000000000001"});
    let oid_key = nonodb_core::id::key_from_value(&oid).unwrap();
    assert_eq!(
        collection
            .insert_one(json!({"_id": oid, "status": "new"}))
            .unwrap(),
        oid
    );
    collection
        .update(
            &json!({"_id": oid}),
            &json!({"$set": {"status": "paid"}}),
            false,
        )
        .unwrap();
    collection.delete(&json!({"_id": oid}), false).unwrap();
    let events = staged(&collection);
    assert_eq!(events.len(), 3, "{events:?}");
    for event in &events {
        assert_eq!(event["doc_id"], oid, "{event}");
    }
    assert_eq!(events[0]["payload"]["after"]["_id"], oid);
    assert_eq!(events[1]["payload"]["before"]["_id"], oid);
    assert_eq!(events[2]["payload"]["before"]["_id"], oid);
    assert_eq!(events[2]["payload"]["after"], Value::Null);
    assert_eq!(collection.count(&json!({})).unwrap(), 0);
    assert_eq!(collection.find_by_key(&oid_key).unwrap(), None);
}
