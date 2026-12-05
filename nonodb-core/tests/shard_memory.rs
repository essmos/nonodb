use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{Error, FindQuery, Store};
use serde_json::json;
use std::process::Command;

fn options() -> ShardOptions {
    ShardOptions {
        shards: 3,
        map_size: 64 * 1024 * 1024,
        ..Default::default()
    }
}

#[test]
fn low_memory_budget_child() {
    if std::env::var("SHARD_MEMORY_CHILD").is_err() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options()).unwrap();
    let batch = vec![json!({"_id": "batch-1", "payload": "x".repeat(2048)})];
    let write_error = docs.insert_many(&batch).unwrap_err();
    assert!(
        matches!(write_error, Error::ResourceExhausted { .. }),
        "expected ResourceExhausted for insert_many, got {write_error}"
    );
    for index in 0..300 {
        docs.insert_one(json!({"_id": format!("d{index:04}"), "payload": "x".repeat(2048)}))
            .unwrap();
    }
    let error = docs
        .find(&FindQuery {
            filter: json!({}),
            limit: None,
            ..Default::default()
        })
        .unwrap_err();
    assert!(
        matches!(error, Error::ResourceExhausted { .. }),
        "expected ResourceExhausted, got {error}"
    );
}

#[test]
fn forced_low_memory_budget_is_reported_not_oom() {
    let exe = std::env::current_exe().unwrap();
    let status = Command::new(exe)
        .args(["--exact", "low_memory_budget_child", "--nocapture"])
        .env("SHARD_MEMORY_CHILD", "1")
        .env("NONODB_MEMORY_LIMIT_BYTES", "1024")
        .env("NONODB_MEMORY_WATCHDOG_MS", "50")
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn standard_store_is_still_available_alongside_sharding() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let sharded = ShardedCollection::create(root.path(), "docs", options()).unwrap();
    store.register_sharded("docs", sharded.catalog()).unwrap();
    assert!(store.sharded_catalog("docs").unwrap().is_some());
    assert_eq!(store.collections().unwrap(), vec!["docs".to_string()]);
}
