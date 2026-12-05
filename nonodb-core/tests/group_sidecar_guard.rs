use nonodb_core::shard::{ShardOptions, ShardedCollection};
use serde_json::json;

#[test]
fn sharded_group_without_sidecar_is_explicit_and_then_materializes() {
    std::env::set_var("NONODB_GROUP_SIDECAR_MIN_ROWS", "1");
    std::env::remove_var("NONODB_AGGREGATE_ALLOW_SCAN");
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(
        root.path(),
        "docs",
        ShardOptions {
            shards: 3,
            map_size: 64 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    for index in 0..60 {
        docs.insert_one(json!({
            "_id": format!("g{index:03}"),
            "status": if index % 2 == 0 { "paid" } else { "other" },
            "amount": index,
        }))
        .unwrap();
    }
    docs.seal().unwrap();
    let partial = json!({
        "_id": "$status",
        "n": {"$sum": 1},
        "total": {"$sum": "$amount"},
    });
    let pipeline = [json!({"$group": partial.clone()})];
    let error = docs.aggregate(&pipeline).unwrap_err().to_string();
    assert!(error.contains("group spec not materialized"), "{error}");
    assert!(error.contains("NONODB_AGGREGATE_ALLOW_SCAN=1"), "{error}");
    for _ in 0..400 {
        let statuses = docs.group_sidecar_status(&partial);
        if statuses.iter().all(|status| {
            status
                .as_ref()
                .is_some_and(|status| status.state == "ready")
        }) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    let rows = docs.aggregate(&pipeline).unwrap();
    assert_eq!(rows.len(), 2);
    std::env::remove_var("NONODB_GROUP_SIDECAR_MIN_ROWS");
}
