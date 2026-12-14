//! Limits on a sharded logical collection must mean the same thing as on one
//! store: no silent truncation, and a per-request budget is not multiplied by
//! the shard count.

use nonodb_core::shard::{ShardKey, ShardOptions, ShardedCollection};
use nonodb_core::Error;
use serde_json::json;
use tempfile::TempDir;

const PAYLOAD_BYTES: usize = 1_000_000;
const DOCS_PER_SHARD: usize = 34;

fn sharded(dir: &TempDir) -> ShardedCollection {
    ShardedCollection::create(
        dir.path(),
        "docs",
        ShardOptions {
            shards: 2,
            map_size: 256 * 1024 * 1024,
            key: ShardKey::Suffix,
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn lookup_result_budget_is_one_global_budget_not_per_shard() {
    let dir = TempDir::new().unwrap();
    let docs = sharded(&dir);
    let payload = "x".repeat(PAYLOAD_BYTES);
    let mut ids: Vec<String> = Vec::with_capacity(DOCS_PER_SHARD * 2);
    let mut batch = Vec::with_capacity(DOCS_PER_SHARD * 2);
    for index in 0..DOCS_PER_SHARD * 2 {
        // Suffix routing keeps an exact, deterministic shard placement.
        let id = format!("d{index:04}-s{}", index % 2);
        ids.push(id.clone());
        batch.push(json!({"_id": id, "payload": payload}));
    }
    docs.insert_many(&batch).unwrap();

    // Each shard on its own is below the 64 MiB budget: 34 x ~1 MB.
    let values = |shard: usize| -> Vec<serde_json::Value> {
        ids.iter()
            .filter(|id| id.ends_with(&format!("-s{shard}")))
            .map(|id| json!(id))
            .collect()
    };
    for shard in 0..2 {
        let rows = docs
            .collection(shard)
            .unwrap()
            .lookup_fields(&["_id".to_string()], &values(shard), None)
            .unwrap();
        assert_eq!(rows.len(), DOCS_PER_SHARD);
        assert!(rows.iter().all(Option::is_some));
    }

    // The logical response is the sum of both shards and crosses 64 MiB, so it
    // must fail with `result_too_large` instead of returning a short page.
    let all: Vec<serde_json::Value> = ids.iter().map(|id| json!(id)).collect();
    let error = docs
        .lookup_fields(&["_id".to_string()], &all, None)
        .unwrap_err();
    match error {
        Error::ResultTooLarge(bytes, limit) => {
            assert!(bytes > limit, "{bytes} should exceed {limit}");
            assert_eq!(limit, nonodb_core::MAX_LOOKUP_RESPONSE_BYTES);
        }
        other => panic!("expected result_too_large, got {other:?}"),
    }
}
