//! T43: cross-shard writes must be honest about partial persistence and
//! idempotent when the caller supplies a request identity.
//!
//! The failpoints are process-global environment variables, so every scenario
//! runs inside one test and always clears the failpoint before the next step.

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::Error;
use serde_json::{json, Value};

fn options(shards: u32) -> ShardOptions {
    ShardOptions {
        shards: shards as usize,
        map_size: 16 * 1024 * 1024,
        ..Default::default()
    }
}

fn ids_for_every_shard(collection: &ShardedCollection) -> Vec<String> {
    let shards = collection.shard_count();
    let mut found: Vec<Option<String>> = vec![None; shards];
    for index in 0..10_000usize {
        let id = format!("t43-{index:04}");
        let shard = collection.route_shard(&id);
        found[shard].get_or_insert(id);
        if found.iter().all(Option::is_some) {
            return found.into_iter().flatten().collect();
        }
    }
    panic!("could not find one id per shard");
}

fn docs(ids: &[String]) -> Vec<Value> {
    ids.iter()
        .enumerate()
        .map(|(index, id)| json!({"_id": id, "v": index}))
        .collect()
}

fn set_failpoint(shard: usize, phase: &str) {
    std::env::set_var("NONODB_SHARD_WRITE_FAIL_SHARD", shard.to_string());
    std::env::set_var("NONODB_SHARD_WRITE_FAIL_PHASE", phase);
}

fn clear_failpoint() {
    std::env::remove_var("NONODB_SHARD_WRITE_FAIL_SHARD");
    std::env::remove_var("NONODB_SHARD_WRITE_FAIL_PHASE");
}

fn partial(error: Error) -> (Vec<u32>, Vec<u32>, bool) {
    match error {
        Error::PartialCommit(details) => {
            let nonodb_core::error::PartialCommitDetails {
                committed_shards,
                failed_shards,
                retry_safe,
                ..
            } = *details;
            (
                committed_shards,
                failed_shards.iter().map(|failure| failure.shard).collect(),
                retry_safe,
            )
        }
        other => panic!("expected partial_commit, got {other}"),
    }
}

#[test]
fn sharded_writes_are_honest_and_retry_idempotent() {
    // All shards succeed, and replaying the same request id is a no-op.
    let all_root = tempfile::tempdir().unwrap();
    let all = ShardedCollection::create(all_root.path(), "docs", options(3)).unwrap();
    let ids = ids_for_every_shard(&all);
    let batch = docs(&ids);
    assert_eq!(
        all.insert_many_with_request(&batch, Some("req-all"))
            .unwrap(),
        ids
    );
    assert_eq!(all.count(&json!({})).unwrap(), ids.len());
    assert_eq!(
        all.insert_many_with_request(&batch, Some("req-all"))
            .unwrap(),
        ids
    );
    assert_eq!(
        all.count(&json!({})).unwrap(),
        ids.len(),
        "retry must not duplicate inserts"
    );

    // One shard fails before commit: other shards may commit, but the caller
    // gets a typed partial commit and the failed shard keeps no rows.
    let before_root = tempfile::tempdir().unwrap();
    let before = ShardedCollection::create(before_root.path(), "docs", options(3)).unwrap();
    let ids = ids_for_every_shard(&before);
    let failed_shard = before.route_shard(&ids[1]);
    let mut expected_committed: Vec<u32> = (0..3)
        .filter(|shard| *shard != failed_shard)
        .map(|shard| shard as u32)
        .collect();
    expected_committed.sort_unstable();
    set_failpoint(failed_shard, "before_commit");
    let error = before
        .insert_many_with_request(&docs(&ids), Some("req-before"))
        .unwrap_err();
    clear_failpoint();
    let (committed, failed, retry_safe) = partial(error);
    assert_eq!(committed, expected_committed);
    assert_eq!(failed, vec![failed_shard as u32]);
    assert!(retry_safe);
    assert_eq!(before.count(&json!({})).unwrap(), ids.len() - 1);
    assert!(before.find_by_key(&ids[1]).unwrap().is_none());

    // Retrying the same request finishes only the failed shard.
    assert_eq!(
        before
            .insert_many_with_request(&docs(&ids), Some("req-before"))
            .unwrap(),
        ids
    );
    assert_eq!(before.count(&json!({})).unwrap(), ids.len());

    // One shard fails after its data and idempotency marker committed. The
    // caller still sees a partial error, but the retry finds the marker and
    // does not insert the document twice.
    let after_root = tempfile::tempdir().unwrap();
    let after = ShardedCollection::create(after_root.path(), "docs", options(3)).unwrap();
    let ids = ids_for_every_shard(&after);
    let failed_shard = after.route_shard(&ids[2]);
    let mut expected_committed: Vec<u32> = (0..3)
        .filter(|shard| *shard != failed_shard)
        .map(|shard| shard as u32)
        .collect();
    expected_committed.sort_unstable();
    set_failpoint(failed_shard, "after_commit");
    let error = after
        .insert_many_with_request(&docs(&ids), Some("req-after"))
        .unwrap_err();
    clear_failpoint();
    let (committed, failed, retry_safe) = partial(error);
    assert_eq!(committed, expected_committed);
    assert_eq!(failed, vec![failed_shard as u32]);
    assert!(retry_safe);
    // The failed shard's data is durable even though its response was lost.
    assert_eq!(after.count(&json!({})).unwrap(), ids.len());
    assert_eq!(
        after
            .insert_many_with_request(&docs(&ids), Some("req-after"))
            .unwrap(),
        ids
    );
    assert_eq!(
        after.count(&json!({})).unwrap(),
        ids.len(),
        "post-commit failure retry must not duplicate inserts"
    );

    // Without a request id, a partial write is never retry-safe and never
    // reported as success.
    let plain_root = tempfile::tempdir().unwrap();
    let plain = ShardedCollection::create(plain_root.path(), "docs", options(3)).unwrap();
    let ids = ids_for_every_shard(&plain);
    let failed_shard = plain.route_shard(&ids[0]);
    set_failpoint(failed_shard, "before_commit");
    let error = plain.insert_many(&docs(&ids)).unwrap_err();
    clear_failpoint();
    let (_, failed, retry_safe) = partial(error);
    assert_eq!(failed, vec![failed_shard as u32]);
    assert!(!retry_safe);

    // Multi-shard update and delete use the same typed partial contract.
    let mutate_root = tempfile::tempdir().unwrap();
    let mutate = ShardedCollection::create(mutate_root.path(), "docs", options(3)).unwrap();
    let ids = ids_for_every_shard(&mutate);
    mutate.insert_many(&docs(&ids)).unwrap();
    let failed_shard = mutate.route_shard(&ids[1]);
    set_failpoint(failed_shard, "before_commit");
    let error = mutate
        .update(&json!({}), &json!({"$set": {"v": 99}}), true)
        .unwrap_err();
    clear_failpoint();
    match error {
        Error::PartialCommit(details) => {
            let nonodb_core::error::PartialCommitDetails {
                operation,
                committed_shards,
                failed_shards,
                retry_safe,
                ..
            } = *details;
            assert_eq!(operation, "update");
            assert_eq!(committed_shards.len(), 2);
            assert_eq!(failed_shards[0].shard, failed_shard as u32);
            assert!(!retry_safe);
        }
        other => panic!("expected partial update, got {other}"),
    }

    // A batch confined to one shard keeps the original all-or-nothing
    // semantics: a duplicate aborts the whole shard transaction.
    let single_root = tempfile::tempdir().unwrap();
    let single = ShardedCollection::create(single_root.path(), "docs", options(3)).unwrap();
    let shard = 0usize;
    let mut same_shard = Vec::new();
    for index in 0..10_000usize {
        let id = format!("single-{index:04}");
        if single.route_shard(&id) == shard {
            same_shard.push(id);
            if same_shard.len() == 2 {
                break;
            }
        }
    }
    single
        .insert_one(json!({"_id": same_shard[0], "v": 1}))
        .unwrap();
    let error = single
        .insert_many(&[
            json!({"_id": same_shard[1], "v": 2}),
            json!({"_id": same_shard[0], "v": 3}),
        ])
        .unwrap_err();
    assert!(matches!(error, Error::DuplicateKey(_)), "{error}");
    assert!(
        single.find_by_key(&same_shard[1]).unwrap().is_none(),
        "single-shard batch must roll back completely"
    );
}
