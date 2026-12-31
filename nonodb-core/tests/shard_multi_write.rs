//! T7: multi-write v1 correctness without atomicity.
//!
//! These tests pin the caller-visible contract of a logical multi-write that
//! fans out across shards:
//!
//! * a partial commit names every committed shard *and* the ids/rows that
//!   became durable there, so a caller can reconcile without re-reading;
//! * a retry with the same `request_id` finishes only the failed shards and
//!   never duplicates or loses a document;
//! * `$currentDate` resolves to one instant for the whole logical write and is
//!   the value recorded in the audit trail.

use std::collections::BTreeSet;
use std::sync::Mutex;

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::Error;
use serde_json::{json, Value};

/// The failpoint is process-global, so the two scenarios in this binary must
/// never overlap.
static FAILPOINT_LOCK: Mutex<()> = Mutex::new(());

fn options(shards: u32) -> ShardOptions {
    ShardOptions {
        shards: shards as usize,
        map_size: 16 * 1024 * 1024,
        ..Default::default()
    }
}

/// Two ids per shard, returned interleaved so the caller's input order differs
/// from the per-shard grouping.
fn two_ids_per_shard(collection: &ShardedCollection) -> Vec<Vec<String>> {
    let shards = collection.shard_count();
    let mut found: Vec<Vec<String>> = vec![Vec::new(); shards];
    for index in 0..10_000usize {
        let id = format!("t7-{index:04}");
        let shard = collection.route_shard(&id);
        if found[shard].len() < 2 && !found.iter().flatten().any(|seen| seen == &id) {
            found[shard].push(id);
        }
        if found.iter().all(|ids| ids.len() == 2) {
            return found;
        }
    }
    panic!("could not find two ids per shard");
}

fn interleaved(ids: &[Vec<String>]) -> Vec<String> {
    let mut out = Vec::new();
    for round in 0..2usize {
        for per_shard in ids {
            out.push(per_shard[round].clone());
        }
    }
    out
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

type PartialSummary = (Vec<u32>, Vec<(u32, Vec<Value>, u64)>, Vec<u32>, bool);

fn partial(error: Error) -> PartialSummary {
    match error {
        Error::PartialCommit(details) => {
            let nonodb_core::error::PartialCommitDetails {
                committed_shards,
                written,
                failed_shards,
                retry_safe,
                ..
            } = *details;
            (
                committed_shards,
                written
                    .into_iter()
                    .map(|report| (report.shard, report.ids, report.rows))
                    .collect(),
                failed_shards.iter().map(|failure| failure.shard).collect(),
                retry_safe,
            )
        }
        other => panic!("expected partial_commit, got {other}"),
    }
}

#[test]
fn partial_write_names_per_shard_ids_and_retries_without_duplicates() {
    let _serial = FAILPOINT_LOCK
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    // Everything the caller needs to reconcile is in the typed error: which
    // shards committed and, per shard, exactly which ids are durable.
    let root = tempfile::tempdir().unwrap();
    let collection = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let ids = two_ids_per_shard(&collection);
    let batch = interleaved(&ids);
    let failed_shard = collection.route_shard(&batch[1]);

    set_failpoint(failed_shard, "before_commit");
    let error = collection
        .insert_many_with_request(&docs(&batch), Some("req-t7-1"))
        .unwrap_err();
    clear_failpoint();
    let (committed, written, failed, retry_safe) = partial(error);
    assert_eq!(failed, vec![failed_shard as u32]);
    assert!(retry_safe, "a request_id makes the retry safe");
    assert_eq!(
        committed,
        written
            .iter()
            .map(|(shard, _, _)| *shard)
            .collect::<Vec<_>>(),
        "per-shard report must agree with committed_shards and stay ascending"
    );

    // The failed shard kept nothing; every committed shard reports the ids the
    // caller sent to it, in input order.
    let expected_written: Vec<(u32, Vec<Value>, u64)> = (0..3u32)
        .filter(|shard| *shard != failed_shard as u32)
        .map(|shard| {
            let expected = ids[shard as usize]
                .iter()
                .map(|id| json!(id))
                .collect::<Vec<Value>>();
            (shard, expected, 2)
        })
        .collect();
    assert_eq!(written, expected_written);
    let durable: BTreeSet<String> = written
        .iter()
        .flat_map(|(_, ids, _)| ids.iter().map(Value::to_string))
        .collect();
    assert_eq!(durable.len(), batch.len() - 2);
    assert!(collection.find_by_key(&batch[1]).unwrap().is_none());

    // Retry finishes the missing shard only, returns ids in input order, and a
    // second replay is still a no-op.
    assert_eq!(
        collection
            .insert_many_with_request(&docs(&batch), Some("req-t7-1"))
            .unwrap(),
        batch
    );
    assert_eq!(collection.count(&json!({})).unwrap(), batch.len());
    assert_eq!(
        collection
            .insert_many_with_request(&docs(&batch), Some("req-t7-1"))
            .unwrap(),
        batch
    );
    assert_eq!(
        collection.count(&json!({})).unwrap(),
        batch.len(),
        "replaying the request must not duplicate documents"
    );

    // Without a request id the partial result is still fully described, but it
    // is explicitly not retry-safe: no silent all-or-nothing claim.
    let plain_root = tempfile::tempdir().unwrap();
    let plain = ShardedCollection::create(plain_root.path(), "docs", options(3)).unwrap();
    let ids = two_ids_per_shard(&plain);
    let batch = interleaved(&ids);
    let failed_shard = plain.route_shard(&batch[0]);
    set_failpoint(failed_shard, "before_commit");
    let error = plain.insert_many(&docs(&batch)).unwrap_err();
    clear_failpoint();
    let (committed, written, failed, retry_safe) = partial(error);
    assert!(!retry_safe);
    assert_eq!(failed, vec![failed_shard as u32]);
    assert!(!committed.is_empty());
    assert_eq!(written.len(), committed.len());
    assert_eq!(
        plain.count(&json!({})).unwrap(),
        batch.len() - 2,
        "committed shards are durable, the failed shard is not"
    );
    assert!(
        written
            .iter()
            .all(|(shard, ids, rows)| *shard != failed_shard as u32
                && !ids.is_empty()
                && *rows == ids.len() as u64),
        "per-shard ids and row counts must describe the committed shards only"
    );

    // The same report shape covers update/delete multi, where the per-shard
    // figure is the number of rows the filter changed.
    set_failpoint(failed_shard, "before_commit");
    let error = plain
        .update(&json!({}), &json!({"$set": {"v": 99}}), true)
        .unwrap_err();
    clear_failpoint();
    let (committed, written, failed, retry_safe) = partial(error);
    assert_eq!(failed, vec![failed_shard as u32]);
    assert!(!retry_safe);
    assert_eq!(written.len(), committed.len());
    assert_eq!(
        written.iter().map(|(_, _, rows)| *rows).sum::<u64>(),
        4,
        "two committed shards changed two rows each"
    );
    assert!(written.iter().all(|(_, ids, _)| ids.is_empty()));
}

#[test]
fn current_date_resolves_once_for_a_multi_shard_write() {
    let _serial = FAILPOINT_LOCK
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let mut collection = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    collection.set_history(10).unwrap();
    let batch: Vec<Value> = (0..30)
        .map(|index| json!({"_id": format!("t7-date-{index:03}"), "v": index}))
        .collect();
    collection.insert_many(&batch).unwrap();
    let mut touched = BTreeSet::new();
    for doc in &batch {
        touched.insert(collection.route_shard(doc["_id"].as_str().unwrap()));
    }
    assert_eq!(touched.len(), 3, "the write must really span three shards");

    let modified = collection
        .update(
            &json!({}),
            &json!({"$currentDate": {"updated_at": true}}),
            true,
        )
        .unwrap();
    assert_eq!(modified, batch.len());

    let rows = collection
        .find(&nonodb_core::collection::FindQuery::default())
        .unwrap();
    let instants: BTreeSet<String> = rows
        .iter()
        .map(|row| row["updated_at"].to_string())
        .collect();
    assert_eq!(
        instants.len(),
        1,
        "one multi-write must store one instant on every shard, got {instants:?}"
    );
    let instant = instants.into_iter().next().unwrap();

    // The audit trail records that same value, not a per-shard timestamp.
    let history = collection
        .history(rows[0]["_id"].as_str().unwrap(), None, true)
        .unwrap();
    assert_eq!(history[0].op, "update");
    assert_eq!(
        history[0].doc.as_ref().unwrap()["updated_at"].to_string(),
        instant,
        "history must carry the write's instant"
    );

    // A BSON timestamp spec resolves to one value too.
    let modified = collection
        .update(
            &json!({}),
            &json!({"$currentDate": {"ts": {"$type": "timestamp"}}}),
            true,
        )
        .unwrap();
    assert_eq!(modified, batch.len());
    let rows = collection
        .find(&nonodb_core::collection::FindQuery::default())
        .unwrap();
    let stamps: BTreeSet<String> = rows.iter().map(|row| row["ts"].to_string()).collect();
    assert_eq!(stamps.len(), 1, "one timestamp value across shards");
}

#[test]
fn partial_commit_reports_visible_object_id_values() {
    let _serial = FAILPOINT_LOCK
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let collection = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let mut per_shard: Vec<Option<Value>> = vec![None; collection.shard_count()];
    for index in 0..10_000u64 {
        let oid = json!({"$oid": format!("64b64c0000000000{index:08x}")});
        let key = nonodb_core::id::key_from_value(&oid).unwrap();
        let shard = collection.route_shard(&key);
        if per_shard[shard].is_none() {
            per_shard[shard] = Some(oid);
        }
    }
    let batch: Vec<Value> = per_shard
        .into_iter()
        .enumerate()
        .map(|(shard, oid)| json!({"_id": oid.unwrap(), "shard": shard}))
        .collect();
    let failed_key = nonodb_core::id::key_from_value(&batch[1]["_id"]).unwrap();
    let failed_shard = collection.route_shard(&failed_key);

    set_failpoint(failed_shard, "before_commit");
    let error = collection.insert_many(&batch).unwrap_err();
    clear_failpoint();
    match error {
        Error::PartialCommit(details) => {
            assert!(!details.written.is_empty());
            for report in &details.written {
                assert!(!report.ids.is_empty());
                for id in &report.ids {
                    assert!(id.is_object(), "expected ObjectId value, got {id}");
                    let expected = batch
                        .iter()
                        .find(|doc| &doc["_id"] == id)
                        .unwrap_or_else(|| panic!("unexpected written id {id}"));
                    assert_eq!(expected["shard"].as_u64().unwrap() as u32, report.shard);
                }
            }
            assert!(details.written.iter().all(|report| report.ids.len() == 1));
        }
        other => panic!("expected partial_commit, got {other}"),
    }
}
