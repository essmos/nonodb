//! Sharded reindex restart/resume contract.
//!
//! The stop-after failpoint is compiled only with `debug_assertions`; in a
//! release build the failpoint is inert and only the full pass runs.

use std::sync::Mutex;

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::VectorMetric;
use serde_json::{json, Value};

/// Reindex failpoints are process-global environment variables.
static FAILPOINT: Mutex<()> = Mutex::new(());

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 64 * 1024 * 1024,
        ..Default::default()
    }
}

fn build(root: &std::path::Path) -> ShardedCollection {
    let c = ShardedCollection::create(root, "docs", options(3)).unwrap();
    for i in 0..30 {
        c.insert_one(json!({
            "_id": format!("doc-{i:03}"),
            "body": "rust database engine",
            "name": "hello",
            "embedding": [1.0, 0.0],
        }))
        .unwrap();
    }
    c.create_text_index("body").unwrap();
    c.create_fuzzy_index("name").unwrap();
    c.create_vector_index("embedding", 2, VectorMetric::Cosine)
        .unwrap();
    c
}

fn per_shard_status(report: &Value) -> Vec<Value> {
    report["per_shard"].as_array().cloned().unwrap_or_default()
}

#[test]
fn sharded_reindex_resumes_after_restart_with_per_shard_progress() {
    let _guard = FAILPOINT.lock().unwrap();
    let root = tempfile::tempdir().unwrap();
    let c = build(root.path());

    // Interrupt after two shards: the marker must survive the failure.
    std::env::set_var("NONODB_SHARD_REINDEX_STOP_AFTER", "2");
    let error = c.reindex().unwrap_err();
    std::env::remove_var("NONODB_SHARD_REINDEX_STOP_AFTER");
    assert!(
        error.to_string().contains("stopped after shard"),
        "typed interruption: {error}"
    );

    let progress = c.reindex_progress().unwrap().expect("progress marker");
    assert_eq!(progress["shards"], json!(3));
    assert_eq!(
        progress["completed"],
        json!(2),
        "two shards recorded before the restart"
    );
    let statuses = per_shard_status(&progress);
    assert_eq!(statuses.len(), 3, "one row per shard");
    let done: Vec<&Value> = statuses
        .iter()
        .filter(|row| row["status"] == json!("done"))
        .collect();
    let pending: Vec<&Value> = statuses
        .iter()
        .filter(|row| row["status"] == json!("pending"))
        .collect();
    assert_eq!(done.len(), 2);
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0]["shard"], json!(2), "only shard 2 is pending");
    for row in done {
        assert!(
            row["duration_ms"].as_u64().is_some(),
            "per-shard timing recorded: {row}"
        );
        assert!(
            row["reindexed"].as_u64().unwrap() >= 3,
            "per-shard index count recorded: {row}"
        );
    }

    // Restart: the second pass must skip the two finished shards.
    let report = c.reindex().unwrap();
    assert_eq!(report["shards"], json!(3));
    assert_eq!(report["resumed"], json!(true));
    let rows = per_shard_status(&report);
    assert_eq!(rows.len(), 3, "full per-shard evidence after resume");
    assert!(rows.iter().all(|row| row["status"] == json!("done")));
    assert_eq!(
        report["reindexed"].as_u64().unwrap(),
        rows.iter()
            .map(|row| row["reindexed"].as_u64().unwrap())
            .sum::<u64>(),
        "resume must not re-count or double-add shards"
    );

    // A finished rebuild drops the marker, so the next run is a full pass.
    assert!(
        c.reindex_progress().unwrap().is_none(),
        "marker removed on completion"
    );
    let rerun = c.reindex().unwrap();
    assert_eq!(rerun["resumed"], json!(false));

    // Indexes still answer after the resumed rebuild.
    let status = c.search_index_status().unwrap();
    assert_eq!(status.len(), 3);
    assert!(status.iter().all(|shard| shard["text"] == json!(["body"])));

    // Reopen from disk (process restart) and confirm the collection is intact.
    drop(c);
    let reopened = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(reopened.search_index_status().unwrap().len(), 3);
    assert_eq!(
        reopened.count(&json!({})).unwrap(),
        30,
        "all documents survive the interrupt/resume cycle"
    );
}

#[test]
fn sharded_reindex_resumes_after_a_real_shard_error() {
    let _guard = FAILPOINT.lock().unwrap();
    let root = tempfile::tempdir().unwrap();
    let c = build(root.path());

    std::env::set_var("NONODB_SHARD_REINDEX_FAIL_SHARD", "1");
    let error = c.reindex().unwrap_err();
    std::env::remove_var("NONODB_SHARD_REINDEX_FAIL_SHARD");
    assert!(
        matches!(error, nonodb_core::Error::ShardedUnsupported { .. }),
        "typed shard failure: {error}"
    );
    let text = error.to_string();
    assert!(text.contains("shard 1"), "names the failed shard: {text}");
    assert!(text.contains("injected reindex failure"), "{text}");

    let progress = c.reindex_progress().unwrap().expect("marker survives");
    assert_eq!(progress["completed"], json!(1), "shard 0 finished");
    let rows = per_shard_status(&progress);
    assert_eq!(rows[0]["status"], json!("done"));
    assert_eq!(rows[1]["status"], json!("pending"));
    assert_eq!(rows[2]["status"], json!("pending"));

    let report = c.reindex().unwrap();
    assert_eq!(report["resumed"], json!(true));
    assert_eq!(report["completed_before_start"], json!(1));
    let rows = per_shard_status(&report);
    assert!(rows.iter().all(|row| row["status"] == json!("done")));
    assert_eq!(
        report["reindexed"].as_u64().unwrap(),
        rows.iter()
            .map(|row| row["reindexed"].as_u64().unwrap())
            .sum::<u64>(),
        "resume must not re-index or re-count shard 0"
    );
    assert!(c.reindex_progress().unwrap().is_none());
    assert!(c
        .search_index_status()
        .unwrap()
        .iter()
        .all(|shard| { shard["text"] == json!(["body"]) && shard["fuzzy"] == json!(["name"]) }));
}

#[test]
fn sharded_reindex_progress_reports_per_shard_and_per_index() {
    let _guard = FAILPOINT.lock().unwrap();
    let root = tempfile::tempdir().unwrap();
    let c = build(root.path());

    std::env::set_var("NONODB_SHARD_REINDEX_STOP_AFTER", "1");
    c.reindex().unwrap_err();
    std::env::remove_var("NONODB_SHARD_REINDEX_STOP_AFTER");

    let progress = c.reindex_progress().unwrap().expect("progress marker");
    assert_eq!(progress["catalog_version"], json!(c.catalog_version()));
    assert_eq!(
        progress["per_index"],
        json!({"secondary": 0, "text": 1, "fuzzy": 1, "vector": 1}),
        "per-index totals across completed shards"
    );
    let rows = per_shard_status(&progress);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["text"], json!(["body"]));
    assert_eq!(rows[0]["fuzzy"], json!(["name"]));
    assert_eq!(rows[0]["vector"], json!(["embedding"]));
    for row in &rows[1..] {
        assert_eq!(row["status"], json!("pending"));
        assert_eq!(row["text"], json!([]));
        assert_eq!(row["fuzzy"], json!([]));
        assert_eq!(row["vector"], json!([]));
    }
}

#[test]
fn sharded_reindex_rejects_stale_marker() {
    let _guard = FAILPOINT.lock().unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let c = build(root.path());
    let marker = root.path().join("docs").join("reindex-progress.json");
    let stale = json!({
        "schema": 1,
        "shards": 3,
        "completed": [0],
        "per_shard": [
            {"shard": 0, "status": "done", "reindexed": 3, "duration_ms": 1,
             "secondary": [], "text": ["body"], "fuzzy": ["name"], "vector": ["embedding"]}
        ],
        "reindexed": 3,
        "catalog_version": 999,
    });
    std::fs::write(&marker, serde_json::to_vec_pretty(&stale).unwrap()).unwrap();

    let error = c.reindex().unwrap_err();
    assert!(
        matches!(error, nonodb_core::Error::ShardedUnsupported { .. }),
        "typed stale marker: {error}"
    );
    let text = error.to_string();
    assert!(text.contains("stale resume marker"), "{text}");
    assert!(text.contains("999"), "{text}");
    assert!(
        marker.exists(),
        "rejecting must not silently drop the marker"
    );

    // Clearing the marker is the documented recovery path.
    std::fs::remove_file(&marker).unwrap();
    let report = c.reindex().unwrap();
    assert_eq!(report["resumed"], json!(false));
    assert_eq!(report["shards"], json!(3));
}

#[test]
fn sharded_reindex_resumes_after_reopen() {
    let _guard = FAILPOINT.lock().unwrap();
    let root = tempfile::tempdir().unwrap();
    let c = build(root.path());
    std::env::set_var("NONODB_SHARD_REINDEX_STOP_AFTER", "1");
    c.reindex().unwrap_err();
    std::env::remove_var("NONODB_SHARD_REINDEX_STOP_AFTER");
    drop(c);

    let reopened = ShardedCollection::open(root.path(), "docs").unwrap();
    let progress = reopened
        .reindex_progress()
        .unwrap()
        .expect("marker survives reopen");
    assert_eq!(progress["completed"], json!(1));
    let report = reopened.reindex().unwrap();
    assert_eq!(report["resumed"], json!(true));
    assert!(per_shard_status(&report)
        .iter()
        .all(|row| row["status"] == json!("done")));
    assert_eq!(reopened.count(&json!({})).unwrap(), 30);
}
