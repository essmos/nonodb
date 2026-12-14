//! Exercise the sharded group-sidecar contract on a disposable temp root.
use std::path::PathBuf;
use std::time::{Duration, Instant};

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::Store;
use serde_json::{json, Value};

fn group() -> Value {
    json!({
        "_id": "$status",
        "n": {"$sum": 1},
        "count": {"$count": {}},
        "avg": {"$avg": "$amount"},
        "min": {"$min": "$amount"},
        "max": {"$max": "$amount"},
    })
}

fn agg(coll: &ShardedCollection, pipeline: &[Value]) -> Result<Vec<Value>, String> {
    coll.aggregate(pipeline).map_err(|error| format!("{error}"))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let out = PathBuf::from(std::env::args().nth(1).expect("output path"));
    let root = tempfile::tempdir()?;
    let docs = ShardedCollection::create(
        root.path(),
        "docs",
        ShardOptions {
            shards: 3,
            map_size: 64 * 1024 * 1024,
            ..Default::default()
        },
    )?;
    let mut source_docs = Vec::new();
    for index in 0..60 {
        let doc = json!({
            "_id": format!("sc-{index:03}"),
            "status": if index % 2 == 0 { "paid" } else { "other" },
            "amount": index as f64 + 0.5,
        });
        docs.insert_one(doc.clone())?;
        source_docs.push(doc);
    }
    // Missing/null group keys must be represented as the explicit `_id:null`
    // group, not silently dropped from the materialized sidecar.
    let null_doc = json!({"_id": "sc-null", "amount": 999.5});
    docs.insert_one(null_doc.clone())?;
    source_docs.push(null_doc);
    docs.seal()?;
    let local_root = tempfile::tempdir()?;
    let local_store = Store::open(local_root.path())?;
    let local = local_store.collection("ref")?;
    for doc in &source_docs {
        local.insert_one(doc.clone())?;
    }
    let pipeline = [json!({"$group": group()})];
    let trigger = agg(&docs, &pipeline);
    let mut statuses = docs.group_sidecar_status(&group());
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        statuses = docs.group_sidecar_status(&group());
        if statuses
            .iter()
            .all(|status| status.as_ref().is_some_and(|s| s.state == "ready"))
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    // The first aggregate triggered the background build and returned the
    // typed guard error; a successful aggregate below proves it became ready.
    let ready_observed = trigger.is_err();
    let before = agg(&docs, &pipeline)?;
    let local_before = local
        .aggregate(&pipeline)
        .map_err(|error| format!("{error}"))?;
    let b_parity_exact = before == local_before;
    let empty_match = agg(&docs, &[json!({"$match": {}}), json!({"$group": group()})])?;
    docs.update(
        &json!({"_id": "sc-000"}),
        &json!({"$set": {"status": "refunded"}}),
        false,
    )?;
    let after_update = agg(&docs, &pipeline)?;
    docs.delete(&json!({"_id": "sc-001"}), false)?;
    let after_delete = agg(&docs, &pipeline)?;
    drop(docs);
    let reopened = ShardedCollection::open(root.path(), "docs")?;
    let after_restart = agg(&reopened, &pipeline)?;
    reopened.insert_one(json!({"_id": "sc-open", "status": "open", "amount": 1}))?;
    let open_error = agg(&reopened, &pipeline).err();
    let filtered_error = agg(
        &reopened,
        &[
            json!({"$match": {"status": "paid"}}),
            json!({"$group": {"_id": "$status", "n": {"$sum": 1}}}),
        ],
    )
    .err();
    std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
    let nonmergeable_error = agg(
        &reopened,
        &[json!({"$group": {"_id": "$status", "vals": {"$addToSet": "$status"}}})],
    )
    .err();
    std::env::remove_var("NONODB_AGGREGATE_ALLOW_SCAN");
    let open_bucket_typed = open_error
        .as_deref()
        .is_some_and(|error| error.starts_with("group spec not materialized:"));
    let filtered_typed = filtered_error
        .as_deref()
        .is_some_and(|error| error.starts_with("group spec not materialized:"));
    let nonmergeable_typed = nonmergeable_error
        .as_deref()
        .is_some_and(|error| error.starts_with("sharded:"));
    let report = json!({
        "trigger_error": trigger.err(),
        "sidecar_status": statuses,
        "before": before,
        "local_before": local_before,
        "b_parity_exact": b_parity_exact,
        "empty_match": empty_match,
        "after_update": after_update,
        "after_delete": after_delete,
        "after_restart": after_restart,
        "open_bucket_error": open_error,
        "filtered_group_error": filtered_error,
        "nonmergeable_error": nonmergeable_error,
        "checks": {
            "trigger_waited_for_sidecar": ready_observed,
            "b_parity_exact": b_parity_exact,
            "empty_match_matches_before": empty_match == before,
            "null_group_present": before.iter().any(|row| row.get("_id") == Some(&json!(null))),
            "update_is_visible": after_update.iter().any(|row| row.get("_id") == Some(&json!("refunded"))),
            "delete_is_visible": after_delete.iter().all(|row| row.get("_id") != Some(&json!("other")) || row.get("n") == Some(&json!(29))),
            "restart_matches_delete": after_restart == after_delete,
            "open_bucket_typed": open_bucket_typed,
            "filtered_group_typed": filtered_typed,
            "nonmergeable_typed": nonmergeable_typed,
        }
    });
    std::fs::write(out, serde_json::to_vec_pretty(&report)?)?;
    Ok(())
}
