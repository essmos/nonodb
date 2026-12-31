use std::sync::{Mutex, MutexGuard};

use nonodb_core::shard::{
    add_shard, resume_reshard, rollback_reshard, ShardKey, ShardOptions, ShardedCollection,
};
use nonodb_core::shard_replication::sharded_readiness;
use nonodb_core::{CollectionProfile, Error, FindQuery, IndexSpec, Store};
use serde_json::{json, Value};

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn env_lock() -> MutexGuard<'static, ()> {
    ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner())
}

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 64 * 1024 * 1024,
        ..Default::default()
    }
}

fn doc(id: &str, value: i64) -> Value {
    json!({"_id": id, "v": value, "nested": {"n": value % 7}})
}

#[test]
fn sharded_point_ops_and_scatter_find() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    assert_eq!(docs.shard_count(), 3);

    for index in 0..30 {
        docs.insert_one(doc(&format!("d{index:03}"), index))
            .unwrap();
    }
    assert_eq!(docs.count(&json!({})).unwrap(), 30);
    assert_eq!(docs.find_by_key("d007").unwrap().unwrap()["v"], 7);

    let found = docs
        .find(&FindQuery {
            filter: json!({}),
            sort: vec![("v".into(), -1)],
            limit: Some(5),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(found.len(), 5);
    assert_eq!(found[0]["v"], 29);
    assert_eq!(found[4]["v"], 25);

    let page = docs
        .find(&FindQuery {
            filter: json!({}),
            sort: vec![("v".into(), 1)],
            skip: 5,
            limit: Some(5),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.len(), 5);
    assert_eq!(page[0]["v"], 5);
    assert_eq!(page[4]["v"], 9);

    let mut streamed = Vec::new();
    docs.find_stream(
        &FindQuery {
            filter: json!({}),
            limit: Some(5),
            ..Default::default()
        },
        |doc| {
            streamed.push(doc);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(streamed.len(), 5);

    assert_eq!(
        docs.update(&json!({"_id": "d007"}), &json!({"$set": {"v": 700}}), false)
            .unwrap(),
        1
    );
    assert_eq!(docs.find_by_key("d007").unwrap().unwrap()["v"], 700);
    assert_eq!(docs.delete(&json!({"_id": "d007"}), false).unwrap(), 1);
    assert!(docs.find_by_key("d007").unwrap().is_none());
    assert_eq!(docs.count(&json!({})).unwrap(), 29);
}

#[test]
fn sharded_upserts_route_exact_id_and_unanchored_defaults() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();

    let outcome = docs
        .update_with_options(
            &json!({"_id": "upserted"}),
            &json!({"$set": {"v": 7}}),
            false,
            true,
            &[],
        )
        .unwrap();
    assert_eq!(
        outcome.upserted_id.as_ref().and_then(Value::as_str),
        Some("upserted")
    );
    assert_eq!(outcome.matched, 0);
    assert_eq!(
        docs.find_by_key("upserted").unwrap().unwrap()["v"],
        json!(7)
    );
    assert_eq!(docs.count(&json!({})).unwrap(), 1);

    // An unanchored upsert generates a UUID string and routes to its shard.
    let unanchored = docs
        .update_with_options(
            &json!({"v": 7, "kind": "unanchored"}),
            &json!({"$set": {"v": 8}}),
            false,
            true,
            &[],
        )
        .unwrap();
    let generated = unanchored
        .upserted_id
        .as_ref()
        .and_then(Value::as_str)
        .expect("unanchored upsert generates a string id");
    assert!(!generated.is_empty());
    assert_eq!(
        docs.find(&FindQuery {
            filter: json!({"kind": "unanchored"}),
            ..Default::default()
        })
        .unwrap()
        .len(),
        1
    );

    // The wire caller can supply an ObjectId default and gets that exact id back.
    let oid = json!({"$oid": "0000000000000000000000aa"});
    let anchored = docs
        .update_with_options_with_id(
            &json!({"kind": "oid-upsert"}),
            &json!({"$set": {"v": 9}}),
            false,
            true,
            &[],
            Some(&oid),
        )
        .unwrap();
    assert_eq!(anchored.upserted_id.as_ref(), Some(&oid));
    let found = docs
        .find(&FindQuery {
            filter: json!({"_id": oid}),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0]["_id"], oid);
    assert_eq!(docs.count(&json!({})).unwrap(), 3);

    // A non-exact `_id` predicate is still refused for an upsert.
    let error = docs
        .update_with_options(
            &json!({"_id": {"$in": ["a", "b"]}}),
            &json!({"$set": {"v": 10}}),
            false,
            true,
            &[],
        )
        .unwrap_err();
    assert!(
        matches!(error, Error::InvalidId),
        "unexpected error: {error}"
    );
}

#[test]
fn sharded_object_id_id_roundtrips_and_mixes_with_string_ids() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let object_id = json!({"$oid": "000000000000000000000001"});
    let second_oid = json!({"$oid": "ffffffffffffffffffffffff"});

    let inserted = docs
        .insert_one(json!({"_id": object_id.clone(), "v": 1}))
        .unwrap();
    assert_eq!(inserted, object_id);
    assert_eq!(docs.count(&json!({})).unwrap(), 1);
    let key = nonodb_core::id::key_from_value(&object_id).expect("object id key");
    assert_eq!(docs.find_by_key(&key).unwrap().unwrap()["_id"], object_id);

    // Mixed string/ObjectId batch preserves BSON order: strings before ObjectIds.
    let batch = vec![
        json!({"_id": "string-id", "v": 2}),
        json!({"_id": second_oid.clone(), "v": 3}),
    ];
    let ids = docs.insert_many(&batch).unwrap();
    assert_eq!(
        ids,
        vec![Value::String("string-id".into()), second_oid.clone()]
    );
    let sorted = docs
        .find(&FindQuery {
            filter: json!({}),
            sort: vec![("_id".into(), 1)],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(sorted.len(), 3);
    assert_eq!(sorted[0]["_id"], json!("string-id"));
    assert_eq!(sorted[1]["_id"], object_id);
    assert_eq!(sorted[2]["_id"], second_oid);

    // `$in` over mixed types routes to both shards and finds each document.
    let found = docs
        .find(&FindQuery {
            filter: json!({"_id": {"$in": ["string-id", object_id.clone()]}}),
            sort: vec![("_id".into(), 1)],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(found.len(), 2);

    // Update and delete by ObjectId route to the owning shard.
    assert_eq!(
        docs.update(
            &json!({"_id": object_id.clone()}),
            &json!({"$set": {"v": 11}}),
            false
        )
        .unwrap(),
        1
    );
    let updated = docs
        .find(&FindQuery {
            filter: json!({"_id": object_id.clone()}),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(updated[0]["v"], 11);

    let aggregated = docs
        .aggregate(&[json!({"$match": {"_id": object_id.clone()}})])
        .unwrap();
    assert_eq!(aggregated.len(), 1);
    assert_eq!(aggregated[0]["v"], 11);

    assert_eq!(
        docs.delete(&json!({"_id": object_id.clone()}), false)
            .unwrap(),
        1
    );
    assert_eq!(
        docs.find(&FindQuery {
            filter: json!({"_id": object_id}),
            ..Default::default()
        })
        .unwrap()
        .len(),
        0
    );
}

#[test]
fn sharded_object_id_ttl_hides_expired_documents() {
    let root = tempfile::tempdir().unwrap();
    let mut docs = ShardedCollection::create(root.path(), "ttl_docs", options(2)).unwrap();
    docs.set_ttl_after("ts", 3_600, None).unwrap();
    let now = nonodb_core::ttl::now_ms();
    let expired = now.saturating_sub(2 * 3_600 * 1_000) as i64;
    let live_oid = json!({"$oid": "0000000000000000000000aa"});
    let expired_oid = json!({"$oid": "ffffffffffffffffffffffff"});
    docs.insert_one(json!({
        "_id": expired_oid,
        "ts": nonodb_core::date::canonical(expired),
        "kind": "expired",
    }))
    .unwrap();
    docs.insert_one(json!({
        "_id": live_oid,
        "ts": nonodb_core::date::canonical(now as i64),
        "kind": "live",
    }))
    .unwrap();
    let found = docs.find(&FindQuery::default()).unwrap();
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0]["_id"], live_oid);
    let point = |id: &Value| {
        docs.find(&FindQuery {
            filter: json!({"_id": id}),
            limit: Some(1),
            ..Default::default()
        })
        .unwrap()
    };
    let live = point(&live_oid);
    assert_eq!(live.len(), 1, "{live:?}");
    assert_eq!(live[0]["_id"], live_oid);
    assert!(point(&expired_oid).is_empty());
    assert_eq!(docs.count(&json!({})).unwrap(), 1);
    assert_eq!(docs.count(&json!({"kind": "expired"})).unwrap(), 0);
    assert_eq!(docs.delete(&json!({"_id": live_oid}), false).unwrap(), 1);
    assert_eq!(docs.count(&json!({})).unwrap(), 0);
}

#[test]
fn sharded_aggregate_rejects_unknown_operator_in_facet_pipeline() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    docs.insert_one(doc("a", 1)).unwrap();

    let error = docs
        .aggregate(&[json!({
            "$facet": {
                "a": [{"$match": {"v": {"$bogusOp": 1}}}]
            }
        })])
        .unwrap_err();
    assert!(
        matches!(&error, Error::Query(message) if message.contains("unknown operator: $bogusOp")),
        "unexpected error: {error}"
    );
}

#[test]
fn sharded_limited_find_stays_bounded_after_deletes() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..120 {
        docs.insert_one(doc(&format!("b{index:03}"), index))
            .unwrap();
    }
    for index in (0..120).step_by(2) {
        assert_eq!(
            docs.delete(&json!({"_id": format!("b{index:03}")}), false)
                .unwrap(),
            1
        );
    }
    assert_eq!(docs.count(&json!({})).unwrap(), 60);

    // Raw/open/deleted bookkeeping disables the natural-limit cache. The
    // bounded fallback must still stop at the limit instead of collecting all
    // matching rows.
    let page = docs
        .find(&FindQuery {
            filter: json!({}),
            limit: Some(10),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.len(), 10);

    // Cursor-style `_id` keyset paging with an explicit global order.
    let first = docs
        .find(&FindQuery {
            filter: json!({}),
            sort: vec![("_id".into(), 1)],
            limit: Some(5),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(first.len(), 5);
    let last = first.last().unwrap()["_id"].clone();
    let second = docs
        .find(&FindQuery {
            filter: json!({"_id": {"$gt": last}}),
            sort: vec![("_id".into(), 1)],
            limit: Some(5),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(second.len(), 5);
    assert!(second[0]["_id"].as_str() > first[4]["_id"].as_str());
}

#[test]
fn sharded_aggregation_merges_groups_across_shards() {
    let _env = env_lock();
    std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..60 {
        docs.insert_one(json!({
            "_id": format!("a{index:03}"),
            "status": if index % 2 == 0 { "paid" } else { "other" },
            "amount": index,
        }))
        .unwrap();
    }
    let rows = docs
        .aggregate(&[
            json!({"$match": {}}),
            json!({"$group": {
                "_id": "$status",
                "n": {"$sum": 1},
                "total": {"$sum": "$amount"},
                "min": {"$min": "$amount"},
                "max": {"$max": "$amount"},
                "avg": {"$avg": "$amount"},
            }}),
            json!({"$sort": {"_id": 1}}),
            json!({"$limit": 2}),
        ])
        .unwrap();
    assert_eq!(rows.len(), 2);
    let paid = rows.iter().find(|row| row["_id"] == "paid").unwrap();
    assert_eq!(paid["n"].as_f64(), Some(30.0));
    assert_eq!(paid["total"].as_f64(), Some(870.0));
    assert_eq!(paid["min"].as_f64(), Some(0.0));
    assert_eq!(paid["max"].as_f64(), Some(58.0));
    assert_eq!(paid["avg"].as_f64(), Some(29.0));
}

#[test]
fn sharded_all_group_accumulators_match_local_reference() {
    let _env = env_lock();
    std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
    let root = tempfile::tempdir().unwrap();
    let mut shard_options = options(3);
    shard_options.key = ShardKey::Suffix;
    let docs = ShardedCollection::create(root.path(), "docs", shard_options).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let local_store = Store::open(local_root.path()).unwrap();
    let local = local_store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    let base = 1_700_000_000_000i64;
    // One document per group per shard. This makes the cross-shard order of
    // order-sensitive accumulators unambiguous without requiring a global sort
    // before $group.
    for group in 0..3 {
        for shard in 0..3 {
            let index = group * 3 + shard;
            docs.insert_one(json!({
                "_id": format!("acc-{group}-s{shard}"),
                "g": format!("g{group}"),
                "v": if index == 4 {
                    Value::Null
                } else if index == 7 {
                    json!("not-a-number")
                } else if index % 5 == 0 {
                    json!(null)
                } else {
                    json!(index % 4)
                },
                "v2": index % 4,
                "price": 10 + index % 6,
                "volume": 1 + index % 3,
                "counter": 10 + index % 5,
                "gauge": 20 + index % 7,
                "ts": {"$date": {"$numberLong": (base + shard as i64 * 1000 + group as i64 * 10).to_string()}},
                "tag": format!("tag-{}", index % 3),
            }))
            .unwrap();
        }
    }
    // Build the local reference in shard order; within a shard each group has
    // exactly one document, so the per-group sequence is identical.
    for shard in 0..docs.shard_count() {
        for doc in docs
            .collection(shard)
            .unwrap()
            .find(&FindQuery::default())
            .unwrap()
        {
            local.insert_one(doc).unwrap();
        }
    }
    let pipeline = [
        json!({"$group": {
            "_id": "$g",
            "sum": {"$sum": "$v"},
            "avg": {"$avg": "$v"},
            "min": {"$min": "$v"},
            "max": {"$max": "$v"},
            "first": {"$first": "$v"},
            "last": {"$last": "$v"},
            "count": {"$count": {}},
            "p50": {"$percentile": {"input": "$v", "p": [0.5]}},
            "median": {"$median": "$v"},
            "sd_pop": {"$stdDevPop": "$v"},
            "sd_samp": {"$stdDevSamp": "$v"},
            "hist": {"$histogram": {"input": "$v", "boundaries": [0, 2, 4]}},
            "counter": {"$counterAgg": {"input": "$counter", "time": "$ts"}},
            "gauge": {"$gaugeAgg": {"input": "$gauge", "time": "$ts"}},
            "vwap": {"$vwap": {"price": "$price", "volume": "$volume"}},
            "corr": {"$corr": {"x": "$v", "y": "$v2"}},
            "cov": {"$covariance": {"x": "$v", "y": "$v2"}},
            "reg": {"$regression": {"x": "$v", "y": "$v2"}}
        }}),
        json!({"$sort": {"_id": 1}}),
    ];
    let sharded = docs.aggregate(&pipeline).unwrap();
    let reference = local.aggregate(&pipeline).unwrap();
    assert_eq!(sharded, reference);

    // A filtered group takes the streaming path and must read only the fields
    // named by the group spec while preserving exact parity.
    let filtered = [
        json!({"$match": {"v": {"$gte": 0}}}),
        pipeline[0].clone(),
        pipeline[1].clone(),
    ];
    assert_eq!(
        docs.aggregate(&filtered).unwrap(),
        local.aggregate(&filtered).unwrap()
    );

    // Empty input is an empty group result, not a fabricated zero row.
    let empty_root = tempfile::tempdir().unwrap();
    let empty = ShardedCollection::create(empty_root.path(), "docs", options(3)).unwrap();
    assert!(empty
        .aggregate(&[json!({"$group": {"_id": "$g", "n": {"$sum": 1}}})])
        .unwrap()
        .is_empty());

    // Native partial-state accumulators must not consult the old envelope
    // value cap. A tiny cap is enough to prove the implementation no longer
    // materializes one envelope per document.
    std::env::set_var("NONODB_SHARD_GROUP_MAX_VALUES", "2");
    let native = docs
        .aggregate(&[json!({"$group": {
            "_id": "$g",
            "first": {"$first": "$v"},
            "last": {"$last": "$v"},
            "p50": {"$percentile": {"input": "$v", "p": [0.5]}},
            "sd": {"$stdDevPop": "$v"},
            "vwap": {"$vwap": {"price": "$price", "volume": "$volume"}},
            "corr": {"$corr": {"x": "$v", "y": "$v2"}}
        }})])
        .unwrap();
    let native_reference = local
        .aggregate(&[json!({"$group": {
            "_id": "$g",
            "first": {"$first": "$v"},
            "last": {"$last": "$v"},
            "p50": {"$percentile": {"input": "$v", "p": [0.5]}},
            "sd": {"$stdDevPop": "$v"},
            "vwap": {"$vwap": {"price": "$price", "volume": "$volume"}},
            "corr": {"$corr": {"x": "$v", "y": "$v2"}}
        }})])
        .unwrap();
    std::env::remove_var("NONODB_SHARD_GROUP_MAX_VALUES");
    assert_eq!(native, native_reference);

    // $push/$addToSet/$addToSetUnordered merge exactly across shards: the
    // partial state is `(id, value)` envelopes sorted by `_id`, so the merged
    // array keeps the single-store scan order and deduplicates globally. The
    // merge is O(result values) and stays under the value cap.
    for (field, op) in [
        ("values", json!({"$push": "$v"})),
        ("tags", json!({"$addToSet": "$tag"})),
        ("unordered", json!({"$addToSetUnordered": "$tag"})),
    ] {
        let pipeline = [json!({"$group": {"_id": "$g", "x": op}})];
        let sharded = docs.aggregate(&pipeline).unwrap();
        let reference = local.aggregate(&pipeline).unwrap();
        assert_eq!(sharded, reference, "accumulator {field}");
    }
}

#[test]
fn sharded_group_computed_accumulator_paths_do_not_panic() {
    let _env = env_lock();
    std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let local_store = Store::open(local_root.path()).unwrap();
    let local = local_store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    for index in 0..60 {
        let doc = json!({
            "_id": format!("computed-{index:03}"),
            "g": format!("g{}", index % 3),
        });
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
    let pipeline = [
        json!({"$group": {
            "_id": "$g",
            "sum_len": {"$sum": {"$strLenCP": "$_id"}},
            "avg_len": {"$avg": {"$strLenCP": "$_id"}},
            "median_len": {"$median": {"input": {"$strLenCP": "$_id"}}},
        }}),
        json!({"$sort": {"_id": 1}}),
    ];
    let result = docs.aggregate(&pipeline).unwrap();
    std::env::remove_var("NONODB_AGGREGATE_ALLOW_SCAN");
    assert_eq!(result, local.aggregate(&pipeline).unwrap());
}

#[test]
fn sharded_order_sensitive_accumulators_are_repeatable_across_shard_boundaries() {
    let _env = env_lock();
    std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
    let root = tempfile::tempdir().unwrap();
    let mut shard_options = options(3);
    shard_options.key = ShardKey::Suffix;
    let docs = ShardedCollection::create(root.path(), "docs", shard_options).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let local_store = Store::open(local_root.path()).unwrap();
    let local = local_store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    for group in 0..3 {
        for shard in 0..3 {
            for ordinal in 0..4 {
                docs.insert_one(json!({
                    "_id": format!("ord-{group}-{ordinal}-s{shard}"),
                    "g": format!("g{group}"),
                    "v": group * 10 + shard * 4 + ordinal,
                    "tag": format!("tag-{}", ordinal % 2),
                }))
                .unwrap();
            }
        }
    }
    // Documented global order: shard index ascending, then _id ascending.
    for shard in 0..docs.shard_count() {
        let mut rows = docs
            .collection(shard)
            .unwrap()
            .find(&FindQuery::default())
            .unwrap();
        rows.sort_by_key(|row| row["_id"].as_str().unwrap_or("").to_string());
        for doc in rows {
            local.insert_one(doc).unwrap();
        }
    }
    let pipeline = [
        json!({"$group": {
            "_id": "$g",
            "first": {"$first": "$v"},
            "last": {"$last": "$v"},
            "count": {"$count": {}}
        }}),
        json!({"$sort": {"_id": 1}}),
    ];
    let first_run = docs.aggregate(&pipeline).unwrap();
    let second_run = docs.aggregate(&pipeline).unwrap();
    assert_eq!(
        first_run, second_run,
        "order-sensitive merge must be repeatable"
    );
    assert_eq!(first_run, local.aggregate(&pipeline).unwrap());
    for row in &first_run {
        assert_eq!(row["count"], json!(12));
        assert!(row.get("first").is_some());
        assert!(row.get("last").is_some());
    }
}

#[test]
fn sharded_native_group_merges_interleaved_shards_in_global_id_order() {
    let _env = env_lock();
    std::env::remove_var("NONODB_AGGREGATE_ALLOW_SCAN");
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let local_store = Store::open(local_root.path()).unwrap();
    let local = local_store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    let base = 1_700_000_000_000i64;
    let mut corpus = Vec::new();
    for index in 0..120 {
        let doc = json!({
            "_id": format!("interleaved-{index:03}"),
            "g": format!("g{}", index % 3),
            "v": index % 11,
            "v2": index % 7,
            "price": 10 + index % 5,
            "volume": 1 + index % 4,
            "counter": 10 + index % 9,
            "gauge": 20 + index % 13,
            "ts": {"$date": {"$numberLong": (base + index as i64 * 1000).to_string()}},
            "tag": format!("tag-{}", index % 4),
        });
        docs.insert_one(doc.clone()).unwrap();
        corpus.push(doc);
    }
    corpus.sort_by_key(|doc| doc["_id"].as_str().unwrap_or("").to_string());
    for doc in &corpus {
        local.insert_one(doc.clone()).unwrap();
    }
    let pipeline = [
        json!({"$group": {
            "_id": "$g",
            "first": {"$first": "$v"},
            "last": {"$last": "$v"},
            "p50": {"$percentile": {"input": "$v", "p": [0.5]}},
            "median": {"$median": "$v"},
            "sd_pop": {"$stdDevPop": "$v"},
            "sd_samp": {"$stdDevSamp": "$v"},
            "hist": {"$histogram": {"input": "$v", "boundaries": [0, 4, 8, 12]}},
            "counter": {"$counterAgg": {"input": "$counter", "time": "$ts"}},
            "gauge": {"$gaugeAgg": {"input": "$gauge", "time": "$ts"}},
            "vwap": {"$vwap": {"price": "$price", "volume": "$volume"}},
            "corr": {"$corr": {"x": "$v", "y": "$v2"}},
            "cov": {"$covariance": {"x": "$v", "y": "$v2"}},
            "reg": {"$regression": {"x": "$v", "y": "$v2"}}
        }}),
        json!({"$sort": {"_id": 1}}),
    ];
    assert_eq!(
        docs.aggregate(&pipeline).unwrap(),
        local.aggregate(&pipeline).unwrap()
    );
}

#[test]
fn sharded_native_sidecar_all_thirteen_match_local_reference() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let local_store = Store::open(local_root.path()).unwrap();
    let local = local_store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    let base = 1_700_000_000_000i64;
    let mut all = Vec::new();
    for group in 0..3 {
        for shard in 0..4 {
            for ordinal in 0..3 {
                let index = (group * 4 + shard) * 3 + ordinal;
                all.push(json!({
                    "_id": format!("native-{group}-{ordinal}-s{shard}"),
                    "g": format!("g{group}"),
                    "v": index % 9,
                    "v2": index % 5,
                    "price": 10 + index % 7,
                    "volume": 1 + index % 4,
                    "counter": 10 + index % 6,
                    "gauge": 20 + index % 8,
                    "ts": Value::Null,
                }));
            }
        }
    }
    // Keep the fixture's global `_id` order and sample-time order identical;
    // the sidecar merges counter/gauge states by time.
    all.sort_by_key(|row| row["_id"].as_str().unwrap_or("").to_string());
    for (position, doc) in all.iter_mut().enumerate() {
        doc["ts"] =
            json!({"$date": {"$numberLong": (base + position as i64 * 60_000).to_string()}});
        docs.insert_one(doc.clone()).unwrap();
    }
    docs.seal().unwrap();
    for doc in all {
        local.insert_one(doc).unwrap();
    }
    let group_spec = json!({
        "_id": "$g",
        "first": {"$first": "$v"},
        "last": {"$last": "$v"},
        "p50": {"$percentile": {"input": "$v", "p": [0.5]}},
        "median": {"$median": "$v"},
        "sd_pop": {"$stdDevPop": "$v"},
        "sd_samp": {"$stdDevSamp": "$v"},
        "hist": {"$histogram": {"input": "$v", "boundaries": [0, 2, 4, 6, 8]}},
        "counter": {"$counterAgg": {"input": "$counter", "time": "$ts"}},
        "gauge": {"$gaugeAgg": {"input": "$gauge", "time": "$ts"}},
        "vwap": {"$vwap": {"price": "$price", "volume": "$volume"}},
        "corr": {"$corr": {"x": "$v", "y": "$v2"}},
        "cov": {"$covariance": {"x": "$v", "y": "$v2"}},
        "reg": {"$regression": {"x": "$v", "y": "$v2"}}
    });
    let pipeline = [json!({"$group": group_spec}), json!({"$sort": {"_id": 1}})];
    docs.start_group_sidecar(&json!({
        "_id": "$g",
        "first": {"$first": "$v"},
        "last": {"$last": "$v"},
        "p50": {"$percentile": {"input": "$v", "p": [0.5]}},
        "median": {"$median": "$v"},
        "sd_pop": {"$stdDevPop": "$v"},
        "sd_samp": {"$stdDevSamp": "$v"},
        "hist": {"$histogram": {"input": "$v", "boundaries": [0, 2, 4, 6, 8]}},
        "counter": {"$counterAgg": {"input": "$counter", "time": "$ts"}},
        "gauge": {"$gaugeAgg": {"input": "$gauge", "time": "$ts"}},
        "vwap": {"$vwap": {"price": "$price", "volume": "$volume"}},
        "corr": {"$corr": {"x": "$v", "y": "$v2"}},
        "cov": {"$covariance": {"x": "$v", "y": "$v2"}},
        "reg": {"$regression": {"x": "$v", "y": "$v2"}}
    }))
    .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(180);
    loop {
        let statuses = docs.group_sidecar_status(&json!({
            "_id": "$g",
            "first": {"$first": "$v"},
            "last": {"$last": "$v"},
            "p50": {"$percentile": {"input": "$v", "p": [0.5]}},
            "median": {"$median": "$v"},
            "sd_pop": {"$stdDevPop": "$v"},
            "sd_samp": {"$stdDevSamp": "$v"},
            "hist": {"$histogram": {"input": "$v", "boundaries": [0, 2, 4, 6, 8]}},
            "counter": {"$counterAgg": {"input": "$counter", "time": "$ts"}},
            "gauge": {"$gaugeAgg": {"input": "$gauge", "time": "$ts"}},
            "vwap": {"$vwap": {"price": "$price", "volume": "$volume"}},
            "corr": {"$corr": {"x": "$v", "y": "$v2"}},
            "cov": {"$covariance": {"x": "$v", "y": "$v2"}},
            "reg": {"$regression": {"x": "$v", "y": "$v2"}}
        }));
        if statuses
            .iter()
            .all(|status| status.as_ref().is_some_and(|s| s.state == "ready"))
        {
            break;
        }
        assert!(
            statuses
                .iter()
                .all(|status| status.as_ref().is_none_or(|s| s.error.is_none())),
            "{statuses:?}"
        );
        assert!(std::time::Instant::now() < deadline, "{statuses:?}");
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(
        docs.aggregate(&pipeline).unwrap(),
        local.aggregate(&pipeline).unwrap()
    );
}

#[test]
fn sharded_native_sidecar_first_last_exact_above_one_page() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let local_store = Store::open(local_root.path()).unwrap();
    let local = local_store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    let mut corpus = Vec::new();
    for index in 0..70_000i64 {
        let doc = json!({
            "_id": format!("sidecar-{index:06}"),
            "g": format!("g{}", index % 7),
            "v": index % 97,
            "ts": index,
            "counter": index % 5,
            "gauge": index % 11,
        });
        docs.insert_one(doc.clone()).unwrap();
        corpus.push(doc);
    }
    docs.seal().unwrap();
    corpus.sort_by_key(|doc| doc["_id"].as_str().unwrap_or("").to_string());
    for doc in &corpus {
        local.insert_one(doc.clone()).unwrap();
    }
    let group_spec = json!({
        "_id": "$g",
        "first": {"$first": "$v"},
        "last": {"$last": "$v"},
        "counter": {"$counterAgg": {"input": "$counter", "time": "$ts"}},
        "gauge": {"$gaugeAgg": {"input": "$gauge", "time": "$ts"}},
        "median": {"$median": {"input": "$v"}},
    });
    let pipeline = [json!({"$group": group_spec}), json!({"$sort": {"_id": 1}})];
    docs.start_group_sidecar(&group_spec).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(180);
    loop {
        let statuses = docs.group_sidecar_status(&group_spec);
        if statuses.iter().all(|status| {
            status
                .as_ref()
                .is_some_and(|status| status.state == "ready")
        }) {
            break;
        }
        assert!(
            statuses
                .iter()
                .all(|status| { status.as_ref().is_none_or(|status| status.error.is_none()) }),
            "sidecar build error: {statuses:?}"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "sidecar timeout: {statuses:?}"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(
        docs.aggregate(&pipeline).unwrap(),
        local.aggregate(&pipeline).unwrap()
    );
}

#[test]
fn sharded_global_stages_match_local_reference() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let local_store = Store::open(local_root.path()).unwrap();
    let local = local_store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    let base = 1_700_000_000_000i64;
    for index in 0..18 {
        let group = ["a", "b", "c"][index % 3];
        let doc = json!({
            "_id": format!("stage-{index:03}"),
            "g": group,
            "v": index % 8,
            "seq": index * 2,
            "ts": {"$date": {"$numberLong": (base + (index % 6) as i64 * 60_000).to_string()}},
            "arr": [index, index + 1],
            "nested": {"x": index, "y": index % 4},
        });
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
    std::env::set_var("NONODB_SAMPLE_SEED", "42");
    let cases = vec![
        (
            "facet",
            vec![json!({"$facet": {
                "by_g": [{"$sortByCount": "$g"}],
                "total": [{"$count": "n"}],
                "top": [{"$sort": {"v": -1}}, {"$limit": 3}, {"$project": {"_id": 1}}]
            }})],
        ),
        (
            "bucket",
            vec![json!({"$bucket": {
                "groupBy": "$v", "boundaries": [0, 3, 6, 9],
                "default": "other", "output": {"n": {"$sum": 1}}
            }})],
        ),
        (
            "bucketAuto",
            vec![json!({"$bucketAuto": {
                "groupBy": "$v", "buckets": 3, "output": {"n": {"$sum": 1}}
            }})],
        ),
        ("sortByCount", vec![json!({"$sortByCount": "$g"})]),
        (
            "window",
            vec![json!({"$setWindowFields": {
                "partitionBy": "$g", "sortBy": {"v": 1},
                "output": {"run": {"$sum": "$v", "window": {"documents": ["unbounded", "current"]}}}
            }})],
        ),
        (
            "densifyFill",
            vec![
                json!({"$sort": {"seq": 1}}),
                json!({"$densify": {"field": "seq", "range": {"step": 1, "bounds": [0, 34]}}}),
                json!({"$fill": {"output": {"v": {"method": "locf"}}}}),
            ],
        ),
        (
            "timeBucketGapfill",
            vec![json!({"$timeBucketGapfill": {
                "field": "ts", "unit": "minute",
                "bounds": [{"$date": {"$numberLong": base.to_string()}},
                           {"$date": {"$numberLong": (base + 5 * 60_000).to_string()}}],
                "output": {"v": {"method": "linear"}}
            }})],
        ),
        ("sample", vec![json!({"$sample": {"size": 5}})]),
        (
            "unwind",
            vec![
                json!({"$unwind": "$arr"}),
                json!({"$sort": {"_id": 1, "arr": 1}}),
            ],
        ),
        (
            "replaceRoot",
            vec![json!({"$replaceRoot": {"newRoot": "$nested"}})],
        ),
        (
            "replaceWith",
            vec![json!({"$replaceWith": {"_id": "$_id", "x": "$nested.x"}})],
        ),
        (
            "addFieldsUnset",
            vec![
                json!({"$addFields": {"double": {"$multiply": ["$v", 2]}}}),
                json!({"$unset": ["arr", "nested"]}),
                json!({"$sort": {"_id": 1}}),
            ],
        ),
        (
            "sortSkipLimit",
            vec![
                json!({"$sort": {"v": -1, "_id": 1}}),
                json!({"$skip": 3}),
                json!({"$limit": 4}),
            ],
        ),
        ("count", vec![json!({"$count": "n"})]),
    ];
    for (name, pipeline) in cases {
        let sharded = docs
            .aggregate(&pipeline)
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let reference = local
            .aggregate(&pipeline)
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(sharded, reference, "stage case {name}");
    }
    std::env::remove_var("NONODB_SAMPLE_SEED");
}

#[test]
fn sharded_global_stages_stream_past_the_find_materialization_budget() {
    let _env = env_lock();
    std::env::set_var("NONODB_FIND_MAX_DOCS", "5");
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let local_store = Store::open(local_root.path()).unwrap();
    let local = local_store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    for index in 0..40 {
        let doc = json!({
            "_id": format!("stream-{index:03}"),
            "g": format!("g{}", index % 4),
            "v": index % 5,
        });
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
    let pipeline = [json!({"$sortByCount": "$g"}), json!({"$sort": {"_id": 1}})];
    let sharded = docs.aggregate(&pipeline).unwrap();
    let reference = local.aggregate(&pipeline).unwrap();
    std::env::remove_var("NONODB_FIND_MAX_DOCS");
    assert_eq!(sharded, reference);
}

#[test]
fn sharded_filtered_group_streams_past_the_find_materialization_budget() {
    let _env = env_lock();
    std::env::remove_var("NONODB_AGGREGATE_ALLOW_SCAN");
    std::env::set_var("NONODB_FIND_MAX_DOCS", "5");
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..40 {
        docs.insert_one(json!({
            "_id": format!("filter-stream-{index:03}"),
            "n": index,
            "g": if index % 2 == 0 { "a" } else { "b" },
        }))
        .unwrap();
    }
    let pipeline = [
        json!({"$match": {"n": {"$gte": 0}}}),
        json!({"$group": {"_id": null, "n": {"$sum": 1}, "sum": {"$sum": "$n"}}}),
    ];
    let rows = docs.aggregate(&pipeline).unwrap();
    std::env::remove_var("NONODB_FIND_MAX_DOCS");
    assert_eq!(rows[0]["n"], 40);
    assert_eq!(rows[0]["sum"], 780);
}

#[test]
fn sharded_project_before_group_matches_local_without_allow_scan() {
    let _env = env_lock();
    std::env::remove_var("NONODB_AGGREGATE_ALLOW_SCAN");
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let local_store = Store::open(local_root.path()).unwrap();
    let local = local_store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    for index in 0..12 {
        let doc = json!({
            "_id": format!("projection-{index:03}"),
            "g": if index % 2 == 0 { "a" } else { "b" },
            "n": index,
        });
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
    let pipeline = [
        json!({"$project": {"_id": 1, "g2": "$g"}}),
        json!({"$group": {"_id": "$g2", "n": {"$sum": 1}}}),
        json!({"$sort": {"_id": 1}}),
    ];
    assert_eq!(
        docs.aggregate(&pipeline).unwrap(),
        local.aggregate(&pipeline).unwrap()
    );
}

#[test]
fn sharded_filtered_group_matches_local_without_allow_scan() {
    let _env = env_lock();
    std::env::remove_var("NONODB_AGGREGATE_ALLOW_SCAN");
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let local_store = Store::open(local_root.path()).unwrap();
    let local = local_store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    for index in 0..30 {
        let doc = json!({
            "_id": format!("filtered-{index:03}"),
            "g": if index % 2 == 0 { "keep" } else { "drop" },
            "v": index % 7,
            "v2": index % 3,
            "price": 10 + index % 5,
            "volume": 1 + index % 4,
        });
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
    let pipeline = [
        json!({"$match": {"g": "keep"}}),
        json!({"$group": {
            "_id": "$g",
            "n": {"$sum": 1},
            "sum": {"$sum": "$v"},
            "avg": {"$avg": "$v"},
            "min": {"$min": "$v"},
            "max": {"$max": "$v"},
            "sd": {"$stdDevPop": "$v"},
            "vwap": {"$vwap": {"price": "$price", "volume": "$volume"}},
            "corr": {"$corr": {"x": "$v", "y": "$v2"}},
        }}),
    ];
    let sharded = docs.aggregate(&pipeline).unwrap();
    let reference = local.aggregate(&pipeline).unwrap();
    assert_eq!(sharded, reference);
}

#[test]
fn sharded_out_and_merge_are_idempotent_and_roll_back_on_failure() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let gap = ShardedCollection::create(root.path(), "contract-gap", options(3)).unwrap();
    let target = ShardedCollection::create(root.path(), "contract-target", options(3)).unwrap();
    target
        .insert_one(json!({"_id": "stale-a", "v": 100}))
        .unwrap();
    target
        .insert_one(json!({"_id": "stale-b", "v": 101}))
        .unwrap();
    drop(target);
    for index in 0..6 {
        gap.insert_one(json!({
            "_id": format!("gap-{index}"),
            "v": index,
            "kind": "seed",
        }))
        .unwrap();
    }
    // $out replaces the target from a different sharded collection.
    let out = gap
        .aggregate(&[
            json!({"$match": {"v": {"$gte": 4}}}),
            json!({"$out": "contract-target"}),
        ])
        .unwrap();
    assert_eq!(out[0]["inserted"], 2);
    let target = ShardedCollection::open(root.path(), "contract-target").unwrap();
    assert_eq!(target.count(&json!({})).unwrap(), 2);
    assert!(target.find_by_key("stale-a").unwrap().is_none());
    assert!(target.find_by_key("stale-b").unwrap().is_none());
    drop(target);
    assert_eq!(
        gap.aggregate(&[
            json!({"$match": {"v": {"$gte": 4}}}),
            json!({"$out": "contract-target"}),
        ])
        .unwrap()[0]["inserted"],
        2
    );
    let target = ShardedCollection::open(root.path(), "contract-target").unwrap();
    assert_eq!(target.count(&json!({})).unwrap(), 2);
    target.insert_one(json!({"_id": "gap-a", "v": 10})).unwrap();
    target.insert_one(json!({"_id": "gap-b", "v": 11})).unwrap();
    gap.insert_one(json!({"_id": "gap-a", "v": 10})).unwrap();
    gap.insert_one(json!({"_id": "gap-b", "v": 11})).unwrap();
    drop(target);

    // $merge is idempotent for the same source rows.
    let merge = [
        json!({"$match": {"v": {"$gte": 10}}}),
        json!({"$merge": {"into": "contract-target", "on": "_id"}}),
    ];
    let first = gap.aggregate(&merge).unwrap();
    let second = gap.aggregate(&merge).unwrap();
    let target = ShardedCollection::open(root.path(), "contract-target").unwrap();
    assert_eq!(target.count(&json!({})).unwrap(), 4);
    assert_eq!(first[0]["inserted"], 0);
    assert_eq!(second[0]["inserted"], 0);
    drop(target);

    // whenMatched pipeline uses the existing doc as root and $$new as input.
    let pipeline_merge = [
        json!({"$match": {"v": {"$gte": 10}}}),
        json!({"$merge": {
            "into": "contract-target", "on": "_id",
            "whenMatched": [{"$set": {"tag": "merged", "incoming_v": "$$new.v"}}]
        }}),
    ];
    gap.aggregate(&pipeline_merge).unwrap();
    let target = ShardedCollection::open(root.path(), "contract-target").unwrap();
    let merged = target.find_by_key("gap-a").unwrap().unwrap();
    assert_eq!(merged["tag"], "merged");
    assert_eq!(merged["incoming_v"], 10);

    // Force one insert followed by a matched failure. The snapshot must be
    // restored, so the temporary new row does not survive.
    let before = target.find(&FindQuery::default()).unwrap();
    drop(target);
    let error = gap
        .aggregate(&[
            json!({"$match": {"_id": {"$in": ["gap-4", "gap-5"]}}}),
            json!({"$project": {
                "_id": {"$cond": [{"$eq": ["$_id", "gap-4"]}, "gap-new", "$_id"]},
                "v": "$v"
            }}),
            json!({"$merge": {
                "into": "contract-target", "on": "_id", "whenMatched": "fail"
            }}),
        ])
        .unwrap_err();
    assert!(matches!(error, Error::Query(_)), "{error}");
    let target = ShardedCollection::open(root.path(), "contract-target").unwrap();
    let after = target.find(&FindQuery::default()).unwrap();
    assert_eq!(before, after);
    assert!(target.find_by_key("gap-new").unwrap().is_none());
}

#[test]
fn sharded_out_restores_stale_rows_when_deletion_phase_fails() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let source = ShardedCollection::create(root.path(), "contract-gap", options(3)).unwrap();
    let target = ShardedCollection::create(root.path(), "contract-target", options(3)).unwrap();
    source.insert_one(json!({"_id": "new-1", "v": 1})).unwrap();
    source.insert_one(json!({"_id": "new-2", "v": 2})).unwrap();
    source
        .insert_one(json!({"_id": "modified-1", "v": 2, "extra": true}))
        .unwrap();
    target
        .insert_one(json!({"_id": "stale-1", "v": 10}))
        .unwrap();
    target
        .insert_one(json!({"_id": "stale-2", "v": 11}))
        .unwrap();
    target
        .insert_one(json!({"_id": "modified-1", "v": 1}))
        .unwrap();
    drop(target);
    std::env::set_var("NONODB_SHARD_OUT_FAIL_AFTER_DELETES", "1");
    let error = source
        .aggregate(&[json!({"$out": "contract-target"})])
        .unwrap_err();
    std::env::remove_var("NONODB_SHARD_OUT_FAIL_AFTER_DELETES");
    assert!(matches!(error, Error::Query(_)), "{error}");
    let target = ShardedCollection::open(root.path(), "contract-target").unwrap();
    eprintln!(
        "after-rollback {:?}",
        target.find(&FindQuery::default()).unwrap()
    );
    assert_eq!(target.count(&json!({})).unwrap(), 3);
    assert!(target.find_by_key("stale-1").unwrap().is_some());
    assert!(target.find_by_key("stale-2").unwrap().is_some());
    assert_eq!(
        target.find_by_key("modified-1").unwrap(),
        Some(json!({"_id": "modified-1", "v": 1}))
    );
    assert!(target.find_by_key("new-1").unwrap().is_none());
    assert!(target.find_by_key("new-2").unwrap().is_none());
}

#[test]
fn sharded_merge_restores_modified_rows_when_later_row_fails() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let source = ShardedCollection::create(root.path(), "contract-gap", options(3)).unwrap();
    let target = ShardedCollection::create(root.path(), "contract-target", options(3)).unwrap();
    source
        .insert_one(json!({"_id": "mod-1", "v": 2, "extra": true}))
        .unwrap();
    source.insert_one(json!({"_id": "new-x", "v": 3})).unwrap();
    target.insert_one(json!({"_id": "mod-1", "v": 1})).unwrap();
    drop(target);
    let error = source
        .aggregate(&[json!({"$merge": {
            "into": "contract-target", "on": "_id",
            "whenMatched": "replace", "whenNotMatched": "fail"
        }})])
        .unwrap_err();
    assert!(matches!(error, Error::Query(_)), "{error}");
    let target = ShardedCollection::open(root.path(), "contract-target").unwrap();
    assert_eq!(target.count(&json!({})).unwrap(), 1);
    assert_eq!(
        target.find_by_key("mod-1").unwrap(),
        Some(json!({"_id": "mod-1", "v": 1}))
    );
}

#[test]
fn sharded_secondary_index_fanout_and_sorted_find() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..60 {
        docs.insert_one(json!({
            "_id": format!("i{index:03}"),
            "status": if index % 3 == 0 { "paid" } else { "other" },
            "ts": index,
        }))
        .unwrap();
    }
    let spec = IndexSpec {
        fields: vec!["status".into(), "ts".into()],
        name: "by_status_ts".into(),
        directions: vec![1, -1],
        unique: false,
        sparse: false,
        partial_filter_expression: None,
        include: Vec::new(),
        geo: false,
    };
    docs.create_index(&spec).unwrap();
    assert!(docs
        .list_indexes()
        .unwrap()
        .iter()
        .any(|(name, unique)| name == "by_status_ts" && !unique));

    // The compound index covers the equality prefix (`status`) and the
    // descending sort (`ts`), so every shard reads only its bounded prefix.
    let rows = docs
        .find(&FindQuery {
            filter: json!({"status": "paid"}),
            sort: vec![("ts".into(), -1)],
            skip: 2,
            limit: Some(3),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["ts"], 51);
    assert_eq!(rows[1]["ts"], 48);
    assert_eq!(rows[2]["ts"], 45);

    // Recreating an identical index is a no-op on every shard.
    docs.create_index(&spec).unwrap();
    assert_eq!(docs.list_indexes().unwrap().len(), 1);

    assert!(docs.drop_index("by_status_ts").unwrap());
    assert!(docs.list_indexes().unwrap().is_empty());
    assert!(!docs.drop_index("by_status_ts").unwrap());
}

#[test]
fn sharded_insert_assigns_ids_like_the_single_collection_path() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    let id = docs.insert_one(json!({"v": 1})).unwrap();
    let id = id.as_str().expect("generated string id");
    assert!(!id.is_empty());
    assert_eq!(docs.find_by_key(id).unwrap().unwrap()["v"], 1);

    let ids = docs
        .insert_many(&[json!({"v": 2}), json!({"v": 3})])
        .unwrap();
    assert_eq!(ids.len(), 2);
    assert_eq!(docs.count(&json!({})).unwrap(), 3);
    for id in ids {
        let id = id.as_str().expect("generated string id");
        assert!(docs.find_by_key(id).unwrap().is_some());
    }
}

#[test]
fn sharded_duplicate_and_multi_writes_are_applied() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    docs.insert_one(doc("same", 1)).unwrap();
    let error = docs.insert_one(doc("same", 2)).unwrap_err();
    assert!(matches!(error, Error::DuplicateKey(_)), "{error}");

    let updated = docs
        .update(&json!({"v": {"$gte": 0}}), &json!({"$set": {"v": 3}}), true)
        .unwrap();
    assert_eq!(updated, 1);
    let deleted = docs.delete(&json!({"v": 3}), true).unwrap();
    assert_eq!(deleted, 1);
}

#[test]
fn sharded_catalog_reopens_and_keeps_shards() {
    let root = tempfile::tempdir().unwrap();
    {
        let docs = ShardedCollection::create(root.path(), "docs", options(4)).unwrap();
        for index in 0..40 {
            docs.insert_one(doc(&format!("r{index:03}"), index))
                .unwrap();
        }
        assert_eq!(docs.catalog_version(), 1);
    }
    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.shard_count(), 4);
    assert_eq!(docs.count(&json!({})).unwrap(), 40);
    assert_eq!(docs.find_by_key("r019").unwrap().unwrap()["v"], 19);
}

#[test]
fn unsharded_standard_collection_stays_default() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let collection = store
        .create_collection("plain", CollectionProfile::Standard)
        .unwrap();
    collection.insert_one(doc("plain-1", 1)).unwrap();
    assert_eq!(collection.count(&json!({})).unwrap(), 1);
    assert_eq!(collection.profile(), CollectionProfile::Standard);
}

fn ids_of(rows: &[Value]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            row.get("_id")
                .and_then(Value::as_str)
                .expect("document _id")
                .to_string()
        })
        .collect()
}

#[test]
fn sharded_skip_and_limit_are_applied_globally() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..40 {
        docs.insert_one(doc(&format!("p{index:03}"), index))
            .unwrap();
    }

    let ascending = docs
        .find(&FindQuery {
            filter: json!({}),
            sort: vec![("v".into(), 1)],
            skip: 7,
            limit: Some(8),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(ascending.len(), 8);
    assert_eq!(ascending[0]["v"], 7);
    assert_eq!(ascending[7]["v"], 14);

    let descending = docs
        .find(&FindQuery {
            filter: json!({}),
            sort: vec![("v".into(), -1)],
            skip: 6,
            limit: Some(5),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(descending.len(), 5);
    assert_eq!(descending[0]["v"], 33);
    assert_eq!(descending[4]["v"], 29);

    // Without a global sort the result order is unspecified, but `skip` is
    // still global: two disjoint pages must cover the whole collection once.
    let first_page = docs
        .find(&FindQuery {
            filter: json!({}),
            skip: 0,
            limit: Some(25),
            ..Default::default()
        })
        .unwrap();
    let second_page = docs
        .find(&FindQuery {
            filter: json!({}),
            skip: 25,
            limit: Some(15),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(first_page.len(), 25);
    assert_eq!(second_page.len(), 15);

    let mut seen = ids_of(&first_page);
    seen.extend(ids_of(&second_page));
    let unique: std::collections::BTreeSet<_> = seen.iter().cloned().collect();
    assert_eq!(unique.len(), 40, "pages overlapped: {seen:?}");
}

#[test]
fn sharded_limit_is_capped_after_the_merge() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(4)).unwrap();
    for index in 0..50 {
        docs.insert_one(doc(&format!("l{index:03}"), index))
            .unwrap();
    }

    // No shard may contribute more than `skip + limit`, and the merged result
    // must still honour the global `limit`.
    let rows = docs
        .find(&FindQuery {
            filter: json!({}),
            skip: 41,
            limit: Some(4),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(rows.len(), 4);
    let ids = ids_of(&rows);
    let unique: std::collections::BTreeSet<_> = ids.iter().cloned().collect();
    assert_eq!(
        unique.len(),
        ids.len(),
        "duplicate rows after merge: {ids:?}"
    );

    // A small limit must not silently scan/return one row per shard.
    let small = docs
        .find(&FindQuery {
            filter: json!({}),
            limit: Some(2),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(small.len(), 2);

    let exhausted = docs
        .find(&FindQuery {
            filter: json!({}),
            skip: 50,
            limit: Some(10),
            ..Default::default()
        })
        .unwrap();
    assert!(exhausted.is_empty());
}

#[test]
fn sharded_find_stream_honours_skip_and_limit() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..30 {
        docs.insert_one(doc(&format!("s{index:03}"), index))
            .unwrap();
    }

    let mut streamed = Vec::new();
    docs.find_stream(
        &FindQuery {
            filter: json!({}),
            skip: 11,
            limit: Some(6),
            ..Default::default()
        },
        |document| {
            streamed.push(document);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(streamed.len(), 6);
    let ids = ids_of(&streamed);
    let unique: std::collections::BTreeSet<_> = ids.iter().cloned().collect();
    assert_eq!(unique.len(), ids.len(), "stream repeated a row: {ids:?}");

    // Sorted streams take the bounded find fallback; `skip` must still be
    // applied exactly once, after the global merge.
    let mut sorted = Vec::new();
    docs.find_stream(
        &FindQuery {
            filter: json!({}),
            sort: vec![("v".into(), 1)],
            skip: 10,
            limit: Some(4),
            ..Default::default()
        },
        |document| {
            sorted.push(document);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(sorted.len(), 4);
    assert_eq!(sorted[0]["v"], 10);
    assert_eq!(sorted[3]["v"], 13);

    let mut none = Vec::new();
    docs.find_stream(
        &FindQuery {
            filter: json!({}),
            skip: 30,
            limit: Some(5),
            ..Default::default()
        },
        |document| {
            none.push(document);
            Ok(())
        },
    )
    .unwrap();
    assert!(none.is_empty());
}

#[test]
fn sharded_empty_shards_do_not_break_scans_or_reopen() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(4)).unwrap();
    docs.insert_one(doc("only", 1)).unwrap();

    let stats = docs.stats().unwrap();
    assert_eq!(stats.shards, 4);
    assert_eq!(stats.rows, 1);
    assert_eq!(docs.count(&json!({})).unwrap(), 1);
    assert_eq!(docs.find(&FindQuery::default()).unwrap().len(), 1);

    let mut missing = Vec::new();
    docs.find_stream(
        &FindQuery {
            filter: json!({"missing": true}),
            ..Default::default()
        },
        |document| {
            missing.push(document);
            Ok(())
        },
    )
    .unwrap();
    assert!(missing.is_empty());

    drop(docs);
    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.shard_count(), 4);
    assert_eq!(docs.count(&json!({})).unwrap(), 1);
    assert!(docs.find_by_key("absent").unwrap().is_none());

    assert_eq!(docs.delete(&json!({"_id": "only"}), false).unwrap(), 1);
    assert_eq!(docs.count(&json!({})).unwrap(), 0);
    assert!(docs.find(&FindQuery::default()).unwrap().is_empty());
    assert_eq!(docs.stats().unwrap().rows, 0);

    drop(docs);
    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.count(&json!({})).unwrap(), 0);
}

#[test]
fn sharded_catalog_reopens_from_a_nested_root_after_seal() {
    let root = tempfile::tempdir().unwrap();
    let database_root = root.path().join("nested").join("database");

    let docs = ShardedCollection::create(&database_root, "docs", options(2)).unwrap();
    for index in 0..24 {
        docs.insert_one(doc(&format!("n{index:03}"), index))
            .unwrap();
    }
    docs.seal().unwrap();
    drop(docs);

    for _ in 0..2 {
        let docs = ShardedCollection::open(&database_root, "docs").unwrap();
        assert_eq!(docs.name(), "docs");
        assert_eq!(docs.shard_count(), 2);
        assert_eq!(docs.catalog_version(), 1);
        assert_eq!(docs.count(&json!({})).unwrap(), 24);
        assert_eq!(docs.find_by_key("n017").unwrap().unwrap()["v"], 17);
    }
}

#[test]
fn sharded_open_reports_missing_corrupt_and_incomplete_catalogs() {
    let root = tempfile::tempdir().unwrap();

    let error = ShardedCollection::open(root.path(), "absent").unwrap_err();
    assert!(
        matches!(&error, Error::Query(message) if message.contains("catalog")),
        "{error}"
    );

    let error = ShardedCollection::create(root.path(), "zero", options(0)).unwrap_err();
    assert!(
        matches!(&error, Error::Query(message) if message.contains("at least one shard")),
        "{error}"
    );

    let docs = ShardedCollection::create(root.path(), "corrupt", options(2)).unwrap();
    docs.insert_one(doc("c1", 1)).unwrap();
    drop(docs);
    std::fs::write(
        root.path().join("corrupt").join("catalog.json"),
        b"{not json",
    )
    .unwrap();
    let error = ShardedCollection::open(root.path(), "corrupt").unwrap_err();
    assert!(matches!(error, Error::Json(_)), "{error}");

    let docs = ShardedCollection::create(root.path(), "incomplete", options(3)).unwrap();
    docs.insert_one(doc("i1", 1)).unwrap();
    drop(docs);
    std::fs::remove_dir_all(root.path().join("incomplete").join("shard-0001")).unwrap();
    let error = ShardedCollection::open(root.path(), "incomplete").unwrap_err();
    assert!(
        matches!(&error, Error::Query(message) if message.contains("shard 1")),
        "{error}"
    );

    let error = ShardedCollection::create(root.path(), "incomplete", options(3)).unwrap_err();
    assert!(
        matches!(&error, Error::Query(message) if message.contains("already exists")),
        "{error}"
    );
}

#[test]
fn readiness_checks_every_shard_and_names_the_failing_one() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(10)).unwrap();
    docs.close();

    let ready = sharded_readiness(root.path(), false).unwrap();
    assert_eq!(ready.len(), 1);
    assert!(ready[0].ready, "{ready:?}");
    assert_eq!(ready[0].shards.len(), 10);
    assert!(ready[0].shards.iter().all(|shard| shard.readable));

    std::fs::remove_file(root.path().join("docs/shard-0001/data.mdb")).unwrap();
    let degraded = sharded_readiness(root.path(), false).unwrap();
    let collection = &degraded[0];
    assert!(!collection.ready, "{collection:?}");
    let failed = collection
        .shards
        .iter()
        .filter(|shard| !shard.readable)
        .collect::<Vec<_>>();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].shard, 1);
    assert!(!failed[0].present);
    assert_eq!(
        collection
            .shards
            .iter()
            .filter(|shard| shard.readable)
            .count(),
        9
    );
}

#[test]
fn write_readiness_names_a_shard_that_cannot_write() {
    let _guard = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(10)).unwrap();
    docs.close();

    let healthy = sharded_readiness(root.path(), true).unwrap();
    assert!(healthy[0].writable, "{healthy:?}");
    assert!(healthy[0]
        .shards
        .iter()
        .all(|shard| shard.writable == Some(true)));

    std::env::set_var("NONODB_SHARD_PROBE_FAIL_WRITE", "docs:9");
    let failed = sharded_readiness(root.path(), true).unwrap();
    std::env::remove_var("NONODB_SHARD_PROBE_FAIL_WRITE");
    let collection = &failed[0];
    assert!(!collection.writable, "{collection:?}");
    let shard = collection
        .shards
        .iter()
        .find(|shard| shard.writable == Some(false))
        .unwrap();
    assert_eq!(shard.shard, 9);
    assert!(shard
        .error
        .as_deref()
        .is_some_and(|error| error.contains("write readiness")));
}

#[test]
fn catalog_lock_blocks_a_second_writer_and_recovery_finishes_building() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let error = ShardedCollection::open(root.path(), "docs").unwrap_err();
    assert!(error.to_string().contains("locked"), "{error}");
    drop(docs);

    let path = root.path().join("docs/catalog.json");
    let mut catalog: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    catalog["state"] = json!("building");
    std::fs::write(&path, serde_json::to_vec_pretty(&catalog).unwrap()).unwrap();

    let report = ShardedCollection::recover(root.path(), "docs").unwrap();
    assert!(report.repaired);
    assert_eq!(report.shards, 3);
    assert_eq!(report.catalog_version, 2);
    assert_eq!(report.state, nonodb_core::shard::CatalogState::Active);
    assert_eq!(
        report.health.state,
        nonodb_core::shard::ShardHealthState::Ok
    );
}

#[test]
fn sharded_sorted_limit_does_not_share_bucket_cache_across_shards() {
    // Regression: every shard uses the same logical collection name, so the
    // decoded-bucket cache must be scoped by environment identity. A name-only
    // scope made concurrent shard finds see zero/stale rows and broke the
    // global sorted top-k merge.
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..80_000 {
        docs.insert_one(doc(&format!("d{index:06}"), index))
            .unwrap();
    }
    let page = docs
        .find(&FindQuery {
            filter: json!({"v": {"$gte": 100}}),
            sort: vec![("v".into(), 1)],
            limit: Some(5_000),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.len(), 5_000);
    assert_eq!(page[0]["v"], 100);
    assert_eq!(page[1]["v"], 101);
    assert_eq!(page.last().unwrap()["v"], 5_099);
}

#[test]
fn sharded_interrupted_batch_can_resume_after_reopen() {
    let root = tempfile::tempdir().unwrap();
    {
        let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
        for index in 0..12 {
            docs.insert_one(doc(&format!("resume-{index:02}"), index))
                .unwrap();
        }
        assert_eq!(docs.count(&json!({})).unwrap(), 12);
    }
    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    for index in 12..24 {
        docs.insert_one(doc(&format!("resume-{index:02}"), index))
            .unwrap();
    }
    assert_eq!(docs.count(&json!({})).unwrap(), 24);
    assert_eq!(docs.find_by_key("resume-23").unwrap().unwrap()["v"], 23);
}

#[test]
fn sharded_insert_many_partial_failure_can_be_retried() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let mut batch: Vec<Value> = (0..12)
        .map(|index| doc(&format!("partial-{index:02}"), index))
        .collect();
    batch.push(doc("partial-03", 99));
    let error = docs.insert_many(&batch).unwrap_err();
    match &error {
        Error::PartialCommit(details) => {
            assert!(
                !details.committed_shards.is_empty(),
                "partial commit must name committed shards"
            );
            assert!(
                details
                    .failed_shards
                    .iter()
                    .any(|failure| failure.code == "duplicate_key"),
                "duplicate shard must be reported: {:?}",
                details.failed_shards
            );
            assert!(
                !details.retry_safe,
                "a write without a request_id is not retry-safe"
            );
        }
        other => panic!("expected a typed partial commit, got {other}"),
    }
    let after_failure = docs.count(&json!({})).unwrap();
    assert!(
        after_failure > 0,
        "at least one healthy shard should commit"
    );

    for index in 0..12 {
        let id = format!("partial-{index:02}");
        if docs.find_by_key(&id).unwrap().is_none() {
            docs.insert_one(doc(&id, index)).unwrap();
        }
    }
    assert_eq!(docs.count(&json!({})).unwrap(), 12);
}

#[test]
fn sharded_shard_key_change_is_rejected_in_place() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    docs.insert_one(doc("key-1", 1)).unwrap();

    let mut changed = options(2);
    changed.key = nonodb_core::shard::ShardKey::Suffix;
    let error = ShardedCollection::create(root.path(), "docs", changed).unwrap_err();
    assert!(
        matches!(&error, Error::Query(message) if message.contains("already exists")),
        "shard-key changes must fail explicitly: {error}"
    );
    assert_eq!(docs.find_by_key("key-1").unwrap().unwrap()["v"], 1);
}

#[test]
fn sharded_add_or_remove_shard_requires_a_new_catalog() {
    let root = tempfile::tempdir().unwrap();
    let shard_root = root.path().join("independent");
    std::fs::create_dir_all(&shard_root).unwrap();
    let mut paths = Vec::new();
    for shard in 0..3 {
        let path = shard_root.join(format!("s{shard}"));
        std::fs::create_dir_all(&path).unwrap();
        let store = Store::open_with_map_size(&path, options(3).map_size).unwrap();
        let coll = store
            .create_columnar_collection("docs", &nonodb_core::columnar::Settings::default())
            .unwrap();
        for row in 0..5 {
            coll.insert_one(doc(&format!("s{shard}-{row}"), shard * 10 + row))
                .unwrap();
        }
        store.seal_columnar("docs").unwrap();
        store.compact_columnar("docs").unwrap();
        drop(store);
        paths.push(path);
    }

    let attach_root = root.path().join("attached");
    let added =
        ShardedCollection::attach_existing(&attach_root, "docs3", &paths, options(3)).unwrap();
    assert_eq!(added.shard_count(), 3);
    assert_eq!(added.count(&json!({})).unwrap(), 15);

    let removed =
        ShardedCollection::attach_existing(&attach_root, "docs2", &paths[..2], options(2)).unwrap();
    assert_eq!(removed.shard_count(), 2);
    assert_eq!(removed.count(&json!({})).unwrap(), 10);
    // The old catalog is untouched: adding/removing shards is a new-catalog
    // operation, never an in-place catalog mutation.
    assert_eq!(added.count(&json!({})).unwrap(), 15);
}

#[test]
fn sharded_lookup_matches_single_on_ten_shards() {
    let root = tempfile::tempdir().unwrap();
    let sharded = ShardedCollection::create(root.path(), "docs", options(10)).unwrap();
    let single_dir = root.path().join("single");
    let single_store = Store::open_with_map_size(&single_dir, options(10).map_size).unwrap();
    let single = single_store
        .create_columnar_collection("docs", &nonodb_core::columnar::Settings::default())
        .unwrap();

    let mut values = Vec::new();
    for index in 0..250 {
        let id = format!("lookup-{index:03}");
        let row = json!({
            "_id": id,
            "n": index,
            "text": if index % 3 == 0 { "paid" } else { "other" },
            "nested": {"a": index % 5, "b": [index, index + 1]},
            "flag": index % 2 == 0,
        });
        single.insert_one(row.clone()).unwrap();
        sharded.insert_one(row).unwrap();
        values.push(Value::String(format!("lookup-{index:03}")));
    }
    values.push(Value::String("lookup-003".into()));
    values.push(Value::String("missing".into()));

    let by = vec!["_id".to_string()];
    let (single_rows, single_stats) = single.lookup_fields_report(&by, &values, None).unwrap();
    let (sharded_rows, sharded_stats) = sharded.lookup_fields_report(&by, &values, None).unwrap();
    assert_eq!(sharded_rows, single_rows);
    // Compare the exact JSON token order and numeric/JSON type shape too, not
    // only object equality (serde_json maps are key-sorted without
    // `preserve_order`; both paths must still serialize byte-for-byte alike).
    fn shape(value: &Value) -> Value {
        match value {
            Value::Null => json!("null"),
            Value::Bool(_) => json!("bool"),
            Value::String(_) => json!("string"),
            Value::Number(number) if number.is_i64() => json!("i64"),
            Value::Number(number) if number.is_u64() => json!("u64"),
            Value::Number(_) => json!("f64"),
            Value::Array(items) => json!(["array", items.iter().map(shape).collect::<Vec<_>>()]),
            Value::Object(map) => json!([
                "object",
                map.iter()
                    .map(|(key, value)| json!([key, shape(value)]))
                    .collect::<Vec<_>>()
            ]),
        }
    }
    fn row_shape(value: &Option<Value>) -> Value {
        value.as_ref().map(shape).unwrap_or_else(|| json!("null"))
    }
    for (single_row, sharded_row) in single_rows.iter().zip(&sharded_rows) {
        assert_eq!(
            serde_json::to_string(single_row).unwrap(),
            serde_json::to_string(sharded_row).unwrap()
        );
        assert_eq!(row_shape(single_row), row_shape(sharded_row));
    }
    assert_eq!(
        serde_json::to_string(sharded_rows[0].as_ref().unwrap()).unwrap(),
        r#"{"_id":"lookup-000","flag":true,"n":0,"nested":{"a":0,"b":[0,1]},"text":"paid"}"#
    );
    assert_eq!(sharded_stats.found, single_stats.found);
    assert_eq!(sharded_stats.missing, single_stats.missing);
    assert_eq!(sharded_stats.selected_index, "_id_");
    assert!(sharded_stats.primary);
    assert_eq!(sharded_rows.len(), 252);
    assert_eq!(sharded_rows[3], sharded_rows[250]);
    assert!(sharded_rows[251].is_none());

    let too_many = vec![Value::String("lookup-000".into()); nonodb_core::MAX_LOOKUP_VALUES + 1];
    assert!(matches!(
        sharded.lookup_fields_report(&by, &too_many, None),
        Err(Error::Query(message)) if message.contains("10000")
    ));
}

#[test]
fn sharded_lookup_enforces_global_64_mib_budget() {
    let root = tempfile::tempdir().unwrap();
    let sharded = ShardedCollection::create(root.path(), "docs", options(10)).unwrap();
    let payload = "x".repeat(1_024_000);
    let mut values = Vec::new();
    // 66 distinct ~1 MiB documents exceed 64 MiB only if the limit is
    // enforced after merging shard results, not independently per shard.
    for index in 0..66 {
        let id = format!("large-{index:02}");
        sharded
            .insert_one(json!({"_id": id, "payload": payload}))
            .unwrap();
        values.push(Value::String(format!("large-{index:02}")));
    }
    let error = sharded
        .lookup("_id", &values, None)
        .expect_err("global lookup budget must reject the merged payload");
    assert!(
        matches!(error, Error::ResultTooLarge(bytes, limit) if bytes > limit),
        "{error}"
    );
}

#[test]
fn sharded_find_and_modify_is_shard_atomic_and_upserts() {
    let root = tempfile::tempdir().unwrap();
    let sharded = ShardedCollection::create(root.path(), "docs", options(5)).unwrap();
    sharded.insert_one(doc("fm-1", 1)).unwrap();

    let before = sharded
        .find_and_modify(&nonodb_core::FindAndModifyOptions {
            filter: &json!({"_id": "fm-1"}),
            update: Some(&json!({"$set": {"v": 2}})),
            sort: &[],
            new: false,
            upsert: false,
            remove: false,
            array_filters: &[],
            projection: None,
        })
        .unwrap();
    assert_eq!(before.value.as_ref().unwrap()["v"], 1);
    assert_eq!(before.matched, 1);
    assert_eq!(before.modified, 1);

    let after = sharded
        .find_and_modify(&nonodb_core::FindAndModifyOptions {
            filter: &json!({"_id": "fm-1"}),
            update: Some(&json!({"$set": {"v": 3}})),
            sort: &[],
            new: true,
            upsert: false,
            remove: false,
            array_filters: &[],
            projection: None,
        })
        .unwrap();
    assert_eq!(after.value.as_ref().unwrap()["v"], 3);

    let upsert = sharded
        .find_and_modify(&nonodb_core::FindAndModifyOptions {
            filter: &json!({"_id": "fm-new"}),
            update: Some(&json!({"$set": {"v": 9}})),
            sort: &[],
            new: true,
            upsert: true,
            remove: false,
            array_filters: &[],
            projection: None,
        })
        .unwrap();
    assert_eq!(
        upsert.upserted_id.as_ref().and_then(Value::as_str),
        Some("fm-new")
    );
    assert_eq!(sharded.find_by_key("fm-new").unwrap().unwrap()["v"], 9);

    let generated = sharded
        .find_and_modify(&nonodb_core::FindAndModifyOptions {
            filter: &json!({"v": 11}),
            update: Some(&json!({"$set": {"v": 11}})),
            sort: &[],
            new: true,
            upsert: true,
            remove: false,
            array_filters: &[],
            projection: None,
        })
        .unwrap();
    let id = generated.upserted_id.expect("upsert assigns an id");
    let key = nonodb_core::id::key_from_value(&id).expect("valid id");
    assert_eq!(sharded.find_by_key(&key).unwrap().unwrap()["v"], 11);

    let removed = sharded
        .find_and_modify(&nonodb_core::FindAndModifyOptions {
            filter: &json!({"_id": "fm-1"}),
            update: None,
            sort: &[],
            new: false,
            upsert: false,
            remove: true,
            array_filters: &[],
            projection: None,
        })
        .unwrap();
    assert_eq!(removed.value.as_ref().unwrap()["v"], 3);
    assert!(sharded.find_by_key("fm-1").unwrap().is_none());

    let error = sharded
        .find_and_modify(&nonodb_core::FindAndModifyOptions {
            filter: &json!({"v": 9}),
            update: Some(&json!({"$set": {"v": 10}})),
            sort: &[],
            new: false,
            upsert: false,
            remove: false,
            array_filters: &[],
            projection: None,
        })
        .unwrap_err();
    assert!(
        matches!(&error, Error::ShardedUnsupported { operation, .. } if operation == "find_and_modify"),
        "{error}"
    );
}

#[test]
fn sharded_history_and_get_version_merge_one_timeline() {
    let root = tempfile::tempdir().unwrap();
    let mut sharded = ShardedCollection::create(root.path(), "docs", options(5)).unwrap();
    sharded.set_history(10).unwrap();
    sharded.insert_one(doc("hist-1", 1)).unwrap();
    sharded
        .update(&json!({"_id": "hist-1"}), &json!({"$set": {"v": 2}}), false)
        .unwrap();
    sharded
        .update(&json!({"_id": "hist-1"}), &json!({"$set": {"v": 3}}), false)
        .unwrap();

    let history = sharded.history("hist-1", None, true).unwrap();
    assert_eq!(history.len(), 3);
    assert_eq!(history[0].op, "update");
    assert_eq!(history[0].doc.as_ref().unwrap()["v"], 3);
    assert_eq!(history[2].op, "insert");
    assert!(history.windows(2).all(|pair| pair[0].rev >= pair[1].rev));

    let expected = history[1].clone();
    let version = sharded
        .get_version("hist-1", expected.rev)
        .unwrap()
        .expect("exact revision");
    assert_eq!(version, expected);

    let page = sharded.history("hist-1", Some(2), false).unwrap();
    assert_eq!(page.len(), 2);
    assert!(page.iter().all(|entry| entry.doc.is_none()));
}

#[test]
fn sharded_one_shard_matches_single_collection_path() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(1)).unwrap();
    assert_eq!(docs.shard_count(), 1);
    for index in 0..12 {
        docs.insert_one(doc(&format!("one-{index:03}"), index))
            .unwrap();
    }
    assert_eq!(docs.count(&json!({})).unwrap(), 12);
    assert_eq!(docs.find_by_key("one-007").unwrap().unwrap()["v"], 7);
    let rows = docs
        .find(&FindQuery {
            filter: json!({"v": {"$gte": 10}}),
            sort: vec![("v".into(), 1)],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1]["v"], 11);
}

#[test]
fn sharded_two_shards_route_and_apply_multi_writes() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
    assert_eq!(docs.shard_count(), 2);
    for index in 0..20 {
        docs.insert_one(doc(&format!("two-{index:03}"), index))
            .unwrap();
    }
    let ids: Vec<String> = (0..20).map(|index| format!("two-{index:03}")).collect();
    let routed: std::collections::BTreeSet<usize> =
        ids.iter().map(|id| docs.route_shard(id)).collect();
    assert_eq!(routed.len(), 2);
    assert_eq!(
        docs.update(&json!({}), &json!({"$set": {"twos": true}}), true)
            .unwrap(),
        20
    );
    assert_eq!(docs.count(&json!({"twos": true})).unwrap(), 20);
    assert_eq!(docs.delete(&json!({"twos": true}), true).unwrap(), 20);
    assert_eq!(docs.count(&json!({})).unwrap(), 0);
}

#[test]
fn sharded_routed_aggregate_and_count_are_mergeable() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..30 {
        docs.insert_one(json!({
            "_id": format!("routed-{index:03}"),
            "status": if index % 2 == 0 { "paid" } else { "other" },
            "amount": index,
        }))
        .unwrap();
    }
    let rows = docs
        .aggregate(&[
            json!({"$match": {"_id": {"$in": ["routed-004", "missing-999"]}}}),
            json!({"$group": {"_id": "$status", "n": {"$sum": 1}}}),
        ])
        .unwrap();
    assert_eq!(rows, vec![json!({"_id": "paid", "n": 1})]);

    let counted = docs.aggregate(&[json!({"$count": "n"})]).unwrap();
    assert_eq!(counted, vec![json!({"n": 30})]);
}

#[test]
fn sharded_aggregate_explain_is_targeted_or_scatter() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..30 {
        docs.insert_one(json!({"_id": format!("plan-{index:03}"), "g": index % 3, "v": index}))
            .unwrap();
    }
    let targeted = docs
        .explain_aggregate(&[
            json!({"$match": {"_id": {"$in": ["plan-000", "plan-001"]}}}),
            json!({"$group": {"_id": "$g", "n": {"$sum": 1}}}),
        ])
        .unwrap();
    assert_eq!(targeted["plan"], "targeted");
    assert_eq!(targeted["sharded"], true);
    assert!(targeted["targeted_shards"].as_array().unwrap().len() <= 2);
    assert_eq!(targeted["pushdown"].as_array().unwrap().len(), 1);
    assert_eq!(targeted["merge"], "shard-partial-merge");
    assert_eq!(targeted["estimates"]["documents"], 2);
    assert_eq!(targeted["estimates"]["basis"], "requested_ids");

    let scatter = docs
        .explain_aggregate(&[json!({"$match": {"g": 1}}), json!({"$sort": {"v": 1}})])
        .unwrap();
    assert_eq!(scatter["plan"], "scatter");
    assert_eq!(scatter["shards"], 3);
    assert_eq!(scatter["merge"], "global-sort-merge");
    assert_eq!(scatter["estimates"]["basis"], "collection_rows_upper_bound");
    assert!(scatter["limits"]["max_docs"].as_u64().unwrap() > 0);
}

#[test]
fn sharded_lookup_equality_matches_local_across_shards() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let foreign = ShardedCollection::create(root.path(), "foreign", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let local_store = Store::open(local_root.path()).unwrap();
    let local_docs = local_store
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    let local_foreign = local_store
        .create_collection("foreign", CollectionProfile::Standard)
        .unwrap();
    for index in 0..30 {
        let host = json!({
            "_id": format!("host-{index:03}"),
            "fk": index % 7,
            "arr": [index % 3, index % 5],
        });
        docs.insert_one(host.clone()).unwrap();
        local_docs.insert_one(host).unwrap();
        let row = json!({
            "_id": format!("foreign-{index:03}"),
            "fk": index % 7,
            "v": index,
        });
        foreign.insert_one(row.clone()).unwrap();
        local_foreign.insert_one(row).unwrap();
    }
    let pipeline = [
        json!({"$lookup": {"from": "foreign", "localField": "fk", "foreignField": "fk", "as": "joined"}}),
        json!({"$sort": {"_id": 1}}),
    ];
    let direct = foreign
        .find(&nonodb_core::FindQuery {
            filter: json!({"fk": 0}),
            limit: Some(10),
            ..Default::default()
        })
        .unwrap();
    assert!(!direct.is_empty(), "direct foreign find returned empty");
    foreign.close();
    let rows = docs.aggregate(&pipeline).unwrap();
    assert_eq!(rows, local_docs.aggregate(&pipeline).unwrap());
    assert_eq!(rows.len(), 30);
    for row in &rows {
        let joined = row["joined"].as_array().unwrap();
        assert!(!joined.is_empty());
        let mut ids: Vec<_> = joined
            .iter()
            .map(|doc| doc["_id"].as_str().unwrap())
            .collect();
        let sorted = ids.clone();
        ids.sort();
        assert_eq!(ids, sorted);
    }
    let missing = docs
        .aggregate(&[json!({"$lookup": {"from": "missing", "localField": "fk", "foreignField": "fk", "as": "joined"}})])
        .unwrap();
    assert!(missing
        .iter()
        .all(|row| row["joined"].as_array().unwrap().is_empty()));
}

#[test]
fn sharded_unionwith_appends_without_dedup() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let archive = ShardedCollection::create(root.path(), "archive", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let store = Store::open(local_root.path()).unwrap();
    let local_docs = store
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    let local_archive = store
        .create_collection("archive", CollectionProfile::Standard)
        .unwrap();
    for index in 0..9 {
        let row = json!({"_id": format!("doc-{index:03}"), "v": index});
        docs.insert_one(row.clone()).unwrap();
        local_docs.insert_one(row).unwrap();
    }
    for index in 0..5 {
        let row = json!({"_id": format!("doc-{index:03}"), "v": 100 + index});
        archive.insert_one(row.clone()).unwrap();
        local_archive.insert_one(row).unwrap();
    }
    archive.close();
    let pipeline = [json!({"$unionWith": {"coll": "archive"}})];
    let rows = docs.aggregate(&pipeline).unwrap();
    assert_eq!(rows, local_docs.aggregate(&pipeline).unwrap());
    assert_eq!(rows.len(), 14);
    assert_eq!(rows[0]["_id"], "doc-000");
    assert_eq!(rows[8]["_id"], "doc-008");
    assert!(rows.iter().filter(|row| row["_id"] == "doc-000").count() >= 2);

    let missing = docs
        .aggregate(&[json!({"$unionWith": "does-not-exist"})])
        .unwrap();
    assert_eq!(missing.len(), 9);
}

#[test]
fn sharded_graphlookup_bfs_cycle_depth_and_limit() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let edges = ShardedCollection::create(root.path(), "edges", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let store = Store::open(local_root.path()).unwrap();
    let local_docs = store
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    let local_edges = store
        .create_collection("edges", CollectionProfile::Standard)
        .unwrap();
    let start_row = json!({"_id": "start", "node": "a"});
    docs.insert_one(start_row.clone()).unwrap();
    local_docs.insert_one(start_row).unwrap();
    for (id, from, to) in [
        ("e1", "a", "b"),
        ("e2", "b", "c"),
        ("e3", "c", "d"),
        ("e4", "d", "a"),
    ] {
        let row = json!({"_id": id, "from": from, "to": to});
        edges.insert_one(row.clone()).unwrap();
        local_edges.insert_one(row).unwrap();
    }
    edges.close();
    let pipeline = [json!({"$graphLookup": {
        "from": "edges",
        "startWith": "$node",
        "connectFromField": "to",
        "connectToField": "from",
        "as": "path",
        "maxDepth": 2,
        "depthField": "depth"
    }})];
    let rows = docs.aggregate(&pipeline).unwrap();
    assert_eq!(rows, local_docs.aggregate(&pipeline).unwrap());
    let path = rows[0]["path"].as_array().unwrap();
    assert_eq!(path.len(), 3);
    assert_eq!(path[0]["_id"], "e1");
    assert_eq!(path[0]["depth"], 0);
    assert_eq!(path[1]["_id"], "e2");
    assert_eq!(path[1]["depth"], 1);
    assert_eq!(path[2]["_id"], "e3");
    assert_eq!(path[2]["depth"], 2);
}

#[test]
fn sharded_sql_select_order_limit_offset_matches_local() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let store = Store::open(local_root.path()).unwrap();
    let local = store
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    for index in 0..40 {
        let row = json!({
            "_id": format!("s{index:03}"),
            "team": if index % 2 == 0 { "a" } else { "b" },
            "score": index % 9,
            "name": format!("n{}", index % 5),
        });
        docs.insert_one(row.clone()).unwrap();
        local.insert_one(row).unwrap();
    }
    let sql = "SELECT _id, score, name FROM docs WHERE score >= 3 ORDER BY score DESC, _id ASC LIMIT 7 OFFSET 2";
    let prepared = nonodb_core::sql::PreparedSql::parse(sql).unwrap();
    let sharded_rows = prepared.execute_sharded(&docs, &[]).unwrap();
    let local_rows = prepared.execute(&local, &[]).unwrap();
    assert_eq!(sharded_rows, local_rows);
    assert_eq!(sharded_rows.len(), 7);
    let plan = prepared.explain_sharded(&docs, &[]).unwrap();
    assert_eq!(plan["sharded"], true);
    assert_eq!(plan["shards"], 3);
    assert_eq!(plan["merge"], "global-sort-merge");
    assert_eq!(plan["plan"], "scatter");
}

#[test]
fn sharded_lookup_null_missing_duplicates_and_arrays_match_local() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(4)).unwrap();
    let foreign = ShardedCollection::create(root.path(), "foreign", options(4)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let store = Store::open(local_root.path()).unwrap();
    let local_docs = store
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    let local_foreign = store
        .create_collection("foreign", CollectionProfile::Standard)
        .unwrap();
    let hosts = vec![
        json!({"_id": "h1", "fk": 1}),
        json!({"_id": "h2", "fk": null}),
        json!({"_id": "h3"}),
        json!({"_id": "h4", "fk": [1, 2]}),
        json!({"_id": "h5", "fk": 1}),
    ];
    let rows = vec![
        json!({"_id": "f1", "fk": 1, "v": "a"}),
        json!({"_id": "f2", "fk": 1, "v": "b"}),
        json!({"_id": "f3", "fk": null, "v": "n"}),
        json!({"_id": "f4", "v": "missing"}),
        json!({"_id": "f5", "fk": 2, "v": "c"}),
        json!({"_id": "f6", "fk": [1, 2], "v": "multi"}),
    ];
    for host in hosts {
        docs.insert_one(host.clone()).unwrap();
        local_docs.insert_one(host).unwrap();
    }
    for row in rows {
        foreign.insert_one(row.clone()).unwrap();
        local_foreign.insert_one(row).unwrap();
    }
    foreign.close();
    let pipeline = [json!({"$lookup": {
        "from": "foreign",
        "localField": "fk",
        "foreignField": "fk",
        "as": "joined"
    }})];
    let sharded = docs.aggregate(&pipeline).unwrap();
    let local = local_docs.aggregate(&pipeline).unwrap();
    assert_eq!(sharded, local);
    for row in &sharded {
        assert!(row["joined"].as_array().unwrap().len() <= 4);
    }
}

#[test]
fn sharded_explain_reports_join_side_pushdown_and_limits() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    docs.insert_one(json!({"_id": "a", "fk": 1})).unwrap();
    let plan = docs
        .explain_aggregate(&[
            json!({"$match": {"_id": "a"}}),
            json!({"$lookup": {
                "from": "foreign",
                "localField": "fk",
                "foreignField": "fk",
                "as": "joined"
            }}),
            json!({"$sort": {"_id": 1}}),
        ])
        .unwrap();
    assert_eq!(plan["plan"], "targeted");
    assert_eq!(plan["join"]["type"], "lookup");
    assert_eq!(plan["join"]["mode"], "equality");
    assert_eq!(plan["join"]["build_side"], "foreign");
    assert_eq!(plan["pushdown"].as_array().unwrap().len(), 1);
    assert!(plan["limits"]["max_docs"].as_u64().unwrap() > 0);
}

#[test]
fn sharded_sql_explain_uses_the_execution_planner_for_targeted_ids() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    docs.insert_one(json!({"_id": "sql-target", "v": 1}))
        .unwrap();
    let prepared =
        nonodb_core::sql::PreparedSql::parse("SELECT _id FROM docs WHERE _id = 'sql-target'")
            .unwrap();
    let plan = prepared.explain_sharded(&docs, &[]).unwrap();
    assert_eq!(plan["plan"], "targeted");
    assert_eq!(plan["shards"], 3);
    assert_eq!(plan["targeted_shards"].as_array().unwrap().len(), 1);
    assert_eq!(plan["estimates"]["documents"], 1);
    assert_eq!(plan["estimates"]["basis"], "requested_ids");
    assert_eq!(prepared.execute_sharded(&docs, &[]).unwrap().len(), 1);
}

#[test]
fn sharded_sql_join_inner_left_and_star_rejection_match_local() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let foreign = ShardedCollection::create(root.path(), "foreign", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let store = Store::open(local_root.path()).unwrap();
    let local_docs = store
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    let local_foreign = store
        .create_collection("foreign", CollectionProfile::Standard)
        .unwrap();
    for row in [
        json!({"_id": "m1", "fk": 1}),
        json!({"_id": "m2", "fk": 2}),
        json!({"_id": "m3", "fk": 9}),
    ] {
        docs.insert_one(row.clone()).unwrap();
        local_docs.insert_one(row).unwrap();
    }
    for row in [
        json!({"_id": "f1", "key": 1, "v": "a"}),
        json!({"_id": "f2", "key": 2, "v": "b"}),
    ] {
        foreign.insert_one(row.clone()).unwrap();
        local_foreign.insert_one(row).unwrap();
    }
    foreign.close();

    let inner = "SELECT d._id AS id, o.v AS label FROM docs AS d JOIN foreign AS o ON d.fk = o.key ORDER BY id";
    let prepared = nonodb_core::sql::PreparedSql::parse(inner).unwrap();
    let sharded_rows = prepared.execute_sharded(&docs, &[]).unwrap();
    let local_rows = prepared.execute(&local_docs, &[]).unwrap();
    assert_eq!(sharded_rows, local_rows);
    assert_eq!(sharded_rows.len(), 2);
    assert_eq!(sharded_rows[0]["label"], "a");

    let left = "SELECT d._id AS id, o.v AS label FROM docs d LEFT JOIN foreign o ON d.fk = o.key ORDER BY id";
    let prepared = nonodb_core::sql::PreparedSql::parse(left).unwrap();
    let sharded_rows = prepared.execute_sharded(&docs, &[]).unwrap();
    let local_rows = prepared.execute(&local_docs, &[]).unwrap();
    assert_eq!(sharded_rows, local_rows);
    assert_eq!(sharded_rows.len(), 3);
    assert_eq!(sharded_rows[2]["label"], Value::Null);

    let star =
        nonodb_core::sql::PreparedSql::parse("SELECT * FROM docs d JOIN foreign o ON d.fk = o.key")
            .unwrap();
    let error = star
        .execute_sharded(&docs, &[])
        .expect_err("SELECT * with JOIN must be rejected");
    assert_eq!(error.code(), "invalid_sql");
}

#[test]
fn sharded_sql_join_explain_reports_targeting_and_coordinator_build() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(4)).unwrap();
    let foreign = ShardedCollection::create(root.path(), "foreign", options(4)).unwrap();
    docs.insert_one(json!({"_id": "target", "fk": 1})).unwrap();
    foreign
        .insert_one(json!({"_id": "f1", "key": 1, "v": "a"}))
        .unwrap();
    foreign.close();

    let targeted = "SELECT d._id AS id, o.v AS label FROM docs AS d JOIN foreign AS o ON d.fk = o.key WHERE d._id = 'target'";
    let prepared = nonodb_core::sql::PreparedSql::parse(targeted).unwrap();
    assert_eq!(prepared.execute_sharded(&docs, &[]).unwrap().len(), 1);
    let plan = prepared.explain_sharded(&docs, &[]).unwrap();
    assert_eq!(plan["plan"], "targeted");
    assert_eq!(plan["targeted_shards"].as_array().unwrap().len(), 1);
    assert_eq!(plan["merge"], "coordinator-join");
    assert_eq!(plan["join"]["type"], "lookup");
    assert_eq!(plan["join"]["mode"], "equality");
    assert_eq!(plan["join"]["build_side"], "foreign");
    assert_eq!(plan["join_clause"]["kind"], "inner");
    assert_eq!(plan["join_clause"]["local_field"], "fk");
    assert_eq!(plan["join_clause"]["foreign_field"], "key");

    let scatter =
        "SELECT d._id AS id, o.v AS label FROM docs d LEFT JOIN foreign o ON d.fk = o.key";
    let prepared = nonodb_core::sql::PreparedSql::parse(scatter).unwrap();
    let plan = prepared.explain_sharded(&docs, &[]).unwrap();
    assert_eq!(plan["plan"], "scatter");
    assert_eq!(plan["merge"], "coordinator-join");
    assert_eq!(plan["join_clause"]["kind"], "left");
}

#[test]
fn sharded_sql_join_rejects_unsupported_forms_with_typed_errors() {
    let _env = env_lock();
    for sql in [
        "SELECT d._id FROM docs d RIGHT JOIN foreign o ON d.fk = o.key",
        "SELECT d._id FROM docs d FULL JOIN foreign o ON d.fk = o.key",
        "SELECT d._id FROM docs d CROSS JOIN foreign o",
        "SELECT d._id FROM docs d JOIN foreign o ON d.fk > o._id",
        "SELECT d._id FROM docs d JOIN foreign o ON d.fk = d._id",
        "SELECT d._id FROM docs d JOIN foreign o ON d._id = o._id JOIN other x ON x._id = o._id",
        "SELECT * FROM docs UNION SELECT * FROM other",
        "WITH x AS (SELECT * FROM docs) SELECT * FROM x",
        "UPDATE docs JOIN foreign o ON docs.fk = o._id SET v = 1",
        "DELETE FROM docs JOIN foreign o ON docs.fk = o._id",
        "INSERT INTO docs (_id) SELECT _id FROM foreign",
    ] {
        let error = nonodb_core::sql::PreparedSql::parse(sql)
            .err()
            .unwrap_or_else(|| panic!("unsupported SQL accepted: {sql}"));
        assert_eq!(error.code(), "invalid_sql", "{sql}: {error}");
    }
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let prepared = nonodb_core::sql::PreparedSql::parse(
        "SELECT d._id AS id, o.v AS v FROM docs d JOIN missing o ON d.fk = o._id",
    )
    .unwrap();
    let error = prepared
        .execute_sharded(&docs, &[])
        .expect_err("a join to a missing/non-sharded collection must not return empty rows");
    assert_eq!(error.code(), "unsupported_operation");
    assert!(error.to_string().contains("not sharded"), "{error}");
}

#[test]
fn sharded_sql_group_by_having_matches_local() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let store = Store::open(local_root.path()).unwrap();
    let local = store
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    for index in 0..30 {
        let row = json!({
            "_id": format!("g{index:03}"),
            "team": if index % 3 == 0 { "a" } else if index % 3 == 1 { "b" } else { "c" },
            "score": index % 5,
        });
        docs.insert_one(row.clone()).unwrap();
        local.insert_one(row).unwrap();
    }
    let sql = "SELECT team, COUNT(*) AS n, SUM(score) AS total FROM docs GROUP BY team HAVING COUNT(*) > 5 ORDER BY total DESC";
    let prepared = nonodb_core::sql::PreparedSql::parse(sql).unwrap();
    assert_eq!(
        prepared.execute_sharded(&docs, &[]).unwrap(),
        prepared.execute(&local, &[]).unwrap()
    );
}

fn test_hash(value: &str) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in value.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn all_ids(collection: &ShardedCollection) -> std::collections::BTreeSet<String> {
    collection
        .find(&FindQuery::default())
        .unwrap()
        .into_iter()
        .map(|doc| doc["_id"].as_str().unwrap().to_string())
        .collect()
}

#[test]
fn sharded_add_shard_moves_only_the_new_route_and_loses_nothing() {
    let _guard = env_lock();
    let root = tempfile::tempdir().unwrap();
    let ids: Vec<String> = (0..320)
        .map(|index| format!("reshard-{index:03}"))
        .collect();
    {
        let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
        for (index, id) in ids.iter().enumerate() {
            docs.insert_one(doc(id, index as i64)).unwrap();
        }
        assert_eq!(docs.count(&json!({})).unwrap(), ids.len());
    }

    // Adding the fourth shard uses the new `hash % 4 == 3` boundary only.
    let expected: std::collections::BTreeSet<String> = ids
        .iter()
        .filter(|id| test_hash(id) % 4 == 3)
        .cloned()
        .collect();
    assert!(expected.len() > 20, "test needs a meaningful moved subset");

    let report = add_shard(root.path(), "docs").unwrap();
    assert_eq!(report.shards_before, 3);
    assert_eq!(report.shards_after, 4);
    assert_eq!(report.moved_documents, expected.len() as u64);
    assert_eq!(report.state, "active");
    assert_eq!(report.phase, "complete");

    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.shard_count(), 4);
    assert_eq!(docs.catalog().routing_epoch, report.routing_epoch_after);
    assert_eq!(docs.catalog().routing_steps.len(), 1);
    assert_eq!(docs.count(&json!({})).unwrap(), ids.len());
    let found = all_ids(&docs);
    assert_eq!(found.len(), ids.len());
    for id in &ids {
        let routed = docs.route_shard(id);
        let expected_route = if expected.contains(id) {
            3
        } else {
            (test_hash(id) % 3) as usize
        };
        assert_eq!(routed, expected_route, "unexpected route for {id}");
        assert!(docs.find_by_key(id).unwrap().is_some(), "lost {id}");
    }
    let moved_on_disk: std::collections::BTreeSet<String> = docs
        .collection(3)
        .unwrap()
        .find(&FindQuery::default())
        .unwrap()
        .into_iter()
        .map(|doc| doc["_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(moved_on_disk, expected);
}

#[test]
fn sharded_add_shard_handles_boundary_ids_exactly() {
    let _guard = env_lock();
    let root = tempfile::tempdir().unwrap();
    // Boundary ids on both sides of the new 3-way modulo boundary.
    let mut by_class = std::collections::BTreeMap::<u64, Vec<String>>::new();
    let mut index = 0usize;
    while by_class.values().map(Vec::len).sum::<usize>() < 32 {
        let id = format!("boundary-{index:04}");
        by_class.entry(test_hash(&id) % 3).or_default().push(id);
        index += 1;
    }
    let ids: Vec<String> = by_class.values().flatten().cloned().collect();
    {
        let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
        for (row, id) in ids.iter().enumerate() {
            docs.insert_one(doc(id, row as i64)).unwrap();
        }
    }
    let report = add_shard(root.path(), "docs").unwrap();
    assert_eq!(
        report.moved_documents,
        by_class.get(&2).unwrap().len() as u64
    );
    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.count(&json!({})).unwrap(), ids.len());
    for (class, class_ids) in by_class {
        for id in class_ids {
            let routed = docs.route_shard(&id);
            if class == 2 {
                assert_eq!(routed, 2, "boundary id {id} must move to the new shard");
            } else {
                assert_eq!(
                    routed,
                    (test_hash(&id) % 2) as usize,
                    "boundary id {id} moved unexpectedly"
                );
            }
            assert!(docs.find_by_key(&id).unwrap().is_some());
        }
    }
}

#[test]
fn sharded_add_shard_resumes_after_copy_and_delete_interruptions() {
    let _guard = env_lock();
    let root = tempfile::tempdir().unwrap();
    let ids: Vec<String> = (0..180).map(|index| format!("resume-{index:03}")).collect();
    {
        let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
        for (index, id) in ids.iter().enumerate() {
            docs.insert_one(doc(id, index as i64)).unwrap();
        }
    }
    let expected = ids.iter().filter(|id| test_hash(id) % 3 == 2).count() as u64;

    std::env::set_var("NONODB_RESHARD_STOP_PHASE", "copying");
    let interrupted = add_shard(root.path(), "docs").unwrap_err();
    std::env::remove_var("NONODB_RESHARD_STOP_PHASE");
    assert!(interrupted.to_string().contains("injected"));
    let busy = ShardedCollection::open(root.path(), "docs").unwrap_err();
    assert_eq!(busy.code(), "catalog_busy");
    let report = resume_reshard(root.path(), "docs").unwrap();
    assert!(report.resumed);
    assert_eq!(report.moved_documents, expected);
    assert_eq!(report.shards_after, 3);

    // Now interrupt after the deleting phase, before the publish point.
    std::env::set_var("NONODB_RESHARD_STOP_PHASE", "deleting");
    let interrupted = add_shard(root.path(), "docs").unwrap_err();
    std::env::remove_var("NONODB_RESHARD_STOP_PHASE");
    assert!(interrupted.to_string().contains("injected"));
    let report = resume_reshard(root.path(), "docs").unwrap();
    assert!(report.resumed);
    assert_eq!(report.shards_after, 4);

    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.count(&json!({})).unwrap(), ids.len());
    assert_eq!(all_ids(&docs).len(), ids.len());
    for id in &ids {
        assert!(docs.find_by_key(id).unwrap().is_some(), "lost {id}");
    }
}

#[test]
fn sharded_add_shard_rolls_back_to_the_previous_topology() {
    let _guard = env_lock();
    let root = tempfile::tempdir().unwrap();
    let ids: Vec<String> = (0..150)
        .map(|index| format!("rollback-{index:03}"))
        .collect();
    {
        let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
        for (index, id) in ids.iter().enumerate() {
            docs.insert_one(doc(id, index as i64)).unwrap();
        }
    }
    let added = add_shard(root.path(), "docs").unwrap();
    assert_eq!(added.shards_after, 4);
    {
        let docs = ShardedCollection::open(root.path(), "docs").unwrap();
        assert_eq!(docs.count(&json!({})).unwrap(), ids.len());
        assert!(docs.collection(3).unwrap().count(&json!({})).unwrap() > 0);
    }
    let rolled = rollback_reshard(root.path(), "docs").unwrap();
    assert_eq!(rolled.shards_before, 4);
    assert_eq!(rolled.shards_after, 3);
    assert_eq!(rolled.routing_epoch_after, added.routing_epoch_before);
    assert_eq!(rolled.moved_documents, added.moved_documents);

    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.shard_count(), 3);
    assert_eq!(docs.catalog().routing_steps, Vec::new());
    assert_eq!(docs.count(&json!({})).unwrap(), ids.len());
    assert_eq!(all_ids(&docs).len(), ids.len());
    for id in &ids {
        assert_eq!(docs.route_shard(id), (test_hash(id) % 3) as usize);
        assert!(docs.find_by_key(id).unwrap().is_some(), "lost {id}");
    }
}

#[test]
fn sharded_rollback_finishes_an_interrupted_copy() {
    let _guard = env_lock();
    let root = tempfile::tempdir().unwrap();
    let ids: Vec<String> = (0..90).map(|index| format!("abort-{index:03}")).collect();
    {
        let docs = ShardedCollection::create(root.path(), "docs", options(2)).unwrap();
        for (index, id) in ids.iter().enumerate() {
            docs.insert_one(doc(id, index as i64)).unwrap();
        }
    }
    std::env::set_var("NONODB_RESHARD_STOP_PHASE", "copying");
    let interrupted = add_shard(root.path(), "docs").unwrap_err();
    std::env::remove_var("NONODB_RESHARD_STOP_PHASE");
    assert!(interrupted.to_string().contains("injected"));
    let rolled = rollback_reshard(root.path(), "docs").unwrap();
    assert_eq!(rolled.operation, "rollback");
    assert_eq!(rolled.shards_after, 2);

    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.shard_count(), 2);
    assert_eq!(docs.count(&json!({})).unwrap(), ids.len());
    for id in &ids {
        assert!(docs.find_by_key(id).unwrap().is_some(), "lost {id}");
    }
}

#[test]
fn sharded_add_shard_rejects_suffix_routing_with_a_typed_error() {
    let _guard = env_lock();
    let root = tempfile::tempdir().unwrap();
    let mut shard_options = options(2);
    shard_options.key = ShardKey::Suffix;
    {
        let docs = ShardedCollection::create(root.path(), "docs", shard_options).unwrap();
        docs.insert_one(doc("suffix-s0", 1)).unwrap();
    }
    let error = add_shard(root.path(), "docs").unwrap_err();
    assert_eq!(error.code(), "unsupported_operation");
    let docs = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(docs.shard_count(), 2);
    assert!(docs.find_by_key("suffix-s0").unwrap().is_some());
}

#[test]
fn sharded_multi_shard_update_delete_route_exact_id_with_extra_predicate() {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let oid = json!({"$oid": "64b64c0000000000000000aa"});
    docs.insert_one(json!({"_id": oid.clone(), "tenant": "a", "v": 1}))
        .unwrap();
    docs.insert_one(json!({"_id": "string-doc", "tenant": "a", "v": 1}))
        .unwrap();
    docs.insert_one(json!({"_id": "string-other", "tenant": "b", "v": 1}))
        .unwrap();

    // multi=false with exact `_id` plus an extra predicate routes to the
    // owning shard instead of being refused as a cross-shard write.
    assert_eq!(
        docs.update(
            &json!({"_id": oid.clone(), "tenant": "a"}),
            &json!({"$set": {"v": 2}}),
            false,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        docs.update(
            &json!({"_id": oid.clone(), "tenant": "wrong"}),
            &json!({"$set": {"v": 3}}),
            false,
        )
        .unwrap(),
        0
    );
    assert_eq!(
        docs.find(&FindQuery {
            filter: json!({"_id": oid.clone()}),
            ..Default::default()
        })
        .unwrap()[0]["v"],
        2
    );
    assert_eq!(
        docs.update(
            &json!({"_id": "string-doc", "tenant": "a"}),
            &json!({"$set": {"v": 4}}),
            false,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        docs.delete(&json!({"_id": oid.clone(), "tenant": "wrong"}), false)
            .unwrap(),
        0
    );
    assert_eq!(
        docs.delete(&json!({"_id": oid.clone(), "tenant": "a"}), false)
            .unwrap(),
        1
    );
    assert_eq!(
        docs.delete(&json!({"_id": "string-other", "tenant": "b"}), false)
            .unwrap(),
        1
    );
    assert_eq!(docs.count(&json!({})).unwrap(), 1);
}

#[test]
fn duplicate_object_id_errors_expose_visible_id_not_internal_key() {
    let oid = json!({"$oid": "64b64c0000000000000000bb"});
    // Standard and columnar single-store collections.
    for profile in [
        nonodb_core::CollectionProfile::Standard,
        nonodb_core::CollectionProfile::Columnar,
    ] {
        let root = tempfile::tempdir().unwrap();
        let store = Store::open(root.path()).unwrap();
        let c = store.create_collection("docs", profile).unwrap();
        c.insert_one(json!({"_id": oid.clone(), "v": 1})).unwrap();
        let error = c
            .insert_one(json!({"_id": oid.clone(), "v": 2}))
            .unwrap_err();
        assert!(
            matches!(error, Error::DuplicateKey(_)),
            "unexpected error: {error}"
        );
        let message = error.to_string();
        assert!(message.contains("64b64c0000000000000000bb"), "{message}");
        assert!(
            !message.contains("10ffff") && !message.contains("oid:"),
            "internal key leaked: {message}"
        );
    }
    // Sharded collection.
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    docs.insert_one(json!({"_id": oid.clone(), "v": 1}))
        .unwrap();
    let error = docs.insert_one(json!({"_id": oid, "v": 2})).unwrap_err();
    assert!(
        matches!(error, Error::DuplicateKey(_)),
        "unexpected error: {error}"
    );
    let message = error.to_string();
    assert!(message.contains("64b64c0000000000000000bb"), "{message}");
    assert!(
        !message.contains("10ffff") && !message.contains("oid:"),
        "internal key leaked: {message}"
    );
}
