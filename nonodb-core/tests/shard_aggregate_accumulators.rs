//! T9e: accumulator merging, financial/analytic stages and `$sample` on
//! sharded collections.
//!
//! Every assertion compares the sharded coordinator against the local
//! reference collection. The financial indicators are `$setWindowFields`
//! operators (the local `$group` accumulator set is separate, see
//! `docs/api.md`), so they must run on the bounded streaming plan after the
//! global `_id` merge instead of averaging per-shard state.

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Mutex, MutexGuard};

use nonodb_core::shard::{
    ShardOptions, ShardedCollection, SHARDED_AGG_GLOBAL_FALLBACKS, SHARDED_AGG_MATERIALIZED_DOCS,
};
use nonodb_core::{CollectionProfile, Store};
use serde_json::{json, Value};

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn env_lock() -> MutexGuard<'static, ()> {
    ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner())
}

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 96 * 1024 * 1024,
        ..Default::default()
    }
}

fn reset_counters() {
    SHARDED_AGG_MATERIALIZED_DOCS.store(0, Ordering::SeqCst);
    SHARDED_AGG_GLOBAL_FALLBACKS.store(0, Ordering::SeqCst);
}

/// A deterministic pseudo random walk so RSI/MACD/drawdown are not constant
/// and the result is reproducible without depending on `rand`.
fn walk(index: usize) -> f64 {
    let mut state = (index as u64)
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    state ^= state >> 33;
    let unit = (state % 10_000) as f64 / 10_000.0;
    100.0 + unit * 10.0
}

fn market_doc(index: usize) -> Value {
    let close = walk(index);
    let group = ["a", "b", "c"][index % 3];
    json!({
        "_id": format!("fin-{index:05}"),
        "g": group,
        "seq": index as i64,
        "close": close,
        "high": close + 1.5,
        "low": close - 1.25,
        "volume": ((index % 7) + 1) as f64,
        "ret": (walk(index + 1) - close) / close,
    })
}

fn financial_pipeline() -> Vec<Value> {
    vec![json!({
        "$setWindowFields": {
            "partitionBy": "$g",
            "sortBy": {"seq": 1},
            "output": {
                "sma": {"$sma": {"input": "$close", "period": 5}},
                "ema": {"$ema": {"input": "$close", "period": 5}},
                "rsi": {"$rsi": {"input": "$close", "period": 6}},
                "macd": {"$macd": {"input": "$close", "fastPeriod": 3, "slowPeriod": 6, "signalPeriod": 4}},
                "boll": {"$bollinger": {"input": "$close", "period": 5, "multiplier": 2}},
                "atr": {"$atr": {"high": "$high", "low": "$low", "close": "$close", "period": 5}},
                "dd": {"$drawdown": {"input": "$close"}},
                "maxdd": {"$maxDrawdown": {"input": "$close"}},
                "sharpe": {"$sharpe": {"input": "$ret", "period": 6}},
                "sortino": {"$sortino": {"input": "$ret", "period": 6}},
                "returns": {"$returns": "$close"},
                "logReturns": {"$logReturns": "$close"},
                "expma": {"$expMovingAvg": {"input": "$close", "N": 4}},
                "derivative": {"$derivative": {"input": "$close"}},
                "integral": {"$integral": {"input": "$close"}},
                "previous": {"$shift": {"output": "$close", "by": -1, "default": 0}}
            }
        }
    })]
}

fn financial_corpus() -> (
    tempfile::TempDir,
    ShardedCollection,
    tempfile::TempDir,
    nonodb_core::Store,
) {
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(5)).unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let store = Store::open(global_root.path()).unwrap();
    (root, docs, global_root, store)
}

fn fill(docs: &ShardedCollection, local: &nonodb_core::Collection<'_>, count: usize) {
    for index in 0..count {
        let doc = market_doc(index);
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
}

#[test]
fn sharded_financial_window_series_matches_single_store() {
    let _env = env_lock();
    let (_root, docs, _global_root, store) = financial_corpus();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    fill(&docs, &local, 900);

    let pipeline = financial_pipeline();
    reset_counters();
    let sharded = docs.aggregate(&pipeline).unwrap();
    let materialized = SHARDED_AGG_MATERIALIZED_DOCS.load(Ordering::SeqCst);
    let fallbacks = SHARDED_AGG_GLOBAL_FALLBACKS.load(Ordering::SeqCst);
    let reference = local.aggregate(&pipeline).unwrap();

    assert_eq!(sharded.len(), reference.len());
    assert_eq!(
        sharded, reference,
        "financial window series must match one-by-one"
    );
    assert_eq!(
        materialized, 0,
        "financial windows must stay on the bounded stream plan"
    );
    assert_eq!(
        fallbacks, 0,
        "financial windows must not use the global fallback"
    );

    // A filtered pipeline takes the same streaming path with a shard cursor
    // predicate and must still produce the identical series.
    let filtered = vec![
        json!({"$match": {"seq": {"$gte": 100}}}),
        pipeline[0].clone(),
    ];
    assert_eq!(
        docs.aggregate(&filtered).unwrap(),
        local.aggregate(&filtered).unwrap()
    );
}

#[test]
fn sharded_financial_series_crosses_the_shard_boundary_in_one_partition() {
    let _env = env_lock();
    let (_root, docs, _global_root, store) = financial_corpus();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    fill(&docs, &local, 450);
    // No `partitionBy`: one partition spans every shard. A per-shard partial
    // window would reset the state at the shard boundary and disagree here.
    let pipeline = vec![json!({
        "$setWindowFields": {
            "sortBy": {"seq": 1},
            "output": {
                "ema": {"$ema": {"input": "$close", "period": 5}},
                "rsi": {"$rsi": {"input": "$close", "period": 6}},
                "macd": {"$macd": {"input": "$close"}},
                "dd": {"$drawdown": {"input": "$close"}},
                "returns": {"$returns": "$close"}
            }
        }
    })];
    reset_counters();
    let sharded = docs.aggregate(&pipeline).unwrap();
    let reference = local.aggregate(&pipeline).unwrap();
    assert_eq!(sharded, reference);
    assert_eq!(SHARDED_AGG_MATERIALIZED_DOCS.load(Ordering::SeqCst), 0);
}

#[test]
fn sharded_group_accumulators_match_single_store() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(7)).unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let store = Store::open(global_root.path()).unwrap();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    for index in 0..500 {
        let value = match index % 11 {
            0 => Value::Null,
            1 => json!("not-a-number"),
            _ => json!(((index * 37) % 101) as f64 / 3.0),
        };
        let group = ["a", "b", "c"][index % 3];
        let doc = json!({
            "_id": format!("acc-{index:05}"),
            "g": group,
            "v": value,
            "tag": format!("tag-{}", index % 5),
        });
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
    // `NONODB_AGGREGATE_ALLOW_SCAN` lets the test exercise the real partial
    // merge instead of waiting for a columnar sidecar build.
    std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
    let pipeline = vec![
        json!({"$group": {
            "_id": "$g",
            "sum": {"$sum": "$v"},
            "avg": {"$avg": "$v"},
            "min": {"$min": "$v"},
            "max": {"$max": "$v"},
            "count": {"$count": {}},
            "sd_pop": {"$stdDevPop": "$v"},
            "sd_samp": {"$stdDevSamp": "$v"},
            "p50": {"$percentile": {"input": "$v", "p": [0.5]}},
            "p95": {"$percentile": {"input": "$v", "p": [0.95]}},
            "median": {"$median": "$v"},
            "first": {"$first": "$v"},
            "last": {"$last": "$v"}
        }}),
        json!({"$sort": {"_id": 1}}),
    ];
    let sharded = docs.aggregate(&pipeline).unwrap();
    let reference = local.aggregate(&pipeline).unwrap();
    // `avg`/std dev are floats: compare numerically at 1e-9 relative error
    // instead of demanding bit equality of two different summation orders.
    assert_eq!(sharded.len(), reference.len());
    for (actual, expected) in sharded.iter().zip(&reference) {
        assert_eq!(actual["_id"], expected["_id"]);
        for field in [
            "sum", "min", "max", "count", "p50", "p95", "median", "first", "last",
        ] {
            assert_eq!(actual[field], expected[field], "field {field}");
        }
        for field in ["avg", "sd_pop", "sd_samp"] {
            let left = actual[field].as_f64().unwrap_or(0.0);
            let right = expected[field].as_f64().unwrap_or(0.0);
            let tolerance = 1e-9 * right.abs().max(1.0);
            assert!(
                (left - right).abs() <= tolerance,
                "field {field}: {left} vs {right}"
            );
        }
    }
    std::env::remove_var("NONODB_AGGREGATE_ALLOW_SCAN");
}

#[test]
fn sharded_push_and_add_to_set_merge_across_shards() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(6)).unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let store = Store::open(global_root.path()).unwrap();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    for index in 0..360 {
        let group = ["a", "b"][index % 2];
        let doc = json!({
            "_id": format!("set-{index:05}"),
            "g": group,
            "v": (index % 17) as i64,
            "tag": format!("tag-{}", index % 4),
        });
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
    std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
    let push = vec![
        json!({"$group": {
            "_id": "$g",
            "values": {"$push": "$v"},
            "tags": {"$addToSet": "$tag"},
            "unordered": {"$addToSetUnordered": "$tag"}
        }}),
        json!({"$sort": {"_id": 1}}),
    ];
    let sharded = docs.aggregate(&push).unwrap();
    let reference = local.aggregate(&push).unwrap();
    std::env::remove_var("NONODB_AGGREGATE_ALLOW_SCAN");

    assert_eq!(sharded.len(), reference.len());
    for (actual, expected) in sharded.iter().zip(&reference) {
        assert_eq!(actual["_id"], expected["_id"]);
        // `$push` keeps the single-store `_id` scan order exactly.
        assert_eq!(actual["values"], expected["values"], "$push order");
        // `$addToSet` keeps set semantics and its discovery order (also `_id`
        // order), so it must be byte-identical, not merely the same set.
        assert_eq!(actual["tags"], expected["tags"], "$addToSet values");
        let tags = actual["tags"].as_array().unwrap();
        let unique: HashSet<_> = tags.iter().map(|value| value.to_string()).collect();
        assert_eq!(unique.len(), tags.len(), "$addToSet must not duplicate");
        // `$addToSetUnordered` is genuinely order free: same set, no dupes.
        let unordered = actual["unordered"].as_array().unwrap();
        let unordered_set: HashSet<_> = unordered.iter().map(|value| value.to_string()).collect();
        assert_eq!(unordered_set, unique, "$addToSetUnordered set");
        assert_eq!(unordered.len(), unordered_set.len());
    }
}

#[test]
fn sharded_sample_is_one_uniform_global_sample() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(10)).unwrap();
    let shards = docs.shard_count();
    assert_eq!(shards, 10);
    for index in 0..20_000 {
        docs.insert_one(json!({
            "_id": format!("sample-{index:06}"),
            "shard_hint": index,
        }))
        .unwrap();
    }
    let size = 2_000usize;
    let counts = |seed: &str| -> std::collections::BTreeMap<usize, usize> {
        std::env::set_var("NONODB_SAMPLE_SEED", seed);
        let rows = docs
            .aggregate(&[json!({"$sample": {"size": size}})])
            .unwrap();
        assert_eq!(rows.len(), size, "sample size {seed}");
        let ids: HashSet<String> = rows
            .iter()
            .map(|row| row["_id"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(ids.len(), size, "no duplicate document in the sample");
        let mut per_shard = BTreeMap::new();
        for id in &ids {
            *per_shard.entry(docs.shard_for(id)).or_insert(0) += 1;
        }
        per_shard
    };
    let first = counts("101");
    let second = counts("202");

    // The sample is not a fixed per-shard slice: every shard contributes a
    // proportional share, and a different seed selects a different subset.
    assert_eq!(first.len(), shards, "every shard contributes to the sample");
    assert_ne!(first, second, "a new seed must draw a different sample");
    let expected = size as f64 / shards as f64;
    for (shard, count) in &first {
        let ratio = *count as f64 / expected;
        assert!(
            (0.85..=1.15).contains(&ratio),
            "shard {shard} share {count} is not uniform (expected ~{expected})"
        );
    }
    std::env::remove_var("NONODB_SAMPLE_SEED");
}

#[test]
fn sharded_whole_document_accumulators_are_not_truncated() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(4)).unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let store = Store::open(global_root.path()).unwrap();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    for index in 0..240 {
        let group = ["a", "b"][index % 2];
        let doc = json!({
            "_id": format!("root-{index:05}"),
            "g": group,
            "v": (index % 13) as i64,
            "payload": {"nested": [index, index + 1], "text": format!("row-{index}")},
        });
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
    std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
    let pipeline = vec![
        json!({"$match": {"v": {"$gte": 0}}}),
        json!({"$group": {
            "_id": "$g",
            "pushed": {"$push": "$$ROOT"},
            "first": {"$first": "$$CURRENT"},
            "last": {"$last": "$$ROOT"},
            "unique": {"$addToSet": "$$ROOT"}
        }}),
        json!({"$sort": {"_id": 1}}),
    ];
    let sharded = docs.aggregate(&pipeline).unwrap();
    let reference = local.aggregate(&pipeline).unwrap();
    std::env::remove_var("NONODB_AGGREGATE_ALLOW_SCAN");
    assert_eq!(sharded, reference);
    // Every pushed element is the complete document, not an `_id` stub.
    let first = sharded[0]["pushed"].as_array().unwrap();
    assert_eq!(first.len(), 120);
    assert!(first[0].get("payload").is_some(), "{:?}", first[0]);
}

#[test]
fn sharded_market_session_streams_and_matches_single_store() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(5)).unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let store = Store::open(global_root.path()).unwrap();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    let base = 1_700_000_000_000i64;
    for index in 0..600 {
        let doc = json!({
            "_id": format!("session-{index:05}"),
            "g": format!("g{}", index % 3),
            "ts": {"$date": {"$numberLong": (base + (index as i64 % 90) * 60_000).to_string()}},
        });
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
    let session = json!({"$marketSession": {
        "field": "ts",
        "timezone": "America/New_York",
        "bucket": "bucket",
        "sessions": [{"name": "NY", "start": "09:30", "end": "16:00", "days": [1,2,3,4,5]}]
    }});
    reset_counters();
    let pipeline = vec![session.clone()];
    assert_eq!(
        docs.aggregate(&pipeline).unwrap(),
        local.aggregate(&pipeline).unwrap()
    );
    assert_eq!(
        SHARDED_AGG_MATERIALIZED_DOCS.load(Ordering::SeqCst),
        0,
        "$marketSession must stream in input order"
    );
    assert_eq!(SHARDED_AGG_GLOBAL_FALLBACKS.load(Ordering::SeqCst), 0);

    // It is also a valid prefix stage in front of `$group`.
    let grouped = vec![
        session,
        json!({"$group": {"_id": {"session": "$session", "g": "$g"}, "n": {"$sum": 1}}}),
        json!({"$sort": {"_id.session": 1, "_id.g": 1}}),
    ];
    assert_eq!(
        docs.aggregate(&grouped).unwrap(),
        local.aggregate(&grouped).unwrap()
    );
}

#[test]
fn sharded_time_bucket_gapfill_matches_single_store() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(5)).unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let store = Store::open(global_root.path()).unwrap();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    let base = 1_700_000_000_000i64;
    for index in 0..120 {
        // Deliberately sparse minutes so gapfill has to invent buckets.
        let doc = json!({
            "_id": format!("gap-{index:05}"),
            "g": format!("g{}", index % 2),
            "ts": {"$date": {"$numberLong": (base + (index as i64 * 3 % 40) * 60_000).to_string()}},
            "v": (index % 7) as f64,
        });
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
    let pipeline = vec![json!({"$timeBucketGapfill": {
        "field": "ts",
        "unit": "minute",
        "bounds": [
            {"$date": {"$numberLong": base.to_string()}},
            {"$date": {"$numberLong": (base + 10 * 60_000).to_string()}}
        ],
        "output": {"v": {"method": "linear"}}
    }})];
    // `$timeBucketGapfill` still needs the whole global time axis, so it runs
    // on the instrumented `aggregate_global` fallback; parity is the contract.
    let sharded = docs.aggregate(&pipeline).unwrap();
    let reference = local.aggregate(&pipeline).unwrap();
    assert_eq!(sharded, reference);
    assert!(!sharded.is_empty());
}
