//! T40: bounded streaming plans for the blocking sharded aggregation stages.
//!
//! The assertions compare byte-for-byte against the local reference engine and
//! use the normal-build counters in `nonodb_core::shard` to prove that the
//! changed stages never call the full-input `aggregate_global` fallback.

use std::sync::atomic::Ordering;
use std::sync::{Mutex, MutexGuard};

use nonodb_core::shard::{
    ShardOptions, ShardedCollection, SHARDED_AGG_GLOBAL_FALLBACKS, SHARDED_AGG_MATERIALIZED_DOCS,
    SHARDED_AGG_STREAMED_DOCS,
};
use nonodb_core::{CollectionProfile, Error, Store};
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

fn reset_counters() {
    SHARDED_AGG_MATERIALIZED_DOCS.store(0, Ordering::SeqCst);
    SHARDED_AGG_GLOBAL_FALLBACKS.store(0, Ordering::SeqCst);
    SHARDED_AGG_STREAMED_DOCS.store(0, Ordering::SeqCst);
}

fn corpus(index: usize, base: i64) -> Value {
    let group = ["a", "b", "c", "d"][index % 4];
    json!({
        "_id": format!("stream-{index:05}"),
        "g": group,
        "v": (index % 17) as i64,
        "seq": index as i64,
        "ts": {"$date": {"$numberLong": (base + (index % 11) as i64 * 60_000).to_string()}},
        "arr": [index as i64, (index + 1) as i64],
        "nested": {"x": index as i64, "y": (index % 5) as i64},
    })
}

fn write_corpus(docs: &ShardedCollection, local: &nonodb_core::Collection<'_>, count: usize) {
    let base = 1_700_000_000_000i64;
    for index in 0..count {
        let doc = corpus(index, base);
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
}

#[test]
fn sharded_stream_matches_local_for_all_blocking_stages() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let store = Store::open(global_root.path()).unwrap();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    write_corpus(&docs, &local, 2_000);

    std::env::set_var("NONODB_SAMPLE_SEED", "4242");
    let cases: Vec<(&str, Vec<Value>)> = vec![
        (
            "bucket",
            vec![json!({"$bucket": {
                "groupBy": "$v", "boundaries": [0, 4, 8, 12, 17],
                "default": "other", "output": {"n": {"$sum": 1}, "top": {"$max": "$seq"}}
            }})],
        ),
        (
            "bucketAuto",
            vec![json!({"$bucketAuto": {
                "groupBy": "$v", "buckets": 5, "output": {"n": {"$sum": 1}, "first": {"$first": "$seq"}}
            }})],
        ),
        (
            "facet",
            vec![json!({"$facet": {
                "by_g": [{"$sortByCount": "$g"}],
                "total": [{"$count": "n"}],
                "top": [{"$sort": {"v": -1, "_id": 1}}, {"$skip": 3}, {"$limit": 7}],
                "buckets": [{"$bucket": {
                    "groupBy": "$v", "boundaries": [-1, 6, 12, 20],
                    "output": {"n": {"$sum": 1}}
                }}]
            }})],
        ),
        ("sample", vec![json!({"$sample": {"size": 37}})]),
        (
            "window",
            vec![json!({"$setWindowFields": {
                "partitionBy": "$g", "sortBy": {"v": 1, "_id": 1},
                "output": {
                    "run": {"$sum": "$v", "window": {"documents": ["unbounded", "current"]}},
                    "rank": {"$rank": {}},
                    "next": {"$shift": {"output": "$seq", "by": 1, "default": -1}}
                }
            }})],
        ),
        (
            "unwind",
            vec![
                json!({"$unwind": {"path": "$arr", "includeArrayIndex": "i"}}),
                json!({"$group": {"_id": "$i", "n": {"$sum": 1}, "last": {"$last": "$seq"}}}),
            ],
        ),
        ("sortByCount", vec![json!({"$sortByCount": "$g"})]),
        (
            "composite",
            vec![
                json!({"$match": {"seq": {"$gte": 10}}}),
                json!({"$unwind": "$arr"}),
                json!({"$bucket": {
                    "groupBy": "$arr", "boundaries": [0, 500, 1000, 1500, 4000],
                    "output": {"n": {"$sum": 1}}
                }}),
            ],
        ),
        (
            "replaceRootSample",
            vec![
                json!({"$replaceRoot": {"newRoot": "$nested"}}),
                json!({"$sample": {"size": 11}}),
            ],
        ),
    ];

    for (name, pipeline) in cases {
        reset_counters();
        let sharded = docs
            .aggregate(&pipeline)
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let materialized = SHARDED_AGG_MATERIALIZED_DOCS.load(Ordering::SeqCst);
        let fallbacks = SHARDED_AGG_GLOBAL_FALLBACKS.load(Ordering::SeqCst);
        let reference = local
            .aggregate(&pipeline)
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(sharded, reference, "stage case {name}");
        assert_eq!(materialized, 0, "{name} must not materialize full input");
        assert_eq!(fallbacks, 0, "{name} must not use the global fallback");
    }
    std::env::remove_var("NONODB_SAMPLE_SEED");
}

#[test]
fn sharded_stream_does_not_materialize_all_docs() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let store = Store::open(global_root.path()).unwrap();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    write_corpus(&docs, &local, 6_000);
    std::env::set_var("NONODB_SAMPLE_SEED", "777");
    let pipelines: Vec<(&str, Vec<Value>)> = vec![
        (
            "facet",
            vec![json!({"$facet": {
                "buckets": [{"$bucket": {
                    "groupBy": "$v", "boundaries": [-1, 5, 10, 20],
                    "output": {"n": {"$sum": 1}}
                }}],
                "unwound": [
                    {"$unwind": "$arr"},
                    {"$group": {"_id": null, "n": {"$sum": 1}}}
                ],
                "count": [{"$count": "n"}],
                "grouped": [{"$group": {"_id": "$g", "n": {"$sum": 1}}}]
            }})],
        ),
        (
            "bucket",
            vec![json!({"$bucket": {
                "groupBy": "$v", "boundaries": [-1, 5, 10, 20],
                "output": {"n": {"$sum": 1}}
            }})],
        ),
        (
            "unwindGroup",
            vec![
                json!({"$unwind": "$arr"}),
                json!({"$group": {"_id": "$g", "n": {"$sum": 1}, "sum": {"$sum": "$arr"}}}),
            ],
        ),
        (
            "bucketAuto",
            vec![json!({"$bucketAuto": {
                "groupBy": "$v", "buckets": 4, "output": {"n": {"$sum": 1}}
            }})],
        ),
        ("sample", vec![json!({"$sample": {"size": 50}})]),
    ];

    for (name, pipeline) in pipelines {
        reset_counters();
        let sharded = docs.aggregate(&pipeline).unwrap();
        let reference = local.aggregate(&pipeline).unwrap();
        assert_eq!(sharded, reference, "stage case {name}");
        assert_eq!(
            SHARDED_AGG_MATERIALIZED_DOCS.load(Ordering::SeqCst),
            0,
            "{name} materialized input documents"
        );
        assert_eq!(
            SHARDED_AGG_GLOBAL_FALLBACKS.load(Ordering::SeqCst),
            0,
            "{name} used the global fallback"
        );
        assert!(
            SHARDED_AGG_STREAMED_DOCS.load(Ordering::SeqCst) > 0,
            "{name} did not stream any documents"
        );
    }
    std::env::remove_var("NONODB_SAMPLE_SEED");
}

#[test]
fn sharded_stream_keeps_global_id_order_and_determinism() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let store = Store::open(global_root.path()).unwrap();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    // Duplicate sort keys exercise the `_id` tie-break of the k-way merge.
    for index in 0..600usize {
        let group = ["a", "b", "c"][index % 3];
        let doc = json!({
            "_id": format!("tie-{index:05}"),
            "g": group,
            "v": (index % 4) as i64,
            "arr": [index % 7, (index + 1) % 7],
        });
        docs.insert_one(doc.clone()).unwrap();
        local.insert_one(doc).unwrap();
    }
    let pipeline = vec![
        json!({"$sort": {"v": 1, "_id": 1}}),
        json!({"$skip": 10}),
        json!({"$limit": 80}),
    ];
    let first = docs.aggregate(&pipeline).unwrap();
    assert_eq!(first, local.aggregate(&pipeline).unwrap());
    for _ in 0..3 {
        assert_eq!(docs.aggregate(&pipeline).unwrap(), first);
    }

    let facet = vec![json!({"$facet": {
        "u": [
            {"$unwind": "$arr"},
            {"$sort": {"_id": 1, "arr": 1}}
        ]
    }})];
    let facet_first = docs.aggregate(&facet).unwrap();
    assert_eq!(facet_first, local.aggregate(&facet).unwrap());
    assert_eq!(docs.aggregate(&facet).unwrap(), facet_first);

    drop(docs);
    let reopened = ShardedCollection::open(root.path(), "docs").unwrap();
    assert_eq!(reopened.aggregate(&pipeline).unwrap(), first);
    assert_eq!(reopened.aggregate(&facet).unwrap(), facet_first);
}

#[test]
fn sharded_stream_blocking_stages_survive_low_find_budget() {
    let _env = env_lock();
    std::env::set_var("NONODB_FIND_MAX_DOCS", "5");
    let root = tempfile::tempdir().unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let store = Store::open(global_root.path()).unwrap();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    write_corpus(&docs, &local, 1_200);

    let pipelines: Vec<Vec<Value>> = vec![
        vec![json!({"$bucket": {
            "groupBy": "$v", "boundaries": [-1, 8, 20],
            "output": {"n": {"$sum": 1}, "sum": {"$sum": "$seq"}}
        }})],
        vec![json!({"$facet": {
            "n": [{"$count": "n"}],
            "g": [{"$group": {"_id": "$g", "n": {"$sum": 1}}}]
        }})],
        vec![
            json!({"$unwind": "$arr"}),
            json!({"$group": {"_id": null, "n": {"$sum": 1}}}),
        ],
        vec![json!({"$bucketAuto": {
            "groupBy": "$v", "buckets": 3, "output": {"n": {"$sum": 1}}
        }})],
        vec![json!({"$setWindowFields": {
            "partitionBy": "$g", "sortBy": {"v": 1, "_id": 1},
            "output": {"run": {"$sum": "$v", "window": {"documents": ["unbounded", "current"]}}}
        }})],
    ];
    for pipeline in pipelines {
        reset_counters();
        let sharded = docs.aggregate(&pipeline).unwrap();
        let reference = local.aggregate(&pipeline).unwrap();
        assert_eq!(sharded, reference, "pipeline {pipeline:?}");
        assert_eq!(SHARDED_AGG_MATERIALIZED_DOCS.load(Ordering::SeqCst), 0);
        assert_eq!(SHARDED_AGG_GLOBAL_FALLBACKS.load(Ordering::SeqCst), 0);
    }
    std::env::remove_var("NONODB_FIND_MAX_DOCS");
}

#[test]
fn sharded_facet_branches_do_not_double_count_or_truncate() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let store = Store::open(global_root.path()).unwrap();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    write_corpus(&docs, &local, 3_500);

    let pipeline = vec![json!({"$facet": {
        "total": [{"$count": "n"}],
        "matched": [{"$match": {"seq": {"$gte": 100}}}, {"$count": "n"}],
        "sums": [{"$group": {"_id": null, "n": {"$sum": 1}, "v": {"$sum": "$v"}}}],
        "tails": [
            {"$match": {"seq": {"$gte": 2500}}},
            {"$group": {"_id": "$g", "n": {"$sum": 1}}},
            {"$sort": {"_id": 1}}
        ]
    }})];
    let sharded = docs.aggregate(&pipeline).unwrap();
    let reference = local.aggregate(&pipeline).unwrap();
    assert_eq!(sharded, reference);
    assert_eq!(sharded[0]["total"][0]["n"], json!(3_500));
    assert_eq!(sharded[0]["matched"][0]["n"], json!(3_400));
    assert_eq!(SHARDED_AGG_MATERIALIZED_DOCS.load(Ordering::SeqCst), 0);

    // A leading filter field may be dropped by the terminal-facet input
    // projection; it must still select the right rows.
    let filtered_facet = vec![
        json!({"$match": {"seq": {"$gte": 100}}}),
        json!({"$facet": {
            "count": [{"$count": "n"}],
            "g": [{"$group": {"_id": "$g", "n": {"$sum": 1}}}]
        }}),
    ];
    assert_eq!(
        docs.aggregate(&filtered_facet).unwrap(),
        local.aggregate(&filtered_facet).unwrap()
    );
    assert_eq!(SHARDED_AGG_MATERIALIZED_DOCS.load(Ordering::SeqCst), 0);
}

#[test]
fn sharded_sample_is_seeded_and_distinct() {
    let _env = env_lock();
    let root = tempfile::tempdir().unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let store = Store::open(global_root.path()).unwrap();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    write_corpus(&docs, &local, 700);

    std::env::set_var("NONODB_SAMPLE_SEED", "9001");
    let pipeline = vec![
        json!({"$match": {"seq": {"$gte": 0}}}),
        json!({"$sample": {"size": 43}}),
    ];
    let sharded = docs.aggregate(&pipeline).unwrap();
    let reference = local.aggregate(&pipeline).unwrap();
    assert_eq!(sharded, reference);
    assert_eq!(sharded.len(), 43);
    let ids: std::collections::HashSet<_> = sharded.iter().map(|row| &row["_id"]).collect();
    assert_eq!(ids.len(), 43);
    // Repeating the same seeded run is byte-identical.
    assert_eq!(docs.aggregate(&pipeline).unwrap(), sharded);
    std::env::remove_var("NONODB_SAMPLE_SEED");
}

#[test]
fn sharded_bucket_auto_and_window_are_exact_when_spilling() {
    let _env = env_lock();
    // Tiny runs force the external sorter onto its disk-backed merge path.
    std::env::set_var("NONODB_STREAM_SORT_ROWS", "3");
    let root = tempfile::tempdir().unwrap();
    let global_root = tempfile::tempdir().unwrap();
    let store = Store::open(global_root.path()).unwrap();
    let local = store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    write_corpus(&docs, &local, 900);

    let pipelines: Vec<Vec<Value>> = vec![
        vec![json!({"$bucketAuto": {
            "groupBy": "$v", "buckets": 7,
            "output": {"n": {"$sum": 1}, "first": {"$first": "$seq"}, "last": {"$last": "$seq"}}
        }})],
        vec![json!({"$setWindowFields": {
            "partitionBy": "$g", "sortBy": {"v": 1, "_id": 1},
            "output": {
                "run": {"$sum": "$v", "window": {"documents": ["unbounded", "current"]}},
                "next": {"$shift": {"output": "$seq", "by": 1, "default": -1}}
            }
        }})],
        vec![json!({"$facet": {
            "auto": [{"$bucketAuto": {
                "groupBy": "$v", "buckets": 4, "output": {"n": {"$sum": 1}}
            }}],
            "window": [{"$setWindowFields": {
                "partitionBy": "$g", "sortBy": {"v": 1, "_id": 1},
                "output": {"dense": {"$denseRank": {}}}
            }}]
        }})],
    ];
    for pipeline in pipelines {
        reset_counters();
        let sharded = docs.aggregate(&pipeline).unwrap();
        let reference = local.aggregate(&pipeline).unwrap();
        assert_eq!(sharded, reference, "pipeline {pipeline:?}");
        assert_eq!(SHARDED_AGG_MATERIALIZED_DOCS.load(Ordering::SeqCst), 0);
        assert_eq!(SHARDED_AGG_GLOBAL_FALLBACKS.load(Ordering::SeqCst), 0);
    }
    std::env::remove_var("NONODB_STREAM_SORT_ROWS");
}

#[test]
fn sharded_window_over_budget_partition_is_a_typed_resource_error() {
    let _env = env_lock();
    std::env::set_var("NONODB_AGGREGATE_MAX_DOCS", "3");
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    for index in 0..12 {
        docs.insert_one(json!({
            "_id": format!("budget-{index:03}"),
            "g": "same",
            "v": index,
        }))
        .unwrap();
    }
    // One partition holds every document, so the bounded window plan must
    // return a typed resource decision instead of silently scanning it all.
    let error = docs
        .aggregate(&[json!({"$setWindowFields": {
            "sortBy": {"v": 1},
            "output": {"run": {"$sum": "$v", "window": {"documents": ["unbounded", "current"]}}}
        }})])
        .unwrap_err();
    std::env::remove_var("NONODB_AGGREGATE_MAX_DOCS");
    assert!(
        matches!(
            error,
            Error::ResourceExhausted(ref message)
                if message.contains("sharded_setWindowFields_partition")
        ),
        "unexpected error: {error:?}"
    );
}
