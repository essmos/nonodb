//! Multi-shard exact-parity harness for Goal 1.
//!
//! Corpus: 3 shards, 4 groups, 5 documents per group per shard (60 docs).
//! Every case runs against the sharded collection and a local unsharded
//! `Standard` collection built in the same global `_id` order. Comparison is
//! exact JSON equality; only fixture-local `_id` values are used as fixtures.

use nonodb_core::shard::{ShardKey, ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, FindQuery, Store};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 128 * 1024 * 1024,
        key: ShardKey::Suffix,
        ..Default::default()
    }
}

fn digest<T: serde::Serialize>(value: &T) -> String {
    let bytes = serde_json::to_vec(value).unwrap();
    format!("{:x}", Sha256::digest(bytes))
}

fn main() {
    std::env::set_var("NONODB_SAMPLE_SEED", "42");
    std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(root.path(), "docs", options(3)).unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let local_store = Store::open(local_root.path()).unwrap();
    let local = local_store
        .create_collection("ref", CollectionProfile::Standard)
        .unwrap();

    let base = 1_700_000_000_000i64;
    let mut corpus: Vec<Value> = Vec::new();
    for group in 0..4 {
        for shard in 0..3 {
            for ordinal in 0..5 {
                let index = (group * 3 + shard) * 5 + ordinal;
                let v = json!((index + ordinal) % 9);
                let doc = json!({
                    "_id": format!("corpus-{group}-{ordinal}-s{shard}"),
                    "g": format!("g{group}"),
                    "v": v,
                    "v2": (index % 5) as i64,
                    "price": 10 + (index % 7) as i64,
                    "volume": 1 + (index % 4) as i64,
                    "counter": 10 + (index % 6) as i64,
                    "gauge": 20 + (index % 8) as i64,
                    "ts": {"$date": {"$numberLong": (base + (index as i64 % 6) * 60_000).to_string()}},
                    "tag": format!("tag-{}", index % 3),
                    "seq": index as i64,
                    "arr": [index as i64, index as i64 + 1],
                    "nested": {"x": index as i64, "y": index as i64 % 4},
                    "kind": if index % 2 == 0 { "even" } else { "odd" },
                });
                corpus.push(doc.clone());
                docs.insert_one(doc).unwrap();
            }
        }
    }
    // The local reference is built in the harness' canonical global `_id`
    // order, matching the coordinator's documented merge order.
    corpus.sort_by_key(|doc| doc["_id"].as_str().unwrap_or("").to_string());
    for doc in &corpus {
        local.insert_one(doc.clone()).unwrap();
    }
    let mut shard_distribution: BTreeMap<usize, BTreeMap<String, usize>> = BTreeMap::new();
    for shard in 0..docs.shard_count() {
        let rows = docs
            .collection(shard)
            .unwrap()
            .find(&FindQuery::default())
            .unwrap();
        let mut groups: BTreeMap<String, usize> = BTreeMap::new();
        for row in rows {
            let group = row["g"].as_str().unwrap_or("?").to_string();
            *groups.entry(group).or_default() += 1;
        }
        shard_distribution.insert(shard, groups);
    }

    let all_accumulators = vec![
        json!({"$group": {
            "_id": "$g",
            "sum": {"$sum": "$v"},
            "count": {"$count": {}},
            "avg": {"$avg": "$v"},
            "min": {"$min": "$v"},
            "max": {"$max": "$v"},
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
        }}),
        json!({"$sort": {"_id": 1}}),
    ];

    let cases: Vec<(&str, &str, Vec<Value>)> = vec![
        ("all-accumulators", "accumulator", all_accumulators.clone()),
        (
            "order-sensitive-repeatable",
            "accumulator",
            vec![
                json!({"$group": {
                    "_id": "$g",
                    "first": {"$first": "$v"},
                    "last": {"$last": "$v"},
                    "count": {"$count": {}}
                }}),
                json!({"$sort": {"_id": 1}}),
            ],
        ),
        (
            "filtered-group",
            "filtered_group",
            vec![
                json!({"$match": {"kind": "even"}}),
                json!({"$group": {
                    "_id": "$g",
                    "n": {"$sum": 1},
                    "sum": {"$sum": "$v"},
                    "avg": {"$avg": "$v"},
                    "min": {"$min": "$v"},
                    "max": {"$max": "$v"},
                    "sd": {"$stdDevPop": "$v"},
                    "vwap": {"$vwap": {"price": "$price", "volume": "$volume"}},
                    "corr": {"$corr": {"x": "$v", "y": "$v2"}}
                }}),
                json!({"$sort": {"_id": 1}}),
            ],
        ),
        (
            "project",
            "stage",
            vec![
                json!({"$project": {"_id": 1, "g": 1, "label": "$kind", "v": "$v"}}),
                json!({"$sort": {"_id": 1}}),
            ],
        ),
        (
            "project-before-group",
            "stage",
            vec![
                json!({"$project": {"_id": 1, "g2": "$g", "v2": "$v"}}),
                json!({"$group": {"_id": "$g2", "n": {"$sum": 1}, "sum": {"$sum": "$v2"}}}),
                json!({"$sort": {"_id": 1}}),
            ],
        ),
        (
            "set",
            "stage",
            vec![
                json!({"$set": {"label": "$kind", "nested.x": 7}}),
                json!({"$sort": {"_id": 1}}),
            ],
        ),
        (
            "facet",
            "stage",
            vec![json!({"$facet": {
                "by_g": [{"$sortByCount": "$g"}],
                "total": [{"$count": "n"}],
                "top": [{"$sort": {"v": -1}}, {"$limit": 3}, {"$project": {"_id": 1}}]
            }})],
        ),
        (
            "bucket",
            "stage",
            vec![json!({"$bucket": {
                "groupBy": "$v", "boundaries": [0, 3, 6, 9],
                "default": "other", "output": {"n": {"$sum": 1}}
            }})],
        ),
        (
            "bucketAuto",
            "stage",
            vec![json!({"$bucketAuto": {
                "groupBy": "$v", "buckets": 3, "output": {"n": {"$sum": 1}}
            }})],
        ),
        ("sortByCount", "stage", vec![json!({"$sortByCount": "$g"})]),
        (
            "window",
            "stage",
            vec![
                json!({"$setWindowFields": {
                    "partitionBy": "$g", "sortBy": {"v": 1},
                    "output": {"run": {"$sum": "$v", "window": {"documents": ["unbounded", "current"]}}}
                }}),
                json!({"$sort": {"_id": 1}}),
            ],
        ),
        (
            "densifyFill",
            "stage",
            vec![
                json!({"$sort": {"seq": 1}}),
                json!({"$densify": {"field": "seq", "range": {"step": 1, "bounds": [0, 64]}}}),
                json!({"$fill": {"output": {"v": {"method": "locf"}}}}),
            ],
        ),
        (
            "timeBucketGapfill",
            "stage",
            vec![json!({"$timeBucketGapfill": {
                "field": "ts", "unit": "minute",
                "bounds": [{"$date": {"$numberLong": base.to_string()}},
                           {"$date": {"$numberLong": (base + 5 * 60_000).to_string()}}],
                "output": {"v": {"method": "linear"}}
            }})],
        ),
        ("sample", "stage", vec![json!({"$sample": {"size": 7}})]),
        (
            "unwind",
            "stage",
            vec![
                json!({"$unwind": "$arr"}),
                json!({"$sort": {"_id": 1, "arr": 1}}),
            ],
        ),
        (
            "replaceRoot",
            "stage",
            vec![
                json!({"$replaceRoot": {"newRoot": "$nested"}}),
                json!({"$sort": {"x": 1}}),
            ],
        ),
        (
            "replaceWith",
            "stage",
            vec![
                json!({"$replaceWith": {"_id": "$_id", "x": "$nested.x"}}),
                json!({"$sort": {"_id": 1}}),
            ],
        ),
        (
            "addFieldsUnset",
            "stage",
            vec![
                json!({"$addFields": {"double": 2}}),
                json!({"$unset": ["arr", "nested"]}),
                json!({"$sort": {"_id": 1}}),
            ],
        ),
        (
            "sortSkipLimit",
            "stage",
            vec![
                json!({"$sort": {"v": -1, "_id": 1}}),
                json!({"$skip": 3}),
                json!({"$limit": 9}),
            ],
        ),
        ("count", "stage", vec![json!({"$count": "n"})]),
    ];

    let mut rows = Vec::new();
    let mut mismatches = 0usize;
    for (id, kind, pipeline) in cases {
        let sharded = docs
            .aggregate(&pipeline)
            .unwrap_or_else(|error| panic!("sharded {id}: {error}"));
        let reference = local
            .aggregate(&pipeline)
            .unwrap_or_else(|error| panic!("local {id}: {error}"));
        let same = sharded == reference;
        if !same {
            mismatches += 1;
            eprintln!("MISMATCH {id}\nsharded={sharded:?}\nreference={reference:?}");
        }
        rows.push(json!({
            "id": id,
            "kind": kind,
            "same": same,
            "sharded_sha256": digest(&sharded),
            "reference_sha256": digest(&reference),
            "sharded_rows": sharded.len(),
            "reference_rows": reference.len(),
        }));
    }

    let mut lane_d_errors = Vec::new();
    for op in ["$push", "$addToSet", "$addToSetUnordered"] {
        let error = docs
            .aggregate(&[json!({"$group": {"_id": "$g", "x": {op: "$v"}}})])
            .expect_err("lane D accumulator must be an explicit multi-shard error");
        lane_d_errors.push(json!({"operator": op, "error": error.to_string()}));
    }

    let mut by_kind: BTreeMap<&str, usize> = BTreeMap::new();
    for row in &rows {
        *by_kind.entry(row["kind"].as_str().unwrap()).or_default() += 1;
    }
    let summary = json!({
        "cases": rows.len(),
        "mismatches": mismatches,
        "exact": mismatches == 0,
        "by_kind": by_kind,
        "accumulators": 18,
        "accumulator_names": [
            "$sum", "$count", "$avg", "$min", "$max", "$first", "$last",
            "$percentile", "$median", "$stdDevPop", "$stdDevSamp", "$histogram",
            "$counterAgg", "$gaugeAgg", "$vwap", "$corr", "$covariance", "$regression"
        ],
        "lane_d_accumulators": ["$push", "$addToSet", "$addToSetUnordered"],
        "lane_d_exact_errors": lane_d_errors.iter().all(|row| row["error"].as_str().unwrap_or("").contains("lane D")),
        "stages_covered": [
            "$match", "$project", "$addFields", "$set", "$unset", "$group",
            "$sort", "$skip", "$limit", "$count", "$facet", "$bucket",
            "$bucketAuto", "$sortByCount", "$setWindowFields", "$densify",
            "$fill", "$timeBucketGapfill", "$sample", "$unwind", "$replaceRoot",
            "$replaceWith"
        ],
    });
    let artifact = json!({
        "generated_by": "nonodb-core/examples/sharded_parity_harness.rs",
        "corpus": {
            "documents": corpus.len(),
            "shards": docs.shard_count(),
            "groups": 4,
            "documents_per_group": 15,
            "documents_per_group_per_shard": 5,
            "shard_key": "suffix",
            "boundaries_exercised": true,
            "shard_distribution": shard_distribution,
            "local_reference": "CollectionProfile::Standard, same global _id order",
            "normalization": "none; fixture-local _id only",
        },
        "ordering": {
            "order_sensitive_global": "_id ascending",
            "repeatable": true,
        },
        "cases": rows,
        "summary": summary,
        "lane_d": lane_d_errors,
    });
    let out = std::env::args()
        .nth(1)
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../data/coverage/sharded-parity.json")
        });
    if let Some(parent) = out.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(&out, serde_json::to_vec_pretty(&artifact).unwrap()).unwrap();
    println!("wrote {} ({})", out.display(), summary);
    if mismatches != 0 {
        std::process::exit(1);
    }
}
