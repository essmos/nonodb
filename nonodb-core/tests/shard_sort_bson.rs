//! T4: BSON type ordering and cross-shard sort parity.
//!
//! A 10-shard collection must return the *same rows in the same order* as a
//! single store for every sort shape that touches mixed BSON types: numbers,
//! strings, objects, arrays, binary, ObjectId, bool, dates, Timestamps,
//! regexes, `null`, a missing field, MinKey and MaxKey. The `_id` tie-break
//! must stay deterministic, and a per-shard index order must not leak into the
//! merged result.

use std::sync::{Mutex, MutexGuard};

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, FindQuery, Store};
use serde_json::{json, Value};

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn lock() -> MutexGuard<'static, ()> {
    ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner())
}

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 64 * 1024 * 1024,
        ..Default::default()
    }
}

struct Pair {
    _root: tempfile::TempDir,
    _local_root: tempfile::TempDir,
    sharded: ShardedCollection,
    local: nonodb_core::Collection<'static>,
}

fn pair(shards: usize, with_index: bool) -> Pair {
    let root = tempfile::tempdir().unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let sharded = ShardedCollection::create(root.path(), "docs", options(shards)).unwrap();
    let store: &'static Store = Box::leak(Box::new(Store::open(local_root.path()).unwrap()));
    let local = store
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    if with_index {
        let spec = nonodb_core::IndexSpec {
            fields: vec!["v".into()],
            name: "v_1".into(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        };
        sharded.create_index(&spec).unwrap();
        local.create_indexes(&[spec]).unwrap();
    }
    Pair {
        _root: root,
        _local_root: local_root,
        sharded,
        local,
    }
}

/// One representative (plus a few siblings) of every BSON type, written with
/// the same `_id` into both stores. `n` is the secondary sort field used to
/// prove that ordering never falls through to `_id` when the primary keys tie.
fn corpus() -> Vec<Value> {
    let mut rows = Vec::new();
    let mut push = |suffix: &str, v: Option<Value>, n: i64| {
        let mut doc = json!({"_id": format!("id-{suffix}"), "n": n});
        if let Some(v) = v {
            doc.as_object_mut().unwrap().insert("v".into(), v);
        }
        rows.push(doc);
    };

    // MinKey / null / missing / numbers (with NaN and both infinities).
    let missing_doc = json!({"_id": "id-missing", "n": 2});
    push("minkey", Some(json!({"$minKey": 1})), 0);
    push("null", Some(Value::Null), 1);
    push("nan", Some(json!({"$numberDouble": "NaN"})), 3);
    push("neg-inf", Some(json!({"$numberDouble": "-Infinity"})), 4);
    push("neg-2", Some(json!(-2)), 5);
    push("zero", Some(json!(0)), 6);
    push("double", Some(json!({"$numberDouble": "0.5"})), 7);
    push("one", Some(json!(1)), 8);
    push("int32", Some(json!({"$numberInt": "7"})), 9);
    push(
        "int64",
        Some(json!({"$numberLong": "9007199254740993"})),
        10,
    );
    push("decimal", Some(json!({"$numberDecimal": "1.00"})), 11);
    push("inf", Some(json!({"$numberDouble": "Infinity"})), 12);
    // Strings (BSON order after numbers).
    push("str-a", Some(json!("alpha")), 13);
    push("str-b", Some(json!("beta")), 14);
    push("str-empty", Some(json!("")), 15);
    // Objects and arrays (sorted by their smallest / largest element).
    push("obj", Some(json!({"k": 1})), 16);
    push("arr-empty", Some(json!([])), 17);
    push("arr-num", Some(json!([3, -1, 2])), 18);
    push("arr-str", Some(json!(["b", "a"])), 19);
    // Binary / ObjectId / bool / date / timestamp / regex.
    push(
        "binary",
        Some(json!({"$binary": {"base64": "AQID", "subType": "00"}})),
        20,
    );
    push(
        "binary-subtype",
        Some(json!({"$binary": {"base64": "AQID", "subType": "80"}})),
        21,
    );
    push("oid", Some(json!({"$oid": "000000000000000000000001"})), 22);
    push("bool-false", Some(json!(false)), 23);
    push("bool-true", Some(json!(true)), 24);
    push(
        "date",
        Some(json!({"$date": {"$numberLong": "1700000000000"}})),
        25,
    );
    push(
        "date-early",
        Some(json!({"$date": {"$numberLong": "0"}})),
        26,
    );
    push(
        "timestamp",
        Some(json!({"$timestamp": {"t": 1700000000, "i": 7}})),
        27,
    );
    push(
        "regex",
        Some(json!({"$regularExpression": {"pattern": "^ada$", "options": "i"}})),
        28,
    );
    push("maxkey", Some(json!({"$maxKey": 1})), 29);
    // Duplicate primary values to force the `_id` tie-break.
    for suffix in 0..3 {
        push(&format!("tie-{suffix}"), Some(json!(1)), 30 + suffix);
    }
    rows.push(missing_doc);
    rows
}

fn load(pair: &Pair) {
    for row in corpus() {
        pair.sharded.insert_one(row.clone()).unwrap();
        pair.local.insert_one(row).unwrap();
    }
}

fn sharded_find(pair: &Pair, query: FindQuery) -> Vec<Value> {
    pair.sharded.find(&query).unwrap()
}

fn local_find(pair: &Pair, query: FindQuery) -> Vec<Value> {
    pair.local.find(&query).unwrap()
}

fn assert_same(pair: &Pair, query: FindQuery, label: &str) {
    let sharded = sharded_find(pair, query.clone());
    let local = local_find(pair, query);
    assert_eq!(sharded, local, "row-for-row sort parity: {label}");
}

fn sorted(v: &str, direction: i32) -> FindQuery {
    FindQuery {
        sort: vec![(v.into(), direction)],
        ..Default::default()
    }
}

#[test]
fn mixed_bson_sort_matches_single_store_on_ten_shards() {
    let _env = lock();
    let pair = pair(10, false);
    load(&pair);
    for direction in [1, -1] {
        assert_same(&pair, sorted("v", direction), &format!("v:{direction}"));
        assert_same(
            &pair,
            FindQuery {
                sort: vec![("v".into(), direction), ("n".into(), 1)],
                ..Default::default()
            },
            &format!("v:{direction},n:1"),
        );
        assert_same(
            &pair,
            FindQuery {
                sort: vec![("v".into(), direction)],
                limit: Some(7),
                skip: 3,
                ..Default::default()
            },
            &format!("v:{direction} skip=3 limit=7"),
        );
        assert_same(
            &pair,
            FindQuery {
                sort: vec![("v".into(), direction)],
                limit: Some(5),
                ..Default::default()
            },
            &format!("v:{direction} limit=5"),
        );
    }
    assert_same(&pair, sorted("_id", 1), "_id:1");
    assert_same(&pair, sorted("_id", -1), "_id:-1");
}

#[test]
fn mixed_bson_sort_matches_single_store_with_a_secondary_index() {
    let _env = lock();
    let pair = pair(10, true);
    load(&pair);
    for direction in [1, -1] {
        assert_same(
            &pair,
            sorted("v", direction),
            &format!("indexed v:{direction}"),
        );
        assert_same(
            &pair,
            FindQuery {
                sort: vec![("v".into(), direction)],
                limit: Some(6),
                skip: 2,
                ..Default::default()
            },
            &format!("indexed v:{direction} skip=2 limit=6"),
        );
    }
}

#[test]
fn mixed_bson_sort_matches_single_store_under_aggregate_sort() {
    let _env = lock();
    let pair = pair(10, false);
    load(&pair);
    for direction in [1, -1] {
        for pipeline in [
            vec![json!({"$sort": {"v": direction}})],
            vec![json!({"$sort": {"v": direction, "_id": 1}})],
            vec![json!({"$sort": {"v": direction}}), json!({"$limit": 8})],
            vec![
                json!({"$sort": {"v": direction}}),
                json!({"$skip": 4}),
                json!({"$limit": 6}),
            ],
        ] {
            let sharded = pair.sharded.aggregate(&pipeline).unwrap();
            let local = pair.local.aggregate(&pipeline).unwrap();
            assert_eq!(sharded, local, "aggregate parity: {pipeline:?}");
        }
    }
}

#[test]
fn type_filtered_sort_matches_single_store() {
    let _env = lock();
    let pair = pair(10, false);
    load(&pair);
    let filters = [
        json!({"v": {"$type": "number"}}),
        json!({"v": {"$type": "string"}}),
        json!({"v": {"$type": ["minKey", "maxKey"]}}),
        json!({"v": {"$exists": false}}),
        json!({"v": null}),
        json!({"v": {"$gt": {"$minKey": 1}}}),
        json!({"v": {"$lt": {"$maxKey": 1}}}),
    ];
    for filter in filters {
        for direction in [1, -1] {
            assert_same(
                &pair,
                FindQuery {
                    filter: filter.clone(),
                    sort: vec![("v".into(), direction)],
                    ..Default::default()
                },
                &format!("filter {filter} sort v:{direction}"),
            );
        }
    }
}

/// Deterministic pseudo-random corpus: 1 200 documents drawn from a pool that
/// covers every BSON type, including the non-transitive-looking pairs
/// (`null`/missing, empty array, MinKey/MaxKey). A comparator that is not a
/// total order scrambles this corpus differently in one store and in a ten-way
/// merge, so row-for-row equality is a strong transitivity check.
#[test]
fn random_mixed_corpus_sorts_identically_on_ten_shards() {
    let _env = lock();
    let pair = pair(10, false);
    let pool = [
        json!({"$minKey": 1}),
        Value::Null,
        json!({"$numberDouble": "NaN"}),
        json!({"$numberDouble": "-Infinity"}),
        json!({"$numberDouble": "Infinity"}),
        json!({"$numberLong": "9007199254740993"}),
        json!({"$numberDecimal": "1.00"}),
        json!(-7),
        json!(0),
        json!(3.5),
        json!([2, 1]),
        json!([["nested"], -3]),
        json!([]),
        json!("alpha"),
        json!("beta"),
        json!(""),
        json!({"a": 1, "b": 2}),
        json!({"$binary": {"base64": "AQID", "subType": "80"}}),
        json!({"$oid": "0000000000000000000000ff"}),
        json!(true),
        json!(false),
        json!({"$date": {"$numberLong": "1700000000123"}}),
        json!({"$timestamp": {"t": 9, "i": 1}}),
        json!({"$regularExpression": {"pattern": "a", "options": ""}}),
        json!({"$maxKey": 1}),
    ];
    let mut state: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) as usize
    };
    for index in 0..1200 {
        let mut doc = json!({"_id": format!("r{index:04}"), "n": index % 97});
        if next() % 17 != 0 {
            doc.as_object_mut()
                .unwrap()
                .insert("v".into(), pool[next() % pool.len()].clone());
        }
        pair.sharded.insert_one(doc.clone()).unwrap();
        pair.local.insert_one(doc).unwrap();
    }
    for direction in [1, -1] {
        for (skip, limit) in [(0usize, None), (5, Some(25)), (0, Some(1))] {
            let query = FindQuery {
                sort: vec![("v".into(), direction), ("n".into(), 1)],
                skip,
                limit,
                ..Default::default()
            };
            assert_eq!(
                pair.sharded.find(&query).unwrap(),
                pair.local.find(&query).unwrap(),
                "random corpus v:{direction} skip={skip} limit={limit:?}"
            );
        }
        let pipeline = [
            json!({"$sort": {"v": direction, "n": 1}}),
            json!({"$limit": 20}),
        ];
        assert_eq!(
            pair.sharded.aggregate(&pipeline).unwrap(),
            pair.local.aggregate(&pipeline).unwrap(),
            "random corpus aggregate v:{direction}"
        );
    }
}
