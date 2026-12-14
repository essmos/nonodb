use std::sync::{Mutex, MutexGuard};

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, Store};
use serde_json::{json, Value};

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn lock() -> MutexGuard<'static, ()> {
    ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner())
}

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 32 * 1024 * 1024,
        ..Default::default()
    }
}

struct Pair {
    _root: tempfile::TempDir,
    _local_root: tempfile::TempDir,
    sharded: ShardedCollection,
    local: nonodb_core::Collection<'static>,
    local_store: &'static Store,
}

fn pair(shards: usize) -> Pair {
    let root = tempfile::tempdir().unwrap();
    let local_root = tempfile::tempdir().unwrap();
    let sharded = ShardedCollection::create(root.path(), "docs", options(shards)).unwrap();
    let store: &'static Store = Box::leak(Box::new(Store::open(local_root.path()).unwrap()));
    let local = store
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    Pair {
        _root: root,
        _local_root: local_root,
        sharded,
        local,
        local_store: store,
    }
}

fn foreign(pair: &Pair, shards: usize, name: &str) -> ShardedCollection {
    ShardedCollection::create(pair._root.path(), name, options(shards)).unwrap()
}

fn local_foreign(pair: &Pair, name: &str) -> nonodb_core::Collection<'static> {
    pair.local_store
        .create_collection(name, CollectionProfile::Standard)
        .unwrap()
}

fn put(pair: &Pair, row: Value) {
    pair.sharded.insert_one(row.clone()).unwrap();
    pair.local.insert_one(row).unwrap();
}

#[test]
fn lookup_corpus_matches_local_reference() {
    let _env = lock();
    let cases: Vec<(Vec<Value>, Vec<Value>, &str, &str)> = vec![
        (
            vec![
                json!({"_id": "h1", "fk": 1}),
                json!({"_id": "h2", "fk": null}),
                json!({"_id": "h3"}),
                json!({"_id": "h4", "fk": [1, 2]}),
            ],
            vec![
                json!({"_id": "f1", "fk": 1}),
                json!({"_id": "f2", "fk": 1}),
                json!({"_id": "f3", "fk": null}),
                json!({"_id": "f4"}),
                json!({"_id": "f5", "fk": 2}),
            ],
            "fk",
            "fk",
        ),
        (
            vec![json!({"_id": "n1", "nested": {"key": "x"}})],
            vec![json!({"_id": "m1", "nested": {"key": "x"}})],
            "nested.key",
            "nested.key",
        ),
        (vec![json!({"_id": "e1", "fk": 9})], vec![], "fk", "fk"),
    ];
    for (hosts, rows, local_field, foreign_field) in cases {
        let pair = pair(5);
        let foreign = foreign(&pair, 4, "foreign");
        let local_foreign = local_foreign(&pair, "foreign");
        for host in &hosts {
            put(&pair, host.clone());
        }
        for row in &rows {
            foreign.insert_one(row.clone()).unwrap();
            local_foreign.insert_one(row.clone()).unwrap();
        }
        foreign.close();
        let pipeline = [json!({"$lookup": {
            "from": "foreign",
            "localField": local_field,
            "foreignField": foreign_field,
            "as": "matched"
        }})];
        assert_eq!(
            pair.sharded.aggregate(&pipeline).unwrap(),
            pair.local.aggregate(&pipeline).unwrap(),
            "lookup {local_field}/{foreign_field}"
        );
    }
}

#[test]
fn union_corpus_appends_many_collections_and_preserves_duplicates() {
    let _env = lock();
    let pair = pair(4);
    put(&pair, json!({"_id": "a", "v": 1}));
    put(&pair, json!({"_id": "b", "v": 2}));
    let one = foreign(&pair, 3, "one");
    let two = foreign(&pair, 3, "two");
    let local_one = local_foreign(&pair, "one");
    let local_two = local_foreign(&pair, "two");
    for row in [json!({"_id": "a", "v": 10}), json!({"_id": "c", "v": 12})] {
        one.insert_one(row.clone()).unwrap();
        local_one.insert_one(row).unwrap();
    }
    for row in [json!({"_id": "a", "v": 20}), json!({"_id": "d", "v": 21})] {
        two.insert_one(row.clone()).unwrap();
        local_two.insert_one(row).unwrap();
    }
    one.close();
    two.close();
    let pipeline = [
        json!({"$unionWith": "one"}),
        json!({"$unionWith": {"coll": "two"}}),
    ];
    let sharded = pair.sharded.aggregate(&pipeline).unwrap();
    assert_eq!(sharded, pair.local.aggregate(&pipeline).unwrap());
    assert_eq!(sharded.len(), 6);
    assert_eq!(sharded.iter().filter(|row| row["_id"] == "a").count(), 3);
}

#[test]
fn graph_corpus_cycles_depth_restriction_and_deep_chain() {
    let _env = lock();
    let pair = pair(4);
    put(&pair, json!({"_id": "start", "node": "n0"}));
    let edges = foreign(&pair, 3, "edges");
    let local_edges = local_foreign(&pair, "edges");
    let mut expected = Vec::new();
    for index in 0..20 {
        let row = json!({
            "_id": format!("e{index:02}"),
            "from": format!("n{index}"),
            "to": format!("n{}", (index + 1) % 20),
            "kind": if index % 2 == 0 { "even" } else { "odd" },
        });
        expected.push(row.clone());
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
        "maxDepth": 6,
        "depthField": "depth",
        "restrictSearchWithMatch": {"kind": "even"}
    }})];
    let sharded = pair.sharded.aggregate(&pipeline).unwrap();
    assert_eq!(sharded, pair.local.aggregate(&pipeline).unwrap());
    let path = sharded[0]["path"].as_array().unwrap();
    assert_eq!(path.len(), 1);
    assert_eq!(path[0]["_id"], "e00");

    let deep = [json!({"$graphLookup": {
        "from": "edges",
        "startWith": "$node",
        "connectFromField": "to",
        "connectToField": "from",
        "as": "path",
        "maxDepth": 6,
        "depthField": "depth"
    }})];
    let sharded = pair.sharded.aggregate(&deep).unwrap();
    assert_eq!(sharded, pair.local.aggregate(&deep).unwrap());
    let path = sharded[0]["path"].as_array().unwrap();
    assert_eq!(path.len(), 7);
    assert_eq!(path[0]["_id"], "e00");
    assert_eq!(path[6]["_id"], "e06");
    assert_eq!(path[6]["depth"], 6);
    assert_eq!(expected.len(), 20);
}

#[test]
fn sql_types_order_limit_and_declined_forms() {
    let _env = lock();
    let pair = pair(4);
    for (index, name) in ["Ada", "Bob", "Cyd"].iter().enumerate() {
        put(
            &pair,
            json!({"_id": format!("s{index}"), "name": name, "score": index, "nil": null}),
        );
    }
    for sql in [
        "SELECT name, score FROM docs WHERE score >= 1 ORDER BY score DESC LIMIT 1",
        "SELECT name FROM docs WHERE nil IS NULL ORDER BY name OFFSET 1",
        "SELECT COUNT(*) AS n FROM docs",
    ] {
        let prepared = nonodb_core::sql::PreparedSql::parse(sql).unwrap();
        assert_eq!(
            prepared.execute_sharded(&pair.sharded, &[]).unwrap(),
            prepared.execute(&pair.local, &[]).unwrap(),
            "{sql}"
        );
    }
    for sql in [
        "SELECT * FROM docs UNION SELECT * FROM other",
        "WITH x AS (SELECT * FROM docs) SELECT * FROM x",
        "SELECT * FROM docs WHERE _id IN (SELECT _id FROM other)",
    ] {
        assert!(
            nonodb_core::sql::PreparedSql::parse(sql).is_err(),
            "declined SQL accepted: {sql}"
        );
    }
}

#[test]
fn explain_sql_reports_targeted_pushdown_and_scatter_reasons() {
    let _env = lock();
    let pair = pair(4);
    for index in 0..6usize {
        put(
            &pair,
            json!({"_id": format!("s{index}"), "score": index, "g": index % 2}),
        );
    }
    let targeted = nonodb_core::sql::PreparedSql::parse(
        "SELECT * FROM docs WHERE _id = 's3' ORDER BY score LIMIT 1",
    )
    .unwrap()
    .explain_sharded(&pair.sharded, &[])
    .unwrap();
    assert_eq!(targeted["plan"], "targeted", "{targeted}");
    assert_eq!(targeted["targeted_shards"].as_array().unwrap().len(), 1);
    assert_eq!(targeted["shards"], 4);
    assert_eq!(targeted["routing"]["mode"], "shard-key");
    assert!(targeted["routing"]["reason"]
        .as_str()
        .unwrap()
        .contains("pins the shard key"));
    // A routed read does not become a global merge just because it sorts.
    assert_eq!(targeted["merge"], "single-shard");
    assert!(!targeted["pushdown_reason"].as_str().unwrap().is_empty());

    let scatter = nonodb_core::sql::PreparedSql::parse(
        "SELECT * FROM docs WHERE score >= 0 ORDER BY score LIMIT 2",
    )
    .unwrap()
    .explain_sharded(&pair.sharded, &[])
    .unwrap();
    assert_eq!(scatter["plan"], "scatter", "{scatter}");
    assert!(scatter["targeted_shards"].as_array().unwrap().is_empty());
    assert_eq!(scatter["routing"]["mode"], "scatter");
    assert!(scatter["routing"]["reason"]
        .as_str()
        .unwrap()
        .contains("does not pin the shard key"));
    assert_eq!(scatter["merge"], "global-sort-merge");
    assert_eq!(scatter["shards"], 4);

    // The plan describes the same execution shape: ORDER BY ... LIMIT is
    // identical to the single store on both the routed and scattered paths.
    for sql in [
        "SELECT * FROM docs WHERE _id = 's3' ORDER BY score LIMIT 1",
        "SELECT * FROM docs WHERE score >= 0 ORDER BY score LIMIT 2",
    ] {
        let prepared = nonodb_core::sql::PreparedSql::parse(sql).unwrap();
        assert_eq!(
            prepared.execute_sharded(&pair.sharded, &[]).unwrap(),
            prepared.execute(&pair.local, &[]).unwrap(),
            "{sql}"
        );
    }
}

#[test]
fn sql_join_matches_local_reference() {
    let _env = lock();
    let pair = pair(4);
    put(&pair, json!({"_id": "m1", "fk": 1}));
    put(&pair, json!({"_id": "m2", "fk": 2}));
    put(&pair, json!({"_id": "m3", "fk": 9}));
    let sharded_foreign = foreign(&pair, 4, "other");
    let local_other = local_foreign(&pair, "other");
    for row in [
        json!({"_id": "f1", "key": 1, "label": "a"}),
        json!({"_id": "f2", "key": 2, "label": "b"}),
    ] {
        sharded_foreign.insert_one(row.clone()).unwrap();
        local_other.insert_one(row).unwrap();
    }
    sharded_foreign.close();
    for sql in [
        "SELECT d._id AS id, o.label AS label FROM docs AS d JOIN other AS o ON d.fk = o.key ORDER BY id",
        "SELECT d._id AS id, o.label AS label FROM docs AS d LEFT JOIN other AS o ON d.fk = o.key ORDER BY id",
        "SELECT d._id AS id, o.label AS label FROM docs AS d JOIN other AS o ON d.fk = o.key WHERE d._id = 'm2'",
    ] {
        let prepared = nonodb_core::sql::PreparedSql::parse(sql).unwrap();
        assert_eq!(
            prepared.execute_sharded(&pair.sharded, &[]).unwrap(),
            prepared.execute(&pair.local, &[]).unwrap(),
            "{sql}"
        );
    }
}

#[test]
fn explain_changes_with_filter_and_join_and_matches_execution_shape() {
    let _env = lock();
    let pair = pair(6);
    put(&pair, json!({"_id": "target", "fk": 1}));
    put(&pair, json!({"_id": "other", "fk": 2}));
    let foreign = foreign(&pair, 2, "foreign");
    let local_foreign = local_foreign(&pair, "foreign");
    foreign.insert_one(json!({"_id": "f1", "fk": 1})).unwrap();
    local_foreign
        .insert_one(json!({"_id": "f1", "fk": 1}))
        .unwrap();
    foreign.close();
    let lookup = json!({"$lookup": {
        "from": "foreign",
        "localField": "fk",
        "foreignField": "fk",
        "as": "joined"
    }});
    let targeted = pair
        .sharded
        .explain_aggregate(&[json!({"$match": {"_id": "target"}}), lookup.clone()])
        .unwrap();
    let scatter = pair
        .sharded
        .explain_aggregate(&[json!({"$match": {"fk": 1}}), lookup])
        .unwrap();
    assert_eq!(targeted["plan"], "targeted");
    assert_eq!(targeted["targeted_shards"].as_array().unwrap().len(), 1);
    assert_eq!(scatter["plan"], "scatter");
    assert_eq!(scatter["shards"], 6);
    assert_eq!(targeted["join"]["build_side"], "foreign");
    assert_eq!(targeted["merge"], "coordinator-join");
    let rows = pair
        .sharded
        .aggregate(&[json!({"$match": {"_id": "target"}}), json!({
            "$lookup": {"from": "foreign", "localField": "fk", "foreignField": "fk", "as": "joined"}
        })])
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["joined"].as_array().unwrap().len(), 1);
}

struct EnvGuard(&'static str);

impl Drop for EnvGuard {
    fn drop(&mut self) {
        std::env::remove_var(self.0);
    }
}

#[test]
fn lookup_budget_exceeding_is_a_typed_error_not_truncation() {
    let _env = lock();
    std::env::set_var("NONODB_AGGREGATE_MAX_DOCS", "1");
    let _guard = EnvGuard("NONODB_AGGREGATE_MAX_DOCS");
    let pair = pair(3);
    let foreign = foreign(&pair, 2, "foreign");
    let local_foreign = local_foreign(&pair, "foreign");
    for id in ["f1", "f2"] {
        foreign.insert_one(json!({"_id": id, "fk": 1})).unwrap();
        local_foreign
            .insert_one(json!({"_id": id, "fk": 1}))
            .unwrap();
    }
    foreign.close();
    put(&pair, json!({"_id": "h1", "fk": 1}));
    let error = pair
        .sharded
        .aggregate(&[json!({"$lookup": {
            "from": "foreign",
            "localField": "fk",
            "foreignField": "fk",
            "as": "joined"
        }})])
        .unwrap_err();
    assert!(
        format!("{error}").contains("exceeds 1 documents"),
        "{error}"
    );
}

#[test]
fn union_and_graph_budget_exceeding_are_typed_errors() {
    let _env = lock();
    std::env::set_var("NONODB_AGGREGATE_MAX_DOCS", "1");
    let _guard = EnvGuard("NONODB_AGGREGATE_MAX_DOCS");
    let pair = pair(3);
    let union = foreign(&pair, 2, "union");
    for id in ["u1", "u2"] {
        union.insert_one(json!({"_id": id, "v": 1})).unwrap();
    }
    union.close();
    let error = pair
        .sharded
        .aggregate(&[json!({"$unionWith": "union"})])
        .unwrap_err();
    assert!(
        format!("{error}").contains("exceeds 1 documents"),
        "{error}"
    );

    let edges = foreign(&pair, 2, "edges");
    for (id, from, to) in [("e1", 0, 1), ("e2", 1, 2)] {
        edges
            .insert_one(json!({"_id": id, "from": from, "to": to}))
            .unwrap();
    }
    edges.close();
    put(&pair, json!({"_id": "g", "n": 0}));
    let error = pair
        .sharded
        .aggregate(&[json!({"$graphLookup": {
            "from": "edges",
            "startWith": "$n",
            "connectFromField": "to",
            "connectToField": "from",
            "as": "path"
        }})])
        .unwrap_err();
    assert!(
        format!("{error}").contains("exceeds 1 documents"),
        "{error}"
    );
}
