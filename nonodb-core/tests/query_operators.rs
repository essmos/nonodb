//! Unknown filter operators must fail loudly instead of matching nothing.

use nonodb_core::{Error, FindQuery, Store};
use serde_json::json;
use tempfile::TempDir;

fn seeded() -> (TempDir, Store) {
    let dir = TempDir::new().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let c = store.collection("operators").unwrap();
    for n in 0..5 {
        c.insert_one(json!({"_id": format!("d{n}"), "n": n, "tags": ["x"]}))
            .unwrap();
    }
    (dir, store)
}

fn find_error(c: &nonodb_core::Collection<'_>, filter: serde_json::Value) -> String {
    match c.find(&FindQuery {
        filter,
        ..Default::default()
    }) {
        Ok(_) => panic!("filter was accepted"),
        Err(Error::Query(message)) => message,
        Err(error) => panic!("unexpected error: {error}"),
    }
}

#[test]
fn unknown_field_operator_is_rejected() {
    let (_dir, store) = seeded();
    let c = store.collection("operators").unwrap();
    let message = find_error(&c, json!({"tags": {"$bogusOp": "x"}}));
    assert!(message.contains("unknown operator: $bogusOp"), "{message}");
    assert!(c.count(&json!({"tags": {"$bogusOp": "x"}})).is_err());
}

#[test]
fn unknown_top_level_operator_is_rejected() {
    let (_dir, store) = seeded();
    let c = store.collection("operators").unwrap();
    let message = find_error(&c, json!({"$bogus": []}));
    assert!(
        message.contains("unknown top level operator: $bogus"),
        "{message}"
    );
}

#[test]
fn unknown_operator_inside_expr_is_rejected() {
    let (_dir, store) = seeded();
    let c = store.collection("operators").unwrap();
    let message = find_error(&c, json!({"$expr": {"$eq": [{"$bogus": "$n"}, 1]}}));
    assert!(
        message.contains("unsupported aggregation expression `$bogus`"),
        "{message}"
    );

    // Not evaluated on a real document, so a walker is required to see this.
    let message = find_error(&c, json!({"$expr": {"$cond": [true, 1, {"$bogus": "$n"}]}}));
    assert!(
        message.contains("unsupported aggregation expression `$bogus`"),
        "{message}"
    );
}

#[test]
fn negation_cannot_turn_an_unknown_operator_into_every_document() {
    let (_dir, store) = seeded();
    let c = store.collection("operators").unwrap();
    let filter = json!({"$nor": [{"tags": {"$bogusOp": "x"}}]});
    assert!(c
        .find(&FindQuery {
            filter: filter.clone(),
            ..Default::default()
        })
        .is_err());

    // The dangerous shape: a silently-false predicate would delete everything.
    assert!(c.delete(&filter, true).is_err());
    assert_eq!(c.count(&json!({})).unwrap(), 5);

    let filter = json!({"n": {"$not": {"$bogusOp": 1}}});
    assert!(c
        .update(&filter, &json!({"$set": {"touched": true}}), true)
        .is_err());
    assert_eq!(c.count(&json!({"touched": true})).unwrap(), 0);
}

#[test]
fn supported_operators_keep_working() {
    let (_dir, store) = seeded();
    let c = store.collection("operators").unwrap();
    let ids = |docs: Vec<serde_json::Value>| -> Vec<String> {
        docs.iter()
            .map(|d| d["_id"].as_str().unwrap().to_string())
            .collect()
    };
    let run = |filter: serde_json::Value| -> Vec<String> {
        ids(c
            .find(&FindQuery {
                filter,
                ..Default::default()
            })
            .unwrap())
    };

    assert_eq!(
        run(json!({"tags": {"$in": ["x"]}, "n": {"$gte": 3}})),
        ["d3", "d4"]
    );
    assert_eq!(run(json!({"tags": {"$size": 1}, "n": {"$lt": 1}})), ["d0"]);
    assert_eq!(
        run(json!({"$and": [{"n": {"$ne": 0}}, {"n": {"$lte": 1}}]})),
        ["d1"]
    );
    assert_eq!(
        run(json!({"$or": [{"_id": "d0"}, {"_id": "d4"}]})),
        ["d0", "d4"]
    );
    assert_eq!(run(json!({"$expr": {"$eq": ["$n", 2]}})), ["d2"]);
    assert_eq!(
        run(json!({"n": {"$not": {"$gt": 3}}})),
        ["d0", "d1", "d2", "d3"]
    );
    // `$literal` carries data, so its content is not validated as an expression.
    assert_eq!(
        run(json!({"$expr": {"$eq": [
            {"$literal": {"$bogus": 1}},
            {"$literal": {"$bogus": 1}}
        ]}})),
        ["d0", "d1", "d2", "d3", "d4"]
    );
    // `$comment` is not a supported filter operator, so it fails loudly instead of
    // silently dropping the rest of the filter.
    assert!(c
        .find(&FindQuery {
            filter: json!({"$comment": "audit", "n": 4}),
            ..Default::default()
        })
        .is_err());
}

#[test]
fn unknown_operator_in_lookup_pipeline_is_rejected() {
    let (_dir, store) = seeded();
    let c = store.collection("operators").unwrap();
    let lookups = store.collection("lookups").unwrap();
    lookups.insert_one(json!({"_id": "l1", "n": 0})).unwrap();

    let lookup = [json!({"$lookup": {
        "from": "lookups",
        "let": {"n": "$n"},
        "pipeline": [{"$match": {"$expr": {"$eq": ["$n", {"$bogus": "$$n"}]}}}],
        "as": "joined"
    }})];
    match c.aggregate(&lookup) {
        Err(Error::Query(message)) => {
            assert!(
                message.contains("unsupported aggregation expression `$bogus`"),
                "{message}"
            )
        }
        Ok(docs) => panic!("pipeline was accepted: {docs:?}"),
        Err(error) => panic!("unexpected error: {error}"),
    }

    // A supported filter in the same position still runs.
    let docs = c
        .aggregate(&[json!({"$lookup": {
            "from": "lookups",
            "let": {"n": "$n"},
            "pipeline": [{"$match": {"$expr": {"$eq": ["$n", "$$n"]}}}],
            "as": "joined"
        }})])
        .unwrap();
    assert_eq!(docs.len(), 5);
    assert_eq!(docs[0]["joined"][0]["_id"], "l1");
}

#[test]
fn unknown_operator_in_facet_pipeline_is_rejected() {
    let (_dir, store) = seeded();
    let c = store.collection("operators").unwrap();

    let facets = [json!({"$facet": {
        "by_n": [{"$match": {"n": {"$bogusOp": 1}}}],
        "by_tags": [{"$match": {"tags": {"$size": 1}}}]
    }})];
    match c.aggregate(&facets) {
        Err(Error::Query(message)) => {
            assert!(message.contains("unknown operator: $bogusOp"), "{message}")
        }
        Ok(docs) => panic!("pipeline was accepted: {docs:?}"),
        Err(error) => panic!("unexpected error: {error}"),
    }

    // Nested facets are walked too.
    let nested = [json!({"$facet": {"outer": [
        {"$facet": {"inner": [{"$match": {"$bogus": []}}]}}
    ]}})];
    assert!(c.aggregate(&nested).is_err());

    // Supported filters still work in facets.
    let docs = c
        .aggregate(&[json!({"$facet": {"all": [{"$count": "n"}]}})])
        .unwrap();
    assert_eq!(docs[0]["all"][0]["n"], 5);
}

#[test]
fn count_equals_find_for_mixed_string_and_object_id_ranges() {
    let dir = TempDir::new().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let c = store
        .create_collection("mixed_ids", nonodb_core::CollectionProfile::Standard)
        .unwrap();
    let oid_a = json!({"$oid": "000000000000000000000001"});
    let oid_b = json!({"$oid": "ffffffffffffffffffffffff"});
    for id in [
        json!("a"),
        json!("m"),
        json!("z"),
        oid_a.clone(),
        oid_b.clone(),
    ] {
        c.insert_one(json!({"_id": id, "v": 1})).unwrap();
    }
    let filters = [
        (json!({"_id": {"$gte": "z"}}), 1usize),
        (json!({"_id": {"$gt": "z"}}), 0),
        (json!({"_id": {"$lte": "a"}}), 1),
        (json!({"_id": {"$gte": "a", "$lte": "z"}}), 3),
        (json!({"_id": {"$lte": oid_a}}), 1),
        (json!({"_id": {"$lt": oid_a}}), 0),
        (json!({"_id": {"$gte": oid_a}}), 2),
        (json!({"_id": {"$gt": oid_a}}), 1),
        (json!({"_id": {"$gte": oid_a, "$lte": oid_b}}), 2),
        (json!({"_id": {"$gt": "z", "$lt": oid_b}}), 0),
        (json!({"_id": {"$gte": "a", "$lte": oid_b}}), 0),
        (json!({"_id": {"$gte": oid_a, "$lte": "z"}}), 0),
        (json!({"_id": {"$in": ["a", oid_b]}}), 2),
    ];
    for (filter, expected) in filters {
        let found = c
            .find(&FindQuery {
                filter: filter.clone(),
                ..Default::default()
            })
            .unwrap();
        let count = c.count(&filter).unwrap();
        assert_eq!(found.len(), expected, "find {filter}");
        assert_eq!(count, found.len(), "count vs find for {filter}");
    }
}

#[test]
fn count_id_ranges_preserve_string_ids_that_sort_after_the_object_id_prefix() {
    let dir = TempDir::new().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let c = store
        .create_collection("mixed_ids", nonodb_core::CollectionProfile::Standard)
        .unwrap();
    let limit = nonodb_core::id::OBJECT_ID_KEY_LIMIT;
    // A valid string id that sorts after every ObjectId key; count must not
    // drop it when it skips the ObjectId key namespace.
    let tail_string = format!("{limit}tail");
    let oid = json!({"$oid": "000000000000000000000001"});
    for id in [json!("a"), json!("m"), json!(tail_string), oid.clone()] {
        c.insert_one(json!({"_id": id, "v": 1})).unwrap();
    }
    for (filter, expected) in [
        (json!({"_id": {"$gte": "a"}}), 3usize),
        (json!({"_id": {"$lte": "z"}}), 2),
        (json!({"_id": {"$gte": "m"}}), 2),
        (json!({"_id": {"$lte": oid}}), 1),
        (json!({"_id": {"$gte": oid}}), 1),
        (json!({"_id": {"$gt": "a", "$lte": oid}}), 0),
    ] {
        let found = c
            .find(&FindQuery {
                filter: filter.clone(),
                ..Default::default()
            })
            .unwrap();
        let count = c.count(&filter).unwrap();
        assert_eq!(found.len(), expected, "find {filter}");
        assert_eq!(count, found.len(), "count vs find for {filter}");
    }
}
