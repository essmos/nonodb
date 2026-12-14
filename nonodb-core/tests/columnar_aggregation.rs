//! Differential aggregation and SQL tests for the experimental columnar profile.

use nonodb_core::{Collection, CollectionProfile, Store};
use serde_json::{json, Value};

fn seed_docs() -> Vec<Value> {
    vec![
        json!({"_id": "a", "g": "x", "v": 1, "tags": ["r", "b"]}),
        json!({"_id": "b", "g": "x", "v": 2, "tags": ["b"]}),
        json!({"_id": "c", "g": "y", "v": 5, "tags": []}),
        json!({"_id": "d", "g": "y", "v": 8, "tags": ["r"]}),
        json!({"_id": "e", "g": "z", "v": 13, "tags": ["g", "r"]}),
    ]
}

fn setup() -> (
    tempfile::TempDir,
    tempfile::TempDir,
    &'static Store,
    &'static Store,
    Collection<'static>,
    Collection<'static>,
) {
    // This differential suite intentionally keeps unsealed buckets and no
    // sidecars, so it exercises the explicit general-scan opt-in.
    std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
    // Leak the stores so the returned collections can borrow them for the test.
    let sd = tempfile::tempdir().unwrap();
    let cd = tempfile::tempdir().unwrap();
    let ss: &'static Store = Box::leak(Box::new(Store::open(sd.path()).unwrap()));
    let cs: &'static Store = Box::leak(Box::new(Store::open(cd.path()).unwrap()));
    let sc = ss
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    let cc = cs
        .create_columnar_collection("docs", &nonodb_core::columnar::Settings::default())
        .unwrap();
    for doc in seed_docs() {
        sc.insert_one(doc.clone()).unwrap();
        cc.insert_one(doc).unwrap();
    }
    for (store, profile) in [
        (ss, CollectionProfile::Standard),
        (cs, CollectionProfile::Columnar),
    ] {
        let other = if profile == CollectionProfile::Columnar {
            store
                .create_columnar_collection("other", &nonodb_core::columnar::Settings::default())
                .unwrap()
        } else {
            store.create_collection("other", profile).unwrap()
        };
        other.insert_one(json!({"_id": "x", "label": "X"})).unwrap();
        other.insert_one(json!({"_id": "y", "label": "Y"})).unwrap();
    }
    (sd, cd, ss, cs, sc, cc)
}

#[test]
fn columnar_aggregation_matches_standard_for_supported_stages() {
    let (_sd, _cd, _ss, _cs, sc, cc) = setup();
    let pipelines = vec![
        vec![
            json!({"$match": {"v": {"$gte": 2}}}),
            json!({"$sort": {"_id": 1}}),
        ],
        vec![
            json!({"$group": {"_id": "$g", "total": {"$sum": "$v"}, "avg": {"$avg": "$v"}, "n": {"$sum": 1}}}),
            json!({"$sort": {"_id": 1}}),
        ],
        vec![
            json!({"$project": {"_id": 0, "g": 1, "double": {"$multiply": ["$v", 2]}}}),
            json!({"$sort": {"double": -1, "g": 1}}),
        ],
        vec![
            json!({"$sort": {"v": 1}}),
            json!({"$skip": 1}),
            json!({"$limit": 2}),
        ],
        vec![
            json!({"$unwind": "$tags"}),
            json!({"$group": {"_id": "$tags", "n": {"$sum": 1}}}),
            json!({"$sort": {"_id": 1}}),
        ],
        vec![
            json!({"$bucket": {"groupBy": "$v", "boundaries": [0, 5, 10, 20], "default": "other", "output": {"n": {"$sum": 1}}}}),
        ],
        vec![
            json!({"$lookup": {"from": "other", "localField": "g", "foreignField": "_id", "as": "joined"}}),
            json!({"$sort": {"_id": 1}}),
            json!({"$limit": 3}),
        ],
        vec![
            json!({"$unionWith": {"coll": "other"}}),
            json!({"$count": "n"}),
        ],
        vec![
            json!({"$facet": {"by_g": [{"$group": {"_id": "$g", "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}], "count": [{"$count": "n"}]}}),
        ],
        vec![
            json!({"$densify": {"field": "v", "range": {"step": 1, "bounds": "full"}}}),
            json!({"$sort": {"v": 1}}),
        ],
        vec![
            json!({"$fill": {"output": {"missing": {"value": "x"}}}}),
            json!({"$sort": {"_id": 1}}),
        ],
        vec![
            json!({"$setWindowFields": {"partitionBy": "$g", "sortBy": {"v": 1}, "output": {"running": {"$sum": "$v", "window": {"documents": ["unbounded", "current"]}}}}}),
            json!({"$sort": {"_id": 1}}),
        ],
    ];
    for pipeline in pipelines {
        let expected = sc.aggregate(&pipeline).unwrap();
        let actual = cc.aggregate(&pipeline).unwrap();
        assert_eq!(actual, expected, "pipeline {pipeline:?}");
    }
}

#[test]
fn columnar_sql_reads_and_writes_match_standard() {
    let (_sd, _cd, ss, cs, _sc, _cc) = setup();
    let q = nonodb_core::sql::PreparedSql::parse(
        "SELECT g, SUM(v) AS total, COUNT(*) AS n FROM docs WHERE v >= ? GROUP BY g ORDER BY g",
    )
    .unwrap();
    let params = vec![json!(2)];
    let expected = q.execute(&ss.collection("docs").unwrap(), &params).unwrap();
    let actual = q.execute(&cs.collection("docs").unwrap(), &params).unwrap();
    assert_eq!(actual, expected);

    let distinct = nonodb_core::sql::PreparedSql::parse(
        "SELECT COUNT(DISTINCT v) AS n, SUM(DISTINCT v) AS total, \
         AVG(DISTINCT v) AS average, MIN(DISTINCT v) AS smallest, \
         MAX(DISTINCT v) AS largest FROM docs",
    )
    .unwrap();
    assert_eq!(
        distinct
            .execute(&cs.collection("docs").unwrap(), &[])
            .unwrap(),
        distinct
            .execute(&ss.collection("docs").unwrap(), &[])
            .unwrap()
    );

    let insert = nonodb_core::sql::PreparedSql::parse(
        "INSERT INTO docs (_id, g, v, tags) VALUES (?, ?, ?, ?)",
    )
    .unwrap();
    let mut sw = ss.write_txn().unwrap();
    insert
        .execute_write(
            &ss.collection_in(&mut sw, "docs").unwrap(),
            &mut sw,
            &[json!("f"), json!("z"), json!(21), json!(["new"])],
        )
        .unwrap();
    sw.commit().unwrap();
    let mut cw = cs.write_txn().unwrap();
    insert
        .execute_write(
            &cs.collection_in(&mut cw, "docs").unwrap(),
            &mut cw,
            &[json!("f"), json!("z"), json!(21), json!(["new"])],
        )
        .unwrap();
    cw.commit().unwrap();
    assert_eq!(
        cs.collection("docs").unwrap().find_by_key("f").unwrap(),
        ss.collection("docs").unwrap().find_by_key("f").unwrap()
    );

    let update =
        nonodb_core::sql::PreparedSql::parse("UPDATE docs SET v = v + ? WHERE g = ?").unwrap();
    let mut sw = ss.write_txn().unwrap();
    let se = update
        .execute_write(
            &ss.collection_in(&mut sw, "docs").unwrap(),
            &mut sw,
            &[json!(10), json!("z")],
        )
        .unwrap();
    sw.commit().unwrap();
    let mut cw = cs.write_txn().unwrap();
    let ce = update
        .execute_write(
            &cs.collection_in(&mut cw, "docs").unwrap(),
            &mut cw,
            &[json!(10), json!("z")],
        )
        .unwrap();
    cw.commit().unwrap();
    assert_eq!(ce, se);

    let delete = nonodb_core::sql::PreparedSql::parse("DELETE FROM docs WHERE g = ?").unwrap();
    let mut sw = ss.write_txn().unwrap();
    let se = delete
        .execute_write(
            &ss.collection_in(&mut sw, "docs").unwrap(),
            &mut sw,
            &[json!("x")],
        )
        .unwrap();
    sw.commit().unwrap();
    let mut cw = cs.write_txn().unwrap();
    let ce = delete
        .execute_write(
            &cs.collection_in(&mut cw, "docs").unwrap(),
            &mut cw,
            &[json!("x")],
        )
        .unwrap();
    cw.commit().unwrap();
    assert_eq!(ce, se);
    let mut sw = ss.write_txn().unwrap();
    let se = ss
        .collection_in(&mut sw, "docs")
        .unwrap()
        .find_in(
            &sw,
            &nonodb_core::FindQuery {
                sort: vec![("_id".into(), 1)],
                ..Default::default()
            },
        )
        .unwrap();
    sw.commit().unwrap();
    let mut cw = cs.write_txn().unwrap();
    let ce = cs
        .collection_in(&mut cw, "docs")
        .unwrap()
        .find_in(
            &cw,
            &nonodb_core::FindQuery {
                sort: vec![("_id".into(), 1)],
                ..Default::default()
            },
        )
        .unwrap();
    cw.commit().unwrap();
    assert_eq!(ce, se);
}

#[test]
fn columnar_limited_streaming_group_matches_standard() {
    let sd = tempfile::tempdir().unwrap();
    let cd = tempfile::tempdir().unwrap();
    let ss = Store::open(sd.path()).unwrap();
    let cs = Store::open(cd.path()).unwrap();
    let sc = ss
        .create_collection("docs", CollectionProfile::Standard)
        .unwrap();
    let cc = cs
        .create_columnar_collection("docs", &nonodb_core::columnar::Settings::default())
        .unwrap();
    for chunk in (0..2_500).collect::<Vec<_>>().chunks(250) {
        let docs: Vec<Value> = chunk
            .iter()
            .map(|index| {
                json!({
                    "_id": format!("d{index:06}"),
                    "status": if index % 3 == 0 { "paid" } else { "open" },
                    "amount": index,
                })
            })
            .collect();
        let mut sw = ss.write_txn().unwrap();
        sc.insert_many_txn(&mut sw, &docs).unwrap();
        sw.commit().unwrap();
        let mut cw = cs.write_txn().unwrap();
        cc.insert_many_txn(&mut cw, &docs).unwrap();
        cw.commit().unwrap();
    }
    cs.seal_columnar("docs").unwrap();
    let pipeline = vec![
        json!({"$match": {"status": "paid"}}),
        json!({"$limit": 1_000}),
        json!({"$group": {"_id": "$status", "n": {"$sum": 1}, "total": {"$sum": "$amount"}}}),
    ];
    assert_eq!(
        cc.aggregate(&pipeline).unwrap(),
        sc.aggregate(&pipeline).unwrap()
    );
    let bucket = vec![
        json!({"$limit": 1_200}),
        json!({"$bucket": {
            "groupBy": "$amount",
            "boundaries": [0, 400, 800, 1_200],
            "default": "other",
            "output": {"n": {"$sum": 1}, "total": {"$sum": "$amount"}},
        }}),
    ];
    assert_eq!(
        cc.aggregate(&bucket).unwrap(),
        sc.aggregate(&bucket).unwrap()
    );

    // Overlays must take the mixed scan path, not the projected sealed path.
    assert_eq!(
        cc.update(
            &json!({"_id": "d000003"}),
            &json!({"$set": {"amount": -1}}),
            false,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        sc.update(
            &json!({"_id": "d000003"}),
            &json!({"$set": {"amount": -1}}),
            false,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        cc.aggregate(&pipeline).unwrap(),
        sc.aggregate(&pipeline).unwrap()
    );
}

#[test]
fn columnar_limited_sample_returns_distinct_rows() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let coll = store
        .create_columnar_collection("docs", &nonodb_core::columnar::Settings::default())
        .unwrap();
    let docs: Vec<Value> = (0..2_000)
        .map(|index| json!({"_id": format!("s{index:05}"), "bucket": index % 7, "payload": index}))
        .collect();
    let mut wtxn = store.write_txn().unwrap();
    coll.insert_many_txn(&mut wtxn, &docs).unwrap();
    wtxn.commit().unwrap();
    store.seal_columnar("docs").unwrap();
    let out = coll
        .aggregate(&[
            json!({"$limit": 1_500}),
            json!({"$sample": {"size": 40}}),
            json!({"$group": {"_id": null, "n": {"$sum": 1}}}),
        ])
        .unwrap();
    assert_eq!(out, vec![json!({"_id": null, "n": 40})]);
    let sampled = coll
        .aggregate(&[
            json!({"$limit": 1_500}),
            json!({"$sample": {"size": 40}}),
            json!({"$sort": {"_id": 1}}),
        ])
        .unwrap();
    assert_eq!(sampled.len(), 40);
    assert!(sampled.iter().all(|doc| doc.get("payload").is_some()));
    let ids: std::collections::HashSet<_> = sampled.iter().map(|doc| &doc["_id"]).collect();
    assert_eq!(ids.len(), 40);
}

#[test]
fn columnar_partial_group_projection_matches_standard() {
    let (_sd, cd, _ss, cs, sc, cc) = setup();
    cs.seal_columnar("docs").unwrap();
    let group = json!({
        "_id": "$g",
        "total": {"$sum": "$v"},
        "avg": {"$avg": "$v"},
        "n": {"$sum": 1},
        "lo": {"$min": "$v"},
        "hi": {"$max": "$v"},
    });
    let built = nonodb_core::columnar::build_group_projection(cs.env(), "docs", &group).unwrap();
    assert!(built > 0, "partial sidecar was not written");
    let pipeline = vec![json!({"$group": group}), json!({"$sort": {"_id": 1}})];
    let expected = sc.aggregate(&pipeline).unwrap();
    let actual = cc.aggregate(&pipeline).unwrap();
    assert_eq!(actual, expected);

    // Mutations must update only the affected bucket partials; the sidecar
    // path must not be silently invalidated for the whole collection.
    sc.update(&json!({"_id": "a"}), &json!({"$set": {"v": 20}}), false)
        .unwrap();
    cc.update(&json!({"_id": "a"}), &json!({"$set": {"v": 20}}), false)
        .unwrap();
    sc.delete(&json!({"_id": "b"}), false).unwrap();
    cc.delete(&json!({"_id": "b"}), false).unwrap();
    assert_eq!(
        cc.aggregate(&pipeline).unwrap(),
        sc.aggregate(&pipeline).unwrap()
    );

    // The stable partial sidecar remains usable after reopening the store.
    let reopened = Store::open(cd.path()).unwrap();
    let reopened_coll = reopened.collection("docs").unwrap();
    assert_eq!(
        reopened_coll.aggregate(&pipeline).unwrap(),
        sc.aggregate(&pipeline).unwrap()
    );
    reopened_coll
        .update(&json!({"_id": "c"}), &json!({"$set": {"v": 50}}), false)
        .unwrap();
    sc.update(&json!({"_id": "c"}), &json!({"$set": {"v": 50}}), false)
        .unwrap();
    assert_eq!(
        reopened_coll.aggregate(&pipeline).unwrap(),
        sc.aggregate(&pipeline).unwrap()
    );

    // A newly sealed bucket is folded into the existing per-bucket partials.
    sc.insert_one(json!({"_id": "f", "g": "x", "v": 100}))
        .unwrap();
    reopened_coll
        .insert_one(json!({"_id": "f", "g": "x", "v": 100}))
        .unwrap();
    cs.seal_columnar("docs").unwrap();
    assert_eq!(
        reopened_coll.aggregate(&pipeline).unwrap(),
        sc.aggregate(&pipeline).unwrap()
    );
}
