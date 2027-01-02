//! Format-6 secondary index integration tests: compact ids, variable numeric
//! keys, size reduction, and mixed-format safety.

use nonodb_core::heed::types::Bytes;
use nonodb_core::{
    id, index, CollectionProfile, Error, FindQuery, IndexDef, IndexSpec, Store, META_DB,
};
use serde_json::{json, Value};
use tempfile::TempDir;

fn store() -> (TempDir, Store) {
    let dir = TempDir::new().unwrap();
    let store = Store::open(dir.path()).unwrap();
    (dir, store)
}

fn find(c: &nonodb_core::Collection<'_>, filter: Value) -> Vec<Value> {
    c.find(&FindQuery {
        filter,
        ..Default::default()
    })
    .unwrap()
}

fn ids(mut docs: Vec<Value>) -> Vec<String> {
    docs.sort_by_key(|doc| doc["_id"].to_string());
    docs.into_iter().map(|doc| doc["_id"].to_string()).collect()
}

#[test]
fn standard_format_six_handles_weird_ids_ranges_covering_and_reindex() {
    let (_dir, store) = store();
    let c = store
        .create_collection("weird", CollectionProfile::Standard)
        .unwrap();
    let object_id = json!({"$oid": "000000000000000000000001"});
    let docs = vec![
        json!({
            "_id": "plain",
            "n": 1.0,
            "g": "a",
            "u": "one",
            "s": "a\u{0}b",
            "tags": ["x", "y"],
            "sp": 1,
            "loc": {"type": "Point", "coordinates": [0.0, 0.0]}
        }),
        json!({
            "_id": "nul\u{0}id",
            "n": 1.05,
            "g": "a",
            "u": "one-05",
            "s": "a\u{0}c",
            "tags": ["x"],
            "sp": 2,
            "loc": {"type": "Point", "coordinates": [1.0, 1.0]}
        }),
        json!({
            "_id": "utf8-\u{00ff}",
            "n": 1.1,
            "g": "a",
            "u": "one-one",
            "s": "plain",
            "tags": ["z"],
            "sp": 3,
            "loc": {"type": "Point", "coordinates": [2.0, 2.0]}
        }),
        json!({
            "_id": object_id.clone(),
            "n": -2,
            "g": "b",
            "u": "-2",
            "s": "negative",
            "tags": ["x", "y"],
            "sp": 4,
            "loc": {"type": "Point", "coordinates": [-1.0, -1.0]}
        }),
        json!({
            "_id": "neg-half",
            "n": {"$numberDecimal": "-0.5"},
            "g": "b",
            "u": "-half",
            "s": "half",
            "sp": 5
        }),
        json!({
            "_id": "decimal-one",
            "n": {"$numberDecimal": "1.00"},
            "g": "a",
            "u": "dec-one",
            "s": "decimal",
            "tags": ["y"],
            "sp": 6
        }),
    ];
    let mut wtxn = store.write_txn().unwrap();
    c.insert_many_txn(&mut wtxn, &docs).unwrap();
    wtxn.commit().unwrap();

    c.create_indexes(&[
        IndexSpec {
            fields: vec!["n".into()],
            name: "n".into(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        },
        IndexSpec {
            fields: vec!["g".into(), "n".into()],
            name: "g_n".into(),
            directions: vec![1, -1],
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        },
        IndexSpec {
            fields: vec!["u".into()],
            name: "u".into(),
            directions: Vec::new(),
            unique: true,
            sparse: false,
            partial_filter_expression: None,
            include: vec!["s".into()],
            geo: false,
        },
        IndexSpec {
            fields: vec!["sp".into()],
            name: "sp".into(),
            directions: Vec::new(),
            unique: false,
            sparse: true,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        },
        IndexSpec {
            fields: vec!["s".into()],
            name: "s".into(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: Some(json!({"n": {"$gt": 0}})),
            include: Vec::new(),
            geo: false,
        },
        IndexSpec {
            fields: vec!["tags".into()],
            name: "tags".into(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        },
        IndexSpec {
            fields: vec!["loc".into()],
            name: "loc".into(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: true,
        },
    ])
    .unwrap();

    // Numeric equality normalization: 1, 1.0, and NumberDecimal("1.00") match,
    // while 1.05 and 1.1 do not share the `$eq` range.
    assert_eq!(
        ids(find(&c, json!({"n": {"$eq": 1.0}}))),
        ids(vec![json!({"_id": "plain"}), json!({"_id": "decimal-one"})])
    );
    assert_eq!(
        ids(find(&c, json!({"n": {"$gte": -0.5, "$lt": 1.1}}))),
        ids(vec![
            json!({"_id": "plain"}),
            json!({"_id": "decimal-one"}),
            json!({"_id": "nul\u{0}id"}),
            json!({"_id": "neg-half"}),
        ])
    );
    assert_eq!(
        c.count(&json!({"n": {"$gte": -0.5, "$lt": 1.1}})).unwrap(),
        4
    );

    // Mixed-direction compound ordering.
    let sorted = c
        .find(&FindQuery {
            filter: json!({"g": "a"}),
            sort: vec![("g".into(), 1), ("n".into(), -1)],
            ..Default::default()
        })
        .unwrap();
    let sorted_ids: Vec<String> = sorted.iter().map(|doc| doc["_id"].to_string()).collect();
    assert_eq!(
        sorted_ids,
        vec![
            "\"utf8-ÿ\"".to_string(),
            "\"nul\\u0000id\"".to_string(),
            "\"decimal-one\"".to_string(),
            "\"plain\"".to_string(),
        ]
    );

    // Unique + covering lookup returns the included field from the index value.
    let looked = c
        .lookup("u", &[json!("one")], Some(&json!({"s": 1})))
        .unwrap();
    let looked = looked[0].as_ref().unwrap();
    assert_eq!(looked["_id"], json!("plain"));
    assert_eq!(looked["s"], json!("a\u{0}b"));
    assert!(c
        .insert_one(json!({"_id": "dup", "u": "one", "n": 1}))
        .is_err());
    assert!(c
        .update(
            &json!({"_id": "nul\u{0}id"}),
            &json!({"$set": {"u": "one"}}),
            false,
        )
        .is_err());

    // Multikey intersection and sparse/partial paths still decode compact ids.
    assert_eq!(
        ids(find(&c, json!({"tags": {"$all": ["x", "y"]}}))),
        ids(vec![
            json!({"_id": "plain"}),
            json!({"_id": object_id.clone()}),
        ])
    );
    assert_eq!(c.count(&json!({"sp": {"$gte": 1}})).unwrap(), 6);
    let partial_docs = find(&c, json!({"s": "plain", "n": {"$gt": 0}}));
    assert_eq!(partial_docs.len(), 1);

    // Geo index entries use the same compact id suffix.
    let near = find(
        &c,
        json!({
            "loc": {
                "$near": {
                    "$geometry": {"type": "Point", "coordinates": [0.0, 0.0]},
                    "$maxDistance": 500_000
                }
            }
        }),
    );
    assert!(near.iter().any(|doc| doc["_id"] == json!("plain")));
    assert!(near.iter().any(|doc| doc["_id"] == json!("nul\u{0}id")));

    // Verify checks every current-format index including the covering/geo ones.
    let rtxn = store.read_txn().unwrap();
    c.verify_in(&rtxn).unwrap();
    rtxn.commit().unwrap();

    // Update and delete maintain the format-6 keys.
    assert_eq!(
        c.update(
            &json!({"_id": "nul\u{0}id"}),
            &json!({"$set": {"n": 2.5, "s": "changed"}}),
            false,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        c.delete(&json!({"_id": "utf8-\u{00ff}"}), false).unwrap(),
        1
    );
    assert_eq!(find(&c, json!({"n": 2.5})).len(), 1);
    assert_eq!(
        c.count(&json!({"n": {"$gte": -0.5, "$lt": 1.1}})).unwrap(),
        3
    );

    let report = c.reindex().unwrap();
    assert!(report.secondary.iter().any(|name| name == "n"));
    assert!(c
        .list_index_defs()
        .unwrap()
        .iter()
        .all(|def| def.current_format() && def.format == 6));
    let rtxn = store.read_txn().unwrap();
    c.verify_in(&rtxn).unwrap();
    rtxn.commit().unwrap();
    assert_eq!(
        ids(find(&c, json!({"n": {"$eq": 1.0}}))),
        ids(vec![json!({"_id": "plain"}), json!({"_id": "decimal-one"})])
    );
}

fn write_legacy_index(store: &Store, collection: &str, field: &str, docs: &[Value], unique: bool) {
    let mut def = IndexDef::single(field, unique);
    def.format = 5;
    let mut wtxn = store.write_txn().unwrap();
    let meta = store
        .env()
        .create_database::<Bytes, Bytes>(&mut wtxn, Some(META_DB))
        .unwrap();
    let meta_key = format!("index:{collection}:{field}");
    meta.put(
        &mut wtxn,
        meta_key.as_bytes(),
        serde_json::to_vec(&def).unwrap().as_slice(),
    )
    .unwrap();
    let db = store
        .env()
        .create_database::<Bytes, Bytes>(&mut wtxn, Some(&index::db_name(collection, field)))
        .unwrap();
    db.clear(&mut wtxn).unwrap();
    for doc in docs {
        let raw_id = id::key_from_value(&doc["_id"]).unwrap();
        let mut key = index::encode_value(&doc[field]).unwrap();
        key.extend_from_slice(raw_id.as_bytes());
        db.put(&mut wtxn, key.as_slice(), raw_id.as_bytes())
            .unwrap();
    }
    wtxn.commit().unwrap();
}

#[test]
fn legacy_format_five_index_is_skipped_until_reindex_and_shrinks() {
    let (_dir, store) = store();
    let c = store
        .create_collection("legacy", CollectionProfile::Standard)
        .unwrap();
    let docs: Vec<Value> = (0..3000)
        .map(|i| {
            json!({
                "_id": {"$oid": format!("{i:024x}")},
                "cat": format!("c{}", i % 16),
                "n": (i % 200) as i64 - 100
            })
        })
        .collect();
    let mut wtxn = store.write_txn().unwrap();
    c.insert_many_txn(&mut wtxn, &docs).unwrap();
    wtxn.commit().unwrap();

    // Simulate a format-5 index: standard layout with the raw id duplicated in
    // both key and value.
    write_legacy_index(&store, "legacy", "cat", &docs, false);
    let old_entries = c.index_entry_counts().unwrap();
    let old_count = old_entries
        .iter()
        .find(|(name, _)| name == "cat")
        .unwrap()
        .1;
    assert_eq!(old_count, 3000);

    let rtxn = store.read_txn().unwrap();
    let before_bytes = c.storage_stats(&rtxn).unwrap().index_bytes;
    rtxn.commit().unwrap();

    // Planner ignores the old-format index and scans documents.
    let query = FindQuery {
        filter: json!({"cat": "c0"}),
        ..Default::default()
    };
    let plan = c.explain(&query).unwrap();
    assert_eq!(plan["access_path"], "collection_scan");
    assert_eq!(find(&c, json!({"cat": "c0"})).len(), 188);

    // Writes skip the old-format index instead of writing format-6 entries into
    // its database.
    let inserted = c
        .insert_one(json!({"_id": {"$oid": "ffffffffffffffffffffffff"}, "cat": "c0", "n": 0}))
        .unwrap();
    assert!(id::is_object_id_key(&inserted));
    assert_eq!(
        c.update(
            &json!({"_id": {"$oid": "000000000000000000000001"}}),
            &json!({"$set": {"cat": "c1"}}),
            false,
        )
        .unwrap(),
        1
    );
    assert_eq!(
        c.delete(&json!({"_id": {"$oid": "000000000000000000000002"}}), false,)
            .unwrap(),
        1
    );
    let unchanged = c.index_entry_counts().unwrap();
    assert_eq!(
        unchanged.iter().find(|(name, _)| name == "cat").unwrap().1,
        3000
    );

    // Reindex rebuilds the definition in format 6 with compact keys and empty
    // values, making the index usable and smaller.
    let report = c.reindex().unwrap();
    assert!(report.secondary.iter().any(|name| name == "cat"));
    let defs = c.list_index_defs().unwrap();
    let rebuilt = defs.iter().find(|def| def.name() == "cat").unwrap();
    assert_eq!(rebuilt.format, 6);
    assert!(rebuilt.current_format());
    assert_eq!(
        c.index_entry_counts()
            .unwrap()
            .iter()
            .find(|(name, _)| name == "cat")
            .unwrap()
            .1,
        3000
    );
    let rtxn = store.read_txn().unwrap();
    let after_bytes = c.storage_stats(&rtxn).unwrap().index_bytes;
    rtxn.commit().unwrap();
    assert!(
        after_bytes < before_bytes,
        "format-6 index should shrink: before={before_bytes} after={after_bytes}"
    );

    let plan = c.explain(&query).unwrap();
    assert_eq!(plan["access_path"], "index_scan");
    assert_eq!(find(&c, json!({"cat": "c0"})).len(), 189);
    assert_eq!(c.count(&json!({"cat": "c0"})).unwrap(), 189);

    let rtxn = store.read_txn().unwrap();
    c.verify_in(&rtxn).unwrap();
    rtxn.commit().unwrap();
}

#[test]
fn create_indexes_rebuilds_an_old_format_definition() {
    let (_dir, store) = store();
    let c = store
        .create_collection("upgrade", CollectionProfile::Standard)
        .unwrap();
    let docs = vec![
        json!({"_id": "a", "cat": "x"}),
        json!({"_id": "b", "cat": "y"}),
    ];
    let mut wtxn = store.write_txn().unwrap();
    c.insert_many_txn(&mut wtxn, &docs).unwrap();
    wtxn.commit().unwrap();
    write_legacy_index(&store, "upgrade", "cat", &docs, false);
    assert!(!c.list_index_defs().unwrap()[0].current_format());

    let report = c
        .create_indexes_report(&[IndexSpec {
            fields: vec!["cat".into()],
            name: "cat".into(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        }])
        .unwrap();
    assert_eq!(report.created, vec!["cat".to_string()]);
    assert!(report.unchanged.is_empty());
    let def = &c.list_index_defs().unwrap()[0];
    assert_eq!(def.format, 6);
    assert_eq!(
        c.explain(&FindQuery {
            filter: json!({"cat": "x"}),
            ..Default::default()
        })
        .unwrap()["access_path"],
        "index_scan"
    );
    assert_eq!(find(&c, json!({"cat": "x"})).len(), 1);
    // Recreating the same current-format definition reports unchanged.
    let repeat = c
        .create_indexes_report(&[IndexSpec {
            fields: vec!["cat".into()],
            name: "cat".into(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        }])
        .unwrap();
    assert!(repeat.created.is_empty());
    assert_eq!(repeat.unchanged, vec!["cat".to_string()]);
}

#[test]
fn legacy_format_unique_index_is_ignored_until_reindex() {
    let (_dir, store) = store();
    let c = store
        .create_collection("legacy_unique", CollectionProfile::Standard)
        .unwrap();
    let docs = vec![
        json!({"_id": "a", "cat": "x"}),
        json!({"_id": "b", "cat": "y"}),
    ];
    let mut wtxn = store.write_txn().unwrap();
    c.insert_many_txn(&mut wtxn, &docs).unwrap();
    wtxn.commit().unwrap();
    write_legacy_index(&store, "legacy_unique", "cat", &docs, true);

    // Unique gates ignore old-format definitions.
    assert!(c.insert_one(json!({"_id": "c", "cat": "x"})).is_ok());
    let mut wtxn = store.write_txn().unwrap();
    c.insert_many_txn(
        &mut wtxn,
        &[
            json!({"_id": "d", "cat": "x"}),
            json!({"_id": "e", "cat": "x"}),
        ],
    )
    .unwrap();
    wtxn.commit().unwrap();
    assert_eq!(
        c.update(&json!({"cat": "y"}), &json!({"$set": {"cat": "x"}}), true,)
            .unwrap(),
        1
    );

    // Reindex discovers the duplicates and fails atomically.
    assert!(matches!(c.reindex().unwrap_err(), Error::DuplicateKey(_)));

    for id in ["b", "c", "d", "e"] {
        assert_eq!(c.delete(&json!({"_id": id}), false).unwrap(), 1);
    }
    let report = c.reindex().unwrap();
    assert!(report.secondary.contains(&"cat".to_string()));
    let def = c.list_index_defs().unwrap().into_iter().next().unwrap();
    assert_eq!(def.format, 6);
    assert!(def.unique && def.current_format());
    assert!(c.insert_one(json!({"_id": "dup", "cat": "x"})).is_err());
    let mut wtxn = store.write_txn().unwrap();
    let err = c.insert_many_txn(
        &mut wtxn,
        &[
            json!({"_id": "f", "cat": "z"}),
            json!({"_id": "g", "cat": "z"}),
        ],
    );
    assert!(matches!(err, Err(Error::DuplicateKey(_))));
}
