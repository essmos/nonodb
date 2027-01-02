//! Format-6 secondary index integration tests: compact ids, variable numeric
//! keys, size reduction, and mixed-format safety.

use std::sync::Mutex;

use nonodb_core::heed::types::Bytes;
use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{
    id, index, CollectionProfile, Error, FindQuery, IndexDef, IndexSpec, Store, META_DB,
};
use serde_json::{json, Value};
use tempfile::TempDir;

/// The shard index failpoint is a process-global environment variable.
static SHARD_INDEX_FAILPOINT: Mutex<()> = Mutex::new(());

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

fn write_legacy_index_in(
    env: &nonodb_core::heed::Env,
    collection: &str,
    field: &str,
    docs: &[Value],
    unique: bool,
    compact_columnar: bool,
) {
    let mut def = IndexDef::single(field, unique);
    def.format = 5;
    let mut wtxn = env.write_txn().unwrap();
    let meta = env
        .create_database::<Bytes, Bytes>(&mut wtxn, Some(META_DB))
        .unwrap();
    let meta_key = format!("index:{collection}:{field}");
    meta.put(
        &mut wtxn,
        meta_key.as_bytes(),
        serde_json::to_vec(&def).unwrap().as_slice(),
    )
    .unwrap();
    let db = env
        .create_database::<Bytes, Bytes>(&mut wtxn, Some(&index::db_name(collection, field)))
        .unwrap();
    db.clear(&mut wtxn).unwrap();
    for doc in docs {
        let raw_id = id::key_from_value(&doc["_id"]).unwrap();
        let mut key = index::encode_value(&doc[field]).unwrap();
        key.extend_from_slice(raw_id.as_bytes());
        if compact_columnar {
            if raw_id.len() < 0xFF {
                key.push(raw_id.len() as u8);
            } else {
                key.extend_from_slice(&(raw_id.len() as u32).to_le_bytes());
                key.push(0xFF);
            }
            db.put(&mut wtxn, key.as_slice(), &[]).unwrap();
        } else {
            db.put(&mut wtxn, key.as_slice(), raw_id.as_bytes())
                .unwrap();
        }
    }
    wtxn.commit().unwrap();
}

fn write_legacy_index(store: &Store, collection: &str, field: &str, docs: &[Value], unique: bool) {
    write_legacy_index_in(store.env(), collection, field, docs, unique, false);
}

fn write_index_def(env: &nonodb_core::heed::Env, collection: &str, name: &str, def: &IndexDef) {
    let mut wtxn = env.write_txn().unwrap();
    let meta = env
        .create_database::<Bytes, Bytes>(&mut wtxn, Some(META_DB))
        .unwrap();
    meta.put(
        &mut wtxn,
        index::def_key(collection, name).as_bytes(),
        serde_json::to_vec(def).unwrap().as_slice(),
    )
    .unwrap();
    wtxn.commit().unwrap();
}

fn open_index_db(
    env: &nonodb_core::heed::Env,
    rtxn: &nonodb_core::heed::RoTxn<'_>,
    collection: &str,
    field: &str,
) -> nonodb_core::heed::Database<Bytes, Bytes> {
    let meta = env
        .open_database::<Bytes, Bytes>(rtxn, Some(META_DB))
        .unwrap()
        .unwrap();
    let resource = index::db_name(collection, field);
    let map_key = format!("\u{1}dbslot:map:{resource}");
    let name = match meta.get(rtxn, map_key.as_bytes()).unwrap() {
        Some(bytes) => {
            let slot = u32::from_le_bytes(bytes.try_into().unwrap());
            format!("\u{1}dbslot:db:{slot}")
        }
        None => resource,
    };
    env.open_database::<Bytes, Bytes>(rtxn, Some(&name))
        .unwrap()
        .unwrap()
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

#[test]
fn format_six_long_string_id_uses_extended_trailer_end_to_end() {
    let (_dir, store) = store();
    let c = store
        .create_collection("long_ids", CollectionProfile::Standard)
        .unwrap();
    // A string id of 254 bytes makes the compact block 255 bytes, which uses
    // the 4-byte little-endian length plus 0xFF sentinel trailer.
    let boundary = "a".repeat(254);
    let longer = "b".repeat(300);
    let docs = vec![
        json!({"_id": boundary.clone(), "k": "boundary", "n": 1}),
        json!({"_id": longer.clone(), "k": "longer", "n": 2}),
        json!({"_id": "short", "k": "short", "n": 3}),
    ];
    let mut wtxn = store.write_txn().unwrap();
    c.insert_many_txn(&mut wtxn, &docs).unwrap();
    wtxn.commit().unwrap();
    c.create_index("k", true).unwrap();

    assert_eq!(
        c.lookup("k", &[json!("boundary")], None).unwrap()[0]
            .as_ref()
            .unwrap()["_id"],
        json!(boundary)
    );
    assert_eq!(find(&c, json!({"k": "longer"})).len(), 1);
    assert_eq!(find(&c, json!({"_id": boundary})).len(), 1);
    assert_eq!(find(&c, json!({"n": {"$gte": 2}})).len(), 2);

    {
        let rtxn = store.env().read_txn().unwrap();
        let db = open_index_db(store.env(), &rtxn, "long_ids", "k");
        let mut saw_boundary = false;
        let mut saw_longer = false;
        for item in db.iter(&rtxn).unwrap() {
            let (key, value) = item.unwrap();
            assert!(value.is_empty());
            let (decoded, inc) = index::decode_index_entry(6, key, value).unwrap();
            assert!(inc.is_none());
            if decoded == boundary {
                assert_eq!(key.last(), Some(&0xFF));
                let len = u32::from_le_bytes(key[key.len() - 5..key.len() - 1].try_into().unwrap())
                    as usize;
                assert_eq!(len, 1 + boundary.len());
                saw_boundary = true;
            } else if decoded == longer {
                assert_eq!(key.last(), Some(&0xFF));
                let len = u32::from_le_bytes(key[key.len() - 5..key.len() - 1].try_into().unwrap())
                    as usize;
                assert_eq!(len, 1 + longer.len());
                saw_longer = true;
            }
        }
        assert!(saw_boundary && saw_longer);
    }

    assert_eq!(
        c.update(
            &json!({"_id": boundary}),
            &json!({"$set": {"k": "moved"}}),
            false,
        )
        .unwrap(),
        1
    );
    assert_eq!(find(&c, json!({"k": "moved"})).len(), 1);
    assert_eq!(c.delete(&json!({"_id": longer}), false).unwrap(), 1);
    let report = c.reindex().unwrap();
    assert!(report.secondary.iter().any(|name| name == "k"));
    assert_eq!(find(&c, json!({"k": "moved"})).len(), 1);
    let rtxn = store.read_txn().unwrap();
    c.verify_in(&rtxn).unwrap();
    rtxn.commit().unwrap();
}

#[test]
fn empty_string_id_roundtrips_through_a_columnar_collection() {
    let (_dir, store) = store();
    let c = store
        .create_columnar_collection("empty_col", &nonodb_core::columnar::Settings::default())
        .unwrap();
    let docs = vec![
        json!({"_id": "", "k": "empty", "n": 1}),
        json!({"_id": "plain", "k": "plain", "n": 2}),
    ];
    let mut wtxn = store.write_txn().unwrap();
    c.insert_many_txn(&mut wtxn, &docs).unwrap();
    wtxn.commit().unwrap();
    c.create_indexes(&[IndexSpec {
        fields: vec!["k".into()],
        name: "k".into(),
        directions: Vec::new(),
        unique: true,
        sparse: false,
        partial_filter_expression: None,
        include: Vec::new(),
        geo: false,
    }])
    .unwrap();

    let found = find(&c, json!({"k": "empty"}));
    assert_eq!(found.len(), 1);
    assert_eq!(found[0]["_id"], json!(""));
    let by_id = find(&c, json!({"_id": ""}));
    assert_eq!(by_id.len(), 1);
    assert_eq!(by_id[0]["k"], json!("empty"));
    assert_eq!(
        c.lookup("k", &[json!("empty")], Some(&json!({"_id": 1})))
            .unwrap(),
        vec![Some(json!({"_id": ""}))]
    );
    assert_eq!(
        c.update(
            &json!({"_id": ""}),
            &json!({"$set": {"k": "filled"}}),
            false,
        )
        .unwrap(),
        1
    );
    assert_eq!(find(&c, json!({"k": "empty"})).len(), 0);
    assert_eq!(find(&c, json!({"k": "filled"})).len(), 1);
    let rtxn = store.read_txn().unwrap();
    c.verify_in(&rtxn).unwrap();
    rtxn.commit().unwrap();
}

#[test]
fn legacy_columnar_compact_index_is_skipped_then_rebuilt_by_reindex() {
    let (_dir, store) = store();
    let c = store
        .create_columnar_collection("legacy_col", &nonodb_core::columnar::Settings::default())
        .unwrap();
    let docs: Vec<Value> = (0..40)
        .map(|i| {
            json!({
                "_id": format!("col-{i:03}"),
                "cat": format!("c{}", i % 4),
                "n": i
            })
        })
        .collect();
    let mut wtxn = store.write_txn().unwrap();
    c.insert_many_txn(&mut wtxn, &docs).unwrap();
    wtxn.commit().unwrap();

    // Legacy columnar compact layout: raw-id key trailer and empty value.
    write_legacy_index_in(store.env(), "legacy_col", "cat", &docs, false, true);
    assert_eq!(
        c.index_entry_counts()
            .unwrap()
            .iter()
            .find(|(name, _)| name == "cat")
            .unwrap()
            .1,
        40
    );
    let query = FindQuery {
        filter: json!({"cat": "c0"}),
        ..Default::default()
    };
    assert_eq!(c.explain(&query).unwrap()["access_path"], "collection_scan");
    assert_eq!(find(&c, json!({"cat": "c0"})).len(), 10);

    c.insert_one(json!({"_id": "new", "cat": "c0", "n": 99}))
        .unwrap();
    assert_eq!(
        c.update(
            &json!({"_id": "col-001"}),
            &json!({"$set": {"cat": "c0"}}),
            false,
        )
        .unwrap(),
        1
    );
    assert_eq!(c.delete(&json!({"_id": "col-002"}), false).unwrap(), 1);
    assert_eq!(
        c.index_entry_counts()
            .unwrap()
            .iter()
            .find(|(name, _)| name == "cat")
            .unwrap()
            .1,
        40,
        "writes must skip the old-format columnar index"
    );

    let report = c.reindex().unwrap();
    assert!(report.secondary.iter().any(|name| name == "cat"));
    let def = c
        .list_index_defs()
        .unwrap()
        .into_iter()
        .find(|def| def.name() == "cat")
        .unwrap();
    assert_eq!(def.format, 6);
    assert!(def.current_format());
    assert_eq!(
        c.index_entry_counts()
            .unwrap()
            .iter()
            .find(|(name, _)| name == "cat")
            .unwrap()
            .1,
        40
    );
    assert_eq!(c.explain(&query).unwrap()["access_path"], "index_scan");
    assert_eq!(find(&c, json!({"cat": "c0"})).len(), 12);
    let rtxn = store.read_txn().unwrap();
    c.verify_in(&rtxn).unwrap();
    rtxn.commit().unwrap();
}

#[test]
fn legacy_timeseries_posting_index_is_skipped_then_rebuilt_by_reindex() {
    let (_dir, store) = store();
    let mut settings = nonodb_core::timeseries::Settings::new("ts");
    settings.meta_field = Some("device".into());
    settings.bucket_max_docs = 4;
    let c = store
        .create_timeseries_collection("ts_docs", &settings)
        .unwrap();
    let docs: Vec<Value> = (0..8)
        .map(|i| {
            json!({
                "ts": 1_700_000_000_000i64 + i * 1_000,
                "device": format!("dev{}", i % 2),
                "v": i
            })
        })
        .collect();
    let mut wtxn = store.write_txn().unwrap();
    c.insert_many_txn(&mut wtxn, &docs).unwrap();
    wtxn.commit().unwrap();
    c.create_index("v", false).unwrap();

    let current = c
        .list_index_defs()
        .unwrap()
        .into_iter()
        .find(|def| def.name() == "v")
        .unwrap();
    assert!(current.postings);
    assert_eq!(current.format, 6);
    assert!(current.current_format());
    let old_count = c
        .index_entry_counts()
        .unwrap()
        .iter()
        .find(|(name, _)| name == "v")
        .unwrap()
        .1;
    assert!(old_count > 0);

    // Simulate a legacy definition over the posting index.
    let mut legacy = current.clone();
    legacy.format = 5;
    write_index_def(store.env(), "ts_docs", "v", &legacy);

    let query = FindQuery {
        filter: json!({"v": 3}),
        ..Default::default()
    };
    let plan = c.explain(&query).unwrap();
    assert_eq!(plan["index_used"], false);
    assert_eq!(plan["access"], "bucket_scan");
    assert_eq!(find(&c, json!({"v": 3})).len(), 1);

    let hinted = FindQuery {
        filter: json!({"v": 3}),
        hint: Some(json!("v")),
        ..Default::default()
    };
    let err = c.find(&hinted).unwrap_err().to_string();
    assert!(
        err.contains("older format") && err.contains("reindexed"),
        "{err}"
    );

    c.insert_one(json!({
        "ts": 1_700_000_010_000i64,
        "device": "dev0",
        "v": 100
    }))
    .unwrap();
    assert_eq!(
        c.index_entry_counts()
            .unwrap()
            .iter()
            .find(|(name, _)| name == "v")
            .unwrap()
            .1,
        old_count,
        "writes must skip the old-format time-series posting index"
    );

    let report = c.reindex().unwrap();
    assert!(report.secondary.iter().any(|name| name == "v"));
    let rebuilt = c
        .list_index_defs()
        .unwrap()
        .into_iter()
        .find(|def| def.name() == "v")
        .unwrap();
    assert_eq!(rebuilt.format, 6);
    assert!(rebuilt.postings);
    assert!(rebuilt.current_format());
    assert!(
        c.index_entry_counts()
            .unwrap()
            .iter()
            .find(|(name, _)| name == "v")
            .unwrap()
            .1
            > 0
    );
    let plan = c.explain(&query).unwrap();
    assert_eq!(plan["index_used"], true);
    assert_eq!(plan["access"], "index_scan");
    assert_eq!(find(&c, json!({"v": 3})).len(), 1);
    assert_eq!(find(&c, json!({"v": 100})).len(), 1);

    let rtxn = store.env().read_txn().unwrap();
    let db = open_index_db(store.env(), &rtxn, "ts_docs", "v");
    let mut postings = 0usize;
    for item in db.iter(&rtxn).unwrap() {
        let (key, value) = item.unwrap();
        assert_eq!(&key[..2], &[0, 0]);
        assert!(key.len() >= 24);
        assert!(!value.is_empty(), "posting values are bitmaps");
        postings += 1;
    }
    assert!(postings > 0);
}

#[test]
fn sharded_create_index_rebuilds_old_format_indexes_on_every_shard() {
    let _guard = SHARD_INDEX_FAILPOINT
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let options = ShardOptions {
        shards: 3,
        map_size: 64 * 1024 * 1024,
        ..Default::default()
    };
    let docs_collection = ShardedCollection::create(root.path(), "docs", options).unwrap();
    let mut by_shard: Vec<Vec<Value>> = vec![Vec::new(); 3];
    for i in 0..30 {
        let id = format!("shard-doc-{i:03}");
        let doc = json!({"_id": id, "v": i, "cat": format!("c{}", i % 3)});
        let shard = docs_collection.shard_for(&id);
        by_shard[shard].push(doc.clone());
        docs_collection.insert_one(doc).unwrap();
    }
    for (shard, docs) in by_shard.iter().enumerate() {
        assert!(!docs.is_empty(), "shard {shard} has no test documents");
        let c = docs_collection.collection(shard).unwrap();
        write_legacy_index_in(c.env(), "docs", "v", docs, false, false);
    }
    for shard in 0..3 {
        let defs = docs_collection
            .collection(shard)
            .unwrap()
            .list_index_defs()
            .unwrap();
        assert_eq!(defs[0].format, 5, "shard {shard}");
    }
    let query = FindQuery {
        filter: json!({"v": 7}),
        ..Default::default()
    };
    let before = docs_collection.explain_find(&query).unwrap();
    for row in before["per_shard"].as_array().unwrap() {
        assert_eq!(row["plan"]["index_used"], false, "{row}");
    }

    docs_collection
        .create_index(&IndexSpec {
            fields: vec!["v".into()],
            name: "v".into(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        })
        .unwrap();
    for (shard, docs) in by_shard.iter().enumerate() {
        let c = docs_collection.collection(shard).unwrap();
        let defs = c.list_index_defs().unwrap();
        let def = defs.iter().find(|def| def.name() == "v").unwrap();
        assert_eq!(def.format, 6, "shard {shard}");
        assert!(def.current_format());
        assert_eq!(
            c.index_entry_counts()
                .unwrap()
                .iter()
                .find(|(name, _)| name == "v")
                .unwrap()
                .1,
            docs.len() as u64,
            "shard {shard}"
        );
        let rtxn = c.env().read_txn().unwrap();
        c.verify_in(&rtxn).unwrap();
        rtxn.commit().unwrap();
    }
    let after = docs_collection.explain_find(&query).unwrap();
    for row in after["per_shard"].as_array().unwrap() {
        assert_eq!(row["plan"]["index_used"], true, "{row}");
        assert_eq!(row["plan"]["access_path"], "index_scan", "{row}");
    }
    assert_eq!(docs_collection.find(&query).unwrap().len(), 1);
}

#[test]
fn sharded_create_index_partial_rebuild_reports_remaining_shards() {
    let _guard = SHARD_INDEX_FAILPOINT
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let options = ShardOptions {
        shards: 3,
        map_size: 64 * 1024 * 1024,
        ..Default::default()
    };
    let docs_collection = ShardedCollection::create(root.path(), "docs", options).unwrap();
    let mut by_shard: Vec<Vec<Value>> = vec![Vec::new(); 3];
    for i in 0..30 {
        let id = format!("partial-rebuild-{i:03}");
        let doc = json!({"_id": id, "v": i});
        let shard = docs_collection.shard_for(&id);
        by_shard[shard].push(doc.clone());
        docs_collection.insert_one(doc).unwrap();
    }
    for (shard, docs) in by_shard.iter().enumerate() {
        let c = docs_collection.collection(shard).unwrap();
        write_legacy_index_in(c.env(), "docs", "v", docs, false, false);
    }
    let spec = IndexSpec {
        fields: vec!["v".into()],
        name: "v".into(),
        directions: Vec::new(),
        unique: false,
        sparse: false,
        partial_filter_expression: None,
        include: Vec::new(),
        geo: false,
    };
    std::env::set_var("NONODB_SHARD_INDEX_FAIL_SHARD", "2");
    std::env::set_var("NONODB_SHARD_INDEX_FAIL_OP", "create_index");
    let error = docs_collection.create_index(&spec).unwrap_err();
    std::env::remove_var("NONODB_SHARD_INDEX_FAIL_SHARD");
    std::env::remove_var("NONODB_SHARD_INDEX_FAIL_OP");
    assert!(matches!(error, Error::ShardedUnsupported { .. }), "{error}");
    let text = error.to_string();
    assert!(text.contains("shard 2"), "{text}");
    assert!(text.contains("remains rebuilt"), "{text}");
    for shard in 0..3 {
        let defs = docs_collection
            .collection(shard)
            .unwrap()
            .list_index_defs()
            .unwrap();
        let def = defs.iter().find(|def| def.name() == "v").unwrap();
        if shard < 2 {
            assert_eq!(
                def.format, 6,
                "shard {shard} was rebuilt before the failure"
            );
        } else {
            assert_eq!(
                def.format, 5,
                "failed shard keeps its transactional old state"
            );
        }
    }
    docs_collection.create_index(&spec).unwrap();
    for shard in 0..3 {
        let c = docs_collection.collection(shard).unwrap();
        let defs = c.list_index_defs().unwrap();
        assert!(defs
            .iter()
            .find(|def| def.name() == "v")
            .unwrap()
            .current_format());
        let rtxn = c.env().read_txn().unwrap();
        c.verify_in(&rtxn).unwrap();
        rtxn.commit().unwrap();
    }
    assert_eq!(
        docs_collection
            .find(&FindQuery {
                filter: json!({"v": 7}),
                ..Default::default()
            })
            .unwrap()
            .len(),
        1
    );
}
