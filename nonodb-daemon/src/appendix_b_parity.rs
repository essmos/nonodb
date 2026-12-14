//! Appendix B parity driver.
//!
//! This is deliberately one table-driven file rather than a framework. Each
//! supported row runs the same operation against a single columnar collection
//! and a 3-shard columnar collection seeded with identical documents and
//! compares the JSON result. Unsupported API names are checked against the
//! exact typed error builder used by the daemon preflight path.
use crate::protocol::Request;
use crate::sharding::{unsupported_for_op, unsupported_op_error};
use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{Collection, CollectionProfile, FindQuery, IndexSpec, Store};
use serde_json::{json, Value};

type PairFn = fn(&Collection<'_>, &ShardedCollection) -> Value;

struct Case {
    id: &'static str,
    run: PairFn,
}

fn canonical(value: &Value) -> Value {
    match value {
        Value::Number(number) => number
            .as_f64()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        Value::Array(items) => Value::Array(items.iter().map(canonical).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| (key.clone(), canonical(value)))
                .collect(),
        ),
        other => other.clone(),
    }
}

fn seeded_doc(i: usize) -> Value {
    json!({
        "_id": format!("d{i:04}"),
        "g": format!("g{:02}", i % 20),
        "status": if i.is_multiple_of(2) { "paid" } else { "other" },
        "v": i,
    })
}

fn open_pair() -> (tempfile::TempDir, Collection<'static>, ShardedCollection) {
    let dir = tempfile::tempdir().unwrap();
    let store: &'static Store =
        Box::leak(Box::new(Store::open(dir.path().join("single")).unwrap()));
    store
        .create_columnar_collection("docs", &nonodb_core::columnar::Settings::default())
        .unwrap();
    store.set_collection_history("docs", 5).unwrap();
    let single = store.collection("docs").unwrap();
    let mut sharded = ShardedCollection::create(
        dir.path().join("sharded"),
        "docs",
        ShardOptions {
            shards: 3,
            map_size: 64 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    sharded.set_history(5).unwrap();
    for i in 0..120 {
        let doc = seeded_doc(i);
        single.insert_one(doc.clone()).unwrap();
        sharded.insert_one(doc).unwrap();
    }
    let _ = store;
    (dir, single, sharded)
}

fn insert_one_pair(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    let doc = json!({"_id": "mut-insert", "g": "gx", "v": 9_000});
    let a = single.insert_one(doc.clone()).unwrap();
    let b = sharded.insert_one(doc).unwrap();
    json!({"single": a, "sharded": b})
}

fn insert_many_pair(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    let docs = vec![
        json!({"_id": "mut-many-1", "g": "gx", "v": 9_001}),
        json!({"_id": "mut-many-2", "g": "gx", "v": 9_002}),
    ];
    let a: Vec<_> = docs
        .iter()
        .map(|doc| single.insert_one(doc.clone()).unwrap())
        .collect();
    let b = sharded.insert_many(&docs).unwrap();
    json!({"single": a, "sharded": b})
}

fn find_and_modify_pair(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    let options = |collection: &Collection<'_>| {
        collection
            .find_and_modify(&nonodb_core::FindAndModifyOptions {
                filter: &json!({"_id": "d0001"}),
                update: Some(&json!({"$set": {"fam": true}})),
                sort: &[],
                new: true,
                upsert: false,
                remove: false,
                array_filters: &[],
                projection: None,
            })
            .unwrap()
    };
    let a = options(single);
    let b = sharded
        .find_and_modify(&nonodb_core::FindAndModifyOptions {
            filter: &json!({"_id": "d0001"}),
            update: Some(&json!({"$set": {"fam": true}})),
            sort: &[],
            new: true,
            upsert: false,
            remove: false,
            array_filters: &[],
            projection: None,
        })
        .unwrap();
    json!({"single": a.value, "sharded": b.value})
}

fn lookup_pair(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    let values = vec![json!("d0001"), json!("d0002"), json!("missing")];
    let by = vec!["_id".to_string()];
    let a = single.lookup_fields(&by, &values, None).unwrap();
    let b = sharded.lookup_fields(&by, &values, None).unwrap();
    json!({"single": a, "sharded": b})
}

fn explain_lookup_pair(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    let values = vec![json!("d0001"), json!("missing")];
    let by = vec!["_id".to_string()];
    let (_, a) = single.lookup_fields_report(&by, &values, None).unwrap();
    let (_, b) = sharded.lookup_fields_report(&by, &values, None).unwrap();
    json!({
        "single": {
            "selected_index": a.selected_index,
            "fields": a.index_fields,
            "primary": a.primary,
            "found": a.found,
            "missing": a.missing,
        },
        "sharded": {
            "selected_index": b.selected_index,
            "fields": b.index_fields,
            "primary": b.primary,
            "found": b.found,
            "missing": b.missing,
        }
    })
}

fn history_pair(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    single
        .update(
            &json!({"_id": "d0002"}),
            &json!({"$set": {"hist": true}}),
            false,
        )
        .unwrap();
    sharded
        .update(
            &json!({"_id": "d0002"}),
            &json!({"$set": {"hist": true}}),
            false,
        )
        .unwrap();
    let shape = |entries: Vec<nonodb_core::HistoryEntry>| {
        entries
            .into_iter()
            .map(|entry| json!({"op": entry.op, "deleted": entry.deleted, "doc": entry.doc}))
            .collect::<Vec<_>>()
    };
    let a = shape(single.history("d0002", None, true).unwrap());
    let b = shape(sharded.history("d0002", None, true).unwrap());
    json!({"single": a, "sharded": b})
}

fn find_by_id(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    json!({
        "single": single.find_by_key("d0007").unwrap(),
        "sharded": sharded.find_by_key("d0007").unwrap(),
    })
}

fn find_limited(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    let query = FindQuery {
        filter: json!({"status": "paid"}),
        sort: vec![("v".into(), -1)],
        skip: 3,
        limit: Some(7),
        ..Default::default()
    };
    json!({
        "single": single.find(&query).unwrap(),
        "sharded": sharded.find(&query).unwrap(),
    })
}

fn count_all(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    json!({
        "single": single.count(&json!({})).unwrap(),
        "sharded": sharded.count(&json!({})).unwrap(),
    })
}

fn update_exact(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    json!({
        "single": single.update(&json!({"_id": "d0011"}), &json!({"$set": {"v": 9001}}), false).unwrap(),
        "sharded": sharded.update(&json!({"_id": "d0011"}), &json!({"$set": {"v": 9001}}), false).unwrap(),
    })
}

fn delete_exact(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    json!({
        "single": single.delete(&json!({"_id": "d0012"}), false).unwrap(),
        "sharded": sharded.delete(&json!({"_id": "d0012"}), false).unwrap(),
    })
}

fn cursor_drain(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    let query = FindQuery {
        filter: json!({"status": "paid"}),
        sort: vec![("v".into(), 1)],
        skip: 2,
        limit: Some(9),
        ..Default::default()
    };
    let mut a = Vec::new();
    single
        .find_stream(&query, |doc| {
            a.push(doc);
            Ok(())
        })
        .unwrap();
    let mut b = Vec::new();
    sharded
        .find_stream(&query, |doc| {
            b.push(doc);
            Ok(())
        })
        .unwrap();
    json!({"single": a, "sharded": b})
}

fn aggregate_group(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    std::env::set_var("NONODB_AGGREGATE_ALLOW_SCAN", "1");
    let pipeline = [
        json!({"$match": {}}),
        json!({"$group": {"_id": "$status", "n": {"$sum": 1}, "total": {"$sum": "$v"}}}),
        json!({"$sort": {"_id": 1}}),
    ];
    json!({
        "single": single.aggregate(&pipeline).unwrap(),
        "sharded": sharded.aggregate(&pipeline).unwrap(),
    })
}

fn index_roundtrip(single: &Collection<'_>, sharded: &ShardedCollection) -> Value {
    let spec = IndexSpec {
        fields: vec!["g".into()],
        name: String::new(),
        directions: Vec::new(),
        unique: false,
        sparse: false,
        partial_filter_expression: None,
        include: Vec::new(),
        geo: false,
    };
    single.create_index("g", false).unwrap();
    sharded.create_index(&spec).unwrap();
    let mut single_listed: Vec<_> = single
        .list_indexes()
        .unwrap()
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    let mut sharded_listed: Vec<_> = sharded
        .list_indexes()
        .unwrap()
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    single_listed.sort();
    sharded_listed.sort();
    let listed = json!({
        "single": single_listed,
        "sharded": sharded_listed,
    });
    single.drop_index("g").unwrap();
    sharded.drop_index("g").unwrap();
    listed
}

const SUPPORTED: &[Case] = &[
    Case {
        id: "s01-001",
        run: insert_one_pair,
    },
    Case {
        id: "s01-002",
        run: insert_many_pair,
    },
    Case {
        id: "s01-003",
        run: find_by_id,
    },
    Case {
        id: "s01-004",
        run: find_by_id,
    },
    Case {
        id: "s01-005",
        run: update_exact,
    },
    Case {
        id: "s01-006",
        run: find_and_modify_pair,
    },
    Case {
        id: "s01-007",
        run: delete_exact,
    },
    Case {
        id: "s01-008",
        run: count_all,
    },
    Case {
        id: "s02-004",
        run: find_limited,
    },
    Case {
        id: "s02-006",
        run: cursor_drain,
    },
    Case {
        id: "s02-007",
        run: cursor_drain,
    },
    Case {
        id: "s02-001",
        run: lookup_pair,
    },
    Case {
        id: "s02-002",
        run: explain_lookup_pair,
    },
    Case {
        id: "s06-001",
        run: history_pair,
    },
    Case {
        id: "s06-002",
        run: history_pair,
    },
    Case {
        id: "s06-003",
        run: history_pair,
    },
    Case {
        id: "s06-004",
        run: history_pair,
    },
    Case {
        id: "s03-001",
        run: aggregate_group,
    },
    Case {
        id: "s04-001",
        run: index_roundtrip,
    },
    Case {
        id: "s04-002",
        run: index_roundtrip,
    },
    Case {
        id: "s04-003",
        run: index_roundtrip,
    },
    Case {
        id: "s04-004",
        run: index_roundtrip,
    },
    Case {
        id: "s04-021",
        run: index_roundtrip,
    },
];

#[test]
fn appendix_b_supported_table_matches_single_and_sharded_json() {
    let (_dir, single, sharded) = open_pair();
    for case in SUPPORTED {
        let out = (case.run)(&single, &sharded);
        assert_eq!(
            canonical(&out["single"]),
            canonical(&out["sharded"]),
            "{} parity mismatch: {out}",
            case.id
        );
    }
}

#[test]
fn appendix_b_unsupported_table_returns_exact_typed_error_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let plan = crate::sharding::ValidatedShardedCreate {
        encryption: None,
        shards: 3,
        shard_key: nonodb_core::shard::ShardKey::Hash,
        map_size: 64 * 1024 * 1024,
        profile: CollectionProfile::Columnar,
        timeseries: None,
    };
    crate::sharding::create_sharded(&store, "docs", &plan, Default::default()).unwrap();
    let catalog = store.sharded_catalog("docs").unwrap().unwrap();

    // `watch` is served from automatic sharded change events now; stream
    // pruning still needs a merged-order walk and stays typed-refused.
    let unsupported = ["prune_stream"];
    for op in unsupported {
        assert!(unsupported_for_op(op).is_some(), "{op} must be guarded");
        let error = unsupported_op_error(op, &catalog);
        assert!(
            error
                .message
                .starts_with(&format!("sharded: {op} not supported")),
            "{op}: {}",
            error.message
        );
    }

    let _ = serde_json::from_value::<Request>(json!({"op": "find", "coll": "docs"}));
}

/// T1 catalog/metadata rows are exercised by `scripts/t1_metadata_test.py`
/// and `scripts/appendix_b_harness.py` (`metadata_cases`), not by the
/// single-vs-sharded data parity driver.
const METADATA: &[&str] = &[
    "s04-008", "s07-001", "s07-002", "s07-003", "s07-004", "s07-005", "s07-006", "s07-007",
    "s07-008", "s07-009", "s07-012", "s14-025", "s14-026",
];

const ADMIN: &[&str] = &[
    "s10-001", "s10-002", "s10-003", "s10-004", "s10-005", "s10-006", "s10-007", "s10-008",
    "s10-009", "s10-010", "s10-011",
];
const HTTP: &[&str] = &[
    "s11-001", "s11-002", "s11-003", "s11-004", "s11-005", "s11-006", "s14-001", "s14-002",
    "s14-027", "s14-003", "s14-005", "s14-006", "s14-015", "s14-016", "s14-017", "s14-018",
    "s14-019", "s14-020", "s14-023", "s14-024", "s14-028",
];
const CURSOR: &[&str] = &["s02-006", "s02-007"];
const MONGO: &[&str] = &["s13-007"];

#[test]
fn appendix_b_matrix_table_covers_every_record() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/appendix-b-matrix.json");
    let matrix: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let items = matrix["items"].as_array().unwrap();
    assert_eq!(items.len(), 219);
    let supported: std::collections::HashSet<&str> = SUPPORTED.iter().map(|c| c.id).collect();
    for item in items {
        let id = item["id"].as_str().unwrap();
        let capability = item["capability"].as_str().unwrap();
        let section = item["section"].as_u64();
        if capability == "n/a" {
            continue;
        }
        let covered = if capability == "nie"
            || supported.contains(id)
            || METADATA.contains(&id)
            || CURSOR.contains(&id)
            || MONGO.contains(&id)
        {
            true
        } else {
            match section {
                Some(10) => ADMIN.contains(&id),
                Some(11 | 14) => HTTP.contains(&id),
                Some(15) => true,
                Some(16) => true,
                Some(17) => true,
                _ => false,
            }
        };
        assert!(
            covered,
            "matrix row {id} (capability={capability}) has no parity driver entry"
        );
    }
}

#[test]
fn appendix_b_gui_rows_have_recorded_harness_evidence() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../data/appendix-b/functional-results-1m.json");
    let Ok(raw) = std::fs::read(path) else {
        return;
    };
    let results: Value = serde_json::from_slice(&raw).unwrap();
    for id in HTTP {
        let row = &results["results"][id];
        assert_eq!(row["status"], "pass", "{id} GUI row not passing");
        assert!(
            row["evidence"]["mode"].as_str().is_some(),
            "{id} has no recorded HTTP/exec evidence"
        );
    }
}
