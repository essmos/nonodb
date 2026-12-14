//! Compare standard and columnar profiles on large nested/array/text documents.
//!
//! Usage:
//!   LARGE_JSON_DOCS=24 LARGE_JSON_TEXT_KB=64   cargo run --release -p nonodb-core --example large_json_bench
//!   LARGE_JSON_DOCS=24 LARGE_JSON_TEXT_KB=256  ...
//!   LARGE_JSON_DOCS=16 LARGE_JSON_TEXT_KB=900  ...
//!
//! The benchmark intentionally uses pseudo-random text (poor dictionary reuse)
//! and JSON arrays of objects, the two cases where columnar has the least room
//! for compression.

use std::time::{Duration, Instant};

use nonodb_core::{CollectionProfile, FindQuery, Store};
use serde_json::{json, Value};

fn pseudo_text(seed: u64, bytes: usize) -> String {
    let mut state = seed | 1;
    let mut text = String::with_capacity(bytes + 16);
    while text.len() < bytes {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let byte = b'!' + ((state >> 33) % 90) as u8;
        text.push(byte as char);
    }
    text
}

fn make_doc(id: &str, text_bytes: usize, variant: usize) -> Value {
    let events: Vec<Value> = (0..24usize)
        .map(|index| {
            json!({
                "kind": if index.is_multiple_of(3) { "purchase" } else { "view" },
                "amount": (index * 7 + variant) % 100,
                "attrs": {"source": format!("src-{variant}"), "nested": [index, index + 1]},
            })
        })
        .collect();
    let tags: Vec<Value> = (0..40)
        .map(|index| json!(format!("tag-{variant}-{}", index % 13)))
        .collect();
    let payload: Vec<Value> = (0..512)
        .map(|index| json!(((index * 17 + variant) % 1_000) as i64))
        .collect();
    json!({
        "_id": id,
        "slug": id,
        "tenant_id": "tenant-01",
        "meta": {
            "region": "eu-west",
            "geo": {"country": "PL", "city": "Warsaw", "point": {"lat": 52.2, "lon": 21.0}},
            "attrs": {"tier": variant % 3, "active": variant.is_multiple_of(2)},
        },
        "tags": tags,
        "events": events,
        "payload": payload,
        "body": pseudo_text(variant as u64 + 11, text_bytes),
        "tail": {"empty_object": {}, "empty_array": [], "null_value": null},
    })
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

struct Row {
    insert_ms: f64,
    insert_single_ms: f64,
    maintenance_ms: f64,
    point_ms: f64,
    scan_projected_ms: f64,
    nested_filter_ms: f64,
    aggregate_unwind_ms: f64,
    backup_ms: f64,
    reopen_ms: f64,
    data_bytes: u64,
    rows: usize,
}

fn collection<'a>(store: &'a Store, columnar: bool) -> nonodb_core::Collection<'a> {
    if columnar {
        store
            .create_columnar_collection("docs", &nonodb_core::columnar::Settings::default())
            .unwrap()
    } else {
        store
            .create_collection("docs", CollectionProfile::Standard)
            .unwrap()
    }
}

fn run(
    columnar: bool,
    docs: &[Value],
    work: &std::path::Path,
) -> Result<Row, Box<dyn std::error::Error>> {
    let store = Store::open_with_map_size(work.join("store"), 2usize * 1024 * 1024 * 1024)?;
    let coll = collection(&store, columnar);
    let started = Instant::now();
    for chunk in docs.chunks(8) {
        let mut wtxn = store.write_txn()?;
        coll.insert_many_txn(&mut wtxn, chunk)?;
        wtxn.commit()?;
    }
    let insert_ms = ms(started.elapsed());

    let single = if columnar {
        store
            .create_columnar_collection("single_docs", &nonodb_core::columnar::Settings::default())
            .unwrap()
    } else {
        store
            .create_collection("single_docs", CollectionProfile::Standard)
            .unwrap()
    };
    let single_count = std::env::var("LARGE_JSON_SINGLE_DOCS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(16usize);
    let single_docs: Vec<&Value> = docs.iter().take(docs.len().min(single_count)).collect();
    let mut single_times = Vec::with_capacity(single_docs.len());
    for doc in &single_docs {
        let started = Instant::now();
        single.insert_one((*doc).clone()).unwrap();
        single_times.push(ms(started.elapsed()));
    }
    single_times.sort_by(f64::total_cmp);
    let insert_single_ms = single_times
        .get(single_times.len() / 2)
        .copied()
        .unwrap_or_default();

    let started = Instant::now();
    if columnar {
        store.seal_columnar("docs")?;
        store.compact_columnar("docs")?;
    }
    let maintenance_ms = ms(started.elapsed());

    let mut point_times = Vec::new();
    for doc in docs.iter().take(40) {
        let id = doc["_id"].as_str().unwrap();
        let started = Instant::now();
        assert!(coll.find_by_key(id)?.is_some());
        point_times.push(started.elapsed());
    }
    point_times.sort_unstable();
    let point_ms = ms(point_times[point_times.len() / 2]);

    let started = Instant::now();
    let projected = coll.find(&FindQuery {
        filter: json!({}),
        projection: Some(json!({"_id": 1, "tenant_id": 1, "meta.geo": 1})),
        ..Default::default()
    })?;
    assert_eq!(projected.len(), docs.len());
    let scan_projected_ms = ms(started.elapsed());

    let started = Instant::now();
    let filtered = coll.find(&FindQuery {
        filter: json!({
            "meta.geo.country": "PL",
            "events": {"$elemMatch": {"kind": "purchase", "amount": {"$gte": 20}}},
        }),
        projection: Some(json!({"_id": 1})),
        ..Default::default()
    })?;
    assert_eq!(filtered.len(), docs.len());
    let nested_filter_ms = ms(started.elapsed());

    let started = Instant::now();
    let grouped = coll.aggregate(&[
        json!({"$match": {"tenant_id": "tenant-01"}}),
        json!({"$unwind": "$events"}),
        json!({"$group": {"_id": "$events.kind", "n": {"$sum": 1}}}),
        json!({"$sort": {"_id": 1}}),
    ])?;
    assert_eq!(grouped.len(), 2);
    let aggregate_unwind_ms = ms(started.elapsed());

    let backup_path = work.join("backup.mdb");
    let started = Instant::now();
    store.copy_to_file(&backup_path, nonodb_core::heed::CompactionOption::Enabled)?;
    let backup_ms = ms(started.elapsed());
    let data_bytes = std::fs::metadata(&backup_path)?.len();
    drop(coll);
    drop(store);

    let backup_dir = work.join("backup-dir");
    std::fs::create_dir_all(&backup_dir)?;
    std::fs::rename(&backup_path, backup_dir.join("data.mdb"))?;
    let started = Instant::now();
    let restored = Store::open(&backup_dir)?;
    let restored_coll = restored.collection("docs")?;
    assert_eq!(restored_coll.count(&json!({}))?, docs.len());
    assert!(restored_coll.find_by_key("large-0")?.is_some());
    let reopen_ms = ms(started.elapsed());

    Ok(Row {
        insert_ms,
        insert_single_ms,
        maintenance_ms,
        point_ms,
        scan_projected_ms,
        nested_filter_ms,
        aggregate_unwind_ms,
        backup_ms,
        reopen_ms,
        data_bytes,
        rows: docs.len(),
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let count = std::env::var("LARGE_JSON_DOCS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(24usize);
    let text_kb = std::env::var("LARGE_JSON_TEXT_KB")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(256usize);
    let docs: Vec<Value> = (0..count)
        .map(|index| make_doc(&format!("large-{index}"), text_kb * 1024, index))
        .collect();
    let root = tempfile::tempdir()?;
    let std_work = root.path().join("standard");
    let col_work = root.path().join("columnar");
    std::fs::create_dir_all(&std_work)?;
    std::fs::create_dir_all(&col_work)?;
    let std = run(false, &docs, &std_work)?;
    let col = run(true, &docs, &col_work)?;

    println!("documents={count} text_kb={text_kb}");
    println!("| metric | standard | columnar | ratio |\n|---|---:|---:|---:|");
    macro_rules! row {
        ($name:literal, $field:ident, $unit:literal) => {
            println!(
                "| {} | {:.3} {} | {:.3} {} | {:.3} |",
                $name,
                std.$field,
                $unit,
                col.$field,
                $unit,
                col.$field / std.$field
            );
        };
    }
    row!("insert", insert_ms, "ms");
    row!("insert single p50", insert_single_ms, "ms");
    println!(
        "| maintenance | {:.3} ms | {:.3} ms | n/a |",
        std.maintenance_ms, col.maintenance_ms
    );
    row!("point read p50", point_ms, "ms");
    row!("projected scan", scan_projected_ms, "ms");
    row!("nested filter", nested_filter_ms, "ms");
    row!("aggregate unwind", aggregate_unwind_ms, "ms");
    row!("backup copy", backup_ms, "ms");
    row!("backup reopen", reopen_ms, "ms");
    println!(
        "| data bytes | {} | {} | {:.3} |",
        std.data_bytes,
        col.data_bytes,
        col.data_bytes as f64 / std.data_bytes as f64
    );
    println!("rows={}/{}", std.rows, col.rows);
    Ok(())
}
