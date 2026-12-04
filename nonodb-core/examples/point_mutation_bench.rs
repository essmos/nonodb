//! Point read/mutation comparison for standard and columnar profiles.
//!
//! Measures `find_by_key`, single update/delete, and multi update/delete on
//! small and large documents. Ratios are `columnar / standard`; lower is better.
//!
//! Usage:
//!   POINT_TEXT_KB=1   cargo run --release -p nonodb-core --example point_mutation_bench
//!   POINT_TEXT_KB=256 POINT_DOCS=64 POINT_GROUP_DOCS=20 \
//!     cargo run --release -p nonodb-core --example point_mutation_bench

use std::time::{Duration, Instant};

use nonodb_core::{CollectionProfile, Store};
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
    let events: Vec<Value> = (0..12usize)
        .map(|index| {
            json!({
                "kind": if index.is_multiple_of(3) { "purchase" } else { "view" },
                "amount": (index * 7 + variant) % 100,
                "attrs": {"source": format!("src-{variant}"), "nested": [index, index + 1]},
            })
        })
        .collect();
    let payload: Vec<Value> = (0..128)
        .map(|index| json!(((index * 17 + variant) % 1_000) as i64))
        .collect();
    json!({
        "_id": id,
        "slug": id,
        "tenant_id": "tenant-01",
        "meta": {
            "region": "eu-west",
            "geo": {"country": "PL", "city": "Warsaw"},
            "attrs": {"tier": variant % 3, "active": variant.is_multiple_of(2)},
        },
        "events": events,
        "payload": payload,
        "body": pseudo_text(variant as u64 + 11, text_bytes),
    })
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn p50(mut values: Vec<Duration>) -> f64 {
    values.sort_unstable();
    ms(values[values.len() / 2])
}

struct Row {
    find: f64,
    update_single: f64,
    update_nested_set: f64,
    update_nested_unset: f64,
    delete_single: f64,
    update_multi: f64,
    delete_multi: f64,
}

fn run(
    columnar: bool,
    text_kb: usize,
    docs_count: usize,
    groups: usize,
    group_docs: usize,
    work: &std::path::Path,
) -> Result<Row, Box<dyn std::error::Error>> {
    let store = Store::open_with_map_size(work.join("store"), 4usize * 1024 * 1024 * 1024)?;
    if columnar {
        store.create_columnar_collection("docs", &nonodb_core::columnar::Settings::default())?;
    } else {
        store.create_collection("docs", CollectionProfile::Standard)?;
    }
    store.set_collection_history("docs", 0)?;
    let coll = store.collection("docs")?;
    coll.create_index("status", false)?;
    let text_bytes = text_kb * 1024;
    let docs: Vec<Value> = (0..docs_count)
        .map(|index| make_doc(&format!("base-{index:08}"), text_bytes, index))
        .collect();
    let mut wtxn = store.write_txn()?;
    coll.insert_many_txn(&mut wtxn, &docs)?;
    wtxn.commit()?;
    if columnar {
        store.seal_columnar("docs")?;
        store.compact_columnar("docs")?;
    }

    let probe = docs_count.min(100);
    let mut times = Vec::with_capacity(probe);
    for index in 0..probe {
        let id = format!("base-{index:08}");
        let started = Instant::now();
        assert!(coll.find_by_key(&id)?.is_some());
        times.push(started.elapsed());
    }
    let find = p50(times);

    // Keep the updated and deleted rows disjoint so both medians describe an
    // independent single-row operation rather than a delete of the row that
    // was just rewritten in the previous phase.
    let single = (docs_count / 2).clamp(1, 50);
    let mut times = Vec::with_capacity(single);
    for index in 0..single {
        let filter = json!({"_id": format!("base-{index:08}")});
        let started = Instant::now();
        assert_eq!(
            coll.update(&filter, &json!({"$set": {"flag": true}}), false)?,
            1
        );
        times.push(started.elapsed());
    }
    let update_single = p50(times);

    // Dotted-path mutations on nested fields, disjoint from the top-level
    // update and delete rows above.
    let nested = (docs_count / 4).clamp(1, 25);
    let nested_start = single.min(docs_count.saturating_sub(2 * nested));
    let mut times = Vec::with_capacity(nested);
    for offset in 0..nested {
        let id = format!("base-{:08}", nested_start + offset);
        let filter = json!({"_id": id});
        let started = Instant::now();
        assert_eq!(
            coll.update(
                &filter,
                &json!({"$set": {"meta.attrs.tier": offset % 3}}),
                false,
            )?,
            1
        );
        times.push(started.elapsed());
    }
    let update_nested_set = p50(times);

    let mut times = Vec::with_capacity(nested);
    for offset in 0..nested {
        let id = format!("base-{:08}", nested_start + nested + offset);
        let filter = json!({"_id": id});
        let started = Instant::now();
        assert_eq!(
            coll.update(&filter, &json!({"$unset": {"meta.geo.city": ""}}), false)?,
            1
        );
        times.push(started.elapsed());
    }
    let update_nested_unset = p50(times);

    let mut times = Vec::with_capacity(single);
    for index in (docs_count.saturating_sub(single))..docs_count {
        let filter = json!({"_id": format!("base-{index:08}")});
        let started = Instant::now();
        assert_eq!(coll.delete(&filter, false)?, 1);
        times.push(started.elapsed());
    }
    let delete_single = p50(times);

    let mut update_times = Vec::with_capacity(groups);
    let mut delete_times = Vec::with_capacity(groups);
    for group in 0..groups {
        let status = format!("multi-{group}");
        let group_values: Vec<Value> = (0..group_docs)
            .map(|index| {
                let mut doc = make_doc(&format!("multi-{group}-{index:08}"), text_bytes, index);
                doc["status"] = Value::String(status.clone());
                doc
            })
            .collect();
        let mut wtxn = store.write_txn()?;
        coll.insert_many_txn(&mut wtxn, &group_values)?;
        wtxn.commit()?;
        if columnar {
            store.seal_columnar("docs")?;
            store.compact_columnar("docs")?;
        }

        let filter = json!({"status": status});
        let started = Instant::now();
        assert_eq!(
            coll.update(&filter, &json!({"$inc": {"n": 1}}), true)?,
            group_docs
        );
        update_times.push(started.elapsed());

        let started = Instant::now();
        assert_eq!(coll.delete(&filter, true)?, group_docs);
        delete_times.push(started.elapsed());
    }

    Ok(Row {
        find,
        update_single,
        update_nested_set,
        update_nested_unset,
        delete_single,
        update_multi: p50(update_times),
        delete_multi: p50(delete_times),
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let text_kb = std::env::var("POINT_TEXT_KB")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(1usize);
    let docs_count = std::env::var("POINT_DOCS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(200usize);
    let groups = std::env::var("POINT_GROUPS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(5usize);
    let group_docs = std::env::var("POINT_GROUP_DOCS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(100usize);

    let root = tempfile::tempdir()?;
    let std_work = root.path().join("std");
    let col_work = root.path().join("col");
    std::fs::create_dir_all(&std_work)?;
    std::fs::create_dir_all(&col_work)?;
    let std = run(false, text_kb, docs_count, groups, group_docs, &std_work)?;
    let col = run(true, text_kb, docs_count, groups, group_docs, &col_work)?;

    println!("text_kb={text_kb} docs={docs_count} groups={groups} group_docs={group_docs}");
    println!("| metric | standard | columnar | ratio |\n|---|---:|---:|---:|");
    macro_rules! row {
        ($name:literal, $field:ident) => {
            println!(
                "| {} | {:.3} ms | {:.3} ms | {:.3} |",
                $name,
                std.$field,
                col.$field,
                col.$field / std.$field
            );
        };
    }
    row!("find_by_key p50", find);
    row!("update single p50", update_single);
    row!("update nested $set p50", update_nested_set);
    row!("update nested $unset p50", update_nested_unset);
    row!("delete single p50", delete_single);
    row!("update multi p50", update_multi);
    row!("delete multi p50", delete_multi);
    Ok(())
}
