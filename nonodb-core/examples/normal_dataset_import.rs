//! Generate the canonical analytics documents used by `columnar_bench` into a
//! persistent collection, without keeping the dataset in memory.
//!
//! Usage:
//!   TARGET_PROFILE=standard|columnar \
//!   cargo run --release -p nonodb-core --example normal_dataset_import -- \
//!     <data-dir> <collection> [docs] [batch]

use std::time::Instant;

use nonodb_core::columnar::Settings as ColumnarSettings;
use nonodb_core::{CollectionProfile, Store};
use serde_json::{json, Value};

fn doc(index: usize) -> Value {
    json!({
        "_id": format!("id-{index:08}"),
        "ts": 1_700_000_000_000i64 + index as i64,
        "user": format!("user-{}", index % 10_000),
        "region": (["eu", "us", "apac"][index % 3]),
        "status": (["new", "paid", "shipped", "closed"][index % 4]),
        "amount": (index as f64) / 7.0,
        "qty": index % 97,
        "flag": index.is_multiple_of(2),
        "tags": [index % 5, (index + 1) % 5],
        "nested": {"a": index % 1000, "b": format!("txt-{}", index % 500)},
    })
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    std::env::set_var("NONODB_COLUMNAR_COMPACT_BATCH", "1");
    let args: Vec<String> = std::env::args().collect();
    let dir = args
        .get(1)
        .ok_or("usage: <data-dir> <collection> [docs] [batch]")?;
    let name = args.get(2).map(String::as_str).unwrap_or("docs");
    let docs: usize = args
        .get(3)
        .map(|value| value.parse())
        .transpose()?
        .unwrap_or(100_000_000);
    let batch: usize = args
        .get(4)
        .map(|value| value.parse())
        .transpose()?
        .unwrap_or(1_000);
    let profile = std::env::var("TARGET_PROFILE").unwrap_or_else(|_| "columnar".to_string());
    let map_size = std::env::var("NONODB_MAP_SIZE")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(64usize * 1024 * 1024 * 1024);
    let store = Store::open_with_map_size(dir, map_size)?;
    if store.collections()?.iter().any(|existing| existing == name) {
        return Err(format!("collection {name} already exists").into());
    }
    let coll = if profile == "standard" {
        store.create_collection(name, CollectionProfile::Standard)?
    } else if profile == "columnar" {
        store.create_columnar_collection(name, &ColumnarSettings::default())?
    } else {
        return Err(format!("unknown TARGET_PROFILE={profile}").into());
    };

    let started = Instant::now();
    let mut written = 0usize;
    while written < docs {
        let end = (written + batch).min(docs);
        let rows: Vec<Value> = (written..end).map(doc).collect();
        let mut wtxn = store.write_txn_unsynced()?;
        let tx_coll = store.collection_in(&mut wtxn, name)?;
        tx_coll.insert_many_txn(&mut wtxn, &rows)?;
        wtxn.commit_unsynced()?;
        written = end;
        if written % 1_000_000 < batch {
            store.force_sync()?;
            let elapsed = started.elapsed().as_secs_f64();
            eprintln!(
                "imported {written} docs in {elapsed:.1}s ({:.0} docs/s)",
                written as f64 / elapsed
            );
        }
    }
    store.force_sync()?;
    let elapsed = started.elapsed().as_secs_f64();
    let txn = store.read_txn()?;
    let stats = coll.storage_stats(&txn)?;
    println!(
        "done: {written} docs in {elapsed:.1}s ({:.0} docs/s), rows={} data_bytes={} id_bytes={} index_bytes={}",
        written as f64 / elapsed,
        stats.records,
        stats.data_bytes,
        stats.id_bytes,
        stats.index_bytes
    );
    Ok(())
}
