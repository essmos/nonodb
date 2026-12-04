//! Import a JSONL/JSONL.gz document file into a standard or columnar collection.
//!
//! Usage:
//!   TARGET_PROFILE=standard|columnar \
//!   cargo run --release -p nonodb-core --example import_jsonl -- \
//!     <data-dir> <collection> <documents.jsonl[.gz]> [batch]

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::time::Instant;

use flate2::read::GzDecoder;
use nonodb_core::columnar::Settings as ColumnarSettings;
use nonodb_core::{CollectionProfile, Store};
use serde_json::Value;

fn opener(path: &str) -> Result<Box<dyn BufRead>, Box<dyn std::error::Error>> {
    let file = File::open(path)?;
    if path.ends_with(".gz") {
        Ok(Box::new(BufReader::with_capacity(
            1 << 20,
            GzDecoder::new(file),
        )))
    } else {
        Ok(Box::new(BufReader::with_capacity(1 << 20, file)))
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let dir = args
        .get(1)
        .ok_or("usage: <data-dir> <collection> <documents.jsonl[.gz]> [batch]")?;
    let name = args.get(2).ok_or("missing collection")?;
    let source = args.get(3).ok_or("missing documents path")?;
    let batch: usize = args
        .get(4)
        .map(|value| value.parse())
        .transpose()?
        .unwrap_or(2_000);
    let profile = std::env::var("TARGET_PROFILE").unwrap_or_else(|_| "columnar".to_string());
    let map_size = std::env::var("NONODB_MAP_SIZE")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(32usize * 1024 * 1024 * 1024);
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
    let copies: usize = std::env::var("IMPORT_COPIES")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(1);
    let id_suffix = std::env::var("IMPORT_ID_SUFFIX").unwrap_or_default();
    let limit: usize = std::env::var("IMPORT_LIMIT")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(usize::MAX);
    let mut rows: Vec<Value> = Vec::with_capacity(batch);
    let mut written = 0usize;
    let mut skipped = 0usize;
    'copies: for copy in 0..copies {
        let mut reader = opener(source)?;
        let mut line = String::with_capacity(8 * 1024);
        loop {
            line.clear();
            if reader.read_line(&mut line)? == 0 {
                break;
            }
            if line.trim().is_empty() {
                continue;
            }
            let mut doc: Value = match serde_json::from_str(&line) {
                Ok(value) => value,
                Err(_) => {
                    skipped += 1;
                    continue;
                }
            };
            let Some(base_id) = doc.get("_id").and_then(Value::as_str) else {
                skipped += 1;
                continue;
            };
            if copy > 0 || !id_suffix.is_empty() {
                let copy_suffix = if copy > 0 {
                    format!("-c{copy:02}")
                } else {
                    String::new()
                };
                doc["_id"] = Value::String(format!("{base_id}{id_suffix}{copy_suffix}"));
            }
            rows.push(doc);
            if rows.len() >= batch {
                let mut wtxn = store.write_txn_unsynced()?;
                let tx_coll = store.collection_in(&mut wtxn, name)?;
                tx_coll.insert_many_txn(&mut wtxn, &rows)?;
                wtxn.commit_unsynced()?;
                written += rows.len();
                rows.clear();
                if written >= limit {
                    break 'copies;
                }
                if written % 1_000_000 < batch {
                    store.force_sync()?;
                    let elapsed = started.elapsed().as_secs_f64();
                    eprintln!(
                        "imported {written} docs in {elapsed:.1}s ({:.0} docs/s)",
                        written as f64 / elapsed
                    );
                }
            }
        }
    }
    if !rows.is_empty() {
        let mut wtxn = store.write_txn_unsynced()?;
        let tx_coll = store.collection_in(&mut wtxn, name)?;
        tx_coll.insert_many_txn(&mut wtxn, &rows)?;
        wtxn.commit_unsynced()?;
        written += rows.len();
    }
    store.force_sync()?;
    let elapsed = started.elapsed().as_secs_f64();
    let txn = store.read_txn()?;
    let stats = coll.storage_stats(&txn)?;
    println!(
        "done: {written} docs in {elapsed:.1}s ({:.0} docs/s), skipped={skipped}, rows={} data_bytes={} id_bytes={} index_bytes={} logical_bytes={}",
        written as f64 / elapsed,
        stats.records,
        stats.data_bytes,
        stats.id_bytes,
        stats.index_bytes,
        stats.logical_bytes
    );
    Ok(())
}
