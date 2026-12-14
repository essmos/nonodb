//! Import JSONL/JSONL.gz into a logical sharded columnar collection.
//!
//! Usage:
//!   TARGET_PROFILE is ignored; this example always creates columnar shards.
//!   SHARD_COUNT=10 NONODB_COLUMNAR_TRUSTED=1 \
//!     shard_import <root> <name> <documents.jsonl[.gz]> [batch] [copies]

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::time::Instant;

use flate2::read::GzDecoder;
use nonodb_core::shard::{ShardKey, ShardOptions, ShardedCollection};
use serde_json::{json, Value};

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
    let root = args
        .get(1)
        .ok_or("usage: <root> <name> <source> [batch] [copies]")?;
    let name = args.get(2).ok_or("missing collection name")?;
    let source = args.get(3).ok_or("missing documents path")?;
    let batch: usize = args
        .get(4)
        .map(|value| value.parse())
        .transpose()?
        .unwrap_or(50_000);
    let copies: usize = args
        .get(5)
        .map(|value| value.parse())
        .transpose()?
        .unwrap_or(10);
    let shards: usize = std::env::var("SHARD_COUNT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(10);
    let map_size = std::env::var("NONODB_MAP_SIZE")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(32usize * 1024 * 1024 * 1024);
    let limit: Option<usize> = std::env::var("IMPORT_LIMIT")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0);
    let compact = std::env::var("IMPORT_COMPACT")
        .ok()
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"));
    let shard_key = match std::env::var("SHARD_KEY").as_deref() {
        Ok("suffix") => ShardKey::Suffix,
        _ => ShardKey::Hash,
    };

    let collection_root = std::path::Path::new(root);
    let catalog = collection_root.join(name).join("catalog.json");
    let collection = if catalog.exists() {
        ShardedCollection::open(collection_root, name)?
    } else {
        ShardedCollection::create(
            collection_root,
            name,
            ShardOptions {
                shards,
                map_size,
                key: shard_key,
                ..Default::default()
            },
        )?
    };

    let manifest_path = collection.root().join("import-manifest.json");
    let mut manifest: Value = if manifest_path.exists() {
        serde_json::from_slice(&std::fs::read(&manifest_path)?)?
    } else {
        json!({
            "source": source,
            "copies": copies,
            "docs": 0,
            "status": "running",
        })
    };
    if manifest["status"].as_str() == Some("complete") {
        println!("import already complete: {}", manifest_path.display());
        return Ok(());
    }
    let id_suffix = std::env::var("IMPORT_ID_SUFFIX").unwrap_or_default();
    if let Some(pending) = manifest.get("pending").cloned() {
        let start = pending["start"].as_u64().unwrap_or(0) as usize;
        let count = pending["count"].as_u64().unwrap_or(0) as usize;
        let current = collection.count(&json!({}))?;
        eprintln!("repairing pending batch start={start} count={count} collection_count={current}");
        let committed = current >= start.saturating_add(count);
        let not_committed = current == start;
        if !committed && !not_committed {
            return Err(format!(
                "pending batch is partial (start={start}, count={count}, collection={current});                  refusing unsafe resume"
            )
            .into());
        }
        manifest["docs"] = json!(if committed { start + count } else { start });
        manifest["pending"] = Value::Null;
        std::fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;
    }
    let already: usize = manifest["docs"].as_u64().unwrap_or(0) as usize;

    let started = Instant::now();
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
            if written < already {
                written += 1;
                continue;
            }
            if limit.is_some_and(|limit| written >= limit) {
                break 'copies;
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
            let suffix = if copy > 0 {
                format!("{id_suffix}-c{copy:02}")
            } else {
                id_suffix.clone()
            };
            if !suffix.is_empty() {
                doc["_id"] = Value::String(format!("{base_id}{suffix}"));
            }
            rows.push(doc);
            if rows.len() >= batch {
                nonodb_core::memory::check_estimate(
                    "shard_import_batch",
                    (rows.len() as u64).saturating_mul(4096),
                )?;
                manifest["pending"] = json!({"start": written, "count": rows.len()});
                std::fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;
                collection.insert_many(&rows)?;
                written += rows.len();
                rows.clear();
                manifest["docs"] = json!(written);
                manifest["pending"] = Value::Null;
                std::fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;
                if written % 1_000_000 < batch {
                    let elapsed = started.elapsed().as_secs_f64();
                    eprintln!(
                        "imported {written} docs in {elapsed:.1}s ({:.0} docs/s)",
                        written as f64 / elapsed
                    );
                }
                if limit.is_some_and(|limit| written >= limit) {
                    break 'copies;
                }
            }
        }
    }
    if !rows.is_empty() {
        manifest["pending"] = json!({"start": written, "count": rows.len()});
        std::fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;
        collection.insert_many(&rows)?;
        written += rows.len();
        manifest["docs"] = json!(written);
        manifest["pending"] = Value::Null;
        std::fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;
    }
    if compact {
        eprintln!("sealing shards...");
        collection.seal()?;
        eprintln!("compacting shards serially...");
        collection.compact()?;
    }
    let elapsed = started.elapsed().as_secs_f64();
    let count = collection.count(&json!({}))?;
    manifest["docs"] = json!(count);
    manifest["status"] = json!("complete");
    manifest["elapsed_seconds"] = json!(elapsed);
    manifest["compacted"] = json!(compact);
    manifest["finished_unix"] = json!(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_secs())
        .unwrap_or(0));
    std::fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;
    println!(
        "done: written={written} skipped={skipped} count={count} shards={} elapsed={elapsed:.1}s",
        collection.shard_count()
    );
    Ok(())
}
