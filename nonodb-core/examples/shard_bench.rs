//! Read benchmark for a logical sharded collection.
//!
//! Usage: shard_bench <root> <name> [sample>

use std::time::{Duration, Instant};

use nonodb_core::shard::ShardedCollection;
use nonodb_core::FindQuery;
use serde_json::json;

fn ms(value: Duration) -> f64 {
    value.as_secs_f64() * 1000.0
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let root = args.get(1).ok_or("usage: <root> <name> [sample]")?;
    let name = args.get(2).ok_or("missing collection")?;
    let sample: usize = args
        .get(3)
        .map(|value| value.parse())
        .transpose()?
        .unwrap_or(2_000);
    let docs = ShardedCollection::open(root, name)?;
    let stats = docs.stats()?;
    println!(
        "stats shards={} rows={} buckets={} data_bytes={} id_bytes={} open_bytes={} sealed_bytes={}",
        stats.shards,
        stats.rows,
        stats.buckets,
        stats.data_bytes,
        stats.id_bytes,
        stats.open_bytes,
        stats.sealed_bytes
    );

    let started = Instant::now();
    let count = docs.count(&json!({}))?;
    println!("count={count} ms={:.3}", ms(started.elapsed()));

    let started = Instant::now();
    let rows = docs.find(&FindQuery {
        filter: json!({}),
        limit: Some(sample),
        ..Default::default()
    })?;
    let ids: Vec<String> = rows
        .iter()
        .filter_map(|doc| doc["_id"].as_str().map(str::to_string))
        .collect();
    println!(
        "find_limit_{} rows={} ms={:.3}",
        sample,
        ids.len(),
        ms(started.elapsed())
    );
    let mut points = Vec::with_capacity(sample.min(ids.len()));
    for id in ids.iter().take(sample) {
        let started = Instant::now();
        assert!(docs.find_by_key(id)?.is_some(), "missing {id}");
        points.push(started.elapsed());
    }
    points.sort_unstable();
    if !points.is_empty() {
        println!(
            "point p50={:.3}ms p95={:.3}ms n={}",
            ms(points[points.len() / 2]),
            ms(points[(points.len() * 95) / 100]),
            points.len()
        );
    }

    let filter = std::env::var("SHARD_BENCH_FILTER")
        .ok()
        .and_then(|value| serde_json::from_str(&value).ok())
        .unwrap_or_else(|| json!({"status": "paid"}));
    let started = Instant::now();
    let rows = docs.find(&FindQuery {
        filter,
        sort: vec![("ts".into(), -1)],
        limit: Some(100),
        ..Default::default()
    })?;
    println!(
        "find_filter_sort rows={} ms={:.3}",
        rows.len(),
        ms(started.elapsed())
    );
    Ok(())
}
