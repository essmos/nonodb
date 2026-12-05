//! Read/write benchmark for a logical sharded collection.
//!
//! Usage: shard_bench <root> <name> [sample]
//!
//! Read path is the default. Set `SHARD_BENCH_WRITE=1` to append the write
//! section (only against a disposable copy) or `SHARD_BENCH_WRITE_ONLY=1` to
//! run only writes.

use std::time::{Duration, Instant};

use nonodb_core::shard::ShardedCollection;
use nonodb_core::{FindQuery, IndexSpec};
use serde_json::json;

fn ms(value: Duration) -> f64 {
    value.as_secs_f64() * 1000.0
}

fn env_flag(name: &str) -> bool {
    matches!(
        std::env::var(name).ok().as_deref(),
        Some("1" | "true" | "yes")
    )
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn p50_p95(mut samples: Vec<Duration>) -> (f64, f64) {
    samples.sort_unstable();
    if samples.is_empty() {
        return (0.0, 0.0);
    }
    (
        ms(samples[samples.len() / 2]),
        ms(samples[(samples.len() * 95) / 100]),
    )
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
    if env_flag("SHARD_BENCH_CREATE_INDEX") {
        let fields: Vec<String> = std::env::var("SHARD_BENCH_INDEX_FIELDS")
            .unwrap_or_else(|_| "status,ts".into())
            .split(',')
            .map(str::trim)
            .filter(|field| !field.is_empty())
            .map(str::to_string)
            .collect();
        let directions: Vec<i8> = std::env::var("SHARD_BENCH_INDEX_DIRECTIONS")
            .unwrap_or_else(|_| "1,-1".into())
            .split(',')
            .map(|value| value.trim().parse().unwrap_or(1))
            .collect();
        let spec = IndexSpec {
            name: std::env::var("SHARD_BENCH_INDEX_NAME")
                .unwrap_or_else(|_| format!("by_{}", fields.join("_"))),
            fields,
            directions,
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        };
        let started = Instant::now();
        docs.create_index(&spec)?;
        println!(
            "create_index name={} ms={:.3}",
            spec.name,
            ms(started.elapsed())
        );
    }
    if !env_flag("SHARD_BENCH_SKIP_STATS") {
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
    }

    let write_only = env_flag("SHARD_BENCH_WRITE_ONLY");
    let write = write_only || env_flag("SHARD_BENCH_WRITE");
    if !write_only {
        if !env_flag("SHARD_BENCH_SKIP_COUNT") {
            let started = Instant::now();
            let count = docs.count(&json!({}))?;
            println!("count={count} ms={:.3}", ms(started.elapsed()));
        }

        let find_runs: usize = std::env::var("SHARD_BENCH_FIND_RUNS")
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|runs| *runs > 0)
            .unwrap_or(5);
        let mut find_samples = Vec::with_capacity(find_runs);
        let mut ids = Vec::new();
        for _ in 0..find_runs {
            let started = Instant::now();
            let rows = docs.find(&FindQuery {
                filter: json!({}),
                limit: Some(sample),
                ..Default::default()
            })?;
            find_samples.push(started.elapsed());
            ids = rows
                .iter()
                .filter_map(|doc| doc["_id"].as_str().map(str::to_string))
                .collect();
        }
        find_samples.sort_unstable();
        println!(
            "find_limit_{} rows={} ms={:.3} p50={:.3} min={:.3} max={:.3} runs={}",
            sample,
            ids.len(),
            ms(find_samples[find_samples.len() / 2]),
            ms(find_samples[find_samples.len() / 2]),
            ms(find_samples[0]),
            ms(find_samples[find_samples.len() - 1]),
            find_runs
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

        if env_flag("SHARD_BENCH_SKIP_FILTER") {
            return Ok(());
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

        if env_flag("SHARD_BENCH_AGG") {
            let runs: usize = std::env::var("SHARD_BENCH_AGG_RUNS")
                .ok()
                .and_then(|value| value.parse().ok())
                .filter(|runs| *runs > 0)
                .unwrap_or(3);
            let mut samples = Vec::with_capacity(runs);
            let mut groups = 0;
            let total_docs = docs.count(&json!({})).unwrap_or(0).max(1);
            for _ in 0..runs {
                let started = Instant::now();
                let rows = docs.aggregate(&[
                    json!({"$match": {}}),
                    json!({"$group": {
                        "_id": "$status",
                        "n": {"$sum": 1},
                        "total": {"$sum": "$amount"},
                    }}),
                    json!({"$sort": {"_id": 1}}),
                    json!({"$limit": 10}),
                ])?;
                groups = rows.len();
                samples.push(started.elapsed());
            }
            samples.sort_unstable();
            let p50 = ms(samples[samples.len() / 2]);
            println!(
                "aggregate_group rows={} docs={} ms={:.3} p50={:.3} min={:.3} max={:.3} ns_doc={:.3} runs={}",
                groups,
                total_docs,
                p50,
                p50,
                ms(samples[0]),
                ms(samples[samples.len() - 1]),
                p50 * 1_000_000.0 / total_docs as f64,
                runs
            );
        }
    }

    if write {
        run_writes(&docs)?;
    }
    Ok(())
}

fn run_writes(docs: &ShardedCollection) -> Result<(), Box<dyn std::error::Error>> {
    let total = env_usize("SHARD_BENCH_WRITE_DOCS", 2_000);
    let batch = env_usize("SHARD_BENCH_WRITE_BATCH", 1_000).max(1);
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let payload = "x".repeat(env_usize("SHARD_BENCH_WRITE_PAYLOAD", 0));

    let mut single = Vec::with_capacity(total.min(200));
    let mut inserted = Vec::with_capacity(total);
    for i in 0..total.min(200) {
        let id = format!("perf-{stamp}-single-{i}");
        let started = Instant::now();
        docs.insert_one(json!({"_id": id, "perf": true, "n": i, "payload": payload}))?;
        single.push(started.elapsed());
        inserted.push(id);
    }
    let (single_p50, single_p95) = p50_p95(single);
    println!(
        "write_insert_single p50={single_p50:.3}ms p95={single_p95:.3}ms n={}",
        inserted.len()
    );

    let singles = inserted.len();
    let mut many = Vec::with_capacity(total.div_ceil(batch));
    let mut next = inserted.len();
    while next < total {
        let end = (next + batch).min(total);
        let rows: Vec<_> = (next..end)
            .map(|i| json!({"_id": format!("perf-{stamp}-batch-{i}"), "perf": true, "n": i, "payload": payload}))
            .collect();
        let started = Instant::now();
        let ids = docs.insert_many(&rows)?;
        many.push(started.elapsed());
        inserted.extend(ids);
        next = end;
    }
    let total_many: Duration = many.iter().sum();
    println!(
        "write_insert_many docs={} batches={} total_ms={:.3} per_batch_ms={:.3}",
        inserted.len().saturating_sub(singles),
        many.len(),
        ms(total_many),
        ms(total_many) / many.len().max(1) as f64
    );

    let update_n = inserted.len().min(200);
    let mut updates = Vec::with_capacity(update_n);
    for id in inserted.iter().take(update_n) {
        let started = Instant::now();
        let changed = docs.update(
            &json!({"_id": id}),
            &json!({"$set": {"perf_touched": true}}),
            false,
        )?;
        assert_eq!(changed, 1, "update missed {id}");
        updates.push(started.elapsed());
    }
    let (update_p50, update_p95) = p50_p95(updates);
    println!("write_update_single p50={update_p50:.3}ms p95={update_p95:.3}ms n={update_n}");

    let mut deletes = Vec::with_capacity(inserted.len());
    for id in &inserted {
        let started = Instant::now();
        let deleted = docs.delete(&json!({"_id": id}), false)?;
        assert_eq!(deleted, 1, "delete missed {id}");
        deletes.push(started.elapsed());
    }
    let (delete_p50, delete_p95) = p50_p95(deletes);
    println!(
        "write_delete_single p50={delete_p50:.3}ms p95={delete_p95:.3}ms n={}",
        inserted.len()
    );
    Ok(())
}
