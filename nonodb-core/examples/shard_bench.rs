//! Read/write benchmark for a logical sharded collection.
//!
//! Usage: shard_bench <root> <name> [sample]
//!
//! Read path is the default. Set `SHARD_BENCH_WRITE=1` to append the write
//! section (only against a disposable copy) or `SHARD_BENCH_WRITE_ONLY=1` to
//! run only writes. `SHARD_BENCH_METADATA=1` measures the catalog/metadata
//! surface instead; run it only against a disposable copy because it changes
//! collection metadata (and briefly creates a second collection).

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
    if env_flag("SHARD_BENCH_T1C") {
        run_t1c(root, name)?;
        return Ok(());
    }
    if env_flag("SHARD_BENCH_METADATA") {
        run_metadata(root, name)?;
        return Ok(());
    }
    let read_only = env_flag("SHARD_BENCH_READ_ONLY")
        || (!env_flag("SHARD_BENCH_WRITE") && !env_flag("SHARD_BENCH_WRITE_ONLY"));
    let docs = if read_only {
        ShardedCollection::open_read_only(root, name)?
    } else {
        ShardedCollection::open(root, name)?
    };
    if env_flag("SHARD_BENCH_COUNTS") {
        let counts = docs.count_by_shard(&json!({}))?;
        println!(
            "shard_counts shards={} total={} counts={}",
            counts.len(),
            counts.iter().sum::<usize>(),
            counts
                .iter()
                .map(usize::to_string)
                .collect::<Vec<_>>()
                .join(",")
        );
        return Ok(());
    }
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
        // The gate shape couples the point vector to the find+limit sample,
        // which with sample=10 makes p95 the maximum of ten reads. Allow a
        // larger, separately fetched vector so p95 is a real percentile while
        // find+limit stays at the gate's row count.
        let point_sample = env_usize("SHARD_BENCH_POINT_SAMPLE", sample);
        let point_ids: Vec<String> = if point_sample > ids.len() {
            docs.find(&FindQuery {
                filter: json!({}),
                limit: Some(point_sample),
                ..Default::default()
            })?
            .into_iter()
            .filter_map(|doc| doc["_id"].as_str().map(str::to_string))
            .collect()
        } else {
            ids.iter().take(point_sample).cloned().collect()
        };
        let mut points = Vec::with_capacity(point_ids.len());
        for id in &point_ids {
            let started = Instant::now();
            assert!(docs.find_by_key(id)?.is_some(), "missing {id}");
            points.push(started.elapsed());
        }
        points.sort_unstable();
        if !points.is_empty() {
            println!(
                "point p50={:.3}ms p95={:.3}ms p99={:.3}ms n={}",
                ms(points[points.len() / 2]),
                ms(points[(points.len() * 95) / 100]),
                ms(points[(points.len() * 99) / 100]),
                points.len()
            );
        }
        let lookup_sample = env_usize("SHARD_BENCH_LOOKUP_SAMPLE", 1_000);
        let lookup_ids: Vec<String> = docs
            .find(&FindQuery {
                filter: json!({}),
                limit: Some(lookup_sample),
                ..Default::default()
            })?
            .into_iter()
            .filter_map(|doc| doc["_id"].as_str().map(str::to_string))
            .collect();
        let mut lookups = Vec::with_capacity(lookup_ids.len());
        for id in &lookup_ids {
            let started = Instant::now();
            let rows = docs.lookup("_id", &[json!(id)], None)?;
            assert!(rows.first().is_some_and(Option::is_some), "missing {id}");
            lookups.push(started.elapsed());
        }
        lookups.sort_unstable();
        if !lookups.is_empty() {
            println!(
                "lookup p50={:.6}ms p95={:.6}ms p99={:.6}ms n={}",
                ms(lookups[lookups.len() / 2]),
                ms(lookups[(lookups.len() * 95) / 100]),
                ms(lookups[(lookups.len() * 99) / 100]),
                lookups.len()
            );
        }

        if !env_flag("SHARD_BENCH_SKIP_SORT_SKIP") {
            let started = Instant::now();
            let rows = docs.find(&FindQuery {
                filter: json!({}),
                sort: vec![("ts".into(), -1)],
                skip: 10,
                limit: Some(100),
                ..Default::default()
            })?;
            println!(
                "find_sort_skip rows={} ms={:.3}",
                rows.len(),
                ms(started.elapsed())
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

fn run_t1c(root: &str, name: &str) -> Result<(), Box<dyn std::error::Error>> {
    let read_only = env_flag("SHARD_BENCH_T1C_READ_ONLY");
    let docs = if read_only {
        ShardedCollection::open_read_only(root, name)?
    } else {
        ShardedCollection::open(root, name)?
    };
    macro_rules! timed {
        ($op:literal, $body:expr) => {{
            let started = Instant::now();
            let result = $body;
            let elapsed = started.elapsed();
            match result {
                Ok(value) => println!(
                    "t1c op={} ms={:.3} ok=true value={}",
                    $op,
                    ms(elapsed),
                    value
                ),
                Err(error) => println!(
                    "t1c op={} ms={:.3} ok=false error={}",
                    $op,
                    ms(elapsed),
                    error
                ),
            }
        }};
    }
    timed!(
        "get_collection_metrics",
        docs.stats().map(|stats| json!(stats))
    );
    timed!(
        "get_collection_columnar",
        docs.stats().map(|stats| json!({
            "shards": stats.shards,
            "settings": docs.catalog().settings,
            "write_profile": docs.catalog().effective_write_profile(),
        }))
    );
    timed!(
        "index_status",
        Ok::<_, nonodb_core::Error>(json!(docs
            .catalog()
            .indexes
            .as_ref()
            .map(|shards| shards.iter().map(Vec::len).sum::<usize>())
            .unwrap_or(0)))
    );
    if !read_only {
        timed!(
            "backfill_collection_ttl",
            docs.backfill_ttl("ts", 3600, None, 100, true)
                .map(|(page, shards)| json!({"scanned": page.scanned, "shards": shards.len()}))
        );
    }
    Ok(())
}

fn run_metadata(root: &str, name: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut docs = ShardedCollection::open(root, name)?;
    let original = docs.catalog().settings.clone();
    macro_rules! timed {
        ($op:literal, $body:expr) => {{
            let started = Instant::now();
            let result = $body;
            let elapsed = started.elapsed();
            match result {
                Ok(value) => println!(
                    "metadata op={} ms={:.3} ok=true value={}",
                    $op,
                    ms(elapsed),
                    value
                ),
                Err(error) => println!(
                    "metadata op={} ms={:.3} ok=false error={}",
                    $op,
                    ms(elapsed),
                    error
                ),
            }
        }};
    }

    timed!(
        "get_collection_ttl",
        Ok::<_, nonodb_core::Error>(json!(docs.ttl()))
    );
    timed!(
        "set_collection_ttl",
        docs.set_ttl(Some(3600), Some(false)).map(|v| json!(v))
    );
    timed!(
        "get_collection_ttl_after_set",
        Ok::<_, nonodb_core::Error>(json!(docs.ttl()))
    );
    timed!(
        "set_collection_ttl_after",
        docs.set_ttl_after("ts", 3600, Some(false))
            .map(|v| json!(v))
    );
    timed!(
        "backfill_collection_ttl",
        docs.backfill_ttl("ts", 3600, None, 100, true)
            .map(|(page, shards)| { json!({"scanned": page.scanned, "shards": shards.len()}) })
    );
    timed!(
        "set_collection_history",
        docs.set_history(5)
            .map(|_| json!(docs.catalog().history_max_versions))
    );
    timed!(
        "get_collection_history",
        Ok::<_, nonodb_core::Error>(json!(docs.catalog().history_max_versions))
    );
    timed!(
        "set_collection_columnar",
        docs.set_columnar_settings(&original).map(|v| json!(v))
    );
    timed!(
        "get_collection_columnar",
        docs.stats().map(|stats| json!({
            "shards": stats.shards,
            "settings": docs.catalog().settings,
            "write_profile": docs.catalog().effective_write_profile(),
        }))
    );
    let ts = nonodb_core::timeseries::Settings {
        time_field: "ts".into(),
        ..Default::default()
    };
    timed!(
        "set_collection_timeseries",
        docs.set_timeseries_settings(&ts).map(|v| json!(v))
    );
    timed!(
        "get_collection_timeseries",
        Ok::<_, nonodb_core::Error>(json!(docs.timeseries_settings()))
    );
    timed!(
        "get_collection_metrics",
        docs.stats().map(|stats| json!(stats))
    );
    timed!(
        "index_status",
        Ok::<_, nonodb_core::Error>(json!(docs
            .catalog()
            .indexes
            .as_ref()
            .map(|shards| shards.iter().map(Vec::len).sum::<usize>())
            .unwrap_or(0)))
    );
    timed!(
        "retain_timeseries",
        docs.retain_timeseries(0).map(|report| json!(report))
    );

    let started = Instant::now();
    let created_dir = std::path::Path::new(root).join("meta-bench");
    let _ = std::fs::remove_dir_all(&created_dir);
    let options = nonodb_core::shard::ShardOptions {
        shards: docs.shard_count(),
        map_size: docs.catalog().map_size,
        settings: original,
        key: docs.catalog().key,
        timeseries: None,
        encryption: None,
    };
    let created = ShardedCollection::create(root, "meta-bench", options);
    let elapsed = started.elapsed();
    match created {
        Ok(created) => {
            println!(
                "metadata op=create_collection ms={:.3} ok=true shards={}",
                ms(elapsed),
                created.shard_count()
            );
            drop(created);
        }
        Err(error) => println!(
            "metadata op=create_collection ms={:.3} ok=false error={error}",
            ms(elapsed)
        ),
    }
    let _ = std::fs::remove_dir_all(&created_dir);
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
        inserted.extend(
            ids.into_iter()
                .filter_map(|id| id.as_str().map(str::to_string)),
        );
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

    // Multi delete confined to one shard (cross-shard multi writes are rejected).
    let extra: Vec<_> = (0..50)
        .map(|i| json!({"_id": format!("perf-{stamp}-multi-{i}"), "perf": true, "multi": i}))
        .collect();
    let extra_ids: Vec<String> = docs
        .insert_many(&extra)?
        .into_iter()
        .filter_map(|id| id.as_str().map(str::to_string))
        .collect();
    if let Some((_shard, same_shard)) = extra_ids
        .iter()
        .fold(
            std::collections::BTreeMap::<usize, Vec<&String>>::new(),
            |mut by, id| {
                by.entry(docs.route_shard(id)).or_default().push(id);
                by
            },
        )
        .into_iter()
        .find(|(_, ids)| ids.len() >= 2)
    {
        let ids: Vec<&str> = same_shard.iter().map(|id| id.as_str()).collect();
        let started = Instant::now();
        match docs.delete(&json!({"_id": {"$in": ids}}), true) {
            Ok(deleted) => println!(
                "write_delete_multi docs={deleted} ms={:.3}",
                ms(started.elapsed())
            ),
            Err(error) => println!("write_delete_multi error={error}"),
        }
    }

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

    // Multi update/delete confined to one shard. The sharded contract rejects
    // cross-shard multi writes, so pick a shard with at least two fresh ids.
    if let Some((_shard, same_shard)) = inserted
        .iter()
        .take(update_n)
        .fold(
            std::collections::BTreeMap::<usize, Vec<&String>>::new(),
            |mut by, id| {
                by.entry(docs.route_shard(id)).or_default().push(id);
                by
            },
        )
        .into_iter()
        .find(|(_, ids)| ids.len() >= 2)
    {
        let ids: Vec<&str> = same_shard.iter().take(50).map(|id| id.as_str()).collect();
        let filter = json!({"_id": {"$in": ids}});
        let started = Instant::now();
        match docs.update(&filter, &json!({"$set": {"perf_multi": true}}), true) {
            Ok(changed) => println!(
                "write_update_multi docs={changed} ms={:.3}",
                ms(started.elapsed())
            ),
            Err(error) => println!("write_update_multi error={error}"),
        }
    }

    if env_flag("SHARD_BENCH_WRITE_INDEX") {
        let started = Instant::now();
        docs.create_index(&IndexSpec {
            name: "perf_idx".into(),
            fields: vec!["perf".into()],
            directions: vec![1],
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        })?;
        println!("write_index_build ms={:.3}", ms(started.elapsed()));
    }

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
