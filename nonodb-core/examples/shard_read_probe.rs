//! Read-path decomposition probe for a logical sharded collection.
//!
//! Usage: shard_read_probe <root> <name> [n]
//!
//! Read-only. It measures the same operations `shard_bench` gates on, but
//! splits each one into the coordinator part and the shard (collection) part so
//! a slow row can be attributed instead of guessed:
//!
//! * `route`               — `ShardedCollection::route_shard` only.
//! * `point_sharded`       — full `find_by_key` (route + metrics + shard read).
//! * `point_shard_direct`  — the same shard `Collection::find_by_key` without the
//!   coordinator (routing + per-shard metrics).
//! * `txn_open`            — an empty LMDB read transaction on one shard.
//! * `memory_check`        — one `memory::check` call (the cooperative RSS probe).
//! * `count_sharded/direct`— `count({})` through the coordinator vs one shard.
//! * `find_limit_sharded/direct` — `find({}, limit)` scatter vs one shard.
//! * `filter_sort_sharded/direct` — filter+sort+limit scatter vs one shard.
//!
//! Every row prints p50/p95/p99 and the coordinator residual
//! (`sharded - direct`), which is the only part a shard-count change can move.

use std::time::{Duration, Instant};

use nonodb_core::shard::ShardedCollection;
use nonodb_core::FindQuery;
use serde_json::json;

fn ms(value: Duration) -> f64 {
    value.as_secs_f64() * 1000.0
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn summary(mut samples: Vec<Duration>) -> (f64, f64, f64, f64) {
    samples.sort_unstable();
    let n = samples.len();
    (
        ms(samples[n / 2]),
        ms(samples[(n * 95) / 100]),
        ms(samples[(n * 99) / 100]),
        ms(samples.iter().copied().sum::<Duration>() / n as u32),
    )
}

fn row(name: &str, samples: Vec<Duration>) -> f64 {
    let (p50, p95, p99, mean) = summary(samples);
    println!("{name} p50={p50:.6}ms p95={p95:.6}ms p99={p99:.6}ms mean={mean:.6}ms");
    p50
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let root = args.get(1).ok_or("usage: <root> <name> [n]")?;
    let name = args.get(2).ok_or("missing collection")?;
    let sample = args
        .get(3)
        .map(|value| value.parse())
        .transpose()?
        .unwrap_or(1_000);
    let runs = env_usize("PROBE_RUNS", 3);
    let filter: serde_json::Value = std::env::var("PROBE_FILTER")
        .ok()
        .and_then(|value| serde_json::from_str(&value).ok())
        .unwrap_or_else(|| json!({"status": "active"}));
    let sort_field = std::env::var("PROBE_SORT_FIELD").unwrap_or_else(|_| "ts".into());

    let docs = ShardedCollection::open_read_only(root, name)?;
    let shards = docs.shard_count();
    let ids: Vec<String> = docs
        .find(&FindQuery {
            filter: json!({}),
            limit: Some(sample),
            ..Default::default()
        })?
        .into_iter()
        .filter_map(|doc| doc["_id"].as_str().map(str::to_string))
        .collect();
    if ids.is_empty() {
        return Err("fixture returned no ids".into());
    }
    println!(
        "probe root={root} collection={name} shards={shards} sample={} docs={} filter={filter} sort={sort_field:?}",
        ids.len(),
        docs.count(&json!({}))?
    );

    // Warm the first-touch pages so a cold miss does not become the p95.
    for id in ids.iter().take(sample.min(200)) {
        let _ = docs.find_by_key(id)?;
    }

    for run in 1..=runs {
        // Coordinator routing only.
        let mut route = Vec::with_capacity(ids.len());
        for id in &ids {
            let started = Instant::now();
            let shard = docs.route_shard(id);
            std::hint::black_box(shard);
            route.push(started.elapsed());
        }
        let route_p50 = row(&format!("run{run} route"), route);

        // Coordinator shard-availability check alone (presence stat + handle).
        let mut avail = Vec::with_capacity(ids.len());
        for id in &ids {
            let shard = docs.route_shard(id);
            let started = Instant::now();
            let handle = docs.collection(shard)?;
            std::hint::black_box(handle);
            avail.push(started.elapsed());
        }
        row(&format!("run{run} collection"), avail);

        // Raw presence stat on a precomputed / a freshly joined path.
        let shard0 = docs.shard_dir(0).ok_or("no shard 0")?;
        let precomputed = shard0.join("data.mdb");
        let mut stat = Vec::with_capacity(ids.len());
        for _ in 0..ids.len() {
            let started = Instant::now();
            let _ = precomputed.exists();
            stat.push(started.elapsed());
        }
        row(&format!("run{run} stat_precomputed"), stat);
        let mut stat_join = Vec::with_capacity(ids.len());
        for _ in 0..ids.len() {
            let started = Instant::now();
            let p = docs.shard_dir(0).ok_or("no shard 0")?.join("data.mdb");
            let _ = p.exists();
            stat_join.push(started.elapsed());
        }
        row(&format!("run{run} stat_join_docs"), stat_join);

        // fstat on a held data.mdb descriptor vs a path stat.
        let held = std::fs::File::open(shard0.join("data.mdb"))?;
        let mut fstat = Vec::with_capacity(ids.len());
        for _ in 0..ids.len() {
            let started = Instant::now();
            let md = held.metadata()?;
            std::hint::black_box(md.len());
            fstat.push(started.elapsed());
        }
        row(&format!("run{run} fstat_held"), fstat);

        // Full sharded point read.
        let mut point = Vec::with_capacity(ids.len());
        for id in &ids {
            let started = Instant::now();
            let doc = docs.find_by_key(id)?;
            std::hint::black_box(doc);
            point.push(started.elapsed());
        }
        let point_p50 = row(&format!("run{run} point_sharded"), point);

        // Same ids, same shards, but only the shard Collection call.
        let mut direct = Vec::with_capacity(ids.len());
        for id in &ids {
            let shard = docs.route_shard(id);
            let collection = docs.collection(shard)?;
            let started = Instant::now();
            let doc = collection.find_by_key(id)?;
            std::hint::black_box(doc);
            direct.push(started.elapsed());
        }
        let direct_p50 = row(&format!("run{run} point_shard_direct"), direct);

        // Empty read transaction on one shard (LMDB floor).
        let collection = docs.collection(0)?;
        let mut txn = Vec::with_capacity(sample);
        for _ in 0..sample {
            let started = Instant::now();
            let rtxn = collection.env().read_txn()?;
            rtxn.commit()?;
            txn.push(started.elapsed());
        }
        row(&format!("run{run} txn_open"), txn);

        // The cooperative memory check runs once per shard in the scatter
        // loops; time it so its contribution is not guessed.
        let mut mem = Vec::with_capacity(sample);
        for _ in 0..sample {
            let started = Instant::now();
            nonodb_core::memory::check("probe")?;
            mem.push(started.elapsed());
        }
        row(&format!("run{run} memory_check"), mem);

        let mut mem_est = Vec::with_capacity(sample);
        for _ in 0..sample {
            let started = Instant::now();
            nonodb_core::memory::check_estimate("probe", 4096)?;
            mem_est.push(started.elapsed());
        }
        row(&format!("run{run} memory_check_estimate"), mem_est);

        // count({}) through the coordinator and on a single shard.
        let mut count_sharded = Vec::with_capacity(runs.max(5));
        for _ in 0..20 {
            let started = Instant::now();
            let n = docs.count(&json!({}))?;
            std::hint::black_box(n);
            count_sharded.push(started.elapsed());
        }
        let count_sharded_p50 = row(&format!("run{run} count_sharded"), count_sharded);
        let mut count_direct = Vec::with_capacity(20);
        for _ in 0..20 {
            let started = Instant::now();
            let n = collection.count(&json!({}))?;
            std::hint::black_box(n);
            count_direct.push(started.elapsed());
        }
        let count_direct_p50 = row(&format!("run{run} count_shard_direct"), count_direct);

        // find({}, limit=10): scatter stops at the first shard once the limit
        // is reached, so this is one shard read plus coordinator overhead.
        let limit = 10usize;
        let mut find_sharded = Vec::with_capacity(50);
        for _ in 0..50 {
            let started = Instant::now();
            let rows = docs.find(&FindQuery {
                filter: json!({}),
                limit: Some(limit),
                ..Default::default()
            })?;
            std::hint::black_box(rows.len());
            find_sharded.push(started.elapsed());
        }
        let find_p50 = row(&format!("run{run} find_limit_sharded"), find_sharded);
        let mut find_direct = Vec::with_capacity(50);
        for _ in 0..50 {
            let started = Instant::now();
            let rows = collection.find(&FindQuery {
                filter: json!({}),
                limit: Some(limit),
                ..Default::default()
            })?;
            std::hint::black_box(rows.len());
            find_direct.push(started.elapsed());
        }
        let find_direct_p50 = row(&format!("run{run} find_limit_shard_direct"), find_direct);

        // filter + sort + limit: ten shards each materialize a page.
        let query = FindQuery {
            filter: filter.clone(),
            sort: vec![(sort_field.clone(), -1)],
            limit: Some(100),
            ..Default::default()
        };
        let mut sorted_sharded = Vec::with_capacity(10);
        let mut sorted_rows = 0;
        for _ in 0..10 {
            let started = Instant::now();
            let rows = docs.find(&query)?;
            sorted_rows = rows.len();
            sorted_sharded.push(started.elapsed());
        }
        let sort_p50 = row(&format!("run{run} filter_sort_sharded"), sorted_sharded);
        let mut sorted_direct = Vec::with_capacity(10);
        for _ in 0..10 {
            let started = Instant::now();
            let rows = collection.find(&query)?;
            std::hint::black_box(rows.len());
            sorted_direct.push(started.elapsed());
        }
        let sort_direct_p50 = row(&format!("run{run} filter_sort_shard_direct"), sorted_direct);
        println!("run{run} filter_sort_rows={sorted_rows}");

        println!(
            "run{run} residual point={:.6}ms (of {:.6}ms, {:.1}%) count={:.6}ms find_limit={:.6}ms filter_sort={:.6}ms route={:.6}ms",
            point_p50 - direct_p50,
            point_p50,
            100.0 * (point_p50 - direct_p50) / point_p50.max(f64::MIN_POSITIVE),
            count_sharded_p50 - count_direct_p50 * shards as f64,
            find_p50 - find_direct_p50,
            sort_p50 - sort_direct_p50,
            route_p50,
        );
    }
    Ok(())
}
