//! Standard-vs-columnar benchmark for the canonical normal 100M dataset.
//!
//! Usage:
//!   cargo run --release -p nonodb-core --example columnar_compare_100m -- \
//!     <standard-dir> <standard-coll> <columnar-dir> <columnar-coll>
//!
//! Optional env:
//!   BENCH_ALLOW_FULL_FIND=1   run unindexed filter/projection finds
//!   BENCH_ALLOW_WRITES=1      run insert/update/delete cases
//!   BENCH_INDEX=status       use an existing index hint for find tests

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use nonodb_core::{columnar, Error, FindQuery, Store};
use serde_json::{json, Value};

const MAP_SIZE: usize = 64 * 1024 * 1024 * 1024;
const POINT_READS: usize = 20_000;
const SAMPLE_IDS: usize = 10_000;

#[derive(Default)]
struct Metrics {
    values: BTreeMap<String, f64>,
    sample: Vec<String>,
}

fn pct(values: &mut [Duration], p: f64) -> Duration {
    values.sort_unstable();
    let index = ((values.len() as f64 - 1.0) * p).round() as usize;
    values[index]
}

fn us(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000_000.0
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}

fn sample_ids(
    store: &Store,
    coll: &nonodb_core::Collection<'_>,
    name: &str,
    profile: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let docs = if profile == "standard" {
        coll.find(&FindQuery {
            filter: json!({}),
            limit: Some(SAMPLE_IDS),
            ..Default::default()
        })?
    } else {
        let txn = store.read_txn()?;
        let mut docs = Vec::with_capacity(SAMPLE_IDS);
        let _ = columnar::for_each(&txn, store.env(), name, |doc| {
            docs.push(doc);
            if docs.len() >= SAMPLE_IDS {
                return Err(Error::Query("__sample_complete".into()));
            }
            Ok(())
        });
        docs
    };
    Ok(docs
        .iter()
        .filter_map(|doc| doc.get("_id").and_then(Value::as_str).map(str::to_string))
        .collect())
}

fn bench_doc(prefix: &str, index: usize) -> Value {
    json!({
        "_id": format!("{prefix}-{index:08}"),
        "ts": 1_800_000_000_000i64 + index as i64,
        "user": format!("bench-{}", index % 100),
        "region": (["eu", "us", "apac"][index % 3]),
        "status": "bench",
        "amount": index as f64 / 3.0,
        "qty": index % 97,
        "flag": true,
        "tags": [index % 5],
        "nested": {"a": index, "b": "bench"},
    })
}

fn run_profile(
    label: &str,
    dir: &str,
    name: &str,
    known_sample: Option<Vec<String>>,
    allow_full_find: bool,
    allow_writes: bool,
) -> Result<Metrics, Box<dyn std::error::Error>> {
    let store = Store::open_with_map_size(dir, MAP_SIZE)?;
    let coll = store.collection(name)?;
    let mut metrics = Metrics::default();

    if let Ok(codec) = std::env::var("BENCH_COMPRESSION") {
        if let Some(mut settings) = store.columnar_settings(name)? {
            settings.set_compression(&codec)?;
            store.set_columnar_settings(name, &settings)?;
            println!("{label} compression={codec}");
        }
    }

    if let Ok(index) = std::env::var("BENCH_DROP_INDEX") {
        coll.drop_index(&index)?;
        println!("{label} drop_index {index}");
        if std::env::var("BENCH_DROP_ONLY").ok().as_deref() == Some("1") {
            return Ok(metrics);
        }
    }

    if let Ok(fields) = std::env::var("BENCH_CREATE_INDEX") {
        let fields: Vec<String> = fields.split(',').map(str::to_string).collect();
        let started = Instant::now();
        coll.create_index_fields(&fields, false, &[])?;
        println!(
            "{label} create_index fields={fields:?} ms={:.3}",
            ms(started.elapsed())
        );
    }

    let txn = store.read_txn()?;
    let stats = coll.storage_stats(&txn)?;
    drop(txn);
    println!(
        "{label} storage rows={} data_bytes={} id_bytes={} index_bytes={} indexes={}",
        stats.records, stats.data_bytes, stats.id_bytes, stats.index_bytes, stats.indexes
    );
    metrics
        .values
        .insert("storage_data_bytes".into(), stats.data_bytes as f64);
    metrics
        .values
        .insert("storage_id_bytes".into(), stats.id_bytes as f64);
    metrics.values.insert(
        "storage_total_bytes".into(),
        (stats.data_bytes + stats.id_bytes + stats.index_bytes) as f64,
    );

    let mut count_times = Vec::with_capacity(10);
    let mut count = 0;
    for _ in 0..10 {
        let started = Instant::now();
        count = coll.count(&json!({}))?;
        count_times.push(started.elapsed());
    }
    let count_ms = ms(pct(&mut count_times, 0.50));
    println!("{label} count rows={count} p50_ms={count_ms:.3}");
    metrics.values.insert("count_ms".into(), count_ms);

    let sample = match known_sample {
        Some(sample) => sample,
        None => sample_ids(&store, &coll, name, label)?,
    };
    println!("{label} point_sample={}", sample.len());
    metrics.sample = sample.clone();

    // Warm the sample's buckets/OS pages before timing. Both profiles get the
    // same pass so the comparison measures steady-state point reads.
    for id in &sample {
        let _ = coll.find_by_key(id)?;
    }
    let mut points = Vec::with_capacity(POINT_READS);
    for index in 0..POINT_READS {
        let id = &sample[index % sample.len()];
        let started = Instant::now();
        let found = coll.find_by_key(id)?;
        points.push(started.elapsed());
        assert!(found.is_some(), "{label}: missing point {id}");
    }
    println!(
        "{label} point_fast={}/{}",
        points.iter().filter(|value| value.as_micros() < 2).count(),
        points.len()
    );
    let p50 = pct(&mut points, 0.50);
    let p95 = pct(&mut points, 0.95);
    println!("{label} point p50_us={:.3} p95_us={:.3}", us(p50), us(p95));
    metrics.values.insert("point_p50_us".into(), us(p50));
    metrics.values.insert("point_p95_us".into(), us(p95));

    let hot_id = &sample[0];
    let mut hot = Vec::with_capacity(1_000);
    for _ in 0..1_000 {
        let started = Instant::now();
        let found = coll.find_by_key(hot_id)?;
        hot.push(started.elapsed());
        assert!(found.is_some(), "{label}: missing hot point");
    }
    let hot_p50 = pct(&mut hot, 0.50);
    println!("{label} point_hot p50_us={:.3}", us(hot_p50));
    metrics.values.insert("point_hot_us".into(), us(hot_p50));

    if let Ok(index) = std::env::var("BENCH_INDEX") {
        let indexes = coll.list_indexes()?;
        if indexes.iter().any(|(name, _)| name == &index) {
            let index_fields: Vec<&str> = index.split('+').collect();
            let filter_field = index_fields.first().copied().unwrap_or("status");
            let hint = Value::Object(
                index_fields
                    .iter()
                    .map(|field| (field.to_string(), json!(1)))
                    .collect(),
            );
            let started = Instant::now();
            let rows = coll.find(&FindQuery {
                filter: json!({filter_field: "paid"}),
                sort: vec![("ts".into(), 1)],
                limit: Some(100),
                hint: Some(hint),
                ..Default::default()
            })?;
            let elapsed = started.elapsed();
            println!(
                "{label} find_indexed rows={} ms={:.3}",
                rows.len(),
                ms(elapsed)
            );
            metrics.values.insert("find_indexed_ms".into(), ms(elapsed));
        } else {
            println!("{label} find_indexed skipped: no `{index}` index");
        }
    }

    let started = Instant::now();
    let groups = coll.aggregate(&[
        json!({"$group": {"_id": "$status", "n": {"$sum": 1}, "total": {"$sum": "$amount"}}}),
        json!({"$sort": {"n": -1}}),
        json!({"$limit": 10}),
    ])?;
    let elapsed = started.elapsed();
    println!(
        "{label} aggregate groups={} ms={:.3}",
        groups.len(),
        ms(elapsed)
    );
    metrics.values.insert("aggregate_ms".into(), ms(elapsed));

    if allow_full_find {
        for (op, query) in [
            (
                "find_filter",
                FindQuery {
                    filter: json!({"status": "paid"}),
                    sort: vec![("ts".into(), 1)],
                    limit: Some(100),
                    ..Default::default()
                },
            ),
            (
                "find_projection",
                FindQuery {
                    filter: json!({"status": "paid"}),
                    projection: Some(json!({"_id": 0, "status": 1, "amount": 1})),
                    sort: vec![("ts".into(), 1)],
                    limit: Some(100),
                    ..Default::default()
                },
            ),
        ] {
            let started = Instant::now();
            let rows = coll.find(&query)?;
            let elapsed = started.elapsed();
            println!("{label} {op} rows={} ms={:.3}", rows.len(), ms(elapsed));
            metrics.values.insert(format!("{op}_ms"), ms(elapsed));
        }
    }

    if std::env::var("BENCH_ALLOW_FULL_SCAN").ok().as_deref() == Some("1") {
        let txn = store.read_txn()?;
        let started = Instant::now();
        let rows = coll.scan_count_in(&txn)?;
        let elapsed = started.elapsed();
        txn.commit()?;
        println!("{label} full_scan rows={} ms={:.3}", rows, ms(elapsed));
        metrics.values.insert("full_scan_ms".into(), ms(elapsed));
    }

    if std::env::var("BENCH_ALLOW_FULL_FIND").ok().as_deref() == Some("1") {
        let txn = store.read_txn()?;
        let started = Instant::now();
        let mut rows = 0u64;
        coll.for_each_find_in(&txn, &json!({}), |_| {
            rows += 1;
            Ok(())
        })?;
        let elapsed = started.elapsed();
        txn.commit()?;
        println!("{label} full_find rows={} ms={:.3}", rows, ms(elapsed));
        metrics.values.insert("full_find_ms".into(), ms(elapsed));
    }

    if allow_writes {
        // Remove leftovers from earlier benchmark runs before inserting new rows.
        coll.delete(&json!({"status": "bench"}), true)?;
        if std::env::var("BENCH_SEAL_BEFORE_WRITES").ok().as_deref() == Some("1") {
            store.seal_columnar(name)?;
        }
        if std::env::var("BENCH_WARM_WRITES").ok().as_deref() == Some("1") {
            let warm: Vec<Value> = (0..1_000)
                .map(|i| {
                    let mut doc = bench_doc("bench-warm", i);
                    doc["status"] = json!("bench-warm");
                    doc
                })
                .collect();
            {
                let mut wtxn = store.write_txn()?;
                let tx_coll = store.collection_in(&mut wtxn, name)?;
                tx_coll.insert_many_txn(&mut wtxn, &warm)?;
                wtxn.commit()?;
            }
            coll.delete(&json!({"status": "bench-warm"}), true)?;
        }
        let started = Instant::now();
        let single_id = coll.insert_one(bench_doc("bench-single", 0))?;
        let elapsed = started.elapsed();
        println!("{label} insert_single_us={:.3}", us(elapsed));
        metrics
            .values
            .insert("insert_single_us".into(), us(elapsed));

        let docs: Vec<Value> = (0..1_000).map(|i| bench_doc("bench-batch", i)).collect();
        let started = Instant::now();
        let mut wtxn = store.write_txn()?;
        let tx_coll = store.collection_in(&mut wtxn, name)?;
        tx_coll.insert_many_txn(&mut wtxn, &docs)?;
        let staged = started.elapsed();
        let commit_started = Instant::now();
        wtxn.commit()?;
        if std::env::var("BENCH_PROFILE_COMMIT").ok().as_deref() == Some("1") {
            println!(
                "{label} insert_batch staged_us={:.3} commit_us={:.3}",
                us(staged),
                us(commit_started.elapsed())
            );
        }
        let elapsed = started.elapsed();
        println!("{label} insert_batch_1000_us={:.3}", us(elapsed));
        metrics
            .values
            .insert("insert_batch_1000_us".into(), us(elapsed));

        let started = Instant::now();
        let changed = coll.update(
            &json!({"_id": single_id}),
            &json!({"$inc": {"qty": 1}}),
            false,
        )?;
        let elapsed = started.elapsed();
        println!(
            "{label} update_single changed={changed} us={:.3}",
            us(elapsed)
        );
        metrics
            .values
            .insert("update_single_us".into(), us(elapsed));

        let started = Instant::now();
        let changed = coll.update(
            &json!({"status": "bench"}),
            &json!({"$inc": {"qty": 1}}),
            true,
        )?;
        let elapsed = started.elapsed();
        println!(
            "{label} update_multi changed={changed} ms={:.3}",
            ms(elapsed)
        );
        metrics.values.insert("update_multi_ms".into(), ms(elapsed));

        let started = Instant::now();
        let deleted = coll.delete(&json!({"_id": single_id}), false)?;
        let elapsed = started.elapsed();
        println!(
            "{label} delete_single deleted={deleted} us={:.3}",
            us(elapsed)
        );
        metrics
            .values
            .insert("delete_single_us".into(), us(elapsed));

        let started = Instant::now();
        let deleted = coll.delete(&json!({"status": "bench"}), true)?;
        let elapsed = started.elapsed();
        println!(
            "{label} delete_multi deleted={deleted} ms={:.3}",
            ms(elapsed)
        );
        metrics.values.insert("delete_multi_ms".into(), ms(elapsed));
    }

    Ok(metrics)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let standard_dir = args
        .get(1)
        .ok_or("usage: <standard-dir> <standard-coll> <columnar-dir> <columnar-coll>")?;
    let standard_name = args.get(2).map(String::as_str).unwrap_or("docs");
    let columnar_dir = args
        .get(3)
        .ok_or("usage: <standard-dir> <standard-coll> <columnar-dir> <columnar-coll>")?;
    let columnar_name = args.get(4).map(String::as_str).unwrap_or("docs");
    let allow_full_find = std::env::var("BENCH_ALLOW_FULL_FIND").ok().as_deref() == Some("1");
    let allow_writes = std::env::var("BENCH_ALLOW_WRITES").ok().as_deref() == Some("1");

    let standard = run_profile(
        "standard",
        standard_dir,
        standard_name,
        None,
        allow_full_find,
        allow_writes,
    )?;
    let columnar = run_profile(
        "columnar",
        columnar_dir,
        columnar_name,
        Some(standard.sample.clone()),
        allow_full_find,
        allow_writes,
    )?;

    println!("\nRATIOS columnar/standard");
    for (key, standard_value) in &standard.values {
        if let Some(columnar_value) = columnar.values.get(key) {
            if *standard_value > 0.0 {
                println!(
                    "{key} standard={standard_value:.3} columnar={columnar_value:.3} ratio={:.3}",
                    columnar_value / standard_value
                );
            } else {
                println!(
                    "{key} standard={standard_value:.3} columnar={columnar_value:.3} ratio=inf"
                );
            }
        }
    }
    Ok(())
}
