//! Flat single-collection metrics used as an independent shard-gate baseline.
//! Usage: single_bench <dir> <collection> [sample]
use std::time::{Duration, Instant};

use nonodb_core::{FindQuery, Store};
use serde_json::json;

fn ms(v: Duration) -> f64 {
    v.as_secs_f64() * 1000.0
}
fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v.get(v.len() / 2).copied().unwrap_or(0.0)
}
fn p95(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v.get((v.len() * 95) / 100).copied().unwrap_or(0.0)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    let dir = a.get(1).ok_or("usage: <dir> <collection> [sample]")?;
    let name = a.get(2).map(String::as_str).unwrap_or("docs");
    let sample: usize = a.get(3).and_then(|v| v.parse().ok()).unwrap_or(10);
    let store = Store::open_with_map_size(dir, 34 * 1024 * 1024 * 1024)?;
    let coll = store.collection(name)?;
    let started = Instant::now();
    let count = coll.count(&json!({}))?;
    let count_ms = ms(started.elapsed());
    let mut find = Vec::new();
    let mut ids = Vec::new();
    for _ in 0..5 {
        let started = Instant::now();
        let rows = coll.find(&FindQuery {
            filter: json!({}),
            limit: Some(sample),
            ..Default::default()
        })?;
        find.push(ms(started.elapsed()));
        ids = rows
            .iter()
            .filter_map(|d| d["_id"].as_str().map(str::to_string))
            .collect();
    }
    let point_sample: usize = std::env::var("SINGLE_BENCH_POINT_SAMPLE")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(sample);
    let point_ids: Vec<String> = if point_sample > ids.len() {
        coll.find(&FindQuery {
            filter: json!({}),
            limit: Some(point_sample),
            ..Default::default()
        })?
        .into_iter()
        .filter_map(|document| document["_id"].as_str().map(str::to_string))
        .collect()
    } else {
        ids.iter().take(point_sample).cloned().collect()
    };
    let mut points = Vec::new();
    for id in &point_ids {
        let started = Instant::now();
        assert!(coll.find_by_key(id)?.is_some());
        points.push(ms(started.elapsed()));
    }
    let lookup_sample: usize = std::env::var("SINGLE_BENCH_LOOKUP_SAMPLE")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(1_000);
    let lookup_ids: Vec<String> = coll
        .find(&FindQuery {
            filter: json!({}),
            limit: Some(lookup_sample),
            ..Default::default()
        })?
        .into_iter()
        .filter_map(|document| document["_id"].as_str().map(str::to_string))
        .collect();
    let mut lookups = Vec::with_capacity(lookup_ids.len());
    for id in &lookup_ids {
        let started = Instant::now();
        let rows = coll.lookup("_id", &[json!(id)], None)?;
        assert!(rows.first().is_some_and(Option::is_some));
        lookups.push(ms(started.elapsed()));
    }
    let mut filtered = Vec::new();
    for _ in 0..3 {
        let started = Instant::now();
        let rows = coll.find(&FindQuery {
            filter: json!({"status":"paid"}),
            sort: vec![("ts".into(), -1)],
            limit: Some(100),
            ..Default::default()
        })?;
        assert!(!rows.is_empty());
        filtered.push(ms(started.elapsed()));
    }
    println!(
        "{}",
        json!({
            "count_ms": count_ms,
            "rows": count,
            "point_p50_ms": median(points.clone()),
            "point_p95_ms": p95(points),
            "find_limit_ms": median(find),
            "lookup_p50_ms": median(lookups.clone()),
            "lookup_p95_ms": p95(lookups),
            "lookup_n": lookup_ids.len(),
            "find_filter_sort_ms": median(filtered),
        })
    );
    Ok(())
}
