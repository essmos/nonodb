//! Minimal single-collection find benchmark for 10M/100M comparisons.
//!
//! Usage: single_find_bench <dir> <collection> <limit> [runs]

use std::time::{Duration, Instant};

use nonodb_core::{FindQuery, Store};
use serde_json::json;

fn ms(value: Duration) -> f64 {
    value.as_secs_f64() * 1000.0
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let dir = args
        .get(1)
        .ok_or("usage: <dir> <collection> <limit> [runs]")?;
    let name = args.get(2).ok_or("missing collection")?;
    let limit: usize = args.get(3).map(|v| v.parse()).transpose()?.unwrap_or(100);
    let runs: usize = args.get(4).map(|v| v.parse()).transpose()?.unwrap_or(3);
    let map_size = std::env::var("NONODB_MAP_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(34 * 1024 * 1024 * 1024);
    let store = Store::open_with_map_size(dir, map_size)?;
    let coll = store.collection(name)?;
    let mut samples = Vec::with_capacity(runs);
    for _ in 0..runs {
        let started = Instant::now();
        let rows = coll.find(&FindQuery {
            filter: json!({}),
            limit: Some(limit),
            ..Default::default()
        })?;
        assert_eq!(rows.len(), limit);
        samples.push(started.elapsed());
    }
    samples.sort_unstable();
    println!(
        "find_limit limit={limit} runs={runs} p50={:.3}ms min={:.3}ms max={:.3}ms",
        ms(samples[samples.len() / 2]),
        ms(samples[0]),
        ms(samples[samples.len() - 1])
    );
    Ok(())
}
