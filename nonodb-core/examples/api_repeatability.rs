//! Cold/warm and concurrent read checks for the 1M columnar API matrix.
//! Usage: api_repeatability <columnar-dir> [collection]
//!
//! The harness runs the same key operations cold (first call), warm (median),
//! and at concurrency 1/4/16. Any row-count mismatch is an error.

use std::time::{Duration, Instant};

use nonodb_core::{FindQuery, Store};
use serde_json::json;

fn ms(value: Duration) -> f64 {
    value.as_secs_f64() * 1000.0
}

fn median(mut values: Vec<Duration>) -> Duration {
    values.sort_unstable();
    values[values.len() / 2]
}

fn find_filter(coll: &nonodb_core::Collection<'_>) -> nonodb_core::Result<usize> {
    Ok(coll
        .find(&FindQuery {
            filter: json!({"status": "paid"}),
            sort: vec![("ts".into(), 1)],
            limit: Some(100),
            ..Default::default()
        })?
        .len())
}

fn find_limit(coll: &nonodb_core::Collection<'_>) -> nonodb_core::Result<usize> {
    Ok(coll
        .find(&FindQuery {
            filter: json!({"status": "paid"}),
            limit: Some(100),
            ..Default::default()
        })?
        .len())
}

fn count_status(coll: &nonodb_core::Collection<'_>) -> nonodb_core::Result<usize> {
    coll.count(&json!({"status": "paid"}))
}

fn aggregate_limit(coll: &nonodb_core::Collection<'_>) -> nonodb_core::Result<usize> {
    Ok(coll
        .aggregate(&[
            json!({"$match": {"status": "paid"}}),
            json!({"$limit": 100}),
            json!({"$project": {"_id": 0, "status": 1, "amount": 1}}),
        ])?
        .len())
}

type Op = (
    &'static str,
    fn(&nonodb_core::Collection<'_>) -> nonodb_core::Result<usize>,
    usize,
);

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args().nth(1).ok_or("columnar dir")?;
    let name = std::env::args().nth(2).unwrap_or_else(|| "docs".into());
    let map_size = std::env::var("NONODB_MAP_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(2usize * 1024 * 1024 * 1024);
    let ops: Vec<Op> = vec![
        ("find_filter", find_filter, 100),
        ("find_limit", find_limit, 100),
        ("count_status", count_status, 250_000),
        ("aggregate_limit", aggregate_limit, 100),
    ];

    // Cold path: a fresh store/collection, each operation called once.
    let store = Store::open_with_map_size(&dir, map_size)?;
    let coll = store.collection(&name)?;
    println!("phase\top\tworkers\tms\trows");
    for (label, op, expected) in &ops {
        let started = Instant::now();
        let rows = op(&coll)?;
        let elapsed = started.elapsed();
        assert_eq!(rows, *expected, "cold {label}");
        println!("cold\t{label}\t1\t{:.3}\t{rows}", ms(elapsed));
    }

    // Warm path: median of five calls per operation.
    for (label, op, expected) in &ops {
        let mut times = Vec::new();
        for _ in 0..5 {
            let started = Instant::now();
            let rows = op(&coll)?;
            times.push(started.elapsed());
            assert_eq!(rows, *expected, "warm {label}");
        }
        println!("warm\t{label}\t1\t{:.3}\t{expected}", ms(median(times)));
    }
    drop(coll);
    drop(store);

    // Concurrency: each worker opens its own Collection over one Store.
    for workers in [1usize, 4, 16] {
        let store = Store::open_with_map_size(&dir, map_size)?;
        let iterations = 5usize;
        let started = Instant::now();
        let results = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..workers)
                .map(|worker| {
                    let store = &store;
                    let name = &name;
                    let ops = &ops;
                    scope.spawn(move || -> nonodb_core::Result<()> {
                        let coll = store.collection(name)?;
                        for step in 0..iterations {
                            let (label, op, expected) = &ops[(worker + step) % ops.len()];
                            let rows = op(&coll)?;
                            if rows != *expected {
                                return Err(nonodb_core::Error::Query(format!(
                                    "concurrent {label}: {rows} != {expected}"
                                )));
                            }
                        }
                        Ok(())
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| {
                    handle.join().unwrap_or_else(|_| {
                        Err(nonodb_core::Error::Query("worker panicked".into()))
                    })
                })
                .collect::<Vec<_>>()
        });
        for result in results {
            result?;
        }
        let elapsed = started.elapsed();
        let total_ops = workers * iterations;
        println!(
            "concurrent\tmixed\t{workers}\t{:.3}\t{}",
            ms(elapsed),
            total_ops
        );
    }
    Ok(())
}
