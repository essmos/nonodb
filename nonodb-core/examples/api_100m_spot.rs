//! Focused 100M spot check for the P0/P1 changed read paths.
//! Usage: api_100m_spot <standard-dir> <columnar-dir> [collection]

use std::time::{Duration, Instant};

use nonodb_core::{FindQuery, Store};
use serde_json::json;

type SpotRows = Vec<(String, f64, usize)>;

fn ms(value: Duration) -> f64 {
    value.as_secs_f64() * 1000.0
}

fn run(label: &str, dir: &str, name: &str) -> Result<SpotRows, Box<dyn std::error::Error>> {
    let store = Store::open_with_map_size(dir, 64usize * 1024 * 1024 * 1024)?;
    let coll = store.collection(name)?;
    let mut out = Vec::new();
    let only = std::env::var("SPOT_OP").ok();

    if only.as_deref().is_none_or(|op| op == "find_one") {
        let started = Instant::now();
        let rows = usize::from(coll.find_one(&json!({"status": "paid"}))?.is_some());
        out.push(("find_one".into(), ms(started.elapsed()), rows));
    }

    if only.as_deref().is_none_or(|op| op == "find_one_warm") {
        let mut times = Vec::new();
        for _ in 0..20 {
            let started = Instant::now();
            let rows = usize::from(coll.find_one(&json!({"status": "paid"}))?.is_some());
            times.push(started.elapsed());
            assert_eq!(rows, 1);
        }
        times.sort_unstable();
        out.push(("find_one_warm".into(), ms(times[times.len() / 2]), 1));
    }

    if only.as_deref().is_none_or(|op| op == "find_limit_100") {
        let started = Instant::now();
        let rows = coll
            .find(&FindQuery {
                filter: json!({"status": "paid"}),
                limit: Some(100),
                ..Default::default()
            })?
            .len();
        out.push(("find_limit_100".into(), ms(started.elapsed()), rows));
    }

    if only.as_deref().is_none_or(|op| op == "find_filter") {
        let started = Instant::now();
        let rows = coll
            .find(&FindQuery {
                filter: json!({"status": "paid"}),
                sort: vec![("ts".into(), 1)],
                limit: Some(100),
                ..Default::default()
            })?
            .len();
        out.push(("find_filter".into(), ms(started.elapsed()), rows));
    }

    if only.as_deref().is_none_or(|op| op == "aggregate_limit") {
        let started = Instant::now();
        let rows = coll
            .aggregate(&[
                json!({"$match": {"status": "paid"}}),
                json!({"$limit": 100}),
                json!({"$project": {"_id": 0, "status": 1, "amount": 1}}),
            ])?
            .len();
        out.push(("aggregate_limit".into(), ms(started.elapsed()), rows));
    }

    if only
        .as_deref()
        .is_none_or(|op| op == "aggregate_limit_warm")
    {
        let mut times = Vec::new();
        for _ in 0..5 {
            let started = Instant::now();
            let rows = coll
                .aggregate(&[
                    json!({"$match": {"status": "paid"}}),
                    json!({"$limit": 100}),
                    json!({"$project": {"_id": 0, "status": 1, "amount": 1}}),
                ])?
                .len();
            times.push(started.elapsed());
            assert_eq!(rows, 100);
        }
        times.sort_unstable();
        out.push((
            "aggregate_limit_warm".into(),
            ms(times[times.len() / 2]),
            100,
        ));
    }

    if only.as_deref().is_none_or(|op| op == "count_status") {
        let started = Instant::now();
        let rows = coll.count(&json!({"status": "paid"}))?;
        out.push(("count_status".into(), ms(started.elapsed()), rows));
    }

    println!("{label} done");
    Ok(out)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let std_dir = args.get(1).ok_or("standard dir")?;
    let col_dir = args.get(2).ok_or("columnar dir")?;
    let name = args.get(3).map(String::as_str).unwrap_or("docs");
    if let Ok(only) = std::env::var("SPOT_OP") {
        let standard = run("standard", std_dir, name)?
            .into_iter()
            .filter(|(op, _, _)| op == &only)
            .collect::<Vec<_>>();
        let columnar = run("columnar", col_dir, name)?
            .into_iter()
            .filter(|(op, _, _)| op == &only)
            .collect::<Vec<_>>();
        print(&standard, &columnar);
        return Ok(());
    }
    let standard = run("standard", std_dir, name)?;
    let columnar = run("columnar", col_dir, name)?;
    print(&standard, &columnar);
    Ok(())
}

fn print(standard: &SpotRows, columnar: &SpotRows) {
    println!("\n| op | std ms | col ms | ratio | rows |");
    println!("|---|---:|---:|---:|---:|");
    for (key, std_ms, rows) in standard {
        if let Some((_, col_ms, col_rows)) = columnar.iter().find(|(op, _, _)| op == key) {
            println!(
                "| {key} | {std_ms:.3} | {col_ms:.3} | {:.3} | {rows}/{col_rows} |",
                col_ms / std_ms
            );
        }
    }
}
