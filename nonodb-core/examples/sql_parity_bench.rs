//! Standard-vs-columnar SQL latency matrix.
//!
//! Usage:
//!   cargo run --release -p nonodb-core --example sql_parity_bench -- \
//!     <std-dir> <col-dir> [docs] [iters]

use std::time::Instant;

use nonodb_core::sql::PreparedSql;
use nonodb_core::{Collection, CollectionProfile, Store};
use serde_json::{json, Value};

fn sql<'a>(
    store: &'a Store,
    query: &str,
    collection: &'a Collection<'a>,
    params: &[Value],
    iters: usize,
) -> Result<(f64, usize), Box<dyn std::error::Error>> {
    let prepared = PreparedSql::parse(query)?;
    for _ in 0..2 {
        let _ = prepared.execute(collection, params)?;
    }
    let mut times = Vec::with_capacity(iters);
    let mut rows = 0;
    for _ in 0..iters {
        let started = Instant::now();
        rows = prepared.execute(collection, params)?.len();
        times.push(started.elapsed().as_secs_f64() * 1000.0);
    }
    times.sort_by(f64::total_cmp);
    let median = times.get(times.len() / 2).copied().unwrap_or(0.0);
    let _ = store;
    Ok((median, rows))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let std_dir = args
        .get(1)
        .ok_or("usage: <std-dir> <col-dir> [docs] [iters]")?;
    let col_dir = args
        .get(2)
        .ok_or("usage: <std-dir> <col-dir> [docs] [iters]")?;
    let docs = args
        .get(3)
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(100_000);
    let iters = args
        .get(4)
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(9);

    std::fs::create_dir_all(std_dir)?;
    std::fs::create_dir_all(col_dir)?;
    let std_store = Store::open(std_dir)?;
    let col_store = Store::open(col_dir)?;
    let std_coll = std_store.create_collection("sqlbench", CollectionProfile::Standard)?;
    let col_coll = col_store
        .create_columnar_collection("sqlbench", &nonodb_core::columnar::Settings::default())?;

    for offset in (0..docs).step_by(1_000) {
        let end = (offset + 1_000).min(docs);
        let batch: Vec<Value> = (offset..end)
            .map(|i| {
                json!({
                    "_id": format!("row{i:09}"),
                    "seq": i,
                    "name": format!("user{i:07}"),
                    "team": format!("t{:03}", i % 100),
                    "age": 18 + (i % 60),
                    "score": i % 1_000,
                    "active": i % 2 == 0,
                })
            })
            .collect();
        let mut wtxn = std_store.write_txn()?;
        std_coll.insert_many_txn(&mut wtxn, &batch)?;
        wtxn.commit()?;
        let mut wtxn = col_store.write_txn()?;
        col_coll.insert_many_txn(&mut wtxn, &batch)?;
        wtxn.commit()?;
    }
    col_store.seal_columnar("sqlbench")?;
    std_coll.create_index("seq", true)?;
    std_coll.create_index("team", false)?;
    col_coll.create_index("seq", true)?;
    col_coll.create_index("team", false)?;

    let cases: Vec<(&str, &str, Vec<Value>)> = vec![
        ("COUNT(*)", "SELECT COUNT(*) AS n FROM sqlbench", vec![]),
        (
            "GROUP BY team",
            "SELECT team, COUNT(*) AS n, SUM(score) AS total FROM sqlbench GROUP BY team ORDER BY team",
            vec![],
        ),
        (
            "DISTINCT aggregates",
            "SELECT COUNT(DISTINCT score) AS n, SUM(DISTINCT score) AS total, \
             AVG(DISTINCT score) AS average, MIN(DISTINCT score) AS smallest, \
             MAX(DISTINCT score) AS largest FROM sqlbench",
            vec![],
        ),
        (
            "indexed equality",
            "SELECT name, age, team FROM sqlbench WHERE seq = $1",
            vec![json!(docs / 2)],
        ),
        (
            "filtered aggregate",
            "SELECT team, COUNT(*) AS n, SUM(score) AS total FROM sqlbench \
             WHERE active = TRUE AND score >= $1 GROUP BY team ORDER BY team",
            vec![json!(500)],
        ),
        (
            "ORDER BY LIMIT",
            "SELECT seq, score FROM sqlbench ORDER BY score DESC, seq ASC LIMIT 20",
            vec![],
        ),
    ];

    println!("| case | standard ms | columnar ms | ratio | std rows | col rows |");
    println!("|---|---:|---:|---:|---:|---:|");
    let mut bad = Vec::new();
    for (name, query, params) in cases {
        let (standard, std_rows) = sql(&std_store, query, &std_coll, &params, iters)?;
        let (columnar, col_rows) = sql(&col_store, query, &col_coll, &params, iters)?;
        if std_rows != col_rows {
            return Err(format!("{name}: row mismatch {std_rows} != {col_rows}").into());
        }
        let ratio = if standard > 0.0 {
            columnar / standard
        } else {
            f64::NAN
        };
        // Sub-50µs rows are timer/scheduler noise; sub-millisecond rows may
        // carry up to 20µs of excess, matching the CI gate's timer floors.
        let noisy = standard < 0.05 || (standard < 0.5 && columnar - standard <= 0.020);
        if ratio > 1.0 && !noisy {
            bad.push((name, standard, columnar, ratio));
        }
        println!(
            "| {name} | {standard:.3} | {columnar:.3} | {ratio:.3} | {std_rows} | {col_rows} |"
        );
    }
    if !bad.is_empty() {
        return Err(format!("SQL cases over 1.0x: {bad:?}").into());
    }
    Ok(())
}
