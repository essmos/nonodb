//! Focused write-only 100M comparison. Keeps cache pressure low and reports
//! medians over repeated operations so one cold commit does not dominate.
//! Usage: write_compare_100m <standard-dir> <standard-coll> <columnar-dir> <columnar-coll>

use std::time::{Duration, Instant};

use nonodb_core::Store;
use serde_json::{json, Value};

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

fn us(value: Duration) -> f64 {
    value.as_secs_f64() * 1_000_000.0
}

fn median(mut values: Vec<Duration>) -> Duration {
    values.sort_unstable();
    values[values.len() / 2]
}

fn cleanup(coll: &nonodb_core::Collection<'_>) -> Result<(), Box<dyn std::error::Error>> {
    coll.delete(&json!({"status": "bench"}), true)?;
    Ok(())
}

fn run(
    label: &str,
    dir: &str,
    name: &str,
) -> Result<Vec<(String, f64)>, Box<dyn std::error::Error>> {
    let store = Store::open_with_map_size(dir, 64usize * 1024 * 1024 * 1024)?;
    let coll = store.collection(name)?;
    cleanup(&coll)?;
    // Warm the writer, index and open-bucket paths once.
    {
        let warm: Vec<Value> = (0..1_000).map(|i| bench_doc("warm", i)).collect();
        let mut wtxn = store.write_txn()?;
        store
            .collection_in(&mut wtxn, name)?
            .insert_many_txn(&mut wtxn, &warm)?;
        wtxn.commit()?;
        cleanup(&coll)?;
    }
    // Start the timed section from an empty active bucket so an old open tail
    // from a previous experiment is not charged to the first batch.
    let _ = store.seal_columnar(name)?;
    cleanup(&coll)?;
    let mut out = Vec::new();

    // Batch insert: median over 5 runs. By default each run appends a fresh
    // key range and the cleanup happens after the batch section, so the
    // measurement is not dominated by free-list churn from the previous run.
    let keep_batches = std::env::var("BENCH_BATCH_APPEND").ok().as_deref() == Some("1");
    let mut batches = Vec::new();
    for run in 0..5 {
        let prefix = format!("bench-batch-{run}");
        let docs: Vec<Value> = (0..1_000).map(|i| bench_doc(&prefix, i)).collect();
        let started = Instant::now();
        let mut wtxn = store.write_txn()?;
        store
            .collection_in(&mut wtxn, name)?
            .insert_many_txn(&mut wtxn, &docs)?;
        wtxn.commit()?;
        batches.push(started.elapsed());
        if !keep_batches {
            cleanup(&coll)?;
        }
    }
    if keep_batches {
        cleanup(&coll)?;
    }
    out.push(("insert_batch_1000_us".into(), us(median(batches))));

    let single_id = coll.insert_one(bench_doc("bench-single", 0))?;
    let started = Instant::now();
    let changed = coll.update(
        &json!({"_id": single_id}),
        &json!({"$inc": {"qty": 1}}),
        false,
    )?;
    assert_eq!(changed, 1);
    out.push(("update_single_us".into(), us(started.elapsed())));

    let started = Instant::now();
    let removed = coll.delete(&json!({"_id": single_id}), false)?;
    assert_eq!(removed, 1);
    out.push(("delete_single_us".into(), us(started.elapsed())));

    let mut single_inserts = Vec::new();
    for run in 0..5 {
        let doc = bench_doc(&format!("bench-single-{run}"), 0);
        let started = Instant::now();
        coll.insert_one(doc)?;
        single_inserts.push(started.elapsed());
        cleanup(&coll)?;
    }
    out.push(("insert_single_us".into(), us(median(single_inserts))));

    // Multi update: insert a candidate set outside the timed section.
    let docs: Vec<Value> = (0..1_000).map(|i| bench_doc("bench-multi", i)).collect();
    {
        let mut wtxn = store.write_txn()?;
        store
            .collection_in(&mut wtxn, name)?
            .insert_many_txn(&mut wtxn, &docs)?;
        wtxn.commit()?;
    }
    let started = Instant::now();
    let changed = coll.update(
        &json!({"status": "bench"}),
        &json!({"$inc": {"qty": 1}}),
        true,
    )?;
    assert_eq!(changed, 1_000);
    out.push(("update_multi_ms".into(), us(started.elapsed()) / 1_000.0));

    let started = Instant::now();
    let removed = coll.delete(&json!({"status": "bench"}), true)?;
    assert_eq!(removed, 1_000);
    out.push(("delete_multi_ms".into(), us(started.elapsed()) / 1_000.0));

    // Reinsert for a clean multi-delete measurement.
    {
        let mut wtxn = store.write_txn()?;
        store
            .collection_in(&mut wtxn, name)?
            .insert_many_txn(&mut wtxn, &docs)?;
        wtxn.commit()?;
    }
    let started = Instant::now();
    let removed = coll.delete(&json!({"status": "bench"}), true)?;
    assert_eq!(removed, 1_000);
    out.push((
        "delete_multi_clean_ms".into(),
        us(started.elapsed()) / 1_000.0,
    ));

    println!("{label} done");
    Ok(out)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let std = run(
        "standard",
        args.get(1).ok_or("standard dir")?,
        args.get(2).map(String::as_str).unwrap_or("docs"),
    )?;
    let col = run(
        "columnar",
        args.get(3).ok_or("columnar dir")?,
        args.get(4).map(String::as_str).unwrap_or("docs"),
    )?;
    println!("\nWRITE RATIOS columnar/standard");
    for (key, value) in &std {
        if let Some((_, other)) = col.iter().find(|(name, _)| name == key) {
            println!(
                "{key} standard={value:.3} columnar={other:.3} ratio={:.3}",
                other / value
            );
        }
    }
    Ok(())
}
