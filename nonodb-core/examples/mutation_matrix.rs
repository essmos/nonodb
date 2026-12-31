//! Mutation API comparison on copied stores.
//!
//! Usage: mutation_matrix <std-source-dir> <col-source-dir> [work-root]
//! The harness copies both LMDB directories to `work-root` first, so the
//! source stores are never modified. Timings are medians of repeated runs.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use heed::CompactionOption;
use nonodb_core::{
    columnar::Settings as ColumnarSettings, CollectionProfile, FindAndModifyOptions, Store,
};
use serde_json::{json, Value};

type MutationRow = (String, f64, f64);

fn ms(value: Duration) -> f64 {
    value.as_secs_f64() * 1000.0
}

fn median(mut values: Vec<Duration>) -> Duration {
    values.sort_unstable();
    values[values.len() / 2]
}

fn copy_dir(src: &Path, dst: &Path) -> Result<(), Box<dyn std::error::Error>> {
    if dst.exists() {
        std::fs::remove_dir_all(dst)?;
    }
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

fn doc(prefix: &str, i: usize) -> Value {
    json!({
        "_id": format!("{prefix}-{i:08}"),
        "ts": 1_800_000_000_000i64 + i as i64,
        "user": format!("mut-{}", i % 100),
        "region": (["eu", "us", "apac"][i % 3]),
        "status": format!("mut-{prefix}"),
        "amount": i as f64 / 3.0,
        "qty": i % 97,
        "flag": true,
        "tags": [i % 5],
        "nested": {
            "a": i,
            "b": "mut",
            "device": {"os": "Android", "browser": "Chrome"},
        },
    })
}

fn cleanup(coll: &nonodb_core::Collection<'_>, prefix: &str) -> nonodb_core::Result<()> {
    coll.delete(&json!({"status": format!("mut-{prefix}")}), true)?;
    Ok(())
}

fn run(label: &str, dir: &Path) -> Result<Vec<MutationRow>, Box<dyn std::error::Error>> {
    let map_size = std::env::var("NONODB_MAP_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(4usize * 1024 * 1024 * 1024);
    let store = Store::open_with_map_size(dir, map_size)?;
    // Compare mutation mechanics, not differing history retention defaults.
    store.set_collection_history("docs", 0)?;
    let is_columnar = store.columnar_settings("docs")?.is_some();
    let coll = store.collection("docs")?;
    let mut out: Vec<MutationRow> = Vec::new();

    // collection lifecycle: create and drop an auxiliary collection in the same profile.
    let aux = "mutation_aux";
    let started = Instant::now();
    if is_columnar {
        store.create_columnar_collection(aux, &ColumnarSettings::default())?;
    } else {
        store.create_collection(aux, CollectionProfile::Standard)?;
    }
    out.push(("create_collection".into(), ms(started.elapsed()), 1.0));
    if is_columnar {
        let aux_coll = store.collection(aux)?;
        let docs: Vec<Value> = (0..1_000).map(|i| doc("aux", i)).collect();
        let mut wtxn = store.write_txn()?;
        aux_coll.insert_many_txn(&mut wtxn, &docs)?;
        wtxn.commit()?;
        let started = Instant::now();
        store.seal_columnar(aux)?;
        out.push(("seal_columnar".into(), ms(started.elapsed()), 1_000.0));
        let started = Instant::now();
        store.compact_columnar(aux)?;
        out.push(("compact_columnar".into(), ms(started.elapsed()), 1_000.0));
    }
    let started = Instant::now();
    let dropped = store.drop_collection(aux)?;
    assert!(dropped);
    out.push(("drop_collection".into(), ms(started.elapsed()), 1.0));

    // insert single: five independent inserts, each measured then removed.
    let mut times = Vec::new();
    for run in 0..5 {
        let id = format!("mut-single-{run}");
        let body = doc(&id, 0);
        let started = Instant::now();
        coll.insert_one(body)?;
        times.push(started.elapsed());
        coll.delete(&json!({"_id": id}), false)?;
    }
    out.push(("insert_single".into(), ms(median(times)), 1.0));

    // insert batch: 1000 documents, five runs, cleanup outside the timed block.
    let mut times = Vec::new();
    for run in 0..5 {
        let prefix = format!("mut-batch-{run}");
        let docs: Vec<Value> = (0..1_000).map(|i| doc(&prefix, i)).collect();
        let started = Instant::now();
        let mut wtxn = store.write_txn()?;
        coll.insert_many_txn(&mut wtxn, &docs)?;
        wtxn.commit()?;
        times.push(started.elapsed());
        cleanup(&coll, &prefix)?;
        // Standard deletes remove the rows physically. Columnar staging keeps
        // tombstones until maintenance, so seal here to compare the next batch
        // against the same clean state (outside the timed block).
        if is_columnar {
            store.seal_columnar("docs")?;
        }
    }
    out.push(("insert_batch_1000".into(), ms(median(times)), 1_000.0));

    // update single
    let mut times = Vec::new();
    for run in 0..5 {
        let prefix = format!("mut-upd-one-{run}");
        let id = format!("{prefix}-00000000");
        coll.insert_one(doc(&prefix, 0))?;
        let started = Instant::now();
        let changed = coll.update(&json!({"_id": id}), &json!({"$inc": {"qty": 1}}), false)?;
        times.push(started.elapsed());
        assert_eq!(changed, 1);
        cleanup(&coll, &prefix)?;
    }
    out.push(("update_single".into(), ms(median(times)), 1.0));

    // nested $set on a dotted path (single document)
    let mut times = Vec::new();
    for run in 0..5 {
        let prefix = format!("mut-nested-set-{run}");
        let id = format!("{prefix}-00000000");
        coll.insert_one(doc(&prefix, 0))?;
        let started = Instant::now();
        let changed = coll.update(
            &json!({"_id": id}),
            &json!({"$set": {"nested.a": run + 1}}),
            false,
        )?;
        times.push(started.elapsed());
        assert_eq!(changed, 1);
        cleanup(&coll, &prefix)?;
    }
    out.push(("update_nested_set".into(), ms(median(times)), 1.0));

    // nested $unset on a dotted path (single document)
    let mut times = Vec::new();
    for run in 0..5 {
        let prefix = format!("mut-nested-unset-{run}");
        let id = format!("{prefix}-00000000");
        coll.insert_one(doc(&prefix, 0))?;
        let started = Instant::now();
        let changed = coll.update(
            &json!({"_id": id}),
            &json!({"$unset": {"nested.b": ""}}),
            false,
        )?;
        times.push(started.elapsed());
        assert_eq!(changed, 1);
        cleanup(&coll, &prefix)?;
    }
    out.push(("update_nested_unset".into(), ms(median(times)), 1.0));

    // deep nested $set below an object below the root
    let mut times = Vec::new();
    for run in 0..5 {
        let prefix = format!("mut-deep-set-{run}");
        let id = format!("{prefix}-00000000");
        coll.insert_one(doc(&prefix, 0))?;
        let started = Instant::now();
        let changed = coll.update(
            &json!({"_id": id}),
            &json!({"$set": {"nested.device.os": "iOS"}}),
            false,
        )?;
        times.push(started.elapsed());
        assert_eq!(changed, 1);
        cleanup(&coll, &prefix)?;
    }
    out.push(("update_deep_nested_set".into(), ms(median(times)), 1.0));

    // nested $set across 1000 matching documents
    let mut times = Vec::new();
    for run in 0..5 {
        let prefix = format!("mut-nested-many-{run}");
        let docs: Vec<Value> = (0..1_000).map(|i| doc(&prefix, i)).collect();
        {
            let mut wtxn = store.write_txn()?;
            coll.insert_many_txn(&mut wtxn, &docs)?;
            wtxn.commit()?;
        }
        let filter = json!({"status": format!("mut-{prefix}")});
        let started = Instant::now();
        let changed = coll.update(&filter, &json!({"$set": {"nested.a": 999}}), true)?;
        times.push(started.elapsed());
        assert_eq!(changed, 1_000);
        cleanup(&coll, &prefix)?;
    }
    out.push((
        "update_nested_multi_1000".into(),
        ms(median(times)),
        1_000.0,
    ));

    // update multi: 1000 matching docs
    let mut times = Vec::new();
    for run in 0..5 {
        let prefix = format!("mut-upd-many-{run}");
        let docs: Vec<Value> = (0..1_000).map(|i| doc(&prefix, i)).collect();
        {
            let mut wtxn = store.write_txn()?;
            coll.insert_many_txn(&mut wtxn, &docs)?;
            wtxn.commit()?;
        }
        let filter = json!({"status": format!("mut-{prefix}")});
        let started = Instant::now();
        let changed = coll.update(&filter, &json!({"$inc": {"qty": 1}}), true)?;
        times.push(started.elapsed());
        assert_eq!(changed, 1_000);
        cleanup(&coll, &prefix)?;
    }
    out.push(("update_multi_1000".into(), ms(median(times)), 1_000.0));

    // replace single (replacement document, _id preserved)
    let mut times = Vec::new();
    for run in 0..5 {
        let prefix = format!("mut-repl-{run}");
        let id = format!("{prefix}-00000000");
        coll.insert_one(doc(&prefix, 0))?;
        let replacement = json!({
            "_id": id,
            "ts": 1_900_000_000_000i64,
            "status": format!("mut-{prefix}"),
            "amount": 42.0,
            "qty": 7,
            "nested": {"a": 7, "b": "replaced"},
        });
        let started = Instant::now();
        let changed = coll.update(&json!({"_id": id}), &replacement, false)?;
        times.push(started.elapsed());
        assert_eq!(changed, 1);
        cleanup(&coll, &prefix)?;
    }
    out.push(("replace_single".into(), ms(median(times)), 1.0));

    // upsert single
    let mut times = Vec::new();
    for run in 0..5 {
        let id = format!("mut-upsert-{run}");
        let filter = json!({"_id": id});
        let started = Instant::now();
        let outcome = coll.update_opts(
            &filter,
            &json!({"$set": {"qty": 5, "status": "mut-upsert"}}),
            false,
            true,
        )?;
        times.push(started.elapsed());
        assert_eq!(
            outcome
                .upserted_id
                .as_ref()
                .and_then(|value| value.as_str()),
            Some(id.as_str())
        );
        coll.delete(&filter, false)?;
    }
    out.push(("upsert_single".into(), ms(median(times)), 1.0));

    // findAndModify single
    let mut times = Vec::new();
    for run in 0..5 {
        let prefix = format!("mut-fam-{run}");
        let id = format!("{prefix}-00000000");
        coll.insert_one(doc(&prefix, 0))?;
        let filter = json!({"_id": id});
        let update = json!({"$inc": {"qty": 1}});
        let opts = FindAndModifyOptions {
            filter: &filter,
            update: Some(&update),
            sort: &[],
            new: true,
            upsert: false,
            remove: false,
            array_filters: &[],
            projection: None,
        };
        let started = Instant::now();
        let mut wtxn = store.write_txn()?;
        let outcome = coll.find_and_modify_txn(&mut wtxn, &opts)?;
        wtxn.commit()?;
        times.push(started.elapsed());
        assert_eq!(outcome.modified, 1);
        cleanup(&coll, &prefix)?;
    }
    out.push(("find_and_modify_single".into(), ms(median(times)), 1.0));

    // delete single
    let mut times = Vec::new();
    for run in 0..5 {
        let prefix = format!("mut-del-one-{run}");
        let id = format!("{prefix}-00000000");
        coll.insert_one(doc(&prefix, 0))?;
        let started = Instant::now();
        let removed = coll.delete(&json!({"_id": id}), false)?;
        times.push(started.elapsed());
        assert_eq!(removed, 1);
    }
    out.push(("delete_single".into(), ms(median(times)), 1.0));

    // delete multi: 1000 docs
    let mut times = Vec::new();
    for run in 0..5 {
        let prefix = format!("mut-del-many-{run}");
        let docs: Vec<Value> = (0..1_000).map(|i| doc(&prefix, i)).collect();
        {
            let mut wtxn = store.write_txn()?;
            coll.insert_many_txn(&mut wtxn, &docs)?;
            wtxn.commit()?;
        }
        let filter = json!({"status": format!("mut-{prefix}")});
        let started = Instant::now();
        let removed = coll.delete(&filter, true)?;
        times.push(started.elapsed());
        assert_eq!(removed, 1_000);
    }
    out.push(("delete_multi_1000".into(), ms(median(times)), 1_000.0));

    eprintln!("{label} mutation ops done");
    let size = store.storage_stats()?;
    out.push((
        "storage_total_bytes".into(),
        size.collection_bytes as f64,
        1.0,
    ));
    out.push(("storage_records".into(), size.total_records as f64, 1.0));

    eprintln!("{label} maintenance vacuum");
    // Offline vacuum equivalent: compact a copy through LMDB's copy API.
    let vacuum_path = dir.join("data.mdb.vacuum");
    let started = Instant::now();
    let file = store
        .env()
        .copy_to_file(&vacuum_path, CompactionOption::Enabled)?;
    file.sync_all()?;
    out.push(("vacuum".into(), ms(started.elapsed()), 1.0));
    out.push((
        "vacuum_after_bytes".into(),
        std::fs::metadata(&vacuum_path)?.len() as f64,
        1.0,
    ));
    std::fs::remove_file(&vacuum_path)?;

    drop(coll);
    drop(store);

    println!("{label} done");
    Ok(out)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let std_src = args.get(1).ok_or("standard source dir")?;
    let col_src = args.get(2).ok_or("columnar source dir")?;
    let root = PathBuf::from(
        args.get(3)
            .map(String::as_str)
            .unwrap_or("data/.mutation-matrix"),
    );
    let std_dir = root.join("std");
    let col_dir = root.join("col");
    copy_dir(Path::new(std_src), &std_dir)?;
    copy_dir(Path::new(col_src), &col_dir)?;
    let columnar_first = std::env::var("MUTATION_COLUMNAR_FIRST")
        .ok()
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"));
    let (std, col) = if columnar_first {
        let col = run("columnar", &col_dir)?;
        let std = run("standard", &std_dir)?;
        (std, col)
    } else {
        let std = run("standard", &std_dir)?;
        let col = run("columnar", &col_dir)?;
        (std, col)
    };

    println!("\n| operation | std ms | col ms | ratio | work units |");
    println!("|---|---:|---:|---:|---:|");
    for (key, std_ms, units) in &std {
        if let Some((_, col_ms, _)) = col.iter().find(|(name, _, _)| name == key) {
            println!(
                "| {key} | {std_ms:.3} | {col_ms:.3} | {:.3} | {units:.0} |",
                col_ms / std_ms
            );
        }
    }
    for (key, col_ms, units) in &col {
        if !std.iter().any(|(name, _, _)| name == key) {
            println!("| {key} | n/a | {col_ms:.3} | n/a | {units:.0} |");
        }
    }
    println!("\nTSV key\tstd_ms\tcol_ms\tratio\tunits");
    for (key, std_ms, units) in &std {
        if let Some((_, col_ms, _)) = col.iter().find(|(name, _, _)| name == key) {
            println!(
                "TSV\t{key}\t{std_ms:.6}\t{col_ms:.6}\t{:.6}\t{units:.0}",
                col_ms / std_ms
            );
        }
    }
    Ok(())
}
