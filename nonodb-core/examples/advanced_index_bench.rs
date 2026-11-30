//! Create/search/drop timing for index types whose fields are absent from the
//! canonical analytics dataset: geo, text, fuzzy, vector.
//! Usage: advanced_index_bench <std-dir> <col-dir> [docs]

use std::time::{Duration, Instant};

use nonodb_core::columnar::Settings;
use nonodb_core::{CollectionProfile, Store, VectorMetric};
use serde_json::{json, Value};

#[derive(Default)]
struct Row {
    create_ms: f64,
    query_ms: f64,
    rows: usize,
    note: String,
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

fn docs_one(i: usize) -> Value {
    let lon = -10.0 + (i % 100) as f64 * 0.2;
    let lat = 40.0 + (i / 100) as f64 * 0.01;
    json!({
        "_id": format!("adv-{i:08}"),
        "cat": i % 10,
        "loc": {"type": "Point", "coordinates": [lon, lat]},
        "body": format!("quick brown fox number {i} jumps over the lazy dog"),
        "name": format!("hello world {i}"),
        "emb": [(i % 7) as f64, (i % 5) as f64, (i % 3) as f64, 1.0],
    })
}

fn make_store(
    dir: &str,
    columnar: bool,
    count: usize,
) -> Result<Store, Box<dyn std::error::Error>> {
    let _ = std::fs::remove_dir_all(dir);
    let store = Store::open_with_map_size(dir, 2usize * 1024 * 1024 * 1024)?;
    if columnar {
        store.create_columnar_collection("docs", &Settings::default())?;
    } else {
        store.create_collection("docs", CollectionProfile::Standard)?;
    }
    let mut written = 0usize;
    while written < count {
        let end = (written + 1_000).min(count);
        let chunk: Vec<Value> = (written..end).map(docs_one).collect();
        let mut wtxn = store.write_txn()?;
        store
            .collection_in(&mut wtxn, "docs")?
            .insert_many_txn(&mut wtxn, &chunk)?;
        wtxn.commit()?;
        written = end;
        if written.is_multiple_of(100_000) {
            eprintln!("inserted {written}/{count}");
        }
    }
    if columnar {
        store.seal_columnar("docs")?;
    }
    Ok(store)
}

fn timed<T>(f: impl FnOnce() -> nonodb_core::Result<T>) -> (f64, Result<T, nonodb_core::Error>) {
    let started = Instant::now();
    let out = f();
    (ms(started.elapsed()), out)
}

fn run(store: &Store) -> Result<Vec<(String, Row)>, Box<dyn std::error::Error>> {
    let coll = store.collection("docs")?;
    let mut out = Vec::new();
    let only = std::env::var("ADV_ONLY").ok();

    if only.as_deref().is_none_or(|value| value == "geo") {
        let mut row = Row::default();
        let (ms_create, res) = timed(|| coll.create_geo_index("loc"));
        row.create_ms = ms_create;
        if let Err(e) = res {
            row.note = e.to_string();
        } else {
            let (query_ms, res) = timed(|| {
                coll.find(&nonodb_core::FindQuery {
                    filter: json!({"loc": {"$geoWithin": {"$box": [[-5.0, 40.0], [5.0, 45.0]]}}}),
                    limit: Some(10),
                    ..Default::default()
                })
            });
            row.query_ms = query_ms;
            match res {
                Ok(v) => row.rows = v.len(),
                Err(e) => row.note = e.to_string(),
            }
            let _ = coll.drop_index("loc")?;
        }
        out.push(("geo".into(), row));
    }

    if only.as_deref().is_none_or(|value| value == "text") {
        let mut row = Row::default();
        let (ms_create, res) = timed(|| coll.create_text_index("body"));
        row.create_ms = ms_create;
        if let Err(e) = res {
            row.note = e.to_string();
        } else {
            let (query_ms, res) =
                timed(|| coll.search("body", "quick fox", &json!({}), 0, Some(10)));
            row.query_ms = query_ms;
            match res {
                Ok(v) => row.rows = v.len(),
                Err(e) => row.note = e.to_string(),
            }
            let _ = coll.drop_text_index("body")?;
        }
        out.push(("text".into(), row));
    }

    if only.as_deref().is_none_or(|value| value == "fuzzy") {
        let mut row = Row::default();
        let (ms_create, res) = timed(|| coll.create_fuzzy_index("name"));
        row.create_ms = ms_create;
        if let Err(e) = res {
            row.note = e.to_string();
        } else {
            let (query_ms, res) =
                timed(|| coll.fuzzy_search("name", "hello world", 2, &json!({}), Some(10)));
            row.query_ms = query_ms;
            match res {
                Ok(v) => row.rows = v.len(),
                Err(e) => row.note = e.to_string(),
            }
            let _ = coll.drop_fuzzy_index("name")?;
        }
        out.push(("fuzzy".into(), row));
    }

    if only.as_deref().is_none_or(|value| value == "vector") {
        let mut row = Row::default();
        let (ms_create, res) = timed(|| coll.create_vector_index("emb", 4, VectorMetric::Cosine));
        row.create_ms = ms_create;
        if let Err(e) = res {
            row.note = e.to_string();
        } else {
            let (query_ms, res) =
                timed(|| coll.vector_search("emb", &[1.0, 1.0, 1.0, 1.0], &json!({}), 0, Some(10)));
            row.query_ms = query_ms;
            match res {
                Ok(v) => row.rows = v.len(),
                Err(e) => row.note = e.to_string(),
            }
            let _ = coll.drop_vector_index("emb")?;
        }
        out.push(("vector".into(), row));
    }

    Ok(out)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let std_dir = args.get(1).ok_or("std dir")?;
    let col_dir = args.get(2).ok_or("col dir")?;
    let count = args
        .get(3)
        .map(String::as_str)
        .unwrap_or("50000")
        .parse::<usize>()?;
    eprintln!("standard store");
    let std_store = make_store(std_dir, false, count)?;
    eprintln!("standard run");
    let std = run(&std_store)?;
    drop(std_store);
    eprintln!("columnar store");
    let col_store = make_store(col_dir, true, count)?;
    eprintln!("columnar run");
    let col = run(&col_store)?;
    println!("| index | std create ms | col create ms | create ratio | std query ms | col query ms | query ratio | rows std/col | notes |");
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---|");
    for (name, s) in &std {
        let c = col.iter().find(|(n, _)| n == name).map(|(_, r)| r).unwrap();
        let cr = if s.create_ms > 0.0 {
            format!("{:.3}", c.create_ms / s.create_ms)
        } else {
            "-".into()
        };
        let qr = if s.query_ms > 0.0 {
            format!("{:.3}", c.query_ms / s.query_ms)
        } else {
            "-".into()
        };
        let note = [s.note.as_str(), c.note.as_str()]
            .into_iter()
            .filter(|x| !x.is_empty())
            .collect::<Vec<_>>()
            .join("; ");
        println!(
            "| {name} | {:.3} | {:.3} | {cr} | {:.3} | {:.3} | {qr} | {}/{} | {note} |",
            s.create_ms, c.create_ms, s.query_ms, c.query_ms, s.rows, c.rows
        );
    }
    Ok(())
}
