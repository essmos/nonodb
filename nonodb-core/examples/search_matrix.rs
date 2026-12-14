//! Search operator matrix: text, fuzzy, vector and search_all, with ns/doc.
//!
//! Usage: search_matrix <dir> [docs] [output.tsv]

use std::time::{Duration, Instant};

use nonodb_core::search_all::{SearchAllRequest, SearchMode};
use nonodb_core::{Store, VectorMetric};
use serde_json::{json, Value};

fn doc(index: usize) -> Value {
    let words = [
        "alpha", "beta", "gamma", "delta", "epsilon", "rust", "database", "service",
    ];
    let body = (0..8)
        .map(|offset| words[(index + offset * 3) % words.len()])
        .collect::<Vec<_>>()
        .join(" ");
    let angle = index as f64 / 1_000.0;
    json!({
        "_id": format!("id-{index:09}"),
        "bucket": format!("b{}", index % 10),
        "body": body,
        "name": format!("name-{}", index % 10_000),
        "embedding": [angle.cos(), angle.sin()],
    })
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let dir = args
        .get(1)
        .ok_or("usage: search_matrix <dir> [docs] [output.tsv]")?;
    let total: usize = args
        .get(2)
        .and_then(|value| value.parse().ok())
        .unwrap_or(100_000);
    let out_path = args.get(3).cloned();
    let store = Store::open_with_map_size(dir, 4 * 1024 * 1024 * 1024)?;
    let coll = match store.collection("docs") {
        Ok(collection) => collection,
        Err(_) => {
            let settings = nonodb_core::columnar::Settings::default();
            store.create_columnar_collection("docs", &settings)?
        }
    };
    let existing = coll.count(&json!({}))? as usize;
    if existing < total {
        eprintln!("seeding {} docs (have {existing})", total - existing);
        for start in (existing..total).step_by(10_000) {
            let end = (start + 10_000).min(total);
            let batch: Vec<Value> = (start..end).map(doc).collect();
            let mut txn = store.write_txn()?;
            coll.insert_many_txn(&mut txn, &batch)?;
            txn.commit()?;
        }
    }
    let index_started = Instant::now();
    coll.create_text_segment_index("body")?;
    coll.create_fuzzy_segment_index("name")?;
    coll.create_vector_index("embedding", 2, VectorMetric::Cosine)?;
    coll.create_index("bucket", false)?;
    store.compact_columnar("docs")?;
    let index_ms = ms(index_started.elapsed());
    eprintln!(
        "index/compact ms={index_ms:.3} docs={}",
        coll.count(&json!({}))?
    );

    let mut rows: Vec<(String, String, usize, usize, f64)> = Vec::new();
    let mut timed =
        |case: &str, filter_name: &str, f: &mut dyn FnMut() -> nonodb_core::Result<Vec<Value>>| {
            let mut samples = Vec::with_capacity(3);
            let mut count = 0;
            for _ in 0..3 {
                let started = Instant::now();
                match f() {
                    Ok(result) => {
                        count = result.len();
                        samples.push(ms(started.elapsed()));
                    }
                    Err(error) => {
                        eprintln!("ERROR {case}: {error}");
                        return;
                    }
                }
            }
            samples.sort_by(f64::total_cmp);
            rows.push((case.into(), filter_name.into(), count, total, samples[1]));
        };

    for limit in [10usize, 100] {
        for (filter_name, filter) in [("none", json!({})), ("index", json!({"bucket": "b1"}))] {
            timed(&format!("text/limit={limit}"), filter_name, &mut || {
                coll.search("body", "alpha", &filter, 0, Some(limit))
            });
        }
    }
    timed("text/skip=100", "none", &mut || {
        coll.search("body", "alpha", &json!({}), 100, Some(10))
    });
    for distance in [1usize, 2] {
        timed(&format!("fuzzy/distance={distance}"), "none", &mut || {
            coll.fuzzy_search("name", "name-1234", distance, &json!({}), Some(10))
        });
    }
    for limit in [10usize, 100] {
        for (filter_name, filter) in [("none", json!({})), ("index", json!({"bucket": "b1"}))] {
            timed(&format!("vector/limit={limit}"), filter_name, &mut || {
                coll.vector_search("embedding", &[1.0, 0.0], &filter, 0, Some(limit))
            });
        }
    }

    let request = SearchAllRequest {
        coll: "docs".into(),
        mode: SearchMode::Lexical,
        query: None,
        fields: Vec::new(),
        vector: None,
        vector_field: None,
        filter: Value::Null,
        skip: 0,
        limit: Some(10),
        max_distance: None,
        rrf_k: None,
    };
    let cases = [
        (
            "search_all/lexical",
            SearchAllRequest {
                mode: SearchMode::Lexical,
                query: Some("alpha".into()),
                ..request.clone()
            },
        ),
        (
            "search_all/fuzzy",
            SearchAllRequest {
                mode: SearchMode::Fuzzy,
                query: Some("name-1234".into()),
                fields: vec!["name".into()],
                max_distance: Some(1),
                ..request.clone()
            },
        ),
        (
            "search_all/vector",
            SearchAllRequest {
                mode: SearchMode::Vector,
                vector: Some(vec![1.0, 0.0]),
                vector_field: Some("embedding".into()),
                ..request.clone()
            },
        ),
        (
            "search_all/hybrid",
            SearchAllRequest {
                mode: SearchMode::Hybrid,
                query: Some("alpha".into()),
                vector: Some(vec![1.0, 0.0]),
                vector_field: Some("embedding".into()),
                ..request.clone()
            },
        ),
    ];
    for (case, request) in cases {
        timed(case, "none", &mut || {
            coll.search_all(&request).map(|response| response.results)
        });
    }

    let header = "case\tfilter\trows\tdocs\tp50_ms\tns_doc";
    if let Some(path) = &out_path {
        use std::io::Write;
        let mut file = std::fs::File::create(path)?;
        writeln!(file, "{header}")?;
        for row in &rows {
            writeln!(
                file,
                "{}\t{}\t{}\t{}\t{:.3}\t{:.3}",
                row.0,
                row.1,
                row.2,
                row.3,
                row.4,
                row.4 * 1_000_000.0 / row.3.max(1) as f64
            )?;
        }
    }
    println!("{header}");
    for row in &rows {
        println!(
            "{}\t{}\t{}\t{}\t{:.3}\t{:.3}",
            row.0,
            row.1,
            row.2,
            row.3,
            row.4,
            row.4 * 1_000_000.0 / row.3.max(1) as f64
        );
    }
    eprintln!("search matrix cases={}", rows.len());
    Ok(())
}
