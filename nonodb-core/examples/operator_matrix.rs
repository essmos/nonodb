//! Focused group/aggregation operator matrix with ns/doc reporting.
//!
//! Usage:
//!   operator_matrix <dir> [docs] [output.tsv]
//!
//! The fixture is created and compacted on first use. It contains string,
//! numeric and date-like (epoch-ms) keys at cardinalities 4, 1k and 1M, a
//! flat `amount` metric and a nested metric object.

use std::time::Instant;

use nonodb_core::Store;
use serde_json::{json, Value};

fn doc(index: usize) -> Value {
    let base = 1_700_000_000_000i64;
    json!({
        "_id": format!("id-{index:09}"),
        "g4": format!("s{}", index % 4),
        "g1k": format!("s{}", index % 1_000),
        "g1m": format!("s{index}"),
        "n4": index % 4,
        "n1k": index % 1_000,
        "n1m": index,
        "d4": base + (index % 4) as i64 * 86_400_000,
        "d1k": base + (index % 1_000) as i64 * 86_400_000,
        "d1m": base + index as i64 * 86_400_000,
        "amount": (index * 37) % 1_000,
        "score": (index % 1_000) as f64 / 10.0,
        "nested": {
            "g4": format!("s{}", index % 4),
            "g1k": format!("s{}", index % 1_000),
            "amount": (index * 37) % 1_000,
        }
    })
}

fn acc(name: &str, field: &str) -> Value {
    let source = format!("${field}");
    match name {
        "sum" => json!({"$sum": source}),
        "avg" => json!({"$avg": source}),
        "min" => json!({"$min": source}),
        "max" => json!({"$max": source}),
        "count" => json!({"$sum": 1}),
        "stdDevPop" => json!({"$stdDevPop": source}),
        "percentile" => {
            json!({"$percentile": {"input": source, "p": [0.5, 0.95], "method": "approximate"}})
        }
        "first" => json!({"$first": source}),
        "last" => json!({"$last": source}),
        _ => unreachable!(),
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let dir = args
        .get(1)
        .ok_or("usage: operator_matrix <dir> [docs] [output.tsv]")?;
    let total: usize = args
        .get(2)
        .and_then(|value| value.parse().ok())
        .unwrap_or(1_000_000);
    let out_path = args.get(3).cloned();
    let store = Store::open_with_map_size(dir, 8 * 1024 * 1024 * 1024)?;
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
        store.compact_columnar("docs")?;
    }
    eprintln!("collection docs={}", coll.count(&json!({}))?);
    for field in ["g4", "n1k", "d1k"] {
        let _ = coll.create_index(field, false);
    }

    let mut rows: Vec<(
        String,
        String,
        String,
        String,
        String,
        String,
        usize,
        usize,
        f64,
    )> = Vec::new();
    let mut run = |case: String,
                   card: String,
                   key_type: String,
                   key: String,
                   acc_name: String,
                   filter_name: String,
                   filter: Value| {
        let pipeline = vec![
            json!({"$match": filter}),
            json!({"$group": {"_id": key.clone(), "value": acc(&acc_name, "amount")}}),
            json!({"$sort": {"_id": 1}}),
            json!({"$limit": 10}),
        ];
        let started = Instant::now();
        match coll.aggregate(&pipeline) {
            Ok(result) => {
                let elapsed = started.elapsed().as_secs_f64() * 1000.0;
                rows.push((
                    case,
                    card,
                    key_type,
                    key,
                    acc_name,
                    filter_name,
                    total,
                    result.len(),
                    elapsed,
                ));
            }
            Err(error) => eprintln!("ERROR {pipeline:?}: {error}"),
        }
    };

    let cards = [
        ("4", "g4", "n4", "d4"),
        ("1k", "g1k", "n1k", "d1k"),
        ("1M", "g1m", "n1m", "d1m"),
    ];
    let types = [("string", 1usize), ("number", 2usize), ("date", 3usize)];
    let accumulators = [
        "sum",
        "avg",
        "min",
        "max",
        "count",
        "stdDevPop",
        "percentile",
        "first",
        "last",
    ];
    for (card, g, n, d) in cards {
        for (key_type, slot) in types {
            let field = [g, n, d][slot - 1];
            for acc_name in accumulators {
                run(
                    format!("acc/{card}/{key_type}/{acc_name}"),
                    card.into(),
                    key_type.into(),
                    format!("${field}"),
                    acc_name.into(),
                    "none".into(),
                    json!({}),
                );
            }
        }
    }

    let filters = [
        ("none", json!({})),
        ("scan", json!({"score": {"$gte": 0}})),
        ("index", json!({"g4": "s1"})),
    ];
    for (card, g, n, d) in cards {
        for (key_type, slot) in types {
            let field = [g, n, d][slot - 1];
            for (filter_name, filter) in &filters {
                run(
                    format!("filter/{card}/{key_type}/{filter_name}"),
                    card.into(),
                    key_type.into(),
                    format!("${field}"),
                    "sum".into(),
                    filter_name.to_string(),
                    filter.clone(),
                );
            }
        }
    }

    for (card, g, n, _) in cards.iter().take(2) {
        for (key_type, slot) in types.iter().take(2) {
            let field = [g, n, "d1k"][*slot - 1];
            for (variant, key) in [
                ("flat", format!("${field}")),
                (
                    "nested",
                    format!("$nested.{}", if *slot == 1 { "g4" } else { "g1k" }),
                ),
            ] {
                for acc_name in ["sum", "avg", "count"] {
                    run(
                        format!("{variant}/{card}/{key_type}/{acc_name}"),
                        (*card).into(),
                        (*key_type).into(),
                        key.clone(),
                        acc_name.into(),
                        "none".into(),
                        json!({}),
                    );
                }
            }
        }
    }

    let header = "case\tcardinality\tkey_type\tkey\taccumulator\tfilter\tdocs\trows\tms\tns_doc";
    if let Some(path) = &out_path {
        use std::io::Write;
        let mut file = std::fs::File::create(path)?;
        writeln!(file, "{header}")?;
        for row in &rows {
            writeln!(
                file,
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{:.3}\t{:.3}",
                row.0,
                row.1,
                row.2,
                row.3,
                row.4,
                row.5,
                row.6,
                row.7,
                row.8,
                row.8 * 1_000_000.0 / row.6.max(1) as f64
            )?;
        }
    }
    println!("{header}");
    for row in &rows {
        println!(
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{:.3}\t{:.3}",
            row.0,
            row.1,
            row.2,
            row.3,
            row.4,
            row.5,
            row.6,
            row.7,
            row.8,
            row.8 * 1_000_000.0 / row.6.max(1) as f64
        );
    }
    eprintln!("matrix cases={}", rows.len());
    Ok(())
}
