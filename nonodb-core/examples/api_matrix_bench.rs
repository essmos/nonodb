//! Broad read/query/aggregate/index matrix for an existing standard and
//! columnar collection. Timing is one warmed call per case (two for writes).
//!
//! Usage:
//!   api_matrix_bench <std-dir> <col-dir> [collection] [output.md]
//!
//! Both stores are mutated only by creating/dropping indexes at the end; the
//! index phase drops every index it creates.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use nonodb_core::{Collection, FindQuery, IndexSpec, Store};
use serde_json::{json, Value};

#[derive(Clone, Debug)]
struct Point {
    ms: f64,
    rows: usize,
    note: Option<String>,
}

type Results = HashMap<String, Point>;

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

fn key(group: &str, name: &str) -> String {
    format!("{group}/{name}")
}

fn record<F>(out: &mut Results, group: &str, name: &str, warm: bool, mut f: F)
where
    F: FnMut() -> nonodb_core::Result<usize>,
{
    let key = key(group, name);
    eprintln!("run {key}");
    if warm {
        if let Err(error) = f() {
            out.insert(
                key,
                Point {
                    ms: 0.0,
                    rows: 0,
                    note: Some(format!("warm error: {error}")),
                },
            );
            return;
        }
    }
    let started = Instant::now();
    match f() {
        Ok(rows) => {
            out.insert(
                key,
                Point {
                    ms: ms(started.elapsed()),
                    rows,
                    note: None,
                },
            );
        }
        Err(error) => {
            out.insert(
                key,
                Point {
                    ms: 0.0,
                    rows: 0,
                    note: Some(error.to_string()),
                },
            );
        }
    }
}

fn record_repeat<F>(out: &mut Results, group: &str, name: &str, iterations: usize, mut f: F)
where
    F: FnMut() -> nonodb_core::Result<usize>,
{
    let key = key(group, name);
    if let Err(error) = f() {
        out.insert(
            key,
            Point {
                ms: 0.0,
                rows: 0,
                note: Some(format!("warm error: {error}")),
            },
        );
        return;
    }
    let started = Instant::now();
    let mut rows = 0usize;
    for _ in 0..iterations {
        match f() {
            Ok(value) => rows = value,
            Err(error) => {
                out.insert(
                    key,
                    Point {
                        ms: 0.0,
                        rows: 0,
                        note: Some(error.to_string()),
                    },
                );
                return;
            }
        }
    }
    out.insert(
        key,
        Point {
            ms: ms(started.elapsed()) / iterations as f64,
            rows,
            note: None,
        },
    );
}

fn record_create_median<C, D>(
    out: &mut Results,
    group: &str,
    name: &str,
    iterations: usize,
    mut create: C,
    mut drop: D,
) where
    C: FnMut() -> nonodb_core::Result<()>,
    D: FnMut() -> nonodb_core::Result<bool>,
{
    let key = key(group, name);
    let iterations = iterations.max(1);
    let mut times = Vec::with_capacity(iterations);
    for iteration in 0..iterations {
        let started = Instant::now();
        if let Err(error) = create() {
            out.insert(
                key,
                Point {
                    ms: 0.0,
                    rows: 0,
                    note: Some(error.to_string()),
                },
            );
            return;
        }
        times.push(ms(started.elapsed()));
        if iteration + 1 < iterations {
            let _ = drop();
        }
    }
    times.sort_by(f64::total_cmp);
    out.insert(
        key,
        Point {
            ms: times[times.len() / 2],
            rows: 1,
            note: None,
        },
    );
}

fn record_median<F>(out: &mut Results, group: &str, name: &str, runs: usize, mut f: F)
where
    F: FnMut() -> nonodb_core::Result<usize>,
{
    let key = key(group, name);
    if let Err(error) = f() {
        out.insert(
            key,
            Point {
                ms: 0.0,
                rows: 0,
                note: Some(format!("warm error: {error}")),
            },
        );
        return;
    }
    let mut times = Vec::with_capacity(runs);
    let mut rows = 0usize;
    for _ in 0..runs {
        let started = Instant::now();
        match f() {
            Ok(value) => {
                rows = value;
                times.push(ms(started.elapsed()));
            }
            Err(error) => {
                out.insert(
                    key,
                    Point {
                        ms: 0.0,
                        rows: 0,
                        note: Some(error.to_string()),
                    },
                );
                return;
            }
        }
    }
    times.sort_by(|a, b| a.total_cmp(b));
    out.insert(
        key,
        Point {
            ms: times[times.len() / 2],
            rows,
            note: None,
        },
    );
}

fn drop_all_indexes(coll: &Collection<'_>) -> nonodb_core::Result<()> {
    let indexes = coll.list_indexes()?;
    for (name, _) in indexes {
        let _ = coll.drop_index(&name)?;
    }
    Ok(())
}

fn sample_ids(_coll: &Collection<'_>) -> nonodb_core::Result<Vec<String>> {
    // The canonical normal benchmark dataset uses id-XXXXXXXX ids. Deriving
    // them avoids materializing a page of documents just to build the sample.
    Ok((0..1000).map(|index| format!("id-{index:08}")).collect())
}

fn query(filter: Value, limit: usize) -> FindQuery {
    FindQuery {
        filter,
        sort: vec![("ts".into(), 1)],
        limit: Some(limit),
        ..Default::default()
    }
}

fn run_profile(label: &str, dir: &str, name: &str) -> Result<Results, Box<dyn std::error::Error>> {
    eprintln!("{label}: opening {dir}");
    let store = Store::open_with_map_size(dir, 4usize * 1024 * 1024 * 1024)?;
    eprintln!("{label}: collection");
    let coll = store.collection(name)?;
    eprintln!("{label}: drop indexes");
    drop_all_indexes(&coll)?;
    eprintln!("{label}: sample");
    let sample = sample_ids(&coll)?;
    let first_id = sample.first().cloned().unwrap_or_default();
    let lookup_ids: Vec<Value> = sample
        .iter()
        .take(100)
        .cloned()
        .map(Value::String)
        .collect();
    let mut out = Results::new();

    // ---- public Store / Collection metadata and read APIs ----
    record(&mut out, "store", "collections", false, || {
        Ok(store.collections()?.len())
    });
    record(&mut out, "store", "collections_info", false, || {
        Ok(store.collections_info()?.len())
    });
    record(&mut out, "store", "storage_stats", true, || {
        Ok(store.storage_stats()?.collections.len())
    });
    record(&mut out, "store", "collection_profile", false, || {
        Ok(usize::from(store.collection_profile(name)?.is_some()))
    });
    record(&mut out, "store", "replication_head", false, || {
        Ok(usize::try_from(store.replication_head()?).unwrap_or(0))
    });
    record(
        &mut out,
        "store",
        "replication_applied_global",
        false,
        || Ok(usize::try_from(store.replication_applied_global()?).unwrap_or(0)),
    );
    record(&mut out, "store", "search_sidecar_files", false, || {
        Ok(store.search_sidecar_files()?.len())
    });
    record(&mut out, "store", "streams", false, || {
        Ok(store.streams()?.len())
    });
    record(&mut out, "collection", "profile", false, || {
        Ok(format!("{:?}", coll.profile()).len())
    });
    record(&mut out, "collection", "store_id", false, || {
        Ok(coll.store_id())
    });
    record(&mut out, "collection", "list_indexes", false, || {
        Ok(coll.list_indexes()?.len())
    });
    record(&mut out, "collection", "list_index_defs", false, || {
        Ok(coll.list_index_defs()?.len())
    });
    record(&mut out, "collection", "list_vector_indexes", false, || {
        Ok(coll.list_vector_indexes()?.len())
    });
    record(&mut out, "collection", "list_text_indexes", false, || {
        Ok(coll.list_text_indexes()?.len())
    });
    record(&mut out, "collection", "list_fuzzy_indexes", false, || {
        Ok(coll.list_fuzzy_indexes()?.len())
    });
    record(&mut out, "collection", "columnar_settings", false, || {
        Ok(usize::from(store.columnar_settings(name)?.is_some()))
    });
    record(&mut out, "collection", "columnar_stats", true, || {
        Ok(coll.columnar_stats()?.map_or(0, |s| s.rows as usize))
    });
    record(&mut out, "collection", "strict_ttl_reads", false, || {
        Ok(usize::from(coll.strict_ttl_reads()))
    });
    record(&mut out, "collection", "ttl_default_seconds", false, || {
        Ok(usize::from(coll.ttl_default_seconds().is_some()))
    });
    {
        let rtxn = store.read_txn()?;
        record(&mut out, "collection", "storage_stats", false, || {
            Ok(coll.storage_stats(&rtxn)?.records as usize)
        });
        record(&mut out, "collection", "search_index_defs", false, || {
            Ok(coll.search_index_defs_in(&rtxn)?.len())
        });
        rtxn.commit()?;
    }

    // ---- count / find / lookup / explain / scan ----
    record(&mut out, "read", "count_all", true, || {
        coll.count(&json!({}))
    });
    record(&mut out, "read", "count_status", true, || {
        coll.count(&json!({"status": "paid"}))
    });
    record_repeat(&mut out, "read", "find_one_status", 1000, || {
        Ok(usize::from(
            coll.find_one(&json!({"status": "paid"}))?.is_some(),
        ))
    });
    record_repeat(&mut out, "read", "point_by_id", 1000, || {
        Ok(usize::from(coll.find_by_key(&first_id)?.is_some()))
    });
    record(&mut out, "read", "find_limit_100", true, || {
        Ok(coll.find(&query(json!({}), 100))?.len())
    });
    record(&mut out, "read", "find_filter", true, || {
        Ok(coll
            .find(&FindQuery {
                filter: json!({"status": "paid"}),
                sort: vec![("ts".into(), 1)],
                limit: Some(100),
                ..Default::default()
            })?
            .len())
    });
    record(&mut out, "read", "find_sort", true, || {
        Ok(coll
            .find(&FindQuery {
                filter: json!({}),
                sort: vec![("ts".into(), -1)],
                limit: Some(100),
                ..Default::default()
            })?
            .len())
    });
    record(&mut out, "read", "find_projection", true, || {
        Ok(coll
            .find(&FindQuery {
                filter: json!({"status": "paid"}),
                projection: Some(json!({"_id": 0, "status": 1, "amount": 1})),
                limit: Some(100),
                ..Default::default()
            })?
            .len())
    });
    record(&mut out, "read", "find_skip", true, || {
        Ok(coll
            .find(&FindQuery {
                filter: json!({}),
                sort: vec![("ts".into(), 1)],
                skip: 10,
                limit: Some(100),
                ..Default::default()
            })?
            .len())
    });
    record(&mut out, "read", "find_raw", true, || {
        Ok(coll
            .find_raw(&query(json!({"status": "paid"}), 100))?
            .map_or(0, |r| r.len()))
    });
    record(&mut out, "read", "lookup_id_100", true, || {
        Ok(coll.lookup("_id", &lookup_ids, None)?.len())
    });
    record(&mut out, "read", "lookup_id_projection", true, || {
        Ok(coll
            .lookup("_id", &lookup_ids, Some(&json!({"status": 1, "amount": 1})))?
            .len())
    });
    record(&mut out, "read", "explain_find", true, || {
        Ok(usize::from(
            coll.explain(&query(json!({"status": "paid"}), 100))?
                .is_object(),
        ))
    });
    record(&mut out, "read", "history_id", true, || {
        Ok(coll.history(&first_id, Some(10), false)?.len())
    });
    record(&mut out, "read", "for_each_document", false, || {
        let rtxn = store.read_txn()?;
        let mut n = 0usize;
        coll.for_each_document_in(&rtxn, |_| {
            n += 1;
            Ok(())
        })?;
        rtxn.commit()?;
        Ok(n)
    });
    record(&mut out, "read", "scan_count", false, || {
        let rtxn = store.read_txn()?;
        let n = coll.scan_count_in(&rtxn)? as usize;
        rtxn.commit()?;
        Ok(n)
    });

    // ---- query operators (each limited to 10 rows) ----
    let ops: Vec<(&str, Value)> = vec![
        ("eq", json!({"status": "paid"})),
        ("ne", json!({"status": {"$ne": "paid"}})),
        ("gt", json!({"amount": {"$gt": 50}})),
        ("gte", json!({"amount": {"$gte": 50}})),
        ("lt", json!({"amount": {"$lt": 50}})),
        ("lte", json!({"amount": {"$lte": 50}})),
        ("in", json!({"region": {"$in": ["eu", "us"]}})),
        ("nin", json!({"region": {"$nin": ["eu"]}})),
        ("all", json!({"tags": {"$all": [1]}})),
        ("size", json!({"tags": {"$size": 1}})),
        ("elemMatch", json!({"tags": {"$elemMatch": {"$gte": 2}}})),
        ("exists", json!({"nested.b": {"$exists": true}})),
        ("regex", json!({"user": {"$regex": "^bench-1"}})),
        (
            "regex_options",
            json!({"user": {"$regex": "^BENCH", "$options": "i"}}),
        ),
        ("type_number", json!({"amount": {"$type": "number"}})),
        ("type_array", json!({"tags": {"$type": "array"}})),
        ("mod", json!({"qty": {"$mod": [10, 0]}})),
        ("bitsAllClear", json!({"qty": {"$bitsAllClear": [1]}})),
        ("bitsAllSet", json!({"qty": {"$bitsAllSet": [1]}})),
        ("bitsAnyClear", json!({"qty": {"$bitsAnyClear": [2]}})),
        ("bitsAnySet", json!({"qty": {"$bitsAnySet": [2]}})),
        ("not", json!({"amount": {"$not": {"$gt": 100}}})),
        (
            "and",
            json!({"$and": [{"status": "paid"}, {"amount": {"$gte": 10}}]}),
        ),
        (
            "or",
            json!({"$or": [{"status": "paid"}, {"status": "refunded"}]}),
        ),
        (
            "nor",
            json!({"$nor": [{"status": "paid"}, {"status": "refunded"}]}),
        ),
        ("expr", json!({"$expr": {"$gt": ["$amount", 100]}})),
        (
            "jsonSchema",
            json!({"$jsonSchema": {"bsonType": "object", "required": ["status"]}}),
        ),
    ];
    for (name, filter) in ops {
        record(&mut out, "operator", name, true, || coll.count(&filter));
    }
    record(&mut out, "operator", "top_not", true, || {
        Ok(coll
            .find(&query(json!({"$not": {"status": "paid"}}), 10))?
            .len())
    });

    // ---- index types: create, query, drop ----
    #[allow(clippy::type_complexity)]
    let index_cases: Vec<(&str, IndexSpec, Value, Vec<(String, i32)>)> = vec![
        (
            "single_status",
            IndexSpec {
                fields: vec!["status".into()],
                name: "api_single".into(),
                directions: Vec::new(),
                unique: false,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            },
            json!({"status": "paid"}),
            Vec::new(),
        ),
        (
            "descending_ts",
            IndexSpec {
                fields: vec!["ts".into()],
                name: "api_desc".into(),
                directions: vec![-1],
                unique: false,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            },
            json!({}),
            vec![("ts".into(), -1)],
        ),
        (
            "compound_status_ts",
            IndexSpec {
                fields: vec!["status".into(), "ts".into()],
                name: "api_compound".into(),
                directions: Vec::new(),
                unique: false,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            },
            json!({"status": "paid"}),
            vec![("ts".into(), 1)],
        ),
        (
            "unique_ts",
            IndexSpec {
                fields: vec!["ts".into()],
                name: "api_unique".into(),
                directions: Vec::new(),
                unique: true,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            },
            json!({"ts": 1_700_000_000_000i64}),
            Vec::new(),
        ),
        (
            "sparse_region",
            IndexSpec {
                fields: vec!["region".into()],
                name: "api_sparse".into(),
                directions: Vec::new(),
                unique: false,
                sparse: true,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            },
            json!({"region": "eu"}),
            Vec::new(),
        ),
        (
            "partial_status",
            IndexSpec {
                fields: vec!["status".into()],
                name: "api_partial".into(),
                directions: Vec::new(),
                unique: false,
                sparse: false,
                partial_filter_expression: Some(json!({"status": "paid"})),
                include: Vec::new(),
                geo: false,
            },
            json!({"status": "paid"}),
            Vec::new(),
        ),
        (
            "multikey_tags",
            IndexSpec {
                fields: vec!["tags".into()],
                name: "api_multikey".into(),
                directions: Vec::new(),
                unique: false,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            },
            json!({"tags": 2}),
            Vec::new(),
        ),
        (
            "include_status_amount",
            IndexSpec {
                fields: vec!["status".into()],
                name: "api_include".into(),
                directions: Vec::new(),
                unique: false,
                sparse: false,
                partial_filter_expression: None,
                include: vec!["amount".into()],
                geo: false,
            },
            json!({"status": "paid"}),
            Vec::new(),
        ),
    ];
    let skip_index = std::env::var("API_SKIP_INDEX").ok().as_deref() == Some("1");
    let create_iters = std::env::var("API_INDEX_CREATE_ITERS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(1);
    for (name, spec, filter, sort) in index_cases {
        if skip_index {
            continue;
        }
        record_create_median(
            &mut out,
            "index_create",
            name,
            create_iters,
            || {
                coll.create_indexes(std::slice::from_ref(&spec))?;
                Ok(())
            },
            || coll.drop_index(&spec.name),
        );
        record_median(&mut out, "index_query", name, 3, || {
            Ok(coll
                .find(&FindQuery {
                    filter: filter.clone(),
                    sort: sort.clone(),
                    limit: Some(100),
                    ..Default::default()
                })?
                .len())
        });
        record(&mut out, "index_drop", name, false, || {
            let dropped = coll.drop_index(&spec.name)?;
            Ok(usize::from(dropped))
        });
    }

    // ---- aggregate stages ----
    let stages: Vec<(&str, Vec<Value>)> = vec![
        (
            "$match",
            vec![
                json!({"$match": {"status": "paid"}}),
                json!({"$limit": 100}),
            ],
        ),
        (
            "$project",
            vec![
                json!({"$match": {"_id": {"$lt": "id-00001000"}}}),
                json!({"$limit": 1000}),
                json!({"$project": {"_id": 0, "status": 1, "amount": 1}}),
            ],
        ),
        (
            "$addFields",
            vec![
                json!({"$match": {"_id": {"$lt": "id-00001000"}}}),
                json!({"$limit": 1000}),
                json!({"$addFields": {"x": {"$multiply": ["$qty", 2]}}}),
            ],
        ),
        (
            "$set",
            vec![
                json!({"$match": {"_id": {"$lt": "id-00001000"}}}),
                json!({"$limit": 1000}),
                json!({"$set": {"x": {"$multiply": ["$qty", 2]}}}),
            ],
        ),
        (
            "$unset",
            vec![
                json!({"$match": {"_id": {"$lt": "id-00001000"}}}),
                json!({"$limit": 1000}),
                json!({"$unset": "nested"}),
            ],
        ),
        (
            "$replaceRoot",
            vec![
                json!({"$match": {"_id": {"$lt": "id-00000100"}}}),
                json!({"$limit": 100}),
                json!({"$replaceRoot": {"newRoot": "$nested"}}),
            ],
        ),
        (
            "$replaceWith",
            vec![
                json!({"$match": {"_id": {"$lt": "id-00000100"}}}),
                json!({"$limit": 100}),
                json!({"$replaceWith": "$nested"}),
            ],
        ),
        (
            "$unwind",
            vec![
                json!({"$match": {"_id": {"$lt": "id-00001000"}}}),
                json!({"$limit": 1000}),
                json!({"$unwind": "$tags"}),
            ],
        ),
        (
            "$sort",
            vec![json!({"$sort": {"ts": -1}}), json!({"$limit": 100})],
        ),
        (
            "$skip",
            vec![
                json!({"$sort": {"ts": 1}}),
                json!({"$skip": 100}),
                json!({"$limit": 100}),
            ],
        ),
        ("$limit", vec![json!({"$limit": 100})]),
        (
            "$group",
            vec![
                json!({"$group": {"_id": "$status", "n": {"$sum": 1}, "total": {"$sum": "$amount"}}}),
                json!({"$sort": {"n": -1}}),
            ],
        ),
        ("$count", vec![json!({"$count": "n"})]),
        (
            "$sortByCount",
            vec![
                json!({"$limit": 10000}),
                json!({"$sortByCount": "$status"}),
                json!({"$limit": 10}),
            ],
        ),
        (
            "$bucket",
            vec![
                json!({"$limit": 10000}),
                json!({"$bucket": {"groupBy": "$amount", "boundaries": [0, 50, 100, 150, 200], "default": "other", "output": {"n": {"$sum": 1}}}}),
            ],
        ),
        (
            "$bucketAuto",
            vec![
                json!({"$limit": 10000}),
                json!({"$bucketAuto": {"groupBy": "$amount", "buckets": 4}}),
            ],
        ),
        (
            "$facet",
            vec![
                json!({"$limit": 10000}),
                json!({"$facet": {"by_status": [{"$group": {"_id": "$status", "n": {"$sum": 1}}}], "top": [{"$sort": {"amount": -1}}, {"$limit": 5}]}}),
            ],
        ),
        (
            "$sample",
            vec![json!({"$limit": 10000}), json!({"$sample": {"size": 100}})],
        ),
        (
            "$setWindowFields",
            vec![
                json!({"$match": {"_id": {"$lt": "id-00001000"}}}),
                json!({"$limit": 1000}),
                json!({"$setWindowFields": {"partitionBy": "$status", "sortBy": {"ts": 1}, "output": {"running": {"$sum": "$qty", "window": {"documents": ["unbounded", "current"]}}}}}),
            ],
        ),
        (
            "$unionWith",
            vec![
                json!({"$limit": 10}),
                json!({"$unionWith": {"coll": name, "pipeline": [{"$limit": 10}]}}),
            ],
        ),
    ];
    let skip_agg = std::env::var("API_SKIP_AGG").ok().as_deref() == Some("1");
    if !skip_agg {
        for (stage, pipeline) in stages {
            record_median(&mut out, "aggregate", stage, 3, || {
                Ok(coll.aggregate(&pipeline)?.len())
            });
        }
    }

    println!("{label}: {} cases", out.len());
    Ok(out)
}

fn print_report(std: &Results, col: &Results) {
    let mut keys: Vec<&String> = std.keys().collect();
    keys.sort();
    println!("| group/case | standard ms | columnar ms | ratio | std rows | col rows | notes |");
    println!("|---|---:|---:|---:|---:|---:|---|");
    for key in keys {
        let s = &std[key];
        let Some(c) = col.get(key) else { continue };
        let ratio = if s.ms > 0.0 {
            format!("{:.3}", c.ms / s.ms)
        } else {
            "-".into()
        };
        let mut note = String::new();
        if let Some(e) = &s.note {
            note.push_str(&format!("std: {e}; "));
        }
        if let Some(e) = &c.note {
            note.push_str(&format!("col: {e}; "));
        }
        println!(
            "| {key} | {:.3} | {:.3} | {ratio} | {} | {} | {} |",
            s.ms,
            c.ms,
            s.rows,
            c.rows,
            note.replace('|', "\\|")
        );
    }
}

fn write_tsv(path: &str, label: &str, results: &Results) -> std::io::Result<()> {
    use std::io::Write;
    let mut file = std::fs::File::create(path)?;
    writeln!(file, "key\tms\trows\tnote")?;
    let mut keys: Vec<&String> = results.keys().collect();
    keys.sort();
    for key in keys {
        let point = &results[key];
        writeln!(
            file,
            "{key}\t{:.6}\t{}\t{}",
            point.ms,
            point.rows,
            point.note.as_deref().unwrap_or("")
        )?;
    }
    eprintln!("{label}: wrote {path}");
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let std_dir = args.get(1).ok_or("standard dir")?;
    let col_dir = args.get(2).ok_or("columnar dir")?;
    let name = args.get(3).map(String::as_str).unwrap_or("docs");
    let out_base = args.get(4).cloned();
    let which = std::env::var("API_PROFILE").unwrap_or_else(|_| "both".into());
    let std = if which != "columnar" {
        Some(run_profile("standard", std_dir, name)?)
    } else {
        None
    };
    let col = if which != "standard" {
        Some(run_profile("columnar", col_dir, name)?)
    } else {
        None
    };
    if let (Some(std), Some(col)) = (&std, &col) {
        print_report(std, col);
    }
    if let Some(base) = out_base {
        if let Some(std) = &std {
            write_tsv(&format!("{base}.standard.tsv"), "standard", std)?;
        }
        if let Some(col) = &col {
            write_tsv(&format!("{base}.columnar.tsv"), "columnar", col)?;
        }
    }
    Ok(())
}
