//! Operational parity baseline for columnar versus standard.
//!
//! Covers TTL, history, text/fuzzy/vector search, graph traversal,
//! backup/reopen and replication apply. Core CRUD/read/aggregate/index
//! baselines live in `api_matrix_bench`, `mutation_matrix` and
//! `large_json_bench`.
//!
//! Usage: PARITY_OPS_DOCS=10000 cargo run --release -p nonodb-core --example parity_ops_bench

use std::time::{Duration, Instant};

use nonodb_core::graph::{GraphDef, TraverseOptions};
use nonodb_core::{Collection, CollectionProfile, FindQuery, Store, VectorMetric};
use serde_json::{json, Value};

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn profile_collection<'a>(store: &'a Store, name: &'a str, columnar: bool) -> Collection<'a> {
    if columnar {
        store
            .create_columnar_collection(name, &nonodb_core::columnar::Settings::default())
            .unwrap()
    } else {
        store
            .create_collection(name, CollectionProfile::Standard)
            .unwrap()
    }
}

fn text(index: usize) -> String {
    format!(
        "quick brown fox tenant {} analytics body {} {}",
        index % 17,
        index,
        "payload ".repeat(16)
    )
}

fn doc(index: usize) -> Value {
    let mut doc = json!({
        "_id": format!("d{index:08}"),
        "tenant": format!("tenant-{:02}", index % 17),
        "n": index % 1000,
        "body": text(index),
        "name": format!("hello world {index}"),
        "vec": [(index % 7) as f64, (index % 5) as f64, 1.0, 0.5],
        "expireAt": {"$date": {"$numberLong": "4102444800000"}},
    });
    if let Ok(kb) = std::env::var("PARITY_OPS_LARGE_KB") {
        if let Ok(kb) = kb.parse::<usize>() {
            if let Some(object) = doc.as_object_mut() {
                object.insert("payload".into(), json!("x".repeat(kb.saturating_mul(1024))));
            }
        }
    }
    doc
}

fn timed<T>(f: impl FnOnce() -> nonodb_core::Result<T>) -> (f64, T) {
    let started = Instant::now();
    let out = f().unwrap();
    (ms(started.elapsed()), out)
}

/// Median of repeated reads. The first call may fault index pages; p50 should
/// describe the steady-state query path.
fn timed_median<T>(iterations: usize, mut f: impl FnMut() -> nonodb_core::Result<T>) -> (f64, T) {
    let mut times = Vec::with_capacity(iterations.max(1));
    let mut last = None;
    for _ in 0..iterations.max(1) {
        let started = Instant::now();
        let out = f().unwrap();
        times.push(ms(started.elapsed()));
        last = Some(out);
    }
    times.sort_by(f64::total_cmp);
    (times[times.len() / 2], last.unwrap())
}

#[derive(Default)]
struct Row {
    history_ms: f64,
    ttl_due_ms: f64,
    ttl_expire_ms: f64,
    text_index_ms: f64,
    text_query_ms: f64,
    fuzzy_index_ms: f64,
    fuzzy_query_ms: f64,
    vector_index_ms: f64,
    vector_query_ms: f64,
    graph_setup_ms: f64,
    graph_query_ms: f64,
    backup_ms: f64,
    reopen_ms: f64,
    replication_ms: f64,
    notes: String,
}

fn run(columnar: bool, count: usize, work: &std::path::Path) -> Row {
    let map_size = std::env::var("NONODB_MAP_SIZE")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(4usize * 1024 * 1024 * 1024);
    let store = Store::open_with_map_size(work.join("store"), map_size).unwrap();
    profile_collection(&store, "docs", columnar);
    let docs = store.collection("docs").unwrap();
    let mut out = Row::default();

    // Bulk load with unsynced commits: the benchmark measures the operational
    // paths after load, so per-batch fsync would only make setup fsync-bound.
    for (batch, chunk) in (0..count).collect::<Vec<_>>().chunks(1000).enumerate() {
        let values: Vec<Value> = chunk.iter().map(|index| doc(*index)).collect();
        let mut wtxn = store.write_txn_unsynced().unwrap();
        let tx_docs = store.collection_in(&mut wtxn, "docs").unwrap();
        tx_docs.insert_many_txn(&mut wtxn, &values).unwrap();
        wtxn.commit_unsynced().unwrap();
        if (batch + 1) % 1000 == 0 {
            store.force_sync().unwrap();
        }
    }
    store.force_sync().unwrap();
    if columnar {
        store.seal_columnar("docs").unwrap();
    }
    // Enable history after the bulk load: the benchmark measures history
    // updates/revision reads, not the cost of recording an initial version for
    // every imported document.
    store.set_collection_history("docs", 5).unwrap();
    if std::env::var_os("PARITY_OPS_PROGRESS").is_some() {
        eprintln!("phase inserted/sealed count={count} columnar={columnar}");
    }

    // History: repeated exact-id updates and revision reads. A single cold
    // update is dominated by page-fault timing on a 1M history tree; p50 of a
    // short burst describes the steady-state history write path.
    // Warm the cold history/document pages and the first copy-on-write split,
    // then measure the steady-state p50 burst. The first post-seal updates
    // otherwise report page-fault and COW time.
    for _ in 0..3 {
        docs.update(
            &json!({"_id": "d00000000"}),
            &json!({"$inc": {"n": 1}}),
            false,
        )
        .unwrap();
    }
    let (history_ms, _) = timed_median(5, || {
        docs.update(
            &json!({"_id": "d00000000"}),
            &json!({"$inc": {"n": 1}}),
            false,
        )
    });
    let (read_history_ms, history) = timed_median(3, || docs.history("d00000000", None, false));
    if std::env::var_os("PARITY_OPS_TRACE").is_some() {
        eprintln!("history update={history_ms:.3}ms read={read_history_ms:.3}ms");
    }
    out.history_ms = history_ms + read_history_ms;
    if history.is_empty() {
        out.notes.push_str("history-empty;");
    }

    // TTL: separate collection with half expired rows.
    profile_collection(&store, "ttl_docs", columnar);
    store
        .set_collection_ttl_after("ttl_docs", "expireAt", 60, Some(false))
        .unwrap();
    let ttl = store.collection("ttl_docs").unwrap();
    let now = nonodb_core::ttl::now_ms();
    for index in 0..count.min(2_000) {
        let expire = if index.is_multiple_of(2) {
            now.saturating_sub(60_000)
        } else {
            now + 3_600_000
        };
        ttl.insert_one(json!({
            "_id": format!("t{index:08}"),
            "expireAt": {"$date": {"$numberLong": expire.to_string()}},
            "n": index,
        }))
        .unwrap();
    }
    let (ttl_due_ms, due) = timed_median(3, || store.ttl_due(now, count.min(2_000)));
    out.ttl_due_ms = ttl_due_ms;
    let expired: Vec<_> = due.iter().take(500).cloned().collect();
    let started = Instant::now();
    // The daemon sweeps a due batch in one writer transaction; measure the
    // same shape instead of charging one fsync per document.
    let mut wtxn = store.write_txn().unwrap();
    for entry in expired {
        ttl.expire_txn(&mut wtxn, &entry.id, entry.expire_at)
            .unwrap();
    }
    wtxn.commit().unwrap();
    out.ttl_expire_ms = ms(started.elapsed());

    // Text and fuzzy indexes on the same field.
    let (text_index_ms, _) = timed(|| docs.create_text_index("body"));
    out.text_index_ms = text_index_ms;
    if std::env::var_os("PARITY_OPS_PROGRESS").is_some() {
        eprintln!("phase text-index columnar={columnar}");
    }
    let (text_query_ms, text_rows) = timed_median(5, || {
        docs.search("body", "quick fox", &json!({}), 0, Some(10))
    });
    out.text_query_ms = text_query_ms;
    if text_rows.is_empty() {
        out.notes.push_str("text-empty;");
    } else if text_rows.len() > 10 {
        out.notes
            .push_str(&format!("text-rows={};", text_rows.len()));
    }
    let (fuzzy_index_ms, _) = timed(|| docs.create_fuzzy_index("body"));
    out.fuzzy_index_ms = fuzzy_index_ms;
    if std::env::var_os("PARITY_OPS_PROGRESS").is_some() {
        eprintln!("phase fuzzy-index columnar={columnar}");
    }
    let (fuzzy_query_ms, fuzzy_rows) = timed_median(5, || {
        docs.fuzzy_search("body", "quik", 1, &json!({}), Some(10))
    });
    out.fuzzy_query_ms = fuzzy_query_ms;
    if fuzzy_rows.is_empty() {
        out.notes.push_str("fuzzy-empty;");
    }

    // Exact vector index.
    let (vector_index_ms, _) = timed(|| docs.create_vector_index("vec", 4, VectorMetric::L2));
    out.vector_index_ms = vector_index_ms;
    if std::env::var_os("PARITY_OPS_PROGRESS").is_some() {
        eprintln!("phase vector-index columnar={columnar}");
    }
    let (vector_query_ms, vector_rows) = timed_median(5, || {
        docs.vector_search("vec", &[1.0, 2.0, 1.0, 0.5], &json!({}), 0, Some(10))
    });
    out.vector_query_ms = vector_query_ms;
    if vector_rows.is_empty() {
        out.notes.push_str("vector-empty;");
    } else if vector_rows.len() > 10 {
        out.notes
            .push_str(&format!("vector-rows={};", vector_rows.len()));
    }

    // Graph: small chain with large-enough edge set to exercise traversal.
    let nodes = profile_collection(&store, "nodes", columnar);
    let edges = profile_collection(&store, "edges", columnar);
    let graph_count = count.min(2_000);
    let (graph_setup_ms, _) = timed(|| {
        let nodes_started = Instant::now();
        for chunk in (0..graph_count)
            .collect::<Vec<_>>()
            .chunks(graph_count.max(1))
        {
            let values: Vec<Value> = chunk
                .iter()
                .map(|index| json!({"_id": format!("n{index:06}"), "n": index}))
                .collect();
            let mut wtxn = store.write_txn()?;
            nodes.insert_many_txn(&mut wtxn, &values)?;
            wtxn.commit()?;
        }
        let nodes_done = nodes_started.elapsed();
        let edges_started = Instant::now();
        for chunk in (0..graph_count.saturating_sub(1))
            .collect::<Vec<_>>()
            .chunks(graph_count.saturating_sub(1).max(1))
        {
            let values: Vec<Value> = chunk
                .iter()
                .map(|index| {
                    json!({
                        "_id": format!("e{index:06}"),
                        "from": format!("n{index:06}"),
                        "to": format!("n{:06}", index + 1),
                        "weight": 1.0,
                    })
                })
                .collect();
            let mut wtxn = store.write_txn()?;
            edges.insert_many_txn(&mut wtxn, &values)?;
            wtxn.commit()?;
        }
        let edges_done = edges_started.elapsed();
        let def: GraphDef = serde_json::from_value(json!({
            "node_collection": "nodes",
            "edge_collection": "edges"
        }))?;
        let graph_started = Instant::now();
        nodes.set_graph(def)?;
        if std::env::var_os("PARITY_OPS_TRACE").is_some() {
            eprintln!(
                "graph nodes={:.3}ms edges={:.3}ms set_graph={:.3}ms",
                ms(nodes_done),
                ms(edges_done),
                ms(graph_started.elapsed())
            );
        }
        Ok(())
    });
    out.graph_setup_ms = graph_setup_ms;
    if std::env::var_os("PARITY_OPS_PROGRESS").is_some() {
        eprintln!("phase graph columnar={columnar}");
    }
    let opts: TraverseOptions = serde_json::from_value(json!({
        "start": ["n000000"],
        "max_depth": 64,
        "limit_nodes": 2000,
        "limit_edges": 2000,
    }))
    .unwrap();
    let (graph_query_ms, traversal) = timed_median(5, || nodes.graph_traverse(opts.clone()));
    out.graph_query_ms = graph_query_ms;
    let _ = traversal;

    // Backup copy and reopen.
    if std::env::var_os("PARITY_OPS_PROGRESS").is_some() {
        let source = work.join("store").join("data.mdb");
        eprintln!(
            "phase backup-source columnar={columnar} bytes={}",
            std::fs::metadata(&source).map(|m| m.len()).unwrap_or(0)
        );
    }
    let backup_dir = work.join("backup");
    std::fs::create_dir_all(&backup_dir).unwrap();
    let backup_path = backup_dir.join("data.mdb");
    let (backup_ms, _) =
        timed(|| store.copy_to_file(&backup_path, nonodb_core::heed::CompactionOption::Enabled));
    out.backup_ms = backup_ms;
    if std::env::var_os("PARITY_OPS_PROGRESS").is_some() {
        eprintln!(
            "phase backup columnar={columnar} bytes={} ms={backup_ms:.3}",
            std::fs::metadata(&backup_path)
                .map(|m| m.len())
                .unwrap_or(0)
        );
    }
    drop(docs);
    drop(ttl);
    drop(nodes);
    drop(edges);
    drop(store);

    let started = Instant::now();
    let restored = Store::open(&backup_dir).unwrap();
    let restored_docs = restored.collection("docs").unwrap();
    assert_eq!(restored_docs.count(&json!({})).unwrap(), count);
    // A 1M reopen verifies the first key directly; full scans are measured by
    // their dedicated rows and would dominate the reopen timing.
    if count >= 1_000_000 {
        assert!(restored_docs.find_by_key("d00000000").unwrap().is_some());
    } else {
        let _ = restored_docs.find(&FindQuery::default()).unwrap();
    }
    out.reopen_ms = ms(started.elapsed());
    if std::env::var_os("PARITY_OPS_PROGRESS").is_some() {
        eprintln!("phase reopen columnar={columnar}");
    }

    // Replication apply into a fresh same-profile replica.
    let replica_dir = work.join("replica");
    let replica_store =
        Store::open_with_map_size(&replica_dir, 4usize * 1024 * 1024 * 1024).unwrap();
    let replica = profile_collection(&replica_store, "docs", columnar);
    let primary_store =
        Store::open_with_map_size(work.join("repl-primary"), 4usize * 1024 * 1024 * 1024).unwrap();
    let primary = profile_collection(&primary_store, "docs", columnar);
    let repl_count = count.min(1_000);
    for index in 0..repl_count {
        primary.insert_one(doc(index)).unwrap();
    }
    let started = Instant::now();
    for index in 0..repl_count {
        let id = format!("d{index:08}");
        let after = primary.find_by_key(&id).unwrap().unwrap();
        let mut wtxn = replica_store.write_txn().unwrap();
        replica
            .apply_replication_change_txn(&mut wtxn, "insert", &id, Some(&after), None)
            .unwrap();
        wtxn.commit().unwrap();
    }
    out.replication_ms = ms(started.elapsed());
    assert_eq!(replica.count(&json!({})).unwrap(), repl_count);

    out
}

fn main() {
    let count = std::env::var("PARITY_OPS_DOCS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(5_000usize);
    let root = tempfile::tempdir().unwrap();
    let std_work = root.path().join("std");
    let col_work = root.path().join("col");
    std::fs::create_dir_all(&std_work).unwrap();
    std::fs::create_dir_all(&col_work).unwrap();
    let columnar_first = std::env::var("PARITY_OPS_COLUMNAR_FIRST")
        .ok()
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"));
    let (std, col) = if columnar_first {
        let col = run(true, count, &col_work);
        let std = run(false, count, &std_work);
        (std, col)
    } else {
        let std = run(false, count, &std_work);
        let col = run(true, count, &col_work);
        (std, col)
    };

    println!("# parity ops baseline: docs={count}");
    println!("key\tstandard_ms\tcolumnar_ms\tratio");
    macro_rules! row {
        ($key:literal, $field:ident) => {
            let ratio = if std.$field > 0.0 {
                format!("{:.3}", col.$field / std.$field)
            } else {
                "n/a".into()
            };
            println!("{}\t{:.3}\t{:.3}\t{}", $key, std.$field, col.$field, ratio);
        };
    }
    row!("history", history_ms);
    row!("ttl_due", ttl_due_ms);
    row!("ttl_expire_500", ttl_expire_ms);
    row!("text_index_create", text_index_ms);
    row!("text_query", text_query_ms);
    row!("fuzzy_index_create", fuzzy_index_ms);
    row!("fuzzy_query", fuzzy_query_ms);
    row!("vector_index_create", vector_index_ms);
    row!("vector_query", vector_query_ms);
    row!("graph_setup", graph_setup_ms);
    row!("graph_query", graph_query_ms);
    row!("backup_copy", backup_ms);
    row!("backup_reopen", reopen_ms);
    row!("replication_apply_1000", replication_ms);
    if !col.notes.is_empty() {
        println!("# notes: {}", col.notes);
    }
}
