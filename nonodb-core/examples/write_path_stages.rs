//! Where a single-document write spends its time.
//!
//!     cargo run --release -p nonodb-core --example write_path_stages
//!     cargo run --release -p nonodb-core --example write_path_stages -- --rounds 9
//!
//! The daemon charges one commit per batch, so the per-document cost inside that
//! batch is what caps one writer thread. This measures the library stages
//! directly, so the daemon's number can be split into "transport + JSON" (0.7 us
//! here) and "store work" (the rest).
//!
//! Every arm runs on two filesystems, because they answer different questions:
//!
//! * `tmpfs` — `fsync` is free, so these are pure CPU costs (parse, normalise,
//!   encode, index maintenance, B-tree insert);
//! * `zfs` — the production shape: the same CPU work plus the durability cost.
//!
//! Rows are the **minimum** over the rounds, not the median: this box is shared,
//! and a neighbouring job only ever makes a run slower, so the fastest observed
//! round is the least contaminated estimate of the cost. Per-round `fsync`
//! probes are printed, so a table produced during a busy hour is recognisable as
//! such.

use std::path::Path;
use std::time::{Duration, Instant};

use nonodb_core::collection::IndexSpec;
use nonodb_core::streams::StreamDef;
use nonodb_core::vault::CollectionProfile;
use nonodb_core::Store;
use serde_json::{json, Value};
use tempfile::TempDir;

const DOCS: usize = 1_000;
const BATCH: usize = 100;

fn fsync_ms(root: &Path) -> f64 {
    use std::io::Write;
    let probe = root.join(".nonodb-fsync-probe");
    let rounds = 20;
    let started = Instant::now();
    {
        let mut handle = std::fs::File::create(&probe).expect("probe");
        for _ in 0..rounds {
            handle.write_all(b"0123456789abcdef").expect("write");
            handle.sync_all().expect("fsync");
        }
    }
    let _ = std::fs::remove_file(&probe);
    started.elapsed().as_secs_f64() * 1000.0 / rounds as f64
}

/// A 159-byte insert body, i.e. what the streams benchmark sends.
fn body(index: usize) -> String {
    json!({
        "op": "insert",
        "coll": "plain",
        "doc": {"i": index, "pad": "x".repeat(100)},
    })
    .to_string()
}

fn doc(index: usize) -> Value {
    json!({"i": index, "pad": "x".repeat(100)})
}

fn plain(store: &Store) {
    store
        .create_collection("plain", CollectionProfile::Standard)
        .expect("collection");
}

/// Runs `f` `rounds` times and returns the fastest per-document time.
fn min_per_doc(rounds: usize, mut f: impl FnMut() -> Duration) -> f64 {
    let mut best = f64::INFINITY;
    for _ in 0..rounds {
        let elapsed = f().as_secs_f64();
        best = best.min(elapsed / DOCS as f64);
    }
    best
}

fn zone(root: &str) -> TempDir {
    TempDir::new_in(root).expect("temp dir")
}

struct Row {
    label: &'static str,
    tmpfs: f64,
    zfs: f64,
}

fn main() {
    let mut rounds = 5usize;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--rounds" {
            rounds = args.next().and_then(|v| v.parse().ok()).unwrap_or(5).max(1);
        }
    }

    let mut rows: Vec<Row> = Vec::new();

    // JSON parsing: pure CPU, same number in both zones.
    let bodies: Vec<String> = (0..DOCS).map(body).collect();
    let parse = min_per_doc(rounds, || {
        let started = Instant::now();
        let mut keys = 0usize;
        for text in &bodies {
            let value: Value = serde_json::from_str(text).expect("parse");
            keys += value.as_object().map(|o| o.len()).unwrap_or(0);
        }
        assert!(keys > 0);
        started.elapsed()
    });
    rows.push(Row {
        label: "parse request body (CPU only)",
        tmpfs: parse,
        zfs: parse,
    });

    for (zone_root, slot) in [("/tmp", 0usize), ("/var/tmp", 1usize)] {
        let fsync = fsync_ms(Path::new(zone_root));
        println!("zone {zone_root}: fsync {fsync:.2} ms");

        // one document per transaction: the shape `insert` has end to end
        let dir = zone(zone_root);
        let store = Store::open(dir.path()).expect("store");
        plain(&store);
        let collection = store.collection("plain").expect("collection");
        let one = min_per_doc(rounds, || {
            let started = Instant::now();
            for index in 0..DOCS {
                collection.insert_one(doc(index)).expect("insert");
            }
            started.elapsed()
        });
        set(&mut rows, "insert_one (txn + fsync)", slot, one);

        // the same work with one commit per BATCH: this is what group commit
        // does, and it removes the commit from the per-document cost
        let dir = zone(zone_root);
        let store = Store::open(dir.path()).expect("store");
        plain(&store);
        let collection = store.collection("plain").expect("collection");
        let batch = min_per_doc(rounds, || {
            let started = Instant::now();
            for chunk in (0..DOCS).collect::<Vec<_>>().chunks(BATCH) {
                let docs: Vec<Value> = chunk.iter().map(|i| doc(*i)).collect();
                let mut wtxn = store.write_txn().expect("wtxn");
                collection
                    .insert_many_txn(&mut wtxn, &docs)
                    .expect("insert_many");
                wtxn.commit().expect("commit");
            }
            started.elapsed()
        });
        set(
            &mut rows,
            "insert_many_txn (batch 100, one commit)",
            slot,
            batch,
        );

        // marginal costs, all measured at batch 100 so the commit is not what is
        // being measured
        for (label, setup, target) in arms() {
            let dir = zone(zone_root);
            let store = Store::open(dir.path()).expect("store");
            plain(&store);
            setup(&store);
            let collection = store.collection(target).expect("collection");
            let cost = min_per_doc(rounds, || {
                let started = Instant::now();
                for chunk in (0..DOCS).collect::<Vec<_>>().chunks(BATCH) {
                    let docs: Vec<Value> = chunk.iter().map(|i| doc(*i)).collect();
                    let mut wtxn = store.write_txn().expect("wtxn");
                    collection
                        .insert_many_txn(&mut wtxn, &docs)
                        .expect("insert_many");
                    wtxn.commit().expect("commit");
                }
                started.elapsed()
            });
            set(&mut rows, label, slot, cost);
        }
    }

    println!();
    println!(
        "  {:<44} {:>11} {:>11}",
        "stage", "tmpfs us/op", "zfs us/op"
    );
    for row in &rows {
        println!(
            "  {:<44} {:>11.1} {:>11.1}",
            row.label,
            row.tmpfs * 1e6,
            row.zfs * 1e6
        );
    }
    println!();
    let batch_zfs = rows
        .iter()
        .find(|row| row.label.starts_with("insert_many_txn"))
        .map(|row| row.zfs)
        .unwrap_or(1.0);
    println!(
        "  batch-100 cost implies {:.0} docs/s of writer throughput on zfs",
        1.0 / batch_zfs
    );
}

fn set(rows: &mut Vec<Row>, label: &'static str, slot: usize, value: f64) {
    if let Some(row) = rows.iter_mut().find(|row| row.label == label) {
        if slot == 0 {
            row.tmpfs = value;
        } else {
            row.zfs = value;
        }
        return;
    }
    rows.push(Row {
        label,
        tmpfs: if slot == 0 { value } else { 0.0 },
        zfs: if slot == 1 { value } else { 0.0 },
    });
}

type Setup = fn(&Store);
type Arm = (&'static str, Setup, &'static str);

fn arms() -> Vec<Arm> {
    vec![
        ("  + 1 index", index_one as Setup, "plain"),
        ("  + 3 indexes", index_three as Setup, "plain"),
        ("  + history (10 versions)", history as Setup, "plain"),
        ("  + stream (_seq + derived _id)", stream as Setup, "plain"),
    ]
}

fn index_one(store: &Store) {
    let collection = store.collection("plain").expect("collection");
    collection.create_index("i", false).expect("index");
}

fn index_three(store: &Store) {
    let collection = store.collection("plain").expect("collection");
    let specs: Vec<IndexSpec> = ["i", "pad", "other"]
        .iter()
        .map(|field| IndexSpec {
            fields: vec![(*field).to_string()],
            name: (*field).to_string(),
            directions: vec![1],
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: vec![],
            geo: false,
        })
        .collect();
    collection.create_indexes(&specs).expect("indexes");
}

fn history(store: &Store) {
    store.set_collection_history("plain", 10).expect("history");
}

fn stream(store: &Store) {
    let def = StreamDef::new("plain", "plain");
    store.set_stream(&def).expect("stream");
}
