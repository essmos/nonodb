//! T13d: MongoDB shadow reporting on a sharded collection.
//!
//! These tests run the real daemon with a MongoDB wire listener, a 10-shard
//! collection, shadow mode pointed at an in-process stub MongoDB, and a JSONL
//! shadow report. Every assertion is an observed report entry or an observed
//! stub-MongoDB command, not a code read:
//!
//! * a write forced to fail on three of ten shards names the written and the
//!   failed shards, has no `skipped` collapse, and reaches MongoDB zero times;
//! * a read comparison compares count and checksum and goes divergent when the
//!   upstream view differs;
//! * `createIndexes` is reported as ten per-shard operations and a partial
//!   fan-out is divergent and not forwarded;
//! * `$text` on a sharded collection is recorded with its typed code, never as
//!   a MongoDB mismatch;
//! * the timeout is reported as measured numbers (`timeout_ms`/`elapsed_ms`).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bson::{Bson, Document};
use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, Store};
use serde_json::Value;

const OP_MSG: i32 = 2013;
const SHARDS: usize = 10;

// ---------------------------------------------------------------------------
// Stub MongoDB: speaks OP_MSG, records commands, serves configured docs.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct StubState {
    seen: Vec<String>,
    docs: Vec<Document>,
    count: Option<u64>,
    silent: bool,
}

struct Stub {
    url: String,
    state: Arc<Mutex<StubState>>,
}

impl Stub {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(StubState::default()));
        let shared = state.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let shared = shared.clone();
                std::thread::spawn(move || {
                    let _ = handle_stub(&mut stream, shared);
                });
            }
        });
        Self {
            url: format!("mongodb://127.0.0.1:{port}"),
            state,
        }
    }

    fn seen(&self) -> Vec<String> {
        self.state.lock().unwrap().seen.clone()
    }

    fn set_remote(&self, docs: Vec<Document>, count: u64) {
        let mut state = self.state.lock().unwrap();
        state.docs = docs;
        state.count = Some(count);
    }

    fn set_count(&self, count: u64) {
        self.state.lock().unwrap().count = Some(count);
    }

    fn go_silent(&self) {
        self.state.lock().unwrap().silent = true;
    }
}

fn read_exact_or_eof(stream: &mut TcpStream, buf: &mut [u8]) -> bool {
    let mut read = 0;
    while read < buf.len() {
        match stream.read(&mut buf[read..]) {
            Ok(0) => return false,
            Ok(n) => read += n,
            Err(_) => return false,
        }
    }
    true
}

fn stub_reply(command: &str, body: &Document, state: &StubState) -> Document {
    match command {
        "hello" | "isMaster" => {
            bson::doc! {"ok": 1.0, "ismaster": true, "maxWireVersion": 9i32}
        }
        "count" => {
            let count = state.count.unwrap_or(state.docs.len() as u64) as i64;
            bson::doc! {"n": count, "ok": 1.0}
        }
        "find" => {
            let database = body.get_str("$db").unwrap_or("default");
            let collection = body.get_str("find").unwrap_or("docs");
            bson::doc! {
                "cursor": {
                    "id": 0i64,
                    "ns": format!("{database}.{collection}"),
                    "firstBatch": state
                        .docs
                        .iter()
                        .map(|doc| Bson::Document(doc.clone()))
                        .collect::<Vec<Bson>>(),
                },
                "ok": 1.0,
            }
        }
        "insert" => {
            let n = body
                .get_array("documents")
                .map(|docs| docs.len() as i32)
                .unwrap_or(1);
            bson::doc! {"n": n, "ok": 1.0}
        }
        "update" => bson::doc! {"n": 1i32, "nModified": 1i32, "ok": 1.0},
        "delete" => bson::doc! {"n": 1i32, "ok": 1.0},
        "createIndexes" => bson::doc! {
            "createdCollectionAutomatically": false,
            "numIndexesBefore": 1i32,
            "numIndexesAfter": 2i32,
            "ok": 1.0,
        },
        _ => bson::doc! {"ok": 1.0},
    }
}

fn handle_stub(stream: &mut TcpStream, state: Arc<Mutex<StubState>>) -> std::io::Result<()> {
    loop {
        let mut header = [0u8; 16];
        if !read_exact_or_eof(stream, &mut header) {
            return Ok(());
        }
        let length = i32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
        if !(21..=48_000_000).contains(&length) {
            return Ok(());
        }
        let request_id = i32::from_le_bytes(header[4..8].try_into().unwrap());
        let mut payload = vec![0u8; length - 16];
        if !read_exact_or_eof(stream, &mut payload) {
            return Ok(());
        }
        let op_code = i32::from_le_bytes(header[12..16].try_into().unwrap());
        if op_code != OP_MSG {
            return Ok(());
        }
        let doc: Document = match bson::deserialize_from_slice(&payload[5..]) {
            Ok(doc) => doc,
            Err(_) => return Ok(()),
        };
        let command = doc
            .keys()
            .find(|key| !key.starts_with('$'))
            .cloned()
            .unwrap_or_default();
        let (silent, reply) = {
            let mut state = state.lock().unwrap();
            state.seen.push(command.clone());
            let reply = stub_reply(&command, &doc, &state);
            (state.silent, reply)
        };
        if silent {
            continue;
        }
        let body: Vec<u8> = bson::serialize_to_vec(&reply).unwrap();
        let mut message = Vec::with_capacity(16 + 4 + 1 + body.len());
        message.extend_from_slice(&((16 + 4 + 1 + body.len()) as i32).to_le_bytes());
        message.extend_from_slice(&1i32.to_le_bytes());
        message.extend_from_slice(&request_id.to_le_bytes());
        message.extend_from_slice(&OP_MSG.to_le_bytes());
        message.extend_from_slice(&0u32.to_le_bytes());
        message.push(0);
        message.extend_from_slice(&body);
        stream.write_all(&message)?;
        stream.flush()?;
    }
}

// ---------------------------------------------------------------------------
// Daemon + wire client helpers.
// ---------------------------------------------------------------------------

struct Daemon {
    child: Child,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

struct ShadowEnv<'a> {
    data: &'a Path,
    mongo_port: u16,
    shadow_url: &'a str,
    log: &'a Path,
    compare_every: Option<u64>,
    fail_shards: Option<&'a str>,
    index_fail_shard: Option<&'a str>,
}

fn start_daemon(env: ShadowEnv<'_>) -> Daemon {
    let sock = env.data.join("nonodb.sock");
    let mut command = Command::new(env!("CARGO_BIN_EXE_nonodb-daemon"));
    command
        .env("NONODB_DATA", env.data)
        .env("NONODB_SOCK", &sock)
        .env("NONODB_MONGO_ADDR", format!("127.0.0.1:{}", env.mongo_port))
        .env("NONODB_MONGO_SHADOW_URL", env.shadow_url)
        .env("NONODB_MONGO_SHADOW_LOG", env.log)
        .env("NONODB_MAINTENANCE_INTERVAL_MS", "60000")
        .env("RUST_LOG", "error")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(every) = env.compare_every {
        command.env("NONODB_MONGO_SHADOW_COMPARE_EVERY", every.to_string());
    }
    if let Some(shards) = env.fail_shards {
        command.env("NONODB_SHARD_WRITE_FAIL_SHARD", shards);
    }
    if let Some(shard) = env.index_fail_shard {
        command.env("NONODB_SHARD_INDEX_FAIL_SHARD", shard);
    }
    let child = command.spawn().expect("spawn nonodb-daemon");
    let daemon = Daemon { child };
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", env.mongo_port)).is_ok() {
            return daemon;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("Mongo wire listener did not become ready");
}

struct Wire {
    stream: TcpStream,
    request_id: i32,
}

impl Wire {
    fn connect(port: u16) -> Self {
        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(60)))
            .unwrap();
        Self {
            stream,
            request_id: 1,
        }
    }

    fn run(&mut self, command: Document) -> Document {
        let body = bson::serialize_to_vec(&command).unwrap();
        let length = 16 + 4 + 1 + body.len();
        let mut message = Vec::with_capacity(length);
        message.extend_from_slice(&(length as i32).to_le_bytes());
        message.extend_from_slice(&self.request_id.to_le_bytes());
        message.extend_from_slice(&0i32.to_le_bytes());
        message.extend_from_slice(&OP_MSG.to_le_bytes());
        message.extend_from_slice(&0u32.to_le_bytes());
        message.push(0);
        message.extend_from_slice(&body);
        self.stream.write_all(&message).unwrap();
        self.request_id += 1;

        let mut header = [0u8; 16];
        self.stream.read_exact(&mut header).unwrap();
        let length = i32::from_le_bytes(header[0..4].try_into().unwrap()) as usize;
        assert!(length > 21);
        let mut payload = vec![0u8; length - 16];
        self.stream.read_exact(&mut payload).unwrap();
        bson::deserialize_from_slice(&payload[5..]).unwrap()
    }
}

fn shadow_entries(path: &Path) -> Vec<Value> {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    raw.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap_or_else(|e| panic!("{line}: {e}")))
        .collect()
}

fn wait_for_entries(path: &Path, want: usize) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let entries = shadow_entries(path);
        if entries.len() >= want || Instant::now() > deadline {
            return entries;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

// ---------------------------------------------------------------------------
// Fixture.
// ---------------------------------------------------------------------------

fn seed_docs() -> Vec<Value> {
    (0..40)
        .map(|i| {
            serde_json::json!({
                "_id": format!("d{i:03}"),
                "group": i % 4,
                "nested": {"v": i},
            })
        })
        .collect()
}

fn seed(data: &Path) {
    let root = data.join("default");
    std::fs::create_dir_all(&root).unwrap();
    let docs = seed_docs();
    let collection = ShardedCollection::create(
        &root,
        "docs",
        ShardOptions {
            shards: SHARDS,
            map_size: 64 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    collection.insert_many(&docs).unwrap();
    let catalog = collection.catalog().clone();
    collection.close();

    let doomed = ShardedCollection::create(
        &root,
        "todel",
        ShardOptions {
            shards: SHARDS,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let doomed_catalog = doomed.catalog().clone();
    doomed.close();

    let store = Store::open(&root).unwrap();
    store.register_sharded("docs", &catalog).unwrap();
    store.register_sharded("todel", &doomed_catalog).unwrap();
    let single = store
        .create_collection("single_docs", CollectionProfile::Standard)
        .unwrap();
    for doc in &docs {
        single.insert_one(doc.clone()).unwrap();
    }
    store.close();
}

/// Ids that route to the requested shards, one per shard.
fn ids_for_shards(data: &Path, wanted: &[usize]) -> Vec<String> {
    let root = data.join("default");
    let collection = ShardedCollection::open(&root, "docs").unwrap();
    let mut found: Vec<(usize, String)> = Vec::new();
    for index in 0..500 {
        let id = format!("route{index:04}");
        let shard = collection.shard_for(&id);
        if wanted.contains(&shard) && !found.iter().any(|(have, _)| *have == shard) {
            found.push((shard, id));
        }
        if found.len() == wanted.len() {
            break;
        }
    }
    collection.close();
    found.sort_by_key(|(shard, _)| *shard);
    found.into_iter().map(|(_, id)| id).collect()
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

#[test]
fn partial_write_on_three_of_ten_shards_is_named_and_not_forwarded() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let stub = Stub::start();
    let log = data.path().join("shadow.jsonl");
    let port = free_port();
    let _daemon = start_daemon(ShadowEnv {
        data: data.path(),
        mongo_port: port,
        shadow_url: &stub.url,
        log: &log,
        compare_every: None,
        fail_shards: Some("1,4,7"),
        index_fail_shard: None,
    });
    let failing = ids_for_shards(data.path(), &[1, 4, 7]);
    let healthy = ids_for_shards(data.path(), &[0, 2]);
    assert_eq!(failing.len(), 3);
    assert_eq!(healthy.len(), 2);
    let documents: Vec<Bson> = failing
        .iter()
        .chain(healthy.iter())
        .map(|id| {
            Bson::Document(bson::doc! {
                "_id": id.as_str(),
                "group": 1i32,
                "nested": {"v": 1i32},
            })
        })
        .collect();
    let mut wire = Wire::connect(port);
    let reply = wire.run(bson::doc! {
        "insert": "docs",
        "$db": "default",
        "documents": documents,
        "request_id": "t13d-partial",
    });
    assert_ne!(reply.get_f64("ok").unwrap_or(0.0), 1.0, "{reply:?}");

    let entries = wait_for_entries(&log, 1);
    assert_eq!(
        entries.len(),
        1,
        "one report entry per failed write: {entries:?}"
    );
    let entry = &entries[0];
    assert_eq!(entry["outcome"], "partial", "{entry}");
    assert_eq!(entry["forwarded"], false);
    assert_eq!(entry["divergent"], true);
    assert!(entry.get("skipped").is_none(), "no collapsed skipped entry");
    let failed_shards: Vec<u64> = entry["failed_shards"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["shard"].as_u64().unwrap())
        .collect();
    assert_eq!(failed_shards, vec![1, 4, 7], "{entry}");
    let written_shards: Vec<u64> = entry["written_shards"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_u64().unwrap())
        .collect();
    assert_eq!(written_shards, vec![0, 2], "{entry}");
    assert_eq!(entry["nonodb"]["code"], "partial_commit");
    // The partial write is not forwarded to MongoDB at all.
    assert!(
        stub.seen().is_empty(),
        "a partial write must not reach MongoDB: {:?}",
        stub.seen()
    );
}

#[test]
fn read_comparison_compares_count_and_checksum_and_sees_a_sharded_read_bug() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let stub = Stub::start();
    let log = data.path().join("shadow.jsonl");
    let port = free_port();
    let _daemon = start_daemon(ShadowEnv {
        data: data.path(),
        mongo_port: port,
        shadow_url: &stub.url,
        log: &log,
        compare_every: Some(1),
        fail_shards: None,
        index_fail_shard: None,
    });
    let mut wire = Wire::connect(port);

    // Capture the merged sharded read exactly as MongoDB would see it.
    let find = wire.run(bson::doc! {
        "find": "docs", "$db": "default", "sort": {"_id": 1i32}, "batchSize": 1000i32,
    });
    assert_eq!(find.get_f64("ok").unwrap_or(0.0), 1.0, "{find:?}");
    let first_batch = find
        .get_document("cursor")
        .unwrap()
        .get_array("firstBatch")
        .unwrap()
        .clone();
    assert_eq!(first_batch.len(), 40);
    let docs: Vec<Document> = first_batch
        .iter()
        .map(|item| match item {
            Bson::Document(doc) => doc.clone(),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    stub.set_remote(docs, 40);

    // A no-op update is a shadowed sharded write, so a comparison runs.
    let update = wire.run(bson::doc! {
        "update": "docs", "$db": "default",
        "updates": [{"q": {"_id": "d000"}, "u": {"$set": {"group": 0i32}}}],
    });
    assert_eq!(update.get_f64("ok").unwrap_or(0.0), 1.0, "{update:?}");
    let entries = wait_for_entries(&log, 2);
    let compare = entries
        .iter()
        .find(|entry| entry["outcome"] == "read_compare")
        .unwrap_or_else(|| panic!("no read comparison: {entries:?}"));
    assert_eq!(compare["identical"], true, "{compare}");
    assert_eq!(compare["divergent"], false);
    assert_eq!(compare["skipped"], false, "comparisons are never silent");
    assert_eq!(compare["nonodb"]["count"], 40);
    assert_eq!(compare["mongodb"]["count"], 40);
    assert_eq!(
        compare["nonodb"]["checksum"], compare["mongodb"]["checksum"],
        "{compare}"
    );

    // Same documents, wrong upstream count: the comparison must diverge.
    stub.set_count(39);
    let update = wire.run(bson::doc! {
        "update": "docs", "$db": "default",
        "updates": [{"q": {"_id": "d001"}, "u": {"$set": {"group": 1i32}}}],
    });
    assert_eq!(update.get_f64("ok").unwrap_or(0.0), 1.0, "{update:?}");
    let entries = wait_for_entries(&log, 4);
    let compares: Vec<&Value> = entries
        .iter()
        .filter(|entry| entry["outcome"] == "read_compare")
        .collect();
    assert_eq!(compares.len(), 2, "{entries:?}");
    let divergent = compares[1];
    assert_eq!(divergent["divergent"], true, "{divergent}");
    assert_eq!(divergent["identical"], false);
    assert!(
        divergent["differences"]
            .as_array()
            .unwrap()
            .iter()
            .any(|value| value == "count"),
        "{divergent}"
    );
}

#[test]
fn create_indexes_fans_out_to_ten_operations_and_partial_ddl_is_divergent() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let stub = Stub::start();
    let log = data.path().join("shadow.jsonl");
    let port = free_port();
    // The last shard fails, so nine shards took the index before the rollback:
    // the exact "succeeds on nine of ten shards" shape from the task.
    let _daemon = start_daemon(ShadowEnv {
        data: data.path(),
        mongo_port: port,
        shadow_url: &stub.url,
        log: &log,
        compare_every: None,
        fail_shards: None,
        index_fail_shard: Some("9"),
    });
    let mut wire = Wire::connect(port);
    let reply = wire.run(bson::doc! {
        "createIndexes": "docs", "$db": "default",
        "indexes": [{"key": {"v": 1i32}, "name": "v_1"}],
    });
    assert_ne!(reply.get_f64("ok").unwrap_or(0.0), 1.0, "{reply:?}");

    let entries = wait_for_entries(&log, 1);
    assert_eq!(entries.len(), 1, "{entries:?}");
    let entry = &entries[0];
    assert_eq!(entry["outcome"], "ddl", "{entry}");
    assert_eq!(entry["operations"].as_array().unwrap().len(), 10, "{entry}");
    assert_eq!(entry["failed_shards"], serde_json::json!([9]));
    assert_eq!(entry["divergent"], true);
    assert_eq!(entry["forwarded"], false, "partial DDL is not forwarded");
    let failed_rows: Vec<&Value> = entry["operations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["status"] == "failed")
        .collect();
    assert_eq!(failed_rows.len(), 1, "{entry}");
    assert_eq!(failed_rows[0]["shard"], 9);
    assert_eq!(
        entry["written_shards"].as_array().unwrap().len(),
        9,
        "nine shards took the index before the rollback: {entry}"
    );
    assert!(
        !stub.seen().iter().any(|command| command == "createIndexes"),
        "a divergent DDL fan-out must not write one index on MongoDB: {:?}",
        stub.seen()
    );
}

#[test]
fn clean_create_indexes_is_ten_written_operations_and_forwards_once() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let stub = Stub::start();
    let log = data.path().join("shadow.jsonl");
    let port = free_port();
    let _daemon = start_daemon(ShadowEnv {
        data: data.path(),
        mongo_port: port,
        shadow_url: &stub.url,
        log: &log,
        compare_every: None,
        fail_shards: None,
        index_fail_shard: None,
    });
    let mut wire = Wire::connect(port);
    let reply = wire.run(bson::doc! {
        "createIndexes": "docs", "$db": "default",
        "indexes": [{"key": {"v": 1i32}, "name": "v_1"}],
    });
    assert_eq!(reply.get_f64("ok").unwrap_or(0.0), 1.0, "{reply:?}");

    let entries = wait_for_entries(&log, 1);
    let entry = &entries[0];
    assert_eq!(entry["outcome"], "ddl", "{entry}");
    assert_eq!(entry["operations"].as_array().unwrap().len(), 10);
    assert_eq!(entry["divergent"], false);
    assert_eq!(entry["forwarded"], true);
    assert!(entry["operations"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["status"] == "written"));
    assert_eq!(
        stub.seen()
            .iter()
            .filter(|command| *command == "createIndexes")
            .count(),
        1,
        "a clean fan-out forwards one command: {:?}",
        stub.seen()
    );
}

#[test]
fn drop_on_ten_shards_is_reported_as_ten_operations() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let stub = Stub::start();
    let log = data.path().join("shadow.jsonl");
    let port = free_port();
    let _daemon = start_daemon(ShadowEnv {
        data: data.path(),
        mongo_port: port,
        shadow_url: &stub.url,
        log: &log,
        compare_every: None,
        fail_shards: None,
        index_fail_shard: None,
    });
    let mut wire = Wire::connect(port);
    let reply = wire.run(bson::doc! {"drop": "todel", "$db": "default"});
    assert_eq!(reply.get_f64("ok").unwrap_or(0.0), 1.0, "{reply:?}");

    let entries = wait_for_entries(&log, 1);
    let entry = &entries[0];
    assert_eq!(entry["outcome"], "ddl", "{entry}");
    assert_eq!(entry["operations"].as_array().unwrap().len(), 10);
    assert_eq!(entry["divergent"], false);
    assert_eq!(entry["forwarded"], true);
    assert_eq!(entry["written_shards"].as_array().unwrap().len(), 10);
    assert!(entry["operations"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["status"] == "dropped"));
    assert!(
        stub.seen().iter().any(|command| command == "drop"),
        "a clean sharded drop forwards one command: {:?}",
        stub.seen()
    );
}

/// Small-volume acceptance: count/checksum parity after shadowed writes on ten
/// shards, with the shadow lag measured as a number. The 1M-write acceptance is
/// **NOT_RUN** here: it needs a real MongoDB upstream and a 1,000,000-document
/// run (see `docs/mongodb-shadow.md`); this test proves the acceptance
/// mechanism at a size the CI host can afford.
#[test]
fn acceptance_count_and_checksum_match_and_lag_is_measured() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let stub = Stub::start();
    let log = data.path().join("shadow.jsonl");
    let port = free_port();
    let _daemon = start_daemon(ShadowEnv {
        data: data.path(),
        mongo_port: port,
        shadow_url: &stub.url,
        log: &log,
        compare_every: Some(1),
        fail_shards: None,
        index_fail_shard: None,
    });
    let mut wire = Wire::connect(port);

    // Write 500 documents across all ten shards.
    let documents: Vec<Bson> = (0..500)
        .map(|i| {
            Bson::Document(bson::doc! {
                "_id": format!("bulk{i:04}"),
                "group": i % 8,
                "nested": {"v": i as i64},
            })
        })
        .collect();
    let insert = wire.run(bson::doc! {
        "insert": "docs", "$db": "default", "documents": documents,
    });
    assert_eq!(insert.get_f64("ok").unwrap_or(0.0), 1.0, "{insert:?}");
    assert_eq!(
        insert.get_i32("n").unwrap_or_default(),
        500,
        "sharded insert must report every document: {insert:?}"
    );

    // Capture the merged sharded read after the writes and mirror it upstream.
    let find = wire.run(bson::doc! {
        "find": "docs", "$db": "default", "sort": {"_id": 1i32}, "batchSize": 2000i32,
    });
    let first_batch = find
        .get_document("cursor")
        .unwrap()
        .get_array("firstBatch")
        .unwrap()
        .clone();
    assert_eq!(first_batch.len(), 540);
    let docs: Vec<Document> = first_batch
        .iter()
        .map(|item| match item {
            Bson::Document(doc) => doc.clone(),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    stub.set_remote(docs, 540);

    // A shadowed no-op write triggers the comparison on the full collection.
    let update = wire.run(bson::doc! {
        "update": "docs", "$db": "default",
        "updates": [{"q": {"_id": "d000"}, "u": {"$set": {"group": 0i32}}}],
    });
    assert_eq!(update.get_f64("ok").unwrap_or(0.0), 1.0, "{update:?}");

    let entries = wait_for_entries(&log, 3);
    let compare = entries
        .iter()
        .rev()
        .find(|entry| entry["outcome"] == "read_compare")
        .unwrap_or_else(|| panic!("no read comparison: {entries:?}"));
    assert_eq!(compare["identical"], true, "{compare}");
    assert_eq!(compare["nonodb"]["count"], 540);
    assert_eq!(
        compare["nonodb"]["checksum"],
        compare["mongodb"]["checksum"]
    );
    // Lag is measured, not "up to": both numbers are present and positive.
    assert!(compare["elapsed_ms"].as_u64().is_some(), "{compare}");
    assert_eq!(compare["timeout_ms"], 3000, "{compare}");
    let write_entry = entries
        .iter()
        .find(|entry| entry["command"] == "update" && entry["outcome"] == "compared")
        .unwrap_or_else(|| panic!("no write entry: {entries:?}"));
    assert!(
        write_entry["lag_ms"].as_u64().is_some(),
        "shadow lag must be a measured number: {write_entry}"
    );
}

#[test]
fn unsupported_text_search_is_typed_not_a_mongodb_mismatch() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let stub = Stub::start();
    let log = data.path().join("shadow.jsonl");
    let port = free_port();
    let _daemon = start_daemon(ShadowEnv {
        data: data.path(),
        mongo_port: port,
        shadow_url: &stub.url,
        log: &log,
        compare_every: None,
        fail_shards: None,
        index_fail_shard: None,
    });
    let mut wire = Wire::connect(port);
    let reply = wire.run(bson::doc! {
        "find": "docs", "$db": "default",
        "filter": {"$text": {"$search": "anything"}},
    });
    assert_ne!(reply.get_f64("ok").unwrap_or(0.0), 1.0, "{reply:?}");

    // `explain` is not a wire command, but on a sharded collection it is one of
    // the typed unsupported surfaces and must not be a mismatch either.
    let explain = wire.run(bson::doc! {
        "explain": {"find": "docs", "filter": {}}, "$db": "default",
    });
    assert_ne!(explain.get_f64("ok").unwrap_or(0.0), 1.0, "{explain:?}");

    let entries = wait_for_entries(&log, 2);
    assert_eq!(entries.len(), 2, "{entries:?}");
    for entry in &entries {
        assert_eq!(entry["outcome"], "unsupported", "{entry}");
        assert_eq!(entry["code"], "unsupported_operation");
        assert_eq!(entry["mismatch"], false);
        assert_eq!(entry["divergent"], false);
        assert!(entry.get("diff").is_none(), "not a MongoDB diff: {entry}");
        assert!(
            stub.seen().is_empty(),
            "an unsupported operation is not forwarded: {:?}",
            stub.seen()
        );
    }
    assert_eq!(entries[0]["operation"], "find $text", "{entries:?}");
    assert_eq!(entries[1]["operation"], "explain", "{entries:?}");
}

#[test]
fn per_request_timeout_is_reported_as_measured_numbers() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let stub = Stub::start();
    stub.go_silent();
    let log = data.path().join("shadow.jsonl");
    let port = free_port();
    let _daemon = start_daemon(ShadowEnv {
        data: data.path(),
        mongo_port: port,
        shadow_url: &stub.url,
        log: &log,
        compare_every: None,
        fail_shards: None,
        index_fail_shard: None,
    });
    let mut wire = Wire::connect(port);
    let reply = wire.run(bson::doc! {
        "update": "docs", "$db": "default",
        "updates": [{"q": {"_id": "d000"}, "u": {"$set": {"group": 0i32}}}],
    });
    assert_eq!(reply.get_f64("ok").unwrap_or(0.0), 1.0, "{reply:?}");

    let entries = wait_for_entries(&log, 1);
    let entry = &entries[0];
    assert_eq!(entry["outcome"], "error", "{entry}");
    assert_eq!(entry["timed_out"], true);
    assert_eq!(entry["timeout_ms"], 3000);
    let elapsed = entry["elapsed_ms"].as_u64().expect("a measured number");
    assert!(
        (3000..=6000).contains(&elapsed),
        "elapsed must be measured around the 3s limit: {entry}"
    );
}
