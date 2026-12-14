//! Dispatch-level regression test for automatic indexes on sharded
//! collections.
//!
//! The bug this guards against was in `exec_inner`: the early sharded
//! `try_execute_guarded` call returned a successful read before
//! `AutoIndexer::record` ran, so real sharded read shapes never reached the
//! candidate registry even though `capabilities.auto_index` claimed support.
//!
//! Everything below goes through the real daemon socket. The fixture is seeded
//! before the daemon starts, the maintenance worker performs the auto-index
//! tick, and the per-shard/catalog truth is checked offline after the daemon
//! stops so no in-process helper can hide a missing shard.

#![cfg(unix)]

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use nonodb_core::shard::{read_catalog, ShardCatalog, ShardOptions, ShardedCollection};
use nonodb_core::Store;
use serde_json::{json, Value};

struct Daemon {
    child: Child,
    sock: PathBuf,
}

impl Daemon {
    fn stop(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        // Drop would kill an already-reaped child; skip it.
        std::mem::forget(self);
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct HttpResponse {
    status: u16,
    body: Vec<u8>,
}

impl HttpResponse {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|error| {
            panic!(
                "response {} is not JSON ({error}): {}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        })
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).to_string()
    }
}

fn http(sock: &Path, method: &str, path: &str, body: Option<&Value>) -> HttpResponse {
    let mut stream = UnixStream::connect(sock)
        .unwrap_or_else(|error| panic!("connect {}: {error}", sock.display()));
    stream
        .set_read_timeout(Some(Duration::from_secs(120)))
        .unwrap();
    let payload = body
        .map(|value| serde_json::to_vec(value).unwrap())
        .unwrap_or_default();
    let mut request =
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if body.is_some() {
        request.push_str("Content-Type: application/json\r\n");
        request.push_str(&format!("Content-Length: {}\r\n", payload.len()));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).unwrap();
    stream.write_all(&payload).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let split = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap_or_else(|| panic!("invalid HTTP response for {path}"));
    let head = String::from_utf8_lossy(&raw[..split]);
    let body = raw[split + 4..].to_vec();
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or_else(|| panic!("invalid status line in {head}"));
    HttpResponse { status, body }
}

fn healthz(sock: &Path) -> bool {
    if !sock.exists() {
        return false;
    }
    let Ok(mut stream) = UnixStream::connect(sock) else {
        return false;
    };
    if stream
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .is_err()
    {
        return false;
    }
    let mut raw = Vec::new();
    if stream.read_to_end(&mut raw).is_err() {
        return false;
    }
    raw.starts_with(b"HTTP/1.1 200")
}

fn start_daemon(data: &Path) -> Daemon {
    let sock = data.join("nonodb.sock");
    let child = Command::new(env!("CARGO_BIN_EXE_nonodb-daemon"))
        .env("NONODB_DATA", data)
        .env("NONODB_SOCK", &sock)
        .env("NONODB_MAINTENANCE_INTERVAL_MS", "200")
        .env("NONODB_AUTO_INDEX", "1")
        .env("NONODB_AUTO_INDEX_MIN_HITS", "4")
        .env("NONODB_AUTO_INDEX_WINDOW", "300")
        .env("NONODB_AUTO_INDEX_MIN_DOCS", "0")
        .env("NONODB_AUTO_INDEX_INTERVAL", "1")
        .env("RUST_LOG", "error")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn nonodb-daemon");
    let daemon = Daemon { child, sock };
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if healthz(&daemon.sock) {
            return daemon;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("daemon did not become ready at {}", daemon.sock.display());
}

fn shard_options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 32 * 1024 * 1024,
        ..Default::default()
    }
}

fn seed_collection(root: &Path, name: &str, shards: usize) -> ShardCatalog {
    let collection = ShardedCollection::create(root, name, shard_options(shards)).unwrap();
    for index in 0..12 {
        collection
            .insert_one(json!({
                "_id": format!("{name}-{index}"),
                "status": format!("s{index}"),
            }))
            .unwrap();
    }
    let catalog = collection.catalog().clone();
    collection.close();
    catalog
}

fn seed(data: &Path) {
    let root = data.join("default");
    std::fs::create_dir_all(&root).unwrap();
    // One-shard and multi-shard cases in the same database.
    let one = seed_collection(&root, "docs1", 1);
    let many = seed_collection(&root, "docs3", 3);
    let negative = seed_collection(&root, "faildocs", 3);

    let store = Store::open(&root).unwrap();
    store.register_sharded("docs1", &one).unwrap();
    store.register_sharded("docs3", &many).unwrap();
    store.register_sharded("faildocs", &negative).unwrap();
    store.close();
}

fn exec(sock: &Path, request: Value) -> HttpResponse {
    http(sock, "POST", "/v1/exec", Some(&request))
}

fn result(response: &HttpResponse) -> Value {
    assert_eq!(
        response.status,
        200,
        "unexpected status: {}",
        response.text()
    );
    let value = response.json();
    assert_eq!(value["ok"], true, "{}", response.text());
    value["result"].clone()
}

fn list_indexes(sock: &Path, coll: &str) -> HttpResponse {
    exec(sock, json!({"op": "list_indexes", "coll": coll}))
}

fn has_status_index(response: &HttpResponse) -> bool {
    if response.status != 200 {
        return false;
    }
    response.json()["result"]["indexes"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|index| index["field"] == "status")
}

fn wait_for_status_index(sock: &Path, coll: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut last = String::new();
    while Instant::now() < deadline {
        let response = list_indexes(sock, coll);
        if has_status_index(&response) {
            return;
        }
        last = response.text();
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("automatic index on `{coll}` was not created; last list_indexes: {last}");
}

fn find_request(coll: &str, value: &str) -> Value {
    json!({
        "op": "find",
        "coll": coll,
        "filter": {"status": value},
        "limit": 10,
    })
}

fn open_with_retry(root: &Path, coll: &str) -> ShardedCollection {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match ShardedCollection::open(root, coll) {
            Ok(collection) => return collection,
            Err(error) if Instant::now() < deadline => {
                eprintln!("reopening {coll} after daemon exit: {error}");
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(error) => panic!("open sharded `{coll}` after daemon exit: {error}"),
        }
    }
}

fn catalog_has_status_index(catalog: &ShardCatalog, shards: usize) -> bool {
    let Some(indexes) = catalog.indexes.as_ref() else {
        return false;
    };
    indexes.len() == shards
        && indexes
            .iter()
            .all(|shard| shard.iter().any(|(name, _)| name == "status"))
}

fn verify_on_disk(data: &Path, coll: &str, shards: usize) {
    let root = data.join("default");
    let catalog = read_catalog(&root.join(coll)).unwrap();
    assert_eq!(catalog.shard_count(), shards, "{coll} shard count");
    assert!(
        catalog_has_status_index(&catalog, shards),
        "catalog metadata for `{coll}` does not list `status` on every shard: {:?}",
        catalog.indexes
    );

    let collection = open_with_retry(&root, coll);
    let per_shard = collection.list_indexes_by_shard().unwrap();
    assert_eq!(per_shard.len(), shards, "{coll} per-shard list");
    for (shard, indexes) in per_shard.iter().enumerate() {
        assert!(
            indexes.iter().any(|(name, _)| name == "status"),
            "shard {shard} of `{coll}` is missing the automatic index: {indexes:?}"
        );
    }
}

fn verify_absent_on_disk(data: &Path, coll: &str) {
    let root = data.join("default");
    let catalog = read_catalog(&root.join(coll)).unwrap();
    assert!(
        catalog.indexes.as_ref().is_none_or(|shards| shards
            .iter()
            .all(|indexes| indexes.iter().all(|(name, _)| name != "status"))),
        "failed requests leaked into the catalog metadata: {:?}",
        catalog.indexes
    );

    let collection = open_with_retry(&root, coll);
    for indexes in collection.list_indexes_by_shard().unwrap() {
        assert!(
            indexes.iter().all(|(name, _)| name != "status"),
            "failed requests created an automatic index: {indexes:?}"
        );
    }
}

#[test]
fn sharded_dispatch_records_successful_reads_and_ignores_failures() {
    let data = tempfile::tempdir().unwrap();
    seed(data.path());
    let daemon = start_daemon(data.path());

    // Six distinct misses per collection, all the same indexable shape
    // (`status` equality), enough to cross MIN_HITS=4. Distinct values keep
    // the requests genuinely distinct while still matching seeded documents.
    for coll in ["docs1", "docs3"] {
        for index in 0..6 {
            let response = exec(&daemon.sock, find_request(coll, &format!("s{index}")));
            let rows = result(&response);
            assert_eq!(
                rows.as_array().map(Vec::len),
                Some(1),
                "seeded read on {coll} returned {rows}"
            );
        }
        wait_for_status_index(&daemon.sock, coll);
    }

    // A failed sharded read with the same shape must never be recorded. The
    // invalid hint fails inside the shard dispatch; the filter alone would
    // otherwise be a valid auto-index candidate.
    for index in 0..6 {
        let response = exec(
            &daemon.sock,
            json!({
                "op": "find",
                "coll": "faildocs",
                "filter": {"status": format!("s{index}")},
                "hint": {"$unsupported": 1},
                "limit": 10,
            }),
        );
        assert_ne!(
            response.status,
            200,
            "failing hint unexpectedly succeeded: {}",
            response.text()
        );
        assert_eq!(response.json()["ok"], false, "{}", response.text());
    }
    // Give the maintenance worker several ticks; a leaked candidate would be
    // built by now.
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        !has_status_index(&list_indexes(&daemon.sock, "faildocs")),
        "a failed request was recorded as an auto-index candidate"
    );

    daemon.stop();

    verify_on_disk(data.path(), "docs1", 1);
    verify_on_disk(data.path(), "docs3", 3);
    verify_absent_on_disk(data.path(), "faildocs");
}
