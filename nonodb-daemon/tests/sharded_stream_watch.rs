//! T10: pinned global `_seq` + consumer-group `watch` on a sharded stream.
//!
//! Runs the real daemon so the assertion covers the whole path: the sharded
//! insert that reserves and publishes a global offset, the pinned stream/lease
//! metadata in the root store, the claim bounded by the published watermark, and
//! the merged `_seq` read across shards.
//!
//! A non-group `watch` on a sharded collection without automatic events keeps
//! the single-store document-watch contract (polls the collection's own
//! documents in `_id` order), while `prune_stream` stays refused because a
//! global contiguous retention boundary is not wired.

#![cfg(unix)]

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::Store;
use serde_json::{json, Value};

const SHARDS: usize = 4;

struct Daemon {
    child: Child,
    sock: PathBuf,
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

    fn result(&self) -> Value {
        assert_eq!(self.status, 200, "unexpected status: {}", self.text());
        let value = self.json();
        assert_eq!(value["ok"], true, "{}", self.text());
        value["result"].clone()
    }
}

fn http(sock: &Path, method: &str, path: &str, body: Option<&Value>) -> HttpResponse {
    let mut stream = UnixStream::connect(sock)
        .unwrap_or_else(|error| panic!("connect {}: {error}", sock.display()));
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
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
        .env("NONODB_MAINTENANCE_INTERVAL_MS", "60000")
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

/// Seeds a sharded collection plus one id per shard, so every document in the
/// test is guaranteed to land on a different shard.
fn seed_sharded(data: &Path) {
    let root = data.join("default");
    std::fs::create_dir_all(&root).unwrap();
    let collection = ShardedCollection::create(
        &root,
        "orders",
        ShardOptions {
            shards: SHARDS,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let catalog = collection.catalog().clone();
    collection.close();
    let store = Store::open(&root).unwrap();
    store.register_sharded("orders", &catalog).unwrap();
    store.close();
}

/// Ids that route to the requested shard, generated by probing the routing map.
fn ids_for_shard(
    catalog: &nonodb_core::shard::ShardCatalog,
    shard: usize,
    count: usize,
) -> Vec<String> {
    let mut out = Vec::with_capacity(count);
    for index in 0..1_000_000 {
        let id = format!("t10-stream-{index:06}");
        if catalog.route_hash(&id) == shard {
            out.push(id);
            if out.len() == count {
                break;
            }
        }
    }
    out
}

fn exec(sock: &Path, request: Value) -> HttpResponse {
    http(sock, "POST", "/v1/exec", Some(&request))
}

/// Reads the NDJSON body of a group `watch` and returns `(_, _seq)` pairs in the
/// order the server delivered them.
fn group_frames(body: &[u8]) -> Vec<(String, u64)> {
    let mut out = Vec::new();
    for line in String::from_utf8_lossy(body).lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let Some(seq) = value.get("_seq").and_then(Value::as_u64) else {
            continue;
        };
        let id = value
            .get("_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        out.push((id, seq));
    }
    out
}

#[test]
fn group_read_returns_one_increasing_global_seq_across_shards() {
    let data = tempfile::tempdir().unwrap();
    seed_sharded(data.path());
    let daemon = start_daemon(data.path());
    let created = exec(
        &daemon.sock,
        json!({"op": "create_stream", "coll": "orders"}),
    );
    assert_eq!(created.status, 200, "{}", created.text());
    let group = exec(
        &daemon.sock,
        json!({"op": "create_stream_group", "coll": "orders", "group": "sync", "start": "earliest"}),
    );
    assert_eq!(group.status, 200, "{}", group.text());

    // 40 writes, round-robin over the four shards, so the global order is a
    // merge of four local orders rather than one shard's order.
    let catalog = {
        let root = data.path().join("default");
        let store = Store::open(&root).unwrap();
        let catalog = store.sharded_catalog("orders").unwrap().unwrap();
        store.close();
        catalog
    };
    let per_shard: Vec<Vec<String>> = (0..SHARDS)
        .map(|shard| ids_for_shard(&catalog, shard, 10))
        .collect();
    let mut written = 0usize;
    for round in 0..10 {
        for (shard, ids) in per_shard.iter().enumerate() {
            let id = &ids[round];
            let response = exec(
                &daemon.sock,
                json!({"op": "insert", "coll": "orders", "doc": {"_id": id, "shard": shard}}),
            );
            assert_eq!(response.status, 200, "{}", response.text());
            written += 1;
        }
    }
    assert_eq!(written, 40);

    let stats = exec(
        &daemon.sock,
        json!({"op": "stream_stats", "coll": "orders"}),
    );
    let stats = stats.result();
    let stream = &stats["streams"][0];
    assert_eq!(stream["head_seq"], 40, "{stats}");
    assert_eq!(stream["allocated_seq"], 40, "{stats}");
    assert_eq!(stream["seq_gaps"], 0, "{stats}");
    assert_eq!(stream["groups"][0]["next_seq"], 0, "{stats}");

    // One batch, held under a long lease so the deadline ends the stream before
    // the lease expires and redelivers it. That keeps "no duplicates" meaningful.
    let watch = http(
        &daemon.sock,
        "POST",
        "/v1/watch",
        Some(&json!({
            "op": "watch",
            "coll": "orders",
            "mode": "group",
            "group": "sync",
            "member": "worker-1",
            "limit": 100,
            "lease_ms": 60000,
            "timeout_ms": 1500,
        })),
    );
    assert_eq!(watch.status, 200, "{}", watch.text());
    let frames = group_frames(&watch.body);
    let seqs: Vec<u64> = frames.iter().map(|(_, seq)| *seq).collect();
    assert_eq!(seqs.len(), 40, "one batch of 40: {seqs:?}");
    assert!(
        seqs.windows(2).all(|pair| pair[0] < pair[1]),
        "one strictly increasing global order, got {seqs:?}"
    );
    assert_eq!(seqs, (1..=40).collect::<Vec<_>>());

    // The events really are spread over every shard: a single shard could not
    // have produced the merged order. Read the per-shard row counts from the
    // running daemon; opening the shard environments from this test would fight
    // the daemon for the catalog lock.
    let metrics = exec(
        &daemon.sock,
        json!({"op": "get_collection_metrics", "coll": "orders"}),
    );
    let metrics = metrics.result();
    let shards = metrics["shard_details"].as_array().expect("per-shard rows");
    assert_eq!(shards.len(), SHARDS, "{metrics}");
    let populated = shards
        .iter()
        .filter(|row| row["rows"].as_u64().unwrap_or(0) > 0)
        .count();
    assert_eq!(
        populated, SHARDS,
        "every shard holds part of the stream: {metrics}"
    );
}

#[test]
fn reserved_seq_and_prune_stay_fail_closed_on_a_sharded_stream() {
    let data = tempfile::tempdir().unwrap();
    seed_sharded(data.path());
    let daemon = start_daemon(data.path());

    let created = exec(
        &daemon.sock,
        json!({"op": "create_stream", "coll": "orders"}),
    );
    assert_eq!(created.status, 200, "{}", created.text());

    // A user-supplied offset would break the global order: rejected before any
    // shard is touched.
    let rejected = exec(
        &daemon.sock,
        json!({"op": "insert", "coll": "orders", "doc": {"_id": "t10-bad", "_seq": 7}}),
    );
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    let error = rejected.json()["error"].clone();
    assert_eq!(error["code"], "invalid_query", "{error}");
    assert_eq!(error["details"]["reason"], "reserved_seq_field", "{error}");

    // The same rejection through write_batch, and nothing was stored.
    let rejected = exec(
        &daemon.sock,
        json!({"op": "write_batch", "ops": [
            {"op": "insert", "coll": "orders", "doc": {"_id": "t10-bad-2", "_seq": 9}}
        ]}),
    );
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    assert_eq!(rejected.json()["error"]["code"], "invalid_query");

    let missing = exec(
        &daemon.sock,
        json!({"op": "find", "coll": "orders", "filter": {"_id": {"$in": ["t10-bad", "t10-bad-2"]}}}),
    );
    assert_eq!(missing.result().as_array().unwrap().len(), 0);

    // An update that rewrites `_seq` is refused too.
    let rejected = exec(
        &daemon.sock,
        json!({"op": "update", "coll": "orders", "filter": {"_id": "t10-order-00000"},
               "update": {"$set": {"_seq": 3}}, "multi": true}),
    );
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    assert_eq!(rejected.json()["error"]["code"], "invalid_query");

    // Retention needs one global contiguous boundary: refused, not approximated.
    let prune = exec(
        &daemon.sock,
        json!({"op": "prune_stream", "coll": "orders", "batch": 10}),
    );
    assert_eq!(prune.status, 400, "{}", prune.text());
    let error = prune.json()["error"].clone();
    assert_eq!(error["code"], "unsupported_operation", "{error}");
    assert_eq!(
        error["details"]["reason"], "sharded_stream_prune_not_wired",
        "{error}"
    );

    let inserted = exec(
        &daemon.sock,
        json!({"op": "insert", "coll": "orders", "doc": {"_id": "01ARZ3NDEKTSV4RRFFQ69G5FAV"}}),
    );
    assert_eq!(inserted.status, 200, "{}", inserted.text());

    // A non-group `watch` on a sharded collection whose automatic events are
    // disabled keeps the single-store document-watch contract: poll the
    // collection's own documents in `_id` order instead of requiring events.
    let watch = http(
        &daemon.sock,
        "POST",
        "/v1/watch",
        Some(&json!({"op": "watch", "coll": "orders", "timeout_ms": 200})),
    );
    assert_eq!(watch.status, 200, "{}", watch.text());
    let body = watch.text();
    let saw_document = body
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line.trim()).ok())
        .any(|event| event["_id"] == "01ARZ3NDEKTSV4RRFFQ69G5FAV");
    assert!(
        saw_document,
        "document watch did not return orders doc: {body}"
    );
}
