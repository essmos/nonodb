//! Regression: sharded writes must obey the primary lease / partition guard.
//!
//! Sharded writes never enter the single-store writer queue, which is where
//! `replicator::writable()` used to be enforced. A replica -- or a primary
//! whose quorum lease expired after a partition -- could therefore still
//! acknowledge a sharded insert/update/delete/batch with HTTP 200. These tests
//! prove the sharded write path returns the same typed `read_only` 403 as the
//! root-store path, and that reads keep working on the fenced node.
//!
//! Each test builds a real sharded (2-shard) collection on a writable primary
//! first, then fences the node and retries the writes against the *existing*
//! sharded catalog. That is the regression: the guard must fire on the sharded
//! dispatch path, not only while creating a catalog.

#![cfg(unix)]

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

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

fn start_daemon(data: &Path, sock: &Path, extra: &[(&str, &str)]) -> Daemon {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nonodb-daemon"));
    command
        .env("NONODB_DATA", data)
        .env("NONODB_SOCK", sock)
        .env("NONODB_MAINTENANCE_INTERVAL_MS", "60000")
        .env("RUST_LOG", "error")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for (key, value) in extra {
        command.env(key, value);
    }
    let child = command.spawn().expect("spawn nonodb-daemon");
    let daemon = Daemon {
        child,
        sock: sock.to_path_buf(),
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if healthz(&daemon.sock) {
            return daemon;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("daemon did not become ready at {}", daemon.sock.display());
}

fn stop(daemon: Daemon, sock: &Path) {
    let mut daemon = daemon;
    let _ = daemon.child.kill();
    let _ = daemon.child.wait();
    let _ = std::fs::remove_file(sock);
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

/// Creates the 2-shard `orders` catalog and proves the shipped binary can
/// write it while the node is writable.
fn seed_sharded_orders(sock: &Path) {
    result(&exec(
        sock,
        json!({
            "op": "create_collection",
            "coll": "orders",
            "sharded": {"shards": 2, "shard_key": "hash"},
        }),
    ));
    result(&exec(
        sock,
        json!({"op": "insert", "coll": "orders", "doc": {"_id": "seed", "n": 1}}),
    ));
}

/// Every sharded write shape the brief calls out must now be refused with the
/// typed `read_only` 403 instead of being acknowledged.
fn assert_sharded_writes_refused(sock: &Path, context: &str) {
    let writes = [
        (
            "insert",
            json!({"op": "insert", "coll": "orders", "doc": {"_id": "zombie", "n": 2}}),
        ),
        (
            "update",
            json!({"op": "update", "coll": "orders", "filter": {"_id": "seed"}, "update": {"$set": {"n": 3}}}),
        ),
        (
            "delete",
            json!({"op": "delete", "coll": "orders", "filter": {"_id": "seed"}}),
        ),
        (
            "write_batch",
            json!({
                "op": "write_batch",
                "ops": [
                    {"op": "insert", "coll": "orders", "doc": {"_id": "zombie-batch", "n": 4}},
                    {"op": "update", "coll": "orders", "filter": {"_id": "seed"}, "update": {"$set": {"n": 5}}}
                ]
            }),
        ),
    ];
    for (op, request) in writes {
        let response = exec(sock, request);
        assert_eq!(
            response.status,
            403,
            "{context}: sharded {op} was accepted instead of refused: {}",
            response.text()
        );
        let value = response.json();
        assert_eq!(value["ok"], false, "{context}: {op} returned ok: {value}");
        assert_eq!(
            value["error"]["code"], "read_only",
            "{context}: {op} returned the wrong error shape: {value}"
        );
    }

    // The fence must not break reads: a fenced node still answers a sharded
    // read from its shard environments.
    let count = result(&exec(
        sock,
        json!({"op": "count", "coll": "orders", "filter": {}}),
    ));
    assert_eq!(
        count["count"], 1,
        "{context}: the sharded read path was affected by the write gate: {count}"
    );
}

#[test]
fn stale_lease_primary_refuses_sharded_writes() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path().to_path_buf();
    let sock = root.join("nonodb.sock");

    // Phase 1: writable primary with no voters creates the sharded catalog.
    let daemon = start_daemon(&root, &sock, &[]);
    seed_sharded_orders(&sock);
    stop(daemon, &sock);

    // Phase 2: restart with configured voters that are unreachable, so the
    // quorum lease is never acquired (the stale-lease / zombie-primary case).
    let daemon = start_daemon(
        &root,
        &sock,
        &[
            ("NONODB_REPLICATION_ENABLED", "1"),
            ("NONODB_REPLICATION_ROLE", "primary"),
            ("NONODB_REPLICATION_ORIGIN", "zombie-primary"),
            (
                "NONODB_REPLICATION_VOTERS",
                "http://127.0.0.1:1,http://127.0.0.1:2,http://127.0.0.1:3",
            ),
            ("NONODB_REPLICATION_ADVERTISE_URL", "http://127.0.0.1:65533"),
            ("NONODB_REPLICATION_LEASE_TTL", "2"),
            ("NONODB_REPLICATION_LEASE_INTERVAL", "1"),
        ],
    );
    let status = result(&http(&sock, "GET", "/v1/replication/status", None));
    assert_eq!(status["read_only"], true, "{status}");
    assert_eq!(status["lease_valid"], false, "{status}");
    assert_sharded_writes_refused(&sock, "stale lease");
    drop(daemon);
}

#[test]
fn partitioned_demoted_primary_refuses_sharded_writes() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path().to_path_buf();
    let sock = root.join("nonodb.sock");

    let daemon = start_daemon(&root, &sock, &[]);
    seed_sharded_orders(&sock);

    // A primary that lost its quorum self-demotes to `replica` (this is the
    // state the partition guard leaves behind). Use the real control-plane
    // demotion so the persistence path is exercised too.
    let status = result(&http(&sock, "GET", "/v1/replication/status", None));
    let epoch = status["epoch"].as_u64().unwrap_or(0);
    let demoted = http(
        &sock,
        "POST",
        "/v1/replication/demote",
        Some(&json!({"expected_epoch": epoch})),
    );
    assert_eq!(demoted.status, 200, "demote failed: {}", demoted.text());
    let status = result(&http(&sock, "GET", "/v1/replication/status", None));
    assert_eq!(status["role"], "replica", "{status}");
    assert_eq!(status["read_only"], true, "{status}");

    assert_sharded_writes_refused(&sock, "partitioned replica");
    drop(daemon);
}
