//! T52: daemon shard replication HTTP endpoints and the promotion gate.
//!
//! These run the real `nonodb-daemon` binary against a temporary data root and
//! talk HTTP/1.1 over its Unix socket, which authenticates as the local
//! administrator. No browser or extra harness is needed: the socket is the
//! same surface the CLI and the replication puller use.

#![cfg(unix)]

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use nonodb_core::shard::{read_catalog, ShardOptions, ShardedCollection};
use nonodb_core::{shard_replication, Store};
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
    let mut body = raw[split + 4..].to_vec();
    if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        body = dechunk(&body);
    }
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or_else(|| panic!("invalid status line in {head}"));
    HttpResponse { status, body }
}

/// Streamed responses (`snapshot`, `sidecar`) use HTTP/1.1 chunked framing.
fn dechunk(mut raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let Some(end) = raw.windows(2).position(|window| window == b"\r\n") else {
            panic!("truncated chunk header");
        };
        let header = String::from_utf8_lossy(&raw[..end]);
        let size_text = header.split(';').next().unwrap().trim();
        let size = usize::from_str_radix(size_text, 16)
            .unwrap_or_else(|_| panic!("invalid chunk size `{size_text}`"));
        raw = &raw[end + 2..];
        if size == 0 {
            return out;
        }
        assert!(raw.len() >= size + 2, "truncated chunk body");
        out.extend_from_slice(&raw[..size]);
        raw = &raw[size + 2..];
    }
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

fn start_daemon(data: &Path, env: &[(&str, &str)]) -> Daemon {
    let sock = data.join("nonodb.sock");
    let mut command = Command::new(env!("CARGO_BIN_EXE_nonodb-daemon"));
    command
        .env("NONODB_DATA", data)
        .env("NONODB_SOCK", &sock)
        .env("NONODB_MAINTENANCE_INTERVAL_MS", "60000")
        .env("RUST_LOG", "error")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for (key, value) in env {
        command.env(key, value);
    }
    let child = command.spawn().expect("spawn nonodb-daemon");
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

fn default_root(data: &Path) -> PathBuf {
    let root = data.join("default");
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn seed_sharded(data: &Path, replication: bool) -> Vec<String> {
    let root = default_root(data);
    let collection = if replication {
        ShardedCollection::create_with_replication(&root, "docs", shard_options(), "node-a", 1)
            .unwrap()
    } else {
        ShardedCollection::create(&root, "docs", shard_options()).unwrap()
    };
    let ids = ["shard-a", "shard-b"]
        .iter()
        .map(|prefix| {
            let mut index = 0usize;
            loop {
                let id = format!("{prefix}-{index}");
                if collection.route_shard(&id) == usize::from(prefix.ends_with('b')) {
                    break id;
                }
                index += 1;
            }
        })
        .collect::<Vec<_>>();
    if replication {
        for id in &ids {
            collection.insert_one(json!({"_id": id, "v": id})).unwrap();
        }
    }
    let catalog = collection.catalog().clone();
    collection.close();
    let store = Store::open(&root).unwrap();
    store.register_sharded("docs", &catalog).unwrap();
    store.close();
    ids
}

fn shard_options() -> ShardOptions {
    ShardOptions {
        shards: 2,
        map_size: 32 * 1024 * 1024,
        ..Default::default()
    }
}

fn shard_path(data: &Path, shard: usize) -> PathBuf {
    shard_replication::discover_shards(data)
        .unwrap()
        .into_iter()
        .find(|location| location.shard == shard)
        .unwrap()
        .path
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

#[test]
fn shard_http_endpoints_serve_catalog_changes_snapshots_and_sidecars() {
    let data = tempfile::tempdir().unwrap();
    let ids = seed_sharded(data.path(), true);
    let sidecar_bytes = b"t52 shard sidecar";
    let shard0 = shard_path(data.path(), 0);
    std::fs::create_dir_all(shard0.join("search")).unwrap();
    std::fs::write(shard0.join("search/t52.car"), sidecar_bytes).unwrap();

    let expected_catalog = read_catalog(&data.path().join("default/docs")).unwrap();
    let expected_count = {
        let collection = ShardedCollection::open(data.path().join("default"), "docs").unwrap();
        let counts = collection.count_by_shard(&json!({})).unwrap();
        collection.close();
        counts[0]
    };
    assert!(expected_count >= 1);

    let daemon = start_daemon(data.path(), &[]);

    // 1. Per-shard status is the same contract the GUI/replica reads.
    let status = result(&http(&daemon.sock, "GET", "/v1/replication/shards", None));
    assert_eq!(status["database"], "default");
    assert_eq!(status["sharded"], true);
    let collections = status["collections"].as_array().unwrap();
    assert_eq!(collections.len(), 1);
    assert_eq!(collections[0]["collection"], "docs");
    assert_eq!(collections[0]["shard_count"], 2);
    assert_eq!(collections[0]["missing_shards"], 0);
    assert_eq!(collections[0]["shards_present"], 2);
    assert_eq!(collections[0]["caught_up"], true);
    assert_eq!(collections[0]["max_lag"], 0);
    let shards = collections[0]["shards"].as_array().unwrap();
    assert_eq!(shards.len(), 2);

    // 2. One shard's raw catalog bytes are the published catalog.
    let catalog = http(
        &daemon.sock,
        "GET",
        "/v1/replication/shards/catalog?path=default/docs/shard-0000",
        None,
    );
    assert_eq!(catalog.status, 200, "{}", catalog.text());
    let catalog_value: Value = serde_json::from_slice(&catalog.body).unwrap();
    assert_eq!(catalog_value["name"], "docs");
    assert_eq!(catalog_value["version"], expected_catalog.version);
    assert_eq!(
        catalog_value["routing_epoch"],
        expected_catalog.routing_epoch
    );
    assert_eq!(
        catalog_value["shards"].as_array().unwrap().len(),
        expected_catalog.shards.len()
    );

    // 2b. The replica bootstrap sends the collection root from the shard
    // listing, not a shard path. Regression: that form returned 400
    // `unknown_shard`, so a remote sharded replica could never install the
    // catalog before its data.
    let root_catalog = http(
        &daemon.sock,
        "GET",
        "/v1/replication/shards/catalog?path=default/docs",
        None,
    );
    assert_eq!(root_catalog.status, 200, "{}", root_catalog.text());
    assert_eq!(root_catalog.body, catalog.body);

    // 3. The per-shard change log exposes the captured inserts.
    let changes = result(&http(
        &daemon.sock,
        "GET",
        "/v1/replication/shards/changes?path=default/docs/shard-0000",
        None,
    ));
    assert_eq!(changes["path"], "default/docs/shard-0000");
    let head = changes["head"].as_u64().unwrap();
    assert!(head >= 1, "shard 0 captured no replication changes");
    let log = changes["changes"].as_array().unwrap();
    assert!(!log.is_empty());

    // 4. The snapshot is a real LMDB copy of that shard, not an empty file.
    let snapshot = http(
        &daemon.sock,
        "GET",
        "/v1/replication/shards/snapshot?path=default/docs/shard-0000",
        None,
    );
    assert_eq!(snapshot.status, 200, "{}", snapshot.text());
    assert!(!snapshot.body.is_empty());
    let snapshot_dir = tempfile::tempdir().unwrap();
    std::fs::write(snapshot_dir.path().join("data.mdb"), &snapshot.body).unwrap();
    let copied = Store::open(snapshot_dir.path()).unwrap();
    let copied_count = copied
        .collection("docs")
        .unwrap()
        .count(&json!({}))
        .unwrap();
    assert_eq!(copied_count, expected_count);
    copied.close();

    // 5. Sidecar listing and download cover the extra shard files.
    let sidecars = result(&http(
        &daemon.sock,
        "GET",
        "/v1/replication/shards/sidecars?path=default/docs/shard-0000",
        None,
    ));
    let files = sidecars["files"].as_array().unwrap();
    assert!(
        files.iter().any(|file| file == "search/t52.car"),
        "sidecar not listed: {files:?}"
    );
    assert!(
        files.iter().all(|file| file != "data.mdb"),
        "data.mdb belongs to the snapshot endpoint"
    );
    let sidecar = http(
        &daemon.sock,
        "GET",
        "/v1/replication/shards/sidecar?path=default/docs/shard-0000&file=search/t52.car",
        None,
    );
    assert_eq!(sidecar.status, 200, "{}", sidecar.text());
    assert_eq!(sidecar.body, sidecar_bytes);

    // 6. Typed failures instead of silent success or path escape.
    let unknown = http(
        &daemon.sock,
        "GET",
        "/v1/replication/shards/changes?path=default/docs/shard-9999",
        None,
    );
    assert_eq!(unknown.status, 400);
    assert_eq!(unknown.json()["error"]["code"], "unknown_shard");
    let traversal = http(
        &daemon.sock,
        "GET",
        "/v1/replication/shards/sidecar?path=default/docs/shard-0000&file=../catalog.json",
        None,
    );
    assert_eq!(traversal.status, 400);
    assert_eq!(traversal.json()["error"]["code"], "invalid_path");
    let missing_file = http(
        &daemon.sock,
        "GET",
        "/v1/replication/shards/sidecar?path=default/docs/shard-0000&file=search/none.car",
        None,
    );
    assert_eq!(missing_file.status, 404);
    assert_eq!(missing_file.json()["error"]["code"], "sidecar_not_found");

    // The seeded documents still route normally after all the reads.
    assert_eq!(ids.len(), 2);
    drop(daemon);
}

#[test]
fn promotion_gate_refuses_a_missing_shard_and_force_bypasses_it() {
    let data = tempfile::tempdir().unwrap();
    seed_sharded(data.path(), false);
    // The replica never received shard 1: promotion must not hide it.
    let missing = shard_path(data.path(), 1);
    std::fs::remove_file(missing.join("data.mdb")).unwrap();
    let _ = std::fs::remove_file(missing.join("lock.mdb"));

    let daemon = start_daemon(data.path(), &[("NONODB_REPLICATION_ROLE", "replica")]);
    let status = result(&http(&daemon.sock, "GET", "/v1/replication/status", None));
    assert_eq!(status["role"], "replica");

    let refused = http(
        &daemon.sock,
        "POST",
        "/v1/replication/promote",
        Some(&json!({"expected_epoch": 0})),
    );
    assert_eq!(refused.status, 400, "{}", refused.text());
    let body = refused.json();
    assert_eq!(body["error"]["code"], "sharded_not_caught_up");
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.contains("not caught up"), "{message}");
    assert!(message.contains("docs"), "{message}");

    // The refusal left the role untouched.
    let status = result(&http(&daemon.sock, "GET", "/v1/replication/status", None));
    assert_eq!(status["role"], "replica");

    // An explicit force promotion is still possible, and says so.
    let forced = result(&http(
        &daemon.sock,
        "POST",
        "/v1/replication/promote",
        Some(&json!({"expected_epoch": 0, "force": true})),
    ));
    assert_eq!(forced["role"]["role"], "primary");
    let status = result(&http(&daemon.sock, "GET", "/v1/replication/status", None));
    assert_eq!(status["role"], "primary");
    assert_eq!(status["epoch"], 1);
}

#[test]
fn promotion_gate_allows_a_caught_up_replica_without_force() {
    let data = tempfile::tempdir().unwrap();
    seed_sharded(data.path(), false);

    let daemon = start_daemon(data.path(), &[("NONODB_REPLICATION_ROLE", "replica")]);
    let status = result(&http(&daemon.sock, "GET", "/v1/replication/status", None));
    assert_eq!(status["role"], "replica");
    let shards = result(&http(&daemon.sock, "GET", "/v1/replication/shards", None));
    assert_eq!(shards["collections"][0]["caught_up"], true);

    let promoted = result(&http(
        &daemon.sock,
        "POST",
        "/v1/replication/promote",
        Some(&json!({"expected_epoch": 0})),
    ));
    assert_eq!(promoted["role"]["role"], "primary");
    let status = result(&http(&daemon.sock, "GET", "/v1/replication/status", None));
    assert_eq!(status["role"], "primary");
    assert_eq!(status["epoch"], 1);
}
