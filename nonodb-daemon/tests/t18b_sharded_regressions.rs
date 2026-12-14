//! T18b: the two sharded fail-closed bugs found by the Docker TCK lab.
//!
//! 1. `set_graph` must not report success for a graph it cannot serve. A
//!    sharded node collection bound to a different (single-store or sharded)
//!    edge collection has no engine behind it, so the bind is refused with a
//!    typed `unsupported_operation` that names the collection *before* success.
//! 2. `drop_database` must remove every sharded catalog and shard directory for
//!    the database, so recreating the database and the sharded collection only
//!    ever serves the new topology.
//!
//! Both scenarios run against the real daemon socket on a 10-shard fixture.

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

fn exec(sock: &Path, database: &str, request: Value) -> HttpResponse {
    let path = if database == "default" {
        "/v1/exec".to_string()
    } else {
        format!("/{database}/v1/exec")
    };
    http(sock, "POST", &path, Some(&request))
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

fn error(response: &HttpResponse) -> Value {
    assert!(
        (400..500).contains(&response.status),
        "expected a client error, got {}: {}",
        response.status,
        response.text()
    );
    let value = response.json();
    assert_eq!(value["ok"], false, "expected an error: {}", response.text());
    value["error"].clone()
}

fn create_sharded(sock: &Path, database: &str, coll: &str, shards: usize) {
    let response = exec(
        sock,
        database,
        json!({
            "op": "create_collection",
            "coll": coll,
            "sharded": {"shards": shards, "shard_key": "hash"},
        }),
    );
    result(&response);
}

fn drop_shards(data: &Path, database: &str, coll: &str) -> usize {
    let dir = data.join(database).join(coll);
    if !dir.exists() {
        return 0;
    }
    std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("shard-"))
        .count()
}

fn list_collections(sock: &Path, database: &str) -> Vec<Value> {
    let response = exec(sock, database, json!({"op": "list_collections"}));
    result(&response)
        .get("collection_info")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_else(|| panic!("list_collections result has no collection_info"))
}

#[test]
fn set_graph_on_sharded_nodes_with_single_store_edges_is_refused_before_success() {
    let data = tempfile::tempdir().unwrap();
    let daemon = start_daemon(data.path());
    create_sharded(&daemon.sock, "default", "nodes", 10);
    let standard = exec(
        &daemon.sock,
        "default",
        json!({"op": "create_collection", "coll": "edges"}),
    );
    result(&standard);
    result(&exec(
        &daemon.sock,
        "default",
        json!({"op": "insert", "coll": "edges", "doc": {"_id": "e1", "from": "a", "to": "b", "label": "L"}}),
    ));

    let bind = exec(
        &daemon.sock,
        "default",
        json!({
            "op": "set_graph",
            "coll": "nodes",
            "def": {
                "node_collection": "nodes",
                "edge_collection": "edges",
                "directed": true,
                "label_field": "label",
                "from_field": "from",
                "to_field": "to",
            },
        }),
    );
    match bind.json().get("ok").and_then(Value::as_bool) {
        Some(true) => {
            // If the daemon ever claims the bind, every graph read must serve
            // it. Until a sharded graph engine exists this branch is a bug.
            let cypher = exec(
                &daemon.sock,
                "default",
                json!({"op": "cypher", "coll": "nodes", "query": "MATCH (n) RETURN count(n)"}),
            );
            assert_eq!(
                cypher.json()["ok"],
                true,
                "set_graph succeeded but cypher cannot serve the bound graph: {}",
                cypher.text()
            );
        }
        Some(false) => {
            let error = error(&bind);
            let code = error["code"].as_str().unwrap_or_default();
            assert_eq!(
                code,
                "unsupported_operation",
                "set_graph must fail typed: {}",
                bind.text()
            );
            let details = &error["details"];
            assert_eq!(
                details["reason"],
                "sharded_graph_unsupported",
                "reason must be typed: {}",
                bind.text()
            );
            assert_eq!(
                details["collection"],
                "nodes",
                "typed error must name the sharded collection: {}",
                bind.text()
            );
        }
        other => panic!("unexpected set_graph answer {other:?}: {}", bind.text()),
    }

    // No phantom standard `nodes` collection may be created next to the shard
    // catalog by the refused bind.
    let listed = list_collections(&daemon.sock, "default");
    let nodes = listed
        .iter()
        .filter(|entry| entry["name"] == "nodes")
        .collect::<Vec<_>>();
    assert_eq!(nodes.len(), 1, "expected one logical `nodes`: {listed:?}");
    assert_eq!(
        nodes[0]["sharded"], true,
        "`nodes` must stay a sharded collection: {listed:?}"
    );
    assert!(
        !data.path().join("default/nodes/data.mdb").exists(),
        "a refused set_graph must not materialise a root-store collection"
    );
}

#[test]
fn set_graph_on_self_sharded_collection_still_binds_and_serves_cypher() {
    let data = tempfile::tempdir().unwrap();
    let daemon = start_daemon(data.path());
    create_sharded(&daemon.sock, "default", "graph_nodes", 10);
    let count = (0..40)
        .map(|index| {
            json!({
                "_id": format!("n{index:03}"),
                "label": "N",
                "from": format!("n{:03}", (index + 1) % 40),
                "to": format!("n{:03}", (index + 2) % 40),
            })
        })
        .collect::<Vec<_>>();
    result(&exec(
        &daemon.sock,
        "default",
        json!({"op": "insert_many", "coll": "graph_nodes", "docs": count}),
    ));

    let bind = exec(
        &daemon.sock,
        "default",
        json!({
            "op": "set_graph",
            "coll": "graph_nodes",
            "def": {
                "node_collection": "graph_nodes",
                "edge_collection": "graph_nodes",
                "directed": true,
                "label_field": "label",
                "from_field": "from",
                "to_field": "to",
            },
        }),
    );
    result(&bind);
    let cypher = exec(
        &daemon.sock,
        "default",
        json!({"op": "cypher", "coll": "graph_nodes", "query": "MATCH (n) RETURN count(n) AS c"}),
    );
    let value = result(&cypher);
    let rows = value["rows"].as_array().cloned().unwrap_or_default();
    assert!(
        !rows.is_empty() && rows.iter().all(|row| row["c"].as_i64().unwrap_or(0) > 0),
        "self-sharded graph binding must stay served: {value}"
    );
}

#[test]
fn drop_database_removes_sharded_catalogs_and_recreate_serves_the_new_topology() {
    let data = tempfile::tempdir().unwrap();
    let daemon = start_daemon(data.path());
    result(&exec(
        &daemon.sock,
        "default",
        json!({"op": "create_database", "name": "t18b"}),
    ));
    create_sharded(&daemon.sock, "t18b", "c1", 10);
    result(&exec(
        &daemon.sock,
        "t18b",
        json!({"op": "insert", "coll": "c1", "doc": {"_id": "old-1"}}),
    ));
    assert_eq!(drop_shards(data.path(), "t18b", "c1"), 10);

    let dropped = exec(
        &daemon.sock,
        "default",
        json!({"op": "drop_database", "name": "t18b"}),
    );
    let value = result(&dropped);
    assert_eq!(value["dropped"], true, "{value}");
    assert!(
        !data.path().join("t18b").exists(),
        "drop_database left the database directory behind"
    );

    // Recreate the database and the same sharded collection name. The old
    // catalog must be gone: create succeeds, insert works, and the old id is
    // not visible.
    result(&exec(
        &daemon.sock,
        "default",
        json!({"op": "create_database", "name": "t18b"}),
    ));
    create_sharded(&daemon.sock, "t18b", "c1", 10);
    let inserted = exec(
        &daemon.sock,
        "t18b",
        json!({"op": "insert", "coll": "c1", "doc": {"_id": "new-1", "v": 1}}),
    );
    result(&inserted);
    let old = exec(
        &daemon.sock,
        "t18b",
        json!({"op": "find", "coll": "c1", "filter": {"_id": "old-1"}}),
    );
    assert_eq!(
        result(&old).as_array().map(Vec::len),
        Some(0),
        "old sharded rows must not survive the drop"
    );
    let listed = list_collections(&daemon.sock, "t18b");
    let c1 = listed.iter().filter(|entry| entry["name"] == "c1").count();
    assert_eq!(
        c1, 1,
        "recreated catalog must be registered once: {listed:?}"
    );
}
