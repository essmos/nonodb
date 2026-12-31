//! End-to-end ObjectId `_id` contract over the HTTP API on sharded
//! collections: Extended JSON ids in insert/update/delete/findAndModify and
//! upsert results (`{"$oid": ...}` for explicit ObjectIds, UUID strings for
//! auto-generated HTTP ids), mixed string/ObjectId filters and BSON sort order.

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

fn exec(sock: &Path, request: Value) -> Value {
    let response = http(sock, "POST", "/v1/exec", Some(&request));
    assert_eq!(
        response.status,
        200,
        "unexpected status for {request}: {}",
        response.text()
    );
    let value = response.json();
    assert_eq!(value["ok"], true, "{}", response.text());
    value["result"].clone()
}

#[test]
fn sharded_object_id_http_contract_and_upsert_ids() {
    let data = tempfile::tempdir().unwrap();
    let daemon = start_daemon(data.path());
    let sock = &daemon.sock;
    for (coll, shards) in [("multi", 3usize), ("one", 1usize)] {
        exec(
            sock,
            json!({
                "op": "create_collection",
                "coll": coll,
                "sharded": {"shards": shards, "shard_key": "hash"},
            }),
        );

        let oid_a = json!({"$oid": "000000000000000000000001"});
        let oid_b = json!({"$oid": "ffffffffffffffffffffffff"});
        let oid_new = json!({"$oid": "0000000000000000000000aa"});
        exec(
            sock,
            json!({
                "op": "set_collection_history",
                "coll": coll,
                "max_versions": 10,
            }),
        );

        // Explicit ObjectId `_id` echoes back as Extended JSON.
        let inserted = exec(
            sock,
            json!({"op": "insert", "coll": coll, "doc": {"_id": oid_a, "kind": "a", "v": 1}}),
        );
        assert_eq!(inserted["inserted_id"], oid_a, "{coll}: {inserted}");

        // HTTP keeps the core UUID v4 default when `_id` is absent.
        let auto = exec(
            sock,
            json!({"op": "insert", "coll": coll, "doc": {"kind": "auto", "v": 5}}),
        );
        assert!(
            auto["inserted_id"].is_string(),
            "{coll}: HTTP auto id must stay a UUID string: {auto}"
        );
        let auto_id = auto["inserted_id"].clone();

        // Mixed string/ObjectId batch keeps caller order in inserted_ids.
        let batch = exec(
            sock,
            json!({
                "op": "insert_many",
                "coll": coll,
                "docs": [
                    {"_id": "a-string", "kind": "string", "v": 0},
                    {"_id": oid_b, "kind": "b", "v": 2},
                ],
            }),
        );
        assert_eq!(
            batch["inserted_ids"],
            json!(["a-string", oid_b]),
            "{coll}: {batch}"
        );

        // BSON sort order: strings precede ObjectIds.
        let sorted = exec(
            sock,
            json!({
                "op": "find",
                "coll": coll,
                "filter": {"kind": {"$in": ["string", "a", "b"]}},
                "sort": [["_id", 1]],
            }),
        );
        let rows = sorted.as_array().unwrap();
        assert_eq!(rows.len(), 3, "{coll}: {sorted}");
        assert_eq!(rows[0]["_id"], json!("a-string"));
        assert_eq!(rows[1]["_id"], oid_a);
        assert_eq!(rows[2]["_id"], oid_b);

        // `$in` over mixed string/ObjectId values.
        let mixed = exec(
            sock,
            json!({
                "op": "find",
                "coll": coll,
                "filter": {"_id": {"$in": ["a-string", oid_b]}},
                "sort": [["_id", 1]],
            }),
        );
        let mixed_rows = mixed.as_array().unwrap();
        assert_eq!(mixed_rows.len(), 2, "{coll}: {mixed}");
        assert_eq!(mixed_rows[0]["_id"], json!("a-string"));
        assert_eq!(mixed_rows[1]["_id"], oid_b);

        // Point update by ObjectId.
        let updated = exec(
            sock,
            json!({
                "op": "update",
                "coll": coll,
                "filter": {"_id": oid_a},
                "update": {"$set": {"v": 11}},
            }),
        );
        assert_eq!(updated["matched"], json!(1), "{coll}: {updated}");
        assert_eq!(updated["modified"], json!(1), "{coll}: {updated}");
        let point = exec(
            sock,
            json!({"op": "find_one", "coll": coll, "filter": {"_id": oid_a}}),
        );
        assert_eq!(point["v"], json!(11), "{coll}: {point}");

        // Exact-ObjectId upsert returns the exact Extended JSON id.
        let exact_upsert = exec(
            sock,
            json!({
                "op": "update",
                "coll": coll,
                "filter": {"_id": oid_new},
                "update": {"$set": {"kind": "exact-upsert", "v": 3}},
                "upsert": true,
            }),
        );
        assert_eq!(
            exact_upsert["upserted_id"], oid_new,
            "{coll}: {exact_upsert}"
        );

        // Unanchored HTTP upsert generates a string UUID, matching the core
        // contract, and the generated id addresses the document.
        let auto_upsert = exec(
            sock,
            json!({
                "op": "update",
                "coll": coll,
                "filter": {"kind": "auto-upsert"},
                "update": {"$set": {"v": 9}},
                "upsert": true,
            }),
        );
        let auto_upsert_id = auto_upsert["upserted_id"].clone();
        assert!(
            auto_upsert_id.is_string(),
            "{coll}: unanchored HTTP upsert must generate a string id: {auto_upsert}"
        );
        let found = exec(
            sock,
            json!({
                "op": "find_one",
                "coll": coll,
                "filter": {"_id": auto_upsert_id},
            }),
        );
        assert_eq!(found["v"], json!(9), "{coll}: {found}");

        // findAndModify exact ObjectId and unanchored upsert.
        let fam = exec(
            sock,
            json!({
                "op": "find_and_modify",
                "coll": coll,
                "filter": {"_id": oid_b},
                "update": {"$set": {"v": 12}},
                "new": true,
            }),
        );
        assert_eq!(fam["value"]["_id"], oid_b, "{coll}: {fam}");
        assert_eq!(fam["value"]["v"], json!(12), "{coll}: {fam}");

        let fam_upsert = exec(
            sock,
            json!({
                "op": "find_and_modify",
                "coll": coll,
                "filter": {"kind": "fam-auto"},
                "update": {"$set": {"v": 4}},
                "upsert": true,
                "new": true,
            }),
        );
        assert_eq!(
            fam_upsert["upserted_id"], fam_upsert["value"]["_id"],
            "{coll}: {fam_upsert}"
        );
        assert!(
            fam_upsert["upserted_id"].is_string(),
            "{coll}: unanchored find_and_modify upsert must generate a string id: {fam_upsert}"
        );

        // History and get_version accept the ObjectId `_id` as Extended JSON
        // and return revisions whose stored document keeps the same `_id`.
        let history = exec(
            sock,
            json!({
                "op": "history",
                "coll": coll,
                "id": oid_a,
                "include_docs": true,
            }),
        );
        let revisions = history["revisions"].as_array().unwrap();
        assert!(!revisions.is_empty(), "{coll}: {history}");
        assert!(
            revisions
                .iter()
                .filter_map(|entry| entry.get("doc"))
                .all(|doc| doc["_id"] == oid_a),
            "{coll}: {history}"
        );
        let rev = revisions[0]["rev"].as_u64().unwrap();
        let version = exec(
            sock,
            json!({
                "op": "get_version",
                "coll": coll,
                "id": oid_a,
                "version": rev,
            }),
        );
        assert_eq!(version["doc"]["_id"], oid_a, "{coll}: {version}");

        // Delete by ObjectId and by the generated HTTP string id.
        let deleted = exec(
            sock,
            json!({
                "op": "delete",
                "coll": coll,
                "filter": {"_id": {"$in": [oid_a, auto_id]}},
                "multi": true,
            }),
        );
        assert_eq!(deleted["deleted"], json!(2), "{coll}: {deleted}");
        let gone = exec(
            sock,
            json!({"op": "find_one", "coll": coll, "filter": {"_id": oid_a}}),
        );
        assert!(gone.is_null(), "{coll}: {gone}");
    }
}
