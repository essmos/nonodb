//! End-to-end: the default create path is a one-shard sharded catalog and the
//! running daemon adds one shard when the configured threshold is exceeded.
//!
//! This test runs the real binary over the Unix socket, because both behaviors
//! live in the daemon request path, not in a library helper.

#![cfg(unix)]

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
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
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or_else(|| panic!("invalid status line in {head}"));
    HttpResponse {
        status,
        body: raw[split + 4..].to_vec(),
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

fn start_daemon(data: &Path) -> Daemon {
    start_daemon_with(data, true)
}

/// Serialises child-process spawning against the in-process reshard failpoint
/// environment variable so one test cannot inherit another's interruption.
static SPAWN_ENV_LOCK: Mutex<()> = Mutex::new(());

fn start_daemon_with(data: &Path, auto_grow: bool) -> Daemon {
    let sock = data.join("nonodb.sock");
    let child = {
        let _env_guard = SPAWN_ENV_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Command::new(env!("CARGO_BIN_EXE_nonodb-daemon"))
            .env("NONODB_DATA", data)
            .env("NONODB_SOCK", &sock)
            .env("NONODB_MAP_SIZE", (16 * 1024 * 1024).to_string())
            .env("NONODB_AUTO_SHARD_GROW", if auto_grow { "1" } else { "0" })
            .env("NONODB_AUTO_SHARD_TARGET_BYTES", (64 * 1024).to_string())
            .env("NONODB_AUTO_SHARD_GROW_PERCENT", "50")
            // A freshly created shard uses ~40 KiB of LMDB pages and two
            // small writes reach ~56 KiB, while 802 documents with 2 KiB
            // payloads use ~1.4 MiB. A 512 KiB floor keeps maintenance from
            // growing the collection before `create_index` regardless of CI
            // scheduling, yet still grows it once the bulk insert lands.
            .env("NONODB_AUTO_SHARD_MIN_BYTES", (512 * 1024).to_string())
            .env("NONODB_AUTO_SHARD_COOLDOWN_SECS", "0")
            .env("NONODB_AUTO_SHARD_MAX_COUNT", "2")
            .env("NONODB_AUTO_SHARD_INTERVAL_SECS", "1")
            .env("NONODB_MAINTENANCE_INTERVAL_MS", "200")
            .env_remove("NONODB_RESHARD_STOP_PHASE")
            .env("RUST_LOG", "error")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn nonodb-daemon")
    };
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

/// Executes one request, retrying the typed `catalog_busy` that an online
/// shard grow returns while it drains writers or publishes a new topology.
fn exec(sock: &Path, request: Value) -> HttpResponse {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let response = http(sock, "POST", "/v1/exec", Some(&request));
        if response.status != 409 || Instant::now() >= deadline {
            return response;
        }
        let busy = response
            .json()
            .get("error")
            .map(|error| {
                error["code"] == "catalog_busy"
                    && error["details"]["retryable"].as_bool().unwrap_or(false)
            })
            .unwrap_or(false);
        if !busy {
            return response;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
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

fn collection_info(sock: &Path, coll: &str) -> Value {
    let listed = result(&exec(sock, json!({"op": "list_collections"})));
    listed["collection_info"]
        .as_array()
        .and_then(|entries| entries.iter().find(|entry| entry["name"] == coll))
        .cloned()
        .unwrap_or_else(|| panic!("`{coll}` missing from list_collections: {listed}"))
}

fn shard_count(sock: &Path, coll: &str) -> u64 {
    collection_info(sock, coll)["shard_count"]
        .as_u64()
        .unwrap_or(0)
}

/// Deterministic, poorly compressible payload so the grow decision sees real
/// logical bytes instead of a long run of one character.
fn payload(seed: u32, len: usize) -> String {
    const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut state = seed.wrapping_mul(2_654_435_761).wrapping_add(1);
    let mut out = String::with_capacity(len);
    for _ in 0..len {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        out.push(ALPHABET[(state as usize) % ALPHABET.len()] as char);
    }
    out
}

#[test]
fn default_create_is_one_shard_and_daemon_grows_it_automatically() {
    let data = tempfile::tempdir().unwrap();
    let daemon = start_daemon(data.path());

    // Default create: no storage profile and no sharded options.
    let created = result(&exec(
        &daemon.sock,
        json!({"op": "create_collection", "coll": "docs"}),
    ));
    assert_eq!(created["profile"], "columnar");
    assert_eq!(created["sharded"], true);
    assert_eq!(created["shard_count"], 1);
    let info = collection_info(&daemon.sock, "docs");
    assert_eq!(info["sharded"], true);
    assert_eq!(info["shard_count"], 1);
    assert!(data
        .path()
        .join("default/docs/shard-0000/data.mdb")
        .exists());
    assert!(
        !data.path().join("default/docs/data.mdb").exists(),
        "the default create must not materialise a root-store collection"
    );

    // The one-shard catalog keeps the atomic columnar surface.
    result(&exec(
        &daemon.sock,
        json!({"op": "create_index", "coll": "docs", "field": "email", "unique": true}),
    ));
    result(&exec(
        &daemon.sock,
        json!({
            "op": "write_batch",
            "ops": [
                {"op": "insert", "coll": "docs", "doc": {"_id": "a", "email": "a@example.com", "n": 1}},
                {"op": "update", "coll": "docs", "filter": {"_id": "a"}, "update": {"$set": {"n": 2}}}
            ]
        }),
    ));
    let upsert = result(&exec(
        &daemon.sock,
        json!({
            "op": "update",
            "coll": "docs",
            "filter": {"_id": "b"},
            "update": {"$set": {"email": "b@example.com"}},
            "upsert": true
        }),
    ));
    assert_eq!(upsert["upserted_id"], json!("b"));

    let docs: Vec<Value> = (0..800)
        .map(|index| {
            json!({
                "_id": format!("grow-{index:04}"),
                "email": format!("grow-{index:04}@example.com"),
                "payload": payload(index as u32, 2048),
            })
        })
        .collect();
    result(&exec(
        &daemon.sock,
        json!({"op": "insert_many", "coll": "docs", "docs": docs}),
    ));

    let deadline = Instant::now() + Duration::from_secs(90);
    let mut count = shard_count(&daemon.sock, "docs");
    while count < 2 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(200));
        count = shard_count(&daemon.sock, "docs");
    }
    assert_eq!(count, 2, "the daemon must add exactly one shard");
    assert!(data
        .path()
        .join("default/docs/shard-0001/data.mdb")
        .exists());

    let total = result(&exec(
        &daemon.sock,
        json!({"op": "count", "coll": "docs", "filter": {}}),
    ));
    assert_eq!(
        total["count"],
        json!(802),
        "growth must preserve every acknowledged document"
    );
    let found = result(&exec(
        &daemon.sock,
        json!({"op": "find_one", "coll": "docs", "filter": {"_id": "grow-0799"}}),
    ));
    assert_eq!(found["email"], json!("grow-0799@example.com"));
}

#[test]
fn auto_grow_resumes_after_a_daemon_restart_with_a_journal() {
    let data = tempfile::tempdir().unwrap();
    {
        // Automatic growth is off for this phase so no shard is added before
        // the journal is created deliberately.
        let daemon = start_daemon_with(data.path(), false);
        result(&exec(
            &daemon.sock,
            json!({"op": "create_collection", "coll": "docs"}),
        ));
        let docs: Vec<Value> = (0..200)
            .map(|index| {
                json!({
                    "_id": format!("restart-{index:04}"),
                    "payload": payload(index as u32 + 10_000, 1024),
                })
            })
            .collect();
        result(&exec(
            &daemon.sock,
            json!({"op": "insert_many", "coll": "docs", "docs": docs}),
        ));
        assert_eq!(shard_count(&daemon.sock, "docs"), 1);
    }

    // Leave a real interrupted add-shard journal on disk, as a killed grow
    // would, then restart the daemon and require the maintenance path to
    // finish it without losing documents.
    let database_root = data.path().join("default");
    let interrupted = {
        let _env_guard = SPAWN_ENV_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        std::env::set_var("NONODB_RESHARD_STOP_PHASE", "copying");
        let interrupted = nonodb_core::shard::add_shard(&database_root, "docs");
        std::env::remove_var("NONODB_RESHARD_STOP_PHASE");
        interrupted
    };
    assert!(interrupted.is_err(), "the failpoint must leave a journal");
    let journal = nonodb_core::shard::read_catalog(&database_root.join("docs")).unwrap();
    assert!(
        journal.migration.is_some(),
        "a resumable journal is expected"
    );
    assert_eq!(journal.shard_count(), 1);

    let daemon = start_daemon(data.path());
    let deadline = Instant::now() + Duration::from_secs(60);
    while shard_count(&daemon.sock, "docs") < 2 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(
        shard_count(&daemon.sock, "docs"),
        2,
        "the daemon must resume the journal and publish the new shard"
    );
    let catalog = nonodb_core::shard::read_catalog(&database_root.join("docs")).unwrap();
    assert!(catalog.migration.is_none());
    let total = result(&exec(
        &daemon.sock,
        json!({"op": "count", "coll": "docs", "filter": {}}),
    ));
    assert_eq!(total["count"], json!(200));
}
