//! End-to-end: automatic change events, watch, and webhooks on a sharded
//! logical collection.
//!
//! A sharded write commits its event in the same shard LMDB transaction as the
//! document; the daemon then drains it into the logical (unsharded) `_events`
//! collection at least once with the event `_id` as the idempotency key. These
//! tests run the real binary over the Unix socket and cover the setting, the
//! write path, `_id` polling, long-poll/stream `watch`, consumer groups over
//! `_events`, and webhook delivery with HMAC, retry, dead-letter and threshold
//! bootstrap.

#![cfg(unix)]

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::Store;
use ring::hmac;
use serde_json::{json, Value};

const SHARDS: usize = 4;
const SECRET: &str = "sharded-events-secret";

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
    let sock = data.join("nonodb.sock");
    let child = Command::new(env!("CARGO_BIN_EXE_nonodb-daemon"))
        .env("NONODB_DATA", data)
        .env("NONODB_SOCK", &sock)
        .env("NONODB_MAINTENANCE_INTERVAL_MS", "1000")
        .env("NONODB_AUTO_SHARD_GROW", "0")
        .env("SHARDED_HOOK_SECRET", SECRET)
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

fn start_daemon_grow(data: &Path) -> Daemon {
    let sock = data.join("nonodb.sock");
    let child = Command::new(env!("CARGO_BIN_EXE_nonodb-daemon"))
        .env("NONODB_DATA", data)
        .env("NONODB_SOCK", &sock)
        .env("NONODB_MAP_SIZE", (16 * 1024 * 1024).to_string())
        .env("NONODB_MAINTENANCE_INTERVAL_MS", "200")
        .env("NONODB_AUTO_SHARD_GROW", "1")
        .env("NONODB_AUTO_SHARD_TARGET_BYTES", (64 * 1024).to_string())
        .env("NONODB_AUTO_SHARD_GROW_PERCENT", "50")
        .env("NONODB_AUTO_SHARD_MIN_BYTES", "0")
        .env("NONODB_AUTO_SHARD_COOLDOWN_SECS", "0")
        .env("NONODB_AUTO_SHARD_MAX_COUNT", "2")
        .env("NONODB_AUTO_SHARD_INTERVAL_SECS", "1")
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

/// Retries the typed `catalog_busy` an online grow returns while it drains
/// writers or publishes a topology.
fn exec_retry_busy(sock: &Path, request: Value) -> HttpResponse {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let response = exec(sock, request.clone());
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

fn grow_payload(seed: u32, len: usize) -> String {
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

fn seed_sharded(data: &Path, name: &str) {
    seed_sharded_with(data, name, SHARDS);
}

fn seed_sharded_with(data: &Path, name: &str, shards: usize) {
    let root = data.join("default");
    std::fs::create_dir_all(&root).unwrap();
    let collection = ShardedCollection::create(
        &root,
        name,
        ShardOptions {
            shards,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let catalog = collection.catalog().clone();
    collection.close();
    let store = Store::open(&root).unwrap();
    store.register_sharded(name, &catalog).unwrap();
    store.close();
}

fn ids_for_shard(
    catalog: &nonodb_core::shard::ShardCatalog,
    shard: usize,
    count: usize,
) -> Vec<String> {
    let mut out = Vec::with_capacity(count);
    for index in 0..1_000_000 {
        let id = format!("evt-{index:06}");
        if catalog.route_hash(&id) == shard {
            out.push(id);
            if out.len() == count {
                break;
            }
        }
    }
    out
}

fn catalog(data: &Path, name: &str) -> nonodb_core::shard::ShardCatalog {
    let root = data.join("default");
    let store = Store::open(&root).unwrap();
    let catalog = store.sharded_catalog(name).unwrap().unwrap();
    store.close();
    catalog
}

fn exec(sock: &Path, request: Value) -> HttpResponse {
    http(sock, "POST", "/v1/exec", Some(&request))
}

fn result(sock: &Path, request: Value) -> Value {
    exec(sock, request).result()
}

fn all_events(sock: &Path) -> Vec<Value> {
    result(
        sock,
        json!({"op": "find", "coll": "_events", "filter": {},
               "sort": [["_id", 1]], "limit": 5000}),
    )
    .as_array()
    .cloned()
    .unwrap_or_default()
}

fn wait_for<F: FnMut() -> bool>(what: &str, mut check: F) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if check() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("timed out waiting for {what}");
}

#[test]
fn setting_writes_poll_and_watch_on_events() {
    let data = tempfile::tempdir().unwrap();
    seed_sharded(data.path(), "orders");
    let daemon = start_daemon(data.path());

    let set = result(
        &daemon.sock,
        json!({"op": "set_collection_events", "coll": "orders", "enabled": true,
               "ops": ["insert", "update", "delete"]}),
    );
    assert_eq!(set["enabled"], json!(true), "{set}");
    assert_eq!(set["sharded"], json!(true), "{set}");
    let got = result(
        &daemon.sock,
        json!({"op": "get_collection_events", "coll": "orders"}),
    );
    assert_eq!(got["enabled"], json!(true), "{got}");
    assert_eq!(got["ops"], json!(["insert", "update", "delete"]), "{got}");

    let catalog = catalog(data.path(), "orders");
    let ids: Vec<String> = (0..SHARDS)
        .flat_map(|shard| ids_for_shard(&catalog, shard, 1))
        .collect();
    for id in &ids {
        result(
            &daemon.sock,
            json!({"op": "insert", "coll": "orders", "doc": {"_id": id, "status": "new"}}),
        );
    }
    result(
        &daemon.sock,
        json!({"op": "update", "coll": "orders", "filter": {"_id": ids[0]},
               "update": {"$set": {"status": "paid"}}}),
    );
    result(
        &daemon.sock,
        json!({"op": "delete", "coll": "orders", "filter": {"_id": ids[1]}}),
    );

    let events = all_events(&daemon.sock);
    assert_eq!(events.len(), SHARDS + 2, "events: {events:?}");
    for event in &events {
        assert_eq!(event["payload"]["coll"], json!("orders"), "{event}");
        assert!(
            event["type"].as_str().unwrap_or("").starts_with("orders."),
            "{event}"
        );
        assert!(!event["_id"].as_str().unwrap_or("").is_empty());
    }

    // Poll by `_id` cursor: strictly greater than the first event id.
    let first = events[0]["_id"].as_str().unwrap().to_string();
    let polled = result(
        &daemon.sock,
        json!({"op": "find", "coll": "_events", "filter": {"_id": {"$gt": first}},
               "sort": [["_id", 1]], "limit": 100}),
    );
    assert_eq!(
        polled.as_array().map(Vec::len).unwrap_or(0),
        events.len() - 1,
        "poll by _id must resume without a gap or duplicate"
    );

    // A long-poll `watch` on the sharded data collection is rewritten to its
    // automatic events and keeps `payload.coll`.
    let watched = result(
        &daemon.sock,
        json!({"op": "watch", "coll": "orders", "timeout_ms": 200, "limit": 100}),
    );
    let watched_events = watched["events"].as_array().cloned().unwrap_or_default();
    assert_eq!(watched_events.len(), events.len(), "{watched}");
    for event in &watched_events {
        assert_eq!(event["payload"]["coll"], json!("orders"), "{event}");
    }

    // The `/v1/watch` stream observes the same logical events.
    let stream = http(
        &daemon.sock,
        "POST",
        "/v1/watch",
        Some(&json!({"op": "watch", "coll": "orders", "timeout_ms": 300, "limit": 100})),
    );
    assert_eq!(stream.status, 200, "{}", stream.text());
    let streamed: Vec<Value> = String::from_utf8_lossy(&stream.body)
        .lines()
        .filter_map(|line| serde_json::from_str(line.trim()).ok())
        .filter(|value: &Value| value.get("_id").is_some())
        .collect();
    assert_eq!(streamed.len(), events.len(), "stream: {streamed:?}");
    for event in &streamed {
        assert_eq!(event["payload"]["coll"], json!("orders"), "{event}");
    }
}

// ---------------------------------------------------------------------------
// Webhook tests
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Receiver {
    address: std::net::SocketAddr,
    hits: Arc<AtomicUsize>,
    requests: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl Receiver {
    /// `fail_first` responses return HTTP 500, later requests return 200.
    fn start(fail_first: usize) -> Receiver {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let status = Arc::new(AtomicUsize::new(fail_first));
        let hits_task = hits.clone();
        let requests_task = requests.clone();
        let status_task = status.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut raw = Vec::new();
                let mut chunk = [0u8; 8192];
                while let Ok(read) = stream.read(&mut chunk) {
                    if read == 0 {
                        break;
                    }
                    raw.extend_from_slice(&chunk[..read]);
                    if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&raw[..end]).to_string();
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                line.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .and_then(|value| value.trim().parse::<usize>().ok())
                            })
                            .unwrap_or(0);
                        if raw.len() >= end + 4 + length {
                            break;
                        }
                    }
                }
                let remaining = status_task.load(Ordering::SeqCst);
                let code = if remaining > 0 {
                    status_task.store(remaining - 1, Ordering::SeqCst);
                    500
                } else {
                    200
                };
                hits_task.fetch_add(1, Ordering::SeqCst);
                requests_task.lock().unwrap().push(raw);
                let _ = stream.write_all(
                    format!("HTTP/1.1 {code} X\r\ncontent-length: 2\r\n\r\nok").as_bytes(),
                );
            }
        });
        Receiver {
            address,
            hits,
            requests,
        }
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<Vec<u8>> {
        self.requests.lock().unwrap().clone()
    }
}

fn header(raw: &[u8], name: &str) -> Option<String> {
    let end = raw.windows(4).position(|w| w == b"\r\n\r\n")?;
    String::from_utf8_lossy(&raw[..end])
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name)
                .then(|| value.trim().to_string())
        })
}

fn body(raw: &[u8]) -> Value {
    let end = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    serde_json::from_slice(&raw[end..]).unwrap_or(Value::Null)
}

fn seed_orders_with_values(data: &Path, values: &[i64]) {
    seed_sharded(data, "orders");
    let collection = ShardedCollection::open(data.join("default"), "orders").unwrap();
    for (index, value) in values.iter().enumerate() {
        collection
            .insert_one(json!({"_id": format!("pre-{index}"), "status": "paid", "total": value}))
            .unwrap();
    }
    collection.close();
}

#[test]
fn webhook_observes_sharded_writes_with_hmac_and_threshold_bootstrap() {
    let data = tempfile::tempdir().unwrap();
    seed_orders_with_values(data.path(), &[2, 3]);
    let receiver = Receiver::start(0);
    let daemon = start_daemon(data.path());

    // Threshold bootstrap must see the *logical* collection across shards:
    // pre-existing sum is 5. A new matching +1 crosses gte 6 exactly once.
    let rule = result(
        &daemon.sock,
        json!({
            "op": "create_webhook",
            "name": "paid-volume",
            "coll": "orders",
            "url": format!("http://{}/hook", receiver.address),
            "enabled": true,
            "ops": ["insert"],
            "filter": {"status": "paid"},
            "threshold": {"aggregate": "sum", "field": "total", "gte": 6},
            "once": true,
            "secret_env": "SHARDED_HOOK_SECRET",
            "max_attempts": 3,
            "timeout_ms": 5000
        }),
    );
    assert_eq!(rule["enabled"], json!(true), "{rule}");
    // Let the asynchronous evaluator take its one-time threshold snapshot
    // before the crossing write. Otherwise the snapshot can already include
    // that write and correctly skip its replay (same as the single-store
    // create/ bootstrap ordering).
    std::thread::sleep(Duration::from_millis(1500));

    result(
        &daemon.sock,
        json!({"op": "insert", "coll": "orders",
               "doc": {"_id": "post-1", "status": "paid", "total": 1}}),
    );
    wait_for("threshold webhook delivery", || receiver.hits() >= 1);
    let raw = receiver.requests().into_iter().next().unwrap();
    let event = body(&raw);
    assert_eq!(event["webhook"]["rule"], json!("paid-volume"), "{event}");
    assert_eq!(event["webhook"]["threshold_value"], json!(6.0), "{event}");
    assert_eq!(event["payload"]["after"]["_id"], json!("post-1"), "{event}");
    assert_eq!(
        header(&raw, "idempotency-key"),
        Some(event["_id"].as_str().unwrap().to_string())
    );
    let signature = header(&raw, "x-nonodb-signature").expect("HMAC signature");
    let body_start = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    let expected = format!(
        "sha256={}",
        hex(hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, SECRET.as_bytes()),
            &raw[body_start..]
        )
        .as_ref())
    );
    assert_eq!(signature, expected);

    // `once: true` stays fired: another crossing does not re-deliver.
    result(
        &daemon.sock,
        json!({"op": "insert", "coll": "orders",
               "doc": {"_id": "post-2", "status": "paid", "total": 10}}),
    );
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(receiver.hits(), 1, "once rule re-fired");

    let deliveries = result(&daemon.sock, json!({"op": "list_webhook_deliveries"}));
    let deliveries: Vec<Value> = deliveries["deliveries"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|row| row["rule"] == json!("paid-volume"))
        .collect();
    assert_eq!(deliveries.len(), 1, "{deliveries:?}");
    assert_eq!(
        deliveries[0]["status"],
        json!("delivered"),
        "{deliveries:?}"
    );
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[test]
fn webhook_retries_dead_letters_and_manual_retry_on_a_sharded_collection() {
    let data = tempfile::tempdir().unwrap();
    seed_sharded(data.path(), "orders");
    let receiver = Receiver::start(100);
    let daemon = start_daemon(data.path());

    result(
        &daemon.sock,
        json!({
            "op": "create_webhook",
            "name": "always-fails",
            "coll": "orders",
            "url": format!("http://{}/dead", receiver.address),
            "enabled": true,
            "ops": ["insert"],
            "max_attempts": 2,
            "timeout_ms": 5000
        }),
    );
    result(
        &daemon.sock,
        json!({"op": "insert", "coll": "orders", "doc": {"_id": "retry-1", "status": "new"}}),
    );

    // First attempt fails; exponential backoff makes the second attempt due
    // after ~2s. The second failure marks the delivery dead.
    wait_for("webhook retry attempts", || receiver.hits() >= 2);
    wait_for("dead-letter status", || {
        let deliveries = result(&daemon.sock, json!({"op": "list_webhook_deliveries"}));
        deliveries["deliveries"]
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["rule"] == json!("always-fails")))
            .is_some_and(|row| row["status"] == json!("dead"))
    });
    let deliveries = result(&daemon.sock, json!({"op": "list_webhook_deliveries"}));
    let delivery = deliveries["deliveries"]
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row["rule"] == json!("always-fails")))
        .unwrap()
        .clone();
    assert_eq!(delivery["attempts"], json!(2), "{deliveries}");
    assert!(delivery["last_error"]
        .as_str()
        .unwrap_or("")
        .contains("500"));

    // Manual retry resets the record to pending. The receiver still fails, so
    // the delivery returns to retry/dead state instead of silently succeeding.
    let id = delivery["_id"].as_str().unwrap().to_string();
    result(
        &daemon.sock,
        json!({"op": "retry_webhook_delivery", "id": id}),
    );
    wait_for("manual retry to be attempted again", || {
        receiver.hits() >= 3
    });
    assert!(
        receiver.hits() >= 3,
        "manual retry did not attempt delivery"
    );
}

#[test]
fn webhook_can_be_disabled_listed_and_deleted() {
    let data = tempfile::tempdir().unwrap();
    seed_sharded(data.path(), "orders");
    let receiver = Receiver::start(0);
    let daemon = start_daemon(data.path());

    result(
        &daemon.sock,
        json!({
            "op": "create_webhook", "name": "toggle", "coll": "orders",
            "url": format!("http://{}/x", receiver.address),
            "enabled": false
        }),
    );
    let listed = result(&daemon.sock, json!({"op": "list_webhooks"}));
    assert!(
        listed["webhooks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|rule| rule["name"] == json!("toggle")),
        "{listed}"
    );
    result(
        &daemon.sock,
        json!({"op": "delete_webhook", "name": "toggle"}),
    );
    let listed = result(&daemon.sock, json!({"op": "list_webhooks"}));
    assert!(
        !listed["webhooks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|rule| rule["name"] == json!("toggle")),
        "{listed}"
    );
}

#[test]
fn auto_grow_during_writes_does_not_lose_or_duplicate_events() {
    let data = tempfile::tempdir().unwrap();
    let daemon = start_daemon_grow(data.path());
    let created = result(
        &daemon.sock,
        json!({"op": "create_collection", "coll": "docs"}),
    );
    assert_eq!(created["sharded"], json!(true), "{created}");
    assert_eq!(created["shard_count"], json!(1), "{created}");
    result(
        &daemon.sock,
        json!({"op": "set_collection_events", "coll": "docs", "enabled": true}),
    );

    let mut written = 0usize;
    for index in 0..900u32 {
        let response = exec_retry_busy(
            &daemon.sock,
            json!({"op": "insert", "coll": "docs",
                   "doc": {"_id": format!("grow-{index:05}"), "n": index,
                           "payload": grow_payload(index, 2048)}}),
        );
        assert_eq!(response.status, 200, "insert {index}: {}", response.text());
        written += 1;
    }
    // The daemon must have grown the one-shard catalog during the writes.
    wait_for("automatic shard growth", || {
        let listed = result(&daemon.sock, json!({"op": "list_collections"}));
        listed["collection_info"]
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["name"] == json!("docs")))
            .and_then(|row| row["shard_count"].as_u64())
            .unwrap_or(0)
            >= 2
    });

    // Exactly one logical event per committed insert, no duplicates and no
    // losses across the grow.
    wait_for("all grow events to be drained", || {
        all_events(&daemon.sock)
            .iter()
            .filter(|event| event["payload"]["coll"] == json!("docs"))
            .count()
            >= written
    });
    let events: Vec<Value> = all_events(&daemon.sock)
        .into_iter()
        .filter(|event| event["payload"]["coll"] == json!("docs"))
        .collect();
    let ids: std::collections::BTreeSet<String> = events
        .iter()
        .filter_map(|event| event["_id"].as_str().map(str::to_string))
        .collect();
    assert_eq!(ids.len(), events.len(), "duplicate event ids after grow");
    let docs: std::collections::BTreeSet<String> = events
        .iter()
        .filter_map(|event| event["doc_id"].as_str().map(str::to_string))
        .collect();
    assert_eq!(docs.len(), written, "one event per document after grow");
    assert_eq!(
        events.len(),
        written,
        "lost or duplicated events after grow"
    );
}

#[test]
fn one_shard_write_batch_keeps_its_events_atomic_and_logical() {
    let data = tempfile::tempdir().unwrap();
    seed_sharded_with(data.path(), "batch", 1);
    let daemon = start_daemon(data.path());
    result(
        &daemon.sock,
        json!({"op": "set_collection_events", "coll": "batch", "enabled": true}),
    );
    let out = result(
        &daemon.sock,
        json!({"op": "write_batch", "ops": [
            {"op": "insert", "coll": "batch", "doc": {"_id": "w1", "n": 1}},
            {"op": "update", "coll": "batch", "filter": {"_id": "w1"}, "update": {"$set": {"n": 2}}},
            {"op": "insert", "coll": "batch", "doc": {"_id": "w2", "n": 3}}
        ]}),
    );
    assert!(out.get("results").is_some(), "{out}");
    let docs = result(
        &daemon.sock,
        json!({"op": "find", "coll": "batch", "filter": {}, "sort": [["_id", 1]]}),
    );
    assert_eq!(
        docs,
        json!([{"_id": "w1", "n": 2}, {"_id": "w2", "n": 3}]),
        "the batch must commit into the logical collection"
    );
    let events: Vec<Value> = all_events(&daemon.sock)
        .into_iter()
        .filter(|event| event["payload"]["coll"] == json!("batch"))
        .collect();
    assert_eq!(events.len(), 3, "one event per batch op: {events:?}");
    assert_eq!(
        events
            .iter()
            .map(|event| event["payload"]["op"].as_str().unwrap_or("").to_string())
            .collect::<Vec<_>>(),
        vec!["insert", "update", "insert"]
    );
}

#[test]
fn cross_shard_write_batch_is_refused_instead_of_silently_split() {
    let data = tempfile::tempdir().unwrap();
    seed_sharded(data.path(), "orders");
    let daemon = start_daemon(data.path());
    let response = exec(
        &daemon.sock,
        json!({"op": "write_batch", "ops": [
            {"op": "insert", "coll": "orders", "doc": {"_id": "x1", "n": 1}},
            {"op": "insert", "coll": "orders", "doc": {"_id": "x2", "n": 2}}
        ]}),
    );
    assert_eq!(response.status, 400, "{}", response.text());
    let error = response.json()["error"].clone();
    assert_eq!(error["code"], "unsupported_operation", "{error}");
    assert_eq!(
        error["details"]["reason"],
        json!("cross_shard_atomicity_not_wired"),
        "{error}"
    );
    // Nothing was committed by the refused batch.
    let docs = result(
        &daemon.sock,
        json!({"op": "find", "coll": "orders", "filter": {"_id": {"$in": ["x1", "x2"]}}}),
    );
    assert_eq!(docs, json!([]));
}
