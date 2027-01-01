//! HTTP-level coverage for the auth-before-database contract and for keeping
//! readiness/metrics/admin endpoints responsive while `default` is compacted
//! online.

#![cfg(unix)]

use std::io::{Read, Write};
use std::net::TcpStream;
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

fn parse_response(raw: &[u8], path: &str) -> HttpResponse {
    let split = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap_or_else(|| {
            panic!(
                "invalid HTTP response for {path}: {:?}",
                String::from_utf8_lossy(raw)
            )
        });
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

fn uds_request(
    sock: &Path,
    method: &str,
    path: &str,
    body: Option<&Value>,
    read_timeout: Duration,
) -> HttpResponse {
    let mut stream = UnixStream::connect(sock)
        .unwrap_or_else(|error| panic!("connect {}: {error}", sock.display()));
    stream.set_read_timeout(Some(read_timeout)).unwrap();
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
    stream
        .read_to_end(&mut raw)
        .unwrap_or_else(|error| panic!("read response for {path} failed: {error}"));
    parse_response(&raw, path)
}

fn tcp_request(
    addr: &str,
    method: &str,
    path: &str,
    body: Option<&Value>,
    token: Option<&str>,
) -> HttpResponse {
    let mut stream =
        TcpStream::connect(addr).unwrap_or_else(|error| panic!("connect {addr}: {error}"));
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let payload = body
        .map(|value| serde_json::to_vec(value).unwrap())
        .unwrap_or_default();
    let mut request =
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(token) = token {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if body.is_some() {
        request.push_str("Content-Type: application/json\r\n");
        request.push_str(&format!("Content-Length: {}\r\n", payload.len()));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).unwrap();
    stream.write_all(&payload).unwrap();
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .unwrap_or_else(|error| panic!("read response for {path}: {error}"));
    parse_response(&raw, path)
}

fn healthz_uds(sock: &Path) -> bool {
    if !sock.exists() {
        return false;
    }
    let Ok(mut stream) = UnixStream::connect(sock) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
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

fn start_daemon(data: &Path, sock: &Path, env: &[(&str, &str)]) -> Daemon {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nonodb-daemon"));
    command
        .env("NONODB_DATA", data)
        .env("NONODB_SOCK", sock)
        .env("RUST_LOG", "error")
        .env_remove("NONODB_TCP")
        .env_remove("NONODB_MONGO_ADDR")
        .env_remove("NONODB_AUTH_FILE")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    for (key, value) in env {
        command.env(key, value);
    }
    let child = command.spawn().expect("spawn nonodb-daemon");
    let mut daemon = Daemon {
        child,
        sock: sock.to_path_buf(),
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if healthz_uds(&daemon.sock) {
            return daemon;
        }
        if let Some(status) = daemon.child.try_wait().unwrap() {
            let mut stderr = String::new();
            if let Some(mut pipe) = daemon.child.stderr.take() {
                let _ = pipe.read_to_string(&mut stderr);
            }
            panic!("daemon exited early ({status}): {stderr}");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = daemon.child.kill();
    let _ = daemon.child.wait();
    let mut stderr = String::new();
    if let Some(mut pipe) = daemon.child.stderr.take() {
        let _ = pipe.read_to_string(&mut stderr);
    }
    panic!(
        "daemon did not become ready at {}: {stderr}",
        daemon.sock.display()
    );
}

fn seed_default(data: &Path) {
    let dir = data.join("default");
    std::fs::create_dir_all(&dir).unwrap();
    let store = nonodb_core::Store::open(&dir).unwrap();
    let coll = store
        .create_collection("docs", nonodb_core::vault::CollectionProfile::Standard)
        .unwrap();
    coll.insert_one(json!({"_id": "a", "v": 1})).unwrap();
    store.close();
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn wait_until(timeout: Duration, what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    loop {
        if check() {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn unauthenticated_requests_get_401_before_database_resolution_or_open() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    std::fs::create_dir_all(&data).unwrap();

    // A known database that the daemon discovers but does not open at startup
    // (stats rebuild and stream maintenance are disabled below).
    let secret_dir = data.join("secret");
    {
        let store = nonodb_core::Store::open(&secret_dir).unwrap();
        let coll = store
            .create_collection("docs", nonodb_core::vault::CollectionProfile::Standard)
            .unwrap();
        coll.insert_one(json!({"_id": "s1", "v": 1})).unwrap();
        store.close();
    }
    let secret_compact_lock = secret_dir.join(".compact.lock");
    let secret_lmdb_lock = secret_dir.join("lock.mdb");
    let _ = std::fs::remove_file(&secret_compact_lock);
    let _ = std::fs::remove_file(&secret_lmdb_lock);
    assert!(!secret_compact_lock.exists());
    assert!(!secret_lmdb_lock.exists());

    let auth_path = root.path().join("auth.json");
    let (kid, token, hash) = nonodb_auth::generate_token(Some("test")).unwrap();
    let mut auth_file = nonodb_auth::AuthFile::empty();
    auth_file.principals.insert(
        "admin".to_string(),
        nonodb_auth::PrincipalDef {
            scopes: vec!["*:*".to_string()],
        },
    );
    auth_file.tokens.push(nonodb_auth::TokenEntry {
        kid,
        sha256: hash,
        principal: "admin".to_string(),
        disabled: false,
    });
    nonodb_auth::save_atomic(&auth_path, &auth_file).unwrap();

    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let sock = root.path().join("nonodb.sock");
    let auth_path_str = auth_path.to_string_lossy().to_string();
    let _daemon = start_daemon(
        &data,
        &sock,
        &[
            ("NONODB_TCP", addr.as_str()),
            ("NONODB_AUTH_FILE", auth_path_str.as_str()),
            ("NONODB_REBUILD_SEARCH_STATS", "off"),
            ("NONODB_STREAM_PRUNE_INTERVAL", "0"),
            ("NONODB_TS_ONLINE_COMPACT_INTERVAL_SECS", "0"),
            ("NONODB_MAINTENANCE_INTERVAL_MS", "60000"),
        ],
    );
    wait_until(Duration::from_secs(10), "TCP listener", || {
        TcpStream::connect(&addr).is_ok()
    });

    let find = json!({"op": "find", "coll": "docs"});

    // Unknown database without credentials: 401, never 404 (no database oracle).
    let response = tcp_request(&addr, "POST", "/unknown/v1/exec", Some(&find), None);
    assert_eq!(
        response.status,
        401,
        "unauthenticated unknown database must be 401: {}",
        response.text()
    );
    assert_eq!(response.json()["error"]["code"], "unauthorized");

    // Invalid token must not select 404/401 based on database existence either.
    let response = tcp_request(
        &addr,
        "POST",
        "/unknown/v1/exec",
        Some(&find),
        Some("bogus-token"),
    );
    assert_eq!(
        response.status,
        401,
        "invalid token for unknown database must be 401: {}",
        response.text()
    );

    // A known but unopened database must not be opened by an unauthenticated
    // request (no runtime, no LMDB/lock files created).
    let response = tcp_request(&addr, "POST", "/secret/v1/exec", Some(&find), None);
    assert_eq!(
        response.status,
        401,
        "unauthenticated known database must be 401: {}",
        response.text()
    );
    assert!(
        !secret_compact_lock.exists() && !secret_lmdb_lock.exists(),
        "unauthenticated request opened the known database directory"
    );

    // Authenticated requests still distinguish 404 (unknown) from success.
    let response = tcp_request(&addr, "POST", "/unknown/v1/exec", Some(&find), Some(&token));
    assert_eq!(
        response.status,
        404,
        "authenticated unknown database must be 404: {}",
        response.text()
    );
    let response = tcp_request(&addr, "POST", "/secret/v1/exec", Some(&find), Some(&token));
    assert_eq!(
        response.status,
        200,
        "authenticated known database must work: {}",
        response.text()
    );
    assert_eq!(response.json()["result"].as_array().unwrap().len(), 1);
}

#[test]
fn ready_metrics_and_admin_endpoints_stay_responsive_during_online_compaction() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("default-data");
    seed_default(&data);
    let sock = root.path().join("nonodb.sock");
    let _daemon = start_daemon(
        &data,
        &sock,
        &[
            ("NONODB_TS_ONLINE_COMPACT_INTERVAL_SECS", "1"),
            ("NONODB_TEST_COMPACT_PAUSE_MS", "3000"),
            ("NONODB_MAINTENANCE_INTERVAL_MS", "60000"),
            ("NONODB_REBUILD_SEARCH_STATS", "off"),
            ("NONODB_STREAM_PRUNE_INTERVAL", "0"),
        ],
    );

    let marker = data.join("default").join(".timeseries-compact-requested");
    std::fs::write(&marker, b"{}").unwrap();

    let find = json!({"op": "find", "coll": "docs"});
    let mut saw_busy = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let started = Instant::now();
        let response = uds_request(
            &sock,
            "POST",
            "/v1/exec",
            Some(&find),
            Duration::from_secs(2),
        );
        if response.status == 503 {
            let body = response.json();
            if body["error"]["code"] == "database_compacting" {
                assert!(
                    started.elapsed() < Duration::from_millis(500),
                    "busy response waited {:?}",
                    started.elapsed()
                );
                saw_busy = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(40));
    }
    assert!(
        saw_busy,
        "never observed default database compaction in progress"
    );

    // Probes that need no default runtime must answer promptly while the copy
    // is paused inside the compaction worker.
    for (method, path, body) in [
        ("GET", "/healthz", None),
        ("GET", "/readyz", None),
        ("GET", "/metrics", None),
        ("GET", "/metrics/prometheus", None),
        ("GET", "/v1/auth", None),
        ("GET", "/v1/backups", None),
        ("GET", "/v1/server", None),
        ("GET", "/v1/network", None),
    ] {
        let started = Instant::now();
        let response = uds_request(&sock, method, path, body, Duration::from_secs(1));
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(700),
            "{path} took {elapsed:?} during compaction"
        );
        match path {
            "/healthz"
            | "/readyz"
            | "/metrics"
            | "/metrics/prometheus"
            | "/v1/backups"
            | "/v1/server"
            | "/v1/network" => assert_eq!(
                response.status,
                200,
                "{path} failed during compaction: {}",
                response.text()
            ),
            "/v1/auth" => assert_eq!(
                response.status,
                400,
                "/v1/auth without auth file must answer auth_disabled promptly: {}",
                response.text()
            ),
            _ => unreachable!(),
        }
        if path == "/readyz" {
            let body = response.json();
            assert_eq!(
                body["compacting"], true,
                "/readyz must report default compaction: {body}"
            );
        }
    }

    // A regular database request fails fast with the typed 503 instead of
    // waiting for the whole compaction/reopen.
    let started = Instant::now();
    let response = uds_request(
        &sock,
        "POST",
        "/v1/exec",
        Some(&find),
        Duration::from_secs(1),
    );
    assert_eq!(response.status, 503, "{}", response.text());
    assert_eq!(response.json()["error"]["code"], "database_compacting");
    assert!(
        started.elapsed() < Duration::from_millis(700),
        "busy exec waited {:?}",
        started.elapsed()
    );

    // Replication admin routes must map a compacting database to 503 like the
    // rest of the HTTP API, not to a generic 400.
    let started = Instant::now();
    let response = uds_request(
        &sock,
        "GET",
        "/v1/replication/status",
        None,
        Duration::from_secs(1),
    );
    assert_eq!(
        response.status,
        503,
        "/v1/replication/status during compaction: {}",
        response.text()
    );
    assert_eq!(response.json()["error"]["code"], "database_compacting");
    assert!(
        started.elapsed() < Duration::from_millis(700),
        "busy replication status waited {:?}",
        started.elapsed()
    );

    // Once the paused copy/reopen finishes, the marker is gone and default
    // serves requests again with data intact.
    wait_until(
        Duration::from_secs(15),
        "online compaction of default to finish",
        || !marker.is_file(),
    );
    wait_until(Duration::from_secs(5), "default to serve requests", || {
        let response = uds_request(
            &sock,
            "POST",
            "/v1/exec",
            Some(&find),
            Duration::from_secs(2),
        );
        response.status == 200
            && response.json()["result"]
                .as_array()
                .is_some_and(|r| r.len() == 1)
    });
}

#[test]
fn active_watch_request_defers_online_compaction_and_idle_default_compacts() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("watch-data");
    seed_default(&data);
    let sock = root.path().join("nonodb.sock");
    let _daemon = start_daemon(
        &data,
        &sock,
        &[
            ("NONODB_TS_ONLINE_COMPACT_INTERVAL_SECS", "1"),
            ("NONODB_MAINTENANCE_INTERVAL_MS", "60000"),
            ("NONODB_REBUILD_SEARCH_STATS", "off"),
            ("NONODB_STREAM_PRUNE_INTERVAL", "0"),
        ],
    );

    let marker = data.join("default").join(".timeseries-compact-requested");

    let watch_sock = sock.clone();
    let (headers_tx, headers_rx) = std::sync::mpsc::channel();
    let watch = std::thread::spawn(move || {
        let mut stream = UnixStream::connect(&watch_sock).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        let payload = serde_json::to_vec(&json!({
            "op": "watch",
            "coll": "docs",
            "timeout_ms": 3500,
        }))
        .unwrap();
        let request = format!(
            "POST /v1/watch HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            payload.len()
        );
        stream.write_all(request.as_bytes()).unwrap();
        stream.write_all(&payload).unwrap();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            head.push(byte[0]);
        }
        let head_text = String::from_utf8_lossy(&head).to_string();
        assert!(
            head_text.starts_with("HTTP/1.1 200"),
            "watch request rejected: {head_text}"
        );
        headers_tx.send(()).unwrap();
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest);
    });

    headers_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    // The stream task now holds an AppState guard (active_requests > 0).
    std::thread::sleep(Duration::from_millis(200));
    std::fs::write(&marker, b"{}").unwrap();
    std::thread::sleep(Duration::from_millis(1600));
    assert!(
        marker.is_file(),
        "online compaction must defer while the watch stream holds the runtime"
    );

    watch.join().unwrap();
    // The stream ended; its guard drops and the next idle tick compacts default.
    wait_until(
        Duration::from_secs(15),
        "default to compact after the watch stream ends",
        || !marker.is_file(),
    );
    wait_until(
        Duration::from_secs(5),
        "default to serve after reopen",
        || {
            let response = uds_request(
                &sock,
                "POST",
                "/v1/exec",
                Some(&json!({"op": "find", "coll": "docs"})),
                Duration::from_secs(2),
            );
            response.status == 200
                && response.json()["result"]
                    .as_array()
                    .is_some_and(|r| r.len() == 1)
        },
    );
}

#[test]
fn compact_collection_http_reencodes_sharded_staging_buckets() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let database = data.join("default");
    std::fs::create_dir_all(&database).unwrap();
    let options = nonodb_core::shard::ShardOptions {
        shards: 2,
        map_size: 64 * 1024 * 1024,
        ..Default::default()
    };
    let events =
        nonodb_core::shard::ShardedCollection::create(&database, "events", options).unwrap();
    let docs: Vec<Value> = (0..320)
        .map(|index| json!({"_id": format!("ev-{index:04}"), "v": index}))
        .collect();
    events.insert_many(&docs).unwrap();
    let before = events.stats().unwrap();
    assert!(
        before.open_bytes > 0,
        "insert_many did not stage: {before:?}"
    );
    events.close();
    let catalog = nonodb_core::shard::read_catalog(&database.join("events")).unwrap();
    let store = nonodb_core::Store::open(&database).unwrap();
    store.register_sharded("events", &catalog).unwrap();
    store.close();

    let sock = root.path().join("nonodb.sock");
    let daemon = start_daemon(
        &data,
        &sock,
        &[
            ("NONODB_COLUMNAR_MAINTENANCE_INTERVAL_SECS", "3600"),
            ("NONODB_MAINTENANCE_INTERVAL_MS", "60000"),
            ("NONODB_REBUILD_SEARCH_STATS", "off"),
            ("NONODB_STREAM_PRUNE_INTERVAL", "0"),
        ],
    );
    let response = uds_request(
        &sock,
        "POST",
        "/v1/exec",
        Some(&json!({"op": "compact_collection", "coll": "events"})),
        Duration::from_secs(60),
    );
    assert_eq!(
        response.status,
        200,
        "compact_collection failed: {}",
        response.text()
    );
    let body = response.json();
    assert_eq!(body["ok"], json!(true), "{}", response.text());
    assert_eq!(body["result"]["coll"], json!("events"));
    assert_eq!(body["result"]["rows"], json!(320));
    assert_eq!(body["result"]["sharded"], json!(true));
    drop(daemon);

    let reopened = nonodb_core::shard::ShardedCollection::open(&database, "events").unwrap();
    let after = reopened.stats().unwrap();
    assert_eq!(after.rows, 320);
    assert_eq!(after.open_bytes, 0, "shards were not finalized: {after:?}");
    assert_eq!(
        reopened.find_by_key("ev-0123").unwrap().unwrap()["v"],
        json!(123)
    );
    reopened.close();
}

#[test]
fn compact_collection_http_requires_admin_scope() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let database = data.join("default");
    std::fs::create_dir_all(&database).unwrap();
    {
        let events = nonodb_core::shard::ShardedCollection::create(
            &database,
            "events",
            nonodb_core::shard::ShardOptions {
                shards: 2,
                map_size: 32 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        events.insert_one(json!({"_id": "a", "v": 1})).unwrap();
        drop(events);
        let catalog = nonodb_core::shard::read_catalog(&database.join("events")).unwrap();
        let store = nonodb_core::Store::open(&database).unwrap();
        store.register_sharded("events", &catalog).unwrap();
        store.close();
    }

    let auth_path = root.path().join("auth.json");
    let (writer_kid, writer_token, writer_hash) =
        nonodb_auth::generate_token(Some("writer")).unwrap();
    let (admin_kid, admin_token, admin_hash) = nonodb_auth::generate_token(Some("admin")).unwrap();
    let mut auth_file = nonodb_auth::AuthFile::empty();
    auth_file.principals.insert(
        "writer".to_string(),
        nonodb_auth::PrincipalDef {
            scopes: vec!["write:events".to_string()],
        },
    );
    auth_file.principals.insert(
        "admin".to_string(),
        nonodb_auth::PrincipalDef {
            scopes: vec!["*:*".to_string()],
        },
    );
    for (kid, principal, hash) in [
        (writer_kid, "writer", writer_hash),
        (admin_kid, "admin", admin_hash),
    ] {
        auth_file.tokens.push(nonodb_auth::TokenEntry {
            kid,
            sha256: hash,
            principal: principal.to_string(),
            disabled: false,
        });
    }
    nonodb_auth::save_atomic(&auth_path, &auth_file).unwrap();

    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let sock = root.path().join("nonodb.sock");
    let auth_path_str = auth_path.to_string_lossy().to_string();
    let _daemon = start_daemon(
        &data,
        &sock,
        &[
            ("NONODB_TCP", addr.as_str()),
            ("NONODB_AUTH_FILE", auth_path_str.as_str()),
            ("NONODB_REBUILD_SEARCH_STATS", "off"),
            ("NONODB_STREAM_PRUNE_INTERVAL", "0"),
            ("NONODB_COLUMNAR_MAINTENANCE_INTERVAL_SECS", "3600"),
            ("NONODB_MAINTENANCE_INTERVAL_MS", "60000"),
        ],
    );
    wait_until(Duration::from_secs(10), "TCP listener", || {
        TcpStream::connect(&addr).is_ok()
    });

    let compact = json!({"op": "compact_collection", "coll": "events"});
    let denied = tcp_request(
        &addr,
        "POST",
        "/default/v1/exec",
        Some(&compact),
        Some(&writer_token),
    );
    assert_eq!(
        denied.status,
        403,
        "writer must not compact without admin scope: {}",
        denied.text()
    );
    assert_eq!(denied.json()["error"]["code"], "forbidden");

    let allowed = tcp_request(
        &addr,
        "POST",
        "/default/v1/exec",
        Some(&compact),
        Some(&admin_token),
    );
    assert_eq!(
        allowed.status,
        200,
        "admin compact failed: {}",
        allowed.text()
    );
    assert_eq!(allowed.json()["result"]["rows"], json!(1));
}
