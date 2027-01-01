//! T31: sharded readiness, per-shard metrics and alert inputs over the real
//! daemon socket.  The fixture is seeded before the daemon starts so the test
//! measures the running process, not an in-process helper.

#![cfg(unix)]

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::Store;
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

fn shard_options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 32 * 1024 * 1024,
        ..Default::default()
    }
}

/// Seeds one document per shard and returns the ids in shard order.
fn seed_sharded(data: &Path, shards: usize) -> Vec<String> {
    let root = data.join("default");
    std::fs::create_dir_all(&root).unwrap();
    let collection = ShardedCollection::create(&root, "docs", shard_options(shards)).unwrap();
    let mut ids: Vec<Option<String>> = vec![None; shards];
    for index in 0..100_000 {
        let id = format!("t31-observability-{index:05}");
        let shard = collection.route_shard(&id);
        if ids[shard].is_none() {
            ids[shard] = Some(id);
            if ids.iter().all(Option::is_some) {
                break;
            }
        }
    }
    let ids: Vec<String> = ids.into_iter().map(Option::unwrap).collect();
    for (shard, id) in ids.iter().enumerate() {
        collection
            .insert_one(json!({"_id": id, "shard": shard}))
            .unwrap();
    }
    let catalog = collection.catalog().clone();
    collection.close();
    let store = Store::open(&root).unwrap();
    store.register_sharded("docs", &catalog).unwrap();
    store.close();
    ids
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

fn exec(sock: &Path, request: Value) -> HttpResponse {
    http(sock, "POST", "/v1/exec", Some(&request))
}

#[test]
fn readiness_names_a_missing_shard_and_other_shards_stay_readable() {
    let data = tempfile::tempdir().unwrap();
    let ids = seed_sharded(data.path(), 10);
    let daemon = start_daemon(data.path(), &[]);

    let healthy = http(&daemon.sock, "GET", "/readyz", None);
    assert_eq!(healthy.status, 200, "{}", healthy.text());
    assert_eq!(healthy.json()["checks"]["sharded"], true);

    // Warm the daemon handle cache before the fault, as it is in production.
    let first = exec(
        &daemon.sock,
        json!({"op": "find", "coll": "docs", "filter": {"_id": ids[0]}}),
    );
    assert_eq!(first.status, 200, "{}", first.text());

    std::fs::remove_file(data.path().join("default/docs/shard-0001/data.mdb")).unwrap();
    let started = Instant::now();
    let broken = http(&daemon.sock, "GET", "/readyz", None);
    let elapsed = started.elapsed();
    assert_eq!(broken.status, 503, "{}", broken.text());
    assert!(
        elapsed < Duration::from_secs(1),
        "readiness took {elapsed:?}"
    );
    let body = broken.json();
    assert_eq!(body["checks"]["sharded"], false);
    let failing = body["sharded"]["failing_shards"].as_array().unwrap();
    assert!(
        failing.iter().any(|row| {
            row["collection"] == "docs" && row["shard"] == 1 && row["name"] == "default/docs#1"
        }),
        "failing shard not named: {body}"
    );

    // A shard that is missing cannot be probed for writes, so the write
    // readiness endpoint must not report a false 200 either.
    let write = http(&daemon.sock, "GET", "/readyz/write", None);
    assert_eq!(write.status, 503, "{}", write.text());
    let write_body = write.json();
    assert_eq!(write_body["sharded_writable"], false, "{write_body}");
    assert!(
        write_body["failing_shards"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["collection"] == "docs" && row["shard"] == 1),
        "missing shard not named by /readyz/write: {write_body}"
    );

    // The cached healthy shards still answer reads; the failed shard is not
    // silently used to answer a query routed elsewhere.
    let other = exec(
        &daemon.sock,
        json!({"op": "find", "coll": "docs", "filter": {"_id": ids[0]}}),
    );
    assert_eq!(other.status, 200, "{}", other.text());
    assert_eq!(result(&other).as_array().unwrap().len(), 1);
}

#[test]
fn write_readiness_names_an_unwritable_shard_and_healthy_is_200() {
    let data = tempfile::tempdir().unwrap();
    seed_sharded(data.path(), 10);
    let daemon = start_daemon(data.path(), &[("NONODB_SHARD_PROBE_FAIL_WRITE", "docs:9")]);

    let broken = http(&daemon.sock, "GET", "/readyz/write", None);
    assert_eq!(broken.status, 503, "{}", broken.text());
    let body = broken.json();
    assert_eq!(body["sharded_writable"], false);
    assert!(
        body["failing_shards"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["collection"] == "docs" && row["shard"] == 9),
        "unwritable shard not named: {body}"
    );

    drop(daemon);
    let data = tempfile::tempdir().unwrap();
    seed_sharded(data.path(), 10);
    let daemon = start_daemon(data.path(), &[]);
    let healthy = http(&daemon.sock, "GET", "/readyz/write", None);
    assert_eq!(healthy.status, 200, "{}", healthy.text());
    assert_eq!(healthy.json()["sharded_writable"], true);
}

#[test]
fn metrics_cardinality_is_bounded_at_64_open_shards() {
    let data = tempfile::tempdir().unwrap();
    seed_sharded(data.path(), 64);
    let daemon = start_daemon(data.path(), &[]);
    // Warm the cache once so the measured scrape includes storage series.
    assert_eq!(http(&daemon.sock, "GET", "/readyz", None).status, 200);

    let started = Instant::now();
    let metrics = http(&daemon.sock, "GET", "/metrics/prometheus", None);
    let elapsed = started.elapsed();
    assert_eq!(metrics.status, 200, "{}", metrics.text());
    let text = metrics.text();
    assert_eq!(text.matches("nonodb_shard_rows{").count(), 64);
    assert_eq!(text.matches("nonodb_shard_ready{").count(), 64);
    assert_eq!(text.matches("nonodb_shard_routing_epoch{").count(), 64);
    eprintln!(
        "T31 64-shard scrape: payload={} bytes, latency={:?}",
        metrics.body.len(),
        elapsed
    );
    assert!(elapsed < Duration::from_secs(5), "scrape took {elapsed:?}");
}

#[test]
fn metrics_export_shard_labels_routing_epoch_skew_and_staleness() {
    let data = tempfile::tempdir().unwrap();
    let ids = seed_sharded(data.path(), 10);
    let daemon = start_daemon(data.path(), &[]);

    // Populate the daemon cache before the out-of-band catalog publish.
    let warmed = exec(
        &daemon.sock,
        json!({"op": "explain", "coll": "docs", "filter": {"_id": ids[0]}}),
    );
    assert_eq!(warmed.status, 200, "{}", warmed.text());
    let after_warm = http(&daemon.sock, "GET", "/readyz", None);
    assert_eq!(after_warm.status, 200, "{}", after_warm.text());

    let metrics = http(&daemon.sock, "GET", "/metrics/prometheus", None);
    assert_eq!(metrics.status, 200, "{}", metrics.text());
    let text = metrics.text();
    for expected in [
        "nonodb_shard_rows{database=\"default\",collection=\"docs\",shard=\"0\"} 1",
        "nonodb_shard_routing_epoch{database=\"default\",collection=\"docs\",shard=\"0\"} 1",
        "nonodb_shard_ready{database=\"default\",collection=\"docs\",shard=\"0\"} 1",
        "nonodb_shard_row_skew_ratio{database=\"default\",collection=\"docs\"} 1",
        "nonodb_collection_routing_epoch{database=\"default\",collection=\"docs\"} 1",
    ] {
        assert!(text.contains(expected), "missing `{expected}` in:\n{text}");
    }

    // A catalog publish that bypasses the request path leaves the cached
    // routing map one epoch behind.  One scrape must report it before any read
    // refreshes the handle.
    let path = data.path().join("default/docs/catalog.json");
    let mut catalog: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    catalog["version"] = json!(catalog["version"].as_u64().unwrap() + 1);
    catalog["routing_epoch"] = json!(catalog["routing_epoch"].as_u64().unwrap() + 1);
    std::fs::write(&path, serde_json::to_vec_pretty(&catalog).unwrap()).unwrap();

    let stale = http(&daemon.sock, "GET", "/metrics/prometheus", None);
    assert_eq!(stale.status, 200, "{}", stale.text());
    let text = stale.text();
    assert!(
        text.contains("nonodb_shard_stale{database=\"default\",collection=\"docs\",shard=\"0\"} 1"),
        "stale shard not reported:\n{text}"
    );
    assert!(
        text.contains(
            "nonodb_collection_routing_epoch{database=\"default\",collection=\"docs\"} 2"
        ),
        "authoritative epoch not reported:\n{text}"
    );
}

// ---- T24: single-shard failure and recovery over the real socket ----------

fn shard_file(data: &Path, shard: usize) -> PathBuf {
    data.join(format!("default/docs/shard-{shard:04}/data.mdb"))
}

fn file_fingerprint(path: &Path) -> (std::time::SystemTime, u64, String) {
    use sha2::{Digest, Sha256};
    let meta = std::fs::metadata(path).unwrap();
    let mut hasher = Sha256::new();
    hasher.update(std::fs::read(path).unwrap());
    (
        meta.modified().unwrap(),
        meta.len(),
        format!("{:x}", hasher.finalize()),
    )
}

#[test]
fn t24_destroyed_shard_is_reported_failed_and_routed_reads_fail_typed() {
    let data = tempfile::tempdir().unwrap();
    let ids = seed_sharded(data.path(), 3);
    let daemon = start_daemon(data.path(), &[]);

    // Warm the handle cache before the fault, exactly as in production.
    let healthy_before = exec(
        &daemon.sock,
        json!({"op": "find", "coll": "docs", "filter": {"_id": ids[0]}}),
    );
    assert_eq!(healthy_before.status, 200, "{}", healthy_before.text());

    std::fs::remove_dir_all(data.path().join("default/docs/shard-0001")).unwrap();

    // The API names the destroyed shard and keeps the others readable.
    let broken = http(&daemon.sock, "GET", "/readyz", None);
    assert_eq!(broken.status, 503, "{}", broken.text());
    let body = broken.json();
    assert!(
        body["sharded"]["failing_shards"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["collection"] == "docs" && row["shard"] == 1),
        "destroyed shard not named: {body}"
    );

    for shard in [0usize, 2usize] {
        let response = exec(
            &daemon.sock,
            json!({"op": "find", "coll": "docs", "filter": {"_id": ids[shard]}}),
        );
        assert_eq!(response.status, 200, "{}", response.text());
        assert_eq!(
            result(&response).as_array().unwrap().len(),
            1,
            "healthy shard {shard} stopped serving"
        );
    }

    // A read that needs shard 1 fails closed with a typed error naming it.
    let failed = exec(
        &daemon.sock,
        json!({"op": "find", "coll": "docs", "filter": {"_id": ids[1]}}),
    );
    assert_eq!(failed.status, 503, "{}", failed.text());
    let error = failed.json()["error"].clone();
    assert_eq!(error["code"], "unavailable_shard", "{error}");
    assert_eq!(error["details"]["shard"], json!(1), "{error}");
    assert!(
        error["message"].as_str().unwrap().contains("shard 1"),
        "{error}"
    );

    // `list_collections` carries the degraded health instead of claiming ok.
    let listed = exec(&daemon.sock, json!({"op": "list_collections"}));
    assert_eq!(listed.status, 200, "{}", listed.text());
    let info = result(&listed)["collection_info"].clone();
    let docs = info
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["name"] == "docs")
        .expect("docs entry");
    assert_eq!(docs["health"]["state"], "degraded", "{docs}");
    assert_eq!(docs["health"]["shards_missing"], json!(1), "{docs}");
}

#[test]
fn t24_restore_one_shard_end_to_end_leaves_the_others_byte_identical() {
    use nonodb_core::shard::restore_shard_from;

    let data = tempfile::tempdir().unwrap();
    let ids = seed_sharded(data.path(), 3);
    let mut daemon = start_daemon(data.path(), &[]);
    let warm = exec(
        &daemon.sock,
        json!({"op": "find", "coll": "docs", "filter": {"_id": ids[0]}}),
    );
    assert_eq!(warm.status, 200, "{}", warm.text());

    // Take shard 1's own backup before the fault.
    let backup = data.path().join("shard-0001-backup");
    std::fs::create_dir_all(&backup).unwrap();
    {
        let root = data.path().join("default");
        let collection = ShardedCollection::open_shared(&root, "docs").unwrap();
        collection
            .copy_shard_to(1, backup.join("data.mdb"))
            .unwrap();
        collection.close();
    }

    let others = [
        file_fingerprint(&shard_file(data.path(), 0)),
        file_fingerprint(&shard_file(data.path(), 2)),
    ];
    std::fs::remove_dir_all(data.path().join("default/docs/shard-0001")).unwrap();
    let failed = exec(
        &daemon.sock,
        json!({"op": "find", "coll": "docs", "filter": {"_id": ids[1]}}),
    );
    assert_eq!(failed.status, 503, "{}", failed.text());
    assert_eq!(failed.json()["error"]["code"], "unavailable_shard");

    // Restore is offline: stop the daemon (it holds the shard handles), put
    // only shard 1 back, then restart and verify through the API.
    daemon.child.kill().unwrap();
    daemon.child.wait().unwrap();
    let report = restore_shard_from(data.path().join("default"), "docs", 1, &backup).unwrap();
    assert_eq!(report.shard, 1);
    assert_eq!(report.documents, 1);
    assert_eq!(report.state_after, "active");
    for (shard, before) in [(0usize, &others[0]), (2usize, &others[1])] {
        assert_eq!(
            &file_fingerprint(&shard_file(data.path(), shard)),
            before,
            "shard {shard} was rewritten by a single-shard restore"
        );
    }

    let daemon = start_daemon(data.path(), &[]);
    let ready = http(&daemon.sock, "GET", "/readyz", None);
    assert_eq!(ready.status, 200, "{}", ready.text());
    for id in &ids {
        let response = exec(
            &daemon.sock,
            json!({"op": "find", "coll": "docs", "filter": {"_id": id}}),
        );
        assert_eq!(response.status, 200, "{}", response.text());
        assert_eq!(result(&response).as_array().unwrap().len(), 1);
    }
    let count = exec(
        &daemon.sock,
        json!({"op": "count", "coll": "docs", "filter": {}}),
    );
    assert_eq!(count.status, 200, "{}", count.text());
    assert_eq!(result(&count)["count"], json!(3));
}

#[test]
fn columnar_raw_stats_are_exposed_in_get_columnar_database_stats_and_metrics() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path().join("default");
    std::fs::create_dir_all(&root).unwrap();
    {
        let store = Store::open(&root).unwrap();
        let coll = store
            .create_columnar_collection("rootcol", &nonodb_core::columnar::Settings::default())
            .unwrap();
        coll.insert_one(json!({"_id": "big", "payload": "x".repeat(40 * 1024)}))
            .unwrap();
        coll.insert_one(json!({"_id": "small", "v": 1})).unwrap();
        store.close();
    }
    {
        let sharded = ShardedCollection::create(&root, "docs", shard_options(1)).unwrap();
        sharded
            .insert_one(json!({"_id": "big", "payload": "y".repeat(40 * 1024)}))
            .unwrap();
        let catalog = sharded.catalog().clone();
        sharded.close();
        let store = Store::open(&root).unwrap();
        store.register_sharded("docs", &catalog).unwrap();
        store.close();
    }
    let daemon = start_daemon(data.path(), &[]);
    let root_columnar = result(&exec(
        &daemon.sock,
        json!({"op": "get_collection_columnar", "coll": "rootcol"}),
    ));
    assert_eq!(
        root_columnar["columnar"]["raw_row_threshold_bytes"],
        json!(nonodb_core::columnar::DEFAULT_RAW_ROW_THRESHOLD_BYTES)
    );
    assert_eq!(root_columnar["stats"]["raw_rows"], json!(1));
    let root_raw = root_columnar["stats"]["raw_bytes"].as_u64().unwrap();
    assert!(root_raw > 40_000, "{root_columnar}");

    let sharded_columnar = result(&exec(
        &daemon.sock,
        json!({"op": "get_collection_columnar", "coll": "docs"}),
    ));
    assert_eq!(
        sharded_columnar["columnar"]["raw_row_threshold_bytes"],
        json!(nonodb_core::columnar::DEFAULT_RAW_ROW_THRESHOLD_BYTES)
    );
    assert_eq!(sharded_columnar["stats"]["raw_rows"], json!(1));
    let sharded_raw = sharded_columnar["stats"]["raw_bytes"].as_u64().unwrap();
    assert!(sharded_raw > 40_000, "{sharded_columnar}");

    let stats = result(&exec(&daemon.sock, json!({"op": "database_stats"})));
    let collections = stats["collections"].as_array().unwrap();
    let root_entry = collections
        .iter()
        .find(|entry| entry["collection"] == "rootcol")
        .expect("rootcol entry");
    assert_eq!(root_entry["raw_rows"], json!(1));
    assert_eq!(root_entry["raw_bytes"], json!(root_raw));
    let sharded_entry = collections
        .iter()
        .find(|entry| entry["collection"] == "docs")
        .expect("docs entry");
    assert_eq!(sharded_entry["raw_rows"], json!(1));
    assert_eq!(sharded_entry["raw_bytes"], json!(sharded_raw));

    let metrics = http(&daemon.sock, "GET", "/metrics", None);
    assert_eq!(metrics.status, 200, "{}", metrics.text());
    let payload = metrics.json();
    let columnar = payload["columnar_collections"].as_array().unwrap();
    let root_metrics = columnar
        .iter()
        .find(|entry| entry["collection"] == "rootcol")
        .expect("rootcol metrics");
    assert_eq!(root_metrics["raw_rows"], json!(1));
    assert_eq!(root_metrics["raw_bytes"], json!(root_raw));
    let sharded_metrics = columnar
        .iter()
        .find(|entry| entry["collection"] == "docs")
        .expect("docs metrics");
    assert_eq!(sharded_metrics["raw_rows"], json!(1));
    assert_eq!(sharded_metrics["raw_bytes"], json!(sharded_raw));

    let prometheus = http(&daemon.sock, "GET", "/metrics/prometheus", None);
    assert_eq!(prometheus.status, 200, "{}", prometheus.text());
    let text = prometheus.text();
    assert!(
        text.contains("nonodb_columnar_raw_rows{collection=\"rootcol\"} 1"),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "nonodb_columnar_raw_bytes{{collection=\"rootcol\"}} {root_raw}"
        )),
        "{text}"
    );
}
