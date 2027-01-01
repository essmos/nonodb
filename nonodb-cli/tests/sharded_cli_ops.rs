//! T29 operational CLI surfaces on a real database-scoped 10-shard fixture.

use std::io::{Read, Write};
use std::path::Path;
#[cfg(unix)]
use std::path::PathBuf;
use std::process::{Command, Output};

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, Store};
use serde_json::{json, Value};

const SHARDS: usize = 10;

fn cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nonodb-cli"))
        .args(args)
        .output()
        .unwrap()
}

fn sha256(path: &Path) -> String {
    nonodb_core::verify::sha256_file(path).unwrap()
}

/// Builds `ROOT/default` with a normal collection plus a 10-shard collection
/// owned by that database, which is the shape produced by the daemon.
fn database_scoped_fixture(root: &Path, docs: usize) -> usize {
    let database_root = root.join("default");
    let store = Store::open(&database_root).unwrap();
    let audit = store
        .create_collection("audit", CollectionProfile::Standard)
        .unwrap();
    for index in 0..7 {
        audit
            .insert_one(json!({"event": format!("audit-{index}")}))
            .unwrap();
    }
    drop(store);

    let sharded = ShardedCollection::create(
        &database_root,
        "docs",
        ShardOptions {
            shards: SHARDS,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    for index in 0..docs {
        sharded
            .insert_one(json!({"_id": format!("doc-{index:04}"), "v": index}))
            .unwrap();
    }
    let counts = sharded.count_by_shard(&json!({})).unwrap();
    drop(sharded);
    counts.iter().sum()
}

fn copy_tree(source: &Path, target: &Path) {
    std::fs::create_dir_all(target).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let to = target.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).unwrap();
        }
    }
}

#[test]
fn backup_all_captures_catalog_and_every_shard_then_verify_backup_checks_them() {
    let root = tempfile::tempdir().unwrap();
    let image = tempfile::tempdir().unwrap();
    let bad = tempfile::tempdir().unwrap();
    let cli_bin = env!("CARGO_BIN_EXE_nonodb-cli");
    let sharded_docs = database_scoped_fixture(root.path(), 40);

    let backup = cli(&[
        "backup-all",
        root.path().to_str().unwrap(),
        image.path().to_str().unwrap(),
    ]);
    assert!(
        backup.status.success(),
        "backup-all failed: {}",
        String::from_utf8_lossy(&backup.stderr)
    );

    let database_root = image.path().join("default");
    let catalog_path = database_root.join("docs/catalog.json");
    assert!(catalog_path.is_file(), "backup-all omitted catalog.json");
    assert!(database_root.join("docs/CATALOG.lock").is_file());
    for shard in 0..SHARDS {
        assert!(
            database_root
                .join(format!("docs/shard-{shard:04}/data.mdb"))
                .is_file(),
            "backup-all omitted shard-{shard:04}"
        );
    }

    let instance: Value =
        serde_json::from_slice(&std::fs::read(image.path().join("manifest.json")).unwrap())
            .unwrap();
    assert_eq!(instance["kind"], "nonodb-instance-backup");
    let database = &instance["databases"][0];
    assert_eq!(database["name"], "default");
    assert_eq!(database["kind"], "database");
    let nested = &database["sharded"][0];
    assert_eq!(nested["name"], "docs");
    assert_eq!(nested["documents"], sharded_docs);
    assert_eq!(nested["catalog"]["shard_count"], SHARDS);
    let shards = nested["shards"].as_array().unwrap();
    assert_eq!(shards.len(), SHARDS);
    for shard in shards {
        let relative = shard["path"].as_str().unwrap();
        let copied = database_root.join(relative).join("data.mdb");
        assert_eq!(
            shard["sha256"].as_str().unwrap(),
            sha256(&copied),
            "manifest hash does not match {}",
            copied.display()
        );
    }

    let verify = cli(&["verify-backup", image.path().to_str().unwrap(), "--json"]);
    assert!(
        verify.status.success(),
        "verify-backup failed: {}",
        String::from_utf8_lossy(&verify.stderr)
    );
    let verified: Value = serde_json::from_slice(&verify.stdout).unwrap();
    assert_eq!(verified["kind"], "nonodb-instance-backup");
    assert_eq!(verified["databases_verified"], 1);
    assert_eq!(verified["shards"], SHARDS);
    assert_eq!(verified["documents"], sharded_docs + 7);

    // The same instance image restores every nested shard, not only data.mdb.
    let restored = tempfile::tempdir().unwrap();
    let restore = cli(&[
        "restore-all",
        image.path().to_str().unwrap(),
        restored.path().to_str().unwrap(),
        "--force",
        "--verify",
    ]);
    assert!(
        restore.status.success(),
        "restore-all failed: {}",
        String::from_utf8_lossy(&restore.stderr)
    );
    let reopened = ShardedCollection::open(restored.path().join("default"), "docs").unwrap();
    assert_eq!(reopened.count(&json!({})).unwrap(), sharded_docs);
    drop(reopened);

    // A corrupted shard must be refused with a typed error naming it, before
    // the command reports success.
    let corrupt = bad.path().join("corrupt");
    copy_tree(image.path(), &corrupt);
    let corrupt_shard = corrupt.join("default/docs/shard-0007/data.mdb");
    let mut bytes = std::fs::read(&corrupt_shard).unwrap();
    bytes[0] ^= 0xff;
    std::fs::write(&corrupt_shard, bytes).unwrap();
    let refused = Command::new(cli_bin)
        .arg("verify-backup")
        .arg(&corrupt)
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("hash_mismatch"), "{stderr}");
    assert!(stderr.contains("shard=docs/shard-0007"), "{stderr}");

    // A missing shard is also typed and names the shard.
    let missing = bad.path().join("missing");
    copy_tree(image.path(), &missing);
    std::fs::remove_dir_all(missing.join("default/docs/shard-0003")).unwrap();
    let refused = Command::new(cli_bin)
        .arg("verify-backup")
        .arg(&missing)
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("missing_artifact"), "{stderr}");
    assert!(stderr.contains("shard=docs/shard-0003"), "{stderr}");
}

#[test]
fn verify_backup_accepts_a_whole_root_image_with_ten_shards() {
    let root = tempfile::tempdir().unwrap();
    let image = tempfile::tempdir().unwrap();
    let sharded_docs = database_scoped_fixture(root.path(), 25);

    let backup = cli(&[
        "backup",
        root.path().to_str().unwrap(),
        image.path().to_str().unwrap(),
    ]);
    assert!(
        backup.status.success(),
        "backup failed: {}",
        String::from_utf8_lossy(&backup.stderr)
    );

    let verify = cli(&["verify-backup", image.path().to_str().unwrap(), "--json"]);
    assert!(
        verify.status.success(),
        "whole-root verify-backup failed: {}",
        String::from_utf8_lossy(&verify.stderr)
    );
    let verified: Value = serde_json::from_slice(&verify.stdout).unwrap();
    assert_eq!(verified["kind"], "nonodb-root-backup");
    assert_eq!(verified["entries_verified"], 1);
    assert_eq!(verified["shards"], SHARDS);
    assert_eq!(verified["documents"], sharded_docs + 7);

    // The same whole-root manifest refuses a corrupted or missing nested shard
    // with a typed error naming the shard.
    let bad = tempfile::tempdir().unwrap();
    let corrupt = bad.path().join("corrupt");
    copy_tree(image.path(), &corrupt);
    let corrupt_shard = corrupt.join("default/docs/shard-0006/data.mdb");
    let mut bytes = std::fs::read(&corrupt_shard).unwrap();
    bytes[0] ^= 0xff;
    std::fs::write(&corrupt_shard, bytes).unwrap();
    let refused = cli(&["verify-backup", corrupt.to_str().unwrap()]);
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("hash_mismatch"), "{stderr}");
    assert!(stderr.contains("shard=docs/shard-0006"), "{stderr}");

    let missing = bad.path().join("missing");
    copy_tree(image.path(), &missing);
    std::fs::remove_dir_all(missing.join("default/docs/shard-0002")).unwrap();
    let refused = cli(&["verify-backup", missing.to_str().unwrap()]);
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("missing_artifact"), "{stderr}");
    assert!(stderr.contains("shard=docs/shard-0002"), "{stderr}");
}

#[test]
fn compact_compacts_every_shard_and_refuses_a_missing_shard() {
    let root = tempfile::tempdir().unwrap();
    let docs = database_scoped_fixture(root.path(), 60);
    let collection_root = root.path().join("default/docs");
    let before = nonodb_core::shard::read_catalog(&collection_root).unwrap();

    let database_compact = cli(&[
        "compact",
        root.path().join("default").to_str().unwrap(),
        "--force",
    ]);
    assert!(
        database_compact.status.success(),
        "compact database failed: {}",
        String::from_utf8_lossy(&database_compact.stderr)
    );
    let stdout = String::from_utf8_lossy(&database_compact.stdout);
    assert!(
        stdout.contains("sharded compact:") && stdout.contains("10 shards"),
        "{stdout}"
    );

    // The collection directory itself is also a valid target.
    let collection_compact = cli(&["compact", collection_root.to_str().unwrap(), "--force"]);
    assert!(
        collection_compact.status.success(),
        "compact collection failed: {}",
        String::from_utf8_lossy(&collection_compact.stderr)
    );
    let reopened = ShardedCollection::open(root.path().join("default"), "docs").unwrap();
    assert_eq!(reopened.count(&json!({})).unwrap(), docs);
    assert_eq!(reopened.catalog_version(), before.version);
    drop(reopened);

    let bad = tempfile::tempdir().unwrap();
    let copy = bad.path().join("missing");
    copy_tree(root.path(), &copy);
    std::fs::remove_dir_all(copy.join("default/docs/shard-0004")).unwrap();
    let refused = cli(&[
        "compact",
        copy.join("default/docs").to_str().unwrap(),
        "--force",
    ]);
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("missing_shard"), "{stderr}");
}

#[test]
fn export_is_one_id_ordered_stream_in_json_ndjson_and_csv() {
    let root = tempfile::tempdir().unwrap();
    let docs = database_scoped_fixture(root.path(), 250);
    let database = root.path().join("default");
    let out = tempfile::tempdir().unwrap();

    let json_path = out.path().join("docs.json");
    let json = cli(&[
        "export",
        database.to_str().unwrap(),
        "docs",
        "--format",
        "json",
        "--out",
        json_path.to_str().unwrap(),
    ]);
    assert!(
        json.status.success(),
        "export json failed: {}",
        String::from_utf8_lossy(&json.stderr)
    );
    let rows: Value = serde_json::from_slice(&std::fs::read(&json_path).unwrap()).unwrap();
    let ids: Vec<String> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(ids.len(), docs);
    let mut sorted = ids.clone();
    sorted.sort();
    assert_eq!(ids, sorted, "JSON export must be in _id order");
    assert_eq!(
        ids.iter().collect::<std::collections::BTreeSet<_>>().len(),
        ids.len(),
        "JSON export must not duplicate documents"
    );

    let ndjson_path = out.path().join("docs.ndjson");
    let ndjson = cli(&[
        "export",
        database.to_str().unwrap(),
        "docs",
        "--format",
        "ndjson",
        "--limit",
        "120",
        "--out",
        ndjson_path.to_str().unwrap(),
    ]);
    assert!(
        ndjson.status.success(),
        "export ndjson failed: {}",
        String::from_utf8_lossy(&ndjson.stderr)
    );
    let lines = std::fs::read_to_string(&ndjson_path).unwrap();
    let ndjson_ids: Vec<String> = lines
        .lines()
        .map(|line| {
            serde_json::from_str::<Value>(line).unwrap()["_id"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(ndjson_ids.len(), 120);
    let mut ndjson_sorted = ndjson_ids.clone();
    ndjson_sorted.sort();
    assert_eq!(
        ndjson_ids, ndjson_sorted,
        "NDJSON export must be in _id order"
    );

    let csv_path = out.path().join("docs.csv");
    let csv = cli(&[
        "export",
        database.to_str().unwrap(),
        "docs",
        "--format",
        "csv",
        "--out",
        csv_path.to_str().unwrap(),
    ]);
    assert!(
        csv.status.success(),
        "export csv failed: {}",
        String::from_utf8_lossy(&csv.stderr)
    );
    let text = std::fs::read_to_string(&csv_path).unwrap();
    let mut csv_lines = text.lines();
    let header = csv_lines.next().unwrap();
    assert!(header.starts_with("\"_id\""), "{header}");
    let csv_ids: Vec<String> = csv_lines
        .map(|line| {
            line.split(',')
                .next()
                .unwrap()
                .trim_matches('"')
                .to_string()
        })
        .collect();
    assert_eq!(csv_ids.len(), docs);
    let mut csv_sorted = csv_ids.clone();
    csv_sorted.sort();
    assert_eq!(csv_ids, csv_sorted, "CSV export must be in _id order");
}

#[test]
fn restore_repair_validates_and_clears_stale_catalog_state() {
    let source = tempfile::tempdir().unwrap();
    let image = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let sharded_docs = database_scoped_fixture(source.path(), 40);

    let backup = cli(&[
        "backup",
        source.path().to_str().unwrap(),
        image.path().to_str().unwrap(),
    ]);
    assert!(
        backup.status.success(),
        "backup failed: {}",
        String::from_utf8_lossy(&backup.stderr)
    );
    let restore = cli(&[
        "restore",
        image.path().to_str().unwrap(),
        target.path().to_str().unwrap(),
        "--force",
        "--verify",
        "--repair",
    ]);
    assert!(
        restore.status.success(),
        "restore --repair failed: {}",
        String::from_utf8_lossy(&restore.stderr)
    );
    let reopened = ShardedCollection::open(target.path().join("default"), "docs").unwrap();
    assert_eq!(reopened.count(&json!({})).unwrap(), sharded_docs);
    drop(reopened);

    // An extra shard is a typed layout refusal, never a silent success. This
    // runs before any repair publishes a new catalog version, because a version
    // bump would make the next restore replace the whole entry from the image.
    let collection_root = target.path().join("default/docs");
    std::fs::create_dir_all(collection_root.join("shard-9999")).unwrap();
    std::fs::write(collection_root.join("shard-9999/data.mdb"), b"orphan").unwrap();
    let refused = cli(&[
        "restore",
        image.path().to_str().unwrap(),
        target.path().to_str().unwrap(),
        "--force",
        "--repair",
    ]);
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("extra_shard"), "{stderr}");
    std::fs::remove_dir_all(collection_root.join("shard-9999")).unwrap();

    // A stale catalog temp file is cleared by --repair even when no artifact
    // changed (the restore itself would otherwise skip the entry).
    std::fs::write(collection_root.join("catalog.json.tmp"), b"stale").unwrap();
    let repaired = cli(&[
        "restore",
        image.path().to_str().unwrap(),
        target.path().to_str().unwrap(),
        "--force",
        "--repair",
    ]);
    assert!(
        repaired.status.success(),
        "second restore --repair failed: {}",
        String::from_utf8_lossy(&repaired.stderr)
    );
    assert!(
        !collection_root.join("catalog.json.tmp").exists(),
        "--repair must remove a stale catalog temp file"
    );
}

#[test]
fn inspect_walks_a_mixed_root_without_a_daemon() {
    let root = tempfile::tempdir().unwrap();
    let sharded_docs = database_scoped_fixture(root.path(), 40);
    let lookup = ShardedCollection::create(
        root.path(),
        "lookup",
        ShardOptions {
            shards: SHARDS,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    for index in 0..30 {
        lookup
            .insert_one(json!({"_id": format!("lookup-{index:04}")}))
            .unwrap();
    }
    drop(lookup);

    let output = cli(&["inspect", root.path().to_str().unwrap()]);
    assert!(
        output.status.success(),
        "inspect failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.contains("audit: 7 docs"), "{text}");
    assert!(
        text.contains(&format!("docs: {sharded_docs} docs (sharded columnar")),
        "{text}"
    );
    assert!(text.contains("lookup: 30 docs (sharded columnar"), "{text}");
    assert!(
        text.contains(&format!(
            "total: {} docs across 2 entries",
            sharded_docs + 7 + 30
        )),
        "{text}"
    );
}

#[cfg(unix)]
struct Daemon(std::process::Child);
#[cfg(unix)]
impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(unix)]
fn daemon_binary() -> Option<PathBuf> {
    let exe = std::env::current_exe().unwrap();
    let mut search = exe.parent();
    while let Some(dir) = search {
        let candidate = dir.join("nonodb-daemon");
        if candidate.is_file() {
            return Some(candidate);
        }
        search = dir.parent();
    }
    None
}

#[cfg(unix)]
fn http_call(socket: &Path, method: &str, path: &str, body: Option<&Value>) -> (String, Value) {
    use std::os::unix::net::UnixStream;
    let mut stream = UnixStream::connect(socket).unwrap();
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
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let status = String::from_utf8_lossy(&raw[..split])
        .lines()
        .next()
        .unwrap()
        .to_string();
    let value = serde_json::from_slice(&raw[split + 4..]).unwrap();
    (status, value)
}

#[cfg(unix)]
#[test]
fn map_totals_exec_errors_and_capabilities_match_the_api() {
    let Some(daemon_bin) = daemon_binary() else {
        eprintln!("skipping: nonodb-daemon is not built");
        return;
    };
    let root = tempfile::tempdir().unwrap();
    let run = tempfile::tempdir().unwrap();
    let socket = run.path().join("nonodb.sock");
    database_scoped_fixture(root.path(), 40);
    // The fixture was created offline; register the catalog the way an online
    // sharded create does so the daemon reports it in `map_info`.
    let catalog = nonodb_core::shard::read_catalog(&root.path().join("default/docs")).unwrap();
    let store = Store::open(root.path().join("default")).unwrap();
    store.register_sharded("docs", &catalog).unwrap();
    drop(store);

    let child = Command::new(&daemon_bin)
        .env("NONODB_DATA", root.path())
        .env("NONODB_SOCK", &socket)
        .env("RUST_LOG", "error")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let daemon = Daemon(child);

    let cli_bin = env!("CARGO_BIN_EXE_nonodb-cli");
    let mut ready = false;
    for _ in 0..200 {
        if socket.exists()
            && Command::new(cli_bin)
                .arg("--socket")
                .arg(&socket)
                .arg("ping")
                .output()
                .is_ok_and(|result| result.status.success())
        {
            ready = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(ready, "daemon did not become ready at {}", socket.display());

    let map = Command::new(cli_bin)
        .arg("--socket")
        .arg(&socket)
        .arg("--db")
        .arg("default")
        .arg("map")
        .output()
        .unwrap();
    assert!(
        map.status.success(),
        "map failed: {}",
        String::from_utf8_lossy(&map.stderr)
    );
    let report: Value = serde_json::from_slice(&map.stdout).unwrap();
    let shards = report["collections"][0]["shards"].as_array().unwrap();
    assert_eq!(shards.len(), SHARDS, "map must report one entry per shard");
    let shard_map: u64 = shards
        .iter()
        .map(|shard| shard["map_size"].as_u64().unwrap())
        .sum();
    let shard_used: u64 = shards
        .iter()
        .map(|shard| shard["used_bytes"].as_u64().unwrap())
        .sum();
    assert_eq!(
        report["totals"]["map_size"].as_u64().unwrap(),
        report["map_size"].as_u64().unwrap() + shard_map,
        "totals.map_size must be the exact sum of root + every shard"
    );
    assert_eq!(
        report["totals"]["used_bytes"].as_u64().unwrap(),
        report["used_bytes"].as_u64().unwrap() + shard_used,
        "totals.used_bytes must be the exact sum of root + every shard"
    );
    assert_eq!(report["totals"]["environments"], SHARDS + 1);

    // `resize` must grow all ten shards, and a following `map` must show the
    // new size on 10 of 10. The target must exceed the *live* map of the root
    // environment as well as every shard: the per-shard value reported above is
    // the shard's configured size (32 MiB here) and can be far below the root
    // map's actual 1 GiB, so deriving the target from it alone made `resize`
    // ask LMDB to shrink the root and be refused.
    let page = report["page_size"].as_u64().unwrap();
    let live_max = std::iter::once(report["map_size"].as_u64().unwrap())
        .chain(
            shards
                .iter()
                .map(|shard| shard["map_size"].as_u64().unwrap()),
        )
        .max()
        .unwrap();
    let grown = live_max + 16 * 1024 * 1024;
    let target = grown.div_ceil(page) * page;
    assert!(target > live_max, "resize target must be a genuine grow");
    let resize = Command::new(cli_bin)
        .arg("--socket")
        .arg(&socket)
        .arg("--db")
        .arg("default")
        .arg("resize")
        .arg(target.to_string())
        .output()
        .unwrap();
    assert!(
        resize.status.success(),
        "resize failed: {}",
        String::from_utf8_lossy(&resize.stderr)
    );
    let resized: Value = serde_json::from_slice(&resize.stdout).unwrap();
    let resized_shards = resized["shards"][0]["shards"].as_array().unwrap();
    assert_eq!(resized_shards.len(), SHARDS);
    assert!(resized_shards
        .iter()
        .all(|shard| shard["map_size"].as_u64().unwrap() >= target));
    let map = Command::new(cli_bin)
        .arg("--socket")
        .arg(&socket)
        .arg("--db")
        .arg("default")
        .arg("map")
        .output()
        .unwrap();
    assert!(map.status.success());
    let after: Value = serde_json::from_slice(&map.stdout).unwrap();
    let after_shards = after["collections"][0]["shards"].as_array().unwrap();
    assert_eq!(after_shards.len(), SHARDS);
    assert!(after_shards
        .iter()
        .all(|shard| shard["map_size"].as_u64().unwrap() >= target));

    // Growing is the only online resize: asking for less than the live map must
    // be refused by the product (typed `invalid_query`), not silently clamped.
    let shrink = Command::new(cli_bin)
        .arg("--socket")
        .arg(&socket)
        .arg("--db")
        .arg("default")
        .arg("resize")
        .arg((target / 2).to_string())
        .output()
        .unwrap();
    assert!(
        !shrink.status.success(),
        "shrinking the map must be refused"
    );
    assert!(
        String::from_utf8_lossy(&shrink.stderr).contains("can only grow"),
        "shrink refusal must keep the grow-only message: {}",
        String::from_utf8_lossy(&shrink.stderr)
    );

    // Unsupported sharded operations must return the API's typed body through
    // `exec`, with the same code/message/details and a non-zero exit.
    let payload = json!({
        "op": "prune_stream",
        "coll": "docs",
    });
    let (api_status, api_body) = http_call(&socket, "POST", "/default/v1/exec", Some(&payload));
    assert!(!api_status.contains(" 200 "), "{api_status}: {api_body}");
    assert_eq!(api_body["error"]["code"], "unsupported_operation");
    let exec = Command::new(cli_bin)
        .arg("--socket")
        .arg(&socket)
        .arg("--db")
        .arg("default")
        .arg("exec")
        .arg(payload.to_string())
        .output()
        .unwrap();
    assert!(
        !exec.status.success(),
        "exec must fail for an unsupported op"
    );
    let exec_body: Value = serde_json::from_slice(&exec.stdout).unwrap();
    assert_eq!(exec_body, api_body, "exec must pass the API error through");

    // CLI capabilities and /v1/capabilities must agree on every sharded
    // verdict.
    let caps = Command::new(cli_bin)
        .arg("--socket")
        .arg(&socket)
        .arg("capabilities")
        .output()
        .unwrap();
    assert!(
        caps.status.success(),
        "capabilities failed: {}",
        String::from_utf8_lossy(&caps.stderr)
    );
    let cli_caps: Value = serde_json::from_slice(&caps.stdout).unwrap();
    let (_, api_caps) = http_call(&socket, "GET", "/v1/capabilities", None);
    assert_eq!(cli_caps, api_caps);
    let ops = api_caps["features"]["sharding"]["operations"]
        .as_object()
        .expect("sharding operations table");
    let unsupported = ops
        .iter()
        .filter(|(_, verdict)| verdict["supported"] == json!(false))
        .count();
    assert_eq!(unsupported, 1, "only prune_stream remains unsupported");
    assert_eq!(ops["prune_stream"]["supported"], json!(false));
    assert_eq!(
        cli_caps["features"]["sharding"]["operations"],
        api_caps["features"]["sharding"]["operations"]
    );
    drop(daemon);
}

/// T24: `shard-restore` puts back exactly one shard from its own backup,
/// verifies its document count and key-range checksum, and leaves the other
/// shard files byte-identical.
#[test]
fn shard_restore_replaces_only_the_named_shard_and_verifies_it() {
    let root = tempfile::tempdir().unwrap();
    let database = root.path().join("default");
    std::fs::create_dir_all(&database).unwrap();
    let sharded = ShardedCollection::create(
        &database,
        "docs",
        ShardOptions {
            shards: 3,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let mut ids: Vec<Option<String>> = vec![None; 3];
    let mut index = 0usize;
    while ids.iter().any(Option::is_none) {
        let id = format!("t24-{index:04}");
        let shard = sharded.route_shard(&id);
        ids[shard].get_or_insert(id);
        index += 1;
    }
    let ids: Vec<String> = ids.into_iter().map(Option::unwrap).collect();
    for (shard, id) in ids.iter().enumerate() {
        sharded
            .insert_one(json!({"_id": id, "shard": shard}))
            .unwrap();
    }
    let backup = root.path().join("backup-shard-1");
    std::fs::create_dir_all(&backup).unwrap();
    sharded.copy_shard_to(1, backup.join("data.mdb")).unwrap();
    let backup_sha = sha256(&backup.join("data.mdb"));
    let others: Vec<String> = [0usize, 2]
        .iter()
        .map(|shard| sha256(&database.join(format!("docs/shard-{shard:04}/data.mdb"))))
        .collect();
    sharded.close();

    std::fs::remove_dir_all(database.join("docs/shard-0001")).unwrap();
    let output = cli(&[
        "shard-restore",
        database.to_str().unwrap(),
        "docs",
        "1",
        backup.to_str().unwrap(),
        "--json",
    ]);
    assert!(
        output.status.success(),
        "shard-restore failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["shard"], json!(1));
    assert_eq!(report["documents"], json!(1));
    assert_eq!(report["sha256"], json!(backup_sha));
    assert_eq!(report["state_after"], json!("active"));
    assert_eq!(report["other_shards_changed"], json!(false));
    assert_eq!(report["key_range_checksum"].as_str().unwrap().len(), 64);

    for (shard, expected) in [0usize, 2].iter().zip(others.iter()) {
        assert_eq!(
            &sha256(&database.join(format!("docs/shard-{shard:04}/data.mdb"))),
            expected,
            "shard {shard} was rewritten"
        );
    }
    let reopened = ShardedCollection::open(&database, "docs").unwrap();
    assert_eq!(reopened.count(&json!({})).unwrap(), 3);
    assert_eq!(reopened.health().state.as_str(), "ok");
    reopened.close();

    let missing = cli(&[
        "shard-restore",
        database.to_str().unwrap(),
        "docs",
        "1",
        root.path().join("nope").to_str().unwrap(),
    ]);
    assert!(!missing.status.success());
    assert!(
        String::from_utf8_lossy(&missing.stderr).contains("missing_shard_backup"),
        "{}",
        String::from_utf8_lossy(&missing.stderr)
    );
}

#[test]
fn compact_skips_non_columnar_sharded_collections_and_continues() {
    let root = tempfile::tempdir().unwrap();
    let database = root.path().join("default");
    std::fs::create_dir_all(&database).unwrap();
    {
        let store = Store::open(&database).unwrap();
        let audit = store
            .create_collection("audit", CollectionProfile::Standard)
            .unwrap();
        audit.insert_one(json!({"event": "mixed"})).unwrap();
        store.close();
    }
    let docs = ShardedCollection::create(
        &database,
        "docs",
        ShardOptions {
            shards: 2,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    for index in 0..20 {
        docs.insert_one(json!({"_id": format!("doc-{index:04}"), "v": index}))
            .unwrap();
    }
    drop(docs);

    let readings = ShardedCollection::create(
        &database,
        "readings",
        ShardOptions {
            shards: 2,
            map_size: 32 * 1024 * 1024,
            timeseries: Some(nonodb_core::timeseries::Settings {
                time_field: "ts".into(),
                meta_field: Some("device".into()),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .unwrap();
    readings
        .insert_one(json!({
            "ts": {"$date": "2026-01-01T00:00:00Z"},
            "device": "dev-1",
            "v": 1
        }))
        .unwrap();
    drop(readings);

    let policy: nonodb_core::field_vault::Policy = serde_json::from_value(json!({
        "version": 1,
        "tenant_field": "tenant",
        "fields": {
            "tenant": {"encrypted": false, "type": "string"}
        }
    }))
    .unwrap();
    let sealed = ShardedCollection::create(
        &database,
        "sealed",
        ShardOptions {
            shards: 2,
            map_size: 32 * 1024 * 1024,
            encryption: Some(policy),
            ..Default::default()
        },
    )
    .unwrap();
    drop(sealed);

    let output = cli(&["compact", root.path().to_str().unwrap(), "--force"]);
    assert!(
        output.status.success(),
        "mixed compact failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("sharded compact:") && stdout.contains("docs"),
        "{stdout}"
    );
    assert!(
        stdout.contains("readings skipped (time-series collection"),
        "{stdout}"
    );
    assert!(
        stdout.contains("sealed skipped (field-vault collection"),
        "{stdout}"
    );
    let reopened = ShardedCollection::open(&database, "docs").unwrap();
    assert_eq!(reopened.count(&json!({})).unwrap(), 20);
    drop(reopened);
    let reopened_ts = ShardedCollection::open(&database, "readings").unwrap();
    assert_eq!(reopened_ts.count(&json!({})).unwrap(), 1);
    drop(reopened_ts);
}

#[test]
fn seg_commands_fan_out_over_sharded_collection_shards() {
    let root = tempfile::tempdir().unwrap();
    let docs = database_scoped_fixture(root.path(), 60);
    let database = root.path().join("default");
    let verify = cli(&["seg", "verify", database.to_str().unwrap(), "docs"]);
    assert!(
        verify.status.success(),
        "seg verify failed: {}",
        String::from_utf8_lossy(&verify.stderr)
    );
    assert!(
        String::from_utf8_lossy(&verify.stdout).contains("across 10 shards"),
        "{}",
        String::from_utf8_lossy(&verify.stdout)
    );
    let gc = cli(&["seg", "gc", database.to_str().unwrap(), "docs"]);
    assert!(
        gc.status.success(),
        "seg gc failed: {}",
        String::from_utf8_lossy(&gc.stderr)
    );
    assert!(
        String::from_utf8_lossy(&gc.stdout).contains("across 10 shards"),
        "{}",
        String::from_utf8_lossy(&gc.stdout)
    );
    let compact = cli(&["seg", "compact", database.to_str().unwrap(), "docs"]);
    assert!(
        compact.status.success(),
        "seg compact failed: {}",
        String::from_utf8_lossy(&compact.stderr)
    );
    assert!(
        String::from_utf8_lossy(&compact.stdout).contains("across 10 shards"),
        "{}",
        String::from_utf8_lossy(&compact.stdout)
    );
    let reopened = ShardedCollection::open(&database, "docs").unwrap();
    assert_eq!(reopened.count(&json!({})).unwrap(), docs);
}
