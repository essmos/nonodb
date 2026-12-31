use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn daemon_bin() -> &'static str {
    env!("CARGO_BIN_EXE_nonodb-daemon")
}

fn wait_with_timeout(
    child: &mut std::process::Child,
    timeout: Duration,
) -> Option<std::process::ExitStatus> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return Some(status);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    None
}

fn seed_database(dir: &Path) {
    let store = nonodb_core::Store::open(dir).unwrap();
    let collection = store
        .create_collection("docs", nonodb_core::vault::CollectionProfile::Standard)
        .unwrap();
    collection
        .insert_one(serde_json::json!({"_id": "a", "v": 1}))
        .unwrap();
    store.close();
}

#[test]
fn worker_mode_compacts_once_and_exits_without_running_daemon_loop() {
    let dir = tempfile::tempdir().unwrap();
    seed_database(dir.path());
    let parent_pid = std::process::id().to_string();
    let mut child = Command::new(daemon_bin())
        .env("NONODB_COMPACT_WORKER_DIR", dir.path())
        .env("NONODB_COMPACT_WORKER_TOKEN", "test-token")
        .env("NONODB_COMPACT_WORKER_PARENT_PID", parent_pid)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let status = wait_with_timeout(&mut child, Duration::from_secs(30))
        .expect("compaction worker must exit after one pass");
    let output = child.wait_with_output().unwrap();
    assert!(
        status.success(),
        "worker failed: {status:?} stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(dir.path().join("data.mdb").is_file());
    let store = nonodb_core::Store::open(dir.path()).unwrap();
    assert_eq!(
        store
            .collection("docs")
            .unwrap()
            .count(&serde_json::json!({}))
            .unwrap(),
        1
    );
    store.close();
}

#[test]
fn worker_mode_with_invalid_directory_exits_with_code_2() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("does-not-exist");
    let output = Command::new(daemon_bin())
        .env("NONODB_COMPACT_WORKER_DIR", &missing)
        .env("NONODB_COMPACT_WORKER_TOKEN", "test-token")
        .env(
            "NONODB_COMPACT_WORKER_PARENT_PID",
            std::process::id().to_string(),
        )
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("compaction worker"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn worker_mode_reports_lock_contention_with_dedicated_exit_code() {
    let dir = tempfile::tempdir().unwrap();
    seed_database(dir.path());
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(dir.path().join(".compact.lock"))
        .unwrap();
    fs2::FileExt::lock_exclusive(&lock).unwrap();
    let output = Command::new(daemon_bin())
        .env("NONODB_COMPACT_WORKER_DIR", dir.path())
        .env("NONODB_COMPACT_WORKER_TOKEN", "test-token")
        .env(
            "NONODB_COMPACT_WORKER_PARENT_PID",
            std::process::id().to_string(),
        )
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(3),
        "stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(dir.path().join("data.mdb").is_file());
    fs2::FileExt::unlock(&lock).unwrap();
    drop(lock);
}

#[test]
fn empty_worker_dir_env_does_not_take_over_startup() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let sock = dir.path().join("nonodb.sock");
    let mut child = Command::new(daemon_bin())
        .env("NONODB_COMPACT_WORKER_DIR", "")
        .env("NONODB_DATA", &data)
        .env("NONODB_SOCK", &sock)
        .env_remove("NONODB_TCP")
        .env_remove("NONODB_MONGO_ADDR")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Empty env must not trigger the worker's immediate exit 2. The normal
    // daemon either is still starting/serving or exited for an unrelated
    // startup reason, never with the worker error path.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut exited = None;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            exited = Some(status);
            break;
        }
        if sock.exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    match exited {
        Some(status) => {
            let output = child.wait_with_output().unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_ne!(status.code(), Some(2), "worker path taken: {stderr}");
            assert!(!stderr.contains("compaction worker"), "{stderr}");
        }
        None => {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
