//! T16a — the daemon must refuse to start on an unproven volume, before it
//! touches the data root, with a typed cause and exit code 78.
//!
//! The host view is fixtured (`NONODB_VOLUME_MOUNTINFO`, `NONODB_VOLUME_SYSROOT`,
//! `NONODB_VOLUME_SWAPS`), so these tests run on a developer machine without a
//! LUKS volume. The real encrypted-host drill is documented as NOT_RUN in
//! `docs/volume-lifecycle.md`; nothing here claims it ran.

#![cfg(unix)]

use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

struct Guard {
    root: tempfile::TempDir,
    data: PathBuf,
    sysroot: PathBuf,
}

impl Guard {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        let sysroot = root.path().join("sys");
        let dm7 = sysroot.join("devices/virtual/block/dm-7");
        std::fs::create_dir_all(dm7.join("dm")).unwrap();
        std::fs::write(dm7.join("dm/uuid"), "CRYPT-LUKS2-abc-123\n").unwrap();
        std::fs::write(dm7.join("dm/name"), "nonodb-crypt\n").unwrap();
        std::fs::create_dir_all(sysroot.join("dev/block")).unwrap();
        std::os::unix::fs::symlink(&dm7, sysroot.join("dev/block/253:7")).unwrap();
        Self {
            root,
            data,
            sysroot,
        }
    }

    fn data(&self) -> &Path {
        &self.data
    }

    fn staging(&self) -> PathBuf {
        self.data.join(".backup-staging")
    }

    /// `mount_point` is the data root; `encrypted` selects dm-crypt or a plain disk.
    fn write_mountinfo(&self, encrypted: bool, mount_point: &Path) {
        let (major_minor, source) = if encrypted {
            ("253:7", "/dev/mapper/nonodb-crypt")
        } else {
            ("8:1", "/dev/sda1")
        };
        let text = format!(
            "1 0 0:54 / / rw - zfs data/subvol-0 rw\n\
             2 1 {major_minor} / {} rw - ext4 {source} rw\n\
             3 1 {major_minor} / {} rw - ext4 {source} rw\n",
            mount_point.display(),
            self.staging().display()
        );
        std::fs::write(self.root.path().join("mountinfo"), text).unwrap();
    }

    fn write_swaps(&self) {
        std::fs::write(
            self.root.path().join("swaps"),
            "Filename Type Size Used Priority\n/dev/zram0 partition 1048572 0 100\n",
        )
        .unwrap();
    }

    fn write_attestation(&self, name: &str, unlock: &str, overall: &str) -> PathBuf {
        let path = self.root.path().join(name);
        let body = json!({
            "schema": "nonodb.volume-attestation/1",
            "generated_at_unix": now_unix(),
            "data_root": self.data.display().to_string(),
            "overall": overall,
            "unlock": {"state": unlock},
            "targets": {
                "data_root": {"verdict": overall},
                "backup_staging": {"verdict": "PASS"},
                "swap": {"verdict": "PASS"},
                "docker_volume": {"verdict": "SKIP"},
            },
        });
        std::fs::write(&path, serde_json::to_vec_pretty(&body).unwrap()).unwrap();
        path
    }

    fn command(&self, extra: &[(&str, &str)]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_nonodb-daemon"));
        command
            .env("NONODB_DATA", &self.data)
            .env("NONODB_SOCK", self.data.join("nonodb.sock"))
            .env("NONODB_MAINTENANCE_INTERVAL_MS", "60000")
            .env(
                "NONODB_VOLUME_MOUNTINFO",
                self.root.path().join("mountinfo"),
            )
            .env("NONODB_VOLUME_SYSROOT", &self.sysroot)
            .env("NONODB_VOLUME_SWAPS", self.root.path().join("swaps"))
            .env("RUST_LOG", "info")
            // A key path must never be inherited from the developer's shell.
            .env_remove("NONODB_VOLUME_KEY_FILE")
            .env_remove("NONODB_BACKUP_IDENTITY_FILE")
            .env_remove("NONODB_BACKUP_KEY_DIR")
            .env_remove("NONODB_VAULT_KEY_DIR")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (key, value) in extra {
            command.env(key, value);
        }
        command
    }

    fn expect_refusal(&self, extra: &[(&str, &str)]) -> Output {
        let output = self.command(extra).output().expect("spawn nonodb-daemon");
        assert_eq!(
            output.status.code(),
            Some(78),
            "expected exit 78 (EX_CONFIG) for a refused volume start; stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }
}

fn stderr_of(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).to_string()
}

fn now_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn healthz(sock: &Path) -> bool {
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

/// Files the daemon creates once it opens the store. A refused start must leave
/// none of them behind.
fn store_artifacts(data: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for name in [
        "default",
        "backups.json",
        "backups-state.json",
        "nonodb.sock",
    ] {
        let path = data.join(name);
        if path.exists() {
            found.push(path);
        }
    }
    found
}

#[test]
fn require_refuses_an_unencrypted_data_root_and_names_the_device() {
    let guard = Guard::new();
    guard.write_mountinfo(false, guard.data());
    guard.write_swaps();
    let output = guard.expect_refusal(&[("NONODB_VOLUME_POLICY", "require")]);
    let stderr = stderr_of(&output);
    assert!(
        stderr.contains("volume_unencrypted"),
        "refusal must carry the typed code: {stderr}"
    );
    assert!(
        stderr.contains("/dev/sda1"),
        "refusal must name the concrete device: {stderr}"
    );
    assert!(
        stderr.contains("data_root"),
        "refusal must name the target: {stderr}"
    );
    assert!(
        store_artifacts(guard.data()).is_empty(),
        "a refused start must not create store files: {:?}",
        store_artifacts(guard.data())
    );
}

#[test]
fn require_refuses_a_missing_attestation() {
    let guard = Guard::new();
    guard.write_mountinfo(true, guard.data());
    guard.write_swaps();
    let output = guard.expect_refusal(&[
        ("NONODB_VOLUME_POLICY", "require"),
        (
            "NONODB_VOLUME_ATTESTATION",
            guard.root.path().join("absent.json").to_str().unwrap(),
        ),
    ]);
    assert!(stderr_of(&output).contains("volume_attestation_missing"));
    assert!(store_artifacts(guard.data()).is_empty());
}

#[test]
fn require_refuses_a_locked_volume() {
    let guard = Guard::new();
    guard.write_mountinfo(true, guard.data());
    guard.write_swaps();
    let attestation = guard.write_attestation("locked.json", "locked", "PASS");
    let output = guard.expect_refusal(&[
        ("NONODB_VOLUME_POLICY", "require"),
        ("NONODB_VOLUME_ATTESTATION", attestation.to_str().unwrap()),
    ]);
    let stderr = stderr_of(&output);
    assert!(
        stderr.contains("volume_not_unlocked"),
        "a locked volume must stop the start with a typed cause: {stderr}"
    );
    assert!(store_artifacts(guard.data()).is_empty());
}

#[test]
fn require_refuses_a_key_under_the_data_root() {
    let guard = Guard::new();
    guard.write_mountinfo(true, guard.data());
    guard.write_swaps();
    guard.write_attestation("ok.json", "unlocked", "PASS");
    let key = guard.data().join("backup-keys/identity.txt");
    let output = guard.expect_refusal(&[
        ("NONODB_VOLUME_POLICY", "require"),
        ("NONODB_VOLUME_KEY_FILE", key.to_str().unwrap()),
        (
            "NONODB_VOLUME_ATTESTATION",
            guard.root.path().join("ok.json").to_str().unwrap(),
        ),
    ]);
    let stderr = stderr_of(&output);
    assert!(stderr.contains("key_inside_data_volume"), "{stderr}");
    assert!(store_artifacts(guard.data()).is_empty());
}

#[test]
fn require_starts_when_the_attestation_proves_the_volume() {
    let guard = Guard::new();
    // The fixture kernel view is opaque (a temp directory), which is exactly the
    // case the host attestation exists for.
    guard.write_mountinfo(false, guard.data());
    guard.write_swaps();
    let attestation = guard.write_attestation("ok.json", "unlocked", "PASS");
    let mut child: Child = guard
        .command(&[
            ("NONODB_VOLUME_POLICY", "require"),
            ("NONODB_VOLUME_ATTESTATION", attestation.to_str().unwrap()),
            ("NONODB_PROFILE", "tiny"),
        ])
        .spawn()
        .expect("spawn nonodb-daemon");
    let sock = guard.data().join("nonodb.sock");
    let deadline = Instant::now() + Duration::from_secs(60);
    let ready = loop {
        if Instant::now() > deadline {
            break false;
        }
        if healthz(&sock) {
            break true;
        }
        if child.try_wait().unwrap().is_some() {
            break false;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let _ = child.kill();
    let output = child.wait_with_output().unwrap();
    assert!(
        ready,
        "daemon should start with an attested volume; stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn warn_policy_logs_the_faults_and_still_starts() {
    let guard = Guard::new();
    guard.write_mountinfo(false, guard.data());
    guard.write_swaps();
    let mut child = guard
        .command(&[("NONODB_VOLUME_POLICY", "warn"), ("NONODB_PROFILE", "tiny")])
        .spawn()
        .expect("spawn nonodb-daemon");
    let sock = guard.data().join("nonodb.sock");
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut ready = false;
    while Instant::now() < deadline {
        if healthz(&sock) {
            ready = true;
            break;
        }
        if child.try_wait().unwrap().is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let _ = child.kill();
    let output = child.wait_with_output().unwrap();
    // `tracing` writes to stdout by default; the refusal path writes to stderr.
    let log = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(ready, "warn policy must start; log={log}");
    assert!(
        log.contains("volume_unencrypted"),
        "warn policy must log the fault code it found: {log}"
    );
}

#[test]
fn off_policy_skips_the_check() {
    let guard = Guard::new();
    guard.write_mountinfo(false, guard.data());
    guard.write_swaps();
    let mut child = guard
        .command(&[("NONODB_VOLUME_POLICY", "off"), ("NONODB_PROFILE", "tiny")])
        .spawn()
        .expect("spawn nonodb-daemon");
    let sock = guard.data().join("nonodb.sock");
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut ready = false;
    while Instant::now() < deadline {
        if healthz(&sock) {
            ready = true;
            break;
        }
        if child.try_wait().unwrap().is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let _ = child.kill();
    let output = child.wait_with_output().unwrap();
    assert!(
        ready,
        "off policy must start; stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn stale_attestation_is_refused() {
    let guard = Guard::new();
    guard.write_mountinfo(true, guard.data());
    guard.write_swaps();
    let path = guard.root.path().join("stale.json");
    let body = json!({
        "schema": "nonodb.volume-attestation/1",
        "generated_at_unix": 1_600_000_000u64,
        "data_root": guard.data().display().to_string(),
        "overall": "PASS",
        "unlock": {"state": "unlocked"},
        "targets": {
            "data_root": {"verdict": "PASS"},
            "backup_staging": {"verdict": "PASS"},
            "swap": {"verdict": "PASS"},
            "docker_volume": {"verdict": "SKIP"},
        },
    });
    std::fs::write(&path, serde_json::to_vec_pretty(&body).unwrap()).unwrap();
    let output = guard.expect_refusal(&[
        ("NONODB_VOLUME_POLICY", "require"),
        ("NONODB_VOLUME_ATTESTATION", path.to_str().unwrap()),
        ("NONODB_VOLUME_ATTESTATION_MAX_AGE_SECS", "60"),
    ]);
    assert!(stderr_of(&output).contains("volume_attestation_stale"));
    let _: Value = body;
}
