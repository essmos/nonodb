//! T12b: age-encrypted whole-root backup of a 10-shard database, key handling
//! and typed restore refusals. No S3 or live cloud target is used.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, Store};
use serde_json::{json, Value};

const SHARDS: usize = 10;

fn cli(args: &[&str]) -> Output {
    run(args, None, false)
}

fn run(args: &[&str], identity: Option<&Path>, keep_env: bool) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nonodb-cli"));
    command.args(args);
    if !keep_env {
        command.env_remove("NONODB_BACKUP_IDENTITY_FILE");
    }
    if let Some(identity) = identity {
        command.env("NONODB_BACKUP_IDENTITY_FILE", identity);
    }
    command.output().unwrap()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn sha256(path: &Path) -> String {
    nonodb_core::verify::sha256_file(path).unwrap()
}

/// `ROOT/default` with a plain collection plus a 10-shard collection owned by
/// that database, the layout the daemon writes for a sharded collection.
fn fixture(root: &Path, docs: usize) {
    let database = root.join("default");
    let store = Store::open(&database).unwrap();
    let audit = store
        .create_collection("audit", CollectionProfile::Standard)
        .unwrap();
    for index in 0..5 {
        audit
            .insert_one(json!({"event": format!("audit-{index}")}))
            .unwrap();
    }
    drop(store);

    let sharded = ShardedCollection::create(
        &database,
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
    drop(sharded);
}

fn keygen(dir: &Path, label: &str) -> (PathBuf, String) {
    let identity = dir.join(format!("{label}-identity.txt"));
    let output = cli(&["backup-keygen", identity.to_str().unwrap()]);
    assert!(
        output.status.success(),
        "backup-keygen failed: {}",
        stderr(&output)
    );
    let recipient = String::from_utf8_lossy(&output.stdout).trim().to_string();
    assert!(recipient.starts_with("age1"), "recipient: {recipient}");
    let recipient_file = dir.join(format!("{label}-recipient.txt"));
    std::fs::write(&recipient_file, format!("{recipient}\n")).unwrap();
    (identity, recipient)
}

fn shard_files(root: &Path) -> Vec<(PathBuf, String)> {
    let collection = root.join("default").join("docs");
    let mut files = Vec::new();
    for index in 0..SHARDS {
        let path = collection
            .join(format!("shard-{index:04}"))
            .join("data.mdb");
        assert!(path.is_file(), "missing shard file {}", path.display());
        files.push((path.clone(), sha256(&path)));
    }
    files
}

#[test]
fn encrypted_ten_shard_backup_restores_with_the_identity_and_keeps_the_key_out() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let output_dir = tempfile::tempdir().unwrap();
    let keys = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    fixture(fixture_dir.path(), 40);
    let (identity, recipient) = keygen(keys.path(), "backup");
    let archive = output_dir.path().join("sharded.tar.zst.age");

    let backup = cli(&[
        "backup",
        fixture_dir.path().to_str().unwrap(),
        archive.to_str().unwrap(),
        "--compression",
        "zstd",
        "--encrypt",
        keys.path().join("backup-recipient.txt").to_str().unwrap(),
    ]);
    assert!(
        backup.status.success(),
        "backup failed: {}",
        stderr(&backup)
    );

    let raw = std::fs::read(&archive).unwrap();
    assert!(
        raw.starts_with(b"age-encryption.org/v1\n"),
        "archive is not an age file"
    );
    let identity_text = std::fs::read_to_string(&identity).unwrap();
    let identity_text = identity_text.trim();
    let hidden = String::from_utf8_lossy(&raw);
    assert!(
        !hidden.contains(identity_text),
        "identity leaked into archive"
    );
    assert!(!hidden.contains("AGE-SECRET-KEY-"), "age secret leaked");

    let report: Value =
        serde_json::from_slice(&std::fs::read(nonodb_cli_archive_report(&archive)).unwrap())
            .unwrap();
    assert_eq!(report["encryption"]["kind"], json!("age"));
    assert_eq!(report["encryption"]["recipient"], json!(recipient));
    assert_eq!(report["encryption"]["key_inside_archive"], json!(false));
    assert_eq!(report["entries_succeeded"], json!(1));
    assert_eq!(report["failed_entries"], json!(0));
    assert!(report["documents"].as_u64().unwrap() >= 40);
    assert!(report["uncompressed_bytes"].as_u64().unwrap() > 0);

    // Only the encrypted archive and its public sidecar remain: no plaintext
    // archive and no decrypted copy lie next to it.
    let mut names: Vec<String> = std::fs::read_dir(output_dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            "sharded.tar.zst.age".to_string(),
            "sharded.tar.zst.age.report.json".to_string()
        ]
    );

    let source_shards = shard_files(fixture_dir.path());
    let source_counts = {
        let sharded = ShardedCollection::open(fixture_dir.path().join("default"), "docs").unwrap();
        sharded.count_by_shard(&json!({})).unwrap()
    };
    let restore = run(
        &[
            "restore",
            archive.to_str().unwrap(),
            target.path().to_str().unwrap(),
            "--force",
        ],
        Some(&identity),
        true,
    );
    assert!(
        restore.status.success(),
        "restore failed: {}",
        stderr(&restore)
    );
    let restored_shards = shard_files(target.path());
    assert_eq!(source_shards.len(), SHARDS);
    assert_eq!(restored_shards.len(), SHARDS);
    let recorded = report["shard_hashes"]
        .as_object()
        .expect("report must record per-shard checksums");
    assert_eq!(recorded.len(), SHARDS);
    for (relative, expected) in recorded {
        let restored = target.path().join(relative);
        assert!(
            restored.is_file(),
            "restored shard missing: {}",
            restored.display()
        );
        assert_eq!(
            &sha256(&restored),
            expected.as_str().unwrap(),
            "restored shard differs from the archived checksum: {relative}"
        );
    }
    let restored_counts = {
        let sharded = ShardedCollection::open(target.path().join("default"), "docs").unwrap();
        sharded.count_by_shard(&json!({})).unwrap()
    };
    assert_eq!(source_counts, restored_counts, "per-shard counts changed");
    // The decrypted temporary archive is removed after the restore.
    let leftovers: Vec<String> = std::fs::read_dir(output_dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains("nonodb-decrypt"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "decrypted copy left behind: {leftovers:?}"
    );

    // Encrypted archives are not verified by the manifest-based verifier.
    let verify = cli(&["verify-backup", archive.to_str().unwrap()]);
    assert!(!verify.status.success());
    assert!(
        stderr(&verify).contains("encrypted_archive"),
        "verify stderr: {}",
        stderr(&verify)
    );
}

#[test]
fn missing_or_wrong_identity_is_refused_typed_and_restores_nothing() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let output_dir = tempfile::tempdir().unwrap();
    let keys = tempfile::tempdir().unwrap();
    let good_target = tempfile::tempdir().unwrap();
    let missing_target = tempfile::tempdir().unwrap();
    let wrong_target = tempfile::tempdir().unwrap();
    fixture(fixture_dir.path(), 25);
    let (good_identity, _) = keygen(keys.path(), "good");
    let (wrong_identity, _) = keygen(keys.path(), "wrong");
    let archive = output_dir.path().join("sharded.age");
    let backup = cli(&[
        "backup",
        fixture_dir.path().to_str().unwrap(),
        archive.to_str().unwrap(),
        "--compression",
        "zstd",
        "--encrypt",
        keys.path().join("good-recipient.txt").to_str().unwrap(),
    ]);
    assert!(
        backup.status.success(),
        "backup failed: {}",
        stderr(&backup)
    );

    let missing = run(
        &[
            "restore",
            archive.to_str().unwrap(),
            missing_target.path().to_str().unwrap(),
            "--force",
        ],
        None,
        false,
    );
    assert!(!missing.status.success());
    assert!(
        stderr(&missing).contains("missing_identity"),
        "missing stderr: {}",
        stderr(&missing)
    );
    assert_eq!(
        std::fs::read_dir(missing_target.path()).unwrap().count(),
        0,
        "missing identity must not touch the target"
    );

    let wrong = run(
        &[
            "restore",
            archive.to_str().unwrap(),
            wrong_target.path().to_str().unwrap(),
            "--force",
        ],
        Some(&wrong_identity),
        true,
    );
    assert!(!wrong.status.success());
    assert!(
        stderr(&wrong).contains("decrypt_failed kind=wrong_identity"),
        "wrong stderr: {}",
        stderr(&wrong)
    );
    assert_eq!(
        std::fs::read_dir(wrong_target.path()).unwrap().count(),
        0,
        "wrong identity must not touch the target"
    );
    assert!(
        std::fs::read_dir(output_dir.path())
            .unwrap()
            .all(|entry| !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .contains("nonodb-decrypt")),
        "failed decrypt left a plaintext copy"
    );

    // The correct identity still restores, so the refusals are key-specific.
    let restore = run(
        &[
            "restore",
            archive.to_str().unwrap(),
            good_target.path().to_str().unwrap(),
            "--force",
        ],
        Some(&good_identity),
        true,
    );
    assert!(
        restore.status.success(),
        "restore failed: {}",
        stderr(&restore)
    );
    assert_eq!(shard_files(good_target.path()).len(), SHARDS);
}

#[test]
fn a_key_inside_the_source_or_archive_directory_is_refused() {
    let fixture_dir = tempfile::tempdir().unwrap();
    let output_dir = tempfile::tempdir().unwrap();
    let keys = tempfile::tempdir().unwrap();
    fixture(fixture_dir.path(), 10);
    let (_, _) = keygen(keys.path(), "guard");

    let inside_source = fixture_dir.path().join("recipient.txt");
    std::fs::copy(keys.path().join("guard-recipient.txt"), &inside_source).unwrap();
    let archive = output_dir.path().join("inside-source.age");
    let refused = cli(&[
        "backup",
        fixture_dir.path().to_str().unwrap(),
        archive.to_str().unwrap(),
        "--compression",
        "zstd",
        "--encrypt",
        inside_source.to_str().unwrap(),
    ]);
    assert!(!refused.status.success());
    assert!(
        stderr(&refused).contains("key_inside_source"),
        "guard stderr: {}",
        stderr(&refused)
    );
    assert!(!archive.exists());

    let inside_destination = output_dir.path().join("recipient.txt");
    std::fs::copy(keys.path().join("guard-recipient.txt"), &inside_destination).unwrap();
    let refused = cli(&[
        "backup",
        fixture_dir.path().to_str().unwrap(),
        output_dir.path().join("inside-dest.age").to_str().unwrap(),
        "--compression",
        "zstd",
        "--encrypt",
        inside_destination.to_str().unwrap(),
    ]);
    assert!(!refused.status.success());
    assert!(
        stderr(&refused).contains("key_inside_archive_dir"),
        "guard stderr: {}",
        stderr(&refused)
    );

    // Encryption without an archive is refused rather than silently ignored.
    let no_archive = cli(&[
        "backup",
        fixture_dir.path().to_str().unwrap(),
        output_dir.path().join("plain").to_str().unwrap(),
        "--encrypt",
        keys.path().join("guard-recipient.txt").to_str().unwrap(),
    ]);
    assert!(!no_archive.status.success());
    assert!(
        stderr(&no_archive).contains("--encrypt requires --compression zstd"),
        "stderr: {}",
        stderr(&no_archive)
    );
}

fn nonodb_cli_archive_report(archive: &Path) -> PathBuf {
    PathBuf::from(format!("{}.report.json", archive.display()))
}
