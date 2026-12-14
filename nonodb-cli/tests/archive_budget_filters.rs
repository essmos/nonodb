//! T12a3 acceptance: single-file zstd archive, size/time budget thresholds,
//! subset filters on a 10-shard root, and database-nested sharded filters.

use std::path::Path;
use std::process::{Command, Output};

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{CollectionProfile, Store};
use serde_json::{json, Value};

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nonodb-cli"))
        .args(args)
        .output()
        .unwrap()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn collection_count(root: &Path, database: &str, collection: &str) -> u64 {
    let store = Store::open_read_only(root.join(database)).unwrap();
    let count = store
        .collection(collection)
        .unwrap()
        .count(&json!({}))
        .unwrap();
    count as u64
}

fn sharded_count(root: &Path, collection: &str) -> u64 {
    let sharded = ShardedCollection::open(root, collection).unwrap();
    sharded.count(&json!({})).unwrap() as u64
}

fn nested_sharded_count(root: &Path, database: &str, collection: &str) -> u64 {
    let sharded = ShardedCollection::open(root.join(database), collection).unwrap();
    sharded.count(&json!({})).unwrap() as u64
}

/// One root: a 10-shard root-level collection, one single database, and one
/// database that owns a local collection plus a nested 3-shard collection.
fn fixture(root: &Path) {
    let sharded = ShardedCollection::create(
        root,
        "docs",
        ShardOptions {
            shards: 10,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    for index in 0..100 {
        sharded
            .insert_one(json!({"_id": format!("doc-{index:04}"), "v": index}))
            .unwrap();
    }
    drop(sharded);

    let app = Store::open(root.join("app")).unwrap();
    for (name, count) in [("users", 3usize), ("orders", 2)] {
        let collection = app
            .create_collection(name, CollectionProfile::Standard)
            .unwrap();
        for index in 0..count {
            collection
                .insert_one(json!({"name": format!("{name}-{index}")}))
                .unwrap();
        }
    }
    drop(app);

    let default = Store::open(root.join("default")).unwrap();
    let metrics = default
        .create_collection("metrics", CollectionProfile::Standard)
        .unwrap();
    for index in 0..4 {
        metrics
            .insert_one(json!({"name": format!("metric-{index}")}))
            .unwrap();
    }
    drop(default);
    let nested = ShardedCollection::create(
        root.join("default"),
        "nested",
        ShardOptions {
            shards: 3,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    for index in 0..12 {
        nested
            .insert_one(json!({"_id": format!("nested-{index:04}"), "v": index}))
            .unwrap();
    }
    drop(nested);
}

fn archive(root: &Path, out: &Path, extra: &[&str]) -> Output {
    let mut args = vec![
        "backup",
        root.to_str().unwrap(),
        out.to_str().unwrap(),
        "--compression",
        "zstd",
    ];
    args.extend(extra.iter().copied());
    run(&args)
}

fn restore(image: &Path, root: &Path, extra: &[&str]) -> Output {
    let mut args = vec!["restore", image.to_str().unwrap(), root.to_str().unwrap()];
    args.extend(extra.iter().copied());
    run(&args)
}

#[test]
fn zstd_archive_budget_and_subset_filters_on_ten_shards() {
    let source = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    fixture(source.path());

    let full = work.path().join("full.zst");
    let backup = archive(source.path(), &full, &[]);
    assert!(
        backup.status.success(),
        "backup failed: {}",
        stderr(&backup)
    );
    let progress = stderr(&backup);
    assert!(progress.contains("shard: docs/shard-0000"), "{progress}");
    assert!(progress.contains("shard: docs/shard-0009"), "{progress}");
    assert!(progress.contains("archive:"), "{progress}");

    let report: Value =
        serde_json::from_slice(&std::fs::read(format!("{}.report.json", full.display())).unwrap())
            .unwrap();
    assert_eq!(report["compression"], "zstd");
    assert!(report["archive_size_bytes"].as_u64().unwrap() > 0);
    assert!(report["uncompressed_bytes"].as_u64().unwrap() > 0);
    assert!(report["total_wall_seconds"].as_f64().unwrap() >= 0.0);
    assert_eq!(report["budget"]["within_budget"], true);
    assert_eq!(report["budget"]["max_archive_bytes"], Value::Null);
    assert_eq!(report["budget"]["max_seconds"], Value::Null);

    // Reproducibility: a second run of the same source is within 5% in size
    // and reports the same compression ratio within 5%.
    let second = work.path().join("full-2.zst");
    let backup2 = archive(source.path(), &second, &[]);
    assert!(backup2.status.success(), "{}", stderr(&backup2));
    let report2: Value = serde_json::from_slice(
        &std::fs::read(format!("{}.report.json", second.display())).unwrap(),
    )
    .unwrap();
    let size1 = report["archive_size_bytes"].as_u64().unwrap() as f64;
    let size2 = report2["archive_size_bytes"].as_u64().unwrap() as f64;
    assert!(
        (size1 - size2).abs() / size1.max(1.0) <= 0.05,
        "size delta > 5%: {size1} vs {size2}"
    );
    let ratio1: f64 = report["compression_ratio"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let ratio2: f64 = report2["compression_ratio"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        (ratio1 - ratio2).abs() / ratio1.max(1.0) <= 0.05,
        "ratio delta > 5%: {ratio1} vs {ratio2}"
    );

    // Size budget: the archive is still written, the exit code is non-zero and
    // the report says why.
    let small = work.path().join("small-budget.zst");
    let over_size = archive(source.path(), &small, &["--max-bytes", "1"]);
    assert!(!over_size.status.success());
    assert!(
        stderr(&over_size).contains("over_budget field=archive_size_bytes"),
        "{}",
        stderr(&over_size)
    );
    assert!(
        small.is_file(),
        "over-budget archive must be kept for inspection"
    );
    let small_report: Value =
        serde_json::from_slice(&std::fs::read(format!("{}.report.json", small.display())).unwrap())
            .unwrap();
    assert_eq!(small_report["budget"]["within_budget"], false);
    assert_eq!(small_report["budget"]["archive_size_ok"], false);

    // Time budget.
    let timed = work.path().join("time-budget.zst");
    let over_time = archive(source.path(), &timed, &["--max-seconds", "0"]);
    assert!(!over_time.status.success());
    assert!(
        stderr(&over_time).contains("over_budget field=total_wall_seconds"),
        "{}",
        stderr(&over_time)
    );

    // Budget flags need an archive.
    let plain = run(&[
        "backup",
        source.path().to_str().unwrap(),
        work.path().join("plain").to_str().unwrap(),
        "--max-bytes",
        "1",
    ]);
    assert!(!plain.status.success());
    assert!(
        stderr(&plain).contains("--max-bytes/--max-seconds require --compression zstd"),
        "{}",
        stderr(&plain)
    );

    // Full restore from the archive alone (the source tree is not read).
    let full_target = tempfile::tempdir().unwrap();
    let restored = restore(&full, full_target.path(), &[]);
    assert!(restored.status.success(), "{}", stderr(&restored));
    assert_eq!(sharded_count(full_target.path(), "docs"), 100);
    assert_eq!(collection_count(full_target.path(), "app", "users"), 3);
    assert_eq!(collection_count(full_target.path(), "app", "orders"), 2);
    assert_eq!(
        collection_count(full_target.path(), "default", "metrics"),
        4
    );
    assert_eq!(
        nested_sharded_count(full_target.path(), "default", "nested"),
        12
    );

    // Subsets restored one by one from the full archive.
    let docs_target = tempfile::tempdir().unwrap();
    let docs_restore = restore(
        &full,
        docs_target.path(),
        &["--db", "docs", "--collection", "docs"],
    );
    assert!(docs_restore.status.success(), "{}", stderr(&docs_restore));
    assert_eq!(sharded_count(docs_target.path(), "docs"), 100);
    assert!(!docs_target.path().join("app").exists());
    assert!(!docs_target.path().join("default").exists());

    let app_target = tempfile::tempdir().unwrap();
    let app_restore = restore(&full, app_target.path(), &["--db", "app"]);
    assert!(app_restore.status.success(), "{}", stderr(&app_restore));
    assert_eq!(collection_count(app_target.path(), "app", "users"), 3);
    assert!(!app_target.path().join("docs").exists());
    assert!(!app_target.path().join("default").exists());

    // A database filter that names the nested sharded collection keeps the
    // database's local collections, exactly like `backup --collection`.
    let nested_target = tempfile::tempdir().unwrap();
    let nested_restore = restore(
        &full,
        nested_target.path(),
        &["--db", "default", "--collection", "nested"],
    );
    assert!(
        nested_restore.status.success(),
        "{}",
        stderr(&nested_restore)
    );
    assert_eq!(
        nested_sharded_count(nested_target.path(), "default", "nested"),
        12
    );
    assert_eq!(
        collection_count(nested_target.path(), "default", "metrics"),
        4
    );
    assert!(!nested_target.path().join("docs").exists());

    // A database filter that names a local collection drops the nested
    // sharded collection.
    let metrics_target = tempfile::tempdir().unwrap();
    let metrics_restore = restore(
        &full,
        metrics_target.path(),
        &["--db", "default", "--collection", "metrics"],
    );
    assert!(
        metrics_restore.status.success(),
        "{}",
        stderr(&metrics_restore)
    );
    assert_eq!(
        collection_count(metrics_target.path(), "default", "metrics"),
        4
    );
    assert!(!metrics_target
        .path()
        .join("default")
        .join("nested")
        .join("catalog.json")
        .exists());

    // A filter that selects nothing is a typed refusal, not a silent success.
    let empty_target = tempfile::tempdir().unwrap();
    let empty = restore(&full, empty_target.path(), &["--db", "missing"]);
    assert!(!empty.status.success());
    assert!(
        stderr(&empty).contains("no entries matched the filters"),
        "{}",
        stderr(&empty)
    );
    assert!(!empty_target.path().join("docs").exists());

    // Filtered backup of the 10-shard root collection.
    let docs_image = work.path().join("docs.zst");
    let docs_backup = archive(
        source.path(),
        &docs_image,
        &["--db", "docs", "--collection", "docs"],
    );
    assert!(docs_backup.status.success(), "{}", stderr(&docs_backup));
    let docs_only = tempfile::tempdir().unwrap();
    let docs_only_restore = restore(&docs_image, docs_only.path(), &[]);
    assert!(
        docs_only_restore.status.success(),
        "{}",
        stderr(&docs_only_restore)
    );
    assert_eq!(sharded_count(docs_only.path(), "docs"), 100);
    assert!(!docs_only.path().join("app").exists());

    // Filtered backup of the database-nested sharded collection keeps the
    // local collections, and restoring it reproduces the same shape.
    let nested_image = work.path().join("nested.zst");
    let nested_backup = archive(
        source.path(),
        &nested_image,
        &["--db", "default", "--collection", "nested"],
    );
    assert!(nested_backup.status.success(), "{}", stderr(&nested_backup));
    let nested_only = tempfile::tempdir().unwrap();
    let nested_only_restore = restore(&nested_image, nested_only.path(), &[]);
    assert!(
        nested_only_restore.status.success(),
        "{}",
        stderr(&nested_only_restore)
    );
    assert_eq!(
        nested_sharded_count(nested_only.path(), "default", "nested"),
        12
    );
    assert_eq!(
        collection_count(nested_only.path(), "default", "metrics"),
        4
    );

    // A filter that matches nothing on backup is typed as well.
    let no_match = archive(
        source.path(),
        &work.path().join("no-match.zst"),
        &["--db", "docs", "--collection", "metrics"],
    );
    assert!(!no_match.status.success());
    assert!(
        stderr(&no_match).contains("no_entries_matched"),
        "{}",
        stderr(&no_match)
    );
}

#[test]
fn partial_sharded_backup_is_typed() {
    let source = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let sharded = ShardedCollection::create(
        source.path(),
        "docs",
        ShardOptions {
            shards: 10,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    for index in 0..20 {
        sharded
            .insert_one(json!({"_id": format!("doc-{index:04}"), "v": index}))
            .unwrap();
    }
    drop(sharded);
    let missing = source
        .path()
        .join("docs")
        .join("shard-0003")
        .join("data.mdb");
    std::fs::remove_file(&missing).unwrap();

    let out = archive(source.path(), &work.path().join("broken.zst"), &[]);
    assert!(!out.status.success());
    let message = stderr(&out);
    assert!(message.contains("partial_backup"), "{message}");
    assert!(message.contains("failed=sharded/docs"), "{message}");
}
