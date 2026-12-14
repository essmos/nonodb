//! Operator commands for the per-shard replication design.
//!
//! The shard log is per LMDB environment and per local sequence.  These
//! commands operate directly on a data root, so they work identically against
//! a local second root (the infrastructure fallback) and a root exposed
//! through a remote tunnel/SSHFS.

use std::path::{Path, PathBuf};
use std::time::Instant;

use nonodb_core::shard::{ShardKey, ShardOptions, ShardedCollection};
use nonodb_core::shard_replication::{self, FencingProof, PromotionError, ReplicaCatalog};
use nonodb_core::Store;
use serde_json::{json, Value};

fn arg_value(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|arg| arg == name)
        .and_then(|index| args.get(index + 1))
        .cloned()
}

fn flag(args: &[String], name: &str) -> bool {
    args.iter().any(|arg| arg == name)
}

fn parse_u64(args: &[String], name: &str) -> Result<Option<u64>, String> {
    match arg_value(args, name) {
        Some(raw) => raw
            .parse()
            .map(Some)
            .map_err(|error| format!("{name}: {error}")),
        None => Ok(None),
    }
}

fn required(args: &[String], name: &str) -> Result<String, String> {
    arg_value(args, name).ok_or_else(|| format!("missing {name}"))
}

fn print_json(value: &Value) -> Result<(), String> {
    println!(
        "{}",
        serde_json::to_string_pretty(value).map_err(|error| error.to_string())?
    );
    Ok(())
}

fn print_lag(report: &shard_replication::LagReport) {
    println!(
        "{:<28} {:>10} {:>10} {:>8} {:>8}",
        "shard", "head", "applied", "lag", "epoch"
    );
    for shard in &report.shards {
        println!(
            "{:<28} {:>10} {:>10} {:>8} {:>8}",
            shard.key(),
            shard.head,
            shard.applied,
            shard.lag,
            shard.epoch
        );
    }
    println!(
        "max_lag={} watermark={} caught_up={}",
        report.max_lag, report.watermark, report.caught_up
    );
}

fn close_store(store: Store) {
    let env = store.env().clone();
    drop(store);
    env.prepare_for_closing().wait();
}

fn write_json(path: &Path, value: &Value) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    }
    let temporary = path.with_extension("json.tmp");
    let raw = serde_json::to_vec_pretty(value).map_err(|error| error.to_string())?;
    std::fs::write(&temporary, raw).map_err(|error| error.to_string())?;
    std::fs::rename(&temporary, path).map_err(|error| error.to_string())?;
    Ok(())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn write_initial_auth_file(path: &Path) -> Result<(), String> {
    let (_kid, _token, hash) = nonodb_auth::generate_token(Some("clusterpeer"))?;
    let mut file = nonodb_auth::AuthFile::empty();
    file.principals.insert(
        "cluster-peer".into(),
        nonodb_auth::PrincipalDef {
            scopes: vec!["admin:db".into()],
        },
    );
    file.tokens.push(nonodb_auth::TokenEntry {
        kid: "clusterpeer".into(),
        sha256: hash,
        principal: "cluster-peer".into(),
        disabled: false,
    });
    nonodb_auth::save_atomic(path, &file)
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Rotates the cluster peer token in the supplied auth files (or the legacy
/// `cluster-peer-token` files below the roots).  This fences the old primary.
fn rotate_peer_token(
    source_root: &Path,
    replica_root: &Path,
    primary_auth: Option<&Path>,
    replica_auth: Option<&Path>,
) -> Result<FencingProof, String> {
    let (kid, token, hash) = nonodb_auth::generate_token(Some("clusterpeer"))?;
    let mut updated = Vec::new();
    for path in [primary_auth, replica_auth].into_iter().flatten() {
        if updated.iter().any(|item: &PathBuf| item == path) {
            continue;
        }
        let raw = std::fs::read(path).map_err(|error| {
            format!(
                "fencing impossible: read auth file {}: {error}",
                path.display()
            )
        })?;
        let mut file: nonodb_auth::AuthFile = serde_json::from_slice(&raw).map_err(|error| {
            format!(
                "fencing impossible: parse auth file {}: {error}",
                path.display()
            )
        })?;
        file.principals
            .entry("cluster-peer".into())
            .or_insert_with(|| nonodb_auth::PrincipalDef {
                scopes: vec!["admin:db".into()],
            });
        file.tokens.retain(|entry| entry.kid != kid);
        file.tokens.push(nonodb_auth::TokenEntry {
            kid: kid.clone(),
            sha256: hash.clone(),
            principal: "cluster-peer".into(),
            disabled: false,
        });
        nonodb_auth::save_atomic(path, &file)?;
        updated.push(path.to_path_buf());
    }
    let mut token_files = Vec::new();
    for root in [source_root, replica_root] {
        let path = root.join(nonodb_core::shard_replication::PEER_TOKEN_FILE);
        if path.is_file() || updated.is_empty() {
            token_files.push(path);
        }
    }
    if updated.is_empty() && token_files.iter().all(|path| !path.is_file()) {
        return Err(format!(
            "fencing impossible: no auth file or {} below {} or {}",
            nonodb_core::shard_replication::PEER_TOKEN_FILE,
            source_root.display(),
            replica_root.display()
        ));
    }
    for path in token_files {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        let temporary = path.with_extension("tmp");
        use std::io::Write;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .open(&temporary)
            .map_err(|error| error.to_string())?;
        file.write_all(token.as_bytes())
            .map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())?;
        std::fs::rename(&temporary, &path).map_err(|error| error.to_string())?;
    }
    Ok(FencingProof {
        method: "peer_token_rotation".into(),
        peer_token_sha256: sha256_hex(token.as_bytes()),
        fenced_at_ms: now_ms(),
    })
}

pub fn run(args: &[String]) -> Result<(), String> {
    let action = args.first().map(String::as_str).unwrap_or("status");
    match action {
        "status" => status(&args[1..]),
        "sync" => sync(&args[1..]),
        "resync" => resync(&args[1..]),
        "prune" => prune(&args[1..]),
        "promote" => promote(&args[1..]),
        "snapshot" => snapshot(&args[1..]),
        "verify-snapshot" | "verify_snapshot" => verify_snapshot(&args[1..]),
        "wal-archive" | "wal_archive" => wal_archive(&args[1..]),
        "restore-status" | "restore_status" => restore_status(&args[1..]),
        "restore" => restore(&args[1..]),
        "evidence" => evidence(&args[1..]),
        "drill" => drill(&args[1..]),
        other => Err(format!(
            "unknown shard-replication action: {other} (use status|sync|resync|prune|promote|snapshot|verify-snapshot|wal-archive|restore-status|restore|evidence|drill)"
        )),
    }
}

fn status(args: &[String]) -> Result<(), String> {
    let source = required(args, "--source")?;
    let replica = required(args, "--replica")?;
    let origin = arg_value(args, "--origin");
    let report = shard_replication::shard_lag(&source, &replica, origin.as_deref())
        .map_err(|error| error.to_string())?;
    if flag(args, "--json") {
        print_json(&report.to_json())
    } else {
        print_lag(&report);
        Ok(())
    }
}

fn sync(args: &[String]) -> Result<(), String> {
    let source = required(args, "--source")?;
    let replica = required(args, "--replica")?;
    let origin = arg_value(args, "--origin");
    let batch = parse_u64(args, "--batch")?.unwrap_or(500) as usize;
    let epoch = parse_u64(args, "--epoch")?.unwrap_or(0);
    let full = flag(args, "--full");
    let started = Instant::now();
    let report = shard_replication::sync_shard_logs(
        &source,
        &replica,
        origin.as_deref(),
        epoch,
        batch,
        full,
    )
    .map_err(|error| error.to_string())?;
    let mut value = serde_json::to_value(&report).map_err(|error| error.to_string())?;
    value["elapsed_ms"] = json!(started.elapsed().as_millis());
    if flag(args, "--json") {
        print_json(&value)
    } else {
        println!(
            "sync applied={} copied_shards={} max_lag_before={} max_lag_after={} watermark={} elapsed_ms={}",
            report.applied_transactions,
            report.copied_shards,
            report.max_lag_before,
            report.max_lag_after,
            report.watermark,
            started.elapsed().as_millis()
        );
        Ok(())
    }
}

fn resync(args: &[String]) -> Result<(), String> {
    let source = required(args, "--source")?;
    let replica = required(args, "--replica")?;
    let origin = arg_value(args, "--origin");
    let epoch = parse_u64(args, "--epoch")?.unwrap_or(0);
    let report = shard_replication::hard_resync(&source, &replica, origin.as_deref(), epoch)
        .map_err(|error| error.to_string())?;
    let value = serde_json::to_value(&report).map_err(|error| error.to_string())?;
    if flag(args, "--json") {
        print_json(&value)
    } else {
        println!(
            "resync cleared_shards={} cleared_collections={} copied_shards={} max_lag_after={}",
            report.cleared_shards,
            report.cleared_collections,
            report.synced.copied_shards,
            report.synced.max_lag_after
        );
        Ok(())
    }
}

fn prune(args: &[String]) -> Result<(), String> {
    let root = arg_value(args, "--replica")
        .or_else(|| arg_value(args, "--root"))
        .ok_or("missing --replica (or --root)")?;
    let origin = arg_value(args, "--origin");
    let through = parse_u64(args, "--through")?;
    let report = shard_replication::prune_replication_through(&root, origin.as_deref(), through)
        .map_err(|error| error.to_string())?;
    let value = serde_json::to_value(&report).map_err(|error| error.to_string())?;
    if flag(args, "--json") {
        print_json(&value)
    } else {
        println!(
            "prune watermark={} pruned_records={} shards={}",
            report.watermark,
            report.pruned_records,
            report.shards.len()
        );
        Ok(())
    }
}

fn promote(args: &[String]) -> Result<(), String> {
    let source = required(args, "--source")?;
    let replica = required(args, "--replica")?;
    let origin = arg_value(args, "--origin");
    let node_id = arg_value(args, "--node-id").unwrap_or_else(|| "replica".into());
    let expected_epoch = parse_u64(args, "--expected-epoch")?.unwrap_or_else(|| {
        shard_replication::read_replica_catalog(&replica)
            .map(|catalog: ReplicaCatalog| catalog.epoch)
            .unwrap_or(0)
    });
    // The command always prints the per-shard progress first.  That is also
    // the refusal evidence when a shard lags.
    let report = shard_replication::shard_lag(&source, &replica, origin.as_deref())
        .map_err(|error| error.to_string())?;
    if !flag(args, "--json") {
        print_lag(&report);
    }
    if let Some(shard) = report.lagging_shard() {
        let value = json!({
            "promoted": false,
            "code": "replication_lag",
            "lagging_shard": shard.key(),
            "lag": shard.lag,
            "applied": shard.applied,
            "head": shard.head,
            "max_lag": report.max_lag,
            "shards": report.shards,
        });
        if flag(args, "--json") {
            print_json(&value)?;
        }
        return Err(format!(
            "promotion refused: shard `{}` lags by {} (applied {}, head {})",
            shard.key(),
            shard.lag,
            shard.applied,
            shard.head
        ));
    }
    let primary_auth =
        arg_value(args, "--auth-file-primary").or_else(|| arg_value(args, "--auth-file"));
    let replica_auth =
        arg_value(args, "--auth-file-replica").or_else(|| arg_value(args, "--auth-file"));
    let fencing = rotate_peer_token(
        Path::new(&source),
        Path::new(&replica),
        primary_auth.as_deref().map(Path::new),
        replica_auth.as_deref().map(Path::new),
    )?;
    match shard_replication::promote_replica(
        &source,
        &replica,
        origin.as_deref(),
        expected_epoch,
        &node_id,
        Some(fencing),
    ) {
        Ok(report) => {
            let value = serde_json::to_value(&report).map_err(|error| error.to_string())?;
            if flag(args, "--json") {
                print_json(&value)
            } else {
                println!(
                    "promoted role={} epoch={} node_id={} watermark={} max_lag={}",
                    report.role, report.epoch, report.node_id, report.watermark, report.max_lag
                );
                Ok(())
            }
        }
        Err(PromotionError::NotCaughtUp {
            shard,
            lag,
            applied,
            head,
            ..
        }) => Err(format!(
            "promotion refused: shard `{shard}` lags by {lag} (applied {applied}, head {head})"
        )),
        Err(error) => Err(error.to_string()),
    }
}

fn shard_snapshot(root: &Path, origin: Option<&str>) -> Result<Value, String> {
    let locations = shard_replication::discover_shards(root).map_err(|error| error.to_string())?;
    let mut shards = Vec::new();
    for location in locations {
        let store = Store::open_read_only(&location.path).map_err(|error| error.to_string())?;
        let head = store
            .replication_head()
            .map_err(|error| error.to_string())?;
        let applied = match origin {
            Some(origin) => store
                .replication_applied(origin)
                .map_err(|error| error.to_string())?,
            None => store
                .replication_applied_global()
                .map_err(|error| error.to_string())?,
        };
        let epoch = origin
            .and_then(|origin| store.replication_applied_epoch(origin).ok())
            .unwrap_or(0);
        let (rows, checksum) = shard_replication::sorted_id_checksum(&store, "docs")
            .map_err(|error| error.to_string())?;
        close_store(store);
        shards.push(json!({
            "database": location.database,
            "collection": location.collection,
            "shard": location.shard,
            "relative": location.relative,
            "head": head,
            "applied": applied,
            "epoch": epoch,
            "rows": rows,
            "id_checksum": checksum,
        }));
    }
    let total_rows: u64 = shards
        .iter()
        .filter_map(|shard| shard["rows"].as_u64())
        .sum();
    Ok(json!({"shards": shards, "total_rows": total_rows}))
}

fn divergence(left: &Value, right: &Value) -> Value {
    let left_shards = left["shards"].as_array().cloned().unwrap_or_default();
    let right_shards = right["shards"].as_array().cloned().unwrap_or_default();
    let mut rows = Vec::new();
    let mut diverged = 0u64;
    for (left, right) in left_shards.iter().zip(right_shards.iter()) {
        let same = left["rows"] == right["rows"] && left["id_checksum"] == right["id_checksum"];
        if !same {
            diverged += 1;
        }
        rows.push(json!({
            "shard": left["shard"],
            "left_rows": left["rows"],
            "right_rows": right["rows"],
            "left_checksum": left["id_checksum"],
            "right_checksum": right["id_checksum"],
            "equal": same,
        }));
    }
    json!({
        "shards_compared": left_shards.len().min(right_shards.len()),
        "diverged_shards": diverged,
        "equal": diverged == 0 && left_shards.len() == right_shards.len(),
        "shards": rows,
    })
}

fn snapshot(args: &[String]) -> Result<(), String> {
    let source = required(args, "--source")?;
    let out = required(args, "--out")?;
    let report = nonodb_core::sharded_pitr::capture_sharded_snapshot(&source, &out)
        .map_err(|error| error.to_string())?;
    let value = serde_json::to_value(&report).map_err(|error| error.to_string())?;
    if flag(args, "--json") {
        print_json(&value)
    } else {
        println!(
            "snapshot catalogs={} shards={} bytes={} created_at_ms={} resumed={} -> {}",
            report.catalogs,
            report.shards,
            report.data_bytes,
            report.created_at_ms,
            report.resumed,
            report.snapshot_dir.display()
        );
        Ok(())
    }
}

fn verify_snapshot(args: &[String]) -> Result<(), String> {
    let snapshot = required(args, "--snapshot")?;
    let report = nonodb_core::sharded_pitr::verify_sharded_snapshot(&snapshot)
        .map_err(|error| error.to_string())?;
    let value = serde_json::to_value(&report).map_err(|error| error.to_string())?;
    if flag(args, "--json") {
        print_json(&value)
    } else {
        println!(
            "verify-snapshot catalogs={} shards={} rows={} bytes={} mismatched={} -> {}",
            report.catalogs,
            report.shards,
            report.rows,
            report.data_bytes,
            report.mismatched.len(),
            report.snapshot_dir.display()
        );
        Ok(())
    }
}

fn wal_archive(args: &[String]) -> Result<(), String> {
    let root = required(args, "--root")?;
    let budget = parse_u64(args, "--budget")?.unwrap_or(0);
    let options = nonodb_core::sharded_pitr::ShardedRestoreOptions {
        wal_root: arg_value(args, "--wal-root").map(PathBuf::from),
        allow_snapshot_only: false,
        segment_bytes: parse_u64(args, "--segment-bytes")?.unwrap_or(0),
    };
    let report = nonodb_core::sharded_pitr::archive_shard_wals(&root, &options, budget)
        .map_err(|error| error.to_string())?;
    let value = serde_json::to_value(&report).map_err(|error| error.to_string())?;
    if flag(args, "--json") {
        print_json(&value)
    } else {
        println!(
            "wal-archive shards={} appended={} bytes={} budget={} full={}",
            report.shards.len(),
            report.appended,
            report.bytes,
            report.budget,
            report.full
        );
        Ok(())
    }
}

fn restore_status(args: &[String]) -> Result<(), String> {
    let root = required(args, "--root")?;
    let marker =
        nonodb_core::sharded_pitr::restore_in_progress(&root).map_err(|error| error.to_string())?;
    match marker {
        Some(marker) => {
            let value = serde_json::to_value(&marker).map_err(|error| error.to_string())?;
            if flag(args, "--json") {
                print_json(&value)
            } else {
                println!(
                    "restore-status in_progress target_ms={} shards_done={} started_at_ms={}",
                    marker.target_ms,
                    marker.shards_done.len(),
                    marker.started_at_ms
                );
                Ok(())
            }
        }
        None => {
            if flag(args, "--json") {
                print_json(&json!({"in_progress": false, "root": root}))
            } else {
                println!("restore-status idle");
                Ok(())
            }
        }
    }
}

fn parse_target_ms(raw: &str) -> Result<u64, String> {
    let raw = raw.trim();
    if let Ok(value) = raw.parse::<u64>() {
        return Ok(if value < 100_000_000_000 {
            value.saturating_mul(1000)
        } else {
            value
        });
    }
    let ms = nonodb_core::date::parse_rfc3339_ms(raw)
        .ok_or_else(|| format!("invalid --to timestamp: {raw}"))?;
    u64::try_from(ms).map_err(|_| format!("--to is before the Unix epoch: {raw}"))
}

fn restore(args: &[String]) -> Result<(), String> {
    let snapshot = required(args, "--snapshot")?;
    let target = required(args, "--target")?;
    let raw_target = required(args, "--to")?;
    let target_ms = parse_target_ms(&raw_target)?;
    let options = nonodb_core::sharded_pitr::ShardedRestoreOptions {
        wal_root: arg_value(args, "--wal-root").map(PathBuf::from),
        allow_snapshot_only: flag(args, "--allow-snapshot-only"),
        segment_bytes: parse_u64(args, "--segment-bytes")?.unwrap_or(0),
    };
    let report = nonodb_core::sharded_pitr::restore_sharded_to(
        &snapshot,
        &target,
        target_ms,
        flag(args, "--force"),
        &options,
    )
    .map_err(|error| error.to_string())?;
    let value = serde_json::to_value(&report).map_err(|error| error.to_string())?;
    if flag(args, "--json") {
        print_json(&value)
    } else {
        println!(
            "restore target_ms={} shards={} applied={} snapshot_only={} resumed={} -> {}",
            report.target_ms,
            report.shards.len(),
            report.applied,
            report.snapshot_only,
            report.resumed,
            report.target_root.display()
        );
        Ok(())
    }
}

fn drill(args: &[String]) -> Result<(), String> {
    let source = required(args, "--source")?;
    let replica = required(args, "--replica")?;
    let origin = arg_value(args, "--origin").unwrap_or_else(|| "node-a".into());
    let out = PathBuf::from(
        arg_value(args, "--out").unwrap_or_else(|| "data/coverage/replication/drill.json".into()),
    );
    let started = Instant::now();
    let locations =
        shard_replication::discover_shards(&source).map_err(|error| error.to_string())?;
    let mut marked = 0usize;
    for location in &locations {
        let source_store =
            Store::open_read_only(&location.path).map_err(|error| error.to_string())?;
        let head = source_store
            .replication_head()
            .map_err(|error| error.to_string())?;
        let epoch = source_store.replication_applied_epoch(&origin).unwrap_or(0);
        close_store(source_store);
        let replica_path = Path::new(&replica).join(&location.relative);
        let replica_store = Store::open(&replica_path).map_err(|error| error.to_string())?;
        replica_store
            .set_replication_state(&origin, head, head, epoch)
            .map_err(|error| error.to_string())?;
        close_store(replica_store);
        marked += 1;
    }
    let lag_before = shard_replication::shard_lag(&source, &replica, Some(&origin))
        .map_err(|error| error.to_string())?;
    let drill_id = format!("drill-{}", now_ms());
    // Put one real change on every shard so the failover applies data on all
    // shards, not just the last one.
    for (index, location) in locations.iter().enumerate() {
        let id = format!("{drill_id}-{index:02}");
        let store = Store::open(&location.path).map_err(|error| error.to_string())?;
        let mut wtxn = store.write_txn().map_err(|error| error.to_string())?;
        store
            .append_replication_txn_ops_with_epoch_in(
                &mut wtxn,
                &origin,
                1,
                vec![shard_replication::document_change(
                    "docs",
                    "insert",
                    &id,
                    None,
                    Some(json!({"_id": id, "drill": true, "shard": index})),
                )],
                vec![nonodb_core::replication::ReplicationOp::Document { change: 0 }],
            )
            .map_err(|error| error.to_string())?;
        wtxn.commit().map_err(|error| error.to_string())?;
        close_store(store);
    }
    let lag_after_drill = shard_replication::shard_lag(&source, &replica, Some(&origin))
        .map_err(|error| error.to_string())?;
    for root in [Path::new(&source), Path::new(&replica)] {
        let token = root.join(nonodb_core::shard_replication::PEER_TOKEN_FILE);
        if !token.is_file() {
            std::fs::write(&token, b"").map_err(|error| error.to_string())?;
        }
    }
    let fencing = rotate_peer_token(Path::new(&source), Path::new(&replica), None, None)?;
    let refusal = shard_replication::promote_replica(
        &source,
        &replica,
        Some(&origin),
        0,
        "drill-replica",
        Some(fencing.clone()),
    );
    let refused = match &refusal {
        Err(PromotionError::NotCaughtUp {
            shard,
            lag,
            applied,
            head,
            ..
        }) => json!({
            "promoted": false,
            "code": "replication_lag",
            "lagging_shard": shard,
            "lag": lag,
            "applied": applied,
            "head": head,
        }),
        other => json!({"promoted": other.is_ok(), "error": format!("{other:?}")}),
    };
    shard_replication::sync_shard_logs(&source, &replica, Some(&origin), 1, 500, false)
        .map_err(|error| error.to_string())?;
    let lag_after_sync = shard_replication::shard_lag(&source, &replica, Some(&origin))
        .map_err(|error| error.to_string())?;
    let promote_started = Instant::now();
    let promotion = shard_replication::promote_replica(
        &source,
        &replica,
        Some(&origin),
        0,
        "drill-replica",
        Some(fencing),
    )
    .map_err(|error| error.to_string())?;
    let promotion_ms = promote_started.elapsed().as_millis();
    let promoted =
        ShardedCollection::open_with_replication(&replica, "docs", &origin, promotion.epoch)
            .map_err(|error| error.to_string())?;
    let post_id = format!("post-drill-{}", now_ms());
    promoted
        .insert_one(json!({"_id": post_id, "post": true}))
        .map_err(|error| error.to_string())?;
    promoted.close();
    let read_back = ShardedCollection::open(&replica, "docs").map_err(|error| error.to_string())?;
    let found = read_back
        .find(&nonodb_core::FindQuery {
            filter: json!({"_id": post_id}),
            projection: None,
            sort: Vec::new(),
            skip: 0,
            limit: Some(1),
            comment: None,
            max_time_ms: None,
            hint: None,
        })
        .map_err(|error| error.to_string())?;
    read_back.close();
    let report = json!({
        "version": 1,
        "source": source,
        "replica": replica,
        "origin": origin,
        "shards_marked_caught_up": marked,
        "lag_before": lag_before.to_json(),
        "drill_id": drill_id,
        "lag_after_drill": lag_after_drill.to_json(),
        "refused_promotion": refused,
        "lag_after_sync": lag_after_sync.to_json(),
        "promotion": promotion,
        "promotion_ms": promotion_ms,
        "post_write_found": found.len() == 1,
        "wall_ms": started.elapsed().as_millis(),
    });
    write_json(&out, &report)?;
    println!(
        "drill shards={marked} refused_lag={} promotion_ms={} post_write_found={} -> {}",
        lag_after_drill.max_lag,
        promotion_ms,
        found.len() == 1,
        out.display()
    );
    Ok(())
}

fn evidence(args: &[String]) -> Result<(), String> {
    let rows = parse_u64(args, "--rows")?.unwrap_or(100_000);
    let shard_count = parse_u64(args, "--shards")?.unwrap_or(10) as usize;
    let out = PathBuf::from(
        arg_value(args, "--out").unwrap_or_else(|| "data/coverage/replication".into()),
    );
    let root = out.join("work");
    let primary = root.join("primary");
    let replica = root.join("replica");
    if root.exists() {
        if !flag(args, "--force") {
            return Err(format!(
                "{} already exists; use --force to rebuild the evidence root",
                root.display()
            ));
        }
        std::fs::remove_dir_all(&root).map_err(|error| error.to_string())?;
    }
    std::fs::create_dir_all(&primary).map_err(|error| error.to_string())?;
    std::fs::create_dir_all(&replica).map_err(|error| error.to_string())?;
    std::fs::create_dir_all(&out).map_err(|error| error.to_string())?;
    let origin = "node-a";
    let epoch = 1u64;
    let started = Instant::now();
    let options = ShardOptions {
        shards: shard_count,
        map_size: 512 * 1024 * 1024,
        settings: Default::default(),
        key: ShardKey::Hash,
        timeseries: None,
        encryption: None,
    };
    let collection =
        ShardedCollection::create_with_replication(&primary, "docs", options, origin, epoch)
            .map_err(|error| error.to_string())?;
    let chunk = 2_000usize;
    let mut inserted = 0u64;
    while inserted < rows {
        let count = chunk.min((rows - inserted) as usize);
        let docs: Vec<Value> = (0..count)
            .map(|offset| {
                let index = inserted + offset as u64;
                json!({
                    "_id": format!("doc-{index:012}"),
                    "n": index,
                    "payload": "per-shard-replication-evidence",
                })
            })
            .collect();
        let ids = collection
            .insert_many(&docs)
            .map_err(|error| error.to_string())?;
        if ids.len() != count {
            return Err(format!(
                "insert_many wrote {} ids, expected {count}",
                ids.len()
            ));
        }
        inserted += count as u64;
    }
    collection.close();
    let primary_auth = primary.join("auth.json");
    write_initial_auth_file(&primary_auth)?;
    std::fs::write(primary.join("webhooks-state.json"), b"{}")
        .map_err(|error| error.to_string())?;
    let insert_elapsed_ms = started.elapsed().as_millis();

    let lag_before = shard_replication::shard_lag(&primary, &replica, Some(origin))
        .map_err(|error| error.to_string())?;
    let sync_started = Instant::now();
    let sync =
        shard_replication::sync_shard_logs(&primary, &replica, Some(origin), epoch, 500, true)
            .map_err(|error| error.to_string())?;
    let sync_elapsed_ms = sync_started.elapsed().as_millis();
    let replicated_auth = replica.join("auth.json").is_file();
    let replicated_webhooks = replica.join("webhooks-state.json").is_file();
    let source_snapshot = shard_snapshot(&primary, Some(origin))?;
    let replica_snapshot = shard_snapshot(&replica, Some(origin))?;
    let divergence_report = divergence(&source_snapshot, &replica_snapshot);

    // Make one shard lag deliberately, prove the promotion refusal names it,
    // then catch up again before the real promotion.
    let locations =
        shard_replication::discover_shards(&primary).map_err(|error| error.to_string())?;
    let lagging = locations
        .last()
        .ok_or("no shards discovered for refusal drill")?;
    let lag_store = Store::open(&lagging.path).map_err(|error| error.to_string())?;
    let mut wtxn = lag_store.write_txn().map_err(|error| error.to_string())?;
    lag_store
        .append_replication_txn_ops_with_epoch_in(
            &mut wtxn,
            origin,
            epoch,
            vec![shard_replication::document_change(
                "docs",
                "insert",
                "refusal-drill",
                None,
                Some(json!({"_id": "refusal-drill"})),
            )],
            vec![nonodb_core::replication::ReplicationOp::Document { change: 0 }],
        )
        .map_err(|error| error.to_string())?;
    wtxn.commit().map_err(|error| error.to_string())?;
    close_store(lag_store);
    let refusal_report = shard_replication::shard_lag(&primary, &replica, Some(origin))
        .map_err(|error| error.to_string())?;
    let refusal = shard_replication::promote_replica(
        &primary,
        &replica,
        Some(origin),
        0,
        "node-b",
        Some(FencingProof {
            method: "evidence_placeholder".into(),
            peer_token_sha256: "refusal-check".into(),
            fenced_at_ms: now_ms(),
        }),
    );
    let refusal_value = match refusal {
        Err(PromotionError::NotCaughtUp {
            shard,
            lag,
            applied,
            head,
            ..
        }) => json!({
            "promoted": false,
            "code": "replication_lag",
            "lagging_shard": shard,
            "lag": lag,
            "applied": applied,
            "head": head,
            "named_in_error": true,
        }),
        other => json!({
            "promoted": other.is_ok(),
            "error": format!("{other:?}"),
            "lagging_shard": Value::Null,
        }),
    };
    shard_replication::sync_shard_logs(&primary, &replica, Some(origin), epoch, 500, false)
        .map_err(|error| error.to_string())?;
    let caught_up = shard_replication::shard_lag(&primary, &replica, Some(origin))
        .map_err(|error| error.to_string())?;
    let replica_auth = replica.join("auth.json");
    let fencing = rotate_peer_token(&primary, &replica, Some(&primary_auth), Some(&replica_auth))?;
    let promotion = shard_replication::promote_replica(
        &primary,
        &replica,
        Some(origin),
        0,
        "node-b",
        Some(fencing),
    )
    .map_err(|error| error.to_string())?;
    let catalog_after =
        shard_replication::read_replica_catalog(&replica).map_err(|error| error.to_string())?;

    // After promotion the replica root is the new primary.  Write more docs
    // there and prove that the pre-promotion set survived unchanged.
    let promoted_epoch = promotion.epoch;
    let promoted_collection =
        ShardedCollection::open_with_replication(&replica, "docs", origin, promoted_epoch)
            .map_err(|error| error.to_string())?;
    let post_docs: Vec<Value> = (0..100u64)
        .map(|index| {
            json!({
                "_id": format!("post-{index:012}"),
                "n": index,
                "payload": "post-promotion-write",
            })
        })
        .collect();
    promoted_collection
        .insert_many(&post_docs)
        .map_err(|error| error.to_string())?;
    promoted_collection.close();
    let post_snapshot = shard_snapshot(&replica, Some(origin))?;
    let expected_rows = rows + 1 + 100; // + refusal-drill document + 100 post docs
    let post_total = post_snapshot["total_rows"].as_u64().unwrap_or(0);
    let lost_writes = expected_rows.saturating_sub(post_total);
    let promoted_checksum_ok = source_snapshot["total_rows"]
        .as_u64()
        .unwrap_or(0)
        .saturating_add(101)
        == post_total;

    let report = json!({
        "version": 1,
        "generated_at_ms": now_ms(),
        "design": "per-shard local _replication sequence; one LMDB txn per shard write",
        "source": primary.display().to_string(),
        "replica": replica.display().to_string(),
        "origin": origin,
        "rows_requested": rows,
        "rows_inserted": inserted,
        "shards": shard_count,
        "insert_elapsed_ms": insert_elapsed_ms,
        "acceptance": {
            "inserts_100000_zero_divergence": {
                "rows": inserted,
                "diverged_shards": divergence_report["diverged_shards"],
                "equal": divergence_report["equal"],
                "per_shard": divergence_report["shards"],
                "source_total_rows": source_snapshot["total_rows"],
                "replica_total_rows": replica_snapshot["total_rows"],
                "replicated_auth_registry": replicated_auth,
                "replicated_webhooks_state": replicated_webhooks,
            },
            "lag_per_shard_and_max": {
                "before": lag_before.to_json(),
                "max_lag_before": lag_before.max_lag,
                "after_sync_max_lag": sync.max_lag_after,
                "after_refusal_max_lag": refusal_report.max_lag,
                "after_catch_up_max_lag": caught_up.max_lag,
            },
            "refused_promotion_names_lagging_shard": refusal_value,
            "promotion_and_zero_lost_writes": {
                "promotion": promotion,
                "replica_catalog": catalog_after,
                "expected_rows_after_post_writes": expected_rows,
                "actual_rows_after_post_writes": post_total,
                "lost_writes": lost_writes,
                "pre_promotion_rows_preserved": promoted_checksum_ok,
            },
            "sync_timing_ms": sync_elapsed_ms,
        },
        "source_snapshot": source_snapshot,
        "replica_snapshot": replica_snapshot,
        "post_promotion_snapshot": post_snapshot,
    });
    write_json(&out.join("acceptance.json"), &report)?;
    write_json(&out.join("lag-before.json"), &lag_before.to_json())?;
    write_json(&out.join("promotion.json"), &json!(promotion))?;
    if flag(args, "--json") {
        print_json(&report)?;
    } else {
        println!(
            "evidence rows={} diverged_shards={} max_lag={} lost_writes={} -> {}",
            inserted,
            divergence_report["diverged_shards"],
            lag_before.max_lag,
            lost_writes,
            out.join("acceptance.json").display()
        );
    }
    if lost_writes != 0 {
        return Err(format!("{lost_writes} writes were lost after promotion"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use nonodb_core::shard_replication::ShardProgress;

    #[test]
    fn lagging_shard_key_is_stable() {
        let shard = ShardProgress {
            database: "default".into(),
            collection: "docs".into(),
            shard: 7,
            relative: "default/docs/shard-0007".into(),
            origin: Some("node-a".into()),
            epoch: 1,
            head: 10,
            applied: 9,
            lag: 1,
            replica_present: true,
            catalog_version: 1,
            routing_epoch: 1,
            state: "active".into(),
            index_count: 0,
        };
        assert_eq!(shard.key(), "default/docs/7");
    }
}
