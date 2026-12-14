//! T13a worker drill: 20M-document 10-shard per-shard replication proof.
//!
//! Usage:
//!   NONODB_MAP_SIZE=2GiB t13a_drill build <primary-root> [rows] [chunk]
//!   NONODB_MAP_SIZE=2GiB t13a_drill drill <primary-root> <replica-root> <out-dir> [tail-rows]
//!
//! This is throwaway evidence tooling for T13a, not a committed product path.
//! It exercises the real offline per-shard replication path used by
//! `nonodb-cli shard-replication` (catalog first, per-shard `_replication`
//! logs, `sync_shard_logs`, per-shard ACK, `plan_shard_prune` /
//! `apply_shard_prune`, manual promotion).

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

use nonodb_core::shard::{ShardKey, ShardOptions, ShardedCollection};
use nonodb_core::shard_replication::{
    apply_shard_prune, apply_shard_txns_with_map_size, discover_shards, plan_shard_prune,
    promote_replica, read_replica_catalog, shard_lag, sync_shard_logs, FencingProof,
};
use nonodb_core::Store;
use serde_json::{json, Value};

const ORIGIN: &str = "node-a";
const EPOCH: u64 = 1;
const SHARD_COUNT: usize = 10;
const MAP_SIZE: usize = 2 * 1024 * 1024 * 1024;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn write_json(path: &Path, value: &Value) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    }
    let temporary = path.with_extension("json.tmp");
    fs::write(
        &temporary,
        serde_json::to_vec_pretty(value).map_err(|error| error.to_string())?,
    )
    .map_err(|error| error.to_string())?;
    fs::rename(&temporary, path).map_err(|error| error.to_string())
}

fn close_store(store: Store) {
    let env = store.env().clone();
    drop(store);
    env.prepare_for_closing().wait();
}

fn du_bytes(path: &Path) -> u64 {
    std::process::Command::new("du")
        .arg("-sb")
        .arg(path)
        .output()
        .ok()
        .and_then(|output| {
            String::from_utf8(output.stdout)
                .ok()
                .and_then(|text| text.split_whitespace().next()?.parse().ok())
        })
        .unwrap_or(0)
}

fn streamed_id_checksum(store: &Store, collection: &str) -> Result<(u64, String), String> {
    use sha2::{Digest, Sha256};
    let coll = store
        .collection(collection)
        .map_err(|error| error.to_string())?;
    let query = nonodb_core::FindQuery {
        filter: json!({}),
        projection: Some(json!({"_id": 1})),
        sort: Vec::new(),
        skip: 0,
        limit: None,
        comment: None,
        max_time_ms: None,
        hint: None,
    };
    let mut ids = Vec::new();
    coll.find_stream(&query, |doc| {
        if let Some(id) = doc.get("_id") {
            ids.push(match id {
                Value::String(value) => value.clone(),
                other => other.to_string(),
            });
        }
        Ok(())
    })
    .map_err(|error| error.to_string())?;
    ids.sort();
    let mut hasher = Sha256::new();
    for id in &ids {
        hasher.update(id.as_bytes());
        hasher.update(b"\n");
    }
    Ok((ids.len() as u64, format!("{:x}", hasher.finalize())))
}

fn snapshot(root: &Path) -> Result<Value, String> {
    let locations = discover_shards(root).map_err(|error| error.to_string())?;
    let mut shards = Vec::new();
    for location in locations {
        let store = Store::open_read_only(&location.path).map_err(|error| error.to_string())?;
        let head = store
            .replication_head()
            .map_err(|error| error.to_string())?;
        let applied = store.replication_applied(ORIGIN).unwrap_or(0);
        let epoch = store.replication_applied_epoch(ORIGIN).unwrap_or(0);
        let (rows, checksum) = streamed_id_checksum(&store, "docs")?;
        close_store(store);
        shards.push(json!({
            "relative": location.relative,
            "shard": location.shard,
            "head": head,
            "applied": applied,
            "epoch": epoch,
            "rows": rows,
            "id_sha256": checksum,
        }));
    }
    let total_rows: u64 = shards
        .iter()
        .filter_map(|shard| shard["rows"].as_u64())
        .sum();
    Ok(json!({"root": root.display().to_string(), "shards": shards, "total_rows": total_rows}))
}

fn divergence(left: &Value, right: &Value) -> Value {
    let left_shards = left["shards"].as_array().cloned().unwrap_or_default();
    let right_shards = right["shards"].as_array().cloned().unwrap_or_default();
    let mut rows = Vec::new();
    let mut diverged = 0u64;
    for (left, right) in left_shards.iter().zip(right_shards.iter()) {
        let same = left["relative"] == right["relative"]
            && left["rows"] == right["rows"]
            && left["id_sha256"] == right["id_sha256"];
        if !same {
            diverged += 1;
        }
        rows.push(json!({
            "shard": left["shard"],
            "source_rows": left["rows"],
            "replica_rows": right["rows"],
            "source_id_sha256": left["id_sha256"],
            "replica_id_sha256": right["id_sha256"],
            "equal": same,
        }));
    }
    json!({
        "shards_compared": left_shards.len().min(right_shards.len()),
        "diverged_shards": diverged,
        "equal": diverged == 0
            && left_shards.len() == right_shards.len()
            && left["total_rows"] == right["total_rows"],
        "source_total_rows": left["total_rows"],
        "replica_total_rows": right["total_rows"],
        "shards": rows,
    })
}

fn build(primary: &Path, rows: u64, chunk: usize) -> Result<(), String> {
    if primary.exists() {
        return Err(format!(
            "{} already exists; remove it before rebuilding",
            primary.display()
        ));
    }
    fs::create_dir_all(primary).map_err(|error| error.to_string())?;
    let started = Instant::now();
    let collection = ShardedCollection::create_with_replication(
        primary,
        "docs",
        ShardOptions {
            shards: SHARD_COUNT,
            map_size: MAP_SIZE,
            settings: Default::default(),
            key: ShardKey::Hash,
            timeseries: None,
            encryption: None,
        },
        ORIGIN,
        EPOCH,
    )
    .map_err(|error| error.to_string())?;
    let mut inserted = 0u64;
    while inserted < rows {
        let count = chunk.min((rows - inserted) as usize);
        let docs: Vec<Value> = (0..count)
            .map(|offset| {
                let index = inserted + offset as u64;
                json!({
                    "_id": format!("doc-{index:012}"),
                    "n": index,
                    "s": "t13a-small-doc",
                })
            })
            .collect();
        let ids = collection
            .insert_many(&docs)
            .map_err(|error| error.to_string())?;
        if ids.len() != count {
            return Err(format!("insert_many wrote {} of {count} ids", ids.len()));
        }
        inserted += count as u64;
        if inserted % 1_000_000 == 0 {
            eprintln!(
                "build inserted {inserted}/{rows} in {:.1}s",
                started.elapsed().as_secs_f64()
            );
        }
    }
    collection.close();
    let elapsed_ms = started.elapsed().as_millis() as u64;
    let snap = snapshot(primary)?;
    let report = json!({
        "phase": "build",
        "rows_requested": rows,
        "rows_inserted": inserted,
        "shards": SHARD_COUNT,
        "chunk": chunk,
        "origin": ORIGIN,
        "epoch": EPOCH,
        "insert_elapsed_ms": elapsed_ms,
        "primary_du_bytes": du_bytes(primary),
        "snapshot": snap,
    });
    write_json(&primary.join("t13a-build.json"), &report)?;
    println!(
        "build rows={inserted} elapsed_s={:.1} du_bytes={}",
        elapsed_ms as f64 / 1000.0,
        du_bytes(primary)
    );
    Ok(())
}

fn drill(
    primary: &Path,
    replica: &Path,
    out: &Path,
    tail_rows: u64,
    chunk: usize,
) -> Result<(), String> {
    fs::create_dir_all(out).map_err(|error| error.to_string())?;
    let mut artifact = json!({
        "task": "T13a",
        "version": 1,
        "generated_at_ms": now_ms(),
        "scope": "local second data root (offline per-shard replication path)",
        "origin": ORIGIN,
        "epoch": EPOCH,
        "shards": SHARD_COUNT,
        "map_size_bytes": MAP_SIZE,
        "primary": primary.display().to_string(),
        "replica": replica.display().to_string(),
    });

    let started = Instant::now();

    // 1. Status before the replica exists: lag is the full per-shard head.
    let lag_before =
        shard_lag(primary, replica, Some(ORIGIN)).map_err(|error| error.to_string())?;
    artifact["status_before"] = lag_before.to_json();
    write_json(&out.join("t13a-artifact.json"), &artifact)?;

    // 2. Real bootstrap sync (catalog first, full per-shard environments).
    let boot_started = Instant::now();
    let bootstrap = sync_shard_logs(primary, replica, Some(ORIGIN), EPOCH, 5000, true)
        .map_err(|error| error.to_string())?;
    let bootstrap_ms = boot_started.elapsed().as_millis() as u64;
    let lag_bootstrap =
        shard_lag(primary, replica, Some(ORIGIN)).map_err(|error| error.to_string())?;
    let source_20m = snapshot(primary)?;
    let replica_20m = snapshot(replica)?;
    let divergence_20m = divergence(&source_20m, &replica_20m);
    artifact["bootstrap_sync"] = json!({
        "report": bootstrap,
        "elapsed_ms": bootstrap_ms,
        "lag_after": lag_bootstrap.to_json(),
        "source_snapshot": source_20m,
        "replica_snapshot": replica_20m,
        "divergence": divergence_20m,
    });
    write_json(&out.join("t13a-artifact.json"), &artifact)?;
    println!(
        "bootstrap applied={} copied_shards={} max_lag_after={} diverged={} elapsed_s={:.1}",
        artifact["bootstrap_sync"]["report"]["applied_transactions"],
        artifact["bootstrap_sync"]["report"]["copied_shards"],
        lag_bootstrap.max_lag,
        divergence_20m["diverged_shards"],
        bootstrap_ms as f64 / 1000.0
    );

    // 3. Incremental tail through the real sharded insert path, then a
    //    deliberately interrupted apply that resumes from the persisted
    //    per-shard cursor.
    let tail_started = Instant::now();
    let collection = ShardedCollection::open_with_replication(primary, "docs", ORIGIN, EPOCH)
        .map_err(|error| error.to_string())?;
    let chunks = tail_rows.div_ceil(chunk as u64);
    for index in 0..chunks {
        let first = index * chunk as u64;
        let count = chunk.min((tail_rows - first) as usize);
        let docs: Vec<Value> = (0..count)
            .map(|offset| {
                let n = first + offset as u64;
                json!({"_id": format!("tail-{n:012}"), "n": n, "s": "t13a-tail"})
            })
            .collect();
        let request_id = format!("t13a-tail-{index:06}");
        let ids = collection
            .insert_many_idempotent(&docs, &request_id)
            .map_err(|error| error.to_string())?;
        if ids.len() != count {
            return Err(format!("tail insert wrote {} of {count} ids", ids.len()));
        }
    }
    collection.close();
    let tail_write_ms = tail_started.elapsed().as_millis() as u64;
    let lag_after_tail =
        shard_lag(primary, replica, Some(ORIGIN)).map_err(|error| error.to_string())?;

    // Interrupt: apply only the first 20 transactions of every shard.
    let mut partial = Vec::new();
    for location in discover_shards(primary).map_err(|error| error.to_string())? {
        let source = Store::open_read_only(&location.path).map_err(|error| error.to_string())?;
        let replica_path = replica.join(&location.relative);
        let target = Store::open_with_map_size(&replica_path, MAP_SIZE)
            .map_err(|error| error.to_string())?;
        let applied = target
            .replication_applied(ORIGIN)
            .map_err(|error| error.to_string())?;
        let txns = source
            .replication_after(applied, 20)
            .map_err(|error| error.to_string())?;
        let head = source
            .replication_head()
            .map_err(|error| error.to_string())?;
        close_store(target);
        close_store(source);
        let applied_now =
            apply_shard_txns_with_map_size(&replica_path, ORIGIN, EPOCH, &txns, MAP_SIZE)
                .map_err(|error| error.to_string())?;
        partial.push(json!({
            "relative": location.relative,
            "source_head_after_tail": head,
            "cursor_before": applied,
            "transactions_fetched": txns.len(),
            "transactions_applied": applied_now,
        }));
    }
    let lag_mid = shard_lag(primary, replica, Some(ORIGIN)).map_err(|error| error.to_string())?;

    // Resume: the normal sync must continue from the persisted cursor.
    let resume_started = Instant::now();
    let resume = sync_shard_logs(primary, replica, Some(ORIGIN), EPOCH, 5000, false)
        .map_err(|error| error.to_string())?;
    let resume_ms = resume_started.elapsed().as_millis() as u64;
    let lag_after_resume =
        shard_lag(primary, replica, Some(ORIGIN)).map_err(|error| error.to_string())?;
    let source_tail = snapshot(primary)?;
    let replica_tail = snapshot(replica)?;
    let divergence_tail = divergence(&source_tail, &replica_tail);
    artifact["incremental_and_resume"] = json!({
        "tail_rows": tail_rows,
        "tail_chunk": chunk,
        "tail_transactions_per_shard": chunks,
        "tail_write_ms": tail_write_ms,
        "lag_after_tail": lag_after_tail.to_json(),
        "partial_apply": partial,
        "lag_after_interrupt": lag_mid.to_json(),
        "resume_report": resume,
        "resume_ms": resume_ms,
        "lag_after_resume": lag_after_resume.to_json(),
        "source_snapshot": source_tail,
        "replica_snapshot": replica_tail,
        "divergence": divergence_tail,
    });
    write_json(&out.join("t13a-artifact.json"), &artifact)?;
    println!(
        "tail interrupt_max_lag={} resumed_applied={} max_lag_after={} diverged={}",
        lag_mid.max_lag,
        artifact["incremental_and_resume"]["resume_report"]["applied_transactions"],
        lag_after_resume.max_lag,
        divergence_tail["diverged_shards"]
    );

    // 4. ACK/prune: refusing without an ACK, then consuming per-shard ACKs.
    let refusal = match plan_shard_prune(primary, Some(ORIGIN), None, true) {
        Ok(plan) => json!({
            "unexpected": "planned without ACKs",
            "watermark": plan.watermark,
        }),
        Err(error) => error.to_json(),
    };
    let locations = discover_shards(primary).map_err(|error| error.to_string())?;
    let mut acks = Vec::new();
    for location in &locations {
        let store = Store::open(&location.path).map_err(|error| error.to_string())?;
        let head = store
            .replication_head()
            .map_err(|error| error.to_string())?;
        store
            .record_replica_ack(ORIGIN, "node-b", head)
            .map_err(|error| error.to_string())?;
        let stored = store
            .replica_acks(ORIGIN)
            .map_err(|error| error.to_string())?;
        close_store(store);
        acks.push(json!({"relative": location.relative, "ack_seq": head, "stored": stored}));
    }
    let plan =
        plan_shard_prune(primary, Some(ORIGIN), None, true).map_err(|error| error.to_string())?;
    let plan_json = json!({
        "require_acks": plan.require_acks,
        "watermark": plan.watermark,
        "shards": plan.shards.iter().map(|shard| json!({
            "relative": shard.location.relative,
            "applied": shard.applied,
            "acked": shard.acked,
            "safe_point": shard.safe_point,
        })).collect::<Vec<_>>(),
    });
    let prune_started = Instant::now();
    let prune =
        apply_shard_prune(primary, &plan, plan.watermark).map_err(|error| error.to_string())?;
    let prune_ms = prune_started.elapsed().as_millis() as u64;
    let lag_after_prune =
        shard_lag(primary, replica, Some(ORIGIN)).map_err(|error| error.to_string())?;
    let source_pruned = snapshot(primary)?;
    let replica_pruned = snapshot(replica)?;
    let divergence_pruned = divergence(&source_pruned, &replica_pruned);
    let noop_sync = sync_shard_logs(primary, replica, Some(ORIGIN), EPOCH, 5000, false)
        .map_err(|error| error.to_string())?;
    artifact["ack_and_prune"] = json!({
        "plan_without_acks": refusal,
        "acks_recorded": acks,
        "plan": plan_json,
        "prune_report": prune,
        "prune_ms": prune_ms,
        "lag_after_prune": lag_after_prune.to_json(),
        "source_snapshot": source_pruned,
        "replica_snapshot": replica_pruned,
        "divergence": divergence_pruned,
        "resync_after_prune_report": noop_sync,
    });
    write_json(&out.join("t13a-artifact.json"), &artifact)?;
    println!(
        "ack_prune watermark={} pruned={} max_lag_after={} diverged={} noop_applied={}",
        plan.watermark,
        artifact["ack_and_prune"]["prune_report"]["pruned_records"],
        lag_after_prune.max_lag,
        divergence_pruned["diverged_shards"],
        artifact["ack_and_prune"]["resync_after_prune_report"]["applied_transactions"]
    );

    // 5. Manual promotion sanity after every shard is caught up and pruned.
    let catalog = read_replica_catalog(replica).map_err(|error| error.to_string())?;
    let fencing = FencingProof {
        method: "manual_operator_t13a_offline".into(),
        peer_token_sha256: "t13a-no-remote-peer-configured".into(),
        fenced_at_ms: now_ms(),
    };
    let promotion = promote_replica(
        primary,
        replica,
        Some(ORIGIN),
        catalog.epoch,
        "node-b",
        Some(fencing),
    );
    let promotion_json = match promotion {
        Ok(report) => json!({"promoted": true, "report": report}),
        Err(error) => json!({"promoted": false, "error": error.to_string()}),
    };
    let catalog_after = read_replica_catalog(replica).map_err(|error| error.to_string())?;

    let verdict = json!({
        "max_lag_before": lag_before.max_lag,
        "bootstrap_elapsed_ms": bootstrap_ms,
        "bootstrap_max_lag_after": lag_bootstrap.max_lag,
        "diverged_shards_over_20m": divergence_20m["diverged_shards"],
        "equal_over_20m": divergence_20m["equal"],
        "source_total_rows_20m": divergence_20m["source_total_rows"],
        "replica_total_rows_20m": divergence_20m["replica_total_rows"],
        "tail_rows": tail_rows,
        "max_lag_at_interrupt": lag_mid.max_lag,
        "resume_applied_transactions": artifact["incremental_and_resume"]["resume_report"]["applied_transactions"],
        "max_lag_after_resume": lag_after_resume.max_lag,
        "diverged_shards_after_resume": divergence_tail["diverged_shards"],
        "prune_watermark": plan.watermark,
        "pruned_records": artifact["ack_and_prune"]["prune_report"]["pruned_records"],
        "max_lag_after_prune": lag_after_prune.max_lag,
        "diverged_shards_after_prune": divergence_pruned["diverged_shards"],
        "resync_after_prune_applied": artifact["ack_and_prune"]["resync_after_prune_report"]["applied_transactions"],
        "promoted": artifact_promoted(&promotion_json),
        "wall_ms": started.elapsed().as_millis() as u64,
    });
    artifact["promotion"] = json!({"attempt": promotion_json, "catalog_after": catalog_after});
    artifact["verdict"] = verdict.clone();
    artifact["disk"] = json!({
        "primary_du_bytes": du_bytes(primary),
        "replica_du_bytes": du_bytes(replica),
    });
    write_json(&out.join("t13a-artifact.json"), &artifact)?;
    write_json(&out.join("t13a-verdict.json"), &verdict)?;
    println!("{}", serde_json::to_string_pretty(&verdict).unwrap());
    Ok(())
}

fn artifact_promoted(promotion_json: &Value) -> Value {
    promotion_json
        .get("promoted")
        .cloned()
        .unwrap_or(Value::Bool(false))
}

fn main() -> Result<(), String> {
    let args: Vec<String> = std::env::args().collect();
    let action = args.get(1).map(String::as_str).unwrap_or("drill");
    match action {
        "build" => {
            let primary =
                PathBuf::from(args.get(2).ok_or("usage: build <primary> [rows] [chunk]")?);
            let rows: u64 = args
                .get(3)
                .map(|value| value.parse().map_err(|error| format!("rows: {error}")))
                .transpose()?
                .unwrap_or(20_000_000);
            let chunk: usize = args
                .get(4)
                .map(|value| value.parse().map_err(|error| format!("chunk: {error}")))
                .transpose()?
                .unwrap_or(2000);
            build(&primary, rows, chunk)
        }
        "snapshot" => {
            let root = PathBuf::from(args.get(2).ok_or("usage: snapshot <root> <out>")?);
            let out = PathBuf::from(args.get(3).ok_or("missing out file")?);
            let snap = snapshot(&root)?;
            write_json(&out, &snap)?;
            println!("{}", serde_json::to_string_pretty(&snap).unwrap());
            Ok(())
        }
        "drill" => {
            let primary = PathBuf::from(
                args.get(2)
                    .ok_or("usage: drill <primary> <replica> <out> [tail-rows]")?,
            );
            let replica = PathBuf::from(args.get(3).ok_or("missing replica root")?);
            let out = PathBuf::from(args.get(4).ok_or("missing out dir")?);
            let tail_rows: u64 = args
                .get(5)
                .map(|value| value.parse().map_err(|error| format!("tail: {error}")))
                .transpose()?
                .unwrap_or(100_000);
            let chunk: usize = args
                .get(6)
                .map(|value| value.parse().map_err(|error| format!("chunk: {error}")))
                .transpose()?
                .unwrap_or(2000);
            drill(&primary, &replica, &out, tail_rows, chunk)
        }
        other => Err(format!("unknown action: {other} (build|drill)")),
    }
}
