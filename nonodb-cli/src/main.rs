//! `nonodb-cli` - a simple administrative tool.
//!
//! On Unix, connections go through the UDS socket. On Windows, the CLI uses
//! plaintext HTTP over TCP (`NONODB_URL`). Backup/restore/inspect work on LMDB
//! files and do not require a running daemon (backup/inspect open the database
//! read-only).

use std::io::{BufRead, Read, Write};
#[cfg(not(unix))]
use std::net::TcpStream;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use nonodb_core::heed::types::Bytes;
use nonodb_core::heed::{CompactionOption, EnvFlags, EnvOpenOptions};
use nonodb_core::{archive, archive_age, backup_tree};
use serde_json::{json, Value};

mod branch;
mod docs;
mod gui;
mod help;
mod restore_tree;
mod shard_replication;

fn main() {
    if let Err(err) = run() {
        eprintln!("nonodb-cli: {err}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    strip_instance_flags(&mut args)?;
    strip_db_flag(&mut args)?;
    let Some(cmd) = args.first().map(String::as_str) else {
        help::usage();
        return Ok(());
    };
    if cmd == "help" {
        return match args.get(1).map(String::as_str) {
            None => {
                help::usage();
                Ok(())
            }
            Some("--search") => help::print_search(args.get(2).map(String::as_str).unwrap_or("")),
            Some(topic) => help::print_command(topic),
        };
    }
    if args
        .iter()
        .skip(1)
        .any(|arg| arg == "--help" || arg == "-h")
    {
        return help::print_command(cmd);
    }
    match cmd {
        "gui" => gui::run(&args[1..])?,
        "instances" => instances_cmd(&args[1..])?,
        "ping" => {
            let res = http_get("/healthz")?;
            println!("{}", serde_json::to_string_pretty(&res).unwrap());
        }
        "ready" => {
            let res = http_get("/readyz")?;
            println!("{}", serde_json::to_string_pretty(&res).unwrap());
        }
        "server" | "bind" | "binds" => {
            let res = http_get("/v1/server")?;
            println!("{}", serde_json::to_string_pretty(&res).unwrap());
        }
        "capabilities" => {
            let res = http_get("/v1/capabilities")?;
            println!("{}", serde_json::to_string_pretty(&res).unwrap());
        }
        "docs" => docs::run(&args[1..])?,
        "backup-keygen" => {
            let path = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli backup-keygen <identity-file>")?,
            );
            let (identity, recipient) = nonodb_core::backup_crypto::generate_keypair();
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options
                .open(&path)
                .map_err(|e| format!("create {}: {e}", path.display()))?;
            file.write_all(format!("{identity}\n").as_bytes())
                .map_err(|e| e.to_string())?;
            file.sync_all().map_err(|e| e.to_string())?;
            println!("{recipient}");
            eprintln!("identity: {}", path.display());
        }
        "shard-replication" | "shard_replication" => {
            shard_replication::run(&args[1..])?;
        }
        "replication" => {
            let action = args.get(1).map(String::as_str).unwrap_or("status");
            match action {
                "status" => {
                    let res = http_get("/v1/replication/status")?;
                    println!("{}", serde_json::to_string_pretty(&res).unwrap());
                }
                "primary" => {
                    let res = http_get("/v1/replication/primary")?;
                    println!("{}", serde_json::to_string_pretty(&res).unwrap());
                }
                "changes" => {
                    let after = args.get(2).map(String::as_str).unwrap_or("0");
                    let limit = args.get(3).map(String::as_str).unwrap_or("100");
                    let res = http_get(&format!(
                        "/v1/replication/changes?after={after}&limit={limit}"
                    ))?;
                    println!("{}", serde_json::to_string_pretty(&res).unwrap());
                }
                "prune" => {
                    let through: u64 = args
                        .get(2)
                        .ok_or("usage: nonodb-cli replication prune <through> [--require-acks]")?
                        .parse()
                        .map_err(|e| format!("through: {e}"))?;
                    let require_acks = args.iter().any(|arg| arg == "--require-acks");
                    let res = http_post(
                        "/v1/replication/prune",
                        &json!({ "through": through, "require_acks": require_acks }),
                    )?;
                    print_result(&res);
                }
                "acks" => {
                    let res = http_get("/v1/replication/acks")?;
                    println!("{}", serde_json::to_string_pretty(&res).unwrap());
                }
                "pair" | "add-replica" | "add_replica" | "enroll" => {
                    let name = args
                        .get(2)
                        .ok_or("usage: nonodb-cli replication add-replica <name> [databases]")?;
                    let databases = args
                        .get(3)
                        .map(|value| {
                            value
                                .split(',')
                                .map(str::trim)
                                .filter(|item| !item.is_empty())
                                .map(str::to_string)
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default();
                    let res = http_post(
                        "/v1/replication/pairings",
                        &json!({ "name": name, "databases": databases }),
                    )?;
                    if let Some(code) = res.pointer("/result/code").and_then(|v| v.as_str()) {
                        let join_url = http_get("/v1/replication/primary")
                            .ok()
                            .and_then(|value| {
                                value
                                    .pointer("/result/write_url")
                                    .and_then(|url| url.as_str())
                                    .map(str::to_string)
                            })
                            .unwrap_or_else(|| "<primary-api-url>".to_string());
                        println!("Pairing code: {code}");
                        println!("On the replica, run:");
                        println!("  nonodb-cli replication join {join_url} {code}");
                        println!("Use the daemon API URL (default port 7878, not GUI proxy 8787).");
                    } else {
                        print_result(&res);
                    }
                }
                "pairings" => {
                    let res = http_get("/v1/replication/pairings")?;
                    println!("{}", serde_json::to_string_pretty(&res).unwrap());
                }
                "revoke" => {
                    let code = args
                        .get(2)
                        .ok_or("usage: nonodb-cli replication revoke <pairing-code>")?;
                    let res =
                        http_request("DELETE", &format!("/v1/replication/pairings/{code}"), None)?;
                    print_result(&res);
                }
                "join" => {
                    let url = args
                        .get(2)
                        .ok_or("usage: nonodb-cli replication join <primary-url> [pairing-code]")?;
                    let code = match args.get(3) {
                        Some(code) => code.trim().to_string(),
                        None => {
                            eprintln!("Paste the 8-character pairing code shown on the primary:");
                            let mut code = String::new();
                            std::io::stdin()
                                .read_line(&mut code)
                                .map_err(|error| format!("read pairing code: {error}"))?;
                            code.trim().to_string()
                        }
                    };
                    if code.is_empty() {
                        return Err("pairing code is empty".into());
                    }
                    let res =
                        http_post("/v1/replication/join", &json!({ "url": url, "code": code }))?;
                    let body = res.get("result").unwrap_or(&res);
                    let source = body
                        .pointer("/source/source")
                        .and_then(Value::as_str)
                        .unwrap_or(url);
                    let databases = body
                        .pointer("/source/databases")
                        .and_then(Value::as_array)
                        .map(|items| {
                            items
                                .iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join(", ")
                        })
                        .filter(|value| !value.is_empty())
                        .unwrap_or_else(|| "default".to_string());
                    let node_id = body
                        .get("node_id")
                        .and_then(Value::as_str)
                        .unwrap_or("local");
                    println!("Connected to the cluster.");
                    println!("  node_id:   {node_id}");
                    println!("  source:    {source}");
                    println!("  databases: {databases}");
                    let deadline = Instant::now() + Duration::from_secs(10);
                    let mut connected = false;
                    let mut printed_status = false;
                    let mut last_error: Option<String> = None;
                    loop {
                        if let Ok(status) = http_get("/v1/replication/status") {
                            if let Some(result) = status.get("result") {
                                let role = result
                                    .get("role")
                                    .and_then(Value::as_str)
                                    .unwrap_or("replica");
                                let local_source = result
                                    .pointer("/replication/source")
                                    .and_then(Value::as_str)
                                    .unwrap_or(source);
                                if !printed_status {
                                    println!("  role:      {role}");
                                    println!("  pulling:   {local_source}");
                                    printed_status = true;
                                }
                                last_error = result
                                    .pointer("/replication/last_transport_error")
                                    .and_then(Value::as_str)
                                    .filter(|value| !value.is_empty())
                                    .map(str::to_string)
                                    .or_else(|| {
                                        result
                                            .pointer("/replication/last_apply_error")
                                            .and_then(Value::as_str)
                                            .filter(|value| !value.is_empty())
                                            .map(str::to_string)
                                    });
                                connected = result
                                    .pointer("/replication/promotion_ready")
                                    .and_then(Value::as_bool)
                                    .unwrap_or(false);
                                if connected {
                                    break;
                                }
                            }
                        }
                        if Instant::now() >= deadline {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(250));
                    }
                    if connected {
                        println!("Replication connected and caught up.");
                    } else {
                        println!("Join accepted; the first pull is still in progress.");
                        if let Some(error) = last_error {
                            println!("  last error: {error}");
                        }
                        println!("  Check with: nonodb-cli replication status");
                    }
                    println!("The primary GUI shows this replica after its first acknowledgement.");
                }
                "forget" | "remove" => {
                    let node = args
                        .get(2)
                        .ok_or("usage: nonodb-cli replication forget <node-id>")?;
                    let res =
                        http_request("DELETE", &format!("/v1/replication/acks/{node}"), None)?;
                    print_result(&res);
                }
                "pause" => {
                    let res = http_post("/v1/replication/pause", &json!({}))?;
                    print_result(&res);
                }
                "resume" => {
                    let res = http_post("/v1/replication/resume", &json!({}))?;
                    print_result(&res);
                }
                "disconnect" => {
                    let res = http_post("/v1/replication/disconnect", &json!({}))?;
                    print_result(&res);
                }
                "source" => {
                    let source = args.get(2).ok_or(
                        "usage: nonodb-cli replication source <url> [databases] [interval]",
                    )?;
                    let databases = args
                        .get(3)
                        .map(|value| {
                            value
                                .split(',')
                                .map(str::trim)
                                .filter(|item| !item.is_empty())
                                .map(str::to_string)
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default();
                    let interval = args
                        .get(4)
                        .map(|value| value.parse::<u64>())
                        .transpose()
                        .map_err(|error| format!("interval: {error}"))?
                        .unwrap_or(1);
                    let res = http_request(
                        "PUT",
                        "/v1/replication/source",
                        Some(&json!({
                            "source": source,
                            "databases": databases,
                            "interval_secs": interval,
                        })),
                    )?;
                    print_result(&res);
                }
                "promote" => {
                    let expected: u64 = args
                        .get(2)
                        .ok_or("usage: nonodb-cli replication promote <expected-epoch>")?
                        .parse()
                        .map_err(|e| format!("expected epoch: {e}"))?;
                    let force = args.iter().any(|arg| arg == "--force");
                    let res = http_post(
                        "/v1/replication/promote",
                        &json!({ "expected_epoch": expected, "force": force }),
                    )?;
                    print_result(&res);
                }
                "demote" => {
                    let expected: u64 = args
                        .get(2)
                        .ok_or("usage: nonodb-cli replication demote <expected-epoch> [replica|standby]")?
                        .parse()
                        .map_err(|e| format!("expected epoch: {e}"))?;
                    let role = args.get(3).map(String::as_str).unwrap_or("replica");
                    let successor = args.get(4).map(String::as_str);
                    let res = http_post(
                        "/v1/replication/demote",
                        &json!({
                            "expected_epoch": expected,
                            "role": role,
                            "successor": successor,
                        }),
                    )?;
                    print_result(&res);
                }
                other => return Err(format!("unknown replication action: {other}")),
            }
        }
        "databases" => {
            let action = args.get(1).map(String::as_str).unwrap_or("list");
            let payload = match action {
                "list" => json!({"op": "list_databases"}),
                "create" => json!({
                    "op": "create_database",
                    "name": args.get(2).ok_or("usage: nonodb-cli databases create <name>")?,
                }),
                "drop" => json!({
                    "op": "drop_database",
                    "name": args.get(2).ok_or("usage: nonodb-cli databases drop <name>")?,
                }),
                other => return Err(format!("unknown action databases: {other}")),
            };
            let res = http_post("/v1/exec", &payload)?;
            print_result(&res);
        }
        "exec" => {
            let raw = args.get(1).ok_or("usage: nonodb-cli exec '<json>'")?;
            let payload: Value = serde_json::from_str(raw).map_err(|e| e.to_string())?;
            let (status, res) = http_request_response("POST", "/v1/exec", Some(&payload))?;
            println!("{}", serde_json::to_string_pretty(&res).unwrap());
            if !status.contains(" 200 ") && !status.contains(" 201 ") {
                std::process::exit(1);
            }
        }
        "quota" => quota_cmd(&args[1..])?,
        "collections" => {
            let res = http_post("/v1/exec", &json!({"op": "list_collections"}))?;
            print_result(&res);
        }
        "create-collection" | "create_collection" => create_collection_cmd(&args[1..])?,
        "get-collection-columnar" | "get_collection_columnar" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli get-collection-columnar <collection>")?;
            let res = http_post(
                "/v1/exec",
                &json!({"op": "get_collection_columnar", "coll": coll}),
            )?;
            print_result(&res);
        }
        "set-collection-columnar" | "set_collection_columnar" => {
            set_collection_columnar_cmd(&args[1..])?
        }
        "get-collection-timeseries" | "get_collection_timeseries" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli get-collection-timeseries <collection>")?;
            let res = http_post(
                "/v1/exec",
                &json!({"op": "get_collection_timeseries", "coll": coll}),
            )?;
            print_result(&res);
        }
        "set-collection-timeseries" | "set_collection_timeseries" => {
            set_collection_timeseries_cmd(&args[1..])?
        }
        "count" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli count <collection> [filter-json]")?;
            let filter = parse_json_arg(args.get(2))?;
            let res = http_post(
                "/v1/exec",
                &json!({"op": "count", "coll": coll, "filter": filter}),
            )?;
            print_result(&res);
        }
        "find" => {
            let coll = args.get(1).ok_or(
                "usage: nonodb-cli find <collection> [filter-json] [--sort field:asc] [--limit N]",
            )?;
            let mut i = 2;
            let filter = if args.get(2).is_some_and(|s| !s.starts_with("--")) {
                i = 3;
                parse_json_arg(args.get(2))?
            } else {
                json!({})
            };
            let mut sort = Vec::new();
            let mut limit = 100usize;
            let mut skip = 0usize;
            while i < args.len() {
                match args[i].as_str() {
                    "--sort" => {
                        let spec = args.get(i + 1).ok_or("--sort requires field:asc|desc")?;
                        let (field, dir) = spec.split_once(':').unwrap_or((spec, "asc"));
                        sort.push(json!([
                            field,
                            if dir.eq_ignore_ascii_case("desc") {
                                -1
                            } else {
                                1
                            }
                        ]));
                        i += 2;
                    }
                    "--limit" => {
                        limit = args
                            .get(i + 1)
                            .ok_or("--limit requires number")?
                            .parse()
                            .map_err(|e| format!("limit: {e}"))?;
                        i += 2;
                    }
                    "--skip" => {
                        skip = args
                            .get(i + 1)
                            .ok_or("--skip requires number")?
                            .parse()
                            .map_err(|e| format!("skip: {e}"))?;
                        i += 2;
                    }
                    other => return Err(format!("unknown option: {other}")),
                }
            }
            let res = http_post(
                "/v1/exec",
                &json!({
                    "op": "find", "coll": coll, "filter": filter,
                    "sort": sort, "skip": skip, "limit": limit,
                }),
            )?;
            print_result(&res);
        }
        "indexes" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli indexes <collection>")?;
            let res = http_post("/v1/exec", &json!({"op": "list_indexes", "coll": coll}))?;
            print_result(&res);
        }
        "reindex" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli reindex <collection>")?;
            let res = http_post("/v1/exec", &json!({"op": "reindex", "coll": coll}))?;
            print_result(&res);
        }
        "map" => {
            let res = http_post("/v1/exec", &json!({"op": "map_info"}))?;
            print_result(&res);
        }
        "sync" => {
            let res = http_post("/v1/exec", &json!({"op": "sync"}))?;
            print_result(&res);
        }
        "search-all" => search_all_cmd(&args[1..])?,
        "webhooks" => webhooks_cmd(&args[1..])?,
        "streams" | "stream" => streams_cmd(&args[1..])?,
        "events" => {
            if args.get(1).map(String::as_str) == Some("tail") {
                return events_tail(&args[2..]);
            }
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli events <collection> [on|off] [field...]")?;
            let res = match args.get(2).map(String::as_str) {
                None => http_post(
                    "/v1/exec",
                    &json!({"op": "get_collection_events", "coll": coll}),
                )?,
                Some(state @ ("on" | "off")) => {
                    let fields = args[3..].to_vec();
                    http_post(
                        "/v1/exec",
                        &json!({
                            "op": "set_collection_events",
                            "coll": coll,
                            "enabled": state == "on",
                            "fields": fields,
                        }),
                    )?
                }
                Some(other) => return Err(format!("unknown stan `{other}`; use `on` or `off`")),
            };
            print_result(&res);
        }
        "subscriptions" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli subscriptions <collection>")?;
            let res = http_post(
                "/v1/exec",
                &json!({"op": "list_subscriptions", "coll": coll}),
            )?;
            print_result(&res);
        }
        "subscribe" => subscribe_cmd(&args[1..])?,
        "subscription-ping" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli subscription-ping <collection> <name> [seconds]")?;
            let name = args
                .get(2)
                .ok_or("usage: nonodb-cli subscription-ping <collection> <name> [seconds]")?;
            let mut payload = json!({
                "op": "renew_subscription",
                "coll": coll,
                "name": name,
            });
            if let Some(raw) = args.get(3) {
                let lease: u64 = raw.parse().map_err(|e| format!("seconds: {e}"))?;
                payload["lease_seconds"] = json!(lease);
            }
            let res = http_post("/v1/exec", &payload)?;
            print_result(&res);
        }
        "unsubscribe" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli unsubscribe <collection> <name>")?;
            let name = args
                .get(2)
                .ok_or("usage: nonodb-cli unsubscribe <collection> <name>")?;
            let res = http_post(
                "/v1/exec",
                &json!({"op": "delete_subscription", "coll": coll, "name": name}),
            )?;
            print_result(&res);
        }
        "history" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli history <collection> [max_versions]")?;
            let res = if let Some(raw) = args.get(2) {
                let max_versions: usize = raw.parse().map_err(|e| format!("max_versions: {e}"))?;
                http_post(
                    "/v1/exec",
                    &json!({
                        "op": "set_collection_history",
                        "coll": coll,
                        "max_versions": max_versions,
                    }),
                )?
            } else {
                http_post(
                    "/v1/exec",
                    &json!({"op": "get_collection_history", "coll": coll}),
                )?
            };
            print_result(&res);
        }
        "sql" => sql_cmd(&args[1..])?,
        "shell" => sql_shell()?,
        "auth" => auth_cmd(&args[1..])?,
        "resize" => {
            let raw = args
                .get(1)
                .ok_or("usage: nonodb-cli resize <size, np. 4GiB>")?;
            let size =
                nonodb_core::parse_size(raw).ok_or_else(|| format!("invalid size: {raw}"))?;
            let res = http_post("/v1/exec", &json!({"op": "resize_map", "size": size}))?;
            print_result(&res);
        }
        "branch" => branch::run(&args[1..])?,
        "backup" => {
            let data = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli backup <data-dir> <out-dir>")?,
            );
            let out = PathBuf::from(
                args.get(2)
                    .ok_or("usage: nonodb-cli backup <data-dir> <out-dir>")?,
            );
            let with_sidecars = !args.iter().any(|arg| arg == "--without-search-sidecars");
            let compression = parse_backup_compression(&args)?;
            let encryption = parse_backup_encryption(&args)?;
            let collection = parse_backup_collection(&args)?;
            let budget = parse_backup_budget(&args)?;
            let db = explicit_db_filter();
            if budget.is_set() && compression.as_deref() != Some("zstd") {
                return Err("--max-bytes/--max-seconds require --compression zstd".into());
            }
            if encryption.is_some() && compression.as_deref() != Some("zstd") {
                return Err(
                    "--encrypt requires --compression zstd (one age-encrypted archive)".into(),
                );
            }
            // A database directory that owns nested sharded collections is a
            // mixed root, not a legacy single-store backup: its documents live
            // in `<collection>/shard-*/data.mdb`, so the legacy `data.mdb`
            // copy would silently omit every shard.
            let database_owns_shards = data.join("data.mdb").is_file()
                && backup_tree::nested_sharded_dirs(&data)
                    .map(|nested| !nested.is_empty())
                    .unwrap_or(false);
            if data.join("data.mdb").is_file() && !database_owns_shards {
                if compression.is_some() || collection.is_some() || db.is_some() {
                    return Err(
                        "--compression/--db/--collection require a whole data root, not one database"
                            .into(),
                    );
                }
                let source = database_dir(&data)?;
                backup(&source, &out, with_sidecars)?;
                let manifest = nonodb_core::BackupManifest::from_backup(&out, &source)
                    .map_err(|e| e.to_string())?;
                nonodb_core::verify::write_manifest(&out, &manifest).map_err(|e| e.to_string())?;
                nonodb_core::backup_info::write(&out, &manifest).map_err(|e| e.to_string())?;
                eprintln!(
                    "manifest: {} (sha256 {})",
                    out.join(nonodb_core::MANIFEST_FILE).display(),
                    manifest.sha256
                );
            } else if compression.as_deref() == Some("zstd") {
                let filters = backup_tree::Filters { db, collection };
                let started = Instant::now();
                let parent = out.parent().unwrap_or_else(|| Path::new("."));
                std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
                if let Some(key) = &encryption {
                    ensure_key_outside(&data, parent, key)?;
                }
                let stamp = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0);
                let tree = parent.join(format!(".backup-tree-{}-{stamp}", std::process::id()));
                let plain_archive = if encryption.is_some() {
                    parent.join(format!(
                        ".backup-archive-{}-{stamp}.tmp",
                        std::process::id()
                    ))
                } else {
                    out.clone()
                };
                let result = (|| -> Result<(), String> {
                    let manifest =
                        backup_tree::run_filtered(&data, &tree, with_sidecars, &filters)?;
                    let report =
                        backup_tree::tree_report(&data, &manifest, &tree, started.elapsed());
                    archive::create(&tree, &plain_archive, report, &budget)?;
                    let mut archive_report = archive::read_report(&plain_archive)?;
                    if let Some(key) = &encryption {
                        archive_report =
                            archive_age::encrypt(&plain_archive, &out, key, archive_report)?;
                        let _ = std::fs::remove_file(&plain_archive);
                        if let Ok(meta) = std::fs::metadata(&out) {
                            archive_report["archive_size_bytes"] = json!(meta.len());
                        }
                    }
                    let sidecar = archive::report_path(&out);
                    write_json_file(&sidecar, &archive_report)?;
                    eprintln!(
                        "archive: {} ({} bytes, {:.2}x, {}, backup {:.1}s, archive {:.1}s)",
                        out.display(),
                        archive_report["archive_size_bytes"].as_u64().unwrap_or(0),
                        archive_report["uncompressed_bytes"].as_f64().unwrap_or(0.0)
                            / archive_report["archive_size_bytes"].as_f64().unwrap_or(1.0),
                        if encryption.is_some() {
                            "age-encrypted, key outside archive"
                        } else {
                            "unencrypted"
                        },
                        archive_report["backup_wall_seconds"]
                            .as_f64()
                            .unwrap_or(0.0),
                        archive_report["archive_wall_seconds"]
                            .as_f64()
                            .unwrap_or(0.0),
                    );
                    if budget.is_set() {
                        let block = &archive_report["budget"];
                        eprintln!(
                            "budget: archive {} bytes (limit {}), wall {:.1}s (limit {}) -> {}",
                            block["archive_size_bytes"].as_u64().unwrap_or(0),
                            block["max_archive_bytes"]
                                .as_u64()
                                .map(|limit| format!("{limit} bytes"))
                                .unwrap_or_else(|| "none".into()),
                            block["total_wall_seconds"].as_f64().unwrap_or(0.0),
                            block["max_seconds"]
                                .as_f64()
                                .map(|limit| format!("{limit:.0}s"))
                                .unwrap_or_else(|| "none".into()),
                            if block["within_budget"].as_bool().unwrap_or(true) {
                                "within budget"
                            } else {
                                "OVER BUDGET"
                            },
                        );
                    }
                    archive::check_budget(&archive_report, &budget)?;
                    Ok(())
                })();
                let _ = std::fs::remove_dir_all(&tree);
                result?;
            } else if compression.is_some() {
                return Err(format!(
                    "unsupported compression `{}` (use zstd)",
                    compression.as_deref().unwrap_or("")
                ));
            } else {
                let filters = backup_tree::Filters { db, collection };
                let started = Instant::now();
                let manifest = backup_tree::run_filtered(&data, &out, with_sidecars, &filters)?;
                let report = backup_tree::tree_report(&data, &manifest, &out, started.elapsed());
                write_json_file(&out.join("backup-report.json"), &report)?;
            }
        }
        "seg" => seg_cmd(&args[1..])?,
        "compact" => {
            let data = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli compact <data-dir> [--db <name>] [--force]")?,
            );
            compact_target(&data, args.iter().any(|arg| arg == "--force"))?;
        }
        "export" => export_cmd(&args[1..])?,
        "migrate-collection" | "migrate_collection" => migrate_collection_cmd(&args[1..])?,
        "backup-all" => {
            let data = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli backup-all <data-root> <out-dir>")?,
            );
            let out = PathBuf::from(
                args.get(2)
                    .ok_or("usage: nonodb-cli backup-all <data-root> <out-dir>")?,
            );
            let with_sidecars = !args.iter().any(|arg| arg == "--without-search-sidecars");
            backup_all(&data, &out, with_sidecars)?;
        }
        "restore-all" => {
            if args.iter().any(|arg| {
                arg == "--to"
                    || arg.starts_with("--to=")
                    || arg == "--wal"
                    || arg.starts_with("--wal=")
            }) {
                return Err(
                    "--to/--wal are only supported by the single-database restore command".into(),
                );
            }
            let backup = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli restore-all <backup-dir> <data-root> [--force] [--verify] [--repair]")?,
            );
            let data = PathBuf::from(
                args.get(2)
                    .ok_or("usage: nonodb-cli restore-all <backup-dir> <data-root> [--force] [--verify] [--repair]")?,
            );
            let force = args.iter().any(|a| a == "--force");
            let verify = args.iter().any(|a| a == "--verify");
            let repair = args.iter().any(|a| a == "--repair");
            restore_all(&backup, &data, force, verify, repair)?;
        }
        "shard-repair" | "shard_repair" => {
            let data = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli shard-repair <data-root> <collection> [--json]")?,
            );
            let name = args
                .get(2)
                .ok_or("usage: nonodb-cli shard-repair <data-root> <collection> [--json]")?;
            let report = nonodb_core::shard::repair_catalog_layout(&data, name)
                .map_err(|e| e.to_string())?;
            if args.iter().any(|arg| arg == "--json") {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report.to_value()).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "shard-repair: {} catalog v{} -> v{}, {}/{} shards present, temp files {}, repaired={}",
                    report.name,
                    report.catalog_version_before,
                    report.catalog_version_after,
                    report.shards_present,
                    report.shards_recorded,
                    report.removed_temp_files,
                    report.repaired
                );
            }
        }
        "shard-restore" | "shard_restore" => {
            let data = PathBuf::from(args.get(1).ok_or(
                "usage: nonodb-cli shard-restore <data-root> <collection> <shard> <backup-shard-dir> [--json]",
            )?);
            let name = args.get(2).ok_or(
                "usage: nonodb-cli shard-restore <data-root> <collection> <shard> <backup-shard-dir> [--json]",
            )?;
            let shard: usize = args
                .get(3)
                .ok_or(
                    "usage: nonodb-cli shard-restore <data-root> <collection> <shard> <backup-shard-dir> [--json]",
                )?
                .parse()
                .map_err(|_| "shard must be a non-negative integer".to_string())?;
            let backup = PathBuf::from(args.get(4).ok_or(
                "usage: nonodb-cli shard-restore <data-root> <collection> <shard> <backup-shard-dir> [--json]",
            )?);
            let report = nonodb_core::shard::restore_shard_from(&data, name, shard, &backup)
                .map_err(|e| e.to_string())?;
            if args.iter().any(|arg| arg == "--json") {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report.to_value()).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "shard-restore: {}/{name} shard {shard} {} docs, sha256 {}, key-range {}, state {} -> {}, catalog v{} -> v{}",
                    data.display(),
                    report.documents,
                    report.sha256,
                    report.key_range_checksum,
                    report.state_before,
                    report.state_after,
                    report.catalog_version_before,
                    report.catalog_version_after
                );
            }
        }
        "shard-add" | "shard_add" => {
            let data = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli shard-add <data-root> <collection> [--json]")?,
            );
            let name = args
                .get(2)
                .ok_or("usage: nonodb-cli shard-add <data-root> <collection> [--json]")?;
            print_reshard_report(
                &nonodb_core::shard::add_shard(&data, name).map_err(|e| e.to_string())?,
                args.iter().any(|arg| arg == "--json"),
            )?;
        }
        "shard-resume" | "shard_resume" => {
            let data = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli shard-resume <data-root> <collection> [--json]")?,
            );
            let name = args
                .get(2)
                .ok_or("usage: nonodb-cli shard-resume <data-root> <collection> [--json]")?;
            print_reshard_report(
                &nonodb_core::shard::resume_reshard(&data, name).map_err(|e| e.to_string())?,
                args.iter().any(|arg| arg == "--json"),
            )?;
        }
        "shard-rollback" | "shard_rollback" => {
            let data = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli shard-rollback <data-root> <collection> [--json]")?,
            );
            let name = args
                .get(2)
                .ok_or("usage: nonodb-cli shard-rollback <data-root> <collection> [--json]")?;
            print_reshard_report(
                &nonodb_core::shard::rollback_reshard(&data, name).map_err(|e| e.to_string())?,
                args.iter().any(|arg| arg == "--json"),
            )?;
        }
        "catalog-history" | "catalog_history" => {
            let data = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli catalog-history <data-root> <collection> [--json]")?,
            );
            let name = args
                .get(2)
                .ok_or("usage: nonodb-cli catalog-history <data-root> <collection> [--json]")?;
            let report =
                nonodb_core::shard::catalog_history(&data, name).map_err(|e| e.to_string())?;
            if args.iter().any(|arg| arg == "--json") {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report.to_value()).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "catalog-history: {}/{name} v{} ({} of at most {} retained)",
                    data.display(),
                    report.current_version,
                    report.retained,
                    report.limit
                );
                for entry in &report.entries {
                    println!(
                        "  v{} {} shards={} epoch={} sha256={}",
                        entry.version,
                        entry.reason,
                        entry.shards,
                        entry.routing_epoch,
                        entry.checksum
                    );
                }
                if let Some(marker) = &report.last_rollback {
                    println!(
                        "  last rollback: v{} -> v{} (restored v{})",
                        marker.from_version, marker.to_version, marker.restored_from_version
                    );
                }
            }
        }
        "catalog-rollback" | "catalog_rollback" => {
            let data = PathBuf::from(args.get(1).ok_or(
                "usage: nonodb-cli catalog-rollback <data-root> <collection> [--version N] [--json]",
            )?);
            let name = args.get(2).ok_or(
                "usage: nonodb-cli catalog-rollback <data-root> <collection> [--version N] [--json]",
            )?;
            let version = match args.iter().position(|arg| arg == "--version") {
                Some(index) => Some(
                    args.get(index + 1)
                        .ok_or("--version needs a catalog version number")?
                        .parse::<u64>()
                        .map_err(|_| "--version must be a non-negative integer".to_string())?,
                ),
                None => None,
            };
            let report = nonodb_core::shard::catalog_rollback(&data, name, version)
                .map_err(|e| e.to_string())?;
            if args.iter().any(|arg| arg == "--json") {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report.to_value()).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "catalog-rollback: {}/{name} restored v{} as catalog v{} ({} -> {} shards), 0 shard files written",
                    data.display(),
                    report.restored_from_version,
                    report.catalog_version_after,
                    report.shards_before,
                    report.shards_after
                );
                for shard in &report.orphan_shards {
                    println!(
                        "  orphan shard {} ({} rows) left in place: {} — run shard-rollback to move its documents back",
                        shard.shard, shard.rows, shard.path
                    );
                }
            }
        }
        "verify" | "repair" => {
            let data = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli verify <data-dir> [--json]")?,
            );
            let source = database_dir(&data)?;
            let report = nonodb_core::verify_data_dir(&source).map_err(|e| e.to_string())?;
            if args.iter().any(|a| a == "--json") {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
                );
            } else {
                print_report(&report);
            }
        }
        "verify-backup" => {
            let backup = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli verify-backup <backup-dir> [--json]")?,
            );
            verify_backup_cmd(&backup, args.iter().any(|a| a == "--json"))?;
        }
        "inspect" => {
            let data = PathBuf::from(
                args.get(1)
                    .ok_or("usage: nonodb-cli inspect <data-dir> [collection]")?,
            );
            inspect(&data, args.get(2).map(String::as_str))?;
        }
        "restore" => restore_cmd(&args[1..])?,
        "-h" | "--help" => {
            help::usage();
        }
        other => return Err(format!("unknown command: {other}; run `nonodb-cli help`")),
    }
    Ok(())
}

fn print_reshard_report(
    report: &nonodb_core::shard::ReshardReport,
    as_json: bool,
) -> Result<(), String> {
    if as_json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report.to_value()).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "{}: {} catalog v{} -> v{}, shards {} -> {}, moved {}, routing epoch {} -> {}, state={}",
            report.name,
            report.operation,
            report.catalog_version_before,
            report.catalog_version_after,
            report.shards_before,
            report.shards_after,
            report.moved_documents,
            report.routing_epoch_before,
            report.routing_epoch_after,
            report.state
        );
    }
    Ok(())
}

fn quota_cmd(args: &[String]) -> Result<(), String> {
    let action = args.first().map(String::as_str).unwrap_or("show");
    match action {
        "show" | "get" => {
            let res = http_post("/v1/exec", &json!({"op": "get_quota"}))?;
            print_result(&res);
        }
        "reset" => {
            let res = http_post(
                "/v1/exec",
                &json!({
                    "op": "set_quota",
                    "limits": {
                        "data_bytes": null,
                        "index_bytes": null,
                        "history_bytes": null,
                        "sidecar_bytes": null,
                    },
                }),
            )?;
            print_result(&res);
        }
        "set" => {
            let current = http_post("/v1/exec", &json!({"op": "get_quota"}))?;
            let mut limits = current
                .pointer("/result/limits")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            let mut i = 1;
            while i < args.len() {
                let (key, raw) = match args[i].as_str() {
                    "--data" => ("data_bytes", args.get(i + 1)),
                    "--index" => ("index_bytes", args.get(i + 1)),
                    "--history" => ("history_bytes", args.get(i + 1)),
                    "--sidecar" => ("sidecar_bytes", args.get(i + 1)),
                    other => return Err(format!("unknown option quota: {other}")),
                };
                let raw = raw.ok_or_else(|| format!("{} requires sizeu", args[i]))?;
                if raw.eq_ignore_ascii_case("unlimited") {
                    limits.remove(key);
                } else {
                    let value = nonodb_core::parse_size(raw)
                        .ok_or_else(|| format!("invalid size: {raw}"))?;
                    if value == 0 {
                        limits.remove(key);
                    } else {
                        limits.insert(key.to_string(), json!(value));
                    }
                }
                i += 2;
            }
            let res = http_post(
                "/v1/exec",
                &json!({"op": "set_quota", "limits": Value::Object(limits)}),
            )?;
            print_result(&res);
        }
        other => return Err(format!("unknown action quota: {other}")),
    }
    Ok(())
}

pub(crate) fn print_report(report: &nonodb_core::VerificationReport) {
    println!("verified: {}", report.path);
    println!("schema: {}", report.schema_version);
    println!("collections: {}", report.collections.len());
    println!("documents: {}", report.documents);
    println!("document bytes: {}", report.bytes);
    println!(
        "secondary index entries: {}",
        report.secondary_index_entries
    );
    println!("text indexes: {}", report.text_indexes);
    println!("fuzzy indexes: {}", report.fuzzy_indexes);
    println!("history entries: {}", report.history_entries);
    println!("ttl entries: {}", report.ttl_entries);
    for (name, coll) in &report.collections {
        println!(
            "  {name}: {} docs, {} bytes, {} secondary, {} text, {} fuzzy",
            coll.documents,
            coll.bytes,
            coll.indexes.len(),
            coll.text_indexes.len(),
            coll.fuzzy_indexes.len()
        );
    }
    for (name, sharded) in &report.sharded {
        println!(
            "  {name}: sharded {} v{}, {} shards, {} docs, catalog {}",
            sharded.collection,
            sharded.catalog_version,
            sharded.shards.len(),
            sharded.documents,
            sharded.catalog_sha256
        );
        for shard in &sharded.shards {
            println!(
                "    shard {}: {} docs, {} bytes, sha256 {}",
                shard.path, shard.documents, shard.bytes, shard.sha256
            );
        }
    }
}

fn subscribe_cmd(args: &[String]) -> Result<(), String> {
    let coll = args
        .first()
        .ok_or("usage: nonodb-cli subscribe <collection> <name> [options]")?;
    let name = args
        .get(1)
        .ok_or("usage: nonodb-cli subscribe <collection> <name> [options]")?;
    let mut filter = json!({});
    let mut count = None;
    let mut ops = Vec::new();
    let mut once = false;
    let mut event_type = None;
    let mut lease_seconds: Option<u64> = None;
    let mut i = 2;
    while i < args.len() {
        match args[i].as_str() {
            "--filter" => {
                filter = serde_json::from_str(args.get(i + 1).ok_or("--filter requires JSON")?)
                    .map_err(|e| e.to_string())?;
                i += 2;
            }
            "--count" => {
                count = Some(
                    serde_json::from_str(args.get(i + 1).ok_or("--count requires JSON")?)
                        .map_err(|e| e.to_string())?,
                );
                i += 2;
            }
            "--ops" => {
                ops = args
                    .get(i + 1)
                    .ok_or("--ops requires list insert,update,delete")?
                    .split(',')
                    .filter(|part| !part.is_empty())
                    .map(str::to_string)
                    .collect();
                i += 2;
            }
            "--once" => {
                once = true;
                i += 1;
            }
            "--type" => {
                event_type = Some(args.get(i + 1).ok_or("--type requires name")?.clone());
                i += 2;
            }
            "--lease" => {
                let raw = args.get(i + 1).ok_or("--lease requires seconds")?;
                lease_seconds = Some(raw.parse::<u64>().map_err(|e| format!("lease: {e}"))?);
                i += 2;
            }
            other => return Err(format!("unknown option: {other}")),
        }
    }
    let mut payload = json!({
        "op": "create_subscription",
        "coll": coll,
        "name": name,
        "filter": filter,
        "ops": ops,
        "once": once,
    });
    if let Some(count) = count {
        payload["count"] = count;
    }
    if let Some(event_type) = event_type {
        payload["event_type"] = json!(event_type);
    }
    if let Some(lease_seconds) = lease_seconds {
        payload["lease_seconds"] = json!(lease_seconds);
    }
    let res = http_post("/v1/exec", &payload)?;
    print_result(&res);
    Ok(())
}

fn search_all_cmd(args: &[String]) -> Result<(), String> {
    let coll = args
        .first()
        .ok_or("usage: nonodb-cli search-all <collection> [options]")?;
    let mut payload = json!({"op": "search_all", "coll": coll, "mode": "lexical"});
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--mode" => {
                payload["mode"] = json!(args.get(i + 1).ok_or("--mode requires value")?);
                i += 2;
            }
            "--query" => {
                payload["query"] = json!(args.get(i + 1).ok_or("--query requires tekstu")?);
                i += 2;
            }
            "--fields" => {
                payload["fields"] = json!(args
                    .get(i + 1)
                    .ok_or("--fields requires list fields")?
                    .split(',')
                    .filter(|field| !field.is_empty())
                    .collect::<Vec<_>>());
                i += 2;
            }
            "--vector" => {
                payload["vector"] =
                    serde_json::from_str(args.get(i + 1).ok_or("--vector requires JSON")?)
                        .map_err(|e| e.to_string())?;
                i += 2;
            }
            "--vector-field" => {
                payload["vector_field"] =
                    json!(args.get(i + 1).ok_or("--vector-field requires fields")?);
                i += 2;
            }
            "--filter" => {
                payload["filter"] =
                    serde_json::from_str(args.get(i + 1).ok_or("--filter requires JSON")?)
                        .map_err(|e| e.to_string())?;
                i += 2;
            }
            "--skip" => {
                payload["skip"] = json!(args
                    .get(i + 1)
                    .ok_or("--skip requires number")?
                    .parse::<usize>()
                    .map_err(|e| e.to_string())?);
                i += 2;
            }
            "--limit" => {
                payload["limit"] = json!(args
                    .get(i + 1)
                    .ok_or("--limit requires number")?
                    .parse::<usize>()
                    .map_err(|e| e.to_string())?);
                i += 2;
            }
            "--max-distance" => {
                payload["max_distance"] = json!(args
                    .get(i + 1)
                    .ok_or("--max-distance requires number")?
                    .parse::<usize>()
                    .map_err(|e| e.to_string())?);
                i += 2;
            }
            "--rrf-k" => {
                payload["rrf_k"] = json!(args
                    .get(i + 1)
                    .ok_or("--rrf-k requires number")?
                    .parse::<usize>()
                    .map_err(|e| e.to_string())?);
                i += 2;
            }
            other => return Err(format!("unknown option: {other}")),
        }
    }
    let res = http_post("/v1/exec", &payload)?;
    print_result(&res);
    Ok(())
}

fn streams_cmd(args: &[String]) -> Result<(), String> {
    let action = args.first().map(String::as_str).unwrap_or("list");
    match action {
        "list" => {
            let res = http_post("/v1/exec", &json!({"op": "list_streams"}))?;
            let streams = res
                .pointer("/result/streams")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if streams.is_empty() {
                println!("no streams");
                return Ok(());
            }
            for stream in streams {
                let name = stream
                    .get("stream")
                    .or_else(|| stream.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("?");
                let coll = stream.get("coll").and_then(Value::as_str).unwrap_or("?");
                let head = stream.get("head_seq").and_then(Value::as_u64).unwrap_or(0);
                let retention = stream
                    .get("retention")
                    .filter(|value| !value.as_object().is_some_and(|object| object.is_empty()))
                    .map(|value| format!(" retention={value}"))
                    .unwrap_or_default();
                println!("{name}  coll={coll}  head={head}{retention}");
            }
        }
        "create" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli streams create <coll> [--max-events N] [--max-age-ms N] [--min-seq-keep N]")?;
            let mut payload = json!({"op": "create_stream", "coll": coll});
            let mut retention = serde_json::Map::new();
            let mut i = 2;
            while i < args.len() {
                let key = match args[i].as_str() {
                    "--max-events" => "max_events",
                    "--max-age-ms" => "max_age_ms",
                    "--min-seq-keep" => "min_seq_keep",
                    other => return Err(format!("unknown option: {other}")),
                };
                let value: u64 = args
                    .get(i + 1)
                    .ok_or_else(|| format!("{key} requires number"))?
                    .parse()
                    .map_err(|e| format!("{key}: {e}"))?;
                retention.insert(key.to_string(), json!(value));
                i += 2;
            }
            if !retention.is_empty() {
                payload["retention"] = Value::Object(retention);
            }
            let res = http_post("/v1/exec", &payload)?;
            print_result(&res);
        }
        "groups" | "stats" => {
            let coll = args.get(1);
            let res = http_post(
                "/v1/exec",
                &match coll {
                    Some(coll) => json!({"op": "stream_stats", "coll": coll}),
                    None => json!({"op": "stream_stats"}),
                },
            )?;
            let streams = res
                .pointer("/result/streams")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if streams.is_empty() {
                println!("no streams");
                return Ok(());
            }
            println!(
                "{:<20} {:<20} {:>12} {:>12} {:>8} {:>9} {:>9} {:>7} {:>7} {:>6}",
                "STREAM",
                "GROUP",
                "COMMITTED",
                "HEAD",
                "LAG",
                "INFLIGHT",
                "DEAD_EV",
                "DEAD_RNG",
                "REDELIV",
                "TRUNC"
            );
            for stream in streams {
                let name = stream
                    .get("stream")
                    .or_else(|| stream.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_string();
                let head = stream.get("head_seq").and_then(Value::as_u64).unwrap_or(0);
                let groups = stream
                    .get("groups")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                if groups.is_empty() {
                    println!("{name:<20} {:<20} {:>12} {:>12}", "-", "-", head);
                    continue;
                }
                for group in groups {
                    let truncated = group
                        .get("truncated_below")
                        .and_then(Value::as_u64)
                        .map(|value| format!(" truncated_below={value}"))
                        .unwrap_or_default();
                    let paused = if group
                        .get("paused")
                        .and_then(Value::as_bool)
                        .unwrap_or(false)
                    {
                        " paused"
                    } else {
                        ""
                    };
                    println!(
                        "{:<20} {:<20} {:>12} {:>12} {:>8} {:>9} {:>9} {:>7} {:>7} {:>6}{}{}",
                        name,
                        group.get("group").and_then(Value::as_str).unwrap_or("?"),
                        group
                            .get("committed_seq")
                            .and_then(Value::as_u64)
                            .unwrap_or(0),
                        head,
                        group.get("lag").and_then(Value::as_u64).unwrap_or(0),
                        group.get("inflight").and_then(Value::as_u64).unwrap_or(0),
                        group.get("dead").and_then(Value::as_u64).unwrap_or(0),
                        group
                            .get("dead_ranges")
                            .and_then(Value::as_u64)
                            .unwrap_or(0),
                        group
                            .get("redeliveries")
                            .and_then(Value::as_u64)
                            .unwrap_or(0),
                        group
                            .get("truncations")
                            .and_then(Value::as_u64)
                            .unwrap_or(0),
                        truncated,
                        paused,
                    );
                }
            }
        }
        "dead" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli streams dead <coll> [group]")?;
            let mut payload = json!({"op": "stream_dead", "coll": coll});
            if let Some(group) = args.get(2) {
                payload["group"] = json!(group);
            }
            let res = http_post("/v1/exec", &payload)?;
            print_result(&res);
        }
        "retry" | "drop" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli streams retry|drop <coll> <group> <from_seq>")?;
            let group = args
                .get(2)
                .ok_or("usage: nonodb-cli streams retry|drop <coll> <group> <from_seq>")?;
            let from_seq: u64 = args
                .get(3)
                .ok_or("usage: nonodb-cli streams retry|drop <coll> <group> <from_seq>")?
                .parse()
                .map_err(|e| format!("from_seq: {e}"))?;
            let op = if action == "retry" {
                "retry_stream_dead"
            } else {
                "drop_stream_dead"
            };
            let res = http_post(
                "/v1/exec",
                &json!({"op": op, "coll": coll, "group": group, "from_seq": from_seq}),
            )?;
            print_result(&res);
        }
        "reset" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli streams reset <coll> <group> [earliest|latest|<seq>]")?;
            let group = args
                .get(2)
                .ok_or("usage: nonodb-cli streams reset <coll> <group> [earliest|latest|<seq>]")?;
            let to = match args.get(3).map(String::as_str) {
                None | Some("latest") => json!("latest"),
                Some("earliest") => json!("earliest"),
                Some(raw) => {
                    let seq: u64 = raw.parse().map_err(|e| format!("seq: {e}"))?;
                    json!({"seq": seq})
                }
            };
            let res = http_post(
                "/v1/exec",
                &json!({"op": "reset_stream_group", "coll": coll, "group": group, "to": to}),
            )?;
            print_result(&res);
        }
        "pause" | "resume" => {
            let coll = args
                .get(1)
                .ok_or("uzycie: nonodb-cli streams pause|resume <coll> <group>")?;
            let group = args
                .get(2)
                .ok_or("uzycie: nonodb-cli streams pause|resume <coll> <group>")?;
            let res = http_post(
                "/v1/exec",
                &json!({
                    "op": "pause_stream_group",
                    "coll": coll,
                    "group": group,
                    "paused": action == "pause",
                }),
            )?;
            print_result(&res);
        }
        "set" => {
            let coll = args
                .get(1)
                .ok_or("uzycie: nonodb-cli streams set <coll> <group> max-attempts <n>")?;
            let group = args
                .get(2)
                .ok_or("uzycie: nonodb-cli streams set <coll> <group> max-attempts <n>")?;
            let field = args
                .get(3)
                .ok_or("uzycie: nonodb-cli streams set <coll> <group> max-attempts <n>")?;
            let value = args
                .get(4)
                .ok_or("uzycie: nonodb-cli streams set <coll> <group> max-attempts <n>")?;
            let res = match field.as_str() {
                "max-attempts" | "max_attempts" => {
                    let max_attempts: u32 =
                        value.parse().map_err(|e| format!("max-attempts: {e}"))?;
                    http_post(
                        "/v1/exec",
                        &json!({
                            "op": "update_stream_group",
                            "coll": coll,
                            "group": group,
                            "max_attempts": max_attempts,
                        }),
                    )?
                }
                other => return Err(format!("nieznane pole `{other}` (dostepne: max-attempts)")),
            };
            print_result(&res);
        }
        "seek" => {
            let coll = args
                .get(1)
                .ok_or("uzycie: nonodb-cli streams seek <coll> <group> [earliest|latest|<seq>]")?;
            let group = args
                .get(2)
                .ok_or("uzycie: nonodb-cli streams seek <coll> <group> [earliest|latest|<seq>]")?;
            let to = match args.get(3).map(String::as_str) {
                None | Some("latest") => json!("latest"),
                Some("earliest") => json!("earliest"),
                Some(raw) => {
                    let seq: u64 = raw.parse().map_err(|e| format!("seq: {e}"))?;
                    json!({"seq": seq})
                }
            };
            let res = http_post(
                "/v1/exec",
                &json!({"op": "seek_stream_group", "coll": coll, "group": group, "to": to}),
            )?;
            print_result(&res);
        }
        "prune" => {
            let coll = args
                .get(1)
                .ok_or("usage: nonodb-cli streams prune <coll> [batch]")?;
            let mut payload = json!({"op": "prune_stream", "coll": coll});
            if let Some(batch) = args.get(2) {
                let batch: usize = batch.parse().map_err(|e| format!("batch: {e}"))?;
                payload["batch"] = json!(batch);
            }
            let res = http_post("/v1/exec", &payload)?;
            print_result(&res);
        }
        other => {
            return Err(format!(
                "unknown streams action: {other} (list/create/groups/pause/resume/set/seek/reset/dead/retry/drop/prune)"
            ));
        }
    }
    Ok(())
}

fn webhooks_cmd(args: &[String]) -> Result<(), String> {
    match args.first().map(String::as_str) {
        Some("list") | None => {
            let res = http_post("/v1/exec", &json!({"op": "list_webhooks"}))?;
            print_result(&res);
        }
        Some("deliveries") => {
            let mut payload = json!({"op": "list_webhook_deliveries"});
            if let Some(status) = args.get(1) {
                payload["status"] = json!(status);
            }
            let res = http_post("/v1/exec", &payload)?;
            print_result(&res);
        }
        Some("retry") => {
            let id = args
                .get(1)
                .ok_or("usage: nonodb-cli webhooks retry <delivery-id>")?;
            let res = http_post(
                "/v1/exec",
                &json!({"op": "retry_webhook_delivery", "id": id}),
            )?;
            print_result(&res);
        }
        Some("delete") => {
            let name = args
                .get(1)
                .ok_or("usage: nonodb-cli webhooks delete <name>")?;
            let res = http_post("/v1/exec", &json!({"op": "delete_webhook", "name": name}))?;
            print_result(&res);
        }
        Some("create") | Some("update") => {
            let name = args
                .get(1)
                .ok_or("usage: nonodb-cli webhooks create <name> <collection> <url> [options]")?;
            let coll = args
                .get(2)
                .ok_or("usage: nonodb-cli webhooks create <name> <collection> <url> [options]")?;
            let url = args
                .get(3)
                .ok_or("usage: nonodb-cli webhooks create <name> <collection> <url> [options]")?;
            let mut payload = json!({
                "op": "create_webhook",
                "name": name,
                "coll": coll,
                "url": url,
                "enabled": true,
                "headers": {},
            });
            let mut i = 4;
            while i < args.len() {
                match args[i].as_str() {
                    "--filter" => {
                        payload["filter"] =
                            serde_json::from_str(args.get(i + 1).ok_or("--filter requires JSON")?)
                                .map_err(|e| e.to_string())?;
                        i += 2;
                    }
                    "--threshold" => {
                        payload["threshold"] = serde_json::from_str(
                            args.get(i + 1).ok_or("--threshold requires JSON")?,
                        )
                        .map_err(|e| e.to_string())?;
                        i += 2;
                    }
                    "--ops" => {
                        payload["ops"] = json!(args
                            .get(i + 1)
                            .ok_or("--ops requires list insert,update,delete")?
                            .split(',')
                            .filter(|part| !part.is_empty())
                            .collect::<Vec<_>>());
                        i += 2;
                    }
                    "--once" => {
                        payload["once"] = json!(true);
                        i += 1;
                    }
                    "--cooldown" => {
                        payload["cooldown_seconds"] = json!(args
                            .get(i + 1)
                            .ok_or("--cooldown requires seconds")?
                            .parse::<u64>()
                            .map_err(|e| e.to_string())?);
                        i += 2;
                    }
                    "--secret-env" => {
                        payload["secret_env"] = json!(args
                            .get(i + 1)
                            .ok_or("--secret-env requires name zmiennej")?);
                        i += 2;
                    }
                    "--header" => {
                        let raw = args.get(i + 1).ok_or("--header requires name:value")?;
                        let (key, value) =
                            raw.split_once(':').ok_or("--header requires name:value")?;
                        payload["headers"][key.trim()] = json!(value.trim());
                        i += 2;
                    }
                    "--max-attempts" => {
                        payload["max_attempts"] = json!(args
                            .get(i + 1)
                            .ok_or("--max-attempts requires number")?
                            .parse::<u64>()
                            .map_err(|e| e.to_string())?);
                        i += 2;
                    }
                    "--timeout-ms" => {
                        payload["timeout_ms"] = json!(args
                            .get(i + 1)
                            .ok_or("--timeout-ms requires number")?
                            .parse::<u64>()
                            .map_err(|e| e.to_string())?);
                        i += 2;
                    }
                    "--disabled" => {
                        payload["enabled"] = json!(false);
                        i += 1;
                    }
                    other => return Err(format!("unknown option: {other}")),
                }
            }
            let res = http_post("/v1/exec", &payload)?;
            print_result(&res);
        }
        Some(other) => return Err(format!("unknown command webhooks: {other}")),
    }
    Ok(())
}

fn events_tail(args: &[String]) -> Result<(), String> {
    let mut coll = "_events".to_string();
    let mut after: Option<String> = None;
    let mut types = Vec::new();
    let mut filter = json!({});
    let mut once = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--coll" => {
                coll = args.get(i + 1).ok_or("--coll requires name")?.clone();
                i += 2;
            }
            "--after" => {
                after = Some(args.get(i + 1).ok_or("--after requires id")?.clone());
                i += 2;
            }
            "--type" => {
                types.push(args.get(i + 1).ok_or("--type requires name")?.clone());
                i += 2;
            }
            "--filter" => {
                let raw = args.get(i + 1).ok_or("--filter requires JSON")?;
                filter = serde_json::from_str(raw).map_err(|e| e.to_string())?;
                i += 2;
            }
            "--once" => {
                once = true;
                i += 1;
            }
            other => return Err(format!("unknown option: {other}")),
        }
    }
    loop {
        let mut payload = json!({
            "op": "watch",
            "coll": coll,
            "limit": 100,
            "timeout_ms": 1000,
            "filter": filter,
        });
        if let Some(after) = &after {
            payload["after"] = json!(after);
        }
        if !types.is_empty() {
            payload["types"] = json!(types);
        }
        let res = http_post("/v1/exec", &payload)?;
        let result = res.get("result").cloned().unwrap_or(Value::Null);
        for event in result
            .get("events")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            println!("{}", serde_json::to_string(event).unwrap());
            if let Some(id) = event.get("_id").and_then(Value::as_str) {
                after = Some(id.to_string());
            }
        }
        if once {
            return Ok(());
        }
    }
}

fn sql_cmd(args: &[String]) -> Result<(), String> {
    let mut query = None;
    let mut file = None;
    let mut params = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--param" => {
                let raw = args.get(i + 1).ok_or("--param requires value")?;
                params
                    .push(serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.clone())));
                i += 2;
            }
            "--file" => {
                file = Some(args.get(i + 1).ok_or("--file requires path")?.to_string());
                i += 2;
            }
            other if other.starts_with("--") => return Err(format!("unknown option: {other}")),
            other => {
                if query.is_some() {
                    return Err("sql accepts one query; use --file for a file".into());
                }
                query = Some(other.to_string());
                i += 1;
            }
        }
    }
    let query = match (query, file) {
        (Some(_), Some(_)) => {
            return Err("use a query or --file, not both".into());
        }
        (Some(query), None) => query,
        (None, Some(path)) => {
            std::fs::read_to_string(&path).map_err(|e| format!("cannot read {path}: {e}"))?
        }
        (None, None) => {
            return Err("usage: nonodb-cli sql <query> [--param JSON]... [--file file]".into());
        }
    };
    let res = http_post(
        "/v1/exec",
        &json!({"op": "sql", "query": query, "params": params}),
    )?;
    print_result(&res);
    Ok(())
}

fn sql_shell() -> Result<(), String> {
    let stdin = std::io::stdin();
    let mut lines = stdin.lock().lines();
    loop {
        eprint!("nonodb> ");
        let Some(Ok(line)) = lines.next() else {
            break;
        };
        let query = line.trim();
        if query.is_empty() || query.starts_with("--") {
            continue;
        }
        if matches!(query, ".quit" | ".exit" | "quit" | "exit" | "\\q") {
            break;
        }
        let res = http_post(
            "/v1/exec",
            &json!({"op": "sql", "query": query, "params": []}),
        )?;
        if res.get("ok").and_then(Value::as_bool) == Some(true) {
            println!("{}", serde_json::to_string_pretty(&res["result"]).unwrap());
        } else {
            eprintln!("{}", serde_json::to_string_pretty(&res).unwrap());
        }
    }
    Ok(())
}

fn parse_ts_flag(args: &[String], i: usize, flag: &str) -> Result<String, String> {
    args.get(i + 1)
        .cloned()
        .ok_or_else(|| format!("{flag} requires value"))
}

fn create_collection_payload(args: &[String]) -> Result<Value, String> {
    let name = args
        .first()
        .filter(|value| !value.starts_with("--"))
        .ok_or("usage: nonodb-cli create-collection <name> [options]")?;
    // New collections are columnar inside the daemon; the CLI does not send a
    // storage profile unless the caller picks a feature profile.
    let mut requested_profile: Option<String> = None;
    let mut time_field: Option<String> = None;
    let mut meta_field: Option<String> = None;
    let mut granularity = "seconds".to_string();
    let mut compression = "balanced".to_string();
    let mut expire_after: Option<u64> = None;
    let mut ttl: Option<u64> = None;
    let mut bucket_max_docs: Option<usize> = None;
    let mut bucket_max_bytes: Option<usize> = None;
    let mut raw_row_threshold_bytes: Option<usize> = None;
    let mut encryption: Option<Value> = None;
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--profile" => {
                requested_profile = Some(parse_ts_flag(args, i, "--profile")?.to_ascii_lowercase());
                i += 2;
            }
            "--time-field" | "--time_field" => {
                time_field = Some(parse_ts_flag(args, i, "--time-field")?);
                i += 2;
            }
            "--meta-field" | "--meta_field" => {
                meta_field = Some(parse_ts_flag(args, i, "--meta-field")?);
                i += 2;
            }
            "--granularity" => {
                granularity = parse_ts_flag(args, i, "--granularity")?;
                i += 2;
            }
            "--compression" => {
                compression = parse_ts_flag(args, i, "--compression")?;
                i += 2;
            }
            "--expire-after" | "--expire_after" => {
                expire_after = Some(
                    parse_ts_flag(args, i, "--expire-after")?
                        .parse()
                        .map_err(|e| format!("expire-after: {e}"))?,
                );
                i += 2;
            }
            "--ttl" => {
                ttl = Some(
                    parse_ts_flag(args, i, "--ttl")?
                        .parse()
                        .map_err(|e| format!("ttl: {e}"))?,
                );
                i += 2;
            }
            "--bucket-max-docs" | "--bucket_max_docs" => {
                bucket_max_docs = Some(
                    parse_ts_flag(args, i, "--bucket-max-docs")?
                        .parse()
                        .map_err(|e| format!("bucket-max-docs: {e}"))?,
                );
                i += 2;
            }
            "--bucket-max-bytes" | "--bucket_max_bytes" => {
                bucket_max_bytes = Some(
                    parse_ts_flag(args, i, "--bucket-max-bytes")?
                        .parse()
                        .map_err(|e| format!("bucket-max-bytes: {e}"))?,
                );
                i += 2;
            }
            "--raw-row-threshold-bytes" | "--raw_row_threshold_bytes" => {
                raw_row_threshold_bytes = Some(
                    parse_ts_flag(args, i, "--raw-row-threshold-bytes")?
                        .parse()
                        .map_err(|e| format!("raw-row-threshold-bytes: {e}"))?,
                );
                i += 2;
            }
            "--encryption-policy" | "--encryption_policy" => {
                let path = parse_ts_flag(args, i, "--encryption-policy")?;
                let raw = std::fs::read_to_string(&path)
                    .map_err(|e| format!("encryption-policy {path}: {e}"))?;
                encryption = Some(
                    serde_json::from_str(&raw)
                        .map_err(|e| format!("encryption-policy {path}: {e}"))?,
                );
                i += 2;
            }
            "--encryption" => {
                encryption = Some(
                    serde_json::from_str(&parse_ts_flag(args, i, "--encryption")?)
                        .map_err(|e| format!("encryption: {e}"))?,
                );
                i += 2;
            }
            other => return Err(format!("unknown option: {other}")),
        }
    }
    let profile = match requested_profile.as_deref() {
        // The storage type is an implementation detail: no profile is sent and
        // the daemon creates its columnar default.
        None | Some("") | Some("columnar") => None,
        // `standard` is legacy read/write only. Accept it from old scripts but
        // never create one; the daemon records the actual profile as columnar.
        Some("standard") => {
            eprintln!(
                "nonodb-cli: note: `--profile standard` is retired; new collections are columnar (see migrate-collection)"
            );
            None
        }
        Some("vault") => Some("vault"),
        Some("timeseries" | "time-series") => Some("timeseries"),
        Some(other) => {
            return Err(format!(
                "unknown profile: {other} (feature profiles: vault, timeseries)"
            ))
        }
    };
    let mut payload = json!({"op": "create_collection", "coll": name});
    if let Some(profile) = profile {
        payload["profile"] = json!(profile);
    }
    if profile == Some("vault") {
        let policy = encryption.ok_or("profil vault wymaga --encryption-policy <plik.json>")?;
        payload["encryption"] = policy;
    } else if encryption.is_some() {
        return Err("--encryption-policy wymaga --profile vault".into());
    }
    if let Some(ttl) = ttl {
        payload["ttl_seconds"] = json!(ttl);
    }
    if profile == Some("timeseries") {
        let time_field = time_field.ok_or("timeseries profile requires --time-field")?;
        let mut spec = serde_json::Map::new();
        spec.insert("timeField".into(), json!(time_field));
        if let Some(meta) = meta_field {
            spec.insert("metaField".into(), json!(meta));
        }
        spec.insert("granularity".into(), json!(granularity));
        spec.insert("compression".into(), json!(compression));
        if let Some(expire) = expire_after {
            spec.insert("expireAfterSeconds".into(), json!(expire));
        }
        payload["timeseries"] = Value::Object(spec);
    }
    // Bucket settings configure the columnar default; they never select a
    // storage type and are only sent when the caller sets them explicitly.
    let columnar_tuned = args.iter().any(|arg| {
        matches!(
            arg.as_str(),
            "--bucket-max-docs"
                | "--bucket_max_docs"
                | "--bucket-max-bytes"
                | "--bucket_max_bytes"
                | "--raw-row-threshold-bytes"
                | "--raw_row_threshold_bytes"
                | "--compression"
        )
    });
    if profile.is_none() && columnar_tuned {
        let mut spec = serde_json::Map::new();
        if let Some(bucket_max_docs) = bucket_max_docs {
            spec.insert("bucket_max_docs".into(), json!(bucket_max_docs));
        }
        if let Some(bucket_max_bytes) = bucket_max_bytes {
            spec.insert("bucket_max_bytes".into(), json!(bucket_max_bytes));
        }
        if let Some(raw_row_threshold_bytes) = raw_row_threshold_bytes {
            spec.insert(
                "raw_row_threshold_bytes".into(),
                json!(raw_row_threshold_bytes),
            );
        }
        spec.insert("compression".into(), json!(compression));
        payload["columnar"] = Value::Object(spec);
    }
    Ok(payload)
}

fn apply_ts_overrides(current: &Value, args: &[String]) -> Result<Value, String> {
    let mut settings = current
        .as_object()
        .cloned()
        .ok_or("obecne ustawienia time-series sa nieprawidlowe")?;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--time-field" | "--time_field" => {
                settings.insert(
                    "time_field".into(),
                    json!(parse_ts_flag(args, i, "--time-field")?),
                );
                i += 2;
            }
            "--meta-field" | "--meta_field" => {
                let value = parse_ts_flag(args, i, "--meta-field")?;
                if value.is_empty() || value == "none" || value == "null" {
                    settings.insert("meta_field".into(), Value::Null);
                } else {
                    settings.insert("meta_field".into(), json!(value));
                }
                i += 2;
            }
            "--granularity" => {
                settings.insert(
                    "granularity".into(),
                    json!(parse_ts_flag(args, i, "--granularity")?),
                );
                i += 2;
            }
            "--compression" => {
                settings.insert(
                    "compression".into(),
                    json!(parse_ts_flag(args, i, "--compression")?),
                );
                i += 2;
            }
            "--bucket-max-docs" | "--bucket_max_docs" => {
                let value: usize = parse_ts_flag(args, i, "--bucket-max-docs")?
                    .parse()
                    .map_err(|e| format!("bucket-max-docs: {e}"))?;
                settings.insert("bucket_max_docs".into(), json!(value));
                i += 2;
            }
            "--expire-after" | "--expire_after" => {
                let raw = parse_ts_flag(args, i, "--expire-after")?;
                if raw == "none" || raw == "null" || raw.is_empty() {
                    settings.insert("expire_after_seconds".into(), Value::Null);
                } else {
                    let value: u64 = raw.parse().map_err(|e| format!("expire-after: {e}"))?;
                    settings.insert("expire_after_seconds".into(), json!(value));
                }
                i += 2;
            }
            other => return Err(format!("unknown option: {other}")),
        }
    }
    Ok(Value::Object(settings))
}

fn create_collection_cmd(args: &[String]) -> Result<(), String> {
    let payload = create_collection_payload(args)?;
    let res = http_post("/v1/exec", &payload)?;
    print_result(&res);
    Ok(())
}

fn apply_columnar_overrides(current: &Value, args: &[String]) -> Result<Value, String> {
    let mut settings = current
        .as_object()
        .cloned()
        .ok_or("obecne ustawienia columnar sa nieprawidlowe")?;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--bucket-max-docs" | "--bucket_max_docs" => {
                let value: usize = parse_ts_flag(args, i, "--bucket-max-docs")?
                    .parse()
                    .map_err(|e| format!("bucket-max-docs: {e}"))?;
                settings.insert("bucket_max_docs".into(), json!(value));
                i += 2;
            }
            "--bucket-max-bytes" | "--bucket_max_bytes" => {
                let value: usize = parse_ts_flag(args, i, "--bucket-max-bytes")?
                    .parse()
                    .map_err(|e| format!("bucket-max-bytes: {e}"))?;
                settings.insert("bucket_max_bytes".into(), json!(value));
                i += 2;
            }
            "--raw-row-threshold-bytes" | "--raw_row_threshold_bytes" => {
                let value: usize = parse_ts_flag(args, i, "--raw-row-threshold-bytes")?
                    .parse()
                    .map_err(|e| format!("raw-row-threshold-bytes: {e}"))?;
                settings.insert("raw_row_threshold_bytes".into(), json!(value));
                i += 2;
            }
            "--compression" => {
                settings.insert(
                    "compression".into(),
                    json!(parse_ts_flag(args, i, "--compression")?),
                );
                i += 2;
            }
            other => return Err(format!("unknown option: {other}")),
        }
    }
    Ok(Value::Object(settings))
}

fn set_collection_columnar_cmd(args: &[String]) -> Result<(), String> {
    let coll = args
        .first()
        .filter(|value| !value.starts_with("--"))
        .ok_or("usage: nonodb-cli set-collection-columnar <collection> [options]")?;
    let current = http_post(
        "/v1/exec",
        &json!({"op": "get_collection_columnar", "coll": coll}),
    )?;
    if current.get("ok").and_then(Value::as_bool) != Some(true) {
        print_result(&current);
        return Ok(());
    }
    let merged = apply_columnar_overrides(&current["result"]["columnar"], &args[1..])?;
    let res = http_post(
        "/v1/exec",
        &json!({"op": "set_collection_columnar", "coll": coll, "settings": merged}),
    )?;
    print_result(&res);
    Ok(())
}

fn set_collection_timeseries_cmd(args: &[String]) -> Result<(), String> {
    let coll = args
        .first()
        .filter(|value| !value.starts_with("--"))
        .ok_or("usage: nonodb-cli set-collection-timeseries <collection> [options]")?;
    let current = http_post(
        "/v1/exec",
        &json!({"op": "get_collection_timeseries", "coll": coll}),
    )?;
    if current.get("ok").and_then(Value::as_bool) != Some(true) {
        print_result(&current);
        return Ok(());
    }
    let merged = apply_ts_overrides(&current["result"]["timeseries"], &args[1..])?;
    let res = http_post(
        "/v1/exec",
        &json!({"op": "set_collection_timeseries", "coll": coll, "timeseries": merged}),
    )?;
    print_result(&res);
    Ok(())
}

fn print_result(res: &Value) {
    if res.get("ok").and_then(Value::as_bool) == Some(true) {
        println!("{}", serde_json::to_string_pretty(&res["result"]).unwrap());
    } else {
        eprintln!("{}", serde_json::to_string_pretty(res).unwrap());
        std::process::exit(1);
    }
}

fn parse_json_arg(raw: Option<&String>) -> Result<Value, String> {
    match raw {
        Some(s) if !s.starts_with("--") => serde_json::from_str(s).map_err(|e| e.to_string()),
        _ => Ok(json!({})),
    }
}

#[cfg(unix)]
fn sock_path() -> String {
    std::env::var("NONODB_SOCK").unwrap_or_else(|_| "/run/nonodb.sock".into())
}

#[cfg(not(unix))]
fn tcp_addr() -> Result<String, String> {
    let url = std::env::var("NONODB_URL").unwrap_or_else(|_| "http://127.0.0.1:7878".into());
    let rest = url
        .strip_prefix("http://")
        .ok_or("NONODB_URL must start with http:// (the CLI does not support TLS)")?;
    let rest = rest.trim_end_matches('/');
    if rest.is_empty() {
        return Err("NONODB_URL does not contain a host:port address".into());
    }
    Ok(rest.to_string())
}

fn strip_instance_flags(args: &mut Vec<String>) -> Result<(), String> {
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--socket" {
            let value = args.get(i + 1).ok_or("--socket requires path")?.clone();
            args.drain(i..=i + 1);
            #[cfg(unix)]
            std::env::set_var("NONODB_SOCK", value);
            #[cfg(not(unix))]
            return Err("--socket is available only on Unix; use NONODB_URL".into());
            continue;
        }
        if let Some(value) = args[i].strip_prefix("--socket=") {
            let value = value.to_string();
            args.remove(i);
            #[cfg(unix)]
            std::env::set_var("NONODB_SOCK", value);
            #[cfg(not(unix))]
            return Err("--socket is available only on Unix; use NONODB_URL".into());
            continue;
        }
        if args[i] == "--instance" {
            let selector = args
                .get(i + 1)
                .ok_or("--instance requires PID or node_id")?
                .clone();
            args.drain(i..=i + 1);
            apply_instance(&selector)?;
            continue;
        }
        if let Some(selector) = args[i].strip_prefix("--instance=") {
            let selector = selector.to_string();
            args.remove(i);
            apply_instance(&selector)?;
            continue;
        }
        i += 1;
    }
    Ok(())
}

fn apply_instance(selector: &str) -> Result<(), String> {
    let entry = nonodb_core::instance::resolve(selector)?;
    #[cfg(unix)]
    {
        let socket = entry
            .record
            .socket
            .as_deref()
            .ok_or("selected instance has no Unix socket; use the GUI/API over TCP")?;
        std::env::set_var("NONODB_SOCK", socket);
    }
    #[cfg(not(unix))]
    {
        let tcp = entry
            .record
            .tcp_bound
            .as_deref()
            .or(entry.record.tcp_configured.as_deref())
            .ok_or("selected instance has no TCP address")?;
        std::env::set_var("NONODB_URL", format!("http://{tcp}"));
    }
    Ok(())
}

fn instances_cmd(args: &[String]) -> Result<(), String> {
    if args.first().map(String::as_str) == Some("prune") {
        let removed = nonodb_core::instance::prune_stale()?;
        println!("removed {removed} stale instance record(s)");
        return Ok(());
    }
    let entries = nonodb_core::instance::list()?;
    if args.iter().any(|arg| arg == "--json") {
        let rows: Vec<Value> = entries
            .iter()
            .map(|entry| {
                json!({
                    "pid": entry.record.pid,
                    "alive": entry.alive,
                    "node_id": entry.record.node_id,
                    "role": entry.record.role,
                    "version": entry.record.version,
                    "data": entry.record.data,
                    "socket": entry.record.socket,
                    "tcp": entry.record.tcp_bound.as_ref().or(entry.record.tcp_configured.as_ref()),
                    "advertise_url": entry.record.advertise_url,
                    "started_at_ms": entry.record.started_at_ms,
                    "record": entry.path,
                })
            })
            .collect();
        println!(
            "{}",
            serde_json::to_string_pretty(&rows).unwrap_or_else(|_| "[]".into())
        );
        return Ok(());
    }
    if entries.is_empty() {
        println!("no nonodb instances registered");
        return Ok(());
    }
    println!(
        "{:<7} {:<18} {:<9} {:<8} {:<24} {:<28} DATA",
        "PID", "NODE", "ROLE", "ALIVE", "SOCKET", "TCP"
    );
    for entry in entries {
        println!(
            "{:<7} {:<18} {:<9} {:<8} {:<24} {:<28} {}",
            entry.record.pid,
            entry.record.node_id,
            entry.record.role,
            if entry.alive { "yes" } else { "stale" },
            entry.record.socket.as_deref().unwrap_or("-"),
            entry
                .record
                .tcp_bound
                .as_deref()
                .or(entry.record.tcp_configured.as_deref())
                .unwrap_or("-"),
            entry.record.data
        );
    }
    Ok(())
}

fn strip_db_flag(args: &mut Vec<String>) -> Result<(), String> {
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--db" {
            let value = args
                .get(i + 1)
                .ok_or("--db requires database name")?
                .clone();
            args.drain(i..=i + 1);
            std::env::set_var("NONODB_DB", value);
            std::env::set_var("NONODB_DB_EXPLICIT", "1");
            continue;
        }
        if let Some(value) = args[i].strip_prefix("--db=") {
            let value = value.to_string();
            args.remove(i);
            std::env::set_var("NONODB_DB", value);
            std::env::set_var("NONODB_DB_EXPLICIT", "1");
            continue;
        }
        i += 1;
    }
    Ok(())
}

fn db_prefix() -> String {
    let db = std::env::var("NONODB_DB").unwrap_or_else(|_| "default".into());
    if db.is_empty() || db == "default" {
        String::new()
    } else {
        format!("/{db}")
    }
}

fn http_get(path: &str) -> Result<Value, String> {
    http_request("GET", path, None)
}

fn http_post(path: &str, body: &Value) -> Result<Value, String> {
    http_request("POST", path, Some(body))
}

fn http_request(method: &str, path: &str, body: Option<&Value>) -> Result<Value, String> {
    let (status, value) = http_request_response(method, path, body)?;
    if !status.contains(" 200 ") && !status.contains(" 201 ") {
        return Err(format!(
            "HTTP: {status}: {}",
            serde_json::to_string(&value).unwrap_or_default()
        ));
    }
    Ok(value)
}

/// Like `http_request` but also returns the status line and the parsed response
/// body for non-2xx replies. `exec` uses it to pass the API's typed error
/// through unchanged instead of replacing it with a transport-style string.
fn http_request_response(
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> Result<(String, Value), String> {
    let path = if path.starts_with("/v1/") {
        format!("{}{}", db_prefix(), path)
    } else {
        path.to_string()
    };
    let path = path.as_str();
    #[cfg(unix)]
    let socket = sock_path();
    #[cfg(unix)]
    let mut stream = UnixStream::connect(&socket)
        .map_err(|e| format!("connect {socket}: {e} (set NONODB_SOCK to the daemon socket)"))?;
    #[cfg(not(unix))]
    let mut stream = {
        let addr = tcp_addr()?;
        TcpStream::connect(&addr).map_err(|e| format!("connect {addr}: {e}"))?
    };
    let payload = body
        .map(|b| serde_json::to_vec(b).unwrap())
        .unwrap_or_default();
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Ok(token) = std::env::var("NONODB_TOKEN") {
        if !token.is_empty() {
            req.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
    }
    if body.is_some() {
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n", payload.len()));
    }
    req.push_str("\r\n");
    stream
        .write_all(req.as_bytes())
        .map_err(|e| e.to_string())?;
    stream.write_all(&payload).map_err(|e| e.to_string())?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).map_err(|e| e.to_string())?;
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("invalid HTTP response")?;
    let head = String::from_utf8_lossy(&raw[..split]);
    let status = head.lines().next().unwrap_or("").to_string();
    let value = serde_json::from_slice(&raw[split + 4..]).map_err(|e| e.to_string())?;
    Ok((status, value))
}

fn auth_path() -> PathBuf {
    if let Some(path) = std::env::var_os("NONODB_AUTH_FILE") {
        if !path.is_empty() {
            return PathBuf::from(path);
        }
    }
    #[cfg(unix)]
    {
        PathBuf::from("/etc/nonodb/auth.json")
    }
    #[cfg(not(unix))]
    {
        PathBuf::from("auth.json")
    }
}

fn auth_cmd(args: &[String]) -> Result<(), String> {
    let path = auth_path();
    let Some(cmd) = args.first().map(String::as_str) else {
        return Err("usage: nonodb-cli auth <init|check|principal|token|cert> ...".into());
    };
    match cmd {
        "init" => {
            let force = args.iter().any(|a| a == "--force");
            if path.exists() && !force {
                return Err(format!(
                    "{} already exists; pass --force to replace it",
                    path.display()
                ));
            }
            ensure_auth_dir(&path)?;
            let mut file = nonodb_auth::AuthFile::empty();
            file.principals.insert(
                "admin".into(),
                nonodb_auth::PrincipalDef {
                    scopes: vec!["*:*".into()],
                },
            );
            nonodb_auth::save_atomic(&path, &file)?;
            eprintln!(
                "created {}; now run: nonodb-cli auth token create admin",
                path.display()
            );
        }
        "check" => {
            let registry = nonodb_auth::Registry::load(&path)?;
            let tokens = registry.file().tokens.len();
            let certs = registry.file().certificates.len();
            let principals: Vec<String> = registry
                .principals()
                .map(|p| format!("{} [{}]", p.name(), p.scopes().join(",")))
                .collect();
            println!("file: {}", path.display());
            println!("principals: {}", principals.len());
            for principal in principals {
                println!("  {principal}");
            }
            println!("tokens: {tokens}");
            println!("certificates: {certs}");
        }
        "principal" => auth_principal(&path, &args[1..])?,
        "token" => auth_token(&path, &args[1..])?,
        "cert" => auth_cert(&path, &args[1..])?,
        other => return Err(format!("unknown command auth: {other}")),
    }
    Ok(())
}

fn ensure_auth_dir(path: &Path) -> Result<(), String> {
    let Some(dir) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) else {
        return Ok(());
    };
    if dir.is_dir() {
        return Ok(());
    }
    std::fs::create_dir_all(dir)
        .map_err(|e| format!("cannot create auth directory {}: {e}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o750))
            .map_err(|e| format!("cannot set permissions on {}: {e}", dir.display()))?;
    }
    Ok(())
}

fn auth_load(path: &Path) -> Result<nonodb_auth::AuthFile, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let file: nonodb_auth::AuthFile =
        serde_json::from_str(&raw).map_err(|e| format!("cannot parse {}: {e}", path.display()))?;
    file.validate()?;
    Ok(file)
}

fn auth_principal(path: &Path, args: &[String]) -> Result<(), String> {
    let Some(cmd) = args.first().map(String::as_str) else {
        return Err("usage: auth principal <list|add|scopes>".into());
    };
    let mut file = auth_load(path)?;
    match cmd {
        "list" => {
            for (name, def) in &file.principals {
                println!("{name}\t{}", def.scopes.join(","));
            }
        }
        "add" => {
            let name = args
                .get(1)
                .ok_or("usage: auth principal add <name> <scope,scope>")?;
            let scopes = parse_scopes(
                args.get(2)
                    .ok_or("usage: auth principal add <name> <scope,scope>")?,
            )?;
            if file.principals.contains_key(name) {
                return Err(format!("principal `{name}` already exists"));
            }
            file.principals
                .insert(name.clone(), nonodb_auth::PrincipalDef { scopes });
            nonodb_auth::save_atomic(path, &file)?;
            eprintln!("principal `{name}` added to {}", path.display());
        }
        "scopes" => {
            let name = args
                .get(1)
                .ok_or("usage: auth principal scopes <name> <scope,scope>")?;
            let scopes = parse_scopes(
                args.get(2)
                    .ok_or("usage: auth principal scopes <name> <scope,scope>")?,
            )?;
            let def = file
                .principals
                .get_mut(name)
                .ok_or_else(|| format!("unknown principal `{name}`"))?;
            def.scopes = scopes;
            nonodb_auth::save_atomic(path, &file)?;
            eprintln!("scopes for `{name}` updated in {}", path.display());
        }
        other => return Err(format!("unknown command auth principal: {other}")),
    }
    Ok(())
}

fn auth_token(path: &Path, args: &[String]) -> Result<(), String> {
    let Some(cmd) = args.first().map(String::as_str) else {
        return Err("usage: auth token <list|create|disable|enable>".into());
    };
    let mut file = auth_load(path)?;
    match cmd {
        "list" => {
            for token in &file.tokens {
                println!(
                    "{}\t{}\t{}\t{}",
                    token.kid,
                    token.principal,
                    if token.disabled { "disabled" } else { "active" },
                    &token.sha256[..16]
                );
            }
        }
        "create" => {
            let principal = args
                .get(1)
                .ok_or("usage: auth token create <principal> [kid]")?;
            if !file.principals.contains_key(principal) {
                return Err(format!("unknown principal `{principal}`"));
            }
            let (kid, token, hash) = nonodb_auth::generate_token(args.get(2).map(String::as_str))?;
            file.tokens.push(nonodb_auth::TokenEntry {
                kid: kid.clone(),
                sha256: hash,
                principal: principal.clone(),
                disabled: false,
            });
            nonodb_auth::save_atomic(path, &file)?;
            eprintln!(
                "created token kid={kid} principal={principal} in {}",
                path.display()
            );
            println!("{token}");
        }
        "disable" | "enable" => {
            let kid = args
                .get(1)
                .ok_or("usage: auth token disable|enable <kid>")?;
            let token = file
                .tokens
                .iter_mut()
                .find(|token| token.kid == *kid)
                .ok_or_else(|| format!("unknown token kid `{kid}`"))?;
            token.disabled = cmd == "disable";
            nonodb_auth::save_atomic(path, &file)?;
            eprintln!("token `{kid}` {cmd}d in {}", path.display());
        }
        other => return Err(format!("unknown command auth token: {other}")),
    }
    Ok(())
}

fn auth_cert(path: &Path, args: &[String]) -> Result<(), String> {
    let Some(cmd) = args.first().map(String::as_str) else {
        return Err("usage: auth cert <list|add|disable|enable>".into());
    };
    let mut file = auth_load(path)?;
    match cmd {
        "list" => {
            for cert in &file.certificates {
                println!(
                    "{}\t{}\t{}",
                    cert.sha256,
                    cert.principal,
                    if cert.disabled { "disabled" } else { "active" }
                );
            }
        }
        "add" => {
            let fingerprint = args
                .get(1)
                .ok_or("usage: auth cert add <sha256> <principal>")?;
            let principal = args
                .get(2)
                .ok_or("usage: auth cert add <sha256> <principal>")?;
            if !file.principals.contains_key(principal) {
                return Err(format!("unknown principal `{principal}`"));
            }
            let fingerprint = nonodb_auth::normalize_fingerprint(fingerprint)?;
            if file
                .certificates
                .iter()
                .any(|cert| cert.sha256 == fingerprint)
            {
                return Err(format!("certificate `{fingerprint}` already exists"));
            }
            file.certificates.push(nonodb_auth::CertificateEntry {
                sha256: fingerprint,
                principal: principal.clone(),
                disabled: false,
            });
            nonodb_auth::save_atomic(path, &file)?;
            eprintln!("certificate added for `{principal}` in {}", path.display());
        }
        "disable" | "enable" => {
            let fingerprint = args
                .get(1)
                .ok_or("usage: auth cert disable|enable <sha256>")?;
            let fingerprint = nonodb_auth::normalize_fingerprint(fingerprint)?;
            let cert = file
                .certificates
                .iter_mut()
                .find(|cert| cert.sha256 == fingerprint)
                .ok_or_else(|| format!("unknown certificate `{fingerprint}`"))?;
            cert.disabled = cmd == "disable";
            nonodb_auth::save_atomic(path, &file)?;
            eprintln!("certificate `{fingerprint}` {cmd}d in {}", path.display());
        }
        other => return Err(format!("unknown command auth cert: {other}")),
    }
    Ok(())
}

fn parse_scopes(raw: &str) -> Result<Vec<String>, String> {
    let scopes: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|scope| !scope.is_empty())
        .map(str::to_owned)
        .collect();
    if scopes.is_empty() {
        return Err("at least one scope is required".into());
    }
    for scope in &scopes {
        nonodb_auth::Principal::new("check", std::slice::from_ref(scope))?;
    }
    Ok(scopes)
}

pub(crate) fn selected_database() -> String {
    std::env::var("NONODB_DB")
        .ok()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "default".into())
}

/// Resolves a data root or an explicit database directory to one LMDB env.
fn database_dir(data: &Path) -> Result<PathBuf, String> {
    if data.join("data.mdb").is_file() {
        return Ok(data.to_path_buf());
    }
    let selected = data.join(selected_database());
    if selected.join("data.mdb").is_file() {
        return Ok(selected);
    }
    let default = data.join("default");
    if default.join("data.mdb").is_file() {
        return Ok(default);
    }
    Err(format!(
        "missing data.mdb in {} (also looked for {}/<database>/data.mdb; use --db or pass the database directory)",
        data.display(),
        data.display()
    ))
}

/// Target directory for restore. A new root receives `default/data.mdb`.
fn database_target(data: &Path) -> Result<PathBuf, String> {
    if data.join("data.mdb").is_file() {
        return Ok(data.to_path_buf());
    }
    let entries = std::fs::read_dir(data)
        .ok()
        .map(|entries| entries.filter_map(Result::ok).collect::<Vec<_>>())
        .unwrap_or_default();
    if data.join("default").is_dir()
        || entries
            .iter()
            .any(|entry| entry.path().join("data.mdb").is_file())
    {
        return Ok(data.join(selected_database()));
    }
    if data
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name == "default")
        || data.join("lock.mdb").exists()
        || data.join("auto-index.json").exists()
        || !entries.is_empty()
    {
        // An explicit database directory, not an empty instance root.
        return Ok(data.to_path_buf());
    }
    Ok(data.join("default"))
}

pub(crate) fn validate_database_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > 64 {
        return Err(format!("invalid database name `{name}`"));
    }
    if matches!(name, "v1" | "healthz" | "metrics" | "gui" | "db" | "api") {
        return Err(format!("reserved database name `{name}`"));
    }
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err(format!("invalid database name `{name}`"));
    };
    if !first.is_ascii_alphanumeric()
        || !chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
    {
        return Err(format!("invalid database name `{name}`"));
    }
    Ok(())
}

fn instance_databases(data: &Path) -> Result<Vec<(String, PathBuf)>, String> {
    if data.join("data.mdb").is_file() {
        return Ok(vec![("default".to_string(), data.to_path_buf())]);
    }
    let mut out = Vec::new();
    for entry in std::fs::read_dir(data).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        if !entry.file_type().map_err(|e| e.to_string())?.is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        if validate_database_name(&name).is_ok() && entry.path().join("data.mdb").is_file() {
            out.push((name, entry.path()));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    if out.is_empty() {
        return Err(format!("no databases found in {}", data.display()));
    }
    Ok(out)
}

fn explicit_db_filter() -> Option<String> {
    std::env::var("NONODB_DB_EXPLICIT")
        .ok()
        .filter(|value| value == "1")
        .map(|_| selected_database())
}

fn parse_backup_compression(args: &[String]) -> Result<Option<String>, String> {
    let mut compression = None;
    let mut index = 0;
    while index < args.len() {
        if args[index] == "--compression" {
            let value = args
                .get(index + 1)
                .ok_or("--compression requires a codec")?;
            compression = Some(value.clone());
            index += 2;
        } else if let Some(value) = args[index].strip_prefix("--compression=") {
            compression = Some(value.to_string());
            index += 1;
        } else {
            index += 1;
        }
    }
    Ok(compression)
}

fn parse_backup_encryption(args: &[String]) -> Result<Option<PathBuf>, String> {
    let mut key = None;
    let mut index = 0;
    while index < args.len() {
        if args[index] == "--encrypt" || args[index] == "--age-recipient" {
            let value = args
                .get(index + 1)
                .ok_or("--encrypt requires a recipient file (age1... public key)")?;
            key = Some(PathBuf::from(value));
            index += 2;
        } else if let Some(value) = args[index]
            .strip_prefix("--encrypt=")
            .or_else(|| args[index].strip_prefix("--age-recipient="))
        {
            key = Some(PathBuf::from(value));
            index += 1;
        } else {
            index += 1;
        }
    }
    Ok(key)
}

fn parse_backup_collection(args: &[String]) -> Result<Option<String>, String> {
    let mut collection = None;
    let mut index = 0;
    while index < args.len() {
        if args[index] == "--collection" {
            let value = args
                .get(index + 1)
                .ok_or("--collection requires a collection name")?;
            collection = Some(value.clone());
            index += 2;
        } else if let Some(value) = args[index].strip_prefix("--collection=") {
            collection = Some(value.to_string());
            index += 1;
        } else {
            index += 1;
        }
    }
    Ok(collection)
}

fn parse_backup_budget(args: &[String]) -> Result<archive::Budget, String> {
    let mut budget = archive::Budget::default();
    let mut index = 0;
    while index < args.len() {
        if args[index] == "--max-bytes" || args[index] == "--max-archive-bytes" {
            let value = args.get(index + 1).ok_or("--max-bytes requires a size")?;
            let parsed = nonodb_core::parse_size(value)
                .ok_or_else(|| format!("invalid --max-bytes: {value}"))?;
            budget.max_bytes = Some(u64::try_from(parsed).map_err(|_| "--max-bytes overflow")?);
            index += 2;
        } else if let Some(value) = args[index]
            .strip_prefix("--max-bytes=")
            .or_else(|| args[index].strip_prefix("--max-archive-bytes="))
        {
            let parsed = nonodb_core::parse_size(value)
                .ok_or_else(|| format!("invalid --max-bytes: {value}"))?;
            budget.max_bytes = Some(u64::try_from(parsed).map_err(|_| "--max-bytes overflow")?);
            index += 1;
        } else if args[index] == "--max-seconds" {
            let value = args
                .get(index + 1)
                .ok_or("--max-seconds requires a number of seconds")?;
            let parsed: f64 = value
                .parse()
                .map_err(|_| format!("invalid --max-seconds: {value}"))?;
            budget.max_seconds = Some(parsed);
            index += 2;
        } else if let Some(value) = args[index].strip_prefix("--max-seconds=") {
            let parsed: f64 = value
                .parse()
                .map_err(|_| format!("invalid --max-seconds: {value}"))?;
            budget.max_seconds = Some(parsed);
            index += 1;
        } else {
            index += 1;
        }
    }
    Ok(budget)
}

/// A backup key must never live inside the data root it protects (it would be
/// copied into the archive) nor inside the archive destination directory.
fn ensure_key_outside(data_root: &Path, archive_dir: &Path, key: &Path) -> Result<(), String> {
    let canonical =
        |path: &Path| std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let key = canonical(key);
    for (label, root) in [
        ("key_inside_source", data_root),
        ("key_inside_archive_dir", archive_dir),
    ] {
        let root = canonical(root);
        if key.starts_with(&root) {
            return Err(format!(
                "{label} key={} root={} note=the age key must stay outside the backup and its source",
                key.display(),
                root.display()
            ));
        }
    }
    Ok(())
}

fn write_json_file(path: &Path, value: &Value) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let tmp = path.with_extension("tmp");
    std::fs::write(
        &tmp,
        serde_json::to_vec_pretty(value).map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())
}

fn backup_all(data: &Path, out_dir: &Path, with_sidecars: bool) -> Result<(), String> {
    let databases = instance_databases(data)?;
    std::fs::create_dir_all(out_dir).map_err(|e| e.to_string())?;
    let mut entries = Vec::new();
    for (name, source) in databases {
        let db_out = out_dir.join(&name);
        // `backup-all` is the instance equivalent of the whole-root `backup`:
        // a database entry is the environment plus every database-scoped
        // sharded collection (`<database>/<collection>/catalog.json`), never
        // only `data.mdb`. Reuse the same consistent-copy and per-shard
        // checksum path so both commands tell the same story.
        let entry =
            backup_tree::database_or_single_entry(&source, out_dir, &name, with_sidecars, None)?;
        let manifest = nonodb_core::BackupManifest::from_backup(&db_out, &source)
            .map_err(|e| e.to_string())?;
        nonodb_core::verify::write_manifest(&db_out, &manifest).map_err(|e| e.to_string())?;
        nonodb_core::backup_info::write(&db_out, &manifest).map_err(|e| e.to_string())?;
        entries.push(json!({
            "name": name,
            "kind": entry.get("kind").cloned().unwrap_or_else(|| json!("single")),
            "documents": entry.get("documents").cloned().unwrap_or(json!(0)),
            "collections": entry.get("collections").cloned().unwrap_or_else(|| json!([])),
            "sharded": entry.get("sharded").cloned().unwrap_or_else(|| json!([])),
            "sha256": manifest.sha256,
            "data_size": manifest.data_size,
            "created_at_ms": manifest.created_at_ms,
        }));
        eprintln!(
            "database: {name} -> {} (sha256 {})",
            db_out.join("data.mdb").display(),
            manifest.sha256
        );
    }
    let instance = json!({
        "version": 1,
        "kind": "nonodb-instance-backup",
        "created_at_ms": now_ms(),
        "source": data.display().to_string(),
        "databases": entries,
    });
    let manifest_path = out_dir.join("manifest.json");
    let raw = serde_json::to_vec_pretty(&instance).map_err(|e| e.to_string())?;
    let tmp = out_dir.join(".manifest.json.tmp");
    std::fs::write(&tmp, raw).map_err(|e| e.to_string())?;
    std::fs::rename(&tmp, &manifest_path).map_err(|e| e.to_string())?;
    eprintln!("instance manifest: {}", manifest_path.display());
    Ok(())
}

fn restore_all(
    backup: &Path,
    data: &Path,
    force: bool,
    verify: bool,
    repair: bool,
) -> Result<(), String> {
    let manifest_path = backup.join("manifest.json");
    let raw = std::fs::read(&manifest_path)
        .map_err(|e| format!("read {}: {e}", manifest_path.display()))?;
    let manifest: Value = serde_json::from_slice(&raw).map_err(|e| e.to_string())?;
    if manifest.get("kind").and_then(Value::as_str) != Some("nonodb-instance-backup") {
        return Err(format!(
            "{} is not a nonodb instance backup",
            manifest_path.display()
        ));
    }
    if manifest.get("version").and_then(Value::as_u64) != Some(1) {
        return Err("unsupported instance backup manifest version".into());
    }
    let databases = manifest
        .get("databases")
        .and_then(Value::as_array)
        .ok_or("instance manifest has no databases")?;
    if databases.is_empty() {
        return Err("instance backup contains no databases".into());
    }
    std::fs::create_dir_all(data).map_err(|e| e.to_string())?;
    for item in databases {
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .ok_or("database entry has no name")?;
        validate_database_name(name)?;
        let source = backup.join(name);
        if !source.join("data.mdb").is_file() {
            return Err(format!(
                "missing backup database `{name}`: {}",
                source.display()
            ));
        }
        let target = data.join(name);
        restore_into(&source, &target, force, verify, None)?;
        // A database entry may also own sharded collections. They are stored
        // below the database entry, so restore them after the environment and
        // sidecars have been swapped in.
        if let Some(sharded) = item.get("sharded").and_then(Value::as_array) {
            for nested in sharded {
                let collection = nested
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or("sharded backup entry has no name")?;
                if collection.contains('/') || collection.contains('\\') || collection == ".." {
                    return Err(format!("invalid sharded collection name `{collection}`"));
                }
                let from = source.join(collection);
                let to = target.join(collection);
                if !from.join("catalog.json").is_file() {
                    return Err(format!(
                        "missing sharded catalog for `{name}/{collection}`: {}",
                        from.display()
                    ));
                }
                if to.exists() {
                    if !force {
                        return Err(format!(
                            "{} already exists; use --force after stopping the daemon",
                            to.display()
                        ));
                    }
                    std::fs::remove_dir_all(&to).map_err(|e| e.to_string())?;
                }
                copy_tree(&from, &to)?;
            }
        }
    }
    repair_after_restore(data, repair)?;
    eprintln!(
        "restore-all: {} databases -> {}",
        databases.len(),
        data.display()
    );
    Ok(())
}

fn seg_cmd(args: &[String]) -> Result<(), String> {
    let action = args.first().map(String::as_str).unwrap_or("verify");
    let data = PathBuf::from(
        args.get(1)
            .ok_or("usage: nonodb-cli seg <verify|repair|gc|compact> <data-dir> <collection>")?,
    );
    let collection = args
        .get(2)
        .ok_or("usage: nonodb-cli seg <verify|repair|gc|compact> <data-dir> <collection>")?;
    if matches!(action, "verify" | "repair" | "gc" | "compact")
        && data.join(collection).join("catalog.json").is_file()
    {
        // A database directory can own a logical sharded collection. Its
        // segment environments live under <collection>/shard-NNNN, not the
        // database's own data.mdb, so fan out through the coordinator.
        let sharded = nonodb_core::shard::ShardedCollection::open(&data, collection)
            .map_err(|error| format!("open sharded collection {collection}: {error}"))?;
        let shards = sharded.shard_count();
        match action {
            "verify" => {
                let entries = sharded
                    .verify_segment_files()
                    .map_err(|error| error.to_string())?;
                println!("segments verified: {entries} buckets across {shards} shards");
            }
            "repair" => {
                let dropped = sharded
                    .gc_segment_files_older_than(std::time::Duration::ZERO)
                    .map_err(|error| error.to_string())?;
                let entries = sharded
                    .verify_segment_files()
                    .map_err(|error| error.to_string())?;
                println!(
                    "segment repair dropped: {dropped}; verified: {entries} buckets across {shards} shards"
                );
            }
            "gc" => {
                let dropped = sharded
                    .gc_segment_files_older_than(std::time::Duration::ZERO)
                    .map_err(|error| error.to_string())?;
                println!("segment gc dropped: {dropped} across {shards} shards");
            }
            "compact" => {
                let rows = sharded.compact().map_err(|error| error.to_string())?;
                println!("segment compact rows: {rows} across {shards} shards");
            }
            _ => unreachable!(),
        }
        return Ok(());
    }
    let store = nonodb_core::Store::open(&data).map_err(|error| error.to_string())?;
    match action {
        "verify" => {
            let entries = store
                .verify_columnar_segments(collection)
                .map_err(|error| error.to_string())?;
            println!("segments verified: {entries} buckets");
        }
        "repair" => {
            let dropped = store
                .gc_columnar_segments(collection)
                .map_err(|error| error.to_string())?;
            let entries = store
                .verify_columnar_segments(collection)
                .map_err(|error| error.to_string())?;
            println!("segment repair dropped: {dropped}; verified: {entries} buckets");
        }
        "gc" => {
            let dropped = store
                .gc_columnar_segments(collection)
                .map_err(|error| error.to_string())?;
            println!("segment gc dropped: {dropped}");
        }
        "compact" => {
            let rows = store
                .compact_columnar(collection)
                .map_err(|error| error.to_string())?;
            println!("segment compact rows: {rows}");
        }
        other => return Err(format!("unknown seg action `{other}`")),
    }
    Ok(())
}

/// Compacts a stopped database in place.
///
/// LMDB never shrinks `data.mdb`; deleting documents (TTL, retention, drops)
/// only frees pages for reuse. Delegates to the core compacting copy, which
/// takes an exclusive directory lock, stages `data.mdb.compacting`, fsyncs and
/// verifies the copy against the source metadata and per-database entry counts,
/// then durably swaps it in with `data.mdb.before-compact` as the fallback.
/// The daemon must be stopped: the environment is opened read-only and the file
/// is replaced on disk.
fn compact(data: &Path, _force: bool) -> Result<(), String> {
    if !data.is_dir() {
        return Err(format!("{} is not a database directory", data.display()));
    }
    // Recover an interrupted swap first (for example a crash after moving
    // data.mdb to data.mdb.before-compact); a live daemon holds the shared
    // compaction lock, so recovery/compaction refuses instead of swapping the
    // file under an open environment.
    nonodb_core::store::recover_interrupted_compaction(data).map_err(|error| error.to_string())?;
    if !data.join("data.mdb").is_file() {
        return Err(format!("{} has no data.mdb", data.display()));
    }
    let report = nonodb_core::store::compact_data_dir(data).map_err(|error| error.to_string())?;
    // The database is compacted; clear any pending request marker and make
    // the removal durable so the next daemon start does not compact again.
    let marker = data.join(nonodb_core::store::COMPACT_REQUEST_FILE);
    match std::fs::remove_file(&marker) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            eprintln!(
                "warning: compaction succeeded but removing {} failed: {error}",
                marker.display()
            );
        }
    }
    if let Ok(dir) = std::fs::File::open(data) {
        if let Err(error) = dir.sync_all() {
            eprintln!(
                "warning: compaction succeeded but syncing {} failed: {error}",
                data.display()
            );
        }
    }
    eprintln!(
        "compacted {}: {} -> {} bytes ({:.2} MB -> {:.2} MB)",
        data.display(),
        report.before_bytes,
        report.after_bytes,
        report.before_bytes as f64 / 1_048_576.0,
        report.after_bytes as f64 / 1_048_576.0
    );
    Ok(())
}

/// Compacts a database environment and every sharded collection it owns, or a
/// single sharded collection directory. Each shard is compacted through its own
/// writer, so a collection with N shards performs N independent compactions.
fn compact_target(data: &Path, force: bool) -> Result<(), String> {
    compact_target_with(
        data,
        force,
        explicit_db_filter().as_deref(),
        &selected_database(),
    )
}

fn compact_target_with(
    data: &Path,
    force: bool,
    explicit_db: Option<&str>,
    selected: &str,
) -> Result<(), String> {
    if data.join("catalog.json").is_file() && !data.join("data.mdb").is_file() {
        let name = data
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| format!("invalid sharded path: {}", data.display()))?;
        let parent = data.parent().unwrap_or_else(|| Path::new("."));
        return compact_sharded_collection(parent, name);
    }
    if data.join("catalog.json").is_file() && data.join("data.mdb").is_file() {
        return Err(format!(
            "{} contains both catalog.json and data.mdb; pass the database or collection directory",
            data.display()
        ));
    }
    if data.join("data.mdb").is_file() {
        return compact_database_and_shards(data, force);
    }
    if let Some(db) = explicit_db {
        let source = compact_database_dir(data, db, true)?;
        return compact_database_and_shards(&source, force);
    }
    // A data root can hold several named databases and top-level sharded
    // collections. Without an explicit `--db`, compact every one instead of
    // silently resolving only `default`.
    let mut targets = Vec::new();
    for child in direct_directories(data)? {
        if child.join("data.mdb").is_file() || child.join("catalog.json").is_file() {
            targets.push(child);
        }
    }
    if targets.is_empty() {
        let source = compact_database_dir(data, selected, false)?;
        return compact_database_and_shards(&source, force);
    }
    let mut failures = Vec::new();
    for target in targets {
        if let Err(error) = compact_target_with(&target, force, None, selected) {
            failures.push(format!("{}: {error}", target.display()));
        }
    }
    if !failures.is_empty() {
        return Err(format!(
            "compaction failed for {} target(s): {}",
            failures.len(),
            failures.join("; ")
        ));
    }
    Ok(())
}

fn compact_database_and_shards(source: &Path, force: bool) -> Result<(), String> {
    compact(source, force)?;
    for name in sharded_collection_dirs(source)? {
        compact_sharded_collection(source, &name)?;
    }
    Ok(())
}

/// Resolves one database directory for compaction. An explicit `--db` must
/// exist; without one, `default` remains the fallback for a single-database
/// root.
fn compact_database_dir(data: &Path, selected: &str, strict: bool) -> Result<PathBuf, String> {
    let chosen = data.join(selected);
    if chosen.join("data.mdb").is_file() {
        return Ok(chosen);
    }
    if !strict {
        let default = data.join("default");
        if default.join("data.mdb").is_file() {
            return Ok(default);
        }
    }
    Err(format!(
        "missing data.mdb for database `{selected}` in {} (also looked for {}/<database>/data.mdb; use --db or pass the database directory)",
        data.display(),
        data.display()
    ))
}

/// Names of collections directly below a database directory that have a
/// sharded catalog.
fn sharded_collection_dirs(database: &Path) -> Result<Vec<String>, String> {
    let mut names = Vec::new();
    let entries = match std::fs::read_dir(database) {
        Ok(entries) => entries,
        Err(error) => return Err(format!("read {}: {error}", database.display())),
    };
    for entry in entries {
        let entry = entry.map_err(|e| e.to_string())?;
        if !entry.file_type().is_ok_and(|ty| ty.is_dir()) {
            continue;
        }
        if entry.path().join("catalog.json").is_file() {
            names.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    names.sort();
    Ok(names)
}

fn compact_sharded_collection(database: &Path, name: &str) -> Result<(), String> {
    // Check the metadata-only layout first so a missing or extra shard is a
    // typed refusal instead of an LMDB open error naming only the collection.
    let catalog = nonodb_core::shard::read_catalog(&database.join(name))
        .map_err(|error| format!("catalog_invalid collection={name} error={error}"))?;
    let layout = catalog.layout(database);
    if !layout.missing_shards.is_empty() {
        return Err(format!(
            "missing_shard name={name} shards={:?} catalog_version={}",
            layout.missing_shards, catalog.version
        ));
    }
    if !layout.failed_shards.is_empty() {
        return Err(format!(
            "failed_shard name={name} shards={:?} catalog_version={}",
            layout.failed_shards, catalog.version
        ));
    }
    if !layout.extra_shards.is_empty() {
        return Err(format!(
            "extra_shard name={name} shards={:?} catalog_version={}",
            layout.extra_shards, catalog.version
        ));
    }
    if catalog.is_native_timeseries() || catalog.is_field_vault() {
        let kind = if catalog.is_native_timeseries() {
            "time-series"
        } else {
            "field-vault"
        };
        println!(
            "sharded compact: {}/{name} skipped ({kind} collection; columnar compaction does not apply)",
            database.display()
        );
        return Ok(());
    }
    let sharded = nonodb_core::shard::ShardedCollection::open(database, name)
        .map_err(|error| format!("open sharded collection {name}: {error}"))?;
    let version = sharded.catalog_version();
    let shards = sharded.shard_count();
    let before = sharded
        .count(&json!({}))
        .map_err(|error| error.to_string())?;
    sharded.compact().map_err(|error| error.to_string())?;
    // Offline compaction has no concurrent readers; reclaim the retired
    // segment files now instead of leaving them for a later online GC.
    sharded
        .gc_segment_files_older_than(std::time::Duration::ZERO)
        .map_err(|error| error.to_string())?;
    if sharded.catalog_version() != version {
        return Err(format!(
            "catalog_mismatch collection={name} expected_version={version} actual_version={} after compact",
            sharded.catalog_version()
        ));
    }
    let after = sharded
        .count(&json!({}))
        .map_err(|error| error.to_string())?;
    if after != before {
        return Err(format!(
            "document_count_mismatch collection={name} expected={before} actual={after} after compact"
        ));
    }
    println!(
        "sharded compact: {}/{name} {shards} shards, {after} docs",
        database.display()
    );
    Ok(())
}

/// Validates and repairs sharded catalogs after a restore. With `--repair` a
/// stale catalog temp file or an interrupted restore marker is cleared; a
/// missing or failed shard is refused with a typed error naming the collection
/// instead of being silently skipped.
fn repair_after_restore(root: &Path, enabled: bool) -> Result<(), String> {
    if !enabled {
        return Ok(());
    }
    let mut found = 0usize;
    // A restored root may itself be one sharded collection directory.
    if root.join("catalog.json").is_file() {
        if let Some(name) = root.file_name().and_then(|name| name.to_str()) {
            let database = root.parent().unwrap_or_else(|| Path::new("."));
            repair_sharded_catalog(database, name)?;
            found += 1;
        }
    }
    for database in direct_directories(root)? {
        if !database.join("data.mdb").is_file() && !database.join("catalog.json").is_file() {
            continue;
        }
        if database.join("catalog.json").is_file() && !database.join("data.mdb").is_file() {
            let name = database
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| format!("invalid sharded path: {}", database.display()))?;
            repair_sharded_catalog(root, name)?;
            found += 1;
        }
        for name in sharded_collection_dirs(&database)? {
            repair_sharded_catalog(&database, &name)?;
            found += 1;
        }
    }
    eprintln!("restore repair: {found} sharded catalogs validated");
    Ok(())
}

fn direct_directories(root: &Path) -> Result<Vec<PathBuf>, String> {
    let mut out = Vec::new();
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(out),
        Err(error) => return Err(format!("read {}: {error}", root.display())),
    };
    for entry in entries {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        // Skip hidden daemon state such as `.node` (its own LMDB environment
        // is not a database directory).
        if name.starts_with('.') {
            continue;
        }
        if entry.file_type().is_ok_and(|ty| ty.is_dir()) {
            out.push(entry.path());
        }
    }
    out.sort();
    Ok(out)
}

fn repair_sharded_catalog(database: &Path, name: &str) -> Result<(), String> {
    let collection_root = database.join(name);
    let raw = std::fs::read(collection_root.join("catalog.json")).map_err(|error| {
        format!(
            "catalog_invalid collection={name} path={} error={error}",
            collection_root.join("catalog.json").display()
        )
    })?;
    let catalog: nonodb_core::shard::ShardCatalog =
        serde_json::from_slice(&raw).map_err(|error| {
            format!(
                "catalog_invalid collection={name} path={} error={error}",
                collection_root.join("catalog.json").display()
            )
        })?;
    if catalog.name != name {
        return Err(format!(
            "catalog_mismatch collection={name} field=name expected={name} actual={}",
            catalog.name
        ));
    }
    let report = nonodb_core::shard::repair_catalog_layout(database, name).map_err(|error| {
        let text = error.to_string();
        if text.contains("missing_shard")
            || text.contains("failed_shard")
            || text.contains("extra_shard")
            || text.contains("catalog_busy")
            || text.contains("CatalogBusy")
        {
            text
        } else {
            format!("catalog_invalid collection={name} error={text}")
        }
    })?;
    if report.repaired {
        println!(
            "restore repair: {}/{name} catalog v{} -> v{}, {}/{} shards present",
            database.display(),
            report.catalog_version_before,
            report.catalog_version_after,
            report.shards_present,
            report.shards_recorded
        );
    }
    Ok(())
}

struct ExportOptions {
    data: PathBuf,
    collection: String,
    format: String,
    out: Option<PathBuf>,
    filter: Value,
    limit: Option<usize>,
}

enum ExportTarget {
    Single {
        database: PathBuf,
        collection: String,
    },
    Sharded {
        database: PathBuf,
        collection: String,
    },
}

fn export_cmd(args: &[String]) -> Result<(), String> {
    const USAGE: &str = "usage: nonodb-cli export <data-dir> <collection> [--format json|ndjson|csv] [--out FILE] [--filter JSON] [--limit N]";
    let mut positional = Vec::new();
    let mut format = "json".to_string();
    let mut out = None;
    let mut filter = json!({});
    let mut limit = None;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        match arg.as_str() {
            "--format" => {
                index += 1;
                format = args
                    .get(index)
                    .ok_or("--format requires json, ndjson or csv")?
                    .clone();
            }
            _ if arg.starts_with("--format=") => {
                format = arg["--format=".len()..].to_string();
            }
            "--out" => {
                index += 1;
                out = Some(PathBuf::from(
                    args.get(index).ok_or("--out requires a path")?,
                ));
            }
            _ if arg.starts_with("--out=") => {
                out = Some(PathBuf::from(&arg["--out=".len()..]));
            }
            "--filter" => {
                index += 1;
                let raw = args.get(index).ok_or("--filter requires JSON")?;
                filter =
                    serde_json::from_str(raw).map_err(|e| format!("invalid --filter JSON: {e}"))?;
            }
            _ if arg.starts_with("--filter=") => {
                filter = serde_json::from_str(&arg["--filter=".len()..])
                    .map_err(|e| format!("invalid --filter JSON: {e}"))?;
            }
            "--limit" => {
                index += 1;
                limit = Some(
                    args.get(index)
                        .ok_or("--limit requires a number")?
                        .parse::<usize>()
                        .map_err(|e| format!("invalid --limit: {e}"))?,
                );
            }
            _ if arg.starts_with("--limit=") => {
                limit = Some(
                    arg["--limit=".len()..]
                        .parse::<usize>()
                        .map_err(|e| format!("invalid --limit: {e}"))?,
                );
            }
            _ if arg.starts_with('-') => return Err(format!("unknown export option: {arg}")),
            _ => positional.push(arg.clone()),
        }
        index += 1;
    }
    if positional.len() != 2 {
        return Err(USAGE.into());
    }
    if !matches!(format.as_str(), "json" | "ndjson" | "csv") {
        return Err(format!(
            "unsupported export format `{format}` (use json, ndjson or csv)"
        ));
    }
    let options = ExportOptions {
        data: PathBuf::from(&positional[0]),
        collection: positional[1].clone(),
        format,
        out,
        filter,
        limit,
    };
    let target = resolve_export_target(&options.data, &options.collection)?;
    match target {
        ExportTarget::Sharded {
            database,
            collection,
        } => {
            let sharded =
                nonodb_core::shard::ShardedCollection::open_read_only(&database, &collection)
                    .map_err(|error| error.to_string())?;
            let base = options.filter.clone();
            export_docs(
                move |cursor, page| {
                    let query = export_query(base.clone(), cursor, page);
                    sharded.find(&query).map_err(|error| error.to_string())
                },
                &options.format,
                options.out.as_deref(),
                options.limit,
            )
        }
        ExportTarget::Single {
            database,
            collection,
        } => {
            let store =
                nonodb_core::Store::open_read_only(&database).map_err(|error| error.to_string())?;
            let coll = store
                .collection(&collection)
                .map_err(|error| error.to_string())?;
            let base = options.filter.clone();
            export_docs(
                move |cursor, page| {
                    let query = export_query(base.clone(), cursor, page);
                    coll.find(&query).map_err(|error| error.to_string())
                },
                &options.format,
                options.out.as_deref(),
                options.limit,
            )
        }
    }
}

/// Offline `standard` → `columnar` migration.
///
/// New collections are one-shard columnar sharded catalogs by default;
/// `standard` is legacy read/write only and is never converted in place. This
/// command copies one legacy standard collection into a new one-shard sharded
/// columnar collection in the same database root, verifies
/// documents/checksum/history/indexes/TTL, and only drops the source when
/// `--drop-source` is explicit. The daemon must be stopped: the environment is
/// opened read-write with no daemon lock.
const MIGRATE_USAGE: &str = "usage: nonodb-cli migrate-collection <data-dir> <source> [target] \
[--verify] [--drop-source] [--dry-run] [--json]";

struct MigrateOptions {
    data: PathBuf,
    source: String,
    target: Option<String>,
    verify: bool,
    drop_source: bool,
    dry_run: bool,
    json: bool,
}

fn parse_migrate_options(args: &[String]) -> Result<MigrateOptions, String> {
    let mut positional = Vec::new();
    let mut verify = false;
    let mut drop_source = false;
    let mut dry_run = false;
    let mut json_out = false;
    for arg in args {
        match arg.as_str() {
            "--verify" => verify = true,
            "--drop-source" | "--drop_source" => drop_source = true,
            "--dry-run" | "--dry_run" => dry_run = true,
            "--json" => json_out = true,
            other if other.starts_with("--") => {
                return Err(format!("unknown option: {other}\n{MIGRATE_USAGE}"));
            }
            other => positional.push(other.to_string()),
        }
    }
    if positional.len() < 2 || positional.len() > 3 {
        return Err(MIGRATE_USAGE.into());
    }
    let data = PathBuf::from(&positional[0]);
    let source = positional[1].clone();
    let target = positional.get(2).cloned();
    if target.as_deref() == Some(source.as_str()) {
        return Err(format!(
            "migration_target_invalid: target must differ from the source collection\n{MIGRATE_USAGE}"
        ));
    }
    if dry_run && drop_source {
        return Err("--drop-source cannot be combined with --dry-run".into());
    }
    Ok(MigrateOptions {
        data,
        source,
        target,
        verify,
        drop_source,
        dry_run,
        json: json_out,
    })
}

fn migration_error(code: &str, message: impl Into<String>) -> (String, String) {
    (code.to_string(), message.into())
}

fn run_migration(options: &MigrateOptions) -> Result<Value, (String, String)> {
    let database = database_dir(&options.data).map_err(|err| {
        migration_error(
            "migration_data_dir",
            format!("{} ({err})", options.data.display()),
        )
    })?;
    let store = nonodb_core::Store::open(&database)
        .map_err(|err| migration_error(err.code(), err.to_string()))?;

    let source_profile = store
        .collection_profile(&options.source)
        .map_err(|err| migration_error(err.code(), err.to_string()))?;
    let Some(source_profile) = source_profile else {
        return Err(migration_error(
            "migration_source_missing",
            format!(
                "collection `{}` does not exist in {}",
                options.source,
                database.display()
            ),
        ));
    };
    if source_profile != nonodb_core::CollectionProfile::Standard {
        return Err(migration_error(
            "migration_source_not_standard",
            format!(
                "collection `{}` is `{}`; only legacy standard collections migrate to columnar",
                options.source,
                source_profile.as_str()
            ),
        ));
    }

    let target = options
        .target
        .clone()
        .unwrap_or_else(|| format!("{}_columnar", options.source));
    if store
        .collection_profile(&target)
        .map_err(|err| migration_error(err.code(), err.to_string()))?
        .is_some()
    {
        return Err(migration_error(
            "migration_target_exists",
            format!(
                "target collection `{target}` already exists; choose another name (the source is untouched)"
            ),
        ));
    }
    if store
        .sharded_catalog(&target)
        .map_err(|err| migration_error(err.code(), err.to_string()))?
        .is_some()
        || database.join(&target).exists()
    {
        return Err(migration_error(
            "migration_target_exists",
            format!(
                "target collection `{target}` already exists as a sharded collection or catalog directory"
            ),
        ));
    }

    if options.dry_run {
        let documents = store
            .collection(&options.source)
            .and_then(|coll| coll.count(&json!({})))
            .map_err(|err| migration_error(err.code(), err.to_string()))?;
        return Ok(json!({
            "ok": true,
            "dry_run": true,
            "source": options.source,
            "source_profile": source_profile.as_str(),
            "target": target,
            "target_profile": "columnar",
            "target_sharded": true,
            "target_shard_count": 1,
            "documents": documents,
            "database": database,
            "verified": false,
            "note": "no changes written",
        }));
    }

    let settings = nonodb_core::columnar::Settings::default();
    let report = nonodb_core::migration::migrate_to_columnar(
        &store,
        &options.source,
        &store,
        &target,
        &settings,
    )
    .map_err(|err| migration_error(err.code(), err.to_string()))?;

    let mut dropped = false;
    if options.drop_source {
        store
            .drop_collection(&report.source)
            .map_err(|err| migration_error(err.code(), err.to_string()))?;
        dropped = store
            .collection_profile(&report.source)
            .map_err(|err| migration_error(err.code(), err.to_string()))?
            .is_none();
        if !dropped {
            return Err(migration_error(
                "migration_drop_source_failed",
                format!(
                    "target `{}` is complete but the source `{}` still exists",
                    report.target, report.source
                ),
            ));
        }
    }

    let target_shard_count = store
        .sharded_catalog(&report.target)
        .map_err(|err| migration_error(err.code(), err.to_string()))?
        .map(|catalog| catalog.shards.len())
        .unwrap_or(0);
    let mut out = json!({
        "ok": true,
        "dry_run": false,
        "source": report.source,
        "source_profile": "standard",
        "target": report.target,
        "target_profile": "columnar",
        "target_sharded": target_shard_count == 1,
        "target_shard_count": target_shard_count,
        "documents": report.documents,
        "database": database,
        "source_dropped": dropped,
        "verified": true,
    });
    if options.verify {
        out["verification"] = json!({
            "documents": report.documents,
            "checksum": report.checksum,
            "history_ids": report.history_ids,
            "history_max_versions": report.history_max_versions,
            "indexes": report.indexes,
            "text_indexes": report.text_indexes,
            "fuzzy_indexes": report.fuzzy_indexes,
            "vector_indexes": report.vector_indexes,
            "ttl_seconds": report.ttl_seconds,
            "ttl_field": report.ttl_field,
            "counts_checksum_history_indexes_ttl": "equal",
        });
    }
    Ok(out)
}

fn migrate_collection_cmd(args: &[String]) -> Result<(), String> {
    let options = parse_migrate_options(args)?;
    match run_migration(&options) {
        Ok(report) => {
            if options.json {
                println!("{}", serde_json::to_string_pretty(&report).unwrap());
            } else {
                let target = report["target"].as_str().unwrap_or_default();
                let source = report["source"].as_str().unwrap_or_default();
                if report["dry_run"].as_bool() == Some(true) {
                    println!(
                        "dry run: {source} -> {target}, {} documents, nothing written",
                        report["documents"]
                    );
                } else {
                    println!(
                        "migrated {source} -> {target}: {} documents verified",
                        report["documents"]
                    );
                    if let Some(verification) = report.get("verification") {
                        println!(
                            "  checksum {} · history ids {} · indexes {} · ttl {}{}",
                            verification["checksum"].as_str().unwrap_or("-"),
                            verification["history_ids"],
                            verification["indexes"],
                            verification["ttl_seconds"],
                            verification["ttl_field"]
                                .as_str()
                                .map(|field| format!(" ({field})"))
                                .unwrap_or_default(),
                        );
                    }
                    if report["source_dropped"].as_bool() == Some(true) {
                        println!("  source collection dropped (--drop-source)");
                    } else {
                        println!("  source untouched; drop it with --drop-source");
                    }
                }
            }
            Ok(())
        }
        Err((code, message)) => {
            if options.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "ok": false,
                        "error": {"code": code, "message": message},
                    }))
                    .unwrap()
                );
                std::process::exit(1);
            }
            Err(format!("{code}: {message}"))
        }
    }
}

fn resolve_export_target(data: &Path, collection: &str) -> Result<ExportTarget, String> {
    let nested = data.join(collection);
    if nested.join("catalog.json").is_file() {
        return Ok(ExportTarget::Sharded {
            database: data.to_path_buf(),
            collection: collection.to_string(),
        });
    }
    if data.join("catalog.json").is_file()
        && data.file_name().and_then(|name| name.to_str()) == Some(collection)
    {
        return Ok(ExportTarget::Sharded {
            database: data
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf(),
            collection: collection.to_string(),
        });
    }
    if data.join("data.mdb").is_file() {
        return Ok(ExportTarget::Single {
            database: data.to_path_buf(),
            collection: collection.to_string(),
        });
    }
    let selected = data.join(selected_database());
    if selected.join(collection).join("catalog.json").is_file() {
        return Ok(ExportTarget::Sharded {
            database: selected,
            collection: collection.to_string(),
        });
    }
    if selected.join("data.mdb").is_file() {
        return Ok(ExportTarget::Single {
            database: selected,
            collection: collection.to_string(),
        });
    }
    let default = data.join("default");
    if default.join(collection).join("catalog.json").is_file() {
        return Ok(ExportTarget::Sharded {
            database: default,
            collection: collection.to_string(),
        });
    }
    if default.join("data.mdb").is_file() {
        return Ok(ExportTarget::Single {
            database: default,
            collection: collection.to_string(),
        });
    }
    Err(format!(
        "missing data.mdb or {collection}/catalog.json in {}",
        data.display()
    ))
}

fn export_query(
    base: Value,
    cursor: Option<Value>,
    limit: usize,
) -> nonodb_core::collection::FindQuery {
    let filter = match cursor {
        Some(cursor) => json!({"$and": [base, {"_id": {"$gt": cursor}}]}),
        None => base,
    };
    nonodb_core::collection::FindQuery {
        filter,
        projection: None,
        sort: vec![("_id".to_string(), 1)],
        skip: 0,
        limit: Some(limit),
        comment: Some("nonodb-cli export".into()),
        max_time_ms: None,
        hint: None,
    }
}

const EXPORT_PAGE: usize = 1000;

fn export_docs<F>(
    mut fetch: F,
    format: &str,
    out: Option<&Path>,
    limit: Option<usize>,
) -> Result<(), String>
where
    F: FnMut(Option<Value>, usize) -> Result<Vec<Value>, String>,
{
    let mut sink: Box<dyn Write> = match out {
        Some(path) => Box::new(std::io::BufWriter::new(
            std::fs::File::create(path).map_err(|e| format!("create {}: {e}", path.display()))?,
        )),
        None => Box::new(std::io::BufWriter::new(std::io::stdout())),
    };
    if format == "csv" {
        export_csv(&mut fetch, &mut sink, limit)
    } else {
        export_stream(&mut fetch, format, &mut sink, limit)
    }
}

fn export_stream<F>(
    fetch: &mut F,
    format: &str,
    sink: &mut dyn Write,
    limit: Option<usize>,
) -> Result<(), String>
where
    F: FnMut(Option<Value>, usize) -> Result<Vec<Value>, String>,
{
    let mut cursor = None;
    let mut emitted = 0usize;
    let mut first = true;
    if format == "json" {
        sink.write_all(b"[").map_err(|e| e.to_string())?;
    }
    loop {
        let want = match limit {
            Some(limit) if emitted >= limit => break,
            Some(limit) => (limit - emitted).clamp(1, EXPORT_PAGE),
            None => EXPORT_PAGE,
        };
        let docs = fetch(cursor.clone(), want)?;
        let count = docs.len();
        for doc in docs {
            if limit.is_some_and(|limit| emitted >= limit) {
                break;
            }
            cursor = doc.get("_id").cloned();
            match format {
                "json" => {
                    if !first {
                        sink.write_all(b",\n").map_err(|e| e.to_string())?;
                    }
                    first = false;
                    serde_json::to_writer(&mut *sink, &doc).map_err(|e| e.to_string())?;
                }
                _ => {
                    serde_json::to_writer(&mut *sink, &doc).map_err(|e| e.to_string())?;
                    sink.write_all(b"\n").map_err(|e| e.to_string())?;
                }
            }
            emitted += 1;
        }
        if count < want {
            break;
        }
    }
    if format == "json" {
        sink.write_all(b"\n]\n").map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn export_csv<F>(fetch: &mut F, sink: &mut dyn Write, limit: Option<usize>) -> Result<(), String>
where
    F: FnMut(Option<Value>, usize) -> Result<Vec<Value>, String>,
{
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_nanos())
        .unwrap_or(0);
    let spool = std::env::temp_dir().join(format!(
        "nonodb-export-{}-{stamp}.ndjson",
        std::process::id()
    ));
    let mut spool_file = std::io::BufWriter::new(
        std::fs::File::create(&spool).map_err(|e| format!("create {}: {e}", spool.display()))?,
    );
    let mut columns: Vec<String> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let result = (|| -> Result<(), String> {
        let mut cursor = None;
        let mut emitted = 0usize;
        loop {
            let want = match limit {
                Some(limit) if emitted >= limit => break,
                Some(limit) => (limit - emitted).clamp(1, EXPORT_PAGE),
                None => EXPORT_PAGE,
            };
            let docs = fetch(cursor.clone(), want)?;
            let count = docs.len();
            for doc in docs {
                if limit.is_some_and(|limit| emitted >= limit) {
                    break;
                }
                cursor = doc.get("_id").cloned();
                if let Some(object) = doc.as_object() {
                    for key in object.keys() {
                        if seen.insert(key.clone()) {
                            columns.push(key.clone());
                        }
                    }
                }
                serde_json::to_writer(&mut spool_file, &doc).map_err(|e| e.to_string())?;
                spool_file.write_all(b"\n").map_err(|e| e.to_string())?;
                emitted += 1;
            }
            if count < want {
                break;
            }
        }
        spool_file.flush().map_err(|e| e.to_string())?;
        sink.write_all(csv_row(&columns).as_bytes())
            .map_err(|e| e.to_string())?;
        let reader = std::io::BufReader::new(
            std::fs::File::open(&spool).map_err(|e| format!("open {}: {e}", spool.display()))?,
        );
        for line in reader.lines() {
            let line = line.map_err(|e| e.to_string())?;
            if line.is_empty() {
                continue;
            }
            let doc: Value = serde_json::from_str(&line).map_err(|e| e.to_string())?;
            let values: Vec<String> = columns
                .iter()
                .map(|column| csv_field(doc.get(column)))
                .collect();
            sink.write_all(csv_row(&values).as_bytes())
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    })();
    let _ = std::fs::remove_file(&spool);
    result
}

fn csv_row(values: &[String]) -> String {
    let mut line = values
        .iter()
        .map(|value| format!("\"{}\"", value.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(",");
    line.push('\n');
    line
}

fn csv_field(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
    }
}

fn backup(data: &Path, out_dir: &Path, with_sidecars: bool) -> Result<(), String> {
    std::fs::create_dir_all(out_dir).map_err(|e| e.to_string())?;
    let out = out_dir.join("data.mdb");
    let env = unsafe {
        EnvOpenOptions::new()
            .flags(EnvFlags::READ_ONLY)
            .open(data)
            .map_err(|e| e.to_string())?
    };
    let file = env
        .copy_to_file(&out, CompactionOption::Enabled)
        .map_err(|e| e.to_string())?;
    file.sync_all().map_err(|e| e.to_string())?;
    eprintln!("backup: {} -> {}", data.display(), out.display());
    if with_sidecars {
        copy_search_sidecars(data, out_dir)?;
    }
    Ok(())
}

/// Copies derived search files after the LMDB snapshot. They are immutable and
/// content-addressed, so a file created after the snapshot is an unused extra,
/// while a file referenced by the snapshot remains valid.
fn copy_search_sidecars(source: &Path, target: &Path) -> Result<(), String> {
    for name in ["search", "vector-ann"] {
        let from = source.join(name);
        if !from.is_dir() {
            continue;
        }
        let to = target.join(name);
        let _ = std::fs::remove_dir_all(&to);
        copy_tree(&from, &to)?;
        eprintln!("backup sidecars: {} -> {}", from.display(), to.display());
    }
    Ok(())
}

fn copy_tree(source: &Path, target: &Path) -> Result<(), String> {
    std::fs::create_dir_all(target).map_err(|e| e.to_string())?;
    for entry in std::fs::read_dir(source).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let from = entry.path();
        let to = target.join(entry.file_name());
        let ty = entry.file_type().map_err(|e| e.to_string())?;
        if ty.is_dir() {
            copy_tree(&from, &to)?;
        } else if ty.is_file() {
            std::fs::copy(&from, &to).map_err(|e| format!("copy {}: {e}", from.display()))?;
        }
    }
    Ok(())
}

fn restore_search_sidecars(
    source: &Path,
    target: &Path,
    identity: Option<&str>,
) -> Result<(), String> {
    for name in ["search", "vector-ann"] {
        let from = source.join(name);
        if !from.is_dir() {
            continue;
        }
        let to = target.join(name);
        let _ = std::fs::remove_dir_all(&to);
        restore_tree(&from, &to, identity)?;
        eprintln!("restore sidecars: {} -> {}", from.display(), to.display());
    }
    Ok(())
}

fn restore_tree(source: &Path, target: &Path, identity: Option<&str>) -> Result<(), String> {
    std::fs::create_dir_all(target).map_err(|e| e.to_string())?;
    for entry in std::fs::read_dir(source).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let from = entry.path();
        let ty = entry.file_type().map_err(|e| e.to_string())?;
        if ty.is_dir() {
            restore_tree(&from, &target.join(entry.file_name()), identity)?;
        } else if ty.is_file() {
            if from.extension().is_some_and(|extension| extension == "age") {
                let identity = identity.ok_or_else(|| {
                    format!(
                        "encrypted sidecar {} requires NONODB_BACKUP_IDENTITY_FILE",
                        from.display()
                    )
                })?;
                let to = target.join(
                    from.file_stem()
                        .ok_or_else(|| format!("invalid sidecar name: {}", from.display()))?,
                );
                nonodb_core::backup_crypto::decrypt_file(&from, &to, identity)
                    .map_err(|e| format!("decrypt sidecar {}: {e}", from.display()))?;
            } else {
                let to = target.join(entry.file_name());
                std::fs::copy(&from, &to).map_err(|e| format!("copy {}: {e}", from.display()))?;
            }
        }
    }
    Ok(())
}

fn verify_backup_cmd(backup: &Path, as_json: bool) -> Result<(), String> {
    if archive_age::is_encrypted(backup) {
        return Err(format!(
            "encrypted_archive path={} error=verify-backup verifies unencrypted backups; restore with NONODB_BACKUP_IDENTITY_FILE",
            backup.display()
        ));
    }
    let manifest_path = backup.join("manifest.json");
    let raw = match std::fs::read(&manifest_path) {
        Ok(raw) => raw,
        Err(error) => {
            return Err(format!(
                "missing {} in {}: {error}",
                nonodb_core::verify::MANIFEST_FILE,
                backup.display()
            ));
        }
    };
    let manifest: Value = serde_json::from_slice(&raw)
        .map_err(|error| format!("invalid {}: {error}", manifest_path.display()))?;
    match manifest.get("kind").and_then(Value::as_str) {
        Some("nonodb-root-backup") => {
            let summary = verify_root_backup(backup, &manifest)?;
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&summary).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "verified: {} ({} entries, {} documents)",
                    backup.display(),
                    summary["entries_verified"],
                    summary["documents"]
                );
            }
        }
        Some("nonodb-instance-backup") => {
            let summary = verify_instance_backup(backup, &manifest)?;
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&summary).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "verified: {} ({} databases, {} documents)",
                    backup.display(),
                    summary["databases_verified"],
                    summary["documents"]
                );
            }
        }
        _ => {
            let checked = nonodb_core::verify_backup(backup).map_err(|e| e.to_string())?;
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&checked).map_err(|e| e.to_string())?
                );
            } else {
                eprintln!(
                    "manifest: source={} created_at_ms={} size={} sha256={}",
                    checked.manifest.source,
                    checked.manifest.created_at_ms,
                    checked.manifest.data_size,
                    checked.manifest.sha256
                );
                print_report(&checked.report);
            }
        }
    }
    Ok(())
}

fn verify_root_backup(backup: &Path, manifest: &Value) -> Result<Value, String> {
    if manifest.get("version").and_then(Value::as_u64) != Some(1) {
        return Err(format!(
            "manifest_invalid path={} error=unsupported version",
            backup.join("manifest.json").display()
        ));
    }
    if manifest
        .get("failed_entries")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        != 0
    {
        return Err(format!(
            "manifest_invalid path={} error=backup contains failed entries",
            backup.join("manifest.json").display()
        ));
    }
    let entries = manifest
        .get("entries")
        .and_then(Value::as_array)
        .ok_or("manifest_invalid error=entries is not an array")?;
    let mut verified = Vec::with_capacity(entries.len());
    let mut documents = 0u64;
    let mut shards = 0u64;
    for entry in entries {
        let summary = verify_tree_entry(backup, entry)?;
        documents = documents.saturating_add(summary["documents"].as_u64().unwrap_or(0));
        shards = shards.saturating_add(summary["shards"].as_u64().unwrap_or(0));
        verified.push(summary);
    }
    Ok(json!({
        "version": 1,
        "kind": "nonodb-root-backup",
        "path": backup.display().to_string(),
        "entries_total": manifest["entries_total"],
        "entries_verified": verified.len(),
        "documents": documents,
        "shards": shards,
        "entries": verified,
    }))
}

fn verify_instance_backup(backup: &Path, manifest: &Value) -> Result<Value, String> {
    if manifest.get("version").and_then(Value::as_u64) != Some(1) {
        return Err("manifest_invalid error=unsupported instance version".into());
    }
    let databases = manifest
        .get("databases")
        .and_then(Value::as_array)
        .ok_or("manifest_invalid error=databases is not an array")?;
    if databases.is_empty() {
        return Err("manifest_invalid error=instance backup contains no databases".into());
    }
    let mut verified = Vec::with_capacity(databases.len());
    let mut documents = 0u64;
    let mut shards = 0u64;
    for item in databases {
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .ok_or("manifest_invalid error=database entry has no name")?;
        let database_root = safe_manifest_path(backup, name, "database")?;
        // Validate every manifest hash before the deep LMDB walk so a
        // corrupted shard is refused with a typed, shard-naming error.
        let kind = item.get("kind").and_then(Value::as_str).unwrap_or("single");
        check_tree_artifact(
            &format!("entry={name}"),
            &database_root.join("data.mdb"),
            item.get("data_size").and_then(Value::as_u64),
            item.get("sha256").and_then(Value::as_str),
        )?;
        if kind == "database" {
            verify_entry_sharded(&database_root, name, item)?;
        }
        let checked = nonodb_core::verify_backup(&database_root).map_err(|e| e.to_string())?;
        let entry_documents = checked.report.documents;
        if let Some(expected) = item.get("documents").and_then(Value::as_u64) {
            if expected != entry_documents {
                return Err(format!(
                    "document_count_mismatch entry={name} expected={expected} actual={entry_documents}"
                ));
            }
        }
        let entry_shards = checked
            .report
            .sharded
            .values()
            .map(|value| value.shards.len() as u64)
            .sum::<u64>();
        let mut summary = verify_tree_entry_summary(name, kind, entry_documents, entry_shards);
        summary["sha256"] = json!(checked.manifest.sha256);
        summary["created_at_ms"] = json!(checked.manifest.created_at_ms);
        documents = documents.saturating_add(entry_documents);
        shards = shards.saturating_add(entry_shards);
        verified.push(summary);
    }
    Ok(json!({
        "version": 1,
        "kind": "nonodb-instance-backup",
        "path": backup.display().to_string(),
        "databases_total": databases.len(),
        "databases_verified": verified.len(),
        "documents": documents,
        "shards": shards,
        "databases": verified,
    }))
}

fn verify_tree_entry(image: &Path, entry: &Value) -> Result<Value, String> {
    let name = entry
        .get("name")
        .and_then(Value::as_str)
        .ok_or("manifest_invalid error=entry has no name")?;
    let kind = entry
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("single");
    let root = safe_manifest_path(image, name, "entry")?;
    match kind {
        "single" | "database" => {
            check_tree_artifact(
                &format!("entry={name}"),
                &root.join("data.mdb"),
                entry.get("data_size").and_then(Value::as_u64),
                entry.get("sha256").and_then(Value::as_str),
            )?;
            if kind == "database" {
                verify_entry_sharded(&root, name, entry)?;
            }
            let report = nonodb_core::verify_data_dir(&root).map_err(|e| e.to_string())?;
            let documents = report.documents;
            if let Some(expected) = entry.get("documents").and_then(Value::as_u64) {
                if expected != documents {
                    return Err(format!(
                        "document_count_mismatch entry={name} expected={expected} actual={documents}"
                    ));
                }
            }
            let shards = report
                .sharded
                .values()
                .map(|value| value.shards.len() as u64)
                .sum::<u64>();
            Ok(verify_tree_entry_summary(name, kind, documents, shards))
        }
        "sharded" => verify_sharded_image_entry(&root, name, entry),
        other => Err(format!(
            "manifest_invalid entry={name} error=unsupported kind `{other}`"
        )),
    }
}

fn verify_tree_entry_summary(name: &str, kind: &str, documents: u64, shards: u64) -> Value {
    json!({
        "name": name,
        "kind": kind,
        "documents": documents,
        "shards": shards,
    })
}

/// Verifies a sharded collection entry whose catalog and shards are the entry
/// root itself (a top-level `ROOT/<collection>/catalog.json`).
fn verify_sharded_image_entry(root: &Path, name: &str, entry: &Value) -> Result<Value, String> {
    let catalog = nonodb_core::shard::read_catalog(root).map_err(|e| {
        format!(
            "missing_artifact entry={name} path={} error={e}",
            root.join("catalog.json").display()
        )
    })?;
    check_tree_artifact(
        &format!("entry={name} catalog={}", catalog.collection),
        &root.join("catalog.json"),
        None,
        entry.pointer("/catalog/sha256").and_then(Value::as_str),
    )?;
    if let Some(expected_version) = entry.get("catalog_version").and_then(Value::as_u64) {
        if expected_version != catalog.version {
            return Err(format!(
                "catalog_mismatch entry={name} expected_version={expected_version} actual_version={}",
                catalog.version
            ));
        }
    }
    check_tree_artifact(
        &format!("entry={name} catalog_lock={}", catalog.collection),
        &root.join("CATALOG.lock"),
        None,
        entry
            .pointer("/catalog_lock/sha256")
            .and_then(Value::as_str),
    )?;
    let shards = entry
        .get("shards")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("manifest_invalid entry={name} error=shards is not an array"))?;
    if let Some(expected) = entry
        .pointer("/catalog/shard_count")
        .and_then(Value::as_u64)
    {
        if expected != catalog.shards.len() as u64 {
            return Err(format!(
                "catalog_mismatch entry={name} expected_shards={expected} actual_shards={}",
                catalog.shards.len()
            ));
        }
    }
    let mut documents = 0u64;
    for shard in shards {
        let relative = shard
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("manifest_invalid entry={name} error=shard has no path"))?;
        let shard_root =
            safe_manifest_path(root, relative, &format!("entry={name} shard={relative}"))?;
        check_tree_artifact(
            &format!("entry={name} shard={relative}"),
            &shard_root.join("data.mdb"),
            shard.get("data_size").and_then(Value::as_u64),
            shard.get("sha256").and_then(Value::as_str),
        )?;
        let report = nonodb_core::verify_data_dir(&shard_root).map_err(|e| e.to_string())?;
        let rows = report
            .collections
            .get(&catalog.collection)
            .map(|value| value.documents)
            .unwrap_or(0);
        if let Some(expected) = shard.get("documents").and_then(Value::as_u64) {
            if expected != rows {
                return Err(format!(
                    "document_count_mismatch entry={name} shard={relative} expected={expected} actual={rows}"
                ));
            }
        }
        documents = documents.saturating_add(rows);
    }
    if let Some(expected) = entry.get("documents").and_then(Value::as_u64) {
        if expected != documents {
            return Err(format!(
                "document_count_mismatch entry={name} expected={expected} actual={documents}"
            ));
        }
    }
    Ok(json!({
        "name": name,
        "kind": "sharded",
        "collection": catalog.collection,
        "catalog_version": catalog.version,
        "documents": documents,
        "shards": catalog.shards.len() as u64,
    }))
}

/// Validates the nested sharded collections of a database entry. Shard paths
/// are relative to the database root, matching the whole-root manifest.
fn verify_entry_sharded(
    database_root: &Path,
    entry_name: &str,
    entry: &Value,
) -> Result<(), String> {
    let Some(collections) = entry.get("sharded").and_then(Value::as_array) else {
        return Ok(());
    };
    for nested in collections {
        let name = nested.get("name").and_then(Value::as_str).ok_or_else(|| {
            format!("manifest_invalid entry={entry_name} error=sharded entry has no name")
        })?;
        let collection_root = safe_manifest_path(
            database_root,
            name,
            &format!("entry={entry_name} collection={name}"),
        )?;
        check_tree_artifact(
            &format!("entry={entry_name} collection={name} artifact=catalog"),
            &collection_root.join("catalog.json"),
            None,
            nested.pointer("/catalog/sha256").and_then(Value::as_str),
        )?;
        check_tree_artifact(
            &format!("entry={entry_name} collection={name} artifact=catalog_lock"),
            &collection_root.join("CATALOG.lock"),
            None,
            nested
                .pointer("/catalog_lock/sha256")
                .and_then(Value::as_str),
        )?;
        let catalog = nonodb_core::shard::read_catalog(&collection_root).map_err(|e| {
            format!("catalog_invalid entry={entry_name} collection={name} error={e}")
        })?;
        if let Some(expected) = nested.get("catalog_version").and_then(Value::as_u64) {
            if expected != catalog.version {
                return Err(format!(
                    "catalog_mismatch entry={entry_name} collection={name} expected_version={expected} actual_version={}",
                    catalog.version
                ));
            }
        }
        let shards = nested.get("shards").and_then(Value::as_array).ok_or_else(|| {
            format!("manifest_invalid entry={entry_name} collection={name} error=shards is not an array")
        })?;
        if let Some(expected) = nested
            .pointer("/catalog/shard_count")
            .and_then(Value::as_u64)
        {
            if expected != catalog.shards.len() as u64 {
                return Err(format!(
                    "catalog_mismatch entry={entry_name} collection={name} expected_shards={expected} actual_shards={}",
                    catalog.shards.len()
                ));
            }
        }
        for shard in shards {
            let relative = shard.get("path").and_then(Value::as_str).ok_or_else(|| {
                format!(
                    "manifest_invalid entry={entry_name} collection={name} error=shard has no path"
                )
            })?;
            let shard_root = safe_manifest_path(
                database_root,
                relative,
                &format!("entry={entry_name} shard={relative}"),
            )?;
            check_tree_artifact(
                &format!("entry={entry_name} shard={relative}"),
                &shard_root.join("data.mdb"),
                shard.get("data_size").and_then(Value::as_u64),
                shard.get("sha256").and_then(Value::as_str),
            )?;
        }
    }
    Ok(())
}

fn check_tree_artifact(
    label: &str,
    path: &Path,
    expected_size: Option<u64>,
    expected_sha256: Option<&str>,
) -> Result<(), String> {
    if !path.is_file() {
        return Err(format!("missing_artifact {label} path={}", path.display()));
    }
    let actual_size = std::fs::metadata(path)
        .map_err(|e| format!("missing_artifact {label} path={} error={e}", path.display()))?
        .len();
    if let Some(expected) = expected_size {
        if expected != actual_size {
            return Err(format!(
                "size_mismatch {label} path={} expected={expected} actual={actual_size}",
                path.display()
            ));
        }
    }
    if let Some(expected) = expected_sha256.filter(|value| !value.is_empty()) {
        let actual = nonodb_core::verify::sha256_file(path).map_err(|e| e.to_string())?;
        if actual != expected {
            return Err(format!(
                "hash_mismatch {label} path={} expected={expected} actual={actual}",
                path.display()
            ));
        }
    }
    Ok(())
}

/// Joins an untrusted manifest path to a trusted root, rejecting traversal.
fn safe_manifest_path(base: &Path, relative: &str, label: &str) -> Result<PathBuf, String> {
    use std::path::Component;
    let path = Path::new(relative);
    if relative.is_empty()
        || path.is_absolute()
        || path.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(format!(
            "manifest_invalid {label} error=path outside backup: {relative:?}"
        ));
    }
    Ok(base.join(path))
}

fn inspect(data: &Path, only: Option<&str>) -> Result<(), String> {
    if data.join("catalog.json").is_file() && !data.join("data.mdb").is_file() {
        let name = data
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| format!("invalid sharded path: {}", data.display()))?;
        let parent = data.parent().unwrap_or_else(|| Path::new("."));
        return inspect_sharded_collection(parent, name, only).map(|_| ());
    }
    if data.join("data.mdb").is_file() {
        return inspect_database(data, only).map(|_| ());
    }

    // A mixed root can contain legacy/single database environments, databases
    // with nested sharded collections and top-level sharded catalogs. Walk all
    // of them so `inspect ROOT` does not silently report only `default`.
    let mut children: Vec<_> = std::fs::read_dir(data)
        .map_err(|e| e.to_string())?
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|ty| ty.is_dir()))
        .collect();
    children.sort_by_key(|entry| entry.file_name());
    let mut total = 0u64;
    let mut inspected = 0usize;
    for child in children {
        let path = child.path();
        let name = child.file_name().to_string_lossy().into_owned();
        if path.join("data.mdb").is_file() {
            total = total.saturating_add(inspect_database(&path, only)?);
            inspected += 1;
        } else if path.join("catalog.json").is_file() {
            total = total.saturating_add(inspect_sharded_collection(data, &name, only)?);
            inspected += 1;
        }
    }
    if inspected == 0 {
        return Err(format!(
            "missing data.mdb or catalog.json in {} (also looked for {}/<database>/data.mdb; use --db or pass the database directory)",
            data.display(),
            data.display()
        ));
    }
    println!("total: {total} docs across {inspected} entries");
    Ok(())
}

fn inspect_sharded_collection(
    parent: &Path,
    name: &str,
    only: Option<&str>,
) -> Result<u64, String> {
    if only.is_some_and(|wanted| wanted != name) {
        return Ok(0);
    }
    let sharded = nonodb_core::shard::ShardedCollection::open_read_only(parent, name)
        .map_err(|e| e.to_string())?;
    let stats = sharded.stats().map_err(|e| e.to_string())?;
    println!("data: {}", parent.display());
    println!("collections: 1");
    println!(
        "  {name}: {} docs (sharded columnar, {} shards: {} buckets, {} data bytes, {} open, {} sealed, {} raw bytes, {} raw rows)",
        stats.rows,
        stats.shards,
        stats.buckets,
        stats.data_bytes,
        stats.open_bytes,
        stats.sealed_bytes,
        stats.raw_bytes,
        stats.raw_rows,
    );
    Ok(stats.rows)
}

fn inspect_database(data: &Path, only: Option<&str>) -> Result<u64, String> {
    let env = unsafe {
        EnvOpenOptions::new()
            .flags(EnvFlags::READ_ONLY)
            .max_dbs(nonodb_core::MAX_DBS)
            .open(data)
            .map_err(|e| e.to_string())?
    };
    let rtxn = env.read_txn().map_err(|e| e.to_string())?;
    let meta = env
        .open_database::<Bytes, Bytes>(&rtxn, Some("meta"))
        .map_err(|e| e.to_string())?
        .ok_or("missing meta database")?;
    let mut colls = Vec::new();
    for item in meta.iter(&rtxn).map_err(|e| e.to_string())? {
        let (k, _) = item.map_err(|e| e.to_string())?;
        if let Ok(k) = std::str::from_utf8(k) {
            if let Some(name) = k.strip_prefix("collection:") {
                colls.push(name.to_string());
            }
        }
    }
    // A catalog written by an offline tool (or a daemon that has not
    // reconciled its registry yet) may not be in `meta`; inspect is a file
    // tool, so discover every nested `catalog.json` on disk as well.
    let mut extra = Vec::new();
    for entry in std::fs::read_dir(data).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        if !entry.file_type().is_ok_and(|ty| ty.is_dir()) {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if entry.path().join("catalog.json").is_file()
            && !colls.iter().any(|existing| existing == &name)
        {
            extra.push(name);
        }
    }
    extra.sort();
    colls.extend(extra);

    println!("data: {}", data.display());
    println!("collections: {}", colls.len());
    let mut total = 0u64;
    for name in colls {
        if only.is_some_and(|o| o != name) {
            continue;
        }
        let profile = meta
            .get(&rtxn, format!("profile:{name}").as_bytes())
            .map_err(|e| e.to_string())?
            .and_then(|raw| std::str::from_utf8(raw).ok())
            .unwrap_or("standard")
            .to_string();
        if data.join(&name).join("catalog.json").is_file() {
            // A sharded collection has no collection database of its own; its
            // rows live in `shard-*/data.mdb` under the catalog. Reading the
            // database env would print `0 docs` forever.
            let sharded = nonodb_core::shard::ShardedCollection::open_read_only(data, &name)
                .map_err(|e| e.to_string())?;
            let stats = sharded.stats().map_err(|e| e.to_string())?;
            println!(
                "  {name}: {} docs (sharded columnar, {} shards: {} buckets, {} data bytes, {} open, {} sealed, {} raw bytes, {} raw rows)",
                stats.rows,
                stats.shards,
                stats.buckets,
                stats.data_bytes,
                stats.open_bytes,
                stats.sealed_bytes,
                stats.raw_bytes,
                stats.raw_rows,
            );
            total = total.saturating_add(stats.rows);
            continue;
        }
        if profile == "columnar" {
            let stats =
                nonodb_core::columnar::stats(&rtxn, &env, &name).map_err(|e| e.to_string())?;
            println!(
                "  {name}: {} docs ({profile}, {} buckets: {} open, {} sealed, {} id entries, {} deletes, {} data bytes, {} raw bytes, {} raw rows)",
                stats.rows,
                stats.buckets,
                stats.open_buckets,
                stats.sealed_buckets,
                stats.id_entries,
                stats.deletes,
                stats.data_bytes,
                stats.raw_bytes,
                stats.raw_rows,
            );
            total = total.saturating_add(stats.rows);
            continue;
        }
        if let Some(db) = env
            .open_database::<Bytes, Bytes>(&rtxn, Some(&name))
            .map_err(|e| e.to_string())?
        {
            let entries = db.stat(&rtxn).map_err(|e| e.to_string())?.entries;
            println!("  {name}: {entries} docs ({profile})");
            total = total.saturating_add(entries as u64);
        }
    }
    let _ = rtxn.commit();
    Ok(total)
}

#[derive(Debug)]
struct RestoreOptions {
    backup: PathBuf,
    data: PathBuf,
    force: bool,
    verify: bool,
    to_ms: Option<u64>,
    wal: Option<PathBuf>,
    only: Vec<String>,
    collection: Option<String>,
    repair: bool,
}

fn parse_restore_options(args: &[String]) -> Result<RestoreOptions, String> {
    let mut backup = None;
    let mut data = None;
    let mut force = false;
    let mut verify = false;
    let mut to_ms = None;
    let mut wal = None;
    let mut only = Vec::new();
    let mut collection = None;
    let mut repair = false;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        match arg.as_str() {
            "--force" => force = true,
            "--verify" => verify = true,
            "--repair" => repair = true,
            "--to" => {
                index += 1;
                let raw = args
                    .get(index)
                    .ok_or("--to requires an RFC3339 timestamp or Unix milliseconds")?;
                to_ms = Some(parse_restore_timestamp(raw)?);
            }
            _ if arg.starts_with("--to=") => {
                to_ms = Some(parse_restore_timestamp(&arg["--to=".len()..])?);
            }
            "--wal" => {
                index += 1;
                wal = Some(PathBuf::from(
                    args.get(index).ok_or("--wal requires a WAL directory")?,
                ));
            }
            _ if arg.starts_with("--wal=") => {
                wal = Some(PathBuf::from(&arg["--wal=".len()..]));
            }
            "--only" => {
                index += 1;
                let raw = args.get(index).ok_or("--only requires an entry name")?;
                push_only(&mut only, raw)?;
            }
            _ if arg.starts_with("--only=") => {
                push_only(&mut only, &arg["--only=".len()..])?;
            }
            "--collection" => {
                index += 1;
                collection = Some(
                    args.get(index)
                        .ok_or("--collection requires a collection name")?
                        .clone(),
                );
            }
            _ if arg.starts_with("--collection=") => {
                collection = Some(arg["--collection=".len()..].to_string());
            }
            _ if arg.starts_with('-') => {
                return Err(format!("unknown restore option: {arg}"));
            }
            _ => {
                if backup.is_none() {
                    backup = Some(PathBuf::from(arg));
                } else if data.is_none() {
                    data = Some(PathBuf::from(arg));
                } else {
                    return Err(format!("unexpected restore argument: {arg}"));
                }
            }
        }
        index += 1;
    }
    Ok(RestoreOptions {
        backup: backup.ok_or(
            "usage: nonodb-cli restore <backup-dir> <data-dir> [--force] [--verify] [--to <time>] [--wal <directory>] [--only <entry>] [--collection <name>]",
        )?,
        data: data.ok_or(
            "usage: nonodb-cli restore <backup-dir> <data-dir> [--force] [--verify] [--to <time>] [--wal <directory>] [--only <entry>] [--collection <name>]",
        )?,
        force,
        verify,
        to_ms,
        wal,
        only,
        collection,
        repair,
    })
}

fn push_only(only: &mut Vec<String>, raw: &str) -> Result<(), String> {
    for name in raw.split(',') {
        let name = name.trim();
        if name.is_empty() {
            return Err("--only requires a non-empty entry name".into());
        }
        if !only.iter().any(|existing| existing == name) {
            only.push(name.to_string());
        }
    }
    Ok(())
}

fn parse_restore_timestamp(raw: &str) -> Result<u64, String> {
    if let Ok(value) = raw.parse::<u64>() {
        // Snapshot names use milliseconds. Accept Unix seconds too, as a
        // convenience for timestamps below the millisecond range.
        return Ok(if value < 100_000_000_000 {
            value.saturating_mul(1000)
        } else {
            value
        });
    }
    let ms = nonodb_core::date::parse_rfc3339_ms(raw)
        .ok_or_else(|| format!("invalid timestamp: {raw} (use RFC3339 or Unix milliseconds)"))?;
    u64::try_from(ms).map_err(|_| format!("timestamp before the Unix epoch: {raw}"))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn snapshot_timestamp(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let value = name.strip_prefix("data-")?.strip_suffix(".mdb")?;
    value.parse::<u64>().ok()
}

fn snapshot_candidates(root: &Path, database: &str) -> Vec<(u64, PathBuf)> {
    let database_dir = root.join(database);
    let selected = if database_dir.is_dir() {
        database_dir
    } else {
        root.to_path_buf()
    };
    let mut candidates = Vec::new();
    let Ok(entries) = std::fs::read_dir(&selected) else {
        return candidates;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        if let Some(timestamp) = snapshot_timestamp(&path) {
            candidates.push((timestamp, path));
        }
    }
    candidates.sort_by_key(|(timestamp, _)| *timestamp);
    candidates
}

fn select_snapshot(root: &Path, database: &str, to_ms: u64) -> Result<(u64, PathBuf), String> {
    if to_ms > now_ms() {
        return Err(format!("--to timestamp is in the future ({} > now)", to_ms));
    }
    let candidates = snapshot_candidates(root, database);
    if candidates.is_empty() {
        return Err(format!(
            "no snapshot files data-<unix-ms>.mdb found in {} or {}/{}",
            root.display(),
            root.display(),
            database
        ));
    }
    match candidates
        .iter()
        .rev()
        .find(|(timestamp, _)| *timestamp <= to_ms)
    {
        Some((timestamp, path)) => Ok((*timestamp, path.clone())),
        None => Err(format!(
            "no snapshot at or before {} in {} (oldest available: {})",
            to_ms,
            root.display(),
            candidates[0].0
        )),
    }
}

fn restore_cmd(args: &[String]) -> Result<(), String> {
    let options = parse_restore_options(args)?;
    if archive_age::is_encrypted(&options.backup) {
        if options.to_ms.is_some() || options.wal.is_some() {
            return Err(
                "--to/--wal are only supported by the single-database restore command".into(),
            );
        }
        let db = explicit_db_filter();
        let plain = archive_age::decrypt(&options.backup)?;
        return restore_tree::run_archive(
            plain.path(),
            &options.data,
            options.force,
            &options.only,
            db.as_deref(),
            options.collection.as_deref(),
        );
    }
    if archive::is_archive(&options.backup) || restore_tree::is_root_image(&options.backup) {
        if options.to_ms.is_some() || options.wal.is_some() {
            return Err(
                "--to/--wal are only supported by the single-database restore command".into(),
            );
        }
        let db = explicit_db_filter();
        if archive::is_archive(&options.backup) {
            return restore_tree::run_archive(
                &options.backup,
                &options.data,
                options.force,
                &options.only,
                db.as_deref(),
                options.collection.as_deref(),
            );
        }
        return restore_tree::run(
            &options.backup,
            &options.data,
            options.force,
            &options.only,
            db.as_deref(),
            options.collection.as_deref(),
        )
        .and_then(|()| repair_after_restore(&options.data, options.repair));
    }
    if !options.only.is_empty() {
        return Err("--only is only supported by whole-root restore".into());
    }
    if options.collection.is_some() {
        return Err("--collection is only supported by whole-root restore".into());
    }
    let target = database_target(&options.data)?;
    let backup = if let Some(to_ms) = options.to_ms {
        let (timestamp, path) = select_snapshot(&options.backup, &selected_database(), to_ms)?;
        eprintln!(
            "snapshot: {} (timestamp {}) for --to {}",
            path.display(),
            timestamp,
            to_ms
        );
        path
    } else {
        options.backup
    };
    let wal = options.to_ms.and_then(|_| {
        if let Some(wal) = options.wal.clone() {
            return Some(wal);
        }
        let default = target.join(nonodb_core::pitr::WAL_DIR);
        if default.is_dir() {
            Some(default)
        } else {
            eprintln!(
                "pitr: no WAL found at {}; restoring the snapshot only (pass --wal to replay history)",
                default.display()
            );
            None
        }
    });
    restore_into(
        &backup,
        &target,
        options.force,
        options.verify,
        wal.as_deref().zip(options.to_ms),
    )?;
    repair_after_restore(&target, options.repair)
}

fn restore_into(
    backup: &Path,
    data: &Path,
    force: bool,
    verify: bool,
    pitr: Option<(&Path, u64)>,
) -> Result<(), String> {
    let manifest = if backup.is_dir() {
        nonodb_core::verify::read_manifest(backup).map_err(|e| e.to_string())?
    } else {
        None
    };
    let src = if let Some(manifest) = &manifest {
        nonodb_core::verify::manifest_data_path(backup, manifest).map_err(|e| e.to_string())?
    } else if backup.join("data.mdb").exists() {
        backup.join("data.mdb")
    } else {
        backup.to_path_buf()
    };
    if !src.is_file() {
        return Err(format!("missing backup file: {}", src.display()));
    }
    if let Some(manifest) = &manifest {
        let meta = std::fs::metadata(&src).map_err(|e| e.to_string())?;
        if meta.len() != manifest.data_size {
            return Err(format!(
                "backup size does not match manifest: {} != {}",
                meta.len(),
                manifest.data_size
            ));
        }
        let digest = nonodb_core::verify::sha256_file(&src).map_err(|e| e.to_string())?;
        if digest != manifest.sha256 {
            return Err(format!(
                "backup SHA-256 does not match manifest: {digest} != {}",
                manifest.sha256
            ));
        }
    }
    std::fs::create_dir_all(data).map_err(|e| e.to_string())?;
    let dst = data.join("data.mdb");
    if dst.exists() && !force {
        return Err(format!(
            "{} already exists; use --force after stopping the daemon",
            dst.display()
        ));
    }
    let encrypted = manifest
        .as_ref()
        .is_some_and(|manifest| manifest.encryption.is_some());
    let compressed = manifest
        .as_ref()
        .is_some_and(|manifest| manifest.compression.is_some());
    let tmp = data.join(format!(".restore-data.mdb.tmp.{}", std::process::id()));
    let raw = data.join(format!(".restore-source.tmp.{}", std::process::id()));
    let _ = std::fs::remove_file(&tmp);
    let _ = std::fs::remove_file(&raw);
    let identity = if encrypted {
        let key_path = std::env::var_os("NONODB_BACKUP_IDENTITY_FILE")
            .map(PathBuf::from)
            .ok_or("encrypted backup requires NONODB_BACKUP_IDENTITY_FILE")?;
        let identity =
            nonodb_core::backup_crypto::read_key_file(&key_path).map_err(|e| e.to_string())?;
        nonodb_core::backup_crypto::decrypt_file(&src, &raw, &identity)
            .map_err(|e| e.to_string())?;
        Some(identity)
    } else {
        std::fs::copy(&src, &raw).map_err(|e| e.to_string())?;
        None
    };
    let plain = if compressed {
        nonodb_core::backup_compress::gunzip_file(&raw, &tmp)
            .map_err(|e| format!("decompress backup: {e}"))?;
        let _ = std::fs::remove_file(&raw);
        &tmp
    } else {
        &raw
    };
    if encrypted || compressed {
        if let Some(manifest) = &manifest {
            let meta = std::fs::metadata(plain).map_err(|e| e.to_string())?;
            if let Some(size) = manifest.plain_size {
                if meta.len() != size {
                    let _ = std::fs::remove_file(plain);
                    return Err(format!(
                        "restored size does not match manifest: {} != {size}",
                        meta.len()
                    ));
                }
            }
            if let Some(expected) = &manifest.plain_sha256 {
                let digest = nonodb_core::verify::sha256_file(plain).map_err(|e| e.to_string())?;
                if &digest != expected {
                    let _ = std::fs::remove_file(plain);
                    return Err(format!(
                        "restored SHA-256 does not match manifest: {digest} != {expected}"
                    ));
                }
            }
        }
    }
    let _ = std::fs::remove_file(data.join("lock.mdb"));
    std::fs::rename(plain, &dst).map_err(|e| e.to_string())?;
    let file = std::fs::File::open(&dst).map_err(|e| e.to_string())?;
    let _ = file.sync_all();
    if backup.is_dir() {
        restore_search_sidecars(backup, data, identity.as_deref())?;
    }
    eprintln!("restore: {} -> {}", src.display(), dst.display());
    if let Some((wal_dir, target_ms)) = pitr {
        if !wal_dir.is_dir() {
            return Err(format!(
                "PITR WAL directory not found: {} (pass --wal <dir>)",
                wal_dir.display()
            ));
        }
        let store = nonodb_core::Store::open(data).map_err(|e| e.to_string())?;
        let report = nonodb_core::pitr::replay_to(&store, wal_dir, target_ms)
            .map_err(|e| format!("PITR replay failed: {e}"))?;
        eprintln!(
            "pitr: replayed {} transactions through sequence {} (snapshot head {}, target {})",
            report.applied, report.last_replayed_seq, report.snapshot_head, report.target_ms
        );
        drop(store);
    }
    if verify {
        let has_sidecars = ["search", "vector-ann"]
            .iter()
            .any(|name| backup.join(name).is_dir());
        let report = if has_sidecars {
            nonodb_core::verify_data_dir(data).map_err(|e| e.to_string())?
        } else {
            nonodb_core::verify_data_dir_allow_missing_search(data).map_err(|e| e.to_string())?
        };
        print_report(&report);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_root(label: &str) -> PathBuf {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("nonodb-cli-{label}-{}-{stamp}", std::process::id()))
    }

    fn create_legacy_standard_root(dir: &Path) -> PathBuf {
        let database = dir.join("default");
        std::fs::create_dir_all(&database).unwrap();
        let store = nonodb_core::Store::open(&database).unwrap();
        store
            .create_collection("docs", nonodb_core::CollectionProfile::Standard)
            .unwrap();
        store.set_collection_history("docs", 5).unwrap();
        let coll = store.collection("docs").unwrap();
        coll.insert_one(json!({"_id": "a", "sku": "A", "v": 1}))
            .unwrap();
        coll.insert_one(json!({"_id": "b", "sku": "B", "v": 2}))
            .unwrap();
        coll.create_indexes(&[nonodb_core::IndexSpec {
            fields: vec!["sku".into()],
            name: "sku_unique".into(),
            directions: Vec::new(),
            unique: true,
            sparse: false,
            partial_filter_expression: None,
            include: Vec::new(),
            geo: false,
        }])
        .unwrap();
        drop(store);
        database
    }

    #[test]
    fn migrate_collection_copies_standard_to_columnar_and_keeps_source() {
        let root = temp_root("migrate-ok");
        let database = create_legacy_standard_root(&root);
        let options = parse_migrate_options(
            [
                root.to_string_lossy().to_string(),
                "docs".to_string(),
                "--verify".to_string(),
            ]
            .as_ref(),
        )
        .unwrap();
        assert_eq!(options.target, None);
        let report = run_migration(&options).unwrap();
        assert_eq!(report["target"], json!("docs_columnar"));
        assert_eq!(report["target_profile"], json!("columnar"));
        assert_eq!(report["target_sharded"], json!(true));
        assert_eq!(report["target_shard_count"], json!(1));
        assert_eq!(report["documents"], json!(2));
        assert_eq!(report["verified"], json!(true));
        assert_eq!(report["source_dropped"], json!(false));
        assert_eq!(
            report["verification"]["counts_checksum_history_indexes_ttl"],
            json!("equal")
        );
        assert_eq!(report["verification"]["indexes"], json!(1));
        assert_eq!(report["verification"]["history_max_versions"], json!(5));

        let store = nonodb_core::Store::open(&database).unwrap();
        assert_eq!(
            store.collection_profile("docs").unwrap(),
            Some(nonodb_core::CollectionProfile::Standard)
        );
        assert_eq!(
            store.collection_profile("docs_columnar").unwrap(),
            Some(nonodb_core::CollectionProfile::Columnar)
        );
        let catalog = store
            .sharded_catalog("docs_columnar")
            .unwrap()
            .expect("migration target must be a sharded catalog");
        assert_eq!(catalog.shards.len(), 1);
        let rtxn = store.read_txn().unwrap();
        assert!(
            store
                .collection_at(&rtxn, "docs_columnar")
                .unwrap()
                .is_none(),
            "migration target must not be a root-store plain collection"
        );
        rtxn.commit().unwrap();
        let target =
            nonodb_core::shard::ShardedCollection::open(&database, "docs_columnar").unwrap();
        assert_eq!(target.shard_count(), 1);
        assert_eq!(target.count(&json!({})).unwrap(), 2);
        drop(target);
        drop(store);

        // A second run refuses the existing target and leaves no partial copy.
        let error = run_migration(&options).unwrap_err();
        assert_eq!(error.0, "migration_target_exists");
        let store = nonodb_core::Store::open(&database).unwrap();
        assert_eq!(store.collections().unwrap().len(), 2);
        drop(store);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn migrate_collection_dry_run_and_drop_source() {
        let root = temp_root("migrate-dry");
        let database = create_legacy_standard_root(&root);
        let dry = parse_migrate_options(
            [
                root.to_string_lossy().to_string(),
                "docs".to_string(),
                "--dry-run".to_string(),
            ]
            .as_ref(),
        )
        .unwrap();
        let report = run_migration(&dry).unwrap();
        assert_eq!(report["dry_run"], json!(true));
        assert_eq!(report["documents"], json!(2));
        let store = nonodb_core::Store::open(&database).unwrap();
        assert_eq!(store.collections().unwrap(), vec!["docs".to_string()]);
        drop(store);

        let drop_source = parse_migrate_options(
            [
                root.to_string_lossy().to_string(),
                "docs".to_string(),
                "docs_columnar".to_string(),
                "--drop-source".to_string(),
            ]
            .as_ref(),
        )
        .unwrap();
        let report = run_migration(&drop_source).unwrap();
        assert_eq!(report["source_dropped"], json!(true));
        let store = nonodb_core::Store::open(&database).unwrap();
        assert_eq!(
            store.collections().unwrap(),
            vec!["docs_columnar".to_string()]
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn migrate_collection_rejects_missing_and_non_standard_sources() {
        let root = temp_root("migrate-errors");
        let database = root.join("default");
        std::fs::create_dir_all(&database).unwrap();
        let store = nonodb_core::Store::open(&database).unwrap();
        store
            .create_collection("events", nonodb_core::CollectionProfile::Columnar)
            .unwrap();
        drop(store);

        let missing = parse_migrate_options(
            [root.to_string_lossy().to_string(), "docs".to_string()].as_ref(),
        )
        .unwrap();
        assert_eq!(
            run_migration(&missing).unwrap_err().0,
            "migration_source_missing"
        );

        let columnar = parse_migrate_options(
            [root.to_string_lossy().to_string(), "events".to_string()].as_ref(),
        )
        .unwrap();
        assert_eq!(
            run_migration(&columnar).unwrap_err().0,
            "migration_source_not_standard"
        );

        let same = parse_migrate_options(
            [
                root.to_string_lossy().to_string(),
                "docs".to_string(),
                "docs".to_string(),
            ]
            .as_ref(),
        );
        assert!(same.is_err());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn create_collection_payload_supports_timeseries_profile() {
        let args = [
            "metrics",
            "--profile",
            "timeseries",
            "--time-field",
            "ts",
            "--meta-field",
            "device",
            "--granularity",
            "minutes",
            "--compression",
            "max",
            "--expire-after",
            "3600",
        ]
        .map(str::to_string);
        let payload = create_collection_payload(&args).unwrap();
        assert_eq!(payload["op"], json!("create_collection"));
        assert_eq!(payload["profile"], json!("timeseries"));
        assert_eq!(payload["timeseries"]["timeField"], json!("ts"));
        assert_eq!(payload["timeseries"]["metaField"], json!("device"));
        assert_eq!(payload["timeseries"]["granularity"], json!("minutes"));
        assert_eq!(payload["timeseries"]["compression"], json!("max"));
        assert_eq!(payload["timeseries"]["expireAfterSeconds"], json!(3600));

        let missing = ["metrics", "--profile", "timeseries"].map(str::to_string);
        assert!(create_collection_payload(&missing).is_err());
        let bad = ["metrics", "--profile", "weird"].map(str::to_string);
        assert!(create_collection_payload(&bad).is_err());

        // No profile: the daemon's columnar default; the CLI never sends
        // `standard` for a new collection.
        let default = ["orders", "--ttl", "60"].map(str::to_string);
        let payload = create_collection_payload(&default).unwrap();
        assert!(payload.get("profile").is_none());
        assert_eq!(payload["ttl_seconds"], json!(60));
        assert!(payload.get("timeseries").is_none());

        // Legacy `--profile standard` is accepted but never sent.
        let standard = ["orders", "--profile", "standard"].map(str::to_string);
        let payload = create_collection_payload(&standard).unwrap();
        assert!(payload.get("profile").is_none());
    }

    #[test]
    fn create_collection_payload_supports_columnar_profile() {
        let args = [
            "events",
            "--profile",
            "columnar",
            "--bucket-max-docs",
            "128",
            "--bucket-max-bytes",
            "262144",
            "--raw-row-threshold-bytes",
            "0",
            "--compression",
            "max",
            "--ttl",
            "3600",
        ]
        .map(str::to_string);
        let payload = create_collection_payload(&args).unwrap();
        assert_eq!(payload["op"], json!("create_collection"));
        // `columnar` is the default storage; the CLI hides it on the wire.
        assert!(payload.get("profile").is_none());
        assert_eq!(payload["ttl_seconds"], json!(3600));
        assert_eq!(payload["columnar"]["bucket_max_docs"], json!(128));
        assert_eq!(payload["columnar"]["bucket_max_bytes"], json!(262144));
        assert_eq!(payload["columnar"]["raw_row_threshold_bytes"], json!(0));
        assert_eq!(payload["columnar"]["compression"], json!("max"));
        assert!(payload.get("timeseries").is_none());

        let snake = [
            "events",
            "--raw_row_threshold_bytes",
            "8192",
            "--compression",
            "balanced",
        ]
        .map(str::to_string);
        let payload = create_collection_payload(&snake).unwrap();
        assert_eq!(payload["columnar"]["raw_row_threshold_bytes"], json!(8192));

        let current = json!({
            "bucket_max_docs": 512,
            "bucket_max_bytes": 524288,
            "raw_row_threshold_bytes": 32768,
            "compression": "balanced",
        });
        let overrides = [
            "--bucket-max-docs",
            "64",
            "--raw-row-threshold-bytes",
            "0",
            "--compression",
            "fast",
        ]
        .map(str::to_string);
        let merged = apply_columnar_overrides(&current, &overrides).unwrap();
        assert_eq!(merged["bucket_max_docs"], json!(64));
        assert_eq!(merged["bucket_max_bytes"], json!(524288));
        assert_eq!(merged["raw_row_threshold_bytes"], json!(0));
        assert_eq!(merged["compression"], json!("fast"));
        let preserved =
            apply_columnar_overrides(&current, &["--compression".into(), "max".into()]).unwrap();
        assert_eq!(preserved["raw_row_threshold_bytes"], json!(32768));
        assert!(apply_columnar_overrides(&current, &["--bogus".to_string()]).is_err());
    }

    #[test]
    fn set_timeseries_merges_only_provided_fields() {
        let current = json!({
            "time_field": "ts",
            "meta_field": "device",
            "granularity": "seconds",
            "compression": "balanced",
            "expire_after_seconds": 60,
        });
        let args = ["--compression", "max", "--expire-after", "none"].map(str::to_string);
        let merged = apply_ts_overrides(&current, &args).unwrap();
        assert_eq!(merged["time_field"], json!("ts"));
        assert_eq!(merged["compression"], json!("max"));
        assert_eq!(merged["expire_after_seconds"], Value::Null);
        let args = ["--granularity", "hours", "--bucket-max-docs", "500"].map(str::to_string);
        let merged = apply_ts_overrides(&current, &args).unwrap();
        assert_eq!(merged["granularity"], json!("hours"));
        assert_eq!(merged["bucket_max_docs"], json!(500));
        assert!(apply_ts_overrides(&current, &["--bogus".to_string()]).is_err());
    }

    #[test]
    fn parses_restore_timestamps_in_seconds_ms_and_rfc3339() {
        assert_eq!(
            parse_restore_timestamp("1700000000").unwrap(),
            1_700_000_000_000
        );
        assert_eq!(
            parse_restore_timestamp("1700000000000").unwrap(),
            1_700_000_000_000
        );
        assert_eq!(
            parse_restore_timestamp("2024-01-01T00:00:00Z").unwrap(),
            1_704_067_200_000
        );
        assert!(parse_restore_timestamp("not-a-time").is_err());
    }

    #[test]
    fn selects_latest_snapshot_at_or_before_timestamp() {
        let root = temp_root("select");
        let db = root.join("app1");
        std::fs::create_dir_all(&db).unwrap();
        for timestamp in [1000u64, 2000, 3000] {
            std::fs::write(db.join(format!("data-{timestamp}.mdb")), b"x").unwrap();
        }
        let now = now_ms();
        let (timestamp, path) = select_snapshot(&root, "app1", 2500).unwrap();
        assert_eq!(timestamp, 2000);
        assert_eq!(path.file_name().unwrap(), "data-2000.mdb");
        assert!(select_snapshot(&root, "app1", 999).is_err());
        assert!(select_snapshot(&root, "app1", now + 60_000).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn compact_multi_database_root_compacts_every_database_and_honors_explicit_db() {
        let root = tempfile::tempdir().unwrap();
        for db in ["default", "analytics"] {
            let path = root.path().join(db);
            std::fs::create_dir_all(&path).unwrap();
            let store = nonodb_core::Store::open(&path).unwrap();
            let collection = store
                .create_collection("docs", nonodb_core::vault::CollectionProfile::Standard)
                .unwrap();
            collection.insert_one(json!({"_id": db, "v": 1})).unwrap();
            store.close();
        }
        let default_marker = root
            .path()
            .join("default")
            .join(nonodb_core::store::COMPACT_REQUEST_FILE);
        let analytics_marker = root
            .path()
            .join("analytics")
            .join(nonodb_core::store::COMPACT_REQUEST_FILE);
        std::fs::write(&default_marker, b"{}").unwrap();
        std::fs::write(&analytics_marker, b"{}").unwrap();
        // Daemon node-state LMDB lives under `.node`; it is not a database.
        let node_dir = root.path().join(".node");
        std::fs::create_dir_all(&node_dir).unwrap();
        {
            let store = nonodb_core::Store::open(&node_dir).unwrap();
            store.close();
        }

        // Explicit --db compacts only that database and leaves the other
        // database's request marker pending.
        compact_target_with(root.path(), true, Some("analytics"), "default").unwrap();
        assert!(
            !analytics_marker.exists(),
            "selected database was not compacted"
        );
        assert!(
            default_marker.exists(),
            "explicit --db must not compact another database"
        );

        // A root without --db walks every database directory.
        compact_target_with(root.path(), true, None, "default").unwrap();
        assert!(!default_marker.exists(), "default database was skipped");
        let store = nonodb_core::Store::open(root.path().join("default")).unwrap();
        assert_eq!(
            store.collection("docs").unwrap().count(&json!({})).unwrap(),
            1
        );
        store.close();
        let store = nonodb_core::Store::open(root.path().join("analytics")).unwrap();
        assert_eq!(
            store.collection("docs").unwrap().count(&json!({})).unwrap(),
            1
        );
        store.close();

        // A missing explicit database is an error, not a silent default compaction.
        assert!(compact_target_with(root.path(), true, Some("missing"), "default").is_err());
    }

    #[test]
    fn compact_recovers_missing_source_and_clears_request_marker() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = nonodb_core::Store::open(dir.path()).unwrap();
            let collection = store
                .create_collection("docs", nonodb_core::vault::CollectionProfile::Standard)
                .unwrap();
            collection.insert_one(json!({"_id": "a", "v": 1})).unwrap();
            store.close();
        }
        std::fs::rename(
            dir.path().join("data.mdb"),
            dir.path().join(nonodb_core::store::COMPACT_BACKUP_FILE),
        )
        .unwrap();
        let marker = dir.path().join(nonodb_core::store::COMPACT_REQUEST_FILE);
        std::fs::write(&marker, b"{}").unwrap();

        compact(dir.path(), true).unwrap();
        assert!(dir.path().join("data.mdb").is_file());
        assert!(!dir
            .path()
            .join(nonodb_core::store::COMPACT_BACKUP_FILE)
            .exists());
        assert!(
            !marker.exists(),
            "successful CLI compaction must clear the request marker"
        );
        let store = nonodb_core::Store::open(dir.path()).unwrap();
        assert_eq!(
            store.collection("docs").unwrap().count(&json!({})).unwrap(),
            1
        );
        store.close();
    }

    #[test]
    fn compact_refuses_while_the_database_environment_is_open() {
        let dir = tempfile::tempdir().unwrap();
        let store = nonodb_core::Store::open(dir.path()).unwrap();
        let error = compact(dir.path(), true).unwrap_err();
        assert!(
            error.contains("another compaction is already running")
                || error.contains("database is open"),
            "unexpected error: {error}"
        );
        assert!(dir.path().join("data.mdb").is_file());
        store.close();
    }

    #[test]
    fn compact_shrinks_a_database_and_keeps_it_readable() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = nonodb_core::Store::open(dir.path()).unwrap();
            let settings = nonodb_core::timeseries::Settings {
                time_field: "ts".into(),
                meta_field: Some("device".into()),
                ..Default::default()
            };
            let collection = store
                .create_timeseries_collection("metrics", &settings)
                .unwrap();
            for idx in 0..20_000i64 {
                collection
                    .insert_one(json!({
                        "ts": {"$date": {"$numberLong": (1_700_000_000_000i64 + idx * 1000).to_string()}},
                        "device": {"id": "a"},
                        "value": idx,
                        "status": if idx % 2 == 0 { "ok" } else { "warn" },
                    }))
                    .unwrap();
            }
            store.seal_timeseries("metrics").unwrap();
            store
                .retain_timeseries("metrics", 1_700_000_000_000 + 10_000_000)
                .unwrap();
            store.close();
        }
        let before = std::fs::metadata(dir.path().join("data.mdb"))
            .unwrap()
            .len();
        compact(dir.path(), true).unwrap();
        let after = std::fs::metadata(dir.path().join("data.mdb"))
            .unwrap()
            .len();
        assert!(after < before, "expected shrink: {before} -> {after}");
        assert!(!dir.path().join("data.mdb.before-compact").exists());

        let store = nonodb_core::Store::open(dir.path()).unwrap();
        let collection = store.collection("metrics").unwrap();
        assert_eq!(
            collection.profile(),
            nonodb_core::CollectionProfile::TimeSeries
        );
        assert_eq!(collection.count(&json!({})).unwrap(), 10_000);
    }

    #[test]
    fn parses_restore_options_in_any_order() {
        let options = parse_restore_options(&[
            "--to".into(),
            "2000".into(),
            "backup".into(),
            "--verify".into(),
            "data".into(),
            "--force".into(),
        ])
        .unwrap();
        assert_eq!(options.backup, PathBuf::from("backup"));
        assert_eq!(options.data, PathBuf::from("data"));
        assert!(options.force);
        assert!(options.verify);
        assert_eq!(options.to_ms, Some(2_000_000));
        assert!(options.wal.is_none());
    }

    #[test]
    fn cli_sources_have_zero_polish_diacritics() {
        let polish = [
            '\u{105}', '\u{107}', '\u{119}', '\u{142}', '\u{144}', '\u{f3}', '\u{15b}', '\u{17a}',
            '\u{17c}', '\u{104}', '\u{106}', '\u{118}', '\u{141}', '\u{143}', '\u{d3}', '\u{15a}',
            '\u{179}', '\u{17b}',
        ];
        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut hits = Vec::new();
        for entry in std::fs::read_dir(src).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|extension| extension == "rs") {
                let text = std::fs::read_to_string(&path).unwrap();
                for (line, content) in text.lines().enumerate() {
                    if content.chars().any(|ch| polish.contains(&ch)) {
                        hits.push(format!("{}:{}", path.display(), line + 1));
                    }
                }
            }
        }
        assert!(hits.is_empty(), "Polish diacritics remain: {hits:?}");
    }
}
