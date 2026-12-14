//! Triggers the automatic sharded `$group` sidecar build and waits for it.
//! This is a driver for the production path (`ShardedCollection::aggregate`),
//! not a maintenance builder.
use std::path::Path;
use std::time::{Duration, Instant};

use nonodb_core::shard::ShardedCollection;
use serde_json::json;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::env::args()
        .nth(1)
        .ok_or("usage: auto_group_sidecar <root> [coll]")?;
    let name = std::env::args().nth(2).unwrap_or_else(|| "docs".into());
    let docs = ShardedCollection::open(Path::new(&root), &name)?;
    let group = json!({
        "_id": "$status",
        "n": {"$sum": 1},
        "total": {"$sum": "$amount"},
    });
    let pipeline = [json!({"$group": group.clone()})];
    let started = Instant::now();
    match docs.aggregate(&pipeline) {
        Ok(rows) => println!(
            "already-ready rows={} ms={:.3}",
            rows.len(),
            started.elapsed().as_secs_f64() * 1000.0
        ),
        Err(error) => {
            println!("trigger: {error}");
            let mut last = String::new();
            loop {
                let statuses = docs.group_sidecar_status(&group);
                let ready = statuses
                    .iter()
                    .filter(|status| status.as_ref().is_some_and(|s| s.state == "ready"))
                    .count();
                let progress: Vec<String> = statuses
                    .iter()
                    .map(|status| match status {
                        Some(s) => format!("{}/{}:{}", s.done, s.total, s.state),
                        None => "none".into(),
                    })
                    .collect();
                let line = format!("ready={ready}/{} {:?}", statuses.len(), progress);
                if line != last {
                    println!("{line}");
                    last = line;
                }
                if ready == statuses.len() {
                    break;
                }
                if let Some(error) = statuses.iter().flatten().find(|s| s.state == "error") {
                    return Err(format!("sidecar build failed: {error:?}").into());
                }
                std::thread::sleep(Duration::from_secs(5));
            }
            let started = Instant::now();
            let rows = docs.aggregate(&pipeline)?;
            println!(
                "automatic-ready rows={} ms={:.3}",
                rows.len(),
                started.elapsed().as_secs_f64() * 1000.0
            );
        }
    }
    let catalog: serde_json::Value = serde_json::from_slice(&std::fs::read(
        Path::new(&root).join(&name).join("catalog.json"),
    )?)?;
    let mut specs = 0usize;
    let mut projections = 0usize;
    let mut shards = 0usize;
    for shard in catalog["shards"].as_array().into_iter().flatten() {
        let Some(path) = shard["path"].as_str() else {
            continue;
        };
        shards += 1;
        let shard = Path::new(&root).join(path);
        specs += std::fs::read_dir(shard.join("group-specs"))
            .map(|entries| entries.count())
            .unwrap_or(0);
        projections += std::fs::read_dir(&shard)
            .map(|entries| {
                entries
                    .flatten()
                    .filter(|entry| {
                        entry.file_name().to_str().is_some_and(|name| {
                            name.starts_with("colproj-") && !name.starts_with("colproj-group-")
                        })
                    })
                    .count()
            })
            .unwrap_or(0);
    }
    println!("shards={shards} group-specs={specs} remaining_colproj={projections}");
    Ok(())
}
