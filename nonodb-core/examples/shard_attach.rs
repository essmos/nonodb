//! Attach existing per-shard columnar directories to one logical catalog.
//!
//! Usage:
//!   SHARD_KEY=hash|suffix SHARD_MAP_SIZE=... \
//!     shard_attach <root> <name> <shard-dir>...

use nonodb_core::shard::{ShardKey, ShardOptions, ShardedCollection};
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let root = args.get(1).ok_or("usage: <root> <name> <shard-dir>...")?;
    let name = args.get(2).ok_or("missing collection name")?;
    let paths: Vec<PathBuf> = args.iter().skip(3).map(PathBuf::from).collect();
    let key = match std::env::var("SHARD_KEY").as_deref() {
        Ok("suffix") => ShardKey::Suffix,
        _ => ShardKey::Hash,
    };
    let map_size = std::env::var("SHARD_MAP_SIZE")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(32usize * 1024 * 1024 * 1024);
    let collection = ShardedCollection::attach_existing(
        root,
        name,
        &paths,
        ShardOptions {
            shards: paths.len(),
            map_size,
            key,
            ..Default::default()
        },
    )?;
    println!(
        "attached: name={} shards={} count={} version={}",
        collection.name(),
        collection.shard_count(),
        collection.count(&serde_json::json!({}))?,
        collection.catalog_version()
    );
    Ok(())
}
