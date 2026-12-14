//! Register an already restored sharded catalog in its database META store.
//!
//! Usage: register_sharded <database-root> <collection>
//! The catalog must already exist at `<database-root>/<collection>/catalog.json`.
//! This is the archive-restore step: restore copies the collection tree, and
//! this command adds the catalog/META registration the daemon reads.

use nonodb_core::shard::ShardCatalog;
use nonodb_core::Store;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let root = args
        .get(1)
        .ok_or("usage: register_sharded <database-root> <collection>")?;
    let name = args
        .get(2)
        .ok_or("usage: register_sharded <database-root> <collection>")?;
    let catalog: ShardCatalog = serde_json::from_slice(&std::fs::read(
        std::path::Path::new(root).join(name).join("catalog.json"),
    )?)?;
    let store = Store::open(root)?;
    let version = store.register_sharded(name, &catalog)?;
    println!(
        "registered sharded collection {name} catalog_version={version} shards={}",
        catalog.shards.len()
    );
    Ok(())
}
