//! Compact an LMDB store by copying it without free pages.
//! Usage: vacuum_store <source-dir> <destination-dir>

use heed::CompactionOption;
use nonodb_core::Store;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let source = args.get(1).ok_or("usage: <source-dir> <destination-dir>")?;
    let destination = args.get(2).ok_or("usage: <source-dir> <destination-dir>")?;
    let map_size = std::env::var("NONODB_MAP_SIZE")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(64 * 1024 * 1024 * 1024usize);
    let store = Store::open_with_map_size(source, map_size)?;
    std::fs::create_dir_all(destination)?;
    let target = std::path::Path::new(destination).join("data.mdb");
    let started = std::time::Instant::now();
    let _file = store
        .env()
        .copy_to_file(&target, CompactionOption::Enabled)?;
    println!(
        "vacuumed {} -> {} in {:.1}s",
        source,
        destination,
        started.elapsed().as_secs_f64()
    );
    Ok(())
}
