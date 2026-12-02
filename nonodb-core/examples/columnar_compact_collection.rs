//! Compact a columnar collection in place and print its stats.
//!
//! Usage:
//!   NONODB_MAP_SIZE=... cargo run --release -p nonodb-core --example \
//!     columnar_compact_collection -- <data-dir> <collection>

use nonodb_core::Store;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let dir = args.get(1).ok_or("usage: <data-dir> <collection>")?;
    let name = args.get(2).map(String::as_str).unwrap_or("docs");
    let map_size = std::env::var("NONODB_MAP_SIZE")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(64usize * 1024 * 1024 * 1024);
    let store = Store::open_with_map_size(dir, map_size)?;
    if let Ok(codec) = std::env::var("COMPRESSION") {
        if let Some(mut settings) = store.columnar_settings(name)? {
            settings.set_compression(&codec)?;
            store.set_columnar_settings(name, &settings)?;
            println!("compression={codec}");
        }
    }
    let before = store
        .columnar_stats(name)?
        .ok_or("not a columnar collection")?;
    println!(
        "before: rows={} data={} id={} buckets={} open_buckets={} open_bytes={}",
        before.rows,
        before.data_bytes,
        before.id_bytes,
        before.buckets,
        before.open_buckets,
        before.open_bytes
    );
    if std::env::var("STATS_ONLY").ok().as_deref() == Some("1") {
        return Ok(());
    }
    let started = std::time::Instant::now();
    let mode = std::env::var("MODE").unwrap_or_default();
    let compacted = if mode == "reencode" {
        store.reencode_compact_columnar(name)?
    } else if mode == "full" {
        store.full_compact_columnar(name)?
    } else if mode == "refresh" {
        let rows = store.refresh_columnar_stats(name)?;
        println!("refreshed rows={rows}");
        rows as usize
    } else {
        store.compact_columnar(name)?
    };
    let after = store
        .columnar_stats(name)?
        .ok_or("not a columnar collection")?;
    println!(
        "after: compacted={} in {:?} rows={} data={} id={} buckets={}",
        compacted,
        started.elapsed(),
        after.rows,
        after.data_bytes,
        after.id_bytes,
        after.buckets
    );
    Ok(())
}
