use nonodb_core::Store;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args()
        .nth(1)
        .ok_or("usage: migrate_segments <shard-dir> <collection>")?;
    let name = std::env::args().nth(2).unwrap_or_else(|| "docs".into());
    let store = Store::open_with_map_size(&dir, 34 * 1024 * 1024 * 1024)?;
    let moved = store.migrate_columnar_to_segments(&name)?;
    let verified = store.verify_columnar_segments(&name)?;
    println!("migrated={moved} verified_buckets={verified}");
    Ok(())
}
