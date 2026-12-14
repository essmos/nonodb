//! Profile the first 16 LMDB key prefixes (0x00..=0x0f) in one shard.
//!
//! Usage: lmdb_prefix_profile <shard-root> <collection> [database]
//! Default database is `coll:<collection>` (decoded buckets, id index,
//! pointers, overlays, segment registry).
use nonodb_core::heed::types::Bytes;
use nonodb_core::Store;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let root = args
        .get(1)
        .ok_or("usage: <shard-root> <collection> [database]")?;
    let coll = args.get(2).map(String::as_str).unwrap_or("docs");
    let db_name = args
        .get(3)
        .cloned()
        .unwrap_or_else(|| format!("coll:{coll}"));
    let store = Store::open(root)?;
    let rtxn = store.read_txn()?;
    let Some(db) = store
        .env()
        .open_database::<Bytes, Bytes>(&rtxn, Some(&db_name))?
    else {
        return Err(format!("missing database {db_name}").into());
    };
    let mut keys = [0u64; 16];
    let mut bytes = [0u64; 16];
    let mut total_keys = 0u64;
    let mut total_bytes = 0u64;
    for item in db.iter(&rtxn)? {
        let (key, value) = item?;
        let prefix = key.first().copied().unwrap_or(0xff) as usize;
        let size = (key.len() + value.len()) as u64;
        total_keys += 1;
        total_bytes += size;
        if prefix < 16 {
            keys[prefix] += 1;
            bytes[prefix] += size;
        }
    }
    println!("database={db_name} keys={total_keys} bytes={total_bytes}");
    println!("| prefix | keys | bytes | bytes/key | share |");
    println!("|---|---:|---:|---:|---:|");
    for prefix in 0..16 {
        let share = if total_bytes == 0 {
            0.0
        } else {
            bytes[prefix] as f64 * 100.0 / total_bytes as f64
        };
        let per_key = if keys[prefix] == 0 {
            0.0
        } else {
            bytes[prefix] as f64 / keys[prefix] as f64
        };
        println!(
            "| 0x{prefix:02x} | {} | {} | {per_key:.1} | {share:.1}% |",
            keys[prefix], bytes[prefix]
        );
    }
    let id_bytes = bytes[0x02] + bytes[0x03];
    println!(
        "id+pointer share: {:.1}%",
        if total_bytes == 0 {
            0.0
        } else {
            id_bytes as f64 * 100.0 / total_bytes as f64
        }
    );
    Ok(())
}
