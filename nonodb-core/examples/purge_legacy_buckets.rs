use heed::types::Bytes;
use nonodb_core::Store;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args()
        .nth(1)
        .ok_or("usage: purge_legacy_buckets <shard-dir> <collection>")?;
    let name = std::env::args().nth(2).unwrap_or_else(|| "docs".into());
    let store = Store::open_with_map_size(&dir, 34 * 1024 * 1024 * 1024)?;
    let verified = store.verify_columnar_segments(&name)?;
    if verified == 0 {
        return Err("refusing purge: no verified segments".into());
    }
    let mut wtxn = store.write_txn()?;
    let db = store
        .env()
        .open_database::<Bytes, Bytes>(&wtxn, Some(&format!("colb:{name}")))?
        .ok_or("collection database missing")?;
    let mut keys = Vec::new();
    for item in db.prefix_iter(&wtxn, &[0x01u8][..])? {
        keys.push(item?.0.to_vec());
    }
    let removed = keys.len();
    for key in keys {
        db.delete(&mut wtxn, &key)?;
    }
    wtxn.commit()?;
    println!("verified={verified} purged_buckets={removed}");
    Ok(())
}
