//! Print the per-shard indexes of a sharded collection without taking the catalog lock.
use nonodb_core::shard::ShardedCollection;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let root = args
        .get(1)
        .ok_or("usage: shard_list_indexes <database-root> [collection]")?;
    let name = args.get(2).map(String::as_str).unwrap_or("docs");
    let c = ShardedCollection::open_read_only(root, name)?;
    println!("{:?}", c.list_indexes()?);
    Ok(())
}
