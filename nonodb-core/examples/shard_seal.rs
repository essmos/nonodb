//! Seal and compact every shard of a sharded collection, then close it.
use nonodb_core::shard::ShardedCollection;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let root = args
        .get(1)
        .ok_or("usage: shard_seal <database-root> [collection]")?;
    let name = args.get(2).map(String::as_str).unwrap_or("docs");
    let c = ShardedCollection::open(root, name)?;
    let sealed = c.seal()?;
    let spec = nonodb_core::collection::IndexSpec {
        fields: vec!["n".into()],
        name: "perf_idx".into(),
        directions: vec![1],
        unique: false,
        sparse: false,
        partial_filter_expression: None,
        include: vec![],
        geo: false,
    };
    c.create_index(&spec)?;
    let compacted = c.compact()?;
    println!("sealed={sealed} compacted={compacted}");
    Ok(())
}
