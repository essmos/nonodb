use nonodb_core::columnar::build_group_projection;
use nonodb_core::shard::ShardedCollection;
use serde_json::json;
use std::path::Path;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::env::args().nth(1).expect("root");
    let name = std::env::args().nth(2).unwrap_or_else(|| "docs".into());
    let docs = ShardedCollection::open(Path::new(&root), &name)?;
    let spec = json!({"_id":"$status","n":{"$sum":1},"total":{"$sum":"$amount"}});
    for shard in 0..docs.shard_count() {
        let env = docs.collection(shard)?.env();
        let count = build_group_projection(env, &name, &spec)?;
        println!("shard {shard}: {count} buckets");
    }
    Ok(())
}
