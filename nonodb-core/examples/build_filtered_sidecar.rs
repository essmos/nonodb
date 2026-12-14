//! Build a filtered `$group` sidecar for every shard of a sharded collection.
//! Usage: build_filtered_sidecar <root> <collection> <group-json> <filter-json>
use nonodb_core::shard::ShardedCollection;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let root = args
        .get(1)
        .ok_or("usage: <root> <collection> <group> <filter>")?;
    let name = args.get(2).map(String::as_str).unwrap_or("docs");
    let group: serde_json::Value = serde_json::from_str(args.get(3).ok_or("missing group json")?)?;
    let filter: serde_json::Value =
        serde_json::from_str(args.get(4).ok_or("missing filter json")?)?;
    let started = std::time::Instant::now();
    let sharded = ShardedCollection::open(root, name)?;
    let buckets = if filter.as_object().is_some_and(|object| object.is_empty()) {
        sharded.build_group_sidecar(&group)?
    } else {
        sharded.build_filtered_group_sidecar(&group, &filter)?
    };
    println!(
        "buckets={buckets} build_ms={}",
        started.elapsed().as_millis()
    );
    Ok(())
}
