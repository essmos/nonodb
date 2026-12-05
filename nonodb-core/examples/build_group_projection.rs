use nonodb_core::Store;
use serde_json::json;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let dir = args.get(1).ok_or("usage: <dir> <collection>")?;
    let name = args.get(2).ok_or("missing collection")?;
    let group = json!({"_id": "$status", "n": {"$sum": 1}, "total": {"$sum": "$amount"}});
    let store = Store::open_with_map_size(dir, 34 * 1024 * 1024 * 1024)?;
    let started = std::time::Instant::now();
    let buckets = nonodb_core::columnar::build_group_projection(store.env(), name, &group)?;
    println!("buckets={buckets} ms={}", started.elapsed().as_millis());
    Ok(())
}
