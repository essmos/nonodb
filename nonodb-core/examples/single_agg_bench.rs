use nonodb_core::Store;
use serde_json::json;
use std::time::Instant;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a: Vec<String> = std::env::args().collect();
    let s = Store::open_with_map_size(&a[1], 34 * 1024 * 1024 * 1024)?;
    let c = s.collection(&a[2])?;
    let started = Instant::now();
    let rows = c.aggregate(&[
        json!({"$match":{}}),
        json!({"$group":{"_id":"$status","n":{"$sum":1},"total":{"$sum":"$amount"}}}),
        json!({"$sort":{"_id":1}}),
        json!({"$limit":10}),
    ])?;
    println!(
        "rows={} ms={}",
        rows.len(),
        started.elapsed().as_secs_f64() * 1000.0
    );
    Ok(())
}
