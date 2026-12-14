use nonodb_core::{FindQuery, Store};
use serde_json::json;
use std::time::Instant;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args().nth(1).ok_or("usage: <dir> [collection]")?;
    let name = std::env::args().nth(2).unwrap_or_else(|| "docs".into());
    let store = Store::open_with_map_size(&dir, 8_589_934_592)?;
    let coll = store.collection(&name)?;
    let started = Instant::now();
    let rows = coll.find(&FindQuery {
        filter: json!({"status": "paid"}),
        sort: vec![("ts".into(), 1)],
        limit: Some(100),
        ..Default::default()
    })?;
    println!(
        "rows={} ms={:.3}",
        rows.len(),
        started.elapsed().as_secs_f64() * 1000.0
    );
    Ok(())
}
