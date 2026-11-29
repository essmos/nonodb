use nonodb_core::{FindQuery, Store};
use serde_json::json;
use std::time::Instant;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let d = std::env::args().nth(1).ok_or("dir")?;
    let s = Store::open_with_map_size(&d, 2 * 1024 * 1024 * 1024)?;
    let c = s.collection("docs")?;
    for (n, _) in c.list_indexes()? {
        let _ = c.drop_index(&n)?;
    }
    let t = Instant::now();
    c.create_index("status", false)?;
    println!("create_ms={:.3}", t.elapsed().as_secs_f64() * 1000.0);
    for hint in [None, Some(json!({"status":1}))] {
        let t = Instant::now();
        let r = c.find(&FindQuery {
            filter: json!({"status":"paid"}),
            sort: vec![("ts".into(), 1)],
            limit: Some(100),
            hint: hint.clone(),
            ..Default::default()
        })?;
        println!(
            "hint={:?} rows={} ms={:.3}",
            hint.is_some(),
            r.len(),
            t.elapsed().as_secs_f64() * 1000.0
        );
    }
    let _ = c.drop_index("status")?;
    Ok(())
}
