use nonodb_core::{FindQuery, Store};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args().nth(1).ok_or("usage: <dir> [collection]")?;
    let name = std::env::args().nth(2).unwrap_or_else(|| "docs".into());
    let store = Store::open_with_map_size(&dir, 34_359_738_368)?;
    let coll = store.collection(&name)?;
    println!("count={}", coll.count(&serde_json::json!({}))?);
    match coll.find(&FindQuery::default()) {
        Ok(rows) => println!("unbounded find unexpectedly returned {} rows", rows.len()),
        Err(err) => println!("guard error: {err}"),
    }
    Ok(())
}
