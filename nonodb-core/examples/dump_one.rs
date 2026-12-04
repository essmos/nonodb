use nonodb_core::{FindQuery, Store};
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args().nth(1).ok_or("dir")?;
    let name = std::env::args().nth(2).unwrap_or_else(|| "docs".into());
    let store = Store::open_with_map_size(&dir, 17_179_869_184)?;
    let coll = store.collection(&name)?;
    let rows = coll.find(&FindQuery {
        limit: Some(3),
        ..Default::default()
    })?;
    for row in rows {
        println!("{}", serde_json::to_string(&row)?);
    }
    Ok(())
}
