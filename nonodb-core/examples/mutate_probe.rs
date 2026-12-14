use nonodb_core::{FindQuery, Store};
use serde_json::json;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args().nth(1).ok_or("dir")?;
    let store = Store::open_with_map_size(&dir, 17_179_869_184)?;
    let coll = store.collection("docs")?;
    let rows = coll.find(&FindQuery {
        filter: json!({"status":"paid"}),
        limit: Some(5),
        ..Default::default()
    })?;
    for row in &rows {
        let id = row["_id"].as_str().unwrap();
        coll.update(
            &json!({"_id": id}),
            &json!({"$set":{"status":"paid","qty":99}}),
            false,
        )?;
    }
    if let Some(row) = rows.first() {
        let id = row["_id"].as_str().unwrap();
        coll.delete(&json!({"_id": id}), false)?;
    }
    println!("mutated");
    Ok(())
}
