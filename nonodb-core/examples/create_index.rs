//! Create a secondary index: create_index <dir> <collection> <field[,field...]>

use nonodb_core::{IndexSpec, Store};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let dir = args
        .get(1)
        .ok_or("usage: <dir> <collection> <field[,field...]>")?;
    let name = args.get(2).map(String::as_str).unwrap_or("docs");
    let fields: Vec<String> = args
        .get(3)
        .ok_or("missing fields")?
        .split(',')
        .map(str::to_string)
        .collect();
    let map_size = std::env::var("NONODB_MAP_SIZE")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(64usize * 1024 * 1024 * 1024);
    let store = Store::open_with_map_size(dir, map_size)?;
    let coll = store.collection(name)?;
    let started = std::time::Instant::now();
    if let Ok(status) = std::env::var("PARTIAL_STATUS") {
        coll.create_indexes(&[IndexSpec {
            fields: fields.clone(),
            name: String::new(),
            directions: Vec::new(),
            unique: false,
            sparse: false,
            partial_filter_expression: Some(serde_json::json!({"status": status})),
            include: Vec::new(),
            geo: false,
        }])?;
    } else {
        let sparse = std::env::var("SPARSE").ok().as_deref() == Some("1");
        let unique = std::env::var("UNIQUE").ok().as_deref() == Some("1");
        let include: Vec<String> = std::env::var("INCLUDE")
            .ok()
            .map(|value| value.split(',').map(str::to_string).collect())
            .unwrap_or_default();
        let directions: Vec<i8> = std::env::var("DIRECTIONS")
            .ok()
            .map(|value| {
                value
                    .split(',')
                    .map(|part| part.trim().parse().unwrap_or(1))
                    .collect()
            })
            .unwrap_or_default();
        if sparse || unique || !include.is_empty() || !directions.is_empty() {
            coll.create_indexes(&[IndexSpec {
                fields: fields.clone(),
                name: String::new(),
                directions,
                unique,
                sparse,
                partial_filter_expression: None,
                include,
                geo: false,
            }])?;
        } else {
            coll.create_index_fields(&fields, false, &[])?;
        }
    }
    println!("created {:?} in {:?}", fields, started.elapsed());
    if std::env::var("DROP").ok().as_deref() == Some("1") {
        let started = std::time::Instant::now();
        let dropped = coll.drop_index(&fields.join("+"))?;
        println!("dropped {dropped} in {:?}", started.elapsed());
    }
    Ok(())
}
