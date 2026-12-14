//! T27 Rust client smoke: sharded creation, metadata, cursor paging, batch
//! lookup order and typed errors on a real 3-shard collection.
//!
//! Run against a live daemon:
//!
//! ```text
//! NONODB_SOCK=/path/to/nonodb.sock cargo run -p nonodb-client --example sharded_smoke
//! ```

use nonodb_client::{Client, Error, FindQuery, ShardedCreate};
use serde_json::{json, Value};

const ROWS: usize = 40;
const SHARDS: u32 = 3;

fn pad(i: usize) -> String {
    format!("n{i:03}")
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Client::from_env()?;
    assert!(db.health(), "daemon is not healthy");

    let name = format!(
        "rust_sharded_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis()
    );
    let mut options = ShardedCreate::new(SHARDS);
    options.columnar = Some(json!({
        "bucket_max_docs": 64,
        "bucket_max_bytes": 65536,
        "compression": "max",
    }));
    db.create_sharded_collection(&name, options)?;

    let result = run(&db, &name);
    let dropped = db.exec(json!({"op": "drop_collection", "coll": name}));
    result?;
    dropped?;
    println!("rust T27 sharded smoke: ok ({name})");
    Ok(())
}

fn run(db: &Client, name: &str) -> Result<(), Box<dyn std::error::Error>> {
    let docs = db.collection(name);
    let batch: Vec<Value> = (0..ROWS)
        .map(|i| json!({"_id": pad(i), "g": format!("g{}", i % 5), "n": i}))
        .collect();
    docs.insert_many(batch)?;

    // -- metadata ---------------------------------------------------
    let info = db
        .collection_info(name)?
        .ok_or("collection_info returned no entry")?;
    assert_eq!(info["sharded"], json!(true));
    assert_eq!(info["shard_count"], json!(SHARDS));
    let meta = db.sharded_info(name)?;
    assert_eq!(meta["sharded"], json!(true));
    assert!(meta["catalog_version"].as_u64().is_some());

    // -- find / count / aggregate -----------------------------------
    assert_eq!(docs.count(None)?, ROWS as u64);
    let ordered = docs.find(&FindQuery::new(json!({})).sort("_id", 1).limit(5))?;
    assert_eq!(
        ordered
            .iter()
            .map(|doc| doc["_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        (0..5).map(pad).collect::<Vec<_>>()
    );
    let grouped = docs.aggregate(&[
        json!({"$match": {"n": {"$gte": ROWS - 2}}}),
        json!({"$group": {"_id": null, "n": {"$sum": 1}}}),
    ])?;
    assert_eq!(grouped[0]["n"], json!(2));

    // -- cursor paging over shards ----------------------------------
    let mut cursor = docs.find_cursor(&FindQuery::new(json!({})).sort("_id", 1), Some(7))?;
    assert!(
        cursor.resume_token().is_some(),
        "cursor has no resume token"
    );
    let mut seen = Vec::new();
    let mut pages = 0;
    loop {
        let page = cursor.next_batch()?;
        if page.is_empty() {
            break;
        }
        pages += 1;
        seen.extend(
            page.into_iter()
                .map(|doc| doc["_id"].as_str().unwrap().to_string()),
        );
    }
    cursor.close()?;
    assert_eq!(seen, (0..ROWS).map(pad).collect::<Vec<_>>());
    assert!(pages > 1, "expected several pages, saw {pages}");
    let unique: std::collections::HashSet<_> = seen.iter().collect();
    assert_eq!(unique.len(), ROWS, "cursor returned duplicates");

    let mut agg_cursor =
        docs.aggregate_cursor(&[json!({"$match": {"n": {"$lt": 12}}})], None, Some(5))?;
    let mut agg_ids = Vec::new();
    loop {
        let page = agg_cursor.next_batch()?;
        if page.is_empty() {
            break;
        }
        agg_ids.extend(
            page.into_iter()
                .map(|doc| doc["_id"].as_str().unwrap().to_string()),
        );
    }
    agg_cursor.close()?;
    agg_ids.sort();
    assert_eq!(agg_ids, (0..12).map(pad).collect::<Vec<_>>());

    // -- batch lookup keeps caller order ---------------------------
    let mut wanted: Vec<String> = (0..ROWS).step_by(4).map(pad).collect();
    wanted.push("missing".into());
    wanted.push(pad(1));
    let looked_up = docs.lookup("_id", &wanted, None)?;
    assert_eq!(looked_up.len(), wanted.len());
    assert!(looked_up[wanted.len() - 2].is_null());
    assert_eq!(looked_up[wanted.len() - 1]["_id"], json!(pad(1)));
    let got: Vec<_> = looked_up
        .iter()
        .filter(|doc| !doc.is_null())
        .map(|doc| doc["_id"].as_str().unwrap().to_string())
        .collect();
    let expected: Vec<_> = wanted
        .iter()
        .filter(|id| *id != "missing")
        .cloned()
        .collect();
    assert_eq!(got, expected);

    // -- typed errors ----------------------------------------------
    let rejected = db.write_batch(&[
        json!({"op": "insert", "coll": name, "doc": {"_id": "wb1"}}),
        json!({"op": "insert", "coll": name, "doc": {"_id": "wb2"}}),
    ]);
    match rejected {
        Err(Error::Api { code, message, .. })
            if code == "unsupported_operation" && message.contains("write_batch") => {}
        other => panic!("write_batch must reject with unsupported_operation, got {other:?}"),
    }
    assert!(matches!(
        db.sharding_capability(name, "find"),
        Ok(ref value) if value["supported"] == json!(true)
    ));
    match db.sharding_capability(name, "watch") {
        Err(err) if err.is_unsupported() => {}
        other => panic!("sharding_capability(watch) must be unsupported, got {other:?}"),
    }

    let caps = db.capabilities()?;
    assert_eq!(caps["features"]["sharding"]["enabled"], json!(true));
    assert!(caps["features"]["sharding"]["max_shards"].is_number());
    Ok(())
}
