use nonodb_core::{FindQuery, Store};
use serde_json::json;
use std::path::PathBuf;

fn main() {
    let path = PathBuf::from(std::env::args().nth(1).expect("usage: inspect <dir>"));
    let store = match Store::open(&path) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("open failed: {e:?}");
            return;
        }
    };
    eprintln!("open ok");
    let collections = store.collections().unwrap_or_default();
    eprintln!("collections: {collections:?}");
    // Collection from the argument, or the first one in the database (handy for inspecting backups).
    let name = std::env::args()
        .nth(2)
        .or_else(|| collections.first().cloned())
        .unwrap_or_else(|| "w".to_string());
    let c = match store.collection(&name) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("collection `{name}` failed: {e:?}");
            return;
        }
    };
    eprintln!("collection `{name}` ok");
    eprintln!("count: {:?}", c.count(&json!({})));
    let limit = std::env::var("INSPECT_LIMIT")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(10);
    eprintln!(
        "sample: {:?}",
        c.find(&FindQuery {
            filter: json!({}),
            limit: Some(limit),
            ..Default::default()
        })
        .map(|v| v.len())
    );
}
