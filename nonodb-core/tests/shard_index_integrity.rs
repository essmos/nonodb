//! Sharded index integrity: per-shard create/drop/list/status, partial
//! failures, rollback, and the global-uniqueness decision.
//!
//! The `NONODB_SHARD_INDEX_FAIL_SHARD` / `NONODB_SHARD_INDEX_FAIL_OP`
//! failpoints are compiled only with `debug_assertions`; in a release build
//! they are inert and only the full pass runs.

use std::sync::Mutex;

use nonodb_core::shard::{ShardOptions, ShardedCollection};
use nonodb_core::{Error, IndexSpec, SearchIndexDef, SearchKind};
use serde_json::{json, Value};

/// The index failpoints are process-global environment variables.
static FAILPOINT: Mutex<()> = Mutex::new(());

fn options(shards: usize) -> ShardOptions {
    ShardOptions {
        shards,
        map_size: 64 * 1024 * 1024,
        ..Default::default()
    }
}

fn build(root: &std::path::Path) -> ShardedCollection {
    let collection = ShardedCollection::create(root, "docs", options(3)).unwrap();
    for i in 0..20 {
        collection
            .insert_one(json!({"_id": format!("doc-{i:03}"), "v": i, "body": "rust engine"}))
            .unwrap();
    }
    collection
}

fn spec(fields: &[&str], unique: bool) -> IndexSpec {
    IndexSpec {
        fields: fields.iter().map(|field| field.to_string()).collect(),
        name: String::new(),
        directions: Vec::new(),
        unique,
        sparse: false,
        partial_filter_expression: None,
        include: Vec::new(),
        geo: false,
    }
}

fn set_failpoint(shard: usize, operation: &str) {
    std::env::set_var("NONODB_SHARD_INDEX_FAIL_SHARD", shard.to_string());
    std::env::set_var("NONODB_SHARD_INDEX_FAIL_OP", operation);
}

fn clear_failpoint() {
    std::env::remove_var("NONODB_SHARD_INDEX_FAIL_SHARD");
    std::env::remove_var("NONODB_SHARD_INDEX_FAIL_OP");
}

fn text_index_union(status: &[Value]) -> Vec<String> {
    let mut names: Vec<String> = status
        .iter()
        .flat_map(|shard| {
            shard["text"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter_map(|name| name.as_str().map(str::to_string))
        })
        .collect();
    names.sort();
    names.dedup();
    names
}

#[test]
fn sharded_search_index_create_partial_failure_names_shard_and_rolls_back() {
    let _guard = FAILPOINT.lock().unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let collection = build(root.path());
    set_failpoint(1, "create_text_index");
    let error = collection.create_text_index("body").unwrap_err();
    clear_failpoint();

    assert!(
        matches!(error, Error::ShardedUnsupported { .. }),
        "typed partial failure: {error}"
    );
    let text = error.to_string();
    assert!(
        text.contains("create_text_index"),
        "names operation: {text}"
    );
    assert!(text.contains("shard 1"), "names failed shard: {text}");

    let status = collection.search_index_status().unwrap();
    assert_eq!(status.len(), 3);
    assert!(
        text_index_union(&status).is_empty(),
        "the copy created before the failure must be rolled back: {status:?}"
    );
    assert!(
        status.iter().all(|shard| shard["in_sync"] == json!(true)),
        "no partial state remains: {status:?}"
    );
    assert!(collection
        .search("body", "rust", &json!({}), 0, Some(10))
        .is_err());
}

#[test]
fn sharded_search_index_drop_partial_failure_names_shard_and_is_retryable() {
    let _guard = FAILPOINT.lock().unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let collection = build(root.path());
    collection.create_text_index("body").unwrap();

    set_failpoint(2, "drop_text_index");
    let error = collection.drop_text_index("body").unwrap_err();
    clear_failpoint();
    assert!(
        matches!(error, Error::ShardedUnsupported { .. }),
        "typed partial failure: {error}"
    );
    let text = error.to_string();
    assert!(text.contains("drop_text_index"), "names operation: {text}");
    assert!(text.contains("shard 2"), "names failed shard: {text}");

    let status = collection.search_index_status().unwrap();
    assert_eq!(status[2]["text"], json!(["body"]), "failed drop remains");
    assert_eq!(
        status[0]["text"],
        json!([]),
        "successful drops stay applied"
    );
    assert_eq!(status[1]["text"], json!([]));
    // The status reports the disagreement: the shard that still carries the
    // index is the only one matching the (single-shard) union, and the dropped
    // shards explicitly list the missing index.
    assert_eq!(status[0]["in_sync"], json!(false));
    assert_eq!(status[1]["in_sync"], json!(false));
    assert_eq!(status[2]["in_sync"], json!(true));
    assert_eq!(status[0]["missing"]["text"], json!(["body"]));

    // Rerun finishes the job; the earlier partial drop is not rolled back.
    assert!(collection.drop_text_index("body").unwrap());
    let status = collection.search_index_status().unwrap();
    assert!(text_index_union(&status).is_empty());
    assert!(status.iter().all(|shard| shard["in_sync"] == json!(true)));
}

#[test]
fn sharded_search_index_create_rollback_never_drops_a_preexisting_index() {
    let _guard = FAILPOINT.lock().unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let collection = build(root.path());
    // Shard 0 carries the index before the call; shards 1 and 2 do not.
    collection
        .collection(0)
        .unwrap()
        .create_text_index("body")
        .unwrap();

    set_failpoint(2, "create_text_index");
    let error = collection.create_text_index("body").unwrap_err();
    clear_failpoint();
    assert!(error.to_string().contains("shard 2"), "{error}");

    let status = collection.search_index_status().unwrap();
    assert_eq!(
        status[0]["text"],
        json!(["body"]),
        "a pre-existing index is never rolled back: {status:?}"
    );
    assert_eq!(status[2]["text"], json!([]));
    assert_eq!(status[2]["in_sync"], json!(false));
}

#[test]
fn sharded_secondary_index_create_partial_failure_rolls_back_catalog_and_disk() {
    let _guard = FAILPOINT.lock().unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let collection = build(root.path());

    set_failpoint(1, "create_index");
    let error = collection.create_index(&spec(&["v"], false)).unwrap_err();
    clear_failpoint();
    assert!(
        matches!(error, Error::ShardedUnsupported { .. }),
        "typed partial failure: {error}"
    );
    assert!(error.to_string().contains("shard 1"), "{error}");
    assert!(
        error.to_string().contains("rolled back"),
        "reports the rollback: {error}"
    );

    for shard in 0..3 {
        let indexes = collection
            .collection(shard)
            .unwrap()
            .list_indexes()
            .unwrap();
        assert!(
            indexes.is_empty(),
            "shard {shard} must not keep a copy from the failed call: {indexes:?}"
        );
    }
    drop(collection);
    let reopened = ShardedCollection::open(root.path(), "docs").unwrap();
    assert!(
        reopened.index_status().iter().all(Vec::is_empty),
        "catalog index metadata matches the rolled-back shards"
    );
}

#[test]
fn sharded_secondary_index_drop_partial_failure_names_shard_and_is_retryable() {
    let _guard = FAILPOINT.lock().unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let collection = build(root.path());
    collection.create_index(&spec(&["v"], false)).unwrap();

    set_failpoint(1, "drop_index");
    let error = collection.drop_index("v").unwrap_err();
    clear_failpoint();
    assert!(matches!(error, Error::ShardedUnsupported { .. }), "{error}");
    assert!(error.to_string().contains("shard 1"), "{error}");

    let per_shard = collection.list_indexes_by_shard().unwrap();
    assert_eq!(per_shard[0], Vec::new());
    assert_eq!(per_shard[1], vec![("v".to_string(), false)]);
    assert_eq!(per_shard[2], Vec::new());
    // The catalog was republished to match the partial on-disk state.
    assert_eq!(
        collection.index_status(),
        per_shard,
        "catalog must not claim the index is gone everywhere"
    );

    assert!(collection.drop_index("v").unwrap());
    assert!(collection
        .list_indexes_by_shard()
        .unwrap()
        .iter()
        .all(Vec::is_empty));
}

#[test]
fn sharded_unique_index_outside_id_is_rejected_by_core() {
    // The other tests in this file set process-global index failpoints; take
    // the same lock so this negative case cannot observe an injected failure.
    let _guard = FAILPOINT.lock().unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let collection = build(root.path());

    let error = collection.create_index(&spec(&["v"], true)).unwrap_err();
    assert!(
        matches!(error, Error::ShardedUnsupported { .. }),
        "typed rejection: {error}"
    );
    let text = error.to_string();
    assert!(text.contains("create_index"), "{text}");
    assert!(text.contains("global_unique"), "{text}");
    assert!(
        collection
            .list_indexes_by_shard()
            .unwrap()
            .iter()
            .all(Vec::is_empty),
        "a rejected unique index must not be created anywhere"
    );

    // `_id` is routed deterministically, so a unique `_id` index stays allowed.
    collection.create_index(&spec(&["_id"], true)).unwrap();
    assert!(collection
        .list_indexes_by_shard()
        .unwrap()
        .iter()
        .all(|indexes| indexes
            .iter()
            .any(|(name, unique)| name == "_id" && *unique)));
}

#[test]
fn sharded_search_index_create_through_definition_rolls_back() {
    let _guard = FAILPOINT.lock().unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let collection = build(root.path());
    let def = SearchIndexDef::single(SearchKind::Fuzzy, "body");

    set_failpoint(1, "create_search_index");
    let error = collection.create_search_index(&def).unwrap_err();
    clear_failpoint();
    assert!(error.to_string().contains("create_search_index"), "{error}");
    assert!(error.to_string().contains("shard 1"), "{error}");
    let status = collection.search_index_status().unwrap();
    assert!(
        status.iter().all(|shard| shard["fuzzy"] == json!([])),
        "no fuzzy copy survives the rollback: {status:?}"
    );

    // The same call succeeds once the injected failure is gone.
    collection.create_search_index(&def).unwrap();
    let status = collection.search_index_status().unwrap();
    assert!(status.iter().all(|shard| shard["fuzzy"] == json!(["body"])));
    assert!(collection
        .drop_search_index(SearchKind::Fuzzy, "body")
        .unwrap());
}
