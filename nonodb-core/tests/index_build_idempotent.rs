//! `create_indexes` is idempotent: a repeated call with the same definition
//! must not rescan the collection.
//!
//! The job worker calls `--create-indexes` on start-up, so ten workers starting
//! at once used to mean ten full index rebuilds per environment. The observable
//! contract is the report: the first call reports `created`, every later call
//! with the same definition reports `unchanged` and leaves the postings alone.
//! A deliberate rebuild still exists as `reindex`, which drops first.

use nonodb_core::{IndexSpec, Store};
use serde_json::json;
use tempfile::TempDir;

fn spec(fields: &[&str]) -> IndexSpec {
    IndexSpec {
        fields: fields.iter().map(|field| field.to_string()).collect(),
        name: String::new(),
        directions: Vec::new(),
        unique: false,
        sparse: false,
        partial_filter_expression: None,
        include: Vec::new(),
        geo: false,
    }
}

fn store() -> (TempDir, Store) {
    let dir = TempDir::new().unwrap();
    let store = Store::open(dir.path()).unwrap();
    (dir, store)
}

#[test]
fn repeated_create_reports_unchanged_and_keeps_the_index_usable() {
    let (_dir, store) = store();
    let coll = store.collection("jobs").unwrap();
    for n in 0..50 {
        coll.insert_one(json!({
            "_id": format!("job-{n:02}"),
            "status": if n % 2 == 0 { "pending" } else { "done" },
            "due_at": n,
        }))
        .unwrap();
    }

    let specs = vec![
        spec(&["status", "due_at"]),
        spec(&["status", "lease_until"]),
    ];
    let first = coll.create_indexes_report(&specs).unwrap();
    assert_eq!(first.created, vec!["status+due_at", "status+lease_until"]);
    assert!(first.unchanged.is_empty());

    // The second call must be a no-op, not another scan.
    let second = coll.create_indexes_report(&specs).unwrap();
    assert!(
        second.created.is_empty(),
        "no rebuild: {:?}",
        second.created
    );
    assert_eq!(second.unchanged, first.created);

    // The index still answers the claim-style range query after the no-op.
    let due = coll
        .find(&nonodb_core::FindQuery {
            filter: json!({"status": "pending", "due_at": {"$lte": 10}}),
            sort: vec![],
            skip: 0,
            limit: Some(100),
            ..Default::default()
        })
        .unwrap();
    assert!(!due.is_empty());
}

#[test]
fn a_changed_definition_is_still_a_conflict_not_a_silent_rebuild() {
    let (_dir, store) = store();
    let coll = store.collection("jobs_conflict").unwrap();
    coll.create_indexes(&[spec(&["status", "due_at"])]).unwrap();

    let mut sparse = spec(&["status", "due_at"]);
    sparse.sparse = true;
    let error = coll.create_indexes_report(&[sparse]).unwrap_err();
    assert!(
        error.to_string().contains("index name conflict"),
        "unexpected error: {error}"
    );
}

#[test]
fn reindex_still_forces_a_build() {
    let (_dir, store) = store();
    let coll = store.collection("jobs_reindex").unwrap();
    coll.insert_one(json!({"_id": "a", "status": "pending", "due_at": 1}))
        .unwrap();
    coll.create_indexes(&[spec(&["status", "due_at"])]).unwrap();
    assert!(coll
        .create_indexes_report(&[spec(&["status", "due_at"])])
        .unwrap()
        .created
        .is_empty());

    let report = coll.reindex().unwrap();
    assert_eq!(report.secondary, vec!["status+due_at"]);

    // After the rebuild the definition exists again, so a plain create is a
    // no-op rather than a second rebuild.
    assert!(coll
        .create_indexes_report(&[spec(&["status", "due_at"])])
        .unwrap()
        .created
        .is_empty());
}
