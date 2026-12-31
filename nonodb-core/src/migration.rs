//! Standard → columnar shared migration with verification and rollback.
//!
//! The target is the same shape the daemon creates for a new ordinary
//! collection: a **sharded catalog with exactly one columnar shard**. This is
//! deliberate. A plain root-store columnar collection is no longer the default
//! and would silently lose the one-shard atomic surface that clients rely on.

use std::collections::HashSet;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::collection::IndexSpec;
use crate::columnar::Settings;
use crate::error::{Error, Result};
use crate::history::HistoryEntry;
use crate::shard::{ShardOptions, ShardedCollection};
use crate::{Collection, CollectionProfile, FindQuery, Store};

/// Result of a completed standard → columnar migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationReport {
    pub source: String,
    pub target: String,
    pub documents: usize,
    pub history_ids: usize,
    pub indexes: usize,
    pub text_indexes: usize,
    pub fuzzy_indexes: usize,
    pub vector_indexes: usize,
    pub ttl_seconds: Option<u64>,
    pub ttl_field: Option<String>,
    pub history_max_versions: usize,
    pub checksum: String,
}

fn id_gt_filter(after: Option<&Value>) -> Value {
    match after {
        Some(id) => json!({"_id": {"$gt": id}}),
        None => json!({}),
    }
}

fn visible_digest<F>(mut find: F) -> Result<(usize, String)>
where
    F: FnMut(&FindQuery) -> Result<Vec<Value>>,
{
    let mut digest = Sha256::new();
    let mut after: Option<Value> = None;
    let mut count = 0usize;
    loop {
        let page = find(&FindQuery {
            filter: id_gt_filter(after.as_ref()),
            sort: vec![("_id".into(), 1)],
            limit: Some(500),
            ..Default::default()
        })?;
        if page.is_empty() {
            break;
        }
        for doc in &page {
            let bytes = serde_json::to_vec(doc)?;
            digest.update((bytes.len() as u64).to_be_bytes());
            digest.update(bytes);
        }
        count += page.len();
        after = page.last().and_then(|doc| doc.get("_id")).cloned();
        if page.len() < 500 {
            break;
        }
    }
    Ok((count, format!("{:x}", digest.finalize())))
}

fn history_signature(entries: &[HistoryEntry]) -> Vec<(String, Option<Value>, bool)> {
    let mut out: Vec<_> = entries
        .iter()
        .map(|entry| (entry.op.clone(), entry.doc.clone(), entry.deleted))
        .collect();
    out.reverse();
    out
}

fn replay_history(source: &Collection<'_>, target: &ShardedCollection, id: &str) -> Result<usize> {
    let mut entries = source.history_all(id, true)?;
    if entries.is_empty() {
        return Ok(0);
    }
    entries.reverse();
    let mut start = 0usize;
    if entries[0].op != "insert" {
        // History retention may have pruned the original insert. Seed the
        // oldest retained snapshot so the remaining operations can replay.
        if let Some(doc) = entries[0].doc.clone() {
            target.insert_one(doc)?;
        }
        start = 1;
    }
    for entry in &entries[start..] {
        match entry.op.as_str() {
            "insert" => {
                if let Some(doc) = entry.doc.clone() {
                    if target.find_by_key(id)?.is_none() {
                        target.insert_one(doc)?;
                    }
                }
            }
            "update" => {
                let Some(doc) = entry.doc.clone() else {
                    continue;
                };
                let mut set = doc.as_object().cloned().unwrap_or_default();
                set.remove("_id");
                if target.find_by_key(id)?.is_some() {
                    target.update(
                        &json!({"_id": crate::id::value_from_key(id)}),
                        &json!({"$set": Value::Object(set)}),
                        false,
                    )?;
                } else {
                    target.insert_one(doc)?;
                }
            }
            "delete" => {
                if target.find_by_key(id)?.is_some() {
                    target.delete(&json!({"_id": crate::id::value_from_key(id)}), false)?;
                }
            }
            other => {
                return Err(Error::Query(format!(
                    "unsupported history operation `{other}` during migration"
                )))
            }
        }
    }
    Ok(entries.len())
}

fn index_spec(def: &crate::IndexDef) -> IndexSpec {
    IndexSpec {
        fields: def.effective_fields(),
        name: def.name.clone(),
        directions: def.directions.clone(),
        unique: def.unique,
        sparse: def.sparse,
        partial_filter_expression: def.partial_filter_expression.clone(),
        include: def.include.clone(),
        geo: def.geo,
    }
}

fn target_path(store: &Store, name: &str) -> std::path::PathBuf {
    store.env().path().join(name)
}

/// Removes a failed target registration and its shard directory.
///
/// Only called for a target this migration created, after its handles were
/// dropped, so it can never touch the standard source.
fn drop_partial_target(store: &Store, name: &str) {
    let _ = store.drop_sharded(name);
    let _ = std::fs::remove_dir_all(target_path(store, name));
}

fn target_exists(store: &Store, name: &str) -> Result<bool> {
    Ok(store.collection_profile(name)?.is_some()
        || store.sharded_catalog(name)?.is_some()
        || target_path(store, name).exists())
}

/// Migrates a standard collection into a new **one-shard sharded columnar**
/// collection.
///
/// The source is never modified. Documents, IDs, indexes, TTL configuration and
/// history are replayed into the target, then counts, a canonical document
/// checksum, index definitions, TTL and history are verified. On any failure
/// the newly created target catalog and shard directory are removed, so the
/// caller can keep using the standard source without a partial columnar copy.
fn migrate_to_columnar_inner(
    source_store: &Store,
    source_name: &str,
    target_store: &Store,
    target_name: &str,
    settings: &Settings,
    failpoint: Option<&dyn Fn() -> Result<()>>,
) -> Result<MigrationReport> {
    if source_name == target_name && std::ptr::eq(source_store, target_store) {
        return Err(Error::Query(
            "migration target must use a different collection name".into(),
        ));
    }
    let source = source_store.collection(source_name)?;
    if source.profile() != CollectionProfile::Standard {
        return Err(Error::Query(
            "standard → columnar migration requires a standard source".into(),
        ));
    }
    if target_exists(target_store, target_name)? {
        return Err(Error::Query(format!(
            "target collection `{target_name}` already exists"
        )));
    }

    let history_max_versions = source_store.collection_history(source_name)?;
    let ttl_after = source_store.collection_ttl_after(source_name)?;
    let ttl_seconds = source_store.collection_ttl(source_name)?;
    let ttl_purge = source_store.collection_ttl_purge(source_name)?;
    let expected_ttl_seconds = ttl_after
        .as_ref()
        .map(|(_, seconds)| *seconds)
        .or(ttl_seconds);
    let expected_ttl_field = ttl_after.as_ref().map(|(field, _)| field.clone());
    let indexes = source.list_index_defs()?;
    let text_indexes = source.list_text_indexes()?;
    let fuzzy_indexes = source.list_fuzzy_indexes()?;
    let vector_indexes = source.list_vector_indexes()?;

    let options = ShardOptions {
        shards: 1,
        settings: settings.clone(),
        ..Default::default()
    };
    let mut target =
        match ShardedCollection::create(target_store.env().path(), target_name, options) {
            Ok(target) => target,
            Err(error) => {
                let _ = std::fs::remove_dir_all(target_path(target_store, target_name));
                return Err(error);
            }
        };

    let outcome = (|| -> Result<MigrationReport> {
        if let Some(failpoint) = failpoint {
            failpoint()?;
        }
        if let Some((field, seconds)) = ttl_after.as_ref() {
            target.set_ttl_after(field, *seconds, Some(ttl_purge))?;
        } else if let Some(seconds) = ttl_seconds {
            target.set_ttl(Some(seconds), Some(ttl_purge))?;
        }
        target.set_history(history_max_versions)?;

        let history_ids = source.history_ids()?;
        let mut migrated_history = HashSet::with_capacity(history_ids.len());
        for id in &history_ids {
            replay_history(&source, &target, id)?;
            migrated_history.insert(id.clone());
        }

        // Copy visible documents that have no retained history. Deleted ids are
        // already covered by their history tombstones.
        let mut after: Option<Value> = None;
        loop {
            let page = source.find(&FindQuery {
                filter: id_gt_filter(after.as_ref()),
                sort: vec![("_id".into(), 1)],
                limit: Some(500),
                ..Default::default()
            })?;
            if page.is_empty() {
                break;
            }
            for doc in &page {
                let Some(id) = doc.get("_id").and_then(crate::id::key_from_value) else {
                    return Err(Error::InvalidId);
                };
                if !migrated_history.contains(&id) {
                    target.insert_one(doc.clone())?;
                }
            }
            after = page.last().and_then(|doc| doc.get("_id")).cloned();
            if page.len() < 500 {
                break;
            }
        }

        for def in &indexes {
            target.create_index(&index_spec(def))?;
        }
        for field in &text_indexes {
            target.create_text_index(field)?;
        }
        for field in &fuzzy_indexes {
            target.create_fuzzy_index(field)?;
        }
        for def in &vector_indexes {
            target.create_vector_index(&def.field, def.dims, def.metric)?;
        }

        let (source_docs, source_checksum) = visible_digest(|query| source.find(query))?;
        let (target_docs, target_checksum) = visible_digest(|query| target.find(query))?;
        if source_docs != target_docs || source_checksum != target_checksum {
            return Err(Error::Query(format!(
                "migration verification failed: source {source_docs} docs/{source_checksum}, \
                 target {target_docs} docs/{target_checksum}"
            )));
        }
        let target_history_ids = target.history_ids()?;
        if target_history_ids != history_ids {
            return Err(Error::Query(
                "migration verification failed: history id set differs".into(),
            ));
        }
        for id in &history_ids {
            let source_history = source.history_all(id, true)?;
            let target_history = target.history(id, None, true)?;
            if history_signature(&source_history) != history_signature(&target_history) {
                return Err(Error::Query(format!(
                    "migration verification failed: history differs for id `{id}`"
                )));
            }
        }
        if source.list_indexes()? != target.list_indexes()?
            || source.list_text_indexes()? != target.list_text_indexes()?
            || source.list_fuzzy_indexes()? != target.list_fuzzy_indexes()?
            || source
                .list_vector_indexes()?
                .into_iter()
                .map(|def| (def.field, def.dims, def.metric))
                .collect::<Vec<_>>()
                != target
                    .list_vector_indexes()?
                    .into_iter()
                    .map(|def| (def.field, def.dims, def.metric))
                    .collect::<Vec<_>>()
        {
            return Err(Error::Query(
                "migration verification failed: indexes differ".into(),
            ));
        }
        let target_ttl = target.ttl();
        if target.shard_count() != 1
            || target_ttl.0 != expected_ttl_seconds
            || target_ttl.1 != expected_ttl_field
            || target_ttl.2 != ttl_purge
            || target.catalog().history_max_versions.unwrap_or(0) != history_max_versions
        {
            return Err(Error::Query(
                "migration verification failed: target is not a one-shard catalog with the \
                 source TTL and history config"
                    .into(),
            ));
        }

        Ok(MigrationReport {
            source: source_name.to_string(),
            target: target_name.to_string(),
            documents: source_docs,
            history_ids: history_ids.len(),
            indexes: indexes.len(),
            text_indexes: text_indexes.len(),
            fuzzy_indexes: fuzzy_indexes.len(),
            vector_indexes: vector_indexes.len(),
            ttl_seconds: expected_ttl_seconds,
            ttl_field: expected_ttl_field,
            history_max_versions,
            checksum: source_checksum,
        })
    })();

    let outcome = match outcome {
        Ok(report) => match target_store.register_sharded(target_name, target.catalog()) {
            Ok(_) => match target_store.sharded_catalog(target_name) {
                Ok(Some(catalog)) if catalog.shards.len() == 1 => Ok(report),
                Ok(_) => Err(Error::Query(
                    "migration verification failed: target is not a one-shard sharded catalog"
                        .into(),
                )),
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        },
        Err(error) => Err(error),
    };

    // Release the catalog lock and every shard environment before deleting a
    // failed target directory.
    drop(target);
    if outcome.is_err() {
        drop_partial_target(target_store, target_name);
    }
    outcome
}

/// Migrates a standard collection into a new one-shard sharded columnar
/// collection.
///
/// The target is registered in `target_store` only after every count,
/// checksum, history, index and TTL check passes. The source is never modified.
/// On any failure the target catalog registration and shard directory are
/// removed, so no partial columnar copy is left behind.
pub fn migrate_to_columnar(
    source_store: &Store,
    source_name: &str,
    target_store: &Store,
    target_name: &str,
    settings: &Settings,
) -> Result<MigrationReport> {
    migrate_to_columnar_inner(
        source_store,
        source_name,
        target_store,
        target_name,
        settings,
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::ShardedCollection;

    fn root_has_collection(store: &Store, name: &str) -> bool {
        let rtxn = store.read_txn().unwrap();
        let found = store.collection_at(&rtxn, name).unwrap().is_some();
        rtxn.commit().unwrap();
        found
    }

    #[test]
    fn failed_migration_rolls_back_target() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        store
            .create_collection("docs", CollectionProfile::Standard)
            .unwrap();
        store
            .collection("docs")
            .unwrap()
            .insert_one(json!({"_id": "a"}))
            .unwrap();
        let error = migrate_to_columnar_inner(
            &store,
            "docs",
            &store,
            "col",
            &Settings::default(),
            Some(&|| Err(Error::Query("injected migration failure".into()))),
        )
        .unwrap_err();
        assert!(error.to_string().contains("injected migration failure"));
        assert!(store.collection_profile("col").unwrap().is_none());
        assert!(store.sharded_catalog("col").unwrap().is_none());
        assert!(!dir.path().join("col").exists());
        assert_eq!(
            store.collection_profile("docs").unwrap(),
            Some(CollectionProfile::Standard)
        );
    }

    #[test]
    fn migration_target_is_one_shard_sharded_catalog_with_verified_data() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        store
            .create_collection("docs", CollectionProfile::Standard)
            .unwrap();
        store.set_collection_history("docs", 5).unwrap();
        store
            .set_collection_ttl_with_purge("docs", Some(3600), Some(true))
            .unwrap();
        let source = store.collection("docs").unwrap();
        source
            .insert_one(json!({"_id": "a", "sku": "A", "v": 1, "title": "alpha"}))
            .unwrap();
        source
            .update(&json!({"_id": "a"}), &json!({"$set": {"v": 2}}), false)
            .unwrap();
        source
            .insert_one(json!({"_id": "b", "sku": "B", "v": 3, "title": "beta"}))
            .unwrap();
        source.delete(&json!({"_id": "b"}), false).unwrap();
        source
            .create_indexes(&[IndexSpec {
                fields: vec!["sku".into()],
                name: "sku_unique".into(),
                directions: Vec::new(),
                unique: true,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            }])
            .unwrap();
        source.create_text_index("title").unwrap();

        let report = migrate_to_columnar(
            &store,
            "docs",
            &store,
            "docs_columnar",
            &Settings::default(),
        )
        .unwrap();
        assert_eq!(report.documents, 1);
        assert_eq!(report.history_ids, 2);
        assert_eq!(report.indexes, 1);
        assert_eq!(report.text_indexes, 1);
        assert_eq!(report.ttl_seconds, Some(3600));
        assert_eq!(report.ttl_field, None);
        assert_eq!(report.history_max_versions, 5);

        let catalog = store
            .sharded_catalog("docs_columnar")
            .unwrap()
            .expect("target must be a sharded catalog");
        assert_eq!(catalog.shards.len(), 1);
        assert_eq!(catalog.profile, crate::shard::SHARDED_PROFILE);
        assert_eq!(catalog.ttl_seconds, Some(3600));
        assert_eq!(catalog.ttl_field, None);
        assert!(catalog.ttl_purge_history);
        assert_eq!(catalog.history_max_versions, Some(5));
        assert_eq!(
            store.collection_profile("docs_columnar").unwrap(),
            Some(CollectionProfile::Columnar)
        );
        assert!(
            !root_has_collection(&store, "docs_columnar"),
            "target must not be a root-store plain collection"
        );
        assert!(dir.path().join("docs_columnar/catalog.json").is_file());
        assert!(dir.path().join("docs_columnar/shard-0000").is_dir());

        let target = ShardedCollection::open(dir.path(), "docs_columnar").unwrap();
        assert_eq!(target.shard_count(), 1);
        assert_eq!(target.count(&json!({})).unwrap(), 1);
        assert_eq!(target.find_by_key("a").unwrap().unwrap()["v"], json!(2));
        assert_eq!(
            target.list_indexes().unwrap(),
            vec![("sku_unique".into(), true)]
        );
        assert_eq!(
            target.list_text_indexes().unwrap(),
            vec!["title".to_string()]
        );
        assert_eq!(
            target.history_ids().unwrap(),
            vec!["a".to_string(), "b".to_string()]
        );
        assert_eq!(target.ttl(), (Some(3600), None, true));
        let source_history = source.history_all("a", true).unwrap();
        let target_history = target.history("a", None, true).unwrap();
        assert_eq!(
            history_signature(&source_history),
            history_signature(&target_history)
        );
        drop(target);

        // The standard source is untouched.
        assert_eq!(
            store.collection_profile("docs").unwrap(),
            Some(CollectionProfile::Standard)
        );
        assert_eq!(source.count(&json!({})).unwrap(), 1);
        assert_eq!(
            source.history_ids().unwrap(),
            vec!["a".to_string(), "b".to_string()]
        );
    }
}
