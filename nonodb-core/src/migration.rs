//! Standard → columnar migration with verification and rollback.

use std::collections::HashSet;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::collection::IndexSpec;
use crate::columnar::Settings;
use crate::error::{Error, Result};
use crate::history::HistoryEntry;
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

fn visible_digest(collection: &Collection<'_>) -> Result<(usize, String)> {
    let mut digest = Sha256::new();
    let mut after: Option<Value> = None;
    let mut count = 0usize;
    loop {
        let page = collection.find(&FindQuery {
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

#[allow(clippy::too_many_arguments)]
fn replay_history(source: &Collection<'_>, target: &Collection<'_>, id: &str) -> Result<usize> {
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
                        &json!({"_id": id}),
                        &json!({"$set": Value::Object(set)}),
                        false,
                    )?;
                } else {
                    target.insert_one(doc)?;
                }
            }
            "delete" => {
                if target.find_by_key(id)?.is_some() {
                    target.delete(&json!({"_id": id}), false)?;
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

/// Migrates a standard collection into a new columnar collection.
///
/// The source is never modified. Documents, IDs, indexes, TTL configuration and
/// history are replayed into the target, then counts, a canonical document
/// checksum, index definitions and history are verified. On any failure the
/// newly created target collection is dropped, so the caller can keep using the
/// standard source without a partial columnar copy.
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
    if target_store.collection_profile(target_name)?.is_some() {
        return Err(Error::Query(format!(
            "target collection `{target_name}` already exists"
        )));
    }

    let history_max_versions = source_store.collection_history(source_name)?;
    let ttl_after = source_store.collection_ttl_after(source_name)?;
    let ttl_seconds = source_store.collection_ttl(source_name)?;
    let ttl_purge = source_store.collection_ttl_purge(source_name)?;
    let indexes = source.list_index_defs()?;
    let text_indexes = source.list_text_indexes()?;
    let fuzzy_indexes = source.list_fuzzy_indexes()?;
    let vector_indexes = source.list_vector_indexes()?;

    target_store.create_columnar_collection(target_name, settings)?;
    let outcome = (|| -> Result<MigrationReport> {
        if let Some(failpoint) = failpoint {
            failpoint()?;
        }
        if let Some((field, seconds)) = ttl_after.as_ref() {
            target_store.set_collection_ttl_after(target_name, field, *seconds, Some(ttl_purge))?;
        } else if let Some(seconds) = ttl_seconds {
            target_store.set_collection_ttl_with_purge(
                target_name,
                Some(seconds),
                Some(ttl_purge),
            )?;
        }
        target_store.set_collection_history(target_name, history_max_versions)?;
        let target = target_store.collection(target_name)?;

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
            target.create_indexes(&[index_spec(def)])?;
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

        let (source_docs, source_checksum) = visible_digest(&source)?;
        let (target_docs, target_checksum) = visible_digest(&target)?;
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
            let target_history = target.history_all(id, true)?;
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
        let target_ttl_after = target_store.collection_ttl_after(target_name)?;
        let target_ttl_seconds = target_store.collection_ttl(target_name)?;
        if target_ttl_after != ttl_after
            || target_ttl_seconds != ttl_seconds
            || target_store.collection_history(target_name)? != history_max_versions
        {
            return Err(Error::Query(
                "migration verification failed: TTL or history config differs".into(),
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
            ttl_seconds: ttl_after
                .as_ref()
                .map(|(_, seconds)| *seconds)
                .or(ttl_seconds),
            ttl_field: ttl_after.map(|(field, _)| field),
            history_max_versions,
            checksum: source_checksum,
        })
    })();

    if outcome.is_err() {
        let _ = target_store.drop_collection(target_name);
    }
    outcome
}

/// Migrates a standard collection into a new columnar collection.
///
/// The source is never modified. Documents, IDs, indexes, TTL configuration and
/// history are replayed into the target, then counts, a canonical document
/// checksum, index definitions and history are verified. On any failure the
/// newly created target collection is dropped, so the caller can keep using the
/// standard source without a partial columnar copy.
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
    }
}
