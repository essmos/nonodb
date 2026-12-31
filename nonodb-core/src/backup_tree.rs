//! Whole-root backup: walks a mixed data root of single LMDB stores and
//! sharded catalogs, copies each environment consistently and writes one
//! manifest tree. Restore/compression are intentionally out of scope.

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::heed::{CompactionOption, EnvFlags, EnvOpenOptions};
use crate::shard::read_catalog;
use crate::verify::sha256_file;
use crate::{Store, MAX_DBS};
use serde_json::{json, Value};

const MANIFEST: &str = "manifest.json";
const INTERNAL_SKIPPED: &[&str] = &[".node/", "lock.mdb", ".compact.lock"];

#[derive(Default, Clone)]
pub struct Filters {
    pub db: Option<String>,
    pub collection: Option<String>,
}

/// Copies one LMDB environment directory to the given `data.mdb` target.
/// Online callers pass a copier backed by the handles they already hold, so a
/// scheduled backup never opens an environment with conflicting options.
pub type EnvCopier<'a> = &'a dyn Fn(&Path, &Path) -> Result<(), String>;

pub fn run_filtered(
    data_root: &Path,
    out_root: &Path,
    with_sidecars: bool,
    filters: &Filters,
) -> Result<Value, String> {
    run_filtered_with(data_root, out_root, with_sidecars, filters, None)
}

pub fn run_filtered_with(
    data_root: &Path,
    out_root: &Path,
    with_sidecars: bool,
    filters: &Filters,
    copier: Option<EnvCopier<'_>>,
) -> Result<Value, String> {
    if !data_root.is_dir() {
        return Err(format!(
            "data root is not a directory: {}",
            data_root.display()
        ));
    }
    std::fs::create_dir_all(out_root).map_err(|e| e.to_string())?;

    let mut entries = Vec::new();
    let mut failures = Vec::new();
    if data_root.join("data.mdb").is_file() {
        if filters.db.as_deref().is_some_and(|db| db != "default") {
            return Err(format!(
                "no_entries_matched db={} root={}",
                filters.db.as_deref().unwrap_or(""),
                data_root.display()
            ));
        }
        match database_or_single_entry_with(
            data_root,
            out_root,
            "default",
            with_sidecars,
            filters.collection.as_deref(),
            copier,
        ) {
            Ok(entry) => entries.push(entry),
            Err(error) => {
                let _ = std::fs::remove_dir_all(out_root.join("default"));
                let kind = database_entry_kind(data_root);
                failures.push(json!({"kind": kind, "name": "default", "error": error}));
            }
        }
    } else if data_root.join("catalog.json").is_file() {
        let name = data_root
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.is_empty())
            .unwrap_or("sharded");
        if filters.db.as_deref().is_some_and(|db| db != name)
            || !sharded_matches(data_root, name, filters.collection.as_deref())?
        {
            return Err(format!(
                "no_entries_matched db={name} collection={} root={}",
                filters.collection.as_deref().unwrap_or("*"),
                data_root.display()
            ));
        }
        match sharded_entry(data_root, out_root, name, with_sidecars, copier) {
            Ok(entry) => entries.push(entry),
            Err(error) => {
                let _ = std::fs::remove_dir_all(out_root.join(name));
                failures.push(json!({"kind": "sharded", "name": name, "error": error}));
            }
        }
    } else {
        let mut children: Vec<_> = std::fs::read_dir(data_root)
            .map_err(|e| e.to_string())?
            .filter_map(Result::ok)
            .filter(|entry| entry.file_type().is_ok_and(|ty| ty.is_dir()))
            .collect();
        children.sort_by_key(|entry| entry.file_name());
        for child in children {
            let source = child.path();
            let name = child.file_name().to_string_lossy().into_owned();
            if name == ".node" {
                continue;
            }
            if filters.db.as_deref().is_some_and(|db| db != name) {
                continue;
            }
            if source.join("data.mdb").is_file() {
                match database_or_single_entry_with(
                    &source,
                    out_root,
                    &name,
                    with_sidecars,
                    filters.collection.as_deref(),
                    copier,
                ) {
                    Ok(entry) => entries.push(entry),
                    Err(error) => {
                        let _ = std::fs::remove_dir_all(out_root.join(&name));
                        let kind = database_entry_kind(&source);
                        failures.push(json!({"kind": kind, "name": name, "error": error}));
                    }
                }
            } else if source.join("catalog.json").is_file() {
                if !sharded_matches(&source, &name, filters.collection.as_deref())? {
                    continue;
                }
                match sharded_entry(&source, out_root, &name, with_sidecars, copier) {
                    Ok(entry) => entries.push(entry),
                    Err(error) => {
                        let _ = std::fs::remove_dir_all(out_root.join(&name));
                        failures.push(json!({"kind": "sharded", "name": name, "error": error}));
                    }
                }
            }
        }
    }

    if entries.is_empty() && failures.is_empty() {
        return Err(format!(
            "no_entries_matched db={} collection={} root={}",
            filters.db.as_deref().unwrap_or("*"),
            filters.collection.as_deref().unwrap_or("*"),
            data_root.display()
        ));
    }

    let manifest = json!({
        "version": 1,
        "kind": "nonodb-root-backup",
        "created_at_ms": now_ms(),
        "source": data_root.display().to_string(),
        "entries_total": entries.len() + failures.len(),
        "entries_succeeded": entries.len(),
        "failed_entries": failures.len(),
        "filters": {
            "db": filters.db,
            "collection": filters.collection,
        },
        "internal": {
            "policy": "skipped",
            "skipped": INTERNAL_SKIPPED,
            "note": "Internal metadata directories and lock files are skipped whole by policy; they are never copied partially."
        },
        "entries": entries,
        "failures": failures.clone(),
    });
    write_json(&out_root.join(MANIFEST), &manifest)?;
    let total_docs: u64 = manifest["entries"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| entry["documents"].as_u64())
        .sum();
    eprintln!(
        "backup: {} succeeded, {} failed, {} documents -> {}",
        manifest["entries_succeeded"].as_u64().unwrap_or(0),
        manifest["failed_entries"].as_u64().unwrap_or(0),
        total_docs,
        out_root.join(MANIFEST).display()
    );
    if manifest["failed_entries"].as_u64().unwrap_or(0) > 0 {
        let failed: Vec<String> = failures
            .iter()
            .map(|failure| {
                format!(
                    "{}/{}",
                    failure["kind"].as_str().unwrap_or("?"),
                    failure["name"].as_str().unwrap_or("?")
                )
            })
            .collect();
        return Err(format!(
            "partial_backup entries_failed={} entries_succeeded={} failed={} manifest={}",
            manifest["failed_entries"].as_u64().unwrap_or(0),
            manifest["entries_succeeded"].as_u64().unwrap_or(0),
            failed.join(","),
            out_root.join(MANIFEST).display()
        ));
    }
    Ok(manifest)
}

pub fn database_or_single_entry(
    source: &Path,
    out_root: &Path,
    name: &str,
    with_sidecars: bool,
    collection: Option<&str>,
) -> Result<Value, String> {
    database_or_single_entry_with(source, out_root, name, with_sidecars, collection, None)
}

pub fn database_or_single_entry_with(
    source: &Path,
    out_root: &Path,
    name: &str,
    with_sidecars: bool,
    collection: Option<&str>,
    copier: Option<EnvCopier<'_>>,
) -> Result<Value, String> {
    let nested = nested_sharded_dirs(source)?;
    if nested.is_empty() {
        single_entry(source, out_root, name, with_sidecars, collection, copier)
    } else {
        database_entry(
            source,
            out_root,
            name,
            with_sidecars,
            collection,
            &nested,
            copier,
        )
    }
}

fn database_entry_kind(source: &Path) -> &'static str {
    if nested_sharded_dirs(source).is_ok_and(|nested| !nested.is_empty()) {
        "database"
    } else {
        "single"
    }
}

/// Sharded collections owned by one database environment live at
/// `<database>/<collection>/catalog.json`; the environment itself still has a
/// `data.mdb` for the non-sharded collections.
pub fn nested_sharded_dirs(source: &Path) -> Result<Vec<(String, PathBuf)>, String> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(source).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        if !entry.file_type().is_ok_and(|ty| ty.is_dir()) {
            continue;
        }
        let path = entry.path();
        if !path.join("catalog.json").is_file() {
            continue;
        }
        out.push((entry.file_name().to_string_lossy().into_owned(), path));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

fn database_entry(
    source: &Path,
    out_root: &Path,
    name: &str,
    with_sidecars: bool,
    collection: Option<&str>,
    nested: &[(String, PathBuf)],
    copier: Option<EnvCopier<'_>>,
) -> Result<Value, String> {
    let mut selected = Vec::new();
    for (collection_name, path) in nested {
        let catalog = read_catalog(path).map_err(|e| e.to_string())?;
        let matches = collection
            .is_none_or(|wanted| catalog.collection == wanted || collection_name == wanted);
        if matches {
            selected.push((collection_name.clone(), path.clone(), catalog));
        }
    }

    // When the filter selects a sharded collection, copy the database
    // environment whole; its local collections are not the target of the
    // filter and dropping them here would make the entry incomplete.
    let local_filter = if collection.is_some() && !selected.is_empty() {
        None
    } else {
        collection
    };
    let single = single_entry(source, out_root, name, with_sidecars, local_filter, copier)?;
    let mut collections = single["collections"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let mut local_documents = single["documents"].as_u64().unwrap_or(0);
    for (collection_name, _, _) in &selected {
        if let Some(index) = collections
            .iter()
            .position(|entry| entry["name"].as_str() == Some(collection_name))
        {
            let removed = collections.remove(index);
            local_documents =
                local_documents.saturating_sub(removed["documents"].as_u64().unwrap_or(0));
        }
    }

    let nested_target = out_root.join(name);
    let mut sharded = Vec::with_capacity(selected.len());
    for (collection_name, path, _) in &selected {
        let mut entry =
            sharded_entry(path, &nested_target, collection_name, with_sidecars, copier)?;
        // Shard paths in a nested entry are relative to the database root, not
        // to the collection directory, because restore swaps the whole
        // database entry (`default`) into place.
        if let Some(shards) = entry["shards"].as_array_mut() {
            for shard in shards {
                if let Some(relative) = shard["path"].as_str() {
                    shard["path"] = json!(format!("{collection_name}/{relative}"));
                }
            }
        }
        sharded.push(entry);
    }
    let sharded_documents: u64 = sharded
        .iter()
        .filter_map(|entry| entry["documents"].as_u64())
        .sum();
    let documents = local_documents.saturating_add(sharded_documents);
    eprintln!(
        "database: {name} ({} local documents, {} sharded collections, {} documents)",
        local_documents,
        sharded.len(),
        documents
    );
    Ok(json!({
        "kind": "database",
        "name": name,
        "relative_path": name,
        "data_file": "data.mdb",
        "data_size": single["data_size"].clone(),
        "sha256": single["sha256"].clone(),
        "documents": documents,
        "document_count": documents,
        "collections": collections,
        "sidecars": single["sidecars"].clone(),
        "sharded": sharded,
        "catalog_version": Value::Null,
        "shards": [],
    }))
}

/// Builds one self-contained whole-root image for a single database inside
/// `out_root`, containing its `data.mdb`, every nested sharded catalog with
/// every shard directory and the configured sidecars. The image carries a
/// `nonodb-root-backup` manifest, so the same verified restore path that reads
/// a whole-root backup also reads a scheduled per-database image.
///
/// A database without nested sharded collections is still captured, but the
/// caller usually only needs this for sharded roots.
pub fn image_for_database(
    source: &Path,
    out_root: &Path,
    name: &str,
    with_sidecars: bool,
) -> Result<Value, String> {
    image_for_database_with(source, out_root, name, with_sidecars, None)
}

pub fn image_for_database_with(
    source: &Path,
    out_root: &Path,
    name: &str,
    with_sidecars: bool,
    copier: Option<EnvCopier<'_>>,
) -> Result<Value, String> {
    std::fs::create_dir_all(out_root).map_err(|e| e.to_string())?;
    let entry = database_or_single_entry_with(source, out_root, name, with_sidecars, None, copier)?;
    let manifest = json!({
        "version": 1,
        "kind": "nonodb-root-backup",
        "created_at_ms": now_ms(),
        "source": source.display().to_string(),
        "entries_total": 1,
        "entries_succeeded": 1,
        "failed_entries": 0,
        "filters": { "db": name, "collection": Value::Null },
        "entries": [entry],
        "failures": [],
    });
    write_json(&out_root.join(MANIFEST), &manifest)?;
    Ok(manifest)
}

/// Report block that accompanies an archive built from a backup tree. It
/// records public per-shard checksums and counts only; it never contains key
/// material, identity files or private key paths.
pub fn tree_report(
    source: &Path,
    manifest: &Value,
    tree: &Path,
    wall: std::time::Duration,
) -> Value {
    let mut files = 0u64;
    let mut bytes = 0u64;
    collect_tree_stats(tree, &mut files, &mut bytes);
    let entries = manifest["entries"].as_array().cloned().unwrap_or_default();
    let documents: u64 = entries
        .iter()
        .filter_map(|entry| entry["documents"].as_u64())
        .sum();
    let shards: u64 = entries
        .iter()
        .map(|entry| {
            let top = entry["shards"]
                .as_array()
                .map_or(0, |shards| shards.len() as u64);
            let nested: u64 = entry["sharded"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|collection| {
                    collection["shards"]
                        .as_array()
                        .map_or(0, |shards| shards.len() as u64)
                })
                .sum();
            top + nested
        })
        .sum();
    let mut shard_hashes = serde_json::Map::new();
    for entry in &entries {
        let name = entry["name"].as_str().unwrap_or("");
        let mut collect = |shards: &Value| {
            for shard in shards.as_array().into_iter().flatten() {
                if let (Some(path), Some(sha)) = (shard["path"].as_str(), shard["sha256"].as_str())
                {
                    shard_hashes.insert(
                        format!("{name}/{path}/data.mdb"),
                        Value::String(sha.to_string()),
                    );
                }
            }
        };
        collect(&entry["shards"]);
        for nested in entry["sharded"].as_array().into_iter().flatten() {
            collect(&nested["shards"]);
        }
    }
    json!({
        "version": 1,
        "kind": "nonodb-root-backup-report",
        "source": source.display().to_string(),
        "entries": manifest["entries_total"],
        "entries_succeeded": manifest["entries_succeeded"],
        "failed_entries": manifest["failed_entries"],
        "documents": documents,
        "shards": shards,
        "shard_hashes": shard_hashes,
        "files": files,
        "uncompressed_bytes": bytes,
        "backup_wall_seconds": wall.as_secs_f64(),
        "total_wall_seconds": wall.as_secs_f64(),
        "compression": Value::Null,
        "archive_size_bytes": Value::Null,
        "archive_wall_seconds": Value::Null,
        "compression_ratio": Value::Null,
    })
}

fn collect_tree_stats(path: &Path, files: &mut u64, bytes: &mut u64) {
    let Ok(entries) = std::fs::read_dir(path) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_tree_stats(&path, files, bytes);
        } else if path.is_file() {
            *files += 1;
            *bytes += std::fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
        }
    }
}

fn sharded_matches(source: &Path, name: &str, collection: Option<&str>) -> Result<bool, String> {
    let Some(collection) = collection else {
        return Ok(true);
    };
    let catalog = read_catalog(source).map_err(|e| e.to_string())?;
    Ok(catalog.collection == collection || name == collection)
}

fn single_entry(
    source: &Path,
    out_root: &Path,
    name: &str,
    with_sidecars: bool,
    collection: Option<&str>,
    copier: Option<EnvCopier<'_>>,
) -> Result<Value, String> {
    let target = out_root.join(name);
    std::fs::create_dir_all(&target).map_err(|e| e.to_string())?;
    let data = target.join("data.mdb");
    copy_env(source, &data, copier)?;
    let filtered = if let Some(collection) = collection {
        Some(filter_single_collection(&target, collection)?)
    } else {
        None
    };
    let sidecars = copy_sidecars(source, &target, with_sidecars)?;
    let (documents, collections) = match filtered {
        Some(counts) => counts,
        None => count_single(&target)?,
    };
    remove_internal(&target);
    eprintln!(
        "single: {name} ({} collections, {} documents)",
        collections.len(),
        documents
    );
    Ok(json!({
        "kind": "single",
        "name": name,
        "relative_path": name,
        "collection_filter": collection,
        "data_file": "data.mdb",
        "data_size": file_len(&data)?,
        "sha256": sha256_file(&data).map_err(|e| e.to_string())?,
        "documents": documents,
        "document_count": documents,
        "collections": collections,
        "sidecars": sidecars,
        "catalog_version": Value::Null,
        "shards": [],
    }))
}

fn sharded_entry(
    source: &Path,
    out_root: &Path,
    name: &str,
    with_sidecars: bool,
    copier: Option<EnvCopier<'_>>,
) -> Result<Value, String> {
    let target = out_root.join(name);
    std::fs::create_dir_all(&target).map_err(|e| e.to_string())?;
    let mut catalog = read_catalog(source).map_err(|e| e.to_string())?;
    let catalog_version = catalog.version;
    let catalog_shards: Vec<(usize, String)> = catalog
        .shards
        .iter()
        .map(|shard| (shard.id, shard.path.clone()))
        .collect();
    let collection_root = source;
    let database_root = source.parent().unwrap_or(source);

    // Copy CATALOG.lock whole. It is an empty advisory lock file; its bytes
    // are useful for layout fidelity, never for restoring the lock state.
    let lock_src = source.join("CATALOG.lock");
    let lock_dst = target.join("CATALOG.lock");
    if lock_src.is_file() {
        std::fs::copy(&lock_src, &lock_dst).map_err(|e| e.to_string())?;
    } else {
        std::fs::write(&lock_dst, b"").map_err(|e| e.to_string())?;
    }

    let mut shards = Vec::with_capacity(catalog.shards.len());
    for index in 0..catalog.shards.len() {
        let mut shard_source = catalog.shard_path(database_root, &catalog.shards[index]);
        if !shard_source.join("data.mdb").is_file() {
            let direct = catalog.shard_path(source, &catalog.shards[index]);
            if direct.join("data.mdb").is_file() {
                shard_source = direct;
            }
        }
        let relative = shard_source
            .strip_prefix(collection_root)
            .map(Path::to_path_buf)
            .unwrap_or_else(|_| PathBuf::from(format!("shard-{index:04}")));
        if !shard_source.join("data.mdb").is_file() {
            return Err(format!(
                "missing_shard entry={name} shard={} path={}",
                catalog.shards[index].id,
                shard_source.display()
            ));
        }
        let shard_target = target.join(&relative);
        std::fs::create_dir_all(&shard_target).map_err(|e| e.to_string())?;
        let data = shard_target.join("data.mdb");
        copy_env(&shard_source, &data, copier)?;
        let sidecars = copy_sidecars(&shard_source, &shard_target, with_sidecars)?;
        let documents = count_shard(&shard_target, &catalog.collection)?;
        remove_internal(&shard_target);
        eprintln!(
            "shard: {name}/{} ({} documents)",
            relative.display(),
            documents
        );
        let id = catalog.shards[index].id;
        catalog.shards[index].path = Path::new(name)
            .join(&relative)
            .to_string_lossy()
            .into_owned();
        shards.push(json!({
            "id": id,
            "path": relative.to_string_lossy(),
            "catalog_version": catalog_version,
            "data_file": "data.mdb",
            "data_size": file_len(&data)?,
            "sha256": sha256_file(&data).map_err(|e| e.to_string())?,
            "documents": documents,
            "document_count": documents,
            "sidecars": sidecars,
        }));
    }
    // A concurrent publish/migration must not produce a manifest that claims
    // one catalog version while containing shards from another.
    let final_catalog = read_catalog(source).map_err(|e| {
        format!("catalog_changed entry={name} expected_version={catalog_version} error={e}")
    })?;
    let final_shards: Vec<(usize, String)> = final_catalog
        .shards
        .iter()
        .map(|shard| (shard.id, shard.path.clone()))
        .collect();
    if final_catalog.version != catalog_version || final_shards != catalog_shards {
        return Err(format!(
            "catalog_changed entry={name} expected_version={catalog_version} actual_version={} shards_changed={}",
            final_catalog.version,
            final_shards != catalog_shards
        ));
    }
    let catalog_path = target.join("catalog.json");
    write_json(
        &catalog_path,
        &serde_json::to_value(&catalog).map_err(|e| e.to_string())?,
    )?;
    let copied_catalog = read_catalog(&target).map_err(|e| {
        format!("catalog_mismatch entry={name} expected_version={catalog_version} error={e}")
    })?;
    if copied_catalog.version != catalog_version
        || copied_catalog.shards.len() != catalog_shards.len()
    {
        return Err(format!(
            "catalog_mismatch entry={name} expected_version={catalog_version} actual_version={} expected_shards={} actual_shards={}",
            copied_catalog.version,
            catalog_shards.len(),
            copied_catalog.shards.len()
        ));
    }
    let catalog_sha = sha256_file(&catalog_path).map_err(|e| e.to_string())?;
    let documents: u64 = shards
        .iter()
        .filter_map(|shard| shard["documents"].as_u64())
        .sum();
    eprintln!(
        "sharded: {name} (catalog v{}, {} shards, {} documents)",
        catalog.version,
        shards.len(),
        documents
    );
    Ok(json!({
        "kind": "sharded",
        "name": name,
        "relative_path": name,
        "collection": catalog.collection,
        "catalog": {
            "file": "catalog.json",
            "version": catalog.version,
            "shard_count": shards.len(),
            "sha256": catalog_sha,
        },
        "catalog_lock": {
            "file": "CATALOG.lock",
            "sha256": sha256_file(&lock_dst).map_err(|e| e.to_string())?,
        },
        "catalog_version": catalog.version,
        "documents": documents,
        "document_count": documents,
        "shards": shards,
    }))
}

pub fn filter_single_collection(
    path: &Path,
    collection: &str,
) -> Result<(u64, Vec<Value>), String> {
    let store = Store::open(path).map_err(|e| e.to_string())?;
    let names = store.collections().map_err(|e| e.to_string())?;
    if !names.iter().any(|name| name == collection) {
        return Err(format!(
            "collection_not_found collection={collection} path={}",
            path.display()
        ));
    }
    let documents = document_count(&store.collection(collection).map_err(|e| e.to_string())?)?;
    for name in names {
        if name != collection {
            store.drop_collection(&name).map_err(|e| e.to_string())?;
        }
    }
    drop(store);
    remove_internal(path);
    Ok((
        documents,
        vec![json!({"name": collection, "documents": documents})],
    ))
}

fn remove_internal(path: &Path) {
    for name in [
        "lock.mdb",
        ".compact.lock",
        "data.mdb.before-compact",
        "data.mdb.compacting",
        ".timeseries-compact-requested",
    ] {
        let _ = std::fs::remove_file(path.join(name));
    }
    let _ = std::fs::remove_dir_all(path.join(".node"));
}

fn copy_env(source: &Path, data: &Path, copier: Option<EnvCopier<'_>>) -> Result<(), String> {
    if !source.join("data.mdb").is_file() {
        return Err(format!("missing data.mdb in {}", source.display()));
    }
    if let Some(parent) = data.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    if let Some(copier) = copier {
        return copier(source, data);
    }
    let env = unsafe {
        EnvOpenOptions::new()
            .flags(EnvFlags::READ_ONLY)
            .max_dbs(MAX_DBS)
            .open(source)
            .map_err(|e| format!("open {} read-only: {e}", source.display()))?
    };
    let file = env
        .copy_to_file(data, CompactionOption::Enabled)
        .map_err(|e| format!("copy {}: {e}", source.display()))?;
    file.sync_all().map_err(|e| e.to_string())?;
    env.prepare_for_closing().wait();
    Ok(())
}

fn copy_sidecars(source: &Path, target: &Path, with_search: bool) -> Result<Vec<Value>, String> {
    let mut out = Vec::new();
    let seg = source.join("seg");
    if seg.is_dir() {
        copy_tree(&seg, &target.join("seg"), &mut out, target)?;
    }
    for entry in std::fs::read_dir(source).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if entry.file_type().is_ok_and(|ty| ty.is_file())
            && name.starts_with("colproj-")
            && name.ends_with(".bin")
        {
            let dest = target.join(&name);
            std::fs::copy(entry.path(), &dest).map_err(|e| e.to_string())?;
            out.push(json!({
                "path": name,
                "size": file_len(&dest)?,
                "sha256": sha256_file(&dest).map_err(|e| e.to_string())?,
            }));
        }
    }
    if with_search {
        for name in ["search", "vector-ann"] {
            let from = source.join(name);
            if from.is_dir() {
                copy_tree(&from, &target.join(name), &mut out, target)?;
            }
        }
    }
    out.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
    Ok(out)
}

fn copy_tree(
    source: &Path,
    target: &Path,
    manifest: &mut Vec<Value>,
    backup_root: &Path,
) -> Result<(), String> {
    std::fs::create_dir_all(target).map_err(|e| e.to_string())?;
    for entry in std::fs::read_dir(source).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == ".node"
            || name == "lock.mdb"
            || name == ".compact.lock"
            || name == "data.mdb.compacting"
            || name.starts_with("data.mdb.before-")
            || name.starts_with(".timeseries-compact-requested")
        {
            continue;
        }
        let from = entry.path();
        let to = target.join(&name);
        let ty = entry.file_type().map_err(|e| e.to_string())?;
        if ty.is_dir() {
            copy_tree(&from, &to, manifest, backup_root)?;
        } else if ty.is_file() {
            std::fs::copy(&from, &to).map_err(|e| e.to_string())?;
            let relative = to
                .strip_prefix(backup_root)
                .unwrap_or(&to)
                .to_string_lossy()
                .into_owned();
            manifest.push(json!({
                "path": relative,
                "size": file_len(&to)?,
                "sha256": sha256_file(&to).map_err(|e| e.to_string())?,
            }));
        }
    }
    Ok(())
}

fn count_single(path: &Path) -> Result<(u64, Vec<Value>), String> {
    let store = Store::open_read_only(path).map_err(|e| e.to_string())?;
    let mut collections = Vec::new();
    let mut total = 0u64;
    // A database that owns nested sharded collections registers them in its
    // META registry, but they are not LMDB databases of this environment. They
    // are counted (and copied) by their own `sharded` entry; asking for them
    // here would take `Store::collection`'s create path on a read-only
    // environment and fail with `lmdb: Permission denied`. The staged copy has
    // no catalog yet at this point, so the registry entry alone is the signal;
    // `verify_data_dir` still fails closed when the catalog is missing.
    let sharded = store.sharded_names().map_err(|e| e.to_string())?;
    for name in store.collections().map_err(|e| e.to_string())? {
        if sharded.iter().any(|sharded| sharded == &name) {
            continue;
        }
        let collection = store.collection(&name).map_err(|e| e.to_string())?;
        let documents = document_count(&collection)?;
        total = total.saturating_add(documents);
        collections.push(json!({"name": name, "documents": documents}));
    }
    Ok((total, collections))
}

fn count_shard(path: &Path, collection: &str) -> Result<u64, String> {
    let store = Store::open_read_only(path).map_err(|e| e.to_string())?;
    let collection = store.collection(collection).map_err(|e| e.to_string())?;
    document_count(&collection)
}

/// Backup metadata must never need a tenant key. Vault collections are counted
/// physically (envelopes, not plaintext) instead of decrypting every document.
fn document_count(collection: &crate::Collection<'_>) -> Result<u64, String> {
    if collection.profile().is_field_vault() {
        collection.physical_count().map_err(|e| e.to_string())
    } else {
        Ok(collection.count(&json!({})).map_err(|e| e.to_string())? as u64)
    }
}

fn write_json(path: &Path, value: &Value) -> Result<(), String> {
    let tmp = path.with_extension("json.tmp");
    let raw = serde_json::to_vec_pretty(value).map_err(|e| e.to_string())?;
    std::fs::write(&tmp, raw).map_err(|e| e.to_string())?;
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())?;
    Ok(())
}

fn file_len(path: &Path) -> Result<u64, String> {
    std::fs::metadata(path)
        .map(|meta| meta.len())
        .map_err(|e| e.to_string())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}
