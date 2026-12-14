//! All-or-nothing restore of a whole-root backup produced by `backup_tree`.
//!
//! The manifest is validated completely before the target is touched. Files
//! are staged under the target and swapped in only after every selected entry
//! has been copied successfully.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use nonodb_core::verify::sha256_file;
use serde_json::Value;
use sha2::{Digest, Sha256};

const MANIFEST: &str = "manifest.json";

pub fn is_root_image(image: &Path) -> bool {
    let raw = match std::fs::read(image.join(MANIFEST)) {
        Ok(raw) => raw,
        Err(_) => return false,
    };
    let manifest: Value = match serde_json::from_slice(&raw) {
        Ok(manifest) => manifest,
        Err(_) => return false,
    };
    manifest.get("kind").and_then(Value::as_str) == Some("nonodb-root-backup")
}

type ArchiveHashes = BTreeMap<PathBuf, (u64, String)>;

struct Artifact {
    entry: String,
    shard: Option<String>,
    relative: PathBuf,
    source: PathBuf,
    size: Option<u64>,
    sha256: String,
}

struct SelectedEntry {
    name: String,
    kind: String,
    artifacts: Vec<Artifact>,
    documents: u64,
    catalog_version: Option<u64>,
    shard_bindings: Vec<(u64, String)>,
    nested_sharded: Vec<NestedCatalog>,
}

/// One sharded collection owned by a database entry. Its catalog and shards
/// are stored below the database entry's relative path.
struct NestedCatalog {
    name: String,
    prefix: PathBuf,
    version: u64,
    catalog_sha256: String,
    catalog_lock_sha256: String,
    shards: Vec<Value>,
}

pub fn run(
    image: &Path,
    root: &Path,
    force: bool,
    only: &[String],
    db: Option<&str>,
    collection: Option<&str>,
) -> Result<(), String> {
    let manifest_path = image.join(MANIFEST);
    let raw = std::fs::read(&manifest_path).map_err(|e| {
        format!(
            "manifest_invalid path={} error={e}",
            manifest_path.display()
        )
    })?;
    let manifest: Value = serde_json::from_slice(&raw).map_err(|e| {
        format!(
            "manifest_invalid path={} error={e}",
            manifest_path.display()
        )
    })?;

    if manifest.get("kind").and_then(Value::as_str) != Some("nonodb-root-backup") {
        return Err(format!(
            "manifest_invalid path={} error=not a whole-root backup",
            manifest_path.display()
        ));
    }
    if manifest.get("version").and_then(Value::as_u64) != Some(1) {
        return Err(format!(
            "manifest_invalid path={} error=unsupported version",
            manifest_path.display()
        ));
    }
    if manifest
        .get("failed_entries")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        != 0
    {
        return Err(format!(
            "manifest_invalid path={} error=backup contains failed entries",
            manifest_path.display()
        ));
    }

    let entries = manifest
        .get("entries")
        .and_then(Value::as_array)
        .ok_or_else(|| "manifest_invalid error=entries is not an array".to_string())?;

    let mut selected = select_entries(entries, only, db, collection)?;
    if selected.is_empty() {
        return Err("manifest_invalid error=no entries matched the filters".into());
    }

    for entry in &mut selected {
        validate_sources(image, entry)?;
        validate_catalog_binding(image, entry)?;
    }

    cleanup_stale_staging(root)?;
    let target_state = compare_target(root, &selected)?;
    if target_state.changed_files > 0 {
        for entry in &target_state.changed_entries {
            if root.join(entry).exists() && !force {
                return Err(format!(
                    "target_exists entry={entry} changed_files={} use --force",
                    target_state.changed_files
                ));
            }
        }
    }

    let restore_entries: Vec<&SelectedEntry> = selected
        .iter()
        .filter(|entry| target_state.changed_entries.contains(&entry.name))
        .collect();

    if restore_entries.is_empty() {
        eprintln!(
            "restore: {} entries, {} documents, 0 changed files, 0 bytes -> {}",
            selected.len(),
            selected.iter().map(|entry| entry.documents).sum::<u64>(),
            root.display()
        );
        return Ok(());
    }

    let staging = staging_dir(root)?;
    if let Err(error) = stage_entries(image, &staging, &restore_entries) {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(error);
    }
    if let Err(error) = filter_staged_collections(&staging, &restore_entries, collection) {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(error);
    }
    if let Err(error) = swap_entries(root, &staging, &restore_entries) {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(error);
    }
    let _ = std::fs::remove_dir_all(&staging);

    eprintln!(
        "restore: {} entries, {} documents, {} changed files, {} bytes -> {}",
        selected.len(),
        selected.iter().map(|entry| entry.documents).sum::<u64>(),
        target_state.changed_files,
        target_state.changed_bytes,
        root.display()
    );
    Ok(())
}

pub fn run_archive(
    image: &Path,
    root: &Path,
    force: bool,
    only: &[String],
    db: Option<&str>,
    collection: Option<&str>,
) -> Result<(), String> {
    let (manifest, seen) = validate_archive(image)?;
    let entries = manifest
        .get("entries")
        .and_then(Value::as_array)
        .ok_or_else(|| "manifest_invalid error=entries is not an array".to_string())?;
    let selected = select_entries(entries, only, db, collection)?;
    if selected.is_empty() {
        return Err("manifest_invalid error=no entries matched the filters".into());
    }
    cleanup_stale_staging(root)?;
    let target_state = compare_target(root, &selected)?;
    if target_state.changed_files > 0 {
        for entry in &target_state.changed_entries {
            if root.join(entry).exists() && !force {
                return Err(format!(
                    "target_exists entry={entry} changed_files={} use --force",
                    target_state.changed_files
                ));
            }
        }
    }
    let restore_entries: Vec<&SelectedEntry> = selected
        .iter()
        .filter(|entry| target_state.changed_entries.contains(&entry.name))
        .collect();
    if restore_entries.is_empty() {
        eprintln!(
            "restore: {} entries, {} documents, 0 changed files, 0 bytes -> {}",
            selected.len(),
            selected.iter().map(|entry| entry.documents).sum::<u64>(),
            root.display()
        );
        return Ok(());
    }

    let staging = staging_dir(root)?;
    if let Err(error) = stage_archive(image, &staging, &target_state.changed_entries) {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(error);
    }
    if let Err(error) = filter_staged_collections(&staging, &restore_entries, collection) {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(error);
    }
    if let Err(error) = swap_entries(root, &staging, &restore_entries) {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(error);
    }
    let _ = std::fs::remove_dir_all(&staging);
    let _ = seen;
    eprintln!(
        "restore: {} entries, {} documents, {} changed files, {} bytes -> {}",
        selected.len(),
        selected.iter().map(|entry| entry.documents).sum::<u64>(),
        target_state.changed_files,
        target_state.changed_bytes,
        root.display()
    );
    Ok(())
}

fn validate_archive(image: &Path) -> Result<(Value, ArchiveHashes), String> {
    let (mut reader, _) = nonodb_core::archive::open(image)?;
    let mut manifest_raw: Option<Vec<u8>> = None;
    let mut seen = BTreeMap::new();
    reader.for_each(|path, size, input| {
        let relative = path
            .to_str()
            .ok_or_else(|| "archive path is not UTF-8".to_string())?;
        let relative = safe_relative(relative)?;
        if relative == Path::new("manifest.json") {
            if manifest_raw.is_some() {
                return Err("archive has duplicate manifest.json".into());
            }
            let mut raw = Vec::with_capacity(size as usize);
            input
                .read_to_end(&mut raw)
                .map_err(|e| format!("archive manifest read: {e}"))?;
            if raw.len() as u64 != size {
                return Err("archive manifest truncated".into());
            }
            manifest_raw = Some(raw);
            return Ok(());
        }
        if seen.contains_key(&relative) {
            return Err(format!("archive has duplicate file {}", relative.display()));
        }
        let digest = hash_reader(input, size)?;
        seen.insert(relative, (size, digest));
        Ok(())
    })?;
    let raw = manifest_raw.ok_or_else(|| "archive has no manifest.json".to_string())?;
    let manifest: Value = serde_json::from_slice(&raw)
        .map_err(|e| format!("manifest_invalid path=archive error={e}"))?;
    if manifest.get("kind").and_then(Value::as_str) != Some("nonodb-root-backup") {
        return Err("manifest_invalid path=archive error=not a whole-root backup".into());
    }
    if manifest.get("version").and_then(Value::as_u64) != Some(1) {
        return Err("manifest_invalid path=archive error=unsupported version".into());
    }
    if manifest
        .get("failed_entries")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        != 0
    {
        return Err("manifest_invalid path=archive error=backup contains failed entries".into());
    }
    let entries = manifest
        .get("entries")
        .and_then(Value::as_array)
        .ok_or_else(|| "manifest_invalid error=entries is not an array".to_string())?;
    let all = select_entries(entries, &[], None, None)?;
    let mut expected = BTreeMap::new();
    for entry in &all {
        for artifact in &entry.artifacts {
            expected.insert(
                PathBuf::from(&entry.name).join(&artifact.relative),
                artifact,
            );
        }
    }
    for (path, artifact) in &expected {
        let Some((size, digest)) = seen.get(path) else {
            return Err(format!(
                "missing_artifact {} path={}",
                label(artifact),
                artifact.relative.display()
            ));
        };
        if let Some(expected_size) = artifact.size {
            if *size != expected_size {
                return Err(format!(
                    "size_mismatch {} path={} expected={expected_size} actual={size}",
                    label(artifact),
                    artifact.relative.display()
                ));
            }
        }
        if digest != &artifact.sha256 {
            return Err(format!(
                "hash_mismatch {} path={} expected={} actual={digest}",
                label(artifact),
                artifact.relative.display(),
                artifact.sha256
            ));
        }
    }
    for path in seen.keys() {
        if !expected.contains_key(path) {
            return Err(format!(
                "unexpected_artifact path={} in archive",
                path.display()
            ));
        }
    }
    validate_archive_catalogs(image, &all)?;
    Ok((manifest, seen))
}

fn validate_archive_catalogs(image: &Path, entries: &[SelectedEntry]) -> Result<(), String> {
    let sharded: Vec<&SelectedEntry> = entries
        .iter()
        .filter(|entry| entry.kind == "sharded")
        .collect();
    if sharded.is_empty() {
        return Ok(());
    }
    let (mut reader, _) = nonodb_core::archive::open(image)?;
    let mut catalogs: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    reader.for_each(|path, size, input| {
        let relative = path
            .to_str()
            .ok_or_else(|| "archive path is not UTF-8".to_string())?;
        let relative = safe_relative(relative)?;
        let Some(entry_name) = relative
            .components()
            .next()
            .and_then(|component| match component {
                std::path::Component::Normal(name) => name.to_str(),
                _ => None,
            })
        else {
            return Ok(());
        };
        if !sharded.iter().any(|entry| entry.name == entry_name)
            || relative != Path::new(entry_name).join("catalog.json")
        {
            return Ok(());
        }
        let mut raw = Vec::with_capacity(size as usize);
        input
            .read_to_end(&mut raw)
            .map_err(|e| format!("archive catalog read: {e}"))?;
        if raw.len() as u64 != size {
            return Err("archive catalog record truncated".into());
        }
        catalogs.insert(entry_name.to_string(), raw);
        Ok(())
    })?;
    for entry in sharded {
        let raw = catalogs
            .get(&entry.name)
            .ok_or_else(|| format!("missing_artifact entry={} path=catalog.json", entry.name))?;
        validate_catalog_bytes(&entry.name, raw, entry)?;
    }
    Ok(())
}

fn hash_reader(input: &mut dyn std::io::Read, expected: u64) -> Result<String, String> {
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    let mut total = 0u64;
    loop {
        let read = input.read(&mut buffer).map_err(|e| e.to_string())?;
        if read == 0 {
            break;
        }
        total += read as u64;
        if total > expected {
            return Err("archive record exceeds declared size".into());
        }
        hasher.update(&buffer[..read]);
    }
    if total != expected {
        return Err(format!(
            "archive record truncated: expected {expected} got {total}"
        ));
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn stage_archive(image: &Path, staging: &Path, changed: &BTreeSet<String>) -> Result<(), String> {
    let (mut reader, _) = nonodb_core::archive::open(image)?;
    reader.for_each(|path, size, input| {
        let relative = path
            .to_str()
            .ok_or_else(|| "archive path is not UTF-8".to_string())?;
        let relative = safe_relative(relative)?;
        if relative == Path::new("manifest.json") {
            return Ok(());
        }
        let entry = relative
            .components()
            .next()
            .and_then(|component| match component {
                std::path::Component::Normal(name) => name.to_str(),
                _ => None,
            })
            .ok_or_else(|| "archive entry path is invalid".to_string())?;
        if !changed.contains(entry) {
            return Ok(());
        }
        let to = staging.join(&relative);
        if let Some(parent) = to.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("target_write_error path={} error={e}", parent.display()))?;
        }
        let mut output = std::fs::File::create(&to)
            .map_err(|e| format!("target_write_error path={} error={e}", to.display()))?;
        let copied = std::io::copy(input, &mut output)
            .map_err(|e| format!("copy_error path={} error={e}", relative.display()))?;
        if copied != size {
            return Err(format!("archive record truncated: {}", relative.display()));
        }
        Ok(())
    })
}

fn select_entries(
    entries: &[Value],
    only: &[String],
    db: Option<&str>,
    collection: Option<&str>,
) -> Result<Vec<SelectedEntry>, String> {
    let wanted: BTreeSet<&str> = only.iter().map(String::as_str).collect();
    let mut found = BTreeSet::new();
    let mut selected = Vec::new();
    let mut names = BTreeSet::new();

    for entry in entries {
        let name = entry
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| "manifest_invalid error=entry has no name".to_string())?;
        safe_component(name)
            .map_err(|error| format!("manifest_invalid entry={name} error={error}"))?;
        if !names.insert(name.to_string()) {
            return Err(format!(
                "manifest_invalid entry={name} error=duplicate entry"
            ));
        }
        let relative = entry
            .get("relative_path")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("manifest_invalid entry={name} error=no relative_path"))?;
        if relative != name {
            return Err(format!(
                "manifest_invalid entry={name} error=relative_path {relative:?} does not match name"
            ));
        }
        if !wanted.is_empty() && !wanted.contains(name) {
            continue;
        }
        found.insert(name.to_string());
        let kind = entry
            .get("kind")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("manifest_invalid entry={name} error=no kind"))?;
        if db.is_some_and(|db| db != name) {
            continue;
        }
        if let Some(collection) = collection {
            if kind == "sharded" {
                let catalog_collection = entry
                    .get("collection")
                    .and_then(Value::as_str)
                    .unwrap_or(name);
                if catalog_collection != collection && name != collection {
                    continue;
                }
            }
        }
        let documents = entry
            .get("documents")
            .and_then(Value::as_u64)
            .ok_or_else(|| format!("manifest_invalid entry={name} error=no documents"))?;
        let (artifacts, nested_sharded) = match kind {
            "single" => (single_artifacts(name, entry)?, Vec::new()),
            "sharded" => (sharded_artifacts(name, entry)?, Vec::new()),
            "database" => {
                let nested = parse_nested_sharded(name, entry)?;
                let artifacts = database_artifacts(name, entry, &nested)?;
                (artifacts, nested)
            }
            other => {
                return Err(format!(
                    "manifest_invalid entry={name} error=unknown kind {other:?}"
                ));
            }
        };
        let catalog_version = if kind == "sharded" {
            let version = entry
                .get("catalog_version")
                .and_then(Value::as_u64)
                .or_else(|| entry.pointer("/catalog/version").and_then(Value::as_u64))
                .ok_or_else(|| format!("manifest_invalid entry={name} error=no catalog_version"))?;
            Some(version)
        } else {
            None
        };
        let shard_bindings = if kind == "sharded" {
            let mut bindings = Vec::new();
            for shard in entry
                .get("shards")
                .and_then(Value::as_array)
                .ok_or_else(|| format!("manifest_invalid entry={name} error=no shards"))?
            {
                let id = shard.get("id").and_then(Value::as_u64).ok_or_else(|| {
                    format!("manifest_invalid entry={name} error=shard has no id")
                })?;
                let path = shard.get("path").and_then(Value::as_str).ok_or_else(|| {
                    format!("manifest_invalid entry={name} error=shard has no path")
                })?;
                let relative = safe_relative(path).map_err(|error| {
                    format!("manifest_invalid entry={name} shard={path} error={error}")
                })?;
                if let Some(shard_version) = shard.get("catalog_version").and_then(Value::as_u64) {
                    if Some(shard_version) != catalog_version {
                        return Err(format!(
                            "catalog_mismatch entry={name} shard={path} field=catalog_version expected={} actual={shard_version}",
                            catalog_version.unwrap_or(0)
                        ));
                    }
                }
                bindings.push((id, relative.to_string_lossy().into_owned()));
            }
            bindings
        } else {
            Vec::new()
        };
        selected.push(SelectedEntry {
            name: name.to_string(),
            kind: kind.to_string(),
            artifacts,
            documents,
            catalog_version,
            shard_bindings,
            nested_sharded,
        });
    }

    for name in &wanted {
        if !found.contains(*name) {
            return Err(format!("manifest_invalid error=unknown entry {name:?}"));
        }
    }
    Ok(selected)
}

fn single_artifacts(name: &str, entry: &Value) -> Result<Vec<Artifact>, String> {
    let mut artifacts = vec![Artifact {
        entry: name.to_string(),
        shard: None,
        relative: PathBuf::from("data.mdb"),
        source: PathBuf::from(name).join("data.mdb"),
        size: entry.get("data_size").and_then(Value::as_u64),
        sha256: entry
            .get("sha256")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("manifest_invalid entry={name} error=no data sha256"))?
            .to_string(),
    }];
    push_sidecars(name, None, entry, &mut artifacts)?;
    Ok(artifacts)
}

fn parse_nested_sharded(name: &str, entry: &Value) -> Result<Vec<NestedCatalog>, String> {
    let list = entry
        .get("sharded")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("manifest_invalid entry={name} error=no sharded collections"))?;
    let mut out = Vec::with_capacity(list.len());
    for nested in list {
        let collection = nested
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("manifest_invalid entry={name} error=sharded has no name"))?;
        let prefix_raw = nested
            .get("relative_path")
            .and_then(Value::as_str)
            .unwrap_or(collection);
        let prefix = safe_relative(prefix_raw).map_err(|error| {
            format!("manifest_invalid entry={name} collection={collection} error={error}")
        })?;
        let catalog = nested.get("catalog").ok_or_else(|| {
            format!("manifest_invalid entry={name} collection={collection} error=no catalog")
        })?;
        let catalog_sha256 = catalog
            .get("sha256")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                format!(
                    "manifest_invalid entry={name} collection={collection} error=no catalog sha256"
                )
            })?
            .to_string();
        let catalog_lock_sha256 = nested
            .get("catalog_lock")
            .and_then(|lock| lock.get("sha256"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                format!("manifest_invalid entry={name} collection={collection} error=no catalog lock sha256")
            })?
            .to_string();
        let version = nested
            .get("catalog_version")
            .and_then(Value::as_u64)
            .or_else(|| catalog.get("version").and_then(Value::as_u64))
            .ok_or_else(|| {
                format!(
                    "manifest_invalid entry={name} collection={collection} error=no catalog_version"
                )
            })?;
        let shards = nested
            .get("shards")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| {
                format!("manifest_invalid entry={name} collection={collection} error=no shards")
            })?;
        if shards.is_empty() {
            return Err(format!(
                "manifest_invalid entry={name} collection={collection} error=no shards"
            ));
        }
        out.push(NestedCatalog {
            name: collection.to_string(),
            prefix,
            version,
            catalog_sha256,
            catalog_lock_sha256,
            shards,
        });
    }
    Ok(out)
}

fn database_artifacts(
    name: &str,
    entry: &Value,
    nested: &[NestedCatalog],
) -> Result<Vec<Artifact>, String> {
    let mut artifacts = vec![Artifact {
        entry: name.to_string(),
        shard: None,
        relative: PathBuf::from("data.mdb"),
        source: PathBuf::from(name).join("data.mdb"),
        size: entry.get("data_size").and_then(Value::as_u64),
        sha256: entry
            .get("sha256")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("manifest_invalid entry={name} error=no data sha256"))?
            .to_string(),
    }];
    push_sidecars(name, None, entry, &mut artifacts)?;

    for sharded in nested {
        let label = format!("entry={name} collection={}", sharded.name);
        artifacts.push(Artifact {
            entry: name.to_string(),
            shard: None,
            relative: sharded.prefix.join("catalog.json"),
            source: PathBuf::from(name)
                .join(&sharded.prefix)
                .join("catalog.json"),
            size: None,
            sha256: sharded.catalog_sha256.clone(),
        });
        artifacts.push(Artifact {
            entry: name.to_string(),
            shard: None,
            relative: sharded.prefix.join("CATALOG.lock"),
            source: PathBuf::from(name)
                .join(&sharded.prefix)
                .join("CATALOG.lock"),
            size: None,
            sha256: sharded.catalog_lock_sha256.clone(),
        });
        for shard in &sharded.shards {
            let shard_raw = shard
                .get("path")
                .and_then(Value::as_str)
                .ok_or_else(|| format!("manifest_invalid {label} error=shard has no path"))?;
            let shard_path = safe_relative(shard_raw).map_err(|error| {
                format!("manifest_invalid {label} shard={shard_raw} error={error}")
            })?;
            if !shard_path.starts_with(&sharded.prefix) {
                return Err(format!(
                    "manifest_invalid {label} shard={shard_raw} error=path outside collection"
                ));
            }
            let relative = shard_path.join("data.mdb");
            artifacts.push(Artifact {
                entry: name.to_string(),
                shard: Some(shard_raw.to_string()),
                relative: relative.clone(),
                source: PathBuf::from(name).join(&relative),
                size: shard.get("data_size").and_then(Value::as_u64),
                sha256: shard
                    .get("sha256")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        format!("manifest_invalid {label} shard={shard_raw} error=no data sha256")
                    })?
                    .to_string(),
            });
            for sidecar in shard
                .get("sidecars")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let sidecar_raw = sidecar.get("path").and_then(Value::as_str).ok_or_else(|| {
                    format!("manifest_invalid {label} shard={shard_raw} error=sidecar has no path")
                })?;
                let sidecar_relative = safe_relative(sidecar_raw).map_err(|error| {
                    format!("manifest_invalid {label} shard={shard_raw} error={error}")
                })?;
                let relative = shard_path.join(&sidecar_relative);
                artifacts.push(Artifact {
                    entry: name.to_string(),
                    shard: Some(shard_raw.to_string()),
                    relative: relative.clone(),
                    source: PathBuf::from(name).join(&relative),
                    size: sidecar.get("size").and_then(Value::as_u64),
                    sha256: sidecar
                        .get("sha256")
                        .and_then(Value::as_str)
                        .ok_or_else(|| {
                            format!("manifest_invalid {label} shard={shard_raw} error=sidecar has no sha256")
                        })?
                        .to_string(),
                });
            }
        }
    }
    Ok(artifacts)
}

fn sharded_artifacts(name: &str, entry: &Value) -> Result<Vec<Artifact>, String> {
    let catalog = entry
        .get("catalog")
        .ok_or_else(|| format!("manifest_invalid entry={name} error=no catalog"))?;
    let lock = entry
        .get("catalog_lock")
        .ok_or_else(|| format!("manifest_invalid entry={name} error=no catalog_lock"))?;
    let mut artifacts = vec![
        Artifact {
            entry: name.to_string(),
            shard: None,
            relative: PathBuf::from("catalog.json"),
            source: PathBuf::from(name).join("catalog.json"),
            size: None,
            sha256: catalog
                .get("sha256")
                .and_then(Value::as_str)
                .ok_or_else(|| format!("manifest_invalid entry={name} error=no catalog sha256"))?
                .to_string(),
        },
        Artifact {
            entry: name.to_string(),
            shard: None,
            relative: PathBuf::from("CATALOG.lock"),
            source: PathBuf::from(name).join("CATALOG.lock"),
            size: None,
            sha256: lock
                .get("sha256")
                .and_then(Value::as_str)
                .ok_or_else(|| format!("manifest_invalid entry={name} error=no lock sha256"))?
                .to_string(),
        },
    ];

    let shards = entry
        .get("shards")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("manifest_invalid entry={name} error=no shards"))?;
    if shards.is_empty() {
        return Err(format!("manifest_invalid entry={name} error=no shards"));
    }
    let mut paths = BTreeSet::new();
    for shard in shards {
        let path = shard
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("manifest_invalid entry={name} error=shard has no path"))?;
        let relative = safe_relative(path)
            .map_err(|error| format!("manifest_invalid entry={name} shard={path} error={error}"))?;
        if !paths.insert(relative.clone()) {
            return Err(format!(
                "manifest_invalid entry={name} shard={path} error=duplicate shard path"
            ));
        }
        let shard_name = path.to_string();
        artifacts.push(Artifact {
            entry: name.to_string(),
            shard: Some(shard_name.clone()),
            relative: relative.join("data.mdb"),
            source: PathBuf::from(name).join(&relative).join("data.mdb"),
            size: shard.get("data_size").and_then(Value::as_u64),
            sha256: shard
                .get("sha256")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    format!("manifest_invalid entry={name} shard={path} error=no data sha256")
                })?
                .to_string(),
        });
        push_sidecars(name, Some(&shard_name), shard, &mut artifacts)?;
    }
    Ok(artifacts)
}

fn push_sidecars(
    name: &str,
    shard: Option<&str>,
    value: &Value,
    artifacts: &mut Vec<Artifact>,
) -> Result<(), String> {
    let Some(sidecars) = value.get("sidecars").and_then(Value::as_array) else {
        return Ok(());
    };
    for sidecar in sidecars {
        let path = sidecar
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("manifest_invalid entry={name} error=sidecar has no path"))?;
        let relative = safe_relative(path).map_err(|error| {
            format!(
                "manifest_invalid entry={name}{} error={error}",
                shard
                    .map(|shard| format!(" shard={shard}"))
                    .unwrap_or_default()
            )
        })?;
        let (source, relative) = match shard {
            Some(shard) => {
                let shard = safe_relative(shard).map_err(|error| {
                    format!("manifest_invalid entry={name} shard={shard} error={error}")
                })?;
                (
                    PathBuf::from(name).join(&shard).join(&relative),
                    shard.join(&relative),
                )
            }
            None => (PathBuf::from(name).join(&relative), relative),
        };
        artifacts.push(Artifact {
            entry: name.to_string(),
            shard: shard.map(str::to_string),
            relative,
            source,
            size: sidecar.get("size").and_then(Value::as_u64),
            sha256: sidecar
                .get("sha256")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    format!(
                        "manifest_invalid entry={name}{} error=sidecar has no sha256",
                        shard
                            .map(|shard| format!(" shard={shard}"))
                            .unwrap_or_default()
                    )
                })?
                .to_string(),
        });
    }
    Ok(())
}

fn validate_sources(image: &Path, entry: &SelectedEntry) -> Result<(), String> {
    for artifact in &entry.artifacts {
        let path = image.join(&artifact.source);
        let label = label(artifact);
        let metadata = std::fs::metadata(&path).map_err(|_| {
            format!(
                "missing_artifact {label} path={}",
                artifact.relative.display()
            )
        })?;
        if !metadata.is_file() {
            return Err(format!(
                "missing_artifact {label} path={} error=not a file",
                artifact.relative.display()
            ));
        }
        if let Some(size) = artifact.size {
            if metadata.len() != size {
                return Err(format!(
                    "size_mismatch {label} path={} expected={size} actual={}",
                    artifact.relative.display(),
                    metadata.len()
                ));
            }
        }
        let actual = sha256_file(&path).map_err(|e| {
            format!(
                "hash_error {label} path={} error={e}",
                artifact.relative.display()
            )
        })?;
        if actual != artifact.sha256 {
            return Err(format!(
                "hash_mismatch {label} path={} expected={} actual={actual}",
                artifact.relative.display(),
                artifact.sha256
            ));
        }
    }
    Ok(())
}

fn validate_catalog_binding(image: &Path, entry: &SelectedEntry) -> Result<(), String> {
    if entry.kind == "sharded" {
        let path = image.join(&entry.name).join("catalog.json");
        let raw = std::fs::read(&path).map_err(|error| {
            format!(
                "missing_artifact entry={} path=catalog.json error={error}",
                entry.name
            )
        })?;
        validate_catalog_bytes(&entry.name, &raw, entry)?;
    }
    for nested in &entry.nested_sharded {
        validate_nested_catalog(image, entry, nested)?;
    }
    Ok(())
}

fn validate_nested_catalog(
    image: &Path,
    entry: &SelectedEntry,
    nested: &NestedCatalog,
) -> Result<(), String> {
    let label = format!("entry={} collection={}", entry.name, nested.name);
    let relative = nested.prefix.join("catalog.json");
    let path = image.join(&entry.name).join(&relative);
    let raw = std::fs::read(&path).map_err(|error| {
        format!(
            "missing_artifact {label} path={} error={error}",
            relative.display()
        )
    })?;
    let catalog: nonodb_core::shard::ShardCatalog =
        serde_json::from_slice(&raw).map_err(|error| {
            format!(
                "catalog_mismatch {label} path={} field=json error={error}",
                relative.display()
            )
        })?;
    if catalog.version != nested.version {
        return Err(format!(
            "catalog_mismatch {label} path={} field=version expected={} actual={}",
            relative.display(),
            nested.version,
            catalog.version
        ));
    }
    if catalog.name != nested.name {
        return Err(format!(
            "catalog_mismatch {label} path={} field=name expected={} actual={}",
            relative.display(),
            nested.name,
            catalog.name
        ));
    }
    if catalog.shards.len() != nested.shards.len() {
        return Err(format!(
            "shard_set_mismatch {label} field=shards expected={} actual={}",
            nested.shards.len(),
            catalog.shards.len()
        ));
    }
    let prefix = format!("{}/", nested.prefix.to_string_lossy());
    let mut expected = BTreeMap::new();
    for shard in &nested.shards {
        let id = shard
            .get("id")
            .and_then(Value::as_u64)
            .ok_or_else(|| format!("manifest_invalid {label} error=shard has no id"))?;
        let path = shard
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("manifest_invalid {label} error=shard has no path"))?;
        let Some(relative) = path.strip_prefix(&prefix) else {
            return Err(format!(
                "shard_set_mismatch {label} shard={id} field=path expected_prefix={prefix:?} actual={path:?}"
            ));
        };
        if expected.insert(id, relative.to_string()).is_some() {
            return Err(format!(
                "shard_set_mismatch {label} field=id duplicate={id}"
            ));
        }
    }
    let mut actual = BTreeMap::new();
    for shard in &catalog.shards {
        let Some(relative) = shard.path.strip_prefix(&prefix) else {
            return Err(format!(
                "shard_set_mismatch {label} shard={} field=path expected_prefix={prefix:?} actual={:?}",
                shard.id, shard.path
            ));
        };
        if actual
            .insert(shard.id as u64, relative.to_string())
            .is_some()
        {
            return Err(format!(
                "shard_set_mismatch {label} field=id duplicate={}",
                shard.id
            ));
        }
    }
    for (id, path) in &expected {
        match actual.get(id) {
            Some(actual_path) if actual_path == path => {}
            Some(actual_path) => {
                return Err(format!(
                    "shard_set_mismatch {label} shard={id} field=path expected={path:?} actual={actual_path:?}"
                ));
            }
            None => {
                return Err(format!(
                    "shard_set_mismatch {label} shard={id} field=catalog missing_in_catalog"
                ));
            }
        }
    }
    Ok(())
}

fn validate_catalog_bytes(name: &str, raw: &[u8], entry: &SelectedEntry) -> Result<(), String> {
    let expected_version = entry.catalog_version.unwrap_or(0);
    let catalog: nonodb_core::shard::ShardCatalog =
        serde_json::from_slice(raw).map_err(|error| {
            format!("catalog_mismatch entry={name} path=catalog.json field=json error={error}")
        })?;
    if catalog.version != expected_version {
        return Err(format!(
            "catalog_mismatch entry={name} path=catalog.json field=version expected={expected_version} actual={}",
            catalog.version
        ));
    }
    if catalog.name != name {
        return Err(format!(
            "catalog_mismatch entry={name} path=catalog.json field=name expected={name} actual={}",
            catalog.name
        ));
    }
    if catalog.shards.len() != entry.shard_bindings.len() {
        return Err(format!(
            "shard_set_mismatch entry={name} field=shards expected={} actual={}",
            entry.shard_bindings.len(),
            catalog.shards.len()
        ));
    }
    let expected: BTreeMap<u64, &str> = entry
        .shard_bindings
        .iter()
        .map(|(id, path)| (*id, path.as_str()))
        .collect();
    let mut actual = BTreeMap::new();
    for shard in &catalog.shards {
        let expected_prefix = format!("{name}/");
        let Some(relative) = shard.path.strip_prefix(&expected_prefix) else {
            return Err(format!(
                "shard_set_mismatch entry={name} shard={} field=path expected_prefix={expected_prefix:?} actual={:?}",
                shard.id, shard.path
            ));
        };
        if actual
            .insert(shard.id as u64, relative.to_string())
            .is_some()
        {
            return Err(format!(
                "shard_set_mismatch entry={name} field=id duplicate={}",
                shard.id
            ));
        }
    }
    for (id, path) in &expected {
        match actual.get(id) {
            Some(actual_path) if actual_path == path => {}
            Some(actual_path) => {
                return Err(format!(
                    "shard_set_mismatch entry={name} shard={id} field=path expected={path:?} actual={actual_path:?}"
                ));
            }
            None => {
                return Err(format!(
                    "shard_set_mismatch entry={name} shard={id} field=catalog missing_in_catalog"
                ));
            }
        }
    }
    Ok(())
}

/// Removes staging directories left by a restore that was killed before it
/// could swap its entries in. If the crash happened between moving the old
/// entry aside and installing the staged one, the old directory is put back
/// first so the collection is never left half-restored.
fn cleanup_stale_staging(root: &Path) -> Result<(), String> {
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(_) => return Ok(()),
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(rest) = name.strip_prefix(".restore-staging-") else {
            continue;
        };
        if !entry.file_type().is_ok_and(|ty| ty.is_dir()) {
            continue;
        }
        let Some((pid, _stamp)) = rest.split_once('-') else {
            continue;
        };
        let Ok(pid) = pid.parse::<u32>() else {
            continue;
        };
        if pid == std::process::id() || staging_owner_alive(pid) {
            continue;
        }
        let staging = entry.path();
        if let Ok(children) = std::fs::read_dir(&staging) {
            for child in children.flatten() {
                let child_name = child.file_name().to_string_lossy().into_owned();
                let Some(entry_name) = child_name.strip_prefix("old-") else {
                    continue;
                };
                let target = root.join(entry_name);
                if target.exists() {
                    let _ = std::fs::remove_dir_all(child.path());
                } else if std::fs::rename(child.path(), &target).is_err() {
                    // Leave the old directory in place rather than deleting the
                    // only surviving copy of the entry.
                    continue;
                }
            }
        }
        std::fs::remove_dir_all(&staging).map_err(|error| {
            format!(
                "target_write_error path={} error={error}",
                staging.display()
            )
        })?;
    }
    Ok(())
}

fn staging_owner_alive(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        Path::new(&format!("/proc/{pid}")).exists()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        false
    }
}

struct TargetState {
    changed_files: u64,
    changed_bytes: u64,
    changed_entries: BTreeSet<String>,
}

fn compare_target(root: &Path, entries: &[SelectedEntry]) -> Result<TargetState, String> {
    let mut changed = BTreeMap::<String, (u64, u64)>::new();
    for entry in entries {
        let mut files = 0u64;
        let mut bytes = 0u64;
        for artifact in &entry.artifacts {
            let target = root.join(&entry.name).join(&artifact.relative);
            let metadata = match std::fs::metadata(&target) {
                Ok(metadata) if metadata.is_file() => metadata,
                _ => {
                    files += 1;
                    bytes = bytes.saturating_add(artifact.size.unwrap_or(0));
                    continue;
                }
            };
            let size_matches = artifact.size.is_none_or(|size| metadata.len() == size);
            if size_matches {
                let actual = sha256_file(&target).map_err(|e| {
                    format!(
                        "target_read_error entry={} path={} error={e}",
                        entry.name,
                        artifact.relative.display()
                    )
                })?;
                if actual == artifact.sha256 {
                    continue;
                }
            }
            files += 1;
            bytes = bytes.saturating_add(artifact.size.unwrap_or(metadata.len()));
        }
        if files > 0 {
            changed.insert(entry.name.clone(), (files, bytes));
        }
    }
    let changed_files = changed.values().map(|(files, _)| files).sum();
    let changed_bytes = changed.values().map(|(_, bytes)| bytes).sum();
    Ok(TargetState {
        changed_files,
        changed_bytes,
        changed_entries: changed.into_keys().collect(),
    })
}

fn staging_dir(root: &Path) -> Result<PathBuf, String> {
    std::fs::create_dir_all(root)
        .map_err(|e| format!("target_write_error path={} error={e}", root.display()))?;
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let path = root.join(format!(".restore-staging-{}-{stamp}", std::process::id()));
    std::fs::create_dir(&path)
        .map_err(|e| format!("target_write_error path={} error={e}", path.display()))?;
    Ok(path)
}

fn stage_entries(image: &Path, staging: &Path, entries: &[&SelectedEntry]) -> Result<(), String> {
    for entry in entries {
        let target = staging.join(&entry.name);
        std::fs::create_dir_all(&target)
            .map_err(|e| format!("target_write_error path={} error={e}", target.display()))?;
        for artifact in &entry.artifacts {
            let from = image.join(&artifact.source);
            let to = target.join(&artifact.relative);
            if let Some(parent) = to.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    format!("target_write_error path={} error={e}", parent.display())
                })?;
            }
            std::fs::copy(&from, &to).map_err(|e| {
                format!(
                    "copy_error {} path={} error={e}",
                    label(artifact),
                    artifact.relative.display()
                )
            })?;
        }
    }
    Ok(())
}

fn filter_staged_collections(
    staging: &Path,
    entries: &[&SelectedEntry],
    collection: Option<&str>,
) -> Result<(), String> {
    let Some(collection) = collection else {
        return Ok(());
    };
    for entry in entries {
        if entry.kind == "single" {
            cube_filter_single(&staging.join(&entry.name), collection)?;
        } else if entry.kind == "database" {
            let database = staging.join(&entry.name);
            let nested_match = entry
                .nested_sharded
                .iter()
                .any(|catalog| catalog.name == collection);
            if nested_match {
                // A filter that names a nested sharded collection keeps the
                // database's local collections whole and drops the other
                // nested catalogs, mirroring `backup --collection`.
                for catalog in &entry.nested_sharded {
                    if catalog.name != collection {
                        let _ = std::fs::remove_dir_all(database.join(&catalog.prefix));
                    }
                }
            } else {
                // A local collection filter removes every nested sharded
                // collection, because the filter did not name one of them.
                cube_filter_single(&database, collection)?;
                for catalog in &entry.nested_sharded {
                    let _ = std::fs::remove_dir_all(database.join(&catalog.prefix));
                }
            }
        }
    }
    Ok(())
}

fn cube_filter_single(path: &Path, collection: &str) -> Result<(), String> {
    nonodb_core::backup_tree::filter_single_collection(path, collection).map(|_| ())
}

fn swap_entries(root: &Path, staging: &Path, entries: &[&SelectedEntry]) -> Result<(), String> {
    let mut applied: Vec<(String, Option<PathBuf>)> = Vec::new();
    for entry in entries {
        let staged = staging.join(&entry.name);
        let target = root.join(&entry.name);
        let old = if target.exists() {
            let old = staging.join(format!("old-{}", entry.name));
            if let Err(error) = std::fs::rename(&target, &old) {
                rollback(root, &applied);
                return Err(format!(
                    "swap_error entry={} path={} error={error}",
                    entry.name,
                    target.display()
                ));
            }
            Some(old)
        } else {
            None
        };
        if let Err(error) = std::fs::rename(&staged, &target) {
            if let Some(old) = &old {
                let _ = std::fs::rename(old, &target);
            }
            rollback(root, &applied);
            return Err(format!(
                "swap_error entry={} path={} error={error}",
                entry.name,
                target.display()
            ));
        }
        applied.push((entry.name.clone(), old));
    }
    for (_, old) in applied {
        if let Some(old) = old {
            let _ = std::fs::remove_dir_all(old);
        }
    }
    Ok(())
}

fn rollback(root: &Path, applied: &[(String, Option<PathBuf>)]) {
    for (name, old) in applied.iter().rev() {
        let target = root.join(name);
        let _ = std::fs::remove_dir_all(&target);
        if let Some(old) = old {
            let _ = std::fs::rename(old, &target);
        }
    }
}

fn label(artifact: &Artifact) -> String {
    match &artifact.shard {
        Some(shard) => format!("entry={} shard={}", artifact.entry, shard),
        None => format!("entry={}", artifact.entry),
    }
}

fn safe_component(name: &str) -> Result<(), String> {
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\\') {
        return Err(format!("unsafe name {name:?}"));
    }
    Ok(())
}

fn safe_relative(raw: &str) -> Result<PathBuf, String> {
    let path = Path::new(raw);
    if raw.is_empty() {
        return Err("empty path".into());
    }
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => out.push(part),
            _ => return Err(format!("unsafe path {raw:?}")),
        }
    }
    if out.as_os_str().is_empty() {
        return Err(format!("unsafe path {raw:?}"));
    }
    Ok(out)
}
