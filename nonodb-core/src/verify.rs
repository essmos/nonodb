//! Backup manifests and read-only database verification.
//!
//! Verification streams every document, checks `_id` consistency, validates
//! secondary index entries, and checks full-text/fuzzy posting counts against
//! the documents. It is intended for backups and restore drills.

use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use heed::types::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::history::HISTORY_DB;
use crate::store::{Store, META_DB, SCHEMA_VERSION};
use crate::ttl::TTL_DB;

/// Backup manifest format version.
pub const MANIFEST_VERSION: u32 = 1;
/// Manifest file name inside a backup directory.
pub const MANIFEST_FILE: &str = "manifest.json";
/// Data file name inside a data/backup directory.
pub const DATA_FILE: &str = "data.mdb";

/// One secondary-index verification result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexVerification {
    pub name: String,
    pub fields: Vec<String>,
    pub unique: bool,
    pub include: Vec<String>,
    pub format: u8,
    pub entries: u64,
    /// Fields that contain arrays and therefore produce multiple index entries.
    #[serde(default)]
    pub multikey_fields: Vec<String>,
    /// Whether every document currently has at least one entry in this index.
    #[serde(default)]
    pub multikey_all_docs: bool,
    /// Legacy index formats cannot be reconstructed exactly; entries are
    /// counted but not cross-checked.
    pub checked: bool,
}

/// One collection verification result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CollectionVerification {
    pub documents: u64,
    pub bytes: u64,
    pub indexes: Vec<IndexVerification>,
    pub text_indexes: Vec<String>,
    pub fuzzy_indexes: Vec<String>,
    #[serde(default)]
    pub vector_indexes: Vec<String>,
}

/// Verification of one physical shard of a logical collection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardVerification {
    pub id: u64,
    pub path: String,
    pub documents: u64,
    pub bytes: u64,
    pub sha256: String,
}

/// Verification of a sharded collection stored below one database root.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardedVerification {
    pub name: String,
    pub collection: String,
    pub catalog_version: u64,
    pub catalog_sha256: String,
    pub catalog_lock_sha256: String,
    pub documents: u64,
    pub shards: Vec<ShardVerification>,
}

/// Full verification report for a data directory.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerificationReport {
    pub path: String,
    pub schema_version: u32,
    pub collections: BTreeMap<String, CollectionVerification>,
    pub documents: u64,
    pub bytes: u64,
    pub secondary_index_entries: u64,
    pub text_indexes: u64,
    pub fuzzy_indexes: u64,
    #[serde(default)]
    pub vector_indexes: u64,
    pub history_entries: u64,
    pub ttl_entries: u64,
    /// Logical sharded collections owned by this database root. Empty for a
    /// plain single-store database.
    #[serde(default)]
    pub sharded: BTreeMap<String, ShardedVerification>,
}

/// Metadata stored next to a compacting backup.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupManifest {
    pub version: u32,
    pub created_at_ms: u64,
    pub source: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub job_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excluded_collections: Vec<String>,
    pub data_file: String,
    pub data_size: u64,
    pub sha256: String,
    /// Plaintext checksum before optional age encryption.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plain_sha256: Option<String>,
    /// Plaintext size before optional age encryption.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plain_size: Option<u64>,
    /// Encryption metadata. Absent for unencrypted backups.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encryption: Option<BackupEncryption>,
    /// Compression metadata. Absent for uncompressed backups.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression: Option<BackupCompression>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupEncryption {
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupCompression {
    pub kind: String,
}

/// A verified backup and its database report.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupVerification {
    pub manifest: BackupManifest,
    pub report: VerificationReport,
}

impl BackupManifest {
    /// Builds a manifest for an already written backup directory.
    pub fn from_backup(backup_dir: impl AsRef<Path>, source: impl AsRef<Path>) -> Result<Self> {
        let backup_dir = backup_dir.as_ref();
        let path = backup_data_path(backup_dir)?;
        let meta = fs::metadata(&path)?;
        Ok(Self {
            version: MANIFEST_VERSION,
            created_at_ms: now_ms(),
            source: source.as_ref().display().to_string(),
            job_id: String::new(),
            excluded_collections: Vec::new(),
            data_file: DATA_FILE.to_string(),
            data_size: meta.len(),
            sha256: sha256_file(&path)?,
            plain_sha256: None,
            plain_size: None,
            encryption: None,
            compression: None,
        })
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Returns the `data.mdb` path inside a directory.
pub fn backup_data_path(dir: impl AsRef<Path>) -> Result<PathBuf> {
    let path = dir.as_ref().join(DATA_FILE);
    if !path.is_file() {
        return Err(Error::Query(format!(
            "missing {} in {}",
            DATA_FILE,
            dir.as_ref().display()
        )));
    }
    Ok(path)
}

/// Returns the payload path named by a manifest. The manifest is untrusted
/// input, so only a single file name is accepted.
pub fn manifest_data_path(dir: impl AsRef<Path>, manifest: &BackupManifest) -> Result<PathBuf> {
    let name = Path::new(&manifest.data_file);
    if name.components().count() != 1 || manifest.data_file.is_empty() {
        return Err(Error::Query(format!(
            "invalid backup data file name `{}`",
            manifest.data_file
        )));
    }
    let path = dir.as_ref().join(name);
    if !path.is_file() {
        return Err(Error::Query(format!(
            "missing backup payload {}",
            path.display()
        )));
    }
    Ok(path)
}

/// SHA-256 of a file as lowercase hex.
pub fn sha256_file(path: impl AsRef<Path>) -> Result<String> {
    let mut file = fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

/// Writes `manifest.json` atomically inside a backup directory.
pub fn write_manifest(backup_dir: impl AsRef<Path>, manifest: &BackupManifest) -> Result<()> {
    let dir = backup_dir.as_ref();
    let tmp = dir.join(".manifest.json.tmp");
    let raw = serde_json::to_vec_pretty(manifest)?;
    fs::write(&tmp, raw)?;
    fs::rename(&tmp, dir.join(MANIFEST_FILE))?;
    Ok(())
}

/// Reads `manifest.json`; returns `None` for backups made by older releases.
pub fn read_manifest(backup_dir: impl AsRef<Path>) -> Result<Option<BackupManifest>> {
    let path = backup_dir.as_ref().join(MANIFEST_FILE);
    let raw = match fs::read(&path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let manifest = serde_json::from_slice(&raw)
        .map_err(|e| Error::Query(format!("invalid {}: {e}", path.display())))?;
    Ok(Some(manifest))
}

/// Verifies a backup manifest and deep-checks its database.
pub fn verify_backup(backup_dir: impl AsRef<Path>) -> Result<BackupVerification> {
    let dir = backup_dir.as_ref();
    let manifest = read_manifest(dir)?
        .ok_or_else(|| Error::Query(format!("missing {} in {}", MANIFEST_FILE, dir.display())))?;
    if manifest.version != MANIFEST_VERSION {
        return Err(Error::Query(format!(
            "unsupported manifest version {} (expected {MANIFEST_VERSION})",
            manifest.version
        )));
    }
    let data = manifest_data_path(dir, &manifest)?;
    let meta = fs::metadata(&data)?;
    if meta.len() != manifest.data_size {
        return Err(Error::Query(format!(
            "backup size mismatch: manifest {}, actual {}",
            manifest.data_size,
            meta.len()
        )));
    }
    let digest = sha256_file(&data)?;
    if digest != manifest.sha256 {
        return Err(Error::Query(format!(
            "backup checksum mismatch: manifest {}, actual {digest}",
            manifest.sha256
        )));
    }
    if manifest.encryption.is_some() {
        return Err(Error::Query(
            "verify-backup does not support encrypted backups; restore it with NONODB_BACKUP_IDENTITY_FILE"
                .into(),
        ));
    }
    let report = if manifest.compression.is_some() {
        let temp =
            std::env::temp_dir().join(format!("nonodb-verify-{}-{}", std::process::id(), now_ms()));
        let _ = fs::remove_dir_all(&temp);
        fs::create_dir_all(&temp)?;
        let result = (|| {
            crate::backup_compress::gunzip_file(&data, &temp.join(DATA_FILE))?;
            for name in ["search", "vector-ann"] {
                let from = dir.join(name);
                if from.is_dir() {
                    copy_dir(&from, &temp.join(name))?;
                }
            }
            verify_data_dir(&temp)
        })();
        let _ = fs::remove_dir_all(&temp);
        let mut report = result?;
        report.path = dir.display().to_string();
        report
    } else {
        verify_data_dir(dir)?
    };
    Ok(BackupVerification { manifest, report })
}

/// Deep verification of a database or backup directory. A database root that
/// owns `<collection>/catalog.json` sharded collections verifies every shard
/// and reports the logical collection in `collections` with its real rows.
pub fn verify_data_dir(path: impl AsRef<Path>) -> Result<VerificationReport> {
    verify_database_dir_inner(path.as_ref(), false)
}

/// Deep verification that tolerates snapshots whose derived search sidecars
/// were intentionally omitted, for example filtered backups.
pub fn verify_data_dir_allow_missing_search(path: impl AsRef<Path>) -> Result<VerificationReport> {
    verify_database_dir_inner(path.as_ref(), true)
}

fn verify_database_dir_inner(
    path: &Path,
    allow_missing_search: bool,
) -> Result<VerificationReport> {
    let mut report = verify_data_dir_inner(path, allow_missing_search)?;
    merge_sharded_collections(path, &mut report, allow_missing_search)?;
    Ok(report)
}

fn merge_sharded_collections(
    database_root: &Path,
    report: &mut VerificationReport,
    allow_missing_search: bool,
) -> Result<()> {
    let mut roots = Vec::new();
    for entry in fs::read_dir(database_root)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let path = entry.path();
        if path.join("catalog.json").is_file() {
            roots.push((entry.file_name().to_string_lossy().into_owned(), path));
        }
    }
    roots.sort_by(|a, b| a.0.cmp(&b.0));

    for (name, collection_root) in roots {
        let catalog = crate::shard::read_catalog(&collection_root)?;
        catalog.validate(database_root)?;
        let catalog_path = collection_root.join("catalog.json");
        let catalog_sha256 = sha256_file(&catalog_path)?;
        let lock_path = collection_root.join("CATALOG.lock");
        let catalog_lock_sha256 = if lock_path.is_file() {
            sha256_file(&lock_path)?
        } else {
            sha256_file_from_bytes(&[])
        };

        let mut shards = Vec::with_capacity(catalog.shards.len());
        let mut documents = 0u64;
        let mut bytes = 0u64;
        let mut first: Option<CollectionVerification> = None;
        let mut index_totals: BTreeMap<String, u64> = BTreeMap::new();
        // History and TTL metadata live in each shard's environment; the
        // logical report must sum them, otherwise a restored sharded database
        // looks as if it lost every revision and expiry entry.
        let mut history_entries = 0u64;
        let mut ttl_entries = 0u64;
        for shard in &catalog.shards {
            let shard_path = catalog.shard_path(database_root, shard);
            let shard_report = verify_data_dir_inner(&shard_path, allow_missing_search)?;
            history_entries = history_entries.saturating_add(shard_report.history_entries);
            ttl_entries = ttl_entries.saturating_add(shard_report.ttl_entries);
            let shard_collection = shard_report
                .collections
                .get(&catalog.collection)
                .ok_or_else(|| {
                    Error::Query(format!(
                        "sharded collection `{name}` shard {} is missing logical collection `{}`",
                        shard.id, catalog.collection
                    ))
                })?;
            documents = documents.saturating_add(shard_collection.documents);
            bytes = bytes.saturating_add(shard_collection.bytes);
            for index in &shard_collection.indexes {
                *index_totals.entry(index.name.clone()).or_default() += index.entries;
            }
            if first.is_none() {
                first = Some(shard_collection.clone());
            }
            let data = shard_path.join(crate::verify::DATA_FILE);
            shards.push(ShardVerification {
                id: shard.id as u64,
                path: shard.path.clone(),
                documents: shard_collection.documents,
                bytes: shard_collection.bytes,
                sha256: sha256_file(&data)?,
            });
        }

        let mut logical = first.unwrap_or(CollectionVerification {
            documents: 0,
            bytes: 0,
            indexes: Vec::new(),
            text_indexes: Vec::new(),
            fuzzy_indexes: Vec::new(),
            vector_indexes: Vec::new(),
        });
        logical.documents = documents;
        logical.bytes = bytes;
        for index in &mut logical.indexes {
            if let Some(total) = index_totals.get(&index.name) {
                index.entries = *total;
            }
        }

        if let Some(old) = report.collections.remove(&name) {
            report.documents = report.documents.saturating_sub(old.documents);
            report.bytes = report.bytes.saturating_sub(old.bytes);
            report.secondary_index_entries = report
                .secondary_index_entries
                .saturating_sub(old.indexes.iter().map(|index| index.entries).sum::<u64>());
            report.text_indexes = report
                .text_indexes
                .saturating_sub(old.text_indexes.len() as u64);
            report.fuzzy_indexes = report
                .fuzzy_indexes
                .saturating_sub(old.fuzzy_indexes.len() as u64);
            report.vector_indexes = report
                .vector_indexes
                .saturating_sub(old.vector_indexes.len() as u64);
        }
        report.documents = report.documents.saturating_add(logical.documents);
        report.bytes = report.bytes.saturating_add(logical.bytes);
        report.secondary_index_entries = report.secondary_index_entries.saturating_add(
            logical
                .indexes
                .iter()
                .map(|index| index.entries)
                .sum::<u64>(),
        );
        report.text_indexes = report
            .text_indexes
            .saturating_add(logical.text_indexes.len() as u64);
        report.fuzzy_indexes = report
            .fuzzy_indexes
            .saturating_add(logical.fuzzy_indexes.len() as u64);
        report.vector_indexes = report
            .vector_indexes
            .saturating_add(logical.vector_indexes.len() as u64);
        report.history_entries = report.history_entries.saturating_add(history_entries);
        report.ttl_entries = report.ttl_entries.saturating_add(ttl_entries);
        report.collections.insert(name.clone(), logical);
        report.sharded.insert(
            name.clone(),
            ShardedVerification {
                name,
                collection: catalog.collection.clone(),
                catalog_version: catalog.version,
                catalog_sha256,
                catalog_lock_sha256,
                documents,
                shards,
            },
        );
    }
    Ok(())
}

fn sha256_file_from_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

fn verify_data_dir_inner(path: &Path, allow_missing_search: bool) -> Result<VerificationReport> {
    let store = Store::open_read_only(path)?;
    let rtxn = store.read_txn()?;
    let meta = store
        .env()
        .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB))?
        .ok_or_else(|| Error::Query("meta database missing".into()))?;
    let schema_version = meta
        .get(&rtxn, b"schema_version")?
        .and_then(|raw| std::str::from_utf8(raw).ok()?.parse::<u32>().ok())
        .ok_or_else(|| Error::Query("missing or invalid schema_version".into()))?;
    if schema_version > SCHEMA_VERSION {
        return Err(Error::Query(format!(
            "database schema version {schema_version} is newer than supported {SCHEMA_VERSION}"
        )));
    }

    let mut collections = BTreeMap::new();
    let mut documents = 0u64;
    let mut bytes = 0u64;
    let mut secondary_index_entries = 0u64;
    let mut text_indexes = 0u64;
    let mut fuzzy_indexes = 0u64;
    let mut vector_indexes = 0u64;

    // A database that owns nested sharded collections registers them in its
    // META registry, but they are not LMDB databases of this environment. They
    // are merged into the report by `merge_sharded_collections`; resolving them
    // as plain collections would report a false `registered but missing`. A
    // registry entry without its `catalog.json` is still an error.
    let sharded = store.sharded_names_in(&rtxn)?;
    for name in store.collections_in(&rtxn)? {
        if sharded.iter().any(|sharded| sharded == &name) {
            if path.join(&name).join("catalog.json").is_file() {
                continue;
            }
            return Err(Error::Query(format!(
                "collection `{name}` is registered as sharded but its catalog.json is missing"
            )));
        }
        let collection = store.collection_at(&rtxn, &name)?.ok_or_else(|| {
            Error::Query(format!("collection `{name}` is registered but missing"))
        })?;
        let report = collection.verify_in_options(&rtxn, allow_missing_search)?;
        documents += report.documents;
        bytes += report.bytes;
        secondary_index_entries += report.indexes.iter().map(|i| i.entries).sum::<u64>();
        text_indexes += report.text_indexes.len() as u64;
        fuzzy_indexes += report.fuzzy_indexes.len() as u64;
        vector_indexes += report.vector_indexes.len() as u64;
        collections.insert(name, report);
    }

    let history_entries = optional_entries(store.env(), &rtxn, HISTORY_DB)?;
    let ttl_entries = optional_entries(store.env(), &rtxn, TTL_DB)?;
    rtxn.commit()?;

    Ok(VerificationReport {
        path: path.display().to_string(),
        schema_version,
        collections,
        documents,
        bytes,
        secondary_index_entries,
        text_indexes,
        fuzzy_indexes,
        vector_indexes,
        history_entries,
        ttl_entries,
        sharded: BTreeMap::new(),
    })
}

fn copy_dir(source: &Path, target: &Path) -> Result<()> {
    fs::create_dir_all(target)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let from = entry.path();
        let to = target.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&from, &to)?;
        } else if entry.file_type()?.is_file() {
            fs::copy(&from, &to)?;
        }
    }
    Ok(())
}

fn optional_entries(env: &heed::Env, rtxn: &heed::RoTxn<'_>, name: &str) -> Result<u64> {
    let Some(db) = env.open_database::<Bytes, Bytes>(rtxn, Some(name))? else {
        return Ok(0);
    };
    Ok(db.stat(rtxn)?.entries as u64)
}
