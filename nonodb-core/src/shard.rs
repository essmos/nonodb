//! Phase 1 logical sharding for columnar collections.
//!
//! A logical collection owns independent LMDB environments. Point operations
//! route by `_id`; writes that would touch multiple shards are rejected. This
//! module deliberately exposes sharding in the type so callers can see when a
//! query becomes scatter-gather.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::columnar::Settings as ColumnarSettings;
use crate::error::{Error, Result};
use crate::{FindQuery, Store};

const CATALOG_FILE: &str = "catalog.json";
const SHARD_COLLECTION: &str = "docs";

/// How a document `_id` maps to a physical shard.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ShardKey {
    #[default]
    Hash,
    /// Test/import helper: IDs carry a trailing `-sNN` shard suffix.
    Suffix,
}

/// Options for creating a logical sharded collection.
#[derive(Debug, Clone)]
pub struct ShardOptions {
    pub shards: usize,
    pub map_size: usize,
    pub settings: ColumnarSettings,
    pub key: ShardKey,
}

impl Default for ShardOptions {
    fn default() -> Self {
        Self {
            shards: 10,
            map_size: std::env::var("NONODB_MAP_SIZE")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(32usize * 1024 * 1024 * 1024),
            settings: ColumnarSettings::default(),
            key: ShardKey::Hash,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CatalogShard {
    id: usize,
    path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Catalog {
    version: u64,
    name: String,
    collection: String,
    settings: ColumnarSettings,
    map_size: usize,
    #[serde(default)]
    key: ShardKey,
    shards: Vec<CatalogShard>,
}

/// A logical collection backed by independent columnar shards.
pub struct ShardedCollection {
    root: PathBuf,
    catalog: Catalog,
    stores: Vec<Store>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ShardedStats {
    pub shards: usize,
    pub rows: u64,
    pub buckets: u64,
    pub data_bytes: u64,
    pub id_bytes: u64,
    pub open_bytes: u64,
    pub sealed_bytes: u64,
}

impl ShardedCollection {
    /// Creates a new logical collection and its empty shards.
    pub fn create(root: impl AsRef<Path>, name: &str, options: ShardOptions) -> Result<Self> {
        if options.shards == 0 {
            return Err(Error::Query(
                "sharded collection needs at least one shard".into(),
            ));
        }
        let root = root.as_ref().join(name);
        if root.join(CATALOG_FILE).exists() {
            return Err(Error::Query(format!(
                "sharded collection `{name}` already exists"
            )));
        }
        std::fs::create_dir_all(&root)?;
        let mut shards = Vec::with_capacity(options.shards);
        let mut stores = Vec::with_capacity(options.shards);
        for id in 0..options.shards {
            let path = root.join(format!("shard-{id:04}"));
            std::fs::create_dir_all(&path)?;
            let store = Store::open_with_map_size(&path, options.map_size)?;
            store.create_columnar_collection(SHARD_COLLECTION, &options.settings)?;
            shards.push(CatalogShard {
                id,
                path: path.to_string_lossy().into_owned(),
            });
            stores.push(store);
        }
        let catalog = Catalog {
            version: 1,
            name: name.to_string(),
            collection: SHARD_COLLECTION.to_string(),
            settings: options.settings,
            map_size: options.map_size,
            key: options.key,
            shards,
        };
        write_catalog(&root, &catalog)?;
        Ok(Self {
            root,
            catalog,
            stores,
        })
    }

    /// Attaches already-imported columnar shard directories to a new catalog.
    /// This is used by the Phase 0 benchmark, where each shard was imported
    /// independently and already contains its complete 10M slice.
    pub fn attach_existing(
        root: impl AsRef<Path>,
        name: &str,
        shard_paths: &[PathBuf],
        options: ShardOptions,
    ) -> Result<Self> {
        if shard_paths.is_empty() {
            return Err(Error::Query("attach requires at least one shard".into()));
        }
        let root = root.as_ref().join(name);
        if root.join(CATALOG_FILE).exists() {
            return Err(Error::Query(format!(
                "sharded collection `{name}` already exists"
            )));
        }
        std::fs::create_dir_all(&root)?;
        let mut shards = Vec::with_capacity(shard_paths.len());
        let mut stores = Vec::with_capacity(shard_paths.len());
        for (id, path) in shard_paths.iter().enumerate() {
            let store = Store::open_with_map_size(path, options.map_size)?;
            if store.columnar_settings(SHARD_COLLECTION)?.is_none() {
                return Err(Error::Query(format!(
                    "shard {} at {} is not columnar",
                    id,
                    path.display()
                )));
            }
            shards.push(CatalogShard {
                id,
                path: path.to_string_lossy().into_owned(),
            });
            stores.push(store);
        }
        let catalog = Catalog {
            version: 1,
            name: name.to_string(),
            collection: SHARD_COLLECTION.to_string(),
            settings: options.settings,
            map_size: options.map_size,
            key: options.key,
            shards,
        };
        write_catalog(&root, &catalog)?;
        Ok(Self {
            root,
            catalog,
            stores,
        })
    }

    /// Opens an existing logical collection.
    pub fn open(root: impl AsRef<Path>, name: &str) -> Result<Self> {
        let root = root.as_ref().join(name);
        let catalog = read_catalog(&root)?;
        let mut stores = Vec::with_capacity(catalog.shards.len());
        for shard in &catalog.shards {
            let store = Store::open_with_map_size(&shard.path, catalog.map_size)?;
            if store.columnar_settings(&catalog.collection)?.is_none() {
                return Err(Error::Query(format!(
                    "shard {} is not a columnar collection",
                    shard.id
                )));
            }
            stores.push(store);
        }
        Ok(Self {
            root,
            catalog,
            stores,
        })
    }

    pub fn name(&self) -> &str {
        &self.catalog.name
    }

    pub fn shard_count(&self) -> usize {
        self.stores.len()
    }

    pub fn catalog_version(&self) -> u64 {
        self.catalog.version
    }

    pub fn stats(&self) -> Result<ShardedStats> {
        let mut total = ShardedStats {
            shards: self.stores.len(),
            ..Default::default()
        };
        for store in &self.stores {
            let Some(stats) = store.columnar_stats(&self.catalog.collection)? else {
                continue;
            };
            total.rows = total.rows.saturating_add(stats.rows);
            total.buckets = total.buckets.saturating_add(stats.buckets);
            total.data_bytes = total.data_bytes.saturating_add(stats.data_bytes);
            total.id_bytes = total.id_bytes.saturating_add(stats.id_bytes);
            total.open_bytes = total.open_bytes.saturating_add(stats.open_bytes);
            total.sealed_bytes = total.sealed_bytes.saturating_add(stats.sealed_bytes);
        }
        Ok(total)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn shard_for(&self, id: &str) -> usize {
        match self.catalog.key {
            ShardKey::Hash => (stable_hash(id) % self.stores.len() as u64) as usize,
            ShardKey::Suffix => id
                .rsplit_once("-s")
                .and_then(|(_, suffix)| suffix.parse::<usize>().ok())
                .filter(|shard| *shard < self.stores.len())
                .unwrap_or_else(|| (stable_hash(id) % self.stores.len() as u64) as usize),
        }
    }

    fn collection(&self, shard: usize) -> Result<crate::Collection<'_>> {
        self.stores[shard].collection(&self.catalog.collection)
    }

    pub fn insert_one(&self, doc: Value) -> Result<String> {
        let id = doc_id(&doc)?;
        let shard = self.shard_for(&id);
        self.collection(shard)?.insert_one(doc)
    }

    pub fn insert_many(&self, docs: &[Value]) -> Result<Vec<String>> {
        let mut by_shard: BTreeMap<usize, Vec<Value>> = BTreeMap::new();
        for doc in docs {
            let id = doc_id(doc)?;
            by_shard
                .entry(self.shard_for(&id))
                .or_default()
                .push(doc.clone());
        }
        let mut out = Vec::with_capacity(docs.len());
        let mut errors = Vec::new();
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(by_shard.len());
            for (shard, rows) in by_shard {
                let store = &self.stores[shard];
                let collection_name = &self.catalog.collection;
                handles.push(scope.spawn(move || -> Result<Vec<String>> {
                    let mut wtxn = store.write_txn()?;
                    let collection = store.collection_in(&mut wtxn, collection_name)?;
                    let ids = collection.insert_many_txn(&mut wtxn, &rows)?;
                    wtxn.commit()?;
                    Ok(ids)
                }));
            }
            for handle in handles {
                match handle.join() {
                    Ok(Ok(ids)) => out.extend(ids),
                    Ok(Err(error)) => errors.push(error),
                    Err(_) => errors.push(Error::Query("shard writer panicked".into())),
                }
            }
        });
        if let Some(error) = errors.into_iter().next() {
            return Err(error);
        }
        Ok(out)
    }

    pub fn find_by_key(&self, id: &str) -> Result<Option<Value>> {
        self.collection(self.shard_for(id))?.find_by_key(id)
    }

    /// Seals open buckets on every shard.
    pub fn seal(&self) -> Result<usize> {
        let mut total = 0usize;
        for store in &self.stores {
            total = total.saturating_add(store.seal_columnar(&self.catalog.collection)?);
        }
        Ok(total)
    }

    /// Compacts every shard serially. The global memory budget in each
    /// compact prevents a multi-shard OOM.
    pub fn compact(&self) -> Result<usize> {
        let mut total = 0usize;
        for store in &self.stores {
            total = total.saturating_add(store.compact_columnar(&self.catalog.collection)?);
        }
        Ok(total)
    }

    pub fn count(&self, filter: &Value) -> Result<usize> {
        let mut total = 0usize;
        for shard in 0..self.stores.len() {
            total = total.saturating_add(self.collection(shard)?.count(filter)?);
        }
        Ok(total)
    }

    pub fn find(&self, query: &FindQuery) -> Result<Vec<Value>> {
        if let Some(id) = direct_id(&query.filter) {
            return self.collection(self.shard_for(&id))?.find(query);
        }
        let mut rows = Vec::new();
        // `skip` is global. Each shard must return a prefix of its own local
        // ordering, never apply the global skip itself. Otherwise the offset
        // would be applied twice: once by every shard and once after the merge.
        let per_shard_limit = query.limit.map(|limit| query.skip.saturating_add(limit));
        for shard in 0..self.stores.len() {
            let mut local = query.clone();
            local.skip = 0;
            local.limit = per_shard_limit;
            rows.extend(self.collection(shard)?.find(&local)?);
            if query.sort.is_empty() {
                if let Some(limit) = per_shard_limit {
                    if rows.len() >= limit {
                        break;
                    }
                }
            }
        }
        if !query.sort.is_empty() {
            sort_rows(&mut rows, &query.sort);
        }
        let skip = query.skip.min(rows.len());
        rows.drain(..skip);
        if let Some(limit) = query.limit {
            rows.truncate(limit);
        }
        Ok(rows)
    }

    /// Streams a scatter-gather result. Sorted/hinted queries fall back to the
    /// bounded `find` path because global ordering requires buffering.
    pub fn find_stream<F>(&self, query: &FindQuery, mut emit: F) -> Result<()>
    where
        F: FnMut(Value) -> Result<()>,
    {
        if let Some(id) = direct_id(&query.filter) {
            return self
                .collection(self.shard_for(&id))?
                .find_stream(query, emit);
        }
        if !query.sort.is_empty() || query.hint.is_some() {
            for doc in self.find(query)? {
                emit(doc)?;
            }
            return Ok(());
        }
        let global_limit = query.limit.unwrap_or(usize::MAX);
        let per_shard_limit = query
            .skip
            .saturating_add(global_limit)
            .min(crate::collection::max_find_docs());
        let mut skipped = 0usize;
        let mut emitted = 0usize;
        for shard in 0..self.stores.len() {
            crate::memory::check("sharded_find")?;
            if emitted >= global_limit {
                break;
            }
            let mut local = query.clone();
            local.skip = 0;
            local.limit = Some(per_shard_limit);
            let mut stop = false;
            self.collection(shard)?.find_stream(&local, |doc| {
                if stop {
                    return Ok(());
                }
                if skipped < query.skip {
                    skipped += 1;
                    return Ok(());
                }
                if emitted >= global_limit {
                    stop = true;
                    return Ok(());
                }
                emit(doc)?;
                emitted += 1;
                Ok(())
            })?;
        }
        Ok(())
    }

    pub fn update(&self, filter: &Value, update: &Value, multi: bool) -> Result<usize> {
        let Some(id) = direct_id(filter) else {
            return Err(Error::CrossShard(format!(
                "update without exact `_id` touches multiple shards (multi={multi})"
            )));
        };
        self.collection(self.shard_for(&id))?
            .update(filter, update, multi)
    }

    pub fn delete(&self, filter: &Value, multi: bool) -> Result<usize> {
        let Some(id) = direct_id(filter) else {
            return Err(Error::CrossShard(format!(
                "delete without exact `_id` touches multiple shards (multi={multi})"
            )));
        };
        self.collection(self.shard_for(&id))?.delete(filter, multi)
    }
}

fn doc_id(doc: &Value) -> Result<String> {
    doc.get("_id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or(Error::InvalidId)
}

fn direct_id(filter: &Value) -> Option<String> {
    let object = filter.as_object()?;
    if object.len() != 1 {
        return None;
    }
    object.get("_id")?.as_str().map(str::to_string)
}

fn stable_hash(value: &str) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in value.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn sort_rows(rows: &mut [Value], sort: &[(String, i32)]) {
    rows.sort_by(|left, right| {
        for (field, direction) in sort {
            let left = field_value(left, field);
            let right = field_value(right, field);
            let ordering = compare_values(left, right);
            if ordering != std::cmp::Ordering::Equal {
                return if *direction < 0 {
                    ordering.reverse()
                } else {
                    ordering
                };
            }
        }
        std::cmp::Ordering::Equal
    });
}

fn field_value<'a>(doc: &'a Value, field: &str) -> Option<&'a Value> {
    let mut value = doc;
    for part in field.split('.') {
        value = value.get(part)?;
    }
    Some(value)
}

fn compare_values(left: Option<&Value>, right: Option<&Value>) -> std::cmp::Ordering {
    match (left, right) {
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Less,
        (Some(_), None) => std::cmp::Ordering::Greater,
        (Some(left), Some(right)) => match (left, right) {
            (Value::Number(left), Value::Number(right)) => left
                .as_f64()
                .partial_cmp(&right.as_f64())
                .unwrap_or(std::cmp::Ordering::Equal),
            (Value::String(left), Value::String(right)) => left.cmp(right),
            (Value::Bool(left), Value::Bool(right)) => left.cmp(right),
            _ => left.to_string().cmp(&right.to_string()),
        },
    }
}

fn write_catalog(root: &Path, catalog: &Catalog) -> Result<()> {
    let path = root.join(CATALOG_FILE);
    let temporary = root.join(format!("{CATALOG_FILE}.tmp"));
    let bytes = serde_json::to_vec_pretty(catalog)?;
    std::fs::write(&temporary, bytes)?;
    std::fs::rename(&temporary, path)?;
    Ok(())
}

fn read_catalog(root: &Path) -> Result<Catalog> {
    let path = root.join(CATALOG_FILE);
    let bytes = std::fs::read(&path).map_err(|error| {
        Error::Query(format!(
            "sharded catalog {} is missing or unreadable: {error}",
            path.display()
        ))
    })?;
    let catalog: Catalog = serde_json::from_slice(&bytes)?;
    Ok(catalog)
}

/// A small inspection helper used by tests and the CLI.
pub fn describe(root: impl AsRef<Path>, name: &str) -> Result<Value> {
    let collection = ShardedCollection::open(root, name)?;
    Ok(json!({
        "name": collection.name(),
        "version": collection.catalog_version(),
        "shards": collection.shard_count(),
        "documents": collection.count(&json!({}))?,
    }))
}
