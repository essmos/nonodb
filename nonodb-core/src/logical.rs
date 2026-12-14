//! Logical collection facade for physical sharding (P0).
//!
//! The standard path is unchanged: [`LogicalCollection::Single`] wraps exactly
//! the same [`Collection`] value callers used before sharding existed. The
//! sharded arm is deliberately a cheap catalogue handle, not an owned LMDB
//! environment: opening, bounding and evicting shard environments belongs to
//! the daemon's per-database `ShardPool`.
//!
//! This module only contains routing/metadata decisions. It performs no I/O and
//! does not open shard stores.

use std::sync::Arc;

use serde_json::Value;

use crate::collection::Collection;
use crate::error::Result;
use crate::shard::{ShardCatalog, ShardHealth, ShardKey};
use crate::vault::CollectionProfile;
use crate::Store;

/// A logical collection resolved from one database name.
///
/// `Single` intentionally owns the same `Collection` value as before so the
/// standard path stays allocation-free; the sharded arm is only a cheap handle.
#[allow(clippy::large_enum_variant)]
pub enum LogicalCollection<'a> {
    /// Exactly today's behavior. No extra branch or allocation is required for
    /// any operation that matches this arm.
    Single(Collection<'a>),
    /// Catalogue handle for a physically sharded collection. Shard environments
    /// are acquired from the daemon-owned pool; this type never owns a `Store`.
    Sharded(ShardedCollectionRef),
}

impl<'a> LogicalCollection<'a> {
    pub fn name(&self) -> &str {
        match self {
            Self::Single(collection) => collection.name(),
            Self::Sharded(collection) => collection.name(),
        }
    }

    pub fn profile(&self) -> CollectionProfile {
        match self {
            Self::Single(collection) => collection.profile(),
            Self::Sharded(collection) => collection.profile(),
        }
    }

    pub fn is_sharded(&self) -> bool {
        matches!(self, Self::Sharded(_))
    }

    pub fn catalog_version(&self) -> Option<u64> {
        match self {
            Self::Single(_) => None,
            Self::Sharded(collection) => Some(collection.catalog_version()),
        }
    }

    pub fn shard_count(&self) -> Option<usize> {
        match self {
            Self::Single(_) => None,
            Self::Sharded(collection) => Some(collection.shard_count()),
        }
    }

    pub fn health(&self) -> Option<ShardHealth> {
        match self {
            Self::Single(_) => None,
            Self::Sharded(collection) => Some(collection.health()),
        }
    }

    /// Resolves the canonical `_id` filter to a shard. Anything that is not a
    /// point lookup is rejected rather than silently fanned out in P0.
    pub fn route(&self, filter: &Value) -> Route {
        match self {
            Self::Single(_) => Route::Single,
            Self::Sharded(collection) => collection.route(filter),
        }
    }
}

/// Cheap, cloneable handle to a published shard catalogue.
#[derive(Clone)]
pub struct ShardedCollectionRef {
    catalog: Arc<ShardCatalog>,
}

impl ShardedCollectionRef {
    pub fn new(catalog: ShardCatalog) -> Self {
        Self {
            catalog: Arc::new(catalog),
        }
    }

    pub fn from_arc(catalog: Arc<ShardCatalog>) -> Self {
        Self { catalog }
    }

    pub fn catalog(&self) -> &ShardCatalog {
        &self.catalog
    }

    pub fn catalog_arc(&self) -> Arc<ShardCatalog> {
        Arc::clone(&self.catalog)
    }

    pub fn name(&self) -> &str {
        &self.catalog.name
    }

    pub fn profile(&self) -> CollectionProfile {
        // Sharding is a topology axis: the profile string stays the physical
        // profile (columnar in P0) so clients do not need a new switch arm.
        CollectionProfile::parse(&self.catalog.profile).unwrap_or(CollectionProfile::Columnar)
    }

    pub fn shard_count(&self) -> usize {
        self.catalog.shard_count()
    }

    pub fn catalog_version(&self) -> u64 {
        self.catalog.version
    }

    pub fn health(&self) -> ShardHealth {
        self.catalog.normalized_health()
    }

    pub fn shard_key(&self) -> ShardKey {
        self.catalog.key
    }

    pub fn route(&self, filter: &Value) -> Route {
        let Some(id) = exact_id(filter) else {
            return Route::Rejected(RejectReason::NoExactId);
        };
        let shards = self.shard_count();
        if shards == 0 {
            return Route::Rejected(RejectReason::NoShards);
        }
        match self.shard_key() {
            ShardKey::Hash => Route::Point {
                shard: (stable_hash(&id) % shards as u64) as u16,
                id,
            },
            ShardKey::Suffix => match suffix_shard(&id) {
                Some(shard) if (shard as usize) < shards => Route::Point { shard, id },
                Some(_) => Route::Rejected(RejectReason::SuffixOutOfRange),
                None => Route::Rejected(RejectReason::MissingSuffix),
            },
        }
    }
}

/// Stable routing decision for a filter. `None`-style scans are explicit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    /// A standard collection: one physical collection, no routing involved.
    Single,
    /// One shard, no fan-out needed.
    Point { shard: u16, id: String },
    /// Every active shard; caller must know the merge semantics.
    Scatter,
    /// Operation cannot be expressed on this collection at all.
    Rejected(RejectReason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectReason {
    NoExactId,
    NoShards,
    MissingSuffix,
    SuffixOutOfRange,
}

impl RejectReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoExactId => "no_exact_id",
            Self::NoShards => "no_shards",
            Self::MissingSuffix => "missing_suffix",
            Self::SuffixOutOfRange => "suffix_out_of_range",
        }
    }
}

/// Resolves a collection without changing the standard path.
///
/// Vault authorization remains a daemon concern; the daemon wraps this
/// function to apply its vault assertions before any read.
pub fn resolve_collection<'a>(store: &'a Store, coll: &str) -> Result<LogicalCollection<'a>> {
    if let Some(catalog) = store.sharded_catalog(coll)? {
        Ok(LogicalCollection::Sharded(ShardedCollectionRef::new(
            catalog,
        )))
    } else {
        Ok(LogicalCollection::Single(store.collection(coll)?))
    }
}

/// Same as [`resolve_collection`], but only observes existing collections.
pub fn resolve_existing_collection<'a>(
    store: &'a Store,
    coll: &str,
) -> Result<Option<LogicalCollection<'a>>> {
    if let Some(catalog) = store.sharded_catalog(coll)? {
        return Ok(Some(LogicalCollection::Sharded(ShardedCollectionRef::new(
            catalog,
        ))));
    }
    if store.collection_profile(coll)?.is_none() {
        return Ok(None);
    }
    Ok(Some(LogicalCollection::Single(store.collection(coll)?)))
}

fn exact_id(filter: &Value) -> Option<String> {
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

fn suffix_shard(id: &str) -> Option<u16> {
    let (_, suffix) = id.rsplit_once("-s")?;
    if suffix.is_empty() || !suffix.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    suffix.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn catalog(shard_key: ShardKey) -> ShardCatalog {
        ShardCatalog {
            schema: crate::shard::CATALOG_SCHEMA,
            version: 7,
            name: "docs".into(),
            profile: "columnar".into(),
            collection: "docs".into(),
            settings: Default::default(),
            map_size: 32 * 1024 * 1024 * 1024,
            key: shard_key,
            routing_epoch: 1,
            routing_steps: Vec::new(),
            migration: None,
            last_reshard: None,
            state: crate::shard::CatalogState::Active,
            ttl_seconds: None,
            ttl_field: None,
            write_profile: String::new(),
            timeseries: None,
            encryption: None,
            events: None,
            ttl_purge_history: false,
            history_max_versions: None,
            graph: None,
            graph_rebuild: None,
            indexes: None,
            repair_required: false,
            replication_epoch: 0,
            shards: (0..4)
                .map(|id| crate::shard::ShardEntry {
                    id,
                    path: format!("docs/shard-{id:04}"),
                    rows: 0,
                    state: crate::shard::ShardState::Active,
                })
                .collect(),
            health: ShardHealth::default(),
        }
    }

    #[test]
    fn hash_routing_is_deterministic_and_bounded() {
        let collection = ShardedCollectionRef::new(catalog(ShardKey::Hash));
        let first = collection.route(&json!({"_id": "abc"}));
        let second = collection.route(&json!({"_id": "abc"}));
        assert_eq!(first, second);
        match first {
            Route::Point { shard, id } => {
                assert_eq!(id, "abc");
                assert!((shard as usize) < 4);
            }
            other => panic!("unexpected route: {other:?}"),
        }
    }

    #[test]
    fn filter_without_exact_id_is_rejected_not_scattered() {
        let collection = ShardedCollectionRef::new(catalog(ShardKey::Hash));
        assert_eq!(
            collection.route(&json!({"tenant": "a"})),
            Route::Rejected(RejectReason::NoExactId)
        );
    }

    #[test]
    fn suffix_routing_does_not_silently_fall_back_to_hash() {
        let collection = ShardedCollectionRef::new(catalog(ShardKey::Suffix));
        assert_eq!(
            collection.route(&json!({"_id": "doc-0007"})),
            Route::Rejected(RejectReason::MissingSuffix)
        );
        assert_eq!(
            collection.route(&json!({"_id": "doc-s9"})),
            Route::Rejected(RejectReason::SuffixOutOfRange)
        );
        assert_eq!(
            collection.route(&json!({"_id": "doc-s2"})),
            Route::Point {
                shard: 2,
                id: "doc-s2".into()
            }
        );
    }

    #[test]
    fn health_is_normalized_for_offline_catalogues() {
        let collection = ShardedCollectionRef::new(catalog(ShardKey::Hash));
        let health = collection.health();
        assert_eq!(health.shards_total, 4);
        assert_eq!(health.shards_open, 4);
        assert_eq!(health.active_catalog_version, 7);
    }
}
