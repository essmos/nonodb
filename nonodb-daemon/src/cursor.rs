//! Server-side cursors for bounded, resumable reads.
//!
//! Cursors page by `_id`, which keeps memory bounded and avoids holding an LMDB
//! read transaction across HTTP requests. Find cursors use fast `_id` keyset
//! paging for `_id`/natural order and skip-based paging for other sort keys.
//! Aggregation cursors support document-local stages after an optional leading
//! `$match` without materializing the result. Blocking wire pipelines are
//! evaluated once and then paged from a shared materialized result.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const DEFAULT_BATCH_SIZE: usize = 500;
pub const MAX_BATCH_SIZE: usize = 1_000;
const MAX_CURSORS: usize = 1_024;
const IDLE_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Clone)]
pub enum Kind {
    Find {
        coll: String,
        filter: Value,
        projection: Option<Value>,
        ascending: bool,
        sort: Vec<(String, i32)>,
        skip: usize,
        comment: Option<String>,
        max_time_ms: Option<u64>,
        hint: Option<Value>,
    },
    Aggregate {
        coll: String,
        filter: Value,
        stages: Vec<Value>,
        comment: Option<String>,
        max_time_ms: Option<u64>,
    },
    /// A fully evaluated aggregation result. This is only used when a wire
    /// pipeline contains a blocking stage and therefore cannot be paged from
    /// the source collection. The result is shared across cloned cursor states.
    MaterializedAggregate {
        coll: String,
        docs: Arc<Vec<Value>>,
        offset: usize,
    },
}

impl Kind {
    pub fn coll(&self) -> &str {
        match self {
            Self::Find { coll, .. }
            | Self::Aggregate { coll, .. }
            | Self::MaterializedAggregate { coll, .. } => coll,
        }
    }
}

#[derive(Clone)]
pub struct State {
    pub owner: String,
    pub database: String,
    pub kind: Kind,
    pub last_id: Option<Value>,
    pub remaining: Option<usize>,
    pub batch_size: usize,
    pub skip: usize,
    pub plan_hash: String,
    pub catalog_revision: u64,
    pub shard_positions: BTreeMap<String, Value>,
    pub last_request_token: Option<String>,
    pub last_request_page: Option<(Vec<Value>, bool, String)>,
    busy: bool,
    last_used: Instant,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResumeToken {
    pub v: u8,
    pub cursor_id: u64,
    pub plan_hash: String,
    pub catalog_revision: u64,
    #[serde(default)]
    pub last_id: Option<Value>,
    #[serde(default)]
    pub remaining: Option<usize>,
    #[serde(default)]
    pub skip: usize,
    #[serde(default)]
    pub shard_positions: BTreeMap<String, Value>,
    pub batch_size: usize,
    pub expires_in_ms: u64,
}

fn plan_hash(kind: &Kind) -> String {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    let encoded = match kind {
        Kind::Find { coll, filter, projection, ascending, sort, skip, comment, max_time_ms, hint } => format!(
            "find|{coll}|{filter}|{}|{ascending}|{sort:?}|{skip}|{comment:?}|{max_time_ms:?}|{hint:?}",
            projection.as_ref().map(Value::to_string).unwrap_or_default()
        ),
        Kind::Aggregate { coll, filter, stages, comment, max_time_ms } => {
            format!("aggregate|{coll}|{filter}|{stages:?}|{comment:?}|{max_time_ms:?}")
        }
        Kind::MaterializedAggregate { coll, docs, offset } => {
            format!("materialized|{coll}|{}|{offset}", docs.len())
        }
    };
    encoded.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

impl State {
    pub fn new(
        owner: String,
        database: String,
        kind: Kind,
        limit: Option<usize>,
        batch_size: Option<usize>,
    ) -> Self {
        let skip = match &kind {
            Kind::Find { skip, .. } => *skip,
            Kind::Aggregate { .. } | Kind::MaterializedAggregate { .. } => 0,
        };
        let plan_hash = plan_hash(&kind);
        Self {
            owner,
            database,
            kind,
            last_id: None,
            remaining: limit,
            batch_size: normalize_batch(batch_size),
            skip,
            plan_hash,
            catalog_revision: 0,
            shard_positions: BTreeMap::new(),
            last_request_token: None,
            last_request_page: None,
            busy: false,
            last_used: Instant::now(),
        }
    }

    pub fn resume_token(&self, cursor_id: u64) -> String {
        let token = ResumeToken {
            v: 1,
            cursor_id,
            plan_hash: self.plan_hash.clone(),
            catalog_revision: self.catalog_revision,
            last_id: self.last_id.clone(),
            remaining: self.remaining,
            skip: self.skip,
            shard_positions: self.shard_positions.clone(),
            batch_size: self.batch_size,
            expires_in_ms: IDLE_TIMEOUT
                .saturating_sub(self.last_used.elapsed())
                .as_millis() as u64,
        };
        serde_json::to_string(&token).unwrap_or_default()
    }

    pub fn validate_resume_token(&self, cursor_id: u64, raw: &str) -> Result<(), String> {
        let token: ResumeToken =
            serde_json::from_str(raw).map_err(|_| "invalid resume token".to_string())?;
        if token.v != 1 || token.cursor_id != cursor_id {
            return Err("invalid resume token".to_string());
        }
        if token.plan_hash != self.plan_hash {
            return Err("resume token plan mismatch".to_string());
        }
        if token.catalog_revision != self.catalog_revision {
            return Err("resume token catalog revision mismatch".to_string());
        }
        Ok(())
    }

    pub fn ascending(&self) -> bool {
        match &self.kind {
            Kind::Find { ascending, .. } => *ascending,
            Kind::Aggregate { .. } | Kind::MaterializedAggregate { .. } => true,
        }
    }
}

pub fn normalize_batch(batch_size: Option<usize>) -> usize {
    batch_size
        .unwrap_or(DEFAULT_BATCH_SIZE)
        .clamp(1, MAX_BATCH_SIZE)
}

pub struct Registry {
    inner: Mutex<HashMap<u64, State>>,
    closed: Mutex<HashMap<u64, String>>,
    next: AtomicU64,
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

impl Registry {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
            closed: Mutex::new(HashMap::new()),
            next: AtomicU64::new(1),
        }
    }

    pub fn open(&self, state: State) -> Result<u64, String> {
        let mut inner = self.inner.lock().expect("cursor lock");
        let now = Instant::now();
        inner.retain(|_, cursor| now.duration_since(cursor.last_used) < IDLE_TIMEOUT);
        if inner.len() >= MAX_CURSORS {
            return Err("too many open cursors".to_string());
        }
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        inner.insert(id, state);
        Ok(id)
    }

    /// Marks the cursor busy and returns a copy. Concurrent `get_more` calls on
    /// the same cursor are rejected rather than returning duplicate pages.
    pub fn begin(&self, id: u64, owner: &str) -> Result<State, String> {
        let mut inner = self.inner.lock().expect("cursor lock");
        let Some(cursor) = inner.get_mut(&id) else {
            return Err("cursor not found".to_string());
        };
        if cursor.owner != owner {
            return Err("cursor not found".to_string());
        }
        if cursor.busy {
            return Err("cursor is already being read".to_string());
        }
        if cursor.last_used.elapsed() >= IDLE_TIMEOUT {
            inner.remove(&id);
            return Err("cursor expired".to_string());
        }
        cursor.busy = true;
        Ok(cursor.clone())
    }

    /// Stores the next state, or removes the cursor when exhausted.
    pub fn finish(&self, id: u64, mut state: State, has_more: bool) {
        let mut inner = self.inner.lock().expect("cursor lock");
        let Some(current) = inner.get_mut(&id) else {
            return;
        };
        // Keep an exhausted cursor while its last page is replayable, so a
        // retried get_more with the same token returns the same page. TTL
        // cleanup still removes it later.
        if !has_more && state.last_request_page.is_none() {
            inner.remove(&id);
            return;
        }
        state.busy = false;
        state.last_used = Instant::now();
        *current = state;
    }

    pub fn close(&self, id: u64, owner: &str) -> bool {
        let mut inner = self.inner.lock().expect("cursor lock");
        match inner.get(&id) {
            Some(cursor) if cursor.owner == owner => {
                inner.remove(&id);
                drop(inner);
                self.closed
                    .lock()
                    .expect("closed cursor lock")
                    .insert(id, owner.to_string());
                true
            }
            _ => {
                drop(inner);
                // Retrying close on a cursor this owner already closed is a
                // successful idempotent no-op, not a different result.
                self.closed
                    .lock()
                    .expect("closed cursor lock")
                    .get(&id)
                    .is_some_and(|closed_by| closed_by == owner)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn state(owner: &str) -> State {
        State::new(
            owner.to_string(),
            "default".to_string(),
            Kind::Find {
                coll: "items".to_string(),
                filter: json!({}),
                projection: None,
                ascending: true,
                sort: Vec::new(),
                skip: 0,
                comment: None,
                max_time_ms: None,
                hint: None,
            },
            None,
            None,
        )
    }

    #[test]
    fn cursors_are_owner_scoped_and_single_reader() {
        let registry = Registry::new();
        let id = registry.open(state("alice")).unwrap();
        assert!(registry.begin(id, "bob").is_err());
        let taken = registry.begin(id, "alice").unwrap();
        assert!(registry.begin(id, "alice").is_err());
        registry.finish(id, taken, false);
        assert!(registry.begin(id, "alice").is_err());
    }

    #[test]
    fn close_only_affects_the_owner() {
        let registry = Registry::new();
        let id = registry.open(state("alice")).unwrap();
        assert!(!registry.close(id, "bob"));
        assert!(registry.close(id, "alice"));
        assert!(registry.close(id, "alice"));
        assert!(!registry.close(id, "bob"));
    }

    #[test]
    fn resume_token_round_trips_and_rejects_plan_or_catalog_changes() {
        let mut state = state("alice");
        state.catalog_revision = 7;
        state.last_id = Some(json!("d-010"));
        state.skip = 11;
        state.remaining = Some(90);
        state
            .shard_positions
            .insert("0".to_string(), json!("d-010"));
        let oid = json!({"$oid": "64b64c0000000000000000aa"});
        state.shard_positions.insert("1".to_string(), oid.clone());
        let token = state.resume_token(42);
        assert!(
            !token.contains("10ffff") && !token.contains("oid:"),
            "{token}"
        );
        let raw: ResumeToken = serde_json::from_str(&token).unwrap();
        assert_eq!(raw.cursor_id, 42);
        assert_eq!(raw.catalog_revision, 7);
        assert_eq!(raw.last_id, Some(json!("d-010")));
        assert_eq!(raw.skip, 11);
        assert_eq!(raw.shard_positions.get("0"), Some(&json!("d-010")));
        assert_eq!(raw.shard_positions.get("1"), Some(&oid));
        assert_eq!(raw.batch_size, state.batch_size);
        assert!(raw.expires_in_ms > 0);
        assert!(state.validate_resume_token(42, &token).is_ok());
        assert!(state.validate_resume_token(43, &token).is_err());
        let mut changed = state.clone();
        changed.catalog_revision = 8;
        assert!(changed.validate_resume_token(42, &token).is_err());
        let mut replanned = state.clone();
        replanned.kind = Kind::Find {
            coll: "items".to_string(),
            filter: json!({"v": 1}),
            projection: None,
            ascending: true,
            sort: Vec::new(),
            skip: 0,
            comment: None,
            max_time_ms: None,
            hint: None,
        };
        replanned.plan_hash = "other-plan".to_string();
        assert!(replanned.validate_resume_token(42, &token).is_err());
    }

    #[test]
    fn expired_cursor_is_removed_and_returns_typed_error() {
        let registry = Registry::new();
        let mut cursor = state("alice");
        cursor.last_used = Instant::now() - IDLE_TIMEOUT - Duration::from_secs(1);
        let id = registry.open(cursor).unwrap();
        match registry.begin(id, "alice") {
            Err(error) => assert_eq!(error, "cursor expired"),
            Ok(_) => panic!("expired cursor was resumed"),
        }
        match registry.begin(id, "alice") {
            Err(error) => assert_eq!(error, "cursor not found"),
            Ok(_) => panic!("expired cursor was not removed"),
        }
    }

    #[test]
    fn batch_size_is_clamped() {
        assert_eq!(normalize_batch(None), DEFAULT_BATCH_SIZE);
        assert_eq!(normalize_batch(Some(0)), 1);
        assert_eq!(normalize_batch(Some(usize::MAX)), MAX_BATCH_SIZE);
    }
}
