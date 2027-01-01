//! Jeden pisarz + group commit.
//!
//! All write operations go through an `mpsc` channel to one thread. The thread
//! collects a batch of requests (up to `MAX_BATCH` in a `BATCH_WINDOW`), executes
//! them in **one** LMDB transaction and performs **one** `commit` - that is, one
//! `fsync` per batch. The client response is sent only after the commit.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nonodb_core::replication::{ReplicationChange, ReplicationOp};
use nonodb_core::{events, id, vault, Collection, FindAndModifyOptions, FindQuery, Store};
use serde_json::{json, Value};
use tokio::sync::oneshot;

use crate::cache::QueryCache;
use crate::live;
use crate::metrics;
use crate::protocol::{ApiError, Durability, WriteReq};
use crate::quota::Quota;

/// Maximum number of operations in one transaction.
const MAX_BATCH: usize = 512;

#[derive(Default)]
struct ReplicationContext {
    origin: Option<String>,
    changes: Vec<ReplicationChange>,
    ops: Vec<ReplicationOp>,
}

impl ReplicationContext {
    fn capture(
        &mut self,
        collection: &str,
        op: &str,
        id: &str,
        before: Option<&Value>,
        after: Option<&Value>,
    ) {
        if self.origin.is_none() {
            return;
        }
        let change = self.changes.len();
        self.changes.push(ReplicationChange {
            collection: collection.to_string(),
            op: op.to_string(),
            id: id.to_string(),
            before: before.cloned(),
            after: after.cloned(),
            ttl_at: None,
        });
        self.ops.push(ReplicationOp::Document { change });
    }

    fn capture_op(&mut self, op: ReplicationOp) {
        if self.origin.is_some() {
            self.ops.push(op);
        }
    }

    fn capture_event(&mut self, event: &Value) {
        if self.origin.is_some() {
            self.ops
                .push(ReplicationOp::EventAppend { doc: event.clone() });
        }
    }

    fn capture_sql_changes(&mut self, start: usize) {
        for change in start..self.changes.len() {
            self.ops.push(ReplicationOp::Document { change });
        }
    }
}

pub(crate) fn replication_origin() -> Option<String> {
    static ORIGIN: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    ORIGIN
        .get_or_init(|| {
            let enabled = std::env::var("NONODB_REPLICATION_ENABLED")
                .ok()
                .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"));
            if !enabled && !crate::wal::enabled() {
                return None;
            }
            Some(
                std::env::var("NONODB_REPLICATION_ORIGIN")
                    .or_else(|_| std::env::var("NONODB_NODE_ID"))
                    .unwrap_or_else(|_| "local".to_string()),
            )
        })
        .clone()
}

fn replication_enabled() -> bool {
    replication_origin().is_some()
}

thread_local! {
    /// SQL writes reach the daemon through the core observer rather than the
    /// writer's direct emit_event path. This buffer merges them into the same
    /// replication transaction as the surrounding writer batch.
    static SQL_REPLICATION_CHANGES: RefCell<Vec<ReplicationChange>> =
        const { RefCell::new(Vec::new()) };
    static OUTBOX_REPLICATION_EVENTS: RefCell<Vec<Value>> = const { RefCell::new(Vec::new()) };
}

pub(crate) fn capture_sql_replication(
    collection: &str,
    op: &str,
    id: &str,
    before: Option<&Value>,
    after: Option<&Value>,
) {
    if !replication_enabled() {
        return;
    }
    SQL_REPLICATION_CHANGES.with(|slot| {
        slot.borrow_mut().push(ReplicationChange {
            collection: collection.to_string(),
            op: op.to_string(),
            id: id.to_string(),
            before: before.cloned(),
            after: after.cloned(),
            ttl_at: None,
        });
    });
}

fn take_sql_replication_changes() -> Vec<ReplicationChange> {
    SQL_REPLICATION_CHANGES.with(|slot| std::mem::take(&mut *slot.borrow_mut()))
}

pub(crate) fn capture_outbox_event(event: &Value) {
    OUTBOX_REPLICATION_EVENTS.with(|slot| slot.borrow_mut().push(event.clone()));
}

fn take_outbox_events() -> Vec<Value> {
    OUTBOX_REPLICATION_EVENTS.with(|slot| std::mem::take(&mut *slot.borrow_mut()))
}
fn env_micros(name: &str, default_us: u64) -> Duration {
    Duration::from_micros(
        std::env::var(name)
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(default_us),
    )
}

fn window_config() -> (Duration, Duration, Duration, Duration) {
    let base = env_micros("NONODB_WRITER_WINDOW_US", 1000);
    let max = env_micros("NONODB_WRITER_WINDOW_MAX_US", 5000).max(base);
    let idle = env_micros("NONODB_WRITER_WINDOW_IDLE_US", 100).min(base);
    let pressure = env_micros("NONODB_WRITER_WINDOW_PRESSURE_US", 3000)
        .max(base)
        .min(max);
    (idle, base, pressure, max)
}
/// Commits that returned without an explicit `force_sync`.
///
/// The count lives on the [`Store`] it belongs to. A process-global counter was
/// wrong with more than one database: the syncer of database A could drain the
/// obligation of database B, and B would then skip its `force_sync` and keep
/// `relaxed` commits in the page cache until some later write happened.
fn note_unsynced(store: &Store) {
    store.note_unsynced();
}

pub struct WriteJob {
    pub req: WriteReq,
    pub resp: oneshot::Sender<Result<Value, ApiError>>,
    /// This operation alone in the transaction (e.g. a long auto-index backfill).
    pub isolated: bool,
    /// Requested durability. A group commit uses the strictest mode in the batch.
    pub durability: Durability,
}

/// The typed denial every write path returns on a node that may not accept
/// writes: a replica, a standby, or a primary whose quorum lease expired. The
/// single-store writer queue and the sharded dispatch path share this
/// constructor so a blocked write always has the same `read_only` 403 shape.
pub(crate) fn write_blocked() -> ApiError {
    ApiError::new(
        "read_only",
        "replica is read-only; promote this node before accepting writes",
    )
}

/// Writer thread loop. Ends when the channel is closed.
pub fn run(
    store: Arc<Store>,
    rx: Receiver<WriteJob>,
    cache: Arc<QueryCache>,
    quota: Arc<Quota>,
    stop: Arc<std::sync::atomic::AtomicBool>,
) {
    let (idle_window, base_window, pressure_window, max_window) = window_config();
    loop {
        let first = match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(job) => job,
            Err(RecvTimeoutError::Timeout) => {
                if stop.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
                continue;
            }
            Err(RecvTimeoutError::Disconnected) => break,
        };
        let mut jobs = vec![first];
        // Adaptive window: use the fast path when no other writes are queued,
        // grow with queue pressure, and use the base window for a small
        // backlog. QUEUE_LEN still includes the job we just received; only the
        // remainder is useful for choosing the window.
        let pending = metrics::QUEUE_LEN
            .load(std::sync::atomic::Ordering::Relaxed)
            .saturating_sub(1);
        let (window, window_counter) = if pending >= 256 {
            (max_window, &metrics::WRITER_MAX_WINDOWS)
        } else if pending >= 64 {
            (pressure_window, &metrics::WRITER_PRESSURE_WINDOWS)
        } else if pending == 0 {
            (idle_window, &metrics::WRITER_IDLE_WINDOWS)
        } else {
            (base_window, &metrics::WRITER_BASE_WINDOWS)
        };
        metrics::inc(window_counter);
        metrics::add(&metrics::WRITER_WINDOW_NS_TOTAL, window.as_nanos() as u64);
        metrics::set(&metrics::WRITER_WINDOW_US, window.as_micros() as u64);
        let deadline = Instant::now() + window;

        while jobs.len() < MAX_BATCH {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            match rx.recv_timeout(deadline - now) {
                Ok(job) => jobs.push(job),
                Err(RecvTimeoutError::Timeout) | Err(RecvTimeoutError::Disconnected) => break,
            }
        }

        metrics::set(&metrics::WRITER_LAST_BATCH_SIZE, jobs.len() as u64);
        metrics::inc(&metrics::WRITER_BUSY);
        run_batch(&store, &cache, &quota, jobs);
        metrics::sub(&metrics::WRITER_BUSY, 1);
    }
}

fn capture_replicated_ttls(
    store: &Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    changes: &mut [ReplicationChange],
) {
    for change in changes {
        change.ttl_at = None;
        if change.op == "delete" {
            continue;
        }
        let Ok(collection) = store.collection_in(wtxn, &change.collection) else {
            continue;
        };
        change.ttl_at = collection.ttl_expiry_in(&*wtxn, &change.id).ok().flatten();
    }
}

fn run_batch(store: &Store, cache: &QueryCache, quota: &Quota, jobs: Vec<WriteJob>) {
    metrics::sub(&metrics::QUEUE_LEN, jobs.len() as u64);
    if crate::wal::is_full(store) {
        let err = ApiError {
            code: "wal_full".to_string(),
            message: "PITR WAL has reached its hard limit; wait for snapshot retention to prune covered segments".to_string(),
            details: None,
            };
        for job in jobs {
            let _ = job.resp.send(Err(err.clone()));
        }
        return;
    }
    if !crate::replicator::writable() {
        let err = write_blocked();
        for job in jobs {
            let _ = job.resp.send(Err(err.clone()));
        }
        return;
    }
    let requests: Vec<&WriteReq> = jobs.iter().map(|job| &job.req).collect();
    if let Err(err) = quota.check_write(store, &requests) {
        for job in jobs {
            let _ = job.resp.send(Err(err.clone()));
        }
        return;
    }
    // An atomic `write_batch` cannot share a transaction with other
    // requests: one failed operation must roll back the whole batch, not
    // the other writes in the group. That is why such a group is run job by job.
    if jobs.iter().any(|j| j.req.is_atomic() || j.isolated) {
        for job in jobs {
            run_single(store, cache, quota, job);
        }
        return;
    }
    metrics::inc(&metrics::WRITE_BATCHES);
    let sync = jobs.iter().any(|job| job.durability == Durability::Full);
    let mut wtxn = match store.write_txn_unsynced() {
        Ok(wtxn) => wtxn,
        Err(e) => {
            let err = ApiError::from(e);
            for job in jobs {
                let _ = job.resp.send(Err(err.clone()));
            }
            return;
        }
    };

    let mut replication = ReplicationContext {
        origin: replication_origin(),
        changes: Vec::new(),
        ops: Vec::new(),
    };
    let _ = take_sql_replication_changes();
    let mut results = Vec::with_capacity(jobs.len());
    for job in &jobs {
        results.push(execute(store, &mut wtxn, &job.req, &mut replication));
    }
    let sql_start = replication.changes.len();
    replication.changes.extend(take_sql_replication_changes());
    replication.capture_sql_changes(sql_start);
    for event in take_outbox_events() {
        replication.capture_event(&event);
    }
    if let Some(origin) = &replication.origin {
        if !replication.changes.is_empty() || !replication.ops.is_empty() {
            capture_replicated_ttls(store, &mut wtxn, &mut replication.changes);
            if let Err(error) = store.append_replication_txn_ops_with_epoch_in(
                &mut wtxn,
                origin,
                crate::replicator::epoch(),
                replication.changes,
                replication.ops,
            ) {
                drop(wtxn);
                live::discard_pending();
                let err = ApiError::from(error);
                for job in jobs {
                    let _ = job.resp.send(Err(err.clone()));
                }
                return;
            }
        }
    }

    let started = Instant::now();
    match wtxn.commit_unsynced() {
        Ok(()) => {
            if sync {
                if let Err(e) = store.force_sync() {
                    // The transaction is committed and visible; only durability
                    // failed. Invalidate reads and dispatch live events anyway.
                    cache.invalidate();
                    live::after_commit(store);
                    let err = ApiError::from(e);
                    for job in jobs {
                        let _ = job.resp.send(Err(err.clone()));
                    }
                    return;
                }
            }
            metrics::add(&metrics::COMMIT_NS, started.elapsed().as_nanos() as u64);
            if !sync {
                note_unsynced(store);
            }
            cache.invalidate();
            live::after_commit(store);
            for (job, res) in jobs.into_iter().zip(results) {
                let _ = job.resp.send(res);
            }
        }
        Err(e) => {
            metrics::add(&metrics::COMMIT_NS, started.elapsed().as_nanos() as u64);
            live::discard_pending();
            let err = ApiError::from(nonodb_core::Error::from(e));
            for job in jobs {
                let _ = job.resp.send(Err(err.clone()));
            }
        }
    }
}

fn run_single(store: &Store, cache: &QueryCache, quota: &Quota, job: WriteJob) {
    metrics::inc(&metrics::WRITE_BATCHES);
    // An atomic/isolated group runs job by job, outside `run_batch`, so the
    // lease/role gate has to be repeated here or an atomic batch would still be
    // accepted by a zombie primary.
    if !crate::replicator::writable() {
        let _ = job.resp.send(Err(write_blocked()));
        return;
    }
    if crate::wal::is_full(store) {
        let _ = job.resp.send(Err(ApiError {
            code: "wal_full".to_string(),
            message: "PITR WAL has reached its hard limit; wait for snapshot retention to prune covered segments".to_string(),
            details: None,
            }));
        return;
    }
    if let Err(err) = quota.check_write(store, &[&job.req]) {
        let _ = job.resp.send(Err(err));
        return;
    }
    let sync = job.durability == Durability::Full;
    let mut wtxn = match store.write_txn_unsynced() {
        Ok(wtxn) => wtxn,
        Err(e) => {
            let _ = job.resp.send(Err(ApiError::from(e)));
            return;
        }
    };
    let mut replication = ReplicationContext {
        origin: replication_origin(),
        changes: Vec::new(),
        ops: Vec::new(),
    };
    let _ = take_sql_replication_changes();
    let started = Instant::now();
    match execute(store, &mut wtxn, &job.req, &mut replication) {
        Ok(value) => {
            let sql_start = replication.changes.len();
            replication.changes.extend(take_sql_replication_changes());
            replication.capture_sql_changes(sql_start);
            for event in take_outbox_events() {
                replication.capture_event(&event);
            }
            if let Some(origin) = &replication.origin {
                if !replication.changes.is_empty() || !replication.ops.is_empty() {
                    capture_replicated_ttls(store, &mut wtxn, &mut replication.changes);
                    if let Err(error) = store.append_replication_txn_ops_with_epoch_in(
                        &mut wtxn,
                        origin,
                        crate::replicator::epoch(),
                        replication.changes,
                        replication.ops,
                    ) {
                        drop(wtxn);
                        live::discard_pending();
                        let _ = job.resp.send(Err(ApiError::from(error)));
                        return;
                    }
                }
            }
            match wtxn.commit_unsynced() {
                Ok(()) => {
                    if sync {
                        if let Err(e) = store.force_sync() {
                            cache.invalidate();
                            live::after_commit(store);
                            let _ = job.resp.send(Err(ApiError::from(e)));
                            return;
                        }
                    }
                    metrics::add(&metrics::COMMIT_NS, started.elapsed().as_nanos() as u64);
                    if !sync {
                        note_unsynced(store);
                    }
                    cache.invalidate();
                    live::after_commit(store);
                    let _ = job.resp.send(Ok(value));
                }
                Err(e) => {
                    metrics::add(&metrics::COMMIT_NS, started.elapsed().as_nanos() as u64);
                    live::discard_pending();
                    let _ = job
                        .resp
                        .send(Err(ApiError::from(nonodb_core::Error::from(e))));
                }
            }
        }
        Err(e) => {
            // Drop `wtxn` = abort; for `WriteReq::Batch` this guarantees
            // all-or-nothing.
            let _ = take_sql_replication_changes();
            drop(wtxn);
            live::discard_pending();
            let _ = job.resp.send(Err(e));
        }
    }
}

fn write_collection<'a>(
    store: &'a Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    coll: &str,
    vault: Option<&crate::protocol::VaultAuth>,
) -> Result<Collection<'a>, ApiError> {
    if vault.is_some() {
        match store.collection_profile_in_rw(wtxn, coll)? {
            Some(nonodb_core::CollectionProfile::Vault) => {}
            Some(_) => return Err(vault::key_unexpected().into()),
            None => return Err(vault::not_a_vault_collection().into()),
        }
    } else {
        create_missing_as_columnar(store, wtxn, coll)?;
    }
    let c = store.collection_in(wtxn, coll)?;
    if c.profile().is_field_vault() {
        let auth = vault.ok_or_else(vault::key_required)?;
        return Ok(c.with_field_vault(auth.key.clone(), &auth.tenant, &auth.kid)?);
    }
    Ok(c)
}

/// Creates a collection that a write implicitly references.
///
/// Insert/upsert on a missing collection has always materialised one. Public
/// write paths now materialise the columnar default in this one LMDB
/// environment instead of a new `standard` collection (owner decision).
fn create_missing_as_columnar(
    store: &Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    coll: &str,
) -> Result<(), ApiError> {
    if store.collection_profile_in_rw(wtxn, coll)?.is_none() {
        store.create_collection_in(wtxn, coll, nonodb_core::CollectionProfile::Columnar)?;
    }
    Ok(())
}

fn standard_collection<'a>(
    store: &'a Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    coll: &str,
) -> Result<Collection<'a>, ApiError> {
    write_collection(store, wtxn, coll, None)
}

fn policy_collection<'a>(
    store: &'a Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    coll: &str,
) -> Result<Collection<'a>, ApiError> {
    create_missing_as_columnar(store, wtxn, coll)?;
    Ok(store.collection_in(wtxn, coll)?)
}

fn timeseries_rows(
    store: &Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    coll: &str,
    settings: &nonodb_core::timeseries::Settings,
) -> Result<u64, ApiError> {
    Ok(nonodb_core::timeseries::stats(&*wtxn, store.env(), coll, settings)?.rows)
}

fn event_config(
    store: &Store,
    wtxn: &nonodb_core::heed::RwTxn<'_>,
    coll: &str,
) -> Result<Option<events::EventConfig>, ApiError> {
    if coll == events::EVENTS_COLLECTION {
        return if replication_enabled() {
            Ok(Some(events::EventConfig::default()))
        } else {
            Ok(None)
        };
    }
    let config = store.collection_events_in_rw(wtxn, coll)?;
    if config.active()
        || store.has_subscriptions_in_rw(wtxn, coll)?
        || live::registry().has_coll(store.id(), coll)
        || replication_enabled()
    {
        Ok(Some(config))
    } else {
        Ok(None)
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_event(
    store: &Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    coll: &str,
    op: &str,
    id: &str,
    before: Option<&Value>,
    after: Option<&Value>,
    config: &events::EventConfig,
    replication: &mut ReplicationContext,
) -> Result<(), ApiError> {
    let target = store.collection_in(wtxn, coll)?;
    // The writer never evaluates a subscription. Rules are logical metadata and
    // a separate worker consumes the outbox below; the write transaction only
    // appends the normal change event.
    live::collect_pending(&target, &*wtxn, coll, op, id, before, after)?;
    replication.capture(coll, op, id, before, after);
    let Some(event) = events::change_event(coll, op, id, before, after, config) else {
        return Ok(());
    };
    target.append_outbox_event(wtxn, event)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn emit_by_id(
    store: &Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    target: &Collection<'_>,
    coll: &str,
    op: &str,
    id: &str,
    before: Option<&Value>,
    config: &events::EventConfig,
    replication: &mut ReplicationContext,
) -> Result<(), ApiError> {
    let after =
        target.find_one_stored_in(&*wtxn, &json!({ "_id": id::value_from_key(id) }), None)?;
    emit_event(
        store,
        wtxn,
        coll,
        op,
        id,
        before,
        after.as_ref(),
        config,
        replication,
    )
}

/// Builds the export documents of a completed graph-analytics job.
///
/// Shared by the single-store writer and the sharded export path so a job
/// exported into a logical (sharded) collection writes the identical rows.
pub(crate) fn export_documents(kind: &str, result: &Value) -> Result<Vec<Value>, ApiError> {
    let mut docs = Vec::new();
    match kind {
        "connected_components" => {
            for component in result["components"].as_array().into_iter().flatten() {
                for node in component["nodes"].as_array().into_iter().flatten() {
                    let Some(node_id) = node.as_str() else {
                        return Err(ApiError {
                            code: "invalid_query".into(),
                            message: "analytic result node id is not a string".into(),

                            details: None,
                        });
                    };
                    docs.push(json!({
                        "_id": format!("connected_components:{node_id}"),
                        "kind": kind,
                        "node_id": node_id,
                        "component_id": component["id"].clone(),
                        "size": component["size"].clone(),
                    }));
                }
            }
        }
        "degree_distribution" => {
            for item in result["items"].as_array().into_iter().flatten() {
                let degree = item["degree"].as_u64().unwrap_or(0);
                docs.push(json!({
                    "_id": format!("degree_distribution:{degree}"),
                    "kind": kind,
                    "degree": item["degree"].clone(),
                    "count": item["count"].clone(),
                }));
            }
        }
        _ => {
            for item in result["items"].as_array().into_iter().flatten() {
                let Some(id) = item["id"].as_str() else {
                    return Err(ApiError {
                        code: "invalid_query".into(),
                        message: "analytic result item id is not a string".into(),

                        details: None,
                    });
                };
                let mut doc = item.as_object().cloned().unwrap_or_default();
                doc.insert("_id".into(), json!(format!("{kind}:{id}")));
                doc.insert("kind".into(), json!(kind));
                doc.insert("node_id".into(), json!(id));
                docs.push(Value::Object(doc));
            }
        }
    }
    Ok(docs)
}

#[allow(clippy::too_many_arguments)]
fn insert_export_doc(
    store: &Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    c: &Collection<'_>,
    coll: &str,
    config: Option<&events::EventConfig>,
    replication: &mut ReplicationContext,
    doc: Value,
) -> Result<(), ApiError> {
    let id = c.insert_one_txn(wtxn, doc)?;
    if let Some(config) = config {
        emit_by_id(
            store,
            wtxn,
            c,
            coll,
            "insert",
            &id,
            None,
            config,
            replication,
        )?;
    }
    Ok(())
}

fn aggregate_target<'a>(
    store: &'a Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    target: &str,
) -> Result<Collection<'a>, ApiError> {
    if target == events::EVENTS_COLLECTION {
        return Err(ApiError {
            code: "invalid_query".into(),
            message: "$out/$merge cannot write to the internal `_events` collection".into(),

            details: None,
        });
    }
    standard_collection(store, wtxn, target)
}

fn merge_needs_unique_index(
    target: &Collection<'_>,
    wtxn: &nonodb_core::heed::RwTxn<'_>,
    on: &[String],
) -> Result<(), ApiError> {
    if on.len() == 1 && on[0] == "_id" {
        return Ok(());
    }
    let defs = target.index_defs_in(wtxn)?;
    let found = defs
        .iter()
        .any(|def| def.unique && def.current_format() && def.effective_fields() == on);
    if found {
        Ok(())
    } else {
        Err(ApiError {
            code: "invalid_query".into(),
            message: format!(
                "$merge requires a unique index on the `on` fields: {}",
                on.join(", ")
            ),

            details: None,
        })
    }
}

fn merge_filter(doc: &Value, on: &[String]) -> Result<Value, ApiError> {
    let mut filter = serde_json::Map::new();
    for field in on {
        filter.insert(
            field.clone(),
            nonodb_core::query::path::get(doc, field)
                .cloned()
                .unwrap_or(Value::Null),
        );
    }
    Ok(Value::Object(filter))
}

#[allow(clippy::too_many_arguments)]
fn aggregate_out(
    store: &Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    spec: &nonodb_core::aggregate::AggregateWriteSpec,
    docs: Vec<Value>,
    replication: &mut ReplicationContext,
) -> Result<Value, ApiError> {
    let target = aggregate_target(store, wtxn, &spec.target)?;
    let config = event_config(store, wtxn, &spec.target)?;
    let before = target.find_in(
        &*wtxn,
        &FindQuery {
            filter: json!({}),
            projection: None,
            sort: Vec::new(),
            skip: 0,
            limit: None,
            comment: None,
            max_time_ms: None,
            hint: None,
        },
    )?;
    target.delete_txn(wtxn, &json!({}), true)?;
    if let Some(config) = &config {
        for doc in &before {
            let id = id::key_from_document(doc).ok_or_else(|| ApiError {
                code: "invalid_id".into(),
                message: "document has no valid _id".into(),

                details: None,
            })?;
            emit_event(
                store,
                wtxn,
                &spec.target,
                "delete",
                &id,
                Some(doc),
                None,
                config,
                replication,
            )?;
        }
    }
    let mut inserted = 0usize;
    for doc in docs {
        let id = target.insert_one_txn(wtxn, doc)?;
        if let Some(config) = &config {
            emit_by_id(
                store,
                wtxn,
                &target,
                &spec.target,
                "insert",
                &id,
                None,
                config,
                replication,
            )?;
        }
        inserted += 1;
    }
    Ok(json!({
        "results": [],
        "target": spec.target,
        "deleted": before.len(),
        "inserted": inserted,
    }))
}

fn merge_when_matched_pipeline(
    existing: &Value,
    incoming: &Value,
    stages: &[Value],
    expressions: &[(String, Value)],
) -> Result<Value, ApiError> {
    let mut vars = BTreeMap::new();
    for (name, expression) in expressions {
        let value = nonodb_core::aggregate::eval_expression(incoming, expression, &vars)?;
        vars.insert(name.clone(), value);
    }
    vars.insert("new".to_string(), incoming.clone());
    let mut out = nonodb_core::aggregate::run_with_vars(vec![existing.clone()], stages, 1, &vars)?;
    if out.len() != 1 {
        return Err(ApiError {
            code: "invalid_query".into(),
            message: "$merge whenMatched pipeline must produce exactly one document".into(),

            details: None,
        });
    }
    let replacement = out.pop().expect("checked length");
    if !replacement.is_object() {
        return Err(ApiError {
            code: "invalid_query".into(),
            message: "$merge whenMatched pipeline must produce an object".into(),

            details: None,
        });
    }
    Ok(replacement)
}

#[allow(clippy::too_many_arguments)]
fn aggregate_merge(
    store: &Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    spec: &nonodb_core::aggregate::AggregateWriteSpec,
    docs: Vec<Value>,
    replication: &mut ReplicationContext,
) -> Result<Value, ApiError> {
    let target = aggregate_target(store, wtxn, &spec.target)?;
    merge_needs_unique_index(&target, &*wtxn, &spec.on)?;
    let config = event_config(store, wtxn, &spec.target)?;
    let mut matched = 0usize;
    let mut modified = 0usize;
    let mut inserted = 0usize;
    let mut skipped = 0usize;
    for doc in docs {
        let Some(obj) = doc.as_object() else {
            return Err(ApiError {
                code: "invalid_query".into(),
                message: "$merge inputs must be objects".into(),

                details: None,
            });
        };
        let filter = merge_filter(&doc, &spec.on)?;
        let existing = target.find_one_in(&*wtxn, &filter, None)?;
        if let Some(existing) = existing {
            matched += 1;
            let id = id::key_from_document(&existing).ok_or_else(|| ApiError {
                code: "invalid_id".into(),
                message: "document has no valid _id".into(),

                details: None,
            })?;
            let existing_id = existing.get("_id").cloned().ok_or_else(|| ApiError {
                code: "invalid_id".into(),
                message: "document has no valid _id".into(),

                details: None,
            })?;
            if let Some(result_id) = obj.get("_id") {
                if id::key_from_value(result_id).as_deref() != Some(id.as_str()) {
                    return Err(ApiError {
                        code: "invalid_query".into(),
                        message: "$merge cannot change an existing document `_id`".into(),

                        details: None,
                    });
                }
            }
            match &spec.when_matched {
                nonodb_core::aggregate::MergeWhenMatched::KeepExisting => {
                    skipped += 1;
                }
                nonodb_core::aggregate::MergeWhenMatched::Fail => {
                    return Err(ApiError {
                        code: "invalid_query".into(),
                        message: "$merge matched an existing document and whenMatched is `fail`"
                            .into(),

                        details: None,
                    });
                }
                nonodb_core::aggregate::MergeWhenMatched::Replace => {
                    let mut replacement = doc.clone();
                    replacement
                        .as_object_mut()
                        .expect("object checked above")
                        .insert("_id".to_string(), existing_id.clone());
                    let update = json!([{"$replaceWith": replacement}]);
                    let out = target.update_opts_txn_filtered(
                        wtxn,
                        &json!({"_id": existing_id}),
                        &update,
                        false,
                        false,
                        &[],
                    )?;
                    modified += out.modified;
                    if let Some(config) = &config {
                        emit_by_id(
                            store,
                            wtxn,
                            &target,
                            &spec.target,
                            "update",
                            &id,
                            Some(&existing),
                            config,
                            replication,
                        )?;
                    }
                }
                nonodb_core::aggregate::MergeWhenMatched::Pipeline(stages) => {
                    let mut replacement =
                        merge_when_matched_pipeline(&existing, &doc, stages, &spec.let_vars)?;
                    let replacement_id = replacement.get("_id");
                    if let Some(result_id) = replacement_id {
                        if id::key_from_value(result_id).as_deref() != Some(id.as_str()) {
                            return Err(ApiError {
                                code: "invalid_query".into(),
                                message: "$merge cannot change an existing document `_id`".into(),

                                details: None,
                            });
                        }
                    } else {
                        replacement
                            .as_object_mut()
                            .expect("pipeline output is an object")
                            .insert("_id".to_string(), existing_id.clone());
                    }
                    let update = json!([{"$replaceWith": replacement}]);
                    let out = target.update_opts_txn_filtered(
                        wtxn,
                        &json!({"_id": existing_id}),
                        &update,
                        false,
                        false,
                        &[],
                    )?;
                    modified += out.modified;
                    if let Some(config) = &config {
                        emit_by_id(
                            store,
                            wtxn,
                            &target,
                            &spec.target,
                            "update",
                            &id,
                            Some(&existing),
                            config,
                            replication,
                        )?;
                    }
                }
                nonodb_core::aggregate::MergeWhenMatched::Merge => {
                    let mut merged = existing.clone();
                    let merged_obj = merged
                        .as_object_mut()
                        .expect("existing document is an object");
                    for (key, value) in obj {
                        if key != "_id" {
                            merged_obj.insert(key.clone(), value.clone());
                        }
                    }
                    let update = json!([{"$replaceWith": merged}]);
                    let out = target.update_opts_txn_filtered(
                        wtxn,
                        &json!({"_id": existing_id}),
                        &update,
                        false,
                        false,
                        &[],
                    )?;
                    modified += out.modified;
                    if let Some(config) = &config {
                        emit_by_id(
                            store,
                            wtxn,
                            &target,
                            &spec.target,
                            "update",
                            &id,
                            Some(&existing),
                            config,
                            replication,
                        )?;
                    }
                }
            }
        } else {
            match spec.when_not_matched {
                nonodb_core::aggregate::MergeWhenNotMatched::Discard => skipped += 1,
                nonodb_core::aggregate::MergeWhenNotMatched::Fail => {
                    return Err(ApiError {
                        code: "invalid_query".into(),
                        message: "$merge found no matching document and whenNotMatched is `fail`"
                            .into(),

                        details: None,
                    });
                }
                nonodb_core::aggregate::MergeWhenNotMatched::Insert => {
                    let id = target.insert_one_txn(wtxn, doc)?;
                    if let Some(config) = &config {
                        emit_by_id(
                            store,
                            wtxn,
                            &target,
                            &spec.target,
                            "insert",
                            &id,
                            None,
                            config,
                            replication,
                        )?;
                    }
                    inserted += 1;
                }
            }
        }
    }
    Ok(json!({
        "results": [],
        "target": spec.target,
        "matched": matched,
        "modified": modified,
        "inserted": inserted,
        "skipped": skipped,
    }))
}

fn aggregate_write(
    store: &Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    coll: &str,
    pipeline: &[Value],
    max_time_ms: Option<u64>,
    database: &str,
    replication: &mut ReplicationContext,
) -> Result<Value, ApiError> {
    let spec = nonodb_core::aggregate::write_stage_spec(pipeline)?.ok_or_else(|| ApiError {
        code: "invalid_query".into(),
        message: "aggregation has no write stage".into(),

        details: None,
    })?;
    if let Some(target_database) = &spec.database {
        if target_database != database {
            return Err(ApiError {
                code: "invalid_query".into(),
                message: "cross-database $out/$merge is not supported".into(),

                details: None,
            });
        }
    }
    let docs = match store.collection_at(&*wtxn, coll)? {
        Some(source) => source.aggregate_in_with_options(
            &*wtxn,
            &pipeline[..pipeline.len() - 1],
            max_time_ms,
        )?,
        None => Vec::new(),
    };
    match spec.kind {
        nonodb_core::aggregate::AggregateWriteKind::Out => {
            aggregate_out(store, wtxn, &spec, docs, replication)
        }
        nonodb_core::aggregate::AggregateWriteKind::Merge => {
            aggregate_merge(store, wtxn, &spec, docs, replication)
        }
    }
}

fn create_field_vault_indexes(
    c: &Collection<'_>,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    policy: &nonodb_core::field_vault::Policy,
) -> Result<(), ApiError> {
    let mut specs = Vec::new();
    for (name, field) in &policy.fields {
        let wanted = if field.encrypted {
            field.search == nonodb_core::field_vault::SearchMode::Equality
                && (field.index || field.unique)
        } else {
            field.index || field.unique
        };
        if wanted {
            specs.push(nonodb_core::IndexSpec {
                fields: vec![name.clone()],
                name: String::new(),
                directions: Vec::new(),
                unique: field.unique,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            });
        }
    }
    if !specs.is_empty() {
        c.create_indexes_txn(wtxn, &specs)?;
    }
    Ok(())
}

/// Executes one write request atomically on an already-resolved store.
///
/// The daemon's one-shard sharded fast path uses this with the shard's own
/// `Store`, so `write_batch`, upsert and unique indexes keep one LMDB
/// transaction exactly like plain columnar. It deliberately does not join the
/// per-database writer queue: sharded data already lives outside that
/// environment, and caller-side validation has run before this point.
///
/// A sharded write bypasses the root writer queue, so the shard's own
/// replication log is appended inside the same transaction. Without it a
/// replica replays every routed insert but misses the writes that take the
/// one-shard atomic path (updates, atomic batches), which silently diverges the
/// shard-replicated graph adjacency.
pub(crate) fn execute_atomic_on_store_with_replication(
    store: &Store,
    req: &WriteReq,
    origin: Option<&str>,
    epoch: u64,
) -> Result<Value, ApiError> {
    let mut replication = ReplicationContext {
        origin: origin.map(str::to_string),
        changes: Vec::new(),
        ops: Vec::new(),
    };
    let mut wtxn = store.write_txn()?;
    match execute(store, &mut wtxn, req, &mut replication) {
        Ok(value) => {
            if let Some(origin) = origin {
                // Only the changes this call captured: the SQL change buffer and
                // the outbox belong to the root writer/drain paths. Draining
                // them here would attribute a routed insert's staged event to
                // this shard transaction and replay it as a second document
                // write on the replica (`duplicate key`).
                if !replication.changes.is_empty() || !replication.ops.is_empty() {
                    capture_replicated_ttls(store, &mut wtxn, &mut replication.changes);
                    if let Err(error) = store.append_replication_txn_ops_with_epoch_in(
                        &mut wtxn,
                        origin,
                        epoch,
                        replication.changes,
                        replication.ops,
                    ) {
                        drop(wtxn);
                        live::discard_pending();
                        return Err(ApiError::from(error));
                    }
                }
            }
            match wtxn.commit() {
                Ok(()) => {
                    live::after_commit(store);
                    Ok(value)
                }
                Err(error) => {
                    live::discard_pending();
                    Err(ApiError::from(nonodb_core::Error::from(error)))
                }
            }
        }
        Err(error) => {
            drop(wtxn);
            live::discard_pending();
            Err(error)
        }
    }
}

fn execute(
    store: &Store,
    wtxn: &mut nonodb_core::heed::RwTxn<'_>,
    req: &WriteReq,
    replication: &mut ReplicationContext,
) -> Result<Value, ApiError> {
    match req {
        WriteReq::RotateVaultKey {
            coll,
            dry_run,
            vault,
        } => {
            let auth = vault.as_ref().ok_or_else(vault::key_required)?;
            let c = write_collection(store, wtxn, coll, vault.as_ref())?;
            if !c.profile().is_field_vault() {
                return Err(vault::not_a_vault_collection().into());
            }
            let (Some(old_key), Some(old_key_id)) = (&auth.old_key, &auth.old_kid) else {
                return Err(ApiError {
                    code: "vault_key_required".into(),
                    message: "rotate_vault_key requires `old,new` pairs in X-NonoDB-Key-Id and X-NonoDB-Key"
                        .into(),
                    details: None,
                });
            };
            let old = nonodb_core::field_vault::Context::new(
                old_key.clone(),
                auth.tenant.clone(),
                old_key_id.clone(),
            )?;
            let new = nonodb_core::field_vault::Context::new(
                auth.key.clone(),
                auth.tenant.clone(),
                auth.kid.clone(),
            )?;
            let rotated = c.reencrypt_field_vault_txn(wtxn, &old, &new, *dry_run)?;
            if *dry_run {
                return Ok(json!({
                    "rotated": 0,
                    "documents": rotated,
                    "dry_run": true,
                    "old_key_id": old_key_id,
                    "new_key_id": auth.kid,
                }));
            }
            Ok(json!({
                "rotated": rotated,
                "documents": rotated,
                "dry_run": false,
                "old_key_id": old_key_id,
                "new_key_id": auth.kid,
            }))
        }
        WriteReq::CreateCollection {
            coll,
            profile,
            encryption,
            ttl_seconds,
            ttl_purge_history,
            timeseries,
            columnar,
        } => {
            let _c = store.create_collection_with_ttl_and_purge_in(
                wtxn,
                coll,
                *profile,
                *ttl_seconds,
                *ttl_purge_history,
            )?;
            if let Some(policy) = encryption {
                store.set_field_vault_policy_in(wtxn, coll, policy)?;
            }
            let c = store.collection_in(wtxn, coll)?;
            if let Some(policy) = encryption {
                create_field_vault_indexes(&c, wtxn, policy)?;
            }
            if let Some(settings) = timeseries {
                c.set_timeseries_settings_in(wtxn, settings)?;
                nonodb_core::timeseries::init_bucket_index(wtxn, store.env(), coll)?;
            }
            if let Some(settings) = columnar {
                c.set_columnar_settings_in(wtxn, settings)?;
            }
            replication.capture_op(ReplicationOp::CollectionCreate {
                name: coll.clone(),
                profile: profile.as_str().to_string(),
                ttl_seconds: *ttl_seconds,
                ttl_field: None,
                ttl_purge_history: *ttl_purge_history,
                timeseries: timeseries
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(nonodb_core::Error::from)?,
                columnar: columnar
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(nonodb_core::Error::from)?,
                field_vault_policy: encryption.clone(),
            });
            let ttl_seconds = c.ttl_default_seconds().or_else(|| {
                timeseries
                    .as_ref()
                    .and_then(|settings| settings.expire_after_seconds)
            });
            Ok(json!({
                "created": coll,
                "profile": profile.as_str(),
                "ttl_seconds": ttl_seconds,
                "purge_history": c.ttl_purge_history(),
            }))
        }
        WriteReq::DropCollection { coll } => {
            let dropped = store.drop_collection_in(wtxn, coll)?;
            replication.capture_op(ReplicationOp::CollectionDrop { name: coll.clone() });
            Ok(json!({"dropped": dropped, "coll": coll}))
        }
        WriteReq::SetCollectionTtl {
            coll,
            ttl_seconds,
            purge_history,
        } => {
            store.set_collection_ttl_with_purge_in(wtxn, coll, *ttl_seconds, *purge_history)?;
            replication.capture_op(ReplicationOp::CollectionTtl {
                coll: coll.clone(),
                ttl_seconds: *ttl_seconds,
                ttl_field: None,
                purge_history: *purge_history,
            });
            Ok(json!({
                "coll": coll,
                "ttl_seconds": ttl_seconds,
                "purge_history": purge_history,
            }))
        }
        WriteReq::SetCollectionColumnar { coll, settings } => {
            let c = write_collection(store, wtxn, coll, None)?;
            if !c.profile().is_columnar() {
                return Err(nonodb_core::Error::Query(format!(
                    "collection `{coll}` is not a columnar collection"
                ))
                .into());
            }
            settings.validate()?;
            c.set_columnar_settings_in(wtxn, settings)?;
            replication.capture_op(ReplicationOp::ColumnarSettings {
                coll: coll.clone(),
                settings: settings.clone(),
            });
            Ok(json!({
                "coll": coll,
                "columnar": settings,
            }))
        }
        WriteReq::SetCollectionTimeSeries { coll, settings } => {
            let c = write_collection(store, wtxn, coll, None)?;
            if !c.profile().is_timeseries() {
                return Err(nonodb_core::Error::Query(format!(
                    "collection `{coll}` is not a time-series collection"
                ))
                .into());
            }
            settings.validate()?;
            let current = c.timeseries_settings_in(&*wtxn)?.unwrap_or_default();
            let rows = timeseries_rows(store, wtxn, coll, &current)?;
            if rows > 0
                && (current.time_field != settings.time_field
                    || current.meta_field != settings.meta_field
                    || current.granularity != settings.granularity)
            {
                return Err(nonodb_core::Error::Query(
                    "time field, meta field, and granularity can only change on an empty time-series collection"
                        .into(),
                )
                .into());
            }
            c.set_timeseries_settings_in(wtxn, settings)?;
            nonodb_core::timeseries::ensure_bucket_index(wtxn, store.env(), coll)?;
            replication.capture_op(ReplicationOp::TimeSeriesSettings {
                coll: coll.clone(),
                settings: settings.clone(),
            });
            Ok(json!({
                "coll": coll,
                "timeseries": settings,
            }))
        }
        WriteReq::RetainTimeSeries { coll, before_ms } => {
            let report = store.retain_timeseries_in(wtxn, coll, *before_ms)?;
            let changed = report.dropped_buckets > 0
                || report.tombstoned_buckets > 0
                || report.dropped_rows > 0;
            if changed {
                replication.capture_op(ReplicationOp::TimeSeriesRetain {
                    coll: coll.clone(),
                    before_ms: *before_ms,
                });
            }
            Ok(json!({
                "coll": coll,
                "before_ms": before_ms,
                "report": report,
            }))
        }
        WriteReq::SetCollectionTtlAfter {
            coll,
            field,
            ttl_seconds,
            purge_history,
        } => {
            store.set_collection_ttl_after_in(wtxn, coll, field, *ttl_seconds, *purge_history)?;
            replication.capture_op(ReplicationOp::CollectionTtl {
                coll: coll.clone(),
                ttl_seconds: Some(*ttl_seconds),
                ttl_field: Some(field.clone()),
                purge_history: *purge_history,
            });
            Ok(json!({
                "coll": coll,
                "ttl_seconds": ttl_seconds,
                "ttl_field": field,
                "purge_history": purge_history,
            }))
        }
        WriteReq::BackfillCollectionTtl {
            coll,
            field,
            ttl_seconds,
            after,
            limit,
            dry_run,
        } => {
            let mut page = store.backfill_collection_ttl_in(
                wtxn,
                coll,
                field,
                *ttl_seconds,
                after.as_ref(),
                *limit,
                *dry_run,
            )?;
            let entries = std::mem::take(&mut page.entries);
            if !dry_run && !entries.is_empty() {
                replication.capture_op(ReplicationOp::TtlSet {
                    coll: coll.clone(),
                    entries,
                });
            }
            Ok(json!({
                "coll": coll,
                "field": field,
                "dry_run": dry_run,
                "result": page,
            }))
        }
        WriteReq::SetCollectionHistory { coll, max_versions } => {
            store.set_collection_history_in(wtxn, coll, *max_versions)?;
            replication.capture_op(ReplicationOp::CollectionHistory {
                coll: coll.clone(),
                max_versions: *max_versions,
            });
            Ok(json!({ "coll": coll, "max_versions": max_versions }))
        }
        WriteReq::SetCollectionEvents {
            coll,
            enabled,
            fields,
            ops,
            filter,
            include_before,
            include_after,
            projection,
        } => {
            let config = events::EventConfig {
                enabled: *enabled,
                fields: fields.clone(),
                ops: ops.clone(),
                filter: filter.clone(),
                include_before: *include_before,
                include_after: *include_after,
                projection: projection.clone(),
            };
            store.set_collection_events_in(wtxn, coll, &config)?;
            replication.capture_op(ReplicationOp::CollectionEvents {
                coll: coll.clone(),
                config: config.clone(),
            });
            Ok(json!({
                "coll": coll,
                "enabled": enabled,
                "fields": fields,
                "ops": ops,
                "filter": filter,
                "include_before": include_before,
                "include_after": include_after,
                "projection": projection,
            }))
        }
        WriteReq::CreateSubscription { coll, subscription } => {
            let out = store.create_subscription_in(wtxn, coll, subscription)?;
            replication.capture_op(ReplicationOp::SubscriptionUpsert {
                coll: coll.clone(),
                subscription: out.clone(),
            });
            Ok(serde_json::to_value(out).map_err(nonodb_core::Error::from)?)
        }
        WriteReq::RenewSubscription {
            coll,
            name,
            lease_seconds,
        } => {
            let out = store.renew_subscription_in(wtxn, coll, name, *lease_seconds)?;
            if let Some(subscription) = &out {
                replication.capture_op(ReplicationOp::SubscriptionUpsert {
                    coll: coll.clone(),
                    subscription: subscription.clone(),
                });
            }
            Ok(json!({ "subscription": out }))
        }
        WriteReq::CreateStream { coll, retention } => {
            let mut def = nonodb_core::streams::StreamDef::new(coll.clone(), coll.clone());
            def.retention = retention.clone();
            // Creating a stream on a collection that does not exist yet is a
            // normal bootstrap step; create it as a standard collection instead
            // of failing with "collection does not exist". A *sharded* logical
            // collection has no root LMDB sub-database by design: creating one
            // here would shadow the shards with an empty standard collection.
            if store.sharded_catalog_in(&*wtxn, coll)?.is_none()
                && store.collection_profile_in_rw(wtxn, coll)?.is_none()
            {
                store.create_collection_with_ttl_and_purge_in(
                    wtxn,
                    coll,
                    nonodb_core::vault::CollectionProfile::Standard,
                    None,
                    None,
                )?;
                // A replica applying this transaction starts without the
                // collection; create it first or `set_stream_in` fails there.
                replication.capture_op(ReplicationOp::CollectionCreate {
                    name: coll.clone(),
                    profile: "standard".into(),
                    ttl_seconds: None,
                    ttl_field: None,
                    ttl_purge_history: None,
                    timeseries: None,
                    columnar: None,
                    field_vault_policy: None,
                });
            }
            store.set_stream_in(wtxn, &def)?;
            replication.capture_op(ReplicationOp::StreamSet { def: def.clone() });
            Ok(serde_json::to_value(def).map_err(nonodb_core::Error::from)?)
        }
        WriteReq::DropStream { coll } => {
            let existed = store.drop_stream_in(wtxn, coll)?;
            if existed {
                replication.capture_op(ReplicationOp::StreamDrop { name: coll.clone() });
            }
            Ok(json!({ "dropped": existed }))
        }
        WriteReq::CreateStreamGroup {
            coll,
            group,
            start,
            max_attempts,
        } => {
            let out = store.create_stream_group_in(wtxn, coll, group, *start, *max_attempts)?;
            replication.capture_op(ReplicationOp::StreamGroupSet { group: out.clone() });
            Ok(serde_json::to_value(out).map_err(nonodb_core::Error::from)?)
        }
        WriteReq::ResetStreamGroup { coll, group, to } => {
            let out = store.reset_stream_group_in(wtxn, coll, group, *to)?;
            replication.capture_op(ReplicationOp::StreamGroupClear {
                stream: coll.clone(),
                group: group.clone(),
            });
            replication.capture_op(ReplicationOp::StreamGroupSet { group: out.clone() });
            Ok(serde_json::to_value(out).map_err(nonodb_core::Error::from)?)
        }
        WriteReq::PauseStreamGroup {
            coll,
            group,
            paused,
        } => {
            let out = store.set_stream_group_paused_in(wtxn, coll, group, *paused)?;
            replication.capture_op(ReplicationOp::StreamGroupSet { group: out.clone() });
            Ok(serde_json::to_value(out).map_err(nonodb_core::Error::from)?)
        }
        WriteReq::UpdateStreamGroup {
            coll,
            group,
            max_attempts,
        } => {
            let out = store.update_stream_group_in(wtxn, coll, group, *max_attempts)?;
            replication.capture_op(ReplicationOp::StreamGroupSet { group: out.clone() });
            Ok(serde_json::to_value(out).map_err(nonodb_core::Error::from)?)
        }
        WriteReq::SeekStreamGroup { coll, group, to } => {
            let out = store.seek_stream_group_in(wtxn, coll, group, *to)?;
            // Seeking drops the leases, so the replica must drop them too before
            // it takes the new position.
            replication.capture_op(ReplicationOp::StreamGroupClear {
                stream: coll.clone(),
                group: group.clone(),
            });
            replication.capture_op(ReplicationOp::StreamGroupSet { group: out.clone() });
            Ok(serde_json::to_value(out).map_err(nonodb_core::Error::from)?)
        }
        WriteReq::DeleteStreamGroup { coll, group } => {
            let deleted = store.delete_stream_group_in(wtxn, coll, group)?;
            if deleted {
                replication.capture_op(ReplicationOp::StreamGroupDelete {
                    stream: coll.clone(),
                    group: group.clone(),
                });
            }
            Ok(json!({ "deleted": deleted }))
        }
        WriteReq::CommitStreamGroup {
            coll,
            group,
            seq,
            lease_id,
        } => {
            let lease_id = lease_id.clone().unwrap_or_default();
            let lease = store.ack_stream_lease_in(wtxn, coll, group, &lease_id, *seq)?;
            let out = store
                .stream_group_in_rw(wtxn, coll, group)?
                .ok_or_else(|| nonodb_core::Error::Query("stream group vanished".into()))?;
            replication.capture_op(ReplicationOp::StreamGroupSet { group: out.clone() });
            Ok(json!({
                "committed_seq": out.committed_seq,
                "next_seq": out.next_seq,
                "from_seq": lease.from_seq,
                "to_seq": lease.to_seq,
            }))
        }
        WriteReq::ClaimStreamGroup {
            coll,
            group,
            member,
            lease_ms,
            limit,
        } => {
            let before = store.stream_group_in_rw(wtxn, coll, group)?;
            let mut dead = Vec::new();
            let out = store.claim_stream_lease_in_with_dead(
                wtxn, coll, group, member, *limit, *lease_ms, &mut dead,
            )?;
            // Count here rather than in each caller: `claim_stream_group` and the
            // `watch` long-poll both hand out leases through this arm, and counting
            // in the callers left the plain operation invisible in `/metrics`.
            if out.is_some() {
                crate::metrics::inc(&crate::metrics::STREAM_CLAIMS);
            }
            // A lease is node-local ownership: only replicate the group row when
            // the claim actually moved something. An idle long-poll must not
            // append a replication entry every few milliseconds.
            if let Some(group_row) = store.stream_group_in_rw(wtxn, coll, group)? {
                if before.as_ref() != Some(&group_row) {
                    replication.capture_op(ReplicationOp::StreamGroupSet { group: group_row });
                }
            }
            for lease in &dead {
                replication.capture_op(ReplicationOp::StreamLeaseDead {
                    lease: lease.clone(),
                });
            }
            if !dead.is_empty() {
                crate::metrics::add(
                    &crate::metrics::STREAM_DEAD_LETTERS,
                    dead.iter().map(|lease| lease.events()).sum(),
                );
            }
            Ok(match out {
                Some(lease) => json!({
                    "lease_id": lease.lease_id,
                    "member": lease.member,
                    "from_seq": lease.from_seq,
                    "to_seq": lease.to_seq,
                    "attempts": lease.attempts,
                    "max_attempts": lease.max_attempts,
                    "lease_until": lease.lease_until,
                }),
                None => Value::Null,
            })
        }
        WriteReq::NackStreamGroup {
            coll,
            group,
            lease_id,
            retry_in_ms,
        } => {
            let lease = store.nack_stream_lease_in(wtxn, coll, group, lease_id, *retry_in_ms)?;
            let dead = lease.status == nonodb_core::streams::LeaseStatus::Done;
            crate::metrics::inc(&crate::metrics::STREAM_NACKS);
            if dead {
                crate::metrics::add(&crate::metrics::STREAM_DEAD_LETTERS, lease.events());
                replication.capture_op(ReplicationOp::StreamLeaseDead {
                    lease: lease.clone(),
                });
            }
            if let Some(group_row) = store.stream_group_in_rw(wtxn, coll, group)? {
                replication.capture_op(ReplicationOp::StreamGroupSet { group: group_row });
            }
            Ok(json!({
                "from_seq": lease.from_seq,
                "to_seq": lease.to_seq,
                "attempts": lease.attempts,
                "dead": dead,
            }))
        }
        WriteReq::PruneStream { coll, batch } => {
            // Pruning can set `truncated_below` (and bump `truncations`) on group
            // rows; replicas must see those markers, not just the deletions.
            let before: Vec<nonodb_core::streams::StreamGroup> = store.stream_groups(Some(coll))?;
            let dropped = store.prune_stream_in(wtxn, coll, *batch)?;
            for (id, before) in &dropped {
                replication.capture(coll, "delete", id, Some(before), None);
            }
            for after in store.stream_groups(Some(coll))? {
                let changed = before
                    .iter()
                    .find(|row| row.group == after.group && row.stream == after.stream)
                    .is_none_or(|row| row.truncated_below != after.truncated_below);
                if changed {
                    replication.capture_op(ReplicationOp::StreamGroupSet { group: after });
                }
            }
            Ok(json!({ "deleted": dropped.len() }))
        }
        WriteReq::RecoverStreamLeases { stream, group } => {
            let before = store.stream_group_in_rw(wtxn, stream, group)?;
            let (recovered, dead) = store.recover_stream_leases_in(wtxn, stream, group)?;
            if let Some(group_row) = store.stream_group_in_rw(wtxn, stream, group)? {
                if before.as_ref().map(|row| row.committed_seq) != Some(group_row.committed_seq) {
                    replication.capture_op(ReplicationOp::StreamGroupSet { group: group_row });
                }
            }
            for lease in &dead {
                replication.capture_op(ReplicationOp::StreamLeaseDead {
                    lease: lease.clone(),
                });
            }
            Ok(json!({ "recovered": recovered, "dead": dead.len() }))
        }
        WriteReq::RetryStreamDead {
            coll,
            group,
            from_seq,
        } => {
            let retried = store.retry_stream_dead_in(wtxn, coll, group, *from_seq)?;
            if retried {
                replication.capture_op(ReplicationOp::StreamDeadDelete {
                    stream: coll.clone(),
                    group: group.clone(),
                    from_seq: *from_seq,
                });
            }
            Ok(json!({ "retried": retried }))
        }
        WriteReq::DropStreamDead {
            coll,
            group,
            from_seq,
        } => {
            let dropped = store.drop_stream_dead_in(wtxn, coll, group, *from_seq)?;
            if dropped {
                replication.capture_op(ReplicationOp::StreamDeadDelete {
                    stream: coll.clone(),
                    group: group.clone(),
                    from_seq: *from_seq,
                });
            }
            Ok(json!({ "dropped": dropped }))
        }
        WriteReq::PruneSubscriptions => {
            let removed = store.prune_expired_subscriptions_in(wtxn)?;
            Ok(json!({ "removed": removed }))
        }
        WriteReq::DeleteSubscription { coll, name } => {
            let deleted = store.delete_subscription_in(wtxn, coll, name)?;
            if deleted {
                replication.capture_op(ReplicationOp::SubscriptionDelete {
                    coll: coll.clone(),
                    name: name.clone(),
                });
            }
            Ok(json!({ "deleted": deleted }))
        }
        WriteReq::CreateWebhook { rule } => {
            rule.validate().map_err(|message| ApiError {
                code: "invalid_query".into(),
                message,

                details: None,
            })?;
            let _ = store.collection_in(wtxn, &rule.coll)?;
            crate::webhooks::ensure_events(store, wtxn, &rule.coll).map_err(ApiError::internal)?;
            let mut rule = rule.clone();
            if rule.start_cursor.is_empty() {
                let events = store.collection_in(wtxn, events::EVENTS_COLLECTION)?;
                let latest = events.find_in(
                    &*wtxn,
                    &FindQuery {
                        filter: json!({}),
                        projection: Some(json!({"_id": 1})),
                        sort: vec![("_id".to_string(), -1)],
                        skip: 0,
                        limit: Some(1),
                        comment: None,
                        max_time_ms: None,
                        hint: None,
                    },
                )?;
                rule.start_cursor = latest
                    .first()
                    .and_then(|doc| doc.get("_id"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
            }
            let collection = store.collection_in(wtxn, crate::webhooks::WEBHOOKS_COLLECTION)?;
            let _ = collection.delete_txn(wtxn, &json!({"_id": rule.name}), false)?;
            let mut doc = serde_json::to_value(&rule).map_err(nonodb_core::Error::from)?;
            doc["_id"] = json!(rule.name);
            collection.insert_one_txn(wtxn, doc)?;
            Ok(serde_json::to_value(&rule).map_err(nonodb_core::Error::from)?)
        }
        WriteReq::DeleteWebhook { name } => {
            let collection = store.collection_in(wtxn, crate::webhooks::WEBHOOKS_COLLECTION)?;
            let deleted = collection.delete_txn(wtxn, &json!({"_id": name}), false)? > 0;
            Ok(json!({ "deleted": deleted }))
        }
        WriteReq::RetryWebhookDelivery { id } => {
            let collection = store.collection_in(wtxn, crate::webhooks::DELIVERIES_COLLECTION)?;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let retried = collection.update_txn(
                wtxn,
                &json!({"_id": id}),
                &json!({"$set": {"status": "pending", "next_attempt_ms": 0, "updated_at": now}}),
                false,
            )?;
            Ok(json!({ "retried": retried > 0 }))
        }
        WriteReq::Expire { entries } => {
            let mut expired = 0usize;
            for entry in entries {
                if store.collection_profile_in_rw(wtxn, &entry.coll)?.is_none() {
                    store.ttl_remove_in(wtxn, &entry.coll, &entry.id)?;
                    continue;
                }
                let c = store.collection_in(wtxn, &entry.coll)?;
                let config = event_config(store, wtxn, &entry.coll)?;
                if let Some(before) =
                    c.expire_txn_with_doc(wtxn, &entry.id, entry.expected_ttl_at)?
                {
                    if let Some(config) = config.as_ref() {
                        emit_event(
                            store,
                            wtxn,
                            &entry.coll,
                            "delete",
                            &entry.id,
                            Some(&before),
                            None,
                            config,
                            replication,
                        )?;
                    }
                    expired += 1;
                }
            }
            Ok(json!({ "expired": expired }))
        }
        WriteReq::PruneHistory { limit } => {
            let deleted = store.prune_history_in(wtxn, *limit)?;
            Ok(json!({ "pruned": deleted }))
        }
        WriteReq::MaintainColumnar { coll } => {
            let rows = store.compact_columnar_in(wtxn, coll)?;
            Ok(json!({ "coll": coll, "rows": rows }))
        }
        WriteReq::CompactCollection { coll } => {
            let rows = store.compact_columnar_in(wtxn, coll)?;
            Ok(json!({ "coll": coll, "rows": rows }))
        }
        WriteReq::Insert { coll, doc, vault } => {
            let c = write_collection(store, wtxn, coll, vault.as_ref())?;
            let config = event_config(store, wtxn, coll)?;
            if vault.is_some() && !c.profile().is_field_vault() {
                return Err(vault::key_unexpected().into());
            }
            let inserted_id = doc.get("_id").cloned();
            let id = c.insert_one_txn(wtxn, doc.clone())?;
            if let Some(config) = &config {
                emit_by_id(
                    store,
                    wtxn,
                    &c,
                    coll,
                    "insert",
                    &id,
                    None,
                    config,
                    replication,
                )?;
            }
            let inserted_id = inserted_id.unwrap_or_else(|| id::value_from_key(&id));
            Ok(json!({ "inserted_id": inserted_id }))
        }
        WriteReq::InsertMany {
            coll,
            docs,
            ignore_duplicates,
            vault,
        } => {
            let c = write_collection(store, wtxn, coll, vault.as_ref())?;
            let config = event_config(store, wtxn, coll)?;
            if vault.is_some() && !c.profile().is_field_vault() {
                return Err(vault::key_unexpected().into());
            }
            let mut ids = Vec::with_capacity(docs.len());
            let mut skipped = 0usize;
            if *ignore_duplicates {
                for doc in docs {
                    match c.insert_one_txn(wtxn, doc.clone()) {
                        Ok(id) => ids.push(id),
                        Err(nonodb_core::Error::DuplicateKey(_)) => skipped += 1,
                        Err(error) => return Err(error.into()),
                    }
                }
            } else {
                ids = c.insert_many_txn(wtxn, docs)?;
            }
            let inserted_ids = ids
                .iter()
                .map(|id| id::value_from_key(id))
                .collect::<Vec<_>>();
            if let Some(config) = &config {
                for id in &ids {
                    emit_by_id(
                        store,
                        wtxn,
                        &c,
                        coll,
                        "insert",
                        id,
                        None,
                        config,
                        replication,
                    )?;
                }
            }
            Ok(json!({
                "inserted_ids": inserted_ids,
                "inserted": ids.len(),
                "skipped": skipped,
            }))
        }
        WriteReq::ExportGraphResult { coll, kind, result } => {
            let c = standard_collection(store, wtxn, coll)?;
            let config = event_config(store, wtxn, coll)?;
            let docs = export_documents(kind, result)?;
            let count = docs.len();
            for doc in docs {
                insert_export_doc(store, wtxn, &c, coll, config.as_ref(), replication, doc)?;
            }
            Ok(json!({ "exported": count }))
        }
        WriteReq::Update {
            coll,
            filter,
            update,
            multi,
            upsert,
            array_filters,
            default_id,
            vault,
        } => {
            // A non-upsert update on a missing collection affects nothing and
            // must not materialise one: `delete-all; create_collection` and
            // other cleanup-then-create sequences rely on the old single-store
            // contract, where such a write left no registered collection.
            if vault.is_none() && !*upsert && store.collection_profile_in_rw(wtxn, coll)?.is_none()
            {
                return Ok(json!({
                    "matched": 0,
                    "modified": 0,
                    "upserted_id": Value::Null,
                }));
            }
            let c = write_collection(store, wtxn, coll, vault.as_ref())?;
            let config = event_config(store, wtxn, coll)?;
            let before_docs = if config.is_some() {
                c.find_stored_in(
                    &*wtxn,
                    &FindQuery {
                        filter: filter.clone(),
                        projection: None,
                        sort: Vec::new(),
                        skip: 0,
                        limit: if *multi { None } else { Some(1) },
                        comment: None,
                        max_time_ms: None,
                        hint: None,
                    },
                )?
            } else {
                Vec::new()
            };
            if vault.is_some() && !c.profile().is_field_vault() {
                return Err(vault::key_unexpected().into());
            }
            let out = c.update_opts_txn_filtered_with_id(
                wtxn,
                filter,
                update,
                *multi,
                *upsert,
                array_filters,
                default_id.as_ref(),
            )?;
            if let Some(config) = &config {
                if let Some(id) = &out.upserted_id {
                    let key = id::key_from_value(id).ok_or_else(|| ApiError {
                        code: "invalid_id".into(),
                        message: "upserted document has no valid _id".into(),
                        details: None,
                    })?;
                    emit_by_id(
                        store,
                        wtxn,
                        &c,
                        coll,
                        "insert",
                        &key,
                        None,
                        config,
                        replication,
                    )?;
                } else {
                    for before in &before_docs {
                        let id = id::key_from_document(before).ok_or_else(|| ApiError {
                            code: "invalid_id".into(),
                            message: "document has no valid _id".into(),
                            details: None,
                        })?;
                        if out.moved.iter().any(|(old, _)| old == &id) {
                            continue;
                        }
                        emit_by_id(
                            store,
                            wtxn,
                            &c,
                            coll,
                            "update",
                            &id,
                            Some(before),
                            config,
                            replication,
                        )?;
                    }
                    // Time-series rows that moved buckets: replay as delete+insert.
                    for (old, new_id) in &out.moved {
                        emit_event(
                            store,
                            wtxn,
                            coll,
                            "delete",
                            old,
                            None,
                            None,
                            config,
                            replication,
                        )?;
                        emit_by_id(
                            store,
                            wtxn,
                            &c,
                            coll,
                            "insert",
                            new_id,
                            None,
                            config,
                            replication,
                        )?;
                    }
                }
            }
            Ok(json!({
                "matched": out.matched,
                "modified": out.modified,
                "upserted_id": out.upserted_id,
            }))
        }
        WriteReq::FindAndModify {
            coll,
            filter,
            update,
            sort,
            new,
            upsert,
            remove,
            array_filters,
            projection,
            default_id,
            vault,
        } => {
            let c = write_collection(store, wtxn, coll, vault.as_ref())?;
            let config = event_config(store, wtxn, coll)?;
            let before = if config.is_some() {
                c.find_stored_in(
                    &*wtxn,
                    &FindQuery {
                        filter: filter.clone(),
                        projection: None,
                        sort: sort.clone(),
                        skip: 0,
                        limit: Some(1),
                        comment: None,
                        max_time_ms: None,
                        hint: None,
                    },
                )?
                .into_iter()
                .next()
            } else {
                None
            };
            let opts = FindAndModifyOptions {
                filter,
                update: update.as_ref(),
                sort,
                new: *new,
                upsert: *upsert,
                remove: *remove,
                array_filters,
                projection: projection.as_ref(),
            };
            if vault.is_some() && !c.profile().is_field_vault() {
                return Err(vault::key_unexpected().into());
            }
            let out = c.find_and_modify_txn_with_id(wtxn, &opts, default_id.as_ref())?;
            if let Some(config) = &config {
                if let Some(id) = &out.upserted_id {
                    let key = id::key_from_value(id).ok_or_else(|| ApiError {
                        code: "invalid_id".into(),
                        message: "upserted document has no valid _id".into(),
                        details: None,
                    })?;
                    emit_by_id(
                        store,
                        wtxn,
                        &c,
                        coll,
                        "insert",
                        &key,
                        None,
                        config,
                        replication,
                    )?;
                } else if let Some(before) = &before {
                    let id = id::key_from_document(before).ok_or_else(|| ApiError {
                        code: "invalid_id".into(),
                        message: "document has no valid _id".into(),
                        details: None,
                    })?;
                    let id = id.as_str();
                    if *remove {
                        emit_event(
                            store,
                            wtxn,
                            coll,
                            "delete",
                            id,
                            Some(before),
                            None,
                            config,
                            replication,
                        )?;
                    } else if out.modified > 0 {
                        let moved = out.new_id.as_deref().is_some_and(|new_id| new_id != id);
                        if moved {
                            emit_event(
                                store,
                                wtxn,
                                coll,
                                "delete",
                                id,
                                Some(before),
                                None,
                                config,
                                replication,
                            )?;
                            if let Some(new_id) = &out.new_id {
                                emit_by_id(
                                    store,
                                    wtxn,
                                    &c,
                                    coll,
                                    "insert",
                                    new_id,
                                    None,
                                    config,
                                    replication,
                                )?;
                            }
                        } else {
                            emit_by_id(
                                store,
                                wtxn,
                                &c,
                                coll,
                                "update",
                                id,
                                Some(before),
                                config,
                                replication,
                            )?;
                        }
                    }
                }
            }
            Ok(json!({
                "value": out.value,
                "matched": out.matched,
                "modified": out.modified,
                "upserted_id": out.upserted_id,
            }))
        }
        WriteReq::Delete {
            coll,
            filter,
            multi,
            vault,
        } => {
            // A delete on a missing collection deletes nothing and must stay a
            // no-op for the catalogue, exactly like the single-store path that
            // only opened an unregistered sub-database.
            if vault.is_none() && store.collection_profile_in_rw(wtxn, coll)?.is_none() {
                return Ok(json!({ "deleted": 0 }));
            }
            let c = write_collection(store, wtxn, coll, vault.as_ref())?;
            let config = event_config(store, wtxn, coll)?;
            let before_docs = if config.is_some() {
                c.find_stored_in(
                    &*wtxn,
                    &FindQuery {
                        filter: filter.clone(),
                        projection: None,
                        sort: Vec::new(),
                        skip: 0,
                        limit: if *multi { None } else { Some(1) },
                        comment: None,
                        max_time_ms: None,
                        hint: None,
                    },
                )?
            } else {
                Vec::new()
            };
            if vault.is_some() && !c.profile().is_field_vault() {
                return Err(vault::key_unexpected().into());
            }
            let n = c.delete_txn(wtxn, filter, *multi)?;
            if let Some(config) = &config {
                for before in &before_docs {
                    let id = id::key_from_document(before).ok_or_else(|| ApiError {
                        code: "invalid_id".into(),
                        message: "document has no valid _id".into(),
                        details: None,
                    })?;
                    emit_event(
                        store,
                        wtxn,
                        coll,
                        "delete",
                        &id,
                        Some(before),
                        None,
                        config,
                        replication,
                    )?;
                }
            }
            Ok(json!({ "deleted": n }))
        }
        WriteReq::CreateIndex {
            coll,
            fields,
            unique,
            sparse,
            partial_filter_expression,
            include,
            geo,
        } => {
            let c = policy_collection(store, wtxn, coll)?;
            c.create_index_fields_txn(
                wtxn,
                fields,
                *unique,
                include,
                *geo,
                *sparse,
                partial_filter_expression.clone(),
            )?;
            replication.capture_op(ReplicationOp::IndexCreate {
                coll: coll.clone(),
                fields: fields.clone(),
                unique: *unique,
                sparse: *sparse,
                partial_filter_expression: partial_filter_expression.clone(),
                include: include.clone(),
                geo: *geo,
            });
            let name = fields.join("+");
            Ok(json!({
                "created": name,
                "fields": fields,
                "unique": unique,
                "sparse": sparse,
                "partial_filter_expression": partial_filter_expression,
                "include": include,
                "geo": geo
            }))
        }
        WriteReq::CreateIndexes { coll, indexes } => {
            let c = policy_collection(store, wtxn, coll)?;
            let report = c.create_indexes_report_txn(wtxn, indexes)?;
            for index in indexes {
                let name = if index.name.is_empty() {
                    index.fields.join("+")
                } else {
                    index.name.clone()
                };
                if !report.created.contains(&name) {
                    continue;
                }
                replication.capture_op(ReplicationOp::IndexCreate {
                    coll: coll.clone(),
                    fields: index.fields.clone(),
                    unique: index.unique,
                    sparse: index.sparse,
                    partial_filter_expression: index.partial_filter_expression.clone(),
                    include: index.include.clone(),
                    geo: index.geo,
                });
            }
            Ok(json!({
                "created": report.created,
                "unchanged": report.unchanged
            }))
        }
        WriteReq::CreateSearchIndex { coll, index } => {
            let c = standard_collection(store, wtxn, coll)?;
            c.create_search_index_txn(wtxn, index)?;
            replication.capture_op(ReplicationOp::SearchIndexCreate {
                coll: coll.clone(),
                index: index.clone(),
            });
            Ok(json!({
                "created": index.name,
                "kind": index.kind.as_str(),
                "fields": index.fields
            }))
        }
        WriteReq::DropSearchIndex { coll, kind, name } => {
            let c = standard_collection(store, wtxn, coll)?;
            let existed = c.drop_search_index_txn(wtxn, *kind, name)?;
            if existed {
                replication.capture_op(ReplicationOp::SearchIndexDrop {
                    coll: coll.clone(),
                    index_kind: *kind,
                    name: name.clone(),
                });
            }
            Ok(json!({ "dropped": existed, "kind": kind.as_str(), "name": name }))
        }
        WriteReq::DropIndex { coll, field } => {
            let c = standard_collection(store, wtxn, coll)?;
            let existed = c.drop_index_txn(wtxn, field)?;
            if existed {
                replication.capture_op(ReplicationOp::IndexDrop {
                    coll: coll.clone(),
                    field: field.clone(),
                });
            }
            Ok(json!({ "dropped": existed }))
        }
        WriteReq::CreateTextIndex { coll, field } => {
            let c = standard_collection(store, wtxn, coll)?;
            let index = nonodb_core::SearchIndexDef::single(nonodb_core::SearchKind::Text, field);
            c.create_search_index_txn(wtxn, &index)?;
            replication.capture_op(ReplicationOp::SearchIndexCreate {
                coll: coll.clone(),
                index,
            });
            Ok(json!({ "created": field, "kind": "text" }))
        }
        WriteReq::DropTextIndex { coll, field } => {
            let c = standard_collection(store, wtxn, coll)?;
            let existed = c.drop_search_index_txn(wtxn, nonodb_core::SearchKind::Text, field)?;
            if existed {
                replication.capture_op(ReplicationOp::SearchIndexDrop {
                    coll: coll.clone(),
                    index_kind: nonodb_core::SearchKind::Text,
                    name: field.clone(),
                });
            }
            Ok(json!({ "dropped": existed, "kind": "text" }))
        }
        WriteReq::CreateFuzzyIndex { coll, field } => {
            let c = standard_collection(store, wtxn, coll)?;
            let index = nonodb_core::SearchIndexDef::single(nonodb_core::SearchKind::Fuzzy, field);
            c.create_search_index_txn(wtxn, &index)?;
            replication.capture_op(ReplicationOp::SearchIndexCreate {
                coll: coll.clone(),
                index,
            });
            Ok(json!({ "created": field, "kind": "fuzzy" }))
        }
        WriteReq::DropFuzzyIndex { coll, field } => {
            let c = standard_collection(store, wtxn, coll)?;
            let existed = c.drop_search_index_txn(wtxn, nonodb_core::SearchKind::Fuzzy, field)?;
            if existed {
                replication.capture_op(ReplicationOp::SearchIndexDrop {
                    coll: coll.clone(),
                    index_kind: nonodb_core::SearchKind::Fuzzy,
                    name: field.clone(),
                });
            }
            Ok(json!({ "dropped": existed, "kind": "fuzzy" }))
        }
        WriteReq::CreateVectorIndex {
            coll,
            field,
            dims,
            metric,
        } => {
            let c = standard_collection(store, wtxn, coll)?;
            c.create_vector_index_txn(wtxn, field, *dims, *metric)?;
            replication.capture_op(ReplicationOp::VectorIndexCreate {
                coll: coll.clone(),
                field: field.clone(),
                dims: *dims,
                metric: *metric,
            });
            Ok(json!({
                "created": field,
                "kind": "vector",
                "dims": dims,
                "metric": metric.as_str()
            }))
        }
        WriteReq::Reindex { coll } => {
            let c = standard_collection(store, wtxn, coll)?;
            let report = c.reindex_txn(wtxn)?;
            Ok(json!({
                "reindexed": coll,
                "secondary": report.secondary,
                "text": report.text,
                "fuzzy": report.fuzzy,
                "vector": report.vector,
            }))
        }
        WriteReq::DropVectorIndex { coll, field } => {
            let c = standard_collection(store, wtxn, coll)?;
            let existed = c.drop_vector_index_txn(wtxn, field)?;
            if existed {
                replication.capture_op(ReplicationOp::VectorIndexDrop {
                    coll: coll.clone(),
                    field: field.clone(),
                });
            }
            Ok(json!({ "dropped": existed, "kind": "vector" }))
        }
        WriteReq::SetGraph { coll, def } => {
            // `generation` is internal rebuild state; clients cannot seed it.
            let mut def = def.clone();
            def.generation = 0;
            def.validate()?;
            if def.node_collection != *coll {
                return Err(ApiError {
                    code: "invalid_query".into(),
                    message: "graph `node_collection` must equal `coll`".into(),

                    details: None,
                });
            }
            let c = standard_collection(store, wtxn, coll)?;
            let out = def.clone();
            c.set_graph_txn(wtxn, &def)?;
            replication.capture_op(ReplicationOp::GraphSet {
                coll: coll.clone(),
                def: out.clone(),
            });
            Ok(json!({ "graph": out }))
        }
        WriteReq::DropGraph { coll } => {
            let c = standard_collection(store, wtxn, coll)?;
            let dropped = c.drop_graph_txn(wtxn)?;
            if dropped {
                replication.capture_op(ReplicationOp::GraphDrop { coll: coll.clone() });
            }
            Ok(json!({ "dropped": dropped, "collection": coll }))
        }
        WriteReq::ReindexGraph { coll } => {
            let c = standard_collection(store, wtxn, coll)?;
            let edges = c.reindex_graph_txn(wtxn)?;
            Ok(json!({ "reindexed": coll, "edges": edges }))
        }
        WriteReq::StartGraphRebuild { coll } => {
            let c = standard_collection(store, wtxn, coll)?;
            Ok(c.start_graph_rebuild_txn(wtxn)?)
        }
        WriteReq::CancelGraphRebuild { coll } => {
            let c = standard_collection(store, wtxn, coll)?;
            let canceled = c.cancel_graph_rebuild_txn(wtxn)?;
            Ok(json!({ "canceled": canceled }))
        }
        WriteReq::GraphRebuildStep { edge, limit } => {
            let c = store.collection_at(wtxn, edge)?.ok_or_else(|| ApiError {
                code: "not_found".into(),
                message: format!("collection `{edge}` does not exist"),

                details: None,
            })?;
            let state = c.graph_rebuild_state_in(wtxn)?;
            let out = c.step_graph_rebuild_txn(wtxn, *limit)?;
            if out.get("done").and_then(Value::as_bool) == Some(true) {
                if let Some(state) = state {
                    if let Some(node) = store.collection_at(wtxn, &state.node_collection)? {
                        if let Some(def) = node.get_graph_in(wtxn)? {
                            replication.capture_op(ReplicationOp::GraphSet {
                                coll: state.node_collection,
                                def,
                            });
                        }
                    }
                }
            }
            Ok(out)
        }
        WriteReq::Sql { query, params } => {
            let prepared = nonodb_core::sql::PreparedSql::parse(query)?;
            if prepared.is_read_only() {
                return Err(ApiError {
                    code: "invalid_sql".into(),
                    message: "SQL writes require INSERT or UPDATE".into(),

                    details: None,
                });
            }
            let c = standard_collection(store, wtxn, prepared.collection())?;
            let result = prepared.execute_write(&c, wtxn, params)?;
            Ok(json!({ "results": [result] }))
        }
        WriteReq::Aggregate {
            coll,
            pipeline,
            max_time_ms,
            database,
        } => aggregate_write(
            store,
            wtxn,
            coll,
            pipeline,
            *max_time_ms,
            database,
            replication,
        ),
        WriteReq::Batch { ops } => {
            let mut results = Vec::with_capacity(ops.len());
            for (idx, op) in ops.iter().enumerate() {
                match execute(store, wtxn, op, replication) {
                    Ok(value) => results.push(value),
                    Err(e) => {
                        return Err(ApiError {
                            code: e.code,
                            message: format!("write_batch operation {idx} failed: {}", e.message),

                            details: None,
                        });
                    }
                }
            }
            Ok(json!({ "results": results }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nonodb_core::{CollectionProfile, IndexSpec, Store};
    use serde_json::json;
    use tempfile::TempDir;

    fn setup() -> (TempDir, Store) {
        let dir = TempDir::new().unwrap();
        let store = Store::open(dir.path()).unwrap();
        (dir, store)
    }

    fn execute_commit(store: &Store, req: &WriteReq) -> Result<Value, ApiError> {
        let mut wtxn = store.write_txn().unwrap();
        let mut replication = ReplicationContext {
            origin: None,
            changes: Vec::new(),
            ops: Vec::new(),
        };
        let result = execute(store, &mut wtxn, req, &mut replication);
        match &result {
            Ok(_) => wtxn.commit().unwrap(),
            Err(_) => drop(wtxn),
        }
        result
    }

    fn all(store: &Store, coll: &str) -> Vec<Value> {
        let c = store.collection(coll).unwrap();
        c.find(&FindQuery {
            filter: json!({}),
            projection: None,
            sort: vec![("_id".to_string(), 1)],
            skip: 0,
            limit: None,
            comment: None,
            max_time_ms: None,
            hint: None,
        })
        .unwrap()
    }

    #[test]
    fn compact_collection_rejects_root_timeseries_and_vault_with_typed_errors() {
        let (_dir, store) = setup();
        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                coll: "metrics".into(),
                profile: CollectionProfile::TimeSeries,
                encryption: None,
                ttl_seconds: None,
                ttl_purge_history: None,
                timeseries: Some(nonodb_core::timeseries::Settings {
                    time_field: "ts".into(),
                    meta_field: Some("device".into()),
                    ..Default::default()
                }),
                columnar: None,
            },
        )
        .unwrap();
        let err = execute_commit(
            &store,
            &WriteReq::CompactCollection {
                coll: "metrics".into(),
            },
        )
        .unwrap_err();
        assert_eq!(err.code, "unsupported_operation");
        assert_eq!(
            err.details.as_ref().and_then(|d| d.get("reason")),
            Some(&json!("timeseries_compaction_unsupported"))
        );

        let policy: nonodb_core::field_vault::Policy = serde_json::from_value(json!({
            "tenant_field": "tenant_id",
            "fields": {"tenant_id": {"encrypted": false, "type": "string", "index": true}}
        }))
        .unwrap();
        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                coll: "secrets".into(),
                profile: CollectionProfile::Vault,
                encryption: Some(policy),
                ttl_seconds: None,
                ttl_purge_history: None,
                timeseries: None,
                columnar: None,
            },
        )
        .unwrap();
        let err = execute_commit(
            &store,
            &WriteReq::CompactCollection {
                coll: "secrets".into(),
            },
        )
        .unwrap_err();
        assert_eq!(err.code, "unsupported_encrypted_operation");
    }

    #[test]
    fn compact_collection_rewrites_raw_batches_and_applies_overlays() {
        let (_dir, store) = setup();
        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                coll: "events".into(),
                profile: CollectionProfile::Columnar,
                encryption: None,
                ttl_seconds: None,
                ttl_purge_history: None,
                timeseries: None,
                columnar: Some(nonodb_core::columnar::Settings::default()),
            },
        )
        .unwrap();
        let docs: Vec<Value> = (0..300)
            .map(|index| json!({"_id": format!("e{index:04}"), "v": index}))
            .collect();
        execute_commit(
            &store,
            &WriteReq::InsertMany {
                coll: "events".into(),
                docs,
                ignore_duplicates: false,
                vault: None,
            },
        )
        .unwrap();
        let before = store.columnar_stats("events").unwrap().unwrap();
        assert!(before.open_bytes > 0, "batch should start in raw staging");
        execute_commit(
            &store,
            &WriteReq::Update {
                coll: "events".into(),
                filter: json!({"_id": "e0001"}),
                update: json!({"$set": {"v": 999}}),
                multi: false,
                upsert: false,
                array_filters: Vec::new(),
                default_id: None,
                vault: None,
            },
        )
        .unwrap();
        execute_commit(
            &store,
            &WriteReq::Delete {
                coll: "events".into(),
                filter: json!({"_id": "e0002"}),
                multi: false,
                vault: None,
            },
        )
        .unwrap();
        let out = execute_commit(
            &store,
            &WriteReq::CompactCollection {
                coll: "events".into(),
            },
        )
        .unwrap();
        assert_eq!(out["coll"], json!("events"));
        assert_eq!(out["rows"], json!(299));
        let after = store.columnar_stats("events").unwrap().unwrap();
        assert_eq!(after.rows, 299);
        assert_eq!(after.open_bytes, 0);
        assert_eq!(after.deletes, 0);
        let coll = store.collection("events").unwrap();
        assert_eq!(coll.find_by_key("e0001").unwrap().unwrap()["v"], 999);
        assert!(coll.find_by_key("e0002").unwrap().is_none());
        assert_eq!(coll.find_by_key("e0299").unwrap().unwrap()["v"], 299);
    }

    #[test]
    fn compact_collection_migrates_raw_rows_after_threshold_zero() {
        let (_dir, store) = setup();
        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                coll: "events".into(),
                profile: CollectionProfile::Columnar,
                encryption: None,
                ttl_seconds: None,
                ttl_purge_history: None,
                timeseries: None,
                columnar: Some(nonodb_core::columnar::Settings::default()),
            },
        )
        .unwrap();
        let payload = "x".repeat(40 * 1024);
        execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "events".into(),
                doc: json!({"_id": "big", "payload": payload}),
                vault: None,
            },
        )
        .unwrap();
        let before = store.columnar_stats("events").unwrap().unwrap();
        assert_eq!(before.raw_rows, 1);
        assert!(before.raw_bytes > 40_000);
        execute_commit(
            &store,
            &WriteReq::SetCollectionColumnar {
                coll: "events".into(),
                settings: nonodb_core::columnar::Settings {
                    raw_row_threshold_bytes: 0,
                    ..nonodb_core::columnar::Settings::default()
                },
            },
        )
        .unwrap();
        execute_commit(
            &store,
            &WriteReq::CompactCollection {
                coll: "events".into(),
            },
        )
        .unwrap();
        let after = store.columnar_stats("events").unwrap().unwrap();
        assert_eq!(after.rows, 1);
        assert_eq!(after.raw_rows, 0);
        assert_eq!(after.raw_bytes, 0);
        let coll = store.collection("events").unwrap();
        assert_eq!(
            coll.find_by_key("big").unwrap().unwrap()["payload"],
            json!(payload)
        );
    }

    #[test]
    fn columnar_changes_feed_events_and_do_not_evaluate_subscriptions() {
        use nonodb_core::subscriptions::Subscription;

        let (_dir, store) = setup();
        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                coll: "items".into(),
                profile: CollectionProfile::Columnar,
                encryption: None,
                ttl_seconds: None,
                ttl_purge_history: None,
                timeseries: None,
                columnar: Some(nonodb_core::columnar::Settings::default()),
            },
        )
        .unwrap();
        execute_commit(
            &store,
            &WriteReq::CreateSubscription {
                coll: "items".into(),
                subscription: Subscription {
                    name: "watch-items".into(),
                    ops: vec!["insert".into()],
                    filter: json!({"v": {"$gte": 1}}),
                    ..Default::default()
                },
            },
        )
        .unwrap();

        execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "items".into(),
                doc: json!({"_id": "a", "v": 1}),
                vault: None,
            },
        )
        .unwrap();
        execute_commit(
            &store,
            &WriteReq::Update {
                coll: "items".into(),
                filter: json!({"_id": "a"}),
                update: json!({"$set": {"v": 2}}),
                multi: false,
                upsert: false,
                array_filters: Vec::new(),
                default_id: None,
                vault: None,
            },
        )
        .unwrap();
        execute_commit(
            &store,
            &WriteReq::Delete {
                coll: "items".into(),
                filter: json!({"_id": "a"}),
                multi: false,
                vault: None,
            },
        )
        .unwrap();
        let events = all(&store, nonodb_core::events::EVENTS_COLLECTION);
        let ops: Vec<&str> = events
            .iter()
            .filter(|event| event["payload"]["coll"] == json!("items"))
            .filter(|event| event["payload"].get("subscription").is_none())
            .filter_map(|event| event["payload"]["op"].as_str())
            .collect();
        assert_eq!(ops, vec!["insert", "update", "delete"]);
        // No subscription evaluation happens in the writer: the rule is stored
        // and the outbox carries only normal collection change events. A
        // separate worker is responsible for matching it.
        assert!(
            !events
                .iter()
                .any(|event| event["type"] == json!("subscription.watch-items")),
            "writer must not emit subscription events"
        );
        let rules = store.list_subscriptions("items").unwrap();
        assert_eq!(rules.len(), 1);
        assert!(!rules[0].last_matched, "writer must not update rule state");
    }

    #[test]
    fn timeseries_changes_feed_events_and_live() {
        use nonodb_core::subscriptions::{CountCondition, Subscription};

        let _dir = TempDir::new().unwrap();
        let store = Arc::new(Store::open(_dir.path()).unwrap());
        let settings = nonodb_core::timeseries::Settings {
            time_field: "ts".into(),
            ..Default::default()
        };
        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                encryption: None,
                coll: "metrics".into(),
                profile: CollectionProfile::TimeSeries,
                ttl_seconds: None,
                ttl_purge_history: None,
                timeseries: Some(settings),
                columnar: None,
            },
        )
        .unwrap();
        execute_commit(
            &store,
            &WriteReq::SetCollectionEvents {
                coll: "metrics".into(),
                enabled: true,
                fields: Vec::new(),
                ops: Vec::new(),
                filter: Value::Null,
                include_before: true,
                include_after: true,
                projection: None,
            },
        )
        .unwrap();

        // A live subscription with a count threshold (>= 2 rows) as the receiver.
        let (live_tx, mut live_rx) = tokio::sync::mpsc::channel(8);
        let (_live_id, _live_guard) = crate::live::registry().register(
            store.id(),
            "metrics".into(),
            Subscription {
                name: "live-metrics".into(),
                ops: vec!["insert".into()],
                count: Some(CountCondition {
                    gte: Some(2),
                    ..Default::default()
                }),
                ..Default::default()
            },
            live_tx,
        );

        execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "metrics".into(),
                doc: json!({"ts": 1_700_000_000_000i64, "value": 1, "device": "a"}),
                vault: None,
            },
        )
        .unwrap();
        crate::live::after_commit(&store);
        assert!(
            live_rx.try_recv().is_err(),
            "count threshold not reached yet"
        );
        execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "metrics".into(),
                doc: json!({"ts": 1_700_000_001_000i64, "value": 2, "device": "a"}),
                vault: None,
            },
        )
        .unwrap();
        crate::live::after_commit(&store);
        let live = live_rx
            .try_recv()
            .expect("live subscription should fire at count >= 2");
        assert_eq!(live["payload"]["coll"], json!("metrics"));
        assert_eq!(live["payload"]["after"]["value"], json!(2));

        // Update and delete also produce `_events` entries.
        let inserted = all(&store, "metrics");
        let id = inserted[0]["_id"].as_str().unwrap().to_string();
        execute_commit(
            &store,
            &WriteReq::Update {
                coll: "metrics".into(),
                filter: json!({"_id": id}),
                update: json!({"$set": {"value": 7}}),
                multi: false,
                upsert: false,
                array_filters: Vec::new(),
                default_id: None,
                vault: None,
            },
        )
        .unwrap();
        execute_commit(
            &store,
            &WriteReq::Delete {
                coll: "metrics".into(),
                filter: json!({"_id": id}),
                multi: false,
                vault: None,
            },
        )
        .unwrap();
        let events = all(&store, nonodb_core::events::EVENTS_COLLECTION);
        let ops: Vec<String> = events
            .iter()
            .filter(|event| event["payload"]["coll"] == json!("metrics"))
            .filter(|event| event["payload"].get("subscription").is_none())
            .filter_map(|event| event["payload"]["op"].as_str().map(str::to_string))
            .collect();
        assert_eq!(ops, vec!["insert", "insert", "update", "delete"]);
        let update_event = events
            .iter()
            .find(|event| event["payload"]["op"] == json!("update"))
            .unwrap();
        assert_eq!(update_event["payload"]["after"]["value"], json!(7));
    }

    #[test]
    fn compound_unique_index_is_enforced_for_timeseries_writes() {
        let (_dir, store) = setup();
        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                encryption: None,
                coll: "bars".into(),
                profile: CollectionProfile::TimeSeries,
                ttl_seconds: None,
                ttl_purge_history: None,
                columnar: None,
                timeseries: Some(nonodb_core::timeseries::Settings {
                    time_field: "t".into(),
                    meta_field: Some("sym".into()),
                    ..Default::default()
                }),
            },
        )
        .unwrap();
        execute_commit(
            &store,
            &WriteReq::CreateIndexes {
                coll: "bars".into(),
                indexes: vec![nonodb_core::IndexSpec {
                    fields: vec!["sym".into(), "t".into()],
                    name: "uniq_sym_t".into(),
                    directions: Vec::new(),
                    unique: true,
                    sparse: false,
                    partial_filter_expression: None,
                    include: Vec::new(),
                    geo: false,
                }],
            },
        )
        .unwrap();
        execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "bars".into(),
                doc: json!({"sym": "a", "t": 1, "v": 1}),
                vault: None,
            },
        )
        .unwrap();
        let duplicate = execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "bars".into(),
                doc: json!({"sym": "a", "t": 1, "v": 2}),
                vault: None,
            },
        );
        assert!(duplicate.is_err(), "duplicate compound key was accepted");
    }

    #[test]
    fn create_timeseries_collection_initializes_bucket_index() {
        let (_dir, store) = setup();
        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                encryption: None,
                coll: "metrics".into(),
                profile: CollectionProfile::TimeSeries,
                ttl_seconds: None,
                ttl_purge_history: None,
                columnar: None,
                timeseries: Some(nonodb_core::timeseries::Settings {
                    time_field: "ts".into(),
                    ..Default::default()
                }),
            },
        )
        .unwrap();
        let mut wtxn = store.write_txn().unwrap();
        assert!(
            !nonodb_core::timeseries::ensure_bucket_index(&mut wtxn, store.env(), "metrics")
                .unwrap(),
            "a newly created time-series collection must already have a complete bucket index"
        );
        wtxn.commit().unwrap();
    }

    #[test]
    fn set_collection_timeseries_validates_and_replicates() {
        use nonodb_core::timeseries::{Compression, Settings};
        let (_dir, store) = setup();
        let initial = Settings {
            time_field: "ts".into(),
            ..Settings::default()
        };
        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                encryption: None,
                coll: "metrics".into(),
                profile: CollectionProfile::TimeSeries,
                ttl_seconds: None,
                ttl_purge_history: None,
                timeseries: Some(initial),
                columnar: None,
            },
        )
        .unwrap();
        let changed = Settings {
            time_field: "ts".into(),
            compression: Compression::Max,
            expire_after_seconds: Some(600),
            ..Settings::default()
        };
        let mut wtxn = store.write_txn().unwrap();
        let mut replication = ReplicationContext {
            origin: Some("test".into()),
            changes: Vec::new(),
            ops: Vec::new(),
        };
        let out = execute(
            &store,
            &mut wtxn,
            &WriteReq::SetCollectionTimeSeries {
                coll: "metrics".into(),
                settings: changed.clone(),
            },
            &mut replication,
        )
        .unwrap();
        wtxn.commit().unwrap();
        assert_eq!(out["timeseries"]["compression"], json!("max"));
        assert!(replication.ops.iter().any(|op| matches!(
            op,
            nonodb_core::replication::ReplicationOp::TimeSeriesSettings { .. }
        )));
        assert_eq!(store.timeseries_settings("metrics").unwrap(), Some(changed));

        execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "metrics".into(),
                doc: json!({"ts": 1_700_000_000_000i64, "value": 1}),
                vault: None,
            },
        )
        .unwrap();
        let mut wtxn = store.write_txn().unwrap();
        let mut replication = ReplicationContext {
            origin: None,
            changes: Vec::new(),
            ops: Vec::new(),
        };
        let error = execute(
            &store,
            &mut wtxn,
            &WriteReq::SetCollectionTimeSeries {
                coll: "metrics".into(),
                settings: Settings {
                    time_field: "other".into(),
                    ..Settings::default()
                },
            },
            &mut replication,
        )
        .unwrap_err();
        assert!(error.message.contains("empty time-series collection"));
        drop(wtxn);

        // Non-time-series collections are rejected.
        let error = execute_commit(
            &store,
            &WriteReq::SetCollectionTimeSeries {
                coll: "metrics".into(),
                settings: Settings {
                    time_field: "_id".into(),
                    ..Settings::default()
                },
            },
        )
        .unwrap_err();
        assert!(error.message.contains("timeField"));
    }

    #[test]
    fn set_collection_columnar_validates_and_replicates() {
        let (_dir, store) = setup();
        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                coll: "events".into(),
                profile: CollectionProfile::Columnar,
                encryption: None,
                ttl_seconds: None,
                ttl_purge_history: None,
                timeseries: None,
                columnar: Some(nonodb_core::columnar::Settings {
                    bucket_max_docs: 128,
                    ..nonodb_core::columnar::Settings::default()
                }),
            },
        )
        .unwrap();
        assert_eq!(
            store
                .columnar_settings("events")
                .unwrap()
                .unwrap()
                .bucket_max_docs,
            128
        );

        let mut wtxn = store.write_txn().unwrap();
        let mut replication = ReplicationContext {
            origin: Some("test".into()),
            changes: Vec::new(),
            ops: Vec::new(),
        };
        let out = execute(
            &store,
            &mut wtxn,
            &WriteReq::SetCollectionColumnar {
                coll: "events".into(),
                settings: nonodb_core::columnar::Settings {
                    bucket_max_docs: 64,
                    bucket_max_bytes: 256 * 1024,
                    raw_row_threshold_bytes: 2048,
                    ..nonodb_core::columnar::Settings::default()
                },
            },
            &mut replication,
        )
        .unwrap();
        wtxn.commit().unwrap();
        assert_eq!(out["columnar"]["bucket_max_docs"], json!(64));
        assert_eq!(out["columnar"]["raw_row_threshold_bytes"], json!(2048));
        let replicated = replication.ops.iter().find_map(|op| match op {
            nonodb_core::replication::ReplicationOp::ColumnarSettings { settings, .. } => {
                Some(settings)
            }
            _ => None,
        });
        assert_eq!(
            replicated.map(|settings| settings.raw_row_threshold_bytes),
            Some(2048)
        );
        let stored = store.columnar_settings("events").unwrap().unwrap();
        assert_eq!(stored.bucket_max_docs, 64);
        assert_eq!(stored.bucket_max_bytes, 256 * 1024);
        assert_eq!(stored.raw_row_threshold_bytes, 2048);

        execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "events".into(),
                doc: json!({"k": 1}),
                vault: None,
            },
        )
        .unwrap();
        let stats = store.columnar_stats("events").unwrap().unwrap();
        assert_eq!(stats.rows, 1);

        let mut wtxn = store.write_txn().unwrap();
        let mut replication = ReplicationContext {
            origin: None,
            changes: Vec::new(),
            ops: Vec::new(),
        };
        let error = execute(
            &store,
            &mut wtxn,
            &WriteReq::SetCollectionColumnar {
                coll: "events".into(),
                settings: nonodb_core::columnar::Settings {
                    bucket_max_docs: 0,
                    ..nonodb_core::columnar::Settings::default()
                },
            },
            &mut replication,
        )
        .unwrap_err();
        assert!(error.message.contains("bucket"));
        drop(wtxn);

        // Zero disables the adaptive raw layout and is valid.
        let mut wtxn = store.write_txn().unwrap();
        let mut replication = ReplicationContext {
            origin: None,
            changes: Vec::new(),
            ops: Vec::new(),
        };
        execute(
            &store,
            &mut wtxn,
            &WriteReq::SetCollectionColumnar {
                coll: "events".into(),
                settings: nonodb_core::columnar::Settings {
                    raw_row_threshold_bytes: 0,
                    ..nonodb_core::columnar::Settings::default()
                },
            },
            &mut replication,
        )
        .unwrap();
        wtxn.commit().unwrap();
        assert_eq!(
            store
                .columnar_settings("events")
                .unwrap()
                .unwrap()
                .raw_row_threshold_bytes,
            0
        );

        let mut wtxn = store.write_txn().unwrap();
        let mut replication = ReplicationContext {
            origin: None,
            changes: Vec::new(),
            ops: Vec::new(),
        };
        let error = execute(
            &store,
            &mut wtxn,
            &WriteReq::SetCollectionColumnar {
                coll: "events".into(),
                settings: nonodb_core::columnar::Settings {
                    raw_row_threshold_bytes: nonodb_core::MAX_DOCUMENT_BYTES + 1,
                    ..nonodb_core::columnar::Settings::default()
                },
            },
            &mut replication,
        )
        .unwrap_err();
        assert!(error.message.contains("rawRowThresholdBytes"));
        drop(wtxn);

        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                coll: "plain".into(),
                profile: CollectionProfile::Standard,
                encryption: None,
                ttl_seconds: None,
                ttl_purge_history: None,
                timeseries: None,
                columnar: None,
            },
        )
        .unwrap();
        let error = execute_commit(
            &store,
            &WriteReq::SetCollectionColumnar {
                coll: "plain".into(),
                settings: nonodb_core::columnar::Settings::default(),
            },
        );
        assert!(error.is_err());
    }

    #[test]
    fn drop_collection_is_idempotent() {
        let (_dir, store) = setup();
        let c = store.collection("drop_me").unwrap();
        c.insert_one(json!({"_id": "a", "value": 1})).unwrap();

        let out = execute_commit(
            &store,
            &WriteReq::DropCollection {
                coll: "drop_me".to_string(),
            },
        )
        .unwrap();
        assert_eq!(out["dropped"], true);
        assert!(!store
            .collections()
            .unwrap()
            .iter()
            .any(|name| name == "drop_me"));

        let out = execute_commit(
            &store,
            &WriteReq::DropCollection {
                coll: "drop_me".to_string(),
            },
        )
        .unwrap();
        assert_eq!(out["dropped"], false);
    }

    #[test]
    fn out_replaces_target_transactionally() {
        let (_dir, store) = setup();
        let source = store.collection("source").unwrap();
        source
            .insert_one(json!({"_id": "a", "keep": true, "n": 1}))
            .unwrap();
        source
            .insert_one(json!({"_id": "b", "keep": false, "n": 2}))
            .unwrap();
        let target = store.collection("target").unwrap();
        target.insert_one(json!({"_id": "old", "n": 9})).unwrap();

        let out = execute_commit(
            &store,
            &WriteReq::Aggregate {
                coll: "source".to_string(),
                pipeline: vec![
                    json!({"$match": {"keep": true}}),
                    json!({"$project": {"keep": 1, "n": 1}}),
                    json!({"$out": "target"}),
                ],
                max_time_ms: None,
                database: "default".to_string(),
            },
        )
        .unwrap();
        assert_eq!(out["inserted"], 1);
        assert_eq!(out["deleted"], 1);
        let docs = all(&store, "target");
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0]["keep"], true);
        assert_eq!(docs[0]["n"], 1);
        assert!(docs[0].get("_id").is_some());

        let source_docs = all(&store, "source");
        assert_eq!(source_docs.len(), 2);
    }

    #[test]
    fn out_and_merge_write_through_columnar_collections() {
        let (_dir, store) = setup();
        for name in ["source", "target"] {
            execute_commit(
                &store,
                &WriteReq::CreateCollection {
                    coll: name.into(),
                    profile: CollectionProfile::Columnar,
                    encryption: None,
                    ttl_seconds: None,
                    ttl_purge_history: None,
                    timeseries: None,
                    columnar: Some(nonodb_core::columnar::Settings::default()),
                },
            )
            .unwrap();
        }
        for doc in [
            json!({"_id": "a", "k": 1, "v": "a"}),
            json!({"_id": "b", "k": 2, "v": "b"}),
        ] {
            execute_commit(
                &store,
                &WriteReq::Insert {
                    coll: "source".into(),
                    doc,
                    vault: None,
                },
            )
            .unwrap();
        }
        store
            .collection("target")
            .unwrap()
            .create_index("k", true)
            .unwrap();
        execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "target".into(),
                doc: json!({"_id": "old", "k": 9, "v": "old"}),
                vault: None,
            },
        )
        .unwrap();
        let out = execute_commit(
            &store,
            &WriteReq::Aggregate {
                coll: "source".into(),
                pipeline: vec![json!({"$out": "target"})],
                max_time_ms: None,
                database: "default".into(),
            },
        )
        .unwrap();
        assert_eq!(out["deleted"], 1);
        assert_eq!(out["inserted"], 2);
        assert_eq!(all(&store, "target").len(), 2);

        execute_commit(
            &store,
            &WriteReq::Update {
                coll: "source".into(),
                filter: json!({"_id": "a"}),
                update: json!({"$set": {"v": "updated"}}),
                multi: false,
                upsert: false,
                array_filters: Vec::new(),
                default_id: None,
                vault: None,
            },
        )
        .unwrap();
        let merged = execute_commit(
            &store,
            &WriteReq::Aggregate {
                coll: "source".into(),
                pipeline: vec![
                    json!({"$match": {"_id": "a"}}),
                    json!({"$merge": {"into": "target", "on": "_id"}}),
                ],
                max_time_ms: None,
                database: "default".into(),
            },
        )
        .unwrap();
        assert_eq!(merged["matched"], 1);
        assert_eq!(
            store
                .collection("target")
                .unwrap()
                .find_by_key("a")
                .unwrap()
                .unwrap()["v"],
            "updated"
        );
    }

    #[test]
    fn failed_timeseries_unique_write_leaves_no_partial_rows() {
        let (_dir, store) = setup();
        let settings = nonodb_core::timeseries::Settings {
            time_field: "ts".into(),
            ..Default::default()
        };
        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                encryption: None,
                coll: "metrics".into(),
                profile: CollectionProfile::TimeSeries,
                ttl_seconds: None,
                ttl_purge_history: None,
                timeseries: Some(settings),
                columnar: None,
            },
        )
        .unwrap();
        let c = store.collection("metrics").unwrap();
        c.create_index("k", true).unwrap();
        for (ts, k) in [(1, 1), (2, 2)] {
            execute_commit(
                &store,
                &WriteReq::Insert {
                    coll: "metrics".into(),
                    doc: json!({"ts": ts, "k": k}),
                    vault: None,
                },
            )
            .unwrap();
        }
        let mut wtxn = store.write_txn().unwrap();
        let mut replication = ReplicationContext {
            origin: None,
            changes: Vec::new(),
            ops: Vec::new(),
        };
        assert!(execute(
            &store,
            &mut wtxn,
            &WriteReq::Insert {
                coll: "metrics".into(),
                doc: json!({"ts": 3, "k": 1}),
                vault: None,
            },
            &mut replication,
        )
        .is_err());
        assert!(execute(
            &store,
            &mut wtxn,
            &WriteReq::Update {
                coll: "metrics".into(),
                filter: json!({"k": 2}),
                update: json!({"$set": {"k": 1}}),
                multi: false,
                upsert: false,
                array_filters: Vec::new(),
                default_id: None,
                vault: None,
            },
            &mut replication,
        )
        .is_err());
        wtxn.commit().unwrap();
        assert_eq!(c.count(&json!({})).unwrap(), 2);
        assert_eq!(c.count(&json!({"k": 1})).unwrap(), 1);
        assert_eq!(c.count(&json!({"k": 2})).unwrap(), 1);

        // A multi-update that makes two rows collide is rejected as a set
        // before any row is rewritten; committing the shared txn is safe.
        let mut wtxn = store.write_txn().unwrap();
        let mut replication = ReplicationContext {
            origin: None,
            changes: Vec::new(),
            ops: Vec::new(),
        };
        assert!(execute(
            &store,
            &mut wtxn,
            &WriteReq::Update {
                coll: "metrics".into(),
                filter: json!({}),
                update: json!({"$set": {"k": 5}}),
                multi: true,
                upsert: false,
                array_filters: Vec::new(),
                default_id: None,
                vault: None,
            },
            &mut replication,
        )
        .is_err());
        wtxn.commit().unwrap();
        assert_eq!(c.count(&json!({"k": 1})).unwrap(), 1);
        assert_eq!(c.count(&json!({"k": 2})).unwrap(), 1);
        assert_eq!(c.count(&json!({"k": 5})).unwrap(), 0);
    }

    #[test]
    fn out_and_merge_write_timeseries_targets() {
        let (_dir, store) = setup();
        let settings = nonodb_core::timeseries::Settings {
            time_field: "ts".into(),
            ..Default::default()
        };
        for name in ["source", "target"] {
            execute_commit(
                &store,
                &WriteReq::CreateCollection {
                    encryption: None,
                    coll: name.into(),
                    profile: CollectionProfile::TimeSeries,
                    ttl_seconds: None,
                    ttl_purge_history: None,
                    timeseries: Some(settings.clone()),
                    columnar: None,
                },
            )
            .unwrap();
        }
        let source = store.collection("source").unwrap();
        source
            .insert_one(json!({"ts": 1, "k": 1, "v": "a", "keep": true}))
            .unwrap();
        source
            .insert_one(json!({"ts": 2, "k": 2, "v": "b", "keep": false}))
            .unwrap();
        let target = store.collection("target").unwrap();
        target
            .insert_one(json!({"ts": 0, "k": 9, "old": true}))
            .unwrap();

        let out = execute_commit(
            &store,
            &WriteReq::Aggregate {
                coll: "source".into(),
                pipeline: vec![json!({"$match": {"keep": true}}), json!({"$out": "target"})],
                max_time_ms: None,
                database: "default".into(),
            },
        )
        .unwrap();
        assert_eq!(out["deleted"], 1);
        assert_eq!(out["inserted"], 1);
        let docs = all(&store, "target");
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0]["k"], 1);
        assert!(docs[0].get("old").is_none());

        target.create_index("k", true).unwrap();
        target
            .insert_one(json!({"ts": 5, "k": 2, "v": "old"}))
            .unwrap();
        source
            .insert_one(json!({"ts": 3, "k": 3, "v": "c"}))
            .unwrap();
        assert_eq!(source.count(&json!({"k": 3})).unwrap(), 1);
        let merged = execute_commit(
            &store,
            &WriteReq::Aggregate {
                coll: "source".into(),
                pipeline: vec![json!({"$merge": {"into": "target", "on": "k"}})],
                max_time_ms: None,
                database: "default".into(),
            },
        )
        .unwrap();
        assert_eq!(merged["matched"], 2);
        assert_eq!(merged["inserted"], 1);
        assert_eq!(all(&store, "target").len(), 3);
        assert_eq!(target.count(&json!({"k": 2, "v": "b"})).unwrap(), 1);
    }

    #[test]
    fn merge_updates_inserts_and_preserves_unique_index() {
        let (_dir, store) = setup();
        let source = store.collection("source").unwrap();
        source
            .insert_one(json!({"k": 1, "val": 2, "extra": "x"}))
            .unwrap();
        source.insert_one(json!({"k": 2, "val": 3})).unwrap();
        source.insert_one(json!({"k": 3, "val": 4})).unwrap();
        let target = store.collection("target").unwrap();
        target
            .insert_one(json!({"_id": "old", "k": 1, "keep": true, "val": 1}))
            .unwrap();
        target
            .create_indexes(&[IndexSpec {
                fields: vec!["k".to_string()],
                name: String::new(),
                directions: Vec::new(),
                unique: true,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            }])
            .unwrap();

        let out = execute_commit(
            &store,
            &WriteReq::Aggregate {
                coll: "source".to_string(),
                pipeline: vec![
                    json!({"$unset": "_id"}),
                    json!({"$merge": {
                        "into": "target",
                        "on": "k",
                        "whenMatched": "merge",
                        "whenNotMatched": "insert"
                    }}),
                ],
                max_time_ms: None,
                database: "default".to_string(),
            },
        )
        .unwrap();
        assert_eq!(out["matched"], 1);
        assert_eq!(out["inserted"], 2);
        let docs = all(&store, "target");
        assert_eq!(docs.len(), 3);
        let first = docs.iter().find(|doc| doc["k"] == 1).unwrap();
        assert_eq!(first["_id"], "old");
        assert_eq!(first["keep"], true);
        assert_eq!(first["val"], 2);
        assert_eq!(first["extra"], "x");

        let out = execute_commit(
            &store,
            &WriteReq::Aggregate {
                coll: "source".to_string(),
                pipeline: vec![
                    json!({"$unset": "_id"}),
                    json!({"$merge": {
                        "into": "target",
                        "on": "k",
                        "whenMatched": "replace",
                        "whenNotMatched": "discard"
                    }}),
                ],
                max_time_ms: None,
                database: "default".to_string(),
            },
        )
        .unwrap();
        assert_eq!(out["matched"], 3);
        assert_eq!(out["inserted"], 0);
        assert_eq!(out["skipped"], 0);
        let docs = all(&store, "target");
        assert_eq!(docs.len(), 3);
        let first = docs.iter().find(|doc| doc["k"] == 1).unwrap();
        assert_eq!(first["_id"], "old");
        assert_eq!(first["val"], 2);
        assert!(first.get("keep").is_none());

        let out = execute_commit(
            &store,
            &WriteReq::Aggregate {
                coll: "source".to_string(),
                pipeline: vec![
                    json!({"$unset": "_id"}),
                    json!({"$merge": {
                        "into": "target",
                        "on": "k",
                        "let": {"threshold": 100},
                        "whenMatched": [
                            {"$set": {
                                "val": {"$add": ["$val", "$$new.val"]},
                                "threshold": "$$threshold"
                            }},
                            {"$project": {"k": 1, "val": 1, "threshold": 1}}
                        ],
                        "whenNotMatched": "discard"
                    }}),
                ],
                max_time_ms: None,
                database: "default".to_string(),
            },
        )
        .unwrap();
        assert_eq!(out["matched"], 3);
        assert_eq!(out["modified"], 3);
        assert_eq!(out["inserted"], 0);
        let docs = all(&store, "target");
        assert_eq!(docs.len(), 3);
        for (k, expected) in [(1, 4), (2, 6), (3, 8)] {
            let doc = docs.iter().find(|doc| doc["k"] == k).unwrap();
            assert_eq!(doc["val"], expected);
            assert_eq!(doc["threshold"], 100);
        }

        let result = execute_commit(
            &store,
            &WriteReq::Aggregate {
                coll: "source".to_string(),
                pipeline: vec![
                    json!({"$unset": "_id"}),
                    json!({"$merge": {
                        "into": "target",
                        "on": "k",
                        "whenMatched": [{"$set": {"_id": "changed"}}]
                    }}),
                ],
                max_time_ms: None,
                database: "default".to_string(),
            },
        );
        assert!(result.is_err());
    }

    #[test]
    fn merge_failures_abort_the_transaction() {
        let (_dir, store) = setup();
        let source = store.collection("source").unwrap();
        source.insert_one(json!({"_id": "s1", "k": 1})).unwrap();
        let target = store.collection("target").unwrap();
        target.insert_one(json!({"_id": "old", "k": 1})).unwrap();
        target
            .create_indexes(&[IndexSpec {
                fields: vec!["k".to_string()],
                name: String::new(),
                directions: Vec::new(),
                unique: true,
                sparse: false,
                partial_filter_expression: None,
                include: Vec::new(),
                geo: false,
            }])
            .unwrap();

        let result = execute_commit(
            &store,
            &WriteReq::Aggregate {
                coll: "source".to_string(),
                pipeline: vec![
                    json!({"$unset": "_id"}),
                    json!({"$merge": {
                        "into": "target",
                        "on": "k",
                        "whenMatched": "fail"
                    }}),
                ],
                max_time_ms: None,
                database: "default".to_string(),
            },
        );
        assert!(result.is_err());
        let docs = all(&store, "target");
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0]["_id"], "old");
    }

    fn default_create_request(coll: &str) -> WriteReq {
        WriteReq::CreateCollection {
            coll: coll.into(),
            profile: crate::resolve_create_profile(None, false, false, false).unwrap(),
            encryption: None,
            ttl_seconds: None,
            ttl_purge_history: None,
            timeseries: None,
            columnar: Some(nonodb_core::columnar::Settings::default()),
        }
    }

    #[test]
    fn default_create_is_one_columnar_environment_with_atomic_writes() {
        let (dir, store) = setup();
        execute_commit(&store, &default_create_request("items")).unwrap();

        // Columnar profile in the single LMDB environment: no sharded catalog
        // and no per-collection shard directory exists.
        assert_eq!(
            store.collection_profile("items").unwrap(),
            Some(CollectionProfile::Columnar)
        );
        assert!(!dir.path().join("catalog.json").exists());
        assert!(!dir.path().join("items").exists());

        store
            .collection("items")
            .unwrap()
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

        execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "items".into(),
                doc: json!({"_id": "a", "sku": "A"}),
                vault: None,
            },
        )
        .unwrap();
        execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "items".into(),
                doc: json!({"_id": "b", "sku": "B"}),
                vault: None,
            },
        )
        .unwrap();

        // A duplicate on the unique non-`_id` index aborts the whole batch.
        let error = execute_commit(
            &store,
            &WriteReq::Batch {
                ops: vec![
                    WriteReq::Insert {
                        coll: "items".into(),
                        doc: json!({"_id": "c", "sku": "C"}),
                        vault: None,
                    },
                    WriteReq::Insert {
                        coll: "items".into(),
                        doc: json!({"_id": "d", "sku": "A"}),
                        vault: None,
                    },
                ],
            },
        )
        .unwrap_err();
        assert_eq!(error.code, "duplicate_key");
        let items = store.collection("items").unwrap();
        assert_eq!(items.count(&json!({})).unwrap(), 2);
        assert!(items.find_by_key("c").unwrap().is_none());
        assert!(items.find_by_key("d").unwrap().is_none());

        // The unique index still rejects a direct duplicate insert.
        let error = execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "items".into(),
                doc: json!({"_id": "e", "sku": "A"}),
                vault: None,
            },
        )
        .unwrap_err();
        assert_eq!(error.code, "duplicate_key");

        // A successful batch commits both documents atomically.
        execute_commit(
            &store,
            &WriteReq::Batch {
                ops: vec![
                    WriteReq::Insert {
                        coll: "items".into(),
                        doc: json!({"_id": "f", "sku": "F"}),
                        vault: None,
                    },
                    WriteReq::Insert {
                        coll: "items".into(),
                        doc: json!({"_id": "g", "sku": "G"}),
                        vault: None,
                    },
                ],
            },
        )
        .unwrap();
        assert_eq!(items.count(&json!({})).unwrap(), 4);
    }

    #[test]
    fn legacy_standard_profile_never_creates_a_standard_collection() {
        let (_dir, store) = setup();
        let profile = crate::resolve_create_profile(Some("standard"), false, false, false).unwrap();
        assert_eq!(profile, CollectionProfile::Columnar);
        execute_commit(
            &store,
            &WriteReq::CreateCollection {
                coll: "legacy".into(),
                profile,
                encryption: None,
                ttl_seconds: None,
                ttl_purge_history: None,
                timeseries: None,
                columnar: None,
            },
        )
        .unwrap();
        assert_eq!(
            store.collection_profile("legacy").unwrap(),
            Some(CollectionProfile::Columnar)
        );

        // Core keeps the legacy standard profile for fixtures/imports/backups.
        store
            .create_collection("imported", CollectionProfile::Standard)
            .unwrap();
        assert_eq!(
            store.collection_profile("imported").unwrap(),
            Some(CollectionProfile::Standard)
        );
    }

    #[test]
    fn implicit_write_create_is_columnar() {
        let (_dir, store) = setup();
        execute_commit(
            &store,
            &WriteReq::Insert {
                coll: "implicit".into(),
                doc: json!({"_id": "a"}),
                vault: None,
            },
        )
        .unwrap();
        assert_eq!(
            store.collection_profile("implicit").unwrap(),
            Some(CollectionProfile::Columnar)
        );
    }
}
