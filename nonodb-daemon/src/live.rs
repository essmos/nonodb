//! In-memory, connection-scoped live subscriptions.
//!
//! Live subscriptions never write to `_events`. The write transaction only
//! records the raw change; the condition is evaluated in a read transaction
//! after commit and the result is sent to the owning SSE/NDJSON stream. A guard
//! removes the subscription when the stream ends; a janitor removes half-open
//! connections after a fixed idle grace period.

use std::{
    cell::RefCell,
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, Instant},
};

use nonodb_core::{
    heed::{RoTxn, RwTxn},
    replication::ReplicationChange,
    subscriptions::Subscription,
    Collection, Store,
};
use serde_json::Value;
use tokio::sync::mpsc;

use crate::protocol::ApiError;

const IDLE_GRACE: Duration = Duration::from_secs(30);

static REGISTRY: OnceLock<Arc<LiveRegistry>> = OnceLock::new();

/// Writer-side wake-up for continuous `/v1/watch` streams.
static STREAM_NOTIFY: OnceLock<Arc<tokio::sync::Notify>> = OnceLock::new();

thread_local! {
    /// Raw changes recorded by the write transaction. They are evaluated only
    /// after a successful commit, or discarded when the transaction aborts, so
    /// no live filter/count runs inside the write transaction.
    static PENDING: RefCell<Vec<PendingChange>> = const { RefCell::new(Vec::new()) };
}

struct PendingChange {
    store_id: usize,
    coll: String,
    op: String,
    doc_id: String,
    before: Option<Value>,
    after: Option<Value>,
}

struct LiveObserver;

struct OutboxObserver;

impl nonodb_core::observer::OutboxObserver for OutboxObserver {
    fn observe_outbox(&self, event: &Value) {
        crate::writer::capture_outbox_event(event);
    }
}

impl nonodb_core::observer::ChangeObserver for LiveObserver {
    fn active(&self) -> bool {
        registry().has_any()
    }

    fn observe(
        &self,
        collection: &Collection<'_>,
        wtxn: &RwTxn<'_>,
        op: &str,
        id: &str,
        before: Option<&Value>,
        after: Option<&Value>,
    ) -> nonodb_core::Result<()> {
        crate::writer::capture_sql_replication(collection.name(), op, id, before, after);
        collect_pending(collection, wtxn, collection.name(), op, id, before, after)
            .map_err(|err| nonodb_core::Error::Query(err.message))
    }
}

/// Installs the daemon observer used by SQL writes.
pub fn install_observer() {
    nonodb_core::observer::set_change_observer(Some(Arc::new(LiveObserver)));
    nonodb_core::observer::set_outbox_observer(Some(Arc::new(OutboxObserver)));
}

pub fn registry() -> &'static Arc<LiveRegistry> {
    REGISTRY.get_or_init(LiveRegistry::new)
}

/// Records a raw change for post-commit live evaluation.
///
/// This is deliberately cheap: it does not open a count, filter or aggregate.
/// Only the registry membership check runs inside the write transaction.
pub fn collect_pending(
    target: &Collection<'_>,
    _wtxn: &RwTxn<'_>,
    coll: &str,
    op: &str,
    doc_id: &str,
    before: Option<&Value>,
    after: Option<&Value>,
) -> Result<(), ApiError> {
    if !registry().has_coll(target.store_id(), coll) {
        return Ok(());
    }
    PENDING.with(|slot| {
        slot.borrow_mut().push(PendingChange {
            store_id: target.store_id(),
            coll: coll.to_string(),
            op: op.to_string(),
            doc_id: doc_id.to_string(),
            before: before.cloned(),
            after: after.cloned(),
        })
    });
    Ok(())
}

/// Wakes `watch`/`_events` streams after a successful commit so they do not
/// have to wait for their polling interval.
pub fn notify_streams() {
    stream_notify().notify_waiters();
}

/// Global wake-up handle shared by every continuous stream.
pub fn stream_notify() -> &'static Arc<tokio::sync::Notify> {
    STREAM_NOTIFY.get_or_init(|| Arc::new(tokio::sync::Notify::new()))
}

/// Runs the post-commit hooks for a committed write transaction.
pub fn after_commit(store: &Store) {
    dispatch_pending(store);
    notify_streams();
}

/// Evaluates recorded live changes in a read transaction after commit.
///
/// The write transaction is already over, so the filter/count work cannot
/// lengthen it. A failed read is logged; live mode has no replay guarantee.
pub fn dispatch_pending(store: &Store) {
    let pending = PENDING.with(|slot| std::mem::take(&mut *slot.borrow_mut()));
    if pending.is_empty() {
        return;
    }
    let mut evaluated = Vec::new();
    match store.read_txn() {
        Ok(rtxn) => {
            for change in pending {
                if change.store_id != store.id() {
                    continue;
                }
                let target = match store.collection_at(&rtxn, &change.coll) {
                    Ok(Some(target)) => target,
                    Ok(None) => continue,
                    Err(error) => {
                        tracing::warn!(error = %error, "live collection read failed");
                        continue;
                    }
                };
                match registry().collect(
                    &target,
                    &rtxn,
                    &change.coll,
                    &change.op,
                    &change.doc_id,
                    change.before.as_ref(),
                    change.after.as_ref(),
                ) {
                    Ok(mut events) => evaluated.append(&mut events),
                    Err(error) => {
                        tracing::warn!(error = %error.message, "live evaluation failed");
                    }
                }
            }
            if let Err(error) = rtxn.commit() {
                tracing::warn!(error = %error, "live read transaction commit failed");
            }
        }
        Err(error) => {
            tracing::warn!(error = %error, "live read transaction failed");
            return;
        }
    }
    registry().dispatch(evaluated);
}

/// Drops collected live events when the transaction aborts.
pub fn discard_pending() {
    PENDING.with(|slot| slot.borrow_mut().clear());
}

/// Notifies local live streams after a replica applied a replication
/// transaction. This never writes `_events` and never re-evaluates persistent
/// subscriptions; the primary already produced those events.
pub fn notify_applied(store: &Store, changes: &[ReplicationChange]) -> Result<(), String> {
    if !registry().has_any() {
        return Ok(());
    }
    let rtxn = store.read_txn().map_err(|error| error.to_string())?;
    let mut pending = Vec::new();
    for change in changes {
        let Some(target) = store
            .collection_at(&rtxn, &change.collection)
            .map_err(|error| error.to_string())?
        else {
            continue;
        };
        pending.extend(
            registry()
                .collect(
                    &target,
                    &rtxn,
                    &change.collection,
                    &change.op,
                    &change.id,
                    change.before.as_ref(),
                    change.after.as_ref(),
                )
                .map_err(|error| error.message)?,
        );
    }
    rtxn.commit().map_err(|error| error.to_string())?;
    registry().dispatch(pending);
    Ok(())
}

pub struct LiveRegistry {
    inner: Mutex<Inner>,
    next_id: AtomicU64,
}

struct Inner {
    subs: HashMap<u64, LiveSub>,
}

struct LiveSub {
    store_id: usize,
    coll: String,
    subscription: Subscription,
    tx: mpsc::Sender<Value>,
    last_seen: Instant,
}

pub struct PendingLive {
    id: u64,
    event: Value,
}

pub struct LiveGuard {
    registry: Arc<LiveRegistry>,
    id: u64,
}

impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.registry.remove(self.id);
    }
}

impl LiveRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner {
                subs: HashMap::new(),
            }),
            next_id: AtomicU64::new(1),
        })
    }

    pub fn register(
        self: &Arc<Self>,
        store_id: usize,
        coll: String,
        mut subscription: Subscription,
        tx: mpsc::Sender<Value>,
    ) -> (u64, LiveGuard) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        if subscription.name.is_empty() {
            subscription.name = format!("live-{id}");
        }
        subscription.last_matched = false;
        let mut inner = self.inner.lock().expect("live registry poisoned");
        inner.subs.insert(
            id,
            LiveSub {
                store_id,
                coll,
                subscription,
                tx,
                last_seen: Instant::now(),
            },
        );
        let guard = LiveGuard {
            registry: self.clone(),
            id,
        };
        (id, guard)
    }

    pub fn has_any(&self) -> bool {
        let inner = self.inner.lock().expect("live registry poisoned");
        !inner.subs.is_empty()
    }

    pub fn has_coll(&self, store_id: usize, coll: &str) -> bool {
        let inner = self.inner.lock().expect("live registry poisoned");
        inner
            .subs
            .values()
            .any(|sub| sub.store_id == store_id && sub.coll == coll)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn collect(
        &self,
        target: &Collection<'_>,
        wtxn: &RoTxn<'_>,
        coll: &str,
        op: &str,
        doc_id: &str,
        before: Option<&Value>,
        after: Option<&Value>,
    ) -> Result<Vec<PendingLive>, ApiError> {
        let store_id = target.store_id();
        let mut inner = self.inner.lock().expect("live registry poisoned");
        if inner.subs.is_empty() {
            return Ok(Vec::new());
        }
        let mut pending = Vec::new();
        for (id, sub) in &mut inner.subs {
            if sub.store_id != store_id || sub.coll != coll || !sub.subscription.watches_op(op) {
                continue;
            }
            let condition_doc = if op == "delete" { before } else { after };
            let doc_matches = sub.subscription.filter.is_null()
                || sub
                    .subscription
                    .filter
                    .as_object()
                    .is_some_and(|object| object.is_empty())
                || condition_doc
                    .is_some_and(|doc| nonodb_core::query::matches(doc, &sub.subscription.filter));
            let (count_matches, count) = match &sub.subscription.count {
                Some(condition) => {
                    let count = target.count_in(wtxn, &condition.filter)? as u64;
                    (condition.matches(count), Some(count))
                }
                None => (true, None),
            };
            let matched = doc_matches && count_matches;
            let should_emit = matched && (!sub.subscription.once || !sub.subscription.last_matched);
            if should_emit {
                pending.push(PendingLive {
                    id: *id,
                    event: sub
                        .subscription
                        .event(coll, op, doc_id, before, after, count),
                });
            }
            sub.subscription.last_matched = matched;
        }
        Ok(pending)
    }

    pub fn dispatch(&self, pending: Vec<PendingLive>) {
        for item in pending {
            let tx = {
                let mut inner = self.inner.lock().expect("live registry poisoned");
                inner.subs.get_mut(&item.id).map(|sub| {
                    sub.last_seen = Instant::now();
                    sub.tx.clone()
                })
            };
            let Some(tx) = tx else {
                continue;
            };
            if tx.try_send(item.event).is_err() {
                // Slow or disconnected stream: drop it rather than growing an
                // unbounded writer-side queue.
                self.remove(item.id);
            }
        }
    }

    pub fn touch(&self, id: u64) {
        let mut inner = self.inner.lock().expect("live registry poisoned");
        if let Some(sub) = inner.subs.get_mut(&id) {
            sub.last_seen = Instant::now();
        }
    }

    pub fn remove(&self, id: u64) {
        let mut inner = self.inner.lock().expect("live registry poisoned");
        inner.subs.remove(&id);
    }

    pub fn start_janitor(self: &Arc<Self>) {
        let registry = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let now = Instant::now();
                let mut inner = registry.inner.lock().expect("live registry poisoned");
                inner
                    .subs
                    .retain(|_, sub| now.duration_since(sub.last_seen) <= IDLE_GRACE);
            }
        });
    }
}
