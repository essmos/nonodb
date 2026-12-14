//! Background `force_sync` for interval durability.
//!
//! With `NONODB_SYNC_INTERVAL_MS` set, [`nonodb_core::Store`] opens LMDB with
//! `NO_SYNC`, so a commit copies pages into the memory map but does not touch
//! the disk. This thread turns that into a bounded-loss window: it syncs at most
//! every `N` milliseconds, and only when a commit actually happened since the
//! last sync, so an idle daemon never writes.
//!
//! `Durability::Full` requests keep calling `force_sync` themselves; this thread
//! is only responsible for writes that asked for less.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nonodb_core::Store;

/// Whether a syncer is needed for an environment opened with `policy`.
///
/// `Unsafe` deliberately wins: with `NONODB_ALLOW_UNSAFE_WRITES=1` and an
/// interval set, the operator asked for a crash to lose data, and a background
/// thread writing to disk on their behalf would contradict that (and the docs).
pub fn should_start(policy: nonodb_core::SyncPolicy) -> bool {
    matches!(policy, nonodb_core::SyncPolicy::Interval)
}

/// Starts the syncer when interval durability is enabled.
pub fn start(
    store: Arc<Store>,
    database: String,
    stop: Arc<AtomicBool>,
) -> Option<std::thread::JoinHandle<()>> {
    // Ask the environment, not the process: the store already resolved
    // `NONODB_ALLOW_UNSAFE_WRITES` and `NONODB_SYNC_INTERVAL_MS` when it opened,
    // and only it knows whether unsafe won.
    if !should_start(store.sync_policy()) {
        return None;
    }
    let interval_ms = nonodb_core::sync_interval_ms();
    std::thread::Builder::new()
        .name(format!("nonodb-sync-{database}"))
        .spawn(move || run(store, database, stop, Duration::from_millis(interval_ms)))
        .ok()
}

/// Syncs once if a commit since the last call asked for less than `full`.
///
/// Returns `true` when a sync was performed. Split out from [`run`] so the
/// "only sync when there is something to sync" rule is testable without timers.
fn sync_once(store: &Store) -> bool {
    sync_with(store, || store.force_sync())
}

/// The body of one interval pass, with the sync itself injectable so a failing
/// `force_sync` can be tested without breaking a real environment.
fn sync_with(store: &Store, sync: impl FnOnce() -> nonodb_core::Result<()>) -> bool {
    let pending = store.take_unsynced_writes();
    if pending == 0 {
        return false;
    }
    let started = std::time::Instant::now();
    match sync() {
        Ok(()) => {
            crate::metrics::inc(&crate::metrics::SYNC_INTERVAL_RUNS);
            crate::metrics::add(
                &crate::metrics::SYNC_INTERVAL_NS,
                started.elapsed().as_nanos() as u64,
            );
            true
        }
        Err(error) => {
            // Hand the obligation back: the next tick must retry, otherwise a
            // single transient error would leave these commits unsynced until
            // some unrelated write arrives.
            store.restore_unsynced_writes(pending);
            crate::metrics::inc(&crate::metrics::SYNC_INTERVAL_FAILURES);
            tracing::warn!(error = %error, "interval sync failed");
            false
        }
    }
}

fn run(store: Arc<Store>, database: String, stop: Arc<AtomicBool>, interval: Duration) {
    // Sleep in slices so shutdown does not wait a full interval.
    let slice = interval.min(Duration::from_millis(50));
    let mut slept = Duration::ZERO;
    while !stop.load(Ordering::Relaxed) {
        std::thread::sleep(slice);
        slept += slice;
        if slept < interval {
            continue;
        }
        slept = Duration::ZERO;
        let _ = &database;
        sync_once(&store);
        sync_shards(&store);
    }
    // A clean shutdown should not leave committed-but-unsynced writes behind.
    sync_once(&store);
    sync_shards(&store);
}

/// Interval pass for cached shard environments.
///
/// Sharded requests bypass the per-database writer queue, so their commits are
/// recorded on each shard store instead of the root store. The same interval
/// contract must still flush them.
fn sync_shards(store: &Store) {
    let started = std::time::Instant::now();
    let (synced, failed) = crate::sharding::sync_cached_shards(store.env().path());
    if synced > 0 {
        crate::metrics::inc(&crate::metrics::SYNC_INTERVAL_RUNS);
        crate::metrics::add(
            &crate::metrics::SYNC_INTERVAL_NS,
            started.elapsed().as_nanos() as u64,
        );
    }
    if failed > 0 {
        crate::metrics::inc(&crate::metrics::SYNC_INTERVAL_FAILURES);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nonodb_core::SyncPolicy;

    fn store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::TempDir::new().unwrap();
        let store = Store::open(dir.path()).unwrap();
        (dir, store)
    }

    #[test]
    fn only_the_interval_policy_needs_a_syncer() {
        assert!(should_start(SyncPolicy::Interval));
        assert!(!should_start(SyncPolicy::PerCommit));
        assert!(
            !should_start(SyncPolicy::Unsafe),
            "unsafe wins: no background thread may sync on the operator's behalf"
        );
    }

    #[test]
    fn idle_daemon_does_not_sync() {
        let (_dir, store) = store();
        assert!(!sync_once(&store), "no writes since the last sync");
    }

    #[test]
    fn unsynced_commits_trigger_one_sync() {
        let (_dir, store) = store();
        store.note_unsynced();
        store.note_unsynced();
        assert!(sync_once(&store));
        assert!(
            !sync_once(&store),
            "the counter is drained, so a second pass has nothing to do"
        );
    }

    #[test]
    fn a_failed_sync_keeps_the_obligation() {
        let (_dir, store) = store();
        store.note_unsynced();
        store.note_unsynced();
        let mut failed = false;
        assert!(!sync_with(&store, || {
            failed = true;
            Err(nonodb_core::Error::Query("disk on fire".into()))
        }));
        assert!(failed);
        assert_eq!(
            store.take_unsynced_writes(),
            2,
            "a failed sync must leave the pending count for the next tick"
        );
        store.restore_unsynced_writes(2);
    }

    #[test]
    fn two_stores_do_not_share_pending_writes() {
        let (_dir_a, a) = store();
        let (_dir_b, b) = store();
        a.note_unsynced();
        a.note_unsynced();
        b.note_unsynced();

        assert_eq!(b.take_unsynced_writes(), 1, "draining B must not touch A");
        assert_eq!(a.take_unsynced_writes(), 2, "A still owes both commits");
    }
}
