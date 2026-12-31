//! Multi-database runtime: one LMDB environment and writer per open database.
//!
//! Databases are discovered from the data root and opened lazily. A bounded
//! number of environments stay open; idle environments without active requests
//! are evicted when another database needs to be opened.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::{mpsc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nonodb_core::Store;
use tokio::sync::{Mutex as AsyncMutex, RwLock};

use crate::analytics::AnalyticsManager;
use crate::auto_index::AutoIndexer;
use crate::cache::QueryCache;
use crate::protocol::ApiError;
use crate::quota::Quota;
use crate::writer::{self, WriteJob};

pub const DEFAULT_DATABASE: &str = "default";
const RESERVED: &[&str] = &["v1", "healthz", "metrics", "gui", "db", "api"];

fn invalid(message: impl Into<String>) -> ApiError {
    ApiError {
        code: "invalid_query".into(),
        message: message.into(),
        details: None,
    }
}

fn max_open_databases() -> usize {
    std::env::var("NONODB_MAX_OPEN_DATABASES")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(64)
}

const DEFAULT_ONLINE_COMPACTION_PARALLELISM: usize = 1;
const MAX_ONLINE_COMPACTION_PARALLELISM: usize = 16;

fn parse_online_compaction_parallelism(raw: Option<&str>) -> usize {
    raw.and_then(|value| value.trim().parse::<usize>().ok())
        .map(|value| value.clamp(1, MAX_ONLINE_COMPACTION_PARALLELISM))
        .unwrap_or(DEFAULT_ONLINE_COMPACTION_PARALLELISM)
}

fn online_compaction_parallelism() -> usize {
    let raw = std::env::var("NONODB_TS_ONLINE_COMPACT_PARALLEL").ok();
    parse_online_compaction_parallelism(raw.as_deref())
}

pub struct DatabaseRuntime {
    pub store: Arc<Store>,
    pub write_tx: mpsc::Sender<WriteJob>,
    pub cache: Arc<QueryCache>,
    pub auto_index: Arc<AutoIndexer>,
    pub quota: Arc<Quota>,
    pub analytics: Arc<AnalyticsManager>,
    stop: Arc<AtomicBool>,
    /// Number of request guards currently holding this runtime.
    ///
    /// The default runtime is shared through `AppState` (which is cloned per
    /// request), so `Arc::strong_count` alone cannot distinguish a live
    /// request from the router state. This counter makes idleness explicit.
    active_requests: AtomicUsize,
    writer: Mutex<Option<std::thread::JoinHandle<()>>>,
    maintenance: Mutex<Option<std::thread::JoinHandle<()>>>,
    webhooks: Mutex<Option<std::thread::JoinHandle<()>>>,
    snapshots: Mutex<Option<std::thread::JoinHandle<()>>>,
    wal: Mutex<Option<std::thread::JoinHandle<()>>>,
    sync: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl DatabaseRuntime {
    /// True while the dedicated writer thread is still running.
    pub fn writer_alive(&self) -> bool {
        self.writer
            .lock()
            .ok()
            .and_then(|handle| handle.as_ref().map(|handle| !handle.is_finished()))
            .unwrap_or(false)
    }

    pub fn active_requests(&self) -> usize {
        self.active_requests.load(Ordering::Acquire)
    }

    /// A request guard keeps the runtime alive for the duration of a request.
    pub fn request_guard(self: &Arc<Self>) -> RuntimeRequestGuard {
        RuntimeRequestGuard::new(self.clone())
    }
}

/// Counts one in-flight request (or task) against a `DatabaseRuntime`.
///
/// Clones of an `AppState` carry their own guard, so any handler or spawned
/// task that keeps using the store also keeps the database non-idle until it
/// drops. The online compactor only evicts a runtime when this count is zero.
pub struct RuntimeRequestGuard {
    runtime: Arc<DatabaseRuntime>,
}

impl RuntimeRequestGuard {
    pub fn new(runtime: Arc<DatabaseRuntime>) -> Self {
        runtime.active_requests.fetch_add(1, Ordering::AcqRel);
        Self { runtime }
    }

    pub fn runtime(&self) -> &DatabaseRuntime {
        &self.runtime
    }

    /// Creates another guard for the same runtime (used by `AppState::clone`).
    pub fn clone_guard(&self) -> Self {
        Self::new(self.runtime.clone())
    }
}

impl Drop for RuntimeRequestGuard {
    fn drop(&mut self) {
        self.runtime.active_requests.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Drop for DatabaseRuntime {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.analytics.shutdown();
        if let Some(handle) = self.maintenance.lock().expect("maintenance lock").take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.webhooks.lock().expect("webhooks lock").take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.snapshots.lock().expect("snapshots lock").take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.wal.lock().expect("wal lock").take() {
            let _ = handle.join();
        }
        // The writer goes first: it can still be inside `run_batch` when `stop`
        // is set, and a `relaxed` commit from that batch would otherwise land
        // after the syncer's final pass and never reach the disk.
        if let Some(handle) = self.writer.lock().expect("writer lock").take() {
            let _ = handle.join();
        }
        if let Some(handle) = self.sync.lock().expect("sync lock").take() {
            let _ = handle.join();
        }
    }
}

pub struct Databases {
    root: PathBuf,
    known: RwLock<HashSet<String>>,
    runtimes: RwLock<HashMap<String, Arc<DatabaseRuntime>>>,
    /// Per-database lock serializing open/close/compaction/restore for one
    /// name without blocking operations on other databases.
    name_locks: std::sync::Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
    /// Names whose online compaction currently owns the runtime/name lock.
    /// `get` returns a typed busy error instead of waiting for the copy.
    compacting: std::sync::Mutex<HashSet<String>>,
    max_open: usize,
}

pub(crate) struct CompactingGuard<'a> {
    databases: &'a Databases,
    name: String,
}

impl<'a> CompactingGuard<'a> {
    fn new(databases: &'a Databases, name: &str) -> Self {
        if let Ok(mut compacting) = databases.compacting.lock() {
            compacting.insert(name.to_string());
        }
        Self {
            databases,
            name: name.to_string(),
        }
    }
}

impl Drop for CompactingGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut compacting) = self.databases.compacting.lock() {
            compacting.remove(&self.name);
        }
    }
}

fn database_compacting(name: &str) -> ApiError {
    ApiError {
        code: "database_compacting".into(),
        message: format!("database `{name}` is being compacted; retry shortly"),
        details: None,
    }
}

impl Databases {
    fn database_lock(&self, name: &str) -> Arc<AsyncMutex<()>> {
        let mut locks = self.name_locks.lock().expect("database name locks");
        locks
            .entry(name.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    pub fn open(root: impl AsRef<Path>) -> Result<Arc<Self>, String> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root).map_err(|e| format!("create data root: {e}"))?;
        cleanup_dropped(&root);
        migrate_legacy(&root)?;
        let me = Arc::new(Self {
            root,
            known: RwLock::new(HashSet::new()),
            runtimes: RwLock::new(HashMap::new()),
            name_locks: std::sync::Mutex::new(HashMap::new()),
            compacting: std::sync::Mutex::new(HashSet::new()),
            max_open: max_open_databases(),
        });

        let mut known = HashSet::new();
        known.insert(DEFAULT_DATABASE.to_string());
        for entry in fs::read_dir(&me.root).map_err(|e| format!("read data root: {e}"))? {
            let entry = entry.map_err(|e| e.to_string())?;
            if !entry.file_type().map_err(|e| e.to_string())?.is_dir() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().to_string();
            if validate_name(&name).is_ok()
                && nonodb_core::store::has_database_artifacts(&entry.path())
            {
                known.insert(name);
            }
        }
        let default = start_runtime(&me.root, DEFAULT_DATABASE)?;
        let mut runtimes = HashMap::new();
        runtimes.insert(DEFAULT_DATABASE.to_string(), Arc::new(default));
        *me.known.try_write().map_err(|e| e.to_string())? = known;
        *me.runtimes.try_write().map_err(|e| e.to_string())? = runtimes;
        Ok(me)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn is_compacting(&self, name: &str) -> bool {
        self.compacting
            .lock()
            .map(|compacting| compacting.contains(name))
            .unwrap_or(false)
    }

    #[cfg(test)]
    pub(crate) fn begin_compacting_for_test(&self, name: &str) -> CompactingGuard<'_> {
        CompactingGuard::new(self, name)
    }

    #[cfg(test)]
    pub(crate) async fn take_runtime_for_test(&self, name: &str) -> Option<Arc<DatabaseRuntime>> {
        self.runtimes.write().await.remove(name)
    }

    #[cfg(test)]
    pub(crate) async fn restore_runtime_for_test(&self, name: &str, runtime: Arc<DatabaseRuntime>) {
        self.runtimes
            .write()
            .await
            .insert(name.to_string(), runtime);
    }

    /// Returns the open runtime without opening/evicting anything or waiting
    /// for a compaction. Used by health/metrics endpoints during maintenance.
    pub(crate) async fn runtime_if_open(&self, name: &str) -> Option<Arc<DatabaseRuntime>> {
        self.runtimes.read().await.get(name).cloned()
    }

    pub async fn get(&self, name: &str) -> Result<Arc<DatabaseRuntime>, ApiError> {
        validate_name(name).map_err(invalid)?;
        if let Some(runtime) = self.runtimes.read().await.get(name).cloned() {
            return Ok(runtime);
        }
        if self.is_compacting(name) {
            return Err(database_compacting(name));
        }

        let name_lock = self.database_lock(name);
        let _open_guard = match name_lock.try_lock() {
            Ok(guard) => guard,
            Err(_) => {
                if self.is_compacting(name) {
                    return Err(database_compacting(name));
                }
                // An ordinary concurrent open/restore may finish shortly; wait
                // briefly but never block for a whole compaction.
                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    if self.is_compacting(name) {
                        return Err(database_compacting(name));
                    }
                    match tokio::time::timeout(Duration::from_millis(50), name_lock.lock()).await {
                        Ok(guard) => break guard,
                        Err(_) if Instant::now() >= deadline => {
                            return Err(ApiError {
                                code: "database_busy".into(),
                                message: format!("database `{name}` is busy; retry shortly"),
                                details: None,
                            });
                        }
                        Err(_) => {}
                    }
                }
            }
        };
        if let Some(runtime) = self.runtimes.read().await.get(name).cloned() {
            return Ok(runtime);
        }
        if self.is_compacting(name) {
            return Err(database_compacting(name));
        }
        if !self.known.read().await.contains(name) {
            return Err(ApiError {
                code: "not_found".into(),
                message: format!("database `{name}` does not exist"),
                details: None,
            });
        }

        let evicted = {
            let mut guard = self.runtimes.write().await;
            let mut evicted = Vec::new();
            if guard.len() >= self.max_open {
                let mut candidates: Vec<String> = guard
                    .iter()
                    .filter(|(candidate, runtime)| {
                        candidate.as_str() != name
                            && Arc::strong_count(runtime) == 1
                            && !self
                                .root
                                .join(candidate.as_str())
                                .join(crate::maintenance::COMPACT_REQUEST_FILE)
                                .is_file()
                    })
                    .map(|(candidate, _)| candidate.clone())
                    .collect();
                // Prefer evicting a non-default database: default is the most
                // frequently used and reopening it triggers compaction checks.
                candidates.sort_by_key(|candidate| candidate == DEFAULT_DATABASE);
                for candidate in candidates {
                    if guard.len() < self.max_open {
                        break;
                    }
                    if let Some(runtime) = guard.remove(&candidate) {
                        evicted.push(runtime);
                    }
                }
            }
            if guard.len() >= self.max_open {
                return Err(ApiError {
                    code: "database_limit".into(),
                    message: format!(
                        "too many open databases (limit {}); set NONODB_MAX_OPEN_DATABASES or close idle clients",
                        self.max_open
                    ),
                    details: None,
                    });
            }
            evicted
        };
        if !evicted.is_empty() {
            tokio::task::spawn_blocking(move || drop(evicted))
                .await
                .map_err(|e| ApiError::internal(format!("database eviction join error: {e}")))?;
        }

        let root = self.root.clone();
        let name_owned = name.to_string();
        let name_for_open = name_owned.clone();
        let runtime = tokio::task::spawn_blocking(move || start_runtime(&root, &name_for_open))
            .await
            .map_err(|e| ApiError::internal(format!("database open join error: {e}")))?
            .map_err(ApiError::internal)?;
        let runtime = Arc::new(runtime);
        self.runtimes
            .write()
            .await
            .insert(name_owned, runtime.clone());
        Ok(runtime)
    }

    /// Compacts one database while it has no active request holding its runtime.
    ///
    /// The runtime is removed from the pool, its writer/maintenance threads are
    /// joined (which closes the LMDB environment), the file is compacted, and a
    /// fresh runtime is started. If a request already cloned the runtime, the
    /// function returns `Ok(None)` and leaves it untouched.
    pub async fn compact_idle_database(
        &self,
        name: &str,
    ) -> Result<Option<nonodb_core::store::CompactReport>, String> {
        validate_name(name)?;
        let path = self.root.join(name);
        if !path
            .join(crate::maintenance::COMPACT_REQUEST_FILE)
            .is_file()
        {
            return Ok(None);
        }
        let name_lock = self.database_lock(name);
        let _open_guard = name_lock.lock().await;
        if !path
            .join(crate::maintenance::COMPACT_REQUEST_FILE)
            .is_file()
        {
            return Ok(None);
        }
        let mut removed = self.runtimes.write().await.remove(name);
        let had_runtime = removed.is_some();
        if let Some(runtime) = removed.as_ref() {
            if runtime.active_requests() > 0 || Arc::strong_count(runtime) > 1 {
                if let Some(runtime) = removed.take() {
                    self.runtimes
                        .write()
                        .await
                        .insert(name.to_string(), runtime);
                }
                return Ok(None);
            }
        }
        // The runtime is idle and removed: mark the database compacting now so
        // a concurrent `get` fails fast with `database_compacting` instead of
        // waiting for the whole copy and reopen under `name_lock`.
        let _compacting = CompactingGuard::new(self, name);
        if let Some(runtime) = removed.take() {
            // Joining the runtime threads and waiting for every Store handle
            // to close can block; keep it off the async worker thread.
            tokio::task::spawn_blocking(move || {
                let env = runtime.store.env().clone();
                drop(runtime);
                env.prepare_for_closing().wait();
            })
            .await
            .map_err(|e| format!("database teardown join error: {e}"))?;
        }
        let compact_path = path.clone();
        let report = tokio::task::spawn_blocking(move || {
            crate::maintenance::compact_if_requested(&compact_path)
        })
        .await
        .map_err(|e| format!("compaction task join error: {e}"))?;
        let mut reopen_error = None;
        if had_runtime {
            let startup = tokio::task::spawn_blocking({
                let root = self.root.clone();
                let name = name.to_string();
                move || start_runtime(&root, &name)
            })
            .await
            .map_err(|e| format!("database reopen join error: {e}"))?;
            match startup {
                Ok(runtime) => {
                    self.runtimes
                        .write()
                        .await
                        .insert(name.to_string(), Arc::new(runtime));
                }
                Err(error) => reopen_error = Some(error),
            }
        }
        if let Some(error) = reopen_error {
            return match report {
                Ok(_) => Err(format!(
                    "database `{name}` reopen after compaction failed: {error}"
                )),
                Err(compact_error) => Err(format!(
                    "compaction failed ({compact_error}) and reopening `{name}` failed: {error}"
                )),
            };
        }
        report
    }

    /// Watches for offline-compaction markers and compacts idle databases.
    pub fn start_online_compactor(self: &Arc<Self>) {
        let interval = std::env::var("NONODB_TS_ONLINE_COMPACT_INTERVAL_SECS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(30);
        if interval == 0 {
            return;
        }
        let parallelism = online_compaction_parallelism();
        let databases = self.clone();
        tokio::spawn(async move {
            let in_flight = Arc::new(std::sync::Mutex::new(HashSet::<String>::new()));
            let skip_warn_state =
                Arc::new(std::sync::Mutex::new(HashMap::<String, Instant>::new()));
            // Bound concurrent online compactions and their blocking
            // teardown/copy/reopen workers when many databases carry a marker.
            let compaction_permits = Arc::new(tokio::sync::Semaphore::new(parallelism));
            loop {
                tokio::time::sleep(Duration::from_secs(interval)).await;
                let names: Vec<String> = databases.known.read().await.iter().cloned().collect();
                for name in names {
                    let path = databases.root.join(&name);
                    let marker = path.join(crate::maintenance::COMPACT_REQUEST_FILE);
                    if !marker.is_file() {
                        continue;
                    }
                    if let Some(reason) = crate::maintenance::compaction_backoff_reason(&path) {
                        crate::metrics::inc(&crate::metrics::TS_COMPACTION_BACKOFFS);
                        if crate::maintenance::compaction_attempt_limit_reached(&path) {
                            crate::metrics::inc(&crate::metrics::TS_COMPACTION_EXHAUSTED);
                            tracing::warn!(
                                database = %name,
                                reason = %reason,
                                "skipping online compaction: attempt limit reached; marker retained for operator"
                            );
                        } else {
                            tracing::debug!(
                                database = %name,
                                reason = %reason,
                                "skipping online compaction while request is in backoff"
                            );
                        }
                        continue;
                    }
                    {
                        let mut flight = in_flight.lock().expect("online compaction in-flight set");
                        if flight.contains(&name) {
                            continue;
                        }
                        flight.insert(name.clone());
                    }
                    let databases = databases.clone();
                    let in_flight = in_flight.clone();
                    let skip_warn_state = skip_warn_state.clone();
                    let compaction_permits = compaction_permits.clone();
                    tokio::spawn(async move {
                        let Ok(_permit) = compaction_permits.acquire_owned().await else {
                            in_flight
                                .lock()
                                .expect("online compaction in-flight set")
                                .remove(&name);
                            return;
                        };
                        let result = databases.compact_idle_database(&name).await;
                        in_flight
                            .lock()
                            .expect("online compaction in-flight set")
                            .remove(&name);
                        match result {
                            Ok(Some(report)) => tracing::info!(
                                database = %name,
                                before = report.before_bytes,
                                after = report.after_bytes,
                                "compacted idle database online"
                            ),
                            Ok(None) => {
                                if marker.is_file() {
                                    let should_warn = {
                                        let mut last = skip_warn_state
                                            .lock()
                                            .expect("online compaction skip log state");
                                        let now = Instant::now();
                                        let warn = last.get(&name).is_none_or(|at| {
                                            now.duration_since(*at) >= Duration::from_secs(300)
                                        });
                                        if warn {
                                            last.insert(name.clone(), now);
                                        }
                                        warn
                                    };
                                    if should_warn {
                                        crate::metrics::inc(&crate::metrics::TS_COMPACTION_SKIPS);
                                        tracing::warn!(
                                            database = %name,
                                            "skipping online compaction: database is not idle (active requests, streams or lock contention)"
                                        );
                                    } else {
                                        tracing::debug!(
                                            database = %name,
                                            "still skipping online compaction: database is not idle"
                                        );
                                    }
                                }
                            }
                            Err(error) => tracing::warn!(
                                database = %name,
                                error = %error,
                                "online compaction failed; keeping request marker"
                            ),
                        }
                    });
                }
            }
        });
    }

    pub async fn default_runtime(&self) -> Result<Arc<DatabaseRuntime>, ApiError> {
        self.get(DEFAULT_DATABASE).await
    }

    pub async fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.known.read().await.iter().cloned().collect();
        names.sort();
        names
    }

    pub async fn create(&self, name: &str) -> Result<(), ApiError> {
        validate_name(name).map_err(invalid)?;
        if name == DEFAULT_DATABASE {
            self.default_runtime().await?;
            return Ok(());
        }
        let mut known = self.known.write().await;
        if known.contains(name) {
            return Err(invalid(format!("database `{name}` already exists")));
        }
        let path = self.root.join(name);
        fs::create_dir_all(&path)
            .map_err(|e| ApiError::internal(format!("create database directory: {e}")))?;
        // Initialize data.mdb so the database survives a restart even if it was
        // never queried after creation.
        Store::open(&path).map_err(|e| ApiError::internal(format!("create database: {e}")))?;
        known.insert(name.to_string());
        Ok(())
    }

    /// Installs a verified `data.mdb` as a new database without replacing or
    /// opening a live environment. The caller must verify the file first.
    pub async fn import_database(&self, name: &str, source: &Path) -> Result<(), ApiError> {
        validate_name(name).map_err(invalid)?;
        let name_lock = self.database_lock(name);
        let _guard = name_lock.lock().await;
        if self.known.read().await.contains(name) {
            return Err(invalid(format!("database `{name}` already exists")));
        }
        let target = self.root.join(name);
        if target.exists() {
            return Err(invalid(format!("database `{name}` already exists")));
        }
        let staging = self
            .root
            .join(format!(".import-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&staging);
        fs::create_dir_all(&staging)
            .map_err(|e| ApiError::internal(format!("create import staging: {e}")))?;
        // A verified sharded backup is a directory tree (the database env plus
        // every nested shard); a legacy single-store backup is one `data.mdb`.
        if source.is_dir() {
            copy_database_tree(source, &staging)
                .map_err(|e| ApiError::internal(format!("copy imported database: {e}")))?;
        } else {
            let staging_data = staging.join("data.mdb");
            fs::copy(source, &staging_data)
                .map_err(|e| ApiError::internal(format!("copy imported data: {e}")))?;
        }
        let result = tokio::task::spawn_blocking({
            let staging = staging.clone();
            move || -> Result<(), String> {
                let store = Store::open(&staging).map_err(|e| e.to_string())?;
                let sharded = store.sharded_names().unwrap_or_default();
                for collection in store.collections().map_err(|e| e.to_string())? {
                    if sharded.iter().any(|name| name == &collection) {
                        continue;
                    }
                    store
                        .collection(&collection)
                        .map_err(|e| e.to_string())?
                        .rebuild_missing_search_sidecars()
                        .map_err(|e| format!("rebuild imported search sidecars: {e}"))?;
                }
                let env = store.env().clone();
                drop(store);
                env.prepare_for_closing().wait();
                remove_database_locks(&staging);
                Ok(())
            }
        })
        .await
        .map_err(|e| ApiError::internal(format!("import validation task: {e}")))?;
        if let Err(error) = result {
            let _ = fs::remove_dir_all(&staging);
            return Err(ApiError::internal(format!(
                "open imported database: {error}"
            )));
        }
        if let Err(error) = fs::rename(&staging, &target) {
            let _ = fs::remove_dir_all(&staging);
            return Err(ApiError::internal(format!(
                "install imported database: {error}"
            )));
        }
        self.known.write().await.insert(name.to_string());
        Ok(())
    }

    /// Replace a database with a verified native backup while the daemon is
    /// running. The previous directory is kept as a restore safety snapshot.
    /// Only non-default databases are supported; replacing `default` in place
    /// requires stopping the daemon and using `nonodb-cli restore`.
    pub async fn restore_database(
        &self,
        name: &str,
        source: &Path,
        source_label: &str,
        location: &str,
    ) -> Result<RestoreOutcome, ApiError> {
        validate_name(name).map_err(invalid)?;
        if name == DEFAULT_DATABASE {
            return Err(invalid(
                "restore-in-place does not support the default database; stop the daemon and use nonodb-cli restore",
            ));
        }
        let name_lock = self.database_lock(name);
        let _open_guard = name_lock.lock().await;
        if !self.known.read().await.contains(name) {
            return Err(ApiError {
                code: "not_found".into(),
                message: format!("database `{name}` does not exist"),
                details: None,
            });
        }

        let runtime = self.runtimes.write().await.remove(name);
        if let Some(runtime) = runtime {
            let deadline = Instant::now() + Duration::from_secs(30);
            while Arc::strong_count(&runtime) > 1 {
                if Instant::now() >= deadline {
                    self.runtimes
                        .write()
                        .await
                        .insert(name.to_string(), runtime);
                    return Err(ApiError {
                        code: "database_busy".into(),
                        message: format!(
                            "database `{name}` still has active requests; close clients and retry"
                        ),
                        details: None,
                    });
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            tokio::task::spawn_blocking(move || drop(runtime))
                .await
                .map_err(|error| ApiError::internal(format!("restore close task: {error}")))?;
        }

        let path = self.root.join(name);
        // The daemon caches shard handles by path. Renaming the live directory
        // away and installing a new tree at the same path must not leave a
        // reader on the safety snapshot's environments.
        crate::sharding::close_database_shards(&path, name)?;
        let safety_root = self.root.join("restore-safety");
        fs::create_dir_all(&safety_root)
            .map_err(|error| ApiError::internal(format!("create restore safety root: {error}")))?;
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis())
            .unwrap_or(0);
        let safety = safety_root.join(format!("{name}-{stamp}-{}", std::process::id()));
        let had_live = path.exists();
        if had_live {
            fs::rename(&path, &safety).map_err(|error| {
                ApiError::internal(format!(
                    "move live database to safety snapshot {}: {error}",
                    safety.display()
                ))
            })?;
        }

        let source_owned = source.to_path_buf();
        let root = self.root.clone();
        let name_owned = name.to_string();
        let safety_for_install = safety.clone();
        let installed = tokio::task::spawn_blocking(move || {
            install_restored(
                &root,
                &name_owned,
                &source_owned,
                safety_for_install.as_path(),
            )
        })
        .await
        .map_err(|error| ApiError::internal(format!("restore install task: {error}")))?;

        match installed {
            Ok(runtime) => {
                self.runtimes
                    .write()
                    .await
                    .insert(name.to_string(), Arc::new(runtime));
                let info = serde_json::json!({
                    "version": 1,
                    "database": name,
                    "source": source_label,
                    "location": location,
                    "restored_at_ms": stamp,
                    "safety_snapshot": safety,
                });
                if let Err(error) = fs::write(
                    safety.join("restore-info.json"),
                    serde_json::to_vec_pretty(&info).unwrap_or_default(),
                ) {
                    tracing::warn!(
                        path = %safety.display(),
                        error = %error,
                        "failed to write restore safety metadata"
                    );
                }
                tracing::info!(
                    database = name,
                    source = source_label,
                    location,
                    safety = %safety.display(),
                    "database restored in place"
                );
                Ok(RestoreOutcome {
                    database: name.to_string(),
                    safety_snapshot: safety,
                    source: source_label.to_string(),
                })
            }
            Err(install_error) => {
                let path_for_rollback = path.clone();
                let safety_for_rollback = safety.clone();
                let rollback = tokio::task::spawn_blocking(move || -> Result<(), String> {
                    let _ = fs::remove_dir_all(&path_for_rollback);
                    if had_live {
                        fs::rename(&safety_for_rollback, &path_for_rollback)
                            .map_err(|error| format!("restore previous database: {error}"))?;
                    }
                    Ok(())
                })
                .await
                .map_err(|error| ApiError::internal(format!("restore rollback task: {error}")))?;
                if let Err(rollback_error) = rollback {
                    return Err(ApiError::internal(format!(
                        "restore failed ({install_error}) and rollback failed ({rollback_error}); recovery data is at {}",
                        safety.display()
                    )));
                }
                // Reopen the previous database so the instance remains usable.
                let root = self.root.clone();
                let name_owned = name.to_string();
                let reopened =
                    tokio::task::spawn_blocking(move || start_runtime(&root, &name_owned))
                        .await
                        .map_err(|error| {
                            ApiError::internal(format!("restore reopen task: {error}"))
                        })?;
                match reopened {
                    Ok(runtime) => {
                        self.runtimes
                            .write()
                            .await
                            .insert(name.to_string(), Arc::new(runtime));
                    }
                    Err(error) => {
                        return Err(ApiError::internal(format!(
                            "restore failed ({install_error}); rollback data was restored but reopening failed: {error}"
                        )));
                    }
                }
                Err(ApiError::internal(format!(
                    "restore failed: {install_error}; previous database was restored"
                )))
            }
        }
    }

    pub async fn drop_database(&self, name: &str) -> Result<bool, ApiError> {
        validate_name(name).map_err(invalid)?;
        if name == DEFAULT_DATABASE {
            return Err(invalid("cannot drop the default database"));
        }
        let removed = self.runtimes.write().await.remove(name);
        if let Some(runtime) = removed.as_ref() {
            if Arc::strong_count(runtime) > 1 {
                self.runtimes
                    .write()
                    .await
                    .insert(name.to_string(), runtime.clone());
                return Err(invalid(format!(
                    "database `{name}` is in use; close its clients and retry"
                )));
            }
        }
        let path = self.root.join(name);
        // Close cached shard environments before any file is removed. heed
        // hands out one environment per canonical path for the life of the
        // process, so an open shard environment would be reused by a database
        // recreated under the same name and would see its deleted files.
        let shard_root = fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
        if let Err(error) = crate::sharding::close_database_shards(&shard_root, name) {
            if let Some(runtime) = removed {
                self.runtimes
                    .write()
                    .await
                    .insert(name.to_string(), runtime);
            }
            return Err(error);
        }
        let was_known = self.known.write().await.remove(name);
        let Some(runtime) = removed else {
            if !was_known {
                return Ok(false);
            }
            if path.exists() {
                fs::remove_dir_all(&path)
                    .map_err(|e| ApiError::internal(format!("drop database remove: {e}")))?;
            }
            return Ok(true);
        };
        // Close the root environment explicitly and wait for every reference
        // to drop, so the recreated database opens a fresh environment instead
        // of the one bound to the renamed (then deleted) directory. Joining the
        // runtime threads happens off the async worker thread.
        tokio::task::spawn_blocking(move || {
            let env = runtime.store.env().clone();
            drop(runtime);
            env.prepare_for_closing().wait();
        })
        .await
        .map_err(|e| ApiError::internal(format!("drop close task: {e}")))?;
        let trash = self
            .root
            .join(format!(".dropped-{name}-{}", std::process::id()));
        fs::rename(&path, &trash)
            .map_err(|e| ApiError::internal(format!("drop database rename: {e}")))?;
        // The live directory is already gone. A failed cleanup must not make the
        // drop look unsuccessful; the next startup will remove the trash.
        if let Err(error) = fs::remove_dir_all(&trash) {
            tracing::warn!(
                path = %trash.display(),
                error = %error,
                "deferred removed database cleanup"
            );
        }
        Ok(true)
    }
}

fn parse_pitr_target(raw: &str) -> Result<u64, String> {
    let raw = raw.trim();
    if let Ok(value) = raw.parse::<u64>() {
        return Ok(if value < 100_000_000_000 {
            value.saturating_mul(1000)
        } else {
            value
        });
    }
    let ms = nonodb_core::date::parse_rfc3339_ms(raw)
        .ok_or_else(|| format!("invalid NONODB_PITR_REPLAY_TO: {raw}"))?;
    u64::try_from(ms).map_err(|_| format!("NONODB_PITR_REPLAY_TO is before the Unix epoch: {raw}"))
}

fn start_runtime(root: &Path, name: &str) -> Result<DatabaseRuntime, String> {
    let path = root.join(name);
    // A whole-root sharded restore leaves its marker at the data root. Refuse
    // to open any database while routing metadata is still being installed.
    if let Some(marker) = nonodb_core::sharded_pitr::restore_in_progress(root)
        .map_err(|e| format!("read data-root PITR marker: {e}"))?
    {
        return Err(format!(
            "data root is mid-sharded-restore to {} ({} shards done); finish or resume it before starting the daemon",
            marker.target_ms,
            marker.shards_done.len()
        ));
    }
    fs::create_dir_all(&path).map_err(|e| format!("create database `{name}`: {e}"))?;
    if let Err(error) = crate::maintenance::compact_if_requested(&path) {
        tracing::warn!(
            database = name,
            path = %path.display(),
            error = %error,
            "deferred time-series compaction; keeping the request marker"
        );
    }
    let store = Arc::new(Store::open(&path).map_err(|e| format!("open database `{name}`: {e}"))?);
    // Offline reshard commands (`nonodb-cli shard-add`/`shard-resume`/
    // `shard-rollback`) only rewrite `catalog.json`. Reconcile the META_DB
    // registry copy before serving a single request so no client ever sees the
    // previous shard count or routing epoch. A registry that disagrees in an
    // unreconcilable way fails the database open instead.
    let registry = store
        .sync_sharded_registry()
        .map_err(|e| format!("sync sharded registry for `{name}`: {e}"))?;
    if registry.changed() {
        tracing::info!(
            database = name,
            updated = ?registry.updated,
            skipped = ?registry.skipped,
            "reconciled META-DB sharded registry from catalog.json"
        );
    }
    if let Some(raw) = std::env::var_os("NONODB_PITR_REPLAY_TO") {
        let raw = raw.to_string_lossy();
        let target = parse_pitr_target(&raw)?;
        let wal_dir = crate::wal::dir(&path);
        let report = nonodb_core::pitr::replay_to(&store, &wal_dir, target)
            .map_err(|e| format!("PITR startup replay for `{name}`: {e}"))?;
        tracing::info!(
            database = name,
            target,
            applied = report.applied,
            last_seq = report.last_replayed_seq,
            "PITR startup replay completed"
        );
    }
    // T13b: a sharded root replays every shard to one timestamp and never
    // serves a mixed position. The durable marker is the guard: unless
    // NONODB_PITR_REPLAY_TO resumes exactly that target, the database refuses
    // to open instead of answering reads from half-restored shards.
    let sharded_marker = nonodb_core::sharded_pitr::restore_in_progress(&path)
        .map_err(|e| format!("read sharded PITR marker for `{name}`: {e}"))?;
    if let Some(marker) = sharded_marker {
        let target = match std::env::var_os("NONODB_PITR_REPLAY_TO") {
            Some(raw) => parse_pitr_target(&raw.to_string_lossy())?,
            None => {
                return Err(format!(
                    "database `{name}` is mid-sharded-restore to {} ({} shards done); \
                     rerun the restore or set NONODB_PITR_REPLAY_TO={} before serving",
                    marker.target_ms,
                    marker.shards_done.len(),
                    marker.target_ms
                ))
            }
        };
        if target != marker.target_ms {
            return Err(format!(
                "database `{name}` has an unfinished restore to {}; refusing to start a different target {target}",
                marker.target_ms
            ));
        }
        let options = nonodb_core::sharded_pitr::ShardedRestoreOptions {
            wal_root: None,
            allow_snapshot_only: false,
            segment_bytes: crate::wal::segment_bytes(),
        };
        let report = nonodb_core::sharded_pitr::replay_sharded_to(&path, target, &options)
            .map_err(|e| format!("sharded PITR resume for `{name}`: {e}"))?;
        tracing::info!(
            database = name,
            target,
            shards = report.shards.len(),
            applied = report.applied,
            "sharded PITR startup replay completed"
        );
    }
    nonodb_core::sharded_pitr::assert_serving_safe(&path)
        .map_err(|e| format!("refusing to serve database `{name}`: {e}"))?;
    let quota =
        Arc::new(Quota::load(name, &path).map_err(|e| format!("load quota for `{name}`: {e}"))?);
    let (write_tx, write_rx) = mpsc::channel::<WriteJob>();
    let cache = Arc::new(QueryCache::from_env());
    let writer_store = store.clone();
    let writer_cache = cache.clone();
    let writer_quota = quota.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let writer_stop = stop.clone();
    let writer = std::thread::Builder::new()
        .name(format!("nonodb-writer-{name}"))
        .spawn(move || {
            writer::run(
                writer_store,
                write_rx,
                writer_cache,
                writer_quota,
                writer_stop,
            )
        })
        .map_err(|e| format!("start writer for `{name}`: {e}"))?;
    let analytics = AnalyticsManager::new(name, stop.clone(), write_tx.clone());
    let auto_index = AutoIndexer::start(store.clone(), write_tx.clone(), &path);
    let maintenance = crate::maintenance::start(
        store.clone(),
        write_tx.clone(),
        auto_index.clone(),
        path.clone(),
        stop.clone(),
    );
    let webhooks =
        crate::webhooks::start(store.clone(), write_tx.clone(), path.clone(), stop.clone());
    let wal = crate::wal::start(store.clone(), path.clone(), name.to_string(), stop.clone());
    let sync = crate::sync::start(store.clone(), name.to_string(), stop.clone());
    let snapshot_dir = std::env::var_os("NONODB_SNAPSHOT_DIR")
        .map(|dir| PathBuf::from(dir).join(name))
        .or_else(|| crate::wal::enabled().then(|| path.join("snapshots")));
    let snapshots = snapshot_dir.and_then(|dir| {
        crate::spawn_snapshots(
            store.clone(),
            dir,
            crate::wal::dir(&path),
            name.to_string(),
            stop.clone(),
        )
    });
    Ok(DatabaseRuntime {
        store,
        write_tx,
        cache,
        auto_index,
        quota,
        analytics,
        stop,
        active_requests: AtomicUsize::new(0),
        writer: Mutex::new(Some(writer)),
        maintenance: Mutex::new(Some(maintenance)),
        webhooks: Mutex::new(Some(webhooks)),
        snapshots: Mutex::new(snapshots),
        wal: Mutex::new(wal),
        sync: Mutex::new(sync),
    })
}

#[derive(Debug, Clone)]
pub struct RestoreOutcome {
    pub database: String,
    pub safety_snapshot: PathBuf,
    pub source: String,
}

fn install_restored(
    root: &Path,
    name: &str,
    source: &Path,
    safety: &Path,
) -> Result<DatabaseRuntime, String> {
    let path = root.join(name);
    fs::create_dir_all(&path).map_err(|error| format!("create restored database: {error}"))?;
    if source.is_dir() {
        copy_database_tree(source, &path)
            .map_err(|error| format!("install restored database tree: {error}"))?;
    } else {
        fs::copy(source, path.join("data.mdb"))
            .map_err(|error| format!("install restored data.mdb: {error}"))?;
    }
    // Operational settings that live beside data.mdb should survive a restore.
    let quota = safety.join("quota.json");
    if quota.is_file() {
        fs::copy(&quota, path.join("quota.json"))
            .map_err(|error| format!("preserve restore quota config: {error}"))?;
    }

    let rebuild_path = path.clone();
    let store =
        Store::open(&rebuild_path).map_err(|error| format!("open restored data: {error}"))?;
    let sharded = store.sharded_names().unwrap_or_default();
    for collection in store
        .collections()
        .map_err(|error| format!("list restored collections: {error}"))?
    {
        if sharded.iter().any(|name| name == &collection) {
            continue;
        }
        store
            .collection(&collection)
            .map_err(|error| format!("open restored collection `{collection}`: {error}"))?
            .rebuild_missing_search_sidecars()
            .map_err(|error| format!("rebuild restored search sidecars: {error}"))?;
    }
    let env = store.env().clone();
    drop(store);
    env.prepare_for_closing().wait();
    remove_database_locks(&path);

    start_runtime(root, name)
}

/// Copies a whole database directory (env `data.mdb` plus nested sharded
/// catalogs, shards and sidecars) into `target`, which must be empty or
/// already exist. LMDB lock files are never copied.
fn copy_database_tree(source: &Path, target: &Path) -> Result<(), String> {
    fs::create_dir_all(target).map_err(|error| format!("create {}: {error}", target.display()))?;
    for entry in
        fs::read_dir(source).map_err(|error| format!("read {}: {error}", source.display()))?
    {
        let entry = entry.map_err(|error| error.to_string())?;
        let name = entry.file_name();
        if name == "lock.mdb" || name == "quota.json" || name == ".compact.lock" {
            continue;
        }
        let from = entry.path();
        let to = target.join(&name);
        if entry
            .file_type()
            .map_err(|error| error.to_string())?
            .is_dir()
        {
            copy_database_tree(&from, &to)?;
        } else {
            fs::copy(&from, &to)
                .map_err(|error| format!("copy {} -> {}: {error}", from.display(), to.display()))?;
        }
    }
    Ok(())
}

/// Removes `lock.mdb` at the database root and inside every nested shard so a
/// restored or imported tree can be opened by this process.
fn remove_database_locks(root: &Path) {
    let _ = fs::remove_file(root.join("lock.mdb"));
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            remove_database_locks(&path);
        }
    }
}

fn cleanup_dropped(root: &Path) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with(".dropped-") {
            continue;
        }
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        if let Err(error) = fs::remove_dir_all(&path) {
            tracing::warn!(
                path = %path.display(),
                error = %error,
                "failed to clean up removed database directory"
            );
        }
    }
}

fn migrate_legacy(root: &Path) -> Result<(), String> {
    let legacy = root.join("data.mdb");
    if !legacy.is_file() {
        return Ok(());
    }
    let default = root.join(DEFAULT_DATABASE);
    if default.join("data.mdb").exists() {
        return Err(format!(
            "both legacy {} and {}/data.mdb exist; refusing to guess the default database",
            legacy.display(),
            default.display()
        ));
    }
    fs::create_dir_all(&default).map_err(|e| format!("create default database: {e}"))?;
    fs::rename(&legacy, default.join("data.mdb"))
        .map_err(|e| format!("move legacy data.mdb: {e}"))?;
    let legacy_lock = root.join("lock.mdb");
    if legacy_lock.exists() {
        fs::rename(&legacy_lock, default.join("lock.mdb"))
            .map_err(|e| format!("move legacy lock.mdb: {e}"))?;
    }
    let legacy_auto_index = root.join("auto-index.json");
    if legacy_auto_index.exists() {
        fs::rename(&legacy_auto_index, default.join("auto-index.json"))
            .map_err(|e| format!("move legacy auto-index.json: {e}"))?;
    }
    Ok(())
}

pub fn validate_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > 64 {
        return Err("database name must be 1..=64 characters".into());
    }
    if RESERVED.contains(&name) {
        return Err(format!("database name `{name}` is reserved"));
    }
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err("database name is empty".into());
    };
    if !first.is_ascii_alphanumeric() {
        return Err("database name must start with an ASCII letter or digit".into());
    }
    if !chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-') {
        return Err("database name may contain only letters, digits, _ and -".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_root() -> tempfile::TempDir {
        tempfile::tempdir().expect("temp dir")
    }

    #[test]
    fn online_compaction_parallelism_defaults_to_one_and_is_bounded() {
        assert_eq!(parse_online_compaction_parallelism(None), 1);
        assert_eq!(parse_online_compaction_parallelism(Some("")), 1);
        assert_eq!(parse_online_compaction_parallelism(Some("not-a-number")), 1);
        assert_eq!(parse_online_compaction_parallelism(Some("0")), 1);
        assert_eq!(parse_online_compaction_parallelism(Some("2")), 2);
        assert_eq!(parse_online_compaction_parallelism(Some("64")), 16);
    }

    fn shard_options(shards: usize) -> nonodb_core::shard::ShardOptions {
        nonodb_core::shard::ShardOptions {
            shards,
            map_size: 64 * 1024 * 1024,
            ..Default::default()
        }
    }

    /// Creates a sharded `docs` collection in the default database the way the
    /// daemon does: shard environments first, then the META_DB registration.
    fn create_sharded_in_default(dir: &Path) -> Vec<String> {
        let path = dir.join(DEFAULT_DATABASE);
        let store = Store::open(&path).unwrap();
        let ids: Vec<String> = (0..90).map(|index| format!("sync-{index:03}")).collect();
        {
            let docs =
                nonodb_core::shard::ShardedCollection::create(&path, "docs", shard_options(2))
                    .unwrap();
            for (index, id) in ids.iter().enumerate() {
                docs.insert_one(serde_json::json!({"_id": id, "v": index as i64}))
                    .unwrap();
            }
            store.register_sharded("docs", docs.catalog()).unwrap();
        }
        ids
    }

    #[tokio::test]
    async fn startup_syncs_registry_after_offline_reshard() {
        let dir = temp_root();
        let path = dir.path().join(DEFAULT_DATABASE);
        let ids = create_sharded_in_default(dir.path());

        // Offline `nonodb-cli shard-add`: only catalog.json changes.
        let report = nonodb_core::shard::add_shard(&path, "docs").unwrap();
        assert_eq!(report.shards_before, 2);
        assert_eq!(report.shards_after, 3);
        {
            let store = Store::open(&path).unwrap();
            let stale = store.sharded_registry("docs").unwrap().unwrap();
            assert_eq!(
                stale.shards.len(),
                2,
                "registry must be stale before startup"
            );
        }

        // Daemon startup reconciles the registry from catalog.json.
        let databases = Databases::open(dir.path()).unwrap();
        let runtime = databases.default_runtime().await.unwrap();
        let registry = runtime.store.sharded_registry("docs").unwrap().unwrap();
        let catalog = runtime.store.sharded_catalog("docs").unwrap().unwrap();
        assert_eq!(registry.version, catalog.version);
        assert_eq!(registry.version, report.catalog_version_after);
        assert_eq!(registry.routing_epoch, report.routing_epoch_after);
        assert_eq!(registry.shards.len(), 3);
        let info = runtime.store.sharded_catalog_info("docs").unwrap().unwrap();
        assert_eq!(info.shard_count, 3);
        drop(runtime);
        drop(databases);

        // Restart is a no-op: the registry already matches, data is intact.
        let databases = Databases::open(dir.path()).unwrap();
        let runtime = databases.default_runtime().await.unwrap();
        let sync = runtime.store.sync_sharded_registry().unwrap();
        assert!(!sync.changed());
        assert_eq!(sync.unchanged, vec!["docs".to_string()]);
        let docs = nonodb_core::shard::ShardedCollection::open(&path, "docs").unwrap();
        assert_eq!(docs.shard_count(), 3);
        for id in &ids {
            assert!(docs.find_by_key(id).unwrap().is_some(), "lost {id}");
        }
    }

    #[tokio::test]
    async fn startup_fails_closed_when_registry_is_ahead() {
        let dir = temp_root();
        let path = dir.path().join(DEFAULT_DATABASE);
        create_sharded_in_default(dir.path());
        {
            let store = Store::open(&path).unwrap();
            let disk = nonodb_core::shard::read_catalog(&path.join("docs")).unwrap();
            let mut ahead = disk.clone();
            ahead.version = disk.version + 3;
            store.register_sharded("docs", &ahead).unwrap();
        }

        // `Databases::open` opens the default database eagerly, so the daemon
        // refuses to start instead of serving an ambiguous topology.
        let error = match Databases::open(dir.path()) {
            Ok(_) => panic!("startup must not serve an ambiguous sharded topology"),
            Err(error) => error,
        };
        assert!(
            error.contains("registry mismatch"),
            "unexpected message: {error}"
        );
        assert!(error.contains("ahead"), "{error}");
    }

    #[tokio::test]
    async fn open_removes_orphaned_dropped_directories() {
        let dir = temp_root();
        let trash = dir.path().join(".dropped-old-1234");
        fs::create_dir_all(&trash).unwrap();
        fs::write(trash.join("data.mdb"), b"stale").unwrap();
        fs::write(trash.join("lock.mdb"), b"stale").unwrap();

        let databases = Databases::open(dir.path()).unwrap();
        assert!(!trash.exists(), "startup cleanup left {}", trash.display());
        drop(databases);
    }

    #[tokio::test]
    async fn online_compaction_waits_for_idle_runtime_and_preserves_data() {
        use serde_json::json;

        let dir = temp_root();
        let databases = Databases::open(dir.path()).unwrap();
        let runtime = databases.default_runtime().await.unwrap();
        let coll = runtime.store.collection("docs").unwrap();
        coll.insert_one(json!({"_id": "a", "v": 1})).unwrap();
        let marker = dir
            .path()
            .join(DEFAULT_DATABASE)
            .join(crate::maintenance::COMPACT_REQUEST_FILE);
        fs::write(&marker, b"1").unwrap();

        // A live request clone prevents the runtime swap.
        assert!(databases
            .compact_idle_database(DEFAULT_DATABASE)
            .await
            .unwrap()
            .is_none());
        assert!(marker.exists());
        assert_eq!(coll.count(&json!({})).unwrap(), 1);
        drop(coll);
        drop(runtime);

        let report = databases
            .compact_idle_database(DEFAULT_DATABASE)
            .await
            .unwrap();
        assert!(report.is_some());
        assert!(!marker.exists());
        let reopened = databases.default_runtime().await.unwrap();
        assert_eq!(
            reopened
                .store
                .collection("docs")
                .unwrap()
                .count(&json!({}))
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn online_compaction_uses_request_guard_and_compacts_unopened_database() {
        use serde_json::json;
        let dir = temp_root();
        let databases = Databases::open(dir.path()).unwrap();
        let runtime = databases.default_runtime().await.unwrap();
        runtime
            .store
            .collection("docs")
            .unwrap()
            .insert_one(json!({"_id": "a", "v": 1}))
            .unwrap();
        let marker = dir
            .path()
            .join(DEFAULT_DATABASE)
            .join(crate::maintenance::COMPACT_REQUEST_FILE);
        fs::write(&marker, b"1").unwrap();

        let guard = runtime.request_guard();
        drop(runtime);
        assert_eq!(guard.runtime().active_requests(), 1);
        assert!(databases
            .compact_idle_database(DEFAULT_DATABASE)
            .await
            .unwrap()
            .is_none());
        assert!(marker.exists(), "active request must defer compaction");
        drop(guard);

        let report = databases
            .compact_idle_database(DEFAULT_DATABASE)
            .await
            .unwrap();
        assert!(report.is_some());
        assert!(!marker.exists());
        let reopened = databases.default_runtime().await.unwrap();
        assert_eq!(
            reopened
                .store
                .collection("docs")
                .unwrap()
                .count(&json!({}))
                .unwrap(),
            1
        );
        drop(reopened);
        drop(databases);

        // A database discovered on disk but never opened after startup (the
        // most idle case) is discovered and compacted without opening it.
        let dir = temp_root();
        let app_path = dir.path().join("app");
        {
            let store = Store::open(&app_path).unwrap();
            store
                .collection("docs")
                .unwrap()
                .insert_one(json!({"_id": "a", "v": 1}))
                .unwrap();
            store.close();
        }
        let databases = Databases::open(dir.path()).unwrap();
        assert!(databases.names().await.contains(&"app".to_string()));
        let app_marker = app_path.join(crate::maintenance::COMPACT_REQUEST_FILE);
        fs::write(&app_marker, b"1").unwrap();
        let report = databases
            .compact_idle_database("app")
            .await
            .unwrap()
            .expect("unopened database must be compacted");
        assert!(report.after_bytes > 0);
        assert!(!app_marker.exists());
        // Compaction of an unopened database must not leave a runtime behind.
        assert!(!databases.runtimes.read().await.contains_key("app"));
        drop(databases);
        let store = Store::open(&app_path).unwrap();
        assert_eq!(
            store.collection("docs").unwrap().count(&json!({})).unwrap(),
            1
        );
        store.close();
    }

    #[tokio::test]
    async fn get_returns_typed_busy_while_database_is_compacting() {
        let dir = temp_root();
        let databases = Databases::open(dir.path()).unwrap();
        let compacting = CompactingGuard::new(&databases, DEFAULT_DATABASE);
        let removed = databases
            .runtimes
            .write()
            .await
            .remove(DEFAULT_DATABASE)
            .expect("default runtime present");

        // `get` must fail fast with a typed 503-mapped error instead of waiting
        // on the name lock that the online compactor holds for the whole copy.
        let started = Instant::now();
        let error = match databases.get(DEFAULT_DATABASE).await {
            Ok(_) => panic!("compacting database must be busy"),
            Err(error) => error,
        };
        assert_eq!(error.code, "database_compacting");
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "busy get waited {:?}",
            started.elapsed()
        );

        databases
            .runtimes
            .write()
            .await
            .insert(DEFAULT_DATABASE.to_string(), removed);
        drop(compacting);
        assert!(
            databases.get(DEFAULT_DATABASE).await.is_ok(),
            "get works again after compaction"
        );
    }

    #[tokio::test]
    async fn drop_removes_database_without_leaving_trash() {
        let dir = temp_root();
        let databases = Databases::open(dir.path()).unwrap();
        databases.create("scratch").await.unwrap();
        databases.get("scratch").await.unwrap();
        assert!(databases.drop_database("scratch").await.unwrap());

        assert!(!dir.path().join("scratch").exists());
        for entry in fs::read_dir(dir.path()).unwrap() {
            let name = entry.unwrap().file_name();
            assert!(
                !name.to_string_lossy().starts_with(".dropped-"),
                "left trash {}",
                name.to_string_lossy()
            );
        }
        drop(databases);
    }
    #[tokio::test]
    async fn startup_recovers_named_database_from_backup_after_compaction_crash() {
        use serde_json::json;
        let dir = temp_root();
        let path = dir.path().join("app");
        {
            let store = Store::open(&path).unwrap();
            let c = store
                .create_collection("docs", nonodb_core::vault::CollectionProfile::Standard)
                .unwrap();
            c.insert_one(json!({"_id": "a", "v": 1})).unwrap();
            store.close();
        }
        std::fs::rename(
            path.join("data.mdb"),
            path.join(nonodb_core::store::COMPACT_BACKUP_FILE),
        )
        .unwrap();
        std::fs::write(path.join(crate::maintenance::COMPACT_REQUEST_FILE), b"{}").unwrap();

        let databases = Databases::open(dir.path()).unwrap();
        // Discovery sees the backup artifact, so the database is not lost from
        // the known set and can be recovered when first opened.
        assert!(databases.names().await.contains(&"app".to_string()));
        let runtime = databases
            .get("app")
            .await
            .expect("app opens after recovery");
        assert_eq!(
            runtime
                .store
                .collection("docs")
                .unwrap()
                .count(&json!({}))
                .unwrap(),
            1
        );
        assert!(path.join("data.mdb").is_file());
        assert!(!path.join(nonodb_core::store::COMPACT_BACKUP_FILE).exists());
    }

    #[tokio::test]
    async fn startup_refuses_to_create_empty_default_database_when_marker_remains() {
        use serde_json::json;
        let dir = temp_root();
        let path = dir.path().join(DEFAULT_DATABASE);
        {
            let store = Store::open(&path).unwrap();
            let c = store
                .create_collection("docs", nonodb_core::vault::CollectionProfile::Standard)
                .unwrap();
            c.insert_one(json!({"_id": "a", "v": 1})).unwrap();
            store.close();
        }
        std::fs::remove_file(path.join("data.mdb")).unwrap();
        std::fs::write(path.join(crate::maintenance::COMPACT_REQUEST_FILE), b"{}").unwrap();

        let error = match Databases::open(dir.path()) {
            Ok(_) => panic!("startup must not silently create an empty database"),
            Err(error) => error,
        };
        assert!(error.contains("refusing to open"), "unexpected: {error}");
        assert!(!path.join("data.mdb").exists());
    }

    #[tokio::test]
    async fn startup_refuses_unverified_staged_copy_without_data_mdb() {
        let dir = temp_root();
        let path = dir.path().join(DEFAULT_DATABASE);
        {
            let store = Store::open(&path).unwrap();
            store
                .create_collection("docs", nonodb_core::vault::CollectionProfile::Standard)
                .unwrap();
            store.close();
        }
        let full = std::fs::read(path.join("data.mdb")).unwrap();
        std::fs::remove_file(path.join("data.mdb")).unwrap();
        std::fs::write(
            path.join(nonodb_core::store::COMPACT_STAGING_FILE),
            &full[..4096],
        )
        .unwrap();
        std::fs::write(path.join(crate::maintenance::COMPACT_REQUEST_FILE), b"{}").unwrap();
        let error = match Databases::open(dir.path()) {
            Ok(_) => panic!("startup must not promote a partial staged copy"),
            Err(error) => error,
        };
        assert!(
            error.contains("no verifiable data.mdb") || error.contains("refusing to open"),
            "unexpected: {error}"
        );
        assert!(!path.join("data.mdb").exists());
    }
}
