#![recursion_limit = "512"]

//! nonodb daemon: HTTP/JSON over a Unix socket.
//!
//! One process is the sole owner of the LMDB file. Clients (e.g. uvicorn
//! processes) connect through `/run/nonodb.sock` (paths configurable via
//! `NONODB_SOCK` i `NONODB_DATA`).

mod analytics;
#[cfg(test)]
mod appendix_b_parity;
mod audit;
mod auth;
mod auth_api;
mod authz;
mod auto_index;
mod backups;
mod backups_api;
mod cache;
mod control_plane;
mod cursor;
mod databases;
mod election;
mod imports;
mod imports_api;
mod instance;
mod lease;
mod live;
mod login_guard;
mod maintenance;
mod metrics;
mod mongo_shadow;
mod mongo_wire;
mod network;
mod network_api;
mod node_state;
mod pairing;
mod pairing_api;
mod profile;
mod protocol;
mod quota;
mod replication_api;
mod replicator;
mod retention;
mod revocation;
mod s3_import;
mod server_info;
mod sharding;
mod stream_health;
mod stream_retention;
mod sync;
mod volume;
mod wal;
mod webhooks;
mod writer;

use std::collections::HashMap;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use axum::{
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, OriginalUri, Request as AxumRequest, State},
    http::{
        header::{ACCEPT, CACHE_CONTROL, CONTENT_TYPE},
        HeaderMap, HeaderValue, StatusCode, Uri,
    },
    middleware::Next,
    response::{IntoResponse, Response},
    routing::{delete, get, patch, post, put},
    Extension, Json, Router,
};
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use ring::digest::{digest, SHA256};
use serde_json::{json, value::RawValue, Value};

use nonodb_core::heed::RoTxn;
use nonodb_core::{
    aggregate, project_document, vault, CollectionProfile, FindQuery, Store, VaultKey,
    DEFAULT_FUZZY_DISTANCE,
};
use protocol::{ApiError, ApiResponse, Durability, LookupBy, Request, VaultAuth, WriteReq};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{RootCertStore, ServerConfig};
use tokio_rustls::TlsAcceptor;
use writer::WriteJob;

/// Maximum request body size (4 MiB).
const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;
/// Timeout for a single API request.
/// Timeout for index backfills. Building an index over tens of millions of
/// documents can take minutes; it must not be aborted by the normal 30s request
/// timeout. Non-positive values fall back to the default.
fn index_build_timeout() -> Duration {
    static TIMEOUT: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *TIMEOUT.get_or_init(|| {
        std::env::var("NONODB_INDEX_TIMEOUT")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&secs| secs > 0)
            .map(Duration::from_secs)
            .unwrap_or(Duration::from_secs(3600))
    })
}

fn sql_slow_threshold() -> Duration {
    static THRESHOLD: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *THRESHOLD.get_or_init(|| {
        std::env::var("NONODB_SQL_SLOW_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&ms| ms > 0)
            .map(Duration::from_millis)
            .unwrap_or_default()
    })
}

fn request_timeout() -> Duration {
    static TIMEOUT: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *TIMEOUT.get_or_init(|| {
        std::env::var("NONODB_REQUEST_TIMEOUT")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&secs| secs > 0)
            .map(Duration::from_secs)
            .unwrap_or(Duration::from_secs(30))
    })
}

/// Shared, runtime-independent router state.
///
/// It deliberately does not hold the default database runtime: the default
/// runtime must be evictable by the online compactor just like any other
/// database. Per-request `AppState` values are resolved from it (and carry an
/// explicit active-request guard).
#[derive(Clone)]
pub(crate) struct RootState {
    databases: Arc<databases::Databases>,
    pub(crate) backups: Arc<backups::BackupManager>,
    pub(crate) imports: Arc<imports::ImportManager>,
    pub(crate) auth: Option<Arc<auth::AuthState>>,
    pub(crate) audit: Option<Arc<audit::AuditLog>>,
    pub(crate) pairings: Arc<pairing::PairingManager>,
    cursors: Arc<cursor::Registry>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
}

impl RootState {
    fn app_for(&self, runtime: Arc<databases::DatabaseRuntime>) -> AppState {
        AppState {
            runtime: Some(runtime.request_guard()),
            databases: self.databases.clone(),
            backups: self.backups.clone(),
            imports: self.imports.clone(),
            auth: self.auth.clone(),
            audit: self.audit.clone(),
            pairings: self.pairings.clone(),
            cursors: self.cursors.clone(),
            shutdown_tx: self.shutdown_tx.clone(),
        }
    }

    /// Runtime-independent per-request context injected by middleware before
    /// authentication. Handlers that need a database resolve it after
    /// authenticating the request via `for_database`.
    fn root_app(&self) -> AppState {
        AppState {
            runtime: None,
            databases: self.databases.clone(),
            backups: self.backups.clone(),
            imports: self.imports.clone(),
            auth: self.auth.clone(),
            audit: self.audit.clone(),
            pairings: self.pairings.clone(),
            cursors: self.cursors.clone(),
            shutdown_tx: self.shutdown_tx.clone(),
        }
    }

    async fn for_database(&self, name: &str) -> Result<AppState, ApiError> {
        let runtime = self.databases.get(name).await?;
        Ok(self.app_for(runtime))
    }
}

/// Per-request state: shared fields plus, once the handler has resolved and
/// authenticated its database, one active-request guard on that runtime. Field
/// access to `store`, `write_tx`, `cache`, `auto_index`, `quota` and
/// `analytics` derefs to `DatabaseRuntime`.
pub struct AppState {
    runtime: Option<databases::RuntimeRequestGuard>,
    databases: Arc<databases::Databases>,
    pub(crate) backups: Arc<backups::BackupManager>,
    pub(crate) imports: Arc<imports::ImportManager>,
    pub(crate) auth: Option<Arc<auth::AuthState>>,
    pub(crate) audit: Option<Arc<audit::AuditLog>>,
    pub(crate) pairings: Arc<pairing::PairingManager>,
    cursors: Arc<cursor::Registry>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
}

impl Clone for AppState {
    fn clone(&self) -> Self {
        Self {
            runtime: self.runtime.as_ref().map(|guard| guard.clone_guard()),
            databases: self.databases.clone(),
            backups: self.backups.clone(),
            imports: self.imports.clone(),
            auth: self.auth.clone(),
            audit: self.audit.clone(),
            pairings: self.pairings.clone(),
            cursors: self.cursors.clone(),
            shutdown_tx: self.shutdown_tx.clone(),
        }
    }
}

impl std::ops::Deref for AppState {
    type Target = databases::DatabaseRuntime;

    fn deref(&self) -> &Self::Target {
        self.runtime
            .as_ref()
            .expect(
                "AppState database runtime was used before authentication resolved the database",
            )
            .runtime()
    }
}

impl AppState {
    fn root(&self) -> RootState {
        RootState {
            databases: self.databases.clone(),
            backups: self.backups.clone(),
            imports: self.imports.clone(),
            auth: self.auth.clone(),
            audit: self.audit.clone(),
            pairings: self.pairings.clone(),
            cursors: self.cursors.clone(),
            shutdown_tx: self.shutdown_tx.clone(),
        }
    }

    async fn for_database(&self, name: &str) -> Result<Self, ApiError> {
        self.root().for_database(name).await
    }
}

fn database_from_uri(uri: &Uri) -> String {
    let mut segments = uri.path().trim_start_matches('/').split('/');
    let first = segments.next().unwrap_or("");
    let second = segments.next().unwrap_or("");
    if !first.is_empty() && first != "v1" && second == "v1" {
        first.to_string()
    } else {
        databases::DEFAULT_DATABASE.to_string()
    }
}

/// Hidden self-exec worker mode used by the maintenance compactor.
///
/// Requires a non-empty directory *and* a non-empty parent token, so a stray or
/// empty `NONODB_COMPACT_WORKER_DIR` in the daemon environment can never take
/// over normal startup.
fn compaction_worker_dir() -> Option<PathBuf> {
    let dir = std::env::var_os("NONODB_COMPACT_WORKER_DIR")?;
    if dir.is_empty() {
        return None;
    }
    let token = std::env::var("NONODB_COMPACT_WORKER_TOKEN").ok()?;
    if token.trim().is_empty() {
        return None;
    }
    Some(PathBuf::from(dir))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Hidden self-exec mode used by the maintenance compactor: isolate the
    // LMDB compacting copy in a child process so a cgroup OOM kill takes only
    // the worker, while the parent keeps the original data.mdb and retries
    // according to the request marker's durable backoff.
    if let Some(dir) = compaction_worker_dir() {
        #[cfg(target_os = "linux")]
        {
            // Kill the worker if the parent daemon dies (for example OOM-killed
            // while the worker is still copying), so a new daemon can start
            // and recovery sees dead-process artifacts instead of a live lock.
            unsafe {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
            }
            if let Some(expected) = std::env::var("NONODB_COMPACT_WORKER_PARENT_PID")
                .ok()
                .and_then(|value| value.parse::<i32>().ok())
            {
                if unsafe { libc::getppid() } != expected {
                    eprintln!("nonodb-daemon compaction worker: parent process already exited");
                    std::process::exit(1);
                }
            }
        }
        match nonodb_core::store::compact_data_dir(&dir) {
            Ok(_) => std::process::exit(0),
            Err(error) => {
                eprintln!("nonodb-daemon compaction worker: {error}");
                // Exit code 3 tells the parent this was lock contention (a
                // live owner), not a failed compaction attempt.
                if matches!(error, nonodb_core::Error::CompactionLockBusy { .. }) {
                    std::process::exit(3);
                }
                std::process::exit(2);
            }
        }
    }
    maintenance::enable_compaction_worker();
    let result = run();
    if replicator::restart_requested() {
        tracing::warn!("restart requested; exiting with status 75");
        std::process::exit(75);
    }
    if let Err(error) = &result {
        // T16a: a refused volume/key lifecycle start must be distinguishable
        // from a crash, and must name the cause. Nothing has been created at
        // this point, so the store is never half-decrypted.
        if let Some(refusal) = error.downcast_ref::<volume::StartupRefusal>() {
            eprintln!("nonodb-daemon: {refusal}");
            std::process::exit(volume::EXIT_VOLUME_REFUSED);
        }
    }
    result
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    profile::apply().map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    // Apply optional allocator tuning before any runtime/worker threads exist,
    // and start the memory watchdog at startup so retained glibc arena pages
    // are trimmed back to the OS after read bursts even before /metrics is hit.
    let allocator = nonodb_core::memory::configure_allocator();
    let _ = nonodb_core::memory::global();

    // Explicit runtime: limit the blocking thread pool (lower peak VSZ),
    // because LMDB operations run through `spawn_blocking`.
    let blocking_threads = std::env::var("NONODB_BLOCKING_THREADS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(64);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .max_blocking_threads(blocking_threads)
        .enable_all()
        .build()?;
    rt.block_on(run_async(allocator))
}

async fn run_async(
    allocator: nonodb_core::memory::AllocatorSetup,
) -> Result<(), Box<dyn std::error::Error>> {
    init_tracing();
    if allocator.config.requested() && !allocator.applied {
        tracing::warn!(
            arena_max = ?allocator.config.arena_max,
            mmap_threshold_bytes = ?allocator.config.mmap_threshold_bytes,
            supported = allocator.supported,
            "allocator tuning requested but not applied; continuing with allocator defaults"
        );
    } else if allocator.config.requested() {
        tracing::debug!(
            arena_max = ?allocator.config.arena_max,
            mmap_threshold_bytes = ?allocator.config.mmap_threshold_bytes,
            "process allocator tuning applied"
        );
    } else {
        tracing::debug!(
            supported = allocator.supported,
            "no optional allocator tuning requested"
        );
    }
    if let Ok(profile) = std::env::var("NONODB_PROFILE") {
        if !profile.is_empty() {
            tracing::info!(profile, "deployment profile active");
        }
    }

    // T16a: volume and key lifecycle must be verified before anything touches
    // the data root. `NONODB_VOLUME_POLICY=require` refuses the start (exit 78)
    // and names the cause; the default `warn` logs the same faults.
    volume::enforce_before_startup()
        .map_err(|refusal| -> Box<dyn std::error::Error> { Box::new(refusal) })?;

    let data = PathBuf::from(std::env::var("NONODB_DATA").unwrap_or_else(|_| "./data".into()));
    node_state::open(&data)?;
    #[cfg(unix)]
    let sock =
        PathBuf::from(std::env::var("NONODB_SOCK").unwrap_or_else(|_| "/run/nonodb.sock".into()));
    let tcp_addr = std::env::var("NONODB_TCP").ok();
    let mongo_addr = std::env::var("NONODB_MONGO_ADDR").ok();
    let mongo_auth = if mongo_addr.is_some() {
        mongo_wire::MongoAuth::from_env()?
    } else {
        None
    };
    let mongo_tls = if mongo_addr.is_some() {
        mongo_wire::tls_from_env()?
    } else {
        None
    };
    let mongo_limits = if mongo_addr.is_some() {
        Some(mongo_wire::WireLimits::from_env()?)
    } else {
        None
    };
    server_info::set_advertise_url(
        std::env::var("NONODB_REPLICATION_ADVERTISE_URL")
            .ok()
            .map(|value| value.trim().trim_end_matches('/').to_string())
            .filter(|value| !value.is_empty()),
    );

    let auth = match std::env::var_os("NONODB_AUTH_FILE") {
        Some(path) if !path.is_empty() => Some(auth::AuthState::open(PathBuf::from(path))?),
        _ => None,
    };
    if tcp_addr.is_some() && auth.is_none() {
        return Err("NONODB_TCP requires NONODB_AUTH_FILE".into());
    }
    if let Some(auth) = &auth {
        auth.spawn_watcher();
    }
    let audit = audit::AuditLog::from_env()?;
    replicator::init_role(&data).map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;

    replicator::bootstrap_startup(&data)
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    let databases = databases::Databases::open(&data)
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    databases.start_online_compactor();
    metrics::set_disk_paths(
        data.clone(),
        std::env::var_os("NONODB_SNAPSHOT_DIR").map(PathBuf::from),
    );
    let backups = backups::BackupManager::open(&data, databases.clone())
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    backups.start_scheduler();
    let imports = imports::ImportManager::open(&data, databases.clone())
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    live::install_observer();
    live::registry().start_janitor();
    let default = databases
        .default_runtime()
        .await
        .map_err(|e| -> Box<dyn std::error::Error> { e.message.into() })?;

    if std::env::var("NONODB_REBUILD_MISSING_SEARCH")
        .ok()
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"))
    {
        for db_name in databases.names().await {
            let runtime = databases
                .get(&db_name)
                .await
                .map_err(|e| -> Box<dyn std::error::Error> { e.message.into() })?;
            let store = runtime.store.clone();
            for name in store.collections()? {
                // A sharded logical collection has no LMDB sub-database of its
                // own here; `store.collection()` would create an empty phantom
                // standard collection that outlives a later `drop`.
                if store.is_sharded(&name)? {
                    continue;
                }
                let collection = store.collection(&name)?;
                let rebuilt = collection.rebuild_missing_search_sidecars()?;
                if rebuilt > 0 {
                    tracing::info!(
                        database = %db_name,
                        collection = %name,
                        rebuilt,
                        "rebuilt missing search sidecars"
                    );
                }
            }
        }
    }

    let stats_mode = std::env::var("NONODB_REBUILD_SEARCH_STATS")
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let stats_disabled = matches!(stats_mode.as_str(), "0" | "false" | "no" | "off");
    if !stats_disabled {
        let force = matches!(stats_mode.as_str(), "force" | "all");
        let only: Vec<String> = std::env::var("NONODB_REBUILD_SEARCH_STATS_COLLECTIONS")
            .ok()
            .map(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        for db_name in databases.names().await {
            let runtime = databases
                .get(&db_name)
                .await
                .map_err(|e| -> Box<dyn std::error::Error> { e.message.into() })?;
            let store = runtime.store.clone();
            for name in store.collections()? {
                if !only.is_empty() && !only.iter().any(|wanted| wanted == &name) {
                    continue;
                }
                if store.is_sharded(&name)? {
                    continue;
                }
                let collection = store.collection(&name)?;
                let rebuilt = if force {
                    collection.rebuild_segment_text_stats()?
                } else {
                    collection.ensure_segment_text_stats()?
                };
                if rebuilt > 0 {
                    tracing::info!(
                        database = %db_name,
                        collection = %name,
                        rebuilt,
                        force,
                        "rebuilt segment text statistics"
                    );
                }
            }
        }
    }

    if std::env::var("NONODB_BUILD_VECTOR_ANN")
        .ok()
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"))
    {
        let nprobe = std::env::var("NONODB_VECTOR_ANN_PROBE")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(16);
        let only: Vec<String> = std::env::var("NONODB_VECTOR_ANN_COLLECTIONS")
            .ok()
            .map(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let store = default.store.clone();
        for name in store.collections()? {
            if !only.is_empty() && !only.iter().any(|wanted| wanted == &name) {
                continue;
            }
            if store.is_sharded(&name)? {
                continue;
            }
            let collection = store.collection(&name)?;
            for def in collection.list_vector_indexes()? {
                if def.ann.is_none() || !collection.vector_ann_sidecar_exists(&def.field) {
                    let stats = collection.build_vector_ann_index(&def.field, nprobe)?;
                    tracing::info!(
                        collection = %name,
                        field = %def.field,
                        entries = stats.entries,
                        clusters = stats.clusters,
                        nprobe = stats.nprobe,
                        bytes = stats.bytes,
                        "built vector ANN sidecar"
                    );
                }
            }
        }
    }

    // The default runtime is owned by `Databases`; do not keep an extra Arc
    // alive here or online compaction could never evict it.
    drop(default);

    let drain_timeout = drain_timeout();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let state_shutdown = shutdown_tx.clone();
    let replication_shutdown = shutdown_tx.clone();
    let control =
        control_plane::ControlPlane::new(databases.clone(), auth.clone(), backups.clone());
    control_plane::install(control.clone());
    control.start(shutdown_rx.clone());
    tokio::spawn(async move {
        shutdown_signal().await;
        tracing::info!("shutdown signal received; draining");
        let _ = shutdown_tx.send(true);
    });
    replicator::start(
        databases.clone(),
        data.clone(),
        shutdown_rx.clone(),
        replication_shutdown,
    )
    .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    retention::start(databases.clone(), shutdown_rx.clone())
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    stream_retention::start(databases.clone(), shutdown_rx.clone())
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    lease::start(data.clone(), shutdown_rx.clone())
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
    election::start(data.clone(), shutdown_rx.clone())
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;

    #[cfg(unix)]
    let instance_socket = Some(sock.as_path());
    #[cfg(not(unix))]
    let instance_socket = None;
    instance::start(&data, instance_socket, tcp_addr.as_deref())
        .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;

    let state = RootState {
        databases: databases.clone(),
        backups,
        imports,
        auth: auth.clone(),
        audit: audit.clone(),
        pairings: Arc::new(pairing::PairingManager::new()),
        cursors: Arc::new(cursor::Registry::new()),
        shutdown_tx: state_shutdown,
    };
    let auth_routes = Router::new()
        .route("/v1/auth", get(auth_api::summary))
        .route("/v1/auth/principals", post(auth_api::create_principal))
        .route(
            "/v1/auth/principals/:name",
            put(auth_api::update_principal).delete(auth_api::delete_principal),
        )
        .route("/v1/auth/tokens", post(auth_api::create_token))
        .route("/v1/auth/tokens/:kid", patch(auth_api::update_token))
        .route("/v1/auth/certificates", post(auth_api::create_certificate))
        .route(
            "/v1/auth/certificates/:fingerprint",
            patch(auth_api::update_certificate),
        )
        .layer(axum::middleware::from_fn(no_store));
    let redirect_state = state.clone();
    let app = Router::new()
        .route("/healthz", get(health))
        .route("/v1/capabilities", get(capabilities))
        .route("/v1/server", get(server))
        .route("/v1/network", get(network_api::view))
        .route(
            "/v1/network/firewall",
            put(network_api::save_firewall).delete(network_api::disable_firewall),
        )
        .route(
            "/v1/network/firewall/apply",
            post(network_api::apply_firewall),
        )
        .route("/readyz", get(ready))
        .route("/readyz/write", get(ready_write))
        .route("/metrics", get(metrics_handler))
        .route("/metrics/prometheus", get(prometheus_handler))
        .merge(auth_routes)
        .route("/v1/backups", get(backups_api::list))
        .route("/v1/backups/jobs", post(backups_api::upsert))
        .route(
            "/v1/backups/jobs/:id",
            axum::routing::delete(backups_api::delete),
        )
        .route("/v1/backups/jobs/:id/run", post(backups_api::run))
        .route("/v1/backups/keygen", post(backups_api::keygen))
        .route("/v1/backups/secret", post(backups_api::secret))
        .route("/v1/import", get(imports_api::view))
        .route("/v1/import/browse", post(imports_api::browse))
        .route("/v1/import/run", post(imports_api::run))
        .route("/v1/import/status/:id", get(imports_api::status))
        .route(
            "/v1/restore/preflight",
            post(imports_api::restore_preflight),
        )
        .route("/v1/restore", post(imports_api::restore))
        .route(
            "/v1/replication/status",
            get(replication_api::status_default),
        )
        .route(
            "/v1/replication/changes",
            get(replication_api::changes_default),
        )
        .route(
            "/v1/replication/snapshot",
            get(replication_api::snapshot_default),
        )
        .route(
            "/v1/replication/snapshot-sidecar",
            get(replication_api::sidecar_default),
        )
        .route(
            "/v1/replication/prune",
            post(replication_api::prune_default),
        )
        .route(
            "/v1/replication/shards",
            get(replication_api::shards_default),
        )
        .route(
            "/v1/replication/shards/changes",
            get(replication_api::shard_changes_default),
        )
        .route(
            "/v1/replication/shards/catalog",
            get(replication_api::shard_catalog_default),
        )
        .route(
            "/v1/replication/shards/snapshot",
            get(replication_api::shard_snapshot_default),
        )
        .route(
            "/v1/replication/shards/sidecars",
            get(replication_api::shard_sidecars_default),
        )
        .route(
            "/v1/replication/shards/sidecar",
            get(replication_api::shard_sidecar_default),
        )
        .route("/v1/replication/ack", post(replication_api::ack_default))
        .route("/v1/replication/acks", get(replication_api::acks_default))
        .route(
            "/v1/replication/acks/:node",
            delete(replication_api::forget_ack_default),
        )
        .route("/v1/replication/vote", post(replication_api::vote))
        .route("/v1/replication/primary", get(replication_api::primary))
        .route(
            "/v1/replication/pairings",
            get(pairing_api::list).post(pairing_api::create),
        )
        .route(
            "/v1/replication/pairings/:code",
            axum::routing::delete(pairing_api::revoke),
        )
        .route("/v1/replication/pair", post(pairing_api::pair))
        .route("/v1/replication/join", post(pairing_api::join))
        .route("/v1/replication/lease", post(replication_api::lease))
        .route("/v1/replication/pause", post(replication_api::pause))
        .route("/v1/replication/resume", post(replication_api::resume))
        .route(
            "/v1/replication/disconnect",
            post(replication_api::disconnect),
        )
        .route("/v1/replication/promote", post(replication_api::promote))
        .route("/v1/replication/demote", post(replication_api::demote))
        .route(
            "/v1/replication/source",
            axum::routing::put(replication_api::update_source),
        )
        .route(
            "/:database/v1/replication/status",
            get(replication_api::status),
        )
        .route(
            "/:database/v1/replication/changes",
            get(replication_api::changes),
        )
        .route(
            "/:database/v1/replication/snapshot",
            get(replication_api::snapshot),
        )
        .route(
            "/:database/v1/replication/snapshot-sidecar",
            get(replication_api::sidecar),
        )
        .route(
            "/:database/v1/replication/prune",
            post(replication_api::prune),
        )
        .route(
            "/:database/v1/replication/shards",
            get(replication_api::shards),
        )
        .route(
            "/:database/v1/replication/shards/changes",
            get(replication_api::shard_changes),
        )
        .route(
            "/:database/v1/replication/shards/catalog",
            get(replication_api::shard_catalog),
        )
        .route(
            "/:database/v1/replication/shards/snapshot",
            get(replication_api::shard_snapshot),
        )
        .route(
            "/:database/v1/replication/shards/sidecars",
            get(replication_api::shard_sidecars),
        )
        .route(
            "/:database/v1/replication/shards/sidecar",
            get(replication_api::shard_sidecar),
        )
        .route("/:database/v1/replication/ack", post(replication_api::ack))
        .route("/:database/v1/replication/acks", get(replication_api::acks))
        .route(
            "/:database/v1/replication/acks/:node",
            delete(replication_api::forget_ack),
        )
        .route("/v1/exec", post(exec))
        .route("/v1/watch", post(watch_stream))
        .route("/:database/v1/exec", post(exec))
        .route("/:database/v1/watch", post(watch_stream))
        .route("/:database/v1/capabilities", get(capabilities))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            sharded_http_guard,
        ))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES))
        .layer(axum::middleware::from_fn(http_access_log))
        .layer(axum::middleware::from_fn_with_state(
            redirect_state,
            write_location,
        ))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            inject_app_state,
        ));

    // Optional TCP listener (with TLS when a certificate and key are provided).
    let mut tcp_task: Option<tokio::task::JoinHandle<()>> = None;
    if let Some(addr) = tcp_addr.as_deref() {
        let auth = auth.clone().ok_or("NONODB_TCP requires NONODB_AUTH_FILE")?;
        let tls = match (
            std::env::var("NONODB_TLS_CERT"),
            std::env::var("NONODB_TLS_KEY"),
        ) {
            (Ok(cert), Ok(key)) => Some(tls_acceptor(&cert, &key, auth.clone(), audit.clone())?),
            (Err(_), Err(_)) => {
                if std::env::var_os("NONODB_TLS_CLIENT_CA").is_some() {
                    return Err(
                        "NONODB_TLS_CLIENT_CA requires NONODB_TLS_CERT and NONODB_TLS_KEY".into(),
                    );
                }
                tracing::warn!("NONODB_TCP without TLS (missing NONODB_TLS_CERT/KEY)");
                None
            }
            _ => return Err("provide both NONODB_TLS_CERT and NONODB_TLS_KEY".into()),
        };
        if let Some(setup) = &tls {
            spawn_tls_reload(setup.clone(), shutdown_rx.clone());
        }
        let app_tcp = app.clone();
        let addr = addr.to_string();
        let shutdown = shutdown_rx.clone();
        tcp_task = Some(tokio::spawn(async move {
            if let Err(e) = serve_tcp(&addr, tls, app_tcp, shutdown, drain_timeout).await {
                tracing::error!(?e, %addr, "TCP listener stopped");
            }
        }));
    }

    let mut mongo_task: Option<tokio::task::JoinHandle<()>> = None;
    if let Some(addr) = mongo_addr.as_deref() {
        let addr = addr.to_string();
        let shutdown = shutdown_rx.clone();
        let mongo_state = state.clone();
        let limits = mongo_limits.ok_or("NONODB_MONGO_ADDR requires MongoDB wire limits")?;
        mongo_task = Some(tokio::spawn(async move {
            if let Err(e) = mongo_wire::serve(
                &addr,
                mongo_state,
                mongo_auth,
                mongo_tls,
                shutdown,
                drain_timeout,
                limits,
            )
            .await
            {
                tracing::error!(?e, %addr, "Mongo wire listener stopped");
            }
        }));
    }

    #[cfg(not(unix))]
    {
        // Windows and other non-Unix platforms do not have Unix domain sockets
        // in tokio. TCP is therefore required there.
        if tcp_addr.is_none() {
            return Err(
                "NONODB_TCP is required on this platform (Unix sockets are unavailable)".into(),
            );
        }
        tracing::info!(
            version = env!("CARGO_PKG_VERSION"),
            data = %data.display(),
            tcp = tcp_addr.as_deref().unwrap_or(""),
            mongo = mongo_addr.as_deref().unwrap_or(""),
            "nonodb daemon listening"
        );
        let mut shutdown = shutdown_rx.clone();
        wait_for_shutdown(&mut shutdown).await;
        if let Some(task) = tcp_task {
            if let Err(e) = task.await {
                tracing::warn!(?e, "TCP listener task failed during shutdown");
            }
        }
        if let Some(task) = mongo_task {
            if let Err(e) = task.await {
                tracing::warn!(?e, "Mongo wire listener task failed during shutdown");
            }
        }
        wait_for_writer(drain_timeout).await;
        instance::stop();
        tracing::info!("nonodb daemon stopped");
        return Ok(());
    }

    #[cfg(unix)]
    {
        if let Some(parent) = sock.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        // The daemon is the sole owner of the socket - remove any orphaned file.
        let _ = std::fs::remove_file(&sock);

        let listener = tokio::net::UnixListener::bind(&sock)?;
        server_info::set_unix(&sock);
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&sock, std::fs::Permissions::from_mode(0o660))?;
        }

        tracing::info!(
            version = env!("CARGO_PKG_VERSION"),
            data = %data.display(),
            sock = %sock.display(),
            mongo = mongo_addr.as_deref().unwrap_or(""),
            "nonodb daemon listening"
        );

        let mut shutdown = shutdown_rx.clone();
        let mut connections = JoinSet::new();
        loop {
            let stream = tokio::select! {
                _ = wait_for_shutdown(&mut shutdown) => break,
                accepted = listener.accept() => accepted?.0,
            };

            if !peer_allowed(&stream) {
                tracing::warn!("rejected UDS connection: disallowed uid/gid");
                continue;
            }

            let app = app.clone().layer(Extension(auth::ConnectionAuth::unix()));
            let shutdown = shutdown_rx.clone();
            connections.spawn(async move {
                serve_stream(stream, app, shutdown).await;
            });
        }
        drop(listener);
        let _ = std::fs::remove_file(&sock);

        drain_connections(connections, drain_timeout, "uds").await;
        if let Some(task) = tcp_task {
            if let Err(e) = task.await {
                tracing::warn!(?e, "TCP listener task failed during shutdown");
            }
        }
        if let Some(task) = mongo_task {
            if let Err(e) = task.await {
                tracing::warn!(?e, "Mongo wire listener task failed during shutdown");
            }
        }
        wait_for_writer(drain_timeout).await;
        instance::stop();
        tracing::info!("nonodb daemon stopped");
        Ok(())
    }
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "info,nonodb=debug".into());
    let json = std::env::var("NONODB_LOG_FORMAT")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "json"))
        .unwrap_or(false);
    if json {
        tracing_subscriber::fmt()
            .json()
            .flatten_event(true)
            .with_env_filter(filter)
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let location = info
            .location()
            .map(|location| format!("{}:{}", location.file(), location.line()))
            .unwrap_or_else(|| "unknown".into());
        tracing::error!(panic = %info, %location, "daemon panicked");
        default_hook(info);
    }));
}

fn drain_timeout() -> Duration {
    Duration::from_secs(
        std::env::var("NONODB_DRAIN_TIMEOUT")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(30),
    )
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    let _ = shutdown.changed().await;
}

async fn drain_connections(mut connections: JoinSet<()>, timeout: Duration, listener: &str) {
    if connections.is_empty() {
        return;
    }
    let started = std::time::Instant::now();
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match tokio::time::timeout_at(deadline, connections.join_next()).await {
            Ok(Some(Ok(()))) => {}
            Ok(Some(Err(err))) if err.is_cancelled() => {}
            Ok(Some(Err(err))) => tracing::debug!(?err, listener, "connection task failed"),
            Ok(None) => break,
            Err(_) => {
                let remaining = connections.len();
                tracing::warn!(
                    listener,
                    remaining,
                    timeout_secs = timeout.as_secs(),
                    "graceful drain timed out; aborting connections"
                );
                connections.shutdown().await;
                break;
            }
        }
    }
    tracing::info!(
        listener,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "connections drained"
    );
}

async fn wait_for_writer(timeout: Duration) {
    use std::sync::atomic::Ordering::Relaxed;
    let started = std::time::Instant::now();
    let deadline = tokio::time::Instant::now() + timeout;
    let mut idle_since = None;
    loop {
        let queue = metrics::QUEUE_LEN.load(Relaxed);
        let busy = metrics::WRITER_BUSY.load(Relaxed);
        if queue == 0 && busy == 0 {
            let since = idle_since.get_or_insert_with(std::time::Instant::now);
            if since.elapsed() >= Duration::from_millis(100) {
                tracing::info!(
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "writer drained"
                );
                return;
            }
        } else {
            idle_since = None;
        }
        if tokio::time::Instant::now() >= deadline {
            tracing::warn!(
                queue,
                busy,
                timeout_secs = timeout.as_secs(),
                "writer drain timed out"
            );
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[derive(Clone)]
struct TlsSetup {
    acceptor: Arc<RwLock<TlsAcceptor>>,
    cert: String,
    key: String,
    client_ca: Option<String>,
    auth: Arc<auth::AuthState>,
    client_auth: bool,
    audit: Option<Arc<audit::AuditLog>>,
    revocation: Option<Arc<revocation::RevocationState>>,
}

fn fingerprint(cert: &CertificateDer<'_>) -> [u8; 32] {
    let digest = digest(&SHA256, cert.as_ref());
    let mut out = [0u8; 32];
    out.copy_from_slice(digest.as_ref());
    out
}

fn read_client_ca(path: &Path) -> Result<Arc<RootCertStore>, Box<dyn std::error::Error>> {
    let mut reader = BufReader::new(std::fs::File::open(path)?);
    let certs = rustls_pemfile::certs(&mut reader).collect::<Result<Vec<_>, _>>()?;
    if certs.is_empty() {
        return Err(format!("no CA certificates in {}", path.display()).into());
    }
    let mut roots = RootCertStore::empty();
    for cert in certs {
        roots.add(cert)?;
    }
    Ok(Arc::new(roots))
}

fn tls_acceptor(
    cert: &str,
    key: &str,
    auth: Arc<auth::AuthState>,
    audit: Option<Arc<audit::AuditLog>>,
) -> Result<TlsSetup, Box<dyn std::error::Error>> {
    let client_ca = std::env::var("NONODB_TLS_CLIENT_CA")
        .ok()
        .filter(|value| !value.is_empty());
    let (acceptor, client_auth) =
        build_tls_acceptor(cert, key, client_ca.as_deref(), auth.clone(), audit.clone())?;
    let revocation = revocation::RevocationState::from_env(client_ca.as_deref())?;
    Ok(TlsSetup {
        acceptor: Arc::new(RwLock::new(acceptor)),
        cert: cert.to_string(),
        key: key.to_string(),
        client_ca,
        auth,
        client_auth,
        audit,
        revocation,
    })
}

fn build_tls_acceptor(
    cert: &str,
    key: &str,
    client_ca: Option<&str>,
    _auth: Arc<auth::AuthState>,
    _audit: Option<Arc<audit::AuditLog>>,
) -> Result<(TlsAcceptor, bool), Box<dyn std::error::Error>> {
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let mut cert_reader = BufReader::new(std::fs::File::open(cert)?);
    let certs = rustls_pemfile::certs(&mut cert_reader).collect::<Result<Vec<_>, _>>()?;
    let mut key_reader = BufReader::new(std::fs::File::open(key)?);
    let key =
        rustls_pemfile::private_key(&mut key_reader)?.ok_or("no private key in NONODB_TLS_KEY")?;

    let client_auth_mode = std::env::var("NONODB_TLS_CLIENT_AUTH")
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| {
            if client_ca.is_some() {
                "required".into()
            } else {
                "off".into()
            }
        })
        .to_ascii_lowercase();
    if !matches!(client_auth_mode.as_str(), "off" | "required" | "optional") {
        return Err("NONODB_TLS_CLIENT_AUTH must be one of: off, required, optional".into());
    }
    if client_ca.is_some() && client_auth_mode == "off" {
        return Err(
            "NONODB_TLS_CLIENT_AUTH=off cannot be combined with NONODB_TLS_CLIENT_CA".into(),
        );
    }

    let builder = ServerConfig::builder();
    let config = if let Some(ca) = client_ca {
        let roots = read_client_ca(Path::new(ca))?;
        let mut verifier = WebPkiClientVerifier::builder(roots);
        if client_auth_mode == "optional" {
            verifier = verifier.allow_unauthenticated();
        }
        let verifier = verifier.build()?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)?
    } else {
        if client_auth_mode != "off" {
            return Err("NONODB_TLS_CLIENT_AUTH requires NONODB_TLS_CLIENT_CA".into());
        }
        builder.with_no_client_auth().with_single_cert(certs, key)?
    };
    if let Err(error) = metrics::record_certificate_expiry("server", Path::new(cert)) {
        tracing::warn!(%error, "TLS certificate expiry metric unavailable");
    }
    Ok((TlsAcceptor::from(Arc::new(config)), client_ca.is_some()))
}

fn tls_signature(setup: &TlsSetup) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    for path in std::iter::once(setup.cert.as_str())
        .chain(std::iter::once(setup.key.as_str()))
        .chain(setup.client_ca.as_deref())
    {
        path.hash(&mut hasher);
        if let Ok(metadata) = std::fs::metadata(path) {
            metadata.len().hash(&mut hasher);
            if let Ok(modified) = metadata.modified() {
                if let Ok(duration) = modified.duration_since(std::time::UNIX_EPOCH) {
                    duration.as_nanos().hash(&mut hasher);
                }
            }
        }
    }
    hasher.finish()
}

fn spawn_tls_reload(setup: TlsSetup, mut shutdown: watch::Receiver<bool>) {
    if let Some(revocation) = setup.revocation.clone() {
        let mut revocation_shutdown = shutdown.clone();
        tokio::spawn(async move {
            let interval = revocation.refresh_interval();
            loop {
                tokio::select! {
                    _ = wait_for_shutdown(&mut revocation_shutdown) => break,
                    _ = tokio::time::sleep(interval) => {}
                }
                revocation.refresh().await;
            }
            tracing::info!("revocation refresh watcher stopped");
        });
    }
    let interval = std::env::var("NONODB_TLS_RELOAD_INTERVAL")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(30);
    if interval == 0 {
        return;
    }
    tokio::spawn(async move {
        let mut signature = tls_signature(&setup);
        loop {
            tokio::select! {
                _ = wait_for_shutdown(&mut shutdown) => break,
                _ = tokio::time::sleep(Duration::from_secs(interval)) => {}
            }
            let next = tls_signature(&setup);
            if next == signature {
                continue;
            }
            match build_tls_acceptor(
                &setup.cert,
                &setup.key,
                setup.client_ca.as_deref(),
                setup.auth.clone(),
                setup.audit.clone(),
            ) {
                Ok((acceptor, _client_auth)) => {
                    *setup
                        .acceptor
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) = acceptor;
                    signature = next;
                    tracing::info!("TLS certificate reloaded");
                }
                Err(error) => {
                    tracing::error!(
                        ?error,
                        "TLS certificate reload failed; keeping previous certificate"
                    );
                }
            }
        }
        tracing::info!("TLS reload watcher stopped");
    });
}

async fn serve_tcp(
    addr: &str,
    tls: Option<TlsSetup>,
    app: Router,
    mut shutdown: watch::Receiver<bool>,
    drain_timeout: Duration,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?.to_string();
    server_info::set_tcp(addr, &bound, tls.is_some());
    tracing::info!(
        %addr,
        tls = tls.is_some(),
        mtls = tls.as_ref().is_some_and(|t| t.client_auth),
        "TCP listener"
    );
    let mut connections = JoinSet::new();
    loop {
        let (stream, peer) = tokio::select! {
            _ = wait_for_shutdown(&mut shutdown) => break,
            accepted = listener.accept() => accepted?,
        };
        let app = app.clone();
        let tls = tls.clone();
        let shutdown = shutdown.clone();
        connections.spawn(async move {
            let Some(tls) = tls else {
                let app = app.clone().layer(Extension(auth::ConnectionAuth::tcp(
                    None,
                    Some(peer.to_string()),
                    false,
                )));
                serve_stream(stream, app, shutdown).await;
                return;
            };
            let connection = auth::ConnectionAuth::tcp(None, Some(peer.to_string()), true);
            let now = Instant::now();
            if let Some(block) = tls.auth.block_info(&connection, now) {
                metrics::inc(&metrics::AUTH_BLOCKED_REQUESTS);
                let retry_after = block.retry_after.as_secs().max(1);
                audit_tls(
                    tls.audit.as_deref(),
                    peer,
                    "rate_limited",
                    Some(audit::AuthAudit {
                        failures: block.failures,
                        blocked_for_secs: Some(retry_after),
                    }),
                );
                tracing::warn!(%peer, retry_after, "TLS client blocked after failed logins");
                return;
            }
            let acceptor = tls
                .acceptor
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            let mut handshake_shutdown = shutdown.clone();
            let stream = tokio::select! {
                _ = wait_for_shutdown(&mut handshake_shutdown) => return,
                accepted = acceptor.accept(stream) => match accepted {
                    Ok(stream) => stream,
                    Err(e) => {
                        tracing::debug!(?e, %peer, "TLS handshake failed");
                        return;
                    }
                },
            };
            let cert_fingerprint = match stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
            {
                Some(cert) => {
                    if let Some(revocation) = &tls.revocation {
                        if let Err(reason) = revocation.check_peer(cert.as_ref()).await {
                            audit_tls(tls.audit.as_deref(), peer, "unauthorized", None);
                            tracing::warn!(%peer, %reason, "mTLS client rejected by revocation policy");
                            return;
                        }
                    }
                    let fingerprint = fingerprint(cert);
                    match tls.auth.registry().authenticate_certificate(&fingerprint) {
                        Ok(principal) => {
                            tracing::debug!(
                                %peer,
                                principal = principal.name(),
                                "mTLS client accepted"
                            );
                            Some(fingerprint)
                        }
                        Err(reason) => {
                            let failure = tls.auth.record_auth_failure(&connection, Instant::now());
                            let audit = failure.map(|failure| audit::AuthAudit {
                                failures: failure.failures,
                                blocked_for_secs: failure.blocked_for.map(|d| d.as_secs().max(1)),
                            });
                            if let Some(failure) = failure {
                                if let Some(blocked_for) = failure.blocked_for {
                                    metrics::inc(&metrics::AUTH_BLOCKED_REQUESTS);
                                    audit_tls(tls.audit.as_deref(), peer, "rate_limited", audit);
                                    tracing::warn!(
                                        %peer,
                                        %reason,
                                        retry_after = blocked_for.as_secs().max(1),
                                        "mTLS client rejected and blocked"
                                    );
                                    return;
                                }
                            }
                            audit_tls(tls.audit.as_deref(), peer, "unauthorized", audit);
                            tracing::warn!(%peer, %reason, "mTLS client rejected");
                            return;
                        }
                    }
                }
                None => None,
            };
            let app = app.clone().layer(Extension(auth::ConnectionAuth::tcp(
                cert_fingerprint,
                Some(peer.to_string()),
                true,
            )));
            serve_stream(stream, app, shutdown).await;
        });
    }
    drop(listener);
    drain_connections(connections, drain_timeout, "tcp").await;
    Ok(())
}

async fn serve_stream<I>(io: I, app: Router, mut shutdown: watch::Receiver<bool>)
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let io = TokioIo::new(io);
    let service = TowerToHyperService::new(app);
    let mut connection = Box::pin(http1::Builder::new().serve_connection(io, service));
    tokio::select! {
        result = &mut connection => {
            if let Err(err) = result {
                tracing::debug!(?err, "connection closed");
            }
        }
        _ = wait_for_shutdown(&mut shutdown) => {
            connection.as_mut().graceful_shutdown();
            if let Err(err) = connection.await {
                tracing::debug!(?err, "connection closed during drain");
            }
        }
    }
}

/// Periodic LMDB snapshots. With PITR enabled, snapshots are the verified
/// base for WAL retention: only a snapshot whose metadata was fsynced may
/// allow pruning older WAL segments.
pub(crate) fn spawn_snapshots(
    store: Arc<Store>,
    dir: PathBuf,
    wal_dir: PathBuf,
    database: String,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> Option<std::thread::JoinHandle<()>> {
    let interval = std::env::var("NONODB_SNAPSHOT_INTERVAL")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .map(Duration::from_secs)
        .unwrap_or(Duration::from_secs(300));
    let keep = std::env::var("NONODB_SNAPSHOT_KEEP")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(24);
    std::thread::Builder::new()
        .name(format!("nonodb-snapshots-{database}"))
        .spawn(move || {
            if let Err(e) = std::fs::create_dir_all(&dir) {
                metrics::record_snapshot_failure(&database);
                tracing::error!(?e, dir = %dir.display(), "cannot create snapshot directory");
                return;
            }
            let mut last_run = std::time::Instant::now()
                .checked_sub(interval)
                .unwrap_or_else(std::time::Instant::now);
            loop {
                if stop.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
                let requested = crate::wal::take_snapshot_request(&store);
                if requested || last_run.elapsed() >= interval {
                    snapshot_once(&store, &dir, &wal_dir, &database, keep);
                    last_run = std::time::Instant::now();
                }
                // Wake quickly for WAL pressure and shutdown; the actual
                // snapshot cadence is still governed by `interval`.
                std::thread::sleep(Duration::from_millis(500));
            }
        })
        .ok()
}

fn snapshot_once(
    store: &Store,
    dir: &std::path::Path,
    wal_dir: &std::path::Path,
    database: &str,
    keep: usize,
) {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let path = dir.join(format!("data-{stamp}.mdb"));
    let head = store.replication_head().unwrap_or(0);
    let started = std::time::Instant::now();
    match store.copy_to_file(&path, nonodb_core::heed::CompactionOption::Enabled) {
        Ok(file) => {
            if let Err(e) = file.sync_all() {
                metrics::record_snapshot_failure(database);
                tracing::warn!(?e, "snapshot fsync failed");
                let _ = std::fs::remove_file(&path);
                return;
            }
            drop(file);
            if let Err(error) = nonodb_core::pitr::write_snapshot_meta(&path, database, head) {
                metrics::record_snapshot_failure(database);
                tracing::warn!(path = %path.display(), error = %error, "snapshot metadata write failed");
                let _ = std::fs::remove_file(&path);
                nonodb_core::pitr::remove_snapshot_meta(&path);
                return;
            }
            metrics::record_snapshot_success(database, started.elapsed());
            tracing::info!(path = %path.display(), head, "snapshot zapisany");
            let floor = prune_snapshots(dir, keep);
            if let Some(through) = floor {
                // The WAL thread owns the active file handle and performs the
                // actual prune safely after rotating if necessary.
                let _ = wal_dir;
                crate::wal::request_prune(store, through);
            }
        }
        Err(e) => {
            metrics::record_snapshot_failure(database);
            tracing::error!(?e, "snapshot failed");
        }
    }
}

/// Prunes old snapshots. Returns the replication head of the snapshot that
/// still covers the oldest retained restore point. `None` means no WAL may be
/// pruned (legacy/missing metadata or PITR disabled).
fn prune_snapshots(dir: &std::path::Path, keep: usize) -> Option<u64> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return None;
    };
    let mut files: Vec<(u64, PathBuf)> = entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("data-") && n.ends_with(".mdb"))
        })
        .filter_map(|path| snapshot_timestamp(&path).map(|stamp| (stamp, path)))
        .collect();
    files.sort_by_key(|(stamp, _)| *stamp);
    if files.is_empty() {
        return None;
    }
    if !crate::wal::enabled() {
        let excess = files.len().saturating_sub(keep);
        for (_, old) in files.into_iter().take(excess) {
            if let Err(e) = std::fs::remove_file(&old) {
                tracing::warn!(?e, path = %old.display(), "cannot remove old snapshot");
            }
            nonodb_core::pitr::remove_snapshot_meta(&old);
        }
        return None;
    }

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let window_ms = crate::wal::retention_secs().saturating_mul(1000);
    let newest = files.len() - 1;
    // Keep the oldest retained base and the newest recovery point. The base is
    // the newest snapshot at or before the retention window; before a full
    // window has elapsed it is the oldest snapshot available.
    let floor = files
        .iter()
        .rposition(|(stamp, _)| stamp.saturating_add(window_ms) <= now)
        .unwrap_or(0);
    for (index, (_, path)) in files.iter().enumerate() {
        if index == floor || index == newest {
            continue;
        }
        if let Err(e) = std::fs::remove_file(path) {
            tracing::warn!(?e, path = %path.display(), "cannot remove old snapshot");
            continue;
        }
        nonodb_core::pitr::remove_snapshot_meta(path);
    }
    let meta = nonodb_core::pitr::read_snapshot_meta(&files[floor].1)
        .ok()
        .flatten()?;
    Some(meta.replication_head)
}

fn snapshot_timestamp(path: &std::path::Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let value = name.strip_prefix("data-")?.strip_suffix(".mdb")?;
    value.parse::<u64>().ok()
}

async fn no_store(request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn http_access_log(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let started = std::time::Instant::now();
    let response = next.run(request).await;
    if !matches!(path.as_str(), "/healthz" | "/metrics") {
        tracing::info!(
            http.method = %method,
            http.path = %path,
            http.status = response.status().as_u16(),
            duration_ms = started.elapsed().as_secs_f64() * 1000.0,
            "http request"
        );
    }
    response
}

async fn health() -> Json<Value> {
    Json(json!({ "ok": true }))
}

/// Public capability contract used by clients and migration tooling.
async fn sharded_http_guard(
    State(_state): State<RootState>,
    req: AxumRequest,
    next: Next,
) -> Response {
    next.run(req).await
}

/// Attaches the runtime-independent per-request `AppState`.
///
/// No database is resolved here: resolving a user-supplied database name before
/// the handler authenticates the request leaks database existence (404 vs 401)
/// and lets unauthenticated clients open or evict databases. Database handlers
/// authenticate first and then call `AppState::for_database`, which also keeps
/// health/metrics/admin endpoints responsive while a database is compacted.
async fn inject_app_state(
    State(root): State<RootState>,
    mut request: AxumRequest,
    next: Next,
) -> Response {
    request.extensions_mut().insert(root.root_app());
    next.run(request).await
}

async fn capabilities() -> Json<Value> {
    Json(server_info::capabilities())
}

/// Returns the actual listener addresses of this daemon (admin only).
async fn server(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    let (principal, started) =
        match auth_api::start_admin(&state, &connection, &headers, "server_info") {
            Ok(value) => value,
            Err(response) => return response,
        };
    audit_control(
        &state,
        &connection,
        principal.name(),
        "server_info",
        true,
        None,
        started,
        None,
    );
    (
        StatusCode::OK,
        Json(json!({ "ok": true, "result": server_info::snapshot() })),
    )
}

/// Readiness checks the writer and a real LMDB read transaction. Liveness stays
/// cheap and public at `/healthz`; orchestrators should use `/readyz`. While
/// the default database is being compacted online the check stays ready
/// without waiting for the copy: the live `data.mdb` remains intact and the
/// runtime is reopened when compaction finishes.
async fn ready(Extension(state): Extension<AppState>) -> (StatusCode, Json<Value>) {
    let role = replicator::role();
    let writable = replicator::writable();
    let lease_valid = replicator::lease_valid();
    let read_only = !writable;
    let writer_required = replicator::role_is_primary();
    let default_name = databases::DEFAULT_DATABASE;
    let mut compacting = state.databases.is_compacting(default_name);
    let runtime = if compacting {
        None
    } else {
        match state.databases.runtime_if_open(default_name).await {
            Some(runtime) => Some(runtime),
            None => match state.databases.get(default_name).await {
                Ok(runtime) => Some(runtime),
                Err(error) if error.code == "database_compacting" => {
                    compacting = true;
                    None
                }
                Err(_) => None,
            },
        }
    };
    let (writer_ok, storage_ok, storage_error) = if compacting {
        (true, true, None)
    } else if let Some(runtime) = runtime {
        let writer_ok = !writer_required || (writable && runtime.writer_alive());
        let store = runtime.store.clone();
        drop(runtime);
        let storage = tokio::task::spawn_blocking(move || {
            let txn = store.read_txn().map_err(|err| err.to_string())?;
            txn.commit().map_err(|err| err.to_string())
        })
        .await;
        let (storage_ok, storage_error) = match storage {
            Ok(Ok(())) => (true, None),
            Ok(Err(err)) => (false, Some(err)),
            Err(err) => (false, Some(format!("readiness task failed: {err}"))),
        };
        (writer_ok, storage_ok, storage_error)
    } else {
        (
            false,
            false,
            Some("default database runtime is not available".to_string()),
        )
    };
    let root = state.databases.root().to_path_buf();
    let sharded =
        tokio::task::spawn_blocking(move || crate::sharding::sharded_readiness(&root, false)).await;
    let sharded = sharded.ok().and_then(Result::ok).unwrap_or_default();
    let failing_shards = shard_readiness_failures(&sharded);
    let missing_shards: usize = sharded
        .iter()
        .flat_map(|collection| collection.shards.iter())
        .filter(|shard| !shard.present)
        .count();
    let failed_shards: usize = sharded
        .iter()
        .flat_map(|collection| collection.shards.iter())
        .filter(|shard| shard.present && !shard.readable)
        .count();
    let sharded_ok = sharded.iter().all(|collection| collection.ready);
    let ok = writer_ok && storage_ok && sharded_ok;
    let status = if ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(json!({
            "ok": ok,
            "compacting": compacting,
            "checks": {
                "writer": writer_ok,
                "writer_required": writer_required,
                "lease_valid": lease_valid,
                "storage": storage_ok,
                "storage_error": storage_error,
                "sharded": sharded_ok,
                "sharded_missing": missing_shards,
                "sharded_failed": failed_shards,
            },
            "sharded": {
                "enabled": !sharded.is_empty(),
                "degraded": !sharded_ok,
                "missing_shards": missing_shards,
                "failed_shards": failed_shards,
                "failing_shards": failing_shards,
                "collections": sharded,
            },
            "replication": {
                "role": role,
                "read_only": read_only,
                "write_url": replicator::write_url(state.databases.root()).unwrap_or(None),
            }
        })),
    )
}

/// Flattens per-shard readiness into stable `database/collection#shard`
/// entries so a 503 body names the exact shard an operator must inspect.
fn shard_readiness_failures(
    collections: &[nonodb_core::shard_replication::ShardedCollectionReadiness],
) -> Vec<Value> {
    let mut out = Vec::new();
    for collection in collections {
        for shard in &collection.shards {
            let writable_failed = shard.writable == Some(false);
            if shard.readable && !writable_failed {
                continue;
            }
            out.push(json!({
                "database": collection.database,
                "collection": collection.collection,
                "shard": shard.shard,
                "name": format!("{}/{}#{}", collection.database, collection.collection, shard.shard),
                "path": shard.path,
                "present": shard.present,
                "readable": shard.readable,
                "writable": shard.writable,
                "error": shard.error,
            }));
        }
    }
    out
}

async fn write_location(
    State(state): State<RootState>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let response = next.run(request).await;
    if response.status() != StatusCode::FORBIDDEN || replicator::writable() {
        return response;
    }
    let write_url = match replicator::write_url(state.databases.root()) {
        Ok(Some(write_url)) => write_url,
        _ => return response,
    };
    let (parts, body) = response.into_parts();
    let bytes = match axum::body::to_bytes(body, 64 * 1024).await {
        Ok(bytes) => bytes,
        Err(_) => return Response::from_parts(parts, Body::empty()),
    };
    let mut payload = serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null);
    let read_only = payload
        .pointer("/error/code")
        .and_then(Value::as_str)
        .is_some_and(|code| code == "read_only");
    if read_only {
        if let Some(object) = payload.get_mut("error").and_then(Value::as_object_mut) {
            object.insert("write_url".to_string(), Value::String(write_url.clone()));
        } else if let Some(object) = payload.as_object_mut() {
            object.insert("write_url".to_string(), Value::String(write_url.clone()));
        }
    }
    let body = if read_only {
        serde_json::to_vec(&payload).unwrap_or_else(|_| bytes.to_vec())
    } else {
        bytes.to_vec()
    };
    let mut response = Response::from_parts(parts, Body::from(body));
    if read_only {
        if let Ok(value) = HeaderValue::from_str(&write_url) {
            response
                .headers_mut()
                .insert(axum::http::header::LOCATION, value);
        }
        response
            .headers_mut()
            .remove(axum::http::header::CONTENT_LENGTH);
    }
    response
}

async fn ready_write(Extension(state): Extension<AppState>) -> axum::response::Response {
    use axum::response::IntoResponse;
    let writable = replicator::writable();
    let write_url = replicator::write_url(state.databases.root()).unwrap_or(None);
    let root = state.databases.root().to_path_buf();
    let sharded = if writable {
        let readiness =
            tokio::task::spawn_blocking(move || crate::sharding::sharded_readiness(&root, true))
                .await;
        readiness.ok().and_then(Result::ok).unwrap_or_default()
    } else {
        Vec::new()
    };
    let failing_shards = shard_readiness_failures(&sharded);
    let sharded_writable = sharded.iter().all(|collection| collection.writable);
    let ok = writable && sharded_writable;
    let status = if ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let mut response = (
        status,
        Json(json!({
            "ok": ok,
            "role": replicator::role(),
            "epoch": replicator::epoch(),
            "write_url": write_url,
            "sharded_writable": sharded_writable,
            "failing_shards": failing_shards,
            "sharded": sharded,
        })),
    )
        .into_response();
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    if let Some(write_url) = write_url {
        if let Ok(value) = HeaderValue::from_str(&write_url) {
            response
                .headers_mut()
                .insert(axum::http::header::LOCATION, value);
        }
    }
    response
}

async fn metrics_handler(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    let started = Instant::now();
    let principal = match authenticate_with_guard(&state, &connection, &headers) {
        Ok(principal) => principal,
        Err((err, auth_audit)) => {
            let status = error_status(&err);
            audit_control(
                &state,
                &connection,
                "anonymous",
                "metrics",
                false,
                Some(&err.message),
                started,
                auth_audit,
            );
            return (status, Json(json!({ "ok": false, "error": err })));
        }
    };
    if !principal.allows_metrics() {
        let err = ApiError::forbidden();
        audit_control(
            &state,
            &connection,
            principal.name(),
            "metrics",
            false,
            Some(&err.message),
            started,
            None,
        );
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": err })),
        );
    }
    audit_control(
        &state,
        &connection,
        principal.name(),
        "metrics",
        true,
        None,
        started,
        None,
    );
    if let Some(auth) = &state.auth {
        auth.refresh_blocked_clients();
    }
    let mut snapshot = metrics::snapshot();
    let mut columnar = Vec::new();
    let default_store = match state
        .databases
        .runtime_if_open(databases::DEFAULT_DATABASE)
        .await
    {
        Some(runtime) => Some(runtime.store.clone()),
        None => state
            .databases
            .get(databases::DEFAULT_DATABASE)
            .await
            .ok()
            .map(|runtime| runtime.store.clone()),
    };
    if let Some(store) = &default_store {
        for name in store.collections().unwrap_or_default() {
            if store.sharded_names().unwrap_or_default().contains(&name) {
                continue;
            }
            if let Ok(Some(stats)) = store.columnar_stats(&name) {
                columnar.push(json!({
                    "collection": name,
                    "rows": stats.rows,
                    "buckets": stats.buckets,
                    "open_buckets": stats.open_buckets,
                    "sealed_buckets": stats.sealed_buckets,
                    "id_entries": stats.id_entries,
                    "deletes": stats.deletes,
                    "data_bytes": stats.data_bytes,
                    "open_bytes": stats.open_bytes,
                    "sealed_bytes": stats.sealed_bytes,
                    "id_bytes": stats.id_bytes,
                    "raw_bytes": stats.raw_bytes,
                    "raw_rows": stats.raw_rows,
                }));
            }
        }
        for name in store.sharded_names().unwrap_or_default() {
            if let Ok(collection) = crate::sharding::cached_sharded_read(store.env().path(), &name)
            {
                if let Ok(stats) = collection.stats() {
                    columnar.push(json!({
                        "collection": name,
                        "sharded": true,
                        "shards": stats.shards,
                        "rows": stats.rows,
                        "buckets": stats.buckets,
                        "data_bytes": stats.data_bytes,
                        "open_bytes": stats.open_bytes,
                        "sealed_bytes": stats.sealed_bytes,
                        "id_bytes": stats.id_bytes,
                        "raw_bytes": stats.raw_bytes,
                        "raw_rows": stats.raw_rows,
                    }));
                }
            }
        }
    }
    if let Some(object) = snapshot.as_object_mut() {
        object.insert("columnar_collections".into(), Value::Array(columnar));
    }
    (StatusCode::OK, Json(snapshot))
}

async fn prometheus_handler(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
) -> Response {
    let started = Instant::now();
    let principal = match authenticate_with_guard(&state, &connection, &headers) {
        Ok(principal) => principal,
        Err((err, auth_audit)) => {
            let status = error_status(&err);
            audit_control(
                &state,
                &connection,
                "anonymous",
                "metrics_prometheus",
                false,
                Some(&err.message),
                started,
                auth_audit,
            );
            return (status, Json(json!({ "ok": false, "error": err }))).into_response();
        }
    };
    if !principal.allows_metrics() {
        let err = ApiError::forbidden();
        audit_control(
            &state,
            &connection,
            principal.name(),
            "metrics_prometheus",
            false,
            Some(&err.message),
            started,
            None,
        );
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "ok": false, "error": err })),
        )
            .into_response();
    }
    audit_control(
        &state,
        &connection,
        principal.name(),
        "metrics_prometheus",
        true,
        None,
        started,
        None,
    );
    if let Some(auth) = &state.auth {
        auth.refresh_blocked_clients();
    }
    let mut heads = Vec::new();
    let mut applied = Vec::new();
    let mut acks = Vec::new();
    let mut stream_rows: Vec<metrics::StreamMetricRow> = Vec::new();
    let mut shard_rows: Vec<metrics::ShardMetricRow> = Vec::new();
    let mut shard_skew_rows: Vec<metrics::ShardSkewRow> = Vec::new();
    let mut shard_readiness_rows: Vec<metrics::ShardReadinessRow> = Vec::new();
    let origin = writer::replication_origin();
    for name in state.databases.names().await {
        // Never wait for an in-progress compaction: skip that database in this
        // scrape instead of blocking the whole metrics endpoint.
        let runtime = match state.databases.runtime_if_open(&name).await {
            Some(runtime) => Some(runtime),
            None => state.databases.get(&name).await.ok(),
        };
        if let Some(runtime) = runtime {
            if let Ok(head) = runtime.store.replication_head() {
                heads.push((name.clone(), head));
            }
            if let Ok(origins) = runtime.store.replication_applied_origins() {
                for (origin, seq) in origins {
                    let source_head = runtime.store.replication_source_head(&origin).unwrap_or(0);
                    let epoch = runtime
                        .store
                        .replication_applied_epoch(&origin)
                        .unwrap_or(0);
                    applied.push((name.clone(), origin, seq, source_head, epoch));
                }
            }
            if let Some(origin) = &origin {
                if let Ok(replica_acks) = runtime.store.replica_ack_details(origin) {
                    for (node, seq, at_ms) in replica_acks {
                        acks.push((name.clone(), origin.clone(), node, seq, at_ms));
                    }
                }
            }
            if let Ok(streams) = runtime.store.streams() {
                for def in streams {
                    let head = runtime.store.stream_head(&def.name).unwrap_or(0);
                    let Ok(groups) = runtime.store.stream_groups(Some(&def.name)) else {
                        continue;
                    };
                    for group in groups {
                        let leases = runtime
                            .store
                            .stream_leases(&def.name, &group.group)
                            .unwrap_or_default();
                        let inflight: u64 = leases
                            .iter()
                            .filter(|lease| {
                                lease.status == nonodb_core::streams::LeaseStatus::Leased
                            })
                            .map(|lease| lease.events())
                            .sum();
                        // Same unit as `inflight` and `nonodb_stream_dead_letters_total`:
                        // events, not leased ranges.
                        let dead: u64 = runtime
                            .store
                            .stream_dead_letters(Some(&def.name), Some(&group.group))
                            .map(|rows| rows.iter().map(|lease| lease.events()).sum())
                            .unwrap_or(0);
                        stream_rows.push(metrics::StreamMetricRow {
                            database: name.clone(),
                            stream: def.name.clone(),
                            group: group.group.clone(),
                            committed_seq: group.committed_seq,
                            head_seq: head,
                            lag: nonodb_core::streams::lag(head, group.committed_seq),
                            inflight,
                            dead,
                            redeliveries: group.redeliveries,
                            truncations: group.truncations,
                            paused: group.paused,
                        });
                    }
                }
            }
            let disk_used_ratio = metrics::data_disk_used_ratio();
            for collection_name in runtime.store.sharded_names().unwrap_or_default() {
                let Ok(collection) = crate::sharding::cached_sharded_for_metrics(
                    runtime.store.env().path(),
                    &collection_name,
                ) else {
                    continue;
                };
                let requests = collection.metrics_snapshot();
                let Some(request_rows) = requests["shards"].as_array() else {
                    continue;
                };
                let Ok(shards) = collection.observe() else {
                    continue;
                };
                let disk_catalog = crate::sharding::authoritative_catalog(
                    runtime.store.env().path(),
                    &collection_name,
                );
                let stale = disk_catalog.as_ref().is_some_and(|disk| {
                    collection.catalog_version() != disk.version
                        || collection.catalog().routing_epoch != disk.routing_epoch
                        || collection.shard_count() != disk.shards.len()
                });
                let routing_epoch = collection.catalog().routing_epoch;
                let authoritative_routing_epoch = disk_catalog
                    .as_ref()
                    .map(|disk| disk.routing_epoch)
                    .unwrap_or(routing_epoch);
                let mut max_rows = 0u64;
                let mut total_rows = 0u64;
                for (shard, counters) in shards.iter().zip(request_rows.iter()) {
                    // Map size is per environment: report the shard's live map,
                    // not the catalog value, so one shard that filled first is
                    // visible even when the others still have room.
                    let map_size = shard.map_size;
                    let map_used_ratio = shard.map_used_ratio;
                    max_rows = max_rows.max(shard.rows);
                    total_rows = total_rows.saturating_add(shard.rows);
                    shard_rows.push(metrics::ShardMetricRow {
                        database: name.clone(),
                        collection: collection_name.clone(),
                        shard: shard.shard as u64,
                        catalog_version: collection.catalog_version(),
                        routing_epoch,
                        map_size,
                        map_used_ratio,
                        map_headroom_warning: shard.map_headroom_warning,
                        disk_used_ratio,
                        stale,
                        rows: shard.rows,
                        buckets: shard.buckets,
                        data_bytes: shard.data_bytes,
                        id_bytes: shard.id_bytes,
                        open_bytes: shard.open_bytes,
                        sealed_bytes: shard.sealed_bytes,
                        indexes: shard.indexes.len() as u64,
                        requests: counters["requests_total"].as_u64().unwrap_or(0),
                        errors: counters["errors_total"].as_u64().unwrap_or(0),
                        slow: counters["slow_queries_total"].as_u64().unwrap_or(0),
                        duration_ns: counters["duration_ns_total"].as_u64().unwrap_or(0),
                    });
                }
                let avg_rows = if shards.is_empty() {
                    0.0
                } else {
                    total_rows as f64 / shards.len() as f64
                };
                let skew_ratio = if avg_rows == 0.0 {
                    0.0
                } else {
                    max_rows as f64 / avg_rows
                };
                shard_skew_rows.push(metrics::ShardSkewRow {
                    database: name.clone(),
                    collection: collection_name.clone(),
                    catalog_version: collection.catalog_version(),
                    routing_epoch: authoritative_routing_epoch,
                    max_rows,
                    avg_rows,
                    skew_ratio,
                });
            }
            if let Ok(collections) =
                crate::sharding::sharded_readiness(runtime.store.env().path(), false)
            {
                for collection in collections {
                    for shard in collection.shards {
                        shard_readiness_rows.push(metrics::ShardReadinessRow {
                            database: name.clone(),
                            collection: collection.collection.clone(),
                            shard: shard.shard as u64,
                            ready: shard.readable,
                            writable: shard.writable,
                        });
                    }
                }
            }
        }
    }
    let role = replicator::role();
    let mut body = metrics::prometheus();
    metrics::append_shard_metrics(&mut body, &shard_rows);
    metrics::append_shard_readiness_metrics(&mut body, &shard_readiness_rows);
    metrics::append_shard_skew_metrics(&mut body, &shard_skew_rows);
    metrics::append_stream_metrics(&mut body, &stream_rows);
    metrics::append_replication_metrics(
        &mut body,
        origin.is_some(),
        origin.as_deref(),
        &role,
        replicator::epoch(),
        &heads,
        &applied,
        &acks,
    );
    let default_store = match state
        .databases
        .runtime_if_open(databases::DEFAULT_DATABASE)
        .await
    {
        Some(runtime) => Some(runtime.store.clone()),
        None => state
            .databases
            .get(databases::DEFAULT_DATABASE)
            .await
            .ok()
            .map(|runtime| runtime.store.clone()),
    };
    if let Some(store) = default_store {
        for name in store.collections().unwrap_or_default() {
            if store.sharded_names().unwrap_or_default().contains(&name) {
                continue;
            }
            if let Ok(Some(stats)) = store.columnar_stats(&name) {
                let fields = [
                    ("nonodb_columnar_rows", stats.rows),
                    ("nonodb_columnar_buckets", stats.buckets),
                    ("nonodb_columnar_open_buckets", stats.open_buckets),
                    ("nonodb_columnar_sealed_buckets", stats.sealed_buckets),
                    ("nonodb_columnar_id_entries", stats.id_entries),
                    ("nonodb_columnar_deletes", stats.deletes),
                    ("nonodb_columnar_data_bytes", stats.data_bytes),
                    ("nonodb_columnar_open_bytes", stats.open_bytes),
                    ("nonodb_columnar_sealed_bytes", stats.sealed_bytes),
                    ("nonodb_columnar_id_bytes", stats.id_bytes),
                    ("nonodb_columnar_raw_bytes", stats.raw_bytes),
                    ("nonodb_columnar_raw_rows", stats.raw_rows),
                ];
                for (metric, value) in fields {
                    body.push_str(&format!("{metric}{{collection=\"{name}\"}} {value}\n"));
                }
            }
        }
    }
    (
        [(
            CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        body,
    )
        .into_response()
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn audit_control(
    state: &AppState,
    connection: &auth::ConnectionAuth,
    principal: &str,
    op: &str,
    ok: bool,
    error: Option<&str>,
    started: Instant,
    auth_audit: Option<audit::AuthAudit>,
) {
    if let Some(audit) = &state.audit {
        audit.record(
            principal,
            connection.source.as_str(),
            connection.peer.as_deref(),
            op,
            &[],
            ok,
            error,
            started.elapsed().as_secs_f64() * 1000.0,
            auth_audit,
        );
    }
}

fn audit_tls(
    audit: Option<&audit::AuditLog>,
    peer: std::net::SocketAddr,
    error: &str,
    auth_audit: Option<audit::AuthAudit>,
) {
    if let Some(audit) = audit {
        audit.record(
            "anonymous",
            "tcp-tls",
            Some(&peer.to_string()),
            "tls_handshake",
            &[],
            false,
            Some(error),
            0.0,
            auth_audit,
        );
    }
}

/// Authenticate one HTTP request and apply the per-IP failed-login guard.
pub(crate) fn authenticate_with_guard(
    state: &AppState,
    connection: &auth::ConnectionAuth,
    headers: &HeaderMap,
) -> Result<nonodb_auth::Principal, (ApiError, Option<audit::AuthAudit>)> {
    let now = Instant::now();
    if let Some(block) = state
        .auth
        .as_ref()
        .and_then(|auth| auth.block_info(connection, now))
    {
        metrics::inc(&metrics::AUTH_BLOCKED_REQUESTS);
        let retry_after = block.retry_after.as_secs().max(1);
        return Err((
            ApiError::rate_limited(retry_after),
            Some(audit::AuthAudit {
                failures: block.failures,
                blocked_for_secs: Some(retry_after),
            }),
        ));
    }

    match auth::authenticate(state.auth.as_deref(), connection, headers) {
        Ok(principal) => Ok(principal),
        Err(err) => {
            let failure = state
                .auth
                .as_ref()
                .and_then(|auth| auth.record_auth_failure(connection, now));
            let audit = failure.map(|failure| audit::AuthAudit {
                failures: failure.failures,
                blocked_for_secs: failure.blocked_for.map(|d| d.as_secs().max(1)),
            });
            if let Some(failure) = failure {
                if let Some(blocked_for) = failure.blocked_for {
                    metrics::inc(&metrics::AUTH_BLOCKED_REQUESTS);
                    return Err((ApiError::rate_limited(blocked_for.as_secs().max(1)), audit));
                }
            }
            Err((err, audit))
        }
    }
}

fn header_value(headers: &HeaderMap, name: &str) -> Result<Option<String>, ApiError> {
    match headers.get(name) {
        None => Ok(None),
        Some(value) => value
            .to_str()
            .map(|s| Some(s.to_string()))
            .map_err(|_| ApiError {
                code: "invalid_vault_key".into(),
                message: format!("header `{name}` is not valid UTF-8"),
                details: None,
            }),
    }
}

/// Parses the optional vault headers. All three must be present together.
fn split_vault_header(raw: &str) -> Result<(String, Option<String>), ApiError> {
    let parts: Vec<&str> = raw.split(',').collect();
    match parts.as_slice() {
        [one] => Ok((one.trim().to_string(), None)),
        [old, new] if !old.trim().is_empty() && !new.trim().is_empty() => {
            Ok((new.trim().to_string(), Some(old.trim().to_string())))
        }
        _ => Err(ApiError {
            code: "invalid_vault_key".into(),
            message: "vault headers accept one value or an `old,new` pair".into(),
            details: None,
        }),
    }
}

fn vault_auth(headers: &HeaderMap) -> Result<Option<VaultAuth>, ApiError> {
    let tenant = header_value(headers, "x-nonodb-tenant")?;
    let kid = header_value(headers, "x-nonodb-key-id")?;
    let key = header_value(headers, "x-nonodb-key")?;
    if tenant.is_none() && kid.is_none() && key.is_none() {
        return Ok(None);
    }
    let (Some(tenant), Some(kid), Some(key)) = (tenant, kid, key) else {
        return Err(vault::key_required().into());
    };
    let (kid, old_kid) = split_vault_header(&kid)?;
    let (key, old_key) = split_vault_header(&key)?;
    if old_kid.is_some() != old_key.is_some() {
        return Err(ApiError {
            code: "invalid_vault_key".into(),
            message: "`X-NonoDB-Key-Id` and `X-NonoDB-Key` must both contain an `old,new` pair"
                .into(),
            details: None,
        });
    }
    vault::validate_context(&tenant, &kid)?;
    let key = zeroize::Zeroizing::new(key);
    let key = VaultKey::from_base64(key.as_str())?;
    let old_key = match old_key {
        Some(raw) => {
            let old_kid = old_kid.as_deref().expect("paired with old key");
            vault::validate_context(&tenant, old_kid)?;
            let raw = zeroize::Zeroizing::new(raw);
            Some(VaultKey::from_base64(raw.as_str())?)
        }
        None => None,
    };
    Ok(Some(VaultAuth {
        key,
        kid,
        tenant,
        old_key,
        old_kid,
    }))
}

fn normalize_filter(filter: Value) -> Value {
    if filter.is_null() {
        json!({})
    } else {
        filter
    }
}

fn cursor_sort_direction(sort: &[(String, i32)]) -> Result<bool, ApiError> {
    match sort {
        [] => Ok(true),
        [(field, direction)]
            if (field == "_id" || field == "$natural") && (*direction == 1 || *direction == -1) =>
        {
            Ok(*direction > 0)
        }
        _ => Err(ApiError {
            code: "invalid_query".to_string(),
            message: "cursor find requires an empty sort or a single _id/$natural sort".to_string(),
            details: None,
        }),
    }
}

fn cursor_pipeline(pipeline: &[Value]) -> Result<(Value, Vec<Value>), ApiError> {
    let (filter, stages) = match pipeline.first().and_then(|stage| {
        stage
            .as_object()
            .filter(|obj| obj.len() == 1)
            .and_then(|obj| obj.get("$match"))
    }) {
        Some(arg) => (normalize_filter(arg.clone()), &pipeline[1..]),
        None => (json!({}), pipeline),
    };
    for stage in stages {
        let obj = stage.as_object().ok_or_else(|| ApiError {
            code: "invalid_query".to_string(),
            message: "cursor aggregation stage must be an object".to_string(),
            details: None,
        })?;
        if obj.len() != 1 {
            return Err(ApiError {
                code: "invalid_query".to_string(),
                message: "cursor aggregation stage must contain exactly one operator".to_string(),
                details: None,
            });
        }
        let name = obj.keys().next().expect("one entry");
        if !matches!(name.as_str(), "$project" | "$addFields" | "$set" | "$unset") {
            return Err(ApiError {
                code: "cursor_not_resumable".to_string(),
                message: format!(
                    "cursor aggregation does not support stage `{name}`; use cursor_find or a regular aggregate"
                ),
                details: None,
                });
        }
    }
    Ok((filter, stages.to_vec()))
}

fn cursor_api_error(message: String) -> ApiError {
    let code = if message.contains("not found") {
        "cursor_not_found"
    } else if message.contains("expired") {
        "cursor_expired"
    } else if message.contains("already") {
        "cursor_busy"
    } else {
        "cursor"
    };
    ApiError {
        code: code.to_string(),
        message,
        details: None,
    }
}

fn cursor_filter(base: &Value, last_id: Option<&Value>, ascending: bool) -> Value {
    let mut filters = vec![base.clone()];
    if let Some(last_id) = last_id {
        let op = if ascending { "$gt" } else { "$lt" };
        filters.push(json!({"_id": {op: last_id.clone()}}));
    }
    if filters.len() == 1 {
        filters.pop().expect("one filter")
    } else {
        json!({"$and": filters})
    }
}

fn cursor_materialized_stage(name: &str) -> bool {
    matches!(name, "$group" | "$sort" | "$limit" | "$skip" | "$count")
}

enum CursorGroupSource<'a> {
    Root(Box<nonodb_core::Collection<'a>>),
    Sharded(std::sync::Arc<nonodb_core::shard::ShardedCollection>),
}

impl CursorGroupSource<'_> {
    fn find(&self, query: &FindQuery) -> Result<Vec<Value>, ApiError> {
        match self {
            Self::Root(collection) => Ok(collection.find(query)?),
            Self::Sharded(collection) => collection.find(query).map_err(ApiError::from),
        }
    }
}

/// Materializes a cursor pipeline containing `$group` by streaming source
/// documents in `_id` batches. Group state is memory-bounded but not limited by
/// `NONODB_AGGREGATE_MAX_DOCS`; the grouped result is then paged.
fn materialize_cursor_group(
    store: &Store,
    auth: Option<&VaultAuth>,
    coll: &str,
    pipeline: &[Value],
    max_time_ms: Option<u64>,
) -> Result<Vec<Value>, ApiError> {
    let mut filter = json!({});
    let mut prefix = Vec::new();
    let mut group_spec = None;
    let mut post = Vec::new();
    let mut index = 0;
    if let Some(match_arg) = pipeline.first().and_then(|stage| {
        stage
            .as_object()
            .filter(|object| object.len() == 1)
            .and_then(|object| object.get("$match"))
    }) {
        filter = normalize_filter(match_arg.clone());
        index = 1;
    }
    while index < pipeline.len() {
        let stage = &pipeline[index];
        let object = stage.as_object().ok_or_else(|| ApiError {
            code: "invalid_query".to_string(),
            message: "cursor aggregation stage must be an object".to_string(),
            details: None,
        })?;
        if object.len() != 1 {
            return Err(ApiError {
                code: "invalid_query".to_string(),
                message: "cursor aggregation stage must contain exactly one operator".to_string(),
                details: None,
            });
        }
        let name = object.keys().next().expect("one entry");
        if name == "$group" {
            group_spec = Some(object.get(name).cloned().unwrap_or(Value::Null));
            post = pipeline[index + 1..].to_vec();
            break;
        }
        if name == "$sort" {
            prefix.push(stage.clone());
            index += 1;
            continue;
        }
        if !matches!(name.as_str(), "$project" | "$addFields" | "$set" | "$unset") {
            return Err(ApiError {
                code: "invalid_query".to_string(),
                message: format!(
                    "cursor aggregation cannot stream stage `{name}` before `$group`; move it after $group or use a regular aggregate"
                ),
                details: None,
            });
        }
        prefix.push(stage.clone());
        index += 1;
    }
    let group_spec = group_spec.ok_or_else(|| ApiError {
        code: "invalid_query".to_string(),
        message: "cursor aggregation stage must include $group".to_string(),
        details: None,
    })?;
    let source = if store.sharded_catalog(coll)?.is_some() {
        let collection = crate::sharding::cached_sharded_read(store.env().path(), coll)?;
        let catalog = collection.catalog();
        if auth.is_some() && !catalog.is_field_vault() {
            return Err(vault::key_unexpected().into());
        }
        if catalog.is_field_vault() {
            return Err(vault::unsupported("cursor aggregation on vault collections").into());
        }
        CursorGroupSource::Sharded(collection)
    } else {
        let collection = read_collection(store, coll, auth)?;
        reject_field_vault_read(&collection, auth, "cursor aggregation on vault collections")?;
        CursorGroupSource::Root(Box::new(collection))
    };
    let deadline = max_time_ms
        .filter(|ms| *ms > 0)
        .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
    let mut group = nonodb_core::aggregate::StreamingGroup::new(&group_spec)?;
    let mut last_id: Option<Value> = None;
    const SOURCE_BATCH: usize = 4_096;
    let pre_group_sort = prefix.iter().any(|stage| {
        stage
            .as_object()
            .is_some_and(|object| object.contains_key("$sort"))
    });
    let mut buffered = Vec::new();
    loop {
        check_cursor_deadline(deadline)?;
        let page_filter = cursor_filter(&filter, last_id.as_ref(), true);
        let docs = source.find(&FindQuery {
            filter: page_filter,
            projection: None,
            sort: vec![("_id".to_string(), 1)],
            skip: 0,
            limit: Some(SOURCE_BATCH),
            comment: None,
            max_time_ms,
            hint: None,
        })?;
        if docs.is_empty() {
            break;
        }
        let fetched = docs.len();
        last_id = docs.last().and_then(|doc| doc.get("_id").cloned());
        if pre_group_sort {
            buffered.extend(docs);
        } else {
            let docs = nonodb_core::aggregate::run(docs, &prefix, usize::MAX)?;
            for doc in docs {
                group.push(doc)?;
            }
        }
        if fetched < SOURCE_BATCH {
            break;
        }
    }
    if pre_group_sort {
        let docs = nonodb_core::aggregate::run(buffered, &prefix, usize::MAX)?;
        for doc in docs {
            group.push(doc)?;
        }
    }
    check_cursor_deadline(deadline)?;
    let grouped = group.finish()?;
    let out = nonodb_core::aggregate::run(grouped, &post, usize::MAX)?;
    check_cursor_deadline(deadline)?;
    Ok(out)
}

fn sharded_cursor_page(
    store: &Store,
    coll: &str,
    state: &mut cursor::State,
    fetch: usize,
) -> Result<(Vec<Value>, bool), ApiError> {
    let kind = state.kind.clone();
    if let cursor::Kind::Aggregate {
        filter,
        stages,
        comment,
        max_time_ms,
        ..
    } = &kind
    {
        let collection = crate::sharding::cached_sharded_read(store.env().path(), coll)?;
        let effective_filter = cursor_filter(filter, state.last_id.as_ref(), true);
        let deadline = max_time_ms
            .filter(|ms| *ms > 0)
            .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
        check_cursor_deadline(deadline)?;
        let docs = collection
            .find(&FindQuery {
                filter: effective_filter,
                projection: None,
                sort: vec![("_id".to_string(), 1)],
                skip: 0,
                limit: Some(fetch),
                comment: comment.clone(),
                max_time_ms: *max_time_ms,
                hint: None,
            })
            .map_err(ApiError::from)?;
        if docs.is_empty() {
            return Ok((Vec::new(), false));
        }
        state.last_id = docs.last().and_then(|doc| doc.get("_id").cloned());
        if let Some(remaining) = &mut state.remaining {
            *remaining = remaining.saturating_sub(docs.len());
        }
        let has_more = docs.len() == fetch && state.remaining.is_none_or(|remaining| remaining > 0);
        record_shard_positions(state, collection.as_ref(), &docs);
        let out = aggregate::run(docs, stages, aggregate::max_docs())?;
        check_cursor_deadline(deadline)?;
        return Ok((out, has_more));
    }
    let (filter, projection, ascending, sort, _skip, comment, max_time_ms, hint) = match kind {
        cursor::Kind::Find {
            filter,
            projection,
            ascending,
            sort,
            skip,
            comment,
            max_time_ms,
            hint,
            ..
        } => (
            filter,
            projection,
            ascending,
            sort,
            skip,
            comment,
            max_time_ms,
            hint,
        ),
        _ => {
            return Err(ApiError::new(
                "unsupported_operation",
                "aggregation cursors are not supported for sharded collections",
            ))
        }
    };
    let collection = crate::sharding::cached_sharded_read(store.env().path(), coll)?;
    let id_only =
        sort.is_empty() || (sort.len() == 1 && matches!(sort[0].0.as_str(), "_id" | "$natural"));
    // Shards have independent natural orders. For a cursor to be globally
    // resumable, force an explicit `_id` order; the filter uses the last id as
    // a keyset token.
    let effective_sort = if id_only {
        vec![("_id".to_string(), if ascending { 1 } else { -1 })]
    } else {
        sort.clone()
    };
    let effective_filter = if id_only {
        cursor_filter(&filter, state.last_id.as_ref(), ascending)
    } else {
        filter
    };
    if id_only && state.last_id.is_none() {
        if let Some(ids) = effective_filter
            .pointer("/_id/$in")
            .and_then(Value::as_array)
        {
            if !ids.is_empty() {
                let take = state.remaining.unwrap_or(fetch);
                let mut docs = collection
                    .find(&FindQuery {
                        filter: effective_filter.clone(),
                        projection: projection.clone(),
                        sort: Vec::new(),
                        skip: 0,
                        limit: Some(take),
                        comment: comment.clone(),
                        max_time_ms,
                        hint: hint.clone(),
                    })
                    .map_err(ApiError::from)?;
                docs.sort_by(|left, right| {
                    let left = left.get("_id").map(Value::to_string).unwrap_or_default();
                    let right = right.get("_id").map(Value::to_string).unwrap_or_default();
                    left.cmp(&right)
                });
                if !ascending {
                    docs.reverse();
                }
                state.last_id = docs.last().and_then(|doc| doc.get("_id").cloned());
                if let Some(remaining) = &mut state.remaining {
                    *remaining = remaining.saturating_sub(docs.len());
                }
                record_shard_positions(state, collection.as_ref(), &docs);
                return Ok((docs, false));
            }
        }
    }
    let deadline = max_time_ms
        .filter(|ms| *ms > 0)
        .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
    check_cursor_deadline(deadline)?;
    let docs = collection
        .find(&FindQuery {
            filter: effective_filter,
            projection: projection.clone(),
            sort: effective_sort,
            skip: state.skip,
            limit: Some(fetch),
            comment,
            max_time_ms,
            hint,
        })
        .map_err(ApiError::from)?;
    if docs.is_empty() {
        state.skip = 0;
        return Ok((Vec::new(), false));
    }
    if id_only {
        state.skip = 0;
        state.last_id = docs.last().and_then(|doc| doc.get("_id").cloned());
    } else {
        state.skip = state.skip.saturating_add(docs.len());
    }
    if let Some(remaining) = &mut state.remaining {
        *remaining = remaining.saturating_sub(docs.len());
    }
    let has_more = docs.len() == fetch && state.remaining.is_none_or(|remaining| remaining > 0);
    record_shard_positions(state, collection.as_ref(), &docs);
    Ok((docs, has_more))
}

fn record_shard_positions(
    state: &mut cursor::State,
    collection: &nonodb_core::shard::ShardedCollection,
    docs: &[Value],
) {
    for doc in docs {
        if let Some(id) = doc.get("_id") {
            let key = nonodb_core::id::key_from_value(id).unwrap_or_else(|| id.to_string());
            state
                .shard_positions
                .insert(collection.shard_for(&key).to_string(), id.clone());
        }
    }
}

fn cursor_page(
    store: &Store,
    auth: Option<&VaultAuth>,
    state: &mut cursor::State,
    batch_override: Option<usize>,
) -> Result<(Vec<Value>, bool), ApiError> {
    if let Some(batch_size) = batch_override {
        state.batch_size = cursor::normalize_batch(Some(batch_size));
    }
    let fetch = state.remaining.map_or(state.batch_size, |remaining| {
        remaining.min(state.batch_size)
    });
    if fetch == 0 {
        return Ok((Vec::new(), false));
    }
    if let cursor::Kind::MaterializedAggregate { coll, docs, offset } = &mut state.kind {
        // A sharded logical collection has no root LMDB collection to open:
        // the aggregate result was already materialized and needs no vault
        // visibility filtering.
        let sharded = store
            .sharded_catalog(coll)
            .map_err(ApiError::from)?
            .is_some();
        let mut out = Vec::with_capacity(fetch);
        if sharded {
            let start = *offset;
            let take = fetch.min(docs.len() - start);
            if take > 0 {
                out.extend(docs[start..start + take].to_vec());
                *offset = start + take;
            }
        } else {
            let c = read_collection(store, coll, auth)?;
            while out.len() < fetch && *offset < docs.len() {
                let start = *offset;
                let take = fetch.min(docs.len() - start);
                let page = c.retain_visible(docs[start..start + take].to_vec())?;
                *offset = start + take;
                out.extend(page);
            }
        }
        let visible = out.len();
        let has_more =
            *offset < docs.len() && state.remaining.is_none_or(|remaining| remaining > visible);
        if let Some(remaining) = &mut state.remaining {
            *remaining = remaining.saturating_sub(visible);
        }
        return Ok((out, has_more));
    }

    let kind = state.kind.clone();
    let coll = kind.coll().to_string();
    if store
        .sharded_catalog(&coll)
        .map_err(ApiError::from)?
        .is_some()
    {
        return sharded_cursor_page(store, &coll, state, fetch);
    }
    let c = read_collection(store, &coll, auth)?;
    let ascending = state.ascending();
    let filter = match &kind {
        cursor::Kind::Find { filter, sort, .. } => {
            let id_only = sort.is_empty()
                || (sort.len() == 1 && matches!(sort[0].0.as_str(), "_id" | "$natural"));
            if id_only {
                cursor_filter(filter, state.last_id.as_ref(), ascending)
            } else {
                filter.clone()
            }
        }
        cursor::Kind::Aggregate { filter, .. } => {
            cursor_filter(filter, state.last_id.as_ref(), ascending)
        }
        cursor::Kind::MaterializedAggregate { .. } => {
            unreachable!("materialized cursors are paged before reading the collection")
        }
    };
    let (comment, max_time_ms, hint, sort) = match &kind {
        cursor::Kind::Find {
            comment,
            max_time_ms,
            hint,
            sort,
            ..
        } => (comment.clone(), *max_time_ms, hint.clone(), sort.clone()),
        cursor::Kind::Aggregate {
            comment,
            max_time_ms,
            ..
        } => (comment.clone(), *max_time_ms, None, Vec::new()),
        cursor::Kind::MaterializedAggregate { .. } => {
            unreachable!("materialized cursors are paged before reading the collection")
        }
    };
    let id_only =
        sort.is_empty() || (sort.len() == 1 && matches!(sort[0].0.as_str(), "_id" | "$natural"));
    let sort = if id_only {
        if ascending {
            // The collection's natural order is ascending `_id`; leaving the
            // sort empty lets indexed filters stop after `skip + limit` instead
            // of materializing the whole candidate set for TopK.
            Vec::new()
        } else {
            vec![("_id".to_string(), -1)]
        }
    } else {
        sort
    };
    let deadline = max_time_ms
        .filter(|ms| *ms > 0)
        .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
    check_cursor_deadline(deadline)?;
    let query = FindQuery {
        filter,
        projection: None,
        sort,
        skip: state.skip,
        limit: Some(fetch),
        comment,
        max_time_ms,
        hint,
    };
    let docs = c.find(&query)?;
    if docs.is_empty() {
        state.skip = 0;
        return Ok((Vec::new(), false));
    }
    if id_only {
        state.skip = 0;
        state.last_id = docs.last().and_then(|doc| doc.get("_id").cloned());
    } else {
        state.skip = state.skip.saturating_add(docs.len());
    }
    if let Some(remaining) = &mut state.remaining {
        *remaining = remaining.saturating_sub(docs.len());
    }
    let has_more = docs.len() == fetch && state.remaining.is_none_or(|remaining| remaining > 0);

    let out = match kind {
        cursor::Kind::Find { projection, .. } => docs
            .iter()
            .map(|doc| project_document(doc, projection.as_ref()))
            .collect(),
        cursor::Kind::Aggregate { stages, .. } => {
            let out = aggregate::run(docs, &stages, aggregate::max_docs())?;
            check_cursor_deadline(deadline)?;
            out
        }
        cursor::Kind::MaterializedAggregate { .. } => {
            unreachable!("materialized cursors are paged before running aggregation")
        }
    };
    Ok((out, has_more))
}

fn check_cursor_deadline(deadline: Option<Instant>) -> Result<(), ApiError> {
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        Err(nonodb_core::Error::Timeout("operation exceeded maxTimeMS".into()).into())
    } else {
        Ok(())
    }
}

fn cursor_token_from(
    token: &Option<String>,
    cursor_id: u64,
) -> Result<(u64, Option<cursor::ResumeToken>), ApiError> {
    if cursor_id != 0 {
        if let Some(raw) = token {
            let parsed: cursor::ResumeToken = serde_json::from_str(raw)
                .map_err(|_| ApiError::new("invalid_cursor", "invalid resume_token"))?;
            if parsed.cursor_id != cursor_id {
                return Err(ApiError::new(
                    "invalid_cursor",
                    "resume_token does not match cursor_id",
                ));
            }
            return Ok((cursor_id, Some(parsed)));
        }
        return Ok((cursor_id, None));
    }
    let raw = token
        .as_deref()
        .ok_or_else(|| ApiError::new("invalid_cursor", "cursor_id or resume_token is required"))?;
    let parsed: cursor::ResumeToken = serde_json::from_str(raw)
        .map_err(|_| ApiError::new("invalid_cursor", "invalid resume_token"))?;
    if parsed.cursor_id == 0 {
        return Err(ApiError::new("invalid_cursor", "invalid resume_token"));
    }
    Ok((parsed.cursor_id, Some(parsed)))
}

/// Rejects a resume token minted for a different sharded catalog revision.
///
/// Adding, resharding or dropping a shard publishes a new catalog version.
/// The token's per-shard position then describes a topology that no longer
/// exists, so continuing could silently skip or repeat rows. The typed answer
/// is `cursor_not_found`: the client opens a fresh cursor instead of paging a
/// stale position.
pub(crate) fn check_cursor_catalog(
    store: &nonodb_core::Store,
    coll: &str,
    expected_revision: u64,
) -> Result<(), ApiError> {
    let Some(catalog) = store.sharded_catalog(coll)? else {
        return Ok(());
    };
    if catalog.version != expected_revision {
        return Err(ApiError::new(
            "cursor_not_found",
            format!(
                "resume token was minted for sharded catalog version {expected_revision} but the catalog is now {}; open a new cursor",
                catalog.version
            ),
        ));
    }
    Ok(())
}

async fn open_cursor(
    state: &AppState,
    auth: Option<VaultAuth>,
    mut cursor_state: cursor::State,
    batch_override: Option<usize>,
) -> (StatusCode, Json<ApiResponse>) {
    let registry = state.cursors.clone();
    if let Ok(Some(catalog)) = state.store.sharded_catalog(cursor_state.kind.coll()) {
        cursor_state.catalog_revision = catalog.version;
    }
    let cursor_id = match registry.open(cursor_state.clone()) {
        Ok(cursor_id) => cursor_id,
        Err(message) => return respond(Err(cursor_api_error(message))),
    };
    let store = state.store.clone();
    let joined = tokio::task::spawn_blocking(move || {
        let result = cursor_page(&store, auth.as_ref(), &mut cursor_state, batch_override);
        let has_more = result.as_ref().map(|(_, more)| *more).unwrap_or(false);
        let token = cursor_state.resume_token(cursor_id);
        registry.finish(cursor_id, cursor_state, has_more);
        result.map(|(docs, has_more)| {
            json!({
                "cursor_id": cursor_id,
                "resume_token": token,
                "docs": docs,
                "has_more": has_more,
            })
        })
    });
    read_result(joined).await
}

/// One frame for the streaming `/v1/watch` endpoint.
fn watch_frame(sse: bool, event: &Value) -> Bytes {
    let mut out = Vec::with_capacity(256);
    append_watch_frame(&mut out, sse, event);
    Bytes::from(out)
}

/// Appends one frame to an existing buffer so a poll page is sent as a single
/// channel message instead of one message per event.
fn append_watch_frame(out: &mut Vec<u8>, sse: bool, event: &Value) {
    if sse {
        let id = event
            .get("_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .replace(['\r', '\n'], "");
        out.extend_from_slice(b"event: message\nid: ");
        out.extend_from_slice(id.as_bytes());
        out.extend_from_slice(b"\ndata: ");
    }
    if serde_json::to_writer(&mut *out, event).is_err() {
        out.extend_from_slice(b"{}");
    }
    out.extend_from_slice(if sse { b"\n\n" } else { b"\n" });
}

fn watch_control(sse: bool, name: &str, value: &Value) -> Bytes {
    if sse {
        let data = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string());
        return Bytes::from(format!("event: {name}\ndata: {data}\n\n"));
    }
    let value = if name == "ready" {
        json!({"stream": value})
    } else {
        value.clone()
    };
    let data = serde_json::to_string(&value).unwrap_or_else(|_| "{}".to_string());
    Bytes::from(format!("{data}\n"))
}

struct ThresholdWindow {
    started: Instant,
    count: usize,
    emitted: bool,
}

struct ThresholdState {
    spec: Option<protocol::WatchThreshold>,
    groups: HashMap<String, ThresholdWindow>,
}

impl ThresholdState {
    fn new(spec: Option<protocol::WatchThreshold>) -> Self {
        Self {
            spec: spec.filter(|spec| spec.count > 0),
            groups: HashMap::new(),
        }
    }

    fn apply(&mut self, event: &Value) -> Option<Value> {
        let Some(spec) = &self.spec else {
            return Some(event.clone());
        };
        let now = Instant::now();
        let window = Duration::from_millis(spec.window_ms.unwrap_or(60_000).max(1));
        let mut key_parts = Vec::new();
        for field in &spec.group_by {
            key_parts.push(
                nonodb_core::query::path::get(event, field)
                    .cloned()
                    .unwrap_or(Value::Null),
            );
        }
        let key = serde_json::to_string(&key_parts).unwrap_or_else(|_| "[]".to_string());
        let window_state = self
            .groups
            .entry(key.clone())
            .or_insert_with(|| ThresholdWindow {
                started: now,
                count: 0,
                emitted: false,
            });
        if now.duration_since(window_state.started) >= window {
            *window_state = ThresholdWindow {
                started: now,
                count: 0,
                emitted: false,
            };
        }
        window_state.count += 1;
        if window_state.emitted || window_state.count < spec.count {
            metrics::inc(&metrics::WATCH_THRESHOLD_SUPPRESSED);
            return None;
        }
        window_state.emitted = true;
        metrics::inc(&metrics::WATCH_THRESHOLD_EMITTED);
        let mut out = event.clone();
        if let Some(object) = out.as_object_mut() {
            object.insert(
                "threshold".into(),
                json!({
                    "count": window_state.count,
                    "window_ms": spec.window_ms.unwrap_or(60_000),
                    "group_by": spec.group_by,
                    "group": key_parts,
                }),
            );
        }
        Some(out)
    }
}

#[allow(clippy::too_many_arguments)]
async fn live_stream_loop(
    mut live_rx: tokio::sync::mpsc::Receiver<Value>,
    live_id: u64,
    heartbeat: Duration,
    deadline: Option<Instant>,
    sse: bool,
    tx: tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
) -> Result<(), ApiError> {
    let ready = json!({"mode": "live", "subscription": live_id});
    if tx
        .send(Ok(watch_control(sse, "ready", &ready)))
        .await
        .is_err()
    {
        return Ok(());
    }
    let mut last_sent = Instant::now();
    loop {
        if tx.is_closed() {
            return Ok(());
        }
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Ok(());
        }
        let wait = heartbeat.saturating_sub(last_sent.elapsed());
        tokio::select! {
            item = live_rx.recv() => {
                let Some(event) = item else {
                    return Ok(());
                };
                if tx.send(Ok(watch_frame(sse, &event))).await.is_err() {
                    return Ok(());
                }
                metrics::inc(&metrics::WATCH_EVENTS);
                last_sent = Instant::now();
            }
            _ = tokio::time::sleep(wait) => {
                let value = json!({"heartbeat": true, "ts_ms": now_ms()});
                if tx.send(Ok(watch_control(sse, "heartbeat", &value))).await.is_err() {
                    return Ok(());
                }
                live::registry().touch(live_id);
                metrics::inc(&metrics::WATCH_HEARTBEATS);
                last_sent = Instant::now();
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn watch_stream_loop(
    store: Arc<Store>,
    coll: String,
    auth: Option<VaultAuth>,
    mut after: String,
    limit: usize,
    types: Vec<String>,
    filter: Value,
    projection: Option<Value>,
    heartbeat: Duration,
    overlap: Duration,
    deadline: Option<Instant>,
    threshold: Option<protocol::WatchThreshold>,
    sse: bool,
    truncated: bool,
    oldest: Option<String>,
    // `Some((name, event_type, count, source_coll))` when this polling
    // stream serves a live watch rewritten from a sharded collection:
    // keep the live ready frame and subscription event shape over the
    // `_events` outbox, evaluating a `count` condition over the source
    // collection per delivered event.
    live_subscription: Option<(
        String,
        Option<String>,
        Option<nonodb_core::subscriptions::CountCondition>,
        String,
    )>,
    tx: tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
) -> Result<(), ApiError> {
    let mut ready = serde_json::Map::new();
    if let Some((name, _, _, _)) = &live_subscription {
        ready.insert("mode".into(), Value::String("live".into()));
        ready.insert("subscription".into(), Value::String(name.clone()));
    }
    ready.insert("truncated".into(), Value::Bool(truncated));
    ready.insert(
        "oldest".into(),
        serde_json::to_value(oldest).unwrap_or(Value::Null),
    );
    if tx
        .send(Ok(watch_control(sse, "ready", &Value::Object(ready))))
        .await
        .is_err()
    {
        return Ok(());
    }

    // Live `count` condition over a sharded source collection: seed the
    // set of matching document ids once, then maintain it per delivered
    // event (keyed by document id, so seeding races with the pinned
    // start cursor stay idempotent).
    let mut count_matched_ids: std::collections::HashSet<String> = std::collections::HashSet::new();
    if let Some((_, _, Some(condition), source_coll)) = &live_subscription {
        let store_now = store.clone();
        let source_now = source_coll.clone();
        let filter_now = condition.filter.clone();
        let seeded = tokio::task::spawn_blocking(move || {
            sharding::try_execute(
                &store_now,
                &Request::Find {
                    coll: source_now,
                    filter: filter_now,
                    projection: Some(json!({"_id": 1})),
                    sort: vec![],
                    skip: 0,
                    limit: None,
                    comment: None,
                    max_time_ms: None,
                    hint: None,
                },
                None,
            )
        })
        .await;
        if let Ok(Ok(Some(Value::Array(docs)))) = seeded {
            for doc in docs {
                if let Some(id) = doc.get("_id").and_then(nonodb_core::id::key_from_value) {
                    count_matched_ids.insert(id);
                }
            }
        }
    }
    let overlap_ms = overlap.as_millis() as u64;
    let seen_ttl = overlap * 2 + Duration::from_secs(5);
    let mut seen: HashMap<String, Instant> = HashMap::new();
    let mut last_late_scan = Instant::now() - Duration::from_secs(1);
    let mut last_write = Instant::now();
    let mut thresholds = ThresholdState::new(threshold);
    loop {
        if tx.is_closed() {
            return Ok(());
        }
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Ok(());
        }
        let store_now = store.clone();
        let coll_now = coll.clone();
        let auth_now = auth.clone();
        let after_now = after.clone();
        let types_now = types.clone();
        let filter_now = filter.clone();
        let projection_now = projection.clone();
        let joined = tokio::task::spawn_blocking(move || {
            watch_once(
                &store_now,
                &coll_now,
                auth_now.as_ref(),
                &after_now,
                limit,
                &types_now,
                Some(&filter_now),
                projection_now.as_ref(),
            )
        });
        let (main_events, next, has_more) = match joined.await {
            Ok(Ok(value)) => value,
            Ok(Err(err)) => {
                let _ = tx
                    .send(Ok(watch_control(sse, "error", &json!({"error": err}))))
                    .await;
                return Err(err);
            }
            Err(e) => {
                let err = ApiError::internal(format!("join error: {e}"));
                let _ = tx
                    .send(Ok(watch_control(sse, "error", &json!({"error": err}))))
                    .await;
                return Err(err);
            }
        };
        let main_len = main_events.len();
        let mut events = main_events;

        // Concurrent producers can commit lower event ids after a higher id was
        // already delivered. Rescan a short recent window and suppress repeats.
        if overlap_ms > 0
            && !after.is_empty()
            && last_late_scan.elapsed() >= Duration::from_millis(200)
        {
            let after_ts = event_timestamp_ms(&after).unwrap_or(now_ms() as u64);
            let floor = event_id_from_ms(after_ts.saturating_sub(overlap_ms));
            let store_now = store.clone();
            let coll_now = coll.clone();
            let auth_now = auth.clone();
            let after_now = after.clone();
            let types_now = types.clone();
            let filter_now = filter.clone();
            let projection_now = projection.clone();
            let joined = tokio::task::spawn_blocking(move || {
                watch_late_scan(
                    &store_now,
                    &coll_now,
                    auth_now.as_ref(),
                    &floor,
                    &after_now,
                    10_000,
                    &types_now,
                    Some(&filter_now),
                    projection_now.as_ref(),
                )
            });
            match joined.await {
                Ok(Ok(late)) => events.extend(late),
                Ok(Err(err)) => {
                    let _ = tx
                        .send(Ok(watch_control(sse, "error", &json!({"error": err}))))
                        .await;
                    return Err(err);
                }
                Err(e) => {
                    let err = ApiError::internal(format!("join error: {e}"));
                    let _ = tx
                        .send(Ok(watch_control(sse, "error", &json!({"error": err}))))
                        .await;
                    return Err(err);
                }
            }
            last_late_scan = Instant::now();
        }

        let now = Instant::now();
        seen.retain(|_, expires| *expires > now);
        events.sort_by(|left, right| {
            left.get("_id")
                .and_then(Value::as_str)
                .cmp(&right.get("_id").and_then(Value::as_str))
        });
        events.retain(|event| {
            let Some(event_id) = event.get("_id").and_then(Value::as_str) else {
                return false;
            };
            if seen.contains_key(event_id) {
                return false;
            }
            seen.insert(event_id.to_string(), now + seen_ttl);
            true
        });
        if !events.is_empty() {
            let mut sent = 0usize;
            let mut batch: Vec<u8> = Vec::with_capacity(events.len() * 160);
            for event in &events {
                // Sharded live watch: present the outbox event in the
                // single-store live subscription shape (`subscription.<name>`
                // type, `payload.subscription`, `payload.count`).
                let mut shaped;
                let mut skip_event = false;
                let event =
                    if let Some((name, event_type, count_cond, source_coll)) = &live_subscription {
                        let mut event = event.clone();
                        if let Some(object) = event.as_object_mut() {
                            object.insert(
                                "type".into(),
                                Value::String(
                                    event_type
                                        .clone()
                                        .unwrap_or_else(|| format!("subscription.{name}")),
                                ),
                            );
                            if let Some(payload) =
                                object.get_mut("payload").and_then(Value::as_object_mut)
                            {
                                payload.insert("subscription".into(), Value::String(name.clone()));
                                payload.entry("count".to_string()).or_insert(Value::Null);
                            }
                        }
                        shaped = event;
                        // Maintain a live `count` condition incrementally:
                        // membership of the changed document id in the seeded
                        // matching set, updated from this event's after/before.
                        if let Some(condition) = count_cond {
                            let _ = source_coll;
                            let payload = shaped.get("payload");
                            let doc_id = shaped
                                .get("doc_id")
                                .and_then(nonodb_core::id::key_from_value)
                                .or_else(|| {
                                    payload
                                        .and_then(|p| p.get("after"))
                                        .and_then(|d| d.get("_id"))
                                        .and_then(nonodb_core::id::key_from_value)
                                })
                                .or_else(|| {
                                    payload
                                        .and_then(|p| p.get("before"))
                                        .and_then(|d| d.get("_id"))
                                        .and_then(nonodb_core::id::key_from_value)
                                })
                                .unwrap_or_default();
                            let op = payload
                                .and_then(|p| p.get("op"))
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            let after_doc = payload.and_then(|p| p.get("after"));
                            let now_matches = op != "delete"
                                && after_doc.is_some_and(|doc| {
                                    nonodb_core::query::matches(doc, &condition.filter)
                                });
                            if now_matches {
                                count_matched_ids.insert(doc_id);
                            } else {
                                count_matched_ids.remove(&doc_id);
                            }
                            let count_value = count_matched_ids.len() as u64;
                            if !condition.matches(count_value) {
                                skip_event = true;
                            } else if let Some(payload) = shaped
                                .as_object_mut()
                                .and_then(|object| object.get_mut("payload"))
                                .and_then(Value::as_object_mut)
                            {
                                payload.insert("count".into(), json!(count_value));
                            }
                        }
                        &shaped
                    } else {
                        event
                    };
                if skip_event {
                    continue;
                }
                let Some(event) = thresholds.apply(event) else {
                    continue;
                };
                append_watch_frame(&mut batch, sse, &event);
                sent += 1;
            }
            if sent > 0 {
                if tx.send(Ok(Bytes::from(batch))).await.is_err() {
                    return Ok(());
                }
                metrics::add(&metrics::WATCH_EVENTS, sent as u64);
                last_write = Instant::now();
            }
        }
        if main_len > 0 {
            after = next;
            if has_more {
                continue;
            }
        }

        if last_write.elapsed() >= heartbeat {
            let value = json!({"heartbeat": true, "ts_ms": now_ms()});
            if tx
                .send(Ok(watch_control(sse, "heartbeat", &value)))
                .await
                .is_err()
            {
                return Ok(());
            }
            metrics::inc(&metrics::WATCH_HEARTBEATS);
            last_write = Instant::now();
        }
        // Wake as soon as the writer commits, with the poll interval as an
        // upper bound so a missed notification cannot stall the stream.
        tokio::select! {
            _ = live::stream_notify().notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    }
}

fn now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0)
}

/// Streaming sibling of the long-poll `watch` operation.
///
/// `Accept: text/event-stream` selects SSE; otherwise the response is NDJSON.
/// The stream stays open until the client disconnects or `timeout_ms` expires.
async fn watch_stream(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Json(req): Json<Request>,
) -> Response {
    metrics::inc(&metrics::REQUESTS);
    let started = Instant::now();
    let database = database_from_uri(&uri);
    let collections = req.collections();
    let response = watch_stream_inner(
        Extension(state),
        Extension(connection),
        OriginalUri(uri),
        headers,
        Json(req),
    )
    .await;
    if response.status() != StatusCode::UNAUTHORIZED && response.status() != StatusCode::FORBIDDEN {
        metrics::record_collection_request(
            &database,
            &collections,
            true,
            response.status().is_success(),
            started.elapsed(),
        );
    }
    response
}

async fn watch_stream_inner(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Json(req): Json<Request>,
) -> Response {
    let started = Instant::now();
    let principal = match authenticate_with_guard(&state, &connection, &headers) {
        Ok(principal) => principal,
        Err((err, auth_audit)) => {
            audit_denied(
                &state,
                &connection,
                "anonymous",
                &req,
                &err,
                started,
                auth_audit,
            );
            return respond(Err(err)).into_response();
        }
    };
    let database = database_from_uri(&uri);
    if let Err(err) = sharding::authorize_before_shards(&principal, &req, &database) {
        audit_denied(
            &state,
            &connection,
            principal.name(),
            &req,
            &err,
            started,
            None,
        );
        return respond(Err(err)).into_response();
    }
    let state = match state.for_database(&database).await {
        Ok(state) => state,
        Err(err) => return respond(Err(err)).into_response(),
    };
    if let Err(err) = sharding::preflight_request(&state.store, &req) {
        return respond(Err(err)).into_response();
    }
    // A live watch on a sharded collection is rewritten onto `_events`
    // below; remember it so the polling stream keeps the live ready frame
    // and subscription event shape (see `watch_stream_loop`).
    let sharded_live_subscription: Option<(
        String,
        Option<String>,
        Option<nonodb_core::subscriptions::CountCondition>,
        String,
    )> = if let Request::Watch {
        coll,
        mode: Some(m),
        name,
        event_type,
        count,
        ..
    } = &req
    {
        if m == "live" && state.store.sharded_catalog(coll).ok().flatten().is_some() {
            Some((
                name.clone().unwrap_or_else(|| "live".into()),
                event_type.clone(),
                count.clone(),
                coll.clone(),
            ))
        } else {
            None
        }
    } else {
        None
    };
    let req = match sharding::rewrite_sharded_watch(&state.store, &req) {
        Ok(Some(req)) => req,
        Ok(None) => req,
        Err(err) => return respond(Err(err)).into_response(),
    };
    match sharding::try_execute(&state.store, &req, None) {
        Ok(Some(value)) => return respond(Ok(value)).into_response(),
        Ok(None) => {}
        Err(err) => return respond(Err(err)).into_response(),
    }
    let audit_needed = state.audit.as_ref().is_some_and(|audit| audit.log_reads());
    let audit_op = req.op_name();
    let audit_collections: Vec<String> = req.collections();
    let vault_auth = match vault_auth(&headers) {
        Ok(auth) => auth,
        Err(err) => {
            audit_error(
                &state,
                &connection,
                principal.name(),
                audit_op,
                &audit_collections,
                &err,
                started,
                audit_needed,
            );
            return respond(Err(err)).into_response();
        }
    };
    let Request::Watch {
        coll,
        after,
        limit,
        timeout_ms,
        types,
        filter,
        projection,
        heartbeat_ms,
        overlap_ms,
        threshold,
        mode,
        ops,
        count,
        once,
        event_type,
        name,
        group,
        member,
        lease_ms,
    } = req
    else {
        let err = ApiError {
            code: "invalid_request".to_string(),
            message: "/v1/watch accepts only the `watch` operation".to_string(),
            details: None,
        };
        audit_error(
            &state,
            &connection,
            principal.name(),
            audit_op,
            &audit_collections,
            &err,
            started,
            audit_needed,
        );
        return respond(Err(err)).into_response();
    };

    if mode.as_deref() == Some("live") {
        if after.is_some() || types.is_some() || threshold.is_some() {
            let err = ApiError {
                code: "invalid_request".into(),
                message: "live mode does not support after/types/threshold".into(),
                details: None,
            };
            audit_error(
                &state,
                &connection,
                principal.name(),
                audit_op,
                &audit_collections,
                &err,
                started,
                audit_needed,
            );
            return respond(Err(err)).into_response();
        }
        match state.store.collection_profile(&coll) {
            Ok(Some(_)) => {}
            Ok(None) => {
                let err = ApiError {
                    code: "invalid_request".into(),
                    message: format!("collection `{coll}` does not exist"),
                    details: None,
                };
                return respond(Err(err)).into_response();
            }
            Err(err) => return respond(Err(ApiError::from(err))).into_response(),
        };
        let mut subscription = nonodb_core::subscriptions::Subscription {
            name: name.unwrap_or_else(|| "live".into()),
            ops: ops.unwrap_or_default(),
            filter: filter.unwrap_or_else(|| json!({})),
            count,
            aggregate: None,
            once: once.unwrap_or(false),
            cooldown_seconds: 0,
            event_type,
            last_matched: false,
            lease_seconds: 0,
            expires_at: 0,
            created_at: 0,
        };
        if subscription.filter.is_null() {
            subscription.filter = json!({});
        }
        if let Some(count) = &mut subscription.count {
            if count.filter.is_null() {
                count.filter = json!({});
            }
        }
        if let Err(err) = subscription.validate() {
            let err = ApiError::from(err);
            audit_error(
                &state,
                &connection,
                principal.name(),
                audit_op,
                &audit_collections,
                &err,
                started,
                audit_needed,
            );
            return respond(Err(err)).into_response();
        }
        let heartbeat = Duration::from_millis(heartbeat_ms.unwrap_or(10_000).clamp(100, 10_000));
        let deadline = timeout_ms
            .filter(|timeout| *timeout > 0)
            .and_then(|timeout| Instant::now().checked_add(Duration::from_millis(timeout)));
        let sse = headers
            .get(ACCEPT)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.contains("text/event-stream"));
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(64);
        let (live_tx, live_rx) = tokio::sync::mpsc::channel::<Value>(64);
        let (live_id, guard) =
            live::registry().register(state.store.id(), coll.clone(), subscription, live_tx);
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        metrics::inc(&metrics::READ_OPS);
        metrics::inc(&metrics::WATCH_STREAMS);
        metrics::inc(&metrics::WATCH_ACTIVE);
        tokio::spawn(async move {
            let result = live_stream_loop(live_rx, live_id, heartbeat, deadline, sse, tx).await;
            drop(guard);
            metrics::sub(&metrics::WATCH_ACTIVE, 1);
            if audit_needed {
                if let Some(audit) = &state.audit {
                    audit.record(
                        principal.name(),
                        connection.source.as_str(),
                        connection.peer.as_deref(),
                        "watch_stream",
                        &[&coll],
                        result.is_ok(),
                        result.as_ref().err().map(|err| err.code.as_str()),
                        started.elapsed().as_secs_f64() * 1000.0,
                        None,
                    );
                }
            }
        });
        let content_type = if sse {
            "text/event-stream"
        } else {
            "application/x-ndjson"
        };
        let mut response = Body::from_stream(stream).into_response();
        response.headers_mut().insert(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static(content_type),
        );
        response
            .headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
        response.headers_mut().insert(
            axum::http::header::HeaderName::from_static("x-accel-buffering"),
            HeaderValue::from_static("no"),
        );
        return response;
    }

    let limit = limit.unwrap_or(100).clamp(1, 1_000);
    let heartbeat = Duration::from_millis(heartbeat_ms.unwrap_or(15_000).clamp(100, 60_000));
    let overlap = Duration::from_millis(overlap_ms.unwrap_or(2_000).min(60_000));
    let deadline = timeout_ms
        .filter(|timeout| *timeout > 0)
        .and_then(|timeout| Instant::now().checked_add(Duration::from_millis(timeout)));
    let types = types.unwrap_or_default();
    let after = after.unwrap_or_default();
    let filter = filter.unwrap_or_else(|| json!({}));

    let status_store = state.store.clone();
    let status_coll = coll.clone();
    let status_auth = vault_auth.clone();
    let status_after = after.clone();
    let status = tokio::task::spawn_blocking(move || {
        watch_status(
            &status_store,
            &status_coll,
            status_auth.as_ref(),
            &status_after,
        )
    })
    .await;
    let (truncated, oldest) = match status {
        Ok(Ok(value)) => value,
        Ok(Err(err)) => {
            audit_error(
                &state,
                &connection,
                principal.name(),
                audit_op,
                &audit_collections,
                &err,
                started,
                audit_needed,
            );
            return respond(Err(err)).into_response();
        }
        Err(e) => {
            let err = ApiError::internal(format!("join error: {e}"));
            return respond(Err(err)).into_response();
        }
    };
    if truncated {
        metrics::inc(&metrics::WATCH_TRUNCATED);
    }

    let sse = headers
        .get(ACCEPT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("text/event-stream"));
    if mode.as_deref() == Some("group") || group.is_some() {
        let group = match group {
            Some(group) => group,
            None => {
                let err = ApiError {
                    code: "invalid_request".into(),
                    message: "group mode requires `group`".into(),
                    details: None,
                };
                audit_error(
                    &state,
                    &connection,
                    principal.name(),
                    audit_op,
                    &audit_collections,
                    &err,
                    started,
                    audit_needed,
                );
                return respond(Err(err)).into_response();
            }
        };
        let member = member.unwrap_or_else(|| "default".to_string());
        let lease_ms = lease_ms.unwrap_or(60_000).clamp(1_000, 3_600_000);
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(64);
        metrics::inc(&metrics::READ_OPS);
        metrics::inc(&metrics::WATCH_STREAMS);
        metrics::inc(&metrics::WATCH_ACTIVE);
        let task_state = state.clone();
        let task_coll = coll.clone();
        let audit_connection = connection.clone();
        let audit_principal = principal.name().to_string();
        tokio::spawn(async move {
            let result = watch_group_stream_loop(
                task_state.clone(),
                coll,
                group,
                member,
                lease_ms,
                limit,
                types,
                filter,
                projection,
                heartbeat,
                deadline,
                sse,
                tx,
            )
            .await;
            metrics::sub(&metrics::WATCH_ACTIVE, 1);
            if audit_needed {
                if let Some(audit) = &task_state.audit {
                    audit.record(
                        &audit_principal,
                        audit_connection.source.as_str(),
                        audit_connection.peer.as_deref(),
                        "watch_stream",
                        &[&task_coll],
                        result.is_ok(),
                        result.as_ref().err().map(|err| err.code.as_str()),
                        started.elapsed().as_secs_f64() * 1000.0,
                        None,
                    );
                }
            }
        });
        return stream_response(rx, sse);
    }

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(64);

    metrics::inc(&metrics::READ_OPS);
    metrics::inc(&metrics::WATCH_STREAMS);
    metrics::inc(&metrics::WATCH_ACTIVE);
    let task_state = state.clone();
    let task_coll = coll.clone();
    let audit_connection = connection.clone();
    let audit_principal = principal.name().to_string();
    tokio::spawn(async move {
        let result = watch_stream_loop(
            task_state.store.clone(),
            coll,
            vault_auth,
            after,
            limit,
            types,
            filter,
            projection,
            heartbeat,
            overlap,
            deadline,
            threshold,
            sse,
            truncated,
            oldest,
            sharded_live_subscription,
            tx,
        )
        .await;
        metrics::sub(&metrics::WATCH_ACTIVE, 1);
        if audit_needed {
            if let Some(audit) = &task_state.audit {
                audit.record(
                    &audit_principal,
                    audit_connection.source.as_str(),
                    audit_connection.peer.as_deref(),
                    "watch_stream",
                    &[&task_coll],
                    result.is_ok(),
                    result.as_ref().err().map(|err| err.code.as_str()),
                    started.elapsed().as_secs_f64() * 1000.0,
                    None,
                );
            }
        }
    });

    stream_response(rx, sse)
}

async fn exec(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Json(req): Json<Request>,
) -> (StatusCode, Json<ApiResponse>) {
    metrics::inc(&metrics::REQUESTS);
    let started = std::time::Instant::now();
    let database = database_from_uri(&uri);
    let collections = req.collections();
    let read_only = req.is_read_only();
    let operation = req.op_name();
    let commit_target = match &req {
        Request::CommitStreamGroup { coll, group, .. } => Some((coll.clone(), group.clone())),
        _ => None,
    };
    let response = exec_inner(
        Extension(state),
        Extension(connection),
        OriginalUri(uri),
        headers,
        Json(req),
    )
    .await;
    if let (Some((coll, group)), Some(error)) = (&commit_target, response.1 .0.error.as_ref()) {
        if matches!(error.code.as_str(), "stale_lease" | "commit_out_of_order") {
            metrics::record_stream_commit_failure(&database, coll, group);
        }
    }
    // Do not create per-collection series for unauthenticated/unauthorized
    // names. The global request/error counters still see those attempts.
    if response.0 != StatusCode::UNAUTHORIZED && response.0 != StatusCode::FORBIDDEN {
        metrics::record_collection_request(
            &database,
            &collections,
            read_only,
            response.1.ok,
            started.elapsed(),
        );
    }
    // Long-poll and streaming watches are intentionally excluded: their
    // duration reflects client waiting time, not request execution cost.
    if operation != "watch" {
        metrics::record_latency(operation, started.elapsed());
    }
    response
}

async fn exec_inner(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Json(req): Json<Request>,
) -> (StatusCode, Json<ApiResponse>) {
    let started = std::time::Instant::now();
    let principal = match authenticate_with_guard(&state, &connection, &headers) {
        Ok(principal) => principal,
        Err((err, auth_audit)) => {
            audit_denied(
                &state,
                &connection,
                "anonymous",
                &req,
                &err,
                started,
                auth_audit,
            );
            return respond(Err(err));
        }
    };
    let database = database_from_uri(&uri);
    if let Err(err) = sharding::authorize_before_shards(&principal, &req, &database) {
        audit_denied(
            &state,
            &connection,
            principal.name(),
            &req,
            &err,
            started,
            None,
        );
        return respond(Err(err));
    }
    let state = match state.for_database(&database).await {
        Ok(state) => state,
        Err(err) => return respond(Err(err)),
    };
    // Refuse an unsafe durability hint here, before create-on-write or any
    // sharded dispatch can accept it on a path that does not use the
    // single-store writer queue.
    if let Err(err) = reject_unsafe_durability(&req) {
        audit_denied(
            &state,
            &connection,
            principal.name(),
            &req,
            &err,
            started,
            None,
        );
        return respond(Err(err));
    }
    // A write is refused on a node that may not accept one: a replica/standby,
    // or a primary whose quorum lease expired. The single-store writer queue
    // enforces this for root-store writes, but sharded writes never enter that
    // queue. Gate here, before create-on-write can materialise a catalog or a
    // shard is touched, and return the same typed `read_only` 403.
    if let Err(err) = sharding::ensure_write_allowed(&req) {
        audit_denied(
            &state,
            &connection,
            principal.name(),
            &req,
            &err,
            started,
            None,
        );
        return respond(Err(err));
    }
    // Create-on-write must produce the same one-shard sharded catalog as an
    // explicit create, so the request is materialised before preflight. A
    // vault request is never auto-created as a columnar collection.
    if vault_auth(&headers).ok().flatten().is_none() {
        if let Err(err) = sharding::ensure_implicit_sharded(&state.store, &req) {
            audit_denied(
                &state,
                &connection,
                principal.name(),
                &req,
                &err,
                started,
                None,
            );
            return respond(Err(err));
        }
    }
    // P0-9: never let a sharded request fall through to the single-environment
    // reader/writer. Standard collections are a no-op here.
    if let Err(err) = sharding::preflight_request(&state.store, &req) {
        audit_denied(
            &state,
            &connection,
            principal.name(),
            &req,
            &err,
            started,
            None,
        );
        return respond(Err(err));
    }
    // Live mode is streaming-only here too: a sharded live watch is
    // rewritten onto `_events` for `/v1/watch`, but via `/v1/exec` it must
    // keep the single-store refusal instead of becoming a long-poll.
    let sharded_live = matches!(&req, Request::Watch { coll, mode: Some(m), .. } if m == "live")
        && matches!(&req, Request::Watch { coll, .. } if state.store.sharded_catalog(coll).ok().flatten().is_some());
    let req = match sharding::rewrite_sharded_watch(&state.store, &req) {
        Ok(Some(req)) => req,
        Ok(None) => req,
        Err(err) => {
            audit_denied(
                &state,
                &connection,
                principal.name(),
                &req,
                &err,
                started,
                None,
            );
            return respond(Err(err));
        }
    };
    // A graph read serves the edge collection as well as the node collection,
    // so the edge scope must be checked before either dispatch path runs. This
    // used to sit after the sharded dispatch, which meant a sharded graph
    // returned 200 to a principal that only holds `read` on the nodes.
    if let Err(err) = authorize_graph_edges(&state.store, &principal, &req, &database) {
        audit_denied(
            &state,
            &connection,
            principal.name(),
            &req,
            &err,
            started,
            None,
        );
        return respond(Err(err));
    }
    let sharded_result = if matches!(&req, Request::CompactCollection { .. }) {
        // Compaction is a maintenance-sized request: keep the async runtime
        // free and give it the long index-build budget instead of the default
        // request timeout.
        let store = state.store.clone();
        let sharded_req = req.clone();
        let quota = state.quota.clone();
        let joined = tokio::task::spawn_blocking(move || {
            sharding::try_execute_guarded(&store, &sharded_req, Some(quota.as_ref()), None)
        });
        match tokio::time::timeout(index_build_timeout(), joined).await {
            Ok(Ok(result)) => result,
            Ok(Err(join)) => Err(ApiError::internal(format!("join error: {join}"))),
            Err(_) => Err(ApiError::timeout()),
        }
    } else {
        sharding::try_execute_guarded(&state.store, &req, Some(state.quota.as_ref()), None)
    };
    match sharded_result {
        Ok(Some(value)) => {
            // A successful sharded request returns here, before the single-store
            // cache lookup. Apply the same post-execution contract as the
            // generic path below: a write must invalidate the read cache and be
            // audited, a read must be recorded for automatic indexing. Without
            // this, a sharded write leaves stale cached reads (for example the
            // `_events` outbox after an update) and successful sharded writes
            // never reach the audit log.
            let audit_needed = state
                .audit
                .as_ref()
                .is_some_and(|audit| audit.log_reads() || !req.is_read_only());
            let audit_op = req.op_name();
            let audit_collections: Vec<String> = req.collections();
            if req.is_read_only() {
                state.auto_index.record(
                    &req,
                    true,
                    sharding::request_is_sharded_vault(&state.store, &req),
                );
                metrics::inc(&metrics::READ_OPS);
            } else {
                metrics::inc(&metrics::WRITE_OPS);
                state.cache.invalidate();
            }
            let response = respond(Ok(value));
            audit_response(
                &state,
                &connection,
                principal.name(),
                audit_op,
                &audit_collections,
                &response,
                started,
                audit_needed,
            );
            return response;
        }
        Ok(None) => {}
        Err(err) => return respond(Err(err)),
    }
    let audit_needed = state
        .audit
        .as_ref()
        .is_some_and(|audit| audit.log_reads() || !req.is_read_only());
    let audit_op = req.op_name();
    let audit_collections: Vec<String> = req.collections();
    let vault_auth = match vault_auth(&headers) {
        Ok(auth) => auth,
        Err(err) => {
            audit_error(
                &state,
                &connection,
                principal.name(),
                audit_op,
                &audit_collections,
                &err,
                started,
                audit_needed,
            );
            return respond(Err(err));
        }
    };
    let auth_generation = state.auth.as_ref().map_or(0, |auth| auth.generation());
    let cache_key = if vault_auth.is_none() && cacheable(&req) {
        let key = state.cache.key(&(principal.name(), auth_generation, &req));
        // `list_collections` carries live catalogue health/version. Salt its
        // key with the store generation so a shard catalogue publish/drop can
        // never be hidden by the generic read cache.
        if matches!(req, Request::ListCollections) {
            key.map(|key| {
                format!(
                    "{key}#catalog_generation={}",
                    state.store.catalog_generation()
                )
            })
        } else {
            key
        }
    } else {
        None
    };
    let cache_version = state.cache.version();
    if let Some(key) = cache_key.as_deref() {
        if let Some(value) = state.cache.get(key) {
            state.auto_index.record(&req, false, vault_auth.is_some());
            metrics::record_collection_cache(&database, &audit_collections, true);
            metrics::inc(&metrics::READ_OPS);
            let response = respond(Ok(value));
            audit_response(
                &state,
                &connection,
                principal.name(),
                audit_op,
                &audit_collections,
                &response,
                started,
                audit_needed,
            );
            return response;
        }
    }
    if cache_key.is_some() {
        metrics::record_collection_cache(&database, &audit_collections, false);
    }
    state.auto_index.record(&req, true, vault_auth.is_some());

    // P0 point surface for a logical sharded collection. The preflight above
    // already rejected every operation that is not wired; supported ops are
    // routed to exactly one shard (or scatter-gather for find/count).
    {
        let store = state.store.clone();
        let sharded_req = req.clone();
        let vault = vault_auth.clone();
        let quota = state.quota.clone();
        let sharded = tokio::task::spawn_blocking(move || {
            crate::sharding::try_execute_guarded(
                &store,
                &sharded_req,
                Some(quota.as_ref()),
                vault.as_ref(),
            )
        });
        match tokio::time::timeout(request_timeout(), sharded).await {
            Ok(Ok(Ok(Some(value)))) => {
                if req.is_read_only() {
                    metrics::inc(&metrics::READ_OPS);
                } else {
                    metrics::inc(&metrics::WRITE_OPS);
                    state.cache.invalidate();
                }
                let response = respond(Ok(value));
                audit_response(
                    &state,
                    &connection,
                    principal.name(),
                    audit_op,
                    &audit_collections,
                    &response,
                    started,
                    audit_needed,
                );
                return response;
            }
            Ok(Ok(Ok(None))) => {}
            Ok(Ok(Err(err))) => {
                let response = respond(Err(err));
                audit_response(
                    &state,
                    &connection,
                    principal.name(),
                    audit_op,
                    &audit_collections,
                    &response,
                    started,
                    audit_needed,
                );
                return response;
            }
            Ok(Err(join)) => {
                return respond(Err(ApiError::internal(format!("join error: {join}"))));
            }
            Err(_) => return respond(Err(ApiError::timeout())),
        }
    }

    let response = match req {
        Request::Find {
            coll,
            filter,
            projection,
            sort,
            skip,
            limit,
            comment,
            max_time_ms,
            hint,
        } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                let query = FindQuery {
                    filter,
                    projection,
                    sort,
                    skip,
                    limit,
                    comment,
                    max_time_ms,
                    hint,
                };
                if auth.is_some() && !c.profile().is_field_vault() {
                    return Err(vault::key_unexpected().into());
                }
                match c.find_raw(&query)? {
                    Some(docs) => Ok(FindOutput::Raw(docs)),
                    None => Ok(FindOutput::Value(Value::Array(c.find(&query)?))),
                }
            });
            read_find_result(joined).await
        }

        Request::Watch {
            coll,
            after,
            limit,
            timeout_ms,
            types,
            filter,
            projection,
            heartbeat_ms: _,
            overlap_ms: _,
            threshold,
            mode,
            group,
            member,
            lease_ms,
            ..
        } => {
            if mode.as_deref() == Some("live") || sharded_live {
                return respond(Err(ApiError {
                    code: "invalid_request".into(),
                    message: "live mode requires POST /v1/watch".into(),
                    details: None,
                }));
            }
            if threshold.is_some() {
                return respond(Err(ApiError {
                    code: "invalid_query".into(),
                    message: "threshold is only supported by /v1/watch streaming".into(),
                    details: None,
                }));
            }
            if mode.as_deref() == Some("group") || group.is_some() {
                let group = match group {
                    Some(group) => group,
                    None => {
                        return respond(Err(ApiError {
                            code: "invalid_request".into(),
                            message: "group mode requires `group`".into(),
                            details: None,
                        }))
                    }
                };
                let member = member.unwrap_or_else(|| "default".to_string());
                let lease_ms = lease_ms.unwrap_or(60_000).clamp(1_000, 3_600_000);
                let limit = limit.unwrap_or(100).clamp(1, 1_000);
                let timeout_ms = timeout_ms.unwrap_or(1_000).min(25_000);
                let types = types.unwrap_or_default();
                let deadline = Instant::now() + Duration::from_millis(timeout_ms);
                loop {
                    let claim =
                        match claim_lease(&state, &coll, &group, &member, limit, lease_ms).await {
                            Ok(value) => value,
                            Err(err) => return respond(Err(err)),
                        };
                    if let Some(claim) = claim {
                        let store = state.store.clone();
                        let auth = vault_auth.clone();
                        let coll_now = coll.clone();
                        let types_now = types.clone();
                        let filter_now = filter.clone();
                        let projection_now = projection.clone();
                        let joined = tokio::task::spawn_blocking(move || {
                            watch_seq_range(
                                &store,
                                &coll_now,
                                auth.as_ref(),
                                claim.from_seq,
                                claim.to_seq,
                                &types_now,
                                filter_now.as_ref(),
                                projection_now.as_ref(),
                            )
                        });
                        let events = match joined.await {
                            Ok(Ok(events)) => events,
                            Ok(Err(err)) => return respond(Err(err)),
                            Err(e) => {
                                return respond(Err(ApiError::internal(format!("join error: {e}"))))
                            }
                        };
                        metrics::inc(&metrics::READ_OPS);
                        metrics::add(&metrics::WATCH_EVENTS, events.len() as u64);
                        if events.is_empty() {
                            // Everything in this range was filtered out for this
                            // member; acknowledge so the group advances instead
                            // of redelivering a batch nobody can consume.
                            if let Err(err) = commit_filtered_batch(
                                &state,
                                &coll,
                                &group,
                                claim.to_seq,
                                &claim.lease_id,
                            )
                            .await
                            {
                                return respond(Err(err));
                            }
                            if Instant::now() >= deadline {
                                metrics::inc(&metrics::READ_OPS);
                                metrics::inc(&metrics::WATCH_TIMEOUTS);
                                return respond(Ok(json!({
                                    "events": [],
                                    "group": group,
                                    "member": member,
                                    "timed_out": true,
                                    "has_more": false,
                                })));
                            }
                            tokio::select! {
                                _ = live::stream_notify().notified() => {}
                                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                            }
                            continue;
                        }
                        return respond(Ok(json!({
                            "events": events,
                            "group": group,
                            "member": member,
                            "lease_id": claim.lease_id,
                            "from_seq": claim.from_seq,
                            "to_seq": claim.to_seq,
                            "next_seq": claim.to_seq,
                            "attempts": claim.attempts,
                            "max_attempts": claim.max_attempts,
                            "timed_out": false,
                            "has_more": false,
                        })));
                    }
                    if Instant::now() >= deadline {
                        metrics::inc(&metrics::READ_OPS);
                        metrics::inc(&metrics::WATCH_TIMEOUTS);
                        return respond(Ok(json!({
                            "events": [],
                            "group": group,
                            "member": member,
                            "timed_out": true,
                            "has_more": false,
                        })));
                    }
                    tokio::select! {
                        _ = live::stream_notify().notified() => {}
                        _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                    }
                }
            }
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let limit = limit.unwrap_or(100).clamp(1, 1_000);
            let timeout_ms = timeout_ms.unwrap_or(1_000).min(watch_max_wait_ms());
            let watch_started = Instant::now();
            let types = types.unwrap_or_default();
            let after = after.unwrap_or_default();
            let guard_store = store.clone();
            let guard_coll = coll.clone();
            let guard_after = after.clone();
            let guard = tokio::task::spawn_blocking(move || {
                watch_id_guard(&guard_store, &guard_coll, &guard_after)
            })
            .await;
            let warnings = match guard {
                Ok(Ok(warnings)) => warnings,
                Ok(Err(err)) => return respond(Err(err)),
                Err(e) => return respond(Err(ApiError::internal(format!("join error: {e}")))),
            };
            let status_store = store.clone();
            let status_coll = coll.clone();
            let status_auth = auth.clone();
            let status_after = after.clone();
            let status = tokio::task::spawn_blocking(move || {
                watch_status(
                    &status_store,
                    &status_coll,
                    status_auth.as_ref(),
                    &status_after,
                )
            })
            .await;
            let (truncated, oldest) = match status {
                Ok(Ok(value)) => value,
                Ok(Err(err)) => return respond(Err(err)),
                Err(e) => return respond(Err(ApiError::internal(format!("join error: {e}")))),
            };
            if truncated {
                metrics::inc(&metrics::WATCH_TRUNCATED);
            }
            let deadline = Instant::now() + Duration::from_millis(timeout_ms);
            loop {
                let store = store.clone();
                let coll = coll.clone();
                let auth = auth.clone();
                let after_now = after.clone();
                let types_now = types.clone();
                let filter_now = filter.clone();
                let projection_now = projection.clone();
                let joined = tokio::task::spawn_blocking(move || {
                    watch_once(
                        &store,
                        &coll,
                        auth.as_ref(),
                        &after_now,
                        limit,
                        &types_now,
                        filter_now.as_ref(),
                        projection_now.as_ref(),
                    )
                });
                let result = match joined.await {
                    Ok(inner) => inner,
                    Err(e) => return respond(Err(ApiError::internal(format!("join error: {e}")))),
                };
                let (events, next, has_more) = match result {
                    Ok(value) => value,
                    Err(err) => return respond(Err(err)),
                };
                if !events.is_empty() || has_more || Instant::now() >= deadline {
                    metrics::inc(&metrics::READ_OPS);
                    let timed_out = events.is_empty() && !has_more;
                    if timed_out {
                        metrics::inc(&metrics::WATCH_TIMEOUTS);
                    }
                    metrics::add(&metrics::WATCH_EVENTS, events.len() as u64);
                    return respond(Ok(json!({
                        "events": events,
                        "next": next,
                        "timed_out": timed_out,
                        "has_more": has_more,
                        "truncated": truncated,
                        "oldest": oldest,
                        "waited_ms": watch_started.elapsed().as_millis() as u64,
                        "warnings": warnings,
                    })));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }

        Request::FindOne {
            coll,
            filter,
            projection,
            comment,
            max_time_ms,
            hint,
        } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                let query = FindQuery {
                    filter,
                    projection,
                    sort: Vec::new(),
                    skip: 0,
                    limit: Some(1),
                    comment,
                    max_time_ms,
                    hint,
                };
                if auth.is_some() && !c.profile().is_field_vault() {
                    return Err(vault::key_unexpected().into());
                }
                Ok::<Value, ApiError>(c.find(&query)?.into_iter().next().unwrap_or(Value::Null))
            });
            read_result(joined).await
        }

        Request::Lookup {
            coll,
            by,
            values,
            fields,
            projection,
        } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let started = std::time::Instant::now();
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "lookup on vault collections")?;
                let by = by
                    .unwrap_or(LookupBy::Field("_id".to_string()))
                    .into_fields();
                let projection = lookup_projection(fields.as_deref(), projection.as_ref())?;
                let report = c.lookup_fields_report(&by, &values, projection.as_ref());
                lookup_response(&coll, &by, report, started.elapsed(), false)
            });
            read_result(joined).await
        }

        Request::ExplainLookup {
            coll,
            by,
            values,
            fields,
            projection,
        } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let started = std::time::Instant::now();
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "explain_lookup on vault collections")?;
                let by = by
                    .unwrap_or(LookupBy::Field("_id".to_string()))
                    .into_fields();
                let projection = lookup_projection(fields.as_deref(), projection.as_ref())?;
                let report = c.lookup_fields_report(&by, &values, projection.as_ref());
                lookup_response(&coll, &by, report, started.elapsed(), true)
            });
            read_result(joined).await
        }

        Request::CursorFind {
            coll,
            filter,
            projection,
            sort,
            skip,
            limit,
            batch_size,
            comment,
            max_time_ms,
            hint,
        } => {
            let ascending = match cursor_sort_direction(&sort) {
                Ok(direction) => direction,
                Err(err) => return respond(Err(err)),
            };
            let kind = cursor::Kind::Find {
                coll,
                filter: normalize_filter(filter),
                projection,
                ascending,
                sort,
                skip,
                comment,
                max_time_ms,
                hint,
            };
            let cursor_state = cursor::State::new(
                principal.name().to_string(),
                database.clone(),
                kind,
                limit,
                batch_size,
            );
            open_cursor(&state, vault_auth.clone(), cursor_state, None).await
        }

        Request::CursorAggregate {
            coll,
            pipeline,
            limit,
            batch_size,
            comment,
            max_time_ms,
        } => {
            let has_group = pipeline.iter().any(|stage| {
                stage
                    .as_object()
                    .is_some_and(|object| object.contains_key("$group"))
            });
            let has_blocking = pipeline.iter().any(|stage| {
                stage.as_object().is_some_and(|object| {
                    object
                        .keys()
                        .next()
                        .is_some_and(|name| cursor_materialized_stage(name))
                })
            });
            if has_group {
                let store = state.store.clone();
                let auth = vault_auth.clone();
                let coll_for_scan = coll.clone();
                let pipeline_for_scan = pipeline.clone();
                let joined = tokio::task::spawn_blocking(move || {
                    materialize_cursor_group(
                        &store,
                        auth.as_ref(),
                        &coll_for_scan,
                        &pipeline_for_scan,
                        max_time_ms,
                    )
                })
                .await;
                let docs = match joined {
                    Ok(Ok(docs)) => docs,
                    Ok(Err(err)) => return respond(Err(err)),
                    Err(err) => {
                        return respond(Err(ApiError {
                            code: "cursor".to_string(),
                            message: format!("cursor aggregation task failed: {err}"),
                            details: None,
                        }));
                    }
                };
                let kind = cursor::Kind::MaterializedAggregate {
                    coll,
                    docs: Arc::new(docs),
                    offset: 0,
                };
                let cursor_state = cursor::State::new(
                    principal.name().to_string(),
                    database.clone(),
                    kind,
                    limit,
                    batch_size,
                );
                return open_cursor(&state, vault_auth.clone(), cursor_state, None).await;
            }
            if has_blocking {
                return respond(Err(ApiError {
                    code: "invalid_query".to_string(),
                    message: "cursor aggregation supports blocking stages only when $group is present; use a regular aggregate".to_string(),
                    details: None,
                }));
            }
            let (filter, stages) = match cursor_pipeline(&pipeline) {
                Ok(parts) => parts,
                Err(err) => return respond(Err(err)),
            };
            let kind = cursor::Kind::Aggregate {
                coll,
                filter,
                stages,
                comment,
                max_time_ms,
            };
            let cursor_state = cursor::State::new(
                principal.name().to_string(),
                database.clone(),
                kind,
                limit,
                batch_size,
            );
            open_cursor(&state, vault_auth.clone(), cursor_state, None).await
        }

        Request::GetMore {
            cursor_id,
            resume_token,
            batch_size,
        } => {
            let (cursor_id, token) = match cursor_token_from(&resume_token, cursor_id) {
                Ok(value) => value,
                Err(err) => return respond(Err(err)),
            };
            let owner = principal.name().to_string();
            let cursors = state.cursors.clone();
            let mut cursor_state = match cursors.begin(cursor_id, &owner) {
                Ok(state) => state,
                Err(err) => return respond(Err(cursor_api_error(err))),
            };
            if let Some(raw) = resume_token.as_deref() {
                if cursor_state.last_request_token.as_deref() == Some(raw) {
                    if let Some((docs, has_more, token)) = cursor_state.last_request_page.clone() {
                        cursors.finish(cursor_id, cursor_state, has_more);
                        return respond(Ok(json!({
                            "cursor_id": cursor_id,
                            "resume_token": token,
                            "docs": docs,
                            "has_more": has_more,
                        })));
                    }
                }
            }
            if let Some(token) = &token {
                if let Err(message) = cursor_state.validate_resume_token(
                    cursor_id,
                    &serde_json::to_string(token).unwrap_or_default(),
                ) {
                    cursors.finish(cursor_id, cursor_state, true);
                    // A plan or catalog mismatch means the position cannot be
                    // continued safely; the documented answer is
                    // `cursor_not_found`, never a silent skip.
                    return respond(Err(ApiError::new("cursor_not_found", message)));
                }
            }
            let expected_catalog = token.as_ref().map(|token| token.catalog_revision);
            let runtime = match state.databases.get(&cursor_state.database).await {
                Ok(runtime) => runtime,
                Err(err) => {
                    cursors.finish(cursor_id, cursor_state, true);
                    return respond(Err(err));
                }
            };
            let store = runtime.store.clone();
            let auth = vault_auth.clone();
            let request_token = resume_token.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let result = (|| {
                    if let Some(expected) = expected_catalog {
                        check_cursor_catalog(&store, cursor_state.kind.coll(), expected)?;
                    }
                    cursor_page(&store, auth.as_ref(), &mut cursor_state, batch_size)
                })();
                let has_more = result.as_ref().map(|(_, more)| *more).unwrap_or(false);
                let token = cursor_state.resume_token(cursor_id);
                if let Some(raw) = request_token {
                    if let Ok((ref docs, more)) = result {
                        cursor_state.last_request_token = Some(raw);
                        cursor_state.last_request_page = Some((docs.clone(), more, token.clone()));
                    }
                }
                cursors.finish(cursor_id, cursor_state, has_more);
                result.map(|(docs, has_more)| {
                    json!({
                        "cursor_id": cursor_id,
                        "resume_token": token,
                        "docs": docs,
                        "has_more": has_more,
                    })
                })
            });
            read_result(joined).await
        }

        Request::CloseCursor {
            cursor_id,
            resume_token,
        } => {
            let (cursor_id, _) = match cursor_token_from(&resume_token, cursor_id) {
                Ok(value) => value,
                Err(err) => return respond(Err(err)),
            };
            let closed = state.cursors.close(cursor_id, principal.name());
            return respond(Ok(json!({"cursor_id": cursor_id, "closed": closed})));
        }

        Request::Explain {
            coll,
            pipeline,
            filter,
            sort,
            skip,
            limit,
            comment,
            max_time_ms,
            hint,
        } => {
            if let Some(pipeline) = pipeline {
                return respond(Ok(nonodb_core::aggregate::explain_plan(&pipeline)));
            } else {
                let store = state.store.clone();
                let auth = vault_auth.clone();
                let joined = tokio::task::spawn_blocking(move || {
                    let c = read_collection(&store, &coll, auth.as_ref())?;
                    reject_vault_read(&c, auth.as_ref(), "explain")?;
                    let query = FindQuery {
                        filter,
                        sort,
                        skip,
                        limit,
                        projection: None,
                        comment,
                        max_time_ms,
                        hint,
                    };
                    Ok::<Value, ApiError>(c.explain(&query)?)
                });
                read_result(joined).await
            }
        }

        Request::Count {
            coll,
            filter,
            comment: _,
            max_time_ms,
        } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                if auth.is_some() && !c.profile().is_field_vault() {
                    return Err(vault::key_unexpected().into());
                }
                Ok::<Value, ApiError>(
                    json!({ "count": c.count_with_options(&filter, max_time_ms)? }),
                )
            });
            read_result(joined).await
        }

        Request::Aggregate {
            coll,
            pipeline,
            comment: _,
            max_time_ms,
            durability,
        } => {
            let spec = match nonodb_core::aggregate::write_stage_spec(&pipeline) {
                Ok(spec) => spec,
                Err(err) => return respond(Err(err.into())),
            };
            if spec.is_some() {
                if vault_auth.is_some() {
                    return respond(Err(
                        vault::unsupported("$out/$merge on vault collections").into()
                    ));
                }
                let req = WriteReq::Aggregate {
                    coll,
                    pipeline,
                    max_time_ms,
                    database: database.clone(),
                };
                return submit_write(&state, req, durability.unwrap_or_default()).await;
            }
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_vault_read(&c, auth.as_ref(), "aggregation")?;
                Ok::<Value, ApiError>(
                    json!({ "results": c.aggregate_with_options(&pipeline, max_time_ms)? }),
                )
            });
            read_result(joined).await
        }

        Request::Sql {
            query,
            params,
            durability,
        } => {
            let started = Instant::now();
            let prepared = match nonodb_core::sql::PreparedSql::parse(&query) {
                Ok(prepared) => prepared,
                Err(err) => {
                    metrics::inc(&metrics::SQL_ERRORS);
                    return respond(Err(ApiError::from(err)));
                }
            };
            let kind = prepared.kind();
            let collection = prepared.collection().to_string();
            let write_durability = durability.unwrap_or_default();
            let sharded = match state.store.sharded_catalog(&collection) {
                Ok(value) => value.is_some(),
                Err(error) => return respond(Err(ApiError::from(error))),
            };
            if !sharded {
                let referenced = match nonodb_core::sql::referenced_collections(&query) {
                    Ok(value) => value,
                    Err(error) => return respond(Err(ApiError::from(error))),
                };
                for foreign in referenced.iter().skip(1) {
                    match state.store.sharded_catalog(foreign) {
                        Ok(Some(_)) => {
                            return respond(Err(ApiError::from(
                                nonodb_core::Error::ShardedUnsupported {
                                    operation: "SQL JOIN".into(),
                                    reason: format!(
                                        "collection `{foreign}` is sharded and `{collection}` is not; mixed local/sharded joins are not supported"
                                    ),
                                },
                            )))
                        }
                        Ok(None) => {}
                        Err(error) => return respond(Err(ApiError::from(error))),
                    }
                }
            }
            let response = if sharded {
                let store = state.store.clone();
                let root = store.env().path().to_path_buf();
                let name = collection.clone();
                let params = params.clone();
                let prepared = prepared.clone();
                let write = !prepared.is_read_only();
                let shard_sync = write_durability == Durability::Full;
                let joined = tokio::task::spawn_blocking(move || {
                    let sc = if write {
                        crate::sharding::cached_sharded(&root, &name)?
                    } else {
                        crate::sharding::cached_sharded_read(&root, &name)?
                    };
                    if !write {
                        prepared
                            .execute_sharded(&sc, &params)
                            .map(|rows| json!({ "results": rows }))
                            .map_err(ApiError::from)
                    } else {
                        let out = nonodb_core::with_write_sync(Some(shard_sync), || {
                            prepared
                                .execute_write_sharded(&sc, &params)
                                .map(|result| json!({ "results": [result] }))
                                .map_err(ApiError::from)
                        });
                        // SQL writes route through the shard writers, which
                        // stage change events atomically in each shard.
                        let _ = crate::sharding::drain_sharded_events(&store, &name);
                        out
                    }
                });
                let response = read_result(joined).await;
                if write {
                    crate::sharding::note_sharded_write();
                    // A sharded SQL write bypasses the single-store writer, so
                    // it must invalidate the read cache itself or a following
                    // `_events`/collection read would return a stale page.
                    state.cache.invalidate();
                }
                response
            } else if !prepared.is_read_only() {
                submit_write(&state, WriteReq::Sql { query, params }, write_durability).await
            } else {
                let store = state.store.clone();
                let auth = vault_auth.clone();
                let joined = tokio::task::spawn_blocking(move || {
                    let coll = prepared.collection().to_string();
                    let c = read_collection(&store, &coll, auth.as_ref())?;
                    reject_field_vault_read(&c, auth.as_ref(), "SQL")?;
                    Ok::<Value, ApiError>(json!({
                        "results": prepared.execute(&c, &params)?,
                    }))
                });
                read_result(joined).await
            };
            let elapsed = started.elapsed();
            let ok = response.1 .0.ok;
            metrics::record_sql(kind.as_str(), elapsed, ok);
            let slow = sql_slow_threshold();
            if !slow.is_zero() && elapsed >= slow {
                tracing::warn!(
                    sql_kind = kind.as_str(),
                    collection = %collection,
                    duration_ms = elapsed.as_millis(),
                    ok,
                    "slow SQL statement"
                );
            }
            response
        }

        Request::ExplainSql { query, params } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let collection = match nonodb_core::sql::collection_name(&query) {
                Ok(value) => value,
                Err(error) => return respond(Err(ApiError::from(error))),
            };
            let sharded = match store.sharded_catalog(&collection) {
                Ok(value) => value.is_some(),
                Err(error) => return respond(Err(ApiError::from(error))),
            };
            if !sharded {
                let referenced = match nonodb_core::sql::referenced_collections(&query) {
                    Ok(value) => value,
                    Err(error) => return respond(Err(ApiError::from(error))),
                };
                for foreign in referenced.iter().skip(1) {
                    match store.sharded_catalog(foreign) {
                        Ok(Some(_)) => {
                            return respond(Err(ApiError::from(
                                nonodb_core::Error::ShardedUnsupported {
                                    operation: "SQL JOIN".into(),
                                    reason: format!(
                                        "collection `{foreign}` is sharded and `{collection}` is not; mixed local/sharded joins are not supported"
                                    ),
                                },
                            )))
                        }
                        Ok(None) => {}
                        Err(error) => return respond(Err(ApiError::from(error))),
                    }
                }
            }
            if sharded {
                let root = store.env().path().to_path_buf();
                let joined = tokio::task::spawn_blocking(move || {
                    let prepared =
                        nonodb_core::sql::PreparedSql::parse(&query).map_err(ApiError::from)?;
                    let sc = crate::sharding::cached_sharded_read(&root, &collection)?;
                    prepared
                        .explain_sharded(&sc, &params)
                        .map_err(ApiError::from)
                });
                return read_result(joined).await;
            }
            let joined = tokio::task::spawn_blocking(move || {
                let coll = nonodb_core::sql::collection_name(&query)?;
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "SQL explain")?;
                Ok::<Value, ApiError>(nonodb_core::sql::explain(&c, &query, &params)?)
            });
            read_result(joined).await
        }

        Request::ListIndexes { coll } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_vault_read(&c, auth.as_ref(), "index listing")?;
                let list: Vec<Value> = c
                    .list_index_defs()?
                    .into_iter()
                    .map(|d| {
                        json!({
                            "field": d.name(),
                            "fields": d.effective_fields(),
                            "unique": d.unique,
                            "sparse": d.sparse,
                            "partial_filter_expression": d.partial_filter_expression,
                            "include": d.include,
                            "format": d.format,
                            "geo": d.geo,
                            "multikey_fields": d.multikey_fields,
                            "multikey_all_docs": d.multikey_all_docs,
                        })
                    })
                    .collect();
                Ok::<Value, ApiError>(json!({ "indexes": list }))
            });
            read_result(joined).await
        }

        Request::ListTextIndexes { coll } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_vault_read(&c, auth.as_ref(), "text index listing")?;
                Ok::<Value, ApiError>(json!({ "text_indexes": c.list_text_indexes()? }))
            });
            read_result(joined).await
        }

        Request::IndexStatus { coll } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_vault_read(&c, auth.as_ref(), "index status")?;
                let builds: Vec<_> = nonodb_core::progress::snapshot()
                    .into_iter()
                    .filter(|build| build.collection == coll)
                    .collect();
                Ok::<Value, ApiError>(json!({ "builds": builds }))
            });
            read_result(joined).await
        }

        Request::ListFuzzyIndexes { coll } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_vault_read(&c, auth.as_ref(), "fuzzy index listing")?;
                Ok::<Value, ApiError>(json!({ "fuzzy_indexes": c.list_fuzzy_indexes()? }))
            });
            read_result(joined).await
        }

        Request::ListVectorIndexes { coll } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_vault_read(&c, auth.as_ref(), "vector index listing")?;
                let list: Vec<Value> = c
                    .list_vector_indexes()?
                    .into_iter()
                    .map(|d| {
                        json!({
                            "field": d.field,
                            "dims": d.dims,
                            "metric": d.metric.as_str(),
                            "format": d.format,
                            "ann": d.ann,
                        })
                    })
                    .collect();
                Ok::<Value, ApiError>(json!({ "vector_indexes": list }))
            });
            read_result(joined).await
        }

        Request::VectorSearch {
            coll,
            field,
            vector,
            filter,
            skip,
            limit,
        } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "vector search")?;
                Ok::<Value, ApiError>(json!({
                    "results": c.vector_search(&field, &vector, &filter, skip, limit)?
                }))
            });
            read_result(joined).await
        }

        Request::GetGraph { coll } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "graph")?;
                Ok::<Value, ApiError>(json!({ "graph": c.get_graph()? }))
            });
            read_result(joined).await
        }

        Request::GraphRebuildStatus { coll } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                c.graph_rebuild_status().map_err(ApiError::from)
            });
            read_result(joined).await
        }

        Request::Traverse { coll, options } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "graph traversal")?;
                c.graph_traverse(options).map_err(ApiError::from)
            });
            read_result(joined).await
        }

        Request::ShortestPath { coll, options } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "graph traversal")?;
                c.graph_shortest_path(options).map_err(ApiError::from)
            });
            read_result(joined).await
        }

        Request::Cypher { coll, options } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "graph traversal")?;
                c.graph_cypher(options).map_err(ApiError::from)
            });
            read_result(joined).await
        }

        Request::AllShortestPaths { coll, options } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "graph traversal")?;
                c.graph_all_shortest_paths(options).map_err(ApiError::from)
            });
            read_result(joined).await
        }

        Request::GraphMatch { coll, options } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "graph traversal")?;
                c.graph_match(options).map_err(ApiError::from)
            });
            read_result(joined).await
        }

        Request::GraphAlgorithm { coll, options } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "graph traversal")?;
                c.graph_algorithm(options).map_err(ApiError::from)
            });
            read_result(joined).await
        }

        Request::StartGraphJob { coll, options } => {
            let collection = match read_collection(&state.store, &coll, vault_auth.as_ref()) {
                Ok(collection) => collection,
                Err(err) => return respond(Err(err)),
            };
            if let Err(err) =
                reject_field_vault_read(&collection, vault_auth.as_ref(), "graph traversal")
            {
                return respond(Err(err));
            }
            match state
                .analytics
                .start(principal.name(), &coll, options, state.store.clone())
            {
                Ok(value) => respond(Ok(value)),
                Err(err) => respond(Err(err)),
            }
        }

        Request::GraphJobStatus { job_id } => {
            match state.analytics.status(principal.name(), &job_id) {
                Ok(value) => respond(Ok(value)),
                Err(err) => respond(Err(err)),
            }
        }

        Request::GraphJobResult { job_id } => {
            match state.analytics.result(principal.name(), &job_id) {
                Ok(value) => respond(Ok(value)),
                Err(err) => respond(Err(err)),
            }
        }

        Request::CancelGraphJob { job_id } => {
            match state.analytics.cancel(principal.name(), &job_id) {
                Ok(value) => respond(Ok(value)),
                Err(err) => respond(Err(err)),
            }
        }

        Request::ExportGraphJob { job_id, coll } => {
            let manager = state.analytics.clone();
            let store = state.store.clone();
            let owner = principal.name().to_string();
            let joined =
                tokio::task::spawn_blocking(move || manager.export(&owner, &job_id, &coll, &store));
            read_result(joined).await
        }

        Request::HybridSearch { coll, options } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "graph traversal")?;
                c.hybrid_search(options).map_err(ApiError::from)
            });
            read_result(joined).await
        }

        Request::Neighbors { coll, options } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "graph traversal")?;
                c.graph_neighbors(options).map_err(ApiError::from)
            });
            read_result(joined).await
        }

        Request::Search {
            coll,
            field,
            query,
            filter,
            skip,
            limit,
        } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "full-text search")?;
                Ok::<Value, ApiError>(json!({
                    "results": c.search(&field, &query, &filter, skip, limit)?
                }))
            });
            read_result(joined).await
        }

        Request::Fuzzy {
            coll,
            field,
            query,
            max_distance,
            filter,
            limit,
        } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "fuzzy search")?;
                let distance = max_distance.unwrap_or(DEFAULT_FUZZY_DISTANCE);
                Ok::<Value, ApiError>(json!({
                    "results": c.fuzzy_search(&field, &query, distance, &filter, limit)?
                }))
            });
            read_result(joined).await
        }

        Request::SearchAll { request } => {
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let coll = request.coll.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                reject_field_vault_read(&c, auth.as_ref(), "unified search")?;
                let out = c.search_all(&request)?;
                Ok::<Value, ApiError>(search_all_response(out))
            });
            read_result(joined).await
        }

        Request::History {
            coll,
            id,
            limit,
            include_docs,
        } => {
            let Some(key) = nonodb_core::id::key_from_value(&id) else {
                return respond(Err(ApiError::from(nonodb_core::Error::InvalidId)));
            };
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                if c.profile().is_field_vault() {
                    let rtxn = store.read_txn()?;
                    let revisions = c.history_field_vault_in(&rtxn, &key, limit, include_docs)?;
                    rtxn.commit().map_err(nonodb_core::Error::from)?;
                    Ok::<Value, ApiError>(json!({ "revisions": revisions }))
                } else {
                    if auth.is_some() {
                        return Err(vault::key_unexpected().into());
                    }
                    Ok::<Value, ApiError>(json!({
                        "revisions": c.history(&key, limit, include_docs)?
                    }))
                }
            });
            read_result(joined).await
        }

        Request::GetVersion { coll, id, version } => {
            let Some(key) = nonodb_core::id::key_from_value(&id) else {
                return respond(Err(ApiError::from(nonodb_core::Error::InvalidId)));
            };
            let store = state.store.clone();
            let auth = vault_auth.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, auth.as_ref())?;
                let entry = if c.profile().is_field_vault() {
                    let rtxn = store.read_txn()?;
                    let entry = c.get_version_field_vault_in(&rtxn, &key, version)?;
                    rtxn.commit().map_err(nonodb_core::Error::from)?;
                    entry
                } else {
                    if auth.is_some() {
                        return Err(vault::key_unexpected().into());
                    }
                    c.get_version(&key, version)?
                };
                let value = serde_json::to_value(entry)
                    .map_err(nonodb_core::Error::from)
                    .map_err(ApiError::from)?;
                Ok::<Value, ApiError>(value)
            });
            read_result(joined).await
        }

        Request::Batch { ops } => {
            if vault_auth.is_some() {
                return respond(Err(
                    vault::unsupported("batch reads on vault collections").into()
                ));
            }
            for op in &ops {
                for coll in op.collections() {
                    if matches!(
                        state.store.collection_profile(&coll),
                        Ok(Some(profile)) if profile.is_field_vault()
                    ) {
                        return respond(Err(vault::unsupported(
                            "batch reads on vault collections",
                        )
                        .into()));
                    }
                }
            }
            let store = state.store.clone();
            let principal = principal.clone();
            let n = ops.len();
            metrics::add(&metrics::BATCH_OPS, n as u64);
            let joined = tokio::task::spawn_blocking(move || {
                let rtxn = store.read_txn()?;
                let mut results = Vec::with_capacity(ops.len());
                for op in ops {
                    results.push(batch_read(&store, &rtxn, op, &principal, &database));
                }
                rtxn.commit().map_err(nonodb_core::Error::from)?;
                Ok::<Value, ApiError>(json!({ "results": results }))
            });
            read_result(joined).await
        }

        Request::GetCollectionTtl { coll } => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let ttl = store.collection_ttl(&coll)?;
                let ttl_field = store.collection_ttl_after(&coll)?.map(|(field, _)| field);
                let purge = store.collection_ttl_purge(&coll)?;
                Ok::<Value, ApiError>(json!({
                    "coll": coll,
                    "ttl_seconds": ttl,
                    "ttl_field": ttl_field,
                    "purge_history": purge,
                }))
            });
            read_result(joined).await
        }

        Request::DescribeCollection { coll } => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let c = read_collection(&store, &coll, None)?;
                let profile = c.profile();
                let encryption = c.field_vault_policy().cloned();
                let ttl_seconds = store.collection_ttl(&coll)?;
                let ttl_field = store.collection_ttl_after(&coll)?.map(|(field, _)| field);
                let timeseries = store.timeseries_settings(&coll)?;
                let stats = store.timeseries_stats(&coll)?;
                let last_ttl_run = store.timeseries_last_ttl_run(&coll)?.and_then(|ms| {
                    time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
                        .ok()
                        .and_then(|at| {
                            at.format(&time::format_description::well_known::Rfc3339)
                                .ok()
                        })
                });
                let rows = match &stats {
                    Some(stats) => stats.rows,
                    None if c.profile().is_field_vault() => c.physical_count()?,
                    None => c.count(&json!({}))? as u64,
                };
                let indexes: Vec<Value> = c
                    .list_index_defs()?
                    .into_iter()
                    .map(|def| {
                        let fields: Vec<String> = def
                            .effective_fields()
                            .into_iter()
                            .map(|field| {
                                field
                                    .strip_prefix("_enc.fields.")
                                    .and_then(|rest| rest.strip_suffix(".bidx"))
                                    .unwrap_or(&field)
                                    .to_string()
                            })
                            .collect();
                        json!({
                            "name": def.name(),
                            "fields": fields,
                            "directions": def.directions(),
                            "unique": def.unique,
                            "sparse": def.sparse,
                        })
                    })
                    .collect();
                Ok::<Value, ApiError>(json!({
                    "coll": coll,
                    "profile": profile.as_str(),
                    "encryption": encryption,
                    "ttl_seconds": ttl_seconds.or_else(|| timeseries.as_ref().and_then(|s| s.expire_after_seconds)),
                    "ttl_field": ttl_field,
                    "purge_history": c.ttl_purge_history(),
                    "timeseries": timeseries,
                    "last_ttl_run": last_ttl_run,
                    "stats": stats.map(|stats| json!({
                        "rows": stats.rows,
                        "series": stats.series,
                        "buckets": stats.buckets,
                        "open_buckets": stats.open_buckets,
                        "bytes": stats.total_bytes(),
                        "deleted_rows": stats.deleted_rows,
                    })).unwrap_or_else(|| json!({"rows": rows})),
                    "indexes": indexes,
                }))
            });
            read_result(joined).await
        }

        Request::GetCollectionTimeSeries { coll } => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let settings = store.timeseries_settings(&coll)?;
                let Some(settings) = settings else {
                    return Err(ApiError::from(nonodb_core::Error::Query(format!(
                        "collection `{coll}` is not a time-series collection"
                    ))));
                };
                let stats = store.timeseries_stats(&coll)?;
                let last_ttl_run = store.timeseries_last_ttl_run(&coll)?.and_then(|ms| {
                    time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
                        .ok()
                        .and_then(|at| {
                            at.format(&time::format_description::well_known::Rfc3339)
                                .ok()
                        })
                });
                Ok::<Value, ApiError>(json!({
                    "coll": coll,
                    "profile": "timeseries",
                    "ttl_seconds": settings.expire_after_seconds,
                    "timeseries": settings,
                    "last_ttl_run": last_ttl_run,
                    "stats": stats,
                }))
            });
            read_result(joined).await
        }

        Request::GetCollectionColumnar { coll } => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let settings = store.columnar_settings(&coll)?;
                let Some(settings) = settings else {
                    return Err(ApiError::from(nonodb_core::Error::Query(format!(
                        "collection `{coll}` is not a columnar collection"
                    ))));
                };
                let stats = store.columnar_stats(&coll)?;
                Ok::<Value, ApiError>(json!({
                    "coll": coll,
                    "profile": "columnar",
                    "columnar": settings,
                    "stats": stats,
                }))
            });
            read_result(joined).await
        }

        Request::GetCollectionHistory { coll } => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let max_versions = store.collection_history(&coll)?;
                Ok::<Value, ApiError>(json!({
                    "coll": coll,
                    "max_versions": max_versions,
                }))
            });
            read_result(joined).await
        }

        Request::GetCollectionEvents { coll } => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let config = store.collection_events(&coll)?;
                Ok::<Value, ApiError>(json!({
                    "coll": coll,
                    "enabled": config.enabled,
                    "fields": config.fields,
                    "ops": config.ops,
                    "filter": config.filter,
                    "include_before": config.include_before,
                    "include_after": config.include_after,
                    "projection": config.projection,
                }))
            });
            read_result(joined).await
        }

        Request::GetStream { coll } => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let def = store.stream(&coll)?.ok_or_else(|| ApiError {
                    code: "not_found".into(),
                    message: format!("stream `{coll}` does not exist"),
                    details: None,
                })?;
                let head = store.stream_head(&coll)?;
                Ok::<Value, ApiError>(json!({ "stream": def, "head_seq": head }))
            });
            read_result(joined).await
        }

        Request::ListStreams => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || list_streams_value(&store));
            read_result(joined).await
        }

        Request::StreamStats { coll } => {
            let store = state.store.clone();
            let joined =
                tokio::task::spawn_blocking(move || stream_stats_value(&store, coll.as_deref()));
            read_result(joined).await
        }

        Request::StreamHealth { coll } => {
            let store = state.store.clone();
            let database = database.clone();
            let joined = tokio::task::spawn_blocking(move || {
                crate::stream_health::stream_health_value(&store, coll.as_deref(), &database)
            });
            read_result(joined).await
        }

        Request::StreamDead {
            coll,
            group,
            limit,
            offset,
        } => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                stream_dead_value(&store, coll.as_deref(), group.as_deref(), limit, offset)
            });
            read_result(joined).await
        }

        Request::GetCollectionMetrics { coll } => {
            let is_sharded = state.store.is_sharded(&coll).unwrap_or(false);
            if is_sharded {
                let store = state.store.clone();
                let database = database.clone();
                let joined = tokio::task::spawn_blocking(move || {
                    crate::sharding::collection_metrics(&store, &database, &coll)
                });
                return read_result(joined).await;
            }
            respond(Ok(metrics::collection_snapshot(&database, &coll)))
        }

        Request::DatabaseStats => {
            let store = state.store.clone();
            let quota = state.quota.clone();
            let principal = principal.clone();
            let database = database.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let quota = quota.report(&store)?;
                let mut stats = store.storage_stats()?;
                stats
                    .collections
                    .retain(|item| principal.can_see_collection(&database, &item.collection));
                // A sharded collection has no `data.mdb` of its own, so the
                // root `storage_stats()` cannot see its rows or bytes. Merge
                // one logical entry per sharded collection so database stats,
                // the GUI and quota dashboards do not report an empty
                // database while documents are stored in the shards.
                for name in store.sharded_names()? {
                    if !principal.can_see_collection(&database, &name) {
                        continue;
                    }
                    let handle =
                        match crate::sharding::cached_sharded_read(store.env().path(), &name) {
                            Ok(handle) => handle,
                            Err(error) => {
                                tracing::warn!(
                                    database = %database,
                                    collection = %name,
                                    code = %error.code,
                                    message = %error.message,
                                    "database stats skipped an unreadable sharded collection"
                                );
                                continue;
                            }
                        };
                    let collected = handle.stats()?;
                    let usage = handle.storage_usage()?;
                    let indexes = handle
                        .catalog()
                        .indexes
                        .as_ref()
                        .and_then(|shards| shards.first())
                        .map(|defs| defs.len() as u64)
                        .unwrap_or(0);
                    let physical = usage
                        .data_bytes
                        .saturating_add(usage.index_bytes)
                        .saturating_add(usage.history_bytes)
                        .saturating_add(usage.sidecar_bytes);
                    // The root environment may still report an empty
                    // collection entry for the logical name (registered
                    // metadata only). The shard totals are authoritative.
                    stats.collections.retain(|item| item.collection != name);
                    stats.collections.push(nonodb_core::store::CollectionSpace {
                        collection: name,
                        records: collected.rows,
                        data_bytes: usage.data_bytes,
                        index_bytes: usage.index_bytes,
                        indexes,
                        history_bytes: usage.history_bytes,
                        ttl_bytes: 0,
                        id_bytes: collected.id_bytes,
                        logical_bytes: collected.data_bytes.saturating_add(collected.id_bytes),
                        physical_bytes: physical,
                        total_bytes: physical,
                        raw_bytes: collected.raw_bytes,
                        raw_rows: collected.raw_rows,
                        requests_last_minute: 0,
                        avg_requests_per_second: 0.0,
                    });
                }
                for item in &mut stats.collections {
                    let (last_minute, avg_per_second) =
                        metrics::collection_traffic(&database, &item.collection);
                    item.requests_last_minute = last_minute;
                    item.avg_requests_per_second = avg_per_second;
                }
                stats.total_records = stats.collections.iter().map(|item| item.records).sum();
                stats.collection_bytes =
                    stats.collections.iter().map(|item| item.total_bytes).sum();
                let mut value = serde_json::to_value(stats).map_err(nonodb_core::Error::from)?;
                value["database"] = json!(database);
                value["quota"] = serde_json::to_value(quota).map_err(nonodb_core::Error::from)?;
                Ok::<Value, ApiError>(value)
            });
            read_result(joined).await
        }

        Request::GetQuota => {
            let store = state.store.clone();
            let quota = state.quota.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let report = quota.report(&store)?;
                Ok::<Value, ApiError>(
                    serde_json::to_value(report).map_err(nonodb_core::Error::from)?,
                )
            });
            read_result(joined).await
        }

        Request::SetQuota { limits } => {
            let store = state.store.clone();
            let quota = state.quota.clone();
            let joined = tokio::task::spawn_blocking(move || {
                quota.set_limits(limits)?;
                let report = quota.report(&store)?;
                Ok::<Value, ApiError>(
                    serde_json::to_value(report).map_err(nonodb_core::Error::from)?,
                )
            });
            read_result(joined).await
        }

        Request::ListSubscriptions { coll } => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let list = store.list_subscriptions(&coll)?;
                Ok::<Value, ApiError>(json!({ "subscriptions": list }))
            });
            read_result(joined).await
        }

        Request::ListWebhooks => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                Ok::<Value, ApiError>(json!({
                    "webhooks": crate::webhooks::list_rules(&store).map_err(ApiError::internal)?
                }))
            });
            read_result(joined).await
        }

        Request::ListWebhookDeliveries { status, limit } => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let mut deliveries =
                    crate::webhooks::list_deliveries(&store).map_err(ApiError::internal)?;
                if let Some(status) = status.as_deref().filter(|value| !value.is_empty()) {
                    deliveries.retain(|delivery| {
                        delivery.get("status").and_then(Value::as_str) == Some(status)
                    });
                }
                let limit = limit.unwrap_or(100).min(1000);
                deliveries.truncate(limit);
                Ok::<Value, ApiError>(json!({ "deliveries": deliveries }))
            });
            read_result(joined).await
        }

        Request::ListCollections => {
            // The writer invalidates this cache after every commit; the salted
            // key above additionally covers out-of-band catalogue publishes.
            let store = state.store.clone();
            let principal = principal.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let mut collections = store.collections()?;
                collections.retain(|coll| principal.can_see_collection(&database, coll));
                let info: Vec<_> = store
                    .collections_info()?
                    .into_iter()
                    .filter(|item| {
                        item.get("name")
                            .and_then(Value::as_str)
                            .is_some_and(|name| collections.iter().any(|coll| coll == name))
                    })
                    .collect();
                Ok::<Value, ApiError>(
                    json!({ "collections": collections, "collection_info": info }),
                )
            });
            read_result(joined).await
        }

        Request::ListDatabases => {
            let mut names = state.databases.names().await;
            if !names.iter().any(|name| name == databases::DEFAULT_DATABASE) {
                names.push(databases::DEFAULT_DATABASE.to_string());
                names.sort();
            }
            names.retain(|name| principal.can_see_database(name));
            respond(Ok(json!({
                "default": databases::DEFAULT_DATABASE,
                "databases": names,
            })))
        }

        Request::CreateDatabase { name } => {
            if name == database {
                return respond(Err(ApiError {
                    code: "invalid_query".into(),
                    message: "cannot create the currently selected database".into(),
                    details: None,
                }));
            }
            match state.databases.create(&name).await {
                Ok(()) => respond(Ok(json!({
                    "name": name,
                    "created": true,
                }))),
                Err(err) => respond(Err(err)),
            }
        }

        Request::DropDatabase { name } => {
            if name == database {
                return respond(Err(ApiError {
                    code: "invalid_query".into(),
                    message: "cannot drop the currently selected database".into(),
                    details: None,
                }));
            }
            match state.databases.drop_database(&name).await {
                Ok(dropped) => respond(Ok(json!({
                    "name": name,
                    "dropped": dropped,
                }))),
                Err(err) => respond(Err(err)),
            }
        }

        Request::Sync => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                store.force_sync()?;
                Ok::<Value, ApiError>(json!({ "synced": true }))
            });
            read_result(joined).await
        }

        Request::MapInfo => {
            let store = state.store.clone();
            let joined =
                tokio::task::spawn_blocking(move || crate::sharding::map_info_report(&store));
            read_result(joined).await
        }

        Request::ShardStats { coll } => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                crate::sharding::shard_stats_report(&store, &coll)
            });
            read_result(joined).await
        }

        Request::ResizeMap { size } => {
            let store = state.store.clone();
            let joined = tokio::task::spawn_blocking(move || {
                let size = usize::try_from(size).map_err(|_| ApiError {
                    code: "invalid_query".into(),
                    message: "map size does not fit in usize".into(),
                    details: None,
                })?;
                crate::sharding::resize_map_report(&store, size)
            });
            read_result(joined).await
        }

        Request::WriteBatch {
            ops, durability, ..
        } => {
            if vault_auth.is_some() {
                return respond(Err(
                    vault::unsupported("write_batch on vault collections").into()
                ));
            }
            let req = WriteReq::Batch {
                ops: ops.into_iter().map(WriteReq::from).collect(),
            };
            submit_write(&state, req, durability.unwrap_or_default()).await
        }

        write_req => {
            let durability = write_req.write_durability();
            let req = match write_req {
                Request::Insert { coll, doc, .. } => WriteReq::Insert {
                    coll,
                    doc,
                    vault: vault_auth.clone(),
                },
                Request::InsertMany {
                    coll,
                    docs,
                    ignore_duplicates,
                    ..
                } => WriteReq::InsertMany {
                    coll,
                    docs,
                    ignore_duplicates,
                    vault: vault_auth.clone(),
                },
                Request::Update {
                    coll,
                    filter,
                    update,
                    multi,
                    upsert,
                    array_filters,
                    ..
                } => WriteReq::Update {
                    coll,
                    filter,
                    update,
                    multi,
                    upsert,
                    array_filters,
                    default_id: None,
                    vault: vault_auth.clone(),
                },
                Request::FindAndModify {
                    coll,
                    filter,
                    update,
                    sort,
                    new,
                    upsert,
                    remove,
                    array_filters,
                    projection,
                    ..
                } => WriteReq::FindAndModify {
                    coll,
                    filter,
                    update,
                    sort,
                    new,
                    upsert,
                    remove,
                    array_filters,
                    projection,
                    default_id: None,
                    vault: vault_auth.clone(),
                },
                Request::Delete {
                    coll,
                    filter,
                    multi,
                    ..
                } => WriteReq::Delete {
                    coll,
                    filter,
                    multi,
                    vault: vault_auth.clone(),
                },
                Request::DeleteMany { coll, filter, .. } => WriteReq::Delete {
                    coll,
                    filter,
                    multi: true,
                    vault: vault_auth.clone(),
                },
                Request::RotateVaultKey { coll, dry_run } => WriteReq::RotateVaultKey {
                    coll,
                    dry_run,
                    vault: vault_auth.clone(),
                },
                Request::CreateCollection {
                    coll,
                    profile,
                    encryption,
                    ttl_seconds,
                    ttl_purge_history,
                    timeseries,
                    extra,
                    columnar,
                    sharded,
                } => {
                    if !extra.is_empty() {
                        let mut fields = extra.keys().cloned().collect::<Vec<_>>();
                        fields.sort();
                        return respond(Err(ApiError {
                            code: "invalid_query".into(),
                            message: format!(
                                "unknown create_collection field(s): {}; allowed: coll, profile, encryption, ttl_seconds, ttl_purge_history, timeseries, columnar, sharded",
                                fields.join(", ")
                            ),
                            details: None,
                        }));
                    }
                    let profile = match resolve_create_profile(
                        profile.as_deref(),
                        sharded.is_some(),
                        encryption.is_some(),
                        timeseries.is_some(),
                    ) {
                        Ok(p) => p,
                        Err(e) => return respond(Err(e.into())),
                    };
                    if let Some(policy) = &encryption {
                        if !profile.is_field_vault() {
                            return respond(Err(nonodb_core::Error::Query(
                                "`encryption` requires profile `vault`".into(),
                            )
                            .into()));
                        }
                        if let Err(err) = policy.validate() {
                            return respond(Err(err.into()));
                        }
                    }
                    if profile.is_field_vault() && encryption.is_none() {
                        return respond(Err(nonodb_core::Error::Query(
                            "profile `vault` requires an `encryption` policy".into(),
                        )
                        .into()));
                    }
                    let timeseries = match timeseries {
                        Some(settings) => {
                            if !profile.is_timeseries() {
                                return respond(Err(nonodb_core::Error::Query(
                                    "`timeseries` settings require profile `timeseries`".into(),
                                )
                                .into()));
                            }
                            if let Err(err) = settings.validate() {
                                return respond(Err(err.into()));
                            }
                            Some(settings)
                        }
                        None if profile.is_timeseries() => {
                            return respond(Err(nonodb_core::Error::Query(
                                "profile `timeseries` requires a `timeseries` settings object with `timeField`"
                                    .into(),
                            )
                            .into()));
                        }
                        None => None,
                    };
                    let columnar = match columnar {
                        Some(settings) => {
                            if !profile.is_columnar() {
                                return respond(Err(nonodb_core::Error::Query(
                                    "`columnar` settings require profile `columnar`".into(),
                                )
                                .into()));
                            }
                            if let Err(err) = settings.validate() {
                                return respond(Err(err.into()));
                            }
                            Some(settings)
                        }
                        None if profile.is_columnar() => {
                            Some(nonodb_core::columnar::Settings::default())
                        }
                        None => None,
                    };
                    if let Some(options) = sharded.as_ref() {
                        let ts_settings = match timeseries.as_ref() {
                            Some(settings) => {
                                if !profile.is_timeseries() {
                                    return respond(Err(nonodb_core::Error::Query(
                                        "`timeseries` settings require profile `timeseries`".into(),
                                    )
                                    .into()));
                                }
                                if let Err(err) = settings.validate_sharded() {
                                    return respond(Err(err.into()));
                                }
                                Some(settings.clone())
                            }
                            None if profile.is_timeseries() => {
                                return respond(Err(nonodb_core::Error::Query(
                                    "profile `timeseries` requires a `timeseries` settings object with `timeField` and `metaField`".into(),
                                )
                                .into()));
                            }
                            None => None,
                        };
                        let plan = match options.validate_with(
                            Some(profile),
                            ts_settings.as_ref(),
                            encryption.as_ref(),
                        ) {
                            Ok(plan) => plan,
                            Err(err) => return respond(Err(err)),
                        };
                        let store = state.store.clone();
                        let coll = coll.clone();
                        let settings = columnar.clone().unwrap_or_default();
                        let created = tokio::task::spawn_blocking(move || {
                            crate::sharding::create_sharded(&store, &coll, &plan, settings)
                        })
                        .await;
                        state.cache.invalidate();
                        let response = match created {
                            Ok(result) => respond(result),
                            Err(join) => {
                                respond(Err(ApiError::internal(format!("join error: {join}"))))
                            }
                        };
                        audit_response(
                            &state,
                            &connection,
                            principal.name(),
                            audit_op,
                            &audit_collections,
                            &response,
                            started,
                            audit_needed,
                        );
                        return response;
                    }
                    // Ordinary collections are columnar shards by default.
                    // Create them as a sharded catalog with exactly one shard so
                    // automatic growth can add shards later; the one-shard
                    // surface keeps the plain columnar contract. Pinned queue
                    // collections stay in the root store by contract, and
                    // vault/time-series keep their existing special handling.
                    if profile.is_columnar()
                        && !profile.is_field_vault()
                        && !profile.is_timeseries()
                        && !crate::sharding::is_pinned_queue_collection(&coll)
                    {
                        let plan = match (crate::sharding::ShardedOptions {
                            shards: Some(1),
                            ..Default::default()
                        })
                        .validate_with(Some(profile), None, None)
                        {
                            Ok(plan) => plan,
                            Err(err) => return respond(Err(err)),
                        };
                        let store = state.store.clone();
                        let coll = coll.clone();
                        let settings = columnar.clone().unwrap_or_default();
                        let created = tokio::task::spawn_blocking(move || {
                            crate::sharding::create_sharded_with_ttl(
                                &store,
                                &coll,
                                &plan,
                                settings,
                                ttl_seconds,
                                ttl_purge_history,
                            )
                        })
                        .await;
                        state.cache.invalidate();
                        let response = match created {
                            Ok(result) => respond(result),
                            Err(join) => {
                                respond(Err(ApiError::internal(format!("join error: {join}"))))
                            }
                        };
                        audit_response(
                            &state,
                            &connection,
                            principal.name(),
                            audit_op,
                            &audit_collections,
                            &response,
                            started,
                            audit_needed,
                        );
                        return response;
                    }
                    WriteReq::CreateCollection {
                        coll,
                        profile,
                        encryption,
                        ttl_seconds,
                        ttl_purge_history,
                        timeseries,
                        columnar,
                    }
                }
                Request::SetCollectionColumnar { coll, settings } => {
                    WriteReq::SetCollectionColumnar { coll, settings }
                }
                Request::CompactCollection { coll } => WriteReq::CompactCollection { coll },
                Request::DropCollection { coll } => WriteReq::DropCollection { coll },
                Request::SetCollectionTimeSeries { coll, settings } => {
                    WriteReq::SetCollectionTimeSeries { coll, settings }
                }
                Request::SetCollectionTtl {
                    coll,
                    ttl_seconds,
                    purge_history,
                } => WriteReq::SetCollectionTtl {
                    coll,
                    ttl_seconds,
                    purge_history,
                },
                Request::RetainTimeSeries { coll, before } => {
                    let before_ms = match nonodb_core::date::parse_value(&before) {
                        Some(ms) => ms,
                        None => match before.as_i64() {
                            Some(ms) => ms,
                            None => {
                                return respond(Err(nonodb_core::Error::Query(
                                    "`before` must be a date or epoch milliseconds".into(),
                                )
                                .into()))
                            }
                        },
                    };
                    WriteReq::RetainTimeSeries { coll, before_ms }
                }
                Request::SetCollectionTtlAfter {
                    coll,
                    field,
                    ttl_seconds,
                    purge_history,
                } => WriteReq::SetCollectionTtlAfter {
                    coll,
                    field,
                    ttl_seconds,
                    purge_history,
                },
                Request::BackfillCollectionTtl {
                    coll,
                    field,
                    ttl_seconds,
                    after,
                    limit,
                    dry_run,
                } => WriteReq::BackfillCollectionTtl {
                    coll,
                    field,
                    ttl_seconds,
                    after,
                    limit: limit.unwrap_or(1000).clamp(1, 10_000),
                    dry_run: dry_run.unwrap_or(false),
                },
                Request::SetCollectionHistory { coll, max_versions } => {
                    WriteReq::SetCollectionHistory { coll, max_versions }
                }
                Request::SetCollectionEvents {
                    coll,
                    enabled,
                    fields,
                    ops,
                    filter,
                    include_before,
                    include_after,
                    projection,
                } => WriteReq::SetCollectionEvents {
                    coll,
                    enabled,
                    fields,
                    ops,
                    filter,
                    include_before,
                    include_after,
                    projection,
                },
                Request::CreateStream { coll, retention } => {
                    WriteReq::CreateStream { coll, retention }
                }
                Request::DropStream { coll } => WriteReq::DropStream { coll },
                Request::CreateStreamGroup {
                    coll,
                    group,
                    start,
                    max_attempts,
                } => WriteReq::CreateStreamGroup {
                    coll,
                    group,
                    start,
                    max_attempts: max_attempts.unwrap_or(5).max(1),
                },
                Request::ResetStreamGroup { coll, group, to } => {
                    WriteReq::ResetStreamGroup { coll, group, to }
                }
                Request::DeleteStreamGroup { coll, group } => {
                    WriteReq::DeleteStreamGroup { coll, group }
                }
                Request::PauseStreamGroup {
                    coll,
                    group,
                    paused,
                } => {
                    metrics::note_stream_group_paused(paused);
                    WriteReq::PauseStreamGroup {
                        coll,
                        group,
                        paused,
                    }
                }
                Request::UpdateStreamGroup {
                    coll,
                    group,
                    max_attempts,
                } => WriteReq::UpdateStreamGroup {
                    coll,
                    group,
                    max_attempts,
                },
                Request::SeekStreamGroup { coll, group, to } => {
                    WriteReq::SeekStreamGroup { coll, group, to }
                }
                Request::CommitStreamGroup {
                    coll,
                    group,
                    seq,
                    lease_id,
                } => WriteReq::CommitStreamGroup {
                    coll,
                    group,
                    seq,
                    lease_id,
                },
                Request::ClaimStreamGroup {
                    coll,
                    group,
                    member,
                    lease_ms,
                    limit,
                } => WriteReq::ClaimStreamGroup {
                    coll,
                    group,
                    member,
                    lease_ms: lease_ms.unwrap_or(60_000),
                    limit: limit.unwrap_or(100).clamp(1, 1_000),
                },
                Request::NackStreamGroup {
                    coll,
                    group,
                    lease_id,
                    retry_in_ms,
                } => WriteReq::NackStreamGroup {
                    coll,
                    group,
                    lease_id,
                    retry_in_ms: retry_in_ms.unwrap_or(0),
                },
                Request::PruneStream { coll, batch } => WriteReq::PruneStream {
                    coll,
                    batch: batch.unwrap_or(1000).clamp(1, 10_000),
                },
                Request::RetryStreamDead {
                    coll,
                    group,
                    from_seq,
                } => WriteReq::RetryStreamDead {
                    coll,
                    group,
                    from_seq,
                },
                Request::DropStreamDead {
                    coll,
                    group,
                    from_seq,
                } => WriteReq::DropStreamDead {
                    coll,
                    group,
                    from_seq,
                },
                Request::CreateSubscription {
                    coll,
                    name,
                    ops,
                    filter,
                    count,
                    aggregate,
                    once,
                    cooldown_seconds,
                    event_type,
                    lease_seconds,
                } => WriteReq::CreateSubscription {
                    coll,
                    subscription: nonodb_core::subscriptions::Subscription {
                        name,
                        ops,
                        filter,
                        count,
                        aggregate,
                        once,
                        cooldown_seconds: cooldown_seconds.unwrap_or(0),
                        event_type,
                        last_matched: false,
                        lease_seconds: lease_seconds.unwrap_or(600),
                        expires_at: 0,
                        created_at: 0,
                    },
                },
                Request::RenewSubscription {
                    coll,
                    name,
                    lease_seconds,
                } => WriteReq::RenewSubscription {
                    coll,
                    name,
                    lease_seconds,
                },
                Request::DeleteSubscription { coll, name } => {
                    WriteReq::DeleteSubscription { coll, name }
                }
                Request::CreateWebhook { rule } => WriteReq::CreateWebhook { rule },
                Request::DeleteWebhook { name } => WriteReq::DeleteWebhook { name },
                Request::RetryWebhookDelivery { id } => WriteReq::RetryWebhookDelivery { id },
                Request::CreateIndex {
                    coll,
                    field,
                    fields,
                    unique,
                    sparse,
                    partial_filter_expression,
                    include,
                    geo,
                } => {
                    let fields = match (fields, field) {
                        (Some(fields), _) => fields.into_parts(Vec::new()).0,
                        (None, Some(field)) => vec![field],
                        (None, None) => {
                            return respond(Err(ApiError {
                                code: "invalid_query".into(),
                                message: "create_index requires `field` or `fields`".into(),
                                details: None,
                            }));
                        }
                    };
                    WriteReq::CreateIndex {
                        coll,
                        fields,
                        unique,
                        sparse,
                        partial_filter_expression,
                        include,
                        geo,
                    }
                }
                Request::CreateIndexes { coll, indexes } => {
                    let mut specs = Vec::with_capacity(indexes.len());
                    for index in indexes {
                        let (fields, directions) = match (index.fields, index.field) {
                            (Some(fields), _) => fields.into_parts(index.directions),
                            (None, Some(field)) => (vec![field], index.directions),
                            (None, None) => {
                                return respond(Err(ApiError {
                                    code: "invalid_query".into(),
                                    message:
                                        "each create_indexes entry requires `field` or `fields`"
                                            .into(),
                                    details: None,
                                }));
                            }
                        };
                        specs.push(nonodb_core::IndexSpec {
                            fields,
                            name: index.name,
                            directions,
                            unique: index.unique,
                            sparse: index.sparse,
                            partial_filter_expression: index.partial_filter_expression,
                            include: index.include,
                            geo: index.geo,
                        });
                    }
                    WriteReq::CreateIndexes {
                        coll,
                        indexes: specs,
                    }
                }
                Request::DropIndex { coll, field } => WriteReq::DropIndex { coll, field },
                Request::CreateTextIndex { coll, field } => {
                    WriteReq::CreateTextIndex { coll, field }
                }
                Request::DropTextIndex { coll, field } => WriteReq::DropTextIndex { coll, field },
                Request::CreateFuzzyIndex { coll, field } => {
                    WriteReq::CreateFuzzyIndex { coll, field }
                }
                Request::DropFuzzyIndex { coll, field } => WriteReq::DropFuzzyIndex { coll, field },
                Request::CreateVectorIndex {
                    coll,
                    field,
                    dims,
                    metric,
                } => WriteReq::CreateVectorIndex {
                    coll,
                    field,
                    dims,
                    metric: metric.unwrap_or_default(),
                },
                Request::Reindex { coll } => WriteReq::Reindex { coll },
                Request::SetGraph { coll, def } => WriteReq::SetGraph { coll, def },
                Request::DropGraph { coll } => WriteReq::DropGraph { coll },
                Request::ReindexGraph { coll, online } => {
                    if online {
                        WriteReq::StartGraphRebuild { coll }
                    } else {
                        WriteReq::ReindexGraph { coll }
                    }
                }
                Request::CancelGraphRebuild { coll } => WriteReq::CancelGraphRebuild { coll },
                Request::DropVectorIndex { coll, field } => {
                    WriteReq::DropVectorIndex { coll, field }
                }
                _ => unreachable!("read requests handled above"),
            };

            submit_write(&state, req, durability).await
        }
    };

    if response.0 == StatusCode::OK {
        if let Some(key) = cache_key {
            let cached: Option<Value> = response.1 .0.result.clone().or_else(|| {
                response
                    .1
                     .0
                    .raw_result
                    .as_ref()
                    .filter(|raw| state.cache.can_store_bytes(raw.get().len()))
                    .and_then(|raw| serde_json::from_str(raw.get()).ok())
            });
            if let Some(value) = cached {
                state.cache.put_until(
                    key,
                    cache_version,
                    value,
                    ttl_cache_deadline(state.store.as_ref()),
                );
            }
        }
    }
    audit_response(
        &state,
        &connection,
        principal.name(),
        audit_op,
        &audit_collections,
        &response,
        started,
        audit_needed,
    );
    response
}

fn audit_denied(
    state: &AppState,
    connection: &auth::ConnectionAuth,
    principal: &str,
    req: &Request,
    err: &ApiError,
    started: std::time::Instant,
    auth_audit: Option<audit::AuthAudit>,
) {
    let collections: Vec<String> = req.collections();
    let refs: Vec<&str> = collections.iter().map(String::as_str).collect();
    if let Some(audit) = &state.audit {
        audit.record(
            principal,
            connection.source.as_str(),
            connection.peer.as_deref(),
            req.op_name(),
            &refs,
            false,
            Some(&err.code),
            started.elapsed().as_secs_f64() * 1000.0,
            auth_audit,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn audit_error(
    state: &AppState,
    connection: &auth::ConnectionAuth,
    principal: &str,
    op: &str,
    collections: &[String],
    err: &ApiError,
    started: std::time::Instant,
    enabled: bool,
) {
    if !enabled {
        return;
    }
    let refs: Vec<&str> = collections.iter().map(String::as_str).collect();
    if let Some(audit) = &state.audit {
        audit.record(
            principal,
            connection.source.as_str(),
            connection.peer.as_deref(),
            op,
            &refs,
            false,
            Some(&err.code),
            started.elapsed().as_secs_f64() * 1000.0,
            None,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn audit_response(
    state: &AppState,
    connection: &auth::ConnectionAuth,
    principal: &str,
    op: &str,
    collections: &[String],
    response: &(StatusCode, Json<ApiResponse>),
    started: std::time::Instant,
    enabled: bool,
) {
    if !enabled {
        return;
    }
    let refs: Vec<&str> = collections.iter().map(String::as_str).collect();
    let error = response.1 .0.error.as_ref().map(|e| e.code.as_str());
    if let Some(audit) = &state.audit {
        audit.record(
            principal,
            connection.source.as_str(),
            connection.peer.as_deref(),
            op,
            &refs,
            response.0 == StatusCode::OK,
            error,
            started.elapsed().as_secs_f64() * 1000.0,
            None,
        );
    }
}

fn validate_lookup_input(by: &[String], values: &[Value]) -> Result<(), ApiError> {
    if by.is_empty() || by.iter().any(String::is_empty) {
        return Err(ApiError {
            code: "invalid_query".to_string(),
            message: "lookup field must not be empty".to_string(),
            details: None,
        });
    }
    if values.len() > nonodb_core::MAX_LOOKUP_VALUES {
        return Err(ApiError {
            code: "invalid_query".to_string(),
            message: format!(
                "lookup accepts at most {} values",
                nonodb_core::MAX_LOOKUP_VALUES
            ),
            details: None,
        });
    }
    Ok(())
}

pub(crate) fn lookup_response(
    coll: &str,
    by: &[String],
    report: nonodb_core::Result<(Vec<Option<Value>>, nonodb_core::LookupStats)>,
    elapsed: std::time::Duration,
    explain: bool,
) -> Result<Value, ApiError> {
    match report {
        Ok((results, stats)) => {
            let bytes_returned = if explain {
                u64::try_from(
                    serde_json::to_vec(&results)
                        .map(|bytes| bytes.len())
                        .unwrap_or_default(),
                )
                .unwrap_or_default()
            } else {
                stats.result_bytes
            };
            metrics::record_lookup(elapsed, &stats, bytes_returned, true, explain);
            if explain {
                let by = Value::Array(by.iter().cloned().map(Value::String).collect());
                Ok(json!({
                    "collection": coll,
                    "by": by,
                    "selected_index": stats.selected_index,
                    "index": {
                        "name": stats.selected_index,
                        "fields": stats.index_fields,
                        "include": stats.index_include,
                        "primary": stats.primary,
                        "unique": true,
                    },
                    "covering": stats.covering,
                    "key_counts": {
                        "requested": stats.requested_keys,
                        "unique": stats.unique_keys,
                        "duplicates": stats.requested_keys.saturating_sub(stats.unique_keys),
                    },
                    "found": stats.found,
                    "missing": stats.missing,
                    "documents_read": stats.documents_read,
                    "index_entries_read": stats.index_entries_read,
                    "bytes_read": stats.bytes_read,
                    "bytes_returned": bytes_returned,
                    "elapsed_ms": elapsed.as_secs_f64() * 1000.0,
                }))
            } else {
                let found = results.iter().filter(|doc| doc.is_some()).count();
                Ok(json!({ "results": results, "found": found }))
            }
        }
        Err(err) => {
            metrics::record_lookup(
                elapsed,
                &nonodb_core::LookupStats::default(),
                0,
                false,
                explain,
            );
            Err(err.into())
        }
    }
}

pub(crate) fn lookup_projection(
    fields: Option<&[String]>,
    projection: Option<&Value>,
) -> Result<Option<Value>, ApiError> {
    if fields.is_some() && projection.is_some() {
        return Err(ApiError {
            code: "invalid_query".to_string(),
            message: "lookup accepts either `fields` or `projection`, not both".to_string(),
            details: None,
        });
    }
    if let Some(projection) = projection {
        return Ok(Some(projection.clone()));
    }
    let Some(fields) = fields else {
        return Ok(None);
    };
    if fields.is_empty() {
        return Ok(None);
    }
    let mut projection = serde_json::Map::new();
    for field in fields {
        projection.insert(field.clone(), Value::from(1));
    }
    Ok(Some(Value::Object(projection)))
}

/// Flat stream listing shared by the read handler and the read batch path.
fn list_streams_value(store: &Store) -> Result<Value, ApiError> {
    let mut out = Vec::new();
    for def in store.streams()? {
        let head = store.stream_head(&def.name)?;
        let groups = store.stream_groups(Some(&def.name))?.len();
        out.push(json!({
            "stream": def.name,
            "coll": def.coll,
            "seq_field": def.seq_field,
            "head_seq": head,
            "groups": groups,
            "retention": def.retention,
            "created_at": def.created_at,
        }));
    }
    Ok(json!({ "streams": out }))
}

/// Builds `stream_stats` output for one database.
///
/// Counters come with the leases behind them (capped at
/// [`stream_health::MAX_LEASES`] per group), so an operator can see which member
/// holds which range and when it expires without a second request.
fn stream_stats_value(store: &Store, coll: Option<&str>) -> Result<Value, ApiError> {
    let now = nonodb_core::streams::now_ms();
    let mut out = Vec::new();
    for def in store.streams()? {
        if coll.is_some_and(|want| want != def.coll && want != def.name) {
            continue;
        }
        let head = store.stream_head(&def.name)?;
        let mut groups = Vec::new();
        for group in store.stream_groups(Some(&def.name))? {
            let leases = store.stream_leases(&def.name, &group.group)?;
            let dead_letters = store.stream_dead_letters(Some(&def.name), Some(&group.group))?;
            groups.push(crate::stream_health::stats_group_value(
                &def,
                &group,
                head,
                &leases,
                &dead_letters,
                now,
            ));
        }
        out.push(json!({
            "stream": def.name,
            "coll": def.coll,
            "head_seq": head,
            // For a sharded collection the counter and the deliverable head are
            // not the same number: the difference is the offsets reserved but not
            // yet proven to exist on their shard, and `seq_gaps` counts offsets
            // abandoned because their write never landed.
            "allocated_seq": store.stream_allocated_head(&def.name)?,
            "seq_gaps": store.stream_seq_gaps(&def.name)?,
            "retention": def.retention,
            "groups": groups,
        }));
    }
    Ok(json!({ "streams": out }))
}

/// Dead letters, sorted and optionally paged.
///
/// `total` is the count before paging, so a client can show "showing 50 of 812".
fn stream_dead_value(
    store: &Store,
    coll: Option<&str>,
    group: Option<&str>,
    limit: Option<usize>,
    offset: Option<usize>,
) -> Result<Value, ApiError> {
    let stream = match coll {
        Some(coll) => crate::stream_health::resolve_stream(store, coll)?,
        None => None,
    };
    if coll.is_some() && stream.is_none() {
        // An unknown collection is an empty page, not an error: the GUI polls
        // this while a stream is being deleted.
        return Ok(
            json!({ "dead": [], "total": 0, "limit": limit, "offset": offset.unwrap_or(0) }),
        );
    }
    let mut dead = store.stream_dead_letters(stream.as_deref(), group)?;
    crate::stream_health::sort_dead(&mut dead);
    let total = dead.len();
    let offset = offset.unwrap_or(0).min(total);
    let end = limit.map_or(total, |limit| offset.saturating_add(limit).min(total));
    let page = dead[offset..end].to_vec();
    Ok(json!({
        "dead": page,
        "total": total,
        "limit": limit,
        "offset": offset,
    }))
}

fn watch_filter(after: &str, types: &[String], filter: Option<&Value>) -> Value {
    let mut clauses = Vec::new();
    if !after.is_empty() {
        clauses.push(json!({"_id": {"$gt": after}}));
    }
    if !types.is_empty() {
        clauses.push(json!({"type": {"$in": types}}));
    }
    if let Some(filter) = filter {
        if !filter.as_object().is_some_and(|object| object.is_empty()) && !filter.is_null() {
            clauses.push(filter.clone());
        }
    }
    match clauses.len() {
        0 => json!({}),
        1 => clauses.pop().unwrap_or_else(|| json!({})),
        _ => json!({"$and": clauses}),
    }
}

/// `watch` always needs `_id` to advance its resume token.
fn watch_projection(projection: Option<&Value>) -> Option<Value> {
    let mut projection = projection?.clone();
    if let Some(object) = projection.as_object_mut() {
        object.insert("_id".to_string(), Value::from(1));
        Some(projection)
    } else {
        None
    }
}

#[allow(clippy::too_many_arguments)]
const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// Extracts the millisecond timestamp from a 26-character ULID-style id.
fn event_timestamp_ms(event_id: &str) -> Option<u64> {
    if event_id.len() != 26 {
        return None;
    }
    let mut value: u64 = 0;
    for byte in event_id.as_bytes().iter().take(10) {
        let digit = CROCKFORD
            .iter()
            .position(|candidate| candidate.eq_ignore_ascii_case(byte))?;
        value = (value << 5) | digit as u64;
    }
    Some(value)
}

/// Encodes the lowest ULID-style id for a millisecond timestamp.
fn event_id_from_ms(milliseconds: u64) -> String {
    let mut value = ((milliseconds & ((1u64 << 48) - 1)) as u128) << 80;
    let mut chars = [b'0'; 26];
    for index in (0..26).rev() {
        chars[index] = CROCKFORD[(value & 31) as usize];
        value >>= 5;
    }
    String::from_utf8_lossy(&chars).into_owned()
}

#[allow(clippy::too_many_arguments)]
fn watch_late_scan(
    store: &Store,
    coll: &str,
    auth: Option<&VaultAuth>,
    floor: &str,
    after: &str,
    limit: usize,
    types: &[String],
    filter: Option<&Value>,
    projection: Option<&Value>,
) -> Result<Vec<Value>, ApiError> {
    let mut clauses = vec![json!({"_id": {"$gt": floor, "$lte": after}})];
    if !types.is_empty() {
        clauses.push(json!({"type": {"$in": types}}));
    }
    if let Some(filter) = filter {
        if !filter.as_object().is_some_and(|object| object.is_empty()) && !filter.is_null() {
            clauses.push(filter.clone());
        }
    }
    let query = FindQuery {
        filter: if clauses.len() == 1 {
            clauses.pop().unwrap_or_else(|| json!({}))
        } else {
            json!({"$and": clauses})
        },
        projection: watch_projection(projection),
        sort: vec![("_id".to_string(), 1)],
        skip: 0,
        limit: Some(limit),
        comment: None,
        max_time_ms: None,
        hint: None,
    };
    if store.sharded_catalog(coll)?.is_some() {
        let collection = crate::sharding::cached_sharded_read(store.env().path(), coll)?;
        let catalog = collection.catalog();
        if auth.is_some() && !catalog.is_field_vault() {
            return Err(vault::key_unexpected().into());
        }
        if catalog.is_field_vault() {
            return Err(vault::unsupported("watch on vault collections").into());
        }
        return collection.find(&query).map_err(ApiError::from);
    }
    let c = read_collection(store, coll, auth)?;
    reject_field_vault_read(&c, auth, "watch on vault collections")?;
    Ok(c.find(&query)?)
}

#[allow(clippy::too_many_arguments)]
fn watch_once(
    store: &Store,
    coll: &str,
    auth: Option<&VaultAuth>,
    after: &str,
    limit: usize,
    types: &[String],
    filter: Option<&Value>,
    projection: Option<&Value>,
) -> Result<(Vec<Value>, String, bool), ApiError> {
    // Polling `_events` (including a live watch rewritten from a sharded
    // collection) must see events staged by shard writes even when the
    // write path did not drain them itself.
    if coll == nonodb_core::events::EVENTS_COLLECTION {
        let _ = sharding::drain_all_sharded_events(store);
    }
    let query = FindQuery {
        filter: watch_filter(after, types, filter),
        projection: watch_projection(projection),
        sort: vec![("_id".to_string(), 1)],
        skip: 0,
        limit: Some(limit + 1),
        comment: None,
        max_time_ms: None,
        hint: None,
    };
    let mut events = if store.sharded_catalog(coll)?.is_some() {
        let collection = crate::sharding::cached_sharded_read(store.env().path(), coll)?;
        let catalog = collection.catalog();
        if auth.is_some() && !catalog.is_field_vault() {
            return Err(vault::key_unexpected().into());
        }
        if catalog.is_field_vault() {
            return Err(vault::unsupported("watch on vault collections").into());
        }
        collection.find(&query).map_err(ApiError::from)?
    } else {
        let c = read_collection(store, coll, auth)?;
        reject_field_vault_read(&c, auth, "watch on vault collections")?;
        c.find(&query)?
    };
    let has_more = events.len() > limit;
    if has_more {
        events.truncate(limit);
    }
    let next = events
        .last()
        .and_then(|event| event.get("_id"))
        .and_then(Value::as_str)
        .unwrap_or(after)
        .to_string();
    Ok((events, next, has_more))
}

/// Submits a write and returns its `Value` result instead of an HTTP response.
async fn submit_write_value(
    state: &AppState,
    req: WriteReq,
    durability: Durability,
) -> Result<Value, ApiError> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    metrics::inc(&metrics::WRITE_OPS);
    metrics::inc(&metrics::QUEUE_LEN);
    metrics::note_queue();
    if state
        .write_tx
        .send(WriteJob {
            req,
            resp: tx,
            isolated: false,
            durability,
        })
        .is_err()
    {
        metrics::sub(&metrics::QUEUE_LEN, 1);
        return Err(ApiError::internal("writer unavailable"));
    }
    match tokio::time::timeout(request_timeout(), rx).await {
        Ok(Ok(res)) => res,
        Ok(Err(_)) => Err(ApiError::internal("writer dropped request")),
        Err(_) => Err(ApiError::timeout()),
    }
}

/// A claimed batch: offsets to read and the lease that guards the commit.
struct StreamClaim {
    lease_id: String,
    from_seq: u64,
    to_seq: u64,
    attempts: u32,
    max_attempts: u32,
}

/// Acknowledges a leased range whose events were all filtered out for this
/// member.
///
/// The filter is part of the member's subscription, so an empty result means
/// "nothing here for me", not "release the batch". Releasing it would hand the
/// same range back forever (and eventually dead-letter it) while the group never
/// advances.
async fn commit_filtered_batch(
    state: &AppState,
    coll: &str,
    group: &str,
    to_seq: u64,
    lease_id: &str,
) -> Result<(), ApiError> {
    submit_write_value(
        state,
        WriteReq::CommitStreamGroup {
            coll: coll.to_string(),
            group: group.to_string(),
            seq: to_seq,
            lease_id: Some(lease_id.to_string()),
        },
        Durability::Full,
    )
    .await
    .map(|_| ())
}

/// Claims the next batch of a consumer group for one member.
async fn claim_lease(
    state: &AppState,
    coll: &str,
    group: &str,
    member: &str,
    limit: usize,
    lease_ms: u64,
) -> Result<Option<StreamClaim>, ApiError> {
    // Long-polling consumers call this every few milliseconds. Check first,
    // read-only, so a caught-up group never opens a write transaction (or
    // appends a replication entry) just to discover there is nothing to do.
    let ready = {
        let store = state.store.clone();
        let coll = coll.to_string();
        let group = group.to_string();
        tokio::task::spawn_blocking(move || store.stream_claim_ready(&coll, &group))
            .await
            .map_err(|error| ApiError::internal(error.to_string()))??
    };
    if !ready {
        return Ok(None);
    }
    let value = submit_write_value(
        state,
        WriteReq::ClaimStreamGroup {
            coll: coll.to_string(),
            group: group.to_string(),
            member: member.to_string(),
            lease_ms,
            limit,
        },
        Durability::Full,
    )
    .await?;
    if value.is_null() {
        return Ok(None);
    }
    let claim = StreamClaim {
        lease_id: value
            .get("lease_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        from_seq: value.get("from_seq").and_then(Value::as_u64).unwrap_or(0),
        to_seq: value.get("to_seq").and_then(Value::as_u64).unwrap_or(0),
        attempts: value.get("attempts").and_then(Value::as_u64).unwrap_or(1) as u32,
        max_attempts: value
            .get("max_attempts")
            .and_then(Value::as_u64)
            .unwrap_or(1) as u32,
    };
    Ok(Some(claim))
}

/// Reads the events of one claimed range, ordered by `_seq`.
///
/// For a sharded stream the range is a **global** range: the claim comes from the
/// pinned root offset counter, and every shard is asked for the part of the
/// range it owns. `ShardedCollection::find` merges the shard pages by the global
/// `_seq`, so the delivered order is the one order the claim describes.
#[allow(clippy::too_many_arguments)]
fn watch_seq_range(
    store: &Store,
    coll: &str,
    auth: Option<&VaultAuth>,
    from_seq: u64,
    to_seq: u64,
    types: &[String],
    filter: Option<&Value>,
    projection: Option<&Value>,
) -> Result<Vec<Value>, ApiError> {
    let c = read_collection(store, coll, auth)?;
    reject_field_vault_read(&c, auth, "watch on vault collections")?;
    let mut clauses = vec![json!({"_seq": {"$gte": from_seq, "$lte": to_seq}})];
    if !types.is_empty() {
        clauses.push(json!({"type": {"$in": types}}));
    }
    if let Some(filter) = filter {
        if !filter.as_object().is_some_and(|object| object.is_empty()) && !filter.is_null() {
            clauses.push(filter.clone());
        }
    }
    if let Some(_catalog) = store.sharded_catalog(coll)? {
        let collection = crate::sharding::cached_sharded_read(store.env().path(), coll)?;
        let limit = to_seq.saturating_sub(from_seq).saturating_add(1);
        let query = FindQuery {
            filter: if clauses.len() == 1 {
                clauses.pop().unwrap_or_else(|| json!({}))
            } else {
                json!({"$and": clauses})
            },
            projection: watch_projection(projection),
            sort: vec![(nonodb_core::streams::SEQ_FIELD.to_string(), 1)],
            skip: 0,
            limit: Some(limit.min(u64::from(u32::MAX)) as usize),
            comment: None,
            max_time_ms: None,
            hint: None,
        };
        return collection.find(&query).map_err(ApiError::from);
    }
    let c = read_collection(store, coll, auth)?;
    reject_vault_read(&c, auth, "watch on vault collections")?;
    let limit = to_seq.saturating_sub(from_seq).saturating_add(1);
    let query = FindQuery {
        filter: if clauses.len() == 1 {
            clauses.pop().unwrap_or_else(|| json!({}))
        } else {
            json!({"$and": clauses})
        },
        projection: watch_projection(projection),
        sort: vec![("_seq".to_string(), 1)],
        skip: 0,
        limit: Some(limit.min(u64::from(u32::MAX)) as usize),
        comment: None,
        max_time_ms: None,
        hint: None,
    };
    Ok(c.find(&query)?)
}

/// Builds the streaming HTTP response for an NDJSON or SSE stream.
fn stream_response(
    rx: tokio::sync::mpsc::Receiver<Result<Bytes, std::io::Error>>,
    sse: bool,
) -> Response {
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    let content_type = if sse {
        "text/event-stream"
    } else {
        "application/x-ndjson"
    };
    let mut response = Body::from_stream(stream).into_response();
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static(content_type),
    );
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        axum::http::header::HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    response
}

/// Continuous group stream: claims batches, delivers them, and waits for the
/// member to commit before claiming the next one (at most one in-flight batch).
#[allow(clippy::too_many_arguments)]
async fn watch_group_stream_loop(
    state: AppState,
    coll: String,
    group: String,
    member: String,
    lease_ms: u64,
    limit: usize,
    types: Vec<String>,
    filter: Value,
    projection: Option<Value>,
    heartbeat: Duration,
    deadline: Option<Instant>,
    sse: bool,
    tx: tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
) -> Result<(), ApiError> {
    let mut last_write = Instant::now();
    loop {
        if tx.is_closed() {
            return Ok(());
        }
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Ok(());
        }
        let claim = claim_lease(&state, &coll, &group, &member, limit, lease_ms).await?;
        if let Some(claim) = claim {
            // Read first: a range that is entirely filtered out must be
            // acknowledged, not held under a lease the client never sees.
            let store_now = state.store.clone();
            let coll_now = coll.clone();
            let types_now = types.clone();
            let filter_now = filter.clone();
            let projection_now = projection.clone();
            let (from_seq, to_seq) = (claim.from_seq, claim.to_seq);
            let joined = tokio::task::spawn_blocking(move || {
                watch_seq_range(
                    &store_now,
                    &coll_now,
                    None,
                    from_seq,
                    to_seq,
                    &types_now,
                    Some(&filter_now),
                    projection_now.as_ref(),
                )
            });
            let events = match joined.await {
                Ok(Ok(events)) => events,
                Ok(Err(err)) => {
                    let _ = tx
                        .send(Ok(watch_control(sse, "error", &json!({"error": err}))))
                        .await;
                    return Err(err);
                }
                Err(e) => {
                    let err = ApiError::internal(format!("join error: {e}"));
                    let _ = tx
                        .send(Ok(watch_control(sse, "error", &json!({"error": err}))))
                        .await;
                    return Err(err);
                }
            };
            if events.is_empty() {
                commit_filtered_batch(&state, &coll, &group, claim.to_seq, &claim.lease_id).await?;
                continue;
            }
            let control = json!({
                "mode": "group",
                "group": group,
                "member": member,
                "lease_id": claim.lease_id,
                "from_seq": claim.from_seq,
                "to_seq": claim.to_seq,
                "attempts": claim.attempts,
                "max_attempts": claim.max_attempts,
            });
            if tx
                .send(Ok(watch_control(sse, "group", &control)))
                .await
                .is_err()
            {
                return Ok(());
            }
            let mut batch: Vec<u8> = Vec::with_capacity(events.len() * 160);
            for event in &events {
                append_watch_frame(&mut batch, sse, event);
            }
            if !events.is_empty() {
                if tx.send(Ok(Bytes::from(batch))).await.is_err() {
                    return Ok(());
                }
                metrics::add(&metrics::WATCH_EVENTS, events.len() as u64);
                last_write = Instant::now();
            }

            // Hold the connection until the member commits, nacks, or the lease
            // expires; then claim the next batch.
            loop {
                if tx.is_closed() {
                    return Ok(());
                }
                // `timeout_ms` bounds the whole stream, including a held lease:
                // without this check the connection stays open until the lease
                // expires, which is far past the requested deadline.
                if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                    return Ok(());
                }
                let store_now = state.store.clone();
                let coll_now = coll.clone();
                let group_now = group.clone();
                let from_now = claim.from_seq;
                let joined = tokio::task::spawn_blocking(move || {
                    store_now.stream_lease(&coll_now, &group_now, from_now)
                });
                let held = match joined.await {
                    Ok(Ok(lease)) => lease
                        .map(|lease| lease.status == nonodb_core::streams::LeaseStatus::Leased)
                        .unwrap_or(false),
                    _ => false,
                };
                if !held {
                    break;
                }
                let now = Instant::now();
                if last_write.elapsed() >= heartbeat {
                    let value = json!({"heartbeat": true, "ts_ms": now_ms()});
                    if tx
                        .send(Ok(watch_control(sse, "heartbeat", &value)))
                        .await
                        .is_err()
                    {
                        return Ok(());
                    }
                    metrics::inc(&metrics::WATCH_HEARTBEATS);
                    last_write = now;
                }
                tokio::select! {
                    _ = live::stream_notify().notified() => {}
                    _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
            continue;
        }
        if last_write.elapsed() >= heartbeat {
            let value = json!({"heartbeat": true, "ts_ms": now_ms()});
            if tx
                .send(Ok(watch_control(sse, "heartbeat", &value)))
                .await
                .is_err()
            {
                return Ok(());
            }
            metrics::inc(&metrics::WATCH_HEARTBEATS);
            last_write = Instant::now();
        }
        tokio::select! {
            _ = live::stream_notify().notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    }
}

/// Rejects unsafe legacy/mixed stream ids and warns when an existing stream
/// collection still contains 0.35-style ids.
fn watch_id_guard(store: &Store, coll: &str, after: &str) -> Result<Vec<String>, ApiError> {
    let unsafe_ids = store.stream_ids_unsafe(coll)?;
    let has_stream = {
        let rtxn = store.read_txn()?;
        let has_stream = store.collection_stream_in(&rtxn, coll)?.is_some();
        rtxn.commit().map_err(nonodb_core::Error::from)?;
        has_stream
    };
    let Some(_def) = has_stream.then_some(()) else {
        return Ok(Vec::new());
    };
    if !after.is_empty() && !nonodb_core::events::valid_stream_event_id(after) {
        return Err(ApiError {
            code: "invalid_query".into(),
            message: "stream `after` must be a 26-character sortable stream id; legacy or random `_id` values cannot be used as watch cursors. Rebuild or re-id the stream before upgrading consumers."
                .into(),
            details: None,
        });
    }
    if !after.is_empty() && unsafe_ids {
        return Err(ApiError {
            code: "invalid_query".into(),
            message: "stream contains caller-supplied `_id` values that are not derived from `_seq`; `_id` order is unsafe for `after`. Rebuild or re-id the stream before upgrading consumers."
                .into(),
            details: None,
        });
    }
    let mut legacy = unsafe_ids;
    if store.sharded_catalog(coll)?.is_some() {
        let collection = crate::sharding::cached_sharded_read(store.env().path(), coll)?;
        for direction in [1i32, -1] {
            let docs = collection.find(&FindQuery {
                filter: json!({}),
                projection: Some(json!({"_id": 1})),
                sort: vec![("_id".to_string(), direction)],
                skip: 0,
                limit: Some(1),
                comment: None,
                max_time_ms: None,
                hint: None,
            })?;
            if let Some(id) = docs
                .first()
                .and_then(|doc| doc.get("_id"))
                .and_then(Value::as_str)
            {
                if !nonodb_core::events::valid_stream_event_id(id) {
                    legacy = true;
                }
            }
        }
    } else {
        let rtxn = store.read_txn()?;
        let Some(c) = store.collection_at(&rtxn, coll)? else {
            rtxn.commit().map_err(nonodb_core::Error::from)?;
            return Ok(Vec::new());
        };
        for direction in [1i32, -1] {
            let docs = c.find_in(
                &rtxn,
                &FindQuery {
                    filter: json!({}),
                    projection: Some(json!({"_id": 1})),
                    sort: vec![("_id".to_string(), direction)],
                    skip: 0,
                    limit: Some(1),
                    comment: None,
                    max_time_ms: None,
                    hint: None,
                },
            )?;
            if let Some(id) = docs
                .first()
                .and_then(|doc| doc.get("_id"))
                .and_then(Value::as_str)
            {
                if !nonodb_core::events::valid_stream_event_id(id) {
                    legacy = true;
                }
            }
        }
        rtxn.commit().map_err(nonodb_core::Error::from)?;
    }
    if legacy {
        Ok(vec![
            "stream contains legacy, caller-supplied, or unsafe `_id` values; `_id` order may differ from `_seq` order. Rebuild or re-id the stream before relying on `after`."
                .into(),
        ])
    } else {
        Ok(Vec::new())
    }
}

/// Returns `(truncated, oldest_retained_id)` when `after` is no longer present
/// and events older than it may have expired or been deleted.
fn watch_status(
    store: &Store,
    coll: &str,
    auth: Option<&VaultAuth>,
    after: &str,
) -> Result<(bool, Option<String>), ApiError> {
    if store.sharded_catalog(coll)?.is_some() {
        return sharded_watch_status(store, coll, after);
    }
    let c = read_collection(store, coll, auth)?;
    reject_field_vault_read(&c, auth, "watch on vault collections")?;
    if after.is_empty() {
        return Ok((false, None));
    }
    let exists = c.find(&FindQuery {
        filter: json!({"_id": after}),
        projection: Some(json!({"_id": 1})),
        sort: Vec::new(),
        skip: 0,
        limit: Some(1),
        comment: None,
        max_time_ms: None,
        hint: None,
    })?;
    if !exists.is_empty() {
        return Ok((false, None));
    }
    let oldest = c.find(&FindQuery {
        filter: json!({}),
        projection: Some(json!({"_id": 1})),
        sort: vec![("_id".to_string(), 1)],
        skip: 0,
        limit: Some(1),
        comment: None,
        max_time_ms: None,
        hint: None,
    })?;
    let oldest = oldest
        .first()
        .and_then(|event| event.get("_id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    Ok((oldest.as_deref().is_some_and(|id| id > after), oldest))
}

/// Effective long-poll watch timeout ceiling. `NONODB_WATCH_MAX_WAIT_MS`
/// defaults to 30 seconds and is clamped to 5 minutes.
fn watch_max_wait_ms() -> u64 {
    std::env::var("NONODB_WATCH_MAX_WAIT_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .map(|value| value.min(300_000))
        .unwrap_or(30_000)
}

/**
 * Sharded `watch` status.
 *
 * Ten shards keep ten retained prefixes. `after` is no longer confirmable when
 * no shard holds it, and the resume point that is guaranteed to be safe is the
 * **maximum** of the ten oldest ids: resuming from a smaller one could skip an
 * event on the shard whose window moved furthest. `truncated` is true when any
 * shard crossed the cursor, which is exactly `oldest > after` for that maximum.
 */
fn sharded_watch_status(
    store: &Store,
    coll: &str,
    after: &str,
) -> Result<(bool, Option<String>), ApiError> {
    if after.is_empty() {
        return Ok((false, None));
    }
    let collection = crate::sharding::cached_sharded_read(store.env().path(), coll)?;
    let existence = FindQuery {
        filter: json!({"_id": after}),
        projection: Some(json!({"_id": 1})),
        sort: Vec::new(),
        skip: 0,
        limit: Some(1),
        comment: None,
        max_time_ms: None,
        hint: None,
    };
    let oldest_query = FindQuery {
        filter: json!({}),
        projection: Some(json!({"_id": 1})),
        sort: vec![("_id".to_string(), 1)],
        skip: 0,
        limit: Some(1),
        comment: None,
        max_time_ms: None,
        hint: None,
    };
    let mut oldest: Option<String> = None;
    for shard in 0..collection.shard_count() {
        let local = collection.collection(shard).map_err(ApiError::from)?;
        if !local.find(&existence).map_err(ApiError::from)?.is_empty() {
            return Ok((false, None));
        }
        let first = local.find(&oldest_query).map_err(ApiError::from)?;
        let shard_oldest = first
            .first()
            .and_then(|event| event.get("_id"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        if let Some(shard_oldest) = shard_oldest {
            if oldest
                .as_deref()
                .is_none_or(|current| shard_oldest.as_str() > current)
            {
                oldest = Some(shard_oldest);
            }
        }
    }
    Ok((oldest.as_deref().is_some_and(|id| id > after), oldest))
}

fn ttl_cache_deadline(store: &Store) -> Option<Instant> {
    let expiry = store.next_ttl_expiry().ok().flatten()?;
    let now = nonodb_core::ttl::now_ms();
    Some(Instant::now() + Duration::from_millis(expiry.saturating_sub(now)))
}

fn cacheable(req: &Request) -> bool {
    if let Request::Sql { query, .. } = req {
        if !nonodb_core::sql::is_read_only(query).unwrap_or(false) {
            return false;
        }
    }
    if let Request::Aggregate { pipeline, .. } = req {
        if nonodb_core::aggregate::write_stage_spec(pipeline)
            .ok()
            .flatten()
            .is_some()
        {
            return false;
        }
    }
    matches!(
        req,
        Request::Find { .. }
            | Request::FindOne { .. }
            | Request::Lookup { .. }
            | Request::ExplainLookup { .. }
            | Request::Explain { .. }
            | Request::Count { .. }
            | Request::Aggregate { .. }
            | Request::Sql { .. }
            | Request::ExplainSql { .. }
            | Request::Search { .. }
            | Request::SearchAll { .. }
            | Request::Fuzzy { .. }
            | Request::ListIndexes { .. }
            | Request::ListTextIndexes { .. }
            | Request::IndexStatus { .. }
            | Request::ListFuzzyIndexes { .. }
            | Request::ListVectorIndexes { .. }
            | Request::VectorSearch { .. }
            | Request::ListCollections
            | Request::GetCollectionTtl { .. }
            | Request::DescribeCollection { .. }
            | Request::GetCollectionTimeSeries { .. }
            | Request::GetCollectionHistory { .. }
            | Request::GetCollectionEvents { .. }
            | Request::GetStream { .. }
            | Request::ListStreams
            | Request::StreamStats { .. }
            | Request::ListSubscriptions { .. }
            | Request::History { .. }
            | Request::GetVersion { .. }
    )
}

fn search_all_response(out: nonodb_core::SearchAllResponse) -> Value {
    json!({
        "results": out.results,
        "meta": {
            "mode": out.mode,
            "rrf_k": out.rrf_k,
            "candidate_count": out.candidate_count,
            "sources": out.sources,
        }
    })
}

fn authorize_graph_edges(
    store: &nonodb_core::Store,
    principal: &nonodb_auth::Principal,
    req: &Request,
    database: &str,
) -> Result<(), ApiError> {
    let coll = match req {
        Request::GetGraph { coll }
        | Request::Traverse { coll, .. }
        | Request::ShortestPath { coll, .. }
        | Request::Cypher { coll, .. }
        | Request::AllShortestPaths { coll, .. }
        | Request::GraphMatch { coll, .. }
        | Request::GraphAlgorithm { coll, .. }
        | Request::StartGraphJob { coll, .. }
        | Request::Neighbors { coll, .. }
        | Request::HybridSearch { coll, .. } => coll,
        _ => return Ok(()),
    };
    // A sharded collection keeps its logical graph definition in the shard
    // catalog, not in the single-store environment, so a `collection_at`
    // lookup misses it and silently allows a node-only principal to read the
    // edges. The catalog copy is authoritative: `set_graph` publishes it for
    // every sharded bind, and the shard-local fallback is always a self-graph
    // (edge == node), so a differently-named edge collection can only come
    // from this definition.
    let def = match store.sharded_catalog(coll)? {
        Some(catalog) => catalog.graph,
        None => {
            let rtxn = store.read_txn()?;
            let Some(collection) = store.collection_at(&rtxn, coll)? else {
                return Ok(());
            };
            let def = collection.get_graph_in(&rtxn)?;
            rtxn.commit()
                .map_err(|err| ApiError::from(nonodb_core::Error::from(err)))?;
            def
        }
    };
    let Some(def) = def else {
        return Ok(());
    };
    authz::allow_collection(
        principal,
        nonodb_auth::Action::Read,
        database,
        &def.edge_collection,
        req.op_name(),
    )
}

/// Resolves the storage profile for a public `create_collection` request.
///
/// New collections are always created as `columnar`: the default and the
/// legacy `"standard"` alias both resolve to `CollectionProfile::Columnar`.
/// `standard` is legacy read/write only — it is never created again through a
/// public path, and the create response reports `columnar` rather than echoing
/// the retired request. `vault` and `timeseries` stay available as explicit
/// features.
///
/// The create path wraps the default columnar collection in a sharded catalog
/// with one shard; explicit sharding options select the initial shard count.
pub(crate) fn resolve_create_profile(
    raw: Option<&str>,
    sharded: bool,
    encryption: bool,
    timeseries: bool,
) -> Result<CollectionProfile, nonodb_core::Error> {
    let Some(raw) = raw else {
        return Ok(if sharded && encryption {
            CollectionProfile::Vault
        } else if sharded && timeseries {
            CollectionProfile::TimeSeries
        } else {
            CollectionProfile::Columnar
        });
    };
    match CollectionProfile::parse(raw)? {
        // Legacy alias: never create a new standard collection.
        CollectionProfile::Standard => Ok(CollectionProfile::Columnar),
        other => Ok(other),
    }
}

fn read_collection<'a>(
    store: &'a Store,
    coll: &str,
    auth: Option<&VaultAuth>,
) -> Result<nonodb_core::Collection<'a>, ApiError> {
    let profile = if auth.is_some() {
        match store.collection_profile(coll)? {
            Some(profile @ CollectionProfile::Vault) => profile,
            Some(_) => return Err(vault::key_unexpected().into()),
            None => return Err(vault::not_a_vault_collection().into()),
        }
    } else {
        CollectionProfile::Standard
    };
    let c = store.collection(coll)?;
    if c.profile().is_field_vault() {
        if let Some(auth) = auth {
            return Ok(c.with_field_vault(auth.key.clone(), &auth.tenant, &auth.kid)?);
        }
    } else if profile.is_field_vault() {
        return Err(vault::key_required().into());
    }
    Ok(c)
}

fn reject_vault_read(
    c: &nonodb_core::Collection<'_>,
    auth: Option<&VaultAuth>,
    _operation: &str,
) -> Result<(), ApiError> {
    if auth.is_some() && !c.profile().is_field_vault() {
        return Err(vault::key_unexpected().into());
    }
    Ok(())
}

fn reject_field_vault_read(
    c: &nonodb_core::Collection<'_>,
    auth: Option<&VaultAuth>,
    operation: &str,
) -> Result<(), ApiError> {
    reject_vault_read(c, auth, operation)?;
    if c.profile().is_field_vault() {
        return Err(vault::unsupported(operation).into());
    }
    Ok(())
}

fn unsafe_writes_enabled() -> bool {
    std::env::var("NONODB_ALLOW_UNSAFE_WRITES")
        .ok()
        .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"))
}

/// The one typed refusal for an unsafe per-write durability hint.
fn unsafe_durability_disabled() -> ApiError {
    ApiError {
        code: "unsafe_durability_disabled".into(),
        message: "unsafe durability requires NONODB_ALLOW_UNSAFE_WRITES=1".into(),
        details: None,
    }
}

/// Validates the per-write durability hint before any dispatch.
///
/// Sharded collections bypass the single-store writer queue, so this check
/// cannot live only in `submit_write`: every write path (single-store,
/// columnar-sharded, SQL, batch) must return the same typed refusal.
fn reject_unsafe_durability(req: &Request) -> Result<(), ApiError> {
    if req.write_durability() == Durability::Unsafe && !unsafe_writes_enabled() {
        return Err(unsafe_durability_disabled());
    }
    Ok(())
}

async fn submit_write(
    state: &AppState,
    req: WriteReq,
    durability: Durability,
) -> (StatusCode, Json<ApiResponse>) {
    if durability == Durability::Unsafe && !unsafe_writes_enabled() {
        return respond(Err(unsafe_durability_disabled()));
    }
    let index_build = req.is_index_build();
    let timeout = if index_build {
        index_build_timeout()
    } else {
        request_timeout()
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    metrics::inc(&metrics::WRITE_OPS);
    metrics::inc(&metrics::QUEUE_LEN);
    metrics::note_queue();
    if state
        .write_tx
        .send(WriteJob {
            req,
            resp: tx,
            // A long index backfill must not share a transaction with user
            // writes; it gets its own commit and cannot roll them back.
            isolated: index_build,
            durability,
        })
        .is_err()
    {
        metrics::sub(&metrics::QUEUE_LEN, 1);
        return respond(Err(ApiError::internal("writer unavailable")));
    }
    match tokio::time::timeout(timeout, rx).await {
        Ok(Ok(res)) => respond(res),
        Ok(Err(_)) => respond(Err(ApiError::internal("writer dropped request"))),
        Err(_) => respond(Err(ApiError::timeout())),
    }
}

fn batch_read(
    store: &Store,
    rtxn: &RoTxn<'_>,
    req: Request,
    principal: &nonodb_auth::Principal,
    database: &str,
) -> Value {
    match execute_read(store, rtxn, req, principal, database) {
        Ok(value) => json!({ "ok": true, "result": value }),
        Err(e) => json!({ "ok": false, "error": { "code": e.code, "message": e.message } }),
    }
}

fn execute_read(
    store: &Store,
    rtxn: &RoTxn<'_>,
    req: Request,
    principal: &nonodb_auth::Principal,
    database: &str,
) -> Result<Value, ApiError> {
    match req {
        Request::Watch { .. } => Err(ApiError {
            code: "invalid_query".to_string(),
            message: "watch is not supported inside a read batch".to_string(),
            details: None,
        }),
        Request::Find {
            coll,
            filter,
            projection,
            sort,
            skip,
            limit,
            comment,
            max_time_ms,
            hint,
        } => {
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(json!([]));
            };
            let query = FindQuery {
                filter,
                projection,
                sort,
                skip,
                limit,
                comment,
                max_time_ms,
                hint,
            };
            Ok(json!(c.find_in(rtxn, &query)?))
        }
        Request::FindOne {
            coll,
            filter,
            projection,
            comment,
            max_time_ms,
            hint,
        } => {
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(Value::Null);
            };
            let query = FindQuery {
                filter,
                projection,
                sort: Vec::new(),
                skip: 0,
                limit: Some(1),
                comment,
                max_time_ms,
                hint,
            };
            Ok(c.find_in(rtxn, &query)?
                .into_iter()
                .next()
                .unwrap_or(Value::Null))
        }
        Request::Lookup {
            coll,
            by,
            values,
            fields,
            projection,
        } => {
            let started = std::time::Instant::now();
            let by = by
                .unwrap_or(LookupBy::Field("_id".to_string()))
                .into_fields();
            let projection = lookup_projection(fields.as_deref(), projection.as_ref())?;
            validate_lookup_input(&by, &values)?;
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                metrics::record_lookup(
                    started.elapsed(),
                    &nonodb_core::LookupStats::default(),
                    0,
                    true,
                    false,
                );
                return Ok(json!({
                    "results": vec![Value::Null; values.len()],
                    "found": 0,
                }));
            };
            reject_field_vault_read(&c, None, "lookup on vault collections")?;
            let report = c.lookup_fields_report_in(rtxn, &by, &values, projection.as_ref());
            lookup_response(&coll, &by, report, started.elapsed(), false)
        }
        Request::ExplainLookup {
            coll,
            by,
            values,
            fields,
            projection,
        } => {
            let started = std::time::Instant::now();
            let by = by
                .unwrap_or(LookupBy::Field("_id".to_string()))
                .into_fields();
            let projection = lookup_projection(fields.as_deref(), projection.as_ref())?;
            validate_lookup_input(&by, &values)?;
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                let stats = nonodb_core::LookupStats {
                    requested_keys: values.len(),
                    missing: values.len(),
                    selected_index: "_id_".to_string(),
                    index_fields: by.clone(),
                    primary: true,
                    ..nonodb_core::LookupStats::default()
                };
                metrics::record_lookup(started.elapsed(), &stats, 0, true, true);
                return Ok(json!({
                    "collection": coll,
                    "by": by,
                    "selected_index": stats.selected_index,
                    "index": {
                        "name": stats.selected_index,
                        "fields": stats.index_fields,
                        "include": stats.index_include,
                        "primary": stats.primary,
                        "unique": true,
                    },
                    "covering": false,
                    "key_counts": {
                        "requested": stats.requested_keys,
                        "unique": 0,
                        "duplicates": 0,
                    },
                    "found": 0,
                    "missing": stats.missing,
                    "documents_read": 0,
                    "index_entries_read": 0,
                    "bytes_read": 0,
                    "bytes_returned": 0,
                    "elapsed_ms": started.elapsed().as_secs_f64() * 1000.0,
                }));
            };
            reject_field_vault_read(&c, None, "explain_lookup on vault collections")?;
            let report = c.lookup_fields_report_in(rtxn, &by, &values, projection.as_ref());
            lookup_response(&coll, &by, report, started.elapsed(), true)
        }
        Request::Explain {
            coll,
            pipeline: _,
            filter,
            sort,
            skip,
            limit,
            comment,
            max_time_ms,
            hint,
        } => {
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(json!({
                    "collection": coll,
                    "access_path": "missing_collection",
                    "candidates": 0,
                    "actual_matched": 0,
                    "actual_returned": 0,
                }));
            };
            let query = FindQuery {
                filter,
                sort,
                skip,
                limit,
                projection: None,
                comment,
                max_time_ms,
                hint,
            };
            Ok(c.explain_in(rtxn, &query)?)
        }
        Request::Count {
            coll,
            filter,
            comment: _,
            max_time_ms,
        } => {
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(json!({ "count": 0 }));
            };
            Ok(json!({ "count": c.count_in_with_options(rtxn, &filter, max_time_ms)? }))
        }
        Request::Aggregate {
            coll,
            pipeline,
            comment: _,
            max_time_ms,
            ..
        } => {
            if nonodb_core::aggregate::write_stage_spec(&pipeline)?.is_some() {
                return Err(ApiError {
                    code: "invalid_query".into(),
                    message: "$out/$merge are not allowed in a read batch".into(),
                    details: None,
                });
            }
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(json!({ "results": [] }));
            };
            Ok(json!({ "results": c.aggregate_in_with_options(rtxn, &pipeline, max_time_ms)? }))
        }
        Request::Sql { query, params, .. } => {
            let prepared = nonodb_core::sql::PreparedSql::parse(&query)?;
            if !prepared.is_read_only() {
                return Err(ApiError {
                    code: "invalid_sql".into(),
                    message: "SQL writes are not allowed in a read batch".into(),
                    details: None,
                });
            }
            let coll = prepared.collection().to_string();
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(json!({ "results": [] }));
            };
            reject_field_vault_read(&c, None, "SQL in a read batch")?;
            Ok(json!({ "results": prepared.execute_in(&c, rtxn, &params)? }))
        }
        Request::ExplainSql { query, params } => {
            let coll = nonodb_core::sql::collection_name(&query)?;
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(json!({
                    "collection": coll,
                    "access_path": "missing_collection",
                    "candidates": 0,
                    "actual_matched": 0,
                    "actual_returned": 0,
                }));
            };
            reject_field_vault_read(&c, None, "SQL explain in a read batch")?;
            Ok(nonodb_core::sql::explain_in(&c, rtxn, &query, &params)?)
        }
        Request::GetCollectionHistory { coll } => {
            let max_versions = store.collection_history(&coll)?;
            Ok(json!({ "coll": coll, "max_versions": max_versions }))
        }
        Request::GetCollectionEvents { coll } => {
            let config = store.collection_events(&coll)?;
            Ok(json!({
                "coll": coll,
                "enabled": config.enabled,
                "fields": config.fields,
                "ops": config.ops,
                "filter": config.filter,
                "include_before": config.include_before,
                "include_after": config.include_after,
                "projection": config.projection,
            }))
        }
        Request::GetStream { coll } => {
            let def = store.stream(&coll)?.ok_or_else(|| ApiError {
                code: "not_found".into(),
                message: format!("stream `{coll}` does not exist"),
                details: None,
            })?;
            Ok(json!({ "stream": def, "head_seq": store.stream_head(&coll)? }))
        }
        Request::ListStreams => list_streams_value(store),
        Request::StreamStats { coll } => stream_stats_value(store, coll.as_deref()),
        Request::StreamHealth { coll } => {
            crate::stream_health::stream_health_value(store, coll.as_deref(), database)
        }
        Request::StreamDead {
            coll,
            group,
            limit,
            offset,
        } => stream_dead_value(store, coll.as_deref(), group.as_deref(), limit, offset),
        Request::GetCollectionMetrics { coll } => Ok(metrics::collection_snapshot(database, &coll)),
        Request::DatabaseStats => Err(ApiError {
            code: "invalid_query".into(),
            message: "database_stats is not supported inside a read batch".into(),
            details: None,
        }),
        Request::GetQuota | Request::SetQuota { .. } => Err(ApiError {
            code: "invalid_query".into(),
            message: "quota operations are not supported inside a read batch".into(),
            details: None,
        }),
        Request::ListSubscriptions { coll } => {
            let list = store.list_subscriptions(&coll)?;
            Ok(json!({ "subscriptions": list }))
        }
        Request::ListIndexes { coll } => {
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(json!({ "indexes": [] }));
            };
            let list: Vec<Value> = c
                .index_defs_in(rtxn)?
                .into_iter()
                .map(|d| {
                    json!({
                        "field": d.name(),
                        "fields": d.effective_fields(),
                        "unique": d.unique,
                        "sparse": d.sparse,
                        "partial_filter_expression": d.partial_filter_expression,
                        "include": d.include,
                        "format": d.format,
                        "geo": d.geo,
                        "multikey_fields": d.multikey_fields,
                        "multikey_all_docs": d.multikey_all_docs,
                    })
                })
                .collect();
            Ok(json!({ "indexes": list }))
        }
        Request::ListTextIndexes { coll } => {
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(json!({ "text_indexes": [] }));
            };
            Ok(json!({ "text_indexes": c.list_text_indexes_in(rtxn)? }))
        }
        Request::IndexStatus { coll } => {
            let Some(_) = store.collection_at(rtxn, &coll)? else {
                return Ok(json!({ "builds": [] }));
            };
            let builds: Vec<_> = nonodb_core::progress::snapshot()
                .into_iter()
                .filter(|build| build.collection == coll)
                .collect();
            Ok(json!({ "builds": builds }))
        }
        Request::ListFuzzyIndexes { coll } => {
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(json!({ "fuzzy_indexes": [] }));
            };
            Ok(json!({ "fuzzy_indexes": c.list_fuzzy_indexes_in(rtxn)? }))
        }
        Request::ListVectorIndexes { coll } => {
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(json!({ "vector_indexes": [] }));
            };
            let list: Vec<Value> = c
                .list_vector_indexes_in(rtxn)?
                .into_iter()
                .map(|d| {
                    json!({
                        "field": d.field,
                        "dims": d.dims,
                        "metric": d.metric.as_str(),
                        "format": d.format,
                        "ann": d.ann,
                    })
                })
                .collect();
            Ok(json!({ "vector_indexes": list }))
        }
        Request::VectorSearch {
            coll,
            field,
            vector,
            filter,
            skip,
            limit,
        } => {
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Err(nonodb_core::Error::Query(format!(
                    "collection `{coll}` does not exist"
                ))
                .into());
            };
            Ok(json!({
                "results": c.vector_search_in(rtxn, &field, &vector, &filter, skip, limit)?
            }))
        }
        Request::Search {
            coll,
            field,
            query,
            filter,
            skip,
            limit,
        } => {
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Err(nonodb_core::Error::Query(format!(
                    "collection `{coll}` does not exist"
                ))
                .into());
            };
            Ok(json!({
                "results": c.search_in(rtxn, &field, &query, &filter, skip, limit)?
            }))
        }
        Request::Fuzzy {
            coll,
            field,
            query,
            max_distance,
            filter,
            limit,
        } => {
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Err(nonodb_core::Error::Query(format!(
                    "collection `{coll}` does not exist"
                ))
                .into());
            };
            let distance = max_distance.unwrap_or(DEFAULT_FUZZY_DISTANCE);
            Ok(json!({
                "results": c.fuzzy_search_in(rtxn, &field, &query, distance, &filter, limit)?
            }))
        }
        Request::SearchAll { request } => {
            let Some(c) = store.collection_at(rtxn, &request.coll)? else {
                return Err(nonodb_core::Error::Query(format!(
                    "collection `{}` does not exist",
                    request.coll
                ))
                .into());
            };
            Ok(search_all_response(c.search_all_in(rtxn, &request)?))
        }
        Request::History {
            coll,
            id,
            limit,
            include_docs,
        } => {
            let key = nonodb_core::id::key_from_value(&id).ok_or(nonodb_core::Error::InvalidId)?;
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(json!({ "revisions": [] }));
            };
            Ok(json!({
                "revisions": c.history_in(rtxn, &key, limit, include_docs)?
            }))
        }
        Request::GetVersion { coll, id, version } => {
            let key = nonodb_core::id::key_from_value(&id).ok_or(nonodb_core::Error::InvalidId)?;
            let Some(c) = store.collection_at(rtxn, &coll)? else {
                return Ok(Value::Null);
            };
            let entry = c.get_version_in(rtxn, &key, version)?;
            Ok(serde_json::to_value(entry).map_err(nonodb_core::Error::from)?)
        }
        Request::ListCollections => {
            let mut collections = store.collections_in(rtxn)?;
            collections.retain(|coll| principal.can_see_collection(database, coll));
            let info: Vec<_> = store
                .collections_info_in(rtxn)?
                .into_iter()
                .filter(|item| {
                    item.get("name")
                        .and_then(Value::as_str)
                        .is_some_and(|name| collections.iter().any(|coll| coll == name))
                })
                .collect();
            Ok(json!({ "collections": collections, "collection_info": info }))
        }
        _ => Err(ApiError {
            code: "invalid_query".to_string(),
            message: "only read ops are allowed in batch".to_string(),
            details: None,
        }),
    }
}

enum FindOutput {
    Value(Value),
    Raw(Vec<Vec<u8>>),
}

async fn read_result(
    joined: tokio::task::JoinHandle<Result<Value, ApiError>>,
) -> (StatusCode, Json<ApiResponse>) {
    metrics::inc(&metrics::READ_OPS);
    match tokio::time::timeout(request_timeout(), joined).await {
        Ok(joined) => respond(flatten_join(joined)),
        Err(_) => respond(Err(ApiError::timeout())),
    }
}

async fn read_find_result(
    joined: tokio::task::JoinHandle<Result<FindOutput, ApiError>>,
) -> (StatusCode, Json<ApiResponse>) {
    metrics::inc(&metrics::READ_OPS);
    match tokio::time::timeout(request_timeout(), joined).await {
        Ok(Ok(Ok(FindOutput::Value(value)))) => respond(Ok(value)),
        Ok(Ok(Ok(FindOutput::Raw(docs)))) => respond_raw_docs(docs),
        Ok(Ok(Err(err))) => respond(Err(err)),
        Ok(Err(e)) => respond(Err(ApiError::internal(format!("join error: {e}")))),
        Err(_) => respond(Err(ApiError::timeout())),
    }
}

fn respond_raw_docs(docs: Vec<Vec<u8>>) -> (StatusCode, Json<ApiResponse>) {
    let capacity = docs.iter().map(Vec::len).sum::<usize>() + docs.len() + 2;
    let mut out = String::with_capacity(capacity);
    out.push('[');
    for (index, doc) in docs.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        match std::str::from_utf8(doc) {
            Ok(text) => out.push_str(text),
            Err(e) => {
                return respond(Err(ApiError::internal(format!(
                    "stored document is not valid UTF-8: {e}"
                ))));
            }
        }
    }
    out.push(']');
    match RawValue::from_string(out) {
        Ok(raw) => (StatusCode::OK, Json(ApiResponse::ok_raw(raw))),
        Err(e) => respond(Err(ApiError::internal(format!("invalid stored JSON: {e}")))),
    }
}

fn flatten_join(
    joined: Result<Result<Value, ApiError>, tokio::task::JoinError>,
) -> Result<Value, ApiError> {
    match joined {
        Ok(inner) => inner,
        Err(e) => Err(ApiError::internal(format!("join error: {e}"))),
    }
}

#[cfg(test)]
mod create_profile_tests {
    use super::*;

    #[test]
    fn public_default_is_columnar() {
        assert_eq!(
            resolve_create_profile(None, false, false, false).unwrap(),
            CollectionProfile::Columnar
        );
    }

    #[test]
    fn legacy_standard_is_an_alias_for_columnar() {
        for raw in ["standard", "Standard", ""] {
            assert_eq!(
                resolve_create_profile(Some(raw), false, false, false).unwrap(),
                CollectionProfile::Columnar,
                "legacy profile {raw:?} must not create a standard collection"
            );
        }
    }

    #[test]
    fn columnar_vault_and_timeseries_stay_selectable() {
        assert_eq!(
            resolve_create_profile(Some("columnar"), false, false, false).unwrap(),
            CollectionProfile::Columnar
        );
        assert_eq!(
            resolve_create_profile(Some("vault"), false, true, false).unwrap(),
            CollectionProfile::Vault
        );
        assert_eq!(
            resolve_create_profile(Some("timeseries"), false, false, true).unwrap(),
            CollectionProfile::TimeSeries
        );
        assert_eq!(
            resolve_create_profile(None, true, true, false).unwrap(),
            CollectionProfile::Vault
        );
        assert_eq!(
            resolve_create_profile(None, true, false, true).unwrap(),
            CollectionProfile::TimeSeries
        );
        assert_eq!(
            resolve_create_profile(None, true, false, false).unwrap(),
            CollectionProfile::Columnar
        );
    }

    #[test]
    fn unknown_profile_is_a_typed_error() {
        let error = resolve_create_profile(Some("legacy"), false, false, false).unwrap_err();
        assert_eq!(error.code(), "invalid_collection_profile");
    }
}

#[cfg(test)]
mod stream_error_status_tests {
    use super::*;

    fn status(code: &str) -> StatusCode {
        error_status(&ApiError {
            code: code.into(),
            message: "x".into(),
            details: None,
        })
    }

    #[test]
    fn cursor_errors_are_typed() {
        assert_eq!(
            cursor_api_error("cursor expired".into()).code,
            "cursor_expired"
        );
        assert_eq!(
            cursor_api_error("cursor not found".into()).code,
            "cursor_not_found"
        );
        assert_eq!(
            cursor_api_error("cursor is already being read".into()).code,
            "cursor_busy"
        );
    }

    #[test]
    fn consumer_protocol_errors_are_not_server_faults() {
        assert_eq!(status("stale_lease"), StatusCode::CONFLICT);
        assert_eq!(status("commit_out_of_order"), StatusCode::CONFLICT);
        assert_eq!(status("stream_truncated"), StatusCode::GONE);
        assert_eq!(status("invalid_query"), StatusCode::BAD_REQUEST);
        assert_eq!(status("cross_shard"), StatusCode::BAD_REQUEST);
        assert_eq!(status("unsupported_operation"), StatusCode::BAD_REQUEST);
        assert_eq!(status("partial_commit"), StatusCode::OK);
        assert_eq!(
            status("resource_exhausted"),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert_eq!(status("unavailable_shard"), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(status("shard_limit"), StatusCode::INSUFFICIENT_STORAGE);
        assert_eq!(status("catalog_busy"), StatusCode::CONFLICT);
        assert_eq!(status("database_busy"), StatusCode::CONFLICT);
        assert_eq!(
            status("database_compacting"),
            StatusCode::SERVICE_UNAVAILABLE
        );
        // Unknown codes stay server faults.
        assert_eq!(status("weird"), StatusCode::INTERNAL_SERVER_ERROR);
    }
}

pub(crate) fn error_status(err: &ApiError) -> StatusCode {
    match err.code.as_str() {
        "duplicate_key"
        | "invalid_id"
        | "invalid_query"
        | "cross_shard"
        | "unsupported_operation"
        | "invalid_sql"
        | "invalid_json"
        | "invalid_collection"
        | "cursor_not_resumable"
        | "cursor_expired"
        | "vault_key_required"
        | "vault_key_unexpected"
        | "invalid_vault_key"
        | "tenant_mismatch"
        | "unsupported_encrypted_operation"
        | "encrypted_field_not_searchable"
        | "invalid_encryption_policy"
        | "invalid_encrypted_value"
        | "decryption_failed"
        | "not_a_vault_collection"
        | "invalid_vault_filter"
        | "invalid_vault_document"
        | "vault_profile_immutable"
        | "invalid_collection_profile" => StatusCode::BAD_REQUEST,
        "not_found" => StatusCode::NOT_FOUND,
        // Expected consumer-protocol outcomes, not server faults.
        "stale_lease" | "commit_out_of_order" | "stream_paused" => StatusCode::CONFLICT,
        "stream_truncated" => StatusCode::GONE,
        "catalog_busy" | "catalog_stale" | "collection_exists" => StatusCode::CONFLICT,
        "partial_commit" => StatusCode::OK,
        "unavailable_shard" => StatusCode::SERVICE_UNAVAILABLE,
        "shard_limit" => StatusCode::INSUFFICIENT_STORAGE,
        "database_limit" => StatusCode::SERVICE_UNAVAILABLE,
        "database_busy" => StatusCode::CONFLICT,
        "database_compacting" => StatusCode::SERVICE_UNAVAILABLE,
        "wal_full" | "quota_exceeded" => StatusCode::INSUFFICIENT_STORAGE,
        "storage_full" => StatusCode::INSUFFICIENT_STORAGE,
        "unsafe_durability_disabled" => StatusCode::BAD_REQUEST,
        "unauthorized" => StatusCode::UNAUTHORIZED,
        "forbidden" | "read_only" => StatusCode::FORBIDDEN,
        "rate_limited" => StatusCode::TOO_MANY_REQUESTS,
        "document_too_large" => StatusCode::PAYLOAD_TOO_LARGE,
        "result_too_large" => StatusCode::PAYLOAD_TOO_LARGE,
        "resource_exhausted" => StatusCode::UNPROCESSABLE_ENTITY,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn respond(res: Result<Value, ApiError>) -> (StatusCode, Json<ApiResponse>) {
    match res {
        Ok(value) => (StatusCode::OK, Json(ApiResponse::ok(value))),
        Err(err) => {
            metrics::inc(&metrics::ERRORS);
            (error_status(&err), Json(ApiResponse::err(err)))
        }
    }
}

#[cfg(unix)]
fn peer_allowed(stream: &tokio::net::UnixStream) -> bool {
    static ALLOWED: std::sync::OnceLock<Option<(Vec<u32>, Vec<u32>)>> = std::sync::OnceLock::new();
    let allowed = ALLOWED.get_or_init(|| {
        let uids = parse_ids("NONODB_ALLOWED_UIDS");
        let gids = parse_ids("NONODB_ALLOWED_GIDS");
        (!uids.is_empty() || !gids.is_empty()).then_some((uids, gids))
    });
    let Some((uids, gids)) = allowed else {
        return true;
    };
    let Ok(cred) = stream.peer_cred() else {
        return false;
    };
    let uid = cred.uid();
    let gid = cred.gid();
    uids.contains(&uid) || gids.contains(&gid)
}

#[cfg(unix)]
fn parse_ids(name: &str) -> Vec<u32> {
    std::env::var(name)
        .ok()
        .map(|raw| {
            raw.split(',')
                .filter_map(|s| s.trim().parse::<u32>().ok())
                .collect()
        })
        .unwrap_or_default()
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let term = async {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut sig) = signal(SignalKind::terminate()) {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let term = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = term => {},
    }
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;
    use std::time::Instant;

    #[tokio::test]
    async fn drain_waits_for_inflight_connections() {
        let mut connections = JoinSet::new();
        connections.spawn(async {
            tokio::time::sleep(Duration::from_millis(25)).await;
        });
        let started = Instant::now();
        drain_connections(connections, Duration::from_secs(1), "test").await;
        assert!(started.elapsed() >= Duration::from_millis(20));
    }

    #[tokio::test]
    async fn drain_aborts_after_timeout() {
        let mut connections = JoinSet::new();
        connections.spawn(std::future::pending::<()>());
        let started = Instant::now();
        drain_connections(connections, Duration::from_millis(25), "test").await;
        assert!(started.elapsed() < Duration::from_secs(1));
    }
}

#[cfg(test)]
mod shard_position_tests {
    use super::*;
    use nonodb_core::shard::{ShardOptions, ShardedCollection};
    use serde_json::json;

    fn state() -> cursor::State {
        cursor::State::new(
            "owner".to_string(),
            "default".to_string(),
            cursor::Kind::Find {
                coll: "docs".to_string(),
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
            Some(10),
        )
    }

    #[test]
    fn record_shard_positions_keys_object_id_ids_and_keeps_visible_ids() {
        let root = tempfile::tempdir().unwrap();
        let sharded = ShardedCollection::create(
            root.path(),
            "docs",
            ShardOptions {
                shards: 2,
                map_size: 32 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let oid = json!({"$oid": "64b64c0000000000000000aa"});
        let mut oid_state = state();
        record_shard_positions(&mut oid_state, &sharded, &[json!({"_id": oid.clone()})]);
        let oid_key = nonodb_core::id::key_from_value(&oid).unwrap();
        let oid_shard = sharded.shard_for(&oid_key).to_string();
        assert_eq!(oid_state.shard_positions.get(&oid_shard), Some(&oid));

        let token = oid_state.resume_token(7);
        assert!(
            !token.contains("10ffff") && !token.contains("oid:"),
            "{token}"
        );
        let raw: cursor::ResumeToken = serde_json::from_str(&token).unwrap();
        assert_eq!(raw.shard_positions.get(&oid_shard), Some(&oid));

        let mut string_state = state();
        record_shard_positions(&mut string_state, &sharded, &[json!({"_id": "str"})]);
        let string_shard = sharded.shard_for("str").to_string();
        assert_eq!(
            string_state.shard_positions.get(&string_shard),
            Some(&json!("str"))
        );
    }
}
