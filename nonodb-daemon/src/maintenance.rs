//! Background maintenance worker.
//!
//! The worker never opens its own LMDB write transaction. TTL expiry, history
//! pruning, and auto-index builds are submitted to the single writer thread so
//! the daemon remains the only LMDB writer.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use nonodb_core::store::CompactReport;
use nonodb_core::{ttl, Store};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::oneshot;

use crate::auto_index::AutoIndexer;
use crate::metrics;
use crate::protocol::{ApiError, ExpireEntry, WriteReq};
use crate::writer::WriteJob;

const HISTORY_PRUNE_INTERVAL: Duration = Duration::from_secs(30);
const HISTORY_PRUNE_LIMIT: usize = 1000;
const SUBSCRIPTION_PRUNE_INTERVAL: Duration = Duration::from_secs(60);
/// Marker written when deleted time-series pages exceed the compaction threshold.
/// The actual file swap happens before the environment is opened on the next
/// startup, so no live connection is interrupted. The constant lives in core so
/// `Store::open` can refuse to initialize an empty database when the marker
/// survives without `data.mdb`.
pub use nonodb_core::store::COMPACT_REQUEST_FILE;

/// Persistent state of a pending compaction request.
///
/// Fields are additive: older markers containing only `requested_at_ms` and
/// `data_bytes` parse with zero attempts and retry immediately. Attempts and
/// the next retry time are persisted *before* starting the copy so a process
/// OOM-killed mid-compaction cannot spin in a tight restart loop.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CompactionMarker {
    #[serde(default)]
    pub requested_at_ms: u64,
    #[serde(default)]
    pub data_bytes: u64,
    #[serde(default)]
    pub attempts: u32,
    #[serde(default)]
    pub next_retry_ms: u64,
    #[serde(default)]
    pub last_error: Option<String>,
}

static COMPACTION_WORKER_SUPPORTED: AtomicBool = AtomicBool::new(false);

/// Enables the daemon's self-exec compaction worker. Set by `main` after it
/// verified the hidden worker mode is handled before runtime startup.
pub fn enable_compaction_worker() {
    COMPACTION_WORKER_SUPPORTED.store(true, Ordering::Relaxed);
}

fn compaction_worker_enabled() -> bool {
    !std::env::var("NONODB_TS_COMPACT_WORKER")
        .ok()
        .is_some_and(|value| matches!(value.trim(), "0" | "false" | "no" | "off"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CompactionPolicy {
    max_attempts: u32,
    backoff_base_secs: u64,
    backoff_max_secs: u64,
}

impl CompactionPolicy {
    fn from_env() -> Self {
        let backoff_base_secs = env_u64("NONODB_TS_COMPACT_BACKOFF_SECS", 60);
        Self {
            max_attempts: env_u64("NONODB_TS_COMPACT_MAX_ATTEMPTS", 5).min(u32::MAX as u64) as u32,
            backoff_base_secs,
            backoff_max_secs: env_u64("NONODB_TS_COMPACT_BACKOFF_MAX_SECS", 3600)
                .max(backoff_base_secs),
        }
    }

    fn backoff_ms(&self, attempt: u32) -> u64 {
        if self.backoff_base_secs == 0 {
            return 0;
        }
        let shift = attempt.saturating_sub(1).min(20);
        let multiplier = 1u64 << shift;
        self.backoff_base_secs
            .saturating_mul(multiplier)
            .min(self.backoff_max_secs)
            .saturating_mul(1000)
    }

    fn skip_reason(&self, marker: &CompactionMarker, now_ms: u64) -> Option<String> {
        if self.max_attempts > 0 && marker.attempts >= self.max_attempts {
            return Some(format!(
                "attempt limit reached ({}/{}, max=0 disables the limit); raise NONODB_TS_COMPACT_MAX_ATTEMPTS or remove the marker after fixing the cause",
                marker.attempts, self.max_attempts
            ));
        }
        if marker.next_retry_ms > now_ms {
            return Some(format!(
                "backoff until {} (now {now_ms})",
                marker.next_retry_ms
            ));
        }
        None
    }
}

fn compact_max_attempts() -> u32 {
    CompactionPolicy::from_env().max_attempts
}

fn compaction_backoff_ms(attempt: u32) -> u64 {
    CompactionPolicy::from_env().backoff_ms(attempt)
}

const STALE_MARKER_TMP_AGE: Duration = Duration::from_secs(300);

/// Identity of this process instance: pid plus the time this process first
/// touched compaction state. A recycled pid produces a different suffix, so a
/// leftover temporary file from the old process is still recognised as stale.
fn process_identity() -> String {
    static START_MS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    let start = *START_MS.get_or_init(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or(0)
    });
    format!("{}.{start}", std::process::id())
}

fn cleanup_stale_marker_tmps(path: &Path) {
    let Ok(entries) = std::fs::read_dir(path) else {
        return;
    };
    let current = process_identity();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(rest) = name.strip_prefix(nonodb_core::store::COMPACT_REQUEST_TMP_PREFIX) else {
            continue;
        };
        // Remove temporary markers left by another process instance (dead pid
        // or recycled pid), or even our own leftovers old enough that no
        // in-flight rename can still own them.
        let owned_by_current = rest
            .strip_prefix(&current)
            .is_some_and(|tail| tail.starts_with('.'));
        let stale_by_age = entry
            .metadata()
            .ok()
            .and_then(|meta| meta.modified().ok())
            .and_then(|modified| modified.elapsed().ok())
            .is_some_and(|age| age >= STALE_MARKER_TMP_AGE);
        if !owned_by_current || stale_by_age {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

fn read_compaction_marker(path: &Path) -> CompactionMarker {
    cleanup_stale_marker_tmps(path);
    let marker = path.join(COMPACT_REQUEST_FILE);
    match std::fs::read(&marker) {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|_| CompactionMarker {
            data_bytes: data_file_bytes(path).unwrap_or(0),
            ..Default::default()
        }),
        Err(_) => CompactionMarker {
            data_bytes: data_file_bytes(path).unwrap_or(0),
            ..Default::default()
        },
    }
}

fn sync_directory(path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        let dir = std::fs::File::open(path).map_err(|e| e.to_string())?;
        dir.sync_all().map_err(|e| e.to_string())?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

static MARKER_TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn write_compaction_marker(path: &Path, marker: &CompactionMarker) -> Result<(), String> {
    cleanup_stale_marker_tmps(path);
    let marker_path = path.join(COMPACT_REQUEST_FILE);
    let sequence = MARKER_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = path.join(format!(
        "{}{}.{}",
        nonodb_core::store::COMPACT_REQUEST_TMP_PREFIX,
        process_identity(),
        sequence
    ));
    let payload = format!(
        "{}
",
        serde_json::to_string(marker).map_err(|e| e.to_string())?
    );
    let mut file = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
    file.write_all(payload.as_bytes())
        .map_err(|e| e.to_string())?;
    file.sync_all().map_err(|e| e.to_string())?;
    drop(file);
    std::fs::rename(&tmp, &marker_path).map_err(|e| e.to_string())?;
    sync_directory(path)?;
    Ok(())
}

fn compaction_skip_reason(marker: &CompactionMarker, now_ms: u64) -> Option<String> {
    CompactionPolicy::from_env().skip_reason(marker, now_ms)
}

/// Returns why a pending compaction marker is currently deferred, if any.
/// Used by the online compactor to avoid taking an idle database offline while
/// a failed compaction is in backoff or has hit its attempt limit.
pub fn compaction_backoff_reason(path: &Path) -> Option<String> {
    let marker = path.join(COMPACT_REQUEST_FILE);
    if !marker.is_file() {
        return None;
    }
    let state = read_compaction_marker(path);
    compaction_skip_reason(&state, ttl::now_ms())
}

/// True when the pending compaction marker reached `NONODB_TS_COMPACT_MAX_ATTEMPTS`.
pub fn compaction_attempt_limit_reached(path: &Path) -> bool {
    let marker = path.join(COMPACT_REQUEST_FILE);
    if !marker.is_file() {
        return false;
    }
    let state = read_compaction_marker(path);
    let max = compact_max_attempts();
    max > 0 && state.attempts >= max
}

#[derive(Debug, Clone)]
struct Config {
    interval: Duration,
    ttl_interval: Duration,
    ttl_limit: usize,
    ts_retention_interval: Duration,
    ts_compact_threshold: u64,
    graph_rebuild_limit: usize,
    columnar_interval: Duration,
    sharded_compaction: ShardedCompactionConfig,
    auto_shard: crate::sharding::AutoShardGrowConfig,
}

/// Thresholds for automatic compaction of sharded columnar collections.
/// Defaults keep small active tails in staging but finalize a migrated
/// collection whose rows are still mostly raw staging buckets.
#[derive(Debug, Clone)]
struct ShardedCompactionConfig {
    min_open_bytes: u64,
    min_dirty_rows: u64,
    /// Minimum age before an unreferenced `.seg` file is unlinked online. A
    /// reader with an older LMDB snapshot may still name the old registry.
    segment_gc_grace: Duration,
}

impl ShardedCompactionConfig {
    fn from_env() -> Self {
        Self {
            min_open_bytes: env_u64("NONODB_COLUMNAR_SHARDED_MIN_OPEN_BYTES", 1024 * 1024),
            min_dirty_rows: env_u64("NONODB_COLUMNAR_SHARDED_MIN_DIRTY_ROWS", 1024),
            segment_gc_grace: Duration::from_secs(env_u64(
                "NONODB_COLUMNAR_SEGMENT_GC_GRACE_SECS",
                3600,
            )),
        }
    }
}

impl Config {
    fn from_env() -> Self {
        Self {
            interval: Duration::from_millis(env_u64("NONODB_MAINTENANCE_INTERVAL_MS", 1000).max(1)),
            ttl_interval: Duration::from_secs(env_u64("NONODB_TTL_SWEEP_INTERVAL", 5).max(1)),
            ttl_limit: env_usize("NONODB_TTL_SWEEP_LIMIT", 256).clamp(1, 10_000),
            ts_retention_interval: Duration::from_secs(env_u64(
                "NONODB_TS_RETENTION_INTERVAL_SECS",
                60,
            )),
            ts_compact_threshold: env_u64("NONODB_TS_COMPACT_THRESHOLD_MB", 256)
                .saturating_mul(1024 * 1024),
            graph_rebuild_limit: env_usize("NONODB_GRAPH_REBUILD_CHUNK", 1000).clamp(1, 10_000),
            columnar_interval: Duration::from_secs(
                env_u64("NONODB_COLUMNAR_MAINTENANCE_INTERVAL_SECS", 60).max(1),
            ),
            sharded_compaction: ShardedCompactionConfig::from_env(),
            auto_shard: crate::sharding::AutoShardGrowConfig::from_env(),
        }
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

pub fn start(
    store: Arc<Store>,
    write_tx: mpsc::Sender<WriteJob>,
    auto_index: Arc<AutoIndexer>,
    path: PathBuf,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> std::thread::JoinHandle<()> {
    let config = Config::from_env();
    std::thread::Builder::new()
        .name("nonodb-maintenance".into())
        .spawn(move || run(store, write_tx, auto_index, path, config, stop))
        .expect("failed to start maintenance worker")
}

fn run(
    store: Arc<Store>,
    write_tx: mpsc::Sender<WriteJob>,
    auto_index: Arc<AutoIndexer>,
    path: PathBuf,
    config: Config,
    stop: Arc<std::sync::atomic::AtomicBool>,
) {
    // Sweep once shortly after startup, then at the configured cadence.
    let mut last_ttl: Option<Instant> = None;
    let mut last_prune: Option<Instant> = None;
    let mut last_subscription_prune: Option<Instant> = None;
    let mut last_ts_retention: Option<Instant> = None;
    let mut ts_deletions_seen = false;
    let mut last_graph_rebuild: Option<Instant> = None;
    let mut last_columnar: Option<Instant> = None;
    let mut sharded_compaction_cursor = 0usize;
    let mut root_compaction_cursor = 0usize;
    let mut last_auto_shard: Option<Instant> = None;

    loop {
        let deadline = Instant::now() + config.interval;
        while Instant::now() < deadline {
            if stop.load(std::sync::atomic::Ordering::Relaxed) {
                return;
            }
            std::thread::sleep(
                Duration::from_millis(100).min(deadline.saturating_duration_since(Instant::now())),
            );
        }
        if stop.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        if !crate::replicator::writable() {
            // Replicas receive TTL deletes and metadata from the primary. Local
            // maintenance writes would be rejected by the read-only writer.
            continue;
        }

        if last_ttl.is_none_or(|at| at.elapsed() >= config.ttl_interval) {
            last_ttl = Some(Instant::now());
            if let Err(e) = sweep_ttl(&store, &write_tx, config.ttl_limit) {
                metrics::inc(&metrics::TTL_SWEEP_ERRORS);
                tracing::warn!(?e, "TTL sweep failed");
            }
            if let Err(e) = sweep_sharded_ttl(&store, config.ttl_limit) {
                metrics::inc(&metrics::TTL_SWEEP_ERRORS);
                tracing::warn!(?e, "sharded TTL sweep failed");
            }
        }

        if last_prune.is_none_or(|at| at.elapsed() >= HISTORY_PRUNE_INTERVAL) {
            last_prune = Some(Instant::now());
            if let Err(e) = submit(
                &write_tx,
                WriteReq::PruneHistory {
                    limit: HISTORY_PRUNE_LIMIT,
                },
                false,
            ) {
                tracing::warn!(?e, "history pruning failed");
            }
        }

        if last_subscription_prune.is_none_or(|at| at.elapsed() >= SUBSCRIPTION_PRUNE_INTERVAL) {
            last_subscription_prune = Some(Instant::now());
            if let Err(e) = submit(&write_tx, WriteReq::PruneSubscriptions, false) {
                tracing::warn!(?e, "subscription pruning failed");
            }
        }

        if !config.ts_retention_interval.is_zero()
            && last_ts_retention.is_none_or(|at| at.elapsed() >= config.ts_retention_interval)
        {
            last_ts_retention = Some(Instant::now());
            match sweep_timeseries_retention(&store, &write_tx) {
                Ok(changed) => ts_deletions_seen |= changed,
                Err(e) => {
                    metrics::inc(&metrics::TS_RETENTION_ERRORS);
                    tracing::warn!(?e, "time-series retention failed");
                }
            }
            if config.ts_compact_threshold > 0 && ts_deletions_seen {
                if let Some(bytes) = data_file_bytes(&path) {
                    if should_request_compaction(bytes, config.ts_compact_threshold, true) {
                        if let Err(e) = request_compaction(&path) {
                            tracing::warn!(?e, "time-series compaction request failed");
                        }
                    }
                }
            }
        }
        if last_graph_rebuild.is_none_or(|at| at.elapsed() >= config.interval) {
            last_graph_rebuild = Some(Instant::now());
            if let Err(e) = step_graph_rebuilds(&store, &write_tx, config.graph_rebuild_limit) {
                tracing::warn!(?e, "graph rebuild step failed");
            }
            if let Err(e) = step_sharded_graph_rebuilds(&store, config.graph_rebuild_limit) {
                tracing::warn!(error = %e, "sharded graph rebuild step failed");
            }
        }

        if last_columnar.is_none_or(|at| at.elapsed() >= config.columnar_interval) {
            last_columnar = Some(Instant::now());
            if let Err(e) = maintain_columnar(
                &store,
                &write_tx,
                &config.sharded_compaction,
                &mut sharded_compaction_cursor,
                &mut root_compaction_cursor,
            ) {
                tracing::warn!(?e, "columnar maintenance failed");
            }
        }

        if last_auto_shard.is_none_or(|at| at.elapsed() >= config.auto_shard.interval) {
            last_auto_shard = Some(Instant::now());
            match crate::sharding::auto_grow_step(&store, &config.auto_shard) {
                Ok(Some(outcome)) => tracing::info!(
                    collection = %outcome.collection,
                    action = outcome.action,
                    shards_before = outcome.shards_before,
                    shards_after = outcome.shards_after,
                    reason = %outcome.reason,
                    "automatic shard growth step completed"
                ),
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(error = %error.message, "automatic shard growth step failed");
                }
            }
        }

        auto_index.tick_due();
    }
}

/// Compacts at most one columnar collection per tick: first an eligible
/// sharded collection (the default profile), otherwise one root-store columnar
/// collection. The writer channel is the bounded backpressure point: while a
/// maintenance job is in flight the worker blocks and does not enqueue more
/// jobs.
fn maintain_columnar(
    store: &Store,
    write_tx: &mpsc::Sender<WriteJob>,
    config: &ShardedCompactionConfig,
    sharded_cursor: &mut usize,
    root_cursor: &mut usize,
) -> Result<(), String> {
    // Leave the writer queue free for foreground requests.
    if metrics::QUEUE_LEN.load(std::sync::atomic::Ordering::Relaxed) > 32 {
        return Ok(());
    }
    if maintain_sharded_columnar(store, config, sharded_cursor)?.is_some() {
        return Ok(());
    }
    let names = store.collections().map_err(|e| e.to_string())?;
    if names.is_empty() {
        *root_cursor = 0;
        return Ok(());
    }
    let start = (*root_cursor).min(names.len() - 1);
    for offset in 0..names.len() {
        let index = (start + offset) % names.len();
        let name = &names[index];
        let Some(stats) = store.columnar_stats(name).map_err(|e| e.to_string())? else {
            continue;
        };
        if let Err(error) = store.gc_columnar_segments_older_than(name, config.segment_gc_grace) {
            tracing::debug!(coll = %name, %error, "root columnar segment GC skipped");
        }
        let threshold = store
            .columnar_settings(name)
            .map_err(|e| e.to_string())?
            .map_or(
                nonodb_core::columnar::DEFAULT_RAW_ROW_THRESHOLD_BYTES,
                |settings| settings.raw_row_threshold_bytes,
            );
        let raw_eligible_bytes = if stats.raw_rows > 0 {
            if threshold == 0 {
                stats.raw_bytes
            } else {
                store
                    .columnar_raw_eligible_bytes(name, threshold)
                    .map_err(|e| e.to_string())?
            }
        } else {
            0
        };
        let overlays = store
            .columnar_overlay_count(name)
            .map_err(|e| e.to_string())?;
        if !compaction_due(
            &ColumnarCompactionUsage {
                rows: stats.rows,
                data_bytes: stats.data_bytes,
                open_bytes: stats.open_bytes,
                raw_bytes: stats.raw_bytes,
                raw_eligible_bytes,
                deletes: stats.deletes,
                overlays,
            },
            config,
        ) {
            continue;
        }
        *root_cursor = (index + 1) % names.len();
        submit(
            write_tx,
            WriteReq::MaintainColumnar { coll: name.clone() },
            true,
        )?;
        // One collection per tick keeps each maintenance transaction bounded.
        return Ok(());
    }
    Ok(())
}

struct ColumnarCompactionUsage {
    rows: u64,
    data_bytes: u64,
    open_bytes: u64,
    raw_bytes: u64,
    raw_eligible_bytes: u64,
    deletes: u64,
    overlays: u64,
}

fn compaction_due(usage: &ColumnarCompactionUsage, config: &ShardedCompactionConfig) -> bool {
    // Adaptive raw rows that still meet the current threshold are a final
    // layout, not staging; subtract only pinned raw bytes so a collection
    // holding a default 40 KiB raw row is not rewritten every tick. Raw rows
    // below the current threshold (or all raw rows when the threshold is 0)
    // are one-shot migration staging and must trigger compaction once.
    let pinned_raw_bytes = usage.raw_bytes.saturating_sub(usage.raw_eligible_bytes);
    let staging_bytes = usage.open_bytes.saturating_sub(pinned_raw_bytes);
    let staging = staging_bytes > 0
        && (staging_bytes >= config.min_open_bytes
            || staging_bytes.saturating_mul(4) >= usage.data_bytes);
    let raw_migration = usage.raw_eligible_bytes > 0;
    let dirty = usage.deletes.saturating_add(usage.overlays);
    let churn = dirty > 0
        && (usage.rows == 0
            || dirty >= config.min_dirty_rows
            || dirty.saturating_mul(10) >= usage.rows);
    raw_migration || staging || churn
}

/// True when the collection's accumulation of staging/open bytes or dirty rows
/// (tombstones plus update overlays) justifies a full rewrite.
fn sharded_compaction_due(
    stats: &nonodb_core::shard::ShardedCompactionStats,
    config: &ShardedCompactionConfig,
) -> bool {
    if stats.shards == 0 {
        return false;
    }
    compaction_due(
        &ColumnarCompactionUsage {
            rows: stats.rows,
            data_bytes: stats.data_bytes,
            open_bytes: stats.open_bytes,
            raw_bytes: stats.raw_bytes,
            raw_eligible_bytes: stats.raw_eligible_bytes,
            deletes: stats.deletes,
            overlays: stats.overlays,
        },
        config,
    )
}

/// Runs one compaction pass over a single eligible sharded collection, rotating
/// the starting point so no collection is starved. Open or shard failures are
/// logged and skipped because the maintenance tick must not fail foreground
/// serving. Compaction/GC opens fresh shard handles, so the daemon's cached
/// handle is invalidated after the pass to avoid serving its pre-compaction
/// caches.
fn maintain_sharded_columnar(
    store: &Store,
    config: &ShardedCompactionConfig,
    cursor: &mut usize,
) -> Result<Option<String>, String> {
    let names = store.sharded_names().map_err(|e| e.to_string())?;
    if names.is_empty() {
        *cursor = 0;
        return Ok(None);
    }
    let start = (*cursor).min(names.len() - 1);
    for offset in 0..names.len() {
        let index = (start + offset) % names.len();
        let name = &names[index];
        let collection =
            match nonodb_core::shard::ShardedCollection::open_shared(store.env().path(), name) {
                Ok(collection) => collection,
                Err(error) => {
                    tracing::debug!(
                        coll = %name,
                        error = %error,
                        "columnar maintenance skipped an unavailable sharded collection"
                    );
                    continue;
                }
            };
        if collection.catalog().is_native_timeseries() || collection.catalog().is_field_vault() {
            continue;
        }
        match collection.gc_segment_files_older_than(config.segment_gc_grace) {
            Ok(dropped) if dropped > 0 => {
                crate::sharding::invalidate_cached(store.env().path(), name);
            }
            Ok(_) => {}
            Err(error) => {
                tracing::debug!(
                    collection = %name,
                    error = %error,
                    "sharded columnar segment GC skipped"
                );
            }
        }
        let stats = match collection.compaction_stats() {
            Ok(stats) => stats,
            Err(error) => {
                tracing::warn!(
                    coll = %name,
                    error = %error,
                    "columnar maintenance could not read sharded collection stats"
                );
                continue;
            }
        };
        if !sharded_compaction_due(&stats, config) {
            continue;
        }
        *cursor = (index + 1) % names.len();
        let compacted = collection.compact();
        // Compaction ran through this fresh handle; evict the daemon's cached
        // handle even on a partial failure so readers reopen a fresh view.
        crate::sharding::invalidate_cached(store.env().path(), name);
        match compacted {
            Ok(rows) => {
                match collection.gc_segment_files_older_than(config.segment_gc_grace) {
                    Ok(dropped) if dropped > 0 => {
                        crate::sharding::invalidate_cached(store.env().path(), name);
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(
                            collection = %name,
                            error = %error,
                            "sharded columnar segment GC after compact failed"
                        );
                    }
                }
                tracing::info!(
                    collection = %name,
                    rows,
                    open_bytes = stats.open_bytes,
                    raw_bytes = stats.raw_bytes,
                    raw_eligible_bytes = stats.raw_eligible_bytes,
                    raw_rows = stats.raw_rows,
                    deletes = stats.deletes,
                    overlays = stats.overlays,
                    "automatic sharded columnar compaction completed"
                );
                return Ok(Some(name.clone()));
            }
            Err(error) => {
                tracing::warn!(
                    collection = %name,
                    error = %error,
                    "automatic sharded columnar compaction skipped"
                );
                return Ok(None);
            }
        }
    }
    Ok(None)
}

/// Runs one automatic time-series retention pass over every collection that
/// configured `expireAfterSeconds`. Returns true when at least one deleted row
/// was observed, which is the signal for offline compaction accounting.
fn sweep_timeseries_retention(
    store: &Store,
    write_tx: &mpsc::Sender<WriteJob>,
) -> Result<bool, String> {
    let now = ttl::now_ms() as i64;
    let mut changed = false;
    let mut collections = 0u64;
    let mut rows = 0u64;
    let mut deleted_rows = 0u64;
    let mut buckets = 0u64;
    let mut encoded_bytes = 0u64;
    let mut raw_bytes = 0u64;
    for name in store.collections().map_err(|e| e.to_string())? {
        let Some(settings) = store
            .timeseries_settings(&name)
            .map_err(|e| e.to_string())?
        else {
            continue;
        };
        collections += 1;
        if let Some(expire) = settings.expire_after_seconds.filter(|value| *value > 0) {
            let before_ms = now.saturating_sub((expire as i64).saturating_mul(1000));
            metrics::inc(&metrics::TS_RETENTION_RUNS);
            let value = submit(
                write_tx,
                WriteReq::RetainTimeSeries {
                    coll: name.clone(),
                    before_ms,
                },
                false,
            )?;
            if let Some(report) = value.get("report") {
                let dropped = report
                    .get("dropped_buckets")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let boundary = report
                    .get("tombstoned_buckets")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let dropped_rows = report
                    .get("dropped_rows")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                metrics::add(&metrics::TS_RETENTION_DROPPED_BUCKETS, dropped);
                metrics::add(&metrics::TS_RETENTION_BOUNDARY_BUCKETS, boundary);
                changed |= dropped > 0 || boundary > 0 || dropped_rows > 0;
            }
        }
        // Read stats after retention so the gauges reflect the post-pass state.
        if let Some(stats) = store.timeseries_stats(&name).map_err(|e| e.to_string())? {
            rows += stats.rows;
            deleted_rows += stats.deleted_rows;
            buckets += stats.buckets;
            encoded_bytes += stats.encoded_bytes;
            raw_bytes += stats.raw_bytes;
            if stats.deleted_rows > 0 {
                changed = true;
            }
        }
    }
    metrics::set(&metrics::TS_COLLECTIONS, collections);
    metrics::set(&metrics::TS_ROWS, rows);
    metrics::set(&metrics::TS_DELETED_ROWS, deleted_rows);
    metrics::set(&metrics::TS_BUCKETS, buckets);
    metrics::set(&metrics::TS_ENCODED_BYTES, encoded_bytes);
    metrics::set(&metrics::TS_RAW_BYTES, raw_bytes);
    Ok(changed)
}

fn data_file_bytes(path: &Path) -> Option<u64> {
    std::fs::metadata(path.join("data.mdb"))
        .ok()
        .map(|meta| meta.len())
}

fn should_request_compaction(file_bytes: u64, threshold: u64, deletions_seen: bool) -> bool {
    deletions_seen && threshold > 0 && file_bytes >= threshold
}

/// Writes the offline-compaction marker consumed by the next startup.
fn request_compaction(path: &Path) -> Result<(), String> {
    let marker = path.join(COMPACT_REQUEST_FILE);
    if marker.exists() {
        // Refresh the request observation without touching attempts/backoff:
        // a pending retry schedule stays in force while new deletions are
        // recorded for the operator.
        let mut state = read_compaction_marker(path);
        state.requested_at_ms = ttl::now_ms();
        state.data_bytes = data_file_bytes(path).unwrap_or(state.data_bytes);
        write_compaction_marker(path, &state)?;
        return Ok(());
    }
    write_compaction_marker(
        path,
        &CompactionMarker {
            requested_at_ms: ttl::now_ms(),
            data_bytes: data_file_bytes(path).unwrap_or(0),
            ..Default::default()
        },
    )?;
    metrics::inc(&metrics::TS_COMPACTION_REQUESTS);
    tracing::warn!(
        path = %path.display(),
        "time-series deletions exceeded the compaction threshold; data.mdb will be compacted when the database is idle or on next startup"
    );
    Ok(())
}

enum WorkerRunError {
    /// The worker binary could not be started; callers may run in-process.
    Spawn(String),
    /// The directory compaction lock is held by another owner; not a failed attempt.
    Busy(String),
    /// The worker ran and failed (including SIGKILL/OOM termination).
    Failed(String),
}

/// Distinguishes lock contention from a real compaction failure so a busy
/// database does not burn the durable attempt budget.
enum CompactionRunError {
    LockBusy(String),
    Failed(String),
}

fn describe_exit(status: &ExitStatus) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            if signal == 9 {
                return "terminated by SIGKILL (OOM killer or external kill)".into();
            }
            return format!("terminated by signal {signal}");
        }
    }
    status
        .code()
        .map(|code| format!("exit code {code}"))
        .unwrap_or_else(|| "unknown status".into())
}

/// Runs compaction in a short-lived child process when the daemon supports the
/// hidden worker mode. A cgroup OOM kill then kills only the worker; the parent
/// keeps the original `data.mdb` and reports the failure instead of restarting
/// while holding the database open. The worker inherits the same page-cache
/// pacing in `compact_data_dir`, so even the worker stays memory bounded.
fn run_compaction_worker(path: &Path) -> Result<CompactReport, WorkerRunError> {
    let exe = std::env::current_exe()
        .map_err(|error| WorkerRunError::Spawn(format!("resolve current executable: {error}")))?;
    let before_bytes = data_file_bytes(path).unwrap_or(0);
    let token = format!("{}-{}", std::process::id(), ttl::now_ms());
    let output = Command::new(&exe)
        .env("NONODB_COMPACT_WORKER_DIR", path)
        .env("NONODB_COMPACT_WORKER_TOKEN", token)
        .env(
            "NONODB_COMPACT_WORKER_PARENT_PID",
            std::process::id().to_string(),
        )
        .stdin(Stdio::null())
        .output()
        .map_err(|error| WorkerRunError::Spawn(format!("spawn {}: {error}", exe.display())))?;
    if output.status.success() {
        let after_bytes = data_file_bytes(path).unwrap_or(0);
        return Ok(CompactReport {
            before_bytes,
            after_bytes,
        });
    }
    // Exit code 3 is reserved by the hidden worker mode for lock contention.
    let busy = output.status.code() == Some(3);
    let mut message = format!(
        "compaction worker failed ({})",
        describe_exit(&output.status)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stderr = stderr.trim();
    if !stderr.is_empty() {
        message.push_str(": ");
        message.push_str(stderr);
    }
    if busy {
        Err(WorkerRunError::Busy(message))
    } else {
        Err(WorkerRunError::Failed(message))
    }
}

fn run_compaction(path: &Path) -> Result<CompactReport, CompactionRunError> {
    if COMPACTION_WORKER_SUPPORTED.load(Ordering::Relaxed) && compaction_worker_enabled() {
        match run_compaction_worker(path) {
            Ok(report) => return Ok(report),
            Err(WorkerRunError::Busy(message)) => {
                return Err(CompactionRunError::LockBusy(message))
            }
            Err(WorkerRunError::Failed(message)) => {
                return Err(CompactionRunError::Failed(message))
            }
            Err(WorkerRunError::Spawn(error)) => {
                tracing::warn!(
                    path = %path.display(),
                    error = %error,
                    "cannot start compaction worker; falling back to in-process page-cache-paced compaction"
                );
            }
        }
    }
    match nonodb_core::store::compact_data_dir(path) {
        Ok(report) => Ok(report),
        Err(error @ nonodb_core::Error::CompactionLockBusy { .. }) => {
            Err(CompactionRunError::LockBusy(error.to_string()))
        }
        Err(error) => Err(CompactionRunError::Failed(error.to_string())),
    }
}

/// Compacts a database directory before it is opened when the previous run left
/// a compaction request. Safe by construction: no environment is open and the
/// caller has not started the writer or listeners yet.
///
/// Attempts and exponential backoff are durably recorded in the marker before
/// the copy starts. A failed or OOM-killed compaction leaves the original
/// `data.mdb` (or its verified backup) in place, keeps the marker, and returns
/// an error; callers log it and continue starting rather than looping.
pub fn compact_if_requested(path: &Path) -> Result<Option<CompactReport>, String> {
    compact_if_requested_inner(path, None)
}

fn compact_if_requested_inner(
    path: &Path,
    failpoint: Option<&str>,
) -> Result<Option<CompactReport>, String> {
    let marker_path = path.join(COMPACT_REQUEST_FILE);
    if !marker_path.is_file() {
        return Ok(None);
    }
    // Recover an interrupted swap before reading/working on data.mdb, so a
    // crash between rename(data.mdb -> backup) and rename(tmp -> data.mdb)
    // does not burn an attempt or report "has no data.mdb".
    nonodb_core::store::recover_interrupted_compaction(path)
        .map_err(|error| format!("recover interrupted compaction: {error}"))?;
    let now = ttl::now_ms();
    let mut marker = read_compaction_marker(path);
    if let Some(reason) = compaction_skip_reason(&marker, now) {
        metrics::inc(&metrics::TS_COMPACTION_BACKOFFS);
        let max = compact_max_attempts();
        if max > 0 && marker.attempts >= max {
            metrics::inc(&metrics::TS_COMPACTION_EXHAUSTED);
            tracing::warn!(
                path = %path.display(),
                attempts = marker.attempts,
                reason = %reason,
                "time-series compaction attempt limit reached; automatic retries stopped and marker retained"
            );
        } else {
            tracing::info!(
                path = %path.display(),
                attempts = marker.attempts,
                reason = %reason,
                "skipping time-series compaction"
            );
        }
        return Ok(None);
    }
    let previous_marker = marker.clone();
    marker.attempts = marker.attempts.saturating_add(1);
    marker.next_retry_ms = now.saturating_add(compaction_backoff_ms(marker.attempts));
    marker.last_error = None;
    write_compaction_marker(path, &marker)
        .map_err(|error| format!("update compaction marker: {error}"))?;
    metrics::inc(&metrics::TS_COMPACTION_ATTEMPTS);
    tracing::info!(
        path = %path.display(),
        attempt = marker.attempts,
        next_retry_ms = marker.next_retry_ms,
        "starting time-series compaction"
    );
    match run_compaction(path) {
        Ok(report) => {
            if failpoint == Some("before-marker-removal") {
                return Err("simulated compaction interruption before marker removal".into());
            }
            match std::fs::remove_file(&marker_path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    // The database is already compacted: never recreate the
                    // marker as if the compaction had failed.
                    tracing::warn!(
                        path = %path.display(),
                        error = %error,
                        "compaction succeeded but removing the request marker failed; leaving it in place"
                    );
                }
            }
            sync_directory(path)?;
            metrics::inc(&metrics::TS_COMPACTIONS);
            metrics::add(
                &metrics::TS_COMPACTED_BYTES,
                report.before_bytes.saturating_sub(report.after_bytes),
            );
            tracing::info!(
                path = %path.display(),
                before = report.before_bytes,
                after = report.after_bytes,
                attempts = marker.attempts,
                "compacted time-series database"
            );
            Ok(Some(report))
        }
        Err(CompactionRunError::LockBusy(error)) => {
            // Another owner (live Store or compactor) holds the directory lock.
            // Do not count this as a failed attempt; preserve the durable
            // marker state so a later check can retry immediately.
            let current = read_compaction_marker(path);
            let mut restored = previous_marker;
            restored.requested_at_ms = current.requested_at_ms;
            restored.data_bytes = current.data_bytes;
            let _ = write_compaction_marker(path, &restored);
            metrics::sub(&metrics::TS_COMPACTION_ATTEMPTS, 1);
            tracing::info!(
                path = %path.display(),
                error = %error,
                "skipping time-series compaction: database is busy or the compaction lock is held"
            );
            Ok(None)
        }
        Err(CompactionRunError::Failed(error)) => {
            marker.last_error = Some(error.clone());
            let _ = write_compaction_marker(path, &marker);
            metrics::inc(&metrics::TS_COMPACTION_ERRORS);
            tracing::warn!(
                path = %path.display(),
                attempt = marker.attempts,
                next_retry_ms = marker.next_retry_ms,
                error = %error,
                "time-series compaction failed; original data kept and request marker retained"
            );
            Err(error)
        }
    }
}

fn step_graph_rebuilds(
    store: &Store,
    write_tx: &mpsc::Sender<WriteJob>,
    limit: usize,
) -> Result<(), String> {
    for coll in store.collections().map_err(|e| e.to_string())? {
        let collection = store.collection(&coll).map_err(|e| e.to_string())?;
        if collection
            .graph_rebuild_state()
            .map_err(|e| e.to_string())?
            .is_none()
        {
            continue;
        }
        submit(
            write_tx,
            WriteReq::GraphRebuildStep { edge: coll, limit },
            true,
        )?;
    }
    Ok(())
}

/// Steps pending online graph rebuilds of logical (sharded) collections.
///
/// The rebuild marker lives in the node collection's sharded catalog, so a
/// pending rebuild is detected without opening a shard environment. The step
/// itself opens the collection writable and swaps the generation once every
/// edge shard finished scanning.
fn step_sharded_graph_rebuilds(store: &Store, limit: usize) -> Result<(), String> {
    for name in store.sharded_names().map_err(|e| e.to_string())? {
        let Some(catalog) = store.sharded_catalog(&name).map_err(|e| e.to_string())? else {
            continue;
        };
        if catalog.graph_rebuild.is_none() {
            continue;
        }
        crate::sharding::step_sharded_graph_rebuild(store, &name, limit)
            .map_err(|e| format!("{} (collection `{name}`)", e.message))?;
    }
    Ok(())
}

fn sweep_ttl(store: &Store, write_tx: &mpsc::Sender<WriteJob>, limit: usize) -> Result<(), String> {
    metrics::inc(&metrics::TTL_SWEEPS);
    let due = store
        .ttl_due(ttl::now_ms(), limit)
        .map_err(|e| e.to_string())?;
    metrics::set(&metrics::TTL_BACKLOG, due.len() as u64);
    if due.is_empty() {
        return Ok(());
    }
    let entries = due
        .into_iter()
        .map(|entry| ExpireEntry {
            coll: entry.coll,
            id: entry.id,
            expected_ttl_at: entry.expire_at,
        })
        .collect();
    let value = submit(write_tx, WriteReq::Expire { entries }, false)?;
    let expired = value.get("expired").and_then(Value::as_u64).unwrap_or(0);
    metrics::add(&metrics::TTL_EXPIRED, expired);
    Ok(())
}

/// Sweeps one TTL sub-database per physical shard.
///
/// The database maintenance thread only holds the database `Store`; each shard
/// owns an independent LMDB environment and its own TTL metadata. The sweep is
/// bounded per shard so one large shard cannot starve the others.
fn sweep_sharded_ttl(store: &Store, limit: usize) -> Result<(), String> {
    let names = store.sharded_names().map_err(|e| e.to_string())?;
    if names.is_empty() {
        return Ok(());
    }
    metrics::inc(&metrics::TTL_SWEEPS);
    for name in names {
        // A read-side open avoids taking the catalog write lock from the
        // maintenance thread; the sweep only touches each shard's own TTL
        // metadata and never publishes a catalog version.
        let mut collection = match nonodb_core::shard::ShardedCollection::open_shared(
            store.env().path(),
            &name,
        ) {
            Ok(collection) => collection,
            Err(error) => {
                metrics::inc(&metrics::TTL_SWEEP_ERRORS);
                tracing::warn!(coll = %name, ?error, "sharded TTL sweep could not open collection");
                continue;
            }
        };
        if let Some(origin) = crate::writer::replication_origin() {
            collection.set_replication_context(origin, crate::replicator::epoch());
        }
        match collection.sweep_ttl(ttl::now_ms(), limit) {
            Ok(report) => {
                metrics::set(&metrics::TTL_BACKLOG, report.due as u64);
                metrics::add(&metrics::TTL_EXPIRED, report.expired as u64);
                if report.expired > 0 {
                    // TTL expiry emits a shard-local delete event atomically;
                    // publish it to the logical `_events` collection through
                    // this read-side handle. Do not cache a writable collection
                    // in the `Store` from the maintenance thread: the handle
                    // must be dropped before an operator opens the collection.
                    let _ = crate::sharding::drain_collection_events(store, &collection);
                }
            }
            Err(error) => {
                metrics::inc(&metrics::TTL_SWEEP_ERRORS);
                tracing::warn!(coll = %name, ?error, "sharded TTL sweep failed");
            }
        }
    }
    Ok(())
}

fn submit(
    write_tx: &mpsc::Sender<WriteJob>,
    req: WriteReq,
    isolated: bool,
) -> Result<Value, String> {
    let (resp, rx) = oneshot::channel();
    metrics::inc(&metrics::QUEUE_LEN);
    metrics::note_queue();
    if write_tx
        .send(WriteJob {
            req,
            resp,
            isolated,
            durability: crate::protocol::Durability::Full,
        })
        .is_err()
    {
        metrics::sub(&metrics::QUEUE_LEN, 1);
        return Err("writer unavailable".into());
    }
    metrics::inc(&metrics::WRITE_OPS);
    match rx.blocking_recv() {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(ApiError { code, message, .. })) => Err(format!("{code}: {message}")),
        Err(_) => Err("writer dropped maintenance request".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn compaction_threshold_requires_deletions() {
        assert!(!should_request_compaction(1024, 512, false));
        assert!(!should_request_compaction(1024, 0, true));
        assert!(!should_request_compaction(511, 512, true));
        assert!(should_request_compaction(512, 512, true));
    }

    #[test]
    fn sharded_compaction_triggers_on_staging_or_dirty_rows() {
        use nonodb_core::shard::ShardedCompactionStats;
        let config = ShardedCompactionConfig {
            min_open_bytes: 1024,
            min_dirty_rows: 100,
            segment_gc_grace: Duration::from_secs(3600),
        };
        let base = ShardedCompactionStats {
            shards: 2,
            rows: 10_000,
            data_bytes: 1_000_000,
            sealed_bytes: 1_000_000,
            ..Default::default()
        };
        assert!(!sharded_compaction_due(&base, &config));
        // A small active open tail on a large collection stays in staging.
        assert!(!sharded_compaction_due(
            &ShardedCompactionStats {
                open_bytes: 128,
                data_bytes: 1_000_128,
                ..base.clone()
            },
            &config
        ));
        // Staging that dominates a freshly migrated collection triggers even
        // when it is small.
        assert!(sharded_compaction_due(
            &ShardedCompactionStats {
                rows: 20,
                data_bytes: 256,
                open_bytes: 256,
                sealed_bytes: 0,
                ..base.clone()
            },
            &config
        ));
        assert!(sharded_compaction_due(
            &ShardedCompactionStats {
                open_bytes: 4096,
                data_bytes: 1_004_096,
                ..base.clone()
            },
            &config
        ));
        assert!(sharded_compaction_due(
            &ShardedCompactionStats {
                deletes: 100,
                ..base.clone()
            },
            &config
        ));
        assert!(sharded_compaction_due(
            &ShardedCompactionStats {
                overlays: 1000,
                ..base.clone()
            },
            &config
        ));
        // Large adaptive raw rows contribute to open_bytes but are not staging;
        // they must not keep the collection eligible every tick.
        let raw = ShardedCompactionStats {
            rows: 20,
            data_bytes: 64 * 1024,
            open_bytes: 64 * 1024,
            raw_bytes: 64 * 1024,
            raw_rows: 2,
            raw_eligible_bytes: 0,
            ..base.clone()
        };
        assert!(!sharded_compaction_due(&raw, &config));
        // Raw rows below the current threshold (or all raw rows when the
        // threshold is 0) are one-shot migration staging.
        assert!(sharded_compaction_due(
            &ShardedCompactionStats {
                raw_eligible_bytes: 64 * 1024,
                ..raw.clone()
            },
            &config
        ));
        let pinned_raw_usage = ColumnarCompactionUsage {
            rows: 20,
            data_bytes: 64 * 1024,
            open_bytes: 64 * 1024,
            raw_bytes: 64 * 1024,
            raw_eligible_bytes: 0,
            deletes: 0,
            overlays: 0,
        };
        assert!(!compaction_due(&pinned_raw_usage, &config));
        assert!(compaction_due(
            &ColumnarCompactionUsage {
                raw_eligible_bytes: 64 * 1024,
                ..pinned_raw_usage
            },
            &config
        ));
        // All rows deleted still triggers even though rows == 0.
        assert!(sharded_compaction_due(
            &ShardedCompactionStats {
                rows: 0,
                deletes: 5,
                ..base
            },
            &config
        ));
    }

    #[test]
    fn sharded_maintenance_ignores_large_raw_rows_for_staging() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let docs = nonodb_core::shard::ShardedCollection::create(
            dir.path(),
            "events",
            nonodb_core::shard::ShardOptions {
                shards: 2,
                map_size: 64 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let payload = "x".repeat(40 * 1024);
        docs.insert_one(json!({"_id": "large-1", "payload": payload}))
            .unwrap();
        let stats = docs.compaction_stats().unwrap();
        assert!(stats.open_bytes > 0, "expected raw row bytes: {stats:?}");
        assert!(stats.raw_bytes > 0, "raw bytes not reported: {stats:?}");
        assert_eq!(stats.raw_rows, 1);
        assert_eq!(stats.raw_eligible_bytes, 0);
        assert_eq!(stats.raw_bytes, stats.open_bytes);
        let catalog = docs.catalog().clone();
        docs.close();
        store.register_sharded("events", &catalog).unwrap();
        let config = ShardedCompactionConfig {
            min_open_bytes: 1,
            min_dirty_rows: 1,
            segment_gc_grace: Duration::from_secs(3600),
        };
        let mut cursor = 0usize;
        assert_eq!(
            maintain_sharded_columnar(&store, &config, &mut cursor).unwrap(),
            None
        );
        // A second tick must also stay idle instead of looping on the raw row.
        assert_eq!(
            maintain_sharded_columnar(&store, &config, &mut cursor).unwrap(),
            None
        );
        let reopened =
            nonodb_core::shard::ShardedCollection::open_shared(dir.path(), "events").unwrap();
        let after = reopened.compaction_stats().unwrap();
        assert_eq!(after.open_bytes, stats.open_bytes);
        assert_eq!(after.raw_bytes, stats.raw_bytes);
        assert_eq!(after.raw_eligible_bytes, 0);
        assert_eq!(
            reopened.find_by_key("large-1").unwrap().unwrap()["payload"],
            json!(payload)
        );
        reopened.close();
        store.close();
    }

    #[test]
    fn sharded_maintenance_migrates_raw_rows_after_threshold_lowered() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let mut docs = nonodb_core::shard::ShardedCollection::create(
            dir.path(),
            "events",
            nonodb_core::shard::ShardOptions {
                shards: 2,
                map_size: 64 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let payload = "x".repeat(40 * 1024);
        docs.insert_one(json!({"_id": "large-1", "payload": payload}))
            .unwrap();
        let before = docs.compaction_stats().unwrap();
        assert_eq!(before.raw_rows, 1);
        assert!(before.raw_bytes > 40_000);
        assert_eq!(before.raw_eligible_bytes, 0);
        let settings = nonodb_core::columnar::Settings {
            raw_row_threshold_bytes: 0,
            ..docs.catalog().settings.clone()
        };
        docs.set_columnar_settings(&settings).unwrap();
        assert_eq!(
            docs.compaction_stats().unwrap().raw_eligible_bytes,
            before.raw_bytes
        );
        let catalog = docs.catalog().clone();
        docs.close();
        store.register_sharded("events", &catalog).unwrap();

        let config = ShardedCompactionConfig {
            min_open_bytes: 1,
            min_dirty_rows: 1,
            segment_gc_grace: Duration::from_secs(3600),
        };
        let mut cursor = 0usize;
        assert_eq!(
            maintain_sharded_columnar(&store, &config, &mut cursor).unwrap(),
            Some("events".to_string())
        );
        // Compaction migrated the raw rows; the next tick must not loop.
        assert_eq!(
            maintain_sharded_columnar(&store, &config, &mut cursor).unwrap(),
            None
        );
        let reopened =
            nonodb_core::shard::ShardedCollection::open_shared(dir.path(), "events").unwrap();
        let after = reopened.compaction_stats().unwrap();
        assert_eq!(after.raw_bytes, 0);
        assert_eq!(after.raw_rows, 0);
        assert_eq!(after.raw_eligible_bytes, 0);
        let stats = reopened.stats().unwrap();
        assert_eq!(stats.rows, 1);
        assert_eq!(stats.raw_bytes, 0);
        assert_eq!(stats.raw_rows, 0);
        assert_eq!(reopened.count(&json!({})).unwrap(), 1);
        assert_eq!(
            reopened.find_by_key("large-1").unwrap().unwrap()["payload"],
            json!(payload)
        );
        reopened.close();
        store.close();
    }

    #[test]
    fn root_maintenance_migrates_raw_rows_after_threshold_lowered() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let coll = store
            .create_columnar_collection("events", &nonodb_core::columnar::Settings::default())
            .unwrap();
        let payload = "x".repeat(40 * 1024);
        coll.insert_one(json!({"_id": "large-1", "payload": payload}))
            .unwrap();
        drop(coll);
        let before = store.columnar_stats("events").unwrap().unwrap();
        assert_eq!(before.raw_rows, 1);
        assert!(before.raw_bytes > 40_000);
        assert_eq!(
            store
                .columnar_raw_eligible_bytes(
                    "events",
                    nonodb_core::columnar::DEFAULT_RAW_ROW_THRESHOLD_BYTES
                )
                .unwrap(),
            0
        );
        let config = ShardedCompactionConfig {
            min_open_bytes: 1,
            min_dirty_rows: 1,
            segment_gc_grace: Duration::from_secs(3600),
        };
        let mut sharded_cursor = 0usize;
        let mut root_cursor = 0usize;
        let (tx, rx) = mpsc::channel::<WriteJob>();
        let jobs = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let jobs_thread = std::sync::Arc::clone(&jobs);
        let responder = std::thread::spawn(move || {
            while let Ok(job) = rx.recv() {
                assert!(
                    matches!(job.req, WriteReq::MaintainColumnar { .. }),
                    "unexpected maintenance job"
                );
                jobs_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let _ = job.resp.send(Ok(json!({})));
            }
        });
        // A default 40 KiB raw row is pinned layout, not staging.
        maintain_columnar(&store, &tx, &config, &mut sharded_cursor, &mut root_cursor).unwrap();
        assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 0);
        let mut settings = store.columnar_settings("events").unwrap().unwrap();
        settings.raw_row_threshold_bytes = 0;
        store.set_columnar_settings("events", &settings).unwrap();
        assert_eq!(
            store.columnar_raw_eligible_bytes("events", 0).unwrap(),
            before.raw_bytes
        );
        maintain_columnar(&store, &tx, &config, &mut sharded_cursor, &mut root_cursor).unwrap();
        assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 1);
        store.compact_columnar("events").unwrap();
        let after = store.columnar_stats("events").unwrap().unwrap();
        assert_eq!(after.rows, 1);
        assert_eq!(after.raw_bytes, 0);
        assert_eq!(after.raw_rows, 0);
        maintain_columnar(&store, &tx, &config, &mut sharded_cursor, &mut root_cursor).unwrap();
        drop(tx);
        responder.join().unwrap();
        assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 1);
        let coll = store.collection("events").unwrap();
        assert_eq!(
            coll.find_by_key("large-1").unwrap().unwrap()["payload"],
            json!(payload)
        );
        store.close();
    }

    #[test]
    fn root_maintenance_settles_mixed_raw_staging_after_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let coll = store
            .create_columnar_collection("events", &nonodb_core::columnar::Settings::default())
            .unwrap();
        let payload = "x".repeat(40 * 1024);
        let batch = vec![
            json!({"_id": "small", "n": 1}),
            json!({"_id": "large", "payload": payload}),
        ];
        let mut wtxn = store.write_txn().unwrap();
        coll.insert_many_txn(&mut wtxn, &batch).unwrap();
        wtxn.commit().unwrap();
        drop(coll);
        let before = store.columnar_stats("events").unwrap().unwrap();
        assert_eq!(before.raw_rows, 0);
        assert_eq!(before.raw_bytes, 0);
        assert!(before.open_bytes > 40_000, "{before:?}");

        let config = ShardedCompactionConfig {
            min_open_bytes: 1,
            min_dirty_rows: 1,
            segment_gc_grace: Duration::from_secs(3600),
        };
        let mut sharded_cursor = 0usize;
        let mut root_cursor = 0usize;
        let (tx, rx) = mpsc::channel::<WriteJob>();
        let jobs = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let jobs_thread = std::sync::Arc::clone(&jobs);
        let store_ref = &store;
        std::thread::scope(|scope| {
            let responder = scope.spawn(move || {
                while let Ok(job) = rx.recv() {
                    assert!(
                        matches!(job.req, WriteReq::MaintainColumnar { .. }),
                        "unexpected maintenance job"
                    );
                    jobs_thread.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let result = crate::writer::execute_atomic_on_store_with_replication(
                        store_ref, &job.req, None, 0,
                    );
                    let _ = job.resp.send(result);
                }
            });
            maintain_columnar(&store, &tx, &config, &mut sharded_cursor, &mut root_cursor).unwrap();
            assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 1);
            // The second tick must be idle: the staged bucket and its large row
            // are now a compact bucket plus a pinned KEY_RAW_DOC sidecar.
            maintain_columnar(&store, &tx, &config, &mut sharded_cursor, &mut root_cursor).unwrap();
            assert_eq!(jobs.load(std::sync::atomic::Ordering::SeqCst), 1);
            drop(tx);
            responder.join().unwrap();
        });
        let after = store.columnar_stats("events").unwrap().unwrap();
        assert_eq!(after.rows, 2);
        assert_eq!(after.raw_rows, 1);
        assert!(after.raw_bytes > 40_000, "{after:?}");
        assert_eq!(after.open_bytes, after.raw_bytes);
        assert_eq!(
            store
                .columnar_raw_eligible_bytes(
                    "events",
                    nonodb_core::columnar::DEFAULT_RAW_ROW_THRESHOLD_BYTES
                )
                .unwrap(),
            0
        );
        let coll = store.collection("events").unwrap();
        assert_eq!(coll.find_by_key("small").unwrap().unwrap()["n"], 1);
        assert_eq!(
            coll.find_by_key("large").unwrap().unwrap()["payload"],
            json!(payload)
        );
        store.close();
    }

    #[test]
    fn sharded_maintenance_invalidates_cached_handle_after_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let docs = nonodb_core::shard::ShardedCollection::create(
            dir.path(),
            "events",
            nonodb_core::shard::ShardOptions {
                shards: 2,
                map_size: 64 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        for index in 0..120 {
            docs.insert_one(json!({"_id": format!("e-{index:04}"), "v": index}))
                .unwrap();
        }
        docs.seal().unwrap();
        docs.update(
            &json!({"_id": "e-0001"}),
            &json!({"$set": {"v": 999}}),
            false,
        )
        .unwrap();
        let catalog = docs.catalog().clone();
        docs.close();
        store.register_sharded("events", &catalog).unwrap();

        // Populate the daemon's cached read handle point and find caches.
        let cached = crate::sharding::cached_sharded(dir.path(), "events").unwrap();
        assert_eq!(
            cached.find_by_key("e-0001").unwrap().unwrap()["v"],
            json!(999)
        );
        assert_eq!(
            cached
                .find(&nonodb_core::FindQuery {
                    filter: json!({}),
                    limit: Some(5),
                    ..Default::default()
                })
                .unwrap()
                .len(),
            5
        );
        drop(cached);
        assert!(crate::sharding::cached_handle_for_test(dir.path(), "events").is_some());

        let config = ShardedCompactionConfig {
            min_open_bytes: 1024 * 1024,
            min_dirty_rows: 1,
            segment_gc_grace: Duration::from_secs(3600),
        };
        let mut cursor = 0usize;
        assert_eq!(
            maintain_sharded_columnar(&store, &config, &mut cursor).unwrap(),
            Some("events".to_string())
        );
        assert!(
            crate::sharding::cached_handle_for_test(dir.path(), "events").is_none(),
            "maintenance must evict the daemon's cached sharded handle"
        );

        let fresh = crate::sharding::cached_sharded(dir.path(), "events").unwrap();
        assert_eq!(
            fresh.find_by_key("e-0001").unwrap().unwrap()["v"],
            json!(999)
        );
        assert_eq!(
            fresh
                .find(&nonodb_core::FindQuery {
                    filter: json!({}),
                    limit: Some(5),
                    ..Default::default()
                })
                .unwrap()
                .len(),
            5
        );
        assert_eq!(fresh.count(&json!({})).unwrap(), 120);
        drop(fresh);
        crate::sharding::invalidate_cached(dir.path(), "events");
        store.close();
    }

    #[test]
    fn sharded_columnar_maintenance_compacts_staging_buckets() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let docs = nonodb_core::shard::ShardedCollection::create(
            dir.path(),
            "events",
            nonodb_core::shard::ShardOptions {
                shards: 2,
                map_size: 64 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let batch: Vec<Value> = (0..240)
            .map(|index| json!({"_id": format!("e-{index:04}"), "n": index}))
            .collect();
        docs.insert_many(&batch).unwrap();
        let stats = docs.compaction_stats().unwrap();
        assert!(stats.open_bytes > 0, "expected staged rows: {stats:?}");
        let catalog = docs.catalog().clone();
        docs.close();
        store.register_sharded("events", &catalog).unwrap();

        let config = ShardedCompactionConfig {
            min_open_bytes: 1024 * 1024,
            min_dirty_rows: 1024,
            segment_gc_grace: Duration::from_secs(3600),
        };
        let mut cursor = 0usize;
        let picked = maintain_sharded_columnar(&store, &config, &mut cursor).unwrap();
        assert_eq!(picked.as_deref(), Some("events"));
        // A second tick finds nothing due: compaction removed staging bytes.
        assert_eq!(
            maintain_sharded_columnar(&store, &config, &mut cursor).unwrap(),
            None
        );

        let reopened =
            nonodb_core::shard::ShardedCollection::open_shared(dir.path(), "events").unwrap();
        let after = reopened.compaction_stats().unwrap();
        assert_eq!(after.rows, 240);
        assert_eq!(after.open_bytes, 0, "compaction must finalize staging");
        assert_eq!(after.deletes, 0);
        assert_eq!(after.overlays, 0);
        assert_eq!(reopened.count(&json!({})).unwrap(), 240);
        assert_eq!(
            reopened.find_by_key("e-0123").unwrap().unwrap()["n"],
            json!(123)
        );
        reopened.close();
        store.close();
    }

    #[test]
    fn sharded_maintenance_reclaims_obsolete_segment_files_with_zero_grace() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let docs = nonodb_core::shard::ShardedCollection::create(
            dir.path(),
            "events",
            nonodb_core::shard::ShardOptions {
                shards: 2,
                map_size: 64 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        for index in 0..200 {
            docs.insert_one(json!({"_id": format!("e-{index:04}"), "v": index}))
                .unwrap();
        }
        docs.seal().unwrap();
        docs.update(
            &json!({"_id": "e-0001"}),
            &json!({"$set": {"v": 999}}),
            false,
        )
        .unwrap();
        let old_files: Vec<_> = std::fs::read_dir(dir.path().join("events/shard-0000/seg"))
            .unwrap()
            .chain(std::fs::read_dir(dir.path().join("events/shard-0001/seg")).unwrap())
            .map(|entry| entry.unwrap().path())
            .collect();
        assert!(!old_files.is_empty(), "seal did not create segment files");
        let catalog = docs.catalog().clone();
        docs.close();
        store.register_sharded("events", &catalog).unwrap();
        let config = ShardedCompactionConfig {
            min_open_bytes: 1024 * 1024,
            min_dirty_rows: 1,
            segment_gc_grace: Duration::ZERO,
        };
        let mut cursor = 0usize;
        assert_eq!(
            maintain_sharded_columnar(&store, &config, &mut cursor).unwrap(),
            Some("events".to_string())
        );
        for path in &old_files {
            assert!(
                !path.exists(),
                "obsolete segment file was not reclaimed: {path:?}"
            );
        }
        let reopened =
            nonodb_core::shard::ShardedCollection::open_shared(dir.path(), "events").unwrap();
        assert_eq!(reopened.count(&json!({})).unwrap(), 200);
        assert_eq!(
            reopened.find_by_key("e-0001").unwrap().unwrap()["v"],
            json!(999)
        );
        reopened.close();
        store.close();
    }

    #[test]
    fn scheduled_retention_deletes_expired_rows_through_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path()).unwrap());
        let settings = nonodb_core::timeseries::Settings {
            time_field: "ts".into(),
            meta_field: Some("device".into()),
            expire_after_seconds: Some(3600),
            ..Default::default()
        };
        let c = store
            .create_timeseries_collection("metrics", &settings)
            .unwrap();
        let now = ttl::now_ms() as i64;
        for idx in 0..20i64 {
            let ts = if idx < 10 {
                now - 7_200_000 - idx * 1000
            } else {
                now - idx * 1000
            };
            c.insert_one(json!({
                "ts": ts,
                "device": {"id": "a"},
                "value": idx,
            }))
            .unwrap();
        }
        let (tx, rx) = mpsc::channel();
        let cache = Arc::new(crate::cache::QueryCache::from_env());
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer_stop = stop.clone();
        let writer_store = store.clone();
        let quota = Arc::new(crate::quota::Quota::load("test", dir.path()).expect("test quota"));
        let writer = std::thread::spawn(move || {
            crate::writer::run(writer_store, rx, cache, quota, writer_stop);
        });

        let changed = sweep_timeseries_retention(&store, &tx).unwrap();
        assert!(changed);
        assert_eq!(c.count(&json!({})).unwrap(), 10);
        assert_eq!(
            metrics::TS_COLLECTIONS.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(
            metrics::TS_ROWS.load(std::sync::atomic::Ordering::Relaxed),
            10
        );
        assert!(metrics::TS_RETENTION_RUNS.load(std::sync::atomic::Ordering::Relaxed) > 0);
        assert_eq!(c.count(&json!({"missing": true})).unwrap(), 0);

        drop(tx);
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        writer.join().unwrap();
        let store = Arc::try_unwrap(store).ok().unwrap();
        store.close();
    }

    #[test]
    fn scheduled_sharded_ttl_sweep_expires_every_shard_through_the_worker() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path()).unwrap());
        let docs = nonodb_core::shard::ShardedCollection::create(
            dir.path(),
            "docs",
            nonodb_core::shard::ShardOptions {
                shards: 2,
                map_size: 64 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let mut per_shard: Vec<Option<String>> = vec![None; 2];
        let mut index = 0usize;
        while per_shard.iter().any(Option::is_none) {
            let id = format!("maintenance-ttl-{index:04}");
            let shard = docs.route_shard(&id);
            per_shard[shard].get_or_insert(id);
            index += 1;
        }
        let expiring: Vec<String> = per_shard.into_iter().map(Option::unwrap).collect();
        for id in &expiring {
            docs.insert_one(json!({"_id": id, "_ttl": 1})).unwrap();
        }
        docs.insert_one(json!({"_id": "maintenance-live", "v": 1}))
            .unwrap();
        let catalog = docs.catalog().clone();
        docs.close();

        // `sweep_sharded_ttl` uses the wall clock; wait out the one second TTL.
        std::thread::sleep(Duration::from_millis(1_100));
        store.register_sharded("docs", &catalog).unwrap();
        assert_eq!(store.sharded_names().unwrap(), vec!["docs".to_string()]);

        let expired_before = metrics::TTL_EXPIRED.load(std::sync::atomic::Ordering::Relaxed);
        let sweeps_before = metrics::TTL_SWEEPS.load(std::sync::atomic::Ordering::Relaxed);
        sweep_sharded_ttl(&store, 100).unwrap();
        assert!(metrics::TTL_SWEEPS.load(std::sync::atomic::Ordering::Relaxed) > sweeps_before);
        assert!(
            metrics::TTL_EXPIRED.load(std::sync::atomic::Ordering::Relaxed) >= expired_before + 2
        );
        // `TTL_BACKLOG` reports the due rows the last pass observed, not a
        // remaining count; the second pass below must report zero due.
        assert_eq!(
            metrics::TTL_BACKLOG.load(std::sync::atomic::Ordering::Relaxed),
            expiring.len() as u64
        );

        let remaining = nonodb_core::shard::ShardedCollection::open(dir.path(), "docs").unwrap();
        assert_eq!(remaining.count(&json!({})).unwrap(), 1);
        assert!(remaining.find_by_key("maintenance-live").unwrap().is_some());
        for id in &expiring {
            assert!(remaining.find_by_key(id).unwrap().is_none(), "{id}");
        }
        remaining.close();

        // A second worker tick is idempotent: nothing is due any more.
        sweep_sharded_ttl(&store, 100).unwrap();
        assert_eq!(
            metrics::TTL_BACKLOG.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        Arc::try_unwrap(store).ok().unwrap().close();
    }

    #[test]
    fn marker_compacts_before_open_and_preserves_rows() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let settings = nonodb_core::timeseries::Settings {
            time_field: "ts".into(),
            meta_field: Some("device".into()),
            ..Default::default()
        };
        let c = store
            .create_timeseries_collection("metrics", &settings)
            .unwrap();
        for idx in 0..2000i64 {
            c.insert_one(json!({
                "ts": idx * 1000,
                "device": {"id": format!("dev-{}", idx % 10)},
                "value": idx,
                "payload": "x".repeat(200),
            }))
            .unwrap();
        }
        store.seal_timeseries("metrics").unwrap();
        assert_eq!(
            c.delete(&json!({"value": {"$lt": 1900}}), true).unwrap(),
            1900
        );
        store.close();

        let before = data_file_bytes(dir.path()).unwrap();
        request_compaction(dir.path()).unwrap();
        assert!(dir.path().join(COMPACT_REQUEST_FILE).exists());
        let report = compact_if_requested(dir.path()).unwrap().unwrap();
        assert!(report.after_bytes < before);
        assert!(!dir.path().join(COMPACT_REQUEST_FILE).exists());

        let store = Store::open(dir.path()).unwrap();
        let c = store.collection("metrics").unwrap();
        assert_eq!(c.count(&json!({})).unwrap(), 100);
        assert_eq!(c.count(&json!({"value": 1999})).unwrap(), 1);
        assert!(c.find_by_key("missing").unwrap().is_none());
    }
    #[test]
    fn compaction_marker_is_backward_compatible_and_uses_durable_backoff() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        std::fs::write(
            path.join(COMPACT_REQUEST_FILE),
            b"{\"requested_at_ms\":123,\"data_bytes\":456}\n",
        )
        .unwrap();
        let marker = read_compaction_marker(path);
        assert_eq!(marker.requested_at_ms, 123);
        assert_eq!(marker.data_bytes, 456);
        assert_eq!(marker.attempts, 0);
        assert_eq!(marker.next_retry_ms, 0);
        assert!(compaction_skip_reason(&marker, ttl::now_ms()).is_none());

        // Backoff grows exponentially and is capped.
        let first = compaction_backoff_ms(1);
        let second = compaction_backoff_ms(2);
        assert!(first > 0, "default backoff must be non-zero");
        assert!(second >= first, "backoff should not shrink");
        let capped = CompactionMarker {
            attempts: compact_max_attempts(),
            next_retry_ms: 0,
            ..Default::default()
        };
        assert!(compaction_skip_reason(&capped, ttl::now_ms())
            .unwrap_or_default()
            .contains("attempt limit"));
        let deferred = CompactionMarker {
            attempts: 1,
            next_retry_ms: ttl::now_ms() + 60_000,
            ..Default::default()
        };
        assert!(compaction_skip_reason(&deferred, ttl::now_ms())
            .unwrap_or_default()
            .contains("backoff"));
    }

    #[test]
    fn stale_marker_tmps_with_foreign_identity_are_cleaned_and_current_kept() {
        let dir = tempfile::tempdir().unwrap();
        let stale = dir.path().join(format!(
            "{}999999.1.0",
            nonodb_core::store::COMPACT_REQUEST_TMP_PREFIX
        ));
        let current = dir.path().join(format!(
            "{}{}.0",
            nonodb_core::store::COMPACT_REQUEST_TMP_PREFIX,
            process_identity()
        ));
        std::fs::write(&stale, b"{}").unwrap();
        std::fs::write(&current, b"{}").unwrap();
        let _ = read_compaction_marker(dir.path());
        assert!(
            !stale.exists(),
            "stale tmp from another process must be removed"
        );
        assert!(current.exists(), "fresh tmp of this process must be kept");
        let _ = std::fs::remove_file(&current);
    }

    #[tokio::test]
    async fn lock_contention_is_deferred_without_burning_attempts_and_startup_continues() {
        use serde_json::json;
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join(crate::databases::DEFAULT_DATABASE);
        {
            let store = Store::open(&path).unwrap();
            let c = store
                .create_collection("docs", nonodb_core::vault::CollectionProfile::Standard)
                .unwrap();
            c.insert_one(json!({"_id": "a", "v": 1})).unwrap();
            store.close();
        }
        request_compaction(&path).unwrap();
        assert!(path.join(COMPACT_REQUEST_FILE).is_file());

        // A concurrent compactor or a live reader already holds the directory
        // lock: this is contention, not a failed attempt.
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path.join(".compact.lock"))
            .unwrap();
        fs2::FileExt::lock_exclusive(&lock).unwrap();
        assert!(
            compact_if_requested(&path).unwrap().is_none(),
            "lock contention must defer instead of failing"
        );
        let marker = read_compaction_marker(&path);
        assert_eq!(marker.attempts, 0, "contention must not burn an attempt");
        assert_eq!(marker.next_retry_ms, 0, "contention must not set backoff");
        assert!(marker.last_error.is_none());
        assert!(path.join(COMPACT_REQUEST_FILE).is_file());

        // Release the lock; startup consumes the marker and compacts the
        // original database, which remains intact.
        fs2::FileExt::unlock(&lock).unwrap();
        drop(lock);
        let databases = crate::databases::Databases::open(root.path()).unwrap();
        let runtime = databases
            .default_runtime()
            .await
            .expect("startup continues after deferred compaction");
        assert_eq!(
            runtime
                .store
                .collection("docs")
                .unwrap()
                .count(&json!({}))
                .unwrap(),
            1
        );
        assert!(!path.join(COMPACT_REQUEST_FILE).is_file());
        drop(runtime);
        drop(databases);

        // Once the attempt limit is reached the marker is retained for an
        // operator but automatic compaction stops retrying.
        let capped = CompactionMarker {
            attempts: compact_max_attempts(),
            next_retry_ms: 0,
            ..Default::default()
        };
        write_compaction_marker(&path, &capped).unwrap();
        assert!(compact_if_requested(&path).unwrap().is_none());
        assert!(path.join(COMPACT_REQUEST_FILE).is_file());
        assert_eq!(
            read_compaction_marker(&path).attempts,
            compact_max_attempts()
        );
    }

    #[test]
    fn compact_if_requested_recovers_s2_missing_source_from_backup() {
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        {
            let store = Store::open(dir.path()).unwrap();
            let c = store
                .create_collection("docs", nonodb_core::vault::CollectionProfile::Standard)
                .unwrap();
            c.insert_one(json!({"_id": "a", "v": 1})).unwrap();
            store.close();
        }
        // Simulate a crash between rename(data.mdb -> backup) and rename(tmp -> data.mdb).
        std::fs::rename(
            dir.path().join("data.mdb"),
            dir.path().join(nonodb_core::store::COMPACT_BACKUP_FILE),
        )
        .unwrap();
        std::fs::write(dir.path().join(COMPACT_REQUEST_FILE), b"{}").unwrap();
        assert!(!dir.path().join("data.mdb").exists());

        let report = compact_if_requested(dir.path())
            .expect("S2 recovery must not fail compaction")
            .expect("marker present");
        assert!(report.after_bytes > 0);
        assert!(dir.path().join("data.mdb").is_file());
        assert!(!dir
            .path()
            .join(nonodb_core::store::COMPACT_BACKUP_FILE)
            .exists());
        assert!(!dir.path().join(COMPACT_REQUEST_FILE).exists());
        let store = Store::open(dir.path()).unwrap();
        assert_eq!(
            store.collection("docs").unwrap().count(&json!({})).unwrap(),
            1
        );
        store.close();
    }

    #[test]
    fn request_compaction_refreshes_marker_without_touching_attempts() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = Store::open(dir.path()).unwrap();
            store.close();
        }
        std::fs::write(
            dir.path().join(COMPACT_REQUEST_FILE),
            serde_json::to_vec(&CompactionMarker {
                requested_at_ms: 1,
                data_bytes: 2,
                attempts: 3,
                next_retry_ms: ttl::now_ms() + 60_000,
                last_error: Some("previous".into()),
            })
            .unwrap(),
        )
        .unwrap();
        request_compaction(dir.path()).unwrap();
        let marker = read_compaction_marker(dir.path());
        assert_eq!(marker.attempts, 3);
        assert!(marker.requested_at_ms > 1);
        assert!(marker.next_retry_ms > ttl::now_ms());
        assert_eq!(marker.last_error.as_deref(), Some("previous"));
        assert_ne!(marker.data_bytes, 2);
    }

    #[test]
    fn compaction_policy_zero_max_attempts_and_zero_backoff_disable_limits() {
        let policy = CompactionPolicy {
            max_attempts: 0,
            backoff_base_secs: 0,
            backoff_max_secs: 0,
        };
        let marker = CompactionMarker {
            attempts: 999,
            next_retry_ms: 0,
            ..Default::default()
        };
        assert_eq!(policy.backoff_ms(1), 0);
        assert_eq!(policy.backoff_ms(5), 0);
        // With both limits disabled there is no skip reason at all.
        assert!(policy.skip_reason(&marker, ttl::now_ms()).is_none());
        // Backoff cap is honoured for a non-zero base.
        let capped = CompactionPolicy {
            max_attempts: 0,
            backoff_base_secs: 2,
            backoff_max_secs: 10,
        };
        assert_eq!(capped.backoff_ms(1), 2_000);
        assert_eq!(capped.backoff_ms(4), 10_000);
    }

    #[test]
    fn interruption_before_marker_removal_keeps_marker_and_compacted_data() {
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        {
            let store = Store::open(dir.path()).unwrap();
            let settings = nonodb_core::timeseries::Settings {
                time_field: "ts".into(),
                meta_field: Some("device".into()),
                ..Default::default()
            };
            let c = store
                .create_timeseries_collection("metrics", &settings)
                .unwrap();
            for idx in 0..500i64 {
                c.insert_one(json!({
                    "ts": idx * 1000,
                    "device": {"id": "a"},
                    "value": idx,
                    "payload": "x".repeat(200),
                }))
                .unwrap();
            }
            store.seal_timeseries("metrics").unwrap();
            c.delete(&json!({"value": {"$lt": 450}}), true).unwrap();
            store.close();
        }
        request_compaction(dir.path()).unwrap();
        let error =
            compact_if_requested_inner(dir.path(), Some("before-marker-removal")).unwrap_err();
        assert!(error.contains("simulated"), "unexpected: {error}");
        assert!(dir.path().join(COMPACT_REQUEST_FILE).is_file());
        let marker = read_compaction_marker(dir.path());
        assert_eq!(marker.attempts, 1);

        // Startup sees valid compacted data, keeps the marker for retry, and
        // serves all surviving rows.
        let store = Store::open(dir.path()).unwrap();
        let c = store.collection("metrics").unwrap();
        assert_eq!(c.count(&json!({})).unwrap(), 50);
        assert_eq!(
            store.collection_profile("metrics").unwrap(),
            Some(nonodb_core::vault::CollectionProfile::TimeSeries)
        );
        store.close();
        assert!(dir.path().join(COMPACT_REQUEST_FILE).is_file());

        // The next startup respects the recorded backoff.
        assert!(compact_if_requested(dir.path()).unwrap().is_none());
        assert!(dir.path().join(COMPACT_REQUEST_FILE).is_file());
    }
}
