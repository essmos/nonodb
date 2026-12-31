//! Scheduled full backups, optional age encryption, and local/S3 uploads.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nonodb_core::backup_compress;
use nonodb_core::backup_crypto;
use nonodb_core::backup_info;
use nonodb_core::heed::CompactionOption;
use nonodb_core::verify::{self, BackupCompression, BackupEncryption, BackupManifest};
use nonodb_core::{archive, archive_age, backup_tree, Store, MAP_SIZE, PAGE_SIZE};
use reqwest::Url;
use ring::hmac;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_util::io::ReaderStream;

use crate::databases::{validate_name as validate_database_name, Databases};

pub const CONFIG_VERSION: u32 = 1;

fn default_include_search_sidecars() -> bool {
    true
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupConfig {
    pub version: u32,
    #[serde(default)]
    pub jobs: Vec<BackupJob>,
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            version: CONFIG_VERSION,
            jobs: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackupJob {
    pub id: String,
    /// Legacy single-database field. New jobs set `databases`; both are
    /// accepted so existing backups.json files keep working.
    #[serde(default)]
    pub database: String,
    #[serde(default)]
    pub databases: Vec<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Backup interval in minutes.
    pub every_minutes: u64,
    pub destination: Destination,
    #[serde(default)]
    pub encryption: Option<Encryption>,
    #[serde(default = "default_keep")]
    pub keep_last: usize,
    #[serde(default)]
    pub verify: bool,
    /// Compression for native copies. Restic manages its own compression.
    #[serde(default)]
    pub compression: Compression,
    /// Copy immutable search segment and vector ANN sidecars next to the
    /// LMDB snapshot. This keeps large indexes from being rebuilt on restore.
    #[serde(default = "default_include_search_sidecars")]
    pub include_search_sidecars: bool,
    /// Collections removed from the backup copy. The live database is not
    /// modified.
    #[serde(default)]
    pub exclude_collections: Vec<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Compression {
    #[default]
    None,
    Gzip,
}

impl BackupJob {
    /// Effective database list, preserving the legacy `database` field.
    pub fn database_list(&self) -> Vec<String> {
        let mut out = if self.databases.is_empty() {
            if self.database.is_empty() {
                Vec::new()
            } else {
                vec![self.database.clone()]
            }
        } else {
            self.databases.clone()
        };
        out.retain(|name| !name.is_empty());
        out.sort();
        out.dedup();
        out
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Destination {
    Local {
        path: String,
    },
    S3 {
        endpoint: String,
        bucket: String,
        #[serde(default = "default_region")]
        region: String,
        #[serde(default)]
        prefix: String,
        #[serde(default = "default_access_env")]
        access_key_env: String,
        #[serde(default = "default_secret_env")]
        secret_key_env: String,
        #[serde(default)]
        session_token_env: Option<String>,
    },
    /// Restic repository. Restic owns chunking, encryption, deduplication, S3,
    /// retention, and restore.
    Restic {
        repository: String,
        password_file: String,
        #[serde(default = "default_restic_binary")]
        binary: String,
    },
}

fn default_restic_binary() -> String {
    "restic".into()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Encryption {
    Age { recipient_file: String },
}

fn default_true() -> bool {
    true
}

fn default_keep() -> usize {
    14
}

fn default_region() -> String {
    "auto".into()
}

fn default_access_env() -> String {
    "AWS_ACCESS_KEY_ID".into()
}

fn default_secret_env() -> String {
    "AWS_SECRET_ACCESS_KEY".into()
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct JobState {
    pub last_run_unix: u64,
    pub next_run_unix: u64,
    pub last_status: String,
    pub last_error: Option<String>,
    pub last_size_bytes: u64,
    pub last_duration_ms: u64,
    pub last_destination: String,
    pub running: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct StateFile {
    version: u32,
    #[serde(default)]
    jobs: BTreeMap<String, JobState>,
}

struct Inner {
    config: BackupConfig,
    state: StateFile,
}
struct StagingGuard(PathBuf);

impl Drop for StagingGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// One database image that was staged completely and is waiting to be
/// published. Dropping it removes the staging directory.
struct StagedSharded {
    database: String,
    archive: PathBuf,
    report: Value,
    shards: u64,
    documents: u64,
    _guard: StagingGuard,
}

pub struct BackupManager {
    config_path: PathBuf,
    state_path: PathBuf,
    staging_root: PathBuf,
    key_dir: PathBuf,
    default_local_path: PathBuf,
    default_restic_repository: PathBuf,
    databases: Arc<Databases>,
    inner: Mutex<Inner>,
    execution: tokio::sync::Mutex<()>,
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Typed refusal for scheduled jobs that cannot capture sharded roots safely.
const SHARDED_REFUSED: &str = "sharded_backup_refused";

fn typed_sharded_refusal(
    database: &str,
    collection: Option<&str>,
    reason: &str,
    detail: &str,
) -> String {
    format!(
        "{SHARDED_REFUSED} database={database} collection={} reason={reason} detail={detail}",
        collection.unwrap_or("*")
    )
}

fn is_typed_job_error(error: &str) -> bool {
    error.starts_with(SHARDED_REFUSED)
}

/// Prefix for a run deferred because a database it captures is being compacted
/// online. The job is rescheduled shortly instead of recording an error or a
/// `NOT_RUN` refusal.
const DATABASE_COMPACTING_DEFERRED: &str = "database_compacting";
const DATABASE_COMPACTING_DEFER_SECS: u64 = 15;

fn compacting_deferral(database: &str, message: &str) -> String {
    format!("{DATABASE_COMPACTING_DEFERRED} database={database} detail={message}")
}

fn is_compacting_job_error(error: &str) -> bool {
    error.starts_with(DATABASE_COMPACTING_DEFERRED)
}

fn atomic_json(path: &Path, value: &impl Serialize) -> Result<(), String> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
    let tmp = dir.join(format!(
        ".{}.tmp.{}",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("backup"),
        std::process::id()
    ));
    let raw = serde_json::to_vec_pretty(value).map_err(|e| e.to_string())?;
    std::fs::write(&tmp, raw).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    let file = std::fs::File::open(&tmp).map_err(|e| e.to_string())?;
    let _ = file.sync_all();
    std::fs::rename(&tmp, path).map_err(|e| format!("replace {}: {e}", path.display()))?;
    Ok(())
}

fn load_config(path: &Path) -> Result<BackupConfig, String> {
    if !path.is_file() {
        return Ok(BackupConfig::default());
    }
    let raw = std::fs::read(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let config: BackupConfig =
        serde_json::from_slice(&raw).map_err(|e| format!("parse {}: {e}", path.display()))?;
    if config.version != CONFIG_VERSION {
        return Err(format!(
            "unsupported backup config version {} (expected {})",
            config.version, CONFIG_VERSION
        ));
    }
    validate_config(&config)?;
    Ok(config)
}

fn load_state(path: &Path) -> Result<StateFile, String> {
    if !path.is_file() {
        return Ok(StateFile {
            version: 1,
            jobs: BTreeMap::new(),
        });
    }
    let raw = std::fs::read(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    serde_json::from_slice(&raw).map_err(|e| format!("parse {}: {e}", path.display()))
}

fn validate_job_id(id: &str) -> Result<(), String> {
    if id.is_empty()
        || id.len() > 96
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(format!(
            "invalid backup job id `{id}` (letters, digits, `_`, `-` only)"
        ));
    }
    Ok(())
}

#[allow(clippy::collapsible_match)]
fn validate_config(config: &BackupConfig) -> Result<(), String> {
    let mut ids = std::collections::HashSet::new();
    for job in &config.jobs {
        validate_job_id(&job.id)?;
        if !ids.insert(job.id.clone()) {
            return Err(format!("duplicate backup job id `{}`", job.id));
        }
        let databases = job.database_list();
        if databases.is_empty() {
            return Err(format!(
                "backup job `{}` must select at least one database",
                job.id
            ));
        }
        for database in &databases {
            validate_database_name(database)
                .map_err(|error| format!("backup job `{}`: {error}", job.id))?;
        }
        if job.every_minutes == 0 {
            return Err(format!(
                "backup job `{}` must run at least every minute",
                job.id
            ));
        }
        match &job.destination {
            Destination::Local { path } if path.trim().is_empty() => {
                return Err(format!("backup job `{}` has an empty local path", job.id));
            }
            Destination::S3 {
                endpoint, bucket, ..
            } => {
                if endpoint.trim().is_empty() || bucket.trim().is_empty() {
                    return Err(format!(
                        "backup job `{}` needs an S3 endpoint and bucket",
                        job.id
                    ));
                }
            }
            _ => {}
        }
        if let Destination::Restic {
            repository,
            password_file,
            binary,
        } = &job.destination
        {
            if repository.trim().is_empty()
                || password_file.trim().is_empty()
                || binary.trim().is_empty()
            {
                return Err(format!(
                    "backup job `{}` needs a restic repository, password file, and binary",
                    job.id
                ));
            }
            if job.encryption.is_some() {
                return Err(format!(
                    "backup job `{}` should not use age encryption with restic",
                    job.id
                ));
            }
        }
        for name in &job.exclude_collections {
            if name.is_empty() || name.len() > 200 || name.contains('\0') {
                return Err(format!(
                    "backup job `{}` has an invalid excluded collection name",
                    job.id
                ));
            }
        }
        if let Some(Encryption::Age { recipient_file }) = &job.encryption {
            if recipient_file.trim().is_empty() {
                return Err(format!(
                    "backup job `{}` has an empty age recipient file",
                    job.id
                ));
            }
        }
    }
    Ok(())
}

impl BackupManager {
    pub fn open(data_root: &Path, databases: Arc<Databases>) -> Result<Arc<Self>, String> {
        let config_path = std::env::var_os("NONODB_BACKUP_CONFIG")
            .map(PathBuf::from)
            .unwrap_or_else(|| data_root.join("backups.json"));
        let state_path = config_path.with_file_name("backups-state.json");
        let staging_root = std::env::var_os("NONODB_BACKUP_STAGING")
            .map(PathBuf::from)
            .unwrap_or_else(|| data_root.join(".backup-staging"));
        let key_dir = std::env::var_os("NONODB_BACKUP_KEY_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| data_root.join("backup-keys"));
        let default_local_path = data_root.join("backups");
        let default_restic_repository = data_root.join("restic-repo");
        if let Err(error) = std::fs::create_dir_all(&key_dir) {
            return Err(format!(
                "create backup key dir {}: {error}",
                key_dir.display()
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&key_dir, std::fs::Permissions::from_mode(0o700));
        }
        let config = load_config(&config_path)?;
        let mut state = load_state(&state_path)?;
        for job_state in state.jobs.values_mut() {
            if job_state.running {
                job_state.running = false;
                job_state.last_status = "interrupted".into();
                job_state.last_error = Some("daemon restarted while the job was running".into());
            }
        }
        Ok(Arc::new(Self {
            config_path,
            state_path,
            staging_root,
            key_dir,
            default_local_path,
            default_restic_repository,
            databases,
            inner: Mutex::new(Inner { config, state }),
            execution: tokio::sync::Mutex::new(()),
        }))
    }

    pub fn start_scheduler(self: &Arc<Self>) {
        let interval = std::env::var("NONODB_BACKUP_SCHEDULER_INTERVAL")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(15);
        let manager = self.clone();
        tokio::spawn(async move {
            loop {
                // Cluster control-plane replication gives every node the same
                // backup jobs, but only the current primary may execute them.
                if crate::replicator::writable() {
                    let due = manager.due_jobs();
                    for id in due {
                        manager.execute(&id).await;
                    }
                }
                tokio::time::sleep(Duration::from_secs(interval)).await;
            }
        });
    }

    /// Cluster control-plane snapshot. It contains job definitions and run
    /// state, not backup artifacts or secret values (S3 keys are env names).
    pub fn control_snapshot(&self) -> Value {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        json!({
            "config": inner.config,
            "state": inner.state,
        })
    }

    /// Replaces local backup configuration/state from a replicated control
    /// snapshot. Running jobs are marked interrupted because the execution
    /// thread belongs to the previous owner.
    pub fn apply_control_snapshot(&self, value: &Value) -> Result<(), String> {
        let config_value = value
            .get("config")
            .ok_or("control backup snapshot is missing `config`")?;
        let state_value = value
            .get("state")
            .ok_or("control backup snapshot is missing `state`")?;
        let mut config: BackupConfig = serde_json::from_value(config_value.clone())
            .map_err(|error| format!("parse replicated backup config: {error}"))?;
        if config.version != CONFIG_VERSION {
            return Err(format!(
                "unsupported replicated backup config version {} (expected {})",
                config.version, CONFIG_VERSION
            ));
        }
        validate_config(&config)?;
        // Keep deterministic ordering for stable snapshots.
        config.jobs.sort_by(|a, b| a.id.cmp(&b.id));
        let mut state: StateFile = serde_json::from_value(state_value.clone())
            .map_err(|error| format!("parse replicated backup state: {error}"))?;
        for job_state in state.jobs.values_mut() {
            if job_state.running {
                job_state.running = false;
                job_state.last_status = "interrupted".into();
                job_state.last_error = Some("control plane ownership changed".into());
            }
        }
        {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            let same = serde_json::to_value(&inner.config).ok()
                == serde_json::to_value(&config).ok()
                && serde_json::to_value(&inner.state).ok() == serde_json::to_value(&state).ok();
            if same {
                return Ok(());
            }
            atomic_json(&self.config_path, &config)?;
            atomic_json(&self.state_path, &state)?;
            inner.config = config;
            inner.state = state;
        }
        Ok(())
    }

    fn due_jobs(&self) -> Vec<String> {
        let now = now_unix();
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner
            .config
            .jobs
            .iter()
            .filter(|job| job.enabled)
            .filter_map(|job| {
                let state = inner.state.jobs.get(&job.id);
                if state.is_some_and(|state| state.running) {
                    return None;
                }
                let next = state.map(|state| state.next_run_unix).unwrap_or(0);
                (next == 0 || next <= now).then(|| job.id.clone())
            })
            .collect()
    }

    pub fn view(&self) -> Value {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let jobs: Vec<Value> = inner
            .config
            .jobs
            .iter()
            .map(|job| self.job_view(job, &inner))
            .collect();
        json!({
            "config_path": self.config_path.display().to_string(),
            "staging_path": self.staging_root.display().to_string(),
            "key_dir": self.key_dir.display().to_string(),
            "default_identity_file": self.key_dir.join("backup-identity.txt").display().to_string(),
            "default_recipient_file": self.key_dir.join("backup-recipient.txt").display().to_string(),
            "default_restic_password_file": self.key_dir.join("restic-password").display().to_string(),
            "default_local_path": self.default_local_path.display().to_string(),
            "default_restic_repository": self.default_restic_repository.display().to_string(),
            "jobs": jobs,
        })
    }

    fn job_view(&self, job: &BackupJob, inner: &Inner) -> Value {
        let state = inner.state.jobs.get(&job.id).cloned().unwrap_or_default();
        json!({
            "job": job,
            "state": state,
        })
    }

    fn save(&self, inner: &Inner) -> Result<(), String> {
        atomic_json(&self.config_path, &inner.config)?;
        atomic_json(&self.state_path, &inner.state)
    }

    pub fn upsert(&self, job: BackupJob) -> Result<Value, String> {
        validate_job_id(&job.id)?;
        if job.every_minutes == 0 {
            return Err("every_minutes must be greater than zero".into());
        }
        let config = BackupConfig {
            version: CONFIG_VERSION,
            jobs: vec![job.clone()],
        };
        validate_config(&config)?;
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(existing) = inner.config.jobs.iter_mut().find(|item| item.id == job.id) {
            *existing = job.clone();
        } else {
            inner.config.jobs.push(job.clone());
        }
        let state = inner.state.jobs.entry(job.id.clone()).or_default();
        if state.next_run_unix == 0 {
            state.next_run_unix = now_unix() + job.every_minutes * 60;
        }
        self.save(&inner)?;
        Ok(self.job_view(&job, &inner))
    }

    pub fn delete(&self, id: &str) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let before = inner.config.jobs.len();
        inner.config.jobs.retain(|job| job.id != id);
        if inner.config.jobs.len() == before {
            return Err(format!("unknown backup job `{id}`"));
        }
        inner.state.jobs.remove(id);
        self.save(&inner)
    }

    pub fn run_now(self: &Arc<Self>, id: &str) -> Result<Value, String> {
        let job = {
            let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            let job = inner
                .config
                .jobs
                .iter()
                .find(|job| job.id == id)
                .cloned()
                .ok_or_else(|| format!("unknown backup job `{id}`"))?;
            if inner.state.jobs.get(id).is_some_and(|state| state.running) {
                return Err(format!("backup job `{id}` is already running"));
            }
            job
        };
        if !job.enabled {
            return Err(format!("backup job `{id}` is disabled"));
        }
        {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            let state = inner.state.jobs.entry(id.to_string()).or_default();
            state.running = true;
            state.last_status = "queued".into();
            state.last_error = None;
            self.save(&inner)?;
        }
        let manager = self.clone();
        let task_id = id.to_string();
        tokio::spawn(async move {
            manager.execute(&task_id).await;
        });
        Ok(json!({ "id": id, "started": true }))
    }

    async fn execute(self: &Arc<Self>, id: &str) {
        let _guard = self.execution.lock().await;
        let job = {
            let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            let Some(job) = inner.config.jobs.iter().find(|job| job.id == id).cloned() else {
                return;
            };
            let state = inner.state.jobs.entry(id.to_string()).or_default();
            state.running = true;
            state.last_status = "running".into();
            state.last_error = None;
            let _ = self.save(&inner);
            job
        };

        let started = std::time::Instant::now();
        let result = self.run_job(&job).await;
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let state = inner.state.jobs.entry(id.to_string()).or_default();
        state.running = false;
        if let Err(error) = &result {
            if is_compacting_job_error(error) {
                // The database is being compacted online and will be available
                // shortly. Keep the job scheduled instead of recording a
                // failure or a NOT_RUN refusal.
                state.last_status = "deferred".into();
                state.last_error = Some(error.clone());
                state.next_run_unix = now_unix().saturating_add(DATABASE_COMPACTING_DEFER_SECS);
                tracing::info!(job = %id, %error, "backup deferred while database is compacted");
                let _ = self.save(&inner);
                return;
            }
        }
        state.last_run_unix = now_unix();
        state.next_run_unix = now_unix().saturating_add(job.every_minutes * 60);
        state.last_duration_ms = started.elapsed().as_millis() as u64;
        match result {
            Ok((size, destination)) => {
                state.last_status = "ok".into();
                state.last_error = None;
                state.last_size_bytes = size;
                state.last_destination = destination;
                tracing::info!(job = %id, databases = %job.database_list().join(","), bytes = size, "backup completed");
            }
            Err(error) => {
                if is_typed_job_error(&error) {
                    // Fail closed: the sharded capture could not prove complete
                    // coverage, so the run is recorded as NOT_RUN, not as a
                    // successful or partial backup.
                    state.last_status = "not_run".into();
                    state.last_error = Some(format!("NOT_RUN {error}"));
                    tracing::error!(job = %id, %error, "backup refused (NOT_RUN)");
                } else {
                    state.last_status = "error".into();
                    state.last_error = Some(error.clone());
                    tracing::error!(job = %id, database = %job.database, %error, "backup failed");
                }
            }
        }
        let _ = self.save(&inner);
    }

    async fn run_job(&self, job: &BackupJob) -> Result<(u64, String), String> {
        let databases = job.database_list();
        let multi = databases.len() > 1;
        let stamp = now_ms();
        let mut total = 0u64;
        let mut first_destination = String::new();

        // Split the run so every database that owns nested sharded collections
        // is captured all-or-nothing before any of those archives is
        // published. A refusal therefore cannot leave a backup that looks
        // complete but silently lacks shards.
        let mut sharded = Vec::new();
        let mut plain = Vec::new();
        for database in &databases {
            let source = self.databases.root().join(database);
            let nested = backup_tree::nested_sharded_dirs(&source)
                .map_err(|e| format!("database `{database}`: read database root: {e}"))?;
            if nested.is_empty() {
                plain.push(database.clone());
            } else {
                sharded.push((database.clone(), nested));
            }
        }
        if !sharded.is_empty() {
            let staged = self
                .stage_sharded_databases(job, &sharded, stamp, multi)
                .await?;
            let mut published = Vec::with_capacity(staged.len());
            for item in &staged {
                let (size, destination) = self.publish_sharded(job, item, stamp, multi).await?;
                total = total.saturating_add(size);
                published.push(destination.clone());
                if first_destination.is_empty() {
                    first_destination = destination;
                }
            }
            tracing::info!(
                job = %job.id,
                databases = sharded.len(),
                shards = staged.iter().map(|item| item.shards).sum::<u64>(),
                documents = staged.iter().map(|item| item.documents).sum::<u64>(),
                "scheduled sharded backup published"
            );
        }
        for database in &plain {
            let (size, destination) = self
                .run_database_job(job, database, stamp, multi)
                .await
                .map_err(|error| {
                    if is_compacting_job_error(&error) {
                        error
                    } else {
                        format!("database `{database}`: {error}")
                    }
                })?;
            total = total.saturating_add(size);
            if first_destination.is_empty() {
                first_destination = destination;
            }
        }
        if let Destination::Local { path } = &job.destination {
            self.prune_local(&PathBuf::from(path).join(&job.id), job.keep_last)?;
        }
        let destination = if multi {
            match &job.destination {
                Destination::Local { path } => {
                    format!("{} ({} databases)", path, databases.len())
                }
                Destination::S3 { bucket, prefix, .. } => format!(
                    "s3://{bucket}/{} ({} databases)",
                    prefix.trim_matches('/'),
                    databases.len()
                ),
                Destination::Restic { repository, .. } => {
                    format!("restic:{repository} ({} databases)", databases.len())
                }
            }
        } else {
            first_destination
        };
        Ok((total, destination))
    }

    /// Captures every database that owns nested sharded collections into one
    /// verified archive per database. Nothing is published unless every
    /// database in the list staged completely.
    async fn stage_sharded_databases(
        &self,
        job: &BackupJob,
        sharded: &[(String, Vec<(String, PathBuf)>)],
        stamp: u64,
        _multi: bool,
    ) -> Result<Vec<StagedSharded>, String> {
        let mut staged = Vec::with_capacity(sharded.len());
        for (database, nested) in sharded {
            let primary = nested
                .first()
                .map(|(name, _)| name.clone())
                .unwrap_or_else(|| "*".into());
            let collections: Vec<String> = nested.iter().map(|(name, _)| name.clone()).collect();
            let refuse = |reason: &str, detail: &str| {
                typed_sharded_refusal(database, Some(&primary), reason, detail)
            };
            if matches!(job.destination, Destination::Restic { .. }) {
                return Err(refuse(
                    "restic_unsupported",
                    "restic destinations do not carry sharded catalogs; use local or S3",
                ));
            }
            if !job.exclude_collections.is_empty() {
                return Err(refuse(
                    "exclude_collections_unsupported",
                    &format!(
                        "excluded={} cannot be applied without dropping complete shard directories",
                        job.exclude_collections.join(",")
                    ),
                ));
            }
            if job.compression == Compression::Gzip {
                return Err(refuse(
                    "compression_gzip_unsupported",
                    "sharded databases are archived with zstd; drop the gzip option",
                ));
            }
            if let Some(Encryption::Age { recipient_file }) = &job.encryption {
                if let Err((reason, detail)) =
                    self.check_recipient_outside(job, Path::new(recipient_file), database)
                {
                    return Err(refuse(reason, &detail));
                }
            }

            let source = self.databases.root().join(database);
            let staging = self
                .staging_root
                .join(format!("{}-{stamp}-{database}-sharded", job.id));
            std::fs::create_dir_all(&staging)
                .map_err(|e| format!("create staging {}: {e}", staging.display()))?;
            let guard = StagingGuard(staging.clone());
            let image_root = staging.join("image");
            let started = std::time::Instant::now();

            // Capture through the handles already open in this process. A
            // second (read-only) open of the same environment is refused by
            // heed, so the scheduled job must never open the database or its
            // shards again.
            let runtime = match self.databases.get(database).await {
                Ok(runtime) => runtime,
                Err(error) if error.code == "database_compacting" => {
                    return Err(compacting_deferral(database, &error.message));
                }
                Err(error) => return Err(refuse("database_open_failed", &error.message)),
            };
            let store = runtime.store.clone();
            let mut handles = Vec::with_capacity(nested.len());
            for (collection, _) in nested {
                let handle =
                    nonodb_core::shard::ShardedCollection::open_shared(&source, collection)
                        .map_err(|error| {
                            let error = error.to_string();
                            let reason = if error.contains("missing shard") {
                                "missing_shard"
                            } else {
                                "shard_open_failed"
                            };
                            refuse(reason, &error)
                        })?;
                handles.push(handle);
            }
            let mut shard_paths = Vec::new();
            for (collection_index, handle) in handles.iter().enumerate() {
                for shard_index in 0..handle.catalog().shards.len() {
                    if let Some(path) = handle.shard_dir(shard_index) {
                        shard_paths.push((collection_index, shard_index, path));
                    }
                }
            }
            let source_task = source.clone();
            let image_task = image_root.clone();
            let name = database.clone();
            let with_sidecars = job.include_search_sidecars;
            let database_root = canonical_or_lexical(&source);
            let manifest = tokio::task::spawn_blocking(move || {
                let copier = |from: &Path, to: &Path| -> Result<(), String> {
                    let from_abs = canonical_or_lexical(from);
                    if from_abs == database_root {
                        let file = store
                            .copy_to_file(to, CompactionOption::Enabled)
                            .map_err(|e| e.to_string())?;
                        return file.sync_all().map_err(|e| e.to_string());
                    }
                    for (collection_index, shard_index, path) in &shard_paths {
                        if canonical_or_lexical(path) == from_abs {
                            return handles[*collection_index]
                                .copy_shard_to(*shard_index, to)
                                .map_err(|e| e.to_string());
                        }
                    }
                    Err(format!(
                        "env_not_open path={} online backup only copies handles it already holds",
                        from.display()
                    ))
                };
                backup_tree::image_for_database_with(
                    &source_task,
                    &image_task,
                    &name,
                    with_sidecars,
                    Some(&copier),
                )
            })
            .await
            .map_err(|e| format!("backup tree task: {e}"))?
            .map_err(|error| {
                let reason = ["missing_shard", "catalog_changed", "catalog_mismatch"]
                    .iter()
                    .find(|kind| error.starts_with(**kind))
                    .copied()
                    .unwrap_or("shard_capture_failed");
                refuse(reason, &error)
            })?;

            // Always verify the staged tree, not only when `verify` is on:
            // this is what proves every catalog shard was copied and hashed.
            let image_task = image_root.clone();
            let name = database.clone();
            let allow_missing_search = !job.include_search_sidecars;
            let verification = tokio::task::spawn_blocking(move || {
                verify_sharded_image(&image_task, &name, allow_missing_search)
            })
            .await
            .map_err(|e| format!("backup verify task: {e}"))?
            .map_err(|error| refuse("shard_verification_failed", &error))?;

            let mut report =
                backup_tree::tree_report(&source, &manifest, &image_root, started.elapsed());
            report["verification"] = verification.clone();
            report["collections"] = json!(collections);
            let plain = staging.join("backup.zst");
            archive::create(&image_root, &plain, report, &archive::Budget::default())
                .map_err(|error| refuse("archive_create_failed", &error))?;
            let mut report = archive::read_report(&plain)
                .map_err(|error| refuse("archive_report_invalid", &error))?;

            if job.verify {
                let extracted = staging.join("verify-tree");
                let plain_task = plain.clone();
                let extract_task = extracted.clone();
                let result = tokio::task::spawn_blocking(move || {
                    let summary = archive::extract(&plain_task, &extract_task)?;
                    Ok::<Value, String>(summary)
                })
                .await
                .map_err(|e| format!("backup verify task: {e}"))?;
                let extract = result.map_err(|error| refuse("archive_verify_failed", &error))?;
                let name = database.clone();
                let verify_tree = extracted.clone();
                let deep = tokio::task::spawn_blocking(move || {
                    verify_sharded_image(&verify_tree, &name, allow_missing_search)
                })
                .await
                .map_err(|e| format!("backup verify task: {e}"))?
                .map_err(|error| refuse("archive_verify_failed", &error))?;
                if deep["shards"] != report["shards"] {
                    return Err(refuse(
                        "archive_verify_failed",
                        &format!(
                            "shards expected={} verified={}",
                            report["shards"], deep["shards"]
                        ),
                    ));
                }
                report["archive_verify"] = json!({
                    "status": "ok",
                    "files": extract["files"],
                    "bytes": extract["bytes"],
                    "shards": deep["shards"],
                    "documents": deep["documents"],
                    "shard_hashes_checked": extract["shard_hashes_checked"],
                });
                let _ = std::fs::remove_dir_all(&extracted);
            }

            let mut archive_path = plain.clone();
            if let Some(Encryption::Age { recipient_file }) = &job.encryption {
                let encrypted = staging.join("backup.zst.age");
                report =
                    archive_age::encrypt(&plain, &encrypted, Path::new(recipient_file), report)
                        .map_err(|error| refuse("encrypt_failed", &error))?;
                report["encryption"]["identity_included"] = json!(false);
                report["encryption"]["key_inside_source"] = json!(false);
                std::fs::remove_file(&plain)
                    .map_err(|e| format!("remove plaintext archive: {e}"))?;
                archive_path = encrypted;
            }
            if let Ok(meta) = std::fs::metadata(&archive_path) {
                report["archive_size_bytes"] = json!(meta.len());
            }
            let shards = verification["shards"].as_u64().unwrap_or(0);
            let documents = verification["documents"].as_u64().unwrap_or(0);
            staged.push(StagedSharded {
                database: database.clone(),
                archive: archive_path,
                report,
                shards,
                documents,
                _guard: guard,
            });
        }
        Ok(staged)
    }

    /// Publishes one staged sharded archive and its public report sidecar.
    async fn publish_sharded(
        &self,
        job: &BackupJob,
        item: &StagedSharded,
        stamp: u64,
        multi: bool,
    ) -> Result<(u64, String), String> {
        let archive_name = item
            .archive
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or("staged archive has no file name")?;
        let report_path = item
            .archive
            .with_file_name(format!("{archive_name}.report.json"));
        atomic_json(&report_path, &item.report)?;
        let size = std::fs::metadata(&item.archive)
            .map_err(|e| format!("stat {}: {e}", item.archive.display()))?
            .len();
        let destination = match &job.destination {
            Destination::Local { path } => {
                let base = PathBuf::from(path).join(&job.id).join(stamp.to_string());
                let out_dir = if multi {
                    base.join(&item.database)
                } else {
                    base
                };
                std::fs::create_dir_all(&out_dir)
                    .map_err(|e| format!("create backup destination {}: {e}", out_dir.display()))?;
                let out = out_dir.join(archive_name);
                std::fs::copy(&item.archive, &out)
                    .map_err(|e| format!("copy backup to {}: {e}", out.display()))?;
                std::fs::copy(&report_path, archive::report_path(&out))
                    .map_err(|e| format!("copy backup report to {}: {e}", out.display()))?;
                out.display().to_string()
            }
            Destination::S3 {
                endpoint,
                bucket,
                region,
                prefix,
                access_key_env,
                secret_key_env,
                session_token_env,
            } => {
                let key_prefix = format!("{}/{}/{}", prefix.trim_matches('/'), job.id, stamp)
                    .trim_start_matches('/')
                    .to_string();
                let key_prefix = if multi {
                    path_join(&key_prefix, &item.database)
                } else {
                    key_prefix
                };
                let archive_key = path_join(&key_prefix, archive_name);
                s3_put(
                    endpoint,
                    bucket,
                    region,
                    &archive_key,
                    &item.archive,
                    access_key_env,
                    secret_key_env,
                    session_token_env.as_deref(),
                )
                .await?;
                let report_key = path_join(&key_prefix, &format!("{archive_name}.report.json"));
                s3_put(
                    endpoint,
                    bucket,
                    region,
                    &report_key,
                    &report_path,
                    access_key_env,
                    secret_key_env,
                    session_token_env.as_deref(),
                )
                .await?;
                format!("s3://{bucket}/{archive_key}")
            }
            Destination::Restic { .. } => {
                return Err(typed_sharded_refusal(
                    &item.database,
                    None,
                    "restic_unsupported",
                    "restic destinations do not carry sharded catalogs",
                ))
            }
        };
        Ok((size, destination))
    }

    /// The age identity never enters the backup path, so the only key material
    /// a scheduled job touches is the public recipient file. It must live
    /// outside the captured database, the staging tree and the destination.
    fn check_recipient_outside(
        &self,
        job: &BackupJob,
        recipient: &Path,
        database: &str,
    ) -> Result<(), (&'static str, String)> {
        if !recipient.is_file() {
            return Err((
                "missing_recipient",
                format!("recipient file {} is not readable", recipient.display()),
            ));
        }
        let recipient_abs = canonical_or_lexical(recipient);
        let source = canonical_or_lexical(&self.databases.root().join(database));
        if recipient_abs.starts_with(&source) {
            return Err((
                "key_inside_source",
                format!(
                    "recipient {} is inside database root {}",
                    recipient_abs.display(),
                    source.display()
                ),
            ));
        }
        let staging = canonical_or_lexical(&self.staging_root);
        if recipient_abs.starts_with(&staging) {
            return Err((
                "key_inside_staging",
                format!(
                    "recipient {} is inside the backup staging root {}",
                    recipient_abs.display(),
                    staging.display()
                ),
            ));
        }
        if let Destination::Local { path } = &job.destination {
            let destination = canonical_or_lexical(&PathBuf::from(path).join(&job.id));
            if recipient_abs.starts_with(&destination) {
                return Err((
                    "key_inside_destination",
                    format!(
                        "recipient {} is inside the backup destination {}",
                        recipient_abs.display(),
                        destination.display()
                    ),
                ));
            }
        }
        Ok(())
    }

    async fn run_database_job(
        &self,
        job: &BackupJob,
        database: &str,
        stamp: u64,
        multi: bool,
    ) -> Result<(u64, String), String> {
        let runtime = self.databases.get(database).await.map_err(|error| {
            if error.code == "database_compacting" {
                compacting_deferral(database, &error.message)
            } else {
                error.message
            }
        })?;
        let store = runtime.store.clone();
        let staging = self
            .staging_root
            .join(format!("{}-{stamp}", job.id))
            .join(database);
        std::fs::create_dir_all(&staging)
            .map_err(|e| format!("create staging {}: {e}", staging.display()))?;
        let _guard = StagingGuard(staging.clone());
        let plain = staging.join("data.mdb");
        let restic = matches!(job.destination, Destination::Restic { .. });
        let filtering = !job.exclude_collections.is_empty();
        let copy_store = store.clone();
        let copy_path = plain.clone();
        tokio::task::spawn_blocking(move || -> Result<(), String> {
            let option = if restic || filtering {
                CompactionOption::Disabled
            } else {
                CompactionOption::Enabled
            };
            let file = copy_store
                .copy_to_file(&copy_path, option)
                .map_err(|e| e.to_string())?;
            file.sync_all().map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| format!("backup copy task: {e}"))??;

        if filtering {
            let staging_path = staging.clone();
            let excluded = job.exclude_collections.clone();
            tokio::task::spawn_blocking(move || filter_excluded(&staging_path, &excluded))
                .await
                .map_err(|e| format!("backup filter task: {e}"))??;
        }

        let mut sidecar_files = if job.include_search_sidecars && !filtering {
            let source = self.databases.root().join(database);
            let target = staging.clone();
            tokio::task::spawn_blocking(move || copy_search_sidecars(&source, &target))
                .await
                .map_err(|e| format!("backup sidecar task: {e}"))??
        } else {
            Vec::new()
        };

        let verify_staging = |staging: &Path| -> Result<(), String> {
            if filtering {
                verify::verify_data_dir_allow_missing_search(staging)
                    .map(|_| ())
                    .map_err(|e| format!("verify: {e}"))
            } else {
                verify::verify_data_dir(staging)
                    .map(|_| ())
                    .map_err(|e| format!("verify: {e}"))
            }
        };

        if let Destination::Restic {
            repository,
            password_file,
            binary,
        } = &job.destination
        {
            if job.verify {
                verify_staging(&staging)?;
            }
            let size = std::fs::metadata(&plain).map_err(|e| e.to_string())?.len();
            let repo = repository.clone();
            let task_repo = repo.clone();
            let password_file = password_file.clone();
            let binary = binary.clone();
            let job_id = job.id.clone();
            let database = database.to_string();
            let keep_last = job.keep_last;
            let verify_repo = job.verify;
            let data_file = plain.clone();
            let restic_sidecars: Vec<PathBuf> = sidecar_files
                .iter()
                .map(|relative| staging.join(relative))
                .collect();
            let mut info_manifest =
                BackupManifest::from_backup(&staging, &database).map_err(|e| e.to_string())?;
            info_manifest.job_id = job.id.clone();
            info_manifest.excluded_collections = job.exclude_collections.clone();
            backup_info::write(&staging, &info_manifest).map_err(|e| e.to_string())?;
            let info_file = staging.join(backup_info::INFO_FILE);
            tokio::task::spawn_blocking(move || {
                restic_backup(
                    &binary,
                    &task_repo,
                    &password_file,
                    &job_id,
                    &database,
                    keep_last,
                    verify_repo,
                    &data_file,
                    &info_file,
                    &restic_sidecars,
                )
            })
            .await
            .map_err(|e| format!("restic task: {e}"))??;
            return Ok((size, format!("restic:{repo}")));
        }

        let mut manifest =
            BackupManifest::from_backup(&staging, database).map_err(|e| e.to_string())?;
        manifest.job_id = job.id.clone();
        manifest.excluded_collections = job.exclude_collections.clone();
        verify::write_manifest(&staging, &manifest).map_err(|e| e.to_string())?;
        if job.verify {
            verify_staging(&staging)?;
        }

        if job.compression == Compression::Gzip {
            let compressed = staging.join("data.mdb.gz");
            backup_compress::gzip_file(&plain, &compressed).map_err(|e| e.to_string())?;
            std::fs::remove_file(&plain).map_err(|e| e.to_string())?;
            manifest.plain_sha256 = Some(manifest.sha256.clone());
            manifest.plain_size = Some(manifest.data_size);
            manifest.data_file = "data.mdb.gz".into();
            manifest.data_size = std::fs::metadata(&compressed)
                .map_err(|e| e.to_string())?
                .len();
            manifest.sha256 = verify::sha256_file(&compressed).map_err(|e| e.to_string())?;
            manifest.compression = Some(BackupCompression {
                kind: "gzip".into(),
            });
            verify::write_manifest(&staging, &manifest).map_err(|e| e.to_string())?;
        }

        if let Some(Encryption::Age { recipient_file }) = &job.encryption {
            let recipient = backup_crypto::read_key_file(Path::new(recipient_file))
                .map_err(|e| e.to_string())?;
            let source = staging.join(&manifest.data_file);
            let encrypted_name = format!("{}.age", manifest.data_file);
            let encrypted = staging.join(&encrypted_name);
            backup_crypto::encrypt_file(&source, &encrypted, &recipient)
                .map_err(|e| e.to_string())?;
            let enc_size = std::fs::metadata(&encrypted)
                .map_err(|e| e.to_string())?
                .len();
            let enc_sha = verify::sha256_file(&encrypted).map_err(|e| e.to_string())?;
            std::fs::remove_file(&source).map_err(|e| e.to_string())?;
            if !sidecar_files.is_empty() {
                let staging_path = staging.clone();
                let files = sidecar_files.clone();
                let recipient = recipient.clone();
                sidecar_files = tokio::task::spawn_blocking(move || {
                    encrypt_search_sidecars(&staging_path, &files, &recipient)
                })
                .await
                .map_err(|e| format!("backup sidecar encryption task: {e}"))??;
            }
            if manifest.plain_sha256.is_none() {
                manifest.plain_sha256 = Some(manifest.sha256.clone());
                manifest.plain_size = Some(manifest.data_size);
            }
            manifest.data_file = encrypted_name;
            manifest.data_size = enc_size;
            manifest.sha256 = enc_sha;
            manifest.encryption = Some(BackupEncryption { kind: "age".into() });
            verify::write_manifest(&staging, &manifest).map_err(|e| e.to_string())?;
        }
        backup_info::write(&staging, &manifest).map_err(|e| e.to_string())?;

        let payload = staging.join(&manifest.data_file);
        let destination = match &job.destination {
            Destination::Local { path } => {
                let root = PathBuf::from(path);
                let out = root.join(&job.id).join(stamp.to_string());
                let out = if multi { out.join(database) } else { out };
                std::fs::create_dir_all(&out)
                    .map_err(|e| format!("create backup destination {}: {e}", out.display()))?;
                for name in [&manifest.data_file, "manifest.json", backup_info::INFO_FILE] {
                    std::fs::copy(staging.join(name), out.join(name))
                        .map_err(|e| format!("copy backup to {}: {e}", out.display()))?;
                }
                for name in ["search", "vector-ann"] {
                    let from = staging.join(name);
                    if from.is_dir() {
                        copy_tree(&from, &out.join(name))?;
                    }
                }
                out.display().to_string()
            }
            Destination::Restic { .. } => unreachable!("restic handled before manifest"),
            Destination::S3 {
                endpoint,
                bucket,
                region,
                prefix,
                access_key_env,
                secret_key_env,
                session_token_env,
            } => {
                let key_prefix = format!("{}/{}/{}", prefix.trim_matches('/'), job.id, stamp)
                    .trim_start_matches('/')
                    .to_string();
                let key_prefix = if multi {
                    path_join(&key_prefix, database)
                } else {
                    key_prefix
                };
                s3_put(
                    endpoint,
                    bucket,
                    region,
                    &path_join(&key_prefix, &manifest.data_file),
                    &payload,
                    access_key_env,
                    secret_key_env,
                    session_token_env.as_deref(),
                )
                .await?;
                s3_put(
                    endpoint,
                    bucket,
                    region,
                    &path_join(&key_prefix, "manifest.json"),
                    &staging.join("manifest.json"),
                    access_key_env,
                    secret_key_env,
                    session_token_env.as_deref(),
                )
                .await?;
                s3_put(
                    endpoint,
                    bucket,
                    region,
                    &path_join(&key_prefix, backup_info::INFO_FILE),
                    &staging.join(backup_info::INFO_FILE),
                    access_key_env,
                    secret_key_env,
                    session_token_env.as_deref(),
                )
                .await?;
                for relative in &sidecar_files {
                    let relative = relative.to_string_lossy().replace('\\', "/");
                    s3_put(
                        endpoint,
                        bucket,
                        region,
                        &path_join(&key_prefix, &relative),
                        &staging.join(&relative),
                        access_key_env,
                        secret_key_env,
                        session_token_env.as_deref(),
                    )
                    .await?;
                }
                format!("s3://{bucket}/{key_prefix}")
            }
        };
        let _ = std::fs::remove_dir_all(&staging);
        Ok((manifest.data_size, destination))
    }

    fn prune_local(&self, dir: &Path, keep: usize) -> Result<(), String> {
        if keep == 0 {
            return Ok(());
        }
        let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
            .map_err(|e| format!("read {}: {e}", dir.display()))?
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| path.is_dir())
            .collect();
        entries.sort();
        let remove = entries.len().saturating_sub(keep);
        for path in entries.into_iter().take(remove) {
            std::fs::remove_dir_all(&path)
                .map_err(|e| format!("remove old backup {}: {e}", path.display()))?;
        }
        Ok(())
    }
}

/// Copies immutable derived search files into the backup staging directory.
/// Returns relative paths for upload destinations.
fn copy_search_sidecars(source: &Path, target: &Path) -> Result<Vec<PathBuf>, String> {
    let mut files = Vec::new();
    for name in ["search", "vector-ann"] {
        let from = source.join(name);
        if !from.is_dir() {
            continue;
        }
        let to = target.join(name);
        copy_tree_rel(&from, &to, Path::new(name), &mut files)?;
    }
    Ok(files)
}

fn encrypt_search_sidecars(
    source: &Path,
    files: &[PathBuf],
    recipient: &str,
) -> Result<Vec<PathBuf>, String> {
    let mut encrypted = Vec::with_capacity(files.len());
    for relative in files {
        let from = source.join(relative);
        let encrypted_relative = PathBuf::from(format!("{}.age", relative.to_string_lossy()));
        let to = source.join(&encrypted_relative);
        backup_crypto::encrypt_file(&from, &to, recipient)
            .map_err(|e| format!("encrypt sidecar {}: {e}", from.display()))?;
        std::fs::remove_file(&from)
            .map_err(|e| format!("remove plaintext sidecar {}: {e}", from.display()))?;
        encrypted.push(encrypted_relative);
    }
    Ok(encrypted)
}

fn canonical_or_lexical(path: &Path) -> PathBuf {
    if let Ok(canonical) = std::fs::canonicalize(path) {
        return canonical;
    }
    if let (Some(parent), Some(name)) = (path.parent(), path.file_name()) {
        if let Ok(canonical) = std::fs::canonicalize(parent) {
            return canonical.join(name);
        }
    }
    path.to_path_buf()
}

/// Proves that a staged image contains every catalog shard with the recorded
/// checksum and document count. Any missing, extra or changed shard is a typed
/// refusal, never a smaller backup.
fn verify_sharded_image(
    image_root: &Path,
    database: &str,
    allow_missing_search: bool,
) -> Result<Value, String> {
    let manifest_path = image_root.join("manifest.json");
    let raw = std::fs::read(&manifest_path).map_err(|e| {
        format!(
            "manifest_missing path={} error={e}",
            manifest_path.display()
        )
    })?;
    let manifest: Value = serde_json::from_slice(&raw).map_err(|e| {
        format!(
            "manifest_invalid path={} error={e}",
            manifest_path.display()
        )
    })?;
    let entry = manifest["entries"]
        .as_array()
        .and_then(|entries| entries.first())
        .ok_or_else(|| "manifest_invalid error=no entries".to_string())?;
    let database_root = image_root.join(database);
    let report = if allow_missing_search {
        verify::verify_data_dir_allow_missing_search(&database_root)
    } else {
        verify::verify_data_dir(&database_root)
    }
    .map_err(|e| e.to_string())?;
    let nested = entry["sharded"].as_array().cloned().unwrap_or_default();
    if nested.is_empty() && report.sharded.is_empty() {
        return Err(format!("no_sharded_collections database={database}"));
    }
    let mut total_shards = 0u64;
    let mut total_documents = 0u64;
    for item in &nested {
        let name = item["name"]
            .as_str()
            .ok_or_else(|| "manifest_invalid error=sharded entry has no name".to_string())?;
        let checked = report
            .sharded
            .get(name)
            .ok_or_else(|| format!("missing_shard collection={name} verified_tree=absent"))?;
        if let Some(expected) = item["catalog"]["sha256"].as_str() {
            if checked.catalog_sha256 != expected {
                return Err(format!(
                    "catalog_hash_mismatch collection={name} expected={expected} actual={}",
                    checked.catalog_sha256
                ));
            }
        }
        let expected_shards = item["shards"].as_array().cloned().unwrap_or_default();
        if expected_shards.len() != checked.shards.len() {
            return Err(format!(
                "shard_count_mismatch collection={name} manifest={} verified={}",
                expected_shards.len(),
                checked.shards.len()
            ));
        }
        let by_path: BTreeMap<&str, &verify::ShardVerification> = checked
            .shards
            .iter()
            .map(|shard| (shard.path.as_str(), shard))
            .collect();
        for shard in &expected_shards {
            let path = shard["path"].as_str().ok_or_else(|| {
                format!("manifest_invalid error=collection {name} shard has no path")
            })?;
            let actual = by_path
                .get(path)
                .ok_or_else(|| format!("missing_shard collection={name} shard={path}"))?;
            let expected_sha = shard["sha256"].as_str().unwrap_or("");
            if actual.sha256 != expected_sha {
                return Err(format!(
                    "shard_hash_mismatch collection={name} shard={path} expected={expected_sha} actual={}",
                    actual.sha256
                ));
            }
            let expected_documents = shard["documents"].as_u64().unwrap_or(0);
            if actual.documents != expected_documents {
                return Err(format!(
                    "shard_count_mismatch collection={name} shard={path} expected={expected_documents} actual={}",
                    actual.documents
                ));
            }
            let file = database_root.join(path).join("data.mdb");
            let on_disk = verify::sha256_file(&file).map_err(|e| {
                format!("shard_read_failed collection={name} shard={path} error={e}")
            })?;
            if on_disk != expected_sha {
                return Err(format!(
                    "shard_hash_mismatch collection={name} shard={path} expected={expected_sha} actual={on_disk}"
                ));
            }
            total_shards += 1;
            total_documents += actual.documents;
        }
    }
    Ok(json!({
        "status": "ok",
        "database": database,
        "collections": nested.len(),
        "shards": total_shards,
        "documents": total_documents,
    }))
}

fn copy_tree_rel(
    source: &Path,
    target: &Path,
    relative: &Path,
    files: &mut Vec<PathBuf>,
) -> Result<(), String> {
    std::fs::create_dir_all(target).map_err(|e| e.to_string())?;
    for entry in std::fs::read_dir(source).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let from = entry.path();
        let name = entry.file_name();
        let to = target.join(&name);
        let child = relative.join(&name);
        let ty = entry.file_type().map_err(|e| e.to_string())?;
        if ty.is_dir() {
            copy_tree_rel(&from, &to, &child, files)?;
        } else if ty.is_file() {
            std::fs::copy(&from, &to)
                .map_err(|e| format!("copy sidecar {}: {e}", from.display()))?;
            files.push(child);
        }
    }
    Ok(())
}

fn copy_tree(source: &Path, target: &Path) -> Result<(), String> {
    std::fs::create_dir_all(target).map_err(|e| e.to_string())?;
    for entry in std::fs::read_dir(source).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let from = entry.path();
        let to = target.join(entry.file_name());
        let ty = entry.file_type().map_err(|e| e.to_string())?;
        if ty.is_dir() {
            copy_tree(&from, &to)?;
        } else if ty.is_file() {
            std::fs::copy(&from, &to)
                .map_err(|e| format!("copy sidecar {}: {e}", from.display()))?;
        }
    }
    Ok(())
}

fn filter_excluded(staging: &Path, excluded: &[String]) -> Result<(), String> {
    let data = staging.join("data.mdb");
    let filtered = staging.join("filtered.mdb");
    let work = staging.join("filter-work");
    let len = std::fs::metadata(&data).map_err(|e| e.to_string())?.len();
    let map_size = len
        .saturating_mul(2)
        .max(MAP_SIZE as u64)
        .min(usize::MAX as u64) as usize;
    let map_size = map_size.max(PAGE_SIZE);

    std::fs::create_dir_all(&work).map_err(|e| e.to_string())?;
    std::fs::rename(&data, work.join("data.mdb")).map_err(|e| e.to_string())?;
    {
        // Open the copied environment under a separate path so a later deep
        // verification can open the staging root with read-only options.
        let store = Store::open_with_map_size(&work, map_size).map_err(|e| e.to_string())?;
        for name in excluded {
            store.drop_collection(name).map_err(|e| e.to_string())?;
        }
        let file = store
            .copy_to_file(&filtered, CompactionOption::Enabled)
            .map_err(|e| e.to_string())?;
        file.sync_all().map_err(|e| e.to_string())?;
        let env = store.env().clone();
        drop(store);
        env.prepare_for_closing().wait();
    }
    std::fs::remove_dir_all(&work).map_err(|e| e.to_string())?;
    std::fs::rename(&filtered, &data).map_err(|e| e.to_string())?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn restic_backup(
    binary: &str,
    repository: &str,
    password_file: &str,
    job_id: &str,
    database: &str,
    keep_last: usize,
    verify_repo: bool,
    data_file: &Path,
    info_file: &Path,
    extra_files: &[PathBuf],
) -> Result<(), String> {
    if !Path::new(password_file).is_file() {
        return Err(format!("missing restic password file {password_file}"));
    }
    let base = || {
        let mut command = Command::new(binary);
        command
            .arg("-r")
            .arg(repository)
            .env("RESTIC_PASSWORD_FILE", password_file);
        command
    };

    let check = base()
        .args(["cat", "config"])
        .output()
        .map_err(|e| format!("run restic: {e}"))?;
    if !check.status.success() {
        let init = base()
            .arg("init")
            .output()
            .map_err(|e| format!("run restic init: {e}"))?;
        if !init.status.success() {
            return Err(format!(
                "restic init failed: {}",
                String::from_utf8_lossy(&init.stderr).trim()
            ));
        }
    }

    let safe_database: String = database
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-') {
                ch
            } else {
                '_'
            }
        })
        .collect();
    let tag = format!("nonodb-job-{job_id}-{safe_database}");
    let mut backup_command = base();
    backup_command.arg("backup").arg(data_file).arg(info_file);
    for path in extra_files {
        backup_command.arg(path);
    }
    let backup = backup_command
        .arg("--tag")
        .arg("nonodb")
        .arg("--tag")
        .arg(&tag)
        .output()
        .map_err(|e| format!("run restic backup: {e}"))?;
    if !backup.status.success() {
        return Err(format!(
            "restic backup failed: {}",
            String::from_utf8_lossy(&backup.stderr).trim()
        ));
    }

    if keep_last > 0 {
        let forget = base()
            .arg("forget")
            .arg("--tag")
            .arg(&tag)
            .arg("--keep-last")
            .arg(keep_last.to_string())
            .arg("--prune")
            .output()
            .map_err(|e| format!("run restic forget: {e}"))?;
        if !forget.status.success() {
            return Err(format!(
                "restic forget failed: {}",
                String::from_utf8_lossy(&forget.stderr).trim()
            ));
        }
    }

    if verify_repo {
        let check = base()
            .arg("check")
            .output()
            .map_err(|e| format!("run restic check: {e}"))?;
        if !check.status.success() {
            return Err(format!(
                "restic check failed: {}",
                String::from_utf8_lossy(&check.stderr).trim()
            ));
        }
    }
    Ok(())
}

fn path_join(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.to_string()
    } else {
        format!("{prefix}/{name}")
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn sha256_hex(data: &[u8]) -> String {
    hex(ring::digest::digest(&ring::digest::SHA256, data).as_ref())
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let key = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::sign(&key, data).as_ref().to_vec()
}

fn uri_encode(value: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        let keep = byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'_' | b'.' | b'~')
            || (!encode_slash && byte == b'/');
        if keep {
            out.push(byte as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
async fn s3_put(
    endpoint: &str,
    bucket: &str,
    region: &str,
    key: &str,
    file: &Path,
    access_key_env: &str,
    secret_key_env: &str,
    session_token_env: Option<&str>,
) -> Result<(), String> {
    let access = std::env::var(access_key_env)
        .map_err(|_| format!("missing S3 credential env `{access_key_env}`"))?;
    let secret = std::env::var(secret_key_env)
        .map_err(|_| format!("missing S3 credential env `{secret_key_env}`"))?;
    let session = session_token_env.and_then(|name| std::env::var(name).ok());
    let endpoint = Url::parse(endpoint).map_err(|e| format!("invalid S3 endpoint: {e}"))?;
    let host = match (endpoint.host_str(), endpoint.port()) {
        (Some(host), Some(port)) => format!("{host}:{port}"),
        (Some(host), None) => host.to_string(),
        _ => return Err("S3 endpoint has no host".into()),
    };
    let base = endpoint.path().trim_end_matches('/');
    let canonical_uri = format!("{}/{}/{}", base, bucket, uri_encode(key, false));
    let url = format!("{}://{}{}", endpoint.scheme(), host, canonical_uri);

    let now = time::OffsetDateTime::now_utc();
    let amz_date = format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        now.year(),
        u8::from(now.month()),
        now.day(),
        now.hour(),
        now.minute(),
        now.second()
    );
    let date = amz_date[..8].to_string();
    let payload_hash = "UNSIGNED-PAYLOAD";
    let mut headers = vec![
        ("host".to_string(), host.clone()),
        ("x-amz-content-sha256".to_string(), payload_hash.to_string()),
        ("x-amz-date".to_string(), amz_date.clone()),
    ];
    if let Some(token) = &session {
        headers.push(("x-amz-security-token".to_string(), token.clone()));
    }
    headers.sort_by(|a, b| a.0.cmp(&b.0));
    let canonical_headers = headers
        .iter()
        .map(|(key, value)| format!("{key}:{value}\n"))
        .collect::<String>();
    let signed_headers = headers
        .iter()
        .map(|(key, _)| key.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let canonical_request = format!(
        "PUT\n{}\n\n{}\n{}\n{}",
        canonical_uri, canonical_headers, signed_headers, payload_hash
    );
    let scope = format!("{date}/{region}/s3/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        amz_date,
        scope,
        sha256_hex(canonical_request.as_bytes())
    );
    let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );

    let meta = std::fs::metadata(file).map_err(|e| format!("stat {}: {e}", file.display()))?;
    if meta.len() > 5 * 1024 * 1024 * 1024 {
        return Err(
            "S3 upload is limited to 5 GiB per object; split the backup or use multipart support"
                .into(),
        );
    }
    let file = tokio::fs::File::open(file)
        .await
        .map_err(|e| format!("open {}: {e}", file.display()))?;
    let stream = ReaderStream::new(file);
    let client = reqwest::Client::new();
    let mut request = client
        .put(&url)
        .header("host", host)
        .header("x-amz-content-sha256", payload_hash)
        .header("x-amz-date", amz_date)
        .header("authorization", authorization)
        .header("content-length", meta.len())
        .header("content-type", "application/octet-stream")
        .body(reqwest::Body::wrap_stream(stream));
    if let Some(token) = session {
        request = request.header("x-amz-security-token", token);
    }
    let response = request
        .send()
        .await
        .map_err(|e| format!("S3 upload: {e}"))?;
    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        return Err(format!("S3 upload failed: HTTP {status}: {body}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(include: bool) -> BackupJob {
        BackupJob {
            id: "test".into(),
            database: "default".into(),
            databases: vec!["default".into()],
            enabled: true,
            every_minutes: 60,
            destination: Destination::Local {
                path: "/tmp/nonodb-test-backups".into(),
            },
            encryption: None,
            keep_last: 1,
            verify: false,
            compression: Compression::None,
            include_search_sidecars: include,
            exclude_collections: Vec::new(),
        }
    }

    #[test]
    fn search_sidecars_copy_with_relative_paths() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let target = dir.path().join("target");
        std::fs::create_dir_all(source.join("search").join("abc")).unwrap();
        std::fs::create_dir_all(source.join("vector-ann").join("def")).unwrap();
        std::fs::write(source.join("search/abc/seg-000000.seg"), b"seg").unwrap();
        std::fs::write(source.join("vector-ann/def/ann-000000.ivf"), b"ivf").unwrap();
        let files = copy_search_sidecars(&source, &target).unwrap();
        assert_eq!(
            files,
            vec![
                PathBuf::from("search/abc/seg-000000.seg"),
                PathBuf::from("vector-ann/def/ann-000000.ivf"),
            ]
        );
        assert_eq!(std::fs::read(target.join(&files[0])).unwrap(), b"seg");
    }

    #[test]
    fn sidecars_can_be_encrypted_for_age_backups() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("search/abc")).unwrap();
        std::fs::write(root.join("search/abc/seg-000000.seg"), b"segment").unwrap();
        let (identity, recipient) = backup_crypto::generate_keypair();
        let encrypted = encrypt_search_sidecars(
            root,
            &[PathBuf::from("search/abc/seg-000000.seg")],
            &recipient,
        )
        .unwrap();
        assert_eq!(
            encrypted,
            vec![PathBuf::from("search/abc/seg-000000.seg.age")]
        );
        assert!(!root.join("search/abc/seg-000000.seg").exists());
        let decrypted = root.join("search/abc/decrypted.seg");
        backup_crypto::decrypt_file(&root.join(&encrypted[0]), &decrypted, &identity).unwrap();
        assert_eq!(std::fs::read(decrypted).unwrap(), b"segment");
    }

    #[test]
    fn sidecar_backups_allow_exclusions_and_age_encryption() {
        let mut with_excluded = job(true);
        with_excluded.exclude_collections = vec!["private".into()];
        assert!(validate_config(&BackupConfig {
            version: CONFIG_VERSION,
            jobs: vec![with_excluded],
        })
        .is_ok());

        let mut with_age = job(true);
        with_age.encryption = Some(Encryption::Age {
            recipient_file: "/tmp/recipient.txt".into(),
        });
        assert!(validate_config(&BackupConfig {
            version: CONFIG_VERSION,
            jobs: vec![with_age],
        })
        .is_ok());

        assert!(validate_config(&BackupConfig {
            version: CONFIG_VERSION,
            jobs: vec![job(true)],
        })
        .is_ok());
    }

    #[test]
    fn sidecars_are_enabled_by_default_in_backup_jobs() {
        let raw = serde_json::to_value(job(false)).unwrap();
        let mut object = raw.as_object().unwrap().clone();
        object.remove("include_search_sidecars");
        let parsed: BackupJob = serde_json::from_value(serde_json::Value::Object(object)).unwrap();
        assert!(parsed.include_search_sidecars);
    }

    // ---- Scheduled sharded backups (T12b) -------------------------------

    use nonodb_core::shard::{ShardOptions, ShardedCollection};
    use nonodb_core::CollectionProfile;

    const SHARDS: usize = 10;

    fn sharded_fixture(root: &std::path::Path, database: &str, shards: usize, docs: usize) {
        let db = root.join(database);
        std::fs::create_dir_all(&db).unwrap();
        let store = Store::open(&db).unwrap();
        let local = store
            .create_collection("audit", CollectionProfile::Standard)
            .unwrap();
        local.insert_one(json!({"event": "local"})).unwrap();
        drop(store);
        let sharded = ShardedCollection::create(
            &db,
            "docs",
            ShardOptions {
                shards,
                map_size: 8 * 1024 * 1024,
                ..Default::default()
            },
        )
        .unwrap();
        for index in 0..docs {
            sharded
                .insert_one(json!({"_id": format!("doc-{index:04}"), "v": index}))
                .unwrap();
        }
        drop(sharded);
        for shard in 0..shards {
            let dir = db.join("docs").join(format!("shard-{shard:04}"));
            std::fs::create_dir_all(dir.join("seg")).unwrap();
            std::fs::write(dir.join("seg").join(format!("seg-{shard:06}.seg")), b"seg").unwrap();
            std::fs::write(dir.join(format!("colproj-main-{shard}.bin")), b"proj").unwrap();
        }
    }

    fn sharded_job(id: &str, databases: Vec<&str>, destination: &std::path::Path) -> BackupJob {
        BackupJob {
            id: id.into(),
            database: String::new(),
            databases: databases.into_iter().map(str::to_string).collect(),
            enabled: true,
            every_minutes: 60,
            destination: Destination::Local {
                path: destination.display().to_string(),
            },
            encryption: None,
            keep_last: 5,
            verify: true,
            compression: Compression::None,
            include_search_sidecars: true,
            exclude_collections: Vec::new(),
        }
    }

    fn job_state(manager: &BackupManager, id: &str) -> Value {
        manager.view()["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["job"]["id"].as_str() == Some(id))
            .unwrap()["state"]
            .clone()
    }

    fn find_archives(dir: &std::path::Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                find_archives(&path, out);
            } else if let Some(name) = path.file_name().and_then(|name| name.to_str()) {
                if name.starts_with("backup.zst") && !name.ends_with(".report.json") {
                    out.push(path);
                }
            }
        }
    }

    fn source_shard_counts(root: &std::path::Path, database: &str) -> Vec<usize> {
        ShardedCollection::open(root.join(database), "docs")
            .unwrap()
            .count_by_shard(&json!({}))
            .unwrap()
    }

    async fn run_job(manager: &Arc<BackupManager>, job: BackupJob) {
        let id = job.id.clone();
        manager.upsert(job).unwrap();
        manager.execute(&id).await;
    }

    #[tokio::test]
    async fn scheduled_sharded_backup_covers_catalog_every_shard_and_sidecars() {
        let tmp = tempfile::tempdir().unwrap();
        let data = tmp.path().join("data");
        let destinations = tmp.path().join("backups");
        std::fs::create_dir_all(&data).unwrap();
        sharded_fixture(&data, "default", SHARDS, 40);
        let databases = Databases::open(&data).unwrap();
        let manager = BackupManager::open(&data, databases.clone()).unwrap();
        let job = sharded_job("nightly", vec!["default"], &destinations);
        run_job(&manager, job).await;

        let state = job_state(&manager, "nightly");
        assert_eq!(state["last_status"], json!("ok"), "{state}");
        assert!(state["last_error"].is_null(), "{state}");

        let mut archives = Vec::new();
        find_archives(&destinations, &mut archives);
        assert_eq!(archives.len(), 1, "one archive per database: {archives:?}");
        let archive = archives[0].clone();
        let report: Value =
            serde_json::from_slice(&std::fs::read(archive::report_path(&archive)).unwrap())
                .unwrap();
        assert_eq!(report["entries_succeeded"], json!(1));
        assert_eq!(report["failed_entries"], json!(0));
        assert_eq!(report["shards"], json!(SHARDS));
        assert_eq!(report["verification"]["shards"], json!(SHARDS));
        assert_eq!(report["archive_verify"]["status"], json!("ok"));
        let hashes = report["shard_hashes"].as_object().unwrap();
        assert_eq!(hashes.len(), SHARDS);
        for (relative, expected) in hashes {
            // The backup copy is a compacted LMDB environment, so its bytes
            // differ from the live file; the recorded hash must describe the
            // archived shard and the restore must reproduce it exactly.
            assert!(
                data.join(relative).is_file(),
                "source shard missing: {relative}"
            );
            assert_eq!(expected.as_str().unwrap().len(), 64);
        }

        // Extract + deep verify the published archive, exactly what an
        // operator restore reads.
        let restored = tmp.path().join("restored");
        let extract = archive::extract(&archive, &restored).unwrap();
        assert_eq!(extract["shard_hashes_checked"], json!(SHARDS));
        let checked = nonodb_core::verify::verify_data_dir(restored.join("default")).unwrap();
        let sharded = checked.sharded.get("docs").expect("restored catalog");
        assert_eq!(sharded.shards.len(), SHARDS);
        assert_eq!(
            sharded.documents,
            source_shard_counts(&data, "default").iter().sum::<usize>() as u64
        );
        for (relative, expected) in hashes {
            let restored = restored.join(relative);
            assert!(
                restored.is_file(),
                "restored shard missing: {}",
                restored.display()
            );
            assert_eq!(
                &nonodb_core::verify::sha256_file(&restored).unwrap(),
                expected.as_str().unwrap(),
                "restored shard differs: {relative}"
            );
        }
        let mut restored_counts: Vec<usize> = sharded
            .shards
            .iter()
            .map(|shard| shard.documents as usize)
            .collect();
        restored_counts.sort();
        let mut expected_counts = source_shard_counts(&data, "default");
        expected_counts.sort();
        assert_eq!(restored_counts, expected_counts, "per-shard counts changed");
        // Sidecars travel with each shard.
        assert!(restored
            .join("default/docs/shard-0000/seg/seg-000000.seg")
            .is_file());
        assert!(restored
            .join("default/docs/shard-0009/colproj-main-9.bin")
            .is_file());
        // The source database is untouched.
        let mut source_after = source_shard_counts(&data, "default");
        source_after.sort();
        assert_eq!(source_after, restored_counts);
    }

    #[tokio::test]
    async fn scheduled_sharded_backup_encrypts_each_environment_and_keeps_the_key_out() {
        let tmp = tempfile::tempdir().unwrap();
        let data = tmp.path().join("data");
        let destinations = tmp.path().join("backups");
        let keys = tmp.path().join("keys");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::create_dir_all(&keys).unwrap();
        sharded_fixture(&data, "default", SHARDS, 25);
        sharded_fixture(&data, "app2", 3, 9);
        let (identity, recipient) = backup_crypto::generate_keypair();
        let recipient_file = keys.join("recipient.txt");
        let identity_file = keys.join("identity.txt");
        std::fs::write(&recipient_file, format!("{recipient}\n")).unwrap();
        std::fs::write(&identity_file, format!("{identity}\n")).unwrap();

        let databases = Databases::open(&data).unwrap();
        let manager = BackupManager::open(&data, databases.clone()).unwrap();
        let mut job = sharded_job("nightly", vec!["default", "app2"], &destinations);
        job.encryption = Some(Encryption::Age {
            recipient_file: recipient_file.display().to_string(),
        });
        run_job(&manager, job).await;

        let state = job_state(&manager, "nightly");
        assert_eq!(state["last_status"], json!("ok"), "{state}");

        let archived = {
            let mut found = Vec::new();
            find_archives(&destinations, &mut found);
            found.sort();
            found
        };
        assert_eq!(
            archived.len(),
            2,
            "one archive per environment: {archived:?}"
        );
        let expected_shards = [("app2", 3usize), ("default", SHARDS)];
        for (database, expected) in expected_shards {
            let archive = archived
                .iter()
                .find(|path| path.to_string_lossy().contains(&format!("/{database}/")))
                .unwrap_or_else(|| panic!("no archive for {database}: {archived:?}"));
            assert!(archive.to_string_lossy().ends_with("backup.zst.age"));
            let raw = std::fs::read(archive).unwrap();
            assert!(raw.starts_with(b"age-encryption.org/v1\n"));
            let hidden = String::from_utf8_lossy(&raw);
            assert!(
                !hidden.contains(identity.trim()),
                "identity leaked into archive"
            );
            assert!(!hidden.contains("AGE-SECRET-KEY-"), "age secret leaked");

            let report_raw = std::fs::read(archive::report_path(archive)).unwrap();
            let report_text = String::from_utf8_lossy(&report_raw);
            assert!(!report_text.contains(identity.trim()), "identity in report");
            assert!(
                !report_text.contains("AGE-SECRET-KEY-"),
                "age secret in report"
            );
            let report: Value = serde_json::from_slice(&report_raw).unwrap();
            assert_eq!(report["encryption"]["kind"], json!("age"));
            assert_eq!(report["encryption"]["recipient"], json!(recipient));
            assert_eq!(report["encryption"]["key_inside_archive"], json!(false));
            assert_eq!(report["encryption"]["identity_included"], json!(false));
            assert_eq!(report["shards"], json!(expected));
            assert_eq!(report["shard_hashes"].as_object().unwrap().len(), expected);

            // Decrypt + extract with the identity and compare per-shard hashes
            // and counts to the source.
            let plain = tmp.path().join(format!("{database}.plain.zst"));
            backup_crypto::decrypt_file(archive, &plain, &identity).unwrap();
            let restored = tmp.path().join(format!("{database}-restored"));
            archive::extract(&plain, &restored).unwrap();
            let expected_hashes = report["shard_hashes"].as_object().unwrap().clone();
            for (relative, expected) in expected_hashes {
                let restored_shard = restored.join(&relative);
                assert!(
                    restored_shard.is_file(),
                    "restored shard missing: {relative}"
                );
                assert_eq!(
                    &nonodb_core::verify::sha256_file(&restored_shard).unwrap(),
                    expected.as_str().unwrap(),
                    "restored shard differs: {relative}"
                );
            }
            assert_eq!(
                source_shard_counts(&restored, database),
                source_shard_counts(&data, database)
            );
        }
        // No key material was copied next to the archives.
        let mut found = Vec::new();
        find_archives(&destinations, &mut found);
        for file in found {
            let name = file.file_name().unwrap().to_string_lossy();
            assert!(!name.contains("identity"));
            assert!(!name.contains("recipient"));
        }
    }

    #[tokio::test]
    async fn scheduled_sharded_backup_refuses_unsafe_jobs_typed_and_marks_not_run() {
        let tmp = tempfile::tempdir().unwrap();
        let data = tmp.path().join("data");
        let destinations = tmp.path().join("backups");
        std::fs::create_dir_all(&data).unwrap();
        sharded_fixture(&data, "default", SHARDS, 10);
        let databases = Databases::open(&data).unwrap();
        let manager = BackupManager::open(&data, databases.clone()).unwrap();

        // Excluding a collection cannot be applied to a sharded root without
        // dropping whole shard directories, so the job must not run.
        let mut job = sharded_job("excluded", vec!["default"], &destinations);
        job.exclude_collections = vec!["private".into()];
        run_job(&manager, job).await;
        let state = job_state(&manager, "excluded");
        assert_eq!(state["last_status"], json!("not_run"), "{state}");
        let error = state["last_error"].as_str().unwrap();
        assert!(
            error.starts_with("NOT_RUN sharded_backup_refused"),
            "{error}"
        );
        assert!(error.contains("database=default"), "{error}");
        assert!(error.contains("collection=docs"), "{error}");
        assert!(
            error.contains("reason=exclude_collections_unsupported"),
            "{error}"
        );

        // A recipient file inside the database root is key material inside the
        // source and is refused before staging.
        let (_, recipient) = backup_crypto::generate_keypair();
        let inside = data.join("default").join("recipient.txt");
        std::fs::write(&inside, format!("{recipient}\n")).unwrap();
        let mut job = sharded_job("key_inside", vec!["default"], &destinations);
        job.encryption = Some(Encryption::Age {
            recipient_file: inside.display().to_string(),
        });
        run_job(&manager, job).await;
        let state = job_state(&manager, "key_inside");
        assert_eq!(state["last_status"], json!("not_run"), "{state}");
        let error = state["last_error"].as_str().unwrap();
        assert!(error.contains("reason=key_inside_source"), "{error}");
        assert!(error.contains("database=default"), "{error}");

        // A shard removed by an operator must fail closed, never shrink the
        // backup to the remaining shards.
        std::fs::remove_file(data.join("default/docs/shard-0007/data.mdb")).unwrap();
        let job = sharded_job("missing", vec!["default"], &destinations);
        run_job(&manager, job).await;
        let state = job_state(&manager, "missing");
        assert_eq!(state["last_status"], json!("not_run"), "{state}");
        let error = state["last_error"].as_str().unwrap();
        assert!(
            error.starts_with("NOT_RUN sharded_backup_refused"),
            "{error}"
        );
        assert!(error.contains("database=default"), "{error}");
        assert!(error.contains("collection=docs"), "{error}");
        assert!(error.contains("reason=missing_shard"), "{error}");
        assert!(
            error.contains("shard 7") || error.contains("shard=7"),
            "{error}"
        );

        // None of the refused jobs published an archive.
        let mut archives = Vec::new();
        find_archives(&destinations, &mut archives);
        assert!(archives.is_empty(), "refused job published: {archives:?}");
    }

    #[tokio::test]
    async fn scheduled_backup_defers_while_its_database_is_compacting() {
        let tmp = tempfile::tempdir().unwrap();
        let data = tmp.path().join("data");
        let destinations = tmp.path().join("backups");
        let app = data.join("app");
        {
            let store = Store::open(&app).unwrap();
            store
                .create_collection("docs", CollectionProfile::Standard)
                .unwrap()
                .insert_one(json!({"_id": "a", "v": 1}))
                .unwrap();
            store.close();
        }
        let databases = Databases::open(&data).unwrap();
        let manager = BackupManager::open(&data, databases.clone()).unwrap();
        let job = BackupJob {
            id: "deferred".into(),
            database: String::new(),
            databases: vec!["app".into()],
            enabled: true,
            every_minutes: 60,
            destination: Destination::Local {
                path: destinations.display().to_string(),
            },
            encryption: None,
            keep_last: 1,
            verify: false,
            compression: Compression::None,
            include_search_sidecars: true,
            exclude_collections: Vec::new(),
        };

        let compacting = databases.begin_compacting_for_test("app");
        run_job(&manager, job.clone()).await;
        let state = job_state(&manager, "deferred");
        assert_eq!(state["last_status"], json!("deferred"), "{state}");
        assert_eq!(state["running"], json!(false), "{state}");
        let error = state["last_error"].as_str().unwrap();
        assert!(
            error.starts_with("database_compacting database=app"),
            "{error}"
        );
        assert!(
            state["next_run_unix"].as_u64().unwrap() > 0,
            "deferred job must stay scheduled: {state}"
        );
        assert!(
            !destinations.exists(),
            "deferred job must not create staging output"
        );

        drop(compacting);
        run_job(&manager, job).await;
        let state = job_state(&manager, "deferred");
        assert_eq!(state["last_status"], json!("ok"), "{state}");
        let destination = state["last_destination"].as_str().unwrap();
        assert!(
            Path::new(destination).join("data.mdb").is_file(),
            "backup did not run after compaction: {destination}"
        );
    }
}
