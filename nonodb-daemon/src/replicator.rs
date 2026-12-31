//! Pull-based replication from a primary or standby source.
//!
//! The source exposes its durable log through the admin replication API. A
//! replica polls status to discover the source origin, then pulls contiguous
//! transactions and applies them atomically. Writes are rejected while the
//! node role is not `primary`.

use std::{
    fs,
    net::ToSocketAddrs,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::Duration,
};

use futures_util::StreamExt;
use nonodb_core::{replication::ReplicationTxn, Store};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use tokio::{io::AsyncWriteExt, sync::watch};

use crate::{
    databases::{Databases, DEFAULT_DATABASE},
    metrics,
};

static PROMOTION_READY: AtomicBool = AtomicBool::new(false);
static LEASE_VALID: AtomicBool = AtomicBool::new(false);
static RESTART_REQUESTED: AtomicBool = AtomicBool::new(false);
static CLUSTER_PEER_TOKEN: OnceLock<std::sync::RwLock<Option<String>>> = OnceLock::new();
/// Request a controlled process restart after the current request finishes.
///
/// A join needs to run snapshot bootstrap before the database is opened, so the
/// daemon exits with a restart status and lets its supervisor start it again.
pub fn request_restart() {
    RESTART_REQUESTED.store(true, Ordering::Relaxed);
}

pub fn restart_requested() -> bool {
    RESTART_REQUESTED.load(Ordering::Relaxed)
}

fn cluster_peer_slot() -> &'static std::sync::RwLock<Option<String>> {
    CLUSTER_PEER_TOKEN.get_or_init(|| std::sync::RwLock::new(None))
}

static SOURCE_CONFIG_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

fn source_config_lock() -> &'static Mutex<()> {
    SOURCE_CONFIG_LOCK.get_or_init(|| Mutex::new(()))
}

/// Stores the URL a replica advertises in its ACK. This is node-local: a new
/// primary learns the roster again from fresh ACKs after failover.
pub fn record_replica_url(node: &str, url: &str) -> Result<(), String> {
    let node = node.trim();
    if node.is_empty() || node.len() > 128 {
        return Err("replica node id must be 1..=128 characters".into());
    }
    let url = url.trim().trim_end_matches('/');
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return Err("replica advertise URL must start with http:// or https://".into());
    }
    if url.len() > 2048 || url.chars().any(char::is_whitespace) {
        return Err("replica advertise URL is invalid".into());
    }
    let mut urls = crate::node_state::get_json::<std::collections::HashMap<String, String>>(
        "replication:replica_urls",
    )?
    .unwrap_or_default();
    urls.insert(node.to_string(), url.to_string());
    crate::node_state::put_json("replication:replica_urls", &urls)
}

pub fn forget_replica_url(node: &str) -> Result<(), String> {
    let mut urls = crate::node_state::get_json::<std::collections::HashMap<String, String>>(
        "replication:replica_urls",
    )?
    .unwrap_or_default();
    if urls.remove(node).is_some() {
        crate::node_state::put_json("replication:replica_urls", &urls)?;
    }
    Ok(())
}

pub fn replica_url(node: &str) -> Option<String> {
    crate::node_state::get_json::<std::collections::HashMap<String, String>>(
        "replication:replica_urls",
    )
    .ok()
    .flatten()
    .and_then(|urls| urls.get(node).cloned())
}

const BLOCKED_REPLICAS_KEY: &str = "replication:blocked_replicas";

fn blocked_replicas() -> std::collections::HashSet<String> {
    crate::node_state::get_json::<Vec<String>>(BLOCKED_REPLICAS_KEY)
        .ok()
        .flatten()
        .unwrap_or_default()
        .into_iter()
        .collect()
}

pub fn replica_blocked(node: &str) -> bool {
    blocked_replicas().contains(node)
}

pub fn block_replica(node: &str) -> Result<(), String> {
    let mut blocked = blocked_replicas();
    if blocked.insert(node.to_string()) {
        let mut values: Vec<_> = blocked.into_iter().collect();
        values.sort();
        crate::node_state::put_json(BLOCKED_REPLICAS_KEY, &values)?;
    }
    Ok(())
}

pub fn unblock_replica(node: &str) -> Result<(), String> {
    let mut blocked = blocked_replicas();
    if blocked.remove(node) {
        let mut values: Vec<_> = blocked.into_iter().collect();
        values.sort();
        crate::node_state::put_json(BLOCKED_REPLICAS_KEY, &values)?;
    }
    Ok(())
}

const PAUSED_KEY: &str = "replication:paused";

pub fn paused() -> bool {
    crate::node_state::get_json::<bool>(PAUSED_KEY)
        .ok()
        .flatten()
        .unwrap_or(false)
}

pub fn set_paused(value: bool) -> Result<(), String> {
    crate::node_state::put_json(PAUSED_KEY, &value)
}

/// Stops pulling and removes the source configuration. The node remains
/// read-only until explicitly promoted.
pub fn disconnect(data_root: &std::path::Path) -> Result<(), String> {
    set_paused(true)?;
    crate::node_state::remove("replication:source")?;
    clear_source_status();
    let _ = data_root;
    Ok(())
}

/// Best-effort URL for the replica's own HTTP API. Explicit
/// `NONODB_REPLICATION_ADVERTISE_URL` always wins. Otherwise use the local
/// interface that routes to the primary plus the configured TCP listen port.
/// This works on a flat LAN but cannot guess NAT/port-forward mappings.
fn inferred_advertise_url(config: &Config) -> Option<String> {
    if let Some(url) = non_empty_env("NONODB_REPLICATION_ADVERTISE_URL") {
        return Some(url.trim().trim_end_matches('/').to_string());
    }
    let tcp = crate::server_info::snapshot()
        .tcp
        .map(|listener| listener.bound)
        .or_else(|| {
            std::env::var("NONODB_TCP")
                .ok()
                .filter(|value| !value.trim().is_empty())
        })?;
    let tls = std::env::var_os("NONODB_TLS_CERT").is_some()
        && std::env::var_os("NONODB_TLS_KEY").is_some();
    inferred_advertise_url_for(&config.source, &tcp, tls)
}

fn inferred_advertise_url_for(source_url: &str, tcp: &str, tls: bool) -> Option<String> {
    let (host, port) = tcp.rsplit_once(':')?;
    let port = port.parse::<u16>().ok().filter(|port| *port > 0)?;
    let host = host.trim_matches(['[', ']']);
    if matches!(host, "127.0.0.1" | "localhost" | "::1") {
        return None;
    }
    let host = if host.is_empty() || matches!(host, "0.0.0.0" | "::") {
        let source = source_url
            .strip_prefix("http://")
            .or_else(|| source_url.strip_prefix("https://"))?;
        let authority = source.split('/').next()?;
        let default_port = if source_url.starts_with("https://") {
            443
        } else {
            80
        };
        let (source_host, source_port) = if let Some(rest) = authority.strip_prefix('[') {
            match rest.split_once("]:") {
                Some((host, port)) => (host.to_string(), port.parse::<u16>().ok()?),
                None => (rest.trim_end_matches(']').to_string(), default_port),
            }
        } else {
            match authority.rsplit_once(':') {
                Some((host, port)) => (host.to_string(), port.parse::<u16>().ok()?),
                None => (authority.to_string(), default_port),
            }
        };
        let target = format!("{source_host}:{source_port}")
            .to_socket_addrs()
            .ok()?
            .find(|addr| addr.is_ipv4())?;
        let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
        socket.connect(target).ok()?;
        let ip = socket.local_addr().ok()?.ip();
        if ip.is_loopback() || ip.is_unspecified() {
            return None;
        }
        ip.to_string()
    } else {
        host.to_string()
    };
    let scheme = if tls { "https" } else { "http" };
    let host = if host.contains(':') {
        format!("[{host}]")
    } else {
        host
    };
    Some(format!("{scheme}://{host}:{port}"))
}

pub fn set_cluster_peer_token(token: Option<String>) {
    *cluster_peer_slot()
        .write()
        .unwrap_or_else(|p| p.into_inner()) = token;
}

fn cluster_peer_token() -> Option<String> {
    cluster_peer_slot()
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone()
}

#[derive(Clone, Debug)]
struct Config {
    source: String,
    token: Option<String>,
    databases: Vec<String>,
    interval: Duration,
    limit: usize,
    ca_file: Option<String>,
    cert_file: Option<String>,
    key_file: Option<String>,
    bootstrap: String,
    restart_on_gap: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PersistedSource {
    source: String,
    #[serde(default)]
    token: Option<String>,
    #[serde(default = "default_databases")]
    databases: Vec<String>,
    #[serde(default = "default_interval")]
    interval_secs: u64,
    #[serde(default = "default_batch")]
    batch: usize,
    #[serde(default = "default_bootstrap")]
    bootstrap: String,
}

fn default_databases() -> Vec<String> {
    vec![DEFAULT_DATABASE.to_string()]
}

fn default_interval() -> u64 {
    1
}

fn default_batch() -> usize {
    500
}

fn default_bootstrap() -> String {
    "auto".to_string()
}

fn read_state<T: DeserializeOwned + Serialize>(
    key: &str,
    legacy_name: &str,
    data_root: &std::path::Path,
) -> Result<Option<T>, String> {
    if let Some(value) = crate::node_state::get_json(key)? {
        return Ok(Some(value));
    }
    let path = crate::node_state::legacy_path(data_root, legacy_name);
    if !path.is_file() {
        return Ok(None);
    }
    let raw = fs::read(&path).map_err(|error| format!("read legacy {legacy_name}: {error}"))?;
    let value: T = serde_json::from_slice(&raw)
        .map_err(|error| format!("parse legacy {legacy_name}: {error}"))?;
    crate::node_state::put_json(key, &value)?;
    let _ = fs::remove_file(path);
    Ok(Some(value))
}

fn write_state<T: Serialize + ?Sized>(key: &str, value: &T) -> Result<(), String> {
    crate::node_state::put_json(key, value)
}

impl Config {
    fn from_env() -> Result<Self, String> {
        let source = std::env::var("NONODB_REPLICATION_SOURCE")
            .ok()
            .map(|value| value.trim().trim_end_matches('/').to_string())
            .unwrap_or_default();
        let databases = std::env::var("NONODB_REPLICATION_DATABASES")
            .ok()
            .map(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|item| !item.is_empty())
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .filter(|items| !items.is_empty())
            .unwrap_or_else(default_databases);
        let interval = std::env::var("NONODB_REPLICATION_POLL_INTERVAL")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or_else(default_interval);
        let limit = std::env::var("NONODB_REPLICATION_BATCH")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or_else(default_batch)
            .clamp(1, 1000);
        let ca_file = non_empty_env("NONODB_REPLICATION_CA_FILE");
        let cert_file = non_empty_env("NONODB_REPLICATION_CERT_FILE");
        let key_file = non_empty_env("NONODB_REPLICATION_KEY_FILE");
        if cert_file.is_some() != key_file.is_some() {
            return Err(
                "provide both NONODB_REPLICATION_CERT_FILE and NONODB_REPLICATION_KEY_FILE".into(),
            );
        }
        let restart_on_gap = std::env::var("NONODB_REPLICATION_EXIT_ON_GAP")
            .ok()
            .is_some_and(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"));
        let bootstrap = std::env::var("NONODB_REPLICATION_BOOTSTRAP")
            .ok()
            .map(|value| value.trim().to_ascii_lowercase())
            .filter(|value| matches!(value.as_str(), "auto" | "always" | "never"))
            .unwrap_or_else(default_bootstrap);
        Ok(Self {
            source,
            token: non_empty_env("NONODB_REPLICATION_SOURCE_TOKEN"),
            databases,
            interval: Duration::from_secs(interval),
            limit,
            ca_file,
            cert_file,
            key_file,
            bootstrap,
            restart_on_gap,
        })
    }

    fn load(data_root: &std::path::Path) -> Result<Option<Self>, String> {
        let mut config = Self::from_env()?;
        if let Some(persisted) = read_state::<PersistedSource>(
            "replication:source",
            "replication-source.json",
            data_root,
        )? {
            config.source = persisted.source.trim().trim_end_matches('/').to_string();
            if persisted
                .token
                .as_deref()
                .is_some_and(|token| !token.trim().is_empty())
            {
                config.token = persisted.token;
            }
            config.databases = persisted.databases;
            config.interval = Duration::from_secs(persisted.interval_secs.max(1));
            config.limit = persisted.batch.clamp(1, 1000);
            if matches!(persisted.bootstrap.as_str(), "auto" | "always" | "never") {
                config.bootstrap = persisted.bootstrap;
            }
        }
        if config.source.is_empty() {
            return Ok(None);
        }
        if !config.source.starts_with("http://") && !config.source.starts_with("https://") {
            return Err("replication source must start with http:// or https://".into());
        }
        if config.databases.is_empty() {
            config.databases = default_databases();
        }
        Ok(Some(config))
    }

    fn client(&self) -> Result<reqwest::Client, String> {
        let mut builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60));
        if let Some(path) = &self.ca_file {
            let pem = fs::read(path).map_err(|error| format!("read {path}: {error}"))?;
            let certs = reqwest::Certificate::from_pem_bundle(&pem)
                .map_err(|error| format!("parse CA certificate {path}: {error}"))?;
            if certs.is_empty() {
                return Err(format!("no certificates in {path}"));
            }
            for cert in certs {
                builder = builder.add_root_certificate(cert);
            }
        }
        if let (Some(cert), Some(key)) = (&self.cert_file, &self.key_file) {
            let mut pem = fs::read(cert).map_err(|error| format!("read {cert}: {error}"))?;
            pem.extend_from_slice(&fs::read(key).map_err(|error| format!("read {key}: {error}"))?);
            let identity = reqwest::Identity::from_pem(&pem)
                .map_err(|error| format!("parse client identity: {error}"))?;
            builder = builder.identity(identity);
            if let Err(error) =
                metrics::record_certificate_expiry("replication", std::path::Path::new(cert))
            {
                tracing::warn!(%error, "replication certificate expiry metric unavailable");
            }
        }
        builder
            .build()
            .map_err(|error| format!("build replication HTTP client: {error}"))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PersistedRole {
    role: String,
    epoch: u64,
    #[serde(default)]
    successor: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
struct PersistedVote {
    epoch: u64,
    #[serde(default)]
    candidate: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
struct PersistedLease {
    epoch: u64,
    #[serde(default)]
    candidate: Option<String>,
    expires_at_ms: u64,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

/// Records a lease after a successful vote. The lease is advisory fencing:
/// voters only grant renewals to the same candidate/epoch until a higher epoch
/// wins a new vote.
pub fn cast_lease(
    data_root: &std::path::Path,
    epoch: u64,
    candidate: &str,
    ttl_seconds: u64,
) -> Result<bool, String> {
    if !cast_vote(data_root, epoch, candidate)? {
        return Ok(false);
    }
    write_state(
        "replication:lease",
        &PersistedLease {
            epoch,
            candidate: Some(candidate.to_string()),
            expires_at_ms: now_ms().saturating_add(ttl_seconds.max(1) * 1000),
        },
    )?;
    Ok(true)
}

fn load_vote(data_root: &std::path::Path) -> Result<PersistedVote, String> {
    Ok(read_state("replication:vote", "replication-vote.json", data_root)?.unwrap_or_default())
}

pub fn cast_vote(data_root: &std::path::Path, epoch: u64, candidate: &str) -> Result<bool, String> {
    if !candidate.starts_with("http://") && !candidate.starts_with("https://") {
        return Err("candidate must start with http:// or https://".into());
    }
    let current = load_vote(data_root)?;
    if epoch < current.epoch {
        return Ok(false);
    }
    if epoch == current.epoch
        && current
            .candidate
            .as_deref()
            .is_some_and(|value| value != candidate)
    {
        return Ok(false);
    }
    write_state(
        "replication:vote",
        &PersistedVote {
            epoch,
            candidate: Some(candidate.to_string()),
        },
    )?;
    Ok(true)
}

pub(crate) fn voter_urls() -> Vec<String> {
    std::env::var("NONODB_REPLICATION_VOTERS")
        .ok()
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .map(|item| item.trim_end_matches('/').to_string())
                .filter(|item| !item.is_empty())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

fn follower_urls() -> Vec<String> {
    std::env::var("NONODB_REPLICATION_FOLLOWERS")
        .ok()
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .map(|item| item.trim_end_matches('/').to_string())
                .filter(|item| !item.is_empty())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

/// Stable addresses used to rediscover the current primary after a source
/// address becomes unreachable. Seeds are configured with
/// `NONODB_REPLICATION_SEEDS`; voters and followers are also queried. In
/// production these should be DNS names or a load balancer, not fixed IPs.
pub(crate) fn discovery_urls() -> Vec<String> {
    let mut urls = std::env::var("NONODB_REPLICATION_SEEDS")
        .ok()
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .map(|item| item.trim_end_matches('/').to_string())
                .filter(|item| !item.is_empty())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    urls.extend(voter_urls());
    urls.extend(follower_urls());
    urls.sort();
    urls.dedup();
    urls
}

pub(crate) fn voter_token() -> Option<String> {
    non_empty_env("NONODB_REPLICATION_VOTER_TOKEN").or_else(cluster_peer_token)
}

struct RoleCell {
    role: String,
    epoch: u64,
    successor: Option<String>,
}

fn role_cell() -> &'static Mutex<RoleCell> {
    static ROLE: OnceLock<Mutex<RoleCell>> = OnceLock::new();
    ROLE.get_or_init(|| {
        Mutex::new(RoleCell {
            role: std::env::var("NONODB_REPLICATION_ROLE")
                .ok()
                .map(|value| value.trim().to_ascii_lowercase())
                .filter(|value| matches!(value.as_str(), "primary" | "replica" | "standby"))
                .unwrap_or_else(|| "primary".to_string()),
            epoch: 0,
            successor: None,
        })
    })
}

fn valid_role(value: &str) -> bool {
    matches!(value, "primary" | "replica" | "standby")
}

fn write_role(role: &str, epoch: u64, successor: Option<&str>) -> Result<(), String> {
    write_state(
        "replication:role",
        &PersistedRole {
            role: role.to_string(),
            epoch,
            successor: successor.map(str::to_string),
        },
    )
}

/// Loads the persisted role before any database writer starts. The role file
/// wins over `NONODB_REPLICATION_ROLE`; env seeds a brand-new installation.
pub fn init_role(data: &std::path::Path) -> Result<(), String> {
    let env_role = std::env::var("NONODB_REPLICATION_ROLE")
        .ok()
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| valid_role(value))
        .unwrap_or_else(|| "primary".to_string());
    let state: PersistedRole =
        match read_state::<PersistedRole>("replication:role", "replication-role.json", data)? {
            Some(persisted) => {
                if !valid_role(&persisted.role) {
                    return Err(format!(
                        "invalid persisted replication role `{}`",
                        persisted.role
                    ));
                }
                persisted
            }
            None => {
                let state = PersistedRole {
                    role: env_role,
                    epoch: 0,
                    successor: None,
                };
                write_role(&state.role, state.epoch, None)?;
                state
            }
        };
    let mut cell = role_cell()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    cell.role = state.role;
    cell.epoch = state.epoch;
    cell.successor = state.successor;
    Ok(())
}
#[derive(Debug, Clone, Serialize)]
pub struct RoleView {
    pub role: String,
    pub epoch: u64,
    pub read_only: bool,
    pub successor: Option<String>,
}

fn role_view(cell: &RoleCell) -> RoleView {
    RoleView {
        role: cell.role.clone(),
        epoch: cell.epoch,
        read_only: cell.role != "primary",
        successor: cell.successor.clone(),
    }
}

fn change_role(
    next: &str,
    expected_epoch: u64,
    successor: Option<&str>,
) -> Result<RoleView, (String, String)> {
    if !valid_role(next) {
        return Err((
            "invalid_role".to_string(),
            format!("role must be primary, replica, or standby, got `{next}`"),
        ));
    }
    let mut cell = role_cell()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if cell.role == next {
        return Ok(role_view(&cell));
    }
    if expected_epoch != cell.epoch {
        return Err((
            "epoch_mismatch".to_string(),
            format!(
                "expected epoch {expected_epoch}, current epoch is {}",
                cell.epoch
            ),
        ));
    }
    let previous = cell.role.clone();
    let previous_successor = cell.successor.clone();
    let epoch = cell.epoch.saturating_add(1);
    let successor = if next == "primary" {
        None
    } else {
        successor.map(str::to_string)
    };
    if let Err(error) = write_role(next, epoch, successor.as_deref()) {
        cell.role = previous;
        cell.successor = previous_successor;
        return Err(("role_state_error".to_string(), error));
    }
    cell.role = next.to_string();
    cell.epoch = epoch;
    cell.successor = successor;
    if next == "primary" {
        set_lease_valid(false);
        clear_replication_errors();
    }
    Ok(role_view(&cell))
}

#[derive(Debug, Clone)]
pub struct SourceHealth {
    pub role: String,
    pub successor: Option<String>,
}

/// Reads the configured source status for the auto-election worker.
pub async fn source_health(data_root: &std::path::Path) -> Result<Option<SourceHealth>, String> {
    let Some(config) = Config::load(data_root)? else {
        return Ok(None);
    };
    let client = config.client()?;
    let status = get_json(&client, &config, DEFAULT_DATABASE, "status", &[]).await?;
    Ok(Some(SourceHealth {
        role: status
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string(),
        successor: status
            .get("successor")
            .and_then(Value::as_str)
            .map(str::to_string),
    }))
}

async fn acquire_quorum(
    data_root: &std::path::Path,
    expected_epoch: u64,
    advertise: &str,
) -> Result<(), (String, String)> {
    let voters = voter_urls();
    if voters.is_empty() {
        return Ok(());
    }
    let proposal = expected_epoch.saturating_add(1);
    let majority = voters.len() / 2 + 1;
    let mut granted = 0usize;
    if voters.iter().any(|voter| voter == advertise)
        && cast_vote(data_root, proposal, advertise)
            .map_err(|error| ("quorum_vote".to_string(), error))?
    {
        granted += 1;
    }
    let token = voter_token();
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| ("quorum_vote".to_string(), error.to_string()))?;
    for voter in voters.iter().filter(|voter| *voter != advertise) {
        let path = "/v1/replication/vote";
        let body = serde_json::to_vec(&serde_json::json!({
            "epoch": proposal,
            "candidate": advertise,
        }))
        .map_err(|error| ("quorum_vote".to_string(), error.to_string()))?;
        let mut request = client
            .post(format!("{voter}{path}"))
            .header(reqwest::header::ACCEPT, "application/json")
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
        if let Some(token) = &token {
            request = request.bearer_auth(token);
        }
        match request.send().await {
            Ok(response) if response.status().is_success() => {
                let body = response.text().await.unwrap_or_default();
                let granted_vote = serde_json::from_str::<Value>(&body)
                    .ok()
                    .and_then(|payload| payload.pointer("/result/granted").and_then(Value::as_bool))
                    .unwrap_or(false);
                if granted_vote {
                    granted += 1;
                }
            }
            Ok(response) => {
                tracing::warn!(
                    voter,
                    status = response.status().as_u16(),
                    "quorum voter rejected request"
                );
            }
            Err(error) => {
                tracing::warn!(voter, error = %error, "quorum voter unreachable");
            }
        }
    }
    if granted < majority {
        return Err((
            "quorum_not_reached".to_string(),
            format!(
                "promotion needs {majority} votes, received {granted} from {} voters",
                voters.len()
            ),
        ));
    }
    Ok(())
}

/// Pushes the new primary URL to every configured voter.
async fn propagate_source(data_root: &std::path::Path, advertise: &str) {
    let mut targets = voter_urls();
    for follower in follower_urls() {
        if !targets.contains(&follower) {
            targets.push(follower);
        }
    }
    if targets.is_empty() {
        return;
    }
    let config = match Config::load(data_root) {
        Ok(Some(config)) => config,
        _ => return,
    };
    let token = voter_token();
    let client = match reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .build()
    {
        Ok(client) => client,
        Err(error) => {
            tracing::warn!(error = %error, "source propagation client failed");
            return;
        }
    };
    for voter in targets.iter().filter(|voter| *voter != advertise) {
        let path = "/v1/replication/source";
        let body = serde_json::to_vec(&serde_json::json!({
            "source": advertise,
            "databases": config.databases,
            "interval_secs": config.interval.as_secs(),
            "batch": config.limit,
            "bootstrap": config.bootstrap,
        }));
        let body = match body {
            Ok(body) => body,
            Err(error) => {
                tracing::warn!(error = %error, "source propagation body failed");
                return;
            }
        };
        let mut request = client
            .put(format!("{voter}{path}"))
            .header(reqwest::header::ACCEPT, "application/json")
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body);
        if let Some(token) = &token {
            request = request.bearer_auth(token);
        }
        match request.send().await {
            Ok(response) if response.status().is_success() => {
                tracing::info!(voter, source = advertise, "replication source propagated");
            }
            Ok(response) => {
                tracing::warn!(
                    voter,
                    status = response.status().as_u16(),
                    "replication source propagation rejected"
                );
            }
            Err(error) => {
                tracing::warn!(voter, error = %error, "replication source propagation failed");
            }
        }
    }
}

/// Promotes this node after attempting to demote the current source and point
/// it at this node's advertised replication URL.
pub async fn promote_with_fence(
    data_root: &std::path::Path,
    expected_epoch: u64,
    force: bool,
) -> Result<RoleView, (String, String)> {
    let advertise = non_empty_env("NONODB_REPLICATION_ADVERTISE_URL")
        .map(|value| value.trim().trim_end_matches('/').to_string());
    if let Some(advertise) = advertise.clone() {
        if !advertise.starts_with("http://") && !advertise.starts_with("https://") {
            return Err((
                "invalid_advertise_url".to_string(),
                "NONODB_REPLICATION_ADVERTISE_URL must start with http:// or https://".to_string(),
            ));
        }
        acquire_quorum(data_root, expected_epoch, &advertise).await?;
        match Config::load(data_root) {
            Ok(Some(config)) if config.source != advertise => {
                let client = config
                    .client()
                    .map_err(|error| ("replication_client".to_string(), error))?;
                let status = get_json(&client, &config, DEFAULT_DATABASE, "status", &[]).await;
                match status {
                    Ok(status) => {
                        let source_role = status.get("role").and_then(Value::as_str).unwrap_or("");
                        if source_role == "primary" {
                            let source_epoch =
                                status.get("epoch").and_then(Value::as_u64).unwrap_or(0);
                            let body = serde_json::json!({
                                "expected_epoch": source_epoch,
                                "role": "replica",
                                "successor": advertise,
                            });
                            if let Err(error) =
                                post_json(&client, &config, DEFAULT_DATABASE, "demote", &body).await
                            {
                                if !force {
                                    return Err(("source_fence_failed".to_string(), error));
                                }
                                tracing::warn!(error = %error, "source fence failed; forcing promotion");
                            }
                        }
                    }
                    Err(error) => {
                        if !force {
                            return Err(("source_fence_failed".to_string(), error));
                        }
                        tracing::warn!(error = %error, "source fence status failed; forcing promotion");
                    }
                }
            }
            Ok(_) => {}
            Err(error) => {
                if !force {
                    return Err(("source_fence_failed".to_string(), error));
                }
            }
        }
    }
    let role = promote(expected_epoch)?;
    // The promotion path already acquired a voter majority (or has no voters).
    // Treat that as the initial lease so clients can use the new writer at once;
    // the lease loop extends it or fences this node after the TTL.
    set_lease_valid(true);
    if let Some(advertise) = advertise {
        propagate_source(data_root, &advertise).await;
    }
    Ok(role)
}

pub fn promote(expected_epoch: u64) -> Result<RoleView, (String, String)> {
    change_role("primary", expected_epoch, None)
}

pub fn demote(
    expected_epoch: u64,
    role: &str,
    successor: Option<&str>,
) -> Result<RoleView, (String, String)> {
    if role == "primary" {
        return Err((
            "invalid_role".to_string(),
            "demote requires replica or standby".to_string(),
        ));
    }
    if let Some(successor) = successor {
        if !successor.starts_with("http://") && !successor.starts_with("https://") {
            return Err((
                "invalid_successor".to_string(),
                "successor must start with http:// or https://".to_string(),
            ));
        }
    }
    change_role(role, expected_epoch, successor)
}

/// Best-known write endpoint for load balancers and clients.
pub fn write_url(data_root: &std::path::Path) -> Result<Option<String>, String> {
    if writable() {
        return Ok(advertise_url());
    }
    if let Some(successor) = successor() {
        return Ok(Some(successor));
    }
    Ok(Config::load(data_root)?.map(|config| config.source))
}

pub(crate) fn advertise_url() -> Option<String> {
    non_empty_env("NONODB_REPLICATION_ADVERTISE_URL")
        .map(|value| value.trim().trim_end_matches('/').to_string())
}

/// Locally fences a primary that has lost its quorum lease.
pub fn self_demote() -> Result<RoleView, (String, String)> {
    set_lease_valid(false);
    let epoch = epoch();
    change_role("replica", epoch, None)
}

pub fn successor() -> Option<String> {
    role_cell()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .successor
        .clone()
}

pub fn epoch() -> u64 {
    role_cell()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .epoch
}

pub fn promotion_ready() -> bool {
    role_is_primary() || (PROMOTION_READY.load(Ordering::Relaxed) && crate::control_plane::ready())
}

/// Role alone, without the quorum-lease gate. Used by role owners such as the
/// lease loop and election loop; request writers must use [`writable`].
pub fn role_is_primary() -> bool {
    role() == "primary"
}

pub fn lease_valid() -> bool {
    voter_urls().is_empty() || LEASE_VALID.load(Ordering::Relaxed)
}

pub fn set_lease_valid(valid: bool) {
    LEASE_VALID.store(valid, Ordering::Relaxed);
}

/// Advances the local role epoch after observing a newer epoch from the
/// replication stream. Replicas must remember the source epoch so a later
/// promotion proposes an epoch higher than every vote already cast.
pub fn observe_epoch(epoch: u64) -> Result<(), String> {
    if epoch == 0 {
        return Ok(());
    }
    let mut cell = role_cell()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if epoch <= cell.epoch {
        return Ok(());
    }
    write_role(&cell.role, epoch, cell.successor.as_deref())?;
    cell.epoch = epoch;
    Ok(())
}

#[derive(Clone, Debug, Default)]
struct RuntimeStatus {
    source: Option<String>,
    databases: Vec<String>,
    interval_secs: u64,
    bootstrap: String,
    last_success_unix: u64,
    last_error_unix: u64,
    last_transport_error: Option<String>,
    last_apply_error: Option<String>,
}

fn runtime_status() -> &'static Mutex<RuntimeStatus> {
    static STATUS: OnceLock<Mutex<RuntimeStatus>> = OnceLock::new();
    STATUS.get_or_init(|| Mutex::new(RuntimeStatus::default()))
}

fn record_config(config: &Config) {
    let mut status = runtime_status()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    status.source = Some(config.source.clone());
    status.databases = config.databases.clone();
    status.interval_secs = config.interval.as_secs();
    status.bootstrap = config.bootstrap.clone();
}

fn record_source(source: &PersistedSource) {
    let mut status = runtime_status()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    status.source = Some(source.source.clone());
    status.databases = source.databases.clone();
    status.interval_secs = source.interval_secs;
    status.bootstrap = source.bootstrap.clone();
    status.last_success_unix = 0;
    status.last_error_unix = 0;
    status.last_transport_error = None;
    status.last_apply_error = None;
}

fn clear_source_status() {
    let mut status = runtime_status()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    status.source = None;
    status.databases.clear();
    status.interval_secs = 0;
    status.bootstrap.clear();
    status.last_success_unix = 0;
    status.last_error_unix = 0;
    status.last_transport_error = None;
    status.last_apply_error = None;
}

fn record_success() {
    let mut status = runtime_status()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    status.last_success_unix = unix_now();
    status.last_error_unix = 0;
    status.last_transport_error = None;
    status.last_apply_error = None;
}

fn clear_replication_errors() {
    let mut status = runtime_status()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    status.last_error_unix = 0;
    status.last_transport_error = None;
    status.last_apply_error = None;
}

fn record_transport_error(message: &str) {
    let mut status = runtime_status()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    status.last_error_unix = unix_now();
    status.last_transport_error = Some(message.chars().take(500).collect());
}

fn record_apply_error(message: &str) {
    PROMOTION_READY.store(false, Ordering::Relaxed);
    let mut status = runtime_status()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    status.last_error_unix = unix_now();
    status.last_apply_error = Some(message.chars().take(500).collect());
}

/// Returns the current replication runtime view for the admin status API/GUI.
pub fn status_json() -> Value {
    let status = runtime_status()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    serde_json::json!({
        "role": role(),
        "epoch": epoch(),
        "read_only": !writable(),
        "lease_valid": lease_valid(),
        "promotion_ready": promotion_ready(),
        "paused": paused(),
        "successor": role_cell()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .successor
            .clone(),
        "source": status.source,
        "databases": status.databases,
        "interval_secs": status.interval_secs,
        "bootstrap": status.bootstrap,
        "last_success_unix": status.last_success_unix,
        "last_error_unix": status.last_error_unix,
        "last_transport_error": status.last_transport_error,
        "last_apply_error": status.last_apply_error,
    })
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

pub(crate) fn node_id() -> String {
    non_empty_env("NONODB_REPLICATION_NODE_ID")
        .or_else(|| non_empty_env("NONODB_NODE_ID"))
        .or_else(|| non_empty_env("NONODB_REPLICATION_ORIGIN"))
        .unwrap_or_else(|| "local".to_string())
}

pub fn role() -> String {
    role_cell()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .role
        .clone()
}

/// Client writes are accepted only on the primary. Standbys receive writes
/// through the replication apply path, which bypasses the writer queue.
pub fn writable() -> bool {
    role_is_primary() && lease_valid()
}

/// Persists a new pull source. The active loop reloads it on the next cycle.
pub fn set_source(
    data_root: &std::path::Path,
    source: &str,
    databases: &[String],
    interval_secs: u64,
    batch: usize,
    bootstrap: &str,
) -> Result<Value, String> {
    set_source_with_token(
        data_root,
        source,
        None,
        databases,
        interval_secs,
        batch,
        bootstrap,
    )
}

/// Replaces the bearer token in an existing source configuration.
pub fn set_source_token(data_root: &std::path::Path, token: &str) -> Result<(), String> {
    let Some(persisted) =
        read_state::<PersistedSource>("replication:source", "replication-source.json", data_root)?
    else {
        return Ok(());
    };
    set_source_with_token(
        data_root,
        &persisted.source,
        Some(token.to_string()),
        &persisted.databases,
        persisted.interval_secs,
        persisted.batch,
        &persisted.bootstrap,
    )?;
    Ok(())
}

/// Adds database names discovered in the replicated catalog to the active
/// source configuration, preserving the existing source/token/interval.
pub fn ensure_source_databases(
    data_root: &std::path::Path,
    names: &[String],
) -> Result<(), String> {
    // The initial source may come from environment variables and never have
    // been persisted. Load the effective configuration so catalog databases
    // are added to that source too, then persist the merged list.
    let Some(config) = Config::load(data_root)? else {
        return Ok(());
    };
    let mut desired = vec![DEFAULT_DATABASE.to_string()];
    for name in names {
        if name != DEFAULT_DATABASE && !desired.iter().any(|item| item == name) {
            desired.push(name.clone());
        }
    }
    desired.sort();
    desired.dedup();
    let mut current = config.databases.clone();
    current.sort();
    current.dedup();
    if current == desired {
        return Ok(());
    }
    set_source_with_token(
        data_root,
        &config.source,
        config.token.clone(),
        &desired,
        config.interval.as_secs(),
        config.limit,
        &config.bootstrap,
    )?;
    Ok(())
}

pub fn set_source_with_token(
    data_root: &std::path::Path,
    source: &str,
    token: Option<String>,
    databases: &[String],
    interval_secs: u64,
    batch: usize,
    bootstrap: &str,
) -> Result<Value, String> {
    let _guard = source_config_lock()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let source = source.trim().trim_end_matches('/');
    if !source.starts_with("http://") && !source.starts_with("https://") {
        return Err("source must start with http:// or https://".into());
    }
    let databases = if databases.is_empty() {
        default_databases()
    } else {
        databases.to_vec()
    };
    if !matches!(bootstrap, "auto" | "always" | "never") {
        return Err("bootstrap must be auto, always, or never".into());
    }
    // A source update (for example catalog/source propagation) must not erase
    // an existing credential. Preserve the current token when the caller does
    // not supply one.
    let token = token.filter(|value| !value.trim().is_empty()).or_else(|| {
        read_state::<PersistedSource>("replication:source", "replication-source.json", data_root)
            .ok()
            .flatten()
            .and_then(|persisted| persisted.token)
    });
    let persisted = PersistedSource {
        source: source.to_string(),
        token,
        databases,
        interval_secs: interval_secs.max(1),
        batch: batch.clamp(1, 1000),
        bootstrap: bootstrap.to_string(),
    };
    write_state("replication:source", &persisted)?;
    let _ = set_paused(false);
    record_source(&persisted);
    Ok(serde_json::json!({
        "source": persisted.source,
        "databases": persisted.databases,
        "interval_secs": persisted.interval_secs,
        "batch": persisted.batch,
        "bootstrap": persisted.bootstrap,
    }))
}

/// Redeems an 8-character pairing code on a remote primary and installs the
/// returned source configuration locally. Used by `nonodb-cli replication join`
/// through the local daemon, so the CLI does not need its own TLS client.
pub async fn join_remote(
    data_root: &std::path::Path,
    url: &str,
    code: &str,
    node_id: Option<&str>,
    advertise_url: Option<&str>,
) -> Result<Value, String> {
    let url = url.trim().trim_end_matches('/');
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return Err("pairing URL must start with http:// or https://".into());
    }
    if code.trim().is_empty() {
        return Err("pairing code is required".into());
    }
    let config = Config::from_env()?;
    let client = config.client()?;
    let node_id = node_id
        .map(str::to_string)
        .or_else(|| non_empty_env("NONODB_REPLICATION_NODE_ID"))
        .or_else(|| non_empty_env("NONODB_REPLICATION_ORIGIN"))
        .unwrap_or_else(|| "local".to_string());
    let advertise_url = advertise_url
        .map(str::to_string)
        .or_else(|| non_empty_env("NONODB_REPLICATION_ADVERTISE_URL"));
    let body = serde_json::json!({
        "code": code.trim(),
        "node_id": node_id,
        "advertise_url": advertise_url,
    });
    let response = client
        .post(format!("{url}/v1/replication/pair"))
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .timeout(Duration::from_secs(20))
        .body(serde_json::to_vec(&body).map_err(|error| error.to_string())?)
        .send()
        .await
        .map_err(|error| format!("pair request: {error}"))?;
    let status = response.status();
    let raw = response
        .text()
        .await
        .map_err(|error| format!("read pair response: {error}"))?;
    if !status.is_success() {
        return Err(format!(
            "pair request failed: HTTP {}: {raw}",
            status.as_u16()
        ));
    }
    let payload: Value =
        serde_json::from_str(&raw).map_err(|error| format!("decode pair response: {error}"))?;
    let result = payload
        .get("result")
        .ok_or("pair response is missing result")?;
    let token = result
        .get("token")
        .and_then(Value::as_str)
        .ok_or("pair response is missing token")?
        .to_string();
    let source = result
        .get("source")
        .and_then(Value::as_str)
        .ok_or("pair response is missing source")?
        .to_string();
    let databases: Vec<String> = result
        .get("databases")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .filter(|items: &Vec<String>| !items.is_empty())
        .unwrap_or_else(default_databases);
    let interval = result
        .get("interval_secs")
        .and_then(Value::as_u64)
        .unwrap_or(1);
    let batch = result.get("batch").and_then(Value::as_u64).unwrap_or(500) as usize;
    let bootstrap = result
        .get("bootstrap")
        .and_then(Value::as_str)
        .unwrap_or("auto");
    let configured = set_source_with_token(
        data_root,
        &source,
        Some(token),
        &databases,
        interval,
        batch,
        bootstrap,
    )?;
    if writable() {
        demote(epoch(), "replica", None).map_err(|(code, message)| format!("{code}: {message}"))?;
    }
    Ok(serde_json::json!({
        "ok": true,
        "source": configured,
        "node_id": node_id,
    }))
}

/// Optionally installs a source snapshot before the daemon opens its default
/// runtime. This is the only safe point to replace a live database directory.
pub async fn bootstrap_startup(data_root: &std::path::Path) -> Result<(), String> {
    if !matches!(role().as_str(), "replica" | "standby") {
        return Ok(());
    }
    let Some(config) = Config::load(data_root)? else {
        return Ok(());
    };
    if config.bootstrap == "never" {
        return Ok(());
    }
    record_config(&config);
    let client = config.client()?;
    for database in &config.databases {
        let status = match get_json(&client, &config, database, "status", &[]).await {
            Ok(status) => status,
            Err(error) => {
                tracing::warn!(database, error = %error, "replication bootstrap status failed");
                continue;
            }
        };
        let origin = status
            .get("origin")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .unwrap_or_default()
            .to_string();
        let source_epoch = status.get("epoch").and_then(Value::as_u64).unwrap_or(0);
        let head = status.get("head").and_then(Value::as_u64).unwrap_or(0);
        if origin.is_empty() || head == 0 {
            continue;
        }
        if config.bootstrap == "auto" {
            let (fresh, applied) = bootstrap_state(data_root, database).await?;
            if !fresh {
                if applied >= head {
                    continue;
                }
                let changes = get_json(
                    &client,
                    &config,
                    database,
                    "changes",
                    &[("after", applied.to_string()), ("limit", "1".into())],
                )
                .await?;
                let first = changes
                    .get("changes")
                    .and_then(Value::as_array)
                    .and_then(|items| items.first())
                    .and_then(|txn| txn.get("seq"))
                    .and_then(Value::as_u64);
                if first == Some(applied + 1) {
                    continue;
                }
                tracing::warn!(
                    database,
                    applied,
                    head,
                    "replication log gap detected; resyncing from snapshot"
                );
            }
        }
        match bootstrap_database(&client, &config, data_root, database, &origin, source_epoch).await
        {
            Ok(head) => {
                record_success();
                if let Err(error) = send_ack(&client, &config, database, &origin, head, None).await
                {
                    tracing::warn!(database, error = %error, "replication bootstrap ack failed");
                }
                tracing::info!(database, origin, head, "replication snapshot installed");
            }
            Err(error) => {
                tracing::warn!(database, error = %error, "replication bootstrap failed");
                if config.bootstrap == "always" {
                    return Err(error);
                }
            }
        }
    }
    Ok(())
}

async fn bootstrap_state(
    data_root: &std::path::Path,
    database: &str,
) -> Result<(bool, u64), String> {
    let path = data_root.join(database);
    if !path.join("data.mdb").is_file() {
        return Ok((true, 0));
    }
    let path_for_open = path.clone();
    tokio::task::spawn_blocking(move || -> Result<(bool, u64), String> {
        let store = Store::open(&path_for_open).map_err(|error| error.to_string())?;
        let origins = store
            .replication_applied_origins()
            .map_err(|error| error.to_string())?;
        let collections = store.collections().map_err(|error| error.to_string())?;
        let applied = store
            .replication_applied_global()
            .map_err(|error| error.to_string())?;
        let env = store.env().clone();
        drop(store);
        env.prepare_for_closing().wait();
        let fresh = origins.is_empty() && !collections.iter().any(|name| !name.starts_with('_'));
        Ok((fresh, applied))
    })
    .await
    .map_err(|error| format!("inspect existing replica data: {error}"))?
}

async fn bootstrap_database(
    client: &reqwest::Client,
    config: &Config,
    data_root: &std::path::Path,
    database: &str,
    origin: &str,
    source_epoch: u64,
) -> Result<u64, String> {
    let temp_root = std::env::var_os("NONODB_REPLICATION_BOOTSTRAP_TMP")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    tokio::fs::create_dir_all(&temp_root).await.map_err(|error| {
        format!(
            "create replication bootstrap temp root {}: {error}; set NONODB_REPLICATION_BOOTSTRAP_TMP to a writable directory",
            temp_root.display()
        )
    })?;
    let temp = temp_root.join(format!(
        "nonodb-replication-bootstrap-{}-{}-{}",
        std::process::id(),
        database,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    tokio::fs::create_dir_all(&temp)
        .await
        .map_err(|error| {
            format!(
                "create bootstrap temp dir {}: {error}; set NONODB_REPLICATION_BOOTSTRAP_TMP to a directory with more space",
                temp.display()
            )
        })?;
    let data_file = temp.join("data.mdb");
    let result = async {
        let path = if database == DEFAULT_DATABASE {
            "/v1/replication/snapshot".to_string()
        } else {
            format!("/{database}/v1/replication/snapshot")
        };
        let mut request = client
            .get(format!("{}{}", config.source, path))
            .header(reqwest::header::ACCEPT, "application/octet-stream");
        if let Some(token) = &config.token {
            request = request.bearer_auth(token);
        }
        let response = request
            .send()
            .await
            .map_err(|error| format!("request {path}: {error}"))?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(format!(
                "{path} -> HTTP {}: {}",
                status.as_u16(),
                body.chars().take(500).collect::<String>()
            ));
        }
        if let Some(required) = response.content_length() {
            let available = fs2::available_space(&temp)
                .map_err(|error| format!("check bootstrap temp space: {error}"))?;
            if required > available {
                return Err(format!(
                    "insufficient space for replication snapshot in {}: snapshot is {required} bytes, {available} bytes available; set NONODB_REPLICATION_BOOTSTRAP_TMP to a directory with more space",
                    temp.display()
                ));
            }
        }
        let mut file = tokio::fs::File::create(&data_file)
            .await
            .map_err(|error| format!("create snapshot file: {error}"))?;
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| format!("read snapshot stream: {error}"))?;
            file.write_all(&chunk)
                .await
                .map_err(|error| format!("write snapshot file: {error}"))?;
        }
        file.flush()
            .await
            .map_err(|error| format!("flush snapshot file: {error}"))?;
        drop(file);

        let snapshot_dir = temp.clone();
        let snapshot_head = tokio::task::spawn_blocking(move || -> Result<u64, String> {
            let store = Store::open(&snapshot_dir).map_err(|error| error.to_string())?;
            let head = store
                .replication_head()
                .map_err(|error| error.to_string())?;
            let env = store.env().clone();
            drop(store);
            env.prepare_for_closing().wait();
            Ok(head)
        })
        .await
        .map_err(|error| format!("open snapshot: {error}"))??;
        if snapshot_head == 0 {
            return Err("source snapshot has no replication head".into());
        }
        install_bootstrap_snapshot(
            data_root,
            database,
            origin,
            snapshot_head,
            source_epoch,
            &data_file,
        )
        .await?;
        let database_path = data_root.join(database);
        match copy_bootstrap_sidecars(client, config, database, &database_path).await {
            Ok(copied) if copied > 0 => {
                tracing::info!(database, copied, "copied replica search sidecars");
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(
                    database,
                    error = %error,
                    "sidecar transfer failed; rebuilding from snapshot data"
                );
                match rebuild_bootstrap_search(&database_path).await {
                    Ok(rebuilt) if rebuilt > 0 => {
                        tracing::info!(database, rebuilt, "rebuilt replica search sidecars");
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(
                            database,
                            error = %error,
                            "snapshot installed but search sidecars were not rebuilt; restart with NONODB_REBUILD_MISSING_SEARCH=1"
                        );
                    }
                }
            }
        }
        Ok(snapshot_head)
    }
    .await;
    let _ = tokio::fs::remove_dir_all(&temp).await;
    result
}

async fn bootstrap_sidecar_paths(database_path: &std::path::Path) -> Result<Vec<String>, String> {
    let database_path = database_path.to_path_buf();
    tokio::task::spawn_blocking(move || -> Result<Vec<String>, String> {
        let store = Store::open(&database_path).map_err(|error| error.to_string())?;
        let files = store
            .search_sidecar_files()
            .map_err(|error| error.to_string())?;
        let env = store.env().clone();
        drop(store);
        env.prepare_for_closing().wait();
        Ok(files)
    })
    .await
    .map_err(|error| format!("list search sidecars join error: {error}"))?
}

fn safe_sidecar_path(relative: &str) -> bool {
    let path = std::path::Path::new(relative);
    if path.is_absolute()
        || !path.components().all(|part| {
            matches!(
                part,
                std::path::Component::Normal(_) | std::path::Component::CurDir
            )
        })
    {
        return false;
    }
    let text = path.to_string_lossy();
    text.starts_with("search/") || text.starts_with("vector-ann/")
}

async fn copy_bootstrap_sidecars(
    client: &reqwest::Client,
    config: &Config,
    database: &str,
    database_path: &std::path::Path,
) -> Result<usize, String> {
    let files = bootstrap_sidecar_paths(database_path).await?;
    if files.is_empty() {
        return Ok(0);
    }
    let route = if database == DEFAULT_DATABASE {
        "/v1/replication/snapshot-sidecar".to_string()
    } else {
        format!("/{database}/v1/replication/snapshot-sidecar")
    };
    let mut copied = 0usize;
    for relative in files {
        if !safe_sidecar_path(&relative) {
            return Err(format!("refusing unsafe sidecar path `{relative}`"));
        }
        let mut request = client.get(format!("{}{}?path={}", config.source, route, relative));
        if let Some(token) = &config.token {
            request = request.bearer_auth(token);
        }
        let response = request
            .send()
            .await
            .map_err(|error| format!("request sidecar `{relative}`: {error}"))?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(format!(
                "sidecar `{relative}` -> HTTP {}: {}",
                status.as_u16(),
                body.chars().take(300).collect::<String>()
            ));
        }
        let destination = database_path.join(&relative);
        if let Some(parent) = destination.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|error| format!("create sidecar directory: {error}"))?;
        }
        let temp = destination.with_extension(format!(
            "tmp-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or(0)
        ));
        let mut file = match tokio::fs::File::create(&temp).await {
            Ok(file) => file,
            Err(error) => return Err(format!("create sidecar `{relative}`: {error}")),
        };
        let mut stream = response.bytes_stream();
        let mut write_error = None;
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(chunk) => {
                    if let Err(error) = file.write_all(&chunk).await {
                        write_error = Some(format!("write sidecar `{relative}`: {error}"));
                        break;
                    }
                }
                Err(error) => {
                    write_error = Some(format!("read sidecar `{relative}`: {error}"));
                    break;
                }
            }
        }
        if write_error.is_none() {
            if let Err(error) = file.flush().await {
                write_error = Some(format!("flush sidecar `{relative}`: {error}"));
            }
        }
        if write_error.is_none() {
            if let Err(error) = file.sync_all().await {
                write_error = Some(format!("sync sidecar `{relative}`: {error}"));
            }
        }
        drop(file);
        if let Some(error) = write_error {
            let _ = tokio::fs::remove_file(&temp).await;
            return Err(error);
        }
        if let Err(error) = tokio::fs::rename(&temp, &destination).await {
            let _ = tokio::fs::remove_file(&temp).await;
            return Err(format!("install sidecar `{relative}`: {error}"));
        }
        copied += 1;
    }
    Ok(copied)
}

async fn rebuild_bootstrap_search(database_path: &std::path::Path) -> Result<usize, String> {
    let database_path = database_path.to_path_buf();
    tokio::task::spawn_blocking(move || -> Result<usize, String> {
        let store = Store::open(&database_path).map_err(|error| error.to_string())?;
        let mut rebuilt = 0usize;
        for name in store.collections().map_err(|error| error.to_string())? {
            let collection = store.collection(&name).map_err(|error| error.to_string())?;
            rebuilt += collection
                .rebuild_missing_search_sidecars()
                .map_err(|error| error.to_string())?;
        }
        let env = store.env().clone();
        drop(store);
        env.prepare_for_closing().wait();
        Ok(rebuilt)
    })
    .await
    .map_err(|error| format!("rebuild search sidecars join error: {error}"))?
}

async fn install_bootstrap_snapshot(
    data_root: &std::path::Path,
    database: &str,
    origin: &str,
    head: u64,
    epoch: u64,
    source: &std::path::Path,
) -> Result<(), String> {
    let source_size = tokio::fs::metadata(source)
        .await
        .map_err(|error| format!("stat bootstrap snapshot: {error}"))?
        .len();
    let available = fs2::available_space(data_root)
        .map_err(|error| format!("check data root space: {error}"))?;
    if source_size > available {
        return Err(format!(
            "insufficient space to install replication snapshot in {}: snapshot is {source_size} bytes, {available} bytes available",
            data_root.display()
        ));
    }
    let target = data_root.join(database);
    let backup = data_root.join(format!(".bootstrap-{database}-{}", std::process::id()));
    let _ = tokio::fs::remove_dir_all(&backup).await;
    if target.exists() {
        tokio::fs::rename(&target, &backup)
            .await
            .map_err(|error| format!("move old replica database aside: {error}"))?;
    }
    tokio::fs::create_dir_all(&target)
        .await
        .map_err(|error| format!("create replica database directory: {error}"))?;
    if let Err(error) = tokio::fs::copy(source, target.join("data.mdb")).await {
        let _ = tokio::fs::remove_dir_all(&target).await;
        let _ = tokio::fs::rename(&backup, &target).await;
        return Err(format!("install snapshot data: {error}"));
    }
    let target_for_open = target.clone();
    let origin = origin.to_string();
    let result = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let store = Store::open(&target_for_open).map_err(|error| error.to_string())?;
        store
            .set_replication_state(&origin, head, head, epoch)
            .map_err(|error| error.to_string())?;
        let env = store.env().clone();
        drop(store);
        env.prepare_for_closing().wait();
        Ok(())
    })
    .await
    .map_err(|error| format!("finalize snapshot: {error}"))?;
    if let Err(error) = result {
        let _ = tokio::fs::remove_dir_all(&target).await;
        let _ = tokio::fs::rename(&backup, &target).await;
        return Err(format!("finalize snapshot: {error}"));
    }
    let _ = tokio::fs::remove_dir_all(&backup).await;
    Ok(())
}

pub fn start(
    databases: Arc<Databases>,
    data_root: std::path::PathBuf,
    shutdown: watch::Receiver<bool>,
    shutdown_tx: watch::Sender<bool>,
) -> Result<(), String> {
    tokio::spawn(async move {
        let mut shutdown = shutdown;
        let mut consecutive_failures = 0u32;
        loop {
            if *shutdown.borrow() {
                break;
            }
            let config = match Config::load(&data_root) {
                Ok(Some(config)) => config,
                Ok(None) => {
                    if !role_is_primary() && !paused() && !discovery_urls().is_empty() {
                        if let Ok(Some(source)) = discover_primary(&data_root).await {
                            let token = voter_token()
                                .or_else(|| non_empty_env("NONODB_REPLICATION_SOURCE_TOKEN"));
                            if let Some(token) = token {
                                let databases = default_databases();
                                match set_source_with_token(
                                    &data_root,
                                    &source,
                                    Some(token),
                                    &databases,
                                    1,
                                    500,
                                    "auto",
                                ) {
                                    Ok(_) => tracing::warn!(
                                        source = %source,
                                        "discovered current primary for automatic rejoin"
                                    ),
                                    Err(error) => tracing::warn!(
                                        error = %error,
                                        "automatic rejoin source install failed"
                                    ),
                                }
                            }
                        }
                    }
                    tokio::select! {
                        _ = shutdown.changed() => break,
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                    continue;
                }
                Err(error) => {
                    tracing::warn!(error = %error, "replication source config reload failed");
                    tokio::select! {
                        _ = shutdown.changed() => break,
                        _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                    }
                    continue;
                }
            };
            record_config(&config);
            if paused() {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = tokio::time::sleep(config.interval) => {}
                }
                continue;
            }
            if !writable() {
                let client = match config.client() {
                    Ok(client) => client,
                    Err(error) => {
                        tracing::warn!(error = %error, "replication client config failed");
                        tokio::select! {
                            _ = shutdown.changed() => break,
                            _ = tokio::time::sleep(config.interval) => {}
                        }
                        continue;
                    }
                };
                let mut cycle_failed = false;
                for database in &config.databases {
                    if let Err(error) = pull_database(
                        &client,
                        &config,
                        &data_root,
                        &databases,
                        database,
                        &shutdown_tx,
                    )
                    .await
                    {
                        cycle_failed = true;
                        tracing::warn!(database, error = %error, "replication pull failed");
                    }
                    // Sharded collections keep one replication log per shard.
                    // They are pulled only after the standard database log so
                    // catalog/control-plane changes still land first.
                    if let Err(error) =
                        pull_sharded_database(&client, &config, &data_root, &databases, database)
                            .await
                    {
                        cycle_failed = true;
                        tracing::warn!(database, error = %error, "sharded replication pull failed");
                    }
                }
                if cycle_failed {
                    consecutive_failures = consecutive_failures.saturating_add(1);
                } else {
                    consecutive_failures = 0;
                }
                if consecutive_failures >= 3 {
                    consecutive_failures = 0;
                    match discover_primary(&data_root).await {
                        Ok(Some(source)) if source != config.source => {
                            match set_source(
                                &data_root,
                                &source,
                                &config.databases,
                                config.interval.as_secs(),
                                config.limit,
                                &config.bootstrap,
                            ) {
                                Ok(_) => tracing::warn!(
                                    old_source = %config.source,
                                    new_source = %source,
                                    "rediscovered primary using configured seeds/voters"
                                ),
                                Err(error) => tracing::warn!(
                                    error = %error,
                                    "rediscovered primary could not be installed"
                                ),
                            }
                        }
                        Ok(_) => {}
                        Err(error) => {
                            tracing::warn!(error = %error, "primary discovery failed");
                        }
                    }
                }
            }
            tokio::select! {
                _ = shutdown.changed() => break,
                _ = tokio::time::sleep(config.interval) => {}
            }
        }
        tracing::info!("replication pull loop stopped");
    });
    Ok(())
}

async fn discover_primary(data_root: &std::path::Path) -> Result<Option<String>, String> {
    let token = voter_token()
        .or_else(|| non_empty_env("NONODB_REPLICATION_SOURCE_TOKEN"))
        .or_else(|| {
            Config::load(data_root)
                .ok()
                .flatten()
                .and_then(|config| config.token)
        })
        .ok_or("no voter, cluster peer, or source token configured")?;
    let config = Config::from_env()?;
    let client = config.client()?;
    let self_url = advertise_url();
    for voter in discovery_urls() {
        let response = client
            .get(format!("{voter}/v1/replication/primary"))
            .bearer_auth(&token)
            .timeout(Duration::from_secs(5))
            .send()
            .await;
        let Ok(response) = response else {
            continue;
        };
        if !response.status().is_success() {
            continue;
        }
        let Ok(payload) = response.json::<Value>().await else {
            continue;
        };
        let Some(url) = payload
            .pointer("/result/write_url")
            .and_then(Value::as_str)
            .map(|url| url.trim_end_matches('/'))
            .filter(|url| !url.is_empty())
        else {
            continue;
        };
        if self_url.as_deref() == Some(url) {
            continue;
        }
        let role = payload
            .pointer("/result/role")
            .and_then(Value::as_str)
            .unwrap_or("");
        if role == "primary" {
            return Ok(Some(url.to_string()));
        }
    }
    Ok(None)
}

/// Hard-resync a replica database whose local log diverged from the current
/// source. The data is recreated and the full source log is pulled again.
async fn reset_replicated_database(databases: &Databases, database: &str) -> Result<(), String> {
    let runtime = databases
        .get(database)
        .await
        .map_err(|error| format!("{}: {}", error.code, error.message))?;
    runtime
        .store
        .reset_replica_state()
        .map_err(|error| error.to_string())
}

async fn pull_database(
    client: &reqwest::Client,
    config: &Config,
    data_root: &std::path::Path,
    databases: &Databases,
    database: &str,
    shutdown_tx: &watch::Sender<bool>,
) -> Result<(), String> {
    let runtime = match databases.get(database).await {
        Ok(runtime) => runtime,
        // Online compaction briefly owns this replica database. Defer the pull
        // without trying to create it or counting a failed replica cycle.
        Err(error) if error.code == "database_compacting" => {
            tracing::debug!(
                database,
                "deferring replication pull while database is compacting"
            );
            return Ok(());
        }
        Err(_) => {
            databases
                .create(database)
                .await
                .map_err(|error| format!("create replica database: {}", error.message))?;
            databases
                .get(database)
                .await
                .map_err(|error| format!("open replica database: {}", error.message))?
        }
    };

    for _ in 0..100 {
        if role_is_primary() {
            return Ok(());
        }
        let status = get_json(client, config, database, "status", &[]).await?;
        let source_role = status.get("role").and_then(Value::as_str).unwrap_or("");
        let successor = status
            .get("successor")
            .and_then(Value::as_str)
            .map(|value| value.trim().trim_end_matches('/'))
            .filter(|value| !value.is_empty());
        if source_role != "primary" {
            if let Some(successor) = successor {
                if successor != config.source {
                    set_source(
                        data_root,
                        successor,
                        &config.databases,
                        config.interval.as_secs(),
                        config.limit,
                        &config.bootstrap,
                    )?;
                    tracing::warn!(
                        old_source = %config.source,
                        new_source = successor,
                        "source was demoted; switching replication source to successor"
                    );
                    return Ok(());
                }
            }
        }
        let origin = status
            .get("origin")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or("source replication capture is disabled")?
            .to_string();
        let applied = runtime
            .store
            .replication_applied_global()
            .map_err(|error| error.to_string())?;
        let status_head = status.get("head").and_then(Value::as_u64).unwrap_or(0);
        runtime
            .store
            .set_replication_source_head(&origin, status_head)
            .map_err(|error| error.to_string())?;
        if applied >= status_head {
            PROMOTION_READY.store(true, Ordering::Relaxed);
            if let Err(error) = send_ack(client, config, database, &origin, applied, None).await {
                tracing::warn!(database, error = %error, "replication idle ack failed");
            }
            return Ok(());
        }
        PROMOTION_READY.store(false, Ordering::Relaxed);
        let changes = get_json(
            client,
            config,
            database,
            "changes",
            &[
                ("after", applied.to_string()),
                ("limit", config.limit.to_string()),
            ],
        )
        .await?;
        let batch = changes
            .get("changes")
            .and_then(Value::as_array)
            .ok_or("source changes response is missing `changes`")?;
        if batch.is_empty() {
            if applied < status_head {
                let message = format!(
                    "replication gap: no changes available after {applied}, source head {status_head}"
                );
                metrics::inc(&metrics::REPLICATION_APPLY_ERRORS);
                record_apply_error(&message);
                maybe_restart_for_gap(config, &message, shutdown_tx);
                return Err(message);
            }
            return Ok(());
        }
        let mut applied_any = false;
        let mut observed_epoch = 0u64;
        for value in batch {
            if role_is_primary() {
                return Ok(());
            }
            let txn: ReplicationTxn = serde_json::from_value(value.clone())
                .map_err(|error| format!("decode replication transaction: {error}"))?;
            observed_epoch = observed_epoch.max(txn.epoch);
            match runtime.store.apply_replication_txn(&txn) {
                Ok(applied) => {
                    if applied {
                        applied_any = true;
                        metrics::inc(&metrics::REPLICATION_APPLIED_TOTAL);
                        if let Err(error) =
                            crate::live::notify_applied(&runtime.store, &txn.changes)
                        {
                            tracing::warn!(seq = txn.seq, error = %error, "live apply notification failed");
                        }
                    }
                }
                Err(error) => {
                    metrics::inc(&metrics::REPLICATION_APPLY_ERRORS);
                    let message = format!("apply replication transaction {}: {error}", txn.seq);
                    record_apply_error(&message);
                    if message.contains("sequence mismatch")
                        || message.contains("stale replication epoch")
                    {
                        tracing::error!(
                            database,
                            error = %message,
                            "local replication log diverged from source; resetting replica database"
                        );
                        drop(runtime);
                        if let Err(reset) = reset_replicated_database(databases, database).await {
                            tracing::error!(database, error = %reset, "replica database reset failed");
                        }
                        return Err(message);
                    }
                    maybe_restart_for_gap(config, &message, shutdown_tx);
                    return Err(message);
                }
            }
        }
        if observed_epoch > 0 {
            observe_epoch(observed_epoch).map_err(|error| {
                metrics::inc(&metrics::REPLICATION_APPLY_ERRORS);
                let message = format!("persist observed replication epoch: {error}");
                record_apply_error(&message);
                message
            })?;
        }
        if applied_any {
            runtime.cache.invalidate();
            if let Err(error) = crate::control_plane::apply_remote().await {
                metrics::inc(&metrics::REPLICATION_APPLY_ERRORS);
                let message = format!("apply replicated control plane: {error}");
                record_apply_error(&message);
                return Err(message);
            }
            metrics::set(&metrics::REPLICATION_LAST_SUCCESS_UNIX, unix_now());
            record_success();
            let acked = runtime
                .store
                .replication_applied_global()
                .map_err(|error| error.to_string())?;
            if let Err(error) = send_ack(client, config, database, &origin, acked, None).await {
                tracing::warn!(database, error = %error, "replication ack failed");
            }
        }
        let local = runtime
            .store
            .replication_applied_global()
            .map_err(|error| error.to_string())?;
        PROMOTION_READY.store(local >= status_head, Ordering::Relaxed);
        if batch.len() < config.limit {
            return Ok(());
        }
    }
    Err("replication catch-up exceeded 100 batches".into())
}

async fn get_bytes(
    client: &reqwest::Client,
    config: &Config,
    database: &str,
    action: &str,
    query: &[(&str, String)],
    accept: &str,
) -> Result<Vec<u8>, String> {
    let path = if database == DEFAULT_DATABASE {
        format!("/v1/replication/{action}")
    } else {
        format!("/{database}/v1/replication/{action}")
    };
    let mut url = format!("{}{}", config.source, path);
    if !query.is_empty() {
        url.push('?');
        for (index, (key, value)) in query.iter().enumerate() {
            if index > 0 {
                url.push('&');
            }
            url.push_str(key);
            url.push('=');
            url.push_str(value);
        }
    }
    let mut request = client.get(url).header(reqwest::header::ACCEPT, accept);
    if let Some(token) = &config.token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.map_err(|error| {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let message = format!("request {path}: {error}");
        record_transport_error(&message);
        message
    })?;
    let status = response.status();
    let body = response.bytes().await.map_err(|error| {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let message = format!("read {path} response: {error}");
        record_transport_error(&message);
        message
    })?;
    if !status.is_success() {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let message = format!(
            "{path} -> HTTP {}: {}",
            status.as_u16(),
            String::from_utf8_lossy(&body)
        );
        record_transport_error(&message);
        return Err(message);
    }
    Ok(body.to_vec())
}

fn shard_error(context: &str, error: nonodb_core::shard_replication::SyncError) -> String {
    metrics::inc(&metrics::REPLICATION_APPLY_ERRORS);
    let message = format!("{context}: {}", error.to_json());
    record_apply_error(&message);
    message
}

/// File-level journal for an interrupted shard bootstrap.  It is written next
/// to the `.bootstrap-incomplete` marker so a reconnect can resume completed
/// files instead of re-downloading the whole shard.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct ShardBootstrapProgress {
    #[serde(default)]
    head: u64,
    #[serde(default)]
    files: std::collections::BTreeMap<String, u64>,
}

impl ShardBootstrapProgress {
    fn new(head: u64) -> Self {
        Self {
            head,
            files: std::collections::BTreeMap::new(),
        }
    }
}

fn read_shard_bootstrap_progress(path: &std::path::Path) -> Option<ShardBootstrapProgress> {
    let raw = std::fs::read(path).ok()?;
    serde_json::from_slice(&raw).ok()
}

fn write_shard_bootstrap_progress(
    path: &std::path::Path,
    progress: &ShardBootstrapProgress,
) -> Result<(), String> {
    let temporary = path.with_file_name(format!(
        ".{}.tmp",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("progress")
    ));
    let raw = serde_json::to_vec(progress).map_err(|error| error.to_string())?;
    std::fs::write(&temporary, raw).map_err(|error| error.to_string())?;
    std::fs::rename(&temporary, path).map_err(|error| error.to_string())
}

fn shard_bootstrap_file_complete(
    root: &std::path::Path,
    relative: &str,
    progress: &ShardBootstrapProgress,
) -> bool {
    let Some(expected) = progress.files.get(relative) else {
        return false;
    };
    std::fs::metadata(root.join(relative))
        .map(|metadata| metadata.is_file() && metadata.len() == *expected)
        .unwrap_or(false)
}

fn record_shard_bootstrap_file(
    root: &std::path::Path,
    relative: &str,
    progress: &mut ShardBootstrapProgress,
    progress_path: &std::path::Path,
) -> Result<(), String> {
    let size = std::fs::metadata(root.join(relative))
        .map_err(|error| error.to_string())?
        .len();
    progress.files.insert(relative.to_string(), size);
    write_shard_bootstrap_progress(progress_path, progress)
}

async fn copy_shard_sidecars(
    client: &reqwest::Client,
    config: &Config,
    database: &str,
    shard: &str,
    shard_path: &std::path::Path,
    progress: &mut ShardBootstrapProgress,
    progress_path: &std::path::Path,
) -> Result<(), String> {
    let sidecars = get_json(
        client,
        config,
        database,
        "shards/sidecars",
        &[("path", shard.to_string())],
    )
    .await?;
    for file in sidecars
        .get("files")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
    {
        let Some(file) = file.as_str() else {
            continue;
        };
        let Some(safe_file) = nonodb_core::shard_replication::safe_relative_path(file) else {
            return Err(format!("invalid shard sidecar path `{file}`"));
        };
        let relative = safe_file.to_string_lossy().replace('\\', "/");
        if shard_bootstrap_file_complete(shard_path, &relative, progress) {
            continue;
        }
        let bytes = get_bytes(
            client,
            config,
            database,
            "shards/sidecar",
            &[("path", shard.to_string()), ("file", file.to_string())],
            "application/octet-stream",
        )
        .await?;
        let target = shard_path.join(&safe_file);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        let temporary = target.with_file_name(format!(
            ".{}.tmp",
            target
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("sidecar")
        ));
        std::fs::write(&temporary, &bytes).map_err(|error| error.to_string())?;
        std::fs::rename(&temporary, &target).map_err(|error| error.to_string())?;
        record_shard_bootstrap_file(shard_path, &relative, progress, progress_path)?;
    }
    Ok(())
}

/// Explicitly closes any shard environment registered in this process for
/// `path`. Called before deleting and replacing a shard directory so heed's
/// process-wide environment registry cannot hand back the old data.mdb.
fn close_shard_environment(path: &std::path::Path, map_size: usize) -> Result<(), String> {
    let store = nonodb_core::Store::open_with_map_size(path, map_size)
        .map_err(|error| error.to_string())?;
    store.close();
    Ok(())
}

fn local_shard_state(
    path: &std::path::Path,
    map_size: usize,
    origin: &str,
) -> Result<(u64, u64, u64), String> {
    let store = nonodb_core::Store::open_with_map_size(path, map_size)
        .map_err(|error| error.to_string())?;
    let head = store
        .replication_head()
        .map_err(|error| error.to_string())?;
    let applied = store
        .replication_applied(origin)
        .map_err(|error| error.to_string())?;
    let epoch = store
        .replication_applied_epoch(origin)
        .map_err(|error| error.to_string())?;
    Ok((head, applied, epoch))
}

/// Log head a freshly copied shard snapshot actually contains.
///
/// The shard snapshot endpoint copies the live LMDB environment, so the copy can
/// include transactions appended after the `shards` listing that produced
/// `listed_head` was read. The copied environment's own replication head is the
/// cursor its data reflects; a replica must resume replay from there or it will
/// re-apply (and reject as duplicates) transactions the snapshot already holds.
fn snapshot_shard_head(
    path: &std::path::Path,
    map_size: usize,
    listed_head: u64,
) -> Result<u64, String> {
    let store = nonodb_core::Store::open_with_map_size(path, map_size)
        .map_err(|error| error.to_string())?;
    let head = store
        .replication_head()
        .map_err(|error| error.to_string())?;
    Ok(head.max(listed_head))
}

fn set_local_shard_state(
    path: &std::path::Path,
    map_size: usize,
    origin: &str,
    applied: u64,
    head: u64,
    epoch: u64,
) -> Result<(), String> {
    let store = nonodb_core::Store::open_with_map_size(path, map_size)
        .map_err(|error| error.to_string())?;
    let current_epoch = store.replication_applied_epoch(origin).unwrap_or(0);
    store
        .set_replication_state(origin, applied, head, epoch.max(current_epoch))
        .map_err(|error| error.to_string())
}

/// Pulls shard catalogs and per-shard logs for one database.  Catalog versions
/// and routing epochs are installed before data, each shard is applied
/// idempotently from its persisted cursor, and any gap/mismatch/partial apply
/// is returned as a typed error instead of being reported as caught up.
async fn pull_sharded_database(
    client: &reqwest::Client,
    config: &Config,
    data_root: &std::path::Path,
    databases: &Databases,
    database: &str,
) -> Result<(), String> {
    pull_sharded_database_inner(
        client,
        config,
        data_root,
        databases,
        database,
        role_is_primary(),
    )
    .await
}

async fn pull_sharded_database_inner(
    client: &reqwest::Client,
    config: &Config,
    data_root: &std::path::Path,
    databases: &Databases,
    database: &str,
    primary: bool,
) -> Result<(), String> {
    let listing = get_json(client, config, database, "shards", &[]).await?;
    let origin = listing
        .get("origin")
        .and_then(Value::as_str)
        .filter(|origin| !origin.is_empty())
        .map(str::to_string);
    let Some(origin) = origin else {
        return Ok(());
    };
    let collections = listing
        .get("collections")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if collections.is_empty() {
        return Ok(());
    }
    let root = databases.root().to_path_buf();
    let mut sharded_caught_up = true;
    let mut any_changed = false;
    for collection in collections {
        if primary {
            return Ok(());
        }
        let collection_root = collection
            .get("collection_root")
            .and_then(Value::as_str)
            .ok_or("shard listing is missing collection_root")?
            .to_string();
        let map_size = collection
            .get("map_size")
            .and_then(Value::as_u64)
            .unwrap_or(nonodb_core::store::MAP_SIZE as u64) as usize;
        let collection_relative =
            nonodb_core::shard_replication::safe_relative_path(&collection_root)
                .ok_or_else(|| format!("invalid collection path `{collection_root}` in listing"))?;
        let collection_path = root.join(&collection_relative);
        let collection_database_root = collection_path.parent().unwrap_or(&root).to_path_buf();
        let raw = get_bytes(
            client,
            config,
            database,
            "shards/catalog",
            &[("path", collection_root.clone())],
            "application/json",
        )
        .await?;
        // Publish the catalog only after every shard it records has been
        // bootstrapped or replayed. Installing catalog bytes first makes the
        // collection visible while its shard data is still missing, so a
        // concurrent replica read fails with "missing shard 0".
        //
        // This applies to brand-new collections too. The partial bootstrap
        // stays discoverable through the primary's shard listing plus the
        // per-shard marker/progress journal, so an interrupted copy resumes
        // without publishing a catalog that points at absent shards.
        let collection_name = collection
            .get("collection")
            .and_then(Value::as_str)
            .unwrap_or(&collection_root)
            .to_string();
        let mut collection_rebuilt = false;
        let shards = collection
            .get("shards")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for shard in shards {
            if primary {
                return Ok(());
            }
            let relative = shard
                .get("relative")
                .and_then(Value::as_str)
                .ok_or("shard listing is missing relative path")?;
            let Some(safe) = nonodb_core::shard_replication::safe_relative_path(relative) else {
                return Err(format!("invalid shard path `{relative}` in listing"));
            };
            let shard_path = root.join(&safe);
            let marker = shard_path.join(nonodb_core::shard_replication::SHARD_BOOTSTRAP_MARKER);
            let progress_path =
                shard_path.join(nonodb_core::shard_replication::SHARD_BOOTSTRAP_PROGRESS);
            let head = shard.get("head").and_then(Value::as_u64).unwrap_or(0);
            let epoch = shard.get("epoch").and_then(Value::as_u64).unwrap_or(0);
            // A surviving marker means an earlier bootstrap was interrupted.
            // The journal lets us resume completed files when the source head
            // has not moved; otherwise the snapshot would be stale, so restart.
            let mut progress = None;
            if marker.is_file() {
                match read_shard_bootstrap_progress(&progress_path) {
                    Some(journal) if journal.head == head => progress = Some(journal),
                    _ => {
                        std::fs::remove_dir_all(&shard_path).map_err(|error| error.to_string())?;
                    }
                }
            }
            let mut needs_bootstrap = !shard_path.join("data.mdb").is_file();
            let mut local_state = None;
            if !needs_bootstrap && !marker.is_file() && progress.is_none() {
                let (local_head, local_applied, local_epoch) =
                    local_shard_state(&shard_path, map_size, &origin)?;
                // A clean replica shard's local log is exactly the transactions
                // it applied from the source, so its log head equals the cursor
                // for the source origin. A different value means the shard kept
                // its own log from before failover (or from a previous primary
                // origin): replaying source sequence numbers on top would reuse
                // sequence 1 and cannot converge. Drop and re-bootstrap it from
                // the new primary's snapshot.
                if local_head != local_applied {
                    tracing::warn!(
                        database,
                        collection = %collection_name,
                        shard = relative,
                        local_head,
                        applied = local_applied,
                        source_head = head,
                        "shard replication state diverged; rebuilding from source snapshot"
                    );
                    crate::sharding::close_cached_collection(
                        &collection_database_root,
                        &collection_name,
                    )
                    .map_err(|error| {
                        format!(
                            "close cached sharded collection `{collection_name}` before rebuild: {}",
                            error.message
                        )
                    })?;
                    if shard_path.join("data.mdb").is_file() {
                        close_shard_environment(&shard_path, map_size)?;
                    }
                    if shard_path.exists() {
                        std::fs::remove_dir_all(&shard_path).map_err(|error| error.to_string())?;
                    }
                    needs_bootstrap = true;
                    collection_rebuilt = true;
                    any_changed = true;
                } else {
                    local_state = Some((local_head, local_applied, local_epoch));
                }
            }
            if needs_bootstrap {
                std::fs::create_dir_all(&shard_path).map_err(|error| error.to_string())?;
                std::fs::write(&marker, b"copying").map_err(|error| error.to_string())?;
                let mut journal = match progress {
                    Some(journal) => journal,
                    None => ShardBootstrapProgress::new(head),
                };
                if !progress_path.is_file() {
                    write_shard_bootstrap_progress(&progress_path, &journal)?;
                }
                let snapshot = get_bytes(
                    client,
                    config,
                    database,
                    "shards/snapshot",
                    &[("path", relative.to_string())],
                    "application/octet-stream",
                )
                .await?;
                let temporary = shard_path.join(".data.mdb.tmp");
                std::fs::write(&temporary, &snapshot).map_err(|error| error.to_string())?;
                std::fs::rename(&temporary, shard_path.join("data.mdb"))
                    .map_err(|error| error.to_string())?;
                record_shard_bootstrap_file(&shard_path, "data.mdb", &mut journal, &progress_path)?;
                copy_shard_sidecars(
                    client,
                    config,
                    database,
                    relative,
                    &shard_path,
                    &mut journal,
                    &progress_path,
                )
                .await?;
                // The snapshot is copied from the live environment, so it can
                // already contain log entries newer than the `head` of the
                // listing this pull started from. Resuming the replay from that
                // stale head would re-apply transactions the snapshot already
                // contains and fail with `duplicate key`. The copied
                // environment's own log head is the exact cursor the data
                // reflects.
                let synced = snapshot_shard_head(&shard_path, map_size, head)?;
                set_local_shard_state(&shard_path, map_size, &origin, synced, synced, epoch)?;
                let _ = std::fs::remove_file(&progress_path);
                std::fs::remove_file(&marker).map_err(|error| error.to_string())?;
                if let Err(error) =
                    send_ack(client, config, database, &origin, head, Some(relative)).await
                {
                    tracing::warn!(shard = relative, error = %error, "shard bootstrap ack failed");
                }
                metrics::inc(&metrics::REPLICATION_APPLIED_TOTAL);
                collection_rebuilt = true;
                any_changed = true;
                continue;
            } else if let Some(mut journal) = progress {
                // data.mdb survived the interruption and the source head is
                // unchanged: finish only the sidecars that are still missing.
                copy_shard_sidecars(
                    client,
                    config,
                    database,
                    relative,
                    &shard_path,
                    &mut journal,
                    &progress_path,
                )
                .await?;
                let synced = snapshot_shard_head(&shard_path, map_size, head)?;
                set_local_shard_state(&shard_path, map_size, &origin, synced, synced, epoch)?;
                let _ = std::fs::remove_file(&progress_path);
                std::fs::remove_file(&marker).map_err(|error| error.to_string())?;
                if let Err(error) =
                    send_ack(client, config, database, &origin, head, Some(relative)).await
                {
                    tracing::warn!(shard = relative, error = %error, "shard bootstrap ack failed");
                }
                metrics::inc(&metrics::REPLICATION_APPLIED_TOTAL);
                collection_rebuilt = true;
                any_changed = true;
                continue;
            }
            let (_, mut applied, _) = match local_state {
                Some(state) => state,
                None => local_shard_state(&shard_path, map_size, &origin)?,
            };
            if applied > head {
                return Err(format!(
                    "replica_ahead: shard `{relative}` applied {applied} is ahead of source head {head}"
                ));
            }
            if applied < head {
                sharded_caught_up = false;
            }
            while applied < head {
                let changes = get_json(
                    client,
                    config,
                    database,
                    "shards/changes",
                    &[
                        ("path", relative.to_string()),
                        ("after", applied.to_string()),
                        ("limit", config.limit.to_string()),
                    ],
                )
                .await?;
                let batch = changes
                    .get("changes")
                    .and_then(Value::as_array)
                    .cloned()
                    .ok_or("shard changes response is missing `changes`")?;
                if batch.is_empty() {
                    return Err(format!(
                        "replication_gap: shard `{relative}` has no changes after {applied}, source head {head}"
                    ));
                }
                let txns = batch
                    .iter()
                    .map(|value| {
                        serde_json::from_value::<ReplicationTxn>(value.clone())
                            .map_err(|error| format!("decode shard transaction: {error}"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let path = shard_path.clone();
                let origin = origin.clone();
                let count = tokio::task::spawn_blocking(move || {
                    nonodb_core::shard_replication::apply_shard_txns_with_map_size(
                        &path, &origin, epoch, &txns, map_size,
                    )
                })
                .await
                .map_err(|error| format!("join shard apply: {error}"))?
                .map_err(|error| shard_error("apply shard transactions", error))?;
                if count == 0 {
                    return Err(format!(
                        "replication_gap: shard `{relative}` made no progress after {applied}"
                    ));
                }
                applied += count;
                any_changed = true;
                metrics::add(&metrics::REPLICATION_APPLIED_TOTAL, count);
            }
            set_local_shard_state(&shard_path, map_size, &origin, applied, head, epoch)?;
            if let Err(error) =
                send_ack(client, config, database, &origin, applied, Some(relative)).await
            {
                tracing::warn!(shard = relative, error = %error, "shard replication ack failed");
            }
            metrics::set(&metrics::REPLICATION_LAST_SUCCESS_UNIX, unix_now());
            record_success();
        }
        let catalog_progress = nonodb_core::shard_replication::apply_catalog_bytes(
            &root,
            database,
            &collection_root,
            &raw,
        )
        .map_err(|error| shard_error("apply shard catalog", error))?;
        let catalog_updated = catalog_progress.applied;
        if catalog_updated {
            any_changed = true;
        }
        if catalog_updated || collection_rebuilt {
            // Evict any handle cached before the new catalog / rebuilt shard
            // was installed so the next read opens the new environment.
            if let Err(error) = crate::sharding::close_cached_collection(
                &collection_database_root,
                &collection_name,
            ) {
                crate::sharding::invalidate_cached(&collection_database_root, &collection_name);
                tracing::warn!(
                    collection = %collection_name,
                    error = %error.message,
                    "rebuilt sharded collection was busy; evicted stale cache entry"
                );
            }
        }
    }
    if any_changed {
        if let Ok(runtime) = databases.get(database).await {
            runtime.cache.invalidate();
        }
    }
    if !sharded_caught_up {
        // The standard log may be caught up while a shard is not.  Auto
        // failover must wait for the sharded data as well.
        PROMOTION_READY.store(false, Ordering::Relaxed);
    }
    let _ = data_root;
    Ok(())
}
fn maybe_restart_for_gap(config: &Config, error: &str, shutdown_tx: &watch::Sender<bool>) {
    if !config.restart_on_gap
        || !(error.contains("replication gap")
            || error.contains("sequence mismatch")
            || error.contains("stale replication epoch"))
    {
        return;
    }
    tracing::error!(
        error,
        "replication needs snapshot resync; requesting graceful restart"
    );
    request_restart();
    let _ = shutdown_tx.send(true);
}

async fn post_json(
    client: &reqwest::Client,
    config: &Config,
    database: &str,
    action: &str,
    body: &Value,
) -> Result<Value, String> {
    let path = if database == DEFAULT_DATABASE {
        format!("/v1/replication/{action}")
    } else {
        format!("/{database}/v1/replication/{action}")
    };
    let encoded = serde_json::to_vec(body).map_err(|error| error.to_string())?;
    let mut request = client
        .post(format!("{}{}", config.source, path))
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(encoded);
    if let Some(token) = &config.token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.map_err(|error| {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let message = format!("request {path}: {error}");
        record_transport_error(&message);
        message
    })?;
    let status = response.status();
    let body = response.text().await.map_err(|error| {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let message = format!("read {path} response: {error}");
        record_transport_error(&message);
        message
    })?;
    let payload: Value = serde_json::from_str(&body).map_err(|error| {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let message = format!("decode {path} response: {error}");
        record_transport_error(&message);
        message
    })?;
    if !status.is_success() || payload.get("ok").and_then(Value::as_bool) == Some(false) {
        let code = payload
            .pointer("/error/code")
            .and_then(Value::as_str)
            .unwrap_or("replication_error");
        let message = payload
            .pointer("/error/message")
            .and_then(Value::as_str)
            .unwrap_or("replication request failed");
        let message = format!("{path} -> HTTP {} {code}: {message}", status.as_u16());
        record_transport_error(&message);
        return Err(message);
    }
    payload
        .get("result")
        .cloned()
        .ok_or_else(|| format!("{path} response is missing `result`"))
}

async fn send_ack(
    client: &reqwest::Client,
    config: &Config,
    database: &str,
    origin: &str,
    seq: u64,
    shard: Option<&str>,
) -> Result<(), String> {
    let path = if database == DEFAULT_DATABASE {
        "/v1/replication/ack".to_string()
    } else {
        format!("/{database}/v1/replication/ack")
    };
    let mut payload = serde_json::json!({
        "node": node_id(),
        "origin": origin,
        "seq": seq,
    });
    if let Some(shard) = shard {
        payload["shard"] = shard.into();
    }
    if let Some(advertise) = inferred_advertise_url(config) {
        crate::server_info::set_advertise_url(Some(advertise.clone()));
        payload["advertise_url"] = advertise.into();
    }
    let body = serde_json::to_vec(&payload).map_err(|error| error.to_string())?;
    let mut request = client
        .post(format!("{}{}", config.source, path))
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body);
    if let Some(token) = &config.token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.map_err(|error| {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let message = format!("request {path}: {error}");
        record_transport_error(&message);
        message
    })?;
    let status = response.status();
    let body = response.text().await.map_err(|error| {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let message = format!("read {path} response: {error}");
        record_transport_error(&message);
        message
    })?;
    if !status.is_success() {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let message = format!("{path} -> HTTP {}: {}", status.as_u16(), body);
        record_transport_error(&message);
        return Err(message);
    }
    Ok(())
}

async fn get_json(
    client: &reqwest::Client,
    config: &Config,
    database: &str,
    action: &str,
    query: &[(&str, String)],
) -> Result<Value, String> {
    let path = if database == DEFAULT_DATABASE {
        format!("/v1/replication/{action}")
    } else {
        format!("/{database}/v1/replication/{action}")
    };
    let mut url = format!("{}{}", config.source, path);
    if !query.is_empty() {
        url.push('?');
        for (index, (key, value)) in query.iter().enumerate() {
            if index > 0 {
                url.push('&');
            }
            url.push_str(key);
            url.push('=');
            url.push_str(value);
        }
    }
    let mut request = client
        .get(url)
        .header(reqwest::header::ACCEPT, "application/json");
    if let Some(token) = &config.token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.map_err(|error| {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let message = format!("request {path}: {error}");
        record_transport_error(&message);
        message
    })?;
    let status = response.status();
    let body = response.text().await.map_err(|error| {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let message = format!("read {path} response: {error}");
        record_transport_error(&message);
        message
    })?;
    let payload: Value = serde_json::from_str(&body).map_err(|error| {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let message = format!("decode {path} response: {error}");
        record_transport_error(&message);
        message
    })?;
    if !status.is_success() || payload.get("ok").and_then(Value::as_bool) == Some(false) {
        metrics::inc(&metrics::REPLICATION_TRANSPORT_ERRORS);
        let code = payload
            .pointer("/error/code")
            .and_then(Value::as_str)
            .unwrap_or("replication_error");
        let message = payload
            .pointer("/error/message")
            .and_then(Value::as_str)
            .unwrap_or("replication request failed");
        return Err(format!(
            "{path} -> HTTP {} {code}: {message}",
            status.as_u16()
        ));
    }
    payload
        .get("result")
        .cloned()
        .ok_or_else(|| format!("{path} response is missing `result`"))
}

#[cfg(test)]
mod advertise_tests {
    use super::inferred_advertise_url_for;

    #[test]
    fn explicit_lan_address_is_advertised() {
        assert_eq!(
            inferred_advertise_url_for("http://10.0.0.10:7902", "10.0.0.50:7912", false),
            Some("http://10.0.0.50:7912".into())
        );
        assert_eq!(
            inferred_advertise_url_for("https://10.0.0.10:7902", "10.0.0.50:7912", true),
            Some("https://10.0.0.50:7912".into())
        );
    }

    #[test]
    fn loopback_is_not_advertised() {
        assert_eq!(
            inferred_advertise_url_for("http://10.0.0.10:7902", "127.0.0.1:7912", false),
            None
        );
        assert_eq!(
            inferred_advertise_url_for("http://127.0.0.1:7902", "0.0.0.0:7912", false),
            None
        );
    }
}

#[cfg(test)]
mod sharded_pull_tests {
    use super::*;
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};

    use axum::{
        extract::{Query, State},
        http::{header, StatusCode},
        response::{IntoResponse, Response},
        routing::get,
        Json, Router,
    };
    use nonodb_core::replication::ReplicationOp;
    use nonodb_core::shard::{ShardKey, ShardOptions, ShardedCollection};
    use nonodb_core::shard_replication::{
        discover_shards, document_change, sharded_status, ShardLocation,
    };

    const ORIGIN: &str = "node-a";

    #[derive(Clone)]
    struct Mock {
        primary: PathBuf,
        origin: String,
        ack_log: Arc<Mutex<Vec<Value>>>,
        sidecar_requests: Arc<Mutex<HashMap<String, usize>>>,
        fail_sidecar: Arc<Mutex<Option<String>>>,
    }

    impl Mock {
        fn new(primary: PathBuf) -> Self {
            Self {
                primary,
                origin: ORIGIN.to_string(),
                ack_log: Arc::new(Mutex::new(Vec::new())),
                sidecar_requests: Arc::new(Mutex::new(HashMap::new())),
                fail_sidecar: Arc::new(Mutex::new(None)),
            }
        }
    }

    fn location(primary: &Path, relative: &str) -> ShardLocation {
        discover_shards(primary)
            .unwrap()
            .into_iter()
            .find(|location| location.relative == relative)
            .unwrap()
    }

    async fn listing(State(mock): State<Mock>) -> Json<Value> {
        let collections = sharded_status(&mock.primary, true, Some(mock.origin.as_str())).unwrap();
        Json(serde_json::json!({
            "ok": true,
            "result": {
                "database": DEFAULT_DATABASE,
                "sharded": !collections.is_empty(),
                "origin": mock.origin,
                "role": "primary",
                "collections": collections,
            }
        }))
    }

    async fn catalog(
        State(mock): State<Mock>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Response {
        let path = mock
            .primary
            .join(query["path"].as_str())
            .join("catalog.json");
        match std::fs::read(path) {
            Ok(raw) => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                raw,
            )
                .into_response(),
            Err(error) => (StatusCode::NOT_FOUND, error.to_string()).into_response(),
        }
    }

    async fn changes(
        State(mock): State<Mock>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Json<Value> {
        let location = location(&mock.primary, &query["path"]);
        let store = Store::open_with_map_size(&location.path, 32 * 1024 * 1024).unwrap();
        let after = query["after"].parse().unwrap();
        let limit = query["limit"].parse().unwrap();
        let head = store.replication_head().unwrap();
        let changes = store.replication_after(after, limit).unwrap();
        Json(serde_json::json!({
            "ok": true,
            "result": {
                "path": location.relative,
                "head": head,
                "after": after,
                "changes": changes,
            }
        }))
    }

    async fn snapshot(
        State(mock): State<Mock>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Response {
        let location = location(&mock.primary, &query["path"]);
        match std::fs::read(location.path.join("data.mdb")) {
            Ok(raw) => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/octet-stream")],
                raw,
            )
                .into_response(),
            Err(error) => (StatusCode::NOT_FOUND, error.to_string()).into_response(),
        }
    }

    fn walk(root: &Path, relative: &str, out: &mut Vec<String>) {
        for entry in std::fs::read_dir(root).unwrap().flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if name == "data.mdb"
                || name == "lock.mdb"
                || name.starts_with('.')
                || name == "data.mdb.compacting"
                || name.starts_with("data.mdb.before-")
            {
                continue;
            }
            let child = if relative.is_empty() {
                name.clone()
            } else {
                format!("{relative}/{name}")
            };
            if entry.file_type().unwrap().is_dir() {
                walk(&entry.path(), &child, out);
            } else {
                out.push(child);
            }
        }
    }

    async fn sidecars(
        State(mock): State<Mock>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Json<Value> {
        let location = location(&mock.primary, &query["path"]);
        let mut files = Vec::new();
        walk(&location.path, "", &mut files);
        files.sort();
        Json(serde_json::json!({
            "ok": true,
            "result": {"path": location.relative, "files": files},
        }))
    }

    async fn sidecar(
        State(mock): State<Mock>,
        Query(query): Query<HashMap<String, String>>,
    ) -> Response {
        let file = query["file"].clone();
        *mock
            .sidecar_requests
            .lock()
            .unwrap()
            .entry(file.clone())
            .or_default() += 1;
        let fail = {
            let mut pending = mock.fail_sidecar.lock().unwrap();
            if pending.as_deref() == Some(file.as_str()) {
                *pending = None;
                true
            } else {
                false
            }
        };
        if fail {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "injected sidecar failure",
            )
                .into_response();
        }
        let location = location(&mock.primary, &query["path"]);
        let path = location.path.join(&query["file"]);
        match std::fs::read(path) {
            Ok(raw) => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/octet-stream")],
                raw,
            )
                .into_response(),
            Err(error) => (StatusCode::NOT_FOUND, error.to_string()).into_response(),
        }
    }

    async fn ack(State(mock): State<Mock>, Json(body): Json<Value>) -> Json<Value> {
        mock.ack_log.lock().unwrap().push(body.clone());
        Json(serde_json::json!({"ok": true, "result": body}))
    }

    fn append(primary: &Path, shard: usize, round: u64) {
        let location = discover_shards(primary)
            .unwrap()
            .into_iter()
            .find(|location| location.shard == shard)
            .unwrap();
        let store = Store::open_with_map_size(&location.path, 32 * 1024 * 1024).unwrap();
        let id = format!("s{shard}-r{round}");
        let mut wtxn = store.write_txn().unwrap();
        store
            .append_replication_txn_ops_with_epoch_in(
                &mut wtxn,
                ORIGIN,
                1,
                vec![document_change(
                    "docs",
                    "insert",
                    &id,
                    None,
                    Some(serde_json::json!({"_id": id})),
                )],
                vec![ReplicationOp::Document { change: 0 }],
            )
            .unwrap();
        wtxn.commit().unwrap();
    }

    #[tokio::test]
    async fn pulls_full_and_incremental_shard_state_over_http() {
        let dir = tempfile::tempdir().unwrap();
        let primary = dir.path().join("primary");
        let replica = dir.path().join("replica");
        std::fs::create_dir_all(&primary).unwrap();
        {
            let collection = ShardedCollection::create(
                &primary,
                "docs",
                ShardOptions {
                    shards: 2,
                    map_size: 32 * 1024 * 1024,
                    settings: Default::default(),
                    key: ShardKey::Hash,
                    timeseries: None,
                    encryption: None,
                },
            )
            .unwrap();
            collection.close();
        }
        append(&primary, 0, 0);
        append(&primary, 1, 0);
        let first_path = discover_shards(&primary)
            .unwrap()
            .into_iter()
            .find(|location| location.shard == 0)
            .unwrap()
            .path;
        std::fs::write(first_path.join("colproj-test.bin"), b"sidecar").unwrap();

        let mock = Mock::new(primary.clone());
        let app = Router::new()
            .route("/v1/replication/shards", get(listing))
            .route("/v1/replication/shards/catalog", get(catalog))
            .route("/v1/replication/shards/changes", get(changes))
            .route("/v1/replication/shards/snapshot", get(snapshot))
            .route("/v1/replication/shards/sidecars", get(sidecars))
            .route("/v1/replication/shards/sidecar", get(sidecar))
            .route("/v1/replication/ack", axum::routing::post(ack))
            .with_state(mock.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let databases = Databases::open(&replica).unwrap();
        let config = Config {
            source: format!("http://{address}"),
            token: None,
            databases: vec![DEFAULT_DATABASE.to_string()],
            interval: Duration::from_secs(1),
            limit: 100,
            ca_file: None,
            cert_file: None,
            key_file: None,
            bootstrap: "auto".into(),
            restart_on_gap: false,
        };
        let client = config.client().unwrap();
        pull_sharded_database_inner(
            &client,
            &config,
            &replica,
            &databases,
            DEFAULT_DATABASE,
            false,
        )
        .await
        .unwrap();

        let replicated = discover_shards(&replica).unwrap();
        assert_eq!(replicated.len(), 2);
        let source_catalog = nonodb_core::shard::read_catalog(&primary.join("docs")).unwrap();
        let replica_catalog = nonodb_core::shard::read_catalog(&replica.join("docs")).unwrap();
        assert_eq!(source_catalog.version, replica_catalog.version);
        assert_eq!(source_catalog.routing_epoch, replica_catalog.routing_epoch);
        for location in &replicated {
            assert!(location.path.join("colproj-test.bin").is_file() || location.shard == 1);
            let store = Store::open_with_map_size(&location.path, 32 * 1024 * 1024).unwrap();
            assert_eq!(store.replication_applied(ORIGIN).unwrap(), 1);
            assert_eq!(store.replication_source_head(ORIGIN).unwrap(), 1);
        }

        // Incremental pull and idempotent replay.
        append(&primary, 0, 1);
        append(&primary, 1, 1);
        pull_sharded_database_inner(
            &client,
            &config,
            &replica,
            &databases,
            DEFAULT_DATABASE,
            false,
        )
        .await
        .unwrap();
        pull_sharded_database_inner(
            &client,
            &config,
            &replica,
            &databases,
            DEFAULT_DATABASE,
            false,
        )
        .await
        .unwrap();
        for location in discover_shards(&replica).unwrap() {
            let store = Store::open_with_map_size(&location.path, 32 * 1024 * 1024).unwrap();
            assert_eq!(store.replication_applied(ORIGIN).unwrap(), 2);
            assert_eq!(store.replication_head().unwrap(), 2);
        }
        let acks = mock.ack_log.lock().unwrap().clone();
        let mut last = HashMap::new();
        for ack in &acks {
            if let Some(shard) = ack.get("shard").and_then(Value::as_str) {
                last.insert(shard.to_string(), ack["seq"].as_u64());
            }
        }
        assert_eq!(last.len(), 2, "each shard must ACK its own applied seq");
        assert!(last.values().all(|seq| *seq == Some(2)));
    }

    #[tokio::test]
    async fn rejoins_diverged_shard_log_after_primary_origin_change() {
        let dir = tempfile::tempdir().unwrap();
        let primary = dir.path().join("primary");
        let replica = dir.path().join("replica");
        std::fs::create_dir_all(&primary).unwrap();
        std::fs::create_dir_all(&replica).unwrap();
        let options = || ShardOptions {
            shards: 2,
            map_size: 32 * 1024 * 1024,
            settings: Default::default(),
            key: ShardKey::Hash,
            timeseries: None,
            encryption: None,
        };

        let after_id = {
            let collection = ShardedCollection::create_with_replication(
                &primary,
                "docs",
                options(),
                "old-primary",
                1,
            )
            .unwrap();
            // Force both writes onto the same physical shard so the new
            // primary reuses that shard's sequence 1 for its post-failover
            // write, exactly like the partition rejoin regression.
            let shard = collection.route_shard("before");
            let mut index = 0usize;
            let after_id = loop {
                let candidate = format!("after-{index}");
                if collection.route_shard(&candidate) == shard {
                    break candidate;
                }
                index += 1;
            };
            collection
                .insert_one(serde_json::json!({"_id": "before"}))
                .unwrap();
            collection.close();
            after_id
        };
        // New primary: seq 1 is the transaction captured before failover under
        // the old primary's origin; after promotion its own writes continue at
        // seq 2 under its new origin.
        {
            let collection =
                ShardedCollection::open_with_replication(&primary, "docs", "new-primary", 2)
                    .unwrap();
            collection
                .insert_one(serde_json::json!({"_id": after_id}))
                .unwrap();
            collection.close();
        }

        // Old primary: it kept its own shard replication log (seq 1 under its
        // own origin), and has no applied cursor for the new primary's origin.
        // Replaying source seq 1 on top of local head 1 used to fail with
        // "replica log sequence mismatch" forever.
        {
            let collection = ShardedCollection::create_with_replication(
                &replica,
                "docs",
                options(),
                "old-primary",
                1,
            )
            .unwrap();
            collection
                .insert_one(serde_json::json!({"_id": "before"}))
                .unwrap();
            collection.close();
        }

        let mut mock = Mock::new(primary.clone());
        mock.origin = "new-primary".into();
        let app = Router::new()
            .route("/v1/replication/shards", get(listing))
            .route("/v1/replication/shards/catalog", get(catalog))
            .route("/v1/replication/shards/changes", get(changes))
            .route("/v1/replication/shards/snapshot", get(snapshot))
            .route("/v1/replication/shards/sidecars", get(sidecars))
            .route("/v1/replication/shards/sidecar", get(sidecar))
            .route("/v1/replication/ack", axum::routing::post(ack))
            .with_state(mock.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let databases = Databases::open(&replica).unwrap();
        let config = Config {
            source: format!("http://{address}"),
            token: None,
            databases: vec![DEFAULT_DATABASE.to_string()],
            interval: Duration::from_secs(1),
            limit: 100,
            ca_file: None,
            cert_file: None,
            key_file: None,
            bootstrap: "auto".into(),
            restart_on_gap: false,
        };
        let client = config.client().unwrap();
        pull_sharded_database_inner(
            &client,
            &config,
            &replica,
            &databases,
            DEFAULT_DATABASE,
            false,
        )
        .await
        .unwrap();

        let collection = ShardedCollection::open(&replica, "docs").unwrap();
        assert_eq!(
            collection.count(&serde_json::json!({})).unwrap(),
            2,
            "rejoined shard must expose the new primary's full data"
        );
        collection.close();
        for location in discover_shards(&replica).unwrap() {
            let store = Store::open_with_map_size(&location.path, 32 * 1024 * 1024).unwrap();
            let source_location = discover_shards(&primary)
                .unwrap()
                .into_iter()
                .find(|source| source.relative == location.relative)
                .unwrap();
            let source =
                Store::open_with_map_size(&source_location.path, 32 * 1024 * 1024).unwrap();
            let source_head = source.replication_head().unwrap();
            assert_eq!(store.replication_head().unwrap(), source_head);
            assert_eq!(
                store.replication_applied("new-primary").unwrap(),
                source_head
            );
            assert_eq!(
                store.replication_source_head("new-primary").unwrap(),
                source_head
            );
        }
    }

    #[tokio::test]
    async fn interrupted_shard_bootstrap_resumes_at_file_level() {
        let dir = tempfile::tempdir().unwrap();
        let primary = dir.path().join("primary");
        let replica = dir.path().join("replica");
        std::fs::create_dir_all(&primary).unwrap();
        {
            let collection = ShardedCollection::create(
                &primary,
                "docs",
                ShardOptions {
                    shards: 2,
                    map_size: 32 * 1024 * 1024,
                    settings: Default::default(),
                    key: ShardKey::Hash,
                    timeseries: None,
                    encryption: None,
                },
            )
            .unwrap();
            collection.close();
        }
        append(&primary, 0, 0);
        append(&primary, 1, 0);
        let first_path = discover_shards(&primary)
            .unwrap()
            .into_iter()
            .find(|location| location.shard == 0)
            .unwrap()
            .path;
        std::fs::write(first_path.join("a-sidecar.bin"), b"first").unwrap();
        std::fs::write(first_path.join("b-sidecar.bin"), b"second").unwrap();

        let mock = Mock::new(primary.clone());
        *mock.fail_sidecar.lock().unwrap() = Some("b-sidecar.bin".into());
        let app = Router::new()
            .route("/v1/replication/shards", get(listing))
            .route("/v1/replication/shards/catalog", get(catalog))
            .route("/v1/replication/shards/changes", get(changes))
            .route("/v1/replication/shards/snapshot", get(snapshot))
            .route("/v1/replication/shards/sidecars", get(sidecars))
            .route("/v1/replication/shards/sidecar", get(sidecar))
            .route("/v1/replication/ack", axum::routing::post(ack))
            .with_state(mock.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let databases = Databases::open(&replica).unwrap();
        let config = Config {
            source: format!("http://{address}"),
            token: None,
            databases: vec![DEFAULT_DATABASE.to_string()],
            interval: Duration::from_secs(1),
            limit: 100,
            ca_file: None,
            cert_file: None,
            key_file: None,
            bootstrap: "auto".into(),
            restart_on_gap: false,
        };
        let client = config.client().unwrap();
        let first = pull_sharded_database_inner(
            &client,
            &config,
            &replica,
            &databases,
            DEFAULT_DATABASE,
            false,
        )
        .await;
        assert!(first.is_err(), "injected sidecar failure must surface");

        // A brand-new replica must not publish the catalog before every
        // shard is ready, otherwise a concurrent read fails with "missing
        // shard 0". The interrupted shard stays discoverable by its source
        // relative path and marker/journal.
        assert!(
            !replica.join("docs").join("catalog.json").is_file(),
            "catalog must not be published while a shard bootstrap is incomplete"
        );
        assert!(discover_shards(&replica).unwrap().is_empty());
        let shard_relative = discover_shards(&primary)
            .unwrap()
            .into_iter()
            .find(|location| location.shard == 0)
            .unwrap()
            .relative;
        let shard = replica.join(shard_relative);
        assert!(shard
            .join(nonodb_core::shard_replication::SHARD_BOOTSTRAP_MARKER)
            .is_file());
        assert!(shard
            .join(nonodb_core::shard_replication::SHARD_BOOTSTRAP_PROGRESS)
            .is_file());
        assert_eq!(
            mock.sidecar_requests
                .lock()
                .unwrap()
                .get("a-sidecar.bin")
                .copied(),
            Some(1)
        );

        pull_sharded_database_inner(
            &client,
            &config,
            &replica,
            &databases,
            DEFAULT_DATABASE,
            false,
        )
        .await
        .unwrap();
        // The completed sidecar was not downloaded twice; the failed one was
        // retried, and the marker/journal disappeared after completion.
        let requests = mock.sidecar_requests.lock().unwrap().clone();
        assert_eq!(requests.get("a-sidecar.bin").copied(), Some(1));
        assert_eq!(requests.get("b-sidecar.bin").copied(), Some(2));
        assert!(!shard
            .join(nonodb_core::shard_replication::SHARD_BOOTSTRAP_MARKER)
            .exists());
        assert!(!shard
            .join(nonodb_core::shard_replication::SHARD_BOOTSTRAP_PROGRESS)
            .exists());
        for name in ["a-sidecar.bin", "b-sidecar.bin"] {
            assert!(shard.join(name).is_file());
        }
        let store = Store::open_with_map_size(&shard, 32 * 1024 * 1024).unwrap();
        assert_eq!(store.replication_applied(ORIGIN).unwrap(), 1);
        assert!(replica.join("docs").join("catalog.json").is_file());
        let replicated = discover_shards(&replica).unwrap();
        assert_eq!(replicated.len(), 2);
    }
}

#[cfg(test)]
mod pull_deferral_tests {
    use super::*;

    #[tokio::test]
    async fn pull_database_defers_while_database_is_compacting() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let app = data.join("app");
        {
            let store = Store::open(&app).unwrap();
            store.close();
        }
        let databases = Databases::open(&data).unwrap();
        let compacting = databases.begin_compacting_for_test("app");
        let config = Config {
            source: "http://127.0.0.1:9".into(),
            token: None,
            databases: vec!["app".into()],
            interval: Duration::from_secs(1),
            limit: 100,
            ca_file: None,
            cert_file: None,
            key_file: None,
            bootstrap: "auto".into(),
            restart_on_gap: false,
        };
        let client = config.client().unwrap();
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let result = pull_database(&client, &config, &data, &databases, "app", &shutdown_tx).await;
        assert!(
            result.is_ok(),
            "a compacting database must defer the pull, got: {result:?}"
        );
        let error = match databases.get("app").await {
            Ok(_) => panic!("compacting database must stay alert"),
            Err(error) => error,
        };
        assert_eq!(error.code, "database_compacting");

        drop(compacting);
        assert!(databases.get("app").await.is_ok());
    }
}
