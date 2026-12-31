//! Thin Rust client for nonodb.
//!
//! The client speaks HTTP/JSON to `nonodb-daemon`. On Unix it can connect to the
//! daemon's Unix socket; with a base URL it uses TCP (optionally TLS). The client
//! keeps no sessions and performs no query logic itself.
//!
//! ```no_run
//! use nonodb_client::Client;
//! use serde_json::json;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let db = Client::unix("/tmp/nonodb-run/nonodb.sock")?;
//! let users = db.collection("users");
//! let id = users.insert(&json!({"name": "Ada", "age": 36}))?;
//! let adults = users.find(&nonodb_client::FindQuery::new(json!({"age": {"$gte": 18}})))?;
//! println!("inserted {id}, found {} documents", adults.len());
//! # Ok(())
//! # }
//! ```

use std::fmt;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// Values that name the daemon's columnar storage instead of a feature. They
/// are accepted for compatibility but never sent as a `profile`: new
/// collections are columnar and the storage type is not a caller choice.
const STORAGE_PROFILES: [&str; 3] = ["", "standard", "columnar"];

/// Maps a requested collection `profile` to the feature profile sent on the
/// wire. The default and the legacy `standard`/`columnar` spellings are
/// dropped; `vault`, `timeseries`, and future profiles pass through.
fn feature_profile(profile: &str) -> Option<&str> {
    let value = profile.trim();
    let lower = value.to_ascii_lowercase();
    if STORAGE_PROFILES.contains(&lower.as_str()) {
        return None;
    }
    if lower == "time-series" {
        return Some("timeseries");
    }
    Some(value)
}

/// Error returned by the client or by the daemon.
#[derive(Debug)]
pub enum Error {
    /// The daemon returned `{"ok": false, "error": {"code", "message"}}`.
    Api {
        code: String,
        message: String,
        /// Primary endpoint advertised for `read_only` errors.
        write_url: Option<String>,
    },
    /// Transport or HTTP-layer error.
    Http(reqwest::Error),
    /// JSON serialization/deserialization error.
    Json(serde_json::Error),
    /// The daemon returned a response that was not understood.
    InvalidResponse(String),
    /// Invalid client configuration.
    Config(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Api { code, message, .. } => write!(f, "{code}: {message}"),
            Error::Http(err) => write!(f, "{err}"),
            Error::Json(err) => write!(f, "{err}"),
            Error::InvalidResponse(message) => write!(f, "invalid response: {message}"),
            Error::Config(message) => write!(f, "configuration: {message}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Http(err) => Some(err),
            Error::Json(err) => Some(err),
            _ => None,
        }
    }
}

impl From<reqwest::Error> for Error {
    fn from(value: reqwest::Error) -> Self {
        Error::Http(value)
    }
}

impl From<serde_json::Error> for Error {
    fn from(value: serde_json::Error) -> Self {
        Error::Json(value)
    }
}

impl Error {
    /// The daemon error code, when the failure came from the API.
    pub fn code(&self) -> Option<&str> {
        match self {
            Error::Api { code, .. } => Some(code),
            _ => None,
        }
    }

    /// True for the daemon's typed sharded refusal. Python, Node.js and Go
    /// clients expose the same code; the HTTP API uses the same message.
    pub fn is_unsupported(&self) -> bool {
        matches!(self.code(), Some("unsupported_operation" | "cross_shard"))
    }
}

/// Options for [`Client::create_sharded_collection`].
#[derive(Debug, Clone, Default)]
pub struct ShardedCreate {
    /// Number of shards; the daemon defaults to 10.
    pub shards: Option<u32>,
    /// `hash` (default), `suffix`, or a field/range spec object.
    pub shard_key: Option<String>,
    /// Per-shard LMDB map size in bytes.
    pub map_size: Option<u64>,
    /// `columnar` (default) or `timeseries`.
    pub profile: Option<String>,
    pub columnar: Option<Value>,
    pub timeseries: Option<Value>,
    pub ttl_seconds: Option<u64>,
}

impl ShardedCreate {
    /// Options for `shards` shards, hashing `_id`.
    pub fn new(shards: u32) -> Self {
        Self {
            shards: Some(shards),
            ..Self::default()
        }
    }
}

/// A bounded server-side cursor over a single or sharded collection.
///
/// The daemon mints the page order and the resume token, so a sharded
/// collection pages exactly like a single store. Call [`Cursor::close`] when
/// stopping early.
pub struct Cursor {
    client: Client,
    cursor_id: u64,
    resume_token: Option<String>,
    batch_size: Option<u64>,
    docs: std::collections::VecDeque<Value>,
    has_more: bool,
    closed: bool,
}

impl Cursor {
    /// The server-side cursor identifier.
    pub fn cursor_id(&self) -> u64 {
        self.cursor_id
    }

    /// The opaque resume token for the current page.
    pub fn resume_token(&self) -> Option<&str> {
        self.resume_token.as_deref()
    }

    /// Return the next page, or an empty vector once exhausted.
    pub fn next_batch(&mut self) -> Result<Vec<Value>> {
        if !self.docs.is_empty() {
            return Ok(self.docs.drain(..).collect());
        }
        if !self.has_more || self.closed {
            return Ok(Vec::new());
        }
        let mut payload = json!({"op": "get_more", "cursor_id": self.cursor_id});
        if let Some(batch_size) = self.batch_size {
            payload["batch_size"] = json!(batch_size);
        }
        let result = self.client.exec(payload)?;
        self.apply_page(result)
    }

    /// Release the server-side cursor.
    pub fn close(&mut self) -> Result<bool> {
        if self.closed {
            return Ok(false);
        }
        self.closed = true;
        self.docs.clear();
        self.has_more = false;
        let result = self.client.exec(json!({
            "op": "close_cursor",
            "cursor_id": self.cursor_id,
        }))?;
        Ok(result
            .get("closed")
            .and_then(Value::as_bool)
            .unwrap_or(false))
    }

    fn apply_page(&mut self, result: Value) -> Result<Vec<Value>> {
        if let Some(token) = result.get("resume_token").and_then(Value::as_str) {
            self.resume_token = Some(token.to_string());
        }
        let docs = result
            .get("docs")
            .cloned()
            .map(value_array)
            .transpose()?
            .unwrap_or_default();
        self.has_more = result
            .get("has_more")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            && !docs.is_empty();
        Ok(docs)
    }

    fn from_page(client: Client, result: Value, batch_size: Option<u64>) -> Result<Self> {
        let cursor_id = result
            .get("cursor_id")
            .and_then(Value::as_u64)
            .ok_or_else(|| Error::InvalidResponse("missing cursor_id".into()))?;
        let resume_token = result
            .get("resume_token")
            .and_then(Value::as_str)
            .map(str::to_string);
        let docs = result
            .get("docs")
            .cloned()
            .map(value_array)
            .transpose()?
            .unwrap_or_default();
        let has_more = result
            .get("has_more")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        Ok(Self {
            client,
            cursor_id,
            resume_token,
            batch_size,
            docs: docs.into(),
            has_more,
            closed: false,
        })
    }
}

/// Result type used by the client.
pub type Result<T> = std::result::Result<T, Error>;

/// Builder for [`Client`].
#[derive(Clone, Debug, Default)]
pub struct ClientBuilder {
    socket_path: Option<PathBuf>,
    base_url: Option<String>,
    database: Option<String>,
    token: Option<String>,
    timeout: Option<Duration>,
    verify: Option<bool>,
    client_cert: Option<PathBuf>,
    client_key: Option<PathBuf>,
    ca_cert: Option<PathBuf>,
    write_url: Option<String>,
    auto_primary: Option<bool>,
}

impl ClientBuilder {
    /// Connect through a Unix domain socket (Unix only).
    pub fn socket_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.socket_path = Some(path.into());
        self
    }

    /// Connect through HTTP over TCP/TLS, for example `http://127.0.0.1:7878`.
    ///
    /// When `base_url` is set, it takes precedence over `socket_path`.
    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = Some(url.into());
        self
    }

    /// Select a database inside a multi-database daemon.
    /// Defaults to `NONODB_DB`, then `default`.
    pub fn database(mut self, database: impl Into<String>) -> Self {
        self.database = Some(database.into());
        self
    }

    /// Bearer token. Defaults to `NONODB_TOKEN`.
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Request timeout. Defaults to `NONODB_TIMEOUT` seconds, then 10 seconds.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Verify TLS certificates. Defaults to `NONODB_TLS_VERIFY` (enabled).
    pub fn verify(mut self, verify: bool) -> Self {
        self.verify = Some(verify);
        self
    }

    /// Client certificate and private key for mutual TLS.
    ///
    /// Defaults to `NONODB_TLS_CLIENT_CERT` and `NONODB_TLS_CLIENT_KEY`.
    pub fn client_cert(
        mut self,
        cert_path: impl Into<PathBuf>,
        key_path: impl Into<PathBuf>,
    ) -> Self {
        self.client_cert = Some(cert_path.into());
        self.client_key = Some(key_path.into());
        self
    }

    /// Custom CA certificate for verifying the daemon or client certificates.
    /// Defaults to `NONODB_TLS_CA`.
    pub fn ca_cert(mut self, path: impl Into<PathBuf>) -> Self {
        self.ca_cert = Some(path.into());
        self
    }

    /// Route writes to a separate primary endpoint while reads keep using the
    /// configured socket or base URL. Defaults to `NONODB_WRITE_URL`.
    pub fn write_url(mut self, url: impl Into<String>) -> Self {
        self.write_url = Some(url.into().trim_end_matches('/').to_string());
        self
    }

    /// Discover the write endpoint from `/readyz` and retry a write once after
    /// an explicit `read_only` response. Defaults to `NONODB_AUTO_PRIMARY`.
    pub fn auto_primary(mut self, enabled: bool) -> Self {
        self.auto_primary = Some(enabled);
        self
    }

    /// Build the client.
    pub fn build(self) -> Result<Client> {
        let base_url_given = self.base_url.is_some();
        let env_base_url = (!base_url_given)
            .then(|| std::env::var("NONODB_URL").ok())
            .flatten();
        let base_url = self
            .base_url
            .or(env_base_url)
            .unwrap_or_else(default_base_url)
            .trim_end_matches('/')
            .to_string();

        #[cfg(unix)]
        let socket_path = self
            .socket_path
            .or_else(|| std::env::var_os("NONODB_SOCK").map(PathBuf::from))
            .unwrap_or_else(|| PathBuf::from("/run/nonodb.sock"));

        let timeout = self.timeout.unwrap_or_else(|| {
            std::env::var("NONODB_TIMEOUT")
                .ok()
                .and_then(|value| value.parse::<f64>().ok())
                .filter(|seconds| *seconds > 0.0)
                .map(Duration::from_secs_f64)
                .unwrap_or(Duration::from_secs(10))
        });

        let verify = self.verify.unwrap_or_else(|| {
            !matches!(
                std::env::var("NONODB_TLS_VERIFY")
                    .unwrap_or_else(|_| "1".into())
                    .to_ascii_lowercase()
                    .as_str(),
                "0" | "false" | "no"
            )
        });

        let database = self
            .database
            .or_else(|| std::env::var("NONODB_DB").ok())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "default".to_string());

        let token = self
            .token
            .or_else(|| std::env::var("NONODB_TOKEN").ok())
            .filter(|value| !value.is_empty());

        let client_cert = self
            .client_cert
            .or_else(|| std::env::var_os("NONODB_TLS_CLIENT_CERT").map(PathBuf::from));
        let client_key = self
            .client_key
            .or_else(|| std::env::var_os("NONODB_TLS_CLIENT_KEY").map(PathBuf::from));
        let ca_cert = self
            .ca_cert
            .or_else(|| std::env::var_os("NONODB_TLS_CA").map(PathBuf::from));
        let write_config = WriteConfig {
            timeout,
            verify,
            client_cert: client_cert.clone(),
            client_key: client_key.clone(),
            ca_cert: ca_cert.clone(),
        };

        let mut builder = reqwest::blocking::Client::builder()
            .timeout(timeout)
            .danger_accept_invalid_certs(!verify);
        if let Some(path) = ca_cert {
            let pem = fs::read(&path)
                .map_err(|e| Error::Config(format!("cannot read {}: {e}", path.display())))?;
            let cert = reqwest::Certificate::from_pem(&pem)?;
            builder = builder.add_root_certificate(cert);
        }
        match (client_cert, client_key) {
            (Some(cert), Some(key)) => {
                let mut pem = fs::read(&cert)
                    .map_err(|e| Error::Config(format!("cannot read {}: {e}", cert.display())))?;
                pem.push(b'\n');
                pem.extend(
                    fs::read(&key).map_err(|e| {
                        Error::Config(format!("cannot read {}: {e}", key.display()))
                    })?,
                );
                builder = builder.identity(reqwest::Identity::from_pem(&pem)?);
            }
            (None, None) => {}
            _ => {
                return Err(Error::Config(
                    "client_cert and client_key must be provided together".into(),
                ))
            }
        }

        #[cfg(unix)]
        let builder = if !base_url_given && std::env::var_os("NONODB_URL").is_none() {
            builder.unix_socket(socket_path)
        } else {
            builder
        };

        let http = builder.build()?;
        let write_url = self
            .write_url
            .or_else(|| std::env::var("NONODB_WRITE_URL").ok())
            .map(|url| url.trim_end_matches('/').to_string())
            .filter(|url| !url.is_empty());
        let auto_primary = self.auto_primary.unwrap_or_else(|| {
            matches!(
                std::env::var("NONODB_AUTO_PRIMARY")
                    .unwrap_or_default()
                    .to_ascii_lowercase()
                    .as_str(),
                "1" | "true" | "yes" | "on"
            )
        });
        let write_http = match &write_url {
            Some(_) => Some(build_tcp_client(&write_config)?),
            None => None,
        };
        Ok(Client {
            http,
            base_url,
            database,
            token,
            vault: None,
            write: Arc::new(RwLock::new(WriteRoute {
                base_url: write_url.unwrap_or_default(),
                http: write_http,
            })),
            write_config,
            auto_primary,
        })
    }
}

#[derive(Clone, Default)]
struct WriteConfig {
    timeout: Duration,
    verify: bool,
    client_cert: Option<PathBuf>,
    client_key: Option<PathBuf>,
    ca_cert: Option<PathBuf>,
}

#[derive(Clone, Default)]
struct WriteRoute {
    base_url: String,
    http: Option<reqwest::blocking::Client>,
}

fn build_tcp_client(config: &WriteConfig) -> Result<reqwest::blocking::Client> {
    let mut builder = reqwest::blocking::Client::builder()
        .timeout(config.timeout)
        .danger_accept_invalid_certs(!config.verify);
    if let Some(path) = &config.ca_cert {
        let pem = fs::read(path)
            .map_err(|e| Error::Config(format!("cannot read {}: {e}", path.display())))?;
        let cert = reqwest::Certificate::from_pem(&pem)?;
        builder = builder.add_root_certificate(cert);
    }
    match (&config.client_cert, &config.client_key) {
        (Some(cert), Some(key)) => {
            let mut pem = fs::read(cert)
                .map_err(|e| Error::Config(format!("cannot read {}: {e}", cert.display())))?;
            pem.push(b'\n');
            pem.extend(
                fs::read(key)
                    .map_err(|e| Error::Config(format!("cannot read {}: {e}", key.display())))?,
            );
            builder = builder.identity(reqwest::Identity::from_pem(&pem)?);
        }
        (None, None) => {}
        _ => {
            return Err(Error::Config(
                "client_cert and client_key must be provided together".into(),
            ))
        }
    }
    Ok(builder.build()?)
}

#[derive(Clone)]
struct VaultHeaders {
    tenant: String,
    key_id: String,
    key: String,
}

/// A thin, synchronous nonodb client.
#[derive(Clone)]
pub struct Client {
    http: reqwest::blocking::Client,
    base_url: String,
    database: String,
    token: Option<String>,
    vault: Option<VaultHeaders>,
    write: Arc<RwLock<WriteRoute>>,
    write_config: WriteConfig,
    auto_primary: bool,
}

impl Client {
    /// Start configuring a client.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }

    /// Connect through a Unix socket (Unix only).
    pub fn unix(path: impl Into<PathBuf>) -> Result<Self> {
        Self::builder().socket_path(path).build()
    }

    /// Connect through HTTP over TCP/TLS.
    pub fn tcp(base_url: impl Into<String>) -> Result<Self> {
        Self::builder().base_url(base_url).build()
    }

    /// Read connection settings from `NONODB_SOCK`, `NONODB_URL`, and
    /// `NONODB_TOKEN`.
    pub fn from_env() -> Result<Self> {
        Self::builder().build()
    }

    /// Check `GET /healthz`.
    pub fn health(&self) -> bool {
        self.http
            .get(format!("{}/healthz", self.base_url))
            .send()
            .is_ok_and(|response| response.status().is_success())
    }

    /// Read the daemon's public versioned capability document.
    pub fn capabilities(&self) -> Result<Value> {
        let response = self
            .http
            .get(format!("{}/v1/capabilities", self.base_url))
            .send()?
            .error_for_status()?;
        Ok(response.json()?)
    }

    /// Execute an arbitrary `/v1/exec` payload and return its `result`.
    pub fn exec(&self, payload: Value) -> Result<Value> {
        let is_write = is_write_op(&payload);
        let attempts = if is_write { 1 } else { 3 };
        let mut redirected = false;
        let mut attempt = 0;
        let mut last_error = None;
        while attempt < attempts {
            let (base_url, http) = if is_write {
                self.write_target()?
            } else {
                (self.base_url.clone(), self.http.clone())
            };
            match self.exec_once(&payload, &base_url, &http) {
                Ok(result) => return Ok(result),
                Err(Error::Api {
                    code,
                    write_url,
                    message,
                }) if is_write
                    && code == "read_only"
                    && write_url.is_some()
                    && !redirected
                    && (self.auto_primary || self.has_write_route()) =>
                {
                    let url = write_url.unwrap_or_default();
                    let url = url.trim_end_matches('/').to_string();
                    if !url.is_empty() && url != base_url.trim_end_matches('/') {
                        self.set_write_url(&url)?;
                        redirected = true;
                        // This is a redirect, not one of the read retries.
                        continue;
                    }
                    return Err(Error::Api {
                        code,
                        message,
                        write_url: Some(url),
                    });
                }
                Err(Error::Http(err)) if !is_write && attempt + 1 < attempts => {
                    last_error = Some(Error::Http(err));
                    attempt += 1;
                    std::thread::sleep(Duration::from_millis(10 * (attempt as u64)));
                }
                Err(err) => return Err(err),
            }
            attempt += 1;
        }
        Err(last_error
            .unwrap_or_else(|| Error::InvalidResponse("request failed without an error".into())))
    }

    fn has_write_route(&self) -> bool {
        let route = self.write.read().unwrap_or_else(|err| err.into_inner());
        !route.base_url.is_empty()
    }

    fn discover_write_url(&self) -> Option<String> {
        let response = self
            .http
            .get(format!("{}/readyz", self.base_url))
            .send()
            .ok()?;
        if !response.status().is_success() {
            return None;
        }
        let body: Value = response.json().ok()?;
        let url = body
            .pointer("/replication/write_url")
            .or_else(|| body.get("write_url"))
            .and_then(Value::as_str)?;
        Some(url.trim_end_matches('/').to_string())
    }

    fn set_write_url(&self, url: &str) -> Result<()> {
        let http = build_tcp_client(&self.write_config)?;
        let mut route = self.write.write().unwrap_or_else(|err| err.into_inner());
        route.base_url = url.trim_end_matches('/').to_string();
        route.http = Some(http);
        Ok(())
    }

    fn write_target(&self) -> Result<(String, reqwest::blocking::Client)> {
        {
            let route = self.write.read().unwrap_or_else(|err| err.into_inner());
            if !route.base_url.is_empty() {
                if let Some(http) = &route.http {
                    return Ok((route.base_url.clone(), http.clone()));
                }
            }
        }
        if self.auto_primary {
            if let Some(url) = self.discover_write_url() {
                self.set_write_url(&url)?;
                let route = self.write.read().unwrap_or_else(|err| err.into_inner());
                if let Some(http) = &route.http {
                    return Ok((route.base_url.clone(), http.clone()));
                }
            }
        }
        Ok((self.base_url.clone(), self.http.clone()))
    }

    fn data_path(&self, path: &str) -> String {
        if self.database.is_empty() || self.database == "default" {
            path.to_string()
        } else {
            format!("/{}{}", self.database, path)
        }
    }

    fn exec_once(
        &self,
        payload: &Value,
        base_url: &str,
        http: &reqwest::blocking::Client,
    ) -> Result<Value> {
        let mut request = http
            .post(format!("{}{}", base_url, self.data_path("/v1/exec")))
            .json(payload);
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        if let Some(vault) = &self.vault {
            request = request
                .header("x-nonodb-tenant", &vault.tenant)
                .header("x-nonodb-key-id", &vault.key_id)
                .header("x-nonodb-key", &vault.key);
        }
        let response = request.send()?;
        let status = response.status();
        let location = response
            .headers()
            .get("location")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let bytes = response.bytes()?;
        let body: Value = serde_json::from_slice(&bytes).map_err(|_| {
            Error::InvalidResponse(format!(
                "HTTP {status}: {}",
                String::from_utf8_lossy(&bytes[..bytes.len().min(200)])
            ))
        })?;
        if body.get("ok").and_then(Value::as_bool) != Some(true) {
            let error = body.get("error").cloned().unwrap_or(Value::Null);
            let write_url = error
                .get("write_url")
                .and_then(Value::as_str)
                .map(str::to_string)
                .or(location);
            return Err(Error::Api {
                code: error
                    .get("code")
                    .and_then(Value::as_str)
                    .unwrap_or("error")
                    .to_string(),
                message: error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                write_url,
            });
        }
        Ok(body.get("result").cloned().unwrap_or(Value::Null))
    }

    /// Returns a clone bound to vault encryption headers.
    ///
    /// The key is sent only in headers, never in JSON bodies. Use the returned
    /// client exactly like a normal `Client`.
    pub fn vault(
        &self,
        tenant: impl Into<String>,
        key_id: impl Into<String>,
        key: impl Into<String>,
    ) -> Self {
        let mut client = self.clone();
        client.vault = Some(VaultHeaders {
            tenant: tenant.into(),
            key_id: key_id.into(),
            key: key.into(),
        });
        client
    }

    /// Create a collection explicitly.
    ///
    /// New collections are columnar: `profile` exists only for the `vault` and
    /// `timeseries` features. The legacy `"standard"`/`"columnar"` values are
    /// accepted but send no storage profile, because the daemon defaults to
    /// columnar and the storage type is not a caller choice.
    pub fn create_collection(&self, name: impl Into<String>, profile: &str) -> Result<Value> {
        self.create_collection_with_ttl(name, profile, None)
    }

    /// Create a collection with an optional default document TTL in seconds.
    pub fn create_collection_with_ttl(
        &self,
        name: impl Into<String>,
        profile: &str,
        ttl_seconds: Option<u64>,
    ) -> Result<Value> {
        self.create_collection_with_ttl_and_purge(name, profile, ttl_seconds, None)
    }

    /// Create a collection with TTL and optional history purging on expiry.
    pub fn create_collection_with_ttl_and_purge(
        &self,
        name: impl Into<String>,
        profile: &str,
        ttl_seconds: Option<u64>,
        purge_history: Option<bool>,
    ) -> Result<Value> {
        let mut payload = json!({
            "op": "create_collection",
            "coll": name.into(),
            "ttl_seconds": ttl_seconds,
            "ttl_purge_history": purge_history,
        });
        if let Some(profile) = feature_profile(profile) {
            payload["profile"] = json!(profile);
        }
        self.exec(payload)
    }

    /// Create the default (columnar) collection with explicit bucket/compression
    /// settings. Settings never select a storage type.
    pub fn create_collection_with_columnar(
        &self,
        name: impl Into<String>,
        columnar: Value,
    ) -> Result<Value> {
        self.exec(json!({
            "op": "create_collection",
            "coll": name.into(),
            "columnar": columnar,
        }))
    }

    /// Read columnar settings and bucket statistics.
    pub fn get_collection_columnar(&self, name: impl Into<String>) -> Result<Value> {
        self.exec(json!({
            "op": "get_collection_columnar",
            "coll": name.into(),
        }))
    }

    /// Replace columnar bucket/compression settings.
    pub fn set_collection_columnar(
        &self,
        name: impl Into<String>,
        settings: Value,
    ) -> Result<Value> {
        self.exec(json!({
            "op": "set_collection_columnar",
            "coll": name.into(),
            "settings": settings,
        }))
    }

    /// Set or clear a collection's default document TTL.
    pub fn set_collection_ttl(
        &self,
        name: impl Into<String>,
        ttl_seconds: Option<u64>,
    ) -> Result<Value> {
        self.set_collection_ttl_with_purge(name, ttl_seconds, None)
    }

    /// Set or clear a collection TTL and optionally change history purging.
    pub fn set_collection_ttl_with_purge(
        &self,
        name: impl Into<String>,
        ttl_seconds: Option<u64>,
        purge_history: Option<bool>,
    ) -> Result<Value> {
        self.exec(json!({
            "op": "set_collection_ttl",
            "coll": name.into(),
            "ttl_seconds": ttl_seconds,
            "purge_history": purge_history,
        }))
    }

    /// Read a collection's default document TTL.
    pub fn collection_ttl(&self, name: impl Into<String>) -> Result<Option<u64>> {
        let result = self.exec(json!({
            "op": "get_collection_ttl",
            "coll": name.into(),
        }))?;
        Ok(result.get("ttl_seconds").and_then(Value::as_u64))
    }

    /// Set per-collection revision history retention. `0` disables it.
    pub fn set_collection_history(
        &self,
        name: impl Into<String>,
        max_versions: usize,
    ) -> Result<Value> {
        self.exec(json!({
            "op": "set_collection_history",
            "coll": name.into(),
            "max_versions": max_versions,
        }))
    }

    /// Read per-collection revision history retention. `0` means disabled.
    pub fn collection_history(&self, name: impl Into<String>) -> Result<usize> {
        let result = self.exec(json!({
            "op": "get_collection_history",
            "coll": name.into(),
        }))?;
        Ok(result
            .get("max_versions")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize)
    }

    /// Enables automatic change events for a collection.
    ///
    /// When `fields` is non-empty, updates emit only when at least one listed
    /// field changed. Empty `fields` means any field change.
    pub fn set_collection_events(
        &self,
        name: impl Into<String>,
        enabled: bool,
        fields: &[&str],
    ) -> Result<Value> {
        self.exec(json!({
            "op": "set_collection_events",
            "coll": name.into(),
            "enabled": enabled,
            "fields": fields,
        }))
    }

    /// Reads automatic change-event settings for a collection.
    pub fn collection_events(&self, name: impl Into<String>) -> Result<Value> {
        self.exec(json!({
            "op": "get_collection_events",
            "coll": name.into(),
        }))
    }

    /// Creates or replaces a conditional subscription on a collection.
    pub fn create_subscription(
        &self,
        coll: impl Into<String>,
        subscription: Value,
    ) -> Result<Value> {
        let mut payload = subscription;
        let object = payload
            .as_object_mut()
            .ok_or_else(|| Error::Config("subscription must be an object".into()))?;
        object.insert("op".into(), json!("create_subscription"));
        object.insert("coll".into(), json!(coll.into()));
        self.exec(payload)
    }

    /// Deletes a conditional subscription. Returns whether it existed.
    pub fn delete_subscription(
        &self,
        coll: impl Into<String>,
        name: impl Into<String>,
    ) -> Result<bool> {
        let result = self.exec(json!({
            "op": "delete_subscription",
            "coll": coll.into(),
            "name": name.into(),
        }))?;
        Ok(result
            .get("deleted")
            .and_then(Value::as_bool)
            .unwrap_or(false))
    }

    /// Renews a persistent conditional subscription lease.
    pub fn renew_subscription(
        &self,
        coll: impl Into<String>,
        name: impl Into<String>,
        lease_seconds: Option<u64>,
    ) -> Result<Option<Value>> {
        let mut payload = json!({
            "op": "renew_subscription",
            "coll": coll.into(),
            "name": name.into(),
        });
        if let Some(lease_seconds) = lease_seconds {
            payload["lease_seconds"] = json!(lease_seconds);
        }
        let result = self.exec(payload)?;
        Ok(result
            .get("subscription")
            .cloned()
            .filter(|value| !value.is_null()))
    }

    /// Lists conditional subscriptions on a collection.
    pub fn list_subscriptions(&self, coll: impl Into<String>) -> Result<Vec<Value>> {
        let result = self.exec(json!({
            "op": "list_subscriptions",
            "coll": coll.into(),
        }))?;
        Ok(result
            .get("subscriptions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    /// Current LMDB map size and high-water mark.
    pub fn map_info(&self) -> Result<Value> {
        self.exec(json!({"op": "map_info"}))
    }

    /// Grow the LMDB map online. `size` is in bytes and must be page-aligned.
    pub fn resize_map(&self, size: u64) -> Result<Value> {
        self.exec(json!({"op": "resize_map", "size": size}))
    }

    /// List collection names.
    pub fn collections(&self) -> Result<Vec<String>> {
        let result = self.exec(json!({"op": "list_collections"}))?;
        result
            .get("collections")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(Error::from)
            .map(|value| value.unwrap_or_default())
    }

    /// Full `list_collections` result: names plus one `collection_info` per
    /// collection. A sharded entry carries `sharded`, `shard_count`,
    /// `shard_key` and `catalog_version`.
    pub fn list_collections(&self) -> Result<Value> {
        self.exec(json!({"op": "list_collections"}))
    }

    /// Metadata for one collection, or `None` when it does not exist.
    pub fn collection_info(&self, name: &str) -> Result<Option<Value>> {
        let result = self.list_collections()?;
        Ok(result
            .get("collection_info")
            .and_then(Value::as_array)
            .and_then(|entries| {
                entries
                    .iter()
                    .find(|entry| entry.get("name").and_then(Value::as_str) == Some(name))
            })
            .cloned())
    }

    /// Sharding metadata only; `{"sharded": false}` for a single-store collection.
    pub fn sharded_info(&self, name: &str) -> Result<Value> {
        let info = self
            .collection_info(name)?
            .ok_or_else(|| Error::InvalidResponse(format!("collection `{name}` does not exist")))?;
        let mut out = serde_json::Map::new();
        for key in [
            "sharded",
            "shard_count",
            "shard_key",
            "catalog_version",
            "routing_epoch",
            "health",
        ] {
            if let Some(value) = info.get(key) {
                out.insert(key.to_string(), value.clone());
            }
        }
        Ok(Value::Object(out))
    }

    /// Ask whether one operation is supported on a sharded collection. An
    /// unsupported operation returns [`Error::Api`] with [`Error::is_unsupported`].
    pub fn sharding_capability(&self, coll: &str, operation: &str) -> Result<Value> {
        self.exec(json!({
            "op": "sharding_capability",
            "coll": coll,
            "operation": operation,
        }))
    }

    /// Create a logical sharded collection.
    ///
    /// The daemon routes each `_id` to one shard, so clients keep writing to
    /// the same single endpoint and need no per-shard primary map.
    pub fn create_sharded_collection(
        &self,
        name: impl Into<String>,
        options: ShardedCreate,
    ) -> Result<Value> {
        let profile = options
            .profile
            .as_deref()
            .and_then(feature_profile)
            .map(str::to_string);
        let profile = match profile {
            Some(profile) => Some(profile),
            None if options.timeseries.is_some() => Some("timeseries".to_string()),
            None => None,
        };
        let mut sharded = json!({
            "shards": options.shards.unwrap_or(10),
            "shard_key": options.shard_key.clone().unwrap_or_else(|| "hash".into()),
        });
        if let Some(map_size) = options.map_size {
            sharded["map_size"] = json!(map_size);
        }
        let mut payload = json!({
            "op": "create_collection",
            "coll": name.into(),
            "sharded": sharded,
        });
        let object = payload.as_object_mut().expect("object payload");
        if let Some(profile) = profile {
            object.insert("profile".into(), json!(profile));
        }
        if let Some(columnar) = options.columnar {
            object.insert("columnar".into(), columnar);
        }
        if let Some(timeseries) = options.timeseries {
            object.insert("timeseries".into(), timeseries);
        }
        if let Some(ttl_seconds) = options.ttl_seconds {
            object.insert("ttl_seconds".into(), json!(ttl_seconds));
        }
        self.exec(payload)
    }

    /// Run a read-only SQL SELECT and return its rows.
    ///
    /// Parameters are positional and may use `?` or `$1` placeholders.
    pub fn sql(&self, query: &str, params: &[Value]) -> Result<Vec<Value>> {
        let result = self.exec(json!({
            "op": "sql",
            "query": query,
            "params": params,
        }))?;
        result
            .get("results")
            .cloned()
            .map(value_array)
            .unwrap_or_else(|| Err(Error::InvalidResponse("missing SQL results".into())))
    }

    /// Explain a read-only SQL SELECT and return its selected plan.
    pub fn explain_sql(&self, query: &str, params: &[Value]) -> Result<Value> {
        self.exec(json!({
            "op": "explain_sql",
            "query": query,
            "params": params,
        }))
    }

    /// Execute read-only operations in one LMDB transaction.
    pub fn batch(&self, ops: &[Value]) -> Result<Vec<Value>> {
        let result = self.exec(json!({"op": "batch", "ops": ops}))?;
        value_array(result.get("results").cloned().unwrap_or(Value::Null))
    }

    /// Execute writes atomically: all operations commit or none do.
    pub fn write_batch(&self, ops: &[Value]) -> Result<Vec<Value>> {
        let result = self.exec(json!({"op": "write_batch", "ops": ops}))?;
        value_array(result.get("results").cloned().unwrap_or(Value::Null))
    }

    /// Return a handle for one collection.
    pub fn collection(&self, name: impl Into<String>) -> Collection<'_> {
        Collection {
            client: self,
            name: name.into(),
        }
    }
}

fn default_base_url() -> String {
    #[cfg(unix)]
    {
        "http://localhost".into()
    }
    #[cfg(not(unix))]
    {
        "http://127.0.0.1:7878".into()
    }
}

fn value_array(value: Value) -> Result<Vec<Value>> {
    match value {
        Value::Array(values) => Ok(values),
        Value::Null => Ok(Vec::new()),
        other => Err(Error::InvalidResponse(format!(
            "expected an array, got {other}"
        ))),
    }
}

fn sql_is_read(query: Option<&str>) -> bool {
    let Some(mut text) = query else {
        return false;
    };
    loop {
        text = text.trim_start();
        if let Some(rest) = text.strip_prefix("--") {
            text = rest.split_once('\n').map_or("", |(_, tail)| tail);
        } else if let Some(rest) = text.strip_prefix("/*") {
            text = rest.split_once("*/").map_or("", |(_, tail)| tail);
        } else {
            break;
        }
    }
    text.split_whitespace().next().is_some_and(|keyword| {
        matches!(
            keyword.to_ascii_lowercase().as_str(),
            "select" | "explain" | "show" | "values"
        )
    })
}

fn is_write_op(payload: &Value) -> bool {
    if payload.get("op").and_then(Value::as_str) == Some("sql") {
        return !sql_is_read(payload.get("query").and_then(Value::as_str));
    }
    if payload.get("op").and_then(Value::as_str) == Some("batch") {
        return payload
            .get("ops")
            .and_then(Value::as_array)
            .is_some_and(|ops| ops.iter().any(is_write_op));
    }
    if payload.get("op").and_then(Value::as_str) == Some("aggregate") {
        return payload
            .get("pipeline")
            .and_then(Value::as_array)
            .is_some_and(|stages| {
                stages
                    .iter()
                    .any(|stage| stage.get("$out").is_some() || stage.get("$merge").is_some())
            });
    }
    !is_read_op(payload)
}

fn is_read_op(payload: &Value) -> bool {
    matches!(
        payload.get("op").and_then(Value::as_str),
        Some(
            "find"
                | "find_one"
                | "lookup"
                | "watch"
                | "count"
                | "aggregate"
                | "cursor_aggregate"
                | "cursor_find"
                | "get_more"
                | "close_cursor"
                | "explain"
                | "list_indexes"
                | "list_collections"
                | "list_text_indexes"
                | "list_fuzzy_indexes"
                | "list_vector_indexes"
                | "search"
                | "search_all"
                | "fuzzy"
                | "vector_search"
                | "history"
                | "get_version"
                | "get_collection_ttl"
                | "get_collection_history"
                | "get_collection_events"
                | "list_subscriptions"
                | "sql"
                | "explain_sql"
                | "batch"
                | "map_info"
        )
    )
}

/// One long-poll batch from an append-only event collection.
#[derive(Debug, Clone, Deserialize)]
pub struct WatchBatch {
    pub events: Vec<Value>,
    pub next: String,
    pub timed_out: bool,
    pub has_more: bool,
    /// True when `after` is no longer retained and earlier events may be lost.
    #[serde(default)]
    pub truncated: bool,
    /// Oldest retained event id when `truncated` is true.
    #[serde(default)]
    pub oldest: Option<String>,
}

/// A handle for one collection.
/// Options for [`Collection::lookup_join`].
#[derive(Debug, Clone)]
pub struct LookupJoinOptions<'a> {
    /// Foreign field or unique-index field list passed to `lookup`.
    pub foreign_by: &'a str,
    /// Field added to each returned local document.
    pub as_field: &'a str,
    /// Inclusive projection for the foreign documents.
    pub fields: Option<&'a [String]>,
    /// Flat projection for the foreign documents. Mutually exclusive with
    /// `fields`.
    pub projection: Option<&'a Value>,
    /// Maximum keys per lookup request; 1 to 10,000.
    pub chunk_size: usize,
}

impl<'a> Default for LookupJoinOptions<'a> {
    fn default() -> Self {
        Self {
            foreign_by: "_id",
            as_field: "joined",
            fields: None,
            projection: None,
            chunk_size: 1000,
        }
    }
}

pub struct Collection<'a> {
    client: &'a Client,
    name: String,
}

impl Collection<'_> {
    /// Collection name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Insert a document and return its `_id`.
    ///
    /// The id is returned as a JSON value: a string for string ids and the
    /// canonical Extended JSON `{"$oid": "..."}` object for ObjectId ids.
    pub fn insert<T: Serialize>(&self, doc: &T) -> Result<Value> {
        let result = self.client.exec(json!({
            "op": "insert",
            "coll": self.name,
            "doc": doc,
        }))?;
        result
            .get("inserted_id")
            .cloned()
            .ok_or_else(|| Error::InvalidResponse("missing inserted_id".into()))
    }

    /// Insert many documents and return their `_id` values.
    ///
    /// Each id is a string or an Extended JSON `{"$oid": "..."}` object,
    /// matching [`Self::insert`].
    pub fn insert_many<I, T>(&self, docs: I) -> Result<Vec<Value>>
    where
        I: IntoIterator<Item = T>,
        T: Serialize,
    {
        let docs = docs
            .into_iter()
            .map(|doc| serde_json::to_value(doc))
            .collect::<serde_json::Result<Vec<_>>>()?;
        let result = self.client.exec(json!({
            "op": "insert_many",
            "coll": self.name,
            "docs": docs,
        }))?;
        match result.get("inserted_ids").cloned() {
            Some(Value::Array(items)) => Ok(items),
            Some(Value::Null) | None => Ok(Vec::new()),
            Some(_) => Err(Error::InvalidResponse(
                "inserted_ids is not an array".into(),
            )),
        }
    }

    /// Update matching documents and return the number of modified documents.
    pub fn update(&self, filter: &Value, update: &Value, multi: bool, upsert: bool) -> Result<u64> {
        Ok(self.update_result(filter, update, multi, upsert)?.modified)
    }

    /// Update matching documents and return counts plus an optional upsert id.
    pub fn update_result(
        &self,
        filter: &Value,
        update: &Value,
        multi: bool,
        upsert: bool,
    ) -> Result<UpdateResult> {
        self.update_result_with_array_filters(filter, update, multi, upsert, &[])
    }

    /// Like [`Self::update_result`], with MongoDB-style `arrayFilters`.
    pub fn update_result_with_array_filters(
        &self,
        filter: &Value,
        update: &Value,
        multi: bool,
        upsert: bool,
        array_filters: &[Value],
    ) -> Result<UpdateResult> {
        let result = self.client.exec(json!({
            "op": "update",
            "coll": self.name,
            "filter": filter,
            "update": update,
            "multi": multi,
            "upsert": upsert,
            "array_filters": array_filters,
        }))?;
        serde_json::from_value(result).map_err(Error::from)
    }

    /// Atomically update or remove one document, returning its pre-/post-image.
    #[allow(clippy::too_many_arguments)]
    pub fn find_and_modify(
        &self,
        filter: &Value,
        update: Option<&Value>,
        sort: &[(String, i32)],
        new: bool,
        upsert: bool,
        remove: bool,
        array_filters: &[Value],
        projection: Option<&Value>,
    ) -> Result<FindAndModifyResult> {
        let mut payload = json!({
            "op": "find_and_modify",
            "coll": self.name,
            "filter": filter,
            "sort": sort,
            "new": new,
            "upsert": upsert,
            "remove": remove,
            "array_filters": array_filters,
        });
        if let Some(update) = update {
            payload["update"] = update.clone();
        }
        if let Some(projection) = projection {
            payload["projection"] = projection.clone();
        }
        let result = self.client.exec(payload)?;
        serde_json::from_value(result).map_err(Error::from)
    }

    /// Delete matching documents and return the number deleted.
    pub fn delete(&self, filter: &Value, multi: bool) -> Result<u64> {
        let result = self.client.exec(json!({
            "op": "delete",
            "coll": self.name,
            "filter": filter,
            "multi": multi,
        }))?;
        result
            .get("deleted")
            .and_then(Value::as_u64)
            .ok_or_else(|| Error::InvalidResponse("missing deleted".into()))
    }

    /// Atomically write several operations in this collection.
    ///
    /// Each operation may contain its own `coll`; otherwise this collection's
    /// name is added.
    pub fn write_batch(&self, ops: &[Value]) -> Result<Vec<Value>> {
        let ops = ops
            .iter()
            .map(|op| {
                let mut op = op.clone();
                if let Some(object) = op.as_object_mut() {
                    object
                        .entry("coll")
                        .or_insert_with(|| Value::String(self.name.clone()));
                }
                op
            })
            .collect::<Vec<_>>();
        self.client.write_batch(&ops)
    }

    /// Create a single-field or compound index.
    pub fn create_index(&self, fields: &[&str], unique: bool, include: &[&str]) -> Result<bool> {
        self.client.exec(json!({
            "op": "create_index",
            "coll": self.name,
            "fields": fields,
            "unique": unique,
            "include": include,
        }))?;
        Ok(true)
    }

    /// Convenience wrapper for a single-field index.
    pub fn create_field_index(&self, field: &str, unique: bool) -> Result<bool> {
        self.create_index(&[field], unique, &[])
    }

    /// Create a single-field GeoJSON point index.
    pub fn create_geo_index(&self, field: &str) -> Result<bool> {
        self.client.exec(json!({
            "op": "create_index",
            "coll": self.name,
            "fields": [field],
            "unique": false,
            "include": [],
            "geo": true,
        }))?;
        Ok(true)
    }

    /// Drop an index by field name.
    pub fn drop_index(&self, field: &str) -> Result<bool> {
        let result = self.client.exec(json!({
            "op": "drop_index",
            "coll": self.name,
            "field": field,
        }))?;
        result
            .get("dropped")
            .and_then(Value::as_bool)
            .ok_or_else(|| Error::InvalidResponse("missing dropped".into()))
    }

    /// List secondary index definitions.
    pub fn list_indexes(&self) -> Result<Vec<Value>> {
        let result = self
            .client
            .exec(json!({"op": "list_indexes", "coll": self.name}))?;
        value_array(result.get("indexes").cloned().unwrap_or(Value::Null))
    }

    /// Ordered point lookups by `_id` or a unique single-field index.
    ///
    /// Missing values produce `Value::Null`. Non-`_id` lookups require a unique
    /// single-field index. `fields` uses an inclusive projection and can be
    /// served from a covering index without reading the document.
    pub fn lookup<V: Serialize>(
        &self,
        by: &str,
        values: &[V],
        fields: Option<&[String]>,
    ) -> Result<Vec<Value>> {
        self.lookup_with(&[by], values, fields, None)
    }

    /// General ordered lookup by one or more fields.
    ///
    /// For a compound unique index pass all fields in index order. Each value
    /// must then be an array with the same number of elements as `by`. Missing
    /// or malformed values produce `Value::Null`. `fields` and `projection`
    /// are mutually exclusive; `projection` accepts a normal flat projection
    /// including `_id: 0`.
    pub fn lookup_with<V: Serialize>(
        &self,
        by: &[&str],
        values: &[V],
        fields: Option<&[String]>,
        projection: Option<&Value>,
    ) -> Result<Vec<Value>> {
        if fields.is_some() && projection.is_some() {
            return Err(Error::Config(
                "lookup accepts either fields or projection, not both".to_string(),
            ));
        }
        let by = if by.len() == 1 {
            json!(by[0])
        } else {
            json!(by)
        };
        let result = self.client.exec(json!({
            "op": "lookup",
            "coll": self.name,
            "by": by,
            "values": values,
            "fields": fields,
            "projection": projection,
        }))?;
        value_array(result.get("results").cloned().unwrap_or(Value::Null))
    }

    /// Ordered lookups split into bounded requests.
    ///
    /// The concatenated result has the same length and order as `values`, with
    /// `Value::Null` for missing keys. `chunk_size` must be between 1 and
    /// 10,000.
    pub fn lookup_chunked<V: Serialize>(
        &self,
        by: &str,
        values: &[V],
        fields: Option<&[String]>,
        chunk_size: usize,
    ) -> Result<Vec<Value>> {
        self.lookup_with_chunked(&[by], values, fields, None, chunk_size)
    }

    /// General ordered lookup split into bounded requests.
    pub fn lookup_with_chunked<V: Serialize>(
        &self,
        by: &[&str],
        values: &[V],
        fields: Option<&[String]>,
        projection: Option<&Value>,
        chunk_size: usize,
    ) -> Result<Vec<Value>> {
        if !(1..=10_000).contains(&chunk_size) {
            return Err(Error::Config(
                "lookup chunk_size must be between 1 and 10000".to_string(),
            ));
        }
        let mut out = Vec::with_capacity(values.len());
        for chunk in values.chunks(chunk_size) {
            out.extend(self.lookup_with(by, chunk, fields, projection)?);
        }
        Ok(out)
    }

    /// Attach matching foreign documents to local documents.
    ///
    /// Keys are read from `local_field` in each input object and looked up in
    /// `foreign` with [`lookup_with_chunked`](Self::lookup_with_chunked). The
    /// result preserves input order and length. Missing keys, or keys without a
    /// foreign match, receive `Value::Null` in `options.as_field`. Input
    /// documents are copied, not modified.
    pub fn lookup_join(
        &self,
        foreign: &Collection<'_>,
        docs: &[Value],
        local_field: &str,
        options: LookupJoinOptions<'_>,
    ) -> Result<Vec<Value>> {
        if local_field.is_empty() {
            return Err(Error::Config(
                "lookup_join local_field must not be empty".to_string(),
            ));
        }
        if options.as_field.is_empty() {
            return Err(Error::Config(
                "lookup_join as_field must not be empty".to_string(),
            ));
        }
        let mut keys = Vec::with_capacity(docs.len());
        for doc in docs {
            let object = doc.as_object().ok_or_else(|| {
                Error::Config("lookup_join documents must be objects".to_string())
            })?;
            keys.push(object.get(local_field).cloned().unwrap_or(Value::Null));
        }
        let matches = foreign.lookup_with_chunked(
            &[options.foreign_by],
            &keys,
            options.fields,
            options.projection,
            options.chunk_size,
        )?;
        let mut out = Vec::with_capacity(docs.len());
        for (doc, matched) in docs.iter().zip(matches) {
            let mut object = doc.as_object().cloned().ok_or_else(|| {
                Error::Config("lookup_join documents must be objects".to_string())
            })?;
            object.insert(options.as_field.to_string(), matched);
            out.push(Value::Object(object));
        }
        Ok(out)
    }

    /// Returns one document by `_id` or a unique index.
    pub fn lookup_one<V: Serialize>(
        &self,
        by: &str,
        value: &V,
        fields: Option<&[String]>,
    ) -> Result<Option<Value>> {
        self.lookup_one_with(&[by], value, fields, None)
    }

    /// Returns one document by one or more unique-index fields.
    pub fn lookup_one_with<V: Serialize>(
        &self,
        by: &[&str],
        value: &V,
        fields: Option<&[String]>,
        projection: Option<&Value>,
    ) -> Result<Option<Value>> {
        Ok(self
            .lookup_with(by, std::slice::from_ref(value), fields, projection)?
            .into_iter()
            .next()
            .filter(|value| !value.is_null()))
    }

    pub fn get_many<I, S>(&self, ids: I) -> Result<Vec<Value>>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let ids = ids.into_iter().map(Into::into).collect::<Vec<String>>();
        Ok(self
            .lookup("_id", &ids, None)?
            .into_iter()
            .filter(|value| !value.is_null())
            .collect())
    }

    /// List document revisions, newest first.
    ///
    /// History is enabled per collection with `set_collection_history`. Revisions use
    /// global monotonic `rev` values.
    pub fn history(
        &self,
        id: &impl Serialize,
        limit: Option<u64>,
        include_docs: bool,
    ) -> Result<Vec<Value>> {
        let result = self.client.exec(json!({
            "op": "history",
            "coll": self.name,
            "id": id,
            "limit": limit,
            "include_docs": include_docs,
        }))?;
        value_array(result.get("revisions").cloned().unwrap_or(Value::Null))
    }

    /// Read one exact document revision.
    pub fn get_version(&self, id: &impl Serialize, version: u64) -> Result<Option<Value>> {
        let result = self.client.exec(json!({
            "op": "get_version",
            "coll": self.name,
            "id": id,
            "version": version,
        }))?;
        Ok((!result.is_null()).then_some(result))
    }

    /// Create a full-text index.
    pub fn create_text_index(&self, field: &str) -> Result<bool> {
        self.client.exec(json!({
            "op": "create_text_index",
            "coll": self.name,
            "field": field,
        }))?;
        Ok(true)
    }

    /// Drop a full-text index.
    pub fn drop_text_index(&self, field: &str) -> Result<bool> {
        let result = self.client.exec(json!({
            "op": "drop_text_index",
            "coll": self.name,
            "field": field,
        }))?;
        result
            .get("dropped")
            .and_then(Value::as_bool)
            .ok_or_else(|| Error::InvalidResponse("missing dropped".into()))
    }

    /// List full-text index fields.
    pub fn list_text_indexes(&self) -> Result<Vec<String>> {
        let result = self.client.exec(json!({
            "op": "list_text_indexes",
            "coll": self.name,
        }))?;
        result
            .get("text_indexes")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(Error::from)
            .map(|value| value.unwrap_or_default())
    }

    /// Create a fuzzy index.
    pub fn create_fuzzy_index(&self, field: &str) -> Result<bool> {
        self.client.exec(json!({
            "op": "create_fuzzy_index",
            "coll": self.name,
            "field": field,
        }))?;
        Ok(true)
    }

    /// Drop a fuzzy index.
    pub fn drop_fuzzy_index(&self, field: &str) -> Result<bool> {
        let result = self.client.exec(json!({
            "op": "drop_fuzzy_index",
            "coll": self.name,
            "field": field,
        }))?;
        result
            .get("dropped")
            .and_then(Value::as_bool)
            .ok_or_else(|| Error::InvalidResponse("missing dropped".into()))
    }

    /// List fuzzy index fields.
    pub fn list_fuzzy_indexes(&self) -> Result<Vec<String>> {
        let result = self.client.exec(json!({
            "op": "list_fuzzy_indexes",
            "coll": self.name,
        }))?;
        result
            .get("fuzzy_indexes")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(Error::from)
            .map(|value| value.unwrap_or_default())
    }

    /// BM25 full-text search. Results contain `_score`, highest first.
    pub fn search(
        &self,
        field: &str,
        query: &str,
        filter: Option<&Value>,
        skip: u64,
        limit: u64,
    ) -> Result<Vec<Value>> {
        let result = self.client.exec(json!({
            "op": "search",
            "coll": self.name,
            "field": field,
            "query": query,
            "filter": filter.cloned().unwrap_or_else(|| json!({})),
            "skip": skip,
            "limit": limit,
        }))?;
        value_array(result.get("results").cloned().unwrap_or(Value::Null))
    }

    /// Unified lexical/fuzzy/vector/hybrid search.
    ///
    /// The request object uses the daemon's `search_all` fields (`mode`,
    /// `query`, `fields`, `vector`, `vector_field`, `filter`, `skip`, `limit`,
    /// `max_distance`, `rrf_k`). The collection name and op are filled in.
    pub fn search_all(&self, request: Value) -> Result<Vec<Value>> {
        let response = self.search_all_with_meta(request)?;
        value_array(response.get("results").cloned().unwrap_or(Value::Null))
    }

    /// Unified search returning the full `{results, meta}` response.
    pub fn search_all_with_meta(&self, request: Value) -> Result<Value> {
        let Value::Object(mut payload) = request else {
            return Err(Error::Config(
                "search_all request must be a JSON object".into(),
            ));
        };
        payload.insert("op".into(), Value::String("search_all".into()));
        payload.insert("coll".into(), Value::String(self.name.to_string()));
        self.client.exec(Value::Object(payload))
    }

    /// Fuzzy search. Results contain `_distance`, lowest first.
    pub fn fuzzy(
        &self,
        field: &str,
        query: &str,
        max_distance: u32,
        filter: Option<&Value>,
        limit: u64,
    ) -> Result<Vec<Value>> {
        let result = self.client.exec(json!({
            "op": "fuzzy",
            "coll": self.name,
            "field": field,
            "query": query,
            "max_distance": max_distance,
            "filter": filter.cloned().unwrap_or_else(|| json!({})),
            "limit": limit,
        }))?;
        value_array(result.get("results").cloned().unwrap_or(Value::Null))
    }

    /// Create an exact vector index.
    pub fn create_vector_index(&self, field: &str, dims: usize, metric: &str) -> Result<bool> {
        self.client.exec(json!({
            "op": "create_vector_index",
            "coll": self.name,
            "field": field,
            "dims": dims,
            "metric": metric,
        }))?;
        Ok(true)
    }

    /// Drop a vector index.
    pub fn drop_vector_index(&self, field: &str) -> Result<bool> {
        let result = self.client.exec(json!({
            "op": "drop_vector_index",
            "coll": self.name,
            "field": field,
        }))?;
        result
            .get("dropped")
            .and_then(Value::as_bool)
            .ok_or_else(|| Error::InvalidResponse("missing dropped".into()))
    }

    /// List vector index definitions.
    pub fn list_vector_indexes(&self) -> Result<Vec<Value>> {
        let result = self.client.exec(json!({
            "op": "list_vector_indexes",
            "coll": self.name,
        }))?;
        value_array(result.get("vector_indexes").cloned().unwrap_or(Value::Null))
    }

    /// Exact vector search. Results contain `_distance`, lowest first.
    pub fn vector_search(
        &self,
        field: &str,
        vector: &[f32],
        filter: Option<&Value>,
        skip: u64,
        limit: u64,
    ) -> Result<Vec<Value>> {
        let result = self.client.exec(json!({
            "op": "vector_search",
            "coll": self.name,
            "field": field,
            "vector": vector,
            "filter": filter.cloned().unwrap_or_else(|| json!({})),
            "skip": skip,
            "limit": limit,
        }))?;
        value_array(result.get("results").cloned().unwrap_or(Value::Null))
    }

    /// Fetches one long-poll batch from an append-only event collection.
    pub fn watch(
        &self,
        after: Option<&str>,
        limit: usize,
        timeout_ms: u64,
        types: &[&str],
    ) -> Result<WatchBatch> {
        self.watch_with(after, limit, timeout_ms, types, None, None)
    }

    /// Fetches one long-poll batch with an additional filter and projection.
    ///
    /// `_id` is always retained by the daemon so `next` remains a valid resume
    /// token. Check [`WatchBatch::truncated`] to detect an expired cursor.
    pub fn watch_with(
        &self,
        after: Option<&str>,
        limit: usize,
        timeout_ms: u64,
        types: &[&str],
        filter: Option<&Value>,
        projection: Option<&Value>,
    ) -> Result<WatchBatch> {
        let mut payload = json!({
            "op": "watch",
            "coll": self.name,
            "limit": limit,
            "timeout_ms": timeout_ms,
        });
        if let Some(after) = after {
            payload
                .as_object_mut()
                .expect("object payload")
                .insert("after".into(), json!(after));
        }
        if !types.is_empty() {
            payload
                .as_object_mut()
                .expect("object payload")
                .insert("types".into(), json!(types));
        }
        if let Some(filter) = filter {
            payload
                .as_object_mut()
                .expect("object payload")
                .insert("filter".into(), filter.clone());
        }
        if let Some(projection) = projection {
            payload
                .as_object_mut()
                .expect("object payload")
                .insert("projection".into(), projection.clone());
        }
        let result = self.client.exec(payload)?;
        serde_json::from_value(result).map_err(Error::Json)
    }

    /// Find documents using a [`FindQuery`].
    pub fn find(&self, query: &FindQuery) -> Result<Vec<Value>> {
        let mut payload = json!({
            "op": "find",
            "coll": self.name,
            "filter": query.filter,
            "skip": query.skip,
        });
        let object = payload
            .as_object_mut()
            .ok_or_else(|| Error::InvalidResponse("payload is not an object".into()))?;
        if let Some(projection) = &query.projection {
            object.insert("projection".into(), projection.clone());
        }
        if let Some(sort) = &query.sort {
            object.insert("sort".into(), json!(sort));
        }
        if let Some(limit) = query.limit {
            object.insert("limit".into(), json!(limit));
        }
        value_array(self.client.exec(payload)?)
    }

    /// Explain the selected access path and actual counts for a query.
    pub fn explain(&self, query: &FindQuery) -> Result<Value> {
        let mut payload = json!({
            "op": "explain",
            "coll": self.name,
            "filter": query.filter,
            "skip": query.skip,
        });
        let object = payload
            .as_object_mut()
            .ok_or_else(|| Error::InvalidResponse("payload is not an object".into()))?;
        if let Some(sort) = &query.sort {
            object.insert("sort".into(), json!(sort));
        }
        if let Some(limit) = query.limit {
            object.insert("limit".into(), json!(limit));
        }
        self.client.exec(payload)
    }

    /// Find one document, or `None`.
    pub fn find_one(&self, filter: &Value, projection: Option<&Value>) -> Result<Option<Value>> {
        let mut payload = json!({
            "op": "find_one",
            "coll": self.name,
            "filter": filter,
        });
        if let Some(projection) = projection {
            payload
                .as_object_mut()
                .expect("object payload")
                .insert("projection".into(), projection.clone());
        }
        let result = self.client.exec(payload)?;
        Ok((!result.is_null()).then_some(result))
    }

    /// Count documents matching a filter.
    pub fn count(&self, filter: Option<&Value>) -> Result<u64> {
        let result = self.client.exec(json!({
            "op": "count",
            "coll": self.name,
            "filter": filter.cloned().unwrap_or_else(|| json!({})),
        }))?;
        result
            .get("count")
            .and_then(Value::as_u64)
            .ok_or_else(|| Error::InvalidResponse("missing count".into()))
    }

    /// Run an aggregation pipeline. A terminal `$out`/`$merge` stage performs a
    /// write and returns an empty result vector.
    pub fn aggregate(&self, pipeline: &[Value]) -> Result<Vec<Value>> {
        let result = self.client.exec(json!({
            "op": "aggregate",
            "coll": self.name,
            "pipeline": pipeline,
        }))?;
        result
            .get("results")
            .cloned()
            .map(value_array)
            .unwrap_or_else(|| Err(Error::InvalidResponse("missing aggregate results".into())))
    }

    /// Open a keyset cursor. Sort must be empty or a single `_id` field.
    pub fn find_cursor(&self, query: &FindQuery, batch_size: Option<u64>) -> Result<Cursor> {
        let mut payload = json!({
            "op": "cursor_find",
            "coll": self.name,
            "filter": query.filter,
            "skip": query.skip,
        });
        let object = payload
            .as_object_mut()
            .ok_or_else(|| Error::InvalidResponse("payload is not an object".into()))?;
        if let Some(projection) = &query.projection {
            object.insert("projection".into(), projection.clone());
        }
        if let Some(sort) = &query.sort {
            object.insert("sort".into(), json!(sort));
        }
        if let Some(limit) = query.limit {
            object.insert("limit".into(), json!(limit));
        }
        if let Some(batch_size) = batch_size {
            object.insert("batch_size".into(), json!(batch_size));
        }
        let result = self.client.exec(payload)?;
        Cursor::from_page(self.client.clone(), result, batch_size)
    }

    /// Open a cursor over an optional leading `$match` and document-local stages.
    pub fn aggregate_cursor(
        &self,
        pipeline: &[Value],
        limit: Option<u64>,
        batch_size: Option<u64>,
    ) -> Result<Cursor> {
        let mut payload = json!({
            "op": "cursor_aggregate",
            "coll": self.name,
            "pipeline": pipeline,
        });
        let object = payload.as_object_mut().expect("object payload");
        if let Some(limit) = limit {
            object.insert("limit".into(), json!(limit));
        }
        if let Some(batch_size) = batch_size {
            object.insert("batch_size".into(), json!(batch_size));
        }
        let result = self.client.exec(payload)?;
        Cursor::from_page(self.client.clone(), result, batch_size)
    }
}

/// Options for [`Collection::find`].
#[derive(Debug, Clone)]
pub struct FindQuery {
    pub filter: Value,
    pub projection: Option<Value>,
    pub sort: Option<Vec<(String, i32)>>,
    pub skip: u64,
    pub limit: Option<u64>,
}

impl Default for FindQuery {
    fn default() -> Self {
        Self {
            filter: json!({}),
            projection: None,
            sort: None,
            skip: 0,
            limit: None,
        }
    }
}

impl FindQuery {
    /// Query with a filter.
    pub fn new(filter: Value) -> Self {
        Self {
            filter,
            ..Self::default()
        }
    }

    /// Match all documents.
    pub fn all() -> Self {
        Self::default()
    }

    /// Add a projection.
    pub fn projection(mut self, projection: Value) -> Self {
        self.projection = Some(projection);
        self
    }

    /// Add a sort field. Use `1` for ascending and `-1` for descending.
    pub fn sort(mut self, field: impl Into<String>, direction: i32) -> Self {
        self.sort
            .get_or_insert_with(Vec::new)
            .push((field.into(), direction));
        self
    }

    /// Skip documents.
    pub fn skip(mut self, skip: u64) -> Self {
        self.skip = skip;
        self
    }

    /// Limit the result size.
    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }
}

/// Result of an atomic find-and-modify operation.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct FindAndModifyResult {
    #[serde(default)]
    pub value: Option<Value>,
    pub matched: u64,
    pub modified: u64,
    /// Caller-visible `_id` of an upserted document: a string or an Extended
    /// JSON ObjectId (`{"$oid": "..."}`).
    #[serde(default)]
    pub upserted_id: Option<Value>,
}

/// Result of an update or upsert.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct UpdateResult {
    pub matched: u64,
    pub modified: u64,
    /// Caller-visible `_id` of an upserted document: a string or an Extended
    /// JSON ObjectId (`{"$oid": "..."}`).
    #[serde(default)]
    pub upserted_id: Option<Value>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    fn mock_exec_response(body: &'static str) -> (String, std::thread::JoinHandle<()>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 8192];
            let _ = stream.read(&mut request);
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(response.as_bytes()).unwrap();
        });
        (format!("http://{address}"), handle)
    }

    #[test]
    fn insert_accepts_object_id_inserted_id() {
        let oid = json!({"$oid": "000000000000000000000001"});
        let (url, handle) = mock_exec_response(
            r#"{"ok":true,"result":{"inserted_id":{"$oid":"000000000000000000000001"}}}"#,
        );
        let client = Client::tcp(url).unwrap();
        let inserted = client.collection("c").insert(&json!({"_id": oid})).unwrap();
        assert_eq!(inserted, oid);
        handle.join().unwrap();
    }

    #[test]
    fn insert_many_accepts_object_id_and_string_ids() {
        let (url, handle) = mock_exec_response(
            r#"{"ok":true,"result":{"inserted_ids":["doc-1",{"$oid":"000000000000000000000001"}]}}"#,
        );
        let client = Client::tcp(url).unwrap();
        let inserted = client
            .collection("c")
            .insert_many([
                json!({"_id": "doc-1"}),
                json!({"_id": {"$oid": "000000000000000000000001"}}),
            ])
            .unwrap();
        assert_eq!(
            inserted,
            vec![json!("doc-1"), json!({"$oid": "000000000000000000000001"})]
        );
        handle.join().unwrap();
    }

    #[test]
    fn create_profiles_hide_storage_type() {
        assert_eq!(feature_profile(""), None);
        assert_eq!(feature_profile("standard"), None);
        assert_eq!(feature_profile("Standard"), None);
        assert_eq!(feature_profile("columnar"), None);
        assert_eq!(feature_profile("vault"), Some("vault"));
        assert_eq!(feature_profile("timeseries"), Some("timeseries"));
        assert_eq!(feature_profile("time-series"), Some("timeseries"));
        assert_eq!(feature_profile("future"), Some("future"));
    }

    #[test]
    fn find_query_builds_sort_and_limit() {
        let query = FindQuery::new(json!({"age": {"$gte": 18}}))
            .sort("age", -1)
            .skip(10)
            .limit(5);
        assert_eq!(query.sort, Some(vec![("age".into(), -1)]));
        assert_eq!(query.skip, 10);
        assert_eq!(query.limit, Some(5));
    }

    #[test]
    fn database_prefixes_only_data_paths() {
        let client = Client {
            http: reqwest::blocking::Client::new(),
            base_url: "http://localhost".into(),
            database: "app1".into(),
            token: None,
            vault: None,
            write: Arc::new(RwLock::new(WriteRoute::default())),
            write_config: WriteConfig::default(),
            auto_primary: false,
        };
        assert_eq!(client.data_path("/v1/exec"), "/app1/v1/exec");
        assert_eq!(client.data_path("/healthz"), "/app1/healthz");
        let default = Client {
            database: "default".into(),
            ..client
        };
        assert_eq!(default.data_path("/v1/exec"), "/v1/exec");
    }

    #[test]
    fn read_ops_are_retried() {
        assert!(is_read_op(&json!({"op": "find"})));
        assert!(is_read_op(&json!({"op": "watch"})));
        assert!(is_read_op(&json!({"op": "batch"})));
        assert!(is_read_op(&json!({"op": "sql"})));
        assert!(is_read_op(&json!({"op": "explain_sql"})));
        assert!(!is_read_op(&json!({"op": "write_batch"})));
        assert!(!is_read_op(&json!({"op": "insert"})));
    }

    #[test]
    fn sql_writes_are_writes() {
        assert!(is_write_op(
            &json!({"op": "sql", "query": "INSERT INTO c (x) VALUES (1)"})
        ));
        assert!(is_write_op(&json!({
            "op": "sql",
            "query": "/* c */ WITH x AS (SELECT 1) INSERT INTO c SELECT * FROM x"
        })));
        assert!(!is_write_op(
            &json!({"op": "sql", "query": " -- c\n SELECT * FROM c"})
        ));
    }

    #[test]
    fn aggregate_write_stages_are_writes() {
        assert!(is_write_op(&json!({
            "op": "aggregate",
            "pipeline": [{"$out": "target"}]
        })));
        assert!(is_write_op(&json!({
            "op": "aggregate",
            "pipeline": [{"$merge": {"into": "target"}}]
        })));
        assert!(!is_write_op(&json!({
            "op": "aggregate",
            "pipeline": [{"$match": {"x": 1}}]
        })));
    }

    #[test]
    fn batch_with_write_is_write() {
        assert!(is_write_op(&json!({
            "op": "batch",
            "ops": [{"op": "find"}, {"op": "insert"}]
        })));
        assert!(!is_write_op(&json!({
            "op": "batch",
            "ops": [{"op": "find"}, {"op": "count"}]
        })));
    }

    #[test]
    fn cursor_operations_are_reads() {
        for op in [
            "get_more",
            "close_cursor",
            "cursor_find",
            "cursor_aggregate",
        ] {
            assert!(!is_write_op(&json!({"op": op})), "{op}");
        }
    }

    #[test]
    fn write_url_can_be_configured_without_connecting() {
        let client = Client::builder()
            .base_url("http://127.0.0.1:1")
            .write_url("http://127.0.0.1:2")
            .auto_primary(true)
            .build()
            .unwrap();
        assert!(client.has_write_route());
        assert!(client.auto_primary);
    }
}
