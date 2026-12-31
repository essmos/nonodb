//! Admin-only replication status and change-log inspection.

use std::path::{Component, Path as FsPath};

use axum::{
    body::Body,
    extract::{Path, Query},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Extension, Json,
};
use serde::Deserialize;
use serde_json::json;
use tokio_util::io::ReaderStream;

use crate::{
    audit_control,
    auth::{self},
    auth_api::{failure, ok, start_admin, AuthResponse},
    AppState,
};

#[derive(Debug, Deserialize)]
pub struct ChangesQuery {
    #[serde(default)]
    pub after: u64,
    #[serde(default = "default_limit")]
    pub limit: usize,
}

fn default_limit() -> usize {
    100
}

#[derive(Debug, Deserialize)]
pub struct SidecarQuery {
    pub path: String,
}

#[derive(Debug, Deserialize)]
pub struct PruneBody {
    pub through: u64,
    #[serde(default)]
    pub require_acks: bool,
}

#[derive(Debug, Deserialize)]
pub struct AckBody {
    pub node: String,
    pub origin: String,
    pub seq: u64,
    #[serde(default)]
    pub advertise_url: Option<String>,
    /// Optional shard relative path.  A shard ACK is recorded inside that
    /// shard's own environment so per-shard safe-pruning has a real cursor.
    #[serde(default)]
    pub shard: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct AcksQuery {
    #[serde(default)]
    pub origin: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct VoteBody {
    pub epoch: u64,
    pub candidate: String,
}

#[derive(Debug, Deserialize)]
pub struct LeaseBody {
    pub epoch: u64,
    pub candidate: String,
    #[serde(default = "default_lease_ttl")]
    pub ttl_seconds: u64,
}

fn default_lease_ttl() -> u64 {
    15
}

#[derive(Debug, Deserialize)]
pub struct RoleBody {
    pub expected_epoch: u64,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub successor: Option<String>,
    #[serde(default)]
    pub force: bool,
}

#[derive(Debug, Deserialize)]
pub struct SourceBody {
    pub source: String,
    #[serde(default)]
    pub databases: Option<Vec<String>>,
    #[serde(default)]
    pub interval_secs: Option<u64>,
    #[serde(default)]
    pub batch: Option<usize>,
    #[serde(default)]
    pub bootstrap: Option<String>,
}

pub async fn status(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
) -> AuthResponse {
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_status") {
            Ok(value) => value,
            Err(response) => return response,
        };
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let store = match state.databases.get(&database).await {
        Ok(runtime) => runtime.store.clone(),
        Err(error) => {
            return failure(
                axum::http::StatusCode::BAD_REQUEST,
                &error.code,
                error.message,
            )
        }
    };
    match (
        store.replication_head(),
        store.replication_applied_origins(),
    ) {
        (Ok(head), Ok(applied)) => {
            let origin = crate::writer::replication_origin();
            let ack_details = origin
                .as_deref()
                .and_then(|origin| store.replica_ack_details(origin).ok())
                .unwrap_or_default();
            let min_ack = ack_details
                .iter()
                .map(|(_, seq, _)| *seq)
                .min()
                .unwrap_or(0);
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_millis() as u64)
                .unwrap_or(0);
            let acks = ack_details
                .into_iter()
                .map(|(node, seq, at_ms)| {
                    let url = crate::replicator::replica_url(&node);
                    serde_json::json!({
                        "node": node,
                        "seq": seq,
                        "at_ms": at_ms,
                        "age_seconds": now_ms.saturating_sub(at_ms) as f64 / 1000.0,
                        "url": url,
                    })
                })
                .collect::<Vec<_>>();
            let applied = applied
                .into_iter()
                .map(|(origin, seq)| {
                    let source_head = store.replication_source_head(&origin).unwrap_or(0);
                    let epoch = store.replication_applied_epoch(&origin).unwrap_or(0);
                    serde_json::json!({
                        "origin": origin,
                        "applied": seq,
                        "source_head": source_head,
                        "lag": source_head.saturating_sub(seq),
                        "epoch": epoch,
                    })
                })
                .collect::<Vec<_>>();
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_status",
                true,
                None,
                started,
                None,
            );
            let root = state.databases.root().to_path_buf();
            let sharded_origin = origin.clone();
            let role_primary = crate::replicator::role_is_primary();
            let sharded = tokio::task::spawn_blocking(move || {
                nonodb_core::shard_replication::sharded_status(
                    &root,
                    role_primary,
                    sharded_origin.as_deref(),
                )
            })
            .await;
            let sharded = sharded.ok().and_then(Result::ok).unwrap_or_default();
            let shards = sharded
                .iter()
                .flat_map(|collection| collection.shards.clone())
                .collect::<Vec<_>>();
            let max_shard_lag = sharded
                .iter()
                .map(|collection| collection.max_lag)
                .max()
                .unwrap_or(0);
            let missing_shards: usize = sharded
                .iter()
                .map(|collection| collection.missing_shards)
                .sum();
            let catalog_version = sharded
                .iter()
                .map(|collection| collection.catalog_version)
                .max()
                .unwrap_or(0);
            let routing_epoch = sharded
                .iter()
                .map(|collection| collection.routing_epoch)
                .max()
                .unwrap_or(0);
            ok(serde_json::json!({
                "database": database,
                "enabled": origin.is_some(),
                "origin": origin,
                "role": crate::replicator::role(),
                "epoch": crate::replicator::epoch(),
                "read_only": !crate::replicator::writable(),
                "lease_valid": crate::replicator::lease_valid(),
                "successor": crate::replicator::successor(),
                "write_url": crate::replicator::write_url(state.databases.root()).unwrap_or(None),
                "head": head,
                "applied": applied,
                "acks": acks,
                "min_ack": min_ack,
                "catalog_version": catalog_version,
                "routing_epoch": routing_epoch,
                "shards": shards,
                "sharded": {
                    "enabled": !sharded.is_empty(),
                    "collections": sharded,
                    "max_lag": max_shard_lag,
                    "missing_shards": missing_shards,
                    "caught_up": max_shard_lag == 0 && missing_shards == 0,
                    "degraded": max_shard_lag > 0 || missing_shards > 0,
                },
                "replication": crate::replicator::status_json(),
            }))
        }
        (Err(error), _) | (_, Err(error)) => failure(
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "replication_error",
            error.to_string(),
        ),
    }
}

pub async fn changes(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
    Query(query): Query<ChangesQuery>,
) -> AuthResponse {
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_changes") {
            Ok(value) => value,
            Err(response) => return response,
        };
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let store = match state.databases.get(&database).await {
        Ok(runtime) => runtime.store.clone(),
        Err(error) => {
            return failure(
                axum::http::StatusCode::BAD_REQUEST,
                &error.code,
                error.message,
            )
        }
    };
    let limit = query.limit.clamp(1, 1000);
    match store.replication_after(query.after, limit) {
        Ok(changes) => {
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_changes",
                true,
                None,
                started,
                None,
            );
            ok(serde_json::json!({
                "database": database,
                "after": query.after,
                "changes": changes,
            }))
        }
        Err(error) => failure(
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "replication_error",
            error.to_string(),
        ),
    }
}

pub async fn lease(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Json(body): Json<LeaseBody>,
) -> AuthResponse {
    let (principal, started) = match start_admin(&state, &connection, &headers, "replication_lease")
    {
        Ok(value) => value,
        Err(response) => return response,
    };
    match crate::replicator::cast_lease(
        state.databases.root(),
        body.epoch,
        &body.candidate,
        body.ttl_seconds,
    ) {
        Ok(granted) => {
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_lease",
                true,
                None,
                started,
                None,
            );
            ok(serde_json::json!({
                "granted": granted,
                "epoch": body.epoch,
                "candidate": body.candidate,
            }))
        }
        Err(message) => failure(StatusCode::BAD_REQUEST, "invalid_lease", message),
    }
}

pub async fn primary(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
) -> AuthResponse {
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_primary") {
            Ok(value) => value,
            Err(response) => return response,
        };
    let write_url = crate::replicator::write_url(state.databases.root());
    match write_url {
        Ok(write_url) => {
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_primary",
                true,
                None,
                started,
                None,
            );
            ok(serde_json::json!({
                "role": crate::replicator::role(),
                "epoch": crate::replicator::epoch(),
                "write_url": write_url,
            }))
        }
        Err(message) => failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "replication_error",
            message,
        ),
    }
}

pub async fn vote(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Json(body): Json<VoteBody>,
) -> AuthResponse {
    let (principal, started) = match start_admin(&state, &connection, &headers, "replication_vote")
    {
        Ok(value) => value,
        Err(response) => return response,
    };
    match crate::replicator::cast_vote(state.databases.root(), body.epoch, &body.candidate) {
        Ok(granted) => {
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_vote",
                true,
                None,
                started,
                None,
            );
            ok(serde_json::json!({
                "granted": granted,
                "epoch": body.epoch,
                "candidate": body.candidate,
            }))
        }
        Err(message) => failure(StatusCode::BAD_REQUEST, "invalid_vote", message),
    }
}

pub async fn update_source(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Json(body): Json<SourceBody>,
) -> AuthResponse {
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_source_update") {
            Ok(value) => value,
            Err(response) => return response,
        };
    let databases = body.databases.unwrap_or_default();
    let result = crate::replicator::set_source(
        state.databases.root(),
        &body.source,
        &databases,
        body.interval_secs.unwrap_or(1),
        body.batch.unwrap_or(500),
        body.bootstrap.as_deref().unwrap_or("auto"),
    );
    match result {
        Ok(source) => {
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_source_update",
                true,
                None,
                started,
                None,
            );
            ok(serde_json::json!({ "source": source }))
        }
        Err(message) => {
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_source_update",
                false,
                Some(&message),
                started,
                None,
            );
            failure(StatusCode::BAD_REQUEST, "invalid_source", message)
        }
    }
}

async fn set_paused(
    state: &AppState,
    connection: &auth::ConnectionAuth,
    headers: &HeaderMap,
    op: &str,
    value: bool,
) -> AuthResponse {
    let (principal, started) = match start_admin(state, connection, headers, op) {
        Ok(value) => value,
        Err(response) => return response,
    };
    match crate::replicator::set_paused(value) {
        Ok(()) => {
            audit_control(
                state,
                connection,
                principal.name(),
                op,
                true,
                None,
                started,
                None,
            );
            ok(serde_json::json!({
                "paused": value,
                "role": crate::replicator::role(),
                "source": crate::replicator::status_json().get("source").cloned(),
            }))
        }
        Err(message) => failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "replication_pause",
            message,
        ),
    }
}

pub async fn pause(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
) -> AuthResponse {
    set_paused(&state, &connection, &headers, "replication_pause", true).await
}

pub async fn resume(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
) -> AuthResponse {
    set_paused(&state, &connection, &headers, "replication_resume", false).await
}

pub async fn disconnect(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
) -> AuthResponse {
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_disconnect") {
            Ok(value) => value,
            Err(response) => return response,
        };
    match crate::replicator::disconnect(state.databases.root()) {
        Ok(()) => {
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_disconnect",
                true,
                None,
                started,
                None,
            );
            ok(serde_json::json!({
                "disconnected": true,
                "paused": true,
                "role": crate::replicator::role(),
                "source": null,
                "read_only": !crate::replicator::writable(),
            }))
        }
        Err(message) => failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "replication_disconnect",
            message,
        ),
    }
}

pub async fn promote(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Json(body): Json<RoleBody>,
) -> AuthResponse {
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_promote") {
            Ok(value) => value,
            Err(response) => return response,
        };
    if !body.force {
        // A replica may be caught up on the standard log while one shard still
        // lags or is missing.  Promotion must not hide that gap.
        let root = state.databases.root().to_path_buf();
        let origin = crate::writer::replication_origin();
        let sharded = tokio::task::spawn_blocking(move || {
            nonodb_core::shard_replication::sharded_status(&root, false, origin.as_deref())
        })
        .await;
        if let Ok(Ok(collections)) = sharded {
            if let Some(lagging) = collections.iter().find(|collection| !collection.caught_up) {
                let shard = lagging
                    .shards
                    .iter()
                    .find(|shard| !shard.replica_present || shard.lag > 0)
                    .map(|shard| shard.key())
                    .unwrap_or_else(|| lagging.collection.clone());
                return role_failure(
                    &state,
                    &connection,
                    principal.name(),
                    "replication_promote",
                    started,
                    "sharded_not_caught_up".to_string(),
                    format!(
                        "promotion refused: sharded collection `{}` is not caught up (shard `{shard}`, max lag {}, missing shards {})",
                        lagging.collection, lagging.max_lag, lagging.missing_shards
                    ),
                );
            }
        }
    }
    match crate::replicator::promote_with_fence(
        state.databases.root(),
        body.expected_epoch,
        body.force,
    )
    .await
    {
        Ok(role) => {
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_promote",
                true,
                None,
                started,
                None,
            );
            ok(serde_json::json!({ "role": role }))
        }
        Err((code, message)) => role_failure(
            &state,
            &connection,
            principal.name(),
            "replication_promote",
            started,
            code,
            message,
        ),
    }
}

pub async fn demote(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Json(body): Json<RoleBody>,
) -> AuthResponse {
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_demote") {
            Ok(value) => value,
            Err(response) => return response,
        };
    let role = body.role.as_deref().unwrap_or("replica");
    match crate::replicator::demote(body.expected_epoch, role, body.successor.as_deref()) {
        Ok(role) => {
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_demote",
                true,
                None,
                started,
                None,
            );
            ok(serde_json::json!({ "role": role }))
        }
        Err((code, message)) => role_failure(
            &state,
            &connection,
            principal.name(),
            "replication_demote",
            started,
            code,
            message,
        ),
    }
}

fn role_failure(
    state: &AppState,
    connection: &auth::ConnectionAuth,
    principal: &str,
    op: &str,
    started: std::time::Instant,
    code: String,
    message: String,
) -> AuthResponse {
    let status = if code == "epoch_mismatch" {
        StatusCode::CONFLICT
    } else if code == "role_state_error" {
        StatusCode::INTERNAL_SERVER_ERROR
    } else {
        StatusCode::BAD_REQUEST
    };
    audit_control(
        state,
        connection,
        principal,
        op,
        false,
        Some(&message),
        started,
        None,
    );
    failure(status, &code, message)
}

pub async fn snapshot(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
) -> Response {
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_snapshot") {
            Ok(value) => value,
            Err(response) => return response.into_response(),
        };
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let runtime = match state.databases.get(&database).await {
        Ok(runtime) => runtime,
        Err(error) => {
            return failure(StatusCode::BAD_REQUEST, &error.code, error.message).into_response()
        }
    };
    let store = runtime.store.clone();
    if let Err(error) = store.force_sync() {
        return failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "replication_error",
            format!("sync source before snapshot: {error}"),
        )
        .into_response();
    }
    let head = store.replication_head().unwrap_or(0);
    let origin = crate::writer::replication_origin().unwrap_or_default();
    let path = std::env::temp_dir().join(format!(
        "nonodb-replication-snapshot-{}-{}.mdb",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    let copy_path = path.clone();
    let copy = tokio::task::spawn_blocking(move || {
        store.copy_to_file(&copy_path, nonodb_core::heed::CompactionOption::Enabled)
    })
    .await;
    let copy = match copy {
        Ok(Ok(file)) => file,
        Ok(Err(error)) => {
            let _ = std::fs::remove_file(&path);
            return failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "replication_error",
                error.to_string(),
            )
            .into_response();
        }
        Err(error) => {
            let _ = std::fs::remove_file(&path);
            return failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "replication_error",
                format!("snapshot task: {error}"),
            )
            .into_response();
        }
    };
    drop(copy);
    let file = match tokio::fs::File::open(&path).await {
        Ok(file) => file,
        Err(error) => {
            let _ = tokio::fs::remove_file(&path).await;
            return failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "replication_error",
                format!("open snapshot: {error}"),
            )
            .into_response();
        }
    };
    #[cfg(unix)]
    let _ = tokio::fs::remove_file(&path).await;
    audit_control(
        &state,
        &connection,
        principal.name(),
        "replication_snapshot",
        true,
        None,
        started,
        None,
    );
    let mut response = Response::new(Body::from_stream(ReaderStream::new(file)));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    response.headers_mut().insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_static("attachment; filename=\"data.mdb\""),
    );
    if let Ok(value) = HeaderValue::from_str(&origin) {
        response
            .headers_mut()
            .insert("x-nonodb-replication-origin", value);
    }
    if let Ok(value) = HeaderValue::from_str(&head.to_string()) {
        response
            .headers_mut()
            .insert("x-nonodb-replication-head", value);
    }
    response
}

pub async fn sidecar(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
    Query(query): Query<SidecarQuery>,
) -> Response {
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_sidecar") {
            Ok(value) => value,
            Err(response) => return response.into_response(),
        };
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let runtime = match state.databases.get(&database).await {
        Ok(runtime) => runtime,
        Err(error) => {
            return failure(StatusCode::BAD_REQUEST, &error.code, error.message).into_response()
        }
    };
    let relative = FsPath::new(&query.path);
    let relative_text = relative.to_string_lossy();
    if relative.is_absolute()
        || relative
            .components()
            .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
        || !(relative_text.starts_with("search/") || relative_text.starts_with("vector-ann/"))
    {
        return failure(
            StatusCode::BAD_REQUEST,
            "invalid_path",
            "sidecar path must be a relative file under search/ or vector-ann/",
        )
        .into_response();
    }
    let root = runtime.store.env().path().to_path_buf();
    let Ok(root) = tokio::fs::canonicalize(&root).await else {
        return failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "replication_error",
            "cannot resolve database directory",
        )
        .into_response();
    };
    let full = root.join(relative);
    let full = match tokio::fs::canonicalize(&full).await {
        Ok(path) if path.starts_with(&root) => path,
        _ => {
            return failure(StatusCode::NOT_FOUND, "not_found", "sidecar file not found")
                .into_response()
        }
    };
    let metadata = match tokio::fs::metadata(&full).await {
        Ok(metadata) if metadata.is_file() => metadata,
        _ => {
            return failure(StatusCode::NOT_FOUND, "not_found", "sidecar file not found")
                .into_response()
        }
    };
    let file = match tokio::fs::File::open(&full).await {
        Ok(file) => file,
        Err(error) => {
            return failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "replication_error",
                format!("open sidecar: {error}"),
            )
            .into_response()
        }
    };
    audit_control(
        &state,
        &connection,
        principal.name(),
        "replication_sidecar",
        true,
        None,
        started,
        None,
    );
    let mut response = Response::new(Body::from_stream(ReaderStream::new(file)));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    if let Ok(value) = HeaderValue::from_str(&metadata.len().to_string()) {
        response.headers_mut().insert(header::CONTENT_LENGTH, value);
    }
    response
}

pub async fn ack(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
    Json(body): Json<AckBody>,
) -> AuthResponse {
    let (principal, started) = match start_admin(&state, &connection, &headers, "replication_ack") {
        Ok(value) => value,
        Err(response) => return response,
    };
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let store = match state.databases.get(&database).await {
        Ok(runtime) => runtime.store.clone(),
        Err(error) => return failure(StatusCode::BAD_REQUEST, &error.code, error.message),
    };
    if crate::replicator::replica_blocked(&body.node) {
        return failure(
            StatusCode::FORBIDDEN,
            "replica_removed",
            "this replica was removed on the primary; generate a new pairing code to re-add it",
        );
    }
    if let Some(url) = body
        .advertise_url
        .as_deref()
        .map(str::trim)
        .filter(|url| !url.is_empty())
    {
        if let Err(message) = crate::replicator::record_replica_url(&body.node, url) {
            return failure(StatusCode::BAD_REQUEST, "invalid_advertise_url", message);
        }
    }
    if let Some(shard) = body
        .shard
        .as_deref()
        .map(str::trim)
        .filter(|shard| !shard.is_empty())
    {
        let shard = shard.to_string();
        let location = match resolve_shard(&state, &database, &shard) {
            Ok(location) => location,
            Err((status, code, message)) => return failure(status, code, message),
        };
        let node = body.node.clone();
        let origin = body.origin.clone();
        let seq = body.seq;
        let key = location.key();
        let joined = tokio::task::spawn_blocking(move || {
            let store = open_shard_store(&location)?;
            store
                .record_replica_ack(&origin, &node, seq)
                .map_err(|error| {
                    (
                        StatusCode::BAD_REQUEST,
                        "replication_error",
                        error.to_string(),
                    )
                })
        })
        .await;
        return match joined {
            Ok(Ok(())) => {
                audit_control(
                    &state,
                    &connection,
                    principal.name(),
                    "replication_ack",
                    true,
                    None,
                    started,
                    None,
                );
                ok(serde_json::json!({
                    "database": database,
                    "node": body.node,
                    "origin": body.origin,
                    "seq": body.seq,
                    "shard": shard,
                    "key": key,
                }))
            }
            Ok(Err((status, code, message))) => failure(status, code, message),
            Err(error) => failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "replication_error",
                error.to_string(),
            ),
        };
    }
    match store.record_replica_ack(&body.origin, &body.node, body.seq) {
        Ok(()) => {
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_ack",
                true,
                None,
                started,
                None,
            );
            ok(serde_json::json!({
                "database": database,
                "node": body.node,
                "origin": body.origin,
                "seq": body.seq,
            }))
        }
        Err(error) => failure(
            StatusCode::BAD_REQUEST,
            "replication_error",
            error.to_string(),
        ),
    }
}

pub async fn forget_ack(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path((database, node)): Path<(String, String)>,
) -> AuthResponse {
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_ack_forget") {
            Ok(value) => value,
            Err(response) => return response,
        };
    let node = node.trim().to_string();
    if node.is_empty() || node.len() > 128 {
        return failure(
            StatusCode::BAD_REQUEST,
            "invalid_replica",
            "replica node id must be 1..=128 characters",
        );
    }
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let store = match state.databases.get(&database).await {
        Ok(runtime) => runtime.store.clone(),
        Err(error) => return failure(StatusCode::BAD_REQUEST, &error.code, error.message),
    };
    let Some(origin) = crate::writer::replication_origin() else {
        return failure(
            StatusCode::BAD_REQUEST,
            "replication_disabled",
            "this node is not a replication source",
        );
    };
    match store.remove_replica_ack(&origin, &node) {
        Ok(removed) => {
            if let Err(error) = crate::replicator::block_replica(&node) {
                tracing::warn!(node = %node, error = %error, "block removed replica failed");
            }
            if let Err(error) = crate::replicator::forget_replica_url(&node) {
                tracing::warn!(node = %node, error = %error, "forget replica URL failed");
            }
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_ack_forget",
                true,
                None,
                started,
                None,
            );
            ok(serde_json::json!({
                "database": database,
                "node": node,
                "removed": removed,
                "blocked": true,
            }))
        }
        Err(error) => failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "replication_error",
            error.to_string(),
        ),
    }
}

pub async fn forget_ack_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(node): Path<String>,
) -> AuthResponse {
    forget_ack(
        Extension(state),
        Extension(connection),
        headers,
        Path((crate::databases::DEFAULT_DATABASE.to_string(), node)),
    )
    .await
}

pub async fn acks(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
    Query(query): Query<AcksQuery>,
) -> AuthResponse {
    let (principal, started) = match start_admin(&state, &connection, &headers, "replication_acks")
    {
        Ok(value) => value,
        Err(response) => return response,
    };
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let store = match state.databases.get(&database).await {
        Ok(runtime) => runtime.store.clone(),
        Err(error) => return failure(StatusCode::BAD_REQUEST, &error.code, error.message),
    };
    let origin = query
        .origin
        .or_else(crate::writer::replication_origin)
        .unwrap_or_default();
    if origin.is_empty() {
        return failure(
            StatusCode::BAD_REQUEST,
            "replication_disabled",
            "replication origin is not configured",
        );
    }
    match (store.replica_ack_details(&origin), store.replication_head()) {
        (Ok(acks), Ok(head)) => {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_millis() as u64)
                .unwrap_or(0);
            let min = acks.iter().map(|(_, seq, _)| *seq).min().unwrap_or(0);
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_acks",
                true,
                None,
                started,
                None,
            );
            ok(serde_json::json!({
                "database": database,
                "origin": origin,
                "head": head,
                "min_ack": min,
                "acks": acks
                    .into_iter()
                    .map(|(node, seq, at_ms)| serde_json::json!({
                        "node": node,
                        "seq": seq,
                        "at_ms": at_ms,
                        "age_seconds": now_ms.saturating_sub(at_ms) as f64 / 1000.0,
                    }))
                    .collect::<Vec<_>>(),
            }))
        }
        (Err(error), _) | (_, Err(error)) => failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "replication_error",
            error.to_string(),
        ),
    }
}

pub async fn prune(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
    Json(body): Json<PruneBody>,
) -> AuthResponse {
    let (principal, started) = match start_admin(&state, &connection, &headers, "replication_prune")
    {
        Ok(value) => value,
        Err(response) => return response,
    };
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let store = match state.databases.get(&database).await {
        Ok(runtime) => runtime.store.clone(),
        Err(error) => return failure(StatusCode::BAD_REQUEST, &error.code, error.message),
    };
    let mut through = body.through.min(store.replication_head().unwrap_or(0));
    let origin = crate::writer::replication_origin();
    let mut min_ack = None;
    if body.require_acks {
        let Some(origin) = origin.as_deref() else {
            return failure(
                StatusCode::BAD_REQUEST,
                "replication_disabled",
                "replication origin is not configured",
            );
        };
        let acks = match store.replica_acks(origin) {
            Ok(acks) => acks,
            Err(error) => {
                return failure(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "replication_error",
                    error.to_string(),
                )
            }
        };
        if acks.is_empty() {
            return failure(
                StatusCode::CONFLICT,
                "no_replica_acks",
                "no replica has acknowledged this source yet",
            );
        }
        let ack = acks.iter().map(|(_, seq)| *seq).min().unwrap_or(0);
        min_ack = Some(ack);
        through = through.min(ack);
    }

    // Shard logs carry their own sequences and ACKs.  Plan them before
    // touching the standard log so a missing shard ACK cannot half-prune.
    let shard_root = state.databases.root().join(&database);
    let mut shard_plan = None;
    if shard_root.is_dir() {
        let root = shard_root.clone();
        let shard_origin = origin.clone();
        // Shard logs have independent sequences: cap them by the requested
        // `through`, not by the standard log head/ACK.
        let cap = body.through;
        let require_acks = body.require_acks;
        let joined = tokio::task::spawn_blocking(move || {
            nonodb_core::shard_replication::plan_shard_prune(
                &root,
                shard_origin.as_deref(),
                Some(cap),
                require_acks,
            )
        })
        .await;
        match joined {
            Ok(Ok(plan)) if !plan.shards.is_empty() => {
                shard_plan = Some(plan);
            }
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                audit_control(
                    &state,
                    &connection,
                    principal.name(),
                    "replication_prune",
                    false,
                    Some(&error.message),
                    started,
                    None,
                );
                return prune_api_failure(&error);
            }
            Err(error) => {
                return failure(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "replication_error",
                    error.to_string(),
                )
            }
        }
    }

    let deleted = match store.prune_replication_through(through) {
        Ok(deleted) => deleted,
        Err(error) => {
            return failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "replication_error",
                error.to_string(),
            )
        }
    };
    let shard_report = match &shard_plan {
        Some(plan) => {
            let root = shard_root.clone();
            let through = plan.watermark;
            let plan = plan.clone();
            let applied = tokio::task::spawn_blocking(move || {
                nonodb_core::shard_replication::apply_shard_prune(&root, &plan, through)
            })
            .await;
            match applied {
                Ok(Ok(report)) => Some(report),
                Ok(Err(error)) => {
                    audit_control(
                        &state,
                        &connection,
                        principal.name(),
                        "replication_prune",
                        false,
                        Some(&error.message),
                        started,
                        None,
                    );
                    return prune_api_failure(&error);
                }
                Err(error) => {
                    return failure(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "replication_error",
                        error.to_string(),
                    )
                }
            }
        }
        None => None,
    };
    audit_control(
        &state,
        &connection,
        principal.name(),
        "replication_prune",
        true,
        None,
        started,
        None,
    );
    ok(serde_json::json!({
        "database": database,
        "through": through,
        "deleted": deleted,
        "require_acks": body.require_acks,
        "min_ack": min_ack,
        "sharded": shard_report,
    }))
}

fn prune_api_failure(error: &nonodb_core::shard_replication::PruneError) -> AuthResponse {
    let status = if error.code == nonodb_core::shard_replication::PRUNE_NO_REPLICA_ACKS {
        StatusCode::CONFLICT
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };
    (
        status,
        Json(serde_json::json!({"ok": false, "error": error.to_json()})),
    )
}

pub async fn ack_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Json(body): Json<AckBody>,
) -> AuthResponse {
    ack(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
        Json(body),
    )
    .await
}

pub async fn acks_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Query(query): Query<AcksQuery>,
) -> AuthResponse {
    acks(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
        Query(query),
    )
    .await
}

pub async fn sidecar_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Query(query): Query<SidecarQuery>,
) -> Response {
    sidecar(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
        Query(query),
    )
    .await
}

pub async fn snapshot_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
) -> Response {
    snapshot(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
    )
    .await
}

pub async fn prune_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Json(body): Json<PruneBody>,
) -> AuthResponse {
    prune(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
        Json(body),
    )
    .await
}

pub async fn status_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
) -> AuthResponse {
    status(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
    )
    .await
}

pub async fn changes_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Query(query): Query<ChangesQuery>,
) -> AuthResponse {
    changes(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
        Query(query),
    )
    .await
}

#[derive(Debug, Deserialize)]
pub struct ShardQuery {
    pub path: String,
}

#[derive(Debug, Deserialize)]
pub struct ShardChangesQuery {
    pub path: String,
    #[serde(default)]
    pub after: u64,
    #[serde(default = "default_limit")]
    pub limit: usize,
}

/// Resolves the collection root a catalog request refers to.  The documented
/// form is the collection root (`docs`, `default/docs`), which is exactly what
/// the daemon's own shard listing returns as `collection_root`.  A shard
/// relative path is also accepted for compatibility with earlier callers.
fn resolve_catalog_root(
    state: &AppState,
    database: &str,
    raw: &str,
) -> Result<std::path::PathBuf, (StatusCode, &'static str, String)> {
    let root = state.databases.root();
    let catalogs = nonodb_core::shard_replication::discover_catalogs(root).map_err(|error| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "shard_discovery_failed",
            error.to_string(),
        )
    })?;
    for source in catalogs {
        if source.database != database {
            continue;
        }
        let relative = source
            .collection_root
            .strip_prefix(root)
            .unwrap_or(&source.collection_root)
            .to_string_lossy()
            .replace('\\', "/");
        if relative == raw {
            return Ok(source.collection_root);
        }
    }
    // Fall back to a shard-relative path: the collection owns that shard.
    resolve_shard(state, database, raw).map(|location| location.collection_root)
}

fn resolve_shard(
    state: &AppState,
    database: &str,
    raw: &str,
) -> Result<nonodb_core::shard_replication::ShardLocation, (StatusCode, &'static str, String)> {
    let root = state.databases.root();
    let locations = nonodb_core::shard_replication::discover_shards(root).map_err(|error| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "shard_discovery_failed",
            error.to_string(),
        )
    })?;
    locations
        .into_iter()
        .find(|location| location.relative == raw && location.database == database)
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "unknown_shard",
                format!("shard `{raw}` is not part of database `{database}`"),
            )
        })
}

fn open_shard_store(
    location: &nonodb_core::shard_replication::ShardLocation,
) -> Result<nonodb_core::Store, (StatusCode, &'static str, String)> {
    if !location.path.join("data.mdb").is_file() {
        return Err((
            StatusCode::NOT_FOUND,
            "shard_missing",
            format!("shard `{}` has no data.mdb", location.relative),
        ));
    }
    let catalog = nonodb_core::shard::read_catalog(&location.collection_root).map_err(|error| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "catalog_read_failed",
            error.to_string(),
        )
    })?;
    nonodb_core::Store::open_with_map_size(&location.path, catalog.map_size).map_err(|error| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "shard_open_failed",
            error.to_string(),
        )
    })
}

/// Per-shard replication status.  The response includes catalog version,
/// routing epoch, missing/degraded shard state and sharded index status so the
/// GUI can render the same contracts as the standard replication status.
pub async fn shards(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
) -> AuthResponse {
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_shards") {
            Ok(value) => value,
            Err(response) => return response,
        };
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    if let Err(error) = state.databases.get(&database).await {
        return failure(StatusCode::BAD_REQUEST, &error.code, error.message);
    }
    let root = state.databases.root().to_path_buf();
    let origin = crate::writer::replication_origin();
    let role_primary = crate::replicator::role_is_primary();
    let status_origin = origin.clone();
    let report = tokio::task::spawn_blocking(move || {
        nonodb_core::shard_replication::sharded_status(
            &root,
            role_primary,
            status_origin.as_deref(),
        )
    })
    .await;
    let report = match report {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => {
            return failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "shard_status_failed",
                error.to_string(),
            )
        }
        Err(error) => {
            return failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "shard_status_failed",
                error.to_string(),
            )
        }
    };
    let collections = report
        .into_iter()
        .filter(|collection| collection.database == database)
        .collect::<Vec<_>>();
    audit_control(
        &state,
        &connection,
        principal.name(),
        "replication_shards",
        true,
        None,
        started,
        None,
    );
    ok(json!({
        "database": database,
        "sharded": !collections.is_empty(),
        "origin": origin,
        "role": crate::replicator::role(),
        "epoch": crate::replicator::epoch(),
        "collections": collections,
    }))
}

/// Raw catalog bytes for one shard collection.  The replica writes the file
/// only after `apply_catalog_bytes` accepts the version/routing epoch.
pub async fn shard_catalog(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
    Query(query): Query<ShardQuery>,
) -> Response {
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_shard_catalog") {
            Ok(value) => value,
            Err(response) => return response.into_response(),
        };
    // The replica bootstrap sends `collection_root` from the shard listing, so
    // this endpoint accepts a collection root as documented in
    // docs/replication.md. A shard-relative path (the older call/test form) is
    // still accepted and resolved to the collection it belongs to.
    let collection_root = match resolve_catalog_root(&state, &database, &query.path) {
        Ok(path) => path,
        Err((status, code, message)) => return failure(status, code, message).into_response(),
    };
    let path = collection_root.join("catalog.json");
    let raw = match tokio::fs::read(&path).await {
        Ok(raw) => raw,
        Err(error) => {
            return failure(
                StatusCode::NOT_FOUND,
                "catalog_not_found",
                format!("{}: {error}", path.display()),
            )
            .into_response()
        }
    };
    audit_control(
        &state,
        &connection,
        principal.name(),
        "replication_shard_catalog",
        true,
        None,
        started,
        None,
    );
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        raw,
    )
        .into_response()
}

/// Raw changes for one shard log.
pub async fn shard_changes(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
    Query(query): Query<ShardChangesQuery>,
) -> AuthResponse {
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_shard_changes") {
            Ok(value) => value,
            Err(response) => return response,
        };
    let location = match resolve_shard(&state, &database, &query.path) {
        Ok(location) => location,
        Err((status, code, message)) => return failure(status, code, message),
    };
    let after = query.after;
    let limit = query.limit.clamp(1, 10_000);
    let joined = tokio::task::spawn_blocking(move || {
        let store = open_shard_store(&location)?;
        let head = store.replication_head().map_err(|error| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "shard_head_failed",
                error.to_string(),
            )
        })?;
        let changes = store.replication_after(after, limit).map_err(|error| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "shard_changes_failed",
                error.to_string(),
            )
        })?;
        Ok::<_, (StatusCode, &'static str, String)>(json!({
            "path": location.relative,
            "head": head,
            "after": after,
            "changes": changes,
        }))
    })
    .await;
    match joined {
        Ok(Ok(body)) => {
            audit_control(
                &state,
                &connection,
                principal.name(),
                "replication_shard_changes",
                true,
                None,
                started,
                None,
            );
            ok(body)
        }
        Ok(Err((status, code, message))) => failure(status, code, message),
        Err(error) => failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "shard_changes_failed",
            error.to_string(),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct ShardSidecarQuery {
    pub path: String,
    pub file: String,
}

fn collect_shard_files(root: &FsPath, relative: &str, out: &mut Vec<String>) {
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(_) => return,
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name == "data.mdb"
            || name == "lock.mdb"
            || name.starts_with('.')
            || name == "data.mdb.compacting"
            || name.starts_with("data.mdb.before-")
            || name.ends_with(".tmp")
            || name.contains(".tmp-")
        {
            continue;
        }
        let child_relative = if relative.is_empty() {
            name.clone()
        } else {
            format!("{relative}/{name}")
        };
        let path = entry.path();
        match entry.file_type() {
            Ok(kind) if kind.is_dir() => collect_shard_files(&path, &child_relative, out),
            Ok(kind) if kind.is_file() => out.push(child_relative),
            _ => {}
        }
    }
}

/// Lists data files belonging to one shard (indexes, segments, sidecars) so a
/// fresh replica can copy the complete shard state, not just `data.mdb`.
pub async fn shard_sidecars(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
    Query(query): Query<ShardQuery>,
) -> AuthResponse {
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_shard_sidecars") {
            Ok(value) => value,
            Err(response) => return response,
        };
    let location = match resolve_shard(&state, &database, &query.path) {
        Ok(location) => location,
        Err((status, code, message)) => return failure(status, code, message),
    };
    let mut files = Vec::new();
    collect_shard_files(&location.path, "", &mut files);
    files.sort();
    audit_control(
        &state,
        &connection,
        principal.name(),
        "replication_shard_sidecars",
        true,
        None,
        started,
        None,
    );
    ok(json!({"path": location.relative, "files": files}))
}

/// Raw sidecar file for one shard.  The file path is validated as a relative
/// path below the shard environment selected by the catalog.
pub async fn shard_sidecar(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
    Query(query): Query<ShardSidecarQuery>,
) -> Response {
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_shard_sidecar") {
            Ok(value) => value,
            Err(response) => return response.into_response(),
        };
    let location = match resolve_shard(&state, &database, &query.path) {
        Ok(location) => location,
        Err((status, code, message)) => return failure(status, code, message).into_response(),
    };
    let Some(relative) = nonodb_core::shard_replication::safe_relative_path(&query.file) else {
        return failure(
            StatusCode::BAD_REQUEST,
            "invalid_path",
            "shard sidecar path must be a relative file under the shard",
        )
        .into_response();
    };
    let path = location.path.join(&relative);
    if !path.starts_with(&location.path) || !path.is_file() {
        return failure(
            StatusCode::NOT_FOUND,
            "sidecar_not_found",
            format!("{} is not a shard sidecar", relative.display()),
        )
        .into_response();
    }
    let file = match tokio::fs::File::open(&path).await {
        Ok(file) => file,
        Err(error) => {
            return failure(
                StatusCode::NOT_FOUND,
                "sidecar_not_found",
                error.to_string(),
            )
            .into_response()
        }
    };
    audit_control(
        &state,
        &connection,
        principal.name(),
        "replication_shard_sidecar",
        true,
        None,
        started,
        None,
    );
    let stream = ReaderStream::new(file);
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/octet-stream")],
        Body::from_stream(stream),
    )
        .into_response()
}

/// Consistent LMDB copy of one shard environment for a fresh replica.
pub async fn shard_snapshot(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Path(database): Path<String>,
    Query(query): Query<ShardQuery>,
) -> Response {
    let database = if database.is_empty() {
        crate::databases::DEFAULT_DATABASE.to_string()
    } else {
        database
    };
    let (principal, started) =
        match start_admin(&state, &connection, &headers, "replication_shard_snapshot") {
            Ok(value) => value,
            Err(response) => return response.into_response(),
        };
    let location = match resolve_shard(&state, &database, &query.path) {
        Ok(location) => location,
        Err((status, code, message)) => return failure(status, code, message).into_response(),
    };
    let path = std::env::temp_dir().join(format!(
        "nonodb-shard-{}-{}-{}.mdb",
        std::process::id(),
        location.shard,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    let copy_path = path.clone();
    let joined = tokio::task::spawn_blocking(move || {
        let store = open_shard_store(&location)?;
        let file = store
            .copy_to_file(&copy_path, nonodb_core::heed::CompactionOption::Enabled)
            .map_err(|error| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "shard_snapshot_failed",
                    error.to_string(),
                )
            })?;
        file.sync_all().map_err(|error| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "shard_snapshot_sync_failed",
                error.to_string(),
            )
        })?;
        Ok::<_, (StatusCode, &'static str, String)>(())
    })
    .await;
    match joined {
        Ok(Ok(())) => {}
        Ok(Err((status, code, message))) => return failure(status, code, message).into_response(),
        Err(error) => {
            let _ = tokio::fs::remove_file(&path).await;
            return failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "shard_snapshot_failed",
                error.to_string(),
            )
            .into_response();
        }
    }
    let file = match tokio::fs::File::open(&path).await {
        Ok(file) => file,
        Err(error) => {
            let _ = tokio::fs::remove_file(&path).await;
            return failure(
                StatusCode::NOT_FOUND,
                "shard_snapshot_missing",
                error.to_string(),
            )
            .into_response();
        }
    };
    let stream = ReaderStream::new(file);
    let body = Body::from_stream(stream);
    let cleanup = path.clone();
    tokio::spawn(async move {
        let _ = tokio::fs::remove_file(cleanup).await;
    });
    audit_control(
        &state,
        &connection,
        principal.name(),
        "replication_shard_snapshot",
        true,
        None,
        started,
        None,
    );
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/octet-stream")],
        body,
    )
        .into_response()
}

pub async fn shard_sidecars_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Query(query): Query<ShardQuery>,
) -> AuthResponse {
    shard_sidecars(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
        Query(query),
    )
    .await
}

pub async fn shard_sidecar_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Query(query): Query<ShardSidecarQuery>,
) -> Response {
    shard_sidecar(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
        Query(query),
    )
    .await
}

pub async fn shards_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
) -> AuthResponse {
    shards(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
    )
    .await
}

pub async fn shard_catalog_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Query(query): Query<ShardQuery>,
) -> Response {
    shard_catalog(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
        Query(query),
    )
    .await
}

pub async fn shard_changes_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Query(query): Query<ShardChangesQuery>,
) -> AuthResponse {
    shard_changes(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
        Query(query),
    )
    .await
}

pub async fn shard_snapshot_default(
    Extension(state): Extension<AppState>,
    Extension(connection): Extension<auth::ConnectionAuth>,
    headers: HeaderMap,
    Query(query): Query<ShardQuery>,
) -> Response {
    shard_snapshot(
        Extension(state),
        Extension(connection),
        headers,
        Path(crate::databases::DEFAULT_DATABASE.to_string()),
        Query(query),
    )
    .await
}
