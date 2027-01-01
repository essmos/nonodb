//! Request-to-scope authorization.

use nonodb_auth::{Action, Principal};

use crate::protocol::{ApiError, Request, WriteOp};

pub fn authorize_request(
    principal: &Principal,
    req: &Request,
    database: &str,
) -> Result<(), ApiError> {
    if req
        .collections()
        .iter()
        .any(|coll| coll == nonodb_core::CONTROL_DB)
    {
        return Err(ApiError::forbidden());
    }
    match req {
        Request::Insert { coll, .. }
        | Request::InsertMany { coll, .. }
        | Request::Update { coll, .. }
        | Request::FindAndModify { coll, .. }
        | Request::Delete { coll, .. }
        | Request::DeleteMany { coll, .. } => {
            allow(principal, Action::Write, database, coll, req.op_name())
        }
        Request::RotateVaultKey { coll, .. } => {
            allow(principal, Action::Write, database, coll, req.op_name())
        }
        Request::CompactCollection { coll } => allow(
            principal,
            Action::AdminCollection,
            database,
            coll,
            req.op_name(),
        ),

        Request::ShardingCapability { coll, .. } => {
            allow(principal, Action::Read, database, coll, req.op_name())
        }

        Request::GroupSidecar { coll, start, .. } => allow(
            principal,
            if *start { Action::Write } else { Action::Read },
            database,
            coll,
            req.op_name(),
        ),

        Request::Aggregate { coll, pipeline, .. } => {
            allow(principal, Action::Read, database, coll, req.op_name())?;
            let spec =
                nonodb_core::aggregate::write_stage_spec(pipeline).map_err(ApiError::from)?;
            if let Some(spec) = spec {
                if let Some(target_database) = &spec.database {
                    if target_database != database {
                        return Err(ApiError {
                            code: "invalid_query".into(),
                            message: "cross-database $out/$merge is not supported".into(),

                            details: None,
                        });
                    }
                }
                allow(
                    principal,
                    Action::Write,
                    database,
                    &spec.target,
                    req.op_name(),
                )?;
            }
            Ok(())
        }

        Request::Find { coll, .. }
        | Request::FindOne { coll, .. }
        | Request::Lookup { coll, .. }
        | Request::ExplainLookup { coll, .. }
        | Request::Explain { coll, .. }
        | Request::Count { coll, .. }
        | Request::CursorFind { coll, .. }
        | Request::CursorAggregate { coll, .. }
        | Request::ListIndexes { coll }
        | Request::ListTextIndexes { coll }
        | Request::IndexStatus { coll }
        | Request::ListFuzzyIndexes { coll }
        | Request::ListVectorIndexes { coll }
        | Request::VectorSearch { coll, .. }
        | Request::GetGraph { coll }
        | Request::Traverse { coll, .. }
        | Request::ShortestPath { coll, .. }
        | Request::Cypher { coll, .. }
        | Request::AllShortestPaths { coll, .. }
        | Request::GraphMatch { coll, .. }
        | Request::GraphAlgorithm { coll, .. }
        | Request::StartGraphJob { coll, .. }
        | Request::Neighbors { coll, .. }
        | Request::HybridSearch { coll, .. }
        | Request::GraphRebuildStatus { coll }
        | Request::Search { coll, .. }
        | Request::Fuzzy { coll, .. }
        | Request::History { coll, .. }
        | Request::GetVersion { coll, .. }
        | Request::GetCollectionTtl { coll }
        | Request::DescribeCollection { coll }
        | Request::GetCollectionTimeSeries { coll }
        | Request::GetCollectionColumnar { coll }
        | Request::GetCollectionHistory { coll }
        | Request::GetCollectionEvents { coll }
        | Request::GetCollectionMetrics { coll }
        | Request::ShardStats { coll }
        | Request::GetStream { coll }
        | Request::ListSubscriptions { coll } => {
            allow(principal, Action::Read, database, coll, req.op_name())
        }
        // Tail reads need `read`; group mode claims and leases batches, which
        // is consumption, not reading.
        Request::Watch {
            coll,
            mode,
            group: watch_group,
            ..
        } => {
            // `exec_inner` treats a bare `group` field as group mode, so the
            // authorization predicate must too; otherwise omitting `mode` would
            // let a read-only credential claim leases.
            let group = mode
                .as_deref()
                .is_some_and(|mode| mode.eq_ignore_ascii_case("group"))
                || watch_group.is_some();
            if group {
                allow(principal, Action::Consume, database, coll, req.op_name())
            } else {
                allow(principal, Action::Read, database, coll, req.op_name())
            }
        }
        Request::SearchAll { request } => allow(
            principal,
            Action::Read,
            database,
            &request.coll,
            req.op_name(),
        ),
        Request::GraphJobStatus { .. }
        | Request::GraphJobResult { .. }
        | Request::CancelGraphJob { .. } => Ok(()),

        Request::ExportGraphJob { coll, .. } => {
            allow(principal, Action::Write, database, coll, req.op_name())
        }

        Request::ListWebhooks | Request::ListWebhookDeliveries { .. } => {
            if principal.allows_database_admin(database) {
                Ok(())
            } else {
                Err(ApiError::forbidden())
            }
        }

        Request::Sql { query, .. } => {
            let (_, read_only) =
                nonodb_core::sql::statement_access(query).map_err(|e| ApiError {
                    code: "invalid_sql".into(),
                    message: e.to_string(),

                    details: None,
                })?;
            let action = if read_only {
                Action::Read
            } else {
                Action::Write
            };
            let collections =
                nonodb_core::sql::referenced_collections(query).map_err(|e| ApiError {
                    code: "invalid_sql".into(),
                    message: e.to_string(),

                    details: None,
                })?;
            for coll in collections {
                allow(principal, action, database, &coll, req.op_name())?;
            }
            Ok(())
        }
        Request::ExplainSql { query, .. } => {
            let collections =
                nonodb_core::sql::referenced_collections(query).map_err(|e| ApiError {
                    code: "invalid_sql".into(),
                    message: e.to_string(),

                    details: None,
                })?;
            for coll in collections {
                allow(principal, Action::Read, database, &coll, req.op_name())?;
            }
            Ok(())
        }

        Request::CreateIndex { coll, .. }
        | Request::CreateIndexes { coll, .. }
        | Request::DropIndex { coll, .. }
        | Request::CreateTextIndex { coll, .. }
        | Request::DropTextIndex { coll, .. }
        | Request::CreateFuzzyIndex { coll, .. }
        | Request::DropFuzzyIndex { coll, .. }
        | Request::CreateVectorIndex { coll, .. }
        | Request::Reindex { coll }
        | Request::DropGraph { coll }
        | Request::ReindexGraph { coll, .. }
        | Request::CancelGraphRebuild { coll }
        | Request::DropVectorIndex { coll, .. }
        | Request::CreateCollection { coll, .. }
        | Request::DropCollection { coll }
        | Request::SetCollectionTtl { coll, .. }
        | Request::SetCollectionTimeSeries { coll, .. }
        | Request::SetCollectionColumnar { coll, .. }
        | Request::SetCollectionTtlAfter { coll, .. }
        | Request::RetainTimeSeries { coll, .. }
        | Request::BackfillCollectionTtl { coll, .. }
        | Request::SetCollectionHistory { coll, .. }
        | Request::SetCollectionEvents { coll, .. }
        | Request::CreateSubscription { coll, .. }
        | Request::RenewSubscription { coll, .. }
        | Request::DeleteSubscription { coll, .. }
        | Request::CreateStream { coll, .. }
        | Request::DropStream { coll }
        | Request::CreateStreamGroup { coll, .. }
        | Request::ResetStreamGroup { coll, .. }
        | Request::DeleteStreamGroup { coll, .. }
        | Request::PauseStreamGroup { coll, .. }
        | Request::UpdateStreamGroup { coll, .. }
        | Request::SeekStreamGroup { coll, .. }
        | Request::PruneStream { coll, .. }
        | Request::RetryStreamDead { coll, .. }
        | Request::DropStreamDead { coll, .. } => allow(
            principal,
            Action::AdminCollection,
            database,
            coll,
            req.op_name(),
        ),
        // Consuming a group: claim, acknowledge, release. `consume:<coll>` or
        // `admin:<coll>` is enough; plain `read` is not.
        Request::ClaimStreamGroup { coll, .. }
        | Request::CommitStreamGroup { coll, .. }
        | Request::NackStreamGroup { coll, .. } => {
            allow(principal, Action::Consume, database, coll, req.op_name())
        }
        Request::ListStreams => Ok(()),
        Request::StreamDead { coll, .. } => match coll {
            Some(coll) => allow(principal, Action::Read, database, coll, req.op_name()),
            None => {
                if principal.allows_database_admin(database) {
                    Ok(())
                } else {
                    Err(ApiError::forbidden())
                }
            }
        },
        Request::StreamHealth { coll } => match coll {
            Some(coll) => allow(principal, Action::Read, database, coll, req.op_name()),
            None => {
                if principal.allows_database_admin(database) {
                    Ok(())
                } else {
                    Err(ApiError::forbidden())
                }
            }
        },
        Request::StreamStats { coll } => match coll {
            Some(coll) => allow(principal, Action::Read, database, coll, req.op_name()),
            None => {
                if principal.allows_database_admin(database) {
                    Ok(())
                } else {
                    Err(ApiError::forbidden())
                }
            }
        },
        Request::SetGraph { coll, def } => {
            allow(
                principal,
                Action::AdminCollection,
                database,
                coll,
                req.op_name(),
            )?;
            if def.edge_collection != *coll {
                allow(
                    principal,
                    Action::AdminCollection,
                    database,
                    &def.edge_collection,
                    req.op_name(),
                )?;
            }
            Ok(())
        }
        Request::CreateWebhook { rule } => allow(
            principal,
            Action::AdminCollection,
            database,
            &rule.coll,
            req.op_name(),
        ),
        Request::DeleteWebhook { .. } | Request::RetryWebhookDelivery { .. } => {
            if principal.allows_database_admin(database) {
                Ok(())
            } else {
                Err(ApiError::forbidden())
            }
        }

        Request::ListDatabases => Ok(()),
        Request::CreateDatabase { .. } | Request::DropDatabase { .. } => {
            if principal.allows_admin_database() {
                Ok(())
            } else {
                Err(ApiError::forbidden())
            }
        }
        Request::GetQuota => Ok(()),
        Request::SetQuota { .. } => {
            if principal.allows_database_admin(database) {
                Ok(())
            } else {
                Err(ApiError::forbidden())
            }
        }
        Request::Sync | Request::MapInfo | Request::ResizeMap { .. } => {
            if principal.allows_database_admin(database) {
                Ok(())
            } else {
                Err(ApiError::forbidden())
            }
        }

        // The cursor registry verifies ownership. `get_more`/`close_cursor`
        // deliberately carry no collection name; the cursor stores it.
        Request::GetMore { .. } | Request::CloseCursor { .. } => Ok(()),
        Request::ListCollections | Request::DatabaseStats => Ok(()),
        Request::Batch { ops } => {
            for op in ops {
                authorize_request(principal, op, database)?;
            }
            Ok(())
        }
        Request::WriteBatch { ops, .. } => {
            for op in ops {
                authorize_write_op(principal, op, database)?;
            }
            Ok(())
        }
    }
}

pub fn allow_collection(
    principal: &Principal,
    action: Action,
    database: &str,
    coll: &str,
    op: &'static str,
) -> Result<(), ApiError> {
    allow(principal, action, database, coll, op)
}

pub fn authorize_write_op(
    principal: &Principal,
    op: &WriteOp,
    database: &str,
) -> Result<(), ApiError> {
    let coll = match op {
        WriteOp::Insert { coll, .. }
        | WriteOp::InsertMany { coll, .. }
        | WriteOp::Update { coll, .. }
        | WriteOp::Delete { coll, .. } => coll,
    };
    allow(principal, Action::Write, database, coll, op.op_name())
}

fn allow(
    principal: &Principal,
    action: Action,
    database: &str,
    coll: &str,
    op: &'static str,
) -> Result<(), ApiError> {
    if principal.allows(action, database, coll) {
        Ok(())
    } else {
        tracing::warn!(
            principal = principal.name(),
            op,
            database,
            coll,
            "authorization denied"
        );
        Err(forbidden_scope(
            principal.name(),
            action,
            database,
            coll,
            op,
        ))
    }
}

/// Typed denial that names the collection, the operation and the scope the
/// principal is missing. It never names a shard count or a shard id: scopes are
/// per collection, so a sharded collection and a single one produce byte-equal
/// errors for the same denied request.
fn forbidden_scope(
    principal: &str,
    action: Action,
    database: &str,
    coll: &str,
    op: &'static str,
) -> ApiError {
    let action = action_name(action);
    let resource = if database == "default" {
        coll.to_string()
    } else {
        format!("{database}/{coll}")
    };
    let required = format!("{action}:{resource}");
    ApiError::new(
        "forbidden",
        format!(
            "principal `{principal}` is not allowed to perform `{op}` on `{resource}`: missing `{required}` scope"
        ),
    )
    .with_details(serde_json::json!({
        "operation": op,
        "action": action,
        "database": database,
        "collection": coll,
        "required_scope": required,
    }))
}

fn action_name(action: Action) -> &'static str {
    match action {
        Action::Read => "read",
        Action::Write => "write",
        Action::Consume => "consume",
        Action::AdminCollection => "admin",
        Action::AdminDatabase => "admin",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nonodb_core::cypher::CypherOptions;
    use serde_json::json;

    fn principal(scopes: &[&str]) -> Principal {
        let scopes: Vec<String> = scopes.iter().map(|s| s.to_string()).collect();
        Principal::new("test", &scopes).unwrap()
    }

    fn insert(coll: &str) -> Request {
        Request::Insert {
            coll: coll.into(),
            doc: json!({"x": 1}),
            durability: None,
        }
    }

    #[test]
    fn collection_scopes_are_enforced() {
        let app = principal(&["read:orders", "write:orders", "admin:db"]);
        assert!(authorize_request(&app, &insert("orders"), "default").is_ok());
        assert!(authorize_request(&app, &insert("customers"), "default").is_err());
        assert!(authorize_request(
            &app,
            &Request::Find {
                coll: "orders".into(),
                filter: json!({}),
                projection: None,
                sort: vec![],
                skip: 0,
                limit: None,
                comment: None,
                max_time_ms: None,
                hint: None,
            },
            "default"
        )
        .is_ok());
        assert!(authorize_request(
            &app,
            &Request::Find {
                coll: "customers".into(),
                filter: json!({}),
                projection: None,
                sort: vec![],
                skip: 0,
                limit: None,
                comment: None,
                max_time_ms: None,
                hint: None,
            },
            "default"
        )
        .is_err());
        assert!(authorize_request(&app, &Request::MapInfo, "default").is_ok());
    }

    #[test]
    fn cypher_uses_read_scope() {
        let reader = principal(&["read:orders"]);
        let ok = Request::Cypher {
            coll: "orders".into(),
            options: CypherOptions {
                query: "MATCH (n) RETURN n".into(),
                params: json!({}),
                max_rows: 10,
                max_operations: 100,
                timeout_ms: None,
                max_depth: 4,
                max_memory_bytes: 64 * 1024 * 1024,
                gds_max_nodes: 100_000,
                gds_max_edges: 1_000_000,
                gds_max_memory_bytes: 256 * 1024 * 1024,
                gds_timeout_ms: None,
            },
        };
        assert!(authorize_request(&reader, &ok, "default").is_ok());
        let denied = Request::Cypher {
            coll: "customers".into(),
            options: CypherOptions {
                query: "MATCH (n) RETURN n".into(),
                params: json!({}),
                max_rows: 10,
                max_operations: 100,
                timeout_ms: None,
                max_depth: 4,
                max_memory_bytes: 64 * 1024 * 1024,
                gds_max_nodes: 100_000,
                gds_max_edges: 1_000_000,
                gds_max_memory_bytes: 256 * 1024 * 1024,
                gds_timeout_ms: None,
            },
        };
        assert!(authorize_request(&reader, &denied, "default").is_err());
    }

    #[test]
    fn write_batch_is_checked_per_operation() {
        let app = principal(&["write:orders"]);
        let ok = Request::WriteBatch {
            durability: None,
            request_id: None,
            ops: vec![WriteOp::Insert {
                coll: "orders".into(),
                doc: json!({"x": 1}),
            }],
        };
        assert!(authorize_request(&app, &ok, "default").is_ok());
        let mixed = Request::WriteBatch {
            durability: None,
            request_id: None,
            ops: vec![
                WriteOp::Insert {
                    coll: "orders".into(),
                    doc: json!({"x": 1}),
                },
                WriteOp::Insert {
                    coll: "customers".into(),
                    doc: json!({"x": 1}),
                },
            ],
        };
        assert!(authorize_request(&app, &mixed, "default").is_err());
    }

    #[test]
    fn admin_collection_is_separate_from_write() {
        let writer = principal(&["write:orders"]);
        let index = Request::CreateIndex {
            coll: "orders".into(),
            field: Some("x".into()),
            fields: None,
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: vec![],
            geo: false,
        };
        assert!(authorize_request(&writer, &index, "default").is_err());
        let admin = principal(&["admin:orders"]);
        assert!(authorize_request(&admin, &index, "default").is_ok());
        assert!(authorize_request(&admin, &Request::MapInfo, "default").is_err());
    }

    #[test]
    fn sql_uses_read_scope_from_the_query() {
        let reader = principal(&["read:orders"]);
        let ok = Request::Sql {
            query: "SELECT * FROM orders WHERE id = $1".into(),
            params: vec![json!(1)],
            durability: None,
        };
        assert!(authorize_request(&reader, &ok, "default").is_ok());

        let denied = Request::Sql {
            query: "SELECT * FROM customers".into(),
            params: vec![],
            durability: None,
        };
        assert!(authorize_request(&reader, &denied, "default").is_err());

        let write = Request::Sql {
            query: "INSERT INTO orders (id) VALUES ($1)".into(),
            params: vec![json!(1)],
            durability: None,
        };
        assert!(authorize_request(&principal(&["write:orders"]), &write, "default").is_ok());
        assert!(authorize_request(&reader, &write, "default").is_err());
        let update = Request::Sql {
            query: "UPDATE orders SET id = $1 WHERE id = $2".into(),
            params: vec![json!(2), json!(1)],
            durability: None,
        };
        assert!(authorize_request(&principal(&["write:orders"]), &update, "default").is_ok());
        assert!(authorize_request(&reader, &update, "default").is_err());

        let explain = Request::ExplainSql {
            query: "SELECT * FROM orders".into(),
            params: vec![],
        };
        assert!(authorize_request(&reader, &explain, "default").is_ok());
        let explain_denied = Request::ExplainSql {
            query: "SELECT * FROM customers".into(),
            params: vec![],
        };
        assert!(authorize_request(&reader, &explain_denied, "default").is_err());

        let delete = Request::Sql {
            query: "DELETE FROM orders WHERE id = $1".into(),
            params: vec![json!(1)],
            durability: None,
        };
        assert!(authorize_request(&principal(&["write:orders"]), &delete, "default").is_ok());
        assert!(authorize_request(&reader, &delete, "default").is_err());

        let bad = Request::Sql {
            query: "CREATE TABLE orders (id INT)".into(),
            params: vec![],
            durability: None,
        };
        let err = authorize_request(&reader, &bad, "default").unwrap_err();
        assert_eq!(err.code, "invalid_sql");
    }

    #[test]
    fn wildcard_scopes_work() {
        let all = principal(&["*:*"]);
        assert!(authorize_request(&all, &insert("anything"), "default").is_ok());
        assert!(authorize_request(&all, &Request::MapInfo, "default").is_ok());
        let reader = principal(&["read:*"]);
        assert!(authorize_request(&reader, &insert("anything"), "default").is_err());
        assert!(authorize_request(
            &reader,
            &Request::Find {
                coll: "anything".into(),
                filter: json!({}),
                projection: None,
                sort: vec![],
                skip: 0,
                limit: None,
                comment: None,
                max_time_ms: None,
                hint: None,
            },
            "default"
        )
        .is_ok());
    }

    #[test]
    fn database_qualified_scopes_are_enforced() {
        let app = principal(&["read:app1/orders", "write:app1/orders", "admin:app2/*"]);
        assert!(authorize_request(&app, &insert("orders"), "app1").is_ok());
        assert!(authorize_request(&app, &insert("orders"), "app2").is_err());
        assert!(authorize_request(&app, &insert("customers"), "app1").is_err());
        let index = Request::CreateIndex {
            coll: "anything".into(),
            field: Some("x".into()),
            fields: None,
            unique: false,
            sparse: false,
            partial_filter_expression: None,
            include: vec![],
            geo: false,
        };
        assert!(authorize_request(&app, &index, "app2").is_ok());
        assert!(authorize_request(&app, &index, "app1").is_err());
        assert!(authorize_request(&app, &Request::MapInfo, "app2").is_ok());
        assert!(authorize_request(&app, &Request::MapInfo, "app1").is_err());
        assert!(authorize_request(&app, &Request::ResizeMap { size: 4096 }, "app2").is_ok());
        assert!(authorize_request(&app, &Request::Sync, "app2").is_ok());
        assert!(authorize_request(&app, &Request::ListWebhooks, "app2").is_ok());
        assert!(authorize_request(&app, &Request::ListWebhooks, "app1").is_err());
        assert!(authorize_request(
            &app,
            &Request::CreateDatabase {
                name: "newdb".into(),
            },
            "app2"
        )
        .is_err());
        assert!(authorize_request(
            &app,
            &Request::DropDatabase {
                name: "app2".into(),
            },
            "app2"
        )
        .is_err());
        let legacy = principal(&["read:orders"]);
        assert!(authorize_request(&legacy, &insert("orders"), "app1").is_err());
        // Group consumption needs `consume`: a plain reader may tail a stream
        // but must not claim or acknowledge batches.
        let reader = principal(&["read:orders"]);
        let claim = Request::ClaimStreamGroup {
            coll: "orders".into(),
            group: "workers".into(),
            member: "w1".into(),
            lease_ms: None,
            limit: None,
        };
        assert!(authorize_request(&reader, &claim, "app1").is_err());
        // Group mode without an explicit `mode` field is still consumption.
        let implicit_group_watch = Request::Watch {
            coll: "orders".into(),
            after: None,
            limit: None,
            timeout_ms: None,
            types: None,
            filter: None,
            projection: None,
            heartbeat_ms: None,
            overlap_ms: None,
            threshold: None,
            mode: None,
            group: Some("workers".into()),
            member: None,
            lease_ms: None,
            ops: None,
            count: None,
            once: None,
            event_type: None,
            name: None,
        };
        assert!(authorize_request(&reader, &implicit_group_watch, "app1").is_err());
        let consumer = principal(&["consume:orders"]);
        assert!(authorize_request(&consumer, &implicit_group_watch, "app1").is_ok());
        assert!(authorize_request(&consumer, &claim, "app1").is_ok());
        let commit = Request::CommitStreamGroup {
            coll: "orders".into(),
            group: "workers".into(),
            seq: 3,
            lease_id: None,
        };
        assert!(authorize_request(&reader, &commit, "app1").is_err());
        assert!(authorize_request(&consumer, &commit, "app1").is_ok());
        // Group administration is still admin-only.
        let create = Request::CreateStreamGroup {
            coll: "orders".into(),
            group: "workers".into(),
            start: nonodb_core::streams::StartAt::Latest,
            max_attempts: None,
        };
        assert!(authorize_request(&consumer, &create, "app1").is_err());
        let group_admin = principal(&["admin:app1/orders"]);
        assert!(authorize_request(&group_admin, &create, "app1").is_ok());
        assert!(authorize_request(
            &legacy,
            &Request::Find {
                coll: "orders".into(),
                filter: json!({}),
                projection: None,
                sort: vec![],
                skip: 0,
                limit: None,
                comment: None,
                max_time_ms: None,
                hint: None,
            },
            "app1"
        )
        .is_ok());
    }
}
