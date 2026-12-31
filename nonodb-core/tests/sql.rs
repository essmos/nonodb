use nonodb_core::{sql, Store};
use serde_json::{json, Value};
use tempfile::TempDir;

fn fixture() -> (TempDir, Store) {
    let dir = TempDir::new().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let c = store.collection("users").unwrap();
    for doc in [
        json!({"_id": "a", "name": "Ada", "age": 36, "city": "London", "team": "core", "score": 10}),
        json!({"_id": "b", "name": "Grace", "age": 31, "city": "New York", "team": "core", "score": 20}),
        json!({"_id": "c", "name": "Linus", "age": 25, "city": "Helsinki", "team": "kernel", "score": 30}),
        json!({"_id": "d", "name": "Margaret", "age": 28, "city": "New York", "team": "kernel", "score": 40}),
        json!({"_id": "e", "name": "Noor", "age": 36, "city": null, "team": "core"}),
    ] {
        c.insert_one(doc).unwrap();
    }
    (dir, store)
}

#[test]
fn select_projects_columns_and_excludes_id() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let rows = sql::execute(
        &c,
        "SELECT name, age FROM users WHERE age >= 31 ORDER BY age DESC",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"age": 36, "name": "Ada"}),
            json!({"age": 36, "name": "Noor"}),
            json!({"age": 31, "name": "Grace"}),
        ]
    );
}

#[test]
fn select_star_supports_where_order_limit_offset() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let rows = sql::execute(
        &c,
        "SELECT * FROM users WHERE team = 'core' ORDER BY score DESC LIMIT 1 OFFSET 1",
        &[],
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    // Existing SQL sort semantics follow the core sorting order: missing/null
    // values sort first ascending, so the descending order is b, a, then e.
    assert_eq!(rows[0]["_id"], "a");
}

#[test]
fn aliases_table_alias_and_parameters_work() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let rows = sql::execute(
        &c,
        "SELECT u.name AS person, u.age FROM users AS u WHERE u.city = $1 AND u.age > ? ORDER BY person",
        &[json!("New York"), json!(29)],
    )
    .unwrap();
    assert_eq!(rows, vec![json!({"person": "Grace", "age": 31})]);
}

#[test]
fn in_between_is_null_and_like_predicates_work() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();

    let rows = sql::execute(
        &c,
        "SELECT name FROM users WHERE age BETWEEN 26 AND 36 AND city IN ('London', 'New York')",
        &[],
    )
    .unwrap();
    assert_eq!(rows.len(), 3);

    let rows = sql::execute(&c, "SELECT name FROM users WHERE city IS NULL", &[]).unwrap();
    assert_eq!(rows, vec![json!({"name": "Noor"})]);

    let rows = sql::execute(&c, "SELECT name FROM users WHERE name LIKE 'M%'", &[]).unwrap();
    assert_eq!(rows, vec![json!({"name": "Margaret"})]);

    let rows = sql::execute(
        &c,
        "SELECT name FROM users WHERE name NOT LIKE '%a%' ORDER BY name",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![json!({"name": "Linus"}), json!({"name": "Noor"})]
    );
}

#[test]
fn aggregate_without_group_returns_one_row() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let rows = sql::execute(
        &c,
        "SELECT COUNT(*) AS n, SUM(score) AS total, AVG(score) AS avg_score, MIN(age) AS youngest, MAX(age) AS oldest FROM users",
        &[],
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["n"], 5);
    assert_eq!(rows[0]["total"], 100.0);
    assert_eq!(rows[0]["avg_score"], 25.0);
    assert_eq!(rows[0]["youngest"], 25);
    assert_eq!(rows[0]["oldest"], 36);
}

#[test]
fn group_by_aggregates_and_orders() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let rows = sql::execute(
        &c,
        "SELECT team, COUNT(*) AS n, SUM(score) AS total FROM users GROUP BY team ORDER BY total DESC",
        &[],
    )
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], json!({"team": "kernel", "n": 2, "total": 70}));
    assert_eq!(rows[1], json!({"team": "core", "n": 3, "total": 30}));
}

#[test]
fn invalid_sql_is_reported() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let err = sql::execute(&c, "DELETE FROM users", &[]).unwrap_err();
    assert!(err.to_string().contains("invalid SQL"), "{err}");
    let err = sql::execute(&c, "SELECT name FROM users WHERE", &[]).unwrap_err();
    assert!(err.to_string().contains("invalid SQL"), "{err}");
    let err = sql::execute(&c, "SELECT name FROM users WHERE age = $2", &[json!(1)]).unwrap_err();
    assert!(err.to_string().contains("missing SQL parameter"), "{err}");
}

#[test]
fn collection_name_can_be_extracted_for_authz() {
    assert_eq!(
        sql::collection_name("SELECT name FROM users WHERE age > ?").unwrap(),
        "users"
    );
    assert!(sql::collection_name("not sql").is_err());
    assert_eq!(
        sql::referenced_collections("SELECT u.name FROM users u JOIN teams t ON u.team = t._id")
            .unwrap(),
        vec!["users".to_string(), "teams".to_string()]
    );
    assert_eq!(
        sql::referenced_collections("SELECT * FROM users").unwrap(),
        vec!["users".to_string()]
    );
}

#[test]
fn unicode_strings_and_standalone_offset_work() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    c.insert_one(json!({"_id": "u", "name": "Zażółć gęślą jaźń", "age": 20}))
        .unwrap();
    let rows = sql::execute(
        &c,
        "SELECT name FROM users WHERE name = 'Zażółć gęślą jaźń'",
        &[],
    )
    .unwrap();
    assert_eq!(rows, vec![json!({"name": "Zażółć gęślą jaźń"})]);

    let rows = sql::execute(&c, "SELECT name FROM users ORDER BY name OFFSET 1", &[]).unwrap();
    assert_eq!(rows.len(), 5);
}

#[test]
fn id_can_be_renamed_without_leaking_id() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let rows = sql::execute(
        &c,
        "SELECT _id AS id, name AS n FROM users WHERE name = 'Ada'",
        &[],
    )
    .unwrap();
    assert_eq!(rows, vec![json!({"id": "a", "n": "Ada"})]);
}

#[test]
fn distinct_projects_and_deduplicates() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let rows = sql::execute(&c, "SELECT DISTINCT team FROM users ORDER BY team", &[]).unwrap();
    assert_eq!(
        rows,
        vec![json!({"team": "core"}), json!({"team": "kernel"})]
    );

    let rows = sql::execute(
        &c,
        "SELECT DISTINCT lower(city) AS city FROM users WHERE city IS NOT NULL ORDER BY city",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"city": "helsinki"}),
            json!({"city": "london"}),
            json!({"city": "new york"}),
        ]
    );
}

#[test]
fn having_filters_groups_and_can_reference_unselected_aggregates() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let rows = sql::execute(
        &c,
        "SELECT team, COUNT(*) AS n FROM users GROUP BY team HAVING COUNT(*) > 2",
        &[],
    )
    .unwrap();
    assert_eq!(rows, vec![json!({"team": "core", "n": 3})]);

    let rows = sql::execute(
        &c,
        "SELECT name AS person, team AS squad, COUNT(*) AS n FROM users GROUP BY name, team \
         HAVING n >= 1 AND squad = 'core' ORDER BY person",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"person": "Ada", "squad": "core", "n": 1}),
            json!({"person": "Grace", "squad": "core", "n": 1}),
            json!({"person": "Noor", "squad": "core", "n": 1}),
        ]
    );

    let rows = sql::execute(
        &c,
        "SELECT team FROM users GROUP BY team HAVING SUM(score) >= 50 ORDER BY team",
        &[],
    )
    .unwrap();
    assert_eq!(rows, vec![json!({"team": "kernel"})]);
}

#[test]
fn case_functions_and_arithmetic_work() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let rows = sql::execute(
        &c,
        "SELECT name, age + 1 AS next_age, upper(name) AS shout, length(name) AS n, \
         coalesce(city, 'unknown') AS city FROM users WHERE name = 'Ada'",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![json!({
            "name": "Ada",
            "next_age": 37,
            "shout": "ADA",
            "n": 3,
            "city": "London"
        })]
    );

    let rows = sql::execute(
        &c,
        "SELECT CASE WHEN age >= 35 THEN 'senior' WHEN age >= 30 THEN 'mid' ELSE 'junior' END AS band \
         FROM users WHERE name = 'Ada'",
        &[],
    )
    .unwrap();
    assert_eq!(rows, vec![json!({"band": "senior"})]);

    let rows = sql::execute(
        &c,
        "SELECT substr(name, 1, 2) AS prefix, name || '!' AS bang, nullif(age, 36) AS maybe, \
         NOT (age >= 40) AS young FROM users WHERE name = 'Ada'",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![json!({"prefix": "da", "bang": "Ada!", "maybe": null, "young": true})]
    );
}

#[test]
fn explain_uses_find_for_simple_selects_and_pipeline_for_groups() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    c.create_index("age", false).unwrap();

    let plan = sql::explain(&c, "SELECT name FROM users WHERE age > 30 LIMIT 2", &[]).unwrap();
    assert_eq!(plan["access_path"], "index_scan", "{plan}");
    assert_eq!(plan["index_used"], true, "{plan}");
    assert_eq!(plan["index"]["fields"], json!(["age"]), "{plan}");

    let plan = sql::explain(
        &c,
        "SELECT team, COUNT(*) AS n FROM users GROUP BY team HAVING COUNT(*) > 1",
        &[],
    )
    .unwrap();
    assert_eq!(plan["access_path"], "aggregation_group", "{plan}");
    assert_eq!(plan["has_having"], true, "{plan}");
    assert!(plan["pipeline"].as_array().is_some_and(|p| !p.is_empty()));
}

#[test]
fn distinct_can_combine_with_group_by_and_having() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();

    let rows = sql::execute(
        &c,
        "SELECT DISTINCT team, COUNT(*) AS n FROM users GROUP BY team HAVING COUNT(*) > 2",
        &[],
    )
    .unwrap();
    assert_eq!(rows, vec![json!({"team": "core", "n": 3})]);

    let rows = sql::execute(
        &c,
        "SELECT DISTINCT team FROM users GROUP BY team HAVING COUNT(*) >= 2 ORDER BY team",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![json!({"team": "core"}), json!({"team": "kernel"})]
    );

    let rows = sql::execute(&c, "SELECT DISTINCT * FROM users WHERE team = 'core'", &[]).unwrap();
    assert_eq!(rows.len(), 3);
}

#[test]
fn insert_and_update_statements_write_documents() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();

    let insert = sql::PreparedSql::parse(
        "INSERT INTO users (name, age, team, profile.score) \
         VALUES ('New', 20, 'ops', 5), ('Other', ?, 'ops', 7)",
    )
    .unwrap();
    assert!(!insert.is_read_only());
    let mut wtxn = store.write_txn().unwrap();
    let out = insert.execute_write(&c, &mut wtxn, &[json!(30)]).unwrap();
    wtxn.commit().unwrap();
    assert_eq!(out["inserted"], 2);
    assert_eq!(out["inserted_ids"].as_array().unwrap().len(), 2);

    let rows = sql::execute(
        &c,
        "SELECT name, age, profile.score AS score FROM users WHERE team = 'ops' ORDER BY name",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"name": "New", "age": 20, "score": 5}),
            json!({"name": "Other", "age": 30, "score": 7}),
        ]
    );

    let update = sql::PreparedSql::parse(
        "UPDATE users AS u SET u.age = $1, u.profile.score = $2 WHERE u.team = $3",
    )
    .unwrap();
    assert!(!update.is_read_only());
    let mut wtxn = store.write_txn().unwrap();
    let out = update
        .execute_write(&c, &mut wtxn, &[json!(40), json!(9), json!("ops")])
        .unwrap();
    wtxn.commit().unwrap();
    assert_eq!(out["matched"], 2);
    assert_eq!(out["modified"], 2);

    let rows = sql::execute(
        &c,
        "SELECT name, age, profile.score AS score FROM users WHERE team = 'ops' ORDER BY name",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"name": "New", "age": 40, "score": 9}),
            json!({"name": "Other", "age": 40, "score": 9}),
        ]
    );

    let err = sql::execute(&c, "UPDATE users SET age = 1", &[]).unwrap_err();
    assert!(err.to_string().contains("not a SELECT"), "{err}");
}

#[test]
fn sql_statement_access_distinguishes_reads_and_writes() {
    assert!(sql::is_read_only("SELECT * FROM users").unwrap());
    assert!(!sql::is_read_only("INSERT INTO users (name) VALUES ('Ada')").unwrap());
    assert!(!sql::is_read_only("UPDATE users SET name = 'Ada'").unwrap());
    assert_eq!(
        sql::statement_access("UPDATE users SET name = 'Ada'").unwrap(),
        ("users".to_string(), false)
    );
    assert!(sql::explain(
        &Store::open(TempDir::new().unwrap().path())
            .unwrap()
            .collection("users")
            .unwrap(),
        "INSERT INTO users (name) VALUES ('Ada')",
        &[]
    )
    .is_err());
}

#[test]
fn delete_statement_removes_matching_documents() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let stmt = sql::PreparedSql::parse("DELETE FROM users AS u WHERE u.team = $1").unwrap();
    assert!(!stmt.is_read_only());
    assert_eq!(stmt.kind(), sql::SqlKind::Delete);
    let mut wtxn = store.write_txn().unwrap();
    let out = stmt
        .execute_write(&c, &mut wtxn, &[json!("kernel")])
        .unwrap();
    wtxn.commit().unwrap();
    assert_eq!(out["deleted"], 2);
    let rows = sql::execute(&c, "SELECT name FROM users ORDER BY name", &[]).unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"name": "Ada"}),
            json!({"name": "Grace"}),
            json!({"name": "Noor"}),
        ]
    );
}

#[test]
fn update_set_supports_document_expressions() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let stmt = sql::PreparedSql::parse(
        "UPDATE users SET age = age + 1, score = COALESCE(score, 0) + $1 \
         WHERE team = $2",
    )
    .unwrap();
    let mut wtxn = store.write_txn().unwrap();
    let out = stmt
        .execute_write(&c, &mut wtxn, &[json!(5), json!("core")])
        .unwrap();
    wtxn.commit().unwrap();
    assert_eq!(out["matched"], 3);
    assert_eq!(out["modified"], 3);
    let rows = sql::execute(
        &c,
        "SELECT name, age, COALESCE(score, 0) AS score FROM users \
         WHERE team = 'core' ORDER BY name",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"name": "Ada", "age": 37, "score": 15}),
            json!({"name": "Grace", "age": 32, "score": 25}),
            json!({"name": "Noor", "age": 37, "score": 5}),
        ]
    );
}

#[test]
fn count_distinct_aggregate_works() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let rows = sql::execute(
        &c,
        "SELECT COUNT(DISTINCT team) AS teams, COUNT(DISTINCT city) AS cities FROM users",
        &[],
    )
    .unwrap();
    assert_eq!(rows, vec![json!({"teams": 2, "cities": 3})]);

    let rows = sql::execute(
        &c,
        "SELECT team, COUNT(DISTINCT city) AS cities FROM users \
         GROUP BY team ORDER BY team",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"team": "core", "cities": 2}),
            json!({"team": "kernel", "cities": 2}),
        ]
    );

    let rows = sql::execute(
        &c,
        "SELECT COUNT(DISTINCT score) AS n, SUM(DISTINCT score) AS total,          AVG(DISTINCT score) AS average, MIN(DISTINCT score) AS smallest,          MAX(DISTINCT score) AS largest FROM users",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![json!({
            "n": 4,
            "total": 100.0,
            "average": 25.0,
            "smallest": 10,
            "largest": 40,
        })]
    );
}

#[test]
fn distinct_aggregates_remove_duplicate_values() {
    let (_dir, store) = fixture();
    let c = store.collection("ratings").unwrap();
    for (id, score) in [
        ("a", 10),
        ("b", 10),
        ("c", 20),
        ("d", 20),
        ("e", 30),
        ("f", 30),
    ] {
        c.insert_one(json!({"_id": id, "score": score, "team": "core"}))
            .unwrap();
    }
    let rows = sql::execute(
        &c,
        "SELECT COUNT(DISTINCT score) AS n, SUM(DISTINCT score) AS total,          AVG(DISTINCT score) AS average, MIN(DISTINCT score) AS smallest,          MAX(DISTINCT score) AS largest FROM ratings",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![json!({
            "n": 3,
            "total": 60.0,
            "average": 20.0,
            "smallest": 10,
            "largest": 30,
        })]
    );
}

#[test]
fn returning_projects_inserted_updated_and_deleted_rows() {
    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();

    let insert = sql::PreparedSql::parse(
        "INSERT INTO users (name, age, team) VALUES ('Ret', 20, 'ops'), ('Ret2', 21, 'ops')          RETURNING name, age, team",
    )
    .unwrap();
    let mut wtxn = store.write_txn().unwrap();
    let out = insert.execute_write(&c, &mut wtxn, &[]).unwrap();
    wtxn.commit().unwrap();
    assert_eq!(
        out["returned"],
        json!([
            {"name": "Ret", "age": 20, "team": "ops"},
            {"name": "Ret2", "age": 21, "team": "ops"},
        ])
    );

    let update = sql::PreparedSql::parse(
        "UPDATE users SET age = 30 WHERE team = 'ops' RETURNING name, age AS years",
    )
    .unwrap();
    let mut wtxn = store.write_txn().unwrap();
    let out = update.execute_write(&c, &mut wtxn, &[]).unwrap();
    wtxn.commit().unwrap();
    let mut returned = out["returned"].as_array().unwrap().clone();
    returned.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    assert_eq!(
        returned,
        vec![
            json!({"name": "Ret", "years": 30}),
            json!({"name": "Ret2", "years": 30}),
        ]
    );

    let update = sql::PreparedSql::parse(
        "UPDATE users SET age = age + 1 WHERE name = 'Ret' RETURNING name, age",
    )
    .unwrap();
    let mut wtxn = store.write_txn().unwrap();
    let out = update.execute_write(&c, &mut wtxn, &[]).unwrap();
    wtxn.commit().unwrap();
    assert_eq!(out["returned"], json!([{"name": "Ret", "age": 31}]));

    let delete =
        sql::PreparedSql::parse("DELETE FROM users WHERE name = 'Ret2' RETURNING name, age")
            .unwrap();
    let mut wtxn = store.write_txn().unwrap();
    let out = delete.execute_write(&c, &mut wtxn, &[]).unwrap();
    wtxn.commit().unwrap();
    assert_eq!(out["deleted"], 1);
    assert_eq!(out["returned"], json!([{"name": "Ret2", "age": 30}]));

    let err = sql::PreparedSql::parse("INSERT INTO users (name) VALUES ('x') RETURNING COUNT(*)")
        .unwrap_err();
    assert!(err.to_string().contains("aggregate"), "{err}");
    let err = sql::PreparedSql::parse("UPDATE users SET age = 1 RETURNING *, name").unwrap_err();
    assert!(err.to_string().contains("only item"), "{err}");
}

#[test]
fn join_inner_left_filters_grouping_and_explain() {
    let (_dir, store) = fixture();
    let users = store.collection("users").unwrap();
    let teams = store
        .create_collection("teams", nonodb_core::CollectionProfile::Standard)
        .unwrap();
    for doc in [
        json!({"_id": "core", "budget": 100}),
        json!({"_id": "kernel", "budget": 50}),
        json!({"_id": "extra", "budget": 200}),
    ] {
        teams.insert_one(doc).unwrap();
    }

    let rows = sql::execute(
        &users,
        "SELECT u.name AS name, t.budget AS budget FROM users AS u JOIN teams AS t ON u.team = t._id WHERE t.budget >= 100 ORDER BY name",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"name": "Ada", "budget": 100}),
            json!({"name": "Grace", "budget": 100}),
            json!({"name": "Noor", "budget": 100}),
        ]
    );

    let grouped = sql::execute(
        &users,
        "SELECT t.budget AS budget, COUNT(*) AS n FROM users u JOIN teams t ON u.team = t._id GROUP BY t.budget ORDER BY budget",
        &[],
    )
    .unwrap();
    assert_eq!(
        grouped,
        vec![
            json!({"budget": 50, "n": 2}),
            json!({"budget": 100, "n": 3})
        ]
    );

    let left = sql::execute(
        &users,
        "SELECT u._id AS id, t.budget AS budget FROM users u LEFT JOIN teams t ON u.team = t._id ORDER BY id",
        &[],
    )
    .unwrap();
    assert_eq!(left.len(), 5);
    assert_eq!(left[0]["budget"], json!(100));

    let plan = sql::PreparedSql::parse(
        "SELECT u.name AS name, t.budget AS budget FROM users u JOIN teams t ON u.team = t._id",
    )
    .unwrap()
    .explain(&users, &[])
    .unwrap();
    assert_eq!(plan["access_path"], "aggregation_join");
    assert_eq!(plan["join"]["type"], "lookup");
    assert_eq!(plan["join"]["kind"], "inner");
    assert_eq!(plan["join"]["local_field"], "team");
    assert_eq!(plan["join"]["foreign_field"], "_id");
    assert!(plan["pipeline"]
        .as_array()
        .unwrap()
        .iter()
        .any(|stage| stage.get("$lookup").is_some()));
}

#[test]
fn sql_update_and_delete_handle_object_id_documents_with_events_and_returning() {
    use nonodb_core::events::EventConfig;

    let (_dir, store) = fixture();
    let c = store.collection("users").unwrap();
    let oid = json!({"$oid": "64b64c000000000000000055"});
    c.insert_one(json!({"_id": oid.clone(), "name": "Object", "age": 1, "team": "oid"}))
        .unwrap();
    store
        .set_collection_events(
            "users",
            &EventConfig {
                enabled: true,
                ..EventConfig::default()
            },
        )
        .unwrap();

    let update =
        sql::PreparedSql::parse("UPDATE users SET age = ? WHERE _id = ? RETURNING _id, name, age")
            .unwrap();
    let mut wtxn = store.write_txn().unwrap();
    let out = update
        .execute_write(&c, &mut wtxn, &[json!(42), oid.clone()])
        .unwrap();
    wtxn.commit().unwrap();
    assert_eq!(out["matched"], json!(1));
    assert_eq!(out["modified"], json!(1));
    assert_eq!(
        out["returned"],
        json!([{"_id": oid, "name": "Object", "age": 42}])
    );

    // An update that reads the document also works with ObjectId `_id`.
    let update_expr =
        sql::PreparedSql::parse("UPDATE users SET age = age + 1 WHERE team = 'oid' RETURNING age")
            .unwrap();
    let mut wtxn = store.write_txn().unwrap();
    let out = update_expr.execute_write(&c, &mut wtxn, &[]).unwrap();
    wtxn.commit().unwrap();
    assert_eq!(out["returned"], json!([{"age": 43}]));

    let delete =
        sql::PreparedSql::parse("DELETE FROM users WHERE _id = ? RETURNING _id, age").unwrap();
    let mut wtxn = store.write_txn().unwrap();
    let out = delete
        .execute_write(&c, &mut wtxn, std::slice::from_ref(&oid))
        .unwrap();
    wtxn.commit().unwrap();
    assert_eq!(out["deleted"], json!(1));
    assert_eq!(out["returned"], json!([{"_id": oid, "age": 43}]));

    let events = store.collection("_events").unwrap();
    let mut events = events.find(&nonodb_core::FindQuery::default()).unwrap();
    events.sort_by(|a, b| {
        a["payload"]["op"]
            .as_str()
            .cmp(&b["payload"]["op"].as_str())
    });
    assert_eq!(events.len(), 3, "{events:?}");
    for event in &events {
        assert_eq!(event["doc_id"], oid, "{event}");
        assert_eq!(event["payload"]["before"]["_id"], oid, "{event}");
    }
}

#[test]
fn sharded_sql_update_and_delete_handle_object_id_with_events_and_returning() {
    use nonodb_core::events::EventConfig;
    use nonodb_core::shard::{ShardOptions, ShardedCollection};

    let root = tempfile::tempdir().unwrap();
    let docs = ShardedCollection::create(
        root.path(),
        "orders",
        ShardOptions {
            shards: 3,
            map_size: 32 * 1024 * 1024,
            ..Default::default()
        },
    )
    .unwrap();
    let oid = json!({"$oid": "64b64c000000000000000066"});
    docs.insert_one(json!({"_id": oid.clone(), "status": "new", "total": 5}))
        .unwrap();
    let mut docs = docs;
    docs.set_events(&EventConfig {
        enabled: true,
        ..EventConfig::default()
    })
    .unwrap();

    let update =
        sql::PreparedSql::parse("UPDATE orders SET status = ? WHERE _id = ? RETURNING _id, status")
            .unwrap();
    let out = update
        .execute_write_sharded(&docs, &[json!("paid"), oid.clone()])
        .unwrap();
    assert_eq!(out["matched"], json!(1));
    assert_eq!(out["modified"], json!(1));
    assert_eq!(out["returned"], json!([{"_id": oid, "status": "paid"}]));

    let delete =
        sql::PreparedSql::parse("DELETE FROM orders WHERE _id = ? RETURNING _id, status").unwrap();
    let out = delete
        .execute_write_sharded(&docs, std::slice::from_ref(&oid))
        .unwrap();
    assert_eq!(out["deleted"], json!(1));
    assert_eq!(out["returned"], json!([{"_id": oid, "status": "paid"}]));

    let events: Vec<Value> = docs
        .staged_events_all(1_000)
        .unwrap()
        .into_iter()
        .flat_map(|(_, events)| events)
        .collect();
    assert_eq!(events.len(), 2, "{events:?}");
    for event in &events {
        assert_eq!(event["doc_id"], oid, "{event}");
        assert_eq!(event["payload"]["coll"], json!("orders"), "{event}");
    }
}
