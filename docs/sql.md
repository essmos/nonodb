# SQL queries and writes

NonoDB supports a practical SQL subset over one collection:

- read-only `SELECT`, including one equality `JOIN`;
- one-collection `INSERT`;
- one-collection `UPDATE`;
- one-collection `DELETE`.

`UNION`/`UNION ALL`, `INTERSECT`, `EXCEPT`, common table expressions
(`WITH`), subqueries, `INSERT ... SELECT`, and `UPDATE ... FROM` are not
supported. They fail at parse time with `invalid_sql`; the statement is never
partially executed.

SQL is a translation layer on top of the normal storage paths, not a second
storage engine. `SELECT` uses the same filters, indexes, TTL handling, LMDB
snapshots, aggregation limits, and authorization as the JSON API. `INSERT` and
`UPDATE` run through the normal single writer and one LMDB write transaction, so
a statement is atomic and never bypasses indexes, TTL, history, or vault checks.

Use SQL for reporting jobs, BI tools, ad-hoc operators, and simple maintenance.
Use the JSON API for `find_and_modify`, upserts, pipeline updates, joins, and
features such as full-text, fuzzy, geo, and vector search.

Time-series collections are supported through the same paths: `SELECT` prunes
buckets by time and decodes only the needed range, `INSERT`/`UPDATE`/`DELETE`
go through the bucket writer (keeping the synthetic `_id` stable unless the time
or meta field changes), and `EXPLAIN` reports `index_scan` when a secondary
index is used. See [Time-series collections](timeseries.md). `$out` and
`$merge` write to time-series targets through the bucket writer.

## SELECT

```json
{
  "op": "sql",
  "query": "SELECT name, age FROM users WHERE age >= $1 ORDER BY age DESC LIMIT 10",
  "params": [18]
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {"name": "Ada", "age": 36},
      {"name": "Grace", "age": 31}
    ]
  }
}
```

`params` is optional and defaults to an empty array. Positional placeholders can
be `?` or `$1`-style; `$1` is the first parameter. Do not mix the two styles in
one statement.

## INSERT

```json
{
  "op": "sql",
  "query": "INSERT INTO users (name, age, team) VALUES ('Ada', $1, 'core'), ('Grace', 31, 'core')",
  "params": [36]
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {
        "inserted": 2,
        "inserted_ids": ["...", "..."]
      }
    ]
  }
}
```

`INSERT` requires a column list. Columns may be dotted paths such as
`profile.city`; missing intermediate objects are created. Values may be string,
number, boolean, `NULL`, or positional parameters. A multi-row `INSERT` is
atomic: if any row fails, the whole statement is rolled back.

`_id` may be supplied explicitly with a string value. If omitted, NonoDB
generates the normal UUID `_id`.

## UPDATE

```json
{
  "op": "sql",
  "query": "UPDATE users SET age = $1, active = TRUE WHERE team = $2",
  "params": [37, "core"]
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {
        "matched": 3,
        "modified": 3
      }
    ]
  }
}
```

`UPDATE` supports:

- dotted assignment paths, e.g. `SET profile.level = 9`;
- literal values, positional parameters, and document expressions such as
  `SET age = age + 1` or `SET name = LOWER(name)`;
- `WHERE` using the same conditions as `SELECT`;
- a table alias, e.g. `UPDATE users AS u SET u.age = $1 WHERE u.team = $2`.

`UPDATE` affects every matching document. Expressions are evaluated per
document; statements that do not reference document fields use the normal
single-statement update path. There is no `LIMIT` on `UPDATE` and no upsert.
Use the JSON API for those cases.

All assignments are applied in one writer transaction and `$set` semantics are
used. `matched` is the number of matching documents; `modified` is the number
whose stored value changed.

## DELETE

```json
{
  "op": "sql",
  "query": "DELETE FROM users WHERE age < $1",
  "params": [18]
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {
        "deleted": 3
      }
    ]
  }
}
```

`DELETE` supports the same `WHERE` conditions and optional table aliases as
`SELECT`/`UPDATE`. It deletes every matching document in one writer transaction.
There is no `LIMIT` or truncate shortcut.

### RETURNING

`INSERT`, `UPDATE`, and `DELETE` accept a `RETURNING` clause:

```sql
INSERT INTO users (name, age) VALUES ('Ada', 36), ('Grace', 31)
RETURNING _id, name, age;

UPDATE users SET age = age + 1 WHERE team = 'core'
RETURNING name, age AS next_age;

DELETE FROM users WHERE active = FALSE
RETURNING _id, name;
```

The list may contain `*`, field paths, scalar expressions, and aliases. `*` must
be the only item. Aggregate functions are not allowed in `RETURNING`.

`INSERT ... RETURNING` returns the inserted documents, `UPDATE ... RETURNING`
returns the updated documents, and `DELETE ... RETURNING` returns the documents
as they were before deletion. The write result gains a `returned` array next to
`inserted`/`inserted_ids`, `matched`/`modified`, or `deleted`:

```json
{
  "inserted": 1,
  "inserted_ids": ["..."],
  "returned": [{"_id": "...", "name": "Ada", "age": 36}]
}
```

Without `RETURNING`, write results keep their existing shape.

## Supported SELECT syntax

```sql
SELECT [DISTINCT] select_list
FROM collection [AS alias]
[ [INNER] JOIN collection [AS alias] ON alias.field = alias.field
| LEFT [OUTER] JOIN collection [AS alias] ON alias.field = alias.field ]
[WHERE condition]
[GROUP BY field [, field ...]]
[HAVING condition]
[ORDER BY field [ASC | DESC] [, ...]]
[LIMIT count [OFFSET offset]]
[OFFSET offset]
```

The `select_list` is either `*` or a comma-separated list of:

- a field path such as `name`, `address.city`, or `u.name`;
- an aggregate function: `COUNT(*)`, `COUNT(field)`, `SUM(field)`,
  `AVG(field)`, `MIN(field)`, `MAX(field)`, and the `DISTINCT` forms of
  `COUNT`, `SUM`, `AVG`, `MIN`, and `MAX`;
- a scalar expression (see below);
- an optional alias: `name AS person`, `COUNT(*) AS n`, `age + 1 AS next_age`.

The `FROM` table is a collection name. A table alias is optional and is
stripped from qualified field names (`u.name` becomes `name`).

### Joins

One `INNER JOIN` or `LEFT [OUTER] JOIN` is supported per statement. The `ON`
clause must be a single equality between one column of the `FROM` table and one
column of the joined table:

```sql
SELECT u.name, t.budget
FROM users AS u
JOIN teams AS t ON u.team = t._id
WHERE t.budget >= 100
ORDER BY u.name;

SELECT u.name, t.budget
FROM users u
LEFT JOIN teams t ON u.team = t._id;
```

Rules:

- Both sides of `ON` are field paths. Qualified references to the joined table
  use its alias (or collection name) and are rewritten internally. Unqualified
  fields refer to the `FROM` table.
- `INNER JOIN` drops main rows without a match. `LEFT JOIN` keeps them and
  returns `NULL` for the joined columns, matching SQL semantics.
- `WHERE` predicates that only touch the `FROM` table are applied before the
  join (so a sharded plan can still route on `_id`). Predicates that reference
  the joined table are applied after the join.
- `SELECT *` is not supported with `JOIN`; list the columns explicitly. Use an
  alias when both tables expose the same column name.
- `SELECT` lists, `GROUP BY`, `HAVING`, and `ORDER BY` may reference joined
  fields. Joined aggregate values are computed after the join.
- Multiple joins, `RIGHT`/`FULL`/`CROSS JOIN`, non-equality joins, and joins
  without a qualified joined column return `invalid_sql`.
- A join reads both collections, so authorization requires read access to both.

### Conditions

```sql
age = 18
age != 18
age <> 18
age < 18
age <= 18
age > 18
age >= 18
age BETWEEN 18 AND 30
age NOT BETWEEN 18 AND 30
city IN ('London', 'New York')
city NOT IN ('London')
deleted_at IS NULL
deleted_at IS NOT NULL
name LIKE 'A%'
name NOT LIKE '%test%'
```

Conditions combine with `AND`, `OR`, `NOT`, and parentheses. Precedence is
`NOT`, then `AND`, then `OR`.

`LIKE` is case-sensitive. `%` matches any sequence and `_` matches one
character; the pattern is anchored to the whole value. Other regex
metacharacters are escaped, so `LIKE 'a.b'` matches the literal dot. Use the
JSON API's `$regex` for advanced regular expressions.

### Scalar expressions

Expressions can be used in `SELECT` and inside `CASE`:

```sql
age + 1
score * 2
price / 100
name || '!'
CASE WHEN age >= 65 THEN 'senior'
     WHEN age >= 18 THEN 'adult'
     ELSE 'minor' END
```

Supported operators:

- `+`, `-`, `*`, `/`;
- string concatenation with `||`;
- comparisons `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`;
- boolean `AND`, `OR`, `NOT`;
- `IN`, `NOT IN`, `BETWEEN`, `NOT BETWEEN`, `IS NULL`, `IS NOT NULL`
  in conditional expressions.

Supported functions:

| Function | Notes |
|---|---|
| `LOWER(s)`, `UPPER(s)` | Unicode case conversion |
| `LENGTH(s)` | Character count; arrays return their length |
| `SUBSTR(s, start, length)` / `SUBSTRING` | Zero-based character offsets |
| `TRIM(s)`, `LTRIM(s)`, `RTRIM(s)` | Whitespace trimming |
| `COALESCE(a, b, ...)` | First non-null value |
| `NULLIF(a, b)` | `NULL` when `a = b`, otherwise `a` |
| `ABS(n)`, `CEIL(n)` / `CEILING(n)`, `FLOOR(n)`, `ROUND(n [, digits])` | Numeric helpers |

Expressions without an alias use generated output names (`expr1`, `expr2`, ...).
Use `AS` for stable column names.

### Grouping and aggregates

```sql
SELECT team, COUNT(*) AS n, SUM(score) AS total
FROM users
WHERE active = TRUE
GROUP BY team
HAVING SUM(score) > 100
ORDER BY total DESC
LIMIT 20
```

Rules:

- An aggregate function without `GROUP BY` returns one row.
- Every non-aggregate selected field must appear in `GROUP BY`.
- `SELECT *` cannot be combined with `GROUP BY` or aggregate functions.
- `ORDER BY` in a grouped query must reference a selected output column. A
  `GROUP BY` field counts only when it is selected (possibly under an alias).
- Aggregate output columns use the alias when provided. Otherwise generated
  names are `count`, `sum_<field>`, `avg_<field>`, `min_<field>`, and
  `max_<field>`; duplicates get a numeric suffix.
- `HAVING` can reference selected columns, selected aggregate aliases, or
  aggregate calls. An unselected aggregate used in `HAVING` is computed as a
  hidden column and removed before returning results.
- `HAVING` comparisons must compare a column/aggregate with a literal or
  parameter. Comparing two aggregates directly is not supported yet.

### DISTINCT

```sql
SELECT DISTINCT team FROM users ORDER BY team;
SELECT DISTINCT LOWER(city) AS city FROM users WHERE city IS NOT NULL;
SELECT DISTINCT team, COUNT(*) AS n FROM users GROUP BY team HAVING COUNT(*) > 1;
```

`DISTINCT` is applied after `WHERE`, grouping, and `HAVING`, and before
`ORDER BY`, `OFFSET`, and `LIMIT`. It can be combined with `GROUP BY` and
`HAVING`.

`SELECT DISTINCT *` is allowed but is effectively a no-op because `SELECT *`
always includes the unique `_id`.

`COUNT(DISTINCT field)`, `SUM(DISTINCT field)`, `AVG(DISTINCT field)`,
`MIN(DISTINCT field)`, and `MAX(DISTINCT field)` are supported. They remove
duplicate values and ignore missing/`NULL` values. `AVG(DISTINCT ...)` returns
`NULL` when there are no non-null values.

### Projection semantics

- `SELECT *` returns full documents, including `_id`.
- An explicit select list returns only the selected fields.
- `_id` is excluded unless it is selected explicitly.
- Nested fields are selected by their dotted path. Output keys use the selected
  name or alias; for example, `SELECT address.city AS city` returns
  `{"city": "..."}`.
- A field reference that does not exist is omitted from the output object,
  matching JSON document projection behavior.

## EXPLAIN

Use `explain_sql` to inspect the selected plan without executing the query:

```json
{
  "op": "explain_sql",
  "query": "SELECT name FROM users WHERE age >= $1 LIMIT 10",
  "params": [18]
}
```

Simple field-only selects delegate to the normal `find` planner and return the
same `access_path`, `index`, `bounds`, `candidates`, and actual counts as
`explain`. Grouped, distinct, and computed queries return a SQL pipeline plan:

```json
{
  "collection": "users",
  "access_path": "aggregation_group",
  "distinct": false,
  "grouped": true,
  "has_having": true,
  "has_filter": false,
  "pipeline": [
    {"$group": {"_id": "$team", "n": {"$count": {}}}},
    {"$project": {"_id": 0, "team": "$_id", "n": "$n"}},
    {"$match": {"n": {"$gt": 1}}}
  ]
}
```

`explain_sql` accepts only `SELECT`.

## Execution and limits

- Simple field-only `SELECT` statements use `find` directly. They are **not**
  subject to `NONODB_AGGREGATE_MAX_DOCS` and benefit from normal early exit.
- `DISTINCT`, grouping, computed columns, and `HAVING` use the aggregation
  engine. The `NONODB_AGGREGATE_MAX_DOCS` limit applies to intermediate
  aggregation documents; increase it if a large report needs more rows.
- A `WHERE` clause becomes a leading aggregation `$match`, so secondary
  indexes, `_id` ranges, and index-backed sorting can be used by the normal
  planner.
- `INSERT`, `UPDATE`, and `DELETE` are executed by the daemon's single writer.
  Each SQL write statement is isolated in its own transaction; a failed
  multi-row `INSERT`, `UPDATE`, or `DELETE` rolls back entirely.
- SQL writes accept only standard collections, not vault collections.
- SQL writes are not allowed inside a read `batch`; use a normal `sql` request.
- `CREATE`, `DROP`, transactions, `UNION`/`INTERSECT`/`EXCEPT`, CTEs
  (`WITH`), subqueries, `INSERT ... SELECT`, and `UPDATE ... FROM` are not
  supported.
- One statement reads or writes one collection for writes. A `SELECT` may
  read one joined collection in addition to its `FROM` table.
- Scalar expressions in a grouped `SELECT` are not supported yet. Use a
  selected `GROUP BY` field or an aggregate alias.
- Ordering a grouped query by a `GROUP BY` field that is not selected is not
  supported yet.
- A missing collection returns an empty `results` array for `SELECT`, consistent
  with `aggregate`.
- `SELECT` and `explain_sql` are available in read `batch` operations and are
  cacheable in clients that enable the read cache. Write statements are never
  cached.
- SQL parse and planning failures return `invalid_sql` (HTTP 400).

## Sharded collections

SQL runs on sharded logical collections through the same statement parser and
the sharded coordinator. No SQL statement is executed on only one shard unless
the statement itself routes there:

- A `WHERE` predicate with an exact `_id` (or `_id IN (...)`) routes the read to
  the owning shard(s).
- A read without a shard key is a full scatter-gather across every shard with a
  global `ORDER BY`/`OFFSET`/`LIMIT` merge, or a partial-group merge for
  `GROUP BY`/`HAVING`.
- `JOIN` uses the coordinator's `$lookup` build side. The join foreign
  collection must exist and must also be sharded, and the join is executed over
  all shards of the `FROM` collection (or the routed shards for an `_id`
  predicate). Joining a sharded collection to a non-sharded collection is
  rejected with `unsupported_operation` instead of returning empty rows.
- `INSERT` routes each row by its `_id`; `UPDATE`/`DELETE` route an exact `_id`
  predicate and otherwise fan out to every shard. Each shard write is its own
  transaction; a per-shard failure is reported, never silently ignored.
- `explain_sql` returns the same routing metadata as the sharded planner:
  `plan` (`targeted`/`scatter`), `shards`, `targeted_shards`, `merge`,
  `pushdown`, `pushdown_reason`, `routing` (`mode` + `reason`), `estimates`, and
  `join_clause` for a join. A routed `ORDER BY ... LIMIT` reports
  `merge: single-shard`; a scattered one reports `global-sort-merge` and names
  the predicate that prevented routing.

## Authorization

The collection name is parsed from the statement before execution.

- `SELECT` and `explain_sql` require `read:<collection>`. A `JOIN` requires
  `read:` on both the `FROM` collection and the joined collection.
- `INSERT`, `UPDATE`, and `DELETE` require `write:<collection>`.

A matching wildcard scope also works. Parse errors return `invalid_sql` with
HTTP 400.

## Benchmark

`scripts/sql_bench.py` measures SQL end to end through the Python client over a
Unix socket. It loads a disposable collection, creates indexes, then reports
p50/p95 latency for counts, grouping, distinct aggregates, an indexed equality
lookup, and a filtered aggregate:

```bash
NONODB_SOCK=/tmp/nonodb.sock python3 scripts/sql_bench.py --docs 100000 --iters 10
```

Reference run against a release daemon on the 16 vCPU / 31 GiB ZFS development
host, with `NONODB_CACHE_TTL=0`:

| Query | Rows | p50 | p95 |
|---|---:|---:|---:|
| `COUNT(*)` | 1 | 54.7 ms | 65.0 ms |
| `GROUP BY team` with `COUNT`/`SUM` | 100 | 70.0 ms | 91.2 ms |
| five `DISTINCT` aggregates | 1 | 258.5 ms | 292.9 ms |
| indexed equality on `seq` | 1 | 0.7 ms | 0.8 ms |
| filtered `COUNT`/`AVG` | 1 | 73.4 ms | 88.0 ms |

Load throughput for that run was 45,451 docs/s. Use the script to compare your
own hardware and map size; the numbers are reference points, not guarantees.

## Client examples

Python:

```python
rows = db.sql(
    "SELECT DISTINCT team FROM users WHERE age >= $1 ORDER BY team",
    [18],
)
plan = db.explain_sql(
    "SELECT team, COUNT(*) AS n FROM users GROUP BY team HAVING COUNT(*) > 1"
)
inserted = db.sql(
    "INSERT INTO users (name, age) VALUES ($1, $2)",
    ["Ada", 36],
)
updated = db.sql(
    "UPDATE users SET age = $1 WHERE name = $2",
    [37, "Ada"],
)
deleted = db.sql("DELETE FROM users WHERE age < $1", [18])
```

Rust:

```rust
let rows = db.sql(
    "SELECT team, COUNT(*) AS n FROM users GROUP BY team HAVING COUNT(*) > $1",
    &[json!(1)],
)?;
let plan = db.explain_sql("SELECT * FROM users WHERE age >= $1", &[json!(18)])?;
let inserted = db.sql(
    "INSERT INTO users (name, age) VALUES ($1, $2)",
    &[json!("Ada"), json!(36)],
)?;
```

Node.js:

```js
const rows = await db.sql(
  "SELECT DISTINCT team FROM users GROUP BY team HAVING COUNT(*) > 1",
);
const plan = await db.explainSql('SELECT * FROM users WHERE age >= $1', [18]);
const inserted = await db.sql(
  'INSERT INTO users (name, age) VALUES ($1, $2)',
  ['Ada', 36],
);
```

Go:

```go
rows, err := db.SQL(ctx,
    "SELECT team, COUNT(*) AS n FROM users GROUP BY team HAVING COUNT(*) > $1",
    1,
)
plan, err := db.ExplainSQL(ctx, "SELECT * FROM users WHERE age >= $1", 18)
inserted, err := db.SQL(ctx,
    "INSERT INTO users (name, age) VALUES ($1, $2)",
    "Ada", 36,
)
```

## Raw HTTP

```bash
curl -s --unix-socket /run/nonodb.sock \
  -H 'content-type: application/json' \
  -X POST http://localhost/v1/exec \
  -d '{"op":"sql","query":"UPDATE users SET age = ? WHERE name = ?","params":[37,"Ada"]}'
```

## CLI

```bash
nonodb-cli sql "SELECT team, COUNT(*) AS n FROM users GROUP BY team"
nonodb-cli sql "SELECT name FROM users WHERE age >= $1" --param 18
nonodb-cli sql --file report.sql
nonodb-cli shell
```

See [Command-line interface](cli.md) for all options.

## Metrics and slow SQL

`GET /metrics` includes:

- `sql_select_total`
- `sql_insert_total`
- `sql_update_total`
- `sql_delete_total`
- `sql_errors_total`
- `sql_duration_ns_total`

Set `NONODB_SQL_SLOW_MS` to a positive number to log statements slower than that
threshold. The log includes the statement category, collection, duration, and
success flag; it does not include parameters or document bodies.

## Error codes

SQL parse and planning failures return `invalid_sql` (HTTP 400), for example:

```json
{
  "ok": false,
  "error": {
    "code": "invalid_sql",
    "message": "invalid SQL: expected keyword `SET`"
  }
}
```

Missing parameters, unsupported clauses, malformed values, invalid
`GROUP BY`/`HAVING`/`ORDER BY` references, failed write statements, and write
attempts inside a read batch all use this code.
