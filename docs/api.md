# HTTP API

nonodb exposes one JSON operation endpoint per database, plus health, metrics,
and authorization-management endpoints.

- Base URL over a Unix socket: `http://localhost`
- Default socket: `/run/nonodb.sock`
- Data endpoint: `POST /v1/exec` (alias for `/default/v1/exec`)
- Database-scoped endpoint: `POST /{database}/v1/exec`
- Stream endpoint: `POST /v1/watch` (alias for `/default/v1/watch`)
- Database-scoped stream: `POST /{database}/v1/watch`
- Health: `GET /healthz`
- Capabilities: `GET /v1/capabilities` (public, versioned JSON)
- Metrics: `GET /metrics` (JSON) and `GET /metrics/prometheus` (Prometheus text)
- Readiness: `GET /readyz`
- Authorization management: `/v1/auth`, `/v1/auth/principals`, `/v1/auth/tokens`, `/v1/auth/certificates`

The API is JSON over HTTP/1.1. It is **not** the MongoDB wire protocol. An
optional [MongoDB-compatible wire listener](mongodb-compatibility.md) can be
enabled with `NONODB_MONGO_ADDR` for official MongoDB drivers. See [Multiple databases](multi-database.md) for
database routing and `list_databases`, `create_database`, and `drop_database`.

## Envelope

Every request to `/v1/exec` or `/{database}/v1/exec` is a JSON object with an
`op` field. A successful call returns:

```json
{"ok": true, "result": ...}
```

A failed call returns:

```json
{
  "ok": false,
  "error": {
    "code": "invalid_query",
    "message": "unsupported update operator $rename"
  }
}
```

The HTTP status is usually `200` for success and one of `400`, `401`, `403`,
`413`, `429`, or `500` for errors, but clients should rely on the JSON envelope.

## Write durability

Every write is always atomic: the document, indexes, history, events and TTL
metadata in one write commit or roll back together. Subscription rules are
stored as logical metadata; the writer never evaluates them.
`insert`, `insert_many`, `update`, `find_and_modify`, `delete`, `sql` writes,
and `write_batch` accept an optional `durability` field:

```json
{"op":"insert_many","coll":"imports","docs":[...],"durability":"relaxed"}
```

| Mode | Behavior | Guarantee |
|---|---|---|
| `full` | Default. Force data and metadata to stable storage before replying | Acknowledged writes survive a crash |
| `relaxed` | Skip the per-commit sync; the daemon syncs in the background when `NONODB_SYNC_INTERVAL_MS` is set (see below) | Acknowledged writes are consistent; up to one sync interval of `relaxed` writes can be lost on a crash |
| `unsafe` | Skip every sync. Requires daemon opt-in | Fastest; recent writes can be lost on a crash/power failure |

### What `relaxed` actually costs

LMDB's sync flags are environment-wide, not per-transaction, so the daemon has to
decide at startup how commits reach the disk. Two configurations matter:

| Daemon setting | LMDB mode | What a commit does | `relaxed` gain |
|---|---|---|---|
| *(default)* | `MDB_NOMETASYNC` | Syncs data pages, leaves the meta page lazy | **None.** `relaxed` measures within noise of `full` |
| `NONODB_SYNC_INTERVAL_MS=100` | `MDB_NOSYNC` | Touches nothing; a syncer thread calls `mdb_env_sync` every 100 ms, and once more on a clean shutdown | Large: a commit becomes a memory copy |

```bash
# opt in: relaxed writes lose at most the last 100 ms on a crash
NONODB_SYNC_INTERVAL_MS=100
```

`full` requests stay durable in both configurations, because `full` always calls
`mdb_env_sync` itself after the commit. Event writes, authentication state, TTL
maintenance and auto-index builds use `full` regardless of what the client asked
for. The syncer only wakes the disk when a commit that asked for less than `full`
actually happened, so an idle daemon does not write at all.

### When it helps, and when it does not

Measured on 4 vCPU with a ZFS data directory, one insert per request through
`scripts/loadgen.rs`:

| Situation | Default policy | `NONODB_SYNC_INTERVAL_MS=50` + `relaxed` |
|---|---|---|
| Quiet disk, one connection | 794 req/s | 1 280 req/s |
| Quiet disk, eight connections | 3 560 req/s | 4 762 req/s |
| Disk contended (`fsync` costs ~40 ms) | 22 req/s | 3 141 req/s |

The gain is bounded by how much of a request the `fsync` actually is: on this pool
a quiet `fsync` is ~0.4 ms out of a ~1.2 ms request, hence ~1.5x. When the disk is
busy, `fsync` becomes tens of milliseconds and the same switch is worth two orders
of magnitude — which is also when a database is most painful to use.

It does **not** speed up batched ingestion. With 100 documents per commit the run
has to write the same 290 MB either way, so the workload stays disk-bandwidth
bound and the difference between the two policies was inside run-to-run noise
(8-17k events/s on this box). Reaching for this option to make bulk imports faster
is the wrong tool: raise the batch size instead.

`unsafe` is rejected unless the daemon is started with:

```bash
NONODB_ALLOW_UNSAFE_WRITES=1
```

With that opt-in the environment uses `MDB_NOSYNC` and nothing is synced unless a
write asks for `full`. It is mutually exclusive with interval syncing: an
explicit "I accept crash loss" wins over the timer.

`scripts/durability_test.py` checks all of this with `SIGKILL`:
`full` survives an immediate kill, interval-synced `relaxed` survives a kill after
the window, and `relaxed` without the interval loses only what was never synced.

When the writer groups several requests into one commit, the strictest mode in
the group wins: a single `full` request forces an fsync for the whole group.
Background maintenance, auto-index builds, TTL expiry, and event writes always
use `full` durability.

Force a checkpoint after a relaxed batch or import:

```json
{"op":"sync"}
```

```json
{"ok":true,"result":{"synced":true}}
```

`sync` requires database-admin scope. Do not use `relaxed` or `unsafe` for
payments, audit records, authentication state, vault material, or any data whose
loss is unacceptable.

## Authentication

The Unix socket is a trusted local channel and uses the `local` principal with
full access.

TCP always requires `NONODB_AUTH_FILE`. Every data request (`/v1/exec` or
`/{database}/v1/exec`) and every `/metrics` request must use either a registered
bearer token:

```http
Authorization: Bearer nodb_<kid>_<secret>
```

or a registered client certificate (mTLS). If both are supplied, they must
resolve to the same principal.

`GET /healthz`, `GET /readyz`, and `GET /v1/capabilities` are public.
`/metrics` and `/metrics/prometheus` require `metrics:read`, `admin:db`, or `*:*`. Authorization is
deny-by-default and checked per database/collection; `write_batch` is checked
per operation. Scopes may be database-qualified, for example
`read:app1/orders`. Missing credentials return `401`; insufficient scope returns `403` with error
code `forbidden`. Repeated failed authentication can lock the peer IP and return
`429` with error code `rate_limited`.

See [Authentication and authorization](auth.md) for the registry format,
scopes, CLI management, mTLS mapping, reload behavior, and audit logging.

## Vault headers

Requests against a vault collection must also send all three headers:

```http
X-NonoDB-Tenant: acme
X-NonoDB-Key-Id: acme:v1
X-NonoDB-Key: <base64-32-byte-key>
```

The key is sent only in the header, never in the JSON body. Vault collections
support only a restricted subset of operations. See
[Vault collections](vault.md) for the full contract.

## Limits

| Limit | Value |
|---|---|
| Request body | 4 MiB (`413` when exceeded) |
| Server-side request timeout | 30 s (`timeout` error) |
| Document size | 1 MiB (`document_too_large`, HTTP 413) |
| Search/fuzzy/vector `limit` | default 10, maximum 1000 |
| `lookup` values | maximum 10,000 |
| `lookup` result budget | 64 MiB (`result_too_large`) |
| Fuzzy candidates | 5,000 per query |
| Vector dimensions | 1–65,536 |
| Graph `start` ids | 10,000 |
| Graph `max_depth` | 64 |
| Graph `limit_nodes` / `limit_edges` | defaults 1,000 / 10,000 |
| Graph result budget | 64 MiB (`truncated` instead of an error) |
| `write_batch` operations | bounded by request size |
| LMDB named databases | 1024 per environment (`MDB_DBS_FULL` when exhausted); a sharded collection has one environment per shard, so the documented ceiling is `1 + shards` environments per collection and the slot budget is per shard |
| Open LMDB environments | one root plus every shard of every open sharded collection; `map_info` reports the product as `environments` |

The server timeout can be raised with `NONODB_REQUEST_TIMEOUT`; the Python
client timeout with `NONODB_TIMEOUT` or the `timeout=` argument.

## Operations

| `op` | Purpose |
|---|---|
| [`list_databases`](multi-database.md#management-api) | List databases |
| [`create_database`](multi-database.md#management-api) | Create a database |
| [`drop_database`](multi-database.md#management-api) | Drop a non-default database |
| [`sync`](#write-durability) | Force an fsync of the selected database |
| [`insert`](#insert) | Insert one document |
| [`insert_many`](#insert_many) | Insert multiple documents |
| [`find`](#find) | Query documents |
| [`find_one`](#find_one) | Return one document |
| [`lookup`](#lookup) | Ordered point lookups by `_id` or a unique index |
| [`explain_lookup`](#explain_lookup) | Index, coverage, and counters for a lookup |
| [`set_graph`](#graph) | Configure a graph and rebuild adjacency |
| [`get_graph`](#graph) | Read the graph definition |
| [`drop_graph`](#graph) | Remove a graph definition and adjacency |
| [`reindex_graph`](#graph) | Rebuild graph adjacency (sync or online) |
| [`graph_rebuild_status`](#graph) | Read online rebuild progress |
| [`cancel_graph_rebuild`](#graph) | Discard an online rebuild |
| [`traverse`](#graph) | BFS/DFS traversal with a tree or flat result |
| [`neighbors`](#graph) | One-hop filtered neighbors |
| [`hybrid_search`](#graph) | Vector + graph rerank |
| [`shortest_path`](#graph) | BFS or weighted shortest path |
| [`cypher`](#read-only-cypher) | Read-only Cypher query execution |
| [`all_shortest_paths`](#graph) | Every shortest path with bounded output |
| [`graph_match`](#graph) | Linear variable-length pattern matching |
| [`graph_algorithm`](#graph) | PageRank, degree centrality, components, label propagation, k-core, degree distribution |
| [`start_graph_job`](#background-analytics-jobs) | Start an analytics algorithm in the background |
| [`graph_job_status`](#background-analytics-jobs) | Read job state, progress, and error |
| [`graph_job_result`](#background-analytics-jobs) | Read a completed job result |
| [`cancel_graph_job`](#background-analytics-jobs) | Cooperatively cancel a job |
| [`export_graph_job`](#background-analytics-jobs) | Atomically export a result to a collection |
| [`watch`](#watch) | Long-poll append-only events by sortable `_id`, or by group offset |
| [`create_stream`](#streams) | Define a stream over an append-only collection |
| [`create_stream_group`](#streams) | Create a consumer group at earliest, latest, or an offset |
| [`commit_stream_group`](#streams) | Commit a group offset with lease fencing |
| [`stream_stats`](#streams) | Per-group offsets, lag, lease state, and the leases behind them |
| [`stream_health`](#health) | Verdict per group: stalled, truncated, dead-heavy, lag growth |
| [`explain`](#explain) | Show the selected plan, bounds, and actual counts |
| [`update`](#update) | Update or upsert documents |
| [`find_and_modify`](#find_and_modify) | Atomically update/remove one document and return it |
| [`delete`](#delete) | Delete documents |
| [`count`](#count) | Count matching documents |
| [`aggregate`](#aggregate) | Read-only aggregation pipeline |
| [`group_sidecar`](#group_sidecar) | Inspect or start `$group` sidecar materialization |
| [`sql`](#sql) | SQL `SELECT`, `INSERT`, `UPDATE`, or `DELETE` over one collection (plus one `JOIN` for `SELECT`) |
| [`explain_sql`](#explain_sql) | Show the plan for a SQL `SELECT` |
| [`create_index`](#create_index) | Create a secondary index |
| [`create_indexes`](#create_indexes) | Create several indexes in one scan |
| [`drop_index`](#drop_index) | Drop a secondary index |
| [`list_indexes`](#list_indexes) | List secondary indexes |
| [`create_text_index`](#full-text-indexes) | Create a BM25 index |
| [`drop_text_index`](#full-text-indexes) | Drop a BM25 index |
| [`list_text_indexes`](#full-text-indexes) | List BM25 indexes |
| [`index_status`](#full-text-indexes) | Show active and recent index backfills |
| [`create_fuzzy_index`](#fuzzy-indexes) | Create a fuzzy index |
| [`drop_fuzzy_index`](#fuzzy-indexes) | Drop a fuzzy index |
| [`list_fuzzy_indexes`](#fuzzy-indexes) | List fuzzy indexes |
| [`create_vector_index`](#vector-indexes) | Create an exact vector index |
| [`drop_vector_index`](#vector-indexes) | Drop a vector index |
| [`list_vector_indexes`](#vector-indexes) | List vector indexes |
| [`reindex`](#reindex) | Rebuild every index on a collection |
| [`search`](#search) | BM25 full-text query |
| [`fuzzy`](#fuzzy) | Approximate string query |
| [`vector_search`](#vector_search) | Top-K vector query with exact fallback |
| [`search_all`](#search_all) | Unified lexical/fuzzy/vector/hybrid search with RRF |
| [`batch`](#read-batch) | Multiple read operations, one snapshot |
| [`write_batch`](#atomic-write-batch) | Atomic group of writes |
| [`history`](#document-history) | List revisions of one document |
| [`get_version`](#document-history) | Read one exact document revision |
| [`list_collections`](#list_collections) | List known collections |
| [`shard_stats`](#shard_stats) | Per-shard rows, bytes, map usage, and the filesystem index re-check |
| [`database_stats`](#database_stats) | Record counts, storage estimates, and quota status per collection |
| [`get_quota`](#get_quota) | Read storage usage and limits for this database |
| [`set_quota`](#set_quota) | Replace storage limits for this database |
| [`create_collection`](#create_collection) | Create a collection (columnar storage; optional vault/time-series features) |
| [`drop_collection`](#drop_collection) | Drop a collection and its resources |
| [`set_collection_ttl`](#document-ttl) | Set or clear insertion-based collection TTL |
| [`set_collection_ttl_after`](#document-ttl) | Select date-field collection TTL |
| [`backfill_collection_ttl`](#document-ttl) | Backfill date-field TTL metadata in pages |
| [`get_collection_ttl`](#document-ttl) | Read collection TTL and mode |
| [`get_collection_timeseries`](#time-series-settings) | Read time-series settings |
| [`set_collection_timeseries`](#time-series-settings) | Replace time-series settings |
| [`get_collection_columnar`](#columnar-settings) | Read columnar settings and bucket statistics |
| [`set_collection_columnar`](#columnar-settings) | Replace columnar bucket/compression settings |
| [`compact_collection`](#columnar-settings) | Rewrite a columnar collection into compact buckets/segments |
| [`set_collection_history`](#set_collection_history) | Set per-collection history retention (`0` disables) |
| [`get_collection_history`](#get_collection_history) | Read per-collection history retention |
| [`set_collection_events`](#set_collection_events) | Enable/disable automatic collection change events |
| [`get_collection_events`](#get_collection_events) | Read automatic change-event settings |
| [`get_collection_metrics`](#per-collection-metrics) | Read runtime counters for one collection |
| [`create_subscription`](#conditional-subscriptions) | Create/replace a conditional collection subscription |
| [`renew_subscription`](#conditional-subscriptions) | Renew a subscription client lease |
| [`delete_subscription`](#conditional-subscriptions) | Delete a conditional subscription |
| [`list_subscriptions`](#conditional-subscriptions) | List conditional subscriptions |
| [`map_info`](#lmdb-map-size) | Read map size and high-water mark |
| [`resize_map`](#lmdb-map-size) | Grow the LMDB map online |

---

## insert

```json
{
  "op": "insert",
  "coll": "users",
  "doc": {"name": "Ada", "age": 36}
}
```

Response:

```json
{"ok": true, "result": {"inserted_id": "4f0b5f6e-..."}}
```

- The document must be a JSON object.
- If `_id` is omitted, a UUID v4 string is generated — except in a **stream**
  collection, where the writer generates a 26-character id derived from the
  assigned `_seq` (same alphabet and timestamp prefix as `_events` ids, so it
  sorts by insertion order and still parses as a creation time). Clients that
  supply `_id` are unaffected.
- If `_id` is present it must be a string or an Extended JSON ObjectId
  (`{"$oid": "..."}`). String IDs keep their existing format; ObjectId IDs are
  returned as Extended JSON.
- Embedded core callers: `nonodb_core::Collection::insert_one` and
  `insert_many_txn` return the internal LMDB key string (string ids unchanged,
  ObjectId keys prefixed). Convert with `nonodb_core::id::value_from_key`
  before exposing an id; sharded collections and the HTTP/Mongo APIs already
  return the caller-visible value.
- A duplicate `_id` or a unique-index conflict fails with `duplicate_key`.
- `_id` is the primary key. Treat it as immutable.
- The reserved top-level `_ttl` field sets a per-document expiry in seconds.
  `_ttl: 0` or `null` disables the collection default. The field is removed
  before storage. See [Document TTL](#document-ttl).
- Extended JSON `{"$date": ...}` values are normalized to canonical UTC
  milliseconds before storage. See [Dates and time zones](dates.md).
- Extended JSON numeric objects are validated and stored in canonical form:
  `$numberInt`, `$numberLong`, `$numberDouble`, and `$numberDecimal`.
  See [Numbers and decimals](numerics.md).
- `{"$binary": ...}` / `{"$uuid": ...}` and `{"$oid": ...}` are normalized to
  canonical Extended JSON. See [BSON scalar types](bson-types.md).

## insert_many

```json
{
  "op": "insert_many",
  "coll": "users",
  "docs": [
    {"name": "Ada"},
    {"name": "Grace"}
  ]
}
```

Response:

```json
{"ok": true, "result": {"inserted_ids": ["...", "..."], "inserted": 2, "skipped": 0}}
```

Set `"ignore_duplicates": true` to skip documents that violate a unique index
instead of aborting the batch; the response reports `inserted` and `skipped`.
This is useful for idempotent ingest when a unique compound index protects the
natural key. It is not supported for vault collections.

`insert_many` is a single write request, but it is not the API for guaranteed
all-or-nothing groups. Use [`write_batch`](#atomic-write-batch) when a group of
inserts must commit or roll back together.

Requests are limited to 4 MiB. For large imports, send chunks of roughly
500–1,000 documents and keep each request below the limit.

### Sharded collections

On a sharded collection `insert_many` partitions the batch by shard and commits
each shard in its own transaction. That is **not** cross-shard atomicity, and
the response never pretends otherwise:

- If every shard commits, the operation is a normal success and
  `inserted_ids` follows the caller's input order, exactly like a single-store
  `insert_many`.
- If at least one shard committed and at least one failed, the request is
  answered with HTTP 200, `ok: false`, `error.code: partial_commit`, and a
  per-shard report:

```json
{"ok": false, "error": {
  "code": "partial_commit",
  "message": "partial commit in insert_many: [0, 2] committed, [...] failed",
  "details": {
    "operation": "insert_many",
    "catalog_version": 7,
    "committed_shards": [0, 2],
    "written": [
      {"shard": 0, "ids": ["a1", "a2"], "rows": 2},
      {"shard": 2, "ids": ["c1"], "rows": 1}
    ],
    "failed_shards": [{"shard": 1, "code": "duplicate_key", "message": "..."}],
    "retry_safe": true,
    "retry_hint": "resend with the same request_id; committed shards are skipped"
  }
}}
```

  `committed_shards` and `failed_shards` are ascending by shard; `written`
  names the ids that are durable on each committed shard (for `update`/`delete`
  multi it carries the changed row count instead). A client can reconcile without
  re-reading the collection.
- If no shard committed, the original typed error (`duplicate_key`, ...) is
  returned instead and `partial_commit` is not used.
- `request_id` makes a retry safe: each shard records the committed ids in the
  same transaction as the documents, so re-sending the same request finishes
  only the failed shards and never duplicates a document. `idempotency_key`
  (and `idempotencyKey`) is accepted as an alias of `request_id`. Without a
  `request_id`, `retry_safe` is `false` and a blind retry can duplicate inserts.
- A batch confined to one shard keeps the single-store semantics: one
  transaction, so a duplicate aborts the whole shard batch.
- A multi-shard `update`/`delete` returns the same `partial_commit` report;
  its `retry_safe` is `false` unless the operation is idempotent by shape.
- `$currentDate` in a multi-shard `update` resolves to **one** instant per
  request and that literal value is carried to every shard, so all documents
  and the audit trail share the timestamp.

`write_batch` stays all-or-nothing. A catalog with **one shard** accepts a
multi-operation batch that targets that collection, and the whole batch commits
or rolls back in the shard transaction. Once a catalog has more than one shard,
only a single `insert` or `insert_many` confined to one shard is accepted:
a multi-operation batch is refused with `cross_shard_atomicity_not_wired`, a
single unsupported operation with `single_op_write_batch_not_wired`, and an
`insert_many` that routes to more than one shard with `atomic_across_shards`.
Those refusals happen before any write. Send a cross-shard `insert_many` outside
`write_batch` with a `request_id` and reconcile a possible `partial_commit`.

## find

```json
{
  "op": "find",
  "coll": "users",
  "filter": {"age": {"$gte": 18}},
  "projection": {"name": 1, "age": 1, "_id": 0},
  "sort": [["age", -1], ["name", 1]],
  "skip": 0,
  "limit": 20
}
```

Response: a JSON array of documents.

Fields:

| Field | Default | Meaning |
|---|---|---|
| `filter` | `{}` | Query predicate; missing/null/empty means match all |
| `projection` | none | Include or exclude projection; dotted paths are supported |
| `sort` | none | Array of `[field, direction]`; `1` ascending, `-1` descending |
| `skip` | `0` | Number of matching documents to skip |
| `limit` | none | Maximum number of results; unbounded reads are capped by `NONODB_FIND_MAX_DOCS` |
| `comment` | none | Optional application comment; echoed by `explain` |
| `max_time_ms` | none | Server-side execution budget in milliseconds; `0` or omitted means no limit |
| `hint` | none | Force an index by name or key object, or use `{"$natural": 1}` for a collection scan |

Behavior:

- `max_time_ms` is enforced during collection/index scans, including parallel
  scans, sorted scans, and `$near` candidates. When the budget expires, the
  request fails with error code `timeout`.
- `find` estimates the result set against the process memory budget. A query
  that would exceed the hard budget fails with `resource_exhausted` (HTTP 422)
  instead of risking an OOM kill. Omit `limit` only for bounded result sets; an
  unbounded `find` is capped by `NONODB_FIND_MAX_DOCS` (default 100000). Split
  large reads by a range or use a cursor.
- `hint` accepts `"index_name"` (the logical name, for example `"age"` or
  `"group+age"`) or a key object such as `{"age": 1, "name": -1}`. The hinted
  index must exist and be usable for the filter; otherwise the request fails
  with `invalid_query` rather than silently choosing another plan. For compound
  indexes, prefer the logical name (`"group+age"`) so field order is explicit.
- `{"$natural": 1}` forces a collection scan. A sort by `[("$natural", 1)]`
  or `[("$natural", -1)]` uses the collection's natural `_id` order.
- Without `sort`, results follow the cheapest scan order (index order or
  `_id` order), and execution stops after `skip + limit` matches.
- Equality or range conditions on `_id` use the primary-key B+ tree directly.
  Sorting by a single `_id` field can stream that range forwards or backwards.
- With `sort`, results are ordered by the requested fields. Missing values and
  `null` sort first, matching MongoDB. Ties are broken deterministically by
  `_id`.
- An index can serve the sort when its full field order and per-field directions
  match the requested sort, or when every direction is inverted (reverse index
  traversal). Mixed-direction compound indexes are supported. Otherwise a full
  scan and top-K sort are used.
- Nested paths use dots: `{"user.address.city": "London"}`.
- Projection is either inclusive or exclusive; `_id` is included by default and
  can be disabled with `"_id": 0`. Dotted paths create nested projection trees.

## find_one

```json
{
  "op": "find_one",
  "coll": "users",
  "filter": {"email": "ada@example.com"},
  "projection": {"name": 1}
}
```

Response: the document or `null`.

`find_one` is `find` with `limit=1` and no sort. It stops as soon as a match is
found. An exact `_id` filter uses a direct primary-key lookup. It accepts the
same optional `comment`, `max_time_ms`, and `hint` fields as `find`.

## lookup

Ordered point lookups by `_id` or a unique index. This is the efficient batch
alternative to N separate `find_one` calls.

```json
{
  "op": "lookup",
  "coll": "users",
  "by": "email",
  "values": ["ada@example.com", "missing@example.com", "grace@example.com"],
  "fields": ["name", "status"]
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {"_id": "u1", "name": "Ada", "status": "active"},
      null,
      {"_id": "u2", "name": "Grace", "status": "inactive"}
    ],
    "found": 2
  }
}
```

Semantics:

- `by` defaults to `_id`.
- A non-`_id` lookup requires a **unique index** whose field order exactly
  matches `by`; otherwise the request returns `invalid_query`.
- `by` may be an array for a compound unique index. Each input value must then
  be an array with the same number of elements, in the same order:

  ```json
  {
    "op": "lookup",
    "coll": "users",
    "by": ["tenant_id", "email"],
    "values": [
      ["acme", "ada@example.com"],
      ["other", "ada@example.com"],
      ["acme", "missing@example.com"]
    ]
  }
  ```

  Compound values with the wrong shape return `null`.
- Results are returned in input order. Missing values and values that cannot be
  encoded return `null`; `found` is the number of non-null results.
- Duplicate input values produce duplicate result entries. Repeated keys are
  looked up only once internally.
- `values` is limited to 10,000 entries per request.
- `fields` is a top-level inclusive projection. If every requested field is
  available in a covering index created with `include`, the document is not
  read from the main collection. Otherwise the normal document fetch is used.
- `projection` accepts a normal flat projection and allows excluding `_id`:

  ```json
  {
    "op": "lookup",
    "coll": "users",
    "by": "email",
    "values": ["ada@example.com"],
    "projection": {"name": 1, "_id": 0}
  }
  ```

  `fields` and `projection` are mutually exclusive. A covering index is used
  only for an inclusive `projection` (or `fields`).
- `_id` is included by default when using `fields`.
- The result budget is 64 MiB, measured from stored document/index bytes before
  JSON encoding. Larger responses return `result_too_large`; request fewer keys
  or use a smaller projection.
- `lookup` does not accept `filter`, `sort`, `skip`, or `limit`. Use `find` for
  arbitrary predicates.
- Field, value-count, and projection validation happens before collection
  resolution, so it is identical in read batches and for missing collections.
- Non-unique lookups and lookups without a matching index are not supported yet.
- Vault collections reject `lookup`.

## explain_lookup

Returns the plan and exact execution counters for a lookup without returning
the looked-up documents. It accepts the same `by`, `values`, `fields`, and
`projection` fields as [`lookup`](#lookup), and the same validation applies.

```json
{
  "op": "explain_lookup",
  "coll": "users",
  "by": "email",
  "values": ["ada@example.com", "missing@example.com", "ada@example.com"],
  "fields": ["name", "status"]
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "collection": "users",
    "by": ["email"],
    "selected_index": "email",
    "index": {
      "name": "email",
      "fields": ["email"],
      "include": ["name", "status"],
      "primary": false,
      "unique": true
    },
    "covering": true,
    "key_counts": {"requested": 3, "unique": 2, "duplicates": 1},
    "found": 2,
    "missing": 1,
    "documents_read": 0,
    "index_entries_read": 2,
    "bytes_read": 96,
    "bytes_returned": 74,
    "elapsed_ms": 0.184
  }
}
```

Fields:

| Field | Meaning |
|---|---|
| `selected_index` | `_id_` for the primary key, otherwise the secondary index name |
| `index` | Index name, fields, covering `include` fields, primary flag, and uniqueness |
| `covering` | Whether the projection was served from index data without document reads. `_id`-only projections are always covering |
| `key_counts` | Requested keys, distinct keys after deduplication, and duplicate inputs |
| `found` / `missing` | Non-null and null results, counted in input order including duplicates |
| `documents_read` | Documents fetched from the main collection |
| `index_entries_read` | Index entries examined while resolving keys |
| `bytes_read` | Stored document, index-value, or compact id-block bytes read |
| `bytes_returned` | Serialized size of the lookup results that would be returned |
| `elapsed_ms` | Lookup execution time, excluding HTTP transport and response encoding |

`explain_lookup` is a read operation and requires the same `read:<db>/<coll>`
scope as `lookup`. It is also accepted inside a read batch.

## watch

Long-polls an append-only event collection by sortable `_id`. Use it for outbox
event collections such as `_events`; the long-poll form is not an automatic
change stream. Streaming `mode:"live"` provides connection-scoped change
notifications, including updates and deletes.

```json
{
  "op": "watch",
  "coll": "_events",
  "after": "01J...",
  "limit": 100,
  "timeout_ms": 1000,
  "types": ["order.paid"],
  "filter": {"payload.total": {"$gte": 1000}},
  "projection": {"type": 1, "payload": 1}
}
```

Response:

```json
{
  "events": [
    {"_id": "01J...", "type": "order.paid", "payload": {"total": 1200}}
  ],
  "next": "01J...",
  "timed_out": false,
  "has_more": false,
  "truncated": false,
  "oldest": null,
  "waited_ms": 1000
}
```

- `after` is optional. Omit it to start from the beginning of the collection.
- `limit` defaults to `100`; values are clamped to `1..=1000`.
- `timeout_ms` (alias `wait_ms`) defaults to `1000`; values are clamped to
  `0..=NONODB_WATCH_MAX_WAIT_MS` (default `30000`, hard maximum `300000`).
  The response includes `waited_ms`, the actual time spent waiting.
- `types` filters event documents by their `type` field.
- `filter` applies an additional MongoDB-style filter.
- `projection` is optional; `_id` is always retained for the resume token.
- `next` is the last returned `_id`, or `after` when no event arrived.
- `timed_out` is true only when the timeout expired with no events.
- `has_more` is true when another page is immediately available.
- `truncated` is true when `after` is older than retained events; `oldest` is the
  oldest event id still available.
- `watch` requires read scope on `coll`, is not cacheable, and is rejected inside
  a read `batch`. Vault collections are rejected.

With `"mode": "group"` the same operation reads by committed offset instead of by
`_id` (fields `group`, `member`, `lease_ms`; response fields `next_seq`,
`committed_seq`, `lease_id`). See [streams](#streams).

### Continuous stream

`POST /v1/watch` accepts the same body and streams events continuously. The
default response is `application/x-ndjson`; `Accept: text/event-stream` selects
SSE. Optional fields:

- `heartbeat_ms` — keepalive interval, default `15,000`, range `100..60,000`;
- `timeout_ms` — maximum stream lifetime; absent or `0` means no limit;
- `overlap_ms` — late-commit rescan window, default `2,000`, max `60,000`;
- `threshold` — optional server-side event count threshold:
  `{"count":100,"window_ms":60000,"group_by":["payload.tenant"]}`;
- `mode` — set to `"live"` for a connection-scoped condition over `coll`;
- `ops`, `count`, `once`, `name`, `event_type` — live-mode condition fields.

Live mode does not tail `_events`. It registers an in-memory subscription for the
connection, evaluates `filter`/`count` in the writer, and pushes matching events
directly. Closing the stream removes it; half-open connections are cleaned up
after 30 seconds without a heartbeat. Live events are not stored in `_events`.
`after`, `types`, and `threshold` are rejected in live mode, and vault
collections are not supported. See
[Streaming outbox events](streams.md#live-subscriptions-connection-scoped).

NDJSON starts with `{"stream":{"truncated":false,"oldest":null}}`, then sends one
event per line and periodic `{"heartbeat":true,"ts_ms":...}` frames. SSE emits
`ready`, `message`, `heartbeat`, and `error` events. See
[Streaming outbox events](streams.md) for full client examples, reconnect
handling, and checkpoint guidance.

## explain

Returns the access path chosen for a `find`-shaped query, index and bounds
information, and exact document counts.

```json
{
  "op": "explain",
  "coll": "users",
  "filter": {"age": {"$gte": 18}},
  "sort": [["age", 1]],
  "skip": 0,
  "limit": 20,
  "comment": "nightly report",
  "max_time_ms": 5000
}
```

Example result:

```json
{
  "collection": "users",
  "access_path": "index_scan",
  "index_used": true,
  "index": {"fields": ["age"], "unique": false, "include": []},
  "bounds": {
    "lower": {"value": "06...", "inclusive": true},
    "upper": null
  },
  "candidates": 42,
  "estimated_documents": 42,
  "actual_matched": 40,
  "actual_returned": 20,
  "sort_covered": true,
  "filter": {"age": {"$gte": 18}},
  "sort": [["age", 1]],
  "skip": 0,
  "limit": 20,
  "comment": "nightly report",
  "maxTimeMS": 5000
}
```

Fields:

| Field | Meaning |
|---|---|
| `access_path` | `id_lookup`, `id_range`, `index_scan`, or `collection_scan` |
| `index_used` | Whether a primary/secondary index supplies candidates |
| `index` | Index fields, uniqueness, and included fields (`null` for scans) |
| `bounds` | Encoded lower/upper index keys; `_id` bounds are literal strings |
| `candidates` | Index entries or documents considered before filtering |
| `estimated_documents` | Same candidate count, provided as an estimate field |
| `actual_matched` | Documents matching the filter |
| `actual_returned` | Documents returned after `skip`/`limit` |
| `sort_covered` | Whether the access path already provides the requested order |
| `comment` | Present when the request supplied `comment` |
| `maxTimeMS` | Present when the request supplied a non-zero `max_time_ms` |
| `hint` | Present when the request supplied `hint` |

`explain` executes the query to produce exact `actual_*` counts. Use a small
`limit` when explaining a broad query. It is read-only and does not create or
modify indexes. Vault collections support `explain`; the plan uses `bidx`
internally but reports logical field names, and the response never contains
ciphertext or keys.

## update

```json
{
  "op": "update",
  "coll": "users",
  "filter": {"_id": "..."},
  "update": {"$set": {"active": true}, "$inc": {"logins": 1}},
  "multi": false,
  "upsert": false
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "matched": 1,
    "modified": 1,
    "upserted_id": null
  }
}
```

| Field | Default | Meaning |
|---|---|---|
| `multi` | `false` | Update every match instead of only the first |
| `upsert` | `false` | Insert a new document when nothing matches |

### Update forms

An update is either:

1. an **operator object** — every top-level key starts with `$`; or
2. a **replacement document** — no top-level keys start with `$`.

Mixing operators and plain fields is an error. A replacement document keeps the
existing `_id`; the `_id` in the replacement (if any) does not replace the
stored key.

### Supported operators

| Operator | Behavior |
|---|---|
| `$set` | Set one or more paths; creates intermediate objects |
| `$unset` | Remove one or more paths; no error if absent |
| `$inc` | Add a number; missing field is treated as 0 |
| `$mul` | Multiply a number; missing field becomes 0 |
| `$min` | Set the field only if the new value is lower, or the field is missing |
| `$max` | Set the field only if the new value is higher, or the field is missing |
| `$rename` | Move a field to a new name |
| `$currentDate` | Set the current UTC date or BSON Timestamp; `true`, `{"$type": "date"}`, or `{"$type": "timestamp"}` |
| `$bit` | Bitwise `and`, `or`, or `xor` on an integer field |
| `$pop` | Remove the first (`-1`) or last (`1`) array element |
| `$push` | Append one value or `{"$each": [...]}`; supports `$position`, `$slice`, `$sort` |
| `$pull` | Remove array elements matching a value or query predicate |
| `$pullAll` | Remove all occurrences of the listed values |
| `$addToSet` | Append values that are not already present; supports `$each` |
| `$setOnInsert` | Apply only when an upsert inserts a new document |

Examples:

```json
{"$set": {"profile.theme": "dark"}}
{"$inc": {"counters.requests": 1}}
{"$mul": {"prices.total": 1.2}}
{"$min": {"lowest": 12}}
{"$max": {"highest": 99}}
{"$rename": {"old_name": "new_name"}}
{"$currentDate": {"updated_at": true}}
{"$bit": {"flags": {"or": 4}}}
{"$pop": {"queue": -1}}
{"$push": {"tags": "rust"}}
{"$push": {"ports": {"$each": [25, 587]}}}
{"$push": {"top": {"$each": [9, 3, 7], "$sort": 1, "$slice": 2}}}
{"$push": {"queue": {"$each": ["high"], "$position": 0}}}
{"$addToSet": {"roles": {"$each": ["admin", "editor", "admin"]}}}
{"$pull": {"tags": "deprecated"}}
{"$pull": {"scores": {"$gte": 90}}}
{"$pullAll": {"tags": ["draft", "obsolete"]}}
```

Updates can also be an aggregation pipeline. Only stages that produce one
document per input are allowed: `$set`/`$addFields`, `$unset`, `$project`,
`$replaceRoot`, and `$replaceWith`. Pipeline updates cannot change or remove
`_id`, and unsupported stages such as `$match`, `$group`, or `$limit` are
rejected.

```json
[
  {"$set": {"total": {"$add": ["$subtotal", "$tax"]}}},
  {"$unset": "temporary"},
  {"$project": {"_id": 1, "total": 1}}
]
```

Array paths support numeric indexes and positional updates:

```json
{"$set": {"items.0.qty": 5}}
{"$set": {"items.$.qty": 5}}
{"$inc": {"items.$[].qty": 1}}
{"$set": {"items.$[i].checked": true}}
```

The positional `$` uses the first array element matching the update filter.
Use `$elemMatch` on the array field so the filter can select an element:

```json
filter: {"items": {"$elemMatch": {"sku": "y"}}}
update: {"$set": {"items.$.qty": 5}}
```

`$[identifier]` requires a matching entry in `arrayFilters`. Via the Python
client:

```python
coll.update(
    {"_id": "a"},
    {"$set": {"items.$[i].checked": True}},
    array_filters=[{"i.sku": "x", "i.qty": {"$lt": 5}}],
)
```

Raw protocol updates accept an optional `array_filters` array. Each entry is
an object using exactly one identifier; keys are either the identifier itself
or `identifier.path`. Malformed placeholders, missing identifiers, mixed
identifiers, and invalid `$push` modifiers return `invalid_query` before any
write.

Notes:

- `$push` and `$addToSet` replace a non-array existing value with a new array.
  This is destructive; ensure the field is intended to be an array.
- `$addToSet` uses the same equality semantics as filters. Numbers compare by
  value (`1 == 1.0`), and objects compare structurally.
- `$pull` accepts either a value or a query predicate (for example `$gte`,
  `$in`, or a field condition for array elements that are objects).
- `$push` modifier ordering follows MongoDB: insert at `$position`, then apply
  `$sort`, then apply `$slice` (positive keeps the first N, negative keeps the
  last N, zero empties the array).
- Nested paths (`a.b.c`), numeric array indexes (`a.0.b`), positional `$`,
  `$[]`, and `$[identifier]` work with the update operators above. Assigning
  beyond the end of an array pads it with `null`; `$unset` on an array index
  sets that element to `null`.
- `_id` is immutable. Do not use `$set`/`$unset`/array operators on `_id`.
- `$currentDate` supports dates and BSON Timestamp (`{"$type": "timestamp"}`).
- Update pipelines support the stages listed above; other stages return
  `invalid_query`.

### Upsert

When `upsert=true` and no document matches:

1. Equality conditions from the filter become the seed document.
   Conditions inside `$and` and `{"field": {"$eq": value}}` are included.
   Range conditions and other operators are ignored.
2. Operators are applied. `$setOnInsert` runs only for this insert.
3. A filter `_id` is preserved.
4. The new document is inserted and its id is returned in `upserted_id`.

For a replacement upsert, equality fields from the filter are merged into the
replacement document unless the replacement already defines them.

Example:

```json
{
  "op": "update",
  "coll": "settings",
  "filter": {"tenant": "acme", "key": "smtp"},
  "update": {
    "$set": {"host": "smtp.example.com"},
    "$setOnInsert": {"created_at": "2026-11-09T00:00:00Z"}
  },
  "upsert": true
}
```

Result when inserting:

```json
{"matched": 0, "modified": 0, "upserted_id": "..."}
```

The inserted document contains `tenant`, `key`, `host`, and `created_at`.

## find_and_modify

Atomically selects one document, updates or removes it, and returns its old or
new image in the same write transaction.

```json
{
  "op": "find_and_modify",
  "coll": "jobs",
  "filter": {"state": "queued"},
  "update": {"$set": {"state": "running"}, "$inc": {"attempts": 1}},
  "sort": [["priority", -1], ["_id", 1]],
  "new": true,
  "array_filters": [{"i.ready": true}],
  "projection": {"_id": 1, "state": 1, "attempts": 1}
}
```

Response:

```json
{
  "value": {"_id": "job-1", "state": "running", "attempts": 1},
  "matched": 1,
  "modified": 1,
  "upserted_id": null
}
```

Fields:

| Field | Behavior |
|---|---|
| `filter` | Selects the candidate document |
| `update` | Update document; required unless `remove=true` |
| `sort` | Chooses the first matching document by sort order |
| `new` | Return the post-image instead of the pre-image |
| `upsert` | Insert a filter-seeded document when nothing matches |
| `remove` | Remove the selected document instead of updating it |
| `array_filters` | MongoDB-style filters for `$[identifier]` update paths |
| `projection` | Projection applied to the returned image; nested paths are supported |

With `upsert=true` and no match, the default (`new=false`) response has
`"value": null`; with `new=true` it returns the inserted document. For an
insert, `matched` and `modified` are `0` and `upserted_id` is set.

`remove=true` cannot be combined with `update`, `upsert`, or `new`. Invalid
combinations and malformed array filters return `invalid_query` without
changing the document.

Vault collections use the encryption policy: filters may target clear fields
or encrypted equality blind indexes, the clear tenant field is injected, and
projection is applied after decryption.

## delete

```json
{
  "op": "delete",
  "coll": "sessions",
  "filter": {"expires_at": {"$lt": "2026-01-01T00:00:00Z"}},
  "multi": true
}
```

Response:

```json
{"ok": true, "result": {"deleted": 42}}
```

`multi` defaults to `false`, which deletes only the first match. The
`{"op":"delete_many", "coll":"...", "filter":{...}}` spelling is equivalent to
`multi: true`. Deletion removes secondary, text, fuzzy, and vector index entries
in the same write transaction.

## count

```json
{
  "op": "count",
  "coll": "users",
  "filter": {"active": true},
  "comment": "dashboard",
  "max_time_ms": 5000
}
```

Response:

```json
{"ok": true, "result": {"count": 120}}
```

Optimizations:

- `filter: {}` / `null` uses LMDB's entry count in O(1).
- A filter exactly matching the fields of an index can be counted from the
  index range without reading documents.
- Other filters perform a full scan, but `count` does not materialize results.
- `max_time_ms` bounds index and collection scanning and returns the `timeout`
  error code when the budget expires. `comment` is accepted for request
  correlation but is not stored.

## aggregate

```json
{
  "op": "aggregate",
  "coll": "orders",
  "pipeline": [
    {"$match": {"status": "paid"}},
    {"$group": {
      "_id": "$tenant",
      "total": {"$sum": "$amount"},
      "n": {"$sum": 1}
    }},
    {"$sort": {"total": -1}},
    {"$limit": 10}
  ],
  "comment": "monthly report",
  "max_time_ms": 5000
}
```

A terminal `$out` or `$merge` stage turns the request into a write. Such a
request is routed through the single writer, requires `write:<target>`, and may
include `durability` (`full`, `relaxed`, or `unsafe`).

For sharded and non-sharded segment-backed collections, a `$group` without a
materialized sidecar returns `group_sidecar_not_materialized` and starts a
background build; retry after `group_sidecar` reports `ready`, or opt into a
general scan with `NONODB_AGGREGATE_ALLOW_SCAN=1`. Filtered `$match` + `$group`
plans, collections with open/unsealed buckets, and pipelines with a prefix
stage before `$group` other than `$match` (for example `$sort`/`$unwind`)
return the same typed error, because the unfiltered/sealed sidecar cannot serve
them. Stages after `$group` remain supported.

## group_sidecar

```json
{"op": "group_sidecar", "coll": "orders", "spec": {"_id": "$tenant", "n": {"$sum": 1}}, "start": true}
```

Sidecars are collection-scoped: two collections with the same pipeline in one
store have separate files/status. `start: true` registers the spec and starts a
background build; `start: false`
only reads progress. The response contains one status per shard (`state` is
`building`, `ready`, `error`, or `missing`, with `done`/`total` progress). A
ready sidecar is reused across restarts and updated incrementally for touched
or newly sealed buckets. Starting a build requires `write:<collection>`; status
requires `read:<collection>`.

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {"_id": "acme", "total": 4200, "n": 37}
    ]
  }
}
```

Read-only aggregation runs in one LMDB read snapshot and is allowed in the
read-only `batch` operation. A missing collection produces an empty `results`
array. `max_time_ms` bounds the pushed-down `find`/`count` phase and is
rechecked before and after the remaining pipeline; expiry returns the `timeout`
error code. `comment` is accepted for correlation but is not stored.

Group state is bounded by `NONODB_AGGREGATE_MAX_DOCS` and
`NONODB_QUERY_MAX_BYTES` (64 MiB by default). A pipeline that would exceed
either limit fails with `resource_exhausted` (HTTP 422) and leaves the daemon
running; add a selective `$match` before `$group`, lower the group cardinality,
or pre-aggregate. `cursor_aggregate` intentionally rejects blocking stages such
as `$group`, so it is not a workaround for high-cardinality grouping.

Pipelines ending in `$out` or `$merge` run in one writer transaction. The read
part of the pipeline is evaluated first, then the target writes are applied.
Any validation, uniqueness, or size error aborts the whole transaction. Write
stages are not allowed in a read `batch` or in a cursor aggregation.

### Supported stages

| Stage | Description |
|---|---|
| `$match` | Filter documents with the same filter language as `find` |
| `$project` | Include/exclude fields, rename fields, or compute expressions |
| `$addFields` / `$set` | Add or replace fields with expression results |
| `$unset` | Remove one field or an array of fields |
| `$unwind` | Expand an array into one document per element |
| `$group` | Group by an expression and compute accumulators |
| `$bucket` | Group values into explicit boundary buckets |
| `$bucketAuto` | Group values into a requested number of buckets |
| `$sortByCount` | Group by an expression and sort by descending count |
| `$replaceRoot` / `$replaceWith` | Replace each document with an evaluated object |
| `$sample` | Return a random sample of the requested size |
| `$facet` | Run multiple sub-pipelines over the same input documents |
| `$lookup` | Join documents from another collection |
| `$unionWith` | Append the result of another collection or sub-pipeline |
| `$graphLookup` | Recursively traverse references across a collection |
| `$setWindowFields` | Partition, sort, rank, window, and compute analytics |
| `$densify` | Generate missing values in a numeric or date range |
| `$fill` | Fill missing or null values with a value, `locf`, or linear interpolation |
| `$out` | Replace a collection with the pipeline result (terminal only) |
| `$merge` | Insert, merge, replace, or skip matching target documents (terminal only) |
| `$sort` | Sort by one or more fields |
| `$skip` | Skip documents |
| `$limit` | Limit documents |
| `$count` | Replace the stream with one document containing the row count |

A leading `$match` is pushed into the normal read path, so indexes and `_id`
ranges can be used before the remaining pipeline runs. The daemon also pushes
a contiguous prefix of `$sort`+`$skip`/`$limit`, simple `$project`, and `$skip`
into the query planner when stage order makes that safe. A lone `$count` after
`$match` is executed as a `count` instead of materializing documents.
`$sort` without a following `$limit` stays in the in-memory path, where the
plain sort is cheaper than a full-size TopK heap.

### Expressions

Field references use `"$field"` or `"$nested.path"`. `$$ROOT` / `$$CURRENT`
refer to the current document. Literals can be wrapped in `{"$literal": ...}`.

Supported operators:

- `$ifNull`, `$cond`
- `$add`, `$subtract`, `$multiply`, `$divide`
- `$concat`
- `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`

Projection follows MongoDB-style include/exclude rules. `{"_id": 0}` removes
`_id`; `{"alias": "$field"}` renames a field; `{"total": {"$sum": ...}}` is not
valid in `$project` (use `$group` for accumulators).

### Group accumulators

`$group` requires `_id` and accepts one accumulator per output field:

```json
{
  "$group": {
    "_id": "$tenant",
    "total": {"$sum": "$amount"},
    "average": {"$avg": "$amount"},
    "first": {"$first": "$created_at"},
    "last": {"$last": "$created_at"},
    "min": {"$min": "$amount"},
    "max": {"$max": "$amount"},
    "all_ids": {"$push": "$_id"},
    "unique_ids": {"$addToSet": "$_id"},
    "rows": {"$count": {}}
  }
}
```

`$sum` and `$avg` ignore non-numeric values. `$addToSet` deduplicates by JSON
value equality.

Statistical and financial accumulators:

```json
{
  "$group": {
    "_id": "$symbol",
    "median": {"$median": "$latency"},
    "p95": {"$percentile": {"input": "$latency", "p": [0.95]}},
    "sd": {"$stdDevPop": "$latency"},
    "hist": {"$histogram": {
      "input": "$latency", "boundaries": [0, 10, 50, 100]
    }},
    "vwap": {"$vwap": {"price": "$price", "volume": "$volume"}},
    "corr": {"$corr": {"x": "$a", "y": "$b"}},
    "reg": {"$regression": {"x": "$a", "y": "$b"}}
  }
}
```

- `$percentile` accepts `input` and `p` (one or more probabilities in
  `[0, 1]`), returning an array. Interpolation is linear between adjacent
  sorted values; an empty sample yields `null` for each probability.
- `$median` is `$percentile` at `p = 0.5` and returns a scalar.
- `$stdDevPop`/`$stdDevSamp` ignore missing/null/non-numeric/non-finite values
  and return `null` when no values are present (`$stdDevSamp` also needs two
  values). They use Welford's stable online algorithm.
- `$histogram` returns counts for half-open boundaries
  `[b[i], b[i+1])`; values below the first or at/above the last boundary are
  ignored, and fewer than two boundaries produce an empty count array.
- `$counterAgg` takes `{input, time}` and returns `delta`, `rate`, `irate`,
  `resets`, `last`, and `last_time`; a decrease is treated as a counter reset.
  Invalid/missing value/time pairs are skipped. Rates are per second and are
  `null` when fewer than two timestamps are available.
- `$gaugeAgg` takes `{input, time}` and returns trapezoidal `integral`,
  time-weighted `average`, `delta`, `first`, and `last`. Invalid/missing pairs
  are skipped; `average` is `null` without a positive time span.
- `$vwap` takes `{price, volume}`, uses only pairs where both values are numeric,
  and returns `null` when total volume is zero.
- `$corr`, `$covariance`, and `$regression` take `{x, y}` and use only complete
  numeric pairs. `$covariance` is the sample covariance (denominator `n - 1`);
  fewer than two pairs yields `null`. Correlation and regression return `null`
  when a variance is zero; regression returns `{slope, intercept}`.
- In `$setWindowFields`, accumulators use the active window frame; without an
  explicit frame the default is unbounded preceding through unbounded following.

### `$unwind`

```json
{"$unwind": "$tags"}
{"$unwind": {"path": "$tags", "preserveNullAndEmptyArrays": true, "includeArrayIndex": "tag_index"}}
```

### `$sort`

The object form is accepted:

```json
{"$sort": {"total": -1, "tenant": 1}}
```

Because JSON object key order is not guaranteed by all clients, the array form
preserves explicit multi-field order:

```json
{"$sort": [["total", -1], ["tenant", 1]]}
```

### `$lookup`

Joins documents from another collection:

```json
{
  "$lookup": {
    "from": "items",
    "localField": "sku",
    "foreignField": "sku",
    "as": "item"
  }
}
```

- `localField` may be an array; each element is matched against `foreignField`.
- A missing local field is treated as `null`, matching foreign documents whose
  field is `null` or missing.
- An optional `pipeline` runs on the matching foreign documents. A pipeline-only
  lookup (no `localField`/`foreignField`) scans the foreign collection and then
  applies the pipeline.
- `let` binds per-input-document variables that the sub-pipeline can read as
  `$$name`, including inside `$expr`.
- Nested `$lookup` stages are supported in the sub-pipeline.
- Missing foreign collections produce empty arrays.
- The result is written to `as` as an array. The aggregate intermediate-document
  limit still applies.

### `$unionWith`

Appends documents from another collection to the current pipeline result:

```json
{
  "$unionWith": {
    "coll": "archived_orders",
    "pipeline": [
      {"$match": {"status": "paid"}},
      {"$project": {"tenant": 1, "total": 1}}
    ]
  }
}
```

The shorthand form `{"$unionWith": "archived_orders"}` appends the whole
collection. Duplicates are preserved, and the union result is appended after
the current documents. A missing collection contributes no documents.
Sub-pipelines support the same read-only stages, including nested `$lookup` and
`$unionWith`; the intermediate-document limit applies to the combined result.

### `$graphLookup`

Recursively traverses references in another collection:

```json
{
  "$graphLookup": {
    "from": "employees",
    "startWith": "$reportsTo",
    "connectFromField": "reportsTo",
    "connectToField": "_id",
    "as": "managementChain",
    "maxDepth": 5,
    "depthField": "depth",
    "restrictSearchWithMatch": {"active": true}
  }
}
```

- `startWith` is evaluated per input document and may produce a scalar or an
  array of starting values.
- At each hop, documents where `connectToField` matches any current value are
  added to `as`; their `connectFromField` values become the next hop.
- `maxDepth` limits the number of hop expansions. `0` returns only the initial
  matches; omit it to traverse until no new documents are found.
- `depthField` adds the zero-based hop depth to each joined document.
- `restrictSearchWithMatch` filters candidates at every hop.
- Cycles are detected by joined document `_id`, so self-references and loops do
  not run forever.
- A missing foreign collection produces empty `as` arrays.
- The aggregate intermediate-document limit applies to each `as` result.

### `$setWindowFields`

Adds partitioned, sorted window calculations without collapsing documents:

```json
{
  "$setWindowFields": {
    "partitionBy": "$region",
    "sortBy": {"day": 1},
    "output": {
      "running": {"$sum": "$amount"},
      "sum3": {"$sum": "$amount", "window": {"documents": [-1, 1]}},
      "rank": {"$rank": {}},
      "dense": {"$denseRank": {}},
      "row": {"$documentNumber": {}},
      "previous": {"$shift": {"output": "$amount", "by": -1, "default": 0}}
    }
  }
}
```

- `partitionBy` is evaluated per document; omitted means one partition.
- `sortBy` accepts the normal sort object or `[field, direction]` pair array.
- Accumulators: `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`,
  `$addToSet`, and `$count`. The default frame is `["unbounded", "unbounded"]`
  (the whole partition); specify `["unbounded", "current"]` for a running total.
- `window.documents` accepts `unbounded`, `current`, or integer offsets for both
  bounds.
- `window.range` accepts `unbounded`, `current`, or numeric offsets. It requires
  exactly one `sortBy` field. Numeric sort fields use numeric offsets. Date sort
  fields require a `unit` (`year`, `quarter`, `month`, `week`, `day`, `hour`,
  `minute`, `second`, `millisecond`) and use calendar-aware offsets.
- Advanced analytics: `$expMovingAvg` (`input` plus `N` or `alpha`),
  `$derivative` (`input`, optional `unit`), and `$integral` (`input`, optional
  `unit`). `$expMovingAvg` follows partition order; `$derivative` and `$integral`
  require exactly one `sortBy` field and accept a `documents` or `range` window.
- Ranking operators: `$rank`, `$denseRank`, and `$documentNumber`, which require
  `sortBy`.
- `$shift` supports `output`, integer `by`, and optional `default`.
- Statistical accumulators (`$percentile`, `$median`, `$stdDevPop`,
  `$stdDevSamp`, `$histogram`, `$counterAgg`, `$gaugeAgg`) are also valid window
  outputs.
- `$returns` and `$logReturns` take an input expression and compare the current
  row with the previous row in partition order; the first row is `null`.
- Financial indicators: `$sma` (`input`, `period`), `$ema`, `$rsi` (`period`,
  default 14), `$bollinger` (`period`, optional `multiplier`, default 2),
  `$macd` (`fastPeriod` 12, `slowPeriod` 26, `signalPeriod` 9), and `$atr`
  (`high`, `low`, `close`, `period`). Bollinger and MACD return objects.
  All indicators follow partition order, ignore null/non-numeric inputs, and
  return `null` until enough observations exist. `$ema` seeds on the first
  value; `$macd` seeds its EMAs the same way and starts emitting when the slow
  EMA is available. SMA/Bollinger/ATR use the last `period` rows.
- Risk metrics: `$drawdown` and `$maxDrawdown` take a price input; `$sharpe`
  and `$sortino` take a returns input, optional `period` (default 14),
  `riskFree` (default 0), and `annualization` (default 1; its square root is
  applied). Sharpe uses population standard deviation; Sortino uses downside
  deviation against zero. Both return `null` when the deviation is zero.
- The aggregate intermediate-document limit still applies.

### `$marketSession`

Adds a session label from a timezone and session calendar:

```json
{
  "$marketSession": {
    "field": "ts",
    "timezone": "America/New_York",
    "sessions": [
      {"name": "NY", "start": "09:30", "end": "16:00", "days": [1,2,3,4,5]}
    ]
  }
}
```

Supported named zones are `America/New_York`, `Europe/London`,
`Europe/Warsaw`, `Asia/Tokyo`, and `UTC`; a numeric UTC offset in minutes is
also accepted. DST transitions are applied for the named zones. `days` uses
ISO weekdays (Monday = 1) and defaults to Monday–Friday. The output field is
`session` unless `output` is set. Set `bucket` to also emit a session bucket key
in the form `<local-date>:<session>`.

### `$timeBucketGapfill`

Fills missing time buckets and optional values:

```json
{
  "$timeBucketGapfill": {
    "field": "ts",
    "unit": "minute",
    "step": 1,
    "bounds": ["$date", "$date"],
    "partitionByFields": ["symbol"],
    "output": {"price": {"method": "locf"}, "rate": {"method": "linear"}}
  }
}
```

`bounds` may be `partition` (default), `full`, or an explicit
`[lower, upper]` pair. `output` accepts the same `value`, `locf`, and `linear`
methods as `$fill`; linear interpolation does not extrapolate. Rows are sorted
by partition fields and time before filling, so generated rows are placed in
chronological order.

### `$densify`

Adds documents for missing values in a numeric or date field:

```json
{
  "$densify": {
    "field": "ts",
    "partitionByFields": ["sensor"],
    "range": {"step": 1, "unit": "day", "bounds": "partition"}
  }
}
```

- `field` is a dotted path; `partitionByFields` is an optional array of paths.
- Without `unit`, `step` is a positive number and the field values must be
  numeric.
- With `unit`, `step` is a positive integer and the field values must be dates.
  Supported units are `year`, `quarter`, `month`, `week`, `day`, `hour`,
  `minute`, `second`, and `millisecond`.
- `bounds` is `partition` (default), `full`, or an explicit `[lower, upper]`
  pair. Bounds are inclusive. `full` uses the global minimum and maximum across
  all partitions.
- Generated documents contain the densified field and the partition fields.
  Existing documents are preserved, and existing values are not duplicated.
- A partition with no non-null values does not generate documents.
- The result must stay within the aggregate intermediate-document limit.

### `$fill`

Fills missing and null values within partitions:

```json
{
  "$fill": {
    "partitionBy": "$sensor",
    "sortBy": {"ts": 1},
    "output": {
      "status": {"value": "unknown"},
      "temperature": {"method": "linear"},
      "mode": {"method": "locf"}
    }
  }
}
```

- `partitionBy` is an expression; `partitionByFields` is an optional array of
  paths. They cannot be combined.
- `sortBy` uses the normal sort object. It is required for `linear`; `locf`
  uses the partition order when no sort is supplied.
- `value` fills missing or null fields with the evaluated expression.
- `locf` carries the previous non-null value forward. Values before the first
  non-null value are left unchanged.
- `linear` interpolates numeric values between known points using the first
  `sortBy` field as the x-axis. It supports numeric and date sort fields.
  Values before the first or after the last known point are not extrapolated.
- Non-null, non-numeric values in a `linear` output field return
  `invalid_query`.
- Each output field is computed from the input documents before any `$fill`
  results are written, so output fields do not depend on each other.

### `$out`

Replaces the target collection contents with the pipeline result:

```json
{
  "$out": "daily_totals"
}
```

- `$out` must be the last stage.
- The target may be a string or `{"coll": "...", "db": "..."}`. The database
  must be the current database; cross-database writes are not supported.
- The target documents are deleted and the new result documents are inserted in
  the same writer transaction. Existing indexes and collection settings are
  preserved.
- If the target does not exist, it is created as a one-shard columnar sharded
  catalog (the same default as `create_collection`).
- The source and target must be ordinary collections (standard or columnar).
  Writing to the internal `_events` collection is rejected.
- The response contains `results: []`, plus `target`, `deleted`, and
  `inserted` counters.

### `$merge`

Merges the pipeline result into an existing or new collection:

```json
{
  "$merge": {
    "into": "customers",
    "on": "email",
    "whenMatched": "merge",
    "whenNotMatched": "insert"
  }
}
```

- `$merge` must be the last stage.
- `into` accepts a collection name or `{"coll": "...", "db": "..."}` in the
  current database.
- `on` is a field name or array of field names. It defaults to `_id`. Fields
  other than `_id` require an existing unique index on exactly those fields.
- `whenMatched` defaults to `merge`:
  - `merge` — add or overwrite the result's top-level fields, preserving other
    existing fields;
  - `replace` — replace the matched document, preserving its `_id`;
  - `keepExisting` — leave the matched document unchanged;
  - `fail` — return `invalid_query`.
- `whenNotMatched` defaults to `insert`:
  - `insert` — insert the result document;
  - `discard` — skip it;
  - `fail` — return `invalid_query`.
- A result document that contains `_id` must use the same `_id` as a matched
  target document. Changing `_id` is rejected.
- `whenMatched` may be a pipeline. It runs on the existing target document as
  the root, with `$$new` bound to the incoming result document. Only `$set`/
  `$addFields`, `$project`, `$unset`, and `$replaceRoot`/`$replaceWith` are
  allowed. The pipeline must produce one object and cannot change `_id`.
- `let` defines variables available as `$$name` in a `whenMatched` pipeline.
  Values are evaluated against each incoming result document.
- The response contains `results: []`, plus `target`, `matched`, `modified`,
  `inserted`, and `skipped` counters.

### Limits

- At most **100,000 documents** may exist in an intermediate result. The call
  returns `invalid_query` if the limit is exceeded.
- The normal request timeout (30 seconds by default) applies.
- Response size is still limited by the HTTP response path and the client's
  practical memory; use `$limit` and `$project` for large collections.
- Not supported: `$redact` and arbitrary JavaScript.

## sql

Runs a SQL `SELECT`, `INSERT`, `UPDATE`, or `DELETE`. A `SELECT` reads one collection plus at most one joined collection. The collection names are parsed from the statement for authorization.

```json
{
  "op": "sql",
  "query": "SELECT team, COUNT(*) AS n, SUM(score) AS total FROM users WHERE age >= $1 GROUP BY team ORDER BY total DESC LIMIT 10",
  "params": [18]
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {"team": "core", "n": 3, "total": 60},
      {"team": "kernel", "n": 2, "total": 30}
    ]
  }
}
```

Supported clauses and limitations are documented in [SQL queries](sql.md):

- `SELECT [DISTINCT]`, `*`, aliases, `CASE`, scalar functions, and arithmetic;
- `WHERE` with comparisons, `AND`/`OR`/`NOT`, parentheses, `IN`, `BETWEEN`,
  `IS NULL`, and `LIKE`;
- `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, and `OFFSET`;
- one `[INNER] JOIN` or `LEFT [OUTER] JOIN ... ON a.field = b.field` for
  `SELECT`; the joined collection must be reachable and, on a sharded logical
  collection, must also be sharded;
- aggregate functions `COUNT`, `SUM`, `AVG`, `MIN`, and `MAX`, including their
  `DISTINCT` forms;
- positional parameters with `?` or `$1`;
- one collection per write, no `UNION`/CTE/subqueries/`INSERT ... SELECT`;
- `INSERT INTO collection (columns...) VALUES (...) [RETURNING ...]` with one or
  more rows;
- `UPDATE collection SET column = value... [WHERE ...] [RETURNING ...]`,
  including expressions;
- `DELETE FROM collection [WHERE ...] [RETURNING ...]`.

Simple field-only selects use the normal `find` path. Grouping, `DISTINCT`,
computed expressions, and `HAVING` use the aggregation pipeline. `INSERT`, `UPDATE`, and
`DELETE` run through the single writer in one isolated LMDB transaction and
return `inserted`/`inserted_ids`, `matched`/`modified`, or `deleted` inside
`results`. `RETURNING *` or a field/expression list adds a `returned` array with
the inserted or updated documents, or the documents as they were before a
delete. Aggregate functions are not allowed in `RETURNING`.

`SELECT` is read-only and can be used in a read `batch`; write statements are
rejected there. `SELECT`, including its joined collection, requires
`read:<collection>`, while `INSERT`, `UPDATE`, and `DELETE` require
`write:<collection>`. Parse and planning errors return
`invalid_sql` (HTTP 400). A missing `FROM` collection returns an empty `results`
array for `SELECT`; a `JOIN` to a missing or non-sharded collection returns the
typed `unsupported_operation` instead of empty rows.

## explain_sql

Returns the selected plan for a SQL `SELECT`.

```json
{
  "op": "explain_sql",
  "query": "SELECT team, COUNT(*) AS n FROM users GROUP BY team HAVING COUNT(*) > 1",
  "params": []
}
```

For simple field-only selects this is the normal `find` explain object, including
`access_path`, `index`, `bounds`, `candidates`, `actual_matched`, and
`actual_returned`. For grouped, distinct, or computed queries it returns
`access_path` (`aggregation_group`, `aggregation_distinct`, or `aggregation`)
and the generated `pipeline`.

`explain_sql` accepts only `SELECT`, is available in read `batch`, cacheable,
and requires `read:<collection>`.

## Cursors

Cursors page large result sets through `_id` keyset pagination. They keep
server memory bounded and do not hold an LMDB read transaction between requests.
Batch size defaults to 500 and is clamped to 1–1000.

### cursor_find

```json
{
  "op": "cursor_find",
  "coll": "events",
  "filter": {"tenant": "acme"},
  "projection": {"type": 1, "at": 1},
  "sort": [["_id", 1]],
  "skip": 0,
  "limit": 100000,
  "batch_size": 500,
  "comment": "export",
  "max_time_ms": 5000,
  "hint": "tenant"
}
```

`sort` must be omitted/empty or contain exactly one `_id`/`$natural` field with
`1` or `-1`. Use a regular `find` for arbitrary sorts. `limit` is the total number of
documents the cursor may return, not a batch size. `comment`, `max_time_ms`, and
`hint` are stored with the cursor and applied to every page request.

### cursor_aggregate

```json
{
  "op": "cursor_aggregate",
  "coll": "events",
  "pipeline": [
    {"$match": {"tenant": "acme"}},
    {"$project": {"type": 1, "at": 1}}
  ],
  "batch_size": 500,
  "comment": "export",
  "max_time_ms": 5000
}
```

Cursor aggregation supports an optional leading `$match`, document-local
stages (`$project`, `$addFields`/`$set`, `$unset`), and `$group`.
`$group` is evaluated by streaming source documents in `_id` batches, so it is
not limited by `NONODB_AGGREGATE_MAX_DOCS`; group state still respects
`NONODB_QUERY_MAX_BYTES`. A `$sort` before `$group` is accepted and buffered.
Stages after `$group` (`$sort`, `$limit`, `$skip`, `$count`, projections, and
other read-only stages) run over the grouped result before paging. Other
blocking stages before `$group`, write stages, and `$out`/`$merge` remain
unsupported in a cursor.

`comment` and `max_time_ms` are stored with the cursor and applied to every
page request. The deadline covers the `$match`/page `find` and is checked after
the document-local stages.

`$facet` accepts an object whose values are sub-pipelines and returns one
document containing an array of results for each name. `$sample` is random and
does not have a deterministic order. `$replaceRoot`/`$replaceWith` fail if the
expression does not evaluate to an object. `$bucket` requires strictly ascending
boundaries and an optional `default` for values outside them. `$bucketAuto`
supports `groupBy`, `buckets`, and `output`; the `granularity` option is not
implemented.

Both cursor operations return the first page:

```json
{
  "cursor_id": 7,
  "docs": [{"_id": "a", "type": "login"}],
  "has_more": true
}
```

### get_more

```json
{"op": "get_more", "cursor_id": 7, "batch_size": 500}
```

Returns `{cursor_id, docs, has_more, resume_token}`. A cursor is
single-consumer: concurrent `get_more` calls return `cursor_busy`. Idle
cursors expire after five minutes. A `resume_token` records the page position,
the plan and the sharded catalog revision. Replaying the same token returns the
same page; a token minted before a shard was added/resharded/dropped, or before
the query plan changed, is rejected with `cursor_not_found` instead of paging a
stale position. A malformed token returns `invalid_cursor`.

### close_cursor

```json
{"op": "close_cursor", "cursor_id": 7}
```

Returns `{cursor_id, closed}`. Closing an unknown or already-closed cursor is
not an error. Cursors are isolated by principal and are not supported for vault
collections.

## Filters

A filter is a JSON object. Multiple fields are combined with AND. An empty
object, `null`, or an omitted filter matches every document.

### Field conditions

| Condition | Meaning |
|---|---|
| `{"a": 1}` | Equality |
| `{"a": null}` | Field is `null` **or missing** |
| `{"a": {"$eq": 1}}` | Equality |
| `{"a": {"$ne": 1}}` | Not equal |
| `{"a": {"$gt": 1}}` | Greater than |
| `{"a": {"$gte": 1}}` | Greater than or equal |
| `{"a": {"$lt": 1}}` | Less than |
| `{"a": {"$lte": 1}}` | Less than or equal |
| `{"a": {"$in": [1, 2]}}` | Equal to one of the values |
| `{"a": {"$nin": [1, 2]}}` | Equal to none of the values |
| `{"a": {"$exists": true}}` | Field is present |
| `{"a": {"$all": [1, 2]}}` | Array contains all listed values |
| `{"a": {"$size": 2}}` | Array has exactly this length |
| `{"a": {"$elemMatch": {...}}}` | At least one array element matches |
| `{"a": {"$regex": "^foo", "$options": "i"}}` | String matches a regular expression |
| `{"a": {"$type": "string"}}` | Value has a BSON type |
| `{"a": {"$not": {...}}}` | Negate a field condition |
| `{"a": {"$mod": [4, 1]}}` | Numeric remainder |
| `{"a": {"$bitsAllSet": [1, 3]}}` | All listed bits are set |
| `{"a": {"$bitsAnySet": 1}}` | At least one mask bit is set |
| `{"$expr": {"$gt": ["$a", "$b"]}}` | Evaluate an aggregation expression |
| `{"$jsonSchema": {...}}` | Validate the document against a JSON Schema subset |

### Missing fields and negation

Field-condition matching treats a missing field as `null` for equality:

- `{"a": null}` and `{"a": {"$eq": null}}` match when `a` is `null` **or absent**.
- `{"a": {"$ne": 1}}` matches when `a` is absent, because a missing field is not
  equal to `1`.
- `{"a": {"$ne": null}}` does **not** match when `a` is absent or `null`; it only
  matches documents where `a` is present and non-null.
- `{"a": {"$nin": [1, 2]}}` follows the same rule: missing fields match unless
  `null` is one of the listed values.

Use `$exists` when presence itself matters:

```json
{"a": {"$exists": true}, "a": {"$ne": null}}
```

This matches only documents where `a` is present and non-null. Use
`{"a": {"$exists": false}}` to match documents where `a` is absent.

### Logical operators

| Operator | Meaning |
|---|---|
| `{"$and": [f1, f2]}` | All filters match |
| `{"$or": [f1, f2]}` | At least one filter matches |
| `{"$nor": [f1, f2]}` | None of the filters match |
| `{"$not": f}` | Negate a filter (top level) |

### Expressions with `$expr`

`$expr` evaluates the aggregation expression language against the current
document, so filters can compare fields or compute values:

```json
{"$expr": {"$gt": ["$spent", "$budget"]}}
{"$expr": {"$eq": [{"$add": ["$subtotal", "$tax"]}, "$total"]}}
```

Missing fields evaluate to `null`. Invalid expressions and runtime errors (for
example division by zero) do not match the document. `$expr` conditions are
always applied by the matcher; indexes may still narrow the candidates using
ordinary field conditions in the same filter.

The expression evaluator supports comparison and boolean operators, arithmetic
(`$add`, `$subtract`, `$multiply`, `$divide`, `$mod`, `$pow`, `$abs`, `$ceil`,
`$floor`, `$round`), `$cond`, `$switch`, `$ifNull`, `$let`, `$map`, `$filter`,
`$reduce`, `$in`, `$isArray`, `$arrayElemAt`, `$slice`, `$concatArrays`,
`$objectToArray`, `$arrayToObject`, `$mergeObjects`, string operators
(`$concat`, `$toLower`, `$toUpper`, `$substr`, `$substrCP`, `$strLenCP`,
`$split`, `$indexOfCP`, `$trim`/`$ltrim`/`$rtrim`), `$regexMatch`, `$min`,
`$max`, `$type`, and `$literal`. Date operators are `$dateAdd`,
`$dateSubtract`, `$dateDiff`, `$dateTrunc`, `$dateToString`, `$dateFromString`,
`$dateFromParts`, and `$dateToParts`; time zones use UTC, fixed offsets such as
`+02:00`, or IANA identifiers such as `Europe/Warsaw`. Variables use `$$name`
or `$$name.path` syntax inside `$let`, `$map`, `$filter`, and `$reduce`.

`$dateFromString` accepts RFC 3339, custom formats such as `%d/%m/%Y %H:%M:%S`,
and naive input when `timezone` is provided. IANA zones apply daylight-saving
transitions for date arithmetic and formatting.

Regex operands are accepted inside `$in`, `$nin`, and `$all`:

```json
{"name": {"$in": [{"$regex": "^Al"}]}}
{"tags": {"$all": [{"$regex": "^prod-"}]}}
```

### `$jsonSchema`

`$jsonSchema` filters documents using a JSON Schema subset. Missing fields only
fail when listed in `required`; property schemas apply when the field exists.

```json
{"$jsonSchema": {
  "bsonType": "object",
  "required": ["name", "age"],
  "properties": {
    "name": {"bsonType": "string", "minLength": 2, "pattern": "^A"},
    "age": {"bsonType": "number", "minimum": 18},
    "tags": {"bsonType": "array", "items": {"bsonType": "string"}}
  }
}}
```

Supported keywords: `bsonType`, `required`, `properties`, `patternProperties`,
`additionalProperties`, `items`, `enum`, `const`, `minLength`, `maxLength`,
`pattern`, `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`,
`multipleOf`, `minItems`, `maxItems`, `uniqueItems`, `minProperties`,
`maxProperties`, `allOf`, `anyOf`, `oneOf`, and `not`. Invalid schema shapes,
type names, and regexes are rejected before the query runs. Unknown JSON Schema
keywords are ignored.

### Dates

Dates are values, not strings. Use Extended JSON in the document and in the
filter operand:

```json
{
  "op": "find",
  "coll": "events",
  "filter": {
    "created_at": {
      "$gte": {"$date": "2026-01-01T00:00:00Z"},
      "$lt": {"$date": "2026-02-01T00:00:00+01:00"}
    }
  }
}
```

Standard `$eq`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, and `$nin` compare dates
by instant. Different RFC 3339 offsets for the same instant are equal. Date
values do not match string values. See [Dates and time zones](dates.md).

### Numbers and decimals

Ordinary JSON numbers, Decimal128, and special doubles share one numeric type
bracket. Use Extended JSON for decimals:

```json
{
  "op": "find",
  "coll": "products",
  "filter": {
    "price": {
      "$gte": {"$numberDecimal": "10.00"},
      "$lt": {"$numberDecimal": "100.00"}
    }
  }
}
```

`{"$numberDecimal": "199.99"}` is a Decimal128 value; `NaN`, `Infinity`, and
`-Infinity` are also accepted. `{"$numberDouble": "NaN"}`, `"Infinity"`, and
`"-Infinity"` represent non-finite double values that JSON numbers cannot
express. `{"$numberInt": "42"}` and
`{"$numberLong": "9007199254740993"}` preserve their BSON integer type.
Integer comparison and index keys are exact, including values above `2^53`.
See [Numbers and decimals](numerics.md).

### BSON scalar types and `$type`

Use Extended JSON for binary, UUID, ObjectId, Timestamp, and key sentinel values:

```json
{"payload": {"$binary": {"base64": "YQ==", "subType": "00"}}}
{"payload": {"$uuid": "00112233-4455-6677-8899-aabbccddeeff"}}
{"ref": {"$oid": "000000000000000000000001"}}
{"at": {"$timestamp": {"t": 1700000000, "i": 7}}}
{"low": {"$minKey": 1}, "high": {"$maxKey": 1}}
```

`$uuid` is normalized to binary subtype `04`. ObjectId values are accepted both
as ordinary fields and as `_id`.

The `$type` operator accepts names, numeric BSON codes, or an array:

```json
{"op": "find", "coll": "items", "filter": {"payload": {"$type": "binData"}}}
{"op": "find", "coll": "items", "filter": {"ref": {"$type": ["objectId", 2]}}}
```

Type names include `double`, `string`, `object`, `array`, `binData`,
`objectId`, `bool`, `date`, `null`, `int`, `timestamp`, `long`, `decimal`,
`minKey`, and `maxKey`; `number` matches any numeric type. Arrays match when the array itself or any element has
the requested type. See [BSON scalar types](bson-types.md).

### Regular expressions

`$regex` accepts a pattern string and optional `$options`:

```json
{"name": {"$regex": "^ada", "$options": "i"}}
{"tags": {"$regex": "^rus"}}
```

Supported options are `i` (case-insensitive), `m` (multiline), `s` (dot
matches newline), `x` (ignore whitespace), and `u` (Unicode; already the
default). Arrays match when any string element matches. Only string values can
match; missing fields, numbers, booleans, dates, binary, and ObjectId values do
not.

The compiled-pattern form is also accepted:

```json
{"name": {"$regex": {"$regularExpression": {"pattern": "^ada", "options": "i"}}}}
```

Patterns use Rust's non-backtracking regex engine and are limited to 4 KiB.
Invalid patterns or options return `invalid_query`. Case-sensitive patterns
anchored with `^` can use a string-index prefix range; the residual matcher
still verifies every candidate.

### Arrays

`$all` requires the field to contain every listed value:

```json
{"tags": {"$all": ["rust", "lmdb"]}}
```

`$all` is equivalent to equality for a single value, so a scalar field also
matches. An empty `$all` matches nothing.

`$size` requires an exact array length:

```json
{"tags": {"$size": 2}}
```

`$elemMatch` requires at least one array element to satisfy all conditions.
For scalar elements, use field operators; for object elements, use a normal
filter:

```json
{"scores": {"$elemMatch": {"$gte": 8, "$lt": 10}}}
{"items": {"$elemMatch": {"sku": "x", "qty": {"$gt": 5}}}}
```

Malformed arguments return `invalid_query`: `$all` must be an array, `$size` a
non-negative integer, and `$elemMatch` an object. Multikey indexes serve array
equality, `$all`, ranges, and simple `$elemMatch` conditions; `$size` still
requires a scan. Regex values inside `$all`/`$elemMatch` are not supported.

### Semantics

- **Numbers compare by value and exactly.** `30` equals `30.0`; Decimal128 and
  other numeric types participate in the same bracket. Large integers are not
  rounded through `f64`.
- **Type-aware ranges.** A numeric `$gt` does not match strings or booleans.
- **Dates compare by instant.** Offsets are ignored after parsing; date and
  string values remain different types.
- **Missing fields are `null` for equality.** `{"missing": null}` matches absent
  fields; `$exists` distinguishes present `null` from absent.
- **Array membership.** `{"tags": "rust"}` matches a document where `tags` is
  `["rust", "lmdb"]`.
- **Nested paths.** Dots traverse nested objects (`{"a.b.c": 7}`) and arrays
  of objects (`{"items.price": {"$gte": 10}}`).
- **No `$where` operator, and the HTTP/core query language has no `$text`
  operator.** Full-text search is a separate operation. The optional MongoDB
  wire listener accepts `$text` with MongoDB-style text indexes.

## Projection

Projection is an include/exclude map. Dotted paths build nested output and
traverse arrays of objects:

```json
{
  "user.name": 1,
  "items.sku": 1,
  "_id": 0
}
```

- If any non-`_id` field has a truthy value, the projection is inclusive.
- Otherwise it is exclusive; listed paths are removed, including fields inside
  array elements.
- `_id` is included by default. `"_id": 0` excludes it.
- `$slice` returns a prefix/suffix of an array or a window:
  `{"tags": {"$slice": 3}}`, `{"tags": {"$slice": -2}}`, and
  `{"items.tags": {"$slice": [2, 3]}}`.
- `$elemMatch` projection returns the first array element matching the
  condition: `{"items": {"$elemMatch": {"qty": {"$gt": 5}}}}`.
- Positional `$` returns the first array element selected by the query filter:
  `{"items.$": 1}` with `{"items.qty": {"$gt": 5}}`. The positional path must
  be the final path segment.
- `$meta` supports `textScore`/`searchScore` (from `_score`),
  `indexKey` (from `_indexKey`), and `sortKey` (from `_sortKey`). NonoDB does
  uses the `_score` produced by native search; documents without `_score`
  project `textScore` as `0.0`.
- Covering indexes can satisfy a top-level inclusive projection using indexed
  and `include`d fields without fetching the document. Nested and positional
  projections fetch the full document.

## Sorting

`sort` is an array of pairs:

```json
"sort": [["priority", -1], ["created_at", 1]]
```

Directions: `1` ascending, `-1` descending. Missing values and `null` sort
first, matching MongoDB. Equal keys are ordered deterministically by `_id`.

An index can serve the sort when the requested sort matches the full index field
order and its per-field directions, or when every direction is inverted for a
reverse index scan. Mixed-direction compound indexes therefore sort without a
top-K fallback. A multikey sort uses the lowest array element for ascending
order and the highest for descending order, with same-document duplicates
removed. Otherwise nonodb performs a scan and bounded top-K sort. Full-collection
sorts and selective unsorted scans are parallelized for shallow queries.

---

## create_index

`create_index` and `create_indexes` apply to standard, columnar, and time-series
collections. Time-series indexes use per-bucket posting lists and maintain
unique constraints by `(locator, seq)`; see
[`docs/timeseries.md`](timeseries.md#secondary-indexes) for storage and
lifecycle details.

Single-field index:

```json
{"op": "create_index", "coll": "users", "field": "email", "unique": true}
```

Compound index with covering fields:

```json
{
  "op": "create_index",
  "coll": "events",
  "fields": ["tenant", "kind", "created_at"],
  "unique": false,
  "include": ["payload", "status"]
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "created": "tenant+kind+created_at",
    "fields": ["tenant", "kind", "created_at"],
    "unique": false,
    "include": ["payload", "status"]
  }
}
```

### describe_collection

Returns the stored profile, TTL, time-series settings, row/series/bucket stats,
and indexes without guessing from the create response.

```json
{"op": "describe_collection", "coll": "bars"}
```

The result includes `profile` (`standard`, `vault`, or `timeseries`),
`encryption` for `vault`, `ttl_seconds`, `ttl_field`,
`purge_history`, `timeseries`, `last_ttl_run`, `stats`, and an `indexes` array.
The encryption policy never includes a key or key material. For time-series collections `ttl_seconds` is
the effective `expireAfterSeconds` retention applied to the time field.
`last_ttl_run` is the RFC 3339 timestamp of the latest retention pass for that
collection, or `null` before the first pass.

### create_indexes

Creates several indexes in one collection scan. Parsing and key encoding run in
parallel; all index writes still happen in one LMDB write transaction.

```json
{
  "op": "create_indexes",
  "coll": "events",
  "indexes": [
    {"field": "tenant", "unique": false},
    {"fields": ["tenant", "created_at"], "unique": false},
    {"field": "tags", "include": ["status"]}
  ]
}
```

Response:

```json
{"ok": true, "result": {"created": ["tenant", "tenant+created_at", "tags"]}}
```

Each entry accepts either `field` or `fields`, plus optional `name`,
`directions`, `unique`, `sparse`, `partial_filter_expression`, and `include`.
`fields` accepts names (`["tenant","created_at"]`) or MongoDB-style pairs
(`[["tenant",1],["created_at",-1]]`); pair directions override `directions`.
Use this for migrations that add
multiple indexes at once; it avoids re-reading and re-parsing the whole
collection for every index.

Rules:

- Provide either `field` (single) or `fields` (ordered list). `fields` is
  preferred for new code.
- Without `sparse`, a missing field is indexed as `null`; a plain unique index
  therefore allows only one document with that key absent or `null`.
- `sparse: true` omits documents where a single-field key is absent. A compound
  sparse index stores `null` for absent fields and omits a document only when
  every key is absent. Missing fields are not treated as `null` for sparse
  unique checks.
- `partial_filter_expression` is a document using the normal query language. A
  document is indexed only when it matches the expression. A partial index is
  used only when the query explicitly includes the same predicate (equality,
  `$eq`, or `$in`); otherwise NonoDB falls back to a collection scan. A hint
  that selects a partial index without its predicate fails instead of silently
  returning incomplete results. `$where`, `$text`, `$expr`, and `$jsonSchema`
  are rejected in partial filters.
- Without `name`, the index name is the fields joined by `+`. A supplied
  MongoDB-style name is stored and returned by `list_indexes`.
- `directions` is optional; when present it must contain one `1` or `-1` per
  field. Newly created and reindexed indexes encode descending fields into key
  order, so mixed-direction compound indexes can serve matching sorts. Indexes
  created by older versions keep valid ascending storage and can be rebuilt with
  the reindex operation to gain direction-aware ordering.
- Indexable values are string, number, Decimal128, special doubles, boolean,
  Extended JSON dates, binary/UUID, and ObjectId. Ordinary objects remain
  unindexed, but arrays create multikey entries: one key per scalar element.
  Dotted fields expand arrays of objects, so an index on `items.price` indexes
  every `price` value.
- A compound index may contain at most one array field. Parallel arrays are
  rejected during index creation or write with `invalid_query`.
- A unique index enforces uniqueness of the full key. For compound indexes,
  that means the combination, not each field individually. A unique multikey
  index accepts repeated elements within the same document (`tags: ["x","x"]`)
  but rejects the same key in another document.
- A sparse index omits documents where the key is absent. For a single-field
  index this means many documents may omit the field, and a unique sparse index
  only checks documents where it is present. A compound sparse index stores
  `null` for absent fields and omits a document only when every key is absent.
- `partial_filter_expression` indexes only documents matching the expression.
  Unique partial indexes allow duplicates outside the predicate. The planner
  uses a partial index only when the query explicitly repeats the predicate
  with equality, `$eq`, or `$in`; otherwise it falls back to a collection scan.
  Hints that omit the predicate fail instead of returning incomplete results.
  `$where`, `$text`, `$expr`, and `$jsonSchema` are rejected.
- Creating an index on an existing collection performs a synchronous backfill.
  Writers are blocked while the backfill write transaction is active.
- `include` copies extra fields into index values for covering projections.
  Included fields are not part of the index key or uniqueness constraint.
- Indexes are maintained transactionally on insert, update, and delete.
- Dates are indexed by instant and support normal range plans, sorting, and
  unique constraints. No index type annotation is required.
- Numbers use an exact, order-preserving variable-length decimal encoding.
  Decimal128 shares the numeric type tag, so `1`, `1.0`, and
  `NumberDecimal("1")` share a key.
- Standard and columnar index keys, and GeoJSON indexes on time-series
  collections, end with a compact tagged `_id` suffix and length trailer:
  ordinary string ids use `0x00` plus UTF-8 bytes, ObjectId ids use `0x01` plus
  12 raw bytes. Indexes without `include` store an empty value; covering
  indexes keep the JSON value with `id` and `inc`. With `include` the key also
  keeps the compact id suffix. Non-geo time-series inner indexes instead store
  posting bitmaps keyed by `[0x00, 0x00] ++ encoded value ++ 22-byte locator`;
  they do not use the compact id suffix or empty value.
- Index format version 5 adds multikey array entries; version 6 adds compact
  key ids, empty non-covering values, and variable-length numeric keys, which
  substantially reduces index size. Indexes older than format 6 are ignored by
  the planner, unique enforcement, and index maintenance, and writes skip them;
  an explicit hint on an old-format index returns an error instead of being
  ignored. Their stored data is left untouched until `reindex` (or drop and
  recreate) rebuilds them. `create_indexes` with an identical definition also
  rebuilds an old-format index in the current format on a single collection,
  and sharded `create_index`/`create_indexes` does the same on every shard. See
  [BSON scalar types](bson-types.md).
- Multikey filter ranges deduplicate document ids. `$all` intersects one index
  range per value, and `$elemMatch` can use a dotted index on the matching
  element path. `$size` still requires a scan.

### reindex

Rebuild every secondary, text, fuzzy, and vector index on one collection from
the current documents:

```json
{"op": "reindex", "coll": "events"}
```

Response:

```json
{
  "ok": true,
  "result": {
    "reindexed": "events",
    "secondary": ["tenant", "tenant+created_at"],
    "text": ["body"],
    "fuzzy": ["name"],
    "vector": ["embedding"]
  }
}
```

`reindex` drops and recreates each existing index definition in a single write
transaction. It is the one-click migration path after an index-format upgrade or
when index data is suspected to be incomplete. The `text` and `fuzzy` arrays
contain search-index names; native single-field helpers name the index after the
field, while MongoDB-style text indexes keep their declared name and fields.
The operation scans every
document and blocks writers for the duration; it does not change index
definitions, uniqueness, `include`, `geo`, vector dimensions, or metrics. If the
rebuild fails, the transaction rolls back and the previous indexes remain
usable.

Use `create_indexes` when adding new indexes, and `reindex` when rebuilding the
existing set.

### Geo index

Create a single-field GeoJSON point index:

```json
{"op": "create_index", "coll": "places", "field": "loc", "geo": true}
```

Documents use a GeoJSON `Point`:

```json
{"_id": "waw", "loc": {"type": "Point", "coordinates": [21.01, 52.23]}}
```

The `create_indexes` form accepts the same `geo` flag:

```json
{"op": "create_indexes", "coll": "places",
 "indexes": [{"field": "loc", "geo": true}]}
```

Geo indexes must have exactly one field and cannot be unique or covering.
They are maintained transactionally on insert, update, and delete.

## Geospatial queries

`$near` / `$nearSphere` returns matches ordered by distance. Distances are in
meters and use a spherical Earth model:

```json
{
  "op": "find",
  "coll": "places",
  "filter": {
    "loc": {
      "$near": {
        "$geometry": {"type": "Point", "coordinates": [21.01, 52.23]},
        "$minDistance": 0,
        "$maxDistance": 5000
      }
    }
  },
  "limit": 20
}
```

With `$maxDistance`, a matching geo index narrows the candidate cells. Without
`$maxDistance`, the query still returns distance order but falls back to a
collection scan.

`$geoWithin` accepts:

```json
{"loc": {"$geoWithin": {"$box": [[20.0, 51.0], [22.0, 53.0]]}}}
{"loc": {"$geoWithin": {"$centerSphere": [[21.01, 52.23], 0.01]}}}
{"loc": {"$geoWithin": {"$polygon": [[20, 51], [22, 51], [22, 53], [20, 53]]}}}
{"loc": {"$geoWithin": {"$geometry": {"type": "Polygon", "coordinates": [[[20,51],[22,51],[22,53],[20,53],[20,51]]]}}}}
```

`$centerSphere` uses radians for its radius. `$geoIntersects` accepts
`{"$geometry": ...}` and matches point documents against the supplied geometry.

Geo index rules and limitations:

- Only GeoJSON `Point` documents are indexed. `Polygon` and `MultiPolygon`
  geometries are supported in query arguments.
- Point-in-polygon checks use lon/lat planar geometry; distance checks use
  haversine meters. This is accurate for ordinary city/region queries but is
  not a full spherical topology engine.
- A geo index uses a hierarchy of lon/lat grid cells. Large queries may choose
  a coarser level, so the residual filter always verifies the exact result.
- `$near` cannot be combined with an explicit `sort`.

## drop_index

```json
{"op": "drop_index", "coll": "users", "field": "email"}
```

For a compound index, pass the generated name (`"grp+age"`). Response:

```json
{"ok": true, "result": {"dropped": true}}
```

`dropped` is `false` if the index did not exist. The index contents are
removed and its reusable LMDB slot is returned to the pool.

## list_indexes

```json
{"op": "list_indexes", "coll": "users"}
```

Response:

```json
{
  "ok": true,
  "result": {
    "indexes": [
      {
        "field": "email",
        "fields": ["email"],
        "unique": true,
        "sparse": true,
        "partial_filter_expression": null,
        "include": [],
        "format": 6,
        "geo": false,
        "multikey_fields": [],
        "multikey_all_docs": true
      }
    ]
  }
}
```

`partial_filter_expression` is `null` when the index is not partial.
`multikey_fields` lists indexed fields that produced array entries.
`multikey_all_docs` is `true` only while every document has at least one entry,
which is required for an index to provide multikey sort order.

## Full-text indexes

Create, drop, and list:

```json
{"op": "create_text_index", "coll": "articles", "field": "body"}
{"op": "drop_text_index", "coll": "articles", "field": "body"}
{"op": "list_text_indexes", "coll": "articles"}
{"op": "index_status", "coll": "articles"}
```

Responses:

```json
{"ok": true, "result": {"created": "body", "kind": "text"}}
{"ok": true, "result": {"dropped": true, "kind": "text"}}
{"ok": true, "result": {"text_indexes": ["body"]}}
```

`index_status` returns active and recently finished backfills for the
collection:

```json
{
  "ok": true,
  "result": {
    "builds": [
      {
        "collection": "articles",
        "target": "body",
        "kind": "text",
        "processed": 420000,
        "total": 1000000,
        "finished": false,
        "started_at_ms": 1795125567954,
        "elapsed_ms": 13628
      }
    ]
  }
}
```

Text indexes cover exactly one field. The index is maintained in the same
transaction as document writes. Creation backfills existing documents
synchronously, so the create request returns only after the transaction
commits. Use `index_status` to observe a long build from another connection.
The Python client also exposes an asynchronous helper.

## Fuzzy indexes

```json
{"op": "create_fuzzy_index", "coll": "articles", "field": "title"}
{"op": "drop_fuzzy_index", "coll": "articles", "field": "title"}
{"op": "list_fuzzy_indexes", "coll": "articles"}
```

Fuzzy indexes cover exactly one field. Responses mirror text indexes:

```json
{"ok": true, "result": {"created": "title", "kind": "fuzzy"}}
{"ok": true, "result": {"fuzzy_indexes": ["title"]}}
```

## search

```json
{
  "op": "search",
  "coll": "articles",
  "field": "body",
  "query": "rust async \"zero copy\"",
  "filter": {"published": true},
  "skip": 0,
  "limit": 10
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {"_id": "...", "body": "...", "_score": 4.82}
    ]
  }
}
```

Semantics:

- The text index must exist; otherwise `invalid_query`.
- All positive terms must match (AND). BM25 ranks documents by relevance.
- Duplicate terms in the query are removed.
- Quoted phrases must occur as contiguous token sequences.
- `filter` is a residual document filter applied before pagination.
- `skip` and `limit` apply after filtering and phrase checks.
- `limit` defaults to 10 and is capped at 1,000.
- `_score` is added to each result. Higher is better.
- Tokenization lowercases and folds diacritics. `zazolc` matches `zażółć`.

## fuzzy

```json
{
  "op": "fuzzy",
  "coll": "articles",
  "field": "title",
  "query": "postgress",
  "max_distance": 2,
  "filter": {"published": true},
  "limit": 10
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {"_id": "...", "title": "PostgreSQL", "_distance": 1}
    ]
  }
}
```

Semantics:

- The fuzzy index must exist; otherwise `invalid_query`.
- Candidate generation uses shared trigrams; final ranking uses bounded
  Levenshtein distance.
- Distance is measured against the whole normalized field value or the closest
  token.
- `max_distance` defaults to 2.
- `_distance` is added to each result; lower is better.
- There is no `skip` parameter for fuzzy search.
- `limit` defaults to 10 and is capped at 1,000.
- At most 5,000 candidates are scored per query.
- String, boolean, and all numeric scalar values are searched, including
  `$numberInt`, `$numberLong`, `$numberDouble`, and `$numberDecimal`. Arrays,
  objects, dates, binary/UUID, and ObjectId values are skipped.

## Vector indexes

Create, drop, and list:

```json
{"op": "create_vector_index", "coll": "articles", "field": "embedding", "dims": 384, "metric": "cosine"}
{"op": "drop_vector_index", "coll": "articles", "field": "embedding"}
{"op": "list_vector_indexes", "coll": "articles"}
```

Responses:

```json
{"ok": true, "result": {"created": "embedding", "kind": "vector", "dims": 384, "metric": "cosine"}}
{"ok": true, "result": {"dropped": true, "kind": "vector"}}
{"ok": true, "result": {"vector_indexes": [{"field": "embedding", "dims": 384, "metric": "cosine", "format": 1, "ann": null}]}}
```

Semantics:

- `dims` is required and must be between 1 and 65,536.
- `metric` is `cosine` (default), `dot`, or `l2`.
- The document field must be a JSON array of exactly `dims` finite numbers.
  Missing, malformed, or wrong-length vectors are not indexed; writes still
  succeed.
- One vector per document per index is supported.
- The index is maintained in the same transaction as document inserts,
  updates, deletes, TTL expiry, and restores.
- Creating the index backfills existing documents synchronously.
- An optional immutable IVF sidecar can be built for unfiltered acceleration.
  Start the daemon with `NONODB_BUILD_VECTOR_ANN=1` to build missing sidecars,
  optionally limited by `NONODB_VECTOR_ANN_COLLECTIONS=collection-a,collection-b`.
  `NONODB_VECTOR_ANN_PROBE` controls the number of probed clusters (default 16).
  Vector writes are tracked in a small LMDB delta and merged into unfiltered
  ANN queries. After 4,096 changed ids, queries use the exact index until the
  sidecar is rebuilt.

## Graph

Graphs are ordinary node and edge documents plus a native adjacency index. Full
semantics, limits, and examples are in [Graph traversal](graph.md). The
operations are:

| `op` | Purpose |
|---|---|
| `set_graph` | Create/replace a definition and rebuild adjacency |
| `get_graph` | Read the definition (`null` when absent) |
| `drop_graph` | Remove the definition and clear adjacency |
| `reindex_graph` | Rebuild adjacency synchronously or start an online rebuild |
| `graph_rebuild_status` | Read online rebuild progress |
| `cancel_graph_rebuild` | Discard an in-progress online rebuild |
| `traverse` | BFS/DFS traversal with filters, projection, and vector seed |
| `neighbors` | One-hop filtered neighbors |
| `hybrid_search` | Vector seed + graph rerank |
| `shortest_path` | BFS hops or Dijkstra over edge weights |
| `all_shortest_paths` | Every shortest path, capped by `limit_paths`/`limit_nodes` |
| `graph_match` | Linear variable-length pattern with per-step filters |
| `graph_algorithm` | PageRank, degree centrality, components, label propagation, k-core, or degree distribution |
| `start_graph_job` | Start the same bounded algorithm in the background |
| `graph_job_status` | Read state, progress, timestamps, and error |
| `graph_job_result` | Read the completed result |
| `cancel_graph_job` | Request cooperative cancellation |
| `export_graph_job` | Atomically write a completed result to a collection |

```json
{"op":"traverse","coll":"nodes","start":["alice"],
 "direction":"out","labels":["KNOWS"],"max_depth":2,
 "algorithm":"bfs","tree":true}
```

Every traversal runs in one read snapshot. A node is expanded once; repeated
arrivals are marked with `"cycle":true`. Results include `nodes`, `edges`,
`truncated`, and `missing`. `start` and `seed` are mutually exclusive.
`edge_filter`, `node_filter`, `as_of`, and `projection` are supported.
Adjacency values store only a compact summary; full edge documents are fetched
for `include_edges` or `edge_filter`.

`neighbors` returns one-hop `{node, via}` entries. `hybrid_search` combines
vector scores with graph proximity and returns deterministic
`score`/`vector_score`/`graph_score` values. Online rebuilds keep the active
generation readable and mirror edge writes into the target generation until an
atomic swap.

```json
{"op":"shortest_path","coll":"nodes","start":"alice","target":"carol",
 "weighted":true,"max_depth":8}
```

`all_shortest_paths` returns all shortest paths with `limit_paths` and
`limit_nodes`; `weighted:true` uses Dijkstra. `graph_match` takes a `pattern`
array of `{direction, labels, min_hops, max_hops, edge_filter, node_filter}`
segments. `graph_algorithm` takes `kind` = `pagerank`, `degree_centrality`,
`connected_components`, `label_propagation`, `k_core`, or `degree_distribution`,
bounded by `limit`, `max_nodes`, `max_edges`, `max_memory_bytes`, and
`timeout_ms`; execution-budget overruns are explicit errors.

### Background analytics jobs

`start_graph_job` runs the same options in the background and returns a
`job_id`; `graph_job_status`, `graph_job_result`, and `cancel_graph_job` manage
that job. States are `queued`, `running`, `cancelling`, `exporting`, `completed`, `failed`,
and `cancelled`. Status includes a `progress` object with `phase`, `done`, and
`total`. Jobs are database-scoped, owner-isolated, and bounded to two concurrent
runs per database. `export_graph_job` atomically copies a completed result into
a target collection with deterministic ids; a failed export restores the result,
and a successful export consumes the in-memory
result.

Graph configuration requires admin scope on both collections; graph reads
require a read scope on the node **and** edge collections. Vault collections are
rejected as node or edge collections. The MongoDB
wire listener does not expose graph operations.

## Read-only Cypher

```json
{"op":"cypher","coll":"nodes",
 "query":"MATCH (n:Person) WHERE n.age > $age RETURN n.name AS name",
 "params":{"age":20}}
```

Returns `columns`, `rows`, `row_count`, and `truncated`. Write clauses and
arbitrary procedures are rejected. See [Read-only Cypher](cypher.md).

## vector_search

```json
{
  "op": "vector_search",
  "coll": "articles",
  "field": "embedding",
  "vector": [0.12, -0.03, 0.44],
  "filter": {"published": true},
  "skip": 0,
  "limit": 10
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {"_id": "...", "title": "...", "embedding": [0.12, -0.03, 0.44], "_distance": 0.08}
    ]
  }
}
```

Semantics:

- The vector index must exist; otherwise `invalid_query`.
- The query vector must have exactly the indexed `dims`.
- Without an IVF sidecar, search is exact and scans the whole index:
  `O(N × dims)` per query. With a sidecar, unfiltered queries probe the nearest
  clusters and are approximate. Filtered queries and queries after a vector
  write use the exact path. Recall depends on the data and `nprobe`.
- `_distance` is added to each result; lower is better:
  - `cosine`: `1 - cosine_similarity` (0 is identical),
  - `dot`: negative dot product,
  - `l2`: squared Euclidean distance.
- Results are sorted by `_distance`, then `_id`.
- `filter` is a normal document filter applied before final selection. If it is
  an exact `_id` or can use a secondary index with at most 50,000 candidates,
  the matching documents are checked first. Otherwise the vector index is
  scanned and candidates are checked until enough matches are found.
- A highly selective filter on an unindexed field can inspect most documents
  and approach a full collection scan. Create a secondary index for selective
  filters.
- `skip` and `limit` apply after ranking. `limit` defaults to 10 and is capped
  at 1,000.
- Vectors are stored in LMDB; no external vector service is used.

## search_all

Unified lexical, fuzzy, vector, and hybrid search:

```json
{
  "op": "search_all",
  "coll": "products",
  "mode": "hybrid",
  "query": "coffee grinder",
  "fields": ["title", "description"],
  "vector": [0.12, -0.03, 0.44],
  "vector_field": "embedding",
  "filter": {"status": "active"},
  "skip": 0,
  "limit": 20,
  "rrf_k": 60
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {
        "_id": "p1",
        "_score": 0.016393,
        "_sources": {
          "lexical:title": {"rank": 1, "score": 2.41},
          "vector:embedding": {"rank": 2, "distance": 0.08}
        }
      }
    ],
    "meta": {
      "mode": "hybrid",
      "rrf_k": 60,
      "candidate_count": 1,
      "sources": ["lexical:title", "vector:embedding"]
    }
  }
}
```

Semantics:

- `mode` is `lexical`, `fuzzy`, `vector`, or `hybrid`.
- `lexical`/`hybrid` need `query`; `vector` needs `vector`; `hybrid` needs
  both.
- `fields` selects text or fuzzy indexes. Empty means all indexes of that
  kind.
- `vector_field` is required when multiple vector indexes exist. With one
  vector index it is optional.
- `filter` is applied by each source before ranking and pagination.
- `skip` and `limit` apply after fusion. `limit` defaults to 10, cap 1,000.
- `_score` is reciprocal-rank fusion (`rrf_k`, default 60), not raw BM25 or
  distance. Source scores/distances are in `_sources`.
- `max_distance` applies to fuzzy mode; default 2.
- Existing `search`, `fuzzy`, and `vector_search` are unchanged.

See [Search and Atlas compatibility](search.md) for client examples and the
`$search` aggregation bridge.

## Document history

History is configured per collection and is stored separately from the current
collection. Searches, indexes, `find`, `count`, `update`, and
`delete` always operate on current documents only. Every write receives a
global monotonic `rev`; revisions for one document are therefore ordered but
not necessarily consecutive.

For a history-enabled collection, inserts, updates, and deletes record
revisions or delete tombstones. The history append is atomic with the
current-document change.

### history

```json
{
  "op": "history",
  "coll": "users",
  "id": "0b7f...",
  "limit": 50,
  "include_docs": true
}
```

Result, newest first:

```json
{
  "revisions": [
    {
      "rev": 1042,
      "op": "update",
      "at": 1710000000123,
      "deleted": false,
      "doc": {"_id": "0b7f...", "name": "Ala"}
    },
    {
      "rev": 1001,
      "op": "insert",
      "at": 1710000000000,
      "deleted": false,
      "doc": {"_id": "0b7f...", "name": "Alicja"}
    }
  ]
}
```

`limit` defaults to 50 and is capped at 1000. With `include_docs: false`,
metadata is returned without full documents.

### get_version

```json
{
  "op": "get_version",
  "coll": "users",
  "id": "0b7f...",
  "version": 1001
}
```

`rev` is accepted as an alias for `version`. The result is one revision object,
or `null` if that revision no longer exists. A deleted document has a tombstone
with `"deleted": true` and no document body.

History retention is configured per collection with `set_collection_history`.
`0` disables new history writes. The daemon maintenance worker submits bounded
pruning jobs to the single writer; pruning never scans history on the hot write
path.

### set_collection_history

```json
{"op":"set_collection_history","coll":"users","max_versions":50}
```

Sets how many revisions are retained per document in that collection. `0`
disables new history writes. Requires `admin:<collection>`.

### get_collection_history

```json
{"op":"get_collection_history","coll":"users"}
```

Returns `{"coll":"users","max_versions":50}`. Requires
`read:<collection>`.

## Automatic collection events

### set_collection_events

Configure automatic `insert`/`update`/`delete` events for a collection:

```json
{
  "op": "set_collection_events",
  "coll": "orders",
  "enabled": true,
  "ops": ["insert", "update"],
  "fields": ["status", "total"],
  "filter": {"payload.after.status": "paid"},
  "include_before": false,
  "include_after": true,
  "projection": {"status": 1, "total": 1}
}
```

`fields=[]` means any changed top-level field. With a non-empty list, `update`
events are emitted only when at least one listed field changed. `ops=[]` means
all operations. `filter` suppresses non-matching events before they are stored.
`include_before`/`include_after` and `projection` control the stored payload. Events are written atomically to `_events` as
`<collection>.<insert|update|delete>` documents. Vault collections are not
auto-evented.

### get_collection_events

Read the setting:

```json
{"op":"get_collection_events","coll":"orders"}
```

Response:

```json
{"coll":"orders","enabled":true,"fields":["status","total"]}
```

`set_collection_events` requires `admin:<collection>`;
`get_collection_events` requires `read:<collection>`. See
[Outbox events](events.md).

## Conditional subscriptions

Persistent subscriptions are logical rules. The daemon stores the rule and
enables the collection outbox; it never runs a filter, count or aggregation in
the write transaction. A separate subscription worker consumes the normal
`_events` outbox and evaluates the rule through the ordinary read API.

```json
{"op":"create_subscription","coll":"orders","name":"paid","ops":["insert","update","delete"],"filter":{"status":"paid"},"lease_seconds":600}
{"op":"renew_subscription","coll":"orders","name":"paid","lease_seconds":600}
{"op":"create_subscription","coll":"orders","name":"many","count":{"filter":{"total":{"$gt":100}},"gt":100}}
{"op":"create_subscription","coll":"orders","name":"high_once","filter":{"total":{"$gt":100}},"once":true,"cooldown_seconds":30}
{"op":"create_subscription","coll":"orders","name":"totals","aggregate":[{"$match":{"status":"paid"}},{"$group":{"_id":null,"total":{"$sum":"$total"}}}]}
{"op":"list_subscriptions","coll":"orders"}
{"op":"delete_subscription","coll":"orders","name":"paid"}
```

`filter` applies to the after document for insert/update and the before document
for delete. `count` is a global count over the logical collection state at worker
processing time; comparisons are `gt`, `gte`, `lt`, `lte`, `eq`, default `gt:0`.
`aggregate` is an arbitrary read-only pipeline (the normal supported stages;
`$out`/`$merge` are rejected). A non-empty aggregation result matches, and the
rows are carried in the event. `once:true` makes emission edge-triggered
(`false -> true`). `cooldown_seconds` sets a durable minimum interval between
emissions. `ops=[]` means all operations.

Events are stored in `_events` with default type `subscription.<name>` (or the
optional `event_type`) and payload fields `subscription`, `coll`, `op`, `before`,
`after`, `count`, `aggregation`, and `source_event_id`. They are appended by the
worker after the source write commits, so consumption is at-least-once; consumers
must be idempotent. They can be consumed with `watch`, `/v1/watch`, or
`EventConsumer`.

Persistent subscriptions are leased. `lease_seconds` defaults to `600`; the
client must call `renew_subscription` before expiry. Expired rules stop being
evaluated and are removed by the maintenance sweep. Expiry removes the rule only,
not existing `_events` documents. Run `python3 -m nonodb_worker.subscriptions_worker`
to keep rules firing; the daemon does not spawn the worker or evaluate it.

`create_subscription`, `renew_subscription`, and `delete_subscription` require
`admin:<collection>`; `list_subscriptions` requires `read:<collection>`. See
[Conditional subscriptions](subscriptions.md).

## Document TTL

TTL is optional. Read visibility is strict by default: a document is hidden
from reads as soon as its expiry passes. `NONODB_TTL_STRICT_READS=0` restores
legacy visibility for compatibility.

NonoDB supports insertion-based TTL (the default) and date-field TTL. An
explicit `_ttl` document field overrides both.

Collection default (insertion-based):

```json
{"op":"create_collection","coll":"sessions","ttl_seconds":86400}
```

```json
{"op":"set_collection_ttl","coll":"sessions","ttl_seconds":3600}
{"op":"set_collection_ttl","coll":"sessions","ttl_seconds":null}
{"op":"set_collection_ttl","coll":"sessions","ttl_seconds":3600,"purge_history":true}
{"op":"get_collection_ttl","coll":"sessions"}
```

Date-field TTL:

```json
{"op":"set_collection_ttl_after","coll":"sessions","field":"createdAt","ttl_seconds":86400}
{"op":"backfill_collection_ttl","coll":"sessions","field":"createdAt","ttl_seconds":86400,"after":null,"limit":1000,"dry_run":false}
```

`set_collection_ttl` response:

```json
{"ok":true,"result":{"coll":"sessions","ttl_seconds":3600,"purge_history":false}}
```

`set_collection_ttl_after` response:

```json
{"ok":true,"result":{"coll":"sessions","ttl_seconds":86400,"ttl_field":"createdAt","purge_history":false}}
```

`backfill_collection_ttl` response:

```json
{"ok":true,"result":{"coll":"sessions","field":"createdAt","dry_run":false,"result":{"scanned":1000,"updated":998,"cleared":2,"next_after":"s-1000","done":false}}}
```

Pass `next_after` as `after` until `done` is true. `dry_run: true` does not write
metadata. Backfill is idempotent, and the written per-document expiry is
replicated to replicas.

`get_collection_ttl` response:

```json
{"ok":true,"result":{"coll":"sessions","ttl_seconds":86400,"ttl_field":"createdAt","purge_history":false}}
```

Per-document override:

```json
{"op":"insert","coll":"sessions","doc":{"_id":"s1","user":7,"_ttl":300}}
```

Rules:

- `_ttl` overrides the collection default or date-field TTL; `_ttl: 0` or
  `null` disables expiry.
- A missing `_ttl` inherits the active collection mode; without either, the
  document does not expire.
- In date-field mode, only BSON/Extended JSON dates count. Missing, `null`, and
  non-date values never expire.
- `ttl_seconds` must be positive. `_ttl` accepts non-negative integers,
  including BSON int32/int64 values through the MongoDB wire listener.
  Negative, fractional, or non-numeric values return `invalid_ttl`.
- With insertion-based TTL, updates preserve the existing expiry unless the
  update result contains an explicit `_ttl`. In date-field mode, updates
  recompute expiry from the current date field. Replacement updates and upserts
  follow the same rule.
- `$unset` of `_ttl` does not clear an expiry; use `$set` with `0` or `null`.
- Expiry deletes the document through the normal write path and appends a
  history tombstone when history is enabled. With `purge_history: true`, stored
  revisions are deleted instead of adding a tombstone.
- Strict read filtering applies to the HTTP API, SQL, search paths, cursors,
  and the MongoDB wire listener. Open cursors and the read cache also respect
  the expiry boundary.
- Insertion-based TTL works for vault collections; the sweeper deletes the
  ciphertext without decrypting it. Date-field TTL is not supported for vault
  collections.

See [Document TTL](ttl.md) for maintenance, metrics, and operational details.

## Read batch

```json
{
  "op": "batch",
  "ops": [
    {"op": "find_one", "coll": "users", "filter": {"_id": "..."}},
    {"op": "count", "coll": "users", "filter": {"active": true}},
    {"op": "list_indexes", "coll": "users"}
  ]
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {"ok": true, "result": {"_id": "...", "name": "Ada"}},
      {"ok": true, "result": {"count": 12}},
      {"ok": true, "result": {"indexes": []}}
    ]
  }
}
```

Rules:

- Allowed operations: `find`, `find_one`, `lookup`, `explain_lookup`, `count`, `list_indexes`,
  `list_text_indexes`, `list_fuzzy_indexes`, `list_vector_indexes`,
  `list_collections`, `history`, `get_version`, `search`, `fuzzy`,
  `vector_search`.
- Every operation executes against **one** `RoTxn`, so the batch sees a single
  consistent snapshot.
- An error in one operation does not stop the others. Each result has its own
  `ok` and either `result` or `error`.
- A write operation is rejected per-operation with `invalid_query` and the
  message `only read ops are allowed in batch`.
- There is no transaction or snapshot shared with later requests.

## Atomic write batch

```json
{
  "op": "write_batch",
  "ops": [
    {"op": "insert", "coll": "users", "doc": {"_id": "u1", "name": "Ada"}},
    {"op": "update", "coll": "counters", "filter": {"_id": "hits"},
     "update": {"$inc": {"n": 1}}},
    {"op": "delete", "coll": "sessions", "filter": {"_id": "s1"}}
  ]
}
```

Response:

```json
{
  "ok": true,
  "result": {
    "results": [
      {"inserted_id": "u1"},
      {"matched": 1, "modified": 1, "upserted_id": null},
      {"deleted": 1}
    ]
  }
}
```

Rules:

- Allowed operations: `insert`, `insert_many`, `update`, `delete`.
- `update` supports `multi` and `upsert` inside the batch.
- The whole batch is executed in one LMDB write transaction. If any operation
  fails, the transaction is rolled back and no operation in the batch is
  visible.
- The error message identifies the failing operation by index:
  `write_batch operation 1 failed: ...`.
- `write_batch` is isolated from group commit. It does not share a transaction
  with unrelated requests, because its rollback must not affect them.
- Operations execute in order, and later operations in the same batch see
  earlier uncommitted changes. Use a read batch for independent reads.
- On a sharded collection the batch must fit one shard. A one-shard catalog
  accepts multi-operation batches over its collection; a multi-shard catalog
  accepts only a single `insert`/`insert_many` confined to one shard. Anything
  that would span shards or collections is refused before any write (see
  [Sharded collections](#sharded-collections)).

## create_collection

```json
{
  "op": "create_collection",
  "coll": "users"
}
```

Response:

```json
{"ok": true, "result": {"created": "users", "profile": "columnar", "ttl_seconds": null, "purge_history": false}}
```

New ordinary collections are always columnar and are created as a **sharded
catalog with one shard**. The storage engine is not a request option: omit
`profile` and the daemon creates the one-shard default
with the full one-shard API (atomic `write_batch`, upsert, unique non-`_id`
indexes, transactions, TTL, history, search, graph). The daemon adds shards
automatically when the configured target is exceeded; a collection spread over
more than one shard keeps per-shard write semantics and only `_id` as a global
unique index.

### Sharded create options

`sharded` is a supported optional create object. It sets the initial topology
for the same one-shard columnar default; it does not select `standard` or turn
sharding off:

```json
{"op": "create_collection", "coll": "events",
 "sharded": {"shards": 4, "shard_key": "hash", "map_size": 67108864}}
```

- `shards` is the initial shard count, from `1` to `NONODB_SHARD_MAX_COUNT`
  (default 64); `0`/too many are `invalid_query`/`shard_limit`. If the
  `sharded` object is present but `shards` is omitted, the daemon uses its
  default of **10** shards (`DEFAULT_SHARD_COUNT`); send `"shards": 1` for an
  explicit one-shard start.
- `shard_key` defaults to `hash`. `suffix` is an import/test helper and is
  refused unless `NONODB_ALLOW_SUFFIX_SHARD_KEY=1`; it is never allowed for
  `vault` or `timeseries`.
- `map_size` is per shard, defaults to `NONODB_MAP_SIZE`, and must be a positive
  multiple of the LMDB page size.
- Omitted `sharded` means one shard plus automatic growth. The option changes
  the starting plan, not the storage engine.

The daemon-managed system collections are the pinned-root exception:
`_jobs`, `_webhook_deliveries`, `_events` and `_webhooks` live in the database
root store as standard-profile collections, not as columnar catalogs. A
`sharded` create for `_jobs` or `_webhook_deliveries` is refused with
`pinned_queue_collection` and the implicit create-on-write path leaves them in
the root store. `_events` and `_webhooks` are opened through the root handle by
the event and webhook code, but the daemon does not refuse an explicit
`sharded` create for those two names: such a catalog is ignored by the writers
and a sharded `_events` cannot back a stream
(`sharded_events_stream_not_wired`). Treat both as root-only and do not create
them with `sharded`.

### Feature profiles

`profile` is still accepted for feature profiles only:

- `vault` — field-encrypted collection (requires an `encryption` policy).
- `timeseries` — time-bucketed collection (requires `timeseries` settings).
- `columnar` — explicit spelling of the default; accepted, never required.

### Legacy standard

`standard` is legacy. Existing standard collections remain fully readable and
writable, but no public path creates a new one:

- `profile: "standard"` is accepted as a legacy alias and creates columnar.
  The response reports `"profile": "columnar"` — the profile that was actually
  created. Clients that need the old storage type must migrate (see
  [Migrating data](migration.md#standard-to-columnar-migration)).
- An existing collection cannot be converted between profiles; the request
  fails with `vault_profile_immutable` and no data is rewritten in place.

A `vault` profile **requires** an `encryption` policy. Without one the request
fails with `invalid_query` and the message `profile vault requires an encryption
policy`. The policy needs a declared clear string `tenant_field` and a `fields`
table (see [Vault collections](vault.md)):

```json
{
  "op": "create_collection",
  "coll": "users",
  "profile": "vault",
  "encryption": {
    "tenant_field": "tenant_id",
    "fields": {
      "tenant_id": {"encrypted": false, "type": "string", "index": true},
      "email": {"encrypted": true, "type": "string", "search": "equality",
                "index": true, "normalize": "lower"},
      "profile": {"encrypted": true, "type": "json"}
    }
  }
}

```

```json
{"ok": true, "result": {"created": "users", "profile": "vault", "ttl_seconds": null, "purge_history": false}}
```

`vault` requires an `encryption` policy with a clear, declared `tenant_field`.
Unlisted fields are encrypted by default and encrypted fields are stored in
`_enc.fields`. See [Vault collections](vault.md).

```json
{
  "op": "create_collection",
  "coll": "users",
  "profile": "vault",
  "encryption": {
    "version": 1,
    "key_scope": "tenant",
    "tenant_field": "tenant_id",
    "fields": {
      "tenant_id": {"encrypted": false, "type": "string", "index": true},
      "user_id": {"encrypted": false, "type": "string", "index": true, "unique": true},
      "username": {"encrypted": false, "type": "string", "index": true},
      "email": {"encrypted": true, "type": "string", "search": "equality", "index": true, "normalize": "lower"}
    }
  }
}
```

With `search: "equality"`, `=`, `$eq`, and `$in` are rewritten to the hidden
`bidx` field and support unique and compound indexes. Range, sort, regex,
full-text, fuzzy, and vector queries on encrypted fields are rejected.

### rotate_vault_key

Re-encrypts the current tenant's fields and blind indexes using the keys in the
vault headers. Send `old,new` pairs in `X-NonoDB-Key-Id` and `X-NonoDB-Key`;
the request body carries no key material. Other tenants are untouched.

```http
X-NonoDB-Tenant: acme
X-NonoDB-Key-Id: acme:v1,acme:v2
X-NonoDB-Key: <base64-old-key>,<base64-new-key>
```

```json
{
  "op": "rotate_vault_key",
  "coll": "users",
  "dry_run": true
}
```

`dry_run: true` validates the old key against every document of the current
tenant and returns that count without writing. A real rotation returns
`rotated` equal to the number of rotated tenant documents and `dry_run: false`.

A `timeseries` profile requires a `timeseries` settings object with `timeField`;
see [Time-series collections](timeseries.md) for the bucketed columnar format,
codecs, and measured compression:

```json
{
  "op": "create_collection",
  "coll": "readings",
  "profile": "timeseries",
  "timeseries": {
    "timeField": "ts",
    "metaField": "device",
    "granularity": "seconds",
    "compression": "balanced"
  }
}
```

The columnar default accepts an optional `columnar` settings object. It keeps
the full standard API and groups rows into immutable buckets by `_id` hash:

```json
{
  "op": "create_collection",
  "coll": "events",
  "columnar": {
    "bucket_max_docs": 512,
    "bucket_max_bytes": 524288,
    "raw_row_threshold_bytes": 32768,
    "compression": "balanced"
  }
}
```

`raw_row_threshold_bytes` defaults to `32768`, accepts `0` (disable adaptive
raw rows) through `1048576`, and is also accepted as `rawRowThresholdBytes`.

The `profile` field also accepts `"columnar"` for older clients. It selects the
same single-environment columnar default; passing it is never required.

See [Columnar collections](columnar.md) for the storage format, parity,
operational behavior, and migration guidance.

### Columnar settings

`get_collection_columnar` returns stored settings and bucket statistics.
`set_collection_columnar` validates and replicates a replacement; the
`settings` key also accepts `columnar`.

```json
{"op": "get_collection_columnar", "coll": "events"}
```

```json
{"ok": true, "result": {"coll": "events", "profile": "columnar",
 "columnar": {"bucket_max_docs": 512, "bucket_max_bytes": 524288,
              "raw_row_threshold_bytes": 32768,
              "compression": "balanced"},
 "stats": {"buckets": 4, "sealed_buckets": 3, "open_buckets": 1,
           "rows": 1700, "raw_bytes": 0, "raw_rows": 0}}}
```

```json
{"op": "set_collection_columnar", "coll": "events",
 "settings": {"bucket_max_docs": 1024, "compression": "max",
              "raw_row_threshold_bytes": 0}}
```

```json
{"op": "compact_collection", "coll": "events"}
```

`compact_collection` is an online write operation that rewrites visible rows
into fresh sealed buckets or compact `.seg` files, folds update overlays,
discards tombstones, re-encodes raw staging buckets with the adaptive column
codecs, and migrates adaptive raw rows (`KEY_RAW_DOC`) into compact
buckets/segments when the current `raw_row_threshold_bytes` is `0` or larger
than the row's encoded size. `raw_bytes`/`raw_rows` in stats count adaptive
`KEY_RAW_DOC` sidecars only, excluding raw staging buckets and open rows. On a default sharded columnar collection it compacts every shard
and returns `{"coll": "events", "rows": N, "sharded": true,
"catalog_version": V}`; a legacy single-environment columnar collection returns
`{"coll": "events", "rows": N}`. It requires the collection `admin` scope and
uses the longer index-build request timeout.

The MongoDB wire `create` command accepts `columnar` with `bucketMaxDocs`,
`bucketMaxBytes`, `rawRowThresholdBytes`, and `compression`; `listCollections`
reports them under `options.columnar`. `rawRowThresholdBytes` accepts `0`
(disables adaptive raw rows) and rejects negative values or values above
`1048576`. `columnar` and `timeseries` are mutually exclusive.

### Time-series settings

`get_collection_timeseries` returns the stored settings and storage statistics; `set_collection_timeseries`
validates and replicates a replacement. `timeField`, `metaField`, and
`granularity` may only change while the collection is empty; bucket sizing,
compression, and `expireAfterSeconds` can change at any time.

```json
{"op": "get_collection_timeseries", "coll": "readings"}
```

```json
{"ok": true, "result": {"coll": "readings", "profile": "timeseries",
 "timeseries": {"time_field": "ts", "meta_field": "device",
                "granularity": "seconds", "compression": "balanced",
                "expire_after_seconds": 86400},
 "stats": {"rows": 1200, "deleted_rows": 3, "buckets": 8, "series": 1,
           "encoded_bytes": 8123, "open_bytes": 0, "raw_bytes": 204800}}}
```

```json
{"op": "set_collection_timeseries", "coll": "readings",
 "timeseries": {"timeField": "ts", "metaField": "device",
                "granularity": "minutes", "compression": "max"}}
```

The daemon accepts both the canonical `*_time_series` operation names and the
documented `*_timeseries` aliases, and accepts either `settings` or
`timeseries` as the settings payload key.

The MongoDB wire `create` command accepts the same options:

```json
{"create": "readings",
 "timeseries": {"timeField": "ts", "metaField": "device",
                "granularity": "seconds", "expireAfterSeconds": 86400}}
```

`listCollections` reads them back: the collection entry includes
`options.timeseries` with `timeField`, `metaField`, `granularity`, and
`expireAfterSeconds` (plus the NonoDB `bucketMaxDocs`, `bucketMaxBytes`, and
`compression` extensions). This is the Mongo-wire equivalent of
`get_collection_timeseries`.

`retain_timeseries` drops time-series rows older than a date. Whole buckets are
removed by key without decoding; the boundary bucket marks expired rows in its
deletion bitmap so synthetic `_id`s stay valid:

```json
{"op": "retain_timeseries", "coll": "readings",
 "before": {"$date": "2026-01-01T00:00:00Z"}}
```

```json
{"ok": true, "result": {"coll": "readings", "before_ms": 1767225600000,
 "report": {"dropped_buckets": 20, "tombstoned_buckets": 10,
            "dropped_rows": 0, "remaining_rows": 64000}}}
```

`aggregate` works on time-series collections. Row-local stages are streamed in
batches after bucket pruning; blocking stages still materialize the selected
range (see [Time-series collections](timeseries.md)).

An optional `ttl_seconds` sets the default document TTL for new inserts.
`ttl_purge_history` controls whether TTL expiry deletes stored history:

```json
{
  "op": "create_collection",
  "coll": "sessions",
  "ttl_seconds": 86400,
  "ttl_purge_history": false
}
```

History is configured separately per collection with `set_collection_history`;
new collections start with retention `0` (disabled).

## drop_collection

```json
{"op": "drop_collection", "coll": "old_events"}
```

Response:

```json
{"ok": true, "result": {"dropped": true}}
```

Dropping a collection removes its documents, indexes, history, TTL state, and
search/vector sidecars. The request is idempotent: a missing collection returns
`{"dropped": false}`. It cannot be undone.

## list_collections

```json
{"op": "list_collections"}
```

Response:

```json
{
  "ok": true,
  "result": {
    "collections": ["users", "events"],
    "collection_info": [
      {"name": "users", "profile": "columnar",
       "columnar": {"bucket_max_docs": 512, "bucket_max_bytes": 524288,
                    "raw_row_threshold_bytes": 32768,
                    "compression": "balanced"}},
      {"name": "legacy_users", "profile": "standard"},
      {"name": "events", "profile": "timeseries",
       "timeseries": {"time_field": "ts", "granularity": "seconds"}}
    ]
  }
}
```

`collections` keeps the historical name-only list used by existing clients.
`collection_info` keeps `profile` and the profile settings (`columnar` or
`timeseries`) for existing dashboards and migration tooling, but the field is
descriptive: no client needs to send it back on create. A `standard` entry is a
legacy collection that predates the columnar default; it stays fully usable and
can be migrated with the offline CLI.

Writes to a missing collection materialise the columnar default. Vault
collections must be created explicitly with `create_collection`.

## shard_stats

```json
{"op": "shard_stats", "coll": "events"}
```

Returns the real per-shard rows and bytes for one sharded collection, plus the
P25 filesystem index re-check. It is a read op and never fabricates zeros: a
shard that cannot be opened is reported with its own `state`, and
`index_recheck` carries the typed `index_missing` / `index_stale` code with the
shard id when the catalog's per-shard index metadata disagrees with the shard's
actual index definitions or its manifest-referenced segment files.

```json
{
  "ok": true,
  "result": {
    "collection": "events",
    "shard_count": 2,
    "catalog_version": 4,
    "routing_epoch": 1,
    "state": "active",
    "health": {"state": "degraded", "shards_total": 2, "shards_open": 1,
               "shards_missing": 1, "shards_failed": 0,
               "active_catalog_version": 4, "repair_required": true},
    "totals": {"rows": 7, "buckets": 2, "data_bytes": 2000, "id_bytes": 20,
               "open_bytes": 500, "sealed_bytes": 1500},
    "shard_list": [
      {"id": 0, "path": "events/shard-0000", "state": "active",
       "rows": 7, "buckets": 2, "data_bytes": 2000, "id_bytes": 20,
       "open_bytes": 500, "sealed_bytes": 1500,
       "map_size": 1073741824, "map_used_bytes": 7340032,
       "map_used_ratio": 0.0068, "map_headroom_warning": false,
       "indexes": ["score"], "catalog_version": 4}
    ],
    "index_recheck": [
      {"shard": 1, "path": "events/shard-0001", "code": "index_missing",
       "catalog_indexes": ["score"], "shard_indexes": [],
       "missing": ["score"], "stale": [], "files_missing": []}
    ],
    "index_errors": [
      {"shard": 1, "path": "events/shard-0001", "code": "index_missing",
       "catalog_indexes": ["score"], "shard_indexes": [],
       "missing": ["score"], "stale": [], "files_missing": []}
    ]
  }
}
```

`list_collections` deliberately does not open every shard: it stays a
metadata-only call. The GUI Shards panel calls `shard_stats` for one collection
instead, and renders the table only when the daemon returns rows.

## get_quota

```json
{"op": "get_quota"}
```

Returns usage and limits for the selected database. The read requires no
database-admin scope.

```json
{
  "ok": true,
  "result": {
    "database": "app1",
    "limits": {"data_bytes": 21474836480},
    "usage": {
      "data_bytes": 19327352832,
      "index_bytes": 2097152,
      "history_bytes": 0,
      "sidecar_bytes": 1048576
    },
    "status": "warning",
    "soft_limit_percent": 80,
    "warnings": [
      {
        "resource": "data",
        "used_bytes": 19327352832,
        "limit_bytes": 21474836480,
        "used_percent": 90,
        "severity": "warning",
        "message": "data usage is 19327352832 of 21474836480 bytes (90%)"
      }
    ]
  }
}
```

`status` is `ok`, `warning`, or `exceeded`. See
[Per-database quotas](quotas.md) for measurement and limits.

## set_quota

```json
{
  "op": "set_quota",
  "limits": {
    "data_bytes": 21474836480,
    "index_bytes": 5368709120,
    "history_bytes": 2147483648,
    "sidecar_bytes": 5368709120
  }
}
```

Replaces the saved limits for this database and returns the same report as
`get_quota`. Omitted fields, `null`, and `0` mean unlimited. Requires a
database administrator scope. When a growing write would cross a hard limit it
fails with `quota_exceeded` and HTTP `507`; deletes, drops, and pruning remain
allowed.

## database_stats

```json
{"op": "database_stats"}
```

Returns record counts and storage estimates for every collection visible to the
caller. It requires no database-admin scope; collections outside the caller's
scopes are omitted and the totals are recalculated.

```json
{
  "ok": true,
  "result": {
    "database": "default",
    "map_size": 1073741824,
    "used_bytes": 734003200,
    "free_bytes": 339738624,
    "page_size": 4096,
    "total_records": 1000000,
    "collection_bytes": 612000000,
    "collections": [
      {
        "collection": "records",
        "records": 1000000,
        "data_bytes": 512000000,
        "index_bytes": 96000000,
        "indexes": 7,
        "history_bytes": 0,
        "ttl_bytes": 0,
        "id_bytes": 0,
        "logical_bytes": 498000000,
        "physical_bytes": 608000000,
        "total_bytes": 608000000,
        "raw_bytes": 0,
        "raw_rows": 0,
        "requests_last_minute": 240,
        "avg_requests_per_second": 4.0
      }
    ]
  }
}
```

`data_bytes` and `index_bytes` are allocated LMDB B-tree pages
(`(branch + leaf + overflow) * page_size`). `history_bytes` and `ttl_bytes` are
estimated from shared history/TTL keys and values. `logical_bytes` is the
encoded payload region before LMDB page allocation (for columnar, bucket
payload plus id-map values). `physical_bytes` is the allocated
data/index/history/TTL total and equals `total_bytes`; `id_bytes` is the subset
of the columnar payload used by the id locator map. `raw_bytes` and `raw_rows`
count adaptive `KEY_RAW_DOC` sidecars in columnar collections (both root and
sharded entries); raw staging buckets and open rows are excluded. For standard
and time-series profiles `id_bytes`, `raw_bytes`, and `raw_rows` are `0`. `requests_last_minute` is a
rolling 60-second request count and `avg_requests_per_second` is that count
divided by 60. `used_bytes` is the LMDB file high-water mark and can exceed the
sum of collection totals because LMDB keeps freed pages and does not shrink the
file. The response also contains a `quota` object with the same fields as
`get_quota`.

### Vault operation summary

A vault collection requires the encryption headers for every document read or
write. The policy's `tenant_field` is injected into writes and filters and must
equal `X-NonoDB-Tenant`; a mismatch returns `tenant_mismatch`.

Clear fields keep normal filters, ranges, sorting, aggregation, and indexes.
Encrypted fields support only equality through a declared blind index
(`bidx`), including `$eq` and `$in`; ranges, sorting, regex, full-text, fuzzy,
and vector operations return `unsupported_encrypted_operation` or
`encrypted_field_not_searchable`. `history` and `get_version` decrypt snapshots
after checking the tenant. `lookup`, `explain_lookup`, SQL, search/fuzzy/vector,
graph, watch, `batch`, and `write_batch` are rejected with
`unsupported_encrypted_operation`.

For a vault collection, `insert`, `insert_many`, `find`, `find_one`, `count`,
`update`, `delete`, `find_and_modify`, `history`, `get_version`, `explain`,
`aggregate`, and `rotate_vault_key` require the three vault headers
(`X-NonoDB-Tenant`, `X-NonoDB-Key-Id`, `X-NonoDB-Key`). Index operations read the
stored policy and need no key.

- Filters are rewritten before execution: the declared `tenant_field` is
  injected (a filter naming another tenant is `tenant_mismatch`), clear fields
  keep their normal operators, and an encrypted field accepts only `$eq`/`$in`
  through its `bidx` blind index (`encrypted_field_not_searchable` without one,
  `unsupported_encrypted_operation` for every other operator, including
  `$exists` and `$expr`).
- Sort is limited to `_id` and clear fields; sorting on an encrypted field is
  rejected.
- Indexes are allowed on clear fields and on `bidx` equality fields; text, fuzzy,
  vector, and geo indexes on encrypted values are rejected.
- Aggregation injects the tenant before the user pipeline. `$lookup`,
  `$graphLookup`, `$unionWith`, `$out`, `$merge`, `$facet`, `$expr`, and
  `$group`/computed `$project` over encrypted fields are rejected.
- `batch`, `write_batch`, and `lookup` are rejected with
  `unsupported_encrypted_operation`.
- Insertion-based TTL works; date-field TTL is not supported for vault
  collections.

See [Vault collections](vault.md) for the policy, envelope, rotation, and error
codes.

---

## LMDB map size

### map_info

```json
{"op": "map_info"}
```

Response (truncated):

```json
{"ok": true, "result": {
  "map_size": 1073741824,
  "used_bytes": 7340032,
  "free_bytes": 1066401792,
  "page_size": 4096,
  "headroom_warning_ratio": 0.8,
  "environments": {"root": 1, "shards": 20, "total": 21},
  "warnings": [
    {"code": "map_headroom", "collection": "events", "shard": 3,
     "map_size": 1073741824, "used_bytes": 913000000, "used_ratio": 0.85,
     "threshold": 0.8, "action": "resize_map"}
  ],
  "collections": [
    {"collection": "events", "shard_count": 10, "catalog_version": 7,
     "catalog_map_size": 1073741824,
     "shards": [
       {"shard": 0, "map_size": 1073741824, "used_bytes": 530000000,
        "free_bytes": 543741824, "used_ratio": 0.49, "headroom_warning": false}
     ]}
  ]
}}
```

`map_size` is the address-space limit, not disk or RAM usage. `used_bytes` is
the LMDB high-water mark. `map_size` is per environment, so a sharded
collection has one value per shard: `collections[].shards[]` reports each
shard's own map, and a shard at or above `NONODB_MAP_HEADROOM_PERCENT`
(default `80`) appears in `warnings` before any write fails.
`environments` counts the root plus every open shard environment.

### resize_map

```json
{"op": "resize_map", "size": 4294967296}
```

Response (truncated):

```json
{"ok": true, "result": {
  "old_size": 1073741824,
  "map_size": 4294967296,
  "shards": [
    {"collection": "events", "old_size": 1073741824, "map_size": 4294967296,
     "shards": [
       {"shard": 0, "old_size": 1073741824, "map_size": 4294967296}
     ]}
  ]
}}
```

`size` is in bytes and must be a multiple of `page_size`. The root and every
shard map grow to at least `size`; a shard already larger keeps its size. Each
per-shard row reports the actual old and new size, and the larger floor is
persisted in that collection's catalog so a restart maps every shard at least
as large as its file. The operation waits for active transactions and
temporarily blocks new ones. It only grows the map; shrinking requires an
offline restart. See [Operations](operations.md#capacity-and-memory).

## Health and metrics

### GET /v1/capabilities

Public, no authentication. Returns a stable, versioned description of the
server and its supported features. Clients and migration tools should use
`schema_version` to select a compatible parser and treat unknown fields as
additive.

```json
{
  "schema_version": 2,
  "server_version": "0.38.0",
  "api": {"http_json": true, "mongodb_wire": true, "sql": true},
  "features": {
    "search": {"search_all": true, "modes": ["lexical", "fuzzy", "vector", "hybrid"]},
    "aggregation": {"convert": true, "conversion_aliases": ["$toString", "$toInt"]},
    "ttl": {"insertion_based": true, "date_field": true, "backfill": true, "strict_reads_default": true},
    "events": {"collection_events": true, "watch": true, "webhooks": true,
               "webhook_thresholds": ["count", "sum", "avg"]},
    "storage": {
      "history": true, "vault": true, "branching": true, "backups": true,
      "replication": true,
      "timeseries": {
        "profile": "timeseries",
        "codecs": ["delta", "delta_delta", "gorilla_xor", "dictionary",
                   "for_bitpack", "bool_bits", "byte_shuffle", "deflate"],
        "granularities": ["seconds", "minutes", "hours"],
        "compression_levels": ["fast", "balanced", "max"],
        "aggregation": true, "retention": true, "point_lookup": "synthetic_id"
      }
    }
  },
  "limits": {
    "document_bytes": {"value": 1048576, "unit": "bytes", "scope": "document",
                       "hint": "a single serialized document is rejected with document_too_large above this size"},
    "aggregate_docs": {"value": 100000, "unit": "documents", "scope": "query",
                       "hint": "aggregate scans this many documents at most; narrow with $match/$limit or use cursor_aggregate"},
    "query_max_bytes": {"value": 67108864, "unit": "bytes", "scope": "query",
                        "hint": "group and sort state above this returns resource_exhausted (HTTP 422); reduce groups, project fewer fields, or split the query"},
    "find_docs": {"value": 100000, "unit": "documents", "scope": "query",
                  "hint": "an unbounded find materializes at most this many documents; set limit, narrow the filter, or page by a range"}
  }
}
```

`limits` entries are objects with `value`, `unit`, `scope`, and a one-line
`hint` describing the failure and the supported workaround. The document
contains no credentials, keys, tenant data, or document contents.

`features.sharding` is the single source of truth for which operations the
daemon serves on a sharded collection. Boolean flags are derived from the
`operations` table, and every refusal names the typed `reason` and the owning
`owner` task, so a client never hard-codes a control list:

```json
{
  "features": {
    "sharding": {
      "enabled": true,
      "max_shards": 64,
      "profiles": ["columnar", "timeseries"],
      "search": true, "aggregate": true, "sql": true, "graph": true, "streams": true,
      "auto_index": true, "global_revision_ids": false,
      "cursor_pagination": true, "backup_includes_shards": true,
      "restore_validates_catalog": true,
      "operations": {
        "find": {"supported": true, "group": "query"},
        "search": {"supported": true, "group": "search"},
        "watch": {"supported": true, "group": "events"},
        "set_collection_events": {"supported": true, "group": "events"},
        "get_collection_events": {"supported": true, "group": "events"},
        "prune_stream": {"supported": false, "group": "streams",
                         "reason": "sharded_stream_prune_not_wired", "owner": "T10"},
        "create_subscription": {"supported": true, "group": "subscriptions"},
        "renew_subscription": {"supported": true, "group": "subscriptions"},
        "delete_subscription": {"supported": true, "group": "subscriptions"},
        "list_subscriptions": {"supported": true, "group": "subscriptions"}
      },
      "unsupported_operations": ["prune_stream"]
    }
  }
}
```

A missing operation entry is **not** support; treat the `operations` table as
closed. `sharding_capability` returns the same verdict as the `operations` table
for the single current `unsupported_operations` entry (`prune_stream`) and, for
a refused operation, a `400 unsupported_operation` whose details carry
`operation`, `group`, `reason`,
`owner`, `shard_count` and `shard_key`. The probe only consults that refusal
table, so it answers `{"supported": true}` for any other string — including an
operation the sharded dispatch does not implement or a typo — and that answer
is not a support claim. Check the `operations` table for supported operations.
`auto_index` is true because automatic indexes track the logical
sharded collection: successful sharded reads are recorded at dispatch, and
readiness uses the total count and per-shard index intersection while create or
drop fans out to every shard and republishes the catalog. Only non-unique
secondary indexes are created and sharded vault collections are excluded.
`global_revision_ids` is false because globally unique revision ids still run
only on the single store (T28); `backup_includes_shards` and
`restore_validates_catalog` are true for database-scoped sharded roots
(T12b/T17).

The document contains no credentials, keys, tenant data, or document contents.

### GET /v1/server

Authenticated admin endpoint. Returns the daemon's real listener state:

```json
{
  "ok": true,
  "result": {
    "version": "0.38.0",
    "tcp": {"configured": "0.0.0.0:7902", "bound": "0.0.0.0:7902", "tls": false},
    "unix": "/run/nonodb.sock",
    "advertise_url": "http://10.0.0.10:7902"
  }
}
```

`bound` is the resolved socket address. Use it to verify that a remote replica
can reach this node before generating a pairing code.

### GET /healthz

Public, no authentication.

```json
{"ok": true}
```

### DELETE /v1/replication/acks/{node}

Removes the stored acknowledgement and remembered URL for one replica from the
selected database (default database when unscoped), and blocks further ACKs from
that node id. A live replica receives `403 replica_removed`. Redeeming a new
pairing code for the same node id clears the block. This does not stop the
remote process or delete its data.

### POST /v1/replication/pause / resume / disconnect

Admin-only replica controls:

```http
POST /v1/replication/pause
POST /v1/replication/resume
POST /v1/replication/disconnect
```

`pause` sets a persisted paused flag; the source and token remain. `resume`
clears it and the pull loop continues from the stored source. `disconnect`
removes the source and token from the hidden node state, stops pulling, and
keeps the node read-only. None of these operations delete local data or promote
the node.

### GET /v1/network

Authenticated admin endpoint. Returns listener state, firewall backend status,
saved allow-list/ports, and generated nftables rules:

```json
{
  "ok": true,
  "result": {
    "listeners": {"tcp": {"configured": "0.0.0.0:7902", "bound": "0.0.0.0:7902", "tls": false}},
    "firewall": {"available": true, "backend": "nftables", "apply_enabled": false, "managed": false},
    "allowed": ["10.0.0.0/24"],
    "ports": [7902],
    "preview": "table inet nonodb_firewall { ... }"
  }
}
```

### PUT /v1/network/firewall

Validates and saves the allow-list and ports, then returns the updated
`/v1/network` view. Body:

```json
{"allowed": ["10.0.0.0/24", "192.168.1.20"], "ports": [7902, 7912]}
```

Bare addresses are normalized to `/32` or `/128`. Invalid CIDRs, ports, or an
unreasonably large list return `400 invalid_firewall`.

### POST /v1/network/firewall/apply

Applies the saved rules to the dedicated `inet nonodb_firewall` table. Requires
`NONODB_FIREWALL_MANAGE=1` on the daemon and nftables privileges. The daemon
validates the rules with `nft --check` before replacing the table.

### DELETE /v1/network/firewall

Removes the dedicated managed table. Other host firewall rules are untouched.

### Per-collection metrics

Runtime counters are tracked separately for every `database/collection` pair.
Collection-level reads require only `read:<collection>`; the full daemon-wide
snapshot at `GET /metrics` still requires `admin:db`.

```json
{"op":"get_collection_metrics","coll":"orders"}
```

```json
{
  "ok": true,
  "result": {
    "database": "default",
    "collection": "orders",
    "requests_total": 1200,
    "read_ops_total": 900,
    "write_requests_total": 300,
    "cache_hits_total": 540,
    "cache_misses_total": 360,
    "errors_total": 2,
    "request_ns_total": 1840000000,
    "last_request_us": 620.4,
    "avg_request_us": 1533.3
  }
}
```

`requests_total` counts requests that touched the collection. Batch requests
count once per collection. `read_ops_total` and `write_requests_total` count
successful read and write requests; `errors_total` counts failed requests.
`avg_request_us` and `last_request_us` are wall-clock request durations.
Counters reset when the daemon restarts and are capped at 4096 distinct
collection series to bound memory; `collection_metrics_overflow_total` reports
requests for series beyond the cap.

### GET /metrics

Requires `metrics:read`, `admin:db`, or `*:*`. The Unix socket authenticates as
the local administrator; TCP requires a bearer token or registered client
certificate. `GET /metrics/prometheus` exposes the same counters in Prometheus
text format and uses the same scopes. See [Monitoring](monitoring.md).

```json
{
  "requests_total": 12345,
  "errors_total": 2,
  "read_ops_total": 10000,
  "batch_ops_total": 3000,
  "write_ops_total": 2000,
  "write_batches_total": 250,
  "queue_len": 0,
  "queue_peak": 80,
  "commit_ns_total": 182000000,
  "avg_batch_size": 8.0,
  "avg_commit_us": 728.0,
  "collection_metrics": [
    {
      "database": "default",
      "collection": "orders",
      "requests_total": 1200,
      "read_ops_total": 900,
      "write_requests_total": 300,
      "cache_hits_total": 540,
      "cache_misses_total": 360,
      "errors_total": 2,
      "avg_request_us": 1533.3
    }
  ],
  "collection_metrics_overflow_total": 0,
  "latency": [
    {
      "operation": "find",
      "buckets_ns": [100000, 500000, 1000000],
      "buckets": [0, 2, 4],
      "count": 7,
      "sum_ns": 8123000
    }
  ],
  "latency_series_overflow_total": 0
}
```

| Metric | Meaning |
|---|---|
| `requests_total` | HTTP `/v1/exec` and `/v1/watch` requests |
| `errors_total` | Error responses |
| `read_ops_total` | Read operations handled |
| `batch_ops_total` | Operations inside read batches |
| `write_ops_total` | Write operations executed |
| `write_batches_total` | Write transactions committed |
| `queue_len` | Current writer queue length |
| `queue_peak` | Peak writer queue length since start |
| `commit_ns_total` | Cumulative commit time in nanoseconds |
| `ttl_sweeps_total` | TTL sweeps performed |
| `ttl_expired_total` | Documents deleted by TTL |
| `ttl_sweep_errors_total` | Failed TTL sweeps |
| `ttl_backlog` | Due entries observed by the last sweep |
| `index_builds` | Active/recent index, text, fuzzy, and vector backfills with processed/total/elapsed |
| `collection_metrics` | Per-`database/collection` requests, reads, writes, cache, errors, and latency |
| `collection_metrics_overflow_total` | Requests omitted after the 4096-series cap |
| `latency` | Per-operation end-to-end latency buckets, count, and total duration |
| `latency_series_overflow_total` | Latency series omitted after the operation-series cap |
| `avg_batch_size` | Write ops per committed write transaction |
| `avg_commit_us` | Average commit time in microseconds |

## Authorization management API

These endpoints manage the same `NONODB_AUTH_FILE` used by `nonodb-cli auth`.
They require an enabled `admin:db` principal. Plaintext bearer tokens are
returned only once by `POST /v1/auth/tokens`; the registry stores only their
SHA-256 hashes. The daemon never logs token bodies.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/v1/auth` | Registry generation, principals, token metadata, certificate metadata |
| `POST` | `/v1/auth/principals` | Create a principal (`{"name","scopes"}`) |
| `PUT` | `/v1/auth/principals/{name}` | Replace a principal's scopes (`{"scopes"}`) |
| `DELETE` | `/v1/auth/principals/{name}` | Delete an unreferenced principal |
| `POST` | `/v1/auth/tokens` | Create a token (`{"principal","kid"?}`); returns plaintext once |
| `PATCH` | `/v1/auth/tokens/{kid}` | Enable/disable a token (`{"disabled":true|false}`) |
| `POST` | `/v1/auth/certificates` | Register a client certificate (`{"sha256","principal"}`) |
| `PATCH` | `/v1/auth/certificates/{sha256}` | Enable/disable a certificate (`{"disabled":true|false}`) |

Example:

```bash
curl -s -H "Authorization: Bearer $NONODB_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"name":"reporting","scopes":["read:app1/orders"]}' \
  http://127.0.0.1:7878/v1/auth/principals
```

Mutations are validated and written atomically under the auth-file lock, then
reloaded immediately. The API refuses changes that would leave no enabled
administrator credential. A principal still referenced by a token or certificate
cannot be deleted. All successful and failed mutations are written to the audit
log when audit logging is enabled.

### GET /readyz

Public. Checks the writer thread and a real LMDB read transaction.

```json
{"ok":true,"compacting":false,"checks":{"writer":true,"storage":true,"storage_error":null}}
```

Returns HTTP `503` with the same shape when the writer has stopped or LMDB
cannot serve a read transaction.

While the `default` database is being compacted online, `/readyz` stays `200`
and reports `"compacting": true` without opening a read transaction: the live
`data.mdb` remains intact and the runtime is reopened when compaction
finishes. Requests that need `default` fail fast with `database_compacting`
(HTTP `503`), and if the reopen fails the next check returns `503`.

## Backup jobs API

Scheduled backup jobs are managed under `/v1/backups`. All routes require
`admin:db` or `*:*` because backup configuration can expose data and paths.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/v1/backups` | Configured jobs plus last/next run, status, size, and errors |
| `POST` | `/v1/backups/jobs` | Create or replace a job (`BackupJob` JSON) |
| `DELETE` | `/v1/backups/jobs/{id}` | Delete a job and its state entry |
| `POST` | `/v1/backups/jobs/{id}/run` | Start a job asynchronously |
| `POST` | `/v1/backups/keygen` | Write a new age identity/recipient pair; returns only the public recipient |
| `POST` | `/v1/backups/secret` | Write a generated restic password file with mode `0600` |

`GET /v1/backups` also returns `key_dir`, `default_identity_file`,
`default_recipient_file`, and `default_restic_password_file`. Key files default
to `<NONODB_DATA>/backup-keys`, overridable with `NONODB_BACKUP_KEY_DIR`.

Example job:

```json
{
  "id": "nightly-default",
  "databases": ["default", "app1"],
  "enabled": true,
  "every_minutes": 1440,
  "destination": {
    "kind": "local",
    "path": "/var/backups/nonodb"
  },
  "encryption": {
    "kind": "age",
    "recipient_file": "/etc/nonodb/backup-recipient.txt"
  },
  "keep_last": 14,
  "verify": true,
  "compression": "gzip",
  "exclude_collections": ["audit_scratch"]
}
```

`compression` may be `none` (default) or `gzip`. It applies to native local/S3
jobs and runs before optional age encryption. Restic manages its own
compression. `include_search_sidecars` defaults to `true` and copies segment
text/fuzzy and vector ANN sidecars alongside the LMDB snapshot. Age encryption
encrypts each sidecar file too; `exclude_collections` disables sidecar copies.
`databases` selects one or more databases for the job. The legacy `database`
field is still accepted for existing configs; when both are present, `databases`
wins. `exclude_collections` removes those collections from every selected
database copy, including their indexes, history, TTL, events, and subscription
metadata. The live databases are unchanged.

`destination.kind` may be `local`, `s3`, or `restic`:

```json
{
  "kind": "s3",
  "endpoint": "https://<account>.r2.cloudflarestorage.com",
  "bucket": "nonodb-backups",
  "region": "auto",
  "prefix": "prod/nonodb",
  "access_key_env": "AWS_ACCESS_KEY_ID",
  "secret_key_env": "AWS_SECRET_ACCESS_KEY",
  "session_token_env": "AWS_SESSION_TOKEN"
}
```

Restic destination:

```json
{
  "kind": "restic",
  "repository": "s3:https://<account>.r2.cloudflarestorage.com/bucket/prefix",
  "password_file": "/etc/nonodb/restic-password",
  "binary": "restic"
}
```

Restic jobs must not also set `encryption`; restic handles encryption itself.

Key generation:

```json
POST /v1/backups/keygen
{"identity_file":"/etc/nonodb/backup-identity.txt","recipient_file":"/etc/nonodb/backup-recipient.txt"}
```

Returns `identity_file`, `recipient_file`, and the public `recipient`. Both files
must not already exist. The identity is written with mode `0600` and is never
returned.

```json
POST /v1/backups/secret
{"path":"/etc/nonodb/restic-password"}
```

Writes a random restic password with mode `0600` and returns only the path.

See [Backup and restore](backup.md#scheduled-backups-from-the-daemon-and-gui)
for encryption keys, layouts, retention, and restore.

## Import API

Admin-only staged import of native backups into a new database. The live
database is never replaced.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/v1/import` | Allowed local roots and recent import jobs |
| `POST` | `/v1/import/browse` | Discover backups in a local folder or S3/R2 prefix |
| `POST` | `/v1/import/run` | Start a staged import into a new database |
| `GET` | `/v1/import/status/{id}` | Import status and error |

Browse example:

```json
POST /v1/import/browse
{
  "source": {
    "kind": "s3",
    "endpoint": "https://<account>.r2.cloudflarestorage.com",
    "bucket": "nonodb-backups",
    "region": "auto",
    "prefix": "prod/nonodb",
    "access_key_env": "AWS_ACCESS_KEY_ID",
    "secret_key_env": "AWS_SECRET_ACCESS_KEY"
  }
}
```

Run example:

```json
POST /v1/import/run
{
  "source": {"kind": "local", "path": "/var/lib/nonodb/backups"},
  "location": "/var/lib/nonodb/backups/nightly-default/1794599334414/default",
  "target_database": "restored-default"
}
```

Local locations must be under `NONODB_IMPORT_ROOTS` (default
`<NONODB_DATA>/backups`). Encrypted imports require
`NONODB_BACKUP_IDENTITY_FILE` in the daemon environment. The importer verifies
the manifest checksum, decrypts/decompresses, runs deep LMDB verification, and
refuses to overwrite an existing database.

## Replication API

Replication is built in. A primary captures one ordered record per committed
write transaction; replicas pull over HTTP, TLS, or mutual TLS and stay
read-only until promoted. These endpoints expose the log, source management,
pause/resume/disconnect controls, bootstrap, promotion, and cluster status.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/v1/replication/status` | Replication role, epoch, origin, head, applied sources, acks, and `write_url` |
| `GET` | `/v1/replication/primary` | Admin-only current write endpoint and role |
| `GET` | `/readyz/write` | Unauthenticated write-routing health check; `200` only on a writable primary |
| `GET` | `/v1/replication/changes?after=0&limit=100` | Read committed replication transactions after a sequence |
| `GET` | `/{database}/v1/replication/status` | Same status for a selected database |
| `GET` | `/{database}/v1/replication/changes` | Changes for a selected database |
| `GET` | `/v1/replication/snapshot` | Stream a consistent compacted LMDB snapshot |
| `POST` | `/v1/replication/prune` | Delete log entries through `{ "through": N }` |
| `GET` | `/{database}/v1/replication/snapshot` | Snapshot for a selected database |
| `POST` | `/{database}/v1/replication/prune` | Prune a selected database |
| `POST` | `/v1/replication/ack` | Record a replica applied-sequence acknowledgement |
| `GET` | `/v1/replication/acks` | List replica acknowledgements, ages, and the minimum safe sequence |
| `POST` | `/v1/replication/promote` | Promote to primary using `expected_epoch`; optionally fence the old source, or `force` |
| `POST` | `/v1/replication/demote` | Manually demote with `expected_epoch`, optional `role`, and optional `successor` URL |
| `PUT` | `/v1/replication/source` | Persist a new pull source and reload the loop |
| `POST` | `/v1/replication/pause` | Pause pulling while keeping the source and token |
| `POST` | `/v1/replication/resume` | Resume pulling from the stored source |
| `POST` | `/v1/replication/disconnect` | Remove source/token, stop pulling, keep the node read-only |
| `POST` | `/v1/replication/vote` | Cast or inspect a quorum vote for `(epoch, candidate)` |
| `POST` | `/v1/replication/lease` | Renew a candidate's quorum lease |
| `GET` | `/v1/replication/pairings` | List pending one-time replica pairing codes (admin) |
| `POST` | `/v1/replication/pairings` | Create an 8-character pairing code for a replica (admin) |
| `DELETE` | `/v1/replication/pairings/{code}` | Revoke a pending pairing code (admin) |
| `POST` | `/v1/replication/pair` | Redeem a one-time pairing code and issue a cluster credential |
| `POST` | `/v1/replication/join` | Local admin endpoint used by `nonodb-cli replication join` |

All routes require `admin:db` or `*:*`. Snapshot and prune are intended for
replica bootstrap and controlled retention. Prune accepts
`{"through": N, "require_acks": true}` and refuses to advance past the minimum
acknowledged replica sequence. Promote/demote are instance-wide
role changes persisted in the hidden node metadata collection
`<NONODB_DATA>/.node`. The pull source, vote, lease, and peer token are stored
there as well.

The primary publishes a hidden `__nonodb_control` document through the durable
replication log. It contains the auth registry snapshot (token hashes and
certificate fingerprints), backup jobs/state, database catalog, and cluster peer
token. Replicas apply it immediately but only run write-side services after
promotion. A primary with configured voters is read-only until it acquires a
quorum lease. A change transaction contains an
`origin`, `seq`, `epoch`, `created_at_ms`, and grouped `changes` with
collection, op, id, and before/after documents. Replicas reject stale epochs. Replication is disabled unless
`NONODB_REPLICATION_ENABLED=1`.

## Error codes

| Code | HTTP | Meaning |
|---|---|---|
| `invalid_query` | 400 | Invalid filter/update/index/query shape, write in a read batch, unsupported operator |
| `unsafe_durability_disabled` | 400 | `durability:"unsafe"` without `NONODB_ALLOW_UNSAFE_WRITES=1` |
| `database_limit` | 503 | Too many open databases and no idle environment can be evicted |
| `database_busy` | 409 | Restore-in-place could not obtain exclusive access; close clients and retry |
| `database_compacting` | 503 | Online time-series compaction currently holds the database; retry shortly |
| `wal_full` | 507 | PITR WAL reached its size or age limit; reads continue until snapshot retention frees covered history |
| `quota_exceeded` | 507 | A growing write would cross a database data/index/history/sidecar quota; deletes, drops, and pruning remain allowed |
| `invalid_sql` | 400 | SQL parse/planning error or unsupported SQL clause |
| `invalid_json` | 400 | Malformed JSON document or value |
| `invalid_collection` | 400 | Invalid collection name |
| `invalid_id` | 400 | `_id` is not a string or ObjectId |
| `duplicate_key` | 400 | Duplicate `_id` or unique-index conflict |
| `document_too_large` | 413 | Document exceeds 1 MiB |
| `result_too_large` | 413 | `lookup` result budget exceeds 64 MiB |
| `storage_full` | 507 | A shard reached its own `map_size` or named-database slot limit. `details` names `collection`, `shard`, `reason` (`map_full` or `dbs_full`), `map_size`, and `used_bytes` |
| `invalid_ttl` | 400 | Invalid collection default or document `_ttl` value |
| `invalid_date` | 400 | Invalid `$date` payload, RFC 3339 string, or missing timezone |
| `invalid_numeric` | 400 | Invalid Extended JSON number or decimal arithmetic overflow |
| `invalid_binary` | 400 | Invalid `$binary`/`$uuid` payload or base64 |
| `invalid_object_id` | 400 | `$oid` is not 24 hexadecimal characters |
| `invalid_timestamp` | 400 | `$timestamp` does not contain valid u32 `t` and `i` fields |
| `invalid_regex` | 400 | `$regularExpression` is malformed or has unsupported options |
| `invalid_auth_request` | 400/409 | Invalid auth mutation, referenced principal, or last-admin protection |
| `auth_disabled` | 400 | Authorization registry is not configured |
| `unauthorized` | 401 | Missing/invalid/disabled credential |
| `forbidden` | 403 | Principal lacks the required scope |
| `read_only` | 403 | Replica/standby rejected a write; response includes `Location` and `error.write_url` for the primary |
| `rate_limited` | 429 | Too many failed logins from this IP; wait and retry |
| `timeout` | 500 | Request exceeded the server timeout |
| `cursor_not_found` | 400 | Cursor is unknown, expired, closed, belongs to another principal, or its resume token was minted for a different plan/catalog revision |
| `invalid_cursor` | 400 | `resume_token` is malformed or does not match `cursor_id` |
| `cursor_busy` | 400 | Another `get_more` is already reading this cursor |
| `storage` | 500 | LMDB/storage error |
| `io` | 500 | Filesystem or I/O error |
| `internal` | 500 | Internal daemon error |
| `vault_key_required` | 400 | Vault headers are missing |
| `vault_key_unexpected` | 400 | Vault headers sent to a standard collection |
| `invalid_vault_key` | 400 | Invalid or wrong-length vault key |
| `tenant_mismatch` | 400 | Tenant/document/filter mismatch |
| `decryption_failed` | 400 | Wrong key, tenant, key id, or corrupted envelope |
| `unsupported_encrypted_operation` | 400 | Operation not available for vault collections or encrypted fields |
| `encrypted_field_not_searchable` | 400 | Encrypted field has no equality blind index |
| `invalid_encryption_policy` | 400 | Invalid field-level vault policy |
| `invalid_encrypted_value` | 400 | Value does not match the declared encrypted field type |
| `invalid_vault_filter` | 400 | Vault filter or multi update/delete is not allowed |
| `invalid_vault_document` | 400 | Invalid vault document shape |
| `vault_profile_immutable` | 400 | Collection profile cannot be changed |
| `invalid_collection_profile` | 400 | Unknown collection profile |
| `not_a_vault_collection` | 400 | Collection does not exist or is not a vault collection |

## curl examples

```bash
S=/tmp/nonodb.sock

# insert
curl -s --unix-socket "$S" -H 'content-type: application/json' \
  -X POST http://localhost/v1/exec \
  -d '{"op":"insert","coll":"users","doc":{"name":"Ada","age":36}}'

# indexed range query
curl -s --unix-socket "$S" -H 'content-type: application/json' \
  -X POST http://localhost/v1/exec \
  -d '{"op":"find","coll":"users","filter":{"age":{"$gte":18,"$lt":65}},
       "sort":[["age",1]],"limit":10}'

# atomic increment
curl -s --unix-socket "$S" -H 'content-type: application/json' \
  -X POST http://localhost/v1/exec \
  -d '{"op":"update","coll":"counters","filter":{"_id":"hits"},
       "update":{"$inc":{"n":1}}}'

# full-text search
curl -s --unix-socket "$S" -H 'content-type: application/json' \
  -X POST http://localhost/v1/exec \
  -d '{"op":"search","coll":"articles","field":"body",
       "query":"rust async","limit":5}'

# metrics
curl -s --unix-socket "$S" http://localhost/metrics
```

See the [Python client](python-client.md) for a higher-level interface and the
[Operations](operations.md) guide for deployment and security.

## streams

Streams give an append-only collection server-side offsets and consumer groups.
The stream name is the collection name. Inserts into a stream collection get a
writer-assigned `_seq` (reserved: inserts that set it, and updates, pipelines, or
find-and-modify operations that change or remove it, fail with `invalid_query`),
and group reads order by `_seq` instead of `_id`.

```json
{"op":"create_stream","coll":"_events","retention":{"max_events":1000000,"max_age_ms":604800000,"min_seq_keep":0}}
{"op":"create_stream_group","coll":"_events","group":"order-sync","start":"latest","max_attempts":5}
```

`start` is `latest` (default), `earliest`, or `{"seq": 1234}`.

Read, commit, and nack:

```json
{"op":"watch","coll":"_events","mode":"group","group":"order-sync","member":"worker-1","limit":100,"lease_ms":60000}
{"op":"commit_stream_group","coll":"_events","group":"order-sync","seq":412901,"lease_id":"01J..."}
{"op":"nack_stream_group","coll":"_events","group":"order-sync","lease_id":"01J...","retry_in_ms":5000}
```

- Every read claims a contiguous range `from_seq..=to_seq` and returns one
  `lease_id` for it. Distinct members get distinct ranges, so a group is
  processed in parallel.
- The lease lasts `lease_ms` (default `60000`, minimum `1000`). An expired lease
  is redelivered with `attempts` incremented; after `max_attempts` the range is
  dead-lettered.
- `commit_stream_group` requires the batch `lease_id` (`stale_lease`, HTTP 409
  otherwise) and must acknowledge the **end** of the leased range; a partial
  acknowledgement fails with `commit_out_of_order` (409), leaves the batch
  leased, and advances nothing. The committed offset only moves across a
  contiguous prefix.
- Claiming, committing, and nacking a group need `consume:<coll>` (or
  `admin:<coll>`); `stream_truncated` is HTTP 410.
- A commit is **not** idempotent: after a successful commit the lease is gone, so a
  retried commit with the same `lease_id` fails `stale_lease`. A client that cannot
  tell whether its commit landed should treat `stale_lease` as "already committed"
  when its own earlier attempt succeeded, or re-check `committed_seq` with
  `stream_stats`.
- `nack_stream_group` releases the range (optionally after `retry_in_ms`) and
  keeps the attempt counter. On a paused group it always requeues: it never
  dead-letters and never advances the offset, even when the attempt budget is
  spent (see the lifecycle section) — the resume does that, before the range would
  be delivered again.
- Delivery is at-least-once; handlers must be idempotent.

Dead letters:

```json
{"op":"stream_dead","coll":"_events","group":"order-sync","limit":50,"offset":0}
{"op":"retry_stream_dead","coll":"_events","group":"order-sync","from_seq":412901}
{"op":"drop_stream_dead","coll":"_events","group":"order-sync","from_seq":412901}
```

Administration:

```json
{"op":"get_stream","coll":"_events"}
{"op":"list_streams"}
{"op":"stream_stats","coll":"_events"}
{"op":"stream_health","coll":"_events"}
{"op":"reset_stream_group","coll":"_events","group":"order-sync","to":"earliest"}
{"op":"delete_stream_group","coll":"_events","group":"order-sync"}
{"op":"drop_stream","coll":"_events"}
```

`stream_stats` returns `committed_seq`, `next_seq`, `head_seq`, `lag`,
`inflight`, `dead` (dead-lettered events), `dead_ranges`, `redeliveries`,
`truncations`, `max_attempts`, `paused`, `expired_leases`, and `truncated_below`
per group. Each group also carries the leases behind those counters, ascending by
`from_seq`, capped at 200 ranges:

```json
{"streams":[{"stream":"_events","coll":"_events","head_seq":412901,
  "retention":{"max_events":1000000},"groups":[{"group":"order-sync",
  "committed_seq":412800,"next_seq":412900,"lag":101,"inflight":100,
  "dead":0,"dead_ranges":0,"max_attempts":5,"paused":false,
  "expired_leases":0,"leases_total":1,"leases_truncated":false,
  "leases":[{"lease_id":"01J...","member":"worker-1","from_seq":412801,
  "to_seq":412900,"events":100,"status":"leased","attempts":1,
  "max_attempts":5,"expires_at":1795947147407,"expired":false,
  "retried":false,"error":null,"updated_at":1795947087407}]}]}]}
```

`member`, `from_seq`, `to_seq` and `expires_at` are what the console shows as "who
holds what until when"; `expired` is the same test the claim gate applies, so an
expired lease here means the range is claimable again on the next poll. `next_seq` is
derived from `committed_seq` plus this node's leases: after a failover the claims
that were never committed are delivered again rather than skipped.
`delete_stream_group` removes the offset together with the group's leases and
dead letters, so recreating a group with the same name starts clean.
`/metrics/prometheus` exposes the same numbers as `nonodb_stream_*` series.
Automatic change events (collection event configs) are written into `_events`
by the daemon through the same path, so they also receive `_seq` and are
delivered by groups. Subscription events are appended later by the external
subscription worker and normally use the collection's own ordering.

`stream_dead` lists dead-lettered ranges sorted by stream, group and `from_seq`,
and accepts `group`, `limit` and `offset` so a large backlog can be paged:
`{"dead":[...],"total":812,"limit":50,"offset":100}`. `total` is the count before
paging. An unknown or already-deleted collection returns an empty page with
`total: 0` rather than `not_found`, because the console polls this while a stream
is being removed.

`retry_stream_dead` requeues the range with a reset attempt counter; if the group
already moved past it, committing the replay does not move the offset backwards.

`create_stream` creates the collection if it does not exist (the columnar
default; time-series and vault collections are rejected), and builds the `_seq`
index, so it costs like an index build. A group read whose filter matches none of
the leased events commits that range server-side, so a filtered member never
stalls the group.

Retention drops events below the slowest group offset, bounded by
`max_events`/`max_age_ms` and `min_seq_keep`; `max_bytes` is validated and stored
but ignored. The age boundary reads `created_at` (falling back to a ULID `_id`)
and only drops a contiguous old prefix: an event with an unknown age or an
out-of-order timestamp stops the boundary instead of being deleted. It runs on a
background tick (every 60s, `NONODB_STREAM_PRUNE_INTERVAL=0` disables it) that
also recovers expired leases through the writer, so requeues and dead letters
replicate and replicas never run the janitor themselves. A group behind the retained window gets `stream_truncated` on its next
claim and shows `truncated_below` in `stream_stats`:

```json
{"op":"prune_stream","coll":"_events","batch":1000}
```

`prune_stream` runs one retention pass (the daemon can also run it in the
background with `NONODB_STREAM_PRUNE_INTERVAL`). Scopes: `admin:<coll>` for
mutations, `read:<coll>` for reads.

### Consumer group lifecycle

```json
{"op":"pause_stream_group","coll":"_events","group":"order-sync","paused":true}
{"op":"update_stream_group","coll":"_events","group":"order-sync","max_attempts":3}
{"op":"seek_stream_group","coll":"_events","group":"order-sync","to":{"seq":412000}}
```

`pause_stream_group` takes `paused: true` to pause and `false` to resume. A paused
group refuses **claims and commits** with `stream_paused` (HTTP 409) but keeps its
leases, so resuming delivers exactly the ranges that were in flight and nothing is
lost or replayed twice. Nacks are still accepted, because releasing a range the
member cannot process is how a stalled pause drains; while paused it never
dead-letters, so the offset cannot move behind the operator's back. A range parked
that way with a spent attempt budget is dead-lettered by the first recovery pass
after the resume, never delivered one extra time. Expired leases
are not recovered while the group is paused either — the janitor skips it, and
`stream_claim_ready` returns `false` so long-polls sleep instead of waking to a
`stream_paused` error. On resume the first recovery pass handles whatever expired
meanwhile. The flag replicates with the rest of the group row, so a promoted
replica stays paused. Scopes: `admin:<coll>`.

`update_stream_group` changes `max_attempts` for ranges claimed afterwards; leases
already in flight keep the budget they were claimed with, so a policy change never
retroactively kills work in progress. `max_attempts` must be positive
(`invalid_query`). Scopes: `admin:<coll>`.

`seek_stream_group` moves the offset to `earliest` (oldest surviving event),
`latest` (stream head) or `{"seq": N}`, and discards the group's leases and dead
letters. It **requires a paused group** and fails with `stream_paused` (409)
otherwise: dropping leases underneath running members loses their work silently,
which is why rewinding is an explicit two-step. `reset_stream_group` does the same
without that guard and is the right call for tests and scripts.

It reports the same `truncated_below` as `reset_stream_group`; a `seq` past the
stream head is rejected with `invalid_query` and leaves the group unchanged.

### Health

`stream_health` answers "is anything wrong right now" with a verdict instead of
raw counters. It needs `read:<coll>` (or database admin when `coll` is omitted) and
never writes.

```json
{"op":"stream_health","coll":"_events"}
```

```json
{"streams":[{"stream":"_events","coll":"_events","head_seq":412901,
  "summary":{"ok":0,"warn":0,"critical":1},
  "groups":[{"group":"order-sync","committed_seq":412800,"head_seq":412901,
    "lag":101,"inflight":100,"dead":0,"dead_ranges":0,"max_attempts":5,
    "paused":false,"redeliveries":12,"truncations":0,"truncated_below":null,
    "seconds_since_commit":4,"expired_leases":0,"state":"warn",
    "findings":[{"code":"lag_growing","severity":"warn",
      "message":"lag grows by 18.4 events/s (368 over 20 s)","value":18.4}],
    "rates":{"window_ms":20000,"lag_per_s":18.4,"dead_per_s":0.0,
      "redeliveries_per_s":0.6}}]}],
 "thresholds":{"stall_warn_ms":60000,"stall_critical_ms":300000,
   "dead_ratio_warn":0.05,"lag_growth_warn":1.0,"redelivery_warn":0.5},
 "sampled_at":1795947147407}
```

| Finding | Severity | Condition |
|---|---|---|
| `truncated_below_committed` | critical | `truncated_below > committed_seq`: retention removed events the group never committed |
| `group_stalled` | warn, critical | lag > 0 and no commit for 60 s, then 300 s |
| `expired_leases` | warn | leases expired more than 5 s ago and still not reclaimed |
| `lag_growing` | warn | lag grew by more than 1 event/s since the previous call |
| `redelivery_storm` | warn | more than 0.5 redeliveries/s: members keep failing batches |
| `dead_letter_ratio` | warn | more than 5% of a group's history is dead (only after 100 events) |
| `paused` | info | the group is paused with work waiting |

`state` is `critical` if any finding is critical, `warn` if any is a warning, `ok`
otherwise.

**Rates need two calls.** The server stores no history: `rates` compares this call
with the previous one for the same `{database, stream, coll, group}` and is absent
on the first call, when the two are less than a second apart, or when
`redeliveries` went backwards (a recreated group). `lag_per_s` is signed — a
negative value means the group is catching up — and `window_ms` says over how long
the rate was measured. Polling every few seconds is what makes it useful; a single
call still returns state and findings.
