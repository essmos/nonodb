# MongoDB wire compatibility for logical sharded collections

Status: design and compliance plan. No protocol or daemon behavior is changed by
this document.
Branch: `shard/mongo-plan`.
Related: `docs/sharding-backend-contract.md`, `docs/columnar-sharding-plan.md`,
`docs/mongodb-compatibility.md`, `docs/mongodb-shadow.md`,
`docs/sharding-todo.md`, `docs/sharding-gui-plan.md`.

Scope: the optional Mongo wire listener in
`nonodb-daemon/src/mongo_wire.rs` and its compatibility with a **logical
sharded collection** as defined by the backend sharding contract. The plan does
not introduce a mongos, a replica set, MongoDB sessions, or cross-shard
transactions.

The central rule is:

> A sharded collection may behave like a MongoDB collection only where NonoDB
> can preserve the observable guarantee. Every other command must return a
> typed MongoDB-style error. Returning `ok: 1` with weaker semantics is a bug,
> not a compatibility feature.

## 1. Audit of the current wire listener

### 1.1 Dispatch and current command set

`dispatch_command()` (`nonodb-daemon/src/mongo_wire.rs:709`) recognizes:

| Command | Handler (current line) | Current behavior |
|---|---|---|
| `hello`, `isMaster`, `ismaster`, `ping`, `buildInfo`, `getParameter`, `connectionStatus` | `command_reply` / `:4013` | Standalone-like hello, `maxWireVersion: 9`; no sessions, no replica-set fields, no mongos fields |
| `saslStart`, `saslContinue`, `logout` | `:750` | Optional SCRAM-SHA-256/SHA-1 |
| `insert` | `insert_command` `:1060` | One database writer; fast path uses one `InsertMany` transaction, fallback emits per-document `writeErrors` |
| `find` | `find_command` `:3050` | One collection, arbitrary sort, hint accepted, cursor when needed |
| `getMore` | `get_more_command` `:3264` | In-process cursor registry keyed by cursor id and connection owner |
| `killCursors` | `kill_cursors_command` `:3310` | Owner-scoped removal |
| `update` | `update_command` `:1157` | Per-entry writes through the single writer; partial `writeErrors` |
| `delete` | `delete_command` `:1293` | Per-entry writes through the single writer |
| `findAndModify` | `find_and_modify_command` `:1371` | Single-collection read/modify/write |
| `count` | `count_command` `:1470` | One collection |
| `distinct` | `distinct_command` `:1535` | One collection, materializes values |
| `aggregate` | `aggregate_command` `:1626` | One collection; streamable subset or materialized result |
| `createIndexes` | `create_indexes_command` `:2276` | One collection; text/TTL special cases |
| `listIndexes` | `list_indexes_command` `:2632` | Single first batch, cursor id `0` |
| `dropIndexes` | `drop_indexes_command` `:2740` | One collection |
| `create` | `create_collection_command` `:2042` | Accepts `columnar`/`timeseries`; **no sharded option** |
| `drop` | `drop_collection_command` `:2108` | One collection |
| `listCollections` | `list_collections_command` `:2155` | Single first batch; **no sharded metadata** |
| `listDatabases` | `list_databases_command` `:2239` | Name list; `sizeOnDisk: 0`, `empty: false` |
| `dropDatabase` | `drop_database_command` `:2225` | One database environment |
| `endSessions`, `refreshSessions` | `:786` | No-op success |
| anything else | `command_not_found` `:4116` | `ok: 0`, code `59`, `CommandNotFound` |

`dbStats`, `collStats`, `shardCollection`, `enableSharding`, `addShard`,
`removeShard`, `split`, `moveChunk`, `commitTransaction`, and
`abortTransaction` are not implemented.

### 1.2 Findings that must be fixed before any sharded behavior is exposed

1. **No sharded create path.** `create_collection_command()` rejects unknown
   options and only understands `timeseries`/`columnar`. There is no
   `sharded: {shards, shard_key, map_size}` handling.
2. **No sharded metadata.** `list_collections_command()` returns
   `name/type/options/info/idIndex` only. It cannot report `sharded`,
   `shard_key`, `shard_count`, `health`, or `catalog_version`.
3. **One collection per command.** Every read/write handler resolves exactly one
   `Collection`; cursors store only one collection name and one paging state.
4. **No routing layer.** Wire commands convert BSON to Extended JSON and submit
   to the single writer. There is no `Route` or `LogicalCollection` step.
5. **ObjectId routing mismatch.** `nonodb-core/src/shard.rs` currently routes
   only string `_id` (`doc_id()` at `:441`, `ShardKey::Hash` at `:245`), while
   the wire accepts ObjectId `_id` (see `bson_map.rs` and the documented BSON
   support). Before sharded wire support, routing must use
   `nonodb_core::id::key_from_value()` (or an equivalent canonical BSON key),
   not raw string ids. Otherwise a common PyMongo/Node dataset fails with
   `InvalidId` or routes inconsistently.
6. **Transactions are silently ignored.** The wire does not inspect `lsid`,
   `txnNumber`, `autocommit`, `startTransaction`, `commitTransaction`, or
   `abortTransaction`. A client that sends transaction fields currently gets
   ordinary autocommit behavior. That is not acceptable for a sharded
   collection and is already questionable for a single collection.
7. **Error mapping is incomplete.** `mongo_code()` (`:3787`) maps unknown
   `ApiError` codes to `(1, "InternalError")`. `cross_shard`,
   `resource_exhausted`, `unavailable_shard`, `catalog_stale`, `catalog_busy`,
   `partial_commit`, and `collection_exists` need explicit Mongo codes and,
   where appropriate, `errorLabels`/`errInfo`.
8. **Unique indexes are only per collection.** For a sharded collection they
   become per shard. `create_indexes_command()` currently accepts `unique: true`
   without checking the shard key.
9. **Index DDL has no all-shard transaction.** `createIndexes`/`dropIndexes`
   return success after one collection operation. A sharded version must not
   report success until every active shard has the same index generation.
10. **`listCollections`/`listIndexes` batching is rejected.**
    `reject_cursor_batching()` refuses positive `cursor.batchSize`. This is
    acceptable while metadata fits in one batch, but a sharded catalog with many
    collections/indexes needs a bounded cursor or an explicit size error.
11. **`dbStats`/`collStats` are missing.** `mongosh` and monitoring tools call
    them. Leaving them as `CommandNotFound` is honest, but the plan must say so
    until an adapter exists.
12. **Shadow mode is not sharding-aware.** `shadow_forward()` forwards write
    commands to one upstream MongoDB. Comparing a logical sharded NonoDB write
    with an unsharded shadow database produces misleading diffs. Shadow mode
    must skip sharded commands and log why.

### 1.3 Classification used below

| Mark | Meaning |
|---|---|
| **pass** | No adapter needed; the command is topology-independent or metadata-only. |
| **adapter** | Needs explicit routing/fan-out/merge with defined semantics. |
| **reject** | Must return a typed MongoDB-style error until the adapter exists. |
| **guard** | Must be rejected even after sharding exists because MongoDB cannot represent the guarantee. |

## 2. Shard-key semantics

### 2.1 Logical model

A sharded collection is one logical namespace with N physical shards. The
catalog owns the shard key, shard count, routing epoch, active catalog version,
and per-shard state. The wire protocol never exposes physical shard names to
ordinary clients; it exposes only logical metadata and logical cursors.

The backend contract currently defines:

- default key: `hash(_id)`;
- optional import/test key: `suffix` (`<id>-s<shard>`), gated by
  `NONODB_ALLOW_SUFFIX_SHARD_KEY=1`;
- P0 profile: columnar shards only (see `docs/sharding-backend-contract.md` §4.1);
- no online resharding and no automatic rebalance.

The wire plan inherits those decisions. Sharding is a separate axis from
`profile`: a sharded columnar collection still reports `profile: "columnar"`.

### 2.2 Canonical routing key

Routing must be deterministic for every BSON `_id` type the wire accepts,
including strings, ObjectIds, and the BSON types already supported by
`nonodb_core::id`.

Required rule:

```text
route_key = nonodb_core::id::key_from_value(_id)
shard_id  = stable_hash(route_key) % shard_count
```

- `id::key_from_value()` already reserves a private prefix for ObjectIds and
  rejects user strings that collide with it.
- The same `_id` must always map to the same shard for the lifetime of a
  catalog version.
- The shard count is immutable within a catalog version. Changing it requires a
  new version and a controlled migration, not a silent `% new_count`.
- Routing must never fall back to shard `0` or to a hash when a shard key is
  missing or malformed. A missing/invalid key is a typed error.
- `suffix` is an import helper only. On the wire it behaves like `hash` unless
  the environment explicitly enables suffix routing; a missing or out-of-range
  suffix must be an error, not a hash fallback.

The backend currently has a hash fallback for a missing suffix in
`ShardKey::Suffix` (`shard.rs:248-253`). That is acceptable for an import tool but
not for wire semantics: a client must never be told an arbitrary shard handled
its document. The wire adapter must validate the suffix before routing.

### 2.3 Document `_id` and upsert

- `insert` without `_id` may generate an ObjectId **before** routing, exactly
  once per document. The generated id is returned in the normal write result.
- `insert` with `_id` routes by that value. `_id` remains unique because one
  `_id` maps to exactly one shard.
- `update`/`delete`/`findAndModify` route only when the filter proves a single
  shard-key value:
  - `{_id: <value>}` is routable;
  - `{_id: {$in: [<values>]}}` is a bounded multi-shard operation and is P2;
  - any other filter is a scatter operation and is P0/P1 `cross_shard`;
  - `upsert: true` without an exact shard-key equality is rejected, because
    inventing an `_id` would put the document on an arbitrary shard.
- `findAndModify` with an exact `_id` ignores `sort` (single document), as
  MongoDB does. Without an exact `_id` it is rejected until a scatter adapter
  exists.
- `find` with an exact `_id` is always point-routed. `find` with a filter that
  implies one shard key (including full equality on a non-`_id` shard key, if
  added later) may be point-routed. A filter that only contains the shard key in
  an operator that cannot be reduced to one value is not point-routed.

### 2.4 Wire surface for shard creation

There is no MongoDB-standard `sharded` option for `create`. The proposed wire
surface is a NonoDB extension on the existing command:

```javascript
db.runCommand({
  create: "docs",
  sharded: { shards: 10, shard_key: "hash", map_size: 34359738368 },
  columnar: { bucketMaxDocs: 512 }
})
```

Rules:

- `sharded` absent: exactly today's behavior.
- `sharded.shards`: integer `1..NONODB_SHARD_MAX_COUNT`; otherwise
  `BadValue`/`shard_limit`.
- `sharded.shard_key`: `"hash"` (default) or `"suffix"` behind the backend env
  gate.
- `map_size` is per shard and page-aligned; validation is shared with
  `create_collection`.
- `profile` must be absent or `columnar` in P0, matching the backend contract.
  `vault`, `timeseries`, and `standard` combined with `sharded` return
  `invalid_collection_profile`.
- `create` is idempotent only in the negative sense: an existing name returns
  `NamespaceExists` (Mongo code `48`), never a silent recreate.
- Drivers that validate unknown `create` options may refuse the extension.
  Tests must use `db.command({...})`/`runCommand`; ordinary driver
  `createCollection` is not a portable way to request sharding.
- `shardCollection`, `enableSharding`, and mongos administration commands are
  **not** implemented. Online conversion of an existing collection is not
  supported. Return `CommandNotSupported` with an `errInfo` pointing at
  `create` + `sharded` rather than pretending to shard.

### 2.5 Routing matrix

| Operation / filter | P0 | P1 | P2 | Contract |
|---|---|---|---|---|
| `find` / `count` / `findAndModify` with exact `_id` | point | point | point | One shard; identical result shape |
| `insert` one document / `insertMany` | point / per-doc | same | same | `_id` generated before routing if absent |
| `update`/`delete` exact `_id`, `multi:false` | point | point | point | One shard |
| `update`/`delete` exact `_id`, `multi:true` | point | point | point | `_id` is unique, so one shard; validate the exact-equality case |
| `update`/`delete`/`findAndModify` without exact shard key | `cross_shard` | `cross_shard` | bounded scatter with per-shard counts or explicit continuation | Never silently touch one shard |
| `upsert` without exact shard key | `cross_shard` | `cross_shard` | reject or require a client-supplied shard key | No arbitrary placement |
| `find` without shard key, no sort, bounded limit | `unsupported_operation` | bounded scatter | same | No global order guarantee |
| `find` without shard key with sort | `unsupported_operation` | `unsupported_operation` | per-shard TopK + k-way merge | Only if total order and memory budget are defined |
| `find` with `hint` | `unsupported_operation` | `unsupported_operation` | per-shard hint only if every shard has the index | A hint names a physical index, not a global one |
| `count` with empty filter | `adapter` (sum) | same | same | Cheap and exact per active shard |
| `count` with filter | `unsupported_operation` | per-shard sum | same | Same predicate on every shard |
| `distinct` with shard-key equality | point | point | point | One shard |
| `distinct` without shard key | `unsupported_operation` | `unsupported_operation` | bounded global dedupe with memory cap | Values can exceed the batch budget |
| `aggregate` leading `$match` with exact shard key | pass-through | pass-through | pass-through | Entire pipeline on one shard |
| `aggregate` document-local/mergeable without global sort | `unsupported_operation` | concatenate + bounded merge | k-way merge | Only stages with defined shard-local semantics |
| `aggregate` with `$group`, `$lookup`, `$facet`, `$setWindowFields` | `unsupported_operation` | `unsupported_operation` | only after explicit partial/final plan | Not silently concatenated |
| `aggregate` with `$out`/`$merge` targeting a sharded collection | `unsupported_operation` | same | same | Cross-shard write stage is forbidden |
| `createIndexes` / `dropIndexes` | `unsupported_operation` | all-shard adapter | same | No partial success reported as success |
| `listIndexes` | intersection metadata | intersection + presence | same | No per-shard-only index is advertised as global |
| `listCollections` | metadata adapter | same | same | Always additive fields |
| `create` / `drop` | staging adapter | same | same | Catalog publish/drop is atomic w.r.t. readers |
| `listDatabases`, `dbStats`, `collStats` | `listDatabases` existing; stats `reject` | stats adapter | same | Sum shard bytes/rows or say `unsupported` |
| `hello`, `buildInfo`, `ping`, `getParameter` | pass | pass | pass | Remain standalone; never claim mongos/replica set |

## 3. Unique indexes

### 3.1 What is actually unique

- `_id` is globally unique without a global index because routing is a function
  of `_id`.
- Every other unique index is created independently on each shard. Two
  documents with the same key can live on different shards.
- A `listIndexes` response that says `unique: true` for such an index would be a
  lie: it promises a collection-wide constraint that NonoDB does not enforce.
- A client that relies on a non-shard-key unique index for upsert deduplication
  would create duplicates on different shards.

### 3.2 Required rule

`createIndexes` with any `unique: true` index is accepted only when the index
key contains the shard key as a prefix, matching MongoDB's sharded-unique-index
rule:

- default `hash(_id)`: only `_id` (or a compound index whose first field is
  `_id`) qualifies. `_id` itself is already unique; a redundant unique `_id`
  index should be rejected or treated as the existing `_id_` index.
- future field shard key: the unique index key must start with that field.
- sparse/partial unique indexes follow the same rule. The partial filter must
  not make the index non-global in a way the catalog cannot express.

Otherwise:

```json
{
  "ok": 0.0,
  "errmsg": "unique index without the shard key is not globally enforceable on a sharded collection",
  "code": 115,
  "codeName": "CommandNotSupported",
  "errInfo": {
    "nonodb_code": "unsupported_operation",
    "group": "index",
    "reason": "unique_requires_shard_key",
    "index": "email_1",
    "shard_key": "hash(_id)"
  }
}
```

### 3.3 Index DDL semantics

- `createIndexes` on a sharded collection is one catalog-version transaction:
  1. validate every spec and the unique rule;
  2. build on every active shard;
  3. record the index generation in the catalog;
  4. only then return success.
- If one shard fails, the collection becomes `degraded`; the index is not
  advertised as usable. `listIndexes` returns the intersection of indexes
  present on **all** active shards, plus extension fields such as
  `shards_present`/`shard_total` if useful to NonoDB clients. Never hide a
  partially built index behind a normal Mongo index document.
- `dropIndexes` must drop on every shard. A partial drop is `degraded` and
  retryable; it must not return `ok: 1` as if the index were gone everywhere.
- `listIndexes` must include the `_id_` index once, not once per shard.
- TTL indexes remain a logical collection TTL in the catalog, applied to every
  shard in the same version bump. A shard that has not converged makes the
  collection `degraded`; `listCollections.health` reports it.

## 4. Cross-shard transactions and partial commit

### 4.1 Transaction policy

NonoDB has no MongoDB sessions and no two-phase commit across shard
environments. The wire must therefore reject transaction intent explicitly:

| Client input | Response |
|---|---|
| `commitTransaction`, `abortTransaction` | `CommandNotSupported` (code `115`, `errInfo.group = "transactions"`) |
| any command with `startTransaction: true` | `OperationNotSupportedInTransaction` (code `263`) |
| any command with `autocommit: false` | same |
| any mutating command with `txnNumber` | same |
| `lsid` alone, no transaction fields | ignore for compatibility (it is not a transaction) |
| `readConcern: snapshot` / `"majority"` | existing `BadValue`; keep rejecting |
| `writeConcern: w > 1`, `"majority"`, `wtimeout > 0` | existing `BadValue`; keep rejecting |

Rationale: accepting `txnNumber` while executing immediately would give a
client a false atomicity guarantee. `readConcern: local` remains per-shard, not
a global snapshot; document that a scatter read may observe different shard
snapshots during a concurrent catalog change.

`writeConcern: w:1` on a sharded write means "each attempted shard committed
locally with w:1". It is not a global majority write and does not imply that
all shards were attempted or committed.

### 4.2 Partial commit on writes

MongoDB write commands already have a per-document error channel:
`writeErrors[]`, with a top-level `n`. The wire should use that channel rather
than inventing a top-level `partial_commit` code that drivers cannot interpret.

Rules:

1. **Zero shards committed, failure before any write**: top-level `ok: 0` with
   a standard Mongo code (`HostUnreachable`, `BadValue`, `CommandNotSupported`,
   …) and `errInfo`.
2. **At least one document committed and at least one failed**: top-level
   `ok: 1`, `n` = number of successful writes, `writeErrors[]` for failed
   documents in original request order. Each entry carries `errInfo` with
   `shard`, `catalog_version`, and `retry_safe`.
3. **Ordered writes**: the coordinator must preserve MongoDB's "stop after the
   first error" semantics. The safe P0 implementation is to execute ordered
   documents in request order (or contiguous same-shard runs with an explicit
   barrier) so that no document after the first failing index is committed.
   Parallel per-shard execution of an ordered batch is forbidden until a
   coordinator can prove the prefix property.
4. **Unordered writes**: partition by shard, execute per-shard transactions,
   collect all per-document errors, and sort `writeErrors` by original index.
5. **Commit failure after a shard wrote**: report every affected document as a
   `writeErrors` entry with `HostUnreachable`/`ShutdownInProgress`, not as a
   plain success. If the outcome is unknown, add `errInfo.retry_safe: false`
   unless the operation is idempotent (insert with a known `_id`, or a request
   carrying a NonoDB idempotency key).
6. **DDL is not a document batch**: `createIndexes`/`dropIndexes` partial
   application returns top-level `ok: 0` with `errInfo.committed_shards`,
   `failed_shards`, `catalog_version`, and `retry_safe`. It must never be
   reported as `ok: 1`.
7. **No retryable-write claim without identity**: the wire has no sessions and
   no `txnNumber`-based retry table. Do not set the `RetryableWriteError` label
   for non-idempotent updates unless a request identity is present. Inserts
   with a fixed `_id` are naturally safe: a retry either succeeds or returns
   `DuplicateKey`.

Example partial insert:

```json
{
  "n": 2,
  "writeErrors": [
    {
      "index": 2,
      "code": 6,
      "codeName": "HostUnreachable",
      "errmsg": "shard 3 is unavailable",
      "errInfo": {
        "shard": 3,
        "catalog_version": 7,
        "retry_safe": false,
        "nonodb_code": "unavailable_shard"
      }
    }
  ],
  "ok": 1.0
}
```

The HTTP API may keep its richer `partial_commit` error document. The Mongo
wire must translate it into the fields above; it must not serialize the HTTP
error shape on the wire.

### 4.3 What cannot be promised

- No all-or-nothing insertMany across shards.
- No cross-shard `updateMany`/`deleteMany` atomicity.
- No snapshot isolation across shards.
- No cross-shard `$out`/`$merge`.
- No transaction retry labels or causal consistency.
- No guarantee that a cursor opened before a catalog publish sees the new
  shard set; such a cursor is invalidated (`CursorNotFound`/`catalog_stale`).

## 5. `listCollections` metadata

The response stays a normal MongoDB cursor document. New fields are additive;
existing fields and ordering stay unchanged.

```json
{
  "cursor": {
    "id": 0,
    "ns": "app.$cmd.listCollections",
    "firstBatch": [
      {
        "name": "users",
        "type": "collection",
        "options": {},
        "info": {"readOnly": false},
        "idIndex": {"v": 2, "key": {"_id": 1}, "name": "_id_"},
        "sharded": false
      },
      {
        "name": "docs",
        "type": "collection",
        "options": {"columnar": {"bucketMaxDocs": 512, "bucketMaxBytes": 524288, "compression": "balanced"}},
        "info": {"readOnly": false},
        "idIndex": {"v": 2, "key": {"_id": 1}, "name": "_id_"},
        "sharded": true,
        "shard_key": "hash",
        "shard_key_field": "_id",
        "shard_count": 10,
        "catalog_version": 7,
        "health": {
          "state": "ok",
          "shards_total": 10,
          "shards_open": 10,
          "shards_missing": 0,
          "shards_failed": 0,
          "active_catalog_version": 7,
          "repair_required": false
        }
      }
    ]
  },
  "ok": 1.0
}
```

Field contract:

| Field | Type | When | Rule |
|---|---|---|---|
| `sharded` | bool | always | `false` for every existing collection; present so clients need no missing-field branch |
| `shard_key` | string | sharded only | `"hash"` or `"suffix"`; future `"field:<name>"` |
| `shard_key_field` | string | sharded only | `"_id"` in P0; extension field, not a MongoDB standard |
| `shard_count` | int | sharded only | Active shard count from the catalog |
| `catalog_version` | int | sharded only | Version the read resolved against |
| `health.state` | string | sharded only | `ok`, `degraded`, `building`, `dropping`, `failed` |
| `health.shards_total` | int | sharded only | Catalog count |
| `health.shards_open` | int | sharded only | Currently openable shards |
| `health.shards_missing` | int | sharded only | Missing directories/envs |
| `health.shards_failed` | int | sharded only | Unreadable/unopenable shards |
| `health.active_catalog_version` | int | sharded only | Must equal `catalog_version` for a normal read |
| `health.repair_required` | bool | sharded only | Startup reconciliation needs an operator |

Rules:

- `options` come from the logical catalog, never from a single shard.
- `nameOnly: true` keeps MongoDB behavior: only `name`/`type` are returned.
  Sharded metadata is omitted; clients that need it must not use `nameOnly`.
- `filter` is applied to the metadata document after shard fields are added.
- Auth filtering happens before metadata is emitted. Unauthorized principals
  must not learn `shard_count`, `health`, or `catalog_version`.
- `listCollections` is cacheable in the HTTP daemon. The catalog publish/drop
  and health transition must invalidate the cache; for sharded listings include
  `catalog_version` in the cache key so stale health is not served for 30 s.
- Do not use the nested GUI `sharded: { enabled, ... }` shape on the wire. The
  wire uses the flat additive fields above; the HTTP API may keep its richer
  nested shape with a documented mapping.

### 5.1 `health` behavior

| State | Wire behavior |
|---|---|
| `ok` | Full P0 surface |
| `degraded` | Point ops on affected ids return `HostUnreachable`/`errInfo.shard`; scans that need every shard fail with the same code; metadata reads still work |
| `building` | Old catalog version serves reads; `create`/`drop`/`set_*` return `catalog_busy` (code `91`, retryable) |
| `dropping` | Point reads return `NamespaceNotFound`; `drop` is idempotent; new cursors are rejected |
| `failed` | Data ops fail; only inspection and `drop` are allowed |

`dbStats`/`collStats` must expose the same health/version fields if they are
implemented; they must not report a healthy single collection while a shard is
missing.

## 6. Cursors, `getMore`, and `killCursors`

### 6.1 Current cursor model

`nonodb-daemon/src/cursor.rs` keeps a process-local `Registry`:

- state keyed by a monotonically allocated `u64`;
- owner `"mongo:<connection_id>"`;
- one `Kind` (`Find`, `Aggregate`, `MaterializedAggregate`);
- `last_id`/`skip` paging, `remaining` limit, `batch_size`;
- global `MAX_CURSORS = 1024`;
- idle expiry `300 s`;
- `begin()` rejects a second concurrent reader and checks owner/expiry;
- `finish()` removes exhausted cursors;
- `getMore` ignores the MongoDB `collection` field and `killCursors` ignores
  its namespace.

### 6.2 Required sharded cursor state

A sharded cursor must carry, in addition to today's fields:

```text
logical database + collection
catalog_version at open time
routing plan / shard key
per-shard resume state (last_id per shard, or skip per shard)
global remaining limit, global skip, batch size
merge mode: none (single shard) | concatenate | k-way sorted
deadline from maxTimeMS
```

Do **not** store open `Store` handles in a cursor. A cursor outlives any
request and must not keep shard environments mapped. Store only logical resume
tokens and reacquire a bounded shard handle for each `getMore`. This also makes
cursor expiry independent of shard-environment LRU.

Recommended implementation shape:

```rust
// nonodb-daemon/src/cursor.rs (new variants)
enum Kind {
    Find { .. },                    // existing single-collection
    Aggregate { .. },               // existing single-collection
    MaterializedAggregate { .. },   // existing
    ShardedFind {
        coll: String,
        filter: Value,
        projection: Option<Value>,
        sort: Vec<(String, i32)>,
        global_skip: usize,
        // per-shard keyset/skip state
        shards: Vec<ShardCursorState>,
        catalog_version: u64,
        merge: MergeMode,
        ..
    },
    ShardedMaterialized { docs: Arc<Vec<Value>>, offset: usize, .. },
}
```

`ShardCursorState` must be serializable enough to survive a cloned state:
`shard_id`, `last_id: Option<Value>`, `skip_applied: usize`, `remaining:
Option<usize>`, `exhausted: bool`. Never store a live read transaction.

### 6.3 Routing on `find`/`aggregate`

1. Resolve the logical collection and its catalog version once.
2. If the filter has an exact shard key, create a **point** plan with one shard.
   A point find can still return a cursor when `batchSize` is smaller than the
   result; it must page the same shard and report the logical namespace.
3. Otherwise create a **scatter** plan over active shards, in ascending shard
   id for deterministic tests.
4. A cursor is invalid if `catalog_version` differs from the active catalog
   version on `getMore` (`catalog_stale` → Mongo `CursorNotFound`, code `43`),
   or if the logical collection is dropped (`NamespaceNotFound`, code `26`).
5. If any required shard is unavailable, fail the **initial** command with
   `HostUnreachable` and do not create a cursor. If a shard becomes unavailable
   during `getMore`, close the cursor and return an error; do not return a
   silently truncated result.

For scatter `find` without a sort, P1 may concatenate shard pages in shard-id
order. There is no global order guarantee; document it in
`listCollections`/client docs. Do not apply global `skip`/`limit` per shard
twice: each shard fetches `skip + limit` candidates (bounded by
`collection::max_find_docs()`), then the coordinator applies global skip/limit.
For a sorted scatter, fetch a bounded TopK per shard (`skip + limit`), then
k-way merge and apply global skip/limit.

### 6.4 Merge sort

Sorted scatter is P2, but the contract must be fixed now:

- comparator: the same total BSON ordering as the single-collection path
  (`nonodb_core` sort semantics), including numeric type ordering and
  `_id` tie-break;
- tie-break: `(sort_value..., _id, shard_id)` so results are deterministic and
  no document appears twice or disappears between pages;
- no collation (the wire already rejects it);
- descending fields reverse only the field comparator, not the internal tie
  break;
- k-way merge with at most `NONODB_SHARD_FANOUT_MAX` active shard readers and a
  bounded heap; call `memory::check` before allocating the merge buffer;
- if the merged candidate set exceeds the budget, return `resource_exhausted`
  rather than truncating silently;
- `sort` by `$natural`/`_id` uses keyset paging per shard; other sort keys use
  skip paging, which is documented as re-sorting each batch and can miss
  concurrent inserts in the same way as today's single-collection path.

### 6.5 `getMore` and `killCursors`

- `getMore` looks up the logical cursor id. It must validate that the command's
  `collection` field matches the cursor's logical collection; otherwise return
  `CursorNotFound`. This is stricter than today and prevents cross-namespace
  cursor use.
- `batchSize` applies globally, not per shard. The coordinator may fetch more
  candidates internally but returns at most `batchSize` documents.
- Return `nextBatch` with the logical `ns`, never a shard namespace.
- `killCursors` validates the namespace and removes only the owner's cursor.
  Shard-side state is stateless (resume tokens), so no shard cursor needs a
  separate kill. If a future implementation does open shard cursors, close them
  best-effort and make `killCursors` idempotent.
- `singleBatch: true` or negative `limit` closes the cursor after the first
  batch, including in the sharded path.
- `batchSize: 0` still opens a cursor with an empty first batch. For a scatter
  plan, validate routing/catalog health before opening; do not defer a
  guaranteed failure to the first `getMore`.
- Expiry: keep the existing 300 s idle timeout and 1024-cursor cap. A sharded
  cursor does not get a longer lifetime. If a cursor expires, `getMore` returns
  `CursorNotFound` (43), not a partial batch.
- `maxTimeMS`: treat it as a deadline for the whole logical operation. For
  scatter, each shard gets the remaining budget; a timeout returns
  `MaxTimeMSExpired` (50) and closes the cursor.

### 6.6 Cursor namespace and auth

- Cursor ids are opaque to clients; do not encode shard ids in the id.
- Cursor state is owner-scoped by connection. Re-check collection visibility on
  `getMore` if the principal can change during a connection (auth file reload);
  at minimum, never let a cursor bypass a database/collection permission check
  performed at `find` time.
- A cursor opened against a sharded collection must not become readable if the
  collection is dropped and recreated with the same name. Include the catalog
  version/collection generation in the cursor state and invalidate on mismatch.

## 7. MongoDB compatibility: what can be faked, what must be an error

### 7.1 Can be represented honestly

- Standalone `hello`/`isMaster`/`buildInfo` for a single NonoDB process. Do not
  add `msg: "isdbgrid"`, `setName`, or replica-set fields; the listener is not
  mongos and does not implement mongos commands.
- Additive `listCollections` metadata; drivers ignore unknown keys.
- `listDatabases` for logical databases only; shard directories never appear as
  databases.
- Point-routed CRUD by `_id`, including ObjectId `_id`.
- `count` as a sum of per-shard counts (P1).
- Bounded unsorted scatter reads with documented absence of global ordering
  (P1).
- Sorted scatter via k-way merge once the total order and memory cap are
  implemented (P2).
- Index metadata as an **intersection** across active shards, with extension
  fields for per-shard presence (P2).
- Per-shard `maxTimeMS` with a documented overall deadline.
- `readConcern: local`/`available` as per-shard snapshots, explicitly not a
  global snapshot.
- `writeConcern: w:1` as per-shard local durability.

### 7.2 Must be an explicit error

| Feature | Required behavior |
|---|---|
| Sessions/transactions (`txnNumber`, `autocommit:false`, `commitTransaction`, `abortTransaction`) | `CommandNotSupported`/`OperationNotSupportedInTransaction`; never execute nontransactionally |
| Unique index without the shard key | `CommandNotSupported` + `errInfo.reason` |
| Global sort before P2 | `CommandNotSupported` + `errInfo.reason = "global_sort"` |
| `hint` on a sharded scatter | `CommandNotSupported`; no global index exists |
| Cross-shard `updateMany`/`deleteMany`/upsert without shard key | `BadValue`/`cross_shard` + `errInfo` |
| `distinct` without a shard key before P2 | `CommandNotSupported` |
| `$group`/`$lookup`/`$facet`/`$setWindowFields` across shards before a merge plan | `CommandNotSupported` |
| `$out`/`$merge` into a sharded collection | `CommandNotSupported` |
| `createIndexes`/`dropIndexes` on a sharded collection before the all-shard adapter | `CommandNotSupported` |
| `dbStats`/`collStats` before the stats adapter | `CommandNotFound` (59) or `CommandNotSupported`; not invented numbers |
| `shardCollection`, `enableSharding`, `addShard`, `moveChunk`, balancer commands | `CommandNotSupported` with an alternative, not success |
| `watch`/change streams | `CommandNotFound`/`CommandNotSupported`; no fake event stream |
| `w:majority`/`w>1`, `wtimeout`, `readConcern: snapshot` | Existing `BadValue`; keep rejecting |
| Collation, `let`, `min`/`max`, tailable/awaitData, `noCursorTimeout` | Existing `BadValue`; keep rejecting |
| `collStats`/`dbStats` on a degraded collection | Return health/partial markers or an error; never a healthy total |

### 7.3 Unacceptable differences

These are release blockers even if a workload appears to pass:

1. `insertMany` returns `ok: 1` and no `writeErrors` while some shards failed.
2. A unique index is reported as `unique: true` but is only per-shard.
3. A scatter result is returned as if it had a global sort order.
4. A filter without a shard key silently updates/deletes on one shard.
5. Transaction fields are accepted and executed as ordinary writes.
6. A cursor mixes catalog versions or silently omits a failed shard.
7. `listCollections.health = ok` while a shard is missing or an index build is
   partial.
8. `w:majority` or a replica-set/mongos topology is claimed when it does not
   exist.
9. `$out`/`$merge` publishes a partially written sharded target.
10. A partial index DDL or TTL/settings fan-out returns success.
11. `dbStats`/`collStats` report only the database environment and omit shard
    bytes without a marker.
12. Error messages alone are used for control flow; clients must get stable
    `code`/`codeName` and, for writes, `errorLabels`.

### 7.4 Error mapping

Extend `mongo_code()` and `mongo_error()` with standard MongoDB codes plus an
`errInfo` document for NonoDB details. Proposed mapping (verify against the
MongoDB error-code table and driver retry logic before implementation):

| `ApiError.code` | Mongo code | `codeName` | Notes |
|---|---:|---|---|
| `cross_shard` | 2 | `BadValue` | `errInfo.reason` explains the missing shard key; not retryable as-is |
| `unsupported_operation` | 115 | `CommandNotSupported` | `errInfo.group`, `reason`, `alternatives` |
| `unavailable_shard` | 6 | `HostUnreachable` | Add `RetryableWriteError` only when no write was performed or retry is safe |
| `resource_exhausted` | 8 | `UnknownError` | Add `RetryableWriteError`; `errInfo` carries limit/usage; final code needs a documented decision |
| `catalog_busy` | 91 | `ShutdownInProgress` | Short retry; `errInfo.catalog_version/state` |
| `catalog_stale` | 43 | `CursorNotFound` | For `getMore`; top-level metadata reads may use 91/`catalog_busy` |
| `partial_commit` | — | — | Must not be a top-level wire code; translate to `writeErrors`/`errInfo` |
| `shard_limit` | 2 | `BadValue` | `errInfo.requested/limit` |
| `collection_exists` | 48 | `NamespaceExists` | Fixes today's invalid-query mapping |
| `invalid_collection_profile` | 2 | `BadValue` | `errInfo.profile/sharded` |
| `duplicate_key` | 11000 | `DuplicateKey` | Existing |
| `cursor_not_found` | 43 | `CursorNotFound` | Existing |
| `index_not_found` | 27 | `IndexNotFound` | Existing |
| `not_found` | 26 | `NamespaceNotFound` | Existing |
| `timeout` | 50 | `MaxTimeMSExpired` | Existing |
| `invalid_query`, `invalid_id`, `invalid_json`, `invalid_collection` | 2 | `BadValue` | Existing |
| `unauthorized`/`forbidden` | 13 | `Unauthorized` | Existing |
| `authentication_failed` | 18 | `AuthenticationFailed` | Existing |

`errInfo` is the right place for NonoDB-specific data because MongoDB drivers
preserve it and do not require it to match a fixed schema. Do not overload
`errmsg` for machine-readable data.

## 8. Client tests and smoke matrix

### 8.1 Existing harness

- `scripts/mongo_wire_test.py` — PyMongo protocol/CRUD/cursor coverage.
- `scripts/mongo_ddl_test.py` — create/drop/index DDL.
- `scripts/mongo_conformance_test.py` — same workload against NonoDB and real
  MongoDB; comparison harness.
- `scripts/mongo_export_test.py`, `scripts/mongo_wire_auth_test.py`,
  `scripts/mongo_wire_limits_test.py`, `scripts/mongo_ttl_restart_test.py`,
  `scripts/mongo_shadow_test.py`, `scripts/mongo_portability_check.py`.
- `scripts/mongo_driver_node_test.js` — official Node `mongodb` 6.x driver.
- `scripts/mongo_driver_go_test.go` — official Go driver 1.17.x.
- `scripts/mongo_drivers_test.sh` — runs Node and Go in a temporary directory.
- `docs/mongodb-compatibility.md` currently says `mongosh` is not supported.

There is no Rust MongoDB-driver test and no sharded wire test. Both are gaps.

### 8.2 New test files

| File | Purpose |
|---|---|
| `scripts/mongo_shard_fixture.py` | Create/drop sharded fixtures through the daemon HTTP API; wait for `health=ok`; seed documents with string and ObjectId `_id` |
| `scripts/mongo_shard_test.py` | PyMongo positive/negative sharded suite (metadata, point CRUD, cursors, errors, partial writes) |
| `scripts/mongo_shard_driver_node_test.js` | Node driver suite mirroring the PyMongo cases |
| `scripts/mongo_shard_driver_go_test.go` | Go driver suite (same assertions, including `errorLabels`/`errInfo`) |
| `scripts/mongo_shard_driver_rust_test/` | `Cargo.toml` + `src/main.rs` using the official `mongodb` Rust crate; run only in CI where the toolchain is available |
| `scripts/mongo_shard_shell_test.sh` | `mongosh --eval` smoke tests; skip with a clear message if `mongosh` is absent |
| `scripts/mongo_drivers_test.sh` (extend) | Run the sharded Node/Go/Rust suites when `NONODB_MONGO_SHARD_URL` is set |

Fixtures must use both a wire `create` with `sharded` and an HTTP-created
sharded collection, so the extension and the daemon path are both covered.
Use a dedicated database name per run and drop it at the end. Never run these
tests against `/home/docker/nono-ts-general/data` or a live import.

### 8.3 Assertions common to every client

1. `listCollections` on a standard collection still has `sharded: false` and no
   shard fields.
2. Sharded collection reports `sharded: true`, `shard_key`, `shard_count`,
   `catalog_version`, and a complete `health` object.
3. Point insert/find/update/delete/findAndModify with string and ObjectId `_id`
   work and route deterministically across repeated runs.
4. `insertMany` with documents for multiple shards: `n` is correct; no
   `writeErrors` on success; ordered/unordered error indexing matches MongoDB.
5. Filter without `_id` for update/delete returns `cross_shard`/`BadValue` with
   `errInfo`, and does not modify any document.
6. `find` with exact `_id` and small `batchSize` returns a cursor; `getMore`
   returns the rest; `killCursors` succeeds and a later `getMore` returns
   `CursorNotFound`.
7. Sorted scatter (when enabled) returns exactly the same order as a
   single-collection equivalent and has no duplicates/missing docs across pages.
8. `count` equals the sum of per-shard counts; `distinct` (when enabled) has no
   cross-shard duplicates.
9. `createIndexes` on a sharded collection either exists on every active shard
   or returns an error; `listIndexes` never advertises a per-shard-only unique
   index.
10. A unique index without the shard key is rejected with a stable code.
11. Transaction fields and `commitTransaction`/`abortTransaction` are rejected;
    no document is written.
12. `writeConcern: majority`/`w>1` is rejected; `w:1` is accepted.
13. A stopped/failed shard produces `HostUnreachable` on routed ids, metadata
    still shows `degraded`, and other ids keep working.
14. A catalog publish/version change invalidates an old cursor with
    `CursorNotFound`.
15. `hello`/`buildInfo` never claim a replica set or mongos.

### 8.4 Smoke-test matrix

Legend: `P` = PyMongo, `N` = Node driver, `G` = Go driver, `R` = Rust driver,
`S` = `mongosh`.

| Scenario | P | N | G | R | S | Expected |
|---|---|---|---|---|---|---|
| Standard collection regression (`sharded:false`) | ✓ | ✓ | ✓ | ✓ | ✓ | No behavior change |
| Sharded metadata (`listCollections`) | ✓ | ✓ | ✓ | ✓ | ✓ | Additive fields, health `ok` |
| `create` with `sharded` / `drop` | ✓ | ✓ | ✓ | ✓ | ✓ | Staging/publish/drain; idempotent drop |
| Point insert/find/update/delete by string `_id` | ✓ | ✓ | ✓ | ✓ | ✓ | One shard, same result shape |
| Point CRUD by ObjectId `_id` | ✓ | ✓ | ✓ | ✓ | ✓ | Canonical routing, no `InvalidId` |
| `insertMany` multi-shard success/partial | ✓ | ✓ | ✓ | ✓ | ✓ | `n` + `writeErrors`; no false `ok` |
| Ordered/unordered error indices | ✓ | ✓ | ✓ | ✓ | ✓ | Original request indices preserved |
| `find` + `getMore` + `killCursors` (point) | ✓ | ✓ | ✓ | ✓ | ✓ | Logical ns, cursor id stable |
| Scatter `find` unsorted, limit/skip | ✓ | ✓ | ✓ | ✓ | ✓ | Bounded; no global order claim |
| Scatter `find` sorted (P2) | ✓ | ✓ | ✓ | ✓ | ✓ | K-way merge, deterministic |
| `count` sharded | ✓ | ✓ | ✓ | ✓ | ✓ | Exact sum |
| `distinct` shard key / global (P2) | ✓ | ✓ | ✓ | ✓ | ✓ | Point vs dedupe behavior |
| `aggregate` point pipeline / mergeable / blocking | ✓ | ✓ | ✓ | ✓ | ✓ | Point works; blocking rejects with reason |
| Index DDL on all shards / unique rule | ✓ | ✓ | ✓ | ✓ | ✓ | No partial success |
| `dropIndexes` all shards | ✓ | ✓ | ✓ | ✓ | ✓ | Idempotent error/repair path |
| `listDatabases`, `dbStats`, `collStats` | ✓ | ✓ | ✓ | ✓ | ✓ | Sums or explicit unsupported |
| Transaction fields rejected | ✓ | ✓ | ✓ | ✓ | ✓ | No writes, stable code |
| `w:majority` rejected | ✓ | ✓ | ✓ | ✓ | ✓ | `BadValue` |
| Degraded shard | ✓ | ✓ | ✓ | ✓ | ✓ | `HostUnreachable` + health `degraded` |
| Catalog version change during cursor | ✓ | ✓ | ✓ | ✓ | ✓ | `CursorNotFound` |
| Auth-filtered sharded metadata | ✓ | ✓ | ✓ | ✓ | ✓ | No existence leak |
| `hello`/`buildInfo` topology | ✓ | ✓ | ✓ | ✓ | ✓ | Standalone only |

`mongosh` is currently documented as unsupported. The shell suite is therefore
an opt-in acceptance gate: if `mongosh` is installed and the basic CRUD/cursor
matrix passes, update `docs/mongodb-compatibility.md` from ❌ to 🟡 with the
explicit sharded limits. Do not mark it supported based only on `hello`.

### 8.5 Test execution policy

- Tests must create their own databases and clean them up; no destructive
  operations on existing data.
- Sharded tests require a daemon started with a disposable data root and the
  sharding feature enabled; they must not use the import process or
  `/home/docker/nono-ts-general/data`.
- The test runner may be invoked manually or in CI, but this planning branch
  does not run `cargo`, `npm`, `gh`, or `git push`.
- For each scenario, assert `code`/`codeName`/`errorLabels`/`errInfo`, not only
  human-readable `errmsg`.
- Performance smoke: point routing should be O(1) shard selection; scatter
  should respect `NONODB_SHARD_FANOUT_MAX` and the memory budget. Record
  `catalog_version` and shard counts in artifacts.

## 9. Implementation stages, files, and done criteria

### W0 — Guardrails and error vocabulary (no sharded data path yet)

Files:

- `nonodb-daemon/src/mongo_wire.rs` (`validate_mongo_options`,
  `validate_mongo_bson_values`, `dispatch_command`, `mongo_code`,
  `mongo_error`, `write_error`, `shadow_forward`);
- `nonodb-daemon/src/protocol.rs` (`ApiError.details`, mapping);
- `nonodb-core/src/error.rs` (only if new typed variants are required).

Work:

1. Reject transaction fields/commands explicitly.
2. Add `errInfo` and `errorLabels` support to `mongo_error`/`write_error`.
3. Add mappings for `cross_shard`, `unsupported_operation`,
   `unavailable_shard`, `resource_exhausted`, `catalog_busy`, `catalog_stale`,
   `shard_limit`, `collection_exists`, `invalid_collection_profile`.
4. Add the sharding gate (for example `NONODB_MONGO_SHARDING=1`, default off)
   so the current listener is byte-for-byte unchanged until the backend is
   ready.
5. Disable shadow forwarding for sharded collections and log a skip entry.
6. Add unit tests for error mapping and transaction rejection.

Done: workspace compiles; standard wire tests unchanged; every unsupported
sharded-adjacent input returns a stable code without touching data.

### W1 — Logical resolution, `listCollections`, `create`, `drop`

Files:

- `nonodb-core/src/logical.rs` (new), `store.rs`, `shard.rs`, `lib.rs`;
- `nonodb-daemon/src/databases.rs` (shard pool/catalog handle);
- `nonodb-daemon/src/main.rs` (`resolve_collection`);
- `nonodb-daemon/src/mongo_wire.rs` (`list_collections_command`,
  `create_collection_command`, `drop_collection_command`,
  `drop_database_command`);
- `nonodb-daemon/src/cache.rs`.

Work:

1. Resolve a logical collection before every wire handler.
2. Parse `create.sharded` and pass it through the existing staging/publish
   contract; no long shard work inside the writer group commit.
3. Emit `sharded`, `shard_key`, `shard_key_field`, `shard_count`,
   `catalog_version`, `health` in `listCollections`; `sharded: false` for
   standard collections.
4. Filter metadata by principal; invalidate the query cache on publish/drop.
5. Implement `drop` drain/tombstone/GC; `dropDatabase` rejects `building`/
   `dropping`.
6. Map `collection_exists` to `NamespaceExists` (48).

Done: a manually registered sharded fixture appears correctly after restart;
standard `listCollections` output is unchanged except for `sharded: false`;
kill -9 during staging/publish leaves no half-usable catalog.

### W2 — Point routing for writes and reads

Files:

- `nonodb-core/src/shard.rs` (canonical key routing, no suffix fallback on the
  wire path);
- `nonodb-daemon/src/writer.rs` (per-shard point jobs, partial assembly);
- `nonodb-daemon/src/mongo_wire.rs` (`insert_command`, `update_command`,
  `delete_command`, `find_and_modify_command`, `find_command`,
  `count_command`);
- `nonodb-daemon/src/main.rs` (`submit_write` routing).

Work:

1. Generate missing `_id` before routing.
2. Partition `insertMany` by shard, preserving original indexes.
3. Implement ordered-prefix semantics and unordered per-shard execution.
4. Route exact-`_id` update/delete/findAndModify/find/count.
5. Reject non-exact filters with `cross_shard` and `errInfo`.
6. Implement `unavailable_shard`/`resource_exhausted` mapping.

Done: string and ObjectId ids route identically across restarts; no filter
without a shard key mutates data; partial inserts are visible as `writeErrors`.

### W3 — Cursor foundation

Files:

- `nonodb-daemon/src/cursor.rs` (sharded variants/resume tokens);
- `nonodb-daemon/src/mongo_wire.rs` (`find_command`, `get_more_command`,
  `kill_cursors_command`, `aggregate_command` cursor path).

Work:

1. Store catalog version, logical namespace, and per-shard resume state.
2. Implement point cursors and a bounded unsorted scatter (P1).
3. Validate `collection` on `getMore`/`killCursors`.
4. Invalidate on catalog version/drop; preserve 300 s/1024 limits.
5. Implement global `batchSize`, `singleBatch`, and `maxTimeMS` deadline.
6. Implement k-way merge behind a capability flag for P2.

Done: point `find` with `batchSize: 1` pages correctly, no duplicates/missing
docs; expired/killed/catalog-stale cursors return 43; scatter memory is bounded.

### W4 — Index DDL fan-out and unique rule

Files:

- `nonodb-daemon/src/mongo_wire.rs` (`create_indexes_command`,
  `list_indexes_command`, `drop_indexes_command`);
- `nonodb-core/src/shard.rs`/`store.rs` (index generation in catalog);
- `nonodb-daemon/src/writer.rs` (all-shard isolated index jobs).

Work:

1. Validate unique-index shard-key prefix rule.
2. Build/drop on every active shard, then publish the catalog generation.
3. Return intersection metadata; mark degraded on partial build.
4. Apply TTL/settings via the catalog, not one shard.
5. Add a bounded metadata cursor if `listIndexes` can exceed one BSON message.

Done: no per-shard-only unique index is advertised; a failed index build yields
an explicit error and `health=degraded`; `listIndexes` is stable across shards.

### W5 — Count, distinct, aggregate, stats

Files:

- `nonodb-daemon/src/mongo_wire.rs` (`count_command`, `distinct_command`,
  `aggregate_command`, new `db_stats_command`, `coll_stats_command`);
- `nonodb-core/src/aggregate`/`logical` merge helpers.

Work:

1. Exact `count` as a shard sum; filtered count as a P1 adapter.
2. Point `distinct`; global dedupe only with a memory budget (P2).
3. Point-routed aggregate pipelines; mergeable subset; reject
   `$group`/`$lookup`/`$facet`/`$setWindowFields` and sharded `$out`/`$merge`.
4. `collStats`/`dbStats` sums with per-shard breakdown and health/version.
5. `listDatabases` sums `sizeOnDisk` for sharded collections (or labels it as
   approximate); never expose shard directories as databases.

Done: no aggregate silently concatenates non-mergeable stages; stats either sum
all shards or return an explicit error; `mongosh` stats calls have a defined
outcome.

### W6 — Compatibility hardening

Files:

- `nonodb-daemon/src/mongo_wire.rs` (validation, hello/buildInfo, shadow);
- `docs/mongodb-compatibility.md`, `docs/sharding-todo.md`.

Work:

1. Audit every command for unhandled fields (`lsid`, `txnNumber`, `j`,
   `allowDiskUse`, `hint`, `collation`, `let`) and reject or document.
2. Confirm `hello` remains standalone and no field implies mongos/replica set.
3. Add `errInfo`/`errorLabels` to all sharded errors.
4. Update compatibility docs with the exact sharded support matrix.
5. Ensure `shadow_forward` skips sharded writes.

Done: no command can claim a guarantee the sharded implementation does not
provide; docs and responses agree.

### W7 — Tests, shell, and CI

Files:

- new scripts from §8.2;
- `scripts/mongo_drivers_test.sh`;
- `docs/mongodb-compatibility.md`;
- optional CI job for sharded wire smoke tests.

Work:

1. Add Python/Node/Go/Rust/mongosh suites.
2. Add the smoke matrix scenarios to a single runner.
3. Record artifacts (catalog version, health, shard counts, error codes).
4. Mark the exact supported/unsupported subset in docs.

Done: all client suites pass against a fresh disposable sharded fixture; the
standard (non-sharded) suites remain green; `mongosh` is either supported with
documented limits or still explicitly unsupported.

## 10. Risks and mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| False atomicity from ignored `txnNumber` | Data corruption/duplicate writes in client retries | W0 rejects transaction intent; tests assert no writes |
| Partial `insertMany` reported as success | Silent data loss; clients cannot repair | Per-document `writeErrors` + `n`; ordered-prefix rule; no `ok:1` without accounting |
| ObjectId `_id` not routable | Common PyMongo/Node workloads fail or route inconsistently | Canonical `id::key_from_value` routing before enabling wire sharding |
| Unique index advertised globally | Duplicate keys across shards | Unique only with shard-key prefix; otherwise `CommandNotSupported` |
| Cursor state holds shard handles | Env leak, blocked drop, memory growth | Stateless resume tokens; acquire/release per `getMore`; bounded fan-out |
| Sorted scatter memory blowup | OOM under load | Per-shard TopK, k-way heap, `memory::check`, `resource_exhausted` |
| Catalog version changes mid-cursor | Duplicate/missing documents | Store catalog version; invalidate as `CursorNotFound`/`catalog_stale` |
| `listCollections` stale cache | Clients see old health/version | Invalidate on publish/drop; include catalog version in cache key |
| Partial index/TTL/settings fan-out | Inconsistent reads and false `listIndexes` | Catalog generation, intersection metadata, `degraded` health |
| `maxTimeMS` applied per shard | Total latency exceeds client deadline | Global deadline, remaining per-shard budget, close cursor on timeout |
| `dbStats`/`collStats` omit shards | Monitoring under-reports capacity | Sum per-shard bytes or return explicit unsupported/partial fields |
| `mongosh`/monitoring expects `collStats` | Shell commands fail confusingly | Implement `collStats` early or document `CommandNotFound` |
| `w:majority` silently accepted | False durability claim | Keep existing rejection; test every driver default |
| Shadow mode compares logical vs unsharded | Misleading diffs; wasted upstream writes | Skip sharded commands with a log entry |
| Suffix fallback routes to hash | Documents placed on unexpected shard | Reject missing/invalid suffix on wire; fallback only in import tool |
| Auth metadata leak | Existence/shard topology disclosure | Filter before emitting shard fields; test unauthorized clients |
| Online `shardCollection` expectation | Operators think conversion is supported | `CommandNotSupported` with an explicit `create` + `sharded` alternative |
| Backup/PITR/replication not shard-complete | Restore misses shards | Do not claim Mongo backup compatibility; keep out of wire surface until backend coverage exists |

## 11. Acceptance checklist

- [ ] Standard collections remain byte-for-byte compatible; every
      `listCollections` entry has `sharded: false`.
- [ ] Sharded metadata contains `sharded`, `shard_key`, `shard_key_field`,
      `shard_count`, `catalog_version`, and a complete `health` object.
- [ ] ObjectId and string `_id` both route deterministically.
- [ ] Exact-shard-key point CRUD works; non-exact filters return `cross_shard`.
- [ ] Ordered/unordered multi-shard writes report `n` and original-index
      `writeErrors`; no false `ok:1`.
- [ ] `getMore`/`killCursors` are logical, bounded, owner-scoped, and
      catalog-version-aware.
- [ ] Sorted scatter is either correct with a total order or explicitly
      rejected.
- [ ] Unique indexes without the shard key are rejected.
- [ ] Index DDL either applies to all active shards or reports failure and
      `degraded`.
- [ ] Transaction fields and cross-shard transaction commands are explicit
      errors; no writes occur.
- [ ] `w:majority`, `readConcern: snapshot`, and other unsupported concerns stay
      rejected.
- [ ] `dbStats`/`collStats` either sum all shards with health/version or return
      a documented error.
- [ ] `hello`/`buildInfo` never claim mongos/replica-set/session support.
- [ ] Python, Node, Go, Rust, and (if available) `mongosh` smoke suites pass
      the matrix in §8.4.
- [ ] `docs/mongodb-compatibility.md` states the exact sharded subset and
      differences.
- [ ] Shadow mode skips sharded commands and does not forward them upstream.

## Appendix A — Command-by-command summary

| Command | Adapter? | P0 | P1/P2 | Must never do |
|---|---|---|---|---|
| `hello`, `isMaster`, `ping` | No | pass | pass | Claim `setName`, `msg:isdbgrid`, or sessions |
| `buildInfo`, `getParameter` | No | pass | pass | Claim MongoDB version/features not implemented |
| `listCollections` | Yes (metadata) | required | same | Lie about `health`; leak unauthorized entries |
| `create` | Yes (staging) | required | same | Create a half-published shard set |
| `drop` | Yes (drain/GC) | required | same | Delete data before the catalog tombstone is durable |
| `dropDatabase` | Yes | required | same | Drop while `building`/`dropping` |
| `listDatabases` | No/minor | existing | sum sizes | Expose shard directories as databases |
| `insert`/`insertMany` | Yes | point/partition | same | Return `ok:1` with unaccounted partial writes |
| `update`/`delete` | Yes | exact `_id` only | bounded scatter | Silently mutate one shard for a global filter |
| `findAndModify` | Yes | exact `_id` only | same | Invent a shard for a non-routable upsert |
| `find`/`getMore`/`killCursors` | Yes | point + bounded scatter | sorted k-way merge | Mix catalog versions or truncate silently |
| `count` | Yes | sum (empty filter) | filtered sum | Count only one shard |
| `distinct` | Yes | point only | bounded dedupe | Return per-shard duplicates as global values |
| `aggregate` | Yes | point pass-through | mergeable stages | Concatenate `$group`/`$lookup` without a plan |
| `createIndexes`/`dropIndexes` | Yes | reject until W4 | all-shard generation | Report partial build/drop as success |
| `listIndexes` | Yes | intersection | presence metadata | Advertise a per-shard-only unique index |
| `dbStats`/`collStats` | Yes | reject/not found | sums + health | Report only the database env as the whole collection |
| `shardCollection`/admin sharding | No | reject | reject | Pretend to be mongos |
| Transactions | No | reject | reject | Execute transaction fields as autocommit |
| Change streams/watch | No | reject | reject | Emit a fake global event order |
