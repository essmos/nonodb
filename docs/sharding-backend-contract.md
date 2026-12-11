# Sharding ↔ daemon integration contract

This is the canonical design document for sharded columnar collections. It is
the binding contract between `nonodb-core` (physical shards, catalog) and
`nonodb-daemon` (HTTP protocol, writer, database lifecycle), and describes the
required behavior, ordering, and boundaries between the two.

Related: [HTTP API](api.md), [Columnar collections](columnar.md),
[Adaptive writer](adaptive-writer.md).

Legend used in the tables:

| Mark | Meaning |
| --- | --- |
| **supported** | Works in P0 with the `LogicalCollection` facade and no new query planning. |
| **adapter** | P0/P1 can serve it, but only through an explicit per-shard fan-out/merge adapter (bounded, documented semantics). |
| **unsupported** | Must return a typed API error in P0/P1; no silent wrong answer. |
| **later** | Deferred past P1; must still be rejected with a typed error. |

---

## 1. Current request flow, and why `ShardedCollection` does not fit

### 1.1 Read path

```text
HTTP/JSON  →  main.rs handler
           →  cache lookup (QueryCache keyed by the serialized Request, per database)
           →  match req { ... }                     (main.rs:3120..)
           →  spawn_blocking(|| read_collection(&store, &coll, auth))
           →  read_collection()                     (main.rs:5837)
                 - vault profile assertions
                 - store.collection(coll)            (store.rs:3220)
           →  Collection<'_>::find / count / list_indexes / ...
```

`read_collection` returns exactly one type: `nonodb_core::Collection<'a>`, a
concrete struct that wraps one heed `Database<Bytes, Bytes>` inside **one** LMDB
environment plus the shared `META_DB` handle and the collection's cached
metadata (profile, TTL, history). It is borrowed from the daemon's `Arc<Store>`
and its lifetime is tied to that `Store`.

There are 37 uses of `read_collection(...)` in `main.rs` (35 call sites plus the
definition and two helpers). Every one of them is written as
`let c = read_collection(...)?; c.<method>(...)`. A second, independent
collection-lookup path exists in the read-batch executor
`execute_read()` (`store.collection_at`), plus `authorize_graph_edges`, the
TTL/watch helpers, and the `/v1` streaming endpoints. All of them assume
"one name → one `Collection`".

### 1.2 Write path

```text
HTTP  →  Request  →  submit_write()                    (main.rs:5872..)
      →  mpsc::Sender<WriteJob>  (one channel per database)
      →  writer::run()  thread                          (writer.rs:201)
      →  run_batch(): one store.write_txn_unsynced()    (writer.rs:277)
      →  execute(store, &mut wtxn, &job.req, ...)       (writer.rs:1024)
      →  store.collection_in(wtxn, coll)                (store.rs:3263)
      →  wtxn.commit_unsynced() + optional store.force_sync()
```

Properties the daemon relies on and that a sharded collection breaks:

1. **One `RwTxn` covers the whole batch.** Group commit, `MAX_BATCH`,
   `NONODB_WRITER_WINDOW_*`, `is_atomic()` (write_batch/SQL/aggregate) and the
   "atomic batch rolls back everything" guarantee are all built on a single
   environment-wide transaction. Sharded data lives in N environments; one
   `RwTxn` cannot span them.
2. **`WriteReq` carries only `coll: String`.** Every arm of `execute()` opens the
   collection by name inside the batch transaction. There is no place to say
   "this write belongs to shard 3 of a logical collection, opened in a
   different environment".
3. **Cross-cutting side effects are attached to the single commit**:
   `Quota::check_write`, `wal::is_full`, `replicator::writable`, replication
   change capture (`ReplicationOp`), live/event dispatch (`live::after_commit` /
   `discard_pending`), and `QueryCache::invalidate`. A shard write executed
   outside this transaction silently skips all of them: stale cache entries,
   no replication record, no webhooks, no WAL/PITR record.

### 1.3 `ShardedCollection` as it exists today

`nonodb-core/src/shard.rs` opens its own shard environments:

```rust
pub struct ShardedCollection {
    root: PathBuf,
    catalog: Catalog,      // catalog.json next to the shard dirs
    stores: Vec<Store>,    // one Store (LMDB env) per shard
}
```

Reasons it cannot be plugged into `read_collection`/`Collection` as-is:

| # | Blocker | Evidence |
| --- | --- | --- |
| B1 | Type mismatch. `read_collection` and every caller need `Collection<'a>`; `ShardedCollection` offers `Vec<Store>` and per-shard `Collection` values. There is no trait or enum between them. | `shard.rs:376` `fn collection(&self, shard)`; `main.rs:5837` |
| B2 | Ownership/lifetime. `ShardedCollection` owns its `Store`s; it is not registered in the database's `META_DB`, so `store.collections()` and `collections_info()` never list it and no `Arc` handle exists in `AppState` to borrow from. | `store.rs:4353`, `shard.rs:143` |
| B3 | Nested, unmanaged environments. Each shard is a separate `Store::open_with_map_size` with its own `store.id()`, its own `META_DB`, and `map_size` defaulting to 32 GiB. `ShardedCollection::open` opens *all* shards eagerly and keeps them mapped. There is no LRU, no cap, no shutdown path. | `shard.rs:280`, `store.rs:382` |
| B4 | Its own write transactions. `insert_many` spawns one scoped thread per shard, each with `store.write_txn()` and its own commit — outside the daemon writer, outside quota, outside replication, outside cache invalidation. | `shard.rs:311..345` |
| B5 | Catalog is a loose JSON file. `write_catalog` writes `catalog.json.tmp` then renames, with no `fsync` on file or directory, no staging state, no health, no row counts, no lifecycle (`building/active/dropping`). `version` is hard-coded to `1` and never bumped. | `shard.rs:501` |
| B6 | Routing depends on `stores.len()`. `shard_for = stable_hash(id) % self.stores.len()`. Changing the shard count silently remaps every document. There is no routing epoch in the catalog. | `shard.rs:363` |
| B7 | `ShardKey::Suffix` silently falls back to hash routing when the suffix is missing or out of range, which can place a document on the "wrong" shard relative to the importer's intent without any error. | `shard.rs:363..370` |
| B8 | Only a subset of operations exists (insert/insert_many, find_by_key, find, find_stream, count, update/delete by exact `_id`, seal, compact, stats). No indexes, aggregate, history, TTL, events, streams, graph, SQL, cursors, explain. | `shard.rs` in full |
| B9 | No profile. `CollectionProfile` is `standard | vault | timeseries | columnar`; a sharded logical collection can be listed only as one of these, and `create_collection` cannot express "sharded". | `vault.rs:21` |
| B10 | No error vocabulary in the API layer. `Error::CrossShard` and `Error::ResourceExhausted` exist in core but `impl From<nonodb_core::Error> for ApiError` has no match arm for either, so a cross-shard rejection cannot currently be returned as a typed API error at all. **A static read of `nonodb-daemon/src/protocol.rs:1703..1731` shows the match is not exhaustive over the current `Error` enum; this must be confirmed at the start of P0 (see §7 P0-0).** | `error.rs:26,49`; `protocol.rs:1703` |

Conclusion: `ShardedCollection` is a good *physical* primitive (deterministic
routing, per-shard ACID, per-shard scatter helpers) but it is an embedded-tool
API. The daemon needs a logical facade plus a daemon-owned registry and writer
model.

---

## 2. `LogicalCollection`: proposed shape and full method mapping

### 2.1 Enum, not trait

Recommendation: an **enum facade with an explicit `Capability` map**, not a
trait.

Reasons:

- `Collection` exposes well over a hundred `pub fn`s (`collection.rs`), many of
  them `*_txn`/`*_in` variants used by the writer and by read batches. A trait
  would force shim implementations for all of them, most returning
  `unsupported`, and it would destroy zero-cost dispatch on the hot path.
- The single-collection path must remain byte-identical in behavior and
  performance. An enum with `Single(Collection<'a>)` lets `read_collection`
  become `resolve_collection` with a one-line `Single` arm and no extra
  indirection.
- The sharded arm needs a *handle* (shared catalog + shard pool), not a borrowed
  environment; a trait object would still not solve the ownership problem in
  B2.

Proposed core types (signatures only, no implementation):

```rust
// nonodb-core/src/logical.rs (new)
pub enum LogicalCollection<'a> {
    /// Exactly today's behavior. Must not add a branch to any existing op.
    Single(Collection<'a>),
    /// Arc handle from the daemon-owned ShardRegistry + catalog snapshot.
    Sharded(ShardedCollectionRef<'a>),
}

impl<'a> LogicalCollection<'a> {
    pub fn name(&self) -> &str;
    pub fn profile(&self) -> CollectionProfile;
    pub fn is_sharded(&self) -> bool;
    pub fn catalog_version(&self) -> Option<u64>;
    pub fn shard_count(&self) -> Option<usize>;
    pub fn health(&self) -> ShardHealth;
    /// Stable, serializable routing decision for a filter; `None` = scan.
    pub fn route(&self, filter: &Value) -> Route;
}

pub enum Route {
    /// One shard, no fan-out needed.
    Point { shard: u16, id: String },
    /// Every active shard; caller must know the merge semantics.
    Scatter,
    /// Operation cannot be expressed on this collection at all.
    Rejected(RejectReason),
}
```

`ShardedCollectionRef` must:

- be `Clone` and cheap (an `Arc<ShardCatalog>` plus an `Arc<ShardPool>`),
- never own a `Store` directly; it borrows shard environments from the pool
  (`Pool::acquire(shard_id) -> Arc<Store>`), so environments are open/closed by
  one owner with bounded concurrency,
- expose `with_shard<T>(shard, f: impl FnOnce(&Collection) -> Result<T>)` so the
  daemon never holds raw `Store` references across awaits.

Resolution:

```rust
// replaces read_collection
pub fn resolve_collection<'a>(
    store: &'a Store,
    pool: &ShardPool,          // from DatabaseRuntime, not from AppState globals
    coll: &str,
    auth: Option<&VaultAuth>,
) -> Result<LogicalCollection<'a>, ApiError>;
```

Contract rules:

1. `Single(..)` arm must produce exactly the same value as today's
   `read_collection` (including vault assertions). No behavior change for
   existing collections, no new allocation on the read path.
2. `resolve_collection` is the **only** sanctioned way for daemon request
   handlers to obtain a collection. `execute_read` (read batches) needs a
   parallel `resolve_collection_in(store, rtxn, pool, coll)`; a sharded
   collection is **not** readable inside the batch's single `RoTxn`, so the
   batch must either open its own per-shard read transactions or reject sharded
   entries (P0: reject with `unsupported_operation`).
3. Vault + sharded is refused outright (`unsupported`): vault envelopes carry a
   per-collection key and shards would each need an independent envelope store.

### 2.2 Method map per `Request` group

`Adapter` below always means: bounded fan-out (see §5.5), memory-budget checked,
deterministic merge, and `catalog_version` echoed in the result.

#### CRUD (`insert`, `insert_many`, `update`, `find_and_modify`, `delete`, `write_batch`)

| Op | Status | Contract |
| --- | --- | --- |
| `insert` | supported | Document must carry a string `_id` (routing requires it). Missing `_id`: the daemon normally lets the core generate a UUID; for sharded it must generate the id **before** routing. One shard, one transaction, full durability semantics preserved. |
| `insert_many` | adapter | Partition by shard, one transaction per shard, per-shard group commit. Response adds `partial` + per-shard status (§6). Duplicate `_id` inside one shard keeps today's `duplicate_key`. |
| `update` (filter with exact `_id`, `multi=false`) | supported | Routed. Same result shape as today. |
| `update` without exact `_id`, or `multi=true` | unsupported (P0/P1) | `cross_shard` with `{"operation":"update","reason":"no_exact_id"}`. P2 may add fan-out with per-shard counts and `partial`. |
| `upsert=true` without `_id` | unsupported | A generated `_id` must not be invented for a filter-based upsert; would produce a document on an arbitrary shard. |
| `find_and_modify` with exact `_id` | supported | Routed. `sort` ignored (single document). |
| `find_and_modify` without `_id` | unsupported | Same reason as `update`. |
| `delete` with exact `_id` | supported | Routed. |
| `delete` without `_id` (`multi=true` or filter) | unsupported (P0/P1) | `cross_shard`. P2: fan-out with per-shard counts + `partial`. |
| `write_batch` (cross-shard) | unsupported | The op is documented as all-or-nothing in one `RwTxn`; spanning environments would silently weaken it. Reject with `unsupported_operation` + `{"operation":"write_batch","reason":"atomic_across_shards"}`. Same-shard batches (all ops route to the same shard) are **supported** and keep the atomicity promise. |

#### find / count / lookup / explain / cursors

| Op | Status | Contract |
| --- | --- | --- |
| `find` with exact `_id` | supported | Point route. Identical output. |
| `find` without `_id`, no `sort`, with `limit` | adapter (P1) | Bounded scatter-gather: per-shard `limit = skip + limit`, capped by `collection::max_find_docs()`, early exit when the global limit is met. Result has no global order guarantee; document that.
| `find` without `_id` and with `sort` | adapter (P2) | Requires per-shard TopK + k-way merge. P0/P1: `unsupported_operation` with `{"reason":"global_sort"}`. |
| `find` with `skip` and no `sort` | adapter (P1) | Bounded skip: `skip + limit` per shard, then global skip; must reject when `skip + limit > max_find_docs()`. |
| `find` with `hint` | unsupported | A hint references a per-shard index; no global index exists. |
| `find` with `projection`, `comment`, `max_time_ms` | supported | Applied per shard; `max_time_ms` becomes a per-shard budget and the daemon's total deadline. |
| `find_one` with `_id` | supported | Point route. |
| `find_one` without `_id` | adapter (P1) | First match from an unordered scatter; the result is explicitly "any shard's first match". |
| `lookup` / `explain_lookup` by `_id` | supported | Group ids by shard, one `lookup` per shard, ids returned in request order. Result order must be preserved (today's contract). |
| `lookup` by a non-`_id` unique index | unsupported | Uniqueness is only guaranteed per shard; a global unique index does not exist. |
| `count` with empty filter | supported | Sum of per-shard counts (already implemented in `shard.rs:439`). |
| `count` with a filter | adapter (P1) | Per-shard count, summed. Cheap and safe; allowed earlier than `find` fan-out. |
| `explain` | later | Per-shard plans plus a scatter wrapper. P1: `unsupported_operation`. |
| `cursor_find` / `cursor_aggregate` / `get_more` / `close_cursor` | later | Cursors are per-environment server state. A sharded cursor needs `(sort_key, shard_id, _id)` resume tokens in the catalog version it started on. P0/P1: reject. `$out`-free `cursor_aggregate` may become adapter in P2. |

#### Index

| Op | Status | Contract |
| --- | --- | --- |
| `create_index`, `create_indexes`, `drop_index`, `list_indexes` | adapter (P2) | Must be applied to **every** shard, in a single catalog-version change (index generation counter). `list_indexes` returns the intersection with per-shard presence flags; a partially built index must be reported, never silently used. |
| `create_text_index`, `create_fuzzy_index`, `create_vector_index`, `create_search_index*`, `drop_*`, `reindex` | later | Same fan-out rule, but the merge semantics (score normalization, ANN recall per shard) must be specified first. P1: `unsupported_operation`. |
| `list_text_indexes`, `list_fuzzy_indexes`, `list_vector_indexes` | later | Same as above; P1 returns `unsupported_operation`. `list_vector_indexes` could ship as an adapter earlier since it is metadata-only. |
| `index_status` | adapter (P2) | Current implementation reads the process-wide `progress::snapshot()` and filters by collection name — for shards this collides across shards of the same logical name. Needs a `shard` label in `progress` records before it can be exposed. |
| `search`, `search_all`, `fuzzy`, `vector_search`, `hybrid_search` | later | Merge/rerank semantics undefined across shards. P1: reject. |
| `reindex` | later | Per-shard; must run serially under the memory budget. |

#### Aggregate

| Op | Status | Contract |
| --- | --- | --- |
| `aggregate` with document-local stages only (`$match`, `$project`, `$sort`, `$limit`, `$skip`, `$unwind`, `$addFields`) and no global sort | adapter (P2) | Run per shard, concatenate, then apply the trailing `$sort`/`$skip`/`$limit` globally on the merged (bounded) set. |
| `aggregate` with a terminal `$out`/`$merge` targeting a **sharded** collection | unsupported | Cross-shard atomic write stage. `write_stage_spec` currently forces the write through `WriteReq::Aggregate` in the single writer transaction. |
| `aggregate` with `$out`/`$merge` targeting a standard collection | adapter (P1) | Read fan-out + merge, then the existing single-env write via `WriteReq::Aggregate`. Requires a new writer variant that takes pre-computed rows. |
| `aggregate` with `$group`, `$lookup`, `$facet`, `$setWindowFields` | later | Needs partial/final aggregation splits; `$lookup` may cross shards. P1: `unsupported_operation` with `{"reason":"not_mergeable"}`. |

#### History / versions

| Op | Status | Contract |
| --- | --- | --- |
| `history` with `id` | supported | Routed to the owning shard; `_id` required by the protocol already. |
| `get_version` with `id` | supported | Routed. |
| `set_collection_history` | adapter (P1) | Must be applied to every shard atomically w.r.t. the catalog version (a new catalog version records the new retention). Partially applied retention is forbidden. |
| `get_collection_history` | supported | Read the logical value from the catalog (single source), cross-checked against shards in `health`. |
| History pruning (`PruneHistory` maintenance) | adapter | Per shard, under the memory budget; must be idempotent. |

#### TTL

| Op | Status | Contract |
| --- | --- | --- |
| `set_collection_ttl`, `set_collection_ttl_after`, `get_collection_ttl` | supported (logical) + adapter (apply) | Logical value lives in the catalog; the change is applied to all shards inside one catalog-version bump. Readers take the logical value so the API is consistent even while a shard lags; `health` marks the collection `degraded` until all shards converge. |
| `backfill_collection_ttl` | adapter (P1) | Per-shard paged backfill with a shared cursor `(shard, after)`. Response must include per-shard progress. |
| TTL sweeper (`Expire` maintenance) | adapter | Per shard; must be scheduled per shard env, not by the database maintenance thread scanning one `Store`. |
| `retain_timeseries` | unsupported for sharded | Sharded + timeseries profile is out of scope; `unsupported_operation`. |

#### Events / subscriptions / webhooks

| Op | Status | Contract |
| --- | --- | --- |
| `set_collection_events`, `get_collection_events` | adapter (P2) | Stored per shard today (`store.collection_events_in_rw(wtxn, coll)`). For a logical collection, store the config in the catalog and mirror it to all shards; `get` returns the catalog value. |
| Change events emitted by shard writes | adapter | `emit_event` writes into `_events` **of the shard's own environment**. Either (a) `_events` stays per shard and the daemon merges watch streams, or (b) events are re-emitted into the database `_events` by the router after commit. Decision required (§9). P0: sharded collections emit no events; the catalog records `events: disabled` and `set_collection_events` on sharded returns `unsupported`. |
| `create_subscription`, `renew_subscription`, `delete_subscription`, `list_subscriptions` | unsupported (P0/P1) | `live::registry()` is keyed by `(store.id(), coll)`; shard environments have different store ids and no evaluator. |
| `watch` (long-poll and stream) | unsupported (P0/P1) | Requires a global ordering across shards that does not exist. `after`/`_id` resume would fork per shard. |
| Webhook rules (`create_webhook`, …) | later | Rules are matched against emitted events; depends on the events decision above. |

#### Streams

All stream ops (`create_stream`, `drop_stream`, `get_stream`, `list_streams`,
`create_stream_group`, `reset_stream_group`, `delete_stream_group`,
`stream_stats`, `commit_stream_group`, `claim_stream_group`,
`nack_stream_group`, `stream_dead`, `retry_stream_dead`, `prune_stream`,
`drop_stream_dead`) are **unsupported** for sharded collections in P0–P2.

Reason: a stream is defined *by* a collection's append order and durable
offsets (`seq`) in a single environment. Sharded append order across
environments has no single monotonic sequence, and consumer-group leases are
stored next to the offsets in one place. Contract: `unsupported_operation`
with `{"group":"streams","reason":"no_global_sequence"}`. If a sharded stream
is ever wanted, offsets must be `(catalog_version, shard, seq)`.

#### Graph

`set_graph`, `drop_graph`, `get_graph`, `reindex_graph`, `graph_rebuild_status`,
`cancel_graph_rebuild`, `start_graph_job`, `graph_job_*`, `export_graph_job`,
`traverse`, `shortest_path`, `all_shortest_paths`, `graph_match`,
`graph_algorithm`, `neighbors`, `cypher`, `hybrid_search`: **unsupported**
(and explicitly a non-goal of the sharding plan — "cross-shard graph traversal").

Reason: graph definitions and edge adjacency are stored inside one collection
environment; a traversal can leave the shard after one hop. Contract:
`unsupported_operation` with `{"group":"graph"}`. Metadata-only operations
(`get_graph`, `graph_rebuild_status`) may return `null`/`unsupported` — never a
partial adjacency.

#### SQL

| Op | Status | Contract |
| --- | --- | --- |
| `sql` SELECT with `WHERE _id = ?` (single, or `IN (...)`) | adapter (P1) | Requires a new plan form: `PreparedSql` currently binds to `&Collection` and executes against one env (`sql.rs:68`). For sharded, the daemon must (a) resolve the routed id set, (b) execute per shard, (c) concatenate in request order. Non-`_id` predicates must be rejected, not silently run per shard and concatenated without `LIMIT`/`ORDER BY` semantics. |
| `sql` SELECT without `_id` | unsupported (P0/P1) | Would need full scatter + global `ORDER BY`/`LIMIT`/`OFFSET`. Reject with `unsupported_operation` + `{"reason":"sql_without_shard_key"}`. |
| `sql` INSERT/UPDATE/DELETE (`WriteReq::Sql`) | unsupported | `PreparedSql::execute_write` runs inside one `RwTxn`. Sharded requires an explicit `_id` per row and per-shard transactions; P2 at the earliest, with `partial` semantics. |
| `explain_sql` | later | Same limits as `sql`. |

Important: `Request::Sql` and `Request::ExplainSql` resolve their collection
*inside* the handler (`prepared.collection()`), so the sharded check must happen
after parsing, and the error must be raised before any I/O.

#### Admin / metadata

| Op | Status | Contract |
| --- | --- | --- |
| `list_collections` | supported | See §3. |
| `collections_info` (part of `list_collections`) | supported | See §3. |
| `create_collection` (with sharded options) | supported | See §4. |
| `drop_collection` | supported | See §4. |
| `get_collection_columnar` | adapter (P1) | Aggregate per-shard `columnar_stats` into one document (sums + `shards` breakdown + `catalog_version`). Settings come from the catalog, not from a shard. |
| `set_collection_columnar` | adapter (P1) | Apply to all shards in one catalog-version bump; only safe while the affected shards have no open sealed-bucket requirement; validate first. |
| `get_collection_timeseries`, `set_collection_timeseries` | unsupported | Sharded timeseries is out of scope. |
| `get_collection_metrics` | adapter (P2) | Per-shard counters summed; the metrics registry is process-global and keyed by collection name, so the shard dimension must be added first. |
| `database_stats`, `get_quota`, `set_quota` | needs explicit contract | `storage_stats()` walks `collections_in(rtxn)` of the database env only; shard bytes are invisible. P0: reported quota/usage is `unsupported`-free but **incomplete** — must be labeled (`"sharded_bytes_excluded": true`) or must sum shard `map_used_bytes()` (cheap, preferred). Quota enforcement per shard requires a decision (§9). |
| `sync` | supported (extended) | Must fsync the database env **and every open shard env**. Otherwise `sync` lies. |
| `map_info`, `resize_map` | needs explicit contract | `map_info` reports one env. For sharded: return the database env plus a per-shard array; `resize_map` applies to the database env only, with an explicit `unsupported` for shards in P0 (resizing N live envs needs a quiesce protocol). |
| `batch` (read batch) | unsupported for sharded | Single `RoTxn` cannot span shards; `execute_read` must return `unsupported_operation` for sharded entries and still serve standard entries in the same batch. |
| `list_databases`, `create_database`, `drop_database` | supported | `drop_database` must reject or quiesce while a sharded collection is in `building/dropping` (see §4 recovery). |

---

## 3. `list_collections` contract

### 3.1 Response

Additive only. `collections` remains the historical name-only array and keeps
its order (`store.collections()` order) and its auth filtering.

```json
{
  "ok": true,
  "result": {
    "collections": ["users", "events", "docs"],
    "collection_info": [
      {"name": "users", "profile": "standard"},
      {"name": "events", "profile": "columnar",
       "columnar": {"bucketMaxDocs": 512, "bucketMaxBytes": 524288,
                    "compression": "balanced"},
       "sharded": false},
      {"name": "docs", "profile": "columnar",
       "columnar": {"bucketMaxDocs": 512, "bucketMaxBytes": 524288,
                    "compression": "balanced"},
       "sharded": true,
       "shard_count": 10,
       "shard_key": "hash",
       "catalog_version": 7,
       "health": {
         "state": "ok",
         "shards_total": 10,
         "shards_open": 10,
         "shards_missing": 0,
         "shards_failed": 0,
         "active_catalog_version": 7,
         "repair_required": false
       }}
    ]
  }
}
```

Field rules:

| Field | Type | When | Notes |
| --- | --- | --- | --- |
| `name` | string | always | unchanged |
| `profile` | string | always | unchanged values. **A sharded columnar collection keeps `profile: "columnar"`**; sharding is a separate axis. This avoids breaking every client that switches on `profile`. |
| `columnar` / `timeseries` | object | as today | settings come from the logical catalog for sharded collections |
| `sharded` | bool | **always** | `false` for every existing collection. Present so the GUI needs no "field missing" branch |
| `shard_count` | int | sharded only | active shard count from the catalog |
| `shard_key` | string | sharded only | `"hash"` \| `"suffix"` (extensible: `"field:<name>"` later) |
| `catalog_version` | int | sharded only | the version readers currently resolve against |
| `health` | object | sharded only | see below |

`health.state` is one of:

| state | Meaning | API behavior |
| --- | --- | --- |
| `ok` | all shards present, openable, same catalog version | full P0 surface |
| `degraded` | at least one shard missing/unopenable, or a shard lags the catalog (TTL/index/settings not yet applied) | point ops on affected ids fail with `unavailable_shard`; scans that need all shards fail with `unavailable_shard`; metadata reads still work |
| `building` | a new catalog version is being materialized (staging) | old version serves reads; `create`/`drop`/`set_*` reject with `catalog_busy` |
| `dropping` | marked for deletion, data draining | point ops fail with `not_found`; `drop_collection` is idempotent |
| `failed` | catalog unreadable or shard layout unrepairable | all data ops fail with `unavailable_shard`; only `drop_collection` and inspection are allowed |

`health.repair_required` is `true` when the daemon could not reconcile the
catalog with the on-disk shard directories at startup and requires an operator
(`docs/operations.md`).

### 3.2 Backwards compatibility

- Field additions only. No field is renamed, retyped, or removed.
- `collections` array untouched (ordering and filtering).
- Existing clients that read only `collections` and `profile` are unaffected.
- The GUI (`gui/src/App.tsx`) currently reads the name list plus
  `get_collection_columnar`; it must treat a missing `sharded` as `false` for at
  least one release even though the daemon always sends it.
- `docs/api.md` and `docs/columnar.md` must document the new keys.
- `ListCollections` is in the `cacheable()` allow-list (`main.rs:5774`). Catalog
  publish/drop must call `QueryCache::invalidate()` for the owning database, or
  the GUI will read stale `catalog_version`/`health` for up to the cache TTL.
  Recommended additional guard: include `catalog_version` in the cache key for
  sharded listings, since caching health snapshots for 30 s is misleading.
- Auth: sharded entries are filtered by `principal.can_see_collection` exactly
  like standard ones; `health`/`shard_count` must not leak collection existence
  to unauthorized principals (they are removed with the entry).

---

## 4. `create_collection` / `drop_collection` for sharded collections

### 4.1 `create_collection` request

```json
{"op": "create_collection", "coll": "docs",
 "profile": "columnar",
 "sharded": {"shards": 10, "shard_key": "hash", "map_size": 34359738368},
 "columnar": {"bucketMaxDocs": 512}}
```

Rules:

- `sharded` is optional. Absent ⇒ exactly today's behavior (no new code path).
- `profile` must be `columnar` (or absent and implied by `sharded`); `vault`,
  `timeseries`, and `standard` combined with `sharded` ⇒
  `invalid_collection_profile`.
- `shards >= 1`, `shards <= NONODB_SHARD_MAX_COUNT` (new env, default 64);
  violation ⇒ `invalid_query` / `shard_limit`.
- `shard_key` defaults to `hash`. `suffix` is a test/import helper and must be
  refused unless `NONODB_ALLOW_SUFFIX_SHARD_KEY=1`.
- `map_size` per shard defaults to `NONODB_MAP_SIZE` (today's 32 GiB) and must
  be page-aligned.
- `ttl_seconds`, `ttl_purge_history`, `columnar` settings are recorded in the
  **logical catalog** and applied to every staged shard before publish.
- Idempotency: creating an existing name ⇒ `collection_exists` (map from
  `Error::Query` currently used by `shard.rs`); never silently re-create.

### 4.2 Staging + atomic publish

Publish point must be a single LMDB commit in the **database** environment
(the same environment already used for `collection:<name>` metadata), because
that is the only atomic, crash-safe write primitive the daemon already owns.

```text
1. validate name, options, quotas, memory budget
2. allocate catalog_version = current_logical_version + 1
3. mkdir  <db>/<coll>/.staging-<catalog_version>-<rand>/shard-0000..N-1
4. per shard: Store::open_with_map_size, create columnar collection,
              apply ttl/columnar/history settings,
              write shard catalog.json (relative paths), fsync file + dir
5. write staging manifest (shard ids, paths, row counts = 0, checksums)
6. commit ONE database-env write transaction:
      collection:<name>            = "1"
      collection:<name>:profile    = "columnar"
      collection:<name>:sharded    = <ShardCatalog {version, key, shards[], settings...}>
      collection:<name>:state      = "active"
   -> this commit is the publish point
7. rename staging dir -> <db>/<coll>/ (or keep in place and record final paths
   in step 6; see §9 D3), fsync parent dir
8. bump QueryCache / catalog generation; emit a catalog metric
```

Key constraints:

- Step 6 must happen **after** every shard is fully materialized and fsynced.
  A crash before 6 leaves only staging garbage; a crash after 6 leaves a valid
  catalog, and the leftover staging dir is GC'd (identical content; a
  `repair_required` flag is set only if paths disagree).
- The published catalog must store **paths relative to the database root**, so
  moving/restoring a database directory does not break routing.
- `catalog.json` remains the offline-tool format (CLI `inspect`, `shard_bench`,
  `shard_attach`, import examples), but the **LMDB metadata is the source of
  truth**. `catalog.json` carries the same `version`; on mismatch the higher
  version wins and `health.repair_required` is set until reconciled. This keeps
  `nonodb-cli` and `examples/*` working without a new offline format.
- The `create_collection` request must go through the writer queue
  (`WriteReq::CreateCollection`) so that its ordering against data writes and
  its replication capture (`ReplicationOp::CollectionCreate`) are guaranteed.
  Long staging work must not run inside the group-commit transaction: the
  writer should create the shards first (isolated, like `is_index_build`), then
  commit the catalog entry.
- `NONODB_SHARD_OPEN_MAX` bounds how many staged shard environments stay open;
  the rest are closed after their settings are written.

#### Catalog format

The logical catalog is stored in the database environment under these keys:

| Key | Value | Notes |
| --- | --- | --- |
| `collection:<name>` | `"1"` | existence marker; makes `collections()` list the logical collection |
| `profile:<name>` | `"columnar"` | sharding is a separate axis; `profile` is never `"sharded"` |
| `collection:<name>:sharded` | `ShardCatalog` JSON (schema 2) | shards, paths, settings, version, epoch |
| `collection:<name>:state` | `building` \| `active` \| `dropping` \| `failed` | cheap state flip; wins over the state in the JSON |

`catalog.json` carries the same version and schema for offline tools:

```json
{
  "schema": 2,
  "version": 7,
  "name": "docs",
  "collection": "docs",
  "profile": "columnar",
  "settings": {"bucket_max_docs": 512, "bucket_max_bytes": 524288,
               "compression": "balanced"},
  "map_size": 34359738368,
  "key": "hash",
  "routing_epoch": 1,
  "state": "active",
  "ttl_seconds": null,
  "ttl_purge_history": false,
  "history_max_versions": null,
  "repair_required": false,
  "shards": [
    {"id": 0, "path": "docs/shard-0000", "rows": 0, "state": "active"},
    {"id": 1, "path": "docs/shard-0001", "rows": 0, "state": "active"}
  ]
}
```

Rules:

- `schema` missing means legacy schema 1; every field except `name` has a
  default, so an old `catalog.json` loads unchanged.
- `version` is monotonic. `routing_epoch` is immutable per published shard
  layout and is the hook for future resharding.
- `paths` are relative to the database root; absolute paths in schema-1
  catalogs are still honoured.
- `shards[].state` is `building`, `active`, `draining`, or `failed`; `rows` is
  a cached count and is never used for routing.
- Writes are durable: `catalog.json.tmp` → `fsync(file)` → `rename` →
  `fsync(directory)`.

### 4.3 `drop_collection`

```text
1. if no catalog entry -> {"dropped": false}   (unchanged idempotency)
2. commit state = "dropping" (+ catalog_version bump)
3. writer drains: reject new jobs for this collection (queued jobs fail with
   not_found); wait for in-flight per-shard commits to ack
4. commit: delete collection:<name>[:*] metadata  -> readers stop resolving
5. enqueue dir deletion to the maintenance GC (never inside the writer txn)
6. bump cache generation
```

- Step 2/3/4 must be ordered; a crash between 2 and 4 leaves `dropping`, which
  restart recovery completes (idempotent).
- Drop must fsync the parent directory after removal so the deletion is durable.
- Replication: `ReplicationOp::CollectionDrop` is captured at step 4; shard
  files are local artifacts and are not replicated per-directory.
- A sharded collection must never be dropped while a snapshot/WAL segment that
  references it is being taken; the drop joins the existing snapshot lock.

### 4.4 Recovery matrix (startup)

| On-disk / metadata state | Action |
| --- | --- |
| `.staging-*` dir, no catalog entry | delete (it was never published) unless `NONODB_SHARD_KEEP_STAGING=1` |
| catalog entry `active`, all shards present | normal |
| catalog entry `active`, a shard directory missing | open remaining shards; `health=degraded`, `shards_missing>0`, `repair_required=true`; `unavailable_shard` for routed ids |
| catalog entry `building` | treat as not published (readers see the previous version); GC after a grace period |
| catalog entry `dropping` | finish the drop |
| `catalog.json` version > LMDB version | import the JSON catalog (operator-assisted attach of imported shards) and bump to the higher version |
| `catalog.json` version < LMDB version | rewrite the JSON catalog from LMDB |
| shard `data.mdb` unreadable / map too small | that shard is `failed`; `health=degraded`; never auto-resize silently |
| shard collection missing its columnar settings | `unavailable_shard` (do not create it, which would silently empty the shard) |

---

## 5. Writer model for shards

### 5.1 Topology

```text
HTTP -> submit_write() -> per-database coordinator (existing writer thread)
                         |
                         +-- non-sharded: unchanged (one RwTxn, group commit)
                         |
                         +-- sharded: resolve -> Route
                              Point  -> shard writer(shard_id)
                              Scatter-> all shard writers (bounded fan-out)
                                        |
                                        +-- ShardWriter { id, mpsc::Sender<ShardJob>,
                                                          thread "nonodb-writer-<db>-s<id>",
                                                          Arc<Store>, ShardCatalogGeneration }
```

- **One durable writer thread per shard**, each owning exactly one LMDB
  environment and one group-commit loop. `Durability` is applied per shard.
- The existing per-database writer thread stays the coordinator. Keeping it
  (instead of a new global router) preserves: audit/cache/metrics accounting,
  `quota.check_write`, `wal::is_full`, `replicator::writable`, and the
  non-sharded fast path with zero added hops.
- The coordinator never holds a `Store` write transaction for a shard. It owns
  routing decisions and response assembly only.

### 5.2 Why not one global writer

| Argument | Detail |
| --- | --- |
| LMDB concurrency | An LMDB environment allows exactly one writer; N shards in N environments can commit concurrently, but only if N threads do it. One thread would serialize `fsync`s that the filesystem can overlap, capping sharded throughput at single-shard throughput. |
| Fault isolation | A shard doing seal/compact or a slow `fsync` (large map, degraded disk) would block every other shard's queue. Per-shard queues keep `unavailable_shard`/slow shard local. |
| Group-commit quality | The adaptive window (`NONODB_WRITER_WINDOW_*`) is a latency/throughput tradeoff tuned for one env. One slow shard in a shared window degrades the window for all shards; per-shard windows adapt independently. |
| Memory bounds | One thread processing a 10-shard batch would need all ten environments' dirty pages plus the serialized payloads at once. Per-shard threads let `NONODB_SHARD_WRITER_THREADS` cap concurrency and the global memory budget cap batch size. |
| Atomicity | There is no gain anyway: cross-shard atomicity is explicitly out of scope. Serializing everything in one thread buys nothing because we cannot commit two envs atomically. |
| Backpressure | Independent bounded queues give per-shard backpressure (`ResourceExhausted`) instead of a single global queue that hides which shard is saturated. |

This is also why the *logical* write API must be honest about partial commits
(§5.4): the architecture cannot deliver cross-shard atomicity, so the contract
must not pretend to.

### 5.3 Queue, group commit, fsync

- `ShardJob { op: ShardWriteOp, resp: oneshot::Sender<ShardResult>, durability: Durability, idem: Option<ShardOpId>, isolated: bool }`.
- Group commit per shard reuses the existing algorithm: receive one job, collect
  up to `MAX_BATCH` within the adaptive window, execute in one
  `write_txn_unsynced()`, `commit_unsynced()`, then `force_sync()` iff any job in
  that shard's batch asked for `Durability::Full`.
- `Durability` is per destination shard: a request that asks `Full` is answered
  only after **every participating shard** has fsynced. If one shard fsynced and
  another only committed, the response is a partial-commit result with a
  per-shard `durability` field — never a plain `ok`.
- `Durability::Unsafe` keeps requiring `NONODB_ALLOW_UNSAFE_WRITES=1`
  (environment-wide LMDB `NO_SYNC`). Note this flag is read per environment at
  `Store::open_with_map_size`, so all shard envs must be opened with the same
  flag; a mixed set is a configuration error detected at startup.
- `is_atomic()` ops (`write_batch`, `Sql`, `Aggregate` write stages) must run
  `isolated` in the shard writer, exactly like the single-env writer does.
- Ack ordering: the coordinator waits for all participating shards (with the
  request deadline) and only then replies. No streaming of partial acks to the
  client.

### 5.4 Partial commit and idempotent retry

Partial commit is unavoidable and must be part of the API, not an accident.

Response (success with partial):

```json
{"ok": true, "result": {
   "inserted": 120,
   "shards": [
     {"shard": 0, "committed": true, "rows": 40, "durability": "full"},
     {"shard": 3, "committed": true, "rows": 80, "durability": "full"}
   ],
   "partial": false,
   "catalog_version": 7
}}
```

Failure with partial persistence:

```json
{"ok": false, "error": {
   "code": "partial_commit",
   "message": "3 of 4 shards committed; shard 2 failed with unavailable_shard",
   "details": {
     "operation": "insert_many",
     "catalog_version": 7,
     "committed_shards": [0, 1, 3],
     "failed_shards": [{"shard": 2, "code": "unavailable_shard", "message": "..."}],
     "retry_safe": true,
     "retry_hint": "resend with the same request_id; committed shards are skipped"
   }
}}
```

Semantics:

- Zero shards committed ⇒ normal error, `partial_commit` is **not** used.
- `insert_many` with a duplicate `_id` on one shard: the shard-local batch
  aborts (unchanged semantics), other shards may already be committed ⇒
  `partial_commit` with `duplicate_key` inside `failed_shards`.
- Ordering of `committed_shards`/`failed_shards` is ascending by `shard` for
  deterministic tests.

Idempotent retry requires all three of:

1. **Deterministic routing** — same `_id`/filter always maps to the same shard
   (already true; must be frozen by an immutable shard count per catalog
   version, or by recording the routing epoch in the catalog — §9 D7).
2. **Request identity** — new optional `request_id: String` on mutating
   requests (`insert_many`, `write_batch`, `update`, `delete`). The coordinator
   derives `ShardOpId = (request_id, shard, op_index)` and the shard writer
   records `ShardOpId -> committed result` in a `shard_ops` database **inside
   the same LMDB transaction** as the data. Retention:
   `NONODB_SHARD_OP_TTL_SECS` (default 86400). A retried op with a known
   `ShardOpId` returns the recorded result without re-executing.
3. **Bounded replay window** — once the idempotency record expires, a retry is
   at-least-once; the unique `_id` constraint then turns a duplicate insert into
   `duplicate_key`, which is still safe for the caller.

Without a `request_id`, the daemon must answer `retry_safe: false` in any
`partial_commit` error, so clients do not blind-retry a bulk write.

Additional rules:

- A `ShardOpId` must be validated (length/charset) and must never be derived
  from the collection name alone (a drop + recreate must not resurrect old
  results); include `catalog_version` in the key.
- The idempotency table is per shard env, size-bounded (`NONODB_SHARD_OPS_MAX`),
  pruned by the shard maintenance loop, and never replicated.

### 5.5 Bounded environments and fan-out

| Env | Default | Purpose |
| --- | --- | --- |
| `NONODB_SHARD_OPEN_MAX` | 16 | max concurrently mapped shard envs per database |
| `NONODB_SHARD_WRITER_THREADS` | `min(shards, 4)` | global writer threads across all sharded collections |
| `NONODB_SHARD_QUEUE_DEPTH` | 1024 | per-shard job queue bound; overflow ⇒ `resource_exhausted` |
| `NONODB_SHARD_FANOUT_MAX` | 8 | concurrent shard readers per scatter-gather |
| `NONODB_SHARD_MAX_COUNT` | 64 | max shards per logical collection |
| `NONODB_SHARD_OP_TTL_SECS` | 86400 | idempotency record retention |
| `NONODB_SHARD_SYNC_ON_PUBLISH` | 1 | fsync staging dirs before publish |

- Every fan-out must call `nonodb_core::memory::check("sharded_find")` (and
  `check_estimate` where the row count is known) before reading or merging, and
  must reject rather than grow unbounded.
- Scatter results are streamed/merged with a bounded buffer; the total row cap
  is `collection::max_find_docs()` (already used by `shard.rs:478`).
- Shard-store lifecycle: `ShardPool` owns open handles with an LRU; the writer
  thread's store for a shard must never be evicted while a job is in flight
  (refcount, not LRU alone).
- Database eviction (`NONODB_MAX_OPEN_DATABASES`) must join all shard writer
  threads and drop shard envs; otherwise `env.prepare_for_closing()` would hang
  on live readers.

---

## 6. Error contract

### 6.1 Required codes

| Code | HTTP | Retryable | Raised when | `details` |
| --- | --- | --- | --- | --- |
| `cross_shard` | 422 | no | write/filter needs more than one shard and the op has no defined merge semantics (`update`/`delete` without exact `_id`, `upsert`, `drop` without `_id`) | `{operation, reason, shard_key}` |
| `resource_exhausted` | 503 | yes, backoff | memory budget, per-shard queue bound, open-shard cap, fan-out cap | `{operation, requested_bytes, used_bytes, limit_bytes}` (mirrors core `Error::ResourceExhausted`) |
| `partial_commit` | 200 with `ok:false` (see §6.3) | yes, only with `request_id` | ≥1 shard committed and ≥1 failed | `{operation, catalog_version, committed_shards, failed_shards, retry_safe, retry_hint}` |
| `unavailable_shard` | 503 | yes, backoff | routed shard env missing, failed, or not openable | `{shard, shard_count, catalog_version, health}` |
| `unsupported_operation` | 422 | no | op exists for standard collections but has no sharded semantics yet (graph, streams, watch, cursors, SQL without `_id`, global sort, `write_batch` across shards, vault sharded) | `{operation, group, reason, alternatives[]}` |
| `catalog_busy` | 409 | yes, short | publish/drop in progress while a conflicting catalog mutation is requested | `{catalog_version, state}` |
| `catalog_stale` | 409 | yes, after refresh | cursor/pagination token from an older catalog version | `{token_version, catalog_version}` |
| `shard_limit` | 507 | no | shards > `NONODB_SHARD_MAX_COUNT`, or open-env cap permanently exceeded | `{requested, limit}` |
| `collection_exists` | 409 | no | `create_collection` on an existing name | `{coll, sharded}` |
| `invalid_collection_profile` | 422 | no | `sharded` combined with `vault`/`timeseries`/`standard` | `{profile, sharded}` |

Existing codes are unchanged (`invalid_query`, `duplicate_key`, `not_found`,
`timeout`, `storage`, `io`, `result_too_large`, …). New codes are strictly
additive; clients must dispatch on `code`, never on `message`.

### 6.2 Core → API mapping

`impl From<nonodb_core::Error> for ApiError` (`protocol.rs:1703`) must gain:

| Core variant | API code |
| --- | --- |
| `Error::CrossShard(_)` | `cross_shard` |
| `Error::ResourceExhausted { .. }` | `resource_exhausted` (+ structured `details`) |

Both are currently unmapped. A static read of the match shows it is not
exhaustive over today's `Error`; verify with `cargo check` at the start of P0
before any other work (P0-0). Do not invent a wildcard `_ => "internal"` arm for
these two: they are part of the public contract.

`ApiError` must also grow an optional, serialized-only-when-present `details`
field:

```rust
pub struct ApiError {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}
```

This is additive on the wire (existing clients ignore unknown keys) but it is a
source-breaking change for any in-repo struct literal without `..Default` —
therefore `ApiError` should implement `Default` and all constructions should use
`ApiError::new(code, message)`.

### 6.3 HTTP status for partial commit

Contract choice: **HTTP 200 with `ok: true, result.partial: true`** when at least
one shard committed and the failed shards are individually retryable; **HTTP
200 with `ok: false, error.code = "partial_commit"`** when the caller's intent
cannot be considered satisfied. Never 5xx for a partial write, because the
request did have effects and a 5xx invites blind retries at the proxy layer.
Clients must inspect `ok`/`error.code`, not the status, for sharded writes.

### 6.4 Determinism and observability

- Shard lists in errors/results are sorted ascending by `shard`.
- `catalog_version` is always included in sharded results and errors so
  operators can correlate with `list_collections.health`.
- A new counter per error code (`metrics::shard_errors{code}`) plus
  `shard_partial_commits_total`; `unavailable_shard` must also set a gauge so
  `health` and `/metrics` agree.
- Log line per cross-shard rejection at `warn` with `coll`, `op`, `reason` —
  this is the signal that a client needs a shard key.

### 6.5 Unsupported sharded surface

An operation that has no sharded semantics is never silently served from the
main store. It returns `unsupported_operation` with the prefix:

```text
sharded: <function> not supported (<reason>)
```

`details` carries `operation`, `group`, `reason`, and `catalog_version` /
`shard_count`. `NONODB_AGGREGATE_ALLOW_SCAN=1` only enables the explicit general
`$group` scan; it does not enable any group below.

| Surface | Sharded behavior |
| --- | --- |
| `batch`, `write_batch`, `find_and_modify`, `lookup`, `explain_lookup` | reject (`point_read`) |
| `sql`, `explain_sql`, `explain` | reject (`sql_without_shard_key`, `no_global_plan`) |
| `cursor_aggregate`, `watch` | reject (no global cursor or sequence) |
| text, fuzzy, and vector index/search/reindex | reject (`search`) |
| `$lookup`, `$unwind`, `$facet`, `$bucket`, non-mergeable `$group` accumulators | reject |
| graph operations (`get_graph`, `traverse`, `shortest_path`, `cypher`, jobs, `neighbors`) | reject (`cross_shard_traversal`) |
| events, subscriptions, webhooks, streams | reject (no global sequence) |
| Mongo wire data commands when a sharded collection exists | reject |
| backup, import, restore, and replication HTTP endpoints | `501` with the same prefix |
| `database_stats`, `get_quota`, `set_quota`, `sync` when a sharded collection exists | reject |

TTL, timeseries/columnar settings, `write_profile`, `retain_timeseries`, and
`index_status` are supported through the catalog and every shard.

---

## 7. Minimum P0 scope (unblocks GUI and tests)

P0 delivers a **read-mostly, point-routed** sharded collection. No
scatter-gather, no cross-shard writes, no global sort, no SQL.

| ID | Item | Done criteria |
| --- | --- | --- |
| P0-0 | Fix `From<Error> for ApiError` exhaustion (`CrossShard`, `ResourceExhausted`) and add `ApiError.details` | workspace compiles; unit test asserts both codes |
| P0-1 | Catalog in database LMDB metadata: `collection:<name>:sharded` (+ state), registered so `store.collections()`/`collections_info()` include it | `list_collections` shows a manually registered sharded dir; restart preserves it |
| P0-2 | `LogicalCollection` enum + `resolve_collection`; `Single` arm is behavior-identical | existing daemon test suite unchanged; no new allocation on the standard path |
| P0-3 | Point surface: `insert`, `insert_many` (per-shard), `find`/`find_one`/`lookup` with exact `_id`, `count`, `history`/`get_version` by `_id`, `update`/`delete` with exact `_id` | ids route deterministically; `find({_id})` returns exactly one doc; `update` without `_id` ⇒ `cross_shard` |
| P0-4 | `list_collections` metadata (`sharded`, `shard_count`, `shard_key`, `catalog_version`, `health`) incl. cache invalidation on publish | GUI shows a shard badge; response is stable across restarts; standard entries unchanged |
| P0-5 | `create_collection` with `sharded` options (staging + atomic publish) and `drop_collection` (drain + tombstone + GC) | kill -9 during staging leaves no catalog entry; kill -9 after publish leaves a fully usable collection; drop is idempotent |
| P0-6 | Startup recovery matrix (§4.4) + `health.state` transitions | tests for: missing shard, stale `catalog.json`, `dropping`, `building` |
| P0-7 | Per-shard writer threads for single-shard jobs; coordinator routing; `unavailable_shard`, `resource_exhausted`, `cross_shard` wiring | `insert_many` across 2 shards never reports plain `ok` without `partial`; a stopped shard yields `unavailable_shard` and other shards keep serving |
| P0-8 | `attach_existing` exposed as daemon-side registration (imported directories become visible through the API) | `shard_import` output is queryable via `find`/`count` after restart |
| P0-9 | Everything else returns `unsupported_operation` with `group`/`reason` — no panics, no silent per-shard concatenation | one test per group asserting the code |
| P0-10 | GUI: shard badge + count in the collections panel; create wizard takes `shards`; settings panel sums `get_collection_columnar` | manual + `client/node/smoke_test.js` assertion |
| P0-11 | `docs/api.md`, `docs/columnar.md`, this file: document P0 limits explicitly | docs list the unsupported matrix |

Explicitly **out of P0**: scatter `find` (even unsorted), `explain`, cursors,
index fan-out, aggregate, SQL, events/watch/streams/graph, TTL sweeps on shards,
quota accounting per shard, replication/PITR/backup of shards, `resize_map` on
shards, `batch` reads for sharded collections.

P0 must be honest: every out-of-scope op returns a typed error, and
`list_collections.health` exposes what is actually usable.

---

## 8. Files to change and deployment order

### 8.1 Files

| File | Change |
| --- | --- |
| `nonodb-core/src/error.rs` | already has `CrossShard`, `ResourceExhausted`; add `UnavailableShard`, `CatalogStale`, `ShardLimit` (or fold into `Query`) |
| `nonodb-core/src/vault.rs` | `CollectionProfile` decision (§9 D1) — possibly a `is_sharded()`-agnostic extension only |
| `nonodb-core/src/store.rs` | sharded catalog read/write in `META_DB`: `register_sharded`, `sharded_catalog`, `drop_sharded`, `collections_info_in` extension |
| `nonodb-core/src/shard.rs` | catalog schema v2 (state, health, relative paths, version bump, active/passive versions), staging helpers, open-at-database-root, health computation, single-shard writer support, `Route` |
| `nonodb-core/src/logical.rs` (**new**) | `LogicalCollection`, `Route`, `Capability` map |
| `nonodb-core/src/lib.rs` | export `logical` |
| `nonodb-daemon/src/protocol.rs` | error mapping + `details`, `CreateCollection.sharded`, `request_id`, `op_name` for any new error surfaces |
| `nonodb-daemon/src/databases.rs` | `ShardPool` per `DatabaseRuntime`, startup reconcile/GC, shutdown ordering, `writer_alive` coverage |
| `nonodb-daemon/src/writer.rs` | coordinator routing, per-shard writer threads, partial commit assembly, idempotency table, `ShardWriteOp` execution, `isolated` per shard |
| `nonodb-daemon/src/main.rs` | `read_collection` (`:5837`) → `resolve_collection` at ~35 sites, `execute_read`, `authorize_graph_edges`, TTL/watch helpers, `ListCollections` (2 sites), `CreateCollection`/`DropCollection`, `Sql`/`ExplainSql`, `Sync`, `MapInfo`/`ResizeMap`, `DatabaseStats`, `GetCollectionColumnar` |
| `nonodb-daemon/src/cache.rs` | catalog-generation-aware invalidation for sharded listings |
| `nonodb-daemon/src/metrics.rs` | shard gauges/counters (`shard_errors`, `shard_partial_commits`, `shard_open_envs`, per-shard queue depth) |
| `nonodb-daemon/src/quota.rs` | decide shard byte accounting (§9 D8) |
| `nonodb-daemon/src/wal.rs`, `snapshot`, `replicator` | out of P0; must at minimum **detect** sharded collections and refuse to claim coverage |
| `nonodb-cli` (`inspect`, backup) | read `catalog.json` v2 + report `health` |
| `gui/src/App.tsx` | shard badge, create wizard `shards`, settings panel sums |
| `client/node/smoke_test.js` | `sharded: false` on standard, `sharded: true` + `health` on sharded |
| `docs/api.md`, `docs/columnar.md`, `docs/operations.md` | contract publication |
| `nonodb-core/tests/shard.rs` + new `nonodb-daemon/tests/shard_api.rs` | P0 test matrix |

### 8.2 Order (each step independently mergeable and green)

1. **P0-0** error vocabulary (`protocol.rs`, `error.rs`) — compiles, unit-tested.
2. **Catalog v2** in `shard.rs` + `store.rs` registry (`collection:<name>:sharded`), no daemon behavior change yet.
3. **`LogicalCollection`** + `resolve_collection`; `read_collection` becomes a thin wrapper; keep `Single`-only reachable.
4. **`list_collections`** metadata + cache invalidation (GUI unblocked here).
5. **create/drop** staging + publish + recovery; writer `WriteReq::CreateCollection` sharded arm.
6. **Per-shard writers** + coordinator routing for point writes; partial-commit assembly.
7. **Point reads** for sharded (`find`/`find_one`/`lookup`/`count`, `_id` only).
8. **Unsupported matrix** wired for every remaining `Request` arm (tests per group).
9. **Idempotency** (`request_id`, `shard_ops` db) and `partial_commit` retry hints.
10. GUI + clients + docs.
11. (P1) bounded unsorted scatter `find`, `count(filter)`, `history`/TTL settings fan-out, `get_collection_columnar` aggregation.
12. (P2) sorted TopK, cursors with `(sort_key, shard_id, _id)` tokens, index fan-out, mergeable aggregates, SQL with `_id`.
13. (later) events/streams/graph/backup/PITR/replication coverage, resharding.

Step 2 intentionally lands metadata before the facade so the GUI and offline
tools can be developed against real data, and step 8 intentionally lands
*before* any new capability so no op can silently misbehave in the meantime.

---

## 9. Open decisions

| # | Decision | Options | Recommendation |
| --- | --- | --- | --- |
| D1 | Profile representation | (a) new `CollectionProfile::Sharded`; (b) keep `profile: "columnar"` + `sharded: true` | **(b)**. A new profile string breaks every `profile` switch (GUI, clients, `docs/api.md`) and conflates storage layout with topology. |
| D2 | Catalog source of truth | (a) LMDB meta only; (b) `catalog.json` only; (c) both with version reconcile | **(c)**, LMDB authoritative, `catalog.json` for offline tools, reconcile by version + `repair_required`. |
| D3 | Shard directory layout | (a) `<db>/<coll>/shard-NNNN`; (b) `<db>/.shards/<coll>/...` | **(a)** for operator clarity; requires backup/compact tools to tolerate subdirectories (they only look at `<db>/data.mdb`, which is unaffected). |
| D4 | Default for cross-shard writes | (a) always reject; (b) allow with `partial: true`; (c) allow with an explicit `allow_partial: true` | **(c)**: `insert_many` may opt in (`allow_partial: true`), `write_batch`/`$out` never span shards. |
| D5 | `request_id` | (a) optional; (b) required for multi-shard writes | **(b)** for `insert_many`/cross-shard paths once idempotency ships, with a compatibility window returning `retry_safe: false` when absent. |
| D6 | Writer topology | (a) coordinator thread + per-shard threads; (b) thread pool; (c) async tasks | **(a)** for P0 (bounded, simple, matches LMDB's one-writer-per-env rule); revisit a pool only if thread count becomes a problem at `shards=64`. |
| D7 | Shard-count immutability | (a) immutable per collection; (b) mutable with a routing epoch | **(a)** now, with `routing_epoch` in the catalog schema from day one so (b) is possible later without a format break. `ShardKey::Suffix` fallback must be removed in daemon mode. |
| D8 | Quota and `database_stats` for shards | (a) exclude shard bytes; (b) sum `map_used_bytes`; (c) enforce quota per shard | **(b)** for P0 reporting; (c) is a separate decision because a logical collection's quota should not be tripped by an individual shard's map size. |
| D9 | `sync` semantics | (a) database env only; (b) database + all open shards; (c) database + all shards, opening closed ones | **(b)**. (c) can turn a cheap call into an O(N) env open. |
| D10 | Events/watch for sharded | (a) per-shard `_events` + daemon merge; (b) router re-emits into database `_events`; (c) unsupported | **(c)** in P0/P1; decide (a) vs (b) before any stream work, because it determines whether a global sequence exists. |
| D11 | Replication / WAL / PITR / backup coverage | (a) out of scope with explicit refusal; (b) per-shard WAL now | **(a)** plus a startup warning and `health.wal_covered: false`; (b) is a separate project and must not be implied by "sharding works". |
| D12 | `batch` reads on sharded | (a) reject the entry; (b) open per-shard read txns inside the batch | **(a)** in P0. |
| D13 | Mixed-version reads | (a) pin one catalog version per request; (b) allow per-shard versions and report them | **(a)** for point ops; (b) only for long scans, with `catalog_version` per shard in the result. |
| D14 | `max_time_ms` for fan-out | (a) per-shard budget; (b) shared deadline | **(b)**, plus a per-shard hard cap, otherwise N shards multiply the worst case by N. |
| D15 | Partial-commit transport | (a) HTTP 200 + `ok`; (b) HTTP 207 | **(a)**: proxies and the existing client treat non-200 as transport failure. |
| D16 | Where `ShardPool` lives | (a) `DatabaseRuntime`; (b) global registry | **(a)**: env lifetime must be tied to database eviction, and cache/metrics are already per database. |

---

## Appendix A — Evidence index

| Claim | Location |
| --- | --- |
| Read path resolves one `Collection` | `nonodb-daemon/src/main.rs:5837` (`read_collection`), 35 call sites |
| Single-transaction group commit | `nonodb-daemon/src/writer.rs:277` (`run_batch`), `:399` (`run_single`) |
| Writer opens collections by name in the batch txn | `nonodb-daemon/src/writer.rs:1024` (`execute`), `:487` (`write_collection`) |
| Durability semantics | `nonodb-daemon/src/writer.rs:316..390`, `nonodb-core/src/store.rs:382..425` |
| Cache invalidation tied to the writer commit | `nonodb-daemon/src/writer.rs:372,382,456,463`, `nonodb-daemon/src/cache.rs:147` |
| One writer + maintenance + WAL per database | `nonodb-daemon/src/databases.rs:600` (`start_runtime`) |
| Collection metadata layout | `nonodb-core/src/store.rs:3220`, `:3263`, `:3395` |
| `list_collections` shape (2 handlers) | `nonodb-daemon/src/main.rs:4355`, `:6404` |
| `collections_info` fields | `nonodb-core/src/store.rs:4369` |
| Profile enum | `nonodb-core/src/vault.rs:21` |
| Cross-shard rejection and routing | `nonodb-core/src/shard.rs:363`, `:416`, `:426` (count at `:327`) |
| Catalog write without fsync | `nonodb-core/src/shard.rs:501` |
| Error variants without API mapping | `nonodb-core/src/error.rs:26,49`, `nonodb-daemon/src/protocol.rs:1703` |
| Memory budget guard | `nonodb-core/src/memory.rs:192`, used by `shard.rs:382,386` |
