> **Maintainer document.** This is the implementation contract between
> `nonodb-core` and `nonodb-daemon`. If you want to *use* sharded collections,
> start with [Sharded collections](../sharding.md).

# Sharding ↔ daemon integration contract

This is the canonical design document for sharded columnar collections. It is
the binding contract between `nonodb-core` (physical shards, catalog) and
`nonodb-daemon` (HTTP protocol, writer, database lifecycle), and describes the
required behavior, ordering, and boundaries between the two.

Related: [HTTP API](../api.md), [Columnar collections](../columnar.md),
[Adaptive writer](../adaptive-writer.md).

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
   handlers to obtain a collection. `execute_read` (read batches) resolves a
   sharded entry through the sharded cursor/dispatch helpers instead of the
   batch's single `RoTxn`; a sharded collection is **not** readable inside that
   transaction, so a batch containing sharded entries does not share one
   snapshot (see the `batch` row in §2.2).
3. Vault + sharded is supported under the same per-field contract as a single
   store (`docs/vault.md`): every shard stores the identical `encryption`
   policy, uses the same HKDF subkeys, clears the same tenant field, binds the
   same AAD (collection, tenant, `_id`, field, `kid`, policy) and keeps the
   blind equality index keyed per tenant. There is **no plaintext fallback**:
   shards without the policy are refused, and the only routing allowed is
   `hash(_id)` so `_id` stays globally unique (a duplicate `_id` from another
   tenant routes to the same shard and fails `duplicate_key`).

### 2.2 Method map per `Request` group

`Adapter` below always means: bounded fan-out (see §5.5), memory-budget checked,
deterministic merge, and `catalog_version` echoed in the result.

#### CRUD (`insert`, `insert_many`, `update`, `find_and_modify`, `delete`, `write_batch`)

| Op | Status | Contract |
| --- | --- | --- |
| `insert` | supported | Document carries a string or ObjectId `_id`; ObjectIds use the reserved internal key prefix and route by the encoded key. Mixed string/ObjectId collections are allowed. Missing `_id`: the core defaults to a UUID string, while the MongoDB wire frontend generates an ObjectId **before** routing. One shard, one transaction, full durability semantics preserved. |
| `insert_many` | adapter | Partition by shard, one transaction per shard, each committing (and syncing) on its own. Response adds `partial` + per-shard status (§6). Duplicate `_id` inside one shard keeps today's `duplicate_key`. |
| `update` (filter with exact `_id`, `multi=false`) | supported | Routed. Same result shape as today. |
| `update` with exact `_id` and `multi=true` | supported | Routed to the owning shard, where `multi` behaves exactly as it does on a single store (one shard's documents). |
| `update` without exact `_id`, `multi=true` | adapter (implemented) | Fans out to every shard, one transaction per shard, `$currentDate` resolved **once** for the whole logical write. A failure after another shard committed is a typed `partial_commit` naming `committed_shards`/`failed_shards`; never a plain `ok`. |
| `update` without exact `_id`, `multi=false` | refused | `unsupported_operation` (`without exact _id touches multiple shards (multi=false)`): a single-document update cannot pick one shard without a shard key. |
| `upsert=true` with an exact `_id` | supported | Routed to the owning shard, which runs the ordinary one-shard upsert transaction. An exact-`_id` upsert cannot touch a second shard. |
| `upsert=true` without an exact `_id` | supported | Generates an id **before** routing (BSON ObjectId on the wire, UUID string on the HTTP/core path) and routes to that id's shard, so the insert lands on exactly one shard and the generated id is returned in `upserted_id`. A filter with a non-exact `_id` predicate (for example `$in`) is still refused with `invalid_id`. |
| `find_and_modify` with exact `_id` | supported | Routed. `sort` ignored (single document). |
| `find_and_modify` without `_id` | refused, except `upsert` | Without `_id` and without `upsert`: `without exact _id could match more than one shard`. With `upsert` the daemon generates the id first, then routes it, so the document lands on exactly one shard. A native time-series shard refuses `find_and_modify` outright (`_id` is synthetic). |
| `delete` with exact `_id` | supported | Routed. |
| `delete` without `_id`, `multi=true` | adapter (implemented) | Per-shard fan-out with the same `partial_commit` contract as `update`. |
|`delete`/`update` without `_id`, `multi=false` | refused for multi-shard catalogs; one-shard catalogs keep the full single-store contract (first match only) | `unsupported_operation` on multi-shard, same reason for both ops. |
| `write_batch` | supported when the whole batch fits one shard | A one-shard catalog accepts any allowed multi-operation batch against its collection and runs it in the shard transaction, keeping the all-or-nothing promise. A multi-shard catalog accepts only one `insert` or one `insert_many` confined to **one** shard. A multi-operation batch is refused with `cross_shard_atomicity_not_wired`, a single unsupported op with `single_op_write_batch_not_wired`, and a single `insert_many` that spans shards with `atomic_across_shards`. The refusals happen before any write; reason codes live in `preflight_request`. |

#### find / count / lookup / explain / cursors

| Op | Status | Contract |
| --- | --- | --- |
| `find` with exact `_id` | supported | Point route. Identical output. |
| `find` without `_id`, no `sort`, with `limit` | adapter (implemented) | Bounded scatter-gather, streamed shard by shard: per-shard `limit = skip + limit`, capped by `collection::max_find_docs()`, early exit when the global limit is met. Result order is ascending shard id, not a global order; the merge is deterministic. |
| `find` without `_id` and with `sort` | adapter (implemented) | Per-shard bounded TopK pages, merged in parallel and k-way merged into one global order (`compare_id_values` breaks ties). |
| `find` with `skip` and no `sort` | adapter (implemented) | `skip` is applied **once**, globally: every shard returns a prefix with `limit = skip + limit` and the coordinator skips after the merge (applying it per shard would double-count). |
| `find` with `hint` | supported (per shard) | The hint is passed to every probed shard, so it must name an index that exists on all of them (index creation fans out, so this is the normal case). A shard without that index returns its own typed `invalid_query`; there is no global index to fall back to. |
| `find` with `$near` | supported | Each shard returns its own nearest rows, then the coordinator re-sorts globally by distance (tie-break `_id`) before applying the global `skip`/`limit`. `$geoWithin`/`$geoIntersects` scatter and return the single-store set. |
| `find` with sparse / partial / covering index | supported | Sparse: a document without the indexed field has no entry on any shard. Partial: a plan uses the index only when the query filter explicitly implies the partial predicate (`partial_filter_allows`), otherwise the shard plans a collection/bucket scan. Covering: `include` values are stored in the index entry, and the shard find path builds the projection from the entry without reading the document (also reported by `explain`). A global unique index on a field other than `_id` stays typed `global_unique`, sparse included. |
| `find` with `projection`, `comment`, `max_time_ms` | supported | Applied per shard; `max_time_ms` becomes a per-shard budget and the daemon's total deadline. |
| `find_one` with `_id` | supported | Point route. |
| `find_one` without `_id` | adapter (implemented) | Runs as `find` with `limit: 1` and no sort, so the result is the first match in ascending shard order — deterministic, but not a global `_id` order. |
| `lookup` / `explain_lookup` by `_id` | supported | Group ids by shard, one `lookup` per shard, ids returned in request order. Result order must be preserved (today's contract). |
| `lookup` by a non-`_id` field | supported (scatter) | Every shard is asked and the **first non-null** result per requested value wins in ascending shard id order. Unique indexes other than `_id` are only unique per shard, so a scatter is the only honest answer and the daemon never claims global uniqueness. |
| `count` with empty filter | supported | Sum of per-shard counts. |
| `count` with a filter | supported | Per-shard count, summed; no document bodies are returned. |
| `explain` | supported | Scatter wrapper plus `ShardedCollection::explain_find`, which fans out the local plan and aggregates `access_path`, chosen index fields and `covering`. A sharded plan reports `covering: true` only when **every** probed shard serves the projection from the index value. It also reports `plan` (`targeted`/`scatter`), `routing` (`mode: shard-key`/`scatter` + `reason`), `merge` and `pushdown_reason`, so a scatter can never look like a single-shard read. |
| `cursor_find` / `get_more` / `close_cursor` | supported | A sharded cursor pages in `_id` order, the only order every shard agrees on: the sort is forced to `_id` when the caller asked for natural order, and `get_more` continues from the recorded `last_id` keyset instead of a per-shard offset, so a page boundary neither duplicates nor drops a document. A non-`_id` `sort` is served by offsetting into the globally merged order (`state.skip`), which can shift under concurrent writes. The cursor pins the catalog version it opened on; the resume token carries `cursor_id`, `plan_hash`, `catalog_revision`, `last_id`, `shard_positions`, `remaining`, `skip` and `batch_size`, and a plan or catalog-revision mismatch is refused rather than resumed on different routing. |
| `cursor_aggregate` | supported, row-local stages only | Served page by page in `_id` order from the recorded `last_id`. Only one leading `$match` plus `$project` / `$addFields` / `$set` / `$unset` are accepted; any other stage returns `cursor_not_resumable` (`cursor aggregation does not support stage \`<name>\``) because a blocking stage cannot resume from an `_id` keyset. Use a regular `aggregate` for those. |

#### Index

| Op | Status | Contract |
| --- | --- | --- |
| `create_index`, `create_indexes`, `drop_index`, `list_indexes` | supported | Fan-out to **every** shard; catalog `indexes` is republished after the pass. A failed shard returns typed `partial failure on shard N`; copies created by the call are rolled back, pre-existing copies are never dropped. `list_indexes` returns the intersection, `list_indexes_by_shard` the per-shard truth. |
| `create_text_index`, `create_fuzzy_index`, `create_vector_index`, `create_search_index*`, `drop_*` | supported | Same fan-out and partial-failure rule; `search_index_status` reports per-shard presence and a union-based `missing` list. |
| `list_text_indexes`, `list_fuzzy_indexes`, `list_vector_indexes` | supported | Per-shard metadata via the catalog; no document scan. |
| `index_status` | supported | Catalog-backed per-shard `(name, unique)` list; a legacy catalog without the field reports an empty list until the next publish. |
| `describe_collection` | not wired on sharded collections | The core `ShardedCollection::describe_collection` helper exists (it can return per-shard definitions and a `drift` block), but the daemon does not dispatch it for a sharded collection: `describe_collection` is absent from `SHARDED_SUPPORTED_OPS`, so the handler falls through to the root single-store path and the response does not describe the shards. Use `list_indexes`/`index_status` for per-shard index truth. |
| `search`, `search_all`, `fuzzy`, `vector_search`, `hybrid_search` | supported | Each shard searches its own index and returns a bounded page (`shard_fetch_depth`), then the coordinator merges: rank by `_score` (text) or `_distance` (fuzzy/vector) descending, tie-break `_id`, and apply the global `skip`/`limit` once. `hybrid_search` unions the per-shard items, dedupes them and re-sorts by the hybrid `score`; `search_all` keeps its mode/`rrf_k` and sums candidate counts. A shard that lacks the index returns its own typed error instead of an empty page. |
| `reindex` | supported | Per-shard, serial, resumable. A `reindex-progress.json` marker records completed shards and the catalog version; a rerun resumes, and a marker for a different catalog version is rejected. A write that arrives while a shard is being rebuilt is serialized behind that shard's rebuild transaction and appended under the new definitions. |

#### Aggregate

| Op | Status | Contract |
| --- | --- | --- |
| `aggregate` with `$match` / `$project` / one `$group` / trailing `$sort`/`$skip`/`$limit` | supported (mergeable) | Filter and optional single `$group` run per shard; group accumulators are merged from per-shard partial state in global `_id` order. `$count` as the last stage of a `[$match?, $count]` pipeline is summed exactly. A leading `$match` on `_id`/`$in` routes the whole pipeline to the owning shards. |
| `aggregate` with a `$group` whose prefix is not `$match` | supported only with a materialized group sidecar | The prefix cannot be served by the sidecar, so the request fails with a typed `group_sidecar_not_materialized` that names the offending stage and the escape hatch (`NONODB_AGGREGATE_ALLOW_SCAN=1` for an explicit general scan). |
| `aggregate` with blocking stages (`$bucket`, `$bucketAuto`, `$facet`, `$sample`, `$setWindowFields`, `$unwind`, `$marketSession`) | supported (streaming plan) | Executed by the shard-row streaming driver and merged; results are byte-comparable with the single-store reference. |
| `aggregate` with stages that need global reordering or an external collection (`$densify`, `$fill`, `$timeBucketGapfill`, `$lookup`, `$unionWith`, `$graphLookup`) | supported (measured bounded fallback) | Falls back to materializing the bounded shard rows, sorting them by `_id` for a deterministic input order, and running the pipeline once — capped by `aggregate::max_docs()` and counted in `SHARDED_AGG_GLOBAL_FALLBACKS`/`SHARDED_AGG_MATERIALIZED_DOCS` instead of being a silent full scan. |
| `aggregate` with a terminal `$out`/`$merge` | supported, per shard | The target is resolved as a sharded collection (or this collection) and every incoming row is applied through the target's normal routing. Writes are per-shard transactions, so the write stage is **not** atomic across shards; a cross-database target is refused (`cross-database sharded writes are not supported`). |
| `search`/`$search`, `$vectorSearch`, `$searchMeta` as the first aggregate stage | supported | The search runs on every shard's own index and the coordinator merges the ranked pages before the rest of the pipeline; `$skip`/`$limit` in the tail set the fetch depth, so a deep page is not truncated at a fixed row count. |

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
| TTL sweeper (`Expire` maintenance) | adapter (implemented) | Per shard; each shard's own TTL sub-database is swept in its own write transaction, bounded per shard. A failure after another shard committed is a typed `partial_commit`; a missing/failed shard refuses the pass. |
| `retain_timeseries` | supported | Native time-series shards use the bucket retention path (whole buckets + boundary tombstones) with one cutoff instant; legacy columnar shards keep the per-shard delete fallback. The report is summed and a partial failure is a typed `partial_commit`. Retention is idempotent. |

#### Events / subscriptions / webhooks

| Op | Status | Contract |
| --- | --- | --- |
| `set_collection_events`, `get_collection_events` | supported (logical) + adapter (apply) | The setting is one catalog value, applied to every shard inside one catalog-version bump and repaired by `apply_metadata` on every open. `get` reads the catalog and returns `sharded: true`. A vault shard collection refuses the setting (`vault collections do not emit automatic events`). |
| Change events emitted by shard writes | adapter (implemented) | `insert`, `insert_many`, `update`, `delete`, `find_and_modify`, TTL expiry and SQL `INSERT`/`UPDATE`/`DELETE` stage the event in the same shard LMDB transaction as the document. `payload.coll`/`type` name the logical collection. The daemon drains staged events into the database `_events` collection at-least-once, idempotent by event `_id`, and acknowledges the shard copy after the root commit. There is no global data+event transaction; multi-shard writes keep `partial_commit`. |
| `watch` (long-poll and stream) on a sharded data collection | supported | With automatic events enabled it is rewritten to a `watch` of the logical `_events` collection with a `payload.coll` scope (resume token is the event `_id`). With events disabled, non-live `watch` polls the collection's own documents in `_id` order, matching the single-store document-watch contract. Consumer-group mode still tails the pinned global `_seq`. `live` mode is rewritten onto the same outbox (doc filter → `payload.after`/`payload.before`, `ops`→types, cursor pinned at the outbox head, live ready frame/`subscription.*` shape kept; permissive event config auto-enabled when disabled; `once`/`projection`/restrictive configs typed-refused). |
| `create_subscription`, `renew_subscription`, `delete_subscription`, `list_subscriptions` | supported (logical) | The rule, lease and list live in the pinned store keyed by the logical collection name. Creation enables the sharded catalog event setting with complete before/after payloads; the writer never evaluates the rule. A separate `workers/python` subscription worker consumes logical `_events` and runs `filter`/`count`/`aggregate` through the normal logical-collection API, so global count and aggregation across shards work. |
| Webhook rules (`create_webhook`, …) | supported | A rule on a sharded collection enables the permissive event setting in the sharded catalog, records the rule plus start cursor in the pinned `_webhooks`, and is evaluated from drained logical events. Threshold `count`/`sum`/`avg` bootstrap scans the logical collection once; runtime state is incremental. Deliveries stay in the pinned `_webhook_deliveries` with the existing retry/HMAC/dead-letter contract. |

#### Streams

Streams **are** served for sharded collections, because the parts that need one
ordering are pinned to the root store, not to a shard:

- `create_stream` writes the definition and the offset counter as pinned root
  metadata and builds the `_seq` index on **every** shard, so the offsets a
  stream promises can always be read without a scan.
- A write that targets a streamed collection reserves its `_seq` in the root
  counter before the shard commit and publishes it only after the shard
  committed; a failed write resolves the reservation again.
- `create_stream_group`, `reset_stream_group`, `delete_stream_group`,
  `claim_stream_group`, `commit_stream_group`, `nack_stream_group`,
  `stream_stats`, `stream_dead`, `retry_stream_dead`, `drop_stream_dead`,
  `get_stream`, `list_streams` and `drop_stream` are all served: the group lease
  and the offset live next to the counter in the root store, and the documents
  live in the shards.
- `prune_stream` stays refused (`sharded_stream_prune_not_wired` — pruning must
  stop at one global boundary, and the per-shard walk is not wired). Non-group
  `watch` on a sharded data collection with automatic events enabled is served
  from those events (see the Events table above); otherwise non-live `watch`
  uses the single-store document-watch contract.

Evidence: `nonodb-core/tests/sharded_stream_seq.rs` and
`nonodb-daemon/tests/sharded_stream_watch.rs` (a 10-shard stream returns one
increasing global `_seq`, and `prune_stream`/reserved sequences stay
fail-closed).

#### Graph

`set_graph`, `drop_graph`, `get_graph`, `reindex_graph`, `graph_rebuild_status`,
`cancel_graph_rebuild`, `start_graph_job`, `graph_job_*`, `export_graph_job`,
`traverse`, `shortest_path`, `all_shortest_paths`, `graph_match`,
`graph_algorithm`, `neighbors`, `cypher`: **supported**, executed per shard and
merged by the coordinator (`fan_out_graph` + `merge_graph_values`).

One bind shape is refused by contract (T18b). `set_graph` on a sharded node
collection whose `edge_collection` is a **different** collection is a typed
`unsupported_operation` with `reason: sharded_graph_unsupported`, naming the
sharded collection, before any success is reported. The root-store graph engine
has no root collection to bind for a sharded side, so the alternative was a
silent success followed by `graph is not configured for this collection`. A
sharded collection bound to itself (`edge_collection == coll`) still works and
is served by the fan-out above. A full cross-collection sharded graph engine
remains owned by T18/T27.

Merge rules, stated as a limit rather than a promise: each shard answers its own
sub-graph, and the coordinator unions the results (items deduplicated by value,
`nodes`/`edges` summed, `truncated` OR-ed; the `columns`/`rows` shape returns the
union of rows). A traversal therefore **never leaves the shard it started on** —
an edge stored on another shard is not followed — so results are the union of
per-shard traversals, not one global walk. `hybrid_search` on a sharded
collection follows the same fan-out/merge rule.

#### SQL

| Op | Status | Contract |
| --- | --- | --- |
| `sql` SELECT (`WHERE`, `GROUP BY`/`HAVING`, `ORDER BY`, `LIMIT`/`OFFSET`, `DISTINCT`) | supported | Exact `_id` predicates route to the owning shard(s); everything else is a bounded scatter-gather with a global sort/limit or partial-group merge. `explain_sql` uses the same planner and reports `routing.mode` (`shard-key`/`scatter`) with a `reason`. |
| `sql` SELECT with one `INNER`/`LEFT JOIN ... ON a.field = b.field` | supported (sharded-to-sharded) | Executed by the coordinator as `$lookup` + `$unwind`; the foreign collection must be sharded too. Main-table predicates still push down for routing. A join to a missing or non-sharded collection returns `unsupported_operation`, never silent empty rows. Multiple/non-equality/`RIGHT`/`FULL`/`CROSS` joins return `invalid_sql`. |
| `sql` `UNION`/`INTERSECT`/`EXCEPT`, CTE (`WITH`), subqueries | unsupported | Typed `invalid_sql` at parse time. |
| `sql` INSERT/UPDATE/DELETE (`WriteReq::Sql`) | supported with per-shard transactions | INSERT routes each row by `_id`; UPDATE/DELETE route exact `_id` and otherwise fan out. Each shard write is its own transaction; failures are reported, not swallowed. `JOIN`/`FROM` write forms are rejected with `invalid_sql`. |
| `explain_sql` | supported | Returns `plan` (`targeted`/`scatter`), `shards`, `targeted_shards`, `merge`, `pushdown`, `pushdown_reason`, `routing` (`mode`+`reason`), `estimates`, `join` and `join_clause`. |

Important: `Request::Sql` and `Request::ExplainSql` resolve their collection
*inside* the handler (`prepared.collection()`), so the sharded check must happen
after parsing, and the error must be raised before any I/O.

#### Vault

A sharded `profile: "vault"` collection is dispatched by `execute_sharded_vault`
(`ShardedVault`), not by the rows above. The per-field contract — policy,
`tenant_field`, `_enc.fields` envelope, AAD binding, `bidx` equality, the three
headers, error codes — is `docs/vault.md` and is identical on every shard.

| Op | Status | Contract |
| --- | --- | --- |
| `insert`, `insert_many` | supported | The core generates a missing `_id` before routing, so `hash(_id)` picks exactly one shard. The clear tenant field is validated against `X-NonoDB-Tenant` on the shard (`tenant_mismatch`); a duplicate `_id` from another tenant routes to the same shard and fails `duplicate_key`. |
| `find`, `find_one`, `count` | supported | An exact `_id` is a single-shard route; every other filter (including the injected tenant predicate) scatters over all shards, decrypts per shard and merges by `_id`. Sort is limited to `_id` and clear fields (`docs/vault.md` query table). |
| `update`, `delete` | supported | An exact `_id` writes one shard; a filter-based `multi` write fans out per shard through each shard's own vault transaction, so it is **not** atomic across shards (the same rule as a non-vault multi write). Tenant scope is re-injected on every shard. |
| `find_and_modify` | supported | Routed by `_id`; without `_id` it is refused like the non-vault row. |
| `rotate_vault_key` | supported | Re-encrypts only the request tenant's documents on the shards that hold them and rebuilds their `bidx`; other tenants keep their `kid`. Both keys travel as the normal `old,new` header pair. |
| `create_indexes` | supported | Fans out to every shard with the policy's physical fields (clear field, or `_enc.fields.<name>.bidx`). The catalog policy is read from the shard catalog, so no key is needed to create an index. |
| `aggregate`/`explain`, `history`/`get_version`, `lookup`/`explain_lookup`, `batch`/`write_batch`, TTL settings, streams, graph, search/fuzzy/vector | refused | `unsupported_encrypted_operation` with message `sharded vault: <op> is not supported for a vault collection`. They are refused rather than served from a plaintext or single-shard path. |
| `add_shard` (resharding) | refused | `resharding a vault collection is refused: every shard shares the same tenant-scoped policy and re-encrypting on copy would need each tenant key`. |

#### Admin / metadata

| Op | Status | Contract |
| --- | --- | --- |
| `list_collections` | supported | See §3. |
| `collections_info` (part of `list_collections`) | supported | See §3. |
| `create_collection` (with sharded options) | supported | See §4. |
| `drop_collection` | supported | See §4. |
| `get_collection_columnar` | supported | Returns the catalog settings plus `stats` summed over every shard (`ShardedCollection::stats`), the effective write profile and `shards`. Settings always come from the catalog, never from one shard. |
| `set_collection_columnar` | supported | Validated, then applied to every shard and recorded in one catalog-version bump; a shard that fails leaves the catalog unchanged and reports the failing shard. |
| `get_collection_timeseries`, `set_collection_timeseries` | supported | Settings live in the catalog. A `profile: timeseries` sharded collection has native time-series shards: settings are applied to every shard, retention uses the native per-shard bucket path with one cutoff, and changing `metaField` is rejected. Legacy logical settings over columnar shards keep the per-shard delete fallback. |
| `get_collection_metrics` | supported | `sharding::collection_metrics` returns the logical counters plus `sharded`, `shards`, `catalog_version`, `storage` (summed per shard), `routing`, `shard_details` and per-shard `requests`. |
| `database_stats` | supported, root rows only | `collections` lists root-environment collections; a sharded collection has no root environment, so it is not a row. The same response embeds `quota`, whose `usage` **does** sum every shard's data/index/history/sidecar bytes. |
| `get_quota`, `set_quota` | supported | `QuotaReport.usage` adds every shard of every sharded collection to the root usage (`quota::usage`), so ten shards at 15 % each report one database at 150 %, not ten green shards. A shard that cannot be opened is logged and skipped, never silently counted as zero. |
| `sync` | supported, root environment only | `Store::force_sync` fsyncs the database environment; shard environments are **not** touched by this call. Durability of a shard write comes from that shard's own transaction, which syncs on commit. |
| `map_info`, `resize_map` | supported | `map_info` reports the root map plus a per-shard array (`map_size`, used bytes/ratio, headroom warning per shard) and exact `totals` over root + shards. `resize_map` grows the root map and every shard map and persists the resulting floor in each catalog, so a restart does not map a shard smaller than its file. |
| `batch` (read batch) | supported | Each entry is routed through the sharded dispatch (`try_execute` recurses per op), so `find`/`find_one`/`count`/`lookup`/`explain`/`aggregate`/`sql`/`get_collection_history`/`get_stream` keep their sharded semantics inside a batch. `watch` and `database_stats`/quota entries are refused inside a batch for every collection. Note the batch holds one root read transaction that sharded entries do not share. |
| `shard_stats`, `sharding_capability` | supported | `shard_stats` returns the per-shard table (rows, buckets, data/id/open/sealed bytes, map usage, index re-check) for one collection and fails with typed `invalid_query` when the name is not sharded. `sharding_capability { coll, operation }` answers the per-operation verdict from the same table `/v1/capabilities` uses. |
| `list_databases`, `create_database`, `drop_database` | supported | `drop_database` must reject or quiesce while a sharded collection is in `building/dropping` (see §4 recovery). Since T18b it also evicts and closes every cached shard environment for that database and removes the shard catalogs/directories before the database directory is renamed away, so a recreated database never sees the old catalogs (no `collection_exists`, no `missing shards 0..9`). |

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
| `columnar` / `timeseries` | object | as today | settings come from the logical catalog for sharded collections; a native time-series collection (`profile: "timeseries"`) applies them to every shard |
| `sharded` | bool | **always** | `false` for every existing collection. Present so the GUI needs no "field missing" branch |
| `shard_count` | int | sharded only | active shard count from the catalog |
| `shard_key` | string | sharded only | `"hash"` \| `"suffix"` (extensible: `"field:<name>"` later) |
| `catalog_version` | int | sharded only | the version readers currently resolve against |
| `health` | object | sharded only | see below |

`health.state` is one of:

| state | Meaning | API behavior |
| --- | --- | --- |
| `ok` | all shards present, openable, same catalog version | the full supported surface (§6.5) |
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

- `sharded` is an optional create object that sets the initial topology.
  Absent ⇒ the daemon creates the default one-shard catalog and grows it
  automatically; the object never selects `standard` or disables sharding.
- `profile` must be `columnar`, `timeseries` or `vault` (or absent while
  `sharded` is present, in which case `encryption` implies `vault` and
  `timeseries` settings imply `timeseries`; `encryption` without `profile` on a
  non-sharded create is still refused with `encryption` requires profile
  `vault`). `standard` is a legacy alias that
  resolves to `columnar`; it never creates a standard store, with or without
  `sharded`. `vault` requires an `encryption` object with a clear string
  `tenant_field` (⇒ `invalid_encryption_policy` otherwise) and refuses
  `shard_key: suffix`, because vault `_id` must stay globally unique through
  `hash(_id)`.
- `profile: "timeseries"` requires a `timeseries` settings object with
  `timeField` and **`metaField`**; the shard key is `hash(metaField)` and every
  shard is a native time-series collection with the same bucket settings.
  Missing `metaField`, or `shard_key: suffix`, ⇒ `invalid_query`.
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
  "routing_steps": [],
  "migration": null,
  "last_reshard": null,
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

### 4.2.1 Add shard / resharding (T44)

Adding a shard is an online-safe topology change; it never copies the whole
collection and never changes an existing document's shard except to move it
**to the new shard**. The daemon maintenance loop invokes it automatically
(§4.2.1a); the CLI remains the offline fallback.

- Routing is an immutable tree of `routing_steps`. Each completed add appends
  `{shard_count: N+1, shard: N}`. A document belongs to the newest step whose
  `hash % shard_count == shard`; otherwise routing falls back to the previous
  step, then to the legacy `hash % initial_shard_count`. Consequently an add
  only selects the `1/(N+1)` of documents that satisfy the new modulo boundary.
- `shard_key: suffix` is rejected with `unsupported_operation`; it remains a
  test/import helper and has no resharding semantics.
- An in-flight operation is recorded in `migration` with one of three durable
  phases: `copying`, `deleting`, `rolling_back`. The catalog is `building` while
  the journal exists, so data writes fail with `catalog_busy` instead of
  serving a half-moved set. During `copying` every source copy is intact, so
  daemon reads continue on the old topology through a shared handle; during
  `deleting`/`rolling_back` source copies are already changing, so reads return
  `catalog_busy` until the publish instead of a partial answer. `resume`
  continues from the recorded phase; copying, deleting and restoring are
  idempotent.
- The publish point is one durable catalog write that appends the new
  `ShardEntry`, appends the routing step, increments `routing_epoch`, sets
  `active` and clears `migration`. Before it the old topology is authoritative;
  after it the new topology is.
- `last_reshard` records the rollback target. Rollback copies documents back
  from the added shard, removes the routing step and shard, restores the previous
  routing epoch and deletes the shard directory. Rollback is allowed both after
  a completed add and while an add is interrupted.
- Controls: `nonodb-cli shard-add <data-root> <collection>`,
  `shard-resume`, `shard-rollback` (all `--json`). The catalog lock makes the
  operation single-writer; a second process gets a typed lock error.
- The CLI commands are offline-exclusive and rewrite only `catalog.json`. The
  daemon reconciles its `META_DB` registry copy from `catalog.json` whenever it
  opens the database (`Store::sync_sharded_registry`, see §4.4), so a reshard is
  visible to `list_collections` and routing immediately after a daemon restart.
  The reconciliation is idempotent and fails closed with `registry_mismatch`
  instead of serving a stale routing epoch.

### 4.2.1a Automatic growth in the running daemon

- New ordinary collections are created as a sharded catalog with one shard.
  Vault and time-series keep their special handling; pinned queue collections
  stay in the root store.
- `auto_grow_step` runs from the maintenance loop every
  `NONODB_AUTO_SHARD_INTERVAL_SECS` (default 60). It resumes a journal first,
  then evaluates active hash columnar catalogs.
- Threshold: a shard's `used_bytes` reaches
  `NONODB_AUTO_SHARD_GROW_PERCENT` (default 70) **of**
  `NONODB_AUTO_SHARD_TARGET_BYTES` (default 8 GiB), and the collection's total
  `used_bytes` reaches `NONODB_AUTO_SHARD_MIN_BYTES` (default 1 GiB). The LMDB
  map size is not the threshold.
- One shard per collection per grow; one grow per maintenance step. Cooldown
  `NONODB_AUTO_SHARD_COOLDOWN_SECS` (default 3600), hard cap
  `NONODB_AUTO_SHARD_MAX_COUNT` (default 16, clamped by
  `NONODB_SHARD_MAX_COUNT`). Failures back off exponentially and keep the
  journal.
- A per-collection write gate pauses new writers with retryable
  `catalog_busy` and drains in-flight writers before the catalog lock moves
  from the cached handle to the grow. Reads keep the old topology during the
  copy phase; the delete phase removes source copies before the publish, so
  reads return `catalog_busy` for that window instead of a partial answer.
- The daemon shard cache is invalidated before and after the catalog mutation
  and `Store::sync_sharded_registry` runs after a successful grow/resume.
  Metrics `nonodb_auto_shard_*` count attempts, successes, failures, skips,
  cap hits, duration and resume outcomes.
- Not automatic: rebalancing existing skew, splitting a key range, draining a
  shard, or placing shards on another host.

### 4.2.2 Catalog version history and rollback (T1b)

A published catalog is never the only copy of its own metadata.

- **Retention.** Every publish of a *stable* catalog (`state: active`, no
  `migration` journal, `repair_required: false`) is retained as a snapshot in
  `<database-root>/<collection>/catalog-history/`, with the SHA-256 of the
  exact file bytes and the operation label that produced it (`create`,
  `add-shard`, `rollback`, `reindex`, `metadata`, `restore-shard`, `repair`,
  `rollback-from-vN`). `catalog-history/index.json` lists them atomically.
  The history is **bounded to `CATALOG_HISTORY_LIMIT` = 8 snapshots**: the
  oldest entry and its file are deleted as soon as a newer snapshot is
  recorded, so the directory cannot grow without limit. Intermediate reshard
  journal versions (`building` + `migration`) are never retained: they are not
  a state a reader may be sent back to.
- **Snapshot identity.** A snapshot is identified by its checksum, not by its
  version number alone, because a publisher can republish a catalog from a
  stale in-memory version (the index-metadata path does). Rollback to an
  explicit version therefore picks the newest retained snapshot with that
  version.
- **Rollback.** `nonodb-cli catalog-rollback <data-root> <collection>
  [--version N]` (core: `shard::catalog_rollback`) republishes the topology and
  definitions of a retained snapshot. `--version` defaults to the newest
  retained version older than the current one (one step back). Before anything
  is written the target is validated: recorded SHA-256, JSON parse, snapshot
  version/name, `schema` ≤ the supported schema, `active` state with no journal,
  identical `collection`, `profile`, shard key and native time-series mode,
  every recorded shard directory present (`validate` reports missing shards and
  routing-topology mismatches), and each shard's physical kind (columnar vs
  time-series) recheckable through a read-only open. TTL, history depth and
  columnar settings are **not** compared: they converge from the restored
  catalog on the next open, so a wrong write profile is a legitimate rollback
  target.
- **Typed refusals.** `catalog_open` (the catalog lock is held — the daemon is
  running), `catalog_version_unknown` (not retained; the message lists the
  retained versions), `catalog_snapshot_corrupt` (`checksum_mismatch`,
  `unreadable`, `invalid_json`, `identity_mismatch`),
  `catalog_version_incompatible` (`not_older_than_current`, `unsupported_schema`,
  `not_active`, `name_mismatch`, `collection_mismatch`, `profile_mismatch`,
  `timeseries_mismatch`, `shard_key_mismatch`, `no_shards`, `shard_layout`,
  `missing_shard`, `unreadable_shard`, `shard_profile_mismatch`), and
  `catalog_busy` while a reshard journal exists. A refusal leaves `catalog.json`
  and every shard file untouched.
- **No shard data is rewritten.** Rollback writes `catalog.json` and the history
  files only; it reports `shard_files_written: 0`. Shard directories that the
  snapshot does not reference (`shard-add` leftovers) are reported as
  `orphan_shards` with their cached row counts and are **never deleted**: the
  documents an add-shard moved there must be moved back with
  `nonodb-cli shard-rollback`, which is a data operation. Shard-local index
  structures created after the target snapshot likewise stay on disk; use
  `drop_index` to remove them. The catalog is metadata truth, so after a rollback
  `index_status` reports the snapshot's index list.
- **Version never goes backwards.** The restored topology is published under a
  **fresh** version (`current + 1`), not under the old number. A `catalog.json`
  whose version is behind the `META_DB` registry is refused by the daemon as
  `registry_mismatch` (§4.4), so a byte-identical restore of the old file would
  make the collection unopenable. The restored *content* is the snapshot's; the
  version is new. `catalog_history` keeps a `last_rollback` marker
  (`from_version`, `to_version`, `restored_from_version`, checksum) for audit.
- **Offline-exclusive CLI.** Rollback takes the catalog lock for the whole
  operation, exactly like the CLI `shard-add`/`shard-restore`. A running daemon
  holds it while the shards are open, so the CLI command must be run with the
  daemon stopped (or before it starts). Automatic growth uses the same core
  machinery from inside the daemon and publishes through the same journal.
- **Inspection.** `nonodb-cli catalog-history <data-root> <collection> --json`
  reads `catalog.json` plus the history index only; no shard environment is
  opened.
- **Not carried by backups.** `backup`/`restore` copy the catalog and the shard
  directories listed in the manifest, not `catalog-history/`; a restored
  collection starts a new history (its restored catalog is recorded as the next
  snapshot on the next publish).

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
| `catalog.json` version > LMDB version | reconcile the `META_DB` registry from `catalog.json` (catalog version, routing epoch, shard list) at database open; the JSON catalog stays the routing source of truth |
| `catalog.json` version < LMDB version | `registry_mismatch` (typed): the topology went backwards; never guess and never serve either copy |
| `catalog.json` version == LMDB version, different routing epoch or shard count | `registry_mismatch` (typed): the two copies disagree about routing at the same version |
| `catalog.json` present, no `META_DB` registration | leave untouched (`skipped`): uncommitted create or operator-assisted import; a retried create removes it |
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
     "written": [
       {"shard": 0, "ids": ["a1", "a2"], "rows": 2},
       {"shard": 1, "ids": [], "rows": 40},
       {"shard": 3, "ids": [], "rows": 80}
     ],
     "failed_shards": [{"shard": 2, "code": "unavailable_shard", "message": "..."}],
     "retry_safe": true,
     "retry_hint": "resend with the same request_id; committed shards are skipped"
   }
}}
```

Semantics:

- `written` is the per-shard reconciliation report: for `insert_many` it names
  the durable `_id`s of each committed shard in the caller's input order, and
  always reports `rows` (`ids.len()` for inserts, the changed row count for
  `update`/`delete` multi). `committed_shards` remains for clients that only
  need the shard numbers, and both lists are ascending by shard.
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
| `cross_shard` | 400 | no | the request asks for cross-shard semantics that are not implemented on a multi-shard catalog: `multi=false` update/delete or non-exact `findAndModify` without an exact `_id` | `{operation, reason}` |
| `resource_exhausted` | 422 | yes, backoff | memory budget, per-shard queue bound, open-shard cap, fan-out cap | `{operation, requested_bytes, used_bytes, limit_bytes}` (mirrors core `Error::ResourceExhausted`) |
| `partial_commit` | 200 with `ok:false` (see §6.3) | yes, only with `request_id` | ≥1 shard committed and ≥1 failed | `{operation, catalog_version, committed_shards, written, failed_shards, retry_safe, retry_hint}` |
| `unavailable_shard` | 503 | yes, backoff | routed shard env missing, failed, or not openable | `{shard, shard_count, catalog_version, health}` |
| `unsupported_operation` | 400 | no | the op has no sharded semantics, or the request shape cannot be routed (a cross-shard `write_batch`, `multi=false` update/delete without `_id`, a non-`_id` unique index, a cross-database `$out`/`$merge`); the complete list is in §6.5 | `{operation, group, reason, owner, alternatives[]}` |
| `catalog_busy` | 409 | yes, short | publish/drop in progress while a conflicting catalog mutation is requested | `{catalog_version, state}` |
| `catalog_stale` | 409 | yes, after refresh | cursor/pagination token from an older catalog version | `{token_version, catalog_version}` |
| `shard_limit` | 507 | no | shards > `NONODB_SHARD_MAX_COUNT`, or open-env cap permanently exceeded | `{requested, limit}` |
| `collection_exists` | 409 | no | `create_collection` on an existing name | `{coll, sharded}` |
| `invalid_collection_profile` | 400 | no | `sharded` combined with `standard`, or `timeseries` without `timeseries` settings | `{profile, sharded}` |

Existing codes are unchanged (`invalid_query`, `duplicate_key`, `not_found`,
`timeout`, `storage`, `io`, `result_too_large`, …). New codes are strictly
additive; clients must dispatch on `code`, never on `message`.

### 6.2 Core → API mapping

`impl From<nonodb_core::Error> for ApiError` (`protocol.rs:1786`) maps the core
variants to their stable public code from `nonodb_core::Error::code()`, and the
`details` block is built per variant:

| Core variant | API code | `details` |
| --- | --- | --- |
| `Error::CrossShard(_)` | `cross_shard` | `{operation, reason}` |
| `Error::ResourceExhausted { .. }` | `resource_exhausted` | `{operation, requested_bytes, used_bytes, limit_bytes}` |
| `Error::ShardedUnsupported { .. }` | `unsupported_operation` | `{operation, group: "sharded", reason, alternatives}` |
| `Error::UnsupportedOperation { .. }` | `unsupported_operation` | `{operation, group, reason, alternatives}` |
| `Error::CatalogBusy { .. }` | `catalog_busy` | `{name, catalog_version, state}` |
| `Error::UnavailableShard { .. }` | `unavailable_shard` | `{shard, shard_count, catalog_version, health}` |
| `Error::PartialCommit { .. }` | `partial_commit` | `{operation, catalog_version, committed_shards, written, failed_shards, retry_safe, retry_hint}` |

The match is exhaustive over the current `Error` enum and must stay that way:
never add a wildcard `_ => "internal"` arm for these variants, because their
codes are public contract.

`ApiError` carries the optional `details` field, serialized only when present:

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

### 6.5 Supported and refused surface

An operation that has no sharded semantics is never silently served from the
main store. It returns `unsupported_operation` with the prefix:

```text
sharded: <function> not supported (<reason>)
```

`details` carries `operation`, `group`, `reason`, `owner`, `alternatives`,
`catalog_version`, `shard_count` and `shard_key`. The refusal list is **not**
prose: `nonodb-daemon/src/sharding.rs` holds `SHARDED_UNSUPPORTED_OPS` (1 op
today, `prune_stream`)
and `SHARDED_SUPPORTED_OPS` (the served set), `preflight_request` enforces them
before a shard is opened, and `/v1/capabilities`
(`features.sharding.operations`) is generated from the same tables — a
capability flag cannot disagree with the guard. A unit test asserts that the two
tables, `unsupported_for_op` and the capability payload cannot drift apart,
and that every op a task wires is listed.

| Surface | Sharded behavior |
| --- | --- |
| `insert`, `insert_many`, `update`, `delete`, `find_and_modify`, `lookup`, `explain_lookup`, `count`, `find`, `find_one`, `explain` | supported — point-routed on an exact `_id`, otherwise bounded scatter-gather with a deterministic merge (§2.2) |
| `batch` (read batch) | supported — every entry is routed through the sharded dispatch |
| `cursor_find`, `get_more`, `close_cursor`, `cursor_aggregate` | supported — `_id`-ordered keyset pages plus `shard_positions` in the resume token; `cursor_aggregate` accepts only row-local stages |
| `write_batch` | supported when the whole batch fits one shard: a one-shard catalog accepts multi-operation batches, a multi-shard catalog only a single `insert`/`insert_many` confined to one shard; any other shape is refused (`multi_write`) |
| `update`/`delete` with `multi=false` and no exact `_id` | refused on multi-shard catalogs (`unsupported_operation`, reason names the shape); one-shard catalogs delete/update the first match only; `multi=true` fans out per shard with `partial_commit`; `upsert` without an exact `_id` generates an id first (BSON ObjectId on the wire, UUID string over HTTP) and routes it to that id's shard |
| `create_index*`, `drop_index`, `list_indexes`, `index_status`, `reindex` | supported — fan-out to every shard, catalog republished, per-shard drift reported |
| `describe_collection` | not wired for sharded collections — use `list_indexes`/`index_status`. The core helper exists, but the daemon dispatch does not (the request reads the root single-store path) |
| automatic indexes (`NONODB_AUTO_INDEX`) | supported for sharded logical collections — a successful sharded read is recorded at dispatch before the response returns (failed, unsupported and write requests are not recorded; sharded vault collections are excluded); readiness uses the total count across shards and the per-shard index intersection; creation and TTL eviction fan out through `create_index`/`drop_index` so every reachable shard is updated and the catalog `indexes` metadata is republished; a failed shard copy, including a failed rollback of copies created by that call, is reported as a typed error and retried. Only non-unique secondary indexes are created |
| text / fuzzy / vector / search indexes and `search`, `search_all`, `fuzzy`, `vector_search`, `hybrid_search` | supported — per-shard index, global merge by score/distance with `_id` tie-break |
| `aggregate` | supported — mergeable `$group` path, streaming plan for blocking stages, measured bounded fallback for `$lookup`/`$unionWith`/`$graphLookup`/`$densify`/`$fill`/`$timeBucketGapfill` |
| `$group` accumulators (`$sum`, `$avg`, `$min`, `$max`, `$count`, `$first`, `$last`, `$push`, `$addToSet`, `$addToSetUnordered`, `$percentile`, `$median`, `$stdDevPop`, `$stdDevSamp`, `$histogram`, `$counterAgg`, `$gaugeAgg`, `$vwap`, `$corr`, `$covariance`, `$regression`) | supported by partial state per shard merged in global `_id` order (T9e) |
| `$push` / `$addToSet` / `$addToSetUnordered` merge cost | exact `(id, value)` envelope per input value, capped by `NONODB_SHARD_GROUP_MAX_VALUES` (default: aggregate doc budget); over the cap the merge returns a typed `resource_exhausted`, never a truncated array |
| `$out`/`$merge` terminal stage | supported per shard (not atomic across shards); a cross-database target is refused |
| `sql`, `explain_sql` | supported with the routing/merge contract in §2.2 |
| graph operations (`get_graph`, `traverse`, `shortest_path`, `all_shortest_paths`, `graph_match`, `graph_algorithm`, `neighbors`, `cypher`, graph jobs) | supported — per-shard execution unioned and deduplicated; a traversal never crosses shards |
| streams (`create_stream`, consumer-group ops, `stream_stats`, `stream_dead`, `drop_stream*`) | supported — definition, offset counter and leases are pinned root metadata, `_seq` is indexed on every shard |
| `watch` | supported: non-live document watch by default; with automatic events enabled it is rewritten to logical `_events` + `payload.coll` scope; `live` mode served from the same outbox rewrite; group mode tails the pinned global `_seq` |
| `prune_stream` | refused (`sharded_stream_prune_not_wired`) |
| `set_collection_events`, `get_collection_events` | supported; the catalog value is applied to every shard, and shard writes stage events atomically per shard (at-least-once to logical `_events`) |
| `create_subscription`, `renew_subscription`, `delete_subscription`, `list_subscriptions` | supported via logical rule store; evaluation happens in the external subscription worker, never in the writer |
| Mongo wire | sharded collections are served over the wire (`find`/`getMore`/`killCursors`, `insert`, `update`, `delete`, `findAndModify`, `count`, `distinct`, `aggregate`, `createIndexes`/`listIndexes`/`dropIndexes`, `create`/`drop`, `listCollections`, `listDatabases`, `dbStats`, `collStats`); `explain` on a sharded collection is refused |
| backup / restore / replication / PITR | supported per shard: a backup captures every shard and verifies per-shard count + checksum, `shard-restore` restores one shard, and `capabilities.backup_includes_shards` is `true`. The logical catalog metadata reports `replication_catalog_metadata: false` |
| `database_stats` | supported — `collections` covers root environments only; the embedded `quota.usage` sums every shard |
| `get_quota`, `set_quota` | supported — usage sums every shard of every sharded collection |
| `sync` | supported — fsyncs the root environment only; shard durability comes from each shard transaction's own commit |
| `map_info`, `resize_map` | supported — per-shard arrays, exact totals and headroom warnings; `resize_map` grows the root and every shard map |

TTL, timeseries/columnar settings, `write_profile`, `retain_timeseries`,
`index_status`, `shard_stats` and `sharding_capability` are supported through
the catalog and every shard.

Vault collections are served by their own dispatch (§2.1 rule 3, `ShardedVault`),
not by the generic rows above. The sharded vault surface is deliberately smaller
than the single-store one: `insert`, `insert_many`, `find`, `find_one`, `count`,
`update`, `delete`, `find_and_modify`, `rotate_vault_key` and `create_indexes`
are served; `aggregate`/`explain`, `history`/`get_version`, `lookup`,
`explain_lookup`, `batch`/`write_batch`, TTL settings, streams, graph and every
search operation return `unsupported_encrypted_operation`
(message `sharded vault: <op> is not supported for a vault collection`)
instead of falling back to a plaintext or per-shard path. `add_shard` (resharding) is
refused for a vault collection because the copy would need every tenant key.
`_id` is routed by `hash(_id)`, so `_id` stays globally unique: the same `_id`
written by another tenant lands on the same shard and fails `duplicate_key`.
The clear-field filter, `bidx` equality and tenant-injection rules are exactly
`docs/vault.md`.

---

## 7. Operation matrix and its enforcement

The supported/refused decision has exactly one owner: the two tables in
`nonodb-daemon/src/sharding.rs`.

| Table | Meaning |
| --- | --- |
| `SHARDED_SUPPORTED_OPS` | the operations the sharded dispatch serves today, with the capability group each one belongs to |
| `SHARDED_UNSUPPORTED_OPS` | the operations that are refused, each with `group`, `reason` and the owning task |

Enforcement has three parts, and all three read the same tables:

1. `preflight_request` runs before any shard environment is opened, so a
   refusal costs zero shard I/O and can never leave a partial write behind.
2. `try_execute` serves the supported set; anything it does not answer falls
   through to the standard path only when no sharded collection is involved.
3. `/v1/capabilities` → `features.sharding.operations` is generated from the
   tables, so a client or the GUI never has to hard-code which control is live,
   and a disabled control always names its blocker.

Rules that hold for every row, and are the part of P0-9 that must never
regress:

- An operation with no sharded semantics returns `unsupported_operation` with
  `group`, `reason`, `owner` and the catalog version. Never an empty result,
  never a panic, never a silent read of the root environment.
- Request-shape refusals (a cross-shard `write_batch`, `multi=false`
  update/delete without `_id`, an `upsert` without an exact `_id`, a non-`_id`
  unique index, a cross-database `$out`/`$merge`) carry the same typed error
  and the same `details` block as an operation-level refusal.
- Anything served must state its merge rule (§2.2) or its bounded fallback
  (aggregate) — a per-shard concatenation is never presented as a global
  answer.

What was once listed here as out of scope is now implemented and tested:
scatter `find` with and without a global sort, `explain`, cursors with resume
tokens, index fan-out (including text/fuzzy/vector/search and `reindex`),
mergeable and streaming aggregates, SQL, events-adjacent surface where it is
safe (streams with a pinned `_seq`), TTL fan-out, per-shard quota accounting,
backup/restore/replication of shards, `resize_map` on shards and `batch` reads.

The only operation-table refusal is `prune_stream`. Sharded subscriptions are
served by the pinned logical rule store and evaluated by the external
subscription worker; they are not refused. `watch` (including `live` mode) is served through automatic
events; request-shape guards such as a cross-shard
`write_batch` are also separate from the operation table.

Three parts of this document are still ahead of the code and are tracked
outside this pass. §5 (write topology) and §8 (files/deployment order) describe
a per-shard writer-thread design; the shipped path executes sharded writes per
shard through each shard's own `Store::write_txn` inside the request thread.
§9's D6 (writer topology) and D9 (`sync` covering every shard) are the
recommendations that follow from §5 and are **not** implemented — the `sync`
row in §6.5 states the shipped behaviour. Vault + sharded is served (§2.1 rule 3,
§6.5) with the reduced surface listed there; the per-field contract itself is
`docs/vault.md`.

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
| `nonodb-daemon/src/wal.rs`, `snapshot`, `replicator` | sharded coverage is implemented per shard: snapshot catalogs each shard, replication keeps one ordered log per shard, PITR snapshots/archives/replays every shard, and restore refuses a missing or inconsistent shard. The logical catalog still reports `replication_catalog_metadata: false` |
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
13. (landed in later passes) events/watch/webhooks, streams, graph, backup, PITR and per-shard replication coverage, plus automatic and manual resharding.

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
| D4 | Default for cross-shard writes | (a) always reject; (b) allow with a typed partial report; (c) allow with an explicit `allow_partial: true` | **(b)**, implemented: `insert_many` and `multi=true` `update`/`delete` fan out and return `ok:false` + `partial_commit` with committed/failed shards when only some commit; `write_batch`/`$out` never span shards. There is no `allow_partial` opt-in. |
| D5 | `request_id` | (a) optional; (b) required for multi-shard writes | **(b)** for `insert_many`/cross-shard paths once idempotency ships, with a compatibility window returning `retry_safe: false` when absent. |
| D6 | Writer topology | (a) coordinator thread + per-shard threads; (b) thread pool; (c) async tasks | **(a)** for P0 (bounded, simple, matches LMDB's one-writer-per-env rule); revisit a pool only if thread count becomes a problem at `shards=64`. |
| D7 | Shard-count immutability | (a) immutable per collection; (b) mutable with a routing epoch | **(a)** now, with `routing_epoch` in the catalog schema from day one so (b) is possible later without a format break. `ShardKey::Suffix` fallback must be removed in daemon mode. |
| D8 | Quota and `database_stats` for shards | (a) exclude shard bytes; (b) sum `map_used_bytes`; (c) enforce quota per shard | **(b)** for P0 reporting; (c) is a separate decision because a logical collection's quota should not be tripped by an individual shard's map size. |
| D9 | `sync` semantics | (a) database env only; (b) database + all open shards; (c) database + all shards, opening closed ones | **(b)**. (c) can turn a cheap call into an O(N) env open. |
| D10 | Events/watch for sharded | (a) per-shard `_events` + daemon merge; (b) router re-emits into database `_events`; (c) unsupported | **(b)**, implemented: each shard stages the event in its LMDB transaction, the daemon drains it into the logical root `_events` at-least-once/idempotent by event `_id`, and `watch`/webhooks consume that logical outbox. `live` watch is served from the same outbox (cursor pinned at stream start; see the `watch` row). Sharded subscription rules are pinned logical metadata in the root store (not per-shard state); the external subscription worker evaluates them through the normal logical-collection API, and the writer never evaluates a rule. |
| D11 | Replication / WAL / PITR / backup coverage | (a) out of scope with explicit refusal; (b) per-shard WAL and backup coverage | **(b)**, implemented: backup captures every shard with per-shard count/hash verification, replication keeps one ordered log per shard with per-shard ACKs, and `shard-replication` snapshots/archives/replays PITR for every shard at one planned head. A missing or inconsistent shard is a typed refusal, not a claimed logical coverage. |
| D12 | `batch` reads on sharded | (a) reject the entry; (b) route each entry through the sharded dispatch | **(b)**, implemented: a batch entry is served with its normal sharded semantics and only `watch`/`database_stats`/quota stay refused inside a batch. The batch's single root `RoTxn` is not the read snapshot for a sharded entry. |
| D13 | Mixed-version reads | (a) pin one catalog version per request; (b) allow per-shard versions and report them | **(a)** for point ops; (b) only for long scans, with `catalog_version` per shard in the result. |
| D14 | `max_time_ms` for fan-out | (a) per-shard budget; (b) shared deadline | **(b)**, plus a per-shard hard cap, otherwise N shards multiply the worst case by N. |
| D15 | Partial-commit transport | (a) HTTP 200 + `ok`; (b) HTTP 207 | **(a)**: proxies and the existing client treat non-200 as transport failure. |
| D16 | Where `ShardPool` lives | (a) `DatabaseRuntime`; (b) global registry | **(a)**: env lifetime must be tied to database eviction, and cache/metrics are already per database. |

---

## 10. Observability contract

Sharded execution is observable through three surfaces, all derived from the
same catalog and per-shard handles:

1. `GET /metrics` — a sharded `collection_metrics` entry adds `routing`,
   `shard_details`, `requests`, `reindex`, `index_builds` and `guards`.
2. `GET /metrics/prometheus` — one series per `{database, collection, shard}`:
   `nonodb_shard_rows`, `nonodb_shard_buckets`, `nonodb_shard_data_bytes`,
   `nonodb_shard_id_bytes`, `nonodb_shard_open_bytes`,
   `nonodb_shard_sealed_bytes`, `nonodb_shard_indexes`,
   `nonodb_shard_catalog_version`, `nonodb_shard_requests_total`,
   `nonodb_shard_errors_total`, `nonodb_shard_slow_queries_total` and
   `nonodb_shard_duration_ns_total`.
3. `explain` / `explain_lookup` / `explain` of an aggregation — the existing
   plan keys stay unchanged and a stable `sharding_metadata` block is added:
   `routing` (`shard_key`, `shard_count`, `catalog_version`, `state`,
   `write_profile`, `health`), `shards` (per-shard rows, buckets, byte counts
   and index names) and `requests` (per-shard requests, errors, slow queries
   and duration).

Counters are keyed by the physical shard id inside one logical collection
handle, never by a process-global operation name. `NONODB_SHARD_SLOW_MS`
(default `100`) controls the slow-query threshold. Memory pressure and reserved
bytes are exported as `nonodb_memory_*` gauges and appear under `guards`; no
separate metrics server is added. Sidecar/index build state comes from
`index_builds` and `reindex` (the existing resumable marker), so a partial
reindex remains a typed error plus a resumable per-shard row.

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
