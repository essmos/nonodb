# Sharded collections

A sharded collection is **one logical collection spread over several LMDB
environments on the same daemon**. It is not a cluster and it is not a
replacement for replication: all shards live on one host, in one database
directory, and are served by one process.

Start here if you want to use sharding. The implementation contract for
maintainers is in [Sharding backend contract](internal/sharding-backend-contract.md);
it describes request flow, catalog versions and internal invariants and is not
required reading for users.

## How a collection is created

You do not choose a storage engine. New ordinary collections are **columnar**;
`profile: "standard"` is only a legacy alias that still creates columnar, and
there is no way to turn sharding off. The
default plan is **one shard**, and the daemon grows it automatically. An
optional `sharded` object on `create_collection` can set the initial `shards`,
`shard_key` or per-shard `map_size` (see
[HTTP API — Sharded create options](api.md#sharded-create-options)); without it
the daemon starts with one shard. A `sharded` object that omits `shards` uses
the daemon default of 10 shards, so send `"shards": 1` if you want an explicit
one-shard start. That option changes the starting topology, not the storage
engine or the automatic-growth contract.

The one-shard start keeps the full atomic surface (`write_batch`, upsert,
unique non-`_id` indexes). The daemon adds more shards automatically when the
collection exceeds the growth threshold (see
[Automatic growth](#automatic-growth)).

Once a collection has more than one shard, the rules below apply. With one
shard they do not: there is no cross-shard fan-out and no `partial_commit`.

## Create

Create a normal collection; do not ask for a storage profile:

```json
{"op":"create_collection","coll":"events"}
```

The daemon creates it as columnar with exactly one shard. A collection that has
more than one shard keeps `profile: "columnar"`; sharding is a separate axis.
The implicit create-on-write path (HTTP insert/upsert, MongoDB wire insert,
update, delete and findAndModify) creates the same one-shard catalog.

### System collections are pinned to the root store

The daemon-managed `_events`, `_webhooks`, `_webhook_deliveries` and `_jobs`
collections are the **standard-profile pinned-root exception**. They live in
the database root store as ordinary standard collections, not as columnar
catalogs: the event and webhook writers open `_events`/`_webhooks` through the
root handle directly, and the job queue and delivery table must keep one claim
range, one clock and one lease owner. They are still included in database
backups.

Enforcement differs by collection:

- `_jobs` and `_webhook_deliveries` are enforced. An explicit `sharded` create
  is refused with `unsupported_operation`, `reason: pinned_queue_collection`,
  and the implicit create-on-write path leaves them in the root store.
- `_events` and `_webhooks` are root-only **by convention**, not by a typed
  refusal: the daemon does not reject an explicit `sharded` create for those two
  names. The event and webhook writers still read and write the root collection
  and ignore a sharded catalog, and a sharded `_events` cannot back a stream
  (`sharded_events_stream_not_wired`). Do not create them with `sharded`.

### Automatic growth

The daemon's maintenance loop checks shard usage every
`NONODB_AUTO_SHARD_INTERVAL_SECS` (default 60) and adds **one shard at a time**
when a shard reaches the growth threshold. Defaults:

| Variable | Default | Meaning |
|---|---|---|
| `NONODB_AUTO_SHARD_GROW` | `1` | `0` disables automatic growth |
| `NONODB_AUTO_SHARD_TARGET_BYTES` | `8589934592` (8 GiB) | Logical target per shard |
| `NONODB_AUTO_SHARD_GROW_PERCENT` | `70` | Grow at this percentage **of the target**, not of the LMDB map |
| `NONODB_AUTO_SHARD_MIN_BYTES` | `1073741824` (1 GiB) | Never grow a collection below this total size |
| `NONODB_AUTO_SHARD_COOLDOWN_SECS` | `3600` | Minimum time between grows of the same collection |
| `NONODB_AUTO_SHARD_MAX_COUNT` | `16` | Hard shard cap; never exceeded |
| `NONODB_AUTO_SHARD_INTERVAL_SECS` | `60` | Maintenance check interval |

The decision uses sustained shard size (LMDB used bytes), not a single write
burst: it also requires the collection's total logical bytes to reach
`MIN_BYTES`. At `MAX_COUNT` growth stops and the capped counter is incremented;
an alert should fire. A failed grow leaves the durable reshard journal in place,
backs off, and the next tick resumes it. A restart also resumes any journal
before evaluating a new grow.

Writes to the growing collection return a retryable typed `catalog_busy`
while the grow drains in-flight writers, and no acknowledged write is lost.
Reads keep the old topology during the copy phase. The delete phase removes
source copies just before the atomic publish, so reads in that short window
also return `catalog_busy` instead of a partial answer; after the publish they
use the new topology. Only that one collection is affected.

Manual commands remain available for offline maintenance, a forced grow, or
recovery:

```bash
nonodb-cli shard-add <data-root> <collection>
nonodb-cli shard-resume <data-root> <collection>
nonodb-cli shard-rollback <data-root> <collection>
```

`shard-add` moves only documents whose hash falls into the new modulo boundary
and can be resumed or rolled back. It is still offline-exclusive when invoked
from the CLI; the daemon now runs the same machinery online from maintenance.
Automatic growth does **not** rebalance existing shard skew, move documents
between shards after a grow, split a single shard's key range, or place shards
on another host.

Check the layout:

```json
{"op":"list_collections","database":"app"}
```

The entry reports `sharded`, `shard_count`, `catalog_version` and a `health`
block. A missing `sharded` field on an old catalog means `false`.

## How reads and writes route

- Writes are routed by `hash(_id)`, so a document always lands on one shard.
  `_id` may be a string or an ObjectId: ObjectIds use a reserved internal key
  prefix, are distinct from any string id (including the same 24-hex text), and
  sort after strings in BSON order. Mixed string/ObjectId collections are
  allowed. A missing `_id` is generated before routing: a BSON ObjectId on the
  MongoDB wire path and a string UUID on the HTTP/core path; upserts without an
  exact `_id` follow the same generate-then-route rule.
- A read by exact `_id` (a bare `_id` equality) goes to one shard. `lookup`
  groups `_id` values by shard, and a leading `aggregate` `$match` on a single
  exact `_id` or `$in` over `_id` targets the owning shards. `find` with `$in`
  over `_id` is not routed specially; it scatters and filters per shard.
- `find` without an exact `_id` is scattered to every shard. With an explicit
  `sort` (for example `sort: [["_id", 1]]`) the bounded per-shard pages are
  k-way merged into one global sorted order, with BSON ordering (strings
  before ObjectIds). Without `sort`, results are concatenated in ascending
  shard-id order, which is deterministic but not a global `_id` order; cursor
  pages (`find_cursor`) force `_id` order and are globally resumable.
- On a multi-shard catalog, `multi=false` update/delete without an exact `_id`
  and non-exact `findAndModify` without `upsert` are refused with the typed
  cross-shard error; an exact `_id` combined with additional predicates still
  routes update/delete/findAndModify to that id's shard (the residual filter is
  evaluated there). A one-shard catalog keeps the single-store contract and
  applies `multi=false` without an exact `_id` to the first match. Upserts with
  an exact `_id` route to that shard, and upserts without one generate an id
  first and route to its shard.
- `count` is summed across shards.
- `aggregate` and `SQL` run per shard and merge where the operation allows it.
  MongoDB-style text indexes and `$text` are refused on a sharded collection
  (`sharded: <op> not supported (search)`); use the native search API or the
  supported `$search` aggregate stages instead.
- Secondary indexes are per shard. An index exists on every shard or the
  catalog reports drift.

Embedded core API: `Collection::insert_one` and `Collection::insert_many_txn`
return the internal LMDB key string. For string ids that equals the id; for
ObjectId ids it uses the reserved internal prefix, so convert it with
`nonodb_core::id::value_from_key` before exposing it (`{"$oid": ...}` for
ObjectIds). `ShardedCollection::insert_one`/`insert_many` and every HTTP/Mongo
client response already return the caller-visible value.

## Safety model

There is **no cross-shard atomicity**. If a fan-out write succeeds on some
shards and fails on another, the response is a typed `partial_commit` naming
`committed_shards` and `failed_shards`. It is never reported as one successful
atomic write.

If a shard is missing or cannot be opened, point operations on affected ids and
scans that need all shards fail with `unavailable_shard`. Metadata reads still
work. Restore the shard before retrying.

A unique index on `_id` is global because routing is deterministic. A unique
index on any other field is only per shard, so the daemon refuses it with
`global_unique`. Multi-operation `write_batch` shapes that cannot fit one shard,
and on multi-shard catalogs `multi=false` update/delete without an exact `_id`,
are refused rather than silently weakened.

## Events, watch and webhooks

`set_collection_events` / `get_collection_events` work on a sharded collection.
The setting lives in the sharded catalog (one authoritative value), is applied
to every shard, and survives reopen, backup/restore and an automatic grow. Each
routed write commits its event in the same shard LMDB transaction as the
document, so data and event are atomic **per shard**. The daemon then drains the
staged event into the database's logical `_events` collection at least once,
idempotent by the event `_id`, and only then acknowledges the shard-local copy.
There is no cross-shard transaction, so a multi-shard fan-out keeps its existing
per-shard `partial_commit` semantics.

- `insert`, `insert_many`, `update`, `delete`, `find_and_modify`, TTL expiry and
  SQL `INSERT`/`UPDATE`/`DELETE` emit exactly one event per changed document.
- `payload.coll` and `type` name the logical collection; filters, projections
  and before/after settings behave as on a single store.
- Polling `_events` by `_id` and `watch` (long-poll and `/v1/watch` stream) see
  sharded events. When the collection's event setting is enabled, `watch` on
  the sharded data collection is a view of its events; when it is disabled,
  non-live `watch` polls the collection's own documents in `_id` order, exactly
  like the single-store contract.
- `watch` with `mode: "live"` on a sharded collection works through the same
  streaming API: it is rewritten onto the logical `_events` outbox (document
  filter mapped to `payload.after`/`payload.before`, `ops` to event types,
  cursor pinned at the current outbox head) and keeps the live ready frame
  and `subscription.*` event shape. It auto-enables the permissive
  automatic-event config when events are disabled (so change events for the
  collection become visible in `_events`); an explicitly restrictive event
  config, and `once`/`projection`, are a typed refusal. A `count` condition
  is maintained per delivered event.
- Consumer-group `watch` over `_events` still works; drained events receive a
  `_seq` from the pinned root counter.
- A webhook rule on a sharded collection observes those events, bootstraps
  `count`/`sum`/`avg` thresholds across every shard once, and delivers through
  the pinned `_webhook_deliveries` with the existing retry/HMAC/dead-letter
  contract.
- Vault and native time-series caveats: automatic events are refused for a
  sharded vault collection; native time-series sharded collections emit TTL and
  SQL events through the same path but `find_and_modify` remains unsupported.
- `create_subscription`, `renew_subscription`, `delete_subscription` and
  `list_subscriptions` work on a sharded collection. The rule and lease live in
  the pinned logical store, not in a shard. Creating a rule enables the catalog
  event setting with complete before/after payloads, and a separate
  `workers/python` subscription worker evaluates it from the logical `_events`
  outbox. `count` and `aggregate` are ordinary logical-collection reads, so a
  global count or aggregation across shards works. The writer never evaluates
  the rule.

## Backup, restore and replication

Backups include the catalog and every shard. Restore validates the catalog and
shard directories before serving reads. Per-shard replication has its own
snapshot, WAL and promotion commands; see the
[sharding backend contract](internal/sharding-backend-contract.md) and
[Replication and cluster guide](replication-cluster-guide.md).

## Limits

- Single daemon, single host. Automatic growth adds one local shard at a time;
  it does not rebalance skew, drain a shard, split a key range, or place shards
  on another host. Manual `shard-add` remains the offline fallback.
- Automatic growth stops at `NONODB_AUTO_SHARD_MAX_COUNT` (default 16, hard
  cap within the catalog's `NONODB_SHARD_MAX_COUNT`).
- No cross-shard transactions.
- No global unique index except `_id` once a collection has more than one
  shard; on a one-shard collection a unique non-`_id` index is global.
- `write_batch` is limited to shapes that fit one shard; a one-shard catalog
  keeps the full atomic batch surface. A batch that would span shards or
  collections is refused with `cross_shard_atomicity_not_wired`.
- Automatic change events, `watch` and webhooks are wired (see below). Their
  consistency is **atomic per shard, at-least-once to the logical `_events`**,
  not one global data+event transaction.
- Automatic indexes are tracked on the logical sharded collection: successful
  sharded reads are recorded at dispatch, readiness uses the total count across
  shards and the per-shard index intersection, and creation/eviction fan out to
  every shard while republishing the catalog metadata. Failed, unsupported and
  write requests are not recorded, and sharded vault collections are excluded.
- Cross-collection graphs are supported on sharded collections: a
  `set_graph` on a one-shard columnar collection (the creation default) or on
  a multi-shard topology is served by a merged per-shard graph view, and the
  logical definition survives a restart. Synchronous and online
  (`"online":true`) `reindex_graph`, `graph_rebuild_status` and
  `cancel_graph_rebuild` work on both topologies, and the openCypher TCK runs
  on the sharded profile as a CI gate. A bind that mixes a sharded
  collection with a legacy unsharded (standard) collection is refused with a
  typed `unsupported_operation` (`sharded_graph_mixed_unsupported`). A graph
  read against a topology where a shard has no binding fails with a typed
  refusal instead of returning a partial answer; re-run `set_graph` to repair
  it. See [Graph traversal](graph.md#sharded-and-columnar-collections).
- Some vault and search operations are refused on sharded collections.

For the exact supported/refused operation matrix, error codes and internal
catalog rules, see [Sharding backend contract](internal/sharding-backend-contract.md).
