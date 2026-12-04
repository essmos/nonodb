# Columnar sharding and large-collection plan

## Context

The 10M columnar baseline is accepted. A single 100M columnar collection was
started to measure scaling, but the import was stopped at 30M after throughput
fell from roughly 11k docs/s to roughly 1.1k docs/s. At 30M the process had
written about 12 GB and was still healthy; the problem is architectural, not a
crash:

- every `_id` is checked and guarded independently,
- guard and locator keys are hash-distributed across the LMDB B-tree,
- one LMDB environment has one writer,
- raw staging buckets still need a later seal/compact,
- a full 100M compact is expected to exceed the current memory budget.

Standard import is faster at 10M (534 s vs roughly 1497 s for columnar) but
uses about 20.55 GB for 10M documents, so a 100M standard fixture would not fit
alongside the columnar fixture on the current disk.

Sharding is the intended direction for large collections. This plan defines the
minimum architecture needed to call the result a single logical collection, not
just a directory of independent collections.

## Goals

- Support a logical collection whose data is split over independent columnar
  shards.
- Keep point operations by `_id` routed to exactly one shard.
- Provide explicit semantics for cross-shard reads and writes.
- Make bulk import of 100M+ practical through partitioning, trusted append-only
  loading, deferred locator construction, and deferred maintenance.
- Keep per-shard ACID transactions and bounded memory.
- Preserve the standard profile as the default and do not change existing
  single-collection behavior.

## Non-goals for the first delivery

- Transparent distributed transactions across shards.
- Automatic resharding without an operator.
- Cross-shard graph traversal.
- Global secondary indexes that are not backed by the shard key.
- Petabyte-scale multi-node orchestration.

## Design

### Physical layout

A logical collection owns N physical shards. Each shard is a separate LMDB
environment/directory with its own columnar collection:

```text
data/
  catalog/
    data.mdb
  docs/
    shard-0000/data.mdb
    shard-0001/data.mdb
    ...
```

Separate environments are required for independent write transactions and
parallel import. Multiple database names inside one LMDB environment would
still serialize on one writer.

### Catalog

Add a small catalog database (separate environment or a dedicated database in
the store metadata) containing:

```text
logical collection name
profile/settings
shard key expression (default: hash(_id))
shard count
target shard size (documents and bytes)
catalog version
shards: [
  id, path, collection name, key range/hash range,
  state: building | active | draining | failed,
  rows, bytes, last_catalog_update
]
```

Catalog updates are versioned. Publishing a newly imported shard set writes a
new catalog version; readers continue on the old version until the new version
is complete. A failed import leaves the old version active.

**Implementation status (P0-1 / P0-4):** the versioned catalog and its
metadata-only reader are implemented in `nonodb-core` as schema 2 — see
[`docs/sharding-catalog-v2.md`](sharding-catalog-v2.md) for the field list, the
`META_DB` keys (`collection:<name>:sharded`, `collection:<name>:state`), the
health states and the recovery matrix. `catalog.json` remains the offline
format; the LMDB metadata is the source of truth. Staging/publish, the daemon
facade and the writer pool are still open.

### Shard routing

Default shard key is the canonical `_id`:

```text
shard_id = stable_hash(_id) % shard_count
```

This guarantees:

- the same `_id` always maps to one shard,
- point reads and duplicate checks are local,
- no global unique index is required for `_id`.

Optional user-defined shard keys (tenant, region, time range) are a later
extension. They require explicit handling of hot shards and global uniqueness.

### API surface

Phase 1 introduces an explicit `ShardedCollection` API rather than silently
changing `Collection`:

```rust
let docs = store.create_sharded_collection(
    "docs",
    ShardOptions {
        shards: 10,
        target_docs_per_shard: Some(10_000_000),
        key: ShardKey::IdHash,
        settings: ColumnarSettings::default(),
    },
)?;

docs.insert_one(doc)?;
docs.find_by_key(id)?;             // routed to one shard
docs.count(&json!({}))?;           // sum of shard counts
docs.find(&query)?;                // routed or scatter-gather
docs.insert_many(&docs)?;          // partitioned per shard
```

A later compatibility layer can expose the same logical collection through the
existing `Collection` facade, but the first implementation should make
sharding visible in types so cross-shard costs are explicit.

### Read semantics

- Query carrying the shard key: route to one shard.
- Query without shard key: scatter to all active shards.
- `count`: sum per-shard counts.
- `find` with `limit`/`skip`: obtain bounded per-shard candidates, merge, then
  apply global limit.
- Sorted queries: per-shard TopK, then k-way merge.
- Pagination: opaque cursor containing `(sort_key, shard_id, _id)`; reject
  offset-based pagination for scatter-gather queries.
- `$group`/aggregate: plan must be shard-local and mergeable, or the request is
  rejected with a clear error.
- Text/fuzzy/vector search: per-shard index query, merge scores, then global
  TopK. Cross-shard score normalization must be documented.
- `$lookup`/graph traversal across shards: rejected in phase 1.

Read consistency across shards is snapshot-per-shard, not a global snapshot.
The API must return a catalog/shard version in the result metadata so callers
can detect mixed-version reads during maintenance.

### Write and transaction semantics

- A write whose `_id`/shard key maps to one shard uses one local ACID
  transaction.
- Cross-shard writes are rejected by default with
  `Error::CrossShardTransactionUnsupported`.
- Bulk writes are partitioned by shard and committed per shard. A manifest
  records which partitions completed.
- Optional cross-shard mutation mode may later use an outbox/saga. Two-phase
  commit is out of scope until shard-local semantics are stable.
- Unique `_id` checks remain local because routing is deterministic.
- TTL, history, and replication remain per shard; the catalog must expose their
  aggregate status.

### Bulk import for 100M+

Bulk import must not maintain the point-lookup structures in random order.
Proposed flow:

1. Create a staging shard set with a new catalog version.
2. Partition the input stream by `hash(_id) % N`; no global sort is needed if
   inputs are streamed directly to per-shard writers.
3. For trusted input, skip per-`_id` duplicate probes. This is opt-in and is
   allowed only for an empty staging shard set.
4. Write raw/open buckets sequentially. Do not insert guard/locator keys per
   document in random hash order.
5. After the data pass, build guard/locator keys in sorted `_id` order per
   shard. Sorted insertion gives the B-tree much better locality.
6. Seal all open buckets and compact each shard independently.
7. Record per-shard row counts, bytes, checksums, and completion in the import
   manifest.
8. Publish the new catalog version atomically.

A failed import leaves the previous catalog version active and the staging
shards available for inspection or cleanup.

### Maintenance

- `seal`, `compact`, `vacuum`, TTL sweeps, and index builds run per shard.
- Maintenance concurrency is capped by the global memory budget and by disk
  IOPS, not by the number of shards.
- A shard can be in `maintenance` state; readers continue using the previous
  catalog version or the sealed subset.
- Compact and index builds must call the existing memory budget checks.

### Backup, restore, replication

- Backup consists of the catalog snapshot plus every active shard.
- The manifest records catalog version and per-shard transaction IDs.
- Restore validates the manifest before publishing the catalog.
- Replication is per shard; catalog updates are replicated as metadata.
- Cross-shard PITR is only guaranteed to a common catalog version, not to a
  single global transaction ID.

### Split and rebalance (later)

Split a shard when it exceeds target bytes/documents:

1. mark destination shard `building`,
2. copy/route the upper hash or key range,
3. build locators and indexes on the destination,
4. verify counts/checksums,
5. publish a new catalog version,
6. drain and delete the source range.

Hot-shard detection uses per-shard write rate, bytes, and query rate. Automatic
splitting is a later phase; the catalog format must support it from day one.

## Phased delivery

### Phase 0: measurement spike (no production API)

- Build 10 shards of 10M from the existing generator.
- Import up to 4 shards in parallel with separate environments.
- Measure per-shard import time, RSS, disk, seal/compact time.
- Compare aggregate throughput with the stopped 30M single-collection run.
- Acceptance: 100M of data importable within the available disk and a bounded
  memory budget; no shard exceeds the 10M compact baseline by a large factor.

### Phase 1: catalog and explicit sharded collection

- Catalog schema, versioning, and recovery.
- `create_sharded_collection`, `ShardedCollection` type.
- Point insert/find/update/delete routing.
- Local duplicate checks and local ACID transactions.
- `count` and basic `find` scatter/merge.
- Acceptance tests: routing, duplicate rejection, restart recovery, catalog
  rollback after partial publish.

Status: catalog schema v2 (`ShardCatalog`, health, relative paths, legacy
schema-1 defaults) and the `META_DB` registry (`register_sharded`,
`sharded_catalog(_info)`, `sharded_names`, `set_sharded_state`,
`drop_sharded`) are done in core; `list_collections` metadata for sharded
entries is produced by `Store::collections_info()`. Staging/publish and the
daemon-side facade are not implemented yet (see
`docs/sharding-backend-contract.md` P0-2/P0-5).

### Phase 2: query semantics

- Global sorted TopK, cursor pagination, bounded `skip`.
- Mergeable aggregates; explicit errors for non-mergeable plans.
- Per-shard secondary/text/fuzzy/vector index scatter and merge.
- Memory-budget-aware parallel fan-out.
- Acceptance: deterministic result ordering, bounded memory, mixed-version
  detection, clear errors for unsupported cross-shard operations.

### Phase 3: trusted bulk import

- Streaming partitioner and per-shard writers.
- `trusted_unique` opt-in for empty staging shards.
- Deferred sorted locator build.
- Per-shard seal/compact and import manifest.
- Atomic catalog publish and cleanup.
- Acceptance: 100M import completes with bounded memory, resumable after
  failure, no duplicate or missing IDs, and measured throughput documented.

### Phase 4: maintenance and operations

- Per-shard backup/restore and catalog-consistent snapshots.
- Per-shard replication integration and failover state.
- Per-shard TTL/history/index maintenance.
- Metrics: shard rows/bytes, import lag, scatter fan-out, merge time, catalog
  version, per-shard memory and compaction pressure.

### Phase 5: rebalancing and multi-node

- Split/drain workflow.
- Catalog-aware routing across nodes.
- Shard placement and failure domains.
- Distributed query planning and backpressure.

## Test and acceptance matrix

- single-shard CRUD parity with unsharded columnar,
- duplicate `_id` maps to the same shard and is rejected,
- cross-shard write rejected by default,
- scatter `count`, sorted `limit`, cursor pagination,
- aggregate merge correctness against an unsharded reference,
- text/fuzzy/vector TopK merge correctness,
- restart during catalog publish leaves a consistent version,
- import failure leaves the old catalog active,
- import resume from manifest,
- memory budget rejects unsafe compact/find without OOM,
- 10x10M shard benchmark and a 100M logical-collection benchmark.

## Open decisions

1. Store catalog in a dedicated LMDB environment or in the existing store
   metadata database?
2. Should the first API be `ShardedCollection`, or should `Collection` gain an
   internal shard router immediately?
3. Is the default shard target 10M documents or a byte target (for example
   4-8 GB), with 10M only as a test fixture?
4. Are cross-shard transactions explicitly unsupported, or is an outbox/saga
   mode required in the first release?
5. Is global secondary-index support required, or are only shard-key-routed
   indexes supported initially?
