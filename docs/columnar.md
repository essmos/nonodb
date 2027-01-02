# Columnar shared collections

Columnar is the default storage for every new collection: `create_collection`
with no profile creates a columnar sharded catalog with exactly one shard
unless the request passes `sharded.shards`. Unlike
[time-series collections](timeseries.md), it is not
organized by time: documents are grouped into immutable buckets by `_id` hash,
and the profile keeps the full standard collection contract — atomic
`write_batch`, upsert, unique non-`_id` indexes, and transactions.

The storage engine is not a user choice: no path creates new standard storage,
and `standard` is accepted only as a legacy alias that creates columnar. The
public daemon API,
`nonodb-cli`, the GUI, and the MongoDB wire listener all create the one-shard
columnar default and grow it automatically; `profile: "columnar"` is still
accepted so older clients keep working, but it is never required.

## Standard is legacy

`standard` is a legacy storage profile. Existing standard collections remain
fully readable and writable, on the same API and with the same indexes, TTL,
history and search features. No public path creates a new one:

- `create_collection` without `profile` creates columnar.
- A legacy `"profile": "standard"` request is accepted as an alias and creates
  columnar; the response reports `"profile": "columnar"`.
- The MongoDB wire `create` command without options creates columnar.
- A write to a missing collection materialises columnar.

There is no in-place conversion. Use the offline
[`migrate-collection`](#migration-and-rollback) command to copy a legacy
standard collection into a new one-shard sharded columnar collection.

## When it fits

Columnar suits collections when:

- documents have a predictable set of fields;
- scans, aggregations, and large inserts dominate writes;
- storage footprint matters more than single-row insert latency;
- you still need standard indexes, TTL, history, search, graph, SQL, and
  transactions without a separate time-series data model.

Very sparse, heavily single-document-updated schemas that change on every
document are the weakest fit; `timeseries` fits when the natural bucket key is a
time window and a series/meta field. Both are still selectable as features; only
the storage engine itself is automatic.

## Sharded columnar collections

Every ordinary `create_collection` (no `vault`, no `timeseries`) creates a
columnar **sharded catalog**, not a plain single-store collection. The initial
shard count is one unless the request passes `sharded.shards` (see
[HTTP API — Sharded create options](api.md#sharded-create-options)); automatic
growth adds shards later. The response still reports `profile: "columnar"`;
sharding is an
internal storage choice and is reported only as `sharded`/`shard_count`.

A one-shard collection keeps the plain columnar contract: atomic
`write_batch`, upsert, unique non-`_id` indexes, transactions, TTL, history,
search, graph, SQL, aggregation, compaction and backup. Multi-operation
`write_batch` and upsert run in the shard's own LMDB transaction.

The daemon grows the collection **one shard at a time** when a shard reaches
`NONODB_AUTO_SHARD_GROW_PERCENT` of `NONODB_AUTO_SHARD_TARGET_BYTES` and the
collection holds at least `NONODB_AUTO_SHARD_MIN_BYTES` (defaults: 70% of
8 GiB, minimum 1 GiB). Growth is capped by `NONODB_AUTO_SHARD_MAX_COUNT`
(default 16) and rate-limited by `NONODB_AUTO_SHARD_COOLDOWN_SECS`
(default 3600). Each shard keeps the ordinary columnar contract, while the
coordinator merges reads and reports per-shard health.

Once the catalog has more than one shard, cross-shard atomicity is not
provided and a unique index on a field other than `_id` is refused
(`global_unique`). See [Sharding](sharding.md) for routing, automatic growth,
manual `shard-add`, backup, replication and the failure contract.

## Measured footprint

On the 1M-document fixture pair (`data/t37b-standard-1m` and
`data/t37b-columnar-1m`, same documents, compacted), the standard `data.mdb` is
**2,062,137,584 bytes** and the columnar `data.mdb` is **465,707,008 bytes**:
**4.43x less disk** for the columnar profile. This is a storage-footprint
measurement, not a latency claim; use the profile matrix above and
`docs/columnar-large-json.md` for the query-shape trade-offs.

## Creating a collection

```json
{
  "op": "create_collection",
  "coll": "events",
  "columnar": {
    "bucket_max_docs": 512,
    "bucket_max_bytes": 524288,
    "raw_row_threshold_bytes": 32768,
    "compression": "balanced"
  },
  "ttl_seconds": 86400
}
```

No `profile` is needed. All `columnar` settings are optional; the defaults are
512 rows per bucket, 512 KiB per bucket, 32 KiB adaptive raw threshold, and
`balanced` compression. Add `"profile": "columnar"` only if a client or script
already sends it.

| Setting | Meaning |
|---|---|
| `bucket_max_docs` | Row limit before the open bucket is sealed. |
| `bucket_max_bytes` | Byte soft limit for the open bucket. |
| `raw_row_threshold_bytes` | Encoded size at or above which a row uses the adaptive raw layout (`KEY_RAW_DOC`). Default `32768`; range `0..=1048576`; `0` disables the raw layout so new writes always use compact columns. |
| `compression` | `fast`, `balanced`, or `max` column codecs. |
| `storage` | `segment` (default, zstd blocks), `segment-lz4`, `segment-raw`, or `legacy` for bucket payloads in LMDB. |

Settings can be changed on a live collection. New writes use the new limits;
existing sealed buckets remain readable and are re-encoded by compaction.
Adaptive raw rows stay raw only while they meet the current
`raw_row_threshold_bytes`. When the threshold is `0` or larger than a raw row's
encoded size, compaction migrates that row into compact column
buckets/segments.

```json
{"op": "get_collection_columnar", "coll": "events"}
```

```json
{
  "ok": true,
  "result": {
    "coll": "events",
    "profile": "columnar",
    "columnar": {
      "bucket_max_docs": 512,
      "bucket_max_bytes": 524288,
      "raw_row_threshold_bytes": 32768,
      "compression": "balanced"
    },
    "stats": {
      "buckets": 4,
      "sealed_buckets": 3,
      "open_buckets": 1,
      "rows": 1700,
      "raw_bytes": 0,
      "raw_rows": 0
    }
  }
}
```

```json
{
  "op": "set_collection_columnar",
  "coll": "events",
  "settings": {"bucket_max_docs": 1024, "compression": "max",
               "raw_row_threshold_bytes": 0}
}
```

The daemon accepts either `settings` or `columnar` as the settings payload key,
matching the time-series aliases.

## Storage format

- Each bucket is an immutable ordered column set. Inserting or updating a row
  rewrites only the open bucket; sealed buckets never change in place.
- `_id` uses a deterministic hash locator plus a collision chain, so point
  reads, updates, and deletes do not scan a bucket.
- Updates append a small row overlay in the collection sub-database. Deletes
  append a tombstone. Sealing and compaction fold overlays into fresh buckets.
- Users choose `bucket_max_docs` and `bucket_max_bytes`; the hard format limit
  is 4 MiB per encoded bucket. A row that cannot fit is rejected without
  changing the collection.
- The on-disk magic is versioned (`NCB1`, format version 2). Version 2 uses
  32-row column blocks for cheaper point reads; version 1 remains readable and
  is upgraded by compaction. Readers reject unknown versions instead of
  guessing.

The shared column codec (`bucket_codec`) is the same codec used by time-series
buckets: dictionary, prefix/front coding, delta, delta-of-delta, XOR,
frame-of-reference, boolean bitmap, raw, and deflate paths selected per column.
Standard and columnar secondary index keys, and GeoJSON indexes on time-series
collections, use format 6: they end with a compact tagged `_id` suffix plus a
length trailer, and indexes without `include` store an empty value instead of
duplicating the id. Non-geo time-series inner indexes instead store posting
entries keyed by `[0x00, 0x00] ++ encoded value ++ 22-byte locator` with bitmap
values. Numeric keys use the variable-length prefix-free encoding shared with
standard collections. Older-format columnar indexes are ignored by the planner
and skipped by maintenance until reindexed with `reindex`; an explicit hint on
an old-format index returns an error instead of being ignored.

### Segment storage

New columnar collections default to `storage: "segment"`: sealed buckets live
in immutable `.seg` files, while open buckets, the id map, indexes, and the
segment registry stay in LMDB. `legacy` keeps sealed bucket payloads in LMDB;
existing collections keep their setting, and migration to segments is an
online, resumable per-collection operation.

A `.seg` file has a 128-byte header, a bucket directory sorted by `bucket_id`,
bucket bodies encoded by the same `bucket_codec`, and a footer. Buckets are
split into 32 KiB blocks (`none`, `zstd-1`, or `lz4`) with CRC32 per bucket and
per file; a 16-byte zone map stores per-bucket `min_ts`/`max_ts` and indexed key
bounds for pruning. Reads mmap hot files or use `pread` for cold data, and no
file is rewritten in place. Seal writes and fsyncs the data before committing
the LMDB registry, so a crash can leave an orphan file but never a registry
entry without its bucket; `seg gc` removes unreferenced files.

Operators can verify, repair, collect garbage, or compact one collection while
the daemon is stopped. `seg` accepts a database directory plus the logical
collection name and fans out over every shard when the collection is sharded:

```bash
nonodb-cli seg verify /var/lib/nonodb/default events
nonodb-cli seg repair /var/lib/nonodb/default events
nonodb-cli seg gc     /var/lib/nonodb/default events
nonodb-cli seg compact /var/lib/nonodb/default events
```

`verify` checks sizes, row counts, and CRCs; `repair` drops invalid registry
entries and re-verifies; `gc` removes files unreferenced by any collection in
the environment (files of other collections sharing `seg/` are never touched);
`compact` rewrites visible rows into fresh compact segment files (folding
update overlays and tombstones). `seg compact` leaves obsolete segment files in
place until `seg gc` removes them, because another reader may still hold an
older LMDB snapshot that names them; `nonodb-cli compact` performs the offline
shard compaction and GC in one pass.

## Documents and API parity

Columnar collections expose the same operations as `standard`:

- `insert`, `insert_many`, `update`, `upsert`, `find_and_modify`, `delete`;
- `find`, `find_one`, `count`, `lookup`, `explain`;
- `aggregate`, including `$match`, `$group`, `$sort`, `$unwind`, `$lookup`,
  `$facet`, `$unionWith`, `$out`, and `$merge`;
- SQL `SELECT`, `INSERT`, `UPDATE`, and `DELETE`;
- secondary, compound, unique, sparse, partial, include, geo, text, fuzzy, and
  vector indexes;
- document TTL, revision history, collection events, subscriptions, live
  watches, webhooks, and outbox streams;
- graph definitions and traversal;
- backup, restore, replication, compaction, and storage accounting.

Filters, projections, sorting, numeric comparison, BSON scalar handling, date
semantics, and error codes match `standard`. The acceptance suite is a
differential harness that runs the same operations against both profiles.

Point lookup by `_id` uses the locator. Unique-index lookup uses the index range
and then resolves the candidate through the locator. `explain` reports
`profile: "columnar"`, bucket counts, and `access: "bucket_scan"` for scans.

## Indexes

```json
{
  "op": "create_index",
  "coll": "events",
  "field": "user",
  "unique": false
}
```

Indexes are maintained on insert, update, delete, TTL expiry, replication, and
`$out`/`$merge`. Creating an index backfills from sealed and open buckets in a
transaction; a failed unique backfill rolls back the definition and all index
entries. Reindex rebuilds from visible documents.

## TTL, history, and events

`ttl_seconds` on collection creation, per-document `_ttl`, and date-field TTL
(`set_collection_ttl_after`) behave as in `standard`. Expired rows are hidden
at read time and removed by expiry passes with index, graph, search, and
optional history cleanup.

History (`set_collection_history`) records inserts, updates, and deletes.
Collection events and live watches fire for columnar writes in the same order
as standard writes.

## Backup, compaction, and replication

Backups use the normal online backup command. The copy includes `.seg` files
and the segment registry as well as the LMDB environment; sealed buckets and
overlays are consistent, and reopening the backup preserves all visible
documents, ids, indexes, TTL metadata, and history.

Use compaction after large update/delete batches, or to finalize a migration
whose batches landed in row-oriented staging buckets:

```json
{"op": "compact_collection", "coll": "events"}
```

`compact_collection` is an online request accepted by `/v1/exec` (and the
database-scoped `/v1/exec` route) and `nonodb-cli exec`. It works for both
default sharded columnar collections (one pass per shard) and legacy
single-environment columnar collections; it requires the `admin` scope on the
collection. Sharded native time-series and field-vault collections reject it
with typed unsupported errors instead of a generic query error. Compaction
rewrites visible rows into fresh sealed buckets or compact `.seg` files,
re-encodes raw/open staging buckets with the adaptive column codecs, folds
update overlays, and discards tombstones. It is serialized with foreground
writes on the affected shard and runs with the daemon's longer index-build
timeout. A sharded collection with a missing or failed shard returns the typed
shard error, including `partial_commit` when some shards already finished
(compaction is idempotent and leaves the catalog version unchanged). Obsolete
`.seg` files are left for GC so an older snapshot can still read them. The
grace clock starts when compaction retires the file (the retirement timestamp
is stored in LMDB in the same transaction as the registry swap), not at the
file's mtime; unknown orphans still fall back to mtime. Daemon maintenance
reclaims retired files after `NONODB_COLUMNAR_SEGMENT_GC_GRACE_SECS` (default
3600), and offline `nonodb-cli compact` reclaims them immediately.

### Migrating existing raw rows to compact columns

Lowering `raw_row_threshold_bytes` does not rewrite existing data by itself: it
only makes new writes use the new limit, and existing raw rows become migration
staging. To migrate an existing collection to compact columns, take a backup,
then set the threshold to `0` and compact:

```json
{
  "op": "set_collection_columnar",
  "coll": "events",
  "settings": {"raw_row_threshold_bytes": 0}
}
```

**Production recommendation: stop the daemon and use offline compaction**
(`nonodb-cli compact <data-dir> --db <database> --force`) rather than online
`compact_collection`. Offline compaction requires the daemon stopped, shrinks
`data.mdb` through LMDB's compacting copy, reclaims retired segment files
immediately, and performs no serving work. Online compaction writes through
LMDB COW, so `data.mdb` can temporarily grow, and its memory use depends on
collection size and the configured memory guard. The earlier 25,940-document
`openailogs` measurement peaked at ~1.175 GiB `RssAnon` against a ~1.232 GB
guard on a pre-rc.8 build without the allocator-trim watchdog. With the rc.8
memory fix and this branch, the same migration measured peak `RssAnon`
~181.6 MiB (185,912 kB; 301 samples at 100 ms), wall ~30.14 s, and no
`resource_exhausted`. Larger collections or tighter container limits can still
exceed the guard; if online compaction is unavoidable, monitor `RssAnon` and
keep container/memory-guard headroom.

After migration, verify before returning the collection to service:

- `get_collection_columnar` reports `raw_bytes` and `raw_rows` of `0`;
- `nonodb-cli seg verify <data-dir> <collection>` passes;
- restarted daemon counts, aggregate checksums, and per-ID document contents
  match the pre-migration values.

The insert path can write a batch as one raw staging bucket so append
throughput stays close to `standard`; `compact_collection`, automatic
maintenance, and `nonodb-cli compact` re-encode those buckets with the adaptive
column codecs. Setting `NONODB_COLUMNAR_COMPACT_BATCH=1` for an import process
uses the compact-on-seal path for batch writes instead of raw staging
(`NONODB_COLUMNAR_DEFER_SEAL=1` still forces raw buckets). Reads understand
both layouts, point lookups decode one row, and storage comparisons should be
made after compaction. Unsorted scans and order-independent `$group` stages
decode bucket blocks in parallel by default (`NONODB_SCAN_WORKERS` and
`NONODB_AGGREGATE_WORKERS`).

Automatic maintenance covers sharded columnar collections as well as root-store
columnar collections. The maintenance thread checks one collection per
`NONODB_COLUMNAR_MAINTENANCE_INTERVAL_SECS` tick (default 60) and runs at most
one compaction per tick, skipping when the foreground writer queue is busy or
a sharded collection cannot be opened. A sharded collection is eligible when
staging bytes are at least `NONODB_COLUMNAR_SHARDED_MIN_OPEN_BYTES` (default 1048576)
or at least 25% of its data bytes, or when pending dirty rows (tombstones plus
update overlays) reach `NONODB_COLUMNAR_SHARDED_MIN_DIRTY_ROWS` (default 1024)
or 10% of visible rows. Pinned adaptive raw bytes are those at or above the collection's current
`raw_row_threshold_bytes` (default `32768`): they stay in the raw layout by
design and do not keep a collection eligible every tick. Raw rows below the
current threshold, or every raw row when the threshold is `0`, are migration
staging and trigger one-shot compaction into compact buckets/segments; after
compaction no eligible raw bytes remain, so maintenance does not loop. Root-store
columnar collections use the same eligibility thresholds and cursor rotation. This finalizes migrated
collections without recompacting a large collection after every single small
update.

Replication carries collection creation with profile and settings, every
insert/update/delete, TTL changes, and `columnar_settings` operations. Replica
apply uses the same validation as the primary, including duplicate `_id`
rejection and unique-index conflicts.

## MongoDB wire

The `create` command accepts a `columnar` document. It is mutually exclusive
with `timeseries`:

```javascript
db.createCollection("events", {
  columnar: {
    bucketMaxDocs: 512,
    bucketMaxBytes: 524288,
    rawRowThresholdBytes: 32768,
    compression: "balanced"
  }
})
```

`listCollections` returns the settings under `options.columnar` with
`bucketMaxDocs`, `bucketMaxBytes`, `rawRowThresholdBytes`, and `compression`.
`rawRowThresholdBytes` accepts `0` (disable adaptive raw rows) and rejects
negative values or values above `1048576`. The HTTP/socket
`list_collections` response keeps the `collections` name list and adds
`collection_info` entries with `profile` and `columnar` settings. The GUI
collection settings panel reads this data together with
`get_collection_columnar` and shows live row/bucket/id-map/bucket-byte stats.
The JSON `/metrics` snapshot adds `columnar_collections` entries with rows,
open/sealed buckets, id-map entries, tombstone deletes, open/sealed/id-map
bytes, and adaptive raw bytes/rows; Prometheus exposes the same values as
`nonodb_columnar_*` gauges. `nonodb-cli inspect` reports the columnar profile,
bucket statistics, and adaptive raw bytes/rows for an offline database.

`raw_bytes` and `raw_rows` in `get_collection_columnar`/`stats` count adaptive
`KEY_RAW_DOC` sidecars only. Raw staging buckets (`KEY_BUCKET` with a raw write
header) and open rows are not included. Stats caches from older releases (`NS2`)
are rebuilt from a keyspace scan; a writable store persists an upgraded `NS3`
cache once after releasing its read transaction, so later reads use the cache.
Read-only inspection leaves the database untouched and rebuilds from the scan on
each call.

## Clients, CLI, and GUI

Clients never ask for a storage profile: a plain `create_collection` creates
the columnar default, and `vault`/`timeseries` are the only feature profiles.
Legacy `standard`/`columnar` values are accepted and send no profile.

Python:

```python
db.create_collection(
    "events",
    columnar={"bucket_max_docs": 512, "compression": "balanced"},
)
db.get_collection_columnar("events")
db.set_collection_columnar("events", {"compression": "max"})
```

Node.js:

```js
await db.createCollection("events", null, null, null, null, {
  bucket_max_docs: 512,
  compression: "balanced",
});
await db.getCollectionColumnar("events");
await db.setCollectionColumnar("events", { compression: "max" });
```

Rust:

```rust
db.create_collection_with_columnar(
    "events",
    serde_json::json!({"bucket_max_docs": 512, "compression": "balanced"}),
)?;
db.get_collection_columnar("events")?;
```

Go:

```go
err := client.CreateCollectionWithColumnar(ctx, "events", map[string]any{
    "bucket_max_docs": 512,
    "compression": "balanced",
}, nil)
settings, err := client.GetCollectionColumnar(ctx, "events")
```

CLI:

```bash
nonodb-cli create-collection events
nonodb-cli create-collection events \
  --bucket-max-docs 512 --bucket-max-bytes 524288 --compression balanced
nonodb-cli get-collection-columnar events
nonodb-cli set-collection-columnar events --compression max
```

The GUI New collection dialog has no storage profile selector: new collections
are columnar automatically. Existing columnar collections still show their
settings and live bucket statistics in the collection Settings panel.

## Migration and rollback

There is no in-place conversion between `standard` and `columnar`. The product
path is the offline CLI command, run with the daemon stopped:

```bash
nonodb-cli migrate-collection /var/lib/nonodb orders --verify
```

It reads the database directory (or one database under it with `--db`), creates
`orders_columnar` as a one-shard sharded columnar catalog, copies documents,
history, indexes, TTL and settings, and verifies count, checksum, index
definitions, history and TTL before reporting success. See
[Migrating data](migration.md#standard-to-columnar-migration) for the full
contract, `--dry-run`, `--drop-source`, and rollback.

Embedded applications can call
`nonodb_core::migration::migrate_to_columnar(source_store, source, target_store,
target, &settings)`; the function creates and registers a new one-shard sharded
columnar collection and never modifies the standard source.

The migration replays visible documents and retained history (including deleted
ids), recreates secondary, text, fuzzy, vector and geo indexes, copies TTL and
history settings, then verifies the document count, a canonical document
checksum, index definitions, TTL/history configuration, and every history
sequence. If any step fails, the new target collection is dropped. The standard
collection stays readable throughout, so rollback is simply continuing to use
it. Deleted documents are represented by their history tombstones; overlays are
compacted into the target during replay.

`scripts/nonodb-migrate.py --target-profile columnar` performs the equivalent
operation from MongoDB into a new columnar collection and preserves ids, BSON
types, indexes, TTL, and checksums. The same checksum verification runs for both
profiles.

## Downgrade and compatibility

A binary that predates `profile: "columnar"` rejects the profile with an
explicit error when the collection is opened; it never falls back to
`standard` and never reinterprets bucket data. The database remains unchanged.

Backups containing columnar collections can only be restored on a binary that
supports this profile. Check the release notes before downgrading a node. The
on-disk bucket magic and format version are independent of the collection
metadata, so an unknown bucket version also fails closed.

## Performance

The canonical 100k-row release gates are reproduced with:

```bash
cargo build --release -p nonodb-core --example columnar_bench
NONODB_AGGREGATE_MAX_DOCS=200000 ./target/release/examples/columnar_bench
```

Storage with indexes, batch insert, point reads, updates, scans, aggregation,
and compaction reclaim are covered by the benchmark commands above and by
[Benchmarks](benchmarks.md). Large nested/array/text documents are covered
separately in [large JSON documents](columnar-large-json.md). The write path uses
row-oriented staging buckets and parallel serialization; scans and
order-independent `$group` stages decode document-count-balanced chunks in
parallel.

## Current limits

- No in-place profile conversion; use `migrate-collection`, which creates the
  same one-shard sharded target as the default create path.
- The default columnar collection is a one-shard sharded catalog; the daemon
  adds shards automatically. A plain single-environment columnar collection is
  no longer the default and migration never creates one.
- No per-bucket manual rewrite; use collection compaction.
- The hard bucket limit is 4 MiB encoded. Rows encoded at or above
  `raw_row_threshold_bytes` (default 32768, configurable per collection; `0`
  disables) use an adaptive raw layout: they remain fast for insert/point read
  and keep storage close to standard, while smaller rows continue to use column
  blocks. Compaction migrates raw rows that no longer meet the current
  threshold.
- The daemon maintenance worker compacts at most one columnar collection per
  tick (`NONODB_COLUMNAR_MAINTENANCE_INTERVAL_SECS`, default 60). Sharded
  collections are checked and compacted in the maintenance thread when the
  staging/dirty thresholds above are met; root-store columnar collections use
  the writer queue. It skips work when the foreground queue is busy, so sealing
  and compaction stay outside the request visibility path and backpressure is
  bounded by the single writer. The thresholds are
  `NONODB_COLUMNAR_SHARDED_MIN_OPEN_BYTES` (default 1048576) and
  `NONODB_COLUMNAR_SHARDED_MIN_DIRTY_ROWS` (default 1024). Obsolete `.seg`
  files are reclaimed online after `NONODB_COLUMNAR_SEGMENT_GC_GRACE_SECS`
  (default 3600) counted from compaction retirement, not file mtime; `seg gc`
  remains the immediate offline path. The cache scope and segment-reader cache
  key include the persisted segment-registry generation, which is bumped on
  every registry mutation (segment flush, compaction swap, and missing-entry
  GC) so a pre-mutation reader snapshot cannot repopulate a stale cache entry
  for the new layout. Point and natural-order find caches also compare the
  persisted segment generation, so a long-lived handle opened before another
  handle compacted clears its stale buckets before reading.
- Index definitions and graph/search sidecars consume additional space and are
  included in `storage_stats`. Columnar stats also report `id_bytes` (locator
  map), `logical_bytes` (encoded bucket payload plus id-map values), and
  `physical_bytes` (allocated data/index/history/TTL bytes). Index builds
  register the same `index_status` progress records as standard collections.
