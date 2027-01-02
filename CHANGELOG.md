# Changelog

Full release notes: https://github.com/essmos/nonodb/releases

## v0.39.0-rc.10 - 2027-01-02

Introduces secondary index format version 6: compact tagged `_id` suffixes with
length trailers, empty values for non-covering indexes, and variable-length
prefix-free order-preserving numeric encoding. This substantially reduces index
size (for example the ObjectId id block shrinks from 36 bytes to 13 bytes plus
trailer, and typical numeric keys from 40 bytes to 7-9 bytes) with no steady-state
query latency regression. Old-format (v5 and older) indexes are ignored by the
planner, unique validation, and index maintenance, and their stored data is left
untouched until rebuilt by `reindex`, an identical `create_indexes` call, or
sharded `create_index`/`create_indexes`. This release inherits all v0.39.0-rc.9
changes (configurable columnar raw-row threshold and migration) and all earlier
v0.39 prerelease changes, including v0.39.0-rc.8 memory-watchdog trimming.

### Changes and fixes

- **Compact `_id` suffix and empty non-covering values (format 6).** Standard and
  columnar secondary index keys, and GeoJSON indexes on time-series collections,
  end with a compact tagged `_id` suffix followed by a length trailer: ordinary
  strings use `0x00` + UTF-8 bytes, and ObjectIds use `0x01` + 12 raw bytes
  (with a 1-byte trailer below `0xFF`, otherwise a 4-byte little-endian length
  plus `0xFF`). Indexes without `include` store an empty value instead of
  duplicating the id in the JSON value; covering indexes keep the JSON value
  with `id` and `inc`, and the key also keeps the compact id suffix. Non-geo
  time-series inner indexes instead keep posting bitmaps keyed by `[0x00, 0x00]
  ++ encoded value ++ 22-byte locator` and do not use the compact id suffix or
  empty value.
- **Variable-length order-preserving numeric encoding.** Numeric index key
  payloads moved from a fixed 39-byte scientific-decimal form to a
  variable-length, prefix-free exact decimal encoding (NaN, -Infinity,
  negative finite, zero, positive finite, +Infinity tags; digit bytes
  `1..=10` with a `0x00` terminator; complemented negative magnitudes).
  Lexicographic byte order still equals numeric order, exact decimal equality
  is preserved (`1`, `1.0`, and `NumberDecimal("1")` share a key), and
  `vb + 0xFF` remains a valid exclusive upper bound. Typical numeric keys drop
  from 40 bytes to 7-9 bytes.
- **`FORMAT_VERSION = 6` and old-index handling.** New indexes record format 6.
  Indexes older than format 6 are ignored by the planner, unique validation,
  and index maintenance; writes skip old-format index definitions so legacy
  keys and values are never mixed with format-6 entries. An explicit hint on an
  old-format index returns an error (`uses an older format and must be
  reindexed`) instead of being silently ignored. Their stored data is left
  untouched until `nonodb-cli reindex <collection>` (or drop and recreate)
  rebuilds them.
- **Automatic rebuild on identical `create_indexes` definitions.** On a single
  collection, `create_indexes` with an identical definition rebuilds an
  old-format index in the current format. Sharded `create_index`/
  `create_indexes` does the same on every shard; partial-failure errors report
  which shards were rebuilt and `storage_full` is propagated only when no
  pre-existing index changed.
- **Lookup stats.** Id-only format-6 lookup hits now report the compact
  id-block bytes read (or recovered id length for legacy layouts) in
  `bytes_read` instead of zero, covering both single and sharded collections.
  `docs/api.md` documents the wider `bytes_read` scope.
- **Docs, tests, and review fixes.** `docs/api.md`, `docs/architecture.md`,
  `docs/bson-types.md`, `docs/columnar.md`, and `docs/operations.md` document
  format 6 keys/values, variable numeric encoding, old-index skip and hint
  error behavior, reindex/rebuild upgrade notes, pre-1.0 Rust codec signature
  changes, and non-geo time-series posting exception. Tests cover weird/long/
  empty string ids, format-6 ranges/covering/reindex, legacy v5 standard and
  compact-columnar indexes, legacy time-series posting indexes, legacy unique
  enforcement skipped until reindex, single `create_indexes` rebuild, sharded
  create-index rebuild and partial rollback reporting, id-only lookup stats,
  and codec append-in-place allocation behavior. Review fixes (`56cf248`)
  qualified time-series docs, added sharded rebuild/partial-failure handling,
  fixed id-only lookup stats, and appended compact ids/numeric keys in place
  to avoid per-key temporary allocations.
- **Benchmark on the adinteligence backup copy.** Rebuilt indexes with format 6
  on a copy of the `adinteligence` backup (no production migration or deploy):
  `pipelineruns` indexes 250,712,064 -> 166,580,224 B (-33.6%), `openailogs`
  indexes 21,000,192 -> 10,891,264 B (-48.1%), all indexes 304,660,480 ->
  199,622,656 B (-34.5%); collection records were unchanged. Steady-state query
  latency was unchanged (sub-ms p50/p95 for steady-state point/range benchmark
  queries, excluding the 1000-document `find`, which is a few ms); `find` with
  projection equality over `limit(1000)` improved p50 3.412 -> 2.239 ms.
  Cold first-query bucket-cache time (~9 s `pipelineruns` / ~2.4 s
  `openailogs`) was unchanged and is a pre-existing limitation.

### Breaking changes and upgrade notes

- **Index format `FORMAT_VERSION` is now 6.** Indexes written by v0.39.0-rc.9
  and earlier (format 5 and older) are skipped by the planner, unique
  enforcement, and index maintenance, and writes skip them; an explicit hint
  on an old-format index returns an error. Run `nonodb-cli reindex
  <collection>` for every collection with secondary indexes after upgrading
  (or drop and recreate the index). An identical `create_indexes` call (MongoDB
  wire `createIndexes`) also rebuilds an old-format index on a single
  collection; for sharded collections use `reindex` or sharded
  `create_index`/`create_indexes`, which rebuilds the index on every shard.
- **Pre-1.0 Rust helper signature changes.** Format 6 changed the internal
  index codecs exposed by `nonodb-core`: public Rust helpers `append_index_id`,
  `decode_index_entry`, and `numeric::encode_ordered` signatures changed
  pre-1.0. External Rust callers must update to the new signatures; on-disk
  indexes written by older releases still require `reindex` (or an identical
  `create_indexes` call) to be rebuilt.
- **No default collection, wire, or HTTP behavior break.** Index key/value
  encoding changes only after an index is rebuilt in format 6. `bytes_read` for
  id-only lookups now counts compact id-block bytes (previously the stored JSON
  value bytes). New format-6 indexes add no new API fields beyond format
  reporting (`format: 6`).
- **Client package versions** are `0.39.0rc10` (Python) and `0.39.0-rc.10`
  (npm) to match the daemon release. No client source or wire protocol changed.
- No production migration or deploy is part of rc.10 release prep; the
  benchmark ran on a copy of the `adinteligence` backup. Take a backup before
  any production reindex.

### Validation

- `cargo fmt --all -- --check` — PASS.
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — PASS.
- `cargo test --locked --all-targets --all-features` — PASS: 166 blocks, 1412
  passed, 0 failed, 0 ignored.
- `python3 -m compileall -q client scripts` — PASS.
- `python3 scripts/security_check.py` — PASS: 23 passed, 4 known hardening
  warnings, 0 failed (malformed-JSON envelope, operation-enum exposure, missing
  nosniff on `/healthz` and `/metrics`).
- `cargo test -p nonodb-cli --bin nonodb-cli --locked "docs::tests::"` — PASS:
  3 passed, 0 failed, 0 ignored.
- `cargo metadata --locked --no-deps` — PASS; `git diff --check` — PASS;
  version grep — PASS (no stale `0.39.0-rc.9`/`0.39.0rc9` outside historical
  `.pi/rc9-*` and `CHANGELOG.md` history).
- Benchmark: format-6 rebuild on a copy of the `adinteligence` backup reduced
  `pipelineruns` indexes by 33.6% and `openailogs` indexes by 48.1% (all
  indexes 304,660,480 -> 199,622,656 B, -34.5%) with records unchanged,
  steady-state query p50/p95 unchanged, and `find` projection equality
  `limit(1000)` p50 3.412 -> 2.239 ms. Cold first-query bucket cache (~9 s /
  ~2.4 s) unchanged and pre-existing. Full gates: `.pi/rc10-gates.md`.
- Cross-target builds (musl, macOS, Windows) are NOT_RUN locally; covered by
  the release/CI matrix after tag push.

### Known limitations

- Format-6 rebuild requires running `reindex` (or recreating via
  `create_indexes`) on every collection with secondary indexes; old-format
  indexes are skipped for planning, unique enforcement, and writes until
  rebuilt, and explicit hints on them return an error. On sharded collections,
  use `reindex`/sharded `create_index`; partial rebuild failures report the
  rebuilt shards and leave already-rebuilt copies in the current format.
- `reindex` returns `invalid_id` for collections whose `_id` values are neither
  strings nor ObjectIds (observed on `contactmessages`/`scheduler_jobs` in the
  backup); those collections cannot be reindexed with the current reindex path
  and were not migrated.
- Time-series `posting_bounds` uses a `0xFF` upper-bound sentinel; this is a
  pre-existing robustness consideration for time-series posting index ranges
  and was not changed in this release.
- Aggregate `$group` on segment-backed collections requires the filtered
  sidecar; this is a pre-existing limitation and was not changed in this
  release.
- Cold first query after opening a database pays bucket decode cache time
  (~9 s for `pipelineruns`, ~2.4 s for `openailogs` in the benchmark); this is
  pre-existing and unchanged by format 6.
- The benchmark is not concurrent and not sharded; it exercises a single-process
  workload on a copy of the `adinteligence` backup. No production migration
  was performed for rc.9 or rc.10.
- Inherited rc.9 limitations: proof covered a single collection on the
  `adinteligence` backup copy and was not run in a cgroup-limited container;
  point reads on migrated large rows are slower after compact-column encoding
  (large-row p50 2.369 -> 3.060 ms, p95 3.560 -> 8.046 ms in rc.9 proof);
  `pipelineruns` index/data bloat remediation was not attempted in rc.9;
  read-only `NS2` stats caches rescan on every stats call; online compaction
  uses LMDB COW and can grow `data.mdb` temporarily (offline compact reclaims
  space); online segment GC grace, synchronous sharded maintenance, native
  time-series/field-vault compaction exclusion, no rebalancing or cross-shard
  transactions, offline/per-collection migration, time-series string-only
  `_id`, and live MongoDB/GUI/encrypted-host drills NOT_RUN in this
  environment; pre-existing CI timing flakes in Python graph tests and the
  parallel `NONODB_RESHARD_STOP_PHASE` test race remain tracked separately.
- LiveAPISec external scan for rc.10 was not yet run at release-prep time (see
  `.pi/rc10-release-notes.md`, updated after publication).

**Full changelog:** https://github.com/essmos/nonodb/compare/v0.39.0-rc.9...v0.39.0-rc.10

## v0.39.0-rc.9 - 2027-01-01

Makes the columnar adaptive raw-row threshold configurable per collection and
adds migration and visibility for large raw-row collections. Default behavior
is unchanged (`raw_row_threshold_bytes` defaults to `32768`); setting it to `0`
disables the adaptive raw layout so compaction migrates existing raw rows into
compact column buckets/segments. This release also inherits all v0.39.0-rc.8
changes, including the glibc `malloc_trim(0)` memory watchdog fix.

### Changes and fixes

- **Configurable `raw_row_threshold_bytes`.** Per-collection columnar setting
  (default `32768`, range `0..=1048576`; `0` disables adaptive raw rows) with
  HTTP/socket, MongoDB wire, and CLI (`--raw-row-threshold-bytes`, alias
  `--raw_row_threshold_bytes`) support. On the wire, `rawRowThresholdBytes`
  (camelCase) is accepted, with `raw_row_threshold_bytes` also accepted as the
  snake_case alias; `listCollections` reports `rawRowThresholdBytes`.
- **Raw-row migration.** Existing adaptive `KEY_RAW_DOC` sidecars and legacy
  mixed raw staging `KEY_BUCKET` buckets migrate to compact columns/segments
  through `compact_collection`, offline `nonodb-cli compact` (root and sharded
  collections), and automatic maintenance. Lowering the threshold or setting it
  to `0` makes existing raw rows migration staging; mixed raw staging buckets
  containing threshold-large rows are rewritten in one full compaction pass so
  large rows move to `KEY_RAW_DOC` and the staging bucket is eliminated without
  repeated maintenance loops.
- **Raw-row visibility.** `raw_bytes` and `raw_rows` are exposed in
  `get_collection_columnar` stats, database collection stats, sharded
  observability, JSON `/metrics` `columnar_collections`, Prometheus
  `nonodb_columnar_raw_bytes`/`nonodb_columnar_raw_rows`, and
  `nonodb-cli inspect`. They count adaptive `KEY_RAW_DOC` sidecars only, not raw
  staging buckets or open rows.
- **NS2 to NS3 stats cache upgrade.** Older `NS2` columnar stats caches are
  rebuilt from a keyspace scan; a writable store persists the upgraded `NS3`
  cache once after releasing its read transaction, while read-only inspection
  leaves the database untouched and rebuilds from the scan on each call.
- **Inherited rc.8 memory fix.** The memory watchdog's Linux/glibc
  `malloc_trim(0)` arena trimming, backoff scheduling, optional allocator knobs,
  and memory metrics from v0.39.0-rc.8 are included. This keeps peak anonymous
  RSS low during large raw-row migrations (measured peak `RssAnon` ~181.6 MiB
  on the 25,940-document `openailogs` proof, down from ~1.175 GiB on pre-rc.8).
- **Docs, tests, and review fixes.** `docs/columnar.md`,
  `docs/columnar-large-json.md`, `docs/operations.md`, `docs/api.md`, and
  `docs/cli.md` document the setting, batching/single-insert raw behavior,
  migration/offline runbook, stats, and cache semantics. Tests cover threshold
  defaults/aliases/validation, single/batch/legacy mixed/sharded/offline
  migration, threshold raise and zero, maintenance no-loop, NS2 writable and
  read-only cache behavior, API/CLI/Mongo settings, and stats/metrics. Review
  round fixes addressed legacy mixed raw staging, NS2 cache upgrade, read-only
  fallback, and docs alignment.

### Upgrade notes

- No default behavior, storage, wire, or API break. Existing collections keep
  the adaptive raw layout with threshold `32768`. `raw_bytes`/`raw_rows` and the
  NS3 stats cache add fields/files only. Upgrading an existing `NS2` stats cache
  recalculates reported `id_bytes`/`logical_bytes` to current stats semantics
  (on the proof, `pipelineruns` `id_bytes` 24,210,552 -> 31,968,666,
  `logical_bytes` 54,939,396 -> 62,588,493; records 432,009 unchanged), so
  stats values may change on first writable read.
- Lowering `raw_row_threshold_bytes` or setting it to `0` does not rewrite data
  by itself; run `compact_collection` or offline `nonodb-cli compact` once.
  For production migrations, stopping the daemon and using offline compact is
  recommended (it shrinks `data.mdb` and reclaims retired segments); online
  compaction uses LMDB COW and can temporarily grow `data.mdb` and depends on
  memory headroom.
- Client package versions are `0.39.0rc9` (Python) and `0.39.0-rc.9` (npm) to
  match the daemon release.

### Validation

- `cargo fmt --all -- --check` — PASS.
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — PASS.
- `cargo test --locked --all-targets --all-features` — PASS: 165 suites,
  1391 passed, 0 failed, 0 ignored.
- `python3 -m compileall -q client scripts` — PASS.
- `python3 scripts/security_check.py` — PASS: 23 passed, 4 known hardening
  warnings, 0 failed.
- `cargo test -p nonodb-cli --bin nonodb-cli --locked "docs::tests::"` — PASS:
  3 passed, 0 failed, 0 ignored.
- `cargo metadata --locked --no-deps` — PASS; `git diff --check` — PASS;
  version grep — PASS (no stale `0.39.0-rc.8`/`0.39.0rc8` outside historical
  `.pi/rc8-*` and `CHANGELOG.md` history).
- Hard proof (`.pi/adinteligence-proof-rc9-final.md`, included; binary built
  from `494538e`, code-identical to rc.9 except docs/version metadata):
  `openailogs` 25,940 docs/raw 853,461,369 B -> 0; online compact 30.143 s,
  peak `RssAnon` 185,912 kB (~181.6 MiB), no `resource_exhausted`; online
  `data.mdb` 1,266,683,904 -> 1,327,345,664 B, offline -> 414,449,664 B;
  `seg/` 50,111,163 -> 276,756,166 B; combined 1,316,795,067 -> 691,205,830 B
  (~47.5% saved); aggregate SHA-256 identical, per-ID missing/extra/changed
  0/0/0; `pipelineruns` 432,009 unchanged; `seg verify` 1,948 buckets.
- Cross-target builds (musl, macOS, Windows) are NOT_RUN locally; covered by
  the release/CI matrix after tag push. Full gates: `.pi/rc9-gates.md`.

**Full changelog:** https://github.com/essmos/nonodb/compare/v0.39.0-rc.8...v0.39.0-rc.9

## v0.39.0-rc.8 - 2027-01-01

Fixes the 0.39 memory-retention incident: concurrent time-series/read bursts
left freed glibc per-thread arena pages in anonymous RSS after requests
completed, so RSS ratcheted toward the hard memory guard and returned HTTP 422
`resource_exhausted`. The memory watchdog now returns freed arena pages to the
OS with `malloc_trim(0)`. Defaults preserve existing memory budgets and
allocator settings. This release also contains all v0.39.0-rc.7 changes,
which include v0.39.0-rc.6 (issue #56 columnar compaction) and earlier v0.39
prerelease changes.

### Fixes

- **Watchdog calls glibc `malloc_trim(0)`.** On Linux/glibc
  (`cfg(all(target_os = "linux", target_env = "gnu"))`) the memory watchdog
  trims freed glibc arena pages when anonymous RSS is at or above the soft
  limit or at least 32 MiB above the startup baseline. The interval is
  `NONODB_MEMORY_TRIM_MS` (default `1000` ms; `0` disables; valid values are
  clamped to 100 ms-60 s). The trim runs only on the watchdog thread, holds no
  database/cache locks, is a no-op on other platforms, and is followed by an
  immediate RSS re-sample so guard checks see the returned pages.
- **Trim scheduling and no-progress backoff.** The initial RSS baseline is
  taken synchronously during `memory::global()` before the watchdog or runtime
  threads start. Successful trims and all attempts are counted separately;
  repeated trims that release less than 1 MiB back off exponentially up to
  60 s, and two consecutive no-progress trims re-baseline the excess-RSS trigger
  to the stabilized heap so a steady live heap is not walked every interval.
- **Disabled-budget semantics.** `NONODB_MEMORY_DISABLE=1` disables only budget
  and pressure checks; the watchdog still samples RSS and trims when
  `NONODB_MEMORY_TRIM_MS > 0`. Disable trimming explicitly with
  `NONODB_MEMORY_TRIM_MS=0`.
- **Memory observability.** `GET /metrics` `memory` JSON now reports
  `trim_count` (successful trims), `trim_attempts` (all attempts, including
  no-ops) and `trim_interval_ms`.
- **Optional allocator tuning.** Startup `mallopt` knobs
  `NONODB_MEMORY_ARENA_MAX` and `NONODB_MEMORY_MMAP_THRESHOLD` are available
  but unset by default; the latter accepts byte suffixes and is clamped to
  64 KiB-32 MiB (16 MiB on 32-bit). Low arena caps are not the default because
  they increased allocator lock contention. The daemon applies tuning before
  threads start and warns if requested tuning fails or is unsupported.
- **Documentation and tests.** `.env.example`, `docs/operations.md` and
  `docs/monitoring.md` document trimming, backoff, disabled-budget behavior and
  optional tuning. Unit tests cover config parsing, triggers, cadence,
  re-sampling, disabled-budget trimming, zero-interval no-trim and no-op
  backoff/re-baseline; an integration test spawns a real child process that
  configures the allocator and proves `malloc_trim(0)` returns freshly freed
  arena heap (over 32 MiB; about 100 MB of retained heap in the child). A
  32-way concurrent `find` benchmark on the Linux/glibc test host reduced peak
  RSS to about 409-443 MB and end RSS to about 262-275 MB
  (`trim_count=11`, `trim_attempts=11`), versus baseline peak about 661 MB and
  end about 651-680 MB with 4 `resource_exhausted` responses.

### Validation

- `cargo fmt --all -- --check` — PASS.
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — PASS.
- `cargo test --locked --all-targets --all-features` — PASS: 165 suites,
  1372 passed, 0 failed, 0 ignored.
- `python3 -m compileall -q client scripts` — PASS.
- `python3 scripts/security_check.py` — PASS: 23 passed, 4 known hardening
  warnings, 0 failed.
- `python3 scripts/find_memory_test.py` — PASS.
- `cargo metadata --locked --no-deps` — PASS.
- Cross-target checks (musl, macOS, Windows) were NOT_RUN locally because those
  toolchains are unavailable; trim/`mallopt` code is cfg-gated to Linux/glibc
  and no-ops elsewhere.

### Known limitations

- The watchdog trim is Linux/glibc only; on non-glibc targets it is a no-op
  and allocator arena retention is unchanged.
- `malloc_trim(0)` returns freed heap pages; it does not shrink LMDB
  `data.mdb` files. Reclaiming LMDB file space still requires the documented
  offline `nonodb-cli compact` with the daemon stopped.
- Trimming is triggered only when anonymous RSS reaches the soft limit or
  32 MiB above the startup baseline and is rate-limited/backed off; it is not
  a general-purpose memory cap or allocator replacement.
- The rc.7 known limitations are unchanged: online segment GC waits
  `NONODB_COLUMNAR_SEGMENT_GC_GRACE_SECS` (default 3600) and cannot detect a
  reader holding an LMDB snapshot longer than that grace; automatic sharded
  columnar compaction runs synchronously on that database's maintenance thread
  and holds the shard write transaction; native time-series and field-vault
  collections are not compacted by `compact_collection`; and the other rc.5
  limitations remain (no rebalancing or cross-shard transactions,
  offline/per-collection migration, time-series string-only `_id`, and live
  MongoDB/GUI/encrypted-host drills NOT_RUN in this environment).
- LiveAPISec external scanning depends on the external `LIVEAPISEC_API_KEY`
  secret, which was expired during rc.7 verification; see the release notes
  for the post-publication scan status.

**Full changelog:** https://github.com/essmos/nonodb/compare/v0.39.0-rc.7...v0.39.0-rc.8

## v0.39.0-rc.7 - 2027-01-01

CI-clean re-release of v0.39.0-rc.6. Same product changes as v0.39.0-rc.6
(issue #56 columnar compaction fixes), plus a fix for the failure in CI on
`main` after the rc.6 merge (workflow run `53156650603`).

### Fixes

- **`nonodb-cli compact` skips hidden daemon state directories.** The new
  multi-database root walk treated `<NONODB_DATA>/.node` (the daemon's node-state
  LMDB environment) as a database and failed with
  `invalid query: missing or invalid schema_version`. Hidden directories whose
  name starts with `.` are now excluded from the multi-database walk in both
  `compact` and restore repair, while explicit database/collection arguments
  continue to work. Added a unit test with a `.node` LMDB directory present in
  the data root.

## v0.39.0-rc.6 - 2027-01-01

Fixes GitHub issue #56 (columnar compaction was manual-only and the documented
`compact_collection` op was missing). Default one-shard columnar collections are
now compacted automatically by the maintenance worker, online per-collection
compaction is available through `/v1/exec`, and `nonodb-cli compact` handles
multi-database data roots.

### Fixes

- **Online `compact_collection` op.** `POST /v1/exec` (and `/{db}/v1/exec`) now accepts
  `{"op": "compact_collection", "coll": "<name>"}`. Sharded collections dispatch it
  through `ShardedCollection::compact` with the index-build timeout and normal write
  gates; root single-store columnar collections compact through the writer queue.
  It requires collection admin scope, releases quota space, and returns typed
  `unsupported_operation` (`timeseries_compaction_unsupported`) for native
  time-series and `unsupported_encrypted_operation` for field-vault catalogs.
- **Segment compaction folds every layout.** Columnar segment compaction now reads
  raw/open staging buckets and update overlays, skips tombstones, and writes fresh
  compact segment files in one registry swap. `NONODB_COLUMNAR_COMPACT_BATCH=1`
  now selects compact-on-seal batches (previously the flag forced raw staging).
- **Stale-cache safety and generation.** The persisted segment registry generation
  (`KEY_SEG_GEN`) is bumped on every registry mutation (flush, compaction swap,
  missing-entry GC) and salted into the decoded-bucket cache scope, segment-reader
  cache key, `PointBucketCache` and `FindBucketCache`. Segment flush names include a
  nonce so retired files cannot collide with new ones. The daemon evicts cached
  sharded handles after maintenance compaction or GC.
- **Retirement-time segment GC.** Compaction records retired segment paths with a
  timestamp in `META_DB`; GC waits for `NONODB_COLUMNAR_SEGMENT_GC_GRACE_SECS`
  (default 3600) from retirement before unlinking so readers on older LMDB
  snapshots are not stranded. Malformed retirement records are treated
  conservatively. `gc_segment_orphans` now builds the live set from all collections
  in the metadata DB (it previously could delete another collection's files in the
  same environment), and `nonodb-cli seg verify|repair|gc|compact` fans out over
  sharded collection shards.
- **Automatic sharded columnar maintenance.** The maintenance tick now covers
  sharded/default collections: it rotates across collections and compacts when
  staging bytes (`open_bytes` excluding raw rows) reach
  `NONODB_COLUMNAR_SHARDED_MIN_OPEN_BYTES` (default 1 MiB) or dirty rows reach
  `NONODB_COLUMNAR_SHARDED_MIN_DIRTY_ROWS` (default 1024), skipping when the
  writer queue is busy. Root-store columnar maintenance uses the same threshold
  and rotation logic and performs full/conditional compaction via
  `compact_columnar_in`. `raw_bytes` accounting keeps collections with large raw
  rows from being recompacted every tick.
- **`nonodb-cli compact` multi-database roots.** Without `--db`, passing a data
  root now walks and compacts every database directory (and top-level sharded
  collection directories) instead of silently compacting only `default`; explicit
  `--db <name>` compacts only that database and errors when missing. Native
  time-series and field-vault sharded catalogs are skipped with an explicit message
  while remaining targets continue. `--help` now documents
  `compact <data-dir> [--db <name>] [--force]`.
- **Documentation.** `docs/columnar.md`, `docs/cli.md`, `docs/migration.md` and
  `docs/api.md` document online compaction, maintenance thresholds and rotation,
  segment retirement GC/grace behavior, CLI multi-database compaction, and the
  required compaction/finalization after migrations. The incorrect claim that the
  MongoDB wire protocol accepts `compact_collection` was removed.

## v0.39.0-rc.5 - 2026-12-31

Re-release of v0.39.0-rc.4 that fixes the two CI failures on `main` after the
rc.4 merge (workflow run `53022369803`): a Rust 1.101 clippy error in
`nonodb-core` and a Windows shared store lock failure in
`columnar_aggregation`. No other product behavior changed; the rest of the
changes are identical to v0.39.0-rc.4 / v0.39.0-rc.3.

### Fixes

- **Clippy `unnecessary_as_slice` (Rust 1.101).**
  `nonodb-core/src/timeseries.rs` called `query.sort.as_slice().first()`, which
  newer stable clippy rejects under `-D warnings`. It now calls
  `query.sort.first()` directly; a repository-wide scan found no other
  `as_slice()` followed by a method available on the owning collection.
- **Windows shared store lock reentrancy.** A second `Store::open` on the same
  directory in one process failed on Windows with
  `ERROR_LOCK_VIOLATION` (raw OS error 33) because `SharedStoreLock` took a
  second `LockFileEx` shared lock on `.compact.lock`. `SharedStoreLock` now
  keeps a process-local registry keyed by canonical directory path: the first
  handle takes the OS shared lock and later `Store::open` /
  `open_read_only` handles clone its `Arc`, so the OS lock is released only
  when the last handle is dropped. `CompactionLock::acquire` and
  `SharedStoreLock` now recognize both `ErrorKind::WouldBlock` and Windows
  `ERROR_LOCK_VIOLATION` through `is_lock_busy`, returning the typed
  `Error::CompactionLockBusy` instead of `Error::Io`. Added tests for
  in-process lock reuse, read-only opens, busy compaction until the last
  handle closes, registry cleanup and the error mapping; the existing
  `columnar_partial_group_projection_matches_standard` test passes.

### Full changes from v0.39.0-rc.4

All other changes are identical to v0.39.0-rc.4 and v0.39.0-rc.3; see the
v0.39.0-rc.4 and v0.39.0-rc.3 sections below for the deterministic auto-grow
test, crash-safe time-series compaction, ObjectId `_id` support on sharded
collections, query-planner and crash-test fixes, breaking changes and upgrade
notes. Version references are updated to `0.39.0-rc.5` in the Cargo workspace,
`0.39.0rc5` in the Python client, and `0.39.0-rc.5` in the npm client.

## v0.39.0-rc.4 - 2026-12-31

Re-release of v0.39.0-rc.3 with a deterministic automatic-shard-grow test.
v0.39.0-rc.3 was not published because its release workflow failed on Linux in
`nonodb-daemon/tests/auto_shard_grow.rs::default_create_is_one_shard_and_daemon_grows_it_automatically`.
The test configured `NONODB_AUTO_SHARD_MIN_BYTES=0` with a 32 KiB growth
threshold, while a freshly created shard already uses about 40 KiB of LMDB
pages, so CI maintenance could grow the collection before `create_index` and
the unique non-`_id` index was rejected on a two-shard catalog.

### Fixes

- **Deterministic auto-grow test.** `nonodb-daemon/tests/auto_shard_grow.rs`
  now sets `NONODB_AUTO_SHARD_MIN_BYTES` to 512 KiB: a fresh shard uses ~40 KiB
  and the two early writes reach ~56 KiB, so the collection cannot grow before
  `create_index` regardless of CI scheduling, while the 802 documents with 2 KiB
  payloads use ~1.4 MiB and still trigger growth. The test also serialises
  process spawning against the in-process `NONODB_RESHARD_STOP_PHASE` failpoint
  and removes that variable from spawned daemons, eliminating an environment
  race between the two tests in the file. No product code changed.

### Full changes from v0.39.0-rc.3

All other changes are identical to v0.39.0-rc.3; see the v0.39.0-rc.3 section
below for crash-safe time-series compaction, ObjectId `_id` support on sharded
collections, the columnar query-planner and crash-test fixes, breaking changes
and upgrade notes. Version references are updated to `0.39.0-rc.4` in the
Cargo workspace, `0.39.0rc4` in the Python client, and `0.39.0-rc.4` in the
npm client.

## v0.39.0-rc.3 - 2026-12-31

Prerelease for v0.39 that makes automatic time-series compaction crash-safe and
memory-bounded and adds ObjectId `_id` support to sharded collections across
routing, the MongoDB wire protocol, HTTP Extended JSON, SQL, graph/Cypher,
search, history and the bundled clients, plus fixes to the columnar query
planner and the crash test. The rc.2 storage model is unchanged: every new
collection is a columnar sharded catalog with one shard, and no new `standard`
collections are created.

### Breaking

- **Rust client `_id` return types (source-breaking).** `nonodb-client`
  `Collection::insert` now returns `Result<serde_json::Value>` and `insert_many`
  returns `Result<Vec<Value>>`: a string for string ids, or the Extended JSON
  object `{"$oid": "..."}` for ObjectId ids. `UpdateResult` and
  `FindAndModifyResult` `upserted_id` are `Option<Value>`, `inserted_id` in raw
  `exec` results is passed through unchanged, and `history` / `get_version`
  accept `&impl Serialize` for the id. Callers that expected `String` or
  `Vec<String>` must convert the value. Go (`any`), Python (`str | dict`) and
  Node.js (`string | { $oid: string }`) return the same shapes.
- **Sharded core insert returns the caller-visible id.**
  `ShardedCollection::insert_one`/`insert_many` now return `Value`/`Vec<Value>`
  (and `ShardWritten::ids` is `Vec<Value>`). The embedded single-store
  `Collection::insert_one`/`insert_many_txn` still return the internal LMDB key
  string; convert it with `nonodb_core::id::value_from_key` before exposing it
  (`{"$oid": ...}` for ObjectIds).
- **MongoDB wire `_id` generation and upsert ids.** A wire `insert` that omits
  `_id` now injects a driver-style BSON ObjectId for sharded non-time-series
  collections as well, matching the previous single-store behavior. An upsert
  or `findAndModify` without an exact `_id` generates a BSON ObjectId over the
  wire (including sharded collections), while the HTTP/core path keeps its UUID
  v4 string default. Inserted and upserted ids are BSON ObjectId on the wire
  and Extended JSON `{"$oid": "..."}` over HTTP. An explicit
  `request_id`/`requestId` on a sharded insert keeps the core deterministic id
  so retried batches stay idempotent.
- **Time-series `_id` is string-only.** A time-series `_id` is optional; when
  supplied it must be a string. A supplied ObjectId `_id` is rejected
  explicitly (`time-series _id must be a string`), also on the wire, where the
  server does not inject `_id` for time-series collections. Typical MongoDB
  drivers (PyMongo, Node.js `mongodb`, Mongoose) generate a client-side
  ObjectId by default, so time-series writes need client-side `_id` generation
  disabled, an explicit string `_id`, or a server-generated-id option (PyMongo
  `forceServerObjectId=True`). On a sharded time-series collection the wire
  validates every document's `_id` before any shard commits, so a mixed batch
  fails atomically with `BadValue` instead of a `partial_commit`. An update
  cannot change or remove `_id`.
- **Migration `_id` handling and checkpoints.** `scripts/nonodb-migrate.py`
  still converts a source ObjectId `_id` to its canonical 24-hex string by
  default; pass `--preserve-object-ids` to keep `{"$oid": "..."}` on sharded
  (non-time-series) targets. The flag is rejected for time-series targets,
  which only accept string `_id` values. The resume checkpoint records
  `preserve_object_ids` and the sharded target shape; resuming with different
  options is refused, and legacy checkpoints written before these options were
  recorded fail closed when any collection state is present (start a fresh
  target or remove the checkpoint).
- **No new `standard` collections.** The rc.2 storage model is unchanged:
  `standard` is legacy read/write only and `create_collection` still creates a
  columnar sharded catalog with one shard. Downgrade to 0.38 or earlier is
  still not transparent for columnar/sharded data.

### Added

- **Crash-safe, memory-bounded time-series compaction (#54).** The compacting
  copy is protected by an exclusive `<database>/.compact.lock` (an open `Store`
  holds it shared), stages `data.mdb.compacting`, fsyncs it, validates the LMDB
  header and compares its metadata hash and per-database entry counts with the
  source, then atomically swaps it in with `data.mdb.before-compact` as the
  fallback and a directory fsync. A partial or mismatched copy is deleted and
  never installed. Recovery runs before `Store::open`, at the start of each
  attempt and in `nonodb-cli compact`: a valid `data.mdb` wins, otherwise a
  header-valid backup or staged copy is promoted only after its metadata
  opens, and a missing/truncated `data.mdb` with no verifiable artifact is
  refused instead of silently creating an empty database. The request marker
  `.timeseries-compact-requested` records `attempts`, `next_retry_ms` and
  `last_error` (fsynced before each copy) and keeps exponential backoff
  (`NONODB_TS_COMPACT_BACKOFF_SECS` .. `NONODB_TS_COMPACT_BACKOFF_MAX_SECS`) and
  an attempt cap (`NONODB_TS_COMPACT_MAX_ATTEMPTS`, default 5, `0` unlimited),
  so a crash cannot spin in a restart loop; lock contention is deferred without
  burning an attempt. By default the copy runs in a short-lived child process
  (`NONODB_TS_COMPACT_WORKER=1`) with Linux `PR_SET_PDEATHSIG(SIGKILL)` and a
  dedicated lock-busy exit code, so a cgroup OOM kill only terminates the
  worker and the parent keeps the original `data.mdb`. `NONODB_COMPACT_CACHE_FLUSH_MS`
  paces the staged copy's page cache.

  | Variable | Default |
  |---|---|
  | `NONODB_TS_COMPACT_MAX_ATTEMPTS` | `5` (`0` removes the limit) |
  | `NONODB_TS_COMPACT_BACKOFF_SECS` | `60` (`0` disables waiting) |
  | `NONODB_TS_COMPACT_BACKOFF_MAX_SECS` | `3600` |
  | `NONODB_TS_COMPACT_WORKER` | `1` (`0` compacts in-process) |
  | `NONODB_TS_ONLINE_COMPACT_PARALLEL` | `1` (`1`..=`16`) |
  | `NONODB_COMPACT_CACHE_FLUSH_MS` | `100` (`0` disables pacing) |

  The online compactor now covers every known database, including `default`
  and databases found on disk or evicted from the pool, with at most one
  compaction per database and `NONODB_TS_ONLINE_COMPACT_PARALLEL` permits;
  busy databases (active requests/streams or a held lock) are skipped and
  warning-logged at most once every five minutes. While `default` compacts,
  requests for it fail fast with the typed `database_compacting` (HTTP 503),
  `/readyz` stays `200` with `"compacting": true`, and `/healthz`, `/metrics`,
  auth, backup/import/restore, network/server and replication admin endpoints
  keep responding. Database runtimes are resolved after authentication (no
  database lookup in middleware; unauthenticated requests return `401` without
  opening databases), runtime teardown/drop work runs off async worker threads,
  and idle eviction prefers non-default databases. Scheduled backups whose
  database is compacting are deferred with `last_status: "deferred"` and retried
  instead of recorded as errors; control-plane publish/apply and replication
  pulls defer without error. New metrics: `nonodb_ts_compaction_attempts_total`,
  `nonodb_ts_compaction_errors_total`, `nonodb_ts_compaction_backoffs_total`,
  `nonodb_ts_compaction_skips_total` and
  `nonodb_ts_compaction_exhausted_total`. `nonodb-cli compact` recovers an
  interrupted swap first, uses the same lock, verification and atomic swap,
  refuses while the daemon holds the database open, and removes the request
  marker on success.
- **ObjectId `_id` on sharded collections (#55).** Sharded collections accept
  string and ObjectId `_id` values, including driver-generated ObjectIds on the
  implicit one-shard create path and mixed string/ObjectId collections.
  ObjectIds use a reserved internal key prefix (`id::key_from_value`) that is
  distinct from any string id and sorts after strings, so routing and
  exact-`_id` point reads/writes follow the encoded key; `$in` filters over
  `_id` scatter and match per shard, leading `aggregate` `$match`/`lookup`
  group by shard, explicit BSON sorts merge pages in BSON order (strings before
  ObjectIds), and cursors force a globally resumable `_id` order.
  `inserted_id`/`inserted_ids`, `upserted_id`,
  `ShardWritten::ids` and `findAndModify` results return the caller-visible
  value (string or `{"$oid": ...}` over HTTP/JSON and BSON ObjectId on the
  MongoDB wire).
- **ObjectId parity across the surface (#55).** Mongo wire `insert`, `update`,
  `delete`, `find`, `findAndModify`, `$in` and mixed-collection sorts handle
  both id forms; HTTP accepts and returns Extended JSON `$oid`; SQL
  `UPDATE`/`DELETE`/`RETURNING`, graph `traverse`/algorithms/hybrid/Cypher and
  `$search` compound queries keep mixed string/ObjectId documents and resolve
  nodes/edges; `count` matches `find` for mixed `_id` ranges; `history` and
  `get_version` address ObjectId ids; the Rust, Go, Python and Node.js clients
  route and return both id shapes.
- **Query planner fix for sorted columnar index scans (`1f6edde`).** In the
  default `columnar` profile, a sorted index scan collected candidate ids up to
  `skip + limit` before applying the residual filter and TTL, which could
  return an empty page when the plan chose an index matching the sort and the
  filter had an additional predicate. The scan now walks the index in sort
  order and applies residual filter/TTL/skip before stopping at `limit`;
  regression test
  `columnar_query::columnar_sorted_index_scan_applies_residual_before_skip_and_limit`
  checks asc/desc with skip/limit against the `standard` profile.

### Changed

- **Compact LMDB header guard (`b1bf2c3`, #54).** `validate_lmdb_header`
  required `file_len >= (mm_last_pg + 1) * page_size`, which is not valid for
  LMDB files that list final free pages in the freeDB (for example sealed
  segment-storage columnar collections). The guard now checks that the free and
  main DB roots are within `mm_last_pg` and inside the file, while empty and
  partial files are still refused; regression test
  `store_open_and_compact_accept_valid_database_with_trailing_free_page`.
- **ObjectId errors expose no internal key (#55).** `DuplicateKey`,
  `partial_commit`, graph/Cypher/SQL/search errors and `display_key` report the
  visible `{"$oid": ...}` value instead of the reserved internal LMDB prefix.
- **Crash test readiness (`380b90d`).** `scripts/crash_test.sh` now removes a
  stale socket before starting the daemon and waits for `/healthz` in
  `wait_ready()`, instead of racing a dead socket after `kill -9`.
- **Documentation.** `docs/timeseries.md`, `docs/runbook.md`,
  `docs/operations.md`, `docs/monitoring.md`, `docs/api.md`, `docs/backup.md`,
  `docs/mongodb-compatibility.md`, `docs/migration.md`, `docs/sharding.md`,
  `docs/clients.md`, `docs/python-client.md`, `docs/internal/sharding-backend-contract.md`
  and the client/README docs describe compaction recovery and limits, ObjectId
  `_id` behavior, upsert/time-series id contracts and migration
  `--preserve-object-ids`.
- **Tests and scripts.** New suites/scripts covering crash-safe compaction
  (`compaction_worker`, `compaction_http`, `maintenance`/`databases` tests, CLI
  compact tests), sharded ObjectId (`shard`, `shard_multi_write`,
  `sharded_events`, `sharded_timeseries`, `graph_object_id`, `sql`,
  `shard_search`, `mongo_sharded_wire_parity`, `sharded_object_id_http`) and the
  migration helper/acceptance.
- Version bumps for this prerelease: Cargo workspace `0.39.0-rc.3`, Python
  client `0.39.0rc3`, npm client `0.39.0-rc.3`.

## v0.39.0-rc.2 - 2026-12-14

Prerelease for v0.39. New collections are columnar collections sharded with one
shard that grows automatically; automatic events/watch/webhooks, conditional
subscriptions and automatic indexes work on sharded collections; the storage
profile is no longer a public choice; graph, SQL joins, backup/restore/PITR and
replication are served on logical sharded collections; and `migrate-collection`
converts a legacy `standard` collection offline into a verified one-shard
sharded columnar target with the source left untouched unless `--drop-source`
is passed.

### Breaking

- **New collections are columnar and sharded with one shard.** `create_collection`
  through the HTTP/socket API, MongoDB wire, `nonodb-cli`, the GUI or the
  clients creates a columnar **sharded catalog with exactly one shard**. The
  HTTP/Mongo response still reports `profile: "columnar"`; `list_collections`
  reports `sharded: true`, `shard_count: 1`, `shard_key` and
  `catalog_version`. Implicit create-on-write (HTTP and MongoDB wire) takes the
  same path. Vault, time-series and pinned queue collections keep their existing
  handling.
- **The storage profile is no longer a public choice.** `standard` is legacy
  read/write only and is never created again through a public path. A legacy
  `"profile": "standard"` request is accepted as an alias and creates a
  columnar collection (the response reports `columnar`). The CLI and GUI no
  longer offer a storage-profile selector, and the bundled clients no longer
  send one. Existing `standard`, columnar and sharded collections still open
  and serve unchanged.
- **One-shard atomic surface, multi-shard per-shard rules.** On a one-shard
  collection, multi-operation `write_batch`, `upsert` and unique indexes on a
  non-`_id` field run in the shard's single LMDB transaction and keep the plain
  columnar contract. With more than one shard the previous per-shard rules
  apply again (typed `partial_commit`, no cross-shard transaction).
- **Conditional subscriptions run outside the writer (behavioral).** The writer
  no longer evaluates subscription filters, counts, finds or aggregations.
  `insert`/`update`/`delete` only append the normal collection change event (or
  the lightweight trigger). `create_subscription` stores one logical rule,
  enables the collection outbox with complete before/after documents, and
  returns; `renew_subscription`, `delete_subscription` and `list_subscriptions`
  operate on that logical store. The old in-daemon/in-writer designs are not
  part of this behavior.
- **Automatic shard growth can pause writes.** During the short pre-publish
  delete phase of a grow, writes to that collection return the retryable
  `catalog_busy`; reads keep the old topology during the copy phase and retry
  during the delete phase.
- **Downgrade is not transparent for columnar/sharded data.** An older (0.38 or
  earlier) binary rejects a columnar/sharded collection with a typed
  format/unsupported error. A legacy `standard` collection remains readable by
  the old binary. See Migration below.

### Added

- **Automatic shard growth.** The daemon maintenance loop grows a sharded
  collection one shard at a time through the existing durable `add_shard`
  journal. Growth resumes after restart, backs off on failure, invalidates the
  daemon shard cache, pauses only that collection's writes with retryable
  `catalog_busy`, and emits `nonodb_auto_shard_*` metrics. The CLI
  `shard-add`/`shard-resume`/`shard-rollback` remains the offline fallback.

  | Variable | Default |
  |---|---|
  | `NONODB_AUTO_SHARD_GROW` | `1` |
  | `NONODB_AUTO_SHARD_TARGET_BYTES` | `8589934592` (8 GiB) |
  | `NONODB_AUTO_SHARD_GROW_PERCENT` | `70` (of the target, not the LMDB map) |
  | `NONODB_AUTO_SHARD_MIN_BYTES` | `1073741824` (1 GiB) |
  | `NONODB_AUTO_SHARD_COOLDOWN_SECS` | `3600` |
  | `NONODB_AUTO_SHARD_MAX_COUNT` | `16` |
  | `NONODB_AUTO_SHARD_INTERVAL_SECS` | `60` |

- **Automatic events, `watch` and webhooks on sharded collections.**
  `set_collection_events`/`get_collection_events` is one catalog value applied
  to every shard and kept across reopen, automatic grow and backup/restore.
  Sharded writes emit change events for `insert`, `insert_many`, `update`,
  `delete`, `find_and_modify`, TTL expiry and SQL `INSERT`/`UPDATE`/`DELETE`.
  The event commits in the **same shard LMDB transaction** as the document; the
  daemon drains it into the logical `_events` collection **at-least-once**
  (idempotent by event `_id`) and acknowledges the shard copy only after the
  root commit. Sharded `watch`/`/v1/watch` is served from those events with the
  event `_id` as resume token; `mode: "live"` is rewritten onto the logical
  outbox and auto-enables the permissive event config (configs with `once`,
  projection or restrictive filters are a typed refusal). Webhook rules observe
  drained events; threshold `count`/`sum`/`avg` bootstrap scans all shards once
  and deliveries keep the pinned `_webhook_deliveries` retry/backoff/HMAC/
  dead-letter/manual-retry contract. A sharded vault collection still refuses
  automatic events.
- **Automatic indexes on sharded collections.** The maintenance worker's
  automatic-index policy now uses the logical collection as the unit: readiness
  uses the total document count across shards and the per-shard index
  intersection. Creation and eviction fan out to **every** shard through
  `ShardedCollection::create_index`/`drop_index` and republish the catalog
  `indexes` metadata. A partial shard failure keeps its typed error and is
  retried; an automatic index is never left on only one shard. Only non-unique
  secondary indexes are created, and sharded vault collections are never
  auto-indexed. `auto-index.json` records whether each entry is sharded; version
  1 state files load unchanged.
- **Graph on sharded collections: online rebuild, jobs and replication.**
  Online (`"online": true`) `reindex_graph` on logical sharded collections
  scans each edge shard into its own resumable target adjacency generation,
  mirrors concurrent writes into both generations and swaps once after the last
  shard finishes. `graph_rebuild_status` sums per-shard progress and
  `cancel_graph_rebuild` drops partial target slots. Background graph-analytics
  jobs report `phase`/`done`/`total`, `export_graph_job` writes into a sharded
  target collection, and a fresh `set_graph` materialises both named collections
  through the one-shard sharded default instead of mixing engines. One-shard
  `update` and atomic `write_batch` append to the shard replication log in the
  same transaction, so replicas no longer miss edge updates and diverge graph
  adjacency.
- **Conditional subscriptions worker.** `workers/python/nonodb_worker.subscriptions_worker`
  is an external client that polls `_events`, matches logical rules, and
  evaluates `filter`, `count` and an arbitrary read-only `aggregate` pipeline
  through the normal client API. Cursors live in `_subscription_checkpoints`;
  durable `once` and `cooldown_seconds` state lives in `_subscription_state`.
  Delivery to `_events` (or a configured handler) is at-least-once and skips
  its own `subscription.*` events, so it cannot recurse. Sharding is invisible:
  global count and aggregation across shards use the ordinary logical
  collection.
- **Subscription rules** accept `aggregate` (supported read-only stages;
  `$out`/`$merge` are rejected), `cooldown_seconds`, and a persisted
  `created_at` so a new rule does not replay history.
  `create_subscription`, `renew_subscription`, `delete_subscription` and
  `list_subscriptions` are served on logical sharded collections and are no
  longer in the sharded unsupported matrix.
- **Sharded streams, first slice.** A sharded collection can back a stream and a
  consumer group tails it in one global order. `_seq` comes from one pinned
  counter in the root `META_DB` (never a shard's replication sequence). A write
  reserves an offset, writes the document to its shard, then publishes it; the
  deliverable head only advances over a contiguous prefix proven to exist on
  its shard. A claimed global `[from_seq, to_seq]` is one lease and one commit,
  and events are merged from every shard by `_seq`. `stream_stats` reports
  `allocated_seq` and `seq_gaps` next to `head_seq`. See
  `docs/sharded-streams-seq.md`.
- **SQL joins on sharded collections.** One `[INNER] JOIN` or
  `LEFT [OUTER] JOIN ... ON a.field = b.field` runs as `$lookup` + `$unwind`
  over all or routed shards. `LEFT JOIN` keeps unmatched rows; `WHERE`,
  `GROUP BY`, `HAVING` and `ORDER BY` may reference joined fields. A missing or
  non-sharded foreign collection returns typed `unsupported_operation`; mixed
  local/sharded joins are rejected. `explain_sql` reports `join_clause`,
  `join`, `merge`, `plan` and `targeted_shards`.
- **Sharded catalog v2 and registry sync.** `ShardCatalog` gains `schema`,
  `profile`, `state`, `routing_epoch`, per-shard state/rows, relative shard
  paths and `repair_required`, all `serde(default)` so legacy files load.
  Metadata-only `catalog_info`/`health`/`validate` work without opening a shard
  environment. After an offline reshard the daemon reconciles its `META_DB`
  registry copy from `catalog.json` on open (idempotent, fail-closed
  `registry_mismatch`), and catalog reads use `catalog.json` as the routing
  source of truth.
- **Sharded replication hardening and recovery.** Sharded writes are gated on
  role and quorum lease; divergent replicas rebuild state on rejoin; new
  sharded replica catalogs are published after shard bootstrap.
  `/v1/replication/prune` prunes every shard log, consumes per-shard ACK/min-ack
  cursors and returns typed `no_replica_acks`/`prune_partial`. Interrupted shard
  bootstraps resume at file level from `.bootstrap-progress`. A destroyed shard
  fails closed at the routed boundary with typed `unavailable_shard` (HTTP 503),
  and `nonodb-cli shard-restore <data-root> <collection> <shard>
  <backup-shard-dir>` restores exactly one shard offline, verifying its `_id`
  key range and rolling back on mismatch. Restore, import, stats and sharded
  PITR handle columnar-sharded catalogs and use each shard's physical
  `data_collection` for checksums.
- **Sharded MongoDB shadow reporting.** A `partial_commit` is reported as
  `outcome: "partial"` with `written_shards`/`failed_shards`; DDL is one
  operation per shard; typed unsupported commands are `outcome: "unsupported"`;
  periodic comparison records cross-shard count and stable `_id`-sorted
  checksum as `identical`/`differences`, never a silent skip.
- **Columnar storage and parity work.** Columnar collections keep full
  standard parity for CRUD, indexes, TTL, history, search, graph, aggregation,
  SQL, replication, backup, events, MongoDB wire, clients, CLI and GUI; sealed
  groups stream projected columns and bounded scans; secondary/geo/text/fuzzy/
  vector backfill, operational sidecars and point mutations are at parity; the
  canonical 100k benchmark records storage `0.485×`, batch insert `0.92×`, scan
  `1.63×` and aggregation `1.01×` versus standard. Materialized `$group`
  sidecars are built per shard with observable status before scans are allowed.
  `scripts/parity_gate.py` remains available as a manual tool; the legacy
  standard-vs-columnar parity gate is retired and no longer runs in CI.
- **Offline migration CLI.** `nonodb-cli migrate-collection` is new; see
  Migration.
- **Bounded `find` memory.** `find` estimates the result set against the
  process memory budget and returns `resource_exhausted` (HTTP 422) instead of
  ending in an OOM kill. Unbounded finds are capped by
  `NONODB_FIND_MAX_DOCS` (default 100000), time-series bucket scans check
  memory pressure, and `/v1/capabilities` exposes `limits.find_docs`.

### Changed

- `README.md` keeps the Redis/Kafka comparison table and links and now
  describes the columnar one-shard default and automatic shard growth.
- The bundled Python, Node.js, Go and Rust clients no longer send a storage
  profile on `create_collection`: the default and the legacy
  `standard`/`columnar` values are dropped, `vault`/`timeseries` remain feature
  profiles, and the Python/Node.js/Go helpers infer `timeseries` from settings.
- The GUI no longer shows a storage-type selector for new collections.
- `create_collection` response shape is unchanged (`profile: "columnar"`), but
  `list_collections`/collection info now include `sharded`, `shard_count`,
  `shard_key`, `catalog_version` and `health`.
- Sharded `write_batch`/`upsert` on a one-shard collection target the physical
  shard collection (`docs`) instead of creating a stray logical collection
  inside the shard environment; their events are remapped to the logical name
  during the drain.
- Automatic indexes are tracked per logical collection, including a sharded
  flag used by eviction after restart.
- **Fixed sharded parity issues.** Offline `migrate-collection` now creates the
  target as a sharded catalog with exactly one columnar shard instead of a plain
  root-store columnar collection; failures remove the target registration and
  shard directory. Sharded PITR snapshots and restores compute per-shard
  checksums against the physical shard collection (`docs`) while keeping the
  logical collection name in the manifest. Sharded TTL, cursor aggregation,
  document watch, hybrid limit (applied only after the global merge), catalog
  status reads (off the writer lock), graph analytics progress/export and
  `set_graph` engine consistency were aligned with the single-store contracts.
- **CI:** the openCypher TCK gate runs the standard, columnar (one-shard
  default) and sharded profiles; standard, columnar, 3-shard and 10-shard all
  measure 859/874 (98.28%) with zero known wrong results. The legacy
  standard-vs-columnar parity gate was retired by owner decision.
- Version bumps for this prerelease: Cargo workspace `0.39.0-rc.2`, Python
  client `0.39.0rc2`, npm client `0.39.0-rc.2`.

### Migration

- **Existing 0.38 databases open unchanged.** A 0.38 `standard` collection is
  still readable and writable in place; no automatic conversion runs at
  startup.
- **Convert one collection offline with the CLI:**

  ```
  nonodb-cli migrate-collection <data-dir> <source> [target] [--verify]
      [--drop-source] [--dry-run] [--json]
  ```

  The command copies visible documents, deleted-id history, indexes, TTL and
  history retention from a `standard` collection into a verified one-shard
  sharded columnar collection, comparing count, canonical checksum, index set,
  TTL settings and history sequence. The source is never modified and stays
  readable for rollback; it is dropped only with `--drop-source`. A failed
  target has its catalog registration and shard directory removed and the
  command exits non-zero with the typed error. `--dry-run` reports the document
  count without writing, `--json` emits the full report.
- **No online migration and no startup migration.** Plan a maintenance window,
  run `migrate-collection`, verify, then point clients at the new name.
- **Downgrade.** Keep a `standard` copy (or its backup) before upgrading if you
  may need to run a 0.38 binary: the old binary rejects columnar/sharded
  collections with a typed error, while `standard` remains readable. There is
  no in-place columnar→standard conversion in this release.
- Removed in v0.38 and still absent: the whole-document `vault` profile and
  `migrate_vault_fields`; use an `encryption` policy plus `tenant_field`.

### Known limitations

- **Growth does not rebalance.** Automatic growth adds one shard at a time; it
  does not rebalance existing skew, split a key range, drain a shard, or place
  shards on another host. There are no cross-shard transactions.
- **Multi-shard fan-out is partial.** A cross-shard or cross-collection
  `write_batch` stays a typed `cross_shard_atomicity_not_wired` refusal, and a
  multi-shard write failure keeps its typed `partial_commit`. There is no
  cross-shard data+event transaction. Growth does not re-encode existing data.
- **Sharded events/streams gaps.** A sharded `_events` collection cannot back a
  stream yet (`sharded_events_stream_not_wired`), `prune_stream` returns
  `sharded_stream_prune_not_wired`, and automatic event retention on sharded
  collections remains open. Non-live `watch` works on a sharded data collection
  and `mode: "live"` is rewritten through the logical outbox with the
  documented config restrictions (no `once`, projection or restrictive
  filters).
- **Sharded limits.** `$text` search, multi-shard `write_batch` and non-`_id`
  unique indexes are unsupported on multi-shard collections (typed errors). A
  bind mixing a sharded collection with a legacy root-store collection returns
  `sharded_graph_mixed_unsupported`. Graph on sharded collections is
  implemented (`set_graph`, `traverse`, `cypher`, online resumable rebuild,
  graph jobs/export and replication), and the openCypher TCK measures 859/874
  (98.28%) with `known_gap: 0` on standard, columnar, 3-shard and 10-shard
  profiles. SQL `UNION`/`INTERSECT`/`EXCEPT`, CTEs and write joins return
  `invalid_sql`.
- **Verification gaps recorded honestly.** 1M/overhead MongoDB shadow
  acceptance is NOT_RUN (no MongoDB upstream here). `gui_graph_test` is NOT_RUN
  locally (Playwright is available only in CI; CI is green). PITR WAL replay to
  a timestamp on a PITR-enabled fixture is NOT_RUN. The 1M `migrate-collection`
  `--verify` run timed out in the rc.2 gate window and is recorded as NOT_RUN.
- **Migration is offline and per collection.** There is no automatic or online
  migration, no bulk multi-collection migration command, and no rollback other
  than keeping/dropping the source copy yourself.
- **Large migrations are slow.** The copy is per document inside the offline
  command; a 1M-document `standard` collection took over 40 minutes and did not
  finish `--verify` inside the rc.2 gate window. Budget a maintenance window
  accordingly; a resumable/batched copy that keeps compacted columnar buckets
  is still needed.

## v0.38.0 - 2026-12-03

Encryption is consolidated into a single field-level `vault` profile, and
`find` on sealed time-series buckets is fixed for ISO-8601 time fields.

### Vault consolidation and tenant isolation

- **`vault` is field-level encryption only.** The profile requires an
  `encryption` policy, encrypts only the fields listed in that policy, and no
  longer stores the whole document as a single ciphertext.
- **`tenant_field` is mandatory.** It must name a declared clear string field,
  and every request must supply a matching `X-NonoDB-Tenant` header. Reads,
  writes, filters, history, get-version, aggregates, and rotations enforce the
  request tenant.
- **Per-tenant key rotation.** `rotate_vault_key` rotates one tenant at a time,
  supports `dry_run`, and leaves other tenants untouched. Rotation keys travel
  only in the `X-NonoDB-Key-Id` and `X-NonoDB-Key` headers as `old,new` pairs.
- **Legacy paths removed.** `vault_fields`, `migrate_vault_fields`, the
  whole-document vault implementation, and its public methods are gone. There
  is no compatibility migration from the old profile.
- **Clear and blind indexes.** Clear fields keep B-tree indexes; encrypted
  fields support equality blind indexes (`bidx`), including unique and compound
  indexes. Aggregation injects the tenant filter and rejects cross-collection
  stages, `$facet`, and `$expr`.
- **Unsupported vault paths fail explicitly.** `lookup`, `explain_lookup`,
  batch reads, watch, SQL, graph, and search/fuzzy/vector paths return a clear
  error instead of bypassing field-level encryption.
- **Clients and docs follow the new model.** The Python client accepts an
  `encryption` policy in `create_collection`; the API reference, CLI help, GUI,
  and operational docs describe only the consolidated profile.

### Time-series find

- **`find` now reads sealed ISO-8601 time buckets.** Sorted time-series reads
  use the generic bucket decoder instead of the open-bucket fast path, so a
  `metaField` filter no longer returns only the currently open bucket. The
  regression suite covers `find`, `count`, ascending and descending sort, and
  non-time-field filters over 4000 documents (#48).

### Breaking changes and upgrade notes

- The old whole-document `vault` profile and `migrate_vault_fields` are removed
  without a compatibility layer. Recreate vault collections with an
  `encryption` policy and a `tenant_field`.
- Vault policies without `tenant_field` must be updated before writes or reads
  succeed.
- Rotation requests no longer accept `old_key` or `old_key_id` in the body; use
  the `old,new` header pairs instead.

## v0.37.1 - 2026-12-02

Follow-up to v0.37.0 for the remaining #40 acceptance items and stream-cursor
safety.

- **`cursor_aggregate` supports `$group` over the same large datasets.** Source
  documents are streamed in `_id` batches into memory-bounded group state, so
  cursor grouping is not limited by `NONODB_AGGREGATE_MAX_DOCS`. A pre-group
  `$sort`, post-group `$sort`/`$limit`/`$skip`/`$count`, and projections are
  supported; `NONODB_QUERY_MAX_BYTES` still bounds group memory. A 175k-group
  pipeline that `aggregate` rejects completes through cursor pages.
- **`describe_collection` reports `last_ttl_run`.** The RFC 3339 timestamp is
  recorded by every time-series retention pass (primary and replica), and
  `get_collection_timeseries` returns it too.
- **Unsafe stream cursors are detected.** Caller-supplied `_id` values on a
  stream mark the collection unsafe even when they are syntactically valid
  26-character Crockford strings. `watch after=` then fails with
  `invalid_query`, and `watch` without `after` returns a migration warning
  instead of a silently incomplete page.
- **Regression coverage.** `scripts/cursor_aggregate_test.py` exercises a
  streamed `$group` under a low `NONODB_AGGREGATE_MAX_DOCS`; the time-series
  and watch-id scripts assert `last_ttl_run` and caller-id rejection.

## v0.37.0 - 2026-12-02

Reliability and ingest release for the issues found while loading 175k-document
time-series data: aggregation is memory-bounded, collection creation rejects
typos, time-series profiles survive create/drop consistently, and watch cursors
no longer fail silently.

- **Aggregation is bounded and failure is visible.** Group builds now stop at
  `NONODB_AGGREGATE_MAX_DOCS` (default 100,000 groups) or
  `NONODB_QUERY_MAX_BYTES` (default 64 MiB, max 1 GiB). An overrun returns
  `resource_exhausted` (HTTP 422, `cursor_aggregate` unsupported) instead of
  consuming memory until the daemon restarts, and the panic hook now logs a
  `daemon panicked` line with its location. Selective `$match` pipelines still
  aggregate large collections.
- **`create_collection` validates its fields.** Unknown options such as
  `type` or `timeField` now fail with `invalid_query` instead of silently
  creating a standard collection. HTTP and CLI time-series creation both
  initialize the bucket index and report `ttl_seconds`; `describe_collection`
  exposes the stored profile, TTL, stats, and indexes; dropping a collection
  clears its profile so the name can be recreated. `expire-after` is honored as
  `ttl_seconds`.
- **Ingest helpers.** `insert_many` accepts `ignore_duplicates` and reports
  `inserted`/`skipped`; `delete_many` is an alias for `multi: true`; and
  `create_indexes` accepts MongoDB-style field pairs. That enables compound
  unique indexes such as `(metaField, timeField)` for time-series collections.
- **Watch waits and cursors.** `wait_ms` is an alias for `timeout_ms`, the
  effective ceiling is `NONODB_WATCH_MAX_WAIT_MS` (default 30,000 ms), and the
  response reports `waited_ms`. Stream collections that contain legacy 0.35
  UUID ids now return a migration warning, and an unsafe `after` cursor fails
  with `invalid_query` instead of silently losing or reordering events.
- **CLI discovery.** `help <command>` and `<command> --help` now print the full
  option list with defaults and an example, `help --search <term>` searches
  command help, and `capabilities.schema_version` is `2` with every `limits`
  entry carrying `value`, `unit`, `scope`, and a one-line `hint` describing the
  failure and workaround. `docs <term>` and `help --search <term>` also search
  the compressed Markdown documentation embedded in the CLI (`docs/**/*.md`
  and `README.md`, not `CHANGELOG.md` or `articles/`), so docs and command help
  ship as one offline source of truth without a daemon.
- **Tests and docs.** New HTTP end-to-end checks:
  `scripts/aggregate_memory_test.py`, `scripts/timeseries_create_test.py`,
  `scripts/timeseries_ingest_test.py`, `scripts/watch_wait_test.py`, and
  `scripts/watch_id_test.py`, and `scripts/cli_help_test.py`. `docs/api.md`, `docs/cli.md`, `docs/streams.md`,
  `docs/operations.md`, and the roadmap document the limits, errors, and
  0.35 stream migration.

## v0.36.0 - 2026-11-29

Streams operations and durability release: an operable streams console, pause/seek/health, cheaper interval-synced `relaxed` durability, offset-ordered stream ids with ~14x less write amplification, and a Redis Streams/Kafka comparison benchmark.

- **`NONODB_SYNC_INTERVAL_MS` makes `relaxed` durability actually cheap.** LMDB sync
  flags are environment-wide, so the previous `MDB_NOMETASYNC` setup still synced
  data pages on every commit: `relaxed` measured within noise of `full` (~0.85 ms
  per commit on ZFS, ~1.2k single-document writes/s). With the interval set, the
  environment runs `MDB_NOSYNC` and a background syncer calls `mdb_env_sync` every
  N ms - and once more on a clean shutdown - while `full` requests keep syncing
  themselves per commit. One insert per request through `scripts/loadgen.rs`:
  794 -> 1 280 req/s on a quiet disk (8 connections: 3 560 -> 4 762), and 22 -> 3 141
  req/s when another job pushed `fsync` to ~40 ms. Batched ingestion is unaffected
  (it is disk-bandwidth bound, not sync bound). The loss window is one interval and
  is documented. New metrics: `nonodb_sync_interval_runs_total`,
  `nonodb_sync_interval_ns_total`. `scripts/durability_test.py` verifies the ladder
  with `SIGKILL`, and `scripts/loadgen.rs` measures the server instead of the
  GIL-bound Python client.
- **Stream documents get offset-ordered ids, cutting write amplification ~14x.**
  LMDB keys documents by `_id`, so a generated UUID v4 scattered every insert over
  a random leaf page: 50k events of 159 bytes at 1 000 per batch wrote 272 MB
  (5.71 KB per event) and ran at 15 100 events/s. Generated ids are now derived from
  the writer-assigned `_seq` (26-char Crockford, same timestamp prefix as `_events`,
  kept non-decreasing so a backward clock step cannot invert the order), so inserts
  append: the same run writes 20 MB (0.41 KB per event) at 47 600 events/s.
  `insert_many` also reserves its offset range in a single meta write instead of one
  per document. Supplied `_id`s and non-stream collections are unchanged; generated
  stream ids still parse as their creation time, which is what age retention uses
  when a document has no `created_at`.
- **Streams console.** The GUI's Streams tab is now a console you can operate from:
  auto-refresh (2/5/15 s) with a pause switch and highlighted changes, stream and
  group selectors, group health cards with findings, in-memory trend lines for lag,
  in-flight, dead letters and redeliveries, a leases table (member, range, expiry),
  dead-letter paging with group filter, bulk retry/drop and JSON/CSV export,
  one-event preview by `_seq` with copy-as-curl, retention editing on an existing
  stream, stream deletion, and a panel for the `stream_*`/`sync_*` counters. Group
  rows deep-link to the documents view filtered to the unread `_seq` range.
- **`stream_stats` lists leases.** Each group now carries the ranges behind its
  `inflight` counter — member, `from_seq`/`to_seq`, attempts and `expires_at`
  (capped at 200 ranges with `leases_total`/`leases_truncated`) — plus
  `expired_leases` and `paused`. Read scope, no extra request.
- **`stream_dead` filters and pages.** It accepts `group`, `limit` and `offset`,
  sorts by stream/group/offset for a stable page, and returns `total` before
  paging. An unknown collection answers an empty page instead of `not_found`.
- **`stream_health`.** A read-only verdict per group (`ok`/`warn`/`critical`) with
  findings: `truncated_below_committed` (critical), `group_stalled` (warn at 60 s,
  critical at 300 s), `expired_leases`, `lag_growing`, `redelivery_storm`,
  `dead_letter_ratio`, `paused`. Rates compare consecutive calls because the server
  keeps no history: the first call reports state only, and `window_ms` says over how
  long a rate was measured.
- **Consumer group lifecycle.** `pause_stream_group` stops claims and commits
  (`stream_paused`, HTTP 409) while keeping leases, so resuming redelivers exactly
  the in-flight ranges; nacks still work. `update_stream_group` changes
  `max_attempts` for ranges claimed afterwards (in-flight leases keep their
  budget). `seek_stream_group` rewinds `earliest`/`latest`/`{"seq":N}` and discards
  leases and dead letters, and **requires** a paused group — a live group gets
  `stream_paused` instead of silently losing the batch it was processing. All three
  replicate with the group row, so a promoted replica keeps the pause and the new
  position; all three need `admin:<coll>`. CLI: `streams pause|resume|set|seek`. A paused group never dead-letters on a nack; an exhausted parked range is dead-lettered by the first recovery after resume.
- **Metrics.** `nonodb_stream_paused{database,stream,group}`,
  `nonodb_stream_pause_ops_total` and `nonodb_stream_resume_ops_total` are new, and
  `nonodb_stream_claims_total` now counts batches claimed through
  `claim_stream_group`, not only through the `watch` long-poll.
- **Streams benchmark and positioning.** `scripts/streams_bench.py` compares streams and consumer groups with Redis Streams 7 and Kafka 3.9 at matched durability, and `docs/streams-comparison.md` separates functional coverage from migration caveats. The README now presents event streams as the seventh everyday role, explicitly bounded to work queues and fan-out rather than a full broker.

## v0.35.0 - 2026-11-27

Streams and consumer groups release: writer-assigned `_seq` offsets, durable
group positions, range leases with redelivery and dead letters, offset-driven
retention, and CLI/GUI/metrics/docs support. The release also closes the
failover, authorization, and retention-safety gaps found during review.

- **Benchmarks.** `scripts/streams_bench.py` compares streams and consumer groups
  against Redis Streams and Kafka with the same payload and client, reporting
  throughput, round-trip latency, peak RSS, CPU, and disk per phase. Results and
  the caveats that matter are in `docs/benchmarks.md`.
- Fix stream failover and authorization: a promoted replica now resumes at the
  committed offset and redelivers ranges the old primary had claimed but not
  committed (the claim position is derived from leases instead of the replicated
  watermark). Consuming a group requires the new `consume:<collection>` scope
  (`admin` implies it), so a read-only credential can no longer claim a batch,
  let it expire, and have the janitor dead-letter it. An idle long-poll no longer
  opens a write transaction or appends a replication entry when the group is
  caught up.
- Fix stream retention safety: the age boundary only drops a contiguous prefix
  that is provably older than `max_age_ms`, using `created_at` (with a ULID `_id`
  fallback); a missing timestamp or an out-of-order one stops the boundary
  instead of deleting a fresh event. Streams over time-series or vault
  collections are rejected instead of delivering nothing. The lease janitor runs
  only on the primary and through the writer, so its offset advances and dead
  letters replicate. Consumer errors now return 409 (`stale_lease`,
  `commit_out_of_order`) and 410 (`stream_truncated`) instead of 500, and the
  dead-letter gauge counts events like `inflight` (`dead_ranges` added).
- Fix stream gaps: automatic change events written by the daemon into `_events`
  (collection event configs and subscriptions) now get `_seq` like direct
  inserts, so groups deliver the main outbox producer; and a retried dead letter
  can be committed after the group moved past it (the offset does not rewind).
- Fix stream correctness: `_seq` is now reserved for updates, pipelines, and
  find-and-modify (not just inserts), deleting a group drops its leases and dead
  letters so a recreated group starts clean, and a background maintenance tick
  (default every 60s, `NONODB_STREAM_PRUNE_INTERVAL=0` disables it) recovers
  expired leases and enforces retention without extra configuration. A partial
  commit inside a leased range is now rejected
  with `commit_out_of_order` (it used to mark the whole range done and skip the
  remaining events), retention that empties the window now raises
  `stream_truncated` for a lagging group instead of leasing deleted offsets, and
  `stream_stats`/`/metrics/prometheus` expose per-group `redeliveries`,
  `truncations`, and `commit_failures` counters.
- Add a `docs/use-cases/` section: task-oriented patterns with guarantees,
  limits and checklists — a financial ledger and payment processing page
  (per-account streams, atomic double-entry writes, strict per-account
  execution, idempotent handlers, dead letters, retention, reconciliation),
  plus "Replacing Redis Streams" and "Replacing Kafka" migration pages with
  concept mapping, code before/after, migration plans and honest limits.
- Add stream operations: `nonodb-cli streams list|create|groups|reset|dead|retry|drop|prune`,
  a Streams page in the local GUI (lag, in-flight, dead letters, reset, prune),
  and a stream metrics section in `docs/monitoring.md`.
- Add stream retention driven by offsets: events below the slowest group's
  committed offset (bounded by `max_events`, `max_age_ms`, and `min_seq_keep`)
  are dropped in batched, replicated passes (`prune_stream`, or the
  `NONODB_STREAM_PRUNE_INTERVAL` loop). A group behind the retained window fails
  with `stream_truncated` and records `truncated_below` instead of skipping
  events. `retention.max_bytes` is accepted but ignored.
- Add stream range leases: `watch` with `"mode":"group"` claims a contiguous
  range for a member, `nack_stream_group` releases it, expired leases are
  redelivered with an attempt counter, and exhausted ranges become dead letters
  (`stream_dead`, `retry_stream_dead`, `drop_stream_dead`) that no longer block
  the group. The committed offset advances only across a contiguous prefix, so
  several members share one group. `/metrics/prometheus` exposes
  `nonodb_stream_*` lag, in-flight, and dead-letter series.
- Add streams with server-side offsets and consumer groups over append-only
  collections. The writer assigns a reserved `_seq` to every insert in a stream
  collection; `create_stream`, `create_stream_group`, `watch` with
  `"mode":"group"`, `commit_stream_group`, `reset_stream_group`,
  `delete_stream_group`, `get_stream`, `list_streams`, and `stream_stats` expose
  offsets, lease-fenced commits, and lag. Group reads order by `_seq`, so
  out-of-order `_id` commits cannot reorder events and no overlap rescan is
  needed. Retention is stored and validated but not enforced yet; see
  `docs/streams-groups-plan.md` for the remaining phases.

- Wake continuous `/v1/watch` streams as soon as the writer commits instead of
  waiting for the idle poll interval, and send one buffered frame per poll page
  instead of one channel message per event. Delivered-event latency drops from
  about 52 ms to about 2 ms at p99, and draining a backlog through one stream is
  roughly 20% faster.

## v0.34.0 - 2026-11-27

Stable release focused on time-series collections, columnar compression, and a
measured comparison with TimescaleDB.

- Add `profile: "timeseries"` collections with per-series/per-window buckets,
  adaptive typed-column codecs, retention, compaction, indexes, SQL,
  aggregation, events, webhooks, replication, backup, CLI, and GUI support. See
  `docs/timeseries.md`.
- Add the reproducible 100k-row comparison with TimescaleDB, including ingest,
  range scans, aggregation, storage, operational tradeoffs, and reproduction
  commands. See `docs/timescale-benchmark.md`.

- Accept the documented time-series wire aliases `get_collection_timeseries`,
  `set_collection_timeseries` (with a `timeseries` payload), and
  `retain_timeseries`, alongside the canonical snake_case operation names.
- Recover an interrupted offline compaction from `data.mdb.before-compact` (or
  `data.mdb.compacting`) when `Store::open` finds no `data.mdb`, so a crash
  during the two-step rename cannot strand the database.
- Add a time-series settings argument to Python `create_collection` and Node.js
  `createCollection`, covering the required `timeField`.

- Add compact bucket locator indexes to time-series collections. Two
  directional keys (`series + window` and `window + series`) let `find`,
  `count`, ordered reads, and aggregation iterate bucket locators instead of
  scanning the whole collection; existing collections are backfilled once on
  `Store::open` from bucket keys alone.
- Time-series `count` on `metaField` + time filters reads only bucket headers
  and the time column/deletion bitmap, and ordered `find` with `skip`/`limit`
  walks locators and decodes only the blocks it needs. `explain` reports
  `index=bucket_locator` and `buckets_total`/`buckets_pruned`.
- Store per-bucket zone maps (numeric/time min-max) and 256-byte Bloom filters
  in bucket format v3, so filters on non-key columns are rejected before
  decoding. Existing v1/v2 buckets stay readable; `reencode` upgrades them.
- Replace per-row time-series secondary index entries with per-bucket posting
  lists (value + locator + seq bitmap). The `symbol_ts_recent` index shrank by
  about 63% versus the old per-row format, while unique indexes check
  `(locator, seq)`.
- Add materialized hourly and daily OHLCV rollups in `tsr:<collection>` for
  `$group` downsampling with `$first`/`$last`/`$min`/`$max`/`$sum`. Inserts keep an existing
  rollup current, while updates, deletes, and retention invalidate it; partial boundary windows are filled from
  raw rows (or hourly rollups for daily queries). 30-day BTC/USD OHLC dropped
  from ~814 ms to ~5 ms.
- Time-series secondary indexes now drive `update`/`delete` filters as well as
  reads, unique indexes are enforced (including insert/update/upsert/reindex and
  reuse after delete), and retention removes index entries for reaped rows.
  Backfills stream bucket-by-bucket instead of materializing every row, so large
  collections no longer need one `all_docs()` vector in memory. Partial-index
  range predicates are also recognized when a query bound is at least as
  selective as the index predicate.
- Time-series `$out`/`$merge` targets write through the bucket writer, so
  indexes, events, replication, and synthetic ids stay consistent.
- Row-local time-series aggregation stages stream in batches
  (`NONODB_TS_AGG_BATCH`); a single `$group` stage streams all supported
  accumulators into one builder so downsampling does not materialize the range.
  `$sort`/`$limit` run on the group result; other blocking stages keep the
  materialized path.
- Buckets use block-column encoding (256 rows per block), so `find_by_key`
  decodes one block instead of the whole bucket. User-supplied ids use a small
  id-to-locator map instead of a collection scan. Old `NTB1`/`NTB2` payloads
  remain readable.
- Idle databases can be compacted online without restarting the daemon; active
  runtimes are left untouched until they finish, and deleted row values are
  cleared per bucket during rewrites.
- Add `Collection::insert_many_txn` with a time-series batch writer that
  resolves each open bucket once and flushes its pointer at the end of the
  transaction. A 100k-row load in 1000-row transactions improved from ~40.5k to
  ~49k rows/s; the daemon `insert_many` path and the benchmark use it.
- Speed up time-series single-row maintenance: `update`/`findAndModify` by a
  synthetic `_id` now restrict scanning to the bucket encoded in the id, and
  unsorted indexed reads stop after `skip + limit` rows instead of decoding all
  candidates. Add `/metrics` gauges for time-series rows, deleted rows, buckets,
  encoded/raw bytes, plus retention and compaction counters, documented in
  `docs/monitoring.md`.
- Keep synthetic time-series ids stable when a pending row is deleted or moved
  and the open bucket is later sealed: sealing now preserves sequence gaps as
  deleted bitmap rows instead of renumbering the surviving rows. Added a pending
  move test alongside the `findAndModify` index test.
- Run time-series retention automatically in the daemon for collections with
  `expireAfterSeconds`, via the single writer thread, and request compaction
  when deleted pages pass `NONODB_TS_COMPACT_THRESHOLD_MB`. The daemon compacts
  an idle runtime online; startup compaction remains the crash/disabled-fallback
  path. Added `compact_data_dir` in the core crate and retention/startup tests.
- Store time-series deletions as a per-bucket bitmap appended to the columnar
  payload instead of one 27-byte tombstone key per deleted row. `NTB1`
  payloads and legacy `0x03` keys remain readable and migrate into the bitmap on
  the next write, delete, retention, or seal. 10,000 deleted rows now cost about
  1.25 KB of bitmap instead of 270 KB of keys.
- Add `profile: "timeseries"` collections with bucketed columnar storage for
  IoT and event data. A bucket covers one series (`metaField`) and one time
  window; the meta value is stored once and every other field becomes a typed
  column encoded with the cheapest of delta, delta-of-delta, Gorilla XOR,
  dictionary, frame-of-reference bit packing, boolean bit packing, byte
  shuffle, and optional zlib per column. Open buckets append rows in O(1) and
  seal when full or when the window advances. `find`, `count`, `explain`,
  ordered lookups, replication, backup, and drop work. The bundled 100k-row
  benchmark stores 4.07 bytes/row, 45x smaller than raw JSON. See
  `docs/timeseries.md`.
- Add `update` and `findAndModify` update support for time-series collections:
  `$set`, `$inc`, `$mul`, `$unset`, `$rename`, update pipelines and upserts.
  Ordinary field changes rewrite the affected bucket in place and keep the
  synthetic `_id`; changing the time or meta field is a delete + insert and
  reports the new `_id` (`new_id` from `findAndModify`). Replication replays a
  move as delete + insert and pinned locators keep ids identical on replicas.
- Add non-unique secondary indexes to time-series collections. `createIndex`,
  `createIndexes`, `dropIndex`, `listIndexes`, and `reindex` backfill from
  bucket rows; inserts, deletes, updates, upserts, and replicated writes keep
  entries current, and `find`/`count`/`explain` use the planner
  (`index_used`, `access: index_scan`). Unique indexes are enforced on the
  same paths.
- Enable text, fuzzy, geo, and vector indexes on time-series collections,
  including `$search`, `$searchMeta`, `$vectorSearch`, fuzzy/vector search, and
  `$near`/`$geoWithin`. Backfills decode bucket rows, and inserts, updates,
  deletes, upserts, and replicated writes keep the search structures current.
- SQL statements (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `EXPLAIN`) now work
  on time-series collections. Selects reuse the bucket read path and planner;
  writes reuse the time-series update/insert/delete paths, so indexes and
  synthetic ids stay consistent.
- Run time-series aggregations with the full aggregation host, enabling
  `$lookup` (local/foreign and pipeline/`let`), `$graphLookup`, and
  `$unionWith` against document or time-series collections. Tests compare the
  results with the equivalent pipeline on a document collection.
- Time-series writes now feed change events, watches, persistent/live
  subscriptions, and webhooks. `_events` entries carry the decoded row and the
  new id when an update moves it; count thresholds use the normal `count` path;
  tests cover a live receiver and a webhook delivery with a `sum` threshold.
- Add `get_collection_timeseries`/`set_collection_timeseries` (native API and
  core `Store::timeseries_settings`) with validation and replication. Structural
  fields (`timeField`, `metaField`, `granularity`) can only change on an empty
  collection. The MongoDB wire `create` command now accepts the standard
  `timeseries` object.
- GUI: the New collection dialog supports the `timeseries` profile (required
  time field plus meta field, granularity, compression, and expiry), and the
  collection settings panel shows bucket statistics, deleted rows, and
  compression sizes. Compression/bucket/expiry settings are editable; the
  structural fields are read-only once rows exist.
- CLI: add `create-collection` (including `--profile timeseries` with
  `--time-field`, meta field, granularity, compression, and expiry) and
  `get-collection-timeseries`/`set-collection-timeseries`, which read and merge
  settings through the daemon socket.
- Add aggregation and retention for time-series collections. `aggregate` now
  decodes buckets through the time-range-pruned find path and runs the normal
  in-memory pipeline, so `$group`/`$bucket` downsampling works. The new
  `retain_timeseries` write op (replicated as `time_series_retain`) drops whole
  old buckets by key without decoding columns and only rewrites the boundary
  bucket. Add `examples/timeseries_bench.rs` with write/read/aggregate/retention
  latency percentiles and a standard-collection baseline.
- Route replicated time-series inserts through the bucket writer instead of the
  unused `coll:<name>` database, and replicate `retain_timeseries` as
  `time_series_retain`. Replicas now produce byte-identical documents, including
  synthetic `_id`s, which is covered by a two-store replication test. Add
  `examples/timeseries_space.rs`: 100k rows occupy 1.02 MB compacted (10.69
  B/row) versus 41.59 MB (436.1 B/row) for a document-per-row collection, with
  the LMDB high-water caveat documented. The benchmark now also measures
  secondary-index creation/lookup, `$set` updates, SQL `GROUP BY`, bitmap
  deletes, and compaction.
- Add `delete` and `findAndModify(remove: true)` for time-series collections.
  Sealed buckets never renumber rows, so synthetic `_id`s stay valid; deleted
  rows are tracked in a per-bucket bitmap and a pure `_id` delete goes straight
  to the row locator. `find`, `count`, `find_by_key`, aggregation, and
  `verify_data_dir` skip deleted rows; `timeseries_stats` reports
  `deleted_rows`. Retention marks the boundary bucket instead of renumbering.
  Add `nonodb-cli compact <data-dir>` for offline in-place compaction
  (compacting copy + fsync + swap, with a `.before-compact` fallback), plus
  `Store::close()` so offline maintenance can reopen the environment in the same
  process.

## v0.33.0 - 2026-11-26

Stable release focused on graph traversal, read-only Cypher, and background
graph analytics.

- Add read-only Cypher execution through `cypher` and `Collection.cypher()`,
  including `MATCH`/`WHERE`/`WITH`/`UNWIND`, variable-length paths, shortest
  paths, optional matches, existential subqueries, and a bounded execution
  model. See `docs/cypher.md`.
- Add an openCypher TCK harness and CI regression gate. The pinned read-only
  baseline is 859/874 passing, with unsupported and known-gap cases reported
  explicitly.
- Add GDS-style procedures: `gds.pagerank.stream`, `gds.degree.stream`,
  `gds.connectedComponents.stream`, `gds.nodeSimilarity.stream`,
  `gds.labelPropagation.stream`, `gds.kCore.stream`, and
  `gds.degreeDistribution.stream`.
- Expand `graph_algorithm` with label propagation, k-core, and degree
  distribution; remove the hidden 1,000-node GDS cap and add configurable
  `max_nodes`, `max_edges`, `max_memory_bytes`, and `timeout_ms` budgets with
  explicit overrun errors.
- Add bounded background graph analytics jobs through `start_graph_job`,
  `graph_job_status`, `graph_job_result`, `cancel_graph_job`, and
  `export_graph_job`. Jobs support progress, cooperative cancellation,
  owner/database isolation, two concurrent runs per database, and atomic export
  with deterministic ids. Completed results are capped at 64 MiB each and
  128 MiB total; failed exports restore the result for retry.
- Add Python client helpers for Cypher, the new graph algorithms, background
  jobs, and result export.
- Add the reproducible 100k/500k/1M-node graph analytics benchmark and document
  its methodology, timings, and memory use.
- Fix graph metadata cleanup on `drop_collection`, enable the `$graphLookup`
  adjacency fast path, cap rebuild generations, and tighten Cypher string
  literal, operation, timeout, and memory-budget handling.
- Fix quadratic bulk deletion for collections with text or fuzzy indexes by
  batching tombstone writes into a single manifest update per index kind. A
  100k-document delete that previously timed out now completes in about 1.2 s.

## v0.32.0 - 2026-11-23

- Add graph search parity features: `all_shortest_paths` (BFS and weighted
  Dijkstra), `graph_match` for linear variable-length patterns with per-step
  filters, and `graph_algorithm` for bounded PageRank, degree centrality, and
  weakly connected components. Python client methods and the graph benchmark
  cover the new operations. See `docs/graph.md`.
- **Upgrade: plain indexes now index a missing field as `null`.** Run
  `nonodb-cli reindex <collection>` for every collection with plain indexes
  after upgrading. Existing plain unique indexes can fail to rebuild if several
  documents already share a missing/`null` key; resolve those duplicates first.
  Sparse and partial indexes keep their stored definitions.

- Store BSON regular-expression values (`$regularExpression`) as document data.
  They round-trip through the MongoDB wire listener, support `$type: "regex"`
  and exact `$eq` matching, and are deliberately excluded from secondary
  indexes. Malformed values return `invalid_regex`.

- Add client-side `lookup_join` helpers to the Python, Node.js, Rust, and Go
  clients. They attach matching foreign documents through chunked `lookup`,
  preserve local order and length, and align missing keys with null. See
  `docs/clients.md`.
- Add verified restore-in-place through the admin HTTP API and GUI. Preflight
  validates the backup manifest, checksum, decryption/decompression, and LMDB
  contents without changing live data; restore requires the exact
  `RESTORE <database>` phrase and records the operation in the audit log. The
  previous database is kept in `restore-safety/<database>-<timestamp>-<pid>`
  with `restore-info.json`, failures roll back automatically, and the response
  includes rollback instructions. Only non-default databases can be restored
  online; the default database still uses the offline CLI. See
  `docs/backup.md`.
- Add per-database storage quotas for data, indexes, history, and search/vector
  sidecars. `get_quota`/`set_quota`, `database_stats`, and
  `nonodb-cli quota` expose usage and limits; limits persist across restarts and
  can default from `NONODB_QUOTA_*`. Usage at 80% produces a soft warning, and
  growing writes that would cross a hard limit fail with `quota_exceeded`
  (HTTP 507) while deletes, drops, and pruning remain available. See
  `docs/quotas.md`.
- Add real sparse and partial index semantics. `sparse` now omits documents
  without the key instead of behaving like a plain index, compound sparse
  indexes skip only documents with every key absent, and
  `partialFilterExpression` limits index membership. Plain indexes now index a
  missing field as `null`, matching MongoDB, so a plain unique index allows only
  one missing/`null` key. Partial indexes are used by the planner only when the
  query repeats the predicate; hints that omit it fail instead of returning
  incomplete results. MongoDB-wire index DDL, `listIndexes`, and
  `scripts/nonodb-migrate.py` preserve both options.
- Add CRL and OCSP revocation checks for mutual TLS. CRL files/URLs refresh on a
  timer, OCSP answers are cached per certificate, and
  `NONODB_TLS_REVOCATION_FAIL_MODE` selects fail-closed (default) or fail-open
  when no source can decide. Revoked client certificates are rejected before
  registry authorization; metrics and docs cover refresh failures, revoked
  clients, and unavailable checks.
- Add opt-in point-in-time recovery through `NONODB_PITR_ENABLED=1`: periodic
  snapshots plus segmented WAL with replay to an RFC 3339/Unix timestamp during
  `nonodb-cli restore --to`. Retention prunes only WAL covered by a verified
  snapshot, hard size/age limits reject writes with `wal_full`, and per-database
  WAL metrics plus alerts report bytes, age, sequence, availability, and pruned
  bytes. See `docs/pitr.md`.

## v0.31.0 - 2026-11-23

- Add graph traversal over ordinary node and edge documents. A graph definition
  in `meta` drives native `out`/`in` adjacency slots maintained in the same
  transaction as every edge insert, update, delete, TTL expiry, and replication
  apply. Add `set_graph`, `get_graph`, `drop_graph`, `reindex_graph`
  (synchronous or online with generation swap and progress/cancel), `traverse`
  (BFS/DFS, directions, label/edge/node filters, `as_of`, projection, cycle
  markers, tree/flat output, node/edge/byte budgets, vector-search seeds),
  `neighbors`, `hybrid_search` vector+graph rerank, `shortest_path` (BFS or
  Dijkstra), adjacency-backed `$graphLookup`, Python client methods, and a lazy
  Graph tree in the GUI. Adjacency values store a compact summary instead of
  duplicating edge JSON; graph reads require edge-collection read scope and
  vault edge collections are rejected. See `docs/graph.md`.
- Remove orphaned `.dropped-*` database directories at startup. A failed
  `remove_dir_all` no longer turns an already-committed database drop into an
  error.
- Add aggregation `$convert` with `input`, `to`, `onNull`, and `onError`, plus
  `$toString`, `$toInt`, `$toLong`, `$toDouble`, `$toDecimal`, `$toBool`, and
  `$toDate`. `$lookup` pipelines using `let` and these expressions are covered.
- Add date-field TTL through `set_collection_ttl_after` and idempotent
  `backfill_collection_ttl` pages. MongoDB `createIndexes` with
  `expireAfterSeconds` and `scripts/nonodb-migrate.py` now map the indexed date
  field, backfill existing documents, and preserve the mode across restarts.
  Backfilled per-document expiry is replicated so replicas hide expired
  documents before any local sweep. Missing or non-date fields never expire;
  explicit `_ttl` still overrides.
- Add public `GET /v1/capabilities` with a versioned schema, feature flags, and
  limits. Expose it through `nonodb-cli capabilities` and the Python, Node.js,
  Rust, and Go clients.

## v0.30.0 - 2026-11-23

- Enforce TTL at read time by default. Expired documents are hidden from find,
  count, aggregation, SQL, lookups, cursors, search, and MongoDB-wire reads
  immediately at `_ttl_at`. Search paths over-fetch to fill limits, the read
  cache is capped at the next TTL deadline, and replicated documents carry
  their TTL metadata. `NONODB_TTL_STRICT_READS=0` restores legacy visibility.
- Preserve automatic collection delete events for TTL expiry when strict TTL
  reads hide the document before the sweeper runs.
- Turn the GUI SQL console into a **Playground** with SQL and JSON modes. JSON
  mode runs any `/v1/exec` request, offers find/aggregate/search/SQL/insert
  templates, formats requests, renders array results as tables, and keeps
  separate SQL/JSON history.
- Add unified `search_all` with lexical, fuzzy, vector, and hybrid modes,
  reciprocal-rank fusion, filters, pagination, and `_score`/`_sources`
  metadata. Add a `$search`/`$searchMeta`/`$vectorSearch` compatibility subset
  to aggregation pipelines plus Python/Node.js/Rust/Go/CLI helpers and Atlas
  migration documentation.
- Add native asynchronous webhooks: filtered HTTP delivery with `count`, `sum`,
  and `avg` thresholds, edge-triggered `once`, cooldown, HMAC-SHA256 signing,
  idempotency keys, durable retries/dead-letter, API/CLI management, and a GUI
  for rules and deliveries. Filters and aggregates are evaluated outside the
  writer; the writer only appends the normal change event.
- Sort missing and `null` values first, matching MongoDB's BSON ordering for
  both ascending and descending sorts. This fixes different `skip`/`limit`
  pages after a MongoDB migration.
- Resolve `$in` on `_id` and indexed fields through direct primary-key gets or
  an index range union instead of a full collection scan. Cursor pagination
  preserves the indexed path for `$in` filters.
- Commit MongoDB wire `insert_many` batches in one transaction. Ordered and
  unordered partial-success behavior is preserved when a duplicate forces the
  fallback path.
- Translate MongoDB `createIndexes` `expireAfterSeconds` into insertion-based
  collection TTL and accept `sparse` as a compatibility no-op for unique
  indexes.
- Add `scripts/nonodb-migrate.py` for quiesced MongoDB-to-NonoDB migration with
  index/TTL discovery, Extended JSON conversion, batched inserts, checksums, and
  a JSON report.
- Add an opt-in MongoDB wire shadow mode (`NONODB_MONGO_SHADOW_URL`) that mirrors
  successful writes to MongoDB and logs reply differences as JSONL. This is a
  prototype, not a production proxy.
- Add `nonodb-cli restore --to <timestamp>` for selecting the newest periodic
  snapshot at or before a recovery time, with explicit no-WAL-PITR semantics.
- Add offline `nonodb-cli branch` for independent CI/test database clones. It
  uses Linux FICLONE or macOS clonefile when available, falls back to a full
  copy, preserves search/vector sidecars, rebuilds missing sidecars from
  data-only snapshots, and supports `--force`, `--verify`, and `--no-sidecars`.

## v0.29.1 - 2026-11-22

- Accept BSON int32/int64 `_ttl` values through the MongoDB wire listener by
  parsing canonical Extended JSON integers in the TTL directive.
- Validate filters inside `$facet`, `$lookup`, `$unionWith`, `$merge`
  `whenMatched`, and `$graphLookup` sub-pipelines, so unknown operators fail
  instead of silently returning empty results.
- Update the Node.js MongoDB driver test for single-field text indexes.
- Update the replication control-plane test for the controlled exit-75 restart
  after `replication join`, so auth-registry replication is checked after the
  replica bootstraps.

## v0.29.0 - 2026-11-22

- Add `AsyncNonoDB` to the Python client for async `watch_once`, `watch`,
  `watch_stream`, and `watch_live` consumption, and document its use with
  FastAPI and other asyncio applications.
- Reject unknown filter operators in find/count/update/delete and inside `$expr`
  with `BadValue` instead of silently matching nothing. This closes the
  `$nor`/`$not` data-loss path where a typo could match every document.
- Accept MongoDB's canonical single-expression `$size` form
  (`{"$size": "$field"}`) in addition to the one-element array form.
- Document that a plain unique index has the same semantics as MongoDB's
  `unique + sparse`, including the explicit-`null` caveat.

## v0.28.0 - 2026-11-22

- Add opt-in SQ8/int8 ANN record encoding through
  `NONODB_VECTOR_ANN_QUANTIZE=sq8`. It cuts the 500k/384D sidecar from 741 MB to
  193 MB, but at that scale it did not reduce query latency and slightly lowered
  recall, so f32 remains the default.
- Parallelize IVF k-means training across up to 16 threads and let an explicit
  `NONODB_VECTOR_ANN_CLUSTERS` value select the target cluster count instead of
  only acting as a cap. A 500k/384D build with 4,096 clusters dropped from over
  20 minutes to 210 s; the default 707-cluster build takes 40 s.
- Add `scripts/vector_compare`, a reproducible harness comparing NonoDB exact
  and IVF vector search with Qdrant HNSW and Elasticsearch `dense_vector` HNSW
  on real MS MARCO passages and queries. On 500k passages with 384-dimensional
  MiniLM embeddings, NonoDB ANN reached recall@10 0.958 at 8.06 ms p50 versus
  2.26 ms for Qdrant and 4.47 ms for Elasticsearch at comparable recall. The
  exact NonoDB path took 346.86 ms p50.
- Read only segment format v3. Older v2 text segments are rejected instead of
  falling back to document-based phrase verification. The
  `NONODB_SEGMENT_POSITIONS` switch is removed; text segments always store
  positions. Rebuild old text indexes.
- Remove the legacy LMDB text/fuzzy search backend. Text and fuzzy definitions
  now always use immutable segments; the `SearchEngine` field, LMDB posting
  paths, `NONODB_SEGMENT_TEXT`, `NONODB_SEGMENT_FUZZY`, and the in-place
  migration startup options are gone. Search indexes now cover exactly one
  field, and MongoDB-style multi-field text keys and non-default weights are
  rejected. Rebuild or drop old search indexes before upgrading. Scheduled and
  CLI backups that include search sidecars still work.
- Fill missing exact BM25 statistics automatically at daemon startup instead of
  waiting for `NONODB_REBUILD_SEARCH_STATS=1`. The variable now supports
  `force` for a full recompute and `0` to disable the automatic fill.
- Include search sidecars in native CLI and scheduled backups by default.
  CLI backups accept `--without-search-sidecars`; scheduled jobs use
  `include_search_sidecars: false`. Age-encrypted jobs encrypt each sidecar
  file with the same recipient as the LMDB payload.
- Bump the vector ANN sidecar to format v2 with a checkpoint table per cluster.
  Queries split large clusters into checkpoint ranges and scan them across all
  cores instead of using one thread per probed cluster. The 100M benchmark drops
  from about 27 ms p50 to **5.4 ms** at the reader and **6.3 ms** through the
  daemon, with p95 **8.6 ms** / **9.3 ms** and recall@10 **1.0**. Sidecars in
  the old v1 format are incompatible and must be rebuilt once.
- Specialize vector distance loops by metric: cosine and dot no longer compute
  squared L2, and L2 no longer computes a dot product.
- Cache the memory-mapped ANN reader per sidecar and invalidate it when the file
  changes, avoiding a fresh 8 GB mapping and repeated page-table faults on every
  query.
- Skip empty IVF clusters when probing, so repetitive or very large vector
  sets return a full result set instead of occasionally returning no hits.
- Let `NONODB_VECTOR_ANN_PROBE` override the probe count at query time without
  rebuilding the ANN sidecar.
- Add `--with-search-sidecars` to `backup`/`backup-all`, and restore those files
  automatically so large segment and ANN indexes do not need a rebuild. Scheduled
  daemon backup jobs can opt in with `include_search_sidecars`; local, S3, and
  restic destinations include the derived files, while age-encrypted and
  collection-filtered jobs reject the option because sidecars are not covered
  by payload encryption.
- Make deep verification open and check segment-backed text and fuzzy indexes
  instead of reporting their LMDB postings as missing.
- Transfer search segment and vector ANN sidecars during replication snapshot
  bootstrap, with a rebuild fallback when a source file is unavailable.
- Run legacy search-index migration across all databases and allow limiting it
  with `NONODB_MIGRATE_SEARCH_COLLECTIONS`; skip migration on non-primary nodes.
- Fix segment BM25 top-k correctness around block pruning and score ties.
  Block skipping now decodes the next block instead of ending the posting list,
  stored `f32` maxima are rounded up before pruning, and equal-score results
  retain the lowest document ids.
- Store token positions in segment text files (format v3) and verify positive
  phrases from those positions, falling back to LMDB documents for legacy v2
  segments. Position data uses a per-segment term dictionary and compact term
  varint-encoded ordinals; set `NONODB_SEGMENT_POSITIONS=0` to omit positions
  and save space.
- Document the 100M vector ANN sidecar result and the 8.84M concurrent search
  benchmark.
- Add the HTTP/JSON `drop_collection` operation. It removes documents, indexes,
  history, TTL state, and search/vector sidecars through the single writer.
- Maintain exact live BM25 document count, total length, and per-term document
  frequency for segment text indexes. Updates and deletes adjust the statistics
  transactionally, so tombstoned and duplicate document versions no longer
  inflate scores. Add `NONODB_REBUILD_SEARCH_STATS=1` to fill missing statistics
  for existing segment indexes at startup; `NONODB_REBUILD_SEARCH_STATS=force`
  recomputes every index. Use `NONODB_REBUILD_SEARCH_STATS_COLLECTIONS` to limit
  a maintenance run to selected collections. A release-daemon validation on
  full MS MARCO measured p50 **4.60 ms**, p95 **29.58 ms**, p99 **60.83 ms**,
  and **116.4 qps**, within run-to-run noise of the previous approximate path.
  With 16/100 concurrent clients the same index reached **595.2/1,213.4 qps**.
- Make the immutable segment backend the default for newly created text and
  fuzzy indexes. Existing indexes keep their stored engine. Set
  `NONODB_SEGMENT_TEXT=0` or `NONODB_SEGMENT_FUZZY=0` to keep LMDB for new
  indexes.
- Plan segment fuzzy search from the rarest `3*d + 1` trigrams instead of
  merging every trigram posting list. On 808k real MS MARCO queries this moved
  p50 from 144.51 ms to **12.07 ms** and p95 from 279.97 ms to **21.76 ms**.
- Use exit status 75 for `NONODB_REPLICATION_EXIT_ON_GAP` restarts as well, so
  `Restart=on-failure` and Docker restart policies actually resync a replica
  after a replication log gap.
- Make `replication join` request a controlled restart with exit status 75 so
  snapshot bootstrap runs before the database reopens. Add
  `scripts/replication_join_test.py` covering join against an already-populated
  primary and post-bootstrap text/fuzzy/vector search.
- Add `NONODB_REPLICATION_BOOTSTRAP_TMP` for snapshot downloads and check free
  space before download/install, with an actionable error when the temp or data
  filesystem is too small.
- Rebuild missing text/fuzzy segment files and vector ANN sidecars on a replica
  after a replication snapshot is installed; add
  `scripts/replication_sidecar_test.py` covering snapshot bootstrap with
  segment-backed text/fuzzy indexes and a vector ANN sidecar.
- Add `rebuild_missing_search_sidecars()` and
  `NONODB_REBUILD_MISSING_SEARCH=1`. After a restore, the daemon can rebuild
  missing text/fuzzy segment files and vector ANN sidecars for every database
  from LMDB documents.
- Parallelize IVF sidecar construction and precompute centroid norms. The 10M
  build time fell from 236 s to 30.5 s; the 1M build fell from 38.7 s to 11.6 s.
- Add an optional memory-mapped IVF sidecar for vector indexes. On the 10M
  16D benchmark, p50 fell from 528 ms to 9.84 ms and p95 to 12.10 ms with
  recall@10 1.0 on a 20-query sample. Build with
  `NONODB_BUILD_VECTOR_ANN=1` and tune with `NONODB_VECTOR_ANN_PROBE`;
  vector writes are tracked in a small LMDB delta and merged into ANN queries,
  with exact fallback after 4,096 changed ids.
- Add an in-place migration from legacy LMDB text/fuzzy indexes to immutable
  segment indexes. Set `NONODB_MIGRATE_SEARCH_SEGMENTS=1` at daemon startup, or
  call `migrate_search_indexes_to_segment()` from the core API.
- Add `es_bench.py` and compare the 1M-passage segment backend with
  Elasticsearch 8.15. At 16/100 clients NonoDB delivered about 35%/41% more QPS
  with lower p50/p95; Elasticsearch was faster at one client.
- Add `msmarco_bench.py --clients N` for end-to-end daemon concurrency. On a
  fresh 1M-passage segment collection, 16 clients reached **1,407 QPS**; 100
  clients reached **1,326 QPS** with p50 **66.91 ms**, showing queueing rather
  than segment-search latency at high concurrency.
- Add `segment_bench --clients N` for reader concurrency measurements. On the
  8.84M segment, aggregate throughput scales from 175.6 QPS at one client to
  1,248 QPS at 16 clients, then plateaus at 64 clients without a daemon in the
  path.
- Use global BM25 statistics across all segment files and the delta: term
  document frequency, total documents, and average document length are summed
  before scoring, so scores no longer depend on which flushed segment a hit
  came from.
- Support single-field indexed filters on segment text and fuzzy indexes,
  including equality and range operators. Filter IDs are resolved through the
  existing LMDB index and applied while scoring segment hits, so filtered top-K
  results remain correct.
- Give matching phrases a score bonus on segment text indexes. Phrase
  verification and residual filtering still load only the segment candidates
  from LMDB.
- Support phrases, negative terms/phrases, and compound or non-indexed filters
  on segment text indexes. Candidate generation stays in the segment; only
  candidates are loaded from LMDB for final phrase/filter verification.
- Support compound and non-indexed filters on segment fuzzy indexes by
  verifying fetched fuzzy candidates against the filter when no exact index
  candidate set is available.
- Add full segment compaction: when tombstones exceed one quarter of the base
  segment, rebuild all live documents from LMDB into one segment and clear the
  delta and tombstones.
- Automatically compact flushed text and fuzzy segment suffixes once four
  segments exist. Compaction rebuilds the suffix from current LMDB documents,
  clamps tombstones to the compacted generation, and skips suffixes larger than
  200,000 documents.
- Memory-map immutable fuzzy value sidecars as well, and add
  `fuzzy_segment_bench` for reproducible short-string fuzzy measurements.
- Memory-map immutable segment files instead of issuing `pread` calls for
  every block header and posting block. On the full 8.84M MS MARCO segment this
  moved p50 from 7.34 ms to **1.83 ms**, p95 from 235.28 ms to **31.99 ms**, and
  single-client throughput from 24.9 to **145.6 qps**.
- Added `FuzzySegmentBuilder`/`FuzzySegmentReader`: trigram postings in the
  immutable segment format with a sidecar value store, bounded candidate merge,
  Levenshtein verification, and distance-ordered results. Wired fuzzy indexes
  into the daemon behind `NONODB_SEGMENT_FUZZY=1`, including durable delta,
  tombstone generations, flushes, create/update/delete, restart persistence,
  and exact-equality indexed filters.
- Wired the internal segment backend into the writer and daemon behind
  `NONODB_SEGMENT_TEXT=1`. New text indexes get a durable manifest, LMDB-backed
  delta, tombstone generations, synchronous 4096-document flushes, and
  create/update/delete support. The daemon search path serves simple,
  unfiltered native BM25 queries from segments.
- Added `SegmentSet`, an in-memory delta layer over immutable segments with
  tombstone generations. Updates replace base documents without hiding later
  flushed versions; deletes survive delta flushes. This is the write-side
  building block for the internal segment backend.
- Added the first internal immutable text-search segment backend
  (`nonodb-core/src/search_segment.rs`) and a standalone `segment_bench`
  example. It writes sorted term blocks, delta-encoded postings, and a compact
  term index without an external search engine. On the full 8.84M MS MARCO
  corpus it built in 397.5 s to a 1.43 GB segment and answered real queries at
  p50 7.34 ms / p95 235.28 ms / p99 404.37 ms with one client. Multi-term
  queries use a WAND-style upper-bound path when the rarest term is common;
  rare-term queries keep the rarest-first block-skipping path. The backend is
  not yet wired into `Collection::search`; block-max WAND is the next step for
  the p95 tail.
- Added `scripts/load_msmarco.py` and `scripts/msmarco_bench.py` and loaded the
  real MS MARCO passage collection for search validation. The 8.8M-passage load
  reached 89,010 docs/s. A 1M-passage BM25 index built in 156 s and real queries
  ran at p50 91.9 ms / p95 272.7 ms / p99 379.7 ms. The full 8.8M text index
  was stopped after 47 minutes at 3.76M documents because LMDB posting-tree
  build time kept growing; this reinforces the need for a block-based search
  sidecar such as Tantivy.
- Documented 10M, 100M, and 1B benchmark results, including the v0.27.0 raw
  `find` path on a 1B-document collection, and added `scripts/dense_bench.py`
  for reproducing the dense-document runs.
- BM25 multi-term queries now merge sorted posting-list cursors directly into
  the bounded top-K heap instead of materializing every hit as a `String`. On
  the 100M-document benchmark, two-term queries dropped from 185 s to 29.6 s and
  three-term queries from 286 s to 40.1 s.
- Text search with an exact equality filter now uses a usable secondary index as
  a prefilter before scoring. On the same 100M-document collection, a filtered
  BM25 query that previously timed out at 1800 s completed in 19.4 s.
- Single-term BM25 and unfiltered exact vector search now spread chunked work
  across `NONODB_SEARCH_WORKERS` threads and merge bounded per-worker top-K
  heaps. On the 100M-document collection, single-term BM25 dropped from 9.9 s
  to 4.2-4.4 s and exact 16D vector search from 6.7 s to 4.9-5.3 s. Multi-term
  BM25 remains on the streaming single-thread merge path.
- Fuzzy candidate selection now merges sorted trigram posting lists directly
  into a bounded 5,000-candidate heap instead of building a multi-million-entry
  `HashMap<String, u32>` and sorting every candidate. On the 10M-document
  collection, distance-1/2 queries dropped from about 17.4 s to about 2.2 s.
- Multi-term BM25 merge now reuses ID buffers and allocates a result `String`
  only when a document can enter the bounded top-K heap. New text indexes also
  store per-term document frequency, removing the extra posting-list scan used
  to compute `df`. On the 10M collection, two-term queries dropped from 2.67 s
  to 1.19 s and three-term queries from 3.57 s to 1.78 s.
- Added `scripts/search_scale_bench.py` and matching 1M/10M search benchmarks.
  On 1M, BM25 takes 46.5 ms for one term and 354 ms for three, exact 16D vector
  search takes 52.1 ms, and fuzzy distance 1/2 takes about 238 ms. On 10M the
  same operations take 454 ms, 3.57 s, 549 ms, and about 2.2 s respectively.

## v0.27.0 - 2026-11-20

### Highlights

- Plain `find` requests now use a raw JSON fast path when no projection,
  sorting, or index hint is required.
- `lookup` serves `_id`-only projections directly from the unique index.
- Long index builds expose progress through `index_status`.

### Added

- Added `CONTRIBUTING.md`, `SECURITY.md`, issue templates, and a pull request
  template.
- Added the `index_status` operation and Python `IndexBuild`/`Collection.index_status()`
  handles for observing long index backfills.
- Python `create_text_index`/`create_fuzzy_index` now default to at least a
  300-second DDL timeout and support `wait=False` for a non-blocking start.

### Changed

- Fixed the client-side default index-build timeout for `VaultDB`; vault
  `create_text_index`/`create_fuzzy_index` now use the wrapped client timeout.
- `lookup` now serves `_id`-only projections directly from the unique index;
  `fields=["_id"]` and `projection={"_id": 1}` no longer read or parse the
  stored document.
- Added a raw JSON fast path for plain `find` requests: documents without a
  projection, sort, or index hint are returned from stored bytes without a
  `Value` parse/reserialize round-trip. Filtered full scans reuse the original
  bytes after matching.
- Optimized BM25 lexical search for large posting lists. Single-term queries
  stream postings into a bounded top-K heap; multi-term queries merge sorted
  posting lists and score each document once without a shared score map.
- Benchmarked a 10M-document database with 1M text documents: p50 47–49 ms for
  one frequent term, 158 ms for two terms, and 270 ms for three terms.
- Added a 5M-text-document stress benchmark and deferred block-max WAND because
  the current direct top-K and list-merge paths are faster to ship and keep the
  release-size workload below 300 ms.

## v0.26.1 - 2026-11-19

### Highlights

- BM25 search on large posting lists is now practical: a frequent-term query
  on a 1M-text-document index measured p50 255 ms / p95 376 ms.
- Text postings store document length, plain queries skip per-candidate JSON
  parsing and tokenization, and ranking uses a bounded top-K heap.
- Added a getting started guide covering Docker Compose, prebuilt binaries,
  source builds, the first document, and core configuration.

## Completed implementation inventory

This inventory was moved out of `TODO.md` so that the backlog contains only
remaining work.

- [x] LMDB storage, collections, JSON documents, UUID `_id`
- [x] MongoDB-like filters, projection, sort, skip/limit
- [x] Insert, insert_many, update, delete, count
- [x] Update operators: `$set`, `$unset`, `$inc`, `$push`, `$pull`, `$pullAll`,
      `$addToSet`, `$setOnInsert`, `$each`, `$position`, `$slice`, `$sort`
- [x] Array update paths: numeric indexes, positional `$`, `$[]`,
      `$[identifier]`, and `arrayFilters`
- [x] Upsert with filter equality seeding and replacement upserts
- [x] Single-field, compound, unique, and covering indexes
- [x] Index-only sorted scans, range plans, index-backed count
- [x] Parallel full scans and parallel index backfill
- [x] Parallel unsorted scans with adaptive wave-based early exit
- [x] Primary-key `_id` range scans for find/count/update/delete
- [x] Raw JSON prefilter for simple string/bool equalities
- [x] Daemon-level read cache with commit invalidation
- [x] Opt-in automatic indexes for frequent read shapes with TTL cleanup
- [x] BM25 full-text search, diacritic folding, quoted phrases
- [x] Fuzzy search with trigrams and bounded Levenshtein distance
- [x] Unified multi-field search index definitions with weighted BM25
- [x] MongoDB wire `$text`: one text index, weights, phrase/negative clauses,
      `$meta: "textScore"`, find/count/distinct/leading aggregate `$match`
- [x] Read batches and atomic write batches
- [x] Ordered point lookups (`lookup`/`lookup_one`) by `_id` or a unique
      single-field/compound index, with covering projections, `_id` exclusion,
      key deduplication, response-size cap, and batch-client helpers
- [x] SQL over one collection: `SELECT` with `DISTINCT`, `WHERE`, `GROUP BY`,
      `HAVING`, aggregates including `COUNT(DISTINCT field)`, `CASE`, scalar
      functions, arithmetic, `ORDER BY`, `LIMIT`/`OFFSET`, positional
      parameters, `explain_sql`, and fast `find` path for simple selects;
      `INSERT`, `UPDATE` with document expressions, and `DELETE` through the
      single writer with per-statement atomicity; SQL CLI and shell, SQL
      metrics, slow-SQL logging, fuzz/restart/concurrency tests, all official
      clients, daemon/auth/cache/batch integration, and docs
- [x] External background jobs/schedulers through a normal `_jobs` collection:
      atomic claims, leases, retries, idempotent enqueue, Python worker helper,
      systemd unit, and docs; no daemon plugins or stored procedures
- [x] Document TTL with collection defaults, document overrides, background sweeps
- [x] BSON-compatible Extended JSON dates, indexed ranges, sorting, and unique constraints
- [x] Exact numeric comparison/indexing, Decimal128, special doubles, decimal arithmetic
- [x] Extended JSON `$numberInt`/`$numberLong`, `$type`, binary/UUID, ObjectId
- [x] `$regex`/`$options` with safe regex, compiled cache, anchored-index prefixes
- [x] Array query operators `$all`, `$size`, `$elemMatch`
- [x] Maintenance worker for TTL, per-collection history pruning, and automatic-index scheduling
- [x] Read-only aggregation subset (`$match`, `$group`, `$project`, `$sort`, `$limit`)
- [x] Daemon, Unix socket, TCP/TLS, bearer auth, uid/gid allow-lists
- [x] Mutual TLS with client certificate verification and allow-list revocation
- [x] Group commit, request limits/timeouts, metrics
- [x] Snapshots, online backup, restore, inspect, CLI
- [x] Python client, Docker, systemd, crash/concurrency/large-data tests
- [x] Planner: sort-only index scans, top-level `$or` index union, `$type` index ranges
- [x] Index-build progress in `/metrics` and a dedicated `NONODB_INDEX_TIMEOUT`
- [x] `find_cursor`/`aggregate_cursor` keyset pagination with `get_more`/`close_cursor`
- [x] Aggregation: consecutive `$match` fusion, terminal `$count` fast path, in-place stages
- [x] Aggregation: bounded top-K `$sort`+`$limit`, fused document-local stages,
      streaming leading `$group`, configurable `NONODB_AGGREGATE_MAX_DOCS`
- [x] Aggregation: `$lookup` with `let` variables, nested lookups,
      `$unionWith` with collection shorthand or a sub-pipeline,
      `$graphLookup` with depth, depth field, restrictions, and cycle detection,
      `$setWindowFields` partitions, document and range windows, ranking,
      `$shift`, `$expMovingAvg`, `$derivative`, and `$integral`,
      plus `$densify` and `$fill` numeric/date gap filling,
      and transactional `$out`/`$merge` write stages with unique-key matching,
      `let` variables, and `whenMatched` pipelines
- [x] Multikey indexes for arrays and dotted array paths, immutable-index
      metadata, indexed `$all`/`$elemMatch`, and multikey sort order
- [x] Unique multikey indexes: same-document duplicates allowed, cross-document
      duplicates rejected
