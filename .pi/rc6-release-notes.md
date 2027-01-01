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

### Validation

- `cargo fmt --all -- --check` — clean.
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — clean.
- `cargo test --locked --all-targets --all-features` — passed (see `.pi/rc6-gates.md`).
- Targeted regressions for #56: columnar cache/generation/GC tests, `segment_storage`, `shard_ttl_compaction`, daemon maintenance/sharding/HTTP compaction tests, CLI `sharded_cli_ops` multi-database/mixed-profile tests.
- `python3 -m compileall -q client scripts`; Python client `0.39.0rc6`, npm package `0.39.0-rc.6`.

### Release assets

- `nonodb-v0.39.0-rc.6-linux-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.6-macos-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.6-macos-arm64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.6-windows-x86_64.zip` and `.sha256`

### Known limitations

- Automatic sharded columnar compaction runs synchronously on that database's maintenance thread and holds the affected shard write transaction for the rewrite; explicit `compact_collection` and writer-queued root compaction are available separately.
- Online segment GC reclaims retired files only after `NONODB_COLUMNAR_SEGMENT_GC_GRACE_SECS` (default 3600); a reader holding an LMDB snapshot longer than that grace window is not detectable.
- The other rc.5 known limitations are unchanged (no rebalancing or cross-shard transactions, offline/per-collection migration, time-series string-only `_id`, live MongoDB/GUI/encrypted-host drills NOT_RUN in this environment).
- Native time-series and field-vault collections are not compacted by `compact_collection`; they return typed unsupported errors (use the time-series compaction path).

### Full changelog

https://github.com/essmos/nonodb/compare/v0.39.0-rc.5...v0.39.0-rc.6
