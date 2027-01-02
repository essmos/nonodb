## v0.39.0-rc.10 - compact index format v6 with smaller keys and numeric encoding

NonoDB 0.39.0-rc.10 introduces secondary index format version 6: compact tagged
`_id` suffixes with length trailers, empty values for non-covering indexes, and
a variable-length prefix-free order-preserving numeric encoding. This
substantially reduces index size with no steady-state query latency regression.
Indexes older than format 6 are ignored by planning, unique validation, and
index maintenance, and their stored data is left untouched until rebuilt by
`reindex`, an identical `create_indexes` call, or sharded
`create_index`/`create_indexes`. This release inherits all v0.39.0-rc.9 changes
(configurable columnar raw-row threshold, migration, raw-row stats, and the NS3
stats cache), all v0.39.0-rc.8 changes (glibc `malloc_trim(0)` memory watchdog),
and all earlier v0.39 prerelease changes.

### Highlights

- **Format 6 compact `_id` suffix.** Standard and columnar secondary index keys,
  and GeoJSON indexes on time-series collections, end with a compact tagged
  `_id` suffix followed by a length trailer: ordinary strings use `0x00` +
  UTF-8 bytes (empty strings and NUL bytes allowed), and ObjectIds use `0x01` +
  12 raw bytes. The trailer is a 1-byte length when the compact block is below
  `0xFF` bytes, otherwise a 4-byte little-endian length plus `0xFF`. An ObjectId
  id block shrinks from 36 bytes to 13 bytes plus trailer.
- **Empty value for non-covering indexes.** Format-6 standard, columnar, and
  time-series GeoJSON indexes without `include` store an empty value instead of
  duplicating the id in the JSON value; covering indexes keep the JSON value
  with `id` and `inc`, and the key also keeps the compact id suffix. Non-geo
  time-series inner indexes instead store posting bitmaps keyed by
  `[0x00, 0x00] ++ encoded value ++ 22-byte locator`; they do not use the
  compact id suffix or empty value.
- **Variable-length order-preserving numeric keys.** Numeric index key payloads
  moved from a fixed 39-byte scientific-decimal form to a variable-length,
  prefix-free exact decimal encoding: NaN `[0x00]`, -Infinity `[0x01]`,
  negative finite `[0x02]` + bytewise complement of the positive magnitude, zero
  `[0x03]`, positive finite `[0x04]` + 4-byte BE exponent adjustment + `digit +
  1` bytes + `0x00` terminator, and +Infinity `[0x05]`. Digit bytes are
  `1..=10`, so the `0x00` terminator is smaller than every digit byte; bytewise
  order equals numeric order, padded-zero comparisons match exact decimal
  order, `1`/`1.0`/`NumberDecimal("1")` still share a key, and `vb + 0xFF`
  stays a valid exclusive upper bound. Typical numeric keys drop from 40 bytes
  to 7-9 bytes.
- **`FORMAT_VERSION = 6` and migration/reindex behavior.** New indexes record
  format 6. Indexes older than format 6 are ignored by the planner, unique
  validation, and index maintenance; writes skip old-format index definitions
  so legacy key/value layouts are never mixed with format-6 entries. An
  explicit hint that names an old-format index returns an error (`uses an older
  format and must be reindexed`) instead of being silently ignored. Their
  stored data is left untouched until `nonodb-cli reindex <collection>` (or
  drop and recreate) rebuilds them. `create_indexes` with an identical
  definition also rebuilds an old-format index in the current format on a
  single collection, and sharded `create_index`/`create_indexes` rebuilds it on
  every shard.
- **Docs.** `docs/api.md`, `docs/architecture.md`, `docs/bson-types.md`,
  `docs/columnar.md`, and `docs/operations.md` document the format-6
  key/value layout, variable numeric encoding, non-geo time-series posting
  exception, old-index skip/hint error/reindex and rebuild behavior, sharded
  rebuild, id-only lookup `bytes_read` scope, and pre-1.0 Rust codec signature
  changes.
- **Benchmark on the `adinteligence` backup copy.** Rebuilding indexes with
  format 6 on a copy of the `adinteligence` backup reduced `pipelineruns`
  indexes from 250,712,064 to 166,580,224 B (-33.6%), `openailogs` indexes from
  21,000,192 to 10,891,264 B (-48.1%), and all indexes from 304,660,480 to
  199,622,656 B (-34.5%). Collection records were unchanged. Steady-state query
  latency was unchanged (sub-ms p50/p95 for steady-state point/range benchmark
  queries, excluding the 1000-document `find`, which is a few ms); `find` with
  projection equality over `limit(1000)` improved p50 3.412 -> 2.239 ms.
  Cold first-query bucket cache time (~9 s `pipelineruns` / ~2.4 s
  `openailogs`) was unchanged and is pre-existing. No production migration or
  deploy was performed.

### Fixes

Review findings on the format-6 feature branch were addressed in `56cf248`:

- **Sharded old-format rebuild.** Sharded `create_index`/`create_indexes` now
  treats an existing identical definition in an older format as a rebuild:
  each shard's old-format index is rebuilt in the current format, an already
  current-format copy is left untouched, and a partial failure reports which
  shards were rebuilt while keeping pre-existing indexes (never dropping them)
  in the current format. `storage_full` is propagated only when rollback is
  clean and no pre-existing index changed.
- **Lookup stats.** Id-only format-6 lookup hits now report the compact
  id-block bytes read in `bytes_read` instead of zero (falling back to the
  recovered id length for legacy layouts that have no decodable block), and the
  same accounting applies to sharded lookups. `docs/api.md` documents the wider
  `bytes_read` scope.
- **Allocation reduction.** Compact ids and numeric keys are appended in place
  (`id::push_compact_key`, `numeric::encode_ordered_into`, and `encode_value`)
  to avoid allocating a temporary `Vec` per index key. Public helpers
  `encode_compact_key`/`numeric::encode_ordered` remain for other callers.
- **Docs and tests.** Format-6 docs were qualified for non-geo time-series
  posting indexes; the hint error and pre-1.0 codec signature changes were
  documented. Tests were added for long and empty string ids, legacy compact
  columnar v5 indexes, legacy non-geo time-series posting indexes, legacy unique
  enforcement skipped until reindex, single `create_indexes` rebuild, sharded
  rebuild and partial rollback reporting, id-only lookup stats, and codec
  append-in-place behavior.
- **No pre-existing rc.9 limitation fixes are claimed.** The pre-existing
  limitations listed below are unchanged in this release; format 6 is an
  index-format feature and review-fix release, not a fix for those items.

### Breaking changes and upgrade notes

- **`FORMAT_VERSION` is now 6.** Indexes written by v0.39.0-rc.9 and earlier
  (format 5 and older, including legacy compact-columnar indexes and non-geo
  time-series posting indexes) are planner-skipped, skipped by unique
  enforcement and index maintenance, and not updated by writes; an explicit
  hint naming an old-format index returns an error (`uses an older format and
  must be reindexed`). Their stored data is left untouched until rebuilt.
- **Rebuild old indexes explicitly.** Run `nonodb-cli reindex <collection>` for
  every collection with secondary indexes after upgrading, or drop and recreate
  the index. On a single collection, calling `create_indexes` (MongoDB wire
  `createIndexes`) with an identical definition also rebuilds an old-format
  index in format 6. For sharded collections, use `reindex` (or sharded
  `create_index`/`create_indexes`), which rebuilds the index on every shard; a
  partial failure reports rebuilt shards and leaves already-rebuilt copies in
  the current format. Take a backup before reindexing production collections.
- **Pre-1.0 Rust helper signature changes.** Format 6 changed internal codecs
  exposed by `nonodb-core`: the public Rust helpers `append_index_id`,
  `decode_index_entry`, and `numeric::encode_ordered` signatures changed
  pre-1.0. External Rust callers must update to the new signatures; on-disk
  indexes written by older releases still require `reindex` (or an identical
  `create_indexes` call) to be rebuilt.
- **Lookup stats semantics.** `bytes_read` for id-only index lookup hits now
  counts compact id-block bytes (previously stored JSON value bytes). This is a
  stat-reporting change, not a wire format break.
- **No default collection or HTTP behavior break.** Index key/value encoding
  changes only after an index is rebuilt in format 6. Index definitions report
  `format: 6`; no new API fields were added beyond the format number. Client
  package versions match the release: Python `0.39.0rc10`
  (`client/pyproject.toml`, `client/nonodb.py`) and npm `0.39.0-rc.10`
  (`client/node/package.json`). No client source or wire protocol changed.
- No production migration or deploy is part of rc.10 release prep; the
  benchmark ran on a copy of the `adinteligence` backup, not production.

### Configuration and documentation

No new environment variables, settings, or config keys are added in rc.10.
Existing rc.9 columnar settings (`raw_row_threshold_bytes`, bucket limits,
compression, storage, memory budgets) keep their defaults and APIs.

Documentation changed:

- `docs/api.md` — format-6 index key/value layout, variable numeric encoding,
  old-index planning/unique/maintenance/write skip and hint error, `reindex`/
  `create_indexes` rebuild notes, format `6` in responses, and `bytes_read`
  scope for id-only lookup hits.
- `docs/architecture.md` — format-6 compact id suffix/length trailer, empty
  non-covering values, variable numeric encoding, non-geo time-series posting
  keys, and index compatibility/skip behavior.
- `docs/bson-types.md` — index compatibility section updated for format 6
  (compact ids, empty values, variable numeric keys, posting exception, old
  index skip/scan fallback, hint error).
- `docs/columnar.md` — columnar format-6 key/value notes and old-format
  columnar index skip/reindex behavior.
- `docs/operations.md` — upgrade/reindex runbook for format 6, sharded
  rebuild guidance, and pre-1.0 Rust codec signature note.

### Validation

Full local gates on the rc.10 prep tree (`PATH=/root/.cargo/bin:$PATH`; full
record in `.pi/rc10-gates.md`):

- `cargo fmt --all -- --check` — PASS.
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — PASS.
- `cargo test --locked --all-targets --all-features` — PASS on the final
  release-prep code (`50c1e12`, source-identical to `56cf248`): 166 blocks,
  1412 passed, 0 failed, 0 ignored.
- `python3 -m compileall -q client scripts` — PASS.
- `python3 scripts/security_check.py` — PASS: 23 passed, 4 known hardening
  warnings, 0 failed (malformed-JSON envelope, operation-enum exposure, missing
  nosniff on `/healthz` and `/metrics`).
- `cargo test -p nonodb-cli --bin nonodb-cli --locked "docs::tests::"` — PASS:
  3 passed, 0 failed, 0 ignored.
- `cargo metadata --locked --no-deps` — PASS.
- `git diff --check` — PASS.
- Version grep sanity — PASS: no stale `0.39.0-rc.9`/`0.39.0rc9` outside
  `.pi/` and `CHANGELOG.md` after the rc.10 version bump.
- Benchmark summary (on a copy of the `adinteligence` backup, no production
  migration): `pipelineruns` indexes 250,712,064 -> 166,580,224 B (-33.6%),
  `openailogs` indexes 21,000,192 -> 10,891,264 B (-48.1%), all indexes
  304,660,480 -> 199,622,656 B (-34.5%); records unchanged; steady-state query
  p50/p95 unchanged and sub-ms for steady-state point/range queries (excluding
  the 1000-document `find`, a few ms); `find` projection equality `limit(1000)`
  p50 3.412 -> 2.239 ms; cold first-query bucket cache ~9 s / ~2.4 s unchanged
  (pre-existing).
- Cross-target builds (musl, macOS, Windows) are NOT_RUN locally; all passed
  in the Release workflow matrix `53305526279` and CI `53305538931`.
- Post-publication gates: Release `53305526279` PASS (8 assets, published
  2027-01-02T14:07:53Z); Docker `53305526338` PASS digest
  `sha256:82a86333f99fd2e11ccd8dbaecb0779f9f8dd5c9dc8dc530af87629c913181d1`;
  CI main `53305538931` PASS; LiveAPISec `53307088671` PASS; production
  deployed 2027-01-02 14:50:16 UTC healthy on `0.39.0-rc.10` (params unchanged,
  no collection reindex/migration). Full details in `.pi/rc10-gates.md`.

### Release assets

Release workflow published these 8 assets on 2027-01-02T14:07:53Z as
prerelease `v0.39.0-rc.10` (run `53305526279`):

- `nonodb-v0.39.0-rc.10-linux-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.10-macos-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.10-macos-arm64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.10-windows-x86_64.zip` and `.sha256`

(4 archives + 4 SHA-256 files.)

### Known limitations

- **Old-format indexes remain unusable until rebuilt.** Format-5 and older
  indexes are skipped by planning, unique enforcement, and writes; explicit
  hints on them error. Collections with secondary indexes need `reindex` (or
  identical `create_indexes`/sharded `create_index`) before queries can use
  them again. No production reindex was performed for rc.9 or rc.10.
- **`reindex` `invalid_id` for non-string/non-ObjectId `_id`.** `reindex`
  returns `invalid_id` for collections whose `_id` values are neither strings
  nor ObjectIds (observed on `contactmessages`/`scheduler_jobs` in the
  `adinteligence` backup). Those collections cannot be reindexed with the
  current reindex path; they were not migrated.
- **Time-series `posting_bounds` `0xFF` sentinel.** Time-series
  `posting_bounds` uses a `0xFF` upper-bound sentinel. This is a pre-existing
  robustness consideration for time-series posting index ranges and was not
  changed in this release.
- **Aggregate `$group` on segment-backed collections.** Requires the filtered
  sidecar; this is a pre-existing limitation and was not changed in this
  release.
- **Cold first query bucket decode cache.** The first query after opening a
  database pays bucket decode cache time (~9 s for `pipelineruns`, ~2.4 s for
  `openailogs` in the benchmark). This is pre-existing and unchanged by format
  6.
- **Benchmark scope.** The format-6 benchmark is not concurrent and not
  sharded; it exercises a single-process workload on a copy of the
  `adinteligence` backup. Storage/query numbers are from that copy only. No
  production migration was performed for rc.9 or rc.10.
- **Inherited rc.9 limitations (still apply).** rc.9 proof covered a single
  collection (`openailogs`) on the `adinteligence` backup copy and was not run
  inside a cgroup-limited container (host process limits only); larger
  collections or tighter production container limits can still exceed the
  memory guard, and offline compaction is recommended for production
  migrations. Point reads on migrated large rows are slower after compact-column
  encoding (rc.9 proof large-row p50 2.369 -> 3.060 ms, p95 3.560 -> 8.046 ms;
  small-row p50 1.130 -> 1.136 ms, p95 2.493 -> 2.951 ms). rc.9 did not attempt
  `pipelineruns` index/data bloat remediation (`data_bytes` 69,095,424 B
  remained; format-6 rebuild addresses indexes 250,712,064 -> 166,580,224 B on
  the backup copy only). Read-only `NS2` stats caches rescan on every stats call
  (writable handles upgrade once). Online compaction uses LMDB COW and can
  temporarily grow `data.mdb`; only offline compaction reclaims space, and
  `malloc_trim(0)` returns heap pages but does not shrink LMDB files. Online
  segment GC waits `NONODB_COLUMNAR_SEGMENT_GC_GRACE_SECS` (default 3600) and
  cannot detect a reader holding an LMDB snapshot longer than that grace;
  automatic sharded columnar compaction runs synchronously on that database's
  maintenance thread and holds the shard write transaction; native time-series
  and field-vault collections are not compacted by `compact_collection`; no
  rebalancing or cross-shard transactions; offline/per-collection migration;
  time-series string-only `_id`; live MongoDB/GUI/encrypted-host drills NOT_RUN
  in this environment; pre-existing CI timing flakes in Python graph tests and
  the parallel `NONODB_RESHARD_STOP_PHASE` test race remain tracked separately.
- **LiveAPISec.** rc.10 external scan passed (run `53307088671`, scan ID
  `6b3902a216ceab0c7c299db0`, 402 tests, findings info 5 / low 9); rc.9 scan
  also passed (scan ID `6b38c5a116ceab0c7c299dae`, 404 tests, findings info 5 /
  low 9). The exported CLI key expires 2027-01-03T12:26:04Z and must be renewed
  before expiry (see below and `.pi/rc10-gates.md`).

### Full changelog

https://github.com/essmos/nonodb/compare/v0.39.0-rc.9...v0.39.0-rc.10

### LiveAPISec.com

**PASS** — external API scan run automatically on push to `main` at commit
`3032995dc2c1e40bf7c37ea7d38c930af47c2f63`.

- Workflow: run `53307088671`
  (https://github.com/essmos/nonodb/actions/runs/53307088671), created
  2027-01-02T13:57:42Z, completed 2027-01-02T14:02:54Z; jobs `Check
  LiveAPISec configuration` and `External API scan` both success.
- Commit: `3032995dc2c1e40bf7c37ea7d38c930af47c2f63` (merge of
  `release/0.39` into `main`).
- Status: PASS — `--fail-on critical` passed; project
  `nonodb-security-audit` (`6af6da2889eb437432d729b9`).
- Scan ID: `6b3902a216ceab0c7c299db0` (completed).
- Tests run: 402; findings: `{"info": 5, "low": 9}` (14 total, 0
  critical/high/medium); raw targets 72, tested 25, completed targets 4,
  budget exhausted true.
- Report artifact: `liveapisec-report`, artifact ID `18468993819`.
- Key note: the exported CLI key expires 2027-01-03T12:26:04Z and must be
  renewed before expiry. A duplicate manual dispatch run `53308367286` was
  cancelled after this PASS run completed.
