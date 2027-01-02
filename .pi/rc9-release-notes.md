## v0.39.0-rc.9 - configurable columnar raw-row threshold and migration

NonoDB 0.39.0-rc.9 makes the columnar adaptive raw-row threshold configurable
per collection and adds safe migration plus visibility so large raw-row
collections can reclaim space. The default is unchanged:
`raw_row_threshold_bytes = 32768`, so existing collections keep the adaptive raw
layout. Setting the threshold to `0` disables the adaptive raw layout, and
compaction migrates existing adaptive raw rows (`KEY_RAW_DOC`) and legacy mixed
raw staging buckets (`KEY_BUCKET`) into compact column buckets/segments. This
release inherits all v0.39.0-rc.8 changes, including the glibc `malloc_trim(0)`
memory watchdog fix, and all earlier v0.39 prerelease changes.

### Highlights and fixes

- **Configurable `raw_row_threshold_bytes`.** Per-collection columnar setting
  with default `32768`, range `0..=1048576` (`MAX_DOCUMENT_BYTES`); `0`
  disables adaptive raw rows and values above `1048576` or negative values are
  rejected. Accepted in HTTP/socket APIs and `create_collection`/
  `get_collection_columnar`/`set_collection_columnar`, MongoDB wire
  `create`/`listCollections` (`rawRowThresholdBytes` accepted on the wire,
  with `raw_row_threshold_bytes` also accepted as the snake_case alias), and
  CLI (`--raw-row-threshold-bytes`, alias
  `--raw_row_threshold_bytes`) for both create and set.
- **Insert and batch behavior.** With the raw layout enabled, single large
  inserts write the already-encoded JSON into a per-row `KEY_RAW_DOC` sidecar,
  while small rows use the direct open-document path. Large batches default to
  a single raw staging `KEY_BUCKET` that sealing/compaction re-encodes; only
  single inserts write per-row `KEY_RAW_DOC` sidecars directly. With
  `raw_row_threshold_bytes: 0`, adaptive raw layout is disabled for both single
  inserts and batches, so large rows follow the compact column bucket/segment
  path.
- **Migration of existing raw rows.** Compaction migrates any raw row whose
  encoded size is below the current threshold, or every raw row when the
  threshold is `0`, into compact column buckets/segments. Existing `KEY_RAW_DOC`
  sidecars migrate through online `compact_collection`, offline
  `nonodb-cli compact` (root and sharded collections), and automatic
  maintenance; raw staging buckets containing eligible rows trigger one-shot
  maintenance without looping. A legacy mixed raw staging `KEY_BUCKET` that
  contains a threshold-large row is routed through full compaction in one pass,
  eliminating the staging bucket and moving large rows to `KEY_RAW_DOC`.
  Offline `nonodb-cli compact` now also compacts root (non-sharded) columnar
  collections with their current settings before the LMDB compacting copy, in
  addition to sharded collections.
- **Raw-row stats in API, CLI, and metrics.** `raw_bytes` and `raw_rows` are
  exposed in `get_collection_columnar` stats, `database_stats` collection
  entries (root and sharded), sharded observability/shard entries, JSON
  `/metrics` `columnar_collections`, Prometheus
  `nonodb_columnar_raw_bytes`/`nonodb_columnar_raw_rows` gauges, and
  `nonodb-cli inspect`. They count adaptive `KEY_RAW_DOC` sidecars only; raw
  staging buckets (`KEY_BUCKET` with a raw write header) and open rows are
  excluded.
- **NS2 to NS3 stats cache upgrade.** Columnar stats cache magic moved from
  `NS2` to `NS3` so older caches are rejected and rebuilt from a keyspace scan.
  A writable store persists the upgraded `NS3` cache once after releasing its
  read transaction so later reads use the cache; read-only inspection leaves
  the database untouched (including an `NS2` cache) and rebuilds from the scan
  on each call. This can change reported `id_bytes`/`logical_bytes` for
  pre-existing collections (observed on `pipelineruns` in the proof) while row
  counts stay unchanged.
- **Inherited rc.8 memory fix.** The Linux/glibc memory watchdog
  `malloc_trim(0)` arena trimming, synchronous RSS baseline, no-progress
  backoff, disabled-budget semantics, optional allocator `mallopt` knobs, and
  memory trim metrics are included. On the proof migration this reduced peak
  `RssAnon` to about 181.6 MiB (185,912 kB) versus about 1.175 GiB on the
  pre-rc.8 build without trimming.
- **Docs, tests, and review fixes.** Updated `docs/columnar.md`,
  `docs/columnar-large-json.md`, `docs/operations.md`, `docs/api.md`, and
  `docs/cli.md` with the setting, batching/single-insert semantics, migration
  runbook, offline compaction recommendation, stats, and cache behavior.
  Tests cover threshold defaults/aliases/validation, single/batch/legacy mixed/
  sharded/offline migration, threshold raise and zero, maintenance no-loop,
  writable and read-only NS2 cache behavior, API/CLI/Mongo settings, and
  stats/metrics. Review round 1 (`CHANGES` with P1/P2 findings) was addressed in
  `5c5c23a` (mixed raw staging compaction and legacy cache upgrade), review
  round 2 (`APPROVE` with P2 follow-up) in `0472714` (read-only NS2 fallback
  regression and docs wording alignment), and the migration memory guidance was
  corrected in `494538e`/`0d46b1b` to cite final-code proof behavior.

### Breaking changes and upgrade notes

- No default behavior, storage, wire, or API break. Defaults preserve the
  existing adaptive raw layout (`raw_row_threshold_bytes` = `32768`), bucket
  limits, compression, memory budgets, and allocator settings. New setting,
  stats fields, and cache format are additive; existing clients ignore unknown
  fields.
- Lowering `raw_row_threshold_bytes` or setting it to `0` does not rewrite data
  by itself: it only affects new writes and makes existing raw rows migration
  staging. Run one compaction pass (`compact_collection` online or
  `nonodb-cli compact` offline) to migrate. **Production recommendation: stop
  the daemon, take a backup, and run offline `nonodb-cli compact <data-dir>
  --db <database> --force`** rather than online compaction.
- Online `compact_collection` writes through LMDB COW: `data.mdb` can
  temporarily grow (proof: 1,266,683,904 B -> 1,327,345,664 B) and its memory
  use depends on collection size and the configured memory guard. Offline
  compaction requires the daemon stopped, shrinks `data.mdb` through the
  compacting copy (proof: 1,327,345,664 B -> 414,449,664 B), and reclaims
  retired segment files immediately (proof: 51 -> 49 files). See
  `docs/columnar.md`, `docs/columnar-large-json.md`, and `docs/operations.md`.
- `raw_bytes`/`raw_rows` are mutable live stats, not settings; they drop as
  compaction migrates sidecars and are `0` for non-columnar profiles. They are
  added to existing JSON responses and `database_stats` collection entries;
  clients must tolerate new additive fields.
- Old `NS2` stats cache behavior: upgrading an existing `NS2` cache
  recalculates reported `id_bytes`/`logical_bytes` to current stats semantics,
  so stats values may change on the first writable read (proof `pipelineruns`:
  `id_bytes` 24,210,552 -> 31,968,666, `logical_bytes` 54,939,396 ->
  62,588,493, records 432,009 unchanged). A writable store automatically
  upgrades and persists `NS3` once; a read-only store keeps the old cache
  untouched and scans on each stats call (slower until opened writable).
- Client package versions are bumped to match: Python `0.39.0rc9`
  (`client/pyproject.toml`, `client/nonodb.py`) and npm `0.39.0-rc.9`
  (`client/node/package.json`). No client source or wire protocol changed;
  HTTP/Mongo additions are optional. Existing clients continue without
  modification; verify published package versions after the release workflows.
- No destructive operations are part of migration or release prep. The release
  verification worked on a fresh extraction of the untouched backup; no data
  was deleted, and release prep did not push, tag, or deploy. Take a backup
  before any production migration.

### Configuration and documentation

| Setting / field | Default / range | Behavior |
|---|---|---|
| `raw_row_threshold_bytes` / `rawRowThresholdBytes` (Mongo) / `--raw-row-threshold-bytes` (CLI, alias `--raw_row_threshold_bytes`) | `32768`; `0..=1048576` | Rows with encoded size >= threshold use adaptive raw layout. `0` disables adaptive raw layout so new writes use compact columns; existing raw rows become migration staging for compaction. Values outside range are rejected. |
| `raw_bytes`, `raw_rows` | read-only stats; default `0` | Adaptive `KEY_RAW_DOC` sidecar bytes/count only; excludes raw staging `KEY_BUCKET` and open rows. Exposed in `get_collection_columnar` stats, `database_stats` `collections[]`, sharded observability totals/shards, JSON `/metrics` `columnar_collections`, Prometheus `nonodb_columnar_raw_bytes`/`nonodb_columnar_raw_rows`, and `nonodb-cli inspect`. |
| Columnar stats cache | magic `NS3` | `NS2` caches rebuilt from keyspace scan; writable store persists `NS3` once after releasing its read transaction; read-only leaves cache untouched and scans per call. |

No new environment variables are required. Existing columnar settings
(`bucket_max_docs`, `bucket_max_bytes`, `compression`, `storage`) keep their
defaults and APIs.

Documentation changed:

- `docs/columnar.md` — setting, stats, cache semantics, adaptive raw layout,
  migration section (`Migrating existing raw rows to compact columns`), and
  maintenance eligibility.
- `docs/columnar-large-json.md` — raw threshold default/`0`, batch vs single
  insert behavior, compaction migration, and stats scope.
- `docs/operations.md` — `Columnar raw-row migration` offline/online procedure,
  memory guidance, and verification checklist.
- `docs/api.md` — columnar setting in create/get/set, stats `raw_bytes`/
  `raw_rows`, `compact_collection` migration wording, Mongo
  `rawRowThresholdBytes`, and `database_stats` fields.
- `docs/cli.md` — `--raw-row-threshold-bytes` on create/set, inspect raw
  stats, migration/offline compact notes.

### Validation

Full local gates on the rc.9 prep tree (`PATH=/root/.cargo/bin:$PATH`):

- `cargo fmt --all -- --check` — PASS.
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — PASS.
- `cargo test --locked --all-targets --all-features` — PASS: 165 suites,
  1391 passed, 0 failed, 0 ignored.
- `python3 -m compileall -q client scripts` — PASS.
- `python3 scripts/security_check.py` — PASS: 23 passed, 4 known hardening
  warnings, 0 failed (malformed-JSON envelope, operation-enum exposure, missing
  nosniff on `/healthz` and `/metrics`).
- `cargo test -p nonodb-cli --bin nonodb-cli --locked "docs::tests::"` — PASS:
  3 passed, 0 failed, 0 ignored (27 filtered out).
- `cargo metadata --locked --no-deps` — PASS.
- Version grep sanity — PASS: no stale `0.39.0-rc.8`/`0.39.0rc8` outside
  historical `.pi/rc8-*` records and `CHANGELOG.md` history.
- `git diff --check` — PASS.

Hard proof summary (`.pi/adinteligence-proof-rc9-final.md`, included this
release; final-code binary built from `494538e`, code-identical to rc.9 except
docs/version metadata):

- Environment: fresh extraction of untouched
  `/home/docker/nono-fork-rob/adinteligence-nonodb-backup-2027-01-01.tar.gz`
  to `/tmp/rc9-proof-final-2027-01-01/root/adinteligence`;
  `NONODB_MAP_SIZE=4GiB`, `NONODB_MEMORY_LIMIT_BYTES=1369020936` (hard guard
  ~1,232,118,742 B).
- Baseline `openailogs`: 25,940 docs; raw 853,461,369 B / 10,230 raw rows;
  `data.mdb` 1,266,683,904 B; `seg/` 50,111,163 B (43 files); `search/`
  659,164 B (4 files); full scan 929,621,901 JSON B, aggregate SHA-256
  `3103a04c3e4649f4bf03de03d33ff85eba82b1ae0f513ac6d92d58766d77510d`;
  `pipelineruns` 432,009 docs.
- Migration: `set_collection_columnar` `{"raw_row_threshold_bytes": 0}` HTTP
  200; `compact_collection` HTTP 200 in **30.143 s**; memory sampler 301
  samples at 100 ms peak **RssAnon 185,912 kB (~181.6 MiB)** (peak VmRSS
  1,072,708 kB, RssFile 886,796 kB); no `resource_exhausted`, no errors; all
  396 HTTP requests returned 200.
- Online result: `data.mdb` 1,266,683,904 -> **1,327,345,664 B**; `seg/`
  50,111,163 -> **283,631,318 B (51 files)**; `raw_bytes`/`raw_rows` **0/0**;
  openailogs 8 sealed buckets, 0 open, `sealed_bytes` 233,393,945.
- Offline compact/GC: `data.mdb` 1,327,345,664 -> **414,449,664 B**; `seg/`
  283,631,318 (51 files) -> **276,756,166 B (49 files)**; `search/` 659,164 B
  unchanged; combined `data.mdb` + `seg/` **1,316,795,067 -> 691,205,830 B**
  (~625,589,237 B / ~597 MiB saved, **~47.5%**); payload 853,461,369 ->
  233,393,945 B (~3.66x smaller); `nonodb-cli seg verify` verified **1,948
  buckets** (exit 0).
- Post-restart parity: 25,940 docs; aggregate SHA-256 identical
  `3103a04c3e4649f4bf03de03d33ff85eba82b1ae0f513ac6d92d58766d77510d`;
  per-ID missing/extra/changed **0/0/0**; status success 25,856 / error 84
  identical; filtered count 25,856; `pipelineruns` 432,009 unchanged; raw
  **0/0**; map used 414,449,664 / 4 GiB.
- Point reads (large): before p50 2.369 ms / p95 3.560 ms; after p50 3.060 ms
  / p95 8.046 ms (small: p50 1.130 -> 1.136 ms, p95 2.493 -> 2.951 ms).
- Note: prior pre-rc.8 proof measured peak `RssAnon` ~1.175 GiB on `b42a160`;
  final HEAD with the rc.8 watchdog measured ~181.6 MiB (~1.0 GiB lower) with
  the same wall time/stats/content parity.

### Release assets

Release workflow produces (not yet built at release-prep time; built after
tag push):

- `nonodb-v0.39.0-rc.9-linux-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.9-macos-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.9-macos-arm64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.9-windows-x86_64.zip` and `.sha256`

(4 archives + 4 SHA-256 files.)

### Known limitations

- Proof covers a single collection (`openailogs`) on the `adinteligence`
  backup copy; it was not run inside a cgroup-limited container (host process
  limits only). Larger collections or tighter production container limits can
  still exceed the memory guard; offline compaction is recommended for
  production migrations.
- Point reads on migrated large rows are slower after compact-column encoding:
  proof large-row p50 2.369 -> 3.060 ms, p95 3.560 -> 8.046 ms (small-row p50
  1.130 -> 1.136 ms, p95 2.493 -> 2.951 ms). This is the storage/read-latency
  tradeoff of compact encoding.
- `pipelineruns` index/data bloat remains separate and was not modified in the
  proof (records 432,009; `index_bytes` 250,712,064 B, `data_bytes` 69,095,424
  B). Remediating that requires separate destructive/index-change consent.
- Old `NS2` stats cache with a read-only handle rescans on every stats call
  (performance cost only; database untouched). Writable handles upgrade once.
- LMDB COW/offline compact behavior: online compaction can grow `data.mdb`
  temporarily and does not shrink it; only offline compaction reclaims space.
  `malloc_trim(0)` returns heap pages to the OS but does not shrink LMDB files.
- Inherited limitations: online segment GC waits
  `NONODB_COLUMNAR_SEGMENT_GC_GRACE_SECS` (default 3600) and cannot detect a
  reader holding an LMDB snapshot longer than that grace; automatic sharded
  columnar compaction runs synchronously on that database's maintenance thread
  and holds the affected shard write transaction; native time-series and
  field-vault collections are not compacted by `compact_collection`; no
  rebalancing or cross-shard transactions; offline/per-collection migration;
  time-series string-only `_id`; live MongoDB/GUI/encrypted-host drills
  NOT_RUN in this environment; pre-existing CI timing flakes in Python graph
  tests remain tracked separately.
- LiveAPISec external scanning passed on the post-publication manual run (scan
  ID `6b38c5a116ceab0c7c299dae`, 404 tests, findings info 5 / low 9). The
  exported CLI key expires 2027-01-03T12:26:04Z; renew before expiry.

### Full changelog

https://github.com/essmos/nonodb/compare/v0.39.0-rc.8...v0.39.0-rc.9

### LiveAPISec.com

**PASS — EXTERNAL API SCAN COMPLETED.**

- Workflow run: `53279400733`
  (`https://github.com/essmos/nonodb/actions/runs/53279400733`), manual
  `workflow_dispatch` on `main` commit
  `6ab2d31708cb25e39307f15c139876368aacac45`, 2027-01-02 09:37:20–09:42:19
  UTC.
- Jobs: `Check LiveAPISec configuration` — success; `External API scan` —
  **success**.
- Project: `nonodb-security-audit` (`6af6da2889eb437432d729b9`), 72 endpoints,
  auth bearer; 1,007 Rust files scanned locally.
- **Scan ID: `6b38c5a116ceab0c7c299dae`**
- **Tests run: 404**
- **Findings: `{"info": 5, "low": 9}`** — 0 critical, high, or medium; no
  regression gate failure (`--fail-on critical`).
- Report artifact: `liveapisec-report`, artifact ID `18458042682`.
- Key used: the valid local CLI key from `/root/.config/liveapisec/config.json`
  exported to the GitHub `LIVEAPISEC_API_KEY` secret (org Ad's Org, scopes
  `projects:read`, `projects:write`, `scans:trigger`). **Expires
  2027-01-03T12:26:04Z** — renew it before expiry via the dashboard/device
  login.

Context: earlier rc.9 runs failed with `Unauthorized: API key expired` because
GitHub held a stale secret, or skipped the scan while the secret was
unconfigured. Replacing the secret with the valid CLI key and rerunning the
workflow produced this real external scan PASS; no code change was needed.

### Post-publication verification and deployment (added after tag)

This section records post-tag operations; the annotated tag body remains
immutable as originally created.

- Release workflow `v0.39.0-rc.9`: PASS — run `53208877363`, published
  2027-01-01 22:49:34 UTC, all 8 assets present (4 archives + 4 `.sha256`).
  Auto-generated title prefix duplication corrected to `v0.39.0-rc.9 -
  configurable columnar raw-row threshold and migration`.
- Docker image workflow: PASS — run `53208874071`, completed 2027-01-02
  00:07:38 UTC;
  `ghcr.io/essmos/nonodb@sha256:676144d9cec447c47e7df8a22fc2aa7c34f4892841223a97c91be9d37b4d1ffe`.
- CI on merged `main` (`546bbee`): PASS on attempt 2 (run `53208882103`).
  Attempt 1 failed only on the pre-existing timing-sensitive
  `graph_jobs_test.py` 20 s scan timeout (59,392/100,000 nodes); attempt 2
  passed all jobs.
- Production container `nonodb` deployed to `0.39.0-rc.9` at 2027-01-02
  00:07:49 UTC via `/home/docker/mt5/docker-compose.yml` (`docker compose ...
  up -d --no-deps nonodb`), preserving all mounts, env, port
  `127.0.0.1:7878->7878`, network `mt5_default`, memory limits 1536 MiB /
  3072 MiB swap, restart `unless-stopped`, healthcheck and logging. Verified
  healthy, `nonodb-cli ready` `ok: true` (`storage`, `writer`, `lease_valid`),
  `/healthz` `{"ok":true}`, logs only pre-existing volume-guard/TLS warnings,
  no errors or `resource_exhausted`; `docker stats` 19.77 MiB / 1.5 GiB,
  `VmRSS 85040 kB`, `RssAnon 5000 kB`. No production collection threshold
  migration was performed (defaults unchanged).
- Rollback (previous rc.8 image
  `ghcr.io/essmos/nonodb@sha256:3216687a2277b890c3a1bcb956746c70a2ae01278cc401ef69c1964d0774a724`):
  `cp -a /home/docker/mt5/docker-compose.yml.bak-rc8-2027-01-02
  /home/docker/mt5/docker-compose.yml && docker compose -f
  /home/docker/mt5/docker-compose.yml -p mt5 up -d --no-deps nonodb`.
  Rollback drill was not run to avoid disrupting production.
- LiveAPISec: GitHub `LIVEAPISEC_API_KEY` updated with the valid local CLI key
  and manual workflow run `53279400733` passed external scan (scan ID
  `6b38c5a116ceab0c7c299dae`, 404 tests, findings info 5 / low 9). The exported
  key expires 2027-01-03T12:26:04Z and must be renewed before expiry.
