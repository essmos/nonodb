## v0.39.0-rc.5 - CI-clean re-release of v0.39.0-rc.4

NonoDB 0.39.0-rc.5 is a CI-clean re-release of v0.39.0-rc.4. It contains the same product changes as v0.39.0-rc.4 and v0.39.0-rc.3 (crash-safe, memory-bounded time-series compaction and ObjectId `_id` support on sharded collections), plus two fixes for the failures that made CI on `main` red after the rc.4 merge: a Rust 1.101 clippy lint and a Windows shared-lock regression.

### Highlights

- **Windows shared store lock fixed.** A second `Store::open` or `Store::open_read_only` on the same directory in one process failed on Windows with `ERROR_LOCK_VIOLATION` (raw OS error 33), because `SharedStoreLock` took a second `LockFileEx` shared lock on `.compact.lock`. `SharedStoreLock` now keeps a process-local registry keyed by the canonical directory path: the first handle takes the OS shared lock and later handles clone its `Arc`, so the lock is released only when the last handle closes. `CompactionLock::acquire` and `SharedStoreLock` also recognise both `ErrorKind::WouldBlock` and Windows `ERROR_LOCK_VIOLATION` and return the typed `Error::CompactionLockBusy` instead of `Error::Io`. This fixes `columnar_aggregation::columnar_partial_group_projection_matches_standard` on Windows and keeps compaction blocked while any `Store` is open.
- **Rust 1.101 clippy clean.** `nonodb-core/src/timeseries.rs` now calls `query.sort.first()` instead of `query.sort.as_slice().first()`, removing the `clippy::unnecessary_as_slice` error under `-D warnings` on current stable Rust.
- **Crash-safe, memory-bounded time-series compaction (#54).** Compaction runs under an exclusive directory lock (shared while a `Store` is open), stages `data.mdb.compacting`, fsyncs it, validates the LMDB header and compares metadata/entry counts with the source before an atomic swap with `data.mdb.before-compact` as fallback. Recovery runs before `Store::open`, at the start of each attempt and in `nonodb-cli compact`; a missing or truncated `data.mdb` with no verifiable artifact is refused instead of silently creating an empty database. Request markers record attempts/retry times durably with exponential backoff and an attempt cap. By default the copy runs in a short-lived child process with Linux `PR_SET_PDEATHSIG(SIGKILL)` and page-cache pacing (`NONODB_COMPACT_CACHE_FLUSH_MS`). The online compactor covers `default` and evicted/on-disk databases; while `default` compacts, DB requests fail fast with typed `database_compacting` (HTTP 503, Mongo codeName), `/readyz` returns 200 with `"compacting": true`, and health/metrics/admin endpoints stay responsive. Authentication runs before database resolution; backups/control-plane/replication defer instead of failing. New `nonodb_ts_compaction_*` metrics expose attempts, errors, backoffs, skips and exhausted markers.
- **ObjectId `_id` on sharded collections (#55).** Sharded collections (default one-shard and multi-shard) accept string and ObjectId `_id` values, including driver-generated ObjectIds and mixed string/ObjectId collections. Routing and point operations use the encoded key (`id::key_from_value`), sorts follow BSON order (strings before ObjectIds), and `$in`, leading `aggregate` `$match`, `lookup`, SQL, graph/Cypher, `$search` compound queries, `count` vs `find`, history/get_version and bundled clients (Rust, Go, Python, Node.js) handle ObjectId ids; inserted/upserted ids are `{"$oid": ...}` over HTTP/JSON and BSON ObjectId on the MongoDB wire; duplicate-key, `partial_commit`, graph, SQL and search errors report the visible id instead of the internal key. `scripts/nonodb-migrate.py` adds `--preserve-object-ids` for sharded non-time-series targets. Time-series `_id` remains string-only with a clear error; the wire does not inject ObjectId `_id` into time-series and a mixed sharded time-series batch is rejected atomically before any shard commits.
- **Query planner, crash-test and auto-grow fixes.** The columnar sorted index scan now applies residual filters, TTL and skip before stopping at `limit` (`1f6edde`); `scripts/crash_test.sh` removes a stale socket and waits for `/healthz` after `kill -9` (`380b90d`); the LMDB header guard accepts valid trailing freeDB pages (`b1bf2c3`); sharded wire inserts keep the core deterministic id when `request_id`/`requestId` is supplied (`bd28f2a`); and the `auto_shard_grow` test is deterministic (`1985363`).

### Breaking changes and upgrade notes

- **Rust client `_id` return types are source-breaking.** `nonodb-client` `insert` returns `Result<serde_json::Value>` and `insert_many` returns `Result<Vec<Value>>`; `UpdateResult`/`FindAndModifyResult` `upserted_id` are `Option<Value>`, and `history`/`get_version` take `&impl Serialize`. Go returns `any`, Python `str | dict`, Node.js `string | { $oid: string }`. Core `ShardedCollection::insert_one`/`insert_many` return `Value`/`Vec<Value>`; embedded single-store `Collection::insert_one`/`insert_many_txn` still return internal LMDB keys (convert with `nonodb_core::id::value_from_key`).
- **MongoDB wire `_id` behavior.** A wire `insert` without `_id` injects a BSON ObjectId on sharded non-time-series collections (matching single-store); a wire upsert/`findAndModify` without an exact `_id` generates a BSON ObjectId (HTTP/core keeps UUID v4 string default). An explicit `request_id`/`requestId` on a sharded insert keeps the core deterministic id. Time-series drivers that generate client-side ObjectIds must disable `_id` generation, use an explicit string `_id`, or use `forceServerObjectId` (PyMongo), otherwise they get `time-series '_id' must be a string`.
- **Migration defaults and checkpoints.** `scripts/nonodb-migrate.py` still converts source ObjectId `_id` values to 24-hex strings by default; `--preserve-object-ids` keeps `{"$oid": ...}` on sharded non-time-series targets and is rejected for time-series. Checkpoints record `preserve_object_ids` and sharded shape; resuming with different options or legacy checkpoints with collection state fails closed.
- **No new `standard` collections.** The rc.2 storage model is unchanged: `standard` is legacy read/write only; new collections are columnar sharded catalogs with one shard; downgrade to 0.38 or earlier is still not transparent for columnar/sharded data.
- **Compaction environment.** New variables: `NONODB_TS_COMPACT_MAX_ATTEMPTS` (5, 0 unlimited), `NONODB_TS_COMPACT_BACKOFF_SECS` (60), `NONODB_TS_COMPACT_BACKOFF_MAX_SECS` (3600), `NONODB_TS_COMPACT_WORKER` (1), `NONODB_TS_ONLINE_COMPACT_PARALLEL` (1, range 1..=16) and `NONODB_COMPACT_CACHE_FLUSH_MS` (100). `nonodb-cli compact` recovers an interrupted swap, uses the shared lock (refuses while the daemon is open) and removes `.timeseries-compact-requested` on success. Keep room for one compacted copy on disk.

### Validation

- `cargo fmt --all -- --check` — clean (`rc=0`).
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — clean (`rc=0`, 43.6s).
- `cargo test --locked --all-targets --all-features` — **164 suites, 1334 passed, 0 failed, 0 ignored** (`rc=0`).
- `cargo build --locked --release --bins --examples` — passed in rc.4 prep; rc.5 release binaries are built and packaged by the GitHub Actions Release workflow on tag `v0.39.0-rc.5`.
- `python3 -m compileall -q client scripts` — `rc=0`; Python client `0.39.0rc5`, npm package `0.39.0-rc.5`.
- `python3 scripts/security_check.py` — 23 passed, 4 known hardening warnings, 0 failed.
- 30-test verification matrix from `.pi/rc3-30-tests.md`: 30 PASS / 0 FAIL / 0 NOT_RUN full items; live MongoDB sub-items NOT_RUN (no `mongod`); pymongo wire smoke passed.
- **NOT_RUN:** live MongoDB conformance/shadow/driver/migration suites (`mongod` absent), local GUI Playwright/`npm test`, CI on the `v0.39.0-rc.5` tag before publication.

### Release assets

- `nonodb-v0.39.0-rc.5-linux-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.5-macos-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.5-macos-arm64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.5-windows-x86_64.zip` and `.sha256`

### Known limitations

- **No rebalancing or cross-shard transactions.** Automatic growth adds one shard at a time without rebalancing skew, key-range split or remote placement; there are no cross-shard transactions and no cross-shard data+event transaction.
- **Multi-shard and mixed-engine limits.** On multi-shard catalogs, cross-shard `write_batch`, unique non-`_id` indexes and `$text` are typed refusals and failures keep `partial_commit`; a graph bind mixing sharded and legacy root-store collections returns `sharded_graph_mixed_unsupported`; SQL `UNION`/`INTERSECT`/`EXCEPT`, CTEs and write joins return `invalid_sql`.
- **Streams and event retention gaps.** A sharded `_events` collection cannot back a stream (`sharded_events_stream_not_wired`), `prune_stream` returns `sharded_stream_prune_not_wired`, and automatic event retention on sharded collections remains open.
- **Time-series limits.** `_id` must be a string when supplied; `_id`-addressed writes on sharded time-series are refused (`timeseries_id_not_routable`); compaction needs disk space for one staged copy and temporarily returns `database_compacting` for the compacted database.
- **Migration is offline and per collection.** There is no online/startup/bulk multi-collection migration; keep the source or backup for rollback. Legacy checkpoints fail closed; 1M-document `migrate-collection --verify` remains NOT_RUN from rc.2 (10k passed).
- **Honest NOT_RUN items.** Live MongoDB conformance/shadow/driver/migration suites, sharded PITR WAL replay to a timestamp, the real LUKS/ZFS encrypted-host unlock drill, dm-crypt swap verification, live sharded `caught_up` promotion, direct S3 restore, the GUI vault policy editor and local GUI Playwright/`npm test` are NOT_RUN in this environment.

### Full changelog

https://github.com/essmos/nonodb/compare/v0.39.0-rc.4...v0.39.0-rc.5

### LiveAPISec.com
**LiveAPISec.com tests: passed**
- Scan: 6b36cc384a9b18ca4e0ed783
- Workflow run: https://github.com/essmos/nonodb/actions/runs/53042767920
- Commit: e36ba4390405229e226f7b8827369dd0d3f4c9e7
- Findings: {"info": 9, "low": 5}
- Tests run: 400
- Report artifact: liveapisec-report
