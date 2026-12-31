## v0.39.0-rc.3 - Crash-safe time-series compaction and ObjectId ids on sharded collections

NonoDB 0.39.0-rc.3 is a prerelease for v0.39 that makes automatic time-series compaction crash-safe and memory-bounded, and adds ObjectId `_id` support to sharded collections across routing, the MongoDB wire protocol, HTTP Extended JSON, SQL, graph/Cypher, search, history, migration and the bundled clients. The rc.2 storage model is unchanged: every new collection is a columnar sharded catalog with one shard, legacy `standard` databases still open unchanged, and no new `standard` collections are created.

### Highlights

- **Crash-safe, memory-bounded time-series compaction (#54).** Compaction now runs under an exclusive directory lock (shared while a `Store` is open), stages `data.mdb.compacting`, fsyncs it, validates the LMDB header and compares metadata and entry counts with the source before an atomic swap with `data.mdb.before-compact` as fallback. Recovery runs before `Store::open`, at the start of each attempt and in `nonodb-cli compact`; a missing or truncated `data.mdb` with no verifiable artifact is refused instead of silently creating an empty database. The request marker records attempts and retry times durably, so failures back off exponentially and stop at `NONODB_TS_COMPACT_MAX_ATTEMPTS` without a restart loop; lock contention is deferred without burning an attempt.
- **OOM isolation for compaction.** By default the copy runs in a short-lived child process (`NONODB_TS_COMPACT_WORKER=1`) with Linux `PR_SET_PDEATHSIG(SIGKILL)` and a dedicated lock-busy exit code, and `NONODB_COMPACT_CACHE_FLUSH_MS` paces the staged page cache. A cgroup OOM kill terminates only the worker; the parent keeps serving the original `data.mdb` and records the failure in the marker.
- **Online compaction that stays responsive.** The online compactor covers every known database, including `default` and databases on disk or evicted from the pool, with at most one compaction per database and `NONODB_TS_ONLINE_COMPACT_PARALLEL` permits. While `default` compacts, requests for it fail fast with typed `database_compacting` (HTTP 503), `/readyz` returns `200` with `"compacting": true`, and `/healthz`, `/metrics` and admin endpoints keep responding. Authentication runs before any database resolution, so unauthenticated requests return `401` without opening databases. Scheduled backups defer (`last_status: "deferred"`), and control-plane and replication work defer instead of failing. New `nonodb_ts_compaction_*` metrics expose attempts, errors, backoffs, skips and exhausted markers.
- **ObjectId `_id` on sharded collections (#55).** Sharded collections accept string and ObjectId `_id` values, including driver-generated ObjectIds on the implicit one-shard create path and mixed string/ObjectId collections. Routing and point reads/writes use the encoded key (`id::key_from_value`), sorts follow BSON order (strings before ObjectIds), and `$in`, leading `aggregate` `$match`, `lookup`, SQL, graph/Cypher, `$search` compound queries and `count` match `find`. Inserted and upserted ids come back as `{"$oid": ...}` over HTTP/JSON and BSON ObjectId on the MongoDB wire; duplicate-key, `partial_commit`, graph, SQL and search errors report the visible id instead of the internal key.
- **Clients, history and migration.** The Rust, Go, Python and Node.js clients route ObjectId ids and return the caller-visible id shapes; `history` and `get_version` address ObjectId ids; `scripts/nonodb-migrate.py` adds `--preserve-object-ids` for sharded non-time-series targets.
- **Query planner and crash-test fixes.** The columnar sorted index scan now applies residual filters, TTL and skip before stopping at `limit` (`1f6edde`), fixing empty pages with multiple indexes plus a limit; `scripts/crash_test.sh` removes a stale socket and waits for `/healthz` after `kill -9` (`380b90d`). The LMDB header guard accepts trailing freeDB pages (`b1bf2c3`), and sharded wire inserts keep the deterministic id when a `request_id` is supplied (`bd28f2a`).

### Breaking changes and upgrade notes

- **Rust client `_id` return types are source-breaking.** `nonodb-client` `insert` returns `Result<serde_json::Value>` and `insert_many` returns `Result<Vec<Value>>`; `UpdateResult`/`FindAndModifyResult` `upserted_id` are `Option<Value>`, and `history`/`get_version` take `&impl Serialize`. Go (`any`), Python (`str | dict`) and Node.js (`string | { $oid: string }`) return the same shapes. `ShardedCollection::insert_one`/`insert_many` in the core return `Value`/`Vec<Value>`, while embedded single-store `Collection::insert_one`/`insert_many_txn` still return internal LMDB keys (convert with `nonodb_core::id::value_from_key`).
- **MongoDB wire `_id` behavior.** A wire `insert` without `_id` injects a driver-style BSON ObjectId on sharded non-time-series collections as well (matching single-store); a wire upsert/`findAndModify` without an exact `_id` generates a BSON ObjectId (the HTTP/core path keeps its UUID v4 string default). An explicit `request_id`/`requestId` on a sharded insert keeps the core deterministic id so retries stay idempotent. Inserted/upserted ids are BSON ObjectId on the wire and Extended JSON `{"$oid": ...}` over HTTP.
- **Time-series `_id` is string-only.** A supplied ObjectId `_id` is rejected explicitly (`time-series _id must be a string`); the wire does not inject `_id` for time-series. Typical drivers (PyMongo, Node.js `mongodb`, Mongoose) generate client-side ObjectIds by default, so time-series writes need client-side `_id` generation disabled, an explicit string `_id`, or a server-generated-id option (PyMongo `forceServerObjectId=True`). On a sharded time-series collection the wire validates every document's `_id` before any shard commits, so a mixed batch fails atomically with `BadValue` instead of a `partial_commit`; an update cannot change or remove `_id`.
- **Migration defaults and checkpoints.** `scripts/nonodb-migrate.py` still converts source ObjectId `_id` values to 24-hex strings by default; `--preserve-object-ids` keeps `{"$oid": ...}` on sharded non-time-series targets and is rejected for time-series targets. The checkpoint records `preserve_object_ids` and the sharded shape; resuming with different options is refused, and legacy checkpoints with collection state fail closed (fresh target or remove the checkpoint).
- **No new `standard` collections.** The rc.2 default is unchanged: `standard` is legacy read/write only, new collections are columnar sharded catalogs with one shard, and downgrade to 0.38 or earlier is still not transparent for columnar/sharded data.
- **Compaction behavior and environment.** `NONODB_TS_COMPACT_MAX_ATTEMPTS` (`5`, `0` unlimited), `NONODB_TS_COMPACT_BACKOFF_SECS` (`60`), `NONODB_TS_COMPACT_BACKOFF_MAX_SECS` (`3600`), `NONODB_TS_COMPACT_WORKER` (`1`), `NONODB_TS_ONLINE_COMPACT_PARALLEL` (`1`, range `1`..=`16`) and `NONODB_COMPACT_CACHE_FLUSH_MS` (`100`) are new. `nonodb-cli compact` now recovers an interrupted swap, uses the shared lock (refuses while the daemon is open) and removes `.timeseries-compact-requested` on success. Keep room for one compacted copy on disk.

### Configuration and documentation

- New compaction variables are documented in `.env.example`, `docs/timeseries.md`, `docs/operations.md`, `docs/monitoring.md`, `docs/runbook.md` and `docs/api.md`; the new `database_compacting` error (HTTP 503), `/readyz` `"compacting"` field, backup deferral and metrics are documented alongside them.
- ObjectId `_id`, wire/HTTP id shapes, upsert ids, time-series string-only `_id` and migration `--preserve-object-ids` are documented in `docs/sharding.md`, `docs/mongodb-compatibility.md`, `docs/timeseries.md`, `docs/migration.md`, `docs/api.md`, `docs/clients.md`, `docs/python-client.md`, `docs/internal/sharding-backend-contract.md`, `README.md` and the client READMEs.
- Version references are updated to `0.39.0-rc.3` in the Cargo workspace, `0.39.0rc3` in the Python client, and `0.39.0-rc.3` in the npm client.

### Validation

- Pre-bump 30-test verification matrix on `integration/rc3`: **30 PASS, 0 FAIL, 0 NOT_RUN (full items)**; sub-items NOT_RUN: live MongoDB conformance/shadow/driver/migration because no `mongod` is available (pymongo wire smoke passed). See `.pi/rc3-30-tests.md`.
- Post-bump full workspace: `cargo test --locked --all-targets --all-features` — 164 suites, **1331 passed, 0 failed, 0 ignored** (`rc=0`).
- `cargo fmt --all -- --check` — clean (`rc=0`).
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — clean (`rc=0`, 44.6 s).
- `cargo build --locked --release --bins --examples` — `rc=0` (2m32s); `cargo build --locked --bins` — `rc=0`.
- Release-binary smoke on `0.39.0-rc.3`: `/healthz` ok, `/v1/server` and `capabilities` report `0.39.0-rc.3`, HTTP Extended JSON ObjectId insert returns `{"$oid":"64b64c000000000000000001"}`, pymongo wire ObjectId insert/find OK, offline `compact` 45 056 → 20 480 B, restart keeps 100 rows and both ObjectIds.
- `python3 -m compileall -q client scripts` — `rc=0`; Python client reports `0.39.0rc3`, npm package `0.39.0-rc.3`.
- `python3 scripts/security_check.py` (rebuilt debug bins) — 23 passed, 4 known hardening warnings, 0 failed.
- **NOT_RUN:** live MongoDB conformance/shadow/driver/migration (`mongod` absent), local `scripts/gui_graph_test.py` and GUI `npm test` (Playwright/`node_modules` absent; CI-only), CI on `integration/rc3` (tag/push not performed in this task).

### Release assets

- `nonodb-v0.39.0-rc.3-linux-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.3-macos-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.3-macos-arm64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.3-windows-x86_64.zip` and `.sha256`

Each archive contains `nonodb-daemon`, `nonodb-cli`, `README.md`, `LICENSE`, and `docs/`.

### Known limitations

- **No rebalancing or cross-shard transactions.** Automatic growth adds one shard at a time without rebalancing skew, key-range split or remote placement; there are no cross-shard transactions and no cross-shard data+event transaction.
- **Multi-shard and mixed-engine limits.** On multi-shard catalogs, cross-shard `write_batch`, unique non-`_id` indexes and `$text` are typed refusals and failures keep `partial_commit`; a graph bind mixing sharded and legacy root-store collections returns `sharded_graph_mixed_unsupported`; SQL `UNION`/`INTERSECT`/`EXCEPT`, CTEs and write joins return `invalid_sql`.
- **Streams and event retention gaps.** A sharded `_events` collection cannot back a stream (`sharded_events_stream_not_wired`), `prune_stream` returns `sharded_stream_prune_not_wired`, and automatic event retention on sharded collections remains open.
- **Time-series limits.** `_id` must be a string when supplied; `_id`-addressed writes on sharded time-series are refused (`timeseries_id_not_routable`); compaction needs disk space for one staged copy and temporarily returns `database_compacting` for the compacted database.
- **Migration is offline and per collection.** There is no online/startup/bulk multi-collection migration; keep the source or backup for rollback. Legacy checkpoints fail closed; 1M-document `migrate-collection --verify` remains NOT_RUN from rc.2 (10k passed).
- **Honest NOT_RUN items.** Live MongoDB conformance/shadow/driver/migration suites, sharded PITR WAL replay to a timestamp, the real LUKS/ZFS encrypted-host unlock drill, dm-crypt swap verification, live sharded `caught_up` promotion, direct S3 restore, the GUI vault policy editor and local GUI Playwright/`npm test` are NOT_RUN in this environment.

### Full changelog

https://github.com/essmos/nonodb/compare/v0.39.0-rc.2...v0.39.0-rc.3

No tag, push or publication was performed for this prerelease; the orchestrator creates the tag and publishes after verification.
