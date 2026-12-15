## v0.39.0-rc.2 - Sharded columnar collections by default

NonoDB 0.39.0-rc.2 is a prerelease for v0.39 that makes every new collection a columnar sharded collection with one shard and automatic shard growth, brings events, watch, webhooks, subscriptions, automatic indexes, graph, SQL joins, backup/restore, PITR and replication to sharded collections, and adds an offline migration path from legacy `standard` collections. Existing 0.38 `standard` databases still open unchanged, and the update matters to users because scale-out is now automatic without choosing or operating a storage profile.

### Highlights

- **Columnar and sharded by default.** New collections are columnar sharded catalogs with one shard; the daemon adds shards automatically as the collection grows, so scale-out happens online without downtime and there is no storage-type choice. Legacy `standard` collections stay readable and writable in place but are never created again through a public path. See the CHANGELOG for the growth thresholds and offline shard commands.
- **Events, watch, webhooks and subscriptions on sharded collections.** Automatic events, non-live and live `watch`, webhooks and conditional subscriptions work on sharded collections through the logical `_events` outbox. Events commit in the same shard transaction as the write and drain at-least-once; conditional subscriptions are evaluated by an external worker through the normal client API, so the writer never evaluates filters.
- **Automatic indexes on sharded collections.** The maintenance worker applies the automatic-index policy per logical collection and fans creation and eviction out to every shard, so an automatic index is never left half-built; partial shard failures keep their typed error and are retried.
- **Graph on sharded collections.** `set_graph`, `traverse` and `cypher` run on logical sharded collections, including online resumable graph rebuilds, graph analytics jobs and export, and sharded replication of graph edges. The openCypher TCK gate now covers standard, columnar, 3-shard and 10-shard profiles.
- **Full parity for the everyday surface.** CRUD, atomic one-shard `write_batch`/`upsert`/unique non-`_id` indexes, TTL, history, aggregation and SQL joins, backup/restore/PITR, replication with the role/quorum lease gate, partition guard and caught-up propagation, the MongoDB wire protocol, bundled clients, CLI and GUI all work on sharded collections. The first sharded-streams slice also provides one global `_seq` order across shards; see the CHANGELOG for the remaining stream gaps.
- **Offline `migrate-collection`.** `nonodb-cli migrate-collection` converts a legacy `standard` collection into a verified one-shard columnar-sharded collection, checking document count, canonical checksum, indexes, TTL settings and history. The source is left untouched unless `--drop-source` is passed, failed targets are cleaned up, and `--dry-run` / `--json` are available.
- **Bounded `find` memory and safer downgrades.** `find` estimates its result set against the process memory budget and returns `resource_exhausted` instead of an OOM kill, with unbounded finds capped by `NONODB_FIND_MAX_DOCS`. Older binaries reject columnar/sharded collections with a typed error while `standard` remains readable; see Known limitations.

### Breaking changes and upgrade notes

- New collections created through the HTTP/socket API, MongoDB wire, `nonodb-cli`, the GUI or the bundled clients are columnar **sharded catalogs with exactly one shard**. `create_collection` still reports `profile: "columnar"`, while `list_collections` and collection info include `sharded`, `shard_count`, `shard_key`, `catalog_version` and `health`. Implicit create-on-write takes the same path; vault, time-series and pinned queue collections keep their existing handling.
- The storage profile is no longer a public choice. `standard` is legacy read/write only and is never created again; a legacy `"profile": "standard"` request is accepted as an alias and creates a columnar collection. The CLI and GUI no longer offer a storage-profile selector and the clients no longer send one. Existing `standard`, columnar and sharded collections continue to open and serve unchanged.
- One-shard collections keep the full atomic surface in the shard's single LMDB transaction (`write_batch`, `upsert` and unique non-`_id` indexes). With more than one shard, per-shard rules apply: cross-shard `write_batch`/upsert, unique non-`_id` indexes and `$text` return typed refusals, and a multi-shard write failure keeps its typed `partial_commit` with no cross-shard transaction.
- Conditional subscriptions are evaluated outside the writer. `insert`/`update`/`delete` only append the normal change event (or lightweight trigger); `create_subscription` stores one logical rule, enables the collection outbox with complete before/after documents and returns, while `renew_subscription`, `delete_subscription` and `list_subscriptions` operate on the logical store.
- Automatic shard growth can briefly pause writes: during the pre-publish delete phase writes to the growing collection return the retryable `catalog_busy`, while reads keep the old topology during the copy phase and retry during the delete phase. Only that collection is affected, and growth stops at `NONODB_AUTO_SHARD_MAX_COUNT`.
- Downgrade is not transparent for columnar/sharded data. An older (0.38 or earlier) binary rejects a columnar/sharded collection with a typed format/unsupported error, while a legacy `standard` collection remains readable. Keep a `standard` copy or backup if you may need to run an older binary; there is no in-place conversion back to `standard`. The legacy whole-document vault and `migrate_vault_fields` removed in v0.38 remain absent.

### Configuration and documentation

- New `NONODB_AUTO_SHARD_*` variables control automatic growth: `NONODB_AUTO_SHARD_GROW` (default `1`), `NONODB_AUTO_SHARD_TARGET_BYTES` (`8589934592`), `NONODB_AUTO_SHARD_GROW_PERCENT` (`70`), `NONODB_AUTO_SHARD_MIN_BYTES` (`1073741824`), `NONODB_AUTO_SHARD_COOLDOWN_SECS` (`3600`), `NONODB_AUTO_SHARD_MAX_COUNT` (`16`) and `NONODB_AUTO_SHARD_INTERVAL_SECS` (`60`).
- Documentation is updated for the new default and migration model, including `README.md`, `docs/sharding.md`, `docs/migration.md`, `docs/api.md`, `docs/cli.md`, `docs/clients.md`, `docs/columnar.md`, `docs/events.md`, `docs/subscriptions.md`, `docs/webhooks.md`, `docs/graph.md`, `docs/cypher.md`, `docs/sql.md`, `docs/backup.md`, `docs/pitr.md`, `docs/replication.md`, `docs/mongodb-compatibility.md`, `docs/mongodb-shadow.md`, `docs/operations.md`, `docs/runbook.md`, `docs/sharded-streams-seq.md`, `docs/sharded-read-path.md` and `docs/sharded-performance.md`.
- The bundled Python, Node.js, Go and Rust clients no longer send a storage profile on `create_collection`; `vault` and `timeseries` remain feature profiles, and the Python/Node.js/Go helpers infer `timeseries` from settings. `nonodb-cli` adds `migrate-collection`, the shard maintenance commands and sharded operations; the GUI drops the storage-type selector and adds sharded collection, replication and graph surfaces.
- Version references are updated to `0.39.0-rc.2` in the Cargo workspace, `0.39.0rc2` in the Python client, and `0.39.0-rc.2` in the npm client.

### Validation

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --locked --all-targets --all-features` — 160 suites, 1263+ tests passed, 0 failed.
- Full local CI sweep on `0c46372`: 44 PASS (43 scripts from the CI workflow plus the full Rust suite); only `scripts/gui_graph_test.py` was NOT_RUN locally because Playwright browsers exist only in CI.
- openCypher TCK: standard, columnar, 3-shard and 10-shard profiles each measured 859/874 (98.28%) with `known_gap: 0`.
- CI run [`49373020643`](https://github.com/essmos/nonodb/actions/runs/49373020643) passed on PR head `80bba7c`; the release commit is `a2950a3` on `release/0.39` (tag `v0.39.0-rc.2`), merged to `main` as `e55d27c`.
- CI on `main` run [`49403192484`](https://github.com/essmos/nonodb/actions/runs/49403192484) passed all 5 checks.

### LiveAPISec.com

**LiveAPISec.com tests: passed**

- Scan: `6b206bd892e1a0839413d9f5`
- Workflow run: [`49407155618`](https://github.com/essmos/nonodb/actions/runs/49407155618)
- Commit: `e55d27c45fdc40e38dfcd463170266825d4a5f17` (`main`, merged release)
- Findings: 0 critical, 0 high, 0 medium, 5 low, 9 info
- Tests run: 400
- Report artifact: `liveapisec-report`

### Release assets

- `nonodb-v0.39.0-rc.2-linux-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.2-macos-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.2-macos-arm64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.2-windows-x86_64.zip` and `.sha256`

Each archive contains `nonodb-daemon`, `nonodb-cli`, `README.md`, `LICENSE`, and `docs/`.

### Known limitations

- **No rebalancing or cross-shard transactions.** Automatic growth adds one shard at a time; it does not rebalance existing skew, split a key range, drain a shard, place shards on another host or re-encode existing data. There are no cross-shard transactions and no cross-shard data+event transaction.
- **Multi-shard and mixed-engine limits.** Cross-shard/cross-collection `write_batch`, multi-shard unique non-`_id` indexes and multi-shard `$text` are typed refusals; a graph bind mixing a sharded collection with a legacy root-store collection returns `sharded_graph_mixed_unsupported`; SQL `UNION`/`INTERSECT`/`EXCEPT`, CTEs and write joins return `invalid_sql`.
- **Streams and event retention gaps.** A sharded `_events` collection cannot back a stream yet (`sharded_events_stream_not_wired`), `prune_stream` returns `sharded_stream_prune_not_wired`, and automatic event retention on sharded collections remains open.
- **Migration is offline and per collection.** There is no online, startup or bulk multi-collection migration; keep the source collection or its backup for rollback. A 1M-document `migrate-collection --verify` run timed out in the rc.2 gate window and is recorded as NOT_RUN (the 10k run passed).
- **Honest NOT_RUN items.** Sharded PITR WAL replay to a timestamp on a PITR-enabled fixture, the real LUKS/ZFS encrypted-host unlock drill, dm-crypt swap verification, live sharded `caught_up` promotion, direct S3 restore, the GUI vault policy editor and 1M/overhead MongoDB shadow acceptance are NOT_RUN; `scripts/gui_graph_test.py` runs only in CI and passed there.

### Full changelog

https://github.com/essmos/nonodb/compare/v0.38.0...v0.39.0-rc.2
