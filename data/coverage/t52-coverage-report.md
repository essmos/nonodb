# T52 — NOT_RUN gap closure report

Branch `wip/t35-typed-partials`. Scope: the nine `NOT_RUN` rows left by the
[T51 audit](t51-coverage-report.md). Each row is either closed by a committed,
locally executed test or left `NOT_RUN` with a reason. No `PASS` is claimed
without a test run recorded here.

Constraints honoured: no standard-profile run, no 100M run,
`data/shard-perf-write` was not read or measured, the existing `target/` and
indexes were reused and no `cargo clean` was run.

## Row outcomes

| id | feature | status | test | commit |
|---|---|---|---|---|
| W12 | Mongo sharded insert `request_id` retry | PASS | `nonodb-daemon/tests/mongo_sharded_insert_retry.rs` (2 tests) | `f78feea` |
| R08 | CLI `shard-add`/`shard-resume`/`shard-rollback` | PASS | `nonodb-cli/tests/shard_registry.rs` (4 tests) | `2693f38`, `56c1c37` |
| X03 | Maintenance worker sweeps sharded TTL | PASS | `nonodb-daemon/src/maintenance.rs::scheduled_sharded_ttl_sweep_expires_every_shard_through_the_worker` | `5ab09b1` |
| X10 | TTL deletes captured by the replication log | PASS | `nonodb-core/tests/shard_replication.rs::ttl_sweep_deletes_are_replicated_to_the_replica` | `be84f27` |
| P18 | Daemon shard HTTP endpoints | PASS | `nonodb-daemon/tests/shard_replication_http.rs::shard_http_endpoints_serve_catalog_changes_snapshots_and_sidecars` | `cf8ec19` |
| P20 | Daemon promotion/auto-failover catch-up gate | PASS | `shard_replication_http.rs::promotion_gate_refuses_a_missing_shard_and_force_bypasses_it`; `promotion_gate_allows_a_caught_up_replica_without_force` | `cf8ec19` |
| O06 | Slow-query threshold and guards | PASS | `nonodb-core/src/shard.rs::slow_query_threshold_counts_boundary_requests_and_guards_overflow`; `slow_query_default_is_100_ms_and_env_override_is_parsed` | `be84f27` |
| S30 | Hybrid search 1M measurement | NOT_RUN | none | — |
| S31 | Vector measurement on frozen 1M | NOT_RUN | none | — |

`S30`/`S31` need a 1M fixture with a graph definition and vector fields/indexes.
The frozen fixture has 0 of each and building a new 1M fixture is outside this
task, so both stay `NOT_RUN`; no measurement is claimed.

## What the new tests assert

- **W12**: real OP_MSG traffic to the daemon Mongo listener. The first
  `insert` with `request_id` writes two documents across two shards; replaying
  the same id (and the `requestId` alias) leaves exactly two deterministic
  `_id`s. The same payload without an id inserts two more rows, proving the
  idempotency comes from the request id. An invalid id returns `BadValue` and
  inserts nothing.
- **R08**: the CLI binary is invoked for `shard-add`, `shard-resume` and
  `shard-rollback` on a real two-shard root. The new test covers the
  human-readable report, `shard-resume` with nothing pending (typed non-zero
  failure), rollback and a missing-collection failure. The existing three T44b
  tests cover the `--json` contract, an interrupted add resumed by
  `shard-resume`, and daemon registry reconciliation.
- **X03**: a registered sharded collection with one `_ttl: 1` document per
  shard is left for the worker's `sweep_sharded_ttl`. Both documents expire,
  `TTL_EXPIRED`/`TTL_SWEEPS` move, `TTL_BACKLOG` reports the due rows, the live
  document survives and a second pass is idempotent.
- **X10**: with the primary replication context set, `sweep_ttl` appends one
  delete transaction per shard. After `sync_shard_logs`, the replica loses both
  expired ids, keeps the live row and reports `max_lag_after == 0`.
- **P18**: the real daemon serves `/v1/replication/shards`,
  `/shards/changes`, `/shards/catalog`, `/shards/snapshot`, `/shards/sidecars`
  and `/shards/sidecar` over its Unix socket. The snapshot body is opened as an
  LMDB environment and its row count matches the shard. Unknown shard, path
  traversal and missing sidecar return the typed errors.
- **P20**: on a replica with one shard missing, `POST /v1/replication/promote`
  returns `400 sharded_not_caught_up` and leaves the role `replica`; `force`
  bypasses the gate. On a caught-up replica the same call promotes without
  `force` and bumps the epoch from 0 to 1.
- **O06**: slow-query accounting counts `>=` the threshold, records errors
  separately, keeps a zero row for untouched shards, saturates the
  millisecond-to-nanosecond multiply, and parses the documented default
  (100 ms) and `NONODB_SHARD_SLOW_MS` override/fallback. The daemon `guards`
  memory block was already asserted by
  `sharding.rs::sharded_observability_counts_are_per_logical_collection_and_shard`.
- **GUI**: no browser E2E was added. The existing
  `gui/tests/replicationStatus.test.ts` parser/contract tests were re-run
  (`npm test`, 3/3 pass).

## Executed commands

Environment: `CARGO_BUILD_JOBS=12`, `RAYON_NUM_THREADS=12`, `-j 12`.

```text
cargo test -p nonodb-core --lib slow_query                     # 2 passed
cargo test -p nonodb-core --test shard_replication             # 11 passed
cargo test -p nonodb-daemon --bin nonodb-daemon scheduled_sharded_ttl
                                                               # 1 passed
cargo test -p nonodb-daemon --test shard_replication_http -- --test-threads=1
                                                               # 3 passed
cargo test -p nonodb-daemon --test mongo_sharded_insert_retry -- --test-threads=1
                                                               # 2 passed
cargo test -p nonodb-cli --test shard_registry                 # 4 passed
cd gui && npm test                                             # 3 passed
```

`cargo fmt --all -- --check` was clean and `cargo clippy --workspace
--all-targets` produced no warnings from the touched files.

The final full-workspace run was:

```text
cargo test --workspace -j 12      # exit 0; 71 "test result: ok" sections, 0 FAILED
```

Its output is committed as
[data/coverage/t52-workspace-test.log](t52-workspace-test.log).

## Residual gaps

- S30 and S31 stay `NOT_RUN` (no 1M graph/vector fixture).
- T42/T47 100M and vector scale, and the T50 shard-prune (P22) and GUI-E2E
  (P24/P25) rows stay `DEFERRED`; they are recorded per row in
  [t51-coverage-matrix.md](t51-coverage-matrix.md) and summarized in
  [Roadmap and limits — residual limits](../../docs/roadmap.md#status-superseded-performance-gate-and-residual-limits).
