# T51b — final sharded coverage report

Final audit of the sharded waves **T38d, T40, T41, T43, T44, T45, T46, T49 and
T50** on `wip/t35-typed-partials` at `ad4e4dc`. T51 was written at `cb3f708`;
**T51b** reconciles it with the committed T44b and T50b work and folds in the
T53b queue triage. The per-operation table is
[data/coverage/t51-coverage-matrix.md](t51-coverage-matrix.md).

T52 closed seven of the nine `NOT_RUN` rows with committed tests that were run
locally ([t52-coverage-report.md](t52-coverage-report.md)). T51b did **not**
run cargo build/test or any measurement; every status below is backed by a
committed test or artifact named in the matrix.

## Counts

| Status | Rows |
|---|---:|
| PASS | 117 |
| EXPECTED_ERROR | 16 |
| NOT_RUN | 3 |
| DEFERRED | 4 |
| **Total** | **140** |
| FAIL | **0** |

Per wave:

| Wave | Rows | PASS | EXPECTED_ERROR | NOT_RUN | DEFERRED |
|---|---:|---:|---:|---:|---:|
| T38d search | 31 | 26 | 3 | 2 | 0 |
| T40 aggregation | 21 | 19 | 1 | 0 | 1 |
| T41 indexes | 11 | 10 | 1 | 0 | 0 |
| T43 writes | 14 | 11 | 3 | 0 | 0 |
| T44 reshard | 9 | 8 | 1 | 0 | 0 |
| T45 backup/restore/repair | 12 | 8 | 4 | 0 | 0 |
| T46 observability | 6 | 6 | 0 | 0 | 0 |
| T49 TTL/retention/compact | 10 | 9 | 1 | 0 | 0 |
| T50 replication/GUI | 25 | 20 | 2 | 1 | 2 |
| Deferred scale | 1 | 0 | 0 | 0 | 1 |

Column sums: 117 PASS, 16 EXPECTED_ERROR, 3 NOT_RUN, 4 DEFERRED, 0 FAIL = 140.

## T51b reconciliation with T44b and T50b

T51 predated T44b and T50b, so four rows still carried a stale `DEFERRED`
status. Each was re-read from the committed code and tests at `ad4e4dc`:

| id | was | now | evidence |
|---|---|---|---|
| R09 | DEFERRED | PASS | T44b `Store::sync_sharded_registry`; `shard_registry_sync.rs` (4 tests); `nonodb-cli/tests/shard_registry.rs`; daemon `databases` startup tests; `2693f38`. |
| P21 | DEFERRED | PASS | T50b per-shard ACK/min-ack plan/apply; `shard_replication.rs::shard_prune_consumes_per_shard_acks_and_covers_shard_logs`; `::shard_prune_requires_acks_without_pruning_on_missing_ack`; `7ed7ba5`. |
| P23 | DEFERRED | PASS | T50b file-level bootstrap resume via `.bootstrap-progress`; `shard_replication.rs::interrupted_shard_bootstrap_resumes_completed_files`; `7ed7ba5`. |
| P22 | DEFERRED | NOT_RUN | Daemon `/v1/replication/prune` plans/applies shard prune (`00a3376`), but no committed end-to-end daemon HTTP prune test exists. Core plan/apply alone is not a daemon PASS. |

The seven T52 rows — W12 (`f78feea`), R08 (`2693f38`/`56c1c37`), X03
(`5ab09b1`), X10 (`be84f27`), P18 and P20 (`cf8ec19`), O06 (`be84f27`) — were
already `PASS` and are unchanged. P24 and P25 stay `DEFERRED`; they are
genuinely unimplemented, not stale.

## T53b triage summary (47 entries)

The T53b queue audit indexed 47 entries. Triage verdicts:

| triage | count |
|---|---:|
| keep | 40 |
| optional | 4 |
| drop | 3 |
| **total** | **47** |

- **keep (40):** T0, T1, T1b, T1c, T2, T3, T4, T5, T7, T8, T9, T9d, T9e, T10,
  T12a1, T12a2, T12a3, T12a4, T12b, T13, T14, T15, T16, T17, T18, T19, T19c,
  T19d, T19e, T19f, T20, T21, T24, T26, T27, T28, T29, T31, T33, T34.
- **optional (4):** T1d, T6, T11, T25.
- **drop (3):** T7b, T22, T23.

Lifecycle at triage: approved 12, review 7, in_progress 7, todo 20, blocked 1,
done 0.

Status corrections T51b makes to the T53b notes (they were written before the
last commits and are now stale):

- T53b says “T52 — no commit exists; worktree carries uncommitted changes”. That
  is false at `ad4e4dc`: T52 is committed as `f78feea`, `56c1c37`, `5ab09b1`,
  `be84f27`, `cf8ec19`, `ad4e4dc` with `t52-workspace-test.log`.
- The T53b “committed-test gaps” for W12, O06, X03 and X10, and for P18/P20, are
  closed by those commits; only P22/P24/P25 remain open inside T50.
- T53b files those rows under T7/T31/T24/T13, while the coverage matrix owns them
  under T43/T46/T49/T50. Same work, different wave ids; the matrix ids are used
  here.

**T1d:** triage bucket `optional`, disposition **dropped — superseded by T44
`routing_steps`**, not done. The routing-step tree shipped in T44 already
provides the per-route move/add/rollback primitive T1d was meant to build, so
T1d is not a PASS, not a DEFERRED row, and not part of the remaining queue.

## Remaining queue

| state | entries |
|---|---|
| in_progress | T13, T18, T31 |
| in review | T3, T12b, T24, T29 |
| product decision | T6, T11, T25 |
| dropped/superseded | T1d |
| deferred at scale | T42, T47 |

- **T13** (in_progress): PITR/branching/shadow after per-shard replication.
  Open coverage rows are P22/P24/P25 (and P19 stays parser-only).
- **T18** (in_progress): full Mongo wire parity beyond error/`request_id`.
- **T31** (in_progress): per-shard readiness, alerts, skew/cardinality.
- **T3, T12b, T24, T29** (review): owner sign-off pending; the coverage rows they
  own are already counted above.
- **T6, T11, T25** (product decision): global uniqueness, graph/Cypher
  partition-aware traversal, and single-node vs cluster. No task work starts
  before the decision.
- **T1d**: dropped, superseded by T44 `routing_steps`.
- **T42, T47** (deferred): 100M accumulator memory and 100M/vector scale. Rows
  A21 and D01.

## Exact residual list

`DEFERRED` (4) — each with an owner, a number and a reason:

| id | item | owner | number | reason |
|---|---|---|---|---|
| A21 | Heavy accumulators at 100M | T42 | 100,000,000 docs; 0 measured | Implemented/tested at small and 1M scale; the 100M memory proof is outside the no-100M constraint. |
| D01 | 100M and vector scale | T47 | 0 of 100,000,000 docs measured | No 100M run and no vector fixture; no 100M/vector PASS is claimed. |
| P24 | GUI browser E2E for sharded replication | T50/T13 | 0 browser E2E runs | Parser/contract-tested only. |
| P25 | `sharded_status` index presence from filesystem | T50/T13 | 0 shard index dirs re-checked | Index presence comes from catalog metadata, not a filesystem re-check. |

`NOT_RUN` (3) — implemented or claimed, but no committed test/measurement:

| id | item | owner | evidence gap |
|---|---|---|---|
| S30 | Hybrid search 1M measurement | T38d/T8 | The frozen 1M fixture has no graph definition; functional test only. |
| S31 | Vector measurement on frozen 1M | T38d/T8/T47 | 0 vector fields, 0 vector indexes in the frozen fixture. |
| P22 | Daemon per-shard prune endpoint (HTTP) | T50b/T13 | Core `plan_shard_prune`/`apply_shard_prune` are tested; the daemon HTTP/auth path has no end-to-end test (0 daemon-level prune tests). |

`FAIL` (0). No row fails, and no row is PASS without a committed test or
measurement artifact.

## Evidence paths

- Matrix: `data/coverage/t51-coverage-matrix.md`
- T52 closure: `data/coverage/t52-coverage-report.md`,
  `data/coverage/t52-workspace-test.log`
- T38d: `data/coverage/sharded-search-matrix.json`,
  `data/coverage/t38d-sharded-search-evidence.json`,
  `data/coverage/t38d-reindex-resume-1m.json`,
  `data/coverage/t38-search-measurements.json`,
  `data/coverage/t38-sharded-search-report.md`,
  `data/coverage/sharded-query-report.md`
- T44b: `nonodb-core/tests/shard_registry_sync.rs`,
  `nonodb-cli/tests/shard_registry.rs`, `nonodb-daemon/src/databases.rs`
- T50b: `nonodb-core/tests/shard_replication.rs`,
  `nonodb-daemon/src/replication_api.rs`, `nonodb-daemon/src/replicator.rs`,
  `docs/replication.md`
- T52 rows: `nonodb-daemon/tests/mongo_sharded_insert_retry.rs`,
  `nonodb-daemon/tests/shard_replication_http.rs`, `nonodb-cli/tests/shard_registry.rs`,
  `nonodb-daemon/src/maintenance.rs`, `nonodb-core/src/shard.rs`
- Deferred/NOT_RUN record: `docs/roadmap.md` §“Status: superseded performance
  gate and residual limits”; per-row status and evidence:
  [`t51-coverage-matrix.md`](t51-coverage-matrix.md)
- T53b triage source: `/home/docker/sharding-tasks.md` (“Audit 2026-12-12 — full
  queue triage”)

## Bounds and honesty rules

- No standard-profile comparison was made and none is claimed.
- No 100M measurement was made; T42 and T47 stay `DEFERRED` and A21/D01 are not
  PASS.
- `data/shard-perf-write` was not read or measured.
- No row is PASS without a committed test or measurement artifact.
- `EXPECTED_ERROR` rows are deliberate typed refusals/limits, not failures.
- T51b did not run cargo or any harness, so PASS means “the named committed
  test/artifact verifies the row”, not “T51b re-ran it”.
- Deferred and NOT_RUN work is listed in
  [Roadmap and limits — residual limits](../../docs/roadmap.md#status-superseded-performance-gate-and-residual-limits);
  the per-row status and evidence are in
  [`t51-coverage-matrix.md`](t51-coverage-matrix.md).

## Verification notes

- Counts were recomputed from the 140 matrix rows after the T44b/T50b edit
  (117 / 16 / 3 / 4 / 0).
- Every newly promoted row was checked against the test function name and the
  commit at `HEAD`, not against a wave summary.
- P22 was deliberately left `NOT_RUN`: the code path exists, but the only
  committed tests are core plan/apply tests, and
  `nonodb-daemon/tests/shard_replication_http.rs` contains no prune request.
- The sharded contract in `docs/sharding-backend-contract.md` is the product
  contract; current committed tests are the source of truth where the document
  is older than the implementation.

## T51c — acceptance reconciliation (2026-12-12, HEAD `9a09108`)

The 140 rows above describe the nine T51 waves at `ad4e4dc` and are unchanged.
Twenty-eight rows were appended for the keep-queue tasks finished after T51b
(T1b, T4, T7, T9e, T12b, T14, T15, T16a, T19c/T19d, T24, T26) and for the
infra/driver/drill gaps that still have no artifact. They live in
[t51-coverage-matrix.md](t51-coverage-matrix.md) under “T51c — acceptance
reconciliation”; no earlier status was rewritten.

| Status | T51b | added | final |
|---|---:|---:|---:|
| PASS | 117 | 14 | 131 |
| EXPECTED_ERROR | 16 | 0 | 16 |
| NOT_RUN | 3 | 12 | 15 |
| DEFERRED | 4 | 1 | 5 |
| FAIL | 0 | 1 | 1 |
| **Total** | **140** | **28** | **168** |

The one FAIL is the measured performance gate (gate-001 point p50 5.5769x,
gate-003 p95 5.9018x against unchanged thresholds), not a new regression: it was
already `FAIL` in `data/coverage/t19-measurement-matrix.json` and is now counted
in the coverage total instead of being left out. **Superseded on
2026-12-13 (`eeb5fab`)** by `data/t19d/gate-1m-after.json` (gate-001..004 PASS on
the canonical 1M fixture); the former 100M point/find "FAIL" rows were withdrawn
as a gate by the owner on 2026-12-13 (T19d dropped/superseded, not PASS) and are
`SUPERSEDED`/not-applicable, kept only as a wide-document capacity note. See
[t53-coverage-report.md](t53-coverage-report.md).

Re-run evidence for the added PASS rows that were re-executed on 2026-12-12
(`data/coverage/final-audit/targeted-tests.log`):

| suite | result |
|---|---|
| `nonodb-core --test shard_catalog_rollback` | 7 passed / 0 failed |
| `nonodb-core --test shard_sort_bson` | 5 passed / 0 failed |
| `nonodb-core --test shard_restore` | 2 passed / 0 failed |
| `nonodb-core --test shard_aggregate_accumulators` | 8 passed / 0 failed |
| **total** | **22 passed / 0 failed** |

The other added PASS rows name committed tests/artifacts and were not re-run
here (`archive_encryption.rs`, `backups.rs`, `volume_guard_startup.rs`,
`data/t26/t26-durability-drills.json`, `data/t19c-read/read-path-artifact.json`).

Residual blockers and deliberate limitations are tracked in
[Roadmap and limits — residual limits](../../docs/roadmap.md#status-superseded-performance-gate-and-residual-limits);
the per-row status and evidence are in the
[coverage matrix](t51-coverage-matrix.md).
