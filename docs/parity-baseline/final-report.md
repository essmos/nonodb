# Columnar parity final report

Status: the columnar profile is the verified alternative storage profile. The
standard profile remains the default (`CollectionProfile::default()` is
`Standard`) and no columnar fast path disables or downgrades it.

The work is committed on `main`; the earlier audit looked at a checkout that
did not contain `d468ad0`. The current `main` history contains `d468ad0` and the
follow-up parity fixes.

## Evidence

| area | evidence |
|---|---|
| Query matrix / early stop | `api-1m/summary.tsv`, `api-matrix-artifacts/query-final-1m/`; five-run 1M medians, every operator and read row at or below standard |
| Aggregation / SQL | `api-1m/summary.tsv`, `aggregation/api-1m.md`, `aggregation/sql-1m.md`; all 1M aggregate stages <=1.0x after streaming `$bucket`/`$facet` paths; 100M `$group` 0.35x |
| Point mutations / writes / sidecars | `point.md`, `fast-write/`; five-run medians, point rows 0.05-1.007x, 1 KB-900 KB inserts/scans well below standard |
| Operational sidecars | `ops-small/`, `ops-large/`, `ops-1m/`; TTL/history/search/graph/backup/replication medians and absolute I/O budgets |
| Indexes | `index-1m.md`, `ci-gate-1m.md`; fresh compacted 1M fixtures, five API runs, seven advanced-index runs |
| Migration | `nonodb_core::migration::migrate_to_columnar`; `columnar_migration` test (900 KB document, deleted-id history, all index families, TTL, rollback) |
| CI gate | `scripts/parity_gate.py`, `.github/workflows/ci.yml`, `ci-gate-1m.md`; fresh 1M fixtures, missing/errored API rows now fail the job |

The last full gate (`--docs 1000000 --index-docs 100000 --runs 3`) reports
`Failures: 0`. Representative final rows:

- 1M API: `$bucket` 0.832x, `$bucketAuto` 0.411x, `$facet` 0.633x,
  `$sample` 0.192x, `$unionWith` 0.587x, `for_each_document` 0.818x.
- 1M indexes: create 0.766-1.009x, query 0.658-0.932x; advanced geo
  0.755/0.004x, text 0.939/1.003x, fuzzy 0.983/1.053x and vector 0.959/0.945x
  (create/query).
- 1M SQL: COUNT(*) 0.000x, GROUP BY 0.735x, DISTINCT 0.222x, filtered
  aggregate 0.563x, ORDER BY LIMIT 0.436x.
- 1M CRUD: indexed multi update/delete 0.664x/0.907x, unindexed
  0.389x/0.446x; the plain batched insert is 1.565x inside the documented
  1.75x batched staging/encode band.
- 1M operational medians: history 1.086x, TTL expire 0.913x, backup copy
  1.024x, backup reopen 0.307x, replication apply 1.009x. Large-row single-row
  updates use direct raw sidecars; compaction keeps large rows in the adaptive
  raw layout.

## Exceptions and measurement bands

These are CI measurement bands, documented so sub-millisecond and fsync-bound
rows do not flake while real regressions still fail:

- Rows with standard p50 <0.05 ms are metadata/profiling rows and are reported
  but not gated.
- Rows with standard p50 <0.5 ms allow at most 20 microseconds of excess.
- `index_drop/*` allows at most 20 ms absolute excess because LMDB clear/commit
  is fsync-bound.
- Fresh-store API secondary index creation has a 10% band (eleven repeated
  creates per run); canonical five-run medians are at or below standard.
- Index creation and advanced-index rows use repeated create/query iterations;
  the canonical medians are in `ci-gate-1m.md`. Geo and vector creation use
  11/15 iterations because they are the shortest rows.
- Operational TTL/backup/replication rows use the recorded 1M bands in
  `ops-1m/summary.tsv`; these paths are dominated by LMDB commit/I/O.
- Mutation rows with standard p50 <5 ms use a 0.5 ms absolute excess band;
  durable batch rows use the 1.75x staging/encode band. `insert_batch` is the
  only row above 1.5x in the final five-run gate.
- `history` is measured after three warmup updates; the first post-seal update
  carries the one-time COW/page-fault cost.

No semantic or result-parity exceptions remain: documents, IDs, indexes,
TTL/history, search/graph, backup/restore/replication and migration checks all
compare against standard.

## Validation

`cargo fmt --all -- --check`, `cargo clippy --release -p nonodb-core
--all-targets -- -D warnings`, the columnar target suites (CRUD, large JSON,
operations, aggregation, writes, indexes, search/graph, migration, concurrency),
SQL tests, and the 1M CI gate pass. CI runs the gate on Linux and the
cross-platform columnar build/test suites on macOS and Windows.
