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

- 1M API: `$bucket` 0.821x, `$bucketAuto` 0.416x, `$facet` 0.607x,
  `$sample` 0.185x, `$unionWith` 0.553x, `for_each_document` 0.803x.
- 1M indexes: create 0.877-0.997x for the gated cases; query 0.806-0.935x;
  advanced geo 0.840/0.004x, text 0.965/1.007x, fuzzy 0.963/1.057x and vector
  0.926/1.027x (create/query).
- 1M SQL: COUNT(*) 0.000x, GROUP BY 0.763x, DISTINCT 0.189x, filtered
  aggregate 0.598x, ORDER BY LIMIT 0.487x.
- 1M operational medians: text index 0.942x, fuzzy index 0.948x, vector index
  1.111x, backup reopen 0.411x, replication apply 1.026x. Large-row
  single-row updates use direct raw sidecars; compaction keeps large rows in
  the adaptive raw layout.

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
- Operational TTL/backup/replication rows use the absolute budgets recorded in
  their `summary.tsv`; these paths are dominated by per-row LMDB commit/I/O and
  the columnar values are within those budgets.

No semantic or result-parity exceptions remain: documents, IDs, indexes,
TTL/history, search/graph, backup/restore/replication and migration checks all
compare against standard.

## Validation

`cargo fmt --all -- --check`, `cargo clippy --release -p nonodb-core
--all-targets -- -D warnings`, the columnar target suites (CRUD, large JSON,
operations, aggregation, writes, indexes, search/graph, migration, concurrency),
SQL tests, and the 1M CI gate pass. CI runs the gate on Linux and the
cross-platform columnar build/test suites on macOS and Windows.
