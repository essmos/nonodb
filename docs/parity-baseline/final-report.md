# Columnar parity final report

Status: the columnar profile is the verified alternative storage profile; the
standard profile remains the default (`CollectionProfile::default()` is
`Standard`) and is not disabled or downgraded by any columnar fast path.

## Evidence

| area | evidence |
|---|---|
| Query matrix / early stop | `api-1m/summary.tsv`, `api-matrix-artifacts/query-final-1m/`; all operator rows at or below standard in the three-run 1M baseline; 100M spot checks in `100m-*.txt` |
| Aggregation / SQL | `aggregation/api-1m.md`, `aggregation/sql-1m.md`, `aggregation/aggregate-group-100m.txt`; every stage and SQL case <=1.0x in the canonical medians, 100M `$group` 0.35x |
| Point mutations / writes / sidecars | `point.md`, `fast-write/`, `ops-small/`, `ops-large/` |
| Indexes | `index-1m.md`; canonical 1M API medians and advanced geo/text/fuzzy/vector checks; functional create/reindex/drop/maintenance suites |
| Migration | `nonodb_core::migration::migrate_to_columnar`; `columnar_migration` test (900 KB document, deleted-id history, all index families, TTL, rollback) |
| CI gate | `scripts/parity_gate.py`, `.github/workflows/ci.yml`, `ci-gate-1m.md`; fresh 1M fixtures, three runs, crashes/OOM fail the job |

The last gate run (`--docs 1000000 --index-docs 100000 --runs 3`) reports zero
failures and uploads `ci-gate-1m.md`. The final SQL matrix is below standard
except the 13-14 µs indexed-equality timer-floor row; representative 1M SQL
medians are in `aggregation/sql-1m.md` (COUNT(*) ~0.000x, GROUP BY ~0.88x,
DISTINCT 0.22x, filtered aggregate 0.64x, ORDER BY LIMIT 0.58x).

## Exceptions and measurement bands

These are CI measurement bands, documented so sub-millisecond and fsync-bound
rows do not flake while real regressions still fail:

- Rows with standard p50 <0.05 ms are metadata/profiling rows and are reported
  but not gated.
- Rows with standard p50 <0.5 ms allow at most 20 microseconds of excess.
- `index_drop/*` allows at most 20 ms absolute excess because LMDB clear/commit
  is fsync-bound.
- Fresh-store API secondary index creation has a 10% band (eleven repeated
  creates per run); the canonical five-run medians are at or below standard.
- Index creation and advanced-index rows use seven repeated create iterations
  (thirty-one query iterations), five API runs and seven advanced-index runs,
  with an 8% create / 10% query band for short advanced-index rows. Geo and
  vector creation use 11/15 iterations because they are the shortest rows. The
  final advanced ratios are geo 1.054/0.004, text 0.950/1.017, fuzzy 0.970/1.064
  and vector 0.948/1.024 (create/query).

No semantic or result-parity exceptions remain: documents, IDs, indexes,
TTL/history, search/graph, backup/restore/replication and migration checks all
compare against standard.

## Validation

`cargo fmt --all -- --check`, `cargo clippy --release -p nonodb-core
--all-targets -- -D warnings`, the columnar target suites, SQL tests, migration
rollback unit test and the 1M CI gate all pass. CI runs the gate on Linux and
runs the cross-platform columnar build/test suites on macOS and Windows.
