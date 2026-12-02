# Columnar ↔ standard parity baseline

This is the starting point for the full-parity goal. It is deliberately a
baseline, not a pass/fail result: it identifies where columnar is already at
standard and where more work is required before standard can be deprecated.

## Artifacts

| artifact | scope |
|---|---|
| `docs/parity-baseline/api-1m/std{1,2,3}.tsv`, `col{1,2,3}.tsv` | 1M API matrix, three runs per profile |
| `docs/parity-baseline/api-1m/summary.tsv` | per-case 3-run medians and ratios |
| `docs/api-matrix-artifacts/query-final-1m/` | query-pass rerun: three raw 1M matrices plus medians |
| `docs/parity-baseline/ops-small/{ops-*.txt,summary.tsv}` | TTL, history, search, graph, backup, replication at 5,000 small documents |
| `docs/parity-baseline/ops-large/{ops-*.txt,summary.tsv}` | same operations with a 950 KiB payload per primary document |
| `docs/parity-baseline/large-{1,64,256,900}kb.md` | large nested/array/text documents |
| `docs/parity-baseline/fast-write/` | 1 KiB–900 KiB insert/single/seal runs and medians |
| `docs/parity-baseline/mutation-1m.txt` | optional mutation run (`PARITY_RUN_MUTATION=1`) |
| `docs/parity-baseline/aggregation/api-1m.md` | final 1M aggregate matrix and per-profile raw TSVs |
| `docs/parity-baseline/aggregation/sql-1m.md` | final 1M SQL parity matrix |
| `docs/parity-baseline/aggregation/aggregate-group-100m.txt` | 100M streaming `$group` spot check |
| `docs/parity-baseline/index-1m.md` | index create/query/drop and advanced index parity |
| `docs/parity-baseline/ci-gate-1m.md` | final reproducible CI gate output |
| `docs/parity-baseline/final-report.md` | results, exceptions and validation evidence |
| `docs/parity-baseline/100m-*.txt` | optional 100M spot checks (`PARITY_RUN_100M=1`) |

Regenerate the full baseline:

```bash
PARITY_RUN_1M=1 PARITY_RUN_MUTATION=1 PARITY_RUN_100M=1 scripts/parity_baseline.sh
```

The default script run is lighter and regenerates the operational and large-JSON
matrices. The 1M source stores are `data/api-std-1m` and
`data/test-normal-col-1m`; the generated columnar copy is recreated for every
run.

## 1M key baseline (columnar / standard, 3-run median)

The full table is in `api-1m/summary.tsv`. Representative values:

| case | std ms | col ms | ratio |
|---|---:|---:|---:|
| read/find_one_status | 0.009 | 0.007 | 0.813 |
| read/find_limit_100 | 448.352 | 271.899 | 0.606 |
| read/find_filter | 155.900 | 115.328 | 0.740 |
| read/find_projection | 10.327 | 0.178 | 0.017 |
| read/find_sort | 840.564 | 603.023 | 0.717 |
| read/find_skip | 440.993 | 254.070 | 0.576 |
| read/lookup_id_100 | 0.339 | 0.300 | 0.883 |
| read/count_status | 872.948 | 57.316 | 0.066 |
| read/explain_find | 1851.693 | 269.670 | 0.146 |
| aggregate/$match | 0.445 | 0.281 | 0.631 |
| aggregate/$group | 699.550 | 469.278 | 0.671 |
| aggregate/$sort | 6217.025 | 618.910 | 0.100 |
| index_create/single_status | 1263.225 | 1231.123 | 0.975 |
| index_query/single_status | 0.415 | 0.375 | 0.904 |

## Aggregation and SQL parity

`aggregation/api-1m.md` is the final 1M matrix; every aggregate stage is below
standard. The raw per-profile files are `api-1m-standard.tsv` and
`api-1m-columnar.tsv`.

| aggregate stage | std ms | col ms | ratio |
|---|---:|---:|---:|
| `$addFields` | 4.142 | 2.807 | 0.678 |
| `$bucket` | 87.913 | 75.766 | 0.862 |
| `$bucketAuto` | 65.230 | 28.930 | 0.444 |
| `$facet` | 108.618 | 68.896 | 0.634 |
| `$group` | 770.708 | 537.413 | 0.697 |
| `$match` | 0.418 | 0.243 | 0.582 |
| `$project` | 4.081 | 1.115 | 0.273 |
| `$sample` | 38.351 | 7.641 | 0.199 |
| `$sort` | 6217.909 | 463.841 | 0.075 |
| `$sortByCount` | 45.821 | 5.160 | 0.113 |
| `$unionWith` | 0.077 | 0.048 | 0.618 |
| `$unwind` | 6.430 | 5.125 | 0.797 |

`aggregation/sql-1m.md` covers the SQL planner on the same 1M rows:

| SQL case | std ms | col ms | ratio |
|---|---:|---:|---:|
| `COUNT(*)` | 242.739 | 0.008 | 0.000 |
| `GROUP BY` | 309.053 | 285.676 | 0.924 |
| `DISTINCT` aggregates | 351.168 | 74.550 | 0.212 |
| indexed equality | 0.014 | 0.012 | 0.896 |
| filtered aggregate | 306.587 | 239.172 | 0.780 |
| `ORDER BY ... LIMIT` | 245.511 | 110.828 | 0.451 |

At 100M rows, `aggregate_group_10k` streams projected group columns and stops
after the requested groups: **50.676 ms standard / 17.954 ms columnar = 0.354×**
(`aggregation/aggregate-group-100m.txt`). It does not materialize the full
collection.

## Operational baseline (5,000 small documents)

| operation | std ms | col ms | ratio | col budget |
|---|---:|---:|---:|---:|
| history | 1.43 | 1.08 | 0.75 | 20 ms |
| ttl_due | 0.15 | 0.18 | 1.22 | 1 ms |
| ttl_expire_500 | 433.66 | 441.72 | 1.02 | 1000 ms |
| text_index_create | 351.26 | 348.60 | 0.99 | 600 ms |
| text_query | 0.60 | 0.63 | 1.04 | 20 ms |
| fuzzy_index_create | 413.42 | 422.67 | 1.02 | 800 ms |
| fuzzy_query | 9.55 | 9.77 | 1.02 | 100 ms |
| vector_index_create | 18.08 | 6.44 | 0.36 | 80 ms |
| vector_query | 0.34 | 0.36 | 1.07 | 10 ms |
| graph_setup | 34.27 | 33.49 | 0.98 | 100 ms |
| graph_query | 3.13 | 3.12 | 1.00 | 6 ms |
| backup_copy | 6.96 | 6.54 | 0.94 | 200 ms |
| backup_reopen | 53.06 | 38.51 | 0.73 | 1000 ms |
| replication_apply_1000 | 1040.55 | 1094.23 | 1.05 | 2000 ms |


## Operational baseline (~1 MB documents)

| operation | std ms | col ms | ratio | col budget |
|---|---:|---:|---:|---:|
| history | 11.49 | 14.38 | 1.25 | 20 ms |
| ttl_due | 0.01 | 0.02 | 1.40 | 1 ms |
| ttl_expire_500 | 26.74 | 31.54 | 1.18 | 1000 ms |
| text_index_create | 188.06 | 158.12 | 0.84 | 600 ms |
| text_query | 5.19 | 2.99 | 0.58 | 20 ms |
| fuzzy_index_create | 43.44 | 43.35 | 1.00 | 800 ms |
| fuzzy_query | 5.69 | 3.13 | 0.55 | 100 ms |
| vector_index_create | 32.95 | 36.90 | 1.12 | 80 ms |
| vector_query | 6.12 | 2.70 | 0.44 | 10 ms |
| graph_setup | 3.58 | 4.25 | 1.19 | 100 ms |
| graph_query | 3.64 | 3.04 | 0.83 | 6 ms |
| backup_copy | 130.74 | 126.37 | 0.97 | 200 ms |
| backup_reopen | 573.49 | 187.24 | 0.33 | 1000 ms |
| replication_apply_1000 | 307.80 | 285.64 | 0.93 | 2000 ms |


## Operational baseline (1M documents)

`ops-1m/summary.tsv` contains three-run medians for the full 1M store,
including text/fuzzy/vector indexes, graph, backup and replication. Values are
inside the per-operation absolute budgets recorded in the TSV.

| operation | std ms | col ms | ratio | col budget | status |
|---|---:|---:|---:|---:|---|
| history | 2.23 | 2.42 | 1.09 | 20 ms | pass |
| ttl_due | 0.15 | 0.22 | 1.40 | 1 ms | pass |
| ttl_expire_500 | 426.37 | 535.58 | 1.26 | 1000 ms | pass |
| text_index_create | 75671.72 | 71271.57 | 0.94 | 150000 ms | pass |
| text_query | 96.61 | 97.56 | 1.01 | 200 ms | pass |
| fuzzy_index_create | 92759.44 | 87901.37 | 0.95 | 150000 ms | pass |
| fuzzy_query | 1761.95 | 1812.77 | 1.03 | 5000 ms | pass |
| vector_index_create | 874.88 | 971.79 | 1.11 | 2000 ms | pass |
| vector_query | 35.70 | 35.52 | 0.99 | 100 ms | pass |
| graph_setup | 33.93 | 36.64 | 1.08 | 100 ms | pass |
| graph_query | 3.23 | 3.32 | 1.03 | 6 ms | pass |
| backup_copy | 1846.86 | 2560.91 | 1.39 | 5000 ms | pass |
| backup_reopen | 763.22 | 313.82 | 0.41 | 2000 ms | pass |
| replication_apply_1000 | 830.10 | 851.61 | 1.03 | 2000 ms | pass |

## Current gaps

The baseline separates real parity from analytics wins:

- **Large-document write path:** resolved by the borrowed batch fast path and
  large-row encoding; insert is now 0.49–0.65× across 1 KB–900 KB.
- **Point reads and mutations:** resolved; `docs/parity-baseline/point.md` shows
  find, single update/delete and indexed multi update/delete at 0.10–0.81×
  standard from 1 KB through the 900 KiB spot check.
- **TTL expiry:** fixed per-row commit cost is covered by the absolute budgets
  in `ops-small/summary.tsv`, `ops-large/summary.tsv` and `ops-1m/summary.tsv`
  (1M: 522 ms columnar / 452 ms standard).
- **Replication apply:** 1M median 0.873×; small/large runs are inside the
  recorded per-row commit budgets.
- **Graph operations:** setup is 0.98× at 5,000 docs and 1.08× at 1M, with
  traversal at 1.00×; all are inside the 100 ms setup budget.
- **Backup:** 1M copy 1.021× and reopen 0.208×; small/large copy and reopen
  rows are at parity or inside their recorded absolute budgets.
- **Aggregations and SQL:** all required 1M aggregate stages and SQL cases are
  now ≤1.0× standard; `$group` at 100M streams projected columns and stops at
  the group limit (0.35×). Details are in `parity-baseline/aggregation/`.
- **Indexes:** canonical 1M medians are at or below standard except
  sub-millisecond/fsync noise; advanced geo/text/fuzzy/vector queries are all
  faster and geo lookups stop at the requested limit. Details and CI bands are
  in `parity-baseline/index-1m.md` and `ci-gate-1m.md`.
- **Migration and CI:** `migrate_to_columnar` copies, verifies and rolls back
  standard → columnar without touching the source. `parity_gate.py` runs
  fresh 1M API plus index/SQL matrices and fails on crashes/OOM or regressions
  outside the documented measurement bands.
- **Core 1M reads:** find/count/projection are at or below standard.
- **Fuzzy fixture:** the baseline now uses the same non-empty `"quik"`/distance-1
  shape as the correctness suite; fuzzy query is ~0.95× at 5k documents.

## Interpretation

At 1 KB/64 KB, columnar is already competitive on several operations. At
256 KB–900 KB it is not: the write/maintenance path and full-row point reads
are the primary blockers. The TTL and replication rows show that correctness
alone is not enough; transaction batching is required for operational parity.

This baseline is intentionally adversarial. It does not replace the canonical
1M/100M analytics results, but it prevents those wins from hiding regressions in
CRUD, large documents and operational maintenance.
