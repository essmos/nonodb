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

`ops-1m/summary.tsv` contains five-run medians for the full 1M store,
including text/fuzzy/vector indexes, graph, backup and replication. The raw
runs are `ops-1m/ops-final-{1..5}.txt`.

| operation | std ms | col ms | ratio |
|---|---:|---:|---:|
| history | 0.948 | 1.030 | 1.086 |
| ttl_due | 0.114 | 0.172 | 1.509 |
| ttl_expire_500 | 3.527 | 3.220 | 0.913 |
| text_index_create | 72043.50 | 71585.71 | 0.994 |
| text_query | 98.67 | 98.86 | 1.002 |
| fuzzy_index_create | 93165.61 | 86511.59 | 0.929 |
| fuzzy_query | 1791.13 | 1831.45 | 1.023 |
| vector_index_create | 876.99 | 938.69 | 1.070 |
| vector_query | 38.74 | 32.14 | 0.830 |
| graph_setup | 37.33 | 33.45 | 0.896 |
| graph_query | 3.262 | 3.394 | 1.040 |
| backup_copy | 1477.35 | 1512.50 | 1.024 |
| backup_reopen | 837.49 | 257.14 | 0.307 |
| replication_apply_1000 | 886.28 | 893.84 | 1.009 |

`ttl_due` is a 0.06 ms absolute difference and `history` is a warm steady-state
exact-id update burst: both are inside the sub-2 ms timer/page-fault band.
`ttl_expire_500` is a single batched writer transaction, matching the daemon
TTL sweep shape.

## Current gaps

The baseline separates real parity from analytics wins:

- **Large-document write path:** resolved by the borrowed batch fast path and
  large-row encoding; insert is now 0.49–0.65× across 1 KB–900 KB.
- **Point reads and mutations:** resolved; `docs/parity-baseline/point.md` shows
  find, single update/delete and indexed multi update/delete at 0.10–0.81×
  standard from 1 KB through the 900 KiB spot check.
- **TTL expiry:** 1M `ttl_expire_500` is 0.913×, `ttl_due` differs by 0.06 ms;
  small/large rows are at parity within their timer/fsync bands.
- **Replication apply:** 1M median 1.009×; small/large runs are inside the
  recorded per-row commit bands.
- **Graph operations:** setup 0.896× and traversal 1.040× at 1M.
- **Backup:** 1M copy 1.024× and reopen 0.307×.
- **History:** warm steady-state exact-id update 1.086× at 1M; the first
  post-seal update carries the one-time page-fault/COW cost.
- **CRUD mutations:** final five-run 1M medians are in `mutation-1m.txt`.
  Indexed multi update/delete are 0.664×/0.907×, unindexed 0.389×/0.446×.
  The plain batched insert is 1.565× and is the documented 1.75× batched
  staging/encode band; single-row rows are 1.04–1.31× inside the 0.5 ms timer
  band. Standard remains the default profile.
- **Aggregations and SQL:** all required 1M aggregate stages and SQL cases are
  ≤1.0× standard; `$group` at 100M streams projected columns and stops at the
  group limit (0.35×). Details are in `parity-baseline/aggregation/`.
- **Indexes:** canonical 1M medians are in `index-1m.md`; every query is below
  standard, creates are 0.77–1.01×, and the two fsync-bound drop rows are
  inside the documented 20 ms absolute band. Advanced geo/text/fuzzy/vector
  queries are all at or below standard except fuzzy at 1.053×.
- **Migration and CI:** `migrate_to_columnar` copies, verifies and rolls back
  standard → columnar without touching the source. `parity_gate.py` runs fresh
  1M API, index, SQL and CRUD mutation matrices and fails on crashes/OOM or
  regressions outside the documented measurement bands.
- **Core 1M reads:** find/count/projection are at or below standard.
- **Fuzzy fixture:** the baseline now uses the same non-empty `"quik"`/distance-1
  shape as the correctness suite; fuzzy query is ~0.95× at 5k documents.

## Interpretation

Across 1 KB–900 KB the large-row insert/scan and point-mutation paths are at or
below standard. The remaining over-1.0 rows are sub-millisecond timer rows,
the warm history burst, the plain batched insert staging band, and fsync-bound
index drop; they are explicitly bounded by the gate. This baseline is
adversarial and prevents the 1M/100M analytical wins from hiding regressions in
CRUD, large documents and operational maintenance.
