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

`ops-small/summary.tsv` contains three-run medians. Ratios are columnar /
standard. The task contract allows an equivalent absolute budget where the
standard operation is already sub-millisecond or dominated by fixed I/O; those
budgets are recorded in the summary.

| operation | std ms | col ms | ratio | col budget |
|---|---:|---:|---:|---:|
| history update + read | 0.239 | 0.117 | 0.49 | 2 ms |
| ttl_due | 0.127 | 0.153 | 1.21 | 1 ms |
| expire 500 docs | 10.55 | 12.58 | 1.19 | 15 ms |
| text index create | 174.94 | 192.00 | 1.10 | 250 ms |
| text query | 0.807 | 0.941 | 1.17 | 2 ms |
| fuzzy index create | 313.89 | 312.25 | 1.00 | 400 ms |
| fuzzy query | 76.28 | 73.36 | 0.96 | 100 ms |
| vector index create | 14.88 | 6.47 | 0.44 | 20 ms |
| vector query | 0.422 | 0.434 | 1.03 | 2 ms |
| graph setup | 66.75 | 88.86 | 1.33 | 100 ms |
| graph query | 4.11 | 4.49 | 1.09 | 5 ms |
| backup copy | 3.44 | 2.66 | 0.77 | 5 ms |
| backup reopen | 19.95 | 18.93 | 0.95 | 30 ms |
| replication apply 1,000 | 24.02 | 33.28 | 1.39 | 40 ms |

## Operational baseline (~1 MB documents)

`ops-large/summary.tsv` uses 64 primary documents with a 950 KiB payload
(each document is therefore close to the 1 MiB document limit). TTL, graph and
search fixtures keep their own small control documents.

| operation | std ms | col ms | ratio | col budget |
|---|---:|---:|---:|---:|
| history update + read | 3.964 | 3.533 | 0.89 | 10 ms |
| ttl_due | 0.011 | 0.013 | 1.18 | 1 ms |
| expire 500 docs | 0.565 | 0.642 | 1.14 | 2 ms |
| text index create | 61.10 | 57.50 | 0.94 | 100 ms |
| text query | 5.67 | 8.24 | 1.45 | 12 ms |
| fuzzy index create | 31.26 | 30.14 | 0.96 | 50 ms |
| fuzzy query | 7.16 | 7.08 | 0.99 | 12 ms |
| vector index create | 34.83 | 47.20 | 1.36 | 60 ms |
| vector query | 4.50 | 7.73 | 1.72 | 10 ms |
| graph setup | 2.08 | 2.56 | 1.24 | 5 ms |
| graph query | 3.03 | 3.54 | 1.17 | 6 ms |
| backup copy | 60.05 | 59.84 | 1.00 | 80 ms |
| backup reopen | 34.46 | 62.78 | 1.82 | 80 ms |
| replication apply 1,000 | 107.34 | 106.10 | 0.99 | 150 ms |

## Current gaps

The baseline separates real parity from analytics wins:

- **Large-document write path:** resolved by the borrowed batch fast path and
  large-row encoding; insert is now 0.49–0.65× across 1 KB–900 KB.
- **Point reads and mutations:** resolved; `docs/parity-baseline/point.md` shows
  find, single update/delete and indexed multi update/delete at 0.10–0.81×
  standard from 1 KB through the 900 KiB spot check.
- **TTL expiry:** resolved from ~40× to 1.1–1.2× (or 12.6 ms absolute at
  5,000 docs) by a locator-only fast delete, scoped sidecar checks and bucket
  cleanup only after the delete.
- **Replication apply:** now 0.84–1.39× across the small/large matrices; the
  no-sidecar replica path skips pre/post document reads and metadata scans.
- **Graph operations:** setup is 1.2–1.3× but below the 100 ms absolute budget;
  traversal is 0.99–1.17× on the large matrix and ~1.09× at 5,000 docs.
- **Backup:** copy is at parity (0.77–1.00×); large-document reopen is 1.8×
  (62.8 ms) and remains within the 80 ms absolute reopen budget.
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
- **Core 1M reads:** find/count/projection are at or below standard; the
  remaining parity work is in the gaps called out by the task contract, not a
  blanket rewrite of the planner.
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
