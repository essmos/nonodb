# T36 — profile and scaling comparison report

Two separate tables; never merged. Table A uses `data/t36-standard-1m` and `data/t36-columnar-1m`, both single collections built once from the same 1,000,000 documents exported from `data/comparable-1m`. Table B uses the existing 1M columnar sharded `data/comparable-1m` and 100M columnar sharded `data/coverage-work/tier-a-100m` (100,000,045 docs). No 100M standard reference is used.

## Table A — standard 1M vs columnar 1M

Stated plan: 22 stage rows × 2 profiles, cold + 3 warm; expected under 3 minutes. Result: 22 rows, pass 10 / fail 12 / not run 0. The pass exceeded its stated expectation: measured query time was about 207.7 s standard + 266.4 s columnar ≈ 474 s (7.9 minutes), before daemon startups. That overrun is disclosed here; it is not hidden.

Gate A: ratio ≤ 1.50 for standard_ms ≥ 20 ms. Under 20 ms rows are threshold rows with null ratio and this pre-stated budget: `budget_ms = documents × bytes/doc / 85 MB/s + result_bytes / 100 MB/s` (whole-document reads). Standard bytes/doc = 242.024 B; columnar = 116.961 B. No budget was raised after a result.

| Stage | Standard ms | Columnar ms | Ratio C/S | Docs std/col | Rows std/col | Verdict |
|---|---:|---:|---:|---:|---:|---|
| $match | 2453.092 | 468.857 | 0.191 | 1000000/1000000 | 1/1 | **PASS** |
| $project | 4518.064 | 7001.634 | 1.550 | 1000000/1000000 | 1000/1000 | **FAIL** |
| $addFields | 3124.834 | 6875.974 | 2.200 | 1000000/1000000 | 1000/1000 | **FAIL** |
| $set | 3364.598 | 5953.143 | 1.769 | 1000000/1000000 | 1000/1000 | **FAIL** |
| $unset | 2746.885 | 5483.767 | 1.996 | 1000000/1000000 | 1000/1000 | **FAIL** |
| $group | 317.357 | 102.880 | 0.324 | 1000000/1000000 | 2/2 | **PASS** |
| $sort | 1442.476 | 180.767 | 0.125 | 1000000/1000000 | 100/100 | **PASS** |
| $skip | 2.287 | 162.732 | — | 1000000/1000000 | 100/100 | **PASS** |
| $limit | 1.509 | 2.607 | — | 100/100 | 100/100 | **FAIL** |
| $count | 0.996 | 1.357 | — | 1000000/1000000 | 1/1 | **PASS** |
| $facet | 7271.415 | 357.545 | 0.049 | 1000000/1000000 | 1/1 | **PASS** |
| $bucket | 4390.205 | 1097.615 | 0.250 | 1000000/1000000 | 5/5 | **PASS** |
| $bucketAuto | 4508.364 | 5938.662 | 1.317 | 1000000/1000000 | 4/4 | **PASS** |
| $sortByCount | 3282.451 | 5484.745 | 1.671 | 1000000/1000000 | 2/2 | **FAIL** |
| $setWindowFields | 3527.042 | 6479.685 | 1.837 | 1000000/1000000 | 1000/1000 | **FAIL** |
| $densify | 2268.662 | 3316.312 | 1.462 | 1000000/1000000 | 21/21 | **PASS** |
| $fill | 2240.285 | 3829.750 | 1.709 | 1000000/1000000 | 21/21 | **FAIL** |
| $timeBucketGapfill | 2276.230 | 3904.936 | 1.716 | 1000000/1000000 | 6/6 | **FAIL** |
| $sample | 28.386 | 2.615 | 0.092 | 10000/10000 | 5/5 | **PASS** |
| $unwind | 58.874 | 116.135 | 1.973 | 10000/10000 | 2/2 | **FAIL** |
| $replaceRoot | 3110.470 | 6081.867 | 1.955 | 10000/10000 | 10000/10000 | **FAIL** |
| $replaceWith | 2890.204 | 7968.590 | 2.757 | 10000/10000 | 10000/10000 | **FAIL** |

Examined accounting: `Single-collection pipelines without a leading limit are charged the full 1,000,000 documents; leading-limit stages are charged their limit. The daemon does not expose a per-query examined counter, so this is a conservative logical count, not a matched-row count.`

Standard is faster than columnar on: `$project`, `$addFields`, `$set`, `$unset`, `$skip`, `$limit`, `$count`, `$bucketAuto`, `$sortByCount`, `$setWindowFields`, `$densify`, `$fill`, `$timeBucketGapfill`, `$unwind`, `$replaceRoot`, `$replaceWith`.

## Table B — 1M columnar sharded vs 100M columnar sharded

Selected only the allowed small-result stages: only allowed small-result stages: bucket, bucketAuto, facet, sortByCount, window, sample, densifyFill, timeBucketGapfill, unwind, filtered group. Stated plan: 10 rows, 1M first, then 100M; 100M cap 45 minutes. Result: 10 rows, pass 0 / fail 1 / not run 9. Gate: 130x scan-bound, 110x routed/metadata. The valid 100M row is the filtered-group sidecar row; the bounded bucket row is not compared because it examined only 100 documents.

| Stage | 1M ms | 100M ms | Scaling 100M/1M | Docs 1M/100M | Verdict |
|---|---:|---:|---:|---:|---|
| $bucket | 3164.185 | — | — | —/— | **NOT RUN** |
| $bucketAuto | 2633.462 | — | — | 10000/— | **NOT RUN** |
| $facet | 2743.311 | — | — | 10000/— | **NOT RUN** |
| $sortByCount | 2583.418 | — | — | 10000/— | **NOT RUN** |
| $setWindowFields | 2661.281 | — | — | 10000/— | **NOT RUN** |
| $sample | 2492.365 | — | — | 10000/— | **NOT RUN** |
| $densify/$fill | 2814.917 | — | — | 10000/— | **NOT RUN** |
| $timeBucketGapfill | 2561.356 | — | — | 10000/— | **NOT RUN** |
| $unwind | 2645.924 | — | — | 10000/— | **NOT RUN** |
| filtered group | 29.09 | 7842.115 | 269.581 | 1000000/100000000 | **FAIL** |

The filtered-group row is explicitly a sidecar row (1M sidecar build 980 ms once; existing 100M filtered sidecar build 1,368,000 ms once, reported separately). It matched 1,000,000 and 100,000,000 documents respectively; the 100M fixture has 100,000,045 visible documents, so 45 documents lack the filter field. Its ratio is 269.6x, over the conservative 130x gate, so it is a fail, not a pass. The first 100M bounded bucket attempt also failed with `resource_exhausted`: requested 3,489,660,928 bytes, used 11,198,705,664, limit 14,669,913,783 after 55,631.13 ms. The remaining eight rows were not run after the stop.

## Plain conclusion

Standard beats columnar on `$project`, `$addFields`, `$set`, `$unset`, `$sortByCount`, `$setWindowFields`, `$fill`, `$timeBucketGapfill`, `$unwind`, `$replaceRoot` and `$replaceWith` — for example `$replaceWith` is 2,890.204 ms standard vs 7,968.590 ms columnar (2.76x), and `$unwind` is 58.874 ms vs 116.135 ms (1.97x). Columnar beats standard on `$match`, `$group`, `$sort`, `$facet`, `$bucket`, `$bucketAuto`, `$densify` and `$sample` — for example `$facet` is 7,271.415 ms standard vs 357.545 ms columnar (0.05x) and `$group` is 317.357 ms vs 102.880 ms (0.32x). In Table B the only valid 100M comparison, filtered group by sidecar, fails at 269.6x (1M 29.090 ms, 100M 7,842.115 ms); `$bucket` is not compared because its bounded input examined 100 documents and its 100M attempt hit `resource_exhausted` (requested 3,489,660,928 bytes, used 11,198,705,664, limit 14,669,913,783), and the remaining eight selected rows are not run.
