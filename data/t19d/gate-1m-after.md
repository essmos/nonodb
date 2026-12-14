# Shard parity gate report

- Status: **PASS**
- Generated: `2026-12-12T22:15:49.116220+00:00`
- Work root: `/home/docker/nono-ts-general/data/comparable-1m/default`
- Collection: `docs`
- Ingest: `none`
- Benchmark runs: 3 (sample=10)
- Thresholds: targeted=1.10x, scatter=1.25x, fail=2.00x

## Checks

| check | status | detail |
|---|---|---|
| ingest.mode | PASS | reusing existing catalog |
| phase0.records | PASS | 1 record(s) from 1 JSON source(s) |
| phase0.other.exit | PASS | 1 other record(s) exited successfully |
| bench.run.1.exit | PASS | exit=0 wall=0.455s log=/home/docker/t19d-wt/data/t19d/logs-1m-after/bench-run-01.log |
| bench.run.2.exit | PASS | exit=0 wall=0.327s log=/home/docker/t19d-wt/data/t19d/logs-1m-after/bench-run-02.log |
| bench.run.3.exit | PASS | exit=0 wall=0.327s log=/home/docker/t19d-wt/data/t19d/logs-1m-after/bench-run-03.log |
| bench.metrics | PASS | parsed 3/3 benchmark run(s) |
| count.consistency | PASS | bench.stats=1000000, bench.count=1000000 |

## Benchmark medians

| metric | class | median | unit | samples | baseline | ratio | limit | status |
|---|---|---:|---|---:|---:|---:|---|---|
| count_ms | scatter | 0.056 | ms | 3 | 0.054011 | 1.0368 | scatter | PASS |
| find_limit_ms | scatter | 0.018 | ms | 3 | 0.132506 | 0.1358 | scatter | PASS |
| find_filter_sort_ms | scatter | 138.253 | ms | 3 | 258.527243 | 0.5348 | scatter | PASS |
| point_p50_ms | targeted | 0.005 | ms | 3 | 0.005738 | 0.8714 | median | PASS |
| point_p95_ms | targeted | 0.008 | ms | 3 | 2.706443 | 0.003 | p95 | PASS |
| count_rows | - | 1000000.0 | rows-or-bytes | 3 | - | - | - | - |
| find_limit_rows | - | 10.0 | rows-or-bytes | 3 | - | - | - | - |
| find_filter_sort_rows | - | 100.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_rows | - | 1000000.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_shards | - | 10.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_buckets | - | 10.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_data_bytes | - | 12701644.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_id_bytes | - | 46000280.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_open_bytes | - | 0.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_sealed_bytes | - | 12701644.0 | rows-or-bytes | 3 | - | - | - | - |
| point_n | - | 1000.0 | rows-or-bytes | 3 | - | - | - | - |

## Phase 0 / reencode JSON

| category | records | ok | failed | sum wall s | median wall s | max RSS MB |
|---|---:|---:|---:|---:|---:|---:|
| other | 1 | 1 | 0 | 319.033 | 319.033 | 5959.6 |

## Baseline comparisons

| metric | class | current | baseline | ratio | limit | status |
|---|---|---:|---:|---:|---|---|
| count_ms | scatter | 0.056 | 0.054011 | 1.0368 | scatter | PASS |
| point_p50_ms | targeted | 0.005 | 0.005738 | 0.8714 | median | PASS |
| find_filter_sort_ms | scatter | 138.253 | 258.527243 | 0.5348 | scatter | PASS |
| find_limit_ms | scatter | 0.018 | 0.132506 | 0.1358 | scatter | PASS |
| point_p95_ms | targeted | 0.008 | 2.706443 | 0.003 | p95 | PASS |

## Failures

- none

## Regressions to explain

- none

## Warnings

- none

## Artifacts

- JSON: `/home/docker/t19d-wt/data/t19d/gate-1m-after.json`
- Markdown: `/home/docker/t19d-wt/data/t19d/gate-1m-after.md`
- Logs: `/home/docker/t19d-wt/data/t19d/logs-1m-after`
- Baseline: `/home/docker/nono-ts-general/data/appendix-b/single-1m-baseline.json`
- Phase0 inputs: `/home/docker/nono-ts-general/data/perf-baseline/baseline-warm.json`

## Coverage note

This gate covers ingest success/count consistency, point lookup stability,
targeted vs scatter read timings, and phase0 import/reencode wall times.
It does not cover duplicate-key or cross-shard write rejection, restart
recovery, cursors, update/delete, sorted-result correctness, aggregation,
search/vector/graph fan-out, backup/restore, replication, or memory-budget
enforcement. Those need the Rust integration suite or a daemon-level e2e.
