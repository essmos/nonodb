# Shard parity gate report

- Status: **PASS**
- Generated: `2026-12-06T13:02:22.481229+00:00`
- Work root: `/home/docker/nono-ts-general/data/perf-1m`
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
| bench.run.1.exit | PASS | exit=0 wall=0.578s log=/home/docker/nono-ts-general/data/appendix-b/shard-gate-logs/bench-run-01.log |
| bench.run.2.exit | PASS | exit=0 wall=0.57s log=/home/docker/nono-ts-general/data/appendix-b/shard-gate-logs/bench-run-02.log |
| bench.run.3.exit | PASS | exit=0 wall=0.613s log=/home/docker/nono-ts-general/data/appendix-b/shard-gate-logs/bench-run-03.log |
| bench.metrics | PASS | parsed 3/3 benchmark run(s) |
| count.consistency | PASS | manifest=1000000, bench.stats=1000000, bench.count=1000000 |

## Benchmark medians

| metric | class | median | unit | samples | baseline | ratio | limit | status |
|---|---|---:|---|---:|---:|---:|---|---|
| count_ms | scatter | 0.131 | ms | 3 | 11.545232 | 0.0113 | scatter | PASS |
| find_limit_ms | scatter | 0.195 | ms | 3 | 1.632402 | 0.1195 | scatter | PASS |
| find_filter_sort_ms | scatter | 444.898 | ms | 3 | 963.837286 | 0.4616 | scatter | PASS |
| point_p50_ms | targeted | 0.032 | ms | 3 | 0.351713 | 0.091 | median | PASS |
| point_p95_ms | targeted | 15.973 | ms | 3 | 16.356712 | 0.9765 | p95 | PASS |
| count_rows | - | 1000000.0 | rows-or-bytes | 3 | - | - | - | - |
| find_limit_rows | - | 10.0 | rows-or-bytes | 3 | - | - | - | - |
| find_filter_sort_rows | - | 100.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_rows | - | 1000000.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_shards | - | 10.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_buckets | - | 1959.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_data_bytes | - | 265746512.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_id_bytes | - | 55960000.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_open_bytes | - | 2410513.0 | rows-or-bytes | 3 | - | - | - | - |
| stats_sealed_bytes | - | 263335999.0 | rows-or-bytes | 3 | - | - | - | - |
| point_n | - | 10.0 | rows-or-bytes | 3 | - | - | - | - |

## Phase 0 / reencode JSON

| category | records | ok | failed | sum wall s | median wall s | max RSS MB |
|---|---:|---:|---:|---:|---:|---:|
| other | 1 | 1 | 0 | 319.033 | 319.033 | 5959.6 |

## Baseline comparisons

| metric | class | current | baseline | ratio | limit | status |
|---|---|---:|---:|---:|---|---|
| point_p95_ms | targeted | 15.973 | 16.356712 | 0.9765 | p95 | PASS |
| find_filter_sort_ms | scatter | 444.898 | 963.837286 | 0.4616 | scatter | PASS |
| find_limit_ms | scatter | 0.195 | 1.632402 | 0.1195 | scatter | PASS |
| point_p50_ms | targeted | 0.032 | 0.351713 | 0.091 | median | PASS |
| count_ms | scatter | 0.131 | 11.545232 | 0.0113 | scatter | PASS |

## Failures

- none

## Regressions to explain

- none

## Warnings

- none

## Artifacts

- JSON: `/home/docker/nono-ts-general/data/appendix-b/shard-gate-1m.json`
- Markdown: `/home/docker/nono-ts-general/data/appendix-b/shard-gate-1m.md`
- Logs: `/home/docker/nono-ts-general/data/appendix-b/shard-gate-logs`
- Baseline: `/home/docker/nono-ts-general/data/appendix-b/shard-baseline-1m.json`
- Phase0 inputs: `/home/docker/nono-ts-general/data/perf-baseline/baseline-warm.json`

## Coverage note

This gate covers ingest success/count consistency, point lookup stability,
targeted vs scatter read timings, and phase0 import/reencode wall times.
It does not cover duplicate-key or cross-shard write rejection, restart
recovery, cursors, update/delete, sorted-result correctness, aggregation,
search/vector/graph fan-out, backup/restore, replication, or memory-budget
enforcement. Those need the Rust integration suite or a daemon-level e2e.
