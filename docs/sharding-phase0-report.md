# Sharding Phase 0 — 10×10M logical collection benchmark

**Status:** PASS — logical collection `docs` over 10 physical shards works end to end.

- Root: `data/shard-phase0`
- Logical name: `docs` (suffix sharding, `SHARD_KEY=suffix`)
- `NONODB_MAP_SIZE` / `SHARD_MAP_SIZE`: 34359738368 (32 GiB)
- Source: `data/smoke-10m/events.jsonl.gz` (same 10M docs re-imported 10× so every shard holds 10M rows)
- Mode: import with `--parallel 1 --trusted`, then `MODE=reencode` compact per shard, then one logical attach, then read bench.

## Headline numbers

| Metric | Value |
|---|---|
| Logical `count` | **100,000,000** |
| `count()` latency | 5.965 ms (sample=2000 run) |
| Physical shards | 10 |
| Rows per shard | 10,000,000 |
| Buckets per shard (post-compact) | 21,815 |
| Post-reencode data bytes (sum) | 29,571,374,344 (~29.57 GB) |
| id bytes (sum) | 5,600,008,640 (~5.6 GB) |
| open bytes / sealed bytes (logical stats) | 0 / 29,571,374,344 |
| Total import wall (serial) | 18,400.8 s (~5.11 h) |
| Total reencode wall (serial) | 7,892.0 s (~2.19 h) |
| On-disk footprint `data/shard-phase0` | ~68 GB |
| Free disk at completion | 108 GB (66% used of 310 GB) |

All 10 imports and all 10 reencodes finished with `exit_code = 0`.

## Per-shard import

Import JSONs: `data/shard-phase0/phase0-import-shard-XX.json`. `data_bytes` is the importer's pre-compact counter (~4.15 GB/shard).

| Shard | Exit | Wall (s) | Peak RSS (MB) | CPU % | Rows | data_bytes | docs/s |
|---|---|---|---|---|---|---|---|
| 00 | 0 | 1338.007 | 1984.8 | 124.66 | 10,000,000 | 4,153,384,960 | 7525.6 |
| 01 | 0 | 1388.016 | 1783.1 | 121.52 | 10,000,000 | 4,151,672,832 | 7279.6 |
| 02 | 0 | 1630.435 | 1910.3 | 103.67 | 10,000,000 | 4,153,614,336 | 6177.8 |
| 03 | 0 | 1956.033 | 1738.8 | 88.05 | 10,000,000 | 4,152,963,072 | 5146.2 |
| 04 | 0 | 1934.390 | 1861.2 | 88.99 | 10,000,000 | 4,151,197,696 | 5194.8 |
| 05 | 0 | 2048.789 | 1924.1 | 83.94 | 10,000,000 | 4,152,078,336 | 4894.8 |
| 06 | 0 | 1916.103 | 1884.7 | 90.17 | 10,000,000 | 4,153,602,048 | 5238.6 |
| 07 | 0 | 2167.965 | 1852.5 | 78.94 | 10,000,000 | 4,151,349,248 | 4631.8 |
| 08 | 0 | 1949.629 | 1849.1 | 88.25 | 10,000,000 | 4,154,281,984 | 5149.1 |
| 09 | 0 | 2071.412 | 1818.1 | 83.71 | 10,000,000 | 4,153,286,656 | 4847.8 |

Observation: throughput degrades across the run (7526 → 4632 docs/s) because later imports ran concurrently with per-shard reencode compacts (single-threaded serialized workload) — expected contention, not a failure.

## Per-shard reencode (compact)

Reencode JSONs: `data/shard-phase0/phase0-reencode-shard-XX.json`; `after:` line in `data/shard-phase0/reencode-XX.log`. All compacts run serially (never two at once, per requirement).

| Shard | Exit | Wall (s) | Peak RSS (MB) | CPU % | Rows | data_bytes (post) | Buckets | On-disk (B) |
|---|---|---|---|---|---|---|---|---|
| 00 | 0 | 806.004 | 4751.3 | 150.76 | 10,000,000 | 2,957,113,671 | 21,815 | 7,247,560,704 |
| 01 | 0 | 806.401 | 4216.9 | 151.54 | 10,000,000 | 2,957,134,793 | 21,815 | 7,245,766,656 |
| 02 | 0 | 835.088 | 3942.1 | 145.61 | 10,000,000 | 2,957,136,192 | 21,815 | 7,247,699,968 |
| 03 | 0 | 828.796 | 4545.4 | 145.79 | 10,000,000 | 2,957,128,245 | 21,815 | 7,246,979,072 |
| 04 | 0 | 763.797 | 5136.8 | 156.01 | 10,000,000 | 2,957,142,839 | 21,815 | 7,245,312,000 |
| 05 | 0 | 813.894 | 4860.4 | 146.50 | 10,000,000 | 2,957,156,636 | 21,815 | 7,246,065,664 |
| 06 | 0 | 786.971 | 4579.9 | 151.97 | 10,000,000 | 2,957,142,430 | 21,815 | 7,247,544,320 |
| 07 | 0 | 774.198 | 4316.6 | 153.99 | 10,000,000 | 2,957,140,240 | 21,815 | 7,245,656,064 |
| 08 | 0 | 838.071 | 4209.3 | 142.96 | 10,000,000 | 2,957,140,860 | 21,815 | 7,248,408,576 |
| 09 | 0 | 638.819 | 5603.4 | 177.22 | 10,000,000 | 2,957,138,438 | 21,815 | 7,247,347,712 |

Reencode shrinks logical data bytes from ~4.15 GB to ~2.957 GB per shard (~28.8% reduction). Peak RSS during compact is high (~4–5.6 GB per shard process) — relevant for sizing.

## Logical attach

```
SHARD_KEY=suffix SHARD_MAP_SIZE=34359738368 \
  ./target/release/examples/shard_attach data/shard-phase0 docs \
  <abs>/shard-00 ... <abs>/shard-09
=> attached: name=docs shards=10 count=100000000 version=1   (exit 0)
```

Stats from bench open:
```
stats shards=10 rows=100000000 buckets=218150 data_bytes=29571374344 \
      id_bytes=5600008640 open_bytes=0 sealed_bytes=29571374344
```

## Read benchmark

### sample = 2000 (`shard_bench ... docs 2000`, saved in `data/shard-phase0/shard_bench.log`)

| Metric | Value |
|---|---|
| count | 100,000,000 in 5.965 ms |
| find_limit_2000 | 2000 rows in 13,561.952 ms |
| point p50 / p95 | 0.439 ms / 0.483 ms (n=2000) |
| find_filter_sort (`{"status":"paid"}` sort ts desc) | 100 rows in 174,204.777 ms |

### sample = 100 (`shard_bench ... docs 100`, saved in `data/shard-phase0/shard_bench_100.log`)

| Metric | Value |
|---|---|
| count | 100,000,000 in 12.212 ms |
| find_limit_100 | 100 rows in 13,215.323 ms |
| point p50 / p95 | 0.458 ms / 0.496 ms (n=100) |
| find_filter_sort | 100 rows in 184,751.213 ms |

## Zatrzymany single-collection 30M (kontekst)

Osobny, wcześniejszy run single-collection columnar został zatrzymany na 30M,
bo throughput spadł z ~11k do ~1.1k docs/s; proces miał wtedy ~12 GB danych i
nie uległ awarii. Nie ma z niego pełnego artefaktu importu/compactu, więc nie
jest traktowany jako ukończony benchmark — służy tylko jako punkt odniesienia
dla decyzji o shardingu:

| Parametr | 30M single-collection (zatrzymany) | 100M sharded |
|---|---:|---:|
| Throughput w trakcie | ~11k → ~1.1k docs/s | ~5.4k docs/s średnio (10×10M) |
| Dane na dysku | ~12 GB przy 30M | ~68 GB przy 100M |
| Dalszy scaling | jeden writer/env | 10 niezależnych env |

Wniosek: single-collection nie skaluje się liniowo przez jeden LMDB writer;
sharding usuwa to ograniczenie kosztem scatter-gather.

## Porównanie 10M vs 100M

Wcześniejsze pomiary 10M pochodzą z tego samego datasource i hosta; 100M to
10 shardów po 10M. Czasy importu są sumą ścienną wszystkich procesów, więc
nie są bezpośrednio równoległe.

| Parametr | 10M standard | 10M columnar | 100M sharded |
|---|---:|---:|---:|
| Import wall | 534.4 s | 1497.3 s | 18,400.8 s (10×10M, serial) |
| Import docs/s | 18,717 | 6,716 | ~5,434 (średnio) |
| Dane po imporcie | 20.55 GB | 4.62 GB | 41.5 GB (10×4.15 GB) |
| Dane po compact | — | — | 29.57 GB |
| `count` | ms | ms | 5.965 ms |
| Point p50 | — | — | 0.439 ms |
| `find_filter` + sort | 76.1 s | 7.1 s (TopK fast path) | 174.2 s (100 rows, scatter) |

Wnioski:

- 100M mieści się w dysku i budżecie RAM (szczyt importu ~2 GB/proces,
  compact ~5.6 GB/proces, tylko jeden compact naraz).
- Sharding skaluje pojemność, ale nie przyspiesza automatycznie zapytań
  scatter: `find_filter_sort` na 100M jest ~24× wolniejszy niż 10M columnar.
- Punktowe odczyty pozostają szybkie (~0.44 ms), bo trafiają do jednego sharda.
- Import 100M w Phase 0 był wykonany jako 10 niezależnych importów + attach;
  docelowy `shard_import` z manifestem/resume jest w Fazie 3.

## Interpretation / risks

- **100M logical collection works.** `count` is exact (100,000,000) and cheap (ms). Point lookups via `find_by_key` are excellent (~0.44 ms p50, ~0.48 ms p95) because suffix sharding routes directly to the owning shard.
- **`find_limit` is slow and roughly flat vs limit** (~13.5 s for both 100 and 2000 rows). This indicates the query is not short-circuiting across shards — it appears to scan/collect before stopping. This is a performance risk worth a Phase 1 optimization, not a correctness problem.
- **`find_filter_sort` is very slow** (~174–185 s for 100 rows). Full filter + global sort across 100M rows is the dominant bottleneck; any paged UI query using filter+sort will be impractical at this scale without an index/secondary structure.
- **Compact RSS is high** (up to ~5.6 GB per shard process). Only one compact at a time was used; running several concurrently on this host risks OOM.
- **Import throughput declines under concurrent compaction** (7526 → 4632 docs/s). For a clean throughput number, imports should run isolated from compacts.
- **Disk:** fine (108 GB free at end, ~68 GB total). No action needed.
- No source code changed, nothing committed.

Raw data: `data/shard-phase0/phase0-summary.json`.
