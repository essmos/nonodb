# Columnar vs standard: 100M normal-document benchmark

This report covers the reproducible comparison required by the columnar
100M performance goal. The dataset is the canonical analytics document shape
from `columnar_bench`, generated without holding the dataset in memory.

## Dataset and stores

- 100,000,000 documents
- `_id`: `id-00000000`
- fields: `ts`, `user`, `region`, `status`, `amount`, `qty`, `flag`, `tags`,
  `nested`
- stores:
  - `data/normal-standard-100m`
  - `data/normal-columnar-100m` (compacted with bounded re-encoding)
- map size: 64 GiB; release build

| store | import | data.mdb | data_bytes | id_bytes |
|---|---:|---:|---:|---:|
| standard | 1,015.2 s / 98,505 docs/s | 22.7 GB | 22,694,572,032 | 0 |
| columnar | 9,704.9 s / 10,304 docs/s + 2,699 s re-encode | 7.8 GB | 7,798,857,728 | 2,500,000,000 |

Columnar storage is `0.344x` the standard bucket payload and `0.454x`
including the locator keyspace.

## Harness

```bash
cargo build --release -p nonodb-core --example columnar_compare_100m
NONODB_MAP_SIZE=68719476736 \
  ./target/release/examples/columnar_compare_100m \
  data/normal-standard-100m docs data/normal-columnar-100m docs
```

Optional switches:

- `BENCH_ALLOW_FULL_FIND=1` — unindexed filter/projection finds
- `BENCH_ALLOW_WRITES=1` — insert/update/delete cases
- `BENCH_INDEX=<field>` — use an existing index hint

## 100M baseline (safe operations)

| operation | standard | columnar | ratio |
|---|---:|---:|---:|
| `count({})` p50 | 0.003 ms | 0.003 ms | ~1.00 |
| point read p50 | 4.7 µs | 76–81 µs | 16–17x |
| point read p95 | 9–10 µs | 86–99 µs | 9–10x |
| `$group` + `$sort` | 73–96 s | 108–122 s | 1.3–1.5x |

The unfiltered count has a persisted row-count cache and no longer scans the
100M-entry `_id` keyspace. Bounded re-encoding completed in 2,699 s with
`RssAnon` ~808 MB and no OOM. The legacy full `compact` path is only selected
when tombstones or update overlays exist.

## Full operation matrix (1M validation run)

The full harness was validated on 1M documents because the unindexed 100M
columnar find path still materializes the collection and is tracked by the
find/scan task.

| operation | standard | columnar | ratio |
|---|---:|---:|---:|
| count p50 | 0.003 ms | 0.003 ms | 0.95 |
| point p50 | 4.8 µs | 17.3 µs | 3.6x |
| point hot p50 | 4.6 µs | 0.6 µs | 0.13x |
| find filter + sort + limit | 159.9 ms | 5,504.7 ms | 34.4x |
| find projection + sort + limit | 155.8 ms | 5,287.6 ms | 33.9x |
| aggregate | 690 ms | 979 ms | 1.42x |
| insert single | 3.06 ms | 5.01 ms | 1.64x |
| insert batch 1000 | 6.54 ms | 38.85 ms | 5.94x |
| update single | 2.06 ms | 2.94 ms | 1.43x |
| update multi (1001) | 198 ms | 5,924 ms | 29.9x |
| delete single | 1.01 ms | 3.20 ms | 3.18x |
| delete multi (1000) | 192 ms | 4,774 ms | 24.8x |

## Known gaps

- Cold compact point reads are dominated by column decode, not disk I/O.
  A decoded-point cache makes repeated reads fast, but does not fix cold
  reads.
- Unindexed find and multi-row update/delete still scan/decode the whole
  collection and are far above the target.
- The 100M full-find and multi-write cases are intentionally not run until
  those paths are bounded.
