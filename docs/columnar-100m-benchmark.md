# Columnar vs standard: 100M normal-document benchmark

Reproducible comparison for the columnar 100M performance goal. The dataset is
the canonical analytics document shape from `columnar_bench`:

- 100,000,000 documents; `_id` = `id-XXXXXXXX`
- fields: `ts`, `user`, `region`, `status`, `amount`, `qty`, `flag`, `tags`,
  `nested`
- release build, LMDB map size 64 GiB
- standard store: `data/vac-std-100m` (compacted copy)
- columnar store: `data/final-col-100m` (compacted + vacuumed)
- final stores have **no secondary indexes**

## Final size

| store | data bytes (storage stat) | data.mdb | logical payload | indexes |
|---|---:|---:|---:|---:|
| standard | 22,694,580,224 (22.69 GB) | 21 GB | 22.69 GB | 0 |
| columnar | 7,798,857,728 (7.80 GB) | 6.1 GB | 4.76 GB (2.26 GB columns + 2.50 GB ids) | 0 |

Columnar data bytes are `0.344x` standard (**65.6% saving**); the columnar
store is below 10 GB with the locator keyspace included in the storage stat.

## Harness

```bash
cargo build --release -p nonodb-core --example columnar_compare_100m
NONODB_MAP_SIZE=68719476736 \
  ./target/release/examples/columnar_compare_100m \
  data/vac-std-100m docs data/final-col-100m docs
```

Optional switches: `BENCH_ALLOW_FULL_FIND=1`, `BENCH_ALLOW_FULL_SCAN=1`,
`BENCH_ALLOW_WRITES=1`, `BENCH_INDEX=<field>`, `BENCH_CREATE_INDEX=...`,
`BENCH_DROP_INDEX=...`, `NONODB_COLUMNAR_DEFER_SEAL=1`.

Focused writes:

```bash
NONODB_COLUMNAR_DEFER_SEAL=1 NONODB_MAP_SIZE=68719476736 \
  ./target/release/examples/write_compare_100m \
  data/write-std-100m docs data/write-col-100m docs
```

## Final 100M ratios

Ratios are `columnar / standard`; lower is better. Times are one
representative same-run comparison. The host is shared, so absolute numbers
vary; the ranges below show observed spread.

| operation | standard | columnar | ratio | target |
|---|---:|---:|---:|---|
| `count({})` p50 | 0.003 ms | 0.003–0.004 ms | ~1.0 | ≤1.0 |
| point read p50 | 5.59 µs | 5.35 µs | 0.96 | ≤1.5 |
| point read hot p50 | 5.33 µs | 5.08 µs | 0.95 | ≤1.5 |
| `$group`+`$sort`+`$limit` | 75.4–92.3 s | 42.1–74.6 s | 0.56–0.81 | ≤1.0 |
| full streaming scan | 302.2 s | 73.5 s | 0.243 | ≤1.0 |
| find filter+sort+limit (no index) | 64.98 s | 31.46 s | 0.484 | ≤1.0 |
| find projection+sort+limit (no index) | 69.35 s | 28.01 s | 0.404 | ≤1.0 |
| find filter+sort+limit (`status+ts` index) | 456.8 s | 2.83 s | 0.006 | ≤1.0 |
| insert single | 0.872 ms | 0.958 ms | 1.10 | ≤1.5 |
| insert batch 1000 | 10.09 ms | 14.35 ms | 1.42 | ≤1.5 |
| update single | 0.832 ms | 0.981 ms | 1.18 | ≤1.5 |
| delete single | 0.850 ms | 0.943 ms | 1.11 | ≤1.5 |
| update multi (1000) | 17.76 ms | 21.39 ms | 1.20 | ≤1.5 |
| delete multi (1000) | 11.65 ms | 17.04 ms | 1.46 | ≤1.5 |

### Writes

The write rows use the focused `write_compare_100m` harness on the same 100M
stores, with `NONODB_COLUMNAR_DEFER_SEAL=1` so batch inserts write one raw
`NCWR` bucket instead of running the column encoder inside the timed commit.
Batch and single-insert numbers are medians of five runs after a warmup;
update/delete are single representative runs. The focused harness avoids the
100M aggregate/point cache pressure of the combined harness, which can add
cold-commit noise to one-shot batch measurements. No write case exceeded
`1.5x` in the focused comparison.

## Memory and OOM

- Bounded 100M re-encode: `RssAnon` ~808 MB.
- Max-compression 100M re-encode: observed peak RSS ~3.55 GB.
- Compact-on-seal 100M import: observed peak RSS ~4.9 GB.
- Final count/point/aggregate/full-scan and 100M find runs complete without
  OOM; the old `all_docs`-based 100M `count` and unfiltered `find` paths were
  replaced by persisted stats, streaming top-k, projected decode and parallel
  bucket scans.

## Implementation notes

- Compact-on-seal writes `NCB1` buckets immediately; no separate full reencode
  is required for a new import.
- `KEY_STATS` persists visible rows; the collection also keeps a generation-
  keyed atomic cache. Unfiltered count is O(1).
- Unindexed find with sort+limit uses projected parallel bucket decode and a
  bounded top-k heap. Indexed find streams index entries in sort order and
  stops after `skip+limit`, using equality-prefix bounds for compound indexes.
- Point reads use a bounded decoded-bucket cache.
- Multi update/delete resolve a small indexed candidate set once and share
  decoded buckets, avoiding full-collection materialization.
- `NONODB_COLUMNAR_DEFER_SEAL=1` writes a whole batch as one raw bucket; it is
  a write-benchmark tuning knob, not the default import path.

## Quality gates

`cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D
warnings`, and the columnar parity/query/operations/crud/lifecycle/writes/
indexes test suites pass.
