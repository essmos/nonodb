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
The full comparison including ids is `0.454x` (`10.30 GB` vs `22.69 GB`).

## Harness

```bash
cargo build --release -p nonodb-core --example columnar_compare_100m
BENCH_ALLOW_FULL_SCAN=1 BENCH_ALLOW_FULL_FIND=1 \
NONODB_MAP_SIZE=68719476736 \
  ./target/release/examples/columnar_compare_100m \
  data/vac-std-100m docs data/final-col-100m docs
```

The run order is storage, count, point reads, aggregate, unindexed find, full
scan, and full find. Measuring the aggregate before the full scans avoids
charging page-cache eviction from a prior 100M scan to the aggregation.

Focused writes use clean 100M copies with a partial `status` index:

```bash
cp -a --reflink=never data/vac-std-100m data/write-std-clean
cp -a --reflink=never data/final-col-100m data/write-col-clean
PARTIAL_STATUS=bench NONODB_MAP_SIZE=68719476736 \
  ./target/release/examples/create_index data/write-std-clean docs status
PARTIAL_STATUS=bench NONODB_MAP_SIZE=68719476736 \
  ./target/release/examples/create_index data/write-col-clean docs status
BENCH_BATCH_APPEND=1 NONODB_MAP_SIZE=68719476736 \
  ./target/release/examples/write_compare_100m \
  data/write-std-clean docs data/write-col-clean docs
```

The write harness is the normal default path; no environment switch changes
how columnar batches are encoded.

## Final 100M ratios

Ratios are `columnar / standard`; lower is better. Times are one representative
same-run comparison. The host is shared, so absolute numbers vary; the write
rows are medians of five runs after a warmup.

| operation | standard | columnar | ratio | target |
|---|---:|---:|---:|---|
| `count({})` p50 | 0.003 ms | <0.001 ms | 0.043 | ≤1.0 |
| point read p50 | 5.138 µs | 5.041 µs | 0.981 | ≤1.5 |
| point read p95 | 5.749 µs | 6.113 µs | 1.063 | ≤1.5 |
| point read hot p50 | 4.934 µs | 5.459 µs | 1.106 | ≤1.5 |
| `$group`+`$sort`+`$limit` | 84.46 s | 73.88 s | 0.875 | ≤1.0 |
| full streaming scan | 315.73 s | 80.23 s | 0.254 | ≤1.0 |
| full find, no limit (streaming) | 319.76 s | 145.85 s | 0.456 | ≤1.0 |
| find filter+sort+limit (no index) | 70.58 s | 28.58 s | 0.405 | ≤1.5 |
| find projection+sort+limit (no index) | 72.42 s | 30.98 s | 0.428 | ≤1.5 |
| insert single | 0.989 ms | 0.970 ms | 0.981 | ≤1.5 |
| insert batch 1000 | 10.874 ms | 14.078 ms | 1.295 | ≤1.5 |
| update single | 0.886 ms | 1.091 ms | 1.230 | ≤1.5 |
| delete single | 0.854 ms | 1.068 ms | 1.251 | ≤1.5 |
| update multi (1000) | 22.78 ms | 19.44 ms | 0.853 | ≤1.5 |
| delete multi (1000) | 12.64 ms | 13.31 ms | 1.053 | ≤1.5 |
| delete multi, clean reinsert (1000) | 13.01 ms | 14.81 ms | 1.139 | ≤1.5 |

A second identical clean write run produced batch `1.318x`, update single
`1.241x`, delete single `1.004x`, insert single `1.110x`, update multi
`1.158x`, delete multi `1.094x`, and clean delete multi `1.230x`; every case
remained below `1.5x`.

### Writes

The default columnar batch path writes one raw `NCWR` bucket plus ordered
`_id` locators, then probes existing ids on parallel read transactions. This
removes the two costs that made the default path slower than standard:

1. a compact column encode charged to every small batch, and
2. 1000 cold random hash-locator lookups performed serially for duplicate
   validation.

Bulk imports that need compact storage during the import set
`NONODB_COLUMNAR_COMPACT_BATCH=1`; `normal_dataset_import` sets it
automatically. Raw batch buckets are converted by the normal compaction /
re-encode maintenance path. The benchmark's five batches add only 5000 rows to
a 100M store, so the storage table above remains the compact steady state.

## Memory and OOM

- Bounded 100M re-encode: `RssAnon` ~808 MB.
- Max-compression 100M re-encode: observed peak RSS ~3.55 GB.
- Compact-on-seal 100M import: observed peak RSS ~4.9 GB.
- Final count/point/aggregate/full-scan/full-find runs completed without OOM.
  Full find and full scan stream buckets and never materialize 100M documents.
  The parallel paths hold one decoded bucket per worker.
- The old `all_docs`-based 100M `count` and unfiltered `find` paths were
  replaced by persisted stats, projected decode, bounded top-k, parallel
  bucket decoding, and streaming callbacks.

## Implementation notes

- Compact-on-seal writes `NCB1` buckets immediately; no separate full reencode
  is required for a new import.
- `KEY_STATS` persists visible rows; the collection also keeps a generation-
  keyed atomic cache. `count({})` on a TTL-free columnar collection is served
  without opening a read transaction.
- Unindexed find with sort+limit uses projected parallel bucket decode and a
  bounded top-k heap. Indexed find streams index entries in sort order and
  stops after `skip+limit`, using equality-prefix bounds for compound indexes.
- Full find with no limit uses `for_each_find_in`: bucket decode is parallel
  and results are emitted through a callback, so the result set is never
  materialized.
- Point reads use a bounded decoded-bucket cache warmed over the sample in the
  benchmark.
- Multi update/delete resolve a small indexed candidate set once and share
  decoded buckets, avoiding full-collection materialization.
- Batch duplicate probes use parallel read transactions because hash locators
  are randomly distributed in the id keyspace.
- Raw batch rows have direct ordered-id locators; sealed rows keep the compact
  64-bit hash locators. Reads check both forms and verify `_id` on every hit.

## Quality gates

`cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D
warnings`, and the columnar parity/query/operations/crud/lifecycle/writes/
indexes test suites pass.
