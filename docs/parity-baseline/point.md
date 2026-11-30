# Point mutation baseline

`nonodb-core/examples/point_mutation_bench.rs` seeds a collection, creates a
`status` index, then measures `find_by_key`, single update/delete and indexed
multi update/delete. Each run uses fresh standard and columnar stores. Values
are medians of three runs.

```bash
POINT_TEXT_KB=1   POINT_DOCS=200 POINT_GROUPS=5 POINT_GROUP_DOCS=100 \
  cargo run --release -p nonodb-core --example point_mutation_bench
POINT_TEXT_KB=64  POINT_DOCS=128 POINT_GROUPS=3 POINT_GROUP_DOCS=30 \
  cargo run --release -p nonodb-core --example point_mutation_bench
POINT_TEXT_KB=256 POINT_DOCS=64  POINT_GROUPS=3 POINT_GROUP_DOCS=20 \
  cargo run --release -p nonodb-core --example point_mutation_bench
```

Raw runs and `summary.tsv` are in `docs/parity-baseline/point/`.

| document | find | update single | delete single | update multi | delete multi |
|---|---:|---:|---:|---:|---:|
| 1 KiB | 0.63× | 1.17× | 1.32× | 1.46× | 0.84× |
| 64 KiB | 0.24× | 0.95× | 0.87× | 0.82× | 0.60× |
| 256 KiB | 0.11× | 0.79× | 1.32× | 1.02× | 0.60× |

The remaining small-document gap is fixed per-mutation overhead: one tombstone
or overlay write plus collection-side feature/index bookkeeping, while standard
updates an existing primary key in place. `point-mutations` is not marked
complete until those columns are at or below 1.0×.
