# Point mutation baseline

`nonodb-core/examples/point_mutation_bench.rs` seeds a collection, creates a
`status` index, then measures `find_by_key`, single update/delete and indexed
multi update/delete. Each run uses fresh standard and columnar stores. Values
are medians of five runs.

```bash
POINT_TEXT_KB=1   POINT_DOCS=200 POINT_GROUPS=5 POINT_GROUP_DOCS=100 \
  cargo run --release -p nonodb-core --example point_mutation_bench
POINT_TEXT_KB=64  POINT_DOCS=128 POINT_GROUPS=3 POINT_GROUP_DOCS=30 \
  cargo run --release -p nonodb-core --example point_mutation_bench
POINT_TEXT_KB=256 POINT_DOCS=64  POINT_GROUPS=3 POINT_GROUP_DOCS=20 \
  cargo run --release -p nonodb-core --example point_mutation_bench
# 900 KiB spot check
POINT_TEXT_KB=900 POINT_DOCS=48 POINT_GROUPS=3 POINT_GROUP_DOCS=8 \
  cargo run --release -p nonodb-core --example point_mutation_bench
```

Raw runs and `summary.tsv` are in `docs/parity-baseline/point/` (`*-run*.txt`;
the 900 KiB runs use the 48-document fixture above).

| document | find | update single | delete single | update multi | delete multi |
|---|---:|---:|---:|---:|---:|
| 1 KiB | 0.486× | 0.951× | 0.983× | 0.904× | 0.572× |
| 64 KiB | 0.117× | 0.874× | 0.869× | 0.672× | 0.574× |
| 256 KiB | 0.051× | 0.760× | 0.892× | 0.709× | 0.551× |
| 900 KiB (spot) | 1.007× | 0.460× | 0.879× | 0.910× | 0.456× |

Every point-mutation column is at or below 1.01× standard; the only row above 1.0 is the 900 KiB find spot check at 1.007× (a 0.02 ms difference). The parity work added:

- guard-first exact-id lookup, with the decoded point bucket reused for single
  updates;
- a single-document fast update path that skips the full update plan and old/new
  clones when no index, search, graph, TTL or history bookkeeping is needed;
- projected exact-id deletes that decode only `_id` and indexed columns for
  sealed buckets, and project the relevant JSON paths for large raw/overlay
  rows;
- selected-row decoding for index-backed multi updates, plus immediate writes so
  a multi update no longer keeps a second copy of every changed document;
- deletion of one-row raw sidecar buckets instead of leaving a full-row tombstone
  behind, while multi-row/staging buckets keep tombstones until compaction.

The existing columnar tests cover overlays, tombstones and compaction; the large
JSON suite additionally checks projected deletes against a unique index after
sealing and compaction.
