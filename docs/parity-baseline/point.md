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
# 900 KiB spot check on a smaller fixture
POINT_TEXT_KB=900 POINT_DOCS=24 POINT_GROUPS=3 POINT_GROUP_DOCS=8 \
  cargo run --release -p nonodb-core --example point_mutation_bench
```

Raw runs and `summary.tsv` are in `docs/parity-baseline/point/` (`*-run*.txt`;
the 900 KiB runs use the smaller fixture above).

| document | find | update single | delete single | update multi | delete multi |
|---|---:|---:|---:|---:|---:|
| 1 KiB | 0.60× | 0.45× | 0.80× | 0.76× | 0.54× |
| 64 KiB | 0.23× | 0.57× | 0.67× | 0.67× | 0.52× |
| 256 KiB | 0.11× | 0.59× | 0.79× | 0.74× | 0.53× |
| 900 KiB (spot) | 0.10× | 0.38× | 0.81× | 0.71× | 0.43× |

Every point-mutation column is below 1.0× standard. The parity work added:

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
