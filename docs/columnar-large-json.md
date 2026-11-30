# Columnar: large nested / array / text documents

This is a focused supplement to the canonical analytics matrix. It covers the
shape where columnar has the least structural advantage: documents with deeply
nested objects, arrays of objects, several hundred KiB of high-cardinality text,
and documents approaching the 1 MiB API limit.

## Correctness coverage

`nonodb-core/tests/columnar_large_json.rs` compares standard and columnar for:

- 64 KiB, 256 KiB, and 700 KiB pseudo-random text bodies;
- nested objects, dynamic nested keys, empty objects/arrays, nulls;
- arrays of objects, multikey tags, and a 512-element numeric array;
- full-document round-trip and sorted snapshots;
- nested/array filters (`meta.geo.country`, `events.$elemMatch`);
- projection including nested paths, array slicing, and `_id` rules;
- `$unwind` + `$group` aggregation parity;
- `DocumentTooLarge` parity above `MAX_DOCUMENT_BYTES`;
- seal + compact + **LMDB backup copy + reopen**, with full snapshot equality;
- replication apply of a ~300 KiB nested document and update, with a unique
  index lookup after each apply.

Run:

```bash
cargo test -p nonodb-core --test columnar_large_json
```

## Benchmark

`nonodb-core/examples/large_json_bench.rs` measures the same document shape
against standard and columnar stores. Text is pseudo-random (poor dictionary
reuse), arrays are stored as JSON leaves, and data is compacted before storage
and backup measurements.

```bash
LARGE_JSON_DOCS=24 LARGE_JSON_TEXT_KB=64  cargo run --release -p nonodb-core --example large_json_bench
LARGE_JSON_DOCS=24 LARGE_JSON_TEXT_KB=256 cargo run --release -p nonodb-core --example large_json_bench
LARGE_JSON_DOCS=16 LARGE_JSON_TEXT_KB=900 cargo run --release -p nonodb-core --example large_json_bench
```

Ratios are `columnar / standard`; `n/a` means standard has no equivalent work.
The 256 KiB row is the median of three runs; 64 KiB and 900 KiB are single runs
on a shared host.

| metric | 64 KiB / 24 docs | 256 KiB / 24 docs | 900 KiB / 16 docs |
|---|---:|---:|---:|
| insert batch | 0.91× | 0.65× | 0.54× |
| insert single p50 | 1.66× (1 KB) | 1.07× | 0.58× |
| seal + compact | 0.05 ms | 0.06 ms | 0.08 ms |
| point read p50 | 0.26× | 0.11× | 0.12× |
| projected scan | 0.73× | 0.31× | 0.39× |
| nested/array filter | 0.72× | 0.56× | 0.34× |
| `$unwind` + `$group` | 0.62× | 0.37× | 0.29× |
| backup copy | 0.78× | 0.88× | 0.96× |
| backup reopen + count | 2.30× | 2.82× | 3.36× |
| data bytes | 0.97× | 0.99× | 1.00× |

The single-insert row uses 16–256 calls; the 1 KB case is still dominated by
the extra open-row/locator writes and is tracked by the fast-write task.
Adaptive raw layout is active for rows ≥32 KiB. It intentionally gives up
cross-row compression for those rows: storage is close to standard, while
insert, maintenance and point reads no longer pay for column reconstruction.
The 1 KB case stays on the compact path (insert 1.44×, point read 0.50× in the
latest run; the earlier baseline was 0.57×/0.47× and is retained in
`docs/parity-baseline/`).

## Interpretation

- **Insert and maintenance are no longer the weak point for large rows.** The
  adaptive raw path avoids compact encoding on insert; for 256–900 KiB rows,
  insert is faster than standard and seal+compact is effectively free.
- **Point reads are faster than standard** for the same rows because the raw
  row is fetched directly instead of reconstructing a column bucket.
- **Storage is intentionally close to standard** for large rows. The adaptive
  path trades compression for latency; small rows still use column blocks and
  retain the usual storage advantage.
- **Projected scans and nested filters remain competitive**, often faster than
  standard because only the large raw payload is skipped or fetched directly.
- **Backup/restore correctness is covered**; backup is a physical LMDB copy,
  and reopen overhead is dominated by opening the environment rather than
  decoding large documents.
- **Full compaction with deletes preserves the adaptive layout**; the regression
  test deletes one large row, updates another and verifies point reads after
  `compact_columnar`.

This benchmark is deliberately adversarial, not a replacement for the
canonical 1M/100M analytics evidence. Use standard for small/large-document
point-update-heavy workloads; use columnar when the stable scalar fields,
projected scans, and storage footprint dominate.
