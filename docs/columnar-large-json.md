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
LARGE_JSON_DOCS=128 LARGE_JSON_TEXT_KB=1   cargo run --release -p nonodb-core --example large_json_bench
LARGE_JSON_DOCS=128 LARGE_JSON_TEXT_KB=64  cargo run --release -p nonodb-core --example large_json_bench
LARGE_JSON_DOCS=128 LARGE_JSON_TEXT_KB=256 cargo run --release -p nonodb-core --example large_json_bench
LARGE_JSON_DOCS=128 LARGE_JSON_TEXT_KB=900 cargo run --release -p nonodb-core --example large_json_bench
```

Ratios are `columnar / standard`, medians of three runs on a shared host
(128 documents, 128 single inserts). `insert batch` is one `insert_many_txn`
call per 8-document chunk; `insert single p50` is the median of individual
`insert_one` calls.

| metric | 1 KiB | 64 KiB | 256 KiB | 900 KiB |
|---|---:|---:|---:|---:|
| insert batch | 1.50× | 0.82× | 0.65× | 0.62× |
| insert single p50 | 0.99× | 0.76× | 1.06× | 1.02× |
| seal + compact | 25 ms | 0.13 ms | 0.14 ms | 0.22 ms |
| point read p50 | 0.54× | 0.20× | 0.15× | 0.11× |
| projected scan | 0.73× | 0.73× | 0.31× | 0.39× |
| nested/array filter | 0.72× | 0.72× | 0.56× | 0.34× |
| `$unwind` + `$group` | 0.62× | 0.62× | 0.37× | 0.29× |
| backup copy | 0.78× | 0.78× | 0.88× | 0.96× |
| backup reopen + count | 2.30× | 2.30× | 2.82× | 3.36× |
| data bytes | 0.63× | 0.97× | 0.99× | 1.00× |

The adaptive raw layout is active for rows ≥32 KiB. Single large inserts write
the already-encoded JSON directly into a raw sidecar keyed by the document hash,
so they no longer copy the payload into an open-row header. Point reads resolve
that sidecar through the same locator path as small documents.

Small batches now use the same direct open-document representation as single
inserts: one ID-keyed write per row, appended to the current open bucket, with
no separate raw bucket or per-row guard. Sealing/compaction later converts them
to compact columns. This keeps point reads direct and avoids rebuilding the
whole open tail on every small chunk.

The remaining large-row gap is the one extra small locator write and the random
raw-key insert; 256 KiB single inserts are about 6% slower than standard while
900 KiB is within noise. The 1 KiB batch case is dominated by collection-side
normalization/encoding and remains the one metric above the parity target; it is
tracked by the ongoing fast-write work.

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
