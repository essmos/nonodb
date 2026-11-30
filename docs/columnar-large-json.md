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
| insert | 7.44× | 16.49× | 15.45× |
| seal + compact | 55.9 ms (columnar only) | 321.0 ms (columnar only) | 778.2 ms (columnar only) |
| point read p50 | 0.25× | 3.76× | 3.89× |
| projected scan | 0.77× | 0.79× | 0.82× |
| nested/array filter | 0.87× | 1.16× | 0.99× |
| `$unwind` + `$group` | 0.67× | 0.53× | 0.36× |
| backup copy | 0.46× | 0.82× | 0.65× |
| backup reopen + count | 3.77× | 1.34× | 1.43× |
| data bytes | 0.45× | 0.81× | 0.80× |

Absolute medians for the 256 KiB case: insert 17.0 ms standard / 280.4 ms
columnar; point read 0.39 / 1.47 ms; projected scan 13.2 / 10.4 ms; nested filter
10.2 / 11.8 ms; unwind+group 140.5 / 74.7 ms; backup copy 3.6 / 2.9 ms; data
6.61 MB / 5.33 MB.

## Interpretation

- **Insert and maintenance are the weak point.** Near the default
  `bucket_max_bytes` a large document effectively becomes its own bucket, so
  columnar pays bucket framing/seal/compaction without cross-row column reuse.
- **Point reads are slower** because the full row must be reconstructed; at
  900 KiB the measured p50 is ~3.9× standard.
- **Storage stays smaller** (0.45×–0.81×) because large text/JSON leaves still
  get deflate, but the canonical 0.34× ratio should not be expected. With
  near-incompressible text and high-cardinality arrays, columnar approaches
  standard size.
- **Projected scans and nested filters remain competitive** when the selected
  paths are small; a scan that needs the large `body`/array columns pays full
  decode.
- **Large-array aggregation can still favor columnar** in this workload because
  only relevant columns are decoded and the generic standard pipeline
  materializes full documents.
- **Backup/restore correctness is covered**, but backup is a physical LMDB
  copy: size and time track the encoded data, not a special columnar export.
  Reopen cost includes reopening the LMDB environment and checking the count.

This benchmark is deliberately adversarial, not a replacement for the
canonical 1M/100M analytics evidence. Use standard for small/large-document
point-update-heavy workloads; use columnar when the stable scalar fields,
projected scans, and storage footprint dominate.
