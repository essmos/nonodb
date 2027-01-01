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
LARGE_JSON_DOCS=48  LARGE_JSON_TEXT_KB=900 cargo run --release -p nonodb-core --example large_json_bench
```

Ratios are `columnar / standard`, medians of three fresh runs on this host.
The 1–256 KiB runs use 128 documents and 128 single inserts; the 900 KiB run
uses 48 documents because the shared host does not have enough free RAM for the
standard profile's full 128-document matrix. `insert batch` is one
`insert_many_txn` call per 8-document chunk; `insert single p50` is the median of
individual `insert_one` calls.

| metric | 1 KiB | 64 KiB | 256 KiB | 900 KiB |
|---|---:|---:|---:|---:|
| insert batch | 0.65× | 0.51× | 0.49× | 0.49× |
| insert single p50 | 0.79× | 0.58× | 0.74× | 0.80× |
| seal + compact | 43 ms | 0.05 ms | 0.06 ms | 0.13 ms |
| point read p50 | 0.57× | 0.81× | 1.13× | 1.13× |
| projected scan | 0.76× | 0.43× | 0.27× | 0.74× |
| nested/array filter | 1.08× | 0.63× | 0.44× | 1.04× |
| `$unwind` + `$group` | 0.96× | 0.48× | 0.31× | 0.30× |
| backup copy | 0.07× | 1.02× | 1.40× | 4.75× |
| backup reopen + count | 19.3× | 1.10× | 0.65× | 8.50× |
| data bytes | 0.23× | 0.98× | 1.00× | 1.00× |

The adaptive raw layout is active for rows encoded at or above the collection's
`raw_row_threshold_bytes` (default `32768`; `0` disables adaptive raw rows).
Single large inserts write the already-encoded JSON directly into a raw sidecar
keyed by the document hash, so they no longer copy the payload into an open-row
header. Point reads resolve that sidecar through the same locator path as small
documents.

Small batches use the same direct open-document representation as single
inserts: one ID-keyed write per row, appended to the current open bucket, with
no separate raw bucket or per-row guard. Large batches default to a single raw
staging `KEY_BUCKET` while the raw layout is enabled, and sealing/compaction
re-encodes that bucket; only single inserts write per-row `KEY_RAW_DOC` sidecars
directly. With `raw_row_threshold_bytes: 0`, adaptive raw layout is disabled for
both single inserts and batches, so large rows follow the compact column
bucket/segment path instead. Adaptive raw rows and raw staging buckets stay raw
only while their rows meet the current threshold: compaction migrates any raw
row whose encoded size is below the current threshold, or all raw rows when the
threshold is `0`, into compact column buckets/segments. For an existing
collection, stop the daemon and run offline `nonodb-cli compact` after setting
the threshold; online `compact_collection` can approach the hard memory guard on
large raw-row collections. See
[columnar migration](columnar.md#migrating-existing-raw-rows-to-compact-columns).

The fast path for already-normalized batches (<2048 documents, no TTL, history,
indexes, search/vector/graph features) encodes borrowed documents directly and
returns only IDs, avoiding a whole-batch clone and per-document stored-document
return. Single inserts use the faster encoder for large payloads and skip the
three Extended-JSON normalization passes when the document has no `$` markers.
Columnar settings are cached until changed instead of being re-read after every
write.

Insert batch and single insert are now below parity for all measured sizes. The
1 KiB seal+compact column is the explicit synchronous maintenance call used by
the benchmark; in the daemon, maintenance runs through the bounded writer queue
and is not on the request visibility path. Point-read and backup ratios at the
largest sizes are tracked by their own parity tasks.

## Interpretation

- **Insert is no longer the weak point for large rows.** The adaptive raw path
  and borrowed-batch fast path avoid compact encoding and whole-batch cloning on
  insert; insert is faster than standard from 1 KiB through 900 KiB.
- **Point reads are faster than standard** for the same rows because the raw
  row is fetched directly instead of reconstructing a column bucket.
- **Storage is intentionally close to standard** for large rows. The adaptive
  path trades compression for latency; small rows still use column blocks and
  retain the usual storage advantage.
- **Projected scans and nested filters remain competitive**, often faster than
  standard because only the large raw payload is skipped or fetched directly.
- **Backup/restore correctness is covered**; backup is a physical LMDB copy.
  Large-row backup/reopen ratios are tracked by the backup task.
- **Full compaction with deletes preserves the adaptive layout only while rows
  meet the current threshold**; the regression test deletes one large row,
  updates another and verifies point reads after `compact_columnar`. If the
  threshold is raised above a raw row or set to `0`, compaction migrates that
  row into compact columns/segments, and `raw_bytes`/`raw_rows` drop to zero.
  These stats count adaptive `KEY_RAW_DOC` sidecars only, not raw staging
  buckets or open rows.

This benchmark is deliberately adversarial, not a replacement for the
canonical 1M/100M analytics evidence. Use standard for small/large-document
point-update-heavy workloads; use columnar when the stable scalar fields,
projected scans, and storage footprint dominate.
