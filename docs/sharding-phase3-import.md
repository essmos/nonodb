# Sharding Phase 3 — trusted bulk import status

## What is implemented

`nonodb-core/examples/shard_import` is a single-pass streaming partitioner:

- reads JSONL/JSONL.gz once per copy and routes each document by
  `hash(_id) % N` (or suffix),
- batches inserts and writes per shard in parallel scoped threads,
- uses the trusted columnar path (`NONODB_COLUMNAR_TRUSTED=1`) so an empty
  staging collection does not pay duplicate/locator checks per document,
- persists `import-manifest.json` after every committed batch,
- resumes by skipping already-counted source rows,
- supports `IMPORT_LIMIT`, `IMPORT_ID_SUFFIX`, `IMPORT_COMPACT`,
- seals and compacts every shard serially when `IMPORT_COMPACT=1`.

The manifest is written **after** a batch commits. A crash in the short window
between commit and manifest write can therefore leave the collection ahead of
the manifest; resuming with trusted inserts can duplicate that last batch. This
is documented as a remaining Phase 3 item, not silently claimed as perfect.

## Verified smoke runs

| Run | Docs | Shards | Wall | Rate | Result |
|---|---:|---:|---:|---:|---|
| pilot | 1,000,000 | 10 | 69.4 s | 14,410 docs/s | count = 1,000,000 |
| manifest/resume | 3,000 | 3 | <1 s | — | resume 2,000 → 3,000; second run idempotent |
| full 100M attempt | 24,770,053 | 10 | 5,513 s | declining 14k→4.3k | stopped; see below |

Pilot data: `data/shard-import-pilot` was removed after measurement. Its
manifest and log are not kept because it was a temporary smoke.

## Full 100M attempt and why it was stopped

A full 100M run was started with `IMPORT_LIMIT=100000000`, 10 shards, batch
50,000. It reached **24,770,053 rows in 5,513 s** (~1.54 h), with throughput
falling from ~14k to ~4.3k docs/s as shards grew. Projected completion was
several more hours, followed by serial compaction of ten 10M-row shards.

The process was killed to switch to a larger batch. A restart exposed the
manifest crash window: the count was 24,770,053 while the manifest said
24,750,000 (20,053 rows had committed in a batch whose manifest write did not
happen). The disposable staging directory `data/shard-import-100m` was removed
rather than continuing with duplicate rows.

**The canonical 100M result remains Phase 0** (`docs/sharding-phase0-report.md`):
ten trusted `import_jsonl` imports of 10M rows each (one per shard) plus
`shard_attach`, logical count 100,000,000, followed by serial reencode compact.
That run is the measured, disk-and-memory-validated 100M evidence.

## Remaining before claiming a 100M manifest import

1. Make the last batch crash-safe (pending/committed manifest two-phase write or
   an idempotent per-batch key).
2. Optionally resume without trusted inserts for the ambiguous pending batch.
3. Run the full 100M `shard_import` and record rate/disk/RSS in this file.
