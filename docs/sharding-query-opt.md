# Sharded query performance — 100M diagnosis and fix

Branch: `shard/query-opt` (worktree from `acbd533`).

This note records the 100M baseline, the code-level causes of the two slow
reads, and the patch prepared in this branch. It deliberately does **not** cover
import throughput.

## 1. Dataset and baseline

- Logical collection: `/home/docker/nono-ts-general/data/shard-phase0`, name `docs`
- 10 shards × 10M rows = 100M rows, suffix sharding, compacted columnar buckets
- `NONODB_MAP_SIZE=34359738368`
- Benchmark binary: `/home/docker/nono-ts-general/target/release/examples/shard_bench`

Commands (run from this worktree, logs in `data/query-opt/`):

```bash
NONODB_MAP_SIZE=34359738368 \
  /home/docker/nono-ts-general/target/release/examples/shard_bench \
  /home/docker/nono-ts-general/data/shard-phase0 docs 2000
```

| Run | count | find_limit_2000 | point p50 | point p95 | find_filter_sort |
| --- | ---: | ---: | ---: | ---: | ---: |
| baseline run 1 | 14.677 ms | 13 469.812 ms | 0.439 ms | 0.630 ms | 172 989.068 ms |
| baseline run 2 (warm) | 16.458 ms | 13 360.877 ms | 0.440 ms | 0.474 ms | 172 423.407 ms |

The previous report (`data/shard-phase0/shard_bench.log`) is consistent:
13 561.952 ms and 174 204.777 ms. The results are reproducible, so this is not a
cold-cache artefact.

Filter used by the benchmark: `{"status": "paid"}`, sort `ts` descending,
limit 100.

## 2. Why `find_limit` took ~13.5 s

The natural-order limit scan itself is bounded: it decodes only the first
buckets. The time was spent **before** the scan, in the memory-budget check.

Call chain:

1. `ShardedCollection::find` (`nonodb-core/src/shard.rs`) creates a fresh
   `Collection` for a shard via `ShardedCollection::collection`.
2. `Collection::find` calls `Collection::ensure_find_budget`
   (`nonodb-core/src/collection.rs`).
3. `ensure_find_budget` called `Collection::storage_stats`.
4. For a columnar collection, `storage_stats` calls
   `Collection::columnar_stats_cached`, which on a fresh `Collection` has an
   empty cache and calls `columnar::stats` (`nonodb-core/src/columnar.rs`).
5. `columnar::stats` iterates **every key in the shard LMDB environment** to
   sum rows, ids and bytes. A 10M-row shard has millions of id/pointer entries,
   which costs ~13 s per shard.

`count({})` was fast because it uses the cached `KEY_STATS` row count
(`columnar::cached_count`), not `columnar::stats`.

`ShardedCollection::find` queries only one shard for an unsorted page that is
filled by the first shard, which is why `find_limit` paid the ~13 s cost once.

Fix: for columnar collections, `ensure_find_budget` now uses the O(1) cached row
count plus LMDB database byte stats. It no longer walks the id map just to
estimate a find reservation. This keeps the budget conservative without a full
environment scan.

## 3. Why `find_filter_sort` took ~174 s

Two independent costs:

1. The same `ensure_find_budget` / `columnar::stats` scan ran once per shard,
   i.e. about 10 × 13 s ≈ 130 s.
2. The remaining ~40 s was the actual filter+sort work. With no per-shard
   secondary index, the columnar planner fell back to
   `columnar::find_top_k_columns`, decoding the `status` and `ts` columns of
   every bucket on every shard, then filtering and keeping a local TopK.

The sharded merge then collected `N × (skip + limit)` rows and fully sorted
them. The merge itself is small, but the old local `sort_rows` comparator also
disagreed with the collection comparator for mixed types/nulls and had no
`_id` tie-breaker.

## 4. Patch in this branch

### 4.1 Cheap columnar find budget

`nonodb-core/src/collection.rs` — `ensure_find_budget`:

- columnar: row count from `count_in(...)` (cached `KEY_STATS`) and bytes from
  the LMDB database stat;
- other profiles: unchanged `storage_stats`.

### 4.2 Per-shard secondary indexes for `ShardedCollection`

`nonodb-core/src/shard.rs` adds:

- `create_index(&IndexSpec)`: creates the same definition on every shard,
  rejects an index that exists on only a subset, skips identical existing
  definitions, and best-effort drops newly created copies if a later shard
  fails;
- `drop_index(name)`: drops on every shard;
- `list_indexes()`: returns the definitions present on **every** shard.

The shard definitions remain the source of truth. This patch does not yet add a
catalog-level index generation registry, so a crash between two shard builds can
leave a partial index. Queries will not silently use it because
`list_indexes`/the planner only see the per-shard definitions; operators should
drop and recreate a partial index. A catalog generation is the next step in
`docs/sharding-query-plan.md` §7.1.

### 4.3 Index-aware compound filter + sort

`nonodb-core/src/collection.rs`:

- `index_plan` now falls back to an equality-prefix range
  (`index_prefix_bounds`) when `bounds_for_index` cannot build a full range.
  This lets an index `(status, ts)` serve a query that only filters on `status`.
- `index_prefix_bounds` now encodes per-field storage directions instead of
  rejecting descending prefixes.
- `index_covers_sort` accepts descending stored directions when they match the
  requested sort direction. A `{status: 1, ts: -1}` index therefore covers
  `{"status": "paid"}` + sort `ts: -1` with a forward range scan.

The existing columnar sorted planner then reads only the bounded index range,
fetches the matching documents by id, and stops after `skip + limit` rows per
shard. It no longer decodes every bucket for this query shape.

### 4.4 Bounded per-shard TopK + k-way merge

`ShardedCollection::find` with a sort now:

1. asks each shard for at most `skip + limit` rows (`local.skip = 0`);
2. normalizes each shard page with `collection::compare_docs` (shared type
   ordering, null/missing rules and ascending `_id` tie-breaker);
3. k-way merges the shard iterators through a min-heap;
4. applies the global `skip` once and stops after `limit`.

No code path materializes the full 100M result, and the merge memory is
`O(shards × (skip + limit))` for the materialized shard pages, not
`O(collection size)`.

## 5. Verification status

Ran in this worktree:

- two baseline runs of the prebuilt `shard_bench` binary (results above);
- `git diff --check`.

Not run here (per task constraints: no `cargo`, no build, benchmark data is
read-only):

- compile/test of the patch;
- post-patch benchmark;
- creation of the benchmark index on `shard-phase0`, because that would write
  to the shared dataset.

Suggested verification after building:

1. Create the index once on a writable copy of the dataset (or accept the write
   on the benchmark dataset if allowed):

   ```rust
   use nonodb_core::IndexSpec;
   let spec = IndexSpec {
       fields: vec!["status".into(), "ts".into()],
       name: "by_status_ts".into(),
       directions: vec![1, -1],
       unique: false,
       sparse: false,
       partial_filter_expression: None,
       include: Vec::new(),
       geo: false,
   };
   docs.create_index(&spec)?;
   ```

2. Re-run `shard_bench` twice and compare:
   - `find_limit_2000` should drop from ~13.4 s to milliseconds/tens of ms;
   - `find_filter_sort` should drop from ~174 s to the cost of
     `10 × 100` index entries plus 100 point fetches (expected tens to low
     hundreds of ms).

Expected results without the index: `find_limit` still improves by the budget
fix, but `find_filter_sort` remains a full filter/column scan.

## 6. Tests added

`nonodb-core/tests/shard.rs`:

- `sharded_secondary_index_fanout_and_sorted_find`:
  - creates `(status, ts: -1)` on all shards;
  - verifies `list_indexes` sees it;
  - runs filter `status=paid`, sort `ts` descending, with global `skip=2`,
    `limit=3` and checks the exact page;
  - recreates the identical index (no-op);
  - drops it from all shards and verifies it is absent.

Existing shard tests continue to cover sorted skip/limit, streaming skip/limit,
empty shards, catalog reopen and point routing.

## 7. Post-patch measurements on 100M

After the branch was merged into `experiment/ts-general` and built, the
measurements changed materially:

| Case | Before | After |
|---|---:|---:|
| `find_limit` 2000, no index | ~13.3 s | **~21–35 ms** |
| `find_filter_sort` 100, index `(status, ts: -1)` | ~172 s | **~349 ms** |
| peak RSS, limited read | ~5.96 GB | **~15 MB** (no index) / **~30 MB** (index) |

Additional fixes discovered while validating:

- a limited columnar find with raw/open/deleted rows used to fall through to
  `find_parallel`, which collected every matching row before sorting; it now
  streams one bucket at a time and stops at `skip + limit`;
- `ensure_find_budget` no longer scans the whole shard for a limited find;
  it uses a conservative fixed estimate when the exact row count is unknown;
- `attach_existing` could persist absolute shard paths. Opening now normalizes
  paths below the database root and bumps the catalog version, so copying a
  database no longer writes back into the source shards.

See `docs/sharding-perf-baseline.md` for the full matrix and caveats.
