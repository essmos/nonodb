# Sharding query semantics — Phase 2 plan

Status: design contract for Phase 2. This document is normative for query
planning, merge semantics, cursors, indexes and fan-out limits. It does not
introduce a new production API by itself.

Branch: `shard/query-plan`.
Related documents:

- `docs/columnar-sharding-plan.md` — architecture and phase boundaries.
- `docs/sharding-backend-contract.md` — daemon ↔ core integration contract.
- `docs/sharding-test-harness.md` — existing F/P gate and its coverage gaps.
- `docs/api.md`, `docs/columnar.md` — current single-collection contracts.

## 0. Starting point

Phase 1 established a physical `ShardedCollection` with deterministic `_id`
routing and a small scatter-gather implementation. Phase 2 must turn that into
predictable query semantics.

The current implementation already contains the first skip correction from
commit `da6e3d0` (`Fix sharded skip semantics and map sharding errors`):

- per-shard `limit = skip + limit` when the query has a limit;
- per-shard local `skip = 0`;
- the global `skip` is applied exactly once after the merge.

This document keeps that rule normative and adds the missing Phase 2 pieces:

| Area | Current state | Phase 2 target |
| --- | --- | --- |
| targeted routing | exact `_id` only | exact `_id`, same-shard `_id` `$in`, explicit shard key |
| unsorted scatter | bounded prefix per shard | bounded, cancellable, memory-budgeted fan-out |
| sorted scatter | materialize per-shard prefix, sort all | per-shard TopK + k-way merge, total order |
| skip | fixed in `find`; tests are weak | regression tests for every path |
| cursor pagination | per-collection server cursor | keyset token with catalog version and expiry |
| aggregation | not sharded | mergeable plans only, typed rejection otherwise |
| indexes | not sharded | per-shard lifecycle; TopK merge; local unique only |
| fan-out memory | ad-hoc checks | explicit budget, bounded queues, backpressure |
| errors | `cross_shard` for writes | structured operational errors for every rejected plan |

The skip fix is already in production code on this branch. The change attached
to this plan adds **regression tests only**; it does not add a second skip fix.

## 1. Invariants and terms

### 1.1 Terms

| Term | Meaning |
| --- | --- |
| logical collection | One user-visible collection backed by `N` physical shards. |
| active shard | A shard in catalog state `active` and present in the pinned catalog version. |
| targeted query | A query whose route extractor proves it can only match documents on one shard. |
| scatter query | A query that can match documents on more than one shard. |
| candidate | A document returned by one shard before the global merge. |
| `K` | Global candidate budget for a page, normally `skip + limit`. |
| catalog version | Monotonic version of the shard set, routing epoch and index generation. |
| plan fingerprint | Canonical hash of filter, sort, projection, hint, and shard selection. |

### 1.2 Required invariants

1. **No silent wrong answer.** A query is either executed with the documented
   semantics or rejected with a typed error.
2. **One logical order.** Every sorted query and every cursor has a total order.
   The order is independent of shard count, shard scheduling and thread timing.
3. **Skip once.** A logical `skip` is applied once, after the merge. No shard may
   apply the global offset to its local stream.
4. **Bounded memory.** A scatter query never materializes an unbounded result
   set. The limit is derived from the request, `max_find_docs`, and the process
   memory budget.
5. **Pinned catalog.** Every multi-shard request pins one catalog version for
   its lifetime. A catalog change makes an in-flight cursor fail explicitly
   rather than mix routing epochs.
6. **Explicit partial results.** Partial fan-out results are never returned
   silently. A partial response requires an explicit opt-in and a machine-
   readable `partial` block.
7. **Local uniqueness is not global uniqueness.** A unique index on a shard is
   unique only inside that shard unless the indexed key is the shard key.

## 2. Targeted vs scatter planning

### 2.1 Route extraction

The planner must inspect the filter before deciding to fan out. The first
version supports these rules:

| Filter shape | Route result | Notes |
| --- | --- | --- |
| `{"_id": "..."}` with `_id` a string | targeted to `shard_for(id)` | Additional fields are residual filters applied locally. |
| `{"_id": {"$in": [...]}}` | targeted if all ids map to one shard; otherwise scatter over the distinct target shards | Deduplicate ids before routing. |
| `{"_id": {"$eq": "..."}}` | targeted | Normalize `$eq` before routing. |
| user shard key equality (when catalog has one) | targeted | Requires an explicit, documented shard-key expression. |
| `_id` range, regex, `$ne`, `$nin`, `$or`, `$not` | scatter | Hash routing gives no range locality. |
| no `_id` and no shard key | scatter | Subject to the limits below. |

Rules:

- The route extractor must not guess. Only a proof that all matching documents
  live on one shard may select `Targeted`.
- `Suffix` routing is an import/attach compatibility feature. In daemon query
  planning it is accepted only when the suffix is present and valid. A missing
  suffix is an error, never a hash fallback.
- `$in` routing may select a subset of shards (`TargetedSet`). The plan records
  the exact shard ids so the response can report `shards_scanned`.
- A filter is never rewritten in a way that changes its meaning. Residual
  predicates are applied on every selected shard.

### 2.2 Decision table

| Query / operation | Plan | Phase 2 behavior |
| --- | --- | --- |
| `find` with exact `_id` | targeted | One shard; no merge. |
| `find` with `_id` `$in` all on one shard | targeted | One shard. |
| `find` with `_id` `$in` spanning shards | targeted set | Fan out to the target shards, merge in global order. |
| `find` without sort, with `limit` | scatter | Bounded prefix per shard, global skip once, early exit. |
| `find` without sort, without `limit` | scatter | Allowed only up to `max_find_docs`; otherwise reject with a cursor/stream hint. |
| `find` with sort | scatter | Per-shard TopK + k-way merge. |
| `find` with `hint` | unsupported | A hint names a per-shard index; no global index exists. |
| `find` with `$natural` | targeted when `_id` is present; otherwise scatter | Normalize to `_id` order, then use the same cursor/TopK rules. |
| `find_one` with exact `_id` | targeted | One shard. |
| `find_one` without `_id` | scatter | First document of the merged order; document the order. |
| `lookup` by `_id` | targeted set | Group ids by shard; preserve request order in the response. |
| `lookup` by non-`_id` unique index | unsupported | Uniqueness is local only. |
| `count` with any filter | scatter | Sum per-shard matches; TTL cutoff is shared. |
| `explain` | later | Per-shard plan plus a scatter wrapper; until then typed unsupported. |
| `cursor_find` / `cursor_aggregate` | scatter or targeted | Keyset pagination as specified in §4. |
| cross-shard `update` / `delete` / `find_and_modify` | unsupported | `cross_shard`; no partial mutation. |
| `write_batch` spanning shards | unsupported | Keep the single-transaction promise. |

### 2.3 Candidate and limit rules

Let:

- `N` = number of shards selected by the plan;
- `skip` = global offset from the request;
- `limit` = global page size, or `None`;
- `max_docs` = `collection::max_find_docs()` (default 100,000);
- `max_candidates` = per-request fan-out cap (§8).

For a query that needs a global prefix:

```text
K = limit.map(|l| skip.saturating_add(l))       // total prefix needed
per_shard = K.map(|k| min(k, max_candidates_per_shard))
```

Rules:

1. Each shard receives `local.skip = 0` and `local.limit = per_shard`.
2. A shard never receives the global `skip`.
3. The merged stream is advanced by `skip` once, then truncated to `limit`.
4. If `skip + limit > max_docs` for a non-cursor scatter request, reject with
   `resource_exhausted` or `invalid_query` and a cursor hint. Do not silently
   return a short page.
5. If `limit` is `None` and the estimated match count exceeds `max_docs`,
   reject and require `find_stream` or a cursor.
6. For filters, `limit` applies **after** the filter in each shard. A shard must
   not return a prefix of raw rows and then filter away most of it. The local
   `find` already applies the filter before the limit; this must remain true.
7. For approximate indexes, add a separate overscan factor (§7.2). Overscan is
   not part of the logical `skip`/`limit` contract.

### 2.4 Fallback order

The planner falls back only in this order:

1. **Targeted** route if provable.
2. **Bounded scatter with merge** if every stage is mergeable and the candidate
   budget fits.
3. **Typed unsupported error** if a stage cannot be executed correctly.

It must never fall back from a sorted query to an unsorted arbitrary order, from
an indexed query to a full scan without reporting it, or from a cross-shard
write to a best-effort partial commit.

### 2.5 Plan object

The daemon should expose a stable plan shape in `explain` (Phase 2 later) and in
error details:

```json
{
  "mode": "scatter",
  "catalog_version": 42,
  "shards": [0, 1, 2, 3],
  "sort": [["ts", -1], ["_id", 1]],
  "skip": 100,
  "limit": 50,
  "per_shard_limit": 150,
  "merge": "k_way_topk",
  "memory_budget_bytes": 8388608,
  "fallback": null
}
```

`mode` is one of `targeted`, `targeted_set`, `scatter`. `fallback` is `null` or
a reason object. No plan may contain a silent `fallback: "scan"` without the
caller seeing it.

## 3. Global sorted TopK and k-way merge

### 3.1 Comparator contract

The shard merge must use exactly the single-collection comparator, not a
shard-local approximation. In `nonodb-core` that is the semantics of
`collection::compare_values` and `collection::compare_docs`:

- missing field and explicit `null` compare equal for sorting;
- both sort first in ascending order and last in descending order;
- arrays use the best array element for the requested direction;
- numbers compare numerically across integer/float types;
- otherwise BSON/MongoDB type order applies;
- after all requested sort fields, `_id` is the final ascending tie-breaker,
  regardless of the direction of the last sort field.

The existing `shard.rs::sort_rows` comparator is **not sufficient** for Phase 2:
it treats missing as less than `null` and has no `_id` tie-breaker. It must be
replaced by the shared comparator (or by `compare_docs` plus the `_id` key) when
the merge is implemented.

### 3.2 Per-shard TopK

For a sorted query with prefix budget `K = skip + limit`:

1. Build a local query with the same filter, projection and sort.
2. Set `local.skip = 0` and `local.limit = K` (or no limit when `K` is absent).
3. Require the local result to be sorted by the full comparator including the
   `_id` tie-breaker.
4. Return at most `K` documents, in sorted order, through a bounded channel.

Correctness of taking only `K` per shard:

> If a document is at global rank `r <= K`, at most `K - 1` documents precede it
> globally, so at most `K - 1` documents precede it in its own shard. It is
> therefore inside that shard's local top `K`.

This argument depends on a total order. The `_id` tie-breaker makes the order
total because `_id` is unique across the logical collection.

### 3.3 Merge algorithm

Use a min-heap keyed by the full order `(sort_key..., _id)`:

```text
for each selected shard:
    start a sorted local stream with limit K and local skip 0
    push its first document (or batch head) into the heap

emitted = 0
while heap is not empty and (limit is None or emitted < skip + limit):
    doc = heap.pop_min()
    if emitted >= skip and (limit is None or output.len() < limit):
        output.push(doc)
    emitted += 1
    if the stream that produced doc has another document:
        push that document into the heap
```

Properties:

- **Ordering:** heap order is the global order, so the output prefix is exact.
- **Stability:** no observable tie remains after `_id`; equal sort keys are
  ordered by `_id` ascending. This matches the single-collection standard and
  columnar TopK behavior.
- **Empty shards:** a stream with no documents contributes no heap entry.
- **Duplicate `_id`:** should be impossible under `_id` routing. If a rebuild or
  attach produces a duplicate, keep the first in `_id` order and count it in
  `shard_duplicate_candidates`; never return the same `_id` twice.

### 3.4 Mixed types and nulls

The merge must not coerce values to strings. The following table defines the
observable order for a single sort field, ascending; descending reverses only
the field comparison, not the `_id` tie-breaker.

| Left | Right | Result |
| --- | --- | --- |
| missing | `null` | equal |
| missing or `null` | any non-null value | left first |
| number | number | numeric comparison (int/float cross-type) |
| string | string | byte/Unicode scalar order used by the collection |
| bool | bool | false before true |
| array | scalar | compare the best array element for the direction |
| different non-null types | different non-null types | BSON type order |
| equal fields | equal fields | `_id` ascending |

Tests must include missing, explicit `null`, mixed number/string/bool values,
arrays, and ties that cross a shard boundary.

### 3.5 Memory

There are two allowed implementations:

1. **Materialized batch (initial Phase 2):** each shard returns up to `K`
   documents; the merger stores one batch per shard. Allowed only when
   `N * per_shard <= max_total_candidates` and the estimated bytes fit the
   request budget.
2. **Streaming batches (target):** each shard streams sorted batches of
   `min(K, shard_batch)` documents through a bounded channel. The merger keeps
   one batch per active shard. Memory is `O(N * shard_batch + limit)`, not
   `O(N * K)`.

The implementation must reserve the memory before starting the fan-out and
must call `memory::check` between batches. A heap alone does not make the query
bounded if the per-shard result vectors are unbounded.

### 3.6 Correctness proof sketch

For any output position `p < skip + limit`, the document at `p` is the minimum
remaining key across all shard streams. Every shard stream contains all of its
documents with key below the global prefix boundary, by §3.2. Therefore the heap
sees every candidate that could occupy positions `0..skip+limit`. The merge
emits them in comparator order and applies `skip` once. This yields the same
result as sorting the union of all shard results, without materializing that
union.

## 4. Cursor pagination

### 4.1 Model

A sharded cursor is a **keyset cursor**, not an offset cursor. It records the
last emitted global key and continues strictly after it. It never re-scans the
first `page * batch_size` documents.

Supported cursor forms:

- explicit sort: `(sort_key..., _id)`;
- no sort: canonical `_id` order (equivalent to `$natural: 1`);
- descending natural order: `(_id, -1)`.

For a cursor, offset-based `skip` is allowed only on the first page. After the
first page the token records `skip_remaining = 0`; subsequent pages are pure
keyset scans.

### 4.2 Opaque token

The wire token is an opaque base64url string. Its decoded payload is a
versioned, signed object:

```json
{
  "v": 1,
  "cv": 42,
  "db": "default",
  "coll": "docs",
  "q": "sha256:...",
  "k": [1712345678901, "d009"],
  "id": "d009",
  "skip": 0,
  "rem": 500,
  "exp": 1730000900000,
  "nonce": "base64url-16-bytes"
}
```

| Field | Meaning |
| --- | --- |
| `v` | Token schema version. Unknown versions are rejected. |
| `cv` | Pinned catalog version at cursor open. |
| `db`, `coll` | Database and logical collection, checked against the request. |
| `q` | Plan fingerprint: filter, sort, projection, hint and selected shards. |
| `k` | Last emitted sort-key vector, with the canonical type encoding. |
| `id` | Last emitted `_id`. Always present, even for `_id` order. |
| `skip` | Remaining global skip. Zero after the first page. |
| `rem` | Remaining total limit, or absent when the cursor is unbounded. |
| `exp` | Absolute expiry in Unix milliseconds. |
| `nonce` | Prevents token reuse across unrelated cursor sessions. |

The token is signed with a daemon secret (HMAC-SHA-256 is sufficient). It is
opaque to clients and contains no secrets, only routing and position metadata.
The server must reject a token whose signature, `db`, `coll`, or `q` does not
match the current request.

Alternative implementation: keep the token as a random id and store the decoded
state in the cursor registry. The wire contract is the same; the signed form is
preferred because it survives a daemon restart and permits reconnect on another
node that shares the secret.

### 4.3 Per-shard page limit

For a page of `batch_size`:

```text
first page:      per_shard_fetch = skip_remaining + batch_size
subsequent page: per_shard_fetch = batch_size
```

Each shard executes a keyset query:

```text
filter' = filter AND (sort_key..., _id) > last_key
local.skip = 0
local.limit = per_shard_fetch (+ overscan for approximate indexes)
```

The merger emits the global next `batch_size` documents. It stores the last
emitted key in the next token. The global skip is applied only on the first page
and only once.

The per-shard fetch may be increased by a small constant to detect `has_more`
without an extra round trip, but it must never be used to apply a local offset.

### 4.4 Snapshot and catalog version

- Every cursor pins `catalog_version` at open.
- Point-in-time consistency is **per shard**, not global. There is no global
  snapshot across independent LMDB environments.
- While a cursor is open, it reads the current version of each shard. A shard
  may advance between pages; this is documented as read-committed per shard.
- If the active catalog version or routing epoch changes between pages, the
  cursor fails with `cursor_catalog_changed`. It must not silently re-route to
  a new shard set.
- If an index generation used by the cursor changes, the cursor either fails
  with `cursor_catalog_changed` or restarts the index part of the plan. Silent
  mixing of old and new index generations is forbidden.
- Response metadata includes `catalog_version` and the per-shard versions used
  for the page. This lets clients detect a mixed-version scan.

### 4.5 Expiry and limits

| Limit | Default | Behavior |
| --- | --- | --- |
| idle timeout | 300 s | Registry entry expires; token returns `cursor_expired`. |
| absolute lifetime | 900 s | Token `exp`; counts as expired even if recently used. |
| max open cursors | 1024 | New cursor returns `resource_exhausted`. |
| max batch size | 1000 | Clamp, never error, matching current cursor behavior. |
| max skip on first page | `max_find_docs` | Reject with `resource_exhausted` and a keyset hint. |

`NONODB_CURSOR_IDLE_SECS` and `NONODB_CURSOR_TTL_SECS` may override the first
two values. The values must be positive and bounded.

### 4.6 Reconnect and duplicate pages

- A cursor token represents the position **before** the next page.
- `get_more(token)` is idempotent when the client supplies the same
  `request_id` within the replay window. The registry caches the last page for
  that cursor for 30 s and returns the same body and next token.
- Without `request_id`, a lost response may cause the last page to be returned
  again after reconnect. This is at-least-once delivery; clients must deduplicate
  by `_id` or use `request_id`.
- Reconnect on another node works when the token is signed with a shared secret.
  If the node has no registry entry and no shared secret, it returns
  `cursor_expired` or `cursor_not_resumable`; it must not restart from offset 0.
- A concurrent `get_more` on the same cursor returns `cursor_busy`, preserving
  the current single-reader guarantee.
- `close_cursor` removes the registry entry. A subsequently presented token is
  `cursor_expired`.

### 4.7 Cursor errors

| Code | When |
| --- | --- |
| `cursor_expired` | Idle or absolute expiry, closed cursor, unknown token. |
| `cursor_catalog_changed` | Pinned catalog version or routing epoch is no longer active. |
| `cursor_busy` | Concurrent `get_more` for the same cursor. |
| `cursor_not_resumable` | Token is valid but the server cannot reconstruct the plan safely. |
| `invalid_cursor` | Malformed, unsigned, or query-fingerprint-mismatched token. |

## 5. The skip contract and its regression tests

### 5.1 Bug shape

The pre-fix scatter code passed the original query to every shard. Each shard
therefore applied the full global `skip`, and the merger applied it again. With
`skip = 17`, `limit = 9` and four shards holding ten documents each, every shard
returned an empty local page, so the global result was empty even though 40
documents existed.

### 5.2 Normative algorithm

For both sorted and unsorted scatter queries:

```text
per_shard_limit = limit.map(|l| skip + l)
for shard in selected_shards:
    local = query.clone()
    local.skip = 0
    local.limit = per_shard_limit
    rows.extend(shard.find(local))
merge rows (sort if requested)
rows = rows.drop(skip)       // exactly once
rows = rows.take(limit)
```

For streaming unsorted reads, the same rule applies through the streaming
callback: local skip is zero; the merger skips `skip` documents globally; it
stops after `limit` emitted documents and cancels remaining shard streams.

Special cases:

- `limit = 0`: return empty without opening shards.
- `limit = None`: no per-shard limit; the global skip is still applied once.
- targeted `_id`: the single shard receives the original `skip`/`limit`; there
  is no merge and therefore no double skip.
- cursor first page: per-shard fetch is `skip_remaining + batch_size`; later
  pages use keyset and have `skip_remaining = 0`.

### 5.3 Regression tests

The core test suite must cover all of the following:

| Test | Assertion |
| --- | --- |
| sorted skip/limit | page equals the same slice of a full sorted result; 9 rows for `skip=17,limit=9` |
| unsorted skip/limit | page equals the same prefix slice of the full shard-order result |
| large skip | `skip` greater than a single shard's row count still returns a full page |
| local skip zero | result is not empty when every shard has fewer rows than `skip` |
| global skip once | result has no duplicated or missing rows around the offset |
| stream path | `find_stream` with skip/limit matches `find` for the same query |
| sorted fallback | sorted `find_stream` matches sorted `find` |
| empty shards | empty shards do not consume skip or limit |
| limit zero | no shard is queried |
| targeted path | exact `_id` with skip/limit is not double-skipped |

The test cases added with this plan live in `nonodb-core/tests/shard.rs` and
cover sorted, unsorted and streaming forms with a skip larger than a typical
per-shard page.

## 6. Mergeable aggregations

### 6.1 Plan split

The planner splits the pipeline into:

```text
[local prefix] -> [partial blocking stage] -> [final local stages] -> [global merge]
```

Rules:

1. A stage is pushed to every selected shard only if it is row-local or
   explicitly mergeable.
2. A blocking stage that cannot be merged is rejected before any shard work
   starts.
3. `$match` and projection stages are always pushed down.
4. A trailing `$sort`/`$skip`/`$limit` is applied by the global sorter, not by
   each shard, unless it is inside a mergeable partial stage.
5. `$out`/`$merge` on a sharded target is unsupported in Phase 2.

### 6.2 Supported stages

| Stage | Shard-local | Merge rule | Notes |
| --- | --- | --- | --- |
| `$match` | yes | none | Pushed down with the residual filter. |
| `$project`, `$addFields`, `$set`, `$unset` | yes | none | Document-local. |
| `$replaceRoot`, `$replaceWith` | yes | none | Document-local. |
| `$unwind` | yes | none | Document-local before a mergeable group. |
| `$sort` | yes | k-way merge | Per-shard TopK then global merge. |
| `$skip`, `$limit` after a global sort | no | global | Applied after merge. |
| `$group` | partial | merge partial state | Only mergeable accumulators. |
| `$count` | partial | sum | Rewrite as `$group` count. |
| `$bucket` with explicit boundaries | partial | merge buckets | Same boundaries on every shard. |
| `$facet` | partial | merge each branch | Only if every branch is mergeable. |
| `$sample` | no | unsupported | Global randomness cannot be reproduced. |
| `$bucketAuto` | no | unsupported | Boundaries require a global scan. |
| `$setWindowFields` | no | unsupported | Partitions and frames are global. |
| `$lookup` | no | unsupported | Foreign rows may live on another shard. |
| `$graphLookup` | no | unsupported | Cross-shard graph. |
| `$unionWith` | no | unsupported | Can pull from another logical collection. |
| `$out`, `$merge` on sharded target | no | unsupported | No cross-shard atomic write. |
| `$function`, `$accumulator` | no | unsupported | No safe merge contract. |
| `$search`, `$vectorSearch` inside aggregate | later | per-shard index + merge | See §7. |

### 6.3 Partial state and accumulators

The partial state is a versioned struct:

```text
PartialGroup {
  key: CanonicalGroupKey,
  accumulators: [PartialAccumulator],
  count: u64,
  bytes: u64
}
```

Group keys are canonicalized by BSON type and value, not by JSON object key
order. Two documents with the same logical group key must produce the same
canonical bytes on every shard.

| Accumulator | Partial state | Merge |
| --- | --- | --- |
| `$sum` | numeric sum + type info | add |
| `$avg` | sum + count | add then divide |
| `$min`, `$max` | current value | comparator min/max |
| `$count` | count | add |
| `$first`, `$last` | first/last value + sort key | only with an explicit deterministic sort; merge by sort key |
| `$push` | bounded array | concatenate in global sort order; reject if unbounded |
| `$addToSet` | canonical set | union |
| `$stdDevPop`, `$stdDevSamp` | `{n, mean, m2}` | Welford merge |
| `$top`, `$bottom`, `$topN`, `$bottomN` | local top/bottom N | merge local TopN with global comparator |
| `$mergeObjects` | object | merge; last-wins only with deterministic order, otherwise reject |
| `$accumulator`, user functions | none | unsupported |

`$first`/`$last`/`$push` without a preceding deterministic `$sort` are
unsupported because shard input order is not defined. With a sort, the
tie-breaker is `_id`, so the order is deterministic.

### 6.4 Merge algorithm

1. Run the local prefix and partial stage on every selected shard.
2. Validate every partial state version and accumulator type.
3. Merge groups by canonical key in a deterministic order (canonical key
   ascending, or the explicit global sort).
4. Finalize accumulators.
5. Run the remaining non-blocking stages and any global `$sort`/`$skip`/`$limit`.
6. If any shard returns a state that does not match the plan, fail the whole
   pipeline with `aggregate_merge_mismatch`.

### 6.5 Unsupported plans

An unsupported aggregation returns an error before fan-out:

```json
{
  "code": "unsupported_operation",
  "message": "aggregation stage is not mergeable across shards",
  "details": {
    "operation": "aggregate",
    "group": "aggregate",
    "reason": "not_mergeable",
    "stage": "$setWindowFields",
    "catalog_version": 42
  }
}
```

No shard may be partially updated by an unsupported pipeline. `$out`/`$merge`
on a sharded collection is rejected even when the pipeline prefix is mergeable.

## 7. Secondary, text, fuzzy and vector indexes

### 7.1 Index lifecycle

Index metadata belongs to the logical catalog:

```json
{
  "name": "by_status_ts",
  "kind": "secondary",
  "fields": ["status", "ts"],
  "directions": [1, -1],
  "unique": false,
  "generation": 7,
  "state": "active",
  "shards": {
    "0": {"state": "active", "rows": 1000000},
    "1": {"state": "active", "rows": 999000}
  }
}
```

Workflow:

1. **Create:** allocate a new `index_generation`, mark it `building`, create the
   index on every selected shard under the memory budget, verify per-shard row
   counts, then publish a new catalog version with state `active`.
2. **Drop:** mark `dropping`, drop on every shard, publish the new catalog
   version, then remove the old metadata.
3. **Reindex:** build a new generation on every shard, verify, then swap the
   active generation in one catalog publish. The old generation remains usable
   until the swap.
4. **Partial build:** if any shard fails, the old generation stays active and
   the failed generation is marked `failed`. Queries must not use a generation
   that is missing on any selected shard.

`list_indexes` returns the intersection of definitions across shards, with
per-shard state and a `global: false` flag when the definition is missing on a
shard. A partially built index is visible as `building` or `failed`, never as
silently usable.

### 7.2 Query merge

All index queries use the same candidate/merge discipline:

```text
per_shard_limit = (skip + limit) * overscan_factor
local.skip = 0
local filter applies to the index query
merge by (score/distance, _id)
deduplicate by _id
apply global skip once and truncate to limit
```

| Index kind | Per-shard result order | Merge key | Normalization |
| --- | --- | --- | --- |
| secondary | requested sort, then `_id` | full comparator | none |
| text (BM25) | score desc, then `_id` | fused rank | RRF by default; raw BM25 is not comparable across shards |
| fuzzy | distance asc, then `_id` | distance, `_id` | none; distance is already comparable |
| vector | distance asc, then `_id` | distance, `_id` | none when the metric and dimensions match |
| hybrid | per-source rank | global RRF | use the existing RRF contract |

Text score rules:

- Per-shard BM25 scores use local document frequencies and average lengths.
  They are not globally calibrated.
- Phase 2 uses reciprocal-rank fusion across shard result lists (and across
  sources for `search_all`/hybrid) with the existing `rrf_k` default of 60.
- The output `_score` is the fused score. Raw per-shard scores are not exposed
  as if they were global BM25 scores.
- Exact global BM25 requires global collection statistics and a rescoring pass;
  that is a later extension and must be marked as a different plan.

Vector and fuzzy rules:

- Distances are comparable only when metric and dimensionality match. A
  mismatch is a plan error, not a silent reorder.
- ANN per-shard search uses an overscan factor (default 2, capped by the
  candidate budget) to reduce recall loss. The response reports
  `ann: true` and per-shard `ef_search` when applicable.
- Exact reranking of the merged candidate set is optional. If enabled, it uses
  stored vectors and replaces distances before the final TopK.
- Deduplicate by `_id` after merging. If the same `_id` appears on multiple
  shards, keep the best score/distance and increment a diagnostic counter.

### 7.3 Unique indexes

Global uniqueness is out of scope. The contract is:

- `_id` is globally unique because routing is deterministic; local `_id`
  uniqueness is sufficient.
- A unique index whose fields include the shard key may be treated as globally
  unique for rows routed by that key.
- Any other unique index is **shard-local**. `create_index` accepts it only with
  an explicit `allow_shard_local_unique: true`; otherwise it returns
  `unsupported_operation` with `reason: "global_unique"`.
- `list_indexes` reports `unique_scope: "global"` for `_id`/shard-key indexes and
  `unique_scope: "shard"` for all others.
- A duplicate error from a shard is surfaced as `duplicate_key` with the shard
  id. The daemon must not claim that the value is globally absent.

### 7.4 Index hints and partial indexes

- A hint is resolved against the logical index name. It is pushed to every
  selected shard only when the index generation is active on all of them.
- If the hinted index is missing on one shard, the query fails with
  `index_unavailable`; it does not silently fall back to a scan.
- A partial index filter must be identical on every shard. The planner may use
  it only when the query predicate implies the partial filter on every shard.
- TTL-visibility filtering remains per shard and is applied before the merge.

### 7.5 Index errors

| Code | When |
| --- | --- |
| `index_build_failed` | A shard build failed; old generation remains active. |
| `index_unavailable` | Hinted index missing or not active on a selected shard. |
| `index_generation_mismatch` | Cursor or query pinned a generation that changed. |
| `unsupported_operation` | Global unique index, unsupported index kind, or impossible merge. |

## 8. Fan-out memory budget, backpressure and cancellation

### 8.1 Budget inputs

The fan-out budget is a per-request envelope derived from:

- `N` selected shards;
- `K = skip + limit` (or the cursor batch size);
- average document bytes from catalog/storage stats;
- per-shard batch size and queue depth;
- merge heap and partial aggregate state;
- the process global memory budget (`nonodb-core::memory`).

Configuration (defaults are starting points, not protocol guarantees):

| Setting | Default | Meaning |
| --- | --- | --- |
| `NONODB_SHARD_FANOUT_CONCURRENCY` | `min(shards, 8)` | Maximum simultaneous shard readers. |
| `NONODB_SHARD_QUEUE_DEPTH` | 2 | Bounded batches per shard channel. |
| `NONODB_SHARD_BATCH_DOCS` | 256 | Documents per streamed batch. |
| `NONODB_SHARD_MAX_CANDIDATES` | 100,000 | Total candidates across all shards. |
| `NONODB_SHARD_MAX_BYTES` | `min(64 MiB, 10% of budget)` | Request fan-out memory ceiling. |

The effective limit is the minimum of the configured cap and the global memory
budget. A request cannot raise its own limit.

### 8.2 Bounds and formulas

```text
per_shard = min(K, max_candidates_per_shard)
total_candidates = min(N * per_shard, max_total_candidates)
estimated_bytes =
    total_candidates * (avg_doc_bytes + HEAP_OVERHEAD)
  + N * batch_docs * avg_doc_bytes
  + aggregate_state_bytes
  + MERGE_FIXED_OVERHEAD
```

Before starting the fan-out:

1. Compute `estimated_bytes`.
2. Reject if `estimated_bytes > min(max_bytes, memory budget available)`.
3. Reserve the estimate with `memory::global().reserve`.
4. Release the reservation on every exit path, including cancellation.

If `total_candidates` would exceed the cap, the request fails with
`resource_exhausted` and a hint to use a keyset cursor or a smaller limit. It
does not truncate silently.

### 8.3 Queues and backpressure

- Each shard has a bounded channel with capacity `NONODB_SHARD_QUEUE_DEPTH`.
- Producers block when the channel is full. They never drop documents and never
  report a short page as complete.
- The merger consumes one batch per shard in key order. A slow shard applies
  backpressure only to its own producer; other shards can fill their queues up
  to the bound.
- The number of in-flight shard tasks is capped by a semaphore. Opening all
  shard environments at once is not allowed; the registry may keep a bounded
  pool with an LRU policy.
- An unsorted query may stop early once the global limit is satisfied. A sorted
  query may stop when the heap minimum cannot enter the prefix anymore, but only
  after all shards have contributed their first batch.

### 8.4 Cancellation

Cancellation is triggered by:

- client disconnect;
- `max_time_ms` deadline;
- memory hard pressure;
- a fatal shard error;
- an unsupported plan discovered after fan-out started (should be prevented by
  validation before fan-out).

The request owns a cancellation token. Every shard worker checks it:

- before opening a read transaction;
- between batches;
- inside long filter/aggregate loops via `memory::check`.

On cancellation:

1. Stop scheduling new shards.
2. Drop pending channels.
3. Join or detach workers within a bounded grace period.
4. Release the memory reservation.
5. Return the original error; if cancellation came from the client, no response
   body is required.

### 8.5 Deadlines and stragglers

- `max_time_ms` is a total request deadline, not a per-shard deadline.
- Each shard receives the remaining deadline, with a minimum of 1 ms.
- A slow shard must not cause a second full scan on the fast shards.
- If the deadline expires, the whole query fails with `timeout`; partial rows are
  not returned unless `allow_partial` was explicitly requested.

### 8.6 Telemetry

Required counters/gauges:

- `shard_fanout_shards_total`;
- `shard_fanout_candidates_total`;
- `shard_fanout_bytes_reserved`;
- `shard_queue_full_total`;
- `shard_fanout_cancelled_total`;
- `shard_merge_ms` histogram;
- `shard_duplicate_candidates_total`;
- `shard_index_partial_total`;
- `shard_cursor_reconnect_total`.

## 9. Error contract

### 9.1 Stable codes

All cross-shard and unsupported failures must use a typed code. A generic
`invalid_query` is not sufficient for an operational routing decision.

| Code | HTTP | Retryable | Meaning |
| --- | --- | --- | --- |
| `cross_shard` | 400 | no | The operation would modify more than one shard. |
| `unsupported_operation` | 400 | no | The plan has no correct cross-shard implementation. |
| `resource_exhausted` | 429/507 | yes with smaller request | Candidate/memory/cursor limits exceeded. |
| `timeout` | 504 | yes | The request deadline expired. |
| `cursor_expired` | 410 | no (restart cursor) | Cursor TTL/close/unknown token. |
| `cursor_catalog_changed` | 409 | no (restart cursor) | Catalog/routing/index generation changed. |
| `cursor_busy` | 409 | yes after delay | Concurrent `get_more`. |
| `invalid_cursor` | 400 | no | Bad signature, version or fingerprint. |
| `shard_unavailable` | 503 | yes | A selected shard is not active/readable. |
| `index_unavailable` | 400 | no | Hinted index is missing or not active. |
| `index_build_failed` | 500 | yes after operator action | Index build failed; old generation remains. |
| `aggregate_merge_mismatch` | 500 | no | Partial states disagree with the plan. |
| `partial_commit` | 409 | conditional | A multi-shard write partially committed. |
| `invalid_query` | 400 | no | The request itself is malformed. |

The API response must carry machine-readable details:

```json
{
  "code": "unsupported_operation",
  "message": "global sort is not available for this plan",
  "details": {
    "operation": "find",
    "group": "query",
    "reason": "not_mergeable",
    "catalog_version": 42,
    "shards": [0, 1, 2]
  }
}
```

### 9.2 Unsupported matrix

| Operation | Result |
| --- | --- |
| cross-shard update/delete | `cross_shard`, no mutation |
| cross-shard `write_batch` | `unsupported_operation` + `atomic_across_shards` |
| `find` with `hint` | `unsupported_operation` + `per_shard_index` |
| sorted `find` without a TopK-capable plan | `unsupported_operation` + `global_sort` |
| non-mergeable aggregate | `unsupported_operation` + `not_mergeable` |
| `$out`/`$merge` on sharded target | `unsupported_operation` + `cross_shard_write` |
| global unique index | `unsupported_operation` + `global_unique` |
| text query without a global score contract | `unsupported_operation` + `score_normalization` |
| vector query with mismatched metric/dimension | `invalid_query` + `vector_metric` |
| graph/streams/watch/$lookup across shards | `unsupported_operation` with the group name |
| cursor after catalog change | `cursor_catalog_changed` |
| scatter request beyond candidate budget | `resource_exhausted` |

### 9.3 Partial results

A read may return partial results only when the request explicitly includes
`allow_partial: true`. Such a response must contain:

```json
{
  "partial": true,
  "errors": [
    {"shard": 3, "code": "shard_unavailable", "message": "..."}
  ],
  "catalog_version": 42,
  "shards_scanned": [0, 1, 2]
}
```

Without the flag, any shard failure fails the whole read. Partial results are
never allowed for writes, cursors, or index lifecycle operations.

## 10. Test plan and acceptance criteria

### 10.1 Functional tests (`F`)

| ID | Scenario | Expected |
| --- | --- | --- |
| F-01 | exact `_id` find | one shard, no fan-out |
| F-02 | `_id` `$in` on one shard | one shard, duplicate ids deduplicated |
| F-03 | `_id` `$in` spanning shards | targeted set, global order |
| F-04 | scatter filter without sort | bounded candidates, no duplicates |
| F-05 | sorted mixed types/nulls | order equals single-collection reference |
| F-06 | ties crossing shards | `_id` tie-breaker, deterministic |
| F-07 | empty shards | no missing or extra rows |
| F-08 | skip/limit regression | full page, global skip once |
| F-09 | stream skip/limit | same result as `find` |
| F-10 | `skip + limit > max_docs` | typed rejection, no short page |
| F-11 | cursor first page skip | exact offset, then keyset |
| F-12 | cursor reconnect | no skipped rows; no duplicate with `request_id` |
| F-13 | cursor catalog change | `cursor_catalog_changed` |
| F-14 | cursor expiry/close | `cursor_expired` |
| F-15 | mergeable `$group` | matches unsharded reference for sum/avg/min/max/count/stddev |
| F-16 | non-mergeable aggregate | `unsupported_operation` before fan-out |
| F-17 | per-shard index create/drop/reindex | all shards converge; partial build not used |
| F-18 | shard-local unique index | duplicate on another shard is allowed and marked `unique_scope: "shard"` |
| F-19 | text/fuzzy/vector merge | global TopK, score/distance order, deduplicated |
| F-20 | hinted missing index | `index_unavailable`, no silent scan |
| F-21 | fan-out memory cap | `resource_exhausted`, no OOM |
| F-22 | cancellation | workers stop and reservation is released |
| F-23 | cross-shard write | typed error, no partial mutation |
| F-24 | deadline across shards | `timeout`, no partial rows |

### 10.2 Performance tests (`P`)

| ID | Scenario | Gate |
| --- | --- | --- |
| P-01 | targeted point read | p95 ≤ 1.10× single-collection baseline |
| P-02 | scatter unsorted limit | p50/p95 ≤ 1.25× baseline |
| P-03 | sorted TopK | no full-union materialization; peak memory within request budget |
| P-04 | `skip + limit` growth | memory grows with `K + N * batch`, not with collection size |
| P-05 | fan-out concurrency | never exceeds configured concurrency |
| P-06 | slow shard backpressure | bounded queues, no unbounded memory growth |
| P-07 | cancellation latency | cancellation observed within 100 ms after signal |
| P-08 | cursor page | constant memory per page; no offset growth |
| P-09 | index merge | merge overhead bounded relative to per-shard query |
| P-10 | 10×10M logical collection | row counts, merge correctness, RSS within budget |

### 10.3 Acceptance criteria

- **AC-01** Every targeted query reports exactly one scanned shard and does not
  start a merge.
- **AC-02** Every scatter query returns either the documented merged result or a
  typed error; no silent fallback.
- **AC-03** The skip regression matrix in §5.3 passes for `find`, `find_stream`,
  sorted and unsorted paths.
- **AC-04** Sorted results are identical to the single-collection reference for
  missing, null, mixed numeric/string/bool, array, and tie cases.
- **AC-05** Every sorted result has a total order ending in ascending `_id`.
- **AC-06** A sorted query with `limit = L` and `skip = S` reads at most
  `N * (S + L)` candidates, and streaming mode reads at most `N * batch` live
  documents plus the output.
- **AC-07** A cursor survives reconnect without skipped rows; with
  `request_id`, no duplicate page is observed.
- **AC-08** A cursor opened on catalog version `V` fails with
  `cursor_catalog_changed` after the active version changes.
- **AC-09** Mergeable aggregate results match the unsharded reference on the
  test corpus; non-mergeable plans fail before any shard work.
- **AC-10** Index create/drop/reindex is atomic at the catalog level; a partial
  build is never used by a query.
- **AC-11** Unique indexes report their true scope; no response claims global
  uniqueness for a shard-local index.
- **AC-12** Text/fuzzy/vector/hybrid TopK merges are deterministic and
  deduplicated by `_id`.
- **AC-13** A request that exceeds the fan-out candidate or byte budget returns
  `resource_exhausted` and leaves no reservation behind.
- **AC-14** A cancelled request releases channels, tasks and memory within the
  grace period.
- **AC-15** Every operation in the unsupported matrix returns the documented
  code and details; none returns a generic `invalid_query`.
- **AC-16** Fan-out telemetry exposes shards, candidates, bytes, queue pressure,
  merge time and cancellation.

## 11. Implementation order

Each step must be independently mergeable and covered by tests.

1. **Comparator and plan types.** Share `compare_docs`/`compare_values` with
   `shard.rs`; add the `_id` tie-breaker. No behavior change for targeted reads.
2. **Skip regression tests.** Lock the current per-shard `limit = skip + limit`,
   `local.skip = 0`, global skip once rule.
3. **Bounded fan-out.** Add the memory reservation, bounded channels,
   concurrency cap, cancellation token and telemetry.
4. **K-way merge.** Stream per-shard TopK batches; remove the full-materialize
   sort path.
5. **Cursor tokens.** Add the signed token, keyset per-shard queries, catalog
   version validation, expiry and reconnect semantics.
6. **Mergeable aggregation.** Add plan classification, partial states and
   accumulator merge; reject everything else.
7. **Index lifecycle.** Add catalog generations, per-shard build/drop/reindex,
   list intersection and unique-scope reporting.
8. **Search merge.** Add secondary/text/fuzzy/vector TopK fusion, dedup and
   score/distance contracts.
9. **Errors and explain.** Add structured error details and expose the plan in
   `explain`.
10. **F/P gate.** Extend the harness with the functional cases that cannot be
    tested by the existing benchmark-only gate.

## 12. Non-goals and open decisions

Non-goals for Phase 2:

- global transactions across shards;
- global unique indexes on non-shard-key fields;
- cross-shard `$lookup`, graph traversal, watch/change streams;
- rebalancing and shard splits;
- exact global BM25 statistics;
- global snapshots across LMDB environments;
- multi-node query placement.

Open decisions:

1. Should the signed cursor token be the only state, or should the registry
   remain authoritative with the token as a lookup key? Recommendation:
   registry for replay/idempotency, signed token for reconnect.
2. Should text search use RRF exclusively in Phase 2, or should exact global
   BM25 be an explicit opt-in plan? Recommendation: RRF by default.
3. Should `$topN`/`$bottomN` and `$push` be capped by the request memory budget
   or by a separate aggregate cap? Recommendation: the stricter of the two.
4. Should `allow_partial` be available to normal clients, or only operators?
   Recommendation: operator/admin only for reads; never for cursors/writes.
5. Should shard-local unique indexes be allowed at all without an explicit
   namespace flag? Recommendation: require `allow_shard_local_unique: true`.
