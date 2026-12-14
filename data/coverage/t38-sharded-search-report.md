# T38 / T38d — sharded search parity and completion report

## Outcome

Sharded text, fuzzy and vector search, `$searchMeta`, pagination, reindex and
hybrid search have an evidence-backed inventory in
`data/coverage/sharded-search-matrix.json`: **36 rows — 29 PASS, 3
EXPECTED_ERROR, 1 TYPED_LIMIT, 3 NOT_RUN (typed decisions), 0 FAIL, 0 silent
capped rows.**

Every `NOT_RUN` / `TYPED_LIMIT` row carries owner, decision, number and reason.
No row is PASS without a test or an artifact.

## T38d fixes

- **Exact `$searchMeta` count.** The sharded stage used to count one
  `limit(1000)` page per shard, so every >1000-match result was undercounted and
  flagged `capped` with an empty `facets` object. It now resolves every matching
  `_id` from the index (text, fuzzy, compound) or a streaming filter scan
  (`equals`, `range`), so the count is exact: **1,000,000 of 1,000,000** on the
  1M fixture. Scans above `MAX_SEARCH_MATCH_SCAN` (5,000,000) fail with a typed
  error instead of returning a capped count.
- **Facets over all matches.** `$searchMeta` accepts
  `{"facets": {"<name>": {"type": "string"|"number", "path": "..."}}}` and
  builds buckets over the complete match set. On 1M matches: `status` → 2
  buckets (`active` 666,666 + `inactive` 333,334 = 1,000,000) and `tenant` →
  1,000 buckets summing to 1,000,000. Unsupported facet types are a typed error.
- **Replayable pagination without `truncate(1000)`.** Search pages now resolve
  `skip + limit` against the real ranked list. The remaining hard cap was also
  a correctness bug: the segment top-K heap broke ties on the internal doc
  number while results tie-break on `_id`, so the selected candidate set depended
  on the limit and a row could appear on two pages. `push_hit` now keeps every
  boundary tie, which makes selection prefix-consistent with `(score, _id)`
  order. Evidence: 2,500-row fixture paged at 400 with zero loss/duplicate; 1M
  page at `skip=50,000 limit=10` replays identically and does not overlap page 0.
- **Page budget is typed, never silent.** A page larger than
  `MAX_SEARCH_PAGE` (100,000 rows, `NONODB_SEARCH_MAX_PAGE` override) fails with
  a typed page-budget error. The sharded fan-out clamps each shard's fetch depth
  to that shard's own row count, so a global page is never silently short.
- **Resumable reindex with per-shard progress.** `reindex()` writes a per-shard
  checkpoint (`reindex-progress.json`) after every completed shard, resumes at
  the first incomplete shard after a crash or a typed shard failure, and removes
  the marker only on a full pass. `reindex_progress()` exposes per-shard
  status/timing. On the 1M copy: stopped after 3 of 10 shards (51,950 ms,
  `reindexed=9`), resumed 7 (118,807 ms) for 30 indexes total, per-shard
  14,860–18,276 ms.
- **Partial shard failure names the shard.** `search`, `fuzzy_search`,
  `vector_search`, `search_all`, `$search`, `$vectorSearch` and `$searchMeta`
  fan out through `fan_out_index`, so one failed shard yields a typed
  `ShardedUnsupported` error naming every failed shard and keeping that shard's
  own reason. Test: index dropped on shard 1 →
  `sharded: search not supported (partial failure on shard 1: invalid query: no
  text index `body`)`.
- **`hybrid_search` sharded merge.** Items carry `id` (graph node id), not
  `_id`; the merge now sorts on score with an `id` tie-break, deduplicates on
  `id`, applies the global limit, and returns merged `nodes`, `edges` and
  `truncated`. Test: 3-shard self-graph, 12 merged nodes before the limit of 10,
  deterministic replay.

## Evidence

`nonodb-core/tests/shard_search.rs`:

- `sharded_search_matches_local_ids_and_is_deterministic`
- `sharded_search_index_crud_and_reindex`
- `sharded_search_aggregation_stage_is_explicit`
- `sharded_search_meta_and_vector_stage_are_global`
- `sharded_empty_or_missing_index_is_typed`
- `sharded_search_page_replay_is_stable_and_lossless`
- `sharded_search_filters_empty_and_missing_indexes_are_typed`
- `sharded_search_deep_pagination_replays_without_truncation`
- `sharded_search_meta_counts_every_match_exactly`
- `sharded_search_partial_shard_failure_names_the_shard`
- `sharded_hybrid_search_merges_and_deduplicates`

`nonodb-core/tests/shard_reindex_resume.rs`:

- `sharded_reindex_resumes_after_restart_with_per_shard_progress` (restart
  inject via `NONODB_SHARD_REINDEX_STOP_AFTER`, debug builds only)

Artifacts:

- `data/coverage/t38d-sharded-search-evidence.json` — 1M per-shard index
  status, exact `$searchMeta` count/facets, deep page, reindex, vector/hybrid
  decisions. Reproduce with
  `cargo run -p nonodb-core --example t38d_sharded_search_evidence -- data/contract-gap/t38-search-1m/default docs`.
- `data/coverage/t38d-reindex-resume-1m.json` — 1M interrupted/resumed reindex
  with per-shard progress (`T38D_ONLY=reindex`, debug build so the stop
  failpoint is active).
- `data/coverage/t38-search-measurements.json` — 1M text/fuzzy/search_all timing
  from T38.

## Measurement (1M fixture copy, 786 MB, 10 shards)

| Operation | Result |
|---|---|
| exact `$searchMeta` count (`text user name`) | 1,000,000 / 1,000,000, `capped=false`, 11,529.6 ms |
| facets | `status` 2 buckets / 1,000,000; `tenant` 1,000 buckets / 1,000,000 |
| deep page `skip=50,000 limit=10` | 10 rows, replay identical, 9,945.1 ms |
| page `skip=999,990 limit=10` | typed page-budget error (100,000 row budget) |
| reindex | 10 shards × 3 indexes, 14,860–18,276 ms per shard |
| reindex interrupted at 3/10 | 51,950 ms, progress marker 3 done / 7 pending |
| reindex resume | 118,807 ms for the 7 remaining shards, 30 indexes total |

Fixture facts used for decisions: `documents=1,000,000`, 10 shards, text+fuzzy
indexes on `name` on 10/10 shards, `vector_indexes=[]`, document fields
`_id, blob, email, n, name, status, tenant`.

## Typed decisions (no false PASS)

| Item | Status | Owner | Number | Reason |
|---|---|---|---|---|
| vector measurement | NOT RUN | T38d | 0 vector fields, 0 vector indexes, 0 measured queries | the frozen 1M fixture has no vector field/index |
| hybrid 1M measurement | NOT RUN | T38d | 0 hybrid queries on 1M | fixture has no graph definition; functional 3-shard test instead |
| 100M search smoke | NOT RUN | T38d | 0 of 100M | `data/shard-perf-write` has no explicit text index and is out of scope |
| page past `MAX_SEARCH_PAGE` | TYPED LIMIT | T38d | skip 999,990 + limit 10 > 100,000 rows | coordinator materializes one full shard prefix per shard until T40 streams the merge |

## Acceptance

- `cargo fmt --all -- --check` — pass (`data/coverage/t38d-fmt.log`)
- `cargo clippy --workspace --all-targets -- -D warnings` — pass
  (`data/coverage/t38d-clippy.log`)
- `cargo test --workspace --no-fail-fast` — **57 suites pass, 1 pre-existing
  failure** (`data/coverage/t38d-tests.log`).
  `nonodb-daemon` `appendix_b_parity::appendix_b_matrix_table_covers_every_record`
  panics with `No such file or directory` because
  `docs/appendix-b-matrix.json` was deleted in commit `f406cb2` ("docs: remove
  sharding phase plans, status reports, and evidence") while
  `nonodb-daemon/src/appendix_b_parity.rs` still reads it. The file is absent
  from `HEAD` (`git show HEAD:docs/appendix-b-matrix.json` → fatal) and this
  task did not touch that test or those docs. Owner of the fix: the docs-cleanup
  commit, not T38d.
- `sha256sum -c data/coverage/SHA256SUMS` — 144/144 OK. The manifest entry for
  the deleted `docs/t36-profile-scaling.md` was dropped.

## Blockers / hand-off

- `appendix_b_parity` needs either `docs/appendix-b-matrix.json` restored or the
  test removed/updated in the same commit that deletes that generated matrix.
  This is outside T38d scope and was not "fixed" by reverting another worker's
  documentation cleanup.
