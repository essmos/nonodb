# Goal 2 — sharded joins, cursors, explain and SQL

Artifact: `data/coverage/sharded-query-matrix.json` (16 rows, 14 supported, 2 declined, 0 undecided, 0 in-scope gaps).
Branch: `experiment/ts-general` (the goal worktree); the checkout `main` at `/home/docker/nono-fork-rob` is a different line and does not contain this goal.
Measurement build: git `302649d`, daemon `nonodb-daemon-302649d`, sha256 `7e70882eb1361a0145aaa58d6089cdbdb9fef614dd5c5ddd01b1a43c55c10c9a`.

## Contract

- `$lookup` equality is a foreign-side hash build; host rows keep input order and `as` is sorted by `_id` ascending. Null/missing/duplicate keys and array local fields match the local reference.
- `$unionWith` appends, never deduplicates; missing collection contributes nothing; duplicate ids across collections are preserved.
- `$graphLookup` is BFS with a per-start visited set, cycle cutoff, inclusive `maxDepth`, optional `depthField`, and optional `restrictSearchWithMatch`. The starting document is not added to the result.
- Cursors page by `_id` keyset. `cursor_find` is a read-only batch with no cross-shard atomicity. `cursor_aggregate` accepts an optional leading `$match` and document-local stages. Blocking stages return `cursor_not_resumable`; they are never silently materialized by the sharded path.
- Resume tokens carry a plan hash, catalog revision, last keyset id, skip/remaining, per-shard positions, batch size and TTL. A different client resumes by token without duplicate or lost rows; restart/TTL returns a typed cursor error.
- `explain` and `explain_sql` use the same shard routing/plan code as execution and report `targeted` vs `scatter`, shard count/targets, stages, pushdown, merge, estimates and limits.
- SQL v1 is `SELECT`/`WHERE`/`ORDER BY`/`LIMIT`/`OFFSET` over the sharded collection. JOIN/UNION/CTE/subqueries and write SQL are explicitly outside this goal.

## Matrix decisions

| row | status | lane | owner | evidence |
|---|---|---|---|---|
| $lookup equality | supported | B | T20 | sharded_query_parity corpus: nested/null/missing/dupes/arrays |
| $lookup pipeline/let | declined | D | T20 | typed `invalid_query`; no exact sharded pipeline/let semantics |
| $unionWith | supported | B | T20 | append/no dedup, multi-union, missing collection, local parity + budget typed error |
| $graphLookup | supported | B | T20 | BFS/cycle/maxDepth/depthField/restrict, local parity + visit-limit typed error |
| cursor_aggregate | supported | B | T21 | keyset pages + token; `cursor-reconnect.json` |
| cursor_find / get_more / close | supported | B | T21 | 60/60 rows, 0 dup, idempotent close, token reconnect |
| batch read-only | supported | B | T21 | no cross-shard atomicity claimed |
| explain / explain_lookup | supported | A | T22 | aggregate join plan + point lookup plan (targeted/scatter, shards, pushdown, merge, estimates, limits); tested by sharding point test |
| explain_sql | supported | A | T22 | delegates to shard planner; SQL targeted test |
| SQL SELECT / ORDER BY / LIMIT / OFFSET | supported | B | T22 | exact local parity, types and errors |
| SQL JOIN/UNION/CTE | declined | D | T22 | typed `invalid_sql` |

`lane D` is a decision, not backlog: both declined rows have an owner, a reason and a typed error.

## 1M measurements (lanes A/B/C/D)

From `data/coverage/sharded-query-measurements.json`; build and read are separate; `documents_examined.kind` says `exact`, `predicate_upper_bound` or `full_scan` so no row is presented as a precise scan count when only a bound exists.

| operation | lane | build ms | read ms (median) | host examined | foreign examined | plan | verdict |
|---|---:|---:|---:|---:|---:|---|---|
| $lookup equality targeted | A | 3.308 | 2.295* | 5 exact | 5 | targeted | MEASURED |
| $lookup equality scatter/hash | B | 3.308 | 3118.172* | 1,000,000 bound | 100 | scatter | MEASURED |
| $unionWith append | B | 3.660 | 3113.531* | 1,000,000 bound | 100 | scatter | MEASURED |
| $graphLookup BFS targeted | A | 3.482 | 14.965* | 5 exact | 100 | targeted | MEASURED |
| cursor_find/get_more/close | B | 0 | 1026.745* | 1,000,000 bound | 0 | keyset `_id` | MEASURED |
| cursor_aggregate | B | 0 | 1034.411* | 1,000,000 bound | 0 | keyset + document stages | MEASURED |
| sql SELECT/WHERE/ORDER/LIMIT | B | 0 | 2.103* | 1,000,000 bound | 0 | scatter | MEASURED |
| explain_lookup point | A | 0 | 1.006* | 5 exact | 0 | point `_id_` | MEASURED |
| raw scan, no match | C | 0 | 218.132* | 1,000,000 exact | 0 | scatter | MEASURED, no ratio |
| $lookup pipeline/let | D | 0 | 0 | 0 | 0 | declined | typed `invalid_query` |
| SQL JOIN | D | 0 | 0 | 0 | 0 | declined | typed `invalid_sql` |
| cursor blocking stage | D | 0 | 0 | 0 | 0 | declined | typed `cursor_not_resumable` |

`*` = median of three warm samples after three warm diagnostics; build_ms is the one-time insert of the 100-row foreign/union/edge collections. The scatter rows are **not** called PASS and have no ratio to a smaller tier; the 1M scan is the measured cost. No limit was lowered to obtain a result.

## Reconnect and limits

- `data/coverage/cursor-reconnect.json`: both `cursor_find` and `cursor_aggregate` were run; each has 60 rows, 60 seen, 60 unique, pages `[13,13,13,13,8]`. A first client opens the cursor and a second independent client/socket resumes by `resume_token`. Every page is retried with the **same request token** and returns identical docs/has_more (4/4 pages), so a lost response cannot skip a page. Close is owner-scoped; the second close returns `closed:true` idempotently; a stale token returns a typed error.
- `lookup_budget_exceeding_is_a_typed_error_not_truncation` sets `NONODB_AGGREGATE_MAX_DOCS=1` and asserts a `Query("... exceeds 1 documents")` error, never a shortened result.
- `sharded_cursor_shard_failure_returns_error_without_partial_rows` removes one shard environment and asserts the cursor returns an error rather than rows from the healthy shards; evidence log `data/coverage/query-partial-failure.log`.
- `join_foreign_collection_is_usable_before_and_after_other_reads` plus live `data/coverage/query-live-join.log` verify `count(foreign) → $lookup → count(foreign)` and `$lookup(foreign) → count(foreign)` in one daemon session (no restart). The join host opens foreign collections with the daemon-compatible LMDB flags via `ShardedCollection::open_shared`.
- Corpus limits: deep graph maxDepth, cycle cutoff, empty foreign, missing collection, SQL malformed/unsupported forms.

## Before/after real binaries

| feature | before `c6a184c` (`0b6383ae`) | after `302649d` (`7e70882e`) |
|---|---|---|
| $lookup equality | error `$lookup requires a collection-aware host` | ok |
| $unionWith | error `$unionWith requires a collection-aware host` | ok |
| $graphLookup | error `$graphLookup requires a collection-aware host` | ok |
| explain / explain_sql / SQL SELECT | ok (previous find/aggregate plan) | ok; plan now includes join/shards/targets |
| cursor resume token | absent / no resume | ok, second client resumes cursor_find + cursor_aggregate |

Artifacts: `data/coverage/query-before-after.json`, `data/coverage/query-before-after.log`, both binaries and hashes in `data/coverage/binaries/`.

## 100M smoke (restricted)

`data/coverage/sharded-query-100m-smoke.json`: 100,000,045 documents; a single targeted `_id` SQL read returned one row in 6.907 ms; `explain_sql` was targeted to shard 0 and estimates one requested document, not the collection count. Status `restricted`: this is a targeted smoke, not a cross-shard scan or a 100M/1M ratio. No 100M sidecar was used.

## Commits and traceability

- `60b8e3f` — sharded SQL explain routed through the execution planner.
- `278836d` — shared sharded aggregate/query host: `$lookup` hash build, `$unionWith` append, `$graphLookup` BFS, global explain; corpus and tests.
- `dcb09e2` — sharded cursor keyset paging and validated resume tokens.
- `7a5effc` — cursor blocking stages return `cursor_not_resumable`.
- `9df9477` / `e181fd0` — evidence corrections: matrix summary, limitations section, aggregate-cursor reconnect coverage.
- `d097ff3` — explain_lookup point-lookup plan, honest targeted estimates, cursor_expired mapping.
- `4333968` — replayable get_more per request token, idempotent close, complete plain-find explain fields.
- `302649d` — foreign join collections use daemon-compatible LMDB flags (usable before/after ordinary reads), targeted plans report `single-shard` merge.
- `e8647af` — idempotent-close test alignment.
- corrupt-shard cursor partial-failure test (std::fs::rename one shard env) verifies a typed error with no partial rows; final workspace tests green.
- `39e8aa7` — final measurement bundle for `d097ff3` (1M lanes, reconnect, 100M smoke, SHA256SUMS).

The three query stages share `ShardedAggregateHost` and the aggregate planner; their implementation is in the shared `278836d` commit rather than three artificial per-stage commits. Cursors and the cursor error taxonomy are separate (`dcb09e2`, `7a5effc`). This is disclosed rather than presented as a per-feature fix history.

## Limitations

- `$lookup` pipeline/let is declined: only equality (`localField`/`foreignField`/`as`) is guaranteed exact across shards. The declined form returns `invalid_query`, not a partial result.
- SQL v1 is deliberately closed: JOIN/UNION/CTE/subqueries and write SQL are outside this goal and return typed errors; they are not claimed as sharded parity.
- Cursor plans are resumable only for a leading `$match` plus document-local stages. Blocking stages return `cursor_not_resumable`; there is no durable cursor snapshot, so daemon restart/TTL yields typed `cursor_expired`; a removed/unknown cursor yields `cursor_not_found`.
- Scatter measurements have no ratio and no PASS label. `documents_examined` for those rows is a predicate upper bound/full-scan bound, explicitly marked `predicate_upper_bound` or `full_scan`; only targeted rows carry exact examined counts.
- The 100M check is a single targeted `_id` smoke, marked `restricted`; it is not a cross-shard 100M scan and is not compared with 1M.
- The shared query host/planner is one infrastructure commit (`278836d`); the three join stages are not split into artificial one-stage commits. Cursors and their error taxonomy are separate commits. This is a disclosed traceability limitation, not a claim of per-stage commit history.

## Verification

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace`
- `cargo test -p nonodb-core --test sharded_query_parity` (6 corpus tests)
- `python3 scripts/coverage/cursor_reconnect_test.py`
- `python3 scripts/coverage/query_before_after.py`
- `python3 scripts/coverage/measure_query_rows.py`
- `sha256sum -c data/coverage/SHA256SUMS` — 108/108 files OK
