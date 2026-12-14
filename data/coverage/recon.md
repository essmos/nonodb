# Coverage instrument — reconnaissance and extensions

## Existing implementation read before editing

| area | file / function | how it is used |
|---|---|---|
| Appendix-B oracle | `scripts/appendix_b_harness.py` (`Harness`, `supported_cases`, `unsupported_cases`) | Captured the raw single-vs-3-shard baseline at build `8bec0d2`; no product code changed for the capture. |
| Matrix source | `docs/appendix-b-matrix.json` (219 records) | Identity anchor for every row. It is never edited by this work. |
| API registry | `nonodb-daemon/src/protocol.rs` (`Request::op_name`) | Canonical API operation names, merged into matrix identities. |
| Sharded catalog | `nonodb-core/src/shard.rs` (`ShardCatalog`, `ShardedCollection::create/open`) | Read and extended only through the existing catalog/registration path. |
| Sharded guard registry | `nonodb-daemon/src/sharding.rs` (`unsupported_for_op`, `try_execute`) | Typed-error reasons and owners in `before/after`. |
| Fixture archive | `scripts/fixture_archive.py`, `nonodb-cli restore` | 100M write runs restore the frozen archive; no `cp -a` write path. |
| 1M source | `data/lookup-single-1m/lookup_bench` | Export is read-only; target fixture is written through the daemon API. |
| CLI backup/restore | `nonodb-cli backup`, `restore`, `compact`, `verify`, `branch` | Tier-C whole-system measurements. |

## Files and functions extended by this goal

- `scripts/coverage/freeze_golden.py` — freezes `data/golden/appendix-b-single.json` from the pre-change harness capture; `--verify` is read-only. It does not regenerate verdicts.
- `scripts/coverage/verify_golden.py` — reruns the live single-store harness against the frozen release daemon and compares every executed single-store golden-pass evidence digest (60 rows) plus the 17 parity single-result digests; drift fails the run.
- `scripts/appendix_b_harness.py` — extended only to record stable single/sharded result digests, typed HTTP bodies and Mongo wire messages; the single-vs-sharded assertions are the existing ones.
- `scripts/coverage/enumerate.py` — merges matrix, API, CLI, GUI, wire, SQL, Cypher and client documents by operation identity and enforces the two-way orphan guard.
- `scripts/coverage/matrix.py` — classifies every row from the frozen golden plus the live harness and computes per-surface coverage.
- `scripts/coverage/export_lookup_jsonl.py` — read-only export of the frozen 1M source.
- `scripts/coverage/build_comparable.py` — builds `data/comparable-1m` once through the daemon API; normalizes the final catalog to the legacy field set used by `data/shard-perf-write`, writes `manifest.json` with per-shard counts, field-by-field schema comparison, archive hash and shard hashes.
- `scripts/coverage/measure_wire.py` — measures the three MongoDB wire read commands on both sizes through the existing wire server.
- `scripts/coverage/measure_tier_a.py`, `combine_measurements.py` — 1M/100M tier-A reads, three runs, medians.
- `scripts/coverage/measure_tier_b.py`, `combine_tier_b.py` — named scaling-sensitive writes on disposable archive restores.
- `scripts/coverage/measure_tier_c.py` — whole-system CLI operations, once end to end.
- `scripts/coverage/cargo_sharded.py` — runs the existing workspace with `NONODB_TEST_SHARDED=1`; records the bootstrap/redirect catalog, its sha256, shard count and honest passed/failed-expected/failed-real counts from the per-test panic blocks.
- `nonodb-core/src/store.rs` — added the env-gated `sharded_test_bootstrap` and `sharded_test_redirect` called from the existing `Store::open`. The bootstrap creates the reference ten-shard catalog; the redirect makes each test root the first shard of its own ten-shard catalog, so tests execute on a shard environment rather than the original single `data.mdb`. Tests that assert the moved single-store path/file layout fail as failed-expected. The single-store path is unchanged when the env is unset.
- `scripts/coverage/report.py` — renders `data/coverage/report.md`.
- `nonodb-core/examples/register_sharded.rs` — restores the catalog/META registration after an archive restore; it calls the existing `Store::register_sharded`, not a second sharding implementation.
- `nonodb-core/examples/shard_import.rs` — added `SHARD_KEY` env selection so the existing importer can build the suffix-key fixture.
- `nonodb-core/src/shard.rs` test `catalog_v2_json_round_trips` — retains its ten-shard branch as a suite-level assertion; the global bootstrap is in `store.rs`.
- `nonodb-core/examples/shard_list_indexes.rs` — read-only inspector used to confirm both fixtures' index shape; it only opens the existing collection.

## Reused, not reimplemented

- Catalog creation/registration, shard routing, metadata guards, archive restore, backup, verify and compact all call the existing implementation listed above. The coverage code only enumerates, invokes, and records.

## 95% goal — SQL/Cypher repair group (commit after ad8f767)

- `nonodb-core/src/sql.rs`: `PreparedSql::execute_sharded`, `explain_sharded`, `execute_write_sharded`; `InsertSql::execute_sharded`, `UpdateSql::execute_sharded`, `DeleteSql::execute_sharded`, `shards_for_filter`.
- `nonodb-core/src/shard.rs`: public `ShardedCollection::collection`; `get_graph`, `set_graph`, `drop_graph`, `reindex_graph`, `graph_traverse`, `graph_shortest_path`, `graph_all_shortest_paths`, `graph_match`, `graph_algorithm`, `graph_neighbors`, `graph_cypher`, `fan_out_graph`, `merge_graph_values`.
- `nonodb-daemon/src/main.rs`: sharded SQL/EXPLAIN branch before the single-store reader; early `sharding::try_execute` for sharded requests.
- `nonodb-daemon/src/sharding.rs`: SQL/explain and read-graph operations removed from the P0 unsupported matrix; graph reads and set/drop/reindex wired through `try_execute`.
- `nonodb-core/src/collection.rs`: self-graph definitions (nodes and edges in one collection) are accepted.
- `scripts/appendix_b_harness.py`: real SQL SELECT/EXPLAIN/write probes and Cypher + seven GDS probes on the sharded collection; no `sharding_capability` expected-error for these rows.

## Search repair group

- `nonodb-core/src/shard.rs`: text/fuzzy/vector create/drop/list fan-out, BM25/fuzzy/vector top-K merge, unified `search_all` RRF merge, hybrid vector+graph merge and limit, reindex fan-out.
- `nonodb-daemon/src/sharding.rs`: search/index/reindex requests routed through sharded collections; removed from typed-unsupported matrix.
- `scripts/appendix_b_harness.py`: standard-vs-sharded text, fuzzy, vector, `search_all`, hybrid and index lifecycle parity, including drop/recreate/reindex.

## Graph repair group

- `nonodb-daemon/src/analytics.rs`: background graph jobs detect a sharded catalog and run `ShardedCollection::graph_algorithm`; status/result/cancel/export use the existing job registry.
- `nonodb-daemon/src/sharding.rs`: graph read/job operations removed from the typed-unsupported matrix (only rebuild status/cancel remain).
- `scripts/appendix_b_harness.py`: real `get_graph`, `traverse`, `shortest_path`, `all_shortest_paths`, `graph_match`, `graph_algorithm`, `neighbors`, `set/drop/reindex_graph`, and start/status/result/cancel/export job probes.

## Streams, admin, wire and suite evidence

- Streams/subscriptions/webhooks/events are global store metadata and are accepted for sharded logical collections; consumer-group lifecycle is exercised on a standard stream collection.
- Admin HTTP guard removed; backup job/keygen/import/browse/restore preflight+restore execute end to end on a native backup (sharded catalogs are excluded from that small restore fixture).
- Wire matcher now permits metadata/create/drop/dbStats/collStats and executes sharded find/insert/aggregate/createIndexes through the sharded collection; other data commands stay guarded.
- `scripts/coverage/run_suites.py` executes the lightweight suites and verifies release logs/gates; all 36 suite/threshold rows carry real evidence.
- `scripts/coverage/matrix.py` counts a pass only for `parity`, `measured` (including measured suite/log evidence) or `single_executed_sharded_guard`; expected-error modes remain backlog.
