# T51 — sharded coverage matrix

Final audit for the sharded feature waves **T38d, T40, T41, T43, T44, T45,
T46, T49 and T50**, on branch `wip/t35-typed-partials`. T51 was written at
`cb3f708`; **T51b** reconciles the matrix at `ad4e4dc` against the committed
T44b and T50b work (see “T51b reconciliation” below).

Scope is the supported sharded surface delivered or changed by those waves. It
is **not** a standard-profile comparison and it makes **no 100M claim**.
`data/shard-perf-write` was not read or measured.

Status meaning:

| Status | Meaning |
|---|---|
| `PASS` | A committed automated test or a committed measurement artifact verifies the row. |
| `EXPECTED_ERROR` | A committed test verifies the typed rejection/limit; the operation is deliberately unsupported or bounded. |
| `NOT_RUN` | The implementation exists, but no committed automated test or measurement verifies it; no PASS is claimed. |
| `DEFERRED` | Explicitly out of scope for this wave, with an owner, a number and a reason. |
| `FAIL` | A committed test or measurement contradicts the claim. |

T51 did not execute cargo build/test because the task forbids it. `PASS` therefore
means "verified by the committed test/artifact named in the row at the wave
commit", not "re-run by T51". The only executed full-workspace logs predate
T40; no post-T50 workspace log exists in the repository.

T52 later closed seven of the nine `NOT_RUN` rows with committed,
locally-executed tests. Those rows now name the T52 test and commit; the
re-run evidence is [t52-coverage-report.md](t52-coverage-report.md). S30 and
S31 remain `NOT_RUN` because they need a 1M graph/vector fixture that does not
exist under the current constraints.

### T51b reconciliation (at `ad4e4dc`)

T51 was written before T44b and T50b landed, so four rows still carried the old
`DEFERRED` status. T51b re-read the committed code and tests and moved them:

| id | was | now | reason |
|---|---|---|---|
| R09 | DEFERRED | PASS | T44b `Store::sync_sharded_registry` reconciles the daemon `META_DB` registry from `catalog.json`; tests `shard_registry_sync.rs` (4 tests), `nonodb-cli/tests/shard_registry.rs`, daemon `databases` startup tests; `2693f38`. |
| P21 | DEFERRED | PASS | T50b per-shard ACK/min-ack plan and apply; `shard_replication.rs::shard_prune_consumes_per_shard_acks_and_covers_shard_logs`; `shard_prune_requires_acks_without_pruning_on_missing_ack`; `7ed7ba5`. |
| P23 | DEFERRED | PASS | T50b file-level bootstrap resume via `.bootstrap-progress`; `shard_replication.rs::interrupted_shard_bootstrap_resumes_completed_files`; `7ed7ba5`. |
| P22 | DEFERRED | NOT_RUN | Daemon `/v1/replication/prune` now plans and applies shard prune (`00a3376`), but no end-to-end daemon HTTP prune test is committed. Core plan/apply tests do not verify the auth/HTTP path, so no PASS. |

P24 and P25 stay `DEFERRED`; they are genuinely unimplemented (0 browser E2E
runs, 0 index directories re-checked). The seven T52 rows (W12, R08, X03, X10,
P18, P20, O06) were already `PASS` here and are unchanged.

## T38d — sharded search

| id | feature | status | evidence | owner | notes |
|---|---|---|---|---|---|
| S01 | create text index | PASS | `shard_search.rs::sharded_search_index_crud_and_reindex`; `39b3e9e` | T38d | Per shard. |
| S02 | drop text index | PASS | `shard_search.rs::sharded_search_index_crud_and_reindex`; `39b3e9e` | T38d | Per shard. |
| S03 | list text indexes | PASS | `shard_search.rs::sharded_search_index_crud_and_reindex`; `39b3e9e` | T38d | Union over shards. |
| S04 | create fuzzy index | PASS | `shard_search.rs::sharded_search_index_crud_and_reindex`; `39b3e9e` | T38d | Per shard. |
| S05 | drop fuzzy index | PASS | `shard_search.rs::sharded_search_index_crud_and_reindex`; `39b3e9e` | T38d | Per shard. |
| S06 | list fuzzy indexes | PASS | `shard_search.rs::sharded_search_index_crud_and_reindex`; `39b3e9e` | T38d | Union over shards. |
| S07 | create vector index | PASS | `shard_search.rs::sharded_search_index_crud_and_reindex`; `39b3e9e` | T38d | Per shard. |
| S08 | drop vector index | PASS | `shard_search.rs::sharded_search_index_crud_and_reindex`; `39b3e9e` | T38d | Per shard. |
| S09 | list vector indexes | PASS | `shard_search.rs::sharded_search_index_crud_and_reindex`; `39b3e9e` | T38d | Union over shards. |
| S10 | search index status | PASS | `shard_search.rs::sharded_search_index_crud_and_reindex`; `t38d-sharded-search-evidence.json` | T38d | 10/10 shards, text+fuzzy, vector 0 on frozen 1M. |
| S11 | reindex | PASS | `shard_search.rs::sharded_search_index_crud_and_reindex`; `6a27dc0` | T38d/T41 | Per-shard serial reindex. |
| S12 | resumable reindex with per-shard progress | PASS | `shard_reindex_resume.rs::sharded_reindex_resumes_after_restart_with_per_shard_progress`; `t38d-reindex-resume-1m.json` | T38d/T41 | 1M: stopped after 3/10, resumed 7, 30 indexes. |
| S13 | search | PASS | `shard_search.rs::sharded_search_matches_local_ids_and_is_deterministic` | T38d | Global merge, deterministic `_id` tie-break. |
| S14 | search_all | PASS | same test | T38d | Dedup and candidate count. |
| S15 | fuzzy | PASS | same test | T38d | Matches local reference ids. |
| S16 | vector_search | PASS | same test | T38d | TopK 4, deterministic tie-break. |
| S17 | hybrid_search | PASS | `shard_search.rs::sharded_hybrid_search_merges_and_deduplicates` | T38d | 3-shard graph, 12 nodes merged, limit 10. |
| S18 | `$search` aggregation stage | PASS | `shard_search.rs::sharded_search_aggregation_stage_is_explicit` | T38d | 3 matched rows. |
| S19 | `$searchMeta` exact count | PASS | `shard_search.rs::sharded_search_meta_counts_every_match_exactly`; `t38d-sharded-search-evidence.json` | T38d | 2,400 functional; 1,000,000 exact on 1M, `capped=false`. |
| S20 | `$searchMeta` facets | PASS | `shard_search.rs::sharded_search_meta_counts_every_match_exactly`; `t38d-sharded-search-evidence.json` | T38d | status 2 buckets and tenant 1,000 buckets sum to 1,000,000. |
| S21 | `$vectorSearch` stage | PASS | `shard_search.rs::sharded_search_meta_and_vector_stage_are_global` | T38d | Global limit 4, ids c,d,a,b. |
| S22 | replayable shallow pagination | PASS | `shard_search.rs::sharded_search_page_replay_is_stable_and_lossless` | T38d | 2 pages, 3 rows, no loss or duplicate. |
| S23 | deep pagination | PASS | `shard_search.rs::sharded_search_deep_pagination_replays_without_truncation`; `t38d-sharded-search-evidence.json` | T38d | 2,500 functional rows paged at 400; 1M skip=50,000 limit=10 replays identically. |
| S24 | page beyond `MAX_SEARCH_PAGE` | EXPECTED_ERROR | `t38d-sharded-search-evidence.json::deep_page_budget` | T38d | skip 999,990 + limit 10 > 100,000 row budget; typed page-budget error, no short page. |
| S25 | filtered search | PASS | `shard_search.rs::sharded_search_filters_empty_and_missing_indexes_are_typed` | T38d | `_id=a` returns 1 row. |
| S26 | empty text index | PASS | same test | T38d | 0 rows, typed empty result. |
| S27 | missing text/fuzzy/vector index | EXPECTED_ERROR | `shard_search.rs::sharded_empty_or_missing_index_is_typed`; same test | T38d | Typed index error, never silent empty. |
| S28 | partial shard failure names the shard | EXPECTED_ERROR | `shard_search.rs::sharded_search_partial_shard_failure_names_the_shard` | T38d | Shard 1 index dropped; error names shard 1 and keeps reason. |
| S29 | 1M sharded search measurement | PASS | `t38-search-measurements.json`; `t38d-sharded-search-evidence.json` | T38d | 1M docs: meta 11,529.6 ms, exact 1,000,000; deep page 9,945.1 ms. |
| S30 | hybrid search 1M measurement | NOT_RUN | `t38d-sharded-search-evidence.json::hybrid_decision` | T38d | 0 hybrid queries on 1M; frozen fixture has no graph definition. |
| S31 | vector measurement on frozen 1M | NOT_RUN | `t38d-sharded-search-evidence.json::vector_decision` | T38d | 0 vector fields, 0 vector indexes, 0 measured vector queries. |

## T40 — bounded streaming aggregation

| id | feature | status | evidence | owner | notes |
|---|---|---|---|---|---|
| A01 | document-local stages (`$match`, `$project`, `$sort`, `$skip`, `$limit`, `$addFields`) | PASS | `shard_aggregate_stream.rs::sharded_stream_matches_local_for_all_blocking_stages`; `e1cc7d7` | T40 | Matches local reference. |
| A02 | `$group` across shards | PASS | `shard.rs::sharded_aggregation_merges_groups_across_shards`; `e1cc7d7` | T40 | Merge partials, global id order. |
| A03 | all 13 group accumulators | PASS | `shard.rs::sharded_all_group_accumulators_match_local_reference`; `shard.rs::sharded_native_sidecar_all_thirteen_match_local_reference` | T40 | Functional parity, small/1M-scale, not 100M. |
| A04 | order-sensitive accumulators | PASS | `shard.rs::sharded_order_sensitive_accumulators_are_repeatable_across_shard_boundaries`; `shard.rs::sharded_native_sidecar_first_last_exact_above_one_page` | T40 | Deterministic across shard boundaries and above one page. |
| A05 | `$facet` | PASS | `shard_aggregate_stream.rs::sharded_facet_branches_do_not_double_count_or_truncate` | T40 | 3,500 rows; branches do not double count or truncate. |
| A06 | `$bucket` | PASS | `shard_aggregate_stream.rs::sharded_stream_matches_local_for_all_blocking_stages` | T40 | Matches local reference. |
| A07 | `$bucketAuto` | PASS | `shard_aggregate_stream.rs::sharded_bucket_auto_and_window_are_exact_when_spilling` | T40 | Exact on disk-backed external sort. |
| A08 | `$sample` | PASS | `shard_aggregate_stream.rs::sharded_sample_is_seeded_and_distinct` | T40 | Seeded, 43 distinct rows, byte-identical replay. |
| A09 | `$unwind` | PASS | `shard_aggregate_stream.rs::sharded_stream_matches_local_for_all_blocking_stages` | T40 | Includes `includeArrayIndex` case. |
| A10 | `$setWindowFields` | PASS | `shard_aggregate_stream.rs::sharded_stream_matches_local_for_all_blocking_stages`; `sharded_bucket_auto_and_window_are_exact_when_spilling` | T40 | Rank, shift, running sum. |
| A11 | `$sortByCount` | PASS | `shard_aggregate_stream.rs::sharded_stream_matches_local_for_all_blocking_stages` | T40 | Matches local reference. |
| A12 | `$lookup` equality | PASS | `shard.rs::sharded_lookup_equality_matches_local_across_shards`; `sharded_query_parity.rs::lookup_corpus_matches_local_reference` | T40 | Includes null/missing/duplicates/arrays in later test. |
| A13 | `$unionWith` | PASS | `shard.rs::sharded_unionwith_appends_without_dedup`; `sharded_query_parity.rs::union_corpus_appends_many_collections_and_preserves_duplicates` | T40 | Append, preserve duplicates. |
| A14 | `$graphLookup` | PASS | `shard.rs::sharded_graphlookup_bfs_cycle_depth_and_limit`; `sharded_query_parity.rs::graph_corpus_cycles_depth_restriction_and_deep_chain` | T40 | BFS, cycles, depth restriction. |
| A15 | `$out` | PASS | `shard.rs::sharded_out_and_merge_are_idempotent_and_roll_back_on_failure`; `sharded_out_restores_stale_rows_when_deletion_phase_fails` | T40 | Idempotent, rollback on failure. |
| A16 | `$merge` | PASS | `shard.rs::sharded_out_and_merge_are_idempotent_and_roll_back_on_failure`; `sharded_merge_restores_modified_rows_when_later_row_fails` | T40 | Idempotent, restores modified rows. |
| A17 | bounded streaming, no full materialization | PASS | `shard_aggregate_stream.rs::sharded_stream_does_not_materialize_all_docs` | T40 | Materialized counter stays 0, fallback stays 0. |
| A18 | blocking stages under a low find budget | PASS | `shard_aggregate_stream.rs::sharded_stream_blocking_stages_survive_low_find_budget` | T40 | `NONODB_FIND_MAX_DOCS=5`, still exact. |
| A19 | filtered `$group` without `NONODB_AGGREGATE_ALLOW_SCAN` | PASS | `shard.rs::sharded_filtered_group_matches_local_without_allow_scan`; `sharded_project_before_group_matches_local_without_allow_scan` | T40 | No silent full scan. |
| A20 | window partition over budget | EXPECTED_ERROR | `shard_aggregate_stream.rs::sharded_window_over_budget_partition_is_a_typed_resource_error` | T40 | Typed `ResourceExhausted`, no silent scan. |
| A21 | T42 heavy accumulators at 100M | DEFERRED | `docs/roadmap.md` (§Status: residual limits) | T42 | Implemented/tested at small and 1M scale only; 100M memory proof is outside the no-100M constraint. Number: 100,000,000 documents; 0 measured. |

## T41 — index integrity and global uniqueness

| id | feature | status | evidence | owner | notes |
|---|---|---|---|---|---|
| I01 | secondary index create fan-out | PASS | `shard.rs::sharded_secondary_index_fanout_and_sorted_find`; `shard_index_integrity.rs::sharded_secondary_index_create_partial_failure_rolls_back_catalog_and_disk`; `97b2fc7` | T41 | Catalog and disk rollback on partial failure. |
| I02 | secondary index drop fan-out | PASS | `shard_index_integrity.rs::sharded_secondary_index_drop_partial_failure_names_shard_and_is_retryable` | T41 | Retryable typed partial. |
| I03 | list indexes | PASS | `shard.rs::sharded_secondary_index_fanout_and_sorted_find`; daemon `sharded_aggregate_and_indexes_are_user_facing` | T41 | User-facing list. |
| I04 | `_id` uniqueness per shard | PASS | `shard.rs::sharded_duplicate_and_multi_writes_are_applied`; `shard_write_atomicity.rs` single-shard duplicate case | T41 | Duplicate aborts the shard-local transaction. |
| I05 | unique index outside `_id` | EXPECTED_ERROR | `shard_index_integrity.rs::sharded_unique_index_outside_id_is_rejected_by_core`; daemon `sharded_unique_index_outside_id_is_rejected_on_every_surface` | T41 | Global uniqueness is explicitly rejected, not faked. |
| I06 | search index create partial failure | PASS | `shard_index_integrity.rs::sharded_search_index_create_partial_failure_names_shard_and_rolls_back` | T41 | Names shard, rolls back. |
| I07 | search index drop partial failure | PASS | `shard_index_integrity.rs::sharded_search_index_drop_partial_failure_names_shard_and_is_retryable` | T41 | Names shard, retryable. |
| I08 | search index create rollback preserves pre-existing index | PASS | `shard_index_integrity.rs::sharded_search_index_create_rollback_never_drops_a_preexisting_index` | T41 | No destructive rollback. |
| I09 | search index create through definition rolls back | PASS | `shard_index_integrity.rs::sharded_search_index_create_through_definition_rolls_back` | T41 | Definition path also rolls back. |
| I10 | reindex after a real shard error | PASS | `shard_reindex_resume.rs::sharded_reindex_resumes_after_a_real_shard_error`; `sharded_reindex_progress_reports_per_shard_and_per_index`; `66ccaed` | T41 | Per-shard/per-index progress. |
| I11 | stale reindex marker rejected | PASS | `shard_reindex_resume.rs::sharded_reindex_rejects_stale_marker`; `sharded_reindex_resumes_after_reopen` | T41 | Catalog identity checked. |

## T43 — sharded write atomicity and idempotency

| id | feature | status | evidence | owner | notes |
|---|---|---|---|---|---|
| W01 | insert | PASS | `shard.rs::sharded_point_ops_and_scatter_find`; `shard.rs::sharded_insert_assigns_ids_like_the_single_collection_path` | T43 | Deterministic routing. |
| W02 | insert_many partial commit | PASS | `shard_write_atomicity.rs::sharded_writes_are_honest_and_retry_idempotent`; daemon `sharded_insert_many_partial_commit_is_a_typed_error_not_success` | T43 | Typed `partial_commit`, never plain `ok`. |
| W03 | insert_many retry with same `request_id` | PASS | `shard_write_atomicity.rs::sharded_writes_are_honest_and_retry_idempotent` | T43 | Retries before/after commit without duplicates. |
| W04 | insert_many without `request_id` | PASS | same test | T43 | `retry_safe=false`; partial write is not reported as success. |
| W05 | multi-shard update partial commit | PASS | same test | T43 | Typed `partial_commit` with `retry_safe=false`. |
| W06 | exact-`_id` update/delete | PASS | `shard.rs::sharded_point_ops_and_scatter_find`; `shard.rs::sharded_duplicate_and_multi_writes_are_applied` | T43 | Point operations stay shard-local. |
| W07 | guarded `write_batch` | EXPECTED_ERROR | daemon `p0_unsupported_matrix_has_one_assertion_per_group`; `sharding.rs` unsupported preflight | T43 | Cross-shard atomicity not wired; typed `unsupported_operation`. |
| W08 | find_and_modify | PASS | `shard.rs::sharded_find_and_modify_is_shard_atomic_and_upserts` | T43 | Shard-atomic, upsert supported. |
| W09 | interrupted batch resumes after reopen | PASS | `shard.rs::sharded_interrupted_batch_can_resume_after_reopen` | T43 | No duplicate completion. |
| W10 | single-shard batch remains all-or-nothing | PASS | `shard_write_atomicity.rs::sharded_writes_are_honest_and_retry_idempotent` final case | T43 | Duplicate rolls the shard batch back completely. |
| W11 | Mongo wire sharding error mapping | PASS | `mongo_wire.rs::sharding_error_codes_have_explicit_mongo_mappings`; `1f3e5da` | T43 | `PartialCommit`, `BadValue`, `HostUnreachable` etc. are explicit. |
| W12 | Mongo sharded insert `request_id` | PASS | `mongo_sharded_insert_retry.rs::mongo_sharded_insert_retry_with_request_id_is_idempotent_over_the_wire`; `mongo_sharded_insert_rejects_an_invalid_request_id`; `f78feea` | T43 | OP_MSG wire retry with `request_id` and `requestId` stays at 2 rows; without an id the same payload inserts 4. Invalid id is a typed `BadValue`. |
| W13 | unsupported-operation matrix per group | EXPECTED_ERROR | daemon `p0_unsupported_matrix_has_one_assertion_per_group` | T43 | `batch`, `write_batch`, `watch`, graph, streams and similar return typed errors. |
| W14 | `batch` read on a sharded collection | EXPECTED_ERROR | daemon `p0_unsupported_matrix_has_one_assertion_per_group`; `sharding.rs` preflight | T43 | Single read transaction cannot span shards. |

## T44 — add shard, resume and rollback

| id | feature | status | evidence | owner | notes |
|---|---|---|---|---|---|
| R01 | add shard moves only the new route | PASS | `shard.rs::sharded_add_shard_moves_only_the_new_route_and_loses_nothing`; `416afd9` | T44 | Routing-step tree; no whole-collection copy. |
| R02 | add shard boundary ids | PASS | `shard.rs::sharded_add_shard_handles_boundary_ids_exactly` | T44 | Exact modulo-boundary coverage. |
| R03 | resume after copy/delete interruption | PASS | `shard.rs::sharded_add_shard_resumes_after_copy_and_delete_interruptions` | T44 | Durable `migration` phases. |
| R04 | rollback completed add | PASS | `shard.rs::sharded_add_shard_rolls_back_to_the_previous_topology` | T44 | Restores routing epoch and removes shard. |
| R05 | rollback interrupted copy | PASS | `shard.rs::sharded_rollback_finishes_an_interrupted_copy` | T44 | Rollback is allowed in-flight. |
| R06 | suffix routing rejected | EXPECTED_ERROR | `shard.rs::sharded_add_shard_rejects_suffix_routing_with_a_typed_error` | T44 | Typed `unsupported_operation`. |
| R07 | catalog lock blocks a second writer | PASS | `shard.rs::catalog_lock_blocks_a_second_writer_and_recovery_finishes_building` | T44 | Single-writer CLI path. |
| R08 | CLI `shard-add`, `shard-resume`, `shard-rollback` | PASS | `nonodb-cli/tests/shard_registry.rs::cli_shard_add_then_daemon_sync_converges_registry`; `cli_shard_rollback_then_daemon_sync_converges_registry`; `cli_shard_resume_then_daemon_sync_converges_registry`; `cli_shard_commands_print_human_reports_and_fail_closed`; `2693f38`, `56c1c37` | T44/T52 | Real binary invocations: `--json` and human output, interrupted add resumed, rollback, and a typed `no interrupted reshard` failure. |
| R09 | daemon META-DB registry after offline reshard | PASS | `nonodb-core/tests/shard_registry_sync.rs::offline_reshard_then_sync_converges_registry_and_keeps_routing`; `::registry_sync_is_idempotent_across_restart`; `::registry_sync_tracks_rollback_to_the_previous_topology`; `::registry_ahead_of_catalog_is_a_typed_mismatch`; `nonodb-cli/tests/shard_registry.rs`; daemon `databases` startup tests; `2693f38` | T44b | `Store::sync_sharded_registry` reconciles the `META_DB` copy (catalog version, routing epoch, shard list) from `catalog.json` on database open; idempotent, skips unregistered catalogs, fails closed with typed `registry_mismatch`. |

## T45 — backup, restore and repair

| id | feature | status | evidence | owner | notes |
|---|---|---|---|---|---|
| B01 | backup mixed root hashes every shard | PASS | `backup_root.rs::backup_walks_mixed_root_with_readers_and_hashes_every_shard`; `e941265` | T45 | 10 shards, per-shard documents and SHA-256. |
| B02 | backup records failed entries | PASS | `backup_root.rs::records_failed_entries_instead_of_hardcoding_zero` | T45 | Missing shard reported, not zero. |
| B03 | backup while daemon serves reads | PASS | `backup_root.rs::backup_while_real_daemon_serves_reads` | T45 | Live backup, 10 shards. |
| B04 | manifest binds one catalog version and shard set | PASS | `backup_root.rs` catalog assertions; `restore_root.rs::restore_rejects_mismatched_catalog_version_and_shard_set` | T45 | `catalog_version` and `catalog.sha256` recorded. |
| B05 | restore whole root all-or-nothing | PASS | `restore_root.rs::restores_whole_root_all_or_nothing`; `0a2437f` | T45 | Target fingerprint restored; failures leave target untouched. |
| B06 | restore rejects catalog version mismatch | EXPECTED_ERROR | `restore_root.rs::restore_rejects_mismatched_catalog_version_and_shard_set` | T45 | Typed `catalog_mismatch`, field=version. |
| B07 | restore rejects shard-set mismatch | EXPECTED_ERROR | same test | T45 | Typed `shard_set_mismatch`, field=shards. |
| B08 | restore recovers interrupted staging | PASS | `restore_root.rs::restore_cleans_and_recovers_interrupted_staging` | T45 | Stale staging removed, image restored. |
| B09 | layout reports missing and extra shards | PASS | `shard_repair.rs::layout_reports_missing_and_extra_shards_without_changing_files`; `558d11c` | T45 | Read-only inspection. |
| B10 | repair refuses extra shards and clears recoverable state | PASS | `shard_repair.rs::repair_refuses_extra_shards_then_clears_recoverable_catalog_state` | T45 | Fail-closed. |
| B11 | seal/compact/purge fail closed on a missing shard | EXPECTED_ERROR | `shard_repair.rs::compact_seal_and_purge_refuse_a_missing_shard_and_preserve_sidecars` | T45 | No sidecar loss, typed refusal. |
| B12 | failed shard state is typed | EXPECTED_ERROR | `shard_repair.rs::failed_shard_state_is_reported_as_a_typed_error` | T45 | No silent fallback. |

## T46 — observability

| id | feature | status | evidence | owner | notes |
|---|---|---|---|---|---|
| O01 | per-shard observation and request counters | PASS | daemon `sharded_observability_counts_are_per_logical_collection_and_shard`; `8f940d9` | T46 | Counters keyed by logical collection and physical shard. |
| O02 | metrics keyed by database, collection and shard | PASS | `metrics.rs::shard_metrics_are_keyed_by_database_collection_and_shard`; `dc5b76b` | T46 | No process-global operation-name collision. |
| O03 | Prometheus shard series | PASS | `metrics.rs::shard_metrics_are_keyed_by_database_collection_and_shard`; `docs/monitoring.md` | T46 | `nonodb_shard_*` series. |
| O04 | `explain` sharding metadata | PASS | `shard.rs::sharded_explain_reports_join_side_pushdown_and_limits`; `docs/sharding-backend-contract.md` §10 | T46 | Stable `sharding_metadata` block. |
| O05 | `explain_lookup` join push-down | PASS | same explain test; `shard.rs::sharded_explain_reports_join_side_pushdown_and_limits` | T46 | Join side and limits reported. |
| O06 | slow-query threshold and guards | PASS | `shard.rs::slow_query_threshold_counts_boundary_requests_and_guards_overflow`; `shard.rs::slow_query_default_is_100_ms_and_env_override_is_parsed`; `be84f27`; daemon `sharded_observability_counts_are_per_logical_collection_and_shard` (guards block) | T46/T52 | Boundary (`>=`) is slow, errors counted separately, untouched shards keep zero rows, threshold multiply saturates, default 100 ms and `NONODB_SHARD_SLOW_MS` override/fallback parsed. `guards` memory block already asserted by the daemon metrics test. |

## T49 — TTL, time-series retention, seal and compact

| id | feature | status | evidence | owner | notes |
|---|---|---|---|---|---|
| X01 | TTL sweep every shard and idempotent | PASS | `shard_ttl_compaction.rs::ttl_sweeps_every_shard_and_is_idempotent`; `079ed0f` | T49 | Per-shard transaction. |
| X02 | TTL sweep typed partial and retry | PASS | `shard_ttl_compaction.rs::ttl_sweep_reports_a_typed_partial_and_can_be_retried` | T49 | Typed partial, retry finishes. |
| X03 | maintenance worker sweeps sharded TTL | PASS | `maintenance.rs::scheduled_sharded_ttl_sweep_expires_every_shard_through_the_worker`; `5ab09b1` | T49/T52 | Registers a real sharded collection, runs the worker's `sweep_sharded_ttl`, asserts one expiry per shard, TTL metrics, idempotent second pass. |
| X04 | time-series retention per shard and idempotent | PASS | `shard_ttl_compaction.rs::timeseries_retention_is_per_shard_and_idempotent`; `ab19215` | T49 | One write transaction per shard. |
| X05 | seal round-trip preserves data, indexes, sidecars, catalog | PASS | `shard_ttl_compaction.rs::seal_and_compact_round_trip_preserves_indexes_sidecars_and_catalog` | T49 | Catalog identity preserved. |
| X06 | compact round-trip | PASS | same test | T49 | Point reads and `by_v` index survive. |
| X07 | interrupted compaction rolls back | PASS | `shard_ttl_compaction.rs::interrupted_compaction_rolls_back_without_losing_data_or_catalog_state` | T49 | Data, index and catalog preserved. |
| X08 | compact typed partial leaves catalog version alone | PASS | `shard_ttl_compaction.rs::compact_reports_a_typed_partial_and_leaves_the_catalog_version_alone` | T49 | Typed partial; catalog version unchanged. |
| X09 | missing shard refuses sweep/seal/compact | EXPECTED_ERROR | `shard_ttl_compaction.rs::missing_shard_refuses_sweep_seal_and_compact` | T49 | Fail closed, no partial maintenance. |
| X10 | TTL deletes captured by the replication log | PASS | `shard_replication.rs::ttl_sweep_deletes_are_replicated_to_the_replica`; `be84f27` | T49/T52 | Sweep under the primary origin appends one delete txn per shard; incremental sync drops both expired rows on the replica and keeps the live row. |

## T50 — sharded replication and GUI

| id | feature | status | evidence | owner | notes |
|---|---|---|---|---|---|
| P01 | typed sharded catalog and log replication contracts | PASS | `shard_replication.rs::full_sync_copies_catalog_topology_and_data`; `fdf1123` | T50 | Additive contract, typed errors. |
| P02 | full sync copies catalog topology and data | PASS | `shard_replication.rs::full_sync_copies_catalog_topology_and_data` | T50 | Per-shard environments. |
| P03 | incremental sync idempotent and reconnect-safe | PASS | `shard_replication.rs::incremental_sync_is_idempotent_and_reconnect_safe` | T50 | Replay at/below cursor is a no-op. |
| P04 | interrupted shard bootstrap redone on reconnect | PASS | `shard_replication.rs::interrupted_shard_bootstrap_is_redone_on_reconnect`; `7dacd88` | T50 | Incomplete marker forces redo. |
| P05 | catalog ahead/mismatch typed errors | EXPECTED_ERROR | `shard_replication.rs::catalog_ahead_and_topology_mismatch_are_typed_errors` | T50 | `catalog_ahead`, `catalog_mismatch`. |
| P06 | partial apply reported | EXPECTED_ERROR | `shard_replication.rs::partial_apply_is_reported_instead_of_silent_success` | T50 | Typed `partial_apply` carries the report. |
| P07 | per-shard status and health | PASS | `shard_replication.rs::status_and_health_show_missing_shards_and_index_status` | T50 | Missing shard is `missing`, not lag 0. |
| P08 | catalog discovery reports routing epoch/version | PASS | `shard_replication.rs::catalog_discovery_reports_routing_epoch_and_version` | T50 | Catalog identity visible. |
| P09 | sync error display and JSON keep the code | PASS | `shard_replication.rs::sync_error_display_and_json_keep_the_code` | T50 | No generic error. |
| P10 | discovers per-shard local sequences | PASS | `shard_replication.rs::discovers_per_shard_local_sequences` | T50 | Core unit test. |
| P11 | resumes from last applied sequence per shard | PASS | `shard_replication.rs::apply_resumes_from_last_applied_seq_per_shard` | T50 | Core unit test. |
| P12 | lag math reports max and watermark | PASS | `shard_replication.rs::lag_math_reports_max_and_watermark` | T50 | Core unit test. |
| P13 | promotion refuses a lagging shard and requires fencing | PASS | `shard_replication.rs::promotion_refuses_lagging_shard_and_requires_fencing` | T50 | Core unit test. |
| P14 | promotion bumps epoch and fences when caught up | PASS | `shard_replication.rs::promotion_bumps_epoch_and_fences_when_caught_up` | T50 | Core unit test. |
| P15 | prune watermark is min applied and never above it | PASS | `shard_replication.rs::prune_watermark_is_min_applied_and_never_above_it` | T50 | Core per-shard prune function. |
| P16 | hard resync removes stale shard directories | PASS | `shard_replication.rs::hard_resync_removes_stale_shard_directories` | T50 | No fabricated empty shard. |
| P17 | full root copy includes catalog lock and sidecars | PASS | `shard_replication.rs::full_root_copy_includes_catalog_lock_and_sidecars` | T50 | Bootstrap complete. |
| P18 | daemon shard HTTP endpoints | PASS | `nonodb-daemon/tests/shard_replication_http.rs::shard_http_endpoints_serve_catalog_changes_snapshots_and_sidecars`; `cf8ec19` | T50/T52 | Real daemon over the Unix socket: `/shards`, per-shard `/changes`, `/catalog`, `/snapshot` (opened as LMDB and counted), `/sidecars`, `/sidecar`; typed `unknown_shard`, `invalid_path`, `sidecar_not_found`. |
| P19 | GUI sharded replication status parser/render | PASS | `gui/tests/replicationStatus.test.ts`; `ae7c731`; T52 re-ran `npm test` (3/3) | T50/T52 | Parser/contract test only, not browser E2E. |
| P20 | daemon promotion/auto-failover gate on shard catch-up | PASS | `shard_replication_http.rs::promotion_gate_refuses_a_missing_shard_and_force_bypasses_it`; `promotion_gate_allows_a_caught_up_replica_without_force`; `cf8ec19` | T50/T52 | Daemon `/v1/replication/promote`: missing shard returns typed `sharded_not_caught_up` and keeps `replica`; `force` promotes; a caught-up replica promotes without `force` and bumps epoch. |
| P21 | per-shard ACK/min-ack propagation into primary safe pruning | PASS | `shard_replication.rs::shard_prune_consumes_per_shard_acks_and_covers_shard_logs`; `::shard_prune_requires_acks_without_pruning_on_missing_ack`; `7ed7ba5` | T50b | Replicas ACK each shard (`shard` field); the watermark is the per-shard minimum ACK, capped by `through`; a missing ACK fails with typed `no_replica_acks` and prunes nothing. |
| P22 | daemon per-shard prune endpoint | NOT_RUN | `replication_api.rs::prune`; `docs/roadmap.md` (§Status: residual limits) | T50b | The daemon now plans/applies shard prune and consumes per-shard ACKs (`00a3376`), but no committed end-to-end daemon HTTP prune test verifies auth/HTTP behaviour. Core plan/apply is tested. Number: 0 daemon-level prune tests. |
| P23 | shard bootstrap file-resume | PASS | `shard_replication.rs::interrupted_shard_bootstrap_resumes_completed_files`; `7ed7ba5` | T50b | `.bootstrap-progress` journal records the source head and completed files, so the next attempt skips copied sidecars instead of recopying; a changed head still forces a clean restart. |
| P24 | GUI browser E2E for sharded replication | DEFERRED | `docs/roadmap.md` (§Status: residual limits) | T50/T13 | Parser/contract-tested only. Number: 0 browser E2E runs. |
| P25 | `sharded_status` index presence from filesystem | DEFERRED | `docs/roadmap.md` (§Status: residual limits) | T50/T13 | Index presence comes from catalog metadata, not a filesystem re-check. Number: 0 shard index dirs re-checked. |

## Deferred scale items

| id | feature | status | evidence | owner | notes |
|---|---|---|---|---|---|
| D01 | T47 100M and vector scale | DEFERRED | `docs/roadmap.md` (§Status: residual limits) | T47 | No 100M run and no vector fixture; no 100M/vector PASS is claimed. Number: 0 of 100,000,000 documents measured. |

## T51c — acceptance reconciliation (2026-12-12, at `9a09108`)

This section adds the rows the T51b wave list did not cover. The nine original
waves stay exactly as audited; the rows below come from the keep-queue tasks
finished after T51b. Reconciled against `git log` and the committed
tests/artifacts named in each row. Only `docs/` and `data/coverage/` are
committed; no fixture was rebuilt and no 100M path was read.

| id | feature | status | evidence | owner | notes |
|---|---|---|---|---|---|
| N01 | bounded catalog history + offline catalog rollback | PASS | `shard_catalog_rollback.rs` (7 tests, re-run 7/7 on 2026-12-12); `63ebbbd` | T1b | 8 snapshots, SHA-256 + reason in `<collection>/catalog-history/`; `create -> add shard -> reindex -> rollback` restores the prior topology under a fresh version. |
| N02 | rollback refuses bad snapshots typed and writes no shard | PASS | `shard_catalog_rollback.rs::rollback_refuses_{unknown_and_incompatible_versions,corrupt_snapshot,edited_snapshot_with_a_recomputed_checksum,missing_shard}_*`, `::rollback_is_refused_while_the_collection_is_open`, `::history_is_bounded_by_the_retention_limit`; `63ebbbd` | T1b | Typed refusals, catalog untouched, 0 shard files written. |
| N03 | kill -9 x20 during catalog writes then rollback | NOT_RUN | `docs/roadmap.md` (§Status: residual limits) | T1b | 0 crash runs on the new history path; a snapshot is validated by checksum at rollback, but the crash drill is not executed. |
| N04 | one canonical BSON comparator for single and sharded sort | PASS | `shard_sort_bson.rs` (5 tests, re-run 5/5 on 2026-12-12); `bson_types::compare_total`; `9a09108` | T4 | 10 shards, 1 200-doc mixed corpus (MinKey/MaxKey/NaN/±Inf/int64>2^53/decimal/regex), find + aggregate `$sort` + secondary index, row-for-row identical. |
| N05 | int64/Decimal128 `$sum` across shards, >1 MiB 413, numeric identity routing | NOT_RUN | `docs/roadmap.md` (§Status: residual limits) | T4 | 0 measurements; listed as open in the T4 entry. |
| N06 | `$push`/`$addToSet`/`$addToSetUnordered` exact global merge | PASS | `shard_aggregate_accumulators.rs::sharded_push_and_add_to_set_merge_across_shards` (run in the 8/8 re-run); `00dfe82` | T9e | `(id, value)` envelopes merged in global `_id` order; over-cap is a typed refusal, not truncation. |
| N07 | whole-document accumulators not truncated | PASS | `shard_aggregate_accumulators.rs::sharded_whole_document_accumulators_are_not_truncated` | T9e | `$$ROOT`/`$$CURRENT` projection no longer truncated by `projection_for_group`. |
| N08 | financial window series + streamed `$marketSession` | PASS | `shard_aggregate_accumulators.rs::sharded_financial_series_crosses_the_shard_boundary_in_one_partition`, `::sharded_financial_window_series_matches_single_store`, `::sharded_market_session_streams_and_matches_single_store` | T9e | 0 materialized docs, 0 fallbacks on the bounded streaming plan. |
| N09 | 1M/100M paired probe for accumulators + 1000-of-100M `$sample` | NOT_RUN | `docs/roadmap.md` (§Status: residual limits) | T9e | 0 of 100,000,000 documents measured; 100M run not allowed. |
| N10 | `partial_commit` carries a per-shard written report + idempotency alias | PASS | `shard_multi_write.rs::partial_write_names_per_shard_ids_and_retries_without_duplicates`; `c95d70d` | T7 | `written: [{shard, ids, rows}]` for every committed shard; `idempotency_key`/`idempotencyKey` alias `request_id`; retry produces no duplicates. |
| N11 | one `$currentDate` instant per multi-shard update | PASS | `shard_multi_write.rs::current_date_resolves_once_for_a_multi_shard_write`; `c95d70d` | T7 | All shards receive the same resolved instant. |
| N12 | concurrent same-`request_id` replay | NOT_RUN | `docs/roadmap.md` (§Status: residual limits) | T7 | 0 concurrent replays measured. |
| N13 | offline age-encrypted whole-root backup/restore with key separation | PASS | `archive_encryption.rs::encrypted_ten_shard_backup_restores_with_the_identity_and_keeps_the_key_out`, `::missing_or_wrong_identity_is_refused_typed_and_restores_nothing`, `::a_key_inside_the_source_or_archive_directory_is_refused`; `09b0935` | T12b | 10-shard fixture: catalog + every shard + sidecars in one `age` archive, identity outside source/archive, per-shard SHA-256 in the public report, typed `missing_identity`/`decrypt_failed kind=wrong_identity`/`key_inside_source`/`key_inside_archive_dir`, 0 files created on refusal. |
| N14 | scheduled daemon backup covers sharded catalogs, shards and sidecars | PASS | `backups.rs::scheduled_sharded_backup_covers_catalog_every_shard_and_sidecars`, `::scheduled_sharded_backup_encrypts_each_environment_and_keeps_the_key_out`, `::scheduled_sharded_backup_refuses_unsafe_jobs_typed_and_marks_not_run`; `14d712a` | T12b | Staged whole-root image, catalog/shard SHA-256 + counts verified before archiving, one zstd/age archive + `.report.json` per database, typed `sharded_backup_refused` with `last_status: not_run` and no archive. |
| N15 | destroyed shard fails closed; one shard restored offline | PASS | `shard_restore.rs` (2 tests, re-run 2/2 on 2026-12-12), `sharded_observability_http.rs::t24_destroyed_shard_is_reported_failed_and_routed_reads_fail_typed`, `::t24_restore_one_shard_end_to_end_leaves_the_others_byte_identical`, `sharded_cli_ops.rs::shard_restore_replaces_only_the_named_shard_and_verifies_it`; `6c4dc57` | T24 | Routed ops return typed `unavailable_shard` (HTTP 503) while healthy shards serve; restore verifies the key range before and the count/key-range SHA-256 after, rolls back on mismatch, catalog failed -> active. |
| N16 | volume/key lifecycle guard before the store opens | PASS | `volume_guard_startup.rs` (8 process tests), 10 unit + 13 check tests in `scripts/volume_lifecycle_check_test.py`; `eda7a8a` | T16a | `NONODB_VOLUME_POLICY=require` refuses exit 78 with typed `volume_*` causes; a `NONODB_*KEY*` path under `data/` is refused in every non-`off` mode. |
| N17 | real encrypted-host drill (LUKS/ZFS unlock, dm-crypt swap, encrypted Docker volume) | NOT_RUN | `docs/t16a-volume-lifecycle.md`; `docs/assets/t16a/*.json` | T16a | Dev host yields `overall=NOT_RUN` (exit 3); 0 real encrypted hosts. |
| N18 | 10-shard durability/limits drills | PASS | `data/t26/t26-durability-drills.json` (5 PASS / 0 FAIL / 0 NOT_RUN for the drills it runs); `442d1f7` | T26 | kill -9: 200/200 acked writes survive with 0 missing; map budget: 2400 writes then HTTP 507 `partial_commit` at 4 MiB; SIGTERM: 0.114 s, 201/201 acked, 10/10 shards; body: 4 MiB accepted / 4 MiB+1 -> 413; RSS: 43 312 / 103 092 / 84 716 / 88 912 KiB. |
| N19 | `relaxed`+`sync` window, live `MDB_DBS_FULL`, 30 s stalled shard, backfill 3.00x, migration/downgrade | NOT_RUN | `docs/roadmap.md` (§Status: residual limits) | T26 | 0 measurements; the drills use `full` durability and a 4 MiB shard map. |
| N20 | read-path coordinator cost (RSS sample throttled) | PASS | `data/t19c-read/read-path-artifact.json`; `docs/t19c-read-path.md`; `b23bd45` | T19c/T19d | On `data/comparable-1m` (10 shards, 1 000 000, read-only): `find+limit` 138.148 -> 13.715 us p50, gate-shaped row 0.123 -> 0.017 ms; point 5.0 us p50 (LMDB floor); count ~free. |
| N21 | performance gate point lookup (1M) | PASS (was FAIL; superseded by T19d) | `data/t19d/gate-1m-after.json`, `data/t19d/t19d-artifact.json`; `1d5e1f3` | T19d | Same unchanged gate on `data/comparable-1m`: point p50 0.8714x, p95 0.0030x, find+limit 0.1358x, filter+sort 0.5348x, count 1.0368x — `gate-001..005` PASS. The old `5.5769x`/`5.9018x` are the historical `data/perf-1m` before-state, quoted not re-run. T19d as a task is **superseded/dropped** by the 2026-12-13 owner decision (gate withdrawn, not PASS, not done); its 100M rows C02/C03 are not-applicable. |
| N22 | 1M vs 100M paired ratio table on the comparable shape | table exists; 100M rows informational (superseded by C01–C04) | `docs/sharded-performance.md`; `data/t19d/t19d-artifact.json` | T19d | The table exists (1M/10M/100M, 3 runs each) and is not hidden: filter+sort 0.52x and count 1.11x within the old budget, point p50 3.20x and find+limit 110.2x over it, with the residual stated. Since the 2026-12-13 owner decision this is the **accepted 1M-vs-100M columnar scaling evidence**, not a gate. |
| N23 | T13a remote replica | PASS bootstrap / NOT_RUN live leg (superseded by R10–R12) | `data/t13a/t13a-remote-drill.json`; `c323e13` | T13 | 10/10 snapshots 200; 20,100,000 docs, per-shard sha256 equal, 0 divergent shards. Live lag + post-bootstrap incremental: 0 samples (primary daemon exit, cause NOT_ESTABLISHED). |
| N24 | TCK / live MongoDB / drivers / real `mongosh` | PASS single-store TCK + wire / NOT_RUN sharded TCK (superseded by W13–W17) | `data/t18/*`; `399846c` | T18/T27 | TCK 859/874 baseline match; PyMongo 21 PASS/1 EXPECTED_ERROR/0 FAIL; `mongosh` 14/14; migration 6/6. Sharded TCK: 0 of 874 scenarios (store-backed graph engine). |
| N25 | Prometheus/Alertmanager alert firing | PASS (superseded by O07) | `data/t31/t31-prometheus-drill.json`; `0a4445c` | T31 | 7 rules fired including all five shard alerts; 57 active series at peak; not-forced rules listed with the missing signal. |
| N26 | S3 backup drill and no-local-copy assertion | PASS (superseded by B04) | `data/t12b/s3/evidence.json`, `comparison.json`; `1f0c616` | T12b | 16/16 checks true on 10 shards / 2,000 docs; per-shard sha256 equal after restore; S3 is the only stored copy; 0 local archives/staging. Restore *directly* from S3 remains NOT_RUN (B05). |
| N27 | 10M sharded export measurement | NOT_RUN | `docs/roadmap.md` (§Status: residual limits) | T12b | 0 export measurements at 10M (unchanged). |
| N28 | sharded vault (was: whole-document encryption) | PASS (superseded by V01–V03) | `nonodb-core/tests/vault.rs` 5/5; daemon `sharded_vault_tests`; `4b4d14b` | T16 | Per-field model, not whole-document: 10-shard vault test passes with the same policy/headers/AAD/`bidx` per shard; option A (`hash(_id)` global `_id`) is implemented, so the old owner-decision blocker is closed. Sharded vault *timing* at 1M/100M is still unmeasured (0 timings). |

### Totals after the T51c reconciliation (historical snapshot)

These are the T51c totals as recorded at `9a09108`. The N21–N28 rows above now
carry T53 status annotations, so this table is the snapshot, not the live count;
the live count is in §“T53” below and in
[t53-coverage-report.md](t53-coverage-report.md).

| Status | T51b rows | added | total |
|---|---:|---:|---:|
| PASS | 117 | 14 | 131 |
| EXPECTED_ERROR | 16 | 0 | 16 |
| NOT_RUN | 3 | 12 | 15 |
| DEFERRED | 4 | 1 | 5 |
| FAIL | 0 | 1 | 1 |
| **Total** | **140** | **28** | **168** |

The single FAIL in the T51c snapshot was the pre-existing measured performance
gate (N21); it is superseded by the T19d artifact (PASS at the canonical 1M) and
re-split into C01–C04 below. No row above is a PASS without a committed test or
artifact; the four re-run suites (`shard_catalog_rollback` 7/7,
`shard_sort_bson` 5/5, `shard_restore` 2/2, `shard_aggregate_accumulators` 8/8)
are logged in `data/coverage/final-audit/targeted-tests.log`.

### T53 — post-T51c reconciliation (2026-12-13, HEAD `eeb5fab`)

The rows above N21–N28 are updated in place; their evidence is kept as the
T51c snapshot. The full reconciliation, including the superseded-row table and
the T19d owner decision, is
[data/coverage/t53-coverage-report.md](t53-coverage-report.md).

| id | feature | status | evidence | owner | number / reason |
|---|---|---|---|---|---|
| V01 | T16 per-field vault, single store | PASS | `nonodb-core/tests/vault.rs` 5/5 | T16 | 5 tests |
| V02 | T16 sharded vault on 10 shards | PASS | `vault.rs::sharded_vault_ten_shards_enforces_the_same_contract`; daemon `sharded_vault_tests` | T16 | 10 shards, same contract, no plaintext fallback |
| V03 | vault-on-sharded in the shipped contract | PASS | `docs/vault.md`; `docs/sharding-backend-contract.md` §2.1 rule 3 | T16 | documented per-field contract |
| W13 | openCypher TCK, single store | PASS | `data/t18/tck-single.json`, `tck-compare.json` | T18/T27 | 859/874 baseline match |
| W14 | openCypher TCK on 10 shards | NOT_RUN | `data/t18/sharded-cypher.json` | T18/T27 | 0 of 874 scenarios; store-backed graph engine |
| W15 | PyMongo on a 10-shard collection | PASS | `data/t18/mongo-sharded.json` | T18/T27 | 21 PASS / 1 EXPECTED_ERROR / 0 FAIL of 22 |
| W16 | real `mongosh` on 10 shards | PASS | `data/t18/mongosh.log` | T18/T27 | 14 PASS / 0 FAIL of 14 |
| W17 | live MongoDB -> NonoDB migration, 10 shards | PASS | `data/t18/migration*.json` | T18/T27 | 6 PASS / 0 FAIL; 125 docs / 3 collections |
| O07 | Prometheus/Alertmanager firing | PASS | `data/t31/t31-prometheus-drill.json` | T31 | 7 rules fired; 57 active series |
| B04 | S3 backup/restore drill, 10 shards | PASS | `data/t12b/s3/evidence.json` | T12b | 16/16 checks; 2,000 docs; sha256 equal |
| B05 | restore directly from the object store | NOT_RUN | `docs/backup.md` | T12b | 0 runs; no S3 reader in the CLI restore path |
| B06 | 10M sharded export measurement | NOT_RUN | `docs/roadmap.md` (§Status: residual limits) | T12b | 0 measurements |
| R10 | T13a local per-shard replication at 20M | PASS | `data/t13a/t13a-verdict.json` | T13 | 0 divergent over 20,000,000; 20,100,000 after resume; 100,500 records pruned |
| R11 | T13a remote replica bootstrap | PASS | `data/t13a/t13a-remote-drill.json` | T13 | 20,100,000 docs, 0 divergent shards |
| R12 | T13a remote live lag + incremental | NOT_RUN | `t13a-remote-drill.json::not_run` | T13 | 0 samples; primary daemon exit, cause NOT_ESTABLISHED |
| C01 | T19d gate-001..004 at the canonical 1M | PASS | `data/t19d/gate-1m-after.json` | T19d | unchanged thresholds; point p50 0.8714x |
| C02 | T19d 100M point p50 | SUPERSEDED (not applicable, not counted) | `data/t19d/t19d-artifact.json` | T19d (dropped) | 2.79x vs 1.10x kept as a capacity note; owner withdrew the absolute gate on 2026-12-13 |
| C03 | T19d 100M find+limit | SUPERSEDED (not applicable, not counted) | `data/t19d/t19d-artifact.json` | T19d (dropped) | 14.97x vs 1.25x kept as a capacity note; owner withdrew the absolute gate on 2026-12-13 |
| C04 | T19d 100M filter+sort and count | PASS | `data/t19d/t19d-artifact.json` | T19d | 0.279x / 1.148x; 1031 mtimes unchanged |
| R13 | T13d sharded shadow replication to MongoDB at 1M | NOT_RUN | `docs/mongodb-shadow.md` | T13d | 0 of 1,000,000 shadowed writes; 0 p95 overhead measurements |
| V04 | sharded vault 1M/100M timing | NOT_RUN | `data/coverage/report.md` `x-vault-*` rows | T16 (was T19d) | 0 timings; vault surface PASS (V01–V03) |

T53 totals: 13 PASS, 6 NOT_RUN, 2 SUPERSEDED of the 21 rows; with the seven
superseded rows removed and C02/C03 excluded as not-applicable, the live matrix
is **144 PASS / 16 EXPECTED_ERROR / 16 NOT_RUN / 4 DEFERRED / 0 FAIL = 180
counted rows** (plus the 2 listed `SUPERSEDED` T19d capacity rows, 182 lines in
total). There are no live FAIL rows: the former T19d 100M point/find rows were
withdrawn as a gate by the owner on 2026-12-13 (193 B single-store baseline is
not a meaningful target), not waived, and no further 100M benchmark is run.
