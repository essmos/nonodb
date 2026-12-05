# Aggregation and search test matrix

Functional matrix for every aggregation stage, group accumulator and search
mode exposed by the engine. Results are from the current `experiment/ts-general`
tree; timings are not part of this document.

## Test commands

```bash
cargo test -p nonodb-core --lib aggregate          # 33 passed
cargo test -p nonodb-core --lib search             # 35 passed
cargo test -p nonodb-core --lib vector             # 14 passed
cargo test -p nonodb-core --lib geo                # 6 passed
cargo test -p nonodb-core --lib group              # 8 passed
cargo test -p nonodb-core --lib bucket             # 18 passed
cargo test -p nonodb-core --lib window             # 5 passed
cargo test -p nonodb-core --lib lookup             # 5 passed
cargo test -p nonodb-core --test columnar_aggregation   # 4 passed
cargo test -p nonodb-core --test columnar_search_graph  # 4 passed
cargo test -p nonodb-core --test search_repair          # 1 passed
cargo test -p nonodb-core --test vector                 # 7 passed
cargo test -p nonodb-core --test lookup                 # 10 passed
cargo test -p nonodb-core --test query_operators        # 7 passed
cargo test -p nonodb-core --test shard                  # 15 passed
cargo test -p nonodb-daemon writer::tests::out_and_merge # 2 passed
```

## Aggregation stages

| Stage | Coverage |
|---|---|
| `$match` | `group_and_project`, `fused_document_local_stages_preserve_order` |
| `$project` | `group_and_project`, `project_accepts_extended_json_numeric_inclusions` |
| `$addFields` / `$set` | `add_fields_unwind_and_count`, `fused_document_local_stages_preserve_order` |
| `$unset` | `fused_document_local_stages_preserve_order` |
| `$unwind` | `add_fields_unwind_and_count` |
| `$sort` / `$skip` / `$limit` | `top_k_sort_with_skip_and_limit` |
| `$replaceRoot` / `$replaceWith` | `replace_sample_sort_by_count_and_facet` |
| `$sample` | `replace_sample_sort_by_count_and_facet` |
| `$sortByCount` | `replace_sample_sort_by_count_and_facet` |
| `$facet` | `replace_sample_sort_by_count_and_facet` |
| `$bucket` / `$bucketAuto` | `bucket_and_bucket_auto` |
| `$group` | `group_and_project`, `every_group_accumulator_smoke` |
| `$count` | `add_fields_unwind_and_count` |
| `$lookup` | `lookup_stage_joins_and_filters`, `lookup` integration |
| `$unionWith` | `lookup_and_union_with_work_on_timeseries`, `lookup` integration |
| `$graphLookup` | `graph_lookup_traverses_depth_restrictions_and_cycles`, `columnar_search_graph` |
| `$setWindowFields` | `set_window_fields_partitions_ranks_and_accumulates`, `advanced_window_range_derivative_integral_and_ema` |
| `$densify` / `$fill` | `densify_and_fill_time_series_gaps`, `gapfill_locf_and_value_methods` |
| `$timeBucketGapfill` | `time_bucket_gapfill_fills_and_interpolates` |
| `$marketSession` | `market_sessions_respect_timezone_and_dst` |
| `$out` / `$merge` | daemon `writer::tests::out_and_merge_*`, `parses_write_stage_contracts` |
| `$search` / `$searchMeta` / `$vectorSearch` | `search_compat::tests::*` |

## Group accumulators

`every_group_accumulator_smoke` exercises all of these in one pipeline:

`$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`, `$addToSet`,
`$addToSetUnordered`, `$count`, `$percentile`, `$median`, `$stdDevPop`,
`$stdDevSamp`, `$histogram`, `$counterAgg`, `$gaugeAgg`, `$vwap`, `$corr`,
`$covariance`, `$regression`.

Additional reference-value coverage:

- `statistical_accumulators_match_reference`, `statistical_accumulators_ignore_nulls`
- `histogram_counts_half_open_boundaries`
- `counter_and_gauge_aggregates_handle_resets_and_time_weight`
- `financial_primitives_match_reference`
- `financial_indicators_and_risk_match_reference`

## Expression operators

The scalar expression surface is covered by:

- `expression_compatibility_operators` — arithmetic, comparison, boolean,
  string, array, conditional, object and type operators,
- `conversion_expression_operators` and `conversion_operators_in_add_fields`,
- `date_expression_operators`,
- `financial_indicators_skip_null_inputs`,
- `window_optimizer_matches_brute_force` and `parallel_partitions_match_brute_force`.

## Search

| Feature | Coverage |
|---|---|
| Native text search, ranking, residuals, CRUD sync | `text_search_ranks_and_stays_in_sync` |
| Parallel text/vector exactness | `parallel_text_and_vector_search_return_exact_results` |
| Text phrases, negation, post-filters | `segment_text_supports_phrases_negation_and_post_filters` |
| Segment text CRUD/compaction | `segment_text_*` tests |
| Fuzzy search, typo distance, order | `fuzzy_search_finds_typos_and_orders_by_distance` |
| Segment fuzzy CRUD/filters/compaction | `segment_fuzzy_*` tests |
| Exact vector search (L2/cosine/dot) | `vector` integration + `vector::tests` |
| IVF/ANN sidecar | `build_vector_ann_index` paths in `vector` integration |
| Geo index / `$near` / `$within` | `geo_index_supports_near_within_and_updates`, `geo::tests` |
| Unified `search_all` lexical/fuzzy/vector/hybrid | `columnar_search_all_matches_standard_in_every_mode`, `hybrid_uses_reciprocal_rank_fusion` |
| Atlas compatibility operators | `search_compat::tests::*` |
| Search sidecar repair | `search_repair` integration |
| Graph hybrid search | `columnar_search_graph` integration |

## Sharded limits

`ShardedCollection::aggregate` deliberately supports only mergeable plans:

- supported stages: `$match`, `$project` before `$group`, `$group`, `$sort`,
  `$skip`, `$limit`;
- supported accumulators: `$sum`, `$count`, `$min`, `$max`, `$avg`;
- every other stage/accumulator returns `UnsupportedOperation`;
- `tests/shard.rs::sharded_aggregation_merges_groups_across_shards` now asserts
  the typed rejection for `$unwind`, `$lookup`, `$facet`, `$bucket` and for
  `$push`, `$first`, `$last`, `$addToSet`, `$percentile`, `$stdDevPop`.

The daemon now routes `aggregate` and secondary `create_index` /
`create_indexes` / `drop_index` / `list_indexes` to the sharded coordinator;
`tests/shard.rs` and the daemon
`sharding::tests::sharded_aggregate_and_indexes_are_user_facing` cover the
HTTP wire path. `cursor_aggregate` and `index_status` remain unsupported
(typed errors), and search operations on a sharded collection are still
rejected by the P0 matrix.
