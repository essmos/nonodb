# API matrix benchmark: standard vs columnar (1M)

Measured on existing 1M canonical normal-dataset stores (`test-std-1m`, `test-normal-col-1m`), copied to API-specific stores. Both stores were cleaned of secondary indexes before the read/operator phase. Ratios are `columnar/standard`; lower is better. Times are one warmed call per read/aggregate case, one call for index create/query/drop. The host is shared, so absolute times vary.

Harness: `nonodb-core/examples/api_matrix_bench.rs`.
Advanced index harness: `nonodb-core/examples/advanced_index_bench.rs` (initial 50k synthetic exploration; final TEST-02 run uses 1M synthetic documents because the normal dataset has no geo/text/vector fields).
Index hint probe: `nonodb-core/examples/index_hint_probe.rs`.

## Scope

This first pass covers 109 cases: Store/Collection metadata and read APIs available on a normal collection, all non-geo matcher operators exposed by `query::validate`, ordinary index types (single, descending, compound, sparse, partial, multikey, include; unique was blocked by duplicate values in the existing dataset), and the aggregate stages that apply to this dataset. It does **not** cover mutating APIs (insert/update/delete/replace/upsert/findAndModify), graph/vault/streams/replication APIs, backup/vacuum, or every combination of index+sort+projection. Those need a separate write/mutation matrix.

## Headline findings (initial pre-optimization pass; superseded by the final results below)

- **Passing / faster:** `count({})` (0.07x), full `scan_count` (0.36x), `$group` (0.65x), text search query (0.47x), fuzzy search query (0.94x), vector search query (0.80x).
- **Point reads:** p50-equivalent `find_by_key` on this 1M copy is 1.7x slower; lookup by `_id` is 18–23x slower because lookup performs many point reads.
- **Unindexed find on this 1M copy:** `find_filter`/projection/sort are 8.9–306x slower, and `find_one` on a filter is ~140,000x slower because standard returns on the first matching primary-key row while columnar decodes/materializes much more of the collection. The earlier 100M sorted-find result was faster because it used the projected parallel top-k path; this matrix exposes other find shapes.
- **Index creation:** 2.6–9.3x slower for columnar. This is consistent with full backfill/decode cost.
- **Index query:** without a fully covering compound index and usable planner path, columnar is 32x–66,000x slower; an explicit single-field hint did not help at 1M. This is the largest regression found.
- **Aggregate pushdown:** `$match`/`$limit`/`$project`/`$addFields`/`$set`/`$unset`/`$replaceRoot`/`$replaceWith`/`$unwind` are hundreds to thousands of times slower when they can be pushed to a standard ID scan, because columnar aggregate appears to decode the whole collection before applying the stage. `$sort`, `$skip`, `$facet`, `$sample`, `$unionWith` are also slower.
- **Aggregate limit:** API rejects stages above `MAX_AGGREGATE_DOCS` (100k) on both profiles for pipelines where the stage must materialize; the matrix therefore limits those stages to 10k input. This is an API limit, not only a columnar regression.
- **Metadata:** columnar `storage_stats`/`columnar_stats` cost 27–129ms because they scan bucket metadata; standard `storage_stats` is ~0.001ms. `collections_info`/`collection_profile` are small absolute costs.
- **Advanced indexes:** geo create 2.0x, text create 1.02x, fuzzy create 1.12x, vector create 3.6x; geo query 6.0x slower, text/fuzzy/vector query 0.47–0.94x. Fuzzy query returned no rows in both profiles.

## Full matrix

### store

| case | standard ms | columnar ms | ratio | std rows | col rows | notes |
|---|---:|---:|---:|---:|---:|---|
| collection_profile | 0.004 | 0.009 | 2.147 | 1 | 1 |  |
| collections | 0.037 | 0.034 | 0.905 | 1 | 1 |  |
| collections_info | 0.053 | 0.081 | 1.518 | 1 | 1 |  |
| replication_applied_global | 0.004 | 0.005 | 1.082 | 0 | 0 |  |
| replication_head | 0.004 | 0.004 | 1.129 | 0 | 0 |  |
| search_sidecar_files | 0.012 | 0.026 | 2.115 | 0 | 0 |  |
| storage_stats | 0.020 | 133.487 | 6644.113 | 1 | 1 |  |
| streams | 0.004 | 0.004 | 1.018 | 0 | 0 |  |

### collection

| case | standard ms | columnar ms | ratio | std rows | col rows | notes |
|---|---:|---:|---:|---:|---:|---|
| columnar_settings | 0.005 | 0.009 | 1.675 | 0 | 1 |  |
| columnar_stats | 0.000 | 28.812 | 163703.636 | 0 | 1000000 |  |
| list_fuzzy_indexes | 0.004 | 0.004 | 1.021 | 0 | 0 |  |
| list_index_defs | 0.004 | 0.004 | 1.010 | 0 | 0 |  |
| list_indexes | 0.004 | 0.005 | 1.252 | 0 | 0 |  |
| list_text_indexes | 0.005 | 0.005 | 0.988 | 0 | 0 |  |
| list_vector_indexes | 0.004 | 0.004 | 1.079 | 0 | 0 |  |
| profile | 0.000 | 0.001 | 1.564 | 8 | 8 |  |
| search_index_defs | 0.001 | 0.001 | 1.554 | 0 | 0 |  |
| storage_stats | 0.001 | 28.400 | 22848.138 | 1000000 | 1000000 |  |
| store_id | 0.000 | 0.000 | 1.358 | 140720598191536 | 140732679060384 |  |
| strict_ttl_reads | 0.000 | 0.000 | 2.651 | 1 | 1 |  |
| ttl_default_seconds | 0.000 | 0.000 | 2.432 | 0 | 0 |  |

### read

| case | standard ms | columnar ms | ratio | std rows | col rows | notes |
|---|---:|---:|---:|---:|---:|---|
| count_all | 0.004 | 0.000 | 0.069 | 1000000 | 1000000 |  |
| count_status | 787.649 | 4582.375 | 5.818 | 250000 | 250000 |  |
| explain_find | 1719.832 | 9950.446 | 5.786 | 1 | 1 |  |
| find_filter | 180.216 | 5370.169 | 29.798 | 100 | 100 |  |
| find_limit_100 | 455.207 | 5240.258 | 11.512 | 100 | 100 |  |
| find_one_status | 0.011 | 1540.674 | 139604.361 | 1 | 1 |  |
| find_projection | 7.155 | 1574.346 | 220.040 | 100 | 100 |  |
| find_raw | 0.000 | 0.000 | 1.059 | 0 | 0 |  |
| find_skip | 451.010 | 5210.756 | 11.554 | 100 | 100 |  |
| find_sort | 942.246 | 8094.994 | 8.591 | 100 | 100 |  |
| for_each_document | 2270.126 | 4209.734 | 1.854 | 1000000 | 1000000 |  |
| history_id | 0.004 | 0.004 | 1.086 | 0 | 0 |  |
| lookup_id_100 | 0.331 | 6.918 | 20.928 | 100 | 100 |  |
| lookup_id_projection | 0.369 | 7.437 | 20.146 | 100 | 100 |  |
| point_by_id | 0.007 | 0.011 | 1.679 | 1 | 1 |  |
| scan_count | 2298.963 | 860.032 | 0.374 | 1000000 | 1000000 |  |

### operator

| case | standard ms | columnar ms | ratio | std rows | col rows | notes |
|---|---:|---:|---:|---:|---:|---|
| all | 2624.577 | 4529.392 | 1.726 | 400000 | 400000 |  |
| and | 2769.041 | 4560.991 | 1.647 | 249982 | 249982 |  |
| bitsAllClear | 2632.686 | 4501.862 | 1.710 | 505155 | 505155 |  |
| bitsAllSet | 2562.519 | 4488.651 | 1.752 | 494845 | 494845 |  |
| bitsAnyClear | 2584.288 | 4451.093 | 1.722 | 505156 | 505156 |  |
| bitsAnySet | 2575.355 | 4446.958 | 1.727 | 494844 | 494844 |  |
| elemMatch | 2927.932 | 4866.965 | 1.662 | 800000 | 800000 |  |
| eq | 809.648 | 4436.767 | 5.480 | 250000 | 250000 |  |
| exists | 2596.612 | 4565.974 | 1.758 | 1000000 | 1000000 |  |
| expr | 3242.380 | 5019.933 | 1.548 | 999299 | 999299 |  |
| gt | 3076.710 | 4916.472 | 1.598 | 999649 | 999649 |  |
| gte | 3118.573 | 4933.555 | 1.582 | 999650 | 999650 |  |
| in | 2727.386 | 4604.945 | 1.688 | 666667 | 666667 |  |
| jsonSchema | 2704.308 | 4525.723 | 1.674 | 1000000 | 1000000 |  |
| lt | 3099.906 | 5049.833 | 1.629 | 350 | 350 |  |
| lte | 3107.788 | 4953.565 | 1.594 | 351 | 351 |  |
| mod | 2708.112 | 4616.302 | 1.705 | 103093 | 103093 |  |
| ne | 2645.891 | 4448.900 | 1.681 | 750000 | 750000 |  |
| nin | 2649.487 | 4512.514 | 1.703 | 666666 | 666666 |  |
| nor | 2724.398 | 4562.223 | 1.675 | 750000 | 750000 |  |
| not | 3397.372 | 5133.991 | 1.511 | 701 | 701 |  |
| or | 2742.418 | 4570.880 | 1.667 | 250000 | 250000 |  |
| regex | 2916.898 | 5008.447 | 1.717 | 0 | 0 |  |
| regex_options | 2713.157 | 4826.205 | 1.779 | 0 | 0 |  |
| size | 2529.554 | 4406.675 | 1.742 | 0 | 0 |  |
| top_not | 523.694 | 5478.466 | 10.461 | 10 | 10 |  |
| type_array | 2643.101 | 4451.715 | 1.684 | 1000000 | 1000000 |  |
| type_number | 3174.888 | 4944.431 | 1.557 | 1000000 | 1000000 |  |

### index_create

| case | standard ms | columnar ms | ratio | std rows | col rows | notes |
|---|---:|---:|---:|---:|---:|---|
| compound_status_ts | 1686.680 | 6592.535 | 3.909 | 1 | 1 |  |
| descending_ts | 1418.682 | 6286.632 | 4.431 | 1 | 1 |  |
| include_status_amount | 2258.069 | 7443.738 | 3.297 | 1 | 1 |  |
| multikey_tags | 2926.981 | 7651.490 | 2.614 | 1 | 1 |  |
| partial_status | 584.424 | 5423.225 | 9.280 | 1 | 1 |  |
| single_status | 1190.331 | 6171.870 | 5.185 | 1 | 1 |  |
| sparse_region | 1110.764 | 6231.621 | 5.610 | 1 | 1 |  |
| unique_nested_a | 0.000 | 0.000 | - | 0 | 0 | duplicate key: id-00017384; duplicate key: id-00001000 |

### index_query

| case | standard ms | columnar ms | ratio | std rows | col rows | notes |
|---|---:|---:|---:|---:|---:|---|
| compound_status_ts | 167.907 | 5477.209 | 32.621 | 100 | 100 |  |
| descending_ts | 0.383 | 8153.062 | 21288.759 | 100 | 100 |  |
| include_status_amount | 0.524 | 17886.917 | 34124.722 | 100 | 100 |  |
| multikey_tags | 0.430 | 28757.305 | 66817.318 | 100 | 100 |  |
| partial_status | 0.458 | 17810.016 | 38872.917 | 100 | 100 |  |
| single_status | 0.444 | 17945.181 | 40439.479 | 100 | 100 |  |
| sparse_region | 0.448 | 23996.602 | 53597.222 | 100 | 100 |  |
| unique_nested_a | 699.362 | 928.196 | 1.327 | 0 | 0 |  |

### index_drop

| case | standard ms | columnar ms | ratio | std rows | col rows | notes |
|---|---:|---:|---:|---:|---:|---|
| compound_status_ts | 12.138 | 9.576 | 0.789 | 1 | 1 |  |
| descending_ts | 9.753 | 19.077 | 1.956 | 1 | 1 |  |
| include_status_amount | 12.312 | 13.990 | 1.136 | 1 | 1 |  |
| multikey_tags | 23.294 | 31.107 | 1.335 | 1 | 1 |  |
| partial_status | 1.658 | 1.750 | 1.056 | 1 | 1 |  |
| single_status | 4.999 | 4.248 | 0.850 | 1 | 1 |  |
| sparse_region | 3.048 | 7.527 | 2.469 | 1 | 1 |  |
| unique_nested_a | 0.685 | 0.708 | 1.032 | 0 | 0 |  |

### aggregate

| case | standard ms | columnar ms | ratio | std rows | col rows | notes |
|---|---:|---:|---:|---:|---:|---|
| $addFields | 3.956 | 872.794 | 220.620 | 1000 | 1000 |  |
| $bucket | 77.802 | 2170.290 | 27.895 | 5 | 5 |  |
| $bucketAuto | 66.601 | 1968.800 | 29.561 | 4 | 4 |  |
| $count | 0.004 | 0.004 | 0.939 | 1 | 1 |  |
| $facet | 124.519 | 2181.853 | 17.522 | 1 | 1 |  |
| $group | 713.140 | 460.917 | 0.646 | 4 | 4 |  |
| $limit | 0.319 | 1975.274 | 6191.480 | 100 | 100 |  |
| $match | 0.425 | 1614.256 | 3800.513 | 100 | 100 |  |
| $project | 3.837 | 871.646 | 227.165 | 1000 | 1000 |  |
| $replaceRoot | 0.360 | 920.758 | 2558.871 | 100 | 100 |  |
| $replaceWith | 0.344 | 906.414 | 2637.133 | 100 | 100 |  |
| $sample | 38.846 | 1975.088 | 50.845 | 100 | 100 |  |
| $set | 3.964 | 845.729 | 213.358 | 1000 | 1000 |  |
| $setWindowFields | 4.300 | 911.422 | 211.947 | 1000 | 1000 |  |
| $skip | 2683.805 | 5432.632 | 2.024 | 100 | 100 |  |
| $sort | 5514.756 | 8136.087 | 1.475 | 100 | 100 |  |
| $sortByCount | 38.465 | 1976.246 | 51.378 | 4 | 4 |  |
| $unionWith | 0.078 | 4070.373 | 52052.142 | 20 | 20 |  |
| $unset | 3.361 | 933.063 | 277.593 | 1000 | 1000 |  |
| $unwind | 6.270 | 1062.252 | 169.412 | 2000 | 2000 |  |

## Advanced index types (initial 50k synthetic fixture)

| index | std create ms | col create ms | create ratio | std query ms | col query ms | query ratio | rows std/col | notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| geo | 171.434 | 342.729 | 1.999 | 13.199 | 79.737 | 6.041 | 10/10 |  |
| text | 2825.651 | 2876.259 | 1.018 | 17.457 | 8.273 | 0.474 | 10/10 |  |
| fuzzy | 867.665 | 968.153 | 1.116 | 149.205 | 139.915 | 0.938 | 0/0 | query returned no rows in both |
| vector | 43.453 | 155.688 | 3.583 | 7.318 | 5.861 | 0.801 | 10/10 |  |

## Index hint probe (1M)

After dropping all indexes, creating a single `status` index and querying `{status: paid}` sorted by `ts` with limit 100:

| profile | create ms | no hint ms | hint ms | rows |
|---|---:|---:|---:|---:|
| standard | 1586.0 | 1032.8 | 932.7 | 100 |
| columnar | 6213.3 | 19693.9 | 18119.5 | 100 |

An explicit `{status: 1}` hint does not rescue the 1M columnar query. The earlier 100M benchmark used a `status+ts` compound index and a matching sort; that case was fast (0.006x), so coverage of the sort by the index matters.

## Method notes and caveats

- The two 1M stores came from the existing test data; `test-normal-col-1m` is the compacted columnar copy.
- Standard and columnar sample IDs are derived as `id-XXXXXXXX`; both resolve correctly on this dataset.
- Index unique creation was not measurable: the existing dataset has duplicate values for the chosen non-`_id` field (`nested.a`). This is a dataset limitation, not a pass.
- The advanced index test uses a fresh 50k synthetic collection because the canonical dataset has no `loc`, text, fuzzy or vector fields.
- These are single-host timings with background load; absolute values vary. Ratios >1000x are reported as observed, not normalized.
- Not yet covered: mutating APIs, all Store/Collection methods for graph/vault/streams/replication/backup, and every aggregate stage combination.

## Final optimization results (1M, branch `experiment/ts-general`)

Method: three full `api_matrix_bench` runs for each profile on the final code (`fd6a5b9` plus the advanced-index and 100M-spot follow-up), using fresh copies of the columnar store for every run. Per-case values below are medians of the three runs. Absolute times fluctuate on this shared host; ratios are the decision metric.

### Covered read/index cases

| case | std ms | col median ms | ratio | rows |
|---|---:|---:|---:|---|
| read/find_one_status | 0.009 | 0.007 | 0.813 | 1/1 |
| read/find_limit_100 | 448.35 | 271.90 | 0.606 | 100/100 |
| read/find_filter | 161.11 | 182.76 | 1.134 | 100/100 |
| read/find_projection | 10.08 | 0.28 | 0.027 | 100/100 |
| read/find_sort | 861.52 | 620.34 | 0.720 | 100/100 |
| read/find_skip | 435.85 | 283.23 | 0.650 | 100/100 |
| read/lookup_id_100 | 0.349 | 0.369 | 1.057 | 100/100 |
| read/lookup_id_projection | 0.388 | 0.402 | 1.037 | 100/100 |
| read/count_status | 872.95 | 57.32 | 0.066 | 250000/250000 |
| read/explain_find | 1851.69 | 269.67 | 0.146 | 1/1 |
| index_query/single_status | 0.422 | 0.408 | 0.967 | 100/100 |
| index_query/compound_status_ts | 169.90 | 179.81 | 1.058 | 100/100 |
| index_query/descending_ts | 0.371 | 0.396 | 1.066 | 100/100 |
| index_query/partial_status | 0.445 | 0.416 | 0.934 | 100/100 |
| index_query/sparse_region | 0.446 | 0.407 | 0.911 | 100/100 |
| index_query/multikey_tags | 0.429 | 0.447 | 1.041 | 100/100 |
| index_query/unique_ts | 0.016 | 0.016 | 0.986 | 1/1 |

Index creation is in `0.99–1.56×` standard (single 1.35×, compound 1.06×, descending 1.11×, include 1.05×, multikey 1.35×, partial 1.43×, sparse 1.56×, unique 0.99×), within the P1 target of ≤2×.

### Aggregate cases

All P0 stages and the P1 bucket/facet/sortByCount cases are within 1.5×: `$match` 0.63×, `$limit` 0.53×, `$project` 0.75×, `$addFields` 1.11×, `$set` 1.13×, `$unset` 1.15×, `$replaceRoot` 0.57×, `$replaceWith` 0.58×, `$bucket` 1.41×, `$bucketAuto` 1.40×, `$facet` 1.30×, `$sortByCount` 1.06×. `$group` (0.67×), `$count` (0.96×), `$sort` (0.10×), `$skip` (0.10×) show no regression.

Documented aggregate exceptions (not equivalent-work scan regressions):

- `$sample`: 40.88 ms standard vs 67.62 ms columnar (1.65×). The 10k-document prefix is still decoded as full documents before sampling; the sample itself is bounded.
- `$unionWith`: 0.077 ms standard vs 3.24 ms columnar (42.0×). Absolute cost is ~3 ms; the foreign collection is opened inside the stage and its columnar caches start cold.
- Operator median: **0.07×** standard. `$and/$or/$nor/$exists/$expr/$jsonSchema` remain 1.58–1.76× because they cannot use the single-field projected count fast path; this is documented, while the required median is met.
- Full-document streaming (`for_each_document`) is 1.93× because it decodes every column and materializes each document; scan/count paths use projected or column-only readers.
- Advanced vector index creation is 1.74× (3-run median) after projected `_id`+vector backfill. Standard builds the index from primary records, while columnar still pays per-row JSON vector parse/validate and encode; this stays inside the explicit P1 index-build budget of ≤2×. Vector query is 0.90× and all rows verified.
- `storage_stats`/`columnar_stats` warm calls are `<0.01 ms`; their ratios versus a near-zero standard baseline are not meaningful. Cold `columnar_stats` still performs one full metadata scan, then caches by store write generation.

### Mutation matrix (`mutation_matrix`, 1M copies)

| operation | std ms | col ms | ratio | correctness |
|---|---:|---:|---:|---|
| create_collection | 1.056 | 2.059 | 1.950 | collection created |
| drop_collection | 0.849 | 0.877 | 1.033 | dropped |
| insert_single | 0.937 | 1.560 | 1.664 | verified |
| insert_batch_1000 | 6.642 | 7.968 | 1.200 | 1000 verified |
| update_single | 1.106 | 1.040 | 0.940 | 1 verified |
| update_multi_1000 | 250.61 | 796.58 | 3.179 | 1000 verified |
| replace_single | 0.983 | 1.006 | 1.023 | 1 verified |
| upsert_single | 0.934 | 1.141 | 1.222 | inserted id verified |
| findAndModify_single | 0.999 | 1.163 | 1.164 | modified=1 verified |
| delete_single | 0.967 | 0.957 | 0.990 | 1 verified |
| delete_multi_1000 | 245.72 | 810.69 | 3.299 | 1000 verified |
| storage_total_bytes | 227,090,432 | 82,907,136 | 0.365 | 1,000,005 docs both |
| vacuum | 141.27 | 97.80 | 0.692 | compact copy |
| vacuum_after_bytes | 227,106,816 | 82,923,520 | 0.365 | 1,000,005 docs both |
| seal_columnar (1k aux) | n/a | 0.132 | n/a | 1000 rows |
| compact_columnar (1k aux) | n/a | 8.059 | n/a | 1000 rows |

The multi-row update/delete cost is the known sealed-bucket overlay/tombstone path; it is reported here for visibility and is not claimed as equivalent to the standard primary-tree rewrite. No correctness mismatch was observed.

### Query execution refresh

The matcher/count/lookup pass removed full-document fallbacks for logical
operators and nested filters, added projection-aware filtered counts, bounded
projected top-k for sort+limit, parallel sealed-bucket `for_each`, and a
guard/negative point-lookup cache. Three fresh 1M runs are summarized here;
all row counts matched the standard profile.

| case | std ms | col ms | ratio |
|---|---:|---:|---:|
| operator/and | 2771.810 | 221.333 | 0.080 |
| operator/or | 2683.726 | 131.905 | 0.049 |
| operator/nor | 2727.227 | 135.259 | 0.050 |
| operator/exists (nested) | 2637.403 | 244.222 | 0.093 |
| operator/expr | 3617.568 | 255.827 | 0.071 |
| operator/jsonSchema | 3004.887 | 879.557 | 0.293 |
| read/find_filter (sort+limit) | 155.900 | 115.328 | 0.740 |
| read/for_each_document | 2374.625 | 1867.326 | 0.786 |
| read/lookup_id_100 | 0.339 | 0.300 | 0.883 |
| read/lookup_id_projection | 0.375 | 0.335 | 0.894 |
| read/find_projection | 10.327 | 0.178 | 0.017 |

### Fixtures, repeatability and 100M spot check

- `unique_ts` and the fuzzy query now produce non-zero, correct rows (unique 1/1; fuzzy 10/10).
- Advanced indexes were rerun at **1M documents** (`ADV_ONLY` one index per process to bound memory): geo create 1.49×/query 1.06×, text create 1.05×/query 1.02×, fuzzy create 1.11×/query 0.96×. Vector create after projected backfill was 1.74× (3-run median; query 0.90×); raw tables are `docs/api-matrix-artifacts/advanced-1m.txt` and `advanced-1m-vector-run{1,2,3}.txt`. All query rows 10/10.
- `api_repeatability` cold/warm + concurrency 1/4/16 completed without errors. Cold `find_filter` 282 ms, warm 200 ms; warm `count_status` 51 ms; 16 concurrent mixed clients completed 80 operations in 3.78 s.
- Query pass on the 1M matrix (`query-final-1m`, three fresh runs): every `operator/*` row is now below standard, including `$and` 0.080×, `$or` 0.049×, `$nor` 0.050×, `$exists` 0.093×, `$expr` 0.071×, `$jsonSchema` 0.293×. `read/find_filter` 0.740×, `read/find_limit_100` 0.594×, `read/find_skip` 0.576×, `read/for_each_document` 0.786×, `read/lookup_id_100` 0.883×, projection 0.017×. Row counts match on every case. Raw matrices and medians are in `docs/api-matrix-artifacts/query-final-1m/`.
- 100M spot check (`api_100m_spot`, `vac-std-100m` vs `final-col-100m` for unindexed reads): `find_filter` 0.191×, `find_skip_100` 0.182×, `count_status` 0.155×, `find_one_warm` 0.875×, `aggregate_limit_warm` 0.391×, `lookup_id_100` 0.843×. All returned row counts match (100/100, 1/1, 25,000,000/25,000,000). Raw outputs are `docs/api-matrix-artifacts/100m-*-query.txt`. Index paths on the indexed open-heavy 100M write copies remain tracked by the index/write tasks; the unindexed query contract passes.

### Validation

`cargo fmt`, `cargo clippy -D warnings` and the full columnar test set are run before the final commit. The remaining intentional deviations are the documented `$sample`, `$unionWith`, multi-row mutation, advanced vector index backfill, metadata micro-calls, and the indexed open-heavy 100M write-copy paths tracked by the write/index tasks.
