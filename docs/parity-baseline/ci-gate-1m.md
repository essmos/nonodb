# CI parity gate (final 1M run)

This file is copied verbatim from `target/parity-gate/summary.md` after the
final `python3 scripts/parity_gate.py --docs 1000000 --index-docs 100000 --runs 3`
run. The gate now includes CRUD mutation rows (plain and indexed), API/read,
aggregation, SQL, index create/query/drop and advanced geo/text/fuzzy/vector
indexes. Rows below 0.05 ms are reported but not gated (timer floor); sub-5 ms
mutation rows use a 0.5 ms absolute band; `index_drop` uses a 20 ms fsync/clear
band.

# CI parity gate

Failures: 0

## Worst API rows

| key | standard ms | columnar ms | ratio |
|---|---:|---:|---:|
| collection/columnar_stats | 0.000075 | 0.005894 | 78.587 |
| collection/storage_stats | 0.002541 | 0.007412 | 2.917 |
| store/storage_stats | 0.000217 | 0.000562 | 2.590 |
| collection/store_id | 0.000043 | 0.000107 | 2.488 |
| store/collection_profile | 0.004727 | 0.010061 | 2.128 |
| collection/columnar_settings | 0.005329 | 0.009817 | 1.842 |
| collection/search_index_defs | 0.000678 | 0.000903 | 1.332 |
| collection/list_indexes | 0.004009 | 0.004956 | 1.236 |
| store/replication_applied_global | 0.004205 | 0.004871 | 1.158 |
| store/search_sidecar_files | 0.012648 | 0.014651 | 1.158 |
| collection/profile | 0.000454 | 0.000518 | 1.141 |
| read/history_id | 0.003934 | 0.004223 | 1.073 |
| collection/list_index_defs | 0.003808 | 0.004039 | 1.061 |
| read/find_raw | 0.000390 | 0.000413 | 1.059 |
| store/replication_head | 0.004078 | 0.004302 | 1.055 |
| store/streams | 0.003994 | 0.004213 | 1.055 |
| collection/list_text_indexes | 0.004602 | 0.004844 | 1.053 |
| index_create/include_status_amount | 1832.855829 | 1913.676685 | 1.044 |
| collection/list_vector_indexes | 0.004104 | 0.004233 | 1.031 |
| index_create/sparse_region | 1248.478465 | 1280.922238 | 1.026 |
| collection/list_fuzzy_indexes | 0.004722 | 0.004811 | 1.019 |
| index_create/descending_ts | 1532.945563 | 1536.158273 | 1.002 |
| index_create/compound_status_ts | 1741.936746 | 1706.531588 | 0.980 |
| aggregate/$count | 0.003893 | 0.003761 | 0.966 |
| collection/ttl_default_seconds | 0.000044 | 0.000042 | 0.955 |
| collection/strict_ttl_reads | 0.000043 | 0.000041 | 0.953 |
| index_drop/partial_status | 1.486069 | 1.353966 | 0.911 |
| index_query/descending_ts | 0.391949 | 0.352152 | 0.898 |
| index_drop/sparse_region | 2.882242 | 2.585662 | 0.897 |
| index_drop/multikey_tags | 13.862830 | 12.436107 | 0.897 |

## Mutation matrix

| key | standard ms | columnar ms | ratio |
|---|---:|---:|---:|
| mutation/indexed/delete_multi_1000 | 12.028140 | 10.912578 | 0.907 |
| mutation/indexed/delete_single | 0.936552 | 1.192622 | 1.273 |
| mutation/indexed/find_and_modify_single | 0.868151 | 0.927590 | 1.068 |
| mutation/indexed/insert_batch_1000 | 16.157297 | 10.322780 | 0.639 |
| mutation/indexed/insert_single | 0.941348 | 1.060276 | 1.126 |
| mutation/indexed/replace_single | 0.873781 | 0.963301 | 1.102 |
| mutation/indexed/update_multi_1000 | 16.361716 | 10.863775 | 0.664 |
| mutation/indexed/update_single | 0.789142 | 0.955729 | 1.211 |
| mutation/indexed/upsert_single | 0.876954 | 1.056215 | 1.204 |
| mutation/plain/delete_multi_1000 | 243.509154 | 108.522124 | 0.446 |
| mutation/plain/delete_single | 0.802781 | 1.054929 | 1.314 |
| mutation/plain/find_and_modify_single | 0.888297 | 0.921221 | 1.037 |
| mutation/plain/insert_batch_1000 | 6.285779 | 9.834884 | 1.565 |
| mutation/plain/insert_single | 0.867800 | 0.963281 | 1.110 |
| mutation/plain/replace_single | 0.865894 | 1.008394 | 1.165 |
| mutation/plain/update_multi_1000 | 253.388625 | 98.609042 | 0.389 |
| mutation/plain/update_single | 0.903600 | 1.142582 | 1.264 |
| mutation/plain/upsert_single | 0.824332 | 0.965834 | 1.172 |

## Advanced indexes

| index | create ratio | query ratio |
|---|---:|---:|
| fuzzy | 0.983 | 1.053 |
| geo | 0.755 | 0.004 |
| text | 0.939 | 1.003 |
| vector | 0.959 | 0.945 |

## SQL

```
| case | standard ms | columnar ms | ratio | std rows | col rows |
|---|---:|---:|---:|---:|---:|
| COUNT(*) | 37.040 | 0.008 | 0.000 | 1 | 1 |
| GROUP BY team | 43.257 | 31.785 | 0.735 | 100 | 100 |
| DISTINCT aggregates | 49.090 | 10.882 | 0.222 | 1 | 1 |
| indexed equality | 0.015 | 0.013 | 0.864 | 1 | 1 |
| filtered aggregate | 45.959 | 25.888 | 0.563 | 50 | 50 |
| ORDER BY LIMIT | 38.533 | 16.792 | 0.436 | 20 | 20 |
```
