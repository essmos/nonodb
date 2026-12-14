# CI parity gate

Failures: 0

## Worst API rows

| key | standard ms | columnar ms | ratio |
|---|---:|---:|---:|
| collection/columnar_stats | 0.000190 | 0.003805 | 20.026 |
| collection/storage_stats | 0.001578 | 0.002791 | 1.769 |
| collection/columnar_settings | 0.005473 | 0.009046 | 1.653 |
| store/collection_profile | 0.004607 | 0.007391 | 1.604 |
| read/history_id | 0.003871 | 0.005126 | 1.324 |
| collection/search_index_defs | 0.000534 | 0.000667 | 1.249 |
| store/storage_stats | 0.000531 | 0.000633 | 1.192 |
| collection/list_indexes | 0.003976 | 0.004380 | 1.102 |
| read/find_raw | 0.000362 | 0.000390 | 1.077 |
| collection/strict_ttl_reads | 0.000042 | 0.000045 | 1.071 |
| store/replication_applied_global | 0.004307 | 0.004562 | 1.059 |
| index_drop/sparse_region | 0.885204 | 0.930736 | 1.051 |
| index_drop/include_status_amount | 0.986375 | 1.031229 | 1.045 |
| index_drop/partial_status | 0.858116 | 0.893496 | 1.041 |
| index_query/descending_ts | 0.409503 | 0.422654 | 1.032 |
| aggregate/$count | 0.003821 | 0.003928 | 1.028 |
| collection/list_fuzzy_indexes | 0.004297 | 0.004400 | 1.024 |
| collection/list_text_indexes | 0.004484 | 0.004589 | 1.023 |
| collection/list_index_defs | 0.003907 | 0.003986 | 1.020 |
| store/replication_head | 0.004282 | 0.004304 | 1.005 |
| store/streams | 0.004230 | 0.004248 | 1.004 |
| index_drop/unique_ts | 0.917638 | 0.918144 | 1.001 |
| index_drop/single_status | 0.909455 | 0.906495 | 0.997 |
| index_drop/compound_status_ts | 1.053055 | 1.048012 | 0.995 |
| collection/ttl_default_seconds | 0.000043 | 0.000042 | 0.977 |
| index_drop/multikey_tags | 1.025647 | 0.996747 | 0.972 |
| index_drop/descending_ts | 1.034663 | 0.995014 | 0.962 |
| index_query/include_status_amount | 0.550589 | 0.518879 | 0.942 |
| index_query/unique_ts | 0.078113 | 0.073483 | 0.941 |
| collection/store_id | 0.000049 | 0.000046 | 0.939 |

## Mutation matrix

| key | standard ms | columnar ms | ratio |
|---|---:|---:|---:|
| mutation/indexed/delete_multi_1000 | 13.642743 | 10.658101 | 0.781 |
| mutation/indexed/delete_single | 0.899723 | 0.984184 | 1.094 |
| mutation/indexed/find_and_modify_single | 0.841865 | 0.851407 | 1.011 |
| mutation/indexed/insert_batch_1000 | 11.907744 | 10.166367 | 0.854 |
| mutation/indexed/insert_single | 0.892970 | 0.963307 | 1.079 |
| mutation/indexed/replace_single | 0.858902 | 0.931367 | 1.084 |
| mutation/indexed/update_deep_nested_set | 0.875472 | 0.986937 | 1.127 |
| mutation/indexed/update_multi_1000 | 19.357491 | 10.798019 | 0.558 |
| mutation/indexed/update_nested_multi_1000 | 19.689537 | 10.747346 | 0.546 |
| mutation/indexed/update_nested_set | 0.883619 | 0.956159 | 1.082 |
| mutation/indexed/update_nested_unset | 0.844951 | 0.899556 | 1.065 |
| mutation/indexed/update_single | 0.898311 | 1.047556 | 1.166 |
| mutation/indexed/upsert_single | 0.899666 | 0.976729 | 1.086 |
| mutation/plain/delete_multi_1000 | 13.988194 | 15.549506 | 1.112 |
| mutation/plain/delete_single | 0.808835 | 0.960974 | 1.188 |
| mutation/plain/find_and_modify_single | 0.820555 | 0.871436 | 1.062 |
| mutation/plain/insert_batch_1000 | 6.616427 | 8.733064 | 1.320 |
| mutation/plain/insert_single | 0.883696 | 0.789198 | 0.893 |
| mutation/plain/replace_single | 0.813041 | 0.847562 | 1.042 |
| mutation/plain/update_deep_nested_set | 0.844400 | 0.929739 | 1.101 |
| mutation/plain/update_multi_1000 | 19.279114 | 21.235815 | 1.101 |
| mutation/plain/update_nested_multi_1000 | 19.622507 | 19.954092 | 1.017 |
| mutation/plain/update_nested_set | 0.847749 | 0.983526 | 1.160 |
| mutation/plain/update_nested_unset | 0.816107 | 0.979832 | 1.201 |
| mutation/plain/update_single | 0.856303 | 0.874490 | 1.021 |
| mutation/plain/upsert_single | 0.804055 | 0.903182 | 1.123 |

## Advanced indexes

| index | create ratio | query ratio |
|---|---:|---:|
| fuzzy | 0.901 | 1.001 |
| geo | 0.925 | 0.031 |
| text | 0.973 | 1.015 |
| vector | 0.639 | 1.033 |

## SQL

```
| case | standard ms | columnar ms | ratio | std rows | col rows |
|---|---:|---:|---:|---:|---:|
| COUNT(*) | 27.080 | 0.036 | 0.001 | 1 | 1 |
| GROUP BY team | 34.159 | 0.329 | 0.010 | 100 | 100 |
| DISTINCT aggregates | 43.957 | 5.719 | 0.130 | 1 | 1 |
| indexed equality | 0.082 | 0.072 | 0.888 | 1 | 1 |
| filtered aggregate | 36.041 | 0.220 | 0.006 | 50 | 50 |
| ORDER BY LIMIT | 29.576 | 10.744 | 0.363 | 20 | 20 |
```
