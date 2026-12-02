# CI parity gate

Failures: 0

## Worst API rows

| key | standard ms | columnar ms | ratio |
|---|---:|---:|---:|
| collection/columnar_stats | 0.000159 | 0.006050 | 38.050 |
| collection/storage_stats | 0.002474 | 0.007406 | 2.994 |
| collection/store_id | 0.000053 | 0.000109 | 2.057 |
| store/storage_stats | 0.000341 | 0.000570 | 1.672 |
| store/collection_profile | 0.006419 | 0.009710 | 1.513 |
| read/history_id | 0.003970 | 0.004387 | 1.105 |
| index_drop/include_status_amount | 6.489099 | 6.944947 | 1.070 |
| collection/search_index_defs | 0.000981 | 0.001049 | 1.069 |
| collection/columnar_settings | 0.008912 | 0.009240 | 1.037 |
| index_create/include_status_amount | 1851.812324 | 1845.525604 | 0.997 |
| read/find_raw | 0.000418 | 0.000416 | 0.995 |
| aggregate/$count | 0.003897 | 0.003795 | 0.974 |
| index_drop/partial_status | 1.442324 | 1.360701 | 0.943 |
| index_query/descending_ts | 0.380531 | 0.355981 | 0.935 |
| index_create/descending_ts | 1514.200829 | 1408.096307 | 0.930 |
| collection/profile | 0.000606 | 0.000543 | 0.896 |
| index_create/multikey_tags | 2681.408547 | 2385.645845 | 0.890 |
| index_create/single_status | 1273.192806 | 1124.726237 | 0.883 |
| store/streams | 0.004954 | 0.004373 | 0.883 |
| index_create/sparse_region | 1293.093011 | 1134.384347 | 0.877 |
| index_query/unique_ts | 0.016478 | 0.014375 | 0.872 |
| index_drop/single_status | 3.609906 | 3.089929 | 0.856 |
| collection/ttl_default_seconds | 0.000053 | 0.000045 | 0.849 |
| collection/list_indexes | 0.006234 | 0.005189 | 0.832 |
| collection/list_index_defs | 0.005144 | 0.004226 | 0.822 |
| aggregate/$bucket | 92.514662 | 75.942025 | 0.821 |
| store/replication_applied_global | 0.005983 | 0.004864 | 0.813 |
| index_query/sparse_region | 0.433434 | 0.350056 | 0.808 |
| index_query/include_status_amount | 0.537197 | 0.433062 | 0.806 |
| read/for_each_document | 2374.987437 | 1907.032760 | 0.803 |

## Advanced indexes

| index | create ratio | query ratio |
|---|---:|---:|
| fuzzy | 0.973 | 1.052 |
| geo | 1.014 | 0.004 |
| text | 0.925 | 1.010 |
| vector | 1.041 | 0.978 |

## SQL

```
| case | standard ms | columnar ms | ratio | std rows | col rows |
|---|---:|---:|---:|---:|---:|
| COUNT(*) | 32.127 | 0.008 | 0.000 | 1 | 1 |
| GROUP BY team | 37.412 | 35.788 | 0.957 | 100 | 100 |
| DISTINCT aggregates | 50.469 | 10.917 | 0.216 | 1 | 1 |
| indexed equality | 0.014 | 0.012 | 0.843 | 1 | 1 |
| filtered aggregate | 40.476 | 23.902 | 0.591 | 50 | 50 |
| ORDER BY LIMIT | 41.367 | 17.452 | 0.422 | 20 | 20 |
```
