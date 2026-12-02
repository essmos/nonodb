# CI parity gate

Failures: 0

## Worst API rows

| key | standard ms | columnar ms | ratio |
|---|---:|---:|---:|
| collection/columnar_stats | 0.000075 | 0.006502 | 86.693 |
| collection/storage_stats | 0.001257 | 0.008299 | 6.602 |
| collection/store_id | 0.000040 | 0.000112 | 2.800 |
| collection/ttl_default_seconds | 0.000043 | 0.000107 | 2.488 |
| store/storage_stats | 0.000251 | 0.000595 | 2.371 |
| store/collection_profile | 0.004569 | 0.009680 | 2.119 |
| collection/search_index_defs | 0.000523 | 0.000992 | 1.897 |
| collection/columnar_settings | 0.005355 | 0.009759 | 1.822 |
| index_drop/include_status_amount | 6.620003 | 10.149713 | 1.533 |
| collection/list_indexes | 0.004048 | 0.005079 | 1.255 |
| store/replication_applied_global | 0.004302 | 0.004700 | 1.093 |
| read/history_id | 0.003958 | 0.004322 | 1.092 |
| collection/profile | 0.000487 | 0.000524 | 1.076 |
| collection/list_fuzzy_indexes | 0.004214 | 0.004468 | 1.060 |
| store/replication_head | 0.003926 | 0.004150 | 1.057 |
| collection/list_text_indexes | 0.004398 | 0.004647 | 1.057 |
| collection/list_vector_indexes | 0.003954 | 0.004155 | 1.051 |
| collection/list_index_defs | 0.003969 | 0.004163 | 1.049 |
| read/find_raw | 0.000370 | 0.000383 | 1.035 |
| index_drop/partial_status | 1.401202 | 1.432135 | 1.022 |
| index_drop/multikey_tags | 13.850645 | 14.145146 | 1.021 |
| store/streams | 0.004123 | 0.004179 | 1.014 |
| index_create/include_status_amount | 1836.850789 | 1853.330943 | 1.009 |
| aggregate/$count | 0.003919 | 0.003860 | 0.985 |
| collection/strict_ttl_reads | 0.000044 | 0.000042 | 0.955 |
| index_create/single_status | 1246.133382 | 1182.072555 | 0.949 |
| index_create/compound_status_ts | 1752.777090 | 1645.057278 | 0.939 |
| index_query/descending_ts | 0.380071 | 0.354196 | 0.932 |
| index_drop/sparse_region | 3.015336 | 2.782668 | 0.923 |
| index_create/sparse_region | 1275.689456 | 1167.425117 | 0.915 |

## Advanced indexes

| index | create ratio | query ratio |
|---|---:|---:|
| fuzzy | 0.963 | 1.057 |
| geo | 0.840 | 0.004 |
| text | 0.965 | 1.007 |
| vector | 0.926 | 1.027 |

## SQL

```
| case | standard ms | columnar ms | ratio | std rows | col rows |
|---|---:|---:|---:|---:|---:|
| COUNT(*) | 36.535 | 0.008 | 0.000 | 1 | 1 |
| GROUP BY team | 44.293 | 33.780 | 0.763 | 100 | 100 |
| DISTINCT aggregates | 56.689 | 10.724 | 0.189 | 1 | 1 |
| indexed equality | 0.013 | 0.012 | 0.918 | 1 | 1 |
| filtered aggregate | 40.595 | 24.275 | 0.598 | 50 | 50 |
| ORDER BY LIMIT | 39.379 | 19.181 | 0.487 | 20 | 20 |
```
