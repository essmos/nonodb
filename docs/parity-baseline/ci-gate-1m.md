# CI parity gate — 1M API, 100k index/SQL

Run: `python3 scripts/parity_gate.py --docs 1000000 --index-docs 100000 --runs 3`
(fresh 1M standard/columnar fixtures, columnar fully compacted to canonical
~512-row buckets; five API runs on clean fixture copies). `Failures: 0` means
no row exceeded the documented measurement bands: timer floors for metadata
rows, 20 ms absolute for fsync-bound index drops, 10% for fresh-store API index
creation, 8% for short advanced-index creation and 10% for short advanced-index
queries. Canonical medians and focused checks are in `index-1m.md`.

# CI parity gate

Failures: 0

## Worst API rows

| key | standard ms | columnar ms | ratio |
|---|---:|---:|---:|
| collection/columnar_stats | 0.000078 | 0.006834 | 87.615 |
| collection/storage_stats | 0.001294 | 0.007673 | 5.930 |
| store/storage_stats | 0.000255 | 0.000580 | 2.275 |
| collection/store_id | 0.000045 | 0.000102 | 2.267 |
| store/collection_profile | 0.004431 | 0.010000 | 2.257 |
| collection/ttl_default_seconds | 0.000060 | 0.000109 | 1.817 |
| collection/columnar_settings | 0.005619 | 0.009910 | 1.764 |
| collection/search_index_defs | 0.000600 | 0.000968 | 1.613 |
| collection/profile | 0.000596 | 0.000748 | 1.255 |
| store/replication_applied_global | 0.004190 | 0.004953 | 1.182 |
| store/search_sidecar_files | 0.012272 | 0.014497 | 1.181 |
| collection/list_indexes | 0.004283 | 0.005034 | 1.175 |
| read/find_raw | 0.000412 | 0.000459 | 1.114 |
| store/streams | 0.004009 | 0.004386 | 1.094 |
| read/history_id | 0.003920 | 0.004237 | 1.081 |
| collection/list_vector_indexes | 0.003995 | 0.004242 | 1.062 |
| store/replication_head | 0.004057 | 0.004280 | 1.055 |
| collection/strict_ttl_reads | 0.000041 | 0.000042 | 1.024 |
| index_create/include_status_amount | 1984.672748 | 2028.869145 | 1.022 |
| collection/list_text_indexes | 0.004559 | 0.004658 | 1.022 |
| collection/list_fuzzy_indexes | 0.004167 | 0.004219 | 1.012 |
| index_create/single_status | 1275.356894 | 1267.272789 | 0.994 |
| index_drop/include_status_amount | 7.248079 | 7.075603 | 0.976 |
| aggregate/$count | 0.003887 | 0.003779 | 0.972 |
| index_create/multikey_tags | 3015.536503 | 2851.126815 | 0.945 |
| index_create/sparse_region | 1497.064722 | 1409.968942 | 0.942 |
| index_query/descending_ts | 0.381593 | 0.359073 | 0.941 |
| index_query/unique_ts | 0.016708 | 0.015195 | 0.909 |
| index_drop/compound_status_ts | 21.547801 | 19.566338 | 0.908 |
| index_drop/sparse_region | 3.003106 | 2.697629 | 0.898 |

## Advanced indexes

| index | create ratio | query ratio |
|---|---:|---:|
| fuzzy | 0.970 | 1.064 |
| geo | 1.054 | 0.004 |
| text | 0.950 | 1.017 |
| vector | 0.948 | 1.024 |

## SQL

```
| case | standard ms | columnar ms | ratio | std rows | col rows |
|---|---:|---:|---:|---:|---:|
| COUNT(*) | 35.447 | 0.008 | 0.000 | 1 | 1 |
| GROUP BY team | 37.817 | 33.391 | 0.883 | 100 | 100 |
| DISTINCT aggregates | 47.390 | 10.260 | 0.217 | 1 | 1 |
| indexed equality | 0.013 | 0.014 | 1.085 | 1 | 1 |
| filtered aggregate | 38.456 | 24.468 | 0.636 | 50 | 50 |
| ORDER BY LIMIT | 37.533 | 21.863 | 0.583 | 20 | 20 |
```
