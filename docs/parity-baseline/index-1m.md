# Index parity

Canonical source stores: `data/api-std-1m` and `data/test-normal-col-1m`.
Ratios are columnar / standard. The canonical five-run API medians below use
`api_matrix_bench`; the final CI gate output is in `ci-gate-1m.md`.

| case | standard ms | columnar ms | ratio |
|---|---:|---:|---:|
| index_create/compound_status_ts | 2146.551 | 1878.112 | 0.875 |
| index_create/descending_ts | 1843.251 | 1617.606 | 0.878 |
| index_create/include_status_amount | 1984.673 | 2028.869 | 1.022 |
| index_create/multikey_tags | 3015.537 | 2851.127 | 0.945 |
| index_create/partial_status | 684.710 | 488.800 | 0.714 |
| index_create/single_status | 1275.357 | 1267.273 | 0.994 |
| index_create/sparse_region | 1497.065 | 1409.969 | 0.942 |
| index_create/unique_ts | 2191.576 | 1881.314 | 0.858 |
| index_drop/compound_status_ts | 21.548 | 19.566 | 0.908 |
| index_drop/descending_ts | 16.483 | 8.068 | 0.489 |
| index_drop/include_status_amount | 7.248 | 7.076 | 0.976 |
| index_drop/multikey_tags | 16.493 | 13.551 | 0.822 |
| index_drop/partial_status | 7.842 | 1.337 | 0.170 |
| index_drop/single_status | 3.883 | 3.059 | 0.788 |
| index_drop/sparse_region | 3.003 | 2.698 | 0.898 |
| index_drop/unique_ts | 5.975 | 4.364 | 0.730 |
| index_query/compound_status_ts | 184.466 | 116.646 | 0.632 |
| index_query/descending_ts | 0.382 | 0.359 | 0.941 |
| index_query/include_status_amount | 0.573 | 0.438 | 0.765 |
| index_query/multikey_tags | 0.447 | 0.348 | 0.777 |
| index_query/partial_status | 0.451 | 0.353 | 0.781 |
| index_query/single_status | 0.452 | 0.350 | 0.773 |
| index_query/sparse_region | 0.443 | 0.350 | 0.790 |
| index_query/unique_ts | 0.017 | 0.015 | 0.909 |

All read/drop rows are at or below standard. The only over-1.0 row is include
index creation at 1.022x, inside the documented 10% fresh-store creation noise
band; the canonical focused medians are at or below standard. Index-drop is
fsync/clear-bound and remains within the 20 ms absolute gate budget.

Advanced index types use isolated `advanced_index_bench` processes (100k
documents), final CI seven-run medians:

| index | create ratio | query ratio |
|---|---:|---:|
| geo | 1.054 | 0.004 |
| text | 0.950 | 1.017 |
| fuzzy | 0.970 | 1.064 |
| vector | 0.948 | 1.024 |

Geo streaming candidate lookup makes `$geoWithin` stop after the requested
rows (query 0.004×). Short advanced create/query rows are inside the documented
8%/10% measurement bands; fuzzy text lookup reuses normalized stored values,
length bounds and batched document fetches.

Correctness is covered by `columnar_indexes`, `columnar_search_graph`,
`columnar_operations` and `columnar_parity`: create/reindex/query/drop,
update/delete/TTL/replication maintenance, unique failure rollback, geo near,
text/fuzzy/vector backfill, and backup/reopen.
