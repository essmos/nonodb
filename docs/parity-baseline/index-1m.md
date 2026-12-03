# Index parity

Canonical fresh 1M fixtures, five API runs. Values are columnar / standard
from `api-1m/summary.tsv`; the final gate output is `ci-gate-1m.md`.

| case | standard ms | columnar ms | ratio |
|---|---:|---:|---:|
| index_create/compound_status_ts | 1752.777 | 1645.057 | 0.939 |
| index_create/descending_ts | 1522.304 | 1302.217 | 0.855 |
| index_create/include_status_amount | 1836.851 | 1853.331 | 1.009 |
| index_create/multikey_tags | 2665.300 | 2433.377 | 0.913 |
| index_create/partial_status | 622.746 | 476.623 | 0.765 |
| index_create/single_status | 1246.133 | 1182.073 | 0.949 |
| index_create/sparse_region | 1275.689 | 1167.425 | 0.915 |
| index_create/unique_ts | 1942.316 | 1644.707 | 0.847 |
| index_drop/compound_status_ts | 15.280 | 13.256 | 0.868 |
| index_drop/descending_ts | 20.546 | 7.891 | 0.384 |
| index_drop/include_status_amount | 6.620 | 10.150 | 1.533 |
| index_drop/multikey_tags | 13.851 | 14.145 | 1.021 |
| index_drop/partial_status | 1.401 | 1.432 | 1.022 |
| index_drop/single_status | 3.536 | 3.055 | 0.864 |
| index_drop/sparse_region | 3.015 | 2.783 | 0.923 |
| index_drop/unique_ts | 5.860 | 3.763 | 0.642 |
| index_query/compound_status_ts | 184.938 | 121.748 | 0.658 |
| index_query/descending_ts | 0.380 | 0.354 | 0.932 |
| index_query/include_status_amount | 0.535 | 0.430 | 0.805 |
| index_query/multikey_tags | 0.446 | 0.372 | 0.834 |
| index_query/partial_status | 0.452 | 0.352 | 0.780 |
| index_query/single_status | 0.435 | 0.354 | 0.814 |
| index_query/sparse_region | 0.441 | 0.346 | 0.785 |
| index_query/unique_ts | 0.016 | 0.015 | 0.903 |

Every index query is below standard. Create rows are 0.77–1.01×, inside
the 10% fresh-store creation band. `index_drop/include_status_amount`
and `index_drop/multikey_tags` are fsync/clear-bound and stay inside the
documented 20 ms absolute gate band.

Advanced index types use isolated `advanced_index_bench` processes
(100k documents), final CI seven-run medians:

| index | create ratio | query ratio |
|---|---:|---:|
| fuzzy | 0.983 | 1.053 |
| geo | 0.755 | 0.004 |
| text | 0.939 | 1.003 |
| vector | 0.959 | 0.945 |

Geo streaming candidate lookup makes `$geoWithin` stop after the requested
rows (query 0.004×). Short advanced create/query rows are inside the
documented 8%/10% measurement bands.

Correctness is covered by `columnar_indexes`, `columnar_search_graph`,
`columnar_operations` and `columnar_parity`: create/reindex/query/drop,
update/delete/TTL/replication maintenance, unique failure rollback, geo near,
text/fuzzy/vector backfill, and backup/reopen.
