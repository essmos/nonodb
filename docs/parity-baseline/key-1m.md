| case | std ms | col ms | ratio |
|---|---:|---:|---:|
| read/find_one_status | 0.009 | 0.007 | 0.813 |
| read/find_limit_100 | 448.352 | 271.899 | 0.606 |
| read/find_filter | 161.105 | 182.764 | 1.134 |
| read/find_projection | 10.082 | 0.276 | 0.027 |
| read/find_sort | 861.520 | 620.337 | 0.720 |
| read/find_skip | 435.847 | 283.229 | 0.650 |
| read/lookup_id_100 | 0.349 | 0.369 | 1.057 |
| read/count_status | 872.948 | 57.316 | 0.066 |
| read/explain_find | 1851.693 | 269.670 | 0.146 |
| aggregate/$match | 0.445 | 0.281 | 0.631 |
| aggregate/$group | 699.550 | 469.278 | 0.671 |
| aggregate/$sort | 6217.025 | 618.910 | 0.100 |
| index_create/single_status | 1192.255 | 1613.122 | 1.353 |
| index_query/single_status | 0.422 | 0.408 | 0.967 |
