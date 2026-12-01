| case | standard ms | columnar ms | ratio | std rows | col rows |
|---|---:|---:|---:|---:|---:|
| COUNT(*) | 242.739 | 0.008 | 0.000 | 1 | 1 |
| GROUP BY team | 309.053 | 285.676 | 0.924 | 100 | 100 |
| DISTINCT aggregates | 351.168 | 74.550 | 0.212 | 1 | 1 |
| indexed equality | 0.014 | 0.012 | 0.896 | 1 | 1 |
| filtered aggregate | 306.587 | 239.172 | 0.780 | 50 | 50 |
| ORDER BY LIMIT | 245.511 | 110.828 | 0.451 | 20 | 20 |
