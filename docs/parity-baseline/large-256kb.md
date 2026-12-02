documents=128 text_kb=256
| metric | standard | columnar | ratio |
|---|---:|---:|---:|
| insert | 316.253 ms | 216.880 ms | 0.686 |
| insert single p50 | 7.668 ms | 1.579 ms | 0.206 |
| maintenance | 0.000 ms | 0.841 ms | nan |
| point read p50 | 0.833 ms | 0.856 ms | 1.028 |
| projected scan | 129.262 ms | 46.250 ms | 0.358 |
| nested filter | 68.256 ms | 22.490 ms | 0.329 |
| aggregate unwind | 805.364 ms | 226.763 ms | 0.282 |
| backup copy | 18.417 ms | 20.729 ms | 1.126 |
| backup reopen | 183.103 ms | 162.097 ms | 0.885 |
| data bytes | 39542784.000 bytes | 39542784.000 bytes | 1.000 |
rows=128/128
