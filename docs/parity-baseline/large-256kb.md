documents=24 text_kb=256
| metric | standard | columnar | ratio |
|---|---:|---:|---:|
| insert | 19.214 ms | 279.099 ms | 14.526 |
| maintenance | 0.000 ms | 318.287 ms | n/a |
| point read p50 | 0.582 ms | 1.455 ms | 2.501 |
| projected scan | 15.070 ms | 12.682 ms | 0.842 |
| nested filter | 10.068 ms | 10.424 ms | 1.035 |
| aggregate unwind | 140.430 ms | 73.420 ms | 0.523 |
| backup copy | 3.420 ms | 2.756 ms | 0.806 |
| backup reopen | 1.328 ms | 1.789 ms | 1.347 |
| data bytes | 6606848 | 5328896 | 0.807 |
rows=24/24
