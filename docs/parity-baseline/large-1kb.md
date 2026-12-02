documents=128 text_kb=1
| metric | standard | columnar | ratio |
|---|---:|---:|---:|
| insert | 28.642 ms | 21.039 ms | 0.735 |
| insert single p50 | 0.909 ms | 0.875 ms | 0.963 |
| maintenance | 0.000 ms | 51.219 ms | nan |
| point read p50 | 0.081 ms | 0.039 ms | 0.481 |
| projected scan | 14.850 ms | 10.672 ms | 0.719 |
| nested filter | 11.051 ms | 12.525 ms | 1.133 |
| aggregate unwind | 160.385 ms | 147.748 ms | 0.921 |
| backup copy | 11.936 ms | 1.079 ms | 0.090 |
| backup reopen | 2.366 ms | 2.192 ms | 0.926 |
| data bytes | 1204224.000 bytes | 274432.000 bytes | 0.228 |
rows=128/128
