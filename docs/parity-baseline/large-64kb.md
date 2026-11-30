documents=24 text_kb=64
| metric | standard | columnar | ratio |
|---|---:|---:|---:|
| insert | 6.286 ms | 44.522 ms | 7.082 |
| maintenance | 0.000 ms | 56.067 ms | n/a |
| point read p50 | 0.171 ms | 0.040 ms | 0.234 |
| projected scan | 6.058 ms | 3.951 ms | 0.652 |
| nested filter | 4.456 ms | 4.690 ms | 1.053 |
| aggregate unwind | 57.554 ms | 37.691 ms | 0.655 |
| backup copy | 1.409 ms | 0.694 ms | 0.493 |
| backup reopen | 0.654 ms | 2.282 ms | 3.490 |
| data bytes | 1789952 | 798720 | 0.446 |
rows=24/24
