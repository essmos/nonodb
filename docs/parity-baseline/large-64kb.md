documents=128 text_kb=64
| metric | standard | columnar | ratio |
|---|---:|---:|---:|
| insert | 50.872 ms | 32.917 ms | 0.647 |
| insert single p50 | 1.166 ms | 1.131 ms | 0.970 |
| maintenance | 0.000 ms | 0.866 ms | nan |
| point read p50 | 0.307 ms | 0.277 ms | 0.902 |
| projected scan | 38.673 ms | 21.798 ms | 0.564 |
| nested filter | 22.056 ms | 14.372 ms | 0.652 |
| aggregate unwind | 295.973 ms | 149.588 ms | 0.505 |
| backup copy | 7.647 ms | 7.622 ms | 0.997 |
| backup reopen | 12.383 ms | 9.655 ms | 0.780 |
| data bytes | 10641408.000 bytes | 10641408.000 bytes | 1.000 |
rows=128/128
