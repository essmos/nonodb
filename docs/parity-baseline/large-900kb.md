documents=48 text_kb=900
| metric | standard | columnar | ratio |
|---|---:|---:|---:|
| insert | 227.577 ms | 177.460 ms | 0.780 |
| insert single p50 | 3.274 ms | 3.087 ms | 0.943 |
| maintenance | 0.000 ms | 0.834 ms | nan |
| point read p50 | 2.822 ms | 2.812 ms | 0.996 |
| projected scan | 108.358 ms | 27.008 ms | 0.249 |
| nested filter | 88.852 ms | 32.024 ms | 0.360 |
| aggregate unwind | 907.557 ms | 199.354 ms | 0.220 |
| backup copy | 38.041 ms | 40.719 ms | 1.070 |
| backup reopen | 172.865 ms | 95.498 ms | 0.552 |
| data bytes | 60841984.000 bytes | 60841984.000 bytes | 1.000 |
rows=48/48
