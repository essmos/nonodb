documents=24 text_kb=1
| metric | standard | columnar | ratio |
|---|---:|---:|---:|
| insert | 5.207 ms | 2.941 ms | 0.565 |
| maintenance | 0.000 ms | 5.246 ms | n/a |
| point read p50 | 0.074 ms | 0.035 ms | 0.468 |
| projected scan | 3.856 ms | 3.117 ms | 0.808 |
| nested filter | 2.478 ms | 2.901 ms | 1.170 |
| aggregate unwind | 34.228 ms | 32.608 ms | 0.953 |
| backup copy | 0.697 ms | 0.321 ms | 0.461 |
| backup reopen | 0.556 ms | 1.314 ms | 2.364 |
| data bytes | 217088 | 57344 | 0.264 |
rows=24/24
