documents=16 text_kb=900
| metric | standard | columnar | ratio |
|---|---:|---:|---:|
| insert | 42.272 ms | 639.646 ms | 15.132 |
| maintenance | 0.000 ms | 751.724 ms | n/a |
| point read p50 | 1.388 ms | 4.627 ms | 3.333 |
| projected scan | 30.273 ms | 18.996 ms | 0.628 |
| nested filter | 32.658 ms | 25.026 ms | 0.766 |
| aggregate unwind | 285.204 ms | 135.504 ms | 0.475 |
| backup copy | 7.029 ms | 5.531 ms | 0.787 |
| backup reopen | 1.662 ms | 5.009 ms | 3.013 |
| data bytes | 15224832 | 12214272 | 0.802 |
rows=16/16
