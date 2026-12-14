# T35b — filtered `$group` accumulator report

Fixture: `data/coverage-work/tier-a-100m` — **100,000,045 documents**, columnar, 10 shards.
Measurement build: daemon sha256 `e7f71d90b02a935c4771e0ab1639459f840c8c1e9fce5295f9ad9cea320b1ef4`.
Filtered sidecar build: **1,368,000 ms once** (not query time). Filtered read: **7,402.159 ms**.
Filter: `{"status":{"$exists":true}}`; 45 visible documents without `status` are excluded. Matched documents: 100,000,000; visible documents: 100,000,045.

## One row per accumulator

| Accumulator | Verdict | Number / result | Documents examined | Owner / reason |
|---|---|---|---:|---|
| `$sum` | **PASS** | exact; 4 groups; `read_ms=7402.159`; matched=100,000,000 | 100,000,045 | — |
| `$count` | **PASS** | exact; 4 groups; `read_ms=7402.159`; matched=100,000,000 | 100,000,045 | — |
| `$avg` | **PASS** | exact; 4 groups; `read_ms=7402.159`; matched=100,000,000 | 100,000,045 | — |
| `$min` | **PASS** | exact; 4 groups; `read_ms=7402.159`; matched=100,000,000 | 100,000,045 | — |
| `$max` | **PASS** | exact; 4 groups; `read_ms=7402.159`; matched=100,000,000 | 100,000,045 | — |
| `$first` | **FAIL** | invalid 100M ordering: partial used group key, not document `_id` | 100,000,045 | T35 typed-sidecar owner — needs rebuild or fresh scan, both forbidden |
| `$last` | **FAIL** | invalid 100M ordering: partial used group key, not document `_id` | 100,000,045 | T35 typed-sidecar owner — needs rebuild or fresh scan, both forbidden |
| `$stdDevPop` | **PASS** | exact; 4 groups; `read_ms=7402.159`; matched=100,000,000 | 100,000,045 | — |
| `$stdDevSamp` | **PASS** | exact; 4 groups; `read_ms=7402.159`; matched=100,000,000 | 100,000,045 | — |
| `$vwap` | **PASS** | exact; 4 groups; `read_ms=7402.159`; matched=100,000,000 | 100,000,045 | — |
| `$corr` | **PASS** | exact; 4 groups; `read_ms=7402.159`; matched=100,000,000 | 100,000,045 | — |
| `$covariance` | **PASS** | exact; 4 groups; `read_ms=7402.159`; matched=100,000,000 | 100,000,045 | — |
| `$regression` | **PASS** | exact; 4 groups; `read_ms=7402.159`; matched=100,000,000 | 100,000,045 | — |
| `$percentile` | **DECLINED** | 800 MB value vector per accumulator at 100M | 100,000,045 | exact-vs-declared-error percentile design owner — needs value vector and external sort |
| `$median` | **DECLINED** | 800 MB value vector per accumulator at 100M | 100,000,045 | exact-vs-declared-error percentile design owner — needs value vector and external sort |
| `$histogram` | **DECLINED** | 800 MB value vector per accumulator at 100M | 100,000,045 | exact-vs-declared-error percentile design owner — needs value vector and external partition |
| `$counterAgg` | **DECLINED** | 1.6 GB ordered (time, value) pairs at 100M | 100,000,045 | time-series sharding design owner — integral/reset detection cannot merge interleaved shards |
| `$gaugeAgg` | **DECLINED** | 1.6 GB ordered (time, value) pairs at 100M | 100,000,045 | time-series sharding design owner — integral cannot merge interleaved shards |

Exact per-group values for every PASS accumulator other than `$first`/`$last` are in
`data/coverage/t35-accumulator-matrix.json` under `values`.
The 13 PASS values were verified against the four non-null groups of the
unfiltered 13-accumulator sidecar (`data/coverage/t35-100m-13acc-unfiltered.json`),
and at 1M against the general sharded engine (`data/coverage/t35-1m-13acc.json`).
The unfiltered reference contains 1,005 stale null-status rows, so only its
non-null groups are used for parity. The current filtered partition is
100,000,000 matched + 45 missing-status = 100,000,045.

At 100M `$first` and `$last` carry the same amount per status group in both
independent sidecar builders. At 1M the same accumulators differ (1 vs 999998),
so the 100M equality is a fixture property, not a degenerate merge order.

Sidecar metadata: hash `b0862cd99c3f992e`, 10 files, 36,884,024 bytes per shard;
build 1,368,000 ms once; read 7,402.159 ms; daemon sha256
`e7f71d90b02a935c4771e0ab1639459f840c8c1e9fce5295f9ad9cea320b1ef4`.
The older `t35-filtered-group-projection.json` is superseded: its 2-accumulator
sidecar predates five overlay status/amount updates and is not comparable to
the current 13-accumulator partition. Its earlier 335,871 ms build and 524 ms
read are for that smaller two-accumulator spec, not for the 13-accumulator
sidecar reported here.

## Verification

- `cargo fmt --check` — OK
- `cargo clippy --workspace --all-targets -- -D warnings` — OK
- `cargo test --workspace` — OK
- `sha256sum -c data/coverage/SHA256SUMS` — OK
