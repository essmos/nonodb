# Sharded accumulator scale closure (sidecar-primary)

13 accumulatorów: sidecar state; 3 lane D; 5 bez zmian. Before/after jest zmierzone na dwóch prawdziwych binarkach, nie na whitelist commitach.

## Build and evidence

| item | value |
|---|---|
| measurement build | `c6a184c3db56e527b39fd30a063b0e299061f18e` |
| daemon sha256 | `0b6383aefc1860b1cd6326c8a57336f4d32597a6db5329b7be15267c37c53573` |
| matrix / parity | `data/coverage/sharded-parity-matrix.json`, `data/coverage/sharded-parity.json` |
| before/after artifact | `data/coverage/accumulator-before-after.json` |
| before binary + raw log | `data/coverage/binaries/nonodb-daemon-0f00111`, `data/coverage/accumulator-before-after/before-0f00111.log` |
| after binary + raw log | `data/coverage/binaries/nonodb-daemon-c6a184c`, `data/coverage/accumulator-before-after/after-c6a184c.log` |
| checksums | `data/coverage/SHA256SUMS` |

## Traceability (shared implementation, owner decision)

The sidecar mechanism was genuinely implemented as one shared engine commit, `2b0c612`; the later `2d2c92a..c6a184c` commits only toggle an enable list and are **not** claimed as per-accumulator fixes. `$median` also has object-input fix `3c2ed21`. Per-operator evidence is the two binaries, raw logs, and the table below, not invented per-operator code commits.

## Architecture and exact limits

* Primary: per-shard/group serialized `NativeGroupState`; read merges state, no document scan.
* Fallback: native `_id` streaming only for filtered/open buckets, named scan budget.
* Lane D: `$push,$addToSet,$addToSetUnordered`, owner T19d, typed `sharded_unsupported`.
* Owner T7 exact limits: `$percentile/$median` O(values); `$counterAgg/$gaugeAgg` O(events). Group state rows stay O(groups).

## Matrix and parity

45 rows: supported=42, declined=3, gaps=0. Parity 20 cases, 0 mismatches, exact=true.

## Real before/after, 1M default budget

Same case per operator: `$group` on `_id=$status` with `_rows=$sum`, 1M documents, fresh daemon per side, default memory. Before = `0f00111` binary, after = `c6a184c` binary. After read is against a ready sidecar; build_ms is separate.

| operator | before read_ms | after build_ms | after read_ms | before sample = after? | docs |
|---|---:|---:|---:|---|---:|
| `first` | 6,586.0 | 4,043.1 | 12.5 | identical | 1,958 |
| `last` | 6,293.0 | 3,837.1 | 11.8 | identical | 1,958 |
| `p50` | 6,268.0 | 4,043.3 | 3,297.3 | identical | 1,958 |
| `median` | 8,122.6 | 4,036.0 | 1,200.9 | changed (null -> 8) | 1,958 |
| `sd_pop` | 5,205.5 | 4,248.7 | 7.4 | identical | 1,958 |
| `sd_samp` | 7,079.7 | 4,255.8 | 7.0 | identical | 1,958 |
| `hist` | 4,438.1 | 4,239.9 | 7.4 | identical | 1,958 |
| `counter` | 10,015.7 | 7,263.9 | 1,615.7 | identical | 1,958 |
| `gauge` | 10,116.0 | 7,271.4 | 1,746.0 | identical | 1,958 |
| `vwap` | 11,340.2 | 4,644.4 | 6.5 | identical | 1,958 |
| `corr` | 10,322.4 | 4,441.8 | 8.0 | identical | 1,958 |
| `cov` | 9,836.2 | 4,440.0 | 7.9 | identical | 1,958 |
| `reg` | 10,135.9 | 4,640.9 | 15.1 | identical | 1,958 |

Only `$median` changes: `null -> 8`. All other 12 samples are identical before/after; in particular `$stdDevPop`, `$stdDevSamp`, `$histogram`, and `$covariance` are identical and mathematically correct for constant input (`$strLenCP`=8). They are **not** called wrong. The old side was 5–11 s per operator; the sidecar is 6.5 ms–3.3 s.

## 100M smoke — restricted

`new-100m-smoke-native-first-last`: 218,160 sidecar state rows, read 2,465.8 ms, collection_count=100,000,045. Grouped `_rows` sum is **100,001,050**, i.e. 1,005 extra rows with missing/null `status`. This is prebuilt/stale sidecar state; the row is marked **restricted**, smoke-only, and is not used as a count gate. Other 12 migrated accumulators are not compared on 100M.

## Lane A/B/C and matrix

| lane | case | 1M read_ms | 100M read_ms | docs | verdict |
|---|---|---:|---:|---:|---|
| A | `new-routed-generic-accumulators` | 6.9 | 5.4 | 1 | PASS |
| B | `new-sidecar-full-group` | 8.3 | 345.0 | 1,000,000 | PASS |
| B | `new-count-metadata` | 4.1 | 4.3 | 1,000,000 | PASS |
| A | `new-routed-gauge` | 6.8 | 5.0 | 1 | PASS |
| A | `new-routed-cov` | 7.7 | 5.5 | 1 | PASS |
| A | `new-routed-reg` | 6.6 | 4.9 | 1 | PASS |
| C | `new-100m-smoke-native-first-last` | — | 2,465.8 | — | MEASURED |

A 4/4 PASS both sizes; B 2/2 PASS both sizes; C 37 MEASURED/0 FAIL, no ratio.

## Lane D

| operator | owner | reason |
|---|---|---|
| `$push` | T19d | O(values) exact cardinality |
| `$addToSet` | T19d | O(values) exact cardinality |
| `$addToSetUnordered` | T19d | O(values) exact cardinality |

## Verification and disclosures
`cargo fmt --check`, clippy `-D warnings`, `cargo test --workspace`, parity harness, `sha256sum -c`. Result bodies stripped from measurement JSON; raw before/after logs and binaries are retained. Docs/golden/thresholds untouched; no 100M copy. Lane-D not PASS. 100M smoke restricted due 1,005 extra rows.
