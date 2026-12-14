# Sharded read path

Scope of this session: audit the sharded read path (point lookup, find+limit,
filter+sort, count, routing, per-shard overhead), make a change only where the
measurement justified one, and record what is left with numbers instead of a
verdict. **No 100M run, no fixture rebuilt, read-only opens only, thresholds and
the original single-store baseline unchanged.**

Artifact: `data/t19c-read/read-path-artifact.json` (built from the raw logs in
the same directory by `scripts/coverage/t19c_read_path.py`).
Probe: `nonodb-core/examples/shard_read_probe.rs`.

## Fixture

Every number below comes from the T19f-canonical 1M fixture, read-only:

| Property | Value |
|---|---|
| Root | `data/comparable-1m/default`, collection `docs` |
| Shards / docs | 10 / 1,000,000 (per-shard 99,821–100,177) |
| Profile / storage | columnar profile, segment storage, `write_profile: segment` |
| Shard key | `suffix` |
| `stats` line | `buckets=10 data_bytes=12,701,644 id_bytes=46,000,280 sealed_bytes=12,701,644` |
| Built by | `scripts/coverage/build_comparable.py` (T19f), not rebuilt here |

## Probe

`shard_read_probe <root> <name> [n]` times the same operations the gate uses and
splits each one into the coordinator part and the single-shard part, so a slow
row can be attributed:

* `route` — `route_shard` only.
* `point_sharded` vs `point_shard_direct` — full `find_by_key` vs the same
  shard's `Collection::find_by_key`.
* `txn_open` — an empty LMDB read transaction (the floor under every read).
* `memory_check` / `memory_check_estimate` — one cooperative memory check.
* `count_sharded` vs `count_shard_direct`, `find_limit_*`, `filter_sort_*`.

```
shard_read_probe data/comparable-1m/default docs 1000     # PROBE_RUNS=1, three processes per phase
shard_bench data/comparable-1m/default docs 10            # gate-shaped (point n=10)
shard_bench data/comparable-1m/default docs 1000          # point n=1000
```

## What the audit found

| Operation (p50, before) | Coordinator | Shard | Residual attributable to the coordinator |
|---|---:|---:|---:|
| point (`find_by_key`) | 4.881 µs | 6.681 µs (same shard) | below noise (±1 µs run to run); routing 0.131 µs and per-shard metrics ≈ 0.15 µs are the only coordinator work |
| find + limit=10 | 138.1 µs | 82.5 µs | **55.6 µs — two `memory::check` calls at 25.4 µs each** |
| count(`{}`) steady state | 0.113 µs | 0.092 µs (×10 shards) | none; served from per-shard caches |
| filter+sort+limit=100 | 125.3 ms | 23.5 ms (one shard) | 102.8 ms ≈ 9 more shards, fanned out on threads |

The `filter_sort` row is the only place the shard count really costs: ten shards
scan their own 100k documents in parallel and the merge is negligible. One shard
takes 23.5 ms; ten take 125 ms, so the fan-out is ~1.9x the single-store work
instead of 10x.

Two defects fell out of that table:

1. **`memory::check` read `/proc/self/status` on every call** (25.4 µs p50,
   32.9 µs p95). The scatter loops call it once per shard and, for `find`, a
   second time through `check_estimate` (`collection.rs:12512,12563`,
   `shard.rs:4416,4422`). A ten-shard scatter therefore spent ~500 µs in
   `/proc` bookkeeping regardless of the work it was doing — 40 % of the
   `find+limit=10` latency, and the reason a *single-shard* read looked 2-3x
   slower than it is once the same call was measured inside `find`.
2. The per-shard coordination itself is cheap and should be left alone: routing
   is 0.073–0.131 µs, per-shard metrics ≈ 0.15 µs, and a point read is already
   at the LMDB floor (read transaction 1.7–1.9 µs, `get` + JSON parse ≈ 3 µs).

## The change

`nonodb-core/src/memory.rs`:

* `MemoryBudget::check` — the cooperative hot-loop check — now re-samples RSS at
  most once per window (`min(watchdog_ms, 10 ms)`, ≥ 1 ms) instead of on every
  call. The first call in a process always samples, so an already-exceeded
  budget is still reported immediately; the cached pressure is then authoritative
  (`>= 2` still returns `ResourceExhausted`). The watchdog thread keeps sampling
  on its own interval and is unchanged.
* `MemoryBudget::check_estimate` — the reserved-bytes accounting stays exact;
  the RSS side reuses the last sample for incremental estimates below 4 MiB
  (`CHECK_ESTIMATE_FRESH_BYTES`) and still takes a fresh sample at or above it,
  which is the only case where one stale value could admit a large allocation.
* `sample_count()` is exposed for probes/tests; it never feeds a decision.

Safety arguments, in order of what could break:

| Property | Before | After |
|---|---|---|
| First check in a process | samples | samples (sentinel `last_check_ns == 0`) |
| Hard-limit detection in a hot loop | every call | ≤ 1 window (10 ms) stale, cached level |
| `reserve()` / large `check_estimate` | fresh RSS | fresh RSS for `additional` ≥ 4 MiB |
| Reserved-bytes accounting | exact | exact (unchanged) |
| Watchdog sampling | every `watchdog_ms` | unchanged |

Tests: `memory::tests::cooperative_check_throttles_the_rss_sample`,
`memory::tests::throttled_check_still_reports_an_exceeded_budget`,
`memory::tests::estimate_check_samples_fresh_only_for_large_estimates`, plus the
pre-existing `shard_memory` integration suite (`forced_low_memory_budget_is_reported_not_oom`,
`low_memory_budget_child`) which asserts the typed refusal under a 1 KiB budget.
`cargo test --release -p nonodb-core --lib`: 383 passed / 0 failed.

## Before / after (3 processes per phase, median of per-process p50)

| Metric | Before | After | Change |
|---|---:|---:|---:|
| `memory_check` | 25.423 µs | 0.064 µs | −99.7 % |
| `memory_check_estimate` | 25.376 µs | 0.070 µs | −99.7 % |
| find + limit=10 (sharded) | 138.148 µs | 13.715 µs | −90.1 % |
| find + limit=10 (shard direct) | 82.547 µs | 13.216 µs | −84.0 % |
| point `find_by_key` | 4.881 µs | 5.029 µs | unchanged (noise) |
| route | 0.131 µs | 0.073 µs | unchanged (noise) |
| count(`{}`), steady state | 0.113 µs | 0.075 µs | unchanged (noise) |
| filter+sort+limit=100 | 125.27 ms | 127.70 ms | unchanged (scan-bound) |

Gate-shaped `shard_bench` (same fixture, `sample=10`, 3 runs):

| Row | Before | After |
|---|---:|---:|
| `find_limit_10` | 0.123 ms | **0.017 ms** |
| `point p50` (n=10) | 0.005 ms | 0.005 ms |
| `point p95` (n=10) | 1.751 ms | 1.707 ms |
| `count` (first call) | 0.209 ms | 0.213 ms |
| `find_filter_sort` (100 rows) | 140.408 ms | 145.234 ms |

With `sample=1000` the point vector is stable: p50 0.005 ms, p95 0.005–0.006 ms,
p99 0.010 ms, before and after.

## Diagnosis of the five gate rows (no PASS claimed)

`data/appendix-b/shard-gate-1m.json` measured the sharded side with
`shard_bench data/perf-1m docs 10`. Two properties of that run make its ratios
non-transferable, and neither is fixed by a faster read path:

1. **Different fixture.** `/data/perf-1m` stats:
   `buckets=1959 data_bytes=265,746,512 id_bytes=55,960,000 sealed_bytes=263,335,999`
   for the same 10 shards / 1,000,000 rows. `data/comparable-1m` stats:
   `buckets=10 data_bytes=12,701,644 id_bytes=46,000,280 sealed_bytes=12,701,644`.
   That is 1959 open buckets and 265 B/row versus 10 open buckets and 12.7 B/row:
   a different storage state and a different document payload. The gate's
   0.032 ms point p50 is a property of *that* fixture (an unsealed bucket store),
   not of ten shards. `data/perf-1m` no longer exists, so the row cannot be
   re-run as it was measured.
2. **n = 10 for the point row.** `shard_bench` reports
   `point p95 = samples[(n*95)/100]`, which with `n = 10` is literally the
   **maximum of ten** samples — one cold page-fault on the first read of the
   fixture. Reproduced here: with `sample=10` this session measured
   `point p95 = 1.7 ms` while the same build with `sample=1000` measured
   `point p95 = 0.005–0.006 ms`. The gate's 15.973 ms "p95" is one sample, and
   the single-store baseline's 2.706443 ms p95 came from a different vector.

Exact residuals that remain (measured, not estimated):

| Row | Residual | Owner |
|---|---|---|
| point p50/p95 | coordinator below the ±1 µs run-to-run noise on a 5 µs read (routing 0.073–0.131 µs + metrics ≈ 0.15 µs); the rest is read transaction (1.7 µs) + `get` + JSON parse | format-level work, not shard-count work |
| find+limit | ~0 µs after the change (13.715 µs sharded vs 13.216 µs on one shard) | closed |
| filter+sort | 102.8 ms of 127.7 ms is the ten-shard parallel scan (one shard: 24.5 ms). Reducing it means scanning fewer documents (index/segment work), not coordinator work | T19d (index usage), not this session |
| count | steady state ≈ free; the *first* `count({})` in a process costs 21 µs/shard of cold columnar count cache (0.21 ms for 10 shards). The gate samples count once, i.e. it measured exactly that once-per-process cold fill | T19d |
| gate threshold | unchanged (`1.10x` targeted, `1.25x` scatter, `1.50x` p95, `2.00x` fail) | — |

## Not run / open

* Every 100M row: **NOT_RUN** (a 100M run is forbidden here; `data/shard-perf-write`
  was not opened).
* Root-cause re-measurement of gate-001..004 on `data/perf-1m`: **NOT_RUN**, the
  fixture is gone. A comparable pair must be produced from the T19f archive, not
  by rebuilding, and that is a separate decision.
* Standard-profile comparison: **not performed** (out of scope by the build
  rules); both phases above ran the same build and the same profile.
* Cold `count({})` per shard (21 µs) and the parallel `filter_sort` scan are
  untouched; both need a design decision (warm the count cache at open /
  push the filter into an index), not a scheduler tweak.
