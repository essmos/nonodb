## v0.39.0-rc.8 - glibc arena trimming from the memory watchdog

NonoDB 0.39.0-rc.8 fixes the 0.39 memory-retention incident where freed glibc
per-thread arena pages stayed in anonymous RSS after concurrent read bursts,
eventually crossing the hard memory guard and returning HTTP 422
`resource_exhausted`. The memory watchdog now returns freed arena pages to the
OS with `malloc_trim(0)`. It inherits all v0.39.0-rc.7 changes (including
v0.39.0-rc.6 issue #56 columnar compaction fixes: online `compact_collection`,
automatic sharded columnar maintenance, segment compaction/GC hardening, CLI
multi-database `compact`, docs) and all earlier v0.39 prerelease changes.

### Fixes

- **Watchdog calls glibc `malloc_trim(0)`.** On Linux/glibc
  (`cfg(all(target_os = "linux", target_env = "gnu"))`) the memory watchdog
  calls `malloc_trim(0)` when anonymous RSS is at or above the soft limit or at
  least 32 MiB above the startup baseline. It runs only on the watchdog thread,
  holds no database or cache locks, and is a no-op on non-glibc/non-Linux
  targets. Immediately after the trim the watchdog re-samples RSS so guard
  checks and metrics observe the returned pages without waiting for another tick.
- **Configurable trim cadence.** `NONODB_MEMORY_TRIM_MS` sets the minimum
  interval between trim attempts, default `1000` ms; `0` disables trimming.
  Non-zero values are clamped to 100 ms-60 s. Trimming is independent of the
  budget pressure checks: `NONODB_MEMORY_DISABLE=1` disables only the memory
  budget/pressure checks, and the watchdog still samples RSS and trims while
  `NONODB_MEMORY_TRIM_MS > 0`. To disable both budget checks and trimming, set
  `NONODB_MEMORY_DISABLE=1` and `NONODB_MEMORY_TRIM_MS=0`.
- **Synchronous baseline and no-op backoff.** The initial RSS baseline is taken
  synchronously in `memory::global()` before the watchdog thread or the async
  runtime starts. Successful trims (`trim_count`) and all attempts
  (`trim_attempts`) are tracked separately. A trim counts as progress only when
  `malloc_trim` reports released pages and RSS fell by at least 1 MiB; after a
  no-progress attempt the next trim backs off exponentially (up to 60 s), and
  after two consecutive no-progress trims the excess-RSS reference is
  re-baselined to the stabilized RSS so a legitimately steady live heap is not
  walked on every interval.
- **Memory metrics.** `GET /metrics` under `memory` now exposes `trim_count`,
  `trim_attempts` and `trim_interval_ms`, in addition to the existing budget
  and pressure fields.
- **Optional glibc allocator tuning.** Startup `mallopt` knobs
  `NONODB_MEMORY_ARENA_MAX` (`M_ARENA_MAX`) and
  `NONODB_MEMORY_MMAP_THRESHOLD` (`M_MMAP_THRESHOLD`, byte suffixes accepted,
  clamped to 64 KiB-32 MiB; 16 MiB maximum on 32-bit) are available but unset by
  default. Low arena caps are not enabled by default because benchmarking showed
  allocator lock contention and request timeouts at low caps. The daemon applies
  requested tuning at startup before runtime/worker threads exist and logs a
  warning when a requested `mallopt` is unsupported or fails.
- **Startup ordering.** `configure_allocator()` runs before the Tokio runtime
  and thread pool are built, followed by `memory::global()` so the RSS baseline
  and watchdog are established at startup rather than on the first `/metrics`
  request.
- **Docs and tests.** `.env.example`, `docs/operations.md` and
  `docs/monitoring.md` document trimming, triggers, backoff, disabled-budget
  semantics and the optional allocator knobs. Unit tests cover allocator/trim
  config parsing and clamping, trim triggers (soft limit, baseline excess,
  disabled budget, zero interval), watchdog cadence/throttle/re-sample,
  no-op backoff/re-baseline, and the metric fields. An integration test spawns
  a real child process that configures `M_ARENA_MAX=64` and `1M`
  `M_MMAP_THRESHOLD`, verifies the child runs exactly one test, and proves
  `malloc_trim(0)` releases freshly freed arena heap (over 32 MiB RSS drop;
  about 100 MB of retained heap in the child). A 32-way concurrent `find`
  benchmark on Linux/glibc reduced peak RSS to about 409-443 MB and end RSS to
  about 262-275 MB with `trim_count=11`/`trim_attempts=11`, versus baseline
  peak about 661 MB and end about 651-680 MB with 4 `resource_exhausted`
  responses.

### Breaking changes and upgrade notes

- No breaking API, storage, wire or CLI changes. Defaults preserve the existing
  behavior apart from enabling Linux/glibc arena trimming by default (with the
  default 1000 ms interval); memory budgets, ratios, limits and allocator
  defaults are unchanged.
- No new required environment variables or configuration. The new
  `NONODB_MEMORY_TRIM_MS`, `NONODB_MEMORY_ARENA_MAX` and
  `NONODB_MEMORY_MMAP_THRESHOLD` variables are optional.
- Trimming is enabled by default on Linux/glibc only. On other platforms it is
  a no-op, and `NONODB_MEMORY_ARENA_MAX`/`NONODB_MEMORY_MMAP_THRESHOLD` report
  unsupported/unapplied with a startup warning if requested.
- If you explicitly rely on `NONODB_MEMORY_DISABLE=1` to stop all memory
  watchdog work, note that it now disables only budget/pressure checks; set
  `NONODB_MEMORY_TRIM_MS=0` as well to disable trimming.
- See `docs/operations.md` and `docs/monitoring.md` for the new metrics and
  operational guidance.

### Configuration and documentation

| Variable | Default | Behavior |
|---|---|---|
| `NONODB_MEMORY_TRIM_MS` | `1000` | Minimum interval in ms between watchdog `malloc_trim(0)` attempts when RSS >= soft limit or >= baseline + 32 MiB; `0` disables; clamped 100-60000; glibc/Linux only; still runs with `NONODB_MEMORY_DISABLE=1` |
| `NONODB_MEMORY_ARENA_MAX` | unset | Optional startup `mallopt(M_ARENA_MAX, N)`; not set by default; glibc/Linux only |
| `NONODB_MEMORY_MMAP_THRESHOLD` | unset | Optional startup `mallopt(M_MMAP_THRESHOLD, bytes)`; byte suffixes accepted; clamped 64 KiB-32 MiB (16 MiB on 32-bit); glibc/Linux only |
| `NONODB_MEMORY_DISABLE` | unset | Disables budget/pressure checks only; allocator trimming still runs unless `NONODB_MEMORY_TRIM_MS=0` |

New `/metrics` `memory` fields: `trim_count`, `trim_attempts`,
`trim_interval_ms`.

Documentation changed: `.env.example`, `docs/operations.md` (configuration
table and memory working-set guidance), `docs/monitoring.md` (metrics and
post-burst RSS expectations).

### Validation

- `cargo fmt --all -- --check` — PASS.
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — PASS.
- `cargo test --locked --all-targets --all-features` — PASS: 165 suites,
  1372 passed, 0 failed, 0 ignored.
- `python3 -m compileall -q client scripts` — PASS.
- `python3 scripts/security_check.py` — PASS: 23 passed, 4 known hardening
  warnings, 0 failed.
- `python3 scripts/find_memory_test.py` — PASS.
- `cargo metadata --locked --no-deps` — PASS.
- `git diff --check` — PASS; version grep found no stale `0.39.0-rc.7` /
  `0.39.0rc7` outside historical `.pi/` release records and `CHANGELOG.md`.
- Cross-target checks (musl, macOS, Windows) — NOT_RUN locally: those
  toolchains are unavailable; trim/`mallopt` paths are cfg-gated to
  Linux/glibc and covered as no-ops elsewhere.

Full details: `.pi/rc8-gates.md`.

### Release assets

- `nonodb-v0.39.0-rc.8-linux-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.8-macos-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.8-macos-arm64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.8-windows-x86_64.zip` and `.sha256`

### Known limitations

- Watchdog trimming uses `malloc_trim(0)` and is Linux/glibc only; on other
  targets it is a no-op and glibc arena retention is unchanged.
- `malloc_trim(0)` returns freed heap pages to the OS; it does not shrink LMDB
  `data.mdb` files. Reclaiming LMDB disk space still requires stopping the
  daemon and running offline `nonodb-cli compact`.
- Trimming is triggered only when anonymous RSS is at/above the soft limit or
  32 MiB above the startup baseline, and is rate-limited with backoff; it is
  not a general memory cap and does not replace the existing hard memory guard.
- Inherited v0.39.0-rc.7/v0.39.0-rc.6 limitations are unchanged: online segment
  GC waits `NONODB_COLUMNAR_SEGMENT_GC_GRACE_SECS` (default 3600) and cannot
  detect a reader holding an LMDB snapshot longer than that grace; automatic
  sharded columnar compaction runs synchronously on that database's maintenance
  thread and holds the affected shard write transaction; native time-series
  and field-vault collections are not compacted by `compact_collection`; and the
  remaining rc.5 limitations apply (no rebalancing or cross-shard transactions,
  offline/per-collection migration, time-series string-only `_id`, live
  MongoDB/GUI/encrypted-host drills NOT_RUN in this environment).
- LiveAPISec external scanning is pending post-publication status because the
  external `LIVEAPISEC_API_KEY` secret was expired during rc.7 verification.

### Full changelog

https://github.com/essmos/nonodb/compare/v0.39.0-rc.7...v0.39.0-rc.8

### LiveAPISec.com

**PENDING — post-publication workflow run and scan not available at release-prep
time. This section is a draft placeholder and must NOT be read as a PASS.**

- Workflow run: PENDING (fill actual run ID after tag/push)
- Commit: PENDING (fill published commit SHA)
- Status: PENDING / NOT_RUN
- Scan ID: PENDING
- Tests run / findings: PENDING

Context: On v0.39.0-rc.7, the configuration check passed but the external API
scan failed with `Unauthorized: API key expired` (external secret
`LIVEAPISEC_API_KEY`; no code change implicated). After publication, update this
section with the actual workflow run, commit, status and scan ID. If the secret
is still expired, record `FAILED — external secret LIVEAPISEC_API_KEY expired`
rather than claiming PASS.
