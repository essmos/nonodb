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
- LiveAPISec external scanning failed because the external
  `LIVEAPISEC_API_KEY` expired: the configuration check passed, but the
  external API scan returned `Unauthorized: API key expired`. This is not a
  scan PASS.

### Full changelog

https://github.com/essmos/nonodb/compare/v0.39.0-rc.7...v0.39.0-rc.8

### LiveAPISec.com

**FAILED — EXTERNAL SCAN: API KEY EXPIRED (NOT A SCAN PASS).**

- Latest workflow run: `53199240225`
  (`https://github.com/essmos/nonodb/actions/runs/53199240225`), triggered by
  the post-merge `main` run for commit
  `dafa64c356e469cb9b6cdd684bcb46ec068bce7f`.
- Jobs: `Check LiveAPISec configuration` — success; `External API scan` —
  **failure**: `Unauthorized: API key expired` (external secret
  `LIVEAPISEC_API_KEY`; 72 endpoints found, 1,007 Rust files scanned).
- Status: **FAILED — external secret expired** (workflow conclusion
  `failure`).
- Scan ID: N/A (scan failed during authenticated push/setup)
- Tests run / findings: none (request rejected with HTTP authorization error)

Context: Two earlier runs (`53192372346`, `53195200070`) skipped the external
scan while `LIVEAPISEC_API_KEY` was unconfigured; the latest run
`53199240225` had the secret present but expired, reproducing the same
`Unauthorized: API key expired` external-secret failure as on v0.39.0-rc.7.
No code change is implicated. Renew `LIVEAPISEC_API_KEY` and rerun the workflow
manually to obtain a real external scan PASS.

### Post-publication verification and deployment (added after tag)

This section records post-tag operations; the annotated tag body above remains
immutable as originally created.

- Release workflow `v0.39.0-rc.8`: PASS — run `53190420346`, published
  2027-01-01 20:16:40 UTC, all 8 assets present (4 archives + 4 `.sha256`).
  Auto-generated GitHub title was corrected to `v0.39.0-rc.8 - glibc arena
  trimming from the memory watchdog`.
- Docker image workflow: PASS — run `53190420394`, completed 21:07:22 UTC;
  published image `ghcr.io/essmos/nonodb@sha256:3216687a2277b890c3a1bcb956746c70a2ae01278cc401ef69c1964d0774a724`.
- CI on merged `main` (`dafa64c`): PASS on attempt 3 (run `53190439964`).
  Attempts 1 and 2 failed only on pre-existing timing-sensitive Python graph
  tests (`graph_test.py` generation mismatch; `graph_jobs_test.py` 20 s
  timeout at 60,416/100,000 nodes). The rc.7 binary reproduces the same
  `graph_jobs_test.py` timeout locally, so this is not a memory-fix
  regression; attempt 3 passed all jobs. No rc.8 code change was required.
- Production container `nonodb` deployed to `0.39.0-rc.8` at 21:18:08 UTC via
  `/home/docker/mt5/docker-compose.yml` (`docker compose ... up -d --no-deps
  nonodb`), preserving all mounts, env, port `127.0.0.1:7878->7878`, network
  `mt5_default`, memory limits 1536 MiB / 3072 MiB swap, restart
  `unless-stopped`, healthcheck and logging config. Verify: health `healthy`,
  `nonodb-cli ready` `ok: true` (`storage`, `writer`, `lease_valid` true),
  `/healthz` `{"ok":true}`, logs only pre-existing volume-guard/TLS warnings,
  no errors or `resource_exhausted`; `docker stats` 20 MiB / 1.5 GiB,
  `VmRSS 73424 kB`, `RssAnon 4996 kB`.
- Rollback (previously recorded rc.5 image
  `ghcr.io/essmos/nonodb@sha256:27030742c4055c591f9fea45dbb0a58221923e8014724dc2f9e5680086f31fb1`):
  `cp -a /home/docker/mt5/docker-compose.yml.bak-rc5-2027-01-01
  /home/docker/mt5/docker-compose.yml && docker compose -f
  /home/docker/mt5/docker-compose.yml -p mt5 up -d --no-deps nonodb`.
  Rollback drill was not run to avoid disrupting production.
