# v0.39.0-rc.8 release gates

## Branch and tree

- Worktree: `/home/docker/worktrees/nono-release/release-rc8`
- Branch: `release/rc8`
- Base and tree: `ada4f03` (`merge: memory retention fix (malloc_trim watchdog)`),
  based on `release/0.39` at `ada4f03` (parent `50b190b` rc.7 gates docs).
- Host date: 2027-01-01 UTC (`date -u +%F`; host date differs from the
  2027-01-03 target in the task, actual host date used).
- Local toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`,
  `cargo 1.100.1 (3acc79c0c 2026-11-05)`, Python 3.13.5, Node v22.23.5.
- Release-prep commit: this branch's tip commit `release: prepare v0.39.0-rc.8 (versions, CHANGELOG, notes, gates)` on `release/rc8`.

## Commits merged

- `0248a89` — `fix(memory): trim glibc arena pages from the memory watchdog`
- `10dd068` — `fix(memory): harden watchdog trim scheduling and disabled-budget behavior`
- `ada4f03` — `merge: memory retention fix (malloc_trim watchdog)` (merge of
  `50b190b` and `10dd068`)

## Versions

| Artifact | Version |
|---|---|
| Cargo workspace (`Cargo.toml`, `Cargo.lock`) | `0.39.0-rc.8` |
| Python client (`client/pyproject.toml`, `client/nonodb.py`) | `0.39.0rc8` |
| npm client (`client/node/package.json`) | `0.39.0-rc.8` |

Cargo.lock has 5 NonoDB package entries (`nonodb-auth`, `nonodb-cli`,
`nonodb-client`, `nonodb-core`, `nonodb-daemon`) all updated to
`0.39.0-rc.8`; `cargo metadata --locked --no-deps` succeeds. `grep -RIn` for
`0.39.0-rc.7`/`0.39.0rc7` outside `target/`, `.git/`, `data/` finds only
historical `.pi/rc7-*` records and `CHANGELOG.md`.

## Validation (rc.8 prep tree, run locally)

- `cargo fmt --all -- --check` — PASS.
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — PASS.
- `cargo test --locked --all-targets --all-features` — PASS: 165 suites,
  1372 passed, 0 failed, 0 ignored.
- New/updated memory regressions covered by the above: allocator config
  parsing/clamping, trim interval defaults/clamps/disable, trim triggers
  (soft limit, baseline + 32 MiB, disabled budget, zero interval), synchronous
  baseline, watchdog cadence/throttle/re-sample, no-op backoff and
  re-baseline, allocator real child-process test (`memory_allocator` child
  asserts `1 passed; 0 failed` and `malloc_trim(0)` releases >32 MiB freed
  arena heap, about 100 MB retained in the child), `/metrics` JSON
  `trim_count`/`trim_attempts`/`trim_interval_ms`.
- `python3 -m compileall -q client scripts` — PASS.
- `python3 scripts/security_check.py` — PASS: 23 passed, 4 known hardening
  warnings, 0 failed (same warnings as rc.6: malformed-JSON envelope,
  operation-enum exposure, missing nosniff on `/healthz` and `/metrics`).
- `python3 scripts/find_memory_test.py` — PASS (`find_memory_test: ok`) after
  `cargo build --locked -p nonodb-daemon -p nonodb-cli`.
- `cargo metadata --locked --no-deps` — PASS.
- Version grep — PASS (no stale versions outside historical `.pi/` and
  `CHANGELOG.md`).
- `git diff --check` — PASS (verified before commit).
- Cross-target checks (musl, macOS, Windows) — NOT_RUN locally: those Rust
  toolchains/targets are unavailable; trim/`mallopt` are cfg-gated to
  `all(target_os = "linux", target_env = "gnu")` and compile as no-ops
  elsewhere. CI macOS/Windows jobs remain the cross-platform gate.

## Benchmark evidence

32-way concurrent time-series/read `find` burst on the Linux/glibc test host
(memory-retention test tree merged at `ada4f03`):

| Metric | Baseline (rc.7 behavior) | With watchdog trim |
|---|---|---|
| Peak RSS | ~661 MB | ~409-443 MB |
| End RSS | ~651-680 MB | ~262-275 MB |
| `resource_exhausted` responses | 4 | 0 |
| Trim counters | — | `trim_count=11`, `trim_attempts=11` |

The allocator child integration test independently demonstrates
`malloc_trim(0)` releasing freshly freed arena heap: over 32 MiB RSS drop
asserted, about 100 MB retained heap in the child (per commit `0248a89`).

## Docs changed (from memory-retention merge)

- `.env.example` — documents `NONODB_MEMORY_TRIM_MS`,
  `NONODB_MEMORY_ARENA_MAX`, `NONODB_MEMORY_MMAP_THRESHOLD` and
  `NONODB_MEMORY_DISABLE` trim semantics.
- `docs/operations.md` — configuration table entries and memory working-set
  guidance (triggers, backoff, disabled-budget behavior, startup warning for
  unapplied tuning).
- `docs/monitoring.md` — `/metrics` `memory` fields (`trim_count`,
  `trim_attempts`, `trim_interval_ms`) and post-burst RSS fallback guidance.
- Release-prep docs: `CHANGELOG.md`, `.pi/rc8-release-notes.md`,
  `.pi/rc8-gates.md`.

## Publish and deploy gates (COMPLETED — recorded 2027-01-01 UTC)

- Release workflow `v0.39.0-rc.8`: **PASS** — run `53190420346`
  (`https://github.com/essmos/nonodb/actions/runs/53190420346`), created
  19:49:12 UTC, completed 20:16:43 UTC. Jobs all success: Prepare release
  metadata, Test on Linux, Build linux-x86_64/macos-x86_64/windows-x86_64/
  macos-arm64, Publish GitHub release. Release `v0.39.0-rc.8` published at
  20:16:40 UTC as prerelease with the full tag body; all 8 assets present and
  verified (4 archives + 4 `.sha256`: linux-x86_64, macos-x86_64, macos-arm64,
  windows-x86_64). GitHub's auto-title duplicated the `v0.39.0-rc.8` prefix;
  title corrected post-publication to `v0.39.0-rc.8 - glibc arena trimming from
  the memory watchdog`.
- Docker image `ghcr.io/essmos/nonodb:0.39.0-rc.8`: **PASS** — run
  `53190420394` (`https://github.com/essmos/nonodb/actions/runs/53190420394`),
  completed 21:07:22 UTC; image digest
  `sha256:3216687a2277b890c3a1bcb956746c70a2ae01278cc401ef69c1964d0774a724`
  (labels: version `0.39.0-rc.8`, revision
  `321fd7e202dfe49075c8f708ddeabf8841128dd2`).
- CI main after merge: **PASS (attempt 3)** — commit
  `dafa64c356e469cb9b6cdd684bcb46ec068bce7f`, run `53190439964`
  (`https://github.com/essmos/nonodb/actions/runs/53190439964`). Final jobs
  all success: Build and test, MongoDB compatibility, Check macos-15, Check
  windows-latest, Build GUI. Attempts 1 and 2 failed only in the time-sensitive
  Python graph suite: attempt 1 `graph_test.py` generation mismatch; attempt 2
  `graph_jobs_test.py` job did not finish 100,000-node scan within its 20 s
  timeout (60,416/100,000). Both are pre-existing timing flakes, not a memory-fix
  regression: the rc.7 release binary reproduces the same 20 s timeout locally
  on this host. Attempt 3 passed all jobs. No code change was required for rc.8.
- Docs CI: no separate docs workflow exists in `.github/workflows` (CI, Docker,
  LiveAPISec, PyPI, Release); docs tests run in CI's Build and test job and in
  the rc.8 release gates above.
- LiveAPISec main: **CONFIG PASS / EXTERNAL SCAN SKIPPED** — run
  `53192372346` (`https://github.com/essmos/nonodb/actions/runs/53192372346`)
  on `dafa64c356e469cb9b6cdd684bcb46ec068bce7f`. `Check LiveAPISec
  configuration` succeeded, but `External API scan` was **skipped** because
  `LIVEAPISEC_API_KEY` is not configured (workflow log: `LIVEAPISEC_API_KEY is
  not configured; skipping external scan.`). No scan ID, tests, or findings
  exist; workflow conclusion `success` is NOT a scan PASS. (rc.7 had an expired
  key failure; on rc.8 the secret is unconfigured.) Reconfigure the external
  key and rerun the workflow manually for a real scan.
- Tag/push verification: **PASS** — annotated tag `v0.39.0-rc.8` object
  `3340dcc343ede2e9c3dc38329651c266546b8603`, target commit
  `321fd7e202dfe49075c8f708ddeabf8841128dd2`; tag created with `git tag -a
  v0.39.0-rc.8 -F .pi/rc8-release-notes.md --cleanup=verbatim` and
  `git cat-file tag` confirmed full body. `upstream` (essmos/nonodb) now has
  `release/0.39` at `321fd7e`, tag `v0.39.0-rc.8` at tag object `3340dcc`, and
  `main` at merge commit `dafa64c356e469cb9b6cdd684bcb46ec068bce7f`
  (`Merge release/0.39 (v0.39.0-rc.8) into main`).
- Production deploy: **PASS** — pre-deploy snapshot saved in
  `.pi/rc8-deploy/pre-inspect.json`; previous container image
  `ghcr.io/essmos/nonodb:0.39.0-rc.5` (image ID/digest
  `sha256:27030742c4055c591f9fea45dbb0a58221923e8014724dc2f9e5680086f31fb1`,
  healthy, running). `/home/docker/mt5/docker-compose.yml` line 233 updated
  from rc.5 to rc.8 (backup `docker-compose.yml.bak-rc5-2027-01-01`), then
  `docker compose -f /home/docker/mt5/docker-compose.yml -p mt5 up -d --no-deps
  nonodb` recreated the container at 21:18:08 UTC.
  Post-deploy: image `ghcr.io/essmos/nonodb:0.39.0-rc.8` digest
  `sha256:3216687a2277b890c3a1bcb956746c70a2ae01278cc401ef69c1964d0774a724`;
  status `running`, health `healthy` (`nonodb-cli ready` -> `ok: true`,
  `storage: true`, `writer: true`, `lease_valid: true`, `sharded.enabled:
  false`, `failed_shards: 0`, `missing_shards: 0`); `GET /healthz` ->
  `{"ok":true}`; env identical to pre-deploy (6 vars including
  `NONODB_AUTH_FILE`, `NONODB_DATA`, `NONODB_SOCK`, `NONODB_TCP`, `RUST_LOG`),
  mount bindings identical (`/home/docker/mt5/db/nonodb-auth -> /etc/nonodb`,
  `/home/docker/mt5/db/nonodb -> /var/lib/nonodb`, rw), port
  `127.0.0.1:7878->7878`, network `mt5_default`, memory limits
  `1610612736`/`3221225472`, restart `unless-stopped`, healthcheck and logging
  config identical; version label `0.39.0-rc.8`. Logs show only pre-existing
  volume-guard/TLS warnings (no errors, no `resource_exhausted`). Resource
  snapshot: `docker stats` 20 MiB / 1.5 GiB, 1.02% CPU; `/proc/1/status`
  `VmRSS: 73424 kB`, `RssAnon: 4996 kB`.
- Rollback command: revert compose image and recreate:
  `cp -a /home/docker/mt5/docker-compose.yml.bak-rc5-2027-01-01
  /home/docker/mt5/docker-compose.yml && docker compose -f
  /home/docker/mt5/docker-compose.yml -p mt5 up -d --no-deps nonodb`.
  Target rollback image `ghcr.io/essmos/nonodb:0.39.0-rc.5` digest
  `sha256:27030742c4055c591f9fea45dbb0a58221923e8014724dc2f9e5680086f31fb1`
  is still present locally. Rollback drill NOT_RUN (deliberately not
  disrupting production).
- Post-publication GitHub Release body update: **DONE** — `.pi/rc8-gates.md`
  and `.pi/rc8-release-notes.md` updated with run IDs, digest, LiveAPISec
  actual status, production deploy and rollback; committed to `release/0.39`,
  pushed to `upstream`, and synced to `upstream/main`; GitHub Release body
  updated with `gh release edit --notes-file` preserving full notes plus the
  post-publication section.

## NOT_RUN / DEFERRED

- Cross-target builds/tests: musl, macOS x86_64/arm64, Windows x86_64 —
  NOT_RUN locally (toolchains unavailable; cfg-gated no-op code); covered by
  the green release/CI matrix after push.
- LiveAPISec external scan — NOT_RUN: `LIVEAPISEC_API_KEY` is not configured;
  config check only (no scan ID/tests/findings).
- Rollback drill — NOT_RUN; rollback command/digest recorded above.
- Live MongoDB/GUI/encrypted-host drills — NOT_RUN in this environment
  (carried from rc.5 known limitations).
- Known CI timing flakes (`graph_test.py` generation check,
  `graph_jobs_test.py` 20 s scan timeout) — observed on attempts 1/2 and
  reproduced with rc.7 binary locally; not fixed in rc.8 (follow-up noted for
  rc.9 or later).
