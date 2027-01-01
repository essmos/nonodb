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

## Publish and deploy gates (PENDING — orchestrator fills after tag/push)

- Release workflow `v0.39.0-rc.8`: PENDING — run ID, status, 4 archives + 4
  `.sha256` assets verified, prerelease body contains full notes from
  `.pi/rc8-release-notes.md`.
- Docker image `ghcr.io/essmos/nonodb:0.39.0-rc.8`: PENDING — workflow run ID,
  status, image digest.
- CI main after merge: PENDING — commit SHA, run ID, job statuses (Build and
  test, MongoDB compatibility, macOS, Windows, GUI).
- Docs CI: PENDING — run ID/status.
- LiveAPISec main: PENDING — workflow run ID, commit, status, scan ID, tests
  run, findings; external `LIVEAPISEC_API_KEY` was expired on rc.7, record
  external-secret failure if still expired (see
  the LiveAPISec.com section of `.pi/rc8-release-notes.md`).
- Tag/push verification: PENDING — annotated tag `v0.39.0-rc.8` created with
  `git tag -a v0.39.0-rc.8 -F .pi/rc8-release-notes.md --cleanup=verbatim`;
  verify `git cat-file tag` body contains all sections; push `release/0.39`
  and tag to `upstream`; merge to `upstream/main`; verify remote refs.
- Production deploy: PENDING — pre-deploy `docker inspect nonodb` snapshot
  (image/digest, mounts, env, ports, network, memory limits, restart policy,
  healthcheck), new digest, post-start checks (`health=healthy`, version,
  logs, data/sync_meta integrity, `RssAnon`/`docker stats`, no
  `resource_exhausted`).
- Rollback command: PENDING — previous image/tag/digest recorded before deploy
  (expected rollback tag `ghcr.io/essmos/nonodb:0.39.0-rc.7` plus its digest
  verified at deploy time).
- Post-publication GitHub Release body update: PENDING — append gates/run IDs
  while preserving full notes, commit updated `.pi/rc8-gates.md`, sync
  `upstream/main`, clean `target/` and temporary files, verify disk.

## NOT_RUN / DEFERRED

- Cross-target builds/tests: musl, macOS x86_64/arm64, Windows x86_64 —
  NOT_RUN locally (toolchains unavailable; cfg-gated no-op code); covered by
  CI matrix after push.
- CI on the release-prep commit / merged main — NOT_RUN until push.
- Release workflow and asset checksum verification — NOT_RUN until tag/push.
- Docker image build/digest — NOT_RUN until publish.
- Docs CI — NOT_RUN until publish.
- LiveAPISec scan — NOT_RUN/PENDING; external secret was expired on rc.7.
- Production container deploy and post-deploy health/RSS verification —
  DEFERRED to orchestrator after green Release + Docker + CI.
- Rollback drill — DEFERRED; rollback command/digest to be recorded before
  deploy.
- Live MongoDB/GUI/encrypted-host drills — NOT_RUN in this environment
  (carried from rc.5 known limitations).
