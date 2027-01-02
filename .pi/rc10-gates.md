# v0.39.0-rc.10 release gates

## Branch and tree

- Worktree: `/home/docker/worktrees/nono-release/index-v6`
- Branch: `feat/0.39-index-format-v6`
- Base: `upstream/release/0.39` at `c9fd88c` (rc.9 publication docs);
  branch is 2 commits ahead before release prep (`d7448e3`, `56cf248`).
- Pre-prep HEAD: `56cf248` (`fix(index): address format v6 review findings`).
- Host date: 2027-01-02 UTC (`date -u` at verification: 13:22:45 UTC).
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, `cargo 1.100.1
  (3acc79c0c 2026-11-05)`, Python 3.13.5, Node v22.23.5.
- Release-prep commit: `795eadc` (`release: prepare v0.39.0-rc.10 (versions,
  CHANGELOG, notes, gates)`), which staged/committed this file.
- Tag/push/deploy: NOT performed by release prep; orchestrator performs after
  review. Nothing pushed, tagged, released, deployed, or migrated in prep.

## Commits merged

- `d7448e3` — `feat(index): add format v6 compact ids and variable numeric keys`
  (format-6 compact tagged `_id` suffix + length trailer, empty non-covering
  values, variable-length prefix-free order-preserving numeric encoding,
  `FORMAT_VERSION = 6`, old-index skip/hint/rebuild behavior, lookup stats,
  docs, tests).
- `56cf248` — `fix(index): address format v6 review findings` (review fixes:
  sharded `create_index` old-format rebuild with rebuilt-shard reporting on
  partial failure; id-only format-6 lookup `bytes_read`; append compact ids/
  numeric keys in place; docs qualification for non-geo time-series posting
  indexes, hint error, and pre-1.0 codec signatures; tests for long/empty ids,
  legacy compact columnar v5, legacy time-series posting, sharded rebuild/
  partial rollback, id-only lookup stats).
- Inherited release work in branch history: `c9fd88c` and earlier rc.9 release
  prep/publication commits, rc.9 feature commits (`b42a160`, `5c5c23a`,
  `0472714`, `494538e`, `0d46b1b`), rc.8 memory-watchdog commits
  (`0248a89`, `10dd068`, `ada4f03`), and rc.6/rc.7 history.

## Review history

- Feature branch restored to a clean feature base by orchestrator; reviewer
  round 2: **APPROVE** on the feature work.
- Review findings addressed in `56cf248` (`fix(index): address format v6 review
  findings`): sharded old-format rebuild/partial-failure reporting, id-only
  lookup stats, in-place append allocation reduction, format-6 docs
  qualification for non-geo time-series posting indexes, hint error and
  pre-1.0 codec signature upgrade notes, and additional regression tests.
- Full `cargo test --locked --all-targets --all-features` on `56cf248`:
  **166 blocks, 1412 passed, 0 failed, 0 ignored** (known orchestrator/worker
  gate result). Release prep changes only version metadata, CHANGELOG, and
  `.pi` release docs (no Rust or client source); orchestrator re-runs the full
  gate on the release-prep commit.

## Versions

| Artifact | Version |
|---|---|
| Cargo workspace (`Cargo.toml`, `Cargo.lock`) | `0.39.0-rc.10` |
| Python client (`client/pyproject.toml`, `client/nonodb.py`) | `0.39.0rc10` |
| npm client (`client/node/package.json`) | `0.39.0-rc.10` |

`Cargo.lock` has 5 NonoDB package entries (`nonodb-auth`, `nonodb-cli`,
`nonodb-client`, `nonodb-core`, `nonodb-daemon`) all updated to
`0.39.0-rc.10`; `PATH=/root/.cargo/bin:$PATH cargo metadata --locked --no-deps`
succeeds. Version grep sanity (`grep -RIn` excluding `target/`, `.git/`,
`data/`, `.pi/`, and `CHANGELOG.md`) found no stale
`0.39.0-rc.9`/`0.39.0rc9`; the only `0.39.0-rc.10`/`0.39.0rc10` occurrences
outside `CHANGELOG.md` and `.pi/rc10-*` are the version files listed above
(`Cargo.toml`, `Cargo.lock`, `client/pyproject.toml`, `client/nonodb.py`,
`client/node/package.json`); `CHANGELOG.md` also contains rc.10 entries.

## Validation (known local gates)

Results from `56cf248` (full suite) and release-prep checks; `PATH=/root/.cargo/bin:$PATH`:

- `cargo fmt --all -- --check` — PASS.
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — PASS.
- `cargo test --locked --all-targets --all-features` — PASS: 166 blocks, 1412
  passed, 0 failed, 0 ignored (on `56cf248`; not re-run in release prep —
  orchestrator re-runs after the release-prep commit).
- `python3 -m compileall -q client scripts` — PASS.
- `python3 scripts/security_check.py` — PASS: 23 passed, 4 known hardening
  warnings, 0 failed (malformed-JSON envelope, operation-enum exposure, missing
  nosniff on `/healthz` and `/metrics`; same as rc.9).
- `cargo test -p nonodb-cli --bin nonodb-cli --locked "docs::tests::"` — PASS:
  3 passed, 0 failed, 0 ignored.
- `cargo metadata --locked --no-deps` — PASS (re-run in release prep after
  version bumps).
- Version grep sanity — PASS (re-run in release prep; no stale `0.39.0-rc.9`/
  `0.39.0rc9` outside historical `.pi/rc9-*` and `CHANGELOG.md`).
- `git diff --check` — PASS (re-run in release prep after edits; see final
  check below).
- `nonodb-daemon --version` / `nonodb-cli --version` — NOT_RUN intentionally:
  daemon starts the server on `--version` and hangs (same as rc.9).
- Cross-target checks (musl, macOS, Windows) — NOT_RUN locally: those
  toolchains are unavailable; release/CI matrix is the cross-platform gate.
- Test coverage added/updated by the feature/review commits: format-6 compact
  string/ObjectId ids and trailer boundary (including long string ids and empty
  string ids on a columnar collection), weird ids and ranges/covering/reindex
  on standard format 6, format-5 standard/columnar legacy index skip then
  reindex and size shrink, legacy format-5 unique index ignored until reindex,
  legacy compact-columnar v5 index skip/rebuild, legacy non-geo time-series
  posting index skip/rebuild, single `create_indexes` identical-definition
  rebuild, sharded `create_index` rebuild on every shard and partial-rebuild
  failure reporting, id-only lookup stats (`bytes_read`) matching sharded, and
  compact codec append-in-place/malformed-key behavior.

### Final check after release-prep edits

- Re-run after edits: `git diff --check`, `git diff --cached --check`, version
  grep sanity, and `cargo metadata --locked --no-deps` (recorded below in the
  final response/commit). Only version metadata, `CHANGELOG.md`, and `.pi/rc10-*`
  files changed; no Rust or client source touched, so the `56cf248` full test
  result remains the source-equivalent full-suite evidence.

## Benchmark proof summary and provenance

Benchmark run on a **copy of the `adinteligence` backup** (no production
migration, no production deploy). Indexes were rebuilt in format 6 on the copy;
collection records were unchanged. No separate proof markdown file is committed
for rc.10; exact numbers from the rc.10 benchmark run are recorded here and in
`.pi/rc10-release-notes.md` / `CHANGELOG.md`.

Storage (index bytes):

| Collection / scope | Before (format 5) | After (format 6) | Change |
|---|---:|---:|---:|
| `pipelineruns` indexes | 250,712,064 B | 166,580,224 B | -33.6% |
| `openailogs` indexes | 21,000,192 B | 10,891,264 B | -48.1% |
| All indexes | 304,660,480 B | 199,622,656 B | -34.5% |

Query latency (steady state):

- p50/p95 for steady-state point/range benchmark queries were unchanged and
  sub-millisecond (excluding the 1000-document `find` below, which is a few ms).
- `find` with projection equality over `limit(1000)`: p50 3.412 -> 2.239 ms.
- Cold first query pays bucket decode cache time (~9 s `pipelineruns`, ~2.4 s
  `openailogs`); unchanged by format 6 and pre-existing.
- Records: unchanged (no document content or count change observed).

Methodology and caveats:

- Single-process benchmark on a copy of the `adinteligence` backup; **not
  concurrent and not sharded**. Only index-size and steady-state query latency
  are measured; no production migration was done for rc.9 or rc.10.
- `pipelineruns` and `openailogs` are the largest indexed collections on the
  backup; "all indexes" is the total across the backup copy (not the sum of the
  two listed collections). The benchmark proves storage/steady-state behavior
  on the copy, not production cluster or concurrent behavior.
- Related pre-existing limitations remain: `reindex` returns `invalid_id` for
  collections whose `_id` is neither string nor ObjectId (`contactmessages`/
  `scheduler_jobs` observed); time-series `posting_bounds` uses a `0xFF`
  upper-bound sentinel; aggregate `$group` on segment-backed collections
  requires the filtered sidecar; cold first-query bucket cache ~9 s/~2.4 s.

## Publication and deploy gates (PENDING — pre-publication)

All entries in this section are placeholders recorded at release-prep time;
update after tag push/publication. Nothing below has been performed yet.

- Release workflow `v0.39.0-rc.10`: **PENDING** — run/URL/created/completed
  times, job results, published prerelease title/body, and all 8 assets
  (`nonodb-v0.39.0-rc.10-{linux-x86_64.tar.gz,macos-x86_64.tar.gz,
  macos-arm64.tar.gz,windows-x86_64.zip}` + 4 `.sha256`) to be recorded.
- Docker image `ghcr.io/essmos/nonodb:0.39.0-rc.10`: **PENDING** — workflow
  run, completion time, image digest, and labels to be recorded. Build/publish
  not run in prep.
- CI on merged `main`: **PENDING** — merge commit, run URL, and job results
  (Build and test, MongoDB compatibility, macOS, Windows, GUI) to be recorded.
  Watch for the pre-existing timing-sensitive `graph_jobs_test.py` 20 s scan
  timeout and the parallel `NONODB_RESHARD_STOP_PHASE` env test race.
- Docs CI: no separate docs workflow exists in `.github/workflows` (CI, Docker,
  LiveAPISec, PyPI, Release); docs tests run in CI Build and test and passed in
  local gates (3 passed).
- LiveAPISec external scan: **PENDING / NOT_RUN pre-publication** — manual
  `workflow_dispatch` on `main` after merge; record workflow run URL, commit,
  scan ID, tests run, findings, and report artifact. Note: the local CLI key
  used for rc.9 expires 2027-01-03T12:26:04Z; renew `LIVEAPISEC_API_KEY` before
  expiry before running the rc.10 scan.
- Tag/push verification: **PENDING** — annotated tag `v0.39.0-rc.10` object and
  target commit, `git tag -a v0.39.0-rc.10 -F .pi/rc10-release-notes.md
  --cleanup=verbatim` verification of full body/sections, and `upstream`
  branch/tag state to be recorded. Release prep must not push or tag.
- Production deploy: **PENDING** — not performed in prep. Expected orchestrator
  flow: stop daemon / backup per runbook, update
  `/home/docker/mt5/docker-compose.yml` from rc.9 image to rc.10 digest, run
  `docker compose -f /home/docker/mt5/docker-compose.yml -p mt5 up -d --no-deps
  nonodb`, verify health/ready/stats/logs. No production collection reindex or
  migration is planned/performed for rc.10 (format-6 rebuild requires explicit
  operator reindex after backup); record actual deploy result after
  publication.
- Rollback target: previous rc.9 image
  `ghcr.io/essmos/nonodb@sha256:676144d9cec447c47e7df8a22fc2aa7c34f4892841223a97c91be9d37b4d1ffe`.
  Command pattern after recording a pre-deploy backup of the compose file:
  `cp -a /home/docker/mt5/docker-compose.yml.bak-rc9-<date>
  /home/docker/mt5/docker-compose.yml && docker compose -f
  /home/docker/mt5/docker-compose.yml -p mt5 up -d --no-deps nonodb`. Rollback
  drill NOT_RUN (avoid production disruption).
- Post-publication notes: `.pi/rc10-gates.md` and `.pi/rc10-release-notes.md`
  are to be updated with real publication/LiveAPISec/deploy results, and the
  GitHub Release body refreshed from the notes file after publication.

## NOT_RUN / DEFERRED

- Cross-target builds/tests: musl, macOS x86_64/arm64, Windows x86_64 —
  NOT_RUN locally (toolchains unavailable); covered by release/CI matrix after
  tag push.
- Release workflow and 8 release assets — NOT_RUN / PENDING pre-publication
  (built after tag push).
- Docker image build/publish — NOT_RUN / PENDING.
- CI on merged `main` — NOT_RUN / PENDING.
- LiveAPISec external scan for rc.10 — NOT_RUN / PENDING pre-publication; the
  rc.9 scan passed (run `53279400733`, scan ID `6b38c5a116ceab0c7c299dae`, 404
  tests, findings info 5 / low 9) and its exported CLI key expires
  2027-01-03T12:26:04Z; renew before expiry.
- Production deploy of rc.10 — NOT_RUN / PENDING.
- Rollback drill — NOT_RUN; rc.9 image digest and command pattern recorded
  above.
- Production collection reindex/migration for format 6 or rc.9 raw rows —
  NOT performed (backup copy only; no production migration was done for rc.9 or
  rc.10).
- Live MongoDB/GUI/encrypted-host drills — NOT_RUN in this environment (carried
  from rc.5 known limitations).
- Pre-existing timing-sensitive Python graph CI flakes (`graph_test.py`,
  `graph_jobs_test.py` 20 s timeout) and parallel `NONODB_RESHARD_STOP_PHASE`
  env test race remain tracked separately; not changed in rc.10.
- Full `cargo test` on the release-prep commit — NOT_RUN in prep by task scope;
  orchestrator re-runs after commit. Full suite on source-equivalent `56cf248`:
  166 blocks, 1412 passed, 0 failed.
