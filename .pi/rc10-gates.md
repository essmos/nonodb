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
- Follow-up docs commits: `5e56d05` (`docs(release): correct rc10 benchmark
  wording and record release-prep commit`) and `50c1e12` (`docs(release):
  correct rc10 version-grep scope wording`); final tag target is `50c1e12`.
- Tag/push/deploy: performed by orchestrator after review; nothing was pushed,
  tagged, released, deployed, or migrated during release prep.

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
- `795eadc` — `release: prepare v0.39.0-rc.10 (versions, CHANGELOG, notes,
  gates)`.
- `5e56d05` — `docs(release): correct rc10 benchmark wording and record
  release-prep commit`.
- `50c1e12` — `docs(release): correct rc10 version-grep scope wording` (final
  tag target).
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
  `.pi` release docs (no Rust or client source); orchestrator re-ran the full
  gate on the release-prep code and got **166 blocks, 1412 passed, 0 failed, 0
  ignored** (see Validation).
- Release-prep review (`795eadc`): **APPROVE** with P2 wording notes; follow-up
  `5e56d05` addressed them and re-review **APPROVE** (one non-blocking wording
  note fixed in `50c1e12`). No code findings.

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

## Validation (local gates)

Final local gates re-run by orchestrator on the release-prep code
(`795eadc` code with docs-only `5e56d05`/`50c1e12`; no source changes after
`56cf248`), log `/tmp/rc10_gates.log`; `PATH=/root/.cargo/bin:$PATH`:

- `cargo fmt --all -- --check` — PASS (exit 0).
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — PASS
  (exit 0).
- `cargo test --locked --all-targets --all-features` — PASS: **166 blocks,
  1412 passed, 0 failed, 0 ignored**, exit 0 (same counts as `56cf248`).
- `python3 -m compileall -q client scripts` — PASS.
- `python3 scripts/security_check.py` — PASS: 23 passed, 4 known hardening
  warnings, 0 failed (malformed-JSON envelope, operation-enum exposure, missing
  nosniff on `/healthz` and `/metrics`; same as rc.9).
- `cargo test -p nonodb-cli --bin nonodb-cli --locked "docs::tests::"` — PASS:
  3 passed, 0 failed, 0 ignored.
- `cargo metadata --locked --no-deps` — PASS (exit 0, re-run in final gates).
- Version grep sanity — PASS (re-run in release prep; no stale `0.39.0-rc.9`/
  `0.39.0rc9` outside `.pi/` and `CHANGELOG.md`).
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

- Re-run final gates: `git diff --check` PASS (exit 0), version grep sanity
  PASS (only historical `.pi/rc9-*`, `CHANGELOG.md`, and rc10 notes contain
  rc.9 strings; version files contain rc.10), `cargo metadata --locked
  --no-deps` PASS (exit 0). Only version metadata, `CHANGELOG.md`, and
  `.pi/rc10-*` files changed after `56cf248`; no Rust or client source touched,
  so the full-suite result applies to final tag target `50c1e12`.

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

## Publication and deploy gates (completed 2027-01-02)

- Tag/push verification: **PASS** — annotated tag `v0.39.0-rc.10` object
  `525c4d99252b63281ba4088498534c4fce6cfc3e`, target commit
  `50c1e12fd896930230ee43124a859863504c724e`; created with
  `git tag -a v0.39.0-rc.10 -F .pi/rc10-release-notes.md --cleanup=verbatim`;
  `git cat-file tag v0.39.0-rc.10` contains the full body (16,765 bytes, all
  standard sections including `### LiveAPISec.com`). Pushed
  `feat/0.39-index-format-v6` to `upstream/release/0.39` (fast-forward
  `c9fd88c..50c1e12`) and tag `v0.39.0-rc.10`; merged `release/0.39` into
  `upstream/main` as merge commit
  `3032995dc2c1e40bf7c37ea7d38c930af47c2f63` (push `cf13076..3032995`).
  Post-publication docs commit is the merge of this update into `main` (see
  final remote refs below).
- Release workflow `v0.39.0-rc.10`: **PASS** — run `53305526279`
  (https://github.com/essmos/nonodb/actions/runs/53305526279), created
  2027-01-02T13:43:12Z, completed 2027-01-02T14:07:56Z; all jobs success
  (Prepare release metadata, Test on Linux, build/package matrix, publish
  GitHub release). GitHub Release published 2027-01-02T14:07:53Z as
  prerelease `v0.39.0-rc.10` with all 8 assets:
  `nonodb-v0.39.0-rc.10-linux-x86_64.tar.gz` + `.sha256`,
  `nonodb-v0.39.0-rc.10-macos-x86_64.tar.gz` + `.sha256`,
  `nonodb-v0.39.0-rc.10-macos-arm64.tar.gz` + `.sha256`,
  `nonodb-v0.39.0-rc.10-windows-x86_64.zip` + `.sha256`. The workflow
  auto-generated title had a duplicated prefix; corrected post-publication to
  `v0.39.0-rc.10 - compact index format v6 with smaller keys and numeric
  encoding`.
- Docker image `ghcr.io/essmos/nonodb:0.39.0-rc.10`: **PASS** — workflow run
  `53305526338` (https://github.com/essmos/nonodb/actions/runs/53305526338),
  created 2027-01-02T13:43:12Z, completed 2027-01-02T14:49:35Z; image index
  digest `sha256:82a86333f99fd2e11ccd8dbaecb0779f9f8dd5c9dc8dc530af87629c913181d1`
  (linux/amd64 `sha256:ebdea663069f3e02342bcfd68686fc9f0688fc1922754f907dceb54e3ccc8a06`,
  linux/arm64 `sha256:433c7651b275ae4762370e60b6dcffd50283896ba18669b170079c1b23b7f3a2`);
  labels version `0.39.0-rc.10`, revision
  `50c1e12fd896930230ee43124a859863504c724e`.
- CI on merged `main`: **PASS** — run `53305538931` on `3032995`, created
  2027-01-02T13:43:19Z, completed 2027-01-02T13:57:40Z; all six jobs success:
  Build and test, MongoDB compatibility, Check windows-latest, Check macos-15,
  Build GUI (no retries; pre-existing graph timeout did not recur).
- Docs CI: no separate docs workflow exists in `.github/workflows` (CI, Docker,
  LiveAPISec, PyPI, Release); docs tests run in CI Build and test and passed
  (3 passed locally for `docs::tests::`).
- LiveAPISec external scan: **PASS** — run `53307088671`
  (https://github.com/essmos/nonodb/actions/runs/53307088671), triggered
  automatically on push to `main` at commit
  `3032995dc2c1e40bf7c37ea7d38c930af47c2f63`; created
  2027-01-02T13:57:42Z, completed 2027-01-02T14:02:54Z; both jobs (`Check
  LiveAPISec configuration`, `External API scan`) success. Project
  `nonodb-security-audit` (`6af6da2889eb437432d729b9`); scan ID
  `6b3902a216ceab0c7c299db0`; status completed; tests run **402**; findings
  `{"info": 5, "low": 9}` (14 total, 0 critical/high/medium; `--fail-on
  critical` passed); raw targets 72, tested 25, completed targets 4, budget
  exhausted true; report artifact `liveapisec-report`, artifact ID
  `18468993819`. A duplicate manual `workflow_dispatch` run `53308367286` was
  queued and cancelled; it did not affect the PASS run. Key expiry warning:
  the exported local CLI key expires 2027-01-03T12:26:04Z; renew
  `LIVEAPISEC_API_KEY` before expiry.
- Production deploy: **PASS** — pre/post snapshots in `.pi/rc10-deploy/`
  (`pre-inspect.json`, `post-inspect.json`, `pre-summary.txt`,
  `post-summary.txt`, `new-image.txt`). Previous container image rc.9 digest
  `sha256:676144d9cec447c47e7df8a22fc2aa7c34f4892841223a97c91be9d37b4d1ffe`
  was running/healthy. `/home/docker/mt5/docker-compose.yml` line 233 updated
  from rc.9 to rc.10 (backup `docker-compose.yml.bak-rc9-2027-01-02`), then
  `docker compose -f /home/docker/mt5/docker-compose.yml -p mt5 up -d --no-deps
  nonodb` recreated the container at 2027-01-02 14:50:16 UTC. Post-deploy:
  image `ghcr.io/essmos/nonodb:0.39.0-rc.10` digest
  `sha256:82a86333f99fd2e11ccd8dbaecb0779f9f8dd5c9dc8dc530af87629c913181d1`;
  status running/healthy; `/healthz` -> `{"ok":true}`; `/readyz` -> `ok: true`
  with `storage`, `writer`, `lease_valid` true, sharded disabled,
  failed/missing shards 0; `/v1/capabilities` HTTP 200; env identical (6 vars),
  mounts identical (`/home/docker/mt5/db/nonodb-auth -> /etc/nonodb`,
  `/home/docker/mt5/db/nonodb -> /var/lib/nonodb`), port
  `127.0.0.1:7878->7878`, network `mt5_default`, memory
  1610612736/3221225472, restart `unless-stopped`, healthcheck identical;
  version label `0.39.0-rc.10`, revision `50c1e12`. Logs only pre-existing
  volume-guard/TLS warnings (no ERROR/panic/`resource_exhausted`). Resource
  snapshot: `docker stats` 20.65 MiB / 1.5 GiB, 0.94% CPU; `/proc` `VmRSS:
  55672 kB`, `RssAnon: 5276 kB`. No production collection reindex or rc.9
  raw-row migration was performed (defaults unchanged; full reindex/migration
  requires operator backup/consent).
- Rollback command:
  `cp -a /home/docker/mt5/docker-compose.yml.bak-rc9-2027-01-02
  /home/docker/mt5/docker-compose.yml && docker compose -f
  /home/docker/mt5/docker-compose.yml -p mt5 up -d --no-deps nonodb`. Target
  rollback image rc.9 digest
  `sha256:676144d9cec447c47e7df8a22fc2aa7c34f4892841223a97c91be9d37b4d1ffe`
  remains present locally. Rollback drill NOT_RUN.
- Post-publication GitHub Release body update: **DONE** — this file and
  `.pi/rc10-release-notes.md` updated with runs/digest/LiveAPISec/deploy;
  release body refreshed with `gh release edit --notes-file` and title
  corrected; committed and pushed to `release/0.39` and synced to
  `upstream/main`.

## NOT_RUN / DEFERRED

- Cross-target builds/tests locally: musl, macOS x86_64/arm64, Windows x86_64
  — NOT_RUN locally (toolchains unavailable); all passed in the Release
  workflow matrix (`53305526279`).
- Rollback drill — NOT_RUN (avoid production disruption); rc.9 image digest
  and command pattern recorded above and image remains present locally.
- Production collection reindex/migration for format 6 or rc.9 raw rows —
  NOT performed (backup copy benchmark only; production rc.10 runs with
  defaults, old format-5 indexes untouched and skipped until operator runs
  `reindex` after backup; requires consent).
- Live MongoDB/GUI/encrypted-host drills — NOT_RUN in this environment
  (carried from rc.5 known limitations).
- Pre-existing timing-sensitive Python graph CI flakes (`graph_test.py`,
  `graph_jobs_test.py` 20 s timeout) and parallel `NONODB_RESHARD_STOP_PHASE`
  env test race remain tracked separately; not changed in rc.10; did not
  recur in rc.10 CI (`53305538931` passed without retries).
- Duplicate manual LiveAPISec dispatch `53308367286` — cancelled after the
  automatic PASS run `53307088671` completed.
- Production queries requiring scoped auth token (`database_stats`/`count`)
  were not run during deploy verification because the local collector token
  lacks `read:adinteligence/*` scopes; `/readyz` storage/writer checks,
  health, logs, and image labels were verified instead.
