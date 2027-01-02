# v0.39.0-rc.9 release gates

## Branch and tree

- Worktree: `/home/docker/worktrees/nono-release/columnar-size`
- Branch: `feat/0.39-columnar-raw-threshold`
- Pre-prep HEAD: `b497f2e` (`Merge release/0.39 (rc.8 publication docs) into
  feat/0.39-columnar-raw-threshold`), merging `release/0.39` at `3648a55`
  (`docs(release): correct rc.8 LiveAPISec status to expired external API key`)
  into the feature branch; `release/0.39` contains rc.8 tag `321fd7e` and
  inherited rc.8 memory-watchdog commits `0248a89`, `10dd068`, `ada4f03`.
- Host date: 2027-01-01 UTC (`date -u` at verification: 21:39:16 UTC).
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, `cargo 1.100.1
  (3acc79c0c 2026-11-05)`, Python 3.13.5, Node v22.23.5.
- Release-prep commits: `8a2dd69` (`release: prepare v0.39.0-rc.9 (versions,
  CHANGELOG, notes, gates)`) and final tip `92c9db0` (`docs(release): correct
  rc9 alias wording and NS2 upgrade note`, reviewer blocking fix). Release tag
  points to `92c9db0`. Tag/push/deploy performed by orchestrator after review.

## Commits merged

- `b42a160` — `feat(columnar): make adaptive raw row threshold configurable`
  (per-collection `raw_row_threshold_bytes`, serde camelCase alias, API/CLI/
  Mongo settings, stats across core/daemon/CLI/metrics, docs/tests).
- `5c5c23a` — `fix(columnar): compact mixed raw staging and upgrade legacy
  stats cache` (review round 1 P1/P2 fixes: legacy mixed raw `KEY_BUCKET`
  staging routes through full compaction; `NS2` -> `NS3` stats cache upgrade;
  regression tests).
- `0472714` — `test(columnar): cover read-only NS2 stats fallback and align
  docs` (review round 2 P2 follow-up: read-only `NS2` cache stays untouched,
  docs wording for large-batch raw staging and read-only rescans).
- `b497f2e` — `Merge release/0.39 (rc.8 publication docs) into
  feat/0.39-columnar-raw-threshold` (brings rc.8 fix and publication docs;
  rc.8 feature merge `b9ab18d` also in branch history).
- `494538e` — `docs(columnar): document raw-row migration runbook and
  compaction memory guard` (migration/offline runbook docs; proof binary HEAD).
- `0d46b1b` — `docs(columnar): align migration memory guidance with final-code
  proof` (runbook wording aligned to final-code ~181.6 MiB peak `RssAnon` vs
  pre-rc.8 ~1.175 GiB).
- `8a2dd69` — `release: prepare v0.39.0-rc.9 (versions, CHANGELOG, notes,
  gates)` (versions/CHANGELOG/release notes/gates/proof tracked).
- `92c9db0` — `docs(release): correct rc9 alias wording and NS2 upgrade note`
  (review fix: `rawRowThresholdBytes` camelCase with snake_case fallback,
  `listCollections` reports camelCase; NS2 upgrade `id_bytes`/`logical_bytes`
  clarification).
- Inherited release work: `321fd7e` rc.8 release prep, `0248a89`/`10dd068`/
  `ada4f03` glibc `malloc_trim(0)` memory watchdog, `50b190b`..`08648bd` rc.6/
  rc.7 fixes (all `v0.39.0-rc.8`/earlier history).

## Review history

- Round 1: `CHANGES` with P1/P2 findings on the feature branch (raw staging/
  migration completeness, legacy stats cache upgrade, stat counting/docs).
  Addressed in `5c5c23a` (`fix(columnar): compact mixed raw staging and upgrade
  legacy stats cache`) and follow-up `0472714`.
- Round 2: `APPROVE` with P2 follow-up; addressed in `0472714`
  (`test(columnar): cover read-only NS2 stats fallback and align docs`),
  including read-only `NS2` regression and wording corrections for large-batch
  raw staging and read-only cache rescans.
- Docs correction: `494538e` added the migration/offline runbook and memory
  guard documentation; `0d46b1b` corrected runbook memory guidance to match
  final-code proof (rc.8 watchdog peak `RssAnon` ~181.6 MiB, 30.143 s; prior
  pre-rc.8 proof ~1.175 GiB retained as historical reference).

## Versions

| Artifact | Version |
|---|---|
| Cargo workspace (`Cargo.toml`, `Cargo.lock`) | `0.39.0-rc.9` |
| Python client (`client/pyproject.toml`, `client/nonodb.py`) | `0.39.0rc9` |
| npm client (`client/node/package.json`) | `0.39.0-rc.9` |

`Cargo.lock` has 5 NonoDB package entries (`nonodb-auth`, `nonodb-cli`,
`nonodb-client`, `nonodb-core`, `nonodb-daemon`) all updated to
`0.39.0-rc.9`; `cargo metadata --locked --no-deps` succeeds. Version grep
sanity (`grep -RIn` excluding `target/`, `.git/`, `data/`, `.pi/`, and
`CHANGELOG.md` history) found no stale `0.39.0-rc.8`/`0.39.0rc8`.

## Validation (rc.9 prep tree, run locally)

- `PATH=/root/.cargo/bin:$PATH cargo fmt --all -- --check` — PASS.
- `PATH=/root/.cargo/bin:$PATH cargo clippy --locked --all-targets
  --all-features -- -D warnings` — PASS.
- `PATH=/root/.cargo/bin:$PATH cargo test --locked --all-targets
  --all-features` — PASS: 165 suites, 1391 passed, 0 failed, 0 ignored.
  Orchestrator independent re-run on final tip `92c9db0`: PASS 165 suites /
  1391 passed / 0 failed. One earlier orchestrator run hit a pre-existing
  parallel test env race (`NONODB_RESHARD_STOP_PHASE` set by another test in
  `sharding.rs` vs `sharded_cursor_resume_token_is_invalidated_by_a_catalog_change`);
  failing test passed standalone 3/3 and the full re-run passed.
- `python3 -m compileall -q client scripts` — PASS.
- `python3 scripts/security_check.py` — PASS: 23 passed, 4 known hardening
  warnings, 0 failed (malformed-JSON envelope, operation-enum exposure, missing
  nosniff on `/healthz` and `/metrics`; same as rc.8).
- `PATH=/root/.cargo/bin:$PATH cargo test -p nonodb-cli --bin nonodb-cli
  --locked "docs::tests::"` — PASS: 3 passed, 0 failed, 0 ignored (27 filtered
  out).
- `PATH=/root/.cargo/bin:$PATH cargo metadata --locked --no-deps` — PASS.
- Version grep sanity — PASS (no stale `0.39.0-rc.8`/`0.39.0rc8` outside
  historical `.pi/rc8-*` and `CHANGELOG.md` history).
- `git diff --check` — PASS (run after release-prep docs/notes edits; see final
  check below).
- `nonodb-daemon --version` / `nonodb-cli --version` — NOT_RUN intentionally:
  daemon starts the server on `--version` and hangs.
- Cross-target checks (musl, macOS, Windows) — NOT_RUN locally: those
  toolchains are unavailable; release/CI matrix is the cross-platform gate.
- Test coverage added/updated by the above suite: threshold defaults, camelCase
  and CLI aliases, validation bounds (`0..=1048576`), single/batch raw versus
  compact path, legacy mixed raw `KEY_BUCKET` compaction, `KEY_RAW_DOC`
  migration at threshold zero/raise, sharded and root maintenance migration
  with no compaction loop, offline root columnar migration, `NS2` writable
  upgrade to `NS3` and read-only untouched fallback, HTTP/CLI/Mongo settings,
  raw stats in API/sharded observability/metrics/CLI.

### Final check after notes/CHANGELOG validation update

- `git diff --check` and `git diff --cached --check` — PASS.
- Version grep sanity re-run — PASS; only version/changelog/notes/proof files
  changed after the full gate run (no Rust/client source touched).

## Hard proof summary and provenance

Proof file: `/home/docker/worktrees/nono-release/columnar-size/.pi/
adinteligence-proof-rc9-final.md` (gitignored, added with `git add -f`; a
release-prep note was appended recording that proof binary HEAD `494538e` is
code-identical to current rc.9 except docs/version metadata).

- Final proof commit: `494538e6f6cd9ae0fbd2b48d8e63200456c5510a`
  (`docs(columnar): document raw-row migration runbook and compaction memory
  guard`, parent `b9ab18d`; version string `0.39.0-rc.8` until rc.9 bump).
- Release binaries built from that HEAD:
  `PATH=/root/.cargo/bin:$PATH cargo build --release --locked -p nonodb-daemon
  -p nonodb-cli` (rebuilt 2027-01-01 21:20–21:21 UTC; daemon reported
  `0.39.0-rc.8` as version during proof).
- Code identity: `git diff 494538e..b497f2e -- ':!docs' ':!.pi'` is empty (only
  docs/`.pi` after proof commit); rc.9 release-prep touches only version
  metadata/CHANGELOG/notes/gates/proof. No Rust or client source changed.
- Fresh copy: extracted untouched
  `/home/docker/nono-fork-rob/adinteligence-nonodb-backup-2027-01-01.tar.gz`
  into `/tmp/rc9-proof-final-2027-01-01/root/adinteligence`; original tar
  untouched and not modified; temporary proof files removed.
- Settings: `NONODB_MAP_SIZE=4GiB`, `NONODB_MEMORY_LIMIT_BYTES=1369020936`
  (production-equivalent 85% of 1.5 GiB; hard guard ~1,232,118,742 B),
  `NONODB_DATA=/tmp/rc9-proof-final-2027-01-01/root`,
  `NONODB_SOCK=/tmp/rc9-proof-final-2027-01-01/n.sock`.
- Commands: `set_collection_columnar` with
  `{"raw_row_threshold_bytes": 0}` over `/adinteligence/v1/exec` HTTP 200;
  `compact_collection` for `openailogs` HTTP 200; offline `nonodb-cli compact
  <data-dir> --db adinteligence --force`; `nonodb-cli seg verify
  <data-dir>/adinteligence openailogs`; full paginated scans (200/page),
  per-document canonical JSON SHA-256, order-independent aggregate SHA-256,
  filtered counts, and 15 large + 15 small point reads x 2 rounds.

| Metric | Baseline | Online compact | Offline compact / final |
|---|---:|---:|---:|
| `openailogs` docs / raw rows | 25,940 / 10,230 | 25,940 / 0 | 25,940 / 0 |
| raw bytes | 853,461,369 | 0 | 0 |
| `data.mdb` | 1,266,683,904 B | 1,327,345,664 B | 414,449,664 B |
| `seg/` | 50,111,163 B (43 files) | 283,631,318 B (51 files) | 276,756,166 B (49 files) |
| `data.mdb` + `seg/` | 1,316,795,067 B | 1,610,976,982 B | 691,205,830 B (~47.5% saved, ~597 MiB) |
| `openailogs` stats | raw 853,461,369 / 10,230; sealed 6,710,262 B | raw 0/0; sealed 233,393,945 B; buckets 8 sealed / 0 open | unchanged from online: raw 0/0; sealed 233,393,945 B |
| `pipelineruns` docs | 432,009 | unchanged | 432,009 |
| full-scan aggregate SHA-256 | `3103a04c3e4649f4bf03de03d33ff85eba82b1ae0f513ac6d92d58766d77510d` | — | identical, per-ID missing/extra/changed 0/0/0 |
| point reads large p50 / p95 | 2.369 / 3.560 ms | — | 3.060 / 8.046 ms |
| point reads small p50 / p95 | 1.130 / 2.493 ms | — | 1.136 / 2.951 ms |
| `seg verify` | — | — | 1,948 buckets verified (exit 0) |

Additional exact proof numbers: online `compact_collection` wall **30.143 s**;
memory sampler 301 samples at 100 ms peak `RssAnon` **185,912 kB (~181.6 MiB)**,
peak `VmRSS` 1,072,708 kB, peak `RssFile` 886,796 kB; no
`resource_exhausted`/errors; 396 HTTP requests all 200. `openailogs` payload
moved from 853,461,369 B raw rows to 233,393,945 B balanced-zstd sealed
segments (~3.66x smaller); `pipelineruns` `index_bytes` 250,712,064 B and
`data_bytes` 69,095,424 B were not modified. `pipelineruns` id/logical stats
changed after writable `NS2`->`NS3` cache upgrade (id_bytes 24,210,552 ->
31,968,666; logical 54,939,396 -> 62,588,493) with records unchanged.
Discrepancy note: prior pre-rc.8 proof measured peak `RssAnon` ~1.175 GiB on
`b42a160`; final HEAD with rc.8 watchdog measured ~181.6 MiB (~1.0 GiB lower).

Proof caveats: single collection (`openailogs`) on `adinteligence` backup copy;
host process limits only, not cgroup-limited.

## Publish and deploy gates (COMPLETED — recorded 2027-01-02 UTC)

- Release workflow `v0.39.0-rc.9`: **PASS** — run `53208877363`
  (`https://github.com/essmos/nonodb/actions/runs/53208877363`), created
  2027-01-01 22:23:40 UTC, completed 22:50:03 UTC. All jobs success: Prepare
  release metadata, Test on Linux, Build linux-x86_64/windows-x86_64/
  macos-arm64/macos-x86_64, Publish GitHub release. Release `v0.39.0-rc.9`
  published 22:49:34 UTC as prerelease with the full tag body; all 8 assets
  present and checksums available (4 archives + 4 `.sha256`: linux-x86_64,
  macos-x86_64, macos-arm64, windows-x86_64). Auto-generated GitHub title
  duplicated the `v0.39.0-rc.9` prefix; corrected post-publication to
  `v0.39.0-rc.9 - configurable columnar raw-row threshold and migration`.
- Docker image `ghcr.io/essmos/nonodb:0.39.0-rc.9`: **PASS** — run
  `53208874071` (`https://github.com/essmos/nonodb/actions/runs/53208874071`),
  completed 2027-01-02 00:07:38 UTC; digest
  `sha256:676144d9cec447c47e7df8a22fc2aa7c34f4892841223a97c91be9d37b4d1ffe`
  (labels: version `0.39.0-rc.9`, revision
  `92c9db0f5235ff0925d0ac89fb3fbafca481ead6`).
- CI on merged `main`: **PASS (attempt 2)** — commit
  `546bbee715be79ea1c6bc012627f019ce402d24c`, run `53208882103`
  (`https://github.com/essmos/nonodb/actions/runs/53208882103`). Attempt 1
  failed Build and test on pre-existing `graph_jobs_test.py` 20 s timeout
  (59,392/100,000 nodes); attempt 2 passed all jobs: Build and test,
  MongoDB compatibility, macOS, Windows, GUI. No code change required.
- Docs CI: no separate docs workflow exists in `.github/workflows`
  (CI, Docker, LiveAPISec, PyPI, Release); docs tests run in CI Build and test
  and passed in local gates.
- LiveAPISec external scan: **PASS** — run `53279400733`
  (`https://github.com/essmos/nonodb/actions/runs/53279400733`), manual
  `workflow_dispatch` on `main` commit
  `6ab2d31708cb25e39307f15c139876368aacac45`, created 09:37:20 UTC and
  completed 09:42:19 UTC 2027-01-02. Both jobs success: `Check LiveAPISec
  configuration` and `External API scan`. The stale GitHub secret was replaced
  with the valid local CLI key (`liveapisec whoami` -> org Ad's Org, scopes
  projects:read/write + scans:trigger; expires 2027-01-03T12:26:04Z). Project
  `nonodb-security-audit` (`6af6da2889eb437432d729b9`), 72 endpoints, auth
  bearer; **scan ID `6b38c5a116ceab0c7c299dae`**; **tests run 404**; findings
  `{"info": 5, "low": 9}` (0 critical/high/medium); report artifact
  `liveapisec-report` (artifact ID `18458042682`). Earlier failures were stale
  secret (`Unauthorized: API key expired`, run `53213000851`) and skips while
  unconfigured; no code change needed.
- Tag/push verification: **PASS** — annotated tag `v0.39.0-rc.9` object
  `97c99fcca1a2236fa8e3abb5ff37e5c6bf57b04a`, target commit
  `92c9db0f5235ff0925d0ac89fb3fbafca481ead6`; tag created with `git tag -a
  v0.39.0-rc.9 -F .pi/rc9-release-notes.md --cleanup=verbatim`; `git cat-file
  tag` verified full body with all required sections. `upstream` now has
  `release/0.39` at `92c9db0`, tag `v0.39.0-rc.9` at tag object `97c99fc`, and
  `main` at merge commit `546bbee715be79ea1c6bc012627f019ce402d24c`.
- Production deploy: **PASS** — pre-deploy snapshot saved in
  `.pi/rc9-deploy/pre-inspect.json`; previous container image rc.8 digest
  `sha256:3216687a2277b890c3a1bcb956746c70a2ae01278cc401ef69c1964d0774a724`
  healthy/running. `/home/docker/mt5/docker-compose.yml` line 233 updated from
  rc.8 to rc.9 (backup `docker-compose.yml.bak-rc8-2027-01-02`), then
  `docker compose -f /home/docker/mt5/docker-compose.yml -p mt5 up -d --no-deps
  nonodb` recreated the container at 2027-01-02 00:07:49 UTC. Post-deploy:
  image `ghcr.io/essmos/nonodb:0.39.0-rc.9` digest
  `sha256:676144d9cec447c47e7df8a22fc2aa7c34f4892841223a97c91be9d37b4d1ffe`;
  status running/healthy; `nonodb-cli ready` -> `ok: true` with `storage`,
  `writer`, `lease_valid` true, sharded disabled, failed/missing shards 0;
  `/healthz` -> `{"ok":true}`; env identical (6 vars), mounts identical
  (`/home/docker/mt5/db/nonodb-auth -> /etc/nonodb`, `/home/docker/mt5/db/nonodb
  -> /var/lib/nonodb`, rw), port `127.0.0.1:7878->7878`, network
  `mt5_default`, memory 1610612736/3221225472, restart `unless-stopped`,
  healthcheck/logging identical; version label `0.39.0-rc.9`. Logs only
  pre-existing volume-guard/TLS warnings (no errors or `resource_exhausted`).
  Resource snapshot: `docker stats` 19.77 MiB / 1.5 GiB, 0.99% CPU; `/proc/1`
  `VmRSS: 85040 kB`, `RssAnon: 5000 kB`. No production collection threshold
  migration was performed (defaults unchanged; migration runbook documented).
- Rollback command: `cp -a /home/docker/mt5/docker-compose.yml.bak-rc8-2027-01-02
  /home/docker/mt5/docker-compose.yml && docker compose -f
  /home/docker/mt5/docker-compose.yml -p mt5 up -d --no-deps nonodb`. Target
  rollback image rc.8 digest
  `sha256:3216687a2277b890c3a1bcb956746c70a2ae01278cc401ef69c1964d0774a724`
  remains present locally. Rollback drill NOT_RUN.
- Cleanup: local targets cleaned (`cargo clean` in columnar worktree removed
  61.5 GiB and in release worktree 30.0 GiB); removed merged worktrees
  `columnar-size`, `release-rc8`, `memory-retention`; disk dropped to 29% used
  (~178 GB free). Temporary test artifacts/logs under `/tmp` removed; original
  backup tar untouched.
- Post-publication GitHub Release body update: **DONE** — `.pi/rc9-gates.md`
  and `.pi/rc9-release-notes.md` updated with runs/digest/LiveAPISec/deploy and
  release body refreshed with `gh release edit --notes-file`; committed and
  pushed to `release/0.39` and synced to `upstream/main`.

## NOT_RUN / DEFERRED

- Cross-target builds/tests: musl, macOS x86_64/arm64, Windows x86_64 —
  NOT_RUN locally (toolchains unavailable); covered by green release/CI matrix.
- LiveAPISec external scan — PASS (run `53279400733`, scan ID
  `6b38c5a116ceab0c7c299dae`, 404 tests, findings info 5 / low 9). Note: the
  exported CLI key expires 2027-01-03T12:26:04Z; renew the key before expiry.
- Rollback drill — NOT_RUN; command/digest recorded above.
- Live MongoDB/GUI/encrypted-host drills — NOT_RUN in this environment
  (carried from rc.5 known limitations).
- Pre-existing timing-sensitive Python graph CI flakes (`graph_test.py`,
  `graph_jobs_test.py` 20 s timeout) and parallel `NONODB_RESHARD_STOP_PHASE`
  env test race remain tracked separately; not changed in RC9.
