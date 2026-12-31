# v0.39.0-rc.3 release gates

Branch: `integration/rc3`. Base tree: `a57876d` (30-test matrix 30/30 PASS),
with fixes `b1bf2c3` (LMDB header guard), `bd28f2a` (wire `request_id` /
ObjectId), `1f6edde` (columnar sorted index scan residual/skip/limit),
`380b90d` (crash_test readiness) and the merges of #54 (`d8f5d55`) and #55
(`cfa26dc`). Release-prep commit (versions, CHANGELOG, notes, gates): the
`release: prepare v0.39.0-rc.3 ...` commit directly on top of `a57876d` on
`integration/rc3` (`git log -1 integration/rc3`).
Host date: 2026-12-31 UTC. Toolchain: `/root/.cargo/bin/cargo` (rustc 1.100.1
via rustup `stable`); Cargo commands ran under `flock /tmp/nonodb-cargo.lock`;
no `cargo clean` was used.

Status vocabulary: **PASS**, **EXPECTED_ERROR**, **NOT_RUN** (with the reason),
**DEFERRED**.

## Versions

| Artifact | Version |
|---|---|
| Cargo workspace (`Cargo.toml`, `Cargo.lock`) | `0.39.0-rc.3` |
| Python client (`client/pyproject.toml`, `client/nonodb.py`) | `0.39.0rc3` |
| npm client (`client/node/package.json`) | `0.39.0-rc.3` |

No tag, push, publish or registry upload was performed.

## 30-test verification matrix

**PASS.** `.pi/rc3-30-tests.md` records **30 PASS, 0 FAIL, 0 NOT_RUN (full
items)** on `integration/rc3` before the version bump. Sub-items NOT_RUN: live
MongoDB conformance/shadow/driver/migration because `mongod` is not available;
the pymongo 4.10.1 wire smoke (row 29) PASSED without `mongod`.

The matrix covers crash-safe time-series compaction (#54: store/segment tests,
compaction worker, compaction HTTP, maintenance/databases/CLI compact tests and
E2E marker/backup/restore/backoff/lock/concurrency scenarios) and sharded
ObjectId `_id` (#55: shard, multi-write, SQL, graph/Cypher, search, query
operators, time-series, cursor/resume, wire parity, HTTP Extended JSON, client
routing, migration and legacy `standard` open). Row 30 (release binary smoke)
was run on `0.39.0-rc.2` **before** the version bump; a post-bump re-run on
`0.39.0-rc.3` is recorded below.

## Post-bump validation

All checks were run on the release-prep commit with the bumped versions.

| Check | Command | Result |
|---|---|---|
| Formatting | `cargo fmt --all -- --check` | **PASS** (`rc=0`, clean) |
| Clippy | `cargo clippy --locked --all-targets --all-features -- -D warnings` | **PASS** (`rc=0`, 44.56 s, 0 warnings/errors; only a pre-existing `proc-macro-error2` future-incompat note) |
| Full Rust workspace | `cargo test --locked --all-targets --all-features` | **PASS** (`rc=0`): **164 suites, 1331 passed, 0 failed, 0 ignored**; log `/tmp/rc3_full_test.log` |
| Release build | `cargo build --locked --release --bins --examples` | **PASS** (`rc=0`, 2m31.8 s; log `/tmp/rc3_release_build.log`) |
| Debug bins | `cargo build --locked --bins` | **PASS** (`rc=0`, 1m16 s; needed for `security_check.py`) |
| Python/JS syntax and versions | `python3 -m compileall -q client scripts`; `python3 -c "import nonodb"`; `node --check client/node/index.js`; `node -e "require('./client/node/package.json').version"` | **PASS**: compileall `rc=0`; Python `0.39.0rc3`; npm `0.39.0-rc.3` |
| Release binary smoke (post-bump) | `/tmp/rc3/release_smoke_rc3.py` (same script as row 30 with `0.39.0-rc.3` assertion; log `/tmp/rc3/t30_post_bump.log`) | **PASS**: `/healthz` ok; `/v1/server` and `capabilities` report `0.39.0-rc.3`; HTTP ObjectId insert `{"$oid":"64b64c000000000000000001"}`; pymongo wire ObjectId insert/find OK; `compact` 45 056 → 20 480 B; restart keeps 100 rows and both ObjectIds |
| Security/auth check (post-bump) | `python3 scripts/security_check.py` (rebuilt debug bins; log `/tmp/rc3_security_post.log`) | **PASS**: 23 passed, 4 known hardening warnings (malformed JSON envelope, unknown-operation enum text, missing `nosniff` on `/healthz` and `/metrics`), 0 failed |
| Full workspace (pre-bump reference) | `cargo test --locked --all-targets --all-features --no-fail-fast` in `.pi/rc3-30-tests.md` row 23 | **PASS** on `bd28f2a`: 1330 passed, 0 failed, 164 suites. The post-bump run has 1331 passed because `1f6edde` added the `columnar_query` regression test after that pre-bump rerun. |

## Known notes and risks

1. **Version-bump scope.** Only current-version locations were updated:
   `Cargo.toml`, the five `nonodb*` entries in `Cargo.lock`,
   `client/pyproject.toml`, `client/nonodb.py`, `client/node/package.json`.
   Historical rc.2 sections in `CHANGELOG.md` and `.pi/rc2-*` were left
   unchanged. No Rust/Python/Node test hard-codes the release version; the
   Python package test reads the version from `pyproject.toml`.
2. **Row 30 pre-bump evidence.** The original row 30 smoke ran against
   `0.39.0-rc.2` binaries built before the bump; `.pi/rc3-30-tests.md` keeps
   that result and records the post-bump `0.39.0-rc.3` re-run. The post-bump
   re-run used the release binaries built in this validation.
3. **No live MongoDB.** `mongod` is absent, so conformance/shadow/driver smoke
   and `mongo_conformance_test.py` / `nonodb_migrate_test.py` remain NOT_RUN;
   pymongo wire tests passed against the daemon's wire listener.
4. **No CI run on `integration/rc3`.** GitHub Actions runs on the pushed
   branch/tag; tag and push are left to the orchestrator.
5. **GUI checks.** `scripts/gui_graph_test.py` and GUI `npm test` are NOT_RUN
   locally (Playwright and `gui/node_modules` are absent); they run in CI.
6. **No `nonodb-daemon --version`.** The daemon has no `--version` flag; the
   version was confirmed through `/v1/server`, `nonodb-cli capabilities` and the
   release smoke.
7. **Test hygiene.** E2E scripts and logs used temporary directories under
   `/tmp` and stopped their own daemons; no test artifacts were added to the
   repository.

## Honest NOT_RUN / DEFERRED list

- **NOT_RUN:** live MongoDB conformance/shadow/driver/migration suites
  (`mongod` absent; `MONGODB_*_URL` unset).
- **NOT_RUN:** `scripts/gui_graph_test.py`, GUI `npm test`, and the real
  browser GUI checks locally (CI-only); GUI vault policy editor.
- **NOT_RUN:** sharded PITR WAL replay to a timestamp on a PITR-enabled fixture;
  real LUKS/ZFS encrypted-host unlock drill; dm-crypt swap verification; live
  sharded `caught_up` promotion; direct S3 restore; 1M-document
  `migrate-collection --verify` (timed out in the rc.2 window; 10k passed).
- **NOT_RUN:** tag, push, publish and registry upload (prohibited for this
  task; orchestrator executes after verification).
- **DEFERRED:** cross-shard transactions and cross-shard data+event
  transactions; automatic growth rebalance/key-range split/remote shards;
  cross-collection sharded graph engine; resumable/batched compacting migration
  for large collections; sharded `_events` stream backing and `prune_stream`;
  sharded event retention.
