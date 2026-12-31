# v0.39.0-rc.4 release gates

Branch: `release/0.39`. Base tree: `f6aa0a6` (`release: prepare v0.39.0-rc.3`).
The only product-code state is unchanged from `f6aa0a6`; the branch adds
`1985363` (`test(auto_shard_grow): make auto-grow deterministic before
create_index`) followed by the `release: prepare v0.39.0-rc.4 (versions,
CHANGELOG, notes, gates)` commit directly on top of `1985363` on
`release/0.39` (`git log -1 release/0.39`).
Host date: 2026-12-31 UTC. Toolchain: `/root/.cargo/bin/cargo` and
`rustc 1.100.1 (20ddd0171 2026-11-25)`; no `cargo clean` was used and the
Cargo target directory was warm.

Status vocabulary: **PASS**, **EXPECTED_ERROR**, **NOT_RUN** (with the reason),
**DEFERRED**.

## CI incident on v0.39.0-rc.3

The `v0.39.0-rc.3` release workflow failed on Linux in workflow run
`53012054779`, test
`nonodb-daemon/tests/auto_shard_grow.rs::default_create_is_one_shard_and_daemon_grows_it_automatically`.
The test failed at `create_index unique` with HTTP 400: `sharded: unique index
is only supported on '_id'; other fields would be local per shard`. Root cause:
the test set `NONODB_AUTO_SHARD_MIN_BYTES=0` with `NONODB_AUTO_SHARD_TARGET_BYTES=64KiB`
and `GROW_PERCENT=50`, a 32 KiB threshold; an empty shard already uses ~40 KiB
of LMDB pages (`map_report` empirically measured: create 40 960 B, after unique
index 45 056 B, after two early writes 57 344 B, after 802 documents with 2 KiB
payloads 1 458 176 B). In slower CI scheduling maintenance grew the collection
before `create_index`, so the collection had two shards and rejected the unique
non-`_id` index. **v0.39.0-rc.3 was not published/tagged because of this red
CI.**

Fix (`1985363`, test-only, no product code changed):

- `NONODB_AUTO_SHARD_MIN_BYTES=512 KiB` keeps automatic growth from running
  before `create_index` (early used bytes max ~56 KiB) while the 802-document
  bulk insert (~1.4 MiB) still grows the shard well within the test deadline.
  `NONODB_AUTO_SHARD_INTERVAL_SECS=1` is retained for a fast, deterministic
  grow after the bulk insert.
- A `SPAWN_ENV_LOCK` mutex serialises daemon spawning against the in-process
  `NONODB_RESHARD_STOP_PHASE` failpoint window, and spawned daemons explicitly
  `.env_remove("NONODB_RESHARD_STOP_PHASE")`, eliminating the environment race
  between the two tests in `auto_shard_grow.rs`.

## Versions

| Artifact | Version |
|---|---|
| Cargo workspace (`Cargo.toml`, `Cargo.lock`) | `0.39.0-rc.4` |
| Python client (`client/pyproject.toml`, `client/nonodb.py`) | `0.39.0rc4` |
| npm client (`client/node/package.json`) | `0.39.0-rc.4` |

No tag, push, publish or registry upload was performed.

## 30-test verification matrix

**PASS.** `.pi/rc3-30-tests.md` records **30 PASS, 0 FAIL, 0 NOT_RUN (full
items)** on the identical product code before the rc.3 bump. Sub-items NOT_RUN:
live MongoDB conformance/shadow/driver/migration because `mongod` is not
available; the pymongo 4.10.1 wire smoke (row 29) PASSED without `mongod`.
rc.4 changes only `nonodb-daemon/tests/auto_shard_grow.rs` and version strings,
so the matrix result carries over; the post-fix/post-bump validation below
re-ran the full workspace and release smoke on rc.4.

## Post-fix and post-bump validation

All checks were run on the bumped `0.39.0-rc.4` tree with the deterministic
auto-grow test fix present.

| Check | Command | Result |
|---|---|---|
| Flaky test repetitions | `cargo test --locked -p nonodb-daemon --test auto_shard_grow` (15 default parallel runs) and same with `-- --test-threads=1` (10 runs) | **PASS**: **25/25** runs, 2 passed / 0 failed each, 0 failures total |
| Formatting | `cargo fmt --all -- --check` | **PASS** (`rc=0`, clean) |
| Clippy | `cargo clippy --locked --all-targets --all-features -- -D warnings` | **PASS** (`rc=0`, 43.6 s, 0 warnings/errors; only a pre-existing `proc-macro-error2` future-incompat note; log `/tmp/rc4/clippy.log`) |
| Full Rust workspace | `cargo test --locked --all-targets --all-features` | **PASS** (`rc=0`, 17m03s): **164 suites, 1331 passed, 0 failed, 0 ignored**; `auto_shard_grow.rs` 2 passed / 0 failed; log `/tmp/rc4/full_test.log` |
| Release build | `cargo build --locked --release --bins --examples` | **PASS** (`rc=0`, 2m21s; log `/tmp/rc4/release_build.log`) |
| Debug bins | `cargo build --locked --bins` | **PASS** (`rc=0`, 1m17s; needed for `security_check.py`; log `/tmp/rc4/debug_build.log`) |
| Release binary smoke (post-bump) | `/tmp/rc4/smoke_rc4.py` against `target/release/nonodb-daemon` (log `/tmp/rc4/smoke.log`) | **PASS**: `/healthz` HTTP 200 `{"ok":true}`; `/v1/server` reports `"version":"0.39.0-rc.4"` |
| Python/JS syntax and versions | `python3 -m compileall -q client scripts`; `python3 -c "import nonodb"`; `node --check client/node/index.js`; `node -e "require('./client/node/package.json').version"` | **PASS**: compileall `rc=0`; Python `0.39.0rc4`; npm `0.39.0-rc.4` |
| Security/auth check (post-bump) | `python3 scripts/security_check.py` (rebuilt debug bins; log `/tmp/rc4/security_post.log`) | **PASS**: 23 passed, 4 known hardening warnings (malformed JSON envelope, unknown-operation enum text, missing `nosniff` on `/healthz` and `/metrics`), 0 failed |
| Full workspace (rc.3 reference) | `.pi/rc3-30-tests.md` row 23 and `.pi/rc3-gates.md` | **PASS** on the identical product code: 164 suites, 1331 passed, 0 failed |

## Known notes and risks

1. **Version-bump scope.** Only current-version locations were updated:
   `Cargo.toml`, the five `nonodb*` entries in `Cargo.lock`,
   `client/pyproject.toml`, `client/nonodb.py`, `client/node/package.json`.
   Historical rc.3 sections in `CHANGELOG.md` and `.pi/rc3-*` were left
   unchanged. No Rust/Python/Node test hard-codes the release version; the
   Python package test reads the version from `pyproject.toml`.
2. **No product code change.** The rc.4 diff against `f6aa0a6` is the test fix
   `1985363` plus version strings, `CHANGELOG.md`, and `.pi/rc4-*`. The only
   source edit is `nonodb-daemon/tests/auto_shard_grow.rs`.
3. **Flaky-test determinism.** The empirical LMDB page usage margin is wide
   (~56 KiB early vs 512 KiB floor vs ~1.4 MiB after 802 documents). The test
   was repeated 25 times across parallel and single-threaded runs with 0
   failures; the old configuration was not re-run against CI.
4. **No live MongoDB.** `mongod` is absent, so conformance/shadow/driver smoke
   and `mongo_conformance_test.py` / `nonodb_migrate_test.py` remain NOT_RUN;
   pymongo wire tests passed against the daemon's wire listener in rc.3.
5. **No CI run on `release/0.39`.** GitHub Actions runs on the pushed
   branch/tag; tag and push are left to the orchestrator. CI validation of the
   rc.4 workflow itself is pending the orchestrator's tag/push.
6. **GUI checks.** `scripts/gui_graph_test.py` and GUI `npm test` are NOT_RUN
   locally (Playwright and `gui/node_modules` are absent); they run in CI.
7. **No `nonodb-daemon --version`.** The daemon has no `--version` flag; the
   version was confirmed through `/v1/server` on the release binary (and
   `nonodb-cli capabilities` in rc.3).
8. **Test hygiene.** Smoke/temporary files and logs used temporary directories
   under `/tmp` and stopped their own daemons; no test artifacts were added to
   the repository.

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
  task; orchestrator executes after verification); CI run of the rc.4 tag.
- **DEFERRED:** cross-shard transactions and cross-shard data+event
  transactions; automatic growth rebalance/key-range split/remote shards;
  cross-collection sharded graph engine; resumable/batched compacting migration
  for large collections; sharded `_events` stream backing and `prune_stream`;
  sharded event retention.
