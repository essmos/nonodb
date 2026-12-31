# v0.39.0-rc.5 release gates

Branch: `release/0.39` (integration/rc3 + rc.3/rc.4 fixes). Host date: 2026-12-31 UTC.
Toolchain: rustup `stable` (local rustc 1.100.1; CI uses current stable, where
clippy 1.101 enforces `unnecessary_as_slice`).

Status vocabulary: **PASS**, **FAIL**, **NOT_RUN** (with the reason),
**DEFERRED**.

## Versions

| Artifact | Version |
|---|---|
| Cargo workspace (`Cargo.toml`, `Cargo.lock`) | `0.39.0-rc.5` |
| Python client (`client/pyproject.toml`, `client/nonodb.py`) | `0.39.0rc5` |
| npm client (`client/node/package.json`) | `0.39.0-rc.5` |

## Commits

- `e39b0c9` — `fix(core): share in-process store lock and map Windows lock violation`
  (clippy `unnecessary_as_slice` + process-local reentrant `SharedStoreLock` +
  Windows `ERROR_LOCK_VIOLATION` mapping) — product code change vs rc.4.
- `1985363` — `test(auto_shard_grow): make auto-grow deterministic before create_index` (rc.4).
- `b1bf2c3` — LMDB trailing-free-page header guard fix.
- `bd28f2a` — deterministic ids for sharded wire inserts with `request_id` (rc.4 cycle).
- `1f6edde` — stream columnar sorted index scan before residual/skip/limit.
- `380b90d` — `crash_test.sh` waits for `/healthz` after `kill -9`.
- release prep commit for rc.5 on `release/0.39` (versions, CHANGELOG, notes, gates).

## CI incidents that led to rc.5

| Run | Commit | Result | Failure | Fix |
|---|---|---|---|---|
| Release rc.3 `53012054779` | `f6aa0a6` | FAILED | Linux `auto_shard_grow` flaky early grow before `create_index` | `1985363` (rc.4) |
| CI main `53022369803` | `14ce42e` | FAILED | `Build and test`: clippy `unnecessary_as_slice` on Rust 1.101 (`timeseries.rs:2534`); `Check windows-latest`: `columnar_partial_group_projection_matches_standard` `ERROR_LOCK_VIOLATION` on second `Store::open` | `e39b0c9` (rc.5) |

The rc.4 GitHub Release was published successfully, but CI on `main` was red;
rc.5 is a CI-clean re-release of the same product changes plus `e39b0c9`.

## Validation (rc.5 tree)

| Check | Result |
|---|---|
| `cargo fmt --all -- --check` | **PASS** (`rc=0`) |
| `cargo clippy --locked --all-targets --all-features -- -D warnings` | **PASS** (`rc=0`, 43.6 s, 0 warnings/errors) |
| `cargo test --locked --all-targets --all-features` | **PASS** — 164 suites, **1334 passed**, 0 failed, 0 ignored (`rc=0`, 17m45s, `/tmp/rc5/full_test.log`) |
| `cargo test --locked -p nonodb-core --test columnar_aggregation` | **PASS** (after lock registry fix; 5/5) |
| `python3 -m compileall -q client scripts` | **PASS** (`rc=0`) |
| Python/npm version checks | **PASS** — `0.39.0rc5`, `0.39.0-rc.5` |
| `scripts/security_check.py` | **PASS** — 23 passed, 4 known warnings, 0 failed |
| 30-test matrix `.pi/rc3-30-tests.md` | **PASS** — 30 rows PASS, 0 FAIL, 0 full NOT_RUN; live MongoDB sub-items NOT_RUN (no `mongod`), pymongo wire smoke PASS |
| Release build (`cargo build --locked --release --bins --examples`) | rc.4 prep PASS; rc.5 binaries built/packaged by tag Release workflow |

## Notes

- Local `cargo fmt`/`clippy`/full test run on the rc.5 tree (`e39b0c9` +
  release-prep changes) passed; the full test was run before the docs-only
  release prep commit and after `e39b0c9`.
- Windows shared-lock fix is covered by new unit tests
  (`reopening_store_in_same_process_shares_the_directory_lock`,
  `compaction_is_busy_until_the_last_in_process_store_closes`,
  `is_lock_busy` mapping) and by existing `columnar_aggregation`; real Windows
  execution happens in CI on main after merge.
- rc.5 keeps all 30-test matrix evidence from `.pi/rc3-30-tests.md`; product
  behavior is identical to rc.4 except the two fixes in `e39b0c9`.
- No tag, push or publication was performed for this prerelease in the worker
  task; the orchestrator creates `v0.39.0-rc.5` and publishes after verification.

## Honest NOT_RUN / DEFERRED list

- **NOT_RUN:** live MongoDB conformance/shadow/driver/migration suites
  (`mongod` absent; `MONGODB_*_URL` unset).
- **NOT_RUN:** `scripts/gui_graph_test.py`, GUI `npm test`, and real browser GUI
  checks locally (CI-only); GUI vault policy editor.
- **NOT_RUN:** sharded PITR WAL replay to a timestamp on a PITR-enabled fixture;
  real LUKS/ZFS encrypted-host unlock drill; dm-crypt swap verification; live
  sharded `caught_up` promotion; direct S3 restore; 1M-document
  `migrate-collection --verify` (timed out in the rc.2 window; 10k passed).
- **DEFERRED:** cross-shard transactions and cross-shard data+event
  transactions; automatic growth rebalance/key-range split/remote shards;
  cross-collection sharded graph engine; resumable/batched compacting migration
  for large collections; sharded `_events` stream backing and `prune_stream`;
  sharded event retention.

## Final CI and LiveAPISec gates (main after merge)

- Release workflow `v0.39.0-rc.5` run 53040547734: **PASS** (metadata, Linux tests, 4 platform builds, publish; 4 archives + 4 sha256 assets).
- CI on main `e36ba43` run 53040557239: **PASS** (Build and test, MongoDB compatibility, Check macos-15, Build GUI, Check windows-latest).
- LiveAPISec on main `e36ba43` run 53042767920: **PASS** — scan `6b36cc384a9b18ca4e0ed783`, tests run 400, findings `{"info": 9, "low": 5}`, report artifact `liveapisec-report`.
- Docker image `v0.39.0-rc.5` run 53040547762: see workflow status.
