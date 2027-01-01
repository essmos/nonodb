# v0.39.0-rc.7 release gates

Branch: `release/0.39` (rc.6 + CLI hidden-dir fix). Host date: 2027-01-01 UTC.

## Versions

| Artifact | Version |
|---|---|
| Cargo workspace (`Cargo.toml`, `Cargo.lock`) | `0.39.0-rc.7` |
| Python client (`client/pyproject.toml`, `client/nonodb.py`) | `0.39.0rc7` |
| npm client (`client/node/package.json`) | `0.39.0-rc.7` |

## rc.6 CI failure and fix

- CI main rc.6 (`53156650603`, commit `5e9e222`): `Build and test` FAILED in `scripts/columnar_cli_test.sh`: `nonodb-cli: compaction failed for 1 target(s): /tmp/.../data/.node: invalid query: missing or invalid schema_version`. Cause: rc.6 multi-database compact walked hidden `.node` node-state LMDB as a database.
- Fix commit: `fix(cli): skip hidden daemon state dirs in multi-database compact (#56)` — `direct_directories` skips entries starting with `.`; unit test added with `.node` LMDB in data root; `scripts/columnar_cli_test.sh` passes locally.

## Validation (rc.7 tree)

- `cargo fmt --all -- --check` — PASS.
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — PASS.
- Full workspace test run: rc.6 tree 164 suites, 1362 passed, 0 failed; rc.7 diff is CLI hidden-dir skip + tests; `cargo test -p nonodb-cli` run recorded in report.
- `scripts/columnar_cli_test.sh` — PASS locally.
- `python3 -m compileall -q client scripts` — PASS.

## Published gates (filled after workflows)

- Release workflow `v0.39.0-rc.7`: TBD (4 archives + 4 sha256).
- Docker image `v0.39.0-rc.7`: TBD.
- CI main after merge: TBD.
- LiveAPISec main after merge: TBD.
- Issue #56 comment/close after successful publication.
