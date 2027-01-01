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

- Release workflow `v0.39.0-rc.7` (53158764290): PASS — `v0.39.0-rc.7 - CI-clean re-release of rc.6` published 2027-01-01; 4 archives + 4 sha256 assets verified.
- Docker image `v0.39.0-rc.7` (53158764271): PASS (Build and publish image completed success).
- CI main `168995d` (53158770021): PASS (Build and test, MongoDB compatibility, Check macos-15, Check windows-latest, Build GUI).
- LiveAPISec main `168995d` (53160496631): FAILED — configuration check passed, External API scan failed with `Unauthorized: API key expired` (external secret `LIVEAPISEC_API_KEY`; no code change involved). Recorded in release body; renew the secret and re-run.
- Docs CI on main `0928b15` (53162400691): PASS (all 5 jobs); LiveAPISec on `0928b15` not required (expired-key caveat above).
- Issue #56 commented and closed after rc.7 publication.
