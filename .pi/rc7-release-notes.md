## v0.39.0-rc.7 - CI-clean re-release of v0.39.0-rc.6

NonoDB 0.39.0-rc.7 is a CI-clean re-release of v0.39.0-rc.6. It contains all v0.39.0-rc.6 changes (issue #56: online `compact_collection`, automatic sharded columnar maintenance, segment compaction/GC hardening, CLI multi-database `compact`, docs) plus one fix for the CI failure on `main` after the rc.6 merge.

### Fixes in rc.7

- **`nonodb-cli compact` skips hidden daemon state directories.** The rc.6 multi-database root walk treated `<NONODB_DATA>/.node` (the daemon node-state LMDB environment) as a database and failed with `invalid query: missing or invalid schema_version` in `scripts/columnar_cli_test.sh`. Hidden directories starting with `.` are now excluded from the multi-database walk in `compact` and restore repair; explicit database/collection paths are unchanged. Unit test covers a data root containing `.node`.

### Validation

- `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets --all-features -- -D warnings` — clean.
- Full workspace tests and targeted regressions as in `.pi/rc6-gates.md`; `scripts/columnar_cli_test.sh` passes locally after the fix.
- `python3 -m compileall -q client scripts`; Python client `0.39.0rc7`, npm package `0.39.0-rc.7`.

### Release assets

- `nonodb-v0.39.0-rc.7-linux-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.7-macos-x86_64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.7-macos-arm64.tar.gz` and `.sha256`
- `nonodb-v0.39.0-rc.7-windows-x86_64.zip` and `.sha256`

### Known limitations

Same as v0.39.0-rc.6 (see `.pi/rc6-release-notes.md`).

### Full changelog

https://github.com/essmos/nonodb/compare/v0.39.0-rc.6...v0.39.0-rc.7
