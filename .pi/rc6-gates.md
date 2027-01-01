# v0.39.0-rc.6 release gates

Branch: `release/0.39` (rc.5 + issue #56 fixes). Host date: 2027-01-01 UTC.
Toolchain: rustup stable; CI uses current stable (clippy 1.101).

## Versions

| Artifact | Version |
|---|---|
| Cargo workspace (`Cargo.toml`, `Cargo.lock`) | `0.39.0-rc.6` |
| Python client (`client/pyproject.toml`, `client/nonodb.py`) | `0.39.0rc6` |
| npm client (`client/node/package.json`) | `0.39.0-rc.6` |

## Issue #56 fixes (branch fix/issue-56-compaction, reviewed 4 rounds)

- `5543446` — online `compact_collection` op, segment compaction rewrite, auto sharded maintenance, CLI multi-DB compact, docs.
- `09387a8` — cache invalidation, raw_bytes accounting, retirement GC, multi-collection GC, CLI profile skip, typed errors, maintenance rotation.
- `42ad8ad` — retirement-time segment GC, persisted segment generation in cache keys, nonce flush names, typed root errors, GC precheck.
- `3627152` — generation bump on flush/GC, daemon cached-handle invalidation, PointBucketCache/FindBucketCache persisted-generation gate, conservative malformed retirement timestamps.
- `8c6ad0d` — test hygiene for process-global cache assertions.
- Merge `8d1116b merge: issue #56 columnar compaction fixes`.

Review verdict after fixes: OK with notes (no blocker/high correctness issues).

## Validation (rc.6 tree)

- `cargo fmt --all -- --check` — PASS.
- `cargo clippy --locked --all-targets --all-features -- -D warnings` — PASS.
- `cargo test --locked --all-targets --all-features` — PASS: 164 suites, 1362 passed, 0 failed, 0 ignored.
- New/updated regressions: columnar cache/generation/GC unit tests, `segment_storage`, `shard_ttl_compaction`, `columnar_operations`/`columnar_writes`/`columnar_failpoints`, daemon `maintenance`/`sharding`/`compaction_http`, CLI `sharded_cli_ops`.
- `python3 -m compileall -q client scripts` — PASS.
- `python3 scripts/security_check.py` — 23 passed, 4 known hardening warnings, 0 failed.

## Published gates (filled after workflows)

- Release workflow `v0.39.0-rc.6`: TBD (4 archives + 4 sha256).
- Docker image `v0.39.0-rc.6`: TBD.
- CI main after merge: TBD.
- LiveAPISec main after merge: TBD.
- Issue #56 comment/close after successful publication.
