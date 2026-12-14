# T29 — CLI and operational commands on sharded

Generated 2026-12-12 on `wip/t35-typed-partials` at `565316a` from
`nonodb-cli/tests/sharded_cli_ops.rs` on a real database-scoped 10-shard
fixture (`ROOT/default/docs`), plus the daemon map/resize/exec/capabilities
integration. Raw test output: `data/t29/sharded_cli_ops.log`.

| Status | Rows |
|---|---:|
| PASS | 12 |
| EXPECTED_ERROR | 0 |
| NOT_RUN | 4 |
| DEFERRED | 0 |
| FAIL | 0 |
| **Total** | **16** |

## Rows

| id | command | status | evidence |
|---|---|---|---|
| FIX-01 | fixture | PASS | database-scoped `default/docs`, 10 shards, 40 sharded rows + 7 local rows |
| BA-01 | backup-all | PASS | instance image has `default/docs/catalog.json`, `CATALOG.lock` and all 10 `shard-NNNN/data.mdb`; manifest per-shard SHA-256 matches copied files |
| VB-01 | verify-backup (instance) | PASS | instance manifest verified: 1 database, 10/10 shards, 47 documents |
| VB-02 | verify-backup corrupted shard | PASS | exit non-zero, `hash_mismatch`, `shard=docs/shard-0007` |
| VB-03 | verify-backup missing shard | PASS | exit non-zero, `missing_artifact`, `shard=docs/shard-0003` |
| VB-04 | verify-backup (whole root) | PASS | `kind=nonodb-root-backup`, 10/10 shards, 32 documents |
| RA-01 | restore-all | PASS | nested `default/docs` restored, 40 managed rows reopen |
| INS-01 | inspect mixed root | PASS | no daemon; `audit: 7`, `docs: 40` (10 shards), `lookup: 30`, `total: 77 docs across 2 entries` |
| MAP-01 | map per shard + totals | PASS | 10 shard entries; `totals.map_size`/`totals.used_bytes` equal root + every shard exactly |
| MAP-02 | resize + map | PASS | resize grew 10/10 shards; following map reports the new size on 10/10 |
| EXEC-01 | exec typed error | PASS | unsupported `set_collection_events` body is byte-identical to `/default/v1/exec` (`unsupported_operation`) and exits non-zero |
| CAP-01 | capabilities | PASS | CLI document equals `/v1/capabilities`; sharded operation verdict table agrees (8 typed refusals) |

## Not run

| id | item | reason |
|---|---|---|
| MAP-03 | forced one-shard resize refusal | no failpoint injects a single shard refusing `resize_map`; the success path is proven 10/10 |
| DRILL-01 | `scripts/restore_drill.py` on a sharded root | T17 `restore --verify` is proven, but the scripted drill was not re-run on this fixture |
| EXEC-ALL | all 8 unsupported ops through `exec` | one representative unsupported op is diffed against the API; the capability table itself is checked for all 8 |
| BA-02 | root-level sharded collection via `backup-all` | acceptance fixture is database-scoped (`default/docs`); top-level `ROOT/<collection>` remains covered by `backup`, not `backup-all` |
