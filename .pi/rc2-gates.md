# v0.39.0-rc.2 release gates

Branch: `release/0.39`. Merged tree: release rc.2 versions/changelog plus
`integration/main-plus-sharding` at `0c46372` (PR head `80bba7c` for CI).
Host date: 2026-12-14 UTC. Toolchain: rustup `stable` (rustc 1.100.1); `cargo`
from `/root/.cargo/bin` because `/usr/bin/cargo` is 1.85.1 and cannot build the
locked dependencies. Cargo commands ran under `flock /tmp/nonodb-cargo.lock`; no
`cargo clean` was used.

Status vocabulary: **PASS**, **EXPECTED_ERROR**, **NOT_RUN** (with the reason),
**DEFERRED**.

## Versions

| Artifact | Version |
|---|---|
| Cargo workspace (`Cargo.toml`, `Cargo.lock`) | `0.39.0-rc.2` |
| Python client (`client/pyproject.toml`, `client/nonodb.py`) | `0.39.0rc2` |
| npm client (`client/node/package.json`) | `0.39.0-rc.2` |

No tag, push, publish or registry upload was performed.

## Merged-state evidence (integration `0c46372` / PR head `80bba7c`)

### CI

**PASS.** GitHub Actions run **49373020643** on PR head `80bba7c` is green:
**5/5 checks** passed, including formatting, clippy `-D warnings`, Rust tests
and the GUI Playwright checks (`gui_graph_test.py` runs only in CI).

### Local full sweep

**PASS.** Local full sweep on `0c46372`: **44 PASS** — 43 Python/shell test
scripts PASS plus `cargo test --all-targets --all-features` PASS (160 suites,
1263+ tests passed, 0 failed).

### openCypher TCK

**PASS.** **859 / 874 (98.28%)** with **`known_gap: 0`** and 15 explicit
unsupported cases on every measured profile: standard, columnar (one-shard
default), `--shards 3` and `--shards 10`. Evidence:
`data/tck-baseline.json`, `data/t18/sharded-cypher.json` and
`data/t18/tck-sharded-10.json`.

### Formatting and lint

| Check | Result |
|---|---|
| `cargo fmt --all -- --check` | **PASS** (clean) |
| `cargo clippy --locked --all-targets --all-features -- -D warnings` | **PASS** (clean) |

### GUI

| Check | Result |
|---|---|
| `scripts/gui_graph_test.py` (local) | **NOT_RUN** — Playwright is available only in CI |
| GUI Playwright checks (CI run 49373020643) | **PASS** |
| `gui` `npm test` local | **NOT_RUN** — `gui/node_modules` is absent |

## Pre-merge rc.2 gate smoke (release `d5e3512`)

These checks were run before merging `integration/main-plus-sharding` and are
retained as historical evidence for the rc.2 release files; they were not all
re-run after the merge.

### Gate 1 — existing 0.38 standard DB opens unchanged

**PASS.** Fixture `data/t36-standard-1m` (`standard` collection `docs`,
1,000,000 documents) opened by the rc.2 daemon as `version="0.39.0-rc.2"`;
`count docs` = 1,000,000; `verify` reported 1,000,000 documents and
205,334,448 document bytes, 0 secondary/text/fuzzy indexes, 0 history/TTL
entries. The on-disk `data.mdb` SHA-256 can change on any LMDB open (meta
pages), so the evidence is identical logical content, not byte identity. The
v0.38.0 daemon from tag `v0.38.0` opened the same copy and returned 1,000,000.

### Gate 2 — migrate-collection 10k and 1M with --verify

- **10k: PASS.** 9,999 visible documents (10,000 inserted, 1 deleted), history
  enabled after inserts with 100 updates, 2 secondary indexes, TTL 3600;
  migration reported `documents=9999`, `history_ids=101`, `indexes=2`,
  `ttl_seconds=3600`, `counts_checksum_history_indexes_ttl=equal`,
  `verified=true`, `source_dropped=false`; source stayed `standard` and intact.
- **1M: NOT_RUN — command timed out.** The 1M `standard` source did not finish
  `--verify` inside the rc.2 gate window (over 40 minutes); see Known
  limitations.

### Gate 3 — backup / restore on one- and two-shard collections

**PASS.** Collections `one` (1 shard) and `two` (2 shards), 4,000 documents
each: backup reported 8,000 documents; `verify-backup` PASS; restore to a fresh
root produced 2 collections / 3 shards with per-shard SHA-256 values present and
clean; restored `verify` PASS.

### Gate 4 — replication and PITR on one and two shards

- **Shard replication: PASS.** `shard-replication sync --full` copied 3 shards
  (`partial=false`, `max_lag_after=0`); replica inspect showed 4,000 documents
  per collection on 1 and 2 shards; status `caught_up=true`, `max_lag=0`.
- **Sharded PITR: PASS for snapshot, verify and snapshot-only restore; WAL
  replay NOT_RUN.** Snapshot `catalogs=2 shards=3 data_bytes=1945600`;
  verify-snapshot `rows=8000 shards=3 mismatched=[]`; restore
  `snapshot_only=true`; restored inspect correct. `wal-archive` appended 0
  transactions because PITR/WAL was not enabled for the fixture, so restore to
  a timestamp was refused (`pitr_wal_missing`) and `--allow-snapshot-only` was
  used. Actual WAL replay to a timestamp is **NOT_RUN** (needs a PITR-enabled
  fixture).

### Gate 5 — downgrade behaviour

**PASS (documented, typed).** v0.38.0 built from tag `v0.38.0` opened a
`standard` copy and served `count docs` = 1,000,000. A sharded/columnar 0.39
data root was rejected at startup with exit code 1 and
`Error: "open database \`default\`: unknown collection profile \`columnar\`"`.
Keep a `standard` copy or backup for rollback.

### Gate 6 — formatting and targeted tests (pre-merge)

**PASS** for `cargo fmt --check`, `columnar_migration`, CLI migrate tests,
sharded events/webhooks/auto-grow/stream-watch, sharded daemon debug tests
(33), and Python client syntax/version `0.39.0rc2`. GUI `npm test` was NOT_RUN
because `gui/node_modules` was absent. The post-merge merged-state evidence
above supersedes the pre-merge lint/TCK notes.

## Honest NOT_RUN / DEFERRED list

- **NOT_RUN:** 1M-document `migrate-collection --verify` (timed out in the rc.2
  gate window; 10k passed).
- **NOT_RUN:** sharded PITR WAL replay to a timestamp (fixture was not
  PITR/WAL-enabled; snapshot/verify/snapshot-only restore passed).
- **NOT_RUN:** 1M/overhead MongoDB shadow acceptance (no MongoDB upstream in
  this environment).
- **NOT_RUN (local only):** `scripts/gui_graph_test.py` and GUI `npm test`
  locally; Playwright ran and passed in CI run 49373020643.
- **NOT_RUN:** tag, push, publish and registry upload (prohibited for this
  task).
- **DEFERRED:** cross-shard transactions and cross-shard data+event
  transactions; automatic growth rebalance/key-range split/remote shards;
  cross-collection sharded graph engine; resumable/batched compacting
  migration for large collections; sharded `_events` stream backing and
  `prune_stream`; sharded event retention.
