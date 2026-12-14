# T53 — post-T51c coverage reconciliation

Branch `wip/t35-typed-partials`, HEAD `eeb5fab` (this reconciliation is the T53
docs commit on that branch; the T19d supersede note below is the follow-up docs
commit on HEAD `b0e8a1e`). Scope: reconcile the
[T51c matrix](t51-coverage-matrix.md) with the commits that landed after it, so
every `NOT_RUN`/`DEFERRED`/blocked row carries an owner, a reason and a number,
and no new row is claimed as PASS without a committed artifact or test.

Commits reconciled: T16 `4b4d14b`, docs pass 6 `a753cfe`, T18/T27 Docker lab
`399846c`, T31 Prometheus `0a4445c`, T13a `c323e13`, T12b S3 `1f0c616`, T18b
`eeb5fab`.

No cargo build/test or measurement was run to *produce* the T51c numbers. The
only runs in this session are the verification runs listed in
§“Verification runs”.

## Row outcomes

| id | feature | status | evidence | owner | number / reason |
|---|---|---|---|---|---|
| V01 | T16 per-field vault, single store | PASS | `nonodb-core/tests/vault.rs` 5/5 (`4b4d14b`) | T16 (done) | 5 tests; clear tenant field, encrypted-by-default fields, per-field `bidx`, typed refusals |
| V02 | T16 sharded vault on 10 shards | PASS | `vault.rs::sharded_vault_ten_shards_enforces_the_same_contract`; `nonodb-daemon/src/sharding.rs::sharded_vault_tests::http_dispatch_create_write_read_rotate_delete` | T16 (done) | 10 shards; same policy/AAD/`bidx` on every shard; rotate/delete over HTTP |
| V03 | Vault on sharded storage in the shipped contract | PASS | `docs/vault.md`, `docs/sharding-backend-contract.md` §2.1 rule 3 (`a753cfe`) | T16 | documented per-field contract; no plaintext fallback |
| W13 | openCypher TCK, single store | PASS | `data/t18/tck-single.json` + `tck-compare.json` (`399846c`) | T18/T27 | 859/874 (0.9828), 0 known_gap, 15 unsupported; `total`/`counts`/`tck_commit` match `docs/tck-baseline.json` |
| W14 | openCypher TCK on a 10-shard collection | NOT_RUN | `data/t18/sharded-cypher.json`, `tck-sharded-10.log`, `tck-compare.json` → `sharded.status` | T18/T27 | 0 of 874 scenarios executed on shards; graph engine is store-backed (`Collection::set_graph_txn`, `GraphViewImpl::new`); T18b now refuses the cross-collection bind typed instead of succeeding |
| W15 | PyMongo on a real 10-shard collection | PASS | `data/t18/mongo-sharded.json` (`399846c`) | T18/T27 | 21 PASS / 1 EXPECTED_ERROR / 0 FAIL of 22 probes |
| W16 | real `mongosh` on a real 10-shard collection | PASS | `data/t18/mongosh.log` | T18/T27 | 14 PASS / 0 FAIL of 14 probes |
| W17 | live MongoDB → NonoDB migration, 10-shard target | PASS | `data/t18/migration.json`, `migration.migrate.json` | T18/T27 | 6 PASS / 0 FAIL; 125 documents in 3 collections; 10 shards each; unique non-`_id` index refused typed |
| O07 | Prometheus/Alertmanager firing on a 10-shard daemon | PASS | `data/t31/t31-prometheus-drill.json`, `data/t31/README.md` (`0a4445c`) | T31 | 7 alert rules fired (5 shard rules + disk + down); 57 active alert series at peak; rule file sha256 pinned. The 14 rules that were not forced are listed there with the missing signal (7 of 21 rules forced) |
| B04 | S3 backup/restore drill, 10 shards, MinIO | PASS | `data/t12b/s3/evidence.json`, `comparison.json` (`1f0c616`) | T12b | 16/16 checks true; 2,000 docs over 10 shards; per-shard sha256 and counts equal after restore; S3 object is the only stored copy, no local archive/staging remains |
| B05 | restore directly from the object store | NOT_RUN | `docs/backup.md` §“s3_restore remains local-carrier only” | T12b | 0 runs; `nonodb-cli restore` has no S3 reader, the drill downloads to a transient dir |
| B06 | 10M sharded export measurement | NOT_RUN | `docs/roadmap.md` (§Status: residual limits) | T12b | 0 export measurements at 10M |
| R10 | T13a local per-shard replication at 20M | PASS | `data/t13a/summary.md`, `t13a-verdict.json` (`c323e13`) | T13 | bootstrap 10/10 shards, 0 divergent over 20,000,000; interrupt+resume 0 divergent at 20,100,000; ACK/prune watermark 10050 = 100,500 records (was silently 0); promotion epoch 1, 0 lost writes |
| R11 | T13a remote replica bootstrap | PASS | `data/t13a/t13a-remote-drill.json`, `remote-*-snapshot.json` | T13 | 10/10 `shards/snapshot` 200s, 2,102,155,150 bytes; 20,100,000 = 20,100,000 rows, per-shard sha256 equal, 0 divergent shards |
| R12 | T13a remote live lag + incremental over network | NOT_RUN | `t13a-remote-drill.json::not_run` | T13 | 0 live-lag samples; primary daemon exited 2026-12-13T01:49:04Z with no shutdown/panic line, cgroup OOM log unreadable (`dmesg: Operation not permitted`), cause NOT_ESTABLISHED. Not a reported divergence |
| C01 | T19d gate-001..004 on `data/comparable-1m` | PASS | `data/t19d/gate-1m-after.json`, `t19d-artifact.json` (`1d5e1f3`) | T19d | unchanged baseline/thresholds: point p50 0.8714x, p95 0.0030x, find+limit 0.1358x, filter+sort 0.5348x, count 1.0368x |
| C02 | T19d 100M point p50 (wide-doc capacity note) | SUPERSEDED | `data/t19d/t19d-artifact.json` | T19d (dropped) | 0.016 ms vs 0.005738 ms = 2.79x; `point_sharded == point_shard_direct` (76-column row decode), not coordinator work. The owner withdrew the absolute 1.10x gate on 2026-12-13, so this row is **not applicable** — neither FAIL nor PASS, and **not counted** in the totals below. Kept as a capacity note (§“T19d — SUPERSEDED by owner decision”) |
| C03 | T19d 100M find+limit (wide-doc capacity note) | SUPERSEDED | `data/t19d/t19d-artifact.json` | T19d (dropped) | 1.984 ms vs 0.132506 ms = 14.97x; one ~132 KiB compressed bucket per shard from a 61 GB payload that does not fit RAM. Owner withdrew the gate on 2026-12-13, so this row is **not applicable** — neither FAIL nor PASS, and **not counted**. Kept as a capacity note |
| C04 | T19d 100M filter+sort and count | PASS | `data/t19d/t19d-artifact.json` | T19d | filter+sort 0.279x, count 1.148x; 1031 fixture mtimes unchanged (read-only session) |
| R13 | T13d sharded shadow replication to MongoDB at 1M | NOT_RUN | `docs/mongodb-shadow.md` | T13d | 0 of 1,000,000 shadowed writes; 0 p95 overhead measurements. A real `mongod` exists in the T18 Docker lab, so the old “no upstream” reason no longer holds |
| V04 | sharded vault 1M/100M timing | NOT_RUN | `data/coverage/report.md` `x-vault-*` rows (timing unmeasured) | T19d | 0 sharded vault timings; the vault surface itself is PASS (V01–V03) |

Rows changed from the T51c snapshot: N21 (1M gate) moves FAIL → PASS at the
canonical 1M fixture, and its 100M residual is split into C02/C03/C04. N23 (T13a
remote replica), N24 (TCK / live MongoDB / `mongosh`), N25 (alert firing), N26
(S3 drill) and N28 (sharded vault) are superseded by R10–R12, W13–W17, O07,
B04–B06 and V01–V03 above. N22 (1M-vs-100M paired table) is closed by C01–C04:
the table now exists in [Sharded performance](../../docs/sharded-performance.md).

**Update 2026-12-13 (owner decision, HEAD `b0e8a1e`):** C02 and C03 are no
longer FAIL. The owner withdrew the T19d absolute 1.10x/1.25x gate against the
193 B single-store baseline as not meaningful, so both rows are
`SUPERSEDED`/not-applicable and excluded from the counts. No further 100M
benchmark is run.

## T19d — SUPERSEDED by owner decision (not an open decision)

The owner took the decision on 2026-12-13: the absolute gate is not meaningful at
the 1M/100M comparison, so T19d is **dropped/superseded** — not PASS, not done.
The former A/B/C choice and the 100M gate are withdrawn. Accepted performance
evidence:

1. **1M standard vs 1M columnar sharded** — `gate-001..004` PASS against the
   unchanged single-store baseline on `data/comparable-1m` (point p50 0.8714x,
   p95 0.0030x, find+limit 0.1358x, filter+sort 0.5348x, count 1.0368x; gate
   report PASS, 0 failures/warnings).
2. **1M columnar sharded vs 100M columnar sharded** — same-shape scaling: point
   p50 3.20x, point p95 3.88x, find+limit 110.2x, filter+sort 0.52x, count 1.11x.

C02/C03 remain useful as a **capacity note** for the 100M 76-column fixture (~61
GB, does not fit in RAM): the residual is the row-decode/bucket-read floor, not
coordinator work. The detailed numbers are in
[Sharded performance](../../docs/sharded-performance.md) and
`data/t19d/t19d-artifact.json`.

## Counts

T51c snapshot (unchanged, 168 rows): 131 PASS, 16 EXPECTED_ERROR, 15 NOT_RUN,
5 DEFERRED, 1 FAIL.

The 21 T53 rows above replace seven superseded rows (N21, N22, N23, N24, N25,
N26, N28), so the net row delta is +14:

| status | T51c | T53 delta | live total |
|---|---:|---:|---:|
| PASS | 131 | +13 (V01–V03, W13, W15–W17, O07, B04, R10, R11, C01, C04) | 144 |
| EXPECTED_ERROR | 16 | 0 | 16 |
| NOT_RUN | 15 | −5 old (N22–N26) +6 new (W14, B05, B06, R12, R13, V04) | 16 |
| DEFERRED | 5 | −1 old (N28) | 4 |
| FAIL | 1 | −1 old (N21 now PASS at 1M) | 0 |
| **counted total** | **168** | **+12 counted** | **180** |
| SUPERSEDED (not counted) | 0 | +2 (C02, C03) | 2 |
| listed rows | 168 | +14 | 182 |

There are **no live FAIL rows**. The two former FAILs (C02, C03) are
`SUPERSEDED`/not-applicable after the 2026-12-13 owner decision and are excluded
from the counted totals; they are shown above the line as capacity notes, never
as PASS and never as waived. N21 is PASS at the canonical 1M because the same
unchanged gate passes there (`0.8714x`); the historical `5.5769x` is quoted, not
re-measured.

## Owner/reason/number for every open row

- W14 sharded TCK — owner T18/T27 — reason: store-backed graph engine cannot
  bind two sharded collections — number: 0 of 874 TCK scenarios on shards.
- R13 T13d sharded shadow 1M — owner T13d — reason: 1M shadowed-write run and
  p95 overhead gate not executed — number: 0 of 1,000,000 writes.
- V04 sharded vault timing — owner T16 (was T19d, now dropped) — reason: no 1M/100M timing for the
  (now supported) vault surface — number: 0 timings.
- B05 restore from the object store — owner T12b — reason: no S3 reader in the
  CLI restore path — number: 0 runs.
- B06 10M sharded export — owner T12b — reason: no 10M export harness run —
  number: 0 measurements.
- R12 remote live lag/incremental — owner T13 — reason: primary daemon exit,
  cause NOT_ESTABLISHED, post-bootstrap over-network leg not executed —
  number: 0 live-lag samples (bootstrap 20,100,000 docs checksum-equal).
- T19d — **SUPERSEDED by owner decision (2026-12-13)**, not an open item:
  the absolute 1.10x/1.25x gate against a 193 B single-store baseline is not
  meaningful, so C02/C03 are not-applicable and no further 100M benchmark is
  run. Accepted evidence: 1M standard vs 1M columnar sharded, and 1M vs 100M
  columnar sharded scaling.
- T42 accumulators at 100M — DEFERRED, owner T42, 0 of 100,000,000 documents.
- T47 100M/vector scale — DEFERRED, owner T47, 0 of 100,000,000 documents,
  0 vector fields.
- S30/S31 hybrid/vector 1M — NOT_RUN, owner T38d/T47, 0 graph definitions and
  0 vector fields in the frozen 1M fixture.
- P22 daemon-level HTTP prune test — NOT_RUN, owner T13/T50b, 0 daemon tests
  (core ACK plan/apply is tested; T13a `c323e13` adds the catalog-route
  assertion only).
- T1b kill -9 ×20 catalog writes, T4 int64/Decimal128 `$sum` + >1 MiB 413,
  T7 concurrent same-`request_id` replay, T9e 1M/100M paired probe, T16a real
  encrypted host, T26 relaxed+sync / `MDB_DBS_FULL` / 30 s stalled shard /
  backfill 3.00x / migration downgrade — 0 measurements each; owners unchanged
  from the T51 matrix.

## Stale claim fixed

`data/coverage/report.md` and `contract-report.md` described the `x-vault-*`
rows as "vault is excluded by the 2026-12-06 decision". That decision is
superseded by T16 (`4b4d14b`): a sharded `profile: "vault"` collection is served
under the per-field contract; only the 1M/100M *timing* of those rows is still
unmeasured. Both generated reports now carry a reconciliation note, and the
generators (`scripts/coverage/{enumerate,measure_contract,build_row_timings}.py`)
no longer emit the stale reason.

## Verification runs (this session)

| run | command | result |
|---|---|---|
| sharded client/library acceptance, 10-shard fixture | `python3 scripts/t27_acceptance.py --out data/t53/t27` | 9 PASS / 1 EXPECTED_ERROR / 2 NOT_RUN / 0 FAIL (`WRITE-1000`: 10 shards, 1000 inserts, per-shard rows sum 1000). Evidence: `data/t53/t27/` |
| CLI/GUI-parser/clients/limits/monitoring acceptance | `python3 scripts/t17_acceptance.py --out data/t53/t17` | 39 PASS / 5 EXPECTED_ERROR / 2 NOT_RUN / 1 DEFERRED / 0 FAIL. Evidence: `data/t53/t17/` |
| T18b 10-shard regression suite | `cargo test -p nonodb-daemon --test t18b_sharded_regressions` | 3 passed / 0 failed |
| T16 vault suite | `cargo test -p nonodb-core --test vault` | 5 passed / 0 failed (includes the 10-shard test) |
| T16 sharded vault daemon test | `cargo test -p nonodb-daemon --bin nonodb-daemon sharded_vault` | 1 passed / 0 failed |

The t17 run still prints `TCK-01 NOT_RUN` and `MON-06 NOT_RUN` inside the
script's own row set. Those rows describe what *that script* exercised; the
TCK/`mongosh`/driver and alert-firing evidence is the T18/T31 lab above, so the
script's wording is a stale in-script label, not a missing artifact.
