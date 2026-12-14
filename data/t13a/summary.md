# T13a — per-shard replication at 20M, plus a remote replica attempt

Worker validation of the owner's claim that T13a was tested on ~20M data.
Branch `wip/t35-typed-partials`, code commit `c323e13`, base for the run
`4b4d14b`.

## What ran

1. **Fixture** — `data/t13a/primary`, 10 shards, `ShardKey::Hash`, map size
   2 GiB, 20,000,000 small documents (`{_id, n, s}`), built through
   `ShardedCollection::insert_many` with per-shard replication capture.
   Build: 1566.9 s, 5,525,175,212 bytes on disk, 10,000 replication
   transactions per shard, per-shard counts 1,999,543–2,000,733.
2. **Local per-shard replication drill** (`t13a_drill drill`, real
   `sync_shard_logs` / `apply_shard_txns` / `plan_shard_prune` /
   `apply_shard_prune` / `promote_replica`):
   - status before: every shard lag = its head (max 10000), replica absent;
   - full bootstrap sync: 10/10 shards copied, max lag after = 0, 0 divergent
     shards over exactly 20,000,000 documents (count + sorted-`_id` SHA-256);
   - incremental tail: 100,000 new documents, replica interrupted after 20
     transactions per shard (lag 30 on every shard), then resumed from the
     persisted cursor (300 transactions applied), max lag 0, 0 divergent
     shards at 20,100,000;
   - ACK/prune: planning without ACKs refused with `no_replica_acks`;
     with per-shard ACKs recorded at the source head the plan watermark was
     10050, 100,500 log records were pruned, max lag stayed 0, 0 divergent
     shards and a following sync applied 0 transactions;
   - manual promotion succeeded (epoch 1), no writes lost.
3. **Remote replica** — second host genuinely available: the old VPS
   `ubuntu@10.0.0.10` (`vps-b7d3a1b2`) accepts `/root/.ssh/id_migrate`
   (the CT100 `id_ed25519` is still not authorised). A replica daemon on the
   VPS pulled the sharded collection from a primary daemon on CT100 through an
   SSH tunnel (`-R 17978 -> 17878` for the primary API, `-L 27878 -> 7878`
   for the replica API) using the daemon's per-shard HTTP endpoints.
   - 10/10 `shards/snapshot` requests returned 200 (210 MB each, 2,102,155,150
     bytes on the replica disk);
   - 106 `shards/catalog` 200s and 1167 per-shard ACK 200s;
   - offline compare of the remote replica against the primary: 10/10 shards
     equal, 20,100,000 = 20,100,000 rows, 0 divergent shards, identical
     per-shard sorted-`_id` SHA-256.
   - NOT_RUN: live `/v1/replication/status` `sharded.caught_up` and the
     post-bootstrap incremental-over-network leg. The primary daemon process
     disappeared at 2026-12-13T01:49:04Z with no shutdown/panic line while
     serving ACK writes; the container cannot read the kernel OOM log
     (`dmesg: Operation not permitted`) and the cgroup OOM counter is
     cumulative, so the exact cause is **NOT_ESTABLISHED**. Every data request
     had already returned 200 and the replica bytes match the primary, so this
     is not a replication divergence.
   - Also observed (not fixed): the first remote attempt used the pairing/join
     flow; after the join-controlled restart the replica's pull requests were
     rejected with `401 invalid or unknown token` on the primary. The manual
     `NONODB_REPLICATION_SOURCE` / `NONODB_REPLICATION_SOURCE_TOKEN` path
     worked, which is what the successful transfer used. Setting
     `NONODB_REPLICATION_ORIGIN=node-b` on a replica additionally makes
     `/v1/replication/status` read `applied` for `node-b` (0) instead of the
     applied source origin (`node-a`), so `sharded.caught_up` stays false even
     when all data is applied; the drill was re-run without that variable.

## Bugs found and fixed (`c323e13`)

1. `plan_shard_prune` used `min(applied, ack)`. A real primary never applies
   its own origin, so `applied` is 0 and ACK pruning silently pruned nothing
   (observed on the 20M primary: watermark 0, 0 records). Safe point is now
   the replica ACK capped by the source head. Run 2: watermark 10050,
   100,500 records pruned.
2. `sorted_id_checksum` used an unbounded `find`; at 2,000,276 rows per shard it
   failed with the 100,000-document materialisation budget, blocking the
   acceptance checksum (and `sharded_pitr` verify, whose helper is the same).
   It now streams ids through `find_stream`; a 20M snapshot completes.
3. `GET /v1/replication/shards/catalog` resolved only a shard-relative path.
   The replica bootstrap sends `collection_root` from the shard listing, so it
   received `400 unknown_shard` and a remote sharded replica could never
   install the catalog before data. The handler now accepts the documented
   collection root and keeps the shard-relative form as a fallback.

## Tests

- `nonodb-core` `tests/shard_replication.rs`: 14 PASS (3 new: real-primary ACK
  prune, ACK capped at source head, checksum >100k per shard).
- `nonodb-core` `tests/sharded_pitr.rs`: 7 PASS; `nonodb-cli`
  `tests/sharded_pitr.rs`: 2 PASS.
- `nonodb-daemon` `tests/shard_replication_http.rs`: 3 PASS (new assertion that
  `?path=default/docs` returns the same catalog as the shard-relative form).

## Artifacts (`data/t13a/`)

| File | Meaning |
|---|---|
| `t13a-build.json` | 20M build: timing, bytes, per-shard rows/heads/checksums |
| `t13a-artifact.json`, `t13a-verdict.json` | clean local drill (bootstrap, resume, ACK/prune, promotion) |
| `run1-prune-zero/` | first local drill that exposed the ACK-prune bug (watermark 0) |
| `t13a-remote-drill.json` | remote replica: host facts, 10/10 snapshots, ACK counts, checksum equality, NOT_RUN reasons |
| `remote-primary-snapshot.json`, `remote-replica-snapshot.json` | per-shard rows + sorted-`_id` SHA-256 used for the comparison |
| `t13a_drill.rs` | the throwaway harness (place under `nonodb-core/examples/`, build with `cargo build --release --example t13a_drill`) |
| `build.log`, `drill.log` | raw phase output |

Disk: primary 5,561,625,715 B, local replica 5,561,389,286 B, remote replica
2,102,155,150 B (snapshot copies are LMDB-compacted). No dataset was copied or
deleted outside `data/t13a/`; `data/shard-perf-write` was never touched.

## Verdict

Local 20M per-shard replication claim: **validated** — 0 divergent shards over
20,000,000 documents at bootstrap and 20,100,000 after resume, per-shard lag
reported and driven to 0, ACK/prune now actually prunes, promotion succeeds.
Remote replica of 20,100,000 documents: **transferred and checksum-equal**, but
its live-status/incremental legs are **NOT_RUN** for the primary-daemon exit
stated above, not reclassified as PASS.
