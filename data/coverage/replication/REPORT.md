# Sharded replication evidence

Branch: `experiment/ts-general` (committed in `d4939c7`). Work root: `data/coverage/replication/`.

## Implemented design

- Replication log remains **per shard**: every shard is a normal `nonodb_core::Store` with its own `_replication` database and local `replication:seq`. A shard write and its log record are appended in the same LMDB transaction (`Store::append_replication_txn_ops_with_epoch_in`). There is no coordinator and no second fsync.
- `nonodb-core/src/shard_replication.rs` discovers shard layouts, reads per-shard head/applied/lag, applies contiguous transactions from the persisted per-origin applied cursor, performs full-root copy/hard resync, computes the global prune watermark, and performs manual promotion.
- Full-root copy includes `catalog.json`, `CATALOG.lock`, every shard `data.mdb`, every `seg/` and `colproj-*` sidecar, `search/`, `vector-ann/`, auth registry files inside the root, `webhooks-state.json`, and database/job/stream metadata stored in the LMDB roots. Node-local `.node` and LMDB `lock.mdb` files are intentionally not copied.
- Sharded document writes in `nonodb-core/src/shard.rs` capture `insert`, `update`, `delete`, `find_and_modify`, and batched inserts atomically when a replication context is installed. The daemon installs that context from `NONODB_REPLICATION_ORIGIN`/`NONODB_NODE_ID` and the active epoch.
- Apply resumes from `replication:applied:<origin>` in each replica shard. No cursor is guessed from a head.
- Lag is reported per shard plus `max_lag`.
- Promotion is manual: `nonodb-cli shard-replication promote` prints the per-shard table, refuses on the first lagging shard and names it, requires peer-token rotation fencing (refuses when no auth/token file is available), writes the epoch into every replica collection catalog **before** writing the role marker, then reports success.
- `prune_replication_through` uses `min(applied)` across shards as the global watermark and never prunes above it.
- Hard resync removes every `shard-*` directory (including stale extra shards) before copying the full root.
- User-visible watch/stream/outbox ordering stays on the existing events sequence; this change does not use `_replication` for global order.
- Transport is the data-root filesystem interface. A remote deployment mounts/exposes the remote root through its tunnel (for example SSHFS) and points `--source` at it; the local fallback proof uses `data/coverage/replication/work/{primary,replica}`.

## Acceptance evidence

All paths are below `data/coverage/replication/`.

1. **100000 inserts, 0 divergence** — `acceptance.json`
   - `rows_inserted = 100000`, 10 shards.
   - `diverged_shards = 0`; per-shard row counts and sorted `_id` SHA-256 checksums are equal on primary and replica.
   - Replicated full-root artifacts also include `auth.json` and `webhooks-state.json`.

2. **Per-shard and maximum lag** — `acceptance.json`, `lag-before.json`
   - Before sync every shard: `head=50, applied=0, lag=50`; `max_lag=50`.
   - After sync: `max_lag=0`; after deliberate one-shard lag: `default/docs/9 head=51 applied=50 lag=1`.

3. **Refused promotion names the lagging shard** — `acceptance.json`
   - `code=replication_lag`, `lagging_shard="default/docs/9"`, `lag=1`, `applied=50`, `head=51`, `promoted=false`.

4. **Zero lost writes after caught-up promotion** — `acceptance.json`, `promotion.json`
   - Promotion: `role=primary`, `epoch=1`, `max_lag=0`, fencing method `peer_token_rotation`.
   - 100 post-promotion writes were accepted on the promoted replica.
   - `expected_rows_after_post_writes=100101`, `actual_rows_after_post_writes=100101`, `lost_writes=0`, `pre_promotion_rows_preserved=true`.

5. **Prune watermark** — `prune.json`
   - `watermark=50`, `pruned_records=500`, every shard pruned through exactly the minimum applied seq.

6. **Hard resync removes stale data** — `resync.json`
   - A stale `default/docs/shard-9999/data.mdb` was created under the replica.
   - Resync reported `cleared_shards=11`, `cleared_collections=1`; the stale directory no longer exists and the copied root has `max_lag_after=0`.

7. **Performance / capacity** — `timing.json`, `comparable-1m-sync.json`, `lookup-sharded-1m-sync.json`, `shard-perf-write-status-100m.json`
   - Warm status/lag at 1M: median 257 ms (10 shards, `data/comparable-1m`); 235 ms (3 shards, `data/lookup-sharded-1m`).
   - Warm status/lag at 100M: median 260 ms (`data/shard-perf-write`). Ratio `260/257 = 1.01`, within `<= 3.00`.
   - Full-root sync at 1M: 1036 ms (10 shards, 481 MB) and 1635 ms (3 shards, 349 MB).
   - 100M full-root sync/apply/prune/promotion were not run: the full `data/shard-perf-write` copy is 60 GB, the host has 119 GB free and the VPS reports 66 GB free, both below the required `>= 120 GB` gate. No VPS host/tunnel endpoint is configured (`~/.ssh/config` is absent; only local keys are present). This is the named-tier blocker, not a skipped step.
   - 100000 inserts into the fresh evidence root took 564489 ms; sync of the resulting 500 per-shard transactions took 136 ms.

## Reproducible commands

```sh
export PATH=/root/.cargo/bin:$PATH

# Unit/integration tests for the new mechanism
cargo test -p nonodb-core shard_replication
cargo test --workspace
cargo fmt --all -- --check
cargo clippy -p nonodb-core -p nonodb-daemon -p nonodb-cli --all-targets -- -D warnings

# 100k acceptance run (rebuildable with --force)
cargo run -q -p nonodb-cli -- shard-replication evidence \
  --rows 100000 --shards 10 --out data/coverage/replication --force

# Inspect lag / sync / promote / prune / hard resync
cargo run -q -p nonodb-cli -- shard-replication status \
  --source data/coverage/replication/work/primary \
  --replica data/coverage/replication/work/replica --origin node-a --json
cargo run -q -p nonodb-cli -- shard-replication sync \
  --source data/coverage/replication/work/primary \
  --replica data/coverage/replication/work/replica --origin node-a --json
cargo run -q -p nonodb-cli -- shard-replication promote \
  --source data/coverage/replication/work/primary \
  --replica data/coverage/replication/work/replica --origin node-a \
  --auth-file-primary data/coverage/replication/work/primary/auth.json \
  --auth-file-replica data/coverage/replication/work/replica/auth.json --json
cargo run -q -p nonodb-cli -- shard-replication prune \
  --replica data/coverage/replication/work/replica --origin node-a --json
cargo run -q -p nonodb-cli -- shard-replication resync \
  --source data/coverage/replication/work/primary \
  --replica data/coverage/replication/resync-replica --origin node-a --epoch 1 --json

# 1M fixture timing (read-only source; replica root is disposable)
cargo run -q -p nonodb-cli -- shard-replication sync \
  --source data/comparable-1m \
  --replica data/coverage/replication/replica-comparable-1m --origin evidence-1m --epoch 1 --full --json

# 100M status timing (read-only; no 60GB copy)
cargo run -q -p nonodb-cli -- shard-replication status \
  --source data/shard-perf-write \
  --replica data/coverage/replication/replica-100m-not-created --origin evidence-100m --json
```

## Files changed

- `nonodb-core/src/shard_replication.rs` (new): per-shard discovery/lag/apply/full-root/resync/prune/promotion engine and unit tests.
- `nonodb-core/src/shard.rs`: optional per-shard write capture in the same transaction; explicit shard environment close helper; `replication_epoch` catalog field.
- `nonodb-core/src/lib.rs`: module export.
- `nonodb-core/src/store.rs`, `nonodb-core/src/logical.rs`: new catalog field initializers only.
- `nonodb-daemon/src/sharding.rs`: installs the replication context on cached sharded handles; restores the P0 unsupported matrix guards required by the existing tests.
- `nonodb-cli/src/shard_replication.rs` (new): `shard-replication status|sync|resync|prune|promote|evidence` operator commands, peer-token fencing, acceptance generator.
- `nonodb-cli/src/main.rs`: command/usage wiring.

No production VPS step was performed; the exact missing precondition is recorded above. The mechanism itself is transport-agnostic over the data-root filesystem and was proven end-to-end against the second local root.
