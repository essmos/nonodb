# Operational runbook

This is the short on-call companion to the
[monitoring guide](monitoring.md). Alert names refer to
[`deploy/prometheus-alerts.yml`](../deploy/prometheus-alerts.yml).

## Sharded collections

Use `/readyz` and `/readyz/write` first. Both return `503` with
`sharded.failing_shards[]`, where each entry names `database/collection#shard`,
the shard path, and `readable` / `writable` / `error`. `/metrics/prometheus`
exports the same state as `nonodb_shard_ready`, `nonodb_shard_writable`,
`nonodb_shard_stale`, `nonodb_shard_routing_epoch` and
`nonodb_collection_routing_epoch`.

### NonoDBShardOffline

1. Run `curl -fsS http://127.0.0.1:7878/readyz`; the body names the failing
   shard. A missing `data.mdb` is a failed shard, not an empty shard.
2. Check the data volume (`nonodb_disk_used_ratio{mount="data"}`), permissions,
   and daemon log (`storage`, `io`, LMDB map full).
3. Do not delete or recreate the shard directory. Stop the daemon and restore
   only that shard from its own backup:
   `nonodb-cli shard-restore <data-root> <collection> <shard> <backup-shard-dir>`.
   The command takes the catalog lock, verifies the backup's key range, document
   count and SHA-256 before and after the copy, and never rewrites another
   shard. Then start the daemon and re-check `/readyz`. If the shard cannot be
   restored, repair the catalog with the offline `shard-repair` tooling.
4. Reads for ids routed to the failed shard fail closed with
   `unavailable_shard` (HTTP `503`) naming the shard; reads routed to healthy
   shards continue. A scatter that needs every shard fails typed instead of
   returning a partial page.

### NonoDBShardDiskHigh / NonoDBShardMapUsedHigh

- Disk: free or move the data volume. An LMDB map resize does not add
  filesystem capacity.
- Map: use `map_info`/`resize_map` before writes hit the limit. The ratio is the
  shard's LMDB high-water mark divided by that shard's own map size, so one
  shard can warn while the others are fine. `resize_map` grows every shard and
  persists the new floor; `nonodb_shard_map_headroom_warning` reports the shard
  from `NONODB_MAP_HEADROOM_PERCENT` (default `80`). A write that still hits
  the map fails with `storage_full` naming the shard, never a generic error.
- If one shard is much larger than the others, treat it as a shard-key skew
  problem rather than resizing every shard.

### NonoDBShardSkewHigh

`nonodb_shard_row_skew_ratio` is `max shard rows / average shard rows`, the same
value the GUI Shards panel shows. Inspect the per-shard rows and the hot shard
key. Rebalance by choosing a higher-cardinality shard key or by a planned
add-shard/reshard; do not move documents by hand.

### NonoDBShardEpochMismatch

A shard/cache is serving an older routing epoch than `catalog.json`
(`nonodb_shard_stale == 1` or the epoch gauges differ). The read path refreshes
or fails closed rather than using the stale map. Check whether a replication
join or out-of-band catalog publish is still in progress, restart the daemon if
the cache does not converge, and verify all shard catalog versions match before
promoting a replica.

## Volume and key lifecycle (T16a)

### Daemon exits 78 with `volume_*` (startup refused)

The volume guard refused the start before touching the data root. Read the
`volume_*` codes in the message — each one names the target and the device or
path. `docs/volume-lifecycle.md` lists them all.

```bash
journalctl -u nonodb -n 40 | grep -o 'volume_[a-z_]*'
sudo python3 scripts/volume_lifecycle_check.py \
  --data /var/lib/nonodb --backup-staging /var/lib/nonodb/.backup-staging \
  --attestation-out /var/lib/nonodb/.volume-attestation.json
```

| Code | First thing to check |
|---|---|
| `data_root_unmounted` | `cryptsetup open`/`zfs load-key` ran; `findmnt /var/lib/nonodb` shows the encrypted device — do not start on the bare parent filesystem |
| `volume_not_unlocked` / `volume_attestation_stale` | the attestation says `locked` or is older than `NONODB_VOLUME_ATTESTATION_MAX_AGE_SECS`; unlock, then re-run the check |
| `volume_unencrypted` | the path sits on a plain device; move it to the LUKS/ZFS dataset |
| `volume_encryption_unverified` | the host view cannot prove it (ZFS without `zfs get`, overlay, container). Run the check on the host and set `NONODB_VOLUME_ATTESTATION` |
| `swap_unencrypted` / `swap_unverified` | disable swap, use zram, or put swap on a dm-crypt device |
| `key_inside_data_volume` | move the key out of the data root; a key on the volume it protects is not a separate protection domain |

Exit `78` (`EX_CONFIG`) is deliberate: a supervisor must not treat it as a
transient crash. Fix the host, then start again.

## Time-series compaction failures

A pending compaction is stored in `<database>/.timeseries-compact-requested`.
Its JSON holds `attempts`, `next_retry_ms`, and `last_error`; attempts and the
next retry time are fsynced before each copy. A failed or OOM-killed compaction
leaves the original `data.mdb` serving, logs a warning, and does not stop the
daemon or trigger a restart loop.

1. Find the failure in logs and metrics:
   `nonodb_ts_compaction_errors_total` (failed or OOM-killed attempts),
   `nonodb_ts_compaction_attempts_total` (started attempts),
   `nonodb_ts_compaction_backoffs_total` (checks deferred by backoff or the
   attempt limit, startup and online),
   `nonodb_ts_compaction_skips_total` (database busy with active requests/streams
   or a held compaction lock), and `nonodb_ts_compaction_exhausted_total`
   (attempt limit reached, automatic retries stopped). Lock contention is
   deferred without incrementing attempts or setting backoff.
2. Read the marker for the used attempt state and last error:
   `cat /var/lib/nonodb/<db>/.timeseries-compact-requested`.
3. If the worker was killed with SIGKILL (common in a memory cgroup), keep
   `NONODB_TS_COMPACT_WORKER=1`, lower `NONODB_COMPACT_CACHE_FLUSH_MS`, or give
   the container more memory. The copy is staged as `data.mdb.compacting` and
   needs room for one compacted copy.
4. After `NONODB_TS_COMPACT_MAX_ATTEMPTS` (default 5) automatic attempts stop,
   a warning is logged, `nonodb_ts_compaction_exhausted_total` increments, and
   the marker remains for the operator. Fix the cause, then either raise
   `NONODB_TS_COMPACT_MAX_ATTEMPTS` (`0` removes the limit) or remove the
   marker. If the database is retained and still needs shrinking, stop the
   daemon and run `nonodb-cli compact <data-root>/<db>`; it recovers an
   interrupted swap first, uses the same lock, verification, and atomic swap,
   removes the request marker on success, and refuses while the daemon still
   holds the database open (shared `.compact.lock`). Removing the marker while
   `data.mdb` is valid is safe.
5. If startup fails with `refusing to open ... data.mdb is missing` or
   `no verifiable data.mdb`, the directory was left without a readable live
   file. Do not delete `.timeseries-compact-requested`,
   `data.mdb.before-compact`, or `data.mdb.compacting`. Stop the daemon, copy
   the directory aside, and restore a verified backup. A valid backup is
   promoted automatically on the next start; a partial staged copy is refused
   and kept for inspection. If a compaction or recovery reports that the lock is
   held ("another compaction is already running or the database is open"), a
   live daemon or compactor owns the directory: stop it and retry instead of
   deleting artifacts. During an online compaction, normal requests for that
   database receive `database_compacting` (HTTP 503) while `/healthz`,
   `/readyz`, `/metrics`, and admin endpoints remain responsive. If the error says `data.mdb is a mount point or busy`
   (`EBUSY`), the file is a bind mount and cannot be swapped atomically;
   replace it with a regular file or disable compaction for that database. A
   zero-byte `data.mdb` from an interrupted first initialization can be removed
   only when no marker or backup/staged artifact exists.
