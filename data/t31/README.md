# T31 - Prometheus + Alertmanager firing drill (2026-12-13)

Docker drill that proves the sharded alert rule set in
`deploy/prometheus-alerts.yml` actually reaches Alertmanager as a firing
notification, not just that the expressions parse.

Summary: `t31-prometheus-drill.json`. Rule files: `rules/`. Raw evidence:
`artifacts/`.

## What ran

| Piece | Value |
|---|---|
| Network | `t31-drill` bridge, gateway `172.19.0.1` (removed after the drill) |
| Prometheus | `prom/prometheus:v2.55.1`, scrape/eval `2s`, target `172.19.0.1:17878` |
| Alertmanager | `prom/alertmanager:v0.27.0`, webhook receiver `t31-webhook:8099` |
| Daemon | `target/debug/nonodb-daemon` on TCP `0.0.0.0:17878` + Unix socket, bearer `metrics:read`/admin token from `NONODB_AUTH_FILE` |
| Fixture | five collections, 42 physical shards total: `docs` 10, `epochdocs` 10, `writedocs` 10, `skewdocs` 10, `mapfull` 2 |

The rules are the repo's own 21-rule file. `promtool check rules` passes on the
unmodified file. Because the shipped `for:` windows are 1m/5m/10m/15m, the
drill mounts a mechanically derived copy that rewrites **only** `for:` to `5s`;
every expression, label and annotation is unchanged (`rules/rules.diff`,
`rules/for-overrides.json`). Rule-file sha256 values are in
`artifacts/config-sha256.txt`.

## Alerts proven firing

| Alert | Forced condition | Evidence |
|---|---|---|
| `NonoDBShardOffline` | removed `default/docs/shard-0001/data.mdb`; `/readyz` 503 names `default/docs#1` | `artifacts/readyz-503.json`, `queries/shard_ready_zero.json`, `webhook-005/010` |
| `NonoDBShardEpochMismatch` | out-of-band `routing_epoch` 1->2 in `epochdocs/catalog.json` | `queries/shard_stale.json`, `queries/epoch_mismatch.json`, `webhook-006/011` |
| `NonoDBShardSkewHigh` | `skewdocs` (suffix key) 100 rows on shard 0, 1 row on shards 1-9; ratio 9.1743 | `queries/shard_skew.json`, `webhook-002` |
| `NonoDBShardMapUsedHigh` | `mapfull` 8 MiB maps filled to `map_used_ratio` 0.871 | `queries/shard_map_used.json`, `webhook-003` |
| `NonoDBShardDiskHigh` | real host data volume 86.03% used | `queries/shard_disk_used.json`, `webhook-004` |
| `NonoDBDiskUsageHigh` | same real data volume (non-sharded rule in the same file) | `queries/disk_used.json`, `webhook-001` |
| `NonoDBDown` | daemon stopped; `up{job="nonodb"} == 0` | `queries/up-range.json`, `webhook-017` |

Alertmanager held 57 active alerts at peak, including all 42 `NonoDBShardDiskHigh`
series and all 10 `NonoDBShardEpochMismatch` series
(`artifacts/alertmanager-alerts-firing.json`), and delivered webhook payloads
for each firing group (`artifacts/webhook-*.json`). Rule labels/annotations are
copied into `t31-prometheus-drill.json`.

## Write readiness

There is **no** `NonoDBShardWritable` alert rule in the repo, so it cannot fire.
The signal was forced instead: `NONODB_SHARD_PROBE_FAIL_WRITE=writedocs:9` made
`/readyz/write` return 503 naming `default/writedocs#9`
(`artifacts/readyz-write-503.json`). `nonodb_shard_writable` is documented as
omitted from the read-only `/metrics/prometheus` scrape.

## Metric contract checked

- per-shard storage/counter series (`rows`, buckets, bytes, indexes,
  `requests_total`, `errors_total`, `slow_queries_total`, `duration_ns_total`)
  present for every opened shard (`artifacts/metrics-baseline.txt`,
  `artifacts/metrics-forced-faults.txt`);
- `nonodb_shard_routing_epoch` vs `nonodb_collection_routing_epoch` and
  `nonodb_shard_stale` present and showing the forced mismatch;
- `nonodb_shard_ready` present, `0` only for the failed shard;
- `nonodb_shard_row_skew_ratio/max/avg` present (9.1743 for `skewdocs`);
- `nonodb_shard_map_used_ratio`, `nonodb_shard_map_headroom_warning`,
  `nonodb_shard_disk_used_ratio` present;
- cardinality: 42 series for each per-shard metric across five collections,
  10 per collection, inside the documented 64-per-collection cap
  (`artifacts/queries/cardinality.json`).

## Not run

`t31-prometheus-drill.json` lists every rule that was not fired with the missing
signal: writer queue/saturation (no write-saturation harness), disk critical
(host at 86%), snapshots (not configured), auth failures/lockout (an IP lockout
would take out the scraper), collection errors, replication alerts (no replica)
and certificate expiry (no TLS). None of those is claimed as PASS.

## Reproduce

`reproduce.sh` is the command log flattened into a script. It needs the repo
binaries (`cargo build -p nonodb-daemon -p nonodb-cli`), Docker, and the Python
client (`client/nonodb.py`). It creates `data/t31/fixture` fresh; the token and
`auth.json` are local secrets and are gitignored.

Teardown after the drill: containers `t31-prometheus`, `t31-alertmanager`,
`t31-webhook` and network `t31-drill` were removed. The daemon was stopped.
