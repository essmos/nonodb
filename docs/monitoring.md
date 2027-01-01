# Monitoring and alerting

NonoDB exposes two machine-readable views of the same process-local counters:

| Endpoint | Format | Authorization | Purpose |
|---|---|---|---|
| `GET /healthz` | JSON | public | Cheap liveness probe |
| `GET /readyz` | JSON | public | Writer + LMDB readiness probe |
| `GET /v1/capabilities` | JSON | public | Versioned feature and limit contract |
| `GET /metrics` | JSON | `metrics:read`, `admin:db`, or `*:*` | Human/debugging view and existing integrations |
| `GET /metrics/prometheus` | Prometheus text | `metrics:read`, `admin:db`, or `*:*` | Prometheus, Grafana Agent, VictoriaMetrics, OTel Collector |

Counters reset when the daemon restarts. Multi-database deployments expose
collection series as `database="<name>",collection="<name>"`.

## Metrics scope

Do not use an administrator token for scraping. Create a dedicated principal:

```bash
nonodb-cli auth principal add prometheus metrics:read
nonodb-cli auth token create prometheus > /etc/nonodb/prometheus-token
chmod 0640 /etc/nonodb/prometheus-token
chown root:prometheus /etc/nonodb/prometheus-token
```

`metrics:read` can read both metrics endpoints but cannot read collections,
manage databases, or change authorization. `admin:db` and `*:*` also imply
metrics access.

Prometheus needs a TCP listener because it does not scrape Unix sockets
directly. Keep the listener on loopback or behind a private network and TLS:

```bash
NONODB_TCP=127.0.0.1:7878
NONODB_AUTH_FILE=/etc/nonodb/auth.json
```

## Health and readiness

Liveness:

```bash
curl -fsS http://127.0.0.1:7878/healthz
```

Readiness:

```bash
curl -fsS http://127.0.0.1:7878/readyz
```

`/readyz` checks that the writer thread is still running and opens a real LMDB
read transaction. On replicas the writer is not required. While `default` is
being compacted online, `/readyz` returns `200` with `"compacting": true`
without opening a read transaction (the live `data.mdb` stays intact and the
runtime is reopened afterwards); requests for that database get
`database_compacting` (HTTP `503`), and a failed reopen makes the next check
return `503`. It also checks every
open shard of every sharded collection with a real read transaction and returns
HTTP `503` when any shard cannot be read. The body's
`sharded.failing_shards[]` names each failing shard as
`database/collection#shard` (for example `default/docs#1`) with its path,
`present`, `readable` and `error` fields. A missing `data.mdb` is therefore a
failed readiness check, not a healthy "present" shard. The Docker image uses
`nonodb-cli ready` as its `HEALTHCHECK`.

`/readyz/write` is the write-pool health check: `200` only on a writable
primary whose every shard opens a write transaction, otherwise `503` with
`Location` set to the known primary URL. A read-only or otherwise unwritable
shard is named in `sharded.failing_shards[]` with `writable: false`; there is no
false `200` while one shard cannot write. The write probe opens a write
transaction and immediately aborts it, so polling does not change data. Use it
with `option httpchk GET /readyz/write` / `http-check expect status 200` so only
the current primary receives writes.

## Prometheus

The repository includes:

- [`deploy/prometheus.yml`](../deploy/prometheus.yml) — scrape configuration;
- [`deploy/prometheus-alerts.yml`](../deploy/prometheus-alerts.yml) — alert rules.

Start Prometheus with those files and set `credentials_file` to the token file
created above. The scrape endpoint is:

```text
http://127.0.0.1:7878/metrics/prometheus
```

Example output:

```text
# HELP nonodb_requests_total HTTP data and watch requests.
# TYPE nonodb_requests_total counter
nonodb_requests_total 1234
# HELP nonodb_queue_len Writer queue length.
# TYPE nonodb_queue_len gauge
nonodb_queue_len 0
nonodb_collection_requests_total{database="default",collection="orders"} 42
nonodb_request_duration_seconds_bucket{op="find",le="0.01"} 120
nonodb_request_duration_seconds_bucket{op="find",le="+Inf"} 140
nonodb_request_duration_seconds_sum{op="find"} 0.82
nonodb_request_duration_seconds_count{op="find"} 140
nonodb_disk_used_ratio{mount="data"} 0.41
nonodb_snapshot_age_seconds{database="default"} 120
```

Latency histograms cover the end-to-end `/v1/exec` request, including writer
queue time for writes. Long-poll and streaming watches are excluded because
their duration is client waiting time. Compute p95 latency with:

```promql
histogram_quantile(0.95, sum by (le, op) (rate(nonodb_request_duration_seconds_bucket[5m])))
```

Ordered point lookups also have dedicated counters and a histogram:

```text
nonodb_lookup_requests_total
nonodb_lookup_explains_total
nonodb_lookup_keys_total
nonodb_lookup_unique_keys_total
nonodb_lookup_found_total
nonodb_lookup_missing_total
nonodb_lookup_documents_read_total
nonodb_lookup_index_entries_read_total
nonodb_lookup_bytes_read_total
nonodb_lookup_bytes_returned_total
nonodb_lookup_errors_total
nonodb_lookup_duration_ns_total
nonodb_lookup_duration_seconds_bucket{op="lookup",le="0.001"}
nonodb_lookup_duration_seconds_bucket{op="explain_lookup",le="0.001"}
```

`nonodb_lookup_duration_seconds` measures the lookup execution itself, not the
HTTP round trip. Use it to watch index coverage and document-fetch rates:

```promql
histogram_quantile(0.95, sum by (le, op) (rate(nonodb_lookup_duration_seconds_bucket[5m])))
```

## OpenTelemetry

The daemon does not embed the OpenTelemetry SDK or push OTLP itself. This keeps
the single-binary footprint and avoids a second metrics pipeline. Use the
Collector's Prometheus receiver as the bridge:

```bash
otelcol --config deploy/otel-collector.yml
```

[`deploy/otel-collector.yml`](../deploy/otel-collector.yml) scrapes
`/metrics/prometheus` and batches metrics. Replace the `debug` exporter with
`otlphttp` or `otlp` for your backend. The same token file is used; the
Collector process needs read access to it.

This setup works with any OTLP-compatible backend, including Grafana Cloud,
Tempo/Mimir, Honeycomb, Datadog, and self-hosted OpenTelemetry Collectors.

## Included alerts

`deploy/prometheus-alerts.yml` covers:

- scrape target down;
- elevated request errors;
- writer queue backlog and writer saturation;
- data disk above 85% and 95%;
- stale snapshots and snapshot failures;
- elevated authentication failures and IP lockouts;
- per-collection error rate;
- replica lag, replication transport errors, apply failures, and stale replica acks;
- TLS certificates that expire within 14 days or have already expired;
- a shard that fails its read readiness probe;
- per-shard data-volume and LMDB-map pressure;
- shard row skew;
- a stale shard routing epoch.

A Docker Prometheus + Alertmanager firing drill (2026-12-13) proved that the
rule file reaches Alertmanager, not just that it parses. `NonoDBShardOffline`,
`NonoDBShardEpochMismatch`, `NonoDBShardSkewHigh`, `NonoDBShardMapUsedHigh`,
`NonoDBShardDiskHigh`, `NonoDBDiskUsageHigh` and `NonoDBDown` were forced to
fire, with the firing labels and annotations captured from Alertmanager. The
drill reuses the repo rules and rewrites only `for:` to 5s; expressions, labels
and annotations are unchanged. Evidence and the list of alerts that were not
forced (and why) are in `data/t31/` (`t31-prometheus-drill.json`,
`rules/`, `artifacts/`). Write readiness has no alert rule: force it through
`/readyz/write` instead.

Tune thresholds and `for:` durations for the deployment. The disk alerts use
`mount="data"`; snapshot alerts only fire when periodic snapshots are enabled
with `NONODB_SNAPSHOT_DIR`.

## Certificate metrics

When TLS is configured, the daemon exports the leaf certificate expiry as a
Unix timestamp:

| Metric | Meaning |
|---|---|
| `nonodb_tls_certificate_expiry_timestamp_seconds{kind}` | Expiry time of the configured certificate |

The `kind` label is `server` for `NONODB_TLS_CERT` and `replication` for
`NONODB_REPLICATION_CERT_FILE`. The series is absent when the corresponding
certificate is not configured. The same values are available in the `/metrics`
JSON response under `certificates`.

The included `NonoDBCertificateExpiring` alert fires when a certificate has
less than 14 days remaining:

```promql
nonodb_tls_certificate_expiry_timestamp_seconds - time() < 14 * 24 * 3600
```

Rotate the certificate and trigger the normal TLS reload by replacing the file.
For a replication client certificate, restart the daemon so the outbound HTTP
client picks up the new identity.

## Disk and snapshot metrics

Filesystem capacity is sampled from `NONODB_DATA` and, when configured,
`NONODB_SNAPSHOT_DIR`:

| Metric | Meaning |
|---|---|
| `nonodb_disk_total_bytes{mount}` | Filesystem capacity |
| `nonodb_disk_free_bytes{mount}` | Free bytes |
| `nonodb_disk_used_bytes{mount}` | Used bytes |
| `nonodb_disk_used_ratio{mount}` | Used ratio, `0.0`–`1.0` |

Periodic snapshots expose per-database series:

| Metric | Meaning |
|---|---|
| `nonodb_snapshot_success_total` | Successful snapshots |
| `nonodb_snapshot_failures_total` | Failed snapshots |
| `nonodb_snapshot_last_success_timestamp_seconds` | Unix time of the last success |
| `nonodb_snapshot_age_seconds` | Age of the last success |
| `nonodb_snapshot_last_failure_timestamp_seconds` | Unix time of the last failure |
| `nonodb_snapshot_last_duration_ms` | Duration of the last successful snapshot |

With PITR enabled, WAL retention exposes per-database series:

| Metric | Meaning |
|---|---|
| `nonodb_wal_bytes` | Bytes used by retained WAL |
| `nonodb_wal_oldest_age_seconds` | Age of the oldest retained WAL segment |
| `nonodb_wal_last_sequence` | Highest sequence archived in the WAL |
| `nonodb_wal_full` | `1` while the hard limit rejects writes |
| `nonodb_pitr_available` | `1` when a snapshot plus WAL can serve a restore |
| `nonodb_wal_pruned_bytes_total` | WAL bytes removed by covered-snapshot retention |

`nonodb-cli backup` runs outside the daemon, so its age is not reported here.
For external backups, write a timestamp marker in your backup script and alert
on the marker's age, or use the target's native backup monitoring.

## Replication metrics

Replication-log metrics are exposed when the daemon has any known databases.
They are cheap gauges read from LMDB; they do not scan documents.

| Metric | Meaning |
|---|---|
| `nonodb_replication_enabled` | `1` when durable writer capture is enabled |
| `nonodb_replication_role{role}` | Current persisted role |
| `nonodb_replication_epoch` | Current role epoch |
| `nonodb_replication_origin_info{origin}` | Configured node identity |
| `nonodb_replication_head{database}` | Highest allocated replication sequence |
| `nonodb_replication_applied{database,origin}` | Highest applied source sequence |
| `nonodb_replication_applied_epoch{database,origin}` | Highest applied source role epoch |
| `nonodb_replication_lag{database,origin}` | Source head minus applied sequence |
| `nonodb_replication_applied_total` | Transactions applied successfully |
| `nonodb_replication_transport_errors_total` | Pull transport, HTTP, or decode errors |
| `nonodb_replication_apply_errors_total` | Failed replica applies |
| `nonodb_replication_last_success_unix` | Unix time of the last successful pull |
| `nonodb_replication_retention_runs_total` | Retention passes with replica acks |
| `nonodb_replication_pruned_total` | Log entries removed by automatic retention |
| `nonodb_replication_min_ack{database,origin}` | Minimum acknowledged replica sequence |
| `nonodb_replication_ack_nodes{database,origin}` | Number of replicas that acknowledged the source |
| `nonodb_replication_ack_seq{database,origin,node}` | Sequence acknowledged by one replica |
| `nonodb_replication_ack_age_seconds{database,origin,node}` | Time since the last replica acknowledgement |

`nonodb_replication_head` is the local log head. On a replica,
`nonodb_replication_applied` and `nonodb_replication_lag` track the configured
source. Apply also invalidates the replica query cache so reads do not serve
stale documents.

## Time-series metrics

Time-series maintenance publishes gauges after each retention sweep and
counters for retention/compaction work. Gauges are updated when automatic
retention is enabled (`NONODB_TS_RETENTION_INTERVAL_SECS` > 0).

| Metric | Meaning |
|---|---|
| `nonodb_ts_collections` | Time-series collections seen by the sweep |
| `nonodb_ts_rows` | Live rows across those collections |
| `nonodb_ts_deleted_rows` | Deleted rows still encoded in bucket bitmaps |
| `nonodb_ts_buckets` | Buckets across all time-series collections |
| `nonodb_ts_encoded_bytes` | Encoded bucket bytes |
| `nonodb_ts_raw_bytes` | Raw JSON bytes represented by those buckets |
| `nonodb_ts_retention_runs_total` | Automatic retention passes |
| `nonodb_ts_retention_dropped_buckets_total` | Whole buckets removed by retention |
| `nonodb_ts_retention_boundary_buckets_total` | Boundary buckets marked by retention |
| `nonodb_ts_retention_errors_total` | Failed retention passes |
| `nonodb_ts_compaction_requests_total` | Compaction requests written |
| `nonodb_ts_compaction_attempts_total` | Compaction attempts started (each records durable backoff first) |
| `nonodb_ts_compaction_errors_total` | Attempts that failed or were OOM-killed |
| `nonodb_ts_compaction_backoffs_total` | Pending requests deferred by backoff or the attempt limit (startup and online checks) |
| `nonodb_ts_compaction_skips_total` | Pending requests skipped online because the database still had active requests or the compaction lock was busy (warning log is throttled per database) |
| `nonodb_ts_compaction_exhausted_total` | Pending requests skipped because `NONODB_TS_COMPACT_MAX_ATTEMPTS` was reached |
| `nonodb_ts_compactions_total` | Compactions completed (startup or online) |
| `nonodb_ts_compacted_bytes_total` | Bytes reclaimed by compaction |

A rising `nonodb_ts_deleted_rows` with a flat `nonodb_ts_encoded_bytes` means
bitmap deletes are accumulating; check `NONODB_TS_COMPACT_THRESHOLD_MB`. The
daemon's online compactor picks up the marker for any known database
(including `default` and databases without an open runtime) and swaps the file
once the database has no active requests (`NONODB_TS_ONLINE_COMPACT_INTERVAL_SECS`).
A database that is still busy (active requests/streams or a held compaction
lock) is skipped and increments `nonodb_ts_compaction_skips_total`; the warning
log is emitted at most once every five minutes per database, with debug logs in
between. While `default` is being compacted online, `/readyz`, `/metrics`, and
admin endpoints keep responding, and database requests receive a prompt
`database_compacting` (503) instead of waiting for the copy.

`nonodb_ts_compaction_errors_total` increasing together with
`nonodb_ts_compaction_backoffs_total` means compaction is failing (often an
OOM kill of the compaction worker) and the request marker is in backoff. The
daemon still serves the original `data.mdb`; follow
[the runbook](runbook.md#time-series-compaction-failures). Backoffs are counted
both when a compaction attempt is skipped at startup and on every online
check. A marker that stops retrying after `NONODB_TS_COMPACT_MAX_ATTEMPTS`
logs a warning, increments `nonodb_ts_compaction_backoffs_total` and
`nonodb_ts_compaction_exhausted_total` once per online-compactor check, and
keeps the marker for the operator.

## Stream metrics

Streams publish per-group gauges on every `/metrics/prometheus` scrape and
process-wide counters. Gauges are read from LMDB (head, committed offset, lease
rows, dead letters); they do not scan documents.

| Metric | Meaning |
|---|---|
| `nonodb_stream_committed_seq{database,stream,group}` | Group committed offset |
| `nonodb_stream_lag_events{database,stream,group}` | Head minus committed offset |
| `nonodb_stream_inflight_events{database,stream,group}` | Events leased but not committed |
| `nonodb_stream_dead_events{database,stream,group}` | Dead-lettered events (sum of range sizes, the same unit as `inflight` and the dead-letter counter) |
| `nonodb_stream_claims_total` | Batches claimed by a member |
| `nonodb_stream_redeliveries_total{database,stream,group}` | Ranges delivered more than once |
| `nonodb_stream_truncated_total{database,stream,group}` | Retention passes that crossed this group |
| `nonodb_stream_commit_failures_total{database,stream,group}` | Rejected commits |
| `nonodb_stream_nacks_total` | Batches released with nack |
| `nonodb_stream_dead_letters_total` | Events dead-lettered by a nack or an expired lease that exhausted `max_attempts`; the `nonodb_stream_dead_events` gauge carries the current backlog |
| `nonodb_stream_pruned_events_total` | Events dropped by offset retention |
| `nonodb_stream_lease_recoveries_total` | Expired leases requeued or dead-lettered |
| `nonodb_stream_paused{database,stream,group}` | 1 while the group is paused (claims and commits refused) |
| `nonodb_stream_pause_ops_total` / `nonodb_stream_resume_ops_total` | Operator pause and resume calls |

`nonodb_stream_claims_total` counts every batch handed to a member, whether the
caller used `claim_stream_group` or the `watch` long-poll. Until this release only
the long-poll incremented it, so a console-driven group showed zero claims.

How to read them:

- A flat `nonodb_stream_lag_events` with a growing `nonodb_stream_inflight_events`
  means members hold leases without committing: check for crashed workers before
  `max_attempts` dead-letters the batch.
- A rising `nonodb_stream_redeliveries_total` with a stable lag indicates
  timeouts that are too short for the handler, not missing events.
- `nonodb_stream_lag_events > 0` on every group keeps retention from advancing
  (`min(head - max_events, age boundary, slowest committed - min_seq_keep)`), so
  disk use follows the slowest consumer. A paused consumer is a disk-growth
  decision.
- `nonodb_stream_truncated_total` counts **groups crossed** by retention, once per
  crossing, and only moves when a stream has retention configured (`max_events`
  or `max_age_ms`). A group behind the window fails with `stream_truncated`
  instead of skipping events. `nonodb_stream_pruned_events_total` counts the
  dropped events themselves.

## Sharded collection metrics

Sharded collections export per-logical-collection and per-physical-shard
series. The `database` and `collection` labels identify the logical collection;
`shard` is the physical shard id from the catalog. Two databases (or two logical
collections) with the same name never share a series.

| Metric | Meaning |
|---|---|
| `nonodb_shard_catalog_version{database,collection,shard}` | Published catalog version used for routing |
| `nonodb_shard_rows{database,collection,shard}` | Rows stored in the shard |
| `nonodb_shard_buckets{database,collection,shard}` | Columnar buckets in the shard |
| `nonodb_shard_data_bytes{database,collection,shard}` | Data bytes |
| `nonodb_shard_id_bytes{database,collection,shard}` | Primary-key bytes |
| `nonodb_shard_open_bytes{database,collection,shard}` | Open segment bytes |
| `nonodb_shard_sealed_bytes{database,collection,shard}` | Sealed segment bytes |
| `nonodb_shard_indexes{database,collection,shard}` | Indexes recorded on the shard |
| `nonodb_shard_requests_total{database,collection,shard}` | Routed requests executed on the shard |
| `nonodb_shard_errors_total{database,collection,shard}` | Failed routed requests on the shard |
| `nonodb_shard_slow_queries_total{database,collection,shard}` | Routed requests above `NONODB_SHARD_SLOW_MS` (default `100`) |
| `nonodb_shard_duration_ns_total{database,collection,shard}` | Total routed request time |
| `nonodb_shard_routing_epoch{database,collection,shard}` | Routing epoch of the cached shard map |
| `nonodb_shard_map_size_bytes{database,collection,shard}` | Live LMDB map size of that shard environment |
| `nonodb_shard_map_used_ratio{database,collection,shard}` | LMDB high-water bytes / that shard's own map size |
| `nonodb_shard_map_headroom_warning{database,collection,shard}` | `1` when the shard is at or above `NONODB_MAP_HEADROOM_PERCENT` (default `80`) |
| `nonodb_shard_disk_used_ratio{database,collection,shard}` | Data volume used ratio carrying the shard |
| `nonodb_shard_stale{database,collection,shard}` | `1` when the cached map is older than `catalog.json` |
| `nonodb_shard_ready{database,collection,shard}` | `1` when a real read transaction succeeds |
| `nonodb_shard_writable{database,collection,shard}` | `1` when a write probe succeeds. Only exported when write probing is enabled (`/readyz/write`); the periodic `/metrics/prometheus` scrape probes reads only and therefore omits this series. |
| `nonodb_shard_row_skew_ratio{database,collection}` | `max shard rows / average shard rows` |
| `nonodb_shard_row_max{database,collection}` | Largest per-shard row count |
| `nonodb_shard_row_avg{database,collection}` | Average per-shard row count |
| `nonodb_collection_routing_epoch{database,collection}` | Authoritative routing epoch from `catalog.json` |

The readiness and routing-epoch series cover every catalog shard, including a
shard whose environment cannot be opened; the storage/request series cover
opened shards. `nonodb_collection_routing_epoch` is read from the authoritative
catalog while `nonodb_shard_routing_epoch` comes from the cached handle, so an
epoch mismatch and `nonodb_shard_stale == 1` expose a cache that has not caught
up. The read path refreshes a stale cache before serving data; it never answers
from an older routing map.

The skew gauge is the same `max / avg` value the GUI Shards panel renders from
`shard_details[].rows`, so a dashboard and the console agree on the number.

### Sharded cardinality bound

The daemon caps a logical collection at `DEFAULT_SHARD_MAX_COUNT = 64`
(`NONODB_SHARD_MAX_COUNT` / `sharded.shards` validation rejects more). Therefore each
per-shard metric has at most `databases × sharded collections × 64` series, and
the collection-level skew/epoch metrics have at most one series per sharded
collection. With 64 open shards, one scrape emits at most 64 rows for each
per-shard metric plus the fixed single-store/global series. There is no
1000-shard target and no `32 open` bound: 64 is the configured maximum. Measure
payload and latency on the deployment's own shard count before setting a scrape
timeout; the cardinality is linear in open shards up to that cap.

`GET /metrics` exposes the same data under `collection_metrics` for a sharded
collection: `routing`, `shard_details`, `requests`, `reindex`, `index_builds`
and `guards`. `explain` and `explain_lookup` add a stable `sharding_metadata`
block with the same `routing`, `shards` and `requests` fields, so a slow or
misrouted plan can be diagnosed without guessing which physical shard ran it.
Shard request counters are process-local and reset on daemon restart.

## Memory and resource guards

The process memory budget is exported directly; it is not a second metrics
server:

| Metric | Meaning |
|---|---|
| `nonodb_memory_pressure` | `0` normal, `1` soft limit, `2` hard limit |
| `nonodb_memory_used_bytes` | Anonymous RSS attributed to the budget |
| `nonodb_memory_reserved_bytes` | Bytes reserved by in-flight operations |
| `nonodb_memory_limit_bytes` | Configured budget (`NONODB_MEMORY_LIMIT_*`) |

The same values appear under `memory` in `GET /metrics` and under `guards` in a
sharded collection's metrics; the `memory` JSON block also reports `trim_count`,
`trim_attempts`, and `trim_interval_ms` for the glibc `malloc_trim(0)`
watchdog (see [operations](operations.md#configuration)). A `resource_exhausted`
response is still reported through `nonodb_errors_total`; inspect
`nonodb_memory_pressure` to distinguish budget pressure from a document-size or
quota rejection. After a large read burst, `nonodb_memory_used_bytes` should
fall back toward the pre-burst level after the next watchdog trim: typically
within roughly `NONODB_MEMORY_WATCHDOG_MS + NONODB_MEMORY_TRIM_MS` once RSS
reaches the soft limit or is at least 32 MiB above the startup baseline, unless
previous no-progress trims backed off or re-baselined the trigger.

## Interval syncing

When `NONODB_SYNC_INTERVAL_MS` is set, commits stop syncing individually and a
background thread syncs on a timer. Two series describe it:

- `nonodb_sync_interval_runs_total` — syncs actually performed. It stays flat
  while the daemon is idle (the syncer only runs when a write asked for less than
  `full`), and it should advance steadily under `relaxed` write load.
- `nonodb_sync_interval_ns_total` — time spent in those syncs; divide by the run
  count to see how expensive one sync is on your storage.

A rising `nonodb_sync_interval_ns_total` with a flat `nonodb_sync_interval_runs_total`
is normal (fewer, slower syncs under write pressure). A flat run count while
`nonodb_commit_ns_total` climbs means writes are all `full` and the syncer has
nothing to do.

## Recommended alerts

At minimum, alert on:

1. `up{job="nonodb"} == 0`
2. `nonodb_disk_used_ratio{mount="data"} > 0.85`
3. `nonodb_snapshot_age_seconds > 3600` when snapshots are enabled
4. sustained `nonodb_queue_len` growth
5. a sustained `nonodb_errors_total` rate
6. `nonodb_auth_failures_total` and `nonodb_auth_blocks_total`
7. `nonodb_tls_certificate_expiry_timestamp_seconds - time() < 14 * 24 * 3600`
8. `nonodb_wal_full == 1`
9. `nonodb_pitr_available == 0` when PITR is enabled and the WAL has data
10. `nonodb_wal_oldest_age_seconds` above the configured PITR window
11. `nonodb_tls_revocation_refresh_errors_total` increasing when CRL/OCSP is configured
12. `nonodb_tls_revocation_unavailable_total` increasing with fail-closed mTLS
13. `nonodb_stream_lag_events > <budget>` for more than one scrape interval
14. `nonodb_stream_dead_events` increasing on a group with `max_attempts` set
    (the authoritative dead-volume signal; the counter only tracks nack-driven
    dead letters)
15. `nonodb_stream_inflight_events` flat at a non-zero value while lag stays flat
16. `nonodb_shard_errors_total` or `nonodb_shard_slow_queries_total` rising on one shard
17. `nonodb_memory_pressure > 0` sustained, or `nonodb_memory_reserved_bytes`
    approaching `nonodb_memory_limit_bytes`
18. `nonodb_shard_ready == 0` for two scrape intervals (shard offline)
19. `nonodb_shard_disk_used_ratio > 0.85` for 10m (per-shard data volume)
20. `nonodb_shard_map_headroom_warning == 1`, or
    `nonodb_shard_map_used_ratio > 0.85` for 10m (per-shard LMDB map)
21. `nonodb_shard_row_skew_ratio > 1.5` for 15m (shard skew)
22. `nonodb_shard_routing_epoch` differing from
    `nonodb_collection_routing_epoch`, or `nonodb_shard_stale == 1`, for two
    scrape intervals (epoch mismatch)

The ready threshold assumes a 15s scrape interval: `30s` means two consecutive
failed scrapes. The disk/map/skew windows are deliberately longer (40, 40 and
60 scrapes) so a single slow scrape does not page. If the deployment scrapes at
a different interval, scale `for:` so it still covers at least two samples for
the readiness/epoch alerts and one minute plus one scrape for the others.

Runbook actions for these five alerts are in
[the operational runbook](runbook.md#sharded-collections).

`GET /metrics` remains available for existing JSON consumers and includes the
same extra `disk`, `snapshots`, `wal`, and `collection_metrics` fields.
