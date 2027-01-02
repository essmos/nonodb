# Operations guide

This guide covers configuration, deployment, security, backup, monitoring,
capacity planning, and troubleshooting for a nonodb daemon.

## Process and filesystem model

A nonodb deployment has:

- one `nonodb-daemon` process per instance root (`NONODB_DATA`);
- one or more LMDB environments under that directory, each in its own
  subdirectory (`<database>/data.mdb`, `<database>/lock.mdb`); the `default`
  database is always present;
- one or more application processes connecting over a Unix socket or TCP;
- optionally `nonodb-cli` for administration and backups.

Linux and macOS support both Unix sockets and TCP. Windows has no Unix socket
listener; the daemon requires `NONODB_TCP` and `NONODB_AUTH_FILE` there. The
Windows CLI connects over plaintext HTTP/TCP using `NONODB_URL`.

The daemon must be the only process that opens the LMDB environments for
writing. Do not run two daemons against the same instance root. Do not place
the instance root on NFS, SMB, or other network filesystems that do not provide
reliable POSIX locking and mmap semantics.

The daemon creates the socket with mode `0660`. The application workers must be
able to reach the socket path and must share the daemon's group (or be allowed
by the uid/gid allow-list).

## Configuration

All daemon configuration is through environment variables. A grouped template
is available at [`.env.example`](../.env.example); copy it to `.env` and adjust
the values for the host. `.env` is ignored by git and must not contain committed
secrets.

| Variable | Default | Description |
|---|---|---|
| `NONODB_DATA` | `./data` | Instance root containing `<database>/data.mdb` and `<database>/lock.mdb` |
| `NONODB_PROFILE` | unset | `small` or `tiny` fills unset small-host defaults; explicit variables win |
| `NONODB_MAX_OPEN_DATABASES` | `64` | Maximum open LMDB environments/writers; idle databases are evicted |
| `NONODB_QUOTA_DATA_BYTES` | unlimited | Default per-database data quota when no saved limits exist |
| `NONODB_QUOTA_INDEX_BYTES` | unlimited | Default per-database index quota when no saved limits exist |
| `NONODB_QUOTA_HISTORY_BYTES` | unlimited | Default per-database history quota when no saved limits exist |
| `NONODB_QUOTA_SIDECAR_BYTES` | unlimited | Default per-database search/vector sidecar quota |
| `NONODB_QUOTA_SOFT_PERCENT` | `80` | Percentage of a quota that produces a soft warning |
| `NONODB_ALLOW_UNSAFE_WRITES` | unset | Enables opt-in `durability:"unsafe"` writes using LMDB `MDB_NOSYNC` |
| `NONODB_WRITER_WINDOW_US` | `1000` | Group-commit window when the writer has a backlog |
| `NONODB_WRITER_WINDOW_PRESSURE_US` | `3000` | Window when 64+ writes are queued |
| `NONODB_WRITER_WINDOW_MAX_US` | `5000` | Maximum adaptive group-commit window |
| `NONODB_WRITER_WINDOW_IDLE_US` | `100` | Fast-path window when no other writes are queued |
| `NONODB_SOCK` | `/run/nonodb.sock` | Unix socket path |
| `NONODB_MAP_SIZE` | `1GiB` | LMDB address-space limit per environment; accepts `4GiB`, `2048MiB`, bytes |
| `NONODB_MAP_HEADROOM_PERCENT` | `80` | Per-shard map usage at which `map_info` and `nonodb_shard_map_headroom_warning` report the shard |
| `NONODB_AUTO_SHARD_GROW` | `1` | Automatic one-shard-at-a-time growth; `0` disables |
| `NONODB_AUTO_SHARD_TARGET_BYTES` | `8589934592` | Logical target bytes per shard (8 GiB) |
| `NONODB_AUTO_SHARD_GROW_PERCENT` | `70` | Grow at this percentage of `TARGET_BYTES`, not of the LMDB map |
| `NONODB_AUTO_SHARD_MIN_BYTES` | `1073741824` | Never grow a collection below this total size (1 GiB) |
| `NONODB_AUTO_SHARD_COOLDOWN_SECS` | `3600` | Minimum seconds between grows of one collection (1 hour) |
| `NONODB_AUTO_SHARD_MAX_COUNT` | `16` | Hard shard cap; also clamped by `NONODB_SHARD_MAX_COUNT` |
| `NONODB_AUTO_SHARD_INTERVAL_SECS` | `60` | Maintenance check interval |
| `NONODB_REQUEST_TIMEOUT` | `30` | Server-side request timeout in seconds for normal operations |
| `NONODB_INDEX_TIMEOUT` | `3600` | Server-side timeout in seconds for index/text/fuzzy/vector builds |
| `NONODB_AGGREGATE_MAX_DOCS` | `100000` | Maximum intermediate aggregation result size |
| `NONODB_QUERY_MAX_BYTES` | `67108864` (64 MiB) | Maximum aggregation group-state memory; values above 1 GiB are clamped |
| `NONODB_FIND_MAX_DOCS` | `100000` | Maximum documents an unbounded `find` may materialize |
| `NONODB_MEMORY_LIMIT_MB` | 85% of cgroup/host RAM | Process memory budget used by `find`; accepts bytes with `NONODB_MEMORY_LIMIT_BYTES` |
| `NONODB_MEMORY_SOFT_RATIO` | `0.75` | Soft pressure threshold as a fraction of the memory budget |
| `NONODB_MEMORY_HARD_RATIO` | `0.90` | Hard threshold; read operations return `resource_exhausted` above it |
| `NONODB_MEMORY_WATCHDOG_MS` | `250` | Memory pressure sampling interval |
| `NONODB_MEMORY_TRIM_MS` | `1000` | Minimum interval between watchdog `malloc_trim(0)` calls when anonymous RSS is at/above the soft limit or at least 32 MiB above the startup baseline; repeated no-progress trims back off up to 60 s and re-baseline; `0` disables; glibc/Linux only (no-op elsewhere); still runs when `NONODB_MEMORY_DISABLE` is set |
| `NONODB_MEMORY_ARENA_MAX` | unset | Optional startup `mallopt(M_ARENA_MAX, N)`; leave unset unless tuned, because low caps increase allocator lock contention under concurrent reads; glibc/Linux only |
| `NONODB_MEMORY_MMAP_THRESHOLD` | unset | Optional startup `mallopt(M_MMAP_THRESHOLD, bytes)` (64 KiB–32 MiB, 16 MiB max on 32-bit; suffixes accepted); glibc/Linux only |
| `NONODB_MEMORY_DISABLE` | unset | Disable the process memory budget and pressure checks (allocator trimming still runs unless `NONODB_MEMORY_TRIM_MS=0`) |
| `NONODB_SCAN_WORKERS` | min(CPUs, 16) | Workers for parallel full scans/sorts; capped at 256 |
| `NONODB_BACKFILL_WORKERS` | min(CPUs, 16) | Workers for index/text/fuzzy/vector backfill parsing; capped at 256 |
| `NONODB_AGGREGATE_WORKERS` | min(CPUs, 16) | Workers for parallel order-independent `$group`; capped at 256 |
| `NONODB_SEARCH_WORKERS` | min(CPUs, 16) | Workers for exact vector and single-term text search; capped at 256 |
| `NONODB_SQL_SLOW_MS` | `0` | Log SQL statements slower than this; `0` disables slow-SQL logging |
| `NONODB_BLOCKING_THREADS` | `64` | Tokio blocking threads used by LMDB reads/writes |
| `NONODB_CACHE_TTL` | `5` | Read-cache TTL in seconds; `0` disables the cache |
| `NONODB_CACHE_ENTRIES` | `512` | Maximum number of cached read results |
| `NONODB_CACHE_MAX_BYTES` | `262144` | Maximum serialized size of one cached result |
| `NONODB_TTL_STRICT_READS` | `1` | Hide expired documents at read time; `0` restores eventual visibility |
| `NONODB_TTL_SWEEP_INTERVAL` | `5` | Seconds between document TTL sweeps |
| `NONODB_TTL_SWEEP_LIMIT` | `256` | Maximum due documents processed per TTL sweep |
| `NONODB_MAINTENANCE_INTERVAL_MS` | `1000` | Maintenance worker heartbeat in milliseconds |
| `NONODB_TS_COMPACT_MAX_ATTEMPTS` | `5` | Maximum failed/interrupted time-series compaction attempts recorded in the request marker; `0` removes the limit. See [Time-series](timeseries.md) |
| `NONODB_TS_COMPACT_BACKOFF_SECS` | `60` | Base exponential backoff between compaction retries; `0` disables waiting |
| `NONODB_TS_COMPACT_BACKOFF_MAX_SECS` | `3600` | Cap on compaction retry backoff |
| `NONODB_TS_COMPACT_WORKER` | `1` | Compact in a child process so an OOM kill only takes the worker; `0` compacts in-process |
| `NONODB_TS_ONLINE_COMPACT_PARALLEL` | `1` | Maximum databases compacted online at once (`1`..=`16`); other pending markers wait for a permit |
| `NONODB_COMPACT_CACHE_FLUSH_MS` | `100` | Page-cache flush/drop interval for the staged compaction copy; `0` disables pacing |
| `NONODB_AUTO_INDEX` | `0` | Enables automatic indexes for frequent read shapes |
| `NONODB_AUTO_INDEX_MIN_HITS` | `50` | Required cache misses in one window before creating an index |
| `NONODB_AUTO_INDEX_WINDOW` | `300` | Frequency window in seconds |
| `NONODB_AUTO_INDEX_MIN_DOCS` | `10000` | Minimum collection size for automatic indexing |
| `NONODB_AUTO_INDEX_MAX` | `8` | Maximum number of automatic indexes |
| `NONODB_AUTO_INDEX_MAX_FIELDS` | `3` | Maximum fields in an automatic compound index |
| `NONODB_AUTO_INDEX_TTL` | `604800` | Drop an automatic index after this many seconds without demand |
| `NONODB_AUTO_INDEX_MIN_AGE` | `3600` | Minimum age before an automatic index can be dropped |
| `NONODB_AUTO_INDEX_INTERVAL` | `5` | Maintenance tick interval in seconds |
| `NONODB_AUTH_FILE` | — | Token/certificate registry; mandatory for TCP |
| `NONODB_AUTH_MAX_FAILURES` | `10` | Failed logins before an IP block; `0` disables |
| `NONODB_AUTH_FAILURE_WINDOW` | `60` | Sliding failure-count window in seconds |
| `NONODB_AUTH_BLOCK_SECS` | `300` | IP block duration in seconds; `0` disables |
| `NONODB_AUDIT_LOG` | — | Append-only JSONL audit log path |
| `NONODB_AUDIT_READS` | `0` | Set to `1` to audit reads too |
| `NONODB_AUDIT_FSYNC` | `0` | Set to `1` to fsync every audit line |
| `NONODB_ALLOWED_UIDS` | — | Comma-separated Unix uid allow-list for UDS |
| `NONODB_ALLOWED_GIDS` | — | Comma-separated Unix gid allow-list for UDS |
| `NONODB_TCP` | — | TCP listen address, e.g. `127.0.0.1:7878` |
| `NONODB_MONGO_ADDR` | — | Optional MongoDB-compatible wire listener, e.g. `127.0.0.1:27017`. Supports handshake, CRUD, cursors, count, distinct, aggregate, index DDL, collection DDL, MongoDB-style text indexes and `$text`, and `dropDatabase`; no sessions or transactions |
| `NONODB_MONGO_USERNAME` | — | MongoDB wire username. Requires `NONODB_MONGO_PASSWORD`; enabling auth requires SCRAM-SHA-256 or SCRAM-SHA-1 for every non-handshake command |
| `NONODB_MONGO_PASSWORD` | — | MongoDB wire password. Grants the mapped principal's scopes; without `NONODB_AUTH_FILE` it is a full local admin |
| `NONODB_MONGO_PRINCIPAL` | username | Auth-file principal used for MongoDB wire authorization. Requires the principal to exist in `NONODB_AUTH_FILE`; otherwise authentication fails |
| `NONODB_MONGO_AUTH_SOURCE` | `admin` | Expected SCRAM `authSource`/`$db`. The driver must use the same value |
| `NONODB_MONGO_SCRAM_ITERATIONS` | `15000` | SCRAM PBKDF2 iteration count for both mechanisms, 4096..1000000 |
| `NONODB_MONGO_TLS_CERT` | — | PEM certificate chain for the MongoDB listener. Requires `NONODB_MONGO_TLS_KEY` |
| `NONODB_MONGO_TLS_KEY` | — | PEM private key for the MongoDB listener. Requires `NONODB_MONGO_TLS_CERT` |
| `NONODB_MONGO_MAX_CONNECTIONS` | `1024` | Maximum concurrent MongoDB wire connections; excess connections are rejected immediately |
| `NONODB_MONGO_READ_TIMEOUT_SECS` | `300` | Maximum seconds to receive one complete wire message, including idle pooled connections; `0` disables |
| `NONODB_MONGO_WRITE_TIMEOUT_SECS` | `60` | Maximum seconds to send one wire response; `0` disables |
| `NONODB_MONGO_HANDSHAKE_TIMEOUT_SECS` | `30` | Maximum seconds for the TLS handshake when MongoDB wire TLS is enabled; `0` disables |
| `NONODB_TLS_CERT` | — | PEM certificate chain for TCP TLS |
| `NONODB_TLS_KEY` | — | PEM private key for TCP TLS |
| `NONODB_TLS_CLIENT_CA` | — | PEM CA bundle used to verify client certificates (mTLS) |
| `NONODB_TLS_CLIENT_AUTH` | `required` when client CA is set | `required`, `optional`, or `off` |
| `NONODB_TLS_RELOAD_INTERVAL` | `30` | Seconds between server cert/key/CA reload checks; `0` disables |
| `NONODB_TLS_CRL_FILE` | — | Comma-separated CRL files for mTLS client certificates |
| `NONODB_TLS_CRL_URL` | — | Comma-separated CRL URLs refreshed on the revocation interval |
| `NONODB_TLS_OCSP_URL` | — | OCSP responder URL for mTLS client certificates |
| `NONODB_TLS_REVOCATION_FAIL_MODE` | `closed` | `closed` rejects when no CRL/OCSP source can decide; `open` allows with a warning |
| `NONODB_TLS_REVOCATION_REFRESH_SECS` | `300` | CRL refresh interval |
| `NONODB_TLS_OCSP_CACHE_SECS` | `300` | OCSP result cache lifetime |
| `NONODB_TLS_REVOCATION_TIMEOUT_SECS` | `5` | CRL/OCSP HTTP timeout |
| `NONODB_SNAPSHOT_DIR` | — | Enables periodic LMDB snapshots in this directory |
| `NONODB_BACKUP_CONFIG` | `<NONODB_DATA>/backups.json` | Scheduled backup job configuration |
| `NONODB_BACKUP_STAGING` | `<NONODB_DATA>/.backup-staging` | Temporary backup staging directory |
| `NONODB_BACKUP_SCHEDULER_INTERVAL` | `15` | Scheduler polling interval in seconds |
| `NONODB_BACKUP_KEY_DIR` | `<NONODB_DATA>/backup-keys` | Directory for generated age keys and restic password files, mode `0700` |
| `NONODB_IMPORT_ROOTS` | `<NONODB_DATA>/backups` | Allowed local roots for the backup Import wizard |
| `NONODB_FIREWALL_MANAGE` | `0` | Enable applying the managed nftables firewall from the Network tab/API |
| `NONODB_FIREWALL_SUDO` | `0` | Run `nft` through `sudo -n` when the daemon is not root |
| `NONODB_REPLICATION_ENABLED` | `0` | Enable durable writer replication-log capture |
| `NONODB_REPLICATION_ORIGIN` | `NONODB_NODE_ID` or `local` | Stable node identity written into replication records |
| `NONODB_REPLICATION_ROLE` | `primary` | Seeds hidden role state: `primary`, `replica`, or `standby`; replicas are read-only |
| `NONODB_REPLICATION_NODE_ID` | `NONODB_NODE_ID` or `local` | Replica identity used in retention acknowledgements |
| `NONODB_REPLICATION_ADVERTISE_URL` | unset | Public URL used to demote the old source and advertise this node on promotion. On a replica, if unset, the daemon falls back to the local interface that routes to the primary plus the actual TCP listener (or `NONODB_TCP`) for ACK/GUI metrics; set it explicitly behind NAT or a port forward |
| `NONODB_INSTANCE_DIR` | user runtime dir | Override the per-user directory used by `nonodb-cli instances` |
| `NONODB_REPLICATION_VOTERS` | unset | Comma-separated voter URLs required for quorum promotion |
| `NONODB_REPLICATION_VOTER_TOKEN` | unset | Bearer token used to call voter endpoints |
| `NONODB_REPLICATION_FOLLOWERS` | unset | Non-voting replica URLs that receive source updates after promotion |
| `NONODB_REPLICATION_SEEDS` | unset | Stable URLs queried to rediscover the current primary when the stored source is unreachable |
| `NONODB_REPLICATION_LEASE_INTERVAL` | `5` | Seconds between primary quorum-lease renewals |
| `NONODB_REPLICATION_LEASE_TTL` | `15` | Seconds without a majority before the primary self-demotes |
| `NONODB_REPLICATION_AUTO_FAILOVER` | `0` | Enable automatic candidate election |
| `NONODB_REPLICATION_CANDIDATE` | `0` | Mark this replica as an election candidate |
| `NONODB_REPLICATION_CANDIDATE_PRIORITY` | `0` | Extra seconds a candidate waits before campaigning; lower is preferred |
| `NONODB_REPLICATION_ELECTION_INTERVAL` | `5` | Election polling interval in seconds |
| `NONODB_REPLICATION_FAILOVER_TIMEOUT` | `30` | Source failure duration before a candidate starts an election |
| `NONODB_REPLICATION_SOURCE` | unset | Source base URL for replica/standby pull |
| `NONODB_REPLICATION_SOURCE_TOKEN` | unset | Bearer token used to read the source replication API |
| `NONODB_REPLICATION_DATABASES` | `default` | Comma-separated databases to pull |
| `NONODB_REPLICATION_POLL_INTERVAL` | `1` | Pull interval in seconds |
| `NONODB_REPLICATION_BATCH` | `500` | Maximum transactions per request, 1–1000 |
| `NONODB_REPLICATION_BOOTSTRAP` | `auto` | Snapshot bootstrap mode: `auto`, `always`, or `never` |
| `NONODB_REPLICATION_BOOTSTRAP_TMP` | system temp | Directory for downloaded replication snapshots; use a large persistent filesystem for big databases |
| `NONODB_REPLICATION_JOIN_RESTART` | `1` | Request a controlled restart after `replication join` so snapshot bootstrap runs before reopening the database |
| `NONODB_REPLICATION_EXIT_ON_GAP` | `0` | Request a controlled restart with exit status 75 on a runtime log gap so a supervisor can restart and resync |
| `NONODB_REPLICATION_PRUNE_INTERVAL` | `0` | Automatic retention interval in seconds; `0` disables |
| `NONODB_REPLICATION_RETENTION_KEEP` | `0` | Extra sequences retained behind the minimum replica ack |
| `NONODB_REPLICATION_CA_FILE` | unset | CA bundle for source TLS verification |
| `NONODB_REPLICATION_CERT_FILE` | unset | Client certificate for source mTLS |
| `NONODB_REPLICATION_KEY_FILE` | unset | Client private key for source mTLS |
| `NONODB_BACKUP_IDENTITY_FILE` | — | age identity file used by encrypted restore; refused at startup when it is under the data root |
| `NONODB_VOLUME_POLICY` | `warn` | Volume/key lifecycle guard: `require` refuses the start (exit `78`) on any fault, `warn` logs the faults, `off` skips. See [Volume and key lifecycle](volume-lifecycle.md) |
| `NONODB_VOLUME_ATTESTATION` | — | Attestation written by `scripts/volume_lifecycle_check.py`; when set it is required evidence (schema, data root, freshness, unlock state, per-target PASS) |
| `NONODB_VOLUME_ATTESTATION_MAX_AGE_SECS` | `86400` | Maximum attestation age before the start is refused (`volume_attestation_stale`) |
| `NONODB_VOLUME_KEY_FILE` | — | Volume key path; refused when it resolves under the data root (`key_inside_data_volume`) |
| `NONODB_REBUILD_MISSING_SEARCH` | `0` | Rebuild missing text/fuzzy segment files and vector ANN sidecars for all databases at startup |
| `NONODB_REBUILD_SEARCH_STATS` | auto | Missing exact BM25 statistics are filled automatically at startup; `force` recomputes every index, `0` disables the automatic fill |
| `NONODB_REBUILD_SEARCH_STATS_COLLECTIONS` | unset | Comma-separated collections for the statistics scan |
| `NONODB_BUILD_VECTOR_ANN` | `0` | Build missing vector ANN sidecars in the default database at startup |
| `NONODB_VECTOR_ANN_PROBE` | `16` | Clusters probed by an ANN vector query; can be changed at restart without rebuilding the sidecar |
| `NONODB_VECTOR_ANN_QUANTIZE` | unset | Set to `sq8` or `int8` to store quantized ANN records; about 3.8× smaller sidecar, opt-in |
| `NONODB_VECTOR_ANN_CLUSTERS` | unset | Target IVF clusters when building a vector ANN sidecar; otherwise `sqrt(entries)`, capped at 4,096 (1–8,192) |
| `NONODB_VECTOR_ANN_COLLECTIONS` | unset | Comma-separated collections for `NONODB_BUILD_VECTOR_ANN` |
| `NONODB_SNAPSHOT_INTERVAL` | `300` | Snapshot interval in seconds |
| `NONODB_SNAPSHOT_KEEP` | `24` | Number of snapshot files to retain when PITR is disabled |
| `NONODB_PITR_ENABLED` | `0` | Enable snapshot + segmented WAL point-in-time recovery |
| `NONODB_PITR_WINDOW_SECS` | `604800` | PITR recovery window retained, in seconds |
| `NONODB_WAL_MAX_AGE_SECS` | PITR window | Hard maximum WAL age; a shorter value also shortens the effective recovery window |
| `NONODB_WAL_SEGMENT_BYTES` | `64MiB` | Target WAL segment size |
| `NONODB_WAL_MAX_BYTES` | `20GiB` | Hard per-database WAL size limit; writes fail with `wal_full` at the limit |
| `NONODB_PITR_REPLAY_TO` | — | Optional RFC 3339/Unix timestamp replayed from the retained WAL when a database opens, before accepting writes |
| `NONODB_DRAIN_TIMEOUT` | `30` | Maximum seconds to wait for connections and queued writes during shutdown |
| `NONODB_LOG_FORMAT` | `text` | `text` for human-readable logs or `json` for structured logs |
| `RUST_LOG` | `info,nonodb=debug` | `tracing` log filter |

Client-side environment variables:

| Variable | Default | Description |
|---|---|---|
| `NONODB_SOCK` | `/run/nonodb.sock` | Default Unix socket for the Python client and CLI (Unix) |
| `NONODB_URL` | `http://127.0.0.1:7878` | HTTP base URL for Rust, Node.js, Go, and the Windows CLI |
| `NONODB_TOKEN` | — | Bearer token used by the Python client and CLI |
| `NONODB_TIMEOUT` | `10` | Client request timeout in seconds |
| `NONODB_TLS_VERIFY` | `1` | Set to `0`/`false`/`no` to disable certificate verification |
| `NONODB_TLS_CA` | — | Custom CA bundle for verifying the daemon certificate |
| `NONODB_TLS_CLIENT_CERT` | — | Client certificate for mTLS |
| `NONODB_TLS_CLIENT_KEY` | — | Private key for `NONODB_TLS_CLIENT_CERT` |

### Small deployment profiles

On a 512 MB–2 GB VM, start with `NONODB_PROFILE=small` or `tiny`. The profile
only fills variables that are not already set:

```bash
NONODB_PROFILE=small
```

| Setting | `small` | `tiny` |
|---|---:|---:|
| `NONODB_BLOCKING_THREADS` | 8 | 4 |
| `NONODB_MAX_OPEN_DATABASES` | 8 | 4 |
| `NONODB_CACHE_ENTRIES` | 128 | 64 |
| `NONODB_CACHE_MAX_BYTES` | 65536 | 32768 |
| `NONODB_SCAN_WORKERS` | 2 | 1 |
| `NONODB_BACKFILL_WORKERS` | 1 | 1 |
| `NONODB_AGGREGATE_WORKERS` | 1 | 1 |
| `NONODB_SEARCH_WORKERS` | 1 | 1 |
| `NONODB_TTL_SWEEP_INTERVAL` | 10 | 15 |
| `NONODB_TTL_SWEEP_LIMIT` | 128 | 64 |

The profile does not change `NONODB_MAP_SIZE`. If the database approaches the
map limit, resize it online. See
[Free-tier and low-cost VM deployment](free-tier-deployment.md) for a complete
Docker, Cloud Run read-replica, and DigitalOcean Spaces backup recipe.

`NONODB_MAP_SIZE` controls the maximum size of the memory-mapped database. It
is **not** a disk or RAM reservation. The file grows as data is written. If the
database reaches the map limit, writes fail. Grow it online:

```bash
nonodb-cli map
nonodb-cli resize 4GiB
```

`resize_map` waits for active LMDB transactions and briefly blocks new ones; it
does not restart the daemon or rewrite the data. It can only grow the map. The
new size must be page-aligned. If the request timeout is shorter than a
long-running transaction, the client may time out even though the resize
completes afterwards.

The daemon has a shared read cache for `find`, `find_one`, `count`, search,
fuzzy, vector search, and list operations. It is enabled by default for 5 seconds. Every
successful write commit increments an internal version and clears the cache, so
read-after-write through the same daemon is fresh. The cache is bounded by
`NONODB_CACHE_ENTRIES` and `NONODB_CACHE_MAX_BYTES`; oversized results are not
stored. Set `NONODB_CACHE_TTL=0` to disable it. Metrics expose
`cache_hits_total` and `cache_misses_total`.

### Document history

Document history is configured per collection with one setting: the maximum
number of revisions retained per document. `0` disables new history writes for
that collection. There is no daemon-wide history switch.

```bash
nonodb-cli history users 50     # retain up to 50 revisions per document
nonodb-cli history users 0      # disable new history writes
nonodb-cli history users        # show the current setting
```

When enabled, inserts, updates, and deletes also append an immutable revision to
the separate `history` LMDB sub-database. Current-document writes and history
appends share one LMDB transaction, so a crash cannot leave them inconsistent.

Searches and secondary indexes never see history entries. This keeps query
results current and avoids index maintenance for old revisions.

The maintenance worker submits a bounded pruning job every 30 seconds; the
writer deletes old revisions in small batches rather than during the hot write
path. Retention limits are evaluated per collection.

Enabling history after a collection already contains documents creates history
only for writes performed after the setting is applied; there is no retroactive
backfill. The `history` and `get_version` API operations are documented in
[HTTP API](api.md#document-history).

History increases write amplification and disk usage by approximately one
document copy per write for history-enabled collections. Size
`NONODB_MAP_SIZE` and backup retention accordingly. Use a smaller retention
value or disable history for write-heavy collections.

### Document TTL

TTL is configured per collection (`ttl_seconds`) or from a date field with
`set_collection_ttl_after`, and optionally per document with the reserved
`_ttl` field. Expiry metadata is stored in the `ttl` sub-database and written
atomically with the document and its indexes.

The maintenance worker submits expiry deletes to the single writer. It processes
at most `NONODB_TTL_SWEEP_LIMIT` due documents every
`NONODB_TTL_SWEEP_INTERVAL` seconds. Read visibility is strict by default:
the document is hidden immediately at its timestamp. Set
`NONODB_TTL_STRICT_READS=0` for legacy visibility. Expiry uses the normal
delete path, including a history tombstone when history is enabled. Collections
can set `purge_history` to delete stored revisions instead.

See [Document TTL](ttl.md) for semantics, update behavior, vault support, and
metrics.

## Automatic indexes

Automatic indexes are opt-in (`NONODB_AUTO_INDEX=1`). The daemon records only
the *shape* of cache-missed `find`, `find_one`, and `count` requests: collection,
indexable fields, and equality/range operators. It never records document
values for this purpose.

An index is created only when:

- the shape reaches `NONODB_AUTO_INDEX_MIN_HITS` within the window;
- the collection exists and has at least `NONODB_AUTO_INDEX_MIN_DOCS` documents;
- the same index does not already exist;
- the automatic-index limit has not been reached;
- the write queue is not backlogged.

Only simple string/number equality and range predicates are considered.
`_id`, boolean/null conditions, arrays, `$or`, `$ne`, `$nin`, regex, and
unsupported operators are ignored. Up to `NONODB_AUTO_INDEX_MAX_FIELDS`
equality fields are used, followed by one range field when space remains.

Automatic index creation and eviction are submitted to the normal writer by
the daemon maintenance loop. Creation is skipped while more than 32 writes are
queued. Queries keep using the existing scan/cache path until the index is
available. For large collections, prefer a scheduled manual index build over
automatic creation.

Candidates for the same collection are built together with `create_indexes`,
using one collection scan instead of one scan per index. The build still runs
through the single writer, so inserts and updates wait until its transaction
commits.

Sharded logical collections follow the same policy, with the logical
collection as the unit. A successful sharded read is recorded at dispatch,
before the response is returned; previously the early sharded guard returned
read results before the single-store `record` call, so real sharded read
shapes never became candidates. Only successful read requests are recorded:
failed, unsupported and write requests are not, and sharded vault requests
stay excluded by the vault guard. Readiness uses the total document count
across every shard (`ShardedCollection::count`) and the per-shard index
intersection, never a root environment that does not exist for a sharded name.
Creation and eviction use the catalog-authoritative fan-out
(`ShardedCollection::create_index` / `drop_index`): the index is created or
dropped on **every** shard and the catalog `indexes` metadata is republished.
A partial shard failure keeps its typed error and is retried on a later tick;
if the rollback of copies created by the failed call itself fails, that rollback
failure is reported and retried, so check the typed error rather than assuming
an all-or-nothing index. Only non-unique secondary indexes are created. Sharded
vault collections are never auto-indexed.

The daemon maintenance worker drives automatic index creation and eviction.
Automatic indexes are tracked in `auto-index.json` in each database directory
(for example `NONODB_DATA/default/auto-index.json`). Each entry records whether
the tracked index is sharded, so eviction after a restart uses the fan-out path
instead of a local collection. They are
dropped after `NONODB_AUTO_INDEX_TTL` seconds without demand, but only when
they are at least `NONODB_AUTO_INDEX_MIN_AGE` old. Manual indexes are never
dropped automatically. The state file stores timestamps and index definitions,
not document values. Version 1 state files load unchanged; the missing sharded
flag defaults to `false`.

Time-series collections are eligible for automatic secondary indexes too, and a
`vault` collection is mapped through its encryption policy: a clear field gets
an ordinary index, an encrypted field can only get its `bidx` equality index,
and a request for an encrypted field with no equality index is refused by the
policy rather than indexed as plaintext. Auto-index creates only ordinary
non-unique secondary indexes: it does not create text, fuzzy, vector, geo,
unique, sparse, partial, or covering indexes. The internal time-series bucket locator indexes
are managed separately and are unaffected. There is no CLI or GUI switch for
auto-index; configure it with the daemon environment variables above.

## Deployment with systemd

The repository includes [`deploy/nonodb.service`](../deploy/nonodb.service).

```ini
[Unit]
Description=nonodb document database daemon
After=network.target

[Service]
Type=simple
User=nonodb
Group=nonodb
RuntimeDirectory=nonodb
Environment=NONODB_DATA=/var/lib/nonodb
Environment=NONODB_SOCK=/run/nonodb/nonodb.sock
Environment=RUST_LOG=info
ExecStart=/usr/local/bin/nonodb-daemon
Restart=on-failure
RestartSec=2

NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/var/lib/nonodb /run/nonodb

[Install]
WantedBy=multi-user.target
```

### Install a prebuilt binary

Download the archive from the matching GitHub Release, verify its checksum, and
install the two binaries:

```bash
TAG=v0.38.0
ARCHIVE="nonodb-$TAG-linux-x86_64.tar.gz"
curl -LO "https://github.com/essmos/nonodb/releases/download/$TAG/$ARCHIVE"
curl -LO "https://github.com/essmos/nonodb/releases/download/$TAG/$ARCHIVE.sha256"
sha256sum -c "$ARCHIVE.sha256"
tar -xzf "$ARCHIVE"
cd "nonodb-$TAG-linux-x86_64"

sudo install -m 0755 nonodb-daemon /usr/local/bin/
sudo install -m 0755 nonodb-cli /usr/local/bin/
sudo useradd --system --home /var/lib/nonodb --shell /usr/sbin/nologin nonodb
sudo mkdir -p /var/lib/nonodb /run/nonodb
sudo chown nonodb:nonodb /var/lib/nonodb /run/nonodb
```

The release archive includes `docs/` but not the repository's `deploy/`
directory. Install the systemd unit from a repository checkout, or copy the
unit shown above into `/etc/systemd/system/nonodb.service`:

```bash
git clone --depth 1 https://github.com/essmos/nonodb.git
sudo install -m 0644 nonodb/deploy/nonodb.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now nonodb
```

### Build from source (alternative)

Use the prebuilt archive above unless you are developing nonodb or need a
custom target. Build and install from a repository checkout:

```bash
cargo build --release
sudo install -m 0755 target/release/nonodb-daemon /usr/local/bin/
sudo install -m 0755 target/release/nonodb-cli /usr/local/bin/
sudo useradd --system --home /var/lib/nonodb --shell /usr/sbin/nologin nonodb
sudo mkdir -p /var/lib/nonodb /run/nonodb
sudo chown nonodb:nonodb /var/lib/nonodb /run/nonodb
sudo install -m 0644 deploy/nonodb.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now nonodb
```

Grant application workers access:

```bash
sudo usermod -aG nonodb www-data
```

The user must log out and back in (or the service must restart) for group
changes to take effect.

`RuntimeDirectory=nonodb` makes systemd create `/run/nonodb` and remove it on
stop. The socket itself is recreated by the daemon at startup.

## Docker

The Docker workflow publishes versioned images to GitHub Container Registry for
Linux `amd64` and `arm64`. Pull a published tag:

```bash
# Pin a version in production; latest tracks stable releases.
docker pull ghcr.io/essmos/nonodb:0.38.0
```

If the GHCR package is private, log in before pulling:

```bash
echo "$GHCR_TOKEN" | docker login ghcr.io -u YOUR_GITHUB_USER --password-stdin
```

To build the image from source instead, use:

```bash
git clone https://github.com/essmos/nonodb.git
cd nonodb
docker build -t nonodb:local .
```

The `.dockerignore` file keeps `target/`, git metadata, local data, sockets, and
Python caches out of the build context. The Dockerfile builds in a Rust image
and copies only `nonodb-daemon` and `nonodb-cli` into a slim Debian runtime.

The image runs as the unprivileged `nonodb` user and sets:

```text
NONODB_DATA=/var/lib/nonodb
NONODB_SOCK=/run/nonodb/nonodb.sock
```

### Host access over TCP

The simplest way for a host process to reach a containerized daemon is a
loopback-only TCP listener with an auth registry mounted read-only:

```bash
export NONODB_AUTH_FILE="$PWD/nonodb-auth.json"
nonodb-cli auth init
export TOKEN=$(nonodb-cli auth token create admin)

docker volume create nonodb-data
docker run -d --name nonodb \
  -e NONODB_AUTH_FILE=/etc/nonodb/auth.json \
  -e NONODB_TCP=0.0.0.0:7878 \
  -p 127.0.0.1:7878:7878 \
  --group-add "$(id -g)" \
  -v "$NONODB_AUTH_FILE:/etc/nonodb/auth.json:ro" \
  -v nonodb-data:/var/lib/nonodb \
  ghcr.io/essmos/nonodb:0.38.0
```

Verify it:

```bash
curl -s http://127.0.0.1:7878/healthz
docker logs nonodb
```

Use it from the Python client:

```python
from nonodb import NonoDB

db = NonoDB(
    base_url="http://127.0.0.1:7878",
    token=os.environ["TOKEN"],
)
print(db.collection("users").count())
db.close()
```

TCP requires `NONODB_AUTH_FILE`. Keep the published port on `127.0.0.1` unless
you add TLS and intentionally expose the service. See
[TCP and TLS](#tcp-and-tls).

The named volume persists the LMDB data directory. Removing the container does
not remove the volume; remove it explicitly when you really want to delete the
database.

Named volumes inherit the filesystem of `/var/lib/docker`, which is commonly
uncompressed ext4 or XFS. To reduce disk usage, use a dedicated ZFS or Btrfs
dataset and bind-mount it at `/var/lib/nonodb`. See
[Volume compression](volume-compression.md).

### Docker Compose

The repository includes [`deploy/docker-compose.yml`](../deploy/docker-compose.yml):

```bash
export NONODB_AUTH_FILE="$PWD/nonodb-auth.json"
nonodb-cli auth init
nonodb-cli auth token create admin
docker compose -f deploy/docker-compose.yml up -d
```

For a self-contained stack that initializes auth in a Docker volume without a
host `nonodb-cli`, use
[`deploy/docker-compose.quickstart.yml`](../deploy/docker-compose.quickstart.yml)
and the [Docker Compose quick start](docker-compose.md).

Set `NONODB_IMAGE` to pin a different tag. For a locally built image, use
`NONODB_IMAGE=nonodb:local docker compose -f deploy/docker-compose.yml up -d`.

To start the optional local GUI sidecar on `127.0.0.1:8787`:

```bash
docker compose -f deploy/docker-compose.yml --profile gui up -d
```

Check and stop it:

```bash
docker compose -f deploy/docker-compose.yml logs -f nonodb
docker compose -f deploy/docker-compose.yml down
```

`down` keeps the named volumes. Add `-v` only when you intend to delete the
database and socket volumes.

### Unix socket between containers

To use the Unix socket instead of TCP, share a socket directory volume:

```bash
docker volume create nonodb-data
docker volume create nonodb-run

docker run -d --name nonodb \
  -v nonodb-data:/var/lib/nonodb \
  -v nonodb-run:/run/nonodb \
  ghcr.io/essmos/nonodb:0.38.0
```

The client container mounts the same `nonodb-run` volume and sets:

```text
NONODB_SOCK=/run/nonodb/nonodb.sock
```

The socket is created with mode `0660`. The client process must run with a uid
or gid that can open it. Running both containers as the same user/gid is the
simplest option. Do not bind-mount a single socket file: mount the containing
directory, because the daemon unlinks and recreates the socket on startup.

### TLS in Docker

Mount the certificate and key read-only and set both variables:

```bash
docker run -d --name nonodb \
  -e NONODB_AUTH_FILE=/etc/nonodb/auth.json \
  -e NONODB_TCP=0.0.0.0:7878 \
  -e NONODB_TLS_CERT=/certs/server.crt \
  -e NONODB_TLS_KEY=/certs/server.key \
  -p 127.0.0.1:7878:7878 \
  --group-add "$(id -g)" \
  -v "$NONODB_AUTH_FILE:/etc/nonodb/auth.json:ro" \
  -v /host/certs:/certs:ro \
  -v nonodb-data:/var/lib/nonodb \
  ghcr.io/essmos/nonodb:0.38.0
```

Without a certificate and key pair, TCP runs in plaintext and logs a warning.
With only one of the two variables set, the daemon refuses to start.

### Backup from Docker

Back up into a separate mounted directory:

```bash
docker run --rm \
  -v nonodb-data:/var/lib/nonodb:ro \
  -v /host/backups:/backups \
  ghcr.io/essmos/nonodb:0.38.0 \
  nonodb-cli backup-all /var/lib/nonodb /backups/$(date -u +%Y%m%dT%H%M%SZ)
```

`backup-all` opens each database read-only and writes a compacted `data.mdb`
plus a per-database `manifest.json`, then an instance manifest. For one
database, use `nonodb-cli --db app1 backup /var/lib/nonodb OUT`.

In Docker, scheduled GUI backups use **container paths**, not host paths. Mount
every local destination directory as a volume:

```bash
docker run -d --name nonodb \
  -e NONODB_AUTH_FILE=/etc/nonodb/auth.json \
  -e NONODB_TCP=0.0.0.0:7878 \
  -e NONODB_BACKUP_KEY_DIR=/var/lib/nonodb/backup-keys \
  -p 127.0.0.1:7878:7878 \
  -v "$NONODB_AUTH_FILE:/etc/nonodb/auth.json:ro" \
  -v nonodb-data:/var/lib/nonodb \
  -v /host/backups:/var/backups/nonodb \
  ghcr.io/essmos/nonodb:0.38.0
```

Then use `/var/backups/nonodb` in the GUI. By default keys live in
`/var/lib/nonodb/backup-keys` inside the `nonodb-data` volume. For a separate key
volume, set `NONODB_BACKUP_KEY_DIR=/backup-keys` and mount it:

```bash
-v nonodb-backup-keys:/backup-keys
```

The restic binary is already included in the image. Restic repositories may be
local volumes or S3/R2 URLs; AWS credentials should be passed as container
environment variables or Docker secrets, never stored in `backups.json`.

## Permissions

Recommended Unix permissions:

- data directory: owned by `nonodb:nonodb`, mode `0750` or stricter;
- `<database>/data.mdb` and `<database>/lock.mdb`: owned by `nonodb`;
- socket: created by the daemon with mode `0660`;
- application processes: members of the `nonodb` group.

The daemon performs optional peer credential checks on Unix sockets. If either
`NONODB_ALLOWED_UIDS` or `NONODB_ALLOWED_GIDS` is set, a connection is allowed
when its uid is in the uid list **or** its primary gid is in the gid list.
Otherwise the connection is closed.

The gid check uses `SO_PEERCRED` and the peer's primary gid; supplementary
groups are not considered. If you rely on group membership, prefer socket file
permissions with a shared group rather than the allow-list.

## Authentication

NoNoDB has a file-based principal registry with per-collection scopes. The file
is outside LMDB, is never part of database backups, and stores only token
hashes and certificate fingerprints.

```bash
export NONODB_AUTH_FILE=/etc/nonodb/auth.json
nonodb-cli auth init
nonodb-cli auth principal add app read:orders,write:orders
nonodb-cli auth token create app
```

- Unix socket: trusted local `local` principal with `*:*`.
- TCP: `NONODB_AUTH_FILE` is mandatory; bearer token or registered client
  certificate required.
- There is no global static token fallback.
- Deny-by-default; `write` does not imply `read`.
- `write_batch` is authorized per operation.
- `/healthz`, `/readyz`, and `/v1/capabilities` are public; `/metrics` requires
  `admin:db`.
- Per-collection runtime counters are available through
  `{"op":"get_collection_metrics","coll":"..."}` to principals with
  `read:<collection>`. The full `/metrics` snapshot requires `admin:db`.
- Authorization can be managed with `nonodb-cli auth`, the `/v1/auth` HTTP API,
  or the GUI **Authorization** tab. All HTTP mutations require `admin:db`.
- Disabled tokens/certificates are re-checked on every request.
- Failed logins can block a TCP peer IP; thresholds and block duration are
  configurable.
- The daemon reloads a valid changed auth file within about one second. An
  invalid reload keeps the last known good configuration.

Full registry format, scope semantics, CLI commands, audit fields, rotation, and
failure behavior: [Authentication and authorization](auth.md).

## TCP and TLS

Enable TCP only when needed:

```bash
export NONODB_AUTH_FILE=/etc/nonodb/auth.json
export NONODB_TCP=127.0.0.1:7878
export NONODB_TLS_CERT=/etc/nonodb/server.crt
export NONODB_TLS_KEY=/etc/nonodb/server.key
```

- TCP refuses to start without `NONODB_AUTH_FILE`.
- If both certificate and key are provided, TLS is enabled using rustls.
- If neither is provided, TCP runs in plaintext and logs a warning.
- Providing only one of cert/key is a startup error.
- Mutual TLS is optional. Set `NONODB_TLS_CLIENT_CA` to verify client
  certificates; it defaults to `required` mode.
- `NONODB_TLS_CLIENT_AUTH=optional` accepts both certificate-authenticated and
  anonymous clients; anonymous clients still need a bearer token.
- Client certificates and bearer tokens live in the same `NONODB_AUTH_FILE`;
  there is no legacy allow-list or global token.
- Revocation can use the registry entry, a CRL file/URL, or an OCSP responder.
  CRLs refresh on `NONODB_TLS_REVOCATION_REFRESH_SECS`; OCSP answers are cached
  for `NONODB_TLS_OCSP_CACHE_SECS`. When no source can decide, the default
  `NONODB_TLS_REVOCATION_FAIL_MODE=closed` rejects the connection.

Client example:

```python
from nonodb import NonoDB

db = NonoDB(
    base_url="https://db.internal:7878",
    token="nodb_...",
    ca_cert="/etc/nonodb/tls/client-ca.crt",
)
```

For certificate generation, mTLS setup, rotation, and troubleshooting, see
[Mutual TLS](mtls.md).

## Snapshots

Periodic snapshots are enabled with `NONODB_SNAPSHOT_DIR`,
`NONODB_SNAPSHOT_INTERVAL`, and `NONODB_SNAPSHOT_KEEP`. Each database writes
compacted, consistent copies below its own directory:
`<snapshot-dir>/<database>/data-<unix-ms>.mdb`, plus a `.json` metadata marker.

Enable `NONODB_PITR_ENABLED=1` to retain a segmented WAL and replay it forward
to a chosen timestamp during restore. PITR is per database, not atomic across
databases. At the WAL size or age limit, writes are rejected with `wal_full`
until snapshot retention frees covered history.

See [Periodic snapshots](backup.md#periodic-snapshots) and
[Point-in-time recovery](pitr.md) for configuration, retention, restore, and
alerts.

## Backup and restore

The full operational guide is [Backup and restore](backup.md). It covers online
backups, verification, restore, restore drills, retention, Docker, vault
collections, and the separate authorization state.

Quick reference:

```bash
TS=$(date -u +%Y%m%dT%H%M%SZ)
nonodb-cli backup-all /var/lib/nonodb "/var/backups/nonodb/$TS"
nonodb-cli verify-backup "/var/backups/nonodb/$TS/default"
# Verify every other <database>/manifest.json the same way.

systemctl stop nonodb
nonodb-cli restore-all "/var/backups/nonodb/$TS" /var/lib/nonodb --force --verify
chown -R nonodb:nonodb /var/lib/nonodb
systemctl start nonodb
```

For one database, use `nonodb-cli --db app1 backup ...` and
`nonodb-cli --db app1 restore ...`. Never restore over a live database.
`auth.json` and the audit log are not part of a database backup; protect them
separately.

### Single-shard recovery

A destroyed or corrupt shard never requires a full collection restore. The
daemon keeps serving healthy shards, and every operation routed to the broken
shard fails closed with a typed `unavailable_shard` naming the shard (HTTP
`503`); a scatter that needs every shard fails typed instead of returning a
silent partial page. `/readyz` names the shard in
`sharded.failing_shards[]`, and `list_collections` reports
`health.state: degraded` with `shards_missing`.

Recover only that shard from its own backup:

```bash
systemctl stop nonodb
# `BACKUP` is the copied `shard-NNNN/` directory (or its `data.mdb`) for that
# one shard, from that shard's own per-shard backup.
nonodb-cli shard-restore /var/lib/nonodb/default docs 1 "$BACKUP" --json
systemctl start nonodb
curl -fsS http://127.0.0.1:7878/readyz
```

`shard-restore` takes the catalog lock, so the daemon must be stopped. It
verifies the backup before touching the target (it must open read-only, and
every `_id` must route to the named shard), replaces only that shard's
`data.mdb`, copies that shard's `seg/`/`colproj-*` sidecars when the backup has
them, verifies the restored file's document count and key-range SHA-256, and
puts the previous file back if verification fails. It clears a catalog
`failed` state for that shard and bumps the catalog version once; no other
shard is written, so the other shards' files and mtimes stay unchanged. A
missing backup is a typed `missing_shard_backup`; a backup of another shard is
a typed `shard_key_mismatch` and leaves the live shard untouched.

If the daemon is restarted before the shard is restored, the collection
refuses to open with `missing shard <id>` until `shard-restore` completes; this
is why the recovery order is stop, restore, start. To inspect the layout
without changing anything, use `nonodb-cli shard-repair <data-root>
<collection> --json`.

### Rolling back a bad catalog change

A wrong shard count, write profile or index definition is metadata, so it does
not need a full restore. The daemon keeps the last 8 stable catalog snapshots
below `<collection>/catalog-history/` with their SHA-256 and the operation that
produced them:

```bash
systemctl stop nonodb
nonodb-cli catalog-history   /var/lib/nonodb/default docs --json
nonodb-cli catalog-rollback  /var/lib/nonodb/default docs --version 12 --json
systemctl start nonodb
```

`--version` defaults to one step back. The command takes the catalog lock (so
it refuses typed `catalog_open` while the daemon runs), verifies the snapshot
checksum, its collection definitions and every shard directory before it
writes, and republishes the restored topology under a **new** catalog version
so the `META_DB` registry never goes backwards. It writes `catalog.json` and
the history files only — `shard_files_written` is always `0`, so no shard
`data.mdb` and no document is touched. Refusals name the reason:
`catalog_version_unknown`, `catalog_snapshot_corrupt`,
`catalog_version_incompatible` (missing or unreadable shard, profile mismatch,
not-active snapshot, not older than current).

A rollback is metadata, not time travel over data: shard directories added by
`shard-add` are reported as `orphan_shards` and left in place (move their
documents back with `nonodb-cli shard-rollback` first if the catalog rollback
is meant to undo an add), and shard-local index structures created after the
snapshot stay on disk until `drop_index` removes them. An orphan `shard-NNNN`
directory also makes the next `shard-add` refuse (`cannot add shard N: ...
already exists; run shard-repair`), so remove it manually once you have
confirmed it holds no documents.

## Host firewall (nftables)

The **Network** tab and `GET /v1/network` can generate a dedicated nftables
table for NonoDB's TCP ports. Rule generation works without privileges; apply
is disabled unless the daemon runs with:

```env
NONODB_FIREWALL_MANAGE=1
```

If the daemon is not root and the host allows passwordless sudo for `nft`:

```env
NONODB_FIREWALL_SUDO=1
```

The managed table is fixed:

```text
table inet nonodb_firewall
  chain input
```

It only accepts loopback and the configured source CIDRs on the selected
NonoDB ports, then drops other traffic to those ports. It does not alter SSH,
the GUI proxy port, or a general host input policy. Deleting the table from the
Network tab reopens those ports.

Before applying, verify the listener bind and advertise URL in the same tab.
A rule that omits the administrator's source address can lock that client out
of the NonoDB API and replication; the GUI proxy on its separate port is not
affected. Prefer a management network/VPN and keep SSH access independent.

## Monitoring

Metrics are available at `GET /metrics` (JSON) and
`GET /metrics/prometheus` (Prometheus text) on the daemon socket or TCP.
Both require `metrics:read`, `admin:db`, or `*:*`; Unix-socket requests run as
the local administrator. Over TCP, send a token:

```bash
curl -s --unix-socket /run/nonodb/nonodb.sock http://localhost/metrics
curl -s -H "Authorization: Bearer $NONODB_TOKEN" http://127.0.0.1:7878/metrics
curl -s -H "Authorization: Bearer $NONODB_TOKEN" http://127.0.0.1:7878/metrics/prometheus
```

Use a dedicated `metrics:read` token for Prometheus or an OpenTelemetry
Collector. See [Monitoring and alerting](monitoring.md) for scrape configs,
alert rules, and the Collector bridge.

`GET /readyz` checks the writer thread and a real LMDB read transaction. It is
public and returns `503` when either check fails. While the `default` database
is compacted online, `/readyz` stays `200` with `"compacting": true` and skips
the read transaction (the live `data.mdb` is left intact and reopened after the
swap); requests for that database return `database_compacting` (`503`), and a
failed reopen makes the next check return `503`. Docker uses
`nonodb-cli ready` as its health check.

Useful signals:

| Signal | Interpretation |
|---|---|
| `requests_total` | Request volume |
| `errors_total` | Any error response; alert on sustained rate |
| `read_ops_total` | Read throughput |
| `write_ops_total` | Write throughput |
| `write_batches_total` | Number of committed write transactions |
| `avg_batch_size` | Requests amortized per commit; higher means better fsync amortization |
| `avg_commit_us` | Commit latency; storage health indicator |
| `queue_len` | Pending writes; sustained growth means writer saturation |
| `queue_peak` | Historical peak queue |
| `writer_busy` | `1` while a writer transaction is executing |
| `cache_hits_total` / `cache_misses_total` | Read-cache effectiveness |
| `auto_index_candidates` | Query shapes currently above the frequency threshold |
| `auto_index_active` | Automatic indexes currently tracked |
| `auto_index_created_total` / `auto_index_dropped_total` | Automatic index churn |
| `auto_index_build_ns_total` | Time spent building automatic indexes |
| `auto_index_build_errors_total` | Failed automatic index builds |
| `ttl_sweeps_total` | TTL sweeps performed |
| `ttl_expired_total` | Documents deleted by TTL |
| `ttl_sweep_errors_total` | Failed TTL sweeps |
| `ttl_backlog` | Due entries observed by the last sweep |
| `watch_streams_total` | Continuous `/v1/watch` connections opened |
| `watch_active` | Currently open continuous event streams |
| `watch_events_total` | Events delivered by watch/stream |
| `watch_timeouts_total` | Long-poll watch requests that timed out |
| `watch_truncated_total` | Watch requests with an expired resume cursor |
| `watch_heartbeats_total` | Keepalive frames sent on streams |
| `watch_threshold_emitted_total` | Threshold events sent by streams |
| `watch_threshold_suppressed_total` | Events suppressed by stream thresholds |
| `collection_events_emitted_total` | Automatic collection events written |
| `collection_events_suppressed_total` | Events suppressed by `ops`, fields, or filter |
| `sql_select_total` / `sql_insert_total` / `sql_update_total` / `sql_delete_total` | SQL statements by category |
| `sql_errors_total` | SQL parse/execution errors |
| `sql_duration_ns_total` | Total SQL execution time in nanoseconds |
| `index_builds` | Active/recent index backfills and processed/total/elapsed progress |
| `collection_metrics` | Per-`database/collection` requests, reads, writes, cache, errors, and latency |
| `collection_metrics_overflow_total` | Requests omitted after the 4096-series metrics cap |
| `latency` / `nonodb_request_duration_seconds` | End-to-end request latency histogram by operation |
| `certificates` / `nonodb_tls_certificate_expiry_timestamp_seconds` | Configured server and replication certificate expiry timestamps |
| `disk` / `nonodb_disk_*` | Filesystem capacity, free, used, and used ratio for data and snapshots |
| `snapshots` / `nonodb_snapshot_*` | Per-database snapshot success, failures, age, and duration |
| `wal` / `nonodb_wal_*` | Per-database WAL bytes, age, sequence, hard-limit state, and pruned bytes |
| `nonodb_pitr_available` | Whether a snapshot plus WAL can serve a PITR restore |
| `nonodb_tls_revocation_refresh_total` / `..._errors_total` | CRL refresh passes and failures |
| `nonodb_tls_revocation_revoked_total` / `..._unavailable_total` | Rejected revoked certificates and unavailable status checks |
| `auth_failures_total` | Failed authentication attempts |
| `auth_blocks_total` | IP lockouts started |
| `auth_blocked_requests_total` | Requests rejected while the IP was blocked |
| `auth_blocked_clients` | Currently blocked IPs |
| `nonodb_replication_role{role}` | Configured primary, replica, or standby role |
| `nonodb_replication_applied` / `nonodb_replication_lag` | Applied source sequence and lag per `database`/`origin` |
| `nonodb_replication_ack_seq` / `nonodb_replication_ack_age_seconds` | Replica acknowledgements and their age |
| `nonodb_replication_apply_errors_total` | Replica apply and divergence errors |
| `nonodb_replication_pruned_total` / `nonodb_replication_retention_runs_total` | Log retention activity |

### Sharded events and webhook workers

A sharded write commits its change event in the same shard LMDB
transaction as the document. The daemon then drains staged events into the
logical `_events` collection. Drains run:

- after a sharded `insert`/`insert_many`/`update`/`delete`/`find_and_modify`
  request is acknowledged;
- after a sharded SQL write;
- after a sharded TTL sweep deleted at least one document;
- before a `_events` poll or `watch` needs to observe them; and
- once per webhook-worker pass (250 ms), so webhook rules see them promptly.

The drain is at-least-once and idempotent by event `_id`: an event already in
`_events` is skipped, so a crash between the root commit and the shard
acknowledgement is repaired rather than duplicated. Staged events live in each
shard's own `_events` collection until then. There is no cross-shard data+event
transaction; a multi-shard fan-out keeps its typed `partial_commit`.

The webhook worker is a single thread per daemon and runs only on the writable
node (`replicator::writable()`). It drains sharded events, evaluates filters and
`count`/`sum`/`avg` thresholds, writes `_webhook_deliveries`, and performs HTTP
delivery with HMAC, exponential backoff, dead-letter and manual
`retry_webhook_delivery`. During an automatic grow, writes can receive the
retryable `409 catalog_busy`; events committed before the grow are not lost, and
new-shard events are staged once the grow publishes the new catalog.

What to watch:

- `collection_events_emitted_total` / `collection_events_suppressed_total` still
  reflect the writer's per-shard event counters.
- `watch_events_total`, `watch_timeouts_total`, `watch_truncated_total` cover
  sharded `_events` consumers exactly as single-store ones.
- `list_webhook_deliveries` shows `pending`, `retry`, `delivered` and `dead`
  rows; a rising `dead` count for one rule is an endpoint problem, not a writer
  problem.
- A log line `sharded event drain skipped` names a collection whose shard could
  not be read. `_events` lag is the symptom; restore or repair that shard.
- No dedicated drain-lag metric exists yet; compare the newest event `_id` per
  `payload.coll` with the newest document write, and alert on delivery rows that
  stay `pending`/`retry` beyond the configured `max_attempts` window.

The health endpoint is public and cheap:

```bash
curl -s --unix-socket /run/nonodb/nonodb.sock http://localhost/healthz
```

Logs go to stderr and are controlled by `RUST_LOG`. The default format is
human-readable text. Set `NONODB_LOG_FORMAT=json` for one JSON object per line:

```bash
NONODB_LOG_FORMAT=json RUST_LOG=info ./nonodb-daemon 2>>/var/log/nonodb.log
```

JSON logs keep the standard `timestamp`, `level`, `target`, and `message`
fields. Completed `/v1/exec` requests also log `http.method`, `http.path`,
`http.status`, and `duration_ms`; `/healthz` and `/metrics` probes are omitted
to avoid noise.

## Capacity and memory

### Disk

The LMDB file is approximately the size of the document data plus indexes plus
free pages. Indexes, full-text/fuzzy, and vector structures add substantial overhead.
The file **does not shrink** after deletes. A compacting backup produces a
smaller copy; restoring it reduces the live file size.

For deployments that control the host filesystem, ZFS or Btrfs compression can
reduce physical disk usage transparently. See
[Volume compression](volume-compression.md).

#### Columnar raw-row migration

Setting a columnar collection's `raw_row_threshold_bytes` to `0` makes existing
adaptive raw rows migration staging; run compaction to rewrite them into
compact column buckets/segments. **Stop the daemon and use offline compaction
for production migrations**: take a backup, then run

```bash
nonodb-cli compact /var/lib/nonodb --db myapp --force
```

Online `compact_collection` writes through LMDB COW, so `data.mdb` may
temporarily grow, and its memory use depends on collection size and the
configured memory guard. The earlier 25,940-document `openailogs` measurement
peaked at ~1.175 GiB `RssAnon` against a ~1.232 GB guard on a pre-rc.8 build
without the allocator-trim watchdog. With the rc.8 memory fix and this branch,
the same migration measured peak `RssAnon` ~181.6 MiB (185,912 kB; 301 samples
at 100 ms), wall ~30.14 s, and no `resource_exhausted`. Larger collections or
tighter container memory limits can still exceed the guard; if online
compaction is unavoidable, monitor `RssAnon` and keep container/memory-guard
headroom. Offline compaction requires the daemon stopped, shrinks `data.mdb`,
reclaims retired segment files immediately, and does no serving work.

After restarting, verify the migration:

- `get_collection_columnar` shows `raw_bytes` and `raw_rows` of `0`;
- `nonodb-cli seg verify <data-dir> <collection>` passes;
- document counts, aggregate checksums, and per-ID contents match the
  pre-migration baseline.

#### Time-series compaction memory

Automatic time-series compaction writes a compacted copy next to the live file
(`data.mdb.compacting`). In a memory-cgrouped deployment an unconstrained copy
can get the daemon OOM-killed; the daemon isolates the copy in a short-lived
child process (`NONODB_TS_COMPACT_WORKER=1`, default) and paces the staged
file's page cache (`NONODB_COMPACT_CACHE_FLUSH_MS`). If the copy fails or is
killed, the original `data.mdb` remains live, the failure and retry time are
recorded in `.timeseries-compact-requested`, and retries back off up to
`NONODB_TS_COMPACT_MAX_ATTEMPTS`. Startup still proceeds on the original data;
the marker is retained for an operator. See [Time-series](timeseries.md#retention-and-compaction).

`map_size` must be larger than the database high-water mark. If writes fail when
the database grows, grow the map online with `nonodb-cli resize`, or stop the
daemon, raise `NONODB_MAP_SIZE`, and start it again. Neither procedure requires
restoring a backup. Shrinking the map reservation requires a restart, and the
file itself only shrinks through a compacting backup/restore. Do not run an
external `backup` or `inspect` process at the same time as an online resize;
retry administrative file commands after it completes.

`map_size` is **per environment**, not per collection. A sharded collection has
one environment per shard, so the risk is one shard filling before the others:
`map_info` reports `map_size`, `used_bytes` and `used_ratio` for every shard, and
lists a shard at or above `NONODB_MAP_HEADROOM_PERCENT` (default `80`) in
`warnings`. `resize_map` grows the root and every shard and persists the new
floor per collection; a shard already larger keeps its size, and the other
shards keep serving during the call. A write that still reaches a shard's map
fails with `storage_full` (HTTP `507`) naming the collection, shard and
`reason: map_full` instead of a generic `storage` error.

### Automatic shard growth

New ordinary collections start as columnar sharded catalogs with one shard. The
maintenance loop adds one shard when a shard reaches 70% of
`NONODB_AUTO_SHARD_TARGET_BYTES` (default 5.6 GiB of an 8 GiB target) and the
collection's total logical bytes are at least `NONODB_AUTO_SHARD_MIN_BYTES`
(default 1 GiB). It never adds more than one shard per check, waits
`NONODB_AUTO_SHARD_COOLDOWN_SECS` (default 3600) between grows of the same
collection, and stops permanently at `NONODB_AUTO_SHARD_MAX_COUNT`
(default 16). The map size is only the hard ceiling; the growth threshold is
always a percentage of `TARGET_BYTES`.

The daemon writes and reads the same durable reshard journal as
`nonodb-cli shard-add`. A failed grow is logged, counted, and retried with
exponential backoff; a restart resumes the journal before any new decision.
Writes to that collection get a retryable typed `catalog_busy` while in-flight
writers drain. Reads keep the old topology during the copy phase and return
`catalog_busy` during the short delete phase before the atomic publish; other
collections are unaffected.

Metrics (JSON and Prometheus):

- `auto_shard_grow_attempts_total` / `nonodb_auto_shard_grow_attempts_total`
- `auto_shard_grow_success_total` / `nonodb_auto_shard_grow_success_total`
- `auto_shard_grow_failures_total` / `nonodb_auto_shard_grow_failures_total`
- `auto_shard_grow_skipped_total` / `nonodb_auto_shard_grow_skipped_total`
- `auto_shard_grow_capped_total` / `nonodb_auto_shard_grow_capped_total`
- `auto_shard_grow_ns_total` / `nonodb_auto_shard_grow_ns_total`
- `auto_shard_resume_attempts_total` / `nonodb_auto_shard_resume_attempts_total`
- `auto_shard_resume_success_total` / `nonodb_auto_shard_resume_success_total`

Alert on `auto_shard_grow_failures_total` increasing, on
`auto_shard_grow_capped_total` increasing (the collection is at the shard cap
and needs manual capacity work), and on repeated `catalog_busy` from one
collection. Manual fallback when growth cannot proceed:
`nonodb-cli shard-add <data-root> <collection>` (daemon stopped),
`shard-resume`, or `shard-rollback`. Automatic growth does not rebalance
existing shard skew or move data between hosts.

### Named databases

Collections and the fixed metadata/history/TTL databases consume named LMDB
sub-databases. Secondary index and vector resources share a reusable slot pool:
dropping one returns its slot, and later resources reuse it. Text and fuzzy
indexes use segment sidecars and metadata instead of a slot. Every environment
is opened with `MAX_DBS=1024`, leaving 960 slots for index/vector resources.

The 1024 limit is **per environment**, and a sharded collection owns one
environment per shard. The effective slot budget is therefore
`1024 x shards` for one sharded collection, and it multiplies again by the
number of open databases. Slot exhaustion in one shard returns `storage_full`
with `reason: dbs_full` naming that collection and shard; it never panics or
silently drops an index. Resources from older releases may still hold legacy
named databases; a compacting backup/restore reclaims them.

### Memory

RSS reflects the pages touched by the process. Virtual size includes the
`map_size` reservation and is not a memory leak.

Representative measurements on the benchmark host (8 vCPU, 22.9 GiB RAM):

| State | RSS | PSS |
|---|---|---|
| 1,000 documents, 3 indexes, idle | ~5.1–5.4 MB | ~2.6–3.0 MB |
| 1M documents, 3 indexes, idle after restart | ~5.1 MB | ~2.9 MB |
| 1M documents, after a few reads | ~6.4 MB | ~4.0 MB |
| 1M documents, after a full scan + sort | ~278 MB | ~276 MB |
| 1M documents, peak during parallel index backfill | ~552 MB | — |
| 100k text/fuzzy documents | up to ~788 MB peak | — |
| 10,000 small documents (older test) | ~10 MB | — |

The large numbers are mostly mapped pages and page cache, not Rust heap. A
restart drops process RSS to a few MB; the OS may keep pages cached.

### Working-set guidance

- Keep hot indexed queries and small collections in memory naturally via page
  cache.
- Avoid unbounded full scans on large collections in latency-sensitive paths;
  use `find_cursor`/`aggregate_cursor` for large result sets. An unbounded
  `find` is capped by `NONODB_FIND_MAX_DOCS`, and explicit large reads are
  checked against `NONODB_MEMORY_LIMIT_MB`/the cgroup budget. A query over the
  hard budget returns `resource_exhausted` (HTTP 422) without taking down the
  daemon.
- Deep `skip` on a sorted full scan is intentionally single-threaded.
- Parallel full sorts are used only when `skip + limit <= 50,000`.
- Parallel index backfill uses up to 16 worker threads. Chunks are bounded by
  both document count and 4 MiB of raw document bytes, the worker queue is
  bounded, and unique checks read LMDB prefix ranges instead of keeping an
  in-memory key map. Peak memory is therefore bounded by the queue size, not by
  the collection size.
- Aggregation top-K bounds `$sort`+`$limit` memory, and a leading `$group`
  streams input, but group state is held in memory. The daemon rejects a group
  that grows past `NONODB_AGGREGATE_MAX_DOCS` groups or
  `NONODB_QUERY_MAX_BYTES` of estimated state with `resource_exhausted`
  (HTTP 422) instead of exhausting the process. Add a `$match` before `$group`,
  lower the limits, or pre-aggregate for constrained hosts.
- If `map_size` is much larger than needed, virtual size grows but RSS does not
  automatically do so.
- glibc keeps freed heap chunks in per-thread arenas. The daemon does not cap
  glibc arenas by default (low caps such as `M_ARENA_MAX=4` or `8` serialize
  allocations and caused 30-second request timeouts under 32 concurrent
  time-series `find` queries). Instead, the watchdog takes a synchronous RSS
  baseline at startup and calls `malloc_trim(0)` at most once per
  `NONODB_MEMORY_TRIM_MS` (default 1000 ms) when anonymous RSS is at/above the
  soft limit or at least 32 MiB above its baseline, then re-samples so the
  guard sees the returned pages. Attempts and successful trims are counted
  separately; repeated no-progress trims (no pages released or less than
  1 MiB returned) back off exponentially up to 60 s and re-baseline to the
  stabilized RSS so a legitimately steady heap is not walked every interval.
  The trim runs only on the watchdog thread, holds no database/cache locks, is
  a no-op on non-glibc platforms, and continues when `NONODB_MEMORY_DISABLE=1`
  (set `NONODB_MEMORY_TRIM_MS=0` to disable trimming as well). Operators who
  want to pin `mallopt` values can set
  `NONODB_MEMORY_ARENA_MAX`/`NONODB_MEMORY_MMAP_THRESHOLD`; startup logs a
  warning if a requested `mallopt` is unsupported or fails. Benchmark those
  knobs with the production workload before changing defaults.

## Timeouts and long operations

The daemon defaults to a 30-second timeout for normal requests and a separate
3600-second timeout for index, text-index, fuzzy-index, and vector-index builds.
The Python client uses at least 300 seconds for index DDL; pass `timeout=` to
override it, or use `wait=False` and `IndexBuild.wait()` for a non-blocking
start.

```bash
export NONODB_INDEX_TIMEOUT=7200   # daemon, index builds
export NONODB_TIMEOUT=7500         # normal Python client requests
```

Restart the daemon after changing timeout environment variables. Progress is
available through the `index_status` operation, the Python client's
`Collection.index_status()`/`IndexBuild.status()`, and the `index_builds` field
in `/metrics`. Entries include `processed`, `total`, `elapsed_ms`, and
`finished`. The build remains one LMDB write transaction, so it becomes visible
and durable only after completion; an interrupted build is rolled back and must
be restarted. A client-side timeout does not cancel a running build.

Creating a text, fuzzy, or vector index backfills synchronously and blocks writers while
the final write transaction is active. Schedule large index builds during
maintenance windows.

## Graceful shutdown

`SIGTERM` and `SIGINT` trigger a graceful drain:

1. listeners stop accepting new connections;
2. the Unix socket file is removed;
3. HTTP/1 connections stop keep-alive and finish in-flight requests;
4. the writer queue and the currently executing write transaction drain;
5. the process exits.

No new work is accepted once draining starts. An already accepted request is
allowed to finish and receive its response. The total wait is bounded by
`NONODB_DRAIN_TIMEOUT` (default 30 seconds); connections still active after the
timeout are aborted and this is logged.

`systemctl stop nonodb` sends `SIGTERM`, so normal service restarts and
deployments use this path. Do not use `SIGKILL` for routine restarts: LMDB
remains crash-safe, but in-flight clients may lose their responses.

## Crash recovery

After an unclean shutdown:

1. Start the daemon normally.
2. Check `/healthz` and logs.
3. Run a few counts and indexed queries.
4. If the database does not open, do not attempt to edit LMDB files manually.
   Restore the most recent verified backup.

LMDB is designed so that committed transactions survive and interrupted writes
do not corrupt the environment. The daemon clears stale reader slots on open.

A stale `lock.mdb` from a stopped process is normal. `restore` removes it;
normal daemon startup handles it. Do not copy `lock.mdb` into or out of
backups.

Interrupted time-series compaction is recovered automatically before LMDB is
opened: a valid `data.mdb` wins, otherwise a header-valid `data.mdb.before-compact`
or `data.mdb.compacting` is promoted only after opening its metadata. A missing
or truncated `data.mdb` with no verifiable backup/staged copy fails startup with
`refusing to open ... data.mdb is missing` instead of creating an empty
database — do not delete the marker or artifacts; preserve the directory and
restore a verified backup. A pending compaction marker with a valid database
never blocks startup; it retries on the backoff schedule recorded inside the
marker.

## Upgrades and reindexing

- Stop the daemon before replacing the binary.
- Keep a backup before upgrading.
- Reopen the data directory with the new binary and verify counts.
- If tokenization or search analysis changes between versions, drop and recreate
  text and fuzzy indexes. Old index entries use the old analyzer and will not
  match new normalization rules.
- Search index definitions are stored as unified `SearchIndexDef` entries
  under `search:<collection>:<kind>:<name>`. Data directories created by an
  older release that used per-field `text:`/`fuzzy:` definition keys must drop
  and recreate their text and fuzzy indexes; the old definitions are not read
  automatically.
- Text and fuzzy indexes created by releases with the legacy LMDB backend must
  be dropped and recreated as segment indexes. Current releases do not read the
  old LMDB postings/trigrams. New search definitions cover exactly one field.
- Segment text files must be format v3. Older v2 segments without phrase
  positions are rejected; drop and rebuild the text index.
- Sparse and partial indexes are stored as part of each index definition.
  Existing definitions without those options keep their previous behavior.
  To adopt `sparse` or `partialFilterExpression` for an existing index, drop it
  and create it again with the new options; `reindex` rebuilds the stored
  definition but cannot add or change options.
- Standard and columnar secondary indexes, and GeoJSON indexes on time-series
  collections, use format 6: each key ends with a compact tagged `_id` suffix
  (`0x00` + UTF-8 or `0x01` + 12 raw ObjectId bytes) and a length trailer,
  indexes without `include` store an empty value instead of duplicating the id,
  and numeric keys use a variable-length prefix-free decimal encoding. This
  reduces index size substantially (for example an ObjectId id block shrinks
  from 36 bytes to 13 bytes plus trailer, and typical numeric keys from 40
  bytes to 7-9 bytes). Non-geo time-series inner indexes instead store posting
  entries keyed by `[0x00, 0x00] ++ encoded value ++ 22-byte locator` with
  bitmap values; those posting keys do not use the compact id suffix or empty
  value. Indexes older than format 6 are ignored by the planner, unique
  validation, and maintenance; writes skip old-format definitions so their
  key/value layout is never mixed with format-6 entries. An explicit hint that
  names an old-format index returns an error (`uses an older format and must be
  reindexed`) instead of being silently ignored. Run `nonodb-cli reindex
  <collection>` for every collection with secondary indexes after upgrading;
  recreating an identical index definition with `create_indexes` also rebuilds
  it in format 6 on a single collection, and sharded `create_index`/
  `create_indexes` rebuilds it on every shard.
- Format 6 changed the internal index codecs exposed by `nonodb-core`: the
  public Rust helpers `append_index_id`, `decode_index_entry`, and
  `numeric::encode_ordered` signatures changed pre-1.0. External Rust callers
  must update to the new signatures, and on-disk indexes written by older
  releases still require `reindex` (or an identical `create_indexes` call) to
  be rebuilt.
- Plain indexes now index a missing field as `null`, matching MongoDB. Indexes
  built by earlier releases omitted those entries, so run
  `nonodb-cli reindex <collection>` for every collection with plain indexes
  after upgrading. Until reindexing, index-backed reads and unique enforcement
  can differ for documents with missing fields. If several documents already
  share a missing/`null` value under a plain unique index, reindexing fails
  with a duplicate-key error; resolve the duplicates first.
- Schema version is stored in metadata. There is currently no automatic
  migration framework; changes are handled by explicit commands and releases.

## Troubleshooting

| Symptom | Likely cause | Action |
|---|---|---|
| `connection` error in Python | Wrong socket path, daemon down, permissions | Check `NONODB_SOCK`, socket mode/group, daemon logs |
| `unauthorized` (401) | Token missing/wrong, or credential disabled | Check `NONODB_TOKEN`, `NONODB_AUTH_FILE`, and credential state |
| `forbidden` (403) | Principal lacks the required scope | Grant `read:`, `write:`, `admin:<coll>`, or `admin:db` |
| `rate_limited` (429) | Too many failed logins from this IP | Wait for `NONODB_AUTH_BLOCK_SECS`; tune lockout thresholds |
| `timeout` | Long scan exceeds 30 s, or index build exceeds 1 h | Raise `NONODB_REQUEST_TIMEOUT`, `NONODB_INDEX_TIMEOUT`, and client timeout |
| `document_too_large` (413) | Document > 1 MiB or request > 4 MiB | Split document/import; batch inserts |
| `wal_full` (507) | PITR WAL reached `NONODB_WAL_MAX_BYTES`/age | Check `nonodb_wal_*`, snapshot disk space, and PITR window; writes resume after retention |
| `quota_exceeded` (507) | A database quota is exhausted | `nonodb-cli --db <name> quota`; delete data or raise/clear the named limit |
| `duplicate_key` | Duplicate `_id` or unique-index conflict | Use a new id or update the existing document |
| `invalid_query` on search | Text/fuzzy/vector index missing | Create the index first |
| `MDB_DBS_FULL` | Named database limit reached | Reduce collections/indexes; recreate database with fewer names |
| Writes fail as data grows | `map_size` reached | `nonodb-cli resize 4GiB`, or raise `NONODB_MAP_SIZE` and restart |
| Socket not found after restart | Directory removed | Ensure `RuntimeDirectory=nonodb` or create the socket parent |
| High RSS after a scan | Mapped pages touched | Expected; restart lowers RSS, OS cache remains |
| Disk usage does not fall after delete | LMDB high-water mark | Compact via `nonodb-cli backup`, restore |
| Startup compaction repeatedly OOM-killed | Staged copy + dirty page cache exceed cgroup limit | Keep `NONODB_TS_COMPACT_WORKER=1`, lower `NONODB_COMPACT_CACHE_FLUSH_MS` or raise the cgroup memory limit; see [runbook](runbook.md#time-series-compaction-failures) |
| `refusing to open` ... `data.mdb is missing` | Interrupted compaction left only a marker/partial copy | Stop the daemon; inspect `data.mdb.before-compact`/`data.mdb.compacting`; restore verified backup; see [runbook](runbook.md#time-series-compaction-failures) |
| TLS handshake fails | Certificate/key mismatch or verification | Check PEM files, hostname, `verify` setting |
| mTLS client rejected | Missing client cert, untrusted chain, or fingerprint not registered | Check `NONODB_TLS_CLIENT_CA`, client cert/key, and `NONODB_AUTH_FILE` |
| Revoked client still gets data | Auth file reload has not completed | Wait about one second and retry; check auth reload logs |
| TCP listener refuses to start | No auth registry | Set `NONODB_AUTH_FILE` and create a principal/token |

## Write durability

Writes are always ACID-atomic inside LMDB. Atomicity is not configurable; the
optional durability modes control whether an acknowledged write has been forced
to disk.

| Mode | Request value | Effect |
|---|---|---|
| Durable | `full` (default) | `fsync` data and metadata after the writer commit |
| Relaxed | `relaxed` | `MDB_NOMETASYNC`: data flushed, metadata not forced every commit |
| Unsafe | `unsafe` | No forced sync; requires `NONODB_ALLOW_UNSAFE_WRITES=1` |

`relaxed` can lose the most recent commits after a power failure while keeping
the database consistent. `unsafe` can lose more recent writes and should only be
used for imports, caches, telemetry, or rebuildable data. `full` remains the
default for every normal insert/update/delete and for all background workers.

Group commit uses the strictest request in the batch: if any operation asks for
`full`, the whole batch is fsynced. Use the `sync` operation to force a
checkpoint after relaxed/unsafe bulk writes. The authorization registry and
vault key material are outside LMDB and are never affected by this setting.

## Security checklist

- Run the daemon as a dedicated unprivileged user.
- Keep the data directory private (`0750` or stricter).
- Restrict the socket directory and use a shared group for workers.
- Protect `NONODB_AUTH_FILE` (`0640`, not in the repository or database backup).
- Use per-principal scopes for applications; reserve `*:*` for administration.
- Configure failed-login lockout and monitor `auth_failures_total` and
  `auth_blocked_clients`.
- Use TCP only with the auth registry and TLS.
- Do not disable certificate verification in production.
- Back up regularly and test restores. Keep vault encryption keys in a separate
  secret manager, not next to the LMDB backup.
- Remember that vault encryption is applied inside the daemon; it protects data
  at rest, not plaintext in daemon memory. See [Vault collections](vault.md).
- Put the data directory on encrypted storage and keep volume, vault, and backup
  keys outside that volume. See [Encryption at rest](encryption-at-rest.md).
- Monitor `errors_total`, `queue_len`, and disk space.
- Keep the OS, Rust toolchain, and dependencies patched.
