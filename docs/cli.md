# Command-line interface

`nonodb-cli` is a small administrative client. On Linux and macOS, commands
that talk to the daemon use the Unix socket (`NONODB_SOCK`, default
`/run/nonodb.sock`) and, for TCP-backed setups, a bearer token
(`NONODB_TOKEN`). On Windows, daemon-facing commands use plaintext HTTP over TCP
(`NONODB_URL`, default `http://127.0.0.1:7878`). The CLI does not support TLS or
mTLS; use an official client for encrypted connections. File commands
(`backup`, `inspect`, `restore`) operate directly on an LMDB data directory on
every platform. The `auth` commands edit the auth registry file directly and do
not contact the daemon.

```bash
nonodb-cli <command> [arguments]
```

## Help and discoverability

`help` prints the command index. Per-command help lists every option, its
default where relevant, and one example; it works without a running daemon:

```bash
nonodb-cli help
nonodb-cli help create-collection
nonodb-cli create-collection --help
nonodb-cli help --search ttl
```

`help --search <term>` searches command names, aliases, options, examples,
summaries, and the Markdown documentation embedded in the binary. When nothing
matches it prints the documentation index and the repository URL.

`docs` lists the embedded documents and `docs <term>` searches their headings
and body text. The bundle contains `docs/**/*.md` and `README.md`; it does not
contain `CHANGELOG.md` or `articles/`, so release history does not grow the
binary. Search works offline and does not need a daemon:

```bash
nonodb-cli docs
nonodb-cli docs ttl
nonodb-cli docs resource_exhausted
nonodb-cli help --search aggregate
```

Results name the Markdown file and section, for example
`docs/operations.md → Working-set guidance`. The same public documentation is
available at <https://nonodb.com/docs/>.

Every daemon-facing command accepts `--db <name>` or `NONODB_DB=<name>` to select
a database. Without it, `default` is used. See
[Multiple databases](multi-database.md).

When several daemons run on one host, select one explicitly:

```bash
nonodb-cli instances
nonodb-cli --instance 11727 server
nonodb-cli --socket /tmp/nonodb.sock replication status
```

`--instance` accepts a PID or replication node id from the instance registry.
`--socket` sets the Unix socket directly. The registry is per-user and lives in
`$XDG_RUNTIME_DIR/nonodb/instances`, `$HOME/.nonodb/instances`, or the directory
named by `NONODB_INSTANCE_DIR`.

## databases

Manage databases in one daemon:

```bash
nonodb-cli databases list
nonodb-cli databases create app1
nonodb-cli --db app1 find orders '{}'
nonodb-cli databases drop app1
```

`list`, `create`, and `drop` call `list_databases`, `create_database`, and
`drop_database`. A non-default database cannot be dropped while another active
request is using it.

## gui

Starts the embedded local web console and opens the browser:

```bash
nonodb-cli gui
nonodb-cli gui --port 8788
nonodb-cli gui --no-open
nonodb-cli gui --host 0.0.0.0 --allow-remote
nonodb-cli gui --url http://127.0.0.1:7879
nonodb-cli gui --cluster primary=http://127.0.0.1:7879,replica=http://127.0.0.1:7880
```

`--url` makes the GUI proxy use daemon TCP with bearer-token authentication;
the Unix socket path is treated as trusted local admin.

`--cluster` enables the GUI **Cluster** tab and accepts a comma-separated list
of `name=url` nodes. The same list can be supplied through
`NONODB_GUI_CLUSTER`. Cluster probes use `NONODB_CLUSTER_TOKEN`, falling back to
`NONODB_TOKEN`. Cluster URLs currently must use `http://`; terminate TLS in a
local reverse proxy if the nodes require HTTPS.

The server listens on `127.0.0.1` by default. Non-loopback binds require
`--allow-remote` and should sit behind TLS/auth. It proxies `/v1/exec`, database-scoped
`/<database>/v1/exec`, `/v1/watch`, `/healthz`, `/v1/capabilities`, `/metrics`, and replication API
paths to the daemon. The React assets are embedded in the CLI binary. See
[GUI console](gui.md).

## ping

Check that the daemon is reachable and healthy:

```bash
NONODB_SOCK=/tmp/nonodb.sock nonodb-cli ping
```

```json
{"ok": true}
```

## capabilities

Print the daemon's public, versioned capability document. This is useful before
upgrading clients or migration tooling:

```bash
NONODB_SOCK=/tmp/nonodb.sock nonodb-cli capabilities
```

The output includes `schema_version`, `server_version`, feature flags for
search, aggregation, TTL, events, storage, and migration, plus documented
limits. No credentials, keys, or tenant data are included.

## server

Show the daemon's **actual listener addresses**, including the resolved port
when `NONODB_TCP` uses `:0`, the Unix socket path, TLS state, and the advertised
replication URL:

```bash
NONODB_SOCK=/tmp/nonodb.sock nonodb-cli server
```

```json
{
  "ok": true,
  "result": {
    "version": "0.38.0",
    "tcp": {
      "configured": "127.0.0.1:7902",
      "bound": "127.0.0.1:7902",
      "tls": false
    },
    "unix": "/tmp/nonodb.sock",
    "advertise_url": "http://10.0.0.10:7902"
  }
}
```

This is the reliable way to distinguish a process that works locally but is not
reachable from another host. `configured` is the environment value; `bound` is
what the kernel actually accepted.

## instances

List daemons that registered themselves in the per-user runtime registry:

```bash
nonodb-cli instances
nonodb-cli instances --json
nonodb-cli instances prune
```

Each row includes PID, node id, role, liveness, Unix socket, TCP listener,
advertised replication URL, and data directory. `prune` removes records whose
process has exited. Registry files are runtime metadata only; they are not
backups and never contain tokens.

Choose one instance for a command with either selector:

```bash
nonodb-cli --instance 11727 replication status
nonodb-cli --instance liveapisec-local replication status
nonodb-cli --socket /Users/me/nd-replica/run/nonodb.sock replication status
```

`--instance` and `--socket` are global options and can be placed before the
command.

## ready

Check readiness: the writer thread is running and LMDB can serve a read
transaction. Docker uses this command as its `HEALTHCHECK`.

```bash
NONODB_SOCK=/tmp/nonodb.sock nonodb-cli ready
```

```json
{"ok":true,"checks":{"writer":true,"storage":true,"storage_error":null}}
```

Exit status is non-zero when the daemon returns HTTP `503`.

## collections

List known collections:

```bash
nonodb-cli collections
```

## create-collection

Create a collection through the running daemon:

```bash
nonodb-cli create-collection orders --ttl 86400
nonodb-cli create-collection events \
  --bucket-max-docs 512 --bucket-max-bytes 524288 \
  --raw-row-threshold-bytes 32768 --compression balanced
nonodb-cli create-collection readings --profile timeseries \
  --time-field ts --meta-field device --granularity seconds \
  --compression balanced --expire-after 86400
```

New collections are columnar automatically; the storage type is not a CLI
option. `--profile` names feature profiles only: `vault` and `timeseries`.

A `vault` profile requires a policy: pass the policy JSON from
[Vault collections](vault.md) with `--encryption-policy <file.json>` or inline
with `--encryption '<json>'` (a bare `--profile vault` is refused by the
daemon):

```bash
cat > /tmp/users-policy.json <<'JSON'
{
  "tenant_field": "tenant_id",
  "fields": {
    "tenant_id": {"encrypted": false, "type": "string", "index": true},
    "email": {"encrypted": true, "type": "string", "search": "equality"}
  }
}
JSON
nonodb-cli create-collection users --profile vault \
  --encryption-policy /tmp/users-policy.json
```

`create-collection` does not need key material. Reads and writes to a `vault`
collection require the three vault headers over the native HTTP API; key
rotation is also an HTTP operation. The CLI can still create the collection and
inspect its policy through the API-backed commands.

A time-series profile requires `--time-field`; `--meta-field`, `--granularity`
(`seconds`/`minutes`/`hours`), `--compression` (`fast`/`balanced`/`max`), and
`--expire-after` are optional. For the columnar default, `--bucket-max-docs`,
`--bucket-max-bytes`, `--raw-row-threshold-bytes`, and `--compression` tune
buckets without selecting a storage type. `--raw-row-threshold-bytes` defaults
to `32768`; `0` disables the adaptive raw layout and compaction migrates
existing raw rows into compact buckets/segments.

`--profile standard` is retired: new collections are columnar. The flag is
still accepted so old scripts keep working — the CLI prints a note and sends no
storage profile — and `--profile columnar` is accepted the same way. Migrate
existing standard collections with
[`migrate-collection`](#migrate-collection-offline).

`create-collection` has no `--sharded` flag. Create a logical sharded
collection through the API (`create_collection` with `sharded`) or a client
helper; the offline lifecycle commands below then manage it.

## migrate-collection (offline)

Copy a legacy standard collection into a new one-shard sharded columnar
collection in the same database, with verification:

```bash
nonodb-cli migrate-collection /var/lib/nonodb orders
nonodb-cli migrate-collection /var/lib/nonodb orders orders_v2 --verify
nonodb-cli migrate-collection /var/lib/nonodb orders --drop-source --json
nonodb-cli migrate-collection /var/lib/nonodb orders --dry-run
```

`<data-dir>` is the instance root or one database directory; `--db <name>`
selects a database under the root. The daemon must be stopped — this is an
offline command. The target defaults to `<source>_columnar`, must not already
exist, and is never created partially: it is a sharded catalog with exactly one
columnar shard (the same default as `create_collection`), and a failed
migration removes its catalog registration and shard directory while leaving
the source untouched. `--verify` prints document count,
checksum, history ids, index counts and TTL/history settings from the copy that
already ran during migration. `--drop-source` deletes the standard source only
after the target is fully verified. Typed errors include
`migration_source_missing`, `migration_source_not_standard`,
`migration_target_exists`, and `migration_data_dir`; `--json` prints them as
`{"ok":false,"error":{"code":...,"message":...}}` and exits non-zero.
See [Migrating data](migration.md#standard-to-columnar-migration).

## Shard lifecycle (offline)

These commands work directly on a data root, not through the daemon. Stop the
daemon first: each takes the collection's catalog lock and fails with
`catalog ... is locked by another writer` while a daemon holds it
(`catalog-rollback` adds the `catalog_open` marker to that message).

| Command | What it does |
|---|---|
| `shard-repair <data-root> <collection>` | Compare `catalog.json` with the `shard-NNNN` directories, remove a stale `catalog.json.tmp`, clear `repair_required` and activate a stuck `building` state; refuse typed `missing_shard` / `failed_shard` / `extra_shard` instead of guessing |
| `shard-add <data-root> <collection>` | Add one shard and move only the documents that the new routing step assigns to it; a crash leaves a resumable journal |
| `shard-resume <data-root> <collection>` | Finish an interrupted `shard-add` or `shard-rollback` from its journal |
| `shard-rollback <data-root> <collection>` | Roll back the last completed or in-flight add, copying moved documents back before the catalog forgets the shard |
| `shard-restore <data-root> <collection> <shard> <backup-shard-dir>` | Restore exactly one shard from its own backup, re-verify its count and `_id` key-range checksum, and leave every other shard file untouched |
| `catalog-history <data-root> <collection>` | List retained catalog versions with shard count, routing epoch and SHA-256 |
| `catalog-rollback <data-root> <collection> [--version N]` | Republish a retained catalog version after verifying the checksum, definitions and shard directories; it writes no shard file |

`--json` prints the structured report for every command. Add/rollback changes
routing by copying documents; it never assumes a document may be dropped.

Per-shard snapshot, restore and replication use the `shard-replication` group
(`status`, `sync`, `resync`, `prune`, `promote`, `evidence`, `snapshot`,
`verify-snapshot`, `wal-archive`, `restore`, `restore-status`); see
[Sharded databases and PITR](pitr.md#sharded-databases) and
[Replication](replication.md#sharded-collections).

## get-collection-columnar / set-collection-columnar

Read and update columnar settings over the daemon socket:

```bash
nonodb-cli get-collection-columnar events
nonodb-cli set-collection-columnar events --compression max
nonodb-cli set-collection-columnar events --bucket-max-docs 1024
nonodb-cli set-collection-columnar events --raw-row-threshold-bytes 0
```

`--raw-row-threshold-bytes` (also `--raw_row_threshold_bytes`) accepts `0`
through `1048576`; `0` disables adaptive raw rows. `nonodb-cli inspect
<data-dir> <collection>` reports the columnar profile, row count, bucket
counts, id-map entries, bucket bytes, and adaptive raw bytes/rows (`KEY_RAW_DOC`
sidecars only, not raw staging buckets or open rows). For a sharded collection
it opens `catalog.json` read-only and prints the sum across every shard, so the
row count is the logical total and not the empty database environment. `nonodb-cli compact`
also works on a stopped database that contains columnar collections.

`set-collection-columnar` merges only the flags you pass. The new limits apply
to new writes; sealed buckets are re-encoded by compaction (`compact_collection`
online, `nonodb-cli compact` offline, or automatic maintenance). Lowering or
disabling `raw_row_threshold_bytes` makes existing raw rows migration staging,
so the next maintenance compaction migrates them into compact
buckets/segments. Offline `nonodb-cli compact` also compacts root columnar
collections with their current settings before the LMDB copy, in addition to
sharded collections.

## get-collection-timeseries / set-collection-timeseries

Read and update time-series settings over the daemon socket:

```bash
nonodb-cli get-collection-timeseries readings
nonodb-cli set-collection-timeseries readings --compression max --expire-after none
nonodb-cli set-collection-timeseries readings --granularity hours
```

`set-collection-timeseries` reads the current settings and merges only the
flags you pass, so structural fields are preserved. Changing `timeField`,
`metaField`, or `granularity` on a collection with rows is rejected by the
daemon.

## count

Count documents in a collection, optionally with a filter:

```bash
nonodb-cli count users
nonodb-cli count users '{"active": true}'
nonodb-cli count users '{"age": {"$gte": 18}}'
```

The filter argument is JSON. It defaults to `{}`.

## find

Query documents:

```bash
nonodb-cli find users
nonodb-cli find users '{"age": {"$gte": 18}}'
nonodb-cli find users '{}' --sort age:desc --limit 20
nonodb-cli find users '{"tenant":"acme"}' --sort created_at:desc --skip 40 --limit 20
```

The filter must come before options. Defaults: no filter, `limit=100`, `skip=0`.
The output is pretty-printed JSON.

## sql

Run a SQL statement through the daemon:

```bash
nonodb-cli sql "SELECT team, COUNT(*) AS n FROM users GROUP BY team"
nonodb-cli sql "SELECT name FROM users WHERE age >= $1" --param 18
nonodb-cli sql --file report.sql
```

`--param` is repeatable and accepts JSON values; unquoted values are treated as
strings. `--file` reads the statement from a file. The command prints the
`result` envelope and exits non-zero on an error.

Use `shell` for an interactive line-oriented SQL prompt:

```bash
nonodb-cli shell
nonodb> SELECT COUNT(*) AS n FROM users;
nonodb> .quit
```

Each line is one statement. Use `.quit`, `.exit`, `quit`, or `exit` to leave.

## quota

Show the selected database's storage usage and limits:

```bash
nonodb-cli --db app1 quota
```

Set one or more limits. Unnamed limits are preserved, and `unlimited` or `0`
clears a limit:

```bash
nonodb-cli --db app1 quota set --data 20GiB --index 5GiB --history 2GiB --sidecar 5GiB
nonodb-cli --db app1 quota set --data unlimited
nonodb-cli --db app1 quota reset
```

Sizes accept bytes or suffixes such as `512MiB` and `20GiB`. Once a hard limit
is reached, growing writes fail with `quota_exceeded`; deletes and drops remain
allowed. See [Per-database quotas](quotas.md).

## indexes

List secondary indexes for a collection:

```bash
nonodb-cli indexes users
```

The output includes the index name, fields, uniqueness, and `include` fields.
It lists secondary indexes; use `exec` with `list_text_indexes`,
`list_fuzzy_indexes`, or `list_vector_indexes` for search indexes.

There is no separate `create-index` subcommand. Create indexes through `exec`:

```bash
nonodb-cli exec '{"op":"create_index","coll":"users","field":"email","unique":true}'
nonodb-cli exec '{"op":"create_indexes","coll":"events","indexes":[{"fields":["tenant","created_at"]},{"field":"tags","sparse":true}]}'
nonodb-cli exec '{"op":"create_text_index","coll":"articles","field":"body"}'
nonodb-cli exec '{"op":"create_vector_index","coll":"articles","field":"embedding","dims":384,"metric":"cosine"}'
```

The same operations work on time-series collections. `sparse`, `partialFilterExpression`,
and per-field `directions` are available through `exec`/`create_indexes`.

## reindex

Rebuild all secondary, text, fuzzy, and vector indexes for a collection:

```bash
nonodb-cli reindex users
```

This is the one-click migration/repair path after an index-format upgrade. It
scans every document and blocks writes while the rebuild transaction runs. The
command prints the rebuilt index names for each index type.

## map

Show the LMDB address-space limit, high-water mark, and page size:

```bash
nonodb-cli map
nonodb-cli --db app1 map
```

```json
{
  "map_size": 1073741824,
  "used_bytes": 7340032,
  "free_bytes": 1066401792,
  "page_size": 4096,
  "environments": {"root": 1, "shards": 0, "total": 1},
  "totals": {
    "map_size": 1073741824,
    "used_bytes": 7340032,
    "free_bytes": 1066401792,
    "environments": 1
  }
}
```

For a sharded collection, `map` lists one entry per physical shard under
`collections[].shards`, with each shard's own `map_size`, `used_bytes`,
`free_bytes`, and used ratio. `totals` is the exact sum over the root
environment and every shard; the top-level `map_size`/`used_bytes` still
describe only the root. A shard above the headroom threshold is also named in
`warnings` with `action: "resize_map"` before a write fails.

## events

Show or configure automatic collection change events:

```bash
nonodb-cli events orders                  # show
nonodb-cli events orders on status total  # enable, only status/total updates
nonodb-cli events orders on               # enable for any field
nonodb-cli events orders off              # disable
nonodb-cli events tail                    # poll _events forever
nonodb-cli events tail --type orders.update --filter '{"payload.after.status":"paid"}'
nonodb-cli events tail --once             # print one batch and exit
```

Events are written to `_events` in the same transaction as the data change.
See [Outbox events](events.md).

## subscriptions

Persistent conditions over collection state. The daemon stores the rule and the
normal change events; an external subscription worker evaluates it:

```bash
nonodb-cli subscribe orders paid --filter '{"status":"paid"}' --lease 600
nonodb-cli subscribe orders many --count '{"filter":{"total":{"$gt":100}},"gt":100}'
nonodb-cli subscribe orders high_once --filter '{"total":{"$gt":100}}' --once
nonodb-cli subscribe orders changed --ops update --type custom.orders_changed
nonodb-cli subscription-ping orders paid 600
nonodb-cli subscriptions orders
nonodb-cli unsubscribe orders paid
```

By default every matching write emits. `--once` is optional and switches to
edge-triggered (`false -> true`). Persistent subscriptions have a client lease
(default 600 seconds); run `subscription-ping` before it expires. Run
`python3 -m nonodb_worker.subscriptions_worker` to evaluate rules and append
events to `_events` with type `subscription.<name>` unless `--type` is given. See
[Conditional subscriptions](subscriptions.md).

## streams

```bash
nonodb-cli streams list
nonodb-cli streams create _events --max-events 1000000 --max-age-ms 604800000
nonodb-cli streams groups [_events]
nonodb-cli streams dead _events order-sync
nonodb-cli streams retry _events order-sync 412901
nonodb-cli streams drop _events order-sync 412901
nonodb-cli streams reset _events order-sync earliest|latest|<seq>
nonodb-cli streams pause _events order-sync
nonodb-cli streams resume _events order-sync
nonodb-cli streams set _events order-sync max-attempts 3
nonodb-cli streams seek _events order-sync earliest|latest|<seq>
nonodb-cli streams prune _events [batch]
```

`streams groups` prints the committed offset, stream head, lag, in-flight
events, dead-lettered **events** (`DEAD_EV`), dead-lettered **ranges**
(`DEAD_RNG`), redeliveries, truncations, the attempt budget, and `paused` when the
group is not delivering.

`streams pause` stops claims and commits while keeping the leases, so
`streams resume` redelivers exactly the ranges that were in flight.
`streams set ... max-attempts` changes the budget for ranges claimed afterwards;
in-flight leases keep the budget they were claimed with. `streams seek` moves the
offset and discards leases and dead letters, and refuses to run on a live group —
pause it first (`stream_paused`). `streams create`
accepts `--max-events`, `--max-age-ms`, and `--min-seq-keep`;
`retention.max_bytes` is not enforced. Pruning only moves when a group commits,
so `streams prune` is a no-op while a consumer with no commits exists. See
[Streams](streams.md).

## history

Show or set per-collection revision history retention:

```bash
nonodb-cli history users       # show the current setting
nonodb-cli history users 50    # retain up to 50 revisions per document
nonodb-cli history users 0     # disable new history writes
```

History is configured per collection. There is no daemon-wide history switch.

## resize

Grow the LMDB map without restarting the daemon:

```bash
nonodb-cli resize 4GiB
nonodb-cli resize 4294967296
```

```json
{"old_size": 1073741824, "map_size": 4294967296, "shards": []}
```

For a sharded collection, `resize` grows every shard and reports each shard's
`old_size` and `map_size` under `shards[].shards`. A shard that refuses the
resize is reported by collection and shard number; the command never reports a
silent half-resize as success.

The size must be page-aligned and at least the current map size. The command
waits for active transactions; use a longer `NONODB_TIMEOUT` if a large write
is in progress. It only grows the map. To shrink the reservation, stop the
daemon, lower `NONODB_MAP_SIZE`, and restart; the file itself only shrinks via a
compacting backup/restore. Do not run `backup` or `inspect` concurrently with
an online resize.

## sync

Force an fsync of the selected database:

```bash
nonodb-cli --db app1 sync
```

```json
{"synced": true}
```

Use it after a bulk import written with `durability="relaxed"` or `"unsafe"`.
The operation requires database-admin scope and is separate from per-request
durability in the HTTP API.

## exec

Send an arbitrary `/v1/exec` request:

```bash
nonodb-cli exec '{"op":"create_text_index","coll":"articles","field":"body"}'
nonodb-cli exec '{"op":"search","coll":"articles","field":"body","query":"rust","limit":5}'
nonodb-cli exec '{"op":"write_batch","ops":[
  {"op":"insert","coll":"audit","doc":{"event":"login"}},
  {"op":"update","coll":"counters","filter":{"_id":"logins"},"update":{"$inc":{"n":1}}}
]}'
```

This is the escape hatch for operations not wrapped by a dedicated command. It
prints the full response envelope.

## backup-keygen

Generate an age X25519 identity and recipient for encrypted backups:

```bash
nonodb-cli backup-keygen /etc/nonodb/backup-identity.txt
```

The identity is written to the file with mode `0600`; the public
`age1...` recipient is printed to stdout. Store the identity outside the daemon
and set `NONODB_BACKUP_IDENTITY_FILE` when restoring an encrypted backup.

## branch

Create an offline, independent clone of a database. Stop the daemon first, or
branch from a snapshot:

```bash
nonodb-cli --db app1 branch app1-ci --data /var/lib/nonodb --verify
nonodb-cli branch app1-ci --from-snapshot /snapshots/app1/data-1767225600000.mdb \
  --data /var/lib/nonodb --json
```

The target is `<data>/<target>/`. Reflink/clonefile is used when the filesystem
supports it; otherwise the command falls back to a full copy and reports
`method: "copy"`. `--force` replaces an existing target only after the new clone
is complete, and `--verify` runs a deep check. Missing text/fuzzy/ANN sidecars are
rebuilt automatically, including for data-only snapshots. `--no-sidecars` skips
copying and rebuilding them; text/fuzzy/vector queries then fail until a daemon
restart with `NONODB_REBUILD_MISSING_SEARCH=1`. Auth and instance-wide files are
not copied. See
[Branching a database](branching.md).

## backup

Back up a whole data root in one command. A mixed root can contain both
single-store databases (`<root>/<database>/data.mdb`) and sharded collections
(`<root>/<name>/catalog.json` plus `shard-*` directories):

```bash
nonodb-cli backup /var/lib/nonodb "/var/backups/nonodb/$(date -u +%Y%m%dT%H%M%SZ)"
nonodb-cli backup /var/lib/nonodb /var/backups/nonodb/sharded.tar.zst \
  --compression zstd --encrypt /etc/nonodb/backup-recipient.txt
```

```text
single: app (3 collections, 9 documents)
sharded: lookup (catalog v1, 10 shards, 25 documents)
backup: 2 entries, 34 documents -> /var/backups/nonodb/.../manifest.json
```

- Every directory with `data.mdb` is copied with one consistent
  `Env::copy_to_file`; all collections inside that environment are included.
- Every directory with `catalog.json` copies the catalog, `CATALOG.lock`, every
  recorded shard with its own consistent copy, `seg/`, and `colproj-*.bin`
  sidecars. Search sidecars (`search/`, `vector-ann/`) are copied by default;
  use `--without-search-sidecars` to omit them.
- `manifest.json` is one tree: each entry has `kind` (`single`, `sharded`, or
  `database` for a database that owns nested sharded collections),
  per-environment and per-shard document counts, SHA-256 values, and a sharded
  entry also records `catalog_version` and its shard list.
- The archive report also records `shard_hashes`, the checksum of every
  archived shard file, so an encrypted restore can be compared against the
  copy that was actually taken without decrypting the manifest first.
- `--encrypt <recipient-file>` age-encrypts the one archive with a public
  `age1...` recipient (requires `--compression zstd`). The sidecar
  `OUT.report.json` records the public recipient in an `encryption` block and
  `key_inside_archive: false`; no private identity is ever written into the
  archive, its report, or the backup directory. A recipient file inside the
  data root or inside the archive destination is refused with
  `key_inside_source` / `key_inside_archive_dir`. `--encrypt` is refused
  without `--compression zstd`.
- `--compression zstd` writes one single-file archive plus `OUT.report.json`.
  `--max-bytes SIZE` and `--max-seconds N` add a budget: the archive is kept,
  the report gains a `budget` block, and a violated limit exits non-zero with
  `over_budget field=archive_size_bytes|total_wall_seconds actual=... limit=...`.
- `--db NAME`/`--collection NAME` filter both backup and restore. A filter that
  selects nothing fails with `no_entries_matched`; a partially copied root
  fails with `partial_backup entries_failed=... failed=kind/name,...`.
- Internal entries `lock.mdb` and `.node/` are skipped whole and named in
  `manifest.internal`; they are never copied partially.
- `CATALOG.lock` bytes are copied for layout fidelity, but the lock state is
  not restored.
- The source is opened read-only, so a backup can run while the daemon serves
  reads. Restore/compression of the whole-root image are separate goals.

If the argument is directly a single database directory containing `data.mdb`,
the legacy one-database backup format is still produced (`data.mdb` +
`manifest.json`). To inspect and verify a direct single-database backup:

```bash
nonodb-cli inspect ./backup
nonodb-cli verify-backup ./backup
```

## compact

The daemon compacts time-series databases online once they are idle and
automatically finalizes sharded columnar collections through its maintenance
worker; `compact` is the offline/manual path. `compact_collection` over
`/v1/exec` is the online collection-level operation. LMDB never shrinks
`data.mdb`; TTL expiry, time-series retention, bitmap-deleted deletes, and
dropped collections only free pages for reuse. Compact a stopped database in
place:

```bash
nonodb-cli compact /var/lib/nonodb/default
nonodb-cli compact /var/lib/nonodb --db analytics
nonodb-cli compact /var/lib/nonodb
```

The command opens each selected database read-only, copies it through LMDB's
compacting copy, fsyncs the result, and swaps it in. `data.mdb.before-compact`
keeps the previous file until the swap succeeds. Stop the daemon first — the
command refuses to run against a live environment. `nonodb-cli backup`
produces a compacted copy without replacing the source, which is safer on a
primary.

Without `--db`, a data root compacts **every** database directory it contains
(plus any top-level sharded collection directories), so a multi-database
instance is not silently reduced to `default`. Pass `--db <name>` to compact
only that database under the root. A failure on one database is reported as a
non-zero exit after the remaining entries are attempted.

A database directory that owns sharded collections compacts the environment and
then every `shard-NNNN` of each logical collection (including re-encoding raw
staging buckets, folding overlays, removing tombstones in fresh `.seg` files,
and reclaiming obsolete files immediately). Native time-series and field-vault
sharded collections are skipped with an explicit message while the remaining
targets continue; `compact` does not fail a mixed database because of them. You
can also pass one sharded columnar collection directory directly:

```bash
nonodb-cli compact /var/lib/nonodb/default
nonodb-cli compact /var/lib/nonodb/default/docs --force
```

Compaction is per shard and idempotent. A missing, failed or extra shard is
refused with a typed `missing_shard`/`failed_shard`/`extra_shard` error naming
the collection; the catalog version and document count are checked after the
pass and a mismatch is an error rather than a silent half-compaction.
`--force` is accepted for compatibility; compaction is idempotent. Offline
`compact` reclaims obsolete segment files after compacting each shard. Online
compaction leaves them for daemon maintenance, which reclaims unreferenced
files after `NONODB_COLUMNAR_SEGMENT_GC_GRACE_SECS` measured from the
compaction's retirement timestamp (stored in LMDB), not the file mtime;
unknown orphans fall back to mtime. `nonodb-cli seg gc` on a database directory
plus logical collection name also fans out over sharded shards for an immediate
stopped-daemon cleanup.

## export

Export one collection as a single `_id`-ordered stream without starting the
daemon:

```bash
nonodb-cli export /var/lib/nonodb/default users --format json --out users.json
nonodb-cli export /var/lib/nonodb users --format ndjson --out users.ndjson
nonodb-cli export /var/lib/nonodb/default docs --format csv --out docs.csv
nonodb-cli export /var/lib/nonodb/default docs --filter '{"v":{"$gt":10}}' --limit 100 --format ndjson
```

The data directory may be a database environment, a mixed root, or a sharded
collection directory. A sharded collection is read through the coordinator and
merged in `_id` order, so the output is one stream with no duplicates or
shard-grouped reordering. `--format json` writes one array, `ndjson` writes one
document per line, and `csv` writes a header plus one quoted row per document.
Without `--out` the stream goes to stdout.

## backup-all

Back up every database under an instance root:

```bash
nonodb-cli backup-all /var/lib/nonodb /var/backups/nonodb/instance
```

It writes `instance/manifest.json` plus `<database>/data.mdb`,
`<database>/manifest.json`, and search sidecars for each database. When a
database owns sharded collections (`<database>/<collection>/catalog.json`), the
entry also contains `catalog.json`, `CATALOG.lock`, every `shard-NNNN` directory,
and its sidecars; the instance manifest records the collection, its catalog
version, and the SHA-256 and document count of every shard. Each database copy
is consistent on its own, but the set is not atomic across databases. The auth
registry is not copied. Use `--without-search-sidecars` to omit sidecars.

## restore-all

Restore every database listed in an instance manifest:

```bash
nonodb-cli restore-all /var/backups/nonodb/instance /var/lib/nonodb --force --verify
nonodb-cli restore-all /var/backups/nonodb/instance /var/lib/nonodb --force --repair
```

Stop the daemon first. Existing database files require `--force`; databases not
listed in the manifest are left untouched. `--repair` validates every restored
sharded catalog and clears a stale `catalog.json.tmp` or interrupted restore
marker; a missing, failed or extra shard is refused with a typed error naming
the collection.

## verify

Deep-check a data directory without a manifest:

```bash
nonodb-cli --db app1 verify ./data
nonodb-cli --db app1 verify ./data --json
```

The command opens the database read-only and checks:

- the schema version and collection registry;
- every document's JSON and `_id` consistency;
- every secondary index entry against its document;
- text and fuzzy segment manifests, files, and openable readers;
- vector index entries against the stored document vectors;
- history and TTL entry counts.

A database root that owns nested sharded collections
(`ROOT/default/docs/catalog.json`) also verifies every shard, reports the
logical collection with its real summed row count, and adds a `sharded` section
with the catalog/lock SHA-256 and a per-shard `sha256` and row count. A missing
or failed shard makes `verify` exit non-zero instead of reporting zero rows.

Legacy secondary index formats are counted but not reconstructed exactly.

## verify-backup

Verify `manifest.json`, the SHA-256 checksum, and the full database:

```bash
nonodb-cli verify-backup ./backup
nonodb-cli verify-backup ./backup --json
```

The JSON form returns both the manifest and the verification report. A non-zero
exit status means the backup must not be used.

An age-encrypted archive (`age-encryption.org/v1` header) is refused with a
typed `encrypted_archive` error; decrypt and restore it with
`NONODB_BACKUP_IDENTITY_FILE` instead.

`verify-backup` accepts three manifest shapes:

- a single-database backup (`data.mdb` + `manifest.json`);
- a whole-root backup from `backup ROOT OUT` (`kind: nonodb-root-backup`),
  including every top-level sharded collection and every database-scoped
  nested shard;
- an instance backup from `backup-all ROOT OUT` (`kind:
  nonodb-instance-backup`), verified database by database.

For a sharded collection it checks the catalog and lock SHA-256 and every
shard's size and SHA-256 before the deep LMDB walk. A missing or corrupted shard
is refused with a typed `missing_artifact`, `size_mismatch`, or `hash_mismatch`
error that names the entry and shard, for example
`hash_mismatch entry=default shard=docs/shard-0007 path=...`.

```text
manifest: source=./data created_at_ms=... size=... sha256=...
verified: ./backup
schema: 1
collections: 2
documents: 1000
...
```

## restore drill

`scripts/restore_drill.py` automates the full backup → verify → restore →
query cycle. See [Backup and restore](backup.md#restore-drills).

## inspect

Print database and per-collection document counts without starting the daemon:

```bash
nonodb-cli inspect ./data              # default database
nonodb-cli --db app1 inspect ./data
nonodb-cli inspect ./data users
```

```text
data: ./data
collections: 2
  users: 1000
  settings: 12
```

`inspect` also walks a mixed root without a daemon: every
`<root>/<database>/data.mdb`, every database-scoped
`<root>/<database>/<collection>/catalog.json`, and every top-level
`<root>/<collection>/catalog.json`. It prints one row per collection, sums the
real logical row count across all shards, and ends with
`total: <N> docs across <entries> entries`. Add `--db` or pass the database
directory directly (for example `./data/app1`) to inspect only one environment.

If a collection is given, only that collection is printed. The command opens
the environment read-only with room for all named databases and discovers
nested catalogs on disk even if the daemon registry has not reconciled them
yet. The daemon should normally be stopped, or at least not writing, while
inspecting; LMDB still provides a consistent read snapshot.

## restore

Restore a backup into a data directory:

```bash
# Stop the daemon first.
systemctl stop nonodb

nonodb-cli restore ./backup ./data --force
nonodb-cli restore ./backup ./data --force --verify
```

```text
restore: ./backup/data.mdb -> ./data/default/data.mdb
verified: ./data/default
...
```

Rules and warnings:

- **Stop the daemon before restoring.** Replacing `data.mdb` under a running
  process is unsafe.
- `--force` is required when the destination `data.mdb` already exists.
- With a multi-database root, the default target is `default/data.mdb`; use
  `--db` to restore another database.
- The command removes a stale `lock.mdb` from the destination.
- The backup can be either a directory containing `data.mdb` or a direct path
  to a `data.mdb` file.
- If the backup directory has `manifest.json`, its size and SHA-256 are checked
  before copying.
- `--verify` deep-checks the restored directory after the copy.
- `--repair` validates every restored sharded catalog after the copy and clears
  a stale `catalog.json.tmp` or interrupted restore marker. A missing, failed or
  extra shard is refused with a typed error naming the collection.
- An age-encrypted whole-root archive is decrypted to a temporary file with the
  identity named by `NONODB_BACKUP_IDENTITY_FILE` and removed after the restore
  (success or failure). A missing variable or unreadable file is refused with
  `missing_identity`; an identity that does not open the archive is refused with
  `decrypt_failed kind=wrong_identity`. Neither refusal creates or changes the
  target root, so no partial sharded restore is left behind.
- Start the daemon after the restore and verify counts and indexes.

### Restore from a timestamped snapshot

If the daemon writes periodic snapshots, select the newest snapshot at or before
a recovery time and restore it:

```bash
nonodb-cli --db app1 restore --to 2026-01-01T12:00:00Z \
  /var/backups/nonodb/snapshots /var/lib/nonodb \
  --wal /var/lib/nonodb/app1/wal --force --verify
```

The first positional path is a snapshot root containing either
`<root>/<database>/data-<unix-ms>.mdb` or `data-<unix-ms>.mdb` directly. The
selected database comes from `--db`/`NONODB_DB`; the default is `default`.
`--to` also accepts Unix milliseconds or seconds (values below
`100000000000` are treated as seconds).

The command selects the newest snapshot at or before `--to`, then replays the
retained WAL up to that timestamp when a WAL is available. `--wal` defaults to
`<target-database>/wal` when restoring in place; pass it explicitly when
restoring into a new data root. If no WAL exists, the snapshot is restored and a
warning is printed. A timestamp with no snapshot at or before it fails, as does
a timestamp in the future or a target older than the retained WAL base. Without
`--to`, `restore` keeps its existing backup-directory behavior and does not
replay WAL.

PITR is opt-in with `NONODB_PITR_ENABLED=1`. See
[Point-in-time recovery](pitr.md) for configuration, limits, and alerts.

## auth

Manage the file-based principal registry. The default path is
`NONODB_AUTH_FILE`, or `/etc/nonodb/auth.json` on Unix (`auth.json` on Windows).
All commands validate the complete file and write it atomically.

Create a registry with an `admin` principal (`*:*`):

```bash
nonodb-cli auth init
```

It does not create a token. Create one next:

```bash
nonodb-cli auth token create admin
```

The printed token (`nodb_<kid>_<secret>`) is shown only once. The file stores
`kid` plus SHA-256 of the secret.

Principals and scopes:

```bash
nonodb-cli auth principal list
nonodb-cli auth principal add app read:orders,write:orders
nonodb-cli auth principal scopes app read:orders,write:orders,read:customers
```

Tokens:

```bash
nonodb-cli auth token list
nonodb-cli auth token create app [kid]
nonodb-cli auth token disable <kid>
nonodb-cli auth token enable <kid>
```

Certificates (SHA-256 of the DER-encoded leaf certificate, lowercase hex):

```bash
nonodb-cli auth cert list
nonodb-cli auth cert add <sha256> app
nonodb-cli auth cert disable <sha256>
nonodb-cli auth cert enable <sha256>
```

Validate the file without changing it:

```bash
nonodb-cli auth check
```

Use `auth init --force` only when you intentionally want to replace the whole
registry. The daemon reloads valid changes within about one second; an invalid
change is rejected and the daemon keeps the last known good configuration.

The same principals, tokens, and certificates can be managed with the
`/v1/auth` HTTP API or the GUI **Authorization** tab when the daemon has an
enabled `admin:db` credential. CLI commands keep working directly on the file
and are the recovery path.

See [Authentication and authorization](auth.md) for the file schema, scope
grammar, audit log, and mTLS setup.

## replication

Inspect the durable log and replica status for the selected database:

```bash
nonodb-cli replication status
nonodb-cli replication primary
nonodb-cli replication changes 0 100
```

Inspect replica acknowledgements:

```bash
nonodb-cli replication acks
```

Prune a known-acked range, refusing to pass the minimum replica ack:

```bash
nonodb-cli replication prune 1234 --require-acks
```

Pause, resume, or disconnect a replica without deleting data:

```bash
nonodb-cli replication pause
nonodb-cli replication resume
nonodb-cli replication disconnect
```

Remove a stale acknowledgement from the primary after a replica is disconnected (GUI: **Remove replica**):

```bash
nonodb-cli replication forget replica-prod
```

This deletes the ACK row and blocks further ACKs from that node id until a new
pairing code is redeemed. A still-running replica will receive
`403 replica_removed`; use `pause` or `disconnect` on that replica to stop it.

`pause` keeps the source and token; `resume` continues from the stored source.
`disconnect` removes both and leaves the node read-only. Promote it separately
with `replication promote <epoch>` if it should become standalone.

Change the pull source without restarting the daemon:

```bash
nonodb-cli replication source https://new-primary:7878 default,app1 1
```

Create a one-time 8-character code on the primary and enroll a new replica:

```bash
# primary
nonodb-cli replication add-replica replica-eu default
# alias: nonodb-cli replication pair replica-eu default

# new replica, after starting its daemon with NONODB_REPLICATION_ROLE=replica
nonodb-cli replication join https://primary.example.com:7878 K7M4-P9QX
```

Use the primary's daemon API URL, not the GUI proxy. The default API port is
`7878`; if `NONODB_TCP` uses another port, use that port (the GUI **Write URL**
field shows the effective value). The CLI prints the same URL when it creates a
pairing code.

`replication join` is a **local admin command**: the CLI talks to the local
replica daemon, and that daemon redeems the code against `<primary-api-url>`.
It does not connect directly to the primary URL. If you see:

```text
nonodb-cli: connect: No such file or directory (os error 2)
```

the local daemon socket is missing or `NONODB_SOCK` points at the wrong path.
Start the replica daemon first, or set `NONODB_SOCK` to its actual socket
(e.g. `/run/nonodb-replica.sock` or `/tmp/nonodb.sock`). On macOS/Linux the CLI
uses the Unix socket; `NONODB_URL` is the Windows TCP path and is ignored on
Unix. If the daemon runs in Docker, run the command inside the container with
the container's socket path.

On success the CLI prints a short confirmation instead of raw JSON:

```text
Connected to the cluster.
  node_id:   replica-eu
  source:    https://primary.example.com:7878
  databases: default,app1
  role:      replica
  pulling:   https://primary.example.com:7878
The primary GUI shows this replica after its first acknowledgement.
```

Set `NONODB_REPLICATION_ADVERTISE_URL` on the replica if the primary GUI should
automatically probe its metrics in the Cluster view.

The code can be omitted from `join`; the CLI prompts for it. List and revoke
pending codes with:

```bash
nonodb-cli replication pairings
nonodb-cli replication revoke K7M4-P9QX
```

The code is single-use, valid for 10 minutes, and only bootstraps a cluster
credential.

Manually switch roles with an expected epoch:

```bash
nonodb-cli replication promote 0
nonodb-cli replication promote 0 --force   # only when the old source is unreachable
nonodb-cli replication demote 1 replica
nonodb-cli replication demote 1 replica https://new-primary:7878
```

The optional successor URL is stored on the demoted node. Replicas pulling
from it switch their source automatically.

A stale epoch is rejected with `409`. The role is persisted in the hidden node
metadata collection `<NONODB_DATA>/.node`; it wins over
`NONODB_REPLICATION_ROLE` after the first start.

`NONODB_DB=app1` or `--db app1` selects another database. Status includes role,
read-only mode, source URL, bootstrap mode, applied sources, lag, promotion
readiness, and the last transport/apply error. Pruning is an administrative retention action; do not
prune sequences that replicas still need.

## Environment

| Variable | Default | Used by |
|---|---|---|
| `NONODB_SOCK` | `/run/nonodb.sock` | Daemon-facing commands on Linux/macOS |
| `NONODB_INSTANCE_DIR` | user runtime dir | Override the local instance registry directory |
| `NONODB_URL` | `http://127.0.0.1:7878` | Daemon-facing commands on Windows |
| `NONODB_TOKEN` | — | Bearer token for daemon-facing commands |
| `NONODB_AUTH_FILE` | `/etc/nonodb/auth.json` (Unix) | Registry used by `auth` commands |
| `NONODB_DB` | `default` | Database selected by daemon-facing commands |

`backup`, `inspect`, `restore`, and `auth` do not use the socket or token.
`auth` commands edit the local auth file directly.

## Typical procedures

### Online backup

```bash
TS=$(date -u +%Y%m%dT%H%M%SZ)
nonodb-cli backup-all /var/lib/nonodb /var/backups/nonodb/$TS
nonodb-cli inspect /var/backups/nonodb/$TS/default
```

For a single database, use `nonodb-cli --db app1 backup ...`.

### Restore after an incident

```bash
systemctl stop nonodb
nonodb-cli restore-all \
  /var/backups/nonodb/20261109T120000Z /var/lib/nonodb --force --verify
systemctl start nonodb
NONODB_SOCK=/run/nonodb/nonodb.sock nonodb-cli --db app1 count users
```

### Raw query for automation

```bash
nonodb-cli exec '{"op":"find","coll":"jobs","filter":{"state":"queued"},"limit":1}'
```

The CLI exits with a non-zero status when a daemon or file operation fails.
