# GUI console

`nonodb-cli` includes a local browser console. The React build is embedded in the
binary through `rust-embed`, so the GUI does not require Node.js at runtime.

```bash
nonodb-cli gui
```

The command starts a loopback HTTP server on `http://127.0.0.1:8787`, opens the
default browser, serves the embedded React application, and proxies API requests
to the daemon over the configured Unix socket or TCP endpoint.

```bash
nonodb-cli gui --port 8788
nonodb-cli gui --no-open
```

The server binds to `127.0.0.1` by default. To listen on another interface you
must pass both `--host` and `--allow-remote`:

```bash
nonodb-cli gui --host 0.0.0.0 --allow-remote
```

To enforce daemon bearer-token authentication, point the GUI proxy at the
daemon's TCP listener instead of the trusted Unix socket:

```bash
nonodb-cli gui --url http://127.0.0.1:7879
```

Unix sockets are treated as trusted local admin connections, so token auth is not
enforced on that path.

Exposing the GUI beyond loopback is only safe with TLS, authentication, and a
trusted reverse proxy or tunnel. The GUI itself does not terminate TLS.

## Cluster view

The **Cluster** tab shows every node passed to the GUI with `--cluster` or
`NONODB_GUI_CLUSTER` in one place:

```bash
nonodb-cli gui --cluster \
  primary=http://127.0.0.1:7879,\
  candidate1=http://127.0.0.1:7880,\
  follower1=http://127.0.0.1:7881
```

For each node it displays role, epoch, head sequence, replica lag, applied
transactions, transport/apply errors, source URL, write URL, disk usage, request
counts, and average commit time. The view refreshes automatically and marks
unreachable nodes as offline.

Use `NONODB_CLUSTER_TOKEN` when the cluster nodes require a different bearer
token than the GUI's own `NONODB_TOKEN`. Cluster probes currently require
`http://` URLs; use a local TLS-terminating proxy for HTTPS deployments.

See the [Replication and cluster guide](replication-cluster-guide.md) for the
full primary/replica setup, CLI, failover, and troubleshooting workflow.

## Screenshots

Overview with the database selector; the example below uses `perf1` with one
million documents:

![NonoDB GUI overview](assets/gui/overview.png)

Documents browser with keyset pagination, filters, sorting, and the document
editor:

![NonoDB GUI documents](assets/gui/documents-1m.png)

Index management, including the automatic index state and text/vector indexes:

![NonoDB GUI indexes](assets/gui/indexes-1m.png)

Search console for full-text/fuzzy/vector queries:

![NonoDB GUI search](assets/gui/search-1m.png)

Runtime metrics and time-series samples:

![NonoDB GUI metrics](assets/gui/metrics-1m.png)

Backup jobs, the required disclaimer, and the last destination path:

![NonoDB GUI backups](assets/gui/backups.png)

Backup job form with multi-database selection, backup type, destination,
compression, encryption, and excluded collections:

![NonoDB GUI backup form](assets/gui/backup-form.png)

Import wizard showing local/S3 discovery, compression/encryption/partial
status, and `backup-info.txt` availability:

![NonoDB GUI import](assets/gui/import.png)

Import plan with target database, selected backup, and the generated
`backup-info.txt` details:

![NonoDB GUI import plan](assets/gui/import-plan.png)

Replication tab with node status, glossary, transport health, source settings,
role controls, acknowledgements, and applied sources (the Add replica pairing
panel is shown when connected to a primary):

![NonoDB GUI replication](assets/gui/replication.png)

Add replica panel. The command uses this node's **Write URL** (here
`http://127.0.0.1:7902`), not the GUI proxy port:

![Add replica panel](assets/gui/replication-add-replica.png)

One-time pairing code and the generated join command. The code is redacted in
the documentation; the real code is shown only in the GUI and expires after
10 minutes:

![Pairing code and join command](assets/gui/replication-pairing.png)

Cluster tab showing every configured node at once: a primary and two live
replicas, all online and caught up:

![NonoDB GUI cluster](assets/gui/cluster.png)

A short walkthrough of switching databases and opening collections:

[Download the GUI walkthrough video (MP4, 16 s)](assets/gui/demo.mp4)

## Connection

The GUI uses the same database credential as the CLI and API: a NonoDB bearer
token. There is no separate GUI account.

- Local GUI connects without a token when daemon authorization is disabled.
- If the GUI process has `NONODB_TOKEN`, the local GUI session endpoint fills
  the token automatically.
- Otherwise enter the token in the single **Database token** field.
- Vault tenant, key id, key, endpoint, database, and saved profiles are under
  **Advanced**.
- The sidebar database selector switches between databases in the same daemon.
  Requests are routed as `/<database>/v1/exec` and `/<database>/v1/watch`.
- The **Database** tab lists databases, creates new ones, and drops non-default
  databases after typing the exact name to confirm. The selector refreshes after
  each change. Dropping the current database switches the GUI back to `default`.
  These operations require an instance administrator scope; a `forbidden`
  response is shown in the page and does not change the selector.
- The collection list stays visible in the sidebar on every tab. **Dashboard**
  shows the selected database overview and metrics; choosing a collection opens
  its document view.
- The database icon next to the selector opens the **Storage** view with total
  database usage and a per-collection table: records, data, indexes, history,
  TTL, total estimated size, and rolling one-minute traffic. Click a collection
  row to open that collection's **Metrics** tab.

Credentials are kept in browser `sessionStorage` for the active session. Saved
connection profiles use browser `localStorage`; do not save production tokens on
a shared machine. Use **Disconnect** to close the active connection tab.

### Connection tabs

The bar above the console keeps one tab per daemon connection:

- **+** opens the connect screen for another endpoint without closing the
  current session.
- Each tab stores its own endpoint, database, token, vault fields, and saved
  database selection in `sessionStorage`.
- Clicking a tab switches the console to that connection. The console is
  remounted for the selected tab, so collections, filters, search results, and
  in-flight editor state never leak between daemons.
- The status dot shows `online`, `offline`, or `checking`. An offline tab offers
  the reconnect screen instead of sending requests with another tab's
  credentials.
- Saved collection views and Playground history are namespaced by endpoint and
  database, so two tenants or daemons with the same collection name do not share
  local UI state.
- Closing a tab removes its stored session. Closing the last tab returns to the
  connect screen.

Session tabs are restored after a page reload; the GUI validates each endpoint
again at startup. Tokens are still scoped to the tab and are never copied from
one daemon to another unless the endpoint is the same origin and the CLI injected
a session token.

Tabs can point at different endpoints. The browser must be able to reach those
endpoints directly. If they use different origins, expose them through one
reverse proxy with distinct path prefixes, or configure CORS at the proxy; the
GUI does not bypass browser cross-origin rules. Use TLS for non-loopback
endpoints.

### Accessibility and keyboard navigation

The console uses native buttons, links, labels, and form controls. Dialogs have
an accessible name, trap focus while open, restore focus on close, and close with
`Esc`. The sidebar is a labelled landmark, the active view uses
`aria-current="page"`, and errors and notices are live regions.

Keyboard shortcuts:

| Key | Action |
|---|---|
| `Tab` / `Shift+Tab` | Move through interactive controls |
| `Ctrl+K` / `Cmd+K` | Open or close the command palette |
| `ArrowDown` in the palette | Move from the search field to the first result |
| `ArrowLeft` / `ArrowRight` | Move between tabs in a tab list |
| `Home` / `End` | Jump to the first or last tab in a tab list |
| `Enter` / `Space` | Activate a focused button or clickable table row |
| `Esc` | Close the active dialog or palette |

The first `Tab` from the page start reveals **Skip to main content**, which moves
focus directly to the console. Focus-visible outlines are shown on buttons,
links, inputs, tabs, and clickable rows. `prefers-reduced-motion` disables
non-essential transitions.

Accessibility checklist for GUI changes:

- Every icon-only control has an `aria-label` or visible text.
- Every input has an associated `<label>` or `aria-label`.
- Tabs use `role="tablist"`, `role="tab"`, `aria-selected`, roving `tabIndex`,
  and arrow-key navigation.
- Dialogs use `role="dialog"`, `aria-modal`, `aria-labelledby`, and the shared
  `Modal` component's focus handling.
- Errors use `role="alert"`; transient notices use `role="status"`.
- New interactive table rows respond to `Enter` and `Space`.
- The layout remains usable at 200% zoom and with keyboard only.
- The embedded GUI test checks the shipped assets for these landmarks,
  focus-visible styles, and reduced-motion rules.

## Features

### Databases

The **Database** tab manages the databases served by the connected daemon:

- list every visible database and mark the current one;
- create a database by name; the selector refreshes and opens the new database;
- drop a non-default database with a confirmation dialog. The drop button stays
  disabled until the exact database name is typed;
- `default` cannot be dropped, and dropping the current database switches the
  GUI back to `default`.

Create and drop use the daemon's `create_database` and `drop_database`
operations. They require an instance administrator scope (`admin:db` or `*:*`),
not a per-database administrator scope. Forbidden requests are reported in the
GUI and leave the database list unchanged. Dropping permanently removes
collections, indexes, history, TTL metadata, and event configuration; export or
back up the database first if a copy is needed. See
[Multiple databases](multi-database.md#management-api).

### Documents

- browse with MongoDB-style JSON filters, sorting, pagination, limit, and
  optional projection;
- visual filter builder with nested AND/OR groups, operators, value types, and a
  live JSON preview;
- field autocomplete in the filter editor, document editor, sort, index, and
  search inputs;
- CodeMirror JSON editor with syntax highlighting, folding, validation, format,
  copy, insert, edit, and delete;
- multi-document selection with bulk delete and bulk field update;
- document history viewer with previous-revision comparison and restore;
- import/export as JSON, NDJSON, or CSV, with optional upsert on import;
- saved per-collection views for filter, sort, projection, and limit;
- **New collection** has no storage profile selector: every new collection is
  columnar automatically. The feature selector offers a plain standard
  collection, `vault` (encrypted fields), or `timeseries`; for time-series,
  `timeField` is required and `metaField`, granularity, compression, and
  `expireAfterSeconds` are optional. Existing standard collections open and
  behave exactly as before.
- **Collection settings** reads `get_collection_columnar` for columnar
  collections and displays the active bucket limits, compression, row/bucket
  counts, id-map entries, and bucket bytes. Saving updates the settings through
  `set_collection_columnar`; TTL and history remain editable on the same panel.
- credential-free JSON export and import of saved views.

### Saved views

A saved view stores the filter, sort field and direction, limit, and projection
for one collection. Views are scoped to the endpoint and database, so the same
collection name on two daemons does not share local view definitions.

**Export views** downloads a `nonodb-views-<collection>.json` file with this
shape:

```json
{
  "format": "nonodb.saved-views",
  "version": 1,
  "collection": "orders",
  "views": [
    {
      "name": "Active",
      "filter": "{\"status\":\"active\"}",
      "sortField": "created_at",
      "sortDir": "desc",
      "limit": 25,
      "projection": "{\"name\":1}"
    }
  ]
}
```

The file contains only view definitions and the collection name. It never
includes the endpoint, database token, TLS material, vault keys, saved
connection profiles, or document bodies. Treat it as shareable but review
filters before posting publicly.

**Import views** accepts the same format. Each imported view replaces an
existing view with the same name; other views are preserved. Unknown fields and
credential-like fields are ignored, never stored, and omitted from later
exports. Invalid JSON, unknown formats or versions, empty names, invalid sort
directions, and limits outside `0..10000` are rejected as a whole, with an error
shown above the collection. Nothing is written until the entire file validates.

### Indexes

- secondary and compound indexes;
- unique, include, and geo options;
- text/BM25 indexes (one field per index);
- fuzzy indexes (one field per index);
- vector indexes with dimensions and metric (one field per index);
- index listing and removal for every supported type;
- **Reindex all**, which rebuilds every index on the selected collection in one
  write transaction. The GUI asks for confirmation because the rebuild scans
  the whole collection and blocks writers while it runs.

### Eventing

The sidebar has one **Eventing** area for all change-data features:

- **Overview** — webhook rules, subscriptions, enabled event sources, delivery
  health, and per-collection links to **Changes**;
- **Rules** — webhook rule management and a global subscription list/editor;
- **Deliveries** — filter by `pending`, `retry`, `delivered`, or `dead`, inspect
  HTTP errors, and retry a delivery manually;
- **Live watch** — connection-scoped live events for a selected collection;
- **Outbox** — open the raw `_events` collection for inspection and replay.

Webhook rules support event filters, `count`/`sum`/`avg` thresholds, `once`,
cooldown, HMAC secret environment variable, request timeout, custom headers, and
max attempts. Filters and aggregates are evaluated by the daemon worker, never
in the writer. See [Asynchronous webhooks](webhooks.md).

### Streams

The **Streams** tab is the console for server-side offsets and consumer groups.
It polls, so the numbers move without a reload.

**Refreshing.** Pick `off`, `2 s`, `5 s` or `15 s` in the header, or use **Pause
polling** to freeze the view without losing it. Rows whose committed offset, lag,
in-flight count, dead letters or paused flag changed since the last poll are
highlighted for a moment; the header shows when the data was last refreshed and
whether polling is paused.

**Overview.** Totals for lag, in-flight events, dead letters, paused groups, and
how many groups are `warn`/`critical`. The **Stream** selector narrows every panel
below to one stream, and **Search** filters rows by stream, collection or group.

**Consumer groups** — one row per group: committed offset, stream head, lag,
in-flight, dead letters in both units (`ev / rng`), redeliveries, attempt budget,
and the health state as a badge (hover it for the findings). Clicking a row opens
the group panel below. Per row: **Pause**/**Resume**, **Snippet** (copies a working
claim/commit loop for that group), and **Open range**, which jumps to the
collection's documents view filtered to `_seq >= committed+1 <= head`.

**Group panel** — findings with severities, last-commit age, lag and redelivery
rates, and the leases table: member, range, status, attempts, and expiry
(`12s left` / `expired 40s ago`) for every range the group currently holds. From
here: change **Max attempts** for future claims, **Seek** (the group must be
paused), **Reset earliest**/**latest**, and **Delete group**.

**Trends** — lag, in-flight, dead and redeliveries per group as sparklines over
the last 120 polls of this tab. The history is kept in the browser; the server
stores none, so a reload starts a new series.

**Group health** — one card per group with the state, numbers, rates and findings,
plus **Pause**/**Resume**, **Seek earliest** (enabled only while paused), **Retry
dead** for that group, and **Open range**. A group that fell behind retention shows
as `critical` with `truncated_below_committed`.

**Streams** — stream name, collection, head offset, group count and retention.
**Edit retention** replaces the stored limits with the form prefilled from the
current values, **Prune now** runs one retention pass, and **Delete stream**
removes the definition, its groups and offsets while leaving the documents in the
collection. All three ask for confirmation.

**Dead letters** — pick a stream and optionally a group, sort by range or by
attempts, page through the backlog (`total` is the full count), retry or drop one,
**Retry all shown**/**Drop all shown**, and export the page as JSON or CSV.

**Event preview** — read one document by `_seq`, step with **← Previous**/ **Next →**,
and **Copy curl** to reproduce the request in a shell. This is how you inspect what
a paused group would deliver next.

**Server counters** — the `stream_*` and `sync_*` counters from `/metrics`,
refreshed with the console. If the principal lacks the metrics scope, the panel
says so instead of failing the page.

**Define a stream** and **Create a group** forms complete the tab, including
`max_events`, `max_age_ms`, `min_seq_keep`, start position, and `max_attempts`.

A group that stops committing pins retention, so lag is also a disk-growth
signal. See [Streams](streams.md) for the semantics and
[`scripts/streams_console_test.py`](../scripts/streams_console_test.py) for the
smoke test that drives the same operations this tab issues.

### Graph

The **Graph** tab configures a graph on a node collection and explores it:

- choose the edge collection and the from/to/label/weight fields;
- configure, update, drop, or reindex adjacency;
- start from one or more node ids, choose direction, labels, depth, BFS/DFS,
  and whether to include full edge documents;
- expand tree nodes lazily one level at a time, with cycle and missing-node
  markers.

See [Graph traversal](graph.md).

### Changes

Each collection has a **Changes** tab:

- enable or disable automatic insert/update/delete events in the transactional
  outbox;
- persistent conditional subscription management;
- create with filter, count condition, operation selection, `once`, and lease;
- renew and delete subscriptions;
- connection-scoped live event viewer using `mode:"live"`;
- live events are pushed directly over the stream and are not stored in
  `_events`.

### Search

- text/BM25;
- fuzzy;
- vector search;
- filter, field, limit, and result viewer.

Text, fuzzy, and vector search require the corresponding index on the field.

### Aggregation

- JSON aggregation pipeline editor;
- runs `$match`, `$group`, `$sort`, `$project`, `$limit`, `$skip`, `$unwind`,
  and other supported stages;
- result viewer and JSON export.

### Schema

- inferred field paths from up to 500 sampled documents;
- detected value types and coverage percentage;
- click a field path to add an `$exists` filter.

### Playground (SQL + JSON)

The **Playground** tab combines two ways to explore the current database:

- **SQL** mode runs one `SELECT`, `INSERT`, `UPDATE`, or `DELETE` statement
  against one collection, with a JSON parameter array and `EXPLAIN`;
- **JSON** mode sends any single `/v1/exec` request: `find`, `aggregate`,
  `search_all`, `insert`, `sql`, index operations, and so on;
- one-click templates for find, aggregation, unified search, SQL, and insert,
  using the selected collection;
- a JSON formatter and a validated `op` field before sending;
- result tables for array-shaped replies, with collapsible raw JSON;
- JSON and CSV export, plus separate SQL/JSON query history in browser
  localStorage.

The JSON mode is the quickest way to prototype a query before moving it into an
application. It uses the same filters, indexes, TTL, auth, and search paths as
the native clients; there is no separate playground backend.

### Network

The **Network** tab is the only place for listener and host-firewall management:

- **Listeners** — actual TCP bind, configured `NONODB_TCP`, Unix socket, TLS
  state, and advertised replication URL;
- **Host firewall** — allowed IPv4/IPv6 addresses/CIDRs, NonoDB TCP ports,
  generated nftables rules, apply/disable controls, and current managed table.

The firewall panel edits only a dedicated `inet nonodb_firewall` table. It does
not modify SSH or general host policy. Applying requires
`NONODB_FIREWALL_MANAGE=1` on the daemon; without it the GUI only previews
rules. If the daemon runs as a non-root service, use `NONODB_FIREWALL_SUDO=1`
with passwordless sudo for `nft`.

Always check that the TCP bind is `0.0.0.0` or a LAN address before adding a
remote replica. A `127.0.0.1` bind cannot be reached from another host.

### Metrics

Metrics for the selected database are shown on the **Dashboard**, not in
Database settings.

- database-wide counters, queue, commit, batch, and TTL signals;
- data-disk utilization and snapshot age;
- graphical bars and time-series samples with optional 5-second auto-refresh;
- raw metrics JSON.

Per-collection request/read/write/cache/error counters and latency live in the
selected collection's **Metrics** tab, not on the dashboard.

### Database

- LMDB map size, used/free bytes, and page size;
- online map resize;
- database-wide JSON import/export;
- command helper for backup, restore, and verification CLI operations;
- a note explaining that each database is a separate LMDB environment and the selector switches between them;
- The database icon opens the **Storage** view with per-collection record counts, space usage, and last-minute traffic for the selected database.

### Backups

- create, edit, delete, and manually run backup jobs;
- **Save & run now** next to **Create job** to save and immediately test a job;
- multi-select database list for backing up several databases in one job;
- multi-select excluded collections, applied to every selected database copy;
- a required backup disclaimer acknowledgment before creating or running jobs;
- **Backup type** first (full native copy or restic incremental/deduplicated),
  then **Where** (local filesystem or S3/Cloudflare R2);
- **Compression** option for native jobs: none or gzip, applied before optional
  age encryption; restic compresses automatically;
- local paths default to `<NONODB_DATA>/backups` and
  `<NONODB_DATA>/restic-repo`, so the daemon can write them without root;
- optional age encryption for native destinations, or restic-managed
  encryption and deduplication;
- search sidecars are included by default and encrypted when age is enabled;
- one-time age key or restic password generation; private key material is never
  displayed or editable in the GUI;
- interval schedule in minutes, retention count, and deep verification;
- last/next run, size, duration, last destination path, and errors;
- automatic refresh while a backup is running and a completion notice with the
  destination path;
- credentials are read from configured environment-variable names and never
  stored in the GUI.

#### Backup workflow

1. Open **Backups** and accept the disclaimer.
2. Select one or more databases.
3. Choose **Backup type**: full native copy or restic incremental/deduplicated.
4. Choose **Where**: local filesystem or S3/Cloudflare R2.
5. For native jobs choose **Compression** and optional age encryption.
6. Optionally exclude collections; exclusions apply to every selected database.
7. Click **Create job** to schedule it, or **Save & run now** to test it
   immediately.
8. After a run, inspect the badge, size, and **Destination** path.

The local destination and key directory default inside `NONODB_DATA`, so the
daemon can write them without root. In Docker, mount every local destination and
`NONODB_BACKUP_KEY_DIR` as persistent volumes.

### Import

- browse local folders under `NONODB_IMPORT_ROOTS` or an S3/R2 prefix;
- see database, timestamp, size, gzip, age, job, and partial-exclusion status;
- read the generated `backup-info.txt` when available;
- import as a new database with checksum, decryption, decompression, and deep
  LMDB verification;
- verify and restore one non-default database in place with typed confirmation
  and an automatic safety snapshot;
- existing databases are never overwritten by import.

#### Import workflow

1. Open **Import**.
2. Choose **Local folder** or **S3 / Cloudflare R2**.
3. For local imports, use a path under `NONODB_IMPORT_ROOTS` (default
   `<NONODB_DATA>/backups`). In Docker this is a container path and must be
   mounted.
4. Click **Browse backups**.
5. Select the database backup. Check compression, encryption, partial scope, and
   `backup-info.txt`.
6. Enter a new target database name.
7. Click **Verify & import as new database**.

The importer verifies the checksum, decrypts age with
`NONODB_BACKUP_IDENTITY_FILE` when needed, decompresses gzip, verifies the LMDB
database, and refuses to overwrite an existing database.

#### Restore in place

Use **Restore in place** below the import plan to replace an existing
non-default database from the selected backup:

1. Enter the target database name.
2. Click **Verify for restore**. Preflight verifies the manifest, checksum,
   decryption/decompression, and LMDB contents without changing live data.
3. Read the verified backup details, then type the exact
   `RESTORE <database>` phrase.
4. Click **Restore &lt;database&gt; in place**. The button stays disabled until the
   phrase matches.
5. Keep the shown safety snapshot path until the application checks pass. The
   same panel shows the rollback instruction.

The default database is restored with the offline CLI. An active request may
return `database_busy`; close clients and retry.


### Replication

The Replication tab exposes:

- **Add replica**: a one-time 8-character pairing code, join command, and
  pending-code revocation. On the new node set `NONODB_REPLICATION_ROLE=replica`,
  start it, then run `nonodb-cli replication join <primary-api-url> <code>`;
- node role badge and origin;
- durable log capture status;
- head sequence;
- applied source sequences and lag on replicas;
- current `write_url` for client/load-balancer routing;
- transport source, bootstrap mode, poll interval, paused state, last success,
  and last transport/apply error;
- **Pause replication** / **Resume replication** and **Disconnect from source**
  controls on a replica or standby;
- editable source settings saved to the hidden node metadata collection;
- pause/resume and disconnect controls that do not delete local data;
- manual promote/demote with expected epoch, successor URL, and confirmation;
- replica connections with fresh/stale acknowledgements, a **connected** badge,
  the minimum safe sequence, and a **Forget** action for stale rows; the panel
  refreshes every 3 seconds;
- recent replication transactions with grouped collection/op/id changes.

#### Pause and disconnect

On a replica or standby, **Replication → Replication control** provides:

- **Pause replication** — stops pulling and applying new transactions while
  keeping the source and token for resume;
- **Resume replication** — restarts the pull loop immediately;
- **Disconnect from source** — removes the source and token, stops pulling, and
  leaves the node read-only. Local collections and history are not deleted.
  Use **Promote to primary** separately if the node should become standalone.

Reconnecting after a disconnect requires a new pairing code or a manually
configured source. The primary's `Replica connections` entry becomes stale
until the replica reconnects.

#### Cluster discovery and replica URLs

A replica can advertise its own API URL in every acknowledgement:

```env
NONODB_REPLICATION_ADVERTISE_URL=http://10.0.0.50:7912
```

When set, the primary stores the URL with the ACK. The GUI asks the primary for
the current replica roster and automatically probes advertised `http://` URLs,
so a dynamically joined replica can get a full Cluster card without being
listed in `--cluster` at GUI startup.

If the replica has no advertise URL, or the URL is not reachable from the GUI
host, it still appears under **Replication → Replica connections** and under
**Cluster → Dynamic replica connections** with node id, sequence, and ACK age,
but without metrics or disk details.

#### Add a replica from the GUI

The **Add replica** panel creates a one-time code and shows the exact join
command for this primary. Use the URL shown under **Write URL** — for example
`http://127.0.0.1:7902` in a local demo. The default daemon API port is `7878`,
but a non-default `NONODB_TCP` port is valid. Never use the GUI proxy port
(`8787` by default): `replication join` talks to the daemon API, not the GUI.

![Add replica panel with the join command and Write URL](assets/gui/replication-add-replica.png)

1. Open **Replication** on the primary.
2. Enter a replica name and the initial databases (comma-separated).
3. Click **Create pairing code**.
4. Copy the join command and the one-time code.

![Pairing code and generated join command](assets/gui/replication-pairing.png)

5. On the new node, create its own auth file, then start the daemon with
   `NONODB_REPLICATION_ROLE=replica` and an empty `NONODB_DATA`:

   ```bash
   NONODB_AUTH_FILE=/etc/nonodb/replica-auth.json nonodb-cli auth init
   ```

   Do not set `NONODB_REPLICATION_SOURCE`,
   `NONODB_REPLICATION_SOURCE_TOKEN`, or `NONODB_REPLICATION_DATABASES` for a
   paired replica. The join command installs them from the primary.
6. Run the copied command against the local replica daemon:

   ```bash
   NONODB_SOCK=/run/nonodb-replica.sock \
     nonodb-cli replication join http://<primary-host>:<daemon-port> <code>
   ```

7. The replica becomes read-only, receives the cluster auth registry, backup
   configuration, database catalog, and starts pulling. The CLI prints
   `Connected to the cluster.` with the node id, source, databases, and local
   role. Verify with `nonodb-cli replication status` and `nonodb-cli ready`.
   The primary's **Replica connections** panel updates within a few seconds and
   shows the node as **connected** after its first acknowledgement.
8. Revoke unused codes in the **Pending pairings** list. Codes are single-use
   and expire after 10 minutes.

#### Replica in Docker

Docker NAT hides the container's `172.x` address from the primary, so set
`NONODB_REPLICATION_ADVERTISE_URL` to the Docker host's LAN address and publish
the daemon API port. Initialize an auth file before starting the daemon because
TCP requires `NONODB_AUTH_FILE` at startup; the cluster auth registry replaces
it after the replica joins.

```bash
docker volume create nonodb-replica-data
docker volume create nonodb-replica-run

docker run --rm \
  -v nonodb-replica-data:/var/lib/nonodb \
  -e NONODB_AUTH_FILE=/var/lib/nonodb/auth.json \
  ghcr.io/essmos/nonodb:0.38.0 \
  nonodb-cli auth init

docker run -d --name nonodb-replica \
  -p 7912:7878 \
  -v nonodb-replica-data:/var/lib/nonodb \
  -v nonodb-replica-run:/run/nonodb \
  -e NONODB_AUTH_FILE=/var/lib/nonodb/auth.json \
  -e NONODB_TCP=0.0.0.0:7878 \
  -e NONODB_REPLICATION_ROLE=replica \
  -e NONODB_REPLICATION_NODE_ID=replica-docker \
  -e NONODB_REPLICATION_ADVERTISE_URL=http://DOCKER_HOST_IP:7912 \
  ghcr.io/essmos/nonodb:0.38.0

docker exec nonodb-replica nonodb-cli replication join \
  http://PRIMARY_HOST:7878 PAIRING-CODE

docker exec nonodb-replica nonodb-cli replication status
```

Replace `DOCKER_HOST_IP`, `PRIMARY_HOST`, and `PAIRING-CODE` with the values for
your network. Do not advertise `127.0.0.1` or the container's `172.x` address,
and use the primary daemon API port, not the GUI proxy port.

Replicas also receive the cluster auth registry, backup jobs/state, database
catalog, and cluster peer token. They remain read-only and do not run backup,
TTL, history-pruning, or subscription services until promoted. When log capture
is disabled, the tab shows the required `NONODB_REPLICATION_ENABLED` and
`NONODB_REPLICATION_ORIGIN` settings.

### Authorization

- principal list with database-qualified scopes and edit/delete controls;
- one-time bearer token creation with an explicit copy-once warning;
- token enable/disable;
- mTLS certificate registration and enable/disable;
- last-enabled-administrator protection and referenced-principal checks.

### Navigation

- saved connection profiles;
- command palette (`Ctrl+K`) for navigation and collection switching;
- **Playground** for SQL reports and raw JSON operations;
- toast notifications;
- recent operation log with backend-side timings.

## Timings

The local GUI proxy adds an `x-nonodb-server-ms` response header measured around
the daemon request. The bottom-right timing badge and the recent-operation log use
that value, so they show backend time plus local socket overhead rather than full
browser round-trip time. Direct connections without the local proxy fall back to
client-side timing.

## Time-series settings

Open a time-series collection and use its settings panel to inspect storage
statistics (live rows, deleted rows, buckets, series, encoded/raw bytes) and to
edit compression, bucket limits, and expiry. `timeField`, `metaField`, and
granularity are read-only after creation because changing them would require
rewriting every bucket; the API rejects those changes on a non-empty
collection. Creating a time-series collection from the GUI requires a time
field. The New collection dialog no longer offers a storage profile.

## Collection settings

Settings are edited in a focused dialog:

- default document TTL in seconds, with an explanation; expired documents are
  hidden from reads immediately;
- versioning / history retention (`0` disables history).

Automatic collection events are configured in the collection's **Changes** tab,
not in this dialog.

## Sharded collections

The console is sharding-aware only when the daemon advertises
`features.sharding` in `/v1/capabilities`. If the block is missing or
`enabled` is false, no sharding controls are shown.

When enabled:

- the sidebar marks sharded collections with an `S·<shards>` badge, and the
  collection footer shows the daemon `/healthz` status;
- the collection header and a **Shards** panel show `shard_count`,
  `shard_key`, `catalog_version`, `health`, row/byte totals, skew, and a real
  per-shard table. The panel calls the documented `shard_stats` op for the
  open collection (one row per shard with rows, buckets, data/id/open/sealed
  bytes, map usage, state and indexes) and never derives shard rows from
  collection totals. The explicit "did not return per-shard statistics" notice
  appears only when the daemon returns no rows. The panel also renders the
  P25 `index_recheck` findings: a `index_missing` / `index_stale` code with the
  shard id and the affected index names;
- the console does not probe `get_collection_timeseries` on a non-timeseries
  collection, so a healthy collection produces no typed 400 and no browser
  console error. The browser E2E (`scripts/gui_e2e.py`) fails on any console
  error or typed HTTP error;
- **New collection** offers a beta sharded option for new collections
  with a shard count (bounded by `max_shards`, default 64) and optional per-shard
  map size. It sends `create_sharded_collection`. A TTL or history value entered
  in the same dialog is applied to every shard with `set_collection_ttl` /
  `set_collection_history` immediately after creation, exactly like the
  collection Settings panel; the sharded create request itself carries only the
  shard layout and columnar storage settings;
- every sharded control is gated by `features.sharding.operations.<op>`:
  **Search**, **Aggregation**, **change events**, **subscriptions**, and
  `watch` are enabled when the daemon reports `supported: true` (all are
  supported today, live `watch` included — it is served from the logical
  `_events` outbox), and `prune_stream` is the only capability
  row that reports `supported: false` and shows the daemon's typed `reason`
  plus the owning task (`owner`, e.g. `T10`). A missing verdict is treated as
  unsupported, never as implicit support;
- `unique` is rendered from `features.sharding.global_unique_indexes`: it reads
  `unique` only when the daemon says uniqueness is global, otherwise
  `unique / shard`. The label is never a surface-local string;
- Documents still use offset pagination. Offset pages on sharded collections
  are scatter reads and are not safe beyond the first page until the daemon
  exposes cursor pagination; the GUI does not change the single-collection
  path.

The **Replication** page also renders the sharded block returned by
`/v1/replication/status`: catalog version and routing epoch per collection,
per-shard head/applied/lag, missing or failed shards, and per-index coverage
(`shards_present` / `shard_total`). A missing shard is shown as `missing` and
marks the collection and reload status degraded; it is never hidden as
"caught up". `/readyz` exposes the same missing/failed counters.

`list_collections` metadata uses the flat `sharded: true` +
`shard_count`/`shard_key`/`catalog_version`/`health` shape defined in the
[sharding design contract](internal/sharding-backend-contract.md).

## Multiple databases

One daemon can host several independent databases, each with its own LMDB
environment under `NONODB_DATA/<database>/`. The sidebar selector switches the
active database and the GUI routes requests to
`/<database>/v1/exec` and `/<database>/v1/watch`; `default` uses the same
routes. No second daemon, socket, port, or GUI instance is needed.

Databases are created and dropped with the CLI or the management API, and the
Import wizard can create one by importing a backup. The GUI does not expose a
standalone "new database" button:

```bash
nonodb-cli databases create app1
nonodb-cli databases list
nonodb-cli databases drop app1
```

Each database has separate collections, indexes, TTL/history/event settings,
and subscriptions. Collections and queries never span databases.

## Docker

The image includes the GUI. Compose can start it as an optional sidecar sharing
the daemon's Unix socket:

```bash
docker compose -f deploy/docker-compose.yml --profile gui up -d
```

Open `http://127.0.0.1:8787`. The Compose mapping publishes only to loopback. The
GUI container runs:

```text
nonodb-cli gui --host 0.0.0.0 --port 8787 --allow-remote --no-open
```

`0.0.0.0` is required inside the container so Docker can forward the published
port; the host mapping remains `127.0.0.1:8787:8787`.

With plain Docker:

```bash
docker run -d --name nonodb-gui \
  -p 127.0.0.1:8787:8787 \
  -v nonodb-run:/run/nonodb \
  -e NONODB_SOCK=/run/nonodb/nonodb.sock \
  ghcr.io/essmos/nonodb:0.38.0 \
  nonodb-cli gui --host 0.0.0.0 --port 8787 --allow-remote --no-open
```

The GUI sidecar needs the daemon's socket volume. Do not publish `8787` on
`0.0.0.0` without TLS and authentication in front of it.

## How the local proxy works

```text
browser ──HTTP──▶ 127.0.0.1:8787 (nonodb-cli gui)
                         │
                         ├── embedded React assets
                         ├── /v1/exec, /healthz, /metrics
                         └── /v1/watch (streamed)
                                      │
                                      ▼
                              nonodb-daemon
                        Unix socket or TCP
```

The browser uses one origin, so there is no CORS setup. Authorization headers and
vault headers are forwarded to the daemon. The daemon remains the authority for
all scopes and permissions. The local proxy streams `/v1/watch` instead of
buffering the whole response.

## Build

The GUI source lives in `gui/` (Vite + React + TypeScript). To rebuild the
embedded assets:

```bash
cd gui
npm ci
npm run build
```

Then rebuild the CLI:

```bash
cargo build --release -p nonodb-cli
```

CI and Docker build the GUI before compiling `nonodb-cli`. A committed
`gui/dist/.gitkeep` keeps a fresh checkout compilable before the frontend build
runs.

## Limitations

- Whole-collection deletion is not exposed yet.
- Stream trends are per tab session: they reset on reload and are not shared
  between browsers.
- Import currently supports full-database import from native local/S3 backups
  and verified restore-in-place for non-default databases; selective collection
  import and restic repository import are not exposed in the GUI.
- A light theme is not included.

## Future GUI work

These are planned improvements, not current features.

- **Restore history and rollback shortcuts.** Show previous restore operations
  and offer guided recovery from retained safety snapshots.
- **Progress and resume for large imports.** Stream import progress, allow
  cancellation, and resume large JSON/NDJSON/CSV imports.
- **Better large-result handling.** Virtualized document lists and resumable
  cursors for very large collections.
- **Light theme.** The current console is intentionally dark-only.

## Security notes

- The GUI server listens on loopback by default.
- Non-loopback binding requires explicit `--allow-remote`.
- Static assets are served with CSP, `nosniff`, and no-referrer headers.
- Tokens are never embedded in the frontend bundle.
- The GUI hides actions on API errors, but the daemon still enforces read,
  write, and admin scopes.
- Do not expose the local GUI port through a reverse proxy without TLS and
  authentication.
- For remote access, prefer a Cloudflare Tunnel or another authenticated HTTPS
  tunnel; do not expose `http://127.0.0.1:8787` directly.
