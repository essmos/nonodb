# Migrating and importing data

nonodb has no native dump format and no bundled `mongoimport` command.
MongoDB's own `mongoexport`, `mongodump`, `mongoimport`, and `mongorestore`
tools can target the optional MongoDB wire listener; see
[MongoDB compatibility](mongodb-compatibility.md#export-and-portability).
Migration through the native importer is a small, explicit pipeline:

```text
source database
      │
      ▼
NDJSON files with MongoDB Extended JSON values
      │
      ▼
import manifest (version 1)
      │
      ▼
scripts/import_manifest.py
      │
      ▼
nonodb collections, documents, indexes, optional TTL
```

This keeps the source format independent from nonodb and makes the conversion
reviewable before anything is written.

The reference importer is
[`scripts/import_manifest.py`](../scripts/import_manifest.py). It uses the
normal HTTP/JSON write path, so authentication, collection profiles, indexes,
dates, decimals, and BSON scalar validation behave exactly as they do for a
normal client.

## Standard to columnar migration

New collections are columnar and sharded with exactly one shard by default.
`standard` is legacy: existing standard collections stay fully readable and
writable, but no public path creates a new one and there is no in-place
conversion. Use the offline `migrate-collection` command to copy a legacy
standard collection into a new **one-shard sharded columnar** collection in the
same database.

```bash
nonodb-cli migrate-collection <data-dir> <source> [target] [--verify] [--drop-source] [--dry-run] [--json]
```

- **Offline.** The daemon must be stopped. The command opens the LMDB
  environment directly; it does not proxy through `/v1/exec`.
- **Data directory.** `<data-dir>` is the instance root or one database
  directory. For a root, `--db <name>` (or `NONODB_DB`) selects the database and
  `default` is used otherwise.
- **Target name.** Defaults to `<source>_columnar`. It must not exist; the
  command refuses with `migration_target_exists` and touches nothing. The source
  and target must be different names.
- **Source.** Must be an existing `standard` collection. `migration_source_missing`
  and `migration_source_not_standard` are typed errors.
- **Target shape.** The target is a sharded catalog with exactly one columnar
  shard, the same shape a new collection gets from `create_collection`. It is
  not a plain root-store collection, so the one-shard atomic surface
  (`write_batch`, upsert, unique indexes on non-`_id` fields, transactions,
  TTL, history, search, graph and SQL as supported) is available after
  cutover.
- **Double space.** The copy runs while the daemon is stopped, so nothing else
  writes to the environment during the migration. Expect temporary disk use of
  roughly source data plus indexes, because both collections exist until you
  drop the source.

The copy replays visible documents and retained history (including deleted
ids), recreates secondary, text, fuzzy, vector and geo indexes, copies TTL,
history and columnar settings, then verifies:

- document count and a canonical document checksum;
- the history id set and every history sequence;
- secondary/text/fuzzy/vector index definitions;
- TTL seconds, TTL field and history retention.

Those checks always run. `--verify` surfaces them in the printed report (and
in `--json` under `verification`): counts, checksum, history ids, index counts
and TTL settings. `--dry-run` only reports the resolved source/target and the
document count, and writes nothing.

The copied target is created with the default segment storage and batch
inserts can leave raw staging buckets. The daemon's automatic columnar
maintenance finalizes it on a later tick when the collection is opened by the
daemon; to finalize immediately after cutover, run the online
`compact_collection` operation. Offline `nonodb-cli compact <data-dir> --db
<name>` also compacts the target collection's shards while the daemon is
stopped.

Failure handling and rollback: a failed migration removes the target catalog
registration and its shard directory before exiting, so no partial columnar
copy is left behind. The standard source is never modified. Rollback is simply
continuing to use the source; if you passed `--drop-source`, restore the source
from a backup or keep reading the target. The source is deleted only after the
verified copy exists and only when `--drop-source` is explicit.

```bash
# inspect first
nonodb-cli migrate-collection /var/lib/nonodb orders --dry-run
# verified copy; source stays
nonodb-cli migrate-collection /var/lib/nonodb orders --verify
# explicit cutover once the application points at orders_columnar
nonodb-cli migrate-collection /var/lib/nonodb orders orders_columnar --drop-source --json
```

`--json` prints a machine-readable report
(`{"ok":true,"source":...,"target":...,"documents":N,"verification":{...}}`)
and prints typed failures as `{"ok":false,"error":{"code":...,"message":...}}`
with a non-zero exit status.

## Automated MongoDB migration

For a quiesced MongoDB source, use the reference migration helper. It reads
through PyMongo, writes through the native NonoDB HTTP/JSON client, and verifies
each collection before creating its indexes:

```bash
python3 scripts/nonodb-migrate.py \
  --mongo-uri 'mongodb://127.0.0.1:27017/app' \
  --source-db app \
  --socket /run/nonodb/nonodb.sock \
  --database app \
  --report /tmp/app-migration.json
```

Use `--url https://db.internal:7878 --token "$NONODB_TOKEN"` for TCP/TLS instead
of `--socket`. The target database is created automatically unless
`--no-create-database` is passed. `--dry-run` discovers collections, counts
documents, and validates `_id` values without writing.

New target collections are columnar by default, matching the daemon's create
default; `--target-profile standard` is accepted as a legacy alias and is
normalised to columnar. The helper still preserves documents, ids, BSON types,
indexes, and TTL, and runs the same checksum verification. Optional
`--columnar-bucket-max-docs`, `--columnar-bucket-max-bytes`, and
`--columnar-compression` control bucket settings. See
[Columnar collections](columnar.md).

What the helper does:

- discovers collections and common scalar, compound, unique, geo, and
  single-field text indexes;
- preserves `_id` strings and, on a sharded target or a time-series target,
  converts an ObjectId `_id` to its canonical 24-hex string by default; pass
  `--preserve-object-ids` to keep the Extended JSON ObjectId `_id` on sharded
  (non-time-series) targets instead. Time-series targets require string `_id`
  values, so `--preserve-object-ids` with a time-series source is rejected
  before copying. BSON dates, Decimal128, binary values, and other supported
  values are converted to Extended JSON;
- maps `expireAfterSeconds` to date-field TTL on the indexed field, backfills
  existing documents, and preserves `sparse` and `partialFilterExpression` on
  translated indexes;
- copies documents in bounded batches, checks source and target counts, and
  compares a `sha256-sum-v1` content checksum for every collection;
- writes a JSON report with counts, checksums, translated indexes, TTL values,
  warnings, and the redacted source URI.

Bulk `insert_many` batches may land in row-oriented staging buckets for insert
throughput. The daemon's columnar maintenance worker automatically compacts
sharded target collections when staging or dirty-row thresholds are reached
(see [Columnar collections](columnar.md#backup-compaction-and-replication)),
normally on its next 60-second tick after the migration finishes. To finalize
immediately, run `{"op":"compact_collection","coll":"<name>"}` through
`nonodb-cli exec` (or the HTTP API) while the daemon is running, or stop the
daemon and run `nonodb-cli compact <data-dir> --db <database>`. Importer
processes that prefer compact-on-seal batches can set
`NONODB_COLUMNAR_COMPACT_BATCH=1`; do not compare storage footprints before
compaction has finalized the collection.

Useful options:

| Option | Meaning |
|---|---|
| `--include NAME` | Migrate only this collection; repeatable |
| `--exclude NAME` | Skip this collection; repeatable |
| `--batch-size N` | Maximum documents per `insert_many` (default 500) |
| `--max-bytes N` | Maximum encoded batch size (default 3,000,000) |
| `--drop` | Drop a non-empty target collection before copying |
| `--dry-run` | Discover and validate without writing |
| `--report PATH` | Write the JSON migration report |
| `--target-profile columnar` | Storage for new target collections (default; `standard` is a legacy alias) |
| `--columnar-bucket-max-docs N` | Columnar bucket row limit (default 512) |
| `--columnar-bucket-max-bytes N` | Columnar bucket byte limit (default 524288) |
| `--columnar-compression fast\|balanced\|max` | Columnar codec (default balanced) |
| `--target-sharded N` | Choose the initial shard count for every target collection (ordinary targets are sharded with one shard by default) |
| `--shard-key hash\|suffix` | Shard key for `--target-sharded` (default `hash`) |
| `--skip-unsupported-indexes` | Migrate documents and record unique non-`_id` indexes as skipped |
| `--preserve-object-ids` | Keep ObjectId `_id` values as Extended JSON `{"$oid": ...}` on sharded (non-time-series) targets instead of converting them to 24-hex strings; rejected for time-series targets |
| `--resume-state PATH` | Checkpoint file; resume each collection after its last committed `_id` |
| `--timeout SECONDS` | NonoDB request timeout (default 120) |

The source must be stopped or at a consistent snapshot. This is not a live CDC
tool: writes made during the copy are not replayed. Unsupported `_id` types and
multiple TTL indexes fail with an error before the affected collection is
copied. Wildcard indexes and unsupported text/geo forms are skipped with a
warning in the report; sparse and `partialFilterExpression` definitions are
preserved. Source authentication is taken from the MongoDB URI;
never put credentials in the report or commit them.

TTL translation matches MongoDB's date-field semantics: a document expires at
the indexed date plus `expireAfterSeconds`. The helper reports both
`ttl_seconds` and `ttl_field`, and backfills TTL metadata after copying the
documents. Documents with a missing or non-date TTL field never expire.

### Copying into a sharded collection

Every ordinary target collection is created as a logical sharded collection:
`create_collection` materialises a one-shard sharded columnar catalog even
without `--target-sharded`, so the helper reads the effective `sharded` flag
back from the daemon instead of inferring it from the command line. Pass
`--target-sharded N` to choose a larger initial shard count
(`--shard-key hash`, or `suffix` for the documented import helper). The helper
does not partition the source by file: it streams the source cursor in `_id`
order and the daemon routes each document by `_id`, so the resulting
partitioning is the collection's real shard placement. It then reads
`get_collection_metrics` and verifies:

- target count and `sha256-sum-v1` content checksum against the source;
- `shard_details` row counts sum to the copied count;
- `evenness.max_deviation_pct` is reported per collection (the 10-shard
  acceptance target is ±10%).

A sharded collection accepts both string and ObjectId `_id` values. For
backwards compatibility the helper still converts a source ObjectId `_id` to
its canonical 24-hex string by default; this applies to the default implicit
one-shard target too, not only when `--target-sharded` is passed. Because other
fields keep their BSON types, a field that referenced that ObjectId stays
`{"$oid": "..."}` and the application must rewrite those reference fields to
24-hex strings (or filters/lookups on them will miss). Pass
`--preserve-object-ids` to keep `_id` as `{"$oid": "..."}` and avoid rewriting
reference fields; mixed string/ObjectId collections and BSON sort order
(strings before ObjectIds) are supported on sharded targets.

A time-series target (single-store or sharded) only accepts string `_id`
values. The helper converts source ObjectId `_id` values to 24-hex strings for
time-series collections as well; passing `--preserve-object-ids` with a
time-series source is refused before the target is created or any document is
copied.

Two index shapes are rejected before any document is copied:

- a **unique index on any field other than `_id`**, because it would only be
  enforced per shard. This also applies to the default one-shard target. Pass
  `--skip-unsupported-indexes` to copy the documents and record the index in
  the report as skipped for an application-level duplicate check.
- a **time-series collection without `metaField`**, because a sharded
  time-series target uses `hash(metaField)` as the shard key.

With `--resume-state PATH`, the helper checkpoints each committed batch as the
last `_id`, document count, bytes, and content checksum. A killed run resumes
with `_id > last_id`; the deterministic sharded `request_id` makes a batch that
committed before its checkpoint idempotent, so a resume creates no duplicates.
Re-running with the same state file skips collections already marked complete.
The checkpoint also records `preserve_object_ids` and the sharded target shape;
resuming with different `--preserve-object-ids`/`--target-sharded` options is
refused so one migration cannot mix string and `{"$oid": ...}` ids. Legacy
checkpoints written before these options were recorded fail closed when any
collection state is present: the helper refuses to resume and asks for a fresh
target or removal of the checkpoint, because the original target shape cannot
be verified.

## Important limits

| Limit | Value |
|---|---|
| Document size | 1 MiB |
| HTTP request body | 4 MiB |
| `_id` type | string or ObjectId |
| Atomicity | Per `insert_many` request; not across collections |
| Vault collections | Not supported by the generic importer |
| Unsupported BSON | Code, Symbol, DBPointer |
| Sharded unique indexes | Only `_id`; every other unique index is per shard and rejected |
| Sharded time-series | Requires `timeseries.metaField`; shard key is `hash(metaField)` |

The importer defaults to 500 documents or 3,000,000 encoded bytes per request,
whichever comes first. Lower `--batch-size` if individual documents are large.

## Input format: NDJSON

Use one UTF-8 JSON object per line. Do not wrap documents in a JSON array and do
not add commas between lines:

```json
{"_id":"u1","name":"Ada","age":36,"created_at":{"$date":"2026-01-01T00:00:00Z"}}
{"_id":"u2","name":"Grace","balance":{"$numberDecimal":"120.50"}}
{"_id":"u3","labels":["admin","beta"],"active":true}
```

The importer accepts MongoDB Extended JSON values:

```json
{"$date":"2026-01-01T00:00:00Z"}
{"$numberLong":"9007199254740993"}
{"$numberDecimal":"199.9900"}
{"$binary":{"base64":"YQ==","subType":"00"}}
{"$uuid":"00112233-4455-6677-8899-aabbccddeeff"}
{"$oid":"000000000000000000000001"}
```

See [Dates](dates.md), [Numbers](numerics.md), and
[BSON scalar types](bson-types.md) for the exact accepted forms.

### `_id` handling

NonoDB collections accept string and ObjectId `_id` values, including sharded
collections and the implicit one-shard catalog created by the MongoDB wire
listener (a driver-generated ObjectId `_id` is accepted). The NDJSON
`import_manifest.py` pipeline still converts an ObjectId `_id` to its canonical
24-hex string for historical compatibility; `scripts/nonodb-migrate.py` does
the same by default but can preserve the ObjectId with `--preserve-object-ids`
(except time-series targets, which only accept string `_id` values).
When `_id` is converted but other fields keep `{"$oid": ...}`, rewrite
reference fields in the application or use `--preserve-object-ids`.

| Source `_id` | Imported `_id` (NDJSON importer / migrate default) |
|---|---|
| `"u1"` | `"u1"` |
| `{"$oid":"000000000000000000000001"}` | `"000000000000000000000001"` (or `{"$oid": ...}` with `--preserve-object-ids`) |
| `42` | `"42"` |
| `{"$uuid":"00112233-..."}` | canonical UUID text |
| `{"$binary":...}` | base64 text |

Other `_id` shapes are rejected. Convert them explicitly before import if
needed. Preserve `_id` values whenever possible; otherwise a missing `_id` gets
a generated UUID and re-importing the same file creates new documents.

## Manifest schema

The version 1 schema is
[`docs/import-manifest.schema.json`](import-manifest.schema.json). A minimal
manifest:

```json
{
  "version": 1,
  "source": {
    "kind": "mongodb",
    "database": "app",
    "exported_at": "2026-01-01T00:00:00Z"
  },
  "collections": [
    {
      "name": "users",
      "file": "users.jsonl",
      "ttl_seconds": null,
      "indexes": [
        {"fields": ["email"], "unique": true},
        {"fields": ["tenant_id", "created_at"]}
      ]
    },
    {
      "name": "orders",
      "file": "orders.jsonl",
      "indexes": [
        {"fields": ["user_id", "created_at"]},
        {"fields": ["tenant_id", "status"], "include": ["total"]}
      ]
    }
  ]
}
```

| Field | Required | Meaning |
|---|---|---|
| `version` | yes | Must be `1` |
| `source` | no | Non-secret migration metadata; not interpreted by the importer |
| `collections` | yes | Non-empty array of collection entries |
| `collections[].name` | yes | Target collection name |
| `collections[].file` | yes | NDJSON path, relative to the manifest or absolute |
| `collections[].ttl_seconds` | no | Collection TTL default for imported and future documents |
| `collections[].indexes` | no | Indexes created after the collection is imported |
| `collections[].count` | no | Expected document count (written by `--dry-run --update-manifest`) |
| `collections[].sha256` | no | Expected `sha256-sum-v1` content checksum |
| `collections[].sharded` | no | `{"shards": N, "shard_key": "hash"\|"suffix"}`; import into a logical sharded collection |
| `collections[].timeseries` | no | `{"timeField": ..., "metaField": ...}`; create a native time-series collection |
| `indexes[].fields` | yes | Single or compound index fields |
| `indexes[].unique` | no | Enforce uniqueness; defaults to `false` |
| `indexes[].sparse` | no | Omit documents without the key |
| `indexes[].include` | no | Covering-index fields copied into the index |
| `indexes[].partial_filter_expression` | no | Index only matching documents |
| `indexes[].text` | no | Single-field text index |
| `indexes[].geo` | no | Single-field GeoJSON point index |
| `on_error` (top level) | no | `stop` (default) or `continue`; a bad record is reported with its line |

Do not put database passwords, bearer tokens, private keys, or document
contents in `source`. Keep credentials in environment variables or the client
configuration.

Indexes are created **after** documents are loaded. This is faster for large
imports, but a unique index fails if the source contains duplicates or `null`
values that collide. A plain unique index treats a missing field as `null`, so
at most one imported document may omit the indexed field; use `sparse` when
many documents may omit it. Deduplicate before import, or create the unique
index first in a small validation pass.

## Run the importer

The importer and Python client live in the repository, not in the release
archive. Clone the repository or copy `scripts/import_manifest.py` and
`client/nonodb.py` together:

```bash
git clone --depth 1 https://github.com/essmos/nonodb.git
cd nonodb
pip install httpx
```

Validate first. This parses every line and checks the manifest without writing:

```bash
python3 scripts/import_manifest.py /path/to/import-manifest.json --dry-run
```

Import over the local Unix socket:

```bash
python3 scripts/import_manifest.py /path/to/import-manifest.json \
  --socket /run/nonodb/nonodb.sock \
  --batch-size 500
```

Import over TCP/TLS:

```bash
export NONODB_TOKEN='nodb_...'
python3 scripts/import_manifest.py /path/to/import-manifest.json \
  --url https://db.internal:7878 \
  --token "$NONODB_TOKEN"
```

Useful options:

| Option | Meaning |
|---|---|
| `--dry-run` | Validate manifest, files, JSON, and document sizes; write nothing |
| `--socket PATH` | Unix socket path; defaults to `NONODB_SOCK` or `/run/nonodb.sock` |
| `--url URL` | HTTP/TLS base URL instead of a Unix socket |
| `--token TOKEN` | Bearer token; defaults to `NONODB_TOKEN` |
| `--batch-size N` | Maximum documents per `insert_many` request |
| `--max-bytes N` | Maximum encoded bytes per request |
| `--skip-indexes` | Import documents without creating manifest indexes |
| `--skip-unsupported-indexes` | On a sharded target, record unique non-`_id` indexes as skipped instead of failing |
| `--update-manifest` | With `--dry-run`, write `count` and `sha256` into the manifest |
| `--state PATH` | Checkpoint file (default `<manifest>.state.json`) |
| `--resume` | Continue from the checkpoint; the target must match the recorded prefix |
| `--allow-existing` | Append to a non-empty target without a checkpoint |
| `--verify` | Compare stored collections with the manifest count and checksum; write nothing |
| `--on-error stop\|continue` | Override the manifest `on_error` policy |
| `--progress-every N` | Print per-shard rows every N batches (0 disables) |
| `--timeout SECONDS` | NonoDB request timeout (default 120) |

The importer uses `insert_many`, not `write_batch`. A failed request can
therefore leave the documents from earlier successful requests in place. For a
clean cutover, import into an empty data directory or a new collection name.
The whole migration is not a cross-collection transaction.

## Source recipes

### MongoDB

Use canonical Extended JSON to avoid losing numeric, date, binary, and
ObjectId types:

```bash
mongoexport \
  --uri 'mongodb://localhost:27017/app' \
  --collection users \
  --jsonFormat=canonical \
  --out users.jsonl

mongoexport \
  --uri 'mongodb://localhost:27017/app' \
  --collection orders \
  --jsonFormat=canonical \
  --out orders.jsonl
```

Then create the manifest. The NDJSON importer converts ObjectId `_id` values to
their 24-digit hex string, while ObjectIds in other fields stay as `$oid`
values; rewrite reference fields in the application to match the converted
`_id`, or use `scripts/nonodb-migrate.py --preserve-object-ids` to keep the
ObjectId `_id` and its references aligned. If an application needs to preserve
an ObjectId-shaped `_id` in a specific format, transform it before import and
update the application lookup path.

Regular-expression document values,
`Code`, `Symbol`, and `DBPointer` are not supported and must be dropped or
converted to supported values first.

### PostgreSQL

`psql` can emit one JSON object per line with `-A -t` (unaligned, tuples only).
Build Extended JSON explicitly for dates and exact numerics:

```bash
psql "$DATABASE_URL" -A -t -v ON_ERROR_STOP=1 > users.jsonl <<'SQL'
SELECT json_build_object(
  '_id', id::text,
  'email', email,
  'name', name,
  'active', active,
  'created_at', json_build_object(
    '$date',
    to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
  ),
  'balance', json_build_object('$numberDecimal', balance::text)
)
FROM users;
SQL
```

Mapping advice:

- cast integer primary keys to text for `_id`;
- convert `timestamptz` to UTC Extended JSON `$date`;
- use `$numberDecimal` for `numeric` when exact decimal semantics matter;
- convert `json`/`jsonb` columns deliberately: keep them as embedded objects,
  or serialize them to a string if the application expects text;
- convert `bytea` to `$binary` with base64;
- convert SQL `NULL` to JSON `null`.

### SQLite

SQLite CLI output is not stable enough for a migration contract, so use a short
Python conversion with the standard library:

```python
import json
import sqlite3

conn = sqlite3.connect("app.db")
conn.row_factory = sqlite3.Row

with open("users.jsonl", "w", encoding="utf-8") as out:
    for row in conn.execute("SELECT id, email, created_at FROM users"):
        doc = {
            "_id": str(row["id"]),
            "email": row["email"],
            "created_at": {"$date": row["created_at"]},
        }
        out.write(json.dumps(doc, separators=(",", ":")) + "\n")
```

SQLite stores dates and booleans in application-specific ways. Convert them
explicitly; do not assume a column named `created_at` is already a BSON date.

### CSV

CSV has no types. Parse each field deliberately before writing NDJSON:

```python
import csv
import json

with open("users.csv", newline="", encoding="utf-8") as source:
    rows = csv.DictReader(source)
    with open("users.jsonl", "w", encoding="utf-8") as out:
        for row in rows:
            doc = {
                "_id": row["id"],
                "email": row["email"],
                "age": int(row["age"]) if row["age"] else None,
                "active": row["active"].lower() == "true",
                "created_at": {"$date": row["created_at"]},
            }
            out.write(json.dumps(doc, separators=(",", ":")) + "\n")
```

If a numeric value is money or another exact decimal, use
`{"$numberDecimal": "..."}` instead of a float.


## Sharded targets

The same manifest imports into a logical sharded collection. Add `sharded` to
an entry and the importer creates the collection (if missing) before writing:

```json
{
  "version": 1,
  "on_error": "stop",
  "collections": [
    {
      "name": "users",
      "file": "users.jsonl",
      "count": 1000000,
      "sha256": "…",
      "sharded": {"shards": 10, "shard_key": "hash"},
      "indexes": [
        {"fields": ["tenant_id", "created_at"]},
        {"fields": ["email"], "unique": true}
      ]
    }
  ]
}
```

`shard_key` defaults to `hash`. The importer does not partition the file: it
writes bounded batches and the daemon routes every document by `_id`, so the
file remains the source artifact and the target owns placement. Text and geo
indexes work through the HTTP path; a **unique index on a field other than
`_id`** is rejected before any document is copied because it can only be
enforced per shard. Use `--skip-unsupported-indexes` to record it as skipped
and enforce uniqueness in the application.

### Counts, checksums, resume, and verification

The manifest is the verification authority:

1. `--dry-run --update-manifest` writes each entry's `count` and `sha256`.
   `sha256` is the `sha256-sum-v1` content checksum: the 256-bit sum of one
   SHA-256 digest per document. Summing is order-independent, which is what a
   sharded target (and a resume) needs.
2. Import. Each committed batch is checkpointed in `<manifest>.state.json`
   with the line watermark, raw prefix hash, document count, bytes, and content
   checksum.
3. `--resume` re-reads and validates the checkpointed prefix, then continues.
   Batches carry a deterministic `request_id`, so a batch that committed before
   the checkpoint was written is replayed idempotently: no duplicates.
4. `--verify` recomputes the file checksum, scans the stored collection with a
   cursor, and compares count, checksum, and the per-shard row sum. It writes
   nothing and exits non-zero on a mismatch.

Progress lines report per-shard rows every `--progress-every` batches and at
the end; the report (`--report PATH`) records each shard's rows, the
`evenness.max_deviation_pct`, skipped indexes, and every record error.

### A bad record

`on_error` (manifest or `--on-error`) decides what a bad line does:

- `stop`: the import stops at that line; the report records the collection,
  line, `_id`, routing shard, code, and message.
- `continue`: the record is reported the same way and the import goes on.

If a batch fails, the importer isolates it record by record to find the exact
line and its routing shard (`explain` on the `_id`). A malformed JSON line is a
record error too. Documents are inserted before indexes, so a rejected index
never leaves a half-indexed collection.

### Native time-series targets

Return a time-series collection as a native time-series target by adding
`timeseries`. On a sharded target `metaField` is required and becomes the shard
key:

```json
{
  "name": "events",
  "file": "events.jsonl",
  "timeseries": {"timeField": "at", "metaField": "device"},
  "sharded": {"shards": 4, "shard_key": "hash"}
}
```

Documents keep their `timeField` values and the target buckets them with its own
writer; retention (`retain_timeseries`) then runs per shard.

### Cutover

The source must still be stopped or at a consistent snapshot: this is a bulk
copy, not a change feed. Import into a new collection name or an empty data
directory, verify with `--verify`, then switch traffic. Writes made during the
copy are not replayed.

## Validation and cutover

1. Export a consistent source snapshot. Stop writes or record a cutover point.
2. Convert to NDJSON. Keep the source `_id` whenever possible.
3. Write the manifest and run `--dry-run`.
4. Import into an empty nonodb data directory or a new collection name.
5. Compare counts and spot-check documents, dates, decimals, binary values, and
   nulls. With `count`/`sha256` in the manifest, `--verify` does the full count
   and content comparison; for sharded collections it also checks the per-shard
   row sum:
   ```bash
   NONODB_SOCK=/run/nonodb/nonodb.sock nonodb-cli count users '{}'
   NONODB_SOCK=/run/nonodb/nonodb.sock nonodb-cli find users '{}' --limit 5
   NONODB_SOCK=/run/nonodb/nonodb.sock nonodb-cli indexes users
   ```
6. Create or verify unique indexes before switching traffic.
7. Run the application test suite against the migrated database.
8. Back up the source and the new nonodb data directory before cutover.
9. Switch clients, then remove the old source only after the rollback window.

For a low-downtime migration, use a snapshot plus a short write freeze. There is
no change-stream or logical-replication feed in nonodb. If the source must keep
writing during the bulk copy, add an application-level dual-write or a
change-capture mechanism outside nonodb, then replay the delta before cutover.

## Vault collections

The generic importer does not send vault headers and does not write encrypted
collections. For vault collections, use `VaultDB` from the Python client and
`insert_many` with the tenant, key ID, and key headers. See
[Vault collections](vault.md). The configured clear `tenant_field` must match
`X-NonoDB-Tenant`, and `batch`/`write_batch` are intentionally unsupported for
vault collections.
