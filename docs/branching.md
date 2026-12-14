# Branching a database

NonoDB can create an offline branch of a database for CI, integration tests,
migration rehearsals, or experiments. A branch is a complete, independent
database with its own `data.mdb`, writer, lock file, indexes, TTL/history
metadata, and search/vector sidecars copied or rebuilt from the data.

```bash
# Stop the daemon first when cloning a live database directory.
systemctl stop nonodb
nonodb-cli --db app1 branch app1-ci --data /var/lib/nonodb --verify
systemctl start nonodb
```

The target is a new directory under the data root:

```text
/var/lib/nonodb/
├── app1/
│   ├── data.mdb
│   ├── lock.mdb
│   └── search/
└── app1-ci/
    ├── data.mdb
    ├── lock.mdb
    └── search/
```

The source database is selected with `--db` or `NONODB_DB`. The target name is
the positional argument. `--data` may be omitted when `NONODB_DATA` is set.

## Branch from a snapshot

A snapshot is already consistent, so it is the safest source while the daemon
is running or when the live database must not be touched:

```bash
nonodb-cli branch app1-ci \
  --from-snapshot /var/backups/nonodb/snapshots/app1/data-1767225600000.mdb \
  --data /var/lib/nonodb \
  --verify
```

`--from-snapshot` accepts a `data-<unix-ms>.mdb` file, a `data.mdb` file, or a
directory containing `data.mdb` or `data-<unix-ms>.mdb` snapshots (the newest
snapshot is selected). Sidecars are looked up next to that file or inside that
directory, so a snapshot root that contains `search/` and `vector-ann/`
preserves them.

Daemon snapshots normally contain only `data-<unix-ms>.mdb`; the search and
vector-ann sidecar directories stay with the live database. The branch command
therefore rebuilds missing text, fuzzy, and enabled ANN sidecars inside the
staging clone before publishing it. The default snapshot CI flow below produces
a clone that can answer text, fuzzy, and vector queries immediately.

## Copy-on-write

On Linux the command tries `FICLONE` (reflink); on macOS it tries `clonefile`.
On a CoW filesystem this makes the branch metadata-only and effectively instant
even for a large database:

```bash
nonodb-cli --db app1 branch app1-ci --data /var/lib/nonodb --json
```

```json
{
  "target": "app1-ci",
  "method": "reflink",
  "bytes": 734003200,
  "elapsed_ms": 12,
  "sidecars": ["search"],
  "sidecar_rebuilds": 0,
  "verification": null
}
```

If the filesystem or kernel does not support reflinking, the command falls back
to a normal byte copy and reports `"method": "copy"`, plus a `"warning"` field.
`bytes` is the final size of the clone (data plus sidecars), and
`sidecar_rebuilds` reports how many missing search/fuzzy/ANN sidecars were built
during the clone.
The human-readable output prints the warning on stderr. The result is correct,
but not instant. `--verify` adds a deep LMDB/index check; it does not change the
copy method.

## Branching a sharded database

A sharded database is not one `data.mdb`. It owns a catalog, an advisory
catalog lock, one directory per shard and `seg/`/`colproj-*` sidecars:

```text
/var/lib/nonodb/
├── app1/                      # source database
│   ├── data.mdb               # main store, when the database has one
│   ├── docs/
│   │   ├── catalog.json
│   │   ├── CATALOG.lock
│   │   ├── shard-0000/
│   │   │   ├── data.mdb
│   │   │   ├── seg/
│   │   │   ├── search/
│   │   │   └── vector-ann/
│   │   └── shard-0001/
│   └── ...
└── app1-ci/                   # branch
    ├── data.mdb
    └── docs/
        ├── catalog.json       # shard paths rewritten to app1-ci
        ├── CATALOG.lock
        └── shard-0000/ ...
```

```bash
nonodb-cli --db app1 branch app1-ci --data /var/lib/nonodb --verify
```

The sharded path copies the catalog, `CATALOG.lock`, the main store (if any),
every shard directory and every sidecar. Each shard is copied separately and
each file uses reflink when the filesystem supports it, so a CoW branch grows
only by the blocks the branch changes. `method` is `reflink` only when every
copied file was reflinked; one fallback reports `copy` plus the warning.

`--no-sidecars` also skips `search/` and `vector-ann/` inside each shard.
`seg/` and `colproj-*` are part of the columnar data, not derived sidecars, so
they are always copied; a branch made with `--no-sidecars` must be rebuilt with
`NONODB_REBUILD_MISSING_SEARCH=1` before text, fuzzy or vector queries.

The branch catalog is rewritten before publishing: a source shard recorded as
`app1/docs/shard-0000` becomes `app1-ci/docs/shard-0000`. This is what keeps a
branch from writing into the source. The source is never opened for writing and
its files are not modified.

`--verify` on a sharded source compares every shard's document count and the
sha256 of its `data.mdb` and `catalog.json` metadata. A missing shard, an
unreadable shard or a hash mismatch refuses the branch with a typed error
(`missing_shard`, `corrupt_shard`, `branch_verify_mismatch`) and the target is
not published. The clone is staged in a hidden `.branch-*` directory and
renamed into place only after verification, so a branch never appears in
`branch --list`, catalog discovery or `databases list` while incomplete.

```json
{
  "target": "app1-ci",
  "sharded": true,
  "method": "reflink",
  "shards_total": 2,
  "shards": [
    {"id": 0, "path": "app1-ci/docs/shard-0000", "method": "reflink", "bytes": 49152},
    {"id": 1, "path": "app1-ci/docs/shard-0001", "method": "reflink", "bytes": 49152}
  ],
  "verification": {
    "sharded": true,
    "shards_total": 2,
    "mismatches": [],
    "shards": [
      {"id": 0, "documents": 6, "sha256": "…", "source_sha256": "…", "ok": true},
      {"id": 1, "documents": 6, "sha256": "…", "source_sha256": "…", "ok": true}
    ]
  },
  "source_unchanged": true
}
```

Writes in the branch are invisible in the source and vice versa because the
branch owns separate environments and a catalog whose shard paths point inside
the branch. Branching a sharded source is offline, exactly like the single-store
path. `--from-snapshot` accepts a sharded snapshot directory that has
`catalog.json` at its root; a whole-root snapshot with a manifest is installed
with `shard-replication restore`, not branched.

### Listing and dropping branches

A published branch carries a `.branch.json` marker with its source and creation
time. Use it to list and remove disposable CI branches without guessing which
directories are databases:

```bash
nonodb-cli branch --list --data /var/lib/nonodb --json
nonodb-cli branch --drop app1-ci --data /var/lib/nonodb --json
```

`--drop` refuses a directory that has no marker unless `--force` is given. It
deletes only the branch directory; the source database and its shards are
untouched.

## Options and safety

| Option | Meaning |
|---|---|
| `--data ROOT` | Instance data root; defaults to `NONODB_DATA` |
| `--from-snapshot PATH` | Branch from a snapshot instead of the selected live database |
| `--force` | Replace an existing target only after the new branch is complete |
| `--verify` | Deep-verify the branch before publishing it |
| `--no-sidecars` | Skip copying and rebuilding `search/` and `vector-ann/` |
| `--json` | Machine-readable method, size, elapsed time, sidecars, verification |

The source is never modified. `lock.mdb` is not copied; the daemon creates a
new lock file for the branch. `--force` swaps the old target out only after the
temporary branch has been created and verified, so a failed clone leaves the
existing target intact. Auth, TLS, backup configuration, audit logs, and other
instance-wide files are not copied.

`--no-sidecars` is an explicit opt-out. A clone made with it has no search,
fuzzy, or ANN sidecars, so those queries fail until you restart the daemon with
`NONODB_REBUILD_MISSING_SEARCH=1` (or rebuild the branch without the flag). Do
not use `--no-sidecars` for a CI branch that runs text, fuzzy, or vector tests.

## CI example

Create a disposable branch from a known snapshot before a test run:

```bash
BRANCH="ci-$CI_JOB_ID"
nonodb-cli branch "$BRANCH" \
  --from-snapshot "$SNAPSHOT" \
  --data "$NONODB_DATA" \
  --force

export NONODB_DB="$BRANCH"
pytest
```

Remove the branch directory after the job to discard all writes. There is no
merge/rebase between branches; use a new branch for each isolated test run.

## Limits

- Offline only. There is no daemon API for branching a database while its
  writer is active; use a snapshot for a live database.
- Branching a stopped database directory is a filesystem copy, not a logical
  dump. Do not branch a directory while another process is writing it.
- Sidecars are derived data. A normal branch copies them and rebuilds any that
  are missing; `--no-sidecars` deliberately leaves them absent. The daemon does
  not rebuild them on first query, only at startup when
  `NONODB_REBUILD_MISSING_SEARCH=1` is set.
- Reflink performance depends on the filesystem. XFS, Btrfs, and ZFS are common
  choices; ext4 and some overlay filesystems usually fall back to a full copy.
- A branch has no merge/diff/rebase support and is not registered in a cluster
  automatically. The daemon discovers it as a normal database directory.
- A sharded branch copies the catalog and every shard at one offline point in
  time. Do not branch while a shard writer is running; use a T13b sharded
  snapshot and restore it into a root, or stop the daemon first.
- `--verify` reads and hashes every shard `data.mdb`. It is a correctness check,
  not a free operation on a multi-gigabyte shard set.
