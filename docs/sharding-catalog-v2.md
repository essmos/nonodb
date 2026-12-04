# Sharded catalog v2 (P0-1 / P0-4, core side)

Status: implemented in `nonodb-core` only (`src/shard.rs`, `src/store.rs`).
Daemon `LogicalCollection`, staging/publish (`create_collection`), the shard
writer pool and the GUI are **not** part of this change.

Contract: `docs/sharding-backend-contract.md` §3 (`list_collections`), §4.2
(publish), §4.4 (recovery), §9 D2/D3/D7.

## 1. Two representations, one version

| Representation | Location | Role |
| --- | --- | --- |
| LMDB metadata | `META_DB` of the database environment | source of truth for the running daemon |
| `catalog.json` | `<db>/<coll>/catalog.json` | offline tools (`nonodb-cli inspect`, `shard_bench`, `shard_attach`, import examples) |

Both carry the same `version`. The higher version wins; a mismatch must set
`repair_required` until an operator reconciles (recovery table below).

### META_DB keys (written by `Store::register_sharded`)

| Key | Value | Notes |
| --- | --- | --- |
| `collection:<name>` | `"1"` | existence marker; makes `collections()` list the logical collection |
| `profile:<name>` | `"columnar"` | sharding is a separate axis; `profile` is never `"sharded"` (D1) |
| `collection:<name>:sharded` | `ShardCatalog` (JSON, schema 2) | full catalog: shards, paths, settings, version, epoch |
| `collection:<name>:state` | `building` \| `active` \| `dropping` \| `failed` | cheap state flip; wins over the state embedded in the JSON |

`collections_in` filters `collection:<name>:sharded` / `:state` out of the
collection name list (only when the base `<name>` is registered, so a
standard collection literally named `foo:sharded` still lists; a suffix-named
standard collection and a sharded `foo` cannot coexist).

## 2. `catalog.json` schema 2

```json
{
  "schema": 2,
  "version": 7,
  "name": "docs",
  "collection": "docs",
  "profile": "columnar",
  "settings": {"bucket_max_docs": 512, "bucket_max_bytes": 524288,
               "compression": "balanced"},
  "map_size": 34359738368,
  "key": "hash",
  "routing_epoch": 1,
  "state": "active",
  "ttl_seconds": null,
  "ttl_purge_history": false,
  "history_max_versions": null,
  "repair_required": false,
  "shards": [
    {"id": 0, "path": "docs/shard-0000", "rows": 0, "state": "active"},
    {"id": 1, "path": "docs/shard-0001", "rows": 0, "state": "active"}
  ]
}
```

Rules:

- `schema` — missing ⇒ `1` (legacy). Every field except `name` has a serde
  default, so a schema-1 file loads unchanged.
- `version` — monotonic; `next_version()`/`publish_catalog()` bump it.
- `profile` — always `"columnar"` for sharded collections today.
- `paths` — relative to the **database root** (the directory owning
  `<coll>/`). Absolute paths in schema-1 catalogs are still honoured.
- `routing_epoch` — immutable per published shard layout; bumping it is the
  hook for future resharding (D7).
- `state` — `building | active | dropping | failed`.
- `shards[].state` — `building | active | draining | failed`.
- `rows` — cached row count (filled by publish); never used for routing.
- Writes are durable: `catalog.json.tmp` → `fsync(file)` → `rename` →
  `fsync(directory)`.

### Legacy (schema 1) example

```json
{"version": 1, "name": "docs", "collection": "docs", "settings": {...},
 "map_size": 34359738368, "key": "hash",
 "shards": [{"id": 0, "path": "/abs/path/docs/shard-0000"}]}
```

Loads as `schema: 1`, `profile: "columnar"`, `state: "active"`,
`routing_epoch: 1`, shard `state: "active"`, `relative_paths: false`.

## 3. Core API

`nonodb-core::shard`:

| Item | Purpose |
| --- | --- |
| `ShardCatalog` | versioned catalog value (serializable, schema 2 + legacy defaults) |
| `CatalogState`, `ShardState`, `ShardKey`, `ShardHealthState` | lifecycle/routing vocabulary (`as_str`, `parse`) |
| `ShardEntry` | per-shard id/path/rows/state |
| `ShardHealth` | `state`, `shards_total`, `shards_open`, `shards_missing`, `shards_failed`, `active_catalog_version`, `repair_required` |
| `CatalogInfo` | metadata-only description; `collection_info()` returns the `list_collections.collection_info` entry |
| `ShardCatalog::health(root)` | health without opening shards (filesystem presence probe) |
| `ShardCatalog::validate(root)` | typed error when a shard is missing/failed |
| `ShardCatalog::info(root)` | `CatalogInfo` |
| `ShardCatalog::next_version()` / `shard::publish_catalog(root, &mut catalog)` | version bump + durable write |
| `shard::read_catalog(dir)` / `shard::catalog_info(root, name)` / `shard::health(root, name)` / `shard::validate(root, name)` | offline/metadata helpers |
| `ShardedCollection::catalog_info()`, `.health()`, `.validate()`, `.catalog()`, `.route_shard(id)` | embedded API additions |

`nonodb_core::Store` (META_DB registry):

| Method | Purpose |
| --- | --- |
| `register_sharded(name, &catalog) -> u64` | register/replace catalog, returns stored version |
| `register_sharded_in(&mut wtxn, name, &catalog)` | same, inside the writer transaction (atomic publish) |
| `sharded_catalog(name)` / `sharded_catalog_in(rtxn, name)` | read the catalog |
| `sharded_catalog_info(name)` / `sharded_catalog_info_in(rtxn, name)` | metadata + health (no shard opened) |
| `is_sharded(name)` / `is_sharded_in(rtxn, name)` | routing predicate |
| `sharded_names()` / `sharded_names_in(rtxn)` | sorted names |
| `set_sharded_state(name, state)` / `_in` | cheap state transition |
| `drop_sharded(name)` / `drop_sharded_in(wtxn, name)` | remove registration only (data dirs are daemon GC) |

`store.collections()` includes registered sharded names; `store.collections_info()`
describes them without opening a shard. Standard entries gain an additive
`"sharded": false`; sharded entries add `sharded`, `shard_count`, `shard_key`,
`catalog_version`, `health` and take `columnar` settings from the catalog.
`profile` is `"columnar"` in both cases.

## 4. Health

Computed from the catalog + `data.mdb` presence only (`ShardHealth`):

| `state` | Condition |
| --- | --- |
| `ok` | state `active`, all shards present, no failed shard, no `repair_required` |
| `degraded` | at least one shard missing or `failed`, or `repair_required` |
| `building` | catalog state `building` |
| `dropping` | catalog state `dropping` |
| `failed` | catalog state `failed` |

`shards_open` is the number of shard environments that are **present on disk**.
The core never opens shards on the metadata path; the daemon shard pool
(`ShardPool`) replaces it with the real open-environment count and can raise
`degraded` for a lagging settings/TTL generation.

`health.repair_required` is `true` when a shard is missing/failed or the
catalog was written with `repair_required: true`.

## 5. Recovery matrix (startup, core responsibilities)

| On-disk / metadata state | Core action |
| --- | --- |
| `catalog.json` exists, no LMDB registration | daemon may adopt it with `register_sharded` (imported/attached shards); `shard::validate` first |
| no `catalog.json`, LMDB registration exists | `health = failed` (`repair_required`), metadata still listed, no shard is opened |
| registration `active`, all shards present | normal; `health = ok` |
| registration `active`, shard directory missing | `health = degraded`, `shards_missing > 0`, `repair_required = true`; `ShardedCollection::open` refuses to open |
| registration `building` | not published for readers; daemon keeps the previous version and GCs after a grace period |
| registration `dropping` | readers stop resolving; `drop_sharded` completes the removal; idempotent |
| `catalog.json.version` > LMDB version | adopt the JSON catalog (`register_sharded`) and bump; set `repair_required` until reconciled |
| `catalog.json.version` < LMDB version | rewrite `catalog.json` from the LMDB value (higher version wins) |
| shard `data.mdb` unreadable / map too small | shard is `failed` → `degraded`; never auto-resize |
| shard collection missing columnar settings | `unavailable_shard`; never create it implicitly |

`.staging-*` directories are ignored by the core metadata path; they are the
daemon's staging/GC concern.

## 6. Compatibility notes

- Old `catalog.json` (schema 1) opens unchanged; only new fields are defaulted.
- Old collections (standard/columnar/timeseries/vault) are untouched:
  `collections_info_in` takes the new branch only when the sharded key exists
  and holds a JSON object.
- `catalog.json` remains `catalog.json` (no rename), so CLI/import tooling
  keeps working; `shard::describe` now also reports `state` and `health`.
- Wire additions only: `sharded` is now always present, `shard_count`,
  `shard_key`, `catalog_version`, `health` only for sharded entries.

## 7. Not implemented here (next steps)

- `LogicalCollection` / `resolve_collection` (P0-2).
- Staging + atomic publish in `create_collection`, drain/tombstone in
  `drop_collection` (P0-5), including `.staging-*` GC.
- `ShardPool`, per-shard writers, partial-commit assembly (P0-7).
- `shard_count`/`routing_epoch` mutation (resharding) — `routing_epoch` exists
  in the schema so a later change needs no format break.
- Health convergence for TTL/index/settings generations (daemon-side).
