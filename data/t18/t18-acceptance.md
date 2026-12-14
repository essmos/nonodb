# T18/T27 — Docker lab: openCypher TCK + live MongoDB wire

Date: 2026-12-13. Branch `wip/t35-typed-partials` at `a753cfe`.
Worker run started by `.pi/brief-tck-mongo.md`. Every number below comes from
the committed JSON/log artifacts in this directory.

## Lab

| Component | Pin | Notes |
|---|---|---|
| MongoDB reference server | `mongo:7.0.14`, digest `sha256:0032d2ca20db5fa34926f196c8a43b74e34ed239a7f2453ff1505b6f12ba8ea6` | real `mongod` + real `mongosh`; source for the migration smoke |
| TCK runner | `nonodb-t18-tck:latest` built from `data/t18/tck-runner.Dockerfile` (base `python:3.13-slim-trixie`, `httpx==0.28.1`), digest `sha256:9b10bca38e22216a4a0f295d83966d8620508243ef9d6609a8b11f66a0d7e729` | pinned openCypher corpus at `677cbafa`, repo mounted read-only, `network_mode: none` |
| NonoDB daemon | `target/release/nonodb-daemon` built with `cargo +1.100.1 --locked`, SHA-256 `6c424500f47bd858bc915241103e22a3b3490e97a525483a82ed20973abd39dc` | `NONODB_MONGO_ADDR=0.0.0.0:27017`, socket on a bind mount |
| Network | `nonodb-t18` (isolated bridge) | published `127.0.0.1:37018` (mongod) and `127.0.0.1:37017` (NonoDB wire) only |

Reproduce: `scripts/t18_docker_acceptance.sh` (set `KEEP=1` to leave the lab
up). The script takes the lab down at the end and leaves the artifacts here.

## 1. openCypher TCK

- **Single store** (containerised runner, 874 selected scenarios):
  **859 pass / 0 known_gap / 15 unsupported**, pass rate **0.9828**,
  741 exclusions — identical to `docs/tck-baseline.json` (`total`, `counts`,
  and `tck_commit` all match; `data/t18/tck-compare.json` →
  `baseline_matches_single`). No threshold was read or written back.
- **10-shard collection: NOT_RUN.** The harness binds `nodes` to `edges` with
  `set_graph` before every query. The graph engine is store-backed:
  `Collection::set_graph_txn` resolves the edge collection in the root store
  and `GraphViewImpl::new` requires root-store node/edge collections; a logical
  sharded collection has no root-store `Collection`. Evidence
  (`data/t18/sharded-cypher.json`):
  - sharded `nodes` + sharded `edges` → `invalid_query: graph edge collection
    'edges_…' does not exist`;
  - sharded `nodes` + single-store `edges` → `set_graph` **returns success**
    but `cypher("MATCH (n) RETURN count(n)")` answers
    `invalid_query: graph is not configured for this collection`;
  - control: the same binding on single-store collections works
    (`{"c": 1}`).

  No sharded TCK pass rate is claimed, and no new FAIL list is fabricated
  (`data/t18/tck-compare.json` → `sharded.status = NOT_RUN` with the reason).
  The container log (`data/t18/tck-sharded-10.log`) shows the exact traceback.

## 2. MongoDB wire on a real 10-shard collection

PyMongo 4.10.1 against `mongodb://127.0.0.1:37017` (`data/t18/mongo-sharded.json`):
**21 PASS / 1 EXPECTED_ERROR / 0 FAIL / 22 probes**.

Covered: `hello`/`ping`; `listCollections` sharded metadata
(`shard_count=10`, `shard_key_field=_id`, `catalog_version`); `insert_many`
(60 docs, per-shard rows `[5,5,7,7,7,7,5,5,6,6]`, every shard non-empty);
`find`+`getMore` with `batchSize=7` in `_id` order; `killCursors` (killed
cursor → `getMore` code 43); **100/100 sharded cursors killed**; exact-`_id`
`update`/`findAndModify`; `multi:true` fan-out update and `limit:0` fan-out
delete; `count`/`distinct`/`aggregate` (`$match`+`$group`); aggregate cursor
paging by 6 + `killCursors`; `createIndexes`/`listIndexes`/`dropIndexes`
(`_id_`, `group_1`, `n_desc`); `collStats` (`count`, `shardCount=10`) and
`dbStats` (`objects=58`, `collections=2`, `dataSize=14580` — sharded + standard
in the same database); `drop` (catalog + shards removed, `listIndexes` code 26).

Typed errors: cross-shard single `update` (code 2 BadValue), sharded `upsert`
(code 2), `$text` (code 2 `unsupported_operation`), sessions/transactions
(`ConfigurationError`).

EXPECTED_ERROR: `$group` as the **first** aggregate stage needs a materialized
sidecar; on unsealed columnar buckets it returns code 1
(`group spec not materialized`). This is the documented columnar/`$group`
rule (`docs/sharding-backend-contract.md`), not a new sharded-only failure.
`$match`+`$group` is served and passes. Driver `count_documents` passes in the
same run (the filtered sidecar provides the `$group`), but on a fresh unsealed
collection it can hit the same documented limit until the sidecar exists.

## 3. Real `mongosh`

`mongo:7.0.14` `mongosh` from the pinned image, inside the isolated network,
against the NonoDB wire (`data/t18/mongosh.log`):
**14 PASS / 0 FAIL / 14 probes** — hello/ping, sharded `listCollections`,
`find().batchSize(5)` over getMore (40 docs in order), count/distinct/
`$match`+`$group`, kill cursor → code 43, 100/100 cursors killed, point writes,
multi-shard fan-out update/delete, index create/list/drop, `collStats`/
`dbStats`, and the four typed errors (cross-shard update, upsert, `$text`,
sessions).

## 4. Live MongoDB → NonoDB migration (10-shard target)

`scripts/nonodb-migrate.py --target-sharded 10 --skip-unsupported-indexes`
from `mongod` (source db `t18mig`) into NonoDB (`data/t18/migration.json`,
report `data/t18/migration.migrate.json`): **6 PASS / 0 FAIL**. Migrated
**125 documents in 3 collections**: users 60, orders 40, events 25; every
collection has 10 shards, exact count, matching `_id` set, per-shard rows
summing to the source count, and non-unique indexes translated (`age`, `at`,
`user+created`, `total`).

The unique non-`_id` index (`users.email`) is refused with the typed
`unsupported_operation` ("unique index is only supported on `_id`; other
fields would be local per shard"). The helper's documented
`--skip-unsupported-indexes` records it in `warnings` instead of dropping it
silently.

## Findings for the queue (not fixed here)

1. **`set_graph` silently succeeds on a sharded collection.** With sharded
   nodes + a single-store edge collection it returns a graph definition, but
   every Cypher call then answers `graph is not configured for this
   collection`. Either refuse sharded nodes at bind time or write the graph
   definition where the sharded read path looks. (T18/T27/TCK blocker.)
2. **`drop_database` leaves sharded collection names registered** in the root
   store. Reproduced while scripting the migration: create sharded `c1` in a
   database, `drop_database`, recreate the database, `create_sharded c1` →
   `collection_exists`; the migration helper then inserts into a catalog whose
   shards are gone and fails with `sharded collection 'c1' is missing shards
   0..9`. The acceptance run therefore restarts the daemon with a fresh data
   root before the migration step.
3. **Unsealed columnar `$group`** (documented) surfaces through common driver
   helpers (`count_documents`, first-stage `$group`) on a sharded collection
   too; the sharded compatibility page should say so next to the `aggregate`
   row (it currently describes only the mergeable-pipeline surface).

## T18b follow-up (fixed, 2026-12-13)

Findings 1 and 2 above are fixed fail-closed; the lab numbers in this file are
unchanged and were not re-measured after the fix.

1. `set_graph` on a sharded node collection bound to a *different* edge
   collection now returns `unsupported_operation` /
   `reason: sharded_graph_unsupported` naming the sharded collection, **before**
   success (no silent bind, no phantom root-store collection). A sharded
   collection bound to itself still serves the per-shard fan-out. The sharded
   TCK remains NOT_RUN and the full cross-collection sharded graph engine stays
   owned by T18/T27.
2. `drop_database` now evicts and closes every cached shard environment for the
   database and removes the shard catalogs/directories before deleting the
   database directory; recreate + `create_sharded` + insert serve only the new
   topology (no `collection_exists`, no `missing shards 0..9`).

Regression tests: `nonodb-daemon/tests/t18b_sharded_regressions.rs` (10-shard
fixture, three scenarios: refusal, self-sharded bind, drop + recreate).
