# T27 — MongoDB-wire evidence on sharded collections

The two T27 rows that were NOT_RUN in `t27-acceptance.{json,md}` ("live MongoDB
TCK" and "MongoDB wire typed-error parity") were measured on 2026-12-13 in the
Docker lab. The artifacts live in [`data/t18/`](../t18/) because the lab is
shared with T18:

| Row | Result | Artifact |
|---|---|---|
| PyMongo 4.10.1 on a real 10-shard collection (CRUD, cursors, indexes, stats, typed errors) | 21 PASS / 1 EXPECTED_ERROR (documented `$group` sidecar rule) / 0 FAIL | `data/t18/mongo-sharded.json` |
| real `mongosh` from `mongo:7.0.14` (same surface) | 14 PASS / 0 FAIL | `data/t18/mongosh.log` |
| live `mongod` -> 10-shard NonoDB target migration | 125 documents / 3 collections, 6/6 PASS | `data/t18/migration.json` |
| openCypher TCK in sharded mode | NOT_RUN (graph engine is store-backed; a sharded collection cannot be bound) | `data/t18/sharded-cypher.json`, `data/t18/tck-compare.json` |

Full commands, pins and findings: [`data/t18/t18-acceptance.md`](../t18/t18-acceptance.md).
No threshold or acceptance number in `t27-acceptance.json` was changed.
