# T27 — client libraries on sharded collections

Generated `2026-12-12T15:52:06Z` on `wip/t35-typed-partials` at `e1129e099e17ec2b1497f7e8adb97ef1f67c4fb3`.

Real daemon `/home/docker/nono-ts-general/target/debug/nonodb-daemon`, 3-shard and 10-shard columnar fixtures, no live MongoDB.

## Counts

| Status | Rows |
|---|---:|
| PASS | 9 |
| EXPECTED_ERROR | 1 |
| NOT_RUN | 2 |
| FAIL | 0 |

## Rows

| id | surface | status | evidence | detail |
|---|---|---|---|---|
| PY-01 | python | PASS | scripts/t27_client_sharded.py | python T27 sharded smoke: ok (py_t27_1797090725112) |
| NODE-01 | node | PASS | client/node/sharded_smoke.js | node T27 sharded smoke: ok (node_sharded_1797090725442) |
| GO-01 | go | PASS | client/go/cmd/sharded-smoke | go T27 sharded smoke: ok (go_sharded_1797090725657958881) |
| RUST-01 | rust | PASS | cargo run -p nonodb-client --example sharded_smoke | rust T27 sharded smoke: ok (rust_sharded_1797090725966) |
| PAR-01 | parity | PASS | single.json == sharded.json (find, cursor, lookup, aggregate) | data/t27/behaviour/diff.txt |
| WRITE-1000 | routing | PASS | 10 shards, 1000 inserts, 1000/1000 read back in caller order; per-shard rows sum to 1000, every shard non-empty | per-shard rows [104, 104, 103, 103, 91, 91, 104, 104, 98, 98]; 0 missing, 0 duplicates |
| META-01 | metadata | PASS | collection_info: sharded/shard_count/shard_key/catalog_version | {"sharded": true, "shard_count": 10, "shard_key": "hash", "catalog_version": 1} |
| DUR-01 | durability | EXPECTED_ERROR | insert(full) visible after ack; multi-shard write_batch refused, count unchanged | unsupported_operation: sharded: write_batch not supported (cross_shard_atomicity_not_wired) |
| ERR-01 | errors | PASS | unsupported_operation in Python/Node/Go/Rust smokes (see language rows) | same code and message as HTTP |
| TCK-01 | TCK | NOT_RUN | docs/tck-baseline.json; no live MongoDB, driver or mongosh on this host | sharded tck-report.json not exercised |
| WIRE-01 | mongodb-wire | NOT_RUN | no live MongoDB driver/mongosh | sharded typed-error parity on the wire path not exercised; HTTP parity is ERR-01 |
| COV-01 | coverage | PASS | docs/clients.md sharded column: every supported entry maps to a language row | no supported entry without a test |

## Not run

- Live MongoDB TCK / real mongosh / driver: not present on this host; the sharded TCK comparison and MongoDB-wire typed-error parity are NOT_RUN.
- Browser or GUI E2E is out of scope for T27 (T17 row).
