# Per-query measurement ledger

Build commit: `7da432ad11018ffcf87e934f18b16273bd40472b`  
Daemon sha256: `053ec7cae9cb4f6a53afa8e9ae6138f0ae9559d1dbe36a0e09d663b20afc4106`

Every measured row stores the exact request on both sides. `query_sha256` must match before a ratio is admitted.

## Index parity

Status: **PASS**. Every explicit index on a 1M shard must also exist on the same 100M shard.

## Lane 1 — indexed and routed

### indexed_find_one

- collection: `docs`; lane: **1**; query hashes match: `True`
- 1M request: `{"coll": "docs", "filter": {"_id": "u0000002"}, "op": "find_one"}`
- 1M query sha256: `8611836a3338baf07688c7ed6a2fc09b772ccf94a5d0bc30e42ff7547ca1bd5f`
- 100M request: `{"coll": "docs", "filter": {"_id": "u0000002"}, "op": "find_one"}`
- 100M query sha256: `8611836a3338baf07688c7ed6a2fc09b772ccf94a5d0bc30e42ff7547ca1bd5f`
- 1M runs: `[0.897741, 0.775612, 0.889223]`; p50 `0.889223` ms; p95 `0.897741` ms
- 100M runs: `[0.992158, 0.938521, 0.76265]`; p50 `0.938521` ms; p95 `0.992158` ms
- ratio: `1.055`; budget 3.00x; verdict **PASS**
- explain plan: `shard-lookup`; shard: `0`; shard_key: `suffix`
- index: `{"fields": ["_id"], "primary": true}`; index_used: `True`; documents_scanned: `1`
- lane-1 accepted: `True`

### indexed_find

- collection: `docs`; lane: **1**; query hashes match: `True`
- 1M request: `{"coll": "docs", "filter": {"_id": "u0000002"}, "limit": 1, "op": "find"}`
- 1M query sha256: `7b2670e249387a2a209b70131d9a3b91eb09dc5c578d925c1ea6043737b120df`
- 100M request: `{"coll": "docs", "filter": {"_id": "u0000002"}, "limit": 1, "op": "find"}`
- 100M query sha256: `7b2670e249387a2a209b70131d9a3b91eb09dc5c578d925c1ea6043737b120df`
- 1M runs: `[0.847133, 0.764224, 0.738861]`; p50 `0.764224` ms; p95 `0.847133` ms
- 100M runs: `[0.752959, 0.743639, 0.771999]`; p50 `0.752959` ms; p95 `0.771999` ms
- ratio: `0.985`; budget 3.00x; verdict **PASS**
- explain plan: `shard-lookup`; shard: `0`; shard_key: `suffix`
- index: `{"fields": ["_id"], "primary": true}`; index_used: `True`; documents_scanned: `1`
- lane-1 accepted: `True`

### indexed_aggregate

- collection: `docs`; lane: **1**; query hashes match: `True`
- 1M request: `{"coll": "docs", "op": "aggregate", "pipeline": [{"$match": {"_id": "u0000002"}}, {"$group": {"_id": "$status", "n": {"$sum": 1}}}]}`
- 1M query sha256: `a012d5981557ed760b7f8378a9ebc7b51c7145c135fff3fc7637d7bd46000298`
- 100M request: `{"coll": "docs", "op": "aggregate", "pipeline": [{"$match": {"_id": "u0000002"}}, {"$group": {"_id": "$status", "n": {"$sum": 1}}}]}`
- 100M query sha256: `a012d5981557ed760b7f8378a9ebc7b51c7145c135fff3fc7637d7bd46000298`
- 1M runs: `[2.197196, 2.050783, 2.263623]`; p50 `2.197196` ms; p95 `2.263623` ms
- 100M runs: `[2.619433, 2.150309, 2.180424]`; p50 `2.180424` ms; p95 `2.619433` ms
- ratio: `0.992`; budget 3.00x; verdict **PASS**
- explain plan: `None`; shard: `None`; shard_key: `None`
- index: `null`; index_used: `None`; documents_scanned: `None`
- lane-1 accepted: `False`; reason: explain did not prove a routed primary-_id lookup

### indexed_sql

- collection: `docs`; lane: **1**; query hashes match: `True`
- 1M request: `{"coll": "docs", "op": "sql", "query": "SELECT * FROM docs WHERE _id = 'u0000002' LIMIT 1"}`
- 1M query sha256: `402ee257287e77deafdb6d6813f40ec3da09bb0e72a6e7e8461e0596d78632ee`
- 100M request: `{"coll": "docs", "op": "sql", "query": "SELECT * FROM docs WHERE _id = 'u0000002' LIMIT 1"}`
- 100M query sha256: `402ee257287e77deafdb6d6813f40ec3da09bb0e72a6e7e8461e0596d78632ee`
- 1M runs: `[1.143014, 0.969129, 0.899344]`; p50 `0.969129` ms; p95 `1.143014` ms
- 100M runs: `[1.049064, 1.02149, 1.061207]`; p50 `1.049064` ms; p95 `1.061207` ms
- ratio: `1.082`; budget 3.00x; verdict **PASS**
- explain plan: `None`; shard: `None`; shard_key: `None`
- index: `null`; index_used: `None`; documents_scanned: `None`
- lane-1 accepted: `False`; reason: explain did not prove a routed primary-_id lookup

## Lane 2 — scan

### scan_find_one

- collection: `docs`; lane: **2**; query hashes match: `True`
- 1M request: `{"coll": "docs", "filter": {}, "op": "find_one"}`
- 1M query sha256: `cbb5a9dfa67e6c5f182143bc55f65a157231d2967a1c75571ffc506ab5071d0c`
- 100M request: `{"coll": "docs", "filter": {}, "op": "find_one"}`
- 100M query sha256: `cbb5a9dfa67e6c5f182143bc55f65a157231d2967a1c75571ffc506ab5071d0c`
- 1M runs: `[0.928608, 0.77363, 0.848606]`; p50 `0.848606` ms; p95 `0.928608` ms
- 100M runs: `[48.894629, 48.663122, 48.681188]`; p50 `48.681188` ms; p95 `48.894629` ms
- ratio: `57.366`; budget 3.00x; verdict **FAIL**

### scan_find_limit_100

- collection: `docs`; lane: **2**; query hashes match: `True`
- 1M request: `{"coll": "docs", "filter": {}, "limit": 100, "op": "find"}`
- 1M query sha256: `b88a0808248f27916414f169e8208e0963e7c9efc77e7180e6b7f2a6ba377a24`
- 100M request: `{"coll": "docs", "filter": {}, "limit": 100, "op": "find"}`
- 100M query sha256: `b88a0808248f27916414f169e8208e0963e7c9efc77e7180e6b7f2a6ba377a24`
- 1M runs: `[1.249367, 1.302388, 1.190803]`; p50 `1.249367` ms; p95 `1.302388` ms
- 100M runs: `[55.006531, 55.253055, 56.306518]`; p50 `55.253055` ms; p95 `56.306518` ms
- ratio: `44.225`; budget 3.00x; verdict **FAIL**

### scan_count

- collection: `docs`; lane: **2**; query hashes match: `True`
- 1M request: `{"coll": "docs", "filter": {}, "op": "count"}`
- 1M query sha256: `6e9bcddc2a3124e09b63b442fa2f640220dc91461e3dee0707b4beced65d4ddb`
- 100M request: `{"coll": "docs", "filter": {}, "op": "count"}`
- 100M query sha256: `6e9bcddc2a3124e09b63b442fa2f640220dc91461e3dee0707b4beced65d4ddb`
- 1M runs: `[0.664611, 0.611402, 0.675827]`; p50 `0.664611` ms; p95 `0.675827` ms
- 100M runs: `[0.741459, 0.781996, 0.768212]`; p50 `0.768212` ms; p95 `0.781996` ms
- ratio: `1.156`; budget 3.00x; verdict **PASS**

### scan_find_limit_1

- collection: `docs`; lane: **2**; query hashes match: `True`
- 1M request: `{"coll": "docs", "filter": {}, "limit": 1, "op": "find"}`
- 1M query sha256: `13965622d9186d21c4ea645165d39f7231263dd58e9ae939a7dd921bad389db4`
- 100M request: `{"coll": "docs", "filter": {}, "limit": 1, "op": "find"}`
- 100M query sha256: `13965622d9186d21c4ea645165d39f7231263dd58e9ae939a7dd921bad389db4`
- 1M runs: `[0.914505, 0.871598, 0.885192]`; p50 `0.885192` ms; p95 `0.914505` ms
- 100M runs: `[49.759232, 50.136108, 48.669458]`; p50 `49.759232` ms; p95 `50.136108` ms
- ratio: `56.213`; budget 3.00x; verdict **FAIL**

### scan_find_limit_10

- collection: `docs`; lane: **2**; query hashes match: `True`
- 1M request: `{"coll": "docs", "filter": {}, "limit": 10, "op": "find"}`
- 1M query sha256: `7cd601f272519bf2c510dc3436f721daa4132e9e9574085cf9d19a6454eb8897`
- 100M request: `{"coll": "docs", "filter": {}, "limit": 10, "op": "find"}`
- 100M query sha256: `7cd601f272519bf2c510dc3436f721daa4132e9e9574085cf9d19a6454eb8897`
- 1M runs: `[0.96562, 0.863227, 0.832788]`; p50 `0.863227` ms; p95 `0.96562` ms
- 100M runs: `[49.234691, 49.43926, 54.790902]`; p50 `49.43926` ms; p95 `54.790902` ms
- ratio: `57.273`; budget 3.00x; verdict **FAIL**

### scan_find_limit_1000

- collection: `docs`; lane: **2**; query hashes match: `True`
- 1M request: `{"coll": "docs", "filter": {}, "limit": 1000, "op": "find"}`
- 1M query sha256: `53b423151056712481b3ae7f224708971b3c1c6c168d3bb65f2cbbbf473af293`
- 100M request: `{"coll": "docs", "filter": {}, "limit": 1000, "op": "find"}`
- 100M query sha256: `53b423151056712481b3ae7f224708971b3c1c6c168d3bb65f2cbbbf473af293`
- 1M runs: `[4.999473, 5.157232, 5.040759]`; p50 `5.040759` ms; p95 `5.157232` ms
- 100M runs: `[139.683573, 128.788941, 131.892862]`; p50 `131.892862` ms; p95 `139.683573` ms
- ratio: `26.165`; budget 3.00x; verdict **FAIL**

### scan_aggregate_group

- collection: `docs`; lane: **2**; query hashes match: `True`
- 1M request: `{"coll": "docs", "op": "aggregate", "pipeline": [{"$group": {"_id": "$status", "n": {"$sum": 1}}}]}`
- 1M query sha256: `eaedf48e13f5f32f2e229b1449863b5fd34e6165d8bf3bbdccf3ffcaf2d95b66`
- 100M request: `{"coll": "docs", "op": "aggregate", "pipeline": [{"$group": {"_id": "$status", "n": {"$sum": 1}}}]}`
- 100M query sha256: `None`
- 1M runs: `[2.347981, 2.254857, 2.231407]`; p50 `2.254857` ms; p95 `2.347981` ms
- 100M extrapolated: `225.486` ms; formula: `2.254857 ms / 1000000 docs * 100000046 docs`
- ratio: `None`; budget 3.00x; verdict **EXTRAPOLATED**

## Lane 3 — declined

- `timeseries` — docs is a columnar collection, not a time-series collection; a time-series lane needs a separate fixture.
- `cypher_indexed` — sharded Cypher has no index-aware explain plan, so no routed indexed lane can be proven.
- `scan_cypher` — the 1M/100M docs fixtures have no graph definition configured, so the Cypher lane needs a separate graph fixture.
- `sql_indexed_router` — explain_sql does not expose shard routing, so the SQL row is reported as scan/lane 2 only.
- `scan_sql_count` — sharded SQL count(*) injects a $project stage that the shard merger rejects; SQL point lookup is measured in lane 1.
- `gate-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `gate-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `gate-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `gate-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `gate-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s01-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s01-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s01-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s01-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s01-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s01-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s01-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s01-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s01-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s01-010` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s02-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s02-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s02-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s02-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s02-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s02-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s02-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s02-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s03-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s03-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s03-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s03-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s03-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-010` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-011` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-012` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-013` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-014` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-015` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-016` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-017` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-018` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-019` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-020` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s04-021` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-010` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-011` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-012` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-013` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-014` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-015` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-016` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-017` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-018` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s05-019` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s06-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s06-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s06-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s06-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s06-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s07-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s07-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s07-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s07-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s07-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s07-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s07-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s07-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s07-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s07-010` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s07-011` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s07-012` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-010` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-011` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-012` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-013` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-014` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-015` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s08-016` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s09-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s09-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s09-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s09-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s09-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s09-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s09-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s09-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s09-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s09-010` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s10-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s10-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s10-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s10-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s10-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s10-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s10-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s10-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s10-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s10-010` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s10-011` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s10-012` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-010` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-011` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-012` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-013` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s11-014` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s12-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s12-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s12-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s12-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s12-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s12-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s12-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s12-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s12-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s12-010` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s12-011` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s12-012` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s13-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s13-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s13-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s13-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s13-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s13-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s13-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s13-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s13-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-010` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-011` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-012` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-013` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-014` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-015` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-016` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-017` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-018` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-019` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-020` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-021` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-022` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-023` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-024` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-025` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-026` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-027` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-028` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-029` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s14-030` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s15-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s15-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s15-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s15-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s15-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s15-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s15-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s15-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s16-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s16-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s16-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s16-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s16-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s16-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s16-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s16-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s16-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s16-010` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-001` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-002` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-003` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-004` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-005` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-006` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-007` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-008` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-009` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-010` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-011` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-012` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `s17-013` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cli-backup` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cli-compact` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cli-import` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cli-inspect` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cli-restore` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cli-verify` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-allshortestpaths` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-call` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-distinct` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-gds-connectedcomponents-stream` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-gds-degree-stream` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-gds-degreedistribution-stream` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-gds-kcore-stream` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-gds-labelpropagation-stream` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-gds-nodesimilarity-stream` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-gds-pagerank-stream` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-limit` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-match` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-optional-match` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-order-by` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-return` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-shortestpath` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-skip` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-unwind` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-where` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-cypher-with` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-sql-delete` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-sql-explain` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-sql-insert` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-sql-select` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-sql-update` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-vault-create-collection` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-vault-delete` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-vault-find` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-vault-history` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-vault-insert` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-vault-ttl` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.
- `x-vault-update` — not re-measured under the three-lane ledger; the legacy matrix timing remains only in row-timings.json and is not a lane ratio.

