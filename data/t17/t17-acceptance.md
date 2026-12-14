# T17 — acceptance run (CLI / GUI / clients / limits / monitoring)

Generated `2026-12-12T14:46:54Z` on `wip/t35-typed-partials` at `a6118415389850aa5095de92c064e41194f2b7db`.
Real-surface run against `target/debug/nonodb-daemon` and `target/debug/nonodb-cli`
with a 3-shard columnar fixture plus one single collection for parity rows.

## Counts

| Status | Rows |
|---|---:|
| PASS | 38 |
| EXPECTED_ERROR | 5 |
| NOT_RUN | 3 |
| DEFERRED | 1 |
| FAIL | 0 |
| **Total** | **47** |

## Rows

| id | surface | status | evidence | detail |
|---|---|---|---|---|
| FIX-01 | fixture | PASS | docs: 3 shards, 40 rows; single: 40 rows | built through the daemon API, not a second sharding implementation |
| CLI-01 | CLI | PASS | nonodb-cli ping | {   "ok": true } |
| CLI-02 | CLI | PASS | nonodb-cli capabilities | {   "api": {     "http_json": true,     "mongodb_wire": true,     "native_clients": [       "python",       "node",       "rust",       "go"     ],     "sql": true   },   "features": {     "aggregation": {       "convers |
| CLI-03 | CLI | PASS | nonodb-cli collections | {   "collection_info": [     {       "catalog_version": 3,       "columnar": {         "bucket_max_bytes": 65536,         "bucket_max_docs": 64,         "compression": "max",         "storage": "segment"       },       " |
| CLI-04 | CLI | PASS | nonodb-cli count docs | {   "count": 40 } |
| CLI-05 | CLI | PASS | nonodb-cli find docs {} --limit 5 | [   {     "_id": "d03",     "g": "g0",     "n": 3,     "txt": "word3"   },   {     "_id": "d04",     "g": "g1",     "n": 4,     "txt": "word4"   },   {     "_id": "d08",     "g": "g2",     "n": 8,     "txt": "word3"   }, |
| CLI-06 | CLI | PASS | nonodb-cli exec {"op": "list_text_indexes", "coll": "docs"} | {   "ok": true,   "result": {     "text_indexes": [       "txt"     ]   } } |
| CLI-07 | CLI | PASS | nonodb-cli map | {   "free_bytes": 1073684480,   "map_size": 1073741824,   "page_size": 4096,   "used_bytes": 57344 } |
| CLI-08 | CLI | PASS | nonodb-cli quota | {   "database": "default",   "limits": {},   "soft_limit_percent": 80,   "status": "ok",   "usage": {     "data_bytes": 16384,     "history_bytes": 0,     "index_bytes": 0,     "sidecar_bytes": 3676   },   "warnings": [] |
| CLI-09 | CLI | PASS | nonodb-cli search-all docs --query word1 --limit 3 | {   "candidate_count": 8,   "mode": "lexical",   "results": [     {       "_id": "d01",       "_score": 0.01639344262295082,       "_sources": {         "lexical:txt": {           "rank": 1,           "score": 1.38629436 |
| CLI-10 | CLI | PASS | nonodb-cli exec {"op": "aggregate", "coll": "docs", "pipeline": [{"$match": {"n": {"$gte": 38}}}]} | {   "ok": true,   "result": {     "results": [       {         "_id": "d38",         "g": "g2",         "n": 38,         "txt": "word3"       },       {         "_id": "d39",         "g": "g0",         "n": 39,         " |
| LIM-01 | limits | PASS | doc size: single 413/document_too_large == sharded 413/document_too_large |  |
| LIM-02 | limits | PASS | lookup 10,001 values: single 400/invalid_query == sharded 400/invalid_query |  |
| LIM-03 | limits | PASS | request body >4 MiB: single 413 == sharded 413 |  |
| LIM-04 | limits | PASS | search limit 5,000 clamps identically: single 8 == sharded 8 rows |  |
| LIM-05 | limits | EXPECTED_ERROR | 65 shards -> 507/shard_limit (max_shards=64), no collection created |  |
| LIM-06 | limits | EXPECTED_ERROR | suffix key without allow-flag -> 400/invalid_query |  |
| LIM-07 | limits | EXPECTED_ERROR | cross-shard write_batch -> 400/unsupported_operation; single -> 200 ok |  |
| CAP-01 | capabilities | PASS | features.sharding.enabled=true, max_shards=64 |  |
| CAP-02 | capabilities | PASS | sharding_capability(find) -> supported |  |
| CAP-03 | capabilities | EXPECTED_ERROR | sharding_capability(watch) -> 400/unsupported_operation |  |
| MON-01 | monitoring | PASS | /readyz 200, /readyz/write 200 with 3/3 shards open |  |
| MON-02 | monitoring | PASS | Prometheus /metrics/prometheus exports nonodb_shard_rows/ready/skew for default/docs/* (writable is only probed by /readyz/write) |  |
| MS-01 | clients | PASS | scripts/t17_client_sharded.py | python sharded smoke: ok (py_sharded_1797086813396) |
| MS-02 | clients | PASS | client/node/sharded_smoke.js | node sharded smoke: ok (node_sharded_1797086813591) |
| MON-03 | monitoring | PASS | missing shard: /readyz 503, /readyz/write 503, failing shard named docs#1 |  |
| MON-04 | monitoring | PASS | per-shard metrics still scrape while one shard is missing |  |
| MON-05 | monitoring | PASS | list_collections health degraded, shards_missing=1 |  |
| CLI-11 | CLI | PASS | nonodb-cli inspect /tmp/nonodb-t17-ij4dp3x9/data | data: /tmp/nonodb-t17-ij4dp3x9/data/default collections: 5   __nonodb_control: 1 docs (standard)   docs: 40 docs (sharded columnar, 3 shards: 0 buckets, 1710 data bytes, 1710 open, 0 sealed)   single: 42 docs (standard) |
| CLI-12 | CLI | PASS | nonodb-cli verify /tmp/nonodb-t17-ij4dp3x9/data --json | {   "path": "/tmp/nonodb-t17-ij4dp3x9/data/default",   "schema_version": 1,   "collections": {     "docs": {       "documents": 40,       "bytes": 1710,       "indexes": [],       "text_indexes": [         "txt"       ], |
| CLI-13 | CLI | PASS | nonodb-cli shard-repair /tmp/nonodb-t17-ij4dp3x9/data/default docs --json | {   "activated_building": false,   "catalog_version_after": 3,   "catalog_version_before": 3,   "cleared_repair_required": false,   "name": "docs",   "removed_temp_files": 0,   "repaired": false,   "shards_present": 3,   |
| CLI-14 | CLI | PASS | nonodb-cli backup /tmp/nonodb-t17-ij4dp3x9/data /tmp/nonodb-t17-ij4dp3x9/backup | single: default (2 collections, 42 documents) shard: docs/shard-0000 (13 documents) shard: docs/shard-0001 (13 documents) shard: docs/shard-0002 (14 documents) sharded: docs (catalog v3, 3 shards, 40 documents) database: |
| CLI-15 | CLI | NOT_RUN | verify-backup on a whole-root backup manifest: rejected (missing field `data_file`); single-collection backup trees only | nonodb-cli: invalid query: invalid /tmp/nonodb-t17-ij4dp3x9/backup/manifest.json: missing field `data_file` at line 123 column 1  |
| CLI-16 | CLI | PASS | restore --verify + inspect restored root | data: /tmp/nonodb-t17-ij4dp3x9/restored/default collections: 5   __nonodb_control: 1 docs (standard)   docs: 40 docs (sharded columnar, 3 shards: 0 buckets, 1710 data bytes, 1710 open, 0 sealed)   single: 42 docs (standa |
| CLI-17 | CLI | PASS | shard-add 3->4 shards (real binary) |  |
| CLI-18 | CLI | EXPECTED_ERROR | shard-resume with no interrupted reshard -> typed error | nonodb-cli: invalid query: collection `docs` has no interrupted reshard to resume  |
| CLI-19 | CLI | PASS | shard-rollback 4->3 shards (real binary) | {   "catalog_version_after": 14,   "catalog_version_before": 13,   "moved_documents": 10,   "name": "docs",   "operation": "rollback",   "phase": "complete",   "resumed": true,   "routing_epoch_after": 1,   "routing_epoc |
| GUI-01 | GUI | PASS | gui/tests/*:: flat list_collections + health parser | npm test (node --experimental-strip-types) |
| GUI-02 | GUI | PASS | gui/tests/*:: nested shard_stats/shard_list parser | npm test (node --experimental-strip-types) |
| GUI-03 | GUI | PASS | gui/tests/*:: max_shards fallback == daemon 64 | npm test (node --experimental-strip-types) |
| GUI-04 | GUI | PASS | gui/tests/*:: sharded create honours TTL/history | npm test (node --experimental-strip-types) |
| GUI-05 | GUI | PASS | gui/tests/*:: single create keeps TTL on create | npm test (node --experimental-strip-types) |
| GUI-06 | GUI | PASS | gui/tests/*:: replication status parser | npm test (node --experimental-strip-types) |
| GUI-07 | GUI | DEFERRED | docs/gui.md + .pi/TODO-FUTURE.md | browser E2E (click-through) for sharded pages: 0 runs; parser/render unit tests only |
| PAR-01 | limits-parity | PASS | missing-index search code invalid_query |  |
| TCK-01 | TCK | NOT_RUN | docs/tck-baseline.json; T18 residual note; no live MongoDB, driver, or real mongosh on this host | sharded tck-report.json / Rust-Python-Node-Go drivers / real mongosh were not exercised |
| MON-06 | monitoring | NOT_RUN | deploy/prometheus-alerts.yml | partial-commit alert rules were not evaluated against a live Alertmanager |

## Not run

- TCK / live MongoDB: no mongod or MongoDB TCK fixture on this host; real mongosh and a driver were not exercised.
- GUI browser E2E: no browser harness in this session; parser/render unit tests only.
- Prometheus alert rules were not evaluated against a live Alertmanager.

## Notes

- missing text index: single 400/invalid_query vs sharded 400/invalid_query
