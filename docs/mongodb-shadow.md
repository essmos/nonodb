# MongoDB wire shadow mode

The MongoDB wire listener has an opt-in prototype mode for validating a
migration before cutting traffic over. Reads still come from NonoDB. Write
commands are also sent to a MongoDB server, and each result is appended to a
JSONL diff report.

This is intentionally a prototype, not a production proxy. It is useful for
finding behavioral differences while the real application exercises the new
database.

## Enable

Run the daemon with a MongoDB wire listener and a shadow upstream:

```bash
export NONODB_MONGO_ADDR=127.0.0.1:37017
export NONODB_MONGO_SHADOW_URL='mongodb://127.0.0.1:27017'
export NONODB_MONGO_SHADOW_LOG='/var/log/nonodb/mongo-shadow.jsonl'
# optional: read comparison cadence and sample size
export NONODB_MONGO_SHADOW_COMPARE_EVERY=100   # 0 disables the comparison
export NONODB_MONGO_SHADOW_COMPARE_SAMPLE=1000
# optional: override the documented 3 s per-request timeout
export NONODB_MONGO_SHADOW_TIMEOUT_MS=3000
```

Point the application's MongoDB driver at the NonoDB listener as usual. Shadow
mode is disabled when `NONODB_MONGO_SHADOW_URL` is unset.

The upstream must be reachable without authentication and without TLS. The
prototype does not support credentials, SRV resolution, replica-set discovery,
or failover.

## What happens

For successful `insert`, `update`, `delete`, `findAndModify`, `createIndexes`,
`dropIndexes`, `create`, and `drop` commands, NonoDB serves the request first.
The original command is then sent to MongoDB with the same database name. The
NonoDB reply is returned to the client.

The report contains one JSON object per attempted shadow write:

```json
{
  "command": "update",
  "database": "app",
  "collection": "users",
  "outcome": "compared",
  "diff": [],
  "mismatch": false,
  "nonodb": {"ok": 1.0, "n": 1, "nModified": 1},
  "mongodb": {"ok": 1.0, "n": 1, "nModified": 1},
  "timeout_ms": 3000,
  "elapsed_ms": 4,
  "lag_ms": 4
}
```

A non-empty `diff` lists reply fields that differ (`ok`, `n`, `nModified`,
`deleted`, `upserted`, `writeErrors`, or `writeConcernError`). Transport and
handshake failures are logged with `outcome: "error"` and the measured
`elapsed_ms`; the per-request timeout is `NONODB_MONGO_SHADOW_TIMEOUT_MS`
(3 s by default) and is reported as the numbers `timeout_ms`/`elapsed_ms`,
never as "up to three seconds". Document bodies are not written to the report.

Reads are never served from MongoDB. If the two stores diverge, the application
continues to see the NonoDB view.

## Sharded collections

On a sharded collection a write can be **partial** and a DDL command fans out,
so the report carries the fan-out shape instead of collapsing it:

| Entry `outcome` | When | Key fields |
|---|---|---|
| `compared` | write/DDL reached MongoDB | `diff`, `mismatch`, `lag_ms`, `elapsed_ms` |
| `partial` | NonoDB returned `partial_commit` (some shards committed, some failed) | `written_shards`, `failed_shards` (with per-shard code/message), `divergent: true`, `forwarded: false` |
| `ddl` | `createIndexes`/`dropIndexes`/`create`/`drop` on `N` shards | `operations` (`N` rows, one per shard, each with a status), `written_shards`, `failed_shards`, `divergent`, `forwarded` |
| `unsupported` | a sharded-unsupported operation | `operation`, `code`, `group`, `mismatch: false` (never a `diff`) |
| `read_compare` | periodic count/checksum comparison | `nonodb`/`mongodb` `{count, checksum, sampled}`, `identical`, `differences`, `skipped: false` |
| `nonodb_error` | another typed NonoDB rejection on a sharded collection | `code`, `error` |
| `error` | shadow transport/timeout failure | `error`, `timed_out`, `timeout_ms`, `elapsed_ms` |

Rules the report follows on sharded collections:

1. **A partial write is named, not skipped.** A write that committed on seven
   shards and failed on three produces one entry whose `written_shards` lists
   the seven and whose `failed_shards` names the three with their typed code.
   The entry has `divergent: true`, `forwarded: false`, and **no `skipped`
   field**: a partial commit is never collapsed into a one-line skip and is
   never forwarded to MongoDB.
2. **DDL fans out.** `createIndexes`, `dropIndexes`, `create` and `drop` are
   represented as `N` per-shard operations. A `createIndexes` that succeeded on
   nine of ten shards is ten rows, one of them `failed`, with
   `divergent: true` and `forwarded: false`; MongoDB is not given one index for
   a change that covers only part of NonoDB.
3. **A read comparison exists.** Every `NONODB_MONGO_SHADOW_COMPARE_EVERY`
   shadowed writes (`1` compares every write) the daemon reads the merged
   sharded collection — cross-shard count plus a stable checksum over a
   deterministic `_id`-sorted sample — and reads the same count and sample from
   MongoDB with the same `count`/`find` commands. A difference is an
   `outcome: "read_compare"` entry with `divergent: true`; it is never silently
   skipped (an unreachable upstream is an `error` entry with a number). This is
   what makes sharded merge/sort/fan-out bugs visible, which a write-only
   comparison cannot see.
4. **Unsupported operations are not diffs.** When a sharded command returns a
   typed `unsupported_operation`/`cross_shard` error, the shadow records
   `outcome: "unsupported"` with that code and `mismatch: false`. A command the
   wire listener does not implement is recorded the same way. The classifier
   table (`UNSUPPORTED_ON_SHARDED`, 20 command/stage shapes) is consulted only
   on that error path to name the group; it is a classification table, not the
   live support matrix. A surface the native sharded path now serves (for
   example `write_batch`, `sql`, or `explain`) is therefore never relabeled as
   unsupported when it succeeds. None of these typed refusals can appear as a
   MongoDB mismatch in the report.
5. **The timeout is per request and measured.** Each shadow round trip is
   limited to `NONODB_MONGO_SHADOW_TIMEOUT_MS` and reports `elapsed_ms` as a
   number; the report never says "up to".

### Surfaces the shadow can label as unsupported

The classifier covers `write_batch`, `sql`, `explain`, aggregate `$out`,
`$merge`, `$facet`, `$graphLookup`, `$setWindowFields`, `$geoNear`,
`$unionWith`, `$lookup`, `$planCacheStats`, `$indexStats`, `$collStats`,
`$currentOp`, `$changeStream`, and `$text` in `find`, `update`, `delete` and
`count` — 20 shapes in `nonodb-daemon/src/mongo_shadow.rs`. It is broader than
the live sharded guard in `nonodb-daemon/src/sharding.rs`, so it labels only a
command that actually failed; it never turns a successful supported command
into an `unsupported` entry.

## Acceptance status

| Check | State | Evidence |
|---|---|---|
| Partial write on 3 of 10 shards names written/failed shards, 0 `skipped`, not forwarded | **PASS** | `nonodb-daemon/tests/sharded_shadow.rs::partial_write_on_three_of_ten_shards_is_named_and_not_forwarded` |
| Read comparison count+checksum, divergent on a sharded read bug, 0 silent skips | **PASS** | `::read_comparison_compares_count_and_checksum_and_sees_a_sharded_read_bug` |
| DDL fan-out as `N` operations, partial DDL divergent and not forwarded | **PASS** | `::create_indexes_fans_out_to_ten_operations_and_partial_ddl_is_divergent`, `::clean_create_indexes_is_ten_written_operations_and_forwards_once`, `::drop_on_ten_shards_is_reported_as_ten_operations` |
| 20 classifier surfaces produce typed codes, 0 reported as mismatches | **PASS** | `mongo_shadow::tests::twenty_unsupported_surfaces_classify_with_typed_codes`, `::unsupported_text_search_is_typed_not_a_mongodb_mismatch` |
| Timeout reported as a measured number | **PASS** | `::per_request_timeout_is_reported_as_measured_numbers` |
| Shadow count/checksum = NonoDB after **1,000,000** writes, lag measured | **NOT_RUN** | Owner T13d/T18. Number: 0 of 1,000,000 shadowed writes measured. The 540-document acceptance (`::acceptance_count_and_checksum_match_and_lag_is_measured`) proves the mechanism at a size the host can afford. A real `mongod` is now available through the T18 Docker lab (`data/t18/docker-compose.yml`, `mongo:7.0.14`), so the old “no MongoDB upstream” blockers no longer apply; the 1M shadow run and the 1.20x p95 overhead gate were still not executed. Run the 1M row against that lab and `data/comparable-1m` (see below). |

To run the 1M acceptance: start MongoDB, set `NONODB_MONGO_SHADOW_URL`,
`NONODB_MONGO_SHADOW_LOG`, `NONODB_MONGO_SHADOW_COMPARE_EVERY=0` while writing,
push 1,000,000 documents into a 10-shard collection, then set
`NONODB_MONGO_SHADOW_COMPARE_EVERY=1`, perform one shadowed write, and read the
`read_compare` entry: `nonodb.count`/`checksum` must equal
`mongodb.count`/`checksum`, and `elapsed_ms` is the measured lag. The 1.20x p95
overhead gate is likewise unmeasured (NOT_RUN) without the upstream.

## Limits

- The upstream connection is synchronous per write; a slow or unavailable
  MongoDB can add the configured shadow timeout (3 s) to a request.
- No authentication, TLS, SRV, replica-set routing, retries, or failover.
- No sessions, transactions, change streams, or `dropDatabase` mirroring.
- No reverse direction: writes made directly to MongoDB are not copied back.
- Reply comparison is intentionally shallow; it compares command result fields
  and the sampled read (count + checksum), not the complete database state.
- The read comparison sample is `_id`-sorted so both sides see the same
  documents; it is not a random sample.
- The mode does not replace backups, migration verification, or a tested cutover
  plan. Use `scripts/nonodb-migrate.py` for the bulk copy and this mode only for
  observation during a rehearsal.

## Test

`scripts/mongo_shadow_test.py` starts a temporary daemon, performs PyMongo CRUD,
checks both databases, and validates the diff report. It is part of the MongoDB
compatibility CI job. The test daemon sets `NONODB_AGGREGATE_ALLOW_SCAN=1`
because PyMongo's `count_documents` runs a leading `$group` and the implicit
one-shard columnar collection has open row buckets; this is the documented
general-scan escape hatch used by the harness, not a product default.
