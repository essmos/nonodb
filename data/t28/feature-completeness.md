# T28 — feature completeness on sharded

Generated 2026-12-12T15:58:44Z on `wip/t35-typed-partials` at `a9132e5f342b1ac9c588951690fe689970cfdc23`.

| Status | Rows |
|---|---:|
| PASS | 12 |
| EXPECTED_ERROR | 1 |
| NOT_RUN | 3 |
| DEFERRED | 1 |
| FAIL | 0 |
| **Total** | **17** |

## Rows

| id | feature | status | evidence | owner/reason |
|---|---|---|---|---|
| FIX-01 | fixture | PASS | 10 shards, 1 routing epoch, 2200 documents per store |  |
| CAP-01 | capabilities | PASS | features.sharding.enabled=true, max_shards=64, 95 operation verdicts, 8 unsupported |  |
| CAP-02 | capabilities | PASS | sharding_capability matched capabilities for 95/95 operations, 0 discrepancies (8 typed refusals named an owner) |  |
| CAP-03 | capabilities | PASS | boolean flags agree with the operation table; auto_index is true for sharded logical collections; global_revision_ids remains false; backup/restore sharded flags are true |  |
| TTL-01 | ttl | PASS | sharded read: 0 expired leaked / 1000 alive visible / 200 parity rows; expected 1000 alive |  |
| TTL-02 | ttl | PASS | sharded count: expired=0, alive=1000, false hides=0 |  |
| TTL-03 | ttl | PASS | single: 0 expired leaked / 1000 alive visible; sharded == single |  |
| SEARCH-01 | search | PASS | search 'term1': sharded and single returned the same 67 ids (0 duplicates, 0 missing) |  |
| AGG-01 | aggregate | PASS | $group/$sort over 200 rows: sharded == single for 4 groups (0 discrepancies) |  |
| IDX-01 | indexes | PASS | index_status reports 10/10 shards and the text index on 10/10 shards |  |
| GUARD-01 | unsupported features | EXPECTED_ERROR | 4 operations refused with the typed reason and owner (watch/prune_stream/subscriptions/events -> T10) |  |
| BACKUP-01 | backup/restore | PASS | reused committed T17 artifact: CLI-14 backup of 3 shards (13/13/14 documents) PASS, CLI-16 restore --verify PASS |  |
| GUI-01 | gui | PASS | npm test: # pass 14; capability-driven search/aggregate/watch/subscriptions/unique label assertions included |  |
| AUTO-01 | auto-index | NOT_RUN | nonodb-daemon/src/auto_index.rs still has no sharded branch | T28: automatic index creation/cleanup on 10 shards not implemented or measured |
| REV-01 | revisions | NOT_RUN | per-shard collection revision ids; catalog has no global revision counter | T28: global revision uniqueness and collection retention across shards not implemented |
| GUI-02 | gui | DEFERRED | no browser harness on this host; Node parser/render tests only | T28/T17: browser click-through E2E for sharded pages (0 runs) |
| AUTH-01 | auth/quota | NOT_RUN | T17 CLI-08 quota + T26 84b1c79 per-shard map limits cover single-collection paths | T26: collection-scoped auth/quota parity on a sharded collection not re-probed here |

## Not run / deferred

- `AUTO-01` auto-index — T28: automatic index creation/cleanup on 10 shards not implemented or measured
- `REV-01` revisions — T28: global revision uniqueness and collection retention across shards not implemented
- `GUI-02` gui — T28/T17: browser click-through E2E for sharded pages (0 runs)
- `AUTH-01` auth/quota — T26: collection-scoped auth/quota parity on a sharded collection not re-probed here
