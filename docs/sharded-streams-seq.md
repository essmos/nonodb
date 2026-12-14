# Sharded streams: the global `_seq`, and what is not wired yet

This page records the design decision T10 needed before any sharded stream could
be delivered, and the exact boundary of the slice that now works. It is a
description of the implementation, not a promise: everything listed under
*Not wired* is refused with a typed error today.

## The decision: one pinned offset store

`_seq` is one number per stream, allocated in the **root store's `META_DB`** of the
database. That store is never sharded: it is the same environment that already
holds `_streams`, `_stream_groups` and `_stream_leases`, and `create_sharded`
forbids sharding a metadata collection. A sharded collection keeps only its
*documents* in the per-shard environments; the log's identity, ordering and
ownership stay in one place.

The same store is where the job queue lives: `_jobs` and `_webhook_deliveries`
are pinned collections, never sharded, because their claim is one index range and
their lease must name one owner (see
[Background jobs](workers.md#sharded-databases-_jobs-is-pinned)).

That store holds four keys per stream (`<name>` is the stream name, which is the
collection name in this release):

| key | meaning |
| --- | --- |
| `stream:next:<name>` | allocation counter: the highest offset ever handed out |
| `stream:pending:<name>` | offsets allocated but not yet proven to exist on a shard |
| `stream:published:<name>` | **deliverable head**: the highest contiguous offset known to be stored |
| `stream:gaps:<name>` | count of offsets abandoned because their shard write did not land |

Keys are written in the same transaction as the check that reads them, so two
concurrent shard writers can never receive the same offset.

### `_seq` is not the replication sequence

The replication log's sequence (`REPLICATION_SEQ_KEY`, T50/T50b) is per shard and
stays per shard: it numbers that shard's replication stream entries. Stream
`_seq` is allocated by the root store and never derived from a replication entry.
The two numbers are never compared, substituted or converted. A replica that
applies a sharded stream write applies the document with its `_seq` verbatim
(`observe_stream_seq_in` already raises the local counter), so a promoted replica
cannot reissue an offset.

### Why a watermark and not just the counter

Reserving an offset and storing its document are two transactions in two
different LMDB environments. So the allocation order is not the commit order:

* if offset 5 lands before offset 4, a consumer that read up to 5 would never see
  4 again — a silently lost event;
* if a shard write fails after the reservation, the counter has moved but no
  document exists.

The published watermark is the answer to both. A claim range may never exceed it,
and the watermark only advances over a contiguous prefix of proven offsets:

1. **reserve** — one root transaction: `next += 1`, append to `pending`;
2. **write** — the document (carrying that `_seq`) is written to its shard;
3. **publish** — one root transaction: drop the reservation, advance `published`
   while `published + 1` is not pending.

On the failure path the daemon does not guess: a shard write error can still have
committed (a batch is committed per shard), so it asks the shards whether a
document with that `_seq` exists. Found → publish. Not found → abandon and count
a gap. An unreadable shard is not proof of absence, so the reservation is left
pending and the watermark stalls — visible as lag — instead of losing an event.

**Cost, stated plainly:** a sharded streamed write is three transactions (two
root, one shard) instead of one, and a failed write adds one fan-out `_seq` probe.
A single-store stream is unchanged: there, allocation and document live in one
transaction and the published watermark is not consulted.

**A hole is a hole.** An abandoned offset is never reused, so a `_seq` sequence
can contain gaps when a shard write genuinely failed. `stream_stats` reports
`allocated_seq` and `seq_gaps` next to `head_seq` so the difference is visible.
This is why the T10 acceptance criterion "0 gaps over 1 000 000 events" is not
claimed here: the truthful statement is one strictly increasing order with no
inversions and no duplicates, and holes only from rejected writes.

## What works

* `create_stream` on a sharded collection: the definition and counter stay in the
  pinned store, and the `_seq` index is built on **every** shard.
* Sharded `insert`, `insert_many` and single-op `write_batch`: reserve → shard
  write → publish, so every document of a streamed sharded collection carries an
  offset from the one global counter.
* `watch` in consumer-group mode (`mode: "group"` or `group: ...`) on a sharded
  stream: the claim is a **global** `[from_seq, to_seq]` bounded by the published
  watermark; each shard returns the part of the range it owns and the pages are
  merged by `_seq`; the lease and `committed_seq` live in the pinned store. A
  global range that spans several shards is therefore one lease and one commit,
  not one per shard.
* `commit_stream_group`, `nack_stream_group`, group create/reset/delete, dead
  letters and retry are unchanged: they only touch pinned metadata.
* Reserved field: `_seq` supplied by an insert, an update or a find-and-modify is
  rejected with `invalid_query` **before** any shard is touched (0 documents
  stored); updates that would rewrite or remove it are rejected the same way.
* `timeout_ms` on a group stream now bounds the whole stream, including the time
  spent holding a claimed lease.

## Not wired (fail-closed, with the exact reason)

| surface | behaviour today | reason |
| --- | --- | --- |
| `watch` on a sharded data collection without group mode | non-live document watch by default (`_id` order over the collection's documents); with automatic events enabled it is rewritten to logical `_events` + `payload.coll` | the single-store contract does not require events; an explicitly configured event collection uses the ordered logical outbox and its event `_id` resume token |
| `prune_stream` on a sharded stream | `unsupported_operation`, `reason: sharded_stream_prune_not_wired` | retention must prune a contiguous prefix of the **merged** order and stop at one global boundary; a per-shard walk can delete a fresh event on one shard while stopping early on another |
| `write_batch` with more than one op on a **multi-shard** catalog | `unsupported_operation`, `reason: cross_shard_atomicity_not_wired`; a one-shard catalog accepts the multi-op batch atomically | no cross-shard outbox/2PC; a batch is committed per shard and would need a real intent/commit protocol |
| `create_stream` over a **sharded** `_events` collection | `invalid_query`, message names `sharded_events_stream_not_wired` | the automatic event writer drains into the root-store `_events`; a sharded `_events` needs its own offset ordering and a co-location decision first |
| automatic collection change events on sharded data collections | supported | the setting is catalog-authoritative; each shard stages the event in its own LMDB transaction with the document, and the daemon drains it into logical `_events` at-least-once by event `_id` |
| `mode: "live"` on a sharded collection | supported via automatic events | rewritten to a polling `watch` of logical `_events` (`payload.coll` scope, doc filter mapped to `payload.after`/`payload.before`, `ops`→event types, cursor pinned at the outbox head at stream start); auto-enables the permissive event config; `once`/`projection`/restrictive configs are a typed refusal |
| threshold `watch` over logical `_events` | supported | the threshold counts drained logical events; use `watch` on `_events` (or on the sharded collection, which is rewritten to it) |
| webhook fan-out, event worker CLI merge, global retention, per-shard lag metric | webhooks observe drained logical events; event CLI and retention stay single logical `_events` | there is one logical outbox, so listing it is one read; no per-shard `_events` lag metric exists yet |

Also still unsupported, and unchanged by this slice: a multi-op `write_batch`
on a multi-shard catalog, and `_events` sharded as a collection itself. Outbox recovery after a crash is the drain's at-least-once replay: an
event `_id` already in logical `_events` is skipped.

## Evidence

* `nonodb-core/tests/sharded_stream_seq.rs` (5 tests) — one global counter,
  out-of-order landings never advance the watermark past a missing offset, an
  abandoned reservation becomes a counted gap instead of a stall, `prune_stream`
  on a sharded stream is refused with the typed reason, and a sharded `_events`
  cannot back a stream yet.
* `nonodb-daemon/tests/sharded_stream_watch.rs` — over the real socket on a
  4-shard collection: 40 writes round-robin over four shards are delivered by one
  group `watch` in one strictly increasing `_seq` order (1..=40) with no
  duplicates; every shard holds part of the stream; reserved-field writes are
  rejected with 0 documents stored; non-group `watch` and `prune_stream` stay
  fail-closed.
