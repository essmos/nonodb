# Streams: where nonodb wins functionally

A capability comparison against Redis Streams 7 and Kafka 3.9, for people deciding
which one to build on. It is about **what each system can do**, not how fast it
does it — throughput and resource numbers live in
[Benchmarks](benchmarks.md#streams-redis-streams-and-kafka-comparison).

Legend: **✓** built in, **~** possible with extra work (own code, module, or an
external service), **✗** not available.

## Consumer groups and delivery

| Capability | nonodb | Redis Streams | Kafka |
|---|---|---|---|
| Group members | ✓ leases, any number | ✓ consumer names | ✓ members beyond the partition count just sit idle |
| Claims are ranges, not entries | ✓ one commit per 100 events | ✗ one `XACK` per element | ~ whole partition per consumer |
| Member liveness | ✓ lease expiry, `stale_lease` on a fenced write | ~ `XAUTOCLAIM` reclaims by idle time, so a crashed consumer's entries come back, but there is no fencing: a slow consumer that is still alive keeps its claim | ✓ coordinator with generation epoch |
| In-flight visibility | ✓ `stream_stats`: in-flight events, dead events, dead ranges, redeliveries | ~ `XPENDING` counters per consumer | ✗ lag per partition only, no per-record state |
| Redelivery is bounded | ✓ attempt budget per group, then dead | ~ you implement the counter | ~ you implement it in the consumer |
| Commits are fenced and ordered | ~ a repeat of the **same** commit is accepted (the batch is fitted back from `_seq` to its lease), but a commit whose lease is gone fails `stale_lease`, and one that skips the range end fails `commit_out_of_order` — so a retry after a redelivery is rejected, not silently applied | ✗ late `XACK` silently accepted | ✓ offset commits are monotonic per partition |

## Failure handling

| Capability | nonodb | Redis Streams | Kafka |
|---|---|---|---|
| Dead letters | ✓ stored as **ranges** of `_seq` with a capped attempt budget, replicated; `stream_stats` counts the events inside them | ✗ build it | ~ Kafka Connect DLQ only |
| Retry a dead range | ✓ `retry_stream_dead` takes a `from_seq` and requeues its whole range, replicated | ~ `XCLAIM` by hand | ~ republish by hand |
| Drop a dead range | ✓ `drop_stream_dead` | ✗ | ✗ |
| Poison pill isolation | ✓ a dead range stops being claimable, the rest of the stream moves on | ✗ blocks its consumer | ✗ blocks its partition |
| Redelivery after failover | ✓ leases and dead ranges replicate | ✓ replica has the stream | ✓ ISR |
| Retention cannot drop unread data | ✓ pruning stops at the lowest committed offset, `stream_truncated` on a claim below it | ✗ `XTRIM` is length/ID based and will trim unacked entries | ✗ time/size retention drops unread records |

## Data model

| Capability | nonodb | Redis Streams | Kafka |
|---|---|---|---|
| Event is a queryable document | ✓ nested JSON, any shape | ~ flat field/value pairs | ✗ opaque bytes |
| Secondary indexes on events | ✓ | ✗ (RediSearch module) | ✗ |
| `find` / `aggregate` / `sql` / `cypher` over the stream | ✓ | ✗ | ✗ (ksqlDB is a separate service) |
| Point lookup by business key inside an event handler | ✓ same collection, same transaction | ~ key lookup, no index | ✗ |
| Per-event TTL | ✓ `_ttl` | ✗ | ✗ (log compaction only) |
| Stream and documents in one transaction | ✓ one `wtxn` writes events, offsets, dead letters and ordinary documents | ✗ `MULTI` does not share persistence with the AOF group state | ~ exactly-once covers produced records and offsets, not arbitrary data |
| Change feed over the same data | ✓ `watch` / subscriptions on the collection | ~ `XREAD` on the stream only | ✗ |

## Operations

| Capability | nonodb | Redis Streams | Kafka |
|---|---|---|---|
| Group position is in the same durable store as the data | ✓ same LMDB transaction | ✗ AOF/RDB plus consumer-group keys, reconciled separately | ✗ `__consumer_offsets` is a separate topic |
| One backup covers data and group positions | ✓ `backup` / `restore` | ~ `BGREWRITEAOF` + the group state | ~ log dirs + `__consumer_offsets` |
| Promotion keeps every group's position | ✓ covered by the failover test | ~ manual replica promotion | ✓ controller election |
| Per-collection access control for consumers | ✓ `consume:<db>/<collection>` | ~ key patterns (`~stream`) and command ACLs | ~ topic-level ACLs |
| Group and dead-letter administration from a CLI | ✓ `streams groups/dead/retry/drop/reset/prune` | ~ `XINFO` / `XPENDING`, no dead-letter verbs | ~ `kafka-consumer-groups.sh`, offsets only |
| Admin GUI | ✓ Streams page | ✗ | ✗ |
| Metrics for lag, in-flight, dead, redeliveries, truncations | ✓ `/metrics` and JSON | ~ `XLEN`/`XINFO`, scrape your own | ~ lag per partition |
| Durability knobs | ~ `full` / `relaxed` / `unsafe` per request; `interval` (batching `mdb_env_sync`) is a **daemon setting**, not a per-request one | ~ one AOF policy for the server (`appendfsync`) | ~ `acks` per producer |

## What the ✓ column is worth in practice

The wins cluster in one place: **the stream is a collection, and its state is the
database's state**. That is not a feature list, it is an architectural difference,
and it is what the table above should be read as.

- **No second system for offsets.** Kafka keeps positions in `__consumer_offsets`,
  Redis in consumer-group keys, both with their own durability story. In nonodb the
  offset, the lease, the dead letter and the events are written by one `wtxn`, so
  "data is durable" and "position is durable" cannot disagree — no reconcile step, no
  rewind of a batch whose offset was already stored.
- **Failure handling is a first-class API, not a design pattern.** Redis and Kafka
  make you build dead letters, attempt counters and retry paths in every consumer.
  nonodb has `nack_stream_group` with an attempt budget, `retry_stream_dead`,
  `drop_stream_dead` and fenced ranges, and all of it replicates, so a promoted
  replica knows which events are poison.
- **Retention is safe by construction.** `XTRIM` will happily delete unacked entries
  and Kafka's time-based retention will delete unread records. In nonodb pruning
  stops at the lowest committed offset and a claim below the truncation point fails
  with `stream_truncated` instead of returning nothing.
- **The log answers questions.** Indexes, `aggregate`, `sql`, `cypher`, TTL and
  subscriptions apply to events as documents, so "how many events by status" or
  "replay everything for customer 42" is a query, not a pipeline you have to build.
- **Groups are metadata, not partitions.** Adding a consumer is a range split; there
  is no partition count to choose up front and no rebalance protocol to stall on.

## Not in this table

Throughput scale-out by partitions (Kafka), sub-millisecond round trip (Redis), the
client and connector ecosystem, and years of production hardening are real, and the
matrix above does not score them. Pick nonodb when the stream should live next to
the data with durable, replicated offsets and built-in failure handling; pick Kafka
when you need partition-level horizontal scale-out and its connector ecosystem;
pick Redis Streams when you want the lowest latency and the simplest deployment.

See also: [Streams](streams.md), [Replacing Redis Streams](use-cases/replacing-redis-streams.md),
[Replacing Kafka](use-cases/replacing-kafka.md), [Benchmarks](benchmarks.md).
