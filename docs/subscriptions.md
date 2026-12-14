# Conditional subscriptions

Conditional subscriptions are persistent, logical rules attached to one
collection. They evaluate a **condition over collection data**, but no part of
that evaluation runs in the writer.

```text
client write ──▶ writer transaction
                    ├── write document
                    └── append the normal change event to _events

subscription worker ──▶ polls _events
                         ├── matches rules
                         ├── runs filter / count / aggregate via the client API
                         └── appends subscription.<name> back to _events
```

The daemon stores the rule, enables the collection outbox with complete
`before`/`after` documents, and does nothing else. A separate worker process
(under `workers/python`) consumes the outbox and evaluates the rule with the
ordinary read API. Sharding is invisible: `count` and `aggregate` are the normal
logical-collection operations, so they see every shard.

Delivery is **at-least-once**. Consumers must be idempotent. The worker keeps a
durable cursor in `_subscription_checkpoints` and durable `once`/cooldown state
in `_subscription_state`, outside the writer and outside the rule itself.

## Create a subscription

```json
{
  "op": "create_subscription",
  "coll": "orders",
  "name": "paid",
  "ops": ["insert", "update", "delete"],
  "filter": {"status": "paid"},
  "lease_seconds": 600
}
```

`create_subscription` creates or replaces the named rule and requires
`admin:orders`. `list_subscriptions` requires read access. `delete_subscription`
requires `admin:orders`. The operations work on both standard and sharded
collections.

Fields:

| Field | Meaning |
|---|---|
| `coll` | Logical collection to observe |
| `name` | Unique subscription name within the collection |
| `ops` | `insert`, `update`, `delete`; empty means all three |
| `filter` | MongoDB-style condition on the changed document |
| `count` | Optional condition on a global count over collection state |
| `aggregate` | Optional read-only aggregation pipeline; a non-empty result matches |
| `once` | Optional edge-triggered mode; see [Emission modes](#emission-modes) |
| `cooldown_seconds` | Optional minimum interval between two emitted events |
| `event_type` | Optional delivered event type; default `subscription.<name>` |
| `lease_seconds` | Client lease in seconds, default `600`; the client must renew it |

Creating a rule turns on the collection outbox (all operations, no field
restriction, no projection, full `before`/`after`). A later worker restart or a
different worker process still sees the data it needs.

### Document condition

`filter` is matched against the **after** document for `insert`/`update` and
against the **before** document for `delete`.

```json
{
  "op": "create_subscription",
  "coll": "orders",
  "name": "big_paid",
  "filter": {"status": "paid", "total": {"$gte": 1000}}
}
```

By default **every matching write emits**:

```python
db.create_subscription("orders", "paid", filter={"status": "paid"})
orders.update({"_id": "o1"}, {"$set": {"total": 11}})   # emits if already paid
orders.update({"_id": "o1"}, {"$set": {"total": 12}})   # emits again
```

### Count condition

`count` is evaluated by the worker through the normal `count` operation after
the change event is consumed. On a sharded collection this is the global count
across shards.

```json
{
  "op": "create_subscription",
  "coll": "orders",
  "name": "many_high_value",
  "count": {
    "filter": {"total": {"$gt": 100}},
    "gt": 100
  }
}
```

Supported comparisons are `gt`, `gte`, `lt`, `lte`, and `eq`. If none is
supplied, the default is `gt: 0` (any matching document). `filter` and `count`
may be combined; both must match.

### Aggregation condition

`aggregate` is an arbitrary **read-only** aggregation pipeline over the logical
collection. The same stages as normal `aggregate` are accepted; `$out` and
`$merge` are rejected when the rule is created because a subscription must never
write. A non-empty result matches the condition, and the result rows are carried
in `payload.aggregation`.

```json
{
  "op": "create_subscription",
  "coll": "orders",
  "name": "paid_totals",
  "aggregate": [
    {"$match": {"status": "paid"}},
    {"$group": {"_id": null, "total": {"$sum": "$total"}, "n": {"$sum": 1}}}
  ]
}
```

The worker runs the pipeline through the ordinary API, so on a sharded
collection the pipeline is the normal scatter-gather aggregation. Counting and
aggregation are asynchronous: they happen after the write transaction commits,
not inside it.

`filter`, `count` and `aggregate` may be combined; all configured conditions
must match.

## Client lease and expiry

Each rule has a lease (`lease_seconds`, default **600 seconds / 10 minutes**).
The client must renew it before it expires:

```json
{"op":"renew_subscription","coll":"orders","name":"paid","lease_seconds":600}
```

A typical keepalive runs every 5 minutes for a 10-minute lease.

- `create_subscription` sets `expires_at = now + lease_seconds`.
- `renew_subscription` extends `expires_at`.
- The worker checks `expires_at` before evaluating any condition.
- An expired rule performs no queries and emits no events.
- The maintenance sweep also deletes expired rules every 60 seconds, even when
  the collection is idle.
- `renew_subscription` returns `{"subscription": null}` if the rule is already
  gone.

Expiry deletes the **rule**, not events already stored in `_events`. Outbox
retention is separate; use a TTL or checkpoint-based cleanup for `_events`.

Python:

```python
db.create_subscription(
    "orders",
    "paid",
    filter={"status": "paid"},
    lease_seconds=600,
)

# Keepalive task: renew every 5 minutes.
db.renew_subscription("orders", "paid", lease_seconds=600)
```

Rust:

```rust
client.renew_subscription("orders", "paid", Some(600))?;
```

Node:

```js
await db.renewSubscription('orders', 'paid', 600);
```

Go:

```go
lease := uint64(600)
_, err := client.RenewSubscription(ctx, "orders", "paid", &lease)
```

CLI:

```bash
nonodb-cli subscribe orders paid --filter '{"status":"paid"}' --lease 600
nonodb-cli subscription-ping orders paid 600
```

## Emission modes

Default: **level-triggered by condition**. Every consumed change event that
satisfies the condition emits a subscription event.

Optional `once: true` makes the rule **edge-triggered**. It emits only on a
transition from `false` to `true`. Further matching change events do not emit
until the condition becomes false again. The `last_matched` edge state is stored
in `_subscription_state`, so it survives a worker restart.

```python
# Emit only when crossing from <=100 to >100.
db.create_subscription(
    "orders",
    "crossed_high_value",
    count={"filter": {"total": {"$gt": 100}}, "gt": 100},
    once=True,
)
```

Optional `cooldown_seconds` suppresses emissions that arrive too soon after the
previous emission for the same rule. Cooldown state is also durable in
`_subscription_state`.

## Event shape

```json
{
  "_id": "01J...",
  "type": "subscription.paid",
  "doc_id": "o1",
  "payload": {
    "subscription": "paid",
    "coll": "orders",
    "op": "update",
    "before": {"_id": "o1", "status": "new", "total": 10},
    "after": {"_id": "o1", "status": "paid", "total": 10},
    "count": null,
    "aggregation": null,
    "source_event_id": "01J..."
  },
  "created_at": 1762800000000
}
```

For a count rule, `payload.count` contains the evaluated global count. For an
aggregation rule, `payload.aggregation` contains the result rows. The event is
an ordinary document in `_events`, so existing consumers, checkpoints, filters,
projections, long-poll `watch`, and `/v1/watch` work unchanged.

The worker ignores its own `subscription.*` events and every event whose
`payload.subscription` is set, so it cannot recursively subscribe to itself.

## API

```json
{"op":"create_subscription","coll":"orders","name":"paid","filter":{"status":"paid"},"lease_seconds":600}
{"op":"create_subscription","coll":"orders","name":"totals","aggregate":[{"$group":{"_id":null,"n":{"$sum":1}}}]}
{"op":"renew_subscription","coll":"orders","name":"paid","lease_seconds":600}
{"op":"list_subscriptions","coll":"orders"}
{"op":"delete_subscription","coll":"orders","name":"paid"}
```

`create_subscription` returns the normalized rule with `lease_seconds`,
`expires_at`, and `created_at`. `renew_subscription` returns the renewed rule or
`null`. `delete_subscription` returns `{"deleted": true|false}`.
`list_subscriptions` returns:

```json
{"subscriptions": [{"name": "paid", "ops": [], "filter": {"status": "paid"}, "count": null, "aggregate": null, "once": false, "cooldown_seconds": 0, "last_matched": false, "lease_seconds": 600, "expires_at": 1762800600000, "created_at": 1762800000000}]}
```

## Running the worker

The worker is a normal external client. It discovers rules from every
collection by default, or you can restrict it:

```bash
PYTHONPATH=client:workers/python \
NONODB_SOCK=/run/nonodb/nonodb.sock \
python3 -m nonodb_worker.subscriptions_worker \
  --consumer-id order-subscriptions \
  --poll-interval 1
```

Useful options:

| Option | Meaning |
|---|---|
| `--collections a,b` | Inspect only these collections; default discovers all |
| `--events _events` | Outbox collection |
| `--state _subscription_state` | Durable `once`/cooldown state |
| `--checkpoints _subscription_checkpoints` | Durable outbox cursor |
| `--consumer-id NAME` | Checkpoint identity; defaults to `hostname:pid`. Set it explicitly and keep it stable across restarts, otherwise a new process gets a new cursor and replays the outbox (at-least-once duplicates). |
| `--module` | Optional Python module exporting `handle(event)` or `HANDLERS` |
| `--once` | Process one batch and exit (tests and cron-style workers) |
| `--reset` | Reset only the outbox cursor; once/cooldown state stays durable |

Without `--module`, the worker appends `subscription.*` events back to `_events`.
With a module, the handler receives the same event document instead and is
responsible for delivery. In both cases, a handler/cursor failure stops the
cursor before the failed event so it is retried (at-least-once).

## Clients

Python:

```python
db.create_subscription("orders", "paid", filter={"status": "paid"})
db.create_subscription(
    "orders",
    "high_once",
    filter={"total": {"$gt": 100}},
    once=True,
)
db.create_subscription(
    "orders",
    "many",
    count={"filter": {"total": {"$gt": 100}}, "gt": 100},
)
db.create_subscription(
    "orders",
    "totals",
    aggregate=[
        {"$match": {"status": "paid"}},
        {"$group": {"_id": None, "total": {"$sum": "$total"}}},
    ],
)
print(db.list_subscriptions("orders"))
db.delete_subscription("orders", "paid")
```

Rust:

```rust
client.create_subscription(
    "orders",
    serde_json::json!({"name": "paid", "filter": {"status": "paid"}}),
)?;
let subscriptions = client.list_subscriptions("orders")?;
client.delete_subscription("orders", "paid")?;
```

Node:

```js
await db.createSubscription('orders', {
  name: 'paid',
  filter: { status: 'paid' },
});
console.log(await db.listSubscriptions('orders'));
await db.deleteSubscription('orders', 'paid');
```

Go:

```go
_, err := client.CreateSubscription(ctx, "orders", map[string]any{
    "name": "paid", "filter": map[string]any{"status": "paid"},
})
subscriptions, err := client.ListSubscriptions(ctx, "orders")
deleted, err := client.DeleteSubscription(ctx, "orders", "paid")
```

## Consumption

Subscribe to the generated event type through the normal outbox stream:

```python
for event in db.collection("_events").watch_stream(
    types=["subscription.paid"],
    filter={"payload.after.total": {"$gte": 1000}},
):
    handle(event)  # idempotent; delivery is at-least-once
```

## Connection-scoped live mode

Connection-scoped live `watch` (`mode:"live"`) is a separate feature: it never
writes `_events` and has no replay. Use it for UI notifications, not for durable
subscription rules.

```python
for event in db.collection("orders").watch_live(
    filter={"status": "paid"},
    heartbeat_ms=10_000,
):
    print(event["payload"])
```

## Semantics and limits

- The writer never evaluates a subscription `filter`, `count`, or `aggregate`.
  Insert/update/delete only append the normal change event.
- The daemon stores one logical rule per `(collection, name)` and enables the
  collection outbox; the rule is the same for standard and sharded collections.
- `count` and `aggregate` run through the normal read API, so a sharded
  collection gives a global result across shards.
- `aggregate` is read-only; `$out` and `$merge` are rejected at rule creation.
- This is **not** a general read trigger, stored procedure, or plugin host.
- Conditions run asynchronously in the worker, not in the write transaction.
  Event ordering is outbox `_id` order; count/aggregation observe collection
  state at processing time, not exactly at write commit time.
- Vault collections and the `_events` collection cannot have rules.
- `once` controls edge vs level emission. Omit it to emit on every match.
- Delivery is at-least-once. Consumers must be idempotent.
- Run the worker as a supervised service if subscriptions must keep firing
  without a human process. The daemon does not spawn or evaluate it.

## Sharded collections

A sharded collection is just a logical collection to the worker. Rules are
stored once in the logical rule store and `filter`, `count` and `aggregate`
run through the normal read API, so `count` and aggregation return global
results across shards rather than one result per shard. The writer still only
appends the change event; it never evaluates a rule. Both non-live and `live` `watch` on a
sharded collection are views of its automatic events: `live` mode is rewritten
onto the logical `_events` outbox (document filter mapped to
`payload.after`/`payload.before`, `ops` to event types, cursor pinned at the
current outbox head) and keeps the live ready frame and `subscription.*`
event shape. It auto-enables the permissive automatic-event config when
events are disabled, and refuses `once`/`projection`/restrictive event
configs with a typed `unsupported_operation` instead of partial results.
Because the outbox is the mechanism, change events for the collection are
visible in `_events` while a sharded live watch has run.

See [Sharding — events, watch and webhooks](sharding.md#events-watch-and-webhooks)
and [Clients — sharded collections](clients.md#sharded-collections).
