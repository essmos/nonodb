# Background jobs and schedulers

NonoDB does not execute stored procedures or load job code into the daemon.
Background work is performed by ordinary client processes that use the same
HTTP/UDS API as the application.

This keeps the single-writer model, LMDB transactions, and authorization
boundaries unchanged. The database stores job documents; a separate worker
claims and executes them. For change notification, see
[Outbox events](events.md).

## Model

```text
producer ──insert/find_and_modify──▶ _jobs collection ──claim──▶ worker process
                                                            │
                                                            ├── handler code
                                                            └── complete/fail
```

Semantics:

- **At-least-once.** A worker can crash after running a handler but before
  recording completion. Handlers must be idempotent.
- **Single execution at a time.** `find_and_modify` atomically moves a job from
  `pending` to `running`.
- **Fenced leases.** Every claim writes a unique `lease_id`; stale workers cannot
  complete or fail a job after its lease was recovered.
- **Retries.** Failed jobs return to `pending` with exponential backoff until
  `max_attempts`, then become `failed`.
- **No arbitrary code from the database.** The job document contains a job type
  and parameters. The handler code is deployed with the worker.

## Job document

```json
{
  "_id": "01J...",
  "type": "sync_customer",
  "status": "pending",
  "payload": {"tenant": "acme", "customer_id": "c1"},
  "attempts": 0,
  "max_attempts": 5,
  "due_at": 1762800000000,
  "created_at": 1762799940000,
  "updated_at": 1762799940000
}
```

Status values:

| Status | Meaning |
|---|---|
| `pending` | Ready to be claimed when `due_at <= now` |
| `running` | Claimed under a lease |
| `done` | Completed successfully |
| `failed` | Retries exhausted or permanent failure |

Runtime fields added by a claim:

- `lease_id` — fencing token,
- `lease_until` — Unix milliseconds,
- `worker_id`,
- `started_at`,
- `attempts`.

## Indexes

The worker helper uses two compound indexes:

```json
{"fields": ["status", "due_at"]}
{"fields": ["status", "lease_until"]}
```

Create them once with an administrative client, or start the worker with
`--create-indexes`:

```bash
python3 -m nonodb_worker \
  --module myjobs \
  --collection _jobs \
  --create-indexes
```

`create_indexes` is idempotent: an index whose stored definition is identical is
reported under `unchanged` and its postings are **not** rebuilt. The daemon still
serializes writers per environment, so N workers starting at once produce
**one build per environment** and N-1 no-ops — `--create-indexes` is safe on
every start. A deliberate rebuild is `reindex`, which drops the index first.

The worker logs the split:

```
ensured job indexes: created=[] unchanged=['status+due_at', 'status+lease_until']
```

## Sharded databases: `_jobs` is pinned

A job queue is not application data, and it is never sharded. The queue
collection — `_jobs` by default, and the webhook delivery table
`_webhook_deliveries` — lives in the **database root store**, the same LMDB
environment that holds the stream metadata and leases. This is a contract, not a
tuning option:

| Reason | What sharding would break |
|---|---|
| Claim cost | The claim is one index range `["status", "due_at"]` with `due_at <= now`. Sharded by `_id`, an idle poll walks one range per shard, so the idle cost is O(shards) while the job cost is O(1). |
| One clock | `due_at <= now` is compared against one clock. Ten shards mean a job can be due on shard 3 and not yet on shard 7 inside one tick. |
| Fencing | The lease (`lease_id` + `lease_until`) must name exactly one owner. Ten writable environments can claim the same job under two leases; the fence no longer spans the claim. |
| Index builds | One build per environment, elected by the single-writer transaction. Ten shards times N workers is a rebuild storm. |
| Permissions | Scopes are per collection, never per shard (T14 non-goal), so a sharded queue buys no isolation, only fan-out. |

Enforcement:

* `create_collection` with `sharded` on `_jobs` or `_webhook_deliveries` is
  refused with `unsupported_operation`, `reason: pinned_queue_collection`,
  `pinned_to: root_store`.
* `JobQueue.check_layout()` (and the worker CLI at start-up) rejects a **custom**
  queue name that was created sharded with `JobQueueLayoutError`, so the mistake
  is reported instead of silently costing a fan-out per poll.
* An already-sharded queue catalog is refused on every request with the same
  typed reason; there is no migration — recreate the queue without `sharded`.

Because the queue is pinned, claim and fencing are unchanged from the single-store
description above: one `now` per poll, one index range, one lease owner. Jobs on a
database whose **application** collections are sharded are claimed exactly like
single-store jobs; the shard that holds a job's payload is irrelevant to the
claim. Each worker should still use point reads/writes (`_id`) for sharded
payload collections, as sharded `update`/`aggregate` fan-out is restricted.

### Not wired: atomic enqueue with sharded application data

`write_batch` that writes the application document and the job document in one
atomic batch requires cross-shard atomicity (outbox/2PC), which is **not**
implemented for sharded collections (T10 slice). On a sharded database:

* enqueue the job as a separate `insert` into the pinned `_jobs` with a stable
  `job_id` (for example `sync_order:o1`), then let the handler be idempotent;
* a crash between the application write and the enqueue leaves a job missing —
  that gap is exactly what the deferred outbox/2PC work closes, and it is
  reported as `unsupported_operation` (`cross_shard_atomicity_not_wired`) rather
  than silently claimed to be atomic.

Events from workers are described in [Outbox events](events.md); the same
deferral applies to automatic sharded `_events` (see
[Sharded streams](sharded-streams-seq.md)).

## Python worker helper

The repository includes a small helper at `workers/python/nonodb_worker`:

```text
workers/python/nonodb_worker/jobs.py   # JobQueue, JobRunner
workers/python/nonodb_worker/__main__.py
workers/python/examples/jobs_handlers.py
workers/python/examples/jobs_smoke.py
```

It is a normal Python client wrapper, not a daemon extension.

### Handler module

```python
from nonodb_worker import Job


def add_numbers(job: Job):
    return {"sum": int(job.payload["a"]) + int(job.payload["b"])}


def register(runner) -> None:
    runner.register("add", add_numbers)
```

`run_forever` catches handler exceptions, records `last_error`, and retries with
backoff. An unknown job type is marked failed immediately.

### Run the worker

```bash
PYTHONPATH=client:workers/python:workers/python/examples \
NONODB_SOCK=/run/nonodb/nonodb.sock \
python3 -m nonodb_worker \
  --module jobs_handlers \
  --collection _jobs \
  --recover-expired
```

Useful options:

| Option | Meaning |
|---|---|
| `--once` | Claim and run at most one job, then exit |
| `--poll-interval` | Idle sleep between claims, default `1.0` second |
| `--lease-seconds` | Lease duration, default `60` |
| `--recover-expired` | Requeue expired leases at startup |
| `--create-indexes` | Build the job indexes before starting |
| `--worker-id` | Stable worker identity in logs and job documents |

### Enqueue from an application

```python
from nonodb import NonoDB
from nonodb_worker import JobQueue

db = NonoDB()
jobs = JobQueue(db.collection("_jobs"))
jobs.enqueue(
    "sync_customer",
    {"tenant": "acme", "customer_id": "c1"},
    job_id="sync_customer:c1",
)
```

Passing `job_id` makes enqueue idempotent: a duplicate `_id` is treated as an
already-enqueued job.

If a job must be written atomically with application data, use `write_batch`:

```python
order = db.collection("orders")
db.collection("_jobs").write_batch([
    {"op": "insert", "coll": "orders", "doc": {"_id": "o1", "status": "new"}},
    {"op": "insert", "coll": "_jobs", "doc": {
        "_id": "sync_order:o1",
        "type": "sync_order",
        "status": "pending",
        "payload": {"order_id": "o1"},
        "attempts": 0,
        "max_attempts": 5,
        "due_at": 0,
        "created_at": 0,
        "updated_at": 0,
    }},
])
```

`write_batch` is atomic across the batch.

## Scheduling

There are two supported patterns.

### Long-running worker

The worker polls the collection and sleeps when no job is due. This gives the
lowest latency and is the recommended production mode.

```ini
# /etc/systemd/system/nonodb-jobs.service
[Unit]
Description=NonoDB background job worker
After=nonodb.service
Requires=nonodb.service

[Service]
Type=simple
User=nonodb
Group=nonodb
Environment=NONODB_SOCK=/run/nonodb/nonodb.sock
Environment=PYTHONPATH=/opt/nonodb/client:/opt/nonodb/workers/python:/opt/nonodb/jobs
WorkingDirectory=/opt/nonodb
ExecStart=/usr/bin/python3 -m nonodb_worker --module jobs_handlers
Restart=on-failure
RestartSec=5

NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/var/lib/nonodb /run/nonodb

[Install]
WantedBy=multi-user.target
```

### Cron or systemd timer

For infrequent jobs, run `--once` from cron or a systemd timer:

```ini
# nonodb-jobs.timer
[Timer]
OnCalendar=*:0/5
Persistent=true

[Install]
WantedBy=timers.target
```

The timer only starts the worker. The job queue still provides leases, retries,
and idempotency.

## Other languages

The job helper is Python-only because it is convenient for rapid development,
but the contract is plain HTTP/JSON. A worker can be written in any language:

| Language | Notes |
|---|---|
| Python | Included helper, best for ETL and integrations |
| Go | Good for small static worker binaries |
| Rust | Good for high-throughput or long-running workers |
| Node.js / TypeScript | Good for webhooks and JS integrations |
| Shell + `curl` | Fine for simple administrative jobs |
| Java, C#, PHP, Ruby | Use any HTTP client |

A worker in another language needs to implement the same operations:

1. `find_and_modify` with `status: "pending"`, `due_at <= now`, sorted by
   `due_at`;
2. set `status: "running"`, `lease_id`, `lease_until`, increment `attempts`;
3. run the handler;
4. update `status: "done"` with the lease filter, or retry with backoff.

## Security

- Give workers a token with only the collection scopes they need.
- Do not give workers administrative scopes unless they also manage indexes.
- Job payloads are normal documents. Do not store secrets in them if the
  collection is broadly readable.
- Vault collections can be written by an encrypted client, but the worker needs
  the same vault headers and keys to read them.
- Treat the job type as an allowlist. Never execute a command string from a job
  document.

## Events

For outbox events (atomic data + event writes, polling consumers, checkpoints,
event worker CLI, and systemd), see [Outbox events](events.md). Events are
separate from jobs: use events for change notification and jobs for durable,
retryable work.

Persistent conditional subscriptions use a dedicated external worker:
`python3 -m nonodb_worker.subscriptions_worker`. It consumes the normal
`_events` outbox, evaluates logical `filter`/`count`/`aggregate` rules with the
ordinary client API, and appends `subscription.*` events. The daemon never
evaluates them in the writer. See
[Conditional subscriptions](subscriptions.md).

## Validation

```bash
python3 -m unittest discover -s workers/python/tests -v
PYTHONPATH=client:workers/python NONODB_SOCK=/tmp/nonodb.sock \
  python3 workers/python/examples/jobs_smoke.py
```

The smoke test covers enqueue, idempotent enqueue, successful completion, failed
handler retry, and final failure state.

Sharded-layout checks:

```bash
# Model of the pinned layout: 10 workers, 10 data shards, 1,000 jobs,
# exactly-once, lease reclaim, dead-letter, idempotent enqueue, one index build.
python3 -m unittest workers.python.tests.test_jobs_sharded -v

# The same contract against a real daemon with ten shards.
cargo build -p nonodb-daemon
python3 scripts/sharded_jobs_test.py
```
