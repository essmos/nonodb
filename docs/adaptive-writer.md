# Adaptive writer window

NonoDB uses one writer thread and group commit. Multiple writes queued at the
same time share one LMDB transaction and one commit. The writer chooses how long
to collect a batch before committing.

The window is now adaptive:

| Queue state | Window |
|---|---|
| no other writes queued | `NONODB_WRITER_WINDOW_IDLE_US` (default `100`) |
| small backlog | `NONODB_WRITER_WINDOW_US` (default `1000`) |
| 64+ waiting | `NONODB_WRITER_WINDOW_PRESSURE_US` (default `3000`) |
| 256+ waiting | `NONODB_WRITER_WINDOW_MAX_US` (default `5000`) |

The queue length includes the job the writer just received. The adaptive check
subtracts that job before deciding whether the writer is idle. Without that
adjustment the idle fast path is effectively unreachable.

## Configuration

```text
NONODB_WRITER_WINDOW_US=1000
NONODB_WRITER_WINDOW_PRESSURE_US=3000
NONODB_WRITER_WINDOW_MAX_US=5000
NONODB_WRITER_WINDOW_IDLE_US=100
```

All values are microseconds. The idle value is capped by the base value; the
maximum is at least the base value.

## Latency and throughput

A benchmark with 300 sequential durable writes on the release daemon:

| Configuration | p50 | p95 | ops/s |
|---|---:|---:|---:|
| old fixed 1 ms window | 1.809 ms | 2.784 ms | ~508 |
| adaptive, idle 100 µs | **0.812 ms** | 1.500 ms | ~1,056 |
| low latency, idle 10 µs + base 200 µs | **0.625 ms** | 1.188 ms | ~1,420 |
| base 2 ms, idle 100 µs | 0.768 ms | 1.346 ms | ~1,125 |

With one sequential client the queue is usually empty, so the writer uses the
idle window and responds quickly. Under concurrent load the queue is non-empty,
so it uses the batching window and amortizes commits across requests.

This changes latency only. It does not change fsync durability, atomicity, or
the single-writer model.

## Metrics

`/metrics` exposes the selected window and counters for each path:

```text
writer_window_us
writer_avg_window_us
writer_last_batch_size
writer_idle_windows_total
writer_base_windows_total
writer_pressure_windows_total
writer_max_windows_total
writer_fast_path_ratio
```

Interpretation:

- `writer_idle_windows_total` — no other writes were queued; fast path used.
- `writer_base_windows_total` — a small backlog used the normal window.
- `writer_pressure_windows_total` — 64+ writes were waiting; the pressure window
  was used for more batching.
- `writer_max_windows_total` — 256+ writes were waiting; the maximum window was
  used.
- `writer_fast_path_ratio` — fraction of writer batches chosen through the idle
  fast path.
- `writer_last_batch_size` and `writer_window_us` show the most recent decision;
  `writer_avg_window_us` is the cumulative average and is the better signal after
  a long run.

## Observed path selection

Example runs from the release daemon (`scripts/bench.py`, 24,000 writes and
96,000 reads, cache disabled). Host load varies, so compare shapes rather than
exact numbers.

| Run | Writes | Write p50 | Avg batch | Fast-path ratio | Pressure batches |
|---|---:|---:|---:|---:|---:|
| 12 clients, default | 3,331/s | 2.67 ms | 5.17 | 49.6% | 0 |
| 12 clients, base 5 ms | 1,617/s | 7.06 ms | 8.89 | 30.9% | 0 |
| 80 clients, default | 2,718/s | 19.10 ms | 16.15 | 27.1% | 27 |
| 80 clients, pressure 10 ms | 3,247/s | 16.87 ms | 18.38 | 19.8% | 18 |

Interpretation:

- With 12 clients the writer frequently sees an idle queue, so the fast path is
  used often. Raising the **base** window to 5 ms made batching larger but
  reduced throughput, because each batch waited longer without enough extra
  requests to amortize it.
- With 80 clients the queue is consistently busy. Raising only the **pressure**
  window to 10 ms increased batch size and write throughput; this is the useful
  tuning knob for sustained write-heavy traffic.
- `writer_fast_path_ratio` falling from ~50% (12 clients) to ~20% (80 clients)
  is expected: more clients means more requests are batched instead of using the
  idle fast path.
- Reads were measured in the same mixed runs and are shown here only to make the
  trade-off visible; they are not a pure read benchmark.

## Where the bottleneck actually is

A report that single-document inserts stay near 1.2k/s "because group commit rarely
batches" is measuring the client, not the writer. The same daemon, same collection,
same `insert` operation, 16 concurrent clients, `durability: "full"`:

| Client | Throughput | Per document | `writer_last_batch_size` | `queue_len` |
|---|---:|---:|---:|---:|
| Python, 16 threads over `httpx` | 1 337 docs/s | 0.75 ms | p50 **1-2** | p50 0-1, max 6 |
| Rust, 16 connections | 5 927 req/s | 0.17 ms | p50 **16** | p50 2, max 16 |

(Ranges over three runs each; host `fsync` 0.40-0.68 ms, load 1.95-2.4.)

Both rows use the same daemon and the same adaptive window. In the Rust row every
client has the next request in the queue the moment its previous one returns, so the
writer consistently finds 16 jobs waiting and commits them in one transaction — the
batch size column is 16, exactly the number of clients. In the Python row the
interpreter takes longer to build and send the next request than the writer needs to
commit, so the queue is empty most of the time and the batch is 1-2. The writer is
idle in that row; the GIL-bound client is the ceiling.

Concurrency does keep paying, because the writer's per-document work is serial:

| Clients (`full`) | Rust | Python |
|---|---:|---:|
| 1 | 929 docs/s | 596 docs/s |
| 16 | 5 927 | 1 337 |
| 64 | 13 988 | 1 320 |

So the practical rule is unchanged and now measurable: **batch the writes, do not add
connections.** Sixteen Rust connections beat sixteen Python ones by 4.4x on the same
daemon, and 64 Python threads are no faster than 16.

## The durability ladder, measured

One client, so batching cannot hide anything; the whole cost is one commit:

| Mode | Rust | Python | Per commit (Rust) |
|---|---:|---:|---:|
| `full` | 929 docs/s | 596 docs/s | 1.08 ms |
| `relaxed` | 1 443 docs/s | 792 | 0.69 ms |
| `relaxed` + `NONODB_SYNC_INTERVAL_MS=50` | 3 310 docs/s | 1 175 | 0.30 ms |
| `unsafe` | 3 359 docs/s | 1 154 | 0.30 ms |

`relaxed` alone is a 1.5x step because LMDB's `NO_META_SYNC` still syncs data pages;
the interval syncer is what removes the `fsync` from the commit path, and it lands on
top of `unsafe` (3.3k vs 3.4k), which is the point of `SyncPolicy::Interval`: the same
speed with a bounded loss window instead of none.

## Where those 0.07-0.17 ms go

`nonodb-core`'s example `write_path_stages` measures the library half of the write
path directly, on two filesystems: tmpfs (`fsync` free, so the numbers are pure CPU)
and ZFS (the production shape). Rows are the minimum over five rounds, because this
host is shared and contention only ever makes a run slower.

| Stage (per document) | tmpfs | ZFS |
|---|---:|---:|
| Parse the 159-byte request body | 0.8 us | 0.8 us |
| `insert_one` (one transaction and commit per document) | 18.8 us | 918 us |
| `insert_many_txn`, 100 per transaction | 7.3 us | 29.8 us |
| +1 index | 10.6 | 38.2 |
| +3 indexes | 22.9 | 49.7 |
| +history (10 versions) | 8.6 | 38.8 |
| on a stream (`_seq` + offset-derived `_id`) | 7.9 | **18.5** |

Three things fall out of that table:

1. **JSON parsing is not a cost.** 0.8 us of the ~80 us. Optimising the decoder, a
   binary protocol, or a faster client-side serialiser buys nothing measurable here.
2. **Each index is the expensive knob**, +3.3 us of CPU and up to +8 us on ZFS per
   additional index on the inserted document — an order of magnitude more than the
   stream offset machinery.
3. **Ordered keys beat random ones by more than they cost.** The stream row is the
   *cheapest* ZFS row, 11 us below the same insert without a stream: deriving `_id`
   from `_seq` turns each batch into B-tree appends instead of 100 random leaves.
   See `streams.md`.

Filling in the daemon's end-to-end number from the section above (64 Rust
connections, `durability: "full"`, 12 290 docs/s = 81 us/doc):

| Component | Per document |
|---|---:|
| Store work on ZFS (row 3 above) | ~30 us |
| Daemon plumbing (UDS, JSON, auth, quota, channel) | ~19 us |
| Commit: one `fsync` per batch of 64 | ~32 us |

With `durability: "unsafe"` the same shape runs at 20 424 docs/s (49 us/doc), which
is the first two rows — i.e. the commit really is the ~32 us the arithmetic says.

So the levers, in order of size, are: send fewer but larger requests (batching, which
removes both the commit and the plumbing per document), avoid indexes you do not
query, and only then look at the writer loop itself.

```bash
cargo run --release -p nonodb-core --example write_path_stages
cargo run --release -p nonodb-core --example write_path_stages -- --rounds 9
```

## Benchmark

Build the release daemon and run:

```bash
cargo build --release -p nonodb-daemon --bin nonodb-daemon
python3 scripts/writer_window_bench.py
```

The benchmark compares the old fixed-window behavior with adaptive idle values
and reports p50, p95, and aggregate throughput.

For the client-versus-writer question and the durability ladder above:

```bash
rustc -O -o /tmp/loadgen scripts/loadgen.rs
python3 scripts/group_commit_test.py --threads 16 --per-thread 250 --reps 3
python3 scripts/group_commit_test.py --threads 1 --per-thread 400 --durability full
python3 scripts/group_commit_test.py --threads 1 --per-thread 400 --sync-interval-ms 50
```

That script reports the writer's own `writer_last_batch_size` and `queue_len` next to
the throughput, so a batch of 1 with an empty queue is visible as what it is — a
client that cannot keep up — instead of a writer that refuses to batch. It refuses to
report numbers when the filesystem is slow or the box is loaded, and prints the
`fsync`/load values it saw.

## Limitations

- The window is daemon-wide, not per database or collection.
- A single sequential writer cannot benefit from batching; the idle fast path is
  a deliberate latency optimization.
- Very high concurrency still trades latency for fewer fsyncs.
- On slow storage, raising the window may reduce fsync frequency but increase
  tail latency.
