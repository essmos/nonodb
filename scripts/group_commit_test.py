"""What a single-document insert actually costs: fsync, group commit, or the client.

    cargo build --release -p nonodb-daemon
    rustc -O -o /tmp/loadgen scripts/loadgen.rs     # optional, for the Rust arm
    python3 scripts/group_commit_test.py

The writer coalesces whatever is queued into one transaction, using a window that
adapts to queue depth (`NONODB_WRITER_WINDOW_US`, `_IDLE_US`, `_PRESSURE_US`,
`_MAX_US`). Whether that helps a workload depends on how fast the *client* can put
requests in the queue, so this measures the same workload through two clients:

* Python, N threads over `httpx` (one request per insert) — what an application
  pays;
* Rust (`scripts/loadgen.rs`), N connections — what the server can do.

For each run it reports requests/s and the writer's own view: the size of the last
batch and the queue depth, both sampled from `/metrics` while the load runs. A batch
of 1 with an empty queue means the writer never had anything to coalesce, which is a
statement about the client, not about the writer.

The host guard is the same as `streams_bench.py`: a 20x `fsync` probe and the load
average are printed with every run, and the script refuses to report numbers when
the filesystem is slow (`--max-fsync-ms`, default 1.0) or the box is loaded
(`--max-load`, default 2.5). Override with `--ignore-load` to measure anyway; the
values are then part of the output so nobody quotes them as a quiet-host result.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/release/nonodb-daemon"))
LOADGEN = Path(os.environ.get("NONODB_LOADGEN", "/tmp/loadgen"))


def fsync_probe_ms(path: str | None = None) -> float:
    """Median-ish cost of one `fsync` on the data filesystem, in milliseconds."""
    root = path or tempfile.gettempdir()
    probe = Path(root) / ".nonodb-fsync-probe"
    handle = os.open(probe, os.O_CREAT | os.O_WRONLY | os.O_TRUNC)
    rounds = 20
    started = time.perf_counter()
    try:
        for _ in range(rounds):
            os.write(handle, b"x" * 4096)
            os.fsync(handle)
    finally:
        os.close(handle)
        try:
            probe.unlink()
        except OSError:
            pass
    return (time.perf_counter() - started) * 1000 / rounds


def host_state(args: argparse.Namespace) -> dict[str, float]:
    state = {
        "fsync_ms": round(fsync_probe_ms(args.data_root), 2),
        "load1": round(os.getloadavg()[0], 2),
    }
    busy = state["fsync_ms"] > args.max_fsync_ms or (
        state["load1"] > args.max_load and not args.ignore_load
    )
    if busy:
        raise SystemExit(
            "host is busy: "
            f"fsync {state['fsync_ms']} ms (limit {args.max_fsync_ms}), "
            f"load {state['load1']} (limit {args.max_load}). "
            "Wait for the box, or pass --ignore-load and label the numbers."
        )
    return state


class Daemon:
    def __init__(self, extra_env: dict[str, str]) -> None:
        self.dir = tempfile.mkdtemp(prefix="nonodb-gc-", dir="/var/tmp")
        self.sock = Path(self.dir) / "s"
        env = {
            **os.environ,
            "NONODB_DATA": str(Path(self.dir) / "data"),
            "NONODB_SOCK": str(self.sock),
            "NONODB_LOG": "error",
            **extra_env,
        }
        self.proc = subprocess.Popen([str(DAEMON)], env=env, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.DEVNULL)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if self.sock.exists():
                return
            if self.proc.poll() is not None:
                raise RuntimeError("daemon exited before creating its socket")
            time.sleep(0.05)
        raise RuntimeError("timed out waiting for the daemon socket")

    def close(self) -> None:
        self.proc.terminate()
        self.proc.wait(timeout=30)
        shutil.rmtree(self.dir, ignore_errors=True)


def call(client, payload: dict):
    body = client.post("http://l/v1/exec", json=payload).json()
    if not body.get("ok"):
        raise RuntimeError(f"{payload.get('op')}: {body.get('error')}")
    return body.get("result")


def sample_writer(client, stop: threading.Event, out: list[tuple[int, int]]) -> None:
    """Records (last_batch_size, queue_len) while the load runs."""
    while not stop.is_set():
        try:
            metrics = client.get("http://l/metrics").json()
        except Exception:
            return
        out.append((int(metrics.get("writer_last_batch_size", 0)),
                    int(metrics.get("queue_len", 0))))
        stop.wait(0.05)


def python_arm(sock: Path, threads: int, per_thread: int, durability: str) -> dict[str, object]:
    import httpx

    transport = httpx.HTTPTransport(uds=str(sock))
    with httpx.Client(transport=transport, timeout=60) as client:
        call(client, {"op": "create_collection", "coll": "plain"})

    def worker(index: int) -> None:
        with httpx.Client(transport=httpx.HTTPTransport(uds=str(sock)), timeout=60) as c:
            for i in range(per_thread):
                call(c, {"op": "insert", "coll": "plain", "doc": {"i": i, "t": index},
                         "durability": durability})

    workers = [threading.Thread(target=worker, args=(n,)) for n in range(threads)]
    stop = threading.Event()
    samples: list[tuple[int, int]] = []
    with httpx.Client(transport=transport, timeout=60) as client:
        sampler = threading.Thread(target=sample_writer, args=(client, stop, samples))
        started = time.perf_counter()
        sampler.start()
        for w in workers:
            w.start()
        for w in workers:
            w.join()
        elapsed = time.perf_counter() - started
        stop.set()
        sampler.join()
    return {"docs": threads * per_thread, "seconds": elapsed, "samples": samples}


def rust_arm(sock: Path, threads: int, per_thread: int, durability: str) -> dict[str, object]:
    import httpx

    with httpx.Client(transport=httpx.HTTPTransport(uds=str(sock)), timeout=60) as client:
        call(client, {"op": "create_collection", "coll": "plain"})
        samples: list[tuple[int, int]] = []
        stop = threading.Event()
        sampler = threading.Thread(target=sample_writer, args=(client, stop, samples))
        started = time.perf_counter()
        sampler.start()
        subprocess.run(
            [str(LOADGEN), str(sock), str(threads), str(per_thread), "100", durability,
             "1", "produce", "plain", "auto"],
            check=True, stdout=subprocess.DEVNULL,
        )
        elapsed = time.perf_counter() - started
        stop.set()
        sampler.join()
    return {"docs": threads * per_thread, "seconds": elapsed, "samples": samples}


def summarise(label: str, result: dict[str, object]) -> dict[str, object]:
    samples: list[tuple[int, int]] = result["samples"]  # type: ignore[assignment]
    batches = [b for b, _ in samples if b > 0]
    queues = [q for _, q in samples]
    docs = int(result["docs"])
    seconds = float(result["seconds"])
    row = {
        "client": label,
        "docs_per_s": round(docs / seconds),
        "ms_per_doc": round(seconds * 1000 / docs, 3),
        "batch_p50": statistics.median(batches) if batches else 0,
        "batch_max": max(batches) if batches else 0,
        "queue_p50": statistics.median(queues) if queues else 0,
        "queue_max": max(queues) if queues else 0,
    }
    print(
        f"  {label:<22} {row['docs_per_s']:>7} docs/s  "
        f"{row['ms_per_doc']:>6} ms/doc  "
        f"batch p50={row['batch_p50']:>4} max={row['batch_max']:>4}  "
        f"queue p50={row['queue_p50']:>4} max={row['queue_max']:>4}"
    )
    return row


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--threads", type=int, default=16)
    parser.add_argument("--per-thread", type=int, default=200)
    parser.add_argument("--reps", type=int, default=1)
    parser.add_argument("--data-root", default="/var/tmp")
    parser.add_argument("--max-load", type=float, default=2.5)
    parser.add_argument("--max-fsync-ms", type=float, default=1.0)
    parser.add_argument("--ignore-load", action="store_true")
    parser.add_argument("--durability", default="full",
                        choices=["full", "relaxed", "unsafe"])
    parser.add_argument("--sync-interval-ms", type=int, default=0,
                        help="set NONODB_SYNC_INTERVAL_MS; implies relaxed durability")
    parser.add_argument("--skip-rust", action="store_true")
    parser.add_argument("--json", action="store_true", help="print the rows as JSON")
    args = parser.parse_args()

    if not DAEMON.exists():
        print(f"missing daemon: {DAEMON}", file=sys.stderr)
        return 2
    have_rust = LOADGEN.exists() and not args.skip_rust
    if not have_rust:
        print(f"no Rust harness at {LOADGEN}; skipping that arm", file=sys.stderr)

    durability = "relaxed" if args.sync_interval_ms else args.durability
    extra_env = {}
    if args.sync_interval_ms:
        extra_env["NONODB_SYNC_INTERVAL_MS"] = str(args.sync_interval_ms)
    if durability == "unsafe":
        extra_env["NONODB_ALLOW_UNSAFE_WRITES"] = "1"
    state = host_state(args)
    print(f"host: fsync {state['fsync_ms']} ms, load {state['load1']}, "
          f"durability {durability}")
    rows: list[dict[str, object]] = []
    for rep in range(args.reps):
        if args.reps > 1:
            print(f"rep {rep + 1}")
        daemon = Daemon(extra_env)
        try:
            rows.append(summarise(f"python {durability}",
                                  python_arm(daemon.sock, args.threads, args.per_thread,
                                             durability)))
            if have_rust:
                rows.append(summarise(f"rust {durability}",
                                      rust_arm(daemon.sock, args.threads, args.per_thread,
                                               durability)))
        finally:
            daemon.close()
    end = host_state(args)
    print(f"host end: fsync {end['fsync_ms']} ms, load {end['load1']}")
    if args.json:
        print(json.dumps(rows, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
