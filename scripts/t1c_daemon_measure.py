#!/usr/bin/env python3
"""Measure the user-facing T1c operations through the daemon."""
from __future__ import annotations

import argparse
import json
import os
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/release/nonodb-daemon"))
OPS = {
    "get_collection_metrics": lambda coll: {"op": "get_collection_metrics", "coll": coll},
    "get_collection_columnar": lambda coll: {"op": "get_collection_columnar", "coll": coll},
    "index_status": lambda coll: {"op": "index_status", "coll": coll},
    "backfill_collection_ttl": lambda coll: {
        "op": "backfill_collection_ttl",
        "coll": coll,
        "field": "ts",
        "ttl_seconds": 3600,
        "limit": 100,
        "dry_run": True,
    },
}


def start(data_root: Path, sock: Path, log: Path) -> subprocess.Popen[bytes]:
    env = os.environ.copy()
    env.update({
        "NONODB_DATA": str(data_root),
        "NONODB_SOCK": str(sock),
        "NONODB_LOG": "warn",
        "NONODB_CACHE_TTL": "0",
    })
    fh = log.open("ab")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=fh, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if sock.exists():
            return proc
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited {proc.returncode}; see {log}")
        time.sleep(0.05)
    raise RuntimeError("daemon socket timeout")


def stop(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--collection", required=True)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if not DAEMON.is_file():
        print(f"missing daemon: {DAEMON}", file=sys.stderr)
        return 2
    work = Path(tempfile.mkdtemp(prefix="nonodb-t1c-daemon-"))
    sock = work / "nonodb.sock"
    log = work / "daemon.log"
    proc = start(args.root, sock, log)
    try:
        db = NonoDB(str(sock), database=args.database, cache_ttl=0.0, timeout=300.0)
        samples: dict[str, list[float]] = {name: [] for name in OPS}
        for run in range(1, args.runs + 1):
            for name, payload in OPS.items():
                print(f"run {run} {name}", flush=True)
                started = time.perf_counter()
                out = db.exec(payload(args.collection))
                samples[name].append((time.perf_counter() - started) * 1000.0)
                if name == "backfill_collection_ttl":
                    result = out.get("result", {})
                    samples.setdefault("backfill_scanned", []).append(float(result.get("scanned", 0)))
        db.close()
    finally:
        stop(proc)
    result = {
        "daemon": str(DAEMON),
        "data_root": str(args.root),
        "database": args.database,
        "collection": args.collection,
        "runs": args.runs,
        "samples_ms": samples,
        "medians_ms": {name: statistics.median(values) for name, values in samples.items()},
        "daemon_log": str(log),
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, indent=2) + "\n")
    for name, values in samples.items():
        print(f"{name:<28} median={statistics.median(values):9.3f} ms runs={values}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
