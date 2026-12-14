#!/usr/bin/env python3
"""Measure the MongoDB wire read commands at 1M and 100M on the contract shape."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import socket
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORK = ROOT / "data" / "coverage-work"
DAEMON = ROOT / "target" / "release" / "nonodb-daemon"
ROOTS = {"1m": ROOT / "data/comparable-1m", "100m": WORK / "tier-a-100m"}
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402


def pct(samples, p):
    ordered = sorted(samples)
    return ordered[min(len(ordered) - 1, int(len(ordered) * p))]


def run(size: str, runs: int) -> dict:
    from pymongo import MongoClient

    root = ROOTS[size]
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    sock = WORK / f"wire-{size}.sock"
    try:
        sock.unlink()
    except FileNotFoundError:
        pass
    env = os.environ.copy()
    env.update({
        "NONODB_DATA": str(root),
        "NONODB_SOCK": str(sock),
        "NONODB_LOG": "warn",
        "NONODB_MONGO_ADDR": f"127.0.0.1:{port}",
        "NONODB_CACHE_TTL": "0",
        "NONODB_MEMORY_LIMIT_BYTES": str(6 * 1024**3),
    })
    log = (WORK / f"wire-{size}-daemon.log").open("wb")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline and not sock.exists():
            if proc.poll() is not None:
                raise RuntimeError(f"daemon exited {proc.returncode}")
            time.sleep(0.05)
        client = MongoClient(f"mongodb://127.0.0.1:{port}/?directConnection=true", serverSelectionTimeoutMS=10000)
        db = client["default"]
        commands = {
            "wire_hello_buildInfo_getParameter": [
                lambda: db.command("hello"),
                lambda: db.command("buildInfo"),
                lambda: db.command("getParameter", 1),
            ],
        }
        operations = {}
        for name, fns in commands.items():
            per_run = []
            for _ in range(runs):
                values = []
                for _ in range(20):
                    start = time.perf_counter_ns()
                    for fn in fns:
                        fn()
                    values.append((time.perf_counter_ns() - start) / 1e6 / len(fns))
                per_run.append({"p50_ms": pct(values, 0.50), "p95_ms": pct(values, 0.95), "samples": len(values)})
            operations[name] = {
                "tier": "A",
                "budget": 3.0,
                "p50_ms": round(statistics.median(item["p50_ms"] for item in per_run), 6),
                "p95_ms": round(statistics.median(item["p95_ms"] for item in per_run), 6),
                "runs": per_run,
                "iterations": 20,
                "payload": {"op": "mongo", "commands": ["hello", "buildInfo", "getParameter"]},
            }
        client.close()
        return {"root": str(root.relative_to(ROOT)), "documents": 1000000 if size == "1m" else 100000045, "runs": runs, "operations": operations}
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--only", choices=["1m", "100m"])
    ap.add_argument("--out", type=Path, default=WORK / "wire.json")
    args = ap.parse_args()
    sizes = [args.only] if args.only else ["1m", "100m"]
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    payload = {"artifact": "data/coverage/measure-wire.json", "tier": "A", "build": {"commit": commit, "daemon_sha256": hashlib.sha256(DAEMON.read_bytes()).hexdigest()}, "sizes": {}}
    for size in sizes:
        payload["sizes"][size] = run(size, args.runs)
    args.out.write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps(payload, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
