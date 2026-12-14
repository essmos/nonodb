#!/usr/bin/env python3
"""Exact filtered-$group check above the per-shard find budget.

Runs without NONODB_AGGREGATE_ALLOW_SCAN on the 1M fixture and compares the
grouped count/sum with the collection count.
"""
from __future__ import annotations
import hashlib, json, os, subprocess, sys, time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402
DAEMON = ROOT / "target/release/nonodb-daemon"
OUT = ROOT / "data/coverage/filtered-group-1m-check.json"

def wait_socket(sock, proc, seconds=120):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if sock.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited {proc.returncode}")
        time.sleep(.05)
    raise RuntimeError("socket timeout")

def main() -> int:
    sock = ROOT / "data/coverage-work/filtered-1m-check.sock"
    sock.unlink(missing_ok=True)
    env = os.environ.copy()
    env.update({"NONODB_DATA": str(ROOT / "data/comparable-1m"), "NONODB_SOCK": str(sock),
                "NONODB_LOG": "warn", "NONODB_CACHE_TTL": "0", "NONODB_REQUEST_TIMEOUT": "300",
                "NONODB_ALLOW_SUFFIX_SHARD_KEY": "1"})
    env.pop("NONODB_AGGREGATE_ALLOW_SCAN", None)
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_socket(sock, proc)
        db = NonoDB(str(sock), cache_ttl=0, timeout=300)
        count = db.exec({"op": "count", "coll": "docs", "filter": {}})["count"]
        started = time.perf_counter_ns()
        result = db.exec({"op": "aggregate", "coll": "docs", "pipeline": [
            {"$match": {"n": {"$gte": 0}}},
            {"$group": {"_id": None, "n": {"$sum": 1}, "sum": {"$sum": "$n"}}},
        ]})
        cold_ms = (time.perf_counter_ns() - started) / 1e6
        row = result["results"][0]
        report = {
            "artifact": str(OUT.relative_to(ROOT)),
            "build": {"commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                      "daemon_sha256": hashlib.sha256(DAEMON.read_bytes()).hexdigest()},
            "allow_scan": False,
            "collection_count": count,
            "group_count": row["n"],
            "group_sum": row["sum"],
            "cold_ms": round(cold_ms, 6),
            "exact": row["n"] == count,
        }
        OUT.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report, indent=2))
        return 0 if report["exact"] else 1
    finally:
        try:
            db.close()
        except Exception:
            pass
        proc.terminate()
        proc.wait(20)

if __name__ == "__main__":
    raise SystemExit(main())
