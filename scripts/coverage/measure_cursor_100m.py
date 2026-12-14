#!/usr/bin/env python3
"""Measure the 100M 500-document $in cursor on the read-only tier-a view."""
from __future__ import annotations
import hashlib, json, os, subprocess, sys, time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402
ROOT_PATH = ROOT / "data/coverage-work/tier-a-100m"
SOCK = ROOT / "data/coverage-work/cursor-100m.sock"
DAEMON = ROOT / "target/release/nonodb-daemon"

def main() -> int:
    SOCK.unlink(missing_ok=True)
    env = os.environ.copy(); env.update({"NONODB_DATA": str(ROOT_PATH), "NONODB_SOCK": str(SOCK), "NONODB_LOG": "warn", "NONODB_CACHE_TTL": "0", "NONODB_REQUEST_TIMEOUT": "120"})
    p = subprocess.Popen([str(DAEMON)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(2400):
            if SOCK.exists(): break
            if p.poll() is not None: raise RuntimeError(f"daemon exited {p.returncode}")
            time.sleep(0.05)
        db = NonoDB(str(SOCK), cache_ttl=0, timeout=120)
        try:
            sample = db.exec({"op": "find", "coll": "docs", "filter": {}, "limit": 500})
            ids = [row["_id"] for row in sample]
            request = {"op": "find_cursor", "coll": "docs", "filter": {"_id": {"$in": "500 sampled ids"}}, "batch_size": 100, "limit": 500}
            query = json.dumps(request, sort_keys=True).encode()
            runs = []
            for _ in range(3):
                started = time.perf_counter()
                drained = sum(1 for _ in db.collection("docs").find_cursor({"_id": {"$in": ids[:500]}}, batch_size=100, limit=500))
                runs.append(round((time.perf_counter() - started) * 1000, 3))
            out = {"artifact": "data/coverage/replication/cursor-100m.json", "build_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(), "daemon_sha256": hashlib.sha256(DAEMON.read_bytes()).hexdigest(), "root": str(ROOT_PATH.relative_to(ROOT)), "query": request, "query_sha256": hashlib.sha256(query).hexdigest(), "cursor_ms": sorted(runs)[1], "runs_ms": runs, "drained": drained, "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
            (ROOT / "data/coverage/replication/cursor-100m.json").write_text(json.dumps(out, indent=2) + "\n")
            print(json.dumps(out, indent=2)); return 0
        finally: db.close()
    finally:
        p.terminate()
        try: p.wait(20)
        except subprocess.TimeoutExpired: p.kill(); p.wait()

if __name__ == "__main__": raise SystemExit(main())
