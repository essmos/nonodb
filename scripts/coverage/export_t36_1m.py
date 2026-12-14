#!/usr/bin/env python3
"""Export the existing 1M sharded fixture to JSONL.gz for the T36 profile builds."""
from __future__ import annotations
import gzip, json, os, signal, socket, subprocess, sys, time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB

DAEMON = ROOT / "target/release/nonodb-daemon"
SRC = ROOT / "data/comparable-1m"
OUT = ROOT / "data/coverage-work/t36-1m.jsonl.gz"
SOCK = ROOT / "data/coverage-work/t36-export.sock"

def main() -> None:
    SOCK.unlink(missing_ok=True)
    env = os.environ.copy()
    env.update({"NONODB_DATA": str(SRC), "NONODB_SOCK": str(SOCK), "NONODB_LOG": "warn",
                "NONODB_CACHE_TTL": "0", "NONODB_REQUEST_TIMEOUT": "600",
                "NONODB_ALLOW_SUFFIX_SHARD_KEY": "1"})
    log = open(ROOT / "data/coverage-work/t36-export.log", "w")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
    try:
        for _ in range(4000):
            if SOCK.exists():
                s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                try: s.connect(str(SOCK)); s.close(); break
                except OSError: s.close()
            if proc.poll() is not None: raise RuntimeError("daemon exited")
            time.sleep(.05)
        db = NonoDB(str(SOCK), cache_ttl=0, timeout=600)
        coll = db.collection("docs")
        total = coll.count({})
        written = 0
        after = None
        started = time.monotonic()
        with gzip.open(OUT, "wt", compresslevel=6) as out:
            while True:
                q = {} if after is None else {"_id": {"$gt": after}}
                rows = coll.find(q, sort=[("_id", 1)], limit=10000)
                if not rows:
                    break
                for row in rows:
                    out.write(json.dumps(row, separators=(",", ":")) + "\n")
                written += len(rows)
                after = rows[-1]["_id"]
                if written % 100000 == 0:
                    print(f"exported {written}/{total} in {time.monotonic()-started:.1f}s", flush=True)
        print(f"done exported={written} source_count={total} elapsed={time.monotonic()-started:.1f}s", flush=True)
        db.close()
    finally:
        try: os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError: pass
        try: proc.wait(20)
        except subprocess.TimeoutExpired: proc.kill()
        log.close()

if __name__ == "__main__": main()
