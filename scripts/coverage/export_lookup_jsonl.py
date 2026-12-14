#!/usr/bin/env python3
"""Export the frozen lookup_bench 1M source to JSONL without mutating it."""
from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402

SRC = ROOT / "data" / "coverage-build" / "source-lookup"
SOCK = ROOT / "data" / "coverage-build" / "source.sock"
OUT = ROOT / "data" / "coverage-build" / "lookup-bench-1m.jsonl"
DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/release/nonodb-daemon"))


def main() -> int:
    if OUT.exists() and OUT.stat().st_size > 0:
        print(f"reusing {OUT} ({OUT.stat().st_size} bytes)")
        return 0
    shutil.rmtree(SRC, ignore_errors=True)
    SRC.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(ROOT / "data" / "lookup-single-1m", SRC, symlinks=True)
    try:
        SOCK.unlink()
    except FileNotFoundError:
        pass
    env = os.environ.copy()
    env.update({"NONODB_DATA": str(SRC), "NONODB_SOCK": str(SOCK), "NONODB_LOG": "warn"})
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    try:
        deadline = time.monotonic() + 30
        while not SOCK.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        db = NonoDB(str(SOCK), cache_ttl=0.0, timeout=300.0)
        try:
            total = db.exec({"op": "count", "coll": "lookup_bench", "filter": {}})["count"]
            if total != 1_000_000:
                raise RuntimeError(f"source count {total}")
            with OUT.open("w") as fh:
                written = 0
                offset = 0
                while written < total:
                    rows = db.exec({"op": "find", "coll": "lookup_bench", "filter": {}, "sort": [["_id", 1]], "skip": offset, "limit": 5000})
                    if not rows:
                        break
                    for row in rows:
                        fh.write(json.dumps(row, separators=(",", ":")) + "\n")
                    written += len(rows)
                    offset += len(rows)
                    if written % 100000 == 0:
                        print(f"exported {written}/{total}", flush=True)
            if written != total:
                raise RuntimeError(f"exported {written} != {total}")
        finally:
            db.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
        shutil.rmtree(SRC, ignore_errors=True)
    print(f"wrote {OUT} bytes={OUT.stat().st_size}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
