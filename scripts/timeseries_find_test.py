#!/usr/bin/env python3
"""Time-series find/count filters, sorting, and sealed buckets.

    cargo build -p nonodb-daemon
    python3 scripts/timeseries_find_test.py
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))


def request(sock: Path, payload: dict) -> tuple[int, dict]:
    body = json.dumps(payload).encode()
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(30)
        s.connect(str(sock))
        s.sendall(
            f"POST /v1/exec HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
            + body
        )
        raw = b""
        while True:
            chunk = s.recv(65536)
            if not chunk:
                break
            raw += chunk
    head, _, raw_body = raw.partition(b"\r\n\r\n")
    status = int(head.split(b" ", 2)[1])
    if raw_body.startswith(b"{"):
        return status, json.loads(raw_body)
    payload = b""
    rest = raw_body
    while rest:
        line, _, rest = rest.partition(b"\r\n")
        try:
            size = int(line.split(b";", 1)[0], 16)
        except ValueError:
            payload = rest
            break
        if size == 0:
            break
        payload += rest[:size]
        rest = rest[size + 2 :]
    return status, json.loads(payload)


def call(sock: Path, payload: dict) -> dict:
    status, data = request(sock, payload)
    if status != 200 or not data.get("ok"):
        raise AssertionError(f"HTTP {status}: {data}")
    return data["result"]


def wait_socket(path: Path, proc: subprocess.Popen[bytes], timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited with {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("daemon socket did not appear")


def main() -> int:
    if not BIN.is_file():
        print(f"missing binary: {BIN}; run cargo build", file=sys.stderr)
        return 2
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-timeseries-find-"))
    sock = tmp / "nonodb.sock"
    env = os.environ.copy()
    env.update(NONODB_DATA=str(tmp / "data"), NONODB_SOCK=str(sock), NONODB_LOG="warn")
    proc = subprocess.Popen(
        [str(BIN)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    try:
        wait_socket(sock, proc)
        call(
            sock,
            {
                "op": "create_collection",
                "coll": "bars",
                "profile": "timeseries",
                "timeseries": {"timeField": "t", "metaField": "sym"},
            },
        )
        docs = []
        for i in range(4000):
            day = i // 288
            minute = (i % 288) * 5
            docs.append(
                {
                    "_id": f"d{i}",
                    "sym": f"S{i % 2}",
                    "day": f"2026-06-{day + 1:02d}",
                    "t": f"2026-06-{day + 1:02d}T{minute // 60:02d}:{minute % 60:02d}:00Z",
                    "v": i,
                }
            )
        for start in range(0, len(docs), 1000):
            call(
                sock,
                {"op": "insert_many", "coll": "bars", "docs": docs[start : start + 1000]},
            )

        window = {
            "sym": "S0",
            "t": {
                "$gte": "2026-06-01T00:00:00Z",
                "$lt": "2026-07-01T00:00:00Z",
            },
        }
        aggregate = call(
            sock,
            {
                "op": "aggregate",
                "coll": "bars",
                "pipeline": [{"$match": window}, {"$count": "n"}],
            },
        )["results"]
        assert aggregate == [{"n": 2000}], aggregate

        ascending = call(
            sock,
            {
                "op": "find",
                "coll": "bars",
                "filter": window,
                "sort": [["t", 1]],
                "limit": 50000,
            },
        )
        assert len(ascending) == 2000, len(ascending)
        assert ascending[0]["t"] == "2026-06-01T00:00:00Z", ascending[0]
        assert ascending[-1]["t"] == "2026-06-14T21:10:00Z", ascending[-1]

        unsorted = call(
            sock,
            {"op": "find", "coll": "bars", "filter": window, "limit": 50000},
        )
        assert len(unsorted) == 2000, len(unsorted)

        descending = call(
            sock,
            {"op": "find", "coll": "bars", "filter": {}, "sort": [["t", -1]], "limit": 25},
        )
        assert len(descending) == 25, len(descending)
        assert len({doc["_id"] for doc in descending}) == 25, "duplicate rows"

        count = call(sock, {"op": "count", "coll": "bars", "filter": window})["count"]
        assert count == 2000, count

        day = call(
            sock,
            {
                "op": "find",
                "coll": "bars",
                "filter": {"sym": "S0", "day": "2026-06-02"},
                "limit": 50000,
            },
        )
        assert len(day) == 144, len(day)
        assert all(doc["day"] == "2026-06-02" and doc["sym"] == "S0" for doc in day)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    print("timeseries_find_test: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
