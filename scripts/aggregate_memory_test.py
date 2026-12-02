#!/usr/bin/env python3
"""Aggregation resource limits return an error without killing the daemon.

    cargo build -p nonodb-daemon
    python3 scripts/aggregate_memory_test.py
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


def request(sock: Path, path: str, payload: dict) -> tuple[int, dict]:
    body = json.dumps(payload).encode()
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(20)
        s.connect(str(sock))
        s.sendall(
            f"POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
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
    try:
        return status, json.loads(payload)
    except json.JSONDecodeError:
        return status, {"ok": False, "error": payload.decode(errors="replace")}


def call(sock: Path, payload: dict) -> dict:
    status, data = request(sock, "/v1/exec", payload)
    if status != 200 or not data.get("ok"):
        raise AssertionError(f"HTTP {status}: {data}")
    return data["result"]


def wait_socket(path: Path, proc: subprocess.Popen[bytes], timeout: float = 15.0) -> None:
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
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-aggregate-memory-"))
    sock = tmp / "nonodb.sock"
    log = tmp / "daemon.log"
    env = os.environ.copy()
    env.update(
        NONODB_DATA=str(tmp / "data"),
        NONODB_SOCK=str(sock),
        NONODB_AGGREGATE_MAX_DOCS="50",
        NONODB_LOG="warn",
    )
    fh = log.open("wb")
    proc = subprocess.Popen([str(BIN)], env=env, stdout=fh, stderr=subprocess.STDOUT)
    fh.close()
    try:
        wait_socket(sock, proc)
        docs = [{"_id": f"d{i}", "x": i} for i in range(60)]
        call(sock, {"op": "insert_many", "coll": "docs", "docs": docs})
        pipeline = [
            {"$group": {"_id": "$x", "n": {"$sum": 1}}},
            {"$match": {"n": {"$gt": 1}}},
            {"$limit": 3},
        ]
        status, data = request(
            sock, "/v1/exec", {"op": "aggregate", "coll": "docs", "pipeline": pipeline}
        )
        assert status == 422, (status, data)
        assert data.get("ok") is False, data
        assert data["error"]["code"] == "resource_exhausted", data
        assert "more than 50 groups" in data["error"]["message"], data

        # The daemon is still serving requests after rejecting the query.
        assert call(sock, {"op": "count", "coll": "docs", "filter": {}})["count"] == 60
        assert proc.poll() is None

        # A selective $match keeps the same pipeline within the limit.
        result = call(
            sock,
            {
                "op": "aggregate",
                "coll": "docs",
                "pipeline": [{"$match": {"x": {"$lte": 4}}}] + pipeline,
            },
        )
        assert result["results"] == [], result

        # Time-series groups take the streaming path; the same guard applies.
        call(
            sock,
            {
                "op": "create_collection",
                "coll": "ts",
                "profile": "timeseries",
                "timeseries": {"timeField": "t", "metaField": "sym"},
            },
        )
        ts_docs = [{"sym": f"s{i % 10}", "t": i, "v": i} for i in range(60)]
        call(sock, {"op": "insert_many", "coll": "ts", "docs": ts_docs})
        status, data = request(
            sock,
            "/v1/exec",
            {
                "op": "aggregate",
                "coll": "ts",
                "pipeline": [
                    {"$group": {"_id": {"sym": "$sym", "t": "$t"}, "n": {"$sum": 1}}},
                    {"$limit": 3},
                ],
            },
        )
        assert status == 422, (status, data)
        assert data["error"]["code"] == "resource_exhausted", data
        assert call(sock, {"op": "count", "coll": "ts", "filter": {}})["count"] == 60
        assert proc.poll() is None
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        if proc.returncode not in (0, -15, 143):
            print(log.read_text(errors="replace"), file=sys.stderr)
            return 1
    print("aggregate resource limits: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
