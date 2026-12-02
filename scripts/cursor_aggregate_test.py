#!/usr/bin/env python3
"""cursor_aggregate streams $group results even when regular aggregate is capped."""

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
        s.settimeout(300)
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
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-cursor-agg-"))
    sock = tmp / "nonodb.sock"
    env = os.environ.copy()
    env.update(
        NONODB_DATA=str(tmp / "data"),
        NONODB_SOCK=str(sock),
        NONODB_LOG="warn",
        NONODB_AGGREGATE_MAX_DOCS="100",
    )
    proc = subprocess.Popen([str(BIN)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_socket(sock, proc)
        call(sock, {"op": "create_collection", "coll": "events", "profile": "standard"})
        total = int(os.environ.get("CURSOR_AGG_DOCS", "500"))
        docs = [{"k": i, "v": i} for i in range(total)]
        for start in range(0, len(docs), 20_000):
            call(sock, {"op": "insert_many", "coll": "events", "docs": docs[start : start + 20_000]})
        pipeline = [
            {"$match": {}},
            {"$sort": {"k": 1}},
            {"$group": {"_id": "$k", "n": {"$sum": 1}}},
            {"$sort": {"_id": 1}},
        ]

        status, capped = request(sock, {"op": "aggregate", "coll": "events", "pipeline": pipeline})
        assert status in (400, 422) and capped["error"]["code"] in (
            "invalid_query",
            "resource_exhausted",
        ), (status, capped)

        first = call(
            sock,
            {
                "op": "cursor_aggregate",
                "coll": "events",
                "pipeline": pipeline,
                "batch_size": 100,
            },
        )
        ids = [row["_id"] for row in first["docs"]]
        cursor_id = first["cursor_id"]
        has_more = first["has_more"]
        while has_more:
            page = call(sock, {"op": "get_more", "cursor_id": cursor_id, "batch_size": 100})
            ids.extend(row["_id"] for row in page["docs"])
            has_more = page["has_more"]
        assert ids == list(range(total)), (len(ids), ids[:5], ids[-5:])
        print("cursor aggregate $group stream: ok")
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
