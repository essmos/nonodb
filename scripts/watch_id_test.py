#!/usr/bin/env python3
"""Stream watch rejects legacy/non-sortable ids and warns on mixed collections."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))


def request(sock: Path, payload: dict) -> tuple[int, dict]:
    body = json.dumps(payload).encode()
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(15)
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
    try:
        return status, json.loads(payload)
    except json.JSONDecodeError:
        return status, {"ok": False, "error": payload.decode(errors="replace")}


def call(sock: Path, payload: dict) -> dict:
    status, data = request(sock, payload)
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
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-watch-id-"))
    sock = tmp / "nonodb.sock"
    env = os.environ.copy()
    env.update(NONODB_DATA=str(tmp / "data"), NONODB_SOCK=str(sock), NONODB_LOG="warn")
    proc = subprocess.Popen([str(BIN)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_socket(sock, proc)

        call(sock, {"op": "create_stream", "coll": "events"})
        first = call(sock, {"op": "insert", "coll": "events", "doc": {"n": 2}})["inserted_id"]
        second = call(sock, {"op": "insert", "coll": "events", "doc": {"n": 3}})["inserted_id"]
        assert len(first) == 26 and len(second) == 26
        result = call(
            sock, {"op": "watch", "coll": "events", "after": first, "wait_ms": 0}
        )
        assert [event["_id"] for event in result["events"]] == [second], result
        assert result["warnings"] == [], result

        # A caller-supplied 26-character id is syntactically valid but is not
        # derived from _seq. It marks the stream unsafe and cannot be a cursor.
        call(sock, {"op": "create_stream", "coll": "random"})
        random_id = "Z" * 26
        call(sock, {"op": "insert", "coll": "random", "doc": {"_id": random_id, "n": 1}})
        status, data = request(
            sock, {"op": "watch", "coll": "random", "after": random_id, "wait_ms": 0}
        )
        assert status == 400 and data["error"]["code"] == "invalid_query", (status, data)
        assert "_seq" in data["error"]["message"], data
        result = call(sock, {"op": "watch", "coll": "random", "wait_ms": 0})
        assert result["warnings"], result
        assert "unsafe" in result["warnings"][0].lower(), result

        # A collection with pre-0.36 ids becomes a stream, then watch must not
        # silently return the wrong page.
        legacy = str(uuid.uuid4())
        call(sock, {"op": "insert", "coll": "legacy", "doc": {"_id": legacy, "n": 1}})
        call(sock, {"op": "create_stream", "coll": "legacy"})
        status, data = request(
            sock, {"op": "watch", "coll": "legacy", "after": legacy, "wait_ms": 0}
        )
        assert status == 400 and data["error"]["code"] == "invalid_query", (status, data)
        assert "legacy" in data["error"]["message"].lower(), data

        # Without `after`, the collection is still readable but carries a
        # migration warning instead of pretending the order is safe.
        result = call(sock, {"op": "watch", "coll": "legacy", "wait_ms": 0})
        assert result["warnings"], result
        assert "legacy" in result["warnings"][0].lower(), result
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
    print("watch stream id safety: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
