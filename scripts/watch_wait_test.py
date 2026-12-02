#!/usr/bin/env python3
"""Long-poll watch honors wait_ms above the old one-second clamp."""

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


def call(sock: Path, payload: dict) -> dict:
    body = json.dumps(payload).encode()
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(20)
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
    data = json.loads(raw_body.split(b"\r\n\r\n")[-1] if not raw_body.startswith(b"{") else raw_body)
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
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-watch-wait-"))
    sock = tmp / "nonodb.sock"
    env = os.environ.copy()
    env.update(NONODB_DATA=str(tmp / "data"), NONODB_SOCK=str(sock), NONODB_LOG="warn")
    proc = subprocess.Popen([str(BIN)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_socket(sock, proc)
        call(sock, {"op": "create_stream", "coll": "events"})
        last = call(sock, {"op": "insert", "coll": "events", "doc": {"n": 1}})["inserted_id"]
        started = time.monotonic()
        result = call(sock, {"op": "watch", "coll": "events", "after": last, "wait_ms": 1500})
        elapsed = time.monotonic() - started
        assert result["timed_out"] is True, result
        assert elapsed >= 1.25, (elapsed, result)
        assert result["waited_ms"] >= 1250, result
        # timeout_ms remains the canonical spelling.
        result = call(sock, {"op": "watch", "coll": "events", "after": last, "timeout_ms": 1200})
        assert result["timed_out"] is True and result["waited_ms"] >= 1000, result
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
    print("watch wait_ms: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
