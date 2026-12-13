#!/usr/bin/env python3
"""Find memory guard: unbounded caps and resource_exhausted over HTTP.

    cargo build -p nonodb-daemon
    python3 scripts/find_memory_test.py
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


def call(sock: Path, payload: dict, expect: int = 200) -> dict:
    status, data = request(sock, payload)
    if status != expect:
        raise AssertionError(f"HTTP {status}: {data}")
    if expect == 200 and not data.get("ok"):
        raise AssertionError(data)
    return data


def wait_socket(path: Path, proc: subprocess.Popen[bytes], timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited with {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("daemon socket did not appear")


def start(tmp: Path, name: str, extra: dict[str, str]):
    sock = tmp / f"{name}.sock"
    env = os.environ.copy()
    env.update(NONODB_DATA=str(tmp / name), NONODB_SOCK=str(sock), NONODB_LOG="warn")
    env.update(extra)
    proc = subprocess.Popen(
        [str(BIN)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    wait_socket(sock, proc)
    return sock, proc


def stop(proc: subprocess.Popen[bytes]) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


def main() -> int:
    if not BIN.is_file():
        print(f"missing binary: {BIN}; run cargo build", file=sys.stderr)
        return 2
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-find-memory-"))

    proc = None
    try:
        sock, proc = start(
            tmp,
            "cap",
            {"NONODB_FIND_MAX_DOCS": "10", "NONODB_MEMORY_DISABLE": "1"},
        )
        docs = [{"_id": f"d{i}", "n": i} for i in range(20)]
        call(sock, {"op": "insert_many", "coll": "docs", "docs": docs})

        limited = call(sock, {"op": "find", "coll": "docs", "limit": 5})
        assert len(limited["result"]) == 5, limited

        one = call(sock, {"op": "find_one", "coll": "docs", "filter": {"_id": "d0"}})
        assert one["result"]["_id"] == "d0", one

        unbounded = call(sock, {"op": "find", "coll": "docs"}, expect=422)
        assert not unbounded.get("ok"), unbounded
        assert unbounded["error"]["code"] == "resource_exhausted", unbounded
        assert "unbounded" in unbounded["error"]["message"], unbounded
        stop(proc)
        proc = None

        sock, proc = start(
            tmp,
            "budget",
            {"NONODB_MEMORY_LIMIT_BYTES": "1", "NONODB_FIND_MAX_DOCS": "100000"},
        )
        call(sock, {"op": "insert", "coll": "docs", "doc": {"_id": "one", "n": 1}})
        guarded = call(
            sock,
            {"op": "find", "coll": "docs", "filter": {"_id": "one"}, "limit": 1},
            expect=422,
        )
        assert guarded["error"]["code"] == "resource_exhausted", guarded
        count = call(sock, {"op": "count", "coll": "docs", "filter": {}})
        assert count["result"]["count"] == 1, count
    finally:
        if proc is not None:
            stop(proc)

    print("find_memory_test: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
