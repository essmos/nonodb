#!/usr/bin/env python3
"""Compound unique indexes, duplicate-skipping inserts, delete_many, describe.

    cargo build -p nonodb-daemon
    python3 scripts/timeseries_ingest_test.py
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
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-timeseries-ingest-"))
    sock = tmp / "nonodb.sock"
    log = tmp / "daemon.log"
    env = os.environ.copy()
    env.update(
        NONODB_DATA=str(tmp / "data"),
        NONODB_SOCK=str(sock),
        NONODB_LOG="warn",
    )
    fh = log.open("wb")
    proc = subprocess.Popen([str(BIN)], env=env, stdout=fh, stderr=subprocess.STDOUT)
    fh.close()
    try:
        wait_socket(sock, proc)
        call(
            sock,
            {
                "op": "create_collection",
                "coll": "bars",
                "profile": "timeseries",
                "timeseries": {"timeField": "t", "metaField": "sym", "expireAfterSeconds": 3600},
            },
        )
        created = call(
            sock,
            {
                "op": "create_indexes",
                "coll": "bars",
                "indexes": [
                    {
                        "name": "uniq_sym_t",
                        "fields": [["sym", 1], ["t", 1]],
                        "unique": True,
                    }
                ],
            },
        )
        assert created["created"] == ["sym+t"], created

        now = int(time.time() * 1000)
        first = call(
            sock,
            {
                "op": "insert_many",
                "coll": "bars",
                "docs": [
                    {"sym": "a", "t": now, "v": 1},
                    {"sym": "a", "t": now, "v": 2},
                    {"sym": "b", "t": now, "v": 3},
                ],
                "ignore_duplicates": True,
            },
        )
        assert first["inserted"] == 2 and first["skipped"] == 1, first

        again = call(
            sock,
            {
                "op": "insert_many",
                "coll": "bars",
                "docs": [
                    {"sym": "a", "t": now, "v": 9},
                    {"sym": "b", "t": now, "v": 9},
                ],
                "ignore_duplicates": True,
            },
        )
        assert again["inserted"] == 0 and again["skipped"] == 2, again
        assert call(sock, {"op": "count", "coll": "bars", "filter": {}})["count"] == 2

        described = call(sock, {"op": "describe_collection", "coll": "bars"})
        assert described["profile"] == "timeseries", described
        assert described["ttl_seconds"] == 3600, described
        assert described["stats"]["rows"] == 2, described
        assert described["stats"]["series"] == 2, described
        assert any(
            index["fields"] == ["sym", "t"] and index["unique"] for index in described["indexes"]
        ), described

        deleted = call(sock, {"op": "delete_many", "coll": "bars", "filter": {"sym": "a"}})
        assert deleted["deleted"] == 1, deleted
        assert call(sock, {"op": "count", "coll": "bars", "filter": {}})["count"] == 1

        # The old `multi` spelling remains available and does the same thing.
        deleted = call(sock, {"op": "delete", "coll": "bars", "filter": {}, "multi": True})
        assert deleted["deleted"] == 1, deleted
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        if proc.returncode not in (0, -15, 143):
            print(log.read_text(errors="replace"), file=sys.stderr)
            return 1
    print("time-series ingest indexes/ignore_duplicates/delete_many/describe: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
