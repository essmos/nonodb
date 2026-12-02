#!/usr/bin/env python3
"""PITR keeps field-vault ciphertext, kid and blind indexes usable."""

from __future__ import annotations

import base64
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
CLI = Path(os.environ.get("NONODB_CLI", ROOT / "target/debug/nonodb-cli"))
KEY = base64.b64encode(b"\x07" * 32).decode()
BETA_KEY = base64.b64encode(b"\x09" * 32).decode()
ACME_HEADERS = {
    "X-NonoDB-Tenant": "acme",
    "X-NonoDB-Key-Id": "acme:v1",
    "X-NonoDB-Key": KEY,
}
BETA_HEADERS = {
    "X-NonoDB-Tenant": "beta",
    "X-NonoDB-Key-Id": "beta:v1",
    "X-NonoDB-Key": BETA_KEY,
}


def main() -> int:
    if not BIN.is_file() or not CLI.is_file():
        print(f"missing binaries: {BIN} {CLI}; run cargo build", file=sys.stderr)
        return 2
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-vault-pitr-"))
    data = tmp / "data"
    sock = tmp / "nonodb.sock"
    snapshots = tmp / "snapshots"
    proc: subprocess.Popen[bytes] | None = None
    env = os.environ.copy()
    env.update(
        NONODB_DATA=str(data),
        NONODB_SOCK=str(sock),
        NONODB_LOG="warn",
        NONODB_PITR_ENABLED="1",
        NONODB_SNAPSHOT_DIR=str(snapshots),
        NONODB_SNAPSHOT_INTERVAL="1",
        NONODB_SNAPSHOT_KEEP="3",
        NONODB_PITR_WINDOW_SECS="3600",
        NONODB_WAL_SEGMENT_BYTES="4096",
        NONODB_WAL_MAX_BYTES="8MiB",
    )

    def start(path: Path, socket_path: Path, extra: dict[str, str] | None = None) -> None:
        nonlocal proc
        if socket_path.exists():
            socket_path.unlink()
        selected = env.copy()
        selected.update(NONODB_DATA=str(path), NONODB_SOCK=str(socket_path))
        if extra:
            selected.update(extra)
        proc = subprocess.Popen(
            [str(BIN)], env=selected, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )

    def stop() -> None:
        nonlocal proc
        if proc is None:
            return
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
        proc = None

    def wait_socket(path: Path) -> None:
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if proc is not None and proc.poll() is not None:
                raise RuntimeError(f"daemon exited with {proc.returncode}")
            if path.exists():
                try:
                    with socket.socket(socket.AF_UNIX) as conn:
                        conn.settimeout(0.5)
                        conn.connect(str(path))
                    return
                except OSError:
                    pass
            time.sleep(0.05)
        raise RuntimeError("daemon socket did not appear")

    def call(
        payload: dict, path: Path = sock, headers: dict[str, str] | None = None
    ) -> dict:
        body = json.dumps(payload).encode()
        selected = headers or ACME_HEADERS
        head = (
            "POST /v1/exec HTTP/1.1\r\nHost: localhost\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\nConnection: close\r\n"
        )
        for name, value in selected.items():
            head += f"{name}: {value}\r\n"
        request = (head + "\r\n").encode() + body
        with socket.socket(socket.AF_UNIX) as conn:
            conn.settimeout(30)
            conn.connect(str(path))
            conn.sendall(request)
            raw = b""
            while chunk := conn.recv(65536):
                raw += chunk
        head, _, body = raw.partition(b"\r\n\r\n")
        status = int(head.split(b" ", 2)[1])
        parsed = json.loads(body)
        if status != 200:
            raise AssertionError((payload, status, parsed))
        return parsed

    policy = {
        "key_scope": "tenant",
        "tenant_field": "tenant_id",
        "fields": {
            "tenant_id": {"encrypted": False, "type": "string"},
            "email": {
                "encrypted": True,
                "type": "string",
                "index": True,
                "search": "equality",
                "normalize": "lower",
            },
        },
    }

    try:
        start(data, sock)
        wait_socket(sock)
        call(
            {
                "op": "create_collection",
                "coll": "people",
                "profile": "vault",
                "encryption": policy,
            }
        )
        call(
            {
                "op": "insert",
                "coll": "people",
                "doc": {
                    "_id": "p1",
                    "tenant_id": "acme",
                    "email": "before@example.com",
                    "secret": "before-secret",
                },
            }
        )
        call(
            {
                "op": "insert",
                "coll": "people",
                "doc": {
                    "_id": "p2",
                    "tenant_id": "beta",
                    "email": "beta@example.com",
                    "secret": "beta-secret",
                },
            },
            headers=BETA_HEADERS,
        )
        created = time.time() * 1000
        snapshot_dir = snapshots / "default"

        def snapshot_after_create():
            for path in snapshot_dir.glob("data-*.mdb"):
                stamp = int(path.stem.split("-", 1)[1])
                if stamp >= created and path.with_suffix(".json").exists():
                    return stamp
            return None

        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and snapshot_after_create() is None:
            time.sleep(0.05)
        if snapshot_after_create() is None:
            raise RuntimeError("no snapshot after the vault insert")
        target_ms = int(time.time() * 1000)
        time.sleep(0.2)
        call(
            {
                "op": "update",
                "coll": "people",
                "filter": {"_id": "p1"},
                "update": {
                    "$set": {"email": "after@example.com", "secret": "after-secret"}
                },
                "multi": False,
            }
        )
        call({"op": "find", "coll": "people", "filter": {"email": "after@example.com"}})
        time.sleep(1.0)
    finally:
        stop()

    restored = tmp / "restored"
    result = subprocess.run(
        [
            str(CLI),
            "restore",
            str(snapshots),
            str(restored),
            "--to",
            str(target_ms),
            "--wal",
            str(data / "default" / "wal"),
            "--force",
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "pitr: replayed" in result.stderr, result.stderr

    restore_sock = tmp / "restored.sock"
    try:
        start(restored, restore_sock, {"NONODB_PITR_ENABLED": "0"})
        wait_socket(restore_sock)
        rows = call(
            {"op": "find", "coll": "people", "filter": {"email": "before@example.com"}},
            restore_sock,
        )["result"]
        assert rows and rows[0]["secret"] == "before-secret", rows
        assert not call(
            {"op": "find", "coll": "people", "filter": {"email": "after@example.com"}},
            restore_sock,
        )["result"]
        beta_rows = call(
            {"op": "find", "coll": "people", "filter": {"email": "beta@example.com"}},
            restore_sock,
            BETA_HEADERS,
        )["result"]
        assert beta_rows and beta_rows[0]["secret"] == "beta-secret", beta_rows
        assert not call(
            {"op": "find", "coll": "people", "filter": {"_id": "p2"}},
            restore_sock,
        )["result"]
    finally:
        stop()

    raw = (restored / "default" / "data.mdb").read_bytes()
    for needle in (
        b"before@example.com",
        b"after@example.com",
        b"before-secret",
        b"after-secret",
        b"beta@example.com",
        b"beta-secret",
    ):
        assert needle not in raw, needle
    assert b"acme:v1" in raw
    assert b"beta:v1" in raw
    assert b"xchacha20poly1305-hkdf-sha256" in raw
    print("vault_pitr_test: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
