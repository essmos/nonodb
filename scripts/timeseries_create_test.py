#!/usr/bin/env python3
"""HTTP/CLI time-series collection creation, profile, stats, and TTL.

    cargo build -p nonodb-daemon -p nonodb-cli
    python3 scripts/timeseries_create_test.py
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
CLI = Path(os.environ.get("NONODB_CLI", ROOT / "target/debug/nonodb-cli"))


def raw_request(sock: Path, path: str, payload: dict) -> tuple[int, dict]:
    body = json.dumps(payload).encode()
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(15)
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
    # Axum may use chunked transfer encoding for extractor errors.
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


def request(sock: Path, path: str, payload: dict) -> dict:
    status, data = raw_request(sock, path, payload)
    if status != 200 or not data.get("ok"):
        raise AssertionError(f"{path}: HTTP {status} {data}")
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


def wait_until(predicate, timeout: float, message: str) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.1)
    raise AssertionError(message)


def main() -> int:
    if not BIN.is_file() or not CLI.is_file():
        print(f"missing binaries: {BIN} / {CLI}; run cargo build", file=sys.stderr)
        return 2
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-timeseries-create-"))
    sock = tmp / "nonodb.sock"
    log = tmp / "daemon.log"
    env = os.environ.copy()
    env.update(
        NONODB_DATA=str(tmp / "data"),
        NONODB_SOCK=str(sock),
        NONODB_MAINTENANCE_INTERVAL_MS="100",
        NONODB_TS_RETENTION_INTERVAL_SECS="1",
        NONODB_LOG="warn",
    )
    fh = log.open("wb")
    proc = subprocess.Popen([str(BIN)], env=env, stdout=fh, stderr=subprocess.STDOUT)
    fh.close()
    try:
        wait_socket(sock, proc)
        api = "/app/v1/exec"
        request(sock, "/v1/exec", {"op": "create_database", "name": "app"})

        created = request(
            sock,
            api,
            {
                "op": "create_collection",
                "coll": "bars",
                "profile": "timeseries",
                "timeseries": {
                    "timeField": "t",
                    "metaField": "sym",
                    "granularity": "minutes",
                    "expireAfterSeconds": 60,
                },
            },
        )
        assert created["profile"] == "timeseries", created
        assert created["ttl_seconds"] == 60, created

        described = request(sock, api, {"op": "get_collection_timeseries", "coll": "bars"})
        assert described["profile"] == "timeseries", described
        assert described["ttl_seconds"] == 60, described
        assert described["stats"]["rows"] == 0, described

        now = int(time.time() * 1000)
        for seq, (sym, ts) in enumerate(
            [("a", now - 10_000), ("b", now - 9_000), ("a", now)]
        ):
            request(
                sock,
                api,
                {
                    "op": "insert",
                    "coll": "bars",
                    "doc": {"_id": f"bar-{seq}", "t": ts, "sym": sym, "c": seq},
                },
            )
        described = request(sock, api, {"op": "get_collection_timeseries", "coll": "bars"})
        assert described["stats"]["rows"] == 3, described
        assert described["stats"]["series"] == 2, described
        assert (
            described["stats"]["buckets"] + described["stats"]["open_buckets"] >= 1
        ), described

        # Lower the retention so the already-old rows must be purged.
        request(
            sock,
            api,
            {
                "op": "set_collection_timeseries",
                "coll": "bars",
                "timeseries": {
                    "timeField": "t",
                    "metaField": "sym",
                    "granularity": "minutes",
                    "expireAfterSeconds": 1,
                },
            },
        )

        # Unknown create fields are rejected instead of silently creating a
        # standard collection.
        status, rejected = raw_request(
            sock,
            api,
            {
                "op": "create_collection",
                "coll": "typo",
                "type": "timeseries",
                "timeField": "t",
            },
        )
        assert status in (400, 422) and rejected.get("ok") is not True, (status, rejected)

        # Drop clears the profile catalog so the same name can be recreated.
        request(sock, api, {"op": "drop_collection", "coll": "bars"})
        recreated = request(
            sock,
            api,
            {
                "op": "create_collection",
                "coll": "bars",
                "profile": "timeseries",
                "timeseries": {
                    "timeField": "t",
                    "metaField": "sym",
                    "expireAfterSeconds": 1,
                },
            },
        )
        assert recreated["profile"] == "timeseries", recreated
        request(
            sock,
            api,
            {
                "op": "insert",
                "coll": "bars",
                "doc": {"_id": "old-bar", "t": now - 10_000, "sym": "a", "c": 9},
            },
        )

        # The CLI and HTTP agree on profile, stats, and expire-after.
        cli_env = env | {"NONODB_SOCK": str(sock)}
        cli_create = subprocess.run(
            [
                str(CLI),
                "create-collection",
                "cli_bars",
                "--db",
                "app",
                "--profile",
                "timeseries",
                "--time-field",
                "t",
                "--meta-field",
                "sym",
                "--expire-after",
                "60",
            ],
            env=cli_env,
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        assert '"ttl_seconds": 60' in cli_create, cli_create
        cli_describe = subprocess.run(
            [str(CLI), "get-collection-timeseries", "cli_bars", "--db", "app"],
            env=cli_env,
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        assert '"profile": "timeseries"' in cli_describe, cli_describe
        assert '"ttl_seconds": 60' in cli_describe, cli_describe
        assert '"rows": 0' in cli_describe, cli_describe

        # expireAfterSeconds is a real retention policy, not just metadata.
        wait_until(
            lambda: request(sock, api, {"op": "describe_collection", "coll": "bars"}).get(
                "last_ttl_run"
            )
            is not None,
            15,
            "time-series retention did not record a last run",
        )
        wait_until(
            lambda: request(sock, api, {"op": "count", "coll": "bars", "filter": {}})["count"]
            == 0,
            15,
            "expired time-series rows were not removed",
        )
        described = request(sock, api, {"op": "describe_collection", "coll": "bars"})
        assert described["last_ttl_run"], described
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        if proc.returncode not in (0, -15, 143):
            print(log.read_text(errors="replace"), file=sys.stderr)
            return 1
    print("time-series create/profile/stats/TTL: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
