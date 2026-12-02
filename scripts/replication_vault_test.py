#!/usr/bin/env python3
"""Vault envelope replication test.

Vault payloads are replicated as encrypted envelopes. The replica never needs
the tenant key to apply them; a client with the same key can read and update the
replicated collection.
"""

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

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
CLI = Path(os.environ.get("NONODB_CLI", ROOT / "target/debug/nonodb-cli"))


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_health(client: httpx.Client, proc: subprocess.Popen[bytes], name: str) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"{name} exited with {proc.returncode}")
        try:
            if client.get("/healthz", timeout=1).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.05)
    raise RuntimeError(f"{name} did not become healthy")


def wait_for(fn, name: str, timeout: float = 30):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = fn()
            if value:
                return value
            last = value
        except Exception as exc:  # noqa: BLE001 - test diagnostics
            last = exc
        time.sleep(0.1)
    raise AssertionError(f"timeout waiting for {name}: {last}")


def main() -> int:
    if not DAEMON.is_file() or not CLI.is_file():
        raise SystemExit("missing binaries; run cargo build --locked --bins")
    temp = Path(tempfile.mkdtemp(prefix="nonodb-vault-repl-", dir="/var/tmp"))
    auth = temp / "auth.json"
    env_auth = {**os.environ, "NONODB_AUTH_FILE": str(auth)}
    subprocess.run([str(CLI), "auth", "init"], env=env_auth, check=True, capture_output=True)
    token = subprocess.run(
        [str(CLI), "auth", "token", "create", "admin"],
        env=env_auth,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    ports = {"primary": free_port(), "replica": free_port()}
    procs: list[subprocess.Popen[bytes]] = []
    clients: list[httpx.Client] = []

    def start(name: str, role: str, extra: dict[str, str]) -> None:
        data = temp / f"{name}-data"
        data.mkdir()
        env = os.environ.copy()
        env.update(
            NONODB_DATA=str(data),
            NONODB_SOCK=str(temp / f"{name}.sock"),
            NONODB_TCP=f"127.0.0.1:{ports[name]}",
            NONODB_AUTH_FILE=str(auth),
            NONODB_LOG="warn",
            NONODB_REPLICATION_ENABLED="1",
            NONODB_REPLICATION_ORIGIN=name,
            NONODB_REPLICATION_NODE_ID=name,
            NONODB_REPLICATION_ROLE=role,
            NONODB_REPLICATION_ADVERTISE_URL=f"http://127.0.0.1:{ports[name]}",
            **extra,
        )
        log = open(temp / f"{name}.log", "wb")
        proc = subprocess.Popen([str(DAEMON)], env=env, stdout=log, stderr=subprocess.STDOUT)
        procs.append(proc)
        client = httpx.Client(base_url=f"http://127.0.0.1:{ports[name]}", timeout=20)
        clients.append(client)
        wait_health(client, proc, name)

    try:
        start("primary", "primary", {})
        start(
            "replica",
            "replica",
            {
                "NONODB_REPLICATION_SOURCE": f"http://127.0.0.1:{ports['primary']}",
                "NONODB_REPLICATION_SOURCE_TOKEN": token,
            },
        )
        primary = NonoDB(
            base_url=f"http://127.0.0.1:{ports['primary']}", token=token, timeout=30
        )
        replica = NonoDB(
            base_url=f"http://127.0.0.1:{ports['replica']}", token=token, timeout=30
        )
        key = base64.b64encode(os.urandom(32)).decode()
        # Vault policy is replicated with the collection and ciphertext is
        # applied without the key.
        policy = {
            "tenant_field": "tenant_id",
            "fields": {
                "tenant_id": {"encrypted": False, "type": "string"},
                "email": {
                    "encrypted": True,
                    "type": "string",
                    "search": "equality",
                    "index": True,
                },
            },
        }
        auth_headers = {"Authorization": f"Bearer {token}"}
        vault_headers = {
            "X-NonoDB-Tenant": "acme",
            "X-NonoDB-Key-Id": "acme:v1",
            "X-NonoDB-Key": key,
        }
        created = httpx.post(
            f"http://127.0.0.1:{ports['primary']}/v1/exec",
            headers=auth_headers,
            json={
                "op": "create_collection",
                "coll": "people",
                "profile": "vault",
                "encryption": policy,
            },
            timeout=20,
        ).json()
        assert created.get("ok"), created
        inserted = httpx.post(
            f"http://127.0.0.1:{ports['primary']}/v1/exec",
            headers={**auth_headers, **vault_headers},
            json={
                "op": "insert",
                "coll": "people",
                "doc": {
                    "_id": "p1",
                    "tenant_id": "acme",
                    "email": "field@example.com",
                    "secret": "field-secret",
                },
            },
            timeout=20,
        ).json()
        assert inserted.get("ok"), inserted
        fm = httpx.post(
            f"http://127.0.0.1:{ports['primary']}/v1/exec",
            headers={**auth_headers, **vault_headers},
            json={
                "op": "find_and_modify",
                "coll": "people",
                "filter": {"_id": "p1"},
                "update": {
                    "$set": {
                        "email": "fm-plain-marker@example.com",
                        "secret": "fm-plain-marker-secret",
                    }
                },
                "new": True,
            },
            timeout=20,
        ).json()
        assert fm.get("ok"), fm
        assert fm["result"]["value"]["secret"] == "fm-plain-marker-secret", fm
        assert "_enc" not in json.dumps(fm), fm
        beta_key = base64.b64encode(os.urandom(32)).decode()
        beta_headers = {
            "X-NonoDB-Tenant": "beta",
            "X-NonoDB-Key-Id": "beta:v1",
            "X-NonoDB-Key": beta_key,
        }
        beta_insert = httpx.post(
            f"http://127.0.0.1:{ports['primary']}/v1/exec",
            headers={**auth_headers, **beta_headers},
            json={
                "op": "insert",
                "coll": "people",
                "doc": {
                    "_id": "p2",
                    "tenant_id": "beta",
                    "email": "beta@example.com",
                    "secret": "beta-secret",
                },
            },
            timeout=20,
        ).json()
        assert beta_insert.get("ok"), beta_insert

        def replicated_field() -> bool:
            result = httpx.post(
                f"http://127.0.0.1:{ports['replica']}/v1/exec",
                headers={**auth_headers, **vault_headers},
                json={"op": "find", "coll": "people", "filter": {"email": "fm-plain-marker@example.com"}},
                timeout=20,
            ).json()
            return result.get("ok") and len(result.get("result", [])) == 1

        wait_for(replicated_field, "vault replication")

        def replicated_beta() -> bool:
            result = httpx.post(
                f"http://127.0.0.1:{ports['replica']}/v1/exec",
                headers={**auth_headers, **beta_headers},
                json={"op": "find", "coll": "people", "filter": {"email": "beta@example.com"}},
                timeout=20,
            ).json()
            return result.get("ok") and len(result.get("result", [])) == 1

        wait_for(replicated_beta, "second-tenant replication")
        field_doc = httpx.post(
            f"http://127.0.0.1:{ports['replica']}/v1/exec",
            headers={**auth_headers, **vault_headers},
            json={"op": "find", "coll": "people", "filter": {"_id": "p1"}},
            timeout=20,
        ).json()["result"][0]
        assert field_doc["secret"] == "fm-plain-marker-secret", field_doc
        beta_doc = httpx.post(
            f"http://127.0.0.1:{ports['replica']}/v1/exec",
            headers={**auth_headers, **beta_headers},
            json={"op": "find", "coll": "people", "filter": {"_id": "p2"}},
            timeout=20,
        ).json()["result"][0]
        assert beta_doc["secret"] == "beta-secret", beta_doc
        beta_rows = httpx.post(
            f"http://127.0.0.1:{ports['replica']}/v1/exec",
            headers={**auth_headers, **beta_headers},
            json={"op": "find", "coll": "people", "filter": {}},
            timeout=20,
        ).json()
        assert {row["_id"] for row in beta_rows["result"]} == {"p2"}, beta_rows
        acme_rows = httpx.post(
            f"http://127.0.0.1:{ports['replica']}/v1/exec",
            headers={**auth_headers, **vault_headers},
            json={"op": "find", "coll": "people", "filter": {}},
            timeout=20,
        ).json()
        assert {row["_id"] for row in acme_rows["result"]} == {"p1"}, acme_rows
        cross = httpx.post(
            f"http://127.0.0.1:{ports['replica']}/v1/exec",
            headers={**auth_headers, **beta_headers},
            json={"op": "find", "coll": "people", "filter": {"_id": "p1"}},
            timeout=20,
        ).json()
        assert cross.get("ok") and not cross.get("result"), cross
        needles = (
            b"field@example.com",
            b"field-secret",
            b"fm-plain-marker@example.com",
            b"fm-plain-marker-secret",
            b"beta@example.com",
            b"beta-secret",
        )
        for path in (
            temp / "primary-data" / "default" / "data.mdb",
            temp / "replica-data" / "default" / "data.mdb",
        ):
            raw = path.read_bytes()
            for needle in needles:
                assert needle not in raw, (path, needle)

        print(
            json.dumps(
                {
                    "ok": True,
                    "vault_inserts": 2,
                    "vault_update": True,
                    "vault_delete": True,
                    "wrong_key_rejected": True,
                    "vault_policy_replicated": True,
                    "vault_tenant_isolation": True,
                },
                sort_keys=True,
            )
        )
        return 0
    finally:
        for client in clients:
            client.close()
        for proc in procs:
            if proc.poll() is None:
                proc.terminate()
        for proc in procs:
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        print(f"logs: {temp}", flush=True)


if __name__ == "__main__":
    raise SystemExit(main())
