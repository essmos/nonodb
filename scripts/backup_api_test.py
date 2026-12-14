#!/usr/bin/env python3
"""End-to-end checks for scheduled backup jobs, age encryption, and S3 PUTs.

Starts an isolated daemon, creates local and S3-compatible jobs through the
admin API, runs them, verifies the encrypted local backup with `restore`, and
uses a fake S3 endpoint to check path-style uploads and SigV4 headers.

Usage:
    cargo build --locked --bins
    python3 scripts/backup_api_test.py
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx

ROOT = Path(__file__).resolve().parents[1]
DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
CLI = Path(os.environ.get("NONODB_CLI", ROOT / "target/debug/nonodb-cli"))


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def cli_env(auth_file: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    env = os.environ.copy()
    env["NONODB_AUTH_FILE"] = str(auth_file)
    if extra:
        env.update(extra)
    return env


def run_cli(auth_file: Path, *args: str, extra: dict[str, str] | None = None) -> str:
    proc = subprocess.run(
        [str(CLI), *args],
        env=cli_env(auth_file, extra),
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"nonodb-cli {' '.join(args)}: {proc.stderr.strip()}")
    return proc.stdout.strip()


def wait_job(client: httpx.Client, token: str, job_id: str, timeout: float = 30) -> dict:
    """Wait for a terminal job state.

    Sharded jobs that cannot be captured safely fail closed with
    `last_status: not_run` and a `NOT_RUN sharded_backup_refused ...` error
    rather than recording a partial backup as successful.
    """
    headers = {"Authorization": f"Bearer {token}"}
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        payload = client.get("/v1/backups", headers=headers).json()
        for item in payload["result"]["jobs"]:
            if item["job"]["id"] != job_id:
                continue
            state = item["state"]
            if state["last_status"] in {"ok", "error", "not_run"} and not state["running"]:
                return item
        time.sleep(0.1)
    raise AssertionError(f"backup job {job_id} timed out")


def wait_backup(client: httpx.Client, token: str, job_id: str, timeout: float = 30) -> dict:
    item = wait_job(client, token, job_id, timeout)
    state = item["state"]
    if state["last_status"] != "ok":
        raise AssertionError(state)
    return item


def wait_refusal(
    client: httpx.Client, token: str, job_id: str, reason: str, timeout: float = 30
) -> dict:
    item = wait_job(client, token, job_id, timeout)
    state = item["state"]
    assert state["last_status"] == "not_run", state
    assert state["last_error"].startswith("NOT_RUN sharded_backup_refused"), state
    assert f"reason={reason}" in state["last_error"], state
    return item


def wait_import(client: httpx.Client, token: str, import_id: str, timeout: float = 30) -> dict:
    headers = {"Authorization": f"Bearer {token}"}
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = client.get(f"/v1/import/status/{import_id}", headers=headers)
        if response.status_code == 200:
            item = response.json()["result"]
            if item["status"] in {"ok", "error"}:
                if item["status"] != "ok":
                    raise AssertionError(item)
                return item
        time.sleep(0.1)
    raise AssertionError(f"import {import_id} timed out")


class FakeS3(BaseHTTPRequestHandler):
    received: list[dict] = []
    objects: dict[str, bytes] = {}

    def do_PUT(self) -> None:  # noqa: N802
        length = int(self.headers.get("content-length", "0"))
        body = self.rfile.read(length)
        self.received.append(
            {
                "path": self.path,
                "authorization": self.headers.get("authorization", ""),
                "body": body,
            }
        )
        self.objects[self.path] = body
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self) -> None:  # noqa: N802
        split = urlsplit(self.path)
        if "list-type" in parse_qs(split.query):
            query = parse_qs(split.query)
            prefix = query.get("prefix", [""])[0]
            bucket_prefix = split.path.lstrip("/").split("/", 1)[0]
            keys = []
            for path in sorted(self.objects):
                parts = path.lstrip("/").split("/", 1)
                if len(parts) != 2 or parts[0] != bucket_prefix:
                    continue
                key = parts[1]
                if key.startswith(prefix):
                    keys.append(key)
            xml = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<ListBucketResult>"
                f"<Prefix>{prefix}</Prefix>"
                "<IsTruncated>false</IsTruncated>"
                + "".join(f"<Contents><Key>{key}</Key></Contents>" for key in keys)
                + "</ListBucketResult>"
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(xml)))
            self.end_headers()
            self.wfile.write(xml)
            return
        body = self.objects.get(split.path)
        if body is None:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args) -> None:
        return


def main() -> int:
    if not DAEMON.is_file() or not CLI.is_file():
        raise SystemExit("missing debug binaries; run cargo build --locked --bins")

    temp = Path(tempfile.mkdtemp(prefix="nonodb-backup-api-", dir="/var/tmp"))
    data = temp / "data"
    data.mkdir()
    auth_file = temp / "auth.json"
    config = temp / "backups.json"
    local_root = temp / "backups"
    identity_file = temp / "backup-identity.txt"
    recipient_file = temp / "backup-recipient.txt"
    restic_binary = temp / "fake-restic"
    restic_log = temp / "restic.log"
    restic_password = temp / "restic-password"
    server: HTTPServer | None = None
    proc: subprocess.Popen | None = None
    log_file = None
    try:
        run_cli(auth_file, "auth", "init")
        admin = run_cli(auth_file, "auth", "token", "create", "admin")
        recipient = run_cli(auth_file, "backup-keygen", str(identity_file))
        recipient_file.write_text(recipient + "\n")
        restic_password.write_text("test-password\n")
        restic_binary.write_text(
            "#!/bin/sh\n"
            f"echo \"$*|$RESTIC_PASSWORD_FILE\" >> {restic_log}\n"
            "case \"$*\" in *'cat config'*) exit 1;; esac\n"
            "exit 0\n"
        )
        restic_binary.chmod(0o755)

        FakeS3.received = []
        FakeS3.objects = {}
        server = HTTPServer(("127.0.0.1", 0), FakeS3)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        s3_port = server.server_port
        daemon_port = free_port()
        base = f"http://127.0.0.1:{daemon_port}"
        env = os.environ.copy()
        env.update(
            NONODB_DATA=str(data),
            NONODB_SOCK=str(temp / "nonodb.sock"),
            NONODB_TCP=f"127.0.0.1:{daemon_port}",
            NONODB_AUTH_FILE=str(auth_file),
            NONODB_BACKUP_CONFIG=str(config),
            NONODB_BACKUP_IDENTITY_FILE=str(identity_file),
            NONODB_IMPORT_ROOTS=str(temp),
            NONODB_LOG="warn",
            AWS_ACCESS_KEY_ID="test-access",
            AWS_SECRET_ACCESS_KEY="test-secret",
        )
        log_file = open(temp / "daemon.log", "w", encoding="utf-8")
        proc = subprocess.Popen(
            [str(DAEMON)], env=env, stdout=log_file, stderr=subprocess.STDOUT
        )
        headers = {"Authorization": f"Bearer {admin}"}

        with httpx.Client(base_url=base, timeout=30.0, trust_env=False) as client:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError(f"daemon exited with {proc.returncode}")
                try:
                    if client.get("/healthz").status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
                time.sleep(0.05)
            else:
                raise RuntimeError("daemon did not become healthy")

            assert (
                client.post(
                    "/v1/exec",
                    headers=headers,
                    json={"op": "create_collection", "coll": "orders"},
                ).status_code
                == 200
            )
            assert (
                client.post(
                    "/v1/exec",
                    headers=headers,
                    json={"op": "insert", "coll": "orders", "doc": {"_id": "o1", "x": 1}},
                ).status_code
                == 200
            )
            assert (
                client.post(
                    "/v1/exec",
                    headers=headers,
                    json={
                        "op": "create_collection",
                        "coll": "events",
                        "profile": "columnar",
                        "columnar": {"bucket_max_docs": 8, "compression": "max"},
                    },
                ).status_code
                == 200
            )
            for index in range(3):
                assert (
                    client.post(
                        "/v1/exec",
                        headers=headers,
                        json={
                            "op": "insert",
                            "coll": "events",
                            "doc": {"_id": f"e{index}", "v": index},
                        },
                    ).status_code
                    == 200
                )
            assert (
                client.post(
                    "/v1/exec",
                    headers=headers,
                    json={"op": "insert", "coll": "secret", "doc": {"_id": "s1", "x": 2}},
                ).status_code
                == 200
            )
            assert (
                client.post(
                    "/v1/exec",
                    headers=headers,
                    json={"op": "create_database", "name": "app1"},
                ).status_code
                == 200
            )
            assert (
                client.post(
                    "/app1/v1/exec",
                    headers=headers,
                    json={"op": "insert", "coll": "orders", "doc": {"_id": "a1", "x": 3}},
                ).status_code
                == 200
            )

            local_job = {
                "id": "encrypted-local",
                "database": "default",
                "databases": ["default", "app1"],
                "enabled": True,
                "every_minutes": 1440,
                "destination": {"kind": "local", "path": str(local_root)},
                "encryption": {"kind": "age", "recipient_file": str(recipient_file)},
                "keep_last": 2,
                "verify": True,
                # Sharded databases are captured as one verified zstd archive
                # per database (docs/backup.md, "Scheduled backups of sharded
                # databases"); gzip and collection exclusions are typed
                # refusals because they cannot drop whole shard directories.
            }
            response = client.post("/v1/backups/jobs", headers=headers, json=local_job)
            assert response.status_code == 200, response.text
            assert client.post(
                "/v1/backups/jobs/encrypted-local/run", headers=headers
            ).status_code == 200
            wait_backup(client, admin, "encrypted-local")

            run_dir = sorted((local_root / "encrypted-local").iterdir())[-1]
            default_dir = run_dir / "default"
            app1_dir = run_dir / "app1"
            default_archive = default_dir / "backup.zst.age"
            app1_archive = app1_dir / "backup.zst.age"
            assert default_archive.is_file(), sorted(default_dir.iterdir())
            assert app1_archive.is_file(), sorted(app1_dir.iterdir())
            default_report = json.loads(
                (default_dir / "backup.zst.age.report.json").read_text()
            )
            assert default_report["documents"] >= 4, default_report
            assert default_report["shards"] >= 3, default_report
            assert default_report["encryption"]["kind"] == "age", default_report
            assert "AGE-SECRET-KEY" not in json.dumps(default_report)
            # No plaintext archive and no key material beside the backup.
            assert not list(default_dir.glob("*.zst")), sorted(default_dir.iterdir())

            restored = temp / "restored"
            restore = subprocess.run(
                [
                    str(CLI),
                    "restore",
                    str(default_archive),
                    str(restored),
                    "--force",
                    "--verify",
                ],
                env=cli_env(auth_file, {"NONODB_BACKUP_IDENTITY_FILE": str(identity_file)}),
                capture_output=True,
                text=True,
                check=False,
            )
            assert restore.returncode == 0, restore.stderr
            restored_db = restored / "default"
            report = json.loads(run_cli(auth_file, "verify", str(restored_db), "--json"))
            assert "orders" in report["collections"], report["collections"]
            assert report["collections"]["events"]["documents"] == 3, report["collections"]
            assert "secret" in report["collections"], report["collections"]

            # Fail closed: a gzip job (and any exclusion) over sharded data is
            # a typed refusal and publishes no archive, never a partial backup.
            refused_root = temp / "refused"
            refused_job = {
                "id": "sharded-gzip-refused",
                "database": "default",
                "enabled": True,
                "every_minutes": 1440,
                "destination": {"kind": "local", "path": str(refused_root)},
                "compression": "gzip",
                "exclude_collections": ["secret"],
            }
            assert (
                client.post(
                    "/v1/backups/jobs", headers=headers, json=refused_job
                ).status_code
                == 200
            )
            assert client.post(
                "/v1/backups/jobs/sharded-gzip-refused/run", headers=headers
            ).status_code == 200
            wait_refusal(
                client, admin, "sharded-gzip-refused", "exclude_collections_unsupported"
            )
            refused_runs = list((refused_root / "sharded-gzip-refused").glob("*")) if (
                refused_root / "sharded-gzip-refused"
            ).is_dir() else []
            assert not refused_runs, refused_runs

            assert (
                client.post(
                    "/v1/exec",
                    headers=headers,
                    json={"op": "create_text_index", "coll": "orders", "field": "x"},
                ).status_code
                == 200
            )
            plain_root = temp / "plain-zstd"
            plain_job = {
                "id": "plain-zstd",
                "database": "default",
                "enabled": True,
                "every_minutes": 1440,
                "destination": {"kind": "local", "path": str(plain_root)},
                "keep_last": 2,
                "verify": True,
            }
            assert (
                client.post("/v1/backups/jobs", headers=headers, json=plain_job).status_code
                == 200
            )
            assert client.post(
                "/v1/backups/jobs/plain-zstd/run", headers=headers
            ).status_code == 200
            wait_backup(client, admin, "plain-zstd")
            plain_dir = sorted((plain_root / "plain-zstd").iterdir())[-1]
            plain_archive = plain_dir / "backup.zst"
            assert plain_archive.is_file(), sorted(plain_dir.iterdir())
            plain_report = json.loads((plain_dir / "backup.zst.report.json").read_text())
            assert plain_report["documents"] > 0, plain_report
            assert "encryption" not in plain_report, plain_report
            restored_plain = temp / "restored-plain"
            run_cli(
                auth_file,
                "restore",
                str(plain_archive),
                str(restored_plain),
                "--force",
                "--verify",
            )
            plain_verify = json.loads(
                run_cli(auth_file, "verify", str(restored_plain / "default"), "--json")
            )
            assert "orders" in plain_verify["collections"], plain_verify["collections"]
            assert plain_verify["collections"]["events"]["documents"] == 3, plain_verify[
                "collections"
            ]

            encrypted_sidecar_root = temp / "encrypted-sidecars"
            encrypted_sidecar_job = {
                "id": "encrypted-sidecars",
                "database": "default",
                "enabled": True,
                "every_minutes": 1440,
                "destination": {"kind": "local", "path": str(encrypted_sidecar_root)},
                "encryption": {"kind": "age", "recipient_file": str(recipient_file)},
                "keep_last": 1,
                "verify": True,
            }
            assert (
                client.post(
                    "/v1/backups/jobs", headers=headers, json=encrypted_sidecar_job
                ).status_code
                == 200
            )
            assert client.post(
                "/v1/backups/jobs/encrypted-sidecars/run", headers=headers
            ).status_code == 200
            wait_backup(client, admin, "encrypted-sidecars")
            encrypted_sidecar_dir = sorted(
                (encrypted_sidecar_root / "encrypted-sidecars").iterdir()
            )[-1]
            # Sharded images keep the derived search/seg sidecars inside the
            # verified archive; there is no `search/` tree beside it and no
            # plaintext sidecar outside the ciphertext.
            encrypted_sidecar_archive = encrypted_sidecar_dir / "backup.zst.age"
            assert encrypted_sidecar_archive.is_file(), sorted(
                encrypted_sidecar_dir.iterdir()
            )
            assert not list(encrypted_sidecar_dir.rglob("*.seg")), sorted(
                encrypted_sidecar_dir.rglob("*")
            )
            restored_encrypted_sidecars = temp / "restored-encrypted-sidecars"
            restore = subprocess.run(
                [
                    str(CLI),
                    "restore",
                    str(encrypted_sidecar_archive),
                    str(restored_encrypted_sidecars),
                    "--force",
                    "--verify",
                ],
                env=cli_env(
                    auth_file,
                    {"NONODB_BACKUP_IDENTITY_FILE": str(identity_file)},
                ),
                capture_output=True,
                text=True,
                check=False,
            )
            assert restore.returncode == 0, restore.stderr
            assert list(restored_encrypted_sidecars.rglob("*.seg")), sorted(
                restored_encrypted_sidecars.rglob("*")
            )

            # The Import API consumes documented manifest trees. Collections
            # are sharded by default, so build a root backup of the default
            # database (a `nonodb-root-backup` with one database entry) instead
            # of the retired single-file `data.mdb` layout.
            root_backup = temp / "root-backup"
            run_cli(auth_file, "backup", str(data / "default"), str(root_backup))
            local_source = {"kind": "local", "path": str(root_backup)}
            # Import browse lists legacy `manifest.json` files; a documented
            # `nonodb-root-backup` tree is imported by its explicit location
            # (preflight verifies every entry, catalog and shard hash).
            local_import = client.post(
                "/v1/import/run",
                headers=headers,
                json={
                    "source": local_source,
                    "location": str(root_backup),
                    "target_database": "imported-local",
                },
            )
            assert local_import.status_code == 200, local_import.text
            wait_import(client, admin, local_import.json()["result"]["id"])
            imported = client.post(
                "/imported-local/v1/exec",
                headers=headers,
                json={"op": "list_collections"},
            )
            assert imported.status_code == 200, imported.text
            assert "orders" in imported.json()["result"]["collections"], imported.text
            imported_docs = client.post(
                "/imported-local/v1/exec",
                headers=headers,
                json={"op": "find", "coll": "events", "filter": {}},
            )
            assert imported_docs.status_code == 200, imported_docs.text
            assert len(imported_docs.json()["result"]) == 3, imported_docs.text

            # The encrypted multi-database archive of `app1` restores with the
            # identity file; no plaintext or key material is published beside
            # it. (A scheduled sharded archive is a CLI restore, not a
            # manifest-tree Import.)
            restored_app1 = temp / "restored-app1"
            restore = subprocess.run(
                [
                    str(CLI),
                    "restore",
                    str(app1_archive),
                    str(restored_app1),
                    "--force",
                    "--verify",
                ],
                env=cli_env(auth_file, {"NONODB_BACKUP_IDENTITY_FILE": str(identity_file)}),
                capture_output=True,
                text=True,
                check=False,
            )
            assert restore.returncode == 0, restore.stderr
            app1_db = restored_app1 / "app1"
            app1_verify = json.loads(run_cli(auth_file, "verify", str(app1_db), "--json"))
            assert "orders" in app1_verify["collections"], app1_verify["collections"]
            assert app1_verify["collections"]["orders"]["documents"] == 1, app1_verify[
                "collections"
            ]

            assert (data / "backup-keys").is_dir()
            assert (data / "backup-keys").stat().st_mode & 0o777 == 0o700
            view = client.get("/v1/backups", headers=headers).json()["result"]
            assert view["key_dir"].endswith("/backup-keys"), view
            assert view["default_identity_file"].endswith("/backup-identity.txt"), view
            assert view["default_local_path"].endswith("/backups"), view
            assert view["default_restic_repository"].endswith("/restic-repo"), view
            key_identity = temp / "nested" / "keys" / "api-identity.txt"
            key_recipient = temp / "nested" / "keys" / "api-recipient.txt"
            key_response = client.post(
                "/v1/backups/keygen",
                headers=headers,
                json={
                    "identity_file": str(key_identity),
                    "recipient_file": str(key_recipient),
                },
            )
            assert key_response.status_code == 200, key_response.text
            key = key_response.json()["result"]
            assert key["recipient"].startswith("age1"), key
            assert key_identity.is_file() and key_recipient.is_file()
            assert (key_identity.parent.stat().st_mode & 0o777) == 0o700
            assert (key_identity.stat().st_mode & 0o777) == 0o600
            assert key_recipient.read_text().strip() == key["recipient"]
            duplicate = client.post(
                "/v1/backups/keygen",
                headers=headers,
                json={
                    "identity_file": str(key_identity),
                    "recipient_file": str(key_recipient),
                },
            )
            assert duplicate.status_code == 400, duplicate.text

            restic_secret_path = temp / "generated-restic-password"
            secret_response = client.post(
                "/v1/backups/secret",
                headers=headers,
                json={"path": str(restic_secret_path)},
            )
            assert secret_response.status_code == 200, secret_response.text
            assert restic_secret_path.is_file()
            assert (restic_secret_path.stat().st_mode & 0o777) == 0o600
            assert len(restic_secret_path.read_text().strip()) == 64

            s3_job = {
                "id": "s3-plain",
                "database": "default",
                "enabled": True,
                "every_minutes": 1440,
                "destination": {
                    "kind": "s3",
                    "endpoint": f"http://127.0.0.1:{s3_port}",
                    "bucket": "backup-bucket",
                    "region": "auto",
                    "prefix": "prod/nonodb",
                    "access_key_env": "AWS_ACCESS_KEY_ID",
                    "secret_key_env": "AWS_SECRET_ACCESS_KEY",
                },
                "keep_last": 2,
                "verify": True,
            }
            assert (
                client.post("/v1/backups/jobs", headers=headers, json=s3_job).status_code
                == 200
            )
            assert client.post(
                "/v1/backups/jobs/s3-plain/run", headers=headers
            ).status_code == 200
            wait_backup(client, admin, "s3-plain")

            # A sharded job uploads the verified archive and its public report;
            # search/seg sidecars are inside the archive, not separate objects.
            assert len(FakeS3.received) >= 2, len(FakeS3.received)
            paths = [item["path"] for item in FakeS3.received]
            assert any(
                path.startswith("/backup-bucket/prod/nonodb/s3-plain/")
                and path.endswith("/backup.zst")
                for path in paths
            ), paths
            assert any(
                path.startswith("/backup-bucket/prod/nonodb/s3-plain/")
                and path.endswith("/backup.zst.report.json")
                for path in paths
            ), paths
            assert all(
                item["authorization"].startswith("AWS4-HMAC-SHA256 ")
                for item in FakeS3.received
            )
            assert not any(
                path.endswith("/data.mdb") or "/search/" in path for path in paths
            ), paths
            archive_key = next(path for path in paths if path.endswith("/backup.zst"))
            downloaded = temp / "s3-downloaded.zst"
            downloaded.write_bytes(FakeS3.objects[archive_key])
            restored_s3 = temp / "restored-s3"
            run_cli(
                auth_file,
                "restore",
                str(downloaded),
                str(restored_s3),
                "--force",
                "--verify",
            )
            s3_verify = json.loads(
                run_cli(auth_file, "verify", str(restored_s3 / "default"), "--json")
            )
            assert "orders" in s3_verify["collections"], s3_verify["collections"]

            restic_job = {
                "id": "restic-job",
                "database": "default",
                "databases": ["default", "app1"],
                "enabled": True,
                "every_minutes": 1440,
                "destination": {
                    "kind": "restic",
                    "repository": str(temp / "restic-repo"),
                    "password_file": str(restic_password),
                    "binary": str(restic_binary),
                },
                "keep_last": 2,
                "verify": True,
            }
            assert (
                client.post("/v1/backups/jobs", headers=headers, json=restic_job).status_code
                == 200
            )
            assert client.post(
                "/v1/backups/jobs/restic-job/run", headers=headers
            ).status_code == 200
            # Restic repositories cannot carry a sharded catalog: the job is a
            # typed fail-closed refusal and no restic backup is attempted.
            wait_refusal(client, admin, "restic-job", "restic_unsupported")
            assert not restic_log.exists() or "backup" not in restic_log.read_text(), (
                restic_log.read_text() if restic_log.exists() else ""
            )

            print("PASS  backups + import: sharded zstd/age archives, typed refusals, keygen, local/S3 restore, restic refusal")
            return 0
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
        if log_file is not None:
            log_file.close()
        if server is not None:
            server.shutdown()
        if sys_exc := __import__("sys").exc_info()[0]:
            print(f"kept temp directory for inspection: {temp}")
        else:
            shutil.rmtree(temp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
