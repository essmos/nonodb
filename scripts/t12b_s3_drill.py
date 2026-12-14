#!/usr/bin/env python3
"""T12b: S3 backup/restore drill against MinIO in Docker, 10 shards.

Proves the daemon S3 destination end to end without an external endpoint:

1. start MinIO in Docker, create one bucket;
2. build a 10-shard `docs` collection through a live daemon and record a
   per-shard `shard_stats` baseline;
3. create one backup job whose only destination is S3 (path-style, SigV4,
   exactly the code in `nonodb-daemon/src/backups.rs`) through the backups
   API and run it now, with `verify: true` so the published archive is
   deep-verified before upload;
4. fetch the two S3 objects (archive + public report), restore the archive
   into an empty root with `nonodb-cli restore --force --verify`;
5. compare the report's per-shard SHA-256 map and the per-shard document
   counts (source `shard_stats` before the backup vs restored `shard_stats`
   after the restore);
6. remove the transient local archive and prove no local copy is left: the
   only local path is the restored target root, the only stored copy is the
   S3 object.

The restore path is `nonodb-cli restore`, which reads a local path. The CLI
has no S3 reader, so the drill downloads the object into a transient
directory, restores from it, and deletes it. That transient step is recorded
in the evidence as an explicit gap, not hidden.

    cargo build --release -p nonodb-cli -p nonodb-daemon
    python3 scripts/t12b_s3_drill.py

Set `NONODB_CLI` / `NONODB_DAEMON` to use binaries outside `target/release`.
Set `NONODB_DRILL_DOCS` to change the document count (default 2000).
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))

from nonodb import NonoDB  # noqa: E402

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/release/nonodb-daemon"))
CLI = Path(os.environ.get("NONODB_CLI", ROOT / "target/release/nonodb-cli"))
WORK = ROOT / "data" / "t12b" / "s3"
SOURCE = WORK / "source-root"
RESTORED = WORK / "restore-root"
TRANSIENT = WORK / "transient"
LOG_DIR = WORK / "logs"
PASSWORD_FILE = WORK / ".minio-password"
AUTH_FILE = WORK / "work" / "auth.json"

MINIO_CONTAINER = "t12b-minio"
MINIO_VOLUME = "t12b-minio-data"
MINIO_IMAGE = os.environ.get("NONODB_DRILL_MINIO_IMAGE", "bitnamilegacy/minio:latest")
MINIO_USER = "t12bdrill"
ENDPOINT = os.environ.get("NONODB_DRILL_S3_ENDPOINT", "http://127.0.0.1:9100")
BUCKET = os.environ.get("NONODB_DRILL_S3_BUCKET", "nonodb-backups")
PREFIX = "t12b"
SHARDS = 10
DOCS = int(os.environ.get("NONODB_DRILL_DOCS", "2000"))
JOB_ID = "t12b-s3"

COMMANDS: list[dict] = []


def now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def log(message: str) -> None:
    print(f"[{now()}] {message}", flush=True)


def redact(text: str) -> str:
    """Never write the MinIO root password into an artifact."""
    try:
        secret = password()
    except OSError:
        return text
    return text.replace(secret, "__REDACTED__") if secret else text


def run(
    args: list[str],
    *,
    env: dict[str, str] | None = None,
    timeout: float = 600,
    check: bool = True,
) -> str:
    """Run a command, capture output, never echo secrets."""
    started = time.monotonic()
    proc = subprocess.run(
        args,
        cwd=ROOT,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
    )
    COMMANDS.append(
        {
            "command": redact(" ".join(args)),
            "exit": proc.returncode,
            "duration_s": round(time.monotonic() - started, 3),
            "stdout": redact(proc.stdout),
            "stderr": redact(proc.stderr),
        }
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"command failed ({proc.returncode}): {' '.join(args)}\n{proc.stderr}"
        )
    return proc.stdout


def password() -> str:
    return PASSWORD_FILE.read_text().strip()


def mc_env() -> dict[str, str]:
    return {
        **os.environ,
        "MC_HOST_local": f"http://{MINIO_USER}:{password()}@127.0.0.1:9100",
    }


def mc(*args: str) -> str:
    return run(
        [
            "docker",
            "run",
            "--rm",
            "--network",
            "host",
            "-e",
            "MC_HOST_local",
            "--entrypoint",
            "/opt/bitnami/minio-client/bin/mc",
            MINIO_IMAGE,
            *args,
        ],
        env=mc_env(),
    )


def wait_http(url: str, timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as response:
                if response.status == 200:
                    return
        except Exception:
            time.sleep(0.5)
    raise RuntimeError(f"timed out waiting for {url}")


def ensure_minio(reuse: bool) -> None:
    if not reuse:
        subprocess.run(
            ["docker", "rm", "-f", MINIO_CONTAINER],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        subprocess.run(
            ["docker", "volume", "rm", MINIO_VOLUME],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        run(
            [
                "docker",
                "run",
                "-d",
                "--name",
                MINIO_CONTAINER,
                "-p",
                "127.0.0.1:9100:9000",
                "-e",
                f"MINIO_ROOT_USER={MINIO_USER}",
                "-e",
                f"MINIO_ROOT_PASSWORD={password()}",
                "-v",
                f"{MINIO_VOLUME}:/bitnami/minio/data",
                MINIO_IMAGE,
            ]
        )
    wait_http(f"{ENDPOINT}/minio/health/ready")
    mc("mb", "--ignore-existing", f"local/{BUCKET}")
    log("MinIO ready")


def ensure_auth() -> str:
    AUTH_FILE.parent.mkdir(parents=True, exist_ok=True)
    AUTH_FILE.unlink(missing_ok=True)
    env = {**os.environ, "NONODB_AUTH_FILE": str(AUTH_FILE)}
    run([str(CLI), "auth", "init"], env=env)
    return run([str(CLI), "auth", "token", "create", "admin"], env=env).strip()


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def start_daemon(
    data_root: Path, sock: Path, env_extra: dict[str, str], log_name: str
) -> subprocess.Popen[bytes]:
    env = os.environ.copy()
    env.update(
        {
            "NONODB_DATA": str(data_root),
            "NONODB_SOCK": str(sock),
            "NONODB_LOG": "warn",
            "NONODB_CACHE_TTL": "0",
            "NONODB_AUTH_FILE": str(AUTH_FILE),
        }
    )
    env.update(env_extra)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_path = LOG_DIR / f"{log_name}.log"
    with log_path.open("wb") as handle:
        proc = subprocess.Popen([str(DAEMON)], env=env, stdout=handle, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if sock.exists():
            return proc
        if proc.poll() is not None:
            raise RuntimeError(
                f"daemon exited before creating {sock}: {log_path.read_text(errors='replace')}"
            )
        time.sleep(0.05)
    raise RuntimeError(f"timed out waiting for {sock}")


def stop_daemon(proc: subprocess.Popen[bytes]) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


def shard_stats(sock: Path, token: str) -> dict:
    with NonoDB(str(sock), cache_ttl=0.0, token=token) as db:
        return db.exec({"op": "shard_stats", "coll": "docs"})


def shard_rows(stats: dict) -> dict[int, int]:
    return {int(shard["id"]): int(shard["rows"]) for shard in stats["shard_list"]}


def build_fixture(sock: Path, token: str) -> dict:
    with NonoDB(str(sock), cache_ttl=0.0, token=token) as db:
        db.create_collection(
            "docs",
            profile="columnar",
            sharded={"shards": SHARDS, "shard_key": "hash"},
        )
        docs = db.collection("docs")
        batch = 200
        for start in range(0, DOCS, batch):
            docs.insert_many(
                [
                    {
                        "_id": f"doc-{i:06d}",
                        "n": i,
                        "group": i % 37,
                        "text": f"document {i} for the t12b s3 drill",
                    }
                    for i in range(start, min(start + batch, DOCS))
                ]
            )
    stats = shard_stats(sock, token)
    rows = shard_rows(stats)
    assert sum(rows.values()) == DOCS, f"fixture rows {rows} != {DOCS}"
    log(f"fixture: {DOCS} docs over {SHARDS} shards, per-shard {sorted(rows.items())}")
    return {
        "documents": DOCS,
        "shards": SHARDS,
        "shard_rows": rows,
        "total_rows": sum(rows.values()),
        "shard_stats": stats,
    }


def job_definition() -> dict:
    return {
        "id": JOB_ID,
        "databases": ["default"],
        "enabled": True,
        "every_minutes": 1440,
        "destination": {
            "kind": "s3",
            "endpoint": ENDPOINT,
            "bucket": BUCKET,
            "region": "us-east-1",
            "prefix": PREFIX,
            "access_key_env": "AWS_ACCESS_KEY_ID",
            "secret_key_env": "AWS_SECRET_ACCESS_KEY",
        },
        "keep_last": 2,
        "verify": True,
    }


def run_backup_job(base: str, admin: str) -> dict:
    headers = {"Authorization": f"Bearer {admin}"}
    with httpx.Client(base_url=base, timeout=60.0, trust_env=False) as client:
        created = client.post("/v1/backups/jobs", headers=headers, json=job_definition())
        if created.status_code != 200:
            raise RuntimeError(f"create job failed: {created.status_code} {created.text}")
        started = client.post(f"/v1/backups/jobs/{JOB_ID}/run", headers=headers)
        if started.status_code != 200:
            raise RuntimeError(f"run job failed: {started.status_code} {started.text}")
        deadline = time.monotonic() + 300
        item = None
        while time.monotonic() < deadline:
            payload = client.get("/v1/backups", headers=headers).json()
            for candidate in payload["result"]["jobs"]:
                if candidate["job"]["id"] != JOB_ID:
                    continue
                state = candidate["state"]
                if not state["running"] and state["last_status"] in {"ok", "error", "not_run"}:
                    item = candidate
                    break
            if item is not None:
                break
            time.sleep(0.25)
        if item is None:
            raise RuntimeError("backup job did not finish in 300s")
    state = item["state"]
    if state["last_status"] != "ok":
        raise RuntimeError(f"backup job status {state['last_status']}: {state['last_error']}")
    log(f"backup job ok: {state['last_size_bytes']} bytes -> {state['last_destination']}")
    return item


def local_scan() -> dict:
    """Every local path that could hold a backup payload or archive."""
    patterns = ("*.zst", "*.zst.age", "*.zst.report.json", "backup.zst*", "*.report.json")
    found = []
    for pattern in patterns:
        for path in WORK.rglob(pattern):
            if path.is_file():
                found.append({"path": str(path.relative_to(ROOT)), "bytes": path.stat().st_size})
    staging = SOURCE / ".backup-staging"
    staging_entries = (
        sorted(str(path.relative_to(ROOT)) for path in staging.rglob("*")) if staging.exists() else []
    )
    local_backups = SOURCE / "backups"
    backup_entries = (
        sorted(str(path.relative_to(ROOT)) for path in local_backups.rglob("*"))
        if local_backups.exists()
        else []
    )
    return {
        "matches": sorted(found, key=lambda item: item["path"]),
        "staging_path": str(staging.relative_to(ROOT)),
        "staging_exists": staging.exists(),
        "staging_entries": staging_entries,
        "local_backup_dir_exists": local_backups.exists(),
        "local_backup_dir_entries": backup_entries,
    }


def fetch_remote() -> dict:
    listing = mc("ls", "--recursive", f"local/{BUCKET}/{PREFIX}")
    # `mc ls --recursive <bucket>/<prefix>` prints keys relative to the prefix.
    keys = [
        f"{PREFIX}/{line.split()[-1]}"
        for line in listing.splitlines()
        if line.strip()
    ]
    stamps = sorted(
        {
            key.split("/")[2]
            for key in keys
            if key.startswith(f"{PREFIX}/{JOB_ID}/") and len(key.split("/")) > 3
        }
    )
    if not stamps:
        raise RuntimeError(f"S3 listing lacks a job run: {keys}")
    run_keys = [key for key in keys if key.startswith(f"{PREFIX}/{JOB_ID}/{stamps[-1]}/")]
    archive_key = next((key for key in run_keys if key.endswith("backup.zst")), None)
    report_key = next((key for key in run_keys if key.endswith("report.json")), None)
    if archive_key is None or report_key is None:
        raise RuntimeError(f"S3 listing lacks archive/report: {run_keys}")
    report = json.loads(mc("cat", f"local/{BUCKET}/{report_key}"))
    stat_lines = [line for line in mc("stat", "--json", f"local/{BUCKET}/{archive_key}").splitlines() if line.strip()]
    stat = json.loads(stat_lines[0])
    TRANSIENT.mkdir(parents=True, exist_ok=True)
    run(
        [
            "docker",
            "run",
            "--rm",
            "--user",
            "0:0",
            "--network",
            "host",
            "-v",
            f"{TRANSIENT}:/out",
            "-e",
            "MC_HOST_local",
            "--entrypoint",
            "/opt/bitnami/minio-client/bin/mc",
            MINIO_IMAGE,
            "cp",
            f"local/{BUCKET}/{archive_key}",
            "/out/backup.zst",
        ],
        env=mc_env(),
    )
    archive = TRANSIENT / "backup.zst"
    raw = archive.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    md5 = hashlib.md5(raw).hexdigest()
    log(f"S3 objects: {sorted(keys)}")
    return {
        "listing": listing,
        "keys": sorted(run_keys),
        "all_keys": sorted(keys),
        "archive_key": archive_key,
        "report_key": report_key,
        "report": report,
        "object": stat,
        "transient_path": str(archive.relative_to(ROOT)),
        "transient_bytes": archive.stat().st_size,
        "transient_sha256": digest,
        "transient_md5": md5,
    }


def restore(archive: Path) -> dict:
    shutil.rmtree(RESTORED, ignore_errors=True)
    RESTORED.mkdir(parents=True)
    started = time.monotonic()
    args = [str(CLI), "restore", str(archive), str(RESTORED), "--force", "--verify"]
    proc = subprocess.run(args, cwd=ROOT, text=True, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, timeout=900)
    COMMANDS.append({
        "command": redact(" ".join(args)),
        "exit": proc.returncode,
        "duration_s": round(time.monotonic() - started, 3),
        "stdout": redact(proc.stdout),
        "stderr": redact(proc.stderr),
    })
    if proc.returncode != 0:
        raise RuntimeError(f"restore failed ({proc.returncode}): {proc.stderr}")
    wall = round(time.monotonic() - started, 3)
    log(f"restore ok in {wall}s")
    return {
        "stdout": proc.stdout,
        "stderr": proc.stderr,
        "wall_seconds": wall,
        "target": str(RESTORED.relative_to(ROOT)),
    }


def restored_hashes(report: dict) -> dict[str, str]:
    hashes = {}
    for key in report["shard_hashes"]:
        path = RESTORED / key
        hashes[key] = hashlib.sha256(path.read_bytes()).hexdigest()
    return hashes


def verify_restored(port: int) -> dict:
    sock = WORK / "work" / "restore.sock"
    sock.unlink(missing_ok=True)
    admin = run(
        [str(CLI), "auth", "token", "create", "admin"],
        env={**os.environ, "NONODB_AUTH_FILE": str(AUTH_FILE)},
    ).strip()
    proc = start_daemon(RESTORED, sock, {"NONODB_TCP": f"127.0.0.1:{port}"}, "restore")
    try:
        stats = shard_stats(sock, admin)
        with NonoDB(str(sock), cache_ttl=0.0, token=admin) as db:
            total = db.collection("docs").count({})
    finally:
        stop_daemon(proc)
    return {"shard_stats": stats, "shard_rows": shard_rows(stats), "count": total}


def main() -> int:
    if not DAEMON.is_file() or not CLI.is_file():
        print(f"missing binaries: {DAEMON} {CLI}", file=sys.stderr)
        return 2
    if not PASSWORD_FILE.is_file():
        print(
            f"missing {PASSWORD_FILE}; create it with a throwaway MinIO password (0600)",
            file=sys.stderr,
        )
        return 2
    shutil.rmtree(SOURCE, ignore_errors=True)
    SOURCE.mkdir(parents=True)
    WORK.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(RESTORED, ignore_errors=True)
    shutil.rmtree(TRANSIENT, ignore_errors=True)

    ensure_minio(reuse="--reuse-minio" in sys.argv)
    admin = ensure_auth()
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    sock = WORK / "work" / "source.sock"
    sock.parent.mkdir(parents=True, exist_ok=True)
    sock.unlink(missing_ok=True)
    proc = start_daemon(
        SOURCE,
        sock,
        {
            "NONODB_TCP": f"127.0.0.1:{port}",
            "AWS_ACCESS_KEY_ID": MINIO_USER,
            "AWS_SECRET_ACCESS_KEY": password(),
        },
        "source",
    )
    try:
        wait_http(f"{base}/healthz")
        fixture = build_fixture(sock, admin)
        scan_before = local_scan()
        backup = run_backup_job(base, admin)
    finally:
        stop_daemon(proc)
    scan_after_backup = local_scan()
    remote = fetch_remote()
    scan_after_fetch = local_scan()
    restored_run = restore(TRANSIENT / "backup.zst")
    restored = verify_restored(free_port())
    actual_hashes = restored_hashes(remote["report"])

    expected_hashes = remote["report"]["shard_hashes"]
    hash_mismatches = {
        key: {"expected": expected_hashes[key], "actual": actual_hashes.get(key)}
        for key in expected_hashes
        if actual_hashes.get(key) != expected_hashes[key]
    }
    missing_restored = sorted(set(expected_hashes) - set(actual_hashes))
    count_delta = {
        str(shard): {"source": rows, "restored": restored["shard_rows"].get(shard)}
        for shard, rows in fixture["shard_rows"].items()
        if restored["shard_rows"].get(shard) != rows
    }

    # Remove the transient local carrier; from here on the only stored copy is
    # the S3 object and the only local payload is the restored target root.
    remote_stat_after = json.loads(
        [line for line in mc("stat", "--json", f"local/{BUCKET}/{remote['archive_key']}").splitlines() if line.strip()][0]
    )
    (TRANSIENT / "backup.zst").unlink()
    shutil.rmtree(TRANSIENT, ignore_errors=True)
    scan_after_cleanup = local_scan()
    repo_archives = [
        str(path.relative_to(ROOT))
        for path in ROOT.rglob("backup.zst")
        if path.is_file() and "target" not in path.parts and path != RESTORED / "backup.zst"
    ]

    etag = str(remote["object"].get("etag", "")).strip('"')
    checks = {
        "job_status_ok": backup["state"]["last_status"] == "ok",
        "s3_objects_only_archive_and_report": len(remote["keys"]) == 2,
        "transient_hash_equals_s3_etag": etag == remote["transient_md5"],
        "s3_object_size_matches_transient": remote["object"].get("size")
        == remote["transient_bytes"],
        "no_archive_in_source_after_backup": scan_after_backup["matches"] == [],
        "staging_empty_after_backup": scan_after_backup["staging_entries"] == [],
        "no_local_backup_artifacts": scan_after_backup["local_backup_dir_entries"] == [],
        "restore_target_catalog_present": (RESTORED / "default/docs/catalog.json").is_file(),
        "restore_target_shard_dirs": len(sorted((RESTORED / "default/docs").glob("shard-*")))
        == SHARDS,
        "per_shard_sha256_match": not hash_mismatches and not missing_restored,
        "per_shard_counts_match": not count_delta,
        "total_count_match": restored["count"]
        == fixture["total_rows"]
        == remote["report"]["documents"],
        "archive_gone_after_cleanup": scan_after_cleanup["matches"] == [],
        "no_repo_archive_copy": repo_archives == [],
        "s3_object_still_present": remote_stat_after.get("size") == remote["transient_bytes"],
        "archive_verify_ok": (remote["report"].get("archive_verify") or {}).get("status")
        == "ok",
    }
    status = "PASS" if all(checks.values()) else "FAIL"
    evidence = {
        "task": "T12b",
        "drill": "S3 backup/restore via MinIO in Docker",
        "generated_at": now(),
        "status": status,
        "checks": checks,
        "endpoint": ENDPOINT,
        "bucket": BUCKET,
        "prefix": PREFIX,
        "job_id": JOB_ID,
        "minio": {
            "image": MINIO_IMAGE,
            "container": MINIO_CONTAINER,
            "volume": MINIO_VOLUME,
            "version": run(["docker", "exec", MINIO_CONTAINER, "minio", "--version"]).splitlines()[0],
        },
        "fixture": {
            "documents": fixture["documents"],
            "shards": fixture["shards"],
            "shard_rows": {str(k): v for k, v in fixture["shard_rows"].items()},
            "total_rows": fixture["total_rows"],
        },
        "job": job_definition(),
        "backup": backup["state"],
        "s3": {
            "objects": remote["keys"],
            "archive_key": remote["archive_key"],
            "report_key": remote["report_key"],
            "archive_size_bytes": remote["transient_bytes"],
            "archive_sha256": remote["transient_sha256"],
            "archive_md5": remote["transient_md5"],
            "etag": etag,
            "stat": remote["object"],
            "report": remote["report"],
        },
        "archive_verify": remote["report"].get("archive_verify"),
        "restore": {
            "target": restored_run["target"],
            "wall_seconds": restored_run["wall_seconds"],
            "stdout": restored_run["stdout"],
            "stderr": restored_run["stderr"],
            "count": restored["count"],
            "shard_rows": {str(k): v for k, v in restored["shard_rows"].items()},
        },
        "comparison": {
            "per_shard_sha256": {
                "expected": expected_hashes,
                "actual": actual_hashes,
                "mismatches": hash_mismatches,
                "missing": missing_restored,
            },
            "per_shard_counts": {
                "source": {str(k): v for k, v in fixture["shard_rows"].items()},
                "restored": {str(k): v for k, v in restored["shard_rows"].items()},
                "delta": count_delta,
            },
        },
        "local_paths": {
            "before_backup": scan_before,
            "after_backup": scan_after_backup,
            "after_fetch_transient": scan_after_fetch,
            "after_cleanup": scan_after_cleanup,
            "repo_archives_found": repo_archives,
            "note": (
                "the archive exists locally only as the transient download and is deleted "
                "after restore; the restored target root is the only local payload, and the "
                "S3 object remains the only stored copy"
            ),
        },
        "commands": COMMANDS,
    }
    (WORK / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")
    (WORK / "comparison.json").write_text(json.dumps(evidence["comparison"], indent=2) + "\n")
    (WORK / "source-shard-stats.json").write_text(
        json.dumps(fixture["shard_stats"], indent=2) + "\n"
    )
    (WORK / "restored-shard-stats.json").write_text(
        json.dumps(restored["shard_stats"], indent=2) + "\n"
    )
    (WORK / "remote-report.json").write_text(json.dumps(remote["report"], indent=2) + "\n")
    (WORK / "restore-output.log").write_text(
        restored_run["stdout"] + restored_run["stderr"]
    )
    log(f"drill {status}: {json.dumps(checks)}")
    return 0 if status == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
