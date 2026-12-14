"""End-to-end PITR for sharded data roots.

Collections are columnar-sharded by default. A sharded collection has no single
`data-<unix-ms>.mdb` snapshot, so the documented PITR contract (docs/pitr.md)
is the offline `shard-replication` flow:

* `snapshot` captures the catalog plus every shard at one recorded head;
* `verify-snapshot` checks every catalog/shard hash and document checksum;
* `wal-archive` materialises each shard's WAL under one global size budget;
* `restore` plans every shard before writing, installs the snapshot, replays
  all shards to one timestamp and refuses WAL gaps.

    cargo build -p nonodb-daemon -p nonodb-cli
    python3 scripts/pitr_test.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "client"))

from nonodb import NonoDB  # noqa: E402

DAEMON = ROOT / "target/debug/nonodb-daemon"
CLI = ROOT / "target/debug/nonodb-cli"


def start_daemon(tmp: Path, name: str, extra: dict[str, str] | None = None):
    data = tmp / f"{name}-data"
    sock = tmp / f"{name}.sock"
    log = (tmp / f"{name}.log").open("wb")
    env = os.environ.copy()
    env.update(
        {
            "NONODB_DATA": str(data),
            "NONODB_SOCK": str(sock),
            "NONODB_LOG": "warn",
            "NONODB_PITR_ENABLED": "1",
            "NONODB_SNAPSHOT_INTERVAL": "3600",
        }
    )
    env.update(extra or {})
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=log, stderr=subprocess.STDOUT)
    log.close()
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if sock.exists():
            return proc, data, sock
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited before creating its socket: {name}")
        time.sleep(0.05)
    raise RuntimeError(f"timed out waiting for the daemon socket: {name}")


def stop_daemon(proc: subprocess.Popen[bytes]) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def run_cli(*args: str, ok: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        [str(CLI), *map(str, args)], cwd=ROOT, text=True, capture_output=True
    )
    if ok and result.returncode != 0:
        raise RuntimeError(
            f"nonodb-cli {' '.join(map(str, args))} failed:\n{result.stdout}\n{result.stderr}"
        )
    return result


def cli_json(*args: str) -> dict:
    return json.loads(run_cli(*args, "--json").stdout)


def expect_refusal(code: str, *args: str) -> str:
    result = run_cli(*args, ok=False)
    output = result.stdout + result.stderr
    assert result.returncode != 0, output
    assert code in output, output
    return output


def shard_wal_files(root: Path) -> list[Path]:
    return sorted(path for path in root.rglob("shard-*/wal/*.wal") if path.is_file())


def snapshot_restore(tmp: Path) -> tuple[Path, Path, int]:
    proc, data, sock = start_daemon(tmp, "pitr")
    db = NonoDB(str(sock), timeout=30)
    try:
        docs = db.collection("docs")
        docs.insert({"_id": "a", "phase": "before"})
        time.sleep(0.1)
    finally:
        db.close()
        stop_daemon(proc)

    snapshot = tmp / "snapshot-a"
    captured = cli_json("shard-replication", "snapshot", "--source", data, "--out", snapshot)
    assert captured["shards"] == 1, captured
    checked = cli_json("shard-replication", "verify-snapshot", "--snapshot", snapshot)
    assert checked["rows"] == 1 and checked["mismatched"] == [], checked
    snapshot_ms = int(captured["created_at_ms"])

    proc, data, sock = start_daemon(tmp, "pitr")
    db = NonoDB(str(sock), timeout=30)
    try:
        docs = db.collection("docs")
        time.sleep(0.1)
        docs.insert({"_id": "b", "phase": "after"})
        time.sleep(0.1)
        target_ms = int(time.time() * 1000)
        # Produce enough replication transactions for several WAL segments so
        # the gap refusal below is exercised against a real segment list.
        for index in range(12):
            docs.update({"_id": "b"}, {"$set": {"n": index}})
        time.sleep(0.2)
    finally:
        db.close()
        stop_daemon(proc)
    assert target_ms > snapshot_ms

    archived = cli_json(
        "shard-replication", "wal-archive", "--root", data, "--segment-bytes", "128"
    )
    assert archived["appended"] > 0, archived
    assert shard_wal_files(data), "wal-archive wrote no shard segments"

    restored = tmp / "restored"
    report = cli_json(
        "shard-replication",
        "restore",
        "--snapshot",
        snapshot,
        "--target",
        restored,
        "--to",
        target_ms,
        "--wal-root",
        data,
    )
    assert report["snapshot_only"] is False, report
    assert report["applied"] >= 1, report
    return data, restored, snapshot_ms


def pitr_restore(tmp: Path) -> None:
    data, restored, snapshot_ms = snapshot_restore(tmp)
    proc, _, sock = start_daemon(tmp, "verify", {"NONODB_DATA": str(restored)})
    db = NonoDB(str(sock), timeout=30)
    try:
        rows = db.collection("docs").find({}, sort=[("_id", 1)])
        ids = [row["_id"] for row in rows]
        assert ids == ["a", "b"], ids
        print(f"pitr replay: {ids}")
    finally:
        db.close()
        stop_daemon(proc)

    # A target older than the snapshot is refused with a typed error before the
    # target directory is created.
    too_old = tmp / "too-old"
    expect_refusal(
        "pitr_target_before_snapshot",
        "shard-replication",
        "restore",
        "--snapshot",
        tmp / "snapshot-a",
        "--target",
        too_old,
        "--to",
        str(snapshot_ms - 1),
        "--wal-root",
        data,
    )
    assert not too_old.exists(), "a refused restore must not create the target"


def wal_safety(tmp: Path) -> None:
    data = tmp / "pitr-data"
    snapshot = tmp / "snapshot-a"
    target = int(time.time() * 1000) + 3_600_000

    # One global budget, not one per shard: a tiny budget fails typed and the
    # caller sees `wal_full` instead of a silently truncated history.
    expect_refusal(
        "wal_full",
        "shard-replication",
        "wal-archive",
        "--root",
        data,
        "--budget",
        "1",
    )

    # Re-archiving is idempotent: the durable shard logs are already in the WAL.
    again = cli_json("shard-replication", "wal-archive", "--root", data)
    assert again["appended"] == 0, again

    # A missing segment is a gap, not a shorter but valid history.
    files = shard_wal_files(data)
    assert len(files) >= 2, files
    files[len(files) // 2].unlink()
    target_dir = tmp / "gap-restore"
    expect_refusal(
        "pitr_wal_gap",
        "shard-replication",
        "restore",
        "--snapshot",
        snapshot,
        "--target",
        target_dir,
        "--to",
        str(target),
        "--wal-root",
        data,
    )
    print("pitr wal: budget, idempotent archive, and gap refusal ok")


def restore_status(tmp: Path) -> None:
    restored = tmp / "restored"
    status = cli_json("shard-replication", "restore-status", "--root", restored)
    assert status["in_progress"] is False, status

    # A durable marker must stop the daemon from serving a half-restored root.
    marker = restored / ".pitr-restore-incomplete"
    marker.write_text(
        json.dumps(
            {
                "target_ms": 1_700_000_000_000,
                "snapshot_created_at_ms": 1_699_999_000_000,
                "started_at_ms": 1_700_000_000_100,
                "updated_at_ms": 1_700_000_000_200,
                "shards_done": [],
            }
        )
    )
    try:
        pending = cli_json("shard-replication", "restore-status", "--root", restored)
        assert pending["target_ms"] == 1_700_000_000_000, pending
        assert pending["shards_done"] == [], pending
        result = subprocess.run(
            [str(DAEMON)],
            env=dict(
                os.environ,
                NONODB_DATA=str(restored),
                NONODB_SOCK=str(tmp / "refused.sock"),
                NONODB_LOG="warn",
            ),
            text=True,
            capture_output=True,
            timeout=20,
        )
        output = result.stdout + result.stderr
        assert result.returncode != 0, output
        assert "mid-sharded-restore" in output, output
        print("pitr restore-status: in-flight marker refuses to serve")
    finally:
        marker.unlink()


def main() -> int:
    if not DAEMON.exists() or not CLI.exists():
        print("missing target/debug binaries; cargo build first", file=sys.stderr)
        return 2
    with tempfile.TemporaryDirectory(prefix="nonodb-pitr-") as td:
        tmp = Path(td)
        pitr_restore(tmp)
        wal_safety(tmp)
        restore_status(tmp)
    print("pitr: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
