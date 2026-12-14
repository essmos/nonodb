#!/usr/bin/env python3
"""End-to-end test for restoring a sharded data root to a timestamp.

Collections are sharded by default, so the documented PITR contract for a
sharded database is the offline `shard-replication` flow (see docs/pitr.md):
`snapshot` captures the catalog and every shard, `verify-snapshot` checks every
hash and row count, `wal-archive` materialises each shard's WAL, and `restore`
replays every shard to one timestamp. The legacy single-store
`data-<unix-ms>.mdb` snapshots that the old `restore --to` assembled do not
exist for sharded catalogs.

    NONODB_DAEMON=target/release/nonodb-daemon \
    NONODB_CLI=target/release/nonodb-cli \
    python3 scripts/restore_to_test.py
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

COLL = "restore_to"


def binary(env: str, name: str) -> Path:
    raw = os.environ.get(env)
    path = Path(raw) if raw else ROOT / "target" / "debug" / name
    if not path.is_file():
        path = ROOT / "target" / "release" / name
    if not path.is_file():
        raise SystemExit(f"missing binary: {path}")
    return path


class Daemon:
    def __init__(self, binary_path: Path, data: Path, sock: Path, log: Path):
        self.log = log
        env = os.environ.copy()
        env.update(
            NONODB_DATA=str(data),
            NONODB_SOCK=str(sock),
            NONODB_MAP_SIZE="64MiB",
            RUST_LOG="warn",
            NONODB_PITR_ENABLED="1",
            NONODB_SNAPSHOT_INTERVAL="3600",
        )
        self.handle = log.open("wb")
        self.process = subprocess.Popen(
            [str(binary_path)], env=env, stdout=self.handle, stderr=subprocess.STDOUT
        )
        for _ in range(300):
            if sock.exists():
                return
            if self.process.poll() is not None:
                break
            time.sleep(0.05)
        self.stop()
        raise RuntimeError(f"daemon did not start: {log.read_text(errors='replace')[-3000:]}")

    def stop(self) -> None:
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self.handle.close()


def run_cli(cli: Path, *args: str) -> str:
    result = subprocess.run(
        [str(cli), *map(str, args)], cwd=ROOT, text=True, capture_output=True
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"nonodb-cli {' '.join(map(str, args))} failed:\n{result.stdout}\n{result.stderr}"
        )
    return result.stdout + result.stderr


def run_json(cli: Path, *args: str) -> dict:
    return json.loads(run_cli(cli, *args, "--json"))


def expect_failure(cli: Path, needle: str, *args: str) -> str:
    result = subprocess.run(
        [str(cli), *map(str, args)], cwd=ROOT, text=True, capture_output=True
    )
    if result.returncode == 0:
        raise AssertionError(f"command unexpectedly succeeded: {args}")
    output = result.stdout + result.stderr
    assert needle in output, output
    return output


def snapshot_created(path: Path) -> int:
    manifest = json.loads((path / "sharded-snapshot.json").read_text())
    return int(manifest["created_at_ms"])


def main() -> int:
    daemon = binary("NONODB_DAEMON", "nonodb-daemon")
    cli = binary("NONODB_CLI", "nonodb-cli")
    with tempfile.TemporaryDirectory(prefix="nonodb-restore-to-") as tmp:
        tmp = Path(tmp)
        source = tmp / "source"
        restored = tmp / "restored"
        sock = tmp / "source.sock"

        # Three snapshots at different logical times. The sharded PITR CLI takes
        # one snapshot directory and a target timestamp; the operator (or this
        # test) selects the snapshot at or before the target from its recorded
        # manifest timestamp.
        snapshots = []
        d = Daemon(daemon, source, sock, tmp / "source.log")
        try:
            db = NonoDB(str(sock), timeout=30)
            db.collection(COLL).insert({"_id": "one", "phase": 1})
            db.close()
        finally:
            d.stop()
        for phase in range(1, 4):
            path = tmp / f"snapshot-{phase}"
            run_json(cli, "shard-replication", "snapshot", "--source", source, "--out", path)
            snapshots.append(path)
            if phase < 3:
                d = Daemon(daemon, source, sock, tmp / "source.log")
                try:
                    db = NonoDB(str(sock), timeout=30)
                    db.collection(COLL).insert({"_id": f"phase-{phase}", "phase": phase})
                    db.close()
                finally:
                    d.stop()

        target = snapshot_created(snapshots[1]) + 1
        selected = max(
            (path for path in snapshots if snapshot_created(path) <= target),
            key=snapshot_created,
        )
        assert selected == snapshots[1], (selected, target)
        checked = run_json(cli, "shard-replication", "verify-snapshot", "--snapshot", selected)
        assert checked["mismatched"] == [], checked
        assert checked["rows"] == 2, checked
        run_json(cli, "shard-replication", "wal-archive", "--root", source)

        # The target is after the selected snapshot but before the next write,
        # so the snapshot itself is the final state; restoring it must not
        # silently import the later phase-2 document.
        report = run_json(
            cli,
            "shard-replication",
            "restore",
            "--snapshot",
            selected,
            "--target",
            restored,
            "--to",
            target,
            "--wal-root",
            source,
            "--allow-snapshot-only",
        )
        assert report["snapshot_only"] is True, report

        d2 = Daemon(daemon, restored, tmp / "restored.sock", tmp / "restored.log")
        try:
            db = NonoDB(str(tmp / "restored.sock"), timeout=30)
            docs = db.collection(COLL).find({}, sort=[("_id", 1)])
            assert [doc["_id"] for doc in docs] == ["one", "phase-1"], docs
            db.close()
        finally:
            d2.stop()

        # A target older than the selected snapshot is refused before the
        # target is created; the typed error names the snapshot timestamp.
        too_old = tmp / "too-old"
        expect_failure(
            cli,
            "pitr_target_before_snapshot",
            "shard-replication",
            "restore",
            "--snapshot",
            selected,
            "--target",
            too_old,
            "--to",
            str(snapshot_created(selected) - 1),
            "--wal-root",
            source,
        )
        assert not too_old.exists(), "a refused restore must not create the target"

        # A target newer than the snapshot with no shard WAL is not silently
        # treated as snapshot-only; it must be refused unless the caller opts
        # in explicitly.
        expect_failure(
            cli,
            "pitr_wal_missing",
            "shard-replication",
            "restore",
            "--snapshot",
            selected,
            "--target",
            tmp / "future",
            "--to",
            str(target + 3_600_000),
        )

    print("restore --to test: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
