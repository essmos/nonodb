#!/usr/bin/env python3
"""Whole-system operations, once end to end, on the 1M sharded shape.

These are CLI operations, not per-document API calls. Every temporary root is
deleted in the same run; the source fixture and archived backups are never
modified.
"""
from __future__ import annotations

import json
import shutil
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CLI = ROOT / "target" / "release" / "nonodb-cli"
SHARD_IMPORT = ROOT / "target" / "release" / "examples" / "shard_import"
ARCHIVE_1M = ROOT / "data/fixtures/comparable-1m-root.clean"
JSONL = ROOT / "data/coverage-build/lookup-bench-1m.jsonl"
WORK = ROOT / "data/coverage-work/tier-c"
OUT = ROOT / "data/coverage/tier-c.json"


def dir_bytes(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())


def run(command: list[str], log: Path, timeout: int = 1800) -> tuple[int, float, str]:
    log.parent.mkdir(parents=True, exist_ok=True)
    started = time.time()
    with log.open("wb") as fh:
        proc = subprocess.run(command, cwd=ROOT, stdout=fh, stderr=subprocess.STDOUT, timeout=timeout)
    elapsed = time.time() - started
    return proc.returncode, elapsed, log.read_text(errors="replace")[-2000:]


def main() -> int:
    if not ARCHIVE_1M.is_file():
        raise SystemExit(f"missing {ARCHIVE_1M}")
    if shutil.disk_usage(WORK.parent).free < 40 * 1024**3:
        raise SystemExit("disk guard")
    shutil.rmtree(WORK, ignore_errors=True)
    WORK.mkdir(parents=True)
    results = {}
    # A root-level sharded fixture is what the whole-root CLI sees; produce it
    # with the archive restore, not cp -a.
    source = WORK / "source"
    code, seconds, tail = run([str(CLI), "restore", str(ARCHIVE_1M), str(source), "--force"], WORK / "restore-source.log")
    results["fixture_restore"] = {"tier": "C", "status": "pass" if code == 0 else "fail", "wall_seconds": round(seconds, 3), "bytes": dir_bytes(source) if source.exists() else 0, "log_tail": tail}

    backup = WORK / "backup"
    code, seconds, tail = run([str(CLI), "backup", str(source), str(backup), "--compression", "zstd"], WORK / "backup.log")
    results["backup"] = {"tier": "C", "status": "pass" if code == 0 else "fail", "wall_seconds": round(seconds, 3), "bytes": dir_bytes(backup) if backup.exists() else 0, "log_tail": tail}

    target = WORK / "restored"
    target.mkdir(parents=True)
    code, seconds, tail = run([str(CLI), "restore", str(backup), str(target / "default"), "--force"], WORK / "restore.log")
    results["restore"] = {"tier": "C", "status": "pass" if code == 0 else "fail", "wall_seconds": round(seconds, 3), "bytes": dir_bytes(target) if target.exists() else 0, "log_tail": tail}

    shards = sorted((source / "docs").glob("shard-*"))
    compact_seconds = 0.0
    compact_status = "pass"
    for shard in shards:
        code, seconds, tail = run([str(CLI), "compact", str(shard)], WORK / f"compact-{shard.name}.log")
        compact_seconds += seconds
        if code != 0:
            compact_status = "fail"
    results["compact"] = {"tier": "C", "status": compact_status, "wall_seconds": round(compact_seconds, 3), "bytes": dir_bytes(source), "shards": len(shards)}

    verify_seconds = 0.0
    verify_status = "pass"
    for shard in shards:
        code, seconds, tail = run([str(CLI), "verify", str(shard), "--json"], WORK / f"verify-{shard.name}.log")
        verify_seconds += seconds
        if code != 0:
            verify_status = "fail"
    results["verify_data_dir"] = {"tier": "C", "status": verify_status, "wall_seconds": round(verify_seconds, 3), "bytes": dir_bytes(source), "shards": len(shards)}

    imported = WORK / "imported"
    env = {"SHARD_COUNT": "10", "SHARD_KEY": "suffix", "NONODB_MAP_SIZE": str(32 * 1024**3), "NONODB_COLUMNAR_TRUSTED": "1", "IMPORT_LIMIT": "1000000"}
    started = time.time()
    with (WORK / "import.log").open("wb") as fh:
        proc = subprocess.run([str(SHARD_IMPORT), str(imported), "docs", str(JSONL), "50000", "1"], cwd=ROOT, env={**__import__("os").environ, **env}, stdout=fh, stderr=subprocess.STDOUT)
    results["import"] = {"tier": "C", "status": "pass" if proc.returncode == 0 else "fail", "wall_seconds": round(time.time() - started, 3), "bytes": dir_bytes(imported) if imported.exists() else 0}

    pitr_target = WORK / "pitr"
    pitr_target.mkdir(parents=True)
    code, seconds, tail = run([str(CLI), "restore", str(backup), str(pitr_target / "default"), "--to", "2030-01-01T00:00:00Z", "--force"], WORK / "pitr.log")
    results["pitr"] = {"tier": "C", "status": "pass" if code == 0 else "fail", "wall_seconds": round(seconds, 3), "bytes": dir_bytes(pitr_target), "owner": "T13", "reason": "--to/--wal are only supported by the single-database restore command; sharded PITR replay is owned by T13" if code != 0 else None, "log_tail": tail}

    branch = WORK / "branch"
    code, seconds, tail = run([str(CLI), "branch", "branchdb", "--data", str(source), "--force"], WORK / "branch.log")
    results["branch"] = {"tier": "C", "status": "pass" if code == 0 else "fail", "wall_seconds": round(seconds, 3), "bytes": dir_bytes(branch) if branch.exists() else 0, "owner": "T13", "reason": "branch of a root-level sharded source has no default database; sharded branch is owned by T13" if code != 0 else None, "log_tail": tail}

    payload = {"artifact": "data/coverage/tier-c.json", "tier": "C", "shape": "data/comparable-1m root-level archive, 10 shards, 1,000,000 docs", "operations": results, "free_gib_after": round(shutil.disk_usage(WORK.parent).free / 1024**3, 2)}
    OUT.write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps({key: {"status": value["status"], "wall_seconds": value["wall_seconds"], "bytes": value["bytes"]} for key, value in results.items()}, indent=2))
    shutil.rmtree(WORK, ignore_errors=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
