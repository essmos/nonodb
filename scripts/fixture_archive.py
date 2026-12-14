#!/usr/bin/env python3
"""Single restore-from-archive helper for the frozen 100M write fixture.

Measurement scripts call :func:`restore` instead of copying the 60 GB source
tree.  The helper verifies the archive sha256 first, restores into an empty
target, records the archive path/sha256 and the wall time, and leaves the
archive itself untouched.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CLI = ROOT / "target/release/nonodb-cli"
DEFAULT_METADATA = ROOT / "data/fixtures/shard-perf-write.clean.json"


class FixtureError(RuntimeError):
    pass


def sha256_file(path: Path, chunk: int = 8 * 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            block = handle.read(chunk)
            if not block:
                break
            digest.update(block)
    return digest.hexdigest()


def load_metadata(path: Path = DEFAULT_METADATA) -> dict[str, Any]:
    try:
        metadata = json.loads(path.read_text())
    except FileNotFoundError as error:
        raise FixtureError(f"missing archive metadata: {path}") from error
    except json.JSONDecodeError as error:
        raise FixtureError(f"invalid archive metadata: {path}: {error}") from error
    return metadata


def verify_archive(
    archive: Path,
    metadata: dict[str, Any],
    *,
    check_sha256: bool = True,
) -> dict[str, Any]:
    if not archive.is_file():
        raise FixtureError(f"archive does not exist: {archive}")
    size = archive.stat().st_size
    expected_size = int(metadata["archive_size_bytes"])
    if size != expected_size:
        raise FixtureError(f"archive size {size} != recorded {expected_size}")
    if size > 23_000_000_000:
        raise FixtureError(f"archive is {size} bytes, over the 23 GB budget")
    digest = sha256_file(archive) if check_sha256 else str(metadata["sha256"])
    if digest != metadata["sha256"]:
        raise FixtureError(f"archive sha256 {digest} != recorded {metadata['sha256']}")
    return {
        "path": str(archive),
        "sha256": digest,
        "size_bytes": size,
        "documents": int(metadata["documents"]),
    }


def _run(command: list[str], log: Path, env: dict[str, str] | None = None) -> dict[str, Any]:
    log.parent.mkdir(parents=True, exist_ok=True)
    started = time.time()
    with log.open("wb") as output:
        completed = subprocess.run(
            command,
            cwd=ROOT,
            stdout=output,
            stderr=subprocess.STDOUT,
            env=env,
        )
    elapsed = time.time() - started
    text = log.read_text(errors="replace")
    if completed.returncode != 0:
        raise FixtureError(f"command failed ({completed.returncode}): {text[-2000:]}")
    return {"command": command, "wall_seconds": elapsed, "log": str(log), "stdout": text}


def restore(
    archive: Path,
    target: Path,
    metadata: dict[str, Any],
    *,
    database: str = "docs",
    log: Path | None = None,
    cli: Path = DEFAULT_CLI,
    check_sha256: bool = True,
) -> dict[str, Any]:
    """Restore the verified archive into an empty target.

    The target must not already contain data; this prevents accidentally
    layering a restore on a previous run.  Returns evidence suitable for a run
    log or measurement JSON.
    """
    archive_evidence = verify_archive(archive, metadata, check_sha256=check_sha256)
    if target.exists():
        if any(target.iterdir()):
            raise FixtureError(f"restore target is not empty: {target}")
    else:
        target.mkdir(parents=True, exist_ok=True)
    log = log or target.parent / f"restore-{target.name}.log"
    command = [str(cli), "restore", str(archive), str(target)]
    if database:
        command.extend(["--db", database])
    result = _run(command, log)
    if result["wall_seconds"] > 15 * 60:
        raise FixtureError(
            f"restore took {result['wall_seconds']:.1f}s, over the 15 minute budget"
        )
    return {
        **archive_evidence,
        "target": str(target),
        "database": database,
        "wall_seconds": result["wall_seconds"],
        "log": result["log"],
        "restore_stdout": result["stdout"],
    }


def shard_paths(root: Path) -> list[Path]:
    """Shard directories named by catalog.json, relative to ``root``."""
    catalogs = sorted(root.rglob("catalog.json"))
    if not catalogs:
        raise FixtureError(f"no catalog.json below {root}")
    # The fixture catalog is the one beside the collection name, not a nested
    # copy inside a shard.
    catalog_path = catalogs[0]
    catalog = json.loads(catalog_path.read_text())
    paths = []
    for shard in catalog.get("shards", []):
        relative = Path(str(shard["path"]))
        candidate = relative if relative.is_absolute() else root / relative
        if not candidate.is_dir():
            raise FixtureError(f"catalog shard path is missing: {candidate}")
        paths.append(candidate)
    return paths


def shard_data_sha256(root: Path) -> dict[str, str]:
    hashes = {}
    for shard in shard_paths(root):
        data = shard / "data.mdb"
        if not data.is_file():
            raise FixtureError(f"missing data.mdb in {shard}")
        hashes[shard.name] = sha256_file(data)
    return hashes


def remove_target(target: Path) -> None:
    if target.exists():
        shutil.rmtree(target)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, default=ROOT / "data/fixtures/shard-perf-write.clean.zst")
    parser.add_argument("--metadata", type=Path, default=DEFAULT_METADATA)
    parser.add_argument("--target", type=Path)
    parser.add_argument("--database", default="docs")
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    metadata = load_metadata(args.metadata)
    if args.verify_only:
        print(json.dumps(verify_archive(args.archive, metadata), indent=2))
        return 0
    if args.target is None:
        parser.error("--target is required unless --verify-only is used")
    evidence = restore(
        args.archive,
        args.target,
        metadata,
        database=args.database,
        log=args.target.parent / f"restore-{args.target.name}.log",
    )
    print(json.dumps(evidence, indent=2))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except FixtureError as error:
        print(f"fixture_archive: {error}", file=sys.stderr)
        raise SystemExit(1)
