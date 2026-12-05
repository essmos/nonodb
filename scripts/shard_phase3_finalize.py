#!/usr/bin/env python3
"""Attach a completed parallel trusted import and publish its manifest.

This is the Phase 3 publish step after ``shard_phase0.py`` imported one empty
columnar shard per process. It refuses to publish when any import or compact
measurement is missing/non-zero, then writes one logical catalog and a manifest
whose ``docs`` value is read back from ``count``.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ATTACH = ROOT / "target" / "release" / "examples" / "shard_attach"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default="data/shard-import-100m-par")
    parser.add_argument("--name", default="docs")
    parser.add_argument("--source", default="data/smoke-10m/events.jsonl.gz")
    parser.add_argument("--map-size", default="34359738368")
    parser.add_argument("--expect", type=int, default=100_000_000)
    args = parser.parse_args()

    root = (ROOT / args.root).resolve()
    summary_path = root / "phase0-summary.json"
    summary = json.loads(summary_path.read_text())
    bad = [r for r in summary.get("results", []) if r.get("exit_code") != 0]
    if bad:
        print(f"refusing publish: {len(bad)} failed measurements", file=sys.stderr)
        return 1

    shards = sorted(root.glob("shard-*"))
    shards = [path for path in shards if path.is_dir()]
    if len(shards) != int(summary["shards"]):
        print("refusing publish: shard directory count mismatch", file=sys.stderr)
        return 1

    catalog = root / args.name / "catalog.json"
    if catalog.exists():
        print(f"catalog already published: {catalog}", file=sys.stderr)
        return 1

    env = os.environ.copy()
    env.update({"SHARD_KEY": "suffix", "SHARD_MAP_SIZE": args.map_size})
    command = [str(ATTACH), str(root), args.name, *map(str, shards)]
    completed = subprocess.run(command, env=env, cwd=ROOT, text=True, capture_output=True)
    sys.stdout.write(completed.stdout)
    sys.stderr.write(completed.stderr)
    if completed.returncode != 0:
        return completed.returncode
    match = re.search(r"count=(\d+)", completed.stdout)
    if not match:
        print("attach did not report count", file=sys.stderr)
        return 1
    count = int(match.group(1))
    if count != args.expect:
        print(f"refusing publish: count={count}, expected {args.expect}", file=sys.stderr)
        return 1

    imports = [r for r in summary["results"] if r["label"].startswith("phase0-import-")]
    compacts = [r for r in summary["results"] if r["label"].startswith("phase0-compact-")]
    manifest = {
        "source": args.source,
        "method": "phase3_parallel_trusted_import+attach",
        "status": "complete",
        "docs": count,
        "shards": len(shards),
        "shard_key": "suffix",
        "map_size": int(args.map_size),
        "import_wall_seconds": round(sum(r.get("wall_seconds") or 0 for r in imports), 3),
        "import_runner_wall_seconds": summary.get("import_wall_seconds"),
        "compact_wall_seconds": round(sum(r.get("wall_seconds") or 0 for r in compacts), 3),
        "compacted": len(compacts) == len(shards),
        "catalog_version": 1,
        "source_fingerprint": {
            "path": args.source,
            "rows_per_shard": args.expect // len(shards),
        },
    }
    path = root / args.name / "import-manifest.json"
    path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    print(f"manifest: {path} docs={count}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
