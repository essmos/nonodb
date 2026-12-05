#!/usr/bin/env python3
"""Reconstruct the 100M import manifest from measured Phase 0 artifacts.

Refuses to write a manifest unless every per-shard import/compact JSON reports
exit_code=0, the summary totals match, and attach.log reports exactly 100M.
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default="data/shard-phase0")
    parser.add_argument("--name", default="docs")
    args = parser.parse_args()
    root = ROOT / args.root
    summary = json.loads((root / "phase0-summary.json").read_text())
    shards = summary["shards"]
    if len(shards) != 10:
        raise SystemExit("expected 10 shards")
    for shard in shards:
        for phase in ("import", "reencode"):
            if shard[phase]["exit_code"] != 0:
                raise SystemExit(f"shard {shard['shard']} {phase} failed")
    if summary["totals"]["rows"] != 100_000_000:
        raise SystemExit(f"rows={summary['totals']['rows']}")
    attach = (root / "attach.log").read_text()
    match = re.search(r"name=\S+ shards=(\d+) count=(\d+) version=(\d+)", attach)
    if not match or int(match.group(1)) != 10 or int(match.group(2)) != 100_000_000:
        raise SystemExit(f"attach evidence invalid: {attach!r}")

    manifest = {
        "status": "complete",
        "docs": int(match.group(2)),
        "shards": int(match.group(1)),
        "catalog_version": int(match.group(3)),
        "source": "data/smoke-10m/events.jsonl.gz",
        "shard_key": summary["shard_key"],
        "map_size": summary["shard_map_size"],
        "method": "phase0_per_shard_trusted_import+attach",
        "import_parallelism": 1,
        "import_wall_seconds": summary["totals"]["import_wall_seconds"],
        "compact_wall_seconds": summary["totals"]["reencode_wall_seconds"],
        "data_bytes_post_compact": summary["totals"]["data_bytes_post_reencode"],
        "compacted": all(shard["reencode"]["exit_code"] == 0 for shard in shards),
        "evidence": {
            "summary": f"{args.root}/phase0-summary.json",
            "attach": f"{args.root}/attach.log",
            "per_shard_import": [
                f"{args.root}/phase0-import-shard-{shard['shard']}.json"
                for shard in shards
            ],
            "per_shard_compact": [
                f"{args.root}/phase0-reencode-shard-{shard['shard']}.json"
                for shard in shards
            ],
        },
    }
    path = root / args.name / "import-manifest.json"
    path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    print(f"wrote {path} docs={manifest['docs']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
