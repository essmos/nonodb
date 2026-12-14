#!/usr/bin/env python3
"""Phase 0 shard benchmark: independent 10M columnar shards.

Each shard imports the same source with a distinct ``IMPORT_ID_SUFFIX`` so the
logical 100M key space is unique while every shard remains a normal 10M
columnar collection. Imports run in a bounded process pool; full compaction is
serialized because each compact can use several GB of RSS.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MEASURE = ROOT / "scripts" / "measure_run.py"
IMPORT = ROOT / "target" / "release" / "examples" / "import_jsonl"
COMPACT = ROOT / "target" / "release" / "examples" / "columnar_compact_collection"


def run_measured(label: str, out: Path, args: list[str], env: dict[str, str]) -> dict:
    out.parent.mkdir(parents=True, exist_ok=True)
    command = [
        sys.executable,
        str(MEASURE),
        "--label",
        label,
        "--json-out",
        str(out),
        "--",
        *args,
    ]
    started = time.time()
    completed = subprocess.run(command, env=env, cwd=ROOT)
    elapsed = time.time() - started
    result = {
        "label": label,
        "exit_code": completed.returncode,
        "runner_wall_seconds": round(elapsed, 3),
    }
    if out.exists():
        try:
            payload = json.loads(out.read_text())
            result.update(
                {
                    "wall_seconds": payload.get("wall_seconds"),
                    "cpu_percent": payload.get("cpu_percent"),
                    "peak_rss_mb": payload.get("peak_rss_mb"),
                    "exit_code": payload.get("exit_code", completed.returncode),
                }
            )
        except json.JSONDecodeError:
            result["json_error"] = True
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", default="data/smoke-10m/events.jsonl.gz")
    parser.add_argument("--root", default="data/shard-phase0")
    parser.add_argument("--shards", type=int, default=10)
    parser.add_argument("--parallel", type=int, default=2)
    parser.add_argument("--batch", type=int, default=10_000)
    parser.add_argument("--map-size", default="34359738368")
    parser.add_argument("--compact", action="store_true")
    parser.add_argument("--trusted", action="store_true")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    source = (ROOT / args.source).resolve()
    root = (ROOT / args.root).resolve()
    if not source.exists():
        print(f"missing source: {source}", file=sys.stderr)
        return 2
    if root.exists() and args.force:
        import shutil

        shutil.rmtree(root)
    root.mkdir(parents=True, exist_ok=True)

    base_env = os.environ.copy()
    base_env.update(
        {
            "TARGET_PROFILE": "columnar",
            "NONODB_MAP_SIZE": args.map_size,
            "NONODB_COLUMNAR_COMPACT_BATCH": "1",
            "IMPORT_COPIES": "1",
            "NONODB_MEMORY_WATCHDOG_MS": "250",
        }
    )
    if args.trusted:
        base_env["NONODB_COLUMNAR_TRUSTED"] = "1"

    results: list[dict] = []
    started = time.time()
    print(f"phase0 import: shards={args.shards} parallel={args.parallel} source={source}")

    def import_shard(shard: int) -> dict:
        shard_root = root / f"shard-{shard:02d}"
        shard_root.mkdir(parents=True, exist_ok=True)
        label = f"phase0-import-shard-{shard:02d}"
        env = base_env.copy()
        env["IMPORT_ID_SUFFIX"] = f"-s{shard:02d}"
        return run_measured(
            label,
            root / f"{label}.json",
            [
                str(IMPORT),
                str(shard_root),
                "docs",
                str(source),
                str(args.batch),
            ],
            env,
        )

    with ThreadPoolExecutor(max_workers=max(1, args.parallel)) as pool:
        futures = {pool.submit(import_shard, shard): shard for shard in range(args.shards)}
        for future in as_completed(futures):
            shard = futures[future]
            result = future.result()
            results.append(result)
            print(
                f"shard {shard:02d}: exit={result.get('exit_code')} "
                f"wall={result.get('wall_seconds')}s "
                f"rss={result.get('peak_rss_mb')}MB"
            )

    imports_wall = round(time.time() - started, 3)

    if args.compact:
        print("phase0 compact: serialized")
        for shard in range(args.shards):
            shard_root = root / f"shard-{shard:02d}"
            label = f"phase0-compact-shard-{shard:02d}"
            env = base_env.copy()
            env["MODE"] = "full"
            result = run_measured(
                label,
                root / f"{label}.json",
                [str(COMPACT), str(shard_root), "docs"],
                env,
            )
            results.append(result)
            print(
                f"compact {shard:02d}: exit={result.get('exit_code')} "
                f"wall={result.get('wall_seconds')}s "
                f"rss={result.get('peak_rss_mb')}MB"
            )

    summary = {
        "source": str(source),
        "root": str(root),
        "shards": args.shards,
        "parallel": args.parallel,
        "import_wall_seconds": imports_wall,
        "results": results,
    }
    summary_path = root / "phase0-summary.json"
    summary_path.write_text(json.dumps(summary, indent=2) + "\n")
    print(f"summary: {summary_path}")
    failures = [item for item in results if item.get("exit_code") != 0]
    if failures:
        print(f"failures: {len(failures)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
