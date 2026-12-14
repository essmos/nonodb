#!/usr/bin/env python3
"""T1 metadata measurement: restore the frozen archive, then benchmark 3x."""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import statistics
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CLI = ROOT / "target/release/nonodb-cli"
if not CLI.is_file():
    CLI = ROOT / "target/debug/nonodb-cli"
BENCH = ROOT / "target/debug/examples/shard_bench"
LINE = re.compile(r"metadata op=(?P<op>\S+) ms=(?P<ms>[0-9.]+) ok=(?P<ok>\S+)(?: value=(?P<value>.*))?")


def run(cmd: list[str], log: Path, env: dict[str, str] | None = None) -> None:
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("wb") as out:
        subprocess.run(cmd, cwd=ROOT, stdout=out, stderr=subprocess.STDOUT, env=env, check=True)


def bench(
    archive: Path,
    collection: str,
    work: Path,
    label: str,
    runs: int,
    subdir: str = "",
) -> dict[str, list[float]]:
    values: dict[str, list[float]] = {}
    for index in range(1, runs + 1):
        shutil.rmtree(work, ignore_errors=True)
        run([str(CLI), "restore", str(archive), str(work), "--db", collection],
            ROOT / "data/t1" / f"restore-{label}-r{index}.log")
        log = ROOT / "data/t1" / f"meta-{label}-r{index}.log"
        env = os.environ.copy()
        env["SHARD_BENCH_METADATA"] = "1"
        bench_root = work / subdir if subdir else work
        run([str(BENCH), str(bench_root), collection], log, env)
        for line in log.read_text().splitlines():
            match = LINE.search(line)
            if match:
                values.setdefault(match.group("op"), []).append(float(match.group("ms")))
    return values


def read_logs(paths: list[Path]) -> dict[str, list[float]]:
    values: dict[str, list[float]] = {}
    for path in paths:
        for line in path.read_text().splitlines():
            match = LINE.search(line)
            if match:
                values.setdefault(match.group("op"), []).append(float(match.group("ms")))
    return values


def median(values: list[float]) -> float:
    return statistics.median(values)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--archive-1m", type=Path, required=True)
    parser.add_argument("--archive-100m", type=Path, required=True)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--reuse-1m-logs", action="store_true")
    parser.add_argument("--reuse-100m-logs", action="store_true")
    parser.add_argument("--subdir-1m", default="default")
    parser.add_argument("--out", type=Path, default=ROOT / "data/t1/measurement.json")
    args = parser.parse_args()
    if args.reuse_1m_logs:
        one = read_logs(
            [ROOT / "data/t1" / f"meta-1m-r{index}.log" for index in range(1, args.runs + 1)]
        )
    else:
        one = bench(
            args.archive_1m,
            "sharded",
            ROOT / "data/t1/run-1m",
            "1m",
            args.runs,
            subdir=args.subdir_1m,
        )
    if args.reuse_100m_logs:
        hundred = read_logs(
            [ROOT / "data/t1" / f"meta-100m-r{index}.log" for index in range(1, args.runs + 1)]
        )
    else:
        hundred = bench(args.archive_100m, "docs", ROOT / "data/t1/run-100m", "100m", args.runs)
    rows = []
    for op in one:
        if op not in hundred:
            continue
        a = median(one[op])
        b = median(hundred[op])
        # Timer resolution is 1 microsecond; a zero median means "below the
        # clock", so use that floor for the ratio instead of emitting infinity.
        ratio = b / max(a, 0.001)
        budget = 3.0
        rows.append({
            "op": op,
            "1m_ms": a,
            "100m_ms": b,
            "ratio": ratio,
            "budget": budget,
            "verdict": "PASS" if ratio <= budget else "FAIL",
        })
    payload = {
        "fixtures": {
            "1m": str(args.archive_1m),
            "100m": str(args.archive_100m),
            "restored_with": "nonodb-cli restore (frozen NOARCH01 archive)",
        },
        "runs": args.runs,
        "rows": rows,
        "raw": {"1m": one, "100m": hundred},
    }
    args.out.write_text(json.dumps(payload, indent=2) + "\n")
    for row in rows:
        print(f"{row['op']:<28} {row['1m_ms']:>10.3f} {row['100m_ms']:>12.3f} {row['ratio']:>10.3f} {row['verdict']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
