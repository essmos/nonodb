#!/usr/bin/env python3
"""Run a command and report wall time, CPU time and peak RSS.

GNU /usr/bin/time is not installed on this host, so read the child's /proc
counters while it runs and use getrusage(RUSAGE_CHILDREN) for the final totals.
"""

from __future__ import annotations

import argparse
import json
import os
import resource
import subprocess
import sys
import time
from pathlib import Path


def read_rss_kb(pid: int) -> int:
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as handle:
            for line in handle:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except (FileNotFoundError, ProcessLookupError, ValueError):
        pass
    return 0


def read_cpu_seconds(pid: int) -> float:
    try:
        with open(f"/proc/{pid}/stat", "r", encoding="utf-8") as handle:
            fields = handle.read().split()
        ticks = int(fields[13]) + int(fields[14])
        return ticks / os.sysconf("SC_CLK_TCK")
    except (FileNotFoundError, ProcessLookupError, ValueError, IndexError):
        return 0.0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", required=True)
    parser.add_argument("--json-out", required=True)
    parser.add_argument("--interval", type=float, default=0.25)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command
    if command and command[0] == "--":
        command = command[1:]
    if not command:
        parser.error("missing command")

    started = time.time()
    process = subprocess.Popen(command)
    peak_rss_kb = 0
    samples = 0
    cpu_samples: list[tuple[float, float]] = []
    while True:
        code = process.poll()
        rss = read_rss_kb(process.pid)
        cpu = read_cpu_seconds(process.pid)
        if rss > peak_rss_kb:
            peak_rss_kb = rss
        cpu_samples.append((time.time() - started, cpu))
        samples += 1
        if code is not None:
            break
        time.sleep(args.interval)
    wall = time.time() - started
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu_total = usage.ru_utime + usage.ru_stime
    peak_rss_kb = max(peak_rss_kb, int(usage.ru_maxrss))
    result = {
        "label": args.label,
        "command": command,
        "exit_code": process.returncode,
        "wall_seconds": round(wall, 3),
        "cpu_user_seconds": round(usage.ru_utime, 3),
        "cpu_sys_seconds": round(usage.ru_stime, 3),
        "cpu_total_seconds": round(cpu_total, 3),
        "cpu_percent": round(cpu_total / wall * 100.0, 2) if wall > 0 else 0.0,
        "peak_rss_kb": peak_rss_kb,
        "peak_rss_mb": round(peak_rss_kb / 1024.0, 1),
        "samples": samples,
        "cpu_samples": [(round(t, 2), round(c, 3)) for t, c in cpu_samples[-120:]],
    }
    destination = Path(args.json_out)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: result[k] for k in result if k != "cpu_samples"}, indent=2))
    return process.returncode or 0


if __name__ == "__main__":
    raise SystemExit(main())
