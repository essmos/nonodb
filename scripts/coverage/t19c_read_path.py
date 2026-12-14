#!/usr/bin/env python3
"""Aggregate T19c/T19d read-path probe + bench logs into one artifact.

Reads `<dir>/probe-{before,after}-r*.log` and
`<dir>/bench-comparable-{before,after}-n{10,1000}-r*.log` and writes
`<dir>/read-path-artifact.json` with per-metric medians across runs.

The logs are produced by `nonodb-core/examples/shard_read_probe` and
`nonodb-core/examples/shard_bench` against `data/comparable-1m/default`
(10 shards, segment storage, 1 000 000 docs; see `docs/sharded-benchmark-fixture.md`).
Nothing here rebuilds a fixture and nothing here redefines a gate threshold.
"""
from __future__ import annotations

import json
import re
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

PROBE_ROW = re.compile(
    r"run(?P<run>\d+) (?P<name>[a-z_]+) p50=(?P<p50>[0-9.]+)ms p95=(?P<p95>[0-9.]+)ms "
    r"p99=(?P<p99>[0-9.]+)ms mean=(?P<mean>[0-9.]+)ms"
)
PROBE_RESIDUAL = re.compile(r"run(?P<run>\d+) residual .*")
BENCH_COUNT = re.compile(r"^count=(?P<rows>\d+) ms=(?P<ms>[0-9.]+)$", re.M)
BENCH_FIND = re.compile(r"^find_limit_(?P<n>\d+) rows=(?P<rows>\d+) ms=(?P<ms>[0-9.]+)", re.M)
BENCH_POINT = re.compile(
    r"^point p50=(?P<p50>[0-9.]+)ms p95=(?P<p95>[0-9.]+)ms p99=(?P<p99>[0-9.]+)ms n=(?P<n>\d+)$",
    re.M,
)
BENCH_LOOKUP = re.compile(
    r"^lookup p50=(?P<p50>[0-9.]+)ms p95=(?P<p95>[0-9.]+)ms p99=(?P<p99>[0-9.]+)ms n=(?P<n>\d+)$",
    re.M,
)
BENCH_FILTER_SORT = re.compile(
    r"^find_filter_sort rows=(?P<rows>\d+) ms=(?P<ms>[0-9.]+)$", re.M
)
BENCH_STATS = re.compile(
    r"^stats shards=(?P<shards>\d+) rows=(?P<rows>\d+) buckets=(?P<buckets>\d+) "
    r"data_bytes=(?P<data_bytes>\d+) id_bytes=(?P<id_bytes>\d+) .*sealed_bytes=(?P<sealed>\d+)$",
    re.M,
)


def median(values: list[float]) -> float:
    return round(statistics.median(values), 6)


def probe_rows(paths: list[Path]) -> dict[str, dict[str, float]]:
    per_run: list[dict[str, dict[str, float]]] = []
    for path in paths:
        rows: dict[str, dict[str, float]] = {}
        for match in PROBE_ROW.finditer(path.read_text()):
            rows[match["name"]] = {
                key: float(match[key]) for key in ("p50", "p95", "p99", "mean")
            }
        per_run.append(rows)
    names = sorted({name for rows in per_run for name in rows})
    out: dict[str, dict[str, float]] = {}
    for name in names:
        out[name] = {
            key: median([rows[name][key] for rows in per_run if name in rows])
            for key in ("p50", "p95", "p99", "mean")
        }
    return out


def bench_rows(paths: list[Path]) -> dict[str, dict[str, float]]:
    out: dict[str, dict[str, float]] = {}
    for pattern, label in ((BENCH_COUNT, "count"), (BENCH_FIND, "find_limit")):
        values = []
        for path in paths:
            match = pattern.search(path.read_text())
            if match:
                values.append(float(match["ms"]))
        if values:
            out[f"{label}_ms"] = {"p50": median(values), "runs": len(values)}
    for pattern, label in ((BENCH_POINT, "point"), (BENCH_LOOKUP, "lookup")):
        values: dict[str, list[float]] = {"p50": [], "p95": [], "p99": []}
        n = 0
        for path in paths:
            match = pattern.search(path.read_text())
            if match:
                n = int(match["n"])
                for key in values:
                    values[key].append(float(match[key]))
        if values["p50"]:
            out[label] = {key: median(value) for key, value in values.items()} | {
                "n": n
            }
    values = []
    for path in paths:
        match = BENCH_FILTER_SORT.search(path.read_text())
        if match:
            values.append(float(match["ms"]))
    if values:
        out["find_filter_sort_ms"] = {"p50": median(values), "runs": len(values)}
    return out


def main() -> int:
    directory = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "data" / "t19c-read"
    if not directory.is_absolute():
        directory = ROOT / directory
    probe_before = sorted(directory.glob("probe-before-r*.log"))
    probe_after = sorted(directory.glob("probe-after-r*.log"))
    if not probe_before or not probe_after:
        print(f"missing probe logs under {directory}", file=sys.stderr)
        return 1
    bench = {}
    for phase in ("before", "after"):
        for sample in (10, 1000):
            paths = sorted(directory.glob(f"bench-comparable-{phase}-n{sample}-r*.log"))
            if paths:
                bench[f"{phase}_n{sample}"] = bench_rows(paths)
    stats_match = BENCH_STATS.search(
        sorted(directory.glob("bench-comparable-after-n1000-r1.log"))[0].read_text()
    )

    artifact = {
        "schema": "nono.t19c_read_path_artifact.v1",
        "task": "T19c/T19d read-path probe and one safe coordinator fix",
        "fixture": {
            "root": "data/comparable-1m/default",
            "collection": "docs",
            "shards": int(stats_match["shards"]) if stats_match else None,
            "rows": int(stats_match["rows"]) if stats_match else None,
            "buckets": int(stats_match["buckets"]) if stats_match else None,
            "data_bytes": int(stats_match["data_bytes"]) if stats_match else None,
            "id_bytes": int(stats_match["id_bytes"]) if stats_match else None,
            "sealed_bytes": int(stats_match["sealed"]) if stats_match else None,
            "built_once_by": "scripts/coverage/build_comparable.py (T19f)",
            "rebuilt_this_session": False,
            "read_only": True,
        },
        "probe": {
            "before": probe_rows(probe_before),
            "after": probe_rows(probe_after),
            "runs": len(probe_before),
            "command": (
                "shard_read_probe data/comparable-1m/default docs 1000 "
                "PROBE_RUNS=1 (three separate processes per phase)"
            ),
        },
        "bench": bench,
        "logs": {
            "probe_before": [path.name for path in probe_before],
            "probe_after": [path.name for path in probe_after],
        },
        "not_run": [
            "100M: any row on data/shard-perf-write (forbidden in this task)",
            "gate-001..004 re-measurement on the gate fixture data/perf-1m: the fixture no longer exists",
        ],
    }
    (directory / "read-path-artifact.json").write_text(json.dumps(artifact, indent=2) + "\n")
    print(json.dumps(artifact["probe"]["after"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
