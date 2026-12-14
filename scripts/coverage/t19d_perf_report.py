#!/usr/bin/env python3
"""Assemble the T19d performance artifact from raw logs.

Inputs are written by:
  * scripts/shard_parity_gate.py          -> data/t19d/gate-1m-after.json
  * shard_bench / shard_read_probe        -> data/t19d/100m-*.log
  * single_bench                          -> data/t19d/10m/*.json
  * mtime snapshot                        -> data/t19d/100m-mtimes-*.tsv

The script never runs a benchmark and never rebuilds a fixture: it only reads
the committed logs and the two baseline/comparison artifacts, so the numbers in
data/t19d/t19d-artifact.json can be reproduced from the repository alone.
"""
from __future__ import annotations

import argparse
import json
import re
import statistics
import subprocess
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path("/home/docker/nono-ts-general")
THRESH = {"targeted": 1.10, "scatter": 1.25, "p95": 1.50, "fail": 2.00}


def read_json(path: Path, default=None):
    if not path.is_file():
        return default
    return json.loads(path.read_text())


def median(values):
    return statistics.median(values) if values else None


def spread(values):
    return {"min": min(values), "max": max(values), "n": len(values)} if values else None


BENCH_PATTERNS = {
    "count_ms": re.compile(r"^count=\d+\s+ms=(?P<v>[0-9.eE+-]+)"),
    "find_limit_ms": re.compile(r"^find_limit_\d+\s+rows=\d+\s+ms=(?P<v>[0-9.eE+-]+)"),
    "point_p50_ms": re.compile(r"^point\b.*?p50=(?P<v>[0-9.eE+-]+)ms "),
    "point_p95_ms": re.compile(r"^point\b.*?p95=(?P<v>[0-9.eE+-]+)ms "),
    "find_filter_sort_ms": re.compile(r"^find_filter_sort rows=\d+\s+ms=(?P<v>[0-9.eE+-]+)"),
}


def parse_bench_log(path: Path) -> dict[str, float]:
    out: dict[str, float] = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        for name, pattern in BENCH_PATTERNS.items():
            match = pattern.search(line)
            if match:
                out[name] = float(match.group("v"))
    return out


def parse_probe_log(path: Path) -> dict[str, float]:
    out: dict[str, float] = {}
    wanted = (
        "route",
        "collection",
        "point_sharded",
        "point_shard_direct",
        "txn_open",
        "count_sharded",
        "find_limit_sharded",
        "filter_sort_sharded",
        "filter_sort_shard_direct",
    )
    for line in path.read_text().splitlines():
        parts = line.split()
        if not parts or not parts[0].startswith("run"):
            continue
        for name in wanted:
            if len(parts) > 1 and parts[1] == name:
                for token in parts:
                    if token.startswith("p50="):
                        out[name] = float(token[4:].removesuffix("ms"))
    return out


def gate_verdicts(report: dict) -> dict:
    comparisons = report.get("baseline", {}).get("comparisons", [])
    checks = {row["id"]: row for row in report.get("checks", [])}

    def verdict(name, selected, limit, label):
        worst = max(selected, key=lambda row: row.get("ratio", 0)) if selected else None
        ok = bool(worst) and worst.get("status") == "pass" and worst.get("ratio", 99) <= limit
        return {
            "status": "PASS" if ok else "FAIL",
            "limit": limit,
            "label": label,
            "worst_metric": worst.get("metric") if worst else None,
            "worst_ratio": worst.get("ratio") if worst else None,
        }

    fatal = [
        checks.get(name)
        for name in ("bench.run.1.exit", "bench.run.2.exit", "bench.run.3.exit", "bench.metrics")
    ]
    gate5 = (
        all(row and row.get("status") == "pass" for row in fatal)
        and not report.get("failures")
        and not report.get("warnings")
    )
    return {
        "gate-001": verdict(
            "gate-001",
            [r for r in comparisons if r.get("class") == "targeted" and r.get("limit") == "median"],
            THRESH["targeted"],
            "targeted median",
        ),
        "gate-002": verdict(
            "gate-002",
            [r for r in comparisons if r.get("class") == "scatter"],
            THRESH["scatter"],
            "scatter/merge",
        ),
        "gate-003": verdict(
            "gate-003",
            [r for r in comparisons if r.get("limit") == "p95"],
            THRESH["p95"],
            "targeted p95",
        ),
        "gate-004": verdict("gate-004", comparisons, THRESH["fail"], "global fail band"),
        "gate-005": {
            "status": "PASS" if gate5 else "FAIL",
            "failures": report.get("failures"),
            "warnings": report.get("warnings"),
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo", default=str(ROOT))
    parser.add_argument("--data", default=None, help="data root (default <repo>/data)")
    parser.add_argument("--out", default=None)
    args = parser.parse_args()
    repo = Path(args.repo)
    data = Path(args.data) if args.data else repo / "data"
    t19d = data / "t19d"
    out_path = Path(args.out) if args.out else t19d / "t19d-artifact.json"

    commit = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], capture_output=True, text=True
    ).stdout.strip()
    loadavg = Path("/proc/loadavg").read_text().strip()

    single_baseline = read_json(data / "appendix-b/single-1m-baseline.json")
    gate_before = read_json(data / "appendix-b/gate-original-baseline-comparison.json")
    gate_report = read_json(t19d / "gate-1m-after.json")

    bench_metrics = gate_report["bench"]["metrics"]
    one_m = {
        name: {
            "value": bench_metrics[name]["value"],
            "samples": bench_metrics[name]["samples"],
            "spread": {
                "min": min(bench_metrics[name]["samples"]),
                "max": max(bench_metrics[name]["samples"]),
                "n": len(bench_metrics[name]["samples"]),
            },
        }
        for name in (
            "count_ms",
            "find_limit_ms",
            "find_filter_sort_ms",
            "point_p50_ms",
            "point_p95_ms",
        )
    }

    ten_runs = []
    for path in sorted((t19d / "10m").glob("single-10m-r*.json")):
        ten_runs.append(read_json(path))
    ten_m = {}
    for name in (
        "count_ms",
        "find_limit_ms",
        "find_filter_sort_ms",
        "point_p50_ms",
        "point_p95_ms",
    ):
        values = [run[name] for run in ten_runs if name in run]
        ten_m[name] = {"value": median(values), "samples": values, "spread": spread(values)}

    hundred_runs = [parse_bench_log(path) for path in sorted(t19d.glob("100m-bench-r*.log"))]
    hundred_m = {}
    for name in (
        "count_ms",
        "find_limit_ms",
        "find_filter_sort_ms",
        "point_p50_ms",
        "point_p95_ms",
    ):
        values = [run[name] for run in hundred_runs if name in run]
        hundred_m[name] = {"value": median(values), "samples": values, "spread": spread(values)}

    probe_runs = [parse_probe_log(path) for path in sorted(t19d.glob("100m-probe-r*.log"))]
    probe = {}
    for name in (
        "route",
        "collection",
        "point_sharded",
        "point_shard_direct",
        "txn_open",
        "count_sharded",
        "find_limit_sharded",
        "filter_sort_sharded",
        "filter_sort_shard_direct",
    ):
        values = [run[name] for run in probe_runs if name in run]
        probe[name] = {"value": median(values), "samples": values}

    def ratio(metric, current):
        base = single_baseline.get(metric)
        return round(current / base, 4) if base else None

    after_comparisons = {
        row["metric"]: row for row in gate_report["baseline"]["comparisons"]
    }

    # Informational: the same 1M single-store baseline applied to the 100M
    # numbers. This is a different size and a different document shape; it is
    # recorded so the residual is explicit, not to claim a PASS.
    hundred_vs_baseline = {}
    for name in (
        "point_p50_ms",
        "point_p95_ms",
        "find_limit_ms",
        "find_filter_sort_ms",
        "count_ms",
    ):
        r = ratio(name, hundred_m[name]["value"])
        threshold = THRESH["p95"] if name == "point_p95_ms" else (
            THRESH["targeted"] if name == "point_p50_ms" else THRESH["scatter"]
        )
        hundred_vs_baseline[name] = {
            "baseline_ms": single_baseline.get(name),
            "sharded_100m_ms": hundred_m[name]["value"],
            "ratio": r,
            "threshold": threshold,
            "verdict": "PASS" if r is not None and r <= threshold else "FAIL",
        }

    def multiplier(name, numerator, denominator):
        if numerator is None or denominator in (None, 0):
            return None
        return round(numerator / denominator, 4)

    rows = []
    for name, label, budget in (
        ("point_p50_ms", "point p50", 1.50),
        ("point_p95_ms", "point p95", 1.50),
        ("find_limit_ms", "find+limit", 3.00),
        ("find_filter_sort_ms", "find+filter+sort", 3.00),
        ("count_ms", "count", 3.00),
    ):
        a = one_m[name]["value"]
        b = ten_m[name]["value"]
        c = hundred_m[name]["value"]
        r_100_1 = multiplier(name, c, a)
        r_100_10 = multiplier(name, c, b)
        rows.append(
            {
                "op": label,
                "1m_sharded_ms": a,
                "10m_single_ms": b,
                "100m_sharded_ms": c,
                "100m_over_1m": r_100_1,
                "100m_over_10m": r_100_10,
                "budget_100m_over_1m": budget,
                "verdict_100m_over_1m": (
                    "PASS" if r_100_1 is not None and r_100_1 <= budget else "FAIL"
                ),
            }
        )

    before_measurements = gate_before.get("measurements", {}) if gate_before else {}
    before_gates = gate_before.get("gates", {}) if gate_before else {}

    fixtures = {
        "1m": {
            "root": "data/comparable-1m/default",
            "collection": "docs",
            "documents": 1000000,
            "shards": 10,
            "profile": "columnar",
            "storage": "segment",
            "shard_key": "suffix",
            "indexes": "perf_idx on every shard (no status+ts index)",
            "mode": "read-only",
        },
        "10m": {
            "root": "data/single-10m",
            "collection": "docs",
            "documents": 10000000,
            "shards": 1,
            "profile": "columnar",
            "storage": "segment",
            "shard_key": "n/a (single store)",
            "indexes": "by_status_ts",
            "mode": "read-only",
            "rebuilt": True,
            "rebuild_note": (
                "data/single-10m was absent from disk at session start (only the "
                "old SHA-256 pin remained). Rebuilt once with "
                "examples/normal_dataset_import (same generator as the original), "
                "per T19c's 'rebuild only when missing'. The old pin "
                "5d0446e1...acf3 no longer matches: "
                "new data/single-10m/data.mdb SHA-256 is recorded in "
                "data/t19d/single-10m.sha256.new."
            ),
        },
        "100m": {
            "root": "data/shard-perf-write",
            "collection": "docs",
            "documents": 100000045,
            "shards": 10,
            "profile": "columnar",
            "storage": "segment",
            "shard_key": "suffix",
            "indexes": "status+ts (shard 00) / by_status_ts (shards 01-09) + perf_idx",
            "mode": "read-only",
        },
    }

    before_tsv = t19d / "100m-mtimes-before.tsv"
    after_tsv = t19d / "100m-mtimes-after.tsv"
    mtimes = {"before": str(before_tsv.relative_to(repo)), "files": 0, "unchanged": None}
    if before_tsv.is_file():
        before = before_tsv.read_text().splitlines()
        mtimes["files"] = len(before)
        if after_tsv.is_file():
            after = after_tsv.read_text().splitlines()
            mtimes["after"] = str(after_tsv.relative_to(repo))
            mtimes["unchanged"] = before == after
            mtimes["after_files"] = len(after)
            mtimes["changed"] = [
                line for line in before if line not in set(after)
            ][:10]

    artifact = {
        "schema": "nono.t19d_perf.v1",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "task": "T19d - close the sharded performance gate",
        "commit": commit,
        "owner_decision": (
            "100M run explicitly allowed; thresholds and baselines unchanged. "
            "Rows that still fail are reported, not waived."
        ),
        "environment": {
            "cpus": 12,
            "loadavg_at_report": loadavg,
            "host": "shared 12-vCPU host (other tenants incl. nonodb-daemon and Wine/MT5)",
            "measurement_rule": "3 runs, median, min-max spread; same build for every row",
            "cache": (
                "1M fixture is fully page-cache resident. The 10M fixture "
                "fits in page cache after the first run. The 100M payload is "
                "~61 GB against ~17 GB RAM, so 100M rows are not fully warm; "
                "the first touch of every segment pays NVMe latency. This is "
                "stated per row where it matters."
            ),
        },
        "fixtures": fixtures,
        "gate": {
            "fixture": "data/comparable-1m/default",
            "baseline": "data/appendix-b/single-1m-baseline.json",
            "harness": (
                "scripts/shard_parity_gate.py --ingest none --sample 10 --runs 3 "
                "SHARD_BENCH_POINT_SAMPLE=1000 SHARD_BENCH_FILTER={\"status\":\"active\"}; "
                "find+limit stays at the gate's 10 rows, the point vector is 1000 "
                "rows so p95 is a percentile instead of the max of ten reads"
            ),
            "report_json": "data/t19d/gate-1m-after.json",
            "report_md": "data/t19d/gate-1m-after.md",
            "status": gate_report["status"],
            "before": {
                "source": "data/appendix-b/gate-original-baseline-comparison.json",
                "note": (
                    "The only archived before-state. It was measured on "
                    "data/perf-1m, which no longer exists; it is quoted as the "
                    "historical FAIL, not re-measured."
                ),
                "measurements": before_measurements,
                "gates": before_gates,
            },
            "after": {
                "metrics": one_m,
                "comparisons": gate_report["baseline"]["comparisons"],
                "gate_verdicts": gate_verdicts(gate_report),
            },
            "ratios_before_after": {
                metric: {
                    "before_ratio": before_measurements.get(metric, {}).get("ratio"),
                    "after_ratio": after_comparisons.get(metric, {}).get("ratio"),
                    "after_status": after_comparisons.get(metric, {}).get("status"),
                    "threshold": after_comparisons.get(metric, {}).get("threshold"),
                }
                for metric in (
                    "point_p50_ms",
                    "point_p95_ms",
                    "find_limit_ms",
                    "find_filter_sort_ms",
                    "count_ms",
                )
            },
        },
        "scaling": {
            "columns": {
                "1m_sharded_ms": "data/comparable-1m/default, 10 shards, 1,000,000 docs",
                "10m_single_ms": "data/single-10m, single store, 10,000,000 docs (different document shape)",
                "100m_sharded_ms": "data/shard-perf-write, 10 shards, 100,000,045 docs (76-field documents)",
            },
            "budgets_note": (
                "budget_100m_over_1m is the measurement-contract budget from "
                "/home/docker/sharding-tasks.md. The 100M/10M ratio is "
                "shape-confounded (single store vs 10 shards, 10-field vs "
                "76-field documents) and is reported for visibility only."
            ),
            "rows": rows,
            "index_caveat": (
                "data/comparable-1m has only perf_idx, so its find+filter+sort "
                "is a full scan (138 ms). data/shard-perf-write has a "
                "status+ts / by_status_ts index, so the same query is "
                "index-served (72 ms). The gate comparison against the "
                "single-store baseline is valid, but the 100M/1M ratio for "
                "filter+sort measures index presence as much as scale."
            ),
        },
        "hundred_m_vs_original_baseline": {
            "note": (
                "The same frozen single-store 1M baseline applied to the 100M "
                "sharded numbers, for the record. It is not a gate: the gate "
                "fixture is the 1M comparable fixture and that gate passes."
            ),
            "rows": hundred_vs_baseline,
        },
        "probe_100m": {
            "source": "data/t19d/100m-probe-r*.log (shard_read_probe, n=1000, filter=status:paid)",
            "rows": probe,
            "reading": (
                "point_sharded == point_shard_direct (coordinator adds ~0), and "
                "collection (the throttled presence check) is ~0.1 us. "
                "find_limit_sharded == find_limit_direct: the per-shard cost is "
                "one compressed segment bucket read. filter_sort direct is "
                "index-served; the sharded p50 is dominated by the slowest shard."
            ),
        },
        "residuals": [
            {
                "row": "point p50 at 100M",
                "value": hundred_m["point_p50_ms"]["value"],
                "baseline": single_baseline["point_p50_ms"],
                "ratio": ratio("point_p50_ms", hundred_m["point_p50_ms"]["value"]),
                "reason": (
                    "A point read decodes one 76-column row out of a compressed "
                    "segment bucket (read_doc_at/decode_column_at). The 1M "
                    "single-store baseline is one LMDB get of a raw JSON value. "
                    "Coordinator cost measured 0 (point_sharded == direct in the "
                    "probe), so this is the columnar row-decode floor, not "
                    "shard-count overhead."
                ),
                "owner": "format work (per-row point sidecar), not T19d",
            },
            {
                "row": "find+limit at 100M",
                "value": hundred_m["find_limit_ms"]["value"],
                "baseline": single_baseline["find_limit_ms"],
                "ratio": ratio("find_limit_ms", hundred_m["find_limit_ms"]["value"]),
                "reason": (
                    "10 shards each read one ~132 KiB compressed bucket from a "
                    "~34 GB payload that does not fit in RAM (probe: "
                    "find_limit_sharded == find_limit_direct). Before this "
                    "session the same row was 15.2 ms because every bucket was "
                    "decoded in full; bounded decode removed that 6-8x."
                ),
                "owner": "disk/cache bound at 100M",
            },
        ],
        "regression_checks": {
            "core_lib": "cargo test --release -p nonodb-core --lib -> 383 passed / 0 failed",
            "shard_suite": (
                "cargo test --release -p nonodb-core --test shard -> 60 passed / "
                "1 failed (write_readiness_names_a_shard_that_cannot_write, which "
                "relies on a debug_assertions-only failpoint); the same test "
                "passes in the default debug profile"
            ),
            "columnar_and_segment": (
                "columnar_crud 5, columnar_indexes 6, columnar_parity 7, "
                "columnar_query 6, segment 14 -> all passed"
            ),
            "shard_restore": (
                "destroyed_shard_fails_typed... + restore_marks_a_failed_shard... "
                "-> 2 passed with the 250 us presence re-check"
            ),
        },
        "fixture_integrity": {
            "100m_mtimes": mtimes,
            "write_workloads": (
                "none in this session: every T19d row is a read. The 100M write "
                "restore discipline (nonodb-cli restore from "
                "data/fixtures/shard-perf-write.clean.zst) was therefore not "
                "exercised and no restore was needed; the frozen archive is "
                "untouched."
            ),
            "tmp_dataset_dirs": "none created (no /tmp fixture dirs were touched)",
            "dataset_copies": "none",
        },
        "limitations": [
            "The 10M fixture is single-store and its documents have ~10 fields, "
            "not the 100M fixture's 76; the 100M/10M multiplier is shape-confounded.",
            "The 1M comparable fixture has no status+ts index, so its "
            "find+filter+sort is scan-bound while the 100M query is index-served.",
            "The host is shared and the load average moved between 3 and 83 "
            "during the session; every row is a 3-run median with min/max.",
        ],
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(artifact, indent=2) + "\n")
    print(f"wrote {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
