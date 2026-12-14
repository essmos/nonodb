#!/usr/bin/env python3
"""Functional/performance gate for logical sharded columnar collections.

The gate never builds anything. It runs release example binaries that already
exist in ``target/release/examples`` and reads the JSON that
``scripts/shard_phase0.py`` / ``scripts/measure_run.py`` produced earlier.

Workflow:

1. ingest (optional): ``shard_import`` or ``shard_attach``,
2. benchmark: N runs of ``shard_bench``,
3. phase0: summarize import/reencode/compact wall times and RSS,
4. baseline: compare medians with a previous report or a flat JSON baseline,
5. report: write machine-readable JSON and a human-readable Markdown summary.

The script deliberately uses only the Python standard library.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import shlex
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BENCH = ROOT / "target" / "release" / "examples" / "shard_bench"
DEFAULT_IMPORT = ROOT / "target" / "release" / "examples" / "shard_import"
DEFAULT_ATTACH = ROOT / "target" / "release" / "examples" / "shard_attach"
DEFAULT_MEASURE = ROOT / "scripts" / "measure_run.py"
DEFAULT_WORK = ROOT / "target" / "shard-parity"
DEFAULT_PHASE0_SOURCE = "data/smoke-10m/events.jsonl.gz"

# Metrics that are compared against a baseline. "targeted" operations use one
# shard (point lookup by _id); "scatter" operations touch every shard.
BENCH_GATED: dict[str, str] = {
    "count_ms": "scatter",
    "point_p50_ms": "targeted",
    "point_p95_ms": "targeted",
    "find_limit_ms": "scatter",
    "find_filter_sort_ms": "scatter",
}
PHASE0_CATEGORIES = ("import", "reencode", "compact", "other")

STATS_RE = re.compile(
    r"^stats shards=(?P<shards>\d+) rows=(?P<rows>\d+) buckets=(?P<buckets>\d+) "
    r"data_bytes=(?P<data_bytes>\d+) id_bytes=(?P<id_bytes>\d+) "
    r"open_bytes=(?P<open_bytes>\d+) sealed_bytes=(?P<sealed_bytes>\d+)\s*$"
)
COUNT_RE = re.compile(r"^count=(?P<rows>\d+)\s+ms=(?P<ms>[0-9.eE+-]+)\s*$")
FIND_LIMIT_RE = re.compile(
    r"^find_limit_(?P<sample>\d+)\s+rows=(?P<rows>\d+)\s+ms=(?P<ms>[0-9.eE+-]+)"
)
POINT_RE = re.compile(
    r"^point p50=(?P<p50>[0-9.eE+-]+)ms p95=(?P<p95>[0-9.eE+-]+)ms"
    r"(?: p99=[0-9.eE+-]+ms)? n=(?P<n>\d+)\s*$"
)
FILTER_SORT_RE = re.compile(
    r"^find_filter_sort rows=(?P<rows>\d+)\s+ms=(?P<ms>[0-9.eE+-]+)\s*$"
)
IMPORT_DONE_RE = re.compile(
    r"done: written=(?P<written>\d+) skipped=(?P<skipped>\d+) "
    r"count=(?P<count>\d+) shards=(?P<shards>\d+) elapsed=(?P<elapsed>[0-9.eE+-]+)s"
)
ATTACH_DONE_RE = re.compile(
    r"attached: name=(?P<name>\S+) shards=(?P<shards>\d+) "
    r"count=(?P<count>\d+) version=(?P<version>\d+)"
)


class GateError(Exception):
    """A setup/execution error that prevents a meaningful gate result."""


def eprint(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def resolve_path(value: str | Path | None) -> Path | None:
    if value is None:
        return None
    path = Path(value)
    if not path.is_absolute():
        path = ROOT / path
    return path.resolve()


def display_path(path: Path | None) -> str:
    if path is None:
        return "(none)"
    try:
        return str(path.relative_to(ROOT))
    except ValueError:
        return str(path)


def command_text(command: Iterable[str]) -> str:
    return " ".join(shlex.quote(str(part)) for part in command)


def env_text(env: dict[str, str]) -> str:
    if not env:
        return "(inherited)"
    return " ".join(f"{key}={shlex.quote(value)}" for key, value in sorted(env.items()))


def as_number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


def median(values: list[float]) -> float | None:
    return statistics.median(values) if values else None


def rounded(value: float | None, digits: int = 6) -> float | None:
    return None if value is None else round(value, digits)


def atomic_write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(text, encoding="utf-8")
    temporary.replace(path)


def check_path(path: Path | None, *, executable: bool = False) -> tuple[bool, str]:
    if path is None:
        return False, "not configured"
    if not path.exists():
        return False, f"missing: {path}"
    if not path.is_file():
        return False, f"not a file: {path}"
    if executable and os.name != "nt" and not os.access(path, os.X_OK):
        return False, f"not executable: {path}"
    return True, str(path)


def add_check(
    checks: list[dict[str, Any]], check_id: str, status: str, detail: str
) -> None:
    checks.append({"id": check_id, "status": status, "detail": detail})


def parse_bench_output(output: str) -> dict[str, Any]:
    """Parse the stable stdout format of ``nonodb-core/examples/shard_bench.rs``."""
    parsed: dict[str, Any] = {"stats": None}
    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        match = STATS_RE.search(line)
        if match:
            parsed["stats"] = {key: int(value) for key, value in match.groupdict().items()}
            continue
        match = COUNT_RE.search(line)
        if match:
            parsed["count"] = {
                "rows": int(match.group("rows")),
                "ms": float(match.group("ms")),
            }
            continue
        match = FIND_LIMIT_RE.search(line)
        if match:
            parsed["find_limit"] = {
                "sample": int(match.group("sample")),
                "rows": int(match.group("rows")),
                "ms": float(match.group("ms")),
            }
            continue
        match = POINT_RE.search(line)
        if match:
            parsed["point"] = {
                "p50_ms": float(match.group("p50")),
                "p95_ms": float(match.group("p95")),
                "n": int(match.group("n")),
            }
            continue
        match = FILTER_SORT_RE.search(line)
        if match:
            parsed["find_filter_sort"] = {
                "rows": int(match.group("rows")),
                "ms": float(match.group("ms")),
            }

    missing: list[str] = []
    if parsed.get("stats") is None:
        missing.append("stats")
    if "count" not in parsed:
        missing.append("count")
    if "find_limit" not in parsed:
        missing.append("find_limit")
    if "find_filter_sort" not in parsed:
        missing.append("find_filter_sort")
    rows = parsed.get("stats", {}).get("rows", 0) if parsed.get("stats") else 0
    if rows > 0 and "point" not in parsed:
        missing.append("point")
    if missing:
        raise GateError(
            "shard_bench output is missing required line(s): " + ", ".join(missing)
        )
    return parsed


def bench_metrics(parsed: dict[str, Any]) -> dict[str, float]:
    metrics: dict[str, float] = {
        "count_ms": parsed["count"]["ms"],
        "count_rows": float(parsed["count"]["rows"]),
        "find_limit_ms": parsed["find_limit"]["ms"],
        "find_limit_rows": float(parsed["find_limit"]["rows"]),
        "find_filter_sort_ms": parsed["find_filter_sort"]["ms"],
        "find_filter_sort_rows": float(parsed["find_filter_sort"]["rows"]),
        "stats_rows": float(parsed["stats"]["rows"]),
        "stats_shards": float(parsed["stats"]["shards"]),
        "stats_buckets": float(parsed["stats"]["buckets"]),
        "stats_data_bytes": float(parsed["stats"]["data_bytes"]),
        "stats_id_bytes": float(parsed["stats"]["id_bytes"]),
        "stats_open_bytes": float(parsed["stats"]["open_bytes"]),
        "stats_sealed_bytes": float(parsed["stats"]["sealed_bytes"]),
    }
    if "point" in parsed:
        metrics["point_p50_ms"] = parsed["point"]["p50_ms"]
        metrics["point_p95_ms"] = parsed["point"]["p95_ms"]
        metrics["point_n"] = float(parsed["point"]["n"])
    return metrics


def run_process(
    command: list[str],
    *,
    env: dict[str, str],
    log_path: Path,
    timeout: float,
) -> dict[str, Any]:
    """Run one subprocess, persist its full log, and return a compact result."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    merged = os.environ.copy()
    merged.update(env)
    started = time.time()
    timed_out = False
    stdout = ""
    stderr = ""
    returncode: int | None = None
    try:
        completed = subprocess.run(
            command,
            cwd=str(ROOT),
            env=merged,
            text=True,
            capture_output=True,
            timeout=timeout if timeout > 0 else None,
        )
        stdout = completed.stdout
        stderr = completed.stderr
        returncode = completed.returncode
    except subprocess.TimeoutExpired as error:
        timed_out = True
        stdout = (error.stdout or "") if isinstance(error.stdout, str) else ""
        stderr = (error.stderr or "") if isinstance(error.stderr, str) else ""
        stderr += f"\n[harness] command timed out after {timeout:.1f}s\n"
    except OSError as error:
        raise GateError(f"cannot execute {command[0]}: {error}") from error
    elapsed = time.time() - started
    log = [
        f"$ {command_text(command)}",
        f"env: {env_text(env)}",
        f"cwd: {ROOT}",
        f"exit: {returncode}",
        f"timed_out: {timed_out}",
        f"wall_seconds: {elapsed:.3f}",
        "",
        "--- stdout ---",
        stdout,
        "--- stderr ---",
        stderr,
    ]
    atomic_write(log_path, "\n".join(log))
    return {
        "command": command,
        "command_text": command_text(command),
        "env": env,
        "exit_code": returncode,
        "timed_out": timed_out,
        "wall_seconds": round(elapsed, 3),
        "stdout": stdout,
        "stderr": stderr,
        "log": str(log_path),
    }


def tail(text: str, limit: int = 2500) -> str:
    text = text.strip()
    if len(text) <= limit:
        return text
    return "...\n" + text[-limit:]


def read_json_file(path: Path, label: str) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as error:
        raise GateError(f"{label} does not exist: {path}") from error
    except json.JSONDecodeError as error:
        raise GateError(f"{label} is not valid JSON: {path}: {error}") from error


def read_measured_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def classify_phase0_label(label: str) -> str:
    lower = label.lower()
    if "reencode" in lower:
        return "reencode"
    if "compact" in lower:
        return "compact"
    if "import" in lower:
        return "import"
    return "other"


def walk_measure_records(value: Any, source: Path) -> list[dict[str, Any]]:
    """Find measure_run-style records inside one phase0 JSON document."""
    records: list[dict[str, Any]] = []

    def walk(node: Any) -> None:
        if isinstance(node, list):
            for item in node:
                walk(item)
            return
        if not isinstance(node, dict):
            return
        if "wall_seconds" in node and (
            "label" in node or "exit_code" in node or "peak_rss_mb" in node
        ):
            record = dict(node)
            record["_source"] = str(source)
            records.append(record)
            return
        for key in ("results", "import", "reencode", "compact", "compacts", "records"):
            if key in node:
                walk(node[key])

    walk(value)
    return records


def load_phase0(paths: list[Path]) -> dict[str, Any]:
    sources: list[dict[str, Any]] = []
    records: list[dict[str, Any]] = []
    duplicates: list[str] = []
    malformed: list[str] = []
    seen_labels: set[str] = set()

    files: list[Path] = []
    for path in paths:
        if not path.exists():
            raise GateError(f"phase0 input does not exist: {path}")
        if path.is_dir():
            directory_files = sorted(path.glob("*.json"))
            if not directory_files:
                raise GateError(f"phase0 directory contains no *.json files: {path}")
            files.extend(directory_files)
        else:
            files.append(path)

    for path in files:
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            malformed.append(f"{path}: {error}")
            continue
        found = walk_measure_records(document, path)
        source_record = {
            "path": str(path),
            "records": len(found),
            "summary_import_wall_seconds": as_number(
                document.get("import_wall_seconds") if isinstance(document, dict) else None
            ),
        }
        sources.append(source_record)
        for index, record in enumerate(found):
            label = str(record.get("label") or f"{path.stem}#{index}")
            if label in seen_labels:
                duplicates.append(label)
                continue
            seen_labels.add(label)
            wall = as_number(record.get("wall_seconds"))
            if wall is None:
                wall = as_number(record.get("runner_wall_seconds"))
            records.append(
                {
                    "label": label,
                    "category": classify_phase0_label(label),
                    "exit_code": record.get("exit_code"),
                    "wall_seconds": wall,
                    "runner_wall_seconds": as_number(record.get("runner_wall_seconds")),
                    "cpu_total_seconds": as_number(record.get("cpu_total_seconds")),
                    "cpu_percent": as_number(record.get("cpu_percent")),
                    "peak_rss_mb": as_number(record.get("peak_rss_mb")),
                    "source": str(path),
                }
            )

    categories: dict[str, Any] = {}
    for category in PHASE0_CATEGORIES:
        rows = [record for record in records if record["category"] == category]
        if not rows:
            continue
        walls = [
            record["wall_seconds"]
            for record in rows
            if record["exit_code"] in (0, None) and record["wall_seconds"] is not None
        ]
        cpu = [
            record["cpu_total_seconds"]
            for record in rows
            if record["cpu_total_seconds"] is not None
        ]
        rss = [
            record["peak_rss_mb"]
            for record in rows
            if record["peak_rss_mb"] is not None
        ]
        categories[category] = {
            "records": len(rows),
            "successes": sum(1 for record in rows if record["exit_code"] in (0, None)),
            "failures": sum(
                1 for record in rows if record["exit_code"] not in (0, None)
            ),
            "measured_wall": len(walls),
            "total_wall_seconds": round(sum(walls), 3) if walls else None,
            "median_wall_seconds": rounded(median(walls), 3),
            "min_wall_seconds": round(min(walls), 3) if walls else None,
            "max_wall_seconds": round(max(walls), 3) if walls else None,
            "total_cpu_seconds": round(sum(cpu), 3) if cpu else None,
            "median_peak_rss_mb": rounded(median(rss), 1),
            "max_peak_rss_mb": round(max(rss), 1) if rss else None,
        }
    return {
        "inputs": [str(path) for path in paths],
        "sources": sources,
        "records": records,
        "categories": categories,
        "duplicates": duplicates,
        "malformed": malformed,
    }


def flatten_baseline(document: dict[str, Any]) -> dict[str, float]:
    """Accept this gate's report, a flat metric map, or a small phase0 map."""
    flat: dict[str, float] = {}

    def put(key: str, value: Any) -> None:
        number = as_number(value)
        if number is not None:
            flat[key] = number

    def walk_metrics(metrics: Any) -> None:
        if not isinstance(metrics, dict):
            return
        for name, value in metrics.items():
            if isinstance(value, dict):
                for field in (
                    "median_ms",
                    "value_ms",
                    "median_wall_seconds",
                    "total_wall_seconds",
                    "wall_seconds",
                    "value",
                    "median",
                ):
                    if field in value:
                        put(name, value[field])
                        break
            else:
                put(name, value)

    walk_metrics(document.get("metrics"))
    bench = document.get("bench")
    if isinstance(bench, dict):
        walk_metrics(bench.get("metrics"))
    ingest = document.get("ingest")
    if isinstance(ingest, dict):
        put("ingest.wall_seconds", ingest.get("wall_seconds"))
    phase0 = document.get("phase0")
    if isinstance(phase0, dict):
        categories = phase0.get("categories")
        if isinstance(categories, dict):
            for category, stats in categories.items():
                if isinstance(stats, dict):
                    put(
                        f"phase0.{category}.total_wall_seconds",
                        stats.get("total_wall_seconds"),
                    )
                    put(
                        f"phase0.{category}.median_wall_seconds",
                        stats.get("median_wall_seconds"),
                    )
        # Flat phase0 baseline writers may use phase0.import.total_wall_seconds.
        for key, value in phase0.items():
            if key in PHASE0_CATEGORIES and isinstance(value, dict):
                put(
                    f"phase0.{key}.total_wall_seconds",
                    value.get("total_wall_seconds"),
                )
    for key, value in document.items():
        if key not in ("metrics", "bench", "ingest", "phase0"):
            put(key, value)
    return flat


def compare_value(
    name: str,
    current: float,
    baseline: float,
    metric_class: str,
    thresholds: dict[str, float],
) -> dict[str, Any]:
    if baseline <= 0:
        return {
            "metric": name,
            "class": metric_class,
            "current": rounded(current),
            "baseline": rounded(baseline),
            "ratio": None,
            "status": "warn",
            "limit": None,
            "detail": "baseline is <= 0; ratio is undefined",
        }
    ratio = current / baseline
    allowed = thresholds[metric_class]
    hard = thresholds["fail"]
    # p95 and median have explicit "explain the regression" bands from
    # Appendix B line 556. A class threshold breach is also a regression to
    # explain, while the absolute ceiling remains a hard fail.
    if ratio > hard:
        status = "fail"
        limit = "fail"
        threshold = hard
    elif name.endswith("_p95_ms"):
        status = "regression" if ratio > 1.50 else "pass"
        limit = "p95"
        threshold = 1.50
    elif name.endswith("_p50_ms") or "median" in name:
        limit = "median"
        threshold = allowed
        status = "regression" if ratio > allowed else "pass"
    elif ratio > allowed:
        status = "regression"
        limit = metric_class
        threshold = allowed
    else:
        status = "pass"
        limit = metric_class
        threshold = allowed
    return {
        "metric": name,
        "class": metric_class,
        "current": rounded(current),
        "baseline": rounded(baseline),
        "ratio": rounded(ratio, 4),
        "status": status,
        "limit": limit,
        "threshold": threshold,
        "detail": (
            f"ratio={ratio:.3f} limit={limit}:{threshold:.2f} "
            f"class={metric_class}"
        ),
    }


def load_baseline(path: Path | None) -> tuple[dict[str, Any] | None, dict[str, float]]:
    if path is None:
        return None, {}
    document = read_json_file(path, "baseline")
    if not isinstance(document, dict):
        raise GateError(
            f"baseline must be a JSON object, got {type(document).__name__}: {path}"
        )
    flat = flatten_baseline(document)
    if not flat:
        raise GateError(f"baseline contains no numeric metrics: {path}")
    return {"path": str(path), "document": document}, flat


def build_config(
    args: argparse.Namespace, *, allow_unresolved: bool = False
) -> dict[str, Any]:
    work_root = resolve_path(args.work)
    collection = args.collection
    collection_root = work_root / collection
    source = resolve_path(args.source)
    attach_shards = [resolve_path(path) for path in args.attach_shard]
    phase0_paths = [resolve_path(path) for path in args.phase0]
    baseline_path = resolve_path(args.baseline)
    report_json = resolve_path(args.report_json) or (work_root / "report.json")
    report_md = resolve_path(args.report_md) or (work_root / "report.md")
    log_dir = resolve_path(args.log_dir) or (work_root / "logs")

    import_shards = args.shards if args.shards is not None else 10
    if import_shards <= 0:
        raise GateError("--shards must be positive")
    if args.runs <= 0:
        raise GateError("--runs must be positive")
    if args.sample <= 0:
        raise GateError("--sample must be positive")
    if args.batch <= 0:
        raise GateError("--batch must be positive")

    ingest_mode = "import" if args.rebuild else args.ingest
    if ingest_mode == "auto":
        if attach_shards:
            ingest_mode = "attach"
        elif source is not None:
            ingest_mode = "import"
        elif (collection_root / "catalog.json").exists():
            ingest_mode = "none"
        else:
            ingest_mode = "unresolved"

    thresholds = {
        "targeted": args.threshold_targeted,
        "scatter": args.threshold_scatter,
        "fail": args.threshold_fail,
    }
    for name, value in thresholds.items():
        if value <= 0:
            raise GateError(f"--threshold-{name} must be positive")

    if ingest_mode == "import" and source is None:
        raise GateError("import mode requires --source")
    if ingest_mode == "attach" and not attach_shards:
        raise GateError("attach mode requires at least one --attach-shard")
    if ingest_mode == "unresolved" and not allow_unresolved:
        raise GateError(
            "cannot choose ingest mode: pass --source, --attach-shard, "
            "--ingest none, or --ingest auto with an existing catalog"
        )

    expected_shards: int | None = None
    if ingest_mode == "import":
        expected_shards = import_shards
    elif ingest_mode == "attach":
        expected_shards = len(attach_shards)
    if args.expect_shards is not None:
        if args.expect_shards <= 0:
            raise GateError("--expect-shards must be positive")
        expected_shards = args.expect_shards

    return {
        "work_root": str(work_root),
        "collection": collection,
        "collection_root": str(collection_root),
        "ingest_mode": ingest_mode,
        "source": str(source) if source else None,
        "attach_shards": [str(path) for path in attach_shards],
        "import_shards": import_shards,
        "expected_shards": expected_shards,
        "expected_docs": args.expected_docs,
        "batch": args.batch,
        "sample": args.sample,
        "runs": args.runs,
        "map_size": str(args.map_size),
        "trusted": bool(args.trusted),
        "shard_key": args.shard_key,
        "shard_filter": args.shard_filter,
        "timeout": args.timeout,
        "binaries": {
            "shard_bench": str(resolve_path(args.bench_bin)),
            "shard_import": str(resolve_path(args.import_bin)),
            "shard_attach": str(resolve_path(args.attach_bin)),
            "measure_run": str(resolve_path(args.measure_script)),
        },
        "use_measure": not args.no_measure,
        "phase0": [str(path) for path in phase0_paths],
        "baseline": str(baseline_path) if baseline_path else None,
        "report_json": str(report_json),
        "report_md": str(report_md),
        "log_dir": str(log_dir),
        "thresholds": thresholds,
    }


def ingest_commands(config: dict[str, Any]) -> tuple[list[str], dict[str, str], bool]:
    mode = config["ingest_mode"]
    binaries = config["binaries"]
    if mode == "import":
        command = [
            binaries["shard_import"],
            config["work_root"],
            config["collection"],
            config["source"],
            str(config["batch"]),
        ]
        env = {
            "SHARD_COUNT": str(config["import_shards"]),
            "NONODB_MAP_SIZE": config["map_size"],
        }
        if config["trusted"]:
            env["NONODB_COLUMNAR_TRUSTED"] = "1"
        return command, env, True
    if mode == "attach":
        command = [
            binaries["shard_attach"],
            config["work_root"],
            config["collection"],
            *config["attach_shards"],
        ]
        env = {
            "SHARD_KEY": config["shard_key"],
            "SHARD_MAP_SIZE": config["map_size"],
            "NONODB_MAP_SIZE": config["map_size"],
        }
        return command, env, True
    return [], {}, False


def benchmark_command(config: dict[str, Any]) -> tuple[list[str], dict[str, str]]:
    command = [
        config["binaries"]["shard_bench"],
        config["work_root"],
        config["collection"],
        str(config["sample"]),
    ]
    env = {"NONODB_MAP_SIZE": config["map_size"]}
    if config["shard_filter"]:
        env["SHARD_BENCH_FILTER"] = config["shard_filter"]
    return command, env


def print_plan(config: dict[str, Any]) -> None:
    print("shard parity gate plan (dry run: nothing will be executed or written)")
    print(f"  root:            {config['work_root']}")
    print(f"  collection:      {config['collection']} ({config['collection_root']})")
    print(f"  ingest mode:     {config['ingest_mode']}")
    print(f"  benchmark runs:  {config['runs']} (sample={config['sample']})")
    thresholds = config["thresholds"]
    print(
        "  thresholds:      "
        f"targeted={thresholds['targeted']:.2f} "
        f"scatter={thresholds['scatter']:.2f} fail={thresholds['fail']:.2f}"
    )
    print("")
    print("[1] ingest")
    command, env, will_run = ingest_commands(config)
    if config["ingest_mode"] == "unresolved":
        print("  unresolved: pass --source, --attach-shard, or --ingest none")
    elif not will_run:
        print("  skipped (--ingest none): use the existing catalog")
    else:
        print(f"  command: {command_text(command)}")
        print(f"  env:     {env_text(env)}")
        if config["ingest_mode"] == "import":
            ok, detail = check_path(Path(config["source"]))
            print(f"  source:  {detail}")
        else:
            for shard in config["attach_shards"]:
                ok, detail = check_path(Path(shard))
                print(f"  shard:   {detail}")
        if config["use_measure"]:
            measure = Path(config["binaries"]["measure_run"])
            ok, detail = check_path(measure)
            print(f"  measure: {detail}")
    print("")
    print("[2] benchmark")
    command, env = benchmark_command(config)
    ok, detail = check_path(Path(command[0]), executable=True)
    print(f"  binary:  {detail}")
    print(f"  command: {command_text(command)}")
    print(f"  env:     {env_text(env)}")
    print(f"  runs:    {config['runs']}")
    print("")
    print("[3] phase0 JSON")
    if not config["phase0"]:
        print("  none (pass --phase0 <file-or-directory> to summarize import/reencode)")
    else:
        for path in config["phase0"]:
            ok, detail = check_path(Path(path))
            print(f"  {detail}")
    print("")
    print("[4] baseline")
    if not config["baseline"]:
        print("  none (functional checks only)")
    else:
        ok, detail = check_path(Path(config["baseline"]))
        print(f"  {detail}")
    print("")
    print("[5] outputs")
    print(f"  JSON:     {config['report_json']}")
    print(f"  Markdown: {config['report_md']}")
    print(f"  logs:     {config['log_dir']}")
    print("")
    print("No cargo build, cargo test, gh call, push, or heavy benchmark was run.")


def run_ingest(config: dict[str, Any], checks: list[dict[str, Any]]) -> dict[str, Any]:
    command, env, will_run = ingest_commands(config)
    if not will_run:
        catalog = Path(config["collection_root"]) / "catalog.json"
        if not catalog.exists():
            raise GateError(
                f"--ingest none requires an existing catalog: {catalog} is missing"
            )
        add_check(checks, "ingest.mode", "pass", "reusing existing catalog")
        return {"mode": "none", "command": None, "exit_code": 0}

    binary = Path(command[0])
    ok, detail = check_path(binary, executable=True)
    if not ok:
        raise GateError(
            f"required binary is unavailable: {detail}. "
            "Build release examples separately; this harness never invokes cargo."
        )

    catalog = Path(config["collection_root"]) / "catalog.json"
    if config["ingest_mode"] == "attach" and catalog.exists():
        raise GateError(
            f"attach target already has a catalog: {catalog}. "
            "Use a fresh --work/--collection or --ingest none to benchmark it."
        )
    if config["ingest_mode"] == "import" and catalog.exists():
        manifest_path = Path(config["collection_root"]) / "import-manifest.json"
        if manifest_path.exists():
            try:
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                manifest = {}
            previous = str(manifest.get("source") or "")
            current = str(Path(config["source"]))
            if previous and Path(previous).resolve() != Path(current).resolve():
                raise GateError(
                    "existing import manifest belongs to a different source: "
                    f"{previous} != {current}. Use a fresh work root or remove it manually."
                )

    log_path = Path(config["log_dir"]) / f"ingest-{config['ingest_mode']}.log"
    measured_path = Path(config["log_dir"]) / f"ingest-{config['ingest_mode']}.json"
    if measured_path.exists():
        measured_path.unlink()

    run_command = command
    label = f"shard-gate-{config['ingest_mode']}"
    measure = Path(config["binaries"]["measure_run"])
    if config["use_measure"] and measure.exists():
        run_command = [
            sys.executable,
            str(measure),
            "--label",
            label,
            "--json-out",
            str(measured_path),
            "--",
            *command,
        ]
    result = run_process(
        run_command, env=env, log_path=log_path, timeout=config["timeout"]
    )
    measured = read_measured_json(measured_path)
    if measured:
        result["measured"] = measured
        result["exit_code"] = measured.get("exit_code", result["exit_code"])
        result["wall_seconds"] = measured.get("wall_seconds", result["wall_seconds"])
    if result["timed_out"]:
        raise GateError(
            f"ingest timed out after {config['timeout']:.0f}s; see {log_path}"
        )
    if result["exit_code"] not in (0, None):
        raise GateError(
            f"ingest failed with exit code {result['exit_code']}; see {log_path}\n"
            + tail(result["stdout"] + "\n" + result["stderr"])
        )

    parsed: dict[str, Any] = {}
    if config["ingest_mode"] == "import":
        match = IMPORT_DONE_RE.search(result["stdout"])
        if match:
            parsed = {
                "written": int(match.group("written")),
                "skipped": int(match.group("skipped")),
                "count": int(match.group("count")),
                "shards": int(match.group("shards")),
                "elapsed_seconds": float(match.group("elapsed")),
            }
    else:
        match = ATTACH_DONE_RE.search(result["stdout"])
        if match:
            parsed = {
                "name": match.group("name"),
                "count": int(match.group("count")),
                "shards": int(match.group("shards")),
                "version": int(match.group("version")),
            }

    add_check(
        checks,
        "ingest.exit",
        "pass" if result["exit_code"] in (0, None) else "fail",
        f"{config['ingest_mode']} exit={result['exit_code']} "
        f"wall={result['wall_seconds']}s log={log_path}",
    )
    if not parsed:
        add_check(
            checks,
            "ingest.parse",
            "fail",
            "could not parse the ingest completion line; see " + str(log_path),
        )
    elif config["ingest_mode"] == "import" and parsed.get("skipped", 0) > 0:
        add_check(
            checks,
            "ingest.skipped",
            "warn",
            f"{parsed['skipped']} source line(s) were skipped (malformed JSON or no _id)",
        )
    return {
        "mode": config["ingest_mode"],
        "command": result["command"],
        "command_text": result["command_text"],
        "env": result["env"],
        "exit_code": result["exit_code"],
        "wall_seconds": result["wall_seconds"],
        "log": result["log"],
        "measured": measured,
        "parsed": parsed,
    }


def run_benchmark(
    config: dict[str, Any], checks: list[dict[str, Any]]
) -> dict[str, Any]:
    command, env = benchmark_command(config)
    ok, detail = check_path(Path(command[0]), executable=True)
    if not ok:
        raise GateError(
            f"required binary is unavailable: {detail}. "
            "Build release examples separately; this harness never invokes cargo."
        )

    runs: list[dict[str, Any]] = []
    parsed_runs: list[dict[str, Any]] = []
    for index in range(1, config["runs"] + 1):
        log_path = Path(config["log_dir"]) / f"bench-run-{index:02d}.log"
        result = run_process(
            command, env=env, log_path=log_path, timeout=config["timeout"]
        )
        run: dict[str, Any] = {
            "run": index,
            "exit_code": result["exit_code"],
            "timed_out": result["timed_out"],
            "wall_seconds": result["wall_seconds"],
            "log": result["log"],
            "command_text": result["command_text"],
        }
        if result["timed_out"]:
            add_check(
                checks,
                f"bench.run.{index}.exit",
                "fail",
                f"timed out after {config['timeout']:.0f}s; see {log_path}",
            )
        elif result["exit_code"] != 0:
            add_check(
                checks,
                f"bench.run.{index}.exit",
                "fail",
                f"exit={result['exit_code']}; see {log_path}\n"
                + tail(result["stderr"] or result["stdout"]),
            )
        else:
            add_check(
                checks,
                f"bench.run.{index}.exit",
                "pass",
                f"exit=0 wall={result['wall_seconds']}s log={log_path}",
            )
        try:
            parsed = parse_bench_output(result["stdout"])
        except GateError as error:
            run["parse_error"] = str(error)
            if result["exit_code"] == 0 and not result["timed_out"]:
                add_check(
                    checks,
                    f"bench.run.{index}.parse",
                    "fail",
                    f"{error}; see {log_path}",
                )
        else:
            run["metrics"] = bench_metrics(parsed)
            parsed_runs.append(parsed)
        runs.append(run)

    if not parsed_runs:
        add_check(
            checks,
            "bench.metrics",
            "fail",
            "no benchmark run produced a complete result",
        )
        return {"runs": runs, "metrics": {}, "runs_parsed": 0}

    values: dict[str, list[float]] = {}
    for parsed in parsed_runs:
        for name, value in bench_metrics(parsed).items():
            values.setdefault(name, []).append(value)

    metrics: dict[str, Any] = {}
    for name, samples in values.items():
        value = median(samples)
        metrics[name] = {
            "value": rounded(value),
            "unit": "ms" if name.endswith("_ms") else "rows-or-bytes",
            "class": BENCH_GATED.get(name),
            "gated": name in BENCH_GATED,
            "samples": [rounded(sample) for sample in samples],
        }

    # Functional consistency checks across runs.
    for name in ("stats_rows", "stats_shards", "count_rows", "find_limit_rows", "point_n"):
        samples = values.get(name)
        if samples and len(set(samples)) > 1:
            add_check(
                checks,
                f"bench.stability.{name}",
                "fail",
                f"values differ between runs: {sorted(set(samples))}",
            )
    for parsed in parsed_runs:
        count_rows = parsed["count"]["rows"]
        stats_rows = parsed["stats"]["rows"]
        if count_rows != stats_rows:
            add_check(
                checks,
                "bench.count_vs_stats",
                "fail",
                f"count()={count_rows} but stats rows={stats_rows}",
            )
            break
    for parsed in parsed_runs:
        stats_rows = parsed["stats"]["rows"]
        limit_rows = parsed["find_limit"]["rows"]
        if stats_rows > 0 and limit_rows == 0:
            add_check(
                checks,
                "bench.find_limit.rows",
                "fail",
                f"find(limit={config['sample']}) returned 0 rows for {stats_rows} documents",
            )
            break
    for parsed in parsed_runs:
        point = parsed.get("point")
        if point and point["p50_ms"] > point["p95_ms"]:
            add_check(
                checks,
                "bench.point.order",
                "fail",
                f"point p50={point['p50_ms']}ms > p95={point['p95_ms']}ms",
            )
            break

    add_check(
        checks,
        "bench.metrics",
        "pass",
        f"parsed {len(parsed_runs)}/{config['runs']} benchmark run(s)",
    )
    return {"runs": runs, "metrics": metrics, "runs_parsed": len(parsed_runs)}


def collect_known_counts(
    ingest: dict[str, Any],
    bench: dict[str, Any],
    config: dict[str, Any],
) -> list[tuple[str, int]]:
    known: list[tuple[str, int]] = []
    parsed = ingest.get("parsed") or {}
    if isinstance(parsed.get("count"), int):
        known.append(("ingest", parsed["count"]))
    manifest_path = Path(config["collection_root"]) / "import-manifest.json"
    if manifest_path.exists():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            manifest = {}
        if isinstance(manifest.get("docs"), int):
            known.append(("manifest", manifest["docs"]))
    metrics = bench.get("metrics") or {}
    if (metrics.get("stats_rows") or {}).get("value") is not None:
        known.append(("bench.stats", int(metrics["stats_rows"]["value"])))
    if (metrics.get("count_rows") or {}).get("value") is not None:
        known.append(("bench.count", int(metrics["count_rows"]["value"])))
    return known


def evaluate_functional_checks(
    config: dict[str, Any],
    ingest: dict[str, Any],
    bench: dict[str, Any],
    checks: list[dict[str, Any]],
) -> None:
    known = collect_known_counts(ingest, bench, config)
    if len(known) >= 2:
        distinct = {value for _, value in known}
        detail = ", ".join(f"{name}={value}" for name, value in known)
        if len(distinct) == 1:
            add_check(checks, "count.consistency", "pass", detail)
        else:
            add_check(
                checks,
                "count.consistency",
                "fail",
                "row counts disagree: " + detail,
            )

    if config["expected_docs"] is not None:
        if config["expected_docs"] < 0:
            raise GateError("--expected-docs must be >= 0")
        mismatches = [
            f"{name}={value}"
            for name, value in known
            if value != config["expected_docs"]
        ]
        if not known:
            add_check(
                checks,
                "count.expected",
                "warn",
                f"expected {config['expected_docs']} documents but no count was available",
            )
        elif mismatches:
            add_check(
                checks,
                "count.expected",
                "fail",
                f"expected {config['expected_docs']} documents; " + ", ".join(mismatches),
            )
        else:
            add_check(
                checks,
                "count.expected",
                "pass",
                f"all sources report {config['expected_docs']} documents",
            )

    expected_shards = config.get("expected_shards")
    if expected_shards is not None:
        shard_values: list[tuple[str, int]] = []
        parsed = ingest.get("parsed") or {}
        if isinstance(parsed.get("shards"), int):
            shard_values.append(("ingest", parsed["shards"]))
        stats = (bench.get("metrics") or {}).get("stats_shards") or {}
        if stats.get("value") is not None:
            shard_values.append(("bench.stats", int(stats["value"])))
        mismatches = [
            f"{name}={value}"
            for name, value in shard_values
            if value != expected_shards
        ]
        if mismatches:
            add_check(
                checks,
                "shards.expected",
                "fail",
                f"expected {expected_shards} shards; " + ", ".join(mismatches),
            )
        elif shard_values:
            add_check(
                checks,
                "shards.expected",
                "pass",
                f"all sources report {expected_shards} shards",
            )
        else:
            add_check(
                checks,
                "shards.expected",
                "warn",
                f"expected {expected_shards} shards but no shard count was available",
            )


def phase0_checks(
    phase0: dict[str, Any], checks: list[dict[str, Any]]
) -> None:
    if not phase0["records"]:
        add_check(checks, "phase0.records", "warn", "no phase0 measure records found")
        return
    add_check(
        checks,
        "phase0.records",
        "pass",
        f"{len(phase0['records'])} record(s) from {len(phase0['sources'])} JSON source(s)",
    )
    for category, stats in sorted(phase0["categories"].items()):
        if stats["failures"]:
            add_check(
                checks,
                f"phase0.{category}.exit",
                "fail",
                f"{stats['failures']}/{stats['records']} {category} record(s) failed",
            )
        else:
            add_check(
                checks,
                f"phase0.{category}.exit",
                "pass",
                f"{stats['records']} {category} record(s) exited successfully",
            )
        if not stats["measured_wall"]:
            add_check(
                checks,
                f"phase0.{category}.wall",
                "warn",
                f"{category} records contain no numeric wall_seconds",
            )
    if phase0["duplicates"]:
        add_check(
            checks,
            "phase0.duplicates",
            "warn",
            "duplicate labels ignored: " + ", ".join(sorted(set(phase0["duplicates"]))),
        )
    if phase0["malformed"]:
        add_check(
            checks,
            "phase0.malformed",
            "fail",
            "malformed phase0 JSON: " + "; ".join(phase0["malformed"]),
        )


def evaluate_baseline(
    config: dict[str, Any],
    ingest: dict[str, Any],
    bench: dict[str, Any],
    phase0: dict[str, Any],
) -> tuple[dict[str, Any] | None, dict[str, float], list[dict[str, Any]]]:
    baseline_path = resolve_path(config["baseline"]) if config["baseline"] else None
    baseline, flat = load_baseline(baseline_path)
    if baseline is None:
        return None, {}, []
    comparisons: list[dict[str, Any]] = []
    thresholds = config["thresholds"]
    metrics = bench.get("metrics") or {}

    for name, metric_class in BENCH_GATED.items():
        current = (metrics.get(name) or {}).get("value")
        if current is None:
            continue
        baseline_value = flat.get(name)
        if baseline_value is None:
            continue
        comparisons.append(
            compare_value(name, current, baseline_value, metric_class, thresholds)
        )

    ingest_wall = ingest.get("wall_seconds")
    baseline_wall = flat.get("ingest.wall_seconds")
    if isinstance(ingest_wall, (int, float)) and baseline_wall is not None:
        comparisons.append(
            compare_value(
                "ingest.wall_seconds",
                float(ingest_wall),
                baseline_wall,
                "scatter",
                thresholds,
            )
        )

    for category, stats in (phase0.get("categories") or {}).items():
        current = stats.get("total_wall_seconds")
        baseline_value = flat.get(f"phase0.{category}.total_wall_seconds")
        metric_name = f"phase0.{category}.total_wall_seconds"
        if baseline_value is None:
            current = stats.get("median_wall_seconds")
            baseline_value = flat.get(f"phase0.{category}.median_wall_seconds")
            metric_name = f"phase0.{category}.median_wall_seconds"
        if current is None or baseline_value is None:
            continue
        comparisons.append(
            compare_value(
                metric_name,
                float(current),
                baseline_value,
                "scatter",
                thresholds,
            )
        )
    comparisons.sort(key=lambda item: item.get("ratio") or 0.0, reverse=True)
    return baseline, flat, comparisons


def build_report(
    config: dict[str, Any],
    *,
    started_at: str,
    ingest: dict[str, Any],
    bench: dict[str, Any],
    phase0: dict[str, Any],
    baseline: dict[str, Any] | None,
    comparisons: list[dict[str, Any]],
    checks: list[dict[str, Any]],
) -> dict[str, Any]:
    failures = [check for check in checks if check["status"] == "fail"]
    warnings = [check for check in checks if check["status"] == "warn"]
    regressions: list[dict[str, Any]] = []
    for comparison in comparisons:
        if comparison["status"] == "fail":
            failures.append(
                {
                    "id": "baseline." + comparison["metric"],
                    "status": "fail",
                    "detail": comparison["detail"],
                }
            )
        elif comparison["status"] == "regression":
            regressions.append(
                {
                    "id": "baseline." + comparison["metric"],
                    "status": "regression",
                    "detail": comparison["detail"],
                }
            )
        elif comparison["status"] == "warn":
            warnings.append(
                {
                    "id": "baseline." + comparison["metric"],
                    "status": "warn",
                    "detail": comparison["detail"],
                }
            )
    status = "fail" if failures else ("warn" if warnings or regressions else "pass")
    return {
        "schema": "nono.shard_parity_gate.v1",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "started_at": started_at,
        "status": status,
        "config": config,
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "cwd": str(Path.cwd()),
        },
        "ingest": ingest,
        "bench": bench,
        "phase0": phase0,
        "baseline": {
            "path": baseline["path"] if baseline else None,
            "comparisons": comparisons,
        },
        "checks": checks,
        "failures": failures,
        "warnings": warnings,
        "regressions": regressions,
    }


def md_cell(value: Any) -> str:
    text = "" if value is None else str(value)
    return text.replace("|", "\\|").replace("\n", " ")


def write_markdown(path: Path, report: dict[str, Any]) -> None:
    config = report["config"]
    thresholds = config["thresholds"]
    bench = report["bench"]
    phase0 = report["phase0"]
    lines: list[str] = [
        "# Shard parity gate report",
        "",
        f"- Status: **{report['status'].upper()}**",
        f"- Generated: `{report['generated_at']}`",
        f"- Work root: `{config['work_root']}`",
        f"- Collection: `{config['collection']}`",
        f"- Ingest: `{config['ingest_mode']}`",
        f"- Benchmark runs: {config['runs']} (sample={config['sample']})",
        f"- Thresholds: targeted={thresholds['targeted']:.2f}x, "
        f"scatter={thresholds['scatter']:.2f}x, fail={thresholds['fail']:.2f}x",
        "",
        "## Checks",
        "",
        "| check | status | detail |",
        "|---|---|---|",
    ]
    for check in report["checks"]:
        lines.append(
            f"| {md_cell(check['id'])} | {check['status'].upper()} | "
            f"{md_cell(check['detail'])} |"
        )
    if not report["checks"]:
        lines.append("| (none) | WARN | no checks ran |")

    lines.extend(
        [
            "",
            "## Benchmark medians",
            "",
            "| metric | class | median | unit | samples | baseline | ratio | limit | status |",
            "|---|---|---:|---|---:|---:|---:|---|---|",
        ]
    )
    comparisons = {
        item["metric"]: item for item in report["baseline"]["comparisons"]
    }
    metric_rows = list(bench.get("metrics", {}).items())
    gated = [item for item in metric_rows if item[1]["gated"]]
    ungated = [item for item in metric_rows if not item[1]["gated"]]
    for name, metric in gated + ungated:
        comparison = comparisons.get(name, {})
        lines.append(
            f"| {md_cell(name)} | {md_cell(metric['class'] or '-')} | "
            f"{metric['value']} | {md_cell(metric['unit'])} | "
            f"{len(metric['samples'])} | {comparison.get('baseline', '-')} | "
            f"{comparison.get('ratio', '-')} | {comparison.get('limit', '-')} | "
            f"{comparison.get('status', '-').upper() if comparison else '-'} |"
        )
    if not metric_rows:
        lines.append("| (no benchmark metrics) | - | - | - | 0 | - | - | - | FAIL |")

    lines.extend(
        [
            "",
            "## Phase 0 / reencode JSON",
            "",
            "| category | records | ok | failed | sum wall s | median wall s | max RSS MB |",
            "|---|---:|---:|---:|---:|---:|---:|",
        ]
    )
    for category, stats in sorted(phase0.get("categories", {}).items()):
        lines.append(
            f"| {md_cell(category)} | {stats['records']} | {stats['successes']} | "
            f"{stats['failures']} | {stats['total_wall_seconds']} | "
            f"{stats['median_wall_seconds']} | {stats['max_peak_rss_mb']} |"
        )
    if not phase0.get("categories"):
        lines.append("| (none) | 0 | 0 | 0 | - | - | - |")

    lines.extend(["", "## Baseline comparisons", ""])
    if comparisons:
        lines.extend(
            [
                "| metric | class | current | baseline | ratio | limit | status |",
                "|---|---|---:|---:|---:|---|---|",
            ]
        )
        for comparison in report["baseline"]["comparisons"]:
            lines.append(
                f"| {md_cell(comparison['metric'])} | {comparison['class']} | "
                f"{comparison['current']} | {comparison['baseline']} | "
                f"{comparison['ratio']} | {comparison['limit']} | "
                f"{comparison['status'].upper()} |"
            )
    else:
        lines.append("No baseline supplied or no comparable metric was found.")

    lines.extend(["", "## Failures", ""])
    if report["failures"]:
        for failure in report["failures"]:
            lines.append(f"- **{failure['id']}**: {failure['detail']}")
    else:
        lines.append("- none")
    lines.extend(["", "## Regressions to explain", ""])
    if report.get("regressions"):
        for regression in report["regressions"]:
            lines.append(f"- **{regression['id']}**: {regression['detail']}")
    else:
        lines.append("- none")
    lines.extend(["", "## Warnings", ""])
    if report["warnings"]:
        for warning in report["warnings"]:
            lines.append(f"- **{warning['id']}**: {warning['detail']}")
    else:
        lines.append("- none")

    lines.extend(
        [
            "",
            "## Artifacts",
            "",
            f"- JSON: `{config['report_json']}`",
            f"- Markdown: `{config['report_md']}`",
            f"- Logs: `{config['log_dir']}`",
            f"- Baseline: `{report['baseline']['path'] or '(none)'}`",
            f"- Phase0 inputs: {', '.join(f'`{p}`' for p in config['phase0']) or '(none)'}",
            "",
            "## Coverage note",
            "",
            "This gate covers ingest success/count consistency, point lookup stability,",
            "targeted vs scatter read timings, and phase0 import/reencode wall times.",
            "It does not cover duplicate-key or cross-shard write rejection, restart",
            "recovery, cursors, update/delete, sorted-result correctness, aggregation,",
            "search/vector/graph fan-out, backup/restore, replication, or memory-budget",
            "enforcement. Those need the Rust integration suite or a daemon-level e2e.",
            "",
        ]
    )
    atomic_write(path, "\n".join(lines))


def write_reports(report: dict[str, Any]) -> None:
    config = report["config"]
    atomic_write(
        Path(config["report_json"]),
        json.dumps(report, indent=2, ensure_ascii=False) + "\n",
    )
    write_markdown(Path(config["report_md"]), report)


def empty_ingest(mode: str) -> dict[str, Any]:
    return {
        "mode": mode,
        "command": None,
        "exit_code": None,
        "wall_seconds": None,
        "parsed": {},
    }


def empty_bench() -> dict[str, Any]:
    return {"runs": [], "metrics": {}, "runs_parsed": 0}


def empty_phase0() -> dict[str, Any]:
    return {
        "inputs": [],
        "sources": [],
        "records": [],
        "categories": {},
        "duplicates": [],
        "malformed": [],
    }


def execute(config: dict[str, Any], started_at: str) -> int:
    checks: list[dict[str, Any]] = []
    ingest = run_ingest(config, checks)
    phase0 = load_phase0(
        [Path(path) for path in config["phase0"]]
    ) if config["phase0"] else empty_phase0()
    phase0_checks(phase0, checks)
    bench = run_benchmark(config, checks)
    evaluate_functional_checks(config, ingest, bench, checks)
    baseline, _flat, comparisons = evaluate_baseline(
        config, ingest, bench, phase0
    )
    report = build_report(
        config,
        started_at=started_at,
        ingest=ingest,
        bench=bench,
        phase0=phase0,
        baseline=baseline,
        comparisons=comparisons,
        checks=checks,
    )
    write_reports(report)
    print(f"shard parity gate report: {config['report_json']}")
    print(f"shard parity gate markdown: {config['report_md']}")
    print(f"status: {report['status'].upper()}")
    if report["status"] == "fail":
        for failure in report["failures"]:
            eprint(f"FAIL {failure['id']}: {failure['detail']}")
        return 1
    return 0


def write_error_report(config: dict[str, Any], started_at: str, message: str) -> None:
    check = {"id": "harness.error", "status": "fail", "detail": message}
    report = build_report(
        config,
        started_at=started_at,
        ingest=empty_ingest(config["ingest_mode"]),
        bench=empty_bench(),
        phase0=empty_phase0(),
        baseline=None,
        comparisons=[],
        checks=[check],
    )
    try:
        write_reports(report)
        eprint(f"failure report written: {config['report_json']}")
    except OSError as error:
        eprint(f"could not write failure report: {error}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Run shard_import/shard_attach + shard_bench, summarize phase0 JSON, "
            "compare against a baseline, and write JSON/Markdown reports. "
            "Never invokes cargo."
        )
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the plan without executing anything or creating files",
    )
    parser.add_argument("--work", default=str(DEFAULT_WORK), help="work/data root")
    parser.add_argument(
        "--rebuild",
        action="store_true",
        help="force ingest even when the collection catalog exists (alias for --ingest import)",
    )
    parser.add_argument("--collection", default="docs", help="logical collection name")
    parser.add_argument(
        "--ingest",
        choices=("auto", "import", "attach", "none"),
        default="auto",
        help="how to obtain the sharded collection (default: auto)",
    )
    parser.add_argument(
        "--source",
        default=None,
        help=f"JSONL/JSONL.gz input for shard_import (for example {DEFAULT_PHASE0_SOURCE})",
    )
    parser.add_argument(
        "--attach-shard",
        action="append",
        default=[],
        help="existing shard directory for shard_attach; repeat for every shard",
    )
    parser.add_argument(
        "--shards",
        type=int,
        default=None,
        help="shard count for shard_import (default: 10)",
    )
    parser.add_argument(
        "--expect-shards",
        type=int,
        default=None,
        help="override the expected shard count for all ingest modes",
    )
    parser.add_argument(
        "--expected-docs",
        type=int,
        default=None,
        help="expected logical row count; checked against every available source",
    )
    parser.add_argument("--batch", type=int, default=10_000, help="import batch size")
    parser.add_argument("--sample", type=int, default=2_000, help="shard_bench sample")
    parser.add_argument("--runs", type=int, default=3, help="shard_bench runs")
    parser.add_argument(
        "--map-size",
        default="34359738368",
        help="LMDB map size (NONODB_MAP_SIZE/SHARD_MAP_SIZE)",
    )
    parser.add_argument(
        "--trusted",
        action="store_true",
        help="set NONODB_COLUMNAR_TRUSTED=1 for the import",
    )
    parser.add_argument(
        "--shard-key",
        choices=("hash", "suffix"),
        default="hash",
        help="SHARD_KEY for shard_attach",
    )
    parser.add_argument(
        "--shard-filter",
        default=None,
        help="SHARD_BENCH_FILTER JSON used by shard_bench",
    )
    parser.add_argument(
        "--bench-bin", default=str(DEFAULT_BENCH), help="shard_bench binary"
    )
    parser.add_argument(
        "--import-bin", default=str(DEFAULT_IMPORT), help="shard_import binary"
    )
    parser.add_argument(
        "--attach-bin", default=str(DEFAULT_ATTACH), help="shard_attach binary"
    )
    parser.add_argument(
        "--measure-script",
        default=str(DEFAULT_MEASURE),
        help="measure_run.py used to capture ingest wall/RSS JSON",
    )
    parser.add_argument(
        "--no-measure",
        action="store_true",
        help="run ingest directly instead of through measure_run.py",
    )
    parser.add_argument(
        "--phase0",
        action="append",
        default=[],
        help="phase0 summary/measure JSON file or directory; repeatable",
    )
    parser.add_argument("--baseline", default=None, help="baseline JSON")
    parser.add_argument(
        "--report-json", default=None, help="output JSON (default: WORK/report.json)"
    )
    parser.add_argument(
        "--report-md", default=None, help="output Markdown (default: WORK/report.md)"
    )
    parser.add_argument(
        "--log-dir", default=None, help="command logs (default: WORK/logs)"
    )
    parser.add_argument(
        "--threshold-targeted",
        type=float,
        default=1.10,
        help="maximum allowed ratio for targeted operations (default: 1.10)",
    )
    parser.add_argument(
        "--threshold-scatter",
        type=float,
        default=1.25,
        help="maximum allowed ratio for scatter operations (default: 1.25)",
    )
    parser.add_argument(
        "--threshold-fail",
        type=float,
        default=2.0,
        help="absolute ratio ceiling regardless of class (default: 2.0)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=0.0,
        help="per-command timeout in seconds; 0 disables (default: 0)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    started_at = datetime.now(timezone.utc).isoformat()
    try:
        config = build_config(args, allow_unresolved=args.dry_run)
    except GateError as error:
        parser.error(str(error))

    if args.dry_run:
        print_plan(config)
        return 0

    try:
        return execute(config, started_at)
    except GateError as error:
        eprint(f"error: {error}")
        write_error_report(config, started_at, str(error))
        return 2
    except KeyboardInterrupt:
        eprint("interrupted")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
