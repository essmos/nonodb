#!/usr/bin/env python3
"""T12a4: prove the frozen 100M archive reproduces a writable fixture.

Every run restores the archive through :mod:`fixture_archive` (never copies the
60 GB source), checks per-shard counts and data.mdb hashes against the source,
then runs a write-only shard_bench and records the median across three runs.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from fixture_archive import (  # noqa: E402
    DEFAULT_CLI,
    FixtureError,
    load_metadata,
    remove_target,
    restore,
    shard_data_sha256,
)

BENCH = ROOT / "target/release/examples/shard_bench"
SOURCE_HASHES = ROOT / "data/fixtures/shard-perf-write.clean.source-shards.json"
ARCHIVE_MANIFEST = ROOT / "data/fixtures/shard-perf-write.clean.manifest.json"
COUNTS_RE = re.compile(r"^shard_counts shards=(?P<shards>\d+) total=(?P<total>\d+) counts=(?P<counts>[\d,]+)$", re.M)
WRITE_SINGLE_RE = re.compile(r"^write_insert_single p50=(?P<p50>[0-9.]+)ms p95=(?P<p95>[0-9.]+)ms n=(?P<n>\d+)$", re.M)
WRITE_MANY_RE = re.compile(r"^write_insert_many docs=(?P<docs>\d+) batches=(?P<batches>\d+) total_ms=(?P<total_ms>[0-9.]+) per_batch_ms=(?P<per_batch_ms>[0-9.]+)$", re.M)
WRITE_DELETE_MULTI_RE = re.compile(r"^write_delete_multi docs=(?P<docs>\d+) ms=(?P<ms>[0-9.]+)$", re.M)
WRITE_UPDATE_SINGLE_RE = re.compile(r"^write_update_single p50=(?P<p50>[0-9.]+)ms p95=(?P<p95>[0-9.]+)ms n=(?P<n>\d+)$", re.M)
WRITE_UPDATE_MULTI_RE = re.compile(r"^write_update_multi docs=(?P<docs>\d+)(?: changed=(?P<changed>\d+))? ms=(?P<ms>[0-9.]+)$", re.M)
WRITE_DELETE_SINGLE_RE = re.compile(r"^write_delete_single p50=(?P<p50>[0-9.]+)ms p95=(?P<p95>[0-9.]+)ms n=(?P<n>\d+)$", re.M)


def run_capture(command: list[str], log: Path, header: dict[str, object], env: dict[str, str]) -> dict[str, object]:
    merged = os.environ.copy()
    merged.update(env)
    started = time.time()
    completed = subprocess.run(command, cwd=ROOT, text=True, capture_output=True, env=merged)
    elapsed = time.time() - started
    text = "\n".join(
        [f"{key}={value}" for key, value in header.items()]
        + [f"$ {' '.join(command)}", f"exit={completed.returncode}", f"wall_seconds={elapsed:.6f}", "", "--- stdout ---", completed.stdout, "--- stderr ---", completed.stderr]
    )
    log.parent.mkdir(parents=True, exist_ok=True)
    log.write_text(text)
    if completed.returncode != 0:
        raise FixtureError(f"command failed ({completed.returncode}); see {log}")
    return {"wall_seconds": elapsed, "log": str(log), "stdout": completed.stdout}


def counts(target: Path, log: Path) -> dict[str, object]:
    env = {"SHARD_BENCH_COUNTS": "1", "SHARD_BENCH_READ_ONLY": "1"}
    result = run_capture([str(BENCH), str(target), "docs"], log, {"mode": "counts"}, env)
    match = COUNTS_RE.search(str(result["stdout"]))
    if not match:
        raise FixtureError(f"counts output is missing shard_counts: {log}")
    values = [int(value) for value in match.group("counts").split(",")]
    if len(values) != int(match.group("shards")):
        raise FixtureError(f"counts length mismatch in {log}")
    return {
        "shards": values,
        "total": int(match.group("total")),
        "log": str(log),
        "wall_seconds": result["wall_seconds"],
    }


def write_metrics(output: str) -> dict[str, float]:
    metrics: dict[str, float] = {}
    match = WRITE_SINGLE_RE.search(output)
    if match:
        metrics["insert_single_p50_ms"] = float(match.group("p50"))
        metrics["insert_single_p95_ms"] = float(match.group("p95"))
    match = WRITE_MANY_RE.search(output)
    if match:
        metrics["insert_many_total_ms"] = float(match.group("total_ms"))
        metrics["insert_many_per_batch_ms"] = float(match.group("per_batch_ms"))
    match = WRITE_DELETE_MULTI_RE.search(output)
    if match:
        metrics["delete_multi_ms"] = float(match.group("ms"))
    match = WRITE_UPDATE_SINGLE_RE.search(output)
    if match:
        metrics["update_single_p50_ms"] = float(match.group("p50"))
        metrics["update_single_p95_ms"] = float(match.group("p95"))
    match = WRITE_UPDATE_MULTI_RE.search(output)
    if match:
        metrics["update_multi_ms"] = float(match.group("ms"))
    match = WRITE_DELETE_SINGLE_RE.search(output)
    if match:
        metrics["delete_single_p50_ms"] = float(match.group("p50"))
        metrics["delete_single_p95_ms"] = float(match.group("p95"))
    if not metrics:
        raise FixtureError("write output contains no write metric")
    return metrics


def spread(values: list[float]) -> float:
    center = statistics.median(values)
    if center <= 0:
        return 0.0
    return max(abs(value - center) for value in values) / center


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--archive", type=Path, default=ROOT / "data/fixtures/shard-perf-write.clean.zst")
    parser.add_argument("--metadata", type=Path, default=ROOT / "data/fixtures/shard-perf-write.clean.json")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--out", type=Path, default=ROOT / "data/t12a4/measurement.json")
    parser.add_argument("--work", type=Path, default=ROOT / "data/t12a4")
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()

    metadata = load_metadata(args.metadata)
    source = json.loads(SOURCE_HASHES.read_text())
    manifest = json.loads(ARCHIVE_MANIFEST.read_text())
    archive_hashes = {
        f"shard-{int(shard['id']):04d}": shard["sha256"]
        for shard in manifest["entries"][0]["shards"]
    }
    source_counts = [int(value) for value in metadata["source_shard_counts"]]
    source_hashes = source["shards"]
    results: list[dict[str, object]] = []
    for index in range(1, args.runs + 1):
        target = args.work / f"run-r{index}"
        remove_target(target)
        target.mkdir(parents=True)
        restored = restore(
            args.archive,
            target,
            metadata,
            log=args.work / f"restore-r{index}.log",
        )
        measured_counts = counts(target, args.work / f"counts-r{index}.log")
        hashes = shard_data_sha256(target)
        identical_to_archive = hashes == archive_hashes
        identical_to_source_raw = list(hashes.values()) == list(source_hashes.values())
        # Writes go only after the hashes are captured; this tree is disposable.
        write_env = {
            "SHARD_BENCH_WRITE_ONLY": "1",
            "SHARD_BENCH_WRITE_DOCS": "1000",
        }
        header = {
            "archive_path": str(args.archive),
            "archive_sha256": restored["sha256"],
            "archive_size_bytes": restored["size_bytes"],
            "restore_seconds": f"{restored['wall_seconds']:.6f}",
            "restore_target": str(target),
        }
        written = run_capture(
            [str(BENCH), str(target), "docs"],
            args.work / f"write-r{index}.log",
            header,
            write_env,
        )
        metrics = write_metrics(str(written["stdout"]))
        results.append(
            {
                "run": index,
                "restore": restored,
                "counts": measured_counts,
                "counts_equal_source": measured_counts["shards"] == source_counts,
                "data_mdb_sha256": hashes,
                "data_mdb_identical_to_archive": identical_to_archive,
                "data_mdb_identical_to_source_raw": identical_to_source_raw,
                "write": {
                    "metrics": metrics,
                    "wall_seconds": written["wall_seconds"],
                    "log": written["log"],
                    "archive_path": str(args.archive),
                    "archive_sha256": restored["sha256"],
                },
            }
        )
        if not args.keep:
            remove_target(target)
        print(
            f"run {index}: restore={restored['wall_seconds']:.1f}s "
            f"counts_ok={results[-1]['counts_equal_source']} "
            f"archive_hashes_ok={identical_to_archive} "
            f"insert_many={metrics.get('insert_many_total_ms')}ms",
            flush=True,
        )

    metric_names = sorted({name for row in results for name in row["write"]["metrics"]})
    medians = {
        name: statistics.median([row["write"]["metrics"][name] for row in results])
        for name in metric_names
    }
    spreads = {
        name: spread([row["write"]["metrics"][name] for row in results])
        for name in metric_names
    }
    primary = "insert_many_total_ms"
    restore_ok = all(row["restore"]["wall_seconds"] <= 15 * 60 for row in results)
    hashes_identical = len({tuple(sorted(row["data_mdb_sha256"].items())) for row in results}) == 1
    payload = {
        "archive": {
            "path": str(args.archive),
            "sha256": metadata["sha256"],
            "size_bytes": metadata["archive_size_bytes"],
            "uncompressed_bytes": metadata["uncompressed_bytes"],
            "documents": metadata["documents"],
            "shards": metadata["shards"],
            "backup_wall_seconds": metadata["backup_wall_seconds"],
            "compression_wall_seconds": metadata["compression_wall_seconds"],
            "total_wall_seconds": metadata["total_wall_seconds"],
            "within_23gb": metadata["archive_size_bytes"] <= 23_000_000_000,
            "within_130min": metadata["total_wall_seconds"] <= 130 * 60,
        },
        "source": {
            "path": "data/shard-perf-write",
            "documents": metadata["documents"],
            "shard_counts": source_counts,
            "shard_data_mdb_sha256": source_hashes,
            "archive_manifest": str(ARCHIVE_MANIFEST),
            "note": "The backup uses LMDB compaction, so raw source data.mdb bytes differ by free-page layout; the archive manifest sha256 is the frozen per-shard identity checked here.",
        },
        "restores": results,
        "verdicts": {
            "restores_within_15min": restore_ok,
            "counts_equal_source": all(row["counts_equal_source"] for row in results),
            "data_mdb_identical_to_archive": all(row["data_mdb_identical_to_archive"] for row in results),
            "source_raw_data_mdb_identical": all(row["data_mdb_identical_to_source_raw"] for row in results),
            "two_restores_identical": hashes_identical,
            "write_medians": medians,
            "write_spreads": spreads,
            "primary_metric": primary,
            "primary_spread_within_5pct": spreads.get(primary, 1.0) <= 0.05,
        },
        "runs": args.runs,
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps(payload["verdicts"], indent=2))
    if not all(
        [
            payload["archive"]["within_23gb"],
            payload["archive"]["within_130min"],
            restore_ok,
            payload["verdicts"]["counts_equal_source"],
            payload["verdicts"]["data_mdb_identical_to_archive"],
            hashes_identical,
            payload["verdicts"]["primary_spread_within_5pct"],
        ]
    ):
        return 1
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except FixtureError as error:
        print(f"t12a4_measure: {error}", file=sys.stderr)
        raise SystemExit(1)
