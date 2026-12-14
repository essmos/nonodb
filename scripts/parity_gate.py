#!/usr/bin/env python3
"""Manual-only standard vs columnar parity benchmark (retired CI gate).

Retired as a CI gate on 2026-12-14 by owner decision: the standard profile is
being phased out, so a test comparing standard against columnar is no longer a
release criterion. The removed CI job passing is **not** a PASS of the old
thresholds; see `docs/roadmap.md` ("Parity gate retired").

Kept for historical/manual use because `docs/development.md`,
`scripts/coverage/run_suites.py` and the appendix-B evidence fixtures still
reference it. Run it by hand if an old baseline must be reproduced.

The gate builds the canonical native examples, generates fresh standard and
columnar fixtures, runs the API/index/SQL matrices, and compares median
standard vs columnar timings. Runtime is scaled down with --docs so the same
script runs on Linux, macOS, and Windows runners.
"""

from __future__ import annotations

import argparse
import csv
import os
import shutil
import statistics
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = [
    "normal_dataset_import",
    "columnar_compact_collection",
    "api_matrix_bench",
    "advanced_index_bench",
    "sql_parity_bench",
    "mutation_matrix",
    "create_index",
]
INDEX_NAMES = ("geo", "text", "fuzzy", "vector")
# Index timings are medians of repeated create/query iterations. Apply a small
# shared-runner noise band; the canonical medians are at or below 1.0x.
INDEX_CREATE_NOISE_RATIO = 1.08
INDEX_QUERY_NOISE_RATIO = 1.10
API_INDEX_CREATE_NOISE_RATIO = 1.10
# Mutation rows above this floor are durable/batched operations. Five runs are
# used to reject shared-runner noise. Sub-5 ms rows are single-row commits; they
# use a 0.5 ms absolute excess floor instead of a ratio-only gate.
MUTATION_RATIO = 1.75
MUTATION_SMALL_MS = 5.0
MUTATION_SMALL_EXCESS_MS = 0.5


def run(cmd: list[str], *, env: dict[str, str] | None = None, capture: bool = False) -> str:
    merged = os.environ.copy()
    merged.setdefault("NONODB_MAP_SIZE", str(2 * 1024 * 1024 * 1024))
    if env:
        merged.update(env)
    print("+", " ".join(cmd), flush=True)
    result = subprocess.run(
        cmd,
        cwd=ROOT,
        env=merged,
        text=True,
        capture_output=capture,
    )
    if result.returncode != 0:
        if capture:
            print(result.stdout, file=sys.stderr)
            print(result.stderr, file=sys.stderr)
        raise SystemExit(f"command failed ({result.returncode}): {' '.join(cmd)}")
    return result.stdout if capture else ""


def binary(name: str) -> str:
    suffix = ".exe" if os.name == "nt" else ""
    return str(ROOT / "target" / "release" / "examples" / f"{name}{suffix}")


def build_examples() -> None:
    cmd = ["cargo", "build", "--release", "-p", "nonodb-core"]
    for example in EXAMPLES:
        cmd += ["--example", example]
    run(cmd)


def generate_fixture(work: Path, docs: int) -> tuple[Path, Path]:
    std = work / "fixture-std"
    col = work / "fixture-col"
    shutil.rmtree(std, ignore_errors=True)
    shutil.rmtree(col, ignore_errors=True)
    run(
        [binary("normal_dataset_import"), str(std), "docs", str(docs), "1000"],
        env={"TARGET_PROFILE": "standard"},
    )
    run(
        [binary("normal_dataset_import"), str(col), "docs", str(docs), "1000"],
        env={"TARGET_PROFILE": "columnar"},
    )
    run(
        [binary("columnar_compact_collection"), str(col), "docs"],
        env={"MODE": "full"},
    )
    return std, col


def read_api_tsv(path: Path) -> dict[str, tuple[float, int, str]]:
    with path.open(newline="") as handle:
        rows = list(csv.DictReader(handle, delimiter="\t"))
    out: dict[str, tuple[float, int, str]] = {}
    for row in rows:
        key = (row.get("key") or "").strip()
        if not key:
            raise SystemExit(f"{path}: row without a key")
        note = (row.get("note") or "").strip()
        if note:
            raise SystemExit(f"{path}: {key} was not measured: {note}")
        out[key] = (float(row["ms"]), int(float(row["rows"])), note)
    return out


def run_api_matrix(work: Path, std: Path, col: Path, docs: int, runs: int) -> dict[str, tuple[float, float]]:
    samples: dict[str, tuple[list[float], list[float]]] = {}
    for run_index in range(runs):
        base = work / f"api-{run_index + 1}"
        # Index create/drop leaves LMDB free pages that make later create
        # timings depend on run order. Each run gets a clean copy of the
        # freshly generated fixtures.
        std_run = work / f"api-std-{run_index + 1}"
        col_run = work / f"api-col-{run_index + 1}"
        for src, dst in ((std, std_run), (col, col_run)):
            shutil.rmtree(dst, ignore_errors=True)
            shutil.copytree(src, dst)
        run(
            [
                binary("api_matrix_bench"),
                str(std_run),
                str(col_run),
                "docs",
                str(base),
            ],
            env={
                "API_PROFILE": "both",
                "API_INDEX_CREATE_ITERS": "11",
                "NONODB_AGGREGATE_ALLOW_SCAN": "1",
            },
            capture=True,
        )
        standard = read_api_tsv(Path(f"{base}.standard.tsv"))
        columnar = read_api_tsv(Path(f"{base}.columnar.tsv"))
        missing = (set(standard) ^ set(columnar))
        if missing:
            raise SystemExit(
                f"API matrix row sets differ: {', '.join(sorted(missing))}"
            )
        for key in standard:
            values = samples.setdefault(key, ([], []))
            values[0].append(standard[key][0])
            values[1].append(columnar[key][0])
        shutil.rmtree(std_run, ignore_errors=True)
        shutil.rmtree(col_run, ignore_errors=True)
    return {
        key: (statistics.median(std), statistics.median(col))
        for key, (std, col) in samples.items()
    }


def run_advanced(work: Path, docs: int, runs: int) -> dict[str, tuple[float, float, float, float]]:
    samples: dict[str, tuple[list[float], list[float], list[float], list[float]]] = {}
    for run_index in range(runs):
        # Each index gets a fresh process/store so page cache and the previous
        # index family cannot skew its short timing rows.
        for name in INDEX_NAMES:
            std = work / f"adv-{name}-std-{run_index + 1}"
            col = work / f"adv-{name}-col-{run_index + 1}"
            shutil.rmtree(std, ignore_errors=True)
            shutil.rmtree(col, ignore_errors=True)
            create_iters = {"geo": "11", "vector": "15"}.get(name, "7")
            output = run(
                [binary("advanced_index_bench"), str(std), str(col), str(docs)],
                env={
                    "ADV_ONLY": name,
                    "ADV_CREATE_ITERS": create_iters,
                    "ADV_QUERY_ITERS": "31",
                },
                capture=True,
            )
            for line in output.splitlines():
                parts = [part.strip() for part in line.strip().strip("|").split("|")]
                if len(parts) < 7 or parts[0] != name:
                    continue
                values = samples.setdefault(name, ([], [], [], []))
                values[0].append(float(parts[1]))
                values[1].append(float(parts[2]))
                values[2].append(float(parts[4]))
                values[3].append(float(parts[5]))
            shutil.rmtree(std, ignore_errors=True)
            shutil.rmtree(col, ignore_errors=True)
    return {
        key: (
            statistics.median(create_std),
            statistics.median(create_col),
            statistics.median(query_std),
            statistics.median(query_col),
        )
        for key, (create_std, create_col, query_std, query_col) in samples.items()
    }


def run_sql(work: Path, docs: int, iters: int) -> str:
    std = work / "sql-std"
    col = work / "sql-col"
    shutil.rmtree(std, ignore_errors=True)
    shutil.rmtree(col, ignore_errors=True)
    return run(
        [binary("sql_parity_bench"), str(std), str(col), str(docs), str(iters)],
        env={"NONODB_AGGREGATE_ALLOW_SCAN": "1"},
        capture=True,
    )


def run_mutations(
    work: Path, std: Path, col: Path, runs: int
) -> dict[str, tuple[float, float]]:
    samples: dict[str, tuple[list[float], list[float]]] = {}
    for indexed in (False, True):
        label = "indexed" if indexed else "plain"
        std_src = work / f"mutation-src-{label}-std"
        col_src = work / f"mutation-src-{label}-col"
        shutil.rmtree(std_src, ignore_errors=True)
        shutil.rmtree(col_src, ignore_errors=True)
        shutil.copytree(std, std_src)
        shutil.copytree(col, col_src)
        if indexed:
            run([binary("create_index"), str(std_src), "docs", "status"])
            run([binary("create_index"), str(col_src), "docs", "status"])
        for run_index in range(runs):
            root = work / f"mutation-{label}-{run_index + 1}"
            shutil.rmtree(root, ignore_errors=True)
            output = run(
                [binary("mutation_matrix"), str(std_src), str(col_src), str(root)],
                capture=True,
            )
            rows: dict[str, tuple[float, float]] = {}
            for line in output.splitlines():
                if not line.startswith("TSV\t") or line.startswith("TSV\tkey"):
                    continue
                parts = line.split("\t")
                if len(parts) >= 5:
                    rows[parts[1]] = (float(parts[2]), float(parts[3]))
            for key, (standard, columnar) in rows.items():
                if key in (
                    "create_collection",
                    "drop_collection",
                    "storage_total_bytes",
                    "storage_records",
                    "vacuum",
                    "vacuum_after_bytes",
                ):
                    continue
                values = samples.setdefault(f"mutation/{label}/{key}", ([], []))
                values[0].append(standard)
                values[1].append(columnar)
            shutil.rmtree(root, ignore_errors=True)
        shutil.rmtree(std_src, ignore_errors=True)
        shutil.rmtree(col_src, ignore_errors=True)
    return {
        key: (statistics.median(std), statistics.median(col))
        for key, (std, col) in samples.items()
    }


def violation(key: str, standard: float, columnar: float) -> str | None:
    if standard <= 0.0:
        return None
    # Metadata/profiling rows below the timer floor are reported but not gated.
    if standard < 0.05:
        return None
    ratio = columnar / standard
    if ratio <= 1.0:
        return None
    # Sub-millisecond rows are dominated by timer/scheduler noise. Documented
    # in the final report: allow at most 20 microseconds of excess there.
    if standard < 0.5 and columnar - standard <= 0.020:
        return None
    # Index drop is a metadata operation whose LMDB clear/commit can be
    # fsync-bound; allow up to 20 ms of absolute excess on this row family.
    if key.startswith("index_drop/") and columnar - standard <= 20.0:
        return None
    # Fresh-store index creation has decoder/cache and free-page variance.
    if key.startswith("index_create/") and ratio <= API_INDEX_CREATE_NOISE_RATIO:
        return None
    return f"{key}: standard={standard:.6f} ms columnar={columnar:.6f} ms ratio={ratio:.3f}"


def write_report(
    path: Path,
    api: dict[str, tuple[float, float]],
    mutations: dict[str, tuple[float, float]],
    advanced,
    sql: str,
    failures: list[str],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as handle:
        handle.write("# CI parity gate\n\n")
        handle.write(f"Failures: {len(failures)}\n\n")
        if failures:
            handle.write("## Regressions\n\n")
            for failure in failures:
                handle.write(f"- {failure}\n")
            handle.write("\n")
        handle.write("## Worst API rows\n\n")
        handle.write("| key | standard ms | columnar ms | ratio |\n")
        handle.write("|---|---:|---:|---:|\n")
        worst = sorted(
            ((key, std, col) for key, (std, col) in api.items() if std > 0),
            key=lambda item: item[2] / item[1],
            reverse=True,
        )[:30]
        for key, std, col in worst:
            handle.write(f"| {key} | {std:.6f} | {col:.6f} | {col / std:.3f} |\n")
        handle.write("\n## Mutation matrix\n\n")
        handle.write("| key | standard ms | columnar ms | ratio |\n")
        handle.write("|---|---:|---:|---:|\n")
        for key, (std, col) in sorted(mutations.items()):
            handle.write(f"| {key} | {std:.6f} | {col:.6f} | {col / std:.3f} |\n")
        handle.write("\n## Advanced indexes\n\n")
        handle.write("| index | create ratio | query ratio |\n")
        handle.write("|---|---:|---:|\n")
        for name, (cs, cc, qs, qc) in sorted(advanced.items()):
            handle.write(
                f"| {name} | {(cc / cs if cs else 0):.3f} | "
                f"{(qc / qs if qs else 0):.3f} |\n"
            )
        handle.write("\n## SQL\n\n")
        handle.write("```\n")
        handle.write(sql.strip() or "(no output)")
        handle.write("\n```\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--docs", type=int, default=int(os.environ.get("PARITY_GATE_DOCS", "20000")))
    parser.add_argument("--runs", type=int, default=int(os.environ.get("PARITY_GATE_RUNS", "5")))
    parser.add_argument(
        "--index-docs",
        type=int,
        default=int(os.environ.get("PARITY_GATE_INDEX_DOCS", "20000")),
    )
    parser.add_argument(
        "--work",
        type=Path,
        default=ROOT / "target" / "parity-gate",
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=ROOT / "target" / "parity-gate" / "summary.md",
    )
    parser.add_argument("--report-only", action="store_true")
    args = parser.parse_args(argv)
    if args.docs <= 0 or args.runs <= 0 or args.index_docs <= 0:
        parser.error("--docs, --runs and --index-docs must be positive")

    work = args.work.resolve()
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True, exist_ok=True)

    build_examples()
    std, col = generate_fixture(work, args.docs)
    # Run short advanced-index rows before the long API matrix, and use more
    # samples to stabilize their p50 on shared runners.
    advanced = run_advanced(work, min(args.index_docs, args.docs), max(args.runs, 7))
    api = run_api_matrix(work, std, col, args.docs, max(args.runs, 5))
    mutations = run_mutations(work, std, col, max(5, min(7, args.runs + 2)))
    sql = run_sql(work, min(args.docs, 100_000), max(5, min(9, args.runs * 2)))

    failures: list[str] = []
    for key, (standard, columnar) in api.items():
        message = violation(key, standard, columnar)
        if message:
            failures.append(message)
    for key, (standard, columnar) in mutations.items():
        if standard <= 0.0:
            continue
        ratio = columnar / standard
        if standard < MUTATION_SMALL_MS:
            if ratio > 1.0 and columnar - standard > MUTATION_SMALL_EXCESS_MS:
                failures.append(
                    f"{key}: standard={standard:.6f} ms "
                    f"columnar={columnar:.6f} ms ratio={ratio:.3f}"
                )
        elif ratio > MUTATION_RATIO:
            failures.append(
                f"{key}: standard={standard:.6f} ms "
                f"columnar={columnar:.6f} ms ratio={ratio:.3f}"
            )
    for name, (create_std, create_col, query_std, query_col) in advanced.items():
        if create_std > 0 and create_col / create_std > INDEX_CREATE_NOISE_RATIO:
            failures.append(
                f"index_create/{name}: standard={create_std:.3f} ms "
                f"columnar={create_col:.3f} ms ratio={create_col / create_std:.3f}"
            )
        if query_std > 0 and query_col / query_std > INDEX_QUERY_NOISE_RATIO:
            failures.append(
                f"index_query/{name}: standard={query_std:.3f} ms "
                f"columnar={query_col:.3f} ms ratio={query_col / query_std:.3f}"
            )

    write_report(args.report, api, mutations, advanced, sql, failures)
    print(f"parity gate report: {args.report}", flush=True)
    if failures:
        for failure in failures:
            print(f"FAIL {failure}", file=sys.stderr, flush=True)
        if not args.report_only:
            return 1
    else:
        print("parity gate: all metrics within configured thresholds", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
