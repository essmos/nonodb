#!/usr/bin/env python3
"""Render contract-measurements.json as the human-readable final report."""
from __future__ import annotations
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "data/coverage/contract-measurements.json"
OUT = ROOT / "data/coverage/contract-report.md"


def fmt(value) -> str:
    if value is None: return "n/a"
    if isinstance(value, float): return f"{value:.6f}"
    return str(value)


def markdown_query(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).replace("|", "\\|")


def main() -> int:
    data = json.loads(SRC.read_text())
    rows = data["rows"]
    measured = [r for r in rows if r["status"] == "measured"]
    gated = [r for r in measured if r.get("gated")]
    perf = data.get("performance_rows", [])
    lines = [
        "# Columnar-sharded measurement contract",
        "",
        f"Build commit: `{data['build']['commit']}`  ",
        f"Daemon sha256: `{data['build']['daemon_sha256']}`  ",
        f"Roots: 1M `{data['roots']['1m']}`, 100M `{data['roots']['100m']}` (symlink view; no copied documents).",
        "",
        "## Separate counts",
        "",
        "| real pass | expected_error | not-run | not_measured_reason | measured | not_compared |",
        "|---:|---:|---:|---:|---:|---:|",
        f"| {data['three_counts']['real_pass']} | {data['three_counts']['expected_error']} | {data['three_counts']['not_run']} | {data['three_counts']['not_measured_reason']} | {data['counts']['measured']} | {data['counts']['not_compared']} |",
        "",
        "## Ratio buckets (indexed/gated rows only)",
        "",
        "| <=3.00x | 3.00-5.00x | >5.00x | scan rows excluded from gate |",
        "|---:|---:|---:|---:|",
        f"| {data['buckets']['at_or_below_3']} | {data['buckets']['between_3_and_5']} | {data['buckets']['above_5']} | {data['buckets']['scan_rows_excluded']} |",
        "",
        "Scan rows are reported separately and are never folded into the indexed 3.00x gate.",
        "",
        "## Six former >5x rows and lookup",
        "",
        "| id | lane | status | 1M ms | 100M ms | ratio | reason / owner |",
        "|---|---|---|---:|---:|---:|---|",
    ]
    for r in perf:
        lines.append(f"| `{r['id']}` | {r['lane']} | {r['status']} | {fmt(r.get('p50_1m_ms'))} | {fmt(r.get('p50_100m_ms'))} | {fmt(r.get('ratio'))} | {r.get('reason','')} |")
    lines += ["", "## Measured rows: exact requests, hashes, runs and explain", "",
              "| id | lane | 1M request | 100M request | sha256 1M / 100M | index | plan | docs examined | cold 1M / 100M ms | warm runs 1M ms | warm runs 100M ms | p50 / p95 1M ms | p50 / p95 100M ms | ratio | verdict |",
              "|---|---|---|---|---|---|---|---:|---:|---|---|---|---:|---:|---|"]
    for r in measured:
        same = r.get("sha_1m") == r.get("sha_100m")
        lines.append(
            f"| `{r['id']}` | {r['lane']} | `{markdown_query(r.get('request_1m'))}` | `{markdown_query(r.get('request_100m'))}` | "
            f"`{r.get('sha_1m')}` / `{r.get('sha_100m')}` ({'match' if same else 'MISMATCH'}) | "
            f"`{markdown_query(r.get('index'))}` | {fmt(r.get('plan'))} | {fmt(r.get('documents_examined'))} | "
            f"{fmt(r.get('cold_1m_ms'))} / {fmt(r.get('cold_100m_ms'))} | `{r.get('runs_1m_ms')}` | `{r.get('runs_100m_ms')}` | "
            f"{fmt(r.get('p50_1m_ms'))} / {fmt(r.get('p95_1m_ms'))} | {fmt(r.get('p50_100m_ms'))} / {fmt(r.get('p95_100m_ms'))} | "
            f"{fmt(r.get('ratio'))} | **{r.get('verdict','')}** |")
    lines += ["", "## All 257 rows: status and named reason", "",
              "| id | status | lane | reason |", "|---|---|---|---|"]
    for r in rows:
        lines.append(f"| `{r['id']}` | {r['status']} | {r['lane']} | {r.get('reason') or ''} |")
    OUT.write_text("\n".join(lines) + "\n")
    print(f"wrote {OUT.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
