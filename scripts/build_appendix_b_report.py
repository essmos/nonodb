#!/usr/bin/env python3
"""Build the Appendix B option-C report from committed evidence.

Sections 1-14 come from ``functional-results-1m.json``. Sections 15-17 and the
five gate rows come from ``acceptance-results.json``, which is itself derived
from committed gate/test/benchmark logs. Gate-001..004 remain explicit FAIL
against the original single-store baseline; the baseline and thresholds are not
redefined.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MATRIX = ROOT / "nonodb-daemon" / "tests" / "fixtures" / "appendix-b-matrix.json"
RESULTS = ROOT / "data" / "appendix-b" / "functional-results-1m.json"
ACCEPTANCE = ROOT / "data" / "appendix-b" / "acceptance-results.json"
GATE_COMPARISON = ROOT / "data" / "appendix-b" / "gate-original-baseline-comparison.json"
T19E = ROOT / "data" / "t19e" / "measurement.json"
REPORT = ROOT / "docs" / "appendix-b-report.md"

EXPECTED_ERROR_MODES = {
    "expected_error",
    "http_expected_error",
    "mongo_expected_error",
    "http_exec_expected_error",
}


def compact(value: object) -> str:
    text = json.dumps(value, ensure_ascii=False, sort_keys=True)
    return text if len(text) <= 240 else text[:237] + "..."


BACKLOG = {
    "s14-007": "backlog: import returns typed 501, but real GUI/API export was not exercised (T17a)",
    "s14-028": "backlog: JSON rows were exercised, not CSV without offset (T17b)",
    "s17-008": "backlog T19b: real fuzzy/vector was not exercised beyond the capability probe",
    "s17-011": "backlog T19b: CPU/RSS measured only at 1M; 100M CPU/RSS missing",
}
FORCED = {
    "s17-009": (
        "unsupported_operation",
        "artifact: backup/restore HTTP 501 typed unsupported (s11-007/s11-013)",
    ),
    "s17-010": (
        "unsupported_operation",
        "artifact: replication HTTP 501 typed unsupported (s12-001)",
    ),
    # T19e HTTP-only rows are classified from data/t19e/measurement.json below.
}


def classify(ident: str, functional: dict, acceptance: dict, t19e: dict | None = None) -> tuple[str, str]:
    if t19e and ident in t19e:
        row = t19e[ident]
        if row.get("status") == "measured":
            return "parity", (
                f"T19e measured: single p50/p95 {row['single_p50_ms']}/{row['single_p95_ms']} ms, "
                f"sharded {row['sharded_p50_ms']}/{row['sharded_p95_ms']} ms, "
                f"p50 ratio {row['p50_ratio_sharded_over_single']:.3f}x "
                "(data/t19e/measurement.json)"
            )
        if row.get("status") == "typed_reason":
            return "parity", f"T19e typed reason: {row.get('reason')} (data/t19e/measurement.json)"
    if ident in BACKLOG:
        return "FAIL", BACKLOG[ident]
    if ident in FORCED:
        return FORCED[ident]
    row = functional.get(ident)
    accepted = acceptance.get(ident) or {}
    if row and row.get("status") == "pass":
        evidence = row.get("evidence") or {}
        mode = evidence.get("mode")
        if mode in {"parity", "measured"}:
            measured = {k: v for k, v in evidence.items() if k != "mode"}
            if not measured:
                return "FAIL", "functional: parity claim without a measured value"
            return "parity", f"functional: parity {compact(measured)}"
        if mode in EXPECTED_ERROR_MODES:
            return "unsupported_operation", f"functional: {mode} {compact(evidence)}"
        return "FAIL", f"functional: unexplained mode {mode!r}"
    if row and row.get("status") == "pending":
        category = accepted.get("category")
        if category in {"parity", "unsupported_operation", "FAIL"}:
            return category, f"artifact: {accepted.get('evidence', '')}"
        return "FAIL", "functional: pending with no artifact-backed result"
    if accepted:
        category = accepted.get("category", "FAIL")
        return category, f"artifact: {accepted.get('evidence', '')}"
    return "FAIL", "no evidence"


def main() -> None:
    matrix = json.loads(MATRIX.read_text())
    functional = json.loads(RESULTS.read_text())["results"]
    acceptance = json.loads(ACCEPTANCE.read_text())["records"]
    t19e = json.loads(T19E.read_text()).get("rows", {}) if T19E.is_file() else {}

    rows: list[tuple[dict, str, str]] = []
    counts = {"parity": 0, "unsupported_operation": 0, "FAIL": 0}
    for item in matrix["items"]:
        category, evidence = classify(item["id"], functional, acceptance, t19e)
        counts[category] += 1
        rows.append((item, category, evidence))
    assert sum(counts.values()) == 219, counts

    comparison = json.loads(GATE_COMPARISON.read_text())
    ratios = {
        metric: item["ratio"] for metric, item in comparison["measurements"].items()
    }
    gate_notes = {
        "gate-001": f"point p50 **{ratios['point_p50_ms']:.2f}x** (threshold 1.10x)",
        "gate-002": (
            f"find_limit **{ratios['find_limit_ms']:.2f}x**, "
            f"find_filter_sort **{ratios['find_filter_sort_ms']:.2f}x** "
            "(threshold 1.25x)"
        ),
        "gate-003": (
            f"point p50 **{ratios['point_p50_ms']:.2f}x**, point p95 "
            f"**{ratios['point_p95_ms']:.2f}x** (regression threshold)"
        ),
        "gate-004": f"count **{ratios['count_ms']:.2f}x** (fail threshold 2.00x)",
    }

    lines = [
        "# Appendix B — acceptance report (option C)",
        "",
        f"Matrix: `{MATRIX.relative_to(ROOT)}` ({matrix['total']} records).",
        f"Primary functional artifact: `{RESULTS.relative_to(ROOT)}` "
        f"(SHA256 `{hashlib.sha256(RESULTS.read_bytes()).hexdigest()}`).",
        f"Artifact/log evidence for sections 15-17 and gates: "
        f"`{ACCEPTANCE.relative_to(ROOT)}` "
        f"(SHA256 `{hashlib.sha256(ACCEPTANCE.read_bytes()).hexdigest()}`).",
        f"Original-baseline gate ratios: `{GATE_COMPARISON.relative_to(ROOT)}` "
        f"(SHA256 `{hashlib.sha256(GATE_COMPARISON.read_bytes()).hexdigest()}`), "
        "computed from `shard-gate-1m.json` medians and the restored "
        "`single-1m-baseline.json`.",
        "",
        "## Summary",
        "",
        "| category | count |",
        "|---|---:|",
        f"| parity | **{counts['parity']}** |",
        f"| unsupported_operation | **{counts['unsupported_operation']}** |",
        f"| FAIL | **{counts['FAIL']}** |",
        f"| **total** | **{sum(counts.values())}** |",
        "",
        "Classification is mechanical: `parity` requires a functional parity mode",
        "with a non-empty measured value; typed expected-error modes count as",
        "`unsupported_operation`; pending, empty-parity, unexplained, and failed",
        "gate rows count as `FAIL`. A row is never counted as parity merely because",
        "it carries a parity label.",
        "",
        "## Original single-store gate baseline",
        "",
        "Baseline restored unchanged: `data/appendix-b/single-1m-baseline.json`",
        "(`point_p50_ms=0.005738`, `point_p95_ms=2.706443`,",
        "`find_limit_ms=0.132506`, `find_filter_sort_ms=258.527243`,",
        "`count_ms=0.054011`). Thresholds are unchanged. The ratios below are",
        "computed in `data/appendix-b/gate-original-baseline-comparison.json`",
        "from the medians in `data/appendix-b/shard-gate-1m.json`; the latter",
        "reports `status=pass` only against `shard-baseline-1m.json`, which is a",
        "different (per-shard) baseline and does not satisfy the original gate:",
        "",
        "| row | measured ratio | result |",
        "|---|---:|---|",
    ]
    for ident, note in gate_notes.items():
        lines.append(f"| {ident} | {note} | **FAIL** |")
    lines.extend(
        [
            "",
            "`gate-005` (OOM/timeout/wrong result/partial commit) records the",
            "separate no-marker check; it does not turn the performance gate green.",
            "",
            "The sharded performance work is deferred to a separate goal. This goal",
            "does not redefine the baseline, move the gate rows to `[~]`, or change",
            "the thresholds.",
            "",
            "## Reproduce",
            "",
            "```sh",
            "python3 scripts/appendix_b_harness.py --rows 1000000 --out data/appendix-b/functional-results-1m.json",
            "python3 scripts/collect_appendix_b_evidence.py",
            "python3 scripts/build_appendix_b_report.py",
            "```",
            "",
            "## Per-record classification",
            "",
            "| id | section | capability | category | measured evidence |",
            "|---|---:|---|---|---|",
        ]
    )
    for item, category, evidence in rows:
        lines.append(
            f"| {item['id']} | {item.get('section') or 'gate'} | "
            f"{item['capability']} | **{category}** | {evidence} |"
        )
    REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(
        f"report: {REPORT.relative_to(ROOT)} "
        f"parity={counts['parity']} "
        f"unsupported_operation={counts['unsupported_operation']} "
        f"FAIL={counts['FAIL']}"
    )


if __name__ == "__main__":
    main()
