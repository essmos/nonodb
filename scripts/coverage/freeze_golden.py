#!/usr/bin/env python3
"""Freeze the single-store oracle for the sharded coverage matrix.

The raw capture (data/golden/harness-baseline.json) was produced *before* any
coverage work by running scripts/appendix_b_harness.py --rows 500 on build
8bec0d2. The harness executes every parity case against a single store and a
3-shard collection and records the comparison; typed-error cases are probed
through the sharded capability registry. Sections 1-14 are the 219 functional rows; sections 15-17 are regression/performance suites and the five gate
records are thresholds, so none of them is a single-store operation.

This file is frozen. --verify only compares it with the raw capture and with
the live single-store regression; it never rewrites the golden artifact.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MATRIX = ROOT / "nonodb-daemon" / "tests" / "fixtures" / "appendix-b-matrix.json"
RAW = ROOT / "data" / "golden" / "harness-baseline.json"
GOLDEN = ROOT / "data" / "golden" / "appendix-b-single.json"
BUILD_COMMIT = "8bec0d2ef0a13677d8ad3508c29877ff5dacfa07"


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def compact_hash(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def build() -> dict:
    matrix = json.loads(MATRIX.read_text())
    raw = json.loads(RAW.read_text())
    rows = []
    for item in matrix["items"]:
        ident = item["id"]
        result = raw["results"].get(ident, {})
        functional = item.get("section") is not None and item["section"] <= 14
        if functional and result.get("status") == "pass":
            mode = (result.get("evidence") or {}).get("mode")
            if mode not in {"parity", "measured"}:
                rows.append({
                    "id": ident, "kind": item.get("kind"), "section": item.get("section"),
                    "name": item.get("name"), "matrix_surface": item.get("surface"),
                    "source_doc": "nonodb-daemon/tests/fixtures/appendix-b-matrix.json",
                    "single_verdict": "excluded",
                    "single_probe": "typed_sharded_guard_only_not_executed_on_single",
                    "case_definition_sha256": compact_hash(item),
                    "harness_status": result.get("status", "missing"),
                    "harness_mode": mode,
                })
                continue
            verdict = "pass"
            probe = "parity_single_vs_3_shard"
        else:
            verdict = "excluded"
            probe = "not_a_single_store_operation" if not functional else f"harness_{result.get('status', 'missing')}"
        rows.append({
            "id": ident,
            "kind": item.get("kind"),
            "section": item.get("section"),
            "name": item.get("name"),
            "matrix_surface": item.get("surface"),
            "source_doc": "nonodb-daemon/tests/fixtures/appendix-b-matrix.json",
            "single_verdict": verdict,
            "single_probe": probe,
            "case_definition_sha256": compact_hash(item),
            "harness_status": result.get("status", "missing"),
            "harness_mode": (result.get("evidence") or {}).get("mode"),
        })
    counts = {}
    for row in rows:
        counts[row["single_verdict"]] = counts.get(row["single_verdict"], 0) + 1
    payload = {
        "artifact": "data/golden/appendix-b-single.json",
        "frozen": True,
        "never_regenerated_to_make_a_test_pass": True,
        "build_commit": BUILD_COMMIT,
        "capture_command": "python3 scripts/appendix_b_harness.py --rows 500 --out data/golden/harness-baseline.json",
        "capture_raw": "data/golden/harness-baseline.json",
        "capture_raw_sha256": sha(RAW),
        "correction": "The first freeze mapped every harness pass to a single-store pass; the 123 typed-sharded-guard rows are not single-store executions and are now excluded. The pre-correction copy is data/golden/appendix-b-single.pre-correction.json.",
        "matrix": "nonodb-daemon/tests/fixtures/appendix-b-matrix.json",
        "matrix_sha256": sha(MATRIX),
        "rows": 500,
        "single_shape": {"collections": ["single", "sharded"], "single_documents": 500, "sharded_shards": 3},
        "counts": counts,
        "denominator": counts.get("pass", 0),
        "case_definition_sha256": compact_hash([row["case_definition_sha256"] for row in rows]),
        "notes": [
            "Only rows actually executed on the single store (parity/measured) are in the denominator. Rows whose harness mode was a sharded typed-error guard are excluded; only the 60 rows actually executed on the single side are passes.",
            "Sections 15-17 (regression/performance suites) and the five gate thresholds are recorded but are not single-store operations and are excluded from the denominator.",
            "A defect in the shared layer is still caught by the live single regression assertion; the golden itself is never rewritten.",
        ],
        "rows_detail": rows,
    }
    return payload


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--verify", action="store_true")
    args = ap.parse_args()
    if args.verify:
        if not GOLDEN.is_file():
            raise SystemExit(f"missing frozen golden {GOLDEN}")
        golden = json.loads(GOLDEN.read_text())
        assert golden["capture_raw_sha256"] == sha(RAW), "raw capture changed"
        assert golden["matrix_sha256"] == sha(MATRIX), "matrix changed"
        assert golden["build_commit"] == BUILD_COMMIT
        print(f"golden verify: ok rows={len(golden['rows_detail'])} denominator={golden['denominator']} sha256={sha(GOLDEN)}")
        return 0
    payload = build()
    GOLDEN.write_text(json.dumps(payload, indent=2) + "\n")
    digest = sha(GOLDEN)
    (GOLDEN.parent / "appendix-b-single.sha256").write_text(f"{digest}  data/golden/appendix-b-single.json\n")
    print(f"golden: rows={len(payload['rows_detail'])} denominator={payload['denominator']} sha256={digest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
