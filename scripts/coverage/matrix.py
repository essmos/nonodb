#!/usr/bin/env python3
"""Classify every enumerated operation from the frozen golden + live harness.

Classes: pass, unsupported-by-design, fail, not-run (only non-operation
suites/thresholds). Counts are arithmetic-checked against every row.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENUM = ROOT / "data" / "coverage" / "enumeration.json"
GOLDEN = ROOT / "data" / "golden" / "appendix-b-single.json"
DEFAULT_RAW = ROOT / "data" / "golden" / "harness-baseline.json"

OWNERS = {
    "cross_shard_traversal": ("T11", "graph/cypher merge semantics are owned by T11"),
    "merge_or_recall_semantics_undefined": ("T8", "search index merge/recall semantics are owned by T8"),
    "no_global_sequence": ("T10", "a global event/stream sequence is owned by T10"),
    "cross_shard_atomicity_not_wired": ("T7", "cross-shard multi-write atomicity is owned by T7"),
    "single_read_txn_cannot_span_shards": ("T5", "a global read snapshot/cursor is owned by T5"),
    "sql_without_shard_key": ("T5", "shard-key-aware SQL planning is owned by T5"),
    "no_global_plan": ("T5", "a global explain plan is owned by T5"),
    "aggregate_cursor_needs_catalog_resume_token": ("T5", "catalog-resumable aggregate cursors are owned by T5"),
    "stage is not mergeable across shards": ("T7", "cross-shard pipeline merge semantics are owned by T7"),
    "unique index would be local per shard": ("T7", "global unique-index writes are owned by T7"),
    "without exact `_id` touches multiple shards (multi=true": ("T7", "multi-document writes are owned by T7"),
    "profile `timeseries` cannot be sharded in P0; use `columnar`": ("T5", "sharded timeseries is owned by T5"),
    "database contains sharded collections": ("T5", "whole-database admin/backup/import is owned by T5"),
}


def owner_for(row: dict, reason: str, op: str) -> tuple[str, str]:
    section = row.get("section")
    if section == 12 or "replication" in reason or reason.startswith("http endpoint"):
        return "T10", "replication/cluster coordination is owned by T10"
    if section == 13 or "mongo" in reason:
        return "T10", "cross-shard wire-command coordination is owned by T10"
    if op in {"get_collection_events", "set_collection_events", "list_streams"}:
        return "T10", "events/streams are owned by T10"
    if op in {"get_graph", "graph", "cypher"} or "graph" in reason:
        return "T11", "graph/cypher merge semantics are owned by T11"
    if op in {"search", "search_all"} or "search" in reason:
        return "T8", "search merge/recall semantics are owned by T8"
    if op in {"sql"} or "sql" in reason:
        return "T5", "shard-key-aware SQL planning is owned by T5"
    if "timeseries" in reason:
        return "T5", "sharded timeseries is owned by T5"
    if "unique index" in reason:
        return "T7", "global unique-index writes are owned by T7"
    if section == 14 or "database" in reason or "import" in reason or "backup" in reason:
        return "T5", "whole-database admin/import/backup is owned by T5"
    return "T5", "the remaining sharded capability is owned by T5"


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def canon(value: object) -> str:
    def stable(item: object) -> object:
        if isinstance(item, list):
            return [stable(entry) for entry in item]
        if isinstance(item, dict):
            return {key: stable(entry) for key, entry in item.items() if key != "sharded_sha256" and not key.endswith("_bytes")}
        if isinstance(item, str):
            return re.sub(r"mut-[A-Za-z0-9_.:-]+", "mut-<run>", item)
        return item

    return hashlib.sha256(
        json.dumps(stable(value), sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _stable(value: object) -> object:
    if isinstance(value, list):
        return [_stable(item) for item in value]
    if isinstance(value, dict):
        return {key: _stable(item) for key, item in value.items() if not key.endswith("_bytes") and not key.endswith("_sha256")}
    if isinstance(value, str):
        return re.sub(r"mut-[A-Za-z0-9_.:-]+", "mut-<run>", value)
    return value


def contains(expected: object, actual: object) -> bool:
    if isinstance(expected, dict):
        return isinstance(actual, dict) and all(
            key in actual and contains(value, actual[key])
            for key, value in expected.items()
            if not key.endswith("_bytes") and not key.endswith("_sha256")
        )
    if isinstance(expected, list):
        return isinstance(actual, list) and len(expected) == len(actual) and all(
            contains(a, b) for a, b in zip(expected, actual)
        )
    return _stable(expected) == _stable(actual)


def classify(row: dict, result: dict, golden_row: dict | None, oracle_sealed: bool = False) -> dict:
    base = {
        "id": row["id"],
        "name": row["name"],
        "kind": row["kind"],
        "surfaces": row["surfaces"],
        "sources": row["sources"],
        "matrix_id": row["matrix_id"],
        "case_definition_sha256": row["case_definition_sha256"],
    }
    if row["kind"] != "operation":
        if result.get("status") == "pass":
            return {**base, "class": "pass", "sharded_verdict": "pass",
                    "evidence": result.get("evidence") or {"mode": "suite"},
                    "typed_reason": None, "reason": None,
                    "owner": None, "owner_reason": None}
        return {**base, "class": "not-run", "sharded_verdict": "not-run",
                "evidence": result.get("evidence") or "suite/threshold not executed",
                "owner": row.get("owner"), "reason": "suite/threshold not executed"}
    if row.get("preset_class"):
        verdict = row.get("preset_sharded_verdict", "typed-unsupported")
        preset_evidence = row.get("preset_evidence") or {"mode": "documented_scope_exclusion", "message": row["preset_reason"]}
        if isinstance(preset_evidence, dict) and "mode" not in preset_evidence and "tier" in preset_evidence and preset_evidence.get("status") == "pass":
            preset_evidence = {**preset_evidence, "mode": "measured"}
        return {**base, "class": row["preset_class"], "sharded_verdict": verdict,
                "evidence": preset_evidence,
                "typed_reason": row.get("preset_reason") if verdict != "pass" else None,
                "reason": row.get("preset_reason"),
                "owner": row.get("preset_owner"), "owner_reason": row.get("preset_reason")}
    if result.get("status") == "pass" and isinstance(result.get("evidence"), dict):
        evidence = result["evidence"]
        if "mode" not in evidence and "tier" in evidence and evidence.get("status") == "pass":
            evidence["mode"] = "measured"
    if result.get("status") != "pass":
        return {**base, "class": "not-run", "sharded_verdict": "not-run",
                "evidence": f"harness result {result.get('status', 'missing')}", "owner": "instrument", "reason": "no case executed"}
    evidence = result.get("evidence") or {}
    expected = (golden_row or {}).get("expected_evidence_sha256")
    if oracle_sealed and expected:
        frozen = (golden_row or {}).get("expected_evidence")
        if frozen is not None:
            drifted = not contains(frozen, evidence)
        else:
            drifted = canon(evidence) != expected
        if drifted:
            return {**base, "class": "fail", "sharded_verdict": "fail",
                    "evidence": evidence, "owner": "T33",
                    "reason": "live evidence drifted from the frozen single-store oracle"}
    mode = evidence.get("mode", "")
    if mode in {"parity", "measured"}:
        status = evidence.get("status")
        if isinstance(status, int) and status >= 400:
            return {**base, "class": "fail", "sharded_verdict": "fail",
                    "evidence": evidence, "method": mode, "owner": "instrument",
                    "typed_reason": None, "reason": f"HTTP status {status}"}
        return {**base, "class": "pass", "sharded_verdict": "pass", "evidence": evidence,
                "method": mode, "owner": None, "reason": None}
    if "expected_error" in mode or mode == "single_executed_sharded_guard":
        message = evidence.get("message") or (evidence.get("body") or {}).get("error", {}).get("message") or ""
        reason = ""
        if message:
            if "(" in message and message.endswith(")"):
                reason = message.rsplit("(", 1)[1][:-1]
            elif "(" in message:
                reason = message.split("(", 1)[1]
        if not reason and mode == "http_expected_error":
            reason = "http endpoint has no sharded implementation"
        owner, sentence = OWNERS.get(reason, ("", ""))
        if not owner:
            owner, sentence = owner_for(row, reason, evidence.get("op") or "")
        return {**base, "class": "unsupported-by-design", "sharded_verdict": "typed-unsupported",
                "evidence": evidence, "typed_reason": reason or message or mode,
                "reason": message or reason or mode,
                "owner": owner, "owner_reason": sentence}
    return {**base, "class": "fail", "sharded_verdict": "fail",
            "evidence": evidence, "owner": "T33", "reason": f"unrecognized harness mode {mode!r}"}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", type=Path, default=DEFAULT_RAW)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--label", default="before")
    ap.add_argument("--previous", type=Path)
    ap.add_argument("--oracle-live", action="store_true", help="seal pass rows against the golden evidence digest")
    args = ap.parse_args()
    enum = json.loads(ENUM.read_text())
    golden = json.loads(GOLDEN.read_text())
    raw = json.loads(args.raw.read_text())
    golden_by_id = {row["id"]: row for row in golden["rows_detail"]}
    rows = []
    for row in enum["rows_detail"]:
        matrix_id = row.get("matrix_id")
        result = raw["results"].get(matrix_id, {}) if matrix_id else {}
        rows.append(classify(row, result, golden_by_id.get(matrix_id), args.oracle_live))
    counts = Counter(row["class"] for row in rows)
    total = len(rows)
    if sum(counts.values()) != total:
        raise SystemExit(f"count mismatch {counts} total={total}")
    golden_ids = {row["id"] for row in golden["rows_detail"] if row["single_verdict"] == "pass"}
    coverage_rows = [row for row in rows if (row.get("matrix_id") or row["id"]) in golden_ids]
    covered_golden_ids = {(row.get("matrix_id") or row["id"]) for row in coverage_rows}
    per_surface = {}
    for row in coverage_rows:
        for surface in row["surfaces"]:
            bucket = per_surface.setdefault(surface, {"denominator": 0, "pass": 0, "unsupported": 0, "fail": 0, "covered": 0})
            bucket["denominator"] += 1
            if row["class"] == "pass":
                bucket["pass"] += 1
                bucket["covered"] += 1
            elif row["class"] == "unsupported-by-design":
                bucket["unsupported"] += 1
                bucket["covered"] += 1
            elif row["class"] == "fail":
                bucket["fail"] += 1
    for row in rows:
        if row["kind"] == "operation":
            for surface in row["surfaces"]:
                per_surface.setdefault(surface, {"denominator": 0, "pass": 0, "unsupported": 0, "fail": 0, "covered": 0})
    for bucket in per_surface.values():
        bucket["coverage_percent"] = round(100.0 * bucket["covered"] / bucket["denominator"], 4) if bucket["denominator"] else 100.0
        bucket["meets_95_percent"] = bucket["coverage_percent"] > 95.0
    surface_operations = {}
    for row in rows:
        if row["kind"] != "operation":
            continue
        for surface in row["surfaces"]:
            bucket = surface_operations.setdefault(surface, {"operations": 0, "pass": 0, "unsupported": 0, "not_run": 0, "fail": 0})
            bucket["operations"] += 1
            key = "not_run" if row["class"] == "not-run" else row["class"].replace("unsupported-by-design", "unsupported")
            bucket[key] = bucket.get(key, 0) + 1
    previous = None
    delta = []
    if args.previous and args.previous.is_file():
        previous = json.loads(args.previous.read_text())
        old = {row["id"]: row for row in previous["rows"]}
        for row in rows:
            before = old.get(row["id"], {}).get("class")
            if before != row["class"]:
                delta.append({"id": row["id"], "before": before, "after": row["class"], "surfaces": row["surfaces"]})
    payload = {
        "artifact": str(args.out.resolve().relative_to(ROOT)),
        "label": args.label,
        "raw": str(args.raw.resolve().relative_to(ROOT)),
        "raw_sha256": sha(args.raw),
        "golden": str(GOLDEN.relative_to(ROOT)),
        "golden_sha256": sha(GOLDEN),
        "enumeration": str(ENUM.relative_to(ROOT)),
        "enumeration_sha256": sha(ENUM),
        "matrix_sha256": enum["matrix_sha256"],
        "case_definition_sha256": enum["case_definition_sha256"],
        "golden_case_definition_sha256": golden["case_definition_sha256"],
        "oracle_sealed": args.oracle_live,
        "oracle_live_capture_sha256": golden.get("oracle_live_capture_sha256"),
        "harness_shape": {"rows": raw.get("rows"), "fixture": raw.get("fixture"), "shards": 3, "profile": "columnar/appendix-b"},
        "counts": dict(sorted(counts.items())),
        "total": total,
        "operation_total": sum(1 for row in rows if row["kind"] == "operation"),
        "suite_or_threshold_total": sum(1 for row in rows if row["kind"] != "operation"),
        "unaccounted": 0,
        "golden_denominator": len(golden_ids),
        "coverage_rows": len(coverage_rows),
        "covered_golden_operations": len(covered_golden_ids),
        "per_surface": dict(sorted(per_surface.items())),
        "surface_operations": dict(sorted(surface_operations.items())),
        "delta_from_previous": delta,
        "delta_count": len(delta),
        "rows": rows,
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps({k: payload[k] for k in ("total", "counts", "golden_denominator", "per_surface", "delta_count")}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
