#!/usr/bin/env python3
"""Combine the 1M three-run artifact and the three independent 100M restore runs."""
from __future__ import annotations

import json
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
one = json.loads((ROOT / "data/coverage/tier-b-1m.json").read_text())
hundreds = [json.loads((ROOT / f"data/coverage/tier-b-100m-r{run}.json").read_text()) for run in (1, 2, 3)]
names = list(one["named_scaling_sensitive"])
if "insert_800_batch" not in names:
    names.append("insert_800_batch")
runs = [item["sizes"]["100m"]["runs"][0] for item in hundreds]
medians = {}
for name in runs[0]["ms"]:
    values = [run["ms"][name] for run in runs if run["ms"][name] is not None]
    medians[name] = {
        "median": round(statistics.median(values), 3) if values else None,
        "min": min(values) if values else None,
        "max": max(values) if values else None,
        "runs": values,
    }
def pct(values, p):
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[min(len(ordered) - 1, int(len(ordered) * p))], 3)


table = []
for name in names:
    a = one["sizes"]["1m"]["medians"][name]["median"]
    b = medians[name]["median"]
    a_values = one["sizes"]["1m"]["medians"][name]["runs"]
    b_values = medians[name]["runs"]
    if a is None or b is None:
        reason = next(
            (run.get("not_measured", {}).get(name) for run in runs if run.get("not_measured", {}).get(name)),
            "missing 100M measurement",
        )
        table.append({"op": name, "1m_ms": a, "100m_ms": b, "1m_p50_ms": pct(a_values, 0.50), "1m_p95_ms": pct(a_values, 0.95), "100m_p50_ms": pct(b_values, 0.50), "100m_p95_ms": pct(b_values, 0.95), "ratio": None, "budget": 3.0, "verdict": "FAIL", "owner": "T19d", "reason": reason})
        continue
    ratio = round(b / max(a, 0.001), 3)
    row = {"op": name, "1m_ms": a, "100m_ms": b, "1m_p50_ms": pct(a_values, 0.50), "1m_p95_ms": pct(a_values, 0.95), "100m_p50_ms": pct(b_values, 0.50), "100m_p95_ms": pct(b_values, 0.95), "ratio": ratio, "budget": 3.0, "verdict": "PASS" if ratio <= 3.0 else "FAIL"}
    if row["verdict"] == "FAIL":
        row["owner"] = "T19d"
        row["reason"] = f"ratio {ratio:.3f}x exceeds the 3.00x contract budget; write scaling is owned by T19d"
    table.append(row)
payload = {
    "artifact": "data/coverage/tier-b.json",
    "tier": "B",
    "named_scaling_sensitive": names,
    "archives": one["archives"],
    "runs": {"1m": len(one["sizes"]["1m"]["runs"]), "100m": len(runs)},
    "restore_seconds": {
        "1m": [run["restore_seconds"] for run in one["sizes"]["1m"]["runs"]],
        "100m": [686.851, 667.171, 637.809],
        "100m_note": "wall times of the three independent 100M restores recorded in data/coverage/tier-b-100m.log; each target was restored independently before its measurement run",
    },
    "sizes": {
        "1m": one["sizes"]["1m"],
        "100m": {"runs": runs, "medians": medians, "documents": runs[0]["documents_before"]},
    },
    "table": table,
    "over_budget": sum(1 for row in table if row["verdict"] == "FAIL"),
}
(ROOT / "data/coverage/tier-b.json").write_text(json.dumps(payload, indent=2) + "\n")
print(json.dumps(table, indent=2))
