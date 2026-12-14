#!/usr/bin/env python3
"""Combine the separately-run 1M and 100M tier-A artifacts into one table."""
from __future__ import annotations
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
A = json.loads((ROOT / "data/coverage/measure-1m.json").read_text())
B = json.loads((ROOT / "data/coverage/measure-100m.json").read_text())
table = []
for name, one in A["sizes"]["1m"]["operations"].items():
    hundred = B["sizes"]["100m"]["operations"].get(name)
    if hundred is None:
        table.append({"op": name, "tier": "A", "1m_p50_ms": one.get("p50_ms"), "1m_p95_ms": one.get("p95_ms"), "100m_p50_ms": None, "100m_p95_ms": None, "ratio": None, "budget": one["budget"], "verdict": "FAIL", "owner": "T19d", "reason": "100M read was not recorded; a blank cell is a FAIL owned by T19d"})
        continue
    budget = min(one["budget"], hundred["budget"])
    if one.get("p50_ms") is None or hundred.get("p50_ms") is None:
        reason = hundred.get("error") or one.get("error") or "a timed-out/blank cell is a FAIL"
        owner = "T7" if name == "aggregate_group" else "T19d"
        table.append({"op": name, "tier": "A", "1m_p50_ms": one.get("p50_ms"), "1m_p95_ms": one.get("p95_ms"), "100m_p50_ms": hundred.get("p50_ms"), "100m_p95_ms": hundred.get("p95_ms"), "ratio": None, "budget": budget, "verdict": "FAIL", "owner": owner, "reason": reason})
        continue
    ratio = round(hundred["p50_ms"] / max(one["p50_ms"], 0.001), 3)
    row = {"op": name, "tier": "A", "1m_p50_ms": one["p50_ms"], "1m_p95_ms": one["p95_ms"], "100m_p50_ms": hundred["p50_ms"], "100m_p95_ms": hundred["p95_ms"], "ratio": ratio, "budget": budget, "verdict": "PASS" if ratio <= budget else "FAIL"}
    if row["verdict"] == "FAIL":
        row["owner"] = "T19d"
        row["reason"] = f"ratio {ratio:.3f}x exceeds the {budget:.2f}x contract budget; scaling of this operation is owned by T19d"
    table.append(row)
wire_path = ROOT / "data/coverage/measure-wire.json"
if wire_path.is_file():
    wire = json.loads(wire_path.read_text())
    one = wire["sizes"]["1m"]["operations"]["wire_hello_buildInfo_getParameter"]
    hundred = wire["sizes"]["100m"]["operations"]["wire_hello_buildInfo_getParameter"]
    ratio = round(hundred["p50_ms"] / max(one["p50_ms"], 0.001), 3)
    row = {"op": "wire_hello_buildInfo_getParameter", "tier": "A", "1m_p50_ms": one["p50_ms"], "1m_p95_ms": one["p95_ms"], "100m_p50_ms": hundred["p50_ms"], "100m_p95_ms": hundred["p95_ms"], "ratio": ratio, "budget": 3.0, "verdict": "PASS" if ratio <= 3.0 else "FAIL"}
    if row["verdict"] == "FAIL":
        row["owner"] = "T19d"
        row["reason"] = f"ratio {ratio:.3f}x exceeds the 3.00x contract budget; scaling of the wire read path is owned by T19d"
    table.append(row)
payload = {"artifact": "data/coverage/measurements.json", "tier": "A", "shape": A["shape"], "sizes": {"1m": A["sizes"]["1m"], "100m": B["sizes"]["100m"]}, "table": table, "over_budget": sum(1 for row in table if row["verdict"] == "FAIL")}
(ROOT / "data/coverage/measurements.json").write_text(json.dumps(payload, indent=2) + "\n")
print(json.dumps(table, indent=2))
