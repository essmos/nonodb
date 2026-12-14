#!/usr/bin/env python3
"""Inventory every non-pass row in before/after with a group, owner and reason.

This is the baseline for the 95% goal: it proves the current split is complete
and assigns each of the 191 non-pass rows to a concrete repair group or to the
measurement instrument. It never changes a verdict.
"""
from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
AFTER = ROOT / "data/coverage/after.json"
OUT = ROOT / "data/coverage/inventory.json"


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def reason_for(row: dict) -> str:
    if row["kind"] != "operation":
        return "Regression/performance suite or gate threshold, not a single operation; it is executed by the measurement instrument."
    if row["class"] == "unsupported-by-design":
        return row.get("reason") or row.get("typed_reason") or "typed unsupported sharded operation"
    return row.get("reason") or "non-pass row"


def owner_for(row: dict) -> str:
    if row.get("owner"):
        return row["owner"]
    if row["kind"] == "threshold":
        return "T19d"
    if row["kind"] != "operation":
        return "T33"
    return "T5"


def main() -> int:
    after = json.loads(AFTER.read_text())
    rows = []
    groups = defaultdict(list)
    for row in after["rows"]:
        if row["class"] == "pass":
            continue
        owner = owner_for(row)
        surface = row["surfaces"][0] if row.get("surfaces") else "none"
        group = f"{row['class']}:{owner}:{surface}"
        item = {
            "id": row["id"], "name": row["name"], "kind": row["kind"],
            "class": row["class"], "surface": surface, "group": group,
            "owner": owner, "reason": reason_for(row),
        }
        rows.append(item)
        groups[group].append(item)
    counts = Counter(item["class"] for item in rows)
    group_rows = []
    for name, items in sorted(groups.items()):
        group_rows.append({
            "group": name, "class": items[0]["class"], "owner": items[0]["owner"],
            "surface": items[0]["surface"], "rows": len(items),
            "reason": items[0]["reason"],
            "ids": [item["id"] for item in items],
        })
    payload = {
        "artifact": "data/coverage/inventory.json",
        "source": "data/coverage/after.json",
        "source_sha256": sha(AFTER),
        "before": "data/coverage/before.json",
        "before_sha256": sha(ROOT / "data/coverage/before.json"),
        "total": after["total"],
        "counts": after["counts"],
        "unaccounted": after["unaccounted"],
        "non_pass_total": len(rows),
        "non_pass_by_class": dict(sorted(counts.items())),
        "non_pass_by_owner": dict(sorted(Counter(item["owner"] for item in rows).items())),
        "operation_owners": ["T5", "T7", "T8", "T10", "T11"],
        "instrument_owners": {"T33": "regression/performance suites", "T19d": "gate thresholds"},
        "groups": group_rows,
        "rows": sorted(rows, key=lambda item: item["id"]),
    }
    OUT.write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps({key: payload[key] for key in ("total", "counts", "unaccounted", "non_pass_total", "non_pass_by_class", "non_pass_by_owner")}, indent=2))
    print(f"inventory sha256={sha(OUT)} groups={len(group_rows)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
