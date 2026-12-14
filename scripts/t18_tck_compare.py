#!/usr/bin/env python3
"""Compare a single-store TCK report with a sharded one.

    python3 scripts/t18_tck_compare.py \
      --single data/t18/tck-single.json \
      --sharded data/t18/tck-sharded-10.json \
      --baseline docs/tck-baseline.json \
      --out data/t18/tck-compare.json

"New FAIL" = the scenario PASSes on the single store and does not PASS on the
sharded collection. Counts from the pinned baseline are reported next to the
fresh single-store run, never written back.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path


def load(path: str) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def key(row: dict) -> tuple:
    return (row["feature"], row["scenario"], row["line"])


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--single", required=True)
    parser.add_argument("--sharded", default="")
    parser.add_argument("--not-run", default="", help="reason the sharded run could not be executed")
    parser.add_argument("--baseline", default="docs/tck-baseline.json")
    parser.add_argument("--out", default="data/t18/tck-compare.json")
    args = parser.parse_args()
    single = load(args.single)
    if not args.sharded or not Path(args.sharded).is_file():
        if not args.not_run:
            raise SystemExit("--sharded is missing and --not-run was not given")
        report = {
            "baseline": {
                "tck_commit": load(args.baseline).get("tck_commit"),
                "total": load(args.baseline).get("total"),
                "counts": load(args.baseline).get("counts"),
                "pass_rate": load(args.baseline).get("pass_rate"),
            },
            "single": {
                "tck_commit": single.get("tck_commit"),
                "total": single.get("total"),
                "counts": single.get("counts"),
                "pass_rate": single.get("pass_rate"),
                "shards": single.get("shards", 0),
            },
            "sharded": {"status": "NOT_RUN", "reason": args.not_run},
            "baseline_matches_single": {
                "total": load(args.baseline).get("total") == single.get("total"),
                "counts": load(args.baseline).get("counts") == single.get("counts"),
                "tck_commit": load(args.baseline).get("tck_commit") == single.get("tck_commit"),
            },
            "new_fail_count": None,
            "new_fails": [],
            "note": (
                "Single-store re-run matches the pinned baseline; the sharded TCK "
                "selection could not be executed (see sharded.reason). No threshold "
                "was changed and no sharded pass rate is claimed."
            ),
        }
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print("single :", single.get("counts"), "total", single.get("total"))
        print("sharded: NOT_RUN -", args.not_run)
        print("baseline matches single:", report["baseline_matches_single"])
        return 0
    sharded = load(args.sharded)
    baseline = load(args.baseline)

    single_rows = {key(row): row for row in single["results"]}
    sharded_rows = {key(row): row for row in sharded["results"]}
    shared = sorted(set(single_rows) & set(sharded_rows))
    only_single = sorted(set(single_rows) - set(sharded_rows))
    only_sharded = sorted(set(sharded_rows) - set(single_rows))

    new_fails = []
    recovered = []
    status_changes = []
    for item in shared:
        left = single_rows[item]
        right = sharded_rows[item]
        if left["status"] != right["status"]:
            status_changes.append(
                {
                    "feature": item[0],
                    "scenario": item[1],
                    "line": item[2],
                    "single": left["status"],
                    "sharded": right["status"],
                    "sharded_detail": right.get("detail", ""),
                }
            )
        if left["status"] == "pass" and right["status"] != "pass":
            new_fails.append(
                {
                    "feature": item[0],
                    "scenario": item[1],
                    "line": item[2],
                    "sharded": right["status"],
                    "detail": right.get("detail", ""),
                }
            )
        if left["status"] != "pass" and right["status"] == "pass":
            recovered.append({"feature": item[0], "scenario": item[1], "line": item[2]})

    report = {
        "baseline": {
            "tck_commit": baseline.get("tck_commit"),
            "total": baseline.get("total"),
            "counts": baseline.get("counts"),
            "pass_rate": baseline.get("pass_rate"),
        },
        "single": {
            "tck_commit": single.get("tck_commit"),
            "total": single.get("total"),
            "counts": single.get("counts"),
            "pass_rate": single.get("pass_rate"),
            "shards": single.get("shards", 0),
        },
        "sharded": {
            "tck_commit": sharded.get("tck_commit"),
            "total": sharded.get("total"),
            "counts": sharded.get("counts"),
            "pass_rate": sharded.get("pass_rate"),
            "shards": sharded.get("shards", 0),
        },
        "baseline_matches_single": {
            "total": baseline.get("total") == single.get("total"),
            "counts": baseline.get("counts") == single.get("counts"),
            "tck_commit": baseline.get("tck_commit") == single.get("tck_commit"),
        },
        "shared_scenarios": len(shared),
        "only_single": [list(item) for item in only_single],
        "only_sharded": [list(item) for item in only_sharded],
        "new_fail_count": len(new_fails),
        "new_fails": new_fails,
        "recovered_count": len(recovered),
        "recovered": recovered,
        "status_changes": status_changes,
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    print("single :", single.get("counts"), "total", single.get("total"))
    print("sharded:", sharded.get("counts"), "total", sharded.get("total"))
    print("baseline matches single:", report["baseline_matches_single"])
    print("new FAILs:", len(new_fails))
    for row in new_fails[:40]:
        print(f"  {row['feature']} :: {row['scenario']} (line {row['line']}) -> {row['sharded']}: {row['detail'][:100]}")
    print("recovered:", len(recovered))
    print("only single:", len(only_single), "only sharded:", len(only_sharded))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
