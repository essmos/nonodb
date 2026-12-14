#!/usr/bin/env python3
"""Render data/coverage/per-query.json into human-readable side-by-side sections."""
from __future__ import annotations
import json
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "data/coverage/per-query.json"
OUT = ROOT / "data/coverage/per-query.md"


def main() -> int:
    data = json.loads(SRC.read_text())
    build = data["build"]
    lines = [
        "# Per-query measurement ledger", "",
        f"Build commit: `{build['commit']}`  ",
        f"Daemon sha256: `{build['daemon_sha256']}`", "",
        "Every measured row stores the exact request on both sides. "
        "`query_sha256` must match before a ratio is admitted.", "",
        "## Index parity", "",
        f"Status: **{'PASS' if data['index_parity']['ok'] else 'REFUSED'}**. "
        "Every explicit index on a 1M shard must also exist on the same 100M shard.",
        "",
    ]
    if data["index_parity"]["missing_on_100m"]:
        lines.append(f"Missing on 100M: `{json.dumps(data['index_parity']['missing_on_100m'], sort_keys=True)}`")
    for lane, title in (("1", "Lane 1 — indexed and routed"), ("2", "Lane 2 — scan")):
        lines += [f"## {title}", ""]
        for item in data["lanes"][lane]:
            one = item["1m"]
            hundred = item["100m"]
            ratio = item.get("ratio")
            verdict = "NOT COMPARED" if not item.get("query_sha_matches", True) else (
                "PASS" if ratio is not None and ratio <= 3.0 else "FAIL")
            if "extrapolated_ms" in hundred:
                verdict = "EXTRAPOLATED"
            lines += [
                f"### {item['id']}", "",
                f"- collection: `docs`; lane: **{lane}**; query hashes match: `{item.get('query_sha_matches')}`",
                f"- 1M request: `{json.dumps(one['query'], sort_keys=True)}`",
                f"- 1M query sha256: `{one['query_sha256']}`",
                f"- 100M request: `{json.dumps(hundred.get('query', one['query']), sort_keys=True)}`",
                f"- 100M query sha256: `{hundred.get('query_sha256')}`",
                f"- 1M runs: `{one['runs']}`; p50 `{one['p50_ms']}` ms; p95 `{one['p95_ms']}` ms",
            ]
            if "p50_ms" in hundred:
                lines += [f"- 100M runs: `{hundred['runs']}`; p50 `{hundred['p50_ms']}` ms; p95 `{hundred['p95_ms']}` ms"]
            else:
                lines += [f"- 100M extrapolated: `{hundred['extrapolated_ms']}` ms; formula: `{hundred['formula']}`"]
            lines += [f"- ratio: `{ratio}`; budget 3.00x; verdict **{verdict}**"]
            if lane == "1":
                ex = item.get("explain_1m") or {}
                lines += [
                    f"- explain plan: `{ex.get('plan')}`; shard: `{ex.get('shard')}`; shard_key: `{ex.get('shard_key')}`",
                    f"- index: `{json.dumps(ex.get('index'), sort_keys=True)}`; index_used: `{ex.get('index_used')}`; documents_scanned: `{ex.get('documents_scanned')}`",
                    f"- lane-1 accepted: `{item.get('accepted')}`" + (f"; reason: {item.get('decline_reason')}" if item.get('decline_reason') else ""),
                ]
            lines.append("")
    lines += ["## Lane 3 — declined", ""]
    seen = {item["id"] for lane in ("1", "2") for item in data["lanes"][lane]}
    for item in data.get("declined", []):
        seen.add(item["id"])
        lines.append(f"- `{item['id']}` — {item['reason']}")
    ledger = ROOT / "data/coverage/row-timings.json"
    if ledger.is_file():
        rows = json.loads(ledger.read_text())["rows"]
        for row in rows:
            if row["id"] in seen:
                continue
            lines.append(
                f"- `{row['id']}` — not re-measured under the three-lane ledger; "
                "the legacy matrix timing remains only in row-timings.json and is not a lane ratio."
            )
    lines.append("")
    OUT.write_text("\n".join(lines) + "\n")
    print(f"wrote {OUT.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
