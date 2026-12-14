#!/usr/bin/env python3
"""Build the mandatory write-path measurement-contract table from shard_bench logs."""
from __future__ import annotations

import json
import re
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BUDGETS = {
    "point_p50": 1.50,
    "point_p95": 1.50,
    "find_limit": 3.00,
    "find_filter_sort": 3.00,
    "count": 3.00,
    "write_1k": 3.00,
}


def one_read(text: str) -> dict[str, float]:
    def grab(pattern: str) -> float:
        match = re.search(pattern, text, re.M)
        if not match:
            raise SystemExit(f"missing pattern {pattern!r}")
        return float(match.group(1))

    return {
        "point_p50": grab(r"^point p50=([0-9.]+)ms"),
        "point_p95": grab(r" p95=([0-9.]+)ms"),
        "find_limit": grab(r"^find_limit_2000 .* ms=([0-9.]+)"),
        "find_filter_sort": grab(r"^find_filter_sort .* ms=([0-9.]+)"),
        "count": grab(r"^count=[0-9]+ ms=([0-9.]+)"),
    }


def one_write(text: str) -> dict[str, float]:
    def grab(pattern: str) -> float:
        match = re.search(pattern, text, re.M)
        if not match:
            raise SystemExit(f"missing pattern {pattern!r}")
        return float(match.group(1))

    single = grab(r"^write_insert_single p50=([0-9.]+)ms")
    many = grab(r"^write_insert_many .*total_ms=([0-9.]+)")
    return {"write_1k": 200.0 * single + many}


def samples(kind: str, size: str) -> dict[str, list[float]]:
    rows: dict[str, list[float]] = {}
    for run in (1, 2, 3):
        path = ROOT / f"data/t1c/contract-{kind}-{size}-r{run}.log"
        text = path.read_text()
        parsed = one_read(text) if kind == "read" else one_write(text)
        for op, value in parsed.items():
            rows.setdefault(op, []).append(value)
    return rows


def main() -> int:
    one_m = samples("read", "1m")
    one_m.update(samples("write", "1m"))
    hundred_m = samples("read", "100m")
    hundred_m.update(samples("write", "100m"))
    rows = []
    for op in BUDGETS:
        one_values = one_m[op]
        hundred_values = hundred_m[op]
        one_ms = statistics.median(one_values)
        hundred_ms = statistics.median(hundred_values)
        ratio = hundred_ms / max(one_ms, 0.001)
        rows.append({
            "op": op,
            "1m_ms": one_ms,
            "100m_ms": hundred_ms,
            "ratio": ratio,
            "budget": BUDGETS[op],
            "verdict": "PASS" if ratio <= BUDGETS[op] else "FAIL",
            "1m_samples": one_values,
            "100m_samples": hundred_values,
        })
    payload = {
        "fixtures": {
            "1m": "fresh restore of data/fixtures/t1c-lookup-1m.clean.zst before each read/write run (3 shards, 1,000,000 docs, sha256 de307cd01180dffde0879a70b3b4fe37822d2950c06d9d942ffba9b84751eaad)",
            "100m": "three clean restores of data/fixtures/shard-perf-write.clean.zst, every write log starts at rows=100000045 (10 shards, 100,000,045 docs, sha256 b5d14b4232b2874f9aa03a9951a9d461f47d44cae7131e4afe64ed0459c025e6)",
        },
        "runs": 3,
        "rows": rows,
    }
    out = ROOT / "data/t1c/contract.json"
    out.write_text(json.dumps(payload, indent=2) + "\n")
    for row in rows:
        print(
            f"{row['op']:<18} {row['1m_ms']:>9.3f} / {row['100m_ms']:>10.3f} ms "
            f"{row['ratio']:>8.3f}x {row['verdict']}"
        )
    return 0 if all(row["verdict"] == "PASS" for row in rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
