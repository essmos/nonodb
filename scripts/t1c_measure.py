#!/usr/bin/env python3
"""Build the T1c before/after artifact from daemon and benchmark evidence."""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OPS = [
    "get_collection_metrics",
    "get_collection_columnar",
    "index_status",
    "backfill_collection_ttl",
]
BUDGETS = {op: 3.0 for op in OPS}
ABSOLUTE_LIMITS = {
    "get_collection_metrics": 200.0,
    "get_collection_columnar": 500.0,
    "index_status": 20.0,
    "backfill_collection_ttl": 50.0,
}


def main() -> int:
    one = json.loads((ROOT / "data/t1c/daemon-1m.json").read_text())
    hundred = json.loads((ROOT / "data/t1c/daemon-100m.json").read_text())
    before = {
        row["op"]: row
        for row in json.loads((ROOT / "data/t1/measurement.json").read_text())["rows"]
        if row["op"] in OPS
    }
    context_before = {
        "get_collection_metrics": {"1m_ms": 20.773, "100m_ms": 32111.150, "ratio": 1545.8},
        "get_collection_columnar": {"1m_ms": 137.953, "100m_ms": 31947.830, "ratio": 231.6},
        "index_status": {"1m_ms": 0.049, "100m_ms": 5.489, "ratio": 112.0},
        "backfill_collection_ttl": {"1m_ms": 9.080, "100m_ms": 206.608, "ratio": 22.8},
    }
    rows = []
    for op in OPS:
        one_values = one["samples_ms"][op]
        hundred_values = hundred["samples_ms"][op]
        one_ms = one["medians_ms"][op]
        hundred_ms = hundred["medians_ms"][op]
        ratio = hundred_ms / max(one_ms, 0.001)
        old = before[op]
        absolute_ok = hundred_ms < ABSOLUTE_LIMITS[op]
        ratio_ok = ratio <= BUDGETS[op]
        rows.append(
            {
                "op": op,
                "before_1m_ms": old["1m_ms"],
                "before_100m_ms": old["100m_ms"],
                "before_ratio": old["ratio"],
                "before_verdict": old["verdict"],
                "context_before": context_before[op],
                "1m_ms": one_ms,
                "100m_ms": hundred_ms,
                "ratio": ratio,
                "budget": BUDGETS[op],
                "absolute_limit_ms": ABSOLUTE_LIMITS[op],
                "1m_samples_ms": one_values,
                "100m_samples_ms": hundred_values,
                "1m_min_ms": min(one_values),
                "1m_max_ms": max(one_values),
                "100m_min_ms": min(hundred_values),
                "100m_max_ms": max(hundred_values),
                "runs": 3,
                "verdict": "PASS" if absolute_ok and ratio_ok else "FAIL",
            }
        )
    payload = {
        "after_source": "daemon /v1/exec, target/release/nonodb-daemon",
        "fixtures": {
            "1m": "nonodb-cli restore of data/fixtures/t1c-lookup-1m.clean.zst (sha256 de307cd01180dffde0879a70b3b4fe37822d2950c06d9d942ffba9b84751eaad, 3 shards, 1,000,000 docs)",
            "100m": "data/t1c/daemon-root/default (nonodb-cli restore of data/fixtures/shard-perf-write.clean.zst, sha256 b5d14b4232b2874f9aa03a9951a9d461f47d44cae7131e4afe64ed0459c025e6, 10 shards, 100,000,045 docs)",
            "warm": True,
        },
        "before_source": "data/t1/measurement.json (actual T1 artifact; the task context quoted an earlier T1 rerun)",
        "context_before": context_before,
        "rows": rows,
        "daemon_runs": {
            "1m": one,
            "100m": hundred,
        },
        "notes": [
            "Each operation is measured through the daemon handler, not by calling ShardedCollection directly.",
            "First daemon call on each size is cold (982.147 ms metrics at 1M; 522.594 ms metrics and 247.375 ms backfill at 100M); medians use all three runs.",
            "index_status is below the 1 ms range at both sizes; the ratio uses the 1 us floor.",
            "backfill_collection_ttl is dry_run=true, limit=100 per shard; 100M scanned 1,000 rows, 1M scanned 300.",
            "Proxy shard_bench logs remain in data/t1c/t1c-*.log as supplemental evidence.",
        ],
    }
    out = ROOT / "data/t1c/measurement.json"
    out.write_text(json.dumps(payload, indent=2) + "\n")
    for row in rows:
        print(
            f"{row['op']:<28} before {row['before_ratio']:>10.3f}x "
            f"after {row['1m_ms']:>8.3f}/{row['100m_ms']:>8.3f} ms "
            f"{row['ratio']:>8.3f}x {row['verdict']}"
        )
    return 0 if all(row["verdict"] == "PASS" for row in rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
