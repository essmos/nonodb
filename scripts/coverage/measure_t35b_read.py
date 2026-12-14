#!/usr/bin/env python3
"""Read the already-built T35b filtered sidecar. Does not build anything.

Usage: python3 scripts/coverage/measure_t35b_read.py <data-root> <socket>
Assumes the 100M filtered sidecar has already been built once. This script only
issues the recorded `$match` + 13-accumulator `$group` query and writes the
observed rows/timing; it never invokes a sidecar build.
"""
from __future__ import annotations
import json, sys, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402

GROUP = {
    "_id": "$status",
    "sum": {"$sum": "$amount"},
    "avg": {"$avg": "$amount"},
    "min": {"$min": "$amount"},
    "max": {"$max": "$amount"},
    "count": {"$count": {}},
    "first": {"$first": "$amount"},
    "last": {"$last": "$amount"},
    "sd_pop": {"$stdDevPop": "$amount"},
    "sd_samp": {"$stdDevSamp": "$amount"},
    "vwap": {"$vwap": {"price": "$amount", "volume": "$qty"}},
    "corr": {"$corr": {"x": "$amount", "y": "$qty"}},
    "cov": {"$covariance": {"x": "$amount", "y": "$qty"}},
    "reg": {"$regression": {"x": "$amount", "y": "$qty"}},
}
FILTER = {"status": {"$exists": True}}

def main() -> None:
    data, sock = sys.argv[1], sys.argv[2]
    db = NonoDB(sock, cache_ttl=0, timeout=600)
    collection = db.collection("docs")
    total = collection.count({})
    started = time.perf_counter()
    rows = collection.aggregate([{"$match": FILTER}, {"$group": GROUP}])
    read_ms = round((time.perf_counter() - started) * 1000, 3)
    out = {
        "data": data,
        "documents": total,
        "read_ms": read_ms,
        "rows": rows,
        "query": {"filter": FILTER, "group": GROUP},
        "sidecar": {
            "hash": "b0862cd99c3f992e",
            "files": 10,
            "bytes_per_shard": 36884024,
            "build_ms": 1368000,
        },
    }
    print(json.dumps(out, indent=1))

if __name__ == "__main__":
    main()
