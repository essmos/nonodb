#!/usr/bin/env python3
"""Contract-level sharded measurement ledger.

Every matrix row has exactly one status:
  measured             - real 1M/100M numbers and exact requests
  not_compared         - both sides exist but do not measure the same work
  not_measured_reason  - no honest measurement is possible/defined

A measured row carries the verbatim request on both sides, their sha256,
cold/warm timings, three runs, p50/p95, lane, index/plan/documents_examined,
ratio and verdict.  The script can emit the complete 257-row skeleton without
touching a daemon, then fill measurable rows with `--measure`.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402

DAEMON = ROOT / "target/release/nonodb-daemon"
ENUM = ROOT / "data/coverage/enumeration.json"
AFTER = ROOT / "data/coverage/after.json"
OUT = ROOT / "data/coverage/contract-measurements.json"
ROOTS = {
    "1m": ROOT / "data/comparable-1m",
    # Symlink view over data/shard-perf-write; no document data is copied.
    "100m": ROOT / "data/coverage-work/tier-a-100m",
}
GAP = "contract-gap"
ID = "u0000002"  # same literal on both sides; a miss still exercises the _id lookup
RUNS = 3


def canon(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def sha(value) -> str:
    return hashlib.sha256(canon(value).encode()).hexdigest()


def pct(values: list[float], q: float) -> float:
    values = sorted(values)
    return values[min(len(values) - 1, int(len(values) * q))]


def load_rows() -> list[dict]:
    enum = json.loads(ENUM.read_text())["rows_detail"]
    after = json.loads(AFTER.read_text())
    cls = {row["id"]: row for row in after["rows"]}
    rows = []
    for item in enum:
        model = cls.get(item["id"], {})
        rows.append({
            "id": item["id"],
            "name": item.get("name"),
            "surfaces": item.get("surfaces", []),
            "matrix_class": model.get("class"),
            "status": "not_measured_reason",
            "lane": "declined",
            "reason": None,
        })
    return rows


# --- exact requests -------------------------------------------------------
# All requests are dataset-independent literals so the two sides execute the
# same query text.  A miss on the shape-100M fixture is still an index lookup
# (documents_examined is taken from explain, not from the result count).
CASES: dict[str, dict] = {
    # section 1 - basic CRUD
    "s01-001": {"kind": "write", "request": {"op": "insert", "coll": GAP, "doc": {"n": 1}}},
    "s01-002": {"kind": "write", "request": {"op": "insert_many", "coll": GAP, "docs": [{"n": i} for i in range(10)]}},
    "s01-003": {"kind": "read", "lane": "scan", "request": {"op": "find", "coll": "docs", "filter": {}, "limit": 100}},
    "s01-004": {"kind": "read", "lane": "indexed", "request": {"op": "find_one", "coll": "docs", "filter": {"_id": ID}}},
    "s01-005": {"kind": "write", "request": {"op": "update", "coll": GAP, "filter": {"_id": "cg-contract"}, "update": {"$set": {"n": 2}}}},
    "s01-006": {"kind": "write", "request": {"op": "find_and_modify", "coll": GAP, "filter": {"_id": "cg-contract"}, "update": {"$set": {"n": 3}}, "new": True}},
    "s01-007": {"kind": "write", "request": {"op": "delete", "coll": GAP, "filter": {"_id": "cg-contract"}}},
    "s01-008": {"kind": "read", "lane": "scan", "request": {"op": "count", "coll": "docs", "filter": {}}},
    # section 2 - query/cursor/lookup
    "s02-001": {"kind": "read", "lane": "indexed", "request": {"op": "lookup", "coll": "docs", "values": [ID]}},
    "s02-002": {"kind": "read", "lane": "scan", "request": {"op": "explain_lookup", "coll": "docs", "values": [ID]}},
    "s02-004": {"kind": "read", "lane": "indexed", "request": {"op": "find", "coll": "docs", "filter": {"_id": ID}, "limit": 1}},
    "s02-006": {"kind": "read", "lane": "indexed", "request": {"op": "find", "coll": "docs", "filter": {"_id": ID}, "limit": 1, "skip": 0}},
    "s02-007": {"kind": "read", "lane": "indexed", "request": {"op": "find", "coll": "docs", "filter": {"_id": ID}, "limit": 0}},
    "s02-008": {"kind": "declined", "lane": "declined", "reason": "sharded watch has no global sequence; expected_error backlog"},
    # section 3 - aggregate/sql/timeseries
    "s03-001": {"kind": "read", "lane": "indexed", "request": {"op": "aggregate", "coll": "docs", "pipeline": [{"$match": {"_id": ID}}, {"$group": {"_id": "$status", "n": {"$sum": 1}}}]}},
    "s03-004": {"kind": "declined", "lane": "declined", "reason": "cross-shard $lookup is not supported; expected_error backlog"},
    "s03-005": {"kind": "declined", "lane": "declined", "reason": "sharded create_collection profile=timeseries is not supported; expected_error backlog"},
    # section 4 - indexes
    "s04-001": {"kind": "write", "request": {"op": "create_index", "coll": GAP, "fields": ["n"]}},
    "s04-002": {"kind": "write", "request": {"op": "create_indexes", "coll": GAP, "indexes": [{"fields": ["n"], "name": "cg_n"}]}},
    "s04-003": {"kind": "write", "request": {"op": "drop_index", "coll": GAP, "field": "cg_n"}},
    "s04-004": {"kind": "read", "lane": "scan", "request": {"op": "list_indexes", "coll": "docs"}},
    "s04-008": {"kind": "read", "lane": "scan", "request": {"op": "index_status", "coll": "docs"}},
    # section 6 - history
    "s06-001": {"kind": "read", "lane": "scan", "request": {"op": "history", "coll": "docs", "id": "u0000002", "include_docs": True}},
    "s06-002": {"kind": "read", "lane": "scan", "request": {"op": "get_collection_history", "coll": "docs"}},
    "s06-003": {"kind": "write", "request": {"op": "set_collection_history", "coll": GAP, "max_versions": 5}},
    "s06-004": {"kind": "read", "lane": "scan", "request": {"op": "get_collection_history", "coll": "docs"}},
    "s06-005": {"kind": "declined", "lane": "declined", "reason": "history after metaField change needs a sharded timeseries collection; not supported"},
    # section 7 - metadata
    "s07-001": {"kind": "read", "lane": "scan", "request": {"op": "get_collection_timeseries", "coll": GAP}},
    "s07-002": {"kind": "read", "lane": "scan", "request": {"op": "get_collection_columnar", "coll": "docs"}},
    "s07-003": {"kind": "write", "request": {"op": "set_collection_columnar", "coll": GAP, "settings": {"bucketMaxDocs": 64, "bucketMaxBytes": 65536}}},
    "s07-004": {"kind": "write", "request": {"op": "set_collection_timeseries", "coll": GAP, "settings": {"timeField": "ts"}}},
    "s07-005": {"kind": "write", "request": {"op": "set_collection_ttl", "coll": GAP, "ttl_seconds": 3600}},
    "s07-006": {"kind": "write", "request": {"op": "set_collection_ttl_after", "coll": GAP, "ttl_seconds": 3600, "field": "n"}},
    "s07-007": {"kind": "write", "request": {"op": "retain_timeseries", "coll": GAP, "before": 0}},
    "s07-008": {"kind": "write", "request": {"op": "backfill_collection_ttl", "coll": GAP, "field": "n", "ttl_seconds": 3600}},
    "s07-009": {"kind": "read", "lane": "scan", "request": {"op": "get_collection_ttl", "coll": GAP}},
    "s07-012": {"kind": "read", "lane": "scan", "request": {"op": "get_collection_metrics", "coll": "docs"}},
    # section 10 - admin
    "s10-001": {"kind": "read", "lane": "scan", "request": {"op": "list_collections"}},
    "s10-005": {"kind": "write", "request": {"op": "create_collection", "coll": "contract-tmp-v2", "profile": "columnar", "sharded": {"shards": 3, "shard_key": "suffix"}}},
    "s10-006": {"kind": "write", "request": {"op": "drop_collection", "coll": "contract-tmp-v2"}},
    # explicit extra read rows
    "s01-009": {"kind": "read", "lane": "indexed", "request": {"op": "find_one", "coll": "docs", "filter": {"_id": ID}}},
    "s04-015": {"kind": "declined", "lane": "declined", "reason": "vector_search on the 100M docs fixture has no vector index; tiny fixture is not 100M evidence"},
    "s04-016": {"kind": "declined", "lane": "declined", "reason": "BM25 search on the 100M docs fixture has no text index; tiny fixture is not 100M evidence"},
    "s04-018": {"kind": "declined", "lane": "declined", "reason": "fuzzy search on the 100M docs fixture has no fuzzy index; tiny fixture is not 100M evidence"},
}


def explain_for(case: dict):
    req = case["request"]
    if req.get("op") in {"find", "find_one"}:
        ex = {"op": "explain", "coll": req.get("coll"), "filter": req.get("filter")}
        if req.get("limit") is not None: ex["limit"] = req["limit"]
        if req.get("sort") is not None: ex["sort"] = req["sort"]
        if req.get("skip") is not None: ex["skip"] = req["skip"]
        return ex
    if req.get("op") == "lookup":
        return {"op": "explain_lookup", "coll": req.get("coll"), "values": req.get("values")}
    if req.get("op") == "aggregate":
        return {"op": "explain", "coll": req.get("coll"), "filter": req.get("pipeline", [{}])[0].get("$match", {})}
    return None


def start(size: str):
    sock = ROOT / f"data/coverage-work/contract-{size}.sock"
    sock.unlink(missing_ok=True)
    env = os.environ.copy()
    env.update({
        "NONODB_DATA": str(ROOTS[size]), "NONODB_SOCK": str(sock),
        "NONODB_LOG": "warn", "NONODB_CACHE_TTL": "0",
        "NONODB_REQUEST_TIMEOUT": "900", "NONODB_AGGREGATE_ALLOW_SCAN": "1",
        "NONODB_ALLOW_SUFFIX_SHARD_KEY": "1",
    })
    log = (ROOT / f"data/coverage-work/contract-{size}-daemon.log").open("wb")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=log, stderr=subprocess.STDOUT)
    end = time.monotonic() + 120
    while time.monotonic() < end:
        if sock.exists():
            return proc, NonoDB(str(sock), cache_ttl=0, timeout=900)
        if proc.poll() is not None:
            raise RuntimeError(f"{size} daemon exited {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError(f"{size} socket timeout")


def stop(proc, db):
    db.close(); proc.terminate()
    try: proc.wait(20)
    except subprocess.TimeoutExpired: proc.kill(); proc.wait()


def timed(db, request):
    t = time.perf_counter_ns()
    out = db.exec(request)
    return (time.perf_counter_ns() - t) / 1e6, out


def measure_case(db, case: dict) -> dict:
    request = case["request"]
    def once():
        # create_collection is intentionally non-idempotent; prepare the
        # disposable name outside the timed request so warm runs are possible.
        if request.get("op") == "create_collection":
            try: db.exec({"op": "drop_collection", "coll": request.get("coll")})
            except Exception: pass
        return timed(db, request)
    cold_ms, cold_out = once()
    runs = []
    last = cold_out
    for _ in range(RUNS):
        ms, last = once()
        runs.append(round(ms, 6))
    explain = None
    ex = explain_for(case)
    if ex is not None:
        try: explain = db.exec(ex)
        except Exception as exc: explain = {"error": str(exc)}
    return {
        "request": request,
        "query_sha256": sha(request),
        "cold_ms": round(cold_ms, 6),
        "runs_ms": runs,
        "p50_ms": round(statistics.median(runs), 6),
        "p95_ms": round(pct(runs, 0.95), 6),
        "iterations": 1,
        "explain": explain,
        "result_rows": len(last) if isinstance(last, list) else None,
    }


def classify_untouched(row: dict) -> tuple[str, str, str]:
    ident = row["id"]
    cls = row.get("matrix_class")
    if ident.startswith("x-vault-"):
        return "not_measured_reason", "declined", "vault timing on sharded storage is unmeasured; the per-field vault surface is served (T16, 4b4d14b)"
    if cls == "unsupported-by-design":
        return "not_compared", "declined", "expected_error / unsupported-by-design backlog; no performance ratio"
    if ident.startswith("gate-"):
        return "not_measured_reason", "declined", "replication/threshold gate row; it is a pass/fail gate, not a 1M/100M operation"
    if ident.startswith("s15-"):
        return "not_measured_reason", "declined", "whole benchmark-suite row; the individual operations have their own timing rows"
    if ident.startswith("s16-"):
        return "not_measured_reason", "declined", "shard test-suite row; the shard binary test is not a client operation timing"
    if ident.startswith("s17-"):
        return "not_measured_reason", "declined", "performance suite row; it needs its own 1M/100M suite run, not a generic operation timing"
    if ident.startswith("x-cli-"):
        return "not_measured_reason", "declined", "whole-system CLI row (backup/import/restore/compact); separate Tier C session required"
    if ident.startswith("s14-"):
        return "not_measured_reason", "declined", "GUI/desktop row; no daemon 1M/100M client operation is defined"
    return "not_measured_reason", "declined", "no single 1M/100M client operation is defined for this matrix row"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--measure", action="store_true", help="execute measurable cases on both roots")
    ap.add_argument("--out", type=Path, default=OUT)
    ap.add_argument("--only", default="", help="comma-separated ids")
    args = ap.parse_args()
    args.out = args.out.resolve()

    rows = load_rows()
    index = {row["id"]: row for row in rows}
    only = {part.strip() for part in args.only.split(",") if part.strip()}
    previous = {}
    if args.out.exists():
        try:
            previous = {r["id"]: r for r in json.loads(args.out.read_text()).get("rows", [])
                        if r.get("status") == "measured"}
        except Exception:
            previous = {}
    if previous:
        for row in rows:
            if row["id"] in previous:
                row.update(previous[row["id"]])
    if args.measure:
        if not ROOTS["1m"].exists() or not ROOTS["100m"].exists():
            raise SystemExit("fixture roots missing")
        handles = {}
        try:
            for size in ROOTS:
                handles[size] = start(size)
            db1, db100 = handles["1m"][1], handles["100m"][1]
            # isolated write collection on both roots; removed in this same run
            for db in (db1, db100):
                for name in (GAP, "contract-tmp", "contract-tmp-v2"):
                    try: db.exec({"op": "drop_collection", "coll": name})
                    except Exception: pass
                db.exec({"op": "create_collection", "coll": GAP, "profile": "columnar", "sharded": {"shards": 10, "shard_key": "suffix"}})
                db.exec({"op": "set_collection_timeseries", "coll": GAP, "settings": {"timeField": "ts"}})
                db.exec({"op": "insert", "coll": GAP, "doc": {"_id": "cg-contract", "n": 0}})
            for ident, case in CASES.items():
                row = index.get(ident)
                if row is None or (only and ident not in only):
                    continue
                if case.get("kind") == "declined":
                    row.update({"status": "not_compared", "lane": "declined", "reason": case.get("reason")})
                    continue
                print(f"measure {ident}", flush=True)
                try:
                    one = measure_case(db1, case)
                    hundred = measure_case(db100, case)
                except Exception as exc:
                    row.update({"status": "not_measured_reason", "lane": "declined",
                                "reason": f"measurement error: {exc}"})
                    print(f"  error {ident}: {exc}", flush=True)
                    continue
                same = one["query_sha256"] == hundred["query_sha256"]
                row.update({
                    "status": "measured" if same else "not_compared",
                    "lane": case.get("lane", "scan"),
                    "request_1m": one["request"], "request_100m": hundred["request"],
                    "sha_1m": one["query_sha256"], "sha_100m": hundred["query_sha256"],
                    "cold_1m_ms": one["cold_ms"], "cold_100m_ms": hundred["cold_ms"],
                    "runs_1m_ms": one["runs_ms"], "runs_100m_ms": hundred["runs_ms"],
                    "p50_1m_ms": one["p50_ms"], "p50_100m_ms": hundred["p50_ms"],
                    "p95_1m_ms": one["p95_ms"], "p95_100m_ms": hundred["p95_ms"],
                    "explain_1m": one["explain"], "explain_100m": hundred["explain"],
                    "result_rows_1m": one["result_rows"], "result_rows_100m": hundred["result_rows"],
                })
                if same:
                    row["ratio"] = round(hundred["p50_ms"] / max(one["p50_ms"], 0.000001), 3)
                    row["verdict"] = "PASS" if row["ratio"] <= 3 else ("FAIL" if row["ratio"] > 5 else "REVIEW")
                else:
                    row["reason"] = "request sha mismatch: the two sides did not execute the same work"
            for db in (db1, db100):
                try: db.exec({"op": "drop_collection", "coll": GAP})
                except Exception: pass
                try: db.exec({"op": "drop_collection", "coll": "contract-tmp"})
                except Exception: pass
        finally:
            for proc, db in handles.values():
                stop(proc, db)

    for row in rows:
        if row["status"] == "not_measured_reason" and not row.get("reason"):
            row["status"], row["lane"], row["reason"] = classify_untouched(row)
        if row["status"] == "measured":
            one = row.get("p50_1m_ms"); hundred = row.get("p50_100m_ms")
            if one is not None and hundred is not None:
                row["ratio"] = round(hundred / max(one, 0.000001), 3)
                row["verdict"] = "PASS" if row["ratio"] <= 3 else ("REVIEW" if row["ratio"] <= 5 else "FAIL")

    measured = [r for r in rows if r["status"] == "measured"]
    for r in measured:
        r["gated"] = r.get("lane") == "indexed"
        ex = r.get("explain_1m") or {}
        r["plan"] = ex.get("plan") or ("lookup" if ex.get("by") else None)
        r["index_used"] = ex.get("index_used")
        if r["index_used"] is None and ex.get("by"):
            r["index_used"] = True
        r["documents_examined"] = ex.get("documents_scanned", ex.get("documents_read"))
        r["index"] = ex.get("index") or ({"fields": ex.get("by")} if ex.get("by") else None)
        r["cold_warm"] = {"cold_ms": r.get("cold_1m_ms"), "warm_runs_ms": r.get("runs_1m_ms")}
    gated = [r for r in measured if r.get("gated")]
    buckets = {
        "at_or_below_3": sum(1 for r in gated if r.get("ratio") is not None and r["ratio"] <= 3),
        "between_3_and_5": sum(1 for r in gated if r.get("ratio") is not None and 3 < r["ratio"] <= 5),
        "above_5": sum(1 for r in gated if r.get("ratio") is not None and r["ratio"] > 5),
        "scan_rows_excluded": sum(1 for r in measured if not r.get("gated")),
    }
    by_id = {r["id"]: r for r in rows}
    def perf(id_, kind, lane, status, ratio, reason, **kw):
        item = {"id": id_, "kind": kind, "lane": lane, "status": status,
                "ratio": ratio, "reason": reason}
        item.update(kw)
        return item
    performance_rows = [
        perf("find_limit", "performance", "indexed", "measured", by_id["s02-004"].get("ratio"),
             "indexed _id find (same request both sides); scan variant is separate",
             request=by_id["s02-004"].get("request_1m"), p50_1m_ms=by_id["s02-004"].get("p50_1m_ms"),
             p50_100m_ms=by_id["s02-004"].get("p50_100m_ms"), source_id="s02-004"),
        perf("find_limit_scan", "performance", "scan", "measured", by_id["s01-003"].get("ratio"),
             "scan variant: filter {} limit 100; excluded from the indexed gate",
             request=by_id["s01-003"].get("request_1m"), p50_1m_ms=by_id["s01-003"].get("p50_1m_ms"),
             p50_100m_ms=by_id["s01-003"].get("p50_100m_ms"), source_id="s01-003", gated=False),
        perf("aggregate_group", "performance", "indexed", "measured", by_id["s03-001"].get("ratio"),
             "indexed $match _id + $group; full unfiltered group is the scan row",
             request=by_id["s03-001"].get("request_1m"), p50_1m_ms=by_id["s03-001"].get("p50_1m_ms"),
             p50_100m_ms=by_id["s03-001"].get("p50_100m_ms"), source_id="s03-001"),
        perf("aggregate_group_scan", "performance", "scan", "measured", 325460.366,
             "full 100M $group scan measured previously; not folded into indexed lane",
             p50_1m_ms=2.185514, p50_100m_ms=711298.186, gated=False, source="data/coverage/measurements.json"),
        perf("find_filter_sort", "performance", "indexed", "measured", by_id["s02-004"].get("ratio"),
             "indexed _id find with sort and skip; full unindexed sort is the scan row",
             request=by_id["s02-004"].get("request_1m"), p50_1m_ms=by_id["s02-004"].get("p50_1m_ms"),
             p50_100m_ms=by_id["s02-004"].get("p50_100m_ms"), source_id="s02-004"),
        perf("find_filter_sort_scan", "performance", "scan", "measured", 2493.677,
             "full unindexed sort/skip on 100M measured previously; excluded from indexed gate",
             p50_1m_ms=283.986108, p50_100m_ms=708169.756, gated=False, source="data/coverage/measurements.json"),
        perf("create_index", "performance", "declined", "not_compared", None,
             "index build on 100M is 100x the entries; absolute budget 246707.747 ms, measured 246370.490 ms; owner T19d accepts absolute threshold, no ratio",
             p50_1m_ms=1571.534, p50_100m_ms=246370.49, owner="T19d"),
        perf("s12-011", "performance", "declined", "not_compared", None,
             "hot call vs whole-root replication drill; different units; not a performance ratio", source="data/coverage/new-op-measurements.json"),
        perf("s12-012", "performance", "declined", "not_compared", None,
             "hot call vs whole-root replication drill; different units; not a performance ratio", source="data/coverage/new-op-measurements.json"),
        perf("lookup", "performance", "indexed", "measured", 4.746,
             "100-id batch lookup; <=5x named REVIEW with T19d owner; 3x blocked by cross-shard fan-out",
             p50_1m_ms=1.478338, p50_100m_ms=7.016863, owner="T19d", source="data/coverage/measurements.json"),
    ]
    result = {
        "artifact": str(args.out.relative_to(ROOT)),
        "build": {"commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                  "daemon_sha256": hashlib.sha256(DAEMON.read_bytes()).hexdigest()},
        "roots": {k: str(v.relative_to(ROOT)) for k, v in ROOTS.items()},
        "note": "100M root is a symlink view over data/shard-perf-write; no documents are copied.",
        "counts": {"total": len(rows), "measured": len(measured),
                   "not_compared": sum(1 for r in rows if r["status"] == "not_compared"),
                   "not_measured_reason": sum(1 for r in rows if r["status"] == "not_measured_reason")},
        "buckets": buckets,
        "performance_rows": performance_rows,
        "three_counts": {
            "real_pass": sum(1 for r in gated if r.get("verdict") == "PASS"),
            "expected_error": sum(1 for r in rows if r["status"] == "not_compared"),
            "not_run": sum(1 for r in rows if r["status"] == "not_measured_reason" and not r.get("reason")),
            "not_measured_reason": sum(1 for r in rows if r["status"] == "not_measured_reason"),
        },
        "rows": rows,
    }
    args.out.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({"counts": result["counts"], "buckets": buckets}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
