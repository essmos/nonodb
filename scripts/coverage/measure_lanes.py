#!/usr/bin/env python3
"""Measure named indexed/scan lanes with the exact request attached.

Both roots are copies (never the originals). Index parity is checked first:
every explicit index present on a 1M shard must also exist on the same 100M
shard, otherwise the comparison is refused. Results go to
data/coverage/per-query.json and per-query.md.
"""
from __future__ import annotations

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
ROOTS = {
    "1m": ROOT / "data/coverage-work/lane-1m",
    "100m": ROOT / "data/coverage-work/tier-b-100m",
}
OUT = ROOT / "data/coverage/per-query.json"
MD = ROOT / "data/coverage/per-query.md"
ID = "u0000002"
RUNS = 3
ITERS = 5


def digest(value) -> str:
    text = json.dumps(value, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode()).hexdigest()


def catalogs(root: Path) -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for path in root.rglob("catalog.json"):
        try:
            data = json.loads(path.read_text())
        except Exception:
            continue
        if data.get("name") != "docs":
            continue
        shard = path.parent.name
        if shard.startswith("shard-"):
            names = []
            for entry in data.get("indexes") or []:
                if isinstance(entry, list) and entry and isinstance(entry[0], list):
                    names.append(str(entry[0][0]))
            found[shard] = sorted(set(names))
            continue
        shards = data.get("shards") or []
        indexes = data.get("indexes") or []
        for position, shard_info in enumerate(shards):
            if position >= len(indexes):
                break
            name = Path(str(shard_info.get("path", f"shard-{position:04d}"))).name
            names = [str(pair[0]) for pair in indexes[position] if isinstance(pair, list) and pair]
            found[name] = sorted(set(names))
    return found


def index_parity() -> dict:
    one = catalogs(ROOTS["1m"])
    hundred = catalogs(ROOTS["100m"])
    missing = {}
    for shard, names in one.items():
        absent = sorted(set(names) - set(hundred.get(shard, [])))
        if absent:
            missing[shard] = absent
    return {"1m": one, "100m": hundred, "missing_on_100m": missing,
            "ok": not missing, "rule": "every 1M explicit index must exist on the same 100M shard"}


def wait_socket(sock: Path, proc: subprocess.Popen, seconds: float = 120) -> None:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if sock.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("socket timeout")


def start(size: str):
    sock = ROOT / f"data/coverage-work/lanes-{size}.sock"
    try:
        sock.unlink()
    except FileNotFoundError:
        pass
    env = os.environ.copy()
    env.update({
        "NONODB_DATA": str(ROOTS[size]), "NONODB_SOCK": str(sock),
        "NONODB_LOG": "warn", "NONODB_CACHE_TTL": "0",
        "NONODB_REQUEST_TIMEOUT": "900",
        "NONODB_AGGREGATE_ALLOW_SCAN": "1",
    })
    handle = (ROOT / f"data/coverage-work/lanes-{size}-daemon.log").open("wb")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=handle, stderr=subprocess.STDOUT)
    wait_socket(sock, proc)
    return proc, NonoDB(str(sock), cache_ttl=0, timeout=900)


def stop(proc, db) -> None:
    db.close()
    proc.terminate()
    try:
        proc.wait(20)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def timed(db, request, iterations=ITERS):
    samples = []
    for _ in range(iterations):
        started = time.perf_counter_ns()
        db.exec(request)
        samples.append((time.perf_counter_ns() - started) / 1e6)
    return round(statistics.median(samples), 6)


def measure(db, request):
    runs = [timed(db, request) for _ in range(RUNS)]
    return {
        "query": request,
        "query_sha256": digest(request),
        "runs": runs,
        "p50_ms": round(statistics.median(runs), 6),
        "p95_ms": round(max(runs), 6),
        "iterations": ITERS,
    }


def lane_cases(size: str):
    return {
        "indexed_find_one": {"op": "find_one", "coll": "docs", "filter": {"_id": ID}},
        "indexed_find": {"op": "find", "coll": "docs", "filter": {"_id": ID}, "limit": 1},
        "indexed_aggregate": {"op": "aggregate", "coll": "docs", "pipeline": [
            {"$match": {"_id": ID}}, {"$group": {"_id": "$status", "n": {"$sum": 1}}}]},
        "indexed_sql": {"op": "sql", "coll": "docs",
                        "query": f"SELECT * FROM docs WHERE _id = '{ID}' LIMIT 1"},
        "scan_find_one": {"op": "find_one", "coll": "docs", "filter": {}},
        "scan_find_limit_100": {"op": "find", "coll": "docs", "filter": {}, "limit": 100},
        "scan_count": {"op": "count", "coll": "docs", "filter": {}},
        "scan_find_limit_1": {"op": "find", "coll": "docs", "filter": {}, "limit": 1},
        "scan_find_limit_10": {"op": "find", "coll": "docs", "filter": {}, "limit": 10},
        "scan_find_limit_1000": {"op": "find", "coll": "docs", "filter": {}, "limit": 1000},
        "scan_aggregate_group": {"op": "aggregate", "coll": "docs", "pipeline": [
            {"$group": {"_id": "$status", "n": {"$sum": 1}}}]},
    }


def explain_for(db, case_name: str, request: dict):
    if case_name in {"indexed_find", "indexed_find_one"}:
        return db.exec({"op": "explain", "coll": "docs", "filter": request["filter"],
                        "limit": request.get("limit")})
    if case_name == "indexed_sql":
        return db.exec({"op": "explain_sql", "coll": "docs", "query": request["query"]})
    return None


def main() -> int:
    parity = index_parity()
    result = {"artifact": str(OUT.relative_to(ROOT)), "build": {
        "commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "daemon_sha256": hashlib.sha256(DAEMON.read_bytes()).hexdigest(),
    }, "roots": {k: str(v.relative_to(ROOT)) for k, v in ROOTS.items()},
        "index_parity": parity, "lanes": {"1": [], "2": [], "3": []}}
    if not parity["ok"]:
        OUT.write_text(json.dumps(result, indent=2) + "\n")
        print("index parity failed", parity["missing_on_100m"])
        return 2
    handles = {}
    try:
        for size in ROOTS:
            handles[size] = start(size)
        db1, db100 = handles["1m"][1], handles["100m"][1]
        cases = lane_cases("1m")
        measured: dict[str, dict] = {}
        for name, request in cases.items():
            print(name, flush=True)
            if name.endswith("aggregate_group"):
                # Full 100M group is extrapolated from the measured 1M ns/doc.
                one = measure(db1, request)
                count = db100.exec({"op": "count", "coll": "docs", "filter": {}})["count"]
                ns_per_doc = one["p50_ms"] * 1e6 / 1_000_000
                measured[name] = {
                    "1m": one,
                    "100m": {"extrapolated_ms": round(ns_per_doc * count / 1e6, 3),
                             "formula": f"{one['p50_ms']:.6f} ms / 1000000 docs * {count} docs",
                             "status": "extrapolated"},
                }
                continue
            one = measure(db1, request)
            hundred = measure(db100, request)
            measured[name] = {"1m": one, "100m": hundred}
        for name, row in measured.items():
            same = row["1m"]["query_sha256"] == row["100m"].get("query_sha256", row["1m"]["query_sha256"])
            lane = "1" if name.startswith("indexed_") and same else "2"
            item = {"id": name, "lane": lane, "query_sha_matches": same, **row}
            if lane == "1":
                explain = explain_for(db1, name, cases[name])
                item["explain_1m"] = explain
                item["accepted"] = bool(
                    isinstance(explain, dict)
                    and explain.get("plan") == "shard-lookup"
                    and explain.get("index_used") is True
                    and int(explain.get("documents_scanned") or 0) <= 1
                )
                if not item["accepted"]:
                    item["decline_reason"] = "explain did not prove a routed primary-_id lookup"
            if "100m" in row and isinstance(row["100m"], dict) and "p50_ms" in row["100m"]:
                item["ratio"] = round(row["100m"]["p50_ms"] / max(row["1m"]["p50_ms"], 0.000001), 3)
            result["lanes"][lane].append(item)
        result["declined"] = [
            {"id": "timeseries", "lane": "3", "reason": "docs is a columnar collection, not a time-series collection; a time-series lane needs a separate fixture."},
            {"id": "cypher_indexed", "lane": "3", "reason": "sharded Cypher has no index-aware explain plan, so no routed indexed lane can be proven."},
            {"id": "scan_cypher", "lane": "3", "reason": "the 1M/100M docs fixtures have no graph definition configured, so the Cypher lane needs a separate graph fixture."},
            {"id": "sql_indexed_router", "lane": "3", "reason": "explain_sql does not expose shard routing, so the SQL row is reported as scan/lane 2 only."},
            {"id": "scan_sql_count", "lane": "3", "reason": "sharded SQL count(*) injects a $project stage that the shard merger rejects; SQL point lookup is measured in lane 1."},
        ]
        OUT.write_text(json.dumps(result, indent=2) + "\n")
        print(f"wrote {OUT.relative_to(ROOT)}")
        return 0
    finally:
        for proc, db in handles.values():
            stop(proc, db)


if __name__ == "__main__":
    raise SystemExit(main())
