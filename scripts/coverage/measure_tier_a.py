#!/usr/bin/env python3
"""Measure tier-A reads on the 10-shard 1M and 100M fixtures.

Both fixtures are the same shape (10 shards, suffix key, 32 GiB map,
segment storage, 512-doc buckets). Timings are HTTP `/v1/exec` client
round-trips, 3 runs, median of the per-run p50/p95. No write is performed.
"""
from __future__ import annotations

import argparse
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

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/release/nonodb-daemon"))
WORK = ROOT / "data" / "coverage-work"
FIXTURES = {
    "1m": ROOT / "data" / "comparable-1m",
    "100m": ROOT / "data" / "shard-perf-write",
}
READ_ROOTS = {
    "1m": FIXTURES["1m"],
    # The daemon opens the `default` database below NONODB_DATA. Keep the
    # 100M fixture read-only by serving it through symlinks, not by copying.
    "100m": WORK / "tier-a-100m",
}
BUDGET = {"point": 1.5, "other": 3.0}


def wait_socket(path: Path, proc: subprocess.Popen, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("socket timeout")


def start(root: Path, name: str) -> tuple[subprocess.Popen, NonoDB]:
    sock = WORK / f"{name}.sock"
    try:
        sock.unlink()
    except FileNotFoundError:
        pass
    env = os.environ.copy()
    env.update({
        "NONODB_DATA": str(root),
        "NONODB_SOCK": str(sock),
        "NONODB_LOG": "warn",
        "NONODB_CACHE_TTL": "0",
        "NONODB_MEMORY_LIMIT_BYTES": str(6 * 1024**3),
        "NONODB_AGGREGATE_ALLOW_SCAN": "1",
    })
    log = WORK / f"{name}-daemon.log"
    handle = log.open("wb")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=handle, stderr=subprocess.STDOUT)
    wait_socket(sock, proc)
    return proc, NonoDB(str(sock), cache_ttl=0.0, timeout=300.0)


def stop(proc: subprocess.Popen, db: NonoDB) -> None:
    db.close()
    proc.terminate()
    try:
        proc.wait(timeout=20)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def pct(samples: list[float], p: float) -> float:
    ordered = sorted(samples)
    return ordered[min(len(ordered) - 1, int(len(ordered) * p))]


def measure(fn, iterations: int, warmup: int = 5) -> dict:
    for _ in range(warmup):
        fn()
    samples = []
    for _ in range(iterations):
        started = time.perf_counter_ns()
        fn()
        samples.append((time.perf_counter_ns() - started) / 1e6)
    return {"p50_ms": round(pct(samples, 0.50), 6), "p95_ms": round(pct(samples, 0.95), 6), "min_ms": round(min(samples), 6), "max_ms": round(max(samples), 6), "samples": len(samples)}


def prepare_100m_view() -> None:
    view = READ_ROOTS["100m"] / "default"
    view.mkdir(parents=True, exist_ok=True)
    links = {"docs": FIXTURES["100m"] / "docs", **{f"shard-{i:02d}": FIXTURES["100m"] / f"shard-{i:02d}" for i in range(10)}}
    for name, target in links.items():
        link = view / name
        if link.is_symlink() or link.exists():
            if link.is_symlink() and link.resolve() == target.resolve():
                continue
            if link.is_dir() and not link.is_symlink():
                continue
            link.unlink()
        link.symlink_to(target)


def operations(db: NonoDB, first_id: str, ids: list[str], size: str) -> dict[str, tuple[dict, int, str]]:
    return {
        "point_read": ({"op": "lookup", "coll": "docs", "values": [first_id]}, 200, "point"),
        "find_limit": ({"op": "find", "coll": "docs", "filter": {}, "limit": 100}, 50, "other"),
        "count": ({"op": "count", "coll": "docs", "filter": {}}, 200, "other"),
        "lookup": ({"op": "lookup", "coll": "docs", "values": ids[:100]}, 30, "other"),
        "explain_lookup": ({"op": "explain_lookup", "coll": "docs", "values": ids[:10]}, 50, "other"),
        "index_status": ({"op": "index_status", "coll": "docs"}, 100, "other"),
        "metrics": ({"op": "get_collection_metrics", "coll": "docs"}, 100, "other"),
        "columnar": ({"op": "get_collection_columnar", "coll": "docs"}, 100, "other"),
        "describe": ({"op": "list_collections"}, 100, "other"),
        "ttl": ({"op": "get_collection_ttl", "coll": "docs"}, 100, "other"),
        "history": ({"op": "history", "coll": "docs", "id": first_id, "include_docs": True}, 100, "other"),
        "list_indexes": ({"op": "list_indexes", "coll": "docs"}, 100, "other"),
    }


def run_size(size: str, root: Path, runs: int) -> dict:
    proc, db = start(root, size)
    try:
        count = db.exec({"op": "count", "coll": "docs", "filter": {}})["count"]
        sample = db.exec({"op": "find", "coll": "docs", "filter": {}, "limit": 20})
        ids = [row["_id"] for row in sample]
        if not ids:
            raise RuntimeError(f"{size}: no documents")
        first_id = ids[0]
        ops = operations(db, first_id, ids * 10, size)
        results = {}
        for name, (payload, iterations, budget) in ops.items():
            print(f"  {name} x{iterations} x{runs}", flush=True)
            try:
                per_run = [measure(lambda p=payload: db.exec(p), iterations) for _ in range(runs)]
            except Exception as error:  # noqa: BLE001 - record an explicit failed cell
                per_run = []
                results[name] = {"tier": "A", "budget": BUDGET[budget], "p50_ms": None, "p95_ms": None, "error": str(error), "payload": payload, "runs": [], "iterations": iterations}
                continue
            med = {
                "p50_ms": round(statistics.median(item["p50_ms"] for item in per_run), 6),
                "p95_ms": round(statistics.median(item["p95_ms"] for item in per_run), 6),
            }
            results[name] = {"tier": "A", "budget": BUDGET[budget], **med, "runs": per_run, "iterations": iterations, "payload": payload}
        history = db.exec({"op": "history", "coll": "docs", "id": first_id, "include_docs": True})
        rev = (history.get("revisions") or [{}])[0].get("rev")
        coll = db.collection("docs")
        specials = {
            "find_one": (lambda: coll.find_one({"_id": first_id}), 100, "other", {"op": "find_one", "coll": "docs", "filter": {"_id": first_id}}),
            "cursor_find_get_more": (lambda: list(coll.find_cursor({"_id": {"$in": ids[:500]}}, batch_size=100, limit=500)), 30, "other", {"op": "find_cursor", "filter": {"_id": {"$in": "500 sampled ids"}}, "batch_size": 100, "limit": 500}),
            "list_databases": (lambda: db.exec({"op": "list_databases"}), 100, "other", {"op": "list_databases"}),
            "get_collection_timeseries": (lambda: db.exec({"op": "get_collection_timeseries", "coll": "docs"}), 100, "other", {"op": "get_collection_timeseries", "coll": "docs"}),
            "get_collection_history": (lambda: db.exec({"op": "get_collection_history", "coll": "docs"}), 100, "other", {"op": "get_collection_history", "coll": "docs"}),
            "get_collection_events": (lambda: db.exec({"op": "get_collection_events", "coll": "docs"}), 100, "other", {"op": "get_collection_events", "coll": "docs"}),
            "http_healthz": (lambda: db._http.get("/healthz"), 100, "other", {"op": "GET", "path": "/healthz"}),
            "http_metrics": (lambda: db._http.get("/metrics"), 100, "other", {"op": "GET", "path": "/metrics"}),
            "http_capabilities": (lambda: db._http.get("/v1/capabilities"), 100, "other", {"op": "GET", "path": "/v1/capabilities"}),
            "http_server": (lambda: db._http.get("/v1/server"), 100, "other", {"op": "GET", "path": "/v1/server"}),
            "http_network": (lambda: db._http.get("/v1/network"), 100, "other", {"op": "GET", "path": "/v1/network"}),
            "http_auth": (lambda: db._http.get("/v1/auth"), 100, "other", {"op": "GET", "path": "/v1/auth"}),
            "aggregate_group": (lambda: db.exec({"op": "aggregate", "coll": "docs", "pipeline": [{"$match": {"_id": first_id}}, {"$group": {"_id": "$status", "n": {"$sum": 1}}}]}), 30, "other", {"op": "aggregate", "coll": "docs"}),
            # Keep the known-slow cells last: a timeout must not poison the
            # independent read cells above them on the same daemon session.
            "find_filter_sort": (lambda: db.exec({"op": "find", "coll": "docs", "filter": {"status": "active"}, "sort": [["n", -1]], "limit": 100}), 30, "other", {"op": "find", "coll": "docs", "filter": {"status": "active"}, "sort": [["n", -1]], "limit": 100}),
        }
        if rev is not None:
            specials["get_version"] = (lambda r=rev: db.exec({"op": "get_version", "coll": "docs", "version": r, "id": first_id}), 100, "other", {"op": "get_version", "coll": "docs", "version": rev, "id": first_id})
        for name, (fn, iterations, budget, payload) in specials.items():
            print(f"  {name} x{iterations} x{runs}", flush=True)
            try:
                per_run = [measure(fn, iterations) for _ in range(runs)]
            except Exception as error:  # noqa: BLE001
                results[name] = {"tier": "A", "budget": BUDGET[budget], "p50_ms": None, "p95_ms": None, "error": str(error), "payload": payload, "runs": [], "iterations": iterations}
                continue
            med = {
                "p50_ms": round(statistics.median(item["p50_ms"] for item in per_run), 6),
                "p95_ms": round(statistics.median(item["p95_ms"] for item in per_run), 6),
            }
            results[name] = {"tier": "A", "budget": BUDGET[budget], **med, "runs": per_run, "iterations": iterations, "payload": payload}
        return {
            "root": str(root.relative_to(ROOT)),
            "collection": "docs",
            "documents": count,
            "first_id": first_id,
            "sample_ids": ids,
            "runs": runs,
            "operations": results,
        }
    finally:
        stop(proc, db)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--only", choices=["1m", "100m"])
    ap.add_argument("--out", type=Path, default=ROOT / "data" / "coverage" / "measurements.json")
    args = ap.parse_args()
    sizes = [args.only] if args.only else ["1m", "100m"]
    import hashlib
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    daemon_sha = hashlib.sha256(DAEMON.read_bytes()).hexdigest()
    prepare_100m_view()
    data = {"artifact": "data/coverage/measurements.json", "tier": "A", "build": {"commit": commit, "daemon_sha256": daemon_sha}, "fixtures": {size: str(path.relative_to(ROOT)) for size, path in FIXTURES.items()}, "shape": {"shards": 10, "shard_key": "suffix", "map_size": 32 * 1024**3, "storage": "segment", "bucket_max_docs": 512, "bucket_max_bytes": 524288}, "sizes": {}}
    for size in sizes:
        fixture = FIXTURES[size]
        if not fixture.exists():
            raise SystemExit(f"missing fixture {fixture}")
        root = READ_ROOTS[size]
        print(f"measuring {size} fixture={fixture} root={root}", flush=True)
        data["sizes"][size] = run_size(size, root, args.runs)
        data["sizes"][size]["fixture"] = str(fixture.relative_to(ROOT))
        data["sizes"][size]["root"] = str(root.relative_to(ROOT))
    if "1m" in data["sizes"] and "100m" in data["sizes"]:
        rows = []
        for name, one in data["sizes"]["1m"]["operations"].items():
            hundred = data["sizes"]["100m"]["operations"][name]
            budget = min(one["budget"], hundred["budget"])
            if one.get("p50_ms") is None or hundred.get("p50_ms") is None:
                rows.append({"op": name, "tier": "A", "1m_p50_ms": one.get("p50_ms"), "1m_p95_ms": one.get("p95_ms"), "100m_p50_ms": hundred.get("p50_ms"), "100m_p95_ms": hundred.get("p95_ms"), "ratio": None, "budget": budget, "verdict": "FAIL", "reason": hundred.get("error") or one.get("error")})
                continue
            ratio = round(hundred["p50_ms"] / max(one["p50_ms"], 0.001), 3)
            rows.append({"op": name, "tier": "A", "1m_p50_ms": one["p50_ms"], "1m_p95_ms": one["p95_ms"], "100m_p50_ms": hundred["p50_ms"], "100m_p95_ms": hundred["p95_ms"], "ratio": ratio, "budget": budget, "verdict": "PASS" if ratio <= budget else "FAIL"})
        data["table"] = rows
        data["over_budget"] = sum(1 for row in rows if row["verdict"] == "FAIL")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(data, indent=2) + "\n")
    if data.get("table"):
        print(json.dumps(data["table"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
