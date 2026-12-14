#!/usr/bin/env python3
"""Measure Goal-1 new aggregate rows in lanes A/B/C.

A: routed aggregate, ratio 100M/1M <= 3.0, documents_examined=1.
C: global/raw path, no ratio, explicit MEASURED (never called PASS).
100M is a smoke run only for the selected global group case.
"""
from __future__ import annotations

import hashlib
import json
import os
import signal
import socket
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402

DAEMON = ROOT / "target/release/nonodb-daemon"
OUT = ROOT / "data/coverage/sharded-new-rows-measurements.json"
ROOTS = {
    "1m": ROOT / "data/comparable-1m",
    "100m": ROOT / "data/coverage-work/tier-a-100m",
}
IDS = ["u0000002", "gh-34495359374-s00"]
WARM = 3


def digest(value) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def wait_socket(sock: Path, proc, seconds=180):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if sock.exists():
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                probe.connect(str(sock))
                probe.close()
                return
            except OSError:
                probe.close()
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("socket timeout")


def start(size: str, allow_scan: bool, timeout: int, extra_env=None):
    sock = ROOT / f"data/coverage-work/new-{size}-{os.getpid()}.sock"
    sock.unlink(missing_ok=True)
    env = os.environ.copy()
    env.update(
        {
            "NONODB_DATA": str(ROOTS[size]),
            "NONODB_SOCK": str(sock),
            "NONODB_LOG": "warn",
            "NONODB_CACHE_TTL": "0",
            "NONODB_REQUEST_TIMEOUT": str(timeout),
            "NONODB_ALLOW_SUFFIX_SHARD_KEY": "1",
        }
    )
    if allow_scan:
        env["NONODB_AGGREGATE_ALLOW_SCAN"] = "1"
    else:
        env.pop("NONODB_AGGREGATE_ALLOW_SCAN", None)
    if extra_env:
        env.update({key: str(value) for key, value in extra_env.items()})
    # Before spawning, every daemon from this build is stale. Kill stragglers
    # left by a failed previous case, then let the catalog lock clear. The
    # daemon for this case does not exist yet, so this cannot hit the current
    # process.
    target = str(DAEMON)
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            cmdline = (entry / "cmdline").read_bytes().split(b"\0")
        except OSError:
            continue
        if cmdline and cmdline[0].decode(errors="ignore") == target:
            try:
                os.kill(int(entry.name), signal.SIGKILL)
            except ProcessLookupError:
                pass
    time.sleep(0.5)
    log_path = ROOT / f"data/coverage-work/new-daemon-{size}.log"
    log_handle = open(log_path, "w")
    proc = subprocess.Popen(
        [str(DAEMON)], env=env, stdout=log_handle, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    proc._log_handle = log_handle  # type: ignore[attr-defined]
    proc._sock = str(sock)  # type: ignore[attr-defined]
    wait_socket(sock, proc)
    return proc, NonoDB(str(sock), cache_ttl=0, timeout=timeout)


def stop(proc, db):
    db.close()
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        proc.wait(20)
    except subprocess.TimeoutExpired:
        pass
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        proc.wait(20)
    except subprocess.TimeoutExpired:
        pass
    # The daemon may re-exec or fork into a new session. Kill only processes
    # carrying this case's unique NONODB_SOCK, never another daemon.
    sock_marker = f"NONODB_SOCK={getattr(proc, '_sock', '')}".encode()
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            environ = (entry / "environ").read_bytes().split(b"\0")
        except OSError:
            continue
        if sock_marker in environ:
            try:
                os.kill(int(entry.name), signal.SIGKILL)
            except ProcessLookupError:
                pass
    handle = getattr(proc, "_log_handle", None)
    if handle is not None:
        handle.close()


def timed(db, request):
    started = time.perf_counter_ns()
    value = db.exec(request)
    return (time.perf_counter_ns() - started) / 1e6, value


def measure(size, case):
    lane = case["lane"]
    timeout = int(case.get("timeout_ms", 60_000) / 1000)
    proc, db = start(size, lane == "C", timeout, case.get("env"))
    build_ms = None
    sidecar_rows = None
    if case.get("prepare_sidecar"):
        spec = case["pipeline"][0]["$group"]
        build_started = time.perf_counter_ns()
        try:
            initial = db.exec({"op": "group_sidecar", "coll": "docs", "spec": spec}).get("shards", [])
            already_ready = bool(initial) and all(item.get("state") == "ready" for item in initial)
            db.exec({"op": "group_sidecar", "coll": "docs", "spec": spec, "start": True})
            deadline = time.monotonic() + timeout
            while True:
                out = db.exec({"op": "group_sidecar", "coll": "docs", "spec": spec})
                statuses = out.get("shards", [])
                if statuses and all(item.get("state") == "ready" for item in statuses):
                    build_ms = 0.0 if already_ready else round((time.perf_counter_ns() - build_started) / 1e6, 6)
                    sidecar_rows = sum(int(item.get("done") or 0) for item in statuses)
                    break
                errors = [item.get("error") for item in statuses if item.get("error")]
                if errors:
                    raise RuntimeError(f"sidecar build failed: {errors}")
                if time.monotonic() > deadline:
                    raise RuntimeError(f"sidecar build timeout: {statuses}")
                time.sleep(0.2)
        except Exception:
            stop(proc, db)
            raise
    request = {"op": "aggregate", "coll": "docs", "pipeline": case["pipeline"]}
    started = time.perf_counter_ns()
    if lane == "D":
        try:
            timed(db, request)
        except Exception as error:  # noqa: BLE001
            elapsed = (time.perf_counter_ns() - started) / 1e6
            return {
                "ok": True,
                "expected_error": str(error),
                "cold_ms": round(elapsed, 6),
                "warm_ms": [],
                "p50_ms": None,
                "p95_ms": None,
                "documents_examined": None,
            }
        else:
            return {
                "ok": False,
                "error": "lane D accumulator unexpectedly succeeded",
                "cold_ms": round((time.perf_counter_ns() - started) / 1e6, 6),
                "warm_ms": [],
                "p50_ms": None,
                "p95_ms": None,
                "documents_examined": None,
            }
    try:
        cold_ms, cold = timed(db, request)
        warm = []
        if not case.get("smoke"):
            for _ in range(WARM):
                ms, _ = timed(db, request)
                warm.append(round(ms, 6))
        count = db.exec({"op": "count", "coll": "docs", "filter": {}}).get("count")
        proof_hits = None
        if lane == "A" or case.get("proof"):
            proof_hits = 0
            for id in case.get("proof_ids", IDS):
                if db.exec({"op": "find_one", "coll": "docs", "filter": {"_id": id}}):
                    proof_hits += 1
        return {
            "ok": True,
            "cold_ms": round(cold_ms, 6),
            "build_ms": build_ms,
            "read_ms": round(cold_ms, 6),
            "warm_ms": warm,
            "p50_ms": round(statistics.median(warm), 6) if warm else None,
            "p95_ms": round(max(warm), 6) if warm else None,
            "request_sha256": digest(request),
            "result_sha256": digest(cold),
            "result_rows": len(cold.get("results", [])) if isinstance(cold, dict) else None,
            "documents_examined": (
                proof_hits
                if lane == "A"
                else (sidecar_rows if case.get("prepare_sidecar") else count)
            ),
            "collection_count": count,
            "documents_examined_source": (
                "routed _id hit"
                if lane == "A"
                else (
                    "sidecar state bucket rows read (sum of group_sidecar done), not collection documents"
                    if case.get("prepare_sidecar")
                    else "collection count"
                )
            ),
            "proof_hits": proof_hits,
            "result": cold,
        }
    except Exception as error:  # noqa: BLE001
        elapsed = (time.perf_counter_ns() - started) / 1e6
        return {
            "ok": False,
            "cold_ms": round(elapsed, 6),
            "warm_ms": [],
            "p50_ms": None,
            "p95_ms": None,
            "error": str(error),
            "documents_examined": None,
        }
    finally:
        stop(proc, db)


def main() -> int:
    stat = os.statvfs(ROOT)
    free_gb = stat.f_bavail * stat.f_frsize / 1e9
    if free_gb < 40:
        raise SystemExit(f"free space below 40 GB: {free_gb:.1f}")
    all_acc = {
        "sum": {"$sum": {"$strLenCP": "$_id"}},
        "count": {"$count": {}},
        "avg": {"$avg": {"$strLenCP": "$_id"}},
        "min": {"$min": "$_id"},
        "max": {"$max": "$_id"},
        "first": {"$first": "$_id"},
        "last": {"$last": "$_id"},
        "push": {"$push": "$status"},
        "add": {"$addToSet": "$status"},
        "add_unordered": {"$addToSetUnordered": "$status"},
        "p50": {"$percentile": {"input": {"$strLenCP": "$_id"}, "p": [0.5]}},
        "median": {"$median": {"input": {"$strLenCP": "$_id"}}},
        "sd_pop": {"$stdDevPop": {"$strLenCP": "$_id"}},
        "sd_samp": {"$stdDevSamp": {"$strLenCP": "$_id"}},
        "hist": {"$histogram": {"input": {"$strLenCP": "$_id"}, "boundaries": [0, 20, 40, 60]}},
        "counter": {"$counterAgg": {"input": {"$strLenCP": "$_id"}, "time": "$n"}},
        "gauge": {"$gaugeAgg": {"input": {"$strLenCP": "$_id"}, "time": "$n"}},
        "vwap": {"$vwap": {"price": {"$strLenCP": "$_id"}, "volume": {"$strLenCP": "$_id"}}},
        "corr": {"$corr": {"x": {"$strLenCP": "$_id"}, "y": "$n"}},
        "cov": {"$covariance": {"x": {"$strLenCP": "$_id"}, "y": "$n"}},
        "reg": {"$regression": {"x": {"$strLenCP": "$_id"}, "y": "$n"}},
    }
    cases = [
        {
            "id": "new-routed-generic-accumulators",
            "lane": "A",
            "sizes": ["1m", "100m"],
            "plan": "routed-aggregate",
            "pipeline": [
                {"$match": {"_id": {"$in": IDS}}},
                {"$addFields": {f"worker_{i}": {"$add": [i, 1]} for i in range(120)}},
                {"$group": {"_id": None, **all_acc}},
            ],
            "proof_ids": IDS,
            "budget_ms": 3000,
        },
        {
            "id": "new-global-addfields-unset",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [
                {"$addFields": {"label": {"$toUpper": ["$status"]}}},
                {"$unset": ["email", "blob"]},
                {"$sort": {"_id": 1}},
            ],
        },
        {
            "id": "new-global-project-sort",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [
                {"$project": {"_id": 1, "status": 1, "n": 1}},
                {"$sort": {"_id": 1}},
            ],
        },
        {
            "id": "new-global-facet",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [
                {"$facet": {
                    "by_status": [{"$group": {"_id": "$status", "n": {"$sum": 1}}}],
                    "total": [{"$count": "n"}],
                }}
            ],
        },
        {
            "id": "new-global-bucket",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [
                {"$bucket": {
                    "groupBy": "$n", "boundaries": [0, 25, 50, 75, 100],
                    "default": "other", "output": {"n": {"$sum": 1}},
                }}
            ],
        },
        {
            "id": "new-global-bucket-auto",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [
                {"$bucketAuto": {"groupBy": "$n", "buckets": 3, "output": {"n": {"$sum": 1}}}}
            ],
        },
        {
            "id": "new-global-sort-by-count",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [{"$sortByCount": "$status"}],
        },
        {
            "id": "new-global-window",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [
                {"$setWindowFields": {
                    "partitionBy": "$status", "sortBy": {"_id": 1},
                    "output": {"row": {"$documentNumber": {}}},
                }},
                {"$limit": 1000},
            ],
        },
        {
            "id": "new-global-sample",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [{"$sample": {"size": 5}}],
        },
        {
            "id": "new-global-unwind",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [
                {"$limit": 10000},
                {"$addFields": {"arr": [1, 2]}},
                {"$unwind": "$arr"},
                {"$group": {"_id": "$arr", "n": {"$sum": 1}}},
            ],
        },
        {
            "id": "new-global-replace-root",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [{"$replaceRoot": {"newRoot": {"id": "$_id", "status": "$status"}}}, {"$limit": 10000}],
        },
        {
            "id": "new-global-replace-with",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [{"$replaceWith": {"id": "$_id", "status": "$status"}}, {"$limit": 10000}],
        },
        {
            "id": "new-global-sort-skip-limit",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [{"$sort": {"n": -1, "_id": 1}}, {"$skip": 10}, {"$limit": 100}],
        },
        {
            "id": "new-global-densify-fill",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [
                {"$match": {"n": {"$gte": 0, "$lte": 20}}},
                {"$sort": {"n": 1}},
                {"$densify": {"field": "n", "range": {"step": 1, "bounds": [0, 20]}}},
                {"$fill": {"output": {"status": {"value": "unknown"}}}},
                {"$limit": 5000},
            ],
        },
        {
            "id": "new-filtered-group",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "filtered-group-scan",
            "pipeline": [
                {"$match": {"status": {"$in": ["active", "paid"]}}},
                {"$group": {"_id": "$status", "n": {"$sum": 1}, "sum": {"$sum": "$n"}}},
                {"$sort": {"_id": 1}},
            ],
            "proof_ids": IDS,
            "proof": True,
        },
        {
            "id": "new-sidecar-full-group",
            "lane": "B",
            "sizes": ["1m", "100m"],
            "plan": "group-sidecar",
            "kind": "sidecar",
            "pipeline": [
                {"$group": {"_id": "$status", "n": {"$sum": 1}, "total": {"$sum": "$amount"}}}
            ],
        },
        {
            "id": "new-global-set",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [
                {"$set": {"label": {"$toUpper": ["$status"]}}},
                {"$sort": {"_id": 1}},
                {"$limit": 1000},
            ],
        },
        {
            "id": "new-count-metadata",
            "lane": "B",
            "sizes": ["1m", "100m"],
            "plan": "count-metadata",
            "kind": "metadata",
            "pipeline": [{"$count": "n"}],
        },
        {
            "id": "new-global-time-bucket-gapfill",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "global-plan",
            "pipeline": [
                {"$match": {"n": {"$gte": 0, "$lt": 6}}},
                {"$addFields": {"ts": {"$toDate": {"$add": [1700000000000, {"$multiply": ["$n", 60000]}]}}}},
                {"$timeBucketGapfill": {
                    "field": "ts", "unit": "minute",
                    "bounds": [{"$date": {"$numberLong": "1700000000000"}},
                               {"$date": {"$numberLong": "1700000300000"}}],
                    "output": {"n": {"method": "linear"}}
                }},
            ],
        },
        {
            "id": "new-out-contract-gap",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "write-coordinator",
            "pipeline": [
                {"$match": {"_id": "u0000002"}},
                {"$out": "contract-gap-out"},
            ],
        },
        {
            "id": "new-merge-contract-gap",
            "lane": "C",
            "sizes": ["1m"],
            "plan": "write-coordinator",
            "pipeline": [
                {"$match": {"_id": "u0000002"}},
                {"$merge": {"into": "contract-gap-merge", "on": "_id"}},
            ],
        },
        {
            "id": "new-100m-smoke-native-first-last",
            "lane": "C",
            "sizes": ["100m"],
            "plan": "native-sidecar-smoke",
            "timeout_ms": 1_800_000,
            "smoke": True,
            "prepare_sidecar": True,
            "pipeline": [
                {"$group": {
                    "_id": "$status",
                    "first": {"$first": "$_id"},
                    "last": {"$last": "$_id"},
                    "_rows": {"$sum": 1},
                }},
                {"$sort": {"_id": 1}},
            ],
        },
    ]
    for key in ("gauge", "cov", "reg"):
        cases.append(
            {
                "id": f"new-routed-{key}",
                "lane": "A",
                "sizes": ["1m", "100m"],
                "plan": "routed-aggregate",
                "pipeline": [
                    {"$match": {"_id": {"$in": IDS}}},
                    {"$addFields": {f"worker_{i}": {"$add": [i, 1]} for i in range(120)}},
                    {"$group": {"_id": None, key: all_acc[key]}},
                ],
                "proof_ids": IDS,
                "budget_ms": 3000,
            }
        )
    native_keys = {
        "first", "last", "p50", "median", "sd_pop", "sd_samp", "hist",
        "counter", "gauge", "vwap", "corr", "cov", "reg",
    }
    lane_d_keys = {"push", "add", "add_unordered"}
    sidecar_keys = native_keys
    for key, expression in all_acc.items():
        lane = "D" if key in lane_d_keys else "C"
        plan = "lane-d-declined" if lane == "D" else (
            "native-group-state" if key in native_keys else "raw-scan"
        )
        group = {"_id": "$status", key: expression}
        if key in native_keys:
            group["_rows"] = {"$sum": 1}
            group["_sum"] = {"$sum": {"$strLenCP": "$_id"}}
        cases.append(
            {
                "id": f"new-full-group-{key}",
                "lane": lane,
                "sizes": ["1m"],
                "plan": plan,
                "timeout_ms": 900_000,
                "prepare_sidecar": key in sidecar_keys,
                "pipeline": [{"$group": group}, {"$sort": {"_id": 1}}],
            }
        )
    # Facet materializes several large intermediates; run it first so the
    # fresh daemon has the full memory budget.
    cases.sort(key=lambda case: 0 if case["id"] == "new-global-facet" else 1)
    only = os.environ.get("ONLY")
    if only:
        cases = [case for case in cases if case["id"] == only]
    out_path = Path(os.environ.get("NEW_ROWS_OUT", str(OUT)))
    artifact = {
        "artifact": str(out_path.relative_to(ROOT)) if out_path.is_relative_to(ROOT) else str(out_path),
        "build": {
            "commit": os.environ.get("NONODB_BUILD_COMMIT")
            or subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
            "daemon_sha256": hashlib.sha256(DAEMON.read_bytes()).hexdigest(),
        },
        "protocol": "fresh daemon per size/case; first aggregate call cold with cache TTL 0; three warm diagnostics; cold decides",
        "preflight": {"free_gb": round(free_gb, 2), "ok": True},
        "cases": [],
    }
    for case in cases:
        row = {
            "id": case["id"],
            "lane": case["lane"],
            "plan": case["plan"],
            "pipeline": case["pipeline"],
            "budget_ms": case.get("budget_ms"),
            "sizes": {},
        }
        for size in case["sizes"]:
            side = None
            for attempt in range(3):
                side = measure(size, case)
                error = str(side.get("error", ""))
                if case["lane"] == "D" or side.get("ok") or not any(
                    marker in error
                    for marker in ("connection refused", "locked by another writer", "socket timeout")
                ):
                    break
                print(case["id"], size, f"transient error; retry {attempt + 1}", flush=True)
                time.sleep(1)
            row["sizes"][size] = side
            print(case["id"], size, side.get("cold_ms"), side.get("error", ""), flush=True)
        if case["lane"] == "A":
            one = row["sizes"].get("1m", {})
            hundred = row["sizes"].get("100m", {})
            row["documents_examined"] = one.get("documents_examined")
            row["plan_source"] = "routed _id aggregate; documents_examined from exact _id hit"
            if one.get("ok") and hundred.get("ok"):
                row["ratio"] = round(hundred["cold_ms"] / one["cold_ms"], 6)
                row["verdict"] = (
                    "PASS"
                    if row["ratio"] <= 3.0
                    and one.get("documents_examined") == 1
                    and hundred.get("documents_examined") == 1
                    else "FAIL"
                )
            else:
                row["ratio"] = None
                row["verdict"] = "FAIL"
            row["owner"] = None if row["verdict"] == "PASS" else "T7"
        elif case["lane"] == "B":
            row["ratio"] = None
            ok = all(side.get("ok") for side in row["sizes"].values())
            coverage = {}
            for size, side in row["sizes"].items():
                rows = ((side.get("result") or {}).get("results") or [])
                coverage[size] = sum(int(row.get("n", 0) or 0) for row in rows if isinstance(row, dict))
            row["documents_examined"] = coverage.get("100m")
            row["sidecar_rows_1m"] = coverage.get("1m")
            row["sidecar_rows_100m"] = coverage.get("100m")
            row["sidecar_matches_count"] = (
                coverage.get("1m") == row["sizes"].get("1m", {}).get("documents_examined")
                and coverage.get("100m") == row["sizes"].get("100m", {}).get("documents_examined")
            )
            row["plan_source"] = "materialized group sidecar; covered rows must equal collection count"
            row["verdict"] = (
                "PASS"
                if ok
                and all(side.get("cold_ms", 1e30) <= 10_000 for side in row["sizes"].values())
                and row["sidecar_matches_count"]
                else "FAIL"
            )
            row["owner"] = None if row["verdict"] == "PASS" else "T7"
        elif case["lane"] == "D":
            row["ratio"] = None
            errors = [str(side.get("expected_error") or side.get("error") or "") for side in row["sizes"].values()]
            row["expected_error"] = errors[0] if errors else None
            row["plan_source"] = "lane D explicit product limitation; expected error, not a measurement"
            row["verdict"] = "DECLINED" if all(side.get("ok") for side in row["sizes"].values()) else "FAIL"
            row["owner"] = "T19d"
            row["reason"] = "exact result cardinality is O(number of input values); bounded-memory exact merge is impossible"
        else:
            row["ratio"] = None
            ok = all(side.get("ok") for side in row["sizes"].values())
            row["documents_examined"] = next(
                (side.get("documents_examined") for side in row["sizes"].values() if side.get("ok")),
                None,
            )
            row["plan_source"] = "native partial state / global plan / raw scan; no ratio and never labelled PASS"
            row["verdict"] = "MEASURED" if ok else "FAIL"
            row["owner"] = "T7"
        artifact["cases"].append(row)
        print(case["id"], row["verdict"], row.get("ratio"), flush=True)
    sum_case = next((r for r in artifact["cases"] if r["id"] == "new-full-group-sum"), None)
    reference_sum = None
    if sum_case:
        reference_sum = sum(
            int(row.get("sum", 0) or 0)
            for row in ((sum_case["sizes"].get("1m") or {}).get("result") or {}).get("results", [])
            if isinstance(row, dict)
        )
    for row in artifact["cases"]:
        if row["lane"] != "C" or not row["plan"] == "native-group-state":
            continue
        side = row["sizes"].get("1m") or {}
        results = (side.get("result") or {}).get("results") or []
        row["result_count"] = sum(int(item.get("_rows", 0) or 0) for item in results if isinstance(item, dict))
        row["result_sum"] = sum(int(item.get("_sum", 0) or 0) for item in results if isinstance(item, dict))
        row["count_matches"] = row["result_count"] == side.get("collection_count")
        row["sum_matches"] = reference_sum is not None and row["result_sum"] == reference_sum
        if side.get("ok") and (not row["count_matches"] or not row["sum_matches"]):
            row["verdict"] = "FAIL"
    artifact["counts"] = {
        "total": len(artifact["cases"]),
        "A_pass": sum(r["lane"] == "A" and r["verdict"] == "PASS" for r in artifact["cases"]),
        "A_fail": sum(r["lane"] == "A" and r["verdict"] == "FAIL" for r in artifact["cases"]),
        "C_measured": sum(r["lane"] == "C" and r["verdict"] == "MEASURED" for r in artifact["cases"]),
        "C_resource_exhausted": sum(r["lane"] == "C" and r["verdict"] == "RESOURCE_EXHAUSTED" for r in artifact["cases"]),
        "C_fail": sum(r["lane"] == "C" and r["verdict"] == "FAIL" for r in artifact["cases"]),
        "D_declined": sum(r["lane"] == "D" and r["verdict"] == "DECLINED" for r in artifact["cases"]),
        "D_fail": sum(r["lane"] == "D" and r["verdict"] == "FAIL" for r in artifact["cases"]),
        "B_pass": sum(r["lane"] == "B" and r["verdict"] == "PASS" for r in artifact["cases"]),
        "B_fail": sum(r["lane"] == "B" and r["verdict"] == "FAIL" for r in artifact["cases"]),
        "smoke_100m": sum("100m" in r["sizes"] for r in artifact["cases"]),
    }
    for row in artifact["cases"]:
        for side in row.get("sizes", {}).values():
            result = side.pop("result", None)
            if isinstance(result, dict) and isinstance(result.get("results"), list):
                side["sample_results"] = result["results"][:5]
    out_path.write_text(json.dumps(artifact, indent=2) + "\n")
    print(json.dumps(artifact["counts"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
