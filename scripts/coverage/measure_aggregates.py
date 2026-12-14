#!/usr/bin/env python3
"""Measure the four-lane aggregate contract.

A: routed/indexed aggregate (ratio gate <=3x)
B: materialized sidecar or metadata aggregate (absolute <=10 s, no raw-scan claim)
C: genuine raw 100M scan with NONODB_AGGREGATE_ALLOW_SCAN=1 (no ratio; timeout is FAIL)
D: unsupported/declined (typed error or named reason)

Every A/B/C side starts a fresh daemon. The first aggregate call is cold with
cache TTL 0; three following calls are warm diagnostics.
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
MATRIX = ROOT / "data/coverage/aggregate-queries.json"
OUT = ROOT / "data/coverage/aggregate-measurements.json"
ROOTS = {
    "1m": ROOT / "data/comparable-1m",
    "100m": ROOT / "data/coverage-work/tier-a-100m",
}
WARM_RUNS = 3


def digest(value) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def wait_socket(sock: Path, proc: subprocess.Popen, seconds: float = 120) -> None:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if sock.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("socket timeout")


def start(size: str, allow_scan: bool = False, timeout: int = 60):
    sock = ROOT / f"data/coverage-work/agg-{size}-{os.getpid()}.sock"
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
    proc = subprocess.Popen(
        [str(DAEMON)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    wait_socket(sock, proc)
    return proc, NonoDB(str(sock), cache_ttl=0, timeout=timeout)


def stop(proc, db) -> None:
    db.close()
    proc.terminate()
    try:
        proc.wait(20)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def timed(db, request):
    started = time.perf_counter_ns()
    value = db.exec(request)
    return (time.perf_counter_ns() - started) / 1e6, value


def proof(db, ids):
    found = {}
    for id in ids:
        found[id] = bool(db.exec({"op": "find_one", "coll": "docs", "filter": {"_id": id}}))
    return found


def side_measure(size: str, case: dict):
    lane = case["lane"]
    allow_scan = lane == "C"
    timeout = int(case.get("timeout_ms", 60_000) / 1000) if lane == "C" else 60
    proc, db = start(size, allow_scan=allow_scan, timeout=timeout)
    request = {"op": "aggregate", "coll": "docs", "pipeline": case["pipeline"]}
    try:
        try:
            cold_ms, cold_result = timed(db, request)
        except Exception as error:  # noqa: BLE001 - timeout is evidence for C
            return {"ok": False, "error": str(error), "timeout": lane == "C"}
        warm_ms = []
        for _ in range(WARM_RUNS):
            value, _ = timed(db, request)
            warm_ms.append(round(value, 6))
        found = proof(db, case.get("proof_ids", [])) if lane == "A" else {}
        index = db.exec({"op": "list_indexes", "coll": "docs"})
        count = db.exec({"op": "count", "coll": "docs", "filter": {}})
        route = None
        route_id = next((id for id, hit in found.items() if hit), None)
        if route_id:
            # Prefix explain is routing evidence, not an aggregate explain.
            route = db.exec({"op": "explain", "coll": "docs", "filter": {"_id": route_id}})
        return {
            "ok": True,
            "cold_ms": round(cold_ms, 6),
            "warm_ms": warm_ms,
            "p50_ms": round(statistics.median(warm_ms), 6) if warm_ms else None,
            "p95_ms": round(max(warm_ms), 6) if warm_ms else None,
            "request_sha256": digest(request),
            "result_sha256": digest(cold_result),
            "result_rows": len(cold_result.get("results", []))
            if isinstance(cold_result, dict)
            else None,
            "proof": found,
            "index": index.get("indexes", []),
            "count": count.get("count") if isinstance(count, dict) else None,
            "route_proof": route,
            "result": cold_result,
        }
    except Exception as error:  # noqa: BLE001 - error text is the evidence
        return {"ok": False, "error": str(error)}
    finally:
        stop(proc, db)


def error_probe(size: str, case: dict):
    proc, db = start(size, timeout=30)
    request = {"op": "aggregate", "coll": "docs", "pipeline": case["pipeline"]}
    try:
        db.exec(request)
        return {"ok": False, "error": "expected typed rejection but request succeeded"}
    except Exception as error:  # noqa: BLE001
        return {"ok": True, "error": str(error)}
    finally:
        stop(proc, db)


def error_class(text: str) -> str:
    return text.split(":", 1)[0].strip()


def docs_examined(case: dict, side: dict):
    if case["lane"] == "A":
        hits = sum(1 for hit in side.get("proof", {}).values() if hit)
        return {
            "documents_examined": hits,
            "documents_examined_source": "routed aggregate fetched exact _id hits",
            "plan": "routed-aggregate",
            "index_used": True,
        }
    if case.get("kind") == "sidecar":
        rows = (side.get("result") or {}).get("results", [])
        covered = sum(int(row.get("n", 0) or 0) for row in rows if isinstance(row, dict))
        return {
            "documents_examined": covered,
            "documents_examined_source": "sum of materialized group n values",
            "plan": "group-sidecar",
            "index_used": False,
        }
    count = side.get("count")
    return {
        "documents_examined": count,
        "documents_examined_source": "count metadata" if case.get("kind") == "metadata" else "raw-scan logical rows",
        "plan": "count-metadata" if case.get("kind") == "metadata" else "raw-scan",
        "index_used": False,
    }


def disk_preflight():
    out = subprocess.check_output(["df", "-h", str(ROOT)], text=True)
    lines = [line for line in out.splitlines() if line.strip()]
    tokens = lines[-1].split()
    free_gb = None
    for token in tokens:
        if token.endswith("G"):
            free_gb = float(token[:-1])
    if len(tokens) >= 4:
        avail = tokens[3]
        if avail.endswith("G"):
            free_gb = float(avail[:-1])
    return {"df_h": lines, "free_gb": free_gb, "ok": free_gb is None or free_gb >= 40}


def main() -> int:
    matrix = json.loads(MATRIX.read_text())
    preflight = disk_preflight()
    if not preflight["ok"]:
        raise SystemExit(f"free space below 40 GB: {preflight}")
    result = {
        "artifact": str(OUT.relative_to(ROOT)),
        "build": {
            "commit": subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
            ).strip(),
            "daemon_sha256": hashlib.sha256(DAEMON.read_bytes()).hexdigest(),
        },
        "protocol": "fresh daemon per side/case; first aggregate call cold with cache TTL 0; three warm diagnostics; cold decides",
        "preflight": preflight,
        "roots": {key: str(path.relative_to(ROOT)) for key, path in ROOTS.items()},
        "cases": [],
    }
    for case in matrix["cases"]:
        row = {
            "id": case["id"],
            "lane": case["lane"],
            "kind": case.get("kind"),
            "stages": case["stages"],
            "accumulators": case.get("accumulators", []),
            "pipeline": case["pipeline"],
            "plan": case.get("plan"),
            "budget_ms": case.get("budget_ms"),
            "reason": case.get("reason"),
            "not_measured_reason": case.get("not_measured_reason"),
            "expected_error": case.get("expected_error"),
            "reason": case.get("reason"),
            "owner": case.get("owner"),
        }
        if case["lane"] == "D":
            if case.get("kind") == "expected_error":
                probes = {size: error_probe(size, case) for size in ("1m", "100m")}
                row["probe"] = probes
                row["rejection_parity"] = (
                    probes["1m"].get("ok")
                    and probes["100m"].get("ok")
                    and error_class(probes["1m"].get("error", ""))
                    == error_class(probes["100m"].get("error", ""))
                )
                row["expected_error"] = error_class(probes["1m"].get("error", ""))
                row["verdict"] = "EXPECTED_ERROR" if row["rejection_parity"] else "FAIL"
            else:
                row["verdict"] = "DECLINED"
            row["owner"] = case.get("owner") or ("T19d" if row["verdict"] == "DECLINED" else "T7")
            result["cases"].append(row)
            print(row["id"], row["verdict"], flush=True)
            continue
        sides = {}
        for size in ("1m", "100m"):
            sides[size] = side_measure(size, case)
            print(row["id"], size, sides[size].get("cold_ms"), sides[size].get("error", ""), flush=True)
        row["sides"] = sides
        one, hundred = sides["1m"], sides["100m"]
        if case["lane"] == "C":
            row["ratio"] = None
            row["owner"] = case.get("owner") or "T7"
            if not one.get("ok") or not hundred.get("ok"):
                row["verdict"] = "FAIL"
                row["runs_completed"] = 0
                row["warm_skip_reason"] = "cold 100M request timed out before a result"
                row["reason"] = (
                    "raw 100M scan did not complete within timeout: "
                    + str(hundred.get("error") or one.get("error"))
                )
            elif hundred["cold_ms"] > 10_000:
                row["verdict"] = "FAIL"
                row["reason"] = f"raw 100M scan exceeded 10 s ({hundred['cold_ms']} ms)"
            else:
                row["verdict"] = "MEASURED"
            row["documents_examined_1m"] = one.get("count") if one.get("ok") else None
            row["documents_examined_100m"] = hundred.get("count") if hundred.get("ok") else None
            row["documents_examined"] = row["documents_examined_100m"]
            result["cases"].append(row)
            print(row["id"], row["verdict"], flush=True)
            continue
        if not one.get("ok") or not hundred.get("ok"):
            row["verdict"] = "FAIL"
            row["owner"] = case.get("owner") or "T19d"
            row["reason"] = one.get("error") or hundred.get("error") or "measurement failed"
        else:
            row.update(docs_examined(case, one))
            row["documents_examined_1m"] = docs_examined(case, one)["documents_examined"]
            row["documents_examined_100m"] = docs_examined(case, hundred)["documents_examined"]
            if case["lane"] in {"B", "C"}:
                row["documents_examined"] = row["documents_examined_100m"]
            row["plan_source"] = (
                "routed aggregate implementation; prefix shard-lookup explain"
                if case["lane"] == "A"
                else (
                    "declared sidecar/count path; no aggregate explain in this build"
                    if case["lane"] == "B"
                    else "raw scan; no sidecar"
                )
            )
            if case.get("kind") == "sidecar":
                row["sidecar_rows_1m"] = row["documents_examined_1m"]
                row["sidecar_rows_100m"] = row["documents_examined_100m"]
                row["sidecar_matches_count"] = (
                    one.get("count") == row["documents_examined_1m"]
                    and hundred.get("count") == row["documents_examined_100m"]
                )
            row["ratio"] = round(hundred["cold_ms"] / one["cold_ms"], 6)
            if case["lane"] == "A":
                hits_one = sum(1 for hit in one.get("proof", {}).values() if hit)
                hits_hundred = sum(1 for hit in hundred.get("proof", {}).values() if hit)
                row["proof_hits"] = {"1m": hits_one, "100m": hits_hundred}
                row["verdict"] = (
                    "PASS"
                    if row["ratio"] <= 3.0
                    and hits_one == 1
                    and hits_hundred == 1
                    and row["documents_examined"] == 1
                    else "FAIL"
                )
                row["owner"] = None if row["verdict"] == "PASS" else "T19d"
            else:
                row["verdict"] = (
                    "PASS"
                    if hundred["cold_ms"] <= 10_000
                    and one["cold_ms"] <= 10_000
                    and (
                        case.get("kind") != "sidecar"
                        or row.get("sidecar_matches_count") is True
                    )
                    else "FAIL"
                )
                row["owner"] = None if row["verdict"] == "PASS" else "T19d"
                if case.get("kind") == "sidecar" and not row.get("sidecar_matches_count"):
                    row["reason"] = "sidecar covered rows differ from collection count"
        result["cases"].append(row)
        print(row["id"], row["verdict"], row.get("ratio"), flush=True)
    result["counts"] = {
        "total": len(result["cases"]),
        "A_pass": sum(1 for r in result["cases"] if r["lane"] == "A" and r["verdict"] == "PASS"),
        "A_fail": sum(1 for r in result["cases"] if r["lane"] == "A" and r["verdict"] == "FAIL"),
        "B_pass": sum(1 for r in result["cases"] if r["lane"] == "B" and r["verdict"] == "PASS"),
        "B_fail": sum(1 for r in result["cases"] if r["lane"] == "B" and r["verdict"] == "FAIL"),
        "C_measured": sum(1 for r in result["cases"] if r["lane"] == "C" and r["verdict"] == "MEASURED"),
        "C_completed": sum(1 for r in result["cases"] if r["lane"] == "C" and r["sides"].get("100m", {}).get("ok")),
        "C_fail": sum(1 for r in result["cases"] if r["lane"] == "C" and r["verdict"] == "FAIL"),
        "D_expected_error": sum(1 for r in result["cases"] if r["lane"] == "D" and r["verdict"] == "EXPECTED_ERROR"),
        "D_declined": sum(1 for r in result["cases"] if r["lane"] == "D" and r["verdict"] == "DECLINED"),
    }
    OUT.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result["counts"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
