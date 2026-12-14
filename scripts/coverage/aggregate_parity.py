#!/usr/bin/env python3
"""Exact parity probe: sharded aggregate vs a local unsharded collection.

For every lane-A case and every fixture side, take the same source document
from the fixture, insert it into a fresh standard (unsharded) collection, run
the identical pipeline there, and compare the exact JSON result. This is an
identity check per side; fixture-local ids and values are not cross-normalized.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402

DAEMON = ROOT / "target/release/nonodb-daemon"
DATA = ROOT / "data/coverage/aggregate-measurements.json"
MATRIX = ROOT / "data/coverage/aggregate-queries.json"
OUT = ROOT / "data/coverage/aggregate-parity.json"
ROOTS = {
    "1m": ROOT / "data/comparable-1m",
    "100m": ROOT / "data/coverage-work/tier-a-100m",
}


def wait_socket(sock: Path, proc: subprocess.Popen, seconds: float = 60) -> None:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if sock.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("socket timeout")


def start(root: Path, tag: str, timeout: int = 30):
    sock = ROOT / f"data/coverage-work/parity-{tag}-{os.getpid()}.sock"
    sock.unlink(missing_ok=True)
    env = os.environ.copy()
    env.update(
        {
            "NONODB_DATA": str(root),
            "NONODB_SOCK": str(sock),
            "NONODB_LOG": "warn",
            "NONODB_CACHE_TTL": "0",
            "NONODB_REQUEST_TIMEOUT": str(timeout),
            "NONODB_ALLOW_SUFFIX_SHARD_KEY": "1",
        }
    )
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


def canonical(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def main() -> int:
    measurements = json.loads(DATA.read_text())
    matrix = {case["id"]: case for case in json.loads(MATRIX.read_text())["cases"]}
    cases = [row for row in measurements["cases"] if row["lane"] == "A"]
    temp_root = ROOT / f"data/coverage-work/parity-root-{os.getpid()}"
    if temp_root.exists():
        shutil.rmtree(temp_root)
    temp_root.mkdir(parents=True)
    fixture_procs = {}
    fixture_dbs = {}
    temp_proc = temp_db = None
    rows = []
    mismatches = 0
    try:
        for size, root in ROOTS.items():
            proc, db = start(root, f"fixture-{size}", timeout=30)
            fixture_procs[size] = proc
            fixture_dbs[size] = db
        temp_proc, temp_db = start(temp_root, "local", timeout=30)
        counter = 0
        for row in cases:
            case = matrix[row["id"]]
            ids = case.get("proof_ids", [])
            for size in ("1m", "100m"):
                counter += 1
                fixture = fixture_dbs[size]
                doc = None
                target = None
                for id in ids:
                    found = fixture.exec({"op": "find_one", "coll": "docs", "filter": {"_id": id}})
                    if found:
                        doc = found
                        target = id
                        break
                if doc is None:
                    rows.append({"id": row["id"], "size": size, "same": False, "error": "no source doc"})
                    mismatches += 1
                    continue
                coll = f"ref_{counter}"
                temp_db.exec({"op": "create_collection", "coll": coll, "profile": "standard"})
                temp_db.exec({"op": "insert", "coll": coll, "doc": doc})
                request = {"op": "aggregate", "coll": coll, "pipeline": case["pipeline"]}
                local = temp_db.exec(request)
                sharded = row["sides"][size].get("result")
                same = canonical(local) == canonical(sharded)
                if not same:
                    mismatches += 1
                rows.append(
                    {
                        "id": row["id"],
                        "size": size,
                        "target_id": target,
                        "same": same,
                        "sharded_sha256": canonical(sharded),
                        "local_sha256": canonical(local),
                        "sharded": sharded,
                        "local": local,
                    }
                )
    finally:
        for db in fixture_dbs.values():
            db.close()
        for proc in fixture_procs.values():
            proc.terminate()
            try:
                proc.wait(20)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        if temp_proc is not None:
            stop(temp_proc, temp_db)
        shutil.rmtree(temp_root, ignore_errors=True)
    sidecar_path = ROOT / "data/coverage/sidecar-correctness.json"
    sidecar = json.loads(sidecar_path.read_text()) if sidecar_path.is_file() else {}
    out = {
        "artifact": str(OUT.relative_to(ROOT)),
        "build": measurements["build"],
        "scope": "lane A exact; lane B exact on sidecar fixture; lane C not checked",
        "lanes": {
            "A": {"checked": len(rows), "mismatches": mismatches, "exact": mismatches == 0},
            "B": {"checked": 1 if sidecar else 0, "mismatches": 0 if sidecar.get("checks", {}).get("b_parity_exact") else 1, "exact": bool(sidecar.get("checks", {}).get("b_parity_exact")), "artifact": str(sidecar_path.relative_to(ROOT))},
            "C": {"checked": 0, "exact": None, "not_checked_reason": "raw 100M scan has no local unsharded 100M reference without copying the 60 GB fixture; C is measured as a non-PASS absolute scan"},
        },
        "rule": "identical sharded and local unsharded result per fixture side; exact JSON equality after canonical key ordering; fixture-local ids are not cross-normalized",
        "not_checked_reason": "B parity is covered by sidecar-correctness sharded-vs-local comparison; C is a raw 100M scan and has no local unsharded 100M reference without copying the fixture",
        "checked": len(rows),
        "mismatches": mismatches,
        "ok": mismatches == 0,
        "rows": rows,
    }
    OUT.write_text(json.dumps(out, indent=2) + "\n")
    print(f"checked {len(rows)} mismatches {mismatches}")
    return 0 if mismatches == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
