#!/usr/bin/env python3
"""Tier-B writes on disposable restores of the 1M and 100M fixtures.

Each run deletes its target, restores the frozen archive into
`<target>/default`, registers the restored catalog, starts a daemon, performs
the named scaling-sensitive writes, stops, and deletes the target. No write
ever touches a source fixture or a cp -a copy.
"""
from __future__ import annotations

import argparse
import json
import os
import hashlib
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402

sys.path.insert(0, str(ROOT / "scripts"))
import fixture_archive  # noqa: E402

CLI = ROOT / "target" / "release" / "nonodb-cli"
REGISTER = ROOT / "target" / "release" / "examples" / "register_sharded"
DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/release/nonodb-daemon"))
WORK = ROOT / "data" / "coverage-work"
ARCHIVES = {"1m": ROOT / "data/fixtures/comparable-1m-root.clean", "100m": ROOT / "data/fixtures/shard-perf-write.clean.zst"}
BUDGET = 3.0


def free() -> int:
    return shutil.disk_usage(WORK).free


def restore(size: str, target: Path, log: Path) -> float:
    shutil.rmtree(target, ignore_errors=True)
    target.mkdir(parents=True)
    archive = ARCHIVES[size]
    metadata = {
        "archive_size_bytes": archive.stat().st_size,
        "sha256": hashlib.sha256(archive.read_bytes()).hexdigest(),
        "documents": 1000000 if size == "1m" else 100000045,
    }
    started = time.time()
    fixture_archive.restore(archive, target / "default", metadata, database="", log=log, check_sha256=True)
    subprocess.run([str(REGISTER), str(target / "default"), "docs"], cwd=ROOT, check=True, stdout=subprocess.DEVNULL)
    return time.time() - started


def start(root: Path, sock: Path, log: Path) -> subprocess.Popen:
    try:
        sock.unlink()
    except FileNotFoundError:
        pass
    env = os.environ.copy()
    env.update({"NONODB_DATA": str(root), "NONODB_SOCK": str(sock), "NONODB_LOG": "warn", "NONODB_CACHE_TTL": "0", "NONODB_MEMORY_LIMIT_BYTES": str(1 * 1024**3)})
    fh = log.open("wb")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=fh, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if sock.exists():
            return proc
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("socket timeout")


def stop(proc: subprocess.Popen, db: NonoDB) -> None:
    db.close()
    proc.terminate()
    try:
        proc.wait(timeout=20)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def timed(fn) -> float:
    started = time.perf_counter()
    fn()
    return round((time.perf_counter() - started) * 1000.0, 3)


def run_once(size: str, run: int, target: Path, reuse: bool = False) -> dict:
    log = WORK / f"tier-b-restore-{size}-r{run}.log"
    if reuse:
        subprocess.run([str(REGISTER), str(target / "default"), "docs"], cwd=ROOT, check=True, stdout=subprocess.DEVNULL)
        restore_seconds = 0.0
    else:
        restore_seconds = restore(size, target, log)
    proc = start(target, WORK / f"tier-b-{size}.sock", WORK / f"tier-b-{size}-daemon.log")
    db = NonoDB(str(WORK / f"tier-b-{size}.sock"), cache_ttl=0.0, timeout=300.0)
    try:
        count = db.exec({"op": "count", "coll": "docs", "filter": {}})["count"]
        rows = db.exec({"op": "find", "coll": "docs", "filter": {}, "limit": 2200})
        ids = [row["_id"] for row in rows]
        if len(ids) < 2200:
            raise RuntimeError(f"{size}: only {len(ids)} sampled ids")
        measure_ids, fam_ids = ids[:1000], ids[1000:1200]
        tag = f"cov-{size}-{run}"
        inserted = [{"_id": f"{tag}-{i}", "coverage_mark": run, "n": i} for i in range(1000)]
        insert_ms = timed(lambda: [db.exec({"op": "insert", "coll": "docs", "doc": doc}) for doc in inserted[:200]])
        insert_batch_ms = timed(lambda: db.exec({"op": "insert_many", "coll": "docs", "docs": inserted[200:]}))
        update_ms = timed(lambda: [db.exec({"op": "update", "coll": "docs", "filter": {"_id": value}, "update": {"$set": {"coverage_mark": run}}}) for value in measure_ids])
        fam_ms = timed(lambda: [db.exec({"op": "find_and_modify", "coll": "docs", "filter": {"_id": value}, "update": {"$set": {"coverage_mark": run}}, "new": True}) for value in fam_ids])
        delete_ms = timed(lambda: [db.exec({"op": "delete", "coll": "docs", "filter": {"_id": value}}) for value in measure_ids])
        ttl_ms = timed(lambda: db.exec({"op": "set_collection_ttl", "coll": "docs", "ttl_seconds": 3600}))
        index_started = time.perf_counter()
        index_error = None
        try:
            index_ms = timed(lambda: db.exec({"op": "create_index", "coll": "docs", "field": "coverage_mark"}))
        except Exception as error:  # noqa: BLE001 - a measured timeout is evidence, not a skipped cell
            index_ms = None
            index_error = f"create_index attempt failed after {time.perf_counter() - index_started:.3f}s: {error}"
        return {
            "run": run,
            "restore_seconds": round(restore_seconds, 3),
            "documents_before": count,
            "free_before_gib": round(free() / 1024**3, 2),
            "ms": {
                "insert_200_single": insert_ms,
                "insert_800_batch": insert_batch_ms,
                "insert_1000_total": round(insert_ms + insert_batch_ms, 3),
                "update_1000_total": update_ms,
                "find_and_modify_200_total": fam_ms,
                "delete_1000_total": delete_ms,
                "create_index": index_ms,
                "set_collection_ttl": ttl_ms,
            },
            "not_measured": {"create_index": index_error} if index_error else {},
            "attempted": {"create_index": True},
        }
    finally:
        stop(proc, db)
        if not reuse:
            shutil.rmtree(target, ignore_errors=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--size", choices=["1m", "100m"], action="append")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--out", type=Path, default=ROOT / "data" / "coverage" / "tier-b.json")
    ap.add_argument("--reuse", action="store_true", help="reuse an already-restored target; do not delete it")
    args = ap.parse_args()
    sizes = args.size or ["1m", "100m"]
    import hashlib
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    data = {"artifact": "data/coverage/tier-b.json", "tier": "B", "build": {"commit": commit, "daemon_sha256": hashlib.sha256(DAEMON.read_bytes()).hexdigest()}, "named_scaling_sensitive": ["insert_1000_total", "update_1000_total", "find_and_modify_200_total", "delete_1000_total", "create_index", "set_collection_ttl"], "archives": {size: str(path.relative_to(ROOT)) for size, path in ARCHIVES.items()}, "sizes": {}}
    for size in sizes:
        if not ARCHIVES[size].is_file():
            raise SystemExit(f"missing archive {ARCHIVES[size]}")
        if free() < 40 * 1024**3:
            raise SystemExit(f"disk guard: {free()/1024**3:.1f} GiB free")
        target = WORK / f"tier-b-{size}"
        runs = []
        for run in range(1, args.runs + 1):
            print(f"{size} run {run}: restore+measure", flush=True)
            runs.append(run_once(size, run, target, args.reuse))
        med = {}
        for name in runs[0]["ms"]:
            values = [run["ms"][name] for run in runs if run["ms"][name] is not None]
            if not values:
                med[name] = {"median": None, "min": None, "max": None, "runs": []}
                continue
            med[name] = {"median": round(statistics.median(values), 3), "min": min(values), "max": max(values), "runs": values}
        data["sizes"][size] = {"runs": runs, "medians": med, "documents": runs[0]["documents_before"]}
    if "1m" in data["sizes"] and "100m" in data["sizes"]:
        table = []
        for name in data["named_scaling_sensitive"]:
            one = data["sizes"]["1m"]["medians"][name]["median"]
            hundred = data["sizes"]["100m"]["medians"][name]["median"]
            if one is None or hundred is None:
                reason = "100M create_index was attempted and timed out; owned by T19d" if hundred is None and name == "create_index" else "missing measurement"
                table.append({"op": name, "1m_ms": one, "100m_ms": hundred, "ratio": None, "budget": BUDGET, "verdict": "FAIL", "owner": "T19d", "reason": reason})
                continue
            ratio = round(hundred / max(one, 0.001), 3)
            row = {"op": name, "1m_ms": one, "100m_ms": hundred, "ratio": ratio, "budget": BUDGET, "verdict": "PASS" if ratio <= BUDGET else "FAIL"}
            if row["verdict"] == "FAIL":
                row["owner"] = "T19d"
                row["reason"] = f"ratio {ratio:.3f}x exceeds the 3.00x contract budget; write scaling is owned by T19d"
            table.append(row)
        data["table"] = table
        data["over_budget"] = sum(1 for row in table if row["verdict"] == "FAIL")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(data, indent=2) + "\n")
    print(json.dumps(data.get("table", data["sizes"]), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
