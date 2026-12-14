#!/usr/bin/env python3
"""Measure the s17 shard parameter rows on the current build.

The expensive 100M sort/aggregate cells run once; cheap cells use repeated
samples. The 10M single baseline is the same comparison as s17-013.
"""
from __future__ import annotations
import hashlib, json, os, statistics, subprocess, sys, time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402
DAEMON = ROOT / "target/release/nonodb-daemon"
ROOTS = {"1m": ROOT / "data/comparable-1m", "10m": ROOT / "data/single-10m", "100m": ROOT / "data/coverage-work/tier-a-100m"}

def start(size):
    sock = ROOT / f"data/coverage-work/s17-{size}.sock"; sock.unlink(missing_ok=True)
    env = os.environ.copy(); env.update({"NONODB_DATA": str(ROOTS[size]), "NONODB_SOCK": str(sock), "NONODB_LOG": "warn", "NONODB_CACHE_TTL": "0", "NONODB_REQUEST_TIMEOUT": "900", "NONODB_AGGREGATE_ALLOW_SCAN": "1", "NONODB_ALLOW_SUFFIX_SHARD_KEY": "1"})
    p = subprocess.Popen([str(DAEMON)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(2400):
        if sock.exists(): return p, NonoDB(str(sock), cache_ttl=0, timeout=900)
        if p.poll() is not None: raise RuntimeError(f"{size} daemon exited {p.returncode}")
        time.sleep(0.05)
    raise RuntimeError(f"{size} socket timeout")

def stop(p, db):
    db.close(); p.terminate()
    try: p.wait(20)
    except subprocess.TimeoutExpired: p.kill(); p.wait()

def pct(values, p):
    values = sorted(values); return values[min(len(values)-1, int(len(values)*p))]

def timed(db, payload, iterations=1):
    samples = []
    for _ in range(iterations):
        t = time.perf_counter(); db.exec(payload); samples.append((time.perf_counter()-t)*1000)
    return samples

def main():
    out = {"artifact":"data/appendix-b/s17-current.json","build":{"commit":"7da432ad11018ffcf87e934f18b16273bd40472b","daemon_sha256":hashlib.sha256(DAEMON.read_bytes()).hexdigest()},"rows":{}}
    handles = {}
    try:
        for size in ("1m","10m","100m"):
            handles[size] = start(size)
        db1, db10, db100 = handles["1m"][1], handles["10m"][1], handles["100m"][1]
        point_payload = {"op":"lookup","coll":"docs","values":["u0000002"]}
        point = timed(db1, point_payload, 200)
        first = db100.exec({"op":"find","coll":"docs","filter":{},"limit":20})
        id100 = first[0]["_id"]
        point100 = timed(db100, {"op":"lookup","coll":"docs","values":[id100]}, 200)
        def point_row(values):
            return {"p50_ms":round(statistics.median(values),3),"p95_ms":round(pct(values,.95),3),"p99_ms":round(pct(values,.99),3),"samples":len(values)}
        out["rows"]["s17-001"] = {"1m":point_row(point),"100m":point_row(point100)}
        find100 = {"op":"find","coll":"docs","filter":{},"limit":100}
        out["rows"]["s17-002"] = {
            "1m": {"find_limit_100_ms":round(statistics.median(timed(db1,find100,20)),3),
                    "find_sort_skip_ms":round(statistics.median(timed(db1,{"op":"find","coll":"docs","filter":{},"sort":[["n",-1]],"skip":100,"limit":100},3)),3)},
            "100m": {"find_limit_100_ms":round(statistics.median(timed(db100,find100,5)),3),
                     "find_sort_skip_ms":round(timed(db100,{"op":"find","coll":"docs","filter":{},"sort":[["n",-1]],"skip":100,"limit":100},1)[0],3)},
        }
        count100 = db100.exec({"op":"count","coll":"docs","filter":{}})["count"]
        agg = {"op":"aggregate","coll":"docs","pipeline":[{"$group":{"_id":"$status","n":{"$sum":1}}}]}
        out["rows"]["s17-004"] = {
            "1m": {"count_ms":round(statistics.median(timed(db1,{"op":"count","coll":"docs","filter":{}},20)),3),
                    "aggregate_group_ms":round(statistics.median(timed(db1,agg,3)),3),"count":1000000},
            "100m": {"count_ms":round(statistics.median(timed(db100,{"op":"count","coll":"docs","filter":{}},5)),3),
                      "aggregate_group_ms":round(timed(db100,agg,1)[0],3),"count":count100},
        }
        find10 = timed(db10,find100,20)
        agg10 = timed(db10,agg,3)
        out["rows"]["s17-013"] = {
            "10m_single": {"find_limit_100_ms":round(statistics.median(find10),3),"aggregate_group_ms":round(statistics.median(agg10),3)},
            "100m_sharded": {"find_limit_100_ms":out["rows"]["s17-002"]["100m"]["find_limit_100_ms"],"aggregate_group_ms":out["rows"]["s17-004"]["100m"]["aggregate_group_ms"]},
        }
        (ROOT/"data/appendix-b/s17-current.json").write_text(json.dumps(out,indent=2)+"\n")
        print(json.dumps(out,indent=2)); return 0
    finally:
        for p,db in handles.values(): stop(p,db)

if __name__ == "__main__": raise SystemExit(main())
