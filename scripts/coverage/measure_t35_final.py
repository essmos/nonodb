#!/usr/bin/env python3
"""T35 final measurement: 1M per-accumulator projection parity + 100M headline.

Plan stated before running: 4 runs (1M/100M x before/after). 1M 18-accumulator
filtered group ~60 s per binary; 100M raw-full-group shape ~753 s before,
expected 60-120 s after. Existing roots only; no copy/restore.
"""
from __future__ import annotations
import json, os, signal, socket, subprocess, sys, time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB
OUT = ROOT / "data/coverage/t35-filtered-group-projection.json"
BEFORE = ROOT / "data/coverage/binaries/nonodb-daemon-302649d"
AFTER = ROOT / "target/release/nonodb-daemon"
ROOTS = {"1m": ROOT / "data/comparable-1m", "100m": ROOT / "data/coverage-work/tier-a-100m"}


def wait(sock, proc):
    for _ in range(6000):
        if sock.exists():
            s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try: s.connect(str(sock)); s.close(); return
            except OSError: s.close()
        if proc.poll() is not None: raise RuntimeError("daemon exited")
        time.sleep(.05)
    raise RuntimeError("socket timeout")


def pipeline(size):
    if size == "100m":
        return [{"$match": {"status": {"$exists": True}}},
                {"$group": {"_id": "$status", "n": {"$sum": 1}, "sum": {"$sum": "$amount"}}}]
    v = "$n"; y = "$tenant"; t = "$n"
    return [{"$match": {"n": {"$gte": 0}}}, {"$group": {
        "_id": "$status", "sum": {"$sum": v}, "avg": {"$avg": v}, "min": {"$min": v},
        "max": {"$max": v}, "first": {"$first": v}, "last": {"$last": v}, "count": {"$count": {}},
        "p50": {"$percentile": {"input": v, "p": [0.5]}}, "median": {"$median": v},
        "sdpop": {"$stdDevPop": v}, "sdsamp": {"$stdDevSamp": v},
        "hist": {"$histogram": {"input": v, "boundaries": [0, 100, 1000, 1000000]}},
        "counter": {"$counterAgg": {"input": v, "time": t}},
        "gauge": {"$gaugeAgg": {"input": v, "time": t}},
        "vwap": {"$vwap": {"price": v, "volume": y}},
        "corr": {"$corr": {"x": v, "y": y}}, "cov": {"$covariance": {"x": v, "y": y}},
        "reg": {"$regression": {"x": v, "y": y}}}}]


def run(binary, size):
    sock = ROOT / f"data/coverage-work/t35final-{size}-{binary.name}.sock"; sock.unlink(missing_ok=True)
    env = os.environ.copy(); env.update({"NONODB_DATA": str(ROOTS[size]), "NONODB_SOCK": str(sock),
        "NONODB_LOG": "warn", "NONODB_CACHE_TTL": "0", "NONODB_REQUEST_TIMEOUT": "1700",
        "NONODB_AGGREGATE_ALLOW_SCAN": "1"})
    log = open(ROOT / f"data/coverage-work/t35final-{size}-{binary.name}.log", "w")
    proc = subprocess.Popen([str(binary)], env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        wait(sock, proc); db = NonoDB(str(sock), cache_ttl=0, timeout=1700); c = db.collection("docs")
        total = c.count({}); started = time.perf_counter(); rows = c.aggregate(pipeline(size))
        ms = round((time.perf_counter() - started) * 1000, 3); db.close()
        return {"binary": str(binary.relative_to(ROOT)), "sha256": os.popen(f"sha256sum {binary}").read().split()[0],
                "collection_count": total, "documents_examined": total, "build_ms": 0, "read_ms": ms, "rows": rows}
    finally:
        try: proc.send_signal(signal.SIGTERM); proc.wait(20)
        except Exception: proc.kill()
        log.close()


def main():
    out = {"artifact": str(OUT.relative_to(ROOT)), "goal": "T35 filtered $group projection",
           "git_head": os.popen("git rev-parse --short HEAD").read().strip(),
           "branch": os.popen("git rev-parse --abbrev-ref HEAD").read().strip(),
           "plan": {"runs": 4, "1m_per_accumulator_18": True, "100m_shape": "raw-full-group count+sum",
                    "no_fixture_copy": True, "build_ms": 0},
           "fixtures": {}, "accumulators": {}}
    for size in ("1m", "100m"):
        before = run(BEFORE, size); after = run(AFTER, size)
        out["fixtures"][size] = {"before": before, "after": after, "exact": before["rows"] == after["rows"]}
        fields = sorted({k for row in before["rows"] for k in row if k != "_id"})
        out["accumulators"][size] = {f: {
            "before": {r["_id"]: r.get(f) for r in before["rows"]},
            "after": {r["_id"]: r.get(f) for r in after["rows"]},
            "exact": {r["_id"]: r.get(f) for r in before["rows"]} == {r["_id"]: r.get(f) for r in after["rows"]}}
            for f in fields}
        OUT.write_text(json.dumps(out, indent=1) + "\n")
        print(f"{size}: before {before['read_ms']} after {after['read_ms']} exact={out['fixtures'][size]['exact']}", flush=True)
    print("done", flush=True)

if __name__ == "__main__": main()
