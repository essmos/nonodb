#!/usr/bin/env python3
"""Measure the API/HTTP rows that had no 1M/100M timing yet.

Reads use the existing fixtures directly. Mutating rows use a disposable
`gap` collection so the `docs` fixture is never modified by the timing pass.
"""
from __future__ import annotations
import argparse, hashlib, json, os, statistics, subprocess, sys, time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402
DAEMON = ROOT / "target/release/nonodb-daemon"
WORK = ROOT / "data/coverage-work"
FIX = {"1m": ROOT / "data/comparable-1m", "100m": ROOT / "data/shard-perf-write"}
VIEW = {"1m": FIX["1m"], "100m": WORK / "tier-a-100m"}

def view100() -> None:
    d = VIEW["100m"] / "default"; d.mkdir(parents=True, exist_ok=True)
    for n, t in {"docs": FIX["100m"] / "docs", **{f"shard-{i:02d}": FIX["100m"] / f"shard-{i:02d}" for i in range(10)}}.items():
        l = d / n
        if l.is_symlink() or l.exists(): l.unlink()
        l.symlink_to(t)

def pct(v, p):
    v = sorted(v); return v[min(len(v)-1, int(len(v)*p))]

def start(root: Path, name: str):
    sock = WORK / f"gap-{name}.sock"
    try: sock.unlink()
    except FileNotFoundError: pass
    env = os.environ.copy(); env.update({"NONODB_DATA": str(root), "NONODB_SOCK": str(sock), "NONODB_LOG": "warn", "NONODB_CACHE_TTL": "0", "NONODB_REQUEST_TIMEOUT": "10", "NONODB_ALLOW_SUFFIX_SHARD_KEY": "1"})
    fh = (WORK / f"gap-{name}-daemon.log").open("wb")
    p = subprocess.Popen([str(DAEMON)], env=env, stdout=fh, stderr=subprocess.STDOUT)
    end = time.monotonic() + 60
    while time.monotonic() < end:
        if sock.exists():
            return p, NonoDB(str(sock), cache_ttl=0, timeout=10)
        if p.poll() is not None: raise RuntimeError(f"daemon exited {p.returncode}")
        time.sleep(.05)
    raise RuntimeError("socket timeout")

def stop(p, db):
    db.close(); p.terminate()
    try: p.wait(20)
    except subprocess.TimeoutExpired: p.kill(); p.wait()

def cases(db: NonoDB, ids: list[str]):
    first = ids[0]
    def cur(): return list(db.collection("docs").find_cursor({"_id": {"$in": ids[:500]}}, batch_size=100, limit=500))
    def close_cur():
        g = db.collection("docs").find_cursor({"_id": {"$in": ids[:50]}}, batch_size=10, limit=50)
        next(iter(g), None)
        close = getattr(g, "close", None)
        if close: close()
    return {
      "s01-003": (lambda: db.exec({"op":"find","coll":"docs","filter":{"_id":first},"limit":100}), 20, "read"),
      "s01-004": (lambda: db.exec({"op":"find_one","coll":"docs","filter":{"_id":first}}), 50, "read"),
      "s01-008": (lambda: db.exec({"op":"count","coll":"docs","filter":{}}), 100, "read"),
      "s02-001": (lambda: db.exec({"op":"lookup","coll":"docs","values":ids[:100]}), 20, "read"),
      "s02-002": (lambda: db.exec({"op":"explain_lookup","coll":"docs","values":ids[:10]}), 20, "read"),
      "s04-008": (lambda: db.exec({"op":"index_status","coll":"docs"}), 50, "read"),
      "s06-001": (lambda: db.exec({"op":"history","coll":"docs","id":first,"include_docs":True}), 50, "read"),
      "s06-004": (lambda: db.exec({"op":"get_collection_history","coll":"docs"}), 50, "read"),
      "s07-002": (lambda: db.exec({"op":"get_collection_columnar","coll":"docs"}), 50, "read"),
      "s07-012": (lambda: db.exec({"op":"get_collection_metrics","coll":"docs"}), 50, "read"),
      "s10-001": (lambda: db.exec({"op":"list_collections"}), 50, "read"),
      "s10-007": (lambda: db.exec({"op":"list_databases"}), 50, "read"),
      "s11-001": (lambda: db._http.get("/healthz"), 50, "http"),
      "s11-002": (lambda: db._http.get("/metrics"), 50, "http"),
      "s11-003": (lambda: db._http.get("/v1/capabilities"), 50, "http"),
      "s11-004": (lambda: db._http.get("/v1/server"), 50, "http"),
      "s11-005": (lambda: db._http.get("/v1/network"), 50, "http"),
      "s11-006": (lambda: db._http.get("/v1/auth"), 50, "http"),
      "s14-001": (lambda: db._http.get("/v1/server"), 50, "http"),
      "s14-015": (lambda: db._http.get("/v1/network"), 50, "http"),
      "s14-016": (lambda: db._http.get("/v1/auth"), 50, "http"),
      # Slow scatter/cursor cases last: a timeout here must not poison the
      # transport/admin cells above.
      "s02-004": (cur, 5, "read"),
      "s02-006": (cur, 5, "read"),
      "s02-007": (close_cur, 10, "read"),
      "s03-001": (lambda: db.exec({"op":"aggregate","coll":"docs","pipeline":[{"$match":{"_id":first}},{"$group":{"_id":"$status","n":{"$sum":1}}}]}), 20, "read"),
    }

def writes(db: NonoDB):
    c = db.collection("gap")
    tag = str(os.getpid())
    def insert(): db.exec({"op":"insert","coll":"gap","doc":{"_id": f"g-{tag}-{time.time_ns()}", "n": 1}})
    def insert_many(): c.insert_many([{"_id": f"gm-{tag}-{time.time_ns()}-{i}", "n": i} for i in range(10)])
    return {
      "s01-001": (insert, 20, "write"),
      "s01-002": (insert_many, 20, "write"),
      "s01-005": (lambda: db.exec({"op":"update","coll":"gap","filter":{"_id":f"g-{tag}"},"update":{"$set":{"n":2}}}), 20, "write"),
      "s01-006": (lambda: db.exec({"op":"find_and_modify","coll":"gap","filter":{"_id":f"g-{tag}"},"update":{"$set":{"n":3}},"new":True}), 20, "write"),
      "s01-007": (lambda: db.exec({"op":"delete","coll":"gap","filter":{"_id":f"g-{tag}"}}), 20, "write"),
      "s04-001": (lambda: db.exec({"op":"create_index","coll":"gap","fields":["n"]}), 10, "write"),
      "s04-002": (lambda: db.exec({"op":"create_indexes","coll":"gap","indexes":[{"fields":["n"],"name":"gap_n"}]}), 10, "write"),
      "s04-003": (lambda: db.exec({"op":"drop_index","coll":"gap","index":"gap_n"}), 10, "write"),
      "s06-003": (lambda: db.exec({"op":"set_collection_history","coll":"gap","max_versions":5}), 10, "write"),
      "s07-003": (lambda: db.exec({"op":"set_collection_columnar","coll":"gap","settings":{"bucketMaxDocs":64,"bucketMaxBytes":65536}}), 10, "write"),
      "s07-004": (lambda: db.exec({"op":"set_collection_timeseries","coll":"gap","settings":{"timeField":"ts"}}), 5, "write"),
      "s07-005": (lambda: db.exec({"op":"set_collection_ttl","coll":"gap","ttl_seconds":3600}), 10, "write"),
      "s07-006": (lambda: db.exec({"op":"set_collection_ttl_after","coll":"gap","ttl_seconds":3600,"field":"n"}), 10, "write"),
      "s07-007": (lambda: db.exec({"op":"retain_timeseries","coll":"gap","older_than_ms":0}), 5, "write"),
      "s07-008": (lambda: db.exec({"op":"backfill_collection_ttl","coll":"gap"}), 5, "write"),
      "s07-009": (lambda: db.exec({"op":"get_collection_ttl","coll":"gap"}), 20, "read"),
      "s10-005": (lambda: db.exec({"op":"create_collection","coll":"gap_tmp","profile":"columnar","sharded":{"shards":3,"shard_key":"suffix"}}), 5, "write"),
      "s10-006": (lambda: db.exec({"op":"drop_collection","coll":"gap_tmp"}), 5, "write"),
      "s10-008": (lambda: db.exec({"op":"create_database","database":"gapdb"}), 5, "write"),
      "s10-009": (lambda: db.exec({"op":"drop_database","database":"gapdb"}), 5, "write"),
    }

def measure(fn, n, runs):
    out=[]
    for _ in range(3): fn()
    for _ in range(runs):
        vals=[]
        for _ in range(n):
            t=time.perf_counter_ns(); fn(); vals.append((time.perf_counter_ns()-t)/1e6)
        out.append({"p50_ms":pct(vals,.5),"p95_ms":pct(vals,.95)})
    return {"p50_ms":round(statistics.median(x["p50_ms"] for x in out),6),"p95_ms":round(statistics.median(x["p95_ms"] for x in out),6),"runs":out,"iterations":n}

def run(size, runs, read_only=False):
    root=VIEW[size]; p,db=start(root,size)
    try:
        ids=[d["_id"] for d in db.exec({"op":"find","coll":"docs","filter":{},"limit":20})]
        if read_only:
            cc=cases(db,ids)
        else:
            for coll in ("gap","gap_tmp"):
                try: db.exec({"op":"drop_collection","coll":coll})
                except Exception: pass
            db.exec({"op":"create_collection","coll":"gap","profile":"columnar","sharded":{"shards":10,"shard_key":"suffix"}})
            db.exec({"op":"insert","coll":"gap","doc":{"_id":"g-"+str(os.getpid()),"n":0}})
            cc=cases(db,ids)|writes(db)
        res={}
        for ident,(fn,n,kind) in cc.items():
            print(f"  case {ident}", flush=True)
            try: res[ident]={"kind":kind,**measure(fn,n,runs)}
            except Exception as e: res[ident]={"kind":kind,"p50_ms":None,"p95_ms":None,"error":str(e)}
        return {"root":str(root.relative_to(ROOT)),"fixture":str(FIX[size].relative_to(ROOT)),"documents":1000000 if size=="1m" else 100000045,"operations":res}
    finally: stop(p,db)

def main():
    ap=argparse.ArgumentParser(); ap.add_argument("--runs",type=int,default=3); ap.add_argument("--only",choices=["1m","100m"]); ap.add_argument("--read-only",action="store_true"); ap.add_argument("--out",type=Path,default=ROOT/"data/coverage/gap-measurements.json"); a=ap.parse_args()
    view100(); commit=subprocess.check_output(["git","rev-parse","HEAD"],cwd=ROOT,text=True).strip(); sha=hashlib.sha256(DAEMON.read_bytes()).hexdigest()
    data={"artifact":"data/coverage/gap-measurements.json","build":{"commit":commit,"daemon_sha256":sha},"sizes":{}}
    for size in ([a.only] if a.only else ["1m","100m"]):
        print(f"gap {size} start", flush=True); data["sizes"][size]=run(size,a.runs,a.read_only); print(f"gap {size} done", flush=True)
        a.out.write_text(json.dumps(data,indent=2)+"\n")
    table=[]
    for ident,one in data["sizes"]["1m"]["operations"].items():
        hundred=data["sizes"]["100m"]["operations"].get(ident,{})
        row={"id":ident,"1m_p50_ms":one.get("p50_ms"),"1m_p95_ms":one.get("p95_ms"),"100m_p50_ms":hundred.get("p50_ms"),"100m_p95_ms":hundred.get("p95_ms"),"kind":one.get("kind")}
        if row["1m_p50_ms"] is not None and row["100m_p50_ms"] is not None:
            row["ratio"]=round(row["100m_p50_ms"]/max(row["1m_p50_ms"],.001),3); row["budget"]=3.0; row["verdict"]="PASS" if row["ratio"]<=3 else "FAIL"
            if row["verdict"]=="FAIL": row["owner"]="T19d"; row["reason"]=f"ratio {row['ratio']:.3f}x exceeds the 3.00x budget; sharded read/admin scaling is owned by T19d"
        else:
            row["ratio"]=None; row["budget"]=3.0; row["verdict"]="FAIL"; row["owner"]="instrument"; row["reason"]=hundred.get("error") or one.get("error") or "no timing"
        table.append(row)
    data["table"]=table; a.out.write_text(json.dumps(data,indent=2)+"\n"); print(json.dumps(table,indent=2)); sys.stdout.flush(); os._exit(0)
if __name__=="__main__": raise SystemExit(main())
