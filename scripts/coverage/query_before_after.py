#!/usr/bin/env python3
"""Before/after behavior for Goal-2 sharded query features.

`before` is the approved Goal-1 daemon (c6a184c, sha 0b6383ae); `after` is the
current daemon. Both run in isolated temporary data dirs and receive the same
fixture and requests. Failures are recorded as typed errors, never hidden.
"""
from __future__ import annotations
import json, os, signal, socket, subprocess, sys, tempfile, time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402
OUT = ROOT / "data/coverage/query-before-after.json"
BEFORE = ROOT / "data/coverage/binaries/nonodb-daemon-c6a184c"
AFTER = ROOT / "target/release/nonodb-daemon"


def wait(sock, proc):
    for _ in range(1200):
        if sock.exists():
            p = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try: p.connect(str(sock)); p.close(); return
            except OSError: p.close()
        if proc.poll() is not None: raise RuntimeError(f"exited {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("socket timeout")


def run(binary):
    with tempfile.TemporaryDirectory() as data_dir, tempfile.TemporaryDirectory() as work:
        data = Path(data_dir); sock = Path(work) / "db.sock"
        env = os.environ.copy(); env.update({"NONODB_DATA": str(data), "NONODB_SOCK": str(sock),
                                             "NONODB_LOG": "warn", "NONODB_CACHE_TTL": "0"})
        log = open(Path(work) / "daemon.log", "w")
        proc = subprocess.Popen([str(binary)], env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            wait(sock, proc); db = NonoDB(str(sock), cache_ttl=0)
            for name in ("docs", "foreign", "edges", "archive"):
                db.exec({"op": "create_collection", "coll": name, "sharded": {"shards": 3}})
            db.collection("docs").insert_many([
                {"_id": f"d{i:02}", "n": i, "fk": i % 4} for i in range(20)
            ])
            db.collection("foreign").insert_many([
                {"_id": f"f{i:02}", "fk": i, "label": f"L{i}"} for i in range(4)
            ])
            db.collection("edges").insert_many([
                {"_id": f"e{i:02}", "from": i % 10, "to": (i + 1) % 10} for i in range(10)
            ])
            db.collection("archive").insert_many([
                {"_id": f"a{i:02}", "n": i} for i in range(5)
            ])
            # Restart so foreign collections are opened only through the query
            # read path, not through the create/insert writer cache.
            db.close()
            proc.send_signal(signal.SIGTERM)
            try: proc.wait(10)
            except subprocess.TimeoutExpired: proc.kill()
            proc = subprocess.Popen([str(binary)], env=env, stdout=log, stderr=subprocess.STDOUT)
            wait(sock, proc)
            db = NonoDB(str(sock), cache_ttl=0)
            ops = {
                "lookup_equality": lambda: db.collection("docs").aggregate([
                    {"$match": {"_id": "d00"}},
                    {"$lookup": {"from": "foreign", "localField": "fk", "foreignField": "fk", "as": "joined"}}]),
                "union_append": lambda: db.collection("docs").aggregate([
                    {"$match": {"_id": "d00"}}, {"$unionWith": "archive"}]),
                "graph_lookup": lambda: db.collection("docs").aggregate([
                    {"$match": {"_id": "d00"}},
                    {"$graphLookup": {"from": "edges", "startWith": "$n", "connectFromField": "to",
                                      "connectToField": "from", "as": "path", "maxDepth": 2}}]),
                "explain_aggregate": lambda: db.exec({"op": "explain", "coll": "docs", "pipeline": [
                    {"$match": {"_id": "d00"}},
                    {"$lookup": {"from": "foreign", "localField": "fk", "foreignField": "fk", "as": "joined"}}]}),
                "explain_sql": lambda: db.exec({"op": "explain_sql", "query":
                    "SELECT _id, n FROM docs WHERE n < 5 ORDER BY n LIMIT 2"}),
                "sql_select": lambda: db.sql("SELECT _id, n FROM docs WHERE n < 5 ORDER BY n LIMIT 2"),
            }
            results = {}
            for name, fn in ops.items():
                started = time.perf_counter()
                try:
                    value = fn()
                    results[name] = {"ok": True, "ms": round((time.perf_counter()-started)*1000, 3),
                                     "result": value}
                except Exception as error:
                    results[name] = {"ok": False, "ms": round((time.perf_counter()-started)*1000, 3),
                                     "error": str(error)}
            # Cursor and a second client with the resume token.
            started = time.perf_counter()
            try:
                first = db.exec({"op": "cursor_find", "coll": "docs", "filter": {}, "batch_size": 7})
                token = first.get("resume_token")
                resumed = False
                if token:
                    two = NonoDB(str(sock), cache_ttl=0)
                    page = two.exec({"op": "get_more", "cursor_id": 0, "resume_token": token,
                                     "batch_size": 7})
                    resumed = bool(page.get("docs"))
                results["cursor_reconnect"] = {"ok": bool(token) and resumed,
                                               "ms": round((time.perf_counter()-started)*1000, 3),
                                               "resume_token": bool(token), "resumed": resumed}
            except Exception as error:
                results["cursor_reconnect"] = {"ok": False,
                                               "ms": round((time.perf_counter()-started)*1000, 3),
                                               "error": str(error)}
            return {"binary": str(binary.relative_to(ROOT)),
                    "sha256": os.popen(f"sha256sum {binary}").read().split()[0],
                    "results": results}
        finally:
            try: proc.send_signal(signal.SIGTERM); proc.wait(10)
            except Exception: proc.kill()
            log.close()


def main():
    before = run(BEFORE); after = run(AFTER)
    artifact = {"artifact": str(OUT.relative_to(ROOT)), "before": before, "after": after,
                "git_head": os.popen("git rev-parse --short HEAD").read().strip(),
                "note": "before is the approved Goal-1 daemon c6a184c; after is the Goal-2 daemon"}
    OUT.write_text(json.dumps(artifact, indent=1) + "\n")
    for side in (before, after):
        print(side["binary"], side["sha256"])
        for name, value in side["results"].items():
            print(" ", name, "ok" if value["ok"] else "error", value.get("error", "")[:120])


if __name__ == "__main__":
    main()
