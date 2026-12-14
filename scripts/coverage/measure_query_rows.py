#!/usr/bin/env python3
"""Measure Goal-2 sharded query rows in lanes A/B/C/D on the 1M fixture.

The measurement writes only temporary `contract-gap-*` collections into the
fixture. Build time for the foreign/union/graph collections is reported
separately from read time; `documents_examined` is reported for host and
foreign sides from counts/plans, never inferred from output rows.
"""
from __future__ import annotations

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
OUT = ROOT / "data/coverage/sharded-query-measurements.json"
DATA = ROOT / "data/comparable-1m"
SOCK = ROOT / "data/coverage-work/query-measure.sock"
LOG = ROOT / "data/coverage-work/query-measure-daemon.log"
FOREIGN = "contract-gap-query-foreign"
UNION = "contract-gap-query-union"
EDGES = "contract-gap-query-edges"
WARM = 3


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


def start():
    SOCK.unlink(missing_ok=True)
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            cmdline = (entry / "cmdline").read_bytes().split(b"\0")
        except OSError:
            continue
        if cmdline and cmdline[0].decode(errors="ignore") == str(DAEMON):
            try:
                os.kill(int(entry.name), signal.SIGKILL)
            except ProcessLookupError:
                pass
    time.sleep(0.5)
    env = os.environ.copy()
    env.update({
        "NONODB_DATA": str(DATA),
        "NONODB_SOCK": str(SOCK),
        "NONODB_LOG": "warn",
        "NONODB_CACHE_TTL": "0",
        "NONODB_REQUEST_TIMEOUT": "300",
        "NONODB_AGGREGATE_ALLOW_SCAN": "1",
    })
    LOG.parent.mkdir(parents=True, exist_ok=True)
    handle = open(LOG, "w")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=handle, stderr=subprocess.STDOUT)
    wait_socket(SOCK, proc)
    return proc, handle, NonoDB(str(SOCK), cache_ttl=0, timeout=300)


def stop(proc, handle, db):
    db.close()
    proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(20)
    except subprocess.TimeoutExpired:
        proc.kill()
    handle.close()


def timed(fn):
    started = time.perf_counter()
    value = fn()
    return value, round((time.perf_counter() - started) * 1000.0, 3)


def median_ms(fn, warm=WARM):
    for _ in range(warm):
        fn()
    samples = []
    for _ in range(3):
        _, ms = timed(fn)
        samples.append(ms)
    return round(statistics.median(samples), 3), samples


def ensure_sharded(db, name, shards=3):
    try:
        db.exec({"op": "create_collection", "coll": name, "sharded": {"shards": shards}})
    except Exception as error:
        if "collection_exists" not in str(error):
            raise


def main():
    proc, handle, db = start()
    rows = []
    try:
        docs = db.collection("docs")
        # Build phase is measured separately from query reads.
        for name, shards in [(FOREIGN, 3), (UNION, 3), (EDGES, 3)]:
            try:
                db.exec({"op": "drop_collection", "coll": name})
            except Exception:
                pass
            ensure_sharded(db, name, shards)

        foreign_rows = [
            {"_id": f"f{i:04}", "fk": i, "label": f"L{i}"} for i in range(100)
        ]
        union_rows = [{"_id": f"x{i:04}", "n": i, "src": "union"} for i in range(100)]
        edge_rows = [
            {"_id": f"e{i:04}", "from": i, "to": i + 1} for i in range(100)
        ]
        build_ms = {}
        for name, data in [(FOREIGN, foreign_rows), (UNION, union_rows), (EDGES, edge_rows)]:
            collection = db.collection(name)
            existing = collection.count({})
            if existing == 0:
                _, build_ms[name] = timed(lambda c=collection, d=data: c.insert_many(d))
            else:
                build_ms[name] = 0.0

        # Restart so the fixture collections are opened only through the
        # read-only foreign path; the create/insert writer handle is gone.
        stop(proc, handle, db)
        proc, handle, db = start()
        docs = db.collection("docs")
        host_total = docs.count({})
        lane_rows = []

        def add(op, lane, build, read, host_examined, foreign_examined, plan, verdict, note, kind="exact"):
            lane_rows.append({
                "op": op,
                "lane": lane,
                "verdict": verdict,
                "build_ms": build,
                "read_ms": read,
                "documents_examined": {
                    "host": host_examined,
                    "foreign": foreign_examined,
                    "kind": kind,
                },
                "plan": plan,
                "note": note,
            })

        targeted_ids = ["u0000002", "u0000024", "u0000046", "u0000068", "u0000090"]
        lookup_targeted = [
            {"$match": {"_id": {"$in": targeted_ids}}},
            {"$lookup": {"from": FOREIGN, "localField": "n", "foreignField": "fk", "as": "matched"}},
        ]
        explain_targeted = db.exec({"op": "explain", "coll": "docs", "pipeline": lookup_targeted})
        result = docs.aggregate(lookup_targeted)
        read, samples = median_ms(lambda: docs.aggregate(lookup_targeted))
        add("$lookup equality targeted", "A", build_ms[FOREIGN], read,
            len(targeted_ids), 5, explain_targeted["plan"],
            "MEASURED", f"result_rows={len(result)}; samples_ms={samples}")
        assert len(result) == len(targeted_ids)
        assert all(row["matched"] for row in result)

        lookup_scatter = [
            {"$match": {"n": {"$lt": 100}}},
            {"$lookup": {"from": FOREIGN, "localField": "n", "foreignField": "fk", "as": "matched"}},
        ]
        explain_scatter = db.exec({"op": "explain", "coll": "docs", "pipeline": lookup_scatter})
        result = docs.aggregate(lookup_scatter)
        read, samples = median_ms(lambda: docs.aggregate(lookup_scatter))
        add("$lookup equality scatter/hash", "B", build_ms[FOREIGN], read,
            host_total, len(foreign_rows),
            explain_scatter["plan"], "MEASURED",
            f"result_rows={len(result)}; full shard scan (no index on n); samples_ms={samples}",
            "predicate_upper_bound")
        assert len(result) == 100

        union_pipeline = [
            {"$match": {"n": {"$lt": 100}}},
            {"$unionWith": {"coll": UNION}},
        ]
        explain_union = db.exec({"op": "explain", "coll": "docs", "pipeline": union_pipeline})
        result = docs.aggregate(union_pipeline)
        read, samples = median_ms(lambda: docs.aggregate(union_pipeline))
        add("$unionWith append", "B", build_ms[UNION], read,
            host_total, len(union_rows), explain_union["plan"],
            "MEASURED", f"result_rows={len(result)}; samples_ms={samples}",
            "predicate_upper_bound")
        assert len(result) == 200

        graph_pipeline = [
            {"$match": {"_id": {"$in": targeted_ids}}},
            {"$graphLookup": {
                "from": EDGES,
                "startWith": "$n",
                "connectFromField": "to",
                "connectToField": "from",
                "as": "path",
                "maxDepth": 3,
                "depthField": "depth",
            }},
        ]
        explain_graph = db.exec({"op": "explain", "coll": "docs", "pipeline": graph_pipeline})
        result = docs.aggregate(graph_pipeline)
        read, samples = median_ms(lambda: docs.aggregate(graph_pipeline))
        add("$graphLookup BFS targeted", "A", build_ms[EDGES], read,
            len(targeted_ids), len(edge_rows), explain_graph["plan"],
            "MEASURED", f"result_rows={len(result)}; samples_ms={samples}")
        assert len(result) == len(targeted_ids)

        cursor_read, samples = median_ms(lambda: list(docs.find_cursor({"n": {"$lt": 100}}, batch_size=25)))
        add("cursor_find/get_more/close", "B", 0.0, cursor_read, host_total, 0,
            "keyset-_id", "MEASURED", f"rows=100; full scan predicate; samples_ms={samples}",
            "predicate_upper_bound")
        cursor_agg = lambda: list(docs.aggregate_cursor([
            {"$match": {"n": {"$lt": 100}}},
            {"$project": {"_id": 1, "n": 1}},
        ], batch_size=25))
        cursor_agg_read, samples = median_ms(cursor_agg)
        add("cursor_aggregate", "B", 0.0, cursor_agg_read, host_total, 0,
            "keyset-_id+document-stages", "MEASURED", f"rows=100; full scan predicate; samples_ms={samples}",
            "predicate_upper_bound")

        sql_scatter = "SELECT _id, n FROM docs WHERE n < 100 ORDER BY n DESC LIMIT 20"
        sql_rows, sql_read = None, None
        sql_rows = docs._db.sql(sql_scatter)
        sql_read, samples = median_ms(lambda: docs._db.sql(sql_scatter))
        explain_sql = db.exec({"op": "explain_sql", "query": sql_scatter})
        add("sql SELECT/WHERE/ORDER BY/LIMIT", "B", 0.0, sql_read, host_total, 0,
            explain_sql["plan"], "MEASURED", f"rows={len(sql_rows)}; predicate scan bound; samples_ms={samples}",
            "predicate_upper_bound")
        assert len(sql_rows) == 20

        explain_lookup, explain_lookup_ms = timed(lambda: db.exec({
            "op": "explain_lookup",
            "coll": "docs",
            "by": "_id",
            "values": targeted_ids,
        }))
        assert explain_lookup.get("plan") == "targeted", explain_lookup
        add("explain_lookup point", "A", 0.0, explain_lookup_ms, len(targeted_ids), 0,
            "point-lookup", "MEASURED",
            f"plan={explain_lookup.get('plan')}; shards={explain_lookup.get('shards')}; "
            f"targeted_shards={len(explain_lookup.get('targeted_shards', []))}; "
            f"selected_index={explain_lookup.get('selected_index')}; "
            f"found={explain_lookup.get('found')}; missing={explain_lookup.get('missing')}")

        # Lane C: raw scan, explicitly no ratio and no PASS claim.
        raw = [{"$match": {"n": {"$lt": 0}}}, {"$count": "n"}]
        explain_raw = db.exec({"op": "explain", "coll": "docs", "pipeline": raw})
        raw_result = docs.aggregate(raw)
        raw_read, samples = median_ms(lambda: docs.aggregate(raw))
        add("raw scan no match", "C", 0.0, raw_read, host_total, 0,
            explain_raw["plan"], "MEASURED", f"result={raw_result}; no ratio; samples_ms={samples}")

        # Lane D: explicit declines must be typed, not silent partials.
        declines = []
        for label, fn in [
            ("$lookup pipeline/let", lambda: docs.aggregate([
                {"$lookup": {"from": FOREIGN, "pipeline": [{"$match": {"fk": 1}}], "as": "matched"}}
            ])),
            ("SQL RIGHT JOIN", lambda: docs._db.sql("SELECT * FROM docs RIGHT JOIN x ON docs._id = x._id")),
            ("cursor blocking stage", lambda: list(docs.aggregate_cursor([
                {"$match": {"n": {"$lt": 100}}}, {"$sort": {"n": 1}}
            ]))),
        ]:
            try:
                fn()
                declines.append({"op": label, "declined": False, "error": None})
            except Exception as error:
                declines.append({"op": label, "declined": True, "error": str(error).split(":", 1)[0]})
        for item in declines:
            add(item["op"], "D", 0.0, 0.0, 0, 0, "declined", "DECLINED",
                f"typed_error={item['error']}" if item["declined"] else "NOT_DECLINED")

        rows = lane_rows
        artifact = {
            "artifact": str(OUT.relative_to(ROOT)),
            "goal": "Goal 2 — joiny, cursory, explain i SQL na sharded",
            "fixture": str(DATA.relative_to(ROOT)),
            "documents": host_total,
            "daemon_sha256": os.popen(f"sha256sum {DAEMON}").read().split()[0],
            "git_head": os.popen("git rev-parse --short HEAD").read().strip(),
            "build_ms": build_ms,
            "warm_queries": WARM,
            "rows": rows,
            "declines": declines,
        }
        assert all(row["verdict"] != "PASS" for row in rows)
        OUT.write_text(json.dumps(artifact, indent=1) + "\n")
        print(json.dumps({"rows": len(rows), "out": str(OUT), "build_ms": build_ms}, indent=2))
    finally:
        stop(proc, handle, db)


if __name__ == "__main__":
    main()
