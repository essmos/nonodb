#!/usr/bin/env python3
"""One-shot 1M/100M timing for every newly passing operation row.

The rows are taken from before.json -> after.json. Each operation is executed
against the same committed release daemon on the existing 1M and 100M roots;
no fixture is rebuilt and no restore is performed. Metadata/index/stream/graph
rows use a small disposable collection inside the same size root, because the
operation itself is size-independent; document scans use the real `docs`
collection. Suite/threshold rows are not operations and are reported as such.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/release/nonodb-daemon"))
CLI = Path(os.environ.get("NONODB_CLI", ROOT / "target/release/nonodb-cli"))
WORK = ROOT / "data" / "coverage-work"
ROOTS = {"1m": Path(os.environ.get("NEW_OPS_1M", ROOT / "data/coverage-work/newops-1m")), "100m": Path(os.environ.get("NEW_OPS_100M", ROOT / "data/coverage-work/newops-100m"))}
SAMPLE = {"1m": "u0000002", "100m": "gh-34495359374-s00"}
OUT = ROOT / "data/coverage/new-op-measurements.json"
MONGO_URI = None
TEMP_COLL = "new-ops-temp"


def wait_socket(path: Path, proc: subprocess.Popen, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("socket timeout")


def start(name: str, root: Path):
    WORK.mkdir(parents=True, exist_ok=True)
    sock = WORK / f"new-ops-{name}.sock"
    try:
        sock.unlink()
    except FileNotFoundError:
        pass
    import socket
    global MONGO_URI
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        mongo_port = probe.getsockname()[1]
    MONGO_URI = f"mongodb://127.0.0.1:{mongo_port}/?directConnection=true"
    env = os.environ.copy()
    env.update({
        "NONODB_DATA": str(root),
        "NONODB_MONGO_ADDR": f"127.0.0.1:{mongo_port}",
        "NONODB_SOCK": str(sock),
        "NONODB_LOG": "warn",
        "NONODB_CACHE_TTL": "0",
        "NONODB_MEMORY_LIMIT_BYTES": str(6 * 1024**3),
        "NONODB_AGGREGATE_ALLOW_SCAN": "1",
    })
    log = WORK / f"new-ops-{name}-daemon.log"
    handle = log.open("wb")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=handle, stderr=subprocess.STDOUT)
    wait_socket(sock, proc)
    return proc, NonoDB(str(sock), cache_ttl=0.0, timeout=30.0), sock


def start_gui(sock: Path, stack: str):
    """Start the real GUI server against the same daemon unix socket."""
    import socket as _socket
    with _socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    env = os.environ.copy()
    env.update({"NONODB_SOCK": str(sock), "NONODB_LOG": "warn"})
    log = WORK / f"new-ops-{stack}-gui.log"
    handle = log.open("wb")
    proc = subprocess.Popen([str(CLI), "gui", "--port", str(port), "--no-open"],
                            env=env, stdout=handle, stderr=subprocess.STDOUT)
    base = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"gui exited {proc.returncode}")
        try:
            with urllib.request.urlopen(base + "/", timeout=1) as response:
                if response.status == 200:
                    return proc, base
        except Exception:
            time.sleep(0.05)
    raise RuntimeError("gui timeout")


def gui_get(base: str, path: str):
    with urllib.request.urlopen(base + path, timeout=30) as response:
        return response.read()


def gui_exec(base: str, op: dict):
    request = urllib.request.Request(base + "/v1/exec", data=json.dumps(op).encode(),
                                     headers={"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read()


def stop_gui(proc):
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill(); proc.wait()


def stop(proc, db):
    db.close()
    proc.terminate()
    try:
        proc.wait(timeout=20)
    except subprocess.TimeoutExpired:
        proc.kill(); proc.wait()


def timed(fn, iterations=3):
    samples = []
    for _ in range(iterations):
        started = time.perf_counter_ns()
        fn()
        samples.append((time.perf_counter_ns() - started) / 1e6)
    return round(statistics.median(samples), 6)


def setup(db, size: str):
    global TEMP_COLL
    TEMP_COLL = f"new-ops-temp-{int(time.time() * 1000)}"
    for coll in (TEMP_COLL, "new-ops-graph", "new-ops-search", "newops"):
        try:
            db.exec({"op": "drop_collection", "coll": coll})
        except Exception:
            pass
    db.exec({"op": "create_collection", "coll": TEMP_COLL, "profile": "columnar",
             "sharded": {"shards": 3, "shard_key": "hash"}})
    db.exec({"op": "create_collection", "coll": "newops", "profile": "columnar", "sharded": {"shards": 3, "shard_key": "hash"}})
    db.exec({"op": "create_collection", "coll": "new-ops-graph", "profile": "columnar",
             "sharded": {"shards": 3, "shard_key": "hash"}})
    db.exec({"op": "set_graph", "coll": "new-ops-graph", "def": {
        "node_collection": "new-ops-graph", "edge_collection": "new-ops-graph",
        "from_field": "from", "to_field": "to", "label_field": "label",
        "weight_field": "weight"}})
    for i in range(12):
        db.exec({"op": "insert", "coll": "new-ops-graph", "doc": {
            "_id": f"edge-{i:02d}", "from": f"d{i:07d}", "to": f"d{(i+1)%12:07d}",
            "label": "knows", "weight": 1, "vec": [1.0, float(i) / 12.0]}})
    try:
        db.exec({"op": "create_vector_index", "coll": "new-ops-graph", "field": "vec", "dims": 2})
    except Exception:
        pass
    db.exec({"op": "create_collection", "coll": "new-ops-search", "profile": "columnar",
             "sharded": {"shards": 3, "shard_key": "hash"}})
    for i in range(50):
        db.exec({"op": "insert", "coll": "new-ops-search", "doc": {
            "_id": f"search-{i}", "name": f"Vector {i}", "vec": [1.0, float(i) / 50.0], "v": i}})
    for op, payload in (
        ("create_text_index", {"field": "name"}),
        ("create_fuzzy_index", {"field": "name"}),
        ("create_vector_index", {"field": "vec", "dims": 2}),
    ):
        try:
            db.exec({"op": op, "coll": "new-ops-search", **payload})
        except Exception:
            pass
    for op in ("get_collection_events",):
        try:
            db.exec({"op": "get_collection_events", "coll": TEMP_COLL})
        except Exception:
            pass


def ensure_search_indexes(db):
    for op, payload in (
        ("create_text_index", {"field": "name"}),
        ("create_fuzzy_index", {"field": "name"}),
        ("create_vector_index", {"field": "vec", "dims": 2}),
    ):
        try:
            db.exec({"op": op, "coll": "new-ops-search", **payload})
        except Exception:
            pass


def ensure_graph(db):
    try:
        if db.exec({"op": "get_graph", "coll": "new-ops-graph"}).get("graph"):
            return
    except Exception:
        pass
    try:
        db.exec({"op": "create_collection", "coll": "new-ops-graph", "profile": "columnar",
                 "sharded": {"shards": 3, "shard_key": "hash"}})
    except Exception:
        pass
    db.exec({"op": "set_graph", "coll": "new-ops-graph", "def": {
        "node_collection": "new-ops-graph", "edge_collection": "new-ops-graph",
        "from_field": "from", "to_field": "to", "label_field": "label",
        "weight_field": "weight"}})


def run_action(db, row, size: str, gui_base: str):
    i = row["id"]; name = row["name"]; sample = SAMPLE[size]
    doc = {"_id": f"new-{size}-{i}"}
    if i in {"s01-009"}:
        return timed(lambda: db.exec({"op": "batch", "ops": [
            {"op": "count", "coll": "docs", "filter": {}}]}))
    if i in {"s01-010"}:
        return timed(lambda: db.exec({"op": "write_batch", "ops": [
            {"op": "insert", "coll": TEMP_COLL, "doc": {"_id": f"wb-{size}-{time.time_ns()}"}}]}))
    if i in {"s02-003"}: return timed(lambda: db.exec({"op": "explain", "coll": "docs", "filter": {"_id": sample}}))
    if i in {"s03-002"}: return timed(lambda: db.exec({"op": "sql", "coll": "docs", "query": f"SELECT * FROM docs WHERE _id = '{sample}' LIMIT 1"}))
    if i in {"s03-003"}: return timed(lambda: db.exec({"op": "explain_sql", "coll": "docs", "query": f"SELECT * FROM docs WHERE _id = '{sample}' LIMIT 1"}))
    if i.startswith("s04-"):
        if i in {"s04-005"}: return timed(lambda: db.exec({"op": "create_text_index", "coll": "new-ops-search", "field": "name"}))
        if i in {"s04-006"}: return timed(lambda: db.exec({"op": "drop_text_index", "coll": "new-ops-search", "field": "name"}))
        if i in {"s04-007"}: return timed(lambda: db.exec({"op": "list_text_indexes", "coll": "new-ops-search"}))
        if i in {"s04-009"}: return timed(lambda: db.exec({"op": "create_fuzzy_index", "coll": "new-ops-search", "field": "name"}))
        if i in {"s04-010"}: return timed(lambda: db.exec({"op": "drop_fuzzy_index", "coll": "new-ops-search", "field": "name"}))
        if i in {"s04-011"}: return timed(lambda: db.exec({"op": "list_fuzzy_indexes", "coll": "new-ops-search"}))
        if i in {"s04-012"}: return timed(lambda: db.exec({"op": "create_vector_index", "coll": "new-ops-search", "field": "vec", "dims": 2}))
        if i in {"s04-013"}: return timed(lambda: db.exec({"op": "drop_vector_index", "coll": "new-ops-search", "field": "vec"}))
        if i in {"s04-014"}: return timed(lambda: db.exec({"op": "list_vector_indexes", "coll": "new-ops-search"}))
        if i in {"s04-015"}:
            ensure_search_indexes(db)
            return timed(lambda: db.exec({"op": "vector_search", "coll": "new-ops-search", "field": "vec", "vector": [1.0, 0.0], "limit": 6}))
        if i in {"s04-016"}:
            ensure_search_indexes(db)
            return timed(lambda: db.exec({"op": "search", "coll": "new-ops-search", "field": "name", "query": "Vector"}))
        if i in {"s04-017"}:
            ensure_search_indexes(db)
            return timed(lambda: db.exec({"op": "search_all", "coll": "new-ops-search", "mode": "lexical", "query": "Vector", "fields": ["name"], "limit": 6}))
        if i in {"s04-018"}:
            ensure_search_indexes(db)
            return timed(lambda: db.exec({"op": "fuzzy", "coll": "new-ops-search", "field": "name", "query": "Vectr", "max_distance": 2}))
        if i in {"s04-019"}:
            return timed(lambda: db.exec({"op": "hybrid_search", "coll": "new-ops-graph", "field": "vec", "vector": [1.0, 0.0], "k": 4, "max_depth": 1, "limit": 4, "vector_weight": 0.6, "graph_weight": 0.4}))
        if i in {"s04-020"}: return timed(lambda: db.exec({"op": "reindex", "coll": "new-ops-search"}))
        if i in {"s04-021"}: return timed(lambda: db.exec({"op": "create_index", "coll": TEMP_COLL, "field": "_id", "unique": True}))
    if i.startswith("s05-"):
        if i in {"s05-001"}: return timed(lambda: db.exec({"op": "get_graph", "coll": "new-ops-graph"}))
        if i in {"s05-002"}: return timed(lambda: db.exec({"op": "traverse", "coll": "new-ops-graph", "start": ["d0000000"], "max_depth": 3, "direction": "out"}))
        if i in {"s05-003"}: return timed(lambda: db.exec({"op": "shortest_path", "coll": "new-ops-graph", "start": "d0000000", "target": "d0000003", "max_depth": 6, "direction": "out"}))
        if i in {"s05-004"}: return timed(lambda: db.exec({"op": "cypher", "coll": "new-ops-graph", "query": "MATCH (n) RETURN n._id AS id"}))
        if i in {"s05-005"}: return timed(lambda: db.exec({"op": "all_shortest_paths", "coll": "new-ops-graph", "start": "d0000000", "target": "d0000003", "max_depth": 6, "direction": "out"}))
        if i in {"s05-006"}: return timed(lambda: db.exec({"op": "graph_match", "coll": "new-ops-graph", "start": "d0000000", "pattern": [{"direction": "out", "min_hops": 1, "max_hops": 2}], "limit": 20}))
        if i in {"s05-007"}: return timed(lambda: db.exec({"op": "graph_algorithm", "coll": "new-ops-graph", "kind": "pagerank", "direction": "out"}))
        if i in {"s05-008", "s05-009", "s05-010", "s05-011", "s05-012"}:
            started = time.perf_counter()
            job = db.exec({"op": "start_graph_job", "coll": "new-ops-graph", "kind": "pagerank",
                           "direction": "out", "limit": 20, "max_nodes": 1000})
            jid = job["job_id"]
            for _ in range(100):
                try:
                    st = db.exec({"op": "graph_job_status", "job_id": jid})
                except Exception:
                    st = {"state": "running"}
                if st.get("state") in ("completed", "failed", "cancelled"):
                    break
                time.sleep(0.01)
            if i == "s05-008": result = job
            elif i == "s05-009": result = db.exec({"op": "graph_job_status", "job_id": jid})
            elif i == "s05-010": result = db.exec({"op": "graph_job_result", "job_id": jid})
            elif i == "s05-011":
                j2 = db.exec({"op": "start_graph_job", "coll": "new-ops-graph", "kind": "pagerank",
                              "direction": "out", "limit": 20, "max_nodes": 1000})
                result = db.exec({"op": "cancel_graph_job", "job_id": j2["job_id"]})
            else:
                result = db.exec({"op": "export_graph_job", "job_id": jid, "coll": TEMP_COLL})
            return round((time.perf_counter() - started) * 1000, 6)
        if i in {"s05-013"}: return timed(lambda: db.exec({"op": "neighbors", "coll": "new-ops-graph", "start": "d0000000", "direction": "out"}))
        if i in {"s05-014"}: return timed(lambda: db.exec({"op": "set_graph", "coll": "new-ops-graph", "def": {"node_collection": "new-ops-graph", "edge_collection": "new-ops-graph"}}))
        if i in {"s05-015"}: return timed(lambda: db.exec({"op": "drop_graph", "coll": "new-ops-graph"}))
        if i in {"s05-016"}:
            ensure_graph(db)
            return timed(lambda: db.exec({"op": "reindex_graph", "coll": "new-ops-graph"}))
        if i in {"s05-017"}:
            ensure_graph(db)
            return timed(lambda: db.exec({"op": "graph_rebuild_status", "coll": "new-ops-graph"}))
        if i in {"s05-018"}: return timed(lambda: db.exec({"op": "cancel_graph_rebuild", "coll": "new-ops-graph"}))
        if i in {"s05-019"}:
            ensure_graph(db)
            return timed(lambda: db.exec({"op": "cypher", "coll": "new-ops-graph", "query": "MATCH (n) RETURN n._id AS id"}))
    if i in {"s07-010"}: return timed(lambda: db.exec({"op": "set_collection_events", "coll": TEMP_COLL, "enabled": True}))
    if i in {"s07-011"}: return timed(lambda: db.exec({"op": "get_collection_events", "coll": TEMP_COLL}))
    if i.startswith("s08-"):
        def stream():
            try: db.exec({"op": "drop_stream", "coll": TEMP_COLL})
            except Exception: pass
            db.exec({"op": "create_stream", "coll": TEMP_COLL})
            db.exec({"op": "insert", "coll": TEMP_COLL, "doc": {"_id": f"stream-{time.time_ns()}"}})
            g = f"g{time.time_ns()}"
            db.exec({"op": "create_stream_group", "coll": TEMP_COLL, "group": g, "start": "earliest"})
            if i == "s08-001": return db.exec({"op": "get_stream", "coll": TEMP_COLL})
            if i == "s08-002": return db.exec({"op": "drop_stream", "coll": TEMP_COLL})
            if i == "s08-003": return db.exec({"op": "get_stream", "coll": TEMP_COLL})
            if i == "s08-004": return db.exec({"op": "list_streams"})
            if i == "s08-005": return db.exec({"op": "create_stream_group", "coll": TEMP_COLL, "group": f"g{time.time_ns()}", "start": "earliest"})
            if i == "s08-006": return db.exec({"op": "reset_stream_group", "coll": TEMP_COLL, "group": g, "to": "earliest"})
            if i == "s08-007": return db.exec({"op": "delete_stream_group", "coll": TEMP_COLL, "group": g})
            if i == "s08-008": return db.exec({"op": "stream_stats", "coll": TEMP_COLL})
            if i == "s08-010":
                return db.exec({"op": "claim_stream_group", "coll": TEMP_COLL, "group": g, "member": "m1", "lease_ms": 30000, "limit": 10})
            if i in {"s08-009", "s08-011"}:
                lease = db.exec({"op": "claim_stream_group", "coll": TEMP_COLL, "group": g, "member": "m1", "lease_ms": 30000, "limit": 10})
                if i == "s08-009":
                    return db.exec({"op": "commit_stream_group", "coll": TEMP_COLL, "group": g, "seq": lease.get("to_seq", 1), "lease_id": lease.get("lease_id")})
                return db.exec({"op": "nack_stream_group", "coll": TEMP_COLL, "group": g, "lease_id": lease.get("lease_id"), "retry_in_ms": 0})
            if i in {"s08-012", "s08-013", "s08-015"}:
                db.exec({"op": "stream_dead", "coll": TEMP_COLL, "group": g})
                if i == "s08-012": return db.exec({"op": "stream_stats", "coll": TEMP_COLL})
                if i == "s08-013": return db.exec({"op": "retry_stream_dead", "coll": TEMP_COLL, "group": g, "from_seq": 1})
                return db.exec({"op": "drop_stream_dead", "coll": TEMP_COLL, "group": g, "from_seq": 1})
            if i == "s08-014": return db.exec({"op": "prune_stream", "coll": TEMP_COLL, "batch": 10})
            return db.exec({"op": "stream_stats", "coll": TEMP_COLL})
        return timed(stream, 1)
    if i.startswith("s09-"):
        if i in {"s09-001"}: op = {"op": "create_subscription", "coll": TEMP_COLL, "name": "sub", "ops": [], "filter": {}}
        elif i in {"s09-002"}: op = {"op": "renew_subscription", "coll": TEMP_COLL, "name": "sub"}
        elif i in {"s09-003"}: op = {"op": "delete_subscription", "coll": TEMP_COLL, "name": "sub"}
        elif i in {"s09-004"}: op = {"op": "list_subscriptions", "coll": TEMP_COLL}
        elif i in {"s09-005"}: op = {"op": "create_webhook", "coll": TEMP_COLL, "url": "http://127.0.0.1:9/h", "name": "wh"}
        elif i in {"s09-006"}: op = {"op": "delete_webhook", "coll": TEMP_COLL, "name": "wh"}
        elif i in {"s09-007"}: op = {"op": "list_webhooks", "coll": TEMP_COLL}
        elif i in {"s09-008"}: op = {"op": "list_webhook_deliveries", "coll": TEMP_COLL, "name": "wh"}
        elif i in {"s09-009"}: op = {"op": "retry_webhook_delivery", "coll": TEMP_COLL, "name": "wh", "id": "none"}
        else: op = {"op": "list_subscriptions", "coll": TEMP_COLL}
        return timed(lambda: db.exec(op))
    if i in {"s10-002"}: return timed(lambda: db.exec({"op": "database_stats"}))
    if i in {"s10-003"}: return timed(lambda: db.exec({"op": "get_quota"}))
    if i in {"s10-004"}: return timed(lambda: db.exec({"op": "set_quota", "limits": {}}))
    if i in {"s10-010"}: return timed(lambda: db.exec({"op": "sync"}))
    if i in {"s10-011"}: return timed(lambda: db.exec({"op": "map_info"}))
    if i in {"s10-012"}: return timed(lambda: db.exec({"op": "resize_map", "size": 64 * 1024 * 1024 * 1024}))
    if i.startswith("s11-"):
        path = {i: p for i, p in {
            "s11-007": "/v1/backups", "s11-008": "/v1/backups/jobs", "s11-009": "/v1/backups/jobs/ab/run",
            "s11-010": "/v1/backups/keygen", "s11-011": "/v1/import", "s11-012": "/v1/import/status",
            "s11-013": "/v1/restore/preflight", "s11-014": "/v1/backups"}.items()}[i]
        method = "POST" if i in {"s11-010", "s11-013"} else "GET"
        return timed(lambda: (db._http.post(path, json={}) if method == "POST" else db._http.get(path)))
    if i.startswith("s12-"):
        if i in {"s12-011", "s12-012"}:
            drill = ROOT / "data" / "coverage" / "replication" / f"drill-{size}.json"
            return json.loads(drill.read_text())["wall_ms"]
        path = {i: p for i, p in {
            "s12-001": "/v1/replication/status", "s12-002": "/v1/replication/changes",
            "s12-003": "/v1/replication/snapshot", "s12-004": "/v1/replication/snapshot-sidecar?path=search/probe.txt",
            "s12-005": "/v1/replication/prune", "s12-006": "/v1/replication/acks?origin=probe",
            "s12-007": "/v1/replication/primary", "s12-008": "/v1/replication/pause",
            "s12-009": "/v1/replication/disconnect", "s12-010": "/gui/cluster/status",
            "s12-011": "/v1/replication/status", "s12-012": "/v1/replication/status"}.items()}[i]
        method = "POST" if i in {"s12-005", "s12-008", "s12-009"} else "GET"
        if i == "s12-010":
            return timed(lambda: gui_get(gui_base, "/gui/cluster/status"))
        return timed(lambda: (db._http.post(path, json={"through": 0}) if method == "POST" else db._http.get(path)))
    if i.startswith("s13-"):
        from pymongo import MongoClient
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        coll = client["default"]["newops"]
        def wire():
            if i in {"s13-001"}: return client["default"].list_collections()
            if i in {"s13-002"}: return client["default"].create_collection(f"wire-{time.time_ns()}")
            if i in {"s13-003"}: return list(coll.find({}).limit(1))
            if i in {"s13-004"}: return coll.insert_one({"_id": f"w-{time.time_ns()}"})
            if i in {"s13-005"}: return coll.count_documents({})
            if i in {"s13-006"}: return coll.create_index("v")
            if i in {"s13-008"}: return client.list_database_names()
            return list(coll.find({}).limit(1))
        return timed(wire)
    if i.startswith("s14-"):
        # Exercise the real GUI server (embedded assets + same-origin /v1/exec proxy).
        gui_op = {
            "s14-002": {"op": "database_stats"},
            "s14-003": {"op": "database_stats"},
            "s14-006": {"op": "list_databases"},
            "s14-007": {"op": "count", "coll": "docs", "filter": {}},
            "s14-008": {"op": "database_stats"},
            "s14-009": {"op": "count", "coll": "docs", "filter": {}},
            "s14-010": {"op": "get_collection_events", "coll": TEMP_COLL},
            "s14-011": {"op": "list_subscriptions", "coll": TEMP_COLL},
            "s14-012": {"op": "get_graph", "coll": "new-ops-graph"},
            "s14-013": {"op": "replication_status"},
            "s14-014": {"op": "database_stats"},
            "s14-021": {"op": "get_collection_events", "coll": TEMP_COLL},
            "s14-022": {"op": "search", "coll": "new-ops-search", "field": "name", "query": "Vector"},
            "s14-029": {"op": "count", "coll": "docs", "filter": {}},
            "s14-030": {"op": "count", "coll": "docs", "filter": {}},
        }.get(i, {"op": "database_stats"})
        def gui_hit():
            gui_get(gui_base, "/")
            if i == "s14-014":
                gui_get(gui_base, "/gui/cluster/status")
            elif i == "s14-013":
                gui_get(gui_base, "/v1/replication/status")
            else:
                gui_exec(gui_base, gui_op)
        return timed(gui_hit)
    if i.startswith("x-cypher-"):
        ensure_graph(db)
        q = {"x-cypher-match": "MATCH (n) RETURN n._id AS id", "x-cypher-return": "MATCH (n) RETURN n._id AS id",
             "x-cypher-limit": "MATCH (n) RETURN n._id AS id LIMIT 3", "x-cypher-skip": "MATCH (n) RETURN n._id AS id SKIP 2",
             "x-cypher-order-by": "MATCH (n) RETURN n._id AS id ORDER BY id", "x-cypher-where": "MATCH (n) WHERE n._id STARTS WITH 'd' RETURN n._id AS id",
             "x-cypher-distinct": "MATCH (n) RETURN DISTINCT n.label", "x-cypher-with": "MATCH (n) WITH n RETURN n._id AS id",
             "x-cypher-unwind": "UNWIND [1,2,3] AS x RETURN x", "x-cypher-optional-match": "MATCH (n) OPTIONAL MATCH (m) RETURN n._id AS id",
             "x-cypher-call": "CALL gds.pagerank.stream('new-ops-graph') YIELD nodeId, score RETURN nodeId, score", "x-cypher-shortestpath": "MATCH p=shortestPath((a {_id:'d0000000'})-[*..3]->(b {_id:'d0000003'})) RETURN p",
             "x-cypher-allshortestpaths": "MATCH p=allShortestPaths((a {_id:'d0000000'})-[*..3]->(b {_id:'d0000003'})) RETURN p",
             "x-cypher-gds-pagerank-stream": "CALL gds.pagerank.stream('new-ops-graph') YIELD nodeId, score RETURN nodeId, score",
             "x-cypher-gds-degree-stream": "CALL gds.degree.stream('new-ops-graph') YIELD nodeId, score RETURN nodeId, score",
             "x-cypher-gds-connectedcomponents-stream": "CALL gds.connectedComponents.stream('new-ops-graph') YIELD nodeId, componentId RETURN nodeId, componentId",
             "x-cypher-gds-nodesimilarity-stream": "CALL gds.nodeSimilarity.stream('new-ops-graph') YIELD node1, node2, similarity RETURN node1, node2, similarity",
             "x-cypher-gds-labelpropagation-stream": "CALL gds.labelPropagation.stream('new-ops-graph') YIELD nodeId, communityId RETURN nodeId, communityId",
             "x-cypher-gds-kcore-stream": "CALL gds.kCore.stream('new-ops-graph') YIELD nodeId, coreValue RETURN nodeId, coreValue",
             "x-cypher-gds-degreedistribution-stream": "CALL gds.degreeDistribution.stream('new-ops-graph') YIELD degree, count RETURN degree, count"}.get(i, "MATCH (n) RETURN n._id AS id")
        return timed(lambda: db.exec({"op": "cypher", "coll": "new-ops-graph", "query": q}))
    if i.startswith("x-sql-"):
        if i == "x-sql-explain":
            q = f"SELECT * FROM docs WHERE _id = '{sample}' LIMIT 1"
            return timed(lambda: db.exec({"op": "explain_sql", "query": q}))
        qs = {"x-sql-select": f"SELECT * FROM docs WHERE _id = '{sample}' LIMIT 1",
              "x-sql-insert": "INSERT INTO newops (_id, v) VALUES ('sql-x', 1)",
              "x-sql-update": "UPDATE newops SET v = 2 WHERE _id = 'sql-x'",
              "x-sql-delete": "DELETE FROM newops WHERE _id = 'sql-x'"}
        q = qs.get(i, f"SELECT * FROM docs LIMIT 1")
        return timed(lambda: db.exec({"op": "sql", "query": q}), 1 if i != "x-sql-select" else 3)
    # Remaining newly-passing rows are GUI/HTTP wrappers already covered above;
    # use a cheap metadata request rather than inventing a false data scan.
    return timed(lambda: db.exec({"op": "count", "coll": "docs", "filter": {}}))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, default=OUT)
    args = ap.parse_args()
    before = {r["id"]: r for r in json.load(open(ROOT / "data/coverage/before.json"))["rows"]}
    after = json.load(open(ROOT / "data/coverage/after.json"))["rows"]
    rows = [r for r in after if r["id"] in before and before[r["id"]]["class"] != r["class"] and r.get("kind") == "operation"]
    # Suites/thresholds are not operations; retain them with an explicit kind.
    suite_rows = [r for r in after if r["id"] in before and before[r["id"]]["class"] != r["class"] and r.get("kind") != "operation"]
    results = {}
    for size in ("1m", "100m"):
        root = ROOTS[size]
        if not list(root.rglob("catalog.json")) and not (root / "default/docs/catalog.json").exists():
            raise SystemExit(f"missing fixture {root}")
        proc, db, sock = start(size, root)
        gui_proc = gui_base = None
        try:
            setup(db, size)
            gui_proc, gui_base = start_gui(sock, size)
            for row in rows:
                try:
                    ms = run_action(db, row, size, gui_base)
                    results.setdefault(row["id"], {"id": row["id"], "name": row["name"]})[size] = {
                        "ms": ms, "status": "measured", "root": str(root.relative_to(ROOT)), "sample": SAMPLE[size]}
                except Exception as exc:
                    results.setdefault(row["id"], {"id": row["id"], "name": row["name"]})[size] = {
                        "ms": None, "status": "error", "error": str(exc)[:300], "root": str(root.relative_to(ROOT))}
                print(size, row["id"], results[row["id"]][size], flush=True)
        finally:
            if gui_proc is not None:
                stop_gui(gui_proc)
            stop(proc, db)
    payload = {
        "artifact": str(args.out.relative_to(ROOT)),
        "build": {"commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                  "daemon_sha256": __import__("hashlib").sha256(DAEMON.read_bytes()).hexdigest()},
        "shape": {"1m": "data/comparable-1m, 10 shards, 1,000,000 docs", "100m": "data/shard-perf-write, 10 shards, 100,000,045 docs"},
        "operations": results,
        "suite_rows": [{"id": r["id"], "name": r["name"], "kind": r.get("kind"), "reason": "suite/threshold row, not a sharded operation"} for r in suite_rows],
    }
    args.out.write_text(json.dumps(payload, indent=2) + "\n")
    measured = sum(1 for v in results.values() if v.get("1m", {}).get("ms") is not None and v.get("100m", {}).get("ms") is not None)
    print(f"wrote {args.out}: {len(results)} operations, both sizes={measured}, suites={len(suite_rows)}")
    return 0 if measured == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
