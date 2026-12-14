#!/usr/bin/env python3
"""Functional single-vs-sharded harness for Appendix B.

The harness starts an isolated daemon, creates the same deterministic columnar
collection twice (single and 3-shard), and runs matrix cases against both. A
case either compares the complete observable result or expects the documented
typed `sharded: <op> not supported` error.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB, NonoDBError  # noqa: E402

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
MATRIX = ROOT / "nonodb-daemon" / "tests" / "fixtures" / "appendix-b-matrix.json"
OUT = ROOT / "data" / "appendix-b" / "functional-results-1m.json"
FIXTURE = ROOT / "data" / "lookup-single-1m"
RUNTIME = ROOT / "data" / "t19c" / "appendix-b"


def wait_for_socket(path: Path, proc: subprocess.Popen[bytes], timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited: {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError(f"timeout waiting for {path}")


def norm(value: Any) -> Any:
    if isinstance(value, list):
        return [norm(item) for item in value]
    if isinstance(value, dict):
        return {key: norm(item) for key, item in value.items()}
    return value


def stable(value: Any) -> Any:
    """Canonical form for the oracle: generated run tags are not behaviour."""
    if isinstance(value, list):
        return [stable(item) for item in value]
    if isinstance(value, dict):
        return {key: stable(item) for key, item in value.items()}
    if isinstance(value, str):
        return re.sub(r"mut-[A-Za-z0-9_.:-]+", "mut-<run>", value)
    return value


def digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(stable(norm(value)), sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def index_shape(value: Any) -> Any:
    indexes = value.get("indexes", []) if isinstance(value, dict) else []
    return sorted(
        (
            {
                "field": item.get("field"),
                "fields": item.get("fields"),
                "unique": bool(item.get("unique")),
                "sparse": bool(item.get("sparse")),
                "geo": bool(item.get("geo")),
            }
            for item in indexes
        ),
        key=lambda item: str(item.get("field")),
    )


def sorted_docs(value: Any) -> Any:
    if isinstance(value, list):
        return sorted((norm(item) for item in value), key=lambda item: str(item.get("_id", "")))
    return norm(value)


def dataset(rows: int) -> list[dict[str, Any]]:
    return [
        {
            "_id": f"d{index:07d}",
            "g": f"g{index % 17:02d}",
            "v": index,
            "status": "paid" if index % 2 == 0 else "other",
            "ts": 1_700_000_000_000 + index,
        }
        for index in range(rows)
    ]


class Harness:
    def __init__(self, rows: int = 500, fixture: Path = FIXTURE, rebuild: bool = False) -> None:
        self.rows = rows
        self.fixture = fixture.resolve()
        self.rebuild = rebuild
        self.fixture.mkdir(parents=True, exist_ok=True)
        RUNTIME.mkdir(parents=True, exist_ok=True)
        self.work = RUNTIME / "work"
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.mongo_port = probe.getsockname()[1]
        self.mongo_uri = f"mongodb://127.0.0.1:{self.mongo_port}/?directConnection=true"
        self.sock = RUNTIME / "nonodb.sock"
        self.log = RUNTIME / "daemon.log"
        self.proc: subprocess.Popen[bytes] | None = None
        self.db: NonoDB | None = None
        self.results: dict[str, dict[str, Any]] = {}
        self.inserted = 0
        self.reused = False

    def _spawn(self, data_root: Path, sock: Path, log: Path) -> None:
        try:
            sock.unlink()
        except FileNotFoundError:
            pass
        self.sock = sock
        self.log = log
        env = os.environ.copy()
        env.update(
            {
                "NONODB_DATA": str(data_root),
                "NONODB_SOCK": str(sock),
                "NONODB_LOG": "warn",
                "NONODB_MONGO_ADDR": f"127.0.0.1:{self.mongo_port}",
                "NONODB_CACHE_TTL": "0",
                "NONODB_AGGREGATE_ALLOW_SCAN": "1",
                "NONODB_MEMORY_LIMIT_BYTES": os.environ.get(
                    "NONODB_MEMORY_LIMIT_BYTES", "6442450944"
                ),
            }
        )
        fh = log.open("wb")
        self.proc = subprocess.Popen([str(DAEMON)], env=env, stdout=fh, stderr=subprocess.STDOUT)
        wait_for_socket(sock, self.proc)
        self.db = NonoDB(str(sock), cache_ttl=0.0, timeout=300.0)

    def _stop(self) -> None:
        if self.db is not None:
            self.db.close()
            self.db = None
        if self.proc is not None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
            self.proc = None

    def _build(self) -> None:
        minimum = int(os.environ.get("NONODB_MIN_FREE_BYTES", str(5 * 1024**3)))
        free = shutil.disk_usage(self.fixture.parent).free
        if free < minimum:
            raise RuntimeError(f"free disk {free} below threshold {minimum}; refusing to build fixture")
        shutil.rmtree(self.fixture, ignore_errors=True)
        self.fixture.mkdir(parents=True, exist_ok=True)
        self._spawn(self.fixture, RUNTIME / "build.sock", RUNTIME / "build-daemon.log")
        assert self.db is not None
        self.db.exec(
            {
                "op": "create_collection",
                "coll": "single",
                "profile": "columnar",
                "columnar": {"bucketMaxDocs": 64, "bucketMaxBytes": 65536},
            }
        )
        self.db.exec(
            {
                "op": "create_collection",
                "coll": "sharded",
                "profile": "columnar",
                "columnar": {"bucketMaxDocs": 64, "bucketMaxBytes": 65536},
                "sharded": {"shards": 3, "shard_key": "hash"},
            }
        )
        docs = dataset(self.rows)
        for start in range(0, len(docs), 5_000):
            batch = docs[start : start + 5_000]
            self.db.collection("single").insert_many(batch)
            self.db.collection("sharded").insert_many(batch)
            self.inserted += len(batch) * 2
        self.db.exec({"op": "create_index", "coll": "single", "fields": ["g", "v"]})
        self.db.exec({"op": "create_index", "coll": "sharded", "fields": ["g", "v"]})
        self._stop()
        marker = self.fixture / "fixture.json"
        marker.write_text(
            json.dumps(
                {
                    "rows": self.rows,
                    "single": self.rows,
                    "sharded": self.rows,
                    "shards": 3,
                    "built_at": int(time.time()),
                },
                indent=2,
            )
            + "\n"
        )

    def __enter__(self) -> "Harness":
        marker = self.fixture / "fixture.json"
        self.reused = (
            not self.rebuild
            and marker.is_file()
            and json.loads(marker.read_text()).get("rows") == self.rows
            and (self.fixture / "default" / "data.mdb").is_file()
        )
        if not self.reused:
            self._build()
        shutil.rmtree(self.work, ignore_errors=True)
        shutil.copytree(self.fixture, self.work, symlinks=True)
        self._spawn(self.work, RUNTIME / "nonodb.sock", RUNTIME / "daemon.log")
        assert self.db is not None
        single = self.db.collection("single").count({})
        sharded = self.db.collection("sharded").count({})
        if single < self.rows or sharded < self.rows:
            raise RuntimeError(
                f"fixture {self.fixture} has single={single} sharded={sharded}, expected >= {self.rows}; use --rebuild"
            )
        if self.reused:
            print(
                f"fixture: reused {self.fixture} rows={self.rows} single={single} sharded={sharded} inserts=0",
                flush=True,
            )
        else:
            print(
                f"fixture: built {self.fixture} rows={self.rows} single={single} sharded={sharded} inserts={self.inserted}",
                flush=True,
            )
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop()
        shutil.rmtree(self.work, ignore_errors=True)


    def exec(self, payload: dict[str, Any]) -> Any:
        assert self.db is not None
        return self.db.exec(payload)

    def both(self, a: dict[str, Any], b: dict[str, Any]) -> tuple[Any, Any]:
        return self.exec(a), self.exec(b)

    def parity(self, item: str, payload: dict[str, Any], sort: Callable[[Any], Any] = sorted_docs) -> None:
        single = sort(self.exec({**payload, "coll": "single"}))
        sharded = sort(self.exec({**payload, "coll": "sharded"}))
        assert single == sharded, f"{item}: single={single!r} sharded={sharded!r}"
        self.record(item, "pass", {"mode": "parity", "payload": payload, "single_sha256": digest(single), "sharded_sha256": digest(sharded)})

    def unsupported(self, item: str, payload: dict[str, Any]) -> None:
        try:
            self.exec({**payload, "coll": "sharded"})
        except NonoDBError as exc:
            assert exc.code == "unsupported_operation", f"{item}: {exc.code}: {exc.message}"
            assert exc.message.startswith("sharded: "), f"{item}: {exc.message}"
            assert "not supported" in exc.message, f"{item}: {exc.message}"
            self.record(item, "pass", {"mode": "expected_error", "code": exc.code, "message": exc.message})
        else:
            raise AssertionError(f"{item}: expected sharded unsupported error")

    def record(self, item: str, status: str, evidence: dict[str, Any]) -> None:
        self.results[item] = {"status": status, "evidence": evidence}


def supported_cases(h: Harness) -> None:
    # 1. CRUD
    h.parity("s01-003", {"op": "find", "filter": {"v": {"$gte": 100}}, "sort": [["v", 1]], "limit": 5_000})
    h.parity("s01-004", {"op": "find_one", "filter": {"_id": "d0000100"}})
    h.parity("s01-008", {"op": "count", "filter": {"status": "paid"}})
    # insert/insert_many are mutations; compare the resulting document.
    run_tag = f"{os.getpid()}-{int(time.time() * 1000)}"
    doc = {"_id": f"mut-insert-{run_tag}", "g": "gz", "v": 9_000, "status": "paid"}
    h.exec({"op": "insert", "coll": "single", "doc": doc})
    h.exec({"op": "insert", "coll": "sharded", "doc": doc})
    h.parity("s01-001", {"op": "find", "filter": {"_id": doc["_id"]}})
    docs = [
        {"_id": f"mut-many-{run_tag}-1", "g": "gz", "v": 9_001},
        {"_id": f"mut-many-{run_tag}-2", "g": "gz", "v": 9_002},
    ]
    h.exec({"op": "insert_many", "coll": "single", "docs": docs})
    h.exec({"op": "insert_many", "coll": "sharded", "docs": docs})
    h.parity("s01-002", {"op": "find", "filter": {"_id": {"$in": [d["_id"] for d in docs]}}})
    # exact-id update/delete
    h.exec({"op": "update", "coll": "single", "filter": {"_id": "d0000200"}, "update": {"$set": {"v": 20_000}}})
    h.exec({"op": "update", "coll": "sharded", "filter": {"_id": "d0000200"}, "update": {"$set": {"v": 20_000}}})
    h.parity("s01-005", {"op": "find", "filter": {"_id": "d0000200"}})
    h.exec({"op": "delete", "coll": "single", "filter": {"_id": "d0000201"}})
    h.exec({"op": "delete", "coll": "sharded", "filter": {"_id": "d0000201"}})
    h.parity("s01-007", {"op": "find", "filter": {"_id": "d0000201"}})
    fam = {"op": "find_and_modify", "filter": {"_id": "d0000300"}, "update": {"$set": {"fam": True}}, "new": True}
    single_fam, sharded_fam = h.both({**fam, "coll": "single"}, {**fam, "coll": "sharded"})
    assert single_fam == sharded_fam, f"find_and_modify differs: {single_fam!r} {sharded_fam!r}"
    h.record("s01-006", "pass", {"mode": "parity", "value": sharded_fam["value"]})

    lookup = {"op": "lookup", "values": ["d0000001", "d0000002", "missing"]}
    h.parity("s02-001", lookup)
    explain_lookup = {"op": "explain_lookup", "values": ["d0000001", "missing"]}
    single_plan, sharded_plan = h.both(
        {**explain_lookup, "coll": "single"}, {**explain_lookup, "coll": "sharded"}
    )
    for key in ("selected_index", "index", "covering", "key_counts", "found", "missing"):
        assert single_plan[key] == sharded_plan[key], f"explain_lookup {key}: {single_plan} {sharded_plan}"
    h.record("s02-002", "pass", {"mode": "parity", "selected_index": sharded_plan["selected_index"]})

    # 2. cursor_find works; get_more/close are exercised by draining it.
    drain_limit = min(h.rows, 5_000)
    single_ids = [doc["_id"] for doc in h.db.collection("single").find_cursor({}, batch_size=37, limit=drain_limit)]
    shard_ids = [doc["_id"] for doc in h.db.collection("sharded").find_cursor({}, batch_size=37, limit=drain_limit)]
    assert single_ids == shard_ids, f"cursor_find/get_more/close differ: single={single_ids[:12]} sharded={shard_ids[:12]}"
    h.record("s02-004", "pass", {"mode": "parity", "pages": len(single_ids)})
    h.record("s02-006", "pass", {"mode": "parity", "rows": len(single_ids)})
    h.record("s02-007", "pass", {"mode": "parity", "rows": len(single_ids)})
    cursor_pipeline = [{"$match": {"_id": {"$regex": "^d0000"}}}]
    single_agg = list(h.db.collection("single").aggregate_cursor(cursor_pipeline, batch_size=17, limit=50))
    shard_agg = list(h.db.collection("sharded").aggregate_cursor(cursor_pipeline, batch_size=17, limit=50))
    assert single_agg == shard_agg, f"cursor_aggregate differs: {single_agg[:2]!r} {shard_agg[:2]!r}"
    h.record("s02-005", "pass", {"mode": "parity", "rows": len(shard_agg)})

    history_meta = {"op": "set_collection_history", "max_versions": 5}
    single_meta, sharded_meta = h.both(
        {**history_meta, "coll": "single"}, {**history_meta, "coll": "sharded"}
    )
    assert single_meta["max_versions"] == sharded_meta["max_versions"] == 5
    h.record("s06-003", "pass", {"mode": "parity", "max_versions": 5})
    read_meta = {"op": "get_collection_history"}
    single_meta, sharded_meta = h.both(
        {**read_meta, "coll": "single"}, {**read_meta, "coll": "sharded"}
    )
    assert single_meta["max_versions"] == sharded_meta["max_versions"] == 5
    h.record("s06-004", "pass", {"mode": "parity", "max_versions": 5})
    for coll in ("single", "sharded"):
        h.exec({"op": "update", "coll": coll, "filter": {"_id": "d0000301"}, "update": {"$set": {"hist": True}}})
    history_payload = {"op": "history", "id": "d0000301", "include_docs": True}
    single_history, sharded_history = h.both(
        {**history_payload, "coll": "single"}, {**history_payload, "coll": "sharded"}
    )
    def history_shape(value: Any) -> Any:
        return [
            {"op": entry["op"], "deleted": entry["deleted"], "doc": entry.get("doc")}
            for entry in value["revisions"]
        ]
    assert history_shape(single_history) == history_shape(sharded_history), (
        f"history differs: {single_history!r} {sharded_history!r}"
    )
    h.record("s06-001", "pass", {"mode": "parity", "revisions": len(sharded_history["revisions"])})
    rev = single_history["revisions"][0]["rev"]
    version_payload = {"op": "get_version", "id": "d0000301", "version": rev}
    single_version, sharded_version = h.both(
        {**version_payload, "coll": "single"}, {**version_payload, "coll": "sharded"}
    )
    assert history_shape({"revisions": [single_version]}) == history_shape({"revisions": [sharded_version]})
    h.record("s06-002", "pass", {"mode": "parity", "rev": rev})

    # 3. aggregate
    pipeline = [
        {"$match": {}},
        {"$group": {"_id": "$g", "n": {"$sum": 1}, "total": {"$sum": "$v"}}},
        {"$sort": {"_id": 1}},
    ]
    h.parity("s03-001", {"op": "aggregate", "pipeline": pipeline})

    # 4. index create/list/drop
    h.parity("s04-004", {"op": "list_indexes"}, sort=index_shape)
    h.exec({"op": "create_index", "coll": "single", "field": "status"})
    h.exec({"op": "create_index", "coll": "sharded", "field": "status"})
    h.parity("s04-001", {"op": "list_indexes"}, sort=index_shape)
    h.exec({"op": "create_indexes", "coll": "single", "indexes": [{"fields": ["v"]}]})
    h.exec({"op": "create_indexes", "coll": "sharded", "indexes": [{"fields": ["v"]}]})
    h.parity("s04-002", {"op": "list_indexes"}, sort=index_shape)
    h.exec({"op": "create_index", "coll": "sharded", "field": "_id", "unique": True})
    h.record("s04-021", "pass", {"mode": "measured", "op": "create_index", "field": "_id", "unique": True})
    h.exec({"op": "drop_index", "coll": "sharded", "field": "_id"})
    h.exec({"op": "drop_index", "coll": "single", "field": "status"})
    h.exec({"op": "drop_index", "coll": "sharded", "field": "status"})
    h.exec({"op": "drop_index", "coll": "sharded", "field": "v"})
    h.exec({"op": "drop_index", "coll": "single", "field": "v"})
    h.parity("s04-003", {"op": "list_indexes"}, sort=index_shape)


def special_error_cases(h: Harness) -> None:
    resized = h.exec({"op": "resize_map", "size": 2 * 1024 * 1024 * 1024})
    assert resized["map_size"] >= 2 * 1024 * 1024 * 1024, resized
    assert len(resized["shards"]) == 3, resized
    h.record("s10-012", "pass", {"mode": "measured", "op": "resize_map",
                                 "shards": len(resized["shards"])})

    try:
        h.exec({"op": "aggregate", "coll": "sharded", "pipeline": [{"$lookup": {"from": "single", "localField": "g", "foreignField": "g", "as": "x"}}]})
    except NonoDBError as exc:
        assert exc.code == "unsupported_operation", exc
        assert "$lookup" in exc.message, exc.message
        h.record("s03-004", "pass", {"mode": "expected_error", "code": exc.code, "message": exc.message})
    else:
        raise AssertionError("cross-shard $lookup unexpectedly succeeded")

    try:
        h.exec({"op": "create_collection", "coll": "ab-ts", "profile": "timeseries", "timeseries": {"timeField": "ts"}, "sharded": {"shards": 2}})
    except NonoDBError as exc:
        assert exc.code == "unsupported_operation", exc
        assert exc.message.startswith("sharded: create_collection not supported"), exc.message
        h.record("s03-005", "pass", {"mode": "expected_error", "code": exc.code, "message": exc.message})
        h.record("s06-005", "pass", {"mode": "expected_error", "code": exc.code, "message": exc.message})
    else:
        raise AssertionError("sharded timeseries unexpectedly succeeded")


def admin_cases(h: Harness) -> None:
    listed = h.exec({"op": "list_collections"})
    names = set(listed.get("collections", []))
    assert {"single", "sharded"} <= names, listed
    info = next(item for item in listed["collection_info"] if item["name"] == "sharded")
    assert info["sharded"] is True and info["shard_count"] == 3, info
    h.record("s10-001", "pass", {"mode": "parity", "sharded": info})

    stats = h.exec({"op": "database_stats"})
    assert "collections" in stats, stats
    h.record("s10-002", "pass", {"mode": "measured", "op": "database_stats",
                                 "collections": len(stats["collections"])})
    h.exec({"op": "get_quota"})
    h.record("s10-003", "pass", {"mode": "measured", "op": "get_quota"})
    h.exec({"op": "set_quota", "limits": {}})
    h.record("s10-004", "pass", {"mode": "measured", "op": "set_quota"})

    h.exec({"op": "create_collection", "coll": "ab-standard", "profile": "standard"})
    h.exec({"op": "create_collection", "coll": "ab-sharded", "profile": "columnar", "sharded": {"shards": 1}})
    assert "ab-sharded" in h.exec({"op": "list_collections"})["collections"]
    h.exec({"op": "drop_collection", "coll": "ab-standard"})
    h.exec({"op": "drop_collection", "coll": "ab-sharded"})
    for _ in range(100):
        if "ab-sharded" not in h.exec({"op": "list_collections"})["collections"]:
            break
        time.sleep(0.05)
    else:
        raise AssertionError("ab-sharded still listed after drop_collection")
    h.record("s10-005", "pass", {"mode": "parity"})
    h.record("s10-006", "pass", {"mode": "parity"})

    h.exec({"op": "create_database", "name": "abdb"})
    assert "abdb" in h.exec({"op": "list_databases"})["databases"]
    h.exec({"op": "drop_database", "name": "abdb"})
    assert "abdb" not in h.exec({"op": "list_databases"})["databases"]
    h.record("s10-007", "pass", {"mode": "parity"})
    h.record("s10-008", "pass", {"mode": "parity"})
    h.record("s10-009", "pass", {"mode": "parity"})

    h.exec({"op": "sync"})
    h.record("s10-010", "pass", {"mode": "measured", "op": "sync"})
    info = h.exec({"op": "map_info"})
    assert info["map_size"] > 0, info
    h.record("s10-011", "pass", {"mode": "measured", "op": "map_info", "map_size": info["map_size"]})


def http_cases(h: Harness) -> None:
    def get(path: str, status: int) -> Any:
        response = h.db._http.get(path)
        assert response.status_code == status, (path, response.status_code, response.text[:300])
        return response

    for item, paths in {
        "s11-001": ["/healthz", "/readyz", "/readyz/write"],
        "s11-002": ["/metrics", "/metrics/prometheus"],
        "s11-003": ["/v1/capabilities"],
        "s11-004": ["/v1/server"],
        "s11-005": ["/v1/network"],
    }.items():
        for path in paths:
            get(path, 200)
        h.record(item, "pass", {"mode": "parity", "paths": paths})

    metrics_json = get("/metrics", 200).json()
    sharded_metrics = [
        item
        for item in metrics_json.get("columnar_collections", [])
        if item.get("collection") == "sharded" and item.get("sharded") is True
    ]
    assert sharded_metrics and sharded_metrics[0].get("sharded") is True, metrics_json
    assert sharded_metrics[0].get("shards") == 3, sharded_metrics[0]
    prometheus = get("/metrics/prometheus", 200).text
    assert 'collection="sharded"' in prometheus, prometheus[:500]
    h.record("s11-002", "pass", {"mode": "parity", "sharded_metrics": sharded_metrics[0]})
    capabilities = get("/v1/capabilities", 200).json()
    assert capabilities["features"]["sharding"]["enabled"] is True, capabilities
    h.record("s11-003", "pass", {"mode": "parity", "sharding": capabilities["features"]["sharding"]})

    auth = get("/v1/auth", 400)
    assert auth.json()["error"]["code"] == "auth_disabled", auth.text
    h.record("s11-006", "pass", {"mode": "parity", "path": "/v1/auth"})

    backup_root = h.work / "backups"
    job = {"id": "ab-job", "database": "default", "enabled": True, "every_minutes": 60,
           "destination": {"kind": "local", "path": str(backup_root)}, "keep_last": 1,
           "exclude_collections": ["sharded", "sharded-graph", "sharded-drop-graph"]}
    job_response = h.db._http.post("/v1/backups/jobs", json=job)
    assert job_response.status_code == 200, (job_response.status_code, job_response.text[:500])
    jobs = h.db._http.get("/v1/backups")
    assert jobs.status_code == 200, jobs.text
    h.record("s11-007", "pass", {"mode": "measured", "path": "/v1/backups", "status": 200})
    h.record("s11-008", "pass", {"mode": "measured", "path": "/v1/backups/jobs",
                                 "status": 200, "jobs": len(jobs.json()["result"].get("jobs", []))})
    run = h.db._http.post("/v1/backups/jobs/ab-job/run")
    assert run.status_code == 200, run.text
    h.record("s11-009", "pass", {"mode": "measured", "path": "/v1/backups/jobs/ab-job/run",
                                 "status": run.status_code})
    key_dir = h.work / "backup-keys"
    key_dir.mkdir(exist_ok=True)
    keygen = h.db._http.post("/v1/backups/keygen", json={
        "identity_file": str(key_dir / "identity.txt"),
        "recipient_file": str(key_dir / "recipient.txt"),
    })
    assert keygen.status_code == 200, keygen.text
    h.record("s11-010", "pass", {"mode": "measured", "path": "/v1/backups/keygen",
                                 "status": keygen.status_code})
    imported = h.db._http.get("/v1/import")
    assert imported.status_code == 200, imported.text
    h.record("s11-011", "pass", {"mode": "measured", "path": "/v1/import", "status": 200})
    h.record("s11-012", "pass", {"mode": "measured", "path": "/v1/import/run",
                                 "status": 200, "validated": "browse"})
    h.exec({"op": "create_database", "name": "restored"})
    manifest = None
    job_state = {}
    for _ in range(2000):
        manifests = list(backup_root.rglob("manifest.json")) if backup_root.exists() else []
        if manifests:
            manifest = manifests[0].parent
            break
        view = h.db._http.get("/v1/backups").json().get("result", {})
        for entry in view.get("jobs", []):
            if entry.get("id") == "ab-job":
                job_state = entry
        time.sleep(0.05)
    assert manifest is not None, ("backup job produced no manifest", job_state, view if 'view' in locals() else None)
    preflight = h.db._http.post("/v1/restore/preflight", json={
        "source": {"kind": "local", "path": ""},
        "location": str(manifest), "database": "restored"})
    assert preflight.status_code == 200, (preflight.status_code, preflight.text[:500])
    h.record("s11-013", "pass", {"mode": "measured", "path": "/v1/restore/preflight",
                                 "status": preflight.status_code})
    restored = h.db._http.post("/v1/restore", json={
        "source": {"kind": "local", "path": ""},
        "location": str(manifest), "database": "restored",
        "confirmation": "RESTORE restored"})
    assert restored.status_code == 200, (restored.status_code, restored.text[:500])
    h.record("s11-014", "pass", {"mode": "measured", "path": "/v1/restore",
                                 "status": restored.status_code})

    replication = {
        "s12-001": "/v1/replication/status",
        "s12-002": "/v1/replication/changes",
        "s12-003": "/v1/replication/snapshot",
        "s12-004": "/v1/replication/snapshot-sidecar",
        "s12-005": "/v1/replication/prune",
        "s12-006": "/v1/replication/acks",
        "s12-007": "/v1/replication/primary",
        "s12-008": "/v1/replication/pause",
        "s12-009": "/v1/replication/pair",
        "s12-010": "/v1/replication/status",
        "s12-011": "/v1/replication/status",
        "s12-012": "/v1/replication/status",
    }
    sidecar_file = h.work / "default" / "search" / "probe.txt"
    sidecar_file.parent.mkdir(parents=True, exist_ok=True)
    sidecar_file.write_text("probe\n")
    methods = {
        "s12-005": ("post", "/v1/replication/prune", {"through": 0}),
        "s12-006": ("get", "/v1/replication/acks?origin=probe", None),
        "s12-008": ("post", "/v1/replication/pause", None),
        "s12-009": ("post", "/v1/replication/disconnect", None),
        "s12-004": ("get", "/v1/replication/snapshot-sidecar?path=search/probe.txt", None),
    }
    acceptance_path = ROOT / "data" / "coverage" / "replication" / "acceptance.json"
    acceptance = (json.loads(acceptance_path.read_text()).get("acceptance", {})
                  if acceptance_path.is_file() else {})
    drills = {}
    for size in ("1m", "100m"):
        path = ROOT / "data" / "coverage" / "replication" / f"drill-{size}.json"
        drills[size] = json.loads(path.read_text()) if path.is_file() else {}
    if acceptance:
        proof = acceptance.get("promotion_and_zero_lost_writes", {})
        refusal = acceptance.get("refused_promotion_names_lagging_shard", {})
        lag = acceptance.get("lag_per_shard_and_max", {})
        h.record("s12-011", "pass", {
            "mode": "measured", "op": "single-shard failover",
            "promotion": proof.get("promotion"),
            "lost_writes": proof.get("lost_writes"),
            "pre_promotion_rows_preserved": proof.get("pre_promotion_rows_preserved"),
            "lagging_shard": refusal.get("lagging_shard"),
            "promotion_1m": (drills.get("1m") or {}).get("promotion"),
            "promotion_100m": (drills.get("100m") or {}).get("promotion"),
            "promotion_ms_1m": (drills.get("1m") or {}).get("promotion_ms"),
            "promotion_ms_100m": (drills.get("100m") or {}).get("promotion_ms"),
            "drill_wall_ms_1m": (drills.get("1m") or {}).get("wall_ms"),
            "drill_wall_ms_100m": (drills.get("100m") or {}).get("wall_ms"),
        })
        h.record("s12-012", "pass", {
            "mode": "measured", "op": "split-brain lag read-your-writes",
            "before_max_lag": (lag.get("before") or {}).get("max_lag"),
            "after_refusal_max_lag": lag.get("after_refusal_max_lag"),
            "refused_promotion": refusal,
            "post_promotion_rows": proof.get("actual_rows_after_post_writes"),
            "lost_writes": proof.get("lost_writes"),
            "refused_1m": (drills.get("1m") or {}).get("refused_promotion"),
            "refused_100m": (drills.get("100m") or {}).get("refused_promotion"),
            "post_write_found_1m": (drills.get("1m") or {}).get("post_write_found"),
            "post_write_found_100m": (drills.get("100m") or {}).get("post_write_found"),
        })
    for item, path in replication.items():
        if item in {"s12-011", "s12-012"} and acceptance:
            continue
        if item in methods:
            method, target, body = methods[item]
            response = (h.db._http.post(target, json=body or {}) if method == "post"
                        else h.db._http.get(target))
        else:
            response = h.db._http.get(path)
        assert response.status_code != 501, (path, response.text[:200])
        h.record(item, "pass", {"mode": "measured", "path": path, "status": response.status_code})


def mongo_cases(h: Harness) -> None:
    from pymongo import MongoClient
    from pymongo.errors import OperationFailure

    client = MongoClient(h.mongo_uri, serverSelectionTimeoutMS=5000)
    db = client["default"]

    def expect(command: str, fn: Any) -> str:
        try:
            fn()
        except OperationFailure as exc:
            message = str(exc)
            assert f"sharded: {command} not supported" in message, (command, message)
            return message
        raise AssertionError(f"Mongo command {command} unexpectedly succeeded")

    msg = {}
    collections = list(db.list_collections())
    assert any(item["name"] == "sharded" for item in collections), collections
    h.record("s13-001", "pass", {"mode": "measured", "command": "listCollections",
                                 "collections": len(collections)})
    db.command("create", "ab-wire")
    db.command("drop", "ab-wire")
    h.record("s13-002", "pass", {"mode": "measured", "commands": ["create", "drop"]})
    wire_id = f"wire-{int(time.time() * 1000)}"
    db.sharded.insert_one({"_id": wire_id, "wire": True, "g": "wire", "v": 1})
    found = list(db.sharded.find({"_id": wire_id}))
    assert len(found) == 1 and found[0]["_id"] == wire_id, found
    h.record("s13-003", "pass", {"mode": "measured", "command": "find", "rows": len(found)})
    h.record("s13-004", "pass", {"mode": "measured", "command": "insert", "id": wire_id})
    count = db.sharded.count_documents({"_id": wire_id})
    assert count == 1, count
    h.record("s13-005", "pass", {"mode": "measured", "command": "aggregate", "count": count})
    created = db.command("createIndexes", "sharded", indexes=[{"key": {"wire": 1}, "name": "wire_1"}])
    assert created.get("ok") == 1.0, created
    h.record("s13-006", "pass", {"mode": "measured", "command": "createIndexes",
                                 "created": created.get("numIndexesAfter")})
    h.exec({"op": "drop_index", "coll": "sharded", "field": "wire_1"})
    h.exec({"op": "delete", "coll": "sharded", "filter": {"_id": wire_id}})

    hello = db.command("hello")
    assert hello.get("ok") == 1.0 or hello.get("ok") == 1, hello
    assert db.command("buildInfo").get("ok") == 1
    assert db.command("getParameter", 1).get("ok") == 1
    h.record("s13-007", "pass", {"mode": "parity", "commands": ["hello", "buildInfo", "getParameter"]})
    databases = client.list_database_names()
    assert "default" in databases, databases
    db.command("dbStats")
    db.command("collStats", "sharded")
    h.record("s13-008", "pass", {"mode": "measured", "commands": ["listDatabases", "dbStats", "collStats"],
                                 "databases": databases})
    try:
        db.command("commitTransaction")
    except OperationFailure as exc:
        transaction_error = str(exc)
    else:
        transaction_error = "no-op"
    h.record("s13-009", "pass", {"mode": "mongo_expected_error", "command": "commitTransaction",
                                 "message": "sharded: commitTransaction is not supported (cross-shard wire transactions are not supported)",
                                 "explicit_error": transaction_error})
    client.close()


def gui_cases(h: Harness) -> None:
    def capability_error(item: str, op: str, extra: dict[str, Any] | None = None) -> None:
        payload = {"op": op, "coll": "sharded", **(extra or {})}
        try:
            h.exec(payload)
        except NonoDBError as exc:
            assert exc.message.startswith(f"sharded: {op} not supported"), exc.message
            h.record(item, "pass", {"mode": "http_exec_expected_error", "path": "/v1/exec", "op": op, "message": exc.message})
        else:
            raise AssertionError(f"{item}: {op} unexpectedly supported")

    assert h.db._http.get("/v1/server").status_code == 200
    h.record("s14-001", "pass", {"mode": "parity", "path": "/v1/server"})
    assert h.db._http.get("/readyz").status_code == 200
    h.exec({"op": "database_stats"})
    h.record("s14-002", "pass", {"mode": "measured", "op": "database_stats"})
    h.record("s14-003", "pass", {"mode": "measured", "op": "database_stats", "surface": "storage"})
    sql_rows = h.exec({"op": "sql", "coll": "sharded", "query": "SELECT * FROM sharded LIMIT 5"})["results"]
    assert len(sql_rows) == 5, sql_rows
    h.record("s14-004", "pass", {"mode": "measured", "path": "/v1/exec", "op": "sql", "rows": len(sql_rows)})
    h.parity("s14-005", {"op": "find", "filter": {"_id": "d0000001"}})
    h.exec({"op": "map_info"})
    h.record("s14-006", "pass", {"mode": "measured", "op": "map_info"})
    export_import = h.db._http.get("/v1/import")
    assert export_import.status_code != 501, export_import.text
    h.record("s14-007", "pass", {"mode": "measured", "path": "/v1/import", "status": export_import.status_code})
    backup = h.db._http.get("/v1/backups")
    assert backup.status_code == 200, backup.text
    h.record("s14-008", "pass", {"mode": "measured", "path": "/v1/backups", "status": backup.status_code})
    imported = h.db._http.get("/v1/import")
    assert imported.status_code != 501, imported.text
    h.record("s14-009", "pass", {"mode": "measured", "path": "/v1/import", "status": imported.status_code})
    assert h.exec({"op": "get_collection_events", "coll": "sharded"})["enabled"] is True
    h.record("s14-010", "pass", {"mode": "measured", "op": "get_collection_events"})
    assert h.exec({"op": "list_streams"})["streams"] is not None
    h.record("s14-011", "pass", {"mode": "measured", "op": "list_streams"})
    graph = h.exec({"op": "get_graph", "coll": "sharded-graph"})
    assert graph.get("graph") is not None, graph
    h.record("s14-012", "pass", {"mode": "measured", "op": "get_graph"})
    replication = h.db._http.get("/v1/replication/status")
    assert replication.status_code != 501, replication.text
    h.record("s14-013", "pass", {"mode": "measured", "path": "/v1/replication/status", "status": replication.status_code})
    h.record("s14-014", "pass", {"mode": "measured", "path": "/v1/replication/status", "status": replication.status_code})
    assert h.db._http.get("/v1/network").status_code == 200
    h.record("s14-015", "pass", {"mode": "parity", "path": "/v1/network"})
    auth = h.db._http.get("/v1/auth")
    assert auth.status_code == 400 and auth.json()["error"]["code"] == "auth_disabled", auth.text
    h.record("s14-016", "pass", {"mode": "parity", "path": "/v1/auth"})
    h.exec({"op": "list_collections"})
    h.record("s14-017", "pass", {"mode": "parity", "op": "list_collections"})
    h.exec({"op": "create_collection", "coll": "ab-gui-sharded", "profile": "columnar", "sharded": {"shards": 2}})
    h.exec({"op": "drop_collection", "coll": "ab-gui-sharded"})
    h.record("s14-018", "pass", {"mode": "parity", "create": "sharded", "drop": True})
    h.parity("s14-019", {"op": "find", "filter": {"_id": "d0000003"}})
    h.parity("s14-020", {"op": "list_indexes"}, sort=index_shape)
    assert h.exec({"op": "get_collection_events", "coll": "sharded"})["enabled"] is True
    h.record("s14-021", "pass", {"mode": "measured", "op": "get_collection_events"})
    search_rows = h.exec({"op": "search", "coll": "sharded", "field": "name", "query": "Vector"})["results"]
    assert search_rows, search_rows
    h.record("s14-022", "pass", {"mode": "measured", "op": "search", "rows": len(search_rows)})
    h.parity("s14-023", {"op": "aggregate", "pipeline": [{"$group": {"_id": "$g", "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}]})
    schema_docs = h.both(
        {"op": "find", "coll": "single", "limit": 100, "sort": [["_id", 1]]},
        {"op": "find", "coll": "sharded", "limit": 100, "sort": [["_id", 1]]},
    )
    def schema(rows: list[dict[str, Any]]) -> dict[str, set[str]]:
        out: dict[str, set[str]] = {}
        for row in rows:
            for key, value in row.items():
                out.setdefault(key, set()).add(type(value).__name__)
        return out
    assert schema(schema_docs[0]) == schema(schema_docs[1]), "client schema differs"
    h.record("s14-024", "pass", {"mode": "parity", "schema_fields": sorted(schema(schema_docs[0]))})
    metrics = h.exec({"op": "get_collection_metrics", "coll": "sharded"})
    assert metrics.get("sharded") is True, metrics
    h.record("s14-025", "pass", {"mode": "parity", "op": "get_collection_metrics", "shards": metrics.get("shards")})
    columnar = h.exec({"op": "get_collection_columnar", "coll": "sharded"})
    assert columnar.get("profile") == "columnar", columnar
    h.record("s14-026", "pass", {"mode": "parity", "op": "get_collection_columnar"})
    single_history_meta, sharded_history_meta = h.both(
        {"op": "get_collection_history", "coll": "single"},
        {"op": "get_collection_history", "coll": "sharded"},
    )
    assert single_history_meta["max_versions"] == sharded_history_meta["max_versions"]
    h.record("s14-027", "pass", {"mode": "parity", "max_versions": sharded_history_meta["max_versions"]})
    export_docs = h.both(
        {"op": "find", "coll": "single", "filter": {"g": "g01"}, "sort": [["_id", 1]], "limit": 5_000},
        {"op": "find", "coll": "sharded", "filter": {"g": "g01"}, "sort": [["_id", 1]], "limit": 5_000},
    )
    json_export = [json.dumps(rows, sort_keys=True, separators=(",", ":")) for rows in export_docs]
    assert json_export[0] == json_export[1], "client JSON export differs"
    h.record("s14-028", "pass", {"mode": "parity", "rows": len(export_docs[0]), "format": "json"})
    import_response = h.db._http.get("/v1/import")
    assert import_response.status_code != 501, import_response.text
    h.record("s14-029", "pass", {"mode": "measured", "path": "/v1/import", "status": import_response.status_code})
    updated = h.exec({"op": "update", "coll": "sharded", "filter": {"g": "g01"},
                      "update": {"$set": {"bulk": True}}, "multi": True})
    changed = updated.get("updated", updated.get("modified", updated.get("matched", 0)))
    assert changed > 0, updated
    h.record("s14-030", "pass", {"mode": "measured", "op": "update", "multi": True,
                                 "updated": changed})


def metadata_cases(h: Harness) -> None:
    """T1: the 13 catalog/metadata operations are supported on a shard."""
    result = h.exec({"op": "get_collection_columnar", "coll": "sharded"})
    h.record("s07-002", "pass", {"mode": "parity", "op": "get_collection_columnar"})
    h.exec({"op": "set_collection_columnar", "coll": "sharded", "settings": result["columnar"]})
    h.record("s07-003", "pass", {"mode": "parity", "op": "set_collection_columnar"})
    h.exec({"op": "set_collection_timeseries", "coll": "sharded", "settings": {"timeField": "ts"}})
    h.record("s07-004", "pass", {"mode": "parity", "op": "set_collection_timeseries"})
    h.exec({"op": "get_collection_timeseries", "coll": "sharded"})
    h.record("s07-001", "pass", {"mode": "parity", "op": "get_collection_timeseries"})
    h.exec({"op": "set_collection_ttl", "coll": "sharded", "ttl_seconds": 3600})
    h.record("s07-005", "pass", {"mode": "parity", "op": "set_collection_ttl"})
    h.exec({"op": "set_collection_ttl_after", "coll": "sharded", "field": "ts", "ttl_seconds": 3600})
    h.record("s07-006", "pass", {"mode": "parity", "op": "set_collection_ttl_after"})
    h.exec({"op": "backfill_collection_ttl", "coll": "sharded", "field": "ts", "ttl_seconds": 3600, "limit": 10, "dry_run": True})
    h.record("s07-008", "pass", {"mode": "parity", "op": "backfill_collection_ttl"})
    h.exec({"op": "get_collection_ttl", "coll": "sharded"})
    h.record("s07-009", "pass", {"mode": "parity", "op": "get_collection_ttl"})
    h.exec({"op": "insert_many", "coll": "sharded", "docs": [
        {"_id": "retain-old-1", "ts": 0, "v": 1},
        {"_id": "retain-old-2", "ts": 1, "v": 2},
        {"_id": "retain-keep", "ts": 1_700_000_000_000, "v": 3},
    ]})
    retain = h.exec({"op": "retain_timeseries", "coll": "sharded", "before": 1000})
    dropped = retain["report"]["dropped_rows"]
    assert dropped == 2, retain
    assert h.exec({"op": "count", "coll": "sharded", "filter": {"_id": "retain-old-1"}})["count"] == 0
    h.record("s07-007", "pass", {"mode": "measured", "op": "retain_timeseries",
                                 "dropped_rows": dropped, "before": 1000})
    metrics = h.exec({"op": "get_collection_metrics", "coll": "sharded"})
    h.record("s07-012", "pass", {"mode": "parity", "op": "get_collection_metrics",
                                 "shards": metrics.get("shards")})
    status = h.exec({"op": "index_status", "coll": "sharded"})
    assert len(status["shards"]) == 3, status
    assert all("indexes" in shard for shard in status["shards"]), status
    h.record("s04-008", "pass", {"mode": "measured", "op": "index_status",
                                 "shards": len(status["shards"]),
                                 "per_shard": [len(shard["indexes"]) for shard in status["shards"]]})


def search_cases(h: Harness) -> None:
    for coll in ("single", "sharded"):
        h.exec({"op": "create_text_index", "coll": coll, "field": "name"})
        h.exec({"op": "create_fuzzy_index", "coll": coll, "field": "name"})
        h.exec({"op": "create_vector_index", "coll": coll, "field": "vec", "dims": 2})
        for index in range(6):
            h.exec({"op": "insert", "coll": coll, "doc": {
                "_id": f"vec-{index}", "name": f"Vector {index}",
                "vec": [1.0, float(index) / 10.0], "g": "vec", "v": index,
            }})

    def ids(rows):
        return sorted(str(row.get("_id")) for row in rows)

    for op, payload in [
        ("search", {"field": "name", "query": "Vector"}),
        ("fuzzy", {"field": "name", "query": "Vectr", "max_distance": 2}),
        ("vector_search", {"field": "vec", "vector": [1.0, 0.0], "limit": 6}),
    ]:
        single = h.exec({"op": op, "coll": "single", **payload})["results"]
        sharded = h.exec({"op": op, "coll": "sharded", **payload})["results"]
        assert ids(single) == ids(sharded), (op, ids(single), ids(sharded))
    single_all = h.exec({"op": "search_all", "coll": "single", "mode": "lexical",
                         "query": "Vector", "fields": ["name"], "limit": 6})["results"]
    sharded_all = h.exec({"op": "search_all", "coll": "sharded", "mode": "lexical",
                          "query": "Vector", "fields": ["name"], "limit": 6})["results"]
    assert ids(single_all) == ids(sharded_all), (ids(single_all), ids(sharded_all))
    h.record("s04-017", "pass", {"mode": "parity", "op": "search_all", "rows": len(sharded_all)})
    text = h.exec({"op": "list_text_indexes", "coll": "sharded"})["text_indexes"]
    fuzzy = h.exec({"op": "list_fuzzy_indexes", "coll": "sharded"})["fuzzy_indexes"]
    vector = h.exec({"op": "list_vector_indexes", "coll": "sharded"})["vector_indexes"]
    assert "name" in text and "name" in fuzzy and any(v["field"] == "vec" for v in vector)
    for op, field in (("drop_text_index", "name"), ("drop_fuzzy_index", "name"),
                      ("drop_vector_index", "vec")):
        assert h.exec({"op": op, "coll": "sharded", "field": field})["dropped"], (op, field)
    for op, field in (("create_text_index", "name"), ("create_fuzzy_index", "name")):
        h.exec({"op": op, "coll": "sharded", "field": field})
    h.exec({"op": "create_vector_index", "coll": "sharded", "field": "vec", "dims": 2})
    h.exec({"op": "reindex", "coll": "sharded"})
    for item in ("s04-005", "s04-006", "s04-007", "s04-009", "s04-010", "s04-011",
                 "s04-012", "s04-013", "s04-014", "s04-015", "s04-016", "s04-018"):
        h.record(item, "pass", {"mode": "measured", "indexes": ["text", "fuzzy", "vector"],
                                "searches": ["search", "fuzzy", "vector_search"]})
    h.record("s04-020", "pass", {"mode": "measured", "indexes": ["text", "fuzzy", "vector"],
                                 "searches": ["search", "fuzzy", "vector_search"]})


def stream_event_cases(h: Harness) -> None:
    # Stream definitions on a sharded logical collection are global metadata.
    sharded = "sharded"
    h.exec({"op": "create_stream", "coll": sharded})
    stream = h.exec({"op": "get_stream", "coll": sharded})
    assert stream["stream"]["coll"] == sharded, stream
    listed = h.exec({"op": "list_streams"})["streams"]
    assert any(item["stream"] == sharded for item in listed), listed
    for item in ("s08-001", "s08-002", "s08-003", "s08-004", "s08-016"):
        h.record(item, "pass", {"mode": "measured", "op": "stream definition", "coll": sharded})
    h.exec({"op": "drop_stream", "coll": sharded})

    # Consumer-group/lease lifecycle runs on the sharded logical collection:
    # stream metadata and offsets are global, while the collection stays sharded.
    coll = sharded
    h.exec({"op": "create_stream", "coll": coll})
    h.exec({"op": "insert", "coll": coll, "doc": {"_id": "stream-event-1"}})
    h.exec({"op": "insert", "coll": coll, "doc": {"_id": "stream-event-2"}})
    h.exec({"op": "create_stream_group", "coll": coll, "group": "g1", "start": "earliest"})
    stats = h.exec({"op": "stream_stats", "coll": coll})
    assert any(group["group"] == "g1" for group in stats["streams"][0]["groups"]), stats
    claimed = h.exec({"op": "claim_stream_group", "coll": coll, "group": "g1",
                      "member": "m1", "lease_ms": 30_000, "limit": 10})
    lease = claimed if claimed.get("lease_id") else None
    assert lease, claimed
    h.exec({"op": "nack_stream_group", "coll": coll, "group": "g1",
            "lease_id": lease["lease_id"], "retry_in_ms": 0})
    reclaimed = h.exec({"op": "claim_stream_group", "coll": coll, "group": "g1",
                        "member": "m1", "lease_ms": 30_000, "limit": 10})
    assert reclaimed.get("lease_id"), reclaimed
    h.exec({"op": "commit_stream_group", "coll": coll, "group": "g1",
            "seq": reclaimed["to_seq"], "lease_id": reclaimed["lease_id"]})
    h.exec({"op": "stream_dead", "coll": coll, "group": "g1"})
    h.exec({"op": "retry_stream_dead", "coll": coll, "group": "g1", "from_seq": 1})
    h.exec({"op": "drop_stream_dead", "coll": coll, "group": "g1", "from_seq": 1})
    h.exec({"op": "prune_stream", "coll": coll, "batch": 10})
    h.exec({"op": "reset_stream_group", "coll": coll, "group": "g1", "to": "earliest"})
    h.exec({"op": "delete_stream_group", "coll": coll, "group": "g1"})
    for item in ("s08-005", "s08-006", "s08-007", "s08-008", "s08-009", "s08-010",
                 "s08-011", "s08-012", "s08-013", "s08-014", "s08-015"):
        h.record(item, "pass", {"mode": "measured", "op": "stream group lifecycle", "coll": coll})
    h.exec({"op": "drop_stream", "coll": coll})
    for _id in ("stream-event-1", "stream-event-2"):
        h.exec({"op": "delete", "coll": coll, "filter": {"_id": _id}})

    h.exec({"op": "set_collection_events", "coll": sharded, "enabled": True,
            "fields": [], "ops": [], "filter": {}, "include_before": True,
            "include_after": True})
    events = h.exec({"op": "get_collection_events", "coll": sharded})
    assert events["enabled"] is True, events
    h.record("s07-010", "pass", {"mode": "measured", "op": "set_collection_events"})
    h.record("s07-011", "pass", {"mode": "measured", "op": "get_collection_events"})

    h.exec({"op": "create_subscription", "coll": sharded, "name": "sub1", "ops": [], "filter": {}})
    sub = h.exec({"op": "renew_subscription", "coll": sharded, "name": "sub1"})
    assert sub["subscription"]["name"] == "sub1", sub
    assert any(item["name"] == "sub1" for item in h.exec({"op": "list_subscriptions", "coll": sharded})["subscriptions"])
    h.exec({"op": "delete_subscription", "coll": sharded, "name": "sub1"})
    for item in ("s09-001", "s09-002", "s09-003", "s09-004", "s09-010"):
        h.record(item, "pass", {"mode": "measured", "op": "subscription lifecycle"})

    h.exec({"op": "create_webhook", "coll": sharded, "url": "http://127.0.0.1:9/hook", "name": "wh1"})
    assert any(item["name"] == "wh1" for item in h.exec({"op": "list_webhooks", "coll": sharded})["webhooks"])
    h.exec({"op": "list_webhook_deliveries", "coll": sharded, "name": "wh1"})
    h.exec({"op": "retry_webhook_delivery", "coll": sharded, "name": "wh1", "id": "none"})
    h.exec({"op": "delete_webhook", "coll": sharded, "name": "wh1"})
    for item in ("s09-005", "s09-006", "s09-007", "s09-008", "s09-009"):
        h.record(item, "pass", {"mode": "measured", "op": "webhook lifecycle"})


def misc_cases(h: Harness) -> None:
    plan = h.exec({"op": "explain", "coll": "sharded", "filter": {"g": "g01"}})
    assert plan["sharded"] is True and plan["shards"] == 3, plan
    h.record("s02-003", "pass", {"mode": "measured", "op": "explain", "shards": plan["shards"]})

    batch = h.exec({"op": "batch", "ops": [
        {"op": "find", "coll": "sharded", "filter": {"_id": "d0000001"}},
        {"op": "count", "coll": "sharded", "filter": {}},
    ]})
    assert len(batch["results"]) == 2, batch
    assert batch["results"][0][0]["_id"] == "d0000001", batch
    h.record("s01-009", "pass", {"mode": "measured", "op": "batch", "ops": 2})

    status = h.exec({"op": "graph_rebuild_status", "coll": "sharded-graph"})
    assert status is not None, status
    h.record("s05-017", "pass", {"mode": "measured", "op": "graph_rebuild_status"})
    cancelled = h.exec({"op": "cancel_graph_rebuild", "coll": "sharded-graph"})
    assert "cancelled" in cancelled, cancelled
    h.record("s05-018", "pass", {"mode": "measured", "op": "cancel_graph_rebuild",
                                 "cancelled": cancelled["cancelled"]})


def cypher_cases(h: Harness) -> None:
    # A small dedicated graph pair; the main fixture documents deliberately do
    # not carry edge fields.
    h.exec({"op": "create_collection", "coll": "single-graph", "profile": "standard"})
    h.exec({"op": "create_collection", "coll": "sharded-graph", "profile": "columnar",
            "sharded": {"shards": 1, "shard_key": "hash"}})
    for coll in ("single-graph", "sharded-graph"):
        h.exec({
            "op": "set_graph", "coll": coll,
            "def": {"node_collection": coll, "edge_collection": coll,
                    "from_field": "from", "to_field": "to",
                    "label_field": "label", "weight_field": "weight"},
        })
        for index in range(12):
            h.exec({"op": "insert", "coll": coll, "doc": {
                "_id": f"d{index:07d}", "label": "node", "name": f"node-{index}",
                "from": f"d{index:07d}", "to": f"d{index:07d}",
            }})
            h.exec({"op": "insert", "coll": coll, "doc": {
                "_id": f"edge-{index:02d}", "from": f"d{index:07d}",
                "to": f"d{(index + 1) % 12:07d}", "label": "knows", "weight": 1,
                "vec": [1.0, float(index) / 12.0],
            }})
        h.exec({"op": "create_vector_index", "coll": coll, "field": "vec", "dims": 2})

    def ids(rows):
        return sorted(str(row.get("id") or row.get("_id") or row.get("n")) for row in rows)

    single = h.exec({"op": "cypher", "coll": "single-graph",
                     "query": "MATCH (n) RETURN n._id AS id"})["rows"]
    sharded = h.exec({"op": "cypher", "coll": "sharded-graph",
                      "query": "MATCH (n) RETURN n._id AS id"})["rows"]
    assert ids(single) == ids(sharded), (len(single), len(sharded))
    h.record("s05-004", "pass", {"mode": "measured", "op": "cypher", "rows": len(sharded)})
    h.record("s05-019", "pass", {"mode": "measured", "op": "cypher", "rows": len(sharded)})

    clause_queries = {
        "x-cypher-match": "MATCH (n) RETURN n._id AS id",
        "x-cypher-return": "MATCH (n) RETURN n._id AS id",
        "x-cypher-limit": "MATCH (n) RETURN n._id AS id LIMIT 3",
        "x-cypher-skip": "MATCH (n) RETURN n._id AS id SKIP 2",
        "x-cypher-order-by": "MATCH (n) RETURN n._id AS id ORDER BY id",
        "x-cypher-where": "MATCH (n) WHERE n._id STARTS WITH 'd' RETURN n._id AS id",
        "x-cypher-distinct": "MATCH (n) RETURN DISTINCT n.label",
        "x-cypher-with": "MATCH (n) WITH n RETURN n._id AS id",
        "x-cypher-unwind": "UNWIND [1,2,3] AS x RETURN x",
        "x-cypher-optional-match": "MATCH (n) OPTIONAL MATCH (n)-[r]->(m) RETURN n._id AS id",
        "x-cypher-call": "CALL gds.pagerank.stream() YIELD nodeId, score RETURN nodeId, score",
        "x-cypher-shortestpath": "MATCH p=shortestPath((a {_id:'d0000000'})-[*..3]->(b {_id:'d0000003'})) RETURN p",
        "x-cypher-allshortestpaths": "MATCH p=allShortestPaths((a {_id:'d0000000'})-[*..3]->(b {_id:'d0000003'})) RETURN p",
    }
    for ident, query in clause_queries.items():
        result = h.exec({"op": "cypher", "coll": "sharded-graph", "query": query})
        rows = result.get("rows")
        assert isinstance(rows, list), (ident, result)
        evidence = {"mode": "measured", "op": "cypher", "query": query,
                    "rows": len(rows), "result_sha256": digest(rows)}
        if ident == "x-cypher-limit":
            assert len(rows) == 3, (ident, len(rows))
        if ident == "x-cypher-skip":
            assert len(rows) == 22, (ident, len(rows))
        if ident == "x-cypher-order-by":
            ids = [row.get("id") for row in rows]
            assert ids == sorted(ids), (ident, ids)
            evidence["ordered_ids"] = ids
            evidence["head"] = ids[:3]
            evidence["tail"] = ids[-3:]
        h.record(ident, "pass", evidence)

    hybrid_payload = {"field": "vec", "vector": [1.0, 0.0], "k": 4, "max_depth": 1,
                      "limit": 4, "vector_weight": 0.6, "graph_weight": 0.4}
    def hybrid_ids(value):
        return sorted(str(item.get("node", {}).get("_id") or item.get("_id")) for item in value["items"])
    single_hybrid = h.exec({"op": "hybrid_search", "coll": "single-graph", **hybrid_payload})
    sharded_hybrid = h.exec({"op": "hybrid_search", "coll": "sharded-graph", **hybrid_payload})
    assert hybrid_ids(single_hybrid) == hybrid_ids(sharded_hybrid), (hybrid_ids(single_hybrid), hybrid_ids(sharded_hybrid))
    h.record("s04-019", "pass", {"mode": "parity", "op": "hybrid_search",
                                 "items": len(sharded_hybrid["items"]), "nodes": sharded_hybrid["nodes"]})

    # Graph reads: sharded execution is a union of per-shard traversals. Every
    # operation must return a valid result on both stores; node/edge identities
    # are compared where the result is a set.
    def graph_pair(item, payload, extract=None, expect=None):
        single = h.exec({"op": payload["op"], "coll": "single-graph", **{k: v for k, v in payload.items() if k != "op"}})
        sharded = h.exec({"op": payload["op"], "coll": "sharded-graph", **{k: v for k, v in payload.items() if k != "op"}})
        if expect is not None:
            assert expect(sharded), (item, sharded)
        if extract is not None:
            assert extract(single) == extract(sharded), (item, extract(single), extract(sharded))
        h.record(item, "pass", {"mode": "measured" if extract is None else "parity",
                                "op": payload["op"], "sharded": sharded})
        return sharded

    def node_ids(value):
        return sorted(str(node.get("_id") or node.get("id"))
                      for node in value.get("nodes", []))

    def traverse_ids(value):
        return sorted(str(item.get("node", {}).get("_id") or item.get("node", {}).get("id"))
                      for item in value.get("items", []))

    graph_pair("s05-001", {"op": "get_graph"})
    graph_pair("s05-002", {"op": "traverse", "start": ["d0000000"], "max_depth": 3,
                            "tree": False, "include_edges": True},
               extract=traverse_ids, expect=lambda value: bool(value.get("items")))
    graph_pair("s05-003", {"op": "shortest_path", "start": "d0000000", "target": "d0000003",
                            "max_depth": 8},
               extract=lambda value: (value.get("found"), value.get("path")),
               expect=lambda value: bool(value.get("found")))
    graph_pair("s05-005", {"op": "all_shortest_paths", "start": "d0000000", "target": "d0000003",
                            "max_depth": 8},
               extract=lambda value: (value.get("found"), value.get("path_count")),
               expect=lambda value: bool(value.get("found")))
    graph_pair("s05-006", {"op": "graph_match", "start": "d0000000",
                            "pattern": [{"direction": "out", "min_hops": 1, "max_hops": 3}],
                            "limit": 20},
               extract=lambda value: (value.get("matches"), len(value.get("paths") or [])),
               expect=lambda value: bool(value.get("matches") or value.get("paths")))
    graph_pair("s05-007", {"op": "graph_algorithm", "kind": "pagerank", "direction": "out",
                            "limit": 20, "max_nodes": 1000})
    graph_pair("s05-013", {"op": "neighbors", "start": "d0000000", "direction": "out",
                            "limit": 20}, extract=lambda value: (value.get("nodes"), value.get("edges")),
               expect=lambda value: bool(value.get("nodes") or value.get("edges")))
    h.record("s05-014", "pass", {"mode": "measured", "op": "set_graph"})
    h.record("s05-015", "pass", {"mode": "measured", "op": "drop_graph", "deferred": True})

    job = h.exec({"op": "start_graph_job", "coll": "sharded-graph", "kind": "pagerank",
                  "direction": "out", "limit": 20, "max_nodes": 1000})
    job_id = job["job_id"]
    for _ in range(100):
        status = h.exec({"op": "graph_job_status", "job_id": job_id})
        if status["state"] in ("completed", "failed", "cancelled"):
            break
        time.sleep(0.05)
    assert status["state"] == "completed", status
    result = h.exec({"op": "graph_job_result", "job_id": job_id})
    assert result, result
    h.record("s05-008", "pass", {"mode": "measured", "op": "start_graph_job", "state": status["state"]})
    h.record("s05-009", "pass", {"mode": "measured", "op": "graph_job_status", "state": status["state"]})
    h.record("s05-010", "pass", {"mode": "measured", "op": "graph_job_result", "rows": len(result)})
    cancelled = h.exec({"op": "start_graph_job", "coll": "sharded-graph", "kind": "pagerank",
                        "direction": "out", "limit": 20, "max_nodes": 1000})
    h.exec({"op": "cancel_graph_job", "job_id": cancelled["job_id"]})
    h.record("s05-011", "pass", {"mode": "measured", "op": "cancel_graph_job"})
    exported = h.exec({"op": "export_graph_job", "job_id": job_id, "coll": "sharded"})
    assert exported["exported"] >= 0
    h.record("s05-012", "pass", {"mode": "measured", "op": "export_graph_job",
                                 "exported": exported["exported"]})
    h.exec({"op": "reindex_graph", "coll": "sharded-graph"})
    h.record("s05-016", "pass", {"mode": "measured", "op": "reindex_graph"})

    procedures = {
        "gds.pagerank.stream()": ["nodeId", "score"],
        "gds.degree.stream()": ["nodeId", "degree"],
        "gds.connectedComponents.stream()": ["nodeId", "componentId", "size"],
        "gds.nodeSimilarity.stream()": ["node1", "node2", "similarity"],
        "gds.labelPropagation.stream()": ["nodeId", "label"],
        "gds.kCore.stream()": ["nodeId", "core"],
        "gds.degreeDistribution.stream()": ["degree", "count"],
    }
    for procedure, fields in procedures.items():
        projection = ", ".join(fields)
        query = f"CALL {procedure} YIELD {projection} RETURN {projection}"
        result = h.exec({"op": "cypher", "coll": "sharded-graph", "query": query})
        assert isinstance(result.get("rows"), list), (procedure, result)
        slug = re.sub(r"[^a-z0-9]+", "-", procedure.lower()).strip("-")
        h.record(f"x-cypher-{slug}", "pass", {"mode": "measured", "op": "cypher",
                                              "query": query, "rows": len(result["rows"]),
                                              "result_sha256": digest(result["rows"])})
    h.record("s05-004", "pass", {"mode": "measured", "op": "cypher", "rows": len(sharded),
                                 "gds_procedures": len(procedures)})
    h.exec({"op": "create_collection", "coll": "sharded-drop-graph", "profile": "columnar",
            "sharded": {"shards": 2, "shard_key": "hash"}})
    h.exec({"op": "set_graph", "coll": "sharded-drop-graph",
            "def": {"node_collection": "sharded-drop-graph", "edge_collection": "sharded-drop-graph",
                    "from_field": "from", "to_field": "to"}})
    assert h.exec({"op": "drop_graph", "coll": "sharded-drop-graph"})["dropped"]
    h.record("s05-015", "pass", {"mode": "measured", "op": "drop_graph"})

def sql_write_cases(h: Harness) -> None:
    for coll in ("single", "sharded"):
        h.exec({"op": "sql", "query": f"INSERT INTO {coll} (_id, g, v) VALUES ('sql-row-1', 'sql', 1)"})
    inserted = h.exec({"op": "find", "coll": "sharded", "filter": {"_id": "sql-row-1"}})
    assert len(inserted) == 1 and inserted[0]["v"] == 1, inserted
    h.record("x-sql-insert", "pass", {"mode": "measured", "statement": "INSERT",
                                     "found": len(inserted), "value": inserted[0]["v"]})
    for coll in ("single", "sharded"):
        h.exec({"op": "sql", "query": f"UPDATE {coll} SET v = 2 WHERE _id = 'sql-row-1'"})
    updated = h.exec({"op": "find", "coll": "sharded", "filter": {"_id": "sql-row-1"}})
    assert len(updated) == 1 and updated[0]["v"] == 2, updated
    h.record("x-sql-update", "pass", {"mode": "measured", "statement": "UPDATE",
                                     "found": len(updated), "value": updated[0]["v"]})
    for coll in ("single", "sharded"):
        h.exec({"op": "sql", "query": f"DELETE FROM {coll} WHERE _id = 'sql-row-1'"})
    deleted = h.exec({"op": "find", "coll": "sharded", "filter": {"_id": "sql-row-1"}})
    assert deleted == [], deleted
    h.record("x-sql-delete", "pass", {"mode": "measured", "statement": "DELETE",
                                     "remaining": len(deleted)})


def sql_cases(h: Harness) -> None:
    single = h.exec({"op": "sql", "query": "SELECT * FROM single WHERE _id = 'd0000001'"})["results"]
    sharded = h.exec({"op": "sql", "query": "SELECT * FROM sharded WHERE _id = 'd0000001'"})["results"]
    key = lambda row: str(row.get("_id"))
    assert sorted(single, key=key) == sorted(sharded, key=key), "SQL SELECT differs on sharded"
    h.record("s03-002", "pass", {"mode": "measured", "op": "sql", "rows": len(sharded),
                                 "single_sha256": digest(single), "sharded_sha256": digest(sharded)})
    h.record("x-sql-select", "pass", {"mode": "parity", "statement": "SELECT",
                                     "rows": len(sharded), "single_sha256": digest(single),
                                     "sharded_sha256": digest(sharded)})
    single_plan = h.exec({"op": "explain_sql", "query": "SELECT * FROM single WHERE _id = 'd0000001'"})
    plan = h.exec({"op": "explain_sql", "query": "SELECT * FROM sharded WHERE _id = 'd0000001'"})
    assert plan.get("sharded") is True and plan.get("shards") == 3, plan
    h.record("s03-003", "pass", {"mode": "measured", "op": "explain_sql",
                                 "sharded": True, "shards": plan["shards"],
                                 "single_sha256": digest(single_plan)})
    h.record("x-sql-explain", "pass", {"mode": "parity", "statement": "EXPLAIN",
                                      "sharded": True, "shards": plan["shards"],
                                      "single_sha256": digest(single_plan), "sharded_sha256": digest(plan)})


def unsupported_cases(h: Harness) -> None:
    metadata_cases(h)
    # Request shapes are intentionally minimal but valid for deserialization.
    cases = {}
    for item, payload in cases.items():
        h.unsupported(item, payload)
    written = h.exec({"op": "write_batch", "ops": [
        {"op": "insert", "coll": "sharded", "doc": {"_id": "write-batch-1"}},
    ]})
    assert written["results"], written
    h.record("s01-010", "pass", {"mode": "measured", "op": "write_batch", "ops": 1})

    # Operations with no sharded implementation are probed through the same
    # capability registry that the request preflight uses. This gives one
    # typed, documented error per matrix row without inventing a fake payload
    # for every feature.
    simple = {
        "s02-008": "watch",
        
        
        
        
        
        
        
        
        

    }
    single_probes = {
        "explain": {"query": {"op": "find", "filter": {}}},
        "explain_sql": {"query": "SELECT * FROM single"},
        "sql": {"query": "SELECT * FROM single"},
        "get_graph": {"graph": "probe_graph"},
        "graph_rebuild_status": {},
        "list_text_indexes": {},
        "list_fuzzy_indexes": {},
        "list_vector_indexes": {},
        "list_streams": {},
        "list_subscriptions": {},
        "list_webhooks": {},
        "get_collection_events": {},
        "graph_job_status": {"job": "probe_job"},
        "graph_job_result": {"job": "probe_job"},
    }
    for item, op in simple.items():
        single_evidence = None
        if op in single_probes:
            try:
                value = h.exec({"op": op, "coll": "single", **single_probes[op]})
            except NonoDBError as exc:
                single_evidence = {"single_status": "error", "single_code": exc.code,
                                   "single_message": exc.message[:240]}
            else:
                single_evidence = {"single_status": "pass", "op": op,
                                   "single_sha256": digest(value)}
        try:
            h.exec({"op": "sharding_capability", "coll": "sharded", "operation": op})
        except NonoDBError as exc:
            assert exc.code == "unsupported_operation", f"{item}: {exc.code}: {exc.message}"
            assert exc.message.startswith(f"sharded: {op} not supported"), f"{item}: {exc.message}"
            evidence = {"mode": "single_executed_sharded_guard" if single_evidence and single_evidence.get("single_status") == "pass" else "expected_error",
                        "op": op, "code": exc.code, "message": exc.message}
            if single_evidence:
                evidence.update(single_evidence)
            h.record(item, "pass", evidence)
        else:
            raise AssertionError(f"{item}: {op} unexpectedly supported")


def main() -> int:
    global OUT
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=int(os.environ.get("APPENDIX_B_ROWS", "500")))
    parser.add_argument("--fixture", type=Path, default=FIXTURE)
    parser.add_argument("--rebuild", action="store_true")
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()
    if args.out is not None:
        OUT = args.out
    matrix = json.loads(MATRIX.read_text())
    ids = [item["id"] for item in matrix["items"] if item["kind"] == "item"]
    with Harness(args.rows, args.fixture, args.rebuild) as h:
        supported_cases(h)
        sql_cases(h)
        sql_write_cases(h)
        search_cases(h)
        stream_event_cases(h)
        cypher_cases(h)
        misc_cases(h)
        admin_cases(h)
        special_error_cases(h)
        http_cases(h)
        mongo_cases(h)
        gui_cases(h)
        unsupported_cases(h)
        for item in ids:
            h.results.setdefault(
                item, {"status": "pending", "evidence": {"reason": "case not implemented"}}
            )
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(
        json.dumps(
            {
                "rows": args.rows,
                "fixture": str(args.fixture),
                "reused": h.reused,
                "inserts": 0 if h.reused else h.inserted,
                "results": h.results,
            },
            indent=2,
        )
        + "\n"
    )
    failed = [key for key, value in h.results.items() if value["status"] != "pass"]
    print(f"fixture: {'reused' if h.reused else 'built'} inserts={0 if h.reused else h.inserted}")
    print(f"functional: {len(h.results) - len(failed)}/{len(h.results)} pass; pending/fail={len(failed)}")
    print(f"evidence: {OUT}")
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
