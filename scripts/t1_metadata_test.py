#!/usr/bin/env python3
"""T1 daemon acceptance: catalog-authoritative metadata and 10-shard TTL."""
from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB, NonoDBError  # noqa: E402

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
DATA = Path(tempfile.mkdtemp(prefix="nonodb-t1-"))
SOCK = DATA / "nonodb.sock"
LOG = DATA / "daemon.log"


def start(extra: dict[str, str] | None = None) -> subprocess.Popen[bytes]:
    try:
        SOCK.unlink()
    except FileNotFoundError:
        pass
    env = os.environ.copy()
    env.update({
        "NONODB_DATA": str(DATA / "db"),
        "NONODB_SOCK": str(SOCK),
        "NONODB_LOG": "warn",
        "NONODB_CACHE_TTL": "0",
        "NONODB_TTL_SWEEP_INTERVAL": "1",
    })
    if extra:
        env.update(extra)
    fh = (DATA / "daemon.log").open("ab")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=fh, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if SOCK.exists():
            return proc
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited: {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("daemon socket timeout")


def stop(proc: subprocess.Popen[bytes], sig: int = signal.SIGTERM) -> None:
    if proc.poll() is None:
        proc.send_signal(sig)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)


def call(db: NonoDB, payload: dict) -> dict:
    return db.exec(payload)


def expect_not_unsupported(db: NonoDB, payload: dict) -> dict:
    try:
        return call(db, payload)
    except NonoDBError as exc:
        assert exc.code != "unsupported_operation", f"{payload['op']}: {exc.code}: {exc.message}"
        return {"code": exc.code, "message": exc.message}


def catalog() -> dict:
    return json.loads((DATA / "db" / "default" / "docs" / "catalog.json").read_text())


def main() -> int:
    if not DAEMON.is_file():
        print(f"missing daemon: {DAEMON}", file=sys.stderr)
        return 2
    proc = start()
    try:
        db = NonoDB(str(SOCK), cache_ttl=0.0, timeout=120.0)
        created = call(db, {
            "op": "create_collection", "coll": "docs", "profile": "columnar",
            "sharded": {"shards": 10},
            "columnar": {"bucket_max_docs": 512, "bucket_max_bytes": 524288,
                         "compression": "balanced", "storage": "segment"},
        })
        assert created["shard_count"] == 10, created
        assert catalog()["shards"] and len(catalog()["shards"]) == 10

        # 13 metadata operations must not be rejected as unsupported.
        ops = [
            {"op": "set_collection_history", "coll": "docs", "max_versions": 5},
            {"op": "get_collection_history", "coll": "docs"},
            {"op": "set_collection_ttl", "coll": "docs", "ttl_seconds": 1,
             "purge_history": False},
            {"op": "get_collection_ttl", "coll": "docs"},
            {"op": "set_collection_ttl_after", "coll": "docs", "field": "expires_at",
             "ttl_seconds": 60, "purge_history": True},
            {"op": "backfill_collection_ttl", "coll": "docs", "field": "expires_at",
             "ttl_seconds": 60, "limit": 100, "dry_run": False},
            {"op": "set_collection_columnar", "coll": "docs",
             "settings": {"bucket_max_docs": 512, "bucket_max_bytes": 524288,
                          "compression": "balanced", "storage": "segment"}},
            {"op": "get_collection_columnar", "coll": "docs"},
            {"op": "set_collection_timeseries", "coll": "docs",
             "settings": {"timeField": "ts", "granularity": "seconds"}},
            {"op": "get_collection_timeseries", "coll": "docs"},
            {"op": "get_collection_metrics", "coll": "docs"},
            {"op": "index_status", "coll": "docs"},
            {"op": "retain_timeseries", "coll": "docs", "before": 0},
        ]
        for payload in ops:
            out = expect_not_unsupported(db, payload)
            assert out.get("code") != "unsupported_operation", (payload, out)
        assert call(db, {"op": "get_collection_ttl", "coll": "docs"})["ttl_field"] == "expires_at"

        # TTL: insert after setting a 1s insertion TTL, then every shard hides it.
        call(db, {"op": "set_collection_ttl", "coll": "docs", "ttl_seconds": 1,
                  "purge_history": False})
        docs = [{"_id": f"ttl-{i:04d}", "n": i} for i in range(200)]
        call(db, {"op": "insert_many", "coll": "docs", "docs": docs})
        assert call(db, {"op": "count", "coll": "docs", "filter": {}})["count"] == 200
        time.sleep(1.6)
        assert call(db, {"op": "count", "coll": "docs", "filter": {}})["count"] == 0
        assert call(db, {"op": "find", "coll": "docs", "filter": {}}) == []

        # One catalog write per metadata change.
        before = catalog()
        call(db, {"op": "set_collection_ttl_after", "coll": "docs", "field": "expires_at",
                  "ttl_seconds": 123, "purge_history": True})
        after = catalog()
        assert after["version"] == before["version"] + 1, (before["version"], after["version"])
        assert after["ttl_seconds"] == 123 and after["ttl_field"] == "expires_at"

        # Adaptive profile is in the catalog; change it live without data loss.
        call(db, {"op": "set_collection_ttl", "coll": "docs", "ttl_seconds": None})
        call(db, {"op": "insert_many", "coll": "docs", "docs": [
            {"_id": f"keep-{i:03d}", "v": i} for i in range(50)]})
        assert call(db, {"op": "count", "coll": "docs", "filter": {}})["count"] == 50
        out = call(db, {"op": "set_collection_columnar", "coll": "docs",
                        "settings": {"bucket_max_docs": 512, "bucket_max_bytes": 524288,
                                     "compression": "balanced", "storage": "legacy"}})
        assert out["write_profile"] == "columnar", out
        assert catalog()["write_profile"] == "columnar"
        assert call(db, {"op": "count", "coll": "docs", "filter": {}})["count"] == 50
        out = call(db, {"op": "set_collection_columnar", "coll": "docs",
                        "settings": {"bucket_max_docs": 512, "bucket_max_bytes": 524288,
                                     "compression": "balanced", "storage": "segment"}})
        assert out["write_profile"] == "segment", out
        assert call(db, {"op": "count", "coll": "docs", "filter": {}})["count"] == 50
        db.close()
    finally:
        stop(proc)

    # Restart: catalog is authoritative. Mutate only catalog.json to 777s and
    # leave every shard at its old metadata; open must converge from the catalog.
    path = DATA / "db" / "default" / "docs" / "catalog.json"
    data = json.loads(path.read_text())
    old_version = data["version"]
    data["version"] += 1
    data["ttl_seconds"] = 777
    data["ttl_field"] = None
    data["ttl_purge_history"] = True
    data["write_profile"] = "standard"
    path.write_text(json.dumps(data, indent=2) + "\n")

    proc = start()
    try:
        db = NonoDB(str(SOCK), cache_ttl=0.0, timeout=120.0)
        ttl = call(db, {"op": "get_collection_ttl", "coll": "docs"})
        assert ttl["ttl_seconds"] == 777 and ttl["ttl_field"] is None, ttl
        cols = call(db, {"op": "get_collection_columnar", "coll": "docs"})
        assert cols["write_profile"] == "standard", cols
        assert call(db, {"op": "count", "coll": "docs", "filter": {}})["count"] == 50
        db.close()
    finally:
        stop(proc)

    # kill -9 during catalog publish: old catalog survives, never a mix.
    proc = start()
    try:
        db = NonoDB(str(SOCK), cache_ttl=0.0, timeout=120.0)
        call(db, {"op": "set_collection_ttl", "coll": "docs", "ttl_seconds": 3600})
        old_version = catalog()["version"]
        db.close()
    finally:
        stop(proc)

    proc = start({"NONODB_CATALOG_WRITE_PAUSE_MS": "5000"})
    failure: list[BaseException] = []
    def crash_write() -> None:
        try:
            db = NonoDB(str(SOCK), cache_ttl=0.0, timeout=120.0)
            db.exec({"op": "set_collection_ttl", "coll": "docs", "ttl_seconds": 7200})
        except BaseException as exc:  # expected disconnect
            failure.append(exc)
    thread = threading.Thread(target=crash_write, daemon=True)
    thread.start()
    tmp = DATA / "db" / "default" / "docs" / "catalog.json.tmp"
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and not tmp.exists():
        time.sleep(0.02)
    assert tmp.exists(), "catalog temp file did not appear"
    proc.kill()
    proc.wait(timeout=10)
    thread.join(timeout=5)
    assert failure, "the killed request should fail"

    proc = start()
    try:
        db = NonoDB(str(SOCK), cache_ttl=0.0, timeout=120.0)
        ttl = call(db, {"op": "get_collection_ttl", "coll": "docs"})
        assert ttl["ttl_seconds"] == 3600, ttl
        assert catalog()["version"] == old_version, (catalog()["version"], old_version)
        assert catalog()["ttl_seconds"] == 3600
        db.close()
    finally:
        stop(proc)

    # kill -9 during create: no catalog entry is published; a retry removes the
    # uncommitted staging directory and succeeds atomically.
    proc = start({"NONODB_CATALOG_WRITE_PAUSE_MS": "5000"})
    failure.clear()
    def crash_create() -> None:
        try:
            db = NonoDB(str(SOCK), cache_ttl=0.0, timeout=120.0)
            db.exec({"op": "create_collection", "coll": "atomic", "profile": "columnar",
                     "sharded": {"shards": 10}})
        except BaseException as exc:
            failure.append(exc)
    thread = threading.Thread(target=crash_create, daemon=True)
    thread.start()
    tmp = DATA / "db" / "default" / "atomic" / "catalog.json.tmp"
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and not tmp.exists():
        time.sleep(0.02)
    assert tmp.exists(), "create temp catalog did not appear"
    proc.kill()
    proc.wait(timeout=10)
    thread.join(timeout=5)
    assert failure, "the killed create should fail"

    proc = start()
    try:
        db = NonoDB(str(SOCK), cache_ttl=0.0, timeout=120.0)
        listed = call(db, {"op": "list_collections"})
        names = [item["name"] for item in listed["collection_info"]]
        assert "atomic" not in names, names
        created = call(db, {"op": "create_collection", "coll": "atomic",
                            "profile": "columnar", "sharded": {"shards": 10}})
        assert created["shard_count"] == 10
        assert (DATA / "db" / "default" / "atomic" / "catalog.json").is_file()
        db.close()
    finally:
        stop(proc)

    print(json.dumps({
        "ok": True,
        "data": str(DATA),
        "ops": len(ops),
        "ttl_10_shards": 200,
        "catalog_one_write_version": [before["version"], after["version"]],
        "restart_source": "catalog.json",
        "restart_profile": "standard",
        "kill9_survived_ttl": 3600,
        "kill9_create_atomic": True,
    }, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
