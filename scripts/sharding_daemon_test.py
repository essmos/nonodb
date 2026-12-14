#!/usr/bin/env python3
"""P0 daemon-level sharding contract.

Covers the additive `list_collections` metadata, `create_collection` with a
`sharded` options object, and typed errors for operations that have no sharded
semantics yet (global aggregation, cross-shard update).

This is a contract test for P0, so it is expected to fail on a build that has
not implemented the daemon sharding surface yet. It does not start any data
import or benchmark.

    cargo build -p nonodb-daemon
    python3 scripts/sharding_daemon_test.py

Set `NONODB_DAEMON` to use a daemon binary outside `target/debug/`.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))

from nonodb import NonoDB, NonoDBError  # noqa: E402

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))


def wait_for_socket(path: Path, proc: subprocess.Popen[bytes], timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited before creating its socket: {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError(f"timed out waiting for daemon socket: {path}")


def stop(proc: subprocess.Popen[bytes]) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


def collection_info(result: dict, name: str) -> dict:
    for entry in result["collection_info"]:
        if entry.get("name") == name:
            return entry
    raise AssertionError(f"collection_info has no entry for {name!r}: {result['collection_info']}")


def expect_error(db: NonoDB, payload: dict, code: str) -> None:
    try:
        db.exec(payload)
    except NonoDBError as exc:
        assert exc.code == code, f"expected {code}, got {exc.code}: {exc.message}"
    else:
        raise AssertionError(f"expected {code} for {payload!r}")


def main() -> int:
    if not DAEMON.is_file():
        print(f"missing daemon binary: {DAEMON}", file=sys.stderr)
        return 2

    tmp = Path(tempfile.mkdtemp(prefix="nonodb-sharding-api-"))
    sock = tmp / "nonodb.sock"
    log = tmp / "daemon.log"
    env = os.environ.copy()
    env.update(
        {
            "NONODB_DATA": str(tmp / "data"),
            "NONODB_SOCK": str(sock),
            "NONODB_LOG": "warn",
            "NONODB_CACHE_TTL": "0",
            "NONODB_AGGREGATE_ALLOW_SCAN": "1",
        }
    )
    with log.open("wb") as fh:
        proc = subprocess.Popen([str(DAEMON)], env=env, stdout=fh, stderr=subprocess.STDOUT)
    try:
        wait_for_socket(sock, proc)
        db = NonoDB(str(sock), cache_ttl=0.0)
        try:
            db.create_collection("plain")

            created = db.exec(
                {
                    "op": "create_collection",
                    "coll": "docs",
                    "profile": "columnar",
                    "columnar": {
                        "bucketMaxDocs": 64,
                        "bucketMaxBytes": 65536,
                        "compression": "max",
                    },
                    "sharded": {"shards": 3, "shard_key": "hash"},
                }
            )
            assert created["created"] == "docs", created
            assert created.get("profile") == "columnar", created

            listed = db.exec({"op": "list_collections"})
            assert set(listed["collections"]) == {"docs", "plain"}, listed["collections"]

            plain = collection_info(listed, "plain")
            # Contract update (docs/sharding.md "How a collection is created"):
            # new ordinary collections are always columnar one-shard catalogs and
            # `profile: "standard"` is a legacy alias that still creates a shard.
            # This P0 contract used to encode the pre-default single-store shape;
            # the product owner made sharding the default, so assert the current
            # documented shape instead of the old "standard"/unsharded one.
            assert plain["profile"] == "columnar", plain
            assert plain["sharded"] is True, plain
            assert plain["shard_count"] == 1, plain

            docs = collection_info(listed, "docs")
            assert docs["profile"] == "columnar", docs
            assert docs["sharded"] is True, docs
            assert docs["shard_count"] == 3, docs
            assert docs["shard_key"] == "hash", docs
            assert isinstance(docs["catalog_version"], int), docs
            health = docs["health"]
            assert health["state"] == "ok", health
            assert health["shards_total"] == 3, health
            assert health["shards_open"] == 3, health
            assert health["shards_missing"] == 0, health
            assert health["repair_required"] is False, health

            # Creating the same logical name must not silently replace it.
            expect_error(
                db,
                {
                    "op": "create_collection",
                    "coll": "docs",
                    "profile": "columnar",
                    "sharded": {"shards": 3},
                },
                "collection_exists",
            )

            # Sharded cursors use an explicit `_id` keyset; shards have
            # independent natural orders, so an empty cursor sort must still
            # page in exactly ascending `_id` order.
            coll = db.collection("docs")
            for i in range(12):
                coll.insert({"_id": f"cursor-{i:02d}", "g": "cursor", "n": i})
            with coll.find_cursor({}, batch_size=3) as cursor:
                ids = [doc["_id"] for doc in cursor]
            assert ids == [f"cursor-{i:02d}" for i in range(12)], ids

            # Product update: a `multi: true` update fans out per shard with the
            # documented per-shard `partial_commit` semantics (docs/sharding.md
            # "There is no cross-shard transaction"), so it is no longer the P0
            # `cross_shard` refusal this contract encoded. Assert the fan-out
            # reports a result instead of refusing the write.
            updated = db.exec(
                {
                    "op": "update",
                    "coll": "docs",
                    "filter": {"g": "x"},
                    "update": {"$set": {"v": 1}},
                    "multi": True,
                }
            )
            assert "modified" in updated, updated

            # A global `$group` is served by the sharded group sidecar (the P0
            # "no sharded merge semantics" refusal is gone). The daemon is
            # started with NONODB_AGGREGATE_ALLOW_SCAN=1 above so an unsealed
            # collection falls back to an explicit general scan and the merged
            # count is provable here.
            grouped = db.exec(
                {
                    "op": "aggregate",
                    "coll": "docs",
                    "pipeline": [
                        {"$match": {}},
                        {"$group": {"_id": "$g", "n": {"$sum": 1}}},
                    ],
                }
            )
            assert grouped["results"] == [{"_id": "cursor", "n": 12}], grouped

            print("sharding daemon P0 contract: ok")
            return 0
        finally:
            db.close()
    finally:
        stop(proc)
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
