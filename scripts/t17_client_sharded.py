#!/usr/bin/env python3
"""T17 client smoke: the public Python client on a real 3-shard collection.

Runs against a live daemon (``NONODB_SOCK`` or the path argument):

    NONODB_SOCK=/run/nonodb.sock python3 scripts/t17_client_sharded.py

It creates its own sharded collection, exercises the documented supported
surface (find/count/aggregate/update/delete/lookup), checks that a cross-shard
``write_batch`` stays a typed ``unsupported_operation``, and drops the
collection again. Exit code 0 means every assertion held.
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))

from nonodb import NonoDB, NonoDBError  # noqa: E402


def main() -> int:
    socket_path = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("NONODB_SOCK")
    if not socket_path:
        print("NONODB_SOCK or a socket path argument is required", file=sys.stderr)
        return 2
    db = NonoDB(socket_path, cache_ttl=0.0)
    name = f"py_sharded_{int(time.time() * 1000)}"
    try:
        db.exec(
            {
                "op": "create_collection",
                "coll": name,
                "profile": "columnar",
                "columnar": {
                    "bucket_max_docs": 64,
                    "bucket_max_bytes": 65536,
                    "compression": "max",
                },
                "sharded": {"shards": 3, "shard_key": "hash"},
            }
        )
        docs = db.collection(name)
        for i in range(12):
            docs.insert({"_id": f"p{i:02d}", "g": f"g{i % 3}", "n": i})

        assert docs.count({}) == 12
        all_docs = docs.find({}, sort=[("_id", 1)])
        assert [doc["_id"] for doc in all_docs] == [f"p{i:02d}" for i in range(12)]

        subset = docs.find({"g": "g1"})
        assert len(subset) == 4, subset
        assert {doc["g"] for doc in subset} == {"g1"}

        grouped = docs.aggregate([{"$match": {"n": {"$gte": 10}}}])
        assert sorted(doc["_id"] for doc in grouped) == ["p10", "p11"], grouped

        assert docs.update({"g": "g2"}, {"$set": {"updated": True}}, multi=True) == 4
        assert docs.count({"updated": True}) == 4

        looked_up = docs.lookup("_id", ["p00", "p05", "p11"])
        assert len(looked_up) == 3
        assert all(doc is not None for doc in looked_up), looked_up

        assert docs.delete({"g": "g2"}, multi=True) == 4
        assert docs.count({}) == 8

        try:
            db.exec(
                {
                    "op": "write_batch",
                    "ops": [
                        {"op": "insert", "coll": name, "doc": {"_id": "wb1"}},
                        {"op": "insert", "coll": name, "doc": {"_id": "wb2"}},
                    ],
                }
            )
        except NonoDBError as exc:
            assert exc.code == "unsupported_operation", exc
        else:
            raise AssertionError("cross-shard write_batch must be rejected")

        caps = db.capabilities()
        assert caps["features"]["sharding"]["enabled"] is True
        assert isinstance(caps["features"]["sharding"]["max_shards"], int)
        print(f"python sharded smoke: ok ({name})")
        return 0
    finally:
        try:
            db.exec({"op": "drop_collection", "coll": name})
        except Exception:
            pass
        db.close()


if __name__ == "__main__":
    raise SystemExit(main())
