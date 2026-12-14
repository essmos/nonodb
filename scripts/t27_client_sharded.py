#!/usr/bin/env python3
"""T27 Python-client smoke: the shipped Python client on a real sharded
collection.

Runs against a live daemon (``NONODB_SOCK`` or the path argument):

    NONODB_SOCK=/run/nonodb.sock python3 scripts/t27_client_sharded.py

It covers the client surface T27 attributes to the guide: sharded creation,
metadata, cursor paging/resume token, typed errors, batch lookup order, and the
documented ``sharding_capability`` probe. Exit code 0 means every assertion held.
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))

from nonodb import NonoDB, NonoDBError  # noqa: E402

ROWS = 40
SHARDS = 3


def main() -> int:
    socket_path = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("NONODB_SOCK")
    if not socket_path:
        print("NONODB_SOCK or a socket path argument is required", file=sys.stderr)
        return 2
    db = NonoDB(socket_path, cache_ttl=0.0)
    name = f"py_t27_{int(time.time() * 1000)}"
    try:
        db.create_collection(
            name,
            sharded={"shards": SHARDS, "shard_key": "hash"},
            columnar={"bucket_max_docs": 64, "bucket_max_bytes": 65536, "compression": "max"},
        )
        docs = db.collection(name)
        for i in range(ROWS):
            docs.insert({"_id": f"p{i:03d}", "g": f"g{i % 5}", "n": i})

        # -- metadata -------------------------------------------------
        info = db.collection_info(name)
        assert info is not None, "collection_info returned no entry"
        assert info["sharded"] is True, info
        assert info["shard_count"] == SHARDS, info
        meta = db.sharded_info(name)
        assert meta["sharded"] is True and meta["shard_count"] == SHARDS, meta
        assert isinstance(meta["catalog_version"], int), meta

        # -- find / count / aggregate ---------------------------------
        assert docs.count({}) == ROWS
        ordered = docs.find({}, sort=[("_id", 1)], limit=5)
        assert [doc["_id"] for doc in ordered] == [f"p{i:03d}" for i in range(5)], ordered
        grouped = docs.aggregate(
            [
                {"$match": {"n": {"$gte": 38}}},
                {"$group": {"_id": None, "n": {"$sum": 1}}},
            ]
        )
        assert grouped[0]["n"] == 2, grouped

        # -- cursor paging over shards --------------------------------
        with docs.find_cursor({}, sort=[("_id", 1)], batch_size=7) as cursor:
            assert isinstance(cursor.resume_token, str) and cursor.resume_token, cursor.resume_token
            seen: list[str] = []
            batches = 0
            while True:
                batch = cursor.next_batch()
                if not batch:
                    break
                batches += 1
                assert len(batch) <= 7, len(batch)
                seen.extend(doc["_id"] for doc in batch)
            assert seen == [f"p{i:03d}" for i in range(ROWS)], (len(seen), seen[:3], seen[-3:])
            assert len(seen) == len(set(seen)), "cursor returned duplicates"
            assert batches > 1, batches

        with docs.aggregate_cursor([{"$match": {"n": {"$lt": 12}}}], batch_size=5) as cursor:
            ids = []
            while True:
                batch = cursor.next_batch()
                if not batch:
                    break
                ids.extend(doc["_id"] for doc in batch)
            assert sorted(ids) == [f"p{i:03d}" for i in range(12)], ids

        # -- batch lookup keeps caller order --------------------------
        wanted = [f"p{i:03d}" for i in range(0, ROWS, 4)] + ["missing", "p001"]
        looked_up = docs.lookup("_id", wanted)
        assert len(looked_up) == len(wanted), looked_up
        assert looked_up[-1] is not None and looked_up[-1]["_id"] == "p001"
        assert looked_up[-2] is None, looked_up[-2]
        assert [doc["_id"] for doc in looked_up if doc is not None] == [
            doc for doc in wanted if doc != "missing"
        ]

        # -- typed errors ---------------------------------------------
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
            assert exc.is_unsupported is True, exc
        else:
            raise AssertionError("cross-shard write_batch must be rejected")

        # The capability probe returns the same answer as the real call.
        supported = db.sharding_capability(name, "find")
        assert supported["supported"] is True, supported
        # Contract update (docs/sharding.md "Events, watch and webhooks"):
        # `watch` on a sharded data collection is served from the logical
        # `_events` outbox, so it is wired instead of refused. This T27 smoke
        # predates that wiring; assert the probe reports it as supported.
        watch = db.sharding_capability(name, "watch")
        assert watch["supported"] is True, watch

        caps = db.capabilities()
        assert caps["features"]["sharding"]["enabled"] is True
        assert isinstance(caps["features"]["sharding"]["max_shards"], int)

        print(f"python T27 sharded smoke: ok ({name})")
        return 0
    finally:
        try:
            db.exec({"op": "drop_collection", "coll": name})
        except Exception:
            pass
        db.close()


if __name__ == "__main__":
    raise SystemExit(main())
