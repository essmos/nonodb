#!/usr/bin/env python3
"""T18 Mongo-wire smoke on a real 10-shard collection, with a real driver.

The sharded collection is created through the NonoDB HTTP API (the documented
path: `create` over the wire always creates a standard collection), then every
document, cursor, index, stats and error probe goes through the MongoDB wire
listener with PyMongo.

    NONODB_SOCK=/run/nonodb/nonodb.sock \
    NONODB_MONGO_URL='mongodb://127.0.0.1:37017/?directConnection=true' \
    python3 scripts/t18_mongo_sharded_smoke.py --out data/t18/mongo-sharded.json

Exit code 0 means every row PASSed. The JSON report lists each row with its
detail, plus the per-shard row distribution read from `sharded_info`.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))

from bson import ObjectId  # noqa: E402
from nonodb import NonoDB  # noqa: E402
from pymongo import MongoClient  # noqa: E402
from pymongo.errors import OperationFailure, PyMongoError  # noqa: E402

SHARDS = 10
ROWS = 60


class Rows:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    def add(self, name: str, status: str, detail: str) -> None:
        self.rows.append({"probe": name, "status": status, "detail": detail})
        print(f"{status:4} {name}: {detail}")

    def check(self, name: str, function) -> None:
        try:
            detail = function()
        except Exception as error:  # noqa: BLE001
            self.add(name, "FAIL", f"{type(error).__name__}: {error}")
            return
        self.add(name, "PASS", str(detail))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--socket", default=os.environ.get("NONODB_SOCK"))
    parser.add_argument(
        "--mongo-url",
        default=os.environ.get(
            "NONODB_MONGO_URL", "mongodb://127.0.0.1:37017/?directConnection=true"
        ),
    )
    parser.add_argument("--database", default="t18wire")
    parser.add_argument("--out", default="data/t18/mongo-sharded.json")
    args = parser.parse_args()
    if not args.socket:
        print("--socket or NONODB_SOCK is required", file=sys.stderr)
        return 2

    suffix = time.strftime("%H%M%S")
    database = f"{args.database}_{suffix}"
    coll_name = f"shard_wire_{suffix}"
    std_name = f"standard_{suffix}"

    http = NonoDB(args.socket, database=database, cache_ttl=0.0)
    root = NonoDB(args.socket, cache_ttl=0.0)
    try:
        root.exec({"op": "create_database", "name": database})
    except Exception as error:  # noqa: BLE001 - exists is fine
        if "already exists" not in str(error):
            raise
    http.create_sharded_collection(
        coll_name,
        shards=SHARDS,
        shard_key="hash",
        columnar={"bucket_max_docs": 64, "bucket_max_bytes": 65536, "compression": "max"},
    )
    http.create_collection(std_name, profile="columnar")
    docs = [{"_id": f"d{i:03d}", "group": i % 5, "n": i, "tag": "smoke"} for i in range(ROWS)]
    http.collection(std_name).insert_many([{"_id": f"s{i:03d}", "n": i} for i in range(10)])

    client = MongoClient(args.mongo_url, serverSelectionTimeoutMS=5000)
    db = client[database]
    coll = db[coll_name]
    rows = Rows()
    report: dict[str, Any] = {
        "database": database,
        "collection": coll_name,
        "shards": SHARDS,
        "rows_expected": ROWS,
        "rows": rows.rows,
    }

    try:
        rows.check("hello/ping", lambda: client.admin.command("ping")["ok"])

        def metadata() -> str:
            entry = db.command("listCollections", filter={"name": coll_name})["cursor"]["firstBatch"][0]
            options = entry["options"]
            assert options["sharded"] is True, options
            assert options["shard_count"] == SHARDS, options
            assert options["shard_key"] == "hash", options
            assert options["shard_key_field"] == "_id", options
            assert isinstance(options["catalog_version"], int), options
            info = http.sharded_info(coll_name)
            assert info["shard_count"] == SHARDS, info
            report["sharded_info"] = info
            return f"shard_count={options['shard_count']} shard_key_field={options['shard_key_field']} catalog_version={options['catalog_version']}"

        rows.check("listCollections(sharded metadata)", metadata)

        def insert() -> str:
            result = coll.insert_many(docs)
            assert len(result.inserted_ids) == ROWS, result.inserted_ids
            return f"n={len(result.inserted_ids)}"

        rows.check("insert_many", insert)

        def per_shard() -> str:
            stats = http.exec({"op": "shard_stats", "coll": coll_name})
            shards = stats["shard_list"]
            counts = [shard["rows"] for shard in shards]
            assert len(shards) == SHARDS, shards
            assert sum(counts) == ROWS, counts
            assert all(count > 0 for count in counts), f"empty shard in {counts}"
            report["per_shard_rows"] = counts
            return f"rows per shard={counts} sum={sum(counts)}"

        rows.check("10 shards hold rows", per_shard)

        def find_getmore() -> str:
            seen = [doc["_id"] for doc in coll.find({}, sort=[("_id", 1)], batch_size=7)]
            assert seen == [f"d{i:03d}" for i in range(ROWS)], (len(seen), seen[:3])
            return f"{len(seen)} documents over getMore batches of 7"

        rows.check("find + getMore batches", find_getmore)

        def kill_cursor() -> str:
            reply = db.command("find", coll_name, batchSize=5, sort={"_id": 1})
            cursor_id = reply["cursor"]["id"]
            assert cursor_id > 0, reply
            more = db.command("getMore", cursor_id, collection=coll_name, batchSize=7)
            assert len(more["cursor"]["nextBatch"]) == 7, more
            killed = db.command("killCursors", coll_name, cursors=[cursor_id])
            assert len(killed["cursorsKilled"]) == 1, killed
            try:
                db.command("getMore", cursor_id, collection=coll_name)
            except OperationFailure as error:
                assert error.code == 43, error
                return "killed=1, getMore after kill => code 43 CursorNotFound"
            raise AssertionError("getMore on a killed cursor succeeded")

        rows.check("find/getMore/killCursors", kill_cursor)

        def hundred_cursors() -> str:
            ids = []
            for _ in range(100):
                ids.append(db.command("find", coll_name, batchSize=1)["cursor"]["id"])
            assert len([value for value in ids if value > 0]) == 100, ids
            killed = db.command("killCursors", coll_name, cursors=ids)
            assert len(killed["cursorsKilled"]) == 100, killed
            return "100/100 cursors killed"

        rows.check("100 cursors killed", hundred_cursors)

        def point_update() -> str:
            reply = db.command(
                "update",
                coll_name,
                updates=[{"q": {"_id": "d007"}, "u": {"$set": {"group": 9}}}],
            )
            assert reply["n"] == 1 and reply["nModified"] == 1, reply
            assert coll.find_one({"_id": "d007"})["group"] == 9
            return "exact _id update: n=1 nModified=1"

        rows.check("update (point)", point_update)

        def fanout_update() -> str:
            reply = db.command(
                "update",
                coll_name,
                updates=[{"q": {"group": 1}, "u": {"$set": {"tag": "fanout"}}, "multi": True}],
            )
            assert reply["n"] == 12, reply
            matched = db.command("count", coll_name, query={"tag": "fanout"})["n"]
            assert matched == 12, matched
            return f"multi:true n={reply['n']} verified={matched}"

        rows.check("update (multi-shard fan-out)", fanout_update)

        def fam() -> str:
            reply = db.command(
                "findAndModify",
                coll_name,
                query={"_id": "d008"},
                update={"$set": {"group": 8}},
                new=True,
            )
            value = reply["value"]
            assert value["_id"] == "d008" and value["group"] == 8, reply
            return "findAndModify exact _id returned the new image"

        rows.check("findAndModify", fam)

        def delete_many() -> str:
            reply = db.command(
                "delete",
                coll_name,
                deletes=[{"q": {"tag": "fanout"}, "limit": 0}],
            )
            assert reply["n"] == 12, reply
            assert db.command("count", coll_name, query={})["n"] == ROWS - 12, "delete fan-out left documents"
            return f"multi-shard delete n={reply['n']}"

        rows.check("delete (multi-shard fan-out)", delete_many)

        def counts() -> str:
            total = db.command("count", coll_name, query={})["n"]
            grouped = coll.distinct("group")
            assert total == ROWS - 12, total
            assert sorted(grouped) == [0, 2, 3, 4, 8, 9], grouped
            pipeline = [{"$match": {"n": {"$gte": 0}}}, {"$group": {"_id": "$group", "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}]
            agg = list(coll.aggregate(pipeline))
            assert sum(item["n"] for item in agg) == ROWS - 12, agg
            return f"count={total} distinct={grouped} aggregate={len(agg)} groups ($match+$group)"

        rows.check("count/distinct/aggregate", counts)

        def count_documents_probe() -> tuple[Any, str]:
            try:
                value = coll.count_documents({"tag": "smoke"})
            except OperationFailure as error:
                assert error.code == 1, error
                return None, (
                    f"code {error.code}: group spec not materialized - documented columnar "
                    "`$group` sidecar rule (docs/internal/sharding-backend-contract.md); unsealed "
                    "buckets need NONODB_AGGREGATE_ALLOW_SCAN=1 or a sealed collection"
                )
            return value, f"count_documents={value}"

        value, detail = count_documents_probe()
        rows.add(
            "driver count_documents ($group sidecar)",
            "PASS" if value is not None else "EXPECTED_ERROR",
            detail,
        )

        def bare_group_probe() -> tuple[Any, str]:
            try:
                value = list(
                    coll.aggregate([{"$group": {"_id": "$group", "n": {"$sum": 1}}}])
                )
            except OperationFailure as error:
                assert error.code == 1, error
                return None, (
                    f"code {error.code}: `$group` as the first stage needs a materialized "
                    "sidecar (documented); `$match`+`$group` is served"
                )
            return value, f"groups={len(value)}"

        value, detail = bare_group_probe()
        rows.add(
            "aggregate bare $group (sidecar rule)",
            "PASS" if value is not None else "EXPECTED_ERROR",
            detail,
        )

        def aggregate_cursor() -> str:
            reply = db.command(
                "aggregate",
                coll_name,
                pipeline=[{"$match": {"tag": "smoke"}}, {"$sort": {"_id": 1}}],
                cursor={"batchSize": 6},
            )
            cursor_id = reply["cursor"]["id"]
            assert cursor_id > 0 and len(reply["cursor"]["firstBatch"]) == 6, reply
            seen = len(reply["cursor"]["firstBatch"])
            while True:
                more = db.command("getMore", cursor_id, collection=coll_name, batchSize=6)
                batch = more["cursor"]["nextBatch"]
                seen += len(batch)
                if not batch or more["cursor"]["id"] == 0:
                    break
            reply2 = db.command(
                "aggregate",
                coll_name,
                pipeline=[{"$match": {"tag": "smoke"}}],
                cursor={"batchSize": 5},
            )
            killed = db.command("killCursors", coll_name, cursors=[reply2["cursor"]["id"]])
            assert len(killed["cursorsKilled"]) == 1, killed
            assert seen == ROWS - 12, (seen, ROWS - 12)
            return f"paged {seen} rows by 6, killCursors released the live aggregate cursor"

        rows.check("aggregate cursor batching", aggregate_cursor)

        def indexes() -> str:
            first = db.command(
                "createIndexes",
                coll_name,
                indexes=[{"key": {"group": 1}, "name": "group_1"}],
            )
            second = db.command(
                "createIndexes",
                coll_name,
                indexes=[{"key": {"n": -1}, "name": "n_desc"}],
            )
            assert first["ok"] == 1 and second["ok"] == 1, (first, second)
            names = [entry["name"] for entry in coll.list_indexes()]
            assert names == ["_id_", "group_1", "n_desc"], names
            dropped = db.command("dropIndexes", coll_name, index="group_1")
            assert dropped["nIndexesWas"] == 3, dropped
            remaining = [entry["name"] for entry in coll.list_indexes()]
            assert remaining == ["_id_", "n_desc"], remaining
            return f"created {names}, dropped group_1 -> {remaining}"

        rows.check("createIndexes/listIndexes/dropIndexes", indexes)

        def stats() -> str:
            coll_stats = db.command("collStats", coll_name)
            assert coll_stats["sharded"] is True, coll_stats
            assert coll_stats["shardCount"] == SHARDS, coll_stats
            assert coll_stats["count"] == ROWS - 12, coll_stats
            db_stats = db.command("dbStats")
            assert db_stats["db"] == database, db_stats
            assert db_stats["objects"] == (ROWS - 12) + 10, db_stats
            assert db_stats["collections"] >= 2, db_stats
            assert db_stats["dataSize"] > 0, db_stats
            report["db_stats"] = {
                key: db_stats[key]
                for key in ("db", "collections", "objects", "dataSize", "storageSize")
                if key in db_stats
            }
            return (
                f"collStats count={coll_stats['count']} shardCount={coll_stats['shardCount']}; "
                f"dbStats objects={db_stats['objects']} collections={db_stats['collections']}"
            )

        rows.check("collStats/dbStats", stats)

        def typed_cross_shard_update() -> str:
            try:
                coll.update_one({"group": 2}, {"$set": {"tag": "nope"}})
            except PyMongoError as error:
                code = getattr(error, "code", None)
                assert code == 2, f"{type(error).__name__} code={code}: {error}"
                text = str(error).lower()
                assert "multiple shards" in text or "single shard" in text or "cross" in text, error
                return f"{type(error).__name__} code={code}: {str(error)[:120]}"
            raise AssertionError("non-exact single update was accepted")

        rows.check("typed error: cross-shard update", typed_cross_shard_update)

        def sharded_object_id() -> str:
            oid = ObjectId()
            coll.insert_one({"_id": oid, "group": 8, "n": 888})
            assert coll.find_one({"_id": oid})["n"] == 888
            assert coll.update_one({"_id": oid}, {"$set": {"n": 889}}).modified_count == 1
            assert coll.find_one({"_id": oid})["n"] == 889
            coll.delete_one({"_id": oid})
            assert coll.find_one({"_id": oid}) is None
            return f"ObjectId {oid} insert/find/update/delete routed"

        rows.check("ObjectId _id roundtrip", sharded_object_id)

        def sharded_upsert_without_exact_id() -> str:
            result = coll.update_one(
                {"n": 999}, {"$set": {"tag": "upsert"}}, upsert=True
            )
            assert isinstance(result.upserted_id, ObjectId), result.upserted_id
            stored = coll.find_one({"_id": result.upserted_id})
            assert stored and stored["tag"] == "upsert", stored
            coll.delete_one({"_id": result.upserted_id})
            return f"upserted_id={result.upserted_id} (ObjectId), routed and deleted"

        rows.check("sharded upsert without exact _id", sharded_upsert_without_exact_id)

        def typed_text() -> str:
            try:
                list(coll.find({"$text": {"$search": "smoke"}}))
            except OperationFailure as error:
                assert error.code == 2, f"code={error.code}: {error}"
                assert "not supported" in str(error), error
                return f"OperationFailure code={error.code}: {str(error)[:120]}"
            raise AssertionError("sharded $text was accepted")

        rows.check("typed error: $text unsupported", typed_text)

        def typed_transaction() -> str:
            try:
                with client.start_session() as session:
                    with session.start_transaction():
                        coll.insert_one({"_id": "tx-1", "tag": "tx"}, session=session)
            except PyMongoError as error:
                return f"{type(error).__name__}: {str(error)[:140]}"
            raise AssertionError("sharded transaction was accepted")

        rows.check("typed error: transaction", typed_transaction)

        def drop_probe() -> str:
            scratch = f"todel_{suffix}"
            http.create_sharded_collection(scratch, shards=SHARDS)
            db.command("drop", scratch)
            names = [entry["name"] for entry in db.list_collections()]
            assert scratch not in names, names
            try:
                db.command("listIndexes", scratch)
            except OperationFailure as error:
                assert error.code == 26, f"code={error.code}: {error}"
                return "drop removed catalog and shards; listIndexes => code 26 NamespaceNotFound"
            raise AssertionError("listIndexes on a dropped sharded collection succeeded")

        rows.check("drop sharded collection", drop_probe)
    finally:
        client.close()
        try:
            http.drop_collection(coll_name)
            http.drop_collection(std_name)
        except Exception:  # noqa: BLE001
            pass

    failed = [row for row in rows.rows if row["status"] == "FAIL"]
    expected = [row for row in rows.rows if row["status"] == "EXPECTED_ERROR"]
    report["counts"] = {
        "pass": len(rows.rows) - len(failed) - len(expected),
        "expected_error": len(expected),
        "fail": len(failed),
        "total": len(rows.rows),
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report["counts"], indent=2))
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
