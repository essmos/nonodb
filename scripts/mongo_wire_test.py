#!/usr/bin/env python3
"""Smoke-test the experimental MongoDB wire listener with PyMongo.

Start the daemon with NONODB_MONGO_ADDR=127.0.0.1:37017, then run:

    python3 scripts/mongo_wire_test.py
"""

import os
import re
import sys
import uuid
from urllib.parse import quote

from bson import Int64, ObjectId
from bson.regex import Regex
from pymongo import MongoClient, ReturnDocument
from pymongo.errors import DuplicateKeyError, OperationFailure
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern


def expect_refusal(label: str, operation, message: str) -> None:
    """Assert a documented sharded typed refusal (MongoDB code 2/BadValue).

    MongoDB-style text indexes/$text are refused on sharded collections (the
    documented `sharded: <op> not supported (search)` shape).
    """
    try:
        operation()
    except OperationFailure as error:
        assert error.code == 2, (label, error)
        assert message in str(error), (label, error)
        return
    raise AssertionError(f"{label} was accepted")


def main() -> int:
    url = os.environ.get(
        "NONODB_MONGO_URL", "mongodb://127.0.0.1:37017/?directConnection=true"
    )
    username = os.environ.get("NONODB_MONGO_USERNAME")
    password = os.environ.get("NONODB_MONGO_PASSWORD")
    if username and password and "@" not in url.split("://", 1)[-1]:
        credentials = f"{quote(username, safe='')}:{quote(password, safe='')}@"
        url = url.replace("://", f"://{credentials}", 1)
        auth_source = os.environ.get("NONODB_MONGO_AUTH_SOURCE", "admin")
        url += ("&" if "?" in url else "?") + f"authSource={auth_source}"
    if os.environ.get("NONODB_MONGO_TLS", "").lower() in ("1", "true", "yes") and "tls=" not in url:
        url += "&tls=true&tlsAllowInvalidCertificates=true"
    options = {"serverSelectionTimeoutMS": 3000}
    mechanism = os.environ.get("NONODB_MONGO_AUTH_MECHANISM")
    if mechanism:
        options["authMechanism"] = mechanism
    client = MongoClient(url, **options)
    db = client.mongo_wire_smoke
    coll = db[f"items_{os.getpid()}"]
    try:
        client.admin.command("ping")
        # Sharded collections accept explicit and driver-generated ObjectIds.
        # Mixed string/ObjectId collections keep BSON sort order (strings
        # before ObjectIds), and point/`$in` filters route by ObjectId.
        oid_coll = db[f"oid_smoke_{os.getpid()}"]
        auto_oid = oid_coll.insert_one({"kind": "auto", "v": 1}).inserted_id
        assert isinstance(auto_oid, ObjectId), auto_oid
        assert oid_coll.find_one({"_id": auto_oid})["v"] == 1
        explicit_oid = ObjectId("000000000000000000000001")
        largest_oid = ObjectId("ffffffffffffffffffffffff")
        assert (
            oid_coll.insert_one(
                {"_id": explicit_oid, "kind": "explicit", "v": 2}
            ).inserted_id
            == explicit_oid
        )
        mixed = oid_coll.insert_many(
            [
                {"_id": "mixed-string", "kind": "string", "v": 0},
                {"_id": largest_oid, "kind": "largest", "v": 3},
            ]
        )
        assert mixed.inserted_ids == ["mixed-string", largest_oid]
        ordered_ids = [
            doc["_id"]
            for doc in oid_coll.find(
                {"kind": {"$in": ["string", "explicit", "largest"]}},
                sort=[("_id", 1)],
            )
        ]
        assert ordered_ids == ["mixed-string", explicit_oid, largest_oid], ordered_ids
        in_ids = [
            doc["_id"]
            for doc in oid_coll.find(
                {"_id": {"$in": ["mixed-string", largest_oid]}}, sort=[("_id", 1)]
            )
        ]
        assert in_ids == ["mixed-string", largest_oid], in_ids
        assert oid_coll.update_one(
            {"_id": explicit_oid}, {"$set": {"v": 22}}
        ).modified_count == 1
        assert oid_coll.find_one({"_id": explicit_oid})["v"] == 22
        unanchored_oid = oid_coll.update_one(
            {"kind": "unanchored"}, {"$set": {"v": 7}}, upsert=True
        ).upserted_id
        assert isinstance(unanchored_oid, ObjectId), unanchored_oid
        assert oid_coll.find_one({"_id": unanchored_oid})["v"] == 7
        fam_auto = oid_coll.find_one_and_update(
            {"kind": "fam-auto"},
            {"$set": {"v": 8}},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
        assert isinstance(fam_auto["_id"], ObjectId), fam_auto
        assert oid_coll.delete_one({"_id": explicit_oid}).deleted_count == 1
        assert oid_coll.find_one({"_id": explicit_oid}) is None
        inserted = coll.insert_many(
            [
                {"_id": f"item-{i}", "i": i, "group": "smoke", "tags": ["a", "b"]}
                for i in range(10)
            ]
        )
        assert inserted.inserted_ids == [f"item-{i}" for i in range(10)]
        assert coll.count_documents({}) == 10
        try:
            coll.insert_one({"_id": inserted.inserted_ids[0]})
        except OperationFailure as error:
            assert error.code == 11000, error
        else:
            raise AssertionError("duplicate _id was accepted")

        # A sharded insert batch is one transaction per shard. With the
        # implicit one-shard catalog a duplicate `_id` aborts the whole local
        # batch with `duplicate_key`, unlike MongoDB's ordered partial insert.
        # Assert the documented sharded shape explicitly for both `ordered`
        # values instead of expecting MongoDB's partial-insert counts.
        for ordered in (True, False):
            batch = db[f"batch_{ordered}_{os.getpid()}"]
            batch.insert_one({"_id": "batch-a"})
            try:
                batch.insert_many(
                    [{"_id": "batch-b"}, {"_id": "batch-a"}, {"_id": "batch-c"}],
                    ordered=ordered,
                )
            except DuplicateKeyError as error:
                assert error.code == 11000, error
            else:
                raise AssertionError("duplicate batch _id was accepted")
            assert sorted(doc["_id"] for doc in batch.find({})) == ["batch-a"]
        for label, command, expected_code in [
            (
                "namespace not found",
                {"listIndexes": f"missing_{uuid.uuid4().hex[:8]}"},
                26,
            ),
            (
                "cursor not found",
                {
                    "getMore": Int64(9_223_372_036_854_775_000),
                    "collection": coll.name,
                },
                43,
            ),
            (
                "unknown command",
                {"definitelyUnknownCommand": 1},
                59,
            ),
        ]:
            try:
                db.command(command)
            except OperationFailure as error:
                assert error.code == expected_code, (label, error)
            else:
                raise AssertionError(f"{label} was accepted")
        assert coll.count_documents({"group": "smoke"}) == 10
        assert coll.estimated_document_count() == 10
        assert db.command(
            {
                "count": coll.name,
                "query": {"group": "smoke"},
                "skip": 3,
                "limit": 4,
            }
        )["n"] == 4
        assert db.command(
            {"count": coll.name, "query": {"group": "smoke"}, "skip": 8}
        )["n"] == 2
        assert sorted(coll.distinct("tags")) == ["a", "b"]
        assert sorted(
            db.command(
                {
                    "distinct": coll.name,
                    "key": "tags",
                    "maxTimeMS": 5000,
                }
            )["values"]
        ) == ["a", "b"]
        streamed = list(
            coll.aggregate(
                [{"$match": {"group": "smoke"}}, {"$project": {"i": 1}}],
                batchSize=3,
            )
        )
        assert len(streamed) == 10
        grouped = list(
            coll.aggregate(
                [{"$group": {"_id": "$group", "n": {"$sum": 1}}}],
                batchSize=1,
            )
        )
        assert grouped == [{"_id": "smoke", "n": 10}]
        assert [
            item["name"]
            for item in db.list_collections(filter={"name": coll.name})
        ] == [coll.name]
        assert [
            item["name"]
            for item in client.list_databases(
                filter={"name": db.name}, nameOnly=True
            )
        ] == [db.name]

        upsert_coll = db[f"upsert_smoke_{os.getpid()}"]
        # A sharded upsert without an exact `_id` generates an ObjectId first
        # and routes to that id's shard; a filter `_id` is preserved. Exercise
        # every supported upsert shape, including an exact ObjectId.
        unanchored = upsert_coll.update_one(
            {"key": "unanchored"}, {"$set": {"n": 0}}, upsert=True
        )
        assert isinstance(unanchored.upserted_id, ObjectId), unanchored.upserted_id
        assert upsert_coll.find_one({"_id": unanchored.upserted_id})["n"] == 0
        exact_oid = ObjectId("0000000000000000000000aa")
        oid_upsert = upsert_coll.update_one(
            {"_id": exact_oid}, {"$set": {"key": "oid", "n": 6}}, upsert=True
        )
        assert oid_upsert.upserted_id == exact_oid, oid_upsert.upserted_id
        assert upsert_coll.find_one({"_id": exact_oid})["n"] == 6
        fam_auto = upsert_coll.find_one_and_update(
            {"key": "fam-auto"},
            {"$set": {"n": 7}},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
        assert isinstance(fam_auto["_id"], ObjectId), fam_auto["_id"]
        generated = upsert_coll.update_one(
            {"_id": "generated", "key": "generated"},
            {"$set": {"n": 1}},
            upsert=True,
        )
        assert generated.upserted_id == "generated", generated.upserted_id
        generated_doc = upsert_coll.find_one({"_id": "generated"})
        assert generated_doc["_id"] == generated.upserted_id
        explicit = upsert_coll.update_one(
            {"_id": "explicit"},
            {"$setOnInsert": {"key": "explicit"}, "$set": {"n": 2}},
            upsert=True,
        )
        assert explicit.upserted_id == "explicit"
        asserted = upsert_coll.find_one_and_update(
            {"_id": "fam"},
            {"$set": {"key": "fam", "n": 3}},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
        assert asserted["_id"] == "fam", asserted["_id"]
        pipeline = upsert_coll.update_one(
            {"_id": "pipeline"},
            [{"$set": {"key": "pipeline", "n": 4}}],
            upsert=True,
        )
        assert pipeline.upserted_id == "pipeline", pipeline.upserted_id
        replacement = upsert_coll.replace_one(
            {"_id": "replacement"}, {"key": "replacement", "n": 5}, upsert=True
        )
        assert replacement.upserted_id == "replacement", replacement.upserted_id

        regex_coll = db[f"regex_smoke_{os.getpid()}"]
        regex_coll.insert_many(
            [{"_id": "abc", "name": "abc"}, {"_id": "xyz", "name": "xyz"}]
        )
        assert regex_coll.find_one({"name": re.compile("^a")})["name"] == "abc"
        assert regex_coll.find_one({"name": {"$regex": re.compile("^a")}})[
            "name"
        ] == "abc"
        assert regex_coll.count_documents({"name": re.compile("^a")}) == 1
        assert [
            doc["name"]
            for doc in regex_coll.find({"name": {"$in": [re.compile("^x")]}})
        ] == ["xyz"]
        assert [
            doc["name"]
            for doc in regex_coll.aggregate(
                [{"$match": {"name": re.compile("^a")}}]
            )
        ] == ["abc"]
        assert [
            item["name"]
            for item in db.list_collections(filter={"name": re.compile("^regex_smoke_")})
        ] == [regex_coll.name]

        # BSON regex values are storable data. A direct regex literal remains a
        # string predicate; $eq compares the stored pattern.
        regex_coll.insert_one({"_id": "stored", "name": re.compile("^a", re.I)})
        stored = regex_coll.find_one({"_id": "stored"})["name"]
        assert isinstance(stored, Regex), stored
        assert stored.pattern == "^a" and stored.flags & re.I, stored
        assert regex_coll.find_one(
            {"name": {"$eq": re.compile("^a", re.I)}}
        )["_id"] == "stored"
        assert [doc["_id"] for doc in regex_coll.find({"name": {"$type": "regex"}})] == [
            "stored"
        ]
        regex_coll.update_one(
            {"_id": "stored"}, {"$set": {"name": re.compile("^b", re.M)}}
        )
        updated_regex = regex_coll.find_one({"_id": "stored"})["name"]
        assert updated_regex.pattern == "^b" and updated_regex.flags & re.M, updated_regex
        assert regex_coll.find_one({"name": {"$regex": "^b"}}) is None

        for label, operation in [
            ("collation", lambda: list(coll.find({}, collation={"locale": "en"}))),
            (
                "bypassDocumentValidation",
                lambda: coll.insert_one(
                    {"_id": "unsupported-bypass", "unsupported": True},
                    bypass_document_validation=True,
                ),
            ),
            (
                "aggregate cursor option",
                lambda: db.command(
                    {
                        "aggregate": coll.name,
                        "pipeline": [],
                        "cursor": {"collation": {}},
                    }
                ),
            ),
            (
                "writeConcern majority",
                lambda: coll.with_options(
                    write_concern=WriteConcern("majority")
                ).insert_one({"_id": "unsupported-write-concern", "unsupported": True}),
            ),
            (
                "readConcern snapshot",
                lambda: coll.with_options(
                    read_concern=ReadConcern("snapshot")
                ).find_one({}),
            ),
        ]:
            try:
                operation()
            except OperationFailure as error:
                assert error.code == 2, (label, error)
            else:
                raise AssertionError(f"unsupported option was accepted: {label}")

        updated = coll.update_one(
            {"_id": inserted.inserted_ids[0]}, {"$set": {"i": 100}}
        )
        assert updated.matched_count == 1
        assert updated.modified_count == 1
        assert coll.find_one({"_id": inserted.inserted_ids[0]})["i"] == 100
        assert coll.update_many({"group": "smoke"}, {"$inc": {"i": 1}}).modified_count == 10

        coll.insert_one({"_id": "fm", "n": 1})
        changed = coll.find_one_and_update(
            {"_id": "fm"}, {"$inc": {"n": 1}}, return_document=ReturnDocument.AFTER
        )
        assert changed["n"] == 2
        assert coll.find_one_and_delete({"_id": "fm"})["n"] == 2

        sort_coll = db[f"sort_smoke_{os.getpid()}"]
        sort_coll.insert_many(
            [{"_id": f"sort-{i}", "n": i, "m": i % 2} for i in range(7)]
        )
        assert [doc["n"] for doc in sort_coll.find({}, sort=[("n", -1)], batch_size=2)] == [
            6,
            5,
            4,
            3,
            2,
            1,
            0,
        ]
        assert [
            doc["n"]
            for doc in sort_coll.find(
                {}, sort=[("m", 1), ("n", -1)], skip=1, limit=4, batch_size=2
            )
        ] == [4, 2, 0, 5]
        sort_coll.drop()

        ddl_name = f"ddl_smoke_{uuid.uuid4().hex[:8]}"
        ddl = db.create_collection(ddl_name)
        assert ddl_name in db.list_collection_names()
        ddl.insert_one({"_id": "ddl", "ddl": True})
        assert ddl.count_documents({}) == 1
        ddl.drop()
        assert ddl_name not in db.list_collection_names()
        assert db.name in client.list_database_names()

        dropdb_name = f"dropdb_smoke_{uuid.uuid4().hex[:8]}"
        dropdb = client[dropdb_name]
        dropdb.items.insert_one({"_id": "drop", "drop": True})
        assert dropdb_name in client.list_database_names()
        client.drop_database(dropdb_name)
        assert dropdb_name not in client.list_database_names()

        assert coll.create_index("group") == "group_1"
        index_names = [index["name"] for index in coll.list_indexes()]
        assert "group_1" in index_names
        custom_name = "custom_group_n"
        assert (
            coll.create_index([("group", 1), ("i", -1)], name=custom_name)
            == custom_name
        )
        custom = next(
            index for index in coll.list_indexes() if index["name"] == custom_name
        )
        assert list(custom["key"].items()) == [("group", 1), ("i", -1)]
        assert (
            db.command(
                {"dropIndexes": coll.name, "index": {"group": 1, "i": -1}}
            )["ok"]
            == 1.0
        )
        assert custom_name not in [
            index["name"] for index in coll.list_indexes()
        ]
        assert db.command({"dropIndexes": coll.name, "index": "group_1"})["ok"] == 1.0

        text_coll = db[f"text_smoke_{uuid.uuid4().hex[:8]}"]
        text_coll.insert_many(
            [
                {"_id": "t1", "n": 1, "title": "Alpha beta", "body": "gamma delta"},
                {"_id": "t2", "n": 2, "title": "Alpha", "body": "beta gamma"},
                {"_id": "t3", "n": 3, "title": "Delta", "body": "epsilon"},
                {"_id": "t4", "n": 4, "title": "alpha beta gamma", "body": "delta"},
            ]
        )
        assert text_coll.count_documents({}) == 4
        # MongoDB-style text indexes and `$text` are a documented typed
        # refusal on sharded collections. Use the native search API or the
        # supported `$search` aggregate stages instead (docs/mongodb-
        # compatibility.md). Assert every advertised refusal surface; never
        # silently skip it.
        expect_refusal(
            "sharded text index",
            lambda: text_coll.create_index(
                [("title", "text")], default_language="none"
            ),
            "sharded: createIndexes not supported (search)",
        )
        expect_refusal(
            "sharded $text find",
            lambda: list(text_coll.find({"$text": {"$search": "alpha"}})),
            "sharded: find not supported (search)",
        )
        expect_refusal(
            "sharded $text count",
            lambda: db.command(
                {
                    "count": text_coll.name,
                    "query": {"$text": {"$search": "alpha"}, "n": {"$gte": 2}},
                }
            ),
            "sharded: count not supported (search)",
        )
        expect_refusal(
            "sharded $text distinct",
            lambda: db.command(
                {
                    "distinct": text_coll.name,
                    "key": "n",
                    "query": {"$text": {"$search": "alpha"}},
                }
            ),
            "sharded: distinct not supported (search)",
        )
        expect_refusal(
            "sharded $text aggregate",
            lambda: list(
                text_coll.aggregate(
                    [
                        {"$match": {"$text": {"$search": "alpha"}}},
                        {"$project": {"_id": 0, "n": 1}},
                    ]
                )
            ),
            "sharded: aggregate not supported (search)",
        )
        text_coll.drop()

        # This collection is the implicit one-shard catalog: a single delete
        # without an exact `_id` has one possible store, so it deletes the
        # first match (single-store semantics). The multi-shard refusal for
        # the same shape is covered by the daemon unit tests.
        assert coll.delete_one({"group": "smoke"}).deleted_count == 1
        remaining = sorted(doc["_id"] for doc in coll.find({"group": "smoke"}))
        assert len(remaining) == 9
        assert coll.delete_one({"_id": remaining[0]}).deleted_count == 1
        assert coll.delete_many({"group": "smoke"}).deleted_count == 8
        rows = list(
            coll.aggregate(
                [{"$match": {}}, {"$group": {"_id": "$group", "n": {"$sum": 1}}}]
            )
        )
        assert rows == []
        print("mongo wire smoke test: ok")
        return 0
    finally:
        client.close()


if __name__ == "__main__":
    sys.exit(main())
