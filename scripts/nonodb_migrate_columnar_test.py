#!/usr/bin/env python3
"""Unit test for columnar target creation in scripts/nonodb-migrate.py."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

from bson import ObjectId

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location(
    "nonodb_migrate", ROOT / "scripts" / "nonodb-migrate.py"
)
migrate = importlib.util.module_from_spec(spec)
assert spec.loader is not None
sys.modules[spec.name] = migrate
spec.loader.exec_module(migrate)


class Cursor(list):
    def sort(self, _spec):
        return self

    def batch_size(self, _size):
        return self

    def close(self):
        pass


class SourceCollection:
    name = "docs"

    def __init__(self, docs):
        self.docs = docs

    def find(self, _filter):
        return Cursor(self.docs)

    def count_documents(self, _filter):
        return len(self.docs)


class Source(dict):
    def __init__(self, docs, name="docs"):
        super().__init__({name: SourceCollection(docs)})


class TargetCollection:
    def __init__(self, db):
        self.db = db

    def insert_many(self, docs, request_id=None):
        self.db.docs.extend(docs)
        return [doc.get("_id") for doc in docs]

    def count(self):
        return len(self.db.docs)

    def find(self, _filter, sort=None):
        return sorted(self.db.docs, key=lambda doc: doc.get("_id", ""))

    def find_cursor(self, sort=None, batch_size=None, **_kwargs):
        return Cursor(sorted(self.db.docs, key=lambda doc: doc.get("_id", "")))

    def create_indexes(self, _indexes):
        return []

    def create_index(self, **_kwargs):
        return True


class TargetDB:
    def __init__(self, sharded=False):
        self.created = []
        self.docs = []
        self.ttl = None
        self.requests = []
        self.sharded = sharded

    def collections(self):
        return []

    def collection_info(self, _name):
        return None

    def exec(self, payload):
        self.requests.append(payload)
        if payload.get("op") == "create_collection":
            self.created.append((payload["coll"], dict(payload)))
            return {"ok": True, "sharded": self.sharded}
        return {"ok": True}

    def set_collection_ttl(self, name, ttl):
        self.ttl = (name, ttl)

    def collection(self, _name):
        return TargetCollection(self)


def main() -> int:
    docs = [{"_id": "a", "v": 1}, {"_id": "b", "v": 2}]
    target = TargetDB()
    plan = migrate.CollectionPlan(name="docs")
    migrate.copy_collection(
        Source(docs),
        target,
        plan,
        batch_size=10,
        max_bytes=1_000_000,
        drop=False,
        profile="columnar",
        columnar={"bucket_max_docs": 64, "compression": "max"},
    )
    assert len(target.created) == 1, target.created
    created_name, created_payload = target.created[0]
    assert created_name == "docs", target.created
    assert created_payload.get("profile") == "columnar", created_payload
    assert created_payload.get("columnar") == {
        "bucket_max_docs": 64,
        "compression": "max",
    }, created_payload
    assert target.docs == docs
    assert plan.count == 2

    target = TargetDB()
    plan = migrate.CollectionPlan(name="docs", ttl_seconds=60)
    migrate.copy_collection(
        Source(docs),
        target,
        plan,
        batch_size=10,
        max_bytes=1_000_000,
        drop=False,
        profile="columnar",
        columnar={"compression": "balanced"},
    )
    assert target.created[0][1].get("ttl_seconds") == 60, target.created

    # A sharded target converts ObjectId `_id` to 24-hex by default; opt-in
    # preservation keeps `{"$oid": ...}` so reference fields stay aligned.
    source_oid = ObjectId("64b64c000000000000000001")
    oid = {"$oid": "64b64c000000000000000001"}
    oid_docs = [{"_id": source_oid, "ref": source_oid, "v": 1}]
    default_target = TargetDB(sharded=True)
    default_plan = migrate.CollectionPlan(name="docs")
    migrate.copy_collection(
        Source(oid_docs),
        default_target,
        default_plan,
        batch_size=10,
        max_bytes=1_000_000,
        drop=False,
        profile="columnar",
        columnar=None,
    )
    assert default_target.docs[0]["_id"] == "64b64c000000000000000001", default_target.docs
    assert default_target.docs[0]["ref"] == oid, default_target.docs

    preserved_target = TargetDB(sharded=True)
    preserved_plan = migrate.CollectionPlan(name="docs")
    migrate.copy_collection(
        Source(oid_docs),
        preserved_target,
        preserved_plan,
        batch_size=10,
        max_bytes=1_000_000,
        drop=False,
        profile="columnar",
        columnar=None,
        preserve_object_ids=True,
    )
    assert preserved_target.docs[0]["_id"] == oid, preserved_target.docs
    assert preserved_target.docs[0]["ref"] == oid, preserved_target.docs

    # Time-series targets only accept string `_id`: ObjectId ids are converted
    # on a single-store time-series target too, not only on sharded targets.
    ts_docs = [{"_id": source_oid, "ref": source_oid, "t": 1_700_000_000_000, "m": "a"}]
    ts_target = TargetDB(sharded=False)
    ts_plan = migrate.CollectionPlan(
        name="events", timeseries={"timeField": "t", "metaField": "m"}
    )
    migrate.copy_collection(
        Source(ts_docs, "events"),
        ts_target,
        ts_plan,
        batch_size=10,
        max_bytes=1_000_000,
        drop=False,
        profile="columnar",
        columnar=None,
        sharded=None,
    )
    assert ts_target.docs[0]["_id"] == "64b64c000000000000000001", ts_target.docs
    assert ts_target.docs[0]["ref"] == oid, ts_target.docs

    # Preserving ObjectId `_id` is refused for time-series before creating the
    # target or copying any document.
    refused_target = TargetDB(sharded=False)
    refused_plan = migrate.CollectionPlan(
        name="events_preserve", timeseries={"timeField": "t", "metaField": "m"}
    )
    try:
        migrate.copy_collection(
            Source(ts_docs, "events_preserve"),
            refused_target,
            refused_plan,
            batch_size=10,
            max_bytes=1_000_000,
            drop=False,
            profile="columnar",
            columnar=None,
            sharded=None,
            preserve_object_ids=True,
        )
    except migrate.MigrationFailure as exc:
        assert "time-series" in str(exc) and "preserve-object-ids" in str(exc), exc
    else:
        raise AssertionError("time-series preserve_object_ids was accepted")
    assert refused_target.created == [], refused_target.created
    assert refused_target.docs == [], refused_target.docs

    # Resume checkpoints record target options and refuse a mismatched run.
    sharded = {"shards": 3, "shard_key": "hash"}
    state = migrate.new_resume_state(True, sharded)
    assert state["options"] == {
        "preserve_object_ids": True,
        "sharded": sharded,
    }, state
    migrate.validate_resume_options(state, preserve_object_ids=True, sharded=sharded)
    for kwargs in (
        {"preserve_object_ids": False, "sharded": sharded},
        {"preserve_object_ids": True, "sharded": None},
    ):
        try:
            migrate.validate_resume_options(state, **kwargs)
        except migrate.MigrationFailure as exc:
            assert "resume checkpoint" in str(exc), exc
        else:
            raise AssertionError(f"resume mismatch accepted: {kwargs}")
    legacy = {"version": 1, "collections": {"docs": {"complete": True}}}
    try:
        migrate.validate_resume_options(
            legacy, preserve_object_ids=False, sharded=None
        )
    except migrate.MigrationFailure as exc:
        assert "missing target options" in str(exc), exc
    else:
        raise AssertionError("legacy checkpoint without options accepted")

    print("columnar migration unit test OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
