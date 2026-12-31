#!/usr/bin/env python3
"""T21 migration acceptance that does not need a live MongoDB.

Starts a real daemon and covers the sharded half of the migration contract:

1. NDJSON + manifest -> a sharded collection: exact count, content checksum,
   per-shard rows, even partitioning, and `--verify`.
2. Interruption at 60% and `--resume`: no duplicates, exact count, checksum.
3. One bad record: the report points at the line and the routing shard;
   `on_error: continue` keeps going, `on_error: stop` stops.
4. A native time-series collection imported as a sharded time-series target.
5. `nonodb-migrate.py`'s copy path against an in-memory source shim: sharded
   target, checksum, per-shard rows, `_id` resume, typed unique-index
   rejection, and a sharded time-series target.

The live-MongoDB half (real PyMongo source, source TTL/index discovery) is
NOT_RUN here; see the T21 deployment note for the exact reason.

    cargo build -p nonodb-daemon
    python3 scripts/t21_migration_test.py

Set `NONODB_DAEMON` to use a binary outside `target/debug/`.
"""

from __future__ import annotations

import importlib.util
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from bson import Decimal128, ObjectId

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))
sys.path.insert(0, str(ROOT / "scripts"))

from nonodb import NonoDB  # noqa: E402
from migration_common import ContentChecksum  # noqa: E402

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
IMPORT = ROOT / "scripts" / "import_manifest.py"


def _load_migrate_module():
    spec = importlib.util.spec_from_file_location(
        "nonodb_migrate", ROOT / "scripts" / "nonodb-migrate.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["nonodb_migrate"] = module
    spec.loader.exec_module(module)
    return module


def wait_for_socket(path: Path, proc: subprocess.Popen[bytes], timeout: float = 20.0) -> None:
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
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=15)


def write_ndjson(path: Path, docs: list[dict]) -> None:
    with path.open("w", encoding="utf-8") as handle:
        for doc in docs:
            handle.write(json.dumps(doc, separators=(",", ":")) + "\n")


def run_import(manifest: Path, socket: str, *extra: str, check: bool = True):
    command = [
        sys.executable,
        str(IMPORT),
        str(manifest),
        "--socket",
        socket,
        *extra,
    ]
    result = subprocess.run(command, capture_output=True, text=True)
    if check and result.returncode != 0:
        raise AssertionError(
            f"import failed ({result.returncode})\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}"
        )
    return result


def scan_ids(collection) -> list[str]:
    cursor = collection.find_cursor(sort=[("_id", 1)], batch_size=1000)
    return [doc["_id"] for doc in cursor]


def manifest_for(
    tmp: Path, collections: list[dict], name: str = "manifest.json", **extra
) -> Path:
    path = tmp / name
    path.write_text(
        json.dumps({"version": 1, "collections": collections, **extra}, indent=2) + "\n"
    )
    return path


def scenario_sharded_import(tmp: Path, socket: str) -> None:
    count = 10_000
    docs = [
        {"_id": f"id-{index:06d}", "n": index, "bucket": f"b{index % 97}"}
        for index in range(count)
    ]
    write_ndjson(tmp / "docs.jsonl", docs)
    manifest = manifest_for(
        tmp,
        [
            {
                "name": "docs",
                "file": "docs.jsonl",
                "sharded": {"shards": 4, "shard_key": "hash"},
            }
        ],
        name="docs-manifest.json",
    )
    run_import(manifest, socket, "--dry-run", "--update-manifest")
    updated = json.loads(manifest.read_text())
    entry = updated["collections"][0]
    assert entry["count"] == count, entry
    assert len(entry["sha256"]) == 64, entry

    report_path = tmp / "report.json"
    run_import(manifest, socket, "--batch-size", "200", "--report", str(report_path))
    report = json.loads(report_path.read_text())
    result = report["collections"][0]
    assert result["sharded"] is True, result
    assert result["documents"] == count, result
    assert result["shard_rows_total"] == count, result
    assert result["evenness"]["max_deviation_pct"] <= 10.0, result["evenness"]
    assert len(result["shards"]) == 4, result["shards"]
    assert all(row["rows"] > 0 for row in result["shards"]), result["shards"]
    assert report["errors"] == 0, report

    db = NonoDB(socket, cache_ttl=0.0)
    try:
        info = db.collection_info("docs")
        assert info is not None and info["sharded"] is True, info
        assert info["shard_count"] == 4, info
        assert db.collection("docs").count() == count
        assert len(scan_ids(db.collection("docs"))) == count
    finally:
        db.close()

    verify_path = tmp / "verify.json"
    run_import(manifest, socket, "--verify", "--report", str(verify_path))
    verified = json.loads(verify_path.read_text())
    assert verified["ok"] is True, verified
    assert verified["collections"][0]["target_sha256"] == entry["sha256"]
    print("  sharded import: 10000 docs / 4 shards, exact count + checksum, even <=10%: ok")


def scenario_resume(tmp: Path, socket: str) -> None:
    count = 10_000
    docs = [{"_id": f"resume-{index:06d}", "n": index} for index in range(count)]
    write_ndjson(tmp / "resume.jsonl", docs)
    manifest = manifest_for(
        tmp,
        [
            {
                "name": "resume",
                "file": "resume.jsonl",
                "sharded": {"shards": 4, "shard_key": "hash"},
            }
        ],
        name="resume-manifest.json",
    )
    run_import(manifest, socket, "--dry-run", "--update-manifest")

    log = tmp / "resume-import.log"
    command = [
        sys.executable,
        str(IMPORT),
        str(manifest),
        "--socket",
        socket,
        "--batch-size",
        "50",
        "--progress-every",
        "0",
    ]
    with log.open("wb") as handle:
        proc = subprocess.Popen(command, stdout=handle, stderr=subprocess.STDOUT)
        state_path = manifest.with_suffix(manifest.suffix + ".state.json")
        deadline = time.monotonic() + 120
        lines_done = 0
        while time.monotonic() < deadline:
            if state_path.exists():
                try:
                    state = json.loads(state_path.read_text())
                    lines_done = (
                        state.get("collections", {})
                        .get("resume", {})
                        .get("lines_done", 0)
                    )
                except ValueError:
                    lines_done = 0
                if lines_done >= count * 0.6:
                    break
            if proc.poll() is not None:
                break
            time.sleep(0.02)
        assert lines_done >= count * 0.6, (
            f"interruption never reached 60% (state lines_done={lines_done})"
        )
        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=20)

    run_import(manifest, socket, "--batch-size", "50", "--resume")
    db = NonoDB(socket, cache_ttl=0.0)
    try:
        collection = db.collection("resume")
        assert collection.count() == count, collection.count()
        ids = scan_ids(collection)
        assert len(ids) == count, len(ids)
        assert len(set(ids)) == count, "duplicate _id after resume"
    finally:
        db.close()
    run_import(manifest, socket, "--verify")
    print(
        f"  interruption at {lines_done} lines (>=60%) then resume: "
        f"{count} docs, no duplicates, verify ok"
    )


def scenario_bad_record(tmp: Path, socket: str) -> None:
    write_ndjson(
        tmp / "bad.jsonl",
        [
            {"_id": "a", "n": 1},
            {"_id": "b", "n": 2},
            {"_id": "a", "n": 99},
            {"_id": "c", "n": 3},
        ],
    )
    continue_manifest = manifest_for(
        tmp,
        [
            {
                "name": "bad_continue",
                "file": "bad.jsonl",
                "sharded": {"shards": 2, "shard_key": "hash"},
            }
        ],
        name="bad-continue-manifest.json",
        on_error="continue",
    )
    report_path = tmp / "bad-continue.json"
    result = run_import(
        continue_manifest, socket, "--batch-size", "50", "--report", str(report_path)
    )
    assert result.returncode == 0, result.stderr
    report = json.loads(report_path.read_text())
    errors = report["collections"][0]["errors"]
    assert len(errors) == 1, errors
    assert errors[0]["line"] == 3, errors[0]
    assert errors[0]["code"] == "duplicate_key", errors[0]
    assert isinstance(errors[0]["shard"], int), errors[0]
    db = NonoDB(socket, cache_ttl=0.0)
    try:
        assert db.collection("bad_continue").count() == 3
    finally:
        db.close()

    stop_manifest = manifest_for(
        tmp,
        [
            {
                "name": "bad_stop",
                "file": "bad.jsonl",
                "sharded": {"shards": 2, "shard_key": "hash"},
            }
        ],
        name="bad-stop-manifest.json",
        on_error="stop",
    )
    stop_report = tmp / "bad-stop.json"
    result = run_import(
        stop_manifest, socket, "--batch-size", "50", "--report", str(stop_report), check=False
    )
    assert result.returncode == 1, result
    assert "line 3" in result.stderr, result.stderr
    stopped = json.loads(stop_report.read_text())
    assert stopped["ok"] is False, stopped
    assert stopped["errors"][0]["line"] == 3, stopped["errors"]
    print("  bad record: report names line 3 + shard; continue keeps going, stop stops: ok")


def scenario_timeseries(tmp: Path, socket: str) -> None:
    docs = []
    for index in range(400):
        day = 1 if index % 2 == 0 else 2
        docs.append(
            {
                "_id": f"ts-{index:04d}",
                "t": {"$date": f"2024-01-{day:02d}T00:00:{index % 60:02d}Z"},
                "m": f"m{index % 5}",
                "v": index,
            }
        )
    write_ndjson(tmp / "ts.jsonl", docs)
    manifest = manifest_for(
        tmp,
        [
            {
                "name": "ts",
                "file": "ts.jsonl",
                "timeseries": {"timeField": "t", "metaField": "m"},
                "sharded": {"shards": 2, "shard_key": "hash"},
            }
        ],
        name="ts-manifest.json",
    )
    run_import(manifest, socket, "--batch-size", "100")
    db = NonoDB(socket, cache_ttl=0.0)
    try:
        info = db.collection_info("ts")
        assert info is not None and info["sharded"] is True, info
        assert info["profile"] == "timeseries", info
        settings = db.exec({"op": "get_collection_timeseries", "coll": "ts"})["timeseries"]
        meta = settings.get("metaField", settings.get("meta_field"))
        time_field = settings.get("timeField", settings.get("time_field"))
        assert meta == "m" and time_field == "t", settings
        assert db.collection("ts").count() == len(docs)
        cutoff = int(datetime(2024, 1, 2, tzinfo=timezone.utc).timestamp() * 1000)
        db.exec({"op": "retain_timeseries", "coll": "ts", "before": cutoff})
        remaining = db.collection("ts").count()
        assert remaining == len(docs) // 2, (remaining, len(docs))
    finally:
        db.close()
    print("  sharded time-series: native settings, count, per-shard retention: ok")


class FakeCursor:
    def __init__(self, docs: list[dict]):
        self._docs = list(docs)

    def sort(self, keys):
        if keys and keys[0][0] == "_id":
            self._docs.sort(key=lambda doc: doc["_id"])
        return self

    def batch_size(self, _size):
        return self

    def __iter__(self):
        return iter(self._docs)

    def close(self):
        pass


class FakeCollection:
    def __init__(self, name: str, docs: list[dict]):
        self.name = name
        self.docs = docs

    def find(self, query):
        rows = self.docs
        bound = query.get("_id", {}).get("$gt") if isinstance(query.get("_id"), dict) else None
        if bound is not None:
            rows = [doc for doc in rows if doc["_id"] > bound]
        return FakeCursor(rows)

    def count_documents(self, _query):
        return len(self.docs)


class FakeSource:
    def __init__(self, collections: dict[str, FakeCollection]):
        self._collections = collections

    def __getitem__(self, name):
        return self._collections[name]


def fake_plan(migrate, name: str, *, timeseries=None, indexes=None):
    return migrate.CollectionPlan(
        name=name,
        timeseries=timeseries,
        indexes=list(indexes or []),
    )


def scenario_copy_path(tmp: Path, socket: str) -> None:
    migrate = _load_migrate_module()
    db = NonoDB(socket, cache_ttl=0.0)
    try:
        count = 2000
        docs = [
            {
                "_id": ObjectId(f"{index + 1:024x}"),
                "email": f"u{index}@example.test",
                "created_at": datetime(2024, 1, 1, tzinfo=timezone.utc),
                "amount": Decimal128(f"{index}.50"),
            }
            for index in range(count)
        ]
        source = FakeSource({"orders": FakeCollection("orders", docs)})
        plan = fake_plan(
            migrate,
            "orders",
            indexes=[
                migrate.IndexPlan(fields=["email"]),
                migrate.IndexPlan(fields=["created_at"]),
            ],
        )
        migrate.copy_collection(
            source,
            db,
            plan,
            batch_size=100,
            max_bytes=3_000_000,
            drop=False,
            profile="columnar",
            columnar=None,
            sharded={"shards": 3, "shard_key": "hash"},
            resume_state=None,
            skip_unsupported_indexes=False,
        )
        assert plan.count == count, plan.count
        assert plan.checksum, plan.checksum
        assert plan.shards is not None and len(plan.shards) == 3, plan.shards
        assert sum(row["rows"] for row in plan.shards) == count, plan.shards
        assert db.collection("orders").count() == count
        restored = db.collection("orders").find_one({"_id": f"{1:024x}"})
        assert restored["amount"] == {"$numberDecimal": "0.50"}, restored
        assert restore_date(restored["created_at"]) == "2024-01-01T00:00:00+00:00", restored
        assert db.collection_info("orders")["sharded"] is True

        # `_id` resume: first half, then the checkpoint, then the rest.
        resume_name = "orders_resume"
        first = FakeSource({resume_name: FakeCollection(resume_name, docs[: count // 2])})
        resume_plan = fake_plan(migrate, resume_name)
        migrate.copy_collection(
            first,
            db,
            resume_plan,
            batch_size=100,
            max_bytes=3_000_000,
            drop=False,
            profile="columnar",
            columnar=None,
            sharded={"shards": 3, "shard_key": "hash"},
            resume_state=None,
            skip_unsupported_indexes=False,
        )
        assert resume_plan.count == count // 2, resume_plan.count
        sharded_shape = {"shards": 3, "shard_key": "hash"}
        checkpoint_file = tmp / "orders-resume-checkpoint.json"
        state = migrate.new_resume_state(False, sharded_shape)
        state["collections"][resume_name] = {
            "docs": resume_plan.count,
            "bytes": resume_plan.bytes,
            "content": resume_plan.content,
            "last_id": resume_plan.last_id,
            "preserve_object_ids": False,
            "sharded": True,
        }
        migrate.atomic_write_json(checkpoint_file, state)
        loaded = migrate.load_json_state(checkpoint_file)
        migrate.validate_resume_options(
            loaded, preserve_object_ids=False, sharded=sharded_shape
        )
        try:
            migrate.validate_resume_options(
                loaded, preserve_object_ids=True, sharded=sharded_shape
            )
        except migrate.MigrationFailure as exc:
            assert "preserve_object_ids" in str(exc), exc
        else:
            raise AssertionError("mismatched checkpoint options were accepted")
        legacy_file = tmp / "legacy-checkpoint.json"
        migrate.atomic_write_json(
            legacy_file,
            {"version": 1, "collections": {resume_name: {"complete": True}}},
        )
        try:
            migrate.validate_resume_options(
                migrate.load_json_state(legacy_file),
                preserve_object_ids=False,
                sharded=sharded_shape,
            )
        except migrate.MigrationFailure as exc:
            assert "missing target options" in str(exc), exc
        else:
            raise AssertionError("legacy checkpoint without options was accepted")
        checkpoint = loaded["collections"][resume_name]
        full = FakeSource({resume_name: FakeCollection(resume_name, docs)})
        resumed = fake_plan(migrate, resume_name)
        migrate.copy_collection(
            full,
            db,
            resumed,
            batch_size=100,
            max_bytes=3_000_000,
            drop=False,
            profile="columnar",
            columnar=None,
            sharded={"shards": 3, "shard_key": "hash"},
            resume_state=checkpoint,
            skip_unsupported_indexes=False,
        )
        assert resumed.count == count, resumed.count
        assert resumed.checksum == plan.checksum, (resumed.checksum, plan.checksum)
        assert db.collection(resume_name).count() == count

        # A unique non-_id index cannot be enforced globally on a sharded target.
        rejected = fake_plan(
            migrate,
            "orders_unique",
            indexes=[migrate.IndexPlan(fields=["email"], unique=True)],
        )
        try:
            migrate.copy_collection(
                source,
                db,
                rejected,
                batch_size=100,
                max_bytes=3_000_000,
                drop=False,
                profile="columnar",
                columnar=None,
                sharded={"shards": 3, "shard_key": "hash"},
                resume_state=None,
                skip_unsupported_indexes=False,
            )
        except migrate.MigrationFailure as exc:
            assert "globally" in str(exc), exc
        else:
            raise AssertionError("unique non-_id index was not rejected")
        assert db.collection_info("orders_unique") is None

        # Sharded native time-series target.
        ts_docs = [
            {
                "_id": f"ts-{index}",
                "t": datetime(2024, 1, 1 + index % 2, tzinfo=timezone.utc),
                "m": f"m{index % 3}",
                "v": index,
            }
            for index in range(200)
        ]
        ts_source = FakeSource({"events": FakeCollection("events", ts_docs)})
        ts_plan = fake_plan(
            migrate,
            "events",
            timeseries={"timeField": "t", "metaField": "m"},
        )
        migrate.copy_collection(
            ts_source,
            db,
            ts_plan,
            batch_size=50,
            max_bytes=3_000_000,
            drop=False,
            profile="columnar",
            columnar=None,
            sharded={"shards": 2, "shard_key": "hash"},
            resume_state=None,
            skip_unsupported_indexes=False,
        )
        events = db.collection_info("events")
        assert events["profile"] == "timeseries" and events["sharded"] is True, events
        assert db.collection("events").count() == len(ts_docs)

        # Single-store native time-series target: source ObjectId `_id`
        # values are converted to 24-hex strings before insert.
        ts_oid_docs = [
            {
                "_id": ObjectId(f"{index + 1:024x}"),
                "t": datetime(2024, 1, 1 + index % 2, tzinfo=timezone.utc),
                "m": f"m{index % 3}",
                "v": index,
            }
            for index in range(40)
        ]
        ts_oid_source = FakeSource(
            {"events_single": FakeCollection("events_single", ts_oid_docs)}
        )
        ts_oid_plan = fake_plan(
            migrate,
            "events_single",
            timeseries={"timeField": "t", "metaField": "m"},
        )
        migrate.copy_collection(
            ts_oid_source,
            db,
            ts_oid_plan,
            batch_size=10,
            max_bytes=3_000_000,
            drop=False,
            profile="columnar",
            columnar=None,
            sharded=None,
            resume_state=None,
            skip_unsupported_indexes=False,
        )
        single_events = db.collection_info("events_single")
        assert single_events["profile"] == "timeseries", single_events
        assert not single_events.get("sharded"), single_events
        assert db.collection("events_single").count() == len(ts_oid_docs)
        restored_ts = db.collection("events_single").find_one(
            {"_id": f"{1:024x}"}
        )
        assert restored_ts is not None, restored_ts

        # Preserving ObjectId `_id` is refused for time-series before creating
        # the target or copying any document.
        preserve_plan = fake_plan(
            migrate,
            "events_single_preserve",
            timeseries={"timeField": "t", "metaField": "m"},
        )
        try:
            migrate.copy_collection(
                FakeSource(
                    {
                        "events_single_preserve": FakeCollection(
                            "events_single_preserve", ts_oid_docs
                        )
                    }
                ),
                db,
                preserve_plan,
                batch_size=10,
                max_bytes=3_000_000,
                drop=False,
                profile="columnar",
                columnar=None,
                sharded=None,
                resume_state=None,
                skip_unsupported_indexes=False,
                preserve_object_ids=True,
            )
        except migrate.MigrationFailure as exc:
            assert "time-series" in str(exc) and "preserve-object-ids" in str(exc), exc
        else:
            raise AssertionError("time-series preserve_object_ids was accepted")
        assert db.collection_info("events_single_preserve") is None
    finally:
        db.close()
    print(
        "  copy path (source shim): sharded target, checksum, 3 shards, "
        "id resume, unique-index rejection, time-series: ok"
    )


def restore_date(value):
    if isinstance(value, dict) and "$date" in value:
        inner = value["$date"]
        if isinstance(inner, dict) and "$numberLong" in inner:
            millis = int(inner["$numberLong"])
            return datetime.fromtimestamp(millis / 1000, tz=timezone.utc).isoformat()
        return inner
    return value



def scenario_timeseries_without_meta(tmp: Path, socket: str) -> None:
    write_ndjson(tmp / "ts-nometa.jsonl", [{"_id": "a", "t": {"$date": "2024-01-01T00:00:00Z"}}])
    manifest = manifest_for(
        tmp,
        [
            {
                "name": "ts_nometa",
                "file": "ts-nometa.jsonl",
                "timeseries": {"timeField": "t"},
                "sharded": {"shards": 2, "shard_key": "hash"},
            }
        ],
        name="ts-nometa-manifest.json",
    )
    result = run_import(manifest, socket, "--dry-run", check=False)
    assert result.returncode == 1, result
    assert "metaField is required" in result.stderr, result.stderr

    migrate = _load_migrate_module()
    db = NonoDB(socket, cache_ttl=0.0)
    try:
        docs = [{"_id": "a", "t": datetime(2024, 1, 1, tzinfo=timezone.utc)}]
        plan = fake_plan(migrate, "ts_nometa_copy", timeseries={"timeField": "t"})
        try:
            migrate.copy_collection(
                FakeSource({"ts_nometa_copy": FakeCollection("ts_nometa_copy", docs)}),
                db,
                plan,
                batch_size=10,
                max_bytes=3_000_000,
                drop=False,
                profile="columnar",
                columnar=None,
                sharded={"shards": 2, "shard_key": "hash"},
                resume_state=None,
                skip_unsupported_indexes=False,
            )
        except migrate.MigrationFailure as exc:
            assert "metaField" in str(exc), exc
        else:
            raise AssertionError("sharded time-series without metaField was accepted")
        assert db.collection_info("ts_nometa_copy") is None
    finally:
        db.close()
    print("  typed unsupported path: sharded time-series without metaField rejected: ok")


def scenario_typed_unique_rejection(tmp: Path, socket: str) -> None:
    write_ndjson(tmp / "typed.jsonl", [{"_id": "a", "email": "a@x"}])
    manifest = manifest_for(
        tmp,
        [
            {
                "name": "typed",
                "file": "typed.jsonl",
                "sharded": {"shards": 2, "shard_key": "hash"},
                "indexes": [{"fields": ["email"], "unique": True}],
            }
        ],
        name="typed-manifest.json",
    )
    result = run_import(manifest, socket, check=False)
    assert result.returncode == 1, result
    assert "globally" in result.stderr, result.stderr
    db = NonoDB(socket, cache_ttl=0.0)
    try:
        assert db.collection_info("typed") is None, "rejected collection was created"
    finally:
        db.close()
    report_path = tmp / "typed.json"
    run_import(
        manifest,
        socket,
        "--skip-unsupported-indexes",
        "--report",
        str(report_path),
    )
    report = json.loads(report_path.read_text())
    entry = report["collections"][0]
    assert entry["skipped_indexes"], entry
    assert db is not None
    print("  typed unsupported index: rejected before copy, explicit skip records it: ok")


def main() -> int:
    if not DAEMON.is_file():
        print(f"missing daemon binary: {DAEMON}", file=sys.stderr)
        return 2
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-t21-"))
    socket_path = tmp / "nonodb.sock"
    log = tmp / "daemon.log"
    env = os.environ.copy()
    env.update(
        {
            "NONODB_DATA": str(tmp / "data"),
            "NONODB_SOCK": str(socket_path),
            "NONODB_LOG": "warn",
            "NONODB_CACHE_TTL": "0",
        }
    )
    with log.open("wb") as handle:
        proc = subprocess.Popen(
            [str(DAEMON)], env=env, stdout=handle, stderr=subprocess.STDOUT
        )
    try:
        wait_for_socket(socket_path, proc)
        socket = str(socket_path)
        print("T21 migration acceptance (no live MongoDB source):")
        scenario_sharded_import(tmp, socket)
        scenario_resume(tmp, socket)
        scenario_bad_record(tmp, socket)
        scenario_timeseries(tmp, socket)
        scenario_timeseries_without_meta(tmp, socket)
        scenario_typed_unique_rejection(tmp, socket)
        scenario_copy_path(tmp, socket)
    finally:
        stop(proc)
    print("t21 migration test: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
