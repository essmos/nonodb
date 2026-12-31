#!/usr/bin/env python3
"""Copy a MongoDB database into NonoDB.

This is a migration helper, not a live replication feed. Stop writes to the
source (or use a consistent snapshot) before running it. It discovers
collections and indexes, converts BSON values to Extended JSON, inserts in
batches, translates common index DDL, and verifies document counts and a
content checksum.

Example:

    python3 scripts/nonodb-migrate.py \
      --mongo-uri 'mongodb://127.0.0.1:27017/app' \
      --source-db app \
      --socket /run/nonodb/nonodb.sock \
      --database app \
      --report /tmp/app-migration.json

The source URI may contain credentials. They are never written to the report.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlsplit, urlunsplit

from bson import ObjectId, json_util
from pymongo import MongoClient
from pymongo.errors import PyMongoError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))
sys.path.insert(0, str(ROOT / "scripts"))

from nonodb import NonoDB, NonoDBError  # noqa: E402
from migration_common import (  # noqa: E402
    CHECKSUM_ALGO,
    ContentChecksum,
    create_target,
    document_bytes,
    insert_batch,
    load_json_state,
    route_shard,
    scan_target,
    shard_progress,
    sharded_index_rejection,
    atomic_write_json,
)


class MigrationFailure(Exception):
    """A source, target, or validation error."""


@dataclass
class IndexPlan:
    fields: list[str]
    unique: bool = False
    sparse: bool = False
    partial_filter_expression: dict | None = None
    geo: bool = False
    text: bool = False


@dataclass
class CollectionPlan:
    name: str
    ttl_seconds: int | None = None
    ttl_field: str | None = None
    indexes: list[IndexPlan] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    errors: list[dict[str, Any]] = field(default_factory=list)
    count: int = 0
    bytes: int = 0
    checksum: str = ""
    content: dict[str, Any] = field(default_factory=dict)
    timeseries: dict[str, Any] | None = None
    sharded: bool = False
    shards: list[dict[str, Any]] | None = None
    evenness: dict[str, Any] | None = None
    resumed_from: Any = None
    last_id: str | None = None


def fail(message: str) -> None:
    raise MigrationFailure(message)


def new_resume_state(
    preserve_object_ids: bool, sharded: dict[str, Any] | None
) -> dict[str, Any]:
    """Initial resume checkpoint including the target-shaping options."""
    return {
        "version": 1,
        "options": {
            "preserve_object_ids": bool(preserve_object_ids),
            "sharded": sharded,
        },
        "collections": {},
    }


def validate_resume_options(
    state: dict[str, Any],
    *,
    preserve_object_ids: bool,
    sharded: dict[str, Any] | None,
) -> None:
    """Refuse to resume with target options that differ from the checkpoint."""
    saved = state.get("options")
    if saved is None:
        if state.get("collections"):
            fail(
                "resume checkpoint is missing target options "
                "(preserve_object_ids/sharded); restart the migration with a fresh "
                "target or remove the checkpoint"
            )
        return
    saved_preserve = bool(saved.get("preserve_object_ids", False))
    if saved_preserve != bool(preserve_object_ids):
        fail(
            "resume checkpoint was created with "
            f"preserve_object_ids={saved_preserve}, but this run uses "
            f"--preserve-object-ids={bool(preserve_object_ids)}; mixing shapes "
            "would store string and ObjectId `_id` values for the same migration"
        )
    if saved.get("sharded") != sharded:
        fail(
            "resume checkpoint was created for a different sharded target "
            f"({saved.get('sharded')!r} vs {sharded!r})"
        )


def redact_uri(uri: str) -> str:
    """Remove userinfo from a MongoDB URI before putting it in a report."""
    parts = urlsplit(uri)
    if not parts.username and not parts.password:
        return uri
    host = parts.hostname or ""
    if parts.port:
        host = f"{host}:{parts.port}"
    return urlunsplit((parts.scheme, host, parts.path, parts.query, parts.fragment))


def extended(doc: dict[str, Any]) -> dict[str, Any]:
    """Convert PyMongo BSON values to the Extended JSON shape NonoDB accepts."""
    encoded = json_util.dumps(doc, json_options=json_util.RELAXED_JSON_OPTIONS)
    value = json.loads(encoded)
    if not isinstance(value, dict):
        fail("document conversion did not produce an object")
    return value


def normalized(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: normalized(item) for key, item in value.items()}
    if isinstance(value, list):
        return [normalized(item) for item in value]
    return value


def validate_id(doc: dict[str, Any], where: str) -> None:
    if "_id" not in doc:
        fail(f"{where}: document has no _id")
    value = doc["_id"]
    if isinstance(value, str) or isinstance(value, ObjectId):
        return
    fail(
        f"{where}: unsupported _id type {type(value).__name__}; "
        "NonoDB supports string and ObjectId _id values"
    )


def discover(db: Any, include: set[str], exclude: set[str]) -> list[CollectionPlan]:
    plans: list[CollectionPlan] = []
    for info in db.list_collections():
        name = info.get("name")
        if not isinstance(name, str) or name.startswith("system."):
            continue
        if info.get("type") == "view":
            continue
        if include and name not in include:
            continue
        if name in exclude:
            continue

        plan = CollectionPlan(name=name)
        if info.get("type") == "timeseries":
            options = info.get("options") or {}
            time_field = options.get("timeField")
            if not isinstance(time_field, str) or not time_field:
                fail(f"collection {name!r}: time-series collection has no timeField")
            plan.timeseries = {
                key: options[key]
                for key in (
                    "timeField",
                    "metaField",
                    "granularity",
                    "expireAfterSeconds",
                )
                if key in options
            }
        collection = db[name]
        ttl_values: list[int] = []
        for index_name, index in collection.index_information().items():
            if index_name == "_id_":
                continue
            key = index.get("key", [])
            if not key:
                plan.warnings.append(f"index {index_name!r} has no key; skipped")
                continue
            fields = [str(field) for field, _ in key]
            directions = [direction for _, direction in key]
            if any(direction == "text" for direction in directions):
                if len(fields) != 1:
                    plan.warnings.append(
                        f"text index {index_name!r} has several fields; skipped"
                    )
                else:
                    plan.indexes.append(IndexPlan(fields=fields, text=True))
                continue
            if any(direction == "2dsphere" for direction in directions):
                if len(fields) != 1:
                    plan.warnings.append(
                        f"geo index {index_name!r} is compound; skipped"
                    )
                else:
                    plan.indexes.append(IndexPlan(fields=fields, geo=True))
                continue
            if index.get("wildcardProjection"):
                plan.warnings.append(
                    f"index {index_name!r} uses wildcardProjection; skipped"
                )
                continue
            partial_filter = index.get("partialFilterExpression")
            if partial_filter is not None and not isinstance(partial_filter, dict):
                plan.warnings.append(
                    f"index {index_name!r} has a non-document partialFilterExpression; skipped"
                )
                continue
            if any(not isinstance(direction, int) for direction in directions):
                plan.warnings.append(
                    f"index {index_name!r} has unsupported key types; skipped"
                )
                continue
            plan.indexes.append(
                IndexPlan(
                    fields=fields,
                    unique=bool(index.get("unique", False)),
                    sparse=bool(index.get("sparse", False)),
                    partial_filter_expression=partial_filter,
                )
            )
            if "expireAfterSeconds" in index:
                seconds = index["expireAfterSeconds"]
                if (
                    isinstance(seconds, bool)
                    or not isinstance(seconds, (int, float))
                    or not float(seconds).is_integer()
                    or seconds <= 0
                ):
                    fail(f"collection {name!r}: unsupported expireAfterSeconds={seconds!r}")
                ttl_values.append(int(seconds))
        if len(set(ttl_values)) > 1:
            fail(f"collection {name!r}: multiple TTL indexes are not supported")
        if ttl_values:
            plan.ttl_seconds = ttl_values[0]
            plan.ttl_field = next(
                (
                    fields[0]
                    for index_name, index in collection.index_information().items()
                    if index_name != "_id_"
                    and "expireAfterSeconds" in index
                    and len(index.get("key", [])) == 1
                ),
                None,
            )
            if plan.ttl_field is None:
                fail(f"collection {name!r}: cannot determine the TTL date field")
        plans.append(plan)
    return plans


def iter_documents(collection: Any, batch_size: int) -> Iterable[tuple[dict[str, Any], bytes]]:
    cursor = collection.find({}).sort([("_id", 1)]).batch_size(batch_size)
    for doc in cursor:
        validate_id(doc, f"collection {collection.name!r}")
        converted = extended(doc)
        yield converted, document_bytes(converted)


def _id_state(value: Any) -> str:
    """Serialize a source `_id` for the resume checkpoint."""
    return json_util.dumps(value)


def _id_from_state(value: str) -> Any:
    return json_util.loads(value)


def _batch_key(name: str, first_id: Any, last_id: Any, count: int) -> str:
    raw = f"{name}\0{_id_state(first_id)}\0{_id_state(last_id)}\0{count}".encode("utf-8")
    return "mig-" + hashlib.sha256(raw).hexdigest()[:40]


def copy_collection(
    source: Any,
    target_db: NonoDB,
    plan: CollectionPlan,
    *,
    batch_size: int,
    max_bytes: int,
    drop: bool,
    profile: str,
    columnar: dict[str, Any] | None,
    sharded: dict[str, Any] | None = None,
    resume_state: dict[str, Any] | None = None,
    skip_unsupported_indexes: bool = False,
    preserve_object_ids: bool = False,
) -> None:
    target_names = set(target_db.collections())
    existing = target_db.collection_info(plan.name)
    if plan.name in target_names:
        if sharded is not None and existing is not None and not existing.get("sharded"):
            fail(
                f"target collection {plan.name!r} already exists and is not sharded; "
                "use --drop or an empty target"
            )
        if drop:
            target_db.exec({"op": "drop_collection", "coll": plan.name})
            target_names.discard(plan.name)
            existing = None
        else:
            current = target_db.collection(plan.name).count()
            resumed_docs = int((resume_state or {}).get("docs", 0))
            if current and current < resumed_docs:
                fail(
                    f"target collection {plan.name!r} already has {current} documents; "
                    f"the checkpoint expects at least {resumed_docs}; the target was "
                    "truncated, so it cannot be resumed"
                )
            if current and resume_state is None:
                fail(
                    f"target collection {plan.name!r} already has {current} documents; "
                    "use --drop or an empty target"
                )

    timeseries = plan.timeseries
    if sharded is not None and timeseries is not None and not timeseries.get("metaField"):
        fail(
            f"collection {plan.name!r}: a sharded time-series target requires a "
            "source `metaField`; the shard key is hash(metaField)"
        )
    if timeseries is not None and preserve_object_ids:
        fail(
            f"collection {plan.name!r}: time-series targets require string `_id` values; "
            "omit --preserve-object-ids so source ObjectId `_id` values are converted to "
            "24-hex strings"
        )
    rejected: list[dict[str, Any]] = []
    for index in plan.indexes:
        reason = sharded_index_rejection(
            {
                "fields": index.fields,
                "unique": index.unique,
            }
        )
        if reason is not None:
            rejected.append({"fields": index.fields, "reason": reason})
    # `create_collection` wraps an ordinary columnar collection in a one-shard
    # sharded catalog, so a unique non-_id index would be rejected only after
    # the target is created. Predict that shape before creating anything so the
    # documented pre-copy rejection leaves no half-created target behind.
    predicted_sharded = existing.get("sharded") is True if existing is not None else (
        sharded is not None
        or (timeseries is None and profile != "standard")
    )
    if predicted_sharded and rejected and not skip_unsupported_indexes:
        fields = ", ".join("+".join(item["fields"]) for item in rejected)
        fail(
            f"collection {plan.name!r}: a sharded collection cannot enforce a "
            f"unique index on {fields} globally; pass "
            "--skip-unsupported-indexes to migrate the documents and record "
            "the index as skipped"
        )
    created = create_target(
        target_db,
        plan.name,
        sharded=sharded,
        timeseries=timeseries,
        profile=None if (sharded is not None or timeseries is not None) else profile,
        ttl_seconds=(
            plan.ttl_seconds if plan.ttl_field is None else None
        ),
        columnar=columnar if (sharded is not None or timeseries is None) else None,
    )
    # Read the effective shape back from the daemon instead of guessing from
    # the request: the same ObjectId-to-string conversion and unique-index
    # rules apply to an implicit one-shard catalog.
    effective_sharded = created.get("sharded") is True
    plan.sharded = effective_sharded
    if effective_sharded and rejected and not skip_unsupported_indexes:
        fields = ", ".join("+".join(item["fields"]) for item in rejected)
        fail(
            f"collection {plan.name!r}: a sharded collection cannot enforce a "
            f"unique index on {fields} globally; pass "
            "--skip-unsupported-indexes to migrate the documents and record "
            "the index as skipped"
        )
    if effective_sharded:
        for item in rejected:
            plan.warnings.append(f"index {item['fields']}: skipped ({item['reason']})")

    target = target_db.collection(plan.name)
    source_collection = source[plan.name]
    content = ContentChecksum.from_state((resume_state or {}).get("content", {}))
    plan.count = int((resume_state or {}).get("docs", 0))
    plan.bytes = int((resume_state or {}).get("bytes", 0))
    last_id = (
        _id_from_state(resume_state["last_id"])
        if resume_state is not None and resume_state.get("last_id")
        else None
    )
    plan.resumed_from = last_id

    query: dict[str, Any] = {}
    if last_id is not None:
        query = {"_id": {"$gt": last_id}}
    cursor = source_collection.find(query).sort([("_id", 1)]).batch_size(batch_size)

    batch: list[dict[str, Any]] = []
    batch_bytes = 0
    batch_ids: list[Any] = []
    first_id: Any = None
    pretty_first_id = ""

    def flush() -> None:
        nonlocal batch, batch_bytes, batch_ids
        if not batch:
            return
        request_id = _batch_key(plan.name, batch_ids[0], batch_ids[-1], len(batch))
        try:
            insert_batch(target, batch, request_id=request_id)
        except NonoDBError as exc:
            if exc.code == "duplicate_key":
                shard = route_shard(target_db, plan.name, batch[0].get("_id"))
                plan.errors.append(
                    {
                        "collection": plan.name,
                        "id": batch[0].get("_id"),
                        "shard": shard,
                        "code": exc.code,
                        "message": exc.message,
                    }
                )
                fail(
                    f"collection {plan.name!r}, first _id {pretty_first_id!r}"
                    + (f" (shard {shard})" if shard is not None else "")
                    + f": insert_many failed: {exc.code}: {exc.message}"
                )
            raise MigrationFailure(
                f"collection {plan.name!r}, first _id {pretty_first_id!r}: "
                f"insert_many failed: {exc.code}: {exc.message}"
            ) from exc
        for doc in batch:
            content.add(doc)
        plan.count += len(batch)
        plan.last_id = _id_state(batch_ids[-1])
        batch = []
        batch_bytes = 0
        batch_ids = []

    try:
        for doc in cursor:
            validate_id(doc, f"collection {plan.name!r}")
            converted = extended(doc)
            if (effective_sharded or plan.timeseries is not None) and not preserve_object_ids:
                # Default keeps the historical migration shape: an ObjectId
                # `_id` becomes its canonical 24-hex string on a sharded
                # target. Pass --preserve-object-ids to keep the Extended JSON
                # `{"$oid": ...}` form (supported by sharded collections) and
                # avoid rewriting reference fields. Time-series targets only
                # accept string `_id` values, so ObjectId ids are converted
                # there too.
                oid = converted.get("_id")
                if isinstance(oid, dict) and set(oid) == {"$oid"}:
                    converted["_id"] = oid["$oid"]
            size = len(document_bytes(converted))
            plan.bytes += size
            if first_id is None:
                first_id = converted.get("_id")
                pretty_first_id = json.dumps(normalized(first_id), sort_keys=True)
            if batch and (len(batch) >= batch_size or batch_bytes + size > max_bytes):
                flush()
            batch.append(converted)
            batch_ids.append(doc.get("_id"))
            batch_bytes += size
    finally:
        cursor.close()
    flush()

    source_count = source_collection.count_documents({})
    if source_count != plan.count:
        fail(
            f"collection {plan.name!r}: source changed during migration "
            f"({source_count} counted, {plan.count} copied)"
        )

    target_checksum, target_count = scan_target(target)
    if target_count != plan.count:
        fail(
            f"collection {plan.name!r}: target count {target_count} != copied {plan.count}"
        )
    if target_checksum.hex() != content.hex():
        fail(
            f"collection {plan.name!r}: target content checksum "
            f"{target_checksum.hex()} != source {content.hex()}"
        )

    plan.content = content.to_state()
    plan.checksum = content.hex()

    progress = shard_progress(target_db, plan.name)
    if progress is not None:
        plan.shards = progress["shards"]
        plan.evenness = progress["evenness"]
        if progress["total_rows"] != plan.count:
            fail(
                f"collection {plan.name!r}: per-shard rows "
                f"{progress['total_rows']} != copied {plan.count}"
            )

    rejected_fields = {tuple(item["fields"]) for item in rejected}
    for index in plan.indexes:
        if tuple(index.fields) in rejected_fields:
            continue
        try:
            if index.text:
                target.create_text_index(index.fields[0])
            elif index.geo:
                target.create_index(field=index.fields[0], geo=True)
            else:
                target.create_indexes(
                    [
                        {
                            "fields": index.fields,
                            "unique": index.unique,
                            "sparse": index.sparse,
                            "partial_filter_expression": index.partial_filter_expression,
                        }
                    ]
                )
        except NonoDBError as exc:
            if effective_sharded and exc.code == "unsupported_operation":
                plan.warnings.append(
                    f"index {index.fields}: skipped ({exc.message})"
                )
                continue
            raise

    if plan.ttl_seconds is not None and plan.ttl_field is not None:
        target_db.set_collection_ttl_after(
            plan.name, plan.ttl_field, plan.ttl_seconds
        )
        target_db.backfill_collection_ttl_all(
            plan.name, plan.ttl_field, plan.ttl_seconds
        )

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Copy a MongoDB database into NonoDB with verification."
    )
    parser.add_argument("--mongo-uri", required=True, help="MongoDB source URI")
    parser.add_argument("--source-db", required=True, help="source database name")
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--socket", help="NonoDB Unix socket path")
    target.add_argument("--url", help="NonoDB HTTP/TLS base URL")
    parser.add_argument("--token", help="NonoDB bearer token; defaults to NONODB_TOKEN")
    parser.add_argument("--database", default="default", help="target NonoDB database")
    parser.add_argument(
        "--no-create-database",
        action="store_true",
        help="do not create the target database when it is missing",
    )
    parser.add_argument(
        "--include", action="append", default=[], help="only these collections (repeatable)"
    )
    parser.add_argument(
        "--exclude", action="append", default=[], help="skip these collections (repeatable)"
    )
    parser.add_argument(
        "--target-profile",
        choices=["standard", "columnar"],
        default="columnar",
        help=(
            "storage profile for newly created target collections "
            "(columnar by default; `standard` is a legacy alias and is "
            "normalised to columnar)"
        ),
    )
    parser.add_argument(
        "--columnar-bucket-max-docs",
        type=int,
        default=512,
        help="columnar bucket row limit (only with --target-profile columnar)",
    )
    parser.add_argument(
        "--columnar-bucket-max-bytes",
        type=int,
        default=524288,
        help="columnar bucket byte limit (only with --target-profile columnar)",
    )
    parser.add_argument(
        "--columnar-compression",
        choices=["fast", "balanced", "max"],
        default="balanced",
        help="columnar compression codec",
    )
    parser.add_argument(
        "--target-sharded",
        type=int,
        metavar="N",
        help="create every target collection as a logical sharded collection with N shards",
    )
    parser.add_argument(
        "--shard-key",
        choices=["hash", "suffix"],
        default="hash",
        help="shard key for --target-sharded (default: hash; suffix needs NONODB_ALLOW_SUFFIX_SHARD_KEY=1)",
    )
    parser.add_argument(
        "--skip-unsupported-indexes",
        action="store_true",
        help="on a sharded target, migrate documents and record unique non-_id indexes as skipped",
    )
    parser.add_argument(
        "--preserve-object-ids",
        action="store_true",
        help=(
            "keep ObjectId `_id` values as Extended JSON `$oid` on sharded "
            "targets instead of converting them to canonical 24-hex strings "
            "(not supported for time-series targets)"
        ),
    )
    parser.add_argument(
        "--resume-state",
        type=Path,
        help="checkpoint file; resume each collection after its last committed _id",
    )
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--max-bytes", type=int, default=3_000_000)
    parser.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="NonoDB per-request timeout in seconds (default: 120)",
    )
    parser.add_argument(
        "--drop", action="store_true", help="drop non-empty target collections first"
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="discover and validate without writing"
    )
    parser.add_argument("--report", type=Path, help="write a JSON migration report")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.target_profile == "standard":
        print(
            "note: standard is legacy; new collections are columnar "
            "(see nonodb-cli migrate-collection)",
            file=sys.stderr,
        )
        args.target_profile = "columnar"
    if args.batch_size <= 0:
        print("--batch-size must be positive", file=sys.stderr)
        return 2
    if args.max_bytes <= 0:
        print("--max-bytes must be positive", file=sys.stderr)
        return 2
    if args.columnar_bucket_max_docs <= 0 or args.columnar_bucket_max_bytes <= 0:
        print("columnar bucket limits must be positive", file=sys.stderr)
        return 2
    if args.target_sharded is not None and args.target_sharded < 1:
        print("--target-sharded must be a positive integer", file=sys.stderr)
        return 2
    if args.resume_state is not None and args.drop:
        print("--resume-state cannot be combined with --drop", file=sys.stderr)
        return 2

    include = set(args.include)
    exclude = set(args.exclude)
    started = datetime.now(timezone.utc).isoformat()
    source_client = MongoClient(args.mongo_uri, serverSelectionTimeoutMS=5_000)
    source = source_client[args.source_db]
    target_db: NonoDB | None = None
    plans: list[CollectionPlan] = []
    sharded = (
        {"shards": args.target_sharded, "shard_key": args.shard_key}
        if args.target_sharded is not None
        else None
    )
    resume_state: dict[str, Any] = new_resume_state(args.preserve_object_ids, sharded)
    if args.resume_state is not None:
        loaded = load_json_state(args.resume_state)
        if loaded is not None:
            resume_state = loaded
        resume_state.setdefault("collections", {})
    report: dict[str, Any] = {
        "version": 1,
        "started_at": started,
        "source": {
            "database": args.source_db,
            "uri": redact_uri(args.mongo_uri),
        },
        "target": {
            "database": args.database,
            "profile": args.target_profile,
            "dry_run": args.dry_run,
            "sharded": sharded,
            "preserve_object_ids": args.preserve_object_ids,
        },
        "collections": [],
        "ok": False,
    }
    try:
        if args.resume_state is not None and not args.dry_run:
            validate_resume_options(
                resume_state,
                preserve_object_ids=args.preserve_object_ids,
                sharded=sharded,
            )
            resume_state.setdefault(
                "options",
                {
                    "preserve_object_ids": bool(args.preserve_object_ids),
                    "sharded": sharded,
                },
            )
            atomic_write_json(args.resume_state, resume_state)
        source_client.admin.command("ping")
        plans = discover(source, include, exclude)
        if not plans:
            fail("no matching collections found in the source database")
        if not args.dry_run:
            if args.database != "default" and not args.no_create_database:
                admin = NonoDB(
                    socket_path=args.socket,
                    base_url=args.url,
                    token=args.token,
                    timeout=args.timeout,
                )
                try:
                    admin.exec({"op": "create_database", "name": args.database})
                except NonoDBError as exc:
                    if exc.code != "invalid_query" or "already exists" not in exc.message:
                        raise
                finally:
                    admin.close()
            target_db = NonoDB(
                socket_path=args.socket,
                base_url=args.url,
                token=args.token,
                database=args.database,
                timeout=args.timeout,
            )
            if not target_db.health():
                fail("NonoDB health check failed")

        for plan in plans:
            print(f"Collection {plan.name!r}", flush=True)
            if plan.ttl_seconds is not None:
                suffix = (
                    f" from {plan.ttl_field}" if plan.ttl_field is not None else ""
                )
                print(f"  TTL: {plan.ttl_seconds}s{suffix}", flush=True)
            for warning in plan.warnings:
                print(f"  warning: {warning}", flush=True)
            collection_state = None
            if args.resume_state is not None:
                collection_state = resume_state["collections"].get(plan.name)
            if args.dry_run:
                plan.count = source[plan.name].count_documents({})
                for doc in source[plan.name].find({}).sort([("_id", 1)]):
                    validate_id(doc, f"collection {plan.name!r}")
                if sharded is not None and plan.timeseries is not None and not plan.timeseries.get("metaField"):
                    fail(
                        f"collection {plan.name!r}: a sharded time-series target "
                        "requires a source `metaField`"
                    )
                if plan.timeseries is not None and args.preserve_object_ids:
                    fail(
                        f"collection {plan.name!r}: time-series targets require string `_id` "
                        "values; omit --preserve-object-ids"
                    )
                print(f"  dry-run: {plan.count} documents", flush=True)
            elif collection_state is not None and collection_state.get("complete"):
                plan.count = int(collection_state.get("docs", 0))
                plan.bytes = int(collection_state.get("bytes", 0))
                plan.content = collection_state.get("content", {})
                plan.checksum = plan.content.get("value", "")
                print(
                    f"  already complete: {plan.count} documents "
                    f"({plan.checksum})",
                    flush=True,
                )
            else:
                assert target_db is not None
                copy_collection(
                    source,
                    target_db,
                    plan,
                    batch_size=args.batch_size,
                    max_bytes=args.max_bytes,
                    drop=args.drop,
                    profile=args.target_profile,
                    columnar=(
                        {
                            "bucket_max_docs": args.columnar_bucket_max_docs,
                            "bucket_max_bytes": args.columnar_bucket_max_bytes,
                            "compression": args.columnar_compression,
                        }
                        if (
                            args.target_profile == "columnar"
                            or (sharded is not None and plan.timeseries is None)
                        )
                        else None
                    ),
                    sharded=sharded,
                    resume_state=collection_state,
                    skip_unsupported_indexes=args.skip_unsupported_indexes,
                    preserve_object_ids=args.preserve_object_ids,
                )
                print(
                    f"  copied {plan.count} documents, {plan.bytes} bytes, "
                    f"{CHECKSUM_ALGO}={plan.checksum}"
                    + (
                        f", shard rows [{ ' '.join(str(row['rows']) for row in plan.shards) }]"
                        if plan.shards
                        else ""
                    ),
                    flush=True,
                )
                if args.resume_state is not None:
                    resume_state["collections"][plan.name] = {
                        "complete": True,
                        "docs": plan.count,
                        "bytes": plan.bytes,
                        "content": plan.content,
                        "last_id": plan.last_id,
                        "preserve_object_ids": bool(args.preserve_object_ids),
                        "sharded": plan.sharded,
                    }
                    atomic_write_json(args.resume_state, resume_state)
            report["collections"].append(
                {
                    "name": plan.name,
                    "count": plan.count,
                    "bytes": plan.bytes,
                    "sha256": plan.checksum,
                    "checksum": plan.content,
                    "timeseries": plan.timeseries,
                    "sharded": plan.sharded,
                    "shards": plan.shards,
                    "evenness": plan.evenness,
                    "resumed_from": (
                        json.loads(_id_state(plan.resumed_from))
                        if plan.resumed_from is not None
                        else None
                    ),
                    "ttl_seconds": plan.ttl_seconds,
                    "ttl_field": plan.ttl_field,
                    "indexes": [
                        {
                            "fields": index.fields,
                            "unique": index.unique,
                            "sparse": index.sparse,
                            "partial_filter_expression": index.partial_filter_expression,
                            "geo": index.geo,
                            "text": index.text,
                        }
                        for index in plan.indexes
                    ],
                    "warnings": plan.warnings,
                    "errors": plan.errors,
                }
            )
        report["ok"] = True
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        if args.report:
            atomic_write_json(args.report, report)
        print(
            f"{'Validated' if args.dry_run else 'Migrated'} "
            f"{sum(plan.count for plan in plans)} documents in {len(plans)} collections."
        )
        return 0
    except (MigrationFailure, NonoDBError, PyMongoError) as exc:
        report["error"] = str(exc)
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        if args.report:
            atomic_write_json(args.report, report)
        print(f"migration failed: {exc}", file=sys.stderr)
        return 1
    finally:
        source_client.close()
        if target_db is not None:
            target_db.close()


if __name__ == "__main__":
    raise SystemExit(main())
