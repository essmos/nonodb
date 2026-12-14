#!/usr/bin/env python3
"""Shared helpers for the NonoDB import and migration scripts.

Both `scripts/import_manifest.py` (NDJSON + manifest) and
`scripts/nonodb-migrate.py` (live MongoDB source) use this module so a sharded
target behaves the same way in each pipeline:

* sharded / native time-series collection creation and validation;
* typed rejection of index shapes a sharded collection cannot enforce;
* per-shard progress and evenness read from `get_collection_metrics`;
* an order-independent SHA-256 content checksum that survives a resume;
* idempotent batch inserts (`request_id`) with partial-commit retry;
* the shard an `_id` routes to, for error reports.

The module has no hard dependency on PyMongo. BSON-aware canonicalization is
used when `bson` is importable, which the live-MongoDB helper already requires;
otherwise a JSON-only canonicalizer is used and the checksum covers the JSON
shape only.
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

try:  # pragma: no cover - exercised by both branches depending on install
    from bson import json_util
except Exception:  # noqa: BLE001 - bson is optional for the NDJSON importer
    json_util = None

SHARD_KEY_VALUES = ("hash", "suffix")
CHECKSUM_ALGO = "sha256-sum-v1"


class MigrationError(Exception):
    """A manifest, source, target, or verification error."""

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        line: int | None = None,
        collection: str | None = None,
    ):
        super().__init__(message)
        self.message = message
        self.code = code
        self.line = line
        self.collection = collection


# --------------------------------------------------------------------------
# Canonical document encoding and content checksum
# --------------------------------------------------------------------------
def _json_canonicalize(value: Any) -> Any:
    """Normalizes the Extended JSON shapes NonoDB and PyMongo both emit.

    Only used when `bson` is unavailable. It covers `$date`, `$oid`,
    `$numberLong`, and `$numberInt`, which are the shapes that differ between
    the input file and a stored document.
    """
    if isinstance(value, dict):
        if set(value) == {"$date"}:
            inner = value["$date"]
            if isinstance(inner, str):
                return {"$date": inner}
            if isinstance(inner, dict) and set(inner) == {"$numberLong"}:
                return {"$date": inner["$numberLong"]}
            return {"$date": inner}
        if set(value) == {"$oid"} and isinstance(value["$oid"], str):
            return {"$oid": value["$oid"].lower()}
        if set(value) == {"$numberLong"} and isinstance(value["$numberLong"], str):
            try:
                return int(value["$numberLong"])
            except ValueError:
                return value
        if set(value) == {"$numberInt"} and isinstance(value["$numberInt"], str):
            try:
                return int(value["$numberInt"])
            except ValueError:
                return value
        return {key: _json_canonicalize(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_json_canonicalize(item) for item in value]
    return value


def canonical_document(doc: dict[str, Any]) -> dict[str, Any]:
    """Returns one canonical JSON object for a document from either side."""
    if json_util is None:
        return _json_canonicalize(doc)
    decoded = json_util.loads(json.dumps(doc))
    canonical = json.loads(
        json_util.dumps(decoded, json_options=json_util.RELAXED_JSON_OPTIONS)
    )
    if not isinstance(canonical, dict):
        raise MigrationError("document conversion did not produce an object")
    return canonical


def document_bytes(doc: dict[str, Any]) -> bytes:
    """Stable bytes for content comparison and checksums."""
    return json.dumps(
        canonical_document(doc),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


@dataclass
class ContentChecksum:
    """Order-independent SHA-256 content checksum.

    The value is the 256-bit sum, modulo 2**256, of one SHA-256 digest per
    document. Summing instead of chaining makes the checksum independent of
    shard order, cursor order, and where a resume started, which is exactly
    what a sharded target needs. `CHECKSUM_ALGO` names the construction so a
    future change cannot be confused with data drift.
    """

    algo: str = CHECKSUM_ALGO
    documents: int = 0
    total: int = 0
    _bytes: int = 0

    @classmethod
    def from_state(cls, state: dict[str, Any]) -> "ContentChecksum":
        return cls(
            algo=state.get("algo", CHECKSUM_ALGO),
            documents=int(state.get("documents", 0)),
            total=int(state.get("value", "0"), 16) if isinstance(state.get("value"), str) else 0,
            _bytes=int(state.get("bytes", 0)),
        )

    def add(self, doc: dict[str, Any]) -> None:
        data = document_bytes(doc)
        self.total = (self.total + int.from_bytes(hashlib.sha256(data).digest(), "big")) % (1 << 256)
        self.documents += 1
        self._bytes += len(data)

    def hex(self) -> str:
        return f"{self.total:064x}"

    def to_state(self) -> dict[str, Any]:
        return {
            "algo": self.algo,
            "documents": self.documents,
            "bytes": self._bytes,
            "value": self.hex(),
        }


def file_prefix_sha256(path: Path, lines: int) -> tuple[str, int]:
    """SHA-256 over the raw bytes of the first `lines` newline-terminated lines.

    Used to prove that a resumed import continues over the same bytes the
    checkpoint was written for.
    """
    digest = hashlib.sha256()
    consumed = 0
    if lines <= 0:
        return digest.hexdigest(), 0
    with path.open("rb") as handle:
        for _ in range(lines):
            line = handle.readline()
            if not line:
                break
            digest.update(line)
            consumed += 1
    return digest.hexdigest(), consumed


# --------------------------------------------------------------------------
# Target collection shape
# --------------------------------------------------------------------------
def parse_sharded(entry: dict[str, Any], where: str) -> dict[str, Any] | None:
    """Validates a manifest/migration `sharded` object."""
    sharded = entry.get("sharded")
    if sharded is None:
        return None
    if not isinstance(sharded, dict):
        raise MigrationError(f"{where}.sharded must be an object")
    unknown = set(sharded) - {"shards", "shard_key", "map_size"}
    if unknown:
        raise MigrationError(f"{where}.sharded has unknown keys: {sorted(unknown)}")
    shards = sharded.get("shards", 1)
    if isinstance(shards, bool) or not isinstance(shards, int) or shards < 1:
        raise MigrationError(f"{where}.sharded.shards must be a positive integer")
    key = sharded.get("shard_key", "hash")
    if key not in SHARD_KEY_VALUES:
        raise MigrationError(
            f"{where}.sharded.shard_key must be one of {list(SHARD_KEY_VALUES)}"
        )
    map_size = sharded.get("map_size")
    if map_size is not None and (
        isinstance(map_size, bool) or not isinstance(map_size, int) or map_size <= 0
    ):
        raise MigrationError(f"{where}.sharded.map_size must be a positive integer")
    out: dict[str, Any] = {"shards": shards, "shard_key": key}
    if map_size is not None:
        out["map_size"] = map_size
    return out


def parse_timeseries(entry: dict[str, Any], where: str) -> dict[str, Any] | None:
    """Validates a manifest/migration `timeseries` object."""
    settings = entry.get("timeseries")
    if settings is None:
        return None
    if not isinstance(settings, dict):
        raise MigrationError(f"{where}.timeseries must be an object")
    allowed = {
        "timeField",
        "time_field",
        "metaField",
        "meta_field",
        "granularity",
        "expireAfterSeconds",
        "bucket_max_docs",
        "bucket_max_bytes",
        "compression",
    }
    unknown = set(settings) - allowed
    if unknown:
        raise MigrationError(f"{where}.timeseries has unknown keys: {sorted(unknown)}")
    time_field = settings.get("timeField") or settings.get("time_field")
    if not isinstance(time_field, str) or not time_field:
        raise MigrationError(f"{where}.timeseries.timeField is required")
    meta_field = settings.get("metaField") or settings.get("meta_field")
    if meta_field is not None and (not isinstance(meta_field, str) or not meta_field):
        raise MigrationError(f"{where}.timeseries.metaField must be a non-empty string")
    out = {key: value for key, value in settings.items()}
    if out.get("metaField") is None and out.get("meta_field") is not None:
        out["metaField"] = out.pop("meta_field")
    return out


def sharded_index_rejection(index: dict[str, Any]) -> str | None:
    """Returns why a planned index cannot be created on a sharded collection.

    Only `_id` can be globally unique: every other unique index is enforced
    per shard, so the daemon rejects it with `unsupported_operation`. Detecting
    it before the copy keeps a migration from loading documents and only then
    failing the index (docs/migration.md).
    """
    fields = index.get("fields") or []
    if index.get("unique") and fields != ["_id"]:
        return (
            "global_unique: a unique index on "
            f"`{'+'.join(fields)}` would only be enforced per shard; "
            "only `_id` is globally unique on a sharded collection"
        )
    return None


def collection_info(db: Any, name: str) -> dict[str, Any] | None:
    """Reads one `collection_info` entry, tolerating an older daemon."""
    result = db.exec({"op": "list_collections"})
    for entry in result.get("collection_info", []):
        if entry.get("name") == name:
            return entry
    return None


def create_target(
    db: Any,
    name: str,
    *,
    sharded: dict[str, Any] | None = None,
    timeseries: dict[str, Any] | None = None,
    profile: str | None = None,
    ttl_seconds: int | None = None,
    columnar: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Creates a collection with the requested shape and returns its info.

    Existing collections are reused when their sharded flag matches; a
    documented TTL is reconciled with `set_collection_ttl` because the sharded
    create path records it on the catalog after creation.
    """
    if sharded is not None and timeseries is not None:
        if not timeseries.get("metaField"):
            raise MigrationError(
                "a sharded time-series collection requires `timeseries.metaField`; "
                "the shard key is hash(metaField)",
                code="invalid_query",
                collection=name,
            )
    if sharded is not None and profile == "vault":
        raise MigrationError(
            "`profile: vault` cannot be combined with `sharded`",
            code="invalid_collection_profile",
            collection=name,
        )
    if sharded is not None and profile == "standard":
        raise MigrationError(
            "`profile: standard` cannot be combined with `sharded`",
            code="invalid_collection_profile",
            collection=name,
        )

    existing = collection_info(db, name)
    if existing is not None:
        if sharded is not None and not existing.get("sharded"):
            raise MigrationError(
                f"collection {name!r} already exists and is not sharded; "
                "drop it or choose another target",
                code="collection_exists",
                collection=name,
            )
        # An ordinary `create_collection` now materialises a one-shard
        # sharded catalog, so reusing an existing sharded collection without
        # `--target-sharded` is the normal case. The caller reads the effective
        # `sharded` flag back from this function's return value.
        if ttl_seconds is not None:
            db.exec(
                {
                    "op": "set_collection_ttl",
                    "coll": name,
                    "ttl_seconds": ttl_seconds,
                }
            )
        return dict(existing, created=False)

    payload: dict[str, Any] = {"op": "create_collection", "coll": name}
    if timeseries is not None:
        payload["profile"] = "timeseries"
        payload["timeseries"] = timeseries
    elif sharded is not None:
        payload["profile"] = "columnar"
    elif profile:
        payload["profile"] = profile
    if columnar is not None and payload.get("profile") == "columnar":
        payload["columnar"] = columnar
    if ttl_seconds is not None and sharded is None:
        payload["ttl_seconds"] = ttl_seconds
    if sharded is not None:
        payload["sharded"] = sharded
    created = db.exec(payload)
    if ttl_seconds is not None and sharded is not None:
        db.exec(
            {
                "op": "set_collection_ttl",
                "coll": name,
                "ttl_seconds": ttl_seconds,
            }
        )
    info = collection_info(db, name)
    if info is None:
        info = {"name": name, **created}
    info["created"] = True
    return dict(info)


# --------------------------------------------------------------------------
# Per-shard progress
# --------------------------------------------------------------------------
def _evenness(rows: list[int]) -> dict[str, Any]:
    if not rows:
        return {"shards": 0, "min": 0, "max": 0, "avg": 0.0, "max_deviation_pct": 0.0}
    total = sum(rows)
    avg = total / len(rows)
    deviation = 0.0
    if avg > 0:
        deviation = max(abs(row - avg) for row in rows) / avg * 100.0
    return {
        "shards": len(rows),
        "min": min(rows),
        "max": max(rows),
        "avg": round(avg, 3),
        "max_deviation_pct": round(deviation, 3),
    }


def shard_progress(db: Any, name: str) -> dict[str, Any] | None:
    """Per-shard row counts and evenness for a sharded collection.

    Returns `None` for a standard (non-sharded) collection, where the daemon
    reports no `shard_details`.
    """
    try:
        metrics = db.exec({"op": "get_collection_metrics", "coll": name})
    except Exception:  # noqa: BLE001 - metrics are diagnostic, not a write gate
        return None
    details = metrics.get("shard_details")
    if not isinstance(details, list) or not details:
        return None
    shards = [
        {
            "shard": row.get("shard"),
            "rows": int(row.get("rows") or 0),
            "buckets": int(row.get("buckets") or 0),
        }
        for row in details
    ]
    rows = [row["rows"] for row in shards]
    return {
        "shards": shards,
        "total_rows": sum(rows),
        "evenness": _evenness(rows),
    }


def route_shard(db: Any, name: str, document_id: Any) -> int | None:
    """Returns the shard an `_id` routes to, for error reports."""
    if not isinstance(document_id, str):
        return None
    try:
        plan = db.exec({"op": "explain", "coll": name, "filter": {"_id": document_id}})
    except Exception:  # noqa: BLE001 - reporting must not mask the original error
        return None
    shard = plan.get("shard")
    return shard if isinstance(shard, int) else None


# --------------------------------------------------------------------------
# Writes
# --------------------------------------------------------------------------
def batch_request_id(collection: str, first_line: int, last_line: int, docs: int) -> str:
    """Deterministic idempotency key for one NDJSON batch."""
    raw = f"{collection}\0{first_line}\0{last_line}\0{docs}".encode("utf-8")
    return "mig-" + hashlib.sha256(raw).hexdigest()[:40]


def insert_batch(
    collection: Any,
    docs: list[dict[str, Any]],
    *,
    request_id: str | None = None,
    retries: int = 3,
) -> None:
    """Inserts one batch, retrying a sharded partial commit idempotently.

    A sharded `insert_many` commits shard by shard. `partial_commit` means some
    shards are durable; retrying the same `request_id` replays only the missing
    shards, so the batch converges without duplicates.
    """
    attempt = 0
    while True:
        try:
            collection.insert_many(docs, request_id=request_id)
            return
        except Exception as exc:  # noqa: BLE001 - NonoDBError type varies by caller
            code = getattr(exc, "code", "")
            if code == "partial_commit" and request_id and attempt < retries:
                attempt += 1
                continue
            raise


def insert_one_checked(
    collection: Any,
    doc: dict[str, Any],
    *,
    allow_retry_skip: bool,
) -> tuple[str, Exception | None]:
    """Inserts one document, isolating a per-record error.

    Returns `("inserted" | "skipped" | "error", error)`. `skipped` means the
    `_id` already exists with identical content and this document belongs to a
    batch that may have committed before its checkpoint was written.
    """
    try:
        collection.insert(doc)
        return "inserted", None
    except Exception as exc:  # noqa: BLE001
        code = getattr(exc, "code", "")
        if code == "duplicate_key" and allow_retry_skip and "_id" in doc:
            existing = collection.find_one({"_id": doc["_id"]})
            if existing is not None:
                try:
                    if document_bytes(existing) == document_bytes(doc):
                        return "skipped", None
                except MigrationError:
                    return "error", exc
        return "error", exc


def scan_target(collection: Any) -> tuple[ContentChecksum, int]:
    """Scans every target document with a keyset cursor.

    A plain `find({})` is rejected above the unbounded-find budget, so the
    checksum must stream. Cursors work on sharded collections and keep one
    page in memory.
    """
    checksum = ContentChecksum()
    count = 0
    cursor = collection.find_cursor(sort=[("_id", 1)], batch_size=500)
    for doc in cursor:
        checksum.add(doc)
        count += 1
    return checksum, count


# --------------------------------------------------------------------------
# Manifest / state I/O
# --------------------------------------------------------------------------
def atomic_write_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
    os.replace(temporary, path)


def load_json_state(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        value = json.loads(path.read_text())
    except ValueError as exc:
        raise MigrationError(f"invalid state file {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise MigrationError(f"state file {path} must contain a JSON object")
    return value
