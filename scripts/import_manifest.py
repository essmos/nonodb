#!/usr/bin/env python3
"""Import one or more NDJSON files into nonodb using a manifest.

The manifest format is documented in docs/migration.md and
docs/import-manifest.schema.json.

Each input file contains one JSON object per line. Values may use MongoDB
Extended JSON ($date, $numberLong, $numberDecimal, $binary, $oid, and so on).
The target collection is created on first write unless ttl_seconds is set.

A collection entry may ask for a sharded target:

    "sharded": {"shards": 10, "shard_key": "hash"}

The daemon routes every document by `_id`, so the importer streams one file and
the partitioning happens on the target side. `--resume` uses a checkpoint file
and the sharded `request_id` idempotency key, so a killed import continues
without duplicates. `--verify` checks the manifest count and content checksum
against the stored collection.

This is a migration helper, not part of the daemon. It uses the thin Python
client and the normal HTTP/JSON write path.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))
sys.path.insert(0, str(ROOT / "scripts"))

from nonodb import NonoDB, NonoDBError  # noqa: E402
from migration_common import (  # noqa: E402
    CHECKSUM_ALGO,
    ContentChecksum,
    MigrationError,
    atomic_write_json,
    batch_request_id,
    create_target,
    file_prefix_sha256,
    insert_batch,
    insert_one_checked,
    load_json_state,
    parse_sharded,
    parse_timeseries,
    route_shard,
    scan_target,
    shard_progress,
    sharded_index_rejection,
)


class ImportFailure(MigrationError):
    """A manifest, input file, or import operation failed."""


def _fail(message: str, **kwargs: Any) -> None:
    raise ImportFailure(message, **kwargs)


# --------------------------------------------------------------------------
# Manifest
# --------------------------------------------------------------------------
def _load_manifest(path: Path) -> dict[str, Any]:
    try:
        raw = path.read_text(encoding="utf-8")
        manifest = json.loads(raw)
    except OSError as exc:
        _fail(f"cannot read manifest {path}: {exc}")
    except ValueError as exc:
        _fail(f"invalid JSON in manifest {path}: {exc}")

    if not isinstance(manifest, dict):
        _fail("manifest must be a JSON object")
    if manifest.get("version") != 1:
        _fail("manifest version must be 1")

    on_error = manifest.get("on_error", "stop")
    if on_error not in ("stop", "continue"):
        _fail("manifest on_error must be 'stop' or 'continue'")

    collections = manifest.get("collections")
    if not isinstance(collections, list) or not collections:
        _fail("manifest collections must be a non-empty array")

    names: set[str] = set()
    for index, entry in enumerate(collections):
        where = f"collections[{index}]"
        if not isinstance(entry, dict):
            _fail(f"{where} must be an object")
        name = entry.get("name")
        filename = entry.get("file")
        if not isinstance(name, str) or not name:
            _fail(f"{where}.name must be a non-empty string")
        if name in names:
            _fail(f"duplicate collection name: {name}")
        names.add(name)
        if not isinstance(filename, str) or not filename:
            _fail(f"{where}.file must be a non-empty string")
        file_path = Path(filename)
        if not file_path.is_absolute():
            file_path = path.parent / file_path
        entry["_path"] = file_path.resolve()

        ttl = entry.get("ttl_seconds")
        if ttl is not None and (not isinstance(ttl, int) or isinstance(ttl, bool) or ttl <= 0):
            _fail(f"{where}.ttl_seconds must be a positive integer or null")

        count = entry.get("count")
        if count is not None and (
            isinstance(count, bool) or not isinstance(count, int) or count < 0
        ):
            _fail(f"{where}.count must be a non-negative integer")
        digest = entry.get("sha256")
        if digest is not None:
            if (
                not isinstance(digest, str)
                or len(digest) != 64
                or any(char not in "0123456789abcdef" for char in digest.lower())
            ):
                _fail(f"{where}.sha256 must be a 64-character hexadecimal string")

        entry["sharded"] = parse_sharded(entry, where)
        entry["timeseries"] = parse_timeseries(entry, where)
        if entry["sharded"] is not None and entry["timeseries"] is not None:
            if not entry["timeseries"].get("metaField"):
                _fail(
                    f"{where}.timeseries.metaField is required for a sharded "
                    "time-series collection"
                )

        indexes = entry.get("indexes", [])
        if not isinstance(indexes, list):
            _fail(f"{where}.indexes must be an array")
        for idx, definition in enumerate(indexes):
            iwhere = f"{where}.indexes[{idx}]"
            if not isinstance(definition, dict):
                _fail(f"{iwhere} must be an object")
            allowed = {
                "fields",
                "unique",
                "sparse",
                "include",
                "partial_filter_expression",
                "text",
                "geo",
            }
            unknown = set(definition) - allowed
            if unknown:
                _fail(f"{iwhere} has unknown keys: {sorted(unknown)}")
            fields = definition.get("fields")
            if not isinstance(fields, list) or not fields or not all(
                isinstance(field, str) and field for field in fields
            ):
                _fail(f"{iwhere}.fields must be a non-empty string array")
            unique = definition.get("unique", False)
            if not isinstance(unique, bool):
                _fail(f"{iwhere}.unique must be a boolean")
            sparse = definition.get("sparse", False)
            if not isinstance(sparse, bool):
                _fail(f"{iwhere}.sparse must be a boolean")
            include = definition.get("include", [])
            if not isinstance(include, list) or not all(
                isinstance(field, str) and field for field in include
            ):
                _fail(f"{iwhere}.include must be a string array")
            text = definition.get("text", False)
            geo = definition.get("geo", False)
            if not isinstance(text, bool) or not isinstance(geo, bool):
                _fail(f"{iwhere}.text/geo must be booleans")
            if text and geo:
                _fail(f"{iwhere} cannot be both text and geo")
            if (text or geo) and len(fields) != 1:
                _fail(f"{iwhere} text/geo indexes must name exactly one field")
            if (text or geo) and (unique or include or definition.get("partial_filter_expression")):
                _fail(f"{iwhere} text/geo indexes support only `fields` and `sparse`")

    return manifest


# --------------------------------------------------------------------------
# NDJSON reading
# --------------------------------------------------------------------------
def _stringify_id(value: Any, where: str) -> str:
    """Map common source _id types to a stable string for this importer.

    The NDJSON importer normalises `_id` to text for historical compatibility.
    ObjectId and UUID values are converted to their canonical text form;
    integer ids become decimal strings. Use scripts/nonodb-migrate.py
    --preserve-object-ids when the ObjectId `_id` type must be kept.
    """
    if isinstance(value, str):
        return value
    if isinstance(value, bool) or value is None:
        _fail(
            f"{where}: _id must be a string, ObjectId, UUID, binary, or number"
        )
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value.is_integer():
            return str(int(value))
        return repr(value)
    if isinstance(value, dict):
        if set(value) == {"$oid"} and isinstance(value["$oid"], str):
            oid = value["$oid"].lower()
            if len(oid) == 24 and all(char in "0123456789abcdef" for char in oid):
                return oid
            _fail(f"{where}: invalid $oid in _id")
        if set(value) == {"$uuid"} and isinstance(value["$uuid"], str):
            return value["$uuid"].lower()
        if "$binary" in value and isinstance(value["$binary"], dict):
            payload = value["$binary"]
            if isinstance(payload.get("base64"), str):
                return payload["base64"]
    _fail(f"{where}: unsupported _id type; convert it to a string before import")


def _iter_documents(path: Path) -> Iterator[tuple[int, bytes, dict[str, Any] | None, Exception | None]]:
    """Yields `(line_number, raw_line, doc, error)`.

    A parse or `_id` error is yielded instead of raised so `on_error:
    continue` can report the exact line and keep importing.
    """
    try:
        handle = path.open("rb")
    except OSError as exc:
        _fail(f"cannot read input file {path}: {exc}")

    with handle:
        for line_number, raw in enumerate(handle, 1):
            if not raw.strip():
                continue
            where = f"{path}:{line_number}"
            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError as exc:
                yield line_number, raw, None, ImportFailure(
                    f"{where}: invalid UTF-8: {exc}", line=line_number
                )
                continue
            try:
                doc = json.loads(text)
            except ValueError as exc:
                yield line_number, raw, None, ImportFailure(
                    f"{where}: invalid JSON: {exc}", code="invalid_json", line=line_number
                )
                continue
            if not isinstance(doc, dict):
                yield line_number, raw, None, ImportFailure(
                    f"{where}: each line must contain a JSON object",
                    code="invalid_document",
                    line=line_number,
                )
                continue
            if "_id" in doc:
                try:
                    doc["_id"] = _stringify_id(doc["_id"], where)
                except ImportFailure as exc:
                    exc.code = exc.code or "invalid_id"
                    yield line_number, raw, None, exc
                    continue
            yield line_number, raw, doc, None


def _encoded_size(doc: dict[str, Any]) -> int:
    return len(json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


# --------------------------------------------------------------------------
# Checkpoints
# --------------------------------------------------------------------------
def _state_path(args: argparse.Namespace) -> Path:
    return args.state if args.state is not None else args.manifest.with_suffix(
        args.manifest.suffix + ".state.json"
    )


def _manifest_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _load_state(args: argparse.Namespace, manifest_sha: str) -> dict[str, Any]:
    path = _state_path(args)
    state = load_json_state(path)
    if not state:
        return {"version": 1, "manifest_sha256": manifest_sha, "collections": {}}
    if state.get("manifest_sha256") != manifest_sha:
        _fail(
            f"state file {path} was written for a different manifest; "
            "move it away or import without --resume"
        )
    settings = state.get("settings", {})
    if settings and (
        settings.get("batch_size") != args.batch_size
        or settings.get("max_bytes") != args.max_bytes
    ):
        _fail(
            "resume requires the same --batch-size/--max-bytes as the "
            "interrupted run; the checkpoint records fixed batch boundaries"
        )
    return state


# --------------------------------------------------------------------------
# Import
# --------------------------------------------------------------------------
def _import_collection(
    db: NonoDB | None,
    entry: dict[str, Any],
    args: argparse.Namespace,
    on_error: str,
    state: dict[str, Any],
    errors_sink: list[dict[str, Any]],
) -> dict[str, Any]:
    name = entry["name"]
    path = entry["_path"]
    if not path.is_file():
        _fail(f"input file for collection {name!r} does not exist: {path}")

    sharded = entry["sharded"]
    timeseries = entry["timeseries"]
    warnings: list[str] = []
    errors: list[dict[str, Any]] = []
    rejected_indexes: list[dict[str, Any]] = []
    if sharded is not None:
        for definition in entry.get("indexes", []):
            reason = sharded_index_rejection(definition)
            if reason is None:
                continue
            rejected_indexes.append({"fields": definition["fields"], "reason": reason})
        if rejected_indexes and not args.skip_unsupported_indexes:
            fields = ", ".join(
                "+".join(item["fields"]) for item in rejected_indexes
            )
            _fail(
                f"collection {name!r}: a sharded collection cannot enforce a "
                f"unique index on {fields} globally; pass "
                "--skip-unsupported-indexes to import the documents and record "
                "the index as skipped",
                collection=name,
            )
        for item in rejected_indexes:
            warnings.append(f"index {item['fields']}: skipped ({item['reason']})")

    if not args.dry_run:
        assert db is not None
        create_target(
            db,
            name,
            sharded=sharded,
            timeseries=timeseries,
            ttl_seconds=entry.get("ttl_seconds"),
        )

    collection = db.collection(name) if db is not None and not args.dry_run else None
    collection_state: dict[str, Any] = {}
    if args.resume:
        collection_state = state.get("collections", {}).get(name, {})
    elif not args.dry_run and collection is not None:
        existing = collection.count()
        if existing and not args.allow_existing:
            _fail(
                f"target collection {name!r} already has {existing} documents; "
                "import into an empty collection, pass --allow-existing to append, "
                "or use --resume with the checkpoint from the interrupted run",
                collection=name,
            )

    resume_from = int(collection_state.get("lines_done", 0))
    prefix_hash = hashlib.sha256()
    if resume_from:
        if not args.dry_run:
            saved_prefix = collection_state.get("prefix_sha256")
            computed, consumed = file_prefix_sha256(path, resume_from)
            if consumed != resume_from or computed != saved_prefix:
                _fail(
                    f"collection {name!r}: the checkpoint covers {resume_from} "
                    "lines but the file bytes differ; refusing to resume over "
                    "changed input",
                    collection=name,
                )
            existing_docs = collection.count() if collection is not None else 0
            expected_docs = int(collection_state.get("docs_done", 0))
            if existing_docs < expected_docs:
                _fail(
                    f"collection {name!r}: the checkpoint expected {expected_docs} "
                    f"stored documents but the target has {existing_docs}; "
                    "the target was truncated, so the checkpoint cannot be resumed",
                    collection=name,
                )
        consumed = 0
        with path.open("rb") as handle:
            for _ in range(resume_from):
                line = handle.readline()
                if not line:
                    break
                prefix_hash.update(line)
                consumed += 1
        if consumed != resume_from:
            _fail(
                f"collection {name!r}: file is shorter than the checkpoint "
                f"({consumed} < {resume_from} lines)",
                collection=name,
            )
        print(
            f"  {name}: resuming after line {resume_from} "
            f"({collection_state.get('docs_done', 0)} documents already stored)",
            flush=True,
        )

    content = ContentChecksum.from_state(collection_state.get("content", {}))
    file_content = ContentChecksum.from_state(collection_state.get("file_content", {}))
    docs_done = int(collection_state.get("docs_done", 0))
    bytes_done = int(collection_state.get("bytes", 0))
    total_docs = int(collection_state.get("file_docs", 0))
    processed_upto = resume_from

    batch: list[tuple[int, dict[str, Any], bytes]] = []
    batch_bytes = 0
    first_line = 0
    last_line = 0

    def save_state(complete: bool) -> None:
        state.setdefault("collections", {})[name] = {
            "lines_done": lines_read if complete else processed_upto,
            "docs_done": docs_done,
            "bytes": bytes_done,
            "content": content.to_state(),
            "file_content": file_content.to_state(),
            "file_docs": total_docs,
            "prefix_sha256": prefix_hash.hexdigest(),
            "complete": complete,
            "sharded": bool(sharded),
            "errors": errors,
        }
        if not args.dry_run:
            atomic_write_json(_state_path(args), state)

    def record_error(
        line: int,
        exc: Exception,
        *,
        doc: dict[str, Any] | None = None,
    ) -> None:
        code = getattr(exc, "code", None) or "import_error"
        message = getattr(exc, "message", None) or str(exc)
        document_id = doc.get("_id") if isinstance(doc, dict) else None
        shard = None
        if db is not None and isinstance(document_id, str):
            shard = route_shard(db, name, document_id)
        entry_error = {
            "collection": name,
            "line": line,
            "id": document_id,
            "shard": shard,
            "code": code,
            "message": message,
        }
        errors.append(entry_error)
        errors_sink.append(entry_error)
        print(
            f"  {name}: line {line}"
            + (f" shard {shard}" if shard is not None else "")
            + f": {code}: {message}",
            flush=True,
        )

    def finish_batch(batch_last_line: int) -> None:
        nonlocal batch, batch_bytes, first_line, last_line
        nonlocal docs_done, bytes_done, processed_upto
        for _, _doc, raw in batch:
            prefix_hash.update(raw)
        bytes_done += sum(_encoded_size(doc) for _, doc, _raw in batch)
        processed_upto = batch_last_line
        last_line = batch_last_line
        batch = []
        batch_bytes = 0
        first_line = 0
        save_state(False)

    def flush(*, allow_retry_skip: bool) -> None:
        nonlocal batch, batch_bytes, first_line, last_line, docs_done
        if not batch:
            return
        if args.dry_run or collection is None:
            for _, doc, _raw in batch:
                content.add(doc)
            docs_done += len(batch)
            batch = []
            batch_bytes = 0
            first_line = 0
            last_line = 0
            return

        batch_last_line = last_line
        docs = [doc for _, doc, _raw in batch]
        request_id = batch_request_id(name, first_line, batch_last_line, len(docs))
        try:
            insert_batch(collection, docs, request_id=request_id)
            for _, doc, _raw in batch:
                content.add(doc)
            docs_done += len(docs)
            finish_batch(batch_last_line)
            return
        except Exception as exc:  # noqa: BLE001
            partial = getattr(exc, "code", "") == "partial_commit"
            if on_error == "stop" and not partial:
                record_error(first_line, exc, doc=docs[0] if docs else None)
                save_state(False)
                raise ImportFailure(
                    f"collection {name!r}, lines {first_line}-{batch_last_line}: "
                    f"{getattr(exc, 'code', 'error')}: "
                    f"{getattr(exc, 'message', str(exc))}",
                    collection=name,
                    line=first_line,
                ) from exc
            if partial:
                # The batch may have committed on some shards. The retry loop
                # already used the same request id; per-record isolation below
                # treats an identical existing document as committed.
                allow_retry_skip = True
            print(
                f"  {name}: batch at lines {first_line}-{batch_last_line} failed "
                f"({getattr(exc, 'code', 'error')}); isolating records",
                flush=True,
            )
            for line, doc, _raw in batch:
                status, error = insert_one_checked(
                    collection, doc, allow_retry_skip=allow_retry_skip
                )
                if status in ("inserted", "skipped"):
                    content.add(doc)
                    docs_done += 1
                    continue
                assert error is not None
                record_error(line, error, doc=doc)
                if on_error == "stop":
                    save_state(False)
                    raise ImportFailure(
                        f"collection {name!r}, line {line}: "
                        f"{getattr(error, 'code', 'error')}: "
                        f"{getattr(error, 'message', str(error))}",
                        collection=name,
                        line=line,
                    ) from error
            finish_batch(batch_last_line)

    retry_batch = bool(resume_from)
    batch_number = 0
    lines_read = resume_from
    for line_number, raw, doc, error in _iter_documents(path):
        lines_read = line_number
        if line_number <= resume_from:
            prefix_hash.update(raw)
            continue
        if error is not None:
            if on_error == "stop":
                prefix_hash.update(raw)
                save_state(False)
                raise ImportFailure(
                    getattr(error, "message", str(error)),
                    collection=name,
                    line=line_number,
                ) from error
            record_error(line_number, error)
            total_docs += 1
            prefix_hash.update(raw)
            processed_upto = line_number
            save_state(False)
            continue
        assert doc is not None
        size = _encoded_size(doc)
        if size > args.max_bytes:
            exc = ImportFailure(
                f"{path}:{line_number}: document is {size} bytes, "
                f"above --max-bytes={args.max_bytes}",
                code="document_too_large",
                line=line_number,
            )
            if on_error == "stop":
                prefix_hash.update(raw)
                save_state(False)
                raise exc
            file_content.add(doc)
            record_error(line_number, exc, doc=doc)
            total_docs += 1
            prefix_hash.update(raw)
            processed_upto = line_number
            save_state(False)
            continue
        if batch and (len(batch) >= args.batch_size or batch_bytes + size > args.max_bytes):
            flush(allow_retry_skip=retry_batch)
            retry_batch = False
            batch_number += 1
            if args.progress_every and batch_number % args.progress_every == 0:
                _print_progress(db, name)
        if not batch:
            first_line = line_number
        file_content.add(doc)
        batch.append((line_number, doc, raw))
        batch_bytes += size
        last_line = line_number
        total_docs += 1

    if not args.dry_run:
        flush(allow_retry_skip=retry_batch)
        processed_upto = lines_read
        save_state(True)

    shard_report = None
    if not args.dry_run and db is not None and collection is not None:
        shard_report = shard_progress(db, name)
        if sharded is not None and shard_report is not None:
            if shard_report["total_rows"] != docs_done:
                _fail(
                    f"collection {name!r}: per-shard rows "
                    f"{shard_report['total_rows']} != imported {docs_done}",
                    collection=name,
                )
        target_sum, target_count = scan_target(collection)
        if target_count != docs_done:
            _fail(
                f"collection {name!r}: target count {target_count} != "
                f"imported {docs_done}",
                collection=name,
            )
        if target_sum.hex() != content.hex():
            _fail(
                f"collection {name!r}: target content checksum "
                f"{target_sum.hex()} != imported {content.hex()}",
                collection=name,
            )

    expected_count = entry.get("count")
    expected_sum = entry.get("sha256")
    if expected_count is not None and total_docs != expected_count:
        _fail(
            f"collection {name!r}: manifest count {expected_count} != "
            f"{total_docs} documents in {path}",
            collection=name,
        )
    if expected_sum is not None and file_content.hex() != expected_sum.lower():
        _fail(
            f"collection {name!r}: manifest sha256 {expected_sum} != "
            f"{file_content.hex()} recomputed from {path}",
            collection=name,
        )

    if not args.dry_run and collection is not None and not args.skip_indexes:
        _create_indexes(collection, entry, rejected_indexes, warnings)
        if shard_report is not None:
            shard_report = shard_progress(db, name)

    return {
        "name": name,
        "file": str(path),
        "documents": docs_done,
        "file_documents": total_docs,
        "bytes": bytes_done,
        "content": content.to_state(),
        "file_content": file_content.to_state(),
        "sharded": bool(sharded),
        "shards": shard_report["shards"] if shard_report else None,
        "shard_rows_total": shard_report["total_rows"] if shard_report else None,
        "evenness": shard_report["evenness"] if shard_report else None,
        "timeseries": timeseries,
        "ttl_seconds": entry.get("ttl_seconds"),
        "warnings": warnings,
        "skipped_indexes": rejected_indexes,
        "errors": errors,
        "resumed_from_line": resume_from,
    }

def _print_progress(db: NonoDB | None, name: str) -> None:
    if db is None:
        return
    progress = shard_progress(db, name)
    if progress is None:
        return
    rows = " ".join(str(row["rows"]) for row in progress["shards"])
    print(
        f"  {name}: shard rows [{rows}] total {progress['total_rows']} "
        f"max deviation {progress['evenness']['max_deviation_pct']}%",
        flush=True,
    )


def _scan_file_checksum(path: Path, on_error: str) -> dict[str, Any]:
    checksum = ContentChecksum()
    for line_number, _raw, doc, error in _iter_documents(path):
        if error is not None:
            if on_error == "stop":
                raise ImportFailure(
                    getattr(error, "message", str(error)), line=line_number
                ) from error
            continue
        assert doc is not None
        checksum.add(doc)
    return checksum.to_state()


def _create_indexes(
    collection: Any,
    entry: dict[str, Any],
    rejected: list[dict[str, Any]],
    warnings: list[str],
) -> None:
    rejected_fields = {tuple(item["fields"]) for item in rejected}
    name = entry["name"]
    for definition in entry.get("indexes", []):
        fields = definition["fields"]
        if tuple(fields) in rejected_fields:
            continue
        try:
            if definition.get("text"):
                collection.create_text_index(fields[0])
            elif definition.get("geo"):
                collection.create_index(fields=fields, geo=True, sparse=definition.get("sparse", False))
            else:
                collection.create_index(
                    fields=fields,
                    unique=definition.get("unique", False),
                    sparse=definition.get("sparse", False),
                    include=definition.get("include") or None,
                    partial_filter_expression=definition.get("partial_filter_expression"),
                )
        except NonoDBError as exc:
            if exc.code == "unsupported_operation" and entry.get("sharded") is not None:
                warnings.append(f"index {fields}: skipped ({exc.message})")
                continue
            _fail(
                f"collection {name!r}: could not create index {fields}: "
                f"{exc.code}: {exc.message}",
                collection=name,
            )


# --------------------------------------------------------------------------
# Plan (dry run) and verify
# --------------------------------------------------------------------------
def _plan(manifest: dict[str, Any], args: argparse.Namespace) -> int:
    on_error = args.on_error or manifest.get("on_error", "stop")
    changed = False
    total_docs = 0
    total_bytes = 0
    for entry in manifest["collections"]:
        path = entry["_path"]
        if not path.is_file():
            _fail(f"input file for collection {entry['name']!r} does not exist: {path}")
        checksum = ContentChecksum()
        bytes_total = 0
        errors = 0
        for line_number, _raw, doc, error in _iter_documents(path):
            if error is not None:
                errors += 1
                if on_error == "stop":
                    raise ImportFailure(
                        getattr(error, "message", str(error)), line=line_number
                    ) from error
                print(f"  warning: {getattr(error, 'message', str(error))}", flush=True)
                continue
            assert doc is not None
            size = _encoded_size(doc)
            if size > args.max_bytes:
                if on_error == "stop":
                    _fail(
                        f"{path}:{line_number}: document is {size} bytes, "
                        f"above --max-bytes={args.max_bytes}"
                    )
                errors += 1
                continue
            checksum.add(doc)
            bytes_total += size
        if entry.get("count") is not None and entry["count"] != checksum.documents:
            _fail(
                f"collection {entry['name']!r}: manifest count {entry['count']} "
                f"!= {checksum.documents} documents in {path}"
            )
        if entry.get("sha256") is not None and entry["sha256"].lower() != checksum.hex():
            _fail(
                f"collection {entry['name']!r}: manifest sha256 {entry['sha256']} "
                f"!= {checksum.hex()} recomputed from {path}"
            )
        total_docs += checksum.documents
        total_bytes += bytes_total
        print(
            f"  {entry['name']}: {checksum.documents} documents, {bytes_total} bytes, "
            f"{CHECKSUM_ALGO} {checksum.hex()}"
            + (f", {errors} records skipped" if errors else ""),
            flush=True,
        )
        if args.update_manifest:
            entry["count"] = checksum.documents
            entry["sha256"] = checksum.hex()
            changed = True
    if args.update_manifest and changed:
        out = {key: value for key, value in manifest.items() if not key.startswith("_")}
        for entry in out["collections"]:
            for key in [key for key in entry if key.startswith("_")]:
                entry.pop(key, None)
            if entry.get("sharded") is None:
                entry.pop("sharded", None)
            if entry.get("timeseries") is None:
                entry.pop("timeseries", None)
        atomic_write_json(args.manifest, out)
        print(f"updated manifest {args.manifest} with count/sha256", flush=True)
    print(
        f"Would import {total_docs} documents from "
        f"{len(manifest['collections'])} collections ({total_bytes} bytes)."
    )
    return 0


def _verify(manifest: dict[str, Any], db: NonoDB, args: argparse.Namespace) -> int:
    report: dict[str, Any] = {"ok": False, "collections": [], "errors": []}
    failed = False
    for entry in manifest["collections"]:
        name = entry["name"]
        collection = db.collection(name)
        target = db.collection_info(name)
        if target is None:
            report["errors"].append({"collection": name, "error": "collection is missing"})
            failed = True
            continue
        if entry.get("sharded") is not None and not target.get("sharded"):
            report["errors"].append(
                {"collection": name, "error": "collection is not sharded"}
            )
            failed = True
        file_checksum = _scan_file_checksum(entry["_path"], "stop")
        target_sum, target_count = scan_target(collection)
        progress = shard_progress(db, name)
        result = {
            "name": name,
            "manifest_count": entry.get("count"),
            "file_count": file_checksum["documents"],
            "target_count": target_count,
            "manifest_sha256": entry.get("sha256"),
            "file_sha256": file_checksum["value"],
            "target_sha256": target_sum.hex(),
            "sharded": bool(target.get("sharded")),
            "shards": progress["shards"] if progress else None,
            "shard_rows_total": progress["total_rows"] if progress else None,
            "evenness": progress["evenness"] if progress else None,
        }
        if entry.get("count") is None or entry.get("sha256") is None:
            result["error"] = "manifest entry has no count/sha256"
            failed = True
        elif file_checksum["value"] != entry["sha256"].lower():
            result["error"] = "file content does not match the manifest"
            failed = True
        elif target_count != entry["count"]:
            result["error"] = "target count does not match the manifest"
            failed = True
        elif target_sum.hex() != entry["sha256"].lower():
            result["error"] = "target content does not match the manifest"
            failed = True
        elif progress is not None and progress["total_rows"] != target_count:
            result["error"] = "per-shard rows do not sum to the target count"
            failed = True
        result["ok"] = "error" not in result
        report["collections"].append(result)
        print(
            f"  {name}: target {target_count} docs, "
            f"{'PASS' if result['ok'] else 'FAIL: ' + result['error']}",
            flush=True,
        )
        if progress is not None:
            rows = " ".join(str(row["rows"]) for row in progress["shards"])
            print(f"    shard rows [{rows}]", flush=True)
    report["ok"] = not failed
    if args.report:
        atomic_write_json(args.report, report)
    if failed:
        print("verification failed", file=sys.stderr)
        return 1
    print(
        f"Verified {len(manifest['collections'])} collections: count and "
        f"{CHECKSUM_ALGO} checksum match the manifest."
    )
    return 0


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Import NDJSON files into nonodb using a v1 import manifest."
    )
    parser.add_argument("manifest", type=Path, help="path to import-manifest.json")
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--socket", help="Unix socket path (default: NONODB_SOCK)")
    target.add_argument("--url", help="HTTP/TLS base URL, e.g. https://db:7878")
    parser.add_argument(
        "--token",
        help="bearer token; defaults to NONODB_TOKEN",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="maximum documents per insert_many request (default: 500)",
    )
    parser.add_argument(
        "--max-bytes",
        type=int,
        default=3_000_000,
        help="maximum encoded bytes per request (default: 3000000)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="validate the manifest and files without writing",
    )
    parser.add_argument(
        "--update-manifest",
        action="store_true",
        help="with --dry-run, write the computed count/sha256 into the manifest",
    )
    parser.add_argument(
        "--skip-indexes",
        action="store_true",
        help="import documents but do not create manifest indexes",
    )
    parser.add_argument(
        "--skip-unsupported-indexes",
        action="store_true",
        help="on a sharded target, import anyway and record unique non-_id indexes as skipped",
    )
    parser.add_argument(
        "--state",
        type=Path,
        help="checkpoint file (default: <manifest>.state.json)",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="continue from the checkpoint instead of failing on a non-empty target",
    )
    parser.add_argument(
        "--allow-existing",
        action="store_true",
        help="append to a non-empty target without a checkpoint",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="compare stored collections with the manifest count and sha256; write nothing",
    )
    parser.add_argument(
        "--on-error",
        choices=["stop", "continue"],
        help="override the manifest on_error policy",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="per-request timeout in seconds (default: 120)",
    )
    parser.add_argument(
        "--progress-every",
        type=int,
        default=20,
        help="print per-shard rows every N batches (0 disables, default: 20)",
    )
    parser.add_argument("--report", type=Path, help="write a JSON import report")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.batch_size <= 0:
        print("--batch-size must be positive", file=sys.stderr)
        return 2
    if args.max_bytes <= 0:
        print("--max-bytes must be positive", file=sys.stderr)
        return 2
    if args.progress_every < 0:
        print("--progress-every must be zero or positive", file=sys.stderr)
        return 2
    if args.verify and (args.dry_run or args.resume or args.update_manifest):
        print("--verify cannot be combined with --dry-run/--resume/--update-manifest", file=sys.stderr)
        return 2

    try:
        manifest = _load_manifest(args.manifest.resolve())
        on_error = args.on_error or manifest.get("on_error", "stop")
        if args.on_error:
            manifest["on_error"] = args.on_error
        if args.skip_indexes:
            for entry in manifest["collections"]:
                entry["indexes"] = []
        if args.dry_run:
            return _plan(manifest, args)

        db = NonoDB(
            socket_path=args.socket,
            base_url=args.url,
            token=args.token,
            timeout=args.timeout,
        )
        if not db.health():
            _fail("nonodb health check failed")

        if args.verify:
            try:
                return _verify(manifest, db, args)
            finally:
                db.close()

        manifest_sha = _manifest_sha256(args.manifest.resolve())
        if args.resume:
            state = _load_state(args, manifest_sha)
        else:
            state = {
                "version": 1,
                "manifest_sha256": manifest_sha,
                "collections": {},
            }
        state["settings"] = {"batch_size": args.batch_size, "max_bytes": args.max_bytes}
        report: dict[str, Any] = {
            "version": 1,
            "manifest": str(args.manifest.resolve()),
            "manifest_sha256": manifest_sha,
            "on_error": on_error,
            "resume": args.resume,
            "collections": [],
            "ok": False,
        }
        total_docs = 0
        total_bytes = 0
        total_errors = 0
        errors_sink: list[dict[str, Any]] = []
        for entry in manifest["collections"]:
            print(
                f"Collection {entry['name']!r} <- {entry['_path']}",
                flush=True,
            )
            result = _import_collection(
                db, entry, args, on_error, state, errors_sink
            )
            report["collections"].append(result)
            total_docs += result["documents"]
            total_bytes += result["bytes"]
            total_errors += len(result["errors"])
            print(
                f"  {entry['name']}: {result['documents']} documents "
                f"({result['bytes']} bytes)"
                + (
                    f", shard rows [{ ' '.join(str(row['rows']) for row in result['shards']) }]"
                    if result.get("shards")
                    else ""
                ),
                flush=True,
            )
        report["documents"] = total_docs
        report["bytes"] = total_bytes
        report["errors"] = total_errors
        report["collection_errors"] = errors_sink
        report["status"] = "completed_with_errors" if total_errors else "completed"
        report["ok"] = True
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        if args.report:
            atomic_write_json(args.report, report)
        db.close()
        print(
            f"Imported {total_docs} documents from "
            f"{len(manifest['collections'])} collections ({total_bytes} bytes)"
            + (f" with {total_errors} record errors" if total_errors else "")
            + "."
        )
        return 0
    except ImportFailure as exc:
        if args.report:
            atomic_write_json(
                args.report,
                {
                    "version": 1,
                    "manifest": str(args.manifest.resolve()),
                    "on_error": locals().get("on_error", "stop"),
                    "ok": False,
                    "error": exc.message,
                    "collection": exc.collection,
                    "line": exc.line,
                    "errors": locals().get("errors_sink", []),
                },
            )
        print(f"import failed: {exc.message}", file=sys.stderr)
        return 1
    except NonoDBError as exc:
        print(f"nonodb error: {exc.code}: {exc.message}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
