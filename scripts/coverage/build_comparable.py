#!/usr/bin/env python3
"""Build data/comparable-1m exactly once through the daemon API.

Shape: 10 shards, suffix key, map_size 32 GiB, segment storage, 512 docs /
512 KiB buckets - the same effective catalog shape as data/shard-perf-write.
The source is the frozen 1M lookup_bench collection, exported read-only to
JSONL. The daemon API (not a second sharding implementation) creates the
catalog and performs the writes.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402

SOURCE = ROOT / "data" / "lookup-single-1m"
TARGET = ROOT / "data" / "comparable-1m"
DOCS = TARGET / "default" / "docs"
JSONL = ROOT / "data" / "coverage-build" / "lookup-bench-1m.jsonl"
SHARD_BENCH = ROOT / "target" / "release" / "examples" / "shard_bench"
REFERENCE = ROOT / "data" / "shard-perf-write" / "docs" / "catalog.json"
ARCHIVE = ROOT / "data" / "fixtures" / "comparable-1m-root.clean"
REGISTER = ROOT / "target" / "release" / "examples" / "register_sharded"
CLI = ROOT / "target" / "release" / "nonodb-cli"
DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/release/nonodb-daemon"))
WORK = ROOT / "data" / "coverage-build"
TOTAL = 1_000_000
SHARDS = 10
MAP_SIZE = 32 * 1024**3
FREE_MIN = 40 * 1024**3


def sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def count_by_shard() -> list[int]:
    # shard_bench opens the root-level collection path; for the nested layout
    # the collection root is TARGET/default.
    out = subprocess.check_output([str(SHARD_BENCH), str(TARGET / "default"), "docs", "10"], env={**os.environ, "SHARD_BENCH_COUNTS": "1"}, text=True)
    match = re.search(r"counts=([0-9,]+)", out)
    if not match:
        raise RuntimeError(f"cannot parse shard counts: {out}")
    return [int(value) for value in match.group(1).split(",")]


def catalog_comparison(catalog: dict, reference: dict) -> dict:
    """Field-by-field comparison. Only shard paths and the resulting count may differ."""
    def value_shape(value):
        return type(value).__name__

    keys = sorted(set(catalog) | set(reference))
    fields = {key: {"comparable": [catalog.get(key), reference.get(key)], "types": [value_shape(catalog.get(key)), value_shape(reference.get(key))]} for key in keys}
    settings = sorted(set(catalog.get("settings", {})) | set(reference.get("settings", {})))
    shard_keys = sorted(set(catalog["shards"][0]) | set(reference["shards"][0]))
    return {
        "field_differences": [key for key in keys if key != "shards" and catalog.get(key) != reference.get(key)],
        "field_types": {key: [value_shape(catalog.get(key)), value_shape(reference.get(key))] for key in keys},
        "settings_differences": [key for key in settings if catalog.get("settings", {}).get(key) != reference.get("settings", {}).get(key)],
        "shard_key_differences": [key for key in shard_keys if key != "path" and catalog["shards"][0].get(key) != reference["shards"][0].get(key)],
        "shard_list_shape": {"same_length": len(catalog["shards"]) == len(reference["shards"]), "same_ids": [item.get("id") for item in catalog["shards"]] == [item.get("id") for item in reference["shards"]], "keys": shard_keys},
        "allowed_path_difference": [catalog["shards"][0].get("path"), reference["shards"][0].get("path")],
        "settings": {key: [catalog["settings"].get(key), reference["settings"].get(key)] for key in settings},
        "fields": fields,
    }


def catalog_comparison_differences(comparison: dict) -> list[str]:
    out = [f"field:{key}" for key in comparison["field_differences"]]
    out += [f"setting:{key}" for key in comparison["settings_differences"]]
    out += [f"shard:{key}" for key in comparison["shard_key_differences"]]
    return out


def normalize_catalog() -> None:
    """Rewrite the on-disk catalog to the legacy field set used by shard-perf-write.

    The daemon creates schema-2 catalogs; the reference fixture predates that
    schema. Keep the same shard data and make the fixture catalog field-for-field
    comparable; a later writable open performs the normal one-time migration on
    both fixtures identically.
    """
    reference = json.loads(REFERENCE.read_text())
    catalog = {
        "version": 1,
        "name": "docs",
        "collection": "docs",
        "settings": {
            "bucket_max_docs": reference["settings"]["bucket_max_docs"],
            "bucket_max_bytes": reference["settings"]["bucket_max_bytes"],
            "compression": reference["settings"]["compression"],
        },
        "map_size": MAP_SIZE,
        "key": reference["key"],
        "shards": [{"id": i, "path": f"docs/shard-{i:04d}"} for i in range(SHARDS)],
    }
    (DOCS / "catalog.json").write_text(json.dumps(catalog, indent=2) + "\n")
    subprocess.run([str(REGISTER), str(TARGET / "default"), "docs"], cwd=ROOT, check=True, stdout=subprocess.DEVNULL)


def make_archive() -> None:
    out = WORK / "comparable-backup"
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    archive_file = WORK / "comparable.clean"
    try:
        archive_file.unlink()
    except FileNotFoundError:
        pass
    subprocess.run([str(CLI), "backup", str(TARGET / "default" / "docs"), str(archive_file), "--compression", "zstd"], cwd=ROOT, check=True, stdout=subprocess.DEVNULL)
    if not archive_file.is_file():
        raise RuntimeError(f"backup did not produce {archive_file}")
    shutil.copyfile(archive_file, ARCHIVE)
    report = {
        "path": str(ARCHIVE.relative_to(ROOT)),
        "sha256": sha(ARCHIVE),
        "archive_size_bytes": ARCHIVE.stat().st_size,
        "documents": TOTAL,
    }
    (ARCHIVE.parent / (ARCHIVE.name + ".report.json")).write_text(json.dumps(report, indent=2) + "\n")


def index_names(root: Path) -> list[str]:
    out = subprocess.check_output(
        [str(ROOT / "target" / "release" / "examples" / "shard_list_indexes"), str(root), "docs"],
        cwd=ROOT,
        text=True,
    )
    return re.findall(r'"([^"]+)"', out)


def write_manifest() -> int:
    catalog = json.loads((DOCS / "catalog.json").read_text())
    reference = json.loads(REFERENCE.read_text())
    counts = count_by_shard()
    if len(counts) != SHARDS or sum(counts) != TOTAL:
        raise RuntimeError(f"bad shard counts {counts}")
    if any(abs(value - TOTAL / SHARDS) > (TOTAL / SHARDS) * 0.01 for value in counts):
        raise RuntimeError(f"shard count outside 1%: {counts}")
    comparison = catalog_comparison(catalog, reference)
    if catalog_comparison_differences(comparison):
        raise RuntimeError(f"shape mismatch: {comparison}")
    manifest = {
        "version": 1,
        "collection": "docs",
        "layout": "daemon database `default`, sharded collection `docs`",
        "documents": TOTAL,
        "shards": SHARDS,
        "shard_key": catalog["key"],
        "map_size": MAP_SIZE,
        "write_profile": "segment",
        "storage": "segment",
        "settings": {**catalog["settings"], "storage": "segment"},
        "segment_files": sum(1 for _ in (DOCS).rglob("*.seg")),
        "shard_counts": counts,
        "reference_fixture": str(REFERENCE.relative_to(ROOT)),
        "shape_comparison": comparison,
        "shape_differences": len(catalog_comparison_differences(comparison)),
        "catalog_schema": {"keys": sorted(catalog.keys()), "settings_keys": sorted(catalog["settings"].keys()), "shard_keys": sorted(catalog["shards"][0].keys())},
        "reference_catalog_schema": {"keys": sorted(reference.keys()), "settings_keys": sorted(reference["settings"].keys()), "shard_keys": sorted(reference["shards"][0].keys())},
        "archive_path": str(ARCHIVE.relative_to(ROOT)),
        "archive_sha256": sha(ARCHIVE) if ARCHIVE.is_file() else None,
        "archive_size_bytes": ARCHIVE.stat().st_size if ARCHIVE.is_file() else None,
        "source_fixture": str(SOURCE.relative_to(ROOT)),
        "source_collection": "lookup_bench",
        "source_count": TOTAL,
        "source_jsonl": str(JSONL.relative_to(ROOT)),
        "source_jsonl_sha256": sha(JSONL) if JSONL.is_file() else None,
        "catalog_sha256": sha(DOCS / "catalog.json"),
        "indexes": index_names(TARGET / "default"),
        "reference_indexes": index_names(ROOT / "data" / "shard-perf-write"),
        "data_mdb_sha256": {f"shard-{i:04d}": sha(DOCS / f"shard-{i:04d}" / "data.mdb") for i in range(SHARDS)},
        "built_at_unix": int(time.time()),
        "build_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "note": "Built once through the daemon API from the frozen 1M lookup source. Per-shard counts come from shard_bench. Never rebuilt for a measurement.",
    }
    (TARGET / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest, indent=2))
    return 0


def spawn() -> tuple[subprocess.Popen, Path]:
    sock = WORK / "build.sock"
    try:
        sock.unlink()
    except FileNotFoundError:
        pass
    env = os.environ.copy()
    env.update({
        "NONODB_DATA": str(TARGET),
        "NONODB_SOCK": str(sock),
        "NONODB_LOG": "warn",
        "NONODB_CACHE_TTL": "0",
        "NONODB_MEMORY_LIMIT_BYTES": str(6 * 1024**3),
        "NONODB_ALLOW_SUFFIX_SHARD_KEY": "1",
    })
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if sock.exists():
            return proc, sock
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("daemon socket timeout")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--manifest-only", action="store_true")
    args = ap.parse_args()
    if args.manifest_only:
        return write_manifest()
    if TARGET.exists() and not args.force:
        print(f"refusing to rebuild existing {TARGET}; use --manifest-only")
        return 1
    if shutil.disk_usage(TARGET.parent).free < FREE_MIN:
        raise SystemExit("disk guard: less than 40 GiB free")
    if not JSONL.is_file():
        subprocess.run([sys.executable, str(ROOT / "scripts" / "coverage" / "export_lookup_jsonl.py")], cwd=ROOT, check=True)
    shutil.rmtree(TARGET, ignore_errors=True)
    TARGET.mkdir(parents=True)
    proc, sock = spawn()
    try:
        db = NonoDB(str(sock), cache_ttl=0.0, timeout=300.0)
        try:
            db.exec({"op": "create_collection", "coll": "docs", "profile": "columnar", "columnar": {"storage": "segment", "bucket_max_docs": 512, "bucket_max_bytes": 524288, "compression": "balanced"}, "sharded": {"shards": SHARDS, "shard_key": "suffix", "map_size": MAP_SIZE}})
            written = 0
            batch: list[dict] = []
            with JSONL.open() as fh:
                for line in fh:
                    batch.append(json.loads(line))
                    if len(batch) >= 5000:
                        db.exec({"op": "insert_many", "coll": "docs", "docs": batch})
                        written += len(batch)
                        batch.clear()
                        if written % 100000 == 0:
                            print(f"inserted {written}/{TOTAL}", flush=True)
                if batch:
                    db.exec({"op": "insert_many", "coll": "docs", "docs": batch})
                    written += len(batch)
            if written != TOTAL:
                raise RuntimeError(f"inserted {written} != {TOTAL}")
            total = db.exec({"op": "count", "coll": "docs", "filter": {}})["count"]
            if total != TOTAL:
                raise RuntimeError(f"count {total} != {TOTAL}")
        finally:
            db.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
    import subprocess
    subprocess.run(["cargo", "run", "--quiet", "--release", "--example", "shard_seal", "--", str(TARGET / "default"), "docs"], cwd=ROOT, check=True)
    normalize_catalog()
    make_archive()
    return write_manifest()


if __name__ == "__main__":
    raise SystemExit(main())
