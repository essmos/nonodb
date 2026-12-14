#!/usr/bin/env python3
"""T19f: verify the frozen comparable-1M fixture without rebuilding anything.

The 1M side of the scaling contract is `data/comparable-1m`.  It must have the
same shape as the frozen 100M side (`data/shard-perf-write`): 10 shards, the
segment storage profile, the same shard key and catalog settings, exactly
1,000,000 documents split within 1% of 100,000 per shard.

This script verifies three independent things:

1. the frozen archive `data/fixtures/comparable-1m-root.clean` restores to
   10 shards / 1,000,000 documents / exact per-shard counts, and its manifest
   checksum matches the manifest of record;
2. the live working copy `data/comparable-1m/default/docs` still holds the same
   per-shard counts (later measurement sessions may add *other collections* to
   the database, which is recorded as contamination, not a count change);
3. the catalog shape equals the 100M reference catalog on every field that
   defines the fixture (name, collection, key, map_size, settings, shard count
   and ids, columnar profile, segment storage).  Catalog fields that every write
   session advances (`version`, `replication_epoch`, `indexes`, `health`, shard
   `rows`) are reported as volatile drift instead of being compared.

No daemon, no cargo build, no dataset rebuild.  Read-only restore goes to a
throw-away temp root.  Exit code is 0 only when every hard check passes.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CLI = Path(os.environ.get("NONODB_CLI", ROOT / "target/release/nonodb-cli"))
FIXTURE = ROOT / "data" / "comparable-1m"
LIVE_DOCS = FIXTURE / "default" / "docs"
MANIFEST = FIXTURE / "manifest.json"
ARCHIVE = ROOT / "data" / "fixtures" / "comparable-1m-root.clean"
ARCHIVE_REPORT = ROOT / "data" / "fixtures" / "comparable-1m-root.clean.report.json"
REFERENCE = ROOT / "data" / "shard-perf-write" / "docs" / "catalog.json"
OUT = ROOT / "data" / "coverage" / "t19f-fixture-verify.json"

TOTAL = 1_000_000
SHARDS = 10
BAND = 0.01
COUNT_RE = re.compile(r"docs:\s*(\d+)\s+docs")


def sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def read_json(path: Path) -> dict:
    return json.loads(path.read_text())


def inspect_counts(shard_root: Path) -> list[int]:
    """Offline per-shard doc counts via `nonodb-cli inspect <shard dir>`."""
    counts: list[int] = []
    for index in range(SHARDS):
        shard = shard_root / f"shard-{index:04d}"
        out = subprocess.check_output([str(CLI), "inspect", str(shard)], text=True)
        match = COUNT_RE.search(out)
        if not match:
            raise RuntimeError(f"cannot read docs count from {shard}: {out[:200]}")
        counts.append(int(match.group(1)))
    return counts


def count_checks(counts: list[int], label: str) -> list[dict]:
    average = TOTAL / SHARDS
    checks = [
        {"name": f"{label}.shards", "ok": len(counts) == SHARDS, "value": len(counts), "expected": SHARDS},
        {"name": f"{label}.total", "ok": sum(counts) == TOTAL, "value": sum(counts), "expected": TOTAL},
    ]
    for index, count in enumerate(counts):
        deviation = abs(count - average) / average
        checks.append({
            "name": f"{label}.shard-{index:04d}",
            "ok": deviation <= BAND,
            "value": count,
            "expected": int(average),
            "deviation": round(deviation, 6),
        })
    return checks


def effective_shape(catalog: dict) -> dict:
    """The fields that define a fixture; volatile write-session state excluded."""
    settings = catalog.get("settings", {})
    return {
        "name": catalog.get("name"),
        "collection": catalog.get("collection"),
        "key": catalog.get("key"),
        "map_size": catalog.get("map_size"),
        "profile": catalog.get("profile", "columnar"),
        "storage": settings.get("storage", "segment"),
        "bucket_max_docs": settings.get("bucket_max_docs"),
        "bucket_max_bytes": settings.get("bucket_max_bytes"),
        "compression": settings.get("compression"),
        "shards": len(catalog.get("shards", [])),
        "shard_ids": [item.get("id") for item in catalog.get("shards", [])],
        "write_profile": catalog.get("write_profile", ""),
    }


def shape_diff(live: dict, reference: dict) -> dict:
    left = effective_shape(live)
    right = effective_shape(reference)
    differences = [key for key in left if left[key] != right[key]]
    return {
        "comparable": left,
        "reference": right,
        "differences": differences,
        "reference_missing_fields": sorted(set(live) - set(reference)),
    }


def collections(root: Path) -> list[str]:
    out = subprocess.check_output([str(CLI), "inspect", str(root)], text=True, stderr=subprocess.STDOUT)
    return re.findall(r"^  ([^\s:]+):", out, flags=re.MULTILINE)


def restore_archive(work: Path) -> Path:
    target = work / "restored"
    subprocess.run([str(CLI), "restore", str(ARCHIVE), str(target), "--force"], check=True, cwd=ROOT, stdout=subprocess.DEVNULL)
    docs = target / "docs"
    if not (docs / "catalog.json").is_file():
        raise RuntimeError(f"restore produced no docs catalog under {docs}")
    return docs


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true", help="print the artifact to stdout")
    ap.add_argument("--keep-restore", action="store_true")
    args = ap.parse_args()

    manifest = read_json(MANIFEST)
    reference = read_json(REFERENCE)
    failures: list[str] = []

    def record(checks: list[dict]) -> None:
        failures.extend(check["name"] for check in checks if not check["ok"])

    checks: list[dict] = []

    # 1. Manifest of record.
    manifest_checks = [
        {"name": "manifest.documents", "ok": manifest.get("documents") == TOTAL, "value": manifest.get("documents")},
        {"name": "manifest.shards", "ok": manifest.get("shards") == SHARDS, "value": manifest.get("shards")},
        {"name": "manifest.shard_key", "ok": manifest.get("shard_key") == reference.get("key"), "value": manifest.get("shard_key"), "expected": reference.get("key")},
        {"name": "manifest.write_profile", "ok": manifest.get("write_profile") == "segment", "value": manifest.get("write_profile")},
        {"name": "manifest.storage", "ok": manifest.get("storage") == "segment", "value": manifest.get("storage")},
        {"name": "manifest.map_size", "ok": manifest.get("map_size") == reference.get("map_size"), "value": manifest.get("map_size")},
        {"name": "manifest.shard_counts_recorded", "ok": manifest.get("shard_counts") == inspect_counts(LIVE_DOCS), "value": manifest.get("shard_counts")},
        {"name": "manifest.shape_differences_zero", "ok": manifest.get("shape_differences") == 0, "value": manifest.get("shape_differences")},
    ]
    checks += manifest_checks
    record(manifest_checks)

    # 2. Archive checksum and independent restore.
    archive_checks = [
        {"name": "archive.exists", "ok": ARCHIVE.is_file(), "value": str(ARCHIVE)},
        {"name": "archive.size", "ok": ARCHIVE.is_file() and ARCHIVE.stat().st_size == manifest.get("archive_size_bytes"), "value": ARCHIVE.stat().st_size if ARCHIVE.is_file() else None},
        {"name": "archive.sha256", "ok": ARCHIVE.is_file() and sha(ARCHIVE) == manifest.get("archive_sha256"), "value": sha(ARCHIVE) if ARCHIVE.is_file() else None},
    ]
    if ARCHIVE_REPORT.is_file():
        report = read_json(ARCHIVE_REPORT)
        archive_checks.append({"name": "archive.report_documents", "ok": report.get("documents") == TOTAL, "value": report.get("documents")})
        archive_checks.append({"name": "archive.report_sha256", "ok": report.get("sha256") == manifest.get("archive_sha256"), "value": report.get("sha256")})
    checks += archive_checks
    record(archive_checks)

    work = Path(tempfile.mkdtemp(prefix="t19f-verify-", dir="/tmp"))
    restored_docs = restore_archive(work)
    restored_catalog = read_json(restored_docs / "catalog.json")
    restored_counts = inspect_counts(restored_docs)
    restore_checks = count_checks(restored_counts, "restored")
    restore_checks.append({"name": "restored.catalog_shards", "ok": len(restored_catalog.get("shards", [])) == SHARDS, "value": len(restored_catalog.get("shards", []))})
    restore_checks.append({"name": "restored.catalog_key", "ok": restored_catalog.get("key") == reference.get("key"), "value": restored_catalog.get("key")})
    restore_checks.append({"name": "restored.storage", "ok": restored_catalog.get("settings", {}).get("storage") == "segment", "value": restored_catalog.get("settings", {}).get("storage")})
    restore_checks.append({"name": "restored.segment_files", "ok": len(list(restored_docs.rglob("*.seg"))) == manifest.get("segment_files"), "value": len(list(restored_docs.rglob("*.seg"))), "expected": manifest.get("segment_files")})
    checks += restore_checks
    record(restore_checks)

    # 3. Live working copy counts and contamination.
    live_catalog = read_json(LIVE_DOCS / "catalog.json")
    live_counts = inspect_counts(LIVE_DOCS)
    live_checks = count_checks(live_counts, "live")
    live_checks.append({"name": "live.counts_match_restored", "ok": live_counts == restored_counts, "value": live_counts, "expected": restored_counts})
    live_checks.append({"name": "live.catalog_shards", "ok": len(live_catalog.get("shards", [])) == SHARDS, "value": len(live_catalog.get("shards", []))})
    checks += live_checks
    record(live_checks)

    live_collections = collections(FIXTURE / "default")
    extra = [name for name in live_collections if name != "docs" and not name.startswith("_")]
    contamination = {
        "collections": live_collections,
        "extra_collections": extra,
        "note": "Measurement sessions opened the fixture writable and left scratch collections. They do not change the `docs` counts; the frozen archive stays clean.",
    }

    # 4. Shape: live vs 100M reference, and live vs frozen restore.
    live_shape = shape_diff(live_catalog, reference)
    frozen_shape = shape_diff(restored_catalog, reference)
    live_checks_shape = [
        {"name": "shape.live_vs_reference.differences", "ok": not live_shape["differences"], "value": live_shape["differences"]},
        {"name": "shape.frozen_vs_reference.differences", "ok": not frozen_shape["differences"], "value": frozen_shape["differences"]},
    ]
    checks += live_checks_shape
    record(live_checks_shape)

    volatile = sorted(
        key for key in set(live_catalog) | set(restored_catalog)
        if key not in {"name", "collection", "key", "map_size", "settings", "shards"}
    )
    drift = {
        "volatile_fields": volatile,
        "live": {key: live_catalog.get(key) for key in volatile},
        "frozen": {key: restored_catalog.get(key) for key in volatile},
        "note": "These fields advance on every writable open/index build; equality is not part of fixture shape. Read-only measurements can still open the fixture, which is why the archive is the canonical copy.",
    }

    catalog_sha = {
        "manifest_catalog_sha256": manifest.get("catalog_sha256"),
        "live_catalog_sha256": sha(LIVE_DOCS / "catalog.json"),
        "frozen_catalog_sha256": sha(restored_docs / "catalog.json"),
        "stale_as_expected": manifest.get("catalog_sha256") not in {sha(LIVE_DOCS / "catalog.json"), sha(restored_docs / "catalog.json")},
        "note": "Manifest catalog_sha256 is the build-time hash. Later read-only opens still advance catalog version, so it is not expected to match the live file.",
    }

    artifact = {
        "task": "T19f",
        "artifact": "comparable-1M fixture verification",
        "fixture": "data/comparable-1m",
        "shape_reference": "data/shard-perf-write (10 shards, segment)",
        "verdict": "PASS" if not failures else "FAIL",
        "checks_total": len(checks),
        "checks_failed": failures,
        "documents": {"expected": TOTAL, "restored": sum(restored_counts), "live": sum(live_counts)},
        "shards": {"expected": SHARDS, "restored": len(restored_counts), "live": len(live_counts)},
        "shard_counts": {"manifest": manifest.get("shard_counts"), "restored": restored_counts, "live": live_counts, "band": BAND},
        "archive": {"path": str(ARCHIVE.relative_to(ROOT)), "sha256": sha(ARCHIVE), "size_bytes": ARCHIVE.stat().st_size},
        "manifest": {"path": str(MANIFEST.relative_to(ROOT)), "sha256": sha(MANIFEST), "documents": manifest.get("documents"), "shards": manifest.get("shards"), "built_at_unix": manifest.get("built_at_unix"), "build_commit": manifest.get("build_commit"), "source_fixture": manifest.get("source_fixture"), "source_collection": manifest.get("source_collection")},
        "shape": {"live_vs_reference": live_shape, "frozen_vs_reference": frozen_shape},
        "catalog_drift": drift,
        "catalog_sha256": catalog_sha,
        "contamination": contamination,
        "scaling_ratio_eligible": not failures,
        "not_run": [
            "get_collection_metrics / index_status / get_collection_columnar 1.50x comparison at 100M: the 100M payload is not restored on this host and this task forbids a 100M run.",
            "A dedicated T19f before/after metadata-read timing file: not measured this session.",
        ],
        "reproduce": "PATH=/root/.cargo/bin:/usr/bin:/root/.local/bin:/root/.pi/agent/bin:/root/.iterm2:/usr/local/bin:/usr/local/sbin:/usr/sbin:/usr/bin:/sbin:/bin python3 scripts/coverage/verify_comparable_1m.py --json",
        "generated_at_unix": int(time.time()),
        "git_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "git_dirty": bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT, text=True).strip()),
        "git_note": "git_commit is HEAD when the artifact was generated; git_dirty=true means the verification ran against an uncommitted working tree.",
    }

    if not args.keep_restore:
        shutil.rmtree(work, ignore_errors=True)
    else:
        artifact["restore_kept_at"] = str(restored_docs)

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(artifact, indent=2) + "\n")
    print(json.dumps(artifact, indent=2) if args.json else f"T19f {artifact['verdict']}: {artifact['documents']['restored']} docs on {artifact['shards']['restored']} shards; artifact {OUT.relative_to(ROOT)}")
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
