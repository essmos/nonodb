#!/usr/bin/env python3
"""T18: live MongoDB -> NonoDB migration into a 10-shard target.

Seeds a small database in a real `mongod` (three collections, indexes, BSON
dates/ObjectIds, nested documents), then runs the shipped helper

    scripts/nonodb-migrate.py --target-sharded 10

and independently checks the target over the NonoDB HTTP API: per-collection
count, `_id` set, sharded metadata, and the summed per-shard rows.

    NONODB_SOCK=data/t18/run/nonodb.sock \
    T18_MONGO_SOURCE='mongodb://127.0.0.1:37018/?directConnection=true' \
    python3 scripts/t18_migration_smoke.py --out data/t18/migration.json
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))

from bson import ObjectId  # noqa: E402
from pymongo import ASCENDING, MongoClient  # noqa: E402
from nonodb import NonoDB  # noqa: E402

SHARDS = 10


def seed(source_db) -> dict[str, int]:
    for name in ("users", "orders", "events"):
        source_db.drop_collection(name)
    now = datetime.now(timezone.utc)
    users = [
        {
            "_id": ObjectId(),
            "email": f"user{i}@example.test",
            "name": f"User {i}",
            "age": 20 + i,
            "address": {"city": f"City {i % 5}", "zip": f"00-{i:03d}"},
            "tags": ["a", "b"] if i % 2 else ["c"],
            "created": now,
        }
        for i in range(60)
    ]
    orders = [
        {
            "_id": ObjectId(),
            "user": users[i % len(users)]["email"],
            "total": round(10.5 + i, 2),
            "items": [{"sku": f"S{i % 7}", "qty": i % 3 + 1}],
            "created": now,
            "paid": i % 4 != 0,
        }
        for i in range(40)
    ]
    events = [
        {
            "_id": ObjectId(),
            "kind": f"kind{i % 3}",
            "payload": {"n": i, "ok": True},
            "at": now,
        }
        for i in range(25)
    ]
    source_db.users.insert_many(users)
    source_db.users.create_index([("email", ASCENDING)], unique=True, name="email_unique")
    source_db.users.create_index([("age", ASCENDING)], name="age_1")
    source_db.orders.insert_many(orders)
    source_db.orders.create_index([("user", ASCENDING), ("created", ASCENDING)], name="user_created")
    source_db.orders.create_index([("total", ASCENDING)], name="total_1")
    source_db.events.insert_many(events)
    source_db.events.create_index([("at", ASCENDING)], name="at_1")
    return {"users": len(users), "orders": len(orders), "events": len(events)}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--socket", default=os.environ.get("NONODB_SOCK"))
    parser.add_argument(
        "--mongo-uri",
        default=os.environ.get(
            "T18_MONGO_SOURCE", "mongodb://127.0.0.1:37018/?directConnection=true"
        ),
    )
    parser.add_argument("--source-db", default="t18mig")
    parser.add_argument("--target-db", default="t18mig")
    parser.add_argument("--out", default="data/t18/migration.json")
    args = parser.parse_args()
    if not args.socket:
        print("--socket or NONODB_SOCK is required", file=sys.stderr)
        return 2

    client = MongoClient(args.mongo_uri, serverSelectionTimeoutMS=5000)
    source_db = client[args.source_db]
    expected = seed(source_db)
    expected_ids = {
        name: {str(doc["_id"]) for doc in source_db[name].find({}, {"_id": 1})}
        for name in expected
    }

    report_path = Path(args.out).with_suffix(".migrate.json")
    report_path.parent.mkdir(parents=True, exist_ok=True)
    root = NonoDB(args.socket, cache_ttl=0.0)
    http = NonoDB(args.socket, database=args.target_db, cache_ttl=0.0)
    if args.target_db != "default":
        try:
            root.exec({"op": "create_database", "name": args.target_db})
        except Exception as error:  # noqa: BLE001 - exists is fine
            if "already exists" not in str(error):
                raise

    rows: list[dict] = []

    # 1. The documented rule: a sharded target refuses a unique index on a
    #    non-`_id` field (no global uniqueness without `_id` routing). Prove it
    #    over the HTTP API before touching the migration helper, so a refused
    #    index never leaves a half-migrated collection behind.
    probe = f"unique_probe_{time.strftime('%H%M%S')}"
    http.create_sharded_collection(probe, shards=SHARDS)
    try:
        http.collection(probe).create_index("email", unique=True)
    except Exception as error:  # noqa: BLE001 - the typed refusal is the assertion
        text = str(error)
        ok = "unique" in text.lower() and "shard" in text.lower()
        rows.append(
            {
                "probe": "unique non-_id index is refused on a sharded target",
                "status": "PASS" if ok else "FAIL",
                "detail": text[:300],
            }
        )
    else:
        rows.append(
            {
                "probe": "unique non-_id index is refused on a sharded target",
                "status": "FAIL",
                "detail": "sharded target accepted a unique index on a non-_id field",
            }
        )
    try:
        http.drop_collection(probe)
    except Exception:  # noqa: BLE001
        pass

    # 2. The documented escape hatch: migrate the documents and record the
    #    unique non-_id index as skipped in the report.
    base_command = [
        sys.executable,
        str(ROOT / "scripts" / "nonodb-migrate.py"),
        "--mongo-uri",
        args.mongo_uri,
        "--source-db",
        args.source_db,
        "--socket",
        args.socket,
        "--database",
        args.target_db,
        "--target-sharded",
        str(SHARDS),
        "--drop",
    ]
    command = base_command + ["--skip-unsupported-indexes", "--report", str(report_path)]
    completed = subprocess.run(command, capture_output=True, text=True, timeout=300)
    rows.append(
        {
            "probe": "nonodb-migrate.py --target-sharded 10 --skip-unsupported-indexes",
            "status": "PASS" if completed.returncode == 0 else "FAIL",
            "detail": (completed.stdout.strip() or completed.stderr.strip())[-400:],
        }
    )

    migrated: dict[str, dict] = {}
    if completed.returncode == 0:
        migrate_report = json.loads(report_path.read_text(encoding="utf-8"))
        rows.append(
            {
                "probe": "migration report ok",
                "status": "PASS" if migrate_report.get("ok") is True else "FAIL",
                "detail": f"ok={migrate_report.get('ok')} collections={len(migrate_report.get('collections', []))}",
            }
        )
        for entry in migrate_report.get("collections", []):
            name = entry["name"]
            migrated[name] = {
                "count": entry["count"],
                "sharded": entry.get("sharded"),
                "shards": len(entry.get("shards") or []),
                "evenness": entry.get("evenness"),
                "sha256": entry.get("sha256"),
                "indexes": [index.get("fields") for index in entry.get("indexes", [])],
            }
            checks = [
                entry["count"] == expected.get(name),
                entry.get("sharded") is True,
                len(entry.get("shards") or []) == SHARDS,
                http.sharded_info(name)["shard_count"] == SHARDS,
            ]
            stats = http.exec({"op": "shard_stats", "coll": name})
            shard_rows = [shard["rows"] for shard in stats["shard_list"]]
            checks.append(sum(shard_rows) == expected[name])
            target_ids = {str(doc["_id"]) for doc in http.collection(name).find({}, limit=10_000)}
            checks.append(target_ids == expected_ids[name])
            rows.append(
                {
                    "probe": f"verify {name}",
                    "status": "PASS" if all(checks) else "FAIL",
                    "detail": (
                        f"count={entry['count']}/{expected[name]} shards={len(entry.get('shards') or [])} "
                        f"per_shard_rows={shard_rows} ids_match={target_ids == expected_ids[name]} "
                        f"indexes={migrated[name]['indexes']}"
                    ),
                }
            )
    else:
        rows.append(
            {
                "probe": "migration helper",
                "status": "FAIL",
                "detail": completed.stderr.strip()[-600:],
            }
        )

    client.close()
    failed = [row for row in rows if row["status"] != "PASS"]
    report = {
        "source": {"uri": args.mongo_uri, "database": args.source_db, "collections": expected},
        "target": {"database": args.target_db, "shards": SHARDS},
        "command": command,
        "collections": migrated,
        "rows": rows,
        "counts": {"pass": len(rows) - len(failed), "fail": len(failed), "total": len(rows)},
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    for row in rows:
        print(f"{row['status']:4} {row['probe']}: {row['detail']}")
    print(json.dumps(report["counts"]))
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
