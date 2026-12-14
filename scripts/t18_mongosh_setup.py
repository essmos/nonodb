#!/usr/bin/env python3
"""Create the sharded collection the mongosh smoke runs against.

The wire `create` command always creates a standard collection (documented
behaviour), so the sharded fixture is created over the NonoDB HTTP API and the
mongosh run only uses the MongoDB wire listener.

Prints the collection name on stdout and (with --state) writes a small JSON
state file so the shell runner can pass the name to mongosh.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))

from nonodb import NonoDB  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--socket", default=os.environ.get("NONODB_SOCK"))
    parser.add_argument("--database", default="t18wire")
    parser.add_argument("--shards", type=int, default=10)
    parser.add_argument("--rows", type=int, default=40)
    parser.add_argument("--state", default="")
    args = parser.parse_args()
    if not args.socket:
        print("--socket or NONODB_SOCK is required", file=sys.stderr)
        return 2
    db = NonoDB(args.socket, database=args.database, cache_ttl=0.0)
    try:
        NonoDB(args.socket).exec({"op": "create_database", "name": args.database})
    except Exception as error:  # noqa: BLE001 - exists is fine
        if "already exists" not in str(error):
            raise
    name = f"shard_mongosh_{time.strftime('%H%M%S')}"
    db.create_sharded_collection(
        name,
        shards=args.shards,
        shard_key="hash",
        columnar={"bucket_max_docs": 64, "bucket_max_bytes": 65536, "compression": "max"},
    )
    db.collection(name).insert_many(
        [{"_id": f"m{i:03d}", "group": i % 4, "n": i} for i in range(args.rows)]
    )
    print(name)
    if args.state:
        Path(args.state).write_text(
            json.dumps({"collection": name, "database": args.database, "shards": args.shards})
            + "\n",
            encoding="utf-8",
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
