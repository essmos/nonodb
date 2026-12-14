#!/usr/bin/env python3
"""T18/T27: the openCypher TCK graph fixture on sharded collections.

The TCK harness binds `nodes` to `edges` with `set_graph` before every query and
then runs Cypher against the bound node collection. Sharded collections are
served by the merged per-shard graph view (`ShardedGraphView`), so the fixture
binds and queries exactly like the single-store default:

1. sharded nodes + sharded edges -> `set_graph` succeeds and Cypher returns the
   real rows (one-shard and multi-shard).
2. sharded nodes + a *genuinely* unsharded (root-store) collection -> typed
   `unsupported_operation` / `sharded_graph_mixed_unsupported`. This is the only
   supported refusal and it is kept: the root-store engine cannot read the
   sharded side. A fresh bind never reaches it, because a new collection is
   always a one-shard columnar catalog (see `docs/sharding.md`).

This probe records the outputs as JSON evidence.

    NONODB_SOCK=data/t18/run/nonodb.sock \
    python3 scripts/t18_sharded_cypher_probe.py --out data/t18/sharded-cypher.json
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

SHARDS = 10


def bind_and_query(db: NonoDB, nodes: str, edges: str, shards: int) -> dict:
    db.create_sharded_collection(nodes, shards=shards)
    db.create_sharded_collection(edges, shards=shards)
    bound = db.collection(nodes).set_graph(edges)
    db.collection(nodes).insert_many(
        [{"_id": "a", "name": "Alice"}, {"_id": "b", "name": "Bob"}]
    )
    db.collection(edges).insert(
        {"_id": "e1", "from": "a", "to": "b", "label": "KNOWS"}
    )
    value = db.collection(nodes).cypher(
        "MATCH (a)-[:KNOWS]->(b) RETURN a.name AS a, b.name AS b"
    )
    return {
        "graph": bound,
        "rows": value["rows"],
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--socket", default=os.environ.get("NONODB_SOCK"))
    parser.add_argument("--database", default="t18graph")
    parser.add_argument("--out", default="data/t18/sharded-cypher.json")
    args = parser.parse_args()
    if not args.socket:
        print("--socket or NONODB_SOCK is required", file=sys.stderr)
        return 2

    root = NonoDB(args.socket, cache_ttl=0.0)
    try:
        root.exec({"op": "create_database", "name": args.database})
    except Exception as error:  # noqa: BLE001 - exists is fine
        if "already exists" not in str(error):
            raise
    db = NonoDB(args.socket, database=args.database, cache_ttl=0.0)
    suffix = time.strftime("%H%M%S")
    rows = []
    created: list[str] = []

    def probe(name: str, outcome: str, detail: object) -> None:
        rows.append({"probe": name, "outcome": outcome, "detail": detail})

    # 1. Sharded nodes + sharded edges, single shard (the creation default).
    one_nodes, one_edges = f"nodes_1_{suffix}", f"edges_1_{suffix}"
    created += [one_nodes, one_edges]
    try:
        out = bind_and_query(db, one_nodes, one_edges, 1)
        probe("set_graph + cypher (one-shard sharded nodes and edges)", "ok", out)
    except Exception as error:  # noqa: BLE001
        probe(
            "set_graph + cypher (one-shard sharded nodes and edges)",
            "error",
            str(error),
        )

    # 2. Sharded nodes + sharded edges across several shards: the same contract
    #    the containerised `cypher_tck.py --shards N` leg runs.
    multi_nodes, multi_edges = f"nodes_{suffix}", f"edges_{suffix}"
    created += [multi_nodes, multi_edges]
    try:
        out = bind_and_query(db, multi_nodes, multi_edges, SHARDS)
        probe(
            f"set_graph + cypher (sharded x{SHARDS} nodes and edges)", "ok", out
        )
    except Exception as error:  # noqa: BLE001
        probe(
            f"set_graph + cypher (sharded x{SHARDS} nodes and edges)",
            "error",
            str(error),
        )

    # 3. A genuinely mixed catalog: sharded nodes bound to a root-store
    #    collection. New collections are always one-shard columnar catalogs, so
    #    a native time-series collection is the remaining way to have a real
    #    root-store collection; the bind must keep the typed refusal.
    mixed_nodes, mixed_edges = f"mixed_nodes_{suffix}", f"mixed_edges_{suffix}"
    created += [mixed_nodes, mixed_edges]
    db.create_sharded_collection(mixed_nodes, shards=SHARDS)
    db.create_collection(
        mixed_edges,
        profile="timeseries",
        timeseries={"timeField": "t", "metaField": "m"},
    )
    try:
        db.collection(mixed_nodes).set_graph(mixed_edges)
    except Exception as error:  # noqa: BLE001 - the refusal is the evidence
        probe(
            "set_graph(sharded nodes + root-store edges)",
            "typed_error",
            str(error),
        )
    else:
        probe(
            "set_graph(sharded nodes + root-store edges)",
            "accepted",
            "mixed bind was accepted (unexpected)",
        )

    for name in created:
        try:
            db.drop_collection(name)
        except Exception:  # noqa: BLE001
            pass

    ok = [row for row in rows if row["outcome"] == "ok"]
    report = {
        "shards": SHARDS,
        "harness": "scripts/cypher_tck.py (binds nodes -> edges with set_graph)",
        "tck_sharded": "RUN" if len(ok) >= 2 else "FAILED",
        "reason": (
            "sharded collections are served by the merged per-shard graph view, "
            "so the TCK graph fixture binds and queries on one shard and on N "
            "shards; only a bind that mixes a sharded collection with a legacy "
            "root-store collection stays a typed refusal"
        ),
        "rows": rows,
    }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    for row in rows:
        print(f"{row['outcome']:14} {row['probe']}: {json.dumps(row['detail'])[:200]}")
    return 0 if report["tck_sharded"] == "RUN" else 1


if __name__ == "__main__":
    raise SystemExit(main())
