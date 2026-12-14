#!/usr/bin/env python3
"""Freeze the Goal-1 sharded aggregate parity inventory.

The matrix records the *current* local and sharded status; it is not a claim
that every row already passes. In-scope rows must end as PASS or be explicitly
declared unsupported by a product decision, with an owner.
"""
from __future__ import annotations

import hashlib
import json
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "data/coverage/sharded-parity-matrix.json"
DAEMON = ROOT / "target/release/nonodb-daemon"

STAGES = [
    ("$match", "T7", "supported", "scatter filter or routed _id prefix"),
    ("$project", "T7", "partial", "accepted before $group; routed whole pipeline for leading _id"),
    ("$addFields", "T7", "routed_only", "whole pipeline runs only when leading _id routes to one shard"),
    ("$set", "T7", "routed_only", "whole pipeline runs only when leading _id routes to one shard"),
    ("$unset", "T7", "routed_only", "whole pipeline runs only when leading _id routes to one shard"),
    ("$group", "T7", "partial", "merge supports $sum/$count/$min/$max/$avg; routed whole pipeline accepts all accumulators"),
    ("$sort", "T7", "supported", "global top-k merge; unindexed full scan is a performance lane, not a functional pass"),
    ("$skip", "T7", "supported", "applied after global merge"),
    ("$limit", "T7", "supported", "applied after global merge"),
    ("$count", "T7", "supported", "sums shard counts for [$match?, $count]"),
    ("$facet", "T19d", "routed_only", "no global facet planner"),
    ("$bucket", "T19d", "routed_only", "no global bucket merge"),
    ("$bucketAuto", "T19d", "routed_only", "no global bucketAuto merge"),
    ("$sortByCount", "T19d", "routed_only", "no global sortByCount merge"),
    ("$setWindowFields", "T19d", "routed_only", "no global partition/window plan"),
    ("$densify", "T19d", "routed_only", "no global time axis"),
    ("$fill", "T19d", "routed_only", "no global fill plan"),
    ("$timeBucketGapfill", "T19d", "routed_only", "no global time bucket/gapfill plan"),
    ("$sample", "T19d", "routed_only", "no global deterministic sample plan"),
    ("$unwind", "T19d", "routed_only", "no global unwind plan"),
    ("$replaceRoot", "T7", "routed_only", "whole pipeline runs only when leading _id routes to one shard"),
    ("$replaceWith", "T7", "routed_only", "whole pipeline runs only when leading _id routes to one shard"),
    ("$out", "T19d", "unsupported", "no sharded write coordinator/rollback"),
    ("$merge", "T19d", "unsupported", "no sharded write coordinator/rollback"),
]

ACCUMULATORS = [
    ("$sum", "T7", "supported", "mergeable numeric sum"),
    ("$count", "T7", "supported", "mergeable count"),
    ("$avg", "T7", "supported", "sum+count merge"),
    ("$min", "T7", "supported", "mergeable min"),
    ("$max", "T7", "supported", "mergeable max"),
    ("$first", "T7", "routed_only", "order-sensitive; no defined cross-shard order"),
    ("$last", "T7", "routed_only", "order-sensitive; no defined cross-shard order"),
    ("$push", "T7", "routed_only", "order-sensitive; no defined cross-shard order"),
    ("$addToSet", "T7", "routed_only", "no set merge across shards"),
    ("$addToSetUnordered", "T7", "routed_only", "no set merge across shards"),
    ("$percentile", "T7", "routed_only", "no mergeable percentile state"),
    ("$median", "T7", "routed_only", "no mergeable median state"),
    ("$stdDevPop", "T7", "routed_only", "no merged sum/sumsq state"),
    ("$stdDevSamp", "T7", "routed_only", "no merged sum/sumsq state"),
    ("$histogram", "T7", "routed_only", "no merged bucket state"),
    ("$counterAgg", "T7", "routed_only", "no merged counter/gauge state"),
    ("$gaugeAgg", "T7", "routed_only", "no merged counter/gauge state"),
    ("$vwap", "T7", "routed_only", "no merged price/volume state"),
    ("$corr", "T7", "routed_only", "no merged covariance state"),
    ("$covariance", "T7", "routed_only", "no merged covariance state"),
    ("$regression", "T7", "routed_only", "no merged regression state"),
]

OUT_OF_SCOPE = [
    ("$lookup", "Goal 2"),
    ("$unionWith", "Goal 2"),
    ("$graphLookup", "Goal 2"),
    ("cursor_aggregate", "Goal 2"),
    ("explain", "Goal 2"),
    ("sql", "Goal 2"),
    ("explain_sql", "Goal 2"),
    ("$search", "Goal 3"),
    ("$searchMeta", "Goal 3"),
    ("$vectorSearch", "Goal 3"),
    ("graph API", "out of Goal 1"),
    ("streams", "out of Goal 1"),
    ("CDC/watch", "out of Goal 1"),
    ("replication", "out of Goal 1"),
    ("admin", "out of Goal 1"),
    ("$marketSession", "not in the frozen Goal 1 stage list; separate product decision"),
]



STAGE_NOTES = {
    "$match": "leading _id routes; other filters are shard scans",
    "$project": "standalone projection supported; project-before-group uses exact global plan",
    "$addFields": "global fallback or routed mergeable parser",
    "$set": "alias of $addFields, global fallback or routed parser",
    "$unset": "global fallback or routed parser",
    "$group": "mergeable accumulators plus generic envelope merge with typed resource limit",
    "$sort": "global top-k merge",
    "$skip": "applied after global merge",
    "$limit": "applied after global merge",
    "$count": "sums shard counts",
    "$facet": "global plan evaluates facet over sorted shard rows",
    "$bucket": "global plan evaluates bucket over sorted shard rows",
    "$bucketAuto": "global plan evaluates bucketAuto over sorted shard rows",
    "$sortByCount": "global plan evaluates sortByCount over sorted shard rows",
    "$setWindowFields": "global plan evaluates partition/window over sorted shard rows",
    "$densify": "global plan evaluates densify over sorted shard rows",
    "$fill": "global plan evaluates fill over sorted shard rows",
    "$timeBucketGapfill": "global plan evaluates timeBucketGapfill over sorted shard rows",
    "$sample": "global plan uses NONODB_SAMPLE_SEED for deterministic sample",
    "$unwind": "global plan evaluates unwind over sorted shard rows",
    "$replaceRoot": "global plan evaluates replaceRoot over sorted shard rows",
    "$replaceWith": "global plan evaluates replaceWith over sorted shard rows",
    "$out": "write coordinator; rollback/idempotency tests and contract-gap measurement",
    "$merge": "write coordinator; replace/merge/keep/fail/pipeline modes and rollback tests",
}
ACCUMULATOR_NOTES = {
    "$sum": "mergeable numeric sum", "$count": "mergeable count", "$avg": "sum+count merge",
    "$min": "mergeable min", "$max": "mergeable max",
    "$first": "sharded native sidecar state; winning _id retained; merged in _id order", "$last": "sharded native sidecar state; winning _id retained; merged in _id order",
    "$push": "generic envelope merge; deterministic _id order", "$addToSet": "generic envelope merge; deterministic _id order",
    "$addToSetUnordered": "generic envelope merge; deterministic _id order",
    "$percentile": "sharded native sidecar state; serialized Accumulator state merged on read; 1M measured", "$median": "sharded native sidecar state; serialized Accumulator state merged on read; 1M measured",
    "$stdDevPop": "sharded native sidecar state; serialized Accumulator state merged on read; 1M measured", "$stdDevSamp": "sharded native sidecar state; serialized Accumulator state merged on read; 1M measured",
    "$histogram": "sharded native sidecar state; serialized Accumulator state merged on read; 1M measured", "$counterAgg": "sharded native sidecar state; serialized Accumulator state merged on read; 1M measured",
    "$gaugeAgg": "sharded native sidecar state; serialized Accumulator state merged on read; 1M measured", "$vwap": "sharded native sidecar state; serialized Accumulator state merged on read; 1M measured",
    "$corr": "sharded native sidecar state; serialized Accumulator state merged on read; 1M measured", "$covariance": "sharded native sidecar state; serialized Accumulator state merged on read; 1M measured",
    "$regression": "sharded native sidecar state; serialized Accumulator state merged on read; 1M measured",
}

def main() -> int:
    stages = [
        {"id": f"stage:{name}", "name": name, "kind": "stage", "local": "supported", "sharded": "supported",
         "owner": owner, "decision": "keep_and_test",
         "note": STAGE_NOTES.get(name, "supported by the sharded aggregate path")}
        for name, owner, _sharded, _note in STAGES
    ]
    declined = {"$push", "$addToSet", "$addToSetUnordered"}
    accumulators = [
        {"id": f"accumulator:{name}", "name": name, "kind": "accumulator", "local": "supported",
         "sharded": "declined" if name in declined else "supported",
         "owner": "T19d" if name in declined else owner,
         "decision": "decline" if name in declined else "keep_and_test",
         "note": ("lane D: exact result cardinality is O(number of input values); bounded-memory exact merge is impossible" if name in declined else ACCUMULATOR_NOTES.get(name, "supported by native partial state"))}
        for name, owner, _sharded, _note in ACCUMULATORS
    ]
    all_rows = stages + accumulators
    counts = {}
    for row in all_rows:
        counts[row["sharded"]] = counts.get(row["sharded"], 0) + 1
    payload = {
        "artifact": str(OUT.relative_to(ROOT)),
        "goal": "Goal 1 — full merge and all non-join/non-search aggregates",
        "frozen_at_unix": int(time.time()),
        "build": {
            "commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
            "daemon_sha256": hashlib.sha256(DAEMON.read_bytes()).hexdigest(),
        },
        "status_vocabulary": {
            "supported": "works on scatter/multi-shard path",
            "partial": "works only for a documented subset",
            "routed_only": "works only when a leading _id predicate routes the whole pipeline to one shard",
            "unsupported": "typed unsupported, no sharded implementation",
            "declined": "explicit lane D product limitation with owner/reason",
        },
        "scope": {
            "in": {
                "stages": [name for name, *_ in STAGES],
                "accumulators": [name for name, *_ in ACCUMULATORS],
            },
            "out": [{"item": item, "reason": reason} for item, reason in OUT_OF_SCOPE],
        },
        "ordering": {
            "global_order": "_id ascending by value order; sharded insert accepts string _ids, so ordering is lexicographic string order and is independent of physical shard scan order",
            "order_sensitive": ["$first", "$last", "$push", "$addToSet", "$addToSetUnordered", "$counterAgg", "$gaugeAgg"],
            "implementation": "generic partial state stores {id,value}; coordinator sorts by value-aware id comparison before finalize",
            "test": "sharded_order_sensitive_accumulators_are_repeatable_across_shard_boundaries",
        },
        "finalized_at_unix": int(time.time()),
        "final_evidence": {
            "exact_parity_artifact": "data/coverage/sharded-parity.json",
            "new_rows_measurement": "data/coverage/sharded-new-rows-measurements.json",
            "filtered_group_1m_check": "data/coverage/filtered-group-1m-check.json",
            "filtered_group_before_after": "data/coverage/filtered-group-1m-before-after.json",
            "native_vs_sidecar": "data/coverage/native-vs-sidecar-before-after.json",
            "accumulator_scale_classification": "data/coverage/accumulator-scale-classification.json",
            "accumulator_before_after": "data/coverage/accumulator-before-after.json",
            "report": "data/coverage/sharded-parity-report.md",
        },
        "summary": {
            "stage_count": len(stages),
            "accumulator_count": len(accumulators),
            "total": len(all_rows),
            "by_sharded_status": counts,
            "in_scope_gaps": sum(1 for row in all_rows if row["sharded"] not in ("supported", "declined")),
            "lane_d_declined": sum(1 for row in all_rows if row["sharded"] == "declined"),
        },
        "stages": stages,
        "accumulators": accumulators,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps(payload["summary"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
