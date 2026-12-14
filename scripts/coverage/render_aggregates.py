#!/usr/bin/env python3
"""Render the four-lane aggregate contract without a global PASS claim."""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data/coverage/aggregate-measurements.json"
PARITY = ROOT / "data/coverage/aggregate-parity.json"
SIDECAR = ROOT / "data/coverage/sidecar-correctness.json"
MD = ROOT / "data/coverage/aggregate-1m-100m.md"


def short(value, limit=220):
    text = json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def reason(row):
    if row.get("reason"):
        return row["reason"]
    if row.get("probe"):
        return row["probe"].get("1m", {}).get("error", "")[:300]
    return ""


def main() -> int:
    data = json.loads(DATA.read_text())
    matrix = json.loads((ROOT / "data/coverage/aggregate-queries.json").read_text())
    owners = matrix.get("coverage_owner", {"stages": {}, "accumulators": {}})
    parity = json.loads(PARITY.read_text())
    sidecar = json.loads(SIDECAR.read_text())
    rows = data["cases"]
    counts = data["counts"]
    a = [row for row in rows if row["lane"] == "A"]
    b = [row for row in rows if row["lane"] == "B"]
    c = [row for row in rows if row["lane"] == "C"]
    d = [row for row in rows if row["lane"] == "D"]
    raw_group = next((row for row in c if row["id"] == "raw-full-group"), {})
    raw_group_cold = raw_group.get("sides", {}).get("100m", {}).get("cold_ms")
    stages = owners.get("stages", {})
    accumulators = owners.get("accumulators", {})
    lines = [
        "# Aggregate 1M vs 100M contract — four lanes",
        "",
        f"Build: `{data['build']['commit']}` · daemon sha256 `{data['build']['daemon_sha256']}`",
        "",
        "**Headline:** this is a coverage/classification contract, **not a global PASS**. "
        f"A routed {counts['A_pass']}/{len(a)} PASS; B materialized {counts['B_pass']}/{len(b)} PASS; "
        f"C raw scan {counts.get('C_completed', counts['C_measured'])} completed / {counts['C_fail']} FAIL; "
        f"D {counts['D_expected_error']} expected_error + {counts['D_declined']} declined. "
        "There is no global `zero >5x` claim and no summing PASS across lanes.",
        "",
        "Cold protocol: fresh daemon per side/case, cache TTL 0, the aggregate is the first call after the socket appears, "
        "then three warm calls are diagnostics; cold decides.",
        "",
        "## Counts (separate by lane)",
        "",
        "| lane | result | count |",
        "|---|---|---:|",
        f"| A routed/indexed | PASS | {counts['A_pass']} |",
        f"| A routed/indexed | FAIL | {counts['A_fail']} |",
        f"| B materialized/metadata | PASS ≤10 s | {counts['B_pass']} |",
        f"| B materialized/metadata | FAIL | {counts['B_fail']} |",
        f"| C raw scan | completed (timed) | {counts.get('C_completed', counts['C_measured'])} |",
        f"| C raw scan | PASS ≤10 s | {counts['C_measured']} |",
        f"| C raw scan | FAIL/timeout | {counts['C_fail']} |",
        f"| D unsupported | expected_error | {counts['D_expected_error']} |",
        f"| D unsupported | declined | {counts['D_declined']} |",
        f"| total | | {counts['total']} |",
        "",
        "## A — routed/indexed (ratio gate ≤3.00x, docs=1)",
        "",
        "| id | stages | 1M/100M cold ms | ratio | p50 1M/100M | p95 1M/100M | docs 1M/100M | plan | proof hits | verdict | owner |",
        "|---|---|---:|---:|---:|---:|---:|---|---|---|---|",
    ]
    for row in a:
        one, hundred = row["sides"]["1m"], row["sides"]["100m"]
        proof = row.get("proof_hits", {})
        lines.append(
            f"| `{row['id']}` | {', '.join(row['stages'])} | {one.get('cold_ms')}/{hundred.get('cold_ms')} | "
            f"**{row.get('ratio')}x** | {one.get('p50_ms')}/{hundred.get('p50_ms')} | "
            f"{one.get('p95_ms')}/{hundred.get('p95_ms')} | "
            f"{row.get('documents_examined_1m')}/{row.get('documents_examined_100m')} | {row.get('plan')} | "
            f"{proof.get('1m')}/{proof.get('100m')} | {row['verdict']} | {row.get('owner') or ''} |"
        )
    lines += [
        "",
        "A uses a shared `$in` list with one fixture-local `_id` per side (`u0000002` / `gh-34495359374-s00`). "
        "Each side returns exactly one document, so a hit is never compared with a miss. The route proof is a prefix lookup; "
        "it is not presented as an aggregate explain.",
        "",
        "## B — materialized/sidecar or metadata (absolute ≤10 s)",
        "",
        "| id | kind | stages | 1M/100M cold ms | p50 1M/100M | p95 1M/100M | ratio diagnostic | docs 1M/100M | plan | verdict | owner |",
        "|---|---|---|---:|---:|---:|---:|---:|---|---|---|",
    ]
    for row in b:
        one, hundred = row["sides"]["1m"], row["sides"]["100m"]
        lines.append(
            f"| `{row['id']}` | {row.get('kind')} | {', '.join(row['stages'])} | "
            f"{one.get('cold_ms')}/{hundred.get('cold_ms')} | {one.get('p50_ms')}/{hundred.get('p50_ms')} | "
            f"{one.get('p95_ms')}/{hundred.get('p95_ms')} | {row.get('ratio')}x | "
            f"{row.get('documents_examined_1m')}/{row.get('documents_examined_100m')} | {row.get('plan')} | {row['verdict']} |"
        )
    lines += [
        "",
        "B is **not a raw full scan**. `group-sidecar` reads materialized per-bucket partials; `count-metadata` reads count metadata. "
        "The sidecar contract covers only empty `$match`, sealed buckets and `$sum/$count/$avg/$min/$max`. "
        "For the sidecar row, the materialized `n` totals equal the collection count on both sides (1,000,000 / 100,000,045); "
        "this is recorded as `sidecar_matches_count=true`, not inferred from the collection count.",
        "",
        "## C — raw full scan (no ratio; FAIL if timeout/over budget)",
        "",
        "| id | stages | plan | 1M cold ms | 100M cold ms | warm runs | p50 | p95 | docs 100M | verdict | owner | reason |",
        "|---|---|---|---:|---:|---|---:|---:|---:|---|---|---|",
    ]
    for row in c:
        one, hundred = row["sides"]["1m"], row["sides"]["100m"]
        lines.append(
            f"| `{row['id']}` | {', '.join(row['stages'])} | {row.get('plan') or ''} | {one.get('cold_ms')} | {hundred.get('cold_ms')} | "
            f"{len(hundred.get('warm_ms', []))} | {hundred.get('p50_ms')} | {hundred.get('p95_ms')} | {row.get('documents_examined_100m')} | "
            f"{row['verdict']} | {row.get('owner') or ''} | {reason(row)} |"
        )
    lines += [
        "",
        "C is intentionally **not** counted as a pass. It is the honest batch path for an unindexed 100M scan. "
        "Warm runs can hit page/result caches after the cold scan; cold decides. C has no local unsharded 100M reference because the boundary forbids copying the 60 GB fixture.",
        "",
        "## D — unsupported/declined (owner + reason, no PASS)",
        "",
        "| id | kind | stages/accumulators | expected_error | not_measured_reason | verdict | owner |",
        "|---|---|---|---|---|---|---|",
    ]
    for row in d:
        sig = ", ".join(row["stages"]) + ((" / " + ", ".join(row.get("accumulators", []))) if row.get("accumulators") else "")
        lines.append(
            f"| `{row['id']}` | {row.get('kind')} | {sig} | {row.get('expected_error') or ''} | {row.get('not_measured_reason') or row.get('reason') or ''} | {row['verdict']} | {row.get('owner') or ''} |"
        )
    lines += [
        "",
        "## Exact timed requests",
        "",
    ]
    for row in a + b + c:
        for size in ("1m", "100m"):
            side = row["sides"][size]
            if not side.get("ok"):
                lines.append(f"- `{row['id']}` {size}: no result — `{side.get('error')}`")
                continue
            lines += [
                f"- `{row['id']}` {size}: `{short(row['pipeline'], 500)}`",
                f"  - request sha256 `{side.get('request_sha256')}`; result sha256 `{side.get('result_sha256')}`",
                f"  - cold `{side.get('cold_ms')}` ms; warm `{side.get('warm_ms')}`; p50 `{side.get('p50_ms')}`; p95 `{side.get('p95_ms')}`",
            ]
    lines += [
        "",
        "## Parity",
        "",
        f"Lane A exact sharded-vs-local parity: **{parity['checked'] - parity['mismatches']}/{parity['checked']}** matches "
        f"(mismatches={parity['mismatches']}). {parity['rule']} Scope: {parity.get('scope', 'A')}. "
        f"{parity.get('not_checked_reason', '')}",
        "",
        "## B parity / sidecar correctness",
        "",
        f"Artifact `data/coverage/sidecar-correctness.json` records trigger, ready, update, delete, restart, open-bucket error, "
        f"filtered `$group` error and non-mergeable `$addToSet` error. "
        f"Exact sharded-vs-local sidecar result parity: {sidecar['checks'].get('b_parity_exact')} "
        "(same pipeline, exact JSON equality, no numeric type conversion). "
        f"Open-bucket result: `{sidecar.get('open_bucket_error')}`. "
        f"Filtered result: `{sidecar.get('filtered_group_error')}`. "
        f"Non-mergeable result: `{sidecar.get('nonmergeable_error')}`.",
        "",
        "## Coverage ownership (exactly one primary row per stage/accumulator)",
        "",
        "Additional non-primary cases remain in the JSON matrix; this table assigns each supported item exactly one primary row/lane.",
        "",
        "| stage/operator | primary case |",
        "|---|---|",
    ]
    for stage in sorted(stages):
        lines.append(f"| `{stage}` | `{stages[stage]}` |")
    lines += [
        "",
        "## Accumulator coverage",
        "",
        "| accumulator | primary case |",
        "|---|---|",
    ]
    for acc in sorted(accumulators):
        lines.append(f"| `{acc}` | `{accumulators[acc]}` |")
    lines += [
        "",
        "## Notes",
        "",
        "- A is an indexed/routed point aggregate; its ratio is meaningful.",
        "- B is a materialized or metadata path; it is fast but is not a raw scan.",
        "- C is a genuine raw scan with `NONODB_AGGREGATE_ALLOW_SCAN=1`; no ratio, only an absolute verdict.",
        "",
        "## Fix log (before/after)",
        "",
        "| fix | before | after | commit |",
        "|---|---|---|---|",
        "| Route leading `_id` `$match` to matched shards | s03-001 aggregate full scan 716 s | routed 4.5 ms cold | `5ad4c73` |",
        "| Routed fetch by exact `_id` + limit 1 | per-shard `$in` fetch 87 ms | exact primary-key fetch ~1 ms | `5ad4c73` |",
        "| Keep null/missing group keys in sidecar | 100M sidecar 99,999,995 rows / stale done 21815/21816 | 100,000,045 rows / rebuilt 21816/21816 | `af25533` |",
        f"| Restore raw 100M timeout to Lane C | timeout only in D | C FAIL, 3 warm runs, cold {raw_group_cold} ms | `7ac3623` |",
        "- D records unsupported merge/stages and out-of-scope writes; rows are not counted as passes.",
        "- `$search`, `$searchMeta`, `$vectorSearch` are unsupported on the 100M fixture absent their indexes and have explicit D rows.",
        "",
    ]
    MD.write_text("\n".join(lines) + "\n")
    print(f"wrote {MD}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
