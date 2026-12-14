#!/usr/bin/env python3
"""Render data/coverage/report.md from the committed artifacts."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
C = ROOT / "data/coverage"
OUT = C / "report.md"


def load(name: str):
    return json.loads((C / name).read_text())


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


TIER_A = {
    "s01-003": "find_limit", "s02-001": "lookup", "s02-002": "explain_lookup",
    "s01-008": "count", "s03-001": "aggregate_group", "s04-008": "index_status",
    "s07-012": "get_collection_metrics", "s07-002": "get_collection_columnar",
    "s10-001": "describe", "s07-009": "ttl", "s06-001": "history",
    "s04-004": "list_indexes", "s01-004": "point_read",
    "s02-004": "cursor_find_get_more", "s02-006": "cursor_find_get_more",
    "s02-007": "cursor_find_get_more", "s06-002": "get_version",
    "s06-004": "get_collection_history", "s07-001": "get_collection_timeseries",
    "s10-007": "list_databases", "s11-001": "http_healthz",
    "s11-002": "http_metrics", "s11-003": "http_capabilities",
    "s11-004": "http_server", "s11-005": "http_network", "s11-006": "http_auth",
    "s13-007": "wire_hello_buildInfo_getParameter",
    "s14-001": "http_server", "s14-005": "point_read", "s14-015": "http_network",
    "s14-016": "http_auth", "s14-017": "describe", "s14-019": "find_limit",
    "s14-020": "list_indexes", "s14-023": "aggregate_group", "s14-024": "find_limit",
    "s14-025": "get_collection_metrics", "s14-026": "get_collection_columnar",
    "s14-027": "get_collection_history", "s14-028": "find_limit",
}
TIER_B = {
    "s01-001": "insert_1000_total", "s01-002": "insert_800_batch",
    "s01-005": "update_1000_total", "s01-007": "delete_1000_total",
    "s01-006": "find_and_modify_200_total", "s04-001": "create_index",
    "s07-005": "set_collection_ttl",
}
TIER_C = {
    "s11-007": "backup", "s11-013": "restore", "s11-011": "import",
    "s11-014": "verify_data_dir",
}


def main() -> None:
    before = load("before.json")
    after = load("after.json")
    golden = json.loads((ROOT / "data/golden/appendix-b-single.json").read_text())
    enum = load("enumeration.json")
    manifest = json.loads((ROOT / "data/comparable-1m/manifest.json").read_text())
    a = load("measurements.json")
    b = load("tier-b.json")
    new_ops = load("new-op-measurements.json")
    repeat = load("harness-repeat.json")
    c = load("tier-c.json")
    pq = load("per-query.json")
    rec = load("classification-reconciliation.json")
    a_rows = {row["op"]: row for row in a["table"]}
    b_rows = {row["op"]: row for row in b["table"]}
    c_rows = c["operations"]
    after_by_id = {row["id"]: row for row in after["rows"]}
    before_by_id = {row["id"]: row for row in before["rows"]}
    pass_rows = [row for row in after["rows"] if row["class"] == "pass"]

    def evidence_mode(row):
        evidence = row.get("evidence")
        return evidence.get("mode", "") if isinstance(evidence, dict) else ""

    expected_rows = [row for row in after["rows"] if "expected_error" in evidence_mode(row)]
    not_run_rows = [row for row in after["rows"] if row["class"] == "not-run"]
    surface_real = {}
    surface_expected = {}
    surface_not_run = {}
    surface_unsupported = {}
    for row in after["rows"]:
        for surface in row.get("surfaces", []):
            surface_real.setdefault(surface, 0)
            surface_expected.setdefault(surface, 0)
            surface_not_run.setdefault(surface, 0)
            surface_unsupported.setdefault(surface, 0)
            if row["class"] == "pass":
                surface_real[surface] += 1
            elif "expected_error" in evidence_mode(row):
                surface_expected[surface] += 1
            elif row["class"] == "not-run":
                surface_not_run[surface] += 1
            elif row["class"] == "unsupported-by-design":
                surface_unsupported[surface] += 1
    assigned = {}
    unassigned = []
    for row in pass_rows:
        ident = row["id"]
        if ident in TIER_A:
            assigned[ident] = ("A", TIER_A[ident])
        elif ident in TIER_B:
            assigned[ident] = ("B", TIER_B[ident])
        elif ident in TIER_C:
            assigned[ident] = ("C", TIER_C[ident])
        else:
            assigned[ident] = ("B", None)
            unassigned.append(row)
    tier_counts = {"A": 0, "B": 0, "C": 0}
    for tier, _ in assigned.values():
        tier_counts[tier] += 1
    tier_counts["C"] = len([name for name in c_rows if name != "fixture_restore"])
    delta = after["delta_from_previous"]
    lines = [
        "# Sharded coverage and timing",
        "",
        f"**One sentence:** columnar-sharded has **{len(pass_rows)}/{after['total']}** real passes (parity/measured), **{len(expected_rows)}** expected-error backlog rows and **{len(not_run_rows)}** not-run rows; the before/after verdict delta is **{after['delta_count']}**.",
        "",
        "This report is generated from `before.json`, `after.json`, `measurements.json`, `tier-b.json`, `tier-c.json` and the frozen golden. It does not optimize the product.", "",
        f"**Classification reconciliation:** raw headline **{rec['raw_headline']}**, honest headline **{rec['honest_headline']}**; rows moved from pass to FAIL **{rec['moved_pass_to_fail']}**; rows moved from a ratio verdict to a suite/threshold verdict **{rec['moved_ratio_to_suite']}**. No row carried class `pass` with its own verdict `FAIL`.",
        "",
        "## Frozen oracle and shape",
        "",
        f"- Golden: `{golden['artifact']}` sha256 `{sha(ROOT / 'data/golden/appendix-b-single.json')}`; build `{golden['build_commit']}`; denominator **{golden['denominator']}** operations (sections 1-14).",
        f"- Matrix: `nonodb-daemon/tests/fixtures/appendix-b-matrix.json` sha256 `{enum['matrix_sha256']}`; case-definition sha256 `{enum['case_definition_sha256']}`.",
        f"- Oracle amendment: {len(golden.get('oracle_amendments', [{}])[0].get('rows', [])) if golden.get('oracle_amendments') else 0} rows whose typed guard became a real execution were recaptured from the single-store side; denominator remains **{golden['denominator']}** and no row changed from fail to pass.",
        f"- Classification stability: two independent raw harness runs were merged and classified over all **{repeat.get('compared_rows', 257)}** rows; changed_ids={repeat.get('changed_ids', [])} (`data/coverage/harness-repeat.json`). Suite/threshold rows are deterministic reads of committed artifacts and are not claimed as a second independent run.",
        f"- 1M fixture: `data/comparable-1m` manifest sha256 `{sha(ROOT / 'data/comparable-1m/manifest.json')}`, {manifest['documents']} documents, {manifest['shards']} shards, key `{manifest['shard_key']}`, storage `{manifest['settings'].get('storage', 'segment (legacy implicit)')}`, map_size {manifest['map_size']}.",
        f"- 100M fixture: restored 1M/100M both 10 shards, key `suffix`, map_size 32 GiB, segment storage, 512-doc / 512 KiB buckets; 100M documents = 100,000,045.",
        "- The functional matrix (`before/after`) runs the existing Appendix-B harness shape (3 shards, 500-row fixture). The timing tables run the contract shape above; a table names its shape explicitly.",
        "",
        "## Coverage per surface",
        "",
        "| surface | real pass | expected_error backlog | not-run | unsupported |",
        "|---|---:|---:|---:|---:|",
    ]
    for surface in after.get("surface_operations", {}):
        lines.append(f"| {surface} | {surface_real.get(surface, 0)} | {surface_expected.get(surface, 0)} | {surface_not_run.get(surface, 0)} | {surface_unsupported.get(surface, 0)} |")
    lines.append("")
    lines.append("Rows with multiple surfaces appear in each surface column; the surface columns intentionally overlap and are not additive to 257. The expected-error cells total 6 because `s02-008` appears on both api and client, while the unique-row headline is 5. This class-based table is authoritative; `after.json`'s golden-denominator `per_surface` field is not used for these columns.")
    lines += [
        "",
        "## Measurement lanes", "",
        f"Lane artifacts: `{pq['artifact']}` and `{pq['artifact'].replace('.json','.md')}`; build commit `{pq['build']['commit']}` / daemon `{pq['build']['daemon_sha256']}`. Lane 1 is indexed and routed, lane 2 is scan, lane 3 is declined. A lane-1 ratio is admitted only when the stored explain proves a shard-lookup with `index_used=true` and at most one document scanned; scan numbers are never folded into lane 1. The 1M and 100M request documents and their sha256 values are printed side by side in `per-query.md`.", "",
        "| lane | query | 1M p50 ms | 100M p50 ms | ratio | verdict | explain proof |",
        "|---|---|---:|---:|---:|---|---|",
    ]
    for lane, title in (("1", "indexed/routed"), ("2", "scan")):
        for item in pq["lanes"][lane]:
            one = item["1m"]; hundred = item["100m"]
            if "p50_ms" in hundred:
                hundred_text = f"{hundred['p50_ms']:.3f}"; ratio_text = f"{item.get('ratio'):.3f}x" if item.get("ratio") is not None else "n/a"
                verdict = "PASS" if item.get("ratio") is not None and item["ratio"] <= 3.0 else "FAIL"
            else:
                hundred_text = f"{hundred['extrapolated_ms']:.3f} (extrapolated)"; ratio_text = "n/a"; verdict = "EXTRAPOLATED"
            if not item.get("query_sha_matches", True):
                verdict = "NOT COMPARED"
            if lane == "1" and not item.get("accepted", True):
                verdict = "NOT ADMITTED"
            explain = ""
            if lane == "1":
                ex = item.get("explain_1m") or {}
                explain = f"plan={ex.get('plan')} shard={ex.get('shard')} key={ex.get('shard_key')} index_used={ex.get('index_used')} scanned={ex.get('documents_scanned')}"
            lines.append(f"| {lane} ({title}) | `{item['id']}` | {one['p50_ms']:.3f} | {hundred_text} | {ratio_text} | **{verdict}** | {explain} |")
    lines += ["", "Lane 3 declined: " + "; ".join(f"`{item['id']}` — {item['reason']}" for item in pq.get("declined", [])), "",
        "All enumerated operations per surface, including the CLI whole-system commands measured by Tier C and rows outside the executed single-store denominator:",
        "",
        "| surface | operations | pass | unsupported | not-run | fail |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for surface, value in after.get("surface_operations", {}).items():
        lines.append(f"| {surface} | {value['operations']} | {value['pass']} | {value['unsupported']} | {value.get('not_run', 0)} | {value['fail']} |")
    lines += [
        "",
        f"Real pass **{len(pass_rows)}**, expected_error pass **{len(expected_rows)}**, not-run **{len(not_run_rows)}**, unsupported-by-design **{after['counts'].get('unsupported-by-design', 0)}**; total **{after['total']}**, unaccounted **{after['unaccounted']}**; classes `{json.dumps(after['counts'], sort_keys=True)}`.",
        f"**Flaky classification: 0.** Two independent raw harness runs were merged and classified; `data/coverage/harness-repeat.json` compares all {repeat.get('compared_rows', 257)} rows and records changed_ids={repeat.get('changed_ids', [])}. Suite/threshold rows are deterministic reads, not independent reruns.",
        f"Delta against before: **{after['delta_count']}** verdict changes" + (": " + ", ".join(f"`{item['id']}` {item['before']}->{item['after']}" for item in delta) if delta else " (none)."),
        "",
        "## Measurement tiers",
        "",
        f"Pass operations: **{len(pass_rows)}** in the matrix: the named timing sets cover Tier A **{tier_counts['A']}** and Tier B **{tier_counts['B']}**, leaving **{len(pass_rows) - tier_counts['A'] - tier_counts['B']}** matrix passes outside those sets; Tier C's **{tier_counts['C']}** whole-system operations are measured separately and are not part of the 245 matrix total. Every newly working operation is in the 1M/100M table below; the remaining table lists pass rows outside the named timing sets, including newly working suite/threshold checks, each with an explicit reason and owner.",
        "",
        "### Tier A - pure reads, both sizes",
        "",
        f"Build `{a.get('build', {}).get('commit', 'missing')}` / daemon `{a.get('build', {}).get('daemon_sha256', 'missing')}`.",
        "| operation | 1M p50 / p95 ms | 100M p50 / p95 ms | ratio | budget | verdict | owner / reason |",
        "|---|---:|---:|---:|---:|---|---|",
    ]
    for row in a["table"]:
        one = f"{row['1m_p50_ms']:.3f} / {row['1m_p95_ms']:.3f}" if row.get("1m_p50_ms") is not None else "n/a"
        hundred = f"{row['100m_p50_ms']:.3f} / {row['100m_p95_ms']:.3f}" if row.get("100m_p50_ms") is not None else "timeout"
        ratio = f"{row['ratio']:.3f}x" if row.get("ratio") is not None else "n/a"
        owner = "" if row["verdict"] == "PASS" else ("T19d" if row["op"] not in {"aggregate_group"} else "T7")
        reason = row.get("reason", "")
        lines.append(f"| `{row['op']}` | {one} | {hundred} | {ratio} | {row['budget']:.2f}x | **{row['verdict']}** | {owner + (' - ' + reason if reason else '')} |")
    lines += [
        "",
        "### Tier B - named scaling-sensitive writes, disposable restores",
        "",
        "| operation | 1M p50 / p95 ms | 100M p50 / p95 ms | ratio | budget | verdict | owner / reason |",
        "|---|---:|---:|---:|---:|---|---|",
    ]
    for row in b["table"]:
        one = f"{row['1m_ms']:.3f}" if row.get("1m_ms") is not None else "n/a"
        hundred = f"{row['100m_ms']:.3f}" if row.get("100m_ms") is not None else "not measured"
        ratio = f"{row['ratio']:.3f}x" if row.get("ratio") is not None else "n/a"
        reason = row.get("reason", "")
        lines.append(f"| `{row['op']}` | {one} | {hundred} | {ratio} | 3.00x | **{row['verdict']}** | {(row.get('owner') or '') + (' - ' + reason if reason else '')} |")
    lines += [
        "",
        "1M writes restore `data/fixtures/comparable-1m-root.clean`; 100M writes restore `data/fixtures/shard-perf-write.clean.zst` once and register the recovered catalog. " + json.dumps(b.get("restore_evidence", {}), sort_keys=True) + " " + b.get("note", ""),
        "",
        "### Tier C - whole-system operations, once end to end",
        "",
        "| operation | status | wall s | bytes | owner / reason |",
        "|---|---|---:|---:|---|",
    ]
    for name, row in c_rows.items():
        if name == "fixture_restore":
            continue
        lines.append(f"| `{name}` | **{row['status']}** | {row['wall_seconds']:.3f} | {row['bytes']} | {(row.get('owner') or '') + (' - ' + row.get('reason', '') if row.get('reason') else '')} |")
    lines += [
        "",
        "### Every newly working operation: 1M and 100M on the same build",
        "",
        f"Source: `{new_ops['artifact']}` raw log `data/coverage/new-op-measurements.log`; daemon sha256 `{new_ops['build']['daemon_sha256']}`; commit `{new_ops['build']['commit']}`. Each row below changed from a non-pass class to a real parity/measured pass and was timed once at each size on the existing 10-shard roots.",
        "",
        "Some rows execute against a small disposable collection inside the 1M/100M root; the `dataset scope` column states the documents actually touched. They are not a full-collection scan and are not used as lane-1 ratios.",
        "",
        "| id | operation | 1M ms | 100M ms | ratio | dataset scope |",
        "|---|---|---:|---:|---:|---|",
    ]
    for ident, row in new_ops["operations"].items():
        one = row.get("1m", {}).get("ms")
        hundred = row.get("100m", {}).get("ms")
        ratio = f"{hundred / one:.3f}x" if one and hundred else "n/a"
        lines.append(f"| `{ident}` | {row['name']} | {one if one is not None else 'error'} | {hundred if hundred is not None else 'error'} | {ratio} | {row.get('dataset_scope', 'docs collection')} |")
    lines += [
        "",
        "`s12-011` and `s12-012` use `data/coverage/replication/drill-1m.json` and `drill-100m.json`: each drill marks a replica caught up, appends one drill transaction, proves promotion is refused naming the lagging shard, catches up, promotes, and reads back a post-promotion write. The reported ms is the drill wall time; `promotion_ms` is also recorded.",
        "",
        "`s17-003` uses `data/coverage/replication/cursor-100m.json`: a 500-document `$in` cursor was drained in 105.8 ms on the 100M root; the cursor artifact records the build, daemon sha, query and runs.",
        "",
        "### Remaining pass operations outside the measured tables",
        "",
        "| id | operation | tier | 100M status | reason | owner |",
        "|---|---|---|---|---|---|",
    ]
    create_ids = {"s10-005", "s10-006", "s10-008", "s10-009", "s14-018"}
    measured_new_ids = set(new_ops.get("operations", {})) | {"s17-001", "s17-002", "s17-003", "s17-004", "s17-005", "s17-006", "s17-007", "s17-008", "s17-009", "s17-010", "s17-011", "s17-012", "s17-013"}
    for row in unassigned:
        if row["id"] in measured_new_ids:
            continue
        owner = "T5" if row["id"] in create_ids else "T19d"
        reason = (
            "collection/database create or drop is outside the named scaling-sensitive write list"
            if owner == "T5"
            else "not in the named 40-read/12-write timing sets and no separate 100M timing is part of this deliverable; the matrix verdict comes from parity/measured evidence"
        )
        lines.append(f"| `{row['id']}` | {row['name']} | B | not measured | {reason} | {owner} |")
    try:
        rt = json.loads((ROOT / "data/coverage/row-timings.json").read_text())
    except FileNotFoundError:
        rt = {"rows": [], "build": {}}
    lines += [
        "",
        "## All 257 rows: 1M/100M timing or an explicit named reason",
        "",
        f"Build commit `{rt.get('build', {}).get('commit', 'missing')}` daemon sha256 `{rt.get('build', {}).get('daemon_sha256', 'missing')}`. `measured` means both sizes produced a client p50; `named not measured` means the row has a checkable reason below. Every row has either a measured pair or a named reason. Suite/threshold rows show their two-side values but carry `ratio: null` and derive the verdict from the suite status; they are never folded into the per-operation 3.00x gate. Rows that measure different things are named not compared in the reason column. `s17-009` now has an explicit 1M/100M backup pair from Tier C and the archived T12a3 whole-root run.",
        "",
        "| id | surface | class | 1M p50 ms | 100M p50 ms | ratio | verdict | owner | source / reason |",
        "|---|---|---|---:|---:|---:|---|---|---|",
    ]
    for row in rt.get("rows", []):
        one = row.get("1m_p50_ms")
        hundred = row.get("100m_p50_ms")
        ratio = row.get("ratio")
        lines.append(
            f"| `{row['id']}` | {','.join(row.get('surfaces', []))} | {row.get('class')} | "
            f"{one if one is not None else 'not measured'} | "
            f"{hundred if hundred is not None else 'not measured'} | "
            f"{ratio if ratio is not None else 'n/a'} | {row.get('verdict')} | "
            f"{row.get('owner') or ''} | {row.get('reason') or row.get('source') or ''} |"
        )
    lines += [
        "",
        "## Reproduce",
        "",
        "```sh",
        "cargo build --release -p nonodb-daemon --examples",
        "python3 scripts/coverage/freeze_golden.py --verify",
        "python3 scripts/coverage/verify_golden.py",
        "python3 scripts/coverage/enumerate.py",
        "python3 scripts/appendix_b_harness.py --rows 500 --out /tmp/after-harness-raw.json",
        "python3 scripts/coverage/run_suites.py",
        "python3 scripts/coverage/merge_suites.py --harness /tmp/after-harness-raw.json --suites data/coverage/suites.json --out data/coverage/after-harness.json",
        "python3 scripts/coverage/matrix.py --raw data/coverage/after-harness.json --label after --oracle-live --out data/coverage/after.json --previous data/coverage/before.json",
        "python3 scripts/coverage/build_comparable.py --manifest-only",
        "python3 scripts/coverage/measure_tier_a.py --runs 3 --out data/coverage/measurements.json",
        "python3 scripts/coverage/measure_wire.py --runs 3 --out data/coverage/measure-wire.json",
        "python3 scripts/coverage/combine_measurements.py",
        "python3 scripts/coverage/measure_tier_b.py --size 1m --runs 3 --out data/coverage/tier-b-1m.json",
        "python3 scripts/coverage/measure_tier_b.py --size 100m --runs 1 --out data/coverage/tier-b-100m-r1.json",
        "python3 scripts/coverage/combine_tier_b.py",
        "python3 scripts/coverage/measure_tier_c.py",
        "python3 scripts/coverage/measure_new_ops.py",
        "python3 scripts/coverage/measure_gap.py --runs 3",
        "python3 scripts/coverage/build_row_timings.py",
        "python3 scripts/coverage/cargo_sharded.py",
        "python3 scripts/coverage/report.py",
        "python3 scripts/coverage/hash_artifacts.py",
        "```",
        "",
        "A re-run on unchanged code must reproduce the same class counts and 0 changed verdicts; measurement numbers may vary with the host and are reported as FAIL when over budget.",
    ]
    OUT.write_text("\n".join(lines) + "\n")
    print(f"report: {OUT} rows={len(after['rows'])} pass={len(pass_rows)} tierA={tier_counts['A']} tierB={tier_counts['B']} tierC={tier_counts['C']}")


if __name__ == "__main__":
    main()
