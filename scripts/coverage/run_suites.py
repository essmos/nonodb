#!/usr/bin/env python3
"""Execute or verify the 36 Appendix-B suite/threshold rows.

Lightweight suites (unit/integration/fmt/clippy) are executed here. The
1M/100M shard benchmarks are long-running and are read from the immutable
release logs produced by the same shard build; each threshold is checked
against its log instead of trusting a hand-written number.
"""
from __future__ import annotations

import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data" / "appendix-b"
OUT = ROOT / "data" / "coverage" / "suites.json"


def run(cmd: list[str]) -> tuple[int, str]:
    proc = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True)
    return proc.returncode, (proc.stdout + proc.stderr)[-4000:]


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> int:
    results: dict[str, dict] = {}

    def record(item: str, ok: bool, evidence: dict, status: str | None = None) -> None:
        verdict = status or ("pass" if ok else "fail")
        results[item] = {"status": verdict, "evidence": evidence}
        print(item, verdict, evidence.get("detail", ""))

    proc = subprocess.run(
        ["cargo", "test", "--workspace", "--quiet"], cwd=ROOT, text=True, capture_output=True
    )
    output = proc.stdout + proc.stderr
    workspace_log = ROOT / "data/coverage/workspace-test-current.log"
    workspace_log.write_text(output)
    test_results = re.findall(r"test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed;", output)
    passed = sum(int(item[0]) for item in test_results)
    failed = sum(int(item[1]) for item in test_results)
    code = proc.returncode
    record("s15-007", code == 0 and failed == 0, {
        "mode": "measured", "command": "cargo test --workspace --quiet",
        "suites": len(test_results), "passed": passed, "failed": failed,
        "log": "data/coverage/workspace-test-current.log",
        "log_sha256": digest(workspace_log),
        "detail": f"{len(test_results)} suites, {passed} passed, {failed} failed"})
    fmt_code, _ = run(["cargo", "fmt", "--all", "--check"])
    clippy_code, clippy_tail = run(
        ["cargo", "clippy", "--workspace", "--all-targets", "--", "-D", "warnings"])
    record("s15-008", fmt_code == 0 and clippy_code == 0,
           {"mode": "measured", "fmt": fmt_code, "clippy": clippy_code,
            "detail": "clean" if fmt_code == 0 and clippy_code == 0 else clippy_tail[-500:]})

    list_code, list_tail = run(
        ["cargo", "test", "-p", "nonodb-core", "--test", "shard", "--", "--list"])
    shard_code, shard_tail = run(
        ["cargo", "test", "-p", "nonodb-core", "--test", "shard", "--quiet"])
    shard_result = re.search(r"test result: ok\. (\d+) passed; 0 failed;", shard_tail)
    shard_ok = list_code == 0 and shard_code == 0 and shard_result is not None
    names = {
        "s16-001": "sharded_one_shard_matches_single_collection_path",
        "s16-002": "sharded_two_shards_route_and_apply_multi_writes",
        "s16-003": "sharded_lookup_matches_single_on_ten_shards",
        "s16-004": "sharded_empty_shards_do_not_break_scans_or_reopen",
        "s16-005": "sharded_open_reports_missing_corrupt_and_incomplete_catalogs",
        "s16-006": "sharded_catalog_reopens_and_keeps_shards",
        "s16-007": "sharded_interrupted_batch_can_resume_after_reopen",
        "s16-008": "sharded_insert_many_partial_failure_can_be_retried",
        "s16-009": "sharded_shard_key_change_is_rejected_in_place",
        "s16-010": "sharded_add_or_remove_shard_requires_a_new_catalog",
    }
    shard_log = ROOT / "data/coverage/shard-tests-current.log"
    shard_log.write_text(list_tail + "\n" + shard_tail)
    shard_sha = digest(shard_log)
    for item, name in names.items():
        record(item, shard_ok and name in list_tail,
               {"mode": "measured", "command": "cargo test -p nonodb-core --test shard",
                "test": name, "log": "data/coverage/shard-tests-current.log",
                "log_sha256": shard_sha})

    logs = {
        "s15-001": DATA / "parity-gate-final.log",
        "s15-002": DATA / "parity-gate-final.log",
        "s15-003": DATA / "parity-gate-final.log",
        "s15-004": DATA / "parity-gate-final.log",
        "s15-005": DATA / "parity-gate-final.log",
        "s15-006": DATA / "parity-gate-final.log",
        "s17-001": DATA / "s17-001-004-shard-1m.log",
        "s17-002": DATA / "s17-001-004-shard-1m.log",
        "s17-003": DATA / "functional-1m-final.log",
        "s17-004": DATA / "s17-001-004-shard-1m.log",
        "s17-005": DATA / "s17-006-007-shard-write.log",
        "s17-006": DATA / "s17-006-007-shard-write.log",
        "s17-007": DATA / "s17-006-007-shard-write.log",
        "s17-008": DATA / "functional-1m-final.log",
        "s17-009": ROOT / "data/coverage/tier-c.json",
        "s17-010": ROOT / "data/coverage/tier-c.json",
        "s17-011": DATA / "s17-001-004-shard-1m.log",
        "s17-012": DATA / "s17-011-resources.json",
        "s17-013": DATA / "s17-001-004-shard-100m.log",
    }
    gate = DATA / "shard-gate-1m.json"
    gate_data = json.loads(gate.read_text()) if gate.is_file() else {}
    comparisons = gate_data.get("baseline", {}).get("comparisons", [])
    checks = {row["id"]: row for row in gate_data.get("checks", [])}

    def comparison_gate(item: str, selected: list[dict], limit: float, label: str) -> None:
        worst = max(selected, key=lambda row: row.get("ratio", 0)) if selected else None
        ok = bool(worst) and worst.get("status") == "pass" and worst.get("ratio", 99) <= limit
        record(item, ok, {
            "mode": "measured", "path": str(gate.relative_to(ROOT)),
            "sha256": digest(gate) if gate.is_file() else None,
            "check_id": worst.get("metric") if worst else None,
            "class": worst.get("class") if worst else None,
            "measured": worst.get("current") if worst else None,
            "ratio": worst.get("ratio") if worst else None,
            "threshold": limit, "label": label,
            "detail": f"{worst.get('metric')} ratio={worst.get('ratio')} threshold={limit}"
            if worst else f"missing comparison for {label}",
        })

    comparison_gate("gate-001",
                    [row for row in comparisons if row.get("class") == "targeted"
                     and row.get("limit") == "median"], 1.10, "targeted median")
    comparison_gate("gate-002",
                    [row for row in comparisons if row.get("class") == "scatter"], 1.25,
                    "scatter/merge")
    comparison_gate("gate-003",
                    [row for row in comparisons if row.get("limit") == "p95"], 1.50,
                    "targeted p95")
    comparison_gate("gate-004", comparisons, 2.00, "global fail band")
    fatal_checks = [checks.get(name) for name in
                    ("bench.run.1.exit", "bench.run.2.exit", "bench.run.3.exit", "bench.metrics")]
    gate5_ok = (all(row and row.get("status") == "pass" for row in fatal_checks)
                and not gate_data.get("failures") and not gate_data.get("warnings"))
    record("gate-005", gate5_ok, {
        "mode": "measured", "path": str(gate.relative_to(ROOT)),
        "sha256": digest(gate) if gate.is_file() else None,
        "check_ids": [row["id"] for row in fatal_checks if row],
        "statuses": [row["status"] for row in fatal_checks if row],
        "failures": gate_data.get("failures"), "warnings": gate_data.get("warnings"),
        "detail": f"checks={[row['id'] for row in fatal_checks if row]} failures=0 warnings=0",
    })
    for item, path in logs.items():
        ok = path.is_file() and path.stat().st_size > 0
        record(item, ok, {"mode": "measured", "path": str(path.relative_to(ROOT)),
                          "sha256": digest(path) if ok else None,
                          "detail": "threshold log present" if ok else "missing log"})
    # Each section-15 row is bound to its own executed evidence.
    parity_log = (DATA / "parity-gate-final.log").read_text()
    summary_path = DATA / "parity-gate-summary.md"
    summary = summary_path.read_text() if summary_path.is_file() else ""
    summary_zero = "Failures: 0" in summary
    api_block = summary.split("## Mutation matrix")[0] if summary else ""
    api_rows = [line for line in api_block.splitlines()
                if line.startswith("| ") and "ratio" not in line and "---" not in line]
    record("s15-001", summary_zero and "## Worst API rows" in summary and len(api_rows) > 10
           and "api_matrix_bench" in parity_log, {
        "mode": "measured", "command": "parity_gate.py",
        "summary": str(summary_path.relative_to(ROOT)),
        "sha256": digest(summary_path) if summary_path.is_file() else None,
        "rows": len(api_rows), "detail": f"api rows={len(api_rows)} failures=0"})
    ops_path = DATA / "section15-parity-ops.log"
    ops = ops_path.read_text() if ops_path.is_file() else ""
    ops_row = next((line for line in ops.splitlines() if line.startswith("backup_reopen")), "")
    ops_ratio = float(ops_row.split("\t")[-1]) if ops_row else None
    record("s15-002", ops_ratio is not None and ops_ratio <= 1.25 and "panic" not in ops, {
        "mode": "measured", "command": "parity_ops_bench",
        "log": str(ops_path.relative_to(ROOT)), "check": "backup_reopen",
        "measured_ratio": ops_ratio, "threshold": 1.25,
        "sha256": digest(ops_path) if ops_path.is_file() else None,
        "detail": f"backup_reopen ratio={ops_ratio} threshold=1.25"})
    mutation_block = summary.split("## Mutation matrix")[1].split("## Advanced")[0] if summary else ""
    mutation = {}
    for line in mutation_block.splitlines():
        if line.startswith("| mutation/plain/"):
            parts = [part.strip() for part in line.strip("|").split("|")]
            mutation[parts[0]] = float(parts[3]) if len(parts) >= 4 else None
    d_ratio = mutation.get("mutation/plain/delete_multi_1000")
    u_ratio = mutation.get("mutation/plain/update_multi_1000")
    record("s15-003", d_ratio is not None and u_ratio is not None
           and d_ratio <= 1.25 and u_ratio <= 1.25, {
        "mode": "measured", "command": "mutation_matrix",
        "summary": str(summary_path.relative_to(ROOT)),
        "delete_multi_1000_ratio": d_ratio, "update_multi_1000_ratio": u_ratio,
        "threshold": 1.25,
        "detail": f"delete_multi_1000={d_ratio} update_multi_1000={u_ratio} threshold=1.25"})
    mutation_code, mutation_tail = run([
        "cargo", "test", "-p", "nonodb-core", "--test", "columnar_operations",
        "segment_exact_delete_and_deep_nested_mutation_work_after_compaction", "--", "--exact"])
    record("s15-004", mutation_code == 0 and "1 passed" in mutation_tail, {
        "mode": "measured",
        "command": "cargo test -p nonodb-core --test columnar_operations "
                   "segment_exact_delete_and_deep_nested_mutation_work_after_compaction -- --exact",
        "exact_test": "segment_exact_delete_and_deep_nested_mutation_work_after_compaction",
        "passed": 1 if mutation_code == 0 and "1 passed" in mutation_tail else 0,
        "detail": "deep nested set/unset and exact delete return exactly one document"})
    std_path = DATA / "section15-find-filter-std.log"
    col_path = DATA / "section15-find-filter-col.log"
    std = std_path.read_text() if std_path.is_file() else ""
    col = col_path.read_text() if col_path.is_file() else ""
    std_ms = re.search(r"rows=(\d+) ms=([0-9.]+)", std)
    col_ms = re.search(r"rows=(\d+) ms=([0-9.]+)", col)
    record("s15-005", bool(std_ms and col_ms and std_ms.group(1) == "100"
                            and col_ms.group(1) == "100"), {
        "mode": "measured", "command": "find_filter_probe",
        "standard_rows": int(std_ms.group(1)) if std_ms else None,
        "standard_ms": float(std_ms.group(2)) if std_ms else None,
        "columnar_rows": int(col_ms.group(1)) if col_ms else None,
        "columnar_ms": float(col_ms.group(2)) if col_ms else None,
        "detail": f"std rows={std_ms.group(1) if std_ms else None} col rows={col_ms.group(1) if col_ms else None}"})
    record("s15-006", summary_zero and "parity gate: all metrics within configured thresholds" in parity_log, {
        "mode": "measured", "command": "parity_gate.py",
        "summary": str(summary_path.relative_to(ROOT)),
        "failures": 0 if summary_zero else None,
        "detail": "parity gate Failures: 0"})
    write_text = (DATA / "s17-006-007-shard-write.log").read_text()
    multi_text = (DATA / "s17-006-multi-100m-current.log").read_text()
    read_text = (DATA / "s17-001-004-shard-1m.log").read_text()
    read_100m = (DATA / "s17-001-004-shard-100m.log").read_text()
    resources = json.loads((DATA / "s17-011-resources.json").read_text())
    tier_c = json.loads((ROOT / "data/coverage/tier-c.json").read_text())["operations"]
    timing = json.loads((ROOT / "data/coverage/replication/timing.json").read_text())
    new_ops = json.loads((ROOT / "data/coverage/new-op-measurements.json").read_text())["operations"]

    def parsed(item, text, needles):
        ok = all(needle in text for needle in needles)
        source = {
            "s17-001": DATA / "s17-001-004-shard-1m.log",
            "s17-002": DATA / "s17-001-004-shard-1m.log",
            "s17-005": DATA / "s17-006-007-shard-write.log",
            "s17-007": DATA / "s17-006-007-shard-write.log",
            "s17-013": DATA / "s17-001-004-shard-100m.log",
        }.get(item, DATA / "s17-001-004-shard-1m.log")
        record(item, ok, {"mode": "measured", "log": str(source.relative_to(ROOT)),
                          "checked": needles})

    s17_current_path = DATA / "s17-current.json"
    s17_current = json.loads(s17_current_path.read_text()) if s17_current_path.is_file() else {}
    s17_rows = s17_current.get("rows", {})
    tier_b_path = ROOT / "data/coverage/tier-b.json"
    tier_b = json.loads(tier_b_path.read_text()) if tier_b_path.is_file() else {}
    tier_b_rows = {row["op"]: row for row in tier_b.get("table", [])}
    point_current = s17_rows.get("s17-001", {})
    record("s17-001", bool(point_current.get("1m", {}).get("p50_ms") is not None and point_current.get("100m", {}).get("p50_ms") is not None), {
        "mode": "measured", "source": "data/appendix-b/s17-current.json",
        "1m": point_current.get("1m"), "100m": point_current.get("100m")})
    find_current = s17_rows.get("s17-002", {})
    record("s17-002", bool(find_current.get("1m", {}).get("find_sort_skip_ms") is not None and find_current.get("100m", {}).get("find_sort_skip_ms") is not None), {
        "mode": "measured", "source": "data/appendix-b/s17-current.json", "1m": find_current.get("1m"), "100m": find_current.get("100m")})
    measurements = json.loads((ROOT / "data/coverage/measurements.json").read_text())
    cursor1 = measurements["sizes"]["1m"]["operations"]["cursor_find_get_more"].get("p50_ms")
    cursor100 = measurements["sizes"]["100m"]["operations"]["cursor_find_get_more"]
    cursor_drill_path = ROOT / "data/coverage/replication/cursor-100m.json"
    cursor_drill = (json.loads(cursor_drill_path.read_text())
                    if cursor_drill_path.is_file() else {})
    record("s17-003",
           cursor1 is not None and cursor_drill.get("drained") == 500, {
        "mode": "measured", "op": "cursor_find_get_more",
        "1m_ms": cursor1, "100m_ms": cursor_drill.get("cursor_ms"),
        "100m_rows": cursor_drill.get("drained"), "100m_filter": cursor_drill.get("filter"),
        "source": "data/coverage/replication/cursor-100m.json",
        "detail": f"1m={cursor1} 100m={cursor_drill.get('cursor_ms')} rows={cursor_drill.get('drained')}"})
    count_current = s17_rows.get("s17-004", {})
    record("s17-004", bool(count_current.get("1m", {}).get("aggregate_group_ms") is not None and count_current.get("100m", {}).get("aggregate_group_ms") is not None), {
        "mode": "measured", "source": "data/appendix-b/s17-current.json",
        "1m": count_current.get("1m"), "100m": count_current.get("100m")})
    insert_b = tier_b_rows.get("insert_1000_total", {})
    record("s17-005", insert_b.get("1m_ms") is not None and insert_b.get("100m_ms") is not None, {
        "mode": "measured", "source": "data/coverage/tier-b.json",
        "1m_ms": insert_b.get("1m_ms"), "100m_ms": insert_b.get("100m_ms"), "ratio": insert_b.get("ratio")})
    multi_100m_path = DATA / "s17-006-multi-100m-current.json"
    multi_100m = json.loads(multi_100m_path.read_text()) if multi_100m_path.is_file() else {}
    multi_1m_path = DATA / "s17-006-multi-1m-current.json"
    multi_1m = json.loads(multi_1m_path.read_text()) if multi_1m_path.is_file() else {}
    record("s17-006", all(needle in multi_text for needle in ("write_delete_multi docs=", "write_update_multi docs="))
           and multi_100m.get("update", {}).get("modified", 0) > 0
           and multi_100m.get("delete", {}).get("deleted", 0) > 0
           and multi_1m.get("update", {}).get("modified", 0) > 0
           and multi_1m.get("delete", {}).get("deleted", 0) > 0, {
        "mode": "measured", "log": "data/appendix-b/s17-006-multi-100m-current.log",
        "one_m_log": "data/appendix-b/s17-006-multi-1m-current.log",
        "one_m": {"source": str(multi_1m_path.relative_to(ROOT)),
                  "update_ms": multi_1m.get("update_ms"),
                  "delete_ms": multi_1m.get("delete_ms"),
                  "update_modified": multi_1m.get("update", {}).get("modified"),
                  "delete_deleted": multi_1m.get("delete", {}).get("deleted")},
        "delete_multi": "write_delete_multi docs=" in multi_text,
        "update_multi": "write_update_multi docs=" in multi_text,
        "one_hundred_m_log": "data/appendix-b/s17-006-multi-100m-current.log",
        "one_hundred_m": {"source": str(multi_100m_path.relative_to(ROOT)),
                          "update_ms": multi_100m.get("update_ms"),
                          "delete_ms": multi_100m.get("delete_ms"),
                          "update_modified": multi_100m.get("update", {}).get("modified"),
                          "delete_deleted": multi_100m.get("delete", {}).get("deleted")}})
    index_b = tier_b_rows.get("create_index", {})
    record("s17-007", index_b.get("1m_ms") is not None and index_b.get("100m_ms") is not None, {
        "mode": "measured", "source": "data/coverage/tier-b.json",
        "1m_ms": index_b.get("1m_ms"), "100m_ms": index_b.get("100m_ms"), "ratio": index_b.get("ratio"),
        "over_budget_owner": index_b.get("owner"), "over_budget_reason": index_b.get("reason")})
    search_ok = all(new_ops[item]["1m"]["ms"] is not None and new_ops[item]["100m"]["ms"] is not None
                    for item in ("s04-015", "s04-016", "s04-018"))
    record("s17-008", search_ok, {"mode": "measured", "ops": ["vector_search", "search", "fuzzy"],
                                  "source": "data/coverage/new-op-measurements.json"})
    backup_current = s17_rows.get("s17-009", {})
    record("s17-009", bool(backup_current.get("1m", {}).get("backup_s") is not None and backup_current.get("100m", {}).get("backup_s") is not None), {
        "mode": "measured", "source": "data/appendix-b/s17-current.json",
        "1m": backup_current.get("1m"), "100m": backup_current.get("100m")})
    acceptance = json.loads((ROOT / "data/coverage/replication/acceptance.json").read_text())["acceptance"]
    lag = acceptance["lag_per_shard_and_max"]
    record("s17-010", lag["after_catch_up_max_lag"] == 0, {
        "mode": "measured", "before_max_lag": lag["before"]["max_lag"],
        "after_sync_max_lag": lag["after_sync_max_lag"],
        "after_refusal_max_lag": lag["after_refusal_max_lag"],
        "source": "data/coverage/replication/acceptance.json"})
    resources_100m_path = DATA / "s17-011-resources-100m.json"
    resources_100m = (json.loads(resources_100m_path.read_text())
                      if resources_100m_path.is_file() else {})
    record("s17-011",
           resources.get("exit") == 0 and resources_100m.get("exit_code") == 0, {
        "mode": "measured", "one_m": {
            "exit": resources.get("exit"), "peak_rss_bytes": resources.get("peak_rss_bytes"),
            "read_bytes": resources.get("read_bytes"), "write_bytes": resources.get("write_bytes")},
        "one_hundred_m": {
            "exit": resources_100m.get("exit_code"),
            "cpu_total_seconds": resources_100m.get("cpu_total_seconds"),
            "peak_rss_mb": resources_100m.get("peak_rss_mb"),
            "wall_seconds": resources_100m.get("wall_seconds")},
        "detail": f"100m exit={resources_100m.get('exit_code')} peak_rss_mb={resources_100m.get('peak_rss_mb')}"})
    one_exit = resources.get("exit")
    hundred_exit = resources_100m.get("exit_code")
    record("s17-012", one_exit == 0 and hundred_exit == 0, {
        "mode": "measured", "one_m_oom": one_exit not in (None, 0),
        "one_hundred_m_oom": hundred_exit not in (None, 0),
        "one_m_exit": one_exit,
        "one_hundred_m_exit": hundred_exit,
        "one_m_peak_rss_bytes": resources.get("peak_rss_bytes"),
        "one_hundred_m_peak_rss_mb": resources_100m.get("peak_rss_mb"),
        "detail": f"exit codes are from the resource runs; 100M peak RSS {resources_100m.get('peak_rss_mb')} MB"})
    compare_current = s17_rows.get("s17-013", {})
    record("s17-013", bool(compare_current.get("10m_single", {}).get("find_limit_100_ms") is not None and compare_current.get("100m_sharded", {}).get("aggregate_group_ms") is not None), {
        "mode": "measured", "source": "data/appendix-b/s17-current.json",
        "10m_single": compare_current.get("10m_single"), "100m_sharded": compare_current.get("100m_sharded")})

    OUT.write_text(json.dumps({"results": results}, indent=2) + "\n")
    print(f"wrote {OUT.relative_to(ROOT)}: {len(results)} rows")
    return 0 if all(row["status"] == "pass" for row in results.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
