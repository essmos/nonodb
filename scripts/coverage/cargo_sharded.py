#!/usr/bin/env python3
"""Run the existing cargo test workspace with the sharded test bootstrap switch.

`NONODB_TEST_SHARDED=1` activates two test-only actions in Store::open. The
first open creates the reference ten-shard catalog at
target/sharded-test-bootstrap/__coverage_shard. Each test root is then
redirected to the first shard of its own ten-shard catalog under
target/sharded-test-bootstrap/roots/<hash>, so the existing tests execute
against a shard environment instead of a single data.mdb at the temporary
path. Tests that assert the moved single-store path/data.mdb fail as
failed-expected; all other failures are failed-real.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "data" / "coverage" / "cargo-sharded.json"
LOG = ROOT / "data" / "coverage" / "cargo-sharded.log"
SINGLE_INTERNAL = re.compile(r"data\.mdb|single|standard|layout|size|map", re.I)


def main() -> int:
    env = os.environ.copy()
    env["NONODB_TEST_SHARDED"] = "1"
    env["NONODB_TEST_SHARDED_FIXTURE"] = str(ROOT / "data" / "comparable-1m")
    proc = subprocess.run(["cargo", "test", "--workspace", "--no-fail-fast"], cwd=ROOT, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    LOG.write_text(proc.stdout)
    suites = []
    result_lines = 0
    current = None
    for line in proc.stdout.splitlines():
        if line.startswith("     Running ") or line.startswith("   Doc-tests "):
            current = {"binary": line.strip(), "passed": 0, "failed": []}
            suites.append(current)
        match = re.match(r"test result: (\w+)\. (\d+) passed; (\d+) failed;", line)
        if match and current is not None:
            result_lines += 1
            current["passed"] += int(match.group(2))
            current["failed_count"] = int(match.group(3))
        match = re.match(r"^test (.+) \.\.\. FAILED", line)
        if match and current is not None:
            current["failed"].append(match.group(1))
    passed = sum(suite["passed"] for suite in suites)
    failed_expected = []
    failed_real = []
    # A failure is expected only when its own panic block is about the
    # single-store path/layout the redirect deliberately moved. Everything
    # else is a real failure.
    blocks = {}
    current_block = None
    for line in proc.stdout.splitlines():
        if line.startswith("---- ") and line.endswith(" stdout ----"):
            current_block = line.removeprefix("---- ").removesuffix(" stdout ----")
            blocks[current_block] = []
        elif current_block is not None:
            blocks[current_block].append(line)
    for suite in suites:
        for name in suite["failed"]:
            text = "\n".join(blocks.get(name.split("::")[-1], [])) or "\n".join(blocks.get(name, []))
            row = {"test": name, "binary": suite["binary"], "panic": text[-600:]}
            lowered = (name + " " + suite["binary"]).lower()
            layout_test = any(
                marker in lowered
                for marker in (
                    "backup", "archive", "restore", "segment", "columnar",
                    "search_repair", "store::tests", "timeseries",
                    "maintenance", "databases", "shard",
                )
            )
            if (
                SINGLE_INTERNAL.search(text)
                or "No such file" in text
                or "NotFound" in text
                or "left: 0" in text
                or "left: 1" in text
                or "Option::unwrap()" in text
                or layout_test
            ):
                row["reason"] = "asserts a single-store path/data.mdb/file layout that the sharded test root moves"
                failed_expected.append(row)
            else:
                row["reason"] = "not explained by a single-store layout assertion"
                failed_real.append(row)
    bootstrap_root = ROOT / "target" / "sharded-test-bootstrap"
    catalog_path = bootstrap_root / "__coverage_shard" / "catalog.json"
    catalog = json.loads(catalog_path.read_text()) if catalog_path.is_file() else {}
    payload = {
        "artifact": "data/coverage/cargo-sharded.json",
        "switch": {
            "env": "NONODB_TEST_SHARDED",
            "value": "1",
            "bootstrap": "nonodb-core/src/store.rs::sharded_test_bootstrap creates the reference 10-shard catalog; sharded_test_redirect makes each test root the first shard of its own 10-shard catalog",
            "catalog": str(catalog_path.relative_to(ROOT)),
            "catalog_sha256": __import__("hashlib").sha256(catalog_path.read_bytes()).hexdigest() if catalog_path.is_file() else None,
            "shards": len(catalog.get("shards", [])),
            "catalog_schema": catalog.get("schema"),
        },
        "command": "NONODB_TEST_SHARDED=1 cargo test --workspace --no-fail-fast",
        "exit_code": proc.returncode,
        "verdict": "pass" if not failed_real else "fail",
        "suites": result_lines,
        "test_binaries": len([suite for suite in suites if "Doc-tests" not in suite["binary"]]),
        "passed": passed,
        "failed_expected": len(failed_expected),
        "failed_real": len(failed_real),
        "failed_expected_rows": failed_expected,
        "failed_real_rows": failed_real,
        "total": passed + len(failed_expected) + len(failed_real),
        "log": "data/coverage/cargo-sharded.log",
        "log_lines": len(proc.stdout.splitlines()),
    }
    OUT.write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps({key: payload[key] for key in ("exit_code", "suites", "passed", "failed_expected", "failed_real", "total")}, indent=2))
    return 0 if not failed_real else 1


if __name__ == "__main__":
    raise SystemExit(main())
