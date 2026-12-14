#!/usr/bin/env python3
"""Run the live single-store harness and assert it still matches the frozen oracle.

This never rewrites data/golden/appendix-b-single.json. It re-executes the
Appendix-B harness against the release daemon, then compares every golden-pass
row with the expected single-store evidence digest and (for parity cases) the
expected single-result digest. The harness itself asserts single == sharded for
every parity case before recording the result.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GOLDEN = ROOT / "data" / "golden" / "appendix-b-single.json"
LIVE = ROOT / "data" / "coverage" / "golden-live.json"
DAEMON = ROOT / "target" / "release" / "nonodb-daemon"


def stable(value: object) -> object:
    if isinstance(value, list):
        return [stable(item) for item in value]
    if isinstance(value, dict):
        return {key: stable(item) for key, item in value.items() if key != "sharded_sha256" and not key.endswith("_bytes")}
    if isinstance(value, str):
        import re

        return re.sub(r"mut-[A-Za-z0-9_.:-]+", "mut-<run>", value)
    return value


def canon(value: object) -> str:
    return hashlib.sha256(json.dumps(stable(value), sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def contains(expected: object, actual: object) -> bool:
    """True when every field captured in the original evidence is unchanged.

    Later instrumentation may add result digests; it must not remove or alter
    a field that the frozen baseline actually observed.
    """
    if isinstance(expected, dict):
        return isinstance(actual, dict) and all(
            key in actual and contains(value, actual[key])
            for key, value in expected.items()
            if not key.endswith("_bytes") and not key.endswith("_sha256")
        )
    if isinstance(expected, list):
        return isinstance(actual, list) and len(expected) == len(actual) and all(
            contains(a, b) for a, b in zip(expected, actual)
        )
    return stable(expected) == stable(actual)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, default=LIVE)
    args = ap.parse_args()
    golden = json.loads(GOLDEN.read_text())
    snapshot_path = ROOT / golden["verdict_snapshot"]
    snapshot = json.loads(snapshot_path.read_text())
    expected = {row["id"]: row["single_verdict"] for row in snapshot["rows_detail"]}
    actual = {row["id"]: row["single_verdict"] for row in golden["rows_detail"]}
    if expected != actual:
        raise SystemExit("frozen verdicts differ from the original 90736c7 snapshot")
    if not DAEMON.is_file():
        raise SystemExit(f"missing release daemon {DAEMON}")
    daemon_sha = hashlib.sha256(DAEMON.read_bytes()).hexdigest()
    if daemon_sha != golden["oracle_probe_daemon_sha256"]:
        raise SystemExit(
            f"release daemon changed: {daemon_sha} != {golden['oracle_probe_daemon_sha256']}"
        )
    proc = subprocess.run(
        [
            "python3",
            "scripts/appendix_b_harness.py",
            "--rows",
            "500",
            "--out",
            str(args.out),
        ],
        cwd=ROOT,
        env={**__import__("os").environ, "NONODB_DAEMON": str(DAEMON)},
        capture_output=True,
        text=True,
    )
    if proc.returncode not in (0, 1):
        raise SystemExit(proc.stdout + proc.stderr)
    live = json.loads(args.out.read_text())
    drift = []
    for row in golden["rows_detail"]:
        if row["single_verdict"] != "pass":
            continue
        result = live["results"].get(row["id"], {})
        if result.get("status") != "pass":
            drift.append({"id": row["id"], "what": "live status", "got": result.get("status")})
            continue
        evidence = result.get("evidence") or {}
        if row.get("expected_evidence") is not None:
            if not contains(row["expected_evidence"], evidence):
                drift.append({"id": row["id"], "what": "baseline evidence fields"})
        elif canon(evidence) != row["expected_evidence_sha256"]:
            drift.append({"id": row["id"], "what": "evidence digest"})
        if row.get("expected_single_sha256") and evidence.get("single_sha256") != row["expected_single_sha256"]:
            drift.append({"id": row["id"], "what": "single result digest"})
    payload = {
        "artifact": str(args.out.resolve().relative_to(ROOT)),
        "golden": str(GOLDEN.relative_to(ROOT)),
        "golden_sha256": hashlib.sha256(GOLDEN.read_bytes()).hexdigest(),
        "verdict_snapshot": golden["verdict_snapshot"],
        "verdict_snapshot_sha256": golden["verdict_snapshot_sha256"],
        "verdicts_unchanged": True,
        "live_capture_sha256": hashlib.sha256(args.out.read_bytes()).hexdigest(),
        "harness_exit_code": proc.returncode,
        "golden_pass_rows": sum(1 for row in golden["rows_detail"] if row["single_verdict"] == "pass"),
        "checked_rows": sum(
            1
            for row in golden["rows_detail"]
            if row["single_verdict"] == "pass" and row.get("expected_evidence_sha256")
        ),
        "parity_rows_with_single_digest": sum(
            1 for row in golden["rows_detail"] if row.get("expected_single_sha256")
        ),
        "daemon_sha256": daemon_sha,
        "drift": drift,
        "verdict": "pass" if not drift else "fail",
    }
    args.out.with_suffix(".verify.json").write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps(payload, indent=2))
    return 0 if not drift else 1


if __name__ == "__main__":
    raise SystemExit(main())
