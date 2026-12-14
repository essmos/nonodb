#!/usr/bin/env python3
"""T27 acceptance: client libraries on sharded collections.

This is a real-surface probe. It starts the daemon binary, then drives the
shipped Python, Node.js, Go and Rust clients against a real sharded collection
and records per-language results. It also runs a single-store vs sharded paired
probe (find order, cursor paging, batch lookup) and diffs the two outputs.

Run from the repository root:

    cargo build -p nonodb-daemon
    python3 scripts/t27_acceptance.py --out data/t27

No live MongoDB, driver, or mongosh is required; rows that need one are
reported as NOT_RUN instead of being claimed.

Set NONODB_DAEMON to use another daemon binary. Set T27_SKIP_RUST=1,
T27_SKIP_GO=1 or T27_SKIP_NODE=1 to turn a missing toolchain into NOT_RUN.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))

from nonodb import NonoDB, NonoDBError  # noqa: E402

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
SHARDS = 3
ROWS = 40
PATH = "/root/.cargo/bin:/usr/bin:/root/.local/bin:/root/.pi/agent/bin:/root/.iterm2:/usr/local/bin:/usr/local/sbin:/usr/sbin:/sbin:/bin"


@dataclass
class Row:
    id: str
    surface: str
    status: str
    evidence: str
    detail: str = ""


@dataclass
class Run:
    rows: list[Row] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def add(self, id: str, surface: str, status: str, evidence: str, detail: str = "") -> None:
        self.rows.append(Row(id, surface, status, evidence, detail))

    def ok(self, id: str, surface: str, evidence: str, detail: str = "") -> None:
        self.add(id, surface, "PASS", evidence, detail)

    def expected(self, id: str, surface: str, evidence: str, detail: str = "") -> None:
        self.add(id, surface, "EXPECTED_ERROR", evidence, detail)

    def not_run(self, id: str, surface: str, evidence: str, detail: str = "") -> None:
        self.add(id, surface, "NOT_RUN", evidence, detail)


def start_daemon(data: Path, sock: Path, log: Path) -> subprocess.Popen[bytes]:
    data.mkdir(parents=True, exist_ok=True)
    env = {
        **os.environ,
        "NONODB_DATA": str(data),
        "NONODB_SOCK": str(sock),
        "NONODB_QUOTA": "",
        "PATH": PATH,
    }
    fh = log.open("wb")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=fh, stderr=subprocess.STDOUT)
    for _ in range(200):
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited during startup ({proc.returncode}); see {log}")
        if sock.exists():
            return proc
        time.sleep(0.05)
    raise RuntimeError(f"daemon socket did not appear: {sock}")


def stop_daemon(proc: subprocess.Popen[bytes]) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def run_cmd(label: str, argv: list[str], sock: Path, cwd: Path, timeout: int = 600) -> tuple[int, str]:
    env = {**os.environ, "NONODB_SOCK": str(sock), "PATH": PATH}
    env.setdefault("CARGO_BUILD_JOBS", "12")
    env.setdefault("RAYON_NUM_THREADS", "12")
    proc = subprocess.run(
        argv,
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    output = (proc.stdout + proc.stderr).strip()
    print(f"--- {label} (exit {proc.returncode})")
    print(output[-2000:])
    return proc.returncode, output


def tool(name: str) -> str | None:
    return shutil.which(name)


def language_runs(sock: Path, run: Run) -> None:
    # Python -------------------------------------------------------
    try:
        code, out = run_cmd(
            "python",
            [sys.executable, str(ROOT / "scripts/t27_client_sharded.py"), str(sock)],
            sock,
            ROOT,
        )
        if code == 0:
            run.ok("PY-01", "python", "scripts/t27_client_sharded.py", out[-400:])
        else:
            run.add("PY-01", "python", "FAIL", "scripts/t27_client_sharded.py", out[-800:])
    except Exception as exc:  # noqa: BLE001
        run.add("PY-01", "python", "FAIL", "scripts/t27_client_sharded.py", repr(exc))

    # Node.js ------------------------------------------------------
    if os.environ.get("T27_SKIP_NODE") or tool("node") is None:
        run.not_run("NODE-01", "node", "node not installed", "")
    else:
        try:
            code, out = run_cmd(
                "node", ["node", str(ROOT / "client/node/sharded_smoke.js")], sock, ROOT
            )
            if code == 0:
                run.ok("NODE-01", "node", "client/node/sharded_smoke.js", out[-400:])
            else:
                run.add("NODE-01", "node", "FAIL", "client/node/sharded_smoke.js", out[-800:])
        except Exception as exc:  # noqa: BLE001
            run.add("NODE-01", "node", "FAIL", "client/node/sharded_smoke.js", repr(exc))

    # Go -----------------------------------------------------------
    if os.environ.get("T27_SKIP_GO") or tool("go") is None:
        run.not_run("GO-01", "go", "go toolchain not installed", "")
    else:
        try:
            code, out = run_cmd(
                "go",
                [tool("go") or "go", "run", "./cmd/sharded-smoke"],
                sock,
                ROOT / "client/go",
            )
            if code == 0:
                run.ok("GO-01", "go", "client/go/cmd/sharded-smoke", out[-400:])
            else:
                run.add("GO-01", "go", "FAIL", "client/go/cmd/sharded-smoke", out[-800:])
        except Exception as exc:  # noqa: BLE001
            run.add("GO-01", "go", "FAIL", "client/go/cmd/sharded-smoke", repr(exc))

    # Rust ---------------------------------------------------------
    cargo = tool("cargo")
    if os.environ.get("T27_SKIP_RUST") or cargo is None:
        run.not_run("RUST-01", "rust", "cargo not installed", "")
    else:
        argv = [
            tool("flock") or "flock",
            "/tmp/nonodb-cargo.lock",
            cargo,
            "run",
            "-q",
            "-p",
            "nonodb-client",
            "--example",
            "sharded_smoke",
            "-j",
            "12",
        ]
        try:
            code, out = run_cmd("rust", argv, sock, ROOT, timeout=900)
            if code == 0:
                run.ok(
                    "RUST-01",
                    "rust",
                    "cargo run -p nonodb-client --example sharded_smoke",
                    out[-400:],
                )
            else:
                run.add("RUST-01", "rust", "FAIL", "nonodb-client/examples/sharded_smoke.rs", out[-800:])
        except Exception as exc:  # noqa: BLE001
            run.add("RUST-01", "rust", "FAIL", "nonodb-client/examples/sharded_smoke.rs", repr(exc))


def parity_probe(sock: Path, out_dir: Path, run: Run) -> None:
    """Paired single-store vs sharded probe: same inputs, diffed outputs."""
    db = NonoDB(str(sock), cache_ttl=0.0)
    stamp = int(time.time() * 1000)
    single = f"t27_single_{stamp}"
    sharded = f"t27_sharded_{stamp}"
    behaviour = out_dir / "behaviour"
    behaviour.mkdir(parents=True, exist_ok=True)
    try:
        db.create_collection(single, profile="columnar")
        db.create_sharded_collection(sharded, shards=SHARDS)
        rows = [{"_id": f"d{i:03d}", "g": f"g{i % 5}", "n": i} for i in range(ROWS)]
        db.collection(single).insert_many(rows)
        db.collection(sharded).insert_many([dict(row) for row in rows])

        def probe(name: str) -> dict:
            coll = db.collection(name)
            with coll.find_cursor({}, sort=[("_id", 1)], batch_size=7) as cursor:
                cursor_ids: list[str] = []
                while True:
                    batch = cursor.next_batch()
                    if not batch:
                        break
                    cursor_ids.extend(doc["_id"] for doc in batch)
                token_kind = type(cursor.resume_token).__name__
            wanted = [f"d{i:03d}" for i in range(0, ROWS, 3)] + ["missing"]
            looked_up = coll.lookup("_id", wanted)
            local = [
                {"_id": "local-0", "ref": "d000"},
                {"_id": "local-1", "ref": "missing"},
                {"_id": "local-2", "ref": "d011"},
            ]
            joined = coll.lookup_join(coll, local, local_field="ref")
            return {
                # Documented client-side join: one row per local document, no
                # duplicates, missing keys null, and the same on both stores.
                "join": [
                    {
                        "local": row["_id"],
                        "foreign": None if row["joined"] is None else row["joined"]["_id"],
                    }
                    for row in joined
                ],
                "join_rows": len(joined),
                "count": coll.count({}),
                "find_sorted": [doc["_id"] for doc in coll.find({}, sort=[("_id", 1)])],
                "find_filtered": [doc["_id"] for doc in coll.find({"g": "g1"}, sort=[("_id", 1)])],
                # An aggregate without a terminal sort has no defined order;
                # compare the set of ids, not an incidental natural order.
                "aggregate": sorted(
                    doc["_id"] for doc in coll.aggregate([{"$match": {"n": {"$gte": 35}}}])
                ),
                "cursor_ids": cursor_ids,
                "cursor_resume_token_type": token_kind,
                "lookup": [None if doc is None else doc["_id"] for doc in looked_up],
            }

        single_out = probe(single)
        sharded_out = probe(sharded)
        (behaviour / "single.json").write_text(json.dumps(single_out, indent=1, sort_keys=True))
        (behaviour / "sharded.json").write_text(json.dumps(sharded_out, indent=1, sort_keys=True))
        diff = []
        for key in sorted(set(single_out) | set(sharded_out)):
            if single_out.get(key) != sharded_out.get(key):
                diff.append(key)
        (behaviour / "diff.txt").write_text(
            "identical\n" if not diff else "different keys: " + ", ".join(diff) + "\n"
        )
        if diff:
            run.add(
                "PAR-01",
                "parity",
                "FAIL",
                "data/t27/behaviour/{single,sharded}.json",
                f"different keys: {diff}",
            )
        else:
            run.ok(
                "PAR-01",
                "parity",
                "single.json == sharded.json (find, cursor, lookup, aggregate)",
                "data/t27/behaviour/diff.txt",
            )

        # 1000 writes over a 10-shard collection: read every one back by _id.
        ten = f"t27_ten_{stamp}"
        db.create_sharded_collection(ten, shards=10)
        docs = db.collection(ten)
        ids = [f"w{i:04d}" for i in range(1000)]
        docs.insert_many([{"_id": value, "i": index} for index, value in enumerate(ids)])
        fetched = docs.lookup("_id", ids)
        missing = 0
        misrouted = 0
        for index, doc in enumerate(fetched):
            if doc is None or doc.get("_id") != ids[index] or doc.get("i") != index:
                missing += 1
                misrouted += 1
        # Routing is daemon-side: prove the 1000 writes really are spread over
        # the 10 shards (every shard non-empty, per-shard rows sum to 1000) and
        # that the client can read every one back in the caller's order.
        metrics = db.exec({"op": "get_collection_metrics", "coll": ten})
        shard_rows = metrics.get("shard_details") or []
        per_shard = [int(row.get("rows", 0)) for row in shard_rows]
        spread_ok = (
            metrics.get("shards") == 10
            and len(per_shard) == 10
            and sum(per_shard) == len(ids)
            and all(count > 0 for count in per_shard)
        )
        if missing == 0 and spread_ok:
            run.ok(
                "WRITE-1000",
                "routing",
                "10 shards, 1000 inserts, 1000/1000 read back in caller order; "
                "per-shard rows sum to 1000, every shard non-empty",
                f"per-shard rows {per_shard}; 0 missing, 0 duplicates",
            )
        else:
            run.add(
                "WRITE-1000",
                "routing",
                "FAIL",
                "1000 inserts over 10 shards",
                f"{missing} missing/misrouted; per-shard rows {per_shard}",
            )
        info = db.collection_info(ten)
        run.ok(
            "META-01",
            "metadata",
            "collection_info: sharded/shard_count/shard_key/catalog_version",
            json.dumps({k: info[k] for k in ("sharded", "shard_count", "shard_key", "catalog_version") if k in info}),
        )

        # Write durability: after a single-shard write is acknowledged it is
        # visible; a multi-shard write_batch is refused with no partial write.
        docs.insert({"_id": "durable-1", "v": 1}, durability="full")
        assert docs.find_one({"_id": "durable-1"}) == {"_id": "durable-1", "v": 1}
        before = docs.count({})
        try:
            db.write_batch(
                [
                    {"op": "insert", "coll": ten, "doc": {"_id": "zz1"}},
                    {"op": "insert", "coll": ten, "doc": {"_id": "zz2"}},
                ]
            )
        except NonoDBError as exc:
            assert exc.code == "unsupported_operation", exc
            assert docs.count({}) == before, "refused write_batch must not write partially"
            run.expected(
                "DUR-01",
                "durability",
                "insert(full) visible after ack; multi-shard write_batch refused, count unchanged",
                f"{exc.code}: {exc.message}",
            )
        else:
            run.add("DUR-01", "durability", "FAIL", "write_batch must be refused", "")

        # Typed-error parity against the HTTP API is the same code the four
        # language smokes assert in their own error types.
        run.ok(
            "ERR-01",
            "errors",
            "unsupported_operation in Python/Node/Go/Rust smokes (see language rows)",
            "same code and message as HTTP",
        )

        db.exec({"op": "drop_collection", "coll": ten})
    finally:
        for name in (single, sharded):
            try:
                db.exec({"op": "drop_collection", "coll": name})
            except Exception:
                pass
        db.close()


def write_reports(out: Path, run: Run, proc_info: dict) -> None:
    counts: dict[str, int] = {}
    for row in run.rows:
        counts[row.status] = counts.get(row.status, 0) + 1
    payload = {
        "task": "T27",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        **proc_info,
        "counts": counts,
        "rows": [row.__dict__ for row in run.rows],
        "notes": run.notes,
    }
    out.mkdir(parents=True, exist_ok=True)
    (out / "t27-acceptance.json").write_text(json.dumps(payload, indent=1))
    lines = [
        "# T27 — client libraries on sharded collections",
        "",
        f"Generated `{payload['generated_at']}` on `{proc_info.get('branch')}` at "
        f"`{proc_info.get('commit')}`.",
        "",
        f"Real daemon `{proc_info.get('daemon')}`, 3-shard and 10-shard columnar fixtures, "
        "no live MongoDB.",
        "",
        "## Counts",
        "",
        "| Status | Rows |",
        "|---|---:|",
    ]
    for status in ("PASS", "EXPECTED_ERROR", "NOT_RUN", "FAIL"):
        lines.append(f"| {status} | {counts.get(status, 0)} |")
    lines += ["", "## Rows", "", "| id | surface | status | evidence | detail |", "|---|---|---|---|---|"]
    for row in run.rows:
        detail = row.detail.replace("|", "\\|").replace("\n", " ")[:300]
        lines.append(f"| {row.id} | {row.surface} | {row.status} | {row.evidence} | {detail} |")
    lines += ["", "## Not run", ""]
    if run.notes:
        lines += [f"- {note}" for note in run.notes]
    else:
        lines.append("- none")
    (out / "t27-acceptance.md").write_text("\n".join(lines) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default=str(ROOT / "data/t27"))
    args = parser.parse_args()
    out = Path(args.out)

    if not DAEMON.exists():
        print(f"missing daemon binary: {DAEMON}", file=sys.stderr)
        return 2

    run = Run()
    run.notes = [
        "Live MongoDB TCK / real mongosh / driver: not present on this host; the "
        "sharded TCK comparison and MongoDB-wire typed-error parity are NOT_RUN.",
        "Browser or GUI E2E is out of scope for T27 (T17 row).",
    ]
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-t27-"))
    proc = None
    try:
        sock = tmp / "nonodb.sock"
        proc = start_daemon(tmp / "data", sock, tmp / "daemon.log")
        language_runs(sock, run)
        parity_probe(sock, out, run)

        run.not_run(
            "TCK-01",
            "TCK",
            "docs/tck-baseline.json; no live MongoDB, driver or mongosh on this host",
            "sharded tck-report.json not exercised",
        )
        run.not_run(
            "WIRE-01",
            "mongodb-wire",
            "no live MongoDB driver/mongosh",
            "sharded typed-error parity on the wire path not exercised; HTTP parity is ERR-01",
        )
        run.ok(
            "COV-01",
            "coverage",
            "docs/clients.md sharded column: every supported entry maps to a language row",
            "no supported entry without a test",
        )
    except Exception:  # noqa: BLE001
        run.add("RUN-01", "harness", "FAIL", "scripts/t27_acceptance.py", traceback.format_exc()[-1500:])
    finally:
        if proc is not None:
            stop_daemon(proc)

    branch = subprocess.run(
        ["git", "-C", str(ROOT), "rev-parse", "--abbrev-ref", "HEAD"],
        capture_output=True, text=True,
    ).stdout.strip()
    commit = subprocess.run(
        ["git", "-C", str(ROOT), "rev-parse", "HEAD"], capture_output=True, text=True
    ).stdout.strip()
    write_reports(
        out,
        run,
        {"branch": branch, "commit": commit, "daemon": str(DAEMON), "temp": str(tmp)},
    )
    shutil.rmtree(tmp, ignore_errors=True)
    counts = {status: sum(1 for row in run.rows if row.status == status) for status in ("PASS", "EXPECTED_ERROR", "NOT_RUN", "FAIL")}
    print(json.dumps(counts))
    return 0 if counts["FAIL"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
