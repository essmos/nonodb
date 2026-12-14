#!/usr/bin/env python3
"""T17 acceptance: the sharded surface of the CLI, GUI, clients, limits and
monitoring.

This is a *real-surface* probe: it starts the daemon binary, builds a small
3-shard columnar collection (plus one single collection for parity rows), then
drives the shipped CLI, the Python and Node clients, the raw HTTP surface and
the generated GUI parser tests. It writes JSON + Markdown evidence.

It deliberately does **not** claim browser E2E, the MongoDB TCK, a driver, or
real ``mongosh``; those need a browser harness or a live MongoDB and are
reported as ``NOT_RUN``/``DEFERRED``.

Run from the repository root:

    cargo build -p nonodb-daemon -p nonodb-cli
    python3 scripts/t17_acceptance.py --out data/t17

Set ``NONODB_DAEMON`` / ``NONODB_CLI`` to use other binaries, and
``GUI_TESTS=0`` to skip the Node GUI suite.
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

import httpx  # noqa: E402

from nonodb import NonoDB, NonoDBError  # noqa: E402

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
CLI = Path(os.environ.get("NONODB_CLI", ROOT / "target/debug/nonodb-cli"))
DOCS = "docs"
SINGLE = "single"
SHARDS = 3
ROWS = 40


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

    def deferred(self, id: str, surface: str, evidence: str, detail: str = "") -> None:
        self.add(id, surface, "DEFERRED", evidence, detail)


def start_daemon(data: Path, sock: Path, log: Path, extra_env: dict[str, str] | None = None):
    env = dict(os.environ)
    env.update(
        {
            "NONODB_DATA": str(data),
            "NONODB_SOCK": str(sock),
            "NONODB_LOG": "warn",
            "NONODB_CACHE_TTL": "0",
        }
    )
    if extra_env:
        env.update(extra_env)
    fh = log.open("wb")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=fh, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if sock.exists():
            return proc
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited during startup ({proc.returncode}); see {log}")
        time.sleep(0.05)
    raise RuntimeError(f"daemon socket did not appear: {sock}")


def stop_daemon(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=20)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=20)


class Http:
    """Raw HTTP over the daemon's Unix socket, so the exact status survives."""

    def __init__(self, sock: Path):
        self.client = httpx.Client(
            transport=httpx.HTTPTransport(uds=str(sock)),
            base_url="http://localhost",
            timeout=60,
        )

    def get(self, path: str) -> httpx.Response:
        return self.client.get(path)

    def post(self, path: str, payload, headers: dict[str, str] | None = None) -> httpx.Response:
        if isinstance(payload, (dict, list)):
            return self.client.post(path, json=payload, headers=headers)
        return self.client.post(path, content=payload, headers=headers)

    def close(self) -> None:
        self.client.close()


def exec_status(http: Http, payload: dict) -> tuple[int, dict]:
    resp = http.post("/v1/exec", payload)
    try:
        body = resp.json()
    except Exception:
        body = {"raw": resp.text[:400]}
    return resp.status_code, body


def code_of(body: dict) -> str:
    return str((body.get("error") or {}).get("code", ""))


def cli(args: list[str], env_extra: dict[str, str] | None = None, timeout: float = 240):
    env = dict(os.environ)
    env.pop("NONODB_URL", None)
    if env_extra:
        env.update(env_extra)
    proc = subprocess.run(
        [str(CLI), *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    return proc.returncode, proc.stdout, proc.stderr


def build_fixture(data: Path, run: Run) -> None:
    """Create a single collection and a 3-shard collection with known rows."""
    data.mkdir(parents=True, exist_ok=True)
    sock = data.parent / "fixture.sock"
    log = data.parent / "fixture-daemon.log"
    proc = start_daemon(data, sock, log)
    db = NonoDB(str(sock), cache_ttl=0.0)
    try:
        db.exec({"op": "create_collection", "coll": SINGLE})
        db.exec(
            {
                "op": "create_collection",
                "coll": DOCS,
                "profile": "columnar",
                "columnar": {
                    "bucket_max_docs": 64,
                    "bucket_max_bytes": 65536,
                    "compression": "max",
                },
                "sharded": {"shards": SHARDS, "shard_key": "hash"},
            }
        )
        for name in (SINGLE, DOCS):
            docs = db.collection(name)
            for i in range(ROWS):
                docs.insert({"_id": f"d{i:02d}", "g": f"g{i % 3}", "n": i, "txt": f"word{i % 5}"})
            db.exec({"op": "create_text_index", "coll": name, "field": "txt"})
            db.exec({"op": "set_collection_ttl", "coll": name, "ttl_seconds": 86400})
            db.exec({"op": "set_collection_history", "coll": name, "max_versions": 2})
        info = db.exec({"op": "list_collections"})
        entry = next(item for item in info["collection_info"] if item["name"] == DOCS)
        assert entry["sharded"] is True and entry["shard_count"] == SHARDS, entry
        run.ok(
            "FIX-01",
            "fixture",
            f"{DOCS}: 3 shards, {ROWS} rows; {SINGLE}: {ROWS} rows",
            "built through the daemon API, not a second sharding implementation",
        )
    finally:
        db.close()
        stop_daemon(proc)


def online_checks(data: Path, sock: Path, run: Run, daemon_log: Path) -> None:
    proc = start_daemon(data, sock, daemon_log)
    http = Http(sock)
    db = NonoDB(str(sock), cache_ttl=0.0)
    env = {"NONODB_SOCK": str(sock)}
    try:
        # ---------------- CLI online commands ----------------
        rcs = {}
        for cid, args in [
            ("CLI-01", ["ping"]),
            ("CLI-02", ["capabilities"]),
            ("CLI-03", ["collections"]),
            ("CLI-04", ["count", DOCS]),
            ("CLI-05", ["find", DOCS, "{}", "--limit", "5"]),
            (
                "CLI-06",
                ["exec", json.dumps({"op": "list_text_indexes", "coll": DOCS})],
            ),
            ("CLI-07", ["map"]),
            ("CLI-08", ["quota"]),
            ("CLI-09", ["search-all", DOCS, "--query", "word1", "--limit", "3"]),
            (
                "CLI-10",
                ["exec", json.dumps({"op": "aggregate", "coll": DOCS, "pipeline": [{"$match": {"n": {"$gte": 38}}}]})],
            ),
        ]:
            rc, out, err = cli(args, env)
            rcs[cid] = (rc, out, err)
            if rc != 0:
                run.add(cid, "CLI", "FAIL", f"nonodb-cli {' '.join(args)}", err[:500])
            else:
                run.ok(cid, "CLI", f"nonodb-cli {' '.join(args)}", (out.strip() or err.strip())[:220])

        # Specific assertions on CLI output rather than just exit code.
        def check_cli(cid: str, needle: str, surface: str = "CLI") -> None:
            rc, out, err = rcs.get(cid, (1, "", "command missing"))
            if rc == 0 and needle.lower() in (out + err).lower():
                return
            for row in run.rows:
                if row.id == cid and row.status == "PASS":
                    row.status = "FAIL"
                    row.detail = f"expected {needle!r} in output: {(out + err)[:300]}"

        check_cli("CLI-03", DOCS)
        check_cli("CLI-04", str(ROWS))
        check_cli("CLI-05", '"txt"')
        check_cli("CLI-06", "txt")
        check_cli("CLI-09", "word1")
        check_cli("CLI-10", "d38")
        rc, out, err = rcs.get("CLI-11", (1, "", "command missing"))
        if rc != 0 or "sharded columnar, 3 shards" not in out or "40 docs" not in out:
            for row in run.rows:
                if row.id == "CLI-11" and row.status == "PASS":
                    row.status = "FAIL"
                    row.detail = f"inspect must sum shard rows: {(out + err)[:300]}"

        # ---------------- limits parity ----------------
        big = "x" * (1024 * 1024 + 30)
        single_status, single_body = exec_status(
            http, {"op": "insert", "coll": SINGLE, "doc": {"_id": "big", "b": big}}
        )
        shard_status, shard_body = exec_status(
            http, {"op": "insert", "coll": DOCS, "doc": {"_id": "big", "b": big}}
        )
        if (
            single_status == shard_status
            and code_of(single_body) == code_of(shard_body) == "document_too_large"
        ):
            run.ok(
                "LIM-01",
                "limits",
                f"doc size: single {single_status}/{code_of(single_body)} == sharded {shard_status}/{code_of(shard_body)}",
            )
        else:
            run.add(
                "LIM-01",
                "limits",
                "FAIL",
                f"single {single_status}/{code_of(single_body)} vs sharded {shard_status}/{code_of(shard_body)}",
            )

        values = [f"v{i}" for i in range(10001)]
        s2_status, s2_body = exec_status(
            http, {"op": "lookup", "coll": SINGLE, "field": "_id", "values": values}
        )
        h2_status, h2_body = exec_status(
            http, {"op": "lookup", "coll": DOCS, "field": "_id", "values": values}
        )
        if s2_status == h2_status and code_of(s2_body) == code_of(h2_body):
            run.ok(
                "LIM-02",
                "limits",
                f"lookup 10,001 values: single {s2_status}/{code_of(s2_body)} == sharded {h2_status}/{code_of(h2_body)}",
            )
        else:
            run.add(
                "LIM-02",
                "limits",
                "FAIL",
                f"single {s2_status}/{code_of(s2_body)} vs sharded {h2_status}/{code_of(h2_body)}",
            )

        huge_body = json.dumps(
            {"op": "insert", "coll": SINGLE, "doc": {"_id": "huge", "b": "y" * (4 * 1024 * 1024 + 1024)}}
        ).encode()
        raw_single = http.post("/v1/exec", huge_body, headers={"content-type": "application/json"})
        huge_body = json.dumps(
            {"op": "insert", "coll": DOCS, "doc": {"_id": "huge", "b": "y" * (4 * 1024 * 1024 + 1024)}}
        ).encode()
        raw_shard = http.post("/v1/exec", huge_body, headers={"content-type": "application/json"})
        if raw_single.status_code == raw_shard.status_code and raw_single.status_code == 413:
            run.ok(
                "LIM-03",
                "limits",
                f"request body >4 MiB: single {raw_single.status_code} == sharded {raw_shard.status_code}",
            )
        else:
            run.add(
                "LIM-03",
                "limits",
                "FAIL",
                f"single {raw_single.status_code} vs sharded {raw_shard.status_code}",
            )

        ss_status, ss_body = exec_status(
            http, {"op": "search", "coll": SINGLE, "field": "txt", "query": "word1", "limit": 5000}
        )
        hs_status, hs_body = exec_status(
            http, {"op": "search", "coll": DOCS, "field": "txt", "query": "word1", "limit": 5000}
        )
        s_hits = len((ss_body.get("result") or {}).get("results") or [])
        h_hits = len((hs_body.get("result") or {}).get("results") or [])
        if ss_status == hs_status == 200 and s_hits == h_hits <= 1000:
            run.ok(
                "LIM-04",
                "limits",
                f"search limit 5,000 clamps identically: single {s_hits} == sharded {h_hits} rows",
            )
        else:
            run.add(
                "LIM-04",
                "limits",
                "FAIL",
                f"single {ss_status}/{s_hits} vs sharded {hs_status}/{h_hits}",
            )

        st65, body65 = exec_status(
            http,
            {
                "op": "create_collection",
                "coll": "too_many",
                "profile": "columnar",
                "sharded": {"shards": 65},
            },
        )
        if st65 in (422, 507) and code_of(body65) == "shard_limit":
            run.expected(
                "LIM-05",
                "limits",
                f"65 shards -> {st65}/{code_of(body65)} (max_shards=64), no collection created",
            )
        else:
            run.add("LIM-05", "limits", "FAIL", f"65 shards -> {st65}/{code_of(body65)}")

        stsuf, bodysuf = exec_status(
            http,
            {
                "op": "create_collection",
                "coll": "suffix_docs",
                "profile": "columnar",
                "sharded": {"shards": 2, "shard_key": "suffix"},
            },
        )
        if stsuf in (400, 422) and code_of(bodysuf) == "invalid_query":
            run.expected(
                "LIM-06",
                "limits",
                f"suffix key without allow-flag -> {stsuf}/{code_of(bodysuf)}",
            )
        else:
            run.add("LIM-06", "limits", "FAIL", f"suffix key -> {stsuf}/{code_of(bodysuf)}")

        # Cross-shard write_batch is documented as a typed rejection; the
        # single-collection equivalent still succeeds.
        wb = {
            "op": "write_batch",
            "ops": [
                {"op": "insert", "coll": DOCS, "doc": {"_id": "wb-a"}},
                {"op": "insert", "coll": DOCS, "doc": {"_id": "wb-b"}},
            ],
        }
        wb_single_status, wb_single_body = exec_status(
            http,
            {
                "op": "write_batch",
                "ops": [
                    {"op": "insert", "coll": SINGLE, "doc": {"_id": "wb-a"}},
                    {"op": "insert", "coll": SINGLE, "doc": {"_id": "wb-b"}},
                ],
            },
        )
        wb_status, wb_body = exec_status(http, wb)
        if (
            wb_single_status == 200
            and code_of(wb_body) == "unsupported_operation"
        ):
            run.expected(
                "LIM-07",
                "limits",
                f"cross-shard write_batch -> {wb_status}/{code_of(wb_body)}; single -> {wb_single_status} ok",
            )
        else:
            run.add(
                "LIM-07",
                "limits",
                "FAIL",
                f"sharded {wb_status}/{code_of(wb_body)}, single {wb_single_status}/{code_of(wb_single_body)}",
            )

        # ---------------- capabilities / sharding_capability ----------------
        caps = db.capabilities()
        sc = caps["features"]["sharding"]
        if sc["enabled"] is True and sc["max_shards"] == 64:
            run.ok(
                "CAP-01",
                "capabilities",
                f"features.sharding.enabled=true, max_shards={sc['max_shards']}",
            )
        else:
            run.add("CAP-01", "capabilities", "FAIL", json.dumps(sc))

        supported = db.exec({"op": "sharding_capability", "coll": DOCS, "operation": "find"})
        if supported.get("supported") is True:
            run.ok("CAP-02", "capabilities", "sharding_capability(find) -> supported")
        else:
            run.add("CAP-02", "capabilities", "FAIL", json.dumps(supported))

        cap_status, cap_body = exec_status(
            http, {"op": "sharding_capability", "coll": DOCS, "operation": "watch"}
        )
        if cap_status in (400, 422) and code_of(cap_body) == "unsupported_operation":
            run.expected(
                "CAP-03",
                "capabilities",
                f"sharding_capability(watch) -> {cap_status}/{code_of(cap_body)}",
            )
        else:
            run.add("CAP-03", "capabilities", "FAIL", f"{cap_status}/{code_of(cap_body)}")

        # ---------------- monitoring ----------------
        readyz = http.get("/readyz")
        ready_write = http.get("/readyz/write")
        metrics = http.get("/metrics/prometheus")
        if readyz.status_code == 200 and ready_write.status_code == 200:
            run.ok(
                "MON-01",
                "monitoring",
                f"/readyz {readyz.status_code}, /readyz/write {ready_write.status_code} with 3/3 shards open",
            )
        else:
            run.add(
                "MON-01",
                "monitoring",
                "FAIL",
                f"/readyz {readyz.status_code}, /readyz/write {ready_write.status_code}",
            )
        text = metrics.text
        needed = [
            "nonodb_shard_rows{",
            'database="default"',
            f'collection="{DOCS}"',
            "nonodb_shard_ready{",
            "nonodb_shard_row_skew_ratio{",
        ]
        missing = [needle for needle in needed if needle not in text]
        if metrics.status_code == 200 and not missing:
            run.ok(
                "MON-02",
                "monitoring",
                "Prometheus /metrics/prometheus exports nonodb_shard_rows/ready/skew for default/docs/* (writable is only probed by /readyz/write)",
            )
        else:
            run.add(
                "MON-02",
                "monitoring",
                "FAIL",
                f"status={metrics.status_code} missing={missing}",
            )

        # ---------------- Python client ----------------
        proc_py = subprocess.run(
            [sys.executable, str(ROOT / "scripts/t17_client_sharded.py"), str(sock)],
            capture_output=True,
            text=True,
            timeout=300,
        )
        if proc_py.returncode == 0:
            run.ok("MS-01", "clients", "scripts/t17_client_sharded.py", proc_py.stdout.strip()[-220:])
        else:
            run.add("MS-01", "clients", "FAIL", proc_py.stderr.strip()[-500:])

        # ---------------- Node client ----------------
        node = shutil.which("node")
        if node is None:
            run.not_run("MS-02", "clients", "node not installed on this host")
        else:
            proc_node = subprocess.run(
                [node, str(ROOT / "client/node/sharded_smoke.js")],
                env={**os.environ, "NONODB_SOCK": str(sock)},
                capture_output=True,
                text=True,
                timeout=300,
            )
            if proc_node.returncode == 0:
                run.ok("MS-02", "clients", "client/node/sharded_smoke.js", proc_node.stdout.strip()[-220:])
            else:
                run.add("MS-02", "clients", "FAIL", proc_node.stderr.strip()[-500:])

        # ---------------- partially unavailable cluster ----------------
        partial = data.parent / "partial"
        if partial.exists():
            shutil.rmtree(partial)
        shutil.copytree(data, partial)
        victim = partial / "default" / DOCS / "shard-0001" / "data.mdb"
        victim.unlink()
        psock = data.parent / "partial.sock"
        plog = data.parent / "partial-daemon.log"
        pproc = start_daemon(partial, psock, plog)
        try:
            phttp = Http(psock)
            try:
                pready = phttp.get("/readyz")
                pwrite = phttp.get("/readyz/write")
                pmetrics = phttp.get("/metrics/prometheus")
                body_text = pready.text
                names_shard = f"{DOCS}#1" in body_text
                if pready.status_code == 503 and pwrite.status_code == 503 and names_shard:
                    run.ok(
                        "MON-03",
                        "monitoring",
                        f"missing shard: /readyz 503, /readyz/write 503, failing shard named {DOCS}#1",
                    )
                else:
                    run.add(
                        "MON-03",
                        "monitoring",
                        "FAIL",
                        f"readyz={pready.status_code} writable={pwrite.status_code} named={names_shard} body={body_text[:300]}",
                    )
                if pmetrics.status_code == 200 and "nonodb_shard_ready{" in pmetrics.text:
                    run.ok(
                        "MON-04",
                        "monitoring",
                        "per-shard metrics still scrape while one shard is missing",
                    )
                else:
                    run.add("MON-04", "monitoring", "FAIL", f"metrics status {pmetrics.status_code}")
            finally:
                phttp.close()
            pdb = NonoDB(str(psock), cache_ttl=0.0)
            try:
                pinfo = pdb.exec({"op": "list_collections"})
                entry = next(item for item in pinfo["collection_info"] if item["name"] == DOCS)
                health = entry.get("health") or {}
                if health.get("state") == "degraded" and health.get("shards_missing") == 1:
                    run.ok(
                        "MON-05",
                        "monitoring",
                        f"list_collections health degraded, shards_missing={health.get('shards_missing')}",
                    )
                else:
                    run.add("MON-05", "monitoring", "FAIL", json.dumps(health))
            finally:
                pdb.close()
        finally:
            stop_daemon(pproc)
    finally:
        db.close()
        http.close()
        stop_daemon(proc)


def offline_checks(data: Path, run: Run) -> None:
    db_root = data / "default"
    out = data.parent / "backup"
    restored = data.parent / "restored"
    reshaped = data.parent / "reshard"
    if out.exists():
        shutil.rmtree(out)
    if restored.exists():
        shutil.rmtree(restored)
    if reshaped.exists():
        shutil.rmtree(reshaped)

    cases = [
        ("CLI-11", ["inspect", str(data)]),
        ("CLI-12", ["verify", str(data), "--json"]),
        ("CLI-13", ["shard-repair", str(db_root), DOCS, "--json"]),
        ("CLI-14", ["backup", str(data), str(out)]),
    ]
    outputs: dict[str, tuple[int, str, str]] = {}
    for cid, args in cases:
        rc, stdout, stderr = cli(args)
        outputs[cid] = (rc, stdout, stderr)
        if rc == 0:
            run.ok(cid, "CLI", f"nonodb-cli {' '.join(args)}", (stdout or stderr).strip()[:220])
        else:
            run.add(cid, "CLI", "FAIL", f"nonodb-cli {' '.join(args)}", (stderr or stdout)[:500])

    # `verify` must see the sharded collection's rows, not an empty database
    # environment that still has the collection registered in `meta`.
    rc, stdout, stderr = outputs.get("CLI-12", (1, "", ""))
    try:
        report = json.loads(stdout)
        docs_report = (report.get("collections") or {}).get(DOCS) or {}
        verified_docs = docs_report.get("documents")
    except Exception:
        verified_docs = None
    if rc != 0 or verified_docs != ROWS:
        for row in run.rows:
            if row.id == "CLI-12" and row.status == "PASS":
                row.status = "FAIL"
                row.detail = (
                    "whole-root verify reports "
                    f"{verified_docs!r} docs for sharded {DOCS} (expected {ROWS}); "
                    "shard contents are not verified"
                )

    # `verify-backup` accepts a whole-root backup manifest and checks every
    # shard checksum before the deep LMDB walk. A zstd archive of that tree is
    # still verified after extraction/restore (CLI-16).
    manifest = out / "manifest.json"
    rc, stdout, stderr = cli(["verify-backup", str(out), "--json"])
    verified = None
    if rc == 0:
        try:
            verified = json.loads(stdout)
        except Exception:
            verified = None
    if (
        verified
        and verified.get("kind") == "nonodb-root-backup"
        and verified.get("entries_verified", 0) >= 1
        and verified.get("shards", 0) >= SHARDS
    ):
        run.ok(
            "CLI-15",
            "CLI",
            "verify-backup on a whole-root manifest: catalog and per-shard SHA-256 checked",
            f"entries={verified.get('entries_verified')} shards={verified.get('shards')} documents={verified.get('documents')}",
        )
    else:
        run.add(
            "CLI-15",
            "CLI",
            "FAIL",
            "verify-backup on a whole-root backup manifest",
            (stderr or stdout)[:500],
        )

    rc, stdout, stderr = cli(["restore", str(out), str(restored), "--verify"])
    if rc == 0:
        rc2, out2, err2 = cli(["inspect", str(restored)])
        restored_docs = f"{DOCS}: {ROWS} docs (sharded columnar" in out2
        if rc2 == 0 and restored_docs:
            run.ok("CLI-16", "CLI", "restore --verify + inspect restored root", out2.strip()[:220])
        else:
            run.add(
                "CLI-16",
                "CLI",
                "FAIL",
                "restored root is missing the sharded catalog/rows (backup omitted the shards)",
                (err2 or out2)[:400],
            )
    else:
        run.add("CLI-16", "CLI", "FAIL", (stderr or stdout)[:500])

    shutil.copytree(data, reshaped)
    rc, stdout, stderr = cli(["shard-add", str(reshaped / "default"), DOCS, "--json"])
    added = None
    if rc == 0:
        try:
            added = json.loads(stdout)
        except Exception:
            added = None
    # The backup manifest must contain the sharded collection with its rows,
    # not only the database environment with a 0-document placeholder.
    rc, stdout, stderr = outputs.get("CLI-14", (1, "", ""))
    try:
        manifest_data = json.loads(manifest.read_text())
    except Exception:
        manifest_data = {}
    sharded_entries = []
    for entry in manifest_data.get("entries", []):
        if entry.get("kind") == "sharded":
            sharded_entries.append(entry)
        elif entry.get("kind") == "database":
            sharded_entries.extend(entry.get("sharded") or [])
    if rc == 0 and any(entry.get("documents") == ROWS for entry in sharded_entries):
        pass
    else:
        for row in run.rows:
            if row.id == "CLI-14" and row.status == "PASS":
                row.status = "FAIL"
                row.detail = (
                    "root backup omitted the database-scoped sharded collection: "
                    f"sharded entries={sharded_entries!r}; only the single env was copied"
                )

    if added and added.get("shards_after") == SHARDS + 1:
        run.ok("CLI-17", "CLI", "shard-add 3->4 shards (real binary)", stdout.strip()[:220])
    else:
        run.add("CLI-17", "CLI", "FAIL", f"rc={rc} out={stdout[:300]} err={stderr[:300]}")

    rc, stdout, stderr = cli(["shard-resume", str(reshaped / "default"), DOCS, "--json"])
    if rc != 0 and "interrupted" in (stdout + stderr).lower():
        run.expected("CLI-18", "CLI", "shard-resume with no interrupted reshard -> typed error", (stderr or stdout)[:220])
    else:
        run.add("CLI-18", "CLI", "FAIL", f"rc={rc} out={stdout[:300]} err={stderr[:300]}")

    rc, stdout, stderr = cli(["shard-rollback", str(reshaped / "default"), DOCS, "--json"])
    rolled = None
    if rc == 0:
        try:
            rolled = json.loads(stdout)
        except Exception:
            rolled = None
    if rolled and rolled.get("shards_after") == SHARDS:
        run.ok("CLI-19", "CLI", "shard-rollback 4->3 shards (real binary)", stdout.strip()[:220])
    else:
        run.add("CLI-19", "CLI", "FAIL", f"rc={rc} out={stdout[:300]} err={stderr[:300]}")


def gui_checks(run: Run) -> None:
    if os.environ.get("GUI_TESTS", "1") == "0":
        run.not_run("GUI-01", "GUI", "GUI_TESTS=0")
        return
    npm = shutil.which("npm")
    node = shutil.which("node")
    if node is None or npm is None:
        run.not_run("GUI-01", "GUI", "node/npm not installed on this host")
        return
    proc = subprocess.run(
        [npm, "test"],
        cwd=ROOT / "gui",
        capture_output=True,
        text=True,
        timeout=600,
    )
    output = proc.stdout + proc.stderr
    if proc.returncode != 0:
        run.add("GUI-01", "GUI", "FAIL", "gui npm test", output[-1200:])
        return
    # Each row maps to a committed test in gui/tests/shardedSurfaces.test.ts.
    rows = [
        ("GUI-01", "flat list_collections + health parser", "parses the real flat list_collections sharded shape with health"),
        ("GUI-02", "nested shard_stats/shard_list parser", "parses nested shard_stats rows and summarises per-shard metrics"),
        ("GUI-03", "max_shards fallback == daemon 64", "missing sharding capability falls back to the daemon default of 64 shards"),
        ("GUI-04", "sharded create honours TTL/history", "sharded create sends shards and applies TTL/history after creation"),
        ("GUI-05", "single create keeps TTL on create", "single-collection create keeps TTL on the create op"),
        ("GUI-06", "replication status parser", "parses sharded replication status with missing shards and index metadata"),
    ]
    for cid, label, test_name in rows:
        if test_name in output.replace("\n", " "):
            run.ok(cid, "GUI", f"gui/tests/*:: {label}", "npm test (node --experimental-strip-types)")
        else:
            run.add(cid, "GUI", "FAIL", f"test not found: {test_name}", output[-500:])

    # Explicit out-of-scope rows.
    run.deferred(
        "GUI-07",
        "GUI",
        "docs/gui.md + .pi/TODO-FUTURE.md",
        "browser E2E (click-through) for sharded pages: 0 runs; parser/render unit tests only",
    )


def parity_notes(data: Path, run: Run) -> None:
    """Record known deviations found by the probe instead of hiding them."""
    notes = []
    # Sharded search over a missing text index wraps the shard error in
    # `unsupported_operation`, while the single collection returns
    # `invalid_query`. Documented here so T17 does not claim parity.
    sock = data.parent / "parity.sock"
    log = data.parent / "parity-daemon.log"
    proc = start_daemon(data, sock, log)
    http = Http(sock)
    try:
        s_status, s_body = exec_status(
            http, {"op": "search", "coll": SINGLE, "field": "missing_field", "query": "x"}
        )
        h_status, h_body = exec_status(
            http, {"op": "search", "coll": DOCS, "field": "missing_field", "query": "x"}
        )
        notes.append(
            f"missing text index: single {s_status}/{code_of(s_body)} vs sharded {h_status}/{code_of(h_body)}"
        )
        if code_of(s_body) != code_of(h_body):
            run.add(
                "PAR-01",
                "limits-parity",
                "FAIL",
                f"missing-index search code differs: single {code_of(s_body)}, sharded {code_of(h_body)}",
            )
        else:
            run.ok("PAR-01", "limits-parity", f"missing-index search code {code_of(s_body)}")
    finally:
        http.close()
        stop_daemon(proc)
    run.notes.extend(notes)


def write_artifacts(out: Path, run: Run) -> None:
    out.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    for row in run.rows:
        counts[row.status] = counts.get(row.status, 0) + 1
    payload = {
        "task": "T17",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "branch": subprocess.run(
            ["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=ROOT, capture_output=True, text=True
        ).stdout.strip(),
        "commit": subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True
        ).stdout.strip(),
        "daemon": str(DAEMON),
        "cli": str(CLI),
        "rows": [row.__dict__ for row in run.rows],
        "counts": counts,
        "notes": run.notes,
        "not_run": [
            "TCK / live MongoDB: no mongod or MongoDB TCK fixture on this host; real mongosh and a driver were not exercised.",
            "GUI browser E2E: no browser harness in this session; parser/render unit tests only.",
            "Prometheus alert rules were not evaluated against a live Alertmanager.",
        ],
    }
    (out / "t17-acceptance.json").write_text(json.dumps(payload, indent=2) + "\n")

    lines = [
        "# T17 — acceptance run (CLI / GUI / clients / limits / monitoring)",
        "",
        f"Generated `{payload['generated_at']}` on `{payload['branch']}` at `{payload['commit']}`.",
        "Real-surface run against `target/debug/nonodb-daemon` and `target/debug/nonodb-cli`",
        "with a 3-shard columnar fixture plus one single collection for parity rows.",
        "",
        "## Counts",
        "",
        "| Status | Rows |",
        "|---|---:|",
    ]
    for status in ("PASS", "EXPECTED_ERROR", "NOT_RUN", "DEFERRED", "FAIL"):
        lines.append(f"| {status} | {counts.get(status, 0)} |")
    lines += ["| **Total** | **%d** |" % len(run.rows), "", "## Rows", "",
              "| id | surface | status | evidence | detail |", "|---|---|---|---|---|"]
    for row in run.rows:
        detail = row.detail.replace("|", "\\|").replace("\n", " ")[:300]
        lines.append(f"| {row.id} | {row.surface} | {row.status} | {row.evidence} | {detail} |")
    lines += ["", "## Not run", ""]
    for item in payload["not_run"]:
        lines.append(f"- {item.replace(chr(10), ' ')}")
    lines += ["", "## Notes", ""]
    for note in run.notes:
        lines.append(f"- {note}")
    (out / "t17-acceptance.md").write_text("\n".join(lines) + "\n")
    print(json.dumps(counts, indent=1))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default=str(ROOT / "data/t17"))
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()
    if not DAEMON.is_file():
        print(f"missing daemon binary: {DAEMON}", file=sys.stderr)
        return 2
    if not CLI.is_file():
        print(f"missing CLI binary: {CLI}", file=sys.stderr)
        return 2

    run = Run()
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-t17-"))
    data = tmp / "data"
    try:
        build_fixture(data, run)
        online_checks(data, tmp / "online.sock", run, tmp / "online-daemon.log")
        offline_checks(data, run)
        gui_checks(run)
        parity_notes(data, run)
        run.not_run(
            "TCK-01",
            "TCK",
            "docs/tck-baseline.json; T18 residual note; no live MongoDB, driver, or real mongosh on this host",
            "sharded tck-report.json / Rust-Python-Node-Go drivers / real mongosh were not exercised",
        )
        run.not_run(
            "MON-06",
            "monitoring",
            "deploy/prometheus-alerts.yml",
            "partial-commit alert rules were not evaluated against a live Alertmanager",
        )
    except Exception:
        traceback.print_exc()
        run.add("RUN", "harness", "FAIL", "acceptance harness crashed", traceback.format_exc()[-800:])
    finally:
        for row in run.rows:
            print(f"{row.status:14} {row.id:8} {row.surface:14} {row.detail[:160]}")
        write_artifacts(Path(args.out), run)
        if args.keep:
            print(f"kept fixture: {tmp}")
        else:
            shutil.rmtree(tmp, ignore_errors=True)
    return 1 if any(row.status == "FAIL" for row in run.rows) else 0


if __name__ == "__main__":
    raise SystemExit(main())
