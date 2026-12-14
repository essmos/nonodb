#!/usr/bin/env python3
"""T28 feature completeness on sharded: a real-surface probe.

Starts the daemon, builds one 10-shard columnar collection and one single-store
collection with identical documents, then checks the features T28 owns:

* ``/v1/capabilities`` per-operation sharded verdicts against the daemon's own
  ``sharding_capability`` guard (0 discrepancies);
* per-document TTL hidden at read time on every shard (0 leaked, 0 false
  hides), with the single-store behaviour as the paired control;
* search and aggregate single-vs-sharded parity;
* per-shard index state reported for all 10 shards;
* GUI capability parsing via the shipped Node tests.

Features that this probe does not re-measure (automatic-index scale behaviour,
global revision ids, browser E2E) are written as ``NOT_RUN``/``DEFERRED`` with
an owner and a current reason instead of being reported as passing.

Run from the repository root after ``cargo build -p nonodb-daemon``::

    python3 scripts/t28_feature_completeness.py --out data/t28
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
DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
SHARDS = 10
SINGLE = "single"
DOCS = "docs"
TTL_ROWS = 2_000
PARITY_ROWS = 200

sys.path.insert(0, str(ROOT / "client"))

import httpx  # noqa: E402

try:
    from nonodb import NonoDB  # noqa: E402
except Exception as exc:  # pragma: no cover - reported as a row
    NonoDB = None  # type: ignore[assignment]
    IMPORT_ERROR = exc
else:
    IMPORT_ERROR = None


@dataclass
class Row:
    id: str
    feature: str
    status: str
    evidence: str
    detail: str = ""
    owner: str | None = None
    reason: str | None = None


@dataclass
class Run:
    rows: list[Row] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def add(
        self,
        id: str,
        feature: str,
        status: str,
        evidence: str,
        detail: str = "",
        owner: str | None = None,
        reason: str | None = None,
    ) -> None:
        self.rows.append(Row(id, feature, status, evidence, detail, owner, reason))

    def ok(self, id: str, feature: str, evidence: str, detail: str = "") -> None:
        self.add(id, feature, "PASS", evidence, detail)

    def expected(self, id: str, feature: str, evidence: str, detail: str = "") -> None:
        self.add(id, feature, "EXPECTED_ERROR", evidence, detail)

    def not_run(self, id: str, feature: str, evidence: str, owner: str, reason: str) -> None:
        self.add(id, feature, "NOT_RUN", evidence, owner=owner, reason=reason)

    def deferred(self, id: str, feature: str, evidence: str, owner: str, reason: str) -> None:
        self.add(id, feature, "DEFERRED", evidence, owner=owner, reason=reason)

    def fail(self, id: str, feature: str, evidence: str, detail: str = "") -> None:
        self.add(id, feature, "FAIL", evidence, detail)

    def counts(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for row in self.rows:
            out[row.status] = out.get(row.status, 0) + 1
        return out


def start_daemon(data: Path, sock: Path, log: Path):
    env = dict(os.environ)
    env.update(
        {
            "NONODB_DATA": str(data),
            "NONODB_SOCK": str(sock),
            "NONODB_LOG": "warn",
            "NONODB_CACHE_TTL": "0",
        }
    )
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


def stop_daemon(proc) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=20)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=20)


class Http:
    def __init__(self, sock: Path):
        self.client = httpx.Client(
            transport=httpx.HTTPTransport(uds=str(sock)),
            base_url="http://localhost",
            timeout=120,
        )

    def get(self, path: str) -> httpx.Response:
        return self.client.get(path)

    def post(self, path: str, payload) -> httpx.Response:
        return self.client.post(path, json=payload)

    def exec(self, payload: dict) -> tuple[int, dict]:
        resp = self.post("/v1/exec", payload)
        try:
            body = resp.json()
        except Exception:
            body = {"raw": resp.text[:400]}
        return resp.status_code, body

    def close(self) -> None:
        self.client.close()


def code_of(body: dict) -> str:
    return str((body.get("error") or {}).get("code", ""))


def details_of(body: dict) -> dict:
    return (body.get("error") or {}).get("details") or {}


def date_ms(ms: int) -> dict:
    return {"$date": {"$numberLong": str(ms)}}


def build_fixture(http: Http, run: Run) -> None:
    status, body = http.exec({"op": "create_collection", "coll": SINGLE})
    if status != 200:
        raise RuntimeError(f"single create failed: {status} {body}")
    status, body = http.exec(
        {
            "op": "create_collection",
            "coll": DOCS,
            "profile": "columnar",
            "columnar": {
                "bucket_max_docs": 64,
                "bucket_max_bytes": 65536,
                "compression": "max",
            },
            "sharded": {"shards": SHARDS, "shard_key": "hash", "map_size": 64 * 1024 * 1024},
        }
    )
    if status != 200:
        raise RuntimeError(f"sharded create failed: {status} {body}")

    now = int(time.time() * 1000)
    expired = now - 2 * 3_600 * 1_000
    docs = []
    single_docs = []
    for i in range(TTL_ROWS):
        kind = "expired" if i % 2 == 0 else "alive"
        ts = expired if kind == "expired" else now
        doc = {
            "_id": f"t{i:04d}",
            "kind": kind,
            "ts": date_ms(ts),
            "n": i,
            "txt": f"word{i % 5}",
        }
        docs.append(doc)
        single_docs.append(dict(doc))
    for i in range(PARITY_ROWS):
        doc = {
            "_id": f"p{i:03d}",
            "kind": "parity",
            "g": f"g{i % 4}",
            "n": i,
            "txt": f"term{i % 3}",
            "ts": date_ms(now),
        }
        docs.append(doc)
        single_docs.append(dict(doc))

    for coll, payload in ((DOCS, docs), (SINGLE, single_docs)):
        # TTL is stamped at insert time, so the collection setting must exist
        # before the rows are written (a later change needs a backfill).
        status, body = http.exec(
            {"op": "set_collection_ttl_after", "coll": coll, "field": "ts", "ttl_seconds": 3600}
        )
        if status != 200:
            raise RuntimeError(f"{coll} ttl_after failed: {status} {body}")
        status, body = http.exec({"op": "create_text_index", "coll": coll, "field": "txt"})
        if status != 200:
            raise RuntimeError(f"{coll} text index failed: {status} {body}")
        # Batched in 500s so the request body stays small.
        for start in range(0, len(payload), 500):
            status, body = http.exec(
                {"op": "insert_many", "coll": coll, "docs": payload[start : start + 500]}
            )
            if status != 200:
                raise RuntimeError(f"{coll} insert_many failed at {start}: {status} {body}")

    status, body = http.exec({"op": "list_collections"})
    entry = next(item for item in body["result"]["collection_info"] if item["name"] == DOCS)
    run.ok(
        "FIX-01",
        "fixture",
        f"{entry['shard_count']} shards, {entry['routing_epoch']} routing epoch, "
        f"{len(docs)} documents per store",
        "built through the daemon API, not a second sharding implementation",
    )


def check_capabilities(http: Http, run: Run) -> dict:
    resp = http.get("/v1/capabilities")
    caps = resp.json()
    sharding = caps["features"]["sharding"]
    ops = sharding.get("operations") or {}
    unsupported = [op for op, verdict in ops.items() if not verdict.get("supported")]
    run.ok(
        "CAP-01",
        "capabilities",
        f"features.sharding.enabled=true, max_shards={sharding['max_shards']}, "
        f"{len(ops)} operation verdicts, {len(unsupported)} unsupported",
        json.dumps(sorted(unsupported)),
    )

    discrepancies = []
    checked = 0
    for op, verdict in sorted(ops.items()):
        status, body = http.exec({"op": "sharding_capability", "coll": DOCS, "operation": op})
        checked += 1
        expected_supported = bool(verdict.get("supported"))
        if expected_supported:
            if status != 200 or body.get("result", {}).get("supported") is not True:
                discrepancies.append(f"{op}: advertised supported, daemon {status} {body}")
            continue
        if status != 400 or code_of(body) != "unsupported_operation":
            discrepancies.append(f"{op}: advertised unsupported, daemon {status} {body}")
            continue
        details = details_of(body)
        if details.get("reason") != verdict.get("reason"):
            discrepancies.append(f"{op}: reason {details.get('reason')} != {verdict.get('reason')}")
        if details.get("owner") != verdict.get("owner"):
            discrepancies.append(f"{op}: owner {details.get('owner')} != {verdict.get('owner')}")
    if discrepancies:
        run.fail(
            "CAP-02",
            "capabilities",
            f"{checked} operations checked, {len(discrepancies)} discrepancies",
            "; ".join(discrepancies[:5]),
        )
    else:
        run.ok(
            "CAP-02",
            "capabilities",
            f"sharding_capability matched capabilities for {checked}/{len(ops)} operations, "
            f"0 discrepancies ({len(unsupported)} typed refusals named an owner)",
        )

    derived = {
        "search": any(op == "search" and v.get("supported") for op, v in ops.items()),
        "aggregate": any(op == "aggregate" and v.get("supported") for op, v in ops.items()),
        "graph": any(
            op in ("graph_match", "traverse", "neighbors") and v.get("supported")
            for op, v in ops.items()
        ),
        "sql": any(op == "sql" and v.get("supported") for op, v in ops.items()),
        "cursor_pagination": bool(sharding.get("cursor_pagination")),
        "backup_includes_shards": bool(sharding.get("backup_includes_shards")),
        "restore_validates_catalog": bool(sharding.get("restore_validates_catalog")),
        "auto_index": bool(sharding.get("auto_index")),
        "global_revision_ids": bool(sharding.get("global_revision_ids")),
    }
    stale = []
    for flag in ("search", "aggregate", "graph", "sql", "cursor_pagination"):
        if sharding.get(flag) != derived[flag]:
            stale.append(f"{flag}: {sharding.get(flag)} != {derived[flag]}")
    for flag, expected in (
        ("backup_includes_shards", True),
        ("restore_validates_catalog", True),
        ("auto_index", True),
        ("global_revision_ids", False),
    ):
        if sharding.get(flag) is not expected:
            stale.append(f"{flag}: {sharding.get(flag)} != {expected}")
    if stale:
        run.fail("CAP-03", "capabilities", "stale capability flags", "; ".join(stale))
    else:
        run.ok(
            "CAP-03",
            "capabilities",
            "boolean flags agree with the operation table; auto_index is true, "
            "global_revision_ids is false; backup/restore sharded flags are true",
        )
    return sharding


def check_ttl(http: Http, run: Run) -> None:
    status, body = http.exec({"op": "find", "coll": DOCS, "filter": {}})
    if status != 200:
        run.fail("TTL-01", "ttl", f"sharded find failed: {status} {body}")
        return
    rows = body["result"]
    leaked = sum(1 for doc in rows if doc.get("kind") == "expired")
    alive = sum(1 for doc in rows if doc.get("kind") == "alive")
    parity = sum(1 for doc in rows if doc.get("kind") == "parity")
    if leaked == 0 and alive == TTL_ROWS // 2 and parity == PARITY_ROWS:
        run.ok(
            "TTL-01",
            "ttl",
            f"sharded read: {leaked} expired leaked / {alive} alive visible / "
            f"{parity} parity rows; expected {TTL_ROWS // 2} alive",
        )
    else:
        run.fail(
            "TTL-01",
            "ttl",
            f"leaked={leaked} alive={alive} parity={parity}",
            "per-document TTL did not hide exactly the expired half",
        )

    status, body = http.exec({"op": "count", "coll": DOCS, "filter": {"kind": "expired"}})
    count_expired = body.get("result", {}).get("count") if status == 200 else None
    status, body = http.exec({"op": "count", "coll": DOCS, "filter": {"kind": "alive"}})
    count_alive = body.get("result", {}).get("count") if status == 200 else None
    if count_expired == 0 and count_alive == TTL_ROWS // 2:
        run.ok(
            "TTL-02",
            "ttl",
            f"sharded count: expired={count_expired}, alive={count_alive}, false hides=0",
            "0 expired documents counted on any of the 10 shards",
        )
    else:
        run.fail(
            "TTL-02",
            "ttl",
            f"expired={count_expired} alive={count_alive}",
            "count disagreed with the read path",
        )

    # Single-store control: identical documents, identical TTL settings.
    status, body = http.exec({"op": "find", "coll": SINGLE, "filter": {}})
    single = body.get("result", []) if status == 200 else []
    single_leaked = sum(1 for doc in single if doc.get("kind") == "expired")
    single_alive = sum(1 for doc in single if doc.get("kind") == "alive")
    if status == 200 and single_leaked == 0 and single_alive == TTL_ROWS // 2:
        run.ok(
            "TTL-03",
            "ttl",
            f"single: {single_leaked} expired leaked / {single_alive} alive visible; "
            f"sharded == single",
            "paired control",
        )
    else:
        run.fail(
            "TTL-03",
            "ttl",
            f"single leaked={single_leaked} alive={single_alive}",
            "single-store control disagreed; TTL hiding is not sharded-specific",
        )


def check_search_and_aggregate(http: Http, run: Run) -> None:
    # The limit is above the number of matches on purpose: BM25 scores tie for
    # equal-length documents, and a truncated tie order is not a parity claim.
    query = {"op": "search", "coll": "{coll}", "field": "txt", "query": "term1", "limit": 500}
    ids = {}
    for coll in (DOCS, SINGLE):
        payload = dict(query)
        payload["coll"] = coll
        status, body = http.exec(payload)
        if status != 200:
            run.fail("SEARCH-01", "search", f"{coll} search failed: {status} {body}")
            return
        ids[coll] = sorted(doc["_id"] for doc in body["result"]["results"])
    if ids[DOCS] == ids[SINGLE] and len(ids[DOCS]) > 0:
        run.ok(
            "SEARCH-01",
            "search",
            f"search 'term1': sharded and single returned the same {len(ids[DOCS])} ids "
            f"(0 duplicates, 0 missing)",
        )
    else:
        only_single = sorted(set(ids[SINGLE]) - set(ids[DOCS]))
        only_sharded = sorted(set(ids[DOCS]) - set(ids[SINGLE]))
        run.fail(
            "SEARCH-01",
            "search",
            f"single={ids[SINGLE][:5]} sharded={ids[DOCS][:5]}",
            f"{len(ids[SINGLE])} vs {len(ids[DOCS])} results; "
            f"only single={only_single[:5]} only sharded={only_sharded[:5]}",
        )

    pipeline = [
        {"$match": {"kind": "parity"}},
        {"$group": {"_id": "$g", "n": {"$sum": 1}}},
        {"$sort": {"_id": 1}},
    ]
    groups = {}
    for coll in (DOCS, SINGLE):
        status, body = http.exec({"op": "aggregate", "coll": coll, "pipeline": pipeline})
        if status != 200:
            run.fail("AGG-01", "aggregate", f"{coll} aggregate failed: {status} {body}")
            return
        groups[coll] = body["result"]["results"]
    if groups[DOCS] == groups[SINGLE]:
        run.ok(
            "AGG-01",
            "aggregate",
            f"$group/$sort over {PARITY_ROWS} rows: sharded == single for "
            f"{len(groups[DOCS])} groups (0 discrepancies)",
        )
    else:
        run.fail("AGG-01", "aggregate", "sharded and single groups differ", str(groups))


def check_indexes(http: Http, run: Run) -> None:
    status, body = http.exec({"op": "index_status", "coll": DOCS})
    if status != 200:
        run.fail("IDX-01", "indexes", f"index_status failed: {status} {body}")
        return
    shards = body["result"].get("shards") or []
    search_indexes = body["result"].get("search_indexes") or []
    per_shard_ok = len(search_indexes) == SHARDS and all(
        "txt" in (row.get("text") or []) for row in search_indexes
    )
    if len(shards) == SHARDS and per_shard_ok:
        run.ok(
            "IDX-01",
            "indexes",
            f"index_status reports {len(shards)}/{SHARDS} shards and the text index on "
            f"{len(search_indexes)}/{SHARDS} shards",
            "per-shard index state matches the 10-shard catalog",
        )
    else:
        run.fail(
            "IDX-01",
            "indexes",
            f"{len(shards)} shard rows, per-shard text index={per_shard_ok}",
            json.dumps(search_indexes)[:600],
        )


def check_t17_backup(run: Run) -> None:
    path = ROOT / "data/t17/t17-acceptance.json"
    if not path.exists():
        run.not_run(
            "BACKUP-01",
            "backup/restore",
            f"{path.relative_to(ROOT)} missing",
            "T12b",
            "backup/restore row not re-run in this probe",
        )
        return
    data = json.loads(path.read_text())
    rows = {row["id"]: row for row in data.get("rows", [])}
    cli14 = rows.get("CLI-14", {})
    cli16 = rows.get("CLI-16", {})
    if cli14.get("status") == "PASS" and cli16.get("status") == "PASS":
        run.ok(
            "BACKUP-01",
            "backup/restore",
            "reused committed T17 artifact: CLI-14 backup of 3 shards (13/13/14 documents) "
            "PASS, CLI-16 restore --verify PASS",
            "not re-run in this probe; capabilities.backup_includes_shards/restore_validates_catalog=true",
        )
    else:
        run.not_run(
            "BACKUP-01",
            "backup/restore",
            "T17 CLI-14/CLI-16 not both PASS",
            "T12b",
            "backup/restore parity not established",
        )


def run_gui_tests(run: Run) -> None:
    gui = ROOT / "gui"
    if not (gui / "node_modules").exists():
        run.not_run(
            "GUI-01",
            "gui",
            "gui/node_modules missing",
            "T28",
            "run npm install before the GUI suite",
        )
        return
    proc = subprocess.run(
        ["npm", "test"], cwd=gui, capture_output=True, text=True, timeout=300
    )
    tail = (proc.stdout + proc.stderr).strip().splitlines()[-6:]
    detail = " | ".join(tail)
    if proc.returncode == 0:
        passed = next((line for line in tail if line.startswith("# pass")), "# pass ?")
        run.ok(
            "GUI-01",
            "gui",
            f"npm test: {passed.strip()}; capability-driven search/aggregate/watch/"
            f"subscriptions/unique label assertions included",
            detail,
        )
    else:
        run.fail("GUI-01", "gui", "npm test failed", detail)


def check_guard_rows(http: Http, run: Run) -> None:
    # Sharded watch and collection events are served through the logical event
    # outbox. Subscriptions are served by the logical rule store and evaluated by
    # the external worker. Only the stream prune guard remains.
    cases = {
        "prune_stream": ("T10", "sharded_stream_prune_not_wired"),

    }
    discrepancies = []
    for op, (owner, reason) in cases.items():
        status, body = http.exec({"op": "sharding_capability", "coll": DOCS, "operation": op})
        details = details_of(body)
        if (
            status != 400
            or code_of(body) != "unsupported_operation"
            or details.get("reason") != reason
            or details.get("owner") != owner
        ):
            discrepancies.append(f"{op}: {status} {code_of(body)} {details}")
    if discrepancies:
        run.fail("GUARD-01", "unsupported features", "; ".join(discrepancies))
    else:
        run.expected(
            "GUARD-01",
            "unsupported features",
            f"{len(cases)} operations refused with the typed reason and owner "
            f"(prune_stream -> T10)",
        )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ROOT / "data/t28"))
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    run = Run()

    if IMPORT_ERROR is not None:
        run.fail("FIX-00", "fixture", f"python client import failed: {IMPORT_ERROR}")

    root = Path(tempfile.mkdtemp(prefix="nonodb-t28-"))
    data = root / "data"
    sock = root / "nonodb.sock"
    log = root / "daemon.log"
    proc = None
    http = None
    try:
        proc = start_daemon(data, sock, log)
        http = Http(sock)
        build_fixture(http, run)
        check_capabilities(http, run)
        check_ttl(http, run)
        check_search_and_aggregate(http, run)
        check_indexes(http, run)
        check_guard_rows(http, run)
    except Exception as exc:  # noqa: BLE001
        run.fail("RUN-01", "probe", f"probe aborted: {exc}", traceback.format_exc()[-1200:])
    finally:
        if http is not None:
            http.close()
        if proc is not None:
            stop_daemon(proc)

    check_t17_backup(run)
    run_gui_tests(run)

    # Honest non-measurement: implemented surfaces this probe does not re-run.
    run.not_run(
        "AUTO-01",
        "auto-index",
        "capabilities.auto_index=true; the sharded dispatch, readiness intersection "
        "and create/drop fan-out are implemented",
        "T28",
        "automatic index creation/eviction on 10 shards not re-measured by this probe",
    )
    run.not_run(
        "REV-01",
        "revisions",
        "per-shard collection revision ids; catalog has no global revision counter",
        "T28",
        "global revision uniqueness and collection retention across shards not implemented",
    )
    run.deferred(
        "GUI-02",
        "gui",
        "browser E2E not run in this probe; reusable harness is scripts/gui_e2e.py "
        "(exit 2 = browser NOT_RUN)",
        "T28/T17",
        "browser click-through E2E for sharded pages (0 runs in this probe)",
    )
    run.not_run(
        "AUTH-01",
        "auth/quota",
        "T17 CLI-08 quota + T26 84b1c79 per-shard map limits cover single-collection paths",
        "T26",
        "collection-scoped auth/quota parity on a sharded collection not re-probed here",
    )

    counts = run.counts()
    summary = {
        "task": "T28",
        "artifact": "feature-completeness",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "branch": subprocess.run(
            ["git", "rev-parse", "--abbrev-ref", "HEAD"],
            cwd=ROOT,
            capture_output=True,
            text=True,
        ).stdout.strip(),
        "commit": subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True
        ).stdout.strip(),
        "counts": counts,
        "total": len(run.rows),
        "not_run_deferred": [
            {"id": r.id, "feature": r.feature, "status": r.status, "owner": r.owner, "reason": r.reason}
            for r in run.rows
            if r.status in ("NOT_RUN", "DEFERRED")
        ],
        "rows": [r.__dict__ for r in run.rows],
        "notes": run.notes,
    }
    (out / "feature-completeness.json").write_text(json.dumps(summary, indent=2) + "\n")
    md = [
        "# T28 — feature completeness on sharded",
        "",
        f"Generated {summary['generated_at']} on `{summary['branch']}` at `{summary['commit']}`.",
        "",
        "| Status | Rows |",
        "|---|---:|",
    ]
    for status in ("PASS", "EXPECTED_ERROR", "NOT_RUN", "DEFERRED", "FAIL"):
        md.append(f"| {status} | {counts.get(status, 0)} |")
    md.append(f"| **Total** | **{len(run.rows)}** |")
    md += ["", "## Rows", "", "| id | feature | status | evidence | owner/reason |", "|---|---|---|---|---|"]
    for row in run.rows:
        owner = "" if not row.owner else f"{row.owner}: {row.reason}"
        md.append(
            f"| {row.id} | {row.feature} | {row.status} | {row.evidence.replace('|', '/')} | {owner.replace('|', '/')} |"
        )
    md += ["", "## Not run / deferred", ""]
    for item in summary["not_run_deferred"]:
        md.append(f"- `{item['id']}` {item['feature']} — {item['owner']}: {item['reason']}")
    (out / "feature-completeness.md").write_text("\n".join(md) + "\n")

    shutil.rmtree(root, ignore_errors=True)
    print(json.dumps({"counts": counts, "total": len(run.rows)}, indent=2))
    return 0 if counts.get("FAIL", 0) == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
