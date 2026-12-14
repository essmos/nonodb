#!/usr/bin/env python3
"""T26 durability and limit drills on a real 10-shard fixture.

Every row in this script is measured against a running daemon and the real
LMDB files it leaves behind. Nothing is inferred from unit tests. If a drill
cannot run on this host it is reported as NOT_RUN with the exact reason.

Drills:

* kill -9 during a live 10-shard write stream, reopen, and verify every
  acknowledged write and every catalog/shard file.
* a tight 4 MiB per-shard map, filled until the typed `storage_full` (HTTP 507)
  error, including a partial `insert_many` that must report per-shard status
  instead of silently truncating.
* a graceful SIGTERM during a live write stream, bounded by
  `NONODB_DRAIN_TIMEOUT`, followed by a clean reopen.
* a 4 MiB request body accepted, 4 MiB + 1 byte rejected with HTTP 413.
* RSS for 0/10/32 open shards idle, after a full scan, and peak during a
  parallel index backfill. Values are read from /proc/<pid>/status.

Run from the repository root:

    cargo build -p nonodb-daemon
    python3 scripts/t26_durability_drills.py --out data/t26

The script writes `data/t26/t26-durability-drills.json` and a short Markdown
summary next to it. It never fabricates a number: a missing binary or a failed
startup becomes NOT_RUN/FAIL with the log path.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import traceback
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))

import httpx  # noqa: E402
from nonodb import NonoDB, NonoDBError  # noqa: E402

PATH = (
    "/root/.cargo/bin:/usr/bin:/root/.local/bin:/root/.pi/agent/bin:"
    "/root/.iterm2:/usr/local/bin:/usr/local/sbin:/usr/sbin:/sbin:/bin"
)
DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
MIB = 1024 * 1024


@dataclass
class Row:
    drill: str
    status: str
    measured: dict[str, Any]
    evidence: str
    detail: str = ""


@dataclass
class Run:
    rows: list[Row] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def add(self, drill: str, status: str, measured: dict[str, Any], evidence: str, detail: str = "") -> None:
        self.rows.append(Row(drill, status, measured, evidence, detail))
        print(f"[{status}] {drill}: {evidence}")
        if detail:
            print(f"    {detail}")

    def pass_(self, drill: str, measured: dict[str, Any], evidence: str, detail: str = "") -> None:
        self.add(drill, "PASS", measured, evidence, detail)

    def fail(self, drill: str, measured: dict[str, Any], evidence: str, detail: str = "") -> None:
        self.add(drill, "FAIL", measured, evidence, detail)

    def not_run(self, drill: str, evidence: str, detail: str = "") -> None:
        self.add(drill, "NOT_RUN", {}, evidence, detail)


def env_for(data: Path, sock: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {
        **os.environ,
        "NONODB_DATA": str(data),
        "NONODB_SOCK": str(sock),
        "NONODB_QUOTA": "",
        "NONODB_CACHE_TTL": "0",
        "PATH": PATH,
    }
    if extra:
        env.update(extra)
    return env


def start_daemon(data: Path, sock: Path, log: Path, extra: dict[str, str] | None = None) -> subprocess.Popen[bytes]:
    data.mkdir(parents=True, exist_ok=True)
    # A SIGKILL leaves the socket path behind. The daemon removes stale sockets
    # on startup in normal operation; keep that behaviour and fail only if it
    # really cannot bind.
    fh = log.open("ab")
    proc = subprocess.Popen(
        [str(DAEMON)],
        env=env_for(data, sock, extra),
        stdout=fh,
        stderr=subprocess.STDOUT,
    )
    deadline = time.monotonic() + 20.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            fh.close()
            raise RuntimeError(f"daemon exited during startup ({proc.returncode}); see {log}")
        if sock.exists():
            # The socket can exist for a moment before the listener accepts.
            try:
                r = raw_exec(sock, {"op": "list_collections"}, timeout=1.0)
                if r[0] == 200:
                    fh.close()
                    return proc
            except Exception:  # noqa: BLE001
                pass
        time.sleep(0.05)
    proc.kill()
    proc.wait(timeout=5)
    fh.close()
    raise RuntimeError(f"daemon socket did not answer: {sock}")


def stop_daemon(proc: subprocess.Popen[bytes], timeout: float = 40.0) -> tuple[int | None, float]:
    started = time.monotonic()
    if proc.poll() is None:
        proc.terminate()
    try:
        code = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        code = proc.wait(timeout=5)
    return code, time.monotonic() - started


def raw_exec(sock: Path, payload: dict[str, Any] | bytes, timeout: float = 60.0) -> tuple[int, bytes]:
    body = payload if isinstance(payload, (bytes, bytearray)) else json.dumps(
        payload, separators=(",", ":")
    ).encode()
    transport = httpx.HTTPTransport(uds=str(sock))
    with httpx.Client(transport=transport, base_url="http://localhost", timeout=timeout) as client:
        resp = client.post(
            "/v1/exec",
            content=body,
            headers={"content-type": "application/json"},
        )
        return resp.status_code, resp.content


def raw_json(sock: Path, payload: dict[str, Any], timeout: float = 60.0) -> tuple[int, dict[str, Any]]:
    status, body = raw_exec(sock, payload, timeout=timeout)
    try:
        return status, json.loads(body)
    except ValueError:
        return status, {"raw": body[:500].decode("utf-8", "replace")}


def rss_kib(pid: int) -> int | None:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except (OSError, ValueError, IndexError):
        return None
    return None


def sample_rss(pid: int) -> int | None:
    # Two reads 20 ms apart, take the second: the first may race a page fault.
    rss_kib(pid)
    time.sleep(0.02)
    return rss_kib(pid)


def shard_files(data: Path, coll: str = "docs") -> list[str]:
    root = data / "default" / coll
    return sorted(p.name for p in root.glob("shard-*") if p.is_dir())


def collection_entry(report: dict[str, Any], name: str) -> dict[str, Any]:
    for entry in report.get("collection_info", []):
        if entry.get("name") == name:
            return entry
    raise AssertionError(f"collection_info has no {name!r}: {report}")


def verify_shard_state(db: NonoDB, coll: str, expected_shards: int) -> dict[str, Any]:
    listed = db.exec({"op": "list_collections"})
    entry = collection_entry(listed, coll)
    health = entry.get("health", {})
    return {
        "sharded": entry.get("sharded"),
        "shard_count": entry.get("shard_count"),
        "catalog_version": entry.get("catalog_version"),
        "health_state": health.get("state"),
        "shards_open": health.get("shards_open"),
        "shards_missing": health.get("shards_missing"),
        "repair_required": health.get("repair_required"),
        "expected_shards": expected_shards,
    }


def lookup_all(db: NonoDB, coll: str, ids: list[str], chunk: int = 500) -> tuple[int, list[str]]:
    collection = db.collection(coll)
    present = 0
    missing: list[str] = []
    for start in range(0, len(ids), chunk):
        values = ids[start : start + chunk]
        rows = collection.lookup("_id", values, projection={"_id": 1})
        for value, row in zip(values, rows):
            if row is None:
                missing.append(value)
            else:
                present += 1
    return present, missing


# ---------------------------------------------------------------------------
# writer child: insert one document at a time, log every acknowledged id
# ---------------------------------------------------------------------------


def writer_child(args: argparse.Namespace) -> int:
    sock = Path(args.writer_sock)
    ack = Path(args.writer_ack)
    error_path = Path(args.writer_error)
    db = NonoDB(str(sock), timeout=60.0, cache_ttl=0.0)
    payload = "w" * args.writer_payload
    try:
        for index in range(args.writer_count):
            doc_id = f"{args.writer_prefix}-{index:08d}"
            try:
                db.collection(args.writer_coll).insert(
                    {"_id": doc_id, "n": index, "payload": payload},
                    durability=args.writer_durability,
                )
            except NonoDBError as exc:
                error_path.write_text(f"{exc.code}: {exc.message}\n")
                return 0
            with ack.open("a", encoding="utf-8") as fh:
                fh.write(doc_id + "\n")
                fh.flush()
                os.fsync(fh.fileno())
    finally:
        db.close()
    return 0


def spawn_writer(
    args: argparse.Namespace,
    sock: Path,
    ack: Path,
    error: Path,
    prefix: str,
    count: int,
    payload: int,
    durability: str = "full",
) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [
            sys.executable,
            str(Path(__file__).resolve()),
            "--writer-child",
            "--writer-sock",
            str(sock),
            "--writer-ack",
            str(ack),
            "--writer-error",
            str(error),
            "--writer-prefix",
            prefix,
            "--writer-count",
            str(count),
            "--writer-payload",
            str(payload),
            "--writer-durability",
            durability,
        ],
        env={**os.environ, "PATH": PATH},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def wait_for_acks(ack: Path, count: int, timeout: float = 120.0) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if ack.exists():
            with ack.open("r", encoding="utf-8") as fh:
                lines = sum(1 for _ in fh)
            if lines >= count:
                return lines
        time.sleep(0.01)
    return 0


def read_acks(ack: Path) -> list[str]:
    if not ack.exists():
        return []
    return [line.strip() for line in ack.read_text(encoding="utf-8").splitlines() if line.strip()]


def wait_child(proc: subprocess.Popen[bytes], timeout: float = 60.0) -> tuple[int | None, bool]:
    try:
        return proc.wait(timeout=timeout), False
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)
        return None, True


# ---------------------------------------------------------------------------
# drills
# ---------------------------------------------------------------------------


def drill_kill9(args: argparse.Namespace, run: Run, tmp: Path) -> None:
    name = "kill9"
    data = tmp / name / "data"
    sock = tmp / name / "nonodb.sock"
    log = tmp / name / "daemon.log"
    ack = tmp / name / "acked.txt"
    werr = tmp / name / "writer-error.txt"
    tmp.joinpath(name).mkdir(parents=True, exist_ok=True)
    proc = None
    writer = None
    try:
        proc = start_daemon(data, sock, log)
        db = NonoDB(str(sock), timeout=60.0, cache_ttl=0.0)
        try:
            db.create_sharded_collection(
                "docs", shards=args.shards, map_size=args.crash_map_size
            )
            db.sync()
        finally:
            db.close()
        writer = spawn_writer(
            args,
            sock,
            ack,
            werr,
            "kill9",
            args.writer_count,
            args.writer_payload,
        )
        got = wait_for_acks(ack, args.kill_after_acks, timeout=120.0)
        if got < args.kill_after_acks:
            raise RuntimeError(f"writer acknowledged only {got} writes before kill")
        os.kill(proc.pid, signal.SIGKILL)
        code = proc.wait(timeout=10)
        wcode, wtimeout = wait_child(writer, timeout=30.0)
        writer = None
        acked = read_acks(ack)
        if not acked:
            raise RuntimeError("no acknowledged writes were recorded")

        # Reopen the same data directory and prove the catalog and every shard
        # are usable again.
        proc = start_daemon(data, sock, log)
        db = NonoDB(str(sock), timeout=60.0, cache_ttl=0.0)
        try:
            state = verify_shard_state(db, "docs", args.shards)
            present, missing = lookup_all(db, "docs", acked)
            total = db.collection("docs").count()
            map_info = db.exec({"op": "map_info"})
            shards = [p.name for p in (data / "default" / "docs").glob("shard-*") if p.is_dir()]
            map_rows = next(
                (c for c in map_info.get("collections", []) if c.get("collection") == "docs"),
                {},
            ).get("shards", [])
            healthy = (
                state["sharded"] is True
                and state["shard_count"] == args.shards
                and state["health_state"] == "ok"
                and state["shards_open"] == args.shards
                and state["shards_missing"] == 0
                and state["repair_required"] is False
                and len(shards) == args.shards
                and len(map_rows) == args.shards
                and not missing
                and present == len(acked)
                and total >= len(acked)
            )
            measured = {
                "acked_before_kill": len(acked),
                "present_after_reopen": present,
                "missing_after_reopen": len(missing),
                "count_after_reopen": total,
                "daemon_exit_code": code,
                "writer_exit_code": wcode,
                "writer_killed_by_parent": wtimeout,
                "writer_error": werr.read_text().strip() if werr.exists() else "",
                "catalog": state,
                "shard_dirs_on_disk": len(shards),
                "map_info_shard_rows": len(map_rows),
            }
            if healthy:
                run.pass_(
                    name,
                    measured,
                    f"kill -9 after {len(acked)} acked writes; reopened {present}/{len(acked)} acked ids, "
                    f"{len(shards)} shard dirs, {len(map_rows)} map rows, count {total}",
                    werr.read_text().strip() if werr.exists() else "",
                )
            else:
                run.fail(name, measured, "crash reopen did not reproduce every acked write/catalog shard")
        finally:
            db.close()
    except Exception as exc:  # noqa: BLE001
        run.fail(name, {"error": repr(exc)}, f"drill failed: {exc}", traceback.format_exc()[-1500:])
    finally:
        if writer is not None and writer.poll() is None:
            writer.kill()
            writer.wait(timeout=5)
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def drill_budget(args: argparse.Namespace, run: Run, tmp: Path) -> None:
    name = "budget"
    data = tmp / name / "data"
    sock = tmp / name / "nonodb.sock"
    log = tmp / name / "daemon.log"
    tmp.joinpath(name).mkdir(parents=True, exist_ok=True)
    proc = None
    try:
        proc = start_daemon(data, sock, log)
        db = NonoDB(str(sock), timeout=120.0, cache_ttl=0.0)
        try:
            budget = args.shard_map_size
            db.create_sharded_collection("docs", shards=args.shards, map_size=budget)
            acked = 0
            warning = None
            failure = None
            failure_status = None
            transport = httpx.HTTPTransport(uds=str(sock))
            with httpx.Client(
                transport=transport, base_url="http://localhost", timeout=120.0
            ) as raw:
                def post(payload_obj: dict[str, Any], timeout: float = 120.0) -> tuple[int, dict[str, Any]]:
                    resp = raw.post(
                        "/v1/exec",
                        content=json.dumps(payload_obj, separators=(",", ":")).encode(),
                        headers={"content-type": "application/json"},
                        timeout=timeout,
                    )
                    try:
                        return resp.status_code, json.loads(resp.content)
                    except ValueError:
                        return resp.status_code, {"raw": resp.content[:500].decode("utf-8", "replace")}

                for index in range(args.budget_max_writes):
                    if index % 25 == 0:
                        _, info = post({"op": "map_info"})
                        warnings = (info.get("result") or {}).get("warnings") or []
                        if warnings and warning is None:
                            warning = warnings[0]
                    # Unique, incompressible payloads: a repeated string is
                    # dictionary-compressed by the columnar bucket and never
                    # reaches the map budget.
                    payload = os.urandom(args.budget_payload // 2).hex()
                    status, body = post(
                        {
                            "op": "insert",
                            "coll": "docs",
                            "doc": {"_id": f"budget-{index:06d}", "payload": payload},
                        }
                    )
                    if status == 200 and body.get("ok") is True:
                        acked += 1
                        continue
                    failure = (body.get("error") or {})
                    failure_status = status
                    break
                if failure is None:
                    raise RuntimeError(
                        f"4 MiB shards did not fill within {args.budget_max_writes} writes"
                    )
                count_after_fill = db.collection("docs").count()

                # A multi-shard batch that hits the full shard must be a typed
                # partial commit (or storage_full when nothing commits), never a
                # short success. Use a size that stays under the 4 MiB body limit.
                batch_size = 120
                batch = [
                    {
                        "_id": f"partial-{i:04d}",
                        "payload": os.urandom(args.budget_payload // 2).hex(),
                    }
                    for i in range(batch_size)
                ]
                batch_status, batch_body = post(
                    {"op": "insert_many", "coll": "docs", "docs": batch}
                )
                batch_result = {"http_status": batch_status, "body": batch_body}
                count_after_batch = db.collection("docs").count()

                # The failed shard must be recoverable online and a retried
                # write must be accepted without a restart.
                resize_status, resized = post(
                    {"op": "resize_map", "size": budget * 8}, timeout=120.0
                )
                retry_ok = False
                try:
                    db.collection("docs").insert(
                        {
                            "_id": f"after-resize-{int(time.time() * 1000)}",
                            "payload": "small",
                        }
                    )
                    retry_ok = True
                except NonoDBError as exc:
                    resized = {"error": repr(exc), "status": resize_status}

            # The failed shard must be recoverable online and a retried write
            # must be accepted without a restart.
            resized = None
            retry_ok = False
            try:
                _, resized = raw_json(
                    sock, {"op": "resize_map", "size": budget * 8}, timeout=120.0
                )
                db.collection("docs").insert(
                    {"_id": "after-resize", "payload": "small"}
                )
                retry_ok = True
            except Exception as exc:  # noqa: BLE001
                resized = {"error": repr(exc)}

            code = failure.get("code")
            batch_error = (batch_result.get("body") or {}).get("error") or {}
            batch_code = batch_error.get("code")
            committed_ids: list[str] = []
            failed_shards: list[Any] = []
            if batch_code == "partial_commit":
                committed = batch_error.get("details") or {}
                committed_ids = [
                    item
                    for written in committed.get("written", [])
                    for item in written.get("ids", [])
                ]
                failed_shards = committed.get("failed_shards", [])
            typed = code == "storage_full" and failure_status == 507
            no_truncation = (
                count_after_fill == acked
                and (
                    batch_code in {"partial_commit", "storage_full"}
                    or batch_result.get("http_status") == 507
                )
                and count_after_batch
                == count_after_fill + len(committed_ids)
            )
            measured = {
                "shard_map_size_bytes": budget,
                "shards": args.shards,
                "acked_writes_before_full": acked,
                "count_after_fill": count_after_fill,
                "warning_seen_before_failure": warning,
                "failure": failure,
                "failure_http_status": failure_status,
                "batch_result": batch_result,
                "batch_error": batch_error,
                "failed_shards": failed_shards,
                "committed_ids": len(committed_ids),
                "count_after_batch": count_after_batch,
                "resize_retry_ok": retry_ok,
                "resize": resized,
            }
            if typed and no_truncation and retry_ok and warning:
                run.pass_(
                    name,
                    measured,
                    f"{budget} B/shard: {acked} acked writes, warning at "
                    f"{warning.get('used_ratio'):.3f} on shard {warning.get('shard')}, typed "
                    f"{code} HTTP {failure_status}, batch {batch_code}, "
                    f"{len(committed_ids)} committed ids audited, resize retry ok",
                    failure.get("message", ""),
                )
            else:
                run.fail(
                    name,
                    measured,
                    "budget drill failed a typed/no-truncation/resize check",
                )
        finally:
            db.close()
    except Exception as exc:  # noqa: BLE001
        run.fail(name, {"error": repr(exc)}, f"drill failed: {exc}", traceback.format_exc()[-1500:])
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def drill_shutdown(args: argparse.Namespace, run: Run, tmp: Path) -> None:
    name = "shutdown"
    data = tmp / name / "data"
    sock = tmp / name / "nonodb.sock"
    log = tmp / name / "daemon.log"
    ack = tmp / name / "acked.txt"
    werr = tmp / name / "writer-error.txt"
    tmp.joinpath(name).mkdir(parents=True, exist_ok=True)
    proc = None
    writer = None
    try:
        proc = start_daemon(data, sock, log)
        db = NonoDB(str(sock), timeout=60.0, cache_ttl=0.0)
        try:
            db.create_sharded_collection(
                "docs", shards=args.shards, map_size=args.crash_map_size
            )
            db.sync()
        finally:
            db.close()
        writer = spawn_writer(
            args,
            sock,
            ack,
            werr,
            "shutdown",
            args.writer_count,
            args.writer_payload,
        )
        got = wait_for_acks(ack, args.shutdown_after_acks, timeout=120.0)
        if got < args.shutdown_after_acks:
            raise RuntimeError(f"writer acknowledged only {got} writes before SIGTERM")
        # Stop signal goes to the daemon only; the writer stays alive until its
        # connection breaks, which is exactly the "no hung writer" check.
        code, elapsed = stop_daemon(proc, timeout=args.drain_timeout + 10.0)
        proc = None
        wcode, wtimeout = wait_child(writer, timeout=30.0)
        writer = None
        acked = read_acks(ack)
        log_text = log.read_text(errors="replace") if log.exists() else ""
        drained = "writer drained" in log_text or "writer drain timed out" not in log_text
        timed_out = "writer drain timed out" in log_text or "graceful drain timed out" in log_text

        proc = start_daemon(data, sock, log)
        db = NonoDB(str(sock), timeout=60.0, cache_ttl=0.0)
        try:
            state = verify_shard_state(db, "docs", args.shards)
            present, missing = lookup_all(db, "docs", acked)
            total = db.collection("docs").count()
            map_info = db.exec({"op": "map_info"})
            map_rows = next(
                (c for c in map_info.get("collections", []) if c.get("collection") == "docs"),
                {},
            ).get("shards", [])
            measured = {
                "drain_timeout_seconds": args.drain_timeout,
                "shutdown_elapsed_seconds": round(elapsed, 3),
                "shutdown_exit_code": code,
                "writer_exit_code": wcode,
                "writer_killed_by_parent": wtimeout,
                "writer_error": werr.read_text().strip() if werr.exists() else "",
                "acked_before_shutdown": len(acked),
                "present_after_reopen": present,
                "missing_after_reopen": len(missing),
                "count_after_reopen": total,
                "catalog": state,
                "map_info_shard_rows": len(map_rows),
                "log_writer_drained": drained,
                "log_timed_out": timed_out,
            }
            ok = (
                elapsed <= args.drain_timeout
                and code in (0, -signal.SIGTERM)
                and not wtimeout
                and not timed_out
                and not missing
                and present == len(acked)
                and state["health_state"] == "ok"
                and state["shards_open"] == args.shards
                and state["shards_missing"] == 0
                and len(map_rows) == args.shards
            )
            if ok:
                run.pass_(
                    name,
                    measured,
                    f"SIGTERM under live writes exited in {elapsed:.3f}s <= {args.drain_timeout}s; "
                    f"reopened {present}/{len(acked)} acked ids and {state['shards_open']} shards",
                    "writer drained" if drained else "",
                )
            else:
                run.fail(name, measured, "shutdown was not bounded/clean or reopen lost acked writes")
        finally:
            db.close()
    except Exception as exc:  # noqa: BLE001
        run.fail(name, {"error": repr(exc)}, f"drill failed: {exc}", traceback.format_exc()[-1500:])
    finally:
        if writer is not None and writer.poll() is None:
            writer.kill()
            writer.wait(timeout=5)
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def exact_body(coll: str, target: int) -> bytes:
    """Build a valid insert_many body whose serialized length is exactly target."""
    docs = [
        {"_id": f"body-{index}", "payload": "x" * 500_000}
        for index in range(8)
    ]

    def encode() -> bytes:
        return json.dumps(
            {"op": "insert_many", "coll": coll, "docs": docs},
            separators=(",", ":"),
        ).encode()

    body = encode()
    delta = target - len(body)
    # Move the difference into the first payload; 8 x 500 kB leaves >500 kB of
    # room under the 1 MiB per-document limit in both directions.
    docs[0]["payload"] = "x" * (len(docs[0]["payload"]) + delta)
    body = encode()
    assert len(body) == target, (len(body), target)
    assert all(len(doc["payload"]) < MIB for doc in docs)
    return body


def drill_body_limit(args: argparse.Namespace, run: Run, tmp: Path) -> None:
    name = "body_limit"
    data = tmp / name / "data"
    sock = tmp / name / "nonodb.sock"
    log = tmp / name / "daemon.log"
    tmp.joinpath(name).mkdir(parents=True, exist_ok=True)
    proc = None
    try:
        proc = start_daemon(data, sock, log)
        db = NonoDB(str(sock), timeout=120.0, cache_ttl=0.0)
        try:
            db.create_sharded_collection(
                "docs", shards=args.shards, map_size=args.crash_map_size
            )
            before = db.collection("docs").count()
            accepted_body = exact_body("docs", 4 * MIB)
            status_ok, resp_ok = raw_exec(sock, accepted_body, timeout=120.0)
            body_ok = json.loads(resp_ok) if resp_ok else {}
            after_ok = db.collection("docs").count()
            rejected_body = exact_body("docs", 4 * MIB + 1)
            status_bad, resp_bad = raw_exec(sock, rejected_body, timeout=120.0)
            after_bad = db.collection("docs").count()
            measured = {
                "accepted_request_bytes": len(accepted_body),
                "accepted_http_status": status_ok,
                "accepted_ok": body_ok.get("ok"),
                "accepted_inserted": len((body_ok.get("result") or {}).get("inserted_ids") or []),
                "count_after_accepted": after_ok,
                "rejected_request_bytes": len(rejected_body),
                "rejected_http_status": status_bad,
                "rejected_body": resp_bad[:300].decode("utf-8", "replace"),
                "count_after_rejected": after_bad,
            }
            if (
                status_ok == 200
                and body_ok.get("ok") is True
                and after_ok == before + 8
                and status_bad == 413
                and after_bad == after_ok
            ):
                run.pass_(
                    name,
                    measured,
                    f"4 MiB body accepted (8 docs, HTTP 200), +1 byte rejected HTTP 413, "
                    f"count {before}->{after_ok}->{after_bad}",
                )
            else:
                run.fail(name, measured, "body limit did not behave as documented")
        finally:
            db.close()
    except Exception as exc:  # noqa: BLE001
        run.fail(name, {"error": repr(exc)}, f"drill failed: {exc}", traceback.format_exc()[-1500:])
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def index_child(args: argparse.Namespace) -> int:
    db = NonoDB(str(Path(args.index_sock)), timeout=3600.0, cache_ttl=0.0)
    try:
        db.collection(args.index_coll).create_index(args.index_field)
    finally:
        db.close()
    return 0


def drill_rss(args: argparse.Namespace, run: Run, tmp: Path) -> None:
    name = "rss"
    tmp.joinpath(name).mkdir(parents=True, exist_ok=True)
    proc = None
    proc32 = None
    samples: dict[str, Any] = {"method": "VmRSS from /proc/<pid>/status, KiB"}
    try:
        # ---- ten-shard fixture: idle and after a full scan ----------------
        data = tmp / name / "data10"
        sock = tmp / name / "nonodb10.sock"
        log = tmp / name / "daemon10.log"
        proc = start_daemon(data, sock, log)
        db = NonoDB(str(sock), timeout=300.0, cache_ttl=0.0)
        try:
            samples["baseline_no_shards_kib"] = sample_rss(proc.pid)
            db.create_sharded_collection("docs", shards=10, map_size=args.crash_map_size)
            docs = [
                {"_id": f"rss-{i:06d}", "g": i % 100, "payload": "r" * 200}
                for i in range(args.rss_docs)
            ]
            db.collection("docs").insert_many(docs, durability="full")
            db.sync()
            samples["open_10_shards_idle_kib"] = sample_rss(proc.pid)
            rows = db.collection("docs").find({}, limit=args.rss_docs)
            samples["open_10_shards_after_full_scan_kib"] = sample_rss(proc.pid)
            samples["documents_10_shards"] = args.rss_docs
            samples["scan_rows"] = len(rows)
        finally:
            db.close()
        stop_daemon(proc, timeout=45.0)
        proc = None

        # ---- thirty-two-shard fixture: idle and peak during backfill ------
        data32 = tmp / name / "data32"
        sock32 = tmp / name / "nonodb32.sock"
        log32 = tmp / name / "daemon32.log"
        proc32 = start_daemon(data32, sock32, log32)
        db32 = NonoDB(str(sock32), timeout=300.0, cache_ttl=0.0)
        try:
            samples["baseline_before_32_shards_kib"] = sample_rss(proc32.pid)
            db32.create_sharded_collection("docs32", shards=32, map_size=args.crash_map_size)
            db32.collection("docs32").insert_many(
                [
                    {"_id": f"rss32-{i:06d}", "g": i % 50, "payload": "s" * 200}
                    for i in range(args.rss_backfill_docs)
                ],
                durability="full",
            )
            db32.sync()
            samples["open_32_shards_idle_kib"] = sample_rss(proc32.pid)
            samples["documents_32_shards"] = args.rss_backfill_docs

            # A parallel index build on the 32-shard collection is the peak
            # row. Sample the daemon RSS in this process while the build runs in
            # a child so the value is not hidden by the client thread.
            child = subprocess.Popen(
                [
                    sys.executable,
                    str(Path(__file__).resolve()),
                    "--index-child",
                    "--index-sock",
                    str(sock32),
                    "--index-coll",
                    "docs32",
                    "--index-field",
                    "g",
                ],
                env={**os.environ, "PATH": PATH},
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            peak = sample_rss(proc32.pid)
            started = time.monotonic()
            while child.poll() is None and time.monotonic() - started < 600:
                value = sample_rss(proc32.pid)
                if value is not None:
                    peak = max(peak or 0, value)
                time.sleep(0.02)
            child_code = child.wait(timeout=5)
            samples["open_32_shards_backfill_peak_kib"] = peak
            samples["backfill_exit_code"] = child_code
        finally:
            db32.close()
        stop_daemon(proc32, timeout=45.0)
        proc32 = None

        required = [
            "baseline_no_shards_kib",
            "open_10_shards_idle_kib",
            "open_10_shards_after_full_scan_kib",
            "baseline_before_32_shards_kib",
            "open_32_shards_idle_kib",
            "open_32_shards_backfill_peak_kib",
        ]
        if any(samples.get(key) is None for key in required):
            run.not_run(name, "RSS could not be read from /proc on this host", json.dumps(samples))
        elif samples.get("backfill_exit_code") != 0:
            run.fail(
                name,
                samples,
                f"index backfill child exited {samples.get('backfill_exit_code')}, peak row is not a completed backfill",
            )
        else:
            run.pass_(
                name,
                samples,
                "RSS rows measured: 0 shards "
                f"{samples['baseline_no_shards_kib']} KiB; 10 shards idle "
                f"{samples['open_10_shards_idle_kib']} KiB, after full scan "
                f"{samples['open_10_shards_after_full_scan_kib']} KiB; 32 shards idle "
                f"{samples['open_32_shards_idle_kib']} KiB, backfill peak "
                f"{samples['open_32_shards_backfill_peak_kib']} KiB",
            )
    except Exception as exc:  # noqa: BLE001
        run.fail(name, {"error": repr(exc)}, f"drill failed: {exc}", traceback.format_exc()[-1500:])
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        if proc32 is not None and proc32.poll() is None:
            proc32.kill()
            proc32.wait(timeout=5)


def write_summary(out: Path, run: Run, args: argparse.Namespace) -> None:
    out.mkdir(parents=True, exist_ok=True)
    doc = {
        "task": "T26",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "daemon": str(DAEMON),
        "daemon_sha256": __import__("hashlib").sha256(DAEMON.read_bytes()).hexdigest()
        if DAEMON.is_file()
        else None,
        "args": vars(args),
        "rows": [row.__dict__ for row in run.rows],
        "notes": run.notes,
        "counts": {
            status: sum(1 for row in run.rows if row.status == status)
            for status in ("PASS", "FAIL", "NOT_RUN")
        },
    }
    (out / "t26-durability-drills.json").write_text(json.dumps(doc, indent=2) + "\n")
    lines = [
        "# T26 durability and limits drills",
        "",
        f"Generated: {doc['generated_at']}  ",
        f"Daemon: `{DAEMON}`  ",
        f"Daemon SHA-256: `{doc['daemon_sha256']}`",
        "",
        "| Drill | Status | Measured |",
        "|---|---|---|",
    ]
    for row in run.rows:
        measured = json.dumps(row.measured, sort_keys=True, separators=(",", ":"))
        if len(measured) > 900:
            measured = measured[:897] + "..."
        lines.append(f"| {row.drill} | {row.status} | `{measured}` |")
    if run.notes:
        lines += ["", "## Notes", ""] + [f"- {note}" for note in run.notes]
    (out / "t26-durability-drills.md").write_text("\n".join(lines) + "\n")


def main() -> int:
    global DAEMON
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default=str(ROOT / "data/t26"))
    parser.add_argument("--daemon", default=str(DAEMON))
    parser.add_argument("--shards", type=int, default=10)
    parser.add_argument("--only", default="", help="comma-separated drills: kill9,budget,shutdown,body_limit,rss")
    parser.add_argument("--crash-map-size", type=int, default=64 * MIB)
    parser.add_argument("--shard-map-size", type=int, default=4 * MIB)
    parser.add_argument("--budget-payload", type=int, default=24_000, help="raw random bytes per doc (hex doubles it)")
    parser.add_argument("--budget-max-writes", type=int, default=6000)
    parser.add_argument("--writer-count", type=int, default=200_000)
    parser.add_argument("--writer-payload", type=int, default=256)
    parser.add_argument("--kill-after-acks", type=int, default=200)
    parser.add_argument("--shutdown-after-acks", type=int, default=200)
    parser.add_argument("--drain-timeout", type=int, default=30)
    parser.add_argument("--rss-docs", type=int, default=10_000)
    parser.add_argument("--rss-backfill-docs", type=int, default=8_000)
    # writer child options (not part of the public surface)
    parser.add_argument("--writer-child", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--writer-sock", default="", help=argparse.SUPPRESS)
    parser.add_argument("--writer-ack", default="", help=argparse.SUPPRESS)
    parser.add_argument("--writer-error", default="", help=argparse.SUPPRESS)
    parser.add_argument("--writer-prefix", default="w", help=argparse.SUPPRESS)
    parser.add_argument("--writer-coll", default="docs", help=argparse.SUPPRESS)
    parser.add_argument("--writer-durability", default="full", help=argparse.SUPPRESS)
    parser.add_argument("--index-child", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--index-sock", default="", help=argparse.SUPPRESS)
    parser.add_argument("--index-coll", default="docs32", help=argparse.SUPPRESS)
    parser.add_argument("--index-field", default="g", help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.daemon:
        DAEMON = Path(args.daemon)
    if args.writer_child:
        return writer_child(args)
    if args.index_child:
        return index_child(args)

    if not DAEMON.is_file():
        print(f"missing daemon binary: {DAEMON}", file=sys.stderr)
        return 2

    out = Path(args.out)
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-t26-"))
    run = Run()
    run.notes.append(f"temporary fixture root: {tmp}")
    selected = {part.strip() for part in args.only.split(",") if part.strip()}
    drills = [
        ("kill9", drill_kill9),
        ("budget", drill_budget),
        ("shutdown", drill_shutdown),
        ("body_limit", drill_body_limit),
        ("rss", drill_rss),
    ]
    try:
        for name, fn in drills:
            if selected and name not in selected:
                continue
            print(f"=== {name}")
            fn(args, run, tmp)
    finally:
        write_summary(out, run, args)
        if not os.environ.get("T26_KEEP_TMP"):
            shutil.rmtree(tmp, ignore_errors=True)
        else:
            print(f"kept temporary fixture: {tmp}")

    counts = {status: sum(1 for row in run.rows if row.status == status) for status in ("PASS", "FAIL", "NOT_RUN")}
    print(
        f"T26 drills: {counts['PASS']} PASS, {counts['FAIL']} FAIL, "
        f"{counts['NOT_RUN']} NOT_RUN; wrote {out / 't26-durability-drills.json'}"
    )
    return 0 if counts["FAIL"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
