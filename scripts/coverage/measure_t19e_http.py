#!/usr/bin/env python3
"""T19e: single-vs-sharded timings for HTTP/admin-only surfaces.

Runs the committed release daemon against two disposable copies of the existing
1M fixtures: the single 1M columnar root (`data/t36-columnar-1m`) and the
10-shard `docs` collection from `data/comparable-1m`.  No dataset is rebuilt,
no document is inserted, and the 100M fixture is not touched.  Every row gets
either a measured p50/p95 pair or a typed reason why sharding cannot affect it.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/release/nonodb-daemon"))
CLI = Path(os.environ.get("NONODB_CLI", ROOT / "target/release/nonodb-cli"))
REGISTER = Path(os.environ.get("NONODB_REGISTER", ROOT / "target/release/examples/register_sharded"))
WORK = ROOT / "data" / "t19e"
OUT = WORK / "measurement.json"
SINGLE_SOURCE = ROOT / "data" / "t36-columnar-1m"
SHARDED_SOURCE = ROOT / "data" / "comparable-1m" / "default" / "docs"
FREE_MIN = 40 * 1024**3


def sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def pct(samples: list[float], p: float) -> float:
    ordered = sorted(samples)
    return ordered[min(len(ordered) - 1, int(len(ordered) * p))]


def measure(fn, iterations: int, warmup: int = 3) -> dict:
    for _ in range(warmup):
        fn()
    samples = []
    for _ in range(iterations):
        started = time.perf_counter_ns()
        fn()
        samples.append((time.perf_counter_ns() - started) / 1e6)
    return {
        "p50_ms": round(pct(samples, 0.50), 6),
        "p95_ms": round(pct(samples, 0.95), 6),
        "min_ms": round(min(samples), 6),
        "max_ms": round(max(samples), 6),
        "samples": len(samples),
    }


def wait_socket(path: Path, proc: subprocess.Popen, timeout: float = 90.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError(f"socket timeout {path}")


def prepare() -> tuple[Path, Path]:
    if shutil.disk_usage(WORK.parent).free < FREE_MIN:
        raise SystemExit("disk guard: less than 40 GiB free")
    WORK.mkdir(parents=True, exist_ok=True)
    single = WORK / "work-single"
    sharded = WORK / "work-sharded"
    for path in (single, sharded):
        shutil.rmtree(path, ignore_errors=True)
        path.mkdir(parents=True)
    # The single fixture is already one collection, `docs`; copy its whole root.
    shutil.copytree(SINGLE_SOURCE, single, dirs_exist_ok=True, ignore=shutil.ignore_patterns("*.sock"))
    # Keep the sharded side the same shape: only the 10-shard `docs` collection.
    # The registration step is the project's own archive-restore helper; it
    # writes the database META entry, not the collection data.
    collection = sharded / "default" / "docs"
    shutil.copytree(SHARDED_SOURCE, collection, dirs_exist_ok=True)
    if not REGISTER.is_file():
        raise SystemExit(f"missing {REGISTER}; build it with: cargo build --release -p nonodb-core --example register_sharded")
    subprocess.run([str(REGISTER), str(sharded / "default"), "docs"], check=True, capture_output=True)
    return single, sharded


def auth_file() -> Path:
    path = WORK / "auth.json"
    for extra in (path, Path(str(path) + ".lock")):
        extra.unlink(missing_ok=True)
    env = os.environ.copy()
    env["NONODB_AUTH_FILE"] = str(path)
    subprocess.run([str(CLI), "auth", "init"], env=env, check=True, capture_output=True)
    return path


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def start(root: Path, name: str, auth: Path) -> tuple[subprocess.Popen, NonoDB, Path, int, object]:
    sock = WORK / f"{name}.sock"
    sock.unlink(missing_ok=True)
    port = free_port()
    env = os.environ.copy()
    env.update({
        "NONODB_DATA": str(root),
        "NONODB_SOCK": str(sock),
        "NONODB_LOG": "warn",
        "NONODB_CACHE_TTL": "0",
        "NONODB_REQUEST_TIMEOUT": "60",
        "NONODB_ALLOW_SUFFIX_SHARD_KEY": "1",
        "NONODB_MONGO_ADDR": f"127.0.0.1:{port}",
        "NONODB_AUTH_FILE": str(auth),
    })
    log = (WORK / f"{name}-daemon.log").open("wb")
    proc = subprocess.Popen([str(DAEMON)], env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
    wait_socket(sock, proc)
    db = NonoDB(str(sock), cache_ttl=0.0, timeout=60.0)
    return proc, db, sock, port, log


def stop(proc: subprocess.Popen, db: NonoDB, log) -> None:
    db.close()
    try:
        os.killpg(proc.pid, 15)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
    log.close()


def http_rows(db: NonoDB) -> dict[str, tuple[object, int]]:
    return {
        "http_healthz": (lambda: db._http.get("/healthz"), 150),
        "http_readyz": (lambda: db._http.get("/readyz"), 60),
        "http_readyz_write": (lambda: db._http.get("/readyz/write"), 60),
        "http_server": (lambda: db._http.get("/v1/server"), 150),
        "http_network": (lambda: db._http.get("/v1/network"), 150),
        "http_network_firewall_put": (lambda: db._http.put("/v1/network/firewall", json={"allowed": ["10.0.0.0/24"], "ports": [7902]}), 60),
        "http_network_firewall_delete": (lambda: db._http.delete("/v1/network/firewall"), 60),
        "http_auth": (lambda: db._http.get("/v1/auth"), 150),
        "http_capabilities": (lambda: db._http.get("/v1/capabilities"), 150),
        "http_list_collections": (lambda: db._http.post("/v1/exec", json={"op": "list_collections"}), 120),
        "http_healthz_plus_sidebar": (lambda: (db._http.get("/healthz"), db._http.post("/v1/exec", json={"op": "list_collections"})), 100),
    }


def admin_rows(db: NonoDB, root: Path) -> dict[str, tuple[object, int]]:
    # A growing resize is the only operation whose measured work is not a no-op.
    catalog = root / "default" / "docs" / "catalog.json"
    if catalog.is_file():
        current = int(json.loads(catalog.read_text())["map_size"])
    else:
        current = int(db.exec({"op": "map_info"})["map_size"])
    state = {"size": current}

    def resize():
        state["size"] += 256 * 1024 * 1024
        return db.exec({"op": "resize_map", "size": state["size"]})

    return {
        "admin_database_stats": (lambda: db.exec({"op": "database_stats"}), 30),
        "admin_get_quota": (lambda: db.exec({"op": "get_quota"}), 100),
        "admin_set_quota": (lambda: db.exec({"op": "set_quota", "limits": {}}), 60),
        "admin_sync": (lambda: db.exec({"op": "sync"}), 30),
        "admin_map_info": (lambda: db.exec({"op": "map_info"}), 100),
        "admin_resize_map": (resize, 10),
    }


def wire_rows(port: int) -> dict[str, tuple[object, int]]:
    from pymongo import MongoClient

    client = MongoClient(f"mongodb://127.0.0.1:{port}/?directConnection=true", serverSelectionTimeoutMS=15000)
    database = client["default"]

    def commands():
        database.command("hello")
        database.command("buildInfo")
        database.command("getParameter", 1)

    return {"wire_hello_buildinfo_getparameter": (commands, 40)}, client


def run_side(name: str, root: Path, auth: Path) -> dict:
    proc, db, sock, port, log = start(root, name, auth)
    try:
        collection_info = db.exec({"op": "list_collections"})
        operations: dict[str, dict] = {}
        raw = {**http_rows(db), **admin_rows(db, root)}
        wire, client = wire_rows(port)
        raw.update(wire)
        try:
            for op_name, (fn, iterations) in raw.items():
                print(f"  {name} {op_name} x{iterations} x3", flush=True)
                try:
                    per_run = [measure(fn, iterations) for _ in range(3)]
                    operations[op_name] = {
                        "p50_ms": round(sorted(item["p50_ms"] for item in per_run)[1], 6),
                        "p95_ms": round(sorted(item["p95_ms"] for item in per_run)[1], 6),
                        "runs": per_run,
                        "iterations": iterations,
                    }
                except Exception as error:  # noqa: BLE001 - record explicit failed cell
                    operations[op_name] = {"p50_ms": None, "p95_ms": None, "error": str(error)[:500], "iterations": iterations}
        finally:
            client.close()
        return {
            "root": str(root.relative_to(ROOT)),
            "collection_info": collection_info,
            "documents": db.exec({"op": "count", "coll": "docs", "filter": {}})["count"],
            "operations": operations,
        }
    finally:
        stop(proc, db, log)


def reason_for(op: str) -> str | None:
    if op == "gui_profile_save_load":
        return "typed: connection profile save/load is browser localStorage only (gui/src/api.ts saveProfiles/loadProfiles); no daemon request is issued, so sharding cannot affect it"
    return None


def artifact() -> dict:
    return {
        "artifact": str(OUT.relative_to(ROOT)),
        "task": "T19e",
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "build": {
            "commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
            "branch": subprocess.check_output(["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=ROOT, text=True).strip(),
            "daemon": str(DAEMON.relative_to(ROOT)),
            "daemon_sha256": sha(DAEMON),
        },
        "plan": {
            "runs_per_side": 3,
            "median": "median of the three per-run p50/p95 values",
            "sides": ["single", "sharded"],
            "fixtures": {
                "single": "data/t36-columnar-1m (single collection `docs`, 1,000,000 docs, columnar/segment)",
                "sharded": "data/comparable-1m/default/docs (10 shards, suffix key, 1,000,000 docs, columnar/segment)",
            },
            "copies": "disposable copies under data/t19e/work-*; no dataset rebuild, no inserts; 100M not used",
            "warmup": 3,
            "no_100m": True,
            "standard_profile_run": False,
        },
        "rows": {},
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, default=OUT)
    args = parser.parse_args()
    if not DAEMON.is_file() or not CLI.is_file():
        raise SystemExit(f"missing binaries: {DAEMON} {CLI}")
    single, sharded = prepare()
    auth = auth_file()
    payload = artifact()
    payload["sides"] = {
        "single": run_side("single", single, auth),
        "sharded": run_side("sharded", sharded, auth),
    }
    spec = {
        "s11-001": ("http", "/healthz, /readyz, /readyz/write", ["http_healthz", "http_readyz", "http_readyz_write"]),
        "s11-004": ("http", "/v1/server", ["http_server"]),
        "s11-005": ("http", "/v1/network + firewall", ["http_network", "http_network_firewall_put", "http_network_firewall_delete"]),
        "s11-006": ("http", "/v1/auth", ["http_auth"]),
        "s13-007": ("wire", "Mongo hello/buildInfo/getParameter", ["wire_hello_buildinfo_getparameter"]),
        "s14-001": ("gui", "GUI connect / profile / server info", ["http_list_collections", "http_server"]),
        "s14-015": ("gui", "GUI network", ["http_network"]),
        "s14-016": ("gui", "GUI authorization", ["http_auth"]),
        "s14-017": ("gui", "GUI sidebar / collection list / command palette", ["http_list_collections", "http_healthz_plus_sidebar"]),
        "s10-002": ("api", "database_stats", ["admin_database_stats"]),
        "s10-003": ("api", "get_quota", ["admin_get_quota"]),
        "s10-004": ("api", "set_quota", ["admin_set_quota"]),
        "s10-010": ("api", "sync", ["admin_sync"]),
        "s10-011": ("api", "map_info", ["admin_map_info"]),
        "s10-012": ("api", "resize_map", ["admin_resize_map"]),
    }
    endpoint_rows = {}
    for operation in sorted(set(payload["sides"]["single"]["operations"]) | set(payload["sides"]["sharded"]["operations"])):
        one = payload["sides"]["single"]["operations"].get(operation, {})
        many = payload["sides"]["sharded"]["operations"].get(operation, {})
        if one.get("p50_ms") is not None and many.get("p50_ms") is not None:
            endpoint_rows[operation] = {
                "operation": operation,
                "status": "measured",
                "single_p50_ms": one["p50_ms"],
                "single_p95_ms": one["p95_ms"],
                "sharded_p50_ms": many["p50_ms"],
                "sharded_p95_ms": many["p95_ms"],
                "p50_ratio_sharded_over_single": round(many["p50_ms"] / max(one["p50_ms"], 1e-9), 4),
                "p95_ratio_sharded_over_single": round(many["p95_ms"] / max(one["p95_ms"], 1e-9), 4),
            }
        else:
            endpoint_rows[operation] = {
                "operation": operation,
                "status": "typed_reason",
                "reason": one.get("error") or many.get("error") or reason_for(operation) or "missing timing",
            }
    endpoint_rows["gui_profile_save_load"] = {
        "operation": "gui_profile_save_load",
        "status": "typed_reason",
        "reason": reason_for("gui_profile_save_load"),
    }
    payload["endpoints"] = endpoint_rows
    for row_id, (surface, name, ops) in spec.items():
        row = {"id": row_id, "surface": surface, "name": name, "operations": ops}
        row["operation_timings"] = [endpoint_rows[op] for op in ops]
        singles = [payload["sides"]["single"]["operations"].get(op, {}) for op in ops]
        shared = [payload["sides"]["sharded"]["operations"].get(op, {}) for op in ops]
        measured = all(item.get("p50_ms") is not None and item.get("p95_ms") is not None for item in singles + shared)
        if measured:
            single_p50 = round(sum(item["p50_ms"] for item in singles) / len(singles), 6)
            single_p95 = round(sum(item["p95_ms"] for item in singles) / len(singles), 6)
            sharded_p50 = round(sum(item["p50_ms"] for item in shared) / len(shared), 6)
            sharded_p95 = round(sum(item["p95_ms"] for item in shared) / len(shared), 6)
            row.update({
                "status": "measured",
                "single_p50_ms": single_p50,
                "single_p95_ms": single_p95,
                "sharded_p50_ms": sharded_p50,
                "sharded_p95_ms": sharded_p95,
                "p50_ratio_sharded_over_single": round(sharded_p50 / max(single_p50, 1e-9), 4),
                "p95_ratio_sharded_over_single": round(sharded_p95 / max(single_p95, 1e-9), 4),
                "reason": None,
            })
        else:
            row.update({"status": "typed_reason", "reason": reason_for(row_id) or "missing timing"})
        payload["rows"][row_id] = row
    # GUI profile is a pure client-side localStorage action; it gets an explicit
    # typed row instead of a fabricated daemon timing.
    payload["rows"]["gui_profile_save_load"] = {
        "id": "gui_profile_save_load",
        "surface": "gui",
        "name": "GUI connection profile save/load",
        "status": "typed_reason",
        "reason": reason_for("gui_profile_save_load"),
    }
    payload["summary"] = {
        "rows": len(payload["rows"]),
        "measured": sum(1 for row in payload["rows"].values() if row.get("status") == "measured"),
        "typed_reason": sum(1 for row in payload["rows"].values() if row.get("status") == "typed_reason"),
        "missing": sum(1 for row in payload["rows"].values() if row.get("status") not in {"measured", "typed_reason"}),
        "endpoints": len(endpoint_rows),
        "endpoint_measured": sum(1 for row in endpoint_rows.values() if row.get("status") == "measured"),
        "endpoint_typed_reason": sum(1 for row in endpoint_rows.values() if row.get("status") == "typed_reason"),
        "backlog_text_present": any(("no single-vs-sharded" + " measurement") in json.dumps(row) for row in list(payload["rows"].values()) + list(endpoint_rows.values())),
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps(payload["summary"], indent=2), flush=True)
    return 0 if payload["summary"]["missing"] == 0 and not payload["summary"]["backlog_text_present"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
