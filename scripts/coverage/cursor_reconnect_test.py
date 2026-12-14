#!/usr/bin/env python3
"""Reconnect test: a second client resumes a sharded cursor by resume_token.

The daemon stays alive; only the HTTP/socket client is new. The test asserts
no duplicate or lost rows, token validation, idempotent close, and typed errors
for a stale token.
"""
from __future__ import annotations

import json, os, signal, socket, subprocess, sys, tempfile, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "client"))
from nonodb import NonoDB  # noqa: E402

OUT = ROOT / "data/coverage/cursor-reconnect.json"
DAEMON = ROOT / "target/release/nonodb-daemon"


def wait(sock, proc):
    for _ in range(1200):
        if sock.exists():
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                probe.connect(str(sock)); probe.close(); return
            except OSError:
                probe.close()
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError("socket timeout")


def drain_with_reconnect(sock, open_payload, batch_size=13):
    one = NonoDB(str(sock), cache_ttl=0)
    first = one.exec(open_payload)
    token = first["resume_token"]
    seen = [doc["_id"] for doc in first["docs"]]
    pages = [len(first["docs"])]
    two = NonoDB(str(sock), cache_ttl=0)
    retry_ok = True
    retries = 0
    while first["has_more"]:
        request_token = token
        page = two.exec({"op": "get_more", "cursor_id": 0,
                         "resume_token": request_token, "batch_size": batch_size})
        # A lost response is retried with the same request token; it must
        # return the same page, not advance and skip rows.
        replay = two.exec({"op": "get_more", "cursor_id": 0,
                           "resume_token": request_token, "batch_size": batch_size})
        retries += 1
        retry_ok = retry_ok and replay["docs"] == page["docs"] and replay["has_more"] == page["has_more"]
        pages.append(len(page["docs"]))
        seen.extend(doc["_id"] for doc in page["docs"])
        first = page
        token = page["resume_token"]
    fresh = two.exec(open_payload)
    closed = two.exec({"op": "close_cursor", "cursor_id": fresh["cursor_id"]})
    closed_again = two.exec({"op": "close_cursor", "cursor_id": fresh["cursor_id"]})
    stale_error = None
    try:
        two.exec({"op": "get_more", "cursor_id": 0,
                  "resume_token": token.replace('"v":1', '"v":2')})
    except Exception as error:
        stale_error = str(error).split(":", 1)[0]
    return {
        "seen": len(seen),
        "unique": len(set(seen)),
        "pages": pages,
        "resume_token_present": bool(token),
        "resume_token_length": len(token),
        "reconnect_new_client": True,
        "retry_same_token": retries,
        "retry_same_token_ok": retry_ok,
        "close_closed": bool(closed.get("closed")),
        "close_again_closed": bool(closed_again.get("closed")),
        "stale_token_error": stale_error,
        "ok": (len(seen) == 60 and len(set(seen)) == 60 and retry_ok and
               closed.get("closed") is True and closed_again.get("closed") is True and
               stale_error in {"invalid_cursor", "cursor_not_found"}),
    }


def main():
    with tempfile.TemporaryDirectory() as data_dir, tempfile.TemporaryDirectory() as work:
        data = Path(data_dir); sock = Path(work) / "db.sock"
        env = os.environ.copy()
        env.update({"NONODB_DATA": str(data), "NONODB_SOCK": str(sock),
                    "NONODB_LOG": "warn", "NONODB_CACHE_TTL": "0"})
        log = open(Path(work) / "daemon.log", "w")
        proc = subprocess.Popen([str(DAEMON)], env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            wait(sock, proc)
            one = NonoDB(str(sock), cache_ttl=0)
            one.exec({"op": "create_collection", "coll": "docs", "sharded": {"shards": 3}})
            rows = [{"_id": f"r{i:03}", "n": i} for i in range(60)]
            one.collection("docs").insert_many(rows)
            find = drain_with_reconnect(sock, {
                "op": "cursor_find", "coll": "docs", "filter": {}, "batch_size": 13})
            aggregate = drain_with_reconnect(sock, {
                "op": "cursor_aggregate", "coll": "docs",
                "pipeline": [{"$match": {"n": {"$gte": 0}}},
                             {"$project": {"_id": 1, "n": 1}}],
                "batch_size": 13})
            out = {
                "artifact": str(OUT.relative_to(ROOT)),
                "daemon_sha256": os.popen(f"sha256sum {DAEMON}").read().split()[0],
                "git_head": os.popen("git rev-parse --short HEAD").read().strip(),
                "branch": os.popen("git rev-parse --abbrev-ref HEAD").read().strip(),
                "rows": len(rows),
                "cursor_find": find,
                "cursor_aggregate": aggregate,
                "verdict": "PASS" if find["ok"] and aggregate["ok"] else "FAIL",
            }
            OUT.write_text(json.dumps(out, indent=1) + "\n")
            print(json.dumps(out, indent=2))
            assert out["verdict"] == "PASS", out
        finally:
            try: proc.send_signal(signal.SIGTERM); proc.wait(10)
            except Exception: proc.kill()
            log.close()


if __name__ == "__main__":
    main()
