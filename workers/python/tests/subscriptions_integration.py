"""Real-daemon integration tests for the external subscription worker.

Run explicitly (the fast unittest discovery deliberately excludes it):

    python3 workers/python/tests/subscriptions_integration.py

It starts ``target/debug/nonodb-daemon`` with temporary data, creates one-shard
and four-shard logical collections, and exercises the whole rule lifecycle plus
the worker's filter, count, aggregation, once, restart/replay and delete
semantics.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "client"))
sys.path.insert(0, str(ROOT / "workers" / "python"))

from nonodb import NonoDB  # noqa: E402
from nonodb_worker import SubscriptionWorker  # noqa: E402


class Daemon:
    def __init__(self) -> None:
        self.temp = Path(tempfile.mkdtemp(prefix="nonodb-subs-it-"))
        self.socket = self.temp / "nonodb.sock"
        self.log = self.temp / "daemon.log"
        binary = Path(os.environ.get("NONODB_BIN", str(ROOT / "target/debug/nonodb-daemon")))
        if not binary.exists():
            shutil.rmtree(self.temp, ignore_errors=True)
            raise SystemExit(
                f"daemon binary not found: {binary}\n"
                "build it with: cargo build -p nonodb-daemon"
            )
        env = os.environ.copy()
        env.update(
            NONODB_DATA=str(self.temp / "data"),
            NONODB_SOCK=str(self.socket),
            NONODB_CACHE_TTL="0",
            NONODB_ALLOW_SUFFIX_SHARD_KEY="1",
            NONODB_AUTO_SHARD_GROW="0",
        )
        self._log_file = self.log.open("wb")
        self.proc = subprocess.Popen(
            [str(binary)],
            env=env,
            stdout=self._log_file,
            stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if self.socket.exists():
                return
            if self.proc.poll() is not None:
                break
            time.sleep(0.05)
        self.stop()
        raise SystemExit("daemon did not start:\n" + self.log.read_text(errors="replace"))

    def stop(self) -> None:
        if getattr(self, "proc", None) is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        if getattr(self, "_log_file", None) is not None:
            self._log_file.close()
        shutil.rmtree(self.temp, ignore_errors=True)

    def client(self) -> NonoDB:
        return NonoDB(socket_path=str(self.socket))

    def env(self) -> dict[str, str]:
        env = os.environ.copy()
        env.update(
            NONODB_SOCK=str(self.socket),
            PYTHONPATH=os.pathsep.join(
                [str(ROOT / "client"), str(ROOT / "workers" / "python")]
            ),
        )
        return env


def subscription_events(db: NonoDB, coll: str, name: str) -> list[dict[str, Any]]:
    return db.collection("_events").find(
        {"payload.subscription": name, "payload.coll": coll},
        sort=[("_id", 1)],
    )


def run_until_idle(worker: SubscriptionWorker, *, limit: int = 100) -> None:
    for _ in range(50):
        if worker.run_once(limit=limit) == 0:
            return
    raise AssertionError("worker did not drain the outbox")


def create_sharded(db: NonoDB, name: str, shards: int) -> None:
    try:
        db.drop_collection(name)
    except Exception:  # noqa: BLE001 - fresh daemon usually has no collection
        pass
    db.create_sharded_collection(name, shards=shards, shard_key="suffix")


def insert_on_shards(db: NonoDB, coll: str, shards: int, docs: list[dict[str, Any]]) -> None:
    """Inserts one document per shard using the suffix routing test helper."""
    for index in range(shards):
        doc = dict(docs[index % len(docs)])
        doc.setdefault("_id", f"doc-{index}-s{index}")
        db.collection(coll).insert(doc)


def scenario_filter_lease_and_restart(daemon: Daemon) -> None:
    db = daemon.client()
    try:
        coll = "_it_sub_four"
        create_sharded(db, coll, 4)
        before = db.create_subscription(
            coll,
            "paid",
            filter={"status": "paid", "total": {"$gte": 100}},
            ops=["insert", "update"],
            lease_seconds=60,
        )
        assert before["name"] == "paid"
        listed = db.list_subscriptions(coll)
        assert [rule["name"] for rule in listed] == ["paid"], listed
        renewed = db.renew_subscription(coll, "paid", lease_seconds=120)
        assert renewed is not None
        assert renewed["expires_at"] >= before["expires_at"]

        insert_on_shards(
            db,
            coll,
            4,
            [
                {"_id": "paid-0-s0", "status": "paid", "total": 150},
                {"_id": "paid-1-s1", "status": "paid", "total": 200},
                {"_id": "paid-2-s2", "status": "paid", "total": 250},
                {"_id": "paid-3-s3", "status": "paid", "total": 300},
                {"_id": "draft-4-s0", "status": "draft", "total": 999},
            ],
        )
        stats = db.exec({"op": "shard_stats", "coll": coll})
        rows = [int(shard["rows"]) for shard in stats["shard_list"]]
        assert len(rows) == 4 and all(count > 0 for count in rows), rows
        worker = SubscriptionWorker(
            db,
            consumer_id="it-filter-four",
            collections=[coll],
            refresh_seconds=0,
        )
        run_until_idle(worker)
        events = subscription_events(db, coll, "paid")
        assert len(events) == 4, [event["payload"]["after"] for event in events]
        assert {event["payload"]["op"] for event in events} == {"insert"}
        for event in events:
            assert event["payload"]["before"] is None
            assert event["payload"]["after"]["status"] == "paid"

        # A clean restart resumes at the durable cursor: no duplicate delivery.
        restarted = SubscriptionWorker(
            db,
            consumer_id="it-filter-four",
            collections=[coll],
            refresh_seconds=0,
        )
        assert restarted.run_once(limit=100) == 0
        assert len(subscription_events(db, coll, "paid")) == 4

        # Explicit replay re-delivers the same source events (at-least-once).
        restarted.reset()
        restarted.run_once(limit=100)
        replayed = subscription_events(db, coll, "paid")
        assert len(replayed) >= 8, "reset must replay the outbox"

        assert db.delete_subscription(coll, "paid") is True
        assert db.list_subscriptions(coll) == []
        db.collection(coll).insert({"_id": "paid-deleted-s0", "status": "paid", "total": 500})
        run_until_idle(restarted)
        assert len(subscription_events(db, coll, "paid")) == len(replayed), (
            "delete must stop emission on a four-shard collection"
        )
        print("  four-shard filter, create/list/renew/delete, restart and replay OK")
    finally:
        db.close()


def scenario_one_shard(daemon: Daemon) -> None:
    db = daemon.client()
    try:
        coll = "_it_sub_one"
        create_sharded(db, coll, 1)
        db.create_subscription(coll, "paid", filter={"status": "paid"}, lease_seconds=60)
        assert len(db.list_subscriptions(coll)) == 1
        assert db.renew_subscription(coll, "paid", lease_seconds=90) is not None
        db.collection(coll).insert({"_id": "one-0-s0", "status": "paid"})
        worker = SubscriptionWorker(
            db,
            consumer_id="it-filter-one",
            collections=[coll],
            refresh_seconds=0,
        )
        run_until_idle(worker)
        events = subscription_events(db, coll, "paid")
        assert len(events) == 1, events
        assert events[0]["payload"]["after"]["_id"] == "one-0-s0"
        assert db.delete_subscription(coll, "paid") is True
        assert db.list_subscriptions(coll) == []
        db.collection(coll).insert({"_id": "one-1-s0", "status": "paid"})
        run_until_idle(worker)
        assert len(subscription_events(db, coll, "paid")) == 1, "delete must stop emission"
        print("  one-shard create/list/renew/delete and stop-on-delete OK")
    finally:
        db.close()


def scenario_global_count(daemon: Daemon) -> None:
    db = daemon.client()
    try:
        coll = "_it_sub_count"
        create_sharded(db, coll, 4)
        db.create_subscription(
            coll,
            "all_paid",
            count={"filter": {"status": "paid"}, "gte": 4},
            lease_seconds=120,
        )
        insert_on_shards(
            db,
            coll,
            4,
            [
                {"_id": "count-0-s0", "status": "paid"},
                {"_id": "count-1-s1", "status": "paid"},
                {"_id": "count-2-s2", "status": "paid"},
                {"_id": "count-3-s3", "status": "paid"},
            ],
        )
        worker = SubscriptionWorker(
            db,
            consumer_id="it-count",
            collections=[coll],
            refresh_seconds=0,
        )
        run_until_idle(worker)
        events = subscription_events(db, coll, "all_paid")
        assert events, "the global count should match"
        counts = [event["payload"]["count"] for event in events]
        assert max(counts) == 4, counts
        assert db.collection(coll).count({"status": "paid"}) == 4
        print("  global count across four shards OK")
    finally:
        db.close()


def scenario_aggregation(daemon: Daemon) -> None:
    db = daemon.client()
    try:
        coll = "_it_sub_agg"
        create_sharded(db, coll, 4)
        pipeline = [
            {"$match": {"status": "paid"}},
            {
                "$group": {
                    "_id": None,
                    "total": {"$sum": "$total"},
                    "n": {"$sum": 1},
                }
            },
        ]
        db.create_subscription(
            coll,
            "totals",
            aggregate=pipeline,
            lease_seconds=120,
        )
        insert_on_shards(
            db,
            coll,
            4,
            [
                {"_id": "agg-0-s0", "status": "paid", "total": 10},
                {"_id": "agg-1-s1", "status": "paid", "total": 20},
                {"_id": "agg-2-s2", "status": "paid", "total": 30},
                {"_id": "agg-3-s3", "status": "paid", "total": 40},
            ],
        )
        worker = SubscriptionWorker(
            db,
            consumer_id="it-agg",
            collections=[coll],
            refresh_seconds=0,
        )
        run_until_idle(worker)
        events = subscription_events(db, coll, "totals")
        assert events, "the aggregation should match"
        rows = events[-1]["payload"]["aggregation"]
        assert isinstance(rows, list) and rows, rows
        assert rows[0]["n"] == 4, rows
        assert rows[0]["total"] == 100, rows
        print("  arbitrary read-only aggregation across four shards OK")
    finally:
        db.close()


def scenario_once(daemon: Daemon) -> None:
    db = daemon.client()
    try:
        coll = "_it_sub_once"
        create_sharded(db, coll, 4)
        db.create_subscription(
            coll,
            "first_hit",
            filter={"kind": "hit"},
            once=True,
            lease_seconds=120,
        )
        insert_on_shards(
            db,
            coll,
            4,
            [
                {"_id": "once-0-s0", "kind": "hit"},
                {"_id": "once-1-s1", "kind": "hit"},
                {"_id": "once-2-s2", "kind": "hit"},
                {"_id": "once-3-s3", "kind": "hit"},
            ],
        )
        worker = SubscriptionWorker(
            db,
            consumer_id="it-once",
            collections=[coll],
            refresh_seconds=0,
        )
        run_until_idle(worker)
        events = subscription_events(db, coll, "first_hit")
        assert len(events) == 1, [event["payload"] for event in events]
        # A restart keeps the durable once state.
        restarted = SubscriptionWorker(
            db,
            consumer_id="it-once",
            collections=[coll],
            refresh_seconds=0,
        )
        run_until_idle(restarted)
        assert len(subscription_events(db, coll, "first_hit")) == 1
        print("  once fires once and survives restart OK")
    finally:
        db.close()


def scenario_worker_cli(daemon: Daemon) -> None:
    coll = "_it_sub_cli"
    db = daemon.client()
    try:
        create_sharded(db, coll, 1)
        db.create_subscription(coll, "cli", filter={"status": "paid"}, lease_seconds=120)
        db.collection(coll).insert({"_id": "cli-0-s0", "status": "paid"})
    finally:
        db.close()
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "nonodb_worker.subscriptions_worker",
            "--socket",
            str(daemon.socket),
            "--consumer-id",
            "it-cli",
            "--collections",
            coll,
            "--refresh-seconds",
            "0",
            "--once",
        ],
        env=daemon.env(),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    db = daemon.client()
    try:
        assert len(subscription_events(db, coll, "cli")) == 1
    finally:
        db.close()
    print("  subscriptions_worker CLI OK")


def main() -> int:
    print("subscription worker integration")
    daemon = Daemon()
    try:
        scenario_one_shard(daemon)
        scenario_filter_lease_and_restart(daemon)
        scenario_global_count(daemon)
        scenario_aggregation(daemon)
        scenario_once(daemon)
        scenario_worker_cli(daemon)
    finally:
        daemon.stop()
    print("all subscription worker integration scenarios passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
