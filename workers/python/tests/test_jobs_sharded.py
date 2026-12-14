"""Sharded-layout tests for the job helper.

The job queue is pinned to one environment while application data may live on
ten shards. These tests model that layout with an in-memory store that keeps the
same claim/lease/fence semantics as ``find_and_modify`` on the daemon:

* 10 workers claim 1,000 jobs that belong to 10 different data shards, each job
  runs exactly once;
* a worker killed after claiming loses the job when the lease expires, the stale
  worker's completion is fenced, and another worker finishes it;
* retries keep the job, exhausted attempts dead-letter it;
* a duplicate enqueue with the same ``job_id`` is a no-op;
* ten concurrent ``ensure_indexes`` calls build the index exactly once because
  the daemon reports an identical definition as ``unchanged``;
* one claim reads the clock exactly once;
* a sharded queue collection is refused by ``check_layout``.
"""

from __future__ import annotations

import sys
import threading
import time
import unittest
from pathlib import Path
from typing import Any, Mapping, Optional

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from nonodb_worker import (  # noqa: E402
    JobQueue,
    JobQueueLayoutError,
    JobRunner,
)


class FakeClock:
    def __init__(self, start: int = 1_760_000_000_000) -> None:
        self.now = start
        self.reads = 0
        self._lock = threading.Lock()

    def __call__(self) -> int:
        with self._lock:
            self.reads += 1
            return self.now

    def advance(self, ms: int) -> None:
        with self._lock:
            self.now += ms


class DuplicateKey(Exception):
    code = "duplicate_key"


def _matches(doc: Mapping[str, Any], flt: Mapping[str, Any]) -> bool:
    for field, expected in flt.items():
        actual = doc.get(field)
        if isinstance(expected, Mapping):
            for op, value in expected.items():
                if op == "$lte":
                    if actual is None or actual > value:
                        return False
                elif op == "$lt":
                    if actual is None or actual >= value:
                        return False
                elif op == "$in":
                    if actual not in value:
                        return False
                else:  # pragma: no cover - the queue only uses the three above
                    raise AssertionError(f"unsupported operator {op}")
        elif actual != expected:
            return False
    return True


class FakeCollection:
    """One pinned queue environment with daemon-compatible semantics."""

    def __init__(self, clock: FakeClock, *, sharded: bool = False) -> None:
        self.name = "_jobs"
        self.sharded = sharded
        self.docs: dict[str, dict[str, Any]] = {}
        self._lock = threading.RLock()
        self._defs: set[tuple[str, ...]] = set()
        self.index_builds = 0
        self.build_rounds = 0
        self._clock = clock
        self._seq = 0
        self._db = self  # list_collections shim

    # -- NonoDB client surface ----------------------------------------
    def exec(self, payload: Mapping[str, Any]) -> Any:
        assert payload["op"] == "list_collections", payload
        return {
            "collection_info": [
                {"name": self.name, "sharded": self.sharded, "profile": "standard"}
            ]
        }

    def insert(self, doc: Mapping[str, Any]) -> str:
        with self._lock:
            doc = dict(doc)
            if "_id" not in doc:
                self._seq += 1
                doc["_id"] = f"auto-{self._seq}"
            job_id = str(doc["_id"])
            if job_id in self.docs:
                raise DuplicateKey(f"duplicate _id {job_id}")
            self.docs[job_id] = doc
            return job_id

    def find(self, flt: Mapping[str, Any], limit: Optional[int] = None) -> list[dict[str, Any]]:
        with self._lock:
            rows = [dict(doc) for doc in self.docs.values() if _matches(doc, flt)]
        return rows[:limit] if limit is not None else rows

    def find_and_modify(
        self,
        flt: Mapping[str, Any],
        update: Mapping[str, Any],
        *,
        new: bool = True,
        sort: Optional[list[tuple[str, int]]] = None,
    ) -> Optional[dict[str, Any]]:
        with self._lock:
            rows = [doc for doc in self.docs.values() if _matches(doc, flt)]
            if not rows:
                return None
            if sort:
                field, direction = sort[0]
                rows.sort(key=lambda doc: doc.get(field, 0), reverse=direction < 0)
            doc = rows[0]
            self._apply(doc, update)
            return dict(doc) if new else None

    def update(self, flt: Mapping[str, Any], update: Mapping[str, Any]) -> int:
        with self._lock:
            matched = [doc for doc in self.docs.values() if _matches(doc, flt)]
            for doc in matched:
                self._apply(doc, update)
            return len(matched)

    def create_indexes(self, specs: list[Mapping[str, Any]]) -> list[str]:
        return self.create_indexes_report(specs)["created"]

    def create_indexes_report(self, specs: list[Mapping[str, Any]]) -> dict[str, Any]:
        created: list[str] = []
        unchanged: list[str] = []
        with self._lock:
            built_here = False
            for spec in specs:
                key = tuple(spec["fields"])
                name = spec.get("name") or "+".join(key)
                if key in self._defs:
                    unchanged.append(name)
                    continue
                # A real build scans the collection; the fake only counts it.
                time.sleep(0)
                self._defs.add(key)
                self.index_builds += 1
                built_here = True
                created.append(name)
            if built_here:
                self.build_rounds += 1
        return {"created": created, "unchanged": unchanged}

    # -- internals ----------------------------------------------------
    def _apply(self, doc: dict[str, Any], update: Mapping[str, Any]) -> None:
        for key, value in update.get("$set", {}).items():
            doc[key] = value
        for key, value in update.get("$inc", {}).items():
            doc[key] = int(doc.get(key) or 0) + int(value)
        for key in update.get("$unset", {}):
            doc.pop(key, None)


def run_until_idle(runner: JobRunner) -> None:
    while runner.run_once(lease_seconds=30):
        pass


class ShardedJobQueueTests(unittest.TestCase):
    def test_ten_workers_ten_shards_one_thousand_jobs_exactly_once(self) -> None:
        clock = FakeClock()
        collection = FakeCollection(clock)
        queue = JobQueue(collection, clock=clock)
        queue.ensure_indexes()

        jobs = 1_000
        shards = 10
        for index in range(jobs):
            queue.enqueue(
                "work",
                {"shard": index % shards, "n": index},
                job_id=f"job-{index:04d}",
            )
        self.assertEqual(len(collection.docs), jobs)

        executed: dict[str, int] = {}
        shards_seen: set[int] = set()
        guard = threading.Lock()

        def handler(job):
            with guard:
                executed[job.id] = executed.get(job.id, 0) + 1
                shards_seen.add(int(job.payload["shard"]))
            return {"ok": True}

        errors: list[BaseException] = []

        def worker(shard: int) -> None:
            runner = JobRunner(queue, worker_id=f"worker-{shard}")
            runner.register("work", handler)
            try:
                run_until_idle(runner)
            except BaseException as exc:  # noqa: BLE001 - surfaced by the assertion
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(shards)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)

        self.assertEqual(errors, [])
        self.assertEqual(len(executed), jobs, "every job ran")
        self.assertEqual(set(executed.values()), {1}, "no job ran twice")
        self.assertEqual(shards_seen, set(range(shards)), "payloads from every shard")
        self.assertEqual(
            sum(1 for doc in collection.docs.values() if doc["status"] == "done"),
            jobs,
        )

    def test_killed_worker_lease_is_reclaimed_and_stale_completion_fenced(self) -> None:
        clock = FakeClock()
        collection = FakeCollection(clock)
        queue = JobQueue(collection, clock=clock)
        job_id = queue.enqueue("work", {"n": 1})

        claimed = queue.claim(worker_id="dying", lease_seconds=1)
        assert claimed is not None and claimed.id == job_id

        # The worker is killed here: no complete, no fail. Another worker only
        # sees the job again once the lease expired.
        self.assertEqual(queue.requeue_expired(), 0)
        clock.advance(1_500)
        self.assertEqual(queue.requeue_expired(), 1)
        self.assertFalse(queue.complete(claimed), "stale lease must be fenced")

        reclaimed = queue.claim(worker_id="survivor", lease_seconds=1)
        assert reclaimed is not None
        self.assertEqual(reclaimed.id, job_id)
        self.assertEqual(reclaimed.attempts, 2)
        self.assertTrue(queue.complete(reclaimed))
        self.assertEqual(collection.docs[job_id]["status"], "done")

    def test_retry_keeps_job_then_dead_letters(self) -> None:
        clock = FakeClock()
        collection = FakeCollection(clock)
        queue = JobQueue(collection, clock=clock)
        job_id = queue.enqueue("flaky", max_attempts=2)

        first = queue.claim(worker_id="w1")
        assert first is not None
        self.assertTrue(queue.fail(first, "boom", retry_delay=1))
        self.assertEqual(collection.docs[job_id]["status"], "pending")
        self.assertEqual(
            collection.docs[job_id]["due_at"], clock.now + 1_000, "retry keeps the job"
        )

        clock.advance(1_000)
        second = queue.claim(worker_id="w2")
        assert second is not None
        self.assertEqual(second.attempts, 2)
        self.assertTrue(queue.fail(second, "boom again"))
        self.assertEqual(collection.docs[job_id]["status"], "failed")
        self.assertIn("failed_at", collection.docs[job_id])
        self.assertIsNone(queue.claim(worker_id="w3"), "dead-letter is not reclaimable")

    def test_idempotent_enqueue_does_not_duplicate(self) -> None:
        clock = FakeClock()
        collection = FakeCollection(clock)
        queue = JobQueue(collection, clock=clock)

        first = queue.enqueue("work", {"n": 1}, job_id="fixed")
        second = queue.enqueue("work", {"n": 2}, job_id="fixed")
        self.assertEqual(first, second)
        self.assertEqual(len(collection.docs), 1)
        self.assertEqual(collection.docs["fixed"]["payload"], {"n": 1})

    def test_concurrent_ensure_indexes_builds_once_per_environment(self) -> None:
        clock = FakeClock()
        collection = FakeCollection(clock)
        queue = JobQueue(collection, clock=clock)
        reports: list[dict[str, list[str]]] = []
        guard = threading.Lock()

        def worker() -> None:
            queue.ensure_indexes()
            with guard:
                reports.append(dict(queue.last_index_report))

        threads = [threading.Thread(target=worker) for _ in range(10)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

        self.assertEqual(collection.build_rounds, 1, "exactly one build round")
        self.assertEqual(collection.index_builds, 2, "the two indexes built once each")
        created = sum(len(report["created"]) for report in reports)
        unchanged = sum(len(report["unchanged"]) for report in reports)
        self.assertEqual(created, 2, "first worker built both indexes")
        self.assertEqual(unchanged, 18, "nine workers saw both definitions unchanged")

    def test_one_clock_read_per_claim(self) -> None:
        clock = FakeClock()
        collection = FakeCollection(clock)
        queue = JobQueue(collection, clock=clock)
        queue.enqueue("work")

        before = clock.reads
        self.assertIsNotNone(queue.claim(worker_id="w"))
        self.assertEqual(clock.reads - before, 1, "one now per poll, not one per shard")

    def test_sharded_queue_collection_is_refused(self) -> None:
        clock = FakeClock()
        queue = JobQueue(FakeCollection(clock, sharded=True), clock=clock)
        with self.assertRaises(JobQueueLayoutError):
            queue.ensure_indexes()


if __name__ == "__main__":
    unittest.main()
