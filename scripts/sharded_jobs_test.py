#!/usr/bin/env python3
"""T15: the job queue against a real daemon with ten data shards.

The queue (`_jobs`) is pinned to the root store; application data (`orders`) is
sharded over ten shards. The script proves the layout decision and the queue
semantics over the real socket:

1. `create_collection` with `sharded` on `_jobs` is refused with
   `unsupported_operation` / `reason: pinned_queue_collection` (0 shards created).
2. 10 workers claim 1,000 jobs exactly once; every job's handler performs a
   point write against the sharded `orders` collection, so the claim does not
   depend on which shard holds the payload.
3. Ten concurrent `--create-indexes` calls produce one build (2 indexes) and 9
   `unchanged` reports — no rebuild storm.
4. A worker killed after claiming is fenced: the lease expires, another worker
   finishes the job, and the stale completion returns False.
5. A job that exhausts `max_attempts` is dead-lettered and a retry does not lose
   the job.
6. A duplicate `job_id` enqueue is a no-op.

    cargo build -p nonodb-daemon
    python3 scripts/sharded_jobs_test.py

Set `NONODB_DAEMON` to use a daemon binary outside `target/debug/`. Set
`NONODB_JOBS_TEST_JOBS` to change the 1,000-job volume (a smaller bounded run is
accepted, the number is printed).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "client"))
sys.path.insert(0, str(ROOT / "workers" / "python"))

from nonodb import NonoDB, NonoDBError  # noqa: E402
from nonodb_worker import Job, JobQueue, JobRunner  # noqa: E402

DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
SHARDS = 10
JOBS = int(os.environ.get("NONODB_JOBS_TEST_JOBS", "1000"))
APP = "orders"


def wait_for_socket(path: Path, proc: subprocess.Popen[bytes], timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited before creating its socket: {proc.returncode}")
        time.sleep(0.05)
    raise RuntimeError(f"timed out waiting for daemon socket: {path}")


def expect_error(fn, code: str, contains: str = "") -> None:
    try:
        fn()
    except NonoDBError as exc:
        assert exc.code == code, f"expected {code}, got {exc.code}: {exc.message}"
        assert contains in exc.message, f"expected {contains!r} in {exc.message!r}"
    else:
        raise AssertionError(f"expected {code}")


def drain(runner: JobRunner, deadline_seconds: float = 120.0) -> None:
    deadline = time.monotonic() + deadline_seconds
    while time.monotonic() < deadline:
        if not runner.run_once(lease_seconds=30):
            # Another worker may still own a claimed job; retry briefly so an
            # idle observation is not mistaken for a finished queue.
            time.sleep(0.02)
            if not runner.run_once(lease_seconds=30):
                return
    raise AssertionError("workers did not drain the queue in time")


def main() -> int:
    if not DAEMON.is_file():
        print(f"missing daemon binary: {DAEMON}", file=sys.stderr)
        return 2
    if JOBS < 10:
        print("NONODB_JOBS_TEST_JOBS must be at least 10", file=sys.stderr)
        return 2

    tmp = Path(tempfile.mkdtemp(prefix="nonodb-sharded-jobs-"))
    sock = tmp / "nonodb.sock"
    log = tmp / "daemon.log"
    env = os.environ.copy()
    env.update(
        {
            "NONODB_DATA": str(tmp / "data"),
            "NONODB_SOCK": str(sock),
            "NONODB_LOG": "warn",
            "NONODB_CACHE_TTL": "0",
        }
    )
    with log.open("wb") as fh:
        proc = subprocess.Popen([str(DAEMON)], env=env, stdout=fh, stderr=subprocess.STDOUT)
    db = None
    try:
        wait_for_socket(sock, proc)
        db = NonoDB(str(sock), cache_ttl=0.0)

        # 1. Ten shards of application data, and a refused sharded queue.
        db.exec(
            {
                "op": "create_collection",
                "coll": APP,
                "profile": "columnar",
                "sharded": {"shards": SHARDS, "shard_key": "hash"},
            }
        )
        expect_error(
            lambda: db.exec(
                {
                    "op": "create_collection",
                    "coll": "_jobs",
                    "profile": "columnar",
                    "sharded": {"shards": SHARDS},
                }
            ),
            "unsupported_operation",
            "pinned to the database root store",
        )
        listed = db.exec({"op": "list_collections"})
        assert "_jobs" not in listed["collections"], "refused queue was not created"
        db.create_collection("_jobs")
        db.create_collection("_jobs_smoke")

        orders = db.collection(APP)
        for i in range(10):
            orders.insert({"_id": f"o{i}", "runs": 0})

        queue = JobQueue(db.collection("_jobs"))
        queue.check_layout()

        # 2. Ten concurrent index builds -> one build.
        reports: list[dict[str, list[str]]] = []
        lock = threading.Lock()

        def build_indexes() -> None:
            local = NonoDB(str(sock), cache_ttl=0.0)
            try:
                local_queue = JobQueue(local.collection("_jobs"))
                local_queue.ensure_indexes()
                with lock:
                    reports.append(dict(local_queue.last_index_report))
            finally:
                local.close()

        threads = [threading.Thread(target=build_indexes) for _ in range(SHARDS)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        built = sum(1 for report in reports if report["created"])
        unchanged = sum(len(report["unchanged"]) for report in reports)
        assert built == 1, f"expected one build round, got {built}: {reports}"
        assert unchanged == (SHARDS - 1) * 2, f"expected 9x2 unchanged, got {unchanged}"

        # 3. Idempotent enqueue.
        first = queue.enqueue("work", {"order": "o0"}, job_id="idem")
        again = queue.enqueue("work", {"order": "o0"}, job_id="idem")
        assert first == again == "idem"
        assert db.collection("_jobs").count({"_id": "idem"}) == 1

        # Only the second idempotent enqueue and the batch below run.
        db.collection("_jobs").delete({"_id": "idem"})

        started = time.monotonic()
        for i in range(JOBS):
            queue.enqueue(
                "work",
                {"order": f"o{i % 10}", "n": i},
                job_id=f"job-{i:04d}",
            )

        executed: dict[str, int] = {}
        guard = threading.Lock()
        errors: list[BaseException] = []

        def make_handler(local_db: NonoDB):
            local_orders = local_db.collection(APP)

            def handler(job: Job):
                local_orders.update({"_id": job.payload["order"]}, {"$inc": {"runs": 1}})
                with guard:
                    executed[job.id] = executed.get(job.id, 0) + 1
                return {"ok": True}

            return handler

        def worker(index: int) -> None:
            local = None
            try:
                local = NonoDB(str(sock), cache_ttl=0.0)
                runner = JobRunner(JobQueue(local.collection("_jobs")), worker_id=f"w{index}")
                runner.register("work", make_handler(local))
                drain(runner)
            except BaseException as exc:  # noqa: BLE001 - surfaced below
                errors.append(exc)
            finally:
                if local is not None:
                    local.close()

        workers = [threading.Thread(target=worker, args=(i,)) for i in range(SHARDS)]
        for thread in workers:
            thread.start()
        for thread in workers:
            thread.join(timeout=180)
        elapsed = time.monotonic() - started

        assert not errors, errors
        assert len(executed) == JOBS, f"ran {len(executed)} of {JOBS} jobs"
        assert set(executed.values()) == {1}, "a job ran more than once"
        runs = sum(doc["runs"] for doc in orders.find({}))
        assert runs == JOBS, f"sharded payload writes: expected {JOBS}, got {runs}"
        done = db.collection("_jobs").count({"status": "done"})
        assert done == JOBS, f"done={done}, expected {JOBS}"

        # 4. Killed worker: lease expires, another worker finishes, stale fails.
        lease_id = queue.enqueue("lease", {"order": "o0"}, job_id="lease-job")
        claimed = queue.claim(worker_id="dying", lease_seconds=1)
        assert claimed is not None and claimed.id == lease_id
        time.sleep(1.3)
        assert queue.requeue_expired() >= 1
        self_complete = queue.complete(claimed)
        assert self_complete is False, "stale worker completed a reclaimed job"
        reclaimed = queue.claim(worker_id="survivor", lease_seconds=30)
        assert reclaimed is not None and reclaimed.id == lease_id
        assert reclaimed.attempts == 2, reclaimed.attempts
        assert queue.complete(reclaimed) is True
        assert db.collection("_jobs").find_one({"_id": lease_id})["status"] == "done"

        # 5. Retry keeps the job, then dead-letters it.
        boom_id = queue.enqueue("boom", max_attempts=2, job_id="boom-job")
        runner = JobRunner(queue, worker_id="boom-worker")

        def boom(_job):
            raise RuntimeError("expected failure")

        runner.register("boom", boom)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            runner.run_once(lease_seconds=30)
            doc = db.collection("_jobs").find_one({"_id": boom_id})
            if doc["status"] == "failed":
                break
            time.sleep(0.05)
        doc = db.collection("_jobs").find_one({"_id": boom_id})
        assert doc["status"] == "failed", doc
        assert doc["attempts"] == 2, doc
        assert "expected failure" in doc.get("last_error", ""), doc

        print(
            "sharded jobs: layout=pinned "
            f"shards={SHARDS} workers={SHARDS} jobs={JOBS} exact_once=1 "
            f"index_builds=1 unchanged={unchanged} elapsed={elapsed:.2f}s"
        )
        return 0
    finally:
        if db is not None:
            db.close()
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=15)
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
