"""Collection-creation payload tests (no daemon needed).

    python3 client/create_profile_test.py

New collections are columnar in the daemon; the client must never ask callers
to choose a storage profile and must never send `standard`.
"""

from __future__ import annotations

import os
import sys
from typing import Any

sys.path.insert(0, os.path.dirname(__file__))
from nonodb import NonoDB  # noqa: E402


class Recorder:
    """Captures /v1/exec payloads instead of talking to a daemon."""

    def __init__(self) -> None:
        self.db = NonoDB(socket_path="/nonexistent/nonodb.sock")
        self.payloads: list[dict[str, Any]] = []
        self.db.exec = self._exec  # type: ignore[method-assign]

    def _exec(self, payload: dict[str, Any]) -> dict[str, Any]:
        self.payloads.append(payload)
        return {"ok": True}

    def last(self) -> dict[str, Any]:
        return self.payloads[-1]


def main() -> int:
    rec = Recorder()

    # Default create sends no storage profile.
    rec.db.create_collection("docs")
    assert "profile" not in rec.last(), rec.last()
    assert rec.last() == {"op": "create_collection", "coll": "docs"}, rec.last()

    # Legacy values from old code are accepted but never sent.
    for legacy in ("standard", "Standard", "columnar", ""):
        rec.db.create_collection("docs", legacy)
        assert "profile" not in rec.last(), (legacy, rec.last())

    # TTL and settings still travel; the profile stays hidden.
    rec.db.create_collection("events", "standard", 60, True, None, {
        "bucket_max_docs": 64,
        "compression": "max",
    })
    last = rec.last()
    assert "profile" not in last, last
    assert last["ttl_seconds"] == 60
    assert last["ttl_purge_history"] is True
    assert last["columnar"] == {"bucket_max_docs": 64, "compression": "max"}, last

    # Feature profiles stay explicit.
    rec.db.create_collection("secrets", "vault")
    assert rec.last()["profile"] == "vault", rec.last()

    rec.db.create_collection("metrics", timeseries={"timeField": "ts"})
    assert rec.last()["profile"] == "timeseries", rec.last()

    rec.db.create_collection("metrics", "time-series", timeseries={"timeField": "ts"})
    assert rec.last()["profile"] == "timeseries", rec.last()

    # Sharded creation does not advertise a storage profile either.
    rec.db.create_sharded_collection("events", shards=3, shard_key="hash")
    last = rec.last()
    assert "profile" not in last, last
    assert last["sharded"] == {"shards": 3, "shard_key": "hash"}, last

    # Unknown/future profiles pass through untouched.
    rec.db.create_collection("docs", "some_future_feature")
    assert rec.last()["profile"] == "some_future_feature", rec.last()

    assert all(
        isinstance(payload.get("profile"), (str, type(None)))
        for payload in rec.payloads
    )
    assert all(payload.get("profile") != "standard" for payload in rec.payloads)

    print("python client create-collection payload: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
