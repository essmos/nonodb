"""End-to-end smoke test for the Streams console in the GUI.

    cargo build -p nonodb-daemon
    python3 scripts/streams_console_test.py

The GUI is a client of the same HTTP API, so this script exercises exactly the
operations the console issues, in the order the console issues them:

- `stream_stats` + `stream_health` polling (the source of the trend lines),
- `stream_dead` with a group filter and paging (the dead-letter panel),
- retention replace and `drop_stream` (the stream list actions),
- `pause_stream_group` / `seek_stream_group` / `update_stream_group` (the health
  cards and the group panel),
- `find` on `_seq` (the event preview),
- `GET /metrics` (the counters panel).

It also reads a few dozen samples from a live group, which is what the console
needs before a sparkline has anything to draw.
"""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parent.parent
DAEMON = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
CLI = Path(os.environ.get("NONODB_CLI", ROOT / "target/debug/nonodb-cli"))
POLLS = int(os.environ.get("NONODB_SMOKE_POLLS", "30"))


def wait_for_socket(path: Path, proc: subprocess.Popen[bytes], timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError("daemon exited before creating its socket")
        time.sleep(0.05)
    raise RuntimeError("timed out waiting for the daemon socket")


class Api:
    def __init__(self, sock: Path) -> None:
        self._client = httpx.Client(transport=httpx.HTTPTransport(uds=str(sock)))
        self._base = "http://localhost"

    def close(self) -> None:
        self._client.close()

    def call(self, payload: dict[str, Any]) -> Any:
        response = self._client.post(f"{self._base}/v1/exec", json=payload)
        body = response.json()
        if not body.get("ok"):
            raise RuntimeError(f"{payload.get('op')}: {body.get('error')}")
        return body.get("result")

    def attempt(self, payload: dict[str, Any]) -> tuple[int, str]:
        response = self._client.post(f"{self._base}/v1/exec", json=payload)
        body = response.json()
        assert not body.get("ok"), body
        return response.status_code, body["error"]["code"]

    def get(self, path: str) -> httpx.Response:
        return self._client.get(f"{self._base}{path}")


def poll(api: Api, coll: str) -> dict[str, Any]:
    """One refresh cycle of the console: stats, health, and the trend sample."""
    stats = api.call({"op": "stream_stats", "coll": coll})["streams"][0]
    health = api.call({"op": "stream_health", "coll": coll})["streams"][0]
    group = stats["groups"][0]
    verdict = health["groups"][0]
    return {
        "lag": group["lag"],
        "inflight": group["inflight"],
        "dead": group["dead"],
        "redeliveries": group["redeliveries"],
        "state": verdict["state"],
        "rates": verdict.get("rates"),
        "leases": group.get("leases", []),
    }


def main() -> int:
    temp = Path(tempfile.mkdtemp(dir="/var/tmp"))
    sock = temp / "daemon.sock"
    env = dict(os.environ)
    env.update(
        {
            "NONODB_DATA": str(temp / "data"),
            "NONODB_SOCK": str(sock),
            "NONODB_LOG": "warn",
            # The GUI calls /metrics, which needs a principal with the metrics
            # scope; the console reports a hint instead of an error when this is
            # absent, but the smoke test wants the counters.
            "NONODB_AUTH": "off",
        }
    )
    proc = subprocess.Popen(
        [str(DAEMON)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    try:
        wait_for_socket(sock, proc)
        api = Api(sock)

        # --- define a stream the way the "Define a stream" panel does ---------
        api.call(
            {
                "op": "create_stream",
                "coll": "console_ops",
                "retention": {"max_events": 10_000},
            }
        )
        for n in range(200):
            api.call({"op": "insert", "coll": "console_ops", "doc": {"n": n, "kind": "test"}})
        api.call(
            {
                "op": "create_stream_group",
                "coll": "console_ops",
                "group": "ops",
                "start": "earliest",
                # One attempt: the first nack dead-letters the range, which is what
                # the panel's retry/drop actions operate on.
                "max_attempts": 1,
            }
        )

        # --- a few dozen refresh cycles, with real work between them ----------
        samples: list[dict[str, Any]] = []
        nacked = 0
        for cycle in range(POLLS):
            lease = api.call(
                {
                    "op": "claim_stream_group",
                    "coll": "console_ops",
                    "group": "ops",
                    "member": f"worker-{cycle % 3}",
                    "limit": 5,
                    "lease_ms": 1_000,
                }
            )
            # Poll while the batch is leased: that is what the console shows as
            # in-flight, and it is the only moment a lease is visible.
            samples.append(poll(api, "console_ops"))
            if lease:
                if cycle % 7 == 0 and nacked < 6:
                    # Every seventh batch is released as a failure, which is what
                    # produces dead letters for the panel to show.
                    api.call(
                        {
                            "op": "nack_stream_group",
                            "coll": "console_ops",
                            "group": "ops",
                            "lease_id": lease["lease_id"],
                            "retry_in_ms": 0,
                        }
                    )
                    nacked += 1
                else:
                    api.call(
                        {
                            "op": "commit_stream_group",
                            "coll": "console_ops",
                            "group": "ops",
                            "seq": lease["to_seq"],
                            "lease_id": lease["lease_id"],
                        }
                    )
            time.sleep(0.02)

        assert len(samples) == POLLS, len(samples)
        lags = [sample["lag"] for sample in samples]
        assert lags[0] > lags[-1], f"the trend source never moved: {lags[0]} -> {lags[-1]}"
        assert any(sample["inflight"] for sample in samples), "no sample saw in-flight work"
        assert any(sample["leases"] for sample in samples), "stats never exposed a lease"
        lease_sample = next(sample for sample in samples if sample["leases"])
        first_lease = lease_sample["leases"][0]
        assert first_lease["member"] in {"worker-0", "worker-1", "worker-2"}, first_lease
        assert first_lease["to_seq"] >= first_lease["from_seq"], first_lease
        # The rate needs two polls at least a second apart; the loop is faster than
        # that on purpose, so a console opened for a few seconds reports state and
        # only then a rate. Sample a second apart once to prove the field appears.
        time.sleep(1.1)
        after = poll(api, "console_ops")
        assert after["rates"] is not None, after
        assert "lag_per_s" in after["rates"], after

        # --- dead-letter panel: filter, paging, bulk actions ------------------
        dead = api.call({"op": "stream_dead", "coll": "console_ops"})
        assert dead["total"] >= 1, dead
        page = api.call(
            {"op": "stream_dead", "coll": "console_ops", "group": "ops", "limit": 1, "offset": 0}
        )
        assert page["total"] == dead["total"], page
        assert len(page["dead"]) == 1, page
        empty = api.call(
            {"op": "stream_dead", "coll": "console_ops", "group": "other", "limit": 1}
        )
        assert empty["total"] == 0, empty
        first = page["dead"][0]
        api.call(
            {
                "op": "retry_stream_dead",
                "coll": first["stream"],
                "group": first["group"],
                "from_seq": first["from_seq"],
            }
        )
        assert api.call({"op": "stream_dead", "coll": "console_ops"})["total"] == dead["total"] - 1

        # --- event preview: read one document by offset ----------------------
        preview = api.call(
            {
                "op": "find",
                "coll": "console_ops",
                "filter": {"_seq": 1},
                "limit": 1,
            }
        )
        assert len(preview) == 1 and preview[0]["_seq"] == 1, preview

        # --- retention edit (the panel writes the whole definition back) -----
        api.call(
            {
                "op": "create_stream",
                "coll": "console_ops",
                "retention": {"max_events": 500, "max_age_ms": 600_000},
            }
        )
        stream = api.call({"op": "get_stream", "coll": "console_ops"})["stream"]
        assert stream["retention"]["max_events"] == 500, stream
        assert stream["retention"]["max_age_ms"] == 600_000, stream
        assert stream["created_at"], "replacing retention must keep the stream identity"

        # --- pause / seek / attempts from the health cards -------------------
        api.call(
            {"op": "pause_stream_group", "coll": "console_ops", "group": "ops", "paused": True}
        )
        status, code = api.attempt(
            {
                "op": "claim_stream_group",
                "coll": "console_ops",
                "group": "ops",
                "member": "blocked",
                "limit": 1,
            }
        )
        assert (status, code) == (409, "stream_paused"), (status, code)
        # A paused group accepts the seek...
        seeked = api.call(
            {
                "op": "seek_stream_group",
                "coll": "console_ops",
                "group": "ops",
                "to": {"seq": 10},
            }
        )
        assert seeked["committed_seq"] == 10, seeked
        api.call(
            {"op": "pause_stream_group", "coll": "console_ops", "group": "ops", "paused": False}
        )
        # ...and a live one refuses it, so a running member is never silently
        # robbed of its lease.
        live_seek_status, live_seek_code = api.attempt(
            {
                "op": "seek_stream_group",
                "coll": "console_ops",
                "group": "ops",
                "to": "earliest",
            }
        )
        assert (live_seek_status, live_seek_code) == (409, "stream_paused"), (
            live_seek_status,
            live_seek_code,
        )
        updated = api.call(
            {
                "op": "update_stream_group",
                "coll": "console_ops",
                "group": "ops",
                "max_attempts": 9,
            }
        )
        assert updated["max_attempts"] == 9, updated
        assert updated["paused"] is False, updated

        # --- counters panel ---------------------------------------------------
        response = api.get("/metrics")
        assert response.status_code == 200, response.text
        counters = response.json().get("result", response.json())
        for key in (
            "stream_claims_total",
            "stream_nacks_total",
            "stream_pause_ops_total",
            "stream_resume_ops_total",
        ):
            assert key in counters, f"{key} missing from /metrics"
            assert isinstance(counters[key], int), (key, counters[key])
        assert counters["stream_claims_total"] >= POLLS, counters["stream_claims_total"]
        assert counters["stream_pause_ops_total"] >= 1, counters
        assert counters["stream_resume_ops_total"] >= 1, counters

        # --- the console page and its proxy are served by `nonodb-cli gui` ---
        import socket

        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        gui_env = dict(env)
        gui_env["NONODB_SOCK"] = str(sock)
        gui = subprocess.Popen(
            [str(CLI), "gui", "--port", str(port), "--no-open"],
            env=gui_env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            base = f"http://127.0.0.1:{port}"
            deadline = time.monotonic() + 20
            page = None
            while time.monotonic() < deadline:
                try:
                    page = httpx.get(f"{base}/", timeout=2)
                    break
                except httpx.HTTPError:
                    time.sleep(0.1)
            assert page is not None, "the GUI server never answered"
            assert page.status_code == 200, page.status_code
            assert "text/html" in page.headers.get("content-type", ""), page.headers
            assert "<script" in page.text, "the embedded bundle is missing"
            # The console talks to the API through the same origin, so a call
            # through the proxy proves the page's request path works.
            proxied = httpx.post(
                f"{base}/v1/exec", json={"op": "stream_stats"}, timeout=10
            ).json()
            assert proxied["ok"], proxied
            streamed = proxied["result"]["streams"]
            assert [entry["stream"] for entry in streamed] == ["console_ops"], proxied
        finally:
            gui.terminate()
            try:
                gui.wait(timeout=10)
            except subprocess.TimeoutExpired:
                gui.kill()

        # --- a group behind the retained window is a critical card -----------
        # Retention ran while the stream had no groups, so it could trim; a group
        # created afterwards starts at offset 0 and finds its prefix gone.
        api.call(
            {
                "op": "create_stream",
                "coll": "console_window",
                "retention": {"max_events": 2},
            }
        )
        for n in range(6):
            api.call({"op": "insert", "coll": "console_window", "doc": {"n": n}})
        pruned = api.call({"op": "prune_stream", "coll": "console_window"})
        assert pruned["deleted"] == 4, pruned
        api.call(
            {
                "op": "create_stream_group",
                "coll": "console_window",
                "group": "slow",
                "start": "earliest",
            }
        )
        truncated_status, truncated_code = api.attempt(
            {
                "op": "claim_stream_group",
                "coll": "console_window",
                "group": "slow",
                "member": "worker-slow",
                "limit": 5,
            }
        )
        assert (truncated_status, truncated_code) == (410, "stream_truncated"), (
            truncated_status,
            truncated_code,
        )
        health = api.call({"op": "stream_health", "coll": "console_window"})["streams"][0]
        slow = next(group for group in health["groups"] if group["group"] == "slow")
        assert slow["state"] == "critical", slow
        codes = {finding["code"] for finding in slow["findings"]}
        assert "truncated_below_committed" in codes, slow
        # The console turns `state` into the card colour, so this is the data the
        # red card is drawn from.
        assert health["summary"]["critical"] >= 1, health["summary"]

        # --- delete the stream definition, keep the documents -----------------
        api.call({"op": "drop_stream", "coll": "console_ops"})
        remaining = [entry["stream"] for entry in api.call({"op": "list_streams"})["streams"]]
        assert remaining == ["console_window"], remaining
        assert api.call({"op": "count", "coll": "console_ops", "filter": {}})["count"] == 200

        api.close()
        print(
            f"streams/console: ok ({POLLS} polls, {dead['total']} dead letter(s), "
            f"{counters['stream_claims_total']} claims)"
        )
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        import shutil

        shutil.rmtree(temp, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
