"""Browser E2E for the NonoDB GUI (T50 / T13 P24+P25).

Runs the real built GUI server (`nonodb-cli gui`) against a real daemon in
Chromium and exercises the sharded surfaces end to end:

* connect,
* list and open a 10-shard collection,
* every collection tab (Documents, Indexes, Changes, Search, Aggregate,
  Schema, Metrics),
* create a 4-shard collection through the UI,
* insert one document through the UI,
* the per-shard table and its totals,
* capability-driven subscription/change-event controls (enabled) and the one
  remaining typed refusal, `prune_stream` (sharded subscriptions are supported
  by the logical rule store + external worker).

It fails on any browser console error or page error, so a typed 400 that the
UI ignores cannot quietly pass as "noise".

Requires Playwright (``python3 -m pip install playwright``) and a Chromium
install. Chromium 1255 is used when present; CI without a browser exits 2.

    cargo build -p nonodb-daemon -p nonodb-cli
    python3 scripts/gui_e2e.py --out data/t50
"""

from __future__ import annotations

import argparse
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parent.parent
SHARDS = 10
DOCS = 40
NEW_COLLECTION = "guie2e"
NEW_SHARDS = 4

# Pinned Playwright Chromium used by the previous P24 run.
CACHED_CHROMIUM = Path("/root/.cache/ms-playwright/chromium-1255/chrome-linux64/chrome")


def free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def wait_file(path: Path, proc: subprocess.Popen[bytes], timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        if proc.poll() is not None:
            raise RuntimeError("daemon exited before creating its socket")
        time.sleep(0.05)
    raise RuntimeError("timed out waiting for the daemon socket")


def wait_http(url: str, proc: subprocess.Popen[bytes], timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("GUI server exited during startup")
        try:
            with urlopen(url, timeout=0.5) as response:
                if response.status == 200:
                    return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("timed out waiting for the GUI HTTP server")


def post(base: str, payload: dict) -> dict:
    request = Request(
        base + "/v1/exec",
        data=json.dumps(payload).encode(),
        headers={"content-type": "application/json"},
    )
    try:
        with urlopen(request, timeout=30) as response:
            return json.loads(response.read())
    except Exception as error:  # noqa: BLE001 - surfaced with the request body
        raise RuntimeError(f"request failed: {payload.get('op')}: {error}") from error


def sharded_operations(base: str) -> dict:
    with urlopen(base + "/v1/capabilities", timeout=30) as response:
        body = json.loads(response.read())
    return body["features"]["sharding"]["operations"]


def seed(base: str) -> None:
    created = post(
        base,
        {
            "op": "create_collection",
            "coll": "events",
            "profile": "columnar",
            "columnar": {
                "bucket_max_docs": 64,
                "bucket_max_bytes": 65536,
                "compression": "balanced",
            },
            "sharded": {"shards": SHARDS, "shard_key": "hash"},
        },
    )
    assert created.get("ok"), created
    for index in range(DOCS):
        inserted = post(
            base,
            {
                "op": "insert",
                "coll": "events",
                "doc": {"_id": f"evt-{index:03d}", "kind": "tick", "n": index},
            },
        )
        assert inserted.get("ok"), inserted
    stats = post(base, {"op": "shard_stats", "coll": "events"})
    assert stats.get("ok"), stats
    result = stats["result"]
    assert len(result["shard_list"]) == SHARDS, result
    assert result["totals"]["rows"] == DOCS, result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="data/t50", help="evidence directory")
    parser.add_argument("--no-screenshot", action="store_true")
    args = parser.parse_args()

    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        print("playwright is not installed; GUI E2E NOT_RUN", file=sys.stderr)
        return 2

    daemon = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
    cli = Path(os.environ.get("NONODB_CLI", ROOT / "target/debug/nonodb-cli"))
    if not daemon.exists() or not cli.exists():
        print(f"missing binaries: {daemon} / {cli}; GUI E2E NOT_RUN", file=sys.stderr)
        return 2

    out_dir = ROOT / args.out
    out_dir.mkdir(parents=True, exist_ok=True)
    evidence: dict = {"at": datetime.now(timezone.utc).isoformat()}

    with tempfile.TemporaryDirectory(prefix="nonodb-gui-e2e-") as td:
        tmp = Path(td)
        sock = tmp / "nonodb.sock"
        port = free_port()
        env = os.environ.copy()
        env.update(NONODB_DATA=str(tmp / "data"), NONODB_SOCK=str(sock), NONODB_LOG="warn")
        daemon_log = (tmp / "daemon.log").open("wb")
        daemon_proc = subprocess.Popen(
            [str(daemon)], env=env, stdout=daemon_log, stderr=subprocess.STDOUT
        )
        daemon_log.close()
        gui_proc = None
        try:
            wait_file(sock, daemon_proc)
            base = f"http://127.0.0.1:{port}"
            gui_log = (tmp / "gui.log").open("wb")
            gui_proc = subprocess.Popen(
                [str(cli), "gui", "--port", str(port), "--no-open"],
                env=env,
                stdout=gui_log,
                stderr=subprocess.STDOUT,
            )
            gui_log.close()
            wait_http(base + "/", gui_proc)
            seed(base)
            shard_ops = sharded_operations(base)
            evidence.update({
                "gui": base,
                "collections": {"events": SHARDS},
                "sharded_operations": {
                    "create_subscription": shard_ops.get("create_subscription"),
                    "set_collection_events": shard_ops.get("set_collection_events"),
                    "watch": shard_ops.get("watch"),
                    "prune_stream": shard_ops.get("prune_stream"),
                },
            })
            assert shard_ops["create_subscription"]["supported"] is True, shard_ops
            for op in (
                "renew_subscription",
                "delete_subscription",
                "list_subscriptions",
                "set_collection_events",
                "watch",
            ):
                assert shard_ops[op]["supported"] is True, (op, shard_ops[op])
            assert shard_ops["prune_stream"]["supported"] is False, shard_ops
            assert (
                shard_ops["prune_stream"]["reason"] == "sharded_stream_prune_not_wired"
            ), shard_ops["prune_stream"]

            js_errors: list[str] = []
            console_errors: list[str] = []
            expected_typed_errors: list[dict] = []

            def on_console(message) -> None:
                if message.type != "error":
                    return
                text = message.text
                console_errors.append(text)
                # Keep the typed request/response when the browser attaches it.
                if "Failed to load resource" in text and expected_typed_errors:
                    expected_typed_errors[-1]["browser_console"] = text

            def on_response(response) -> None:
                if response.status < 400:
                    return
                try:
                    body = response.text()[:400]
                except Exception:  # noqa: BLE001 - response body is optional
                    body = ""
                expected_typed_errors.append(
                    {
                        "status": response.status,
                        "url": response.url,
                        "body": body,
                    }
                )

            launch_kwargs = {"headless": True}
            if CACHED_CHROMIUM.exists():
                launch_kwargs["executable_path"] = str(CACHED_CHROMIUM)
            with sync_playwright() as playwright:
                browser = playwright.chromium.launch(**launch_kwargs)
                evidence["chrome"] = browser.version
                page = browser.new_page(viewport={"width": 1440, "height": 1000})
                page.on("console", on_console)
                page.on("pageerror", lambda error: js_errors.append(str(error)))
                page.on("response", on_response)

                page.goto(base + "/", wait_until="networkidle")
                # A fresh browser has no stored session, so the app shows the
                # connect card; a stored session auto-connects.
                new_button = page.locator("button.new-collection-button")
                try:
                    new_button.wait_for(timeout=8000)
                    connected_via = "auto"
                except Exception:  # noqa: BLE001 - the connect card is expected then
                    page.get_by_role("button", name="Connect", exact=True).click()
                    new_button.wait_for(timeout=15000)
                    connected_via = "connect"
                evidence["connect"] = {"ok": True, "via": connected_via}

                # 10-shard collection: listed and opened.
                collection_button = page.locator(".collection-list button").filter(
                    has_text="events"
                ).first
                collection_button.wait_for()
                badge = collection_button.locator(".badge").inner_text()
                evidence["existing"] = {"badge": badge, "opened": False, "docs": False}
                collection_button.click()
                page.get_by_role("tab", name=re.compile("^Documents")).wait_for()
                page.wait_for_function(
                    "() => document.body.innerText.includes('evt-000')",
                    timeout=15000,
                )
                evidence["existing"]["opened"] = True
                evidence["existing"]["docs"] = True

                # Per-shard table with real rows, not a "no stats" notice.
                body_text = page.locator("body").inner_text()
                assert (
                    "did not return per-shard statistics" not in body_text
                ), "daemon returned no per-shard statistics for a 10-shard collection"
                page.locator("details.shard-table-details summary").first.click()
                rows = page.locator("table.shard-table tbody tr")
                page.wait_for_function(
                    "(n) => document.querySelectorAll('table.shard-table tbody tr').length === n",
                    arg=SHARDS,
                    timeout=15000,
                )
                shard_rows = []
                for index in range(rows.count()):
                    cells = rows.nth(index).locator("td").all_inner_texts()
                    shard_rows.append([cell.strip() for cell in cells])
                evidence["per_shard_table"] = {
                    "rows": len(shard_rows),
                    "first": shard_rows[0],
                    "has_positive_rows": any(
                        int(row[2].replace(",", "") or 0) > 0 for row in shard_rows
                    ),
                    "totals_visible": "Rows (sum)" in body_text,
                }
                assert evidence["per_shard_table"]["has_positive_rows"], shard_rows

                # Every tab renders.
                tabs: dict[str, str] = {}
                for tab, marker in (
                    ("Indexes", "Indexes"),
                    ("Changes", "Automatic change events"),
                    ("Search", "Run search"),
                    ("Aggregate", "Aggregate"),
                    ("Schema", "Schema"),
                    ("Metrics", "Metrics"),
                ):
                    page.get_by_role("tab", name=re.compile(f"^{re.escape(tab)}")).click()
                    page.wait_for_function(
                        "(marker) => document.body.innerText.includes(marker)",
                        arg=marker,
                        timeout=15000,
                    )
                    tabs[tab] = marker
                evidence["tabs"] = tabs

                # Subscription controls are capability-driven: the daemon
                # advertises every subscription op as supported, so the Changes
                # tab must enable the controls instead of showing a typed
                # refusal. The only remaining typed disabled operation is
                # prune_stream, asserted through the capabilities payload above.
                page.get_by_role("tab", name=re.compile("^Changes")).click()
                page.wait_for_function(
                    "() => document.body.innerText.includes('Automatic change events')",
                    timeout=15000,
                )
                warning_count = page.locator(".warning-box").filter(
                    has_text="is not available for sharded collections"
                ).count()
                assert warning_count == 0, warning_count
                page.get_by_placeholder("paid").fill("gui-e2e-paid")
                page.wait_for_function(
                    "() => [...document.querySelectorAll('button')].some((b) => "
                    "b.textContent.trim() === 'Create subscription' && !b.disabled)",
                    timeout=15000,
                )
                page.wait_for_function(
                    "() => [...document.querySelectorAll('button')].some((b) => "
                    "b.textContent.trim() === 'Save event source' && !b.disabled)",
                    timeout=15000,
                )
                create_enabled = page.get_by_role(
                    "button", name="Create subscription", exact=True
                ).is_enabled()
                save_enabled = page.get_by_role(
                    "button", name="Save event source", exact=True
                ).is_enabled()
                evidence["subscription_controls"] = {
                    "create_button_enabled": create_enabled,
                    "save_events_enabled": save_enabled,
                    "typed_disabled_operation": "prune_stream",
                    "typed_disabled_reason": shard_ops["prune_stream"]["reason"],
                }
                assert create_enabled and save_enabled, evidence["subscription_controls"]

                # Create a 4-shard collection through the UI.
                page.locator("button.new-collection-button").click()
                page.get_by_label("Collection name").fill(NEW_COLLECTION)
                page.get_by_label("Create as sharded collection (beta)").check()
                page.get_by_label("Number of shards").fill(str(NEW_SHARDS))
                page.get_by_role("button", name="Create collection", exact=True).click()
                page.wait_for_function(
                    "(name) => document.body.innerText.includes(name)",
                    arg=NEW_COLLECTION,
                    timeout=20000,
                )
                created_badge = page.locator(".collection-list button").filter(
                    has_text=NEW_COLLECTION
                ).first.locator(".badge").inner_text()
                evidence["create"] = {"badge": created_badge, "shards": NEW_SHARDS}

                # The new collection is already open; insert one document.
                page.get_by_role("button", name="Insert", exact=True).click()
                page.wait_for_function(
                    "() => document.body.innerText.includes('Document inserted')",
                    timeout=15000,
                )
                page.wait_for_function(
                    "() => document.body.innerText.includes('1 docs')",
                    timeout=15000,
                )
                evidence["insert"] = {"ok": True}
                page.locator("details.shard-table-details summary").first.click()
                page.wait_for_function(
                    "(n) => document.querySelectorAll('table.shard-table tbody tr').length === n",
                    arg=NEW_SHARDS,
                    timeout=15000,
                )
                evidence["new_per_shard_rows"] = page.locator(
                    "table.shard-table tbody tr"
                ).count()

                screenshot = out_dir / "gui-e2e.png"
                if not args.no_screenshot:
                    page.screenshot(path=str(screenshot), full_page=True)
                evidence["screenshot"] = str(screenshot.relative_to(ROOT))
                browser.close()

            evidence["js_errors"] = js_errors
            evidence["console_errors"] = console_errors
            evidence["typed_http_errors"] = expected_typed_errors
            transport = out_dir / "gui-e2e.json"
            transport.write_text(json.dumps(evidence, indent=2) + "\n")
            print(json.dumps(evidence, indent=2))
            if js_errors or console_errors or expected_typed_errors:
                print(
                    f"GUI E2E FAILED: {len(js_errors)} page errors, "
                    f"{len(console_errors)} console errors, "
                    f"{len(expected_typed_errors)} typed HTTP errors",
                    file=sys.stderr,
                )
                return 1
            print("GUI E2E PASS")
            return 0
        finally:
            if gui_proc is not None:
                gui_proc.terminate()
                try:
                    gui_proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    gui_proc.kill()
            daemon_proc.terminate()
            try:
                daemon_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                daemon_proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
