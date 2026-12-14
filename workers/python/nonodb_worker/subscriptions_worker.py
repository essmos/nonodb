"""Run a NonoDB subscription worker.

The worker polls the normal ``_events`` outbox, evaluates logical subscription
rules through the ordinary client API, and appends ``subscription.*`` events to
``_events`` (or calls a configured handler). It never runs inside the daemon's
write transaction.

Example:
    PYTHONPATH=client:workers/python:workers/python/examples \\
      python3 -m nonodb_worker.subscriptions_worker \\
        --consumer-id order-subscriptions
"""

from __future__ import annotations

import argparse
import importlib
import logging
import os
import socket
import sys
from typing import Any, Callable

from nonodb import NonoDB

from .subscriptions import (
    DEFAULT_CHECKPOINTS,
    DEFAULT_EVENTS,
    DEFAULT_STATE,
    SubscriptionWorker,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="NonoDB subscription worker")
    parser.add_argument(
        "--module",
        help="optional Python module exporting handle(event) or HANDLERS",
    )
    parser.add_argument("--events", default=DEFAULT_EVENTS, help="event collection name")
    parser.add_argument(
        "--state",
        default=DEFAULT_STATE,
        help="collection for durable once/cooldown state",
    )
    parser.add_argument(
        "--checkpoints",
        default=DEFAULT_CHECKPOINTS,
        help="per-consumer outbox checkpoint collection",
    )
    parser.add_argument(
        "--collections",
        help="comma-separated collections to inspect; default: discover them",
    )
    parser.add_argument(
        "--consumer-id",
        default=f"{socket.gethostname()}:{os.getpid()}",
    )
    parser.add_argument("--socket", default=os.environ.get("NONODB_SOCK"))
    parser.add_argument("--base-url", default=os.environ.get("NONODB_URL"))
    parser.add_argument("--token", default=os.environ.get("NONODB_TOKEN"))
    parser.add_argument("--poll-interval", type=float, default=1.0)
    parser.add_argument("--refresh-seconds", type=float, default=1.0)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--reset", action="store_true", help="reset the outbox checkpoint")
    parser.add_argument("--once", action="store_true", help="process at most one batch and exit")
    parser.add_argument("--log-level", default="INFO")
    return parser


def load_handler(module_name: str) -> Callable[[dict[str, Any]], Any]:
    module = importlib.import_module(module_name)
    handle = getattr(module, "handle", None)
    if callable(handle):
        return handle
    handlers = getattr(module, "HANDLERS", None)
    if isinstance(handlers, dict):
        fallback = handlers.get("*")

        def dispatch(event: dict[str, Any]) -> Any:
            name = str((event.get("payload") or {}).get("subscription") or "")
            handler = handlers.get(name, fallback)
            if handler is None:
                raise KeyError(f"no handler for subscription `{name}`")
            return handler(event)

        return dispatch
    raise SystemExit(f"{module_name} must define handle(event) or a HANDLERS dict")


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    collections = (
        [name.strip() for name in args.collections.split(",") if name.strip()]
        if args.collections
        else None
    )
    db = NonoDB(
        socket_path=args.socket,
        base_url=args.base_url,
        token=args.token,
    )
    try:
        worker = SubscriptionWorker(
            db,
            events=args.events,
            state=args.state,
            checkpoints=args.checkpoints,
            consumer_id=args.consumer_id,
            collections=collections,
            handler=load_handler(args.module) if args.module else None,
            refresh_seconds=args.refresh_seconds,
        )
        if args.reset:
            worker.reset()
            logging.info("reset outbox checkpoint for %s", args.consumer_id)
        if args.once:
            worker.run_once(limit=args.limit)
        else:
            worker.run_forever(poll_interval=args.poll_interval, limit=args.limit)
    except KeyboardInterrupt:
        return 0
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
