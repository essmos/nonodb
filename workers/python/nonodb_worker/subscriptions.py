"""Evaluate NonoDB conditional subscriptions outside the writer.

The daemon stores a subscription as a logical rule and enables the collection
outbox. It never evaluates a filter, count or aggregation in the write
transaction. This module is the separate worker that consumes the normal
``_events`` outbox, evaluates each rule through the ordinary client API, and
appends a subscription event back to ``_events`` (or calls a configured
handler).

Delivery is at-least-once. Cursors live in a checkpoint collection, while
``once`` and cooldown state live in a separate state collection, so both survive
a restart and neither is stored in the writer's rule metadata.

Sharding is invisible: the worker calls ``find``/``count``/``aggregate`` on the
logical collection, exactly like any other client, so global counts and
aggregations across shards are the daemon's normal scatter-gather result.
"""

from __future__ import annotations

import logging
import re
from typing import Any, Callable, Iterable, Mapping, Optional, Sequence

from .events import EventConsumer, new_event_id, now_ms

logger = logging.getLogger(__name__)

DEFAULT_EVENTS = "_events"
DEFAULT_STATE = "_subscription_state"
DEFAULT_CHECKPOINTS = "_subscription_checkpoints"
INTERNAL_COLLECTIONS = {DEFAULT_EVENTS, DEFAULT_STATE, DEFAULT_CHECKPOINTS}
CHANGE_OPS = ("insert", "update", "delete")
_MISSING = object()


def _path_get(document: Any, path: str) -> Any:
    """Resolves a dotted field path, returning ``_MISSING`` for absent fields."""
    if not path:
        return document
    head, _, rest = path.partition(".")
    if isinstance(document, Mapping):
        if head not in document:
            return _MISSING
        return _path_get(document[head], rest)
    if isinstance(document, Sequence) and not isinstance(document, (str, bytes)):
        if head.isdigit():
            index = int(head)
            if 0 <= index < len(document):
                return _path_get(document[index], rest)
            return _MISSING
        values = []
        for item in document:
            value = _path_get(item, path)
            if value is not _MISSING:
                values.append(value)
        return values if values else _MISSING
    return _MISSING

def _values_equal(actual: Any, expected: Any) -> bool:
    if actual == expected:
        return True
    if isinstance(actual, Sequence) and not isinstance(actual, (str, bytes, Mapping)):
        return any(item == expected for item in actual)
    return False


def _comparable(actual: Any, expected: Any) -> bool:
    if isinstance(actual, (str, int, float, bool)) and isinstance(
        expected, (str, int, float, bool)
    ):
        return type(actual) is type(expected) or (
            isinstance(actual, (int, float))
            and not isinstance(actual, bool)
            and isinstance(expected, (int, float))
            and not isinstance(expected, bool)
        )
    return False


def _compare(actual: Any, operator: str, expected: Any) -> bool:
    if operator == "$eq":
        return _values_equal(actual, expected)
    if operator == "$ne":
        return not _values_equal(actual, expected)
    if operator in ("$gt", "$gte", "$lt", "$lte"):
        if actual is _MISSING or not _comparable(actual, expected):
            return False
        if operator == "$gt":
            return actual > expected
        if operator == "$gte":
            return actual >= expected
        if operator == "$lt":
            return actual < expected
        return actual <= expected
    if operator == "$in":
        if not isinstance(expected, Sequence) or isinstance(expected, (str, bytes)):
            return False
        return any(_values_equal(actual, item) for item in expected)
    if operator == "$nin":
        if not isinstance(expected, Sequence) or isinstance(expected, (str, bytes)):
            return True
        return not any(_values_equal(actual, item) for item in expected)
    if operator == "$exists":
        return bool(expected) is (actual is not _MISSING)
    if operator == "$size":
        return isinstance(actual, Sequence) and not isinstance(
            actual, (str, bytes, Mapping)
        ) and len(actual) == expected
    if operator == "$all":
        if not isinstance(actual, Sequence) or isinstance(actual, (str, bytes, Mapping)):
            return False
        if not isinstance(expected, Sequence):
            return False
        return all(any(_values_equal(item, wanted) for item in actual) for wanted in expected)
    if operator == "$elemMatch":
        if not isinstance(actual, Sequence) or isinstance(actual, (str, bytes, Mapping)):
            return False
        for item in actual:
            if isinstance(item, Mapping):
                if _matches_filter(item, expected):
                    return True
            elif _matches_filter({"": item}, expected):
                return True
        return False
    if operator == "$regex":
        if not isinstance(actual, str):
            return False
        flags = 0
        pattern = expected
        if isinstance(expected, Mapping):
            pattern = expected.get("pattern", "")
            options = str(expected.get("options", "") or "")
            if "i" in options:
                flags |= re.IGNORECASE
            if "m" in options:
                flags |= re.MULTILINE
            if "s" in options:
                flags |= re.DOTALL
        try:
            return re.search(str(pattern), actual, flags) is not None
        except re.error:
            return False
    if operator == "$not":
        return not _matches_field(actual, expected)
    raise ValueError(f"unsupported subscription filter operator `{operator}`")


def _matches_field(actual: Any, expected: Any) -> bool:
    if isinstance(expected, Mapping) and any(
        isinstance(key, str) and key.startswith("$") for key in expected
    ):
        for operator, value in expected.items():
            if not _compare(actual, operator, value):
                return False
        return True
    if actual is _MISSING:
        return expected is None
    return _values_equal(actual, expected)


def _matches_filter(document: Mapping[str, Any], condition: Any) -> bool:
    """MongoDB-style matching for the operators subscriptions commonly use."""
    if condition is None:
        return True
    if not isinstance(condition, Mapping):
        return False
    if not condition:
        return True
    for key, expected in condition.items():
        if key == "$and":
            if not isinstance(expected, Sequence) or not all(
                _matches_filter(document, item) for item in expected
            ):
                return False
        elif key == "$or":
            if not isinstance(expected, Sequence) or not any(
                _matches_filter(document, item) for item in expected
            ):
                return False
        elif key == "$nor":
            if not isinstance(expected, Sequence) or any(
                _matches_filter(document, item) for item in expected
            ):
                return False
        elif key == "$not":
            if _matches_filter(document, expected):
                return False
        elif key.startswith("$"):
            raise ValueError(f"unsupported top-level subscription operator `{key}`")
        else:
            if not _matches_field(_path_get(document, key), expected):
                return False
    return True


def _count_matches(condition: Mapping[str, Any], count: int) -> bool:
    if condition.get("gt") is not None:
        return count > int(condition["gt"])
    if condition.get("gte") is not None:
        return count >= int(condition["gte"])
    if condition.get("lt") is not None:
        return count < int(condition["lt"])
    if condition.get("lte") is not None:
        return count <= int(condition["lte"])
    if condition.get("eq") is not None:
        return count == int(condition["eq"])
    return count > 0


class SubscriptionRegistry:
    """Refreshes the logical rules the worker is allowed to evaluate."""

    def __init__(
        self,
        db: Any,
        *,
        collections: Optional[Iterable[str]] = None,
        refresh_seconds: float = 1.0,
        clock: Callable[[], int] = now_ms,
    ) -> None:
        self.db = db
        self._collections = list(collections or [])
        self._refresh_ms = max(0.0, refresh_seconds) * 1000.0
        self._clock = clock
        self._rules: dict[str, list[dict[str, Any]]] = {}
        self._next_refresh = 0

    def _collection_names(self) -> list[str]:
        if self._collections:
            return self._collections
        return [name for name in self.db.collections() if name not in INTERNAL_COLLECTIONS]

    def refresh(self, force: bool = False) -> None:
        now = self._clock()
        if not force and now < self._next_refresh:
            return
        rules: dict[str, list[dict[str, Any]]] = {}
        for name in self._collection_names():
            if name in INTERNAL_COLLECTIONS:
                continue
            try:
                current = self.db.list_subscriptions(name)
            except Exception:  # noqa: BLE001 - a dropped collection must not stop the worker
                logger.warning("could not list subscriptions for %s", name, exc_info=True)
                continue
            if current:
                rules[name] = [dict(rule) for rule in current]
        self._rules = rules
        self._next_refresh = now + self._refresh_ms
        logger.debug("refreshed subscription rules for %d collection(s)", len(rules))

    def rules(self, coll: str) -> list[dict[str, Any]]:
        self.refresh()
        return self._rules.get(coll, [])

    def all_rules(self) -> dict[str, list[dict[str, Any]]]:
        self.refresh()
        return self._rules


class SubscriptionWorker:
    """Consumes normal change events and evaluates logical subscription rules."""

    def __init__(
        self,
        db: Any,
        *,
        events: str = DEFAULT_EVENTS,
        state: str = DEFAULT_STATE,
        checkpoints: str = DEFAULT_CHECKPOINTS,
        consumer_id: str = "subscription-worker",
        collections: Optional[Iterable[str]] = None,
        handler: Optional[Callable[[dict[str, Any]], Any]] = None,
        clock: Callable[[], int] = now_ms,
        refresh_seconds: float = 1.0,
        overlap_seconds: float = 2.0,
    ) -> None:
        if not consumer_id:
            raise ValueError("consumer_id must not be empty")
        self.db = db
        self.events_name = events
        self.events = db.collection(events)
        self.state = db.collection(state)
        self.registry = SubscriptionRegistry(
            db,
            collections=collections,
            refresh_seconds=refresh_seconds,
            clock=clock,
        )
        self.consumer = EventConsumer(
            self.events,
            db.collection(checkpoints),
            consumer_id,
            clock=clock,
            overlap_seconds=overlap_seconds,
        )
        self.handler = handler
        self._clock = clock
        self._stop = False

    def stop(self) -> None:
        self._stop = True

    def reset(self) -> None:
        """Deletes only the outbox cursor; once/cooldown state is durable."""
        self.consumer.reset()

    # -- rule evaluation ---------------------------------------------
    def _state_doc(self, key: str) -> dict[str, Any]:
        doc = self.state.find_one({"_id": key})
        return dict(doc) if doc else {}

    def _save_state(self, key: str, state: dict[str, Any]) -> None:
        current = self._state_doc(key)
        changed = {
            field: value
            for field, value in state.items()
            if current.get(field) != value
        }
        if not changed:
            return
        changed["updated_at"] = self._clock()
        self.state.update({"_id": key}, {"$set": changed}, upsert=True)

    def _emit(self, rule: Mapping[str, Any], source: Mapping[str, Any], count: Optional[int], aggregation: Any) -> None:
        coll = str((source.get("payload") or {}).get("coll") or "")
        op = str((source.get("payload") or {}).get("op") or "")
        name = str(rule.get("name") or "")
        event = {
            "_id": new_event_id(),
            "type": str(rule.get("event_type") or f"subscription.{name}"),
            "doc_id": source.get("doc_id"),
            "payload": {
                "subscription": name,
                "coll": coll,
                "op": op,
                "before": (source.get("payload") or {}).get("before"),
                "after": (source.get("payload") or {}).get("after"),
                "count": count,
                "aggregation": aggregation,
                "source_event_id": source.get("_id"),
            },
            "created_at": self._clock(),
        }
        if self.handler is not None:
            self.handler(event)
        else:
            self.events.insert(event)

    def _evaluate_rule(
        self,
        rule: Mapping[str, Any],
        source: Mapping[str, Any],
        *,
        now: int,
    ) -> None:
        payload = source.get("payload") or {}
        coll = str(payload.get("coll") or "")
        op = str(payload.get("op") or "")
        name = str(rule.get("name") or "")
        if not coll or not name:
            return
        created_at = int(rule.get("created_at") or 0)
        if created_at and int(source.get("created_at") or 0) < created_at:
            return
        expires_at = int(rule.get("expires_at") or 0)
        if expires_at and now >= expires_at:
            return
        ops = rule.get("ops") or []
        if ops and op not in ops:
            return

        condition_doc = payload.get("before") if op == "delete" else payload.get("after")
        if not isinstance(condition_doc, Mapping):
            condition_doc = {}
        filter_ok = _matches_filter(condition_doc, rule.get("filter"))

        count: Optional[int] = None
        count_ok = True
        count_rule = rule.get("count")
        if isinstance(count_rule, Mapping):
            count_filter = count_rule.get("filter") or {}
            count = int(self.db.collection(coll).count(count_filter))
            count_ok = _count_matches(count_rule, count)

        aggregation: Any = None
        aggregate_ok = True
        pipeline = rule.get("aggregate")
        if pipeline is not None:
            rows = list(self.db.collection(coll).aggregate(list(pipeline)))
            aggregation = rows
            aggregate_ok = bool(rows)

        matched = filter_ok and count_ok and aggregate_ok
        key = f"{coll}:{name}"
        state = self._state_doc(key)
        once = bool(rule.get("once"))
        cooldown = int(rule.get("cooldown_seconds") or 0)
        last_emitted = int(state.get("last_emitted_at") or 0)
        cooldown_ok = cooldown <= 0 or now - last_emitted >= cooldown * 1000
        should_emit = (
            matched
            and cooldown_ok
            and (not once or not bool(state.get("last_matched")))
        )
        if should_emit:
            self._emit(rule, source, count, aggregation)
            state["last_emitted_at"] = now
        state["last_matched"] = matched
        self._save_state(key, state)

    def _is_change_event(self, event: Mapping[str, Any]) -> bool:
        if str(event.get("type") or "").startswith("subscription."):
            return False
        payload = event.get("payload") or {}
        if payload.get("subscription") is not None:
            return False
        coll = payload.get("coll")
        op = payload.get("op")
        if not isinstance(coll, str) or op not in CHANGE_OPS:
            return False
        if coll in INTERNAL_COLLECTIONS:
            return False
        return str(event.get("type") or "") == f"{coll}.{op}"

    def run_once(self, *, limit: int = 100) -> int:
        """Processes one outbox batch and advances the cursor after success."""
        self.registry.refresh(force=True)
        events = self.consumer.fetch(limit=limit)
        if not events:
            return 0
        processed: list[dict[str, Any]] = []
        for event in events:
            if not self._is_change_event(event):
                processed.append(event)
                continue
            coll = str((event.get("payload") or {}).get("coll"))
            rules = self.registry.rules(coll)
            now = self._clock()
            try:
                for rule in rules:
                    self._evaluate_rule(rule, event, now=now)
            except Exception:  # noqa: BLE001 - retry the event on the next poll
                logger.exception(
                    "subscription evaluation failed for event %s", event.get("_id")
                )
                break
            processed.append(event)
        self.consumer.advance(processed)
        return len(processed)

    def run_forever(self, *, poll_interval: float = 1.0, limit: int = 100) -> None:
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        import time

        while not self._stop:
            processed = self.run_once(limit=limit)
            if processed < limit:
                time.sleep(poll_interval)
