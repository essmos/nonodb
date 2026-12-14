"""Small, non-invasive background job helpers for NonoDB.

This package does not extend the daemon. Jobs are ordinary documents in a
regular collection, and workers are ordinary clients using the HTTP/UDS API.
"""

from .events import (
    EventConsumer,
    EventProducer,
    EventRunner,
    event_timestamp_ms,
    new_event_id,
)
from .subscriptions import SubscriptionRegistry, SubscriptionWorker
from .jobs import (
    DEFAULT_MAX_ATTEMPTS,
    Job,
    JobQueue,
    JobQueueLayoutError,
    JobRunner,
    backoff_seconds,
    now_ms,
)

__all__ = [
    "DEFAULT_MAX_ATTEMPTS",
    "EventConsumer",
    "EventProducer",
    "EventRunner",
    "Job",
    "JobQueue",
    "JobQueueLayoutError",
    "JobRunner",
    "SubscriptionRegistry",
    "SubscriptionWorker",
    "backoff_seconds",
    "event_timestamp_ms",
    "new_event_id",
    "now_ms",
]
