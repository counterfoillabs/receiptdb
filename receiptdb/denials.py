"""How many access denials the server records as events (roadmap M3-22): every 401 and 403 is an `access_denied`
event in the audit log, up to RECEIPTDB_DENIALS_PER_MINUTE per schema and process, so a flood of bad credentials
can't fill the permanent log. Past the limit a denial is counted (the metric `receiptdb_access_denials_total` counts
every one) and the next one recorded carries how many were not (`suppressed`)."""

from __future__ import annotations

import threading
import time


class Limiter:
    """A token bucket per schema: `per_minute` denials at once, refilled at `per_minute` a minute (`ratelimit`'s
    buckets, so the schemas a stream of denials names can't grow the table without bound)."""

    def __init__(self, per_minute: int, clock=time.monotonic):
        from .ratelimit import KeyedBuckets
        self.per_minute = per_minute
        self._buckets = KeyedBuckets(per_minute / 60.0, per_minute, clock=clock)
        self._lock = threading.Lock()
        self._suppressed: dict[str, int] = {}

    def admit(self, schema: str) -> int | None:
        """None when this denial is over the limit (counted as suppressed); otherwise the count suppressed since the
        last one recorded in `schema`, which this one carries."""
        if self._buckets.take(schema):
            with self._lock:
                self._suppressed[schema] = self._suppressed.get(schema, 0) + 1
            return None
        with self._lock:
            return self._suppressed.pop(schema, 0)

    def suppressing(self, schema: str) -> bool:
        with self._lock:
            return self._suppressed.get(schema, 0) == 1
