"""/v1/status's exact counts at any size (GH-16).

Records by status and kind and the search index's vector counts are exact counts, scans whose cost grows with the
ledger (3.0 s and 1.0 s at 10M chunks). A status call counts inline while `records` and `vectors` are at most
`ledger.COUNT_EXACT_BYTES`; past it, it serves the last counts a background count took. A status call whose counts are
older than RECEIPTDB_STATUS_COUNTS_INTERVAL queues its schema (once: a schema queued or counting isn't queued again),
and RECEIPTDB_STATUS_COUNTS_WORKERS threads per process (1) count the queue in order, each on a direct connection of
its own, exiting when it is empty (incarnation.PrepareQueue's pattern): 500 tenants polled at once are 500 counts one
after another, not 500 at a time. No polling, no counts. Before a large ledger's first count is in, a call says
`counts: "pending"` with the planner's row estimates, never a sample. Each process counts on its own.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from collections.abc import Callable
from datetime import datetime, timezone

log = logging.getLogger("receiptdb.server")

RETRY_SECONDS = 60.0  # a failed count: the next status call queues it again after this (or the interval), not at once
GONE = object()       # what `count` returns for a schema without a ledger (a tenant dropped): its entries go
STATEMENT_SECONDS = 60.0  # a count's statement_timeout, or the operator's RECEIPTDB_STATEMENT_TIMEOUT where higher
LOCK_SECONDS = 5.0        # its lock_timeout, or RECEIPTDB_LOCK_TIMEOUT where higher
EVICT_INTERVALS = 10  # an entry nobody has asked for in this many intervals (a tenant dropped, a model replaced) goes


class StatusCounts:
    """Each (schema, model)'s last exact counts and the queue of schemas to count.

    `count(schema, model)` returns `Ledger.status_counts`, or GONE when the schema holds no ledger; `start(target)`
    starts a worker (a daemon thread by default; tests run `target` themselves)."""

    def __init__(self, interval: float, count: Callable[[str, str | None], object], workers: int = 1,
                 start: Callable[[Callable[[], None]], None] | None = None, clock: Callable[[], float] = time.monotonic):
        self.interval = interval
        self.workers = max(1, workers)
        self._count = count
        self._start = start or (lambda target: threading.Thread(target=target, name="status-counts",
                                                                 daemon=True).start())
        self._clock = clock
        self._lock = threading.Lock()
        self._cache: dict[tuple[str, str | None], dict] = {}   # {"at", "value"} of the last count that succeeded
        self._errors: dict[tuple[str, str | None], dict] = {}  # the last count's failure, until one succeeds
        self._asked: dict[tuple[str, str | None], float] = {}  # when a status call last wanted it
        self._failed: dict[tuple[str, str | None], float] = {}  # when its last count failed, until one succeeds
        self._evicted_at: float | None = None
        self._waiting: deque[tuple[str, str | None]] = deque()
        self._queued: set[str] = set()  # schemas queued or counting
        self.counting = 0  # workers running

    def cached(self, schema: str, model: str | None) -> tuple[dict | None, float | None, dict | None]:
        """The last counts of `schema` for `model`, their age in seconds (None, None: none yet) and the last count's
        failure since (None: none); queues the schema when its counts are missing or older than the interval."""
        key = (schema, model)
        now = self._clock()
        start = False
        with self._lock:
            self._asked[key] = now
            self._evict(now)
            entry = self._cache.get(key)
            age = None if entry is None else now - entry["at"]
            failed = self._failed.get(key)
            # due when older than the interval; a count that failed is queued again after the interval or a minute
            # from its failure (not its queueing: a count that waited, then failed, still waits), not on every call
            due = (age is None or age >= self.interval) and \
                (failed is None or now - failed >= min(self.interval, RETRY_SECONDS))
            if due and schema not in self._queued:
                self._queued.add(schema)
                self._waiting.append(key)
            if self._waiting and self.counting < self.workers:
                self.counting += 1
                start = True
            error = self._errors.get(key)
        if start:
            try:
                self._start(self.drain)
            except Exception as e:  # noqa: BLE001 - no thread: the slot back, the queue kept for the next call
                with self._lock:
                    self.counting -= 1
                log.warning("starting the count of /v1/status's records and vectors failed: %s", e)
        return (None, None, error) if entry is None else (entry["value"], age, error)

    def queued(self, schema: str) -> bool:
        with self._lock:
            return schema in self._queued

    def _evict(self, now: float) -> None:
        """Entries nobody has asked for in EVICT_INTERVALS intervals (at least an hour): a dropped tenant's, a
        replaced model's. Under the lock; at most once a minute, so a poll costs a dictionary walk only then."""
        if self._evicted_at is not None and now - self._evicted_at < 60.0:
            return
        self._evicted_at = now
        horizon = max(EVICT_INTERVALS * self.interval, 3600.0)
        for key in [k for k, at in self._asked.items() if now - at >= horizon and k[0] not in self._queued]:
            self._forget(key)

    def _forget(self, key: tuple[str, str | None]) -> None:
        for table in (self._cache, self._errors, self._asked, self._failed):
            table.pop(key, None)

    def drain(self) -> None:
        """A worker: counts the queue in order, and exits when it is empty. Its slot (`counting`) is given back
        however it ends, a BaseException included, so the queue never waits for a worker that is gone."""
        released = False
        try:
            while True:
                with self._lock:
                    if not self._waiting:
                        self.counting -= 1  # in the same step as the check: a call queueing now starts a worker
                        released = True
                        return
                    key = self._waiting.popleft()
                started = self._clock()
                try:
                    value = self._count(*key)
                    with self._lock:
                        if value is GONE:  # a tenant dropped: nothing of it kept, nothing created
                            self._forget(key)
                        else:
                            self._cache[key] = {"at": started, "value": value}
                            self._errors.pop(key, None)
                            self._failed.pop(key, None)
                except Exception as e:  # noqa: BLE001 - the last counts stand; a later poll queues it again
                    log.warning("counting /v1/status's records and vectors in schema %s failed: %s", key[0], e)
                    with self._lock:
                        self._failed[key] = self._clock()
                        self._errors[key] = {"at": datetime.now(timezone.utc).isoformat(),
                                             "error": f"{type(e).__name__}: {e}"}
                finally:
                    with self._lock:
                        self._queued.discard(key[0])
        finally:
            if not released:
                with self._lock:
                    self.counting -= 1
