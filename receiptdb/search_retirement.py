"""Search reads live data by default (finding GH-12): the server takes retracted, superseded, stale and held passages
out of the full-text index search reads, and such vectors out of an exact search when their model has no index
(`Ledger.retire_for_search`), in the background.

A status change (a cascade, a hold) pokes its ledger's schema. One worker thread a process takes the poked schemas
one at a time, each a few seconds after its poke (`DELAY`, so a burst of retractions makes one run) and at most once in
RECEIPTDB_SEARCH_RETIRE_INTERVAL seconds; a schema poked meanwhile waits for its interval. A run that isn't caught up
(a change not yet committed, a record a lock kept, a run capped at its rows) or that failed is tried again by
itself after a backoff that doubles from `DELAY` up to the interval, so it doesn't wait for the next status change; one
another process's run holds (busy) is that run's to finish.
Every RECEIPTDB_SEARCH_RETIRE_FULL_INTERVAL seconds a ledger's run walks every live passage, a safety net (the ledger
keeps the time): the worker looks in on every ledger it tracks (the default one and the tenants) once an hour, or at
that interval if shorter, so a quiet ledger gets its walk too; a look that finds no walk due reads only the changes
since the last run, usually none. A ledger that is gone (a tenant removed) is
forgotten. `0` turns it off.
"""

from __future__ import annotations

import logging
import random
import threading
import time
from collections.abc import Callable

log = logging.getLogger("receiptdb.server")

DELAY = 5.0  # seconds from a poke to its run: the burst it belongs to, and the cascade's commit, come first
DOWN_MAX = 300.0  # the longest wait between probes while the database is away


class SearchRetirement:
    """The schemas due a run and the one worker that runs them. `run(schema)` retires on a connection of its own and
    returns `Ledger.retire_for_search`'s result, `{"gone": True}` for a ledger that no longer exists, or `{}` for a
    failure; `spawn` starts the worker, a thread by default; `clock` and `wait` (seconds; True once stopped) are
    injectable for tests."""

    def __init__(self, interval: float, run: Callable[[str], dict], spawn: Callable[[Callable[[], None]], None] | None = None,
                 clock: Callable[[], float] = time.monotonic, wait: Callable[[float], bool] | None = None,
                 delay: float | None = None, check_every: float = 0.0,
                 jitter: Callable[[float], float] | None = None, probe: Callable[[], bool] | None = None,
                 on_failure: Callable[[str, str], None] | None = None):
        self.interval = interval
        self._run = run
        self._spawn = spawn or (lambda work: threading.Thread(target=work, name="search-retirement", daemon=True).start())
        self._stopped = threading.Event()
        self._clock, self._wait = clock, wait or self._stopped.wait
        self._delay = DELAY if delay is None else delay
        self._lock = threading.Lock()
        self._due: dict[str, float] = {}      # schema -> when it may run (its poke plus the delay, or its interval's end)
        self._last: dict[str, float] = {}     # schema -> when its last run started
        self._backoff: dict[str, float] = {}  # schema -> the wait before its next retry
        self._tracked: set[str] = set()       # schemas looked in on every `check_every` seconds (0: never)
        self.check_every = check_every
        # A first look anywhere in the interval (GK-4): every process tracks every ledger at its start, and their looks
        # spread over the hour instead of all falling at start + interval.
        self._jitter = jitter or (lambda span: random.uniform(0.0, span))
        self._working = False
        # The database away. A run that reports `down` (the database gone, by pooling) is checked by `probe`, a
        # connection and `SELECT 1` of no schema's: only a failed probe is an outage. Then the whole worker waits on
        # the probe alone, its wait doubling from DELAY to DOWN_MAX, and no ledger runs; once it succeeds, the runs
        # held meanwhile (due by then) resume each at a random moment in the next minute, and later ones keep their
        # times. A probe that succeeds while one schema's runs keep failing makes that schema's failure its own: its
        # backoff, the others running on (a ledger whose backend keeps dying starves nothing). So an outage costs one
        # connection attempt a probe, whatever the number of ledgers.
        self._probe = probe or (lambda: True)
        self._on_failure = on_failure or (lambda schema, why: None)
        self._poked: set[str] = set()  # schemas due because of a status change (not a look or a retry)
        self._down_wait = 0.0
        self._down_until = 0.0
        self._outage = False

    def poke(self, schema: str) -> None:
        """A status change in `schema`: run there soon, unless it ran less than an interval ago (then at its end)."""
        if self.interval <= 0 or self._stopped.is_set():
            return
        now = self._clock()
        with self._lock:
            last = self._last.get(schema)
            self._poked.add(schema)
        self._schedule(schema, max(now + self._delay, (last + self.interval) if last is not None else 0.0))

    def _schedule(self, schema: str, at: float) -> None:
        with self._lock:
            self._due[schema] = min(self._due.get(schema, at), at)
            start = not self._working
            self._working = True
        if start:
            self._spawn(self._work)

    def track(self, schemas) -> None:
        """Look in on these ledgers every `check_every` seconds, poked or not (the daily full walk's timer)."""
        if self.interval <= 0 or self.check_every <= 0 or self._stopped.is_set():
            return
        with self._lock:
            new = [s for s in schemas if s not in self._tracked]
            self._tracked.update(new)
        for schema in new:
            self._schedule(schema, self._clock() + self._jitter(self.check_every))

    def forget(self, schema: str) -> None:
        with self._lock:
            self._tracked.discard(schema)
            for d in (self._due, self._last, self._backoff):
                d.pop(schema, None)

    def retain(self, schemas) -> None:
        """Forget every schema not in `schemas` (the tenants listed now, and the default schema)."""
        keep = set(schemas)
        with self._lock:
            self._tracked &= keep
            for d in (self._due, self._last, self._backoff):
                for s in [s for s in d if s not in keep]:
                    del d[s]

    def stop(self) -> None:
        """At shutdown: the worker ends at its next wait, and pokes are ignored."""
        self._stopped.set()

    def _work(self) -> None:
        try:
            while not self._stopped.is_set():
                if self._outage:  # the database away: the probe alone, at its time
                    wait = self._down_until - self._clock()
                    if wait > 0:
                        if self._wait(min(wait, self._delay)):
                            return
                        continue
                    if self._probed():
                        self._resume()
                    else:
                        self._down_wait = min(self._down_wait * 2, DOWN_MAX)
                        self._down_until = self._clock() + self._down_wait
                    continue
                with self._lock:
                    if not self._due:
                        self._working = False  # under the lock: a poke from now on starts a worker of its own
                        return
                    schema, at = min(self._due.items(), key=lambda kv: kv[1])
                wait = at - self._clock()
                if wait > 0:
                    if self._wait(min(wait, self._delay)):  # a nearer poke may come meanwhile: look again soon
                        return
                    continue
                with self._lock:
                    self._due.pop(schema, None)
                    self._last[schema] = self._clock()
                try:
                    result = self._run(schema)
                except Exception as e:  # noqa: BLE001 - `run` reports its own; this is the last line
                    log.warning("taking retired records out of what search reads in schema %s failed: %s", schema, e)
                    result = {}
                if result.get("down"):
                    if not self._probed():
                        with self._lock:  # an outage: this run held with the others, the worker on the probe
                            now = self._clock()
                            self._due[schema] = min(self._due.get(schema, now), now)
                            self._outage, self._down_wait, self._down_until = True, self._delay, now + self._delay
                        log.warning("the database is away: taking retired records out of what search reads waits "
                                    "for it")
                        continue  # a poked run stays poked: once back, it comes within the minute
                with self._lock:
                    self._poked.discard(schema)
                    # The database answers: the lost connection is this ledger's own failure (its backend dies, a proxy
                    # cuts it), reported and counted as such, and it backs off below while the others run on.
                    why = result.get("error") or "its connection was lost"
                    log.warning("taking retired records out of what search reads in schema %s failed: %s (the "
                                "database itself answers); trying it again after a backoff", schema, why)
                    self._on_failure(schema, why)
                if result.get("gone"):
                    self.forget(schema)
                    continue
                if result.get("retired") or result.get("vectors_retired"):
                    log.info("took %d passages and %d vectors no longer active out of what search reads in schema %s",
                             result.get("retired", 0), result.get("vectors_retired", 0), schema)
                if result.get("caught_up") or result.get("busy"):  # busy: another process's run has it in hand
                    with self._lock:
                        self._backoff.pop(schema, None)
                else:
                    self._retry_later(schema)  # failed, capped, a commit to wait for or a lock skipped
                if schema in self._tracked:  # the next look, whatever pokes come meanwhile
                    with self._lock:
                        at = self._clock() + self.check_every
                        self._due[schema] = min(self._due.get(schema, at), at)
        except BaseException:
            with self._lock:
                self._working = False
            raise
        with self._lock:
            self._working = False  # stopped

    def _probed(self) -> bool:
        try:
            return bool(self._probe())
        except Exception:  # noqa: BLE001 - a probe that fails is the answer
            return False

    def _resume(self) -> None:
        """The database back: each run held meanwhile (due by now) restarts at a random moment, a run due later keeps
        its time. A held status change within the next minute; a held look or retry across the whole look interval
        (`check_every`, or the run interval), a fresh phase each, so a long outage that held every ledger's look
        doesn't leave them all in one minute, hour after hour (GK-4)."""
        with self._lock:
            self._outage, self._down_wait = False, 0.0
            now = self._clock()
            soon = min(60.0, max(self.interval, self._delay))
            spread = max(self.check_every, self.interval, self._delay)
            for s, at in self._due.items():
                if at <= now:
                    self._due[s] = now + self._jitter(soon if s in self._poked else spread)
        log.info("the database is back: taking retired records out of what search reads resumes")

    def _retry_later(self, schema: str) -> None:
        with self._lock:
            wait = min(self._backoff.get(schema, self._delay / 2) * 2, max(self.interval, self._delay))
            self._backoff[schema] = wait
            at = self._clock() + wait
            self._due[schema] = min(self._due.get(schema, at), at)  # the worker running now takes it
