"""How many access denials the server records as events (roadmap M3-22), and how often it says so in its log.

Every 401 and 403 is an `access_denied` event in the audit log, within two limits, so a flood of bad credentials
can't fill the permanent log:

- every denial counts against its schema's bucket: RECEIPTDB_DENIALS_PER_MINUTE at once, refilled at that a minute,
  per schema and process (as before);
- a denial by no known key (a wrong or removed key, no key, a token that doesn't verify) also counts against its
  source's buckets, which keep the same burst but refill one a minute (GJ-6): the client's address (the peer, or the
  forwarded client only from a proxy RECEIPTDB_FORWARDED_ALLOW_IPS trusts) and, when one was presented, the key's
  non-secret ID (`rdb_<id>`). It is recorded only with a token from each, so one stale client (a removed tenant's,
  say) records its burst and then at most one event a minute, and a client rotating key IDs from one address no more;
  one rotating addresses is held to the schema's limit.

Past a limit a denial is counted (the metric `receiptdb_access_denials_total` counts every one) and the next one
recorded in the same stream (the address for no known key, else the schema) carries how many were not (`suppressed`):
each suppressed denial is counted in exactly one stream, so the counts are exact. The tables are bounded
(`ratelimit.CAP` each; addresses and key IDs apart, so new key IDs never evict an address); a source evicted from
one starts again with its burst, and its uncarried count is lost (the metric has it).

The log (GH-5): the first suppression in a schema after a quiet minute logs one warning, then at most one summary a
minute while suppression lasts, with the exact count; a minute with none ends it, and `flush` gives the summaries
still owed: `due` an episode's after its quiet minute (the server asks on its database watch's timer), `flush` all at
shutdown."""

from __future__ import annotations

import threading
import time
from collections import OrderedDict

from .ratelimit import CAP, KeyedBuckets, address_key

MINUTE = 60.0


class Limiter:
    """The schemas' buckets, the sources' and the schemas' suppression episodes for the log."""

    def __init__(self, per_minute: int, clock=time.monotonic, cap: int = CAP):
        self.per_minute, self.clock, self.cap = per_minute, clock, cap
        self._buckets = KeyedBuckets(per_minute / 60.0, per_minute, cap=cap, clock=clock)
        self._lock = threading.Lock()
        self._suppressed: dict[str, int] = {}  # schema -> suppressed since its last recorded denial by a known key
        # address -> [tokens, when, suppressed since its last recorded denial], and key ID -> [tokens, when, 0]; least
        # recently used first. Two tables, so a stream of new key IDs can never evict an address and give it a fresh
        # burst (Fable's second review of GJ-6), and a refused denial stores its key ID only if it was there already.
        self._addresses: OrderedDict[str, list] = OrderedDict()
        self._keys: OrderedDict[str, list] = OrderedDict()
        # schema -> [since, last line, last suppression, suppressed not yet in a line]
        self._episodes: dict[str, list] = {}
        self._lines: dict[str, list[str]] = {}  # schema -> lines owed to the log, taken by `report`

    def admit(self, schema: str) -> int | None:
        """A denial by a known key: None when it is over the schema's limit (counted as suppressed); otherwise the
        count suppressed since the last one recorded in `schema`, which this one carries."""
        if self._buckets.take(schema):
            with self._lock:
                self._suppressed[schema] = self._suppressed.get(schema, 0) + 1
                self._suppress(schema)
            return None
        with self._lock:
            return self._suppressed.pop(schema, 0)

    def admit_source(self, schema: str, address: str, key: str | None = None) -> int | None:
        """A denial by no known key from `address` (presenting `key`'s ID, or none), filed in `schema`: recorded when
        the address's bucket, the key's and the schema's all have a token (each spent only then), returning the count
        of the address's denials not recorded since its last one; otherwise None, counted against the address."""
        now = self.clock()
        with self._lock:
            tokens, suppressed = self._refill(self._addresses, address, now)
            known = key is not None and key in self._keys
            key_tokens = self._refill(self._keys, key, now)[0] if key is not None else 0.0
            if tokens >= 1.0 and (key is None or key_tokens >= 1.0) and not self._buckets.take(schema):
                if key is not None:
                    self._put(self._keys, key, key_tokens - 1.0, now, 0)
                self._put(self._addresses, address, tokens - 1.0, now, 0)
                return suppressed
            if known:  # a refused one's new key ID isn't stored: refusals can't churn the table
                self._put(self._keys, key, key_tokens, now, 0)
            self._put(self._addresses, address, tokens, now, suppressed + 1)
            self._suppress(schema)
            return None

    def _refill(self, table: OrderedDict, source: str, now: float) -> tuple[float, int]:
        """`source`'s tokens now and its suppressed count, taken out of `table` (`_put` puts it back)."""
        tokens, then, suppressed = table.pop(source, (float(self.per_minute), now, 0))
        return min(float(self.per_minute), tokens + (now - then) / MINUTE), suppressed

    def _put(self, table: OrderedDict, source: str, tokens: float, now: float, suppressed: int) -> None:
        table[source] = [tokens, now, suppressed]  # at the end: most recently used
        while len(table) > self.cap:
            table.popitem(last=False)

    def _suppress(self, schema: str) -> None:
        """One more suppressed denial in `schema` (under the lock): the lines it makes owed to the log."""
        now = self.clock()
        lines = self._lines.setdefault(schema, [])
        episode = self._episodes.get(schema)
        if episode is not None and now - episode[2] >= MINUTE:  # a quiet minute ended it: its tail first
            if episode[3]:
                lines.append(self._summary(schema, episode, now))
            episode = None
        if episode is None:
            self._episodes[schema] = [now, now, now, 1]  # this one is in the first summary
            lines.append(f"over RECEIPTDB_DENIALS_PER_MINUTE ({self.per_minute}) access denials in {schema}: counting "
                         "the rest until the rate falls, with a summary at most once a minute")
            return
        episode[2] = now
        episode[3] += 1
        if now - episode[1] >= MINUTE:
            lines.append(self._summary(schema, episode, now))

    @staticmethod
    def _summary(schema: str, episode: list, now: float) -> str:
        """The count since the last line, over the time to the last suppression (a quiet minute isn't in it)."""
        line = (f"{episode[3]} access denials in {schema} were counted and not recorded as events in "
                f"{max(1, round(episode[2] - episode[1]))} s")
        episode[1], episode[3] = now, 0
        return line

    def report(self, schema: str) -> list[str]:
        """The lines owed to the log for `schema` since the last call: the warning when suppression starts, a summary
        at most once a minute while it lasts. Empty mostly."""
        with self._lock:
            return self._lines.pop(schema, [])

    def due(self) -> list[str]:
        """The summaries of episodes a quiet minute has ended (each then forgotten): their last count, logged without
        waiting for the next flood or the stop."""
        now = self.clock()
        with self._lock:
            lines = []
            for schema, episode in list(self._episodes.items()):
                if now - episode[2] >= MINUTE:
                    if episode[3]:
                        lines.append(self._summary(schema, episode, now))
                    del self._episodes[schema]
            return lines

    def flush(self) -> list[str]:
        """Every line still owed, and a summary of each episode's count not yet in one: the server's stop."""
        now = self.clock()
        with self._lock:
            lines = [line for owed in self._lines.values() for line in owed]
            self._lines.clear()
            for schema, episode in self._episodes.items():
                if episode[3]:
                    lines.append(self._summary(schema, episode, now))
            self._episodes.clear()
            return lines


def sources(authorization: str | None, host: str | None) -> tuple[str, str | None]:
    """The buckets a denial by no known key is charged to: the client's address (`ratelimit.address_key`: an IPv6 one
    by its /64; `none` for an in-process caller), and the presented key's ID (`rdb_<id>_<secret>`'s, not secret), or
    None when no such key was presented."""
    address = "address:" + address_key(host) if host else "address:none"
    if authorization and authorization.startswith("Bearer rdb_"):
        parts = authorization.removeprefix("Bearer ").split("_", 2)
        if len(parts) == 3 and parts[1]:
            return address, "key:rdb_" + parts[1][:64]
    return address, None
