"""Token buckets by key, bounded in memory (roadmap M5-02, ADR-0033 and section FH).

One class serves the server's three limits: requests per caller (`RECEIPTDB_RATE_LIMIT`), failed authentications per
client address (`RECEIPTDB_AUTH_FAILURES_PER_MINUTE`), and the denials recorded per schema (`denials.Limiter`). Each
bucket holds up to `burst` tokens and refills at `rate` a second; `take` spends one, or says how long until one is
there, and `give_back` returns one. The table is capped (`cap` keys, least recently used evicted first): a stream of
new keys, from IPv6 addresses say, can't grow it without bound, and a key evicted starts again full, which errs toward
letting a request through. Buckets are per process: with N replicas of W workers a caller may make N x W times the rate.
`FailureThrottle` is the failed-authentication throttle's use of one table: a token held while a credential is compared.
"""

from __future__ import annotations

import ipaddress
import threading
import time
from collections import OrderedDict

CAP = 10_000  # keys a table holds; at ~200 bytes a bucket, about 2 MB a table


class KeyedBuckets:
    def __init__(self, rate: float, burst: float, cap: int = CAP, clock=time.monotonic):
        if rate <= 0 or burst < 1:
            raise ValueError("a bucket needs a positive rate and room for at least one token")
        self.rate, self.burst, self.cap, self.clock = float(rate), float(burst), cap, clock
        self._lock = threading.Lock()
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()  # key -> (tokens, when)

    def take(self, key: str) -> float:
        """Spend a token from `key`'s bucket: 0.0 when there was one, else the seconds until there will be."""
        now = self.clock()
        with self._lock:
            tokens, then = self._buckets.pop(key, (self.burst, now))
            tokens = min(self.burst, tokens + (now - then) * self.rate)
            if tokens >= 1.0:
                self._put(key, tokens - 1.0, now)
                return 0.0
            self._put(key, tokens, now)
            return (1.0 - tokens) / self.rate

    def give_back(self, key: str) -> None:
        """Return a token `take` spent, up to the burst: a check that charges first and refunds what turned out not to
        count (`FailureThrottle`). A key evicted since starts full anyway, so it's left alone."""
        now = self.clock()
        with self._lock:
            if key in self._buckets:
                tokens, then = self._buckets.pop(key)
                self._put(key, min(self.burst, tokens + (now - then) * self.rate + 1.0), now)

    def _put(self, key: str, tokens: float, now: float) -> None:
        self._buckets[key] = (tokens, now)  # moved to the end: most recently used
        while len(self._buckets) > self.cap:
            self._buckets.popitem(last=False)

    def __len__(self) -> int:
        with self._lock:
            return len(self._buckets)


# The longest a request waits at the failed-authentication throttle for the comparisons that hold its address's last
# tokens: a comparison is microseconds for the API key and a key's lookup in Enterprise, so the wait is over long before
# this; it bounds a request's stay behind an authenticator that hangs.
PATIENCE = 5.0


class FailureThrottle:
    """The failed-authentication throttle (ADR-0033): a request takes one of its address's tokens before its
    credential is compared (`enter`) and says how the comparison ended (`leave`): a failure keeps the token spent,
    anything else gives it back. Taking it first is what bounds a burst: with a gate that only read the bucket, every
    request sent at once was compared (GA-7).

    A request that finds no token while comparisons from its address are still under way waits for them instead of
    being refused: they may give their tokens back, and until they end nobody knows whether the address has failed.
    So requests with the right credential sent together are never refused for each other (at most as many are
    compared at once as the address has tokens), and wrong ones sent together are compared no more often than the
    limit allows: the rest wait, find the tokens spent and get the refusal. An address with no token and no comparison
    under way is refused at once."""

    def __init__(self, buckets: KeyedBuckets, patience: float = PATIENCE):
        self.buckets, self.patience = buckets, patience
        self._changed = threading.Condition()
        self._held: dict[str, int] = {}  # address -> comparisons under way; no entry when none (bounded by requests)

    def enter(self, key: str) -> float:
        """Take a token for a comparison: 0.0 when taken (`leave` must follow), else the seconds to retry after."""
        deadline = time.monotonic() + self.patience
        with self._changed:
            while True:
                wait = self.buckets.take(key)
                if not wait:
                    self._held[key] = self._held.get(key, 0) + 1
                    return 0.0
                left = deadline - time.monotonic()
                if not self._held.get(key):
                    return wait
                if left <= 0:
                    return min(wait, 1.0)  # comparisons still hold the tokens: they may be back any moment
                self._changed.wait(left)

    def leave(self, key: str, failed: bool) -> None:
        """The comparison `enter` admitted has ended: its token stays spent when it `failed`, else goes back."""
        with self._changed:
            held = self._held.get(key, 0) - 1
            if held > 0:
                self._held[key] = held
            else:
                self._held.pop(key, None)
            if not failed:
                self.buckets.give_back(key)
            self._changed.notify_all()


def address_key(host: str) -> str:
    """The key a client address is throttled by: an IPv4 address as itself, an IPv6 one by its /64 (one host can hold
    a whole /64, so per address it would never run out). A host that is no IP address (a forwarded header's free text)
    is one bounded key, `invalid`, rather than a key the client chooses; a request with no client isn't throttled, so
    `host` is never empty here."""
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return "invalid"
    if ip.version == 4:
        return str(ip)
    if ip.ipv4_mapped is not None:  # an IPv4 client on a dual-stack socket
        return str(ip.ipv4_mapped)
    return str(ipaddress.ip_network(f"{ip}/64", strict=False))
