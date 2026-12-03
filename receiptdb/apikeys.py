"""Rotating the API key, and `/metrics` behind its token (ADR-0033, roadmap M5-02, decision 89).

`RECEIPTDB_API_KEY_PREVIOUS` is the key being rotated out: accepted beside `RECEIPTDB_API_KEY` until
`RECEIPTDB_API_KEY_PREVIOUS_UNTIL`, then refused like any wrong key. A rotation is two rolling restarts: the new key as
`RECEIPTDB_API_KEY` and the old as `_PREVIOUS` with an `_UNTIL`; the clients moved; `_PREVIOUS` removed (or left to
lapse). A request with either acts as `api-key`; the previous key's use is counted
(`receiptdb_api_key_requests_total{form}`) and its first use in a process is a warning naming the time left.

`key_rules` is the one validator `receipt config check` and the server's start both run; `metrics_rule` says what
`/metrics` does when the API is authenticated and no metrics token is set: it answers 401, unless
`RECEIPTDB_METRICS_PUBLIC` says it is meant to be open.
"""

import threading
from datetime import datetime, timedelta, timezone

OVERLAP_CAP = timedelta(days=7)  # the webhook secret's window (ADR-0028), the one precedent for an overlap
SHORT_KEY = 32  # characters: under it, a key is in reach of a scan the throttle doesn't stop by default


def key_rules(v: dict, now: datetime | None = None, invalid=frozenset()) -> tuple[list[str], list[str]]:
    """(errors, warnings) for the API key and its previous form, over parsed settings `v`. Errors refuse to start;
    a previous key past its end only warns, so a replica restarted after the window still starts (decision 89 (7)).
    `invalid` names the settings whose values didn't parse: their own error says so, and isn't said twice."""
    now = now or datetime.now(timezone.utc)
    key, previous, until = v.get("RECEIPTDB_API_KEY"), v.get("RECEIPTDB_API_KEY_PREVIOUS"), v.get("RECEIPTDB_API_KEY_PREVIOUS_UNTIL")
    errors, warnings = [], []
    if key and len(key) < SHORT_KEY:
        warnings.append(f"RECEIPTDB_API_KEY is {len(key)} characters: use at least {SHORT_KEY} (`openssl rand -hex 32` "
                        "makes one), since nothing throttles a scan of keys by default")
    if previous:
        if not key:
            errors.append("RECEIPTDB_API_KEY_PREVIOUS is set but RECEIPTDB_API_KEY is not: the previous key is accepted "
                          "only beside the current one")
        elif previous == key:
            errors.append("RECEIPTDB_API_KEY_PREVIOUS is RECEIPTDB_API_KEY: a rotation needs a new key")
        if until is None:
            if "RECEIPTDB_API_KEY_PREVIOUS_UNTIL" not in invalid:
                errors.append("RECEIPTDB_API_KEY_PREVIOUS needs RECEIPTDB_API_KEY_PREVIOUS_UNTIL: when the previous "
                              "key stops being accepted (an RFC 3339 time, at most 7 days ahead)")
        elif until - now > OVERLAP_CAP:
            errors.append(f"RECEIPTDB_API_KEY_PREVIOUS_UNTIL is {_span(until - now)} ahead: at most 7 days, so a rotation "
                          "ends (the webhook secret's window, ADR-0028)")
        elif until <= now:
            warnings.append(f"RECEIPTDB_API_KEY_PREVIOUS_UNTIL passed {_span(now - until)} ago: the previous key is "
                            "refused; remove RECEIPTDB_API_KEY_PREVIOUS")
    elif until is not None:
        warnings.append("RECEIPTDB_API_KEY_PREVIOUS_UNTIL is set without RECEIPTDB_API_KEY_PREVIOUS: it has no effect")
    return errors, warnings


def limit_rules(v: dict) -> list[str]:
    """The limits' warnings: the failed-authentication throttle on and no proxy trusted to name the client (behind an
    ingress or a load balancer every client then shares its address, and thirty failures from anyone lock all out),
    and a burst set for a rate limit that is off."""
    warnings = []
    if (v.get("RECEIPTDB_AUTH_FAILURES_PER_MINUTE") or 0) > 0 and not v.get("RECEIPTDB_FORWARDED_ALLOW_IPS"):
        warnings.append("RECEIPTDB_AUTH_FAILURES_PER_MINUTE is on and RECEIPTDB_FORWARDED_ALLOW_IPS is not set: behind a "
                        "proxy every client has the proxy's address, so failures from one lock out all (name the proxy's "
                        "own addresses, with no client among them)")
    if v.get("RECEIPTDB_RATE_BURST") and not v.get("RECEIPTDB_RATE_LIMIT"):
        warnings.append("RECEIPTDB_RATE_BURST is set without RECEIPTDB_RATE_LIMIT: it has no effect")
    return warnings


def metrics_rule(v: dict, authenticated: bool) -> list[str]:
    """The warning when `/metrics` will answer 401: the API is authenticated (a key, or Enterprise's scoped keys or
    sign-in) and neither a metrics token nor `RECEIPTDB_METRICS_PUBLIC` is set; and a metrics token under `SHORT_KEY`
    characters, which a scan reaches as it would a short key (GB-12)."""
    token = v.get("RECEIPTDB_METRICS_TOKEN")
    if v.get("RECEIPTDB_METRICS") is not False and token and len(token) < SHORT_KEY:
        return [f"RECEIPTDB_METRICS_TOKEN is {len(token)} characters: use at least {SHORT_KEY} (`openssl rand -hex 32` "
                "makes one), since nothing throttles a scan of tokens by default"]
    if authenticated and v.get("RECEIPTDB_METRICS") is not False and not v.get("RECEIPTDB_METRICS_TOKEN") \
            and not v.get("RECEIPTDB_METRICS_PUBLIC"):
        return ["/metrics answers 401: the API is authenticated and RECEIPTDB_METRICS_TOKEN is not set (give the scraper "
                "that token; or set RECEIPTDB_METRICS_PUBLIC=1 if a network policy already keeps the endpoint private)"]
    return []


def _span(d: timedelta) -> str:
    hours = d.total_seconds() / 3600
    return f"{hours / 24:.1f} days" if hours >= 48 else f"{hours:.1f} hours"


class PreviousKey:
    """The previous key's window in a running server: whether it is accepted now, its use counted and its first use
    warned once a process."""

    def __init__(self, key: str | None, until: datetime | None, log, counter=None, clock=None):
        self.key, self.until, self.log, self.counter = key, until, log, counter
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self._warned = False
        self._lock = threading.Lock()

    def accepts(self) -> bool:
        return bool(self.key and self.until and self.clock() < self.until)

    def used(self) -> None:
        if self.counter is not None:
            self.counter.labels("previous").inc()
        with self._lock:
            if self._warned:
                return
            self._warned = True
        self.log.warning("a request used RECEIPTDB_API_KEY_PREVIOUS, accepted for %s more: move its clients to "
                         "RECEIPTDB_API_KEY", _span(self.until - self.clock()))
