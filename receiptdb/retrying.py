"""How long to wait before trying a remote API again: the importers' readers and Enterprise's connectors (M4-01)."""

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

RETRIES = 5        # a 429, a 5xx or a dropped connection is tried again this many times
MAX_WAIT = 60.0    # seconds: the longest backoff or Retry-After honoured


def backoff(attempt: int, retry_after: str | None, now: datetime | None = None) -> float:
    """Seconds before the next attempt: the server's Retry-After (seconds or an HTTP date) when it gives one, else
    1, 2, 4, ... (capped at MAX_WAIT either way)."""
    if retry_after:
        try:
            return min(max(float(retry_after), 0.0), MAX_WAIT)
        except ValueError:
            pass
        try:
            when = parsedate_to_datetime(retry_after)
        except (TypeError, ValueError):
            when = None
        if when is not None:
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            return min(max((when - (now or datetime.now(timezone.utc))).total_seconds(), 0.0), MAX_WAIT)
    return min(2.0 ** attempt, MAX_WAIT)
