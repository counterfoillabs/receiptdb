"""The pool-wait watcher: each time the server can't get a connection from its pool, what the pooler and Postgres held.

Piece 1's first transaction-mode run at seed 11 spent about 80 s answering 503 "couldn't get a connection after 10.00
sec" (three every 10 s) and the repeat didn't (0 of 3). To read one when it happens again, every run tails its
`server.log` for those lines (psycopg_pool's `PoolTimeout`, as the server logs it) and, for each, samples into the
run's `pool-waits.jsonl`: the line, the time on the history's clock, PgBouncer's `SHOW POOLS`, `SHOW SERVERS` and
`SHOW CLIENTS` (its console; `stack.py` makes the harness's user an admin) and Postgres's `pg_stat_activity` for the
database (what each backend is doing, waiting on, and since when). Samples are at most one every `MIN_GAP_S`; a
console that refuses (a pooler not started by `stack.py`) is recorded as the error, not fatal.

`summary()` is the report's `pool_waits`: how many, and the longest streak (waits each within `STREAK_GAP_S` of the
last: the pool's 10 s timeout and a little, so three requests timing out every 10 s are one streak)."""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path

import psycopg

MARKER = "couldn't get a connection"
MIN_GAP_S = 1.0
STREAK_GAP_S = 12.0
ACTIVITY = ("SELECT pid, state, wait_event_type, wait_event, backend_type, xact_start, query_start, state_change, "
            "left(query, 200) AS query FROM pg_stat_activity WHERE datname = current_database() "
            "AND pid <> pg_backend_pid() ORDER BY pid")


def _rows(dsn: str, statements: list[str]) -> dict:
    out: dict = {}
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=3) as c:
            for q in statements:
                cur = c.execute(q)
                names = [d.name for d in cur.description or ()]
                out[q] = [dict(zip(names, r)) for r in cur.fetchall()]
    except psycopg.Error as e:
        out["error"] = f"{type(e).__name__}: {str(e).strip()[:200]}"
    return out


def streaks(times_s: list[float], gap: float = STREAK_GAP_S) -> list[tuple[int, float]]:
    """(waits, seconds from first to last) of each run of waits no more than `gap` apart."""
    out: list[tuple[int, float]] = []
    start = prev = None
    n = 0
    for t in sorted(times_s):
        if prev is not None and t - prev <= gap:
            n += 1
        else:
            if prev is not None:
                out.append((n, round(prev - start, 1)))
            start, n = t, 1
        prev = t
    if prev is not None:
        out.append((n, round(prev - start, 1)))
    return out


class PoolWatch:
    def __init__(self, log_path: Path, out_path: Path, direct_dsn: str, bouncer: str):
        self.log_path, self.out_path = Path(log_path), Path(out_path)
        self.direct, self.console = direct_dsn, f"postgresql://receipt:receipt@{bouncer}/pgbouncer"
        self.offset = self.log_path.stat().st_size if self.log_path.exists() else 0  # this run's lines only
        self.times: list[float] = []      # monotonic seconds of every wait seen
        self.samples = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True, name="poolwatch")

    def start(self) -> PoolWatch:
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(10)

    def _run(self) -> None:
        last = 0.0
        while not self.log_path.exists() and not self._stop.wait(0.2):
            pass
        with open(self.log_path, errors="replace") as log, open(self.out_path, "a") as out:
            log.seek(self.offset)
            while True:
                line = log.readline()
                if not line:
                    if self._stop.wait(0.2):
                        return
                    continue
                if MARKER not in line:
                    continue
                now = time.monotonic()
                self.times.append(now)
                if now - last < MIN_GAP_S:
                    continue
                last = now
                sample = {"time": time.monotonic_ns(), "line": line.strip()[:300],
                          "pgbouncer": _rows(self.console, ["SHOW POOLS", "SHOW SERVERS", "SHOW CLIENTS"]),
                          "postgres": _rows(self.direct, [ACTIVITY])}
                out.write(json.dumps(sample, default=str) + "\n")
                out.flush()
                self.samples += 1

    def summary(self) -> dict:
        runs = streaks(self.times)
        longest = max(runs, key=lambda r: (r[0], r[1]), default=(0, 0.0))
        return {"count": len(self.times), "samples": self.samples,
                "longest_streak": {"waits": longest[0], "seconds": longest[1]}}
