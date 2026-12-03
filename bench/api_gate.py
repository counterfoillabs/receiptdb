"""The API's server for `bench.api_load`, with the concurrency gate's waits counted (roadmap M4-61, P32).

    uvicorn --factory bench.api_gate:create_app ...     with RECEIPTDB_BENCH_GATE_DIR set

`receiptdb.server.create_app` as it is, with `ConcurrencyGate` timed in each server process: the requests it gated,
how many waited for a slot (`_wait`), how many of those were never served (shed with a 503, or the client left), and
each wait. The product's `observe_gate` counts the outcomes only, and only with metrics on, which the api step turns
off (their cost would move its figures); this costs two clock reads a queued request. Each process writes
`gate-<pid>.json` in RECEIPTDB_BENCH_GATE_DIR at its lifespan's end (and at exit, whichever comes first), and
`summarise` reads a run's files beside its latencies, so the p95's tail is attributed to the gate or the database.
"""

import atexit
import json
import os
import time
from pathlib import Path

from receiptdb import server

DIR = "RECEIPTDB_BENCH_GATE_DIR"


class _Counts:
    def __init__(self):
        self.requests = 0       # gated requests (not /health, /ready, /metrics)
        self.unserved = 0       # waited, then shed or dropped
        self.waits: list[float] = []  # each queued request's wait, ms
        self.written = False


COUNTS = _Counts()


def _install() -> None:
    gate = server.ConcurrencyGate
    if getattr(gate, "_bench_timed", False):
        return
    call, wait = gate.__call__, gate._wait

    async def timed_call(self, scope, receive, send):
        if scope["type"] == "http" and self._path(scope) not in self.exempt:
            COUNTS.requests += 1
        return await call(self, scope, receive, send)

    async def timed_wait(self, receive, send, *args):  # the gate passes whether the request may write (FZ-4)
        t = time.perf_counter()
        try:
            got = await wait(self, receive, send, *args)
        finally:
            COUNTS.waits.append((time.perf_counter() - t) * 1000)
        if got is None:
            COUNTS.unserved += 1
        return got

    gate.__call__, gate._wait, gate._bench_timed = timed_call, timed_wait, True


def write() -> None:
    """This process's counts, once, into RECEIPTDB_BENCH_GATE_DIR (nothing without it)."""
    where = os.environ.get(DIR)
    if not where or COUNTS.written:
        return
    COUNTS.written = True
    Path(where, f"gate-{os.getpid()}.json").write_text(json.dumps(
        {"pid": os.getpid(), "requests": COUNTS.requests, "queued": len(COUNTS.waits), "unserved": COUNTS.unserved,
         "waits_ms": [round(w, 3) for w in COUNTS.waits]}))


def create_app():
    _install()
    atexit.register(write)
    app = server.create_app()

    async def timed_app(scope, receive, send):
        if scope["type"] != "lifespan":
            return await app(scope, receive, send)

        async def sent(message):
            if message["type"] in ("lifespan.shutdown.complete", "lifespan.shutdown.failed"):
                write()
            await send(message)
        return await app(scope, receive, sent)
    return timed_app


def summarise(where: Path, processes: int) -> dict:
    """A run's gate, over every server process's file: requests gated, queued (and their share), unserved, and the
    waits' p50, p95, p99 and max among the queued; `wait_p95_ms_all` is the 95th percentile over every gated request
    (an admitted one waited 0), the figure beside the latencies' p95. A process with no file is counted in
    `processes_missing` (stopped before it wrote)."""
    files = sorted(Path(where).glob("gate-*.json"))
    got = [json.loads(f.read_text()) for f in files]
    requests = sum(g["requests"] for g in got)
    waits = sorted(w for g in got for w in g["waits_ms"])

    def pct(xs: list[float], p: float) -> float | None:
        return round(xs[min(len(xs) - 1, int(len(xs) * p / 100))], 2) if xs else None
    every = sorted([0.0] * max(requests - len(waits), 0) + waits)
    return {"requests": requests, "queued": len(waits), "queued_share": round(len(waits) / requests, 3) if requests else None,
            "unserved": sum(g["unserved"] for g in got), "wait_p50_ms": pct(waits, 50), "wait_p95_ms": pct(waits, 95),
            "wait_p99_ms": pct(waits, 99), "wait_max_ms": round(waits[-1], 2) if waits else None,
            "wait_p95_ms_all": pct(every, 95), "processes": len(got),
            "processes_missing": max(processes - len(got), 0)}
