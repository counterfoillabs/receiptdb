"""What the database was doing while a benchmark measured it (roadmap M4-61, `10-performance.md` P31 and P32).

For `bench.chain` (P31, DX-1: a stall of about 215 ms on one single-record write in most rounds, its cause unrecorded):
  `WriteTimer`        times each statement of a writer's write (its transaction block's BEGIN and COMMIT too, a
                      pipeline's statements as one, at the block's end where their answers arrive) and keeps every
                      write over `SLOW_MS`: when, which backend, the statement that took it, the time outside the
                      statements;
  `StallWatch`        a thread reading `pg_stat_activity` every `WATCH_S` for the writers' backends (by
                      `application_name`) that have been in one state past `HELD_MS`, with their wait events, so a
                      slow write is matched to what its backend was waiting on at that moment (`attribute`), and a
                      backend waiting on a lock with the backends holding it (`blocked_by`);
  `checkpoint_counts` `pg_stat_bgwriter`'s counts (and `pg_stat_checkpointer`'s on PostgreSQL 17), taken around each
                      round (`counts_delta`);
  `log_slow_statements` the writers' sessions log a statement over 100 ms and a lock wait over 100 ms in the
                      server's log, which `bench/run-all.sh` keeps beside the step.
For `bench.api_load` (P32: the p95's tail, the pool's gate or the database):
  `DatabaseSampler`   each second, the database machine's CPU (its `/proc/stat`, read through Postgres, so one-machine
                      and two-machine runs read it alike; Docker doesn't namespace it) and the client backends by
                      state and wait event. The gate's side is `bench.api_gate`.
Benchmark only: no product code reads any of it.
"""

import contextlib
import heapq
import re
import sys
import threading
import time

import psycopg
from psycopg.pq import TransactionStatus
from psycopg.rows import tuple_row

SLOW_MS = 100      # a write at least this long is recorded (P31)
KEEP = 50          # the slowest writes a writer keeps a round (all are counted)
WATCH_S = 0.025    # how often StallWatch reads pg_stat_activity
HELD_MS = 50       # a backend in one state at least this long is recorded by StallWatch
WATCH_CAP = 20_000  # samples StallWatch keeps a round, at most
SAMPLE_S = 1.0     # DatabaseSampler's interval
SLOW_LOG = (("log_min_duration_statement", "100ms"), ("log_lock_waits", "on"),
            # log_lock_waits logs a wait once it passes deadlock_timeout (1 s by default): 100 ms, to see a 200 ms one
            ("deadlock_timeout", "100ms"))


class _Pipeline(list):
    """The statements queued in one pipeline block, timed as one at the block's end (`WriteTimer`)."""


class _Copy(str):
    """A COPY statement, whose time includes the client's formatting of the rows it writes."""


def _label(conn, query) -> str:
    """A statement's first 120 characters, whitespace collapsed (computed only for a write being recorded); a
    pipeline's as `PIPELINE: ` and its statements, `; ` between."""
    if isinstance(query, _Pipeline):
        return _label(conn, "PIPELINE: " + "; ".join(_label(conn, q) for q in query))
    if isinstance(query, _Copy):
        return _label(conn, "COPY, with the client's rows: " + query)
    if isinstance(query, str):
        text = query
    elif isinstance(query, bytes):
        text = query.decode(errors="replace")
    elif hasattr(query, "as_string"):
        text = query.as_string(conn)
    else:
        text = str(query)
    return re.sub(r"\s+", " ", text).strip()[:120]


class WriteTimer:
    """Times every statement on `conn` while a write runs (`start` ... `stop`), and keeps the writes over `slow_ms`.

    Installed on the connection itself: its cursor class times `execute`, `executemany` and `copy` (a COPY's time
    includes the client's formatting of its rows, and its label says so), and its `transaction()` times the block's
    BEGIN (or SAVEPOINT) and its COMMIT (or RELEASE, or the rollback), which psycopg sends without a cursor. In a
    `pipeline()` block a statement returns before the server answers, and the answers arrive at the block's end: the
    statements queued there are kept at no time of their own, and the block's end is timed as one statement named
    with them (`PIPELINE: INSERT INTO records …; INSERT INTO edges …`), so a lock on a pipelined INSERT is the
    pipeline's time, not the client's. A recorded write names the statement that took longest, its share, and the
    time outside every statement (the client: Python, the GIL, a pause). The statements' text is read only for a
    recorded write."""

    def __init__(self, conn, slow_ms: float = SLOW_MS, keep: int = KEEP):
        self.conn, self.slow_s, self.keep = conn, slow_ms / 1000, keep
        self.pid = conn.info.backend_pid
        self.statements: list[tuple[object, float]] = []  # (the query, or a label; seconds) of the write in progress
        self.slow: list[tuple[float, int, dict]] = []      # a heap of the slowest: (seconds, sequence, record)
        self.slow_n = 0
        self.writes = 0
        self._t0 = self._wall = 0.0
        self._timing = False
        self._inside = False  # in a timed statement: one psycopg runs inside another (executemany's pipeline) isn't
        self._pipelines: list[_Pipeline] = []  # the pipeline blocks open, innermost last
        self._install()

    def _install(self) -> None:
        timer, base = self, self.conn.cursor_factory

        class TimedCursor(base):
            def execute(self, query, params=None, **kw):
                with timer._timed(query):
                    return super().execute(query, params, **kw)

            def executemany(self, query, params_seq, **kw):
                with timer._timed(query):
                    return super().executemany(query, params_seq, **kw)

            @contextlib.contextmanager
            def copy(self, statement, params=None, **kw):
                with timer._timed(_Copy(statement) if isinstance(statement, str) else statement), \
                        super().copy(statement, params, **kw) as cp:
                    yield cp

        self.conn.cursor_factory = TimedCursor
        real = self.conn.transaction

        @contextlib.contextmanager
        def transaction(*args, **kw):
            outer = self.conn.info.transaction_status == TransactionStatus.IDLE
            start, end = ("BEGIN", "COMMIT") if outer else ("SAVEPOINT", "RELEASE SAVEPOINT")
            block = real(*args, **kw)
            with timer._timed(start):
                tx = block.__enter__()
            try:
                yield tx
            except BaseException:
                with timer._timed("ROLLBACK" if outer else "ROLLBACK TO SAVEPOINT"):
                    if not block.__exit__(*sys.exc_info()):
                        raise
            else:
                with timer._timed(end):
                    block.__exit__(None, None, None)

        self.conn.transaction = transaction
        real_pipeline = self.conn.pipeline

        @contextlib.contextmanager
        def pipeline(*args, **kw):
            if not timer._timing or timer._inside:
                with real_pipeline(*args, **kw) as p:
                    yield p
                return
            queued = _Pipeline()
            block = real_pipeline(*args, **kw)
            p = block.__enter__()
            timer._pipelines.append(queued)
            try:
                yield p
            except BaseException:
                timer._pipelines.pop()
                with timer._timed(queued):
                    if not block.__exit__(*sys.exc_info()):
                        raise
            else:
                timer._pipelines.pop()
                with timer._timed(queued):  # the server's answers to every statement queued in the block
                    block.__exit__(None, None, None)

        self.conn.pipeline = pipeline

    @contextlib.contextmanager
    def _timed(self, query):
        if not self._timing or self._inside:
            yield
            return
        if self._pipelines:  # queued, answered at the pipeline's end: timed there
            self._pipelines[-1].append(query)
            yield
            return
        self._inside = True
        t = time.perf_counter()
        try:
            yield
        finally:
            self.statements.append((query, time.perf_counter() - t))
            self._inside = False

    def start(self) -> None:
        self.statements.clear()
        self._timing = True
        self._wall, self._t0 = time.time(), time.perf_counter()

    def stop(self) -> float:
        """The write's seconds; a write over the bound is recorded."""
        took = time.perf_counter() - self._t0
        self._timing = False
        self.writes += 1
        if took >= self.slow_s:
            self.slow_n += 1
            query, seconds = max(self.statements, key=lambda s: s[1]) if self.statements else (None, 0.0)
            spent = sum(s for _, s in self.statements)
            count = sum(len(q) if isinstance(q, _Pipeline) else 1 for q, _ in self.statements)
            record = {"at": round(self._wall, 3), "pid": self.pid, "ms": round(took * 1000, 2),
                      "statement": _label(self.conn, query) if query is not None else None,
                      "statement_ms": round(seconds * 1000, 2), "statements": count,
                      "statements_ms": round(spent * 1000, 2), "outside_ms": round((took - spent) * 1000, 2)}
            item = (took, self.slow_n, record)
            if len(self.slow) < self.keep:
                heapq.heappush(self.slow, item)
            else:
                heapq.heappushpop(self.slow, item)
        return took

    def report(self) -> dict:
        return {"pid": self.pid, "writes": self.writes, "slow_n": self.slow_n,
                "slow": [r for _, _, r in sorted(self.slow, key=lambda x: x[2]["at"])]}


def log_slow_statements(conn) -> str | None:
    """The session logs a statement over 100 ms and a lock wait over 100 ms (`SLOW_LOG`), for as long as it lasts.
    None when set; otherwise why not (a role that may not set them: they are superuser settings unless granted), and
    nothing is set."""
    try:
        with conn.transaction():
            for name, value in SLOW_LOG:
                conn.execute(f"SET {name} = '{value}'")
    except psycopg.Error as e:
        return f"{type(e).__name__}: {str(e).strip()}"
    return None


class StallWatch:
    """A thread that reads `pg_stat_activity` every `interval` seconds on its own connection `conn` and keeps each
    backend named `application_name` that has been in one state (active, idle in transaction, idle) for `held_ms` or
    more: its state, wait event and statement, with the wall time of the read; for one waiting on a lock, the
    backends holding it (`pg_blocking_pids`, read for those rows alone): each one's `application_name`, type, state,
    wait event and statement, as `blocked_by`, so the result names a holder that isn't a writer (the chainer,
    autovacuum). `attribute` matches them to the slow writes. One cheap read on a view of a few dozen backends; the
    same in every round of a run."""

    QUERY = """SELECT a.pid, a.state, a.wait_event_type, a.wait_event,
                      round(extract(epoch FROM clock_timestamp() - a.state_change) * 1000)::int AS held_ms,
                      left(regexp_replace(a.query, '\\s+', ' ', 'g'), 120) AS query,
                      CASE WHEN a.wait_event_type = 'Lock' THEN
                        (SELECT jsonb_agg(jsonb_build_object(
                                  'pid', b.pid, 'application_name', b.application_name, 'backend_type', b.backend_type,
                                  'state', b.state, 'wait', b.wait_event_type || ':' || b.wait_event,
                                  'query', left(regexp_replace(b.query, '\\s+', ' ', 'g'), 120)) ORDER BY b.pid)
                         FROM pg_stat_activity b WHERE b.pid = ANY(pg_blocking_pids(a.pid))) END AS blocked_by
               FROM pg_stat_activity a
               WHERE a.application_name = %s AND a.pid <> pg_backend_pid()
                 AND clock_timestamp() - a.state_change >= %s * interval '1 millisecond'"""

    def __init__(self, conn, application_name: str, interval: float = WATCH_S, held_ms: float = HELD_MS,
                 cap: int = WATCH_CAP):
        if not conn.autocommit:  # a transaction would read one snapshot of pg_stat_activity for ever
            raise ValueError("StallWatch needs an autocommit connection")
        self.conn, self.app, self.interval, self.held_ms, self.cap = conn, application_name, interval, held_ms, cap
        self.samples: list[dict] = []
        self.reads = 0
        self.error: str | None = None
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        cur = self.conn.cursor(row_factory=tuple_row)
        try:
            while not self._stop.wait(self.interval):
                rows = cur.execute(self.QUERY, (self.app, self.held_ms)).fetchall()
                now = time.time()
                self.reads += 1
                for pid, state, wtype, wevent, held, query, blocked_by in rows:
                    if len(self.samples) < self.cap:
                        sample = {"t": now, "pid": pid, "state": state,
                                  "wait": f"{wtype}:{wevent}" if wtype else None, "held_ms": held, "query": query}
                        if blocked_by:
                            sample["blocked_by"] = blocked_by
                        self.samples.append(sample)
        except psycopg.Error as e:  # the round's figures don't depend on it: say so in the result
            self.error = f"{type(e).__name__}: {str(e).strip()}"

    def start(self) -> "StallWatch":
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        self._thread.join()


def attribute(writes: list[dict], samples: list[dict], slack: float = 0.05) -> list[dict]:
    """Each slow write with what `StallWatch` saw its backend doing during it (`watched`: each state and wait event
    seen, how many reads saw it, the longest it had lasted, the statement then and, for a lock, the backends holding
    it then: `blocked_by`). An empty list: no read saw the
    backend in one state for `HELD_MS` during the write (the time was spread over statements, or the watcher was off)."""
    out = []
    for w in writes:
        end = w["at"] + w["ms"] / 1000 + slack
        seen: dict[tuple, dict] = {}
        for s in samples:
            if s["pid"] == w["pid"] and w["at"] <= s["t"] <= end:
                k = (s["state"], s["wait"])
                got = seen.setdefault(k, {"state": s["state"], "wait": s["wait"], "reads": 0, "held_ms_max": 0,
                                          "query": s["query"]})
                got["reads"] += 1
                if s["held_ms"] >= got["held_ms_max"]:
                    got["held_ms_max"], got["query"] = s["held_ms"], s["query"]
                    if "blocked_by" in s:
                        got["blocked_by"] = s["blocked_by"]
        out.append({**w, "watched": sorted(seen.values(), key=lambda x: -x["held_ms_max"])})
    return out


def checkpoint_counts(conn) -> dict:
    """`pg_stat_bgwriter`'s counters, and `pg_stat_checkpointer`'s where it exists (PostgreSQL 17 moved the checkpoint
    counts there), as {"<view>.<column>": number}."""
    cur = conn.cursor(row_factory=tuple_row)
    out = {}
    for view in ("pg_stat_bgwriter", "pg_stat_checkpointer"):
        if cur.execute("SELECT to_regclass(%s) IS NOT NULL", (f"pg_catalog.{view}",)).fetchone()[0]:
            row = cur.execute(f"SELECT to_jsonb(v) FROM {view} v").fetchone()[0]
            out.update({f"{view.removeprefix('pg_stat_')}.{k}": v for k, v in row.items()
                        if isinstance(v, (int, float)) and not isinstance(v, bool)})
    return out


def statements_snapshot(conn) -> dict | None:
    """pg_stat_statements' counters by statement (queryid, user, database), the extension created where the library is
    preloaded (bench/run-all.sh's passes preload it); None where it isn't. With `statements_delta`, the statements of
    one window, whatever reset the view before it (bench.realism resets it before each timed relabel). Each value is
    (calls, execution ms, rows, text, planning ms): the planning time is counted where
    pg_stat_statements.track_planning is on (the tuned pass, docker-compose.bench.yml), 0 elsewhere."""
    if not conn.execute("SELECT 1 FROM pg_settings WHERE name = 'shared_preload_libraries' "
                        "AND setting LIKE '%pg_stat_statements%'").fetchone():
        return None
    conn.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
    return {(qid, uid, did): (calls, ms, rows, query, plan) for qid, uid, did, calls, ms, rows, query, plan in conn.execute(
        "SELECT queryid, userid, dbid, calls, total_exec_time, rows, regexp_replace(query, '\\s+', ' ', 'g'), "
        "total_plan_time FROM pg_stat_statements")}


def statements_delta(before: dict | None, after: dict | None, limit: int = 40) -> list[dict] | None:
    """The statements run between two snapshots, one row per statement text (as index-usage.txt's list: each step's
    schema is new, so one text has a queryid per schema), costliest first; None without both snapshots. A row has
    `plan_total_ms` and `plan_mean_ms` where the window planned at all (track_planning on)."""
    if before is None or after is None:
        return None
    by_text: dict[str, list] = {}
    for key, (calls, ms, rows, query, *plan) in after.items():
        b = before.get(key, (0, 0.0, 0, query, 0.0))
        if calls < b[0]:  # reset since: every call is the window's
            b = (0, 0.0, 0, query, 0.0)
        if calls - b[0] > 0:
            row = by_text.setdefault(query, [0, 0.0, 0, 0.0])
            row[0] += calls - b[0]
            row[1] += ms - b[1]
            row[2] += rows - b[2]
            row[3] += (plan[0] if plan else 0.0) - (b[4] if len(b) > 4 else 0.0)
    out = [{"calls": c, "total_ms": round(ms, 1), "mean_ms": round(ms / c, 3), "rows": r, "query": q[:160],
            **({"plan_total_ms": round(p, 1), "plan_mean_ms": round(p / c, 3)} if p > 0 else {})}
           for q, (c, ms, r, p) in by_text.items()]
    return sorted(out, key=lambda x: -x["total_ms"])[:limit]


def counts_delta(before: dict, after: dict) -> dict:
    return {k: round(after[k] - before[k], 3) for k in after if k in before}


def _cpu_line(text: str) -> tuple[list[int], int]:
    """/proc/stat's aggregate `cpu` line's fields and the number of `cpuN` lines."""
    lines = text.splitlines()
    fields = [int(x) for x in lines[0].split()[1:]]
    return fields, sum(1 for line in lines[1:] if re.match(r"cpu\d+ ", line))


def cpu_cores(before: tuple[list[int], int], after: tuple[list[int], int]) -> dict:
    """Cores busy, in iowait and stolen between two reads of /proc/stat (user nice system idle iowait irq softirq
    steal ...): each share of the jiffies elapsed times the number of CPUs, so no clock rate is needed."""
    a, b, ncpu = before[0], after[0], after[1]
    d = [y - x for x, y in zip(a, b)]
    d += [0] * (8 - len(d))
    total = sum(d[:8])  # guest time is counted in user already
    if total <= 0:
        return {"busy": 0.0, "iowait": 0.0, "steal": 0.0, "cpus": ncpu}
    idle, iowait, steal = d[3], d[4], d[7]
    return {"busy": round((total - idle - iowait - steal) / total * ncpu, 2), "iowait": round(iowait / total * ncpu, 2),
            "steal": round(steal / total * ncpu, 2), "cpus": ncpu}


class DatabaseSampler:
    """Each `interval` seconds on its own connection `conn`: the database machine's CPU (cores busy, in iowait and
    stolen, from its /proc/stat through `pg_read_file`, a superuser's or `pg_read_server_files`' right) and this
    database's client backends that aren't idle, by state and wait event (`active` with no wait event: on a CPU, or
    in code that reports none). Where /proc/stat can't be read (the role, a machine without it), `cpu` is None and
    `cpu_unavailable` says why; the wait events are still sampled."""

    # `active` with no wait event is on a CPU (or in code that reports none); a role that can't read another's
    # backends sees their state as NULL
    WAITS = """SELECT coalesce(state, 'not visible'),
                      CASE WHEN wait_event IS NOT NULL THEN wait_event_type || ':' || wait_event
                           WHEN state = 'active' THEN 'CPU' ELSE '-' END AS wait, count(*)::int
               FROM pg_stat_activity
               WHERE backend_type = 'client backend' AND pid <> pg_backend_pid() AND datname = current_database()
                 AND state IS DISTINCT FROM 'idle'
               GROUP BY 1, 2"""

    def __init__(self, conn, interval: float = SAMPLE_S):
        if not conn.autocommit:  # a transaction would read one snapshot of pg_stat_activity for ever
            raise ValueError("DatabaseSampler needs an autocommit connection")
        self.conn, self.interval = conn, interval
        self.seconds: list[dict] = []
        self.cpu_unavailable: str | None = None
        self.error: str | None = None
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _proc_stat(self, cur):
        if self.cpu_unavailable:
            return None
        try:
            return _cpu_line(cur.execute("SELECT pg_read_file('/proc/stat')").fetchone()[0])
        except (psycopg.Error, ValueError, IndexError) as e:
            self.cpu_unavailable = f"{type(e).__name__}: {str(e).strip()}"
            return None

    def _run(self) -> None:
        cur = self.conn.cursor(row_factory=tuple_row)
        t0 = time.monotonic()
        try:
            last = self._proc_stat(cur)
            while not self._stop.wait(self.interval):
                now = self._proc_stat(cur)
                waits = {f"{state} {wait}": n for state, wait, n in cur.execute(self.WAITS)}
                self.seconds.append({"t": round(time.monotonic() - t0, 2), "wall": round(time.time(), 3),
                                     "cpu": cpu_cores(last, now) if last and now else None, "waits": waits})
                last = now
        except psycopg.Error as e:
            self.error = f"{type(e).__name__}: {str(e).strip()}"

    def start(self) -> "DatabaseSampler":
        self._thread.start()
        return self

    def stop(self, window: tuple[float, float] | None = None) -> dict:
        self._stop.set()
        self._thread.join()
        return self.summary(window)

    def summary(self, window: tuple[float, float] | None = None) -> dict:
        """The step's result: the means and maxima, the backends by state and wait event on average over the
        samples (most first), and every second's sample. With `window` (wall-clock start and end, `time.time()`: a
        remote load's own, bench.load_client), the means and maxima are over the samples wholly inside it, so the
        setup around a load (ssh, the spec, the results' transfer) doesn't dilute them; `seconds` keeps every sample."""
        inside = self.seconds if window is None else [
            s for s in self.seconds if s["wall"] - self.interval >= window[0] and s["wall"] <= window[1]]
        cpu = [s["cpu"] for s in inside if s["cpu"]]
        n = len(inside)
        waits: dict[str, int] = {}
        for s in inside:
            for k, v in s["waits"].items():
                waits[k] = waits.get(k, 0) + v
        out = {"samples": n, "interval_s": self.interval,
               "cpu_busy_cores_mean": round(sum(c["busy"] for c in cpu) / len(cpu), 2) if cpu else None,
               "cpu_busy_cores_max": max(c["busy"] for c in cpu) if cpu else None,
               "cpu_iowait_cores_mean": round(sum(c["iowait"] for c in cpu) / len(cpu), 2) if cpu else None,
               "cpu_steal_cores_mean": round(sum(c["steal"] for c in cpu) / len(cpu), 2) if cpu else None,
               "cpus": cpu[-1]["cpus"] if cpu else None,
               "backends_mean": {k: round(v / n, 2) for k, v in sorted(waits.items(), key=lambda kv: -kv[1])} if n else {},
               "seconds": self.seconds}
        if window is not None:
            out.update({"window": [round(window[0], 3), round(window[1], 3)], "samples_all": len(self.seconds)})
        if self.cpu_unavailable:
            out["cpu_unavailable"] = self.cpu_unavailable
        if self.error:
            out["error"] = self.error
        return out
