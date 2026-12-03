"""API fuzzing: every endpoint, generated from the OpenAPI schema, must never answer 500.

Runs a short pass by default; RECEIPTDB_FUZZ_EXAMPLES raises the examples per operation.

The run is sequential on a pool of its own, so no request has anything to wait for. One that waits anyway fails, with
what the pool, the database and every thread were doing: an answer slower than RECEIPTDB_FUZZ_BUDGET (5 s), a 503 for
a wait the server bounds (the pool, a lock, a statement, a cancel), or no answer in REQUEST_TIMEOUT (a hang). The first
of them is kept for the rest of the test, so Hypothesis's replays fail at once instead of waiting again.
"""

import os
import sys
import threading
import time
import traceback
from unittest import mock

import psycopg
import pytest
from tests.helpers import DIRECT_DSN, leaks_internals  # noqa: E402

schemathesis = pytest.importorskip("schemathesis")
pytest.importorskip("fastapi")

import requests  # noqa: E402
from hypothesis import HealthCheck, settings  # noqa: E402

from receiptdb import Ledger  # noqa: E402
from receiptdb.server import create_app  # noqa: E402

SCHEMA = "receipt_test_fuzz"
EXAMPLES = int(os.environ.get("RECEIPTDB_FUZZ_EXAMPLES", "15"))
BUDGET = float(os.environ.get("RECEIPTDB_FUZZ_BUDGET", "5"))  # seconds a call may take before it is a stall
# The server's waits answer 503 within their bounds: a pool checkout after POOL_TIMEOUT, a lock after
# RECEIPTDB_LOCK_TIMEOUT (5 s), a statement after RECEIPTDB_STATEMENT_TIMEOUT (30 s). The client waits longer than all
# of them, so a wait comes back as the server's 503, which fails the run with the pool's stats, and not as the
# client's ReadTimeout with nothing to go on: schemathesis's default, 10 s, equals the pool's default timeout (CI run
# 41559393133, POST /v1/sources/batch).
POOL_TIMEOUT = 2
REQUEST_TIMEOUT = 60
WAITED = {"Unavailable", "Busy", "StatementTimeout", "Cancelled"}  # the 503s of a wait; others (501, a rebuild) pass
AUTH = {"Authorization": "Bearer fuzz"}
STUCK: list[str] = []  # the test's first stall or hang, reported again by every later call in it

try:
    Ledger.connect(schema=SCHEMA).init_schema(reset=True)
    with mock.patch.dict(os.environ, {"RECEIPTDB_POOL_TIMEOUT": str(POOL_TIMEOUT)}):  # read by create_app, not after
        app = create_app(schema=SCHEMA, api_key="fuzz")
    schema = schemathesis.openapi.from_asgi("/openapi.json", app)
except psycopg.OperationalError:
    schema = None


def snapshot() -> str:
    """The pool's stats, the database's sessions (on a direct connection of its own) and every thread's stack."""
    out = []
    pool = getattr(app.state, "pool", None)
    if pool is not None:
        stats = pool.get_stats()
        out.append("pool: " + ", ".join(f"{k}={stats.get(k, 0)}" for k in
                                        ("requests_waiting", "pool_available", "connections_num", "requests_wait_ms")))
    try:
        with psycopg.connect(DIRECT_DSN, autocommit=True, connect_timeout=5) as conn:
            rows = conn.execute(
                """SELECT pid, application_name, state, wait_event_type || ':' || wait_event, now() - xact_start,
                          left(query, 80) FROM pg_stat_activity
                   WHERE datname = current_database() AND pid <> pg_backend_pid() ORDER BY xact_start NULLS LAST""")
            out.append("pg_stat_activity (pid, application, state, wait, transaction age, query):")
            out += [f"  {r}" for r in rows]
    except psycopg.Error as e:
        out.append(f"pg_stat_activity unavailable: {e}")
    names = {t.ident: t.name for t in threading.enumerate()}
    out += [f"--- thread {names.get(ident, ident)}\n{''.join(traceback.format_stack(frame))}"
            for ident, frame in sys._current_frames().items()]
    return "\n".join(out)


def stuck(report: str):
    STUCK.append(report)
    pytest.fail(report)


def call(case):
    """The case's response. A stall, a hang or a waited 503 fails, with the snapshot (`snapshot`) taken while it
    waited; once one has, every later call in the test fails with that report."""
    if STUCK:
        pytest.fail(STUCK[0])
    what = f"{case.method} {case.formatted_path}"
    late: list[str] = []
    done = threading.Event()

    def watch():
        if not done.wait(BUDGET):
            late.append(snapshot())
    watchdog = threading.Thread(target=watch, name="fuzz-watchdog", daemon=True)
    watchdog.start()
    started = time.monotonic()
    try:
        response = case.call(headers=AUTH, timeout=REQUEST_TIMEOUT)
    except requests.exceptions.ReadTimeout:
        done.set()
        watchdog.join()
        stuck(f"{what}: no answer in {REQUEST_TIMEOUT} s, past every bound the server sets (a hang)\n"
              f"{late[0] if late else snapshot()}")
    done.set()
    watchdog.join()
    took = time.monotonic() - started
    if late:
        stuck(f"{what}: answered {response.status_code} after {took:.1f} s, over the {BUDGET:g} s budget "
              f"(RECEIPTDB_FUZZ_BUDGET; a stall), as it waited:\n{late[0]}")
    if response.status_code == 503:
        try:
            error = response.json().get("error")
        except ValueError:
            error = None
        if error in WAITED:
            stuck(f"{what}: 503 {error} after {took:.1f} s, a wait in a run with nothing to wait for: "
                  f"{response.text[:300]}\n{snapshot()}")
    return response


@pytest.fixture(autouse=True)
def _fresh():
    STUCK.clear()  # each test starts with no stall of its own; its replays share the first
    yield
    STUCK.clear()


if schema is not None:
    @schema.parametrize()
    @settings(max_examples=EXAMPLES, deadline=None, suppress_health_check=list(HealthCheck))
    def test_no_endpoint_answers_500(case):
        response = call(case)
        assert response.status_code < 500 or response.status_code in (501, 503), (
            f"{case.method} {case.formatted_path} -> {response.status_code}: {response.text[:500]}")
        if response.status_code >= 400:
            assert not leaks_internals(response.text), response.text[:500]

    def valid_batch():
        return schema["/v1/sources/batch"]["POST"].Case(body={"items": [{"uri": "doc://fuzz-ok"}]},
                                                        media_type="application/json")

    def hold_pool(seconds: float):
        """Every pool connection taken now, given back after `seconds`, from a thread."""
        assert call(valid_batch()).status_code == 200  # starts the lifespan, so the pool exists
        pool = app.state.pool
        held = [pool.getconn() for _ in range(pool.max_size)]
        timer = threading.Timer(seconds, lambda: [pool.putconn(c) for c in held])
        timer.start()
        return timer

    def test_a_wait_for_the_pool_is_the_servers_503_and_fails_with_the_pools_stats():
        """CI's failure, made on purpose: with every connection held, a request waits the pool's 2 s and is answered
        503 Unavailable inside the client's timeout (not the client's ReadTimeout, which said nothing), and the run
        fails on that 503 with the pool's stats."""
        timer = hold_pool(POOL_TIMEOUT + 3)
        try:
            with pytest.raises(pytest.fail.Exception) as failed:
                call(valid_batch())
        finally:
            timer.join()
        report = str(failed.value)
        assert "503 Unavailable" in report and "requests_waiting=" in report and "pool_available=0" in report
        assert "pg_stat_activity (pid" in report and "--- thread" in report

    def test_a_stall_fails_after_the_answer_with_what_it_waited_on(monkeypatch):
        """A request answered after the budget fails with the snapshot taken while it waited. Ordered by events, not
        by a clock: the pool is held until the watchdog's snapshot has seen the request waiting for it, and given back
        only then, so the request is answered (200, late) whatever the machine's speed. The pool's own timeout is
        lifted for the test, so a slow snapshot can't turn the late 200 into the pool's 503."""
        assert call(valid_batch()).status_code == 200  # the lifespan started, under the real budget
        pool = app.state.pool
        monkeypatch.setattr(pool, "timeout", REQUEST_TIMEOUT)
        held = [pool.getconn() for _ in range(pool.max_size)]
        real_snapshot, released = snapshot, threading.Event()

        def once_it_waits() -> str:
            deadline = time.monotonic() + REQUEST_TIMEOUT  # a failure's bound, never a pass's
            while pool.get_stats().get("requests_waiting", 0) < 1:
                assert time.monotonic() < deadline, "the request never waited for the pool"
                time.sleep(0.01)
            try:
                return real_snapshot()  # taken while the request still waits: nothing is given back before it
            finally:
                for c in held:
                    pool.putconn(c)
                released.set()
        monkeypatch.setattr(sys.modules[__name__], "snapshot", once_it_waits)
        monkeypatch.setattr(sys.modules[__name__], "BUDGET", 0.01)  # any budget: the answer waits for the snapshot
        try:
            with pytest.raises(pytest.fail.Exception) as failed:
                call(valid_batch())
        finally:
            if not released.is_set():
                for c in held:
                    pool.putconn(c)
        report = str(failed.value)
        assert "answered 200 after" in report and "a stall" in report and "requests_waiting=1" in report, report[:800]

    def test_a_hang_fails_once_and_every_later_call_at_once(monkeypatch):
        """Hypothesis catches the failure and replays the example; each replay would wait the client's timeout
        again (110 calls in 165 s measured under pytest-timeout's 4 s): the later calls fail with the first report."""
        monkeypatch.setattr(sys.modules[__name__], "REQUEST_TIMEOUT", 0.5)
        monkeypatch.setattr(sys.modules[__name__], "BUDGET", 30)
        timer = hold_pool(POOL_TIMEOUT + 1)
        try:
            with pytest.raises(pytest.fail.Exception) as first:
                call(valid_batch())
            assert "no answer in 0.5 s" in str(first.value) and "requests_waiting=" in str(first.value)
            t = time.monotonic()
            with pytest.raises(pytest.fail.Exception) as again:
                call(valid_batch())
            assert time.monotonic() - t < 0.1 and str(again.value) == str(first.value)
        finally:
            timer.join()
else:
    def test_no_endpoint_answers_500():
        pytest.skip("Postgres not running; `make up`")
