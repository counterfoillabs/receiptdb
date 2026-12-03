"""Fault injection: dropped database connections, interrupted cascades, an exhausted pool, a hanging
webhook receiver. Nothing half-applied, nothing lost, and the server recovers by itself."""

import threading
import time

import httpx
import psycopg
import pytest

from receiptdb import Ledger
from tests.helpers import DSN
from tests import isolation

SCHEMA = "receipt_test_faults"
LABELS = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def kill_backends(except_pid: int | None = None):
    """Terminate every connection to our schema's tables, like a database restart or failover would."""
    admin = psycopg.connect(DSN, autocommit=True)
    admin.execute("""SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                     WHERE datname = current_database() AND pid <> pg_backend_pid() AND pid <> coalesce(%s, 0)
                       AND application_name = 'receiptdb-fault-test'""", (except_pid,))
    deadline = time.time() + 10  # termination is asynchronous: wait until they're really gone
    while time.time() < deadline and admin.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'receiptdb-fault-test' "
            "AND pid <> coalesce(%s, 0)", (except_pid,)).fetchone()[0]:
        time.sleep(0.05)
    admin.close()


def test_an_interrupted_cascade_leaves_nothing_half_done(led):
    src = led.put_source("big doc", "doc://big", LABELS)
    led.derive_many([{"kind": "chunk", "payload": f"p{i}", "inputs": [src], "transform": "split@1"} for i in range(3000)])
    victim = Ledger.connect(f"{DSN}?application_name=receiptdb-fault-test", SCHEMA)
    locker = Ledger.connect(schema=SCHEMA)
    errors = []
    with locker.conn.transaction():  # hold one chunk so the cascade is mid-way when the connection dies
        locker.conn.execute("SELECT 1 FROM records WHERE id = (SELECT child FROM edges WHERE parent = %s LIMIT 1) FOR SHARE",
                            (src,))
        t = threading.Thread(target=lambda: errors.append(_try(lambda: victim.retract("doc://big", "withdrawn"))))
        t.start()
        time.sleep(0.5)
        kill_backends()
        t.join(timeout=10)
    locker.close()
    assert errors and isinstance(errors[0], psycopg.OperationalError)
    statuses = {r["status"] for r in led.conn.execute("SELECT status FROM records")}
    assert statuses == {"active"}  # all or nothing
    assert not led.conn.execute("SELECT 1 FROM events WHERE op = 'retract'").fetchone()  # and no retract event
    assert dict(led.retract("doc://big", "withdrawn").by_kind) == {"source": 1, "chunk": 3000}  # a retry works


def _try(fn):
    try:
        fn()
    except Exception as e:  # noqa: BLE001
        return e
    return None


@pytest.fixture
def api(led, monkeypatch, request):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    monkeypatch.setenv("RECEIPTDB_POOL_SIZE", "2")
    monkeypatch.setenv("RECEIPTDB_POOL_TIMEOUT", str(getattr(request, "param", 1)))
    app = create_app(dsn=f"{DSN}?application_name=receiptdb-fault-test", schema=SCHEMA, api_key="k")
    with TestClient(app) as c:
        c.headers["Authorization"] = "Bearer k"
        yield c, app


@pytest.mark.parametrize("api", [5], indirect=True)  # time to reconnect after dropping dead connections
def test_the_server_recovers_when_its_database_connections_drop(api):
    c, _ = api
    assert c.get("/v1/status").status_code == 200
    kill_backends()
    assert c.get("/v1/status").status_code == 200  # the pool replaces dead connections
    assert c.post("/v1/sources", json={"uri": "doc://after", "text": "after the restart"}).status_code == 200


def _pings(app, fn):
    """How many times the pool's ping (`check_connection`) ran during `fn()`."""
    from psycopg_pool import ConnectionPool
    calls, orig = [], ConnectionPool.check_connection
    ConnectionPool.check_connection = staticmethod(lambda conn: (calls.append(1), orig(conn))[1])
    try:
        fn()
    finally:
        ConnectionPool.check_connection = staticmethod(orig)
    return len(calls)


def test_an_idle_connection_is_checked_before_use(api, monkeypatch):
    """M5-39: a connection returned a moment ago isn't pinged; one idle POOL_CHECK_IDLE or longer is. A warm-up
    connection, never returned, is pinged once (its first checkout)."""
    from receiptdb import pooling
    c, app = api
    assert c.get("/v1/status").status_code == 200
    assert c.get("/v1/status").status_code == 200  # every connection the pool has made has now been returned once
    assert _pings(app, lambda: c.get("/v1/status")) == 0
    monkeypatch.setattr(pooling, "POOL_CHECK_IDLE", 0.0)
    assert _pings(app, lambda: c.get("/v1/status")) == 1


@pytest.mark.parametrize("api", [5], indirect=True)  # time to reconnect after dropping dead connections
def test_a_readable_socket_is_checked_even_when_hot(api):
    """M5-39: the server's FATAL on a terminated backend makes the socket readable, so the full check runs (and
    discards it) though the connection was returned a moment ago."""
    c, app = api
    assert c.get("/v1/status").status_code == 200
    assert c.get("/v1/status").status_code == 200
    kill_backends()
    assert _pings(app, lambda: c.get("/v1/status").raise_for_status()) >= 1


@pytest.mark.parametrize("api", [5], indirect=True)  # time to reconnect after dropping dead connections
def test_a_stale_hot_connection_costs_one_503(api, monkeypatch):
    """M5-39's bound: when the socket isn't readable yet (the FIN still on its way, stood in for by patching the test
    out), the first request on the stale connection answers 503 with Retry-After, the pool replaces it, and the next
    request succeeds."""
    from receiptdb import pooling
    c, app = api
    assert c.get("/v1/status").status_code == 200
    monkeypatch.setattr(pooling, "_readable", lambda fd: False)
    kill_backends()
    codes = [c.get("/v1/status") for _ in range(4)]
    # at least one (the old ping on every checkout gave none, Fable's diff read 1), at most one per stale pooled connection
    assert 1 <= [r.status_code for r in codes].count(503) <= 2 and codes[-1].status_code == 200, [r.status_code for r in codes]
    assert all("Retry-After" in r.headers for r in codes if r.status_code == 503)


@pytest.mark.parametrize("api", [5], indirect=True)  # time to reconnect after dropping dead connections
def test_ready_retries_once_on_a_lost_connection(api, monkeypatch):
    """M5-39: one stale connection doesn't take the replica out of balancing: /ready tries another."""
    from receiptdb import pooling
    c, app = api
    assert c.get("/ready").status_code == 200
    assert c.get("/ready").status_code == 200
    monkeypatch.setattr(pooling, "_readable", lambda fd: False)
    idle = [conn.info.backend_pid for conn in app.state.pool._pool]
    kill_backends(except_pid=idle[1] if len(idle) > 1 else None)  # the first in line goes stale, any other stays
    assert c.get("/ready").status_code == 200


def test_an_exhausted_pool_answers_503_quickly(api):
    c, app = api
    held = [app.state.pool.getconn() for _ in range(2)]
    try:
        t = time.time()
        r = c.get("/v1/status")
        assert r.status_code == 503 and "Retry-After" in r.headers and time.time() - t < 5
    finally:
        for conn in held:
            app.state.pool.putconn(conn)
    assert c.get("/v1/status").status_code == 200


def test_an_invalid_request_is_refused_without_a_pool_connection(api):
    """A route's dependencies, the ledger's pool connection among them, were entered before its parameters and body
    were validated: with every connection in use an invalid request waited the pool's timeout to be answered 503,
    and invalid traffic took connections from valid requests. It is refused first, with the errors as before."""
    c, app = api
    held = [app.state.pool.getconn() for _ in range(2)]
    try:
        for r in (c.post("/v1/sources/batch", json={"items": [{"uri": 0}]}), c.get("/v1/events", params={"limit": "x"}),
                  c.post("/v1/sources"), c.post("/v1/sources", json={"text": "no uri"})):
            assert r.status_code == 422, r.text
        assert r.json()["detail"] == [{"type": "missing", "loc": ["body", "uri"], "msg": "Field required",
                                       "input": {"text": "no uri"}}]
        assert c.post("/v1/sources/batch", json={"items": [{"uri": "doc://ok"}]}).status_code == 503  # a valid one waits
    finally:
        for conn in held:
            app.state.pool.putconn(conn)


@pytest.mark.parametrize("moved, error, method, path, kw", [
    ("request_body_to_args", TypeError, "post", "/v1/sources/batch", {"json": {"items": [{"uri": 0}]}}),
    ("request_params_to_args", AttributeError, "get", "/v1/events", {"params": {"limit": "x"}}),
])
def test_if_fastapi_moves_an_internal_the_check_steps_aside_not_a_500(api, monkeypatch, moved, error, method, path, kw):
    """`valid_first` uses FastAPI internals and `pyproject.toml` lets FastAPI float: one that moves (a new signature,
    an attribute gone) leaves FastAPI's own validation, as before the fix, never a 500."""
    import receiptdb.server as server

    def moved_away(*a, **k):
        raise error("an internal FastAPI moved")
    monkeypatch.setattr(server, moved, moved_away)
    c, app = api
    assert getattr(c, method)(path, **kw).status_code == 422  # a connection free: FastAPI's own 422, as before
    held = [app.state.pool.getconn() for _ in range(2)]
    try:  # every connection in use: the wait for one and its 503, as before the fix
        assert getattr(c, method)(path, **kw).status_code == 503
    finally:
        for conn in held:
            app.state.pool.putconn(conn)


def test_without_the_attribute_it_reads_the_check_steps_aside(api, monkeypatch):
    """A route without `_embed_body_fields` (FastAPI renamed it): nothing is checked here, FastAPI's 422 follows."""
    from fastapi.routing import APIRoute
    c, app = api
    route = next(r for r in app.routes if isinstance(r, APIRoute) and r.path == "/v1/sources/batch")
    monkeypatch.delattr(route, "_embed_body_fields")
    assert c.post("/v1/sources/batch", json={"items": [{"uri": 0}]}).status_code == 422
    held = [app.state.pool.getconn() for _ in range(2)]
    try:
        assert c.post("/v1/sources/batch", json={"items": [{"uri": 0}]}).status_code == 503
    finally:
        for conn in held:
            app.state.pool.putconn(conn)


@pytest.mark.timing
def test_a_hanging_webhook_receiver_loses_nothing(led):
    from tests.helpers import deliver, settle, webhook
    src = led.put_source("policy", "doc://p", LABELS)
    led.derive("chunk", "text", [src], "split@1")
    led.retract("doc://p", "withdrawn")
    settle(led, timeout=30)  # the feed holds events back while any transaction is open, another suite's included
    got, hang = [], [True]

    def handler(request):
        if hang[0]:
            raise httpx.ReadTimeout("receiver hung", request=request)
        got.append(request)
        return httpx.Response(204)

    d = webhook(led, httpx.Client(transport=httpx.MockTransport(handler)), from_start=True)
    failed = deliver(d, led)
    assert failed.outcome == "failed" and "ReadTimeout" in led.conn.execute(
        "SELECT value FROM settings WHERE key = 'webhook_cursor:state'").fetchone()["value"]
    hang[0] = False
    assert deliver(d, led).sent == 1 and len(got) == 1  # delivered once the receiver answers
    assert isolation.scoped(SCHEMA)  # (schema isolation applies to the endpoint too)


def test_ready_reports_the_database_and_health_only_the_process(api):
    c, app = api
    ready = c.get("/ready").json()
    assert ready["ok"] and ready["ann_index"]["state"] == "none" and c.get("/health").status_code == 200
    held = [app.state.pool.getconn() for _ in range(2)]  # no connection to be had: not ready
    try:
        t = time.time()
        r = c.get("/ready")
        assert r.status_code == 503 and time.time() - t < 5
        assert c.get("/health").status_code == 200       # the process is alive: don't restart it
    finally:
        for conn in held:
            app.state.pool.putconn(conn)
    assert c.get("/ready").status_code == 200
